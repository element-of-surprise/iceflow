"""Verify a forward data replacement in an exclusively local warehouse."""

import json
import sys
from collections import Counter
from urllib.parse import urlsplit

import pyarrow.compute as pc
from pyiceberg.expressions import And, EqualTo, IsNull, NotNull
from pyiceberg.table import StaticTable

from manifest_fixture import FixtureFileIO, verify_manifest_counts, verify_tombstone
from metadata_fixture import check_predecessor_log


def check_overwrite_entries(base, child, files):
    head, new = base.current_snapshot(), child.current_snapshot()
    replaced = {e.data_file.file_path: e for m in head.manifests(base.io) for e in m.fetch_manifest_entry(base.io)}
    added = {f.file_path for f in files}
    for manifest in new.manifests(child.io):
        entries = manifest.fetch_manifest_entry(child.io, discard_deleted=False)
        verify_manifest_counts(manifest, entries)
        for entry in entries:
            path = entry.data_file.file_path
            if entry.snapshot_id != new.snapshot_id:
                raise ValueError("restore carried an entry from another snapshot")
            if entry.status.name == "DELETED" and path in replaced:
                prior = replaced.pop(path)
                if (entry.sequence_number, entry.file_sequence_number) != (prior.sequence_number, prior.file_sequence_number):
                    raise ValueError("restore tombstone changed the original sequence numbers")
                verify_tombstone(prior.data_file, entry.data_file)
            elif entry.status.name == "ADDED" and path in added:
                if entry.sequence_number != new.sequence_number or entry.file_sequence_number != new.sequence_number:
                    raise ValueError("restored file did not receive the overwrite sequence numbers")
                added.remove(path)
            else:
                raise ValueError("unexpected or repeated restore entry")
    if replaced or added:
        raise ValueError("restore manifest omitted a deletion or addition")


def verify(directory, historical, current, restored, profile="populated"):
    settings = {"py-io-impl": "manifest_fixture.FixtureFileIO", "fixture-root": directory,
                "fixture-container": urlsplit(current).netloc}
    old, base, child = [StaticTable.from_metadata(loc, settings) for loc in (historical, current, restored)]
    if not all(isinstance(t.io, FixtureFileIO) for t in (old, base, child)):
        raise ValueError("all reads must use the private fixture filesystem")
    head, new = base.current_snapshot(), child.current_snapshot()
    log = child.history()
    if (new.summary.operation.value != "overwrite" or not log or log[:-1] != base.history()
            or log[-1].snapshot_id != new.snapshot_id or log[-1].timestamp_ms != new.timestamp_ms):
        raise ValueError("restore must append one overwrite to the parent's snapshot log")
    if (new.parent_snapshot_id != head.snapshot_id or new.sequence_number != base.metadata.last_sequence_number + 1
            or child.snapshots() != [*base.snapshots(), new] or new.snapshot_id in {s.snapshot_id for s in base.snapshots()}
            or new.manifest_list in {s.manifest_list for s in base.snapshots()}):
        raise ValueError("restore must create a fresh snapshot and manifest list on the current head")
    boundary = new.timestamp_ms
    if boundary <= base.history()[-1].timestamp_ms:
        raise ValueError("fixture needs distinct parent and restore log times")
    if (child.snapshot_as_of_timestamp(boundary, inclusive=False) != head
            or child.snapshot_as_of_timestamp(boundary) != new
            or base.snapshot_as_of_timestamp(boundary) != head
            or old.snapshot_as_of_timestamp(boundary) != old.current_snapshot()):
        raise ValueError("time travel across the restore boundary selected the wrong snapshot")
    for key in ("table_uuid", "location", "schemas", "last_column_id", "partition_specs",
                "last_partition_id", "default_spec_id", "sort_orders", "default_sort_order_id", "properties"):
        if getattr(child.metadata, key) != getattr(base.metadata, key):
            raise ValueError(f"restore changed {key}")
    check_predecessor_log(base, child, current)
    if child.schema() != old.schema() or new.schema_id != old.schema().schema_id:
        raise ValueError("child metadata and snapshot must both select the historical schema")
    # A correct row bag alone cannot distinguish a rewrite from pointing back at the source Parquet file.
    input_paths = set()
    for version in (old, base):
        for snapshot in version.snapshots():
            paths = sorted(task.file.file_path for task in version.scan(snapshot_id=snapshot.snapshot_id).plan_files())
            retained = child.scan(snapshot_id=snapshot.snapshot_id)
            if sorted(task.file.file_path for task in retained.plan_files()) != paths:
                raise ValueError(f"restore changed the file inventory of retained snapshot {snapshot.snapshot_id}")
            input_paths.update(paths)
    files = [task.file for task in child.scan(snapshot_id=new.snapshot_id).plan_files()]
    if not files or any(f.file_path in input_paths for f in files):
        raise ValueError("nonempty restored rows must be written to fresh data files")
    check_overwrite_entries(base, child, files)
    if old.schema().schema_id != base.schema().schema_id:
        tag = base.metadata.refs["before-overwrite"]
        if (tag.snapshot_ref_type.value != "tag" or tag.max_ref_age_ms != 604800000
                or tag.snapshot_id in (head.snapshot_id, old.current_snapshot().snapshot_id)
                or child.metadata.refs.get("before-overwrite") != tag
                or child.metadata.refs["main"].snapshot_id != new.snapshot_id):
            raise ValueError("restore must advance main without moving the intervening tag or changing its retention")
        source, = old.scan().plan_files()
        source_path = source.file.file_path
        tag_snapshot = base.snapshot_by_id(tag.snapshot_id)
        appended_path, = (e.data_file.file_path for m in tag_snapshot.manifests(base.io)
                          for e in m.fetch_manifest_entry(base.io)
                          if e.status.name == "ADDED" and e.snapshot_id == tag.snapshot_id)
        tag_paths = sorted([source_path, appended_path])
        tag_scan = child.scan().use_ref("before-overwrite")
        if source_path == appended_path or sorted(task.file.file_path for task in tag_scan.plan_files()) != tag_paths:
            raise ValueError("restored tag must plan the original file and the distinct file added at the tag")
        tagged = tag_scan.to_arrow()
        if (tagged.column_names != ["renamed", "marker"] or
                Counter(zip(*[col.to_pylist() for col in tagged.columns], strict=True)) !=
                Counter({(1, None): 2, (None, None): 1, (3, 17): 1})):
            raise ValueError("restore changed the rows selected by the intervening tag")
        for table in (base, child):
            projected = table.scan(selected_fields=("marker",)).use_ref("before-overwrite").to_arrow()
            if (projected.schema != tagged.select(["marker"]).schema or
                    Counter(projected["marker"].to_pylist()) != Counter({None: 3, 17: 1})):
                raise ValueError("tag-only projection must preserve the field type and nulls from the original file")
        # The local PyIceberg planner binds predicates against the current schema, not the tag's schema.
        ones = pc.equal(tagged["renamed"], 1)
        for predicate, mask, paths, keys in ((EqualTo("marker", 17), pc.equal(tagged["marker"], 17), tag_paths, [3]),
                                             (IsNull("marker"), pc.is_null(tagged["marker"]), [source_path], [1, None, 1]),
                                             (EqualTo("marker", 91), pc.equal(tagged["marker"], 91), [source_path], []),
                                             (And(EqualTo("renamed", 1), IsNull("marker")),
                                              pc.and_kleene(ones, pc.is_null(tagged["marker"])), [source_path], [1, 1]),
                                             (And(EqualTo("renamed", 1), NotNull("marker")),
                                              pc.and_kleene(ones, pc.is_valid(tagged["marker"])), [source_path], [])):
            scan = base.scan(row_filter=predicate, selected_fields=("renamed",)).use_ref("before-overwrite")
            planned = sorted(task.file.file_path for task in scan.plan_files())
            if planned != paths:
                raise ValueError(f"parent tag predicate {predicate} planned {planned}, expected {paths}")
            original = scan.to_arrow()
            restored_rows = tagged.filter(mask).select(["renamed"])
            for result in (original, restored_rows):
                if result.column_names != ["renamed"] or Counter(result["renamed"].to_pylist()) != Counter(keys):
                    raise ValueError(f"unexpected tagged rows for {predicate}: {result}")
        if (old.metadata.properties != {"history.expire.min-snapshots-to-keep": "2", "gc.enabled": "true",
                                       "write.metadata.previous-versions-max": "7", "write.metadata.metrics.default": "full"}
                or child.metadata.properties != {"history.expire.min-snapshots-to-keep": "5",
                                                 "history.expire.max-snapshot-age-ms": "86400000", "gc.enabled": "false",
                                                 "write.metadata.previous-versions-max": "2",
                                                 "write.metadata.delete-after-commit.enabled": "false",
                                                 "write.metadata.metrics.default": "counts"}):
            raise ValueError("evolved restore must retain current snapshot policy rather than importing historical settings")
        fid = old.schema().find_field("id").field_id
        if (len(files) != 1 or files[0].value_counts != {fid: 3} or files[0].null_value_counts != {fid: 1}
                or files[0].lower_bounds or files[0].upper_bounds):
            raise ValueError("restored file must use the current counts-only metrics on the historical field")
        for predicate, source_match, expected in ((EqualTo("id", 1), True, [1, 1]), (EqualTo("id", 2), False, []),
                                                  (IsNull("id"), True, [None]), (NotNull("id"), True, [1, 1])):
            for table, paths in ((old, [source_path] if source_match else []), (child, [files[0].file_path])):
                scan = table.scan(row_filter=predicate)
                planned = [task.file.file_path for task in scan.plan_files()]
                rows = scan.to_arrow()["id"].to_pylist()
                if planned != paths or Counter(rows) != Counter(expected):
                    raise ValueError(f"{table.metadata_location}: {predicate} planned {planned}, returned {rows}; "
                                     f"expected {paths}, {expected}")
        if len(base.metadata.metadata_log) < 2:
            raise ValueError("evolved restore fixture must exercise metadata-log truncation")
        if (base.schema().find_field("renamed").field_id != old.schema().find_field("id").field_id
                or base.schema().find_field("marker").field_id <= old.metadata.last_column_id):
            raise ValueError("not an evolved restore fixture")
        before_delete = [{"renamed": 2, "marker": 91}]
        current_rows = {"empty-base": [], "populated": before_delete}[profile]
        if child.scan(snapshot_id=head.snapshot_id).to_arrow().column_names != ["renamed", "marker"]:
            raise ValueError("restore changed the retained parent's result columns")
        if profile == "empty-base" and child.scan(snapshot_id=head.parent_snapshot_id).to_arrow().to_pylist() != before_delete:
            raise ValueError("evolved refill lost the populated predecessor or its schema")
        for t, sid, expected in ((old, old.current_snapshot().snapshot_id, [{"id": 1}, {"id": None}, {"id": 1}]),
                                 (child, old.current_snapshot().snapshot_id, [{"id": 1}, {"id": None}, {"id": 1}]),
                                 (base, head.snapshot_id, current_rows),
                                 (child, new.snapshot_id, [{"id": 1}, {"id": None}, {"id": 1}]),
                                 (child, head.snapshot_id, current_rows)):
            order = lambda row: json.dumps(row, sort_keys=True)
            if sorted(t.scan(snapshot_id=sid).to_arrow().to_pylist(), key=order) != sorted(expected, key=order):
                raise ValueError("evolved restore changed the historical or intervening typed rows")
        return
    head_rows = {"empty-base": [], "populated": [2]}[profile]
    if profile == "empty-base" and child.scan(snapshot_id=head.parent_snapshot_id).to_arrow()["id"].to_pylist() != [2]:
        raise ValueError("refill lost the last populated snapshot before the delete")
    for table, snap, rows in ((old, old.current_snapshot(), [1, 2]), (base, head, head_rows),
                              (child, old.current_snapshot(), [1, 2]), (child, head, head_rows), (child, new, [1, 2])):
        if sorted(table.scan(snapshot_id=snap.snapshot_id).to_arrow()["id"].to_pylist()) != rows:
            raise ValueError("unexpected rows at exact snapshot")


if __name__ == "__main__":
    verify(*sys.argv[1:])
