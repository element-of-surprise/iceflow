"""Verify one sealed compaction preview against both original private Parquet files."""

import sys
from collections import Counter
from urllib.parse import urlsplit

import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.expressions import AlwaysTrue, And, EqualTo, GreaterThan, IsNull, Or
from pyiceberg.table import StaticTable

from manifest_fixture import FixtureFileIO, verify_manifest_counts, verify_tombstone
from metadata_fixture import check_predecessor_log


def verify(directory, location, child_location):
    settings = {"py-io-impl": "manifest_fixture.FixtureFileIO", "fixture-root": directory,
                "fixture-container": urlsplit(location).netloc}
    parent = StaticTable.from_metadata(location, settings)
    if not isinstance(parent.io, FixtureFileIO) or len(list(parent.scan().plan_files())) != 2:
        raise ValueError("fixture requires two live private data files")
    original = parent.scan().to_arrow()
    sealed = sys.stdin.buffer.read()
    merged = pq.read_table(pa.BufferReader(sealed))
    partitioned = bool(parent.spec().fields)
    if merged.column_names != (["id", "marker", "region"] if partitioned else ["id", "marker"]):
        raise ValueError("incorrect merged column order")
    for field in merged.schema:
        expected_id = parent.schema().find_field(field.name).field_id
        if (field.type != pa.int64() or not field.nullable
                or field.metadata[b"PARQUET:field_id"] != str(expected_id).encode()):
            raise ValueError("incorrect physical type, requiredness or Iceberg field ID")
    def rows(batch):
        return Counter(zip(*(col.to_pylist() for col in batch.columns), strict=True))
    want = Counter([(1, 17), (None, -8), (1, 17), (-3, None)])
    if partitioned:
        want = Counter({(*row, 0): n for row, n in want.items()})
    if rows(original) != want or rows(merged) != want:
        raise ValueError("merged file changed the complete typed row bag")
    child = StaticTable.from_metadata(child_location, settings)
    check_predecessor_log(parent, child, location)
    start, end = parent.current_snapshot(), child.current_snapshot()
    if (parent.metadata.default_sort_order_id != 0 or len(parent.metadata.sort_orders) != 2
            or child.metadata.sort_orders != parent.metadata.sort_orders or child.metadata.default_sort_order_id != 0):
        raise ValueError("compaction lost the retired sort order or changed the default")
    if (len(parent.metadata.partition_specs) != 2
            or child.metadata.partition_specs != parent.metadata.partition_specs or child.spec() != parent.spec()
            or child.metadata.last_partition_id != parent.metadata.last_partition_id):
        raise ValueError("compaction changed retained partition specs, their default or the field watermark")
    if (end.summary.operation.value != "replace" or end.parent_snapshot_id != start.snapshot_id
            or end.sequence_number != parent.metadata.last_sequence_number + 1):
        raise ValueError("not a direct replace snapshot")
    history = parent.snapshots()
    if (len(history) != 2 or history[-1] != start or child.snapshots() != [*history, end]
            or end.snapshot_id in {s.snapshot_id for s in history}
            or end.manifest_list in {s.manifest_list for s in history}):
        raise ValueError("compaction must append a fresh snapshot without rewriting either original append")
    log = child.history()
    if (not log or log[:-1] != parent.history() or log[-1].snapshot_id != end.snapshot_id
            or log[-1].timestamp_ms != end.timestamp_ms):
        raise ValueError("compaction must append the replacement to the original snapshot log")
    boundary = end.timestamp_ms
    if boundary <= start.timestamp_ms:
        raise ValueError("fixture needs distinct last-append and replacement times")
    if (child.snapshot_as_of_timestamp(boundary, inclusive=False) != start
            or child.snapshot_as_of_timestamp(boundary) != end
            or parent.snapshot_as_of_timestamp(boundary) != start):
        raise ValueError("time travel selected the wrong snapshot at the compaction boundary")
    first_id = history[0].snapshot_id
    first_rows = Counter([(1, 17, 0), (None, -8, 0)] if partitioned else [(1, 17), (None, -8)])
    first_paths = [task.file.file_path for task in parent.scan(snapshot_id=first_id).plan_files()]
    first_scan = child.scan(snapshot_id=first_id)
    if (len(first_paths) != 1 or [task.file.file_path for task in first_scan.plan_files()] != first_paths
            or rows(first_scan.to_arrow()) != first_rows):
        raise ValueError("compaction lost the first append's single file or its original rows")
    tasks = list(child.scan().plan_files())
    prior = child.scan(snapshot_id=start.snapshot_id)
    if len(tasks) != 1 or rows(child.scan().to_arrow()) != want or rows(prior.to_arrow()) != want:
        raise ValueError("compaction changed current or historical table scans")
    original_paths = sorted(task.file.file_path for task in parent.scan().plan_files())
    if sorted(task.file.file_path for task in prior.plan_files()) != original_paths:
        raise ValueError("retained pre-compaction snapshot no longer selects both original files")
    if len(original_paths) != 2 or original_paths.count(first_paths[0]) != 1:
        raise ValueError("second append must retain the first file and add one distinct file")
    second_paths = [path for path in original_paths if path != first_paths[0]]
    merged_paths = [tasks[0].file.file_path]
    # Both values occur in the first file, but never on the same row.
    residual = Or(And(EqualTo("id", 1), EqualTo("marker", -8)), EqualTo("id", -3))
    # The duplicate (1, 17) spans both original files but lives in just one replacement file.
    duplicate = And(EqualTo("id", 1), EqualTo("marker", 17))
    for predicate, limit, answers in ((residual, 1, ([], [None], [None])),
                                      (duplicate, 1, ([17], [17], [17])),
                                      (duplicate, 2, ([17], [17, 17], [17, 17]))):
        for snapshot, paths, expected in zip((first_id, start.snapshot_id, end.snapshot_id),
                                             (first_paths, original_paths, merged_paths), answers, strict=True):
            scan = child.scan(snapshot_id=snapshot, row_filter=predicate, selected_fields=("marker",), limit=limit)
            planned = sorted(task.file.file_path for task in scan.plan_files())
            projected = scan.to_arrow()
            if planned != paths or projected.column_names != ["marker"] or projected["marker"].to_pylist() != expected:
                raise ValueError(f"{snapshot} {predicate} limit {limit}: planned {planned}, projected {projected.to_pylist()}")
    count_cases = [
        (AlwaysTrue(), (2, 4, 4)),
        (EqualTo("marker", 17), (1, 2, 2)),
        (IsNull("marker"), (0, 1, 1)),
        (And(IsNull("id"), IsNull("marker")), (0, 0, 0)),
    ]
    if partitioned:
        count_cases.extend([(EqualTo("region", 0), (2, 4, 4)), (EqualTo("region", 1), (0, 0, 0))])
    for predicate, expected in count_cases:
        for snapshot, n in zip((first_id, start.snapshot_id, end.snapshot_id), expected, strict=True):
            counted = child.scan(snapshot_id=snapshot, row_filter=predicate).count()
            if counted != n:
                raise ValueError(f"{snapshot} {predicate}: count {counted}, expected {n}")
    predicates = [
        (EqualTo("id", 1), original_paths, merged_paths, [1, 1]),
        (IsNull("id"), first_paths, merged_paths, [None]),
        (IsNull("marker"), second_paths, merged_paths, [-3]),
        (And(IsNull("id"), IsNull("marker")), [], merged_paths, []),
        (Or(IsNull("id"), IsNull("marker")), original_paths, merged_paths, [None, -3]),
        (Or(EqualTo("id", -3), EqualTo("marker", 17)), original_paths, merged_paths, [-3, 1, 1]),
        (EqualTo("id", 0), second_paths, merged_paths, []),
        (GreaterThan("id", 1), [], [], []),
    ]
    if partitioned:
        predicates.extend([
            (And(EqualTo("region", 1), IsNull("marker")), [], [], []),
            (And(EqualTo("region", 0), IsNull("marker")), second_paths, merged_paths, [-3]),
            (Or(EqualTo("region", 1), IsNull("marker")), second_paths, merged_paths, [-3]),
            (Or(EqualTo("region", 0), IsNull("marker")), original_paths, merged_paths, [1, None, 1, -3]),
        ])
    for predicate, before, after, expected in predicates:
        for snapshot, paths in ((start, before), (end, after)):
            scan = child.scan(snapshot_id=snapshot.snapshot_id, row_filter=predicate, selected_fields=("id",))
            planned = sorted(task.file.file_path for task in scan.plan_files())
            projected = scan.to_arrow()
            if projected.column_names != ["id"]:
                raise ValueError(f"{snapshot.snapshot_id} {predicate}: filter columns leaked into the projection")
            ids = projected["id"].to_pylist()
            if planned != paths or Counter(ids) != Counter(expected):
                raise ValueError(f"{snapshot.snapshot_id} {predicate}: planned {planned} and read {ids}, "
                                 f"expected {paths} and {expected}")
    added = tasks[0].file
    if partitioned and (len(added.partition) != 1 or added.partition[0] != 0):
        raise ValueError("compaction changed the identity partition")
    footer = pq.ParquetFile(pa.BufferReader(sealed)).metadata
    groups = [footer.row_group(i) for i in range(footer.num_row_groups)]
    for i, field in enumerate(merged.schema):
        fid = parent.schema().find_field(field.name).field_id
        values = merged.column(i).drop_null().to_pylist()
        if (added.column_sizes[fid] != sum(g.column(i).total_compressed_size for g in groups)
                or added.value_counts[fid] != merged.num_rows or added.null_value_counts[fid] != merged.column(i).null_count
                or added.lower_bounds[fid] != min(values).to_bytes(8, "little", signed=True)
                or added.upper_bounds[fid] != max(values).to_bytes(8, "little", signed=True)):
            raise ValueError(f"compaction metrics differ from merged Parquet for {field.name}")
    offsets = [g.column(0).dictionary_page_offset if g.column(0).has_dictionary_page else g.column(0).data_page_offset
               for g in groups if g.num_rows]
    if added.split_offsets != offsets:
        raise ValueError("compaction split offsets differ from Parquet row group starts")
    with child.io.new_input(added.file_path).open() as stored:
        if added.file_size_in_bytes != len(sealed) or added.record_count != merged.num_rows or stored.read() != sealed:
            raise ValueError("compaction child does not reference the sealed file with its actual size and row count")
    old_entries = {}
    origins = {first_paths[0]: history[0], second_paths[0]: start}
    for manifest in start.manifests(parent.io):
        records = manifest.fetch_manifest_entry(parent.io, discard_deleted=False)
        verify_manifest_counts(manifest, records)
        for entry in records:
            path = entry.data_file.file_path
            origin = origins.get(path)
            if origin is None or path in old_entries:
                raise ValueError(f"unrecognized or repeated pre-compaction file: {path}")
            if (entry.status.name not in ("ADDED", "EXISTING") or entry.snapshot_id != origin.snapshot_id
                    or (entry.sequence_number, entry.file_sequence_number) != (origin.sequence_number,) * 2):
                raise ValueError(f"pre-compaction provenance of {path} differs from its originating append")
            old_entries[path] = entry
    if old_entries.keys() != origins.keys():
        raise ValueError("pre-compaction manifests omit an original append file")
    if added.file_path in old_entries:
        raise ValueError("compaction reused an original data file path")
    entries = []
    for manifest in end.manifests(child.io):
        if manifest.partition_spec_id != child.spec().spec_id:
            raise ValueError("replacement manifest does not use the restored default partition spec")
        if partitioned:
            summaries = manifest.partitions
            if summaries is None or len(summaries) != 1:
                raise ValueError("expected one replacement manifest bound for the region identity")
            summary, = summaries
            if summary.contains_null or (summary.lower_bound, summary.upper_bound) != (bytes(8), bytes(8)):
                raise ValueError("replacement manifest partition bounds do not describe region zero")
        elif manifest.partitions:
            raise ValueError("unpartitioned replacement manifest declares partition bounds")
        records = manifest.fetch_manifest_entry(child.io, discard_deleted=False)
        live_sequences = [e.sequence_number for e in records if e.status.name != "DELETED"]
        if (manifest.added_snapshot_id != end.snapshot_id or manifest.sequence_number != end.sequence_number
                or manifest.min_sequence_number != start.sequence_number or min(live_sequences) != manifest.min_sequence_number):
            raise ValueError("replacement manifest does not distinguish creation sequence from minimum live sequence")
        if not any(e.status.name == "DELETED" and e.sequence_number < manifest.min_sequence_number for e in records):
            raise ValueError("fixture must retain an older deleted entry below the manifest's live minimum")
        verify_manifest_counts(manifest, records)
        entries.extend(records)
    if len(entries) != 3:
        raise ValueError("not a two-to-one manifest delta")
    for entry in entries:
        if entry.snapshot_id != end.snapshot_id:
            raise ValueError("wrong entry snapshot")
        if entry.status.name == "DELETED":
            prior = old_entries.pop(entry.data_file.file_path)
            if (prior.sequence_number, prior.file_sequence_number) != (entry.sequence_number, entry.file_sequence_number):
                raise ValueError("tombstone changed original sequences")
            verify_tombstone(prior.data_file, entry.data_file)
        elif (entry.status.name != "ADDED" or entry.data_file.file_path != tasks[0].file.file_path
              or entry.sequence_number != start.sequence_number or entry.file_sequence_number != end.sequence_number):
            raise ValueError("wrong merged file or sequences")
    if old_entries:
        raise ValueError("missing tombstone")


if __name__ == "__main__":
    verify(*sys.argv[1:])
