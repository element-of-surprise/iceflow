"""Reopen all three exact metadata versions; no catalog or expiration policy is involved."""

import sys
from pathlib import Path

from pyiceberg.expressions import EqualTo
from pyiceberg.table import StaticTable

from manifest_fixture import verify_manifest_counts, verify_tombstone
from metadata_fixture import check_predecessor_log


def check_data_files(old, parent, child):
    """Check exact historical and retained scan inventories, rejecting duplicate file tasks in these fixtures."""
    first, current = parent.snapshots()

    def paths(table, snapshot):
        files = [task.file.file_path for task in table.scan(snapshot_id=snapshot.snapshot_id).plan_files()]
        if len(set(files)) != len(files):
            raise ValueError("fixture scan planned the same data file twice")
        return set(files)

    historical, retained = paths(old, first), paths(parent, current)
    if historical != paths(parent, first) or retained != paths(child, current):
        raise ValueError("expiration readback selected different data files at the same snapshot")
    return historical, retained


def check_delete_entries(old, child, historical, retained):
    """Check file provenance in the retained delete snapshot even though its parent expired from the child."""
    first, current = old.current_snapshot(), child.current_snapshot()

    def entries(table, snapshot):
        by_path = {}
        for manifest in snapshot.manifests(table.io):
            batch = manifest.fetch_manifest_entry(table.io, discard_deleted=False)
            verify_manifest_counts(manifest, batch)
            partitions = []
            for entry in batch:
                path = entry.data_file.file_path
                if path in by_path:
                    raise ValueError(f"duplicate manifest entry for {path} at {snapshot.snapshot_id}")
                key = 2 if path in retained else 1
                if tuple(entry.data_file.partition) != (key,):
                    raise ValueError(f"{path} has the wrong identity partition at {snapshot.snapshot_id}")
                partitions.append(key)
                by_path[path] = entry
            summary, = manifest.partitions
            bounds = (min(partitions).to_bytes(8, "little", signed=True), max(partitions).to_bytes(8, "little", signed=True))
            if (manifest.partition_spec_id != table.spec().spec_id or summary.contains_null
                    or (summary.lower_bound, summary.upper_bound) != bounds):
                raise ValueError(f"{manifest.manifest_path}: partition summary must cover all entries, including tombstones")
        return by_path

    before, after = entries(old, first), entries(child, current)
    if before.keys() != historical or after.keys() != historical:
        raise ValueError("the retained delete manifest inventory must account for both original files")
    for path, original in before.items():
        entry = after[path]
        expected = ("EXISTING", first.snapshot_id) if path in retained else ("DELETED", current.snapshot_id)
        if (original.status.name, original.snapshot_id) != ("ADDED", first.snapshot_id):
            raise ValueError(f"original append did not add {path}")
        if (entry.status.name, entry.snapshot_id) != expected:
            raise ValueError(f"wrong entry status or snapshot ID for {path} after expiration")
        for item in (original, entry):
            if (item.sequence_number, item.file_sequence_number) != (first.sequence_number, first.sequence_number):
                raise ValueError(f"wrong data or file sequence number for {path}")
        verify_tombstone(original.data_file, entry.data_file)


def check_time_travel(old, parent, child):
    first, current = parent.snapshots()
    first_ms = old.history()[-1].timestamp_ms
    current_ms = parent.history()[-1].timestamp_ms
    if current_ms < first_ms:
        raise ValueError("fixture snapshot log runs backwards")
    try:
        child.scan(snapshot_id=first.snapshot_id).to_arrow()
    except ValueError as err:
        if str(err) != f"Snapshot not found: {first.snapshot_id}":
            raise
    else:
        raise AssertionError("explicit scan of an expired snapshot returned a table")
    if (child.snapshot_by_id(first.snapshot_id) is not None or old.snapshot_as_of_timestamp(first_ms) != first
            or child.snapshot_as_of_timestamp(current_ms, inclusive=False) is not None
            or child.snapshot_as_of_timestamp(current_ms) != current):
        raise ValueError("expiration did not preserve the exact before/at boundary of the retained snapshot")
    # If both commits share a millisecond, the latest log entry at that time wins in the parent.
    preceding = first if first_ms < current_ms else None
    if (parent.snapshot_as_of_timestamp(current_ms, inclusive=False) != preceding
            or parent.snapshot_as_of_timestamp(current_ms) != current):
        raise ValueError("expiration changed time travel through the original parent")


def verify(old_location, parent_location, child_path):
    old, parent, child = [
        StaticTable.from_metadata(location)
        for location in (old_location, parent_location, Path(child_path).as_uri())
    ]
    first, last = parent.snapshots()
    if child.snapshots() != [last] or child.current_snapshot() != last:
        raise ValueError("the child must retain the full original current snapshot and no other snapshot")
    if old.current_snapshot() != first or old.snapshots() != [first]:
        raise ValueError("the exact historical metadata path no longer selects the original snapshot")
    if child.metadata.snapshot_log != [parent.metadata.snapshot_log[-1]]:
        raise ValueError("the expired entry was not trimmed from the snapshot log")
    check_time_travel(old, parent, child)
    historical, retained = check_data_files(old, parent, child)
    if len(historical) != 2 or len(retained) != 1 or not retained < historical:
        raise ValueError("the retained delete snapshot must use exactly one of the two historical files")
    check_delete_entries(old, child, historical, retained)
    for source, snapshot in ((old, first), (parent, first), (parent, last), (child, last)):
        for key in (1, 2):
            scan = source.scan(snapshot_id=snapshot.snapshot_id, row_filter=EqualTo("id", key))
            paths = retained if key == 2 else historical - retained if snapshot == first else set()
            if sorted(task.file.file_path for task in scan.plan_files()) != sorted(paths):
                raise ValueError(f"wrong partition files for id={key} at {snapshot.snapshot_id}")
            if scan.to_arrow()["id"].to_pylist() != ([key] if paths else []):
                raise ValueError(f"wrong partition rows for id={key} at {snapshot.snapshot_id}")
    if [entry.metadata_file for entry in parent.metadata.metadata_log] != [old_location]:
        raise ValueError("fixture parent must retain exactly the old metadata location before expiration")
    check_predecessor_log(parent, child, parent_location)
    if len(child.metadata.metadata_log) != 1:
        raise ValueError("child must replace, not append to, the one-entry predecessor log")
    for key in ("table_uuid", "location", "format_version", "schemas", "current_schema_id", "last_column_id",
                "partition_specs", "default_spec_id", "last_partition_id", "sort_orders", "default_sort_order_id",
                "refs", "current_snapshot_id", "last_sequence_number", "properties"):
        if getattr(child.metadata, key) != getattr(parent.metadata, key):
            raise ValueError(f"expiration changed {key}")
    for source, snapshot, expected in ((old, first, [1, 2]), (parent, first, [1, 2]),
                                       (parent, last, [2]), (child, last, [2])):
        if sorted(source.scan(snapshot_id=snapshot.snapshot_id).to_arrow()["id"].to_pylist()) != expected:
            raise ValueError("rows no longer agree with the selected snapshot")


if __name__ == "__main__":
    verify(*sys.argv[1:])
