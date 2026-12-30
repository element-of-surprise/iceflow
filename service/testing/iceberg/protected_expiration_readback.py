"""Scan a Go expiration preview and its two immutable source versions using only private fixture files."""

import sys
from pathlib import Path
from shutil import copyfile
from tempfile import TemporaryDirectory
from urllib.parse import urlsplit

from pyiceberg.expressions import And, EqualTo
from pyiceberg.table import StaticTable
from pyiceberg.table.metadata import TableMetadataUtil

from expiration_readback import check_data_files, check_time_travel
from manifest_fixture import FixtureFileIO
from metadata_fixture import check_predecessor_log


def check_retained_readback(child, first, inherited, retained, expected):
    """Distinguish a pruned read from a full read that still needs the expired snapshot's inherited data."""
    current = child.current_snapshot()
    locations = {current.manifest_list, *(m.manifest_path for m in current.manifests(child.io)), *retained}
    if first.manifest_list in locations:
        raise ValueError("fixture needs distinct expired and retained manifest lists")
    with TemporaryDirectory() as directory:
        io = FixtureFileIO({**child.io.properties, "fixture-root": directory})

        def copy_location(location):
            dest = Path(io.parse_location(location)[2])
            dest.parent.mkdir(parents=True, exist_ok=True)
            copyfile(child.io.parse_location(location)[2], dest)

        for location in locations - {inherited}:
            copy_location(location)
        isolated = StaticTable(identifier=("isolated",), metadata=child.metadata,
                               metadata_location="memory:expiration-preview", io=io, catalog=child.catalog)
        newer = isolated.scan(row_filter=EqualTo("id", 2)).to_arrow().to_pylist()
        if [(r["id"], r["parent"], r["next_id"]) for r in newer] != [(2, 1, 1)]:
            raise ValueError("new append not independently readable without the inherited file")
        try:
            isolated.scan().to_arrow()
        except FileNotFoundError:
            pass
        else:
            raise ValueError("full retained scan succeeded without its inherited Parquet file")
        copy_location(inherited)
        rows = isolated.scan().to_arrow().to_pylist()
        if sorted((r["id"], r["parent"], r["next_id"]) for r in rows) != expected:
            raise ValueError("retained append no longer scans without the expired manifest list and metadata files")
        try:
            first.manifests(io)
        except FileNotFoundError:
            pass
        else:
            raise ValueError("expired manifest list was readable from the isolated fixture")


def verify(directory, old_location, parent_location, as_of_ms):
    settings = {"py-io-impl": "manifest_fixture.FixtureFileIO", "fixture-root": directory,
                "fixture-container": urlsplit(parent_location).netloc}
    old, parent = [StaticTable.from_metadata(location, settings) for location in (old_location, parent_location)]
    if not all(isinstance(t.io, FixtureFileIO) for t in (old, parent)):
        raise ValueError("fixture scans require private FileIO")
    child = StaticTable(identifier=("preview",), metadata=TableMetadataUtil.parse_raw(sys.stdin.read()),
                        metadata_location="memory:expiration-preview", io=parent.io, catalog=parent.catalog)
    first, current = parent.snapshots()
    if old.snapshots() != [first] or child.snapshots() != [current] or child.current_snapshot() != current:
        raise ValueError("wrong retained snapshot or historical parent")
    changed = {"snapshots", "snapshot_log", "metadata_log", "last_updated_ms"}
    if child.metadata.last_updated_ms != int(as_of_ms):
        raise ValueError("expiration update time differs from the requested policy timestamp")
    if child.metadata.model_dump(exclude=changed) != parent.metadata.model_dump(exclude=changed):
        raise ValueError("expiration changed table metadata outside its history and update time")
    if child.metadata.properties.get("gc.enabled") != "true":
        raise ValueError("expected retained explicit GC configuration")
    if child.metadata.snapshot_log != parent.metadata.snapshot_log[-1:]:
        raise ValueError("expiration did not retain the current snapshot log suffix")
    check_time_travel(old, parent, child)
    historical, retained = check_data_files(old, parent, child)
    if len(historical) != 1 or len(retained) != 2 or not historical < retained:
        raise ValueError("the retained append must still use the historical file alongside its new file")
    for source, snapshot in ((old, first), (parent, first), (parent, current), (child, current)):
        later = retained - historical if snapshot == current else set()
        cases = ((EqualTo("id", 1), historical, [2]), (EqualTo("id", 2), later, [1] if later else []),
                 (EqualTo("id", 3), set(), []), (EqualTo("next_id", 1), later, [1] if later else []),
                 (And(EqualTo("id", 1), EqualTo("next_id", 1)), set(), []))
        for predicate, paths, values in cases:
            scan = source.scan(snapshot_id=snapshot.snapshot_id, row_filter=predicate,
                               selected_fields=("next_id",))
            planned = sorted(task.file.file_path for task in scan.plan_files())
            result = scan.to_arrow()
            if planned != sorted(paths) or result.column_names != ["next_id"] or result["next_id"].to_pylist() != values:
                raise ValueError(f"{snapshot.snapshot_id} {predicate}: planned {planned}, projected {result.to_pylist()}; "
                                 f"expected {sorted(paths)}, {values}")
    original, = first.manifests(old.io)
    if first.sequence_number >= current.sequence_number:
        raise ValueError("expected two distinct append sequences")
    for source, snapshot in ((old, first), (parent, first), (parent, current), (child, current)):
        expected = historical if snapshot == first else retained
        observed = []
        for manifest in source.snapshot_by_id(snapshot.snapshot_id).manifests(source.io):
            entry, = manifest.fetch_manifest_entry(source.io, discard_deleted=False)
            path = entry.data_file.file_path
            origin = first if path in historical else current
            if (manifest.manifest_path == original.manifest_path) != (origin == first):
                raise ValueError("historical file no longer belongs to its original manifest")
            if (entry.status.name != "ADDED" or manifest.added_snapshot_id != origin.snapshot_id
                    or entry.snapshot_id != origin.snapshot_id
                    or (manifest.sequence_number, manifest.min_sequence_number, entry.sequence_number,
                        entry.file_sequence_number) != (origin.sequence_number,) * 4):
                raise ValueError(f"append provenance differs for {path} at {snapshot.snapshot_id}")
            observed.append(path)
        if sorted(observed) != sorted(expected):
            raise ValueError("append manifests differ from the expected live file inventory")
    check_predecessor_log(parent, child, parent_location)
    original_rows = [(1, 1, 2)]
    current_rows = [*original_rows, (2, 1, 1)]
    inherited, = historical
    check_retained_readback(child, first, inherited, retained, current_rows)
    for source, snapshot, expected in ((child, current, current_rows), (parent, current, current_rows),
                                       (parent, first, original_rows), (old, first, original_rows)):
        rows = source.scan(snapshot_id=snapshot.snapshot_id).to_arrow().to_pylist()
        if sorted((r["id"], r["parent"], r["next_id"]) for r in rows) != expected:
            raise ValueError("rows differ at the selected immutable version")


if __name__ == "__main__":
    verify(*sys.argv[1:])
