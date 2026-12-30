"""Exercise a forward data-and-schema replacement on a disposable PyIceberg in-memory catalog."""

import json
import sys
from pathlib import Path

import pyarrow as pa
from pyiceberg.catalog.memory import InMemoryCatalog
from pyiceberg.expressions import EqualTo, IsNull
from pyiceberg.schema import Schema
from pyiceberg.table import StaticTable
from pyiceberg.types import LongType, NestedField, StringType


def build(directory):
    cat = InMemoryCatalog("restore", warehouse=directory.as_uri())
    cat.create_namespace("test")
    t = cat.create_table("test.items", Schema(NestedField(1, "id", LongType())), properties={"format-version": "2"})
    t.append(pa.table({"id": [1, 1]}))
    historical = t.metadata_location
    with t.update_schema() as change:
        change.rename_column("id", "renamed").add_column("marker", LongType())
    t.delete()
    t.append(pa.table({"renamed": [2], "marker": [91]}))
    current = t.metadata_location
    old, base = [StaticTable.from_metadata(path) for path in (historical, current)]
    with t.transaction() as tx:
        with tx.update_schema() as change:
            change.delete_column("marker").rename_column("renamed", "id")
        with tx.update_snapshot().overwrite() as update:
            for task in base.scan().plan_files():
                update.delete_data_file(task.file)
            for task in old.scan().plan_files():
                update.append_data_file(task.file)
    restored = t.metadata_location
    with t.update_schema() as change:
        change.add_column("marker", StringType())
    child, later = [StaticTable.from_metadata(path) for path in (restored, t.metadata_location)]
    if child.schema() != old.schema() or child.metadata.schemas != base.metadata.schemas:
        raise ValueError("the restored schema must reuse the historical registry entry")
    if (base.schema().find_field("marker").field_id != 2 or child.metadata.last_column_id != 2
            or later.schema().find_field("marker").field_id != 3):
        raise ValueError("restoring older fields rolled back the allocator")
    for snapshot, dtype, values in ((base.current_snapshot().snapshot_id, pa.int64(), [91]),
                                    (None, pa.large_string(), [None, None])):
        result = later.scan(snapshot_id=snapshot, selected_fields=("marker",)).to_arrow()
        if result.column_names != ["marker"] or result["marker"].type != dtype or result["marker"].to_pylist() != values:
            raise ValueError(f"marker read at {snapshot} lost its schema-specific identity: {result}")
    if child.snapshots()[:-1] != base.snapshots() or child.current_snapshot().parent_snapshot_id != base.current_snapshot().snapshot_id:
        raise ValueError("replacement must append just one snapshot to the newer history")
    if {task.file.file_path for task in child.scan().plan_files()} != {task.file.file_path for task in old.scan().plan_files()}:
        raise ValueError("restored snapshot did not reuse the original data file")
    for path, rows in ((current, [{"renamed": 2, "marker": 91}]), (restored, [{"id": 1}, {"id": 1}]),
                       (historical, [{"id": 1}, {"id": 1}])):
        if StaticTable.from_metadata(path).scan().to_arrow().to_pylist() != rows:
            raise ValueError("schema or duplicate row multiplicity changed")
    schema_edit = t.metadata_location
    t.append(pa.table({"id": [3], "marker": ["91"]}))
    mixed = StaticTable.from_metadata(t.metadata_location)
    for version in (base, child):
        # Reopen the older snapshot through the final metadata, not through its old metadata path.
        scan = mixed.scan(snapshot_id=version.current_snapshot().snapshot_id)
        paths = sorted(task.file.file_path for task in scan.plan_files())
        expected_paths = sorted(task.file.file_path for task in version.scan().plan_files())
        expected = version.scan().to_arrow()
        actual = scan.to_arrow()
        if paths != expected_paths or actual.schema != expected.schema or actual.to_pylist() != expected.to_pylist():
            raise ValueError(f"post-append historical scan of {version.metadata_location} changed files, schema or rows")
    for view, predicate, key, expected in (
        (mixed, EqualTo("marker", "91"), "id", [3]),
        (mixed, IsNull("marker"), "id", [1, 1]),
        (base, EqualTo("marker", 91), "renamed", [2]),
    ):
        result = view.scan(row_filter=predicate, selected_fields=(key,)).to_arrow()
        if result.column_names != [key] or result[key].to_pylist() != expected:
            raise ValueError(f"marker predicate {predicate} returned the wrong keys: {result}")
    print(json.dumps([historical, current, restored, schema_edit, t.metadata_location]))


if __name__ == "__main__":
    build(Path(sys.argv[1]).resolve())
