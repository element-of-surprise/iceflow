"""Check a native Parquet export, then import and evolve it with an independent Iceberg writer."""

import json
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.catalog.memory import InMemoryCatalog
from pyiceberg.schema import Schema
from pyiceberg.types import IntegerType, NestedField, StringType


def main(directory):
    path = directory / "native' export.parquet"
    data = pq.read_table(path)
    fields = [(f.name, f.type, f.metadata.get(b"PARQUET:field_id")) for f in data.schema]
    if fields != [("label", pa.string(), b"2"), ("id", pa.int32(), b"1")]:
        raise ValueError(f"incorrect Parquet footer field identities: {fields}")
    if data.to_pylist() != [{"label": "native", "id": 12}, {"label": None, "id": 13}]:
        raise ValueError("incorrect native Parquet rows")

    catalog = InMemoryCatalog("fixture", warehouse=(directory / "warehouse").as_uri())
    catalog.create_namespace("test")
    table = catalog.create_table("test.exported", Schema(
        NestedField(1, "id", IntegerType()), NestedField(2, "label", StringType()),
    ), properties={"format-version": "2"})
    table.add_files([str(path)])
    old = table.metadata_location
    imported, = (task.file for task in table.scan().plan_files())
    metrics = (imported.record_count, imported.value_counts, imported.null_value_counts,
               imported.lower_bounds, imported.upper_bounds)
    expected = (2, {1: 2, 2: 2}, {1: 0, 2: 1},
                {1: (12).to_bytes(4, "little", signed=True), 2: b"native"},
                {1: (13).to_bytes(4, "little", signed=True), 2: b"native"})
    if metrics != expected:
        raise ValueError(f"incorrect imported file metrics by Iceberg field ID: {metrics}")
    before = sorted(table.scan().to_arrow().to_pylist(), key=lambda r: r["id"])
    if before != [{"id": 12, "label": "native"}, {"id": 13, "label": None}]:
        raise ValueError(f"independent import disagreed: {before}")
    with table.update_schema() as update:
        update.move_first("label")
        update.rename_column("label", "renamed")
    if [(f.field_id, f.name) for f in table.schema().fields] != [(2, "renamed"), (1, "id")]:
        raise ValueError("field IDs or order changed unexpectedly")
    table.append(pa.Table.from_pylist([{"renamed": "independent", "id": 14}],
                                      schema=pa.schema([("renamed", pa.string()), ("id", pa.int32())])))
    after = sorted(table.scan().to_arrow().to_pylist(), key=lambda r: r["id"])
    if after != [{"id": 12, "renamed": "native"}, {"id": 13, "renamed": None},
                 {"id": 14, "renamed": "independent"}]:
        raise ValueError(f"independent evolved scan disagreed: {after}")
    print(json.dumps({"old_metadata": old, "metadata": table.metadata_location}))


if __name__ == "__main__":
    main(Path(sys.argv[1]).resolve())
