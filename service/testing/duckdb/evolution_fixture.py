"""Write two generations of Parquet files with renamed, promoted and replaced fields."""

import json
import sys
from pathlib import Path

import pyarrow as pa
from pyiceberg.catalog.memory import InMemoryCatalog
from pyiceberg.schema import Schema
from pyiceberg.types import IntegerType, LongType, NestedField, StringType


def main(directory):
    catalog = InMemoryCatalog("fixture", warehouse=directory.as_uri())
    catalog.create_namespace("test")
    table = catalog.create_table("test.evolved", Schema(
        NestedField(1, "id", IntegerType()), NestedField(2, "label", StringType()),
        NestedField(3, "replaced", StringType()),
    ), properties={"format-version": "2"})
    table.append(pa.table({"id": pa.array([1], type=pa.int32()), "label": ["before"], "replaced": ["old ID"]}))
    old = table.metadata_location
    if table.scan().to_arrow().to_pylist() != [{"id": 1, "label": "before", "replaced": "old ID"}]:
        raise ValueError("old data mismatch")
    with table.update_schema() as update:
        update.rename_column("id", "record_number")
        update.update_column("id", field_type=LongType())
        update.delete_column("replaced")
    with table.update_schema() as update:
        update.add_column("replaced", StringType())
        update.move_first("replaced")
    schema = table.schema()
    if [(f.field_id, f.name) for f in schema.fields] != [(4, "replaced"), (1, "record_number"), (2, "label")]:
        raise ValueError(f"unexpected evolved field IDs: {schema}")
    table.append(pa.table({"replaced": ["new ID"], "record_number": [4294967300], "label": ["after"]}))
    got = sorted(table.scan().to_arrow().to_pylist(), key=lambda row: row["record_number"])
    if got != [{"replaced": None, "record_number": 1, "label": "before"},
               {"replaced": "new ID", "record_number": 4294967300, "label": "after"}]:
        raise ValueError(f"independent reader did not preserve field IDs: {got}")
    print(json.dumps({"old_metadata": old, "metadata": table.metadata_location}))


if __name__ == "__main__":
    main(Path(sys.argv[1]).resolve())
