"""Write case-distinct fields and verify their independent values before and after a reorder."""

import json
import sys
from pathlib import Path

import pyarrow as pa
from pyiceberg.catalog.memory import InMemoryCatalog
from pyiceberg.expressions import IsNull
from pyiceberg.schema import Schema
from pyiceberg.types import NestedField, StringType


def main(directory):
    catalog = InMemoryCatalog("fixture", warehouse=directory.as_uri())
    catalog.create_namespace("test")
    table = catalog.create_table("test.exact_names", Schema(
        NestedField(1, "x", StringType()), NestedField(2, "X", StringType()),
        NestedField(3, "x_1", StringType()),
    ), properties={"format-version": "2"})
    first = {"x": "A lower", "X": "A upper", "x_1": "A suffix"}
    second = {"x": "B lower", "X": "B upper", "x_1": "B suffix"}
    old_null = {"x": "C lower", "X": None, "x_1": "C suffix"}
    new_null = {"x": None, "X": "D upper", "x_1": "D suffix"}
    table.append(pa.Table.from_pylist([first, old_null]))
    old = table.metadata_location
    if sorted(table.scan().to_arrow().to_pylist(), key=lambda r: r["x_1"]) != [first, old_null]:
        raise ValueError("old case-sensitive scan mismatch")
    with table.update_schema() as update:
        update.move_first("X")
    if [(f.field_id, f.name) for f in table.schema().fields] != [(2, "X"), (1, "x"), (3, "x_1")]:
        raise ValueError("reorder did not preserve the field IDs")
    table.append(pa.Table.from_pylist([second, new_null]))
    if sorted(table.scan().to_arrow().to_pylist(), key=lambda r: r["x_1"]) != [first, second, old_null, new_null]:
        raise ValueError("evolved case-sensitive scan mismatch")
    for field, expected in (("x", new_null), ("X", old_null)):
        if table.scan(row_filter=IsNull(field), case_sensitive=True).to_arrow().to_pylist() != [expected]:
            raise ValueError(f"case-sensitive NULL filter mismatch for {field}")
    print(json.dumps({"old_metadata": old, "metadata": table.metadata_location}))


if __name__ == "__main__":
    main(Path(sys.argv[1]).resolve())
