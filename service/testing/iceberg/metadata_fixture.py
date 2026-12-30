"""Write two exact v2 metadata paths and check their current schemas with PyIceberg."""

import sys
from importlib.metadata import version
from pathlib import Path
from uuid import UUID

from pyiceberg.partitioning import PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table.metadata import TableMetadataUtil, new_table_metadata
from pyiceberg.table.sorting import SortOrder
from pyiceberg.types import IntegerType, LongType, NestedField, StringType


def check_predecessor_log(parent, child, parent_location):
    history = child.metadata.metadata_log
    if not history or history[-1].metadata_file != parent_location or history[-1].timestamp_ms != parent.metadata.last_updated_ms:
        raise ValueError("child did not record its exact predecessor and update time")
    limit = max(1, int(parent.metadata.properties.get("write.metadata.previous-versions-max", "100")))
    if history != [*parent.metadata.metadata_log, history[-1]][-limit:]:
        raise ValueError("child changed the retained metadata log suffix")


def main(directory):
    if version("pyiceberg") != "0.12.0":
        raise ValueError("the metadata gate requires PyIceberg 0.12.0")
    old = new_table_metadata(
        schema=Schema(
            NestedField(1, "id", IntegerType(), required=True),
            NestedField(2, "obsolete", StringType(), required=False),
            NestedField(3, "label", StringType(), required=False),
        ),
        partition_spec=PartitionSpec(),
        sort_order=SortOrder(),
        location=directory.as_uri(),
        properties={"format-version": "2"},
        table_uuid=UUID("d13d146a-8790-4b2b-a8c0-7de1e652aea9"),
    )
    evolved = Schema(
        NestedField(3, "label", StringType(), required=False),
        NestedField(4, "note", StringType(), required=False),
        NestedField(1, "renamed", LongType(), required=True),
        schema_id=1,
    )
    new = old.model_copy(update={
        "schemas": [*old.schemas, evolved],
        "current_schema_id": 1,
        "last_column_id": 4,
    })
    for path, metadata, expected in [
        (directory / "old.metadata.json", old, [
            (1, "id", "int", True), (2, "obsolete", "string", False), (3, "label", "string", False),
        ]),
        (directory / "new.metadata.json", new, [
            (3, "label", "string", False), (4, "note", "string", False), (1, "renamed", "long", True),
        ]),
    ]:
        path.write_text(metadata.model_dump_json(by_alias=True), encoding="utf-8")
        observed = TableMetadataUtil.parse_raw(path.read_text(encoding="utf-8"))
        schema = observed.schema()
        fields = [(f.field_id, f.name, str(f.field_type), f.required) for f in schema.fields]
        if fields != expected or observed.format_version != 2 or observed.table_uuid != old.table_uuid:
            raise ValueError(f"{path.name}: unexpected metadata: {fields}")


def check_restored(directory):
    """Reopen all three exact versions without rewriting the fixture or trusting the Go builder."""
    old, newer, child = [TableMetadataUtil.parse_raw((directory / f"{name}.metadata.json").read_text())
                         for name in ("old", "new", "restored")]
    if child.schema() != old.schema() or child.schema() == newer.schema() or child.schemas != newer.schemas:
        raise ValueError("the child must select the old schema without rolling back the newer registry")
    if old.last_column_id != 3 or newer.last_column_id != 4 or child.last_column_id != 4:
        raise ValueError("the historical schema selection rolled back the column allocator")
    if child.table_uuid != newer.table_uuid or child.location != newer.location or child.current_snapshot_id is not None:
        raise ValueError("the empty table's identity or data changed")
    if not child.metadata_log or child.metadata_log[-1].metadata_file != str(directory / "new.metadata.json"):
        raise ValueError("the child must descend from the newer version")


if __name__ == "__main__":
    if sys.argv[2:] == ["check-restored"]:
        check_restored(Path(sys.argv[1]))
    else:
        main(Path(sys.argv[1]))
