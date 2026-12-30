"""Write an offline v2 table and report PyIceberg's independent observations."""

import json
import sys
from collections import Counter
from datetime import date, datetime, time, timezone
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
from pyiceberg.catalog.memory import InMemoryCatalog
from pyiceberg.io.pyarrow import PyArrowFileIO
from pyiceberg.manifest import DATA_FILE_TYPE
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import StaticTable
from pyiceberg.table.locations import SimpleLocationProvider
from pyiceberg.transforms import IdentityTransform
from pyiceberg.types import (
    BinaryType, BooleanType, DateType, DecimalType, DoubleType, FixedType, FloatType, IntegerType, LongType,
    NestedField, StringType, TimeType, TimestampType, TimestamptzType,
)


def verify_manifest_counts(manifest, entries):
    """Check the manifest-list summary against all entries, including tombstones."""
    files, rows = Counter(), Counter()
    for entry in entries:
        status = entry.status.name
        files[status] += 1
        rows[status] += entry.data_file.record_count
    for status in ("added", "existing", "deleted"):
        actual = (getattr(manifest, f"{status}_files_count"), getattr(manifest, f"{status}_rows_count"))
        expected = (files[status.upper()], rows[status.upper()])
        if actual != expected:
            raise ValueError(f"{manifest.manifest_path}: {status} file and row counts {actual}, expected {expected}")


def verify_tombstone(original, deleted):
    # DataFile equality compares only the path. The spec ID comes from the manifest, not the v2 file struct.
    if original.spec_id != deleted.spec_id:
        raise ValueError("tombstone changed original partition spec ID")
    for field in DATA_FILE_TYPE[2].fields:
        if getattr(original, field.name) != getattr(deleted, field.name):
            raise ValueError(f"tombstone changed original {field.name}")


class FixtureFileIO(PyArrowFileIO):
    """Keep native az:// locations in records but route fixture I/O to its private directory."""

    def parse_location(self, location, properties=None):
        prefix = "az://" + self.properties.get("fixture-container", "warehouse") + "/"
        if not location.startswith(prefix):
            raise ValueError(f"unexpected fixture location: {location}")
        root = Path(self.properties["fixture-root"]).resolve()
        path = (root / location[len(prefix):]).resolve()
        if not path.is_relative_to(root):
            raise ValueError("fixture location outside root")
        return "file", "", str(path)


class ManagedLocations(SimpleLocationProvider):
    """Keep partition values in manifests, not in directories beneath the attempt."""

    def new_data_location(self, data_file_name, partition_key=None):
        return super().new_data_location(data_file_name)


def main(directory, azure=False, inherited=False, expire_one=False, nullable=False, identity="long"):
    settings = {"warehouse": directory.as_uri()}
    props = {"format-version": "2"}
    if expire_one:
        props["write.metadata.previous-versions-max"] = "1"
    if azure:
        settings = {"warehouse": "az://warehouse/iceflow", "py-io-impl": "__main__.FixtureFileIO",
                    "fixture-root": str(directory)}
        props["write.py-location-provider.impl"] = "__main__.ManagedLocations"
    catalog = InMemoryCatalog("fixture", **settings)
    catalog.create_namespace("test")
    spec = PartitionSpec(PartitionField(1, 1000, IdentityTransform(), "id_partition"))
    last_us = datetime(1969, 12, 31, 23, 59, 59, 999999)
    epoch = datetime(1970, 1, 1)
    kind, width, initial, additional = {
        "long": (LongType(), pa.int64(), [0, None] if nullable else [1, 2], 3),
        "int": (IntegerType(), pa.int32(), [-2147483648, None], 3),
        "true": (BooleanType(), pa.bool_(), [True, None], False),
        "false": (BooleanType(), pa.bool_(), [False, None], True),
        "compact-zero": (LongType(), pa.int64(), [0], 0),
        "compact-null": (LongType(), pa.int64(), [None], None),
        "compact-mixed": (LongType(), pa.int64(), [None], 0),
        "date": (DateType(), pa.date32(), [last_us.date(), None], date(1970, 1, 1)),
        "time": (TimeType(), pa.time64("us"), [last_us.time(), None], time(0)),
        "timestamp": (TimestampType(), pa.timestamp("us"), [last_us, None], epoch),
        "instant": (TimestamptzType(), pa.timestamp("us", tz="UTC"),
                    [last_us.replace(tzinfo=timezone.utc), None], epoch.replace(tzinfo=timezone.utc)),
    }[identity]
    table = catalog.create_table(
        "test.items", Schema(NestedField(1, "id", kind)), partition_spec=spec,
        properties=props, location=("az://warehouse/iceflow/tables/test/items/attempts/" + "a" * 64 + "/1") if azure else None,
    )
    table.append(pa.table({"id": pa.array(initial, type=width)}))
    old_metadata = table.metadata_location
    if inherited or nullable:
        table.append(pa.table({"id": pa.array([additional], type=width)}))
    else:
        table.delete("id = 1")
    snapshots = table.snapshots()
    if len(snapshots) != 2:
        raise ValueError(f"expected two snapshots, got {len(snapshots)}")
    observations = []
    head_rows = initial + [additional] if inherited or nullable else [2]
    for snap, expected in zip(snapshots, (initial, head_rows), strict=True):
        scan = table.scan(snapshot_id=snap.snapshot_id)
        paths = sorted(task.file.file_path for task in scan.plan_files())
        order = lambda value: (value is None, value)
        if sorted(scan.to_arrow()["id"].to_pylist(), key=order) != sorted(expected, key=order) or len(paths) != len(expected):
            raise ValueError("unexpected Parquet rows or live data files")
        manifests = [m.manifest_path for m in snap.manifests(table.io)]
        observations.append(dict(id=snap.snapshot_id, list=snap.manifest_list, manifests=manifests, data=paths))
    if inherited:
        first, head = snapshots
        if first.snapshot_id not in {m.added_snapshot_id for m in head.manifests(table.io)}:
            raise ValueError("expected the append to reuse a manifest from its parent")
    print(json.dumps(dict(metadata=table.metadata_location, old_metadata=old_metadata,
                          uuid=str(table.metadata.table_uuid), snapshots=observations)))


def protected_flat(directory, base, partitioned=False, name="items", join_profile=""):
    """Write an off-cloud fixture using the caller's exact managed Blob names inside native records."""
    container = base.removeprefix("az://").split("/", 1)[0]
    catalog = InMemoryCatalog("flat", warehouse=base, **{"py-io-impl": "__main__.FixtureFileIO",
                              "fixture-root": str(directory), "fixture-container": container})
    catalog.create_namespace("sales")
    spec = PartitionSpec(PartitionField(1, 1000, IdentityTransform(), "id_partition")) if partitioned else PartitionSpec()
    fields = [NestedField(1, "id", IntegerType() if join_profile == "schema-edit" else LongType())]
    if join_profile in ("schema-float", "schema-infinity"):
        fields = [NestedField(1, "id", FloatType())]
    if join_profile == "schema-decimal":
        fields = [NestedField(1, "id", DecimalType(9, 4))]
    update_rows = join_profile in ("self-update", "gc-enabled", "composite-child", "one-sibling", "required-tail")
    if update_rows:
        fields.extend([NestedField(2, "parent", LongType(), required=join_profile == "required-tail"),
                       NestedField(3, "next_id", LongType())])
    compact = join_profile in ("compaction", "compaction-identity")
    if compact:
        fields.append(NestedField(2, "marker", LongType()))
        if join_profile == "compaction-identity":
            fields.append(NestedField(3, "region", LongType()))
            spec = PartitionSpec(PartitionField(3, 1000, IdentityTransform(), "region_identity"))
    if join_profile == "pair-bytes":
        fields.append(NestedField(2, "note", StringType()))
    fixed_edit = join_profile in ("drop-fixed", "rename-order-fixed")
    if join_profile in ("binary-read", "fixed-read") or fixed_edit:
        fields.append(NestedField(2, "old_payload", BinaryType() if join_profile == "binary-read" else FixedType(16)))
    if join_profile == "decimal-read":
        fields.append(NestedField(2, "old_amount", DecimalType(9, 4)))
    if join_profile == "float-read":
        fields.append(NestedField(2, "old_value", FloatType()))
    evolved_restore = join_profile in ("evolved-restore", "evolved-restore-empty", "schema-swap", "restore-retention")
    props = {"format-version": "2"}
    if fixed_edit:
        props.update({"write.metadata.metrics.column.id": "none", "write.metadata.metrics.column.old_payload": "counts",
                      "write.parquet.bloom-filter-enabled.column.id": "false", "write.parquet.stats-enabled.column.old_payload": "TRUE",
                      "write.target-file-size-bytes": "1048576", "write.delete.target-file-size-bytes": "524288",
                      "history.expire.min-snapshots-to-keep": "4", "history.expire.max-snapshot-age-ms": "86400000", "gc.enabled": "false",
                      "write.metadata.previous-versions-max": "1", "write.metadata.delete-after-commit.enabled": "false"})
    elif join_profile == "restore-retention":
        props.update({"history.expire.min-snapshots-to-keep": "2", "gc.enabled": "true", "write.metadata.previous-versions-max": "7",
                      "write.metadata.metrics.default": "full"})
    elif not evolved_restore:
        props["write.py-location-provider.impl"] = "__main__.ManagedLocations"
        if join_profile == "row-groups":
            props["write.parquet.row-group-limit"] = "2"
        elif join_profile == "gc-enabled":
            props["gc.enabled"] = "true"
    table = catalog.create_table(
        "sales." + name, Schema(*fields),
        partition_spec=spec,
        properties=props,
        location=base.rstrip("/") + "/tables/sales/" + name + "/attempts/" + "b" * 64 + "/1",
    )
    if join_profile == "float-read":
        narrow = pa.array([0x80000000, 1, None], pa.uint32()).view(pa.float32())
        table.append(pa.table({"id": [1, 2, 3], "old_value": narrow}))
        old = table.metadata_location
        with table.update_schema() as edit:
            edit.update_column("old_value", field_type=DoubleType())
            edit.rename_column("old_value", "wide")
        table.append(pa.table({"id": [4, 5, 6], "wide": [1.0 + 2.0**-52, 0.0, 2.0**-149]}))
        print(json.dumps(dict(uuid=str(table.metadata.table_uuid), old=old, current=table.metadata_location)))
        return
    if join_profile == "schema-decimal":
        typ = pa.decimal128(9, 4)
        table.append(pa.table({"id": pa.array([Decimal("-99999.9999"), None], typ)}))
        old = table.metadata_location
        table.append(pa.table({"id": pa.array([Decimal("0.0000"), Decimal("99999.9999")], typ)}))
        print(json.dumps(dict(uuid=str(table.metadata.table_uuid), old=old, current=table.metadata_location)))
        return
    if join_profile == "decimal-read":
        table.append(pa.table({"id": [1, 2], "old_amount": pa.array([Decimal("-1.0001"), None], pa.decimal128(9, 4))}))
        old = table.metadata_location
        with table.update_schema() as edit:
            edit.update_column("old_amount", field_type=DecimalType(38, 4))
            edit.rename_column("old_amount", "amount")
        values = [Decimal("-9999999999999999999999999999999999.9999"), Decimal("12.3400")]
        table.append(pa.table({"id": [3, 4], "amount": pa.array(values, pa.decimal128(38, 4))}))
        print(json.dumps(dict(uuid=str(table.metadata.table_uuid), old=old, current=table.metadata_location)))
        return
    if fixed_edit:
        old = table.metadata_location
        values = [None, bytes(16), bytes(16), b"\xff\x00abcdefghijklmn"]
        table.append(pa.table({"id": [1, 2, 3, 4], "old_payload": pa.array(values, pa.binary(16))}))
        print(json.dumps(dict(uuid=str(table.metadata.table_uuid), old=old, current=table.metadata_location)))
        return
    if join_profile in ("binary-read", "fixed-read"):
        payload = (pa.array([None, b"\xff\x00abcdefghijklmn", bytes(16)], pa.binary(16)) if join_profile == "fixed-read" else
                   pa.array([None, b"\xff\x00\x80", b""], pa.binary()))
        table.append(pa.table({"id": [3, 1, 2], "old_payload": payload}))
        old = table.metadata_location
        with table.update_schema() as edit:
            edit.rename_column("old_payload", "payload")
        print(json.dumps(dict(uuid=str(table.metadata.table_uuid), old=old, current=table.metadata_location)))
        return
    if join_profile == "row-groups":
        old = table.metadata_location
        table.append(pa.table({"id": pa.array([1, None, 2, 1, 3], type=pa.int64())}))
        print(json.dumps(dict(uuid=str(table.metadata.table_uuid), old=old, current=table.metadata_location)))
        return
    if update_rows:
        arrow_schema = pa.schema([pa.field(f.name, pa.int64(), nullable=not f.required) for f in fields])
        first_next = pa.array([None if join_profile == "one-sibling" else 2], type=pa.int64())
        table.append(pa.table({"id": [1], "parent": [1], "next_id": first_next}, schema=arrow_schema))
        old = table.metadata_location
        if join_profile == "composite-child":
            table.append(pa.table({"id": [2, 2, 2], "parent": [1, 3, 5], "next_id": [1, None, 1]}))
        else:
            table.append(pa.table({"id": [2], "parent": [1], "next_id": [1]}, schema=arrow_schema))
        print(json.dumps(dict(uuid=str(table.metadata.table_uuid), old=old, current=table.metadata_location)))
        return
    if join_profile == "pair-bytes":
        table.append(pa.table({"id": [0], "note": [""]}))
        old = table.metadata_location
        table.append(pa.table({"id": list(range(1, 32)), "note": [""] * 31}))
        print(json.dumps(dict(uuid=str(table.metadata.table_uuid), old=old, current=table.metadata_location)))
        return
    if join_profile in ("schema-float", "schema-infinity"):
        table.append(pa.table({"id": pa.array([0x80000000, None], pa.uint32()).view(pa.float32())}))
        old = table.metadata_location
        last = 0x7f800000 if join_profile == "schema-infinity" else 0x7f7fffff
        table.append(pa.table({"id": pa.array([1, last], pa.uint32()).view(pa.float32())}))
        print(json.dumps(dict(uuid=str(table.metadata.table_uuid), old=old, current=table.metadata_location)))
        return
    if join_profile == "schema-edit":
        table.append(pa.table({"id": pa.array([-(2**31)], type=pa.int32())}))
        old = table.metadata_location
        table.append(pa.table({"id": pa.array([2**31 - 1], type=pa.int32())}))
        print(json.dumps(dict(uuid=str(table.metadata.table_uuid), old=old, current=table.metadata_location)))
        return
    if compact:
        region = {"region": [0, 0]} if join_profile == "compaction-identity" else {}
        table.append(pa.table({"id": pa.array([1, None], type=pa.int64()), "marker": [17, -8], **region}))
        table.append(pa.table({"id": [1, -3], "marker": [17, None], **region}))
        with table.update_sort_order() as edit:
            edit.desc("marker", IdentityTransform())
        old = table.metadata_location
        table.update_sort_order().commit()
        with table.update_spec() as edit:
            edit.add_identity("marker")
        with table.update_spec() as edit:
            edit.remove_field("marker")
        print(json.dumps(dict(uuid=str(table.metadata.table_uuid), old=old, current=table.metadata_location)))
        return
    if evolved_restore:
        table.append(pa.table({"id": pa.array([1, None, 1], type=pa.int64())}))
        old = table.metadata_location
        with table.update_schema() as edit:
            edit.rename_column("id", "renamed")
            edit.add_column("marker", LongType())
        table.append(pa.table({"renamed": [3], "marker": [17]}))
        if join_profile == "restore-retention":
            table.manage_snapshots().create_tag(table.current_snapshot().snapshot_id, "before-overwrite",
                                                max_ref_age_ms=604800000).commit()
        table.overwrite(pa.table({"renamed": [2], "marker": [91]}))
        if join_profile == "schema-swap":
            with table.transaction() as txn:
                txn.set_properties({"write.metadata.metrics.column.renamed": "counts", "write.metadata.metrics.column.marker": "none"})
        if join_profile == "restore-retention":
            with table.transaction() as txn:
                txn.set_properties({"history.expire.min-snapshots-to-keep": "5", "history.expire.max-snapshot-age-ms": "86400000",
                                    "gc.enabled": "false", "write.metadata.previous-versions-max": "2",
                                    "write.metadata.delete-after-commit.enabled": "false", "write.metadata.metrics.default": "counts"})
        if join_profile == "evolved-restore-empty":
            table.delete("renamed = 2")
        print(json.dumps(dict(uuid=str(table.metadata.table_uuid), old=old, current=table.metadata_location)))
        return
    if join_profile in ("restore-shift", "restore-empty"):
        table.append(pa.table({"id": [1]}))
        old = table.metadata_location
        if join_profile == "restore-empty":
            table.delete("id = 1")
        else:
            table.overwrite(pa.table({"id": [2]}))
        print(json.dumps(dict(uuid=str(table.metadata.table_uuid), old=old, current=table.metadata_location)))
        return
    if join_profile:
        rows = {"left": [1, 2, 2, None], "right": [2, 2, None], "wide": [2] * 65, "empty": []}[join_profile]
        # A separate initial file lets empty retain a real schema and a real deleted data file.
        table.append(pa.table({"id": [-1]}))
        old = table.metadata_location
        table.delete("id = -1")
        if rows:
            table.append(pa.table({"id": pa.array(rows, type=pa.int64())}))
        if table.scan().to_arrow()["id"].to_pylist() != rows:
            raise ValueError("unexpected join fixture rows")
        print(json.dumps(dict(uuid=str(table.metadata.table_uuid), old=old, current=table.metadata_location)))
        return
    table.append(pa.table({"id": [1]}))
    table.append(pa.table({"id": [2]}))
    old = table.metadata_location
    if sorted(table.scan().to_arrow()["id"].to_pylist()) != [1, 2]:
        raise ValueError("unexpected historical rows")
    table.delete("id = 1")
    name = "id"
    if partitioned:
        name = "item_id"
        with table.update_schema() as update:
            update.rename_column("id", name)
    if table.scan().to_arrow()[name].to_pylist() != [2]:
        raise ValueError("unexpected current rows")
    print(json.dumps(dict(uuid=str(table.metadata.table_uuid), old=old, current=table.metadata_location)))


def check_identity(directory, parent_location, child_location, merge=False):
    """Read both snapshots, compare the emitted tuple and its measured bounds to the original PyIceberg descriptor."""
    settings = {"py-io-impl": "__main__.FixtureFileIO", "fixture-root": str(directory)}
    parent, child = (StaticTable.from_metadata(loc, settings) for loc in (parent_location, child_location))
    before = parent.scan().to_arrow()["id"]
    expected = before.drop_null()
    after = child.scan().to_arrow()["id"]
    historical = child.scan(snapshot_id=parent.current_snapshot().snapshot_id).to_arrow()["id"]
    original = {task.file.file_path: task.file for task in parent.scan().plan_files()}
    if merge:
        added, = (task.file for task in child.scan().plan_files())
        key, = {f.partition[0] for f in original.values()}
        if (len(original) != 2 or before.to_pylist() != [key, key] or not after.equals(before)
                or not historical.equals(before) or added.record_count != 2 or added.partition[0] != key
                or child.current_snapshot().summary.operation.value != "replace"):
            raise ValueError("compaction changed the identity tuple or duplicated rows")
    else:
        check_identity_survivor(before, expected, after, historical, original, child)
    entries = [e for m in child.current_snapshot().manifests(child.io)
               for e in m.fetch_manifest_entry(child.io, discard_deleted=False)]
    deleted = {e.data_file.file_path: e.data_file.partition[0] for e in entries if e.status.name == "DELETED"}
    if len(entries) != 3 or deleted != {path: f.partition[0] for path, f in original.items()}:
        raise ValueError("incorrect typed tombstones")


def check_identity_survivor(before, expected, after, historical, original, child):
    """Verify one non-NULL survivor and the addition's native metrics."""
    if (len(before) != 2 or len(expected) != 1 or not after.equals(expected) or historical.null_count != 1
            or not historical.drop_null().equals(expected)):
        raise ValueError("replacement lost the typed survivor or changed the historical scan")
    survivor, = (f for f in original.values() if f.partition[0] is not None)
    added, = (task.file for task in child.scan().plan_files())
    if (added.partition[0] != survivor.partition[0] or added.record_count != 1
            or added.lower_bounds != survivor.lower_bounds or added.upper_bounds != survivor.upper_bounds):
        raise ValueError("replacement identity or column bounds differ from the original PyIceberg descriptor")


if __name__ == "__main__":
    directory = Path(sys.argv[1]).resolve()
    if sys.argv[2:3] in (["check-identity"], ["check-identity-merge"]):
        check_identity(directory, *sys.argv[3:], merge=sys.argv[2] == "check-identity-merge")
    elif sys.argv[2:3] == ["protected-flat"]:
        protected_flat(directory, sys.argv[3], sys.argv[4:] == ["long-identity"])
    elif sys.argv[2:3] == ["protected-join"]:
        protected_flat(directory, sys.argv[3], name=sys.argv[4], join_profile=sys.argv[5])
    else:
        mode = sys.argv[2] if len(sys.argv) > 2 else ""
        typed = mode.startswith("azure-")
        main(directory, azure=mode == "azure" or typed, inherited=mode == "inherited", expire_one=mode == "one-previous-version",
             nullable=mode == "nullable" or typed, identity=mode.removeprefix("azure-") if typed else "long")
