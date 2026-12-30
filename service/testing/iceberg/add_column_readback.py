"""Scan unchanged fixture data through a local schema preview and its parent."""

import os
import sys
from collections import Counter
from decimal import Decimal
from math import inf, nextafter
from urllib.parse import urlsplit

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from pyiceberg.conversions import from_bytes
from pyiceberg.expressions import EqualTo, In, IsNull, LessThan, LessThanOrEqual, NotNull
from pyiceberg.io.pyarrow import ArrowScan
from pyiceberg.table import DataScan, StaticTable
from pyiceberg.table.metadata import TableMetadataUtil
from pyiceberg.types import DecimalType, DoubleType, LongType

from manifest_fixture import FixtureFileIO
from metadata_fixture import check_predecessor_log


def verify(directory, location, edit):
    settings = {"py-io-impl": "manifest_fixture.FixtureFileIO", "fixture-root": directory,
                "fixture-container": urlsplit(location).netloc}
    parent = StaticTable.from_metadata(location, settings)
    if not isinstance(parent.io, FixtureFileIO):
        raise ValueError("fixture scans require private FileIO")
    child = StaticTable(identifier=("preview",), metadata=TableMetadataUtil.parse_raw(sys.stdin.read()),
                        metadata_location="memory:add-preview", io=parent.io, catalog=parent.catalog)
    if child.metadata.schemas[:-1] != parent.metadata.schemas:
        raise ValueError("changed retained schema")
    if child.schema().schema_id != max(s.schema_id for s in parent.metadata.schemas) + 1:
        raise ValueError("wrong allocated or selected schema")
    check_predecessor_log(parent, child, location)
    if child.snapshots() != parent.snapshots() or child.current_snapshot() != parent.current_snapshot():
        raise ValueError("schema edit changed a native snapshot")
    if (child.history() != parent.history() or child.metadata.refs != parent.metadata.refs
            or child.metadata.last_sequence_number != parent.metadata.last_sequence_number):
        raise ValueError("metadata-only schema edit changed snapshot history, references or the sequence watermark")
    before, after = parent.scan().to_arrow(), child.scan().to_arrow()
    old, new = before.to_pylist(), after.to_pylist()
    if edit in ("promote", "promote-float", "promote-infinity", "promote-decimal"):
        historical = child.scan(snapshot_id=parent.current_snapshot().snapshot_id).to_arrow()
        if historical.schema != before.schema:
            raise ValueError("explicit snapshot read after promotion must still use the original field type")
        original, retained = (table.column("id").combine_chunks() for table in (before, historical))
        if pa.types.is_float32(original.type):
            # Scalar float equality would allow a historical -0 to be replaced by +0.
            original, retained = original.view(pa.uint32()), retained.view(pa.uint32())
        if Counter(original.to_pylist()) != Counter(retained.to_pylist()):
            raise ValueError("promotion changed the original snapshot's values or multiplicities")
    if edit in ("rename-order-fixed", "drop-fixed") and not parent.metadata.metadata_log:
        raise ValueError("fixed schema edits must exercise truncation of the parent's metadata log")
    if edit == "swap":
        prior = child.scan(snapshot_id=parent.current_snapshot().snapshot_id).to_arrow()
        prefix = "write.metadata.metrics.column."
        if (parent.metadata.properties != {prefix + "renamed": "counts", prefix + "marker": "none"}
                or child.metadata.properties != {prefix + "renamed": "none", prefix + "marker": "counts"}):
            raise ValueError("rename swap must exchange the write overrides with their stable IDs")
        fields = child.schema().fields
        if (old != [{"renamed": 2, "marker": 91}] or new != [{"marker": 2, "renamed": 91}]
                or prior.to_pylist() != old or prior.column_names != before.column_names
                or [f.field_id for f in fields] != [1, 2] or after.column_names != ["marker", "renamed"]
                or child.metadata.last_column_id != parent.metadata.last_column_id):
            raise ValueError("rename sequence must publish only its final schema, keeping values with field IDs")
        snapshot = parent.current_snapshot().snapshot_id
        original, = parent.scan(snapshot_id=snapshot).plan_files()
        retained, = child.scan(snapshot_id=snapshot).plan_files()
        if original.file.file_path != retained.file.file_path:
            raise ValueError("historical swap preview did not retain the original data file")
        bounds = {}
        for schema in (parent.schema(), child.schema()):
            field = schema.find_field("renamed")
            bounds[field.field_id] = tuple(from_bytes(field.field_type, metric[field.field_id])
                                           for metric in (retained.file.lower_bounds, retained.file.upper_bounds))
        if bounds != {1: (2, 2), 2: (91, 91)}:
            raise ValueError(f"unexpected stable-ID bounds on the retained swap file: {bounds}")
        # Diagnostic only: vary just the in-memory default schema, never the stored preview or the real historical scan.
        snapshot_schema = parent.current_snapshot().schema_id
        if snapshot_schema is None or snapshot_schema == child.metadata.current_schema_id:
            raise ValueError("swap control requires a recorded snapshot schema different from the preview default")
        historical_default = child.metadata.model_copy(update={"current_schema_id": snapshot_schema})
        file_path = child.io.parse_location(retained.file.file_path)[2]
        footer = pq.read_schema(file_path)
        physical = {int(field.metadata[b"PARQUET:field_id"]): field.name for field in footer}
        if len(physical) != len(footer) or set(physical) != {1, 2}:
            raise ValueError(f"swap requires two distinct physical field IDs: {footer}")
        differences = []
        for version, table, at, key, marker in (
            ("parent", parent, None, 2, 91),
            ("preview", child, None, 91, 2),
            ("historical preview", child, snapshot, 2, 91),
        ):
            schema = table.schema() if at is None else table.schemas()[snapshot_schema]
            predicate_name = physical[schema.find_field("renamed").field_id]
            projected_name = physical[schema.find_field("marker").field_id]
            for literal in (2, 91):
                expected = [{"marker": marker}] if literal == key else []
                raw = pq.read_table(file_path, columns=[projected_name], filters=[(predicate_name, "=", literal)])
                if raw.rename_columns(["marker"]).to_pylist() != expected:
                    raise ValueError(f"{version}: physical field-ID read for renamed = {literal} differed from {expected}")
                if at is not None:
                    projected = prior.filter(pc.equal(prior["renamed"], literal)).select(["marker"])
                    if projected.to_pylist() != expected:
                        raise ValueError(f"{version}: filtering materialized historical rows did not yield {expected}")
                    control = DataScan(historical_default, table.io, snapshot_id=at, row_filter=EqualTo("renamed", literal),
                                       selected_fields=("marker",))
                    paths = [task.file.file_path for task in control.plan_files()]
                    rows = control.to_arrow()
                    if (paths != ([original.file.file_path] if literal == key else [])
                            or rows.column_names != ["marker"] or rows.to_pylist() != expected):
                        raise ValueError(f"historical-default control: renamed = {literal} planned {paths}, "
                                         f"returned {rows.column_names} {rows.to_pylist()}, expected {expected}")
                    if os.environ.get("ICEFLOW_STRICT_HISTORICAL_SWAP") != "1":
                        continue
                predicate = EqualTo("renamed", literal)
                scan = table.scan(snapshot_id=at, row_filter=predicate, selected_fields=("marker",))
                planned = [task.file.file_path for task in scan.plan_files()]
                expected_paths = [original.file.file_path] if literal == key else []
                result = scan.to_arrow()
                # Read the same unfiltered task even if file planning would have pruned it.
                direct = ArrowScan(table.metadata, table.io, scan.projection(), predicate).to_table([retained])
                if direct.column_names != ["marker"] or direct.to_pylist() != expected:
                    differences.append(f"{version}: retained-file read for renamed = {literal} "
                                       f"returned {direct.column_names} {direct.to_pylist()}, expected ['marker'] {expected}")
                if planned != expected_paths or result.column_names != ["marker"] or result.to_pylist() != expected:
                    differences.append(f"{version}: renamed = {literal} with ID bounds {bounds} "
                                       f"planned {planned}, expected {expected_paths}; "
                                       f"returned {result.column_names} {result.to_pylist()}, expected ['marker'] {expected}")
        if differences:
            raise ValueError("; ".join(differences))
        return
    if edit in ("reorder-decimal", "rename-order-fixed"):
        prior = child.scan(snapshot_id=parent.current_snapshot().snapshot_id).to_arrow()
        value, name = ("amount", "amount") if edit == "reorder-decimal" else ("old_payload", "payload")
        if edit == "rename-order-fixed" and child.metadata.properties != {
                "write.metadata.metrics.column.id": "none", "write.metadata.metrics.column.payload": "counts",
                "write.parquet.bloom-filter-enabled.column.id": "false", "write.parquet.stats-enabled.column.payload": "TRUE",
                "write.target-file-size-bytes": "1048576", "write.delete.target-file-size-bytes": "524288",
                "history.expire.min-snapshots-to-keep": "4", "history.expire.max-snapshot-age-ms": "86400000", "gc.enabled": "false",
                "write.metadata.previous-versions-max": "1", "write.metadata.delete-after-commit.enabled": "false"}:
            raise ValueError("rename and reorder must preserve retention settings and both write overrides by field ID")
        key, field = parent.schema().fields
        if (after.column_names != [name, "id"] or before.column_names != ["id", value]
                or child.schema().fields != (field.model_copy(update={"name": name}), key)
                or child.metadata.last_column_id != parent.metadata.last_column_id
                or not after.select(["id", name]).rename_columns(["id", value]).sort_by("id").equals(before.sort_by("id"))
                or not prior.sort_by("id").equals(before.sort_by("id"))):
            raise ValueError("REORDER changed field bindings, row values or the historical projection")
        if edit == "reorder-decimal":
            first_snapshot = parent.current_snapshot().parent_snapshot_id
            first = [task.file.file_path for task in parent.scan(snapshot_id=first_snapshot).plan_files()]
            both = [task.file.file_path for task in parent.scan().plan_files()]
            second = [path for path in both if path not in first]
            if len(first) != 1 or len(second) != 1 or len(both) != 2:
                raise ValueError("decimal reorder fixture needs one original and one widened file")
            minimum = Decimal("-9999999999999999999999999999999999.9999")
            for predicate, paths, ids in ((IsNull("amount"), first, [2]),
                                          (LessThan("amount", minimum), [], []),
                                          (LessThanOrEqual("amount", minimum), second, [3]),
                                          (EqualTo("amount", Decimal("-1.0001")), both, [1]),
                                          (EqualTo("amount", Decimal("12.3400")), second, [4]),
                                          (EqualTo("amount", Decimal("12.3399")), second, []),
                                          (IsNull("amount") | EqualTo("amount", Decimal("12.3400")), both, [2, 4]),
                                          (IsNull("amount") | EqualTo("amount", Decimal("12.3401")), first, [2])):
                for table in (parent, child):
                    scan = table.scan(row_filter=predicate, selected_fields=("id",))
                    planned = sorted(task.file.file_path for task in scan.plan_files())
                    result = scan.to_arrow()
                    if planned != sorted(paths) or result.column_names != ["id"] or sorted(result["id"].to_pylist()) != ids:
                        raise ValueError(f"decimal reorder {predicate}: planned {planned}, projected {result}")
        else:
            source, = (task.file for task in parent.scan().plan_files())
            if (source.value_counts.get(field.field_id) != 4 or source.null_value_counts.get(field.field_id) != 1
                    or field.field_id in (source.lower_bounds or {}) or field.field_id in (source.upper_bounds or {})):
                raise ValueError("fixed rename fixture needs counts without value bounds on the renamed field")
            endpoint = b"\xff\x00abcdefghijklmn"
            for table, column in ((parent, value), (child, name)):
                for predicate, ids in ((IsNull(column), [1]), (EqualTo(column, bytes(16)), [2, 3]),
                                       (EqualTo(column, endpoint), [4]), (EqualTo(column, b"\xff\x00abcdefghijklmX"), []),
                                       (LessThan(column, endpoint), [2, 3]), (LessThanOrEqual(column, endpoint), [2, 3, 4])):
                    scan = table.scan(row_filter=predicate, selected_fields=("id",))
                    paths = [task.file.file_path for task in scan.plan_files()]
                    result = scan.to_arrow().sort_by("id")
                    if paths != [source.file_path] or result.column_names != ["id"] or result["id"].to_pylist() != ids:
                        raise ValueError(f"{edit}: {predicate} planned {paths} and returned {result}")
        return
    if edit in ("reorder", "rename-order", "around-order", "back-order"):
        prior = child.scan(snapshot_id=parent.current_snapshot().snapshot_id).to_arrow()
        key = "renamed" if edit in ("reorder", "back-order") else "customer"
        marker = "renamed" if edit == "around-order" else "marker"
        ordered = tuple(reversed(parent.schema().fields))
        names = [marker, key]
        if edit == "back-order":
            marker = "second"
            ordered = parent.schema().fields
            names = [key, marker]
        expected_fields = tuple(f.model_copy(update={"name": key if f.field_id == 1 else marker})
                                for f in ordered)
        if (old != [{"renamed": 2, "marker": 91}] or new != [{marker: 91, key: 2}] or prior.to_pylist() != old
                or before.column_names != ["renamed", "marker"] or prior.column_names != before.column_names
                or after.column_names != names or child.schema().fields != expected_fields
                or child.metadata.last_column_id != parent.metadata.last_column_id):
            raise ValueError("REORDER must preserve values by ID and the original snapshot's field order")
        return
    if edit == "drop-fixed":
        prior = child.scan(snapshot_id=parent.current_snapshot().snapshot_id).to_arrow()
        sibling = {"write.metadata.metrics.column.old_payload": "counts",
                   "write.parquet.stats-enabled.column.old_payload": "TRUE",
                   "write.target-file-size-bytes": "1048576", "write.delete.target-file-size-bytes": "524288",
                   "history.expire.min-snapshots-to-keep": "4", "history.expire.max-snapshot-age-ms": "86400000", "gc.enabled": "false",
                   "write.metadata.previous-versions-max": "1", "write.metadata.delete-after-commit.enabled": "false"}
        if (parent.metadata.properties != {**sibling, "write.metadata.metrics.column.id": "none",
                                          "write.parquet.bloom-filter-enabled.column.id": "false"}
                or child.metadata.properties != sibling):
            raise ValueError("DROP did not remove exactly the discarded field's write override")
        if (child.schema().fields != parent.schema().fields[1:] or child.schema().fields[0].field_id != 2
                or child.metadata.last_column_id != parent.metadata.last_column_id
                or after.column_names != ["old_payload"] or after.schema.field("old_payload").type != pa.binary(16)
                or Counter(after.column("old_payload").to_pylist()) != Counter([None, bytes(16), bytes(16), b"\xff\x00abcdefghijklmn"])
                or not prior.sort_by("id").equals(before.sort_by("id"))):
            raise ValueError("DROP changed the surviving fixed values, multiplicity, allocator or historical projection")
        source, = (task.file for task in parent.scan().plan_files())
        if (source.value_counts.get(2) != 4 or source.null_value_counts.get(2) != 1
                or 2 in (source.lower_bounds or {}) or 2 in (source.upper_bounds or {})):
            raise ValueError("DROP fixture needs counts but no value bounds for the surviving field ID 2")
        for literal, matches in ((bytes(16), [None, bytes(16), bytes(16)]), (b"\xff" * 16, [None])):
            predicate = IsNull("old_payload") | EqualTo("old_payload", literal)
            for snapshot in (parent.current_snapshot().snapshot_id, None):
                scan = child.scan(snapshot_id=snapshot, row_filter=predicate, selected_fields=("old_payload",))
                paths = [task.file.file_path for task in scan.plan_files()]
                result = scan.to_arrow()["old_payload"]
                if paths != [source.file_path] or result.type != pa.binary(16) or Counter(result.to_pylist()) != Counter(matches):
                    raise ValueError(f"DROP snapshot {snapshot}, {predicate}: planned {paths}, returned {result}")
        return
    if edit == "drop":
        if (old != [{"renamed": 2, "marker": 91}] or new != [{"marker": 91}]
                or child.schema().fields != parent.schema().fields[1:]
                or child.schema().fields[0].field_id != 2
                or child.metadata.last_column_id != parent.metadata.last_column_id):
            raise ValueError("DROP changed the surviving field, allocator or rows")
        prior = child.scan(snapshot_id=parent.current_snapshot().snapshot_id).to_arrow().to_pylist()
        if prior != old:
            raise ValueError("DROP changed the snapshot's original read schema")
        return
    if edit in ("promote-float", "promote-infinity"):
        expected = parent.schema().fields[0].model_copy(update={"field_type": DoubleType()})
        if (child.schema().fields != (expected,) or child.metadata.last_column_id != parent.metadata.last_column_id
                or before.schema.field("id").type != pa.float32() or after.schema.field("id").type != pa.float64()):
            raise ValueError("FLOAT widening changed field identity, allocator or width")
        bits = after.column("id").combine_chunks().view(pa.uint64()).to_pylist()
        last = 0x7ff0000000000000 if edit == "promote-infinity" else 0x47efffffe0000000
        if bits.count(None) != 1 or sorted(b for b in bits if b is not None) != sorted(
                [0x8000000000000000, 0x36a0000000000000, last]):
            raise ValueError("FLOAT widening changed the fixture's bits or NULL")
        # The midpoint is representable in double but rounds to zero in binary32.
        midpoint = 2.0**-150
        widened = after.column("id").combine_chunks()
        negative_zero = [0x8000000000000000]
        first, _ = parent.snapshots()
        original, = parent.scan(snapshot_id=first.snapshot_id).plan_files()
        strict = os.environ.get("ICEFLOW_STRICT_FLOAT_MIDPOINT") == "1"
        observations = {}
        for label, limit in (("below", nextafter(midpoint, 0.0)), ("at", midpoint), ("above", nextafter(midpoint, inf))):
            if widened.filter(pc.less(widened, limit)).view(pa.uint64()).to_pylist() != negative_zero:
                raise ValueError(f"{edit}: widened Arrow comparison {label} the midpoint must retain only negative zero")
            scan = child.scan(row_filter=LessThan("id", limit), selected_fields=("id",))
            planned = [task.file.file_path for task in scan.plan_files()]
            if original.file.file_path not in planned:
                raise ValueError(f"{edit}: scan {label} the midpoint omitted the negative-zero file: {planned}")
            if strict or label == "above":
                result = scan.to_arrow()["id"].combine_chunks()
                if result.type != pa.float64():
                    raise ValueError(f"{edit}: scan {label} the midpoint returned {result.type}, expected double")
                observations[label] = result.view(pa.uint64()).to_pylist()
        if any(bits != negative_zero for bits in observations.values()):
            raise ValueError(f"{edit}: planned negative-zero file at all three limits; expected only negative zero, got {observations}")
        predicates = [(EqualTo("id", midpoint), []), (LessThan("id", 2.0**-149), negative_zero),
                      (EqualTo("id", 2.0**-149), [0x36a0000000000000])]
        for predicate, expected_bits in predicates:
            result = child.scan(row_filter=predicate, selected_fields=("id",)).to_arrow()["id"].combine_chunks()
            if result.type != pa.float64() or result.view(pa.uint64()).to_pylist() != expected_bits:
                raise ValueError(f"{edit}: widened predicate {predicate} returned {result}")
        return
    if edit == "promote-decimal":
        expected = parent.schema().fields[0].model_copy(update={"field_type": DecimalType(38, 4)})
        if (child.schema().fields != (expected,) or child.metadata.last_column_id != parent.metadata.last_column_id
                or before.schema.field("id").type != pa.decimal128(9, 4)
                or after.schema.field("id").type != pa.decimal128(38, 4)):
            raise ValueError("decimal widening changed the field identity, allocator or declared type")
        for rows in (old, new):
            values = [r["id"] for r in rows]
            if (values.count(None) != 1 or sorted(v for v in values if v is not None)
                    != [Decimal("-99999.9999"), Decimal("0.0000"), Decimal("99999.9999")]):
                raise ValueError("decimal widening changed the exact values")
        first, last = parent.snapshots()
        original, = parent.scan(snapshot_id=first.snapshot_id).plan_files()
        low = [original.file.file_path]
        both = sorted(task.file.file_path for task in parent.scan().plan_files())
        high = [path for path in both if path not in low]
        if len(high) != 1 or sorted(low + high) != both:
            raise ValueError("decimal widening needs one file from each append")
        minimum, zero, maximum = (Decimal(v) for v in ("-99999.9999", "0.0000", "99999.9999"))
        for predicate, planned, matches in (
            (EqualTo("id", Decimal("-100000.0000")), [], []), (EqualTo("id", minimum), low, [minimum]),
            (EqualTo("id", Decimal("99999.9998")), high, []), (EqualTo("id", maximum), high, [maximum]),
            (EqualTo("id", Decimal("100000.0000")), [], []), (IsNull("id"), low, [None]),
            (LessThan("id", zero), low, [minimum]),
        ):
            scan = child.scan(row_filter=predicate, selected_fields=("id",))
            paths = sorted(task.file.file_path for task in scan.plan_files())
            result = scan.to_arrow()["id"]
            if paths != planned or result.type != pa.decimal128(38, 4) or Counter(result.to_pylist()) != Counter(matches):
                raise ValueError(f"decimal predicate {predicate} planned {paths} and returned {result}; expected {planned}, {matches}")
        for snapshot, precision, planned in ((first.snapshot_id, 9, low), (last.snapshot_id, 9, both), (None, 38, both)):
            for predicate, matches in (
                (LessThan("id", Decimal("0.0001")), [minimum] if snapshot == first.snapshot_id else [minimum, zero]),
                (IsNull("id") | EqualTo("id", maximum), [None] if snapshot == first.snapshot_id else [None, maximum]),
                (IsNull("id") | EqualTo("id", Decimal("99999.9998")), [None]),
            ):
                scan = child.scan(snapshot_id=snapshot, row_filter=predicate, selected_fields=("id",))
                paths = sorted(task.file.file_path for task in scan.plan_files())
                result = scan.to_arrow()["id"]
                if paths != planned or result.type != pa.decimal128(precision, 4) or Counter(result.to_pylist()) != Counter(matches):
                    raise ValueError(f"decimal snapshot {snapshot}, {predicate}: planned {paths}, returned {result}; "
                                     f"expected {planned}, {matches} as decimal({precision},4)")
        return
    if edit == "rename-fixed":
        expected = [field.model_copy(update={"name": "customer_key"}) if field.field_id == 2 else field
                    for field in parent.schema().fields]
        payloads = {1: b"\xff\x00abcdefghijklmn", 2: bytes(16), 3: None}
        if (tuple(expected) != child.schema().fields or child.metadata.last_column_id != parent.metadata.last_column_id
                or after.schema.field("customer_key").type != pa.binary(16)
                or sorted((row["id"], row["customer_key"]) for row in new) != sorted(payloads.items())
                or sorted((row["id"], row["payload"]) for row in old) != sorted(payloads.items())):
            raise ValueError("fixed rename changed the field identity, width, allocator or values")
        snapshot = parent.current_snapshot().snapshot_id
        for table, at, column in ((parent, None, "payload"), (child, None, "customer_key"),
                                  (child, snapshot, "old_payload")):
            for predicate, values in ((EqualTo("id", 2), [bytes(16)]), (In("id", (1, 3)), [payloads[1], None])):
                result = table.scan(snapshot_id=at, row_filter=predicate, selected_fields=(column,)).to_arrow()
                if (result.column_names != [column] or result[column].type != pa.binary(16)
                        or Counter(result[column].to_pylist()) != Counter(values)):
                    raise ValueError(f"fixed rename {column}: {predicate} projected {result}")
        return
    if len(old) != (4 if edit == "add-on-decimal" else 2) or any("note" in row for row in old):
        raise ValueError("unexpected parent shape")
    added_types = {
        "add": ("string", pa.large_string()), "add-on-decimal": ("string", pa.large_string()),
        "add-boolean": ("boolean", pa.bool_()), "add-int32": ("int", pa.int32()), "add-int64": ("long", pa.int64()),
        "add-binary": ("binary", pa.large_binary()), "add-date": ("date", pa.date32()), "add-time": ("time", pa.time64("us")),
        "add-uuid": ("uuid", pa.uuid()), "add-timestamp": ("timestamp", pa.timestamp("us")),
        "add-timestamptz": ("timestamptz", pa.timestamp("us", tz="UTC")), "add-float": ("float", pa.float32()),
        "add-double": ("double", pa.float64()), "add-decimal": ("decimal(38, 7)", pa.decimal128(38, 7)),
        "add-fixed": ("fixed[17]", pa.binary(17)),
    }
    if edit in added_types:
        added = child.schema().fields[-1]
        kind, arrow_type = added_types[edit]
        if (added.field_id, added.name, str(added.field_type), added.required, added.doc) != (20, "note", kind, False, "added"):
            raise ValueError("wrong new field")
        if child.metadata.last_column_id != 20 or child.schema().fields[:-1] != parent.schema().fields:
            raise ValueError("wrong allocator or prior fields")
        key = "id"
        field = after.schema.field("note")
        if after.column_names != [*before.column_names, "note"] or field.type != arrow_type or not field.nullable:
            raise ValueError(f"{edit} projected {field} instead of a trailing optional {arrow_type}")
        prior = child.scan(snapshot_id=parent.current_snapshot().snapshot_id).to_arrow()
        if prior.schema != before.schema or not prior.sort_by(key).equals(before.sort_by(key)):
            raise ValueError("ADD changed the snapshot's original typed projection")
        keys = before.select([key]).sort_by(key)
        for predicate, matches in ((IsNull("note"), keys), (NotNull("note"), keys.slice(0, 0))):
            projected = child.scan(row_filter=predicate, selected_fields=(key,)).to_arrow().sort_by(key)
            if not projected.equals(matches):
                raise ValueError(f"{edit}: filtering absent physical field with {predicate} returned {projected}")
        if edit == "add-on-decimal":
            missing, high = IsNull("amount"), EqualTo("amount", Decimal("12.3400"))
            for predicate, ids in (
                (NotNull("note") | high, [4]), (IsNull("note") | high, [1, 2, 3, 4]),
                (NotNull("note") & high, []), (IsNull("note") & high, [4]),
            ):
                result = child.scan(row_filter=predicate, selected_fields=(key,)).to_arrow().sort_by(key)
                if result.column_names != [key] or result[key].to_pylist() != ids:
                    raise ValueError(f"{edit}: compound added-field filter {predicate} returned {result}")
            for predicate, ids in ((missing, [2]), (high, [4]), (missing | high, [2, 4]),
                                   (EqualTo("amount", Decimal("12.3399")), [])):
                source = parent.scan(row_filter=predicate, selected_fields=(key,)).to_arrow()
                if sorted(source[key].to_pylist()) != ids:
                    raise ValueError(f"decimal control {predicate}: expected source IDs {ids}, got {source}")
                result = child.scan(row_filter=predicate, selected_fields=("note",)).to_arrow()
                if (result.column_names != ["note"] or result["note"].type != arrow_type
                        or result["note"].to_pylist() != [None] * len(ids)):
                    raise ValueError(f"{edit}: projecting only the added column for {predicate} returned {result}")
        expected = [{**row, "note": None} for row in old]
    elif edit == "rename":
        key = "customer_id"
        expected_fields = tuple(f.model_copy(update={"name": key}) if f.name == "id" else f for f in parent.schema().fields)
        if child.schema().fields != expected_fields or child.metadata.last_column_id != parent.metadata.last_column_id:
            raise ValueError("RENAME changed more than one field name")
        expected = [{key if k == "id" else k: v for k, v in row.items()} for row in old]
    elif edit == "promote":
        key, expected = "id", old
        expected_fields = tuple(f.model_copy(update={"field_type": LongType()}) if f.name == key else f for f in parent.schema().fields)
        if child.schema().fields != expected_fields or child.metadata.last_column_id != parent.metadata.last_column_id:
            raise ValueError("PROMOTE changed more than one field type")
        if before.schema.field(key).type != pa.int32() or after.schema.field(key).type != pa.int64():
            raise ValueError("wrong Arrow type before or after widening")
        if sorted(row[key] for row in old) != [-(2**31), 2**31 - 1]:
            raise ValueError("missing int32 boundary data")
        first = parent.current_snapshot().parent_snapshot_id
        lower, = (task.file.file_path for task in parent.scan(snapshot_id=first).plan_files())
        both = [task.file.file_path for task in parent.scan().plan_files()]
        if len(both) != 2 or lower not in both or len(set(both)) != 2:
            raise ValueError("integer promotion needs distinct files for the two endpoints")
        upper, = (path for path in both if path != lower)
        lo, hi = -(2**31), 2**31 - 1
        for predicate, paths, matches in (
            (EqualTo(key, lo - 1), [], []), (EqualTo(key, lo), [lower], [lo]), (EqualTo(key, 0), [], []),
            (EqualTo(key, hi), [upper], [hi]), (EqualTo(key, hi + 1), [], []),
            (LessThanOrEqual(key, lo - 1), [], []), (LessThanOrEqual(key, lo), [lower], [lo]),
            (LessThan(key, hi), [lower], [lo]), (LessThan(key, hi + 1), both, [lo, hi]),
        ):
            scan = child.scan(row_filter=predicate, selected_fields=(key,))
            planned = sorted(task.file.file_path for task in scan.plan_files())
            result = scan.to_arrow().column(key)
            if planned != sorted(paths) or result.type != pa.int64() or sorted(result.to_pylist()) != matches:
                raise ValueError(f"widened {predicate} planned {planned} and returned {result}; expected {paths}, {matches}")
        for literals, endpoints in (((0, hi), {upper: hi}), ((lo, 0, hi), {lower: lo, upper: hi})):
            for snapshot, inventory, dtype in ((first, [lower], pa.int32()),
                                               (parent.current_snapshot().snapshot_id, both, pa.int32()),
                                               (None, both, pa.int64())):
                scan = child.scan(snapshot_id=snapshot, row_filter=In(key, literals), selected_fields=(key,))
                planned = sorted(task.file.file_path for task in scan.plan_files())
                paths = sorted(path for path in inventory if path in endpoints)
                result = scan.to_arrow().column(key)
                matches = sorted(endpoints[path] for path in paths)
                if planned != paths or result.type != dtype or sorted(result.to_pylist()) != matches:
                    raise ValueError(f"snapshot {snapshot}, id IN {literals}: planned {planned}, returned {result}; "
                                     f"expected {paths}, {matches} as {dtype}")
    else:
        raise ValueError(f"unknown schema edit {edit}")
    if sorted(new, key=lambda row: row[key]) != sorted(expected, key=lambda row: row[key]):
        raise ValueError("new schema changed the selected values")


if __name__ == "__main__":
    verify(*sys.argv[1:])
