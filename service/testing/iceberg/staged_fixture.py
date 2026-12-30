"""Verify the actual staged Parquet bytes without using the Iceflow encoder or its reader."""

import json
import struct
import sys
from datetime import date, datetime, time, timezone
from decimal import Decimal
from pathlib import Path
from urllib.parse import unquote, urlparse
from uuid import UUID

import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.catalog.memory import InMemoryCatalog
from pyiceberg.expressions import EqualTo, GreaterThan, IsNaN, IsNull
from pyiceberg.schema import Schema
from pyiceberg.types import BinaryType, DateType, DecimalType, DoubleType, FixedType, FloatType, IntegerType, LongType, NestedField, StringType, TimeType, TimestampType, TimestamptzType, UUIDType


def selection(table, directory):
    """Record only the exact live native objects and their roles, independently of the Go walker."""
    files = {}

    def add(location, role):
        path = Path(unquote(urlparse(location).path)).resolve().relative_to(directory)
        files[location] = {"name": str(path), "role": role}

    add(table.metadata_location, "metadata")
    snap = table.current_snapshot()
    if snap:
        add(snap.manifest_list, "list")
        for m in snap.manifests(table.io):
            add(m.manifest_path, "manifest")
        for task in table.scan().plan_files():
            add(task.file.file_path, "data")
    names = [f.name for f in table.schema().fields]
    def scalar(value, dtype):
        if isinstance(value, float):
            if pa.types.is_float32(dtype):
                return {"float32": struct.unpack(">I", struct.pack(">f", value))[0]}
            if pa.types.is_float64(dtype):
                return {"float64": struct.unpack(">Q", struct.pack(">d", value))[0]}
            raise ValueError(f"unexpected floating value in {dtype}")
        if isinstance(value, Decimal):
            sign, digits, exponent = value.as_tuple()
            return {"unscaled": ("-" if sign else "") + "".join(map(str, digits)), "scale": -exponent}
        if isinstance(value, UUID):
            return {"uuid": value.hex}
        if isinstance(value, bytes):
            return {"hex": value.hex()}
        if isinstance(value, datetime):
            epoch = datetime(1970, 1, 1, tzinfo=timezone.utc if value.tzinfo else None)
            delta = value - epoch
            return (delta.days * 86400 + delta.seconds) * 1000000 + delta.microseconds
        if isinstance(value, date):
            return (value - date(1970, 1, 1)).days
        if isinstance(value, time):
            return ((value.hour * 60 + value.minute) * 60 + value.second) * 1000000 + value.microsecond
        return value

    frame = table.scan().to_arrow()
    decimals = {f.name: [f.type.precision, f.type.scale] for f in frame.schema if pa.types.is_decimal(f.type)}
    rows = [json.dumps([scalar(r[n], frame.schema.field(n).type) for n in names],
                       separators=(",", ":")) for r in frame.to_pylist()]
    return {"metadata": table.metadata_location, "uuid": str(table.metadata.table_uuid),
            "objects": files, "columns": names, "decimals": decimals, "rows": sorted(rows)}


def check_floats(directory, catalog):
    """Check raw bits before and after an Iceberg rename, then independently write both widths across row groups."""
    path = directory / "go-floats.parquet"
    pf = pq.ParquetFile(path)
    if [pf.schema.column(i).physical_type for i in range(2)] != ["FLOAT", "DOUBLE"]:
        raise ValueError("unexpected floating-point physical types")
    frame = pf.read()
    fields = []
    arrays = []
    for fid, name, kind, uint, bits in [
        (1, "f", pa.float32(), pa.uint32(), [0, 1 << 31, 1, 0x7f800000, 0x7fc00017, 0x7fc00018, None]),
        (2, "d", pa.float64(), pa.uint64(), [1 << 63, 0, 1, 0xfff0000000000000, 0x7ff8000000000031, 0x7ff8000000000032, None]),
    ]:
        col = frame[name].combine_chunks()
        field = frame.schema.field(name)
        if (field.metadata.get(b"PARQUET:field_id") != str(fid).encode()
                or col.type != kind or col.view(uint).to_pylist() != bits):
            raise ValueError(f"{name}: staged field identity, width or bit pattern differs")
        fields.append(pa.field(name, kind, metadata={b"PARQUET:field_id": str(fid).encode()}))
        arrays.append(pa.array(bits, uint).view(kind))
    table = catalog.create_table("fixture.staged_floats", Schema(
        NestedField(1, "f", FloatType()), NestedField(2, "d", DoubleType()),
    ), properties={"format-version": "2"})
    table.add_files([str(path)])
    with table.update_schema() as update:
        update.rename_column("f", "single")
        update.move_first("d")
    with table.update_schema() as update:
        update.rename_column("d", "f")
    evolved = table.scan().to_arrow()
    if evolved.column_names != ["f", "single"]:
        raise ValueError(f"unexpected evolved float columns: {evolved.column_names}")
    for name, expected, uint in [("single", arrays[0], pa.uint32()), ("f", arrays[1], pa.uint64())]:
        actual = evolved[name].combine_chunks()
        if actual.type != expected.type or not actual.view(uint).equals(expected.view(uint)):
            raise ValueError(f"{name}: evolved scan changed width, validity or IEEE bits")
    for predicate, expected in (
        (IsNaN("f"), [0x7fc00017, 0x7fc00018]),
        (IsNull("f"), [None]),
        (EqualTo("f", float("-inf")), [0x7f800000]),
        (EqualTo("f", float("inf")), []),
    ):
        projected = table.scan(row_filter=predicate, selected_fields=("single",)).to_arrow()
        values = projected.column(0).combine_chunks()
        if projected.column_names != ["single"] or values.type != pa.float32() or values.view(pa.uint32()).to_pylist() != expected:
            raise ValueError(f"filter {predicate} on renamed double returned unexpected float projection: {projected}")
    split_path = directory / "python-floats.parquet"
    pq.write_table(pa.Table.from_arrays(arrays, schema=pa.schema(fields)), split_path,
                   row_group_size=2, use_dictionary=False, use_byte_stream_split=True, write_page_index=True,
                   bloom_filter_options={"f": {"ndv": 8}, "d": {"ndv": 8}})
    metadata = pq.read_metadata(split_path)
    if any("BYTE_STREAM_SPLIT" not in metadata.row_group(i).column(j).encodings
           for i in range(metadata.num_row_groups) for j in range(metadata.num_columns)):
        raise ValueError("expected split byte streams for both float columns")


def main(directory):
    for dtype in (pa.int32(), pa.int64()):
        number = pa.field("old_number", dtype, metadata={b"PARQUET:field_id": b"7"})
        boundary = 1 << (dtype.bit_width - 1)
        numbers = [None if i % 17 == 0 else (boundary - 1 if i % 2 else -boundary) for i in range(273)]
        integers = pa.Table.from_arrays([pa.array(numbers, dtype)], schema=pa.schema([number]))
        for name, encoding in [("packed", "DELTA_BINARY_PACKED"), ("split", "BYTE_STREAM_SPLIT")]:
            path = directory / f"{name}-{dtype}.parquet"
            pq.write_table(integers, path, row_group_size=144, use_dictionary=False, column_encoding=encoding,
                           data_page_version="2.0", store_schema=False)
            metadata = pq.read_metadata(path)
            if metadata.num_row_groups != 2 or any(encoding not in metadata.row_group(i).column(0).encodings
                                                   for i in range(2)):
                raise ValueError(f"expected two {encoding} {dtype} row groups")
    flag = pa.field("old_flag", pa.bool_(), metadata={b"PARQUET:field_id": b"7"})
    path = directory / "rle-flags.parquet"
    pq.write_table(pa.Table.from_arrays([pa.array([True, None, None, None, False, True], flag.type)], schema=pa.schema([flag])),
                   path, row_group_size=2, use_dictionary=False, column_encoding="RLE", data_page_version="2.0")
    metadata = pq.read_metadata(path)
    if [metadata.row_group(i).column(0).statistics.null_count for i in range(metadata.num_row_groups)] != [1, 2, 0]:
        raise ValueError("expected an all-NULL middle Boolean row group")
    if any(metadata.row_group(i).column(0).encodings != ("RLE",) for i in range(metadata.num_row_groups)):
        raise ValueError("expected Boolean values encoded only with RLE")
    amount = pa.field("old_amount", pa.decimal128(38, 4), metadata={b"PARQUET:field_id": b"4"})
    amounts = pa.array([Decimal("-9999999999999999999999999999999999.9999"),
                        Decimal("0.0000"), None, Decimal("12.3400")], amount.type)
    pq.write_table(pa.Table.from_arrays([amounts], schema=pa.schema([amount])),
                   directory / "decimal38.parquet", row_group_size=2)
    boundary = pa.field("old_amount", pa.decimal128(19, 4), metadata={b"PARQUET:field_id": b"4"})
    cells = pa.array([Decimal(s) for s in ("-922337203685477.5809", "-922337203685477.5808",
                                           "922337203685477.5807", "922337203685477.5808")], boundary.type)
    pq.write_table(pa.Table.from_arrays([cells], schema=pa.schema([boundary])),
                   directory / "decimal19.parquet", row_group_size=2, store_schema=False)
    for precision, storage in [(6, "FIXED_LEN_BYTE_ARRAY"), (9, "INT32"), (18, "INT64")]:
        field = pa.field("old_amount", pa.decimal128(precision, 4), metadata={b"PARQUET:field_id": b"4"})
        cells = pa.array([Decimal("-1.0001"), Decimal(0), None, Decimal("12.3400")], field.type)
        path = directory / f"decimal{precision}.parquet"
        encoding = {"use_dictionary": False, "column_encoding": "DELTA_BINARY_PACKED"} if precision == 18 else {}
        pq.write_table(pa.Table.from_arrays([cells], schema=pa.schema([field])), path,
                       row_group_size=2, store_decimal_as_integer=precision != 6, store_schema=False, **encoding)
        pf = pq.ParquetFile(path)
        column = pf.schema.column(0)
        if column.physical_type != storage or (precision == 6 and column.length != 3):
            raise ValueError(f"expected decimal stored as {storage}")
        if precision == 18 and any("DELTA_BINARY_PACKED" not in pf.metadata.row_group(i).column(0).encodings
                                   for i in range(pf.num_row_groups)):
            raise ValueError("expected delta-packed INT64 decimal coefficients")
        if precision == 18:
            path = directory / "decimal18-split.parquet"
            extrema = pa.array([Decimal("-99999999999999.9999"), Decimal(0), None,
                                Decimal("99999999999999.9999")], field.type)
            pq.write_table(pa.Table.from_arrays([extrema], schema=pa.schema([field])), path, row_group_size=2,
                           store_decimal_as_integer=True, use_dictionary=False, column_encoding="BYTE_STREAM_SPLIT",
                           data_page_version="2.0", store_schema=False)
            pf = pq.ParquetFile(path)
            if pf.schema.column(0).physical_type != "INT64" or pf.num_row_groups != 2 or any(
                    "BYTE_STREAM_SPLIT" not in pf.metadata.row_group(i).column(0).encodings for i in range(2)):
                raise ValueError("expected two split-stream INT64 decimal row groups")
        if precision == 6:
            path = directory / "decimal6-delta.parquet"
            pq.write_table(pa.Table.from_arrays([cells], schema=pa.schema([field])), path, row_group_size=2,
                           use_dictionary=False, column_encoding="DELTA_BYTE_ARRAY", store_schema=False)
            pf = pq.ParquetFile(path)
            if pf.schema.column(0).physical_type != storage or any(
                    "DELTA_BYTE_ARRAY" not in pf.metadata.row_group(i).column(0).encodings for i in range(pf.num_row_groups)):
                raise ValueError("expected delta prefixes on fixed-width decimal coefficients")
    data = sys.stdin.buffer.read(32769)
    if not 0 < len(data) <= 32768:
        raise ValueError("expected one complete file within the staging grant")
    path = directory / "staged.parquet"
    path.write_bytes(data)
    tab = pq.read_table(path)
    fields = [(f.name, f.metadata.get(b"PARQUET:field_id"), f.type, f.nullable) for f in tab.schema]
    if fields != [("X", b"2", pa.string(), True), ("x", b"1", pa.string(), False),
                  ("x_1", b"3", pa.string(), True), ("n", b"4", pa.int32(), True),
                  ("wide", b"5", pa.int64(), True)]:
        raise ValueError(f"unexpected staged footer: {fields}")
    row = {"x": "lower", "X": None, "x_1": "suffix", "n": -12, "wide": 4294967300}
    if tab.to_pylist() != [row]:
        raise ValueError(f"unexpected data in staged file: {tab.to_pylist()}")

    catalog = InMemoryCatalog("check", warehouse=(directory / "warehouse").as_uri())
    catalog.create_namespace("fixture")
    check_floats(directory, catalog)
    table = catalog.create_table("fixture.projection", Schema(
        NestedField(1, "x", StringType(), required=True), NestedField(2, "X", StringType()),
        NestedField(3, "x_1", StringType()), NestedField(4, "n", IntegerType()),
        NestedField(5, "wide", LongType()),
    ), properties={"format-version": "2"})
    selections = [selection(table, directory)]
    table.add_files([str(path)])
    selections.append(selection(table, directory))
    if table.scan().to_arrow().to_pylist() != [row]:
        raise ValueError("independent Iceberg import did not preserve case-distinct fields")
    with table.update_schema() as update:
        update.move_first("X")
        update.rename_column("x_1", "kept")
    row["kept"] = row.pop("x_1")
    if table.scan().to_arrow().to_pylist() != [row]:
        raise ValueError("independent evolved read changed stable field identities")
    with table.update_schema() as update:
        update.update_column("n", field_type=LongType())
        update.add_column("x_1", StringType())
    fields = table.schema().as_arrow()
    rows = [{"x": "first", "X": "upper", "kept": "old", "x_1": "replacement",
             "n": 2**40, "wide": -1},
            {"x": "second", "X": None, "kept": None, "x_1": "", "n": None, "wide": 0}]
    fresh = directory / "independent.parquet"
    pq.write_table(pa.Table.from_pylist(rows, schema=fields), fresh, row_group_size=1)
    table.add_files([str(fresh)])
    expected = [dict(row, x_1=None), *rows]
    if sorted(table.scan().to_arrow().to_pylist(), key=lambda r: r["x"]) != sorted(expected, key=lambda r: r["x"]):
        raise ValueError("independent scan changed replacement, promoted or nullable values")
    selections.append(selection(table, directory))
    table.delete("x = 'lower'")
    if sorted(table.scan().to_arrow().to_pylist(), key=lambda r: r["x"]) != rows:
        raise ValueError("deletion did not retain the independent file's two rows")
    selections.append(selection(table, directory))
    payload_schema = pa.schema([
        pa.field("old_payload", pa.binary(), metadata={b"PARQUET:field_id": b"7"}),
        pa.field("label", pa.string(), metadata={b"PARQUET:field_id": b"9"}),
    ])
    payloads = pa.Table.from_arrays([[b"\xff\x00\x80", b"", None], ["a", "b", "c"]], schema=payload_schema)
    pq.write_table(payloads, directory / "binary.parquet", row_group_size=1, write_page_index=True,
                   use_dictionary=False, column_encoding={"old_payload": "DELTA_LENGTH_BYTE_ARRAY", "label": "DELTA_BYTE_ARRAY"},
                   data_page_version="2.0")
    binary_values = [b"\xff\x00", None, b""] * 12 + [None, b"", b"tail"]
    repeated = pa.Table.from_arrays([binary_values, ["kept"] * len(binary_values)], schema=payload_schema)
    repeated_file = directory / "dictionary-bytes.parquet"
    pq.write_table(repeated, repeated_file, row_group_size=36, use_dictionary=True)
    metadata = pq.read_metadata(repeated_file)
    chunks = [metadata.row_group(i).column(0) for i in range(metadata.num_row_groups)]
    if [chunk.num_values for chunk in chunks] != [36, 3] or not all(chunk.has_dictionary_page for chunk in chunks):
        raise ValueError("expected two dictionary-encoded binary chunks")
    with pq.ParquetFile(repeated_file, read_dictionary=["old_payload"]) as pf:
        dictionaries = [pf.read_row_group(i, columns=["old_payload"]).column(0).chunk(0).dictionary.to_pylist()
                        for i in range(pf.num_row_groups)]
        if dictionaries != [[b"\xff\x00", b""], [b"", b"tail"]]:
            raise ValueError(f"fixture requires both dictionary indices to change meanings: {dictionaries}")
    indexed = pq.read_metadata(directory / "binary.parquet")
    for i in range(indexed.num_row_groups):
        if "DELTA_LENGTH_BYTE_ARRAY" not in indexed.row_group(i).column(0).encodings:
            raise ValueError("expected delta lengths for binary payloads")
        column = indexed.row_group(i).column(1)
        if "DELTA_BYTE_ARRAY" not in column.encodings:
            raise ValueError("expected delta prefixes on variable-width labels")
        if not (column.has_column_index and column.has_offset_index):
            raise ValueError("independent file lacks the expected column and offset indexes")
    reserved = payload_schema.field(1).with_metadata({b"PARQUET:field_id": b"2147483647"})
    pq.write_table(payloads.set_column(1, reserved, payloads.column(1)), directory / "reserved.parquet")
    binary_table = catalog.create_table("fixture.payloads", Schema(NestedField(1, "raw", BinaryType()),
                                        NestedField(2, "day", DateType()), NestedField(3, "clock", TimeType()),
                                        NestedField(4, "id", UUIDType()), NestedField(5, "wall", TimestampType()),
                                        NestedField(6, "instant", TimestamptzType()), NestedField(7, "code", FixedType(16))),
                                        properties={"format-version": "2"})
    binary_path = directory / "go-binary.parquet"
    payload_field = pq.read_schema(binary_path).field("raw")
    if payload_field.type != pa.binary() or payload_field.metadata[b"PARQUET:field_id"] != b"1":
        raise ValueError("unexpected binary staging type or field ID")
    binary_table.add_files([str(binary_path)])
    with binary_table.update_schema() as update:
        update.rename_column("raw", "renamed")
    if binary_table.scan().to_arrow()["renamed"].to_pylist() != [b"\xff\x00\x80", b"", None]:
        raise ValueError("independent Iceberg import changed staged binary values")
    if pq.read_schema(binary_path).field("day").type != pa.date32() or \
            binary_table.scan().to_arrow()["day"].to_pylist() != [date(1969, 12, 31), date(1970, 1, 1), None]:
        raise ValueError("staged DATE annotation or epoch days differ")
    selections.append(selection(binary_table, directory))
    if pq.read_schema(binary_path).field("clock").type != pa.time64("us") or \
            binary_table.scan().to_arrow()["clock"].to_pylist() != [time.min, time.max, None]:
        raise ValueError("staged TIME annotation or microseconds differ")
    ids = [UUID("ab800203-0405-0607-0809-0a0b0c0d0eff"), UUID(int=0), None]
    code = pq.read_schema(binary_path).field("code")
    if code.type != pa.binary(16) or code.metadata[b"PARQUET:field_id"] != b"7" or \
            binary_table.scan().to_arrow()["code"].to_pylist() != [v.bytes if v else None for v in ids]:
        raise ValueError("fixed[16] staging changed bytes, field identity, width or NULL")
    wall = [datetime(1969, 12, 31, 23, 59, 59, 999999), datetime(1970, 1, 1), None]
    for field, kind, expected in [("wall", pa.timestamp("us"), wall), ("instant", pa.timestamp("us", tz="UTC"),
                                  [v.replace(tzinfo=timezone.utc) if v else None for v in wall])]:
        if pq.read_schema(binary_path).field(field).type != kind or binary_table.scan().to_arrow()[field].to_pylist() != expected:
            raise ValueError(f"staged {field} annotation or microseconds differ")
    for field, fid, kind, filename in [("wall", b"5", pa.timestamp("ms"), "stamp-ms"),
                                       ("instant", b"6", pa.timestamp("ns", tz="UTC"), "instant-ns")]:
        schema = pa.schema([pa.field(field, kind, metadata={b"PARQUET:field_id": fid})])
        pq.write_table(pa.Table.from_arrays([[1]], schema=schema), directory / (filename + ".parquet"))
    if pq.read_schema(binary_path).field("id").type != pa.uuid() or \
            binary_table.scan().to_arrow()["id"].to_pylist() != ids:
        raise ValueError("staged UUID annotation or bytes differ")
    dated = catalog.create_table("fixture.days", Schema(NestedField(1, "day", DateType()),
                                 NestedField(2, "counter", IntegerType()), NestedField(3, "clock", TimeType()),
                                 NestedField(4, "id", UUIDType()), NestedField(5, "old_wall", TimestampType()),
                                 NestedField(6, "instant", TimestamptzType()), NestedField(7, "old_code", FixedType(3))),
                                 properties={"format-version": "2"})
    dates = [date(1969, 12, 31), date(1970, 1, 1), date(2000, 2, 29), None]
    days_path = directory / "days.parquet"
    clocks = [time.min, time(1, 2, 3, 4), time.max, None]
    uuid_values = [value.bytes if value is not None else None for value in [*ids, ids[0]]]
    walls = [*wall, datetime(2000, 2, 29, 1, 2, 3, 4)]
    instants = [v.replace(tzinfo=timezone.utc) if v else None for v in reversed(walls)]
    codes = [b"\xff\x00\x80", None, b"\x00\x00\x00", b"xyz"]
    pq.write_table(pa.Table.from_arrays([dates, [0, -1, 10, 3], clocks, uuid_values, walls, instants, codes], schema=dated.schema().as_arrow()),
                   days_path, row_group_size=2)
    fixed = pa.field("id", pa.binary(16), metadata={b"PARQUET:field_id": b"4"})
    fixed_table = pa.Table.from_arrays([uuid_values], schema=pa.schema([fixed]))
    pq.write_table(fixed_table, directory / "fixed16.parquet")
    split_path = directory / "fixed16-split.parquet"
    pq.write_table(fixed_table, split_path, row_group_size=2, data_page_version="2.0",
                   use_dictionary=False, column_encoding="BYTE_STREAM_SPLIT", store_schema=False)
    metadata = pq.read_metadata(split_path)
    if metadata.num_row_groups != 2 or any("BYTE_STREAM_SPLIT" not in metadata.row_group(i).column(0).encodings
                                           for i in range(2)):
        raise ValueError("expected two split-stream fixed[16] row groups")
    # NULL slots still occupy the declared width in Arrow fixed-size binary vectors.
    for name, width, count in [("wide", 4097, 1), ("slots", 2048, 1025)]:
        fields = [pa.field(label, pa.binary(width), metadata={b"PARQUET:field_id": str(i).encode()})
                  for i, label in [(4, "left"), (5, "right")]]
        pq.write_table(pa.Table.from_arrays([[None] * count] * 2, schema=pa.schema(fields)), directory / f"fixed-{name}.parquet")
    for physical, name in [(pa.int64(), "plain64"), (pa.time64("ns"), "time-ns")]:
        field = pa.field("clock", physical, metadata={b"PARQUET:field_id": b"3"})
        pq.write_table(pa.Table.from_arrays([[1]], schema=pa.schema([field])), directory / (name + ".parquet"))
    field = dated.schema().as_arrow().field("clock")
    pq.write_table(pa.Table.from_arrays([[1, 86400000000]], schema=pa.schema([field])),
                   directory / "clock-overflow.parquet", row_group_size=1)
    dated.add_files([str(days_path)])
    with dated.update_schema() as update:
        update.rename_column("day", "observed")
        update.rename_column("old_wall", "wall")
        update.rename_column("old_code", "code")
    selections.append(selection(dated, directory))
    money = catalog.create_table("fixture.money", Schema(NestedField(1, "old_amount", DecimalType(38, 4))),
                                 properties={"format-version": "2"})
    staged_money = directory / "go-decimal.parquet"
    pf = pq.ParquetFile(staged_money)
    column = pf.schema.column(0)
    staged_field = pf.schema_arrow.field(0)
    if (column.physical_type != "FIXED_LEN_BYTE_ARRAY" or column.length != 16
            or staged_field.metadata[b"PARQUET:field_id"] != b"1" or staged_field.type != amount.type
            or not pf.read()["old_amount"].combine_chunks().equals(amounts)):
        raise ValueError("staged decimal differs in type, field identity, coefficient or NULL")
    money.add_files([str(staged_money)])
    with money.update_schema() as update:
        update.rename_column("old_amount", "amount")
    imported, = (task.file for task in money.scan().plan_files())
    if (imported.record_count != 4 or imported.value_counts != {1: 4} or imported.null_value_counts != {1: 1}
            or imported.lower_bounds != {1: (1 - 10**38).to_bytes(16, "big", signed=True)}
            or imported.upper_bounds != {1: (123400).to_bytes(3, "big", signed=True)}):
        raise ValueError("imported decimal metrics differ from the staged rows' exact unscaled coefficients")
    for predicate, planned, expected in (
        (EqualTo("amount", Decimal("12.3400")), 1, [Decimal("12.3400")]),
        (GreaterThan("amount", Decimal("12.3400")), 0, []),
        (EqualTo("amount", Decimal("12.3399")), 1, []),
        (IsNull("amount"), 1, [None]),
    ):
        scan = money.scan(row_filter=predicate)
        paths = [task.file.file_path for task in scan.plan_files()]
        result = scan.to_arrow()["amount"]
        if paths != [imported.file_path] * planned or result.type != amount.type or result.to_pylist() != expected:
            raise ValueError(f"renamed decimal filter {predicate} planned {paths} and returned {result}")
    selections.append(selection(money, directory))
    widened = catalog.create_table("fixture.widened", Schema(NestedField(1, "old_amount", DecimalType(9, 4))),
                                   properties={"format-version": "2"})
    widened.append(pa.table({"old_amount": pa.array([Decimal("-1.0001"), None], pa.decimal128(9, 4))}))
    old_path, = (task.file.file_path for task in widened.scan().plan_files())
    selections.append(selection(widened, directory))
    with widened.update_schema() as update:
        update.update_column("old_amount", field_type=DecimalType(38, 4))
        update.rename_column("old_amount", "amount")
    widened.append(pa.table({"amount": amounts}))
    current_paths = [task.file.file_path for task in widened.scan().plan_files()]
    if len(current_paths) != 2 or current_paths.count(old_path) != 1:
        raise ValueError("decimal evolution did not retain the original file alongside one new file")
    new_path, = (path for path in current_paths if path != old_path)
    minimum = amounts[0].as_py()
    for predicate, paths, expected in (
        (EqualTo("amount", minimum), [new_path], [minimum]),
        (EqualTo("amount", Decimal("-1.0001")), current_paths, [Decimal("-1.0001")]),
        (IsNull("amount"), current_paths, [None, None]),
    ):
        scan = widened.scan(row_filter=predicate)
        planned = sorted(task.file.file_path for task in scan.plan_files())
        result = scan.to_arrow()["amount"]
        if planned != sorted(paths) or result.type != amount.type or result.to_pylist() != expected:
            raise ValueError(f"evolved decimal filter {predicate} planned {planned} and returned {result}")
    selections.append(selection(widened, directory))
    floating = catalog.create_table("fixture.floating", Schema(NestedField(1, "old_f", FloatType())),
                                    properties={"format-version": "2"})
    bits = [0, 1 << 31, 1, 0x7f7fffff, 0xff800000, 0x7f800000, None]
    floating.append(pa.table({"old_f": pa.array(bits, pa.uint32()).view(pa.float32())}))
    selections.append(selection(floating, directory))
    with floating.update_schema() as update:
        update.update_column("old_f", field_type=DoubleType())
        update.rename_column("old_f", "wide")
    floating.append(pa.table({"wide": pa.array([1.0 + 2.0**-52, None], pa.float64())}))
    for value, expected_bits in (
        (0.0, [0, 1 << 63]),
        (2.0**-149, [0x36a0000000000000]),
        (1.0, []),
        (1.0 + 2.0**-52, [0x3ff0000000000001]),
    ):
        result = floating.scan(row_filter=EqualTo("wide", value)).to_arrow()["wide"].combine_chunks()
        if result.type != pa.float64() or sorted(result.view(pa.uint64()).to_pylist()) != expected_bits:
            raise ValueError(f"evolved double equality at {value} returned {result}")
    selections.append(selection(floating, directory))
    print(json.dumps(selections))


if __name__ == "__main__":
    main(Path(sys.argv[1]).resolve())
