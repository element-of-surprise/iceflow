//go:build iceflow_local_seed

package main

import (
	"bytes"
	"io"
	"math"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/tableio"
	"github.com/gostdlib/base/values/sizes"
)

// TestCSVSeedRoundTrip checks that retained and paged query exports preserve a nullable text column across
// offline CSV import, including a one-field empty record, literal null markers and mixed line endings. A header
// without rows imports under either nullability, while one NULL is a row and requires an optional field.
func TestCSVSeedRoundTrip(t *testing.T) {
	t.Parallel()
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_STRING}}
	b := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "value", Type: typ}}}}
	for _, text := range []string{"", `\N`, `\\`, "comma,\"quote\"\nLF\r\nCRLF\r", ""} {
		b.Rows = append(b.Rows, &pb.Row{Values: []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Text{Text: text}}}})
	}
	b.Rows = append(b.Rows, &pb.Row{Values: []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Null{Null: &pb.Null{}}}}})
	for _, test := range []struct {
		name     string
		rows     []*pb.Row
		required bool
		wantErr  bool
	}{
		{"Success: optional target retains every value", b.Rows, false, false},
		{"Error: required target refuses final NULL without partial IPC", b.Rows, true, true},
		{"Success: header alone creates an empty optional column", nil, false, false},
		{"Success: header alone creates an empty required column", nil, true, false},
		{"Success: one NULL is not an empty result", b.Rows[len(b.Rows)-1:], false, false},
	} {
		retained := roundTripCSV(t, &pb.Batch{Schema: b.Schema, Rows: test.rows})
		if len(test.rows) == 0 && string(retained) != "value\n" || len(test.rows) == 1 && string(retained) != "value\n\\N\n" {
			t.Fatalf("%s: unexpected CSV %q", test.name, retained)
		}
		schema, err := model.FreezeSchema(t.Context(), &pb.Schema{Fields: []*pb.Field{{Id: 1, Name: "value", Type: typ, Required: test.required}}})
		if err != nil {
			t.Fatal(test.name, err)
		}
		data, err := tableio.LocalSeedIPC(t.Context(), schema, retained)
		if (err != nil) != test.wantErr || (test.wantErr && data != nil) {
			t.Fatalf("%s: got %d IPC bytes, err=%v", test.name, len(data), err)
		}
		if test.wantErr {
			continue
		}
		r, err := ipc.NewReader(bytes.NewReader(data))
		if err != nil {
			t.Fatal(test.name, err)
		}
		defer r.Release()
		if !r.Next() || r.RecordBatch().NumCols() != 1 || r.RecordBatch().NumRows() != int64(len(test.rows)) {
			t.Fatalf("%s: missing rows or wrong column count: %v", test.name, r.Err())
		}
		col, ok := r.RecordBatch().Column(0).(*array.String)
		field := r.Schema().Field(0)
		if !ok || field.Name != "value" || field.Nullable == test.required {
			t.Fatalf("%s: unexpected Arrow field %v", test.name, field)
		}
		for i, row := range test.rows {
			cell := row.Values[0]
			if col.IsNull(i) != (cell.GetNull() != nil) || !col.IsNull(i) && col.Value(i) != cell.GetText() {
				t.Fatalf("%s: row %d differs from query cell %v", test.name, i, cell)
			}
		}
		if r.Next() || r.Err() != nil {
			t.Fatalf("%s: unexpected IPC continuation: %v", test.name, r.Err())
		}
	}
}

// roundTripCSV compares retained export with one row per page, or one empty terminal page for a zero-row batch.
func roundTripCSV(t *testing.T, b *pb.Batch) []byte {
	t.Helper()
	retained, err := queryCSV(t.Context(), exportReply(b))
	if err != nil {
		t.Fatal(err)
	}
	var paged bytes.Buffer
	i := 0
	pages := max(1, len(b.Rows))
	err = writeStream(t.Context(), &paged, func() (*pb.ExecuteQueryResponse, error) {
		if i == pages {
			return nil, io.EOF
		}
		rows := b.Rows[i:min(i+1, len(b.Rows))]
		page := &pb.FetchCursorResponse{Batch: &pb.Batch{Schema: b.Schema, Rows: rows}, Page: uint64(i), Eof: i+1 == pages}
		i++
		return &pb.ExecuteQueryResponse{SnapshotId: "00000000-0000-4000-8000-000000000001", Page: page}, nil
	}, true)
	if err != nil || !bytes.Equal(retained, paged.Bytes()) {
		t.Fatalf("paged CSV differs from retained result: %q versus %q, err=%v", paged.Bytes(), retained, err)
	}
	return retained
}

// TestCSVSeedSizeRoundTrip checks that the seed import limit counts encoded CSV bytes, including doubled quotes.
// One more ASCII byte in the second page must refuse the entire import, not return IPC for the first page.
func TestCSVSeedSizeRoundTrip(t *testing.T) {
	t.Parallel()
	const limit = 256 * sizes.KiB
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_STRING}}
	schema, err := model.FreezeSchema(t.Context(), &pb.Schema{Fields: []*pb.Field{{Id: 1, Name: "s", Type: typ}}})
	if err != nil {
		t.Fatal(err)
	}
	// s\na\n, the two enclosing quotes, x and the final newline occupy eight bytes.
	text := strings.Repeat(`"`, (limit-8)/2) + "x"
	for _, test := range []struct {
		name    string
		suffix  string
		wantErr bool
	}{
		{"Success: escaped record exactly fills seed limit", "", false},
		{"Error: escaped record exceeds seed limit by one byte", "y", true},
	} {
		b := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "s", Type: typ}}}}
		for _, value := range []string{"a", text + test.suffix} {
			b.Rows = append(b.Rows, &pb.Row{Values: []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Text{Text: value}}}})
		}
		csv := roundTripCSV(t, b)
		if len(csv) != limit+len(test.suffix) {
			t.Fatalf("%s: unexpected CSV length %d", test.name, len(csv))
		}
		data, err := tableio.LocalSeedIPC(t.Context(), schema, csv)
		if (err != nil) != test.wantErr || test.wantErr && data != nil {
			t.Fatalf("%s: returned %d IPC bytes, err=%v", test.name, len(data), err)
		}
		if test.wantErr {
			continue
		}
		r, err := ipc.NewReader(bytes.NewReader(data))
		if err != nil {
			t.Fatal(test.name, err)
		}
		defer r.Release()
		if !r.Next() || r.RecordBatch().NumCols() != 1 || r.RecordBatch().NumRows() != 2 {
			t.Fatalf("%s: unexpected batch: %v", test.name, r.Err())
		}
		col, ok := r.RecordBatch().Column(0).(*array.String)
		if !ok || col.NullN() != 0 || col.Value(0) != "a" || col.Value(1) != text || r.Next() || r.Err() != nil {
			t.Fatalf("%s: expected exactly the two original strings", test.name)
		}
	}
}

// TestCSVSeedDecimalRoundTrip checks the exact CSV and Arrow coefficients at precision and scale 38 across page boundaries.
func TestCSVSeedDecimalRoundTrip(t *testing.T) {
	t.Parallel()
	typ := &pb.DataType{Kind: &pb.DataType_Decimal{Decimal: &pb.DecimalType{Precision: 38, Scale: 38}}}
	schema, err := model.FreezeSchema(t.Context(), &pb.Schema{Fields: []*pb.Field{{Id: 1, Name: "amount", Type: typ}}})
	if err != nil {
		t.Fatal(err)
	}
	b := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "amount", Type: typ}}}}
	nines := strings.Repeat("9", 38)
	for _, coefficient := range []string{"0", "-1", nines, "-" + nines} {
		b.Rows = append(b.Rows, &pb.Row{Values: []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Decimal{Decimal: coefficient}}}})
	}
	b.Rows = append(b.Rows, &pb.Row{Values: []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Null{Null: &pb.Null{}}}}})
	csv := roundTripCSV(t, b)
	want := "amount\n0." + strings.Repeat("0", 38) + "\n-0." + strings.Repeat("0", 37) + "1\n0." + nines + "\n-0." + nines + "\n\\N\n"
	if string(csv) != want {
		t.Fatalf("decimal CSV: got %q, want %q", csv, want)
	}
	data, err := tableio.LocalSeedIPC(t.Context(), schema, csv)
	if err != nil {
		t.Fatal(err)
	}
	r, err := ipc.NewReader(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Release()
	if !r.Next() || r.RecordBatch().NumCols() != 1 || r.RecordBatch().NumRows() != int64(len(b.Rows)) {
		t.Fatalf("incorrect decimal batch: %v", r.Err())
	}
	col, ok := r.RecordBatch().Column(0).(*array.Decimal128)
	if !ok || !arrow.TypeEqual(col.DataType(), &arrow.Decimal128Type{Precision: 38, Scale: 38}) {
		t.Fatal("decimal IPC lost its precision or scale")
	}
	for i, row := range b.Rows {
		cell := row.Values[0]
		if col.IsNull(i) != (cell.GetNull() != nil) || !col.IsNull(i) && col.Value(i).BigInt().String() != cell.GetDecimal() {
			t.Fatalf("decimal coefficient or nullness changed on row %d", i)
		}
	}
	if r.Next() || r.Err() != nil {
		t.Fatalf("unexpected IPC continuation: %v", r.Err())
	}
}

// TestCSVSeedFloatRoundTrip checks both widths bit for bit after retained and streamed CSV pass through local seed
// import. Adjacent values on either side of the normal/subnormal boundary must not collapse into one another.
func TestCSVSeedFloatRoundTrip(t *testing.T) {
	t.Parallel()
	f := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT32}}
	d := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64}}
	schema, err := model.FreezeSchema(t.Context(), &pb.Schema{Fields: []*pb.Field{
		{Id: 1, Name: "f", Type: f}, {Id: 2, Name: "d", Type: d},
	}})
	if err != nil {
		t.Fatal(err)
	}
	b := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "f", Type: f}, {Label: "d", Type: d}}}}
	pairs := []struct {
		f uint32
		d uint64
	}{
		{0, 1 << 63}, {1 << 31, 0}, {1, 1},
		{0x007fffff, 0x000fffffffffffff}, {0x00800000, 0x0010000000000000},
		{0x3f800001, 0x3ff0000000000001}, {0xff7fffff, 0x7fefffffffffffff},
	}
	for _, p := range pairs {
		b.Rows = append(b.Rows, &pb.Row{Values: []*pb.Scalar{
			{Type: f, Value: &pb.Scalar_Float32Bits{Float32Bits: p.f}}, {Type: d, Value: &pb.Scalar_Float64Bits{Float64Bits: p.d}},
		}})
	}
	data, err := tableio.LocalSeedIPC(t.Context(), schema, roundTripCSV(t, b))
	if err != nil {
		t.Fatal(err)
	}
	r, err := ipc.NewReader(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Release()
	if !r.Next() || r.RecordBatch().NumCols() != 2 || r.RecordBatch().NumRows() != int64(len(pairs)) {
		t.Fatalf("unexpected float batch: %v", r.Err())
	}
	singles, ok := r.RecordBatch().Column(0).(*array.Float32)
	doubles, doubleOK := r.RecordBatch().Column(1).(*array.Float64)
	if !ok || !doubleOK || singles.NullN() != 0 || doubles.NullN() != 0 {
		t.Fatal("float IPC changed column widths or introduced NULLs")
	}
	for i, p := range pairs {
		x, y := math.Float32bits(singles.Value(i)), math.Float64bits(doubles.Value(i))
		if x != p.f || y != p.d {
			t.Fatalf("row %d: got bits %08x/%016x, want %08x/%016x", i, x, y, p.f, p.d)
		}
	}
	if r.Next() || r.Err() != nil {
		t.Fatalf("unexpected IPC continuation: %v", r.Err())
	}
}

// TestCSVSeedCivilRoundTrip checks DATE days and TIME microseconds against literal CSV and typed IPC at civil boundaries.
func TestCSVSeedCivilRoundTrip(t *testing.T) {
	t.Parallel()
	day := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_DATE}}
	clock := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_TIME}}
	schema, err := model.FreezeSchema(t.Context(), &pb.Schema{Fields: []*pb.Field{
		{Id: 1, Name: "day", Type: day}, {Id: 2, Name: "clock", Type: clock},
	}})
	if err != nil {
		t.Fatal(err)
	}
	b := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "day", Type: day}, {Label: "clock", Type: clock}}}}
	pairs := []struct{ days, micros int64 }{{-719162, 86399999999}, {-1, 1}, {0, 0}, {11016, 3723000004}, {2932896, 86399999998}}
	for _, p := range pairs {
		b.Rows = append(b.Rows, &pb.Row{Values: []*pb.Scalar{
			{Type: day, Value: &pb.Scalar_Temporal{Temporal: p.days}}, {Type: clock, Value: &pb.Scalar_Temporal{Temporal: p.micros}},
		}})
	}
	csv := roundTripCSV(t, b)
	const want = "day,clock\n0001-01-01,23:59:59.999999\n1969-12-31,00:00:00.000001\n1970-01-01,00:00:00.000000\n" +
		"2000-02-29,01:02:03.000004\n9999-12-31,23:59:59.999998\n"
	if string(csv) != want {
		t.Fatalf("civil CSV: got %q, want %q", csv, want)
	}
	data, err := tableio.LocalSeedIPC(t.Context(), schema, csv)
	if err != nil {
		t.Fatal(err)
	}
	r, err := ipc.NewReader(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Release()
	if !r.Next() || r.RecordBatch().NumCols() != 2 || r.RecordBatch().NumRows() != int64(len(pairs)) {
		t.Fatalf("unexpected civil batch: %v", r.Err())
	}
	dates, dateOK := r.RecordBatch().Column(0).(*array.Date32)
	times, timeOK := r.RecordBatch().Column(1).(*array.Time64)
	if !dateOK || !timeOK || !arrow.TypeEqual(times.DataType(), &arrow.Time64Type{Unit: arrow.Microsecond}) {
		t.Fatal("expected DATE32 and microsecond TIME64")
	}
	for i, p := range pairs {
		if dates.IsNull(i) || times.IsNull(i) || int64(dates.Value(i)) != p.days || int64(times.Value(i)) != p.micros {
			t.Fatalf("row %d: expected day %d and clock %d, got %v and %v", i, p.days, p.micros, dates.ValueStr(i), times.ValueStr(i))
		}
	}
	if r.Next() || r.Err() != nil {
		t.Fatalf("unexpected IPC continuation: %v", r.Err())
	}
}

// TestCSVSeedTimestampRoundTrip checks microseconds and timezone metadata across paged and retained CSV import.
// The two columns traverse the supported civil-year range in opposite directions so a column swap cannot pass.
func TestCSVSeedTimestampRoundTrip(t *testing.T) {
	t.Parallel()
	wall := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP}}
	utc := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ}}
	schema, err := model.FreezeSchema(t.Context(), &pb.Schema{Fields: []*pb.Field{
		{Id: 1, Name: "wall", Type: wall}, {Id: 2, Name: "instant", Type: utc},
	}})
	if err != nil {
		t.Fatal(err)
	}
	b := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "wall", Type: wall}, {Label: "instant", Type: utc}}}}
	forward := []int64{-62135596800000000, -1, 0, 1, 253402300799999999}
	for i, us := range forward {
		b.Rows = append(b.Rows, &pb.Row{Values: []*pb.Scalar{
			{Type: wall, Value: &pb.Scalar_Temporal{Temporal: us}},
			{Type: utc, Value: &pb.Scalar_Temporal{Temporal: forward[len(forward)-1-i]}},
		}})
	}
	data, err := tableio.LocalSeedIPC(t.Context(), schema, roundTripCSV(t, b))
	if err != nil {
		t.Fatal(err)
	}
	r, err := ipc.NewReader(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Release()
	if !r.Next() || r.RecordBatch().NumCols() != 2 || r.RecordBatch().NumRows() != int64(len(forward)) {
		t.Fatalf("unexpected timestamp batch: %v", r.Err())
	}
	for j, zone := range []string{"", "UTC"} {
		col, ok := r.RecordBatch().Column(j).(*array.Timestamp)
		if !ok || !arrow.TypeEqual(col.DataType(), &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: zone}) {
			t.Fatalf("column %d: expected microsecond timestamp with timezone %q, got %v", j, zone, r.RecordBatch().Column(j).DataType())
		}
		for i, row := range b.Rows {
			if col.IsNull(i) || int64(col.Value(i)) != row.Values[j].GetTemporal() {
				t.Fatalf("timestamp changed at row %d, column %d: got %v", i, j, col.Value(i))
			}
		}
	}
	if r.Next() || r.Err() != nil {
		t.Fatalf("unexpected IPC continuation: %v", r.Err())
	}
}

// TestCSVSeedBinaryRoundTrip checks that binary continuation pages preserve NULL, empty and fixed-width values on import.
// UUIDs must retain their Arrow extension type, byte order and all-zero value distinct from NULL.
func TestCSVSeedBinaryRoundTrip(t *testing.T) {
	t.Parallel()
	bin := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BINARY}}
	fixed := &pb.DataType{Kind: &pb.DataType_FixedBytes{FixedBytes: 2}}
	id := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_UUID}}
	schema, err := model.FreezeSchema(t.Context(), &pb.Schema{Fields: []*pb.Field{
		{Id: 1, Name: "payload", Type: bin}, {Id: 2, Name: "tag", Type: fixed}, {Id: 3, Name: "id", Type: id},
	}})
	if err != nil {
		t.Fatal(err)
	}
	cell := func(typ *pb.DataType, value []byte) *pb.Scalar {
		if value == nil {
			return &pb.Scalar{Type: typ, Value: &pb.Scalar_Null{Null: &pb.Null{}}}
		}
		return &pb.Scalar{Type: typ, Value: &pb.Scalar_Binary{Binary: value}}
	}
	b := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "payload", Type: bin}, {Label: "tag", Type: fixed}, {Label: "id", Type: id}}}}
	values := [][3][]byte{
		{{}, nil, make([]byte, 16)},
		{bytes.Repeat([]byte{0, 0xff}, 2500), {0, 0}, {0x80, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 0xff}},
		{nil, {0xfe, 0x01}, nil},
	}
	for _, v := range values {
		u := &pb.Scalar{Type: id, Value: &pb.Scalar_Null{Null: &pb.Null{}}}
		if v[2] != nil {
			u.Value = &pb.Scalar_Uuid{Uuid: v[2]}
		}
		b.Rows = append(b.Rows, &pb.Row{Values: []*pb.Scalar{cell(bin, v[0]), cell(fixed, v[1]), u}})
	}
	data, err := tableio.LocalSeedIPC(t.Context(), schema, roundTripCSV(t, b))
	if err != nil {
		t.Fatal(err)
	}
	r, err := ipc.NewReader(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Release()
	if !r.Next() || r.RecordBatch().NumCols() != 3 || r.RecordBatch().NumRows() != int64(len(values)) {
		t.Fatalf("missing binary rows or wrong column count: %v", r.Err())
	}
	payload, ok := r.RecordBatch().Column(0).(*array.Binary)
	tag, fixedOK := r.RecordBatch().Column(1).(*array.FixedSizeBinary)
	ids, uuidOK := r.RecordBatch().Column(2).(*extensions.UUIDArray)
	if !ok || !fixedOK || !uuidOK {
		t.Fatalf("unexpected binary column types %T, %T, %T", r.RecordBatch().Column(0), r.RecordBatch().Column(1), r.RecordBatch().Column(2))
	}
	for i, v := range values {
		if payload.IsNull(i) != (v[0] == nil) || !payload.IsNull(i) && !bytes.Equal(payload.Value(i), v[0]) ||
			tag.IsNull(i) != (v[1] == nil) || !tag.IsNull(i) && !bytes.Equal(tag.Value(i), v[1]) ||
			ids.IsNull(i) != (v[2] == nil) || !ids.IsNull(i) && ids.Value(i) != [16]byte(v[2]) {
			t.Fatalf("binary row %d differs after export and import", i)
		}
	}
	if r.Next() || r.Err() != nil {
		t.Fatalf("unexpected IPC continuation: %v", r.Err())
	}
}
