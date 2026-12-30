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
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/gostdlib/base/values/sizes"
)

// TestParquetOutput checks that a chunk crossing the file ceiling is refused in full, even as the file approaches its footer.
// Neither a refused chunk nor a later smaller write may extend the partial export.
func TestParquetOutput(t *testing.T) {
	t.Parallel()
	var buf bytes.Buffer
	out := parquetOutput{ctx: t.Context(), dst: &buf}
	chunk := make([]byte, sizes.MiB)
	for range 7 {
		if _, err := out.Write(chunk); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := out.Write(chunk[:len(chunk)-1]); err != nil {
		t.Fatal(err)
	}
	n, err := out.Write([]byte("xx"))
	if n != 0 || err == nil {
		t.Fatal("partial over-limit write", n, err)
	}
	if n, cause := out.Write([]byte("x")); n != 0 || !errors.Is(cause, err) || buf.Len() != 8*sizes.MiB-1 {
		t.Fatal("smaller write bypassed the failed export", n, cause, buf.Len())
	}
}

// TestParquetCanceledOutput cancels during the encoder's first private write. Even writer cleanup must not send
// more chunks to the destination, and an export with only a prefix is not successful.
func TestParquetCanceledOutput(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	calls := 0
	sink := outputWrite(func(p []byte) (int, error) {
		calls++
		cancel()
		return len(p), nil
	})
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	b := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "id", Type: typ}}}}
	err := encodeQueryParquet(ctx, sink, exportReply(b))
	if !errors.Is(err, context.Canceled) || calls != 1 {
		t.Fatalf("canceled export: %d destination writes, err=%v", calls, err)
	}
}

// TestParquetFooter checks that a successful terminal status cannot hide a destination failure on the final bytes,
// even when the destination accepted the whole file before reporting the error.
func TestParquetFooter(t *testing.T) {
	t.Parallel()
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	b := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "id", Type: typ}}}}
	page := &pb.ExecuteQueryResponse{SnapshotId: "00000000-0000-4000-8000-000000000001", Page: &pb.FetchCursorResponse{Batch: b, Eof: true}}
	var reference []byte
	tests := []struct {
		name    string
		missing int
		wantErr bool
	}{
		{"Success: complete footer", 0, false},
		{"Error: last byte refused", 1, true},
		{"Error: all footer bytes accepted with a write error", 0, true},
	}
	for _, test := range tests {
		var buf bytes.Buffer
		calls := 0
		failed := false
		dst := outputWrite(func(p []byte) (int, error) {
			if failed {
				t.Fatal(test.name, "write after destination failure")
			}
			if test.wantErr && buf.Len()+len(p) >= len(reference) {
				n, _ := buf.Write(p[:len(reference)-test.missing-buf.Len()])
				failed = true
				return n, io.ErrClosedPipe
			}
			return buf.Write(p)
		})
		err := encodeParquetStream(t.Context(), dst, func() (*pb.ExecuteQueryResponse, error) {
			calls++
			if calls == 1 {
				return page, nil
			}
			return nil, io.EOF
		})
		if calls != 2 || failed != test.wantErr || (err != nil) != test.wantErr {
			t.Fatalf("%s: receives=%d, destination failed=%t, err=%v", test.name, calls, failed, err)
		}
		if !test.wantErr {
			reference = buf.Bytes()
			if len(reference) <= 8 || !bytes.HasSuffix(reference, []byte("PAR1")) {
				t.Fatal(test.name, "missing footer")
			}
		} else if !errors.Is(err, io.ErrClosedPipe) || !bytes.Equal(buf.Bytes(), reference[:len(reference)-test.missing]) {
			t.Fatal(test.name, "wrong error or accepted bytes", err)
		}
	}
}

// TestParquetLogicalValues distinguishes timezone-free timestamps from UTC instants and empty binary from NULL.
func TestParquetLogicalValues(t *testing.T) {
	t.Parallel()
	values := []struct {
		name string
		kind pb.PrimitiveType
		typ  arrow.DataType
		n    int64
	}{
		{"day", pb.PrimitiveType_PRIMITIVE_TYPE_DATE, arrow.FixedWidthTypes.Date32, -1},
		{"clock", pb.PrimitiveType_PRIMITIVE_TYPE_TIME, arrow.FixedWidthTypes.Time64us, 86399999999},
		{"local", pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP, &arrow.TimestampType{Unit: arrow.Microsecond}, -1},
		{"instant", pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ, arrow.FixedWidthTypes.Timestamp_us, 9007199254740993},
		{"bytes", pb.PrimitiveType_PRIMITIVE_TYPE_BINARY, arrow.BinaryTypes.Binary, 0},
	}
	first, second, third := &pb.Row{}, &pb.Row{}, &pb.Row{}
	b := &pb.Batch{Schema: &pb.ResultSchema{}, Rows: []*pb.Row{first, second, third}}
	for _, v := range values {
		typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: v.kind}}
		b.Schema.Columns = append(b.Schema.Columns, &pb.ResultColumn{Label: v.name, Type: typ})
		s := &pb.Scalar{Type: typ, Value: &pb.Scalar_Temporal{Temporal: v.n}}
		empty := &pb.Scalar{Type: typ, Value: &pb.Scalar_Null{Null: &pb.Null{}}}
		if v.kind == pb.PrimitiveType_PRIMITIVE_TYPE_BINARY {
			s.Value = &pb.Scalar_Binary{Binary: []byte{0xff, 0, 0x80}}
			empty.Value = &pb.Scalar_Binary{}
		}
		first.Values = append(first.Values, s)
		second.Values = append(second.Values, empty)
		third.Values = append(third.Values, &pb.Scalar{Type: typ, Value: &pb.Scalar_Null{Null: &pb.Null{}}})
	}
	data, err := queryParquet(t.Context(), exportReply(b))
	if err != nil {
		t.Fatal(err)
	}
	tab, err := pqarrow.ReadTable(t.Context(), bytes.NewReader(data), nil, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	if err != nil {
		t.Fatal(err)
	}
	defer tab.Release()
	for i, v := range values {
		col := tab.Column(i).Data().Chunk(0)
		if !arrow.TypeEqual(col.DataType(), v.typ) || col.Len() != 3 || col.IsNull(0) || !col.IsNull(2) {
			t.Fatal(v.name, col.DataType(), col)
		}
		var got int64
		switch a := col.(type) {
		case *array.Date32:
			got = int64(a.Value(0))
		case *array.Time64:
			got = int64(a.Value(0))
		case *array.Timestamp:
			got = int64(a.Value(0))
		case *array.Binary:
			if !bytes.Equal(a.Value(0), first.Values[i].GetBinary()) || a.IsNull(1) || len(a.Value(1)) != 0 {
				t.Fatal(v.name, a)
			}
			continue
		}
		if got != v.n || !col.IsNull(1) {
			t.Fatal(v.name, got, col)
		}
	}
}

// TestParquetFloatBits checks same-width result export without floating-point comparisons or NaN normalization.
// Distinct NaN payloads, infinity signs, subnormals, signed zeros and SQL NULL must survive in row order.
func TestParquetFloatBits(t *testing.T) {
	t.Parallel()
	narrow := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT32}}
	wide := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64}}
	b := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "n", Type: narrow}, {Label: "w", Type: wide}}}}
	values := []struct {
		n uint32
		w uint64
	}{
		{0, 0}, {0x80000000, 0x8000000000000000}, {1, 1},
		{0x7f800000, 0x7ff0000000000000}, {0xff800000, 0xfff0000000000000},
		{0x7fc00042, 0x7ff8000000000042}, {0x7fc00043, 0x7ff8000000000043},
		{0xff800001, 0xfff0000000000001},
	}
	for _, v := range values {
		b.Rows = append(b.Rows, &pb.Row{Values: []*pb.Scalar{
			{Type: narrow, Value: &pb.Scalar_Float32Bits{Float32Bits: v.n}},
			{Type: wide, Value: &pb.Scalar_Float64Bits{Float64Bits: v.w}},
		}})
	}
	b.Rows = append(b.Rows, &pb.Row{Values: []*pb.Scalar{
		{Type: narrow, Value: &pb.Scalar_Null{Null: &pb.Null{}}}, {Type: wide, Value: &pb.Scalar_Null{Null: &pb.Null{}}},
	}})
	data, err := queryParquet(t.Context(), exportReply(b))
	if err != nil {
		t.Fatal(err)
	}
	tab, err := pqarrow.ReadTable(t.Context(), bytes.NewReader(data), nil, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	if err != nil {
		t.Fatal(err)
	}
	defer tab.Release()
	n := tab.Column(0).Data().Chunk(0).(*array.Float32)
	w := tab.Column(1).Data().Chunk(0).(*array.Float64)
	if n.Len() != len(b.Rows) || w.Len() != len(b.Rows) || !n.IsNull(len(values)) || !w.IsNull(len(values)) {
		t.Fatal("Parquet export changed the row count or trailing NULL")
	}
	for i, v := range values {
		if n.IsNull(i) || w.IsNull(i) || math.Float32bits(n.Value(i)) != v.n || math.Float64bits(w.Value(i)) != v.w {
			t.Fatalf("row %d: got bits %08x/%016x, want %08x/%016x", i, math.Float32bits(n.Value(i)), math.Float64bits(w.Value(i)), v.n, v.w)
		}
	}
}

// TestParquetFixed checks the UUID annotation and byte order, fixed width, nullable storage and its preflight bound.
func TestParquetFixed(t *testing.T) {
	t.Parallel()
	id := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_UUID}}
	fixed := &pb.DataType{Kind: &pb.DataType_FixedBytes{FixedBytes: 16}}
	raw := []byte{0xff, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 0x80}
	b := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "uuid", Type: id}, {Label: "fixed", Type: fixed}}},
		Rows: []*pb.Row{{Values: []*pb.Scalar{{Type: id, Value: &pb.Scalar_Uuid{Uuid: raw}}, {Type: fixed, Value: &pb.Scalar_Binary{Binary: raw}}}},
			{Values: []*pb.Scalar{{Type: id, Value: &pb.Scalar_Null{Null: &pb.Null{}}}, {Type: fixed, Value: &pb.Scalar_Null{Null: &pb.Null{}}}}}}}
	data, err := queryParquet(t.Context(), exportReply(b))
	if err != nil {
		t.Fatal(err)
	}
	tab, err := pqarrow.ReadTable(t.Context(), bytes.NewReader(data), nil, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	if err != nil {
		t.Fatal(err)
	}
	defer tab.Release()
	u := tab.Column(0).Data().Chunk(0).(*extensions.UUIDArray)
	f := tab.Column(1).Data().Chunk(0).(*array.FixedSizeBinary)
	if u.Value(0) != [16]byte(raw) || !bytes.Equal(f.Value(0), raw) || !u.IsNull(1) || !f.IsNull(1) {
		t.Fatal(u, f)
	}
	b.Rows = b.Rows[1:]
	fixed.Kind = &pb.DataType_FixedBytes{FixedBytes: parquetFixedWidth}
	for len(b.Rows) <= parquetInput/parquetFixedWidth {
		b.Rows = append(b.Rows, b.Rows[0])
	}
	if data, err := queryParquet(t.Context(), exportReply(b)); err == nil || data != nil {
		t.Fatal("NULL fixed-width slots exceeded the logical array bound")
	}
}

// BenchmarkParquetDecimalRows measures appending 256 exact short or full-width coefficients to a fresh Arrow record builder.
func BenchmarkParquetDecimalRows(b *testing.B) {
	typ := &pb.DataType{Kind: &pb.DataType_Decimal{Decimal: &pb.DecimalType{Precision: 38, Scale: 9}}}
	layout, err := parquetSchema([]*pb.ResultColumn{{Label: "amount", Type: typ}})
	if err != nil {
		b.Fatal(err)
	}
	for _, coefficient := range []string{"-9007199254740993", "-" + strings.Repeat("9", 38)} {
		b.Run(coefficient, func(b *testing.B) {
			var rows []*pb.Row
			for range 256 {
				rows = append(rows, &pb.Row{Values: []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Decimal{Decimal: coefficient}}}})
			}
			b.ReportAllocs()
			for b.Loop() {
				builder := array.NewRecordBuilder(memory.DefaultAllocator, layout.schema)
				err := appendParquetRows(b.Context(), builder, rows)
				builder.Release()
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// TestParquetDecimal checks exact wire coefficients through Parquet, including a negative value with a zero low word.
func TestParquetDecimal(t *testing.T) {
	t.Parallel()
	typ := &pb.DataType{Kind: &pb.DataType_Decimal{Decimal: &pb.DecimalType{Precision: 38, Scale: 9}}}
	b := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "amount", Type: typ}}}}
	values := []string{"99999999999999999999999999999999999999", "-99999999999999999999999999999999999999",
		"-18446744073709551616", "-18446744073709551617", "-9007199254740993", "0"}
	for _, v := range values {
		b.Rows = append(b.Rows, &pb.Row{Values: []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Decimal{Decimal: v}}}})
	}
	b.Rows = append(b.Rows, &pb.Row{Values: []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Null{Null: &pb.Null{}}}}})
	data, err := queryParquet(t.Context(), exportReply(b))
	if err != nil {
		t.Fatal(err)
	}
	tab, err := pqarrow.ReadTable(t.Context(), bytes.NewReader(data), nil, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	if err != nil {
		t.Fatal(err)
	}
	defer tab.Release()
	col := tab.Column(0).Data().Chunk(0).(*array.Decimal128)
	if !arrow.TypeEqual(col.DataType(), &arrow.Decimal128Type{Precision: 38, Scale: 9}) || col.Len() != len(values)+1 || !col.IsNull(len(values)) {
		t.Fatal(col.DataType(), col)
	}
	for i, v := range values {
		if col.IsNull(i) || col.Value(i).BigInt().String() != v {
			t.Fatal(i, col.Value(i))
		}
	}
}

// TestParquetStream requires one complete file in page order, including across bounded row groups, or no prefix on a late failure. Oversized
// terminal pages must not cause another receive, even when only their repeated schema exceeds the byte limit.
func TestParquetStream(t *testing.T) {
	t.Parallel()
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	first := &pb.ExecuteQueryResponse{SnapshotId: "00000000-0000-4000-8000-000000000001", Page: &pb.FetchCursorResponse{Batch: &pb.Batch{
		Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "n", Type: typ}}},
		Rows:   []*pb.Row{{Values: []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Integer{Integer: 7}}}}},
	}}}
	last := first.CloneVT()
	last.Page.Page, last.Page.Eof = 1, true
	last.Page.Batch.Rows[0].Values[0].Value = &pb.Scalar_Integer{Integer: 3}
	full := first.CloneVT()
	for len(full.Page.Batch.Rows) < parquetRows {
		full.Page.Batch.Rows = append(full.Page.Batch.Rows, full.Page.Batch.Rows[0])
	}
	crossing := first.CloneVT()
	crossing.Page.Batch.Rows = full.Page.Batch.Rows[:parquetGroupRows+1]
	exact := first.CloneVT()
	exact.Page.Batch.Rows = full.Page.Batch.Rows[:parquetGroupRows]
	emptyEnd := last.CloneVT()
	emptyEnd.Page.Batch.Rows = nil
	emptyOnly := emptyEnd.CloneVT()
	emptyOnly.Page.Page = 0
	large, repeated := first.CloneVT(), last.CloneVT()
	large.Page.Batch.Schema.Columns[0].Label = strings.Repeat("x", parquetInput/2)
	repeated.Page.Batch.Schema.Columns[0].Label = large.Page.Batch.Schema.Columns[0].Label
	unnamed := first.CloneVT()
	unnamed.Page.Batch.Schema.Columns[0].Label = ""
	slots := first.CloneVT()
	fixed := &pb.DataType{Kind: &pb.DataType_FixedBytes{FixedBytes: parquetFixedWidth}}
	slots.Page.Batch.Schema.Columns[0].Type = fixed
	row := &pb.Row{Values: []*pb.Scalar{{Type: fixed, Value: &pb.Scalar_Null{Null: &pb.Null{}}}}}
	slots.Page.Batch.Rows = []*pb.Row{row}
	finalSlot := slots.CloneVT()
	finalSlot.Page.Page, finalSlot.Page.Eof = 1, true
	for len(slots.Page.Batch.Rows) < parquetInput/parquetFixedWidth {
		slots.Page.Batch.Rows = append(slots.Page.Batch.Rows, row)
	}
	for _, test := range []struct {
		name    string
		first   *pb.ExecuteQueryResponse
		last    *pb.ExecuteQueryResponse
		end     error
		calls   int
		wantErr bool
	}{
		{"Success: both pages in cursor order", first, last, io.EOF, 3, false},
		{"Success: typed empty export", emptyOnly, nil, io.EOF, 2, false},
		{"Success: empty terminal page after an exact group", exact, emptyEnd, io.EOF, 3, false},
		{"Success: row group within a page and tail shared with next page", crossing, last, io.EOF, 3, false},
		{"Error: terminal transport failure after a complete private row group", crossing, last, io.ErrClosedPipe, 3, true},
		{"Error: terminal transport failure", first, last, io.ErrClosedPipe, 3, true},
		{"Error: individually bounded pages exceed the total row limit", full, last, io.EOF, 2, true},
		{"Error: repeated schema exceeds the remaining bytes", large, repeated, io.EOF, 2, true},
		{"Error: unnamed Parquet column on first page", unnamed, last, io.EOF, 1, true},
		{"Error: next NULL fixed slot exceeds the cumulative array budget", slots, finalSlot, io.EOF, 2, true},
	} {
		pages := []*pb.ExecuteQueryResponse{test.first}
		if test.last != nil {
			pages = append(pages, test.last)
		}
		calls := 0
		var out bytes.Buffer
		err := writeParquetStream(t.Context(), &out, func() (*pb.ExecuteQueryResponse, error) {
			calls++
			if len(pages) == 0 {
				return nil, test.end
			}
			v := pages[0]
			pages = pages[1:]
			return v, nil
		})
		if calls != test.calls || (err != nil) != test.wantErr || test.wantErr && out.Len() != 0 {
			t.Fatalf("%s: %d receives, %d bytes, %v", test.name, calls, out.Len(), err)
		}
		if test.wantErr {
			continue
		}
		tab, err := pqarrow.ReadTable(t.Context(), bytes.NewReader(out.Bytes()), nil, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
		if err != nil {
			t.Fatal(test.name, err)
		}
		firstRows := int64(len(test.first.Page.Batch.Rows))
		total := firstRows + int64(len(test.last.GetPage().GetBatch().GetRows()))
		if tab.NumRows() != total || tab.Column(0).Name() != "n" {
			t.Fatal(test.name, tab.NumRows())
		}
		var pos int64
		for _, chunk := range tab.Column(0).Data().Chunks() {
			values := chunk.(*array.Int64)
			for i := range values.Len() {
				pos++
				if pos <= firstRows && values.Value(i) != 7 || pos > firstRows && values.Value(i) != 3 {
					t.Fatal(test.name, pos, values.Value(i))
				}
			}
		}
		tab.Release()
		reader, err := file.NewParquetReader(bytes.NewReader(out.Bytes()))
		if err != nil {
			t.Fatal(test.name, err)
		}
		groups := reader.NumRowGroups()
		if err := reader.Close(); err != nil || groups != max(1, int((total+parquetGroupRows-1)/parquetGroupRows)) {
			t.Fatal(test.name, groups, err)
		}
	}
}

// TestQueryParquet reads the completed file back by position. Empty strings and NULL, large integers and
// signed float zero must survive; a failed conversion returns no file prefix.
func TestQueryParquet(t *testing.T) {
	t.Parallel()
	typ := func(k pb.PrimitiveType) *pb.DataType { return &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: k}} }
	i64, text, f32 := typ(pb.PrimitiveType_PRIMITIVE_TYPE_INT64), typ(pb.PrimitiveType_PRIMITIVE_TYPE_STRING), typ(pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT32)
	b := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "n", Type: i64}, {Label: "s", Type: text}, {Label: "f", Type: f32}}}}
	r := &pb.Row{Values: []*pb.Scalar{{Type: i64, Value: &pb.Scalar_Integer{Integer: 9007199254740993}},
		{Type: text, Value: &pb.Scalar_Text{}}, {Type: f32, Value: &pb.Scalar_Float32Bits{}}}}
	second := r.CloneVT()
	second.Values[1].Value = &pb.Scalar_Null{Null: &pb.Null{}}
	second.Values[2].Value = &pb.Scalar_Float32Bits{Float32Bits: 0x80000000}
	b.Rows = []*pb.Row{r, second}
	for _, test := range []struct {
		name    string
		edit    func(*pb.Batch)
		wantErr bool
	}{
		{"Success: typed rows", nil, false},
		{"Success: empty table retains all columns", func(b *pb.Batch) { b.Rows = nil }, false},
		{"Error: duplicate output labels", func(b *pb.Batch) { b.Schema.Columns[1].Label = "n" }, true},
		{"Error: unnamed output", func(b *pb.Batch) { b.Schema.Columns[0].Label = "" }, true},
		{"Error: late malformed row", func(b *pb.Batch) { b.Rows[1].Values = nil }, true},
	} {
		src := b.CloneVT()
		if test.edit != nil {
			test.edit(src)
		}
		data, err := queryParquet(t.Context(), exportReply(src))
		if (err != nil) != test.wantErr || test.wantErr && data != nil {
			t.Fatalf("%s: %d bytes, %v", test.name, len(data), err)
		}
		if test.wantErr {
			continue
		}
		tab, err := pqarrow.ReadTable(t.Context(), bytes.NewReader(data), nil, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
		if err != nil {
			t.Fatal(test.name, err)
		}
		if tab.NumRows() != int64(len(src.Rows)) || tab.NumCols() != 3 || tab.Column(0).Name() != "n" ||
			tab.Column(1).Name() != "s" || tab.Column(2).Name() != "f" {
			t.Fatal(test.name, tab.Schema())
		}
		if tab.NumRows() > 0 {
			ints := tab.Column(0).Data().Chunk(0).(*array.Int64)
			txt := tab.Column(1).Data().Chunk(0).(*array.String)
			floats := tab.Column(2).Data().Chunk(0).(*array.Float32)
			if ints.Value(1) != 9007199254740993 || txt.IsNull(0) || txt.Value(0) != "" || !txt.IsNull(1) ||
				math.Float32bits(floats.Value(0)) != 0 || math.Float32bits(floats.Value(1)) != 0x80000000 {
				t.Fatal(test.name, ints, txt, floats)
			}
		}
		tab.Release()
	}
}
