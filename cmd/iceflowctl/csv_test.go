package main

import (
	"bytes"
	"io"
	"math"
	"strings"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/gostdlib/base/values/sizes"
)

// TestCSVCanceledOutput checks cancellation before a buffered header and during quoted text or binary records
// spanning several flushes. A binary continuation page has no header write to trigger cancellation.
func TestCSVCanceledOutput(t *testing.T) {
	t.Parallel()
	text := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_STRING}}
	row := &pb.Row{Values: []*pb.Scalar{{Type: text, Value: &pb.Scalar_Text{Text: strings.Repeat(`"`, 8192)}}}}
	bin := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BINARY}}
	payload := &pb.Row{Values: []*pb.Scalar{{Type: bin, Value: &pb.Scalar_Binary{Binary: make([]byte, 8192)}}}}
	for _, test := range []struct {
		name   string
		typ    *pb.DataType
		rows   []*pb.Row
		header bool
		want   int
	}{
		{"Error: canceled before header", text, nil, true, 0},
		{"Error: canceled within a quoted record", text, []*pb.Row{row}, true, 1},
		{"Error: canceled within a binary continuation page", bin, []*pb.Row{payload}, false, 1},
	} {
		ctx, cancel := context.WithCancel(t.Context())
		if test.want == 0 {
			cancel()
		}
		calls := 0
		sink := outputWrite(func(p []byte) (int, error) {
			calls++
			cancel()
			return len(p), nil
		})
		b := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "s", Type: test.typ}}}, Rows: test.rows}
		err := encodeCSV(ctx, sink, b, test.header)
		cancel()
		if !errors.Is(err, context.Canceled) || calls != test.want {
			t.Errorf("%s: got %d writes and %v, want %d writes and cancellation", test.name, calls, err, test.want)
		}
	}
}

// TestCSVInvalidWriteCount checks a broken destination during a multi-flush record; the encoder must stop without panic.
func TestCSVInvalidWriteCount(t *testing.T) {
	t.Parallel()
	text := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_STRING}}
	b := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "s", Type: text}}},
		Rows: []*pb.Row{{Values: []*pb.Scalar{{Type: text, Value: &pb.Scalar_Text{Text: strings.Repeat("a", 8192)}}}}}}
	for _, test := range []struct {
		name  string
		over  bool
		fault error
	}{
		{"Error: negative count", false, nil},
		{"Error: oversized count with destination failure", true, io.ErrClosedPipe},
	} {
		writes := 0
		err := encodeCSV(t.Context(), outputWrite(func(p []byte) (int, error) {
			writes++
			if test.over {
				return len(p) + 1, test.fault
			}
			return -1, test.fault
		}), b, true)
		if err == nil || writes != 1 || test.fault != nil && !errors.Is(err, test.fault) {
			t.Errorf("%s: got %d writes and %v", test.name, writes, err)
		}
	}
}

// BenchmarkBinaryCSV measures first and continuation page rendering for 64 rows with one 4 KiB binary cell each.
func BenchmarkBinaryCSV(b *testing.B) {
	bin := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BINARY}}
	page := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "payload", Type: bin}}}}
	for range 64 {
		page.Rows = append(page.Rows, &pb.Row{Values: []*pb.Scalar{{Type: bin, Value: &pb.Scalar_Binary{Binary: make([]byte, 4*sizes.KiB)}}}})
	}
	for _, name := range []string{"first", "continuation"} {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := batchCSV(b.Context(), page, name == "first"); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// TestStreamCSV checks page-wise export with a single header. A failed terminal status must not publish
// the last page, even if it is the only one, while a genuine empty result still has its header.
func TestStreamCSV(t *testing.T) {
	t.Parallel()
	text := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_STRING}}
	first := &pb.ExecuteQueryResponse{SnapshotId: "00000000-0000-4000-8000-000000000001", Page: &pb.FetchCursorResponse{
		Batch: &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "label", Type: text}}},
			Rows: []*pb.Row{{Values: []*pb.Scalar{{Type: text, Value: &pb.Scalar_Text{Text: "a,\nb"}}}}}}}}
	last := first.CloneVT()
	last.Page.Page, last.Page.Eof = 1, true
	last.Page.Batch.Rows[0].Values[0].Value = &pb.Scalar_Null{Null: &pb.Null{}}
	empty := last.CloneVT()
	empty.Page.Page, empty.Page.Batch.Rows = 0, nil
	changed := last.CloneVT()
	changed.Page.Batch.Schema.Columns[0].Label = "different"
	const partial = "label\n\"a,\nb\"\n"
	tests := []struct {
		name    string
		pages   []*pb.ExecuteQueryResponse
		end     error
		want    string
		wantErr bool
	}{
		{"Success: multiline field then NULL across pages", []*pb.ExecuteQueryResponse{first, last}, io.EOF, partial + "\\N\n", false},
		{"Success: empty stream", []*pb.ExecuteQueryResponse{empty}, io.EOF, "label\n", false},
		{"Error: changed header is never appended", []*pb.ExecuteQueryResponse{first, changed}, io.EOF, partial, true},
		{"Error: terminal rows withheld", []*pb.ExecuteQueryResponse{first, last}, io.ErrClosedPipe, partial, true},
		{"Error: terminal-only header withheld", []*pb.ExecuteQueryResponse{empty}, io.ErrClosedPipe, "", true},
	}
	for _, test := range tests {
		var out bytes.Buffer
		pages := test.pages
		err := writeStream(t.Context(), &out, func() (*pb.ExecuteQueryResponse, error) {
			if len(pages) == 0 {
				return nil, test.end
			}
			page := pages[0]
			pages = pages[1:]
			return page, nil
		}, true)
		if (err != nil) != test.wantErr || out.String() != test.want {
			t.Fatalf("%s: got %q, err %v; want %q", test.name, out.String(), err, test.want)
		}
	}
}

// exportReply wraps a borrowed fixture batch in an identified, completed durable read.
func exportReply(b *pb.Batch) *pb.ExecuteTransactionResponse {
	return &pb.ExecuteTransactionResponse{Result: &pb.ExecutionResult{TransactionId: fixtureTransaction, AttemptId: 1,
		State:   &pb.ExecutionResult_ReadComplete{ReadComplete: &pb.ReadComplete{SnapshotId: "00000000-0000-4000-8000-000000000001"}},
		Results: []*pb.Batch{b}}}
}

// TestQueryCSV preserves ordered duplicate headers, distinct binary cells, exact signed integers and quoted multiline strings. Pending,
// expired and malformed replies cannot masquerade as a header-only table or yield partial results.
func TestQueryCSV(t *testing.T) {
	t.Parallel()
	typ := func(p pb.PrimitiveType) *pb.DataType { return &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: p}} }
	i64, text := typ(pb.PrimitiveType_PRIMITIVE_TYPE_INT64), typ(pb.PrimitiveType_PRIMITIVE_TYPE_STRING)
	b := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "x", Type: i64}, {Label: "x", Type: text}}},
		Rows: []*pb.Row{{Values: []*pb.Scalar{{Type: i64, Value: &pb.Scalar_Integer{Integer: -9223372036854775808}},
			{Type: text, Value: &pb.Scalar_Text{Text: "a,\"b\"\nc"}}}}}}
	const header = "x,x\n"
	tests := []struct {
		name    string
		edit    func(*pb.ExecutionResult)
		want    string
		wantErr bool
	}{
		{"Success: exact positional CSV", nil, header + "-9223372036854775808,\"a,\"\"b\"\"\nc\"\n", false},
		{"Success: genuine empty batch", func(r *pb.ExecutionResult) { r.Results[0].Rows = nil }, header, false},
		{"Success: pre-epoch date", func(r *pb.ExecutionResult) {
			day := typ(pb.PrimitiveType_PRIMITIVE_TYPE_DATE)
			r.Results[0].Schema.Columns[1].Type = day
			r.Results[0].Rows[0].Values[1] = &pb.Scalar{Type: day, Value: &pb.Scalar_Temporal{Temporal: -1}}
		}, header + "-9223372036854775808,1969-12-31\n", false},
		{"Error: date beyond four-digit year", func(r *pb.ExecutionResult) {
			day := typ(pb.PrimitiveType_PRIMITIVE_TYPE_DATE)
			r.Results[0].Schema.Columns[1].Type = day
			r.Results[0].Rows[0].Values[1] = &pb.Scalar{Type: day, Value: &pb.Scalar_Temporal{Temporal: 2932897}}
		}, "", true},
		{"Success: binary CSV preserves bytes, empty and NULL", func(r *pb.ExecutionResult) {
			bin := typ(pb.PrimitiveType_PRIMITIVE_TYPE_BINARY)
			r.Results[0] = &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "payload", Type: bin}}},
				Rows: []*pb.Row{
					{Values: []*pb.Scalar{{Type: bin, Value: &pb.Scalar_Binary{Binary: []byte{0xff, 0, 0xab}}}}},
					{Values: []*pb.Scalar{{Type: bin, Value: &pb.Scalar_Binary{}}}},
					{Values: []*pb.Scalar{{Type: bin, Value: &pb.Scalar_Null{Null: &pb.Null{}}}}},
				}}
		}, "payload\n\\xff00ab\n\\x\n\\N\n", false},
		{"Success: binary record spans flushes after a quoted header", func(r *pb.ExecutionResult) {
			bin := typ(pb.PrimitiveType_PRIMITIVE_TYPE_BINARY)
			r.Results[0] = &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "a,b", Type: bin}}},
				Rows: []*pb.Row{{Values: []*pb.Scalar{{Type: bin, Value: &pb.Scalar_Binary{Binary: bytes.Repeat([]byte{0xff, 0}, 5000)}}}}}}
		}, "\"a,b\"\n\\x" + strings.Repeat("ff00", 5000) + "\n", false},
		{"Success: binary columns retain independent text in the same record", func(r *pb.ExecutionResult) {
			bin := typ(pb.PrimitiveType_PRIMITIVE_TYPE_BINARY)
			fixed := &pb.DataType{Kind: &pb.DataType_FixedBytes{FixedBytes: 2}}
			r.Results[0] = &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "a", Type: bin}, {Label: "b", Type: fixed}}},
				Rows: []*pb.Row{{Values: []*pb.Scalar{{Type: bin, Value: &pb.Scalar_Binary{Binary: []byte{0xab, 0xcd}}},
					{Type: fixed, Value: &pb.Scalar_Binary{Binary: []byte{0x12, 0x34}}}}}}}
		}, "a,b\n\\xabcd,\\x1234\n", false},
		{"Success: microsecond time of day preserves midnight, precision and NULL", func(r *pb.ExecutionResult) {
			clock := typ(pb.PrimitiveType_PRIMITIVE_TYPE_TIME)
			b := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "time", Type: clock}}}}
			for _, us := range []int64{0, 3723000040, 86399999999} {
				b.Rows = append(b.Rows, &pb.Row{Values: []*pb.Scalar{{Type: clock, Value: &pb.Scalar_Temporal{Temporal: us}}}})
			}
			b.Rows = append(b.Rows, &pb.Row{Values: []*pb.Scalar{{Type: clock, Value: &pb.Scalar_Null{Null: &pb.Null{}}}}})
			r.Results[0] = b
		}, "time\n00:00:00.000000\n01:02:03.000040\n23:59:59.999999\n\\N\n", false},
		{"Error: TIME cannot wrap to next midnight", func(r *pb.ExecutionResult) {
			clock := typ(pb.PrimitiveType_PRIMITIVE_TYPE_TIME)
			r.Results[0].Schema.Columns[1].Type = clock
			r.Results[0].Rows[0].Values[1] = &pb.Scalar{Type: clock, Value: &pb.Scalar_Temporal{Temporal: 86400000000}}
		}, "", true},
		{"Error: missing batch", func(r *pb.ExecutionResult) { r.Results = nil }, "", true},
		{"Error: unrecognized retained result", func(r *pb.ExecutionResult) {
			r.ProtoReflect().SetUnknown([]byte{0x78, 1})
		}, "", true},
		{"Error: missing read completion wrapper", func(r *pb.ExecutionResult) {
			r.State = (*pb.ExecutionResult_ReadComplete)(nil)
		}, "", true},
		{"Error: missing transaction identity", func(r *pb.ExecutionResult) { r.TransactionId = "" }, "", true},
		{"Error: malformed transaction identity", func(r *pb.ExecutionResult) { r.TransactionId = "fixture" }, "", true},
		{"Error: missing attempt identity", func(r *pb.ExecutionResult) { r.AttemptId = 0 }, "", true},
		{"Success: UUID and fixed binary retain the same bits with distinct spellings", func(r *pb.ExecutionResult) {
			id := typ(pb.PrimitiveType_PRIMITIVE_TYPE_UUID)
			fixed := &pb.DataType{Kind: &pb.DataType_FixedBytes{FixedBytes: 16}}
			raw := []byte{0xab, 0x80, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 0xff}
			r.Results[0] = &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "id", Type: id}, {Label: "bits", Type: fixed}}},
				Rows: []*pb.Row{{Values: []*pb.Scalar{{Type: id, Value: &pb.Scalar_Uuid{Uuid: raw}}, {Type: fixed, Value: &pb.Scalar_Binary{Binary: raw}}}},
					{Values: []*pb.Scalar{{Type: id, Value: &pb.Scalar_Uuid{Uuid: make([]byte, 16)}}, {Type: fixed, Value: &pb.Scalar_Null{Null: &pb.Null{}}}}}}}
		}, "id,bits\nab800203-0405-0607-0809-0a0b0c0d0eff,\\xab8002030405060708090a0b0c0d0eff\n00000000-0000-0000-0000-000000000000,\\N\n", false},
		{"Error: pending", func(r *pb.ExecutionResult) { r.State = &pb.ExecutionResult_Pending{Pending: &pb.Pending{}} }, "", true},
		{"Error: expired", func(r *pb.ExecutionResult) { r.ResultExpired = true }, "", true},
		{"Error: malformed late row", func(r *pb.ExecutionResult) { r.Results[0].Rows = append(r.Results[0].Rows, &pb.Row{}) }, "", true},
		{"Error: unsupported field even without rows", func(r *pb.ExecutionResult) {
			r.Results[0].Rows = nil
			r.Results[0].Schema.Columns[1].Type = &pb.DataType{Kind: &pb.DataType_List{List: &pb.ListType{
				Element: &pb.Field{Id: 1, Name: "element", Type: i64},
			}}}
		}, "", true},
	}

	for _, test := range tests {
		reply := exportReply(b.CloneVT())
		if test.edit != nil {
			test.edit(reply.Result)
		}
		out, err := queryCSV(t.Context(), reply)
		if (err != nil) != test.wantErr || string(out) != test.want || test.wantErr && out != nil {
			t.Fatalf("%s: unexpected CSV %q or error %v", test.name, out, err)
		}
	}
}

// TestTimestampCSV distinguishes wall time and UTC even at negative epoch microseconds and refuses a late
// out-of-range timestamp without exposing earlier rows.
func TestTimestampCSV(t *testing.T) {
	t.Parallel()
	wall := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP}}
	utc := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ}}
	row := func(us int64) *pb.Row {
		return &pb.Row{Values: []*pb.Scalar{{Type: wall, Value: &pb.Scalar_Temporal{Temporal: us}},
			{Type: utc, Value: &pb.Scalar_Temporal{Temporal: us}}}}
	}
	for _, test := range []struct {
		name    string
		us      int64
		text    string
		wantErr bool
	}{
		{"Success: last microsecond before epoch", -1, "1969-12-31T23:59:59.999999", false},
		{"Success: earliest civil year", -62135596800000000, "0001-01-01T00:00:00.000000", false},
		{"Success: last civil microsecond", 253402300799999999, "9999-12-31T23:59:59.999999", false},
		{"Error: one microsecond before first civil year", -62135596800000001, "", true},
		{"Error: no wrap at int64 maximum", math.MaxInt64, "", true},
	} {
		b := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "wall", Type: wall}, {Label: "instant", Type: utc}}},
			Rows: []*pb.Row{row(0), row(test.us)}}
		out, err := queryCSV(t.Context(), exportReply(b))
		want := "wall,instant\n1970-01-01T00:00:00.000000,1970-01-01T00:00:00.000000Z\n" + test.text + "," + test.text + "Z\n"
		if (err != nil) != test.wantErr || test.wantErr && out != nil || !test.wantErr && string(out) != want {
			t.Errorf("%s: got %q, error %v", test.name, out, err)
		}
	}
}

// TestDecimalCSV checks the signed magnitude, scale and precision of validated decimal query results.
func TestDecimalCSV(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name, digits, want string
		scale              uint32
		wantErr            bool
	}{
		{"Success: integer wider than int64", "-12345678901234567890123456789012345678", "-12345678901234567890123456789012345678", 0, false},
		{"Success: negative fractional unit", "-1", "-0.001", 3, false},
		{"Success: trailing fractional zeros", "123400", "12.3400", 4, false},
		{"Success: scaled zero", "0", "0.00", 2, false},
		{"Error: unscaled integer exceeds declared precision", "123456789012345678901234567890123456789", "", 0, true},
	} {
		typ := &pb.DataType{Kind: &pb.DataType_Decimal{Decimal: &pb.DecimalType{Precision: 38, Scale: test.scale}}}
		b := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "amount", Type: typ}}},
			Rows: []*pb.Row{{Values: []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Decimal{Decimal: test.digits}}}},
				{Values: []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Null{Null: &pb.Null{}}}}}}}
		out, err := queryCSV(t.Context(), exportReply(b))
		if (err != nil) != test.wantErr || test.wantErr && out != nil || !test.wantErr && string(out) != "amount\n"+test.want+"\n\\N\n" {
			t.Fatal(test.name, string(out), err)
		}
	}
}

// TestFloatCSV distinguishes binary32 from widened binary64 rendering. Nonfinite values on a later
// row return no CSV, including the header or earlier finite values.
func TestFloatCSV(t *testing.T) {
	t.Parallel()
	f32 := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT32}}
	f64 := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64}}
	row := func(x uint32, y uint64) *pb.Row {
		return &pb.Row{Values: []*pb.Scalar{{Type: f32, Value: &pb.Scalar_Float32Bits{Float32Bits: x}},
			{Type: f64, Value: &pb.Scalar_Float64Bits{Float64Bits: y}}}}
	}
	tests := []struct {
		name    string
		last    *pb.Row
		want    string
		wantErr bool
	}{
		{"Success: original widths, signed zero and subnormals", row(0x80000000, 1), "x,y\n0.1,-0\n-0,5e-324\n", false},
		{"Success: smallest binary32 and adjacent binary64", row(1, 0x3ff0000000000001), "x,y\n0.1,-0\n1e-45,1.0000000000000002\n", false},
		{"Error: binary32 NaN payload", row(0x7fc00001, 0), "", true},
		{"Error: binary64 negative infinity", row(0, 0xfff0000000000000), "", true},
	}
	for _, test := range tests {
		b := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "x", Type: f32}, {Label: "y", Type: f64}}},
			Rows: []*pb.Row{row(0x3dcccccd, 0x8000000000000000), test.last}}
		out, err := queryCSV(t.Context(), exportReply(b))
		if (err != nil) != test.wantErr || string(out) != test.want || test.wantErr && out != nil {
			t.Fatalf("%s: got %q, err %v", test.name, out, err)
		}
	}
}
