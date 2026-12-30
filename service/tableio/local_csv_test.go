//go:build iceflow_local_seed

package tableio

import (
	"bytes"
	"encoding/csv"
	"io"
	"math"
	"math/big"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/sizes"
)

// TestLocalSeedRecordEndings checks mixed physical endings across blank records and successive multiline fields.
func TestLocalSeedRecordEndings(t *testing.T) {
	t.Parallel()
	read := seedRecords([]byte("\r\none,two\r\n\"x\ny\",z\r\n\n\"a\nb\r\nc\",\"d\r\ne\"\n\r\n\"f\r\r\ng\",h"), 2)
	for _, want := range [][]string{{"one", "two"}, {"x\ny", "z"}, {"a\nb\r\nc", "d\r\ne"}, {"f\r\r\ng", "h"}} {
		got, err := read()
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("read %q, want %q: %v", got, want, err)
		}
	}
	if _, err := read(); err != io.EOF {
		t.Fatal("expected end of CSV", err)
	}
}

// FuzzSeedRecordEndings requires the local reader to recover the original field bytes, even when quoted fields and
// physical record separators use different line endings. Only separators outside the encoded fields are varied.
func FuzzSeedRecordEndings(f *testing.F) {
	f.Add("before\r\n\"after", "x,\ny", uint8(0))
	f.Add("\r\r\n", "", uint8(1))
	f.Add("end\r", "\n\r\n\n", uint8(2))
	f.Fuzz(func(t *testing.T, a, b string, ending uint8) {
		if len(a) > 4096 || len(b) > 4096 {
			return
		}
		rows := [][]string{{a, b}, {b, a}}
		var doc bytes.Buffer
		doc.WriteString("\r\n")
		for i, row := range rows {
			w := csv.NewWriter(&doc)
			if err := w.Write(row); err != nil {
				t.Fatal(err)
			}
			w.Flush()
			if err := w.Error(); err != nil {
				t.Fatal(err)
			}
			doc.Truncate(doc.Len() - 1)
			if i == 0 {
				doc.WriteString("\n\r\n")
			} else {
				doc.WriteString([...]string{"", "\n", "\r\n"}[ending%3])
			}
		}
		read := seedRecords(doc.Bytes(), 2)
		for _, want := range rows {
			got, err := read()
			if err != nil || !slices.Equal(got, want) {
				t.Fatalf("read %q, want %q: %v", got, want, err)
			}
		}
		if got, err := read(); err != io.EOF || got != nil {
			t.Fatalf("trailing record %q: %v", got, err)
		}
	})
}

// TestSeedRecordWidth checks that blank lines, escaped quotes and embedded separators do not hide surplus columns.
func TestSeedRecordWidth(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name, input string
		want        []string
		wantErr     bool
	}{
		{"Success: escaped quotes and multiline value", "\n\r\n\"a,\"\"b\nc\"\"\",d\n,,", []string{"a,\"b\nc\"", "d"}, false},
		{"Success: exactly two empty fields", "\r\n,\r\n", []string{"", ""}, false},
		{"Error: surplus trailing empty field after escaped quote", "\n\r\n\"a,\"\"b\nc\"\"\",d,", nil, true},
		{"Error: surplus fields after a valid header", ",," + strings.Repeat(",", 240000), nil, true},
	} {
		read := seedRecords([]byte("h,j\n"+test.input), 2)
		if _, err := read(); err != nil {
			t.Fatal(test.name, err)
		}
		got, err := read()
		if (err != nil) != test.wantErr || test.wantErr && err != csv.ErrFieldCount || !slices.Equal(test.want, got) {
			t.Fatal(test.name, "wrong record or width refusal", err)
		}
	}
}

// BenchmarkSeedWideRecord measures rejecting a two-column input with many surplus empty fields.
func BenchmarkSeedWideRecord(b *testing.B) {
	data := []byte("\n\r\n\"quoted,\n\"\"value\"\"\"," + strings.Repeat(",", 240000))
	b.ReportAllocs()
	for b.Loop() {
		if _, err := seedRecords(data, 2)(); err == nil {
			b.Fatal("accepted surplus fields")
		}
	}
}

// BenchmarkSeedRecordHeader measures reading only the header, including when no later byte uses CRLF.
func BenchmarkSeedRecordHeader(b *testing.B) {
	for _, test := range []struct{ name, ending string }{{"LF", "\n"}, {"CRLF", "\r\n"}} {
		b.Run(test.name, func(b *testing.B) {
			data := []byte("name" + test.ending + strings.Repeat("x"+test.ending, 80000))
			b.ReportAllocs()
			for b.Loop() {
				got, err := seedRecords(data, 1)()
				if err != nil || len(got) != 1 || got[0] != "name" {
					b.Fatal(got, err)
				}
			}
		})
	}
}

// BenchmarkSeedMultilineLF reads a quoted field containing only LF in a document with CRLF record separators.
func BenchmarkSeedMultilineLF(b *testing.B) {
	field := strings.Repeat("a\n", 8192)
	data := []byte("text\r\n\"" + field + "\"\r\n")
	b.ReportAllocs()
	for b.Loop() {
		read := seedRecords(data, 1)
		if _, err := read(); err != nil {
			b.Fatal(err)
		}
		if record, err := read(); err != nil || len(record) != 1 || record[0] != field {
			b.Fatal("incorrect multiline field", err)
		}
	}
}

// BenchmarkSeedMixedFields reads an LF-only multiline field alongside another field that actually needs CR restoration.
func BenchmarkSeedMixedFields(b *testing.B) {
	field := strings.Repeat("a\n", 8192)
	data := []byte("\"" + field + "\",\"b\r\nc\"\r\n")
	b.ReportAllocs()
	for b.Loop() {
		record, err := seedRecords(data, 2)()
		if err != nil || len(record) != 2 || record[0] != field || record[1] != "b\r\nc" {
			b.Fatal("incorrect multiline fields", err)
		}
	}
}

// BenchmarkSeedMultilineCRLF reads one column with many embedded CRLFs and a doubled quote.
func BenchmarkSeedMultilineCRLF(b *testing.B) {
	field := strings.Repeat("a\r\n", 8192) + `"`
	data := []byte(`"` + field + "\"\"\r\n")
	b.ReportAllocs()
	for b.Loop() {
		record, err := seedRecords(data, 1)()
		if err != nil || len(record) != 1 || record[0] != field {
			b.Fatal("incorrect multiline field", err)
		}
	}
}

// TestLocalSeedSchemaBounds distinguishes oversized frozen inputs from invalid CSV and checks the inclusive width.
func TestLocalSeedSchemaBounds(t *testing.T) {
	t.Parallel()
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_STRING}}
	tests := []struct {
		name        string
		fields, doc int
		wantErr     bool
	}{
		{"Success: 64 columns", 64, 0, false},
		{"Error: 65 columns", 65, 0, true},
		{"Error: one column exceeds encoded size limit", 1, 4 * sizes.MiB, true},
	}
	for _, test := range tests {
		wire := &pb.Schema{}
		var header []string
		for i := range test.fields {
			name := "f" + strconv.Itoa(i)
			header = append(header, name)
			wire.Fields = append(wire.Fields, &pb.Field{Id: int32(i + 1), Name: name, Type: typ})
		}
		wire.Fields[0].Documentation = strings.Repeat("x", test.doc)
		s, err := model.FreezeSchema(t.Context(), wire)
		if err != nil {
			t.Fatal(test.name, err)
		}
		out, err := LocalSeedIPC(t.Context(), s, []byte(strings.Join(header, ",")+"\n"))
		if test.wantErr {
			if out != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED {
				t.Fatal(test.name, err)
			}
		} else if err != nil || len(out) == 0 {
			t.Fatal(test.name, err)
		}
	}
}

// TestLocalSeedDecimal checks exact coefficients and scale in the emitted IPC. Invalid input after a valid record
// must not expose partial output.
func TestLocalSeedDecimal(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, text, coefficient string
		precision, scale        uint32
		wantErr                 bool
	}{
		{"Success: 38 digits", "-9999999999999999999999999999999999.9999", "-99999999999999999999999999999999999999", 38, 4, false},
		{"Success: scale equals precision", "-0.001", "-1", 3, 3, false},
		{"Success: trailing zeros retained", "1.200", "1200", 5, 3, false},
		{"Success: zero without a decimal point", "0", "0", 1, 0, false},
		{"Error: precision exceeded", "1.000", "", 3, 3, true},
		{"Error: rounding required", "0.001", "", 2, 2, true},
		{"Error: fractional padding required", "0.1", "", 2, 2, true},
		{"Error: negative zero", "-0.00", "", 2, 2, true},
		{"Error: leading zeros", "00.01", "", 2, 2, true},
		{"Error: exponent", "1e2", "", 3, 0, true},
		{"Error: plus sign", "+12", "", 2, 0, true},
		{"Error: missing integer", ".01", "", 2, 2, true},
		{"Error: decimal point at scale zero", "1.", "", 2, 0, true},
	}
	for _, test := range tests {
		typ := &pb.DataType{Kind: &pb.DataType_Decimal{Decimal: &pb.DecimalType{Precision: test.precision, Scale: test.scale}}}
		s, err := model.FreezeSchema(t.Context(), &pb.Schema{Fields: []*pb.Field{{Id: 1, Name: "amount", Type: typ}}})
		if err != nil {
			t.Fatal(err)
		}
		out, err := LocalSeedIPC(t.Context(), s, []byte("amount\n\\N\n"+test.text+"\n"))
		if test.wantErr {
			if out != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
				t.Fatal(test.name, err)
			}
			continue
		}
		if err != nil {
			t.Fatal(test.name, err)
		}
		r, err := ipc.NewReader(bytes.NewReader(out))
		if err != nil {
			t.Fatal(err)
		}
		defer r.Release()
		if !r.Next() {
			t.Fatal(test.name, r.Err())
		}
		col, ok := r.RecordBatch().Column(0).(*array.Decimal128)
		if !ok || col.Len() != 2 || !col.IsNull(0) || col.IsNull(1) || col.Value(1).BigInt().String() != test.coefficient ||
			col.DataType().(*arrow.Decimal128Type).Scale != int32(test.scale) {
			t.Fatal(test.name, "incorrect decimal IPC")
		}
	}
}

// BenchmarkSeedFloatZero measures conversion of one signed zero with a long significand and an uppercase exponent.
func BenchmarkSeedFloatZero(b *testing.B) {
	f := &pb.Field{Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64}}}
	text := "-0." + strings.Repeat("0", 4096) + "E99"
	b.ReportAllocs()
	for b.Loop() {
		cell, ok := csvCell(f, text)
		if !ok || cell.GetFloat64Bits() != 1<<63 {
			b.Fatal("lost negative zero")
		}
	}
}

// BenchmarkSeedFloatFraction measures parsing a long already-normalized fraction with a significant final digit.
func BenchmarkSeedFloatFraction(b *testing.B) {
	f := &pb.Field{Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64}}}
	text := "-1.00000000000000011102230246251565404236316680908203125" + strings.Repeat("0", 65536) + "1"
	want := math.Float64bits(math.Nextafter(-1, -2))
	b.ReportAllocs()
	for b.Loop() {
		cell, ok := csvCell(f, text)
		if !ok || cell.GetFloat64Bits() != want {
			b.Fatal("lost the significant digit beyond the rounding midpoint")
		}
	}
}

// BenchmarkSeedOddHex measures refusal of a variable-width binary cell that ends with an incomplete byte.
func BenchmarkSeedOddHex(b *testing.B) {
	f := &pb.Field{Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BINARY}}}
	text := `\x` + strings.Repeat("a", 65537)
	b.ReportAllocs()
	for b.Loop() {
		if _, ok := csvCell(f, text); ok {
			b.Fatal("accepted truncated byte")
		}
	}
}

// BenchmarkSeedIntegerOverflow measures refusing a CSV integer too wide for either signed type.
func BenchmarkSeedIntegerOverflow(b *testing.B) {
	f := &pb.Field{Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}}
	text := "-" + strings.Repeat("9", 65536)
	b.ReportAllocs()
	for b.Loop() {
		if _, ok := csvCell(f, text); ok {
			b.Fatal("accepted oversized integer")
		}
	}
}

// TestSeedPaddedInteger checks exact signed 64-bit values after stripping a long zero prefix.
func TestSeedPaddedInteger(t *testing.T) {
	t.Parallel()
	f := &pb.Field{Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}}
	pad := strings.Repeat("0", 128)
	for _, test := range []struct {
		name, text string
		want       int64
		wantErr    bool
	}{
		{"Success: padded minimum", "-" + pad + "9223372036854775808", math.MinInt64, false},
		{"Success: padded maximum", "+" + pad + "9223372036854775807", math.MaxInt64, false},
		{"Success: only signed zeros", "-" + pad, 0, false},
		{"Error: positive magnitude one past maximum", pad + "9223372036854775808", 0, true},
	} {
		v, ok := csvCell(f, test.text)
		if ok == test.wantErr || (v == nil) != test.wantErr || v.GetInteger() != test.want {
			t.Errorf("%s: got %v, %t", test.name, v, ok)
		}
	}
}

// BenchmarkSeedPaddedOverflow measures a just-out-of-range magnitude after a long zero prefix.
func BenchmarkSeedPaddedOverflow(b *testing.B) {
	f := &pb.Field{Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}}
	text := "-" + strings.Repeat("0", 65536) + "9223372036854775809"
	b.ReportAllocs()
	for b.Loop() {
		if _, ok := csvCell(f, text); ok {
			b.Fatal("accepted padded overflow")
		}
	}
}

// TestSeedFloatExponent checks finite values whose exponent compensates for a long run of significand zeros.
func TestSeedFloatExponent(t *testing.T) {
	t.Parallel()
	f := &pb.Field{Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64}}}
	zeros := strings.Repeat("0", 100001)
	for _, test := range []struct {
		name, text string
		want       float64
	}{
		{"Success: small significand compensated by positive exponent", "0." + zeros + "125E100002", 1.25},
		{"Success: large significand compensated by negative exponent", "-125" + zeros + "e-100003", -1.25},
		{"Success: significant tail beyond rounding midpoint", "1.00000000000000011102230246251565404236316680908203125" + zeros + "1", math.Nextafter(1, 2)},
		{"Success: signed normalized fraction with padded zero exponent", "-1.25" + zeros + "e-000", -1.25},
		{"Success: signed zero with oversized valid exponent", "-.0000e" + strings.Repeat("9", 1024), math.Copysign(0, -1)},
		{"Success: long fraction rounds to smallest subnormal", "0." + zeros + "5e99678", math.SmallestNonzeroFloat64},
	} {
		v, ok := csvCell(f, test.text)
		if !ok || v.GetFloat64Bits() != math.Float64bits(test.want) {
			t.Errorf("%s: got %g, accepted %t", test.name, math.Float64frombits(v.GetFloat64Bits()), ok)
		}
	}
	for _, text := range []string{"0e" + zeros + "x", zeros + ".0.1", "1e-" + strings.Repeat("9", 512), "1e" + strings.Repeat("9", 512)} {
		if _, ok := csvCell(f, text); ok {
			t.Error("accepted malformed or unrepresentable long float")
		}
	}
}

// TestSeedFloatMidpoint checks the exact tie above the smallest normal binary64 and values on either side of it.
// All three spellings compensate a long integer coefficient with a negative exponent.
func TestSeedFloatMidpoint(t *testing.T) {
	t.Parallel()
	// (2^53+1)*2^-1075 is halfway between the smallest normal binary64 (even) and its successor.
	mid := new(big.Int).Exp(big.NewInt(5), big.NewInt(1075), nil)
	mid.Mul(mid, big.NewInt(1<<53+1))
	mid.Mul(mid, new(big.Int).Exp(big.NewInt(10), big.NewInt(1000), nil))
	for _, test := range []struct {
		name  string
		delta int64
		bits  uint64
	}{
		{"Success: below midpoint", -1, 1 << 52},
		{"Success: exact tie selects even", 0, 1 << 52},
		{"Success: distant final digit breaks tie", 1, 1<<52 + 1},
	} {
		text := new(big.Int).Add(mid, big.NewInt(test.delta)).String() + "e-2075"
		got, ok := seedScientific(text)
		if !ok || len(got) > 780 {
			t.Fatalf("%s: normalization produced %d bytes, accepted %t", test.name, len(got), ok)
		}
		v, err := strconv.ParseFloat(got, 64)
		if err != nil || math.Float64bits(v) != test.bits {
			t.Errorf("%s: got bits %x, want %x: %v", test.name, math.Float64bits(v), test.bits, err)
		}
	}
}

// TestLocalSeedFloats decodes the emitted IPC, distinguishing signed zeros, subnormals and NULL at both widths.
// Invalid values after a valid record must not return partial IPC.
func TestLocalSeedFloats(t *testing.T) {
	t.Parallel()
	f := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT32}}
	d := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64}}
	s, err := model.FreezeSchema(t.Context(), &pb.Schema{Fields: []*pb.Field{{Id: 1, Name: "f", Type: f}, {Id: 2, Name: "d", Type: d}}})
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name, row string
		wantErr   bool
	}{
		{"Success: minimum subnormals", "1e-45,5E-324", false},
		{"Success: compensated minimum subnormals", "1" + strings.Repeat("0", 100001) + "e-100046,0." + strings.Repeat("0", 100001) + "5e99678", false},
		{"Error: overflow only at single precision", "1e39,0", true},
		{"Error: nonzero double rounds to zero", "0,-1e-400", true},
		{"Error: hexadecimal notation", "0x1p0,0", true},
		{"Error: separator in significand", "0,1_000", true},
		{"Error: NaN", "NaN,0", true},
		{"Error: infinity", "0,-Inf", true},
	} {
		out, err := LocalSeedIPC(t.Context(), s, []byte("f,d\n-0.0,-0E9\n\\N,\\N\n"+test.row+"\n"))
		if (err != nil) != test.wantErr || (out == nil) != test.wantErr {
			t.Fatalf("%s: unexpected IPC or refusal: %v", test.name, err)
		}
		if test.wantErr {
			continue
		}
		r, err := ipc.NewReader(bytes.NewReader(out))
		if err != nil {
			t.Fatal(err)
		}
		defer r.Release()
		if !r.Next() || r.RecordBatch().NumRows() != 3 {
			t.Fatalf("%s: missing seed rows: %v", test.name, r.Err())
		}
		single := r.RecordBatch().Column(0).(*array.Float32)
		double := r.RecordBatch().Column(1).(*array.Float64)
		if math.Float32bits(single.Value(0)) != 1<<31 || math.Float64bits(double.Value(0)) != 1<<63 ||
			!single.IsNull(1) || !double.IsNull(1) || math.Float32bits(single.Value(2)) != 1 || math.Float64bits(double.Value(2)) != 1 {
			t.Fatal(test.name, "floating point bits or nulls changed")
		}
	}
}

// TestLocalSeedLineEndings checks header binding and multiline fields retained across successive CSV reads.
func TestLocalSeedLineEndings(t *testing.T) {
	t.Parallel()
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_STRING}}
	s, err := model.FreezeSchema(t.Context(), &pb.Schema{Fields: []*pb.Field{
		{Id: 1, Name: "first\r\nlabel", Type: typ}, {Id: 2, Name: "second", Type: typ},
	}})
	if err != nil {
		t.Fatal(err)
	}
	data := []byte("\r\n\"first\r\nlabel\",second\r\n\n\"one\n\"\"two\"\"\r\nthree\",\"left\r\r\nright\n\"\r\nend,\"after\r\nthat\"")
	out, err := LocalSeedIPC(t.Context(), s, data)
	if err != nil {
		t.Fatal(err)
	}
	r, err := ipc.NewReader(bytes.NewReader(out))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Release()
	if !r.Next() || r.RecordBatch().NumRows() != 2 {
		t.Fatalf("expected two rows: %v", r.Err())
	}
	for row, fields := range [][]string{{"one\n\"two\"\r\nthree", "left\r\r\nright\n"}, {"end", "after\r\nthat"}} {
		for i, want := range fields {
			if got := r.RecordBatch().Column(i).(*array.String).Value(row); got != want {
				t.Errorf("row %d column %d: got %q, want %q", row, i, got, want)
			}
		}
	}
}

// TestLocalSeedBoolean requires the exact CSV spellings. Uppercase words, numeric aliases and an empty string
// cannot silently become false, even after a valid first record.
func TestLocalSeedBoolean(t *testing.T) {
	t.Parallel()
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN}}
	s, err := model.FreezeSchema(t.Context(), &pb.Schema{Fields: []*pb.Field{{Id: 1, Name: "flag", Type: typ}}})
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name, value string
		wantErr     bool
	}{
		{"Success: false", "false", false}, {"Success: null", `\N`, false},
		{"Error: uppercase", "TRUE", true}, {"Error: numeric alias", "0", true}, {"Error: empty string", `""`, true},
	}
	for _, test := range tests {
		out, err := LocalSeedIPC(t.Context(), s, []byte("flag\ntrue\n"+test.value+"\n"))
		if (err != nil) != test.wantErr || (out == nil) != test.wantErr {
			t.Fatalf("%s: wrong refusal or partial output", test.name)
		}
	}
}

// TestLocalSeedDate checks signed epoch days and rejects unrepresentable or noncanonical calendar dates.
func TestLocalSeedDate(t *testing.T) {
	t.Parallel()
	f := &pb.Field{Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_DATE}}}
	for _, test := range []struct {
		name, text string
		days       int64
		wantErr    bool
	}{
		{"Success: day before epoch", "1969-12-31", -1, false},
		{"Success: leap day", "2000-02-29", 11016, false},
		{"Error: non-leap century", "1900-02-29", 0, true},
		{"Error: year zero", "0000-01-01", 0, true},
		{"Error: single digit month", "2024-2-29", 0, true},
	} {
		v, ok := csvCell(f, test.text)
		if ok == test.wantErr || ok && v.GetTemporal() != test.days {
			t.Fatal(test.name, v, ok)
		}
	}
}

// TestLocalSeedTime requires exact microsecond clock and timestamp cells without rounding or zone normalization.
func TestLocalSeedTime(t *testing.T) {
	t.Parallel()
	const clock = pb.PrimitiveType_PRIMITIVE_TYPE_TIME
	const wall = pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP
	const instant = pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ
	tests := []struct {
		name, text string
		kind       pb.PrimitiveType
		micros     int64
		wantErr    bool
	}{
		{"Success: exact fraction", "01:02:03.000004", clock, 3723000004, false},
		{"Success: wall before epoch", "1969-12-31T23:59:59.999999", wall, -1, false},
		{"Success: instant before epoch", "1969-12-31T23:59:59.999999Z", instant, -1, false},
		{"Error: short hour", "1:02:03.000004", clock, 0, true},
		{"Error: comma separator", "01:02:03,000004", clock, 0, true},
		{"Error: finer precision", "01:02:03.0000040", clock, 0, true},
		{"Error: next midnight", "24:00:00.000000", clock, 0, true},
		{"Error: offset", "01:02:03.000004Z", clock, 0, true},
		{"Error: wall with zone", "1969-12-31T23:59:59.999999Z", wall, 0, true},
		{"Error: instant without zone", "1969-12-31T23:59:59.999999", instant, 0, true},
		{"Error: short fraction", "1969-12-31T23:59:59.99999Z", instant, 0, true},
		{"Error: year zero", "0000-12-31T23:59:59.999999", wall, 0, true},
	}
	for _, test := range tests {
		f := &pb.Field{Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: test.kind}}}
		v, ok := csvCell(f, test.text)
		if ok == test.wantErr || test.wantErr && v != nil || ok && v.GetTemporal() != test.micros {
			t.Fatal(test.name, v, ok)
		}
	}
}

// TestLocalSeedUUID distinguishes the all-zero UUID from NULL and refuses noncanonical input.
func TestLocalSeedUUID(t *testing.T) {
	t.Parallel()
	f := &pb.Field{Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_UUID}}}
	for _, test := range []struct {
		name, text string
		wantErr    bool
	}{
		{"Success: zero UUID", "00000000-0000-0000-0000-000000000000", false},
		{"Error: uppercase UUID", "AB800203-0405-0607-0809-0A0B0C0D0EFF", true},
		{"Error: unhyphenated UUID", "ab8002030405060708090a0b0c0d0eff", true},
		{"Error: invalid digit", "00000000-0000-0000-0000-00000000000g", true},
	} {
		v, ok := csvCell(f, test.text)
		if ok == test.wantErr || test.wantErr && v != nil || ok && !bytes.Equal(v.GetUuid(), make([]byte, 16)) {
			t.Fatal(test.name, v, ok)
		}
	}
}

// TestLocalSeedBinary requires an explicit hex spelling even for empty bytes and refuses partial decoded cells.
func TestLocalSeedBinary(t *testing.T) {
	t.Parallel()
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BINARY}}
	s, err := model.FreezeSchema(t.Context(), &pb.Schema{Fields: []*pb.Field{{Id: 1, Name: "payload", Type: typ}}})
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name, value string
		wantErr     bool
	}{
		{"Success: explicit empty bytes", `\x`, false},
		{"Success: mixed-case hex and embedded zero", `\xaB00Ff`, false},
		{"Error: untyped empty CSV cell", `""`, true},
		{"Error: missing prefix", "abcd", true},
		{"Error: truncated byte", `\xab0`, true},
		{"Error: invalid hex after a valid prefix", `\xabprivate-cell`, true},
	} {
		out, err := LocalSeedIPC(t.Context(), s, []byte("payload\n\\x01\n"+test.value+"\n"))
		if (err != nil) != test.wantErr || (out == nil) != test.wantErr || err != nil && strings.Contains(err.Error(), "private-cell") {
			t.Fatal(test.name, "unexpected refusal, partial IPC or echoed cell")
		}
	}
}

// TestLocalSeedFixed checks exact-width hex and NULLs, including the shared slot limit across multiple fixed columns.
func TestLocalSeedFixed(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name  string
		width uint32
		cells string
		want  pb.ErrorKind
	}{
		{"Success: binary bytes, all-zero value and NULL", 3, "\\xFF0080\n\\x000000\n\\N\n", 0},
		{"Error: short trailing value", 3, "\\xabcdef\n\\xabcd\n", pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: longer value", 3, "\\xabcdef00\n", pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: empty binary is not fixed", 3, "\\x\n", pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: UUID text is not a fixed binary spelling", 16, "00000000-0000-0000-0000-000000000000\n", pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: excessive width even with NULL", 4097, "\\N\n", pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{"Error: NULL slots exceed total budget", 4096, strings.Repeat("\\N\n", 1025), pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
	} {
		typ := &pb.DataType{Kind: &pb.DataType_FixedBytes{FixedBytes: test.width}}
		s, err := model.FreezeSchema(t.Context(), &pb.Schema{Fields: []*pb.Field{{Id: 1, Name: "payload", Type: typ}}})
		if err != nil {
			t.Fatal(err)
		}
		out, err := LocalSeedIPC(t.Context(), s, []byte("payload\n"+test.cells))
		if test.want != 0 {
			if out != nil || errors.Details(err).GetKind() != test.want {
				t.Fatal(test.name, err)
			}
			continue
		}
		if err != nil {
			t.Fatal(test.name, err)
		}
		r, err := ipc.NewReader(bytes.NewReader(out))
		if err != nil {
			t.Fatal(err)
		}
		defer r.Release()
		if !r.Next() {
			t.Fatal(test.name, r.Err())
		}
		col, ok := r.RecordBatch().Column(0).(*array.FixedSizeBinary)
		if !ok || col.Len() != 3 || !bytes.Equal(col.Value(0), []byte{255, 0, 128}) ||
			col.IsNull(1) || !bytes.Equal(col.Value(1), []byte{0, 0, 0}) || !col.IsNull(2) {
			t.Fatal(test.name, "incorrect fixed IPC")
		}
	}
	typ := &pb.DataType{Kind: &pb.DataType_FixedBytes{FixedBytes: 4 * sizes.KiB}}
	s, err := model.FreezeSchema(t.Context(), &pb.Schema{Fields: []*pb.Field{
		{Id: 1, Name: "a", Type: typ}, {Id: 2, Name: "b", Type: typ},
	}})
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name string
		rows int
		tail string
		want pb.ErrorKind
	}{
		{"Success: 512 pairs of NULL slots exactly fill the budget", 512, "", 0},
		{"Error: malformed cell in last affordable pair", 511, "\\N,invalid\n", pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: first unaffordable pair is refused before cell conversion", 512, "\\N,invalid\n", pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
	} {
		data := "a,b\n" + strings.Repeat("\\N,\\N\n", test.rows) + test.tail
		out, err := LocalSeedIPC(t.Context(), s, []byte(data))
		if test.want == 0 {
			if err != nil || len(out) == 0 {
				t.Fatal(test.name, err)
			}
		} else if err == nil || out != nil || errors.Details(err).GetKind() != test.want {
			t.Fatal(test.name, err)
		}
	}
}

// TestLocalSeedIPC checks the bounded importer's refusal cases before any table files are written.
// Malformed operator values are not included in diagnostics and a failed conversion never hands off partial IPC.
func TestLocalSeedIPC(t *testing.T) {
	t.Parallel()
	i32 := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT32}}
	text := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_STRING}}
	s, err := model.FreezeSchema(t.Context(), &pb.Schema{Fields: []*pb.Field{{Id: 1, Name: "id", Type: i32, Required: true}, {Id: 2, Name: "tag", Type: text}}})
	if err != nil {
		t.Fatal(err)
	}
	const header = "id,tag\n"
	tests := []struct {
		name, data string
		wantErr    bool
	}{
		{"Success: headers only", header, false},
		{"Success: final quoted carriage return without a record terminator", header + "0,\"tag\r\"", false},
		{"Error: lone terminal CR must not turn a field into NULL", header + "0,earlier\n1,\\N\r", true},
		{"Error: lone terminal CR is not a header terminator", "id,tag\r", true},
		{"Success: quoted newline and exact int32 edges", header + "-2147483648,\"a,b\nc\"\n2147483647,\\N\n", false},
		{"Success: long zero prefixes preserve signed int32 edges", header + "+" + strings.Repeat("0", 128) + "2147483647,a\n-" + strings.Repeat("0", 128) + "2147483648,b\n", false},
		{"Error: overflow after a long zero prefix", header + "0,earlier\n+" + strings.Repeat("0", 128) + "2147483648,x\n", true},
		{"Error: sign after a long zero prefix", header + strings.Repeat("0", 128) + "-2,x\n", true},
		{"Success: exactly the cell ceiling", header + strings.Repeat("0,a\n", 2048), false},
		{"Error: one row over the cell ceiling", header + strings.Repeat("0,a\n", 2049), true},
		{"Error: overflow in final row", header + "0,earlier\n2147483648,later\n", true},
		{"Error: malformed quote", header + "1,\"unfinished\n", true},
		{"Error: reordered header", "tag,id\ntext,0\n", true},
		{"Error: required number is NULL", header + "\\N,missing\n", true},
		{"Error: text starts with an unescaped backslash", header + "0,\\private-cell\n", true},
		{"Error: unexpected third column", header + "0,x,private-cell\n", true},
		{"Error: non-UTF-8 string", header + "1,\xff\n", true},
		{"Error: invalid integer", header + "private-cell,tag\n", true},
	}
	for _, test := range tests {
		out, err := LocalSeedIPC(t.Context(), s, []byte(test.data))
		if (err != nil) != test.wantErr || (len(out) == 0) != test.wantErr || err != nil && bytes.Contains([]byte(err.Error()), []byte("private-cell")) {
			t.Fatalf("%s: unexpected IPC output, error, or diagnostic", test.name)
		}
	}
}
