//go:build iceflow_iceberg_interop

package tableio

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"maps"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/parquet/file"
	ice "github.com/apache/iceberg-go"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// TestStagedParquetInterop gives an independent PyArrow/PyIceberg process the sealed bytes, not an expected
// answer or staging path. It also decodes a new two-row-group file written independently after schema evolution.
func TestStagedParquetInterop(t *testing.T) {
	t.Parallel()
	fixture := stageFixture(t)
	f, err := stageParquet(t.Context(), fixture)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := f.file.Close(t.Context()); err != nil {
			t.Error(err)
		}
	}()
	python := os.Getenv("ICEFLOW_ICEBERG_PYTHON")
	if python == "" {
		python = "python3"
	}
	dir := t.TempDir()
	stageBinaryFixture(t, dir)
	stageDecimalFixture(t, dir)
	floatSchema, floatBatch := stageFloatFixture(t, dir)
	cmd := exec.CommandContext(t.Context(), python, "../testing/iceberg/staged_fixture.py", dir)
	cmd.Stdin = bytes.NewReader(stagedBytes(t, f))
	var diagnostics bytes.Buffer
	cmd.Stderr = &diagnostics
	report, err := cmd.Output()
	if err != nil {
		t.Fatalf("independent staged-file check: %v: %s", err, &diagnostics)
	}
	checkFlatSelections(t, dir, report)
	checkPhysicalTypes(t, dir)
	checkDictionaryBytes(t, dir)
	checkRewriteBounds(t, dir)
	checkFixedReads(t, dir)
	checkDecimalReads(t, dir)
	checkRLEFlags(t, dir)
	for _, test := range []struct {
		name     string
		min, max int64
	}{
		{"packed-int32.parquet", math.MinInt32, math.MaxInt32},
		{"split-int32.parquet", math.MinInt32, math.MaxInt32},
		{"packed-int64.parquet", math.MinInt64, math.MaxInt64},
		{"split-int64.parquet", math.MinInt64, math.MaxInt64},
	} {
		checkIntExtrema(t, dir, test.name, test.min, test.max)
	}
	floats, err := os.ReadFile(filepath.Join(dir, "python-floats.parquet"))
	if err != nil {
		t.Fatal(err)
	}
	checkBloomExtents(t, floats)
	decoded, err := readParquet(t.Context(), floats, floatSchema)
	if err != nil || !decoded.Wire().EqualVT(floatBatch.Wire()) {
		t.Fatalf("independent floating-point rows differ in type, bits or NULL: %v", err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "independent.parquet"))
	if err != nil {
		t.Fatal(err)
	}
	s := fixture.schema.Wire()
	s.Fields[2].Name = "kept"
	s.Fields[3].Type = s.Fields[4].Type
	s.Fields = append(s.Fields, &pb.Field{Id: 6, Name: "x_1", Type: s.Fields[2].Type})
	target, err := model.FreezeSchema(t.Context(), s)
	if err != nil {
		t.Fatal(err)
	}
	got, err := readParquet(t.Context(), data, target)
	if err != nil {
		t.Fatalf("read independent file: %v", err)
	}
	rows := got.Wire().Rows
	if len(rows) != 2 {
		t.Fatalf("expected two independent rows, got %d", len(rows))
	}
	a, b := rows[0].Values, rows[1].Values
	if a[0].GetText() != "upper" || a[1].GetText() != "first" || a[2].GetText() != "old" || a[3].GetInteger() != 1<<40 ||
		a[4].GetInteger() != -1 || a[5].GetText() != "replacement" || b[0].GetNull() == nil || b[1].GetText() != "second" ||
		b[2].GetNull() == nil || b[3].GetNull() == nil || b[4].GetInteger() != 0 || b[5].GetNull() != nil || b[5].GetText() != "" {
		t.Fatal("decoded independent rows differ after evolution")
	}
}

// checkIntExtrema reads PyArrow's alternating extrema and NULLs as INT64 by field ID, widening only physical INT32.
// In delta-packed fixtures the first group crosses a 128-value block boundary.
func checkIntExtrema(t *testing.T, dir, name string, minimum, maximum int64) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, name))
	if err != nil {
		t.Fatal(err)
	}
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	s, err := model.FreezeSchema(t.Context(), &pb.Schema{Fields: []*pb.Field{{Id: 7, Name: "promoted", Type: typ}}})
	if err != nil {
		t.Fatal(err)
	}
	got, err := readParquet(t.Context(), data, s)
	if err != nil || got.NumRows() != 273 {
		t.Fatalf("%s: read integer rows: %d, %v", name, got.NumRows(), err)
	}
	for i, row := range got.Wire().Rows {
		want := &pb.Scalar{Type: typ, Value: &pb.Scalar_Integer{Integer: minimum}}
		if i%17 == 0 {
			want.Value = &pb.Scalar_Null{Null: &pb.Null{}}
		} else if i%2 == 1 {
			want.Value = &pb.Scalar_Integer{Integer: maximum}
		}
		if !row.Values[0].EqualVT(want) {
			t.Fatalf("%s: integer row %d: got %v, want %v", name, i, row.Values[0], want)
		}
	}
}

// checkRLEFlags reads optional RLE Boolean data by field ID across independently written V2 row groups.
// The all-NULL middle group must neither synthesize false values nor consume a value from the following group.
func checkRLEFlags(t *testing.T, dir string) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, "rle-flags.parquet"))
	if err != nil {
		t.Fatal(err)
	}
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN}}
	s, err := model.FreezeSchema(t.Context(), &pb.Schema{Fields: []*pb.Field{{Id: 7, Name: "flag", Type: typ}}})
	if err != nil {
		t.Fatal(err)
	}
	got, err := readParquet(t.Context(), data, s)
	if err != nil || got.NumRows() != 6 {
		t.Fatalf("read RLE Boolean rows: %d, %v", got.NumRows(), err)
	}
	rows := got.Wire().Rows
	if !rows[0].Values[0].GetBoolean() || rows[1].Values[0].GetNull() == nil || rows[2].Values[0].GetNull() == nil ||
		rows[3].Values[0].GetNull() == nil || !rows[4].Values[0].EqualVT(&pb.Scalar{Type: typ, Value: &pb.Scalar_Boolean{Boolean: false}}) ||
		!rows[5].Values[0].GetBoolean() {
		t.Fatal("RLE Boolean values or nullness changed", rows)
	}
}

// checkDictionaryBytes verifies dictionary indices change meaning across groups when projected by field ID.
// When omitted, repeated payloads still count separately, and one group's byte surplus cannot offset another's deficit.
func checkDictionaryBytes(t *testing.T, dir string) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, "dictionary-bytes.parquet"))
	if err != nil {
		t.Fatal(err)
	}
	bin := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BINARY}}
	selected, err := model.FreezeSchema(t.Context(), &pb.Schema{Fields: []*pb.Field{{Id: 7, Name: "payload", Type: bin}}})
	if err != nil {
		t.Fatal(err)
	}
	batch, err := readParquet(t.Context(), data, selected)
	if err != nil || batch.NumRows() != 39 {
		t.Fatalf("dictionary projection: got %d rows, %v", batch.NumRows(), err)
	}
	first := [][]byte{{0xff, 0}, nil, {}}
	last := [][]byte{nil, {}, []byte("tail")}
	for i, row := range batch.Wire().Rows {
		value := first[i%3]
		if i >= 36 {
			value = last[i-36]
		}
		want := &pb.Scalar{Type: bin, Value: &pb.Scalar_Binary{Binary: value}}
		if value == nil {
			want.Value = &pb.Scalar_Null{Null: &pb.Null{}}
		}
		if !row.Values[0].EqualVT(want) {
			t.Fatalf("dictionary row %d: got %v, want %v", i, row.Values[0], want)
		}
	}
	txt := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_STRING}}
	s, err := model.FreezeSchema(t.Context(), &pb.Schema{Fields: []*pb.Field{{Id: 9, Name: "label", Type: txt}}})
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name    string
		sizes   [2]int64
		wantErr bool
	}{
		{"Success: exact bytes in each group", [2]int64{24, 4}, false},
		{"Error: dictionary payload bytes only", [2]int64{2, 4}, true},
		{"Error: first two batches only", [2]int64{22, 4}, true},
		{"Error: wrong total checked at group end", [2]int64{25, 4}, true},
		{"Error: correct file total with one byte shifted to first group", [2]int64{25, 3}, true},
		{"Error: second group undercounts after a valid first group", [2]int64{24, 3}, true},
	} {
		r, err := file.NewParquetReader(bytes.NewReader(data))
		if err != nil {
			t.Fatal(err)
		}
		meta := r.MetaData()
		for i, want := range [2]int64{24, 4} {
			stat := meta.RowGroups[i].Columns[0].MetaData.SizeStatistics
			if stat == nil || stat.UnencodedByteArrayDataBytes == nil || *stat.UnencodedByteArrayDataBytes != want {
				t.Fatalf("group %d: independent writer did not declare %d physical bytes", i, want)
			}
			stat.UnencodedByteArrayDataBytes = &test.sizes[i]
		}
		got, err := readParquet(t.Context(), replaceFooter(t, data, r), s)
		if (err != nil) != test.wantErr || test.wantErr && (got.Wire() != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA) ||
			!test.wantErr && got.NumRows() != 39 {
			t.Fatalf("%s: rows %d, err %v", test.name, got.NumRows(), err)
		}
	}
}

// checkRewriteBounds checks scalar bounds, including exact decimal coefficients, on projected and renamed PyArrow fields.
func checkRewriteBounds(t *testing.T, dir string) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, "days.parquet"))
	if err != nil {
		t.Fatal(err)
	}
	payloads, err := os.ReadFile(filepath.Join(dir, "binary.parquet"))
	if err != nil {
		t.Fatal(err)
	}
	day := func(n int32) []byte { return binary.LittleEndian.AppendUint32(nil, uint32(n)) }
	micros := func(n int64) []byte { return binary.LittleEndian.AppendUint64(nil, uint64(n)) }
	end := (24 * time.Hour).Microseconds()
	highID := []byte{0xab, 0x80, 2, 3, 4, 5, 6, 7, 0x80, 9, 10, 11, 12, 13, 14, 0xff}
	for _, test := range []struct {
		name         string
		id           int32
		kind         pb.PrimitiveType
		lower, upper []byte
		wantErr      bool
	}{
		{"Success: date bounds include both endpoints", 1, pb.PrimitiveType_PRIMITIVE_TYPE_DATE, day(-1), day(11016), false},
		{"Error: date lower bound loses pre-epoch day", 1, pb.PrimitiveType_PRIMITIVE_TYPE_DATE, day(0), nil, true},
		{"Success: last microsecond before midnight", 3, pb.PrimitiveType_PRIMITIVE_TYPE_TIME, nil, micros(end - 1), false},
		{"Error: upper bound loses last microsecond", 3, pb.PrimitiveType_PRIMITIVE_TYPE_TIME, nil, micros(end - 2), true},
		{"Error: time upper bound outside day", 3, pb.PrimitiveType_PRIMITIVE_TYPE_TIME, nil, micros(end), true},
		{"Error: date-sized wall timestamp", 5, pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP, day(-1), nil, true},
		{"Success: wall timestamp includes pre-epoch microsecond", 5, pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP, micros(-1), nil, false},
		{"Error: instant lower bound loses pre-epoch microsecond", 6, pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ, micros(0), nil, true},
		{"Success: zero and high-bit UUIDs equal the inclusive endpoints", 4, pb.PrimitiveType_PRIMITIVE_TYPE_UUID, make([]byte, 16), highID, false},
		{"Error: zero UUID upper bound excludes high-bit UUID", 4, pb.PrimitiveType_PRIMITIVE_TYPE_UUID, nil, make([]byte, 16), true},
		{"Error: UUID lower endpoint is not a binary prefix", 4, pb.PrimitiveType_PRIMITIVE_TYPE_UUID, []byte{}, nil, true},
		{"Error: byte after UUID upper endpoint", 4, pb.PrimitiveType_PRIMITIVE_TYPE_UUID, nil, append(bytes.Clone(highID), 0), true},
		{"Success: binary range includes empty and non-UTF-8 values", 7, pb.PrimitiveType_PRIMITIVE_TYPE_BINARY, []byte{}, []byte{255, 0, 128}, false},
		{"Error: empty binary upper bound excludes nonempty value", 7, pb.PrimitiveType_PRIMITIVE_TYPE_BINARY, nil, []byte{}, true},
		{"Error: shorter prefix excludes its binary extension", 7, pb.PrimitiveType_PRIMITIVE_TYPE_BINARY, nil, []byte{255, 0}, true},
		{"Success: text interval includes both endpoints", 9, pb.PrimitiveType_PRIMITIVE_TYPE_STRING, []byte("a"), []byte("c"), false},
		{"Error: final group outside text upper bound", 9, pb.PrimitiveType_PRIMITIVE_TYPE_STRING, nil, []byte("b"), true},
		{"Error: invalid UTF-8 upper bound sorts above all rows", 9, pb.PrimitiveType_PRIMITIVE_TYPE_STRING, nil, []byte{255}, true},
	} {
		file, rows := data, int64(4)
		if test.kind == pb.PrimitiveType_PRIMITIVE_TYPE_BINARY || test.kind == pb.PrimitiveType_PRIMITIVE_TYPE_STRING {
			file, rows = payloads, 3
		}
		field := &pb.Field{Id: test.id, Name: "renamed", Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: test.kind}}}
		var want pb.ErrorKind
		if test.wantErr {
			want = pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA
		}
		checkBoundScan(t, test.name, file, rows, field, test.lower, test.upper, want)
	}
	field := &pb.Field{Id: 7, Name: "renamed", Type: &pb.DataType{Kind: &pb.DataType_FixedBytes{FixedBytes: 3}}}
	for _, test := range []struct {
		name         string
		lower, upper []byte
		wantErr      pb.ErrorKind
	}{
		{"Success: both fixed endpoints equal physical values", []byte{0, 0, 0}, []byte{255, 0, 128}, 0},
		{"Error: last byte excludes the largest fixed value", nil, []byte{255, 0, 127}, pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA},
		{"Error: truncated fixed bound is not padded", []byte{0}, nil, pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{"Error: fixed endpoint wider than declared", nil, []byte{255, 0, 128, 0}, pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA},
	} {
		checkBoundScan(t, test.name, data, 4, field, test.lower, test.upper, test.wantErr)
	}
	large, err := os.ReadFile(filepath.Join(dir, "decimal38.parquet"))
	if err != nil {
		t.Fatal(err)
	}
	// PyIceberg encoding of -(10^38 - 1); the adjacent coefficient differs only in the low byte.
	minimum := []byte{0xb4, 0xc4, 0xb3, 0x57, 0xa5, 0x79, 0x3b, 0x85, 0xf6, 0x75, 0xdd, 0xc0, 0, 0, 0, 1}
	adjacent := bytes.Clone(minimum)
	adjacent[15]++
	outOfRange := bytes.Clone(minimum)
	outOfRange[15]--
	field = &pb.Field{Id: 4, Name: "amount", Type: &pb.DataType{Kind: &pb.DataType_Decimal{Decimal: &pb.DecimalType{Precision: 38, Scale: 4}}}}
	for _, test := range []struct {
		name         string
		lower, upper []byte
		wantErr      pb.ErrorKind
	}{
		{"Success: 38-digit negative and fractional positive endpoints", minimum, []byte{1, 0xe2, 8}, 0},
		{"Error: lower endpoint excludes the minimum by one scale unit", adjacent, nil, pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA},
		{"Error: upper endpoint excludes 12.3400 by one scale unit", nil, []byte{1, 0xe2, 7}, pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA},
		{"Error: wider lower endpoint exceeds precision", outOfRange, nil, pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA},
		{"Error: empty coefficient is not zero", []byte{}, nil, pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA},
		{"Error: coefficient exceeds decimal128 width", nil, make([]byte, 17), pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA},
	} {
		checkBoundScan(t, test.name, large, 4, field, test.lower, test.upper, test.wantErr)
	}
}

// checkBoundScan projects a fixture column and requires the final group exactly when the bound check succeeds.
func checkBoundScan(t *testing.T, name string, file []byte, rows int64, field *pb.Field, lo, hi []byte, want pb.ErrorKind) {
	t.Helper()
	s, err := model.FreezeSchema(t.Context(), &pb.Schema{Fields: []*pb.Field{field}})
	if err != nil {
		t.Fatal(err)
	}
	df, err := ice.NewDataFileBuilder(*ice.UnpartitionedSpec, ice.EntryContentData, "bounds.parquet", ice.ParquetFile, nil, nil, nil, rows, int64(len(file)))
	if err != nil {
		t.Fatal(err)
	}
	if lo != nil {
		df.LowerBoundValues(map[int][]byte{int(field.Id): lo})
	}
	if hi != nil {
		df.UpperBoundValues(map[int][]byte{int(field.Id): hi})
	}
	var done bool
	err = walkParquet(t.Context(), file, s, parquetRef{rows: rows, descriptor: df.Build()}, flatLimit, func(_ *pb.Batch, _ int, last bool) error {
		done = last
		return nil
	})
	if (err != nil) != (want != 0) || done != (want == 0) || err != nil && errors.Details(err).GetKind() != want {
		t.Fatalf("%s: last group delivered=%t: %v", name, done, err)
	}
}

// checkBloomExtents verifies that the fixture has filters in every chunk and that legacy starts alone remain readable.
func checkBloomExtents(t *testing.T, data []byte) {
	t.Helper()
	r, err := file.NewParquetReader(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := r.Close(); err != nil {
			t.Error(err)
		}
	}()
	for _, group := range r.MetaData().RowGroups {
		for _, column := range group.Columns {
			m := column.MetaData
			if m.BloomFilterOffset == nil || m.BloomFilterLength == nil || *m.BloomFilterLength <= 0 {
				t.Fatal("independent writer omitted declared Bloom filter extent")
			}
			m.BloomFilterLength = nil
		}
	}
	end := len(data) - 8
	if err := checkFlatFile(t.Context(), r, int64(end)-int64(binary.LittleEndian.Uint32(data[end:]))); err != nil {
		t.Fatal("legacy Bloom filter offset:", err)
	}
}

// checkDecimalReads compares independently written decimals across row groups without rounding or rescaling,
// including widened 19-digit coefficients immediately inside and outside the signed 64-bit range. A fixed-width
// delta byte array requires a decoder outside the supported profile and must return no batch.
func checkDecimalReads(t *testing.T, dir string) {
	t.Helper()
	tests := []struct {
		name, file       string
		precision, scale uint32
		wantErr          bool
	}{
		{"Success: renamed decimal retains unscaled integer", "decimal38.parquet", 38, 4, false},
		{"Success: three-byte signed decimal widens to decimal128", "decimal6.parquet", 38, 4, false},
		{"Error: fixed-width delta byte array cannot be decoded", "decimal6-delta.parquet", 38, 4, true},
		{"Success: INT32 decimal retains negative fraction", "decimal9.parquet", 9, 4, false},
		{"Success: INT64 decimal retains negative fraction", "decimal18.parquet", 18, 4, false},
		{"Success: INT32 decimal widens without rescaling", "decimal9.parquet", 38, 4, false},
		{"Success: INT64 decimal widens without rescaling", "decimal18.parquet", 38, 4, false},
		{"Success: split-stream INT64 decimal extrema widen without rescaling", "decimal18-split.parquet", 38, 4, false},
		{"Success: widened coefficients straddle signed 64-bit limits", "decimal19.parquet", 38, 4, false},
		{"Error: precision narrows", "decimal38.parquet", 37, 4, true},
		{"Error: increased precision cannot change scale", "decimal18.parquet", 38, 5, true},
		{"Error: scale differs", "decimal38.parquet", 38, 3, true},
		{"Error: fixed bytes of the same width lack decimal annotation", "fixed16.parquet", 38, 4, true},
	}
	for _, test := range tests {
		data, err := os.ReadFile(filepath.Join(dir, test.file))
		if err != nil {
			t.Fatal(err)
		}
		typ := &pb.DataType{Kind: &pb.DataType_Decimal{Decimal: &pb.DecimalType{Precision: test.precision, Scale: test.scale}}}
		s, err := model.FreezeSchema(t.Context(), &pb.Schema{Fields: []*pb.Field{{Id: 4, Name: "amount", Type: typ}}})
		if err != nil {
			t.Fatal(err)
		}
		got, err := readParquet(t.Context(), data, s)
		if test.wantErr {
			if got.Wire() != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION {
				t.Fatal(test.name, err)
			}
			continue
		}
		rows := got.Wire().GetRows()
		want := []string{"-10001", "0", "", "123400"} // Empty denotes NULL; zero is "0".
		if test.file == "decimal38.parquet" {
			want[0] = "-99999999999999999999999999999999999999"
		} else if test.file == "decimal18-split.parquet" {
			want = []string{"-999999999999999999", "0", "", "999999999999999999"}
		} else if test.file == "decimal19.parquet" {
			want = []string{"-9223372036854775809", "-9223372036854775808", "9223372036854775807", "9223372036854775808"}
		}
		if err != nil || len(rows) != len(want) {
			t.Fatalf("%s: got %d rows: %v", test.name, len(rows), err)
		}
		for i, row := range rows {
			cell := row.GetValues()[0]
			if !cell.GetType().EqualVT(typ) || (cell.GetNull() != nil) != (want[i] == "") || cell.GetDecimal() != want[i] {
				t.Fatalf("%s: row %d: got %v, want coefficient %q", test.name, i, cell, want[i])
			}
		}
	}
}

// checkFixedReads verifies that a read copies fixed cells exactly and checks physical widths even for skipped fields.
func checkFixedReads(t *testing.T, dir string) {
	t.Helper()
	tests := []struct {
		name, file string
		width      uint32
		want       pb.ErrorKind
	}{
		{"Success: renamed fixed field", "fixed16.parquet", 16, 0},
		{"Success: renamed fixed field in split byte streams", "fixed16-split.parquet", 16, 0},
		{"Error: selected width differs", "fixed16.parquet", 15, pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{"Error: UUID annotation differs", "days.parquet", 16, pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{"Error: width exceeds profile", "fixed-wide.parquet", 4097, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{"Error: all columns count even when all cells are NULL", "fixed-slots.parquet", 2048, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
	}
	for _, test := range tests {
		data, err := os.ReadFile(filepath.Join(dir, test.file))
		if err != nil {
			t.Fatal(err)
		}
		typ := &pb.DataType{Kind: &pb.DataType_FixedBytes{FixedBytes: test.width}}
		s, err := model.FreezeSchema(t.Context(), &pb.Schema{Fields: []*pb.Field{{Id: 4, Name: "payload", Type: typ}}})
		if err != nil {
			t.Fatal(err)
		}
		got, err := readParquet(t.Context(), data, s)
		if test.want != 0 {
			if got.Wire() != nil || errors.Details(err).GetKind() != test.want {
				t.Fatalf("%s: wrong result or refusal: %v", test.name, err)
			}
			continue
		}
		rows := got.Wire().GetRows()
		want := []byte{0xab, 0x80, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 255}
		if err != nil || len(rows) != 4 || !bytes.Equal(rows[0].Values[0].GetBinary(), want) ||
			!bytes.Equal(rows[1].Values[0].GetBinary(), make([]byte, 16)) || rows[2].Values[0].GetNull() == nil ||
			!bytes.Equal(rows[3].Values[0].GetBinary(), want) {
			t.Fatalf("%s: bytes or NULL changed: %v", test.name, err)
		}
	}
}

// stageFloatFixture writes signed zeros, subnormals, infinities, quiet NaN payloads and NULL for independent readback.
func stageFloatFixture(t *testing.T, dir string) (model.Schema, model.Batch) {
	t.Helper()
	ctx := t.Context()
	f := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT32}}
	d := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64}}
	s, err := model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{{Id: 1, Name: "f", Type: f}, {Id: 2, Name: "d", Type: d}}})
	if err != nil {
		t.Fatal(err)
	}
	b := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "f", Type: f}, {Label: "d", Type: d}}}}
	for i, bits := range []uint32{0, 1 << 31, 1, 0x7f800000, 0x7fc00017, 0x7fc00018} {
		b.Rows = append(b.Rows, &pb.Row{Values: []*pb.Scalar{
			{Type: f, Value: &pb.Scalar_Float32Bits{Float32Bits: bits}},
			{Type: d, Value: &pb.Scalar_Float64Bits{Float64Bits: []uint64{1 << 63, 0, 1, 0xfff0000000000000, 0x7ff8000000000031, 0x7ff8000000000032}[i]}}}})
	}
	b.Rows = append(b.Rows, &pb.Row{Values: []*pb.Scalar{{Type: f, Value: &pb.Scalar_Null{Null: &pb.Null{}}},
		{Type: d, Value: &pb.Scalar_Null{Null: &pb.Null{}}}}})
	batch, err := model.FreezeBatch(ctx, b)
	if err != nil {
		t.Fatal(err)
	}
	writeStagedFixture(t, filepath.Join(dir, "go-floats.parquet"), FlatTable{Schema: s, Batch: batch})
	return s, batch
}

// stageDecimalFixture writes extreme, zero, NULL and trailing-zero decimal values for independent Iceberg import.
func stageDecimalFixture(t *testing.T, dir string) {
	t.Helper()
	typ := &pb.DataType{Kind: &pb.DataType_Decimal{Decimal: &pb.DecimalType{Precision: 38, Scale: 4}}}
	s, err := model.FreezeSchema(t.Context(), &pb.Schema{Fields: []*pb.Field{{Id: 1, Name: "old_amount", Type: typ}}})
	if err != nil {
		t.Fatal(err)
	}
	b := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "old_amount", Type: typ}}}}
	for _, coefficient := range []string{"-99999999999999999999999999999999999999", "0", "", "123400"} {
		cell := &pb.Scalar{Type: typ, Value: &pb.Scalar_Decimal{Decimal: coefficient}}
		if coefficient == "" {
			cell.Value = &pb.Scalar_Null{Null: &pb.Null{}}
		}
		b.Rows = append(b.Rows, &pb.Row{Values: []*pb.Scalar{cell}})
	}
	batch, err := model.FreezeBatch(t.Context(), b)
	if err != nil {
		t.Fatal(err)
	}
	m := writeStagedFixture(t, filepath.Join(dir, "go-decimal.parquet"), FlatTable{Schema: s, Batch: batch})
	if !bytes.Equal(m.low[1], []byte{0xb4, 0xc4, 0xb3, 0x57, 0xa5, 0x79, 0x3b, 0x85, 0xf6, 0x75, 0xdd, 0xc0, 0, 0, 0, 1}) ||
		!bytes.Equal(m.high[1], []byte{1, 0xe2, 8}) {
		t.Fatal("decimal128 endpoints differ from PyIceberg's unscaled coefficients", m.low, m.high)
	}
}

// writeStagedFixture copies a sealed unpartitioned file to the independent reader's directory and returns its
// measured metrics after releasing the staging grant and the Arrow record.
func writeStagedFixture(t *testing.T, path string, image FlatTable) *flatMetrics {
	t.Helper()
	a := stageFixture(t)
	ctx := t.Context()
	image.Layout = FlatLayout{schema: image.Schema, table: model.TableID{1}, column: -1}
	part, err := image.StagePartition(ctx, a.scope, a.bytes)
	if err != nil {
		t.Fatal(err)
	}
	raw := stagedBytes(t, parquetFile{part.File, part.Content})
	if err := part.File.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	return part.metrics
}

// stageBinaryFixture stages binary, temporal and UUID cells for independent PyIceberg checks of values and NULL.
func stageBinaryFixture(t *testing.T, dir string) {
	t.Helper()
	ctx := t.Context()
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BINARY}}
	day := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_DATE}}
	clock := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_TIME}}
	id := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_UUID}}
	fixed := &pb.DataType{Kind: &pb.DataType_FixedBytes{FixedBytes: 16}}
	wall := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP}}
	instant := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ}}
	s, err := model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{
		{Id: 1, Name: "raw", Type: typ}, {Id: 2, Name: "day", Type: day}, {Id: 3, Name: "clock", Type: clock}, {Id: 4, Name: "id", Type: id},
		{Id: 5, Name: "wall", Type: wall}, {Id: 6, Name: "instant", Type: instant}, {Id: 7, Name: "code", Type: fixed}}})
	if err != nil {
		t.Fatal(err)
	}
	b := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{
		{Label: "raw", Type: typ}, {Label: "day", Type: day}, {Label: "clock", Type: clock}, {Label: "id", Type: id},
		{Label: "wall", Type: wall}, {Label: "instant", Type: instant}, {Label: "code", Type: fixed}}}}
	for i, v := range []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Binary{Binary: []byte{0xff, 0, 0x80}}},
		{Type: typ, Value: &pb.Scalar_Binary{}}, {Type: typ, Value: &pb.Scalar_Null{Null: &pb.Null{}}}} {
		d := &pb.Scalar{Type: day, Value: &pb.Scalar_Temporal{Temporal: int64(i - 1)}}
		us := &pb.Scalar{Type: clock, Value: &pb.Scalar_Temporal{Temporal: []int64{0, 86399999999, 0}[i]}}
		u := &pb.Scalar{Type: id, Value: &pb.Scalar_Uuid{Uuid: make([]byte, 16)}}
		if i == 0 {
			copy(u.GetUuid(), []byte{0xab, 0x80, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 0xff})
		}
		if i == 2 {
			d.Value = &pb.Scalar_Null{Null: &pb.Null{}}
			us.Value = &pb.Scalar_Null{Null: &pb.Null{}}
			u.Value = &pb.Scalar_Null{Null: &pb.Null{}}
		}
		code := &pb.Scalar{Type: fixed, Value: u.Value}
		if u.GetNull() == nil {
			code.Value = &pb.Scalar_Binary{Binary: u.GetUuid()}
		}
		b.Rows = append(b.Rows, &pb.Row{Values: []*pb.Scalar{v, d, us, u, {Type: wall, Value: d.Value}, {Type: instant, Value: d.Value}, code}})
	}
	batch, err := model.FreezeBatch(ctx, b)
	if err != nil {
		t.Fatal(err)
	}
	m := writeStagedFixture(t, filepath.Join(dir, "go-binary.parquet"), FlatTable{Schema: s, Batch: batch})
	if !bytes.Equal(m.low[4], make([]byte, 16)) || !bytes.Equal(m.high[4], []byte{0xab, 0x80, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 0xff}) {
		t.Fatal("UUID bounds differ from unsigned byte order", m.low[4], m.high[4])
	}
}

// checkPhysicalTypes reads PyArrow row groups by ID and refuses logical type substitutions and reserved columns.
func checkPhysicalTypes(t *testing.T, dir string) {
	t.Helper()
	tests := []struct {
		name, file string
		id         int32
		kind       pb.PrimitiveType
		wantErr    bool
	}{
		{"Success: renamed binary field", "binary.parquet", 7, pb.PrimitiveType_PRIMITIVE_TYPE_BINARY, false},
		{"Error: unannotated byte array is not text", "binary.parquet", 7, pb.PrimitiveType_PRIMITIVE_TYPE_STRING, true},
		{"Error: UTF-8 annotated byte array is not raw binary", "binary.parquet", 9, pb.PrimitiveType_PRIMITIVE_TYPE_BINARY, true},
		{"Error: unselected column uses reserved metadata ID", "reserved.parquet", 7, pb.PrimitiveType_PRIMITIVE_TYPE_BINARY, true},
		{"Error: plain INT32 cannot be reinterpreted as DATE", "days.parquet", 2, pb.PrimitiveType_PRIMITIVE_TYPE_DATE, true},
		{"Error: DATE cannot be promoted to integer", "days.parquet", 1, pb.PrimitiveType_PRIMITIVE_TYPE_INT64, true},
		{"Error: TIME cannot be projected as integer", "days.parquet", 3, pb.PrimitiveType_PRIMITIVE_TYPE_INT64, true},
		{"Error: integer cannot be projected as TIME", "plain64.parquet", 3, pb.PrimitiveType_PRIMITIVE_TYPE_TIME, true},
		{"Error: nanoseconds are not microseconds", "time-ns.parquet", 3, pb.PrimitiveType_PRIMITIVE_TYPE_TIME, true},
		{"Error: unannotated fixed bytes are not UUID", "fixed16.parquet", 4, pb.PrimitiveType_PRIMITIVE_TYPE_UUID, true},
		{"Error: UUID cannot be read as variable binary", "days.parquet", 4, pb.PrimitiveType_PRIMITIVE_TYPE_BINARY, true},
		{"Error: wall time is not an instant", "go-binary.parquet", 5, pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ, true},
		{"Error: instant is not wall time", "go-binary.parquet", 6, pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP, true},
		{"Error: milliseconds cannot silently become microseconds", "stamp-ms.parquet", 5, pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP, true},
		{"Error: nanosecond instants cannot silently lose precision", "instant-ns.parquet", 6, pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ, true},
		{"Error: a late float NaN cannot widen without a payload convention", "go-floats.parquet", 1, pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64, true},
		{"Error: double does not implicitly narrow", "go-floats.parquet", 2, pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT32, true},
	}
	for _, test := range tests {
		data, err := os.ReadFile(filepath.Join(dir, test.file))
		if err != nil {
			t.Fatal(test.name, err)
		}
		field := &pb.Field{Id: test.id, Name: "payload", Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: test.kind}}}
		s, err := model.FreezeSchema(t.Context(), &pb.Schema{Fields: []*pb.Field{field}})
		if err != nil {
			t.Fatal(test.name, err)
		}
		got, err := readParquet(t.Context(), data, s)
		if test.wantErr {
			if got.Wire() != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION {
				t.Fatal(test.name, got.Wire(), err)
			}
			continue
		}
		rows := got.Wire().GetRows()
		if err != nil || len(rows) != 3 || !bytes.Equal(rows[0].Values[0].GetBinary(), []byte{0xff, 0, 0x80}) ||
			rows[1].Values[0].GetNull() != nil || len(rows[1].Values[0].GetBinary()) != 0 || rows[2].Values[0].GetNull() == nil {
			t.Fatal(test.name, rows, err)
		}
	}
	data, err := os.ReadFile(filepath.Join(dir, "clock-overflow.parquet"))
	if err != nil {
		t.Fatal(err)
	}
	clock := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_TIME}}
	s, err := model.FreezeSchema(t.Context(), &pb.Schema{Fields: []*pb.Field{{Id: 3, Name: "clock", Type: clock}}})
	if err != nil {
		t.Fatal(err)
	}
	got, err := readParquet(t.Context(), data, s)
	if got.Wire() != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA {
		t.Fatal("late out-of-range clock must return no partial rows", got.Wire(), err)
	}
}

// flatOracle records the live objects, rows, labels and decimal types PyIceberg read at one metadata path.
type flatOracle struct {
	Metadata, UUID string
	Objects        map[string]struct{ Name, Role string }
	Columns, Rows  []string
	Decimals       map[string][2]uint32
}

// checkFlatSelections compares several complete Go scans with independent Iceberg results, checks that every
// read is of a live object for this selection in its exact role, and refuses a late failure without partial rows.
func checkFlatSelections(t *testing.T, dir string, report []byte) {
	t.Helper()
	var views []flatOracle
	if err := json.Unmarshal(report, &views); err != nil || len(views) != 11 {
		t.Fatalf("independent selection report: %v", err)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := root.Close(); err != nil {
			t.Error(err)
		}
	}()
	roles := map[string]catalog.ObjectRole{"metadata": catalog.RoleIcebergMetadata, "list": catalog.RoleIcebergManifestList,
		"manifest": catalog.RoleIcebergManifest, "data": catalog.RoleData}
	tests := []struct {
		name    string
		view    int
		fault   string
		wantErr bool
	}{
		{"Success: no snapshot still returns its schema", 0, "", false},
		{"Success: exact root before evolution", 1, "", false},
		{"Success: retained old and new files under evolved schema", 2, "", false},
		{"Success: deleted entry never opened", 3, "", false},
		{"Success: renamed binary field retains bytes, empty and NULL", 4, "", false},
		{"Success: renamed date and fixed binary retain epoch days, bytes and NULL", 5, "", false},
		{"Success: renamed decimal retains unscaled integer, scale and NULL", 6, "", false},
		{"Success: historical decimal retains original label and precision", 7, "", false},
		{"Success: old and new decimals share the widened precision and original scale", 8, "", false},
		{"Success: historical float retains its bits and old name", 9, "", false},
		{"Success: old float and new double retain exact values under the renamed field", 10, "", false},
		{"Error: late data unavailable", 2, "missing", true},
		{"Error: late data truncated", 2, "short", true},
		{"Error: complete length but invalid late Parquet footer", 2, "footer", true},
		{"Error: canceled with the second file fetched", 2, "cancel", true},
		{"Error: root differs from catalog digest", 2, "root", true},
	}
	for _, test := range tests {
		v := views[test.view]
		id, err := model.ParseTableID(t.Context(), v.UUID)
		if err != nil {
			t.Fatal(err)
		}
		raw, err := root.ReadFile(v.Objects[v.Metadata].Name)
		if err != nil {
			t.Fatal(err)
		}
		ref := model.ObjectRef{Location: v.Metadata, Size: int64(len(raw)), Digest: sha256.Sum256(raw)}
		if test.fault == "root" {
			ref.Digest[0] ^= 1
		}
		read := map[string]bool{}
		dataReads := 0
		ctx, cancel := context.WithCancel(t.Context())
		src := func(_ context.Context, loc string, role catalog.ObjectRole, limit int64) ([]byte, error) {
			ob, ok := v.Objects[loc]
			if !ok || roles[ob.Role] != role || read[loc] {
				t.Fatalf("%s: unexpected or duplicate object read: %s, %v", test.name, loc, role)
			}
			read[loc] = true
			b, err := root.ReadFile(ob.Name)
			if err != nil || int64(len(b)) > limit {
				t.Fatalf("%s: invalid fixture object: %v", test.name, err)
			}
			if role == catalog.RoleData {
				dataReads++
				if dataReads == 2 {
					switch test.fault {
					case "missing":
						return nil, os.ErrNotExist
					case "short":
						return b[:len(b)-1], nil
					case "footer":
						b[len(b)-1] ^= 1
					case "cancel":
						cancel()
					}
				}
			}
			return b, nil
		}
		b, err := readFlatSnapshot(ctx, flatSelection{id: id, root: ref, read: src, profile: scanFields})
		cancel()
		if test.wantErr {
			if err == nil || b.Batch.Wire() != nil || b.Schema.Wire() != nil || test.fault == "root" && len(read) != 1 || test.fault != "root" && dataReads != 2 {
				t.Fatalf("%s: returned partial data or wrong reads: %d, %v", test.name, len(read), err)
			}
			if test.fault == "cancel" && !errors.Is(err, context.Canceled) ||
				test.fault == "footer" && errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA {
				t.Fatalf("%s: wrong refusal: %v", test.name, err)
			}
			continue
		}
		if err != nil || len(read) != len(v.Objects) {
			t.Fatalf("%s: incomplete scan: %d of %d, %v", test.name, len(read), len(v.Objects), err)
		}
		wire := b.Batch.Wire()
		var names, rows []string
		decimals := make(map[string][2]uint32)
		for _, col := range wire.Schema.Columns {
			names = append(names, col.Label)
			if d := col.Type.GetDecimal(); d != nil {
				decimals[col.Label] = [2]uint32{d.Precision, d.Scale}
			}
		}
		if !maps.Equal(decimals, v.Decimals) {
			t.Fatalf("%s: decimal types %v, want %v", test.name, decimals, v.Decimals)
		}
		for _, row := range wire.Rows {
			values := make([]any, len(row.Values))
			for i, s := range row.Values {
				switch v := s.Value.(type) {
				case *pb.Scalar_Null:
				case *pb.Scalar_Text:
					values[i] = v.Text
				case *pb.Scalar_Float32Bits:
					values[i] = map[string]uint32{"float32": v.Float32Bits}
				case *pb.Scalar_Float64Bits:
					values[i] = map[string]uint64{"float64": v.Float64Bits}
				case *pb.Scalar_Decimal:
					values[i] = struct {
						Unscaled string `json:"unscaled"`
						Scale    uint32 `json:"scale"`
					}{v.Decimal, s.Type.GetDecimal().GetScale()}
				case *pb.Scalar_Binary:
					values[i] = map[string]string{"hex": hex.EncodeToString(v.Binary)}
				case *pb.Scalar_Uuid:
					values[i] = map[string]string{"uuid": hex.EncodeToString(v.Uuid)}
				case *pb.Scalar_Integer:
					values[i] = v.Integer
				case *pb.Scalar_Temporal:
					switch s.Type.GetPrimitive() {
					case pb.PrimitiveType_PRIMITIVE_TYPE_DATE, pb.PrimitiveType_PRIMITIVE_TYPE_TIME,
						pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP, pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ:
					default:
						t.Fatalf("%s: wrong temporal unit: %v", test.name, s.Type)
					}
					values[i] = v.Temporal
				default:
					t.Fatalf("%s: unexpected scalar: %T", test.name, v)
				}
			}
			raw, err := json.Marshal(values)
			if err != nil {
				t.Fatal(err)
			}
			rows = append(rows, string(raw))
		}
		slices.Sort(rows)
		if !slices.Equal(names, v.Columns) || !slices.Equal(rows, v.Rows) {
			t.Fatalf("%s: %v %v; want %v %v", test.name, names, rows, v.Columns, v.Rows)
		}
	}
}
