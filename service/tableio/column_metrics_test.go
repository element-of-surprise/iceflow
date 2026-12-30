package tableio

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	ice "github.com/apache/iceberg-go"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// BenchmarkStringEndpoints measures bound collection on long common-prefix strings, excluding Arrow construction.
func BenchmarkStringEndpoints(b *testing.B) {
	prefix := strings.Repeat("p", 128)
	for _, order := range []string{"descending", "constant", "ascending"} {
		b.Run(order, func(b *testing.B) {
			builder := array.NewStringBuilder(memory.DefaultAllocator)
			defer builder.Release()
			for i := range 1024 {
				key := i
				switch order {
				case "descending":
					key = 1023 - i
				case "constant":
					key = 0
				}
				builder.Append(fmt.Sprintf("%s%04d", prefix, key))
			}
			col := builder.NewStringArray()
			defer col.Release()
			wantLow, wantHigh := prefix+"0000", prefix+"1023"
			if order == "constant" {
				wantHigh = wantLow
			}
			b.ReportAllocs()
			for b.Loop() {
				lo, hi, _, err := columnEndpoints(col)
				if err != nil || string(lo) != wantLow || string(hi) != wantHigh {
					b.Fatalf("wrong endpoints: %q, %q: %v", lo, hi, err)
				}
			}
		})
	}
}

// BenchmarkBooleanEndpoints measures 1,024 valid positions with the first true value early, late or absent.
func BenchmarkBooleanEndpoints(b *testing.B) {
	for _, first := range []int{1, 1023, 1024} {
		b.Run(fmt.Sprintf("first-true-%d", first), func(b *testing.B) {
			builder := array.NewBooleanBuilder(memory.DefaultAllocator)
			defer builder.Release()
			for i := range 1024 {
				builder.Append(i >= first)
			}
			col := builder.NewBooleanArray()
			defer col.Release()
			want := byte(booleanRank(first < 1024))
			b.ReportAllocs()
			for b.Loop() {
				lo, hi, _, err := columnEndpoints(col)
				if err != nil || !bytes.Equal(lo, []byte{0}) || !bytes.Equal(hi, []byte{want}) {
					b.Fatalf("wrong Boolean endpoints: %x, %x: %v", lo, hi, err)
				}
			}
		})
	}
}

// TestFlatColumnMetricsBoolean distinguishes an absent bound from a one-byte false value, ignoring NULL positions.
func TestFlatColumnMetricsBoolean(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		rows   string
		lo, hi []byte
	}{
		{"nn", nil, nil},
		{"nfn", []byte{0}, []byte{0}},
		{"ntn", []byte{1}, []byte{1}},
		{"ntnf", []byte{0}, []byte{1}},
	} {
		builder := array.NewBooleanBuilder(memory.DefaultAllocator)
		for _, r := range test.rows {
			if r == 'n' {
				builder.AppendNull()
			} else {
				builder.Append(r == 't')
			}
		}
		col := builder.NewBooleanArray()
		builder.Release()
		lo, hi, nans, err := columnEndpoints(col)
		col.Release()
		if err != nil || nans.IsSet() || (lo == nil) != (test.lo == nil) || (hi == nil) != (test.hi == nil) ||
			!bytes.Equal(lo, test.lo) || !bytes.Equal(hi, test.hi) {
			t.Errorf("%s: bounds %x, %x; NaNs %v, error %v", test.rows, lo, hi, nans, err)
		}
	}
}

// BenchmarkReadColumnSizes checks five claimed column sizes over 64 row groups of an already-open flat file.
func BenchmarkReadColumnSizes(b *testing.B) {
	ctx := b.Context()
	fixture := stageFixture(b)
	record, err := fixture.record(ctx)
	if err != nil {
		b.Fatal(err)
	}
	defer record.Release()
	var buf bytes.Buffer
	w, err := pqarrow.NewFileWriter(record.Schema(), &buf, parquet.NewWriterProperties(parquet.WithMaxRowGroupLength(1)), pqarrow.DefaultWriterProps())
	if err != nil {
		b.Fatal(err)
	}
	for range 64 {
		if err := w.Write(record); err != nil {
			b.Fatal(errors.Join(err, w.Close()))
		}
	}
	if err := w.Close(); err != nil {
		b.Fatal(err)
	}
	r, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()))
	if err != nil {
		b.Fatal(err)
	}
	defer func() {
		if err := r.Close(); err != nil {
			b.Error(err)
		}
	}()
	sizes := map[int]int64{}
	for i := range r.NumRowGroups() {
		for j, c := range r.MetaData().Schema.Columns() {
			chunk, err := r.RowGroup(i).MetaData().ColumnChunk(j)
			if err != nil {
				b.Fatal(err)
			}
			sizes[int(c.SchemaNode().FieldID())] += chunk.TotalCompressedSize()
		}
	}
	d, err := ice.NewDataFileBuilder(*ice.UnpartitionedSpec, ice.EntryContentData, "data.parquet", ice.ParquetFile, nil, nil, nil, r.NumRows(), int64(buf.Len()))
	if err != nil {
		b.Fatal(err)
	}
	f := d.ColumnSizes(sizes).Build()
	b.ReportAllocs()
	for b.Loop() {
		if _, err := readColumnClaims(ctx, r, f); err != nil {
			b.Fatal(err)
		}
	}
}

// TestFlatColumnMetricsNaNs reopens a native manifest built from sealed Parquet metrics. Different floating fields
// have independent counts, including explicit zero; no count is stored for the integer field or a NULL cell.
// Integer bounds retain their physical widths, omit all-NULL fields, and respect exact per-column overrides.
// Supplied metrics for a rewrite addition, including boolean and floating bounds, must agree with the staged file.
func TestFlatColumnMetricsNaNs(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	fixture := stageFixture(t)
	f := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT32}}
	d := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64}}
	i := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT32}}
	wide := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	flag := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN}}
	fields := []*pb.Field{{Id: 7, Name: "f", Type: f}, {Id: 2, Name: "d", Type: d}, {Id: 9, Name: "z", Type: d},
		{Id: 4, Name: "i", Type: i}, {Id: 5, Name: "flag", Type: flag}, {Id: 6, Name: "I", Type: wide}, {Id: 8, Name: "absent", Type: i}}
	temporal := []pb.PrimitiveType{pb.PrimitiveType_PRIMITIVE_TYPE_DATE, pb.PrimitiveType_PRIMITIVE_TYPE_TIME,
		pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP, pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ}
	for j, kind := range temporal {
		fields = append(fields, &pb.Field{Id: int32(10 + j), Name: kind.String(), Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: kind}}})
	}
	s, err := model.FreezeSchema(ctx, &pb.Schema{Fields: fields})
	if err != nil {
		t.Fatal(err)
	}
	rows := &pb.Batch{Schema: &pb.ResultSchema{}}
	for _, field := range fields {
		rows.Schema.Columns = append(rows.Schema.Columns, &pb.ResultColumn{Label: field.Name, Type: field.Type})
	}
	for j, bits := range []uint32{0x7fc00017, 0xffc00042, 0x7f800000} {
		bv := &pb.Scalar{Type: flag, Value: &pb.Scalar_Boolean{Boolean: j == 2}}
		if j == 1 {
			bv.Value = &pb.Scalar_Null{Null: &pb.Null{}}
		}
		w := &pb.Scalar{Type: wide, Value: &pb.Scalar_Null{Null: &pb.Null{}}}
		if j != 1 {
			w.Value = &pb.Scalar_Integer{Integer: []int64{1 << 62, 0, -1 << 62}[j]}
		}
		rows.Rows = append(rows.Rows, &pb.Row{Values: []*pb.Scalar{
			{Type: f, Value: &pb.Scalar_Float32Bits{Float32Bits: bits}},
			{Type: d, Value: &pb.Scalar_Float64Bits{Float64Bits: []uint64{0x7ff8000000000031, 0, 1 << 63}[j]}},
			{Type: d, Value: &pb.Scalar_Null{Null: &pb.Null{}}}, {Type: i, Value: &pb.Scalar_Integer{Integer: int64(j)}}, bv, w,
			{Type: i, Value: &pb.Scalar_Null{Null: &pb.Null{}}},
		}})
		for k, field := range fields[len(fields)-len(temporal):] {
			n := int64(j - 1)
			if k == 1 {
				n = int64(j)
			}
			rows.Rows[j].Values = append(rows.Rows[j].Values, &pb.Scalar{Type: field.Type, Value: &pb.Scalar_Temporal{Temporal: n}})
		}
	}
	batch, err := model.FreezeBatch(ctx, rows)
	if err != nil {
		t.Fatal(err)
	}
	tb := model.Table{Name: model.NewTableName("ns", "metrics"), ID: model.TableID{1}}
	layout := FlatLayout{schema: s, column: -1, table: tb.ID}
	part, err := (FlatTable{Schema: s, Batch: batch, Layout: layout}).StagePartition(ctx, fixture.scope, fixture.bytes)
	if err != nil {
		t.Fatal(err)
	}
	b := replacementBuild{args: FlatReplacementArgs{Attempt: model.NewAttemptKey(model.TransactionID(strings.Repeat("a", 64)), 1)},
		image: FlatImageArgs{Scope: catalog.Scope{Account: "fixture", Container: "warehouse"}, Table: tb.Immutable()}, room: flatLimit, used: map[string]bool{}}
	spec := *ice.UnpartitionedSpec
	e, err := b.addData(ctx, spec, part)
	if err != nil {
		t.Fatal(err)
	}
	nativeFields := []ice.NestedField{{ID: 7, Name: "f", Type: ice.PrimitiveTypes.Float32},
		{ID: 2, Name: "d", Type: ice.PrimitiveTypes.Float64}, {ID: 9, Name: "z", Type: ice.PrimitiveTypes.Float64},
		{ID: 4, Name: "i", Type: ice.PrimitiveTypes.Int32}, {ID: 5, Name: "flag", Type: ice.PrimitiveTypes.Bool},
		{ID: 6, Name: "I", Type: ice.PrimitiveTypes.Int64}, {ID: 8, Name: "absent", Type: ice.PrimitiveTypes.Int32}}
	for j, typ := range []ice.Type{ice.PrimitiveTypes.Date, ice.PrimitiveTypes.Time, ice.PrimitiveTypes.Timestamp, ice.PrimitiveTypes.TimestampTz} {
		nativeFields = append(nativeFields, ice.NestedField{ID: 10 + j, Name: temporal[j].String(), Type: typ})
	}
	native := ice.NewSchema(0, nativeFields...)
	b.modes, err = replacementModes(ctx, native, ice.Properties{"write.metadata.metrics.default": "none",
		"write.metadata.metrics.column.i": "counts", "write.metadata.metrics.column.I": "truncate(1)"})
	if err != nil {
		t.Fatal(err)
	}
	limited, err := b.addData(ctx, spec, part)
	if err := errors.Join(err, part.File.Close(ctx)); err != nil {
		t.Fatal(err)
	}
	ld := limited.DataFile()
	if !maps.Equal(ld.ValueCounts(), map[int]int64{4: 3, 6: 3}) || len(ld.NaNValueCounts()) != 0 ||
		len(ld.LowerBoundValues()) != 1 || len(ld.LowerBoundValues()[6]) != 8 || len(ld.UpperBoundValues()) != 1 {
		t.Fatal("column metrics overrides did not preserve width, presence and case")
	}
	for _, test := range []struct {
		name string
		sc   *ice.Schema
		cfg  ice.Properties
	}{
		{"Error: invalid field override", native, ice.Properties{"write.metadata.metrics.column.i": "truncate(0)"}},
		{"Error: override on every field cannot hide an invalid default", ice.NewSchema(0, nativeFields[3]),
			ice.Properties{"write.metadata.metrics.default": "unknown", "write.metadata.metrics.column.i": "full"}},
	} {
		if modes, err := replacementModes(ctx, test.sc, test.cfg); err == nil || modes != nil {
			t.Fatal(test.name, modes, err)
		}
	}
	var buf bytes.Buffer
	m, err := ice.WriteManifest("metrics.avro", &buf, 2, spec, native, 1, []ice.ManifestEntry{e})
	if err != nil {
		t.Fatal(err)
	}
	entries, err := ice.ReadManifest(m, &buf, false)
	if err != nil || len(entries) != 1 {
		t.Fatal("reading encoded metrics", err)
	}
	df := entries[0].DataFile()
	minusOne := bytes.Repeat([]byte{255}, 8)
	one := []byte{1, 0, 0, 0, 0, 0, 0, 0}
	inf := []byte{0, 0, 128, 127}
	lo := map[int][]byte{2: {0, 0, 0, 0, 0, 0, 0, 128}, 4: {0, 0, 0, 0}, 5: {0}, 6: {0, 0, 0, 0, 0, 0, 0, 192}, 7: inf,
		10: minusOne[:4], 11: make([]byte, 8), 12: minusOne, 13: minusOne}
	hi := map[int][]byte{2: make([]byte, 8), 4: {2, 0, 0, 0}, 5: {1}, 6: {0, 0, 0, 0, 0, 0, 0, 64}, 7: inf,
		10: one[:4], 11: {2, 0, 0, 0, 0, 0, 0, 0}, 12: one, 13: one}
	if !maps.EqualFunc(df.LowerBoundValues(), lo, bytes.Equal) || !maps.EqualFunc(df.UpperBoundValues(), hi, bytes.Equal) {
		t.Fatal("unexpected manifest scalar endpoints", df.LowerBoundValues(), df.UpperBoundValues())
	}
	if !maps.Equal(df.NaNValueCounts(), map[int]int64{7: 2, 2: 1, 9: 0}) || df.NullValueCounts()[9] != 3 {
		t.Fatalf("unexpected NaN/NULL counts: %v / %v", df.NaNValueCounts(), df.NullValueCounts())
	}
	const corrupt = pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA
	const unsupported = pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION
	// No manifest value count is required: three physical rows still bound the disjoint NULL and NaN totals.
	reader, err := file.NewParquetReader(bytes.NewReader(b.image.Objects[0].Bytes))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := reader.Close(); err != nil {
			t.Error(err)
		}
	}()
	if splits := df.SplitOffsets(); len(splits) != reader.NumRowGroups() || checkRewriteSplits(ctx, reader, splits) != nil {
		t.Fatalf("manifest split offsets do not identify every nonempty Parquet group: %v", splits)
	}
	checkBooleanChunkBounds(t, b.image.Objects[0].Bytes, s)
	checkClaimCancellation(t, reader, df)
	for _, test := range []struct {
		name    string
		nans    int64
		wantErr bool
	}{
		{"Success: NULL and NaN totals fit exactly", 1, false},
		{"Error: individually plausible totals cannot coexist", 2, true},
	} {
		d, err := ice.NewDataFileBuilder(spec, ice.EntryContentData, df.FilePath(), ice.ParquetFile, nil, nil, nil, df.Count(), df.FileSizeBytes())
		if err != nil {
			t.Fatal(err)
		}

		d.NullValueCounts(map[int]int64{2: 2}).NaNValueCounts(map[int]int64{2: test.nans})
		if _, err := readColumnClaims(ctx, reader, d.Build()); (err != nil) != test.wantErr ||
			test.wantErr && errors.Details(err).GetKind() != corrupt {
			t.Fatalf("%s: footer preflight: %v", test.name, err)
		}
	}
	tests := []struct {
		name    string
		edit    func(*ice.DataFileBuilder)
		wantErr pb.ErrorKind
	}{
		{"Success: supplied counts match physical columns", nil, 0},
		{"Success: boolean range includes false and true", func(d *ice.DataFileBuilder) {
			d.LowerBoundValues(map[int][]byte{5: {0}}).UpperBoundValues(map[int][]byte{5: {1}})
		}, 0},
		{"Error: false upper bound excludes true", func(d *ice.DataFileBuilder) { d.UpperBoundValues(map[int][]byte{5: {0}}) }, corrupt},
		{"Error: true lower bound excludes false", func(d *ice.DataFileBuilder) { d.LowerBoundValues(map[int][]byte{5: {1}}) }, corrupt},
		{"Error: trailing byte after boolean", func(d *ice.DataFileBuilder) { d.UpperBoundValues(map[int][]byte{5: {1, 0}}) }, corrupt},
		{"Error: unsupported boolean encoding", func(d *ice.DataFileBuilder) { d.UpperBoundValues(map[int][]byte{5: {2}}) }, unsupported},
		{"Success: omitted optional metrics", func(d *ice.DataFileBuilder) {
			d.ValueCounts(nil).NullValueCounts(nil).NaNValueCounts(nil).ColumnSizes(nil)
		}, 0},
		{"Error: wrong compressed size", func(d *ice.DataFileBuilder) { d.ColumnSizes(map[int]int64{2: df.ColumnSizes()[2] + 1}) }, corrupt},
		{"Error: wrong value count", func(d *ice.DataFileBuilder) { d.ValueCounts(map[int]int64{4: 2}) }, corrupt},
		{"Success: loose signed lower bound, no upper bound", func(d *ice.DataFileBuilder) {
			d.LowerBoundValues(map[int][]byte{4: {0xff, 0xff, 0xff, 0xff}})
		}, 0},
		{"Error: int32 upper bound excludes last row", func(d *ice.DataFileBuilder) { d.UpperBoundValues(map[int][]byte{4: {1, 0, 0, 0}}) }, corrupt},
		{"Success: both NaN payloads ignored around positive infinity", func(d *ice.DataFileBuilder) {
			d.LowerBoundValues(map[int][]byte{7: {0, 0, 128, 127}}).UpperBoundValues(map[int][]byte{7: {0, 0, 128, 127}})
		}, 0},
		{"Error: finite float bound excludes infinity", func(d *ice.DataFileBuilder) { d.UpperBoundValues(map[int][]byte{7: {0, 0, 0, 0}}) }, corrupt},
		{"Success: negative float zero and positive double zero enclose both signs", func(d *ice.DataFileBuilder) {
			d.LowerBoundValues(map[int][]byte{2: {0, 0, 0, 128}}).UpperBoundValues(map[int][]byte{2: make([]byte, 8)})
		}, 0},
		{"Error: positive lower zero excludes negative zero", func(d *ice.DataFileBuilder) { d.LowerBoundValues(map[int][]byte{2: make([]byte, 8)}) }, corrupt},
		{"Error: negative upper zero excludes positive zero", func(d *ice.DataFileBuilder) { d.UpperBoundValues(map[int][]byte{2: {0, 0, 0, 128}}) }, corrupt},
		{"Error: NaN endpoint on all-NULL column", func(d *ice.DataFileBuilder) { d.UpperBoundValues(map[int][]byte{9: {1, 0, 192, 127}}) }, corrupt},
		{"Error: double-sized float32 bound", func(d *ice.DataFileBuilder) { d.LowerBoundValues(map[int][]byte{7: make([]byte, 8)}) }, corrupt},
		{"Error: bound outside selected schema", func(d *ice.DataFileBuilder) { d.LowerBoundValues(map[int][]byte{100: {0, 0, 0, 0}}) }, unsupported},
		{"Error: NULL count underreported", func(d *ice.DataFileBuilder) { d.NullValueCounts(map[int]int64{9: 2}) }, corrupt},
		{"Error: NaN counts exchanged between floats", func(d *ice.DataFileBuilder) { d.NaNValueCounts(map[int]int64{2: 2, 7: 1}) }, corrupt},
		{"Error: zero count for absent column", func(d *ice.DataFileBuilder) { d.NullValueCounts(map[int]int64{99: 0}) }, corrupt},
	}
	for _, test := range tests {
		d, err := ice.NewDataFileBuilder(spec, ice.EntryContentData, df.FilePath(), ice.ParquetFile, nil, nil, nil, df.Count(), df.FileSizeBytes())
		if err != nil {
			t.Fatal(err)
		}
		d.ValueCounts(df.ValueCounts()).NullValueCounts(df.NullValueCounts()).NaNValueCounts(df.NaNValueCounts()).ColumnSizes(df.ColumnSizes())
		if test.edit != nil {
			test.edit(d)
		}
		seen := false
		err = walkParquet(ctx, b.image.Objects[0].Bytes, s, parquetRef{rows: df.Count(), descriptor: d.Build()}, flatLimit, func(_ *pb.Batch, _ int, last bool) error {
			seen = last
			return nil
		})
		if (err == nil) != (test.wantErr == 0) || seen != (err == nil) || err != nil && errors.Details(err).GetKind() != test.wantErr {
			t.Fatalf("%s: last group delivered=%t: %v", test.name, seen, err)
		}
	}
}

// TestFlatColumnMetricsTruncation checks the actual replacement descriptor for a multibyte lower prefix, carry
// across a maximal scalar, the surrogate gap, and prefixes without a representable truncated successor.
// An exact-width maximal string still has an inclusive upper bound; the same prefix with a suffix does not.
func TestFlatColumnMetricsTruncation(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	fixture := stageFixture(t)
	text := joinMetricType(pb.PrimitiveType_PRIMITIVE_TYPE_STRING)
	raw := joinMetricType(pb.PrimitiveType_PRIMITIVE_TYPE_BINARY)
	fields := []*pb.Field{{Id: 1, Name: "text", Type: text}, {Id: 2, Name: "raw", Type: raw}, {Id: 3, Name: "bytes", Type: raw},
		{Id: 4, Name: "exact", Type: text}, {Id: 5, Name: "extended", Type: text}}
	sc, err := model.FreezeSchema(ctx, &pb.Schema{Fields: fields})
	if err != nil {
		t.Fatal(err)
	}
	rows := &pb.Batch{Schema: &pb.ResultSchema{}}
	for _, field := range fields {
		rows.Schema.Columns = append(rows.Schema.Columns, &pb.ResultColumn{Label: field.Name, Type: field.Type})
	}
	rows.Rows = []*pb.Row{
		{Values: []*pb.Scalar{{Type: text, Value: &pb.Scalar_Text{Text: "é界min"}}, {Type: raw, Value: &pb.Scalar_Binary{}},
			{Type: raw, Value: &pb.Scalar_Binary{Binary: []byte{0x80, 0xff, 0}}}}},
		{Values: []*pb.Scalar{{Type: text, Value: &pb.Scalar_Text{Text: "\ud7ff\U0010ffffsuffix"}},
			{Type: raw, Value: &pb.Scalar_Binary{Binary: []byte{0xff, 0xff, 0}}}, {Type: raw, Value: &pb.Scalar_Null{Null: &pb.Null{}}}}},
	}
	const maximal = "\U0010ffff\U0010ffff"
	for _, row := range rows.Rows {
		row.Values = append(row.Values, &pb.Scalar{Type: text, Value: &pb.Scalar_Text{Text: maximal}},
			&pb.Scalar{Type: text, Value: &pb.Scalar_Text{Text: maximal + "x"}})
	}
	batch, err := model.FreezeBatch(ctx, rows)
	if err != nil {
		t.Fatal(err)
	}
	tb := model.Table{Name: model.NewTableName("ns", "metrics"), ID: model.TableID{1}}
	part, err := (FlatTable{Schema: sc, Layout: FlatLayout{schema: sc, table: tb.ID, column: -1}, Batch: batch}).StagePartition(ctx, fixture.scope, fixture.bytes)
	if err != nil {
		t.Fatal(err)
	}
	native := ice.NewSchema(0, ice.NestedField{ID: 1, Name: "text", Type: ice.PrimitiveTypes.String},
		ice.NestedField{ID: 2, Name: "raw", Type: ice.PrimitiveTypes.Binary}, ice.NestedField{ID: 3, Name: "bytes", Type: ice.PrimitiveTypes.Binary},
		ice.NestedField{ID: 4, Name: "exact", Type: ice.PrimitiveTypes.String}, ice.NestedField{ID: 5, Name: "extended", Type: ice.PrimitiveTypes.String})
	modes, err := replacementModes(ctx, native, ice.Properties{"write.metadata.metrics.default": "truncate(2)"})
	if err != nil {
		t.Fatal(err)
	}
	b := replacementBuild{args: FlatReplacementArgs{Attempt: model.NewAttemptKey(model.TransactionID(strings.Repeat("a", 64)), 1)}, modes: modes,
		image: FlatImageArgs{Scope: catalog.Scope{Account: "fixture", Container: "warehouse"}, Table: tb.Immutable()}, room: flatLimit, used: map[string]bool{}}
	entry, err := b.addData(ctx, *ice.UnpartitionedSpec, part)
	if err := errors.Join(err, part.File.Close(ctx)); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	m, err := ice.WriteManifest("truncated.avro", &buf, 2, *ice.UnpartitionedSpec, native, 1, []ice.ManifestEntry{entry})
	if err != nil {
		t.Fatal(err)
	}
	es, err := ice.ReadManifest(m, &buf, false)
	if err != nil || len(es) != 1 {
		t.Fatal("reading manifest with truncated endpoints", err)
	}
	df := es[0].DataFile()
	if !maps.EqualFunc(df.LowerBoundValues(), map[int][]byte{1: []byte("é界"), 2: {}, 3: {0x80, 0xff}, 4: []byte(maximal), 5: []byte(maximal)}, bytes.Equal) ||
		!maps.EqualFunc(df.UpperBoundValues(), map[int][]byte{1: []byte("\ue000"), 3: {0x81}, 4: []byte(maximal)}, bytes.Equal) {
		t.Fatal("truncated endpoints", df.LowerBoundValues(), df.UpperBoundValues())
	}
}

// joinMetricType builds a primitive fixture field type.
func joinMetricType(kind pb.PrimitiveType) *pb.DataType {
	return &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: kind}}
}

// TestFlatColumnMetrics forces three physical row groups in the same file, compares against the reopened bytes
// and refuses an input record with fewer rows than the metadata without returning any metrics.
func TestFlatColumnMetrics(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	a := stageFixture(t)
	b := a.batch.Wire()
	orig := b.Rows[0]
	b.Rows = append(b.Rows, orig.CloneVT(), orig.CloneVT())
	b.Rows[1].Values[4].Value = &pb.Scalar_Text{Text: "upper"}
	b.Rows[2].Values[0].Value = &pb.Scalar_Integer{Integer: 9}
	var err error
	a.batch, err = model.FreezeBatch(ctx, b)
	if err != nil {
		t.Fatal(err)
	}
	r, err := a.record(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Release()
	var buf bytes.Buffer
	props := parquet.NewWriterProperties(parquet.WithMaxRowGroupLength(1))
	w, err := pqarrow.NewFileWriter(r.Schema(), &buf, props, pqarrow.DefaultWriterProps())
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(w.Write(r), w.Close()); err != nil {
		t.Fatal(err)
	}
	meta, err := w.FileMetadata()
	if err != nil || meta.NumRowGroups() != 3 {
		t.Fatalf("expected three physical row groups: %v", err)
	}
	var metrics flatMetrics
	if err := metrics.collect(ctx, r, meta, int64(buf.Len())); err != nil {
		t.Fatal(err)
	}
	want, err := readParquet(ctx, buf.Bytes(), a.schema)
	if err != nil {
		t.Fatal(err)
	}
	image := want.Wire()
	checkFileMetrics(t, FlatPartitionFile{metrics: &metrics}, buf.Bytes(), image)
	checkGroupBudget(t, buf.Bytes(), a.schema, image)
	checkGroupDemand(t, buf.Bytes(), a.schema, image.Schema)
	checkGroupCodec(t, buf.Bytes(), a.schema)
	starts := []int64{meta.RowGroup(0).FileOffset(), meta.RowGroup(1).FileOffset(), meta.RowGroup(2).FileOffset()}
	if !slices.Equal(metrics.splits, starts) {
		t.Fatalf("staged split offsets: got %v, want %v", metrics.splits, starts)
	}
	checkGroupClaims(t, buf.Bytes(), a.schema, starts)
	checkReorderedSplits(t, buf.Bytes(), a.schema, starts, image.Rows)
	checkSplitCancellation(t, buf.Bytes(), starts)
	checkChunkNulls(t, buf.Bytes(), a.schema)
	checkFooterCancellation(t, buf.Bytes())
	short := r.NewSlice(0, 1)
	defer short.Release()
	var refused flatMetrics
	err = refused.collect(ctx, short, meta, int64(buf.Len()))
	if errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INTERNAL || refused.columns.Len() != 0 {
		t.Fatalf("mismatched writer record accepted or partial metrics escaped: %v", err)
	}
}

// checkGroupCodec requests only the first group; a known but unavailable codec in the final group must refuse even that
// prefix. Only the final footer declaration changes; the visitor never requests the final group's page bytes.
func checkGroupCodec(t *testing.T, data []byte, schema model.Schema) {
	t.Helper()
	stop := errors.New("first group received")
	tests := []struct {
		name    string
		lzo     bool
		wantErr bool
	}{
		{"Success: available codec permits first group", false, false},
		{"Error: unavailable LZO in last group withholds first group", true, true},
	}
	for _, test := range tests {
		input := data
		if test.lzo {
			r, err := file.NewParquetReader(bytes.NewReader(data))
			if err != nil {
				t.Fatal(err)
			}
			r.MetaData().RowGroups[2].Columns[0].MetaData.Codec = 3 // Parquet LZO.
			input = replaceFooter(t, data, r)
		}
		visits := 0
		err := walkParquet(t.Context(), input, schema, parquetRef{rows: 3}, flatLimit, func(*pb.Batch, int, bool) error {
			visits++
			return stop
		})
		if test.wantErr {
			if visits != 0 || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION || !errors.Is(err, errors.ErrPermanent) {
				t.Errorf("%s: visited %d groups; expected permanent unsupported codec, got %v", test.name, visits, err)
			}
		} else if visits != 1 || err != stop {
			t.Errorf("%s: visited %d groups; expected visitor refusal, got %v", test.name, visits, err)
		}
	}
}

// checkBooleanChunkBounds changes only a Boolean footer minimum, leaving the staged pages untouched.
// Missing and one-byte bounds permit delivery; malformed widths must refuse the scan before any group is delivered.
func checkBooleanChunkBounds(t *testing.T, data []byte, schema model.Schema) {
	t.Helper()
	for _, test := range []struct {
		name    string
		min     []byte
		wantErr bool
	}{
		{"Success: absent Boolean minimum", nil, false},
		{"Success: one-byte Boolean minimum", []byte{0}, false},
		{"Error: present empty Boolean minimum", []byte{}, true},
		{"Error: trailing byte in Boolean minimum", []byte{0, 0}, true},
	} {
		r, err := file.NewParquetReader(bytes.NewReader(data))
		if err != nil {
			t.Fatal(err)
		}
		group := r.MetaData().RowGroups[r.NumRowGroups()-1]
		var found bool
		for _, col := range group.Columns {
			if slices.Equal(col.MetaData.PathInSchema, []string{"flag"}) {
				col.MetaData.Statistics.MinValue = test.min
				found = true
				break
			}
		}
		if !found {
			t.Fatal("missing fixture Boolean column", r.Close())
		}
		edited := replaceFooter(t, data, r)
		visited := false
		err = walkParquet(t.Context(), edited, schema, parquetRef{rows: 3}, flatLimit, func(*pb.Batch, int, bool) error {
			visited = true
			return nil
		})
		if (err != nil) != test.wantErr || visited == test.wantErr ||
			test.wantErr && errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA {
			t.Errorf("%s: visited=%t: %v", test.name, visited, err)
		}
	}
}

// footerCut cancels its child context on a scheduled check during synchronous footer inspection.
type footerCut struct {
	context.Context
	cancel context.CancelFunc
	left   int
}

// Err triggers cancellation once, then reports the underlying context error.
func (c *footerCut) Err() error {
	c.left--
	if c.left == 0 {
		c.cancel()
	}
	return c.Context.Err()
}

// checkClaimCancellation interrupts metric binding without column-size claims, so no group summation is involved.
func checkClaimCancellation(t *testing.T, r *file.Reader, df ice.DataFile) {
	t.Helper()
	d, err := ice.NewDataFileBuilder(*ice.UnpartitionedSpec, ice.EntryContentData, df.FilePath(), ice.ParquetFile,
		nil, nil, nil, df.Count(), df.FileSizeBytes())
	if err != nil {
		t.Fatal(err)
	}
	claims := d.NullValueCounts(df.NullValueCounts()).NaNValueCounts(df.NaNValueCounts()).Build()
	for _, at := range []int{1, 2 + r.MetaData().Schema.NumColumns() + len(df.NullValueCounts())} {
		child, cancel := context.WithCancel(t.Context())
		got, err := readColumnClaims(&footerCut{Context: child, cancel: cancel, left: at}, r, claims)
		cancel()
		if !errors.Is(err, context.Canceled) || got.nulls != nil || got.nans != nil {
			t.Errorf("metric binding at check %d returned %+v, %v; want cancellation without claims", at, got, err)
		}
	}
}

// checkSplitCancellation interrupts split validation during the ordering check or while looking for the last group.
func checkSplitCancellation(t *testing.T, data []byte, starts []int64) {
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
	tests := []struct {
		name    string
		splits  []int64
		at      int
		wantErr bool
	}{
		{"Success: final group matches sparse split", starts[2:], 0, false},
		{"Error: canceled before comparing repeated split", []int64{starts[0], starts[1], starts[1]}, 3, true},
		{"Error: canceled before matching final group", starts[2:], 4, true},
	}
	for _, test := range tests {
		child, cancel := context.WithCancel(t.Context())
		err := checkRewriteSplits(&footerCut{Context: child, cancel: cancel, left: test.at}, r, test.splits)
		cancel()
		if (err != nil) != test.wantErr || test.wantErr && err != context.Canceled {
			t.Errorf("%s: got %v, want cancellation=%t", test.name, err, test.wantErr)
		}
	}
}

// checkFooterCancellation interrupts a three-group preflight before a malformed final group and before handoff.
func checkFooterCancellation(t *testing.T, data []byte) {
	t.Helper()
	end := len(data) - 8
	footer := int64(end) - int64(binary.LittleEndian.Uint32(data[end:]))
	for _, test := range []struct {
		name string
		at   int
		bad  bool
	}{
		{"Error: cancel before inspecting final group", 4, true},
		{"Error: cancel before sorting verified chunk extents", 5, false},
		{"Error: cancel before returning a valid footer", 6, false},
	} {
		r, err := file.NewParquetReader(bytes.NewReader(data))
		if err != nil {
			t.Fatal(err)
		}
		if test.bad {
			r.MetaData().RowGroups[2].Ordinal = new(int16(-1))
		}
		child, cancel := context.WithCancel(t.Context())
		err = checkFlatFile(&footerCut{Context: child, cancel: cancel, left: test.at}, r, footer)
		cancel()
		if cerr := r.Close(); cerr != nil || err != context.Canceled {
			t.Fatalf("%s: preflight %v, close %v", test.name, err, cerr)
		}
	}
}

// setFooterField allocates a fresh optional Thrift struct using the pinned field's inferred type.
func setFooterField[T any](p **T) *T {
	*p = new(T)
	return *p
}

// checkChunkNulls changes only chunk statistics in a real three-group file; all page bytes stay fixed.
// Impossible counts or numeric widths anywhere refuse the file, but a plausible wrong NULL count refuses its own group.
func checkChunkNulls(t *testing.T, data []byte, schema model.Schema) {
	t.Helper()
	tests := []struct {
		name               string
		group, col, visits int
		count, distinct    *int64
		rep, def           []int64
		size               *int64
		extremum           string
		raw                []byte
		wantErr            bool
	}{
		{name: "Success: NULL count omitted on an all-NULL chunk", group: 2, visits: 3},
		{name: "Success: explicit zero on a valid string", group: 1, visits: 3, count: new(int64(0))},
		{name: "Error: false NULL on a valid string", group: 1, visits: 1, count: new(int64(1)), wantErr: true},
		{name: "Error: zero on an all-NULL chunk", group: 2, visits: 2, count: new(int64(0)), wantErr: true},
		{name: "Error: negative count in last group", group: 2, count: new(int64(-1)), wantErr: true},
		{name: "Error: count exceeds last group's row count", group: 2, count: new(int64(2)), wantErr: true},
		{name: "Success: one distinct value in a one-row group", group: 1, distinct: new(int64(1)), visits: 3},
		{name: "Success: zero distinct values for all NULLs", group: 2, distinct: new(int64(0)), visits: 3},
		{name: "Error: negative distinct count", group: 2, distinct: new(int64(-1)), wantErr: true},
		{name: "Success: string minimum may be empty", group: 1, extremum: "min_value", raw: []byte{}, visits: 3},
		{name: "Error: short INT64 minimum in last group", group: 2, col: 4, extremum: "min_value", raw: []byte{1}, wantErr: true},
		{name: "Error: empty INT32 maximum is not omitted", group: 2, col: 3, extremum: "max_value", raw: []byte{}, wantErr: true},
		{name: "Error: oversized legacy INT32 minimum", group: 2, col: 3, extremum: "min", raw: make([]byte, 5), wantErr: true},
		{name: "Error: truncated legacy INT64 maximum", group: 2, col: 4, extremum: "max", raw: make([]byte, 7), wantErr: true},
		{name: "Error: distinct count fits file but exceeds group", group: 2, distinct: new(int64(2)), wantErr: true},
		{name: "Error: required physical string claims a NULL", group: 2, col: 1, count: new(int64(1)), wantErr: true},
		{name: "Success: levels alone describe an all-NULL group", group: 2, visits: 3, rep: []int64{1}, def: []int64{1, 0}},
		{name: "Success: required column has only level zero", group: 2, col: 1, visits: 3, count: new(int64(0)), def: []int64{1}},
		{name: "Success: empty histograms make no count claim", group: 2, visits: 3, rep: []int64{}, def: []int64{}},
		{name: "Error: level claim disagrees with decoded group", group: 2, visits: 2, def: []int64{0, 1}, wantErr: true},
		{name: "Error: explicit NULL count contradicts levels", group: 2, count: new(int64(1)), def: []int64{0, 1}, wantErr: true},
		{name: "Error: flat repetition count misses a row", group: 2, rep: []int64{0}, wantErr: true},
		{name: "Error: required field has a second level", group: 2, col: 1, def: []int64{1, 0}, wantErr: true},
		{name: "Error: definition counts cannot cancel", group: 2, def: []int64{-1, 2}, wantErr: true},
		{name: "Success: five UTF-8 bytes in optional string", group: 1, visits: 3, size: new(int64(5))},
		{name: "Success: NULL contributes no bytes", group: 2, visits: 3, size: new(int64(0))},
		{name: "Error: positive bytes contradict all-NULL histogram", group: 2, def: []int64{1, 0}, size: new(int64(1)), wantErr: true},
		{name: "Error: positive bytes contradict explicit NULL count", group: 2, count: new(int64(1)), size: new(int64(1)), wantErr: true},
		{name: "Error: undersized string", group: 1, visits: 1, size: new(int64(4)), wantErr: true},
		{name: "Error: oversized string", group: 1, visits: 1, size: new(int64(6)), wantErr: true},
		{name: "Error: negative size", group: 2, size: new(int64(-1)), wantErr: true},
		{name: "Error: byte count on integer even when zero", group: 2, col: 4, size: new(int64(0)), wantErr: true},
	}
	for _, test := range tests {
		r, err := file.NewParquetReader(bytes.NewReader(data))
		if err != nil {
			t.Fatal(err)
		}
		meta := r.MetaData()
		col := meta.RowGroups[test.group].Columns[test.col].MetaData
		stat := col.Statistics
		if stat == nil {
			t.Fatal("fixture lacks column chunk statistics")
		}
		stat.NullCount = test.count
		stat.DistinctCount = test.distinct
		switch test.extremum {
		case "min_value":
			stat.MinValue = test.raw
		case "max_value":
			stat.MaxValue = test.raw
		case "min":
			stat.Min = test.raw
		case "max":
			stat.Max = test.raw
		}
		if test.rep != nil || test.def != nil || test.size != nil {
			s := setFooterField(&col.SizeStatistics)
			s.RepetitionLevelHistogram, s.DefinitionLevelHistogram = test.rep, test.def
			s.UnencodedByteArrayDataBytes = test.size
		}
		edited := replaceFooter(t, data, r)
		seen := 0
		err = walkParquet(t.Context(), edited, schema, parquetRef{rows: 3}, flatLimit, func(*pb.Batch, int, bool) error {
			seen++
			return nil
		})
		if seen != test.visits || (err != nil) != test.wantErr || test.wantErr && errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA {
			t.Fatalf("%s: delivered %d groups: %v", test.name, seen, err)
		}
	}
}

// checkReorderedSplits keeps all physical pages in place but permutes the logical groups in the footer.
// A sparse, physically ordered set of splits must still verify, without changing the order of decoded rows.
func checkReorderedSplits(t *testing.T, data []byte, schema model.Schema, starts []int64, original []*pb.Row) {
	t.Helper()
	r, err := file.NewParquetReader(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	groups := r.MetaData().RowGroups
	slices.Reverse(groups)
	for i, g := range groups {
		g.Ordinal = new(int16(i))
	}
	reversed := replaceFooter(t, data, r)
	df, err := ice.NewDataFileBuilder(*ice.UnpartitionedSpec, ice.EntryContentData, "groups", ice.ParquetFile, nil, nil, nil, 3, int64(len(reversed)))
	if err != nil {
		t.Fatal(err)
	}
	df.SplitOffsets([]int64{starts[0], starts[2]})
	var rows []*pb.Row
	err = walkParquet(t.Context(), reversed, schema, parquetRef{rows: 3, descriptor: df.Build()}, flatLimit, func(b *pb.Batch, _ int, _ bool) error {
		rows = append(rows, b.Rows...)
		return nil
	})
	slices.Reverse(rows)
	if err != nil || !slices.EqualFunc(rows, original, (*pb.Row).EqualVT) {
		t.Fatalf("reordered groups with sparse splits: got %d rows, error %v", len(rows), err)
	}
}

// replaceFooter serializes the edited metadata, closes its reader, and retains the original physical pages verbatim.
func replaceFooter(t *testing.T, data []byte, r *file.Reader) []byte {
	t.Helper()
	footer, err := r.MetaData().Serialize(t.Context())
	if err := errors.Join(err, r.Close()); err != nil {
		t.Fatal(err)
	}
	end := len(data) - 8
	pages := data[:end-int(binary.LittleEndian.Uint32(data[end:]))]
	edited := append(bytes.Clone(pages), footer...)
	return append(binary.LittleEndian.AppendUint32(edited, uint32(len(footer))), "PAR1"...)
}

// checkGroupClaims walks NULL, text, NULL with various file claims. An impossible NULL total refuses the first
// contradictory group. Claims impossible for the physical type or requiredness, and invalid split offsets,
// must fail before the first visitor call.
func checkGroupClaims(t *testing.T, data []byte, schema model.Schema, starts []int64) {
	t.Helper()
	tests := []struct {
		name    string
		count   int64
		nullID  int
		nans    map[int]int64
		visits  int
		splits  []int64
		wantErr pb.ErrorKind
	}{
		{"Success: both NULLs accounted for", 2, 2, nil, 3, nil, 0},
		{"Success: zero NULLs on required string and zero NaNs on long", 0, 1, map[int]int64{5: 0}, 3, nil, 0},
		{"Error: one NULL on required string", 1, 1, nil, 0, nil, pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA},
		{"Error: one NaN on long", 2, 2, map[int]int64{5: 1}, 0, nil, pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA},
		{"Success: all three physical group starts", 2, 2, nil, 3, starts, 0},
		{"Success: only the last group named", 2, 2, nil, 3, starts[2:], 0},
		{"Error: offset inside middle group", 2, 2, nil, 0, []int64{starts[0], starts[1] + 1}, pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{"Error: duplicate split inside the file", 2, 2, nil, 0, []int64{starts[0], starts[0]}, pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{"Error: first NULL exceeds the count", 0, 2, nil, 0, nil, pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA},
		{"Error: second group leaves too few rows", 3, 2, nil, 1, nil, pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA},
	}
	for _, test := range tests {
		df, err := ice.NewDataFileBuilder(*ice.UnpartitionedSpec, ice.EntryContentData, "groups", ice.ParquetFile, nil, nil, nil, 3, int64(len(data)))
		if err != nil {
			t.Fatal(err)
		}
		df.NullValueCounts(map[int]int64{test.nullID: test.count}).NaNValueCounts(test.nans).SplitOffsets(test.splits)
		visits := 0
		err = walkParquet(t.Context(), data, schema, parquetRef{rows: 3, descriptor: df.Build()}, flatLimit, func(*pb.Batch, int, bool) error {
			visits++
			return nil
		})
		if visits != test.visits || (err == nil) != (test.wantErr == 0) || err != nil && errors.Details(err).GetKind() != test.wantErr {
			t.Fatalf("%s: delivered %d groups, got %v", test.name, visits, err)
		}
	}
}

// checkGroupBudget lends a three-group file only the encoded row bytes remaining in a scan. A visitor can see
// complete groups that fit, while a materializing caller gets nothing unless the entire file fits.
// Materialization checks the whole file's minimum encoded size before its GET. A page-dependent fault in the
// next group is observed only when enough budget remains to start decoding it.
func checkGroupBudget(t *testing.T, data []byte, schema model.Schema, image *pb.Batch) {
	t.Helper()
	p := flatScanPlan{layout: FlatLayout{schema: schema, column: -1}, columns: image.Schema, minRow: minimumRowBytes(schema.Wire().Fields)}
	f := parquetRef{size: int64(len(data)), rows: 3}
	read := func(context.Context, string, catalog.ObjectRole, int64) ([]byte, error) { return data, nil }
	rowBytes := func(n int) int { return (&pb.Batch{Rows: image.Rows[:n]}).SizeVT() }
	tests := []struct {
		name         string
		room, visits int
		wantErr      bool
	}{
		{"Success: all rows fit without charging the schema again", rowBytes(3), 3, false},
		{"Error: no row bytes remain", 0, 0, true},
		{"Error: exactly one group fits", rowBytes(1), 1, true},
		{"Error: last group exceeds remaining bytes by one", rowBytes(3) - 1, 2, true},
	}
	for _, test := range tests {
		visits := 0
		err := p.walkFile(t.Context(), read, f, test.room, func(b *pb.Batch, rowBytes int, _ bool) error {
			raw, err := (&pb.Batch{Rows: b.Rows}).MarshalVT()
			if err != nil || len(raw) != rowBytes {
				t.Fatalf("%s: group %d charged %d, encoded %d: %v", test.name, visits, rowBytes, len(raw), err)
			}
			visits++
			return nil
		})
		got, used, materialized := p.readFile(t.Context(), read, f, test.room)
		if test.wantErr && used != 0 || !test.wantErr && used != rowBytes(3) {
			t.Errorf("%s: materialized row charge %d", test.name, used)
		}
		if visits != test.visits || (err != nil) != test.wantErr || (materialized != nil) != test.wantErr ||
			test.wantErr && (got != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED ||
				errors.Details(materialized).GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED) ||
			!test.wantErr && !image.EqualVT(got) {
			t.Errorf("%s: visited %d, walk %v, materialization %v", test.name, visits, err, materialized)
		}
	}
	lower := p.minRow * int(f.rows)
	for _, test := range []struct {
		name        string
		room, reads int
	}{
		{"Error: below minimum file size refuses before GET", lower - 1, 0},
		{"Error: minimum size admits GET but not the actual values", lower, 1},
	} {
		reads := 0
		got, _, err := p.readFile(t.Context(), func(context.Context, string, catalog.ObjectRole, int64) ([]byte, error) {
			reads++
			return data, nil
		}, f, test.room)
		if got != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED || reads != test.reads {
			t.Errorf("%s: reads %d, batch present %t, error %v", test.name, reads, got != nil, err)
		}
	}
	r, err := file.NewParquetReader(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	stat := setFooterField(&r.MetaData().RowGroups[1].Columns[0].MetaData.SizeStatistics)
	stat.UnencodedByteArrayDataBytes = new(int64(4)) // The group's single string occupies five bytes.
	edited := replaceFooter(t, data, r)
	for _, test := range []struct {
		name string
		room int
		want pb.ErrorKind
	}{
		{"Error: exhausted budget stops before the next group's values", rowBytes(1), pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{"Error: one byte left cannot admit a projected row for decoding", rowBytes(1) + 1, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{"Error: remaining budget exposes the next group's invalid byte count", rowBytes(3), pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA},
	} {
		visits := 0
		err := walkParquet(t.Context(), edited, schema, f, test.room, func(*pb.Batch, int, bool) error { visits++; return nil })
		if visits != 1 || err == nil || errors.Details(err).GetKind() != test.want {
			t.Errorf("%s: delivered %d groups: %v", test.name, visits, err)
		}
	}
}

// TestReadParquetRowMinimum checks that the materializer refuses an impossible required row before the data GET,
// without charging optional fixed-width fields for values that may be NULL.
func TestReadParquetRowMinimum(t *testing.T) {
	t.Parallel()
	cells := []*pb.Scalar{
		{Type: &pb.DataType{Kind: &pb.DataType_FixedBytes{FixedBytes: 128}}, Value: &pb.Scalar_Binary{Binary: make([]byte, 128)}},
		{Type: joinMetricType(pb.PrimitiveType_PRIMITIVE_TYPE_UUID), Value: &pb.Scalar_Uuid{Uuid: make([]byte, 16)}},
		{Type: joinMetricType(pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT32), Value: &pb.Scalar_Float32Bits{}},
		{Type: joinMetricType(pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64), Value: &pb.Scalar_Float64Bits{}},
		{Type: &pb.DataType{Kind: &pb.DataType_Decimal{Decimal: &pb.DecimalType{Precision: 10}}}, Value: &pb.Scalar_Decimal{Decimal: "0"}},
	}
	stopped := errors.New("stop at the admitted data GET")
	for _, test := range []struct {
		name     string
		required bool
		short    int
		wantGET  bool
	}{
		{"Error: one byte short of required payloads", true, 1, false},
		{"Success: minimum non-NULL payloads admit GET", true, 0, true},
		{"Success: typed NULLs suffice for optional fields", false, 0, true},
	} {
		var fields []*pb.Field
		row := &pb.Row{}
		for _, cell := range cells {
			fields = append(fields, &pb.Field{Type: cell.Type, Required: test.required})
			if !test.required {
				cell = &pb.Scalar{Type: cell.Type, Value: &pb.Scalar_Null{Null: &pb.Null{}}}
			}
			row.Values = append(row.Values, cell)
		}
		encoded, err := (&pb.Batch{Rows: []*pb.Row{row}}).MarshalVT()
		if err != nil {
			t.Fatal(err)
		}
		plan := flatScanPlan{minRow: minimumRowBytes(fields)}
		calls := 0
		got, _, err := plan.readFile(t.Context(), func(context.Context, string, catalog.ObjectRole, int64) ([]byte, error) {
			calls++
			return nil, stopped
		}, parquetRef{rows: 1}, len(encoded)-test.short)
		if got != nil || test.wantGET && (calls != 1 || err != stopped) ||
			!test.wantGET && (calls != 0 || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED) {
			t.Errorf("%s: reads %d, batch present %t, error %v", test.name, calls, got != nil, err)
		}
	}
}

// checkGroupDemand declares the first two groups' partition as the entire file's. A walk can expose those
// groups, never the mismatched third. Refusal by the first consumer stops before the later partition fault.
func checkGroupDemand(t *testing.T, data []byte, schema model.Schema, columns *pb.ResultSchema) {
	t.Helper()
	ctx := t.Context()
	p := flatScanPlan{layout: FlatLayout{schema: schema, column: 4}, columns: columns, minRow: minimumRowBytes(schema.Wire().Fields)}
	f := parquetRef{size: int64(len(data)), rows: 3, long: 4294967300}
	read := func(context.Context, string, catalog.ObjectRole, int64) ([]byte, error) { return data, nil }
	refused := errors.New("stop after first group")
	tests := []struct {
		name        string
		rows        int64
		stop        bool
		wantVisited int
	}{
		{"Error: wrong manifest count before first group", 2, false, 0},
		{"Error: visitor stops before later partition mismatch", 3, true, 1},
		{"Error: late partition mismatch after two valid groups", 3, false, 2},
	}
	for _, test := range tests {
		f.rows = test.rows
		visits := 0
		err := p.walkFile(ctx, read, f, flatLimit, func(b *pb.Batch, _ int, last bool) error {
			visits++
			if last || len(b.Rows) != 1 || b.Rows[0].Values[4].GetInteger() != f.long {
				t.Fatal(test.name, "unexpected group", b)
			}
			if test.stop {
				return refused
			}
			return nil
		})
		if visits != test.wantVisited || test.stop && err != refused ||
			!test.stop && errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA {
			t.Fatal(test.name, visits, err)
		}
	}
	if b, used, err := p.readFile(ctx, read, f, flatLimit); b != nil || used != 0 || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA {
		t.Fatal("materialized read returned a partial partition", err)
	}
}
