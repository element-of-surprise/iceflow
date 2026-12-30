package tableio

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	iceberg "github.com/apache/iceberg-go"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/disk"
	"github.com/element-of-surprise/iceflow/service/internal/staging"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
	"github.com/gostdlib/base/values/sizes"
	"google.golang.org/protobuf/proto"
)

// BenchmarkReadParquetGroups decodes five projected fields from a staged file. Timed work includes opening the
// in-memory Parquet file and checking each group's encoded row charge, but not staging or freezing another batch.
func BenchmarkReadParquetGroups(b *testing.B) {
	a := stageFixture(b)
	image := a.batch.Wire()
	for len(image.Rows) < 256 {
		image.Rows = append(image.Rows, image.Rows[0])
	}
	var err error
	a.batch, err = model.FreezeBatch(b.Context(), image)
	if err != nil {
		b.Fatal(err)
	}
	f, err := stageParquet(b.Context(), a)
	if err != nil {
		b.Fatal(err)
	}
	data := stagedBytes(b, f)
	b.ReportAllocs()
	for b.Loop() {
		n := 0
		err := walkParquet(b.Context(), data, a.schema, parquetRef{rows: 256}, flatLimit, func(group *pb.Batch, _ int, _ bool) error {
			n += len(group.Rows)
			return nil
		})
		if err != nil || n != 256 {
			b.Fatal(n, err)
		}
	}
}

// BenchmarkReadParquetDecimal measures converting short and wide stored coefficients to wire scalars without file I/O.
func BenchmarkReadParquetDecimal(b *testing.B) {
	d := &arrow.Decimal128Type{Precision: 38, Scale: 9}
	builder := array.NewRecordBuilder(memory.DefaultAllocator, arrow.NewSchema([]arrow.Field{{Name: "amount", Type: d}}, nil))
	builder.Field(0).(*array.Decimal128Builder).Append(decimal128.FromI64(-9007199254740993))
	builder.Field(0).(*array.Decimal128Builder).Append(decimal128.New(-1_000_000_000_000_000_000, 1))
	rec := builder.NewRecordBatch()
	builder.Release()
	defer rec.Release()
	f := &pb.Field{Id: 1, Name: "amount", Type: &pb.DataType{Kind: &pb.DataType_Decimal{Decimal: &pb.DecimalType{Precision: 38, Scale: 9}}}}
	for i, name := range []string{"short", "wide"} {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := flatCell(b.Context(), rec, 0, i, f); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// TestReadParquetDecimalPrecision checks exact text on both sides of the int64 range and the stored precision limit.
func TestReadParquetDecimalPrecision(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name      string
		precision int32
		value     decimal128.Num
		want      string
		wantErr   bool
	}{
		{"Success: negative boundary", 2, decimal128.FromI64(-99), "-99", false},
		{"Success: largest int64", 19, decimal128.FromI64(1<<63 - 1), "9223372036854775807", false},
		{"Success: smallest int64", 19, decimal128.FromI64(-1 << 63), "-9223372036854775808", false},
		{"Success: just above int64", 19, decimal128.New(0, 1<<63), "9223372036854775808", false},
		{"Success: just below int64", 19, decimal128.New(-1, 1<<63-1), "-9223372036854775809", false},
		{"Error: low bits alone fit stored precision", 2, decimal128.New(1, 0), "", true},
		{"Error: positive exceeds annotation", 2, decimal128.FromI64(100), "", true},
		{"Error: negative exceeds annotation", 2, decimal128.FromI64(-100), "", true},
		{"Error: minimum signed 128-bit integer exceeds 38 digits", 38, decimal128.New(-1<<63, 0), "", true},
	} {
		d := &arrow.Decimal128Type{Precision: test.precision}
		builder := array.NewRecordBuilder(memory.DefaultAllocator, arrow.NewSchema([]arrow.Field{{Name: "amount", Type: d}}, nil))
		builder.Field(0).(*array.Decimal128Builder).Append(test.value)
		rec := builder.NewRecordBatch()
		builder.Release()
		// A wider selected type must not make an invalid stored coefficient readable.
		typ := &pb.DataType{Kind: &pb.DataType_Decimal{Decimal: &pb.DecimalType{Precision: 38}}}
		cell, err := flatCell(t.Context(), rec, 0, 0, &pb.Field{Id: 1, Name: "amount", Type: typ})
		rec.Release()
		// An invalid stored coefficient is corruption, not an operator's malformed input.
		if test.wantErr {
			if cell != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA {
				t.Fatal(test.name, cell, err)
			}
		} else if err != nil || cell.GetDecimal() != test.want {
			t.Fatal(test.name, cell, err)
		}
	}
}

// TestFlatUserFieldID exercises the Iceberg user/metadata boundary on proposed schemas, real staged files and
// metadata projection. A field ID is not a column position; even the largest allowed ID must survive unchanged.
func TestFlatUserFieldID(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	fixture := stageFixture(t)
	tests := []struct {
		name    string
		id      int32
		typ     iceberg.Type
		wantErr bool
	}{
		{"Success: last user field ID", iceberg.MaxStructFieldID, iceberg.Int64Type{}, false},
		{"Error: first reserved Iceberg field ID", iceberg.MaxStructFieldID + 1, iceberg.Int64Type{}, true},
		{"Error: reserved metadata field with float type", iceberg.MaxStructFieldID + 1, iceberg.Float32Type{}, true},
	}
	for _, test := range tests {
		a := fixture
		s := a.schema.Wire()
		s.Fields[4].Id = test.id
		var err error
		a.schema, err = model.FreezeSchema(ctx, s)
		projected, readErr := projectSchema(ctx, iceberg.NewSchema(0, iceberg.NestedField{
			ID: int(test.id), Name: "wide", Type: test.typ,
		}))
		if test.wantErr {
			// Refuse an invalid user declaration before staging; the same invalid ID in stored metadata is corruption.
			if errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT || a.schema.Wire() != nil ||
				errors.Details(readErr).GetKind() != pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA || projected.Wire() != nil {
				t.Fatalf("%s: freeze %v, project %v", test.name, err, readErr)
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		a.ids = immutable.NewSlice([]int32{test.id, 3, 1, 4, 2})
		validateErr := new(Manager).ValidateSchema(ctx, a.schema)
		f, stageErr := stageParquet(ctx, a)
		if validateErr != nil || stageErr != nil || readErr != nil || projected.Wire().Fields[0].Id != test.id {
			t.Fatalf("%s: validate %v, stage %v, project %v", test.name, validateErr, stageErr, readErr)
		}
		data := stagedBytes(t, f)
		batch, err := readParquet(ctx, data, a.schema)
		if err != nil || batch.Wire().Rows[0].Values[4].GetInteger() != 4294967300 {
			t.Fatalf("%s: failed to read the maximum-ID field: %v", test.name, err)
		}
		reader, err := file.NewParquetReader(bytes.NewReader(data))
		if err != nil {
			t.Fatal(err)
		}
		id := reader.MetaData().Schema.Column(4).SchemaNode().FieldID()
		if err := errors.Join(reader.Close(), f.file.Close(ctx)); err != nil || id != test.id {
			t.Fatalf("%s: staged field ID %d, close %v", test.name, id, err)
		}
	}
}

// TestValidateSchema distinguishes a malformed declaration from unsupported mappings and fixed profile limits.
func TestValidateSchema(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		count  int
		doc    string
		kind   pb.PrimitiveType
		fixed  uint32
		cancel bool
		want   pb.ErrorKind
	}{
		{name: "Success: maximum flat width", count: 64, kind: pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN},
		{name: "Error: missing declaration", want: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{name: "Success: largest fixed binary width", count: 1, fixed: flatFixedWidth},
		{name: "Error: fixed binary exceeds width limit", count: 1, fixed: flatFixedWidth + 1, want: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{name: "Error: width exceeds fixed profile", count: 65, kind: pb.PrimitiveType_PRIMITIVE_TYPE_INT32, want: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{name: "Error: encoded schema exceeds fixed profile", count: 1, kind: pb.PrimitiveType_PRIMITIVE_TYPE_STRING, doc: strings.Repeat("x", 4*sizes.MiB), want: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{name: "Error: canceled before validation", cancel: true},
	}
	for _, test := range tests {
		ctx, cancel := context.WithCancel(t.Context())
		var s model.Schema
		if test.count > 0 {
			wire := &pb.Schema{}
			for i := range test.count {
				typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: test.kind}}
				if test.fixed != 0 {
					typ.Kind = &pb.DataType_FixedBytes{FixedBytes: test.fixed}
				}
				wire.Fields = append(wire.Fields, &pb.Field{Id: int32(i + 1), Name: fmt.Sprint(i), Documentation: test.doc,
					Type: typ})
			}
			var err error
			if s, err = model.FreezeSchema(ctx, wire); err != nil {
				t.Fatal(err)
			}
		}
		if test.cancel {
			cancel()
		}
		err := new(Manager).ValidateSchema(ctx, s)
		cancel()
		// Callers stop retrying an unchanged declaration; cancellation belongs to the caller, not to the schema.
		switch {
		case test.cancel && err != context.Canceled:
			t.Fatalf("%s: %v", test.name, err)
		case !test.cancel && test.want != 0 && (!errors.Is(err, errors.ErrPermanent) || errors.Details(err).GetKind() != test.want):
			t.Fatalf("%s: %v", test.name, err)
		case !test.cancel && test.want == 0 && err != nil:
			t.Fatalf("%s: %v", test.name, err)
		}
	}
}

// TestReadParquetChunkExtent changes real footer descriptors, not their pages. A data-page offset must lie
// within its own chunk and distinct from its dictionary, no two chunks can claim the same bytes and group
// sizes must agree with the chunks. Optional page indexes need complete in-file extents disjoint from data.
// Schema order need not be physical order. Optional group ordinal and offset cannot contradict its footer
// position or its first physical page. Sorting columns must identify physical leaves, regardless of
// direction or NULL ordering. Bloom filter starts and declared extents must not alias page bytes. Declared page
// counts must fit both chunk byte totals, data pages must fit after their first offset and a declared dictionary
// must have an offset and cannot repeat. Positive RLE, delta and byte-stream split data page counts must agree with
// the column's physical type.
func TestReadParquetChunkExtent(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f, err := stageParquet(ctx, stageFixture(t))
	if err != nil {
		t.Fatal(err)
	}
	data := stagedBytes(t, f)
	if err := f.file.Close(ctx); err != nil {
		t.Fatal(err)
	}
	end := len(data) - 8
	footer := int64(end) - int64(binary.LittleEndian.Uint32(data[end:]))
	withoutDictionary := func(count int32) func(*file.Reader) {
		return func(r *file.Reader) {
			m := r.MetaData().RowGroups[0].Columns[0].MetaData
			if m.DictionaryPageOffset != nil {
				m.DataPageOffset = *m.DictionaryPageOffset
				m.DictionaryPageOffset = nil
			}
			m.EncodingStats = m.EncodingStats[:1]
			m.EncodingStats[0].PageType, m.EncodingStats[0].Count = file.PageTypeDictionaryPage, count
		}
	}
	dictionaryData := func(legacy bool, count int32) func(*file.Reader) {
		return func(r *file.Reader) {
			withoutDictionary(count)(r)
			stat := r.MetaData().RowGroups[0].Columns[0].MetaData.EncodingStats[0]
			stat.PageType, stat.Encoding = file.PageTypeDataPageV2, 8 // RLE_DICTIONARY.
			if legacy {
				stat.PageType, stat.Encoding = file.PageTypeDataPage, 2 // PLAIN_DICTIONARY.
			}
		}
	}
	dictionaryValues := func(indices bool, count int32) func(*file.Reader) {
		return func(r *file.Reader) {
			m := r.MetaData().RowGroups[0].Columns[0].MetaData
			if m.DictionaryPageOffset == nil {
				m.DictionaryPageOffset = new(m.DataPageOffset)
				m.DataPageOffset++
			}
			m.EncodingStats = m.EncodingStats[:1]
			stat := m.EncodingStats[0]
			stat.PageType, stat.Encoding, stat.Count = file.PageTypeDictionaryPage, 2, count // PLAIN_DICTIONARY.
			if indices {
				stat.Encoding = 8 // RLE_DICTIONARY encodes data-page indices, not dictionary values.
			}
			m.Encodings = append(m.Encodings, stat.Encoding)
		}
	}
	dictionaryInventory := func(encoding string) func(*file.Reader) {
		return func(r *file.Reader) {
			dictionaryValues(false, 1)(r)
			m := r.MetaData().RowGroups[0].Columns[0].MetaData
			m.EncodingStats = nil
			m.Encodings = m.Encodings[:1]
			if err := m.Encodings[0].UnmarshalText([]byte(encoding)); err != nil {
				t.Fatal(err)
			}
		}
	}
	encodedData := func(physical parquet.Type, encoding string, count int32) func(*file.Reader) {
		return func(r *file.Reader) {
			for j, column := range r.MetaData().RowGroups[0].Columns {
				if r.MetaData().Schema.Column(j).PhysicalType() != physical {
					continue
				}
				m := column.MetaData
				m.EncodingStats = m.EncodingStats[:1]
				stat := m.EncodingStats[0]
				stat.PageType, stat.Count = file.PageTypeDataPageV2, count
				if err := stat.Encoding.UnmarshalText([]byte(encoding)); err != nil {
					t.Fatal(err)
				}
				m.Encodings = append(m.Encodings, stat.Encoding)
				return
			}
			t.Fatal("missing physical column for page encoding fixture", physical)
		}
	}
	tests := []struct {
		name    string
		edit    func(*file.Reader)
		wantErr bool
	}{
		{"Success: compressed group size omitted", func(r *file.Reader) {
			r.MetaData().RowGroups[0].TotalCompressedSize = nil
		}, false},
		{"Success: page encoding counts omitted", func(r *file.Reader) {
			r.MetaData().RowGroups[0].Columns[0].MetaData.EncodingStats = nil
		}, false},
		{"Error: a nonempty data chunk lists no encoding even without page statistics", func(r *file.Reader) {
			m := r.MetaData().RowGroups[0].Columns[0].MetaData
			m.Encodings, m.EncodingStats = m.Encodings[:0], nil
		}, true},
		{"Error: positive data page count for an unlisted encoding", func(r *file.Reader) {
			m := r.MetaData().RowGroups[0].Columns[0].MetaData
			m.EncodingStats = m.EncodingStats[:1]
			stat := m.EncodingStats[0]
			stat.PageType, stat.Encoding, stat.Count = file.PageTypeDataPage, 0, 1 // PLAIN.
			m.Encodings = m.Encodings[:1]
			m.Encodings[0] = 3 // RLE alone cannot account for the declared PLAIN page.
		}, true},
		{"Success: zero dictionary pages without an offset", withoutDictionary(0), false},
		{"Error: RLE data values on a physical integer", encodedData(parquet.Types.Int64, "RLE", 1), true},
		{"Success: zero RLE data pages on a physical integer", encodedData(parquet.Types.Int64, "RLE", 0), false},
		{"Success: delta-packed physical INT32", encodedData(parquet.Types.Int32, "DELTA_BINARY_PACKED", 1), false},
		{"Success: delta lengths on a physical byte array", encodedData(parquet.Types.ByteArray, "DELTA_LENGTH_BYTE_ARRAY", 1), false},
		{"Success: zero delta lengths make no encoding claim", encodedData(parquet.Types.Int64, "DELTA_LENGTH_BYTE_ARRAY", 0), false},
		{"Error: delta packing on a byte array", encodedData(parquet.Types.ByteArray, "DELTA_BINARY_PACKED", 1), true},
		{"Error: delta lengths on physical INT64", encodedData(parquet.Types.Int64, "DELTA_LENGTH_BYTE_ARRAY", 1), true},
		{"Success: delta prefixes on a byte array", encodedData(parquet.Types.ByteArray, "DELTA_BYTE_ARRAY", 1), false},
		{"Error: delta prefixes on physical INT32", encodedData(parquet.Types.Int32, "DELTA_BYTE_ARRAY", 1), true},
		{"Success: split byte streams on physical INT64", encodedData(parquet.Types.Int64, "BYTE_STREAM_SPLIT", 1), false},
		{"Error: split byte streams on a variable byte array", encodedData(parquet.Types.ByteArray, "BYTE_STREAM_SPLIT", 1), true},
		{"Success: zero split pages make no encoding claim", encodedData(parquet.Types.ByteArray, "BYTE_STREAM_SPLIT", 0), false},
		{"Success: legacy plain dictionary values", dictionaryValues(false, 1), false},
		{"Success: legacy dictionary value encoding without page statistics", dictionaryInventory("PLAIN_DICTIONARY"), false},
		{"Error: dictionary offset but only index encoding without page statistics", dictionaryInventory("RLE_DICTIONARY"), true},
		{"Success: zero pages claim dictionary indices as values", dictionaryValues(true, 0), false},
		{"Error: dictionary values declared as indices even when encoding is listed", dictionaryValues(true, 1), true},
		{"Error: positive dictionary page count without an offset", withoutDictionary(1), true},
		{"Success: zero dictionary-encoded data pages without a dictionary", dictionaryData(false, 0), false},
		{"Error: legacy dictionary-encoded data without a dictionary", dictionaryData(true, 1), true},
		{"Error: dictionary-encoded V2 data without a dictionary", dictionaryData(false, 1), true},
		{"Error: negative page encoding count", func(r *file.Reader) {
			m := r.MetaData().RowGroups[0].Columns[0].MetaData
			m.EncodingStats[0].Count = -1
		}, true},
		{"Error: combined page counts exceed the bytes in the chunk", func(r *file.Reader) {
			m := r.MetaData().RowGroups[0].Columns[0].MetaData
			m.EncodingStats = append(m.EncodingStats[:1], m.EncodingStats[0])
			m.EncodingStats[0].PageType = file.PageTypeDataPage
			m.EncodingStats[0].Count = int32(m.TotalCompressedSize)/2 + 1
		}, true},
		{"Error: one encoding claims two dictionary pages", func(r *file.Reader) {
			m := r.MetaData().RowGroups[0].Columns[0].MetaData
			m.EncodingStats = m.EncodingStats[:1]
			m.EncodingStats[0].PageType, m.EncodingStats[0].Count = file.PageTypeDictionaryPage, 2
		}, true},
		{"Error: data pages cannot use bytes preceding their first offset", func(r *file.Reader) {
			m := r.MetaData().RowGroups[0].Columns[0].MetaData
			if m.DictionaryPageOffset == nil {
				m.DictionaryPageOffset = new(m.DataPageOffset)
			}
			m.DataPageOffset = *m.DictionaryPageOffset + m.TotalCompressedSize - 1
			first := m.EncodingStats[0]
			first.PageType, first.Count = file.PageTypeDataPage, 1
			second := *first
			second.PageType = file.PageTypeDataPageV2
			m.EncodingStats = append(m.EncodingStats[:1], &second)
		}, true},
		{"Error: compressed chunk cannot fit declared page headers after decompression", func(r *file.Reader) {
			g := r.MetaData().RowGroups[0]
			m := g.Columns[0].MetaData
			m.Codec = 1 // Parquet SNAPPY; compressed and uncompressed sizes can differ.
			g.TotalByteSize -= m.TotalUncompressedSize - 1
			m.TotalUncompressedSize = 1
			m.EncodingStats = m.EncodingStats[:1]
			m.EncodingStats[0].PageType, m.EncodingStats[0].Count = file.PageTypeDataPage, 2
		}, true},
		{"Error: two encoding records each claim one dictionary page", func(r *file.Reader) {
			m := r.MetaData().RowGroups[0].Columns[0].MetaData
			m.EncodingStats[0].PageType, m.EncodingStats[0].Count = file.PageTypeDictionaryPage, 1
			m.EncodingStats = append(m.EncodingStats[:1], m.EncodingStats[0])
		}, true},
		{"Error: local column lacks required chunk metadata", func(r *file.Reader) {
			r.MetaData().RowGroups[0].Columns[0].MetaData = nil
		}, true},
		{"Success: group ordinal omitted", func(r *file.Reader) {
			r.MetaData().RowGroups[0].Ordinal = nil
		}, false},
		{"Success: sorting keys in a different order than the schema", func(r *file.Reader) {
			r.MetaData().RowGroups[0].SortingColumns = []*parquet.SortingColumn{{ColumnIdx: 1, Descending: true}, {ColumnIdx: 0, NullsFirst: true}}
		}, false},
		{"Error: sorting key beyond the last physical leaf", func(r *file.Reader) {
			g := r.MetaData().RowGroups[0]
			g.SortingColumns = []*parquet.SortingColumn{{ColumnIdx: int32(len(g.Columns))}}
		}, true},
		{"Error: negative sorting key position", func(r *file.Reader) {
			r.MetaData().RowGroups[0].SortingColumns = []*parquet.SortingColumn{{ColumnIdx: -1}}
		}, true},
		{"Success: group file offset omitted", func(r *file.Reader) {
			r.MetaData().RowGroups[0].FileOffset = nil
		}, false},
		{"Error: group offset points into the first page", func(r *file.Reader) {
			g := r.MetaData().RowGroups[0]
			g.FileOffset = new(g.GetFileOffset() + 1)
		}, true},
		{"Error: group claims a different footer position", func(r *file.Reader) {
			r.MetaData().RowGroups[0].Ordinal = new(int16(1))
		}, true},
		{"Error: offset index lacks its length", func(r *file.Reader) {
			c := r.MetaData().RowGroups[0].Columns[0]
			c.OffsetIndexOffset, c.OffsetIndexLength = new(int64(4)), nil
		}, true},
		{"Error: column index lacks its offset", func(r *file.Reader) {
			c := r.MetaData().RowGroups[0].Columns[0]
			c.ColumnIndexOffset, c.ColumnIndexLength = nil, new(int32(12))
		}, true},
		{"Error: offset index extends into footer", func(r *file.Reader) {
			c := r.MetaData().RowGroups[0].Columns[0]
			c.OffsetIndexOffset, c.OffsetIndexLength = new(footer-1), new(int32(2))
		}, true},
		{"Error: column index aliases page data", func(r *file.Reader) {
			c := r.MetaData().RowGroups[0].Columns[0]
			c.ColumnIndexOffset, c.ColumnIndexLength = new(c.MetaData.DataPageOffset), new(int32(1))
		}, true},
		{"Error: uncompressed group size differs from chunk sum", func(r *file.Reader) {
			r.MetaData().RowGroups[0].TotalByteSize++
		}, true},
		{"Error: Bloom filter length without offset", func(r *file.Reader) {
			r.MetaData().RowGroups[0].Columns[0].MetaData.BloomFilterLength = new(int32(8))
		}, true},
		{"Error: legacy Bloom filter starts inside data", func(r *file.Reader) {
			m := r.MetaData().RowGroups[0].Columns[0].MetaData
			m.BloomFilterOffset = new(m.DataPageOffset)
		}, true},
		{"Error: Bloom filter extends into footer", func(r *file.Reader) {
			m := r.MetaData().RowGroups[0].Columns[0].MetaData
			m.BloomFilterOffset, m.BloomFilterLength = new(footer-1), new(int32(2))
		}, true},
		{"Error: nonempty chunk claims no uncompressed page bytes even with matching group total", func(r *file.Reader) {
			g := r.MetaData().RowGroups[0]
			m := g.Columns[0].MetaData
			g.TotalByteSize -= m.TotalUncompressedSize
			m.TotalUncompressedSize = 0
		}, true},
		{"Error: uncompressed codec claims expansion even with matching group total", func(r *file.Reader) {
			g := r.MetaData().RowGroups[0]
			m := g.Columns[0].MetaData
			m.Codec = 0 // Parquet UNCOMPRESSED.
			g.TotalByteSize -= m.TotalUncompressedSize
			m.TotalUncompressedSize = m.TotalCompressedSize + 1
			g.TotalByteSize += m.TotalUncompressedSize
		}, true},
		{"Error: explicit zero compressed group size for nonempty chunks", func(r *file.Reader) {
			var zero int64
			r.MetaData().RowGroups[0].TotalCompressedSize = &zero
		}, true},
		{"Success: reversed physical extents", func(r *file.Reader) {
			cols := r.MetaData().RowGroups[0].Columns
			a, b := cols[0].MetaData, cols[1].MetaData
			a.DictionaryPageOffset, b.DictionaryPageOffset = b.DictionaryPageOffset, a.DictionaryPageOffset
			a.DataPageOffset, b.DataPageOffset = b.DataPageOffset, a.DataPageOffset
			a.TotalCompressedSize, b.TotalCompressedSize = b.TotalCompressedSize, a.TotalCompressedSize
			a.TotalUncompressedSize, b.TotalUncompressedSize = b.TotalUncompressedSize, a.TotalUncompressedSize
			a.Codec, b.Codec = b.Codec, a.Codec
		}, false},
		{"Error: data page just beyond dictionary chunk", func(r *file.Reader) {
			m := r.MetaData().RowGroups[0].Columns[0].MetaData
			if m.DictionaryPageOffset == nil {
				start := m.DataPageOffset
				m.DictionaryPageOffset = &start
			}
			m.DataPageOffset = *m.DictionaryPageOffset + m.TotalCompressedSize
		}, true},
		{"Error: dictionary and first data page claim the same header", func(r *file.Reader) {
			m := r.MetaData().RowGroups[0].Columns[0].MetaData
			start := m.DataPageOffset
			if m.DictionaryPageOffset != nil {
				start = *m.DictionaryPageOffset
			}
			m.DictionaryPageOffset, m.DataPageOffset = &start, start
		}, true},
		{"Error: columns share one byte", func(r *file.Reader) {
			cols := r.MetaData().RowGroups[0].Columns
			a, b := cols[0].MetaData, cols[1].MetaData
			start := a.DataPageOffset
			if a.DictionaryPageOffset != nil {
				start = *a.DictionaryPageOffset
			}
			b.DictionaryPageOffset, b.DataPageOffset = nil, start+a.TotalCompressedSize-1
		}, true},
	}
	for _, test := range tests {
		r, err := file.NewParquetReader(bytes.NewReader(data))
		if err != nil {
			t.Fatal(err)
		}
		test.edit(r)
		err = checkFlatFile(ctx, r, footer)
		if closeErr := r.Close(); closeErr != nil {
			t.Fatal(test.name, closeErr)
		}
		// CorruptMetadata prevents attributing page bytes to the wrong field.
		if (err != nil) != test.wantErr || test.wantErr && errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA {
			t.Fatal(test.name, err)
		}
	}
}

// TestReadParquet resolves an evolved schema from physical IDs, including old and new fields sharing a name.
func TestReadParquet(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	fixture := stageFixture(t)
	f, err := stageParquet(ctx, fixture)
	if err != nil {
		t.Fatal(err)
	}
	data := stagedBytes(t, f)
	if err := f.file.Close(ctx); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name    string
		edit    func(*pb.Schema)
		data    []byte
		wantErr pb.ErrorKind
	}{
		{"Success: reorder rename promote and replace by ID", nil, data, 0},
		{"Error: required replacement absent", func(s *pb.Schema) { s.Fields[0].Required = true }, data, pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{"Error: requiredness tightened", func(s *pb.Schema) { s.Fields[1].Required = true }, data, pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{"Error: lossy narrowing", func(s *pb.Schema) { s.Fields[2].Type = fixture.schema.Wire().Fields[3].Type }, data, pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{"Error: numeric column is not a boolean bit", func(s *pb.Schema) {
			s.Fields[1].Type = &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN}}
		}, data, pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{"Error: file ceiling", nil, make([]byte, flatLimit+1), pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{"Error: oversized selected schema refused before even a truncated footer", func(s *pb.Schema) {
			s.Fields[0].Documentation = strings.Repeat("x", flatLimit)
		}, data[:5], pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{"Error: short footer", nil, data[:5], pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA},
		{"Error: invalid leading magic with intact data and footer", nil, append([]byte("FAIL"), data[4:]...), pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA},
		{"Error: truncated final magic", nil, data[:len(data)-1], pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA},
	}
	for _, test := range tests {
		s := fixture.schema.Wire()
		upper, lower, suffix, n, wide := s.Fields[0], s.Fields[1], s.Fields[2], s.Fields[3], s.Fields[4]
		replacement := &pb.Field{Id: 6, Name: suffix.Name, Type: suffix.Type}
		suffix.Name = "renamed"
		n.Type = wide.Type
		s.Fields = []*pb.Field{replacement, n, wide, lower, suffix, upper}
		if test.edit != nil {
			test.edit(s)
		}
		target, err := model.FreezeSchema(ctx, s)
		if err != nil {
			t.Fatal(err)
		}
		got, err := readParquet(ctx, test.data, target)
		if test.wantErr != 0 {
			if got.Wire() != nil || errors.Details(err).GetKind() != test.wantErr {
				t.Fatalf("%s: got batch or wrong refusal: %v", test.name, err)
			}
			continue
		}
		if err != nil {
			t.Fatalf("%s: %v", test.name, err)
		}
		b := got.Wire()
		if len(b.Rows) != 1 || len(b.Rows[0].Values) != 6 {
			t.Fatal("wrong evolved dimensions")
		}
		v := b.Rows[0].Values
		if v[0].GetNull() == nil || v[1].GetInteger() != -12 || v[2].GetInteger() != 4294967300 ||
			v[3].GetText() != "lower" || v[4].GetText() != "suffix" || v[5].GetNull() == nil {
			t.Fatalf("wrong evolved row: %v", b.Rows[0])
		}
		for i, f := range s.Fields {
			if b.Schema.Columns[i].Label != f.Name || !proto.Equal(b.Schema.Columns[i].Type, f.Type) {
				t.Fatalf("wrong evolved column %d: %v", i, b.Schema.Columns[i])
			}
		}
	}
}

// TestReadParquetEmpty reads a genuine zero-row data file, not merely a table with no live files.
// The logical result still carries the selected schema, and cancellation cannot turn it into a success.
// A dictionary-only chunk must have bytes of its own and cannot also claim a data page in the footer.
func TestReadParquetEmpty(t *testing.T) {
	t.Parallel()
	a := stageFixture(t)
	b := a.batch.Wire()
	b.Rows = nil
	var err error
	a.batch, err = model.FreezeBatch(t.Context(), b)
	if err != nil {
		t.Fatal(err)
	}
	f, err := stageParquet(t.Context(), a)
	if err != nil {
		t.Fatal(err)
	}
	data := stagedBytes(t, f)
	if err := f.file.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	got, err := readParquet(t.Context(), data, a.schema)
	wire := got.Wire()
	fields := a.schema.Wire().Fields
	if err != nil || len(wire.GetRows()) != 0 || len(wire.GetSchema().GetColumns()) != len(fields) {
		t.Fatalf("empty file: %v, %v", wire, err)
	}
	for i, col := range wire.Schema.Columns {
		if col.Label != fields[i].Name || !proto.Equal(col.Type, fields[i].Type) {
			t.Fatalf("empty file lost column %d: %v", i, col)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if got, err := readParquet(ctx, data, a.schema); got.Wire() != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled empty read returned a batch or wrong refusal: %v", err)
	}
	r, err := file.NewParquetReader(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := r.Close(); err != nil {
			t.Error(err)
		}
	}()
	end := len(data) - 8
	footer := int64(end) - int64(binary.LittleEndian.Uint32(data[end:]))
	for _, group := range r.MetaData().RowGroups {
		for _, col := range group.Columns {
			if m := col.MetaData; m.DictionaryPageOffset != nil && m.DataPageOffset == 0 {
				m.DataPageOffset = footer
				if err := checkFlatFile(t.Context(), r, footer); errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA {
					t.Fatal("data offset in footer must refuse the empty chunk", err)
				}
				m.DataPageOffset = 0
				m.EncodingStats = nil
				encodings := m.Encodings
				m.Encodings = nil
				if err := checkFlatFile(t.Context(), r, footer); errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA {
					t.Fatal("dictionary-only chunk with no encoding must refuse the file", err)
				}
				m.Encodings = encodings
				group.TotalByteSize -= m.TotalUncompressedSize
				if group.TotalCompressedSize != nil {
					*group.TotalCompressedSize -= m.TotalCompressedSize
				}
				m.TotalCompressedSize, m.TotalUncompressedSize = 0, 0
				if err := checkFlatFile(t.Context(), r, footer); errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA {
					t.Fatal("dictionary offset in a zero-byte chunk must refuse the file", err)
				}
				return
			}
		}
	}
	t.Fatal("fixture did not produce a dictionary-only chunk")
}

// stageFixture gives the input a different ordering than the target and deliberately duplicates all labels.
// Each column's stable ID is the only input binding. The scope owns only one small file at a time.
func stageFixture(t testing.TB) parquetStage {
	t.Helper()
	ctx := t.Context()
	const quota = 32 * sizes.KiB
	l, err := disk.New(ctx, disk.Args{QuotaBytes: quota + 1, HeadroomBytes: 1})
	if err != nil {
		t.Fatal(err)
	}
	scope, err := staging.NewScope(ctx, staging.ScopeArgs{Parent: t.TempDir(), Ledger: l, MaxFiles: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := scope.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	typ := func(p pb.PrimitiveType) *pb.DataType { return &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: p}} }
	text, i32, i64 := typ(pb.PrimitiveType_PRIMITIVE_TYPE_STRING), typ(pb.PrimitiveType_PRIMITIVE_TYPE_INT32), typ(pb.PrimitiveType_PRIMITIVE_TYPE_INT64)
	s, err := model.FreezeSchema(ctx, &pb.Schema{Id: 7, Fields: []*pb.Field{
		{Id: 2, Name: "X", Type: text}, {Id: 1, Name: "x", Type: text, Required: true}, {Id: 3, Name: "x_1", Type: text},
		{Id: 4, Name: "n", Type: i32}, {Id: 5, Name: "wide", Type: i64},
	}})
	if err != nil {
		t.Fatal(err)
	}
	b := &pb.Batch{Schema: &pb.ResultSchema{}}
	for _, v := range []*pb.DataType{i64, text, text, i32, text} {
		b.Schema.Columns = append(b.Schema.Columns, &pb.ResultColumn{Label: "duplicate", Type: v})
	}
	b.Rows = []*pb.Row{{Values: []*pb.Scalar{
		{Type: i64, Value: &pb.Scalar_Integer{Integer: 4294967300}}, {Type: text, Value: &pb.Scalar_Text{Text: "suffix"}},
		{Type: text, Value: &pb.Scalar_Text{Text: "lower"}}, {Type: i32, Value: &pb.Scalar_Integer{Integer: -12}},
		{Type: text, Value: &pb.Scalar_Null{Null: &pb.Null{}}},
	}}}
	batch, err := model.FreezeBatch(ctx, b)
	if err != nil {
		t.Fatal(err)
	}
	return parquetStage{schema: s, batch: batch, ids: immutable.NewSlice([]int32{5, 3, 1, 4, 2}), scope: scope, bytes: quota}
}

// stagedBytes verifies the entire sealed output against its digest, without exposing a staging path.
func stagedBytes(t testing.TB, p parquetFile) []byte {
	t.Helper()
	b := make([]byte, p.content.Size)
	n, err := p.file.ReadAt(t.Context(), b, 0)
	if err != nil || n != len(b) || sha256.Sum256(b) != p.content.SHA256 {
		t.Fatalf("sealed output: %d bytes, %v", n, err)
	}
	return b
}

// TestStageFlatParquet checks positional labels and types, row limits and partial-file cleanup. Correctly labelled
// values remain the caller's responsibility and round-trip exactly, including in a typed zero-row batch.
func TestStageFlatParquet(t *testing.T) {
	t.Parallel()
	a := stageFixture(t)
	ctx := t.Context()
	fields := a.schema.Wire().Fields
	b := a.batch.Wire()
	orig := b.Rows[0]
	row := &pb.Row{}
	for i, j := range []int{4, 2, 1, 3, 0} {
		b.Schema.Columns[i] = &pb.ResultColumn{Label: fields[i].Name, Type: fields[i].Type}
		row.Values = append(row.Values, orig.Values[j])
	}
	b.Rows[0] = row
	for _, test := range []struct {
		name string
		edit func(*pb.Batch)
		want pb.ErrorKind
	}{
		{"Error: swapped same-type column names", func(b *pb.Batch) {
			b.Schema.Columns[0], b.Schema.Columns[1] = b.Schema.Columns[1], b.Schema.Columns[0]
		}, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: unrelated result label", func(b *pb.Batch) { b.Schema.Columns[0].Label = "absent" }, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: wrong type at the expected name", func(b *pb.Batch) {
			b.Rows = nil
			b.Schema.Columns[0].Type = fields[4].Type
		}, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: missing column", func(b *pb.Batch) {
			b.Schema.Columns = b.Schema.Columns[1:]
			b.Rows[0].Values = b.Rows[0].Values[1:]
		}, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: required field null", func(b *pb.Batch) { b.Rows[0].Values[1] = b.Rows[0].Values[0] }, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: row limit", func(b *pb.Batch) {
			r := b.Rows[0]
			for len(b.Rows) < 4097 {
				b.Rows = append(b.Rows, r)
			}
		}, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{"Error: partial file cannot fit footer", nil, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{"Success: original values with non-positional IDs", nil, 0},
		{"Success: caller-swapped strings under correct labels remain swapped", func(b *pb.Batch) {
			r := b.Rows[0]
			r.Values[1], r.Values[2] = r.Values[2], r.Values[1]
		}, 0},
		{"Success: typed empty image", func(b *pb.Batch) { b.Rows = nil }, 0},
	} {
		w := b.CloneVT()
		if test.edit != nil {
			test.edit(w)
		}
		in, err := model.FreezeBatch(ctx, w)
		if err != nil {
			t.Fatal(err)
		}
		ceiling := a.bytes
		if test.name == "Error: partial file cannot fit footer" {
			ceiling = 128
		}
		f, content, err := StageFlatParquet(ctx, FlatTable{Schema: a.schema, Batch: in}, a.scope, ceiling)
		if test.want != 0 {
			if f != (staging.File{}) || content != (staging.Content{}) || errors.Details(err).GetKind() != test.want {
				t.Fatalf("%s: partial file or wrong refusal: %v", test.name, err)
			}
			continue
		}
		if err != nil {
			t.Fatalf("%s: %v", test.name, err)
		}
		out, err := readParquet(ctx, stagedBytes(t, parquetFile{f, content}), a.schema)
		if err := errors.Join(err, f.Close(ctx)); err != nil || !proto.Equal(w, out.Wire()) {
			t.Fatalf("%s: round-trip mismatch: %v %v", test.name, out.Wire(), err)
		}
	}
}

// TestStageParquetFixedSlots checks the aggregate Arrow allocation bound even when no cell contains a payload.
func TestStageParquetFixedSlots(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	typ := &pb.DataType{Kind: &pb.DataType_FixedBytes{FixedBytes: 4096}}
	s, err := model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{{Id: 1, Name: "a", Type: typ}, {Id: 2, Name: "b", Type: typ}}})
	if err != nil {
		t.Fatal(err)
	}
	cell := &pb.Scalar{Type: typ, Value: &pb.Scalar_Null{Null: &pb.Null{}}}
	row := &pb.Row{Values: []*pb.Scalar{cell, cell}}
	for _, test := range []struct {
		name    string
		rows    int
		wantErr bool
	}{
		{"Success: NULL slots exactly fill the budget", 512, false},
		{"Error: one more row overflows the combined budget", 513, true},
	} {
		b := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "a", Type: typ}, {Label: "b", Type: typ}}}}
		for range test.rows {
			b.Rows = append(b.Rows, row)
		}
		batch, err := model.FreezeBatch(ctx, b)
		if err != nil {
			t.Fatal(err)
		}
		a := parquetStage{batch: batch, schema: s, schemaOrder: true, bytes: 4096}
		r, err := a.record(ctx)
		if test.wantErr {
			if r != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED {
				t.Fatal(test.name, err)
			}
			continue
		}
		if err != nil {
			t.Fatal(test.name, err)
		}
		r.Release()
	}
}

// TestStageParquet checks exact footer field IDs, requiredness, partial-output refusal and reuse of the whole grant.
// The measured output size must suffice, and a ceiling one byte smaller must not transfer a partial file.
func TestStageParquet(t *testing.T) {
	t.Parallel()
	fixture := stageFixture(t)
	sample, err := stageParquet(t.Context(), fixture)
	if err != nil {
		t.Fatal(err)
	}
	exact := int64(len(stagedBytes(t, sample)))
	if err := sample.file.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name    string
		ids     []int32
		bytes   int64
		wantErr pb.ErrorKind
	}{
		{"Error: duplicate mapped ID", []int32{5, 3, 2, 4, 2}, fixture.bytes, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: unlike column types", []int32{4, 3, 1, 5, 2}, fixture.bytes, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: NULL mapped to required field", []int32{5, 3, 2, 4, 1}, fixture.bytes, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: initial magic exceeds reservation", nil, 3, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{"Error: partial file cannot fit the footer", nil, 128, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{"Error: one byte short of the complete file", nil, exact - 1, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{"Success: complete file at its measured size", nil, exact, 0},
		{"Success: previous refusals leave room for the full file", nil, fixture.bytes, 0},
	}
	for _, test := range tests {
		a := fixture
		a.bytes = test.bytes
		if test.ids != nil {
			a.ids = immutable.NewSlice(test.ids)
		}
		got, err := stageParquet(t.Context(), a)
		if test.wantErr != 0 {
			if got != (parquetFile{}) || errors.Details(err).GetKind() != test.wantErr {
				t.Fatalf("%s: %v, %v", test.name, got.content, err)
			}
			continue
		}
		if err != nil {
			t.Fatalf("%s: %v", test.name, err)
		}
		r, err := file.NewParquetReader(bytes.NewReader(stagedBytes(t, got)))
		if err != nil {
			t.Fatal(err)
		}
		m := r.MetaData().Schema
		if r.NumRows() != 1 || m.NumColumns() != 5 {
			t.Fatal("unexpected Parquet dimensions")
		}
		for i, f := range fixture.schema.Wire().Fields {
			c := m.Column(i)
			if c.Name() != f.Name || c.SchemaNode().FieldID() != f.Id || (c.MaxDefinitionLevel() == 0) != f.Required {
				t.Fatalf("column %d: incorrect identity or requiredness: %v", i, c)
			}
		}
		if err := errors.Join(r.Close(), got.file.Close(t.Context())); err != nil {
			t.Fatal(err)
		}
	}
}
