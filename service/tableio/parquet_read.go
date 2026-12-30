package tableio

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"io"
	"math"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/arrow-go/v18/parquet/schema"
	iceberg "github.com/apache/iceberg-go"
	"github.com/element-of-surprise/iceflow/internal/decimaltext"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/sizes"
	"google.golang.org/protobuf/encoding/protowire"
)

// flatLimit bounds the file, each page, total declared uncompressed column bytes and encoded result separately.
// It is not a physical memory bound for the Parquet decoder.
const flatLimit = 4 * sizes.MiB

// flatFixedWidth bounds one unannotated fixed-width cell, including a NULL slot in an Arrow vector.
const flatFixedWidth = 4 * sizes.KiB

// flatRefusal refuses an unsupported encoding, mapping or evolution rather than guessing from a column name.
func flatRefusal(ctx context.Context, msg string) error {
	return errors.E(ctx, errors.CatRequest, errors.TypeUnsupportedOperation, errors.Join(errors.New(msg), errors.ErrPermanent))
}

// flatBound refuses work exceeding this decoder's small-file profile.
func flatBound(ctx context.Context) error {
	return errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.New("flat Parquet read exceeds bounds"))
}

// readParquet reads all rows of one small flat file by stable field ID. An optional field missing by ID yields NULL
// regardless of old field names. It permits int32-to-int64, non-NaN float32-to-float64 and same-scale decimal widening. The result
// is all-or-nothing and owns its strings, UUIDs and binary values. Dates retain their signed epoch-day count.
// This does not select live files, apply Iceberg deletes or open another file.
func readParquet(ctx context.Context, data []byte, selection model.Schema) (model.Batch, error) {
	var out pb.Batch
	err := walkParquet(ctx, data, selection, parquetRef{rows: -1}, flatLimit, func(b *pb.Batch, _ int, _ bool) error {
		out.Schema = b.Schema
		out.Rows = append(out.Rows, b.Rows...)
		return nil
	})
	if err != nil {
		return model.Batch{}, err
	}
	return model.FreezeBatch(ctx, &out)
}

// groupVisit consumes a decoded group before any successor group is opened. rowBytes is the exact encoded size
// of the repeated rows including their envelopes, excluding the schema. Its schema and cell types are read-only.
type groupVisit func(batch *pb.Batch, rowBytes int, last bool) error

// minimumRowBytes bounds one projected row from below, including its envelope in a Batch. Optional fields
// may all be NULL. Required fields in the validated flat profile must carry their minimum non-NULL payloads.
func minimumRowBytes(fields []*pb.Field) int {
	n := 0
	for _, field := range fields {
		payload := 1 // Empty NULL message, empty string/bytes, or a one-byte varint.
		if field.Required {
			switch field.Type.GetPrimitive() {
			case pb.PrimitiveType_PRIMITIVE_TYPE_UUID:
				payload = protowire.SizeBytes(16)
			case pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT32:
				payload = 4
			case pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64:
				payload = 8
			default:
				if width := field.Type.GetFixedBytes(); width > 0 {
					payload = protowire.SizeBytes(int(width))
				} else if field.Type.GetDecimal() != nil {
					payload = protowire.SizeBytes(1) // The shortest unscaled coefficient is one digit.
				}
			}
		}
		cell := 1 + protowire.SizeBytes(field.Type.SizeVT()) + 1 + payload
		n += 1 + protowire.SizeBytes(cell)
	}
	return 1 + protowire.SizeBytes(n)
}

// walkParquet validates the footer and optional nonnegative manifest row count before decoding groups serially.
// Each supplied column-chunk NULL count and unencoded byte-array size must match the physical group before delivery.
// For a rewrite addition it also checks the descriptor's supplied split starts, column counts and sizes against the file.
// It refuses a group before delivery if no remaining rows could satisfy the unconsumed NULL and NaN counts.
// The file and frozen selection must fit the flat profile before the selection is copied or a reader is opened.
// room bounds encoded row bytes across all groups, excluding their repeated schema. The file's own limit still
// includes one schema. If even the minimum encoding of the next group's projected rows would exceed the
// remaining room, its pages are not opened. Passing that check is not a reservation for actual values.
// The visitor borrows the same read-only schema for every group and sees a typed empty batch for a file with no groups.
// Its refusal stops decoding immediately.
// Only successful return, including reader close, confirms a complete scan.
func walkParquet(ctx context.Context, data []byte, selection model.Schema, f parquetRef, room int, visit groupVisit) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	if selection.NumFields() == 0 {
		return errors.ErrInvalidArgument(ctx, errors.New("incomplete flat Parquet input"))
	}
	if len(data) > flatLimit {
		return flatBound(ctx)
	}
	if err := parquetSchemaBounds(ctx, selection.NumFields(), selection.EncodedBytes); err != nil {
		return err
	}
	if len(data) < 12 {
		return manifestCorrupt(ctx, errors.New("truncated Parquet file"))
	}
	end := len(data) - 8
	if string(data[end+4:]) == "PARE" {
		return flatRefusal(ctx, "encrypted Parquet footer")
	}
	n := int64(binary.LittleEndian.Uint32(data[end:]))
	if string(data[:4]) != "PAR1" || string(data[end+4:]) != "PAR1" || n == 0 || n > int64(end-4) {
		return manifestCorrupt(ctx, errors.New("invalid Parquet header or footer"))
	}
	props := parquet.NewReaderProperties(memory.DefaultAllocator)
	props.MaxCompressedPageSize, props.MaxUncompressedPageSize = flatLimit, flatLimit
	r, err := file.NewParquetReader(bytes.NewReader(data), file.WithReadProps(props))
	if err != nil {
		return flatDecodeError(ctx, err)
	}
	defer func() {
		if closeErr := r.Close(); closeErr != nil {
			err = errors.Join(err, closeErr)
		}
	}()
	if err := checkFlatFile(ctx, r, int64(end)-n); err != nil {
		return err
	}
	if f.descriptor != nil {
		if err := checkRewriteSplits(ctx, r, f.descriptor.SplitOffsets()); err != nil {
			return err
		}
	}
	if f.rows >= 0 && f.rows != r.NumRows() {
		return manifestCorrupt(ctx, errors.New("Parquet row count differs from manifest"))
	}
	ar, err := pqarrow.NewFileReader(r, pqarrow.ArrowReadProperties{BatchSize: 16}, memory.DefaultAllocator)
	if err != nil {
		return flatDecodeError(ctx, err)
	}
	sc, err := ar.Schema()
	if err != nil {
		return flatDecodeError(ctx, err)
	}
	target := selection.Wire()
	order, err := flatOrder(ctx, r.MetaData().Schema, sc, target)
	if err != nil {
		return err
	}
	if f.nullSource != 0 {
		found := false
		for i, field := range target.Fields {
			if int(field.Id) == f.nullSource && order[i] >= 0 {
				found = true
				break
			}
		}
		if !found {
			return flatRefusal(ctx, "NULL identity partition requires its physical source column")
		}
	}
	claims, err := readColumnClaims(ctx, r, f.descriptor)
	if err != nil {
		return err
	}
	ranges, err := rewriteRanges(ctx, f.descriptor, target, order)
	if err != nil {
		return err
	}
	schema := &pb.ResultSchema{}
	for _, field := range target.Fields {
		schema.Columns = append(schema.Columns, &pb.ResultColumn{Label: field.Name, Type: field.Type})
	}
	minRow := minimumRowBytes(target.Fields)
	left := min(room, flatLimit-(&pb.Batch{Schema: schema}).SizeVT())
	rowsLeft := r.NumRows()
	for i := range max(1, r.NumRowGroups()) {
		if err := ctx.Err(); err != nil {
			return err
		}
		before := left
		b := &pb.Batch{}
		if i < r.NumRowGroups() {
			rows := r.RowGroup(i).NumRows()
			if rows > 0 && rows > int64(left/minRow) {
				return flatBound(ctx)
			}
			rr, err := ar.GetRecordReader(ctx, nil, []int{i})
			if err != nil {
				return flatDecodeError(ctx, err)
			}
			group := chunkClaims(r, i, claims)
			b, err = group.decodeGroup(ctx, rr, target, order, rows, &left)
			if err != nil {
				return err
			}
		}
		for _, bounds := range ranges {
			if err := bounds.check(ctx, b); err != nil {
				return err
			}
		}
		b.Schema = schema
		last := i+1 >= r.NumRowGroups()
		rowsLeft -= int64(len(b.Rows))
		if !claims.possible(rowsLeft) {
			return manifestCorrupt(ctx, errors.New("manifest NULL or NaN counts differ from Parquet values"))
		}
		if err := visit(b, before-left, last); err != nil {
			return err
		}
	}
	return ctx.Err()
}

// groupClaims tracks file-wide manifest counts and optional physical counts and byte sizes for one group.
type groupClaims struct {
	file, chunk columnClaims
	byteSizes   map[int]int64
}

// chunkClaims binds declared byte sizes and NULL counts or equivalent definition levels to physical columns.
// The caller has already checked the complete footer with checkFlatFile.
func chunkClaims(r *file.Reader, group int, claims columnClaims) groupClaims {
	out := groupClaims{file: claims}
	for j, c := range r.MetaData().RowGroups[group].Columns {
		if s := c.MetaData.SizeStatistics; s != nil && s.UnencodedByteArrayDataBytes != nil {
			if out.byteSizes == nil {
				out.byteSizes = make(map[int]int64)
			}
			out.byteSizes[j] = *s.UnencodedByteArrayDataBytes
		}
		var n int64
		if s := c.MetaData.Statistics; s != nil && s.NullCount != nil {
			n = *s.NullCount
		} else if s := c.MetaData.SizeStatistics; s != nil && len(s.DefinitionLevelHistogram) == 2 {
			n = s.DefinitionLevelHistogram[0]
		} else {
			continue
		}
		if out.chunk.nulls == nil {
			out.chunk.nulls = make(map[int]int64)
		}
		out.chunk.nulls[j] = n
	}
	return out
}

// decodeGroup consumes and releases one selected reader, checking its physical group count and remaining
// row-byte budget before returning a schema-free batch. It charges optional metric claims against physical arrays
// before schema projection. Row and field slots use the counts already bounded by the caller. On success it
// deducts the rows' exact encoded size from room without rescanning the batch;
// on failure room is unchanged. No native record or borrowed string escapes.
func (c groupClaims) decodeGroup(ctx context.Context, rr pqarrow.RecordReader, sc *pb.Schema, ids []int, rows int64, room *int) (*pb.Batch, error) {
	defer rr.Release()
	b := &pb.Batch{}
	if rows > 0 {
		b.Rows = make([]*pb.Row, 0, rows)
	}
	left := *room
	for rr.Next() {
		rec := rr.RecordBatch()
		if rec.NumRows() > rows-int64(len(b.Rows)) {
			return nil, manifestCorrupt(ctx, errors.New("decoded row count exceeds row group"))
		}
		c.file.consume(rec)
		c.chunk.consume(rec)
		for j, remaining := range c.byteSizes {
			col, ok := rec.Column(j).(interface {
				arrow.Array
				ValueLen(int) int
			})
			if !ok {
				return nil, flatRefusal(ctx, "cannot verify unencoded byte-array size for decoded column type")
			}
			for i := range col.Len() {
				if col.IsValid(i) {
					remaining -= int64(col.ValueLen(i))
					if remaining < 0 {
						return nil, manifestCorrupt(ctx, errors.New("decoded byte-array values exceed declared size"))
					}
				}
			}
			c.byteSizes[j] = remaining
		}
		if !c.chunk.possible(rows - int64(len(b.Rows)) - rec.NumRows()) {
			return nil, manifestCorrupt(ctx, errors.New("Parquet column chunk NULL count differs from decoded values"))
		}
		for i := 0; int64(i) < rec.NumRows(); i++ {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			row := &pb.Row{Values: make([]*pb.Scalar, len(sc.Fields))}
			rowBytes := 0
			for j, f := range sc.Fields {
				cell, err := flatCell(ctx, rec, ids[j], i, f)
				if err != nil {
					return nil, err
				}
				rowBytes += 1 + protowire.SizeBytes(cell.SizeVT())
				if 1+protowire.SizeBytes(rowBytes) > left {
					return nil, flatBound(ctx)
				}
				row.Values[j] = cell
			}
			// Detach Arrow-backed values only after the entire encoded row fits, before advancing the reader.
			for _, cell := range row.Values {
				switch v := cell.Value.(type) {
				case *pb.Scalar_Text:
					v.Text = strings.Clone(v.Text)
				case *pb.Scalar_Binary:
					v.Binary = bytes.Clone(v.Binary)
				}
			}
			left -= 1 + protowire.SizeBytes(rowBytes)
			b.Rows = append(b.Rows, row)
		}
	}
	if err := rr.Err(); err != nil && err != io.EOF {
		return nil, flatDecodeError(ctx, err)
	}
	if int64(len(b.Rows)) != rows {
		return nil, manifestCorrupt(ctx, errors.New("decoded row group ends before declared row count"))
	}
	for _, remaining := range c.byteSizes {
		if remaining != 0 {
			return nil, manifestCorrupt(ctx, errors.New("decoded byte-array values fall short of declared size"))
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	*room = left
	return b, nil
}

// flatDecodeError distinguishes a declined Arrow feature from an unreadable confirmed object.
// It does not label every decoder failure as permanent corruption or obscure caller cancellation.
func flatDecodeError(ctx context.Context, cause error) error {
	if err := ctx.Err(); err != nil {
		return errors.Join(err, cause)
	}
	if errors.Is(cause, arrow.ErrNotImplemented) {
		return errors.E(ctx, errors.CatRequest, errors.TypeUnsupportedOperation, errors.Join(cause, errors.ErrPermanent))
	}
	return errors.E(ctx, errors.CatStorage, errors.TypeObjectUnavailable, cause)
}

// checkFlatFile bounds the decoded work and requires disjoint local chunks, page indexes and declared Bloom extents.
// Each local chunk must carry plaintext metadata and name a codec available to Arrow before any group is delivered.
// Looking up the codec does not decode a page or verify its compressed bytes.
// For older Bloom descriptors without a length it checks only the first byte. Filters are not used to select rows.
// A declared offset index or column index must have both its offset and its length. Neither is used to skip rows.
// A first data page must start inside its own chunk and strictly after any dictionary page header.
// An empty dictionary-only chunk may use zero to indicate that no data page was written.
// A chunk with a data or dictionary page must list at least one encoding, even if it omits page statistics.
// A positive page encoding count must name an encoding in that inventory.
// RLE data values require a Boolean column; RLE level encoding alone imposes no such restriction.
// Delta-packed data pages require physical integers and delta-length data pages require physical byte arrays.
// Delta byte array and byte-stream split pages must likewise match their physical types. A chunk listing
// delta byte array for fixed-width values is outside the pinned decoder's profile, even without page counts.
// Each group's uncompressed size and its optional compressed size must match the sums of its chunks. Page
// headers count in both sizes, and the uncompressed codec cannot change the byte count. A group that declares an
// ordinal must identify its own zero-based position in the footer. For a nonempty group, a declared file offset
// must identify the first physical page, regardless of schema order. Sorting descriptors must name physical
// leaves; they do not prove row order and are not used to skip sorting. Each declared chunk NULL count must
// fit the group and the physical column's requiredness, independently of any Iceberg count. Optional level
// histograms must cover the physical rows and agree with any separate NULL count. Optional distinct counts
// must lie between zero and the flat group's row count; the reader neither verifies nor uses their exact value.
// Supplied Boolean and numeric minima and maxima, including the legacy fields, must fit their physical scalar width.
// These statistics are not used for row selection.
// Optional page encoding counts must be nonnegative and together fit both chunk byte totals, since both
// include at least one header byte per page. Data pages must also fit from their first offset to the chunk end.
// A chunk may declare at most one dictionary page across encodings. Both that page and any data page declared
// to use dictionary indices require a dictionary offset. Dictionary values themselves must use a plain encoding,
// so a chunk with a dictionary offset must list such an encoding even when it omits page statistics.
// Its header must fit even in a zero-row group.
// These checks do not reconstruct page statistics. Cancellation is checked before inspecting the schema, before
// each row group, before sorting extents and before success. It does not interrupt an individual group or the sort.
func checkFlatFile(ctx context.Context, r *file.Reader, footer int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if r.MetaData().IsSetEncryptionAlgorithm() {
		return flatRefusal(ctx, "encrypted Parquet file")
	}
	sc := r.MetaData().Schema
	if r.NumRows() < 0 || r.NumRows() > 4096 || r.NumRowGroups() > 64 || sc.NumColumns() == 0 || sc.NumColumns() > 64 {
		return flatBound(ctx)
	}
	var fixedBytes int64
	for _, c := range sc.Columns() {
		if c.SchemaNode().Parent() != sc.Root() || c.MaxRepetitionLevel() != 0 || c.MaxDefinitionLevel() > 1 {
			return flatRefusal(ctx, "nested or repeated Parquet field")
		}
		if c.PhysicalType() == parquet.Types.FixedLenByteArray && c.LogicalType().IsNone() {
			width := c.TypeLength()
			if width <= 0 || width > flatFixedWidth {
				return flatBound(ctx)
			}
			fixedBytes += int64(width) * r.NumRows()
			if fixedBytes > flatLimit {
				return flatBound(ctx)
			}
		}
	}
	type extent struct{ start, end int64 }
	var extents []extent
	addExtent := func(offset *int64, length *int32) error {
		if offset == nil && length == nil {
			return nil
		}
		if offset == nil || length == nil || *length <= 0 || *offset < 4 || *offset > footer || int64(*length) > footer-*offset {
			return manifestCorrupt(ctx, errors.New("incomplete or out-of-range Parquet auxiliary extent"))
		}
		extents = append(extents, extent{*offset, *offset + int64(*length)})
		return nil
	}
	var bytes, rows int64
	for i := range r.NumRowGroups() {
		if err := ctx.Err(); err != nil {
			return err
		}
		group := r.MetaData().RowGroups[i]
		if group.Ordinal != nil && int(*group.Ordinal) != i {
			return manifestCorrupt(ctx, errors.New("Parquet row group ordinal differs from footer position"))
		}
		for _, key := range group.SortingColumns {
			if key == nil || key.ColumnIdx < 0 || int(key.ColumnIdx) >= sc.NumColumns() {
				return manifestCorrupt(ctx, errors.New("Parquet sorting column outside physical schema"))
			}
		}
		g := r.RowGroup(i)
		if g.NumRows() < 0 || g.NumRows() > r.NumRows()-rows || g.NumColumns() != sc.NumColumns() {
			return flatRefusal(ctx, "row group differs from footer")
		}
		rows += g.NumRows()
		groupStart := bytes
		firstPage := footer
		var compressed int64
		for j := range g.NumColumns() {
			desc := group.Columns[j]
			if desc.IsSetCryptoMetadata() || desc.IsSetEncryptedColumnMetadata() {
				return flatRefusal(ctx, "encrypted Parquet column")
			}
			m := desc.MetaData
			if m == nil {
				return manifestCorrupt(ctx, errors.New("missing Parquet column chunk metadata"))
			}
			if err := addExtent(desc.OffsetIndexOffset, desc.OffsetIndexLength); err != nil {
				return err
			}
			if err := addExtent(desc.ColumnIndexOffset, desc.ColumnIndexLength); err != nil {
				return err
			}
			length := m.BloomFilterLength
			if m.BloomFilterOffset != nil && length == nil {
				length = new(int32(1))
			}
			if err := addExtent(m.BloomFilterOffset, length); err != nil {
				return err
			}
			c, err := g.MetaData().ColumnChunk(j)
			if err != nil {
				return flatDecodeError(ctx, err)
			}
			if _, err := compress.GetCodec(c.Compression()); err != nil {
				return errors.E(ctx, errors.CatRequest, errors.TypeUnsupportedOperation, errors.Join(err, errors.ErrPermanent))
			}
			column := sc.Column(j)
			if s := m.Statistics; s != nil {
				width := 0
				switch column.PhysicalType() {
				case parquet.Types.Boolean:
					width = 1
				case parquet.Types.Int32, parquet.Types.Float:
					width = 4
				case parquet.Types.Int64, parquet.Types.Double:
					width = 8
				}
				if width != 0 {
					for _, bound := range [...][]byte{s.MinValue, s.MaxValue, s.Min, s.Max} {
						if bound != nil && len(bound) != width {
							return manifestCorrupt(ctx, errors.New("invalid physical width for Parquet scalar statistic"))
						}
					}
				}
			}
			if s := m.Statistics; s != nil && s.DistinctCount != nil && (*s.DistinctCount < 0 || *s.DistinctCount > g.NumRows()) {
				return manifestCorrupt(ctx, errors.New("impossible Parquet column chunk distinct count"))
			}
			if s := m.Statistics; s != nil && s.NullCount != nil {
				n := *s.NullCount
				if n < 0 || n > g.NumRows() || n != 0 && column.MaxDefinitionLevel() == 0 {
					return manifestCorrupt(ctx, errors.New("impossible Parquet column chunk NULL count"))
				}
			}
			if s := m.SizeStatistics; s != nil {
				if b := s.UnencodedByteArrayDataBytes; b != nil && (*b < 0 || column.PhysicalType() != parquet.Types.ByteArray) {
					return manifestCorrupt(ctx, errors.New("invalid Parquet unencoded byte-array size"))
				}
				rep, def := s.RepetitionLevelHistogram, s.DefinitionLevelHistogram
				n := g.NumRows()
				if len(rep) != 0 && (len(rep) != 1 || rep[0] != n) {
					return manifestCorrupt(ctx, errors.New("invalid flat Parquet repetition-level histogram"))
				}
				if len(def) != 0 {
					if len(def) != int(column.MaxDefinitionLevel())+1 || def[0] < 0 || def[0] > n ||
						len(def) == 1 && def[0] != n || len(def) == 2 && def[1] != n-def[0] {
						return manifestCorrupt(ctx, errors.New("invalid flat Parquet definition-level histogram"))
					}
					if len(def) == 2 && m.Statistics != nil && m.Statistics.NullCount != nil && def[0] != *m.Statistics.NullCount {
						return manifestCorrupt(ctx, errors.New("Parquet definition levels disagree with chunk NULL count"))
					}
				}
				if b := s.UnencodedByteArrayDataBytes; b != nil && *b > 0 {
					allNull := m.Statistics != nil && m.Statistics.NullCount != nil && *m.Statistics.NullCount == n
					if n == 0 || allNull || len(def) == 2 && def[1] == 0 {
						return manifestCorrupt(ctx, errors.New("Parquet chunk without valid values declares byte-array data"))
					}
				}
			}
			if c.FilePath() != "" || c.NumValues() != g.NumRows() || c.Type() != column.PhysicalType() ||
				len(c.PathInSchema()) != 1 || c.PathInSchema()[0] != column.Name() {
				return flatRefusal(ctx, "external or mismatched column chunk")
			}
			start := c.DataPageOffset()
			if c.HasDictionaryPage() {
				dict := c.DictionaryPageOffset()
				// Arrow can write only an empty dictionary page, with no data page at all.
				noData := g.NumRows() == 0 && start == 0
				if dict < 4 || (!noData && dict > start) {
					return flatRefusal(ctx, "invalid dictionary page offset")
				}
				start = dict
			}
			if start < 4 || start > footer || c.TotalCompressedSize() < 0 || c.TotalCompressedSize() > footer-start {
				return manifestCorrupt(ctx, errors.New("column chunk outside Parquet data region"))
			}
			if c.HasDictionaryPage() && c.TotalCompressedSize() == 0 {
				return manifestCorrupt(ctx, errors.New("dictionary page offset in a zero-byte Parquet chunk"))
			}
			hasDataPage := g.NumRows() > 0 || c.TotalCompressedSize() > 0 && c.DataPageOffset() != 0
			if (hasDataPage || c.HasDictionaryPage()) && len(m.Encodings) == 0 {
				return manifestCorrupt(ctx, errors.New("Parquet chunk with pages has no declared encodings"))
			}
			if hasDataPage && c.DataPageOffset()-start >= c.TotalCompressedSize() {
				return manifestCorrupt(ctx, errors.New("first Parquet data page outside column chunk"))
			}
			if hasDataPage && c.HasDictionaryPage() && c.DataPageOffset() == start {
				return manifestCorrupt(ctx, errors.New("Parquet dictionary and data page share an offset"))
			}
			if size := c.TotalCompressedSize(); size > 0 {
				firstPage = min(firstPage, start)
				compressed += size
				extents = append(extents, extent{start, start + size})
			}
			n := c.TotalUncompressedSize()
			if n < 0 || n > flatLimit-bytes {
				return flatBound(ctx)
			}
			size := c.TotalCompressedSize()
			pageRoom := min(n, size)
			var dataRoom int64
			if hasDataPage {
				dataRoom = size - (c.DataPageOffset() - start)
			}
			var dictionaryRoom int32
			if c.HasDictionaryPage() {
				dictionaryRoom = 1
			}
			encodings := make(map[parquet.Encoding]bool)
			var plainDictionaryValues bool
			for _, encoding := range m.Encodings {
				if parquet.Encoding(encoding) == parquet.Encodings.Plain || parquet.Encoding(encoding) == parquet.Encodings.PlainDict {
					plainDictionaryValues = true
				}
				if c.Type() == parquet.Types.FixedLenByteArray && parquet.Encoding(encoding) == parquet.Encodings.DeltaByteArray {
					return flatRefusal(ctx, "delta byte array encoding on a fixed-width Parquet column")
				}
				if len(m.EncodingStats) != 0 {
					encodings[parquet.Encoding(encoding)] = true
				}
			}
			if c.HasDictionaryPage() && !plainDictionaryValues {
				return manifestCorrupt(ctx, errors.New("Parquet dictionary offset without a dictionary value encoding"))
			}
			for _, stat := range m.EncodingStats {
				if stat == nil || stat.Count < 0 || int64(stat.Count) > pageRoom {
					return manifestCorrupt(ctx, errors.New("impossible Parquet page encoding count"))
				}
				if stat.Count > 0 && !encodings[parquet.Encoding(stat.Encoding)] {
					return manifestCorrupt(ctx, errors.New("Parquet page uses an encoding absent from its column chunk"))
				}
				pageRoom -= int64(stat.Count)
				switch stat.PageType {
				case file.PageTypeDataPage, file.PageTypeDataPageV2:
					encoding := parquet.Encoding(stat.Encoding)
					if stat.Count > 0 {
						switch encoding {
						case parquet.Encodings.RLE:
							if c.Type() != parquet.Types.Boolean {
								return manifestCorrupt(ctx, errors.New("RLE Parquet data values require a Boolean column"))
							}
						case parquet.Encodings.DeltaBinaryPacked:
							if c.Type() != parquet.Types.Int32 && c.Type() != parquet.Types.Int64 {
								return manifestCorrupt(ctx, errors.New("delta-packed Parquet page requires an integer column"))
							}
						case parquet.Encodings.DeltaLengthByteArray:
							if c.Type() != parquet.Types.ByteArray {
								return manifestCorrupt(ctx, errors.New("delta-length Parquet page requires a byte array column"))
							}
						case parquet.Encodings.DeltaByteArray:
							if c.Type() != parquet.Types.ByteArray && c.Type() != parquet.Types.FixedLenByteArray {
								return manifestCorrupt(ctx, errors.New("delta byte array Parquet page requires a byte array or fixed byte array column"))
							}
						case parquet.Encodings.ByteStreamSplit:
							switch c.Type() {
							case parquet.Types.Int32, parquet.Types.Int64, parquet.Types.Float, parquet.Types.Double, parquet.Types.FixedLenByteArray:
							default:
								return manifestCorrupt(ctx, errors.New("byte-stream split Parquet page has an incompatible column type"))
							}
						}
					}
					if stat.Count > 0 && !c.HasDictionaryPage() && (encoding == parquet.Encodings.PlainDict || encoding == parquet.Encodings.RLEDict) {
						return manifestCorrupt(ctx, errors.New("dictionary-encoded Parquet data page has no dictionary offset"))
					}
					if int64(stat.Count) > dataRoom {
						return manifestCorrupt(ctx, errors.New("declared Parquet data pages exceed bytes after their first offset"))
					}
					dataRoom -= int64(stat.Count)
				case file.PageTypeDictionaryPage:
					encoding := parquet.Encoding(stat.Encoding)
					if stat.Count > 0 && encoding != parquet.Encodings.Plain && encoding != parquet.Encodings.PlainDict {
						return manifestCorrupt(ctx, errors.New("Parquet dictionary values do not use a plain encoding"))
					}
					if stat.Count > dictionaryRoom {
						return manifestCorrupt(ctx, errors.New("Parquet dictionary page count disagrees with chunk offsets"))
					}
					dictionaryRoom -= stat.Count
				}
			}
			if (n == 0) != (size == 0) || c.Compression() == compress.Codecs.Uncompressed && n != size {
				return manifestCorrupt(ctx, errors.New("inconsistent Parquet column chunk byte counts"))
			}
			bytes += n
		}
		if g.NumRows() > 0 && group.FileOffset != nil && *group.FileOffset != firstPage {
			return manifestCorrupt(ctx, errors.New("Parquet row group offset differs from first physical page"))
		}
		if group.TotalByteSize != bytes-groupStart || (group.TotalCompressedSize != nil && *group.TotalCompressedSize != compressed) {
			return manifestCorrupt(ctx, errors.New("Parquet row group sizes differ from column chunks"))
		}
	}
	if rows != r.NumRows() {
		return flatRefusal(ctx, "row groups do not cover file")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	slices.SortFunc(extents, func(a, b extent) int { return cmp.Compare(a.start, b.start) })
	for i := 1; i < len(extents); i++ {
		if extents[i].start < extents[i-1].end {
			return manifestCorrupt(ctx, errors.New("overlapping Parquet chunk, page index or Bloom filter"))
		}
	}
	return ctx.Err()
}

// flatOrder checks each Parquet position has a user field ID and agrees with Arrow before resolving targets by ID.
// The returned -1 positions are optional fields absent from the physical file, never name-based fallbacks.
func flatOrder(ctx context.Context, physical *schema.Schema, decoded *arrow.Schema, target *pb.Schema) ([]int, error) {
	if decoded.NumFields() != physical.NumColumns() {
		return nil, flatRefusal(ctx, "Arrow and Parquet column counts differ")
	}
	ids := map[int32]int{}
	for i, c := range physical.Columns() {
		id := c.SchemaNode().FieldID()
		if id > iceberg.MaxStructFieldID {
			return nil, flatRefusal(ctx, "reserved Iceberg metadata column in flat data file")
		}
		f := decoded.Field(i)
		aid, ok := f.Metadata.GetValue("PARQUET:field_id")
		if _, dup := ids[id]; dup || id <= 0 || !ok || aid != strconv.FormatInt(int64(id), 10) || c.Name() != f.Name {
			return nil, flatRefusal(ctx, "ambiguous or missing Parquet field identity")
		}
		logical := c.LogicalType()
		var matches bool
		switch c.PhysicalType() {
		case parquet.Types.Float:
			matches = f.Type.ID() == arrow.FLOAT32 && logical.IsNone()
		case parquet.Types.Double:
			matches = f.Type.ID() == arrow.FLOAT64 && logical.IsNone()
		case parquet.Types.Boolean:
			matches = f.Type.ID() == arrow.BOOL && logical.IsNone()
		case parquet.Types.Int32:
			switch f.Type.ID() {
			case arrow.INT32:
				matches = logical.IsNone() || logical.Equals(schema.NewIntLogicalType(32, true))
			case arrow.DATE32:
				matches = logical.Equals(schema.DateLogicalType{})
			}
		case parquet.Types.Int64:
			switch f.Type.ID() {
			case arrow.INT64:
				matches = logical.IsNone() || logical.Equals(schema.NewIntLogicalType(64, true))
			case arrow.TIME64:
				matches = arrow.TypeEqual(f.Type, arrow.FixedWidthTypes.Time64us) &&
					logical.Equals(schema.NewTimeLogicalType(false, schema.TimeUnitMicros))
			case arrow.TIMESTAMP:
				kind := timestampKind(f.Type)
				matches = kind != 0 && logical.Equals(schema.NewTimestampLogicalType(kind == pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ, schema.TimeUnitMicros))
			}
		case parquet.Types.ByteArray:
			switch f.Type.ID() {
			case arrow.STRING, arrow.LARGE_STRING:
				matches = logical.Equals(schema.StringLogicalType{})
			case arrow.BINARY, arrow.LARGE_BINARY:
				matches = logical.IsNone()
			}
		case parquet.Types.FixedLenByteArray:
			matches = c.TypeLength() == 16 && logical.Equals(schema.UUIDLogicalType{}) && arrow.TypeEqual(f.Type, extensions.NewUUIDType())
			if t, ok := f.Type.(*arrow.FixedSizeBinaryType); ok {
				matches = logical.IsNone() && t.ByteWidth == c.TypeLength()
			}
		}
		if d, ok := f.Type.(*arrow.Decimal128Type); ok {
			matches = decimalPhysical(c, d)
		}
		if !matches || f.Nullable != (c.MaxDefinitionLevel() != 0) {
			return nil, flatRefusal(ctx, "unsupported physical column type or requiredness")
		}
		ids[id] = i
	}
	order := make([]int, len(target.Fields))
	for j, f := range target.Fields {
		k := f.Type.GetPrimitive()
		switch k {
		case pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT32, pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64:
		case pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN, pb.PrimitiveType_PRIMITIVE_TYPE_INT32,
			pb.PrimitiveType_PRIMITIVE_TYPE_INT64, pb.PrimitiveType_PRIMITIVE_TYPE_STRING, pb.PrimitiveType_PRIMITIVE_TYPE_BINARY,
			pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP, pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ,
			pb.PrimitiveType_PRIMITIVE_TYPE_DATE, pb.PrimitiveType_PRIMITIVE_TYPE_TIME, pb.PrimitiveType_PRIMITIVE_TYPE_UUID:
		default:
			if f.Type.GetFixedBytes() == 0 && f.Type.GetDecimal() == nil {
				return nil, flatRefusal(ctx, "unsupported target column type")
			}
			if f.Type.GetFixedBytes() > flatFixedWidth {
				return nil, flatBound(ctx)
			}
		}
		i, ok := ids[f.Id]
		if !ok {
			if f.Required {
				return nil, flatRefusal(ctx, "required field absent from Parquet file")
			}
			order[j] = -1
			continue
		}
		src := decoded.Field(i)
		if (f.Required && src.Nullable) || !flatCompatible(src.Type, f.Type) {
			return nil, flatRefusal(ctx, "incompatible Parquet field type or requiredness")
		}
		order[j] = i
	}
	return order, nil
}

// decimalPhysical requires the exact annotation and an Iceberg decimal encoding of sufficient precision.
// The flat profile accepts integer storage and minimum-width fixed storage, not arbitrary byte arrays.
func decimalPhysical(c *schema.Column, d *arrow.Decimal128Type) bool {
	if d.Precision < 1 || d.Precision > 38 || d.Scale < 0 || d.Scale > d.Precision ||
		!c.LogicalType().Equals(schema.NewDecimalLogicalType(d.Precision, d.Scale)) {
		return false
	}
	switch c.PhysicalType() {
	case parquet.Types.Int32:
		return d.Precision <= 9
	case parquet.Types.Int64:
		return d.Precision <= 18
	case parquet.Types.FixedLenByteArray:
		return c.TypeLength() == int(pqarrow.DecimalSize(d.Precision))
	}
	return false
}

// timestampKind distinguishes microsecond wall time from UTC instants, refusing other units and named zones.
func timestampKind(typ arrow.DataType) pb.PrimitiveType {
	t, ok := typ.(*arrow.TimestampType)
	if ok && t.Unit == arrow.Microsecond {
		switch t.TimeZone {
		case "":
			return pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP
		case "UTC":
			return pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ
		}
	}
	return 0
}

// flatCompatible accepts identity, signed integer and float widening, and decimal precision widening at the same scale.
// Float widening also requires each non-NULL cell to be non-NaN.
func flatCompatible(typ arrow.DataType, target *pb.DataType) bool {
	if d := target.GetDecimal(); d != nil {
		t, ok := typ.(*arrow.Decimal128Type)
		return ok && t.Precision <= int32(d.Precision) && t.Scale == int32(d.Scale)
	}
	if width := target.GetFixedBytes(); width != 0 {
		t, ok := typ.(*arrow.FixedSizeBinaryType)
		return ok && t.ByteWidth == int(width)
	}
	dest := target.GetPrimitive()
	src := typ.ID()
	switch dest {
	case pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT32:
		return src == arrow.FLOAT32
	case pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64:
		return src == arrow.FLOAT32 || src == arrow.FLOAT64
	case pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP, pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ:
		return timestampKind(typ) == dest
	case pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN:
		return src == arrow.BOOL
	case pb.PrimitiveType_PRIMITIVE_TYPE_INT32:
		return src == arrow.INT32
	case pb.PrimitiveType_PRIMITIVE_TYPE_INT64:
		return src == arrow.INT32 || src == arrow.INT64
	case pb.PrimitiveType_PRIMITIVE_TYPE_STRING:
		return src == arrow.STRING || src == arrow.LARGE_STRING
	case pb.PrimitiveType_PRIMITIVE_TYPE_BINARY:
		return src == arrow.BINARY || src == arrow.LARGE_BINARY
	case pb.PrimitiveType_PRIMITIVE_TYPE_DATE:
		return src == arrow.DATE32
	case pb.PrimitiveType_PRIMITIVE_TYPE_TIME:
		return src == arrow.TIME64
	case pb.PrimitiveType_PRIMITIVE_TYPE_UUID:
		return src == arrow.EXTENSION // flatOrder accepts only the UUID extension.
	}
	return false
}

// flatCell projects one scalar, borrowing any text or binary payload from rec until the record reader advances.
// The caller must detach those payloads to retain the scalar. Decimals retain their full unscaled coefficient
// and are checked against their stored precision even when the selected field is wider.
// A widened float preserves its value, including signed zero and infinities; it does not translate NaN payloads.
func flatCell(ctx context.Context, rec arrow.RecordBatch, col, row int, f *pb.Field) (*pb.Scalar, error) {
	cell := &pb.Scalar{Type: f.Type}
	if col < 0 || rec.Column(col).IsNull(row) {
		if f.Required {
			return nil, flatRefusal(ctx, "NULL in required Parquet field")
		}
		cell.Value = &pb.Scalar_Null{Null: &pb.Null{}}
		return cell, nil
	}
	switch a := rec.Column(col).(type) {
	case *array.Decimal128:
		n := a.Value(row)
		text := decimaltext.FromWords(n.HighBits(), n.LowBits())
		if len(strings.TrimPrefix(text, "-")) > int(a.DataType().(*arrow.Decimal128Type).Precision) {
			return nil, manifestCorrupt(ctx, errors.New("Parquet decimal exceeds declared precision"))
		}
		cell.Value = &pb.Scalar_Decimal{Decimal: text}
	case *array.Float32:
		v := a.Value(row)
		if f.Type.GetPrimitive() == pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64 {
			wide := float64(v)
			if math.IsNaN(wide) {
				return nil, flatRefusal(ctx, "cannot promote a Parquet NaN payload to double")
			}
			cell.Value = &pb.Scalar_Float64Bits{Float64Bits: math.Float64bits(wide)}
		} else {
			cell.Value = &pb.Scalar_Float32Bits{Float32Bits: math.Float32bits(v)}
		}
	case *array.Float64:
		cell.Value = &pb.Scalar_Float64Bits{Float64Bits: math.Float64bits(a.Value(row))}
	case *array.Boolean:
		cell.Value = &pb.Scalar_Boolean{Boolean: a.Value(row)}
	case *array.Int32:
		cell.Value = &pb.Scalar_Integer{Integer: int64(a.Value(row))}
	case *array.Date32:
		cell.Value = &pb.Scalar_Temporal{Temporal: int64(a.Value(row))}
	case *extensions.UUIDArray:
		id := a.Value(row)
		cell.Value = &pb.Scalar_Uuid{Uuid: id[:]}
	case *array.Time64:
		us := int64(a.Value(row))
		if us < 0 || us >= 86400000000 {
			return nil, manifestCorrupt(ctx, errors.New("Parquet TIME outside the microsecond day"))
		}
		cell.Value = &pb.Scalar_Temporal{Temporal: us}
	case *array.Timestamp:
		cell.Value = &pb.Scalar_Temporal{Temporal: int64(a.Value(row))}
	case *array.Int64:
		cell.Value = &pb.Scalar_Integer{Integer: a.Value(row)}
	case *array.String:
		cell.Value = &pb.Scalar_Text{Text: a.Value(row)}
	case *array.LargeString:
		cell.Value = &pb.Scalar_Text{Text: a.Value(row)}
	case *array.Binary:
		cell.Value = &pb.Scalar_Binary{Binary: a.Value(row)}
	case *array.FixedSizeBinary:
		cell.Value = &pb.Scalar_Binary{Binary: a.Value(row)}
	case *array.LargeBinary:
		cell.Value = &pb.Scalar_Binary{Binary: a.Value(row)}
	default:
		return nil, flatRefusal(ctx, "Arrow array disagrees with flat schema")
	}
	if !utf8.ValidString(cell.GetText()) {
		return nil, manifestCorrupt(ctx, errors.New("invalid UTF-8 in Parquet string field"))
	}
	return cell, nil
}
