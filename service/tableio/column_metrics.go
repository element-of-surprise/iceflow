package tableio

import (
	"bytes"
	"encoding/binary"
	"math"
	"strconv"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	ice "github.com/apache/iceberg-go"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/staging"
	"github.com/gostdlib/base/values/immutable"
	"github.com/gostdlib/base/values/isset"
)

// FlatColumnMetrics gives per-file Iceberg counts and compressed column-chunk bytes for one flat data field.
type FlatColumnMetrics struct {
	// Values counts all positions including NULLs; Nulls counts just the NULL positions.
	Values, Nulls int64
	// NaNs counts non-NULL NaN values in a float or double column, including zero; it is unset for other types.
	NaNs isset.Int64
	// Bytes sums Parquet total_compressed_size, including page headers and dictionary pages, excluding the file
	// header, footer, separate indexes and bloom filters.
	Bytes int64
}

// flatMetrics holds a completed, file-local inventory and the first page offset of each nonempty row group.
type flatMetrics struct {
	seal      staging.Content
	columns   immutable.Map[int32, FlatColumnMetrics]
	splits    []int64
	low, high map[int][]byte
}

// Columns returns the file's metrics by stable data field ID, independent of display names and partition field IDs.
// Counts come from the encoded Arrow record; chunk sizes come from the writer's finalized metadata. A zero file
// has no metrics. They grant no authority, do not describe the whole table, and contain no lower or upper bounds.
func (f FlatPartitionFile) Columns() immutable.Map[int32, FlatColumnMetrics] {
	if f.metrics == nil {
		return immutable.Map[int32, FlatColumnMetrics]{}
	}
	return f.metrics.columns
}

// collect reconciles the bound record with the trusted writer's row groups before delivering any metrics. It is
// not a parser or validator of an arbitrary footer. Failure after seal still requires disposal of the staged file.
func (m *flatMetrics) collect(ctx context.Context, r arrow.RecordBatch, meta *metadata.FileMetaData, size int64) error {
	bad := func() error {
		return errors.E(ctx, errors.CatInternal, errors.TypeInternal, errors.New("written Parquet metadata disagrees with flat record"))
	}
	if meta == nil || meta.Schema == nil || meta.NumColumns() != int(r.NumCols()) || meta.GetNumRows() != r.NumRows() {
		return bad()
	}
	columns := make(map[int32]FlatColumnMetrics, r.NumCols())
	low, high := make(map[int][]byte), make(map[int][]byte)
	ids := make([]int32, r.NumCols())
	for i, col := range r.Columns() {
		if err := ctx.Err(); err != nil {
			return err
		}
		field := r.Schema().Field(i)
		c := meta.Schema.Column(i)
		id := c.SchemaNode().FieldID()
		text, ok := field.Metadata.GetValue("PARQUET:field_id")
		if _, seen := columns[id]; seen || !ok || id <= 0 || text != strconv.FormatInt(int64(id), 10) || c.Name() != field.Name {
			return bad()
		}
		ids[i] = id
		metric := FlatColumnMetrics{Values: int64(col.Len()), Nulls: int64(col.NullN())}
		lo, hi, nans, err := columnEndpoints(col)
		if err != nil {
			return errors.E(ctx, errors.CatInternal, errors.TypeInternal, err)
		}
		metric.NaNs = nans
		if lo != nil {
			low[int(id)], high[int(id)] = lo, hi
		}
		columns[id] = metric
	}
	var rows, total int64
	var splits []int64
	for i := range meta.NumRowGroups() {
		g := meta.RowGroup(i)
		if g.NumRows() < 0 || g.NumRows() > r.NumRows()-rows || g.NumColumns() != len(ids) {
			return bad()
		}
		rows += g.NumRows()
		for j, id := range ids {
			if err := ctx.Err(); err != nil {
				return err
			}
			c, err := g.ColumnChunk(j)
			if err != nil {
				return errors.E(ctx, errors.CatInternal, errors.TypeInternal, err)
			}
			if j == 0 && g.NumRows() != 0 {
				start := c.DataPageOffset()
				if c.HasDictionaryPage() {
					start = c.DictionaryPageOffset()
				}
				if start < 4 || start >= size || len(splits) > 0 && start <= splits[len(splits)-1] {
					return bad()
				}
				splits = append(splits, start)
			}
			n := c.TotalCompressedSize()
			if c.NumValues() != g.NumRows() || n < 0 || n > size-total {
				return bad()
			}
			total += n
			v := columns[id]
			v.Bytes += n
			columns[id] = v
		}
	}
	if rows != r.NumRows() {
		return bad()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	m.columns, m.splits, m.low, m.high = immutable.NewMap(columns), splits, low, high
	return nil
}

// columnEndpoints returns owned single-value encodings of the file's extrema. Decimal comparisons use signed
// coefficients, not rounded floating values. UUIDs are ordered as unsigned bytes, independently of the host.
func columnEndpoints(col arrow.Array) ([]byte, []byte, isset.Int64, error) {
	var nans isset.Int64
	switch a := col.(type) {
	case *array.Decimal128:
		lo, hi := endpointRows(a, func(i, j int) int { return a.Value(i).Cmp(a.Value(j)) })
		if lo < 0 {
			return nil, nil, nans, nil
		}
		encode := func(v decimal128.Num) ([]byte, error) { return (ice.DecimalLiteral{Val: v}).MarshalBinary() }
		lower, err := encode(a.Value(lo))
		if err != nil {
			return nil, nil, nans, err
		}
		upper, err := encode(a.Value(hi))
		return lower, upper, nans, err
	case *extensions.UUIDArray:
		buf := a.Storage().(*array.FixedSizeBinary)
		lower, upper := byteEndpoints(a, buf.Value)
		return lower, upper, nans, nil
	case *array.FixedSizeBinary:
		lower, upper := byteEndpoints(a, a.Value)
		return lower, upper, nans, nil
	case *array.Binary:
		lower, upper := byteEndpoints(a, a.Value)
		return lower, upper, nans, nil
	case *array.String:
		lo, hi := endpointRows(a, func(i, j int) int { return strings.Compare(a.Value(i), a.Value(j)) })
		if lo < 0 {
			return nil, nil, nans, nil
		}
		return []byte(a.Value(lo)), []byte(a.Value(hi)), nans, nil
	}
	lo, hi, nans := fixedEndpoints(col)
	return lo, hi, nans, nil
}

// byteEndpoints copies the unsigned lexicographic endpoints, distinguishing an empty value from an absent bound.
func byteEndpoints(col arrow.Array, value func(int) []byte) ([]byte, []byte) {
	lo, hi := endpointRows(col, func(i, j int) int { return bytes.Compare(value(i), value(j)) })
	if lo < 0 {
		return nil, nil
	}
	return append([]byte{}, value(lo)...), append([]byte{}, value(hi)...)
}

// endpointRows selects the first non-NULL minimum and maximum, or two negative positions for no values.
// Only a value above the minimum can be a new maximum.
func endpointRows(col arrow.Array, compare func(int, int) int) (int, int) {
	lo, hi := -1, -1
	for i := range col.Len() {
		if col.IsNull(i) {
			continue
		}
		if lo < 0 {
			lo, hi = i, i
			continue
		}
		if cmp := compare(i, lo); cmp < 0 {
			lo = i
		} else if cmp > 0 && compare(i, hi) > 0 {
			hi = i
		}
	}
	return lo, hi
}

// fixedEndpoints encodes measured Boolean, numeric and temporal bounds at the original width. Staged temporal
// arrays already carry epoch days or microseconds. Only floating columns have a NaN count, even when it is zero.
func fixedEndpoints(col arrow.Array) ([]byte, []byte, isset.Int64) {
	var nans isset.Int64
	var lo, hi uint64
	var width int
	var ok bool
	switch a := col.(type) {
	case *array.Boolean:
		var seenFalse, seenTrue bool
		for i := range a.Len() {
			if a.IsNull(i) {
				continue
			}
			if a.Value(i) {
				seenTrue = true
			} else {
				seenFalse = true
			}
			if seenFalse && seenTrue {
				return []byte{0}, []byte{1}, nans
			}
		}
		if seenFalse || seenTrue {
			v := byte(booleanRank(seenTrue))
			return []byte{v}, []byte{v}, nans
		}
		return nil, nil, nans
	case *array.Int32:
		l, h, found, _ := extrema(a, a.Value)
		lo, hi, width, ok = uint64(l), uint64(h), 4, found
	case *array.Date32:
		l, h, found, _ := extrema(a, a.Value)
		lo, hi, width, ok = uint64(l), uint64(h), 4, found
	case *array.Int64:
		l, h, found, _ := extrema(a, a.Value)
		lo, hi, width, ok = uint64(l), uint64(h), 8, found
	case *array.Time64:
		l, h, found, _ := extrema(a, a.Value)
		lo, hi, width, ok = uint64(l), uint64(h), 8, found
	case *array.Timestamp:
		l, h, found, _ := extrema(a, a.Value)
		lo, hi, width, ok = uint64(l), uint64(h), 8, found
	case *array.Float32:
		l, h, found, n := extrema(a, a.Value)
		lo, hi, width, ok, nans = uint64(math.Float32bits(l)), uint64(math.Float32bits(h)), 4, found, nans.Set(n)
	case *array.Float64:
		l, h, found, n := extrema(a, a.Value)
		lo, hi, width, ok, nans = math.Float64bits(l), math.Float64bits(h), 8, found, nans.Set(n)
	}
	if !ok {
		return nil, nil, nans
	}
	return binary.LittleEndian.AppendUint64(nil, lo)[:width:width], binary.LittleEndian.AppendUint64(nil, hi)[:width:width], nans
}

// extrema skips NULLs and counts but excludes NaNs. Go's min and max distinguish the two signs of zero.
func extrema[T ~int32 | ~int64 | float32 | float64](col arrow.Array, value func(int) T) (lo, hi T, ok bool, nans int64) {
	for i := range col.Len() {
		if !col.IsValid(i) {
			continue
		}
		v := value(i)
		if v != v {
			nans++
			continue
		}
		if !ok {
			lo, hi, ok = v, v, true
		} else {
			lo, hi = min(lo, v), max(hi, v)
		}
	}
	return
}

// countNaNs counts NaNs at valid positions in one bounded floating-point column, leaving the values untouched.
func countNaNs[T float32 | float64](col arrow.Array, values []T) int64 {
	var n int64
	for i, v := range values {
		if col.IsValid(i) && math.IsNaN(float64(v)) {
			n++
		}
	}
	return n
}
