package tableio

import (
	"slices"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	ice "github.com/apache/iceberg-go"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// columnClaims retains the remaining declared NULL and NaN counts by physical column index for one file read.
type columnClaims struct{ nulls, nans map[int]int64 }

// checkRewriteSplits accepts an omitted list or distinct, increasing starts drawn from nonempty row groups.
// Both pinned Iceberg writers identify each such group by the first schema column's dictionary or data page.
// The caller has validated the footer, including column presence, page order and disjoint chunk extents.
// Thus each physical start can match at most once, even when footer groups are not in file-offset order.
// Cancellation is checked before inspecting the split list, between comparisons and before inspecting each group.
func checkRewriteSplits(ctx context.Context, r *file.Reader, splits []int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(splits) == 0 {
		return nil
	}
	if len(splits) > r.NumRowGroups() {
		return flatRefusal(ctx, "rewrite split list exceeds the Parquet row group count")
	}
	for i := 1; i < len(splits); i++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		if splits[i] <= splits[i-1] {
			return flatRefusal(ctx, "rewrite requires distinct increasing Parquet row group split starts")
		}
	}
	matched := 0
	for _, group := range r.MetaData().RowGroups {
		if err := ctx.Err(); err != nil {
			return err
		}
		if group.NumRows == 0 {
			continue
		}
		m := group.Columns[0].MetaData
		start := m.DataPageOffset
		if m.DictionaryPageOffset != nil {
			start = *m.DictionaryPageOffset
		}
		if _, ok := slices.BinarySearch(splits, start); ok {
			matched++
			if matched == len(splits) {
				return nil
			}
		}
	}
	return flatRefusal(ctx, "rewrite split does not match a nonempty Parquet row group start")
}

// readColumnClaims binds optional counts to physical IDs after flatOrder checked those IDs. A projected field
// synthesized as NULL cannot satisfy a claim for a missing physical column. It rejects counts impossible for
// the physical column or row total before the first group is decoded. Column bytes exclude the footer and are
// summed directly from the plaintext chunk metadata whose presence, dimensions and extents checkFlatFile validated.
// Binding checks cancellation before inspecting the descriptor and between columns and claims; no partial claims escape.
func readColumnClaims(ctx context.Context, r *file.Reader, f ice.DataFile) (columnClaims, error) {
	var out columnClaims
	if err := ctx.Err(); err != nil {
		return out, err
	}
	if f == nil {
		return out, nil
	}
	sizes, values, nulls, nans := f.ColumnSizes(), f.ValueCounts(), f.NullValueCounts(), f.NaNValueCounts()
	if len(sizes)+len(values)+len(nulls)+len(nans) == 0 {
		return out, nil
	}
	bad := func() error {
		return manifestCorrupt(ctx, errors.New("manifest column metrics differ from Parquet footer"))
	}
	positions := make(map[int]int, r.MetaData().Schema.NumColumns())
	for j, c := range r.MetaData().Schema.Columns() {
		if err := ctx.Err(); err != nil {
			return columnClaims{}, err
		}
		positions[int(c.SchemaNode().FieldID())] = j
	}
	for id, n := range values {
		if err := ctx.Err(); err != nil {
			return columnClaims{}, err
		}
		if _, ok := positions[id]; !ok || n != r.NumRows() {
			return columnClaims{}, bad()
		}
	}
	for id, n := range sizes {
		if err := ctx.Err(); err != nil {
			return columnClaims{}, err
		}
		j, ok := positions[id]
		if !ok {
			return columnClaims{}, bad()
		}
		var total int64
		for _, group := range r.MetaData().RowGroups {
			if err := ctx.Err(); err != nil {
				return columnClaims{}, err
			}
			total += group.Columns[j].MetaData.TotalCompressedSize
		}
		if n != total {
			return columnClaims{}, bad()
		}
	}
	bind := func(counts map[int]int64, nan bool) (map[int]int64, error) {
		if len(counts) == 0 {
			return nil, nil
		}
		result := make(map[int]int64)
		for id, n := range counts {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			j, ok := positions[id]
			if !ok || n < 0 || n > r.NumRows() {
				return nil, bad()
			}
			if n > 0 {
				col := r.MetaData().Schema.Column(j)
				if nan && col.PhysicalType() != parquet.Types.Float && col.PhysicalType() != parquet.Types.Double ||
					!nan && col.MaxDefinitionLevel() == 0 {
					return nil, bad()
				}
			}
			result[j] = n
		}
		return result, nil
	}
	var err error
	if out.nulls, err = bind(nulls, false); err != nil {
		return columnClaims{}, err
	}
	if out.nans, err = bind(nans, true); err != nil {
		return columnClaims{}, err
	}
	if !out.possible(r.NumRows()) {
		return columnClaims{}, bad()
	}
	return out, nil
}

// consume subtracts observed counts from one physical record; NULL positions never count as NaNs.
func (c columnClaims) consume(r arrow.RecordBatch) {
	for j := range c.nulls {
		c.nulls[j] -= int64(r.Column(j).NullN())
	}
	for j := range c.nans {
		switch col := r.Column(j).(type) {
		case *array.Float32:
			c.nans[j] -= countNaNs(col, col.Float32Values())
		case *array.Float64:
			c.nans[j] -= countNaNs(col, col.Float64Values())
		}
	}
}

// possible reports whether the remaining rows could satisfy each column's unconsumed counts. A NULL cannot be a NaN.
// With zero rows remaining, every supplied count must have been consumed exactly.
func (c columnClaims) possible(rows int64) bool {
	for _, n := range c.nulls {
		if n < 0 || n > rows {
			return false
		}
	}
	for j, n := range c.nans {
		if n < 0 || n > rows-c.nulls[j] {
			return false
		}
	}
	return true
}
