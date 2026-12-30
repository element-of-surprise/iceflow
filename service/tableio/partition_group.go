package tableio

import (
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/staging"
	"github.com/gostdlib/base/values/isset"
)

// StagePartitions stages one disposable file per distinct supported partition. The complete input must fit the
// flat format bounds, and the number of groups must fit maxFiles, before file creation. A valid empty image needs
// no file. Files follow each key's first appearance and preserve input order within each key. The caller owns all
// returned files on success. Each reserves ceiling bytes separately; the scope and ledger may still refuse. On any
// failure, closes all files created by this call, joins cleanup errors and returns no list; the caller's scope owns
// any refused cleanup. It does not close the scope, upload, publish or establish row provenance.
func (rows FlatTable) StagePartitions(ctx context.Context, scope staging.Scope, ceiling int64, maxFiles int) ([]FlatPartitionFile, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	l := rows.Layout
	if maxFiles <= 0 || scope == (staging.Scope{}) || l.table.IsZero() || !l.schema.Equal(rows.Schema) {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("partition staging needs a layout, matching schema, scope and positive file limit"))
	}
	if l.void {
		return nil, flatRefusal(ctx, "cannot stage a void partition spec as an empty tuple")
	}
	a := parquetStage{schema: l.schema, batch: rows.Batch, scope: scope, bytes: ceiling, schemaOrder: true}
	record, err := a.record(ctx)
	if err != nil {
		return nil, err
	}
	defer record.Release()
	groups, err := l.groupRows(ctx, record, maxFiles)
	if err != nil {
		return nil, err
	}
	files := make([]FlatPartitionFile, 0, len(groups))
	fail := func(cause error) ([]FlatPartitionFile, error) {
		for _, f := range files {
			cause = errors.Join(cause, f.File.Close(context.WithoutCancel(ctx)))
		}
		return nil, cause
	}
	for _, group := range groups {
		if err := ctx.Err(); err != nil {
			return fail(err)
		}
		var f FlatPartitionFile
		if len(groups) == 1 {
			f, err = l.stageRecord(ctx, record, scope, ceiling)
		} else {
			f, err = l.stageGroup(ctx, record, group, a)
		}
		if err != nil {
			return fail(err)
		}
		files = append(files, f)
	}
	if err := ctx.Err(); err != nil {
		return fail(err)
	}
	return files, nil
}

// partitionRows holds a contiguous half-open row range until a gap requires explicit stable positions.
type partitionRows struct {
	start, end int32
	positions  []int32
}

// append adds a later position from the bounded input record, expanding the initial range only at the first gap.
func (g *partitionRows) append(i int32) {
	if g.positions == nil {
		if i == g.end {
			g.end++
			return
		}
		g.positions = make([]int32, g.end-g.start, g.end-g.start+1)
		for j := range g.positions {
			g.positions[j] = g.start + int32(j)
		}
	}
	g.positions = append(g.positions, i)
}

// groupRows returns stable positions grouped by first occurrence, distinguishing NULL from integer zero.
// One or two distinct identities need no map. A contiguous group needs no position array.
func (l FlatLayout) groupRows(ctx context.Context, record arrow.RecordBatch, limit int) ([]partitionRows, error) {
	if record.NumRows() == 0 {
		return nil, nil
	}
	at, _, err := l.identityColumn(ctx, record)
	if err != nil {
		return nil, err
	}
	if at == nil {
		return []partitionRows{{end: int32(record.NumRows())}}, nil
	}
	var byKey map[isset.Int64]int
	var first [2]isset.Int64
	var groups []partitionRows
	for i := range int(record.NumRows()) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		k := at(i)
		n := len(groups)
		if byKey == nil {
			for j := range groups {
				if first[j] == k {
					n = j
					break
				}
			}
		} else if j, ok := byKey[k]; ok {
			n = j
		}
		if n == len(groups) {
			if n == limit {
				return nil, flatBound(ctx)
			}
			if n < len(first) {
				first[n] = k
			} else {
				if byKey == nil {
					byKey = map[isset.Int64]int{first[0]: 0, first[1]: 1}
				}
				byKey[k] = n
			}
			groups = append(groups, partitionRows{start: int32(i), end: int32(i + 1)})
		} else {
			groups[n].append(int32(i))
		}
	}
	return groups, nil
}

// stageGroup slices a contiguous partition or gathers scattered positions, releasing its Arrow references after encoding.
func (l FlatLayout) stageGroup(ctx context.Context, r arrow.RecordBatch, g partitionRows, a parquetStage) (FlatPartitionFile, error) {
	if g.positions == nil {
		part := r.NewSlice(int64(g.start), int64(g.end))
		defer part.Release()
		return l.stageRecord(ctx, part, a.scope, a.bytes)
	}
	b := array.NewInt32Builder(memory.DefaultAllocator)
	defer b.Release()
	b.AppendValues(g.positions, nil)
	indices := b.NewArray()
	defer indices.Release()
	cols := make([]arrow.Array, 0, r.NumCols())
	defer func() {
		for _, col := range cols {
			col.Release()
		}
	}()
	for _, col := range r.Columns() {
		if err := ctx.Err(); err != nil {
			return FlatPartitionFile{}, err
		}
		v, err := compute.TakeArray(ctx, col, indices)
		if err != nil {
			if ctx.Err() != nil {
				return FlatPartitionFile{}, errors.Join(ctx.Err(), err)
			}
			return FlatPartitionFile{}, errors.E(ctx, errors.CatInternal, errors.TypeInternal, err)
		}
		cols = append(cols, v)
	}
	part := array.NewRecordBatch(r.Schema(), cols, int64(len(g.positions)))
	defer part.Release()
	return l.stageRecord(ctx, part, a.scope, a.bytes)
}
