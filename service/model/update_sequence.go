package model

import (
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/gostdlib/base/values/sizes"
)

// sequenceProfile selects the allowed mutation kinds before binding a frozen request's writers.
type sequenceProfile uint8

const (
	updatesOnly sequenceProfile = iota
	updatesAndDeletes
	inlineAppends
	queryAppends
	deletesOnly
)

// UpdateSequence selects up to 64 ordered UPDATE and constraint-mode operations on one declared writer, without
// declared reads or results. At least one UPDATE must name that writer; every UPDATE must do so. The returned
// slice has one position per operation: nil selects that position's UPDATE through [Request.UpdateAt], otherwise
// the element is a caller-owned mode change. At most 64 total constraint references are copied. Table UUIDs in
// mode changes still need to be resolved against the selected catalog. No row or access check is performed.
func (r Request) UpdateSequence() (TableName, []*pb.SetConstraintMode, bool) {
	return r.rowSequence(updatesOnly)
}

// MixedSequence selects the same bounds and mode positions as [Request.UpdateSequence], but requires both
// UPDATE and DELETE on the sole declared writer. A nil position is the mutation at the same request index;
// [Request.DeleteAt] and [Request.UpdateAt] distinguish it. The selection binds no constraint reference.
func (r Request) MixedSequence() (TableName, []*pb.SetConstraintMode, bool) {
	return r.rowSequence(updatesAndDeletes)
}

// DeleteSequence selects two or more operations on one declared writer under [Request.UpdateSequence]'s bounds.
// At least one must be a DELETE; the rest must be DELETEs or mode switches. A standalone DELETE is not a sequence.
func (r Request) DeleteSequence() (TableName, []*pb.SetConstraintMode, bool) {
	return r.rowSequence(deletesOnly)
}

// AppendSequence selects one or more inline APPENDs, optionally mixed with UPDATE, DELETE and mode switches
// on the sole target. It enforces [Request.UpdateSequence]'s operation and mode bounds. Each inline source
// must fit 4096 rows and 4 MiB encoded. Selection neither binds its columns nor validates the resulting rows.
func (r Request) AppendSequence() (TableName, []*pb.SetConstraintMode, bool) {
	return r.rowSequence(inlineAppends)
}

// QueryAppendSequence requires at least one query-sourced APPEND and allows the other mutations and bounds of
// [Request.AppendSequence]. Each query is source-free or scans only the target with [Request.SingleQueryMerge]'s page rules. The
// declared read set must name just the target if any query scans it, and otherwise be empty. It checks neither
// expression support nor column compatibility. No request results are permitted.
func (r Request) QueryAppendSequence() (TableName, []*pb.SetConstraintMode, bool) {
	return r.rowSequence(queryAppends)
}

// rowSequence copies mode changes only after the entire profile matches, preserving their operation positions.
func (r Request) rowSequence(profile sequenceProfile) (TableName, []*pb.SetConstraintMode, bool) {
	target := r.sequenceTarget(profile)
	if target == nil {
		return TableName{}, nil, false
	}
	modes := make([]*pb.SetConstraintMode, len(r.wire.Operations))
	for i, op := range r.wire.Operations {
		if m := op.GetConstraintMode(); m != nil {
			modes[i] = m.CloneVT()
		}
	}
	return NewTableName(target.Namespace, target.Name), modes, true
}

// sequenceTarget borrows the sole writer after checking all operations, sources, mode bounds and declarations.
// The result must not escape the model package or be mutated.
func (r Request) sequenceTarget(profile sequenceProfile) *pb.TableIdentifier {
	w := r.wire
	ops := w.GetOperations()
	if len(ops) == 0 || len(ops) > 64 || len(w.GetWriteSet()) != 1 || len(w.GetResults()) != 0 {
		return nil
	}
	target := w.WriteSet[0]
	reads := w.GetReadSet()
	if len(reads) != 0 && (profile != queryAppends || len(reads) != 1 || compareTables(reads[0], target) != 0) {
		return nil
	}
	hasQuery, scans := false, false
	updates, deletes, appends, refs := 0, 0, 0, 0
	for _, op := range ops {
		switch {
		case profile != deletesOnly && op.GetUpdate() != nil && compareTables(target, op.GetUpdate().GetTable()) == 0:
			updates++
		case profile != updatesOnly && op.GetDelete() != nil && compareTables(target, op.GetDelete().GetTable()) == 0:
			deletes++
		case (profile == inlineAppends || profile == queryAppends) && op.GetAppend() != nil && compareTables(target, op.GetAppend().GetTable()) == 0:
			source := op.GetAppend().GetSource()
			if q := source.GetQuery(); profile == queryAppends && q != nil {
				hasQuery = true
				if q.From != nil {
					t := q.From.GetTable().GetTable()
					if t == nil || compareTables(t, target) != 0 || !stableScanPage(q) {
						return nil
					}
					scans = true
				}
				continue
			}
			if !boundedInline(source.GetRows()) {
				return nil
			}
			appends++
		case op.GetConstraintMode() != nil:
			m := op.GetConstraintMode()
			if len(m.Constraints) > 64-refs {
				return nil
			}
			refs += len(m.Constraints)
		default:
			return nil
		}
	}
	if profile == queryAppends && (!hasQuery || scans != (len(reads) == 1)) || profile == inlineAppends && appends == 0 ||
		profile == updatesOnly && updates == 0 || profile == deletesOnly && (deletes == 0 || len(ops) < 2) ||
		profile == updatesAndDeletes && (updates == 0 || deletes == 0) {
		return nil
	}
	return target
}

// boundedInline checks the same per-source limits for one- and two-writer inline APPENDs.
func boundedInline(b *pb.Batch) bool {
	return b != nil && len(b.Rows) <= 4096 && b.SizeVT() <= 4*sizes.MiB
}

// QueryAppendAt returns the immutable query source of the APPEND at the zero-based operation index, or the zero
// query otherwise. The second result reports whether that query has a FROM clause, not that the source is authorized.
func (r Request) QueryAppendAt(i int) (Query, bool) {
	ops := r.wire.GetOperations()
	if i < 0 || i >= len(ops) {
		return Query{}, false
	}
	q := ops[i].GetAppend().GetSource().GetQuery()
	return Query{wire: q}, q.GetFrom() != nil
}

// InlineAppendAt returns the immutable inline source at the zero-based APPEND position, or false for any other
// source, operation or out-of-range index. It does not resolve the target or copy row data.
func (r Request) InlineAppendAt(i int) (Batch, bool) {
	ops := r.wire.GetOperations()
	if i < 0 || i >= len(ops) {
		return Batch{}, false
	}
	b := ops[i].GetAppend().GetSource().GetRows()
	return Batch{wire: b}, b != nil
}

// AppendFlat returns an immutable concatenation in input order. Both frozen batches must exactly match the
// selected schema's ordered labels and types. New rows must supply non-NULL values for required fields; no
// defaulting or conversion occurs. The combined batch must fit the frozen-value bounds, 4096 rows and 4 MiB encoded.
// An empty side permits reusing the other frozen image, not bypassing schema, row, byte or required-field checks.
// Failure returns a zero batch. This checks no constraint definitions and does not mutate either input.
func (b Batch) AppendFlat(ctx context.Context, extra Batch, schema Schema) (Batch, error) {
	if err := ctx.Err(); err != nil {
		return Batch{}, boundaryError(ctx, err)
	}
	if b.wire == nil || extra.wire == nil || !b.wire.Schema.EqualVT(extra.wire.Schema) || !b.ResultSchema().MatchesTable(schema) {
		return Batch{}, errors.ErrInvalidArgument(ctx, errors.New("inline APPEND requires the complete target row schema"))
	}
	if extra.NumRows() > 4096-b.NumRows() {
		return Batch{}, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.Join(errors.New("inline APPEND exceeds the row bound"), errors.ErrPermanent))
	}
	for _, row := range extra.wire.Rows {
		if err := ctx.Err(); err != nil {
			return Batch{}, boundaryError(ctx, err)
		}
		for i, f := range schema.wire.Fields {
			if f.Required && row.Values[i].GetNull() != nil {
				return Batch{}, errors.ErrInvalidArgument(ctx, errors.New("NULL inline APPEND value for a required field"))
			}
		}
	}
	out := b.wire
	switch {
	case b.NumRows() == 0:
		out = extra.wire
	case extra.NumRows() != 0:
		rows := make([]*pb.Row, 0, b.NumRows()+extra.NumRows())
		out = &pb.Batch{Schema: b.wire.Schema, Rows: append(append(rows, b.wire.Rows...), extra.wire.Rows...)}
	}
	if out.SizeVT() > 4*sizes.MiB {
		return Batch{}, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.Join(errors.New("inline APPEND exceeds the encoded byte bound"), errors.ErrPermanent))
	}
	if out != b.wire && out != extra.wire {
		if err := prewalk(ctx, out.ProtoReflect()); err != nil {
			return Batch{}, boundaryError(ctx, err)
		}
	}
	if err := ctx.Err(); err != nil {
		return Batch{}, boundaryError(ctx, err)
	}
	return Batch{wire: out}, nil
}
