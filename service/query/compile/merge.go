package compile

import (
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/db/duckdbx"
	"github.com/element-of-surprise/iceflow/service/engine"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/constraintbind"
	"github.com/element-of-surprise/iceflow/service/model"
)

// MergeSourceKeys compiles a count of groups with a NULL or repeated source key, including for a target UNIQUE.
// The bounded inline profile requires source columns in the target schema's exact order, with identical labels
// and types, including decimal precision and scale and fixed binary width for key and non-key columns.
// The predicate must compare each persisted key component once between explicit target and source
// bindings by the same field ID, using binary equality and flat or nested AND. General expressions and query sources
// are unsupported. The caller must execute the count and reject nonzero results before matching; even zero
// proves no target row validity, authorization, write permission or final constraint compliance.
func (c *Compiler) MergeSourceKeys(ctx context.Context, m *pb.Merge, t model.ImTable) (engine.Statement, error) {
	p, err := c.bindMerge(ctx, m, t, model.Batch{})
	if err != nil {
		return engine.Statement{}, err
	}
	return c.keyRows(ctx, t, p.source, &pb.KeyConstraint{FieldIds: p.ids}, mergeSourceRule)
}

// boundMerge retains the frozen inline source and ordered key IDs after charging the predicate and scans.
type boundMerge struct {
	ids    []int32
	source model.Batch
}

// bindMerge validates the key predicate and freezes the inline source within the space left by target.
// The source-key scan supplies a zero target; a match scan also bounds combined cells and possible row pairs.
// Both charge the relation scans and key components before traversing the inline rows.
func (c *Compiler) bindMerge(ctx context.Context, m *pb.Merge, t model.ImTable, target model.Batch) (boundMerge, error) {
	var zero boundMerge
	if c == nil || c.limits.Depth <= 0 || c.limits.Nodes <= 0 {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("uninitialized query compiler"))
	}
	ids, err := constraintbind.BindMergeKey(ctx, m, t)
	if err != nil {
		return zero, err
	}
	b := m.GetSource().GetRows()
	if b == nil {
		return zero, unsupported(ctx, "merge requires an inline row source")
	}
	width := len(b.GetSchema().GetColumns())
	if width == 0 || width > 64 || len(b.Rows) > 4096/width || ids.Len() > width {
		return zero, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted,
			errors.Join(errors.New("merge source exceeds materialized relation bounds"), errors.ErrPermanent))
	}
	left := make(map[int32]bool, ids.Len())
	for _, id := range ids.All() {
		left[id] = true
	}
	// Even a maximally skewed conjunction needs at most one level per component plus the column leaf.
	s := selection{depth: min(c.limits.Depth, ids.Len()+1), remaining: c.limits.Nodes}
	if err := s.mergePredicate(ctx, m.Predicate, left, 1); err != nil {
		return zero, err
	}
	if len(left) != 0 {
		return zero, unsupported(ctx, "merge predicate omits a target key component")
	}
	room := joinInput
	relations := 1
	if target != (model.Batch{}) {
		relations++
		ns, nt := len(b.Rows), target.NumRows()
		if ns > joinPairs || nt > joinPairs || ns*nt > joinPairs || ns*width+batchCells(target) > joinCells {
			return zero, joinExhausted(ctx)
		}
	}
	if err := s.chargeKeyScan(ctx, relations, ids.Len()); err != nil {
		return zero, err
	}
	room -= target.EncodedBytes()
	if room <= 0 {
		return zero, joinExhausted(ctx)
	}
	batch, err := model.FreezeBoundedBatch(ctx, b, room)
	if err != nil {
		return zero, err
	}
	return boundMerge{ids: ids.Copy(), source: batch}, nil
}

// MergeMatches returns (source ordinal, nullable target ordinal, match count) in source order for the same
// bounded equality profile as [Compiler.MergeSourceKeys]. Ordinals are zero-based and local to these two inputs.
// Only a single matching target has an ordinal. The caller must separately reject NULL or duplicate source keys,
// and reject counts above one; this query does not pick a winner. It reads no catalog. Combined inputs and
// worst-case row pairs are limited by the materialized join profile, including when either input is empty.
// Combined cell, byte and row-pair limits apply before the inline source is cloned or the frozen target is copied.
func (c *Compiler) MergeMatches(ctx context.Context, m *pb.Merge, t model.ImTable, target model.Batch) (engine.Statement, error) {
	var zero engine.Statement
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if target == (model.Batch{}) {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("merge matching requires a target row image"))
	}
	p, err := c.bindMerge(ctx, m, t, target)
	if err != nil {
		return zero, err
	}
	sw, tw := p.source.Wire(), target.Wire()
	b := duckdbx.Builder()
	src, err := (rowSource{table: t, numbered: true, inlineSource: true, profile: compareFields}).emit(ctx, b, sw)
	if err != nil {
		return zero, err
	}
	dst, err := (rowSource{table: t, numbered: true, ordinal: 1, profile: compareFields}).emit(ctx, b, tw)
	if err != nil {
		return zero, err
	}
	kinds, err := t.GetSchema().MaterializedKinds(ctx)
	if err != nil {
		return zero, err
	}
	b.Add("SELECT s._if_pos, CASE WHEN COUNT(t._if_pos) = 1 THEN MIN(t._if_pos) END, COUNT(t._if_pos) FROM ").
		Ident(src.Alias).Add(" AS s LEFT JOIN ").Ident(dst.Alias).Add(" AS t ON ")
	for i, id := range p.ids {
		if i != 0 {
			b.Add(" AND ")
		}
		foreignField(b, "s", id, kinds[id].Primitive)
		b.Add(" = ")
		foreignField(b, "t", id, kinds[id].Primitive)
	}
	b.Add(" GROUP BY s._if_pos ORDER BY s._if_pos")
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	return finishStatement(ctx, b, &pb.ResultSchema{Columns: []*pb.ResultColumn{
		{Label: "source_pos", Type: typ}, {Label: "target_pos", Type: typ}, {Label: "matches", Type: typ}}})
}

// mergePredicate consumes one bounded expression tree and removes each exact cross-binding key equality once.
// Each AND has at least two operands. A subtree cannot contain more operands than remaining distinct components.
func (s *selection) mergePredicate(ctx context.Context, e *pb.Expression, left map[int32]bool, depth int) error {
	if err := s.step(ctx, depth); err != nil {
		return err
	}
	call := e.GetCall()
	if call.GetDistinct() {
		return unsupported(ctx, "merge key predicate does not accept DISTINCT")
	}
	switch call.GetFunction() {
	case pb.Function_FUNCTION_AND:
		if len(call.Arguments) < 2 || len(call.Arguments) > len(left) {
			return unsupported(ctx, "merge conjunction requires distinct target key components")
		}
		for _, arg := range call.Arguments {
			if err := s.mergePredicate(ctx, arg, left, depth+1); err != nil {
				return err
			}
		}
		return nil
	case pb.Function_FUNCTION_EQUAL:
		if len(call.Arguments) != 2 {
			return unsupported(ctx, "merge predicate requires binary key equalities")
		}
		for range 2 {
			if err := s.step(ctx, depth+1); err != nil {
				return err
			}
		}
		x, y := call.Arguments[0].GetColumn(), call.Arguments[1].GetColumn()
		if x.GetBinding() == "source" {
			x, y = y, x
		}
		id := x.GetFieldId()
		if x.GetBinding() == "target" && y.GetBinding() == "source" && id == y.GetFieldId() && left[id] {
			delete(left, id)
			return nil
		}
	}
	return unsupported(ctx, "merge predicate must equate each target key to the corresponding source field")
}
