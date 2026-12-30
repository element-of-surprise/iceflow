package compile

import (
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/db/duckdbx"
	"github.com/element-of-surprise/iceflow/service/engine"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// MergeChoiceArgs supplies one match class's pre-operation rows. Positions are local to these inputs.
type MergeChoiceArgs struct {
	// Table supplies the hydrated schema of the same-layout source and target.
	Table model.ImTable
	// Source is absent only for NOT MATCHED BY SOURCE.
	Source model.Batch
	// Target is absent only for NOT MATCHED BY TARGET. In MATCHED it must be paired with Source by position.
	Target model.Batch
	// Kind selects the available relations, not a row-level authorization or match proof.
	Kind pb.MatchKind
	// Clauses is the original ordered list. Only conditions of this class are compiled; action validation is separate.
	Clauses []*pb.MergeWhen
}

// MergeChoices emits (input ordinal, first true clause index or -1) using SQL CASE on the original row images.
// NULL and FALSE both fall through. For MATCHED, both explicitly qualified bindings are available; an unmatched
// row sees only its present side. Conditions may compare exact decimal and fixed-width binary payloads, must be
// boolean, and fail on unsupported expressions even on empty input.
// The combined cell count and encoded input size are checked before copying either image. MATCHED uses
// [model.Batch.CheckWorkingPair] to size both images with cancellation checks between row groups.
// Clause count and traversal are bounded.
// The caller must establish the pairs, validate every action and
// verify result completeness; a statement grants no permission or native proof of row provenance.
func (c *Compiler) MergeChoices(ctx context.Context, a MergeChoiceArgs) (engine.Statement, error) {
	var zero engine.Statement
	if c == nil || c.limits.Nodes <= 0 || c.limits.Depth <= 0 || len(a.Clauses) == 0 || len(a.Clauses) > 16 {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("invalid merge choice resources or clause count"))
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	leftRows, rightRows := a.Source, a.Target
	var absent model.Batch
	alias := "source"
	switch a.Kind {
	case pb.MatchKind_MATCH_KIND_MATCHED:
		if leftRows == absent || rightRows == absent || leftRows.NumRows() != rightRows.NumRows() {
			return zero, errors.ErrInvalidArgument(ctx, errors.New("merge choices require paired rows"))
		}
	case pb.MatchKind_MATCH_KIND_NOT_MATCHED_BY_TARGET:
		if leftRows == absent || rightRows != absent {
			return zero, errors.ErrInvalidArgument(ctx, errors.New("unmatched source choices require source rows only"))
		}
	case pb.MatchKind_MATCH_KIND_NOT_MATCHED_BY_SOURCE:
		if rightRows == absent || leftRows != absent {
			return zero, errors.ErrInvalidArgument(ctx, errors.New("unmatched target choices require target rows only"))
		}
		leftRows, rightRows, alias = rightRows, absent, "target"
	default:
		return zero, unsupported(ctx, "unknown merge match class")
	}
	if batchCells(leftRows)+batchCells(rightRows) > joinCells {
		return zero, joinExhausted(ctx)
	}
	if rightRows != absent {
		if err := leftRows.CheckWorkingPair(ctx, rightRows); err != nil {
			return zero, err
		}
	} else if leftRows.EncodedBytes() > joinInput {
		return zero, joinExhausted(ctx)
	}
	l, r := leftRows.Wire(), rightRows.Wire()
	b := duckdbx.Builder()
	s := selection{builder: b, remaining: c.limits.Nodes, depth: c.limits.Depth, profile: compareFields}
	if err := s.step(ctx, 1); err != nil {
		return zero, err
	}
	left, err := (rowSource{table: a.Table, numbered: true, inlineSource: alias == "source", profile: s.profile}).emit(ctx, b, l)
	if err != nil {
		return zero, err
	}
	left.LogicalAlias = alias
	if err := s.bindFields(ctx, left); err != nil {
		return zero, err
	}
	if r != nil {
		if err := s.step(ctx, 1); err != nil {
			return zero, err
		}
		right, err := (rowSource{table: a.Table, numbered: true, ordinal: 1, profile: s.profile}).emit(ctx, b, r)
		if err != nil {
			return zero, err
		}
		s.right = &relation{}
		right.LogicalAlias = "target"
		if err := s.right.bind(ctx, right, "_if_t1"); err != nil {
			return zero, err
		}
	}
	b.Add("SELECT ").Ident(s.alias).Add("._if_pos, CASE ")
	// A fixed FALSE arm keeps the CASE well-formed even when no clause belongs to this match class.
	b.Add("WHEN FALSE THEN CAST(-1 AS BIGINT) ")
	for i, w := range a.Clauses {
		if w.GetMatch() != a.Kind {
			continue
		}
		if err := s.step(ctx, 1); err != nil {
			return zero, err
		}
		b.Add(" WHEN ")
		if w.Condition == nil {
			b.Add("TRUE")
		} else {
			typ, err := s.expression(ctx, w.Condition, 2, inputScope)
			if err != nil {
				return zero, err
			}
			if typ.GetPrimitive() != pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN {
				return zero, errors.ErrInvalidArgument(ctx, errors.New("merge clause condition must be boolean"))
			}
		}
		b.Add(" THEN CAST(").Value(int64(i)).Add(" AS BIGINT)")
	}
	b.Add(" ELSE CAST(-1 AS BIGINT) END FROM ").Ident(s.alias)
	if s.right != nil {
		b.Add(" JOIN ").Ident(s.right.alias).Add(" ON ").Ident(s.alias).Add("._if_pos = ").Ident(s.right.alias).Add("._if_pos")
	}
	b.Add(" ORDER BY ").Ident(s.alias).Add("._if_pos")
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	return finishStatement(ctx, b, &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "row_pos", Type: typ}, {Label: "clause", Type: typ}}})
}
