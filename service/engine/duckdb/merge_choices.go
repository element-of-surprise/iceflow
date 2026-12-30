package duckdb

import (
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/gostdlib/base/values/sizes"
)

// mergePair holds local source and target positions; exactly one may be -1 in an unmatched class.
type mergePair struct{ src, dst int }

// chooseMerge evaluates this disjoint class on its original images, even for empty inputs, so binding errors
// cannot be hidden by absence of data. A dynamic class with a target side borrows only its paired frozen rows.
func chooseMerge(ctx context.Context, a MergeInput, kind pb.MatchKind, pairs []mergePair, src *pb.Batch, dst model.Batch) ([]int, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	last, dynamic := -1, false
	for i, w := range a.Operation.When {
		if w.Match == kind {
			dynamic = dynamic || w.Condition != nil
			last = i
		}
	}
	if last < 0 {
		return nil, nil
	}
	choices := make([]int, len(pairs))
	if !dynamic {
		for i := range choices {
			choices[i] = last
		}
		return choices, nil
	}
	in := compile.MergeChoiceArgs{Kind: kind, Clauses: a.Operation.When, Table: a.Table}
	var err error
	if kind != pb.MatchKind_MATCH_KIND_NOT_MATCHED_BY_SOURCE {
		w := &pb.Batch{Schema: src.Schema, Rows: make([]*pb.Row, 0, len(pairs))}
		for _, p := range pairs {
			if p.src < 0 || p.src >= len(src.Rows) {
				return nil, projectionError(ctx, errors.New("invalid merge choice input ordinal"))
			}
			w.Rows = append(w.Rows, src.Rows[p.src])
		}
		in.Source, err = model.FreezeBatch(ctx, w)
		if err != nil {
			return nil, err
		}
	}
	if kind != pb.MatchKind_MATCH_KIND_NOT_MATCHED_BY_TARGET {
		positions := make([]int, len(pairs))
		for i, p := range pairs {
			positions[i] = p.dst
		}
		in.Target, err = dst.SelectPositions(ctx, positions)
		if err != nil {
			return nil, err
		}
	}
	stmt, err := a.Compiler.MergeChoices(ctx, in)
	if err != nil {
		return nil, err
	}
	rows, err := collect(ctx, a.Database, stmt, len(pairs), sizes.MiB)
	if err != nil {
		return nil, err
	}
	if rows.NumRows() != len(pairs) {
		return nil, projectionError(ctx, errors.New("merge choice scan omitted rows"))
	}
	for i, r := range rows.Wire().Rows {
		if len(r.Values) != 2 {
			return nil, projectionError(ctx, errors.New("merge choice scan returned wrong width"))
		}
		idx, ok := r.Values[0].GetValue().(*pb.Scalar_Integer)
		choice, present := r.Values[1].GetValue().(*pb.Scalar_Integer)
		if !ok || !present || idx.Integer != int64(i) || choice.Integer < -1 || choice.Integer >= int64(len(in.Clauses)) ||
			choice.Integer >= 0 && in.Clauses[choice.Integer].Match != kind {
			return nil, projectionError(ctx, errors.New("merge choice scan returned an invalid row or clause"))
		}
		choices[i] = int(choice.Integer)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return choices, nil
}
