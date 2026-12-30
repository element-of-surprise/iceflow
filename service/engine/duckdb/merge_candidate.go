package duckdb

import (
	"slices"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// mergeActions holds the assignments for one clause. Every assignment is a literal or reads an original input cell.
type mergeActions struct {
	remove bool
	copies []mergeCopy
	insert bool
	// original is true if a target read follows an assignment to that same column.
	original bool
}

// mergeCopy maps a validated literal or an exact-type original input cell to a target field by bound ordinal.
type mergeCopy struct {
	from, to int
	target   bool
	literal  *pb.Scalar
}

// value returns the borrowed literal or a cell from the indicated original input. Absent sides are never bound.
func (c mergeCopy) value(source *pb.Row, target []*pb.Scalar) *pb.Scalar {
	if c.literal != nil {
		return c.literal
	}
	if c.target {
		return target[c.from]
	}
	return source.Values[c.from]
}

// directMergeActions validates direct column and literal assignments even for clauses that select no rows.
func directMergeActions(ctx context.Context, w *pb.MergeWhen, at map[int32]int, fields []*pb.Field) (mergeActions, error) {
	var out mergeActions
	refuse := func() (mergeActions, error) {
		return mergeActions{}, errors.E(ctx, errors.CatRequest, errors.TypeUnsupportedOperation,
			errors.Join(errors.New("unsupported MERGE action or assignment"), errors.ErrPermanent))
	}
	if len(at) == 0 {
		return refuse()
	}
	if err := ctx.Err(); err != nil {
		return mergeActions{}, err
	}
	var assignments []*pb.Assignment
	switch w.GetMatch() {
	case pb.MatchKind_MATCH_KIND_MATCHED, pb.MatchKind_MATCH_KIND_NOT_MATCHED_BY_SOURCE:
		if w.GetDelete() != nil {
			out.remove = true
			return out, nil
		}
		assignments = w.GetUpdate().GetAssignments()
		if len(assignments) == 0 || len(assignments) > len(at) {
			return refuse()
		}
	case pb.MatchKind_MATCH_KIND_NOT_MATCHED_BY_TARGET:
		assignments = w.GetInsert().GetAssignments()
		if len(assignments) != len(at) {
			return refuse()
		}
		out.insert = true
	default:
		return refuse()
	}
	seen := make(map[int32]bool, len(assignments))
	out.copies = make([]mergeCopy, 0, len(assignments))
	for _, a := range assignments {
		id := a.GetFieldId()
		i, ok := at[id]
		if !ok || seen[id] {
			return refuse()
		}
		seen[id] = true
		if lit := a.GetValue().GetLiteral(); lit != nil {
			if err := model.ValidateLiteral(ctx, lit); err != nil {
				return mergeActions{}, err
			}
			if !fields[i].Type.EqualVT(lit.Type) {
				return refuse()
			}
			out.copies = append(out.copies, mergeCopy{to: i, literal: lit})
			continue
		}
		c := a.GetValue().GetColumn()
		j, found := at[c.GetFieldId()]
		target := c.GetBinding() == "target"
		if !found || !(target || c.GetBinding() == "source") || !fields[i].Type.EqualVT(fields[j].Type) ||
			out.insert && target || w.Match == pb.MatchKind_MATCH_KIND_NOT_MATCHED_BY_SOURCE && !target {
			return refuse()
		}
		if target && i != j && seen[c.GetFieldId()] {
			out.original = true
		}
		out.copies = append(out.copies, mergeCopy{from: j, to: i, target: target})
	}
	return out, nil
}

// ReadMergeCandidate returns a bounded before-to-after row preview, never a receipt. It requires the complete,
// protected target image from the caller, bounds the schema before copying it to bind assignments,
// checks the inline source keys and matches with [MatchMergeSource],
// and supports up to 16 ordered WHEN clauses. The first true condition in a row's match class selects its action:
// MATCHED DELETE or UPDATE of non-key fields from exact-type source or original target fields, NOT MATCHED BY TARGET
// INSERT of a complete row from exact-type source fields preserving the matched key, or NOT MATCHED BY SOURCE
// DELETE or UPDATE from original target fields. Each non-key assignment may instead supply an exact-type literal.
// Unselected target rows and multiplicity are preserved; surviving targets keep their order and inserts follow in source order.
// Deletes keep the original target positions until every match class has finished. No default, cascade, other constraint,
// index, staging or publication is implemented by this preview. If no action selects a row, it returns the frozen input.
// For action processing, each conditional class pairs its original target rows in match order without copying
// unrelated rows. A delete-only selection shares frozen survivors. Only a selected update or insert copies the
// complete target for modification.
func ReadMergeCandidate(ctx context.Context, a MergeInput, before model.Batch) (model.Batch, error) {
	if err := ctx.Err(); err != nil {
		return model.Batch{}, err
	}
	clauses := a.Operation.GetWhen()
	if len(clauses) == 0 || len(clauses) > 16 {
		return model.Batch{}, errors.ErrInvalidArgument(ctx, errors.New("merge requires one to sixteen clauses"))
	}
	schema, err := a.Table.GetSchema().MaterializedWire(ctx)
	if err != nil {
		return model.Batch{}, err
	}
	at := make(map[int32]int, len(schema.GetFields()))
	for i, f := range schema.GetFields() {
		at[f.Id] = i
	}
	actions := make([]mergeActions, len(clauses))
	closed := make(map[pb.MatchKind]bool)
	for i, w := range clauses {
		if closed[w.GetMatch()] {
			return model.Batch{}, errors.ErrInvalidArgument(ctx, errors.New("merge clause follows an unconditional clause of its class"))
		}
		act, err := directMergeActions(ctx, w, at, schema.GetFields())
		if err != nil {
			return model.Batch{}, err
		}
		actions[i] = act
		closed[w.GetMatch()] = w.GetCondition() == nil
	}
	matches, err := MatchMergeSource(ctx, a, before)
	if err != nil {
		return model.Batch{}, err
	}
	var out *pb.Batch
	var removed []bool
	src := a.Operation.Source.GetRows()
	var matched, missingSource, missingTarget []mergePair
	_, needMatched := closed[pb.MatchKind_MATCH_KIND_MATCHED]
	_, needMissingSource := closed[pb.MatchKind_MATCH_KIND_NOT_MATCHED_BY_SOURCE]
	_, needMissingTarget := closed[pb.MatchKind_MATCH_KIND_NOT_MATCHED_BY_TARGET]
	var paired []bool
	if needMissingSource {
		paired = make([]bool, before.NumRows())
	}
	for i, pos := range matches.All() {
		if pos < 0 {
			if needMissingTarget {
				missingTarget = append(missingTarget, mergePair{i, -1})
			}
			continue
		}
		if needMissingSource {
			paired[pos] = true
		}
		if needMatched {
			matched = append(matched, mergePair{i, pos})
		}
	}
	for pos, ok := range paired {
		if !ok {
			missingSource = append(missingSource, mergePair{-1, pos})
		}
	}
	var original []*pb.Scalar
	for _, class := range []struct {
		kind  pb.MatchKind
		pairs []mergePair
	}{{pb.MatchKind_MATCH_KIND_MATCHED, matched}, {pb.MatchKind_MATCH_KIND_NOT_MATCHED_BY_SOURCE, missingSource},
		{pb.MatchKind_MATCH_KIND_NOT_MATCHED_BY_TARGET, missingTarget}} {
		choices, err := chooseMerge(ctx, a, class.kind, class.pairs, src, before)
		if err != nil {
			return model.Batch{}, err
		}
		for i, clause := range choices {
			if clause < 0 {
				continue
			}
			act, p := actions[clause], class.pairs[i]
			if act.remove {
				if removed == nil {
					removed = make([]bool, before.NumRows())
				}
				removed[p.dst] = true
				continue
			}
			if out == nil {
				out = before.Wire()
			}
			if act.insert {
				row := &pb.Row{Values: make([]*pb.Scalar, len(schema.Fields))}
				for _, cp := range act.copies {
					v := cp.value(src.Rows[p.src], nil)
					if schema.Fields[cp.to].Required && v.GetNull() != nil {
						return model.Batch{}, errors.ErrInvalidArgument(ctx, errors.New("MERGE inserts NULL into a required field"))
					}
					row.Values[cp.to] = v
				}
				out.Rows = append(out.Rows, row)
			} else {
				dst := out.Rows[p.dst]
				before := dst.Values
				if act.original {
					original = append(original[:0], before...)
					before = original
				}
				var source *pb.Row
				if p.src >= 0 {
					source = src.Rows[p.src]
				}
				for _, cp := range act.copies {
					v := cp.value(source, before)
					if schema.Fields[cp.to].Required && v.GetNull() != nil {
						return model.Batch{}, errors.ErrInvalidArgument(ctx, errors.New("MERGE assigns NULL to a required field"))
					}
					dst.Values[cp.to] = v
				}
			}
		}
	}
	if removed != nil {
		if out == nil {
			before, err = before.SelectMarked(ctx, removed, false)
			if err != nil {
				return model.Batch{}, err
			}
		} else {
			for i, drop := range removed {
				if drop {
					out.Rows[i] = nil
				}
			}
			out.Rows = slices.DeleteFunc(out.Rows, func(row *pb.Row) bool { return row == nil })
		}
	}
	var size int
	if out != nil {
		size = out.SizeVT()
	} else {
		size = before.EncodedBytes()
	}
	if size > updateCandidateBytes {
		return model.Batch{}, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted,
			errors.Join(errors.New("MERGE candidate exceeds its encoded bound"), errors.ErrPermanent))
	}
	if out == nil {
		if err := ctx.Err(); err != nil {
			return model.Batch{}, err
		}
		return before, nil
	}
	return model.FreezeBatch(ctx, out)
}
