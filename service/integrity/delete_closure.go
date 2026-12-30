package integrity

import (
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// stagedRow identifies a row in one caller-owned pre-operation staging image, never by a mutable user key.
// The same table and zero-based position must always denote the same row for the duration of a traversal.
type stagedRow struct {
	table model.TableID
	pos   uint64
}

// deleteWalk bounds one in-memory delete-only reachability computation. roots are directly deleted rows;
// children must enumerate every matching ON DELETE CASCADE child of each reachable row, including a present
// empty list for a leaf. The caller owns all inputs and must not mutate them during the walk.
type deleteWalk struct {
	roots      []stagedRow
	children   map[stagedRow][]stagedRow
	rows, work int
	depth      int
}

// closure returns the complete set of rows reachable through the supplied edges or nil on any error.
// Breadth-first expansion charges each distinct row once, including roots at depth zero; depth limits shortest
// distance from any root. Every root occurrence and every outgoing edge of a reached row consumes one work unit,
// including duplicates and back edges. Nothing outside the reached graph is scanned or validated. A missing
// adjacency entry is not a leaf. The caller, not this function, must establish identity, edge completeness and
// authority. It does not bound the input graph's storage, derive edges from keys, merge updates or mutate rows.
// Invalid bounds, a missing graph/adjacency or a reached zero table ID return InvalidArgument. Exceeding a
// traversal bound returns permanent ResourceExhausted. The first refusal in breadth-first input order wins;
// this is not whole-graph input validation. Observed cancellation discards the result.
func (w deleteWalk) closure(ctx context.Context) (map[stagedRow]struct{}, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if w.children == nil || w.rows <= 0 || w.work <= 0 || w.depth < 0 {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("delete traversal requires a graph and valid bounds"))
	}
	seen := make(map[stagedRow]struct{})
	var queue []stagedRow
	work := w.work
	add := func(row stagedRow, beyond bool) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if work == 0 {
			return deleteLimit(ctx)
		}
		work--
		if row.table.IsZero() {
			return errors.ErrInvalidArgument(ctx, errors.New("cascade row lacks table identity"))
		}
		if _, ok := seen[row]; ok {
			return nil
		}
		if beyond || len(seen) == w.rows {
			return deleteLimit(ctx)
		}
		seen[row] = struct{}{}
		queue = append(queue, row)
		return nil
	}
	for _, row := range w.roots {
		if err := add(row, false); err != nil {
			return nil, err
		}
	}
	for start, depth := 0, 0; start < len(queue); depth++ {
		end := len(queue)
		for _, row := range queue[start:end] {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			children, ok := w.children[row]
			if !ok {
				return nil, errors.ErrInvalidArgument(ctx, errors.New("delete traversal lacks a reached row's adjacency"))
			}
			for _, child := range children {
				if err := add(child, depth == w.depth); err != nil {
					return nil, err
				}
			}
		}
		start = end
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return seen, nil
}

// deleteLimit refuses the whole traversal rather than truncating a cascade or silently dropping duplicate work.
func deleteLimit(ctx context.Context) error {
	return errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.Join(errors.New("delete traversal exceeds its declared bounds"), errors.ErrPermanent))
}
