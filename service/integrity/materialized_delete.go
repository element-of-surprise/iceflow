package integrity

import (
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/engine/duckdb"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/gostdlib/db/sqldb"
)

// DeleteImage supplies one caller-authenticated pre-operation row order for every selected role of a table.
type DeleteImage struct {
	// Table supplies the schema and stored constraints from the same protected overlay as the other tables.
	Table model.ImTable
	// Before holds the complete pre-operation rows of Table in the caller's stable staging order.
	Before model.Batch
	// Direct explicitly marks the initially deleted rows in that order, including a non-nil mask for zero rows.
	Direct []bool
}

// DeleteLink selects a stored ON DELETE CASCADE. Both role images must be supplied, even if they have no rows.
type DeleteLink struct {
	// Key identifies the referencing table and stored foreign key.
	Key model.ConstraintKey
	// Parent identifies the referenced table; binding checks it against the stored definition.
	Parent model.TableID
}

// DeleteImagesInput supplies explicit, caller-owned images and rule inventory for one read-only delete analysis.
// Maps and slices must remain unchanged during the call. Nothing here proves that the supplied scope is complete.
type DeleteImagesInput struct {
	// Database is a caller-owned isolated DuckDB with external access disabled and native resource limits.
	Database *sqldb.DB
	// Compiler resolves all stored rules and binds their numbered input images.
	Compiler *compile.Compiler
	// Images maps each participating table ID to its one image. Extra or missing images are refused.
	Images map[model.TableID]DeleteImage
	// Rules lists one to 64 distinct referencing constraint keys with their parent IDs, in scan order.
	Rules []DeleteLink
	// InputRows bounds the total supplied row positions, including unselected or disconnected rows.
	InputRows int
	// Edges bounds the sum of all matching pairs; pairs shared by different rules are charged separately.
	Edges int
	// Rows bounds the distinct positions reached across all tables.
	Rows int
	// Work bounds direct selections plus reached edge occurrences including back edges.
	Work int
	// Depth bounds shortest distance from any direct selection; roots are at depth zero.
	Depth int
}

// validate checks structural coverage and global bounds before any native scan. It cannot authenticate inputs or
// establish that all relevant database rules are listed. Each scan still binds its exact stored rule and images.
func (a DeleteImagesInput) validate(ctx context.Context) error {
	if a.Database == nil || a.Compiler == nil || a.InputRows <= 0 || a.Rows <= 0 || a.Edges <= 0 || a.Work <= 0 || a.Depth < 0 || len(a.Rules) == 0 {
		return errors.ErrInvalidArgument(ctx, errors.New("cascade selection requires native resources, rules and valid limits"))
	}
	if len(a.Rules) > maxCascadeRules {
		return deleteLimit(ctx)
	}
	if len(a.Images) > 2*len(a.Rules) {
		return errors.ErrInvalidArgument(ctx, errors.New("extra cascade images"))
	}
	used := make(map[model.TableID]bool)
	seen := make(map[model.ConstraintKey]bool)
	for _, r := range a.Rules {
		if seen[r.Key] {
			return errors.ErrInvalidArgument(ctx, errors.New("duplicate cascade rule"))
		}
		seen[r.Key] = true
		for _, id := range [...]model.TableID{r.Key.Table(), r.Parent} {
			im, ok := a.Images[id]
			if !ok || id.IsZero() || im.Table.GetID() != id {
				return errors.ErrInvalidArgument(ctx, errors.New("missing or mismatched cascade image"))
			}
			used[id] = true
		}
	}
	if len(used) != len(a.Images) {
		return errors.ErrInvalidArgument(ctx, errors.New("unreferenced cascade image"))
	}
	for _, im := range a.Images {
		if im.Direct == nil || len(im.Direct) != im.Before.NumRows() {
			return errors.ErrInvalidArgument(ctx, errors.New("cascade requires an explicit selection per row"))
		}
	}
	room := a.InputRows
	for _, im := range a.Images {
		if len(im.Direct) > room {
			return deleteLimit(ctx)
		}
		room -= len(im.Direct)
	}
	return nil
}

// CascadeDeleteMasks returns fresh masks for every supplied image in its own row order after all requested scans,
// cleanup and one combined walk succeed. Invalid structure is InvalidArgument, exhausted bounds are permanent
// ResourceExhausted, and binding or native failures propagate. Failure always returns nil. This checks only
// the supplied delete cascades, not rule discovery, RESTRICT, mixed mutations, transaction ownership or authority.
func CascadeDeleteMasks(ctx context.Context, a DeleteImagesInput) (map[model.TableID][]bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := a.validate(ctx); err != nil {
		return nil, err
	}
	return a.selectMasks(ctx)
}

// selectMasks reads all explicitly selected rules before any traversal. Its caller validates image coverage,
// bounds and mask lengths. A zero remaining edge budget still requires a successful empty scan.
func (a DeleteImagesInput) selectMasks(ctx context.Context) (map[model.TableID][]bool, error) {
	w := deleteWalk{children: make(map[stagedRow][]stagedRow), rows: a.Rows, work: a.Work, depth: a.Depth}
	room := a.Edges
	for _, link := range a.Rules {
		child, parent := a.Images[link.Key.Table()], a.Images[link.Parent]
		in := compile.ForeignRowsArgs{Key: link.Key, Child: child.Table, Parent: parent.Table, Children: child.Before, Parents: parent.Before}
		edges, err := duckdb.ReadDeleteEdges(ctx, duckdb.DeleteEdgesInput{Compiler: a.Compiler, Database: a.Database, Rows: in, Limit: max(1, room)})
		if err != nil {
			return nil, err
		}
		if len(edges) > room {
			return nil, deleteLimit(ctx)
		}
		room -= len(edges)
		for e := range edges {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			p := stagedRow{link.Parent, uint64(e.Parent)}
			w.children[p] = append(w.children[p], stagedRow{link.Key.Table(), uint64(e.Child)})
		}
	}
	for id, im := range a.Images {
		for pos, selected := range im.Direct {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			r := stagedRow{id, uint64(pos)}
			if _, ok := w.children[r]; !ok {
				w.children[r] = nil
			}
			if selected {
				if len(w.roots) == min(w.rows, w.work) {
					return nil, deleteLimit(ctx)
				}
				w.roots = append(w.roots, r)
			}
		}
	}
	reached, err := w.closure(ctx)
	if err != nil {
		return nil, err
	}
	out := make(map[model.TableID][]bool, len(a.Images))
	for id, im := range a.Images {
		out[id] = make([]bool, len(im.Direct))
	}
	for r := range reached {
		out[r.table][r.pos] = true
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return out, nil
}
