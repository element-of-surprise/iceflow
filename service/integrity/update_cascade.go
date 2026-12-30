package integrity

import (
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/engine/duckdb"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/gostdlib/base/values/immutable"
	"github.com/gostdlib/base/values/sizes"
)

// CascadeStepArgs bounds one protected cascade observation.
type CascadeStepArgs struct {
	// Source selects the sole directly updated parent. Both tables need READ, not WRITE, on their protected scan.
	Source UpdatePreviewArgs
	// Child names the proposed referencing table; the complete catalog inventory must confirm the two-table profile.
	Child model.TableName
	// Inventory bounds total catalog tables and constraints, including unrelated ones.
	Inventory UpdateRuleLimits
	// Edges bounds original matches across all FKs, counting the same pair once per matching rule, from one to 4096.
	Edges int
}

// validate checks all limits and native compute dependencies before either read.
func (a CascadeStepArgs) validate(ctx context.Context) error {
	if a.Edges < 1 || a.Edges > 4096 || a.Source.Database == nil || a.Source.Compiler == nil || a.Source.Deadline.IsZero() {
		return errors.ErrInvalidArgument(ctx, errors.New("one-hop UPDATE requires bounded edges, native compute and deadline"))
	}
	return a.Inventory.validate(ctx)
}

// CascadeStep contains observations under the selected parent and child images, not checked replacements.
type CascadeStep struct {
	// Parent contains the paired direct UPDATE and cannot build a replacement.
	Parent *UpdatePreview
	// Child identifies the unchanged input table on the same record as Parent.
	Child model.ImTable
	// Before is the complete frozen child input in the scan's order.
	Before model.Batch
	// After is the complete frozen child candidate in that same order.
	After model.Batch
	// Changed marks positions where cascading changed the child image beyond the direct UPDATE, if any.
	Changed immutable.Slice[bool]
}

// childChanged reports whether the checked cascade modified any original child row.
func (s *CascadeStep) childChanged() bool {
	for _, yes := range s.Changed.All() {
		if yes {
			return true
		}
	}
	return false
}

// PreviewCascadeStep applies one or more ON UPDATE CASCADE rules to a disposable candidate. The two tables must be
// distinct, and every FK incident on either must reference this parent from this child. Per FK an original child
// position may reference at most one original parent position. A swap never rematches an assigned value. Changed
// keys assign all their components; assignments to a common child field must agree or the step fails with CascadeConflict.
// The parent and child after-images together must fit 4 MiB encoded. Error returns no images. Success establishes neither
// constraint validity nor write authority. It never builds, uploads or publishes and is not a general cascade closure.
func PreviewCascadeStep(ctx context.Context, a CascadeStepArgs) (*CascadeStep, error) {
	return a.preview(ctx, false)
}

// PreviewCheckedCascadeStep computes the same protected cascade as [PreviewCascadeStep], checking
// immediate parent rules before the action, immediate child rules on its complete after-image, statement-end
// FK existence and finally initially deferred rules. It accepts no prior candidate or constraint-mode override.
// Success permits neither building a replacement nor writing; any refusal returns neither image.
func PreviewCheckedCascadeStep(ctx context.Context, a CascadeStepArgs) (*CascadeStep, error) {
	return a.preview(ctx, true)
}

// preview computes the two protected images with optional rule checks at their respective boundaries.
func (a CascadeStepArgs) preview(ctx context.Context, checked bool) (*CascadeStep, error) {
	if err := a.validate(ctx); err != nil {
		return nil, err
	}
	s := a.Source
	run, cancel := context.WithDeadline(ctx, s.Deadline)
	defer cancel()
	view, parent, err := s.selection(run)
	if err != nil {
		return nil, err
	}
	child, ok := view.GetTables().Get(a.Child)
	if !ok {
		return nil, errors.ErrUnauthorized(run, errors.New("no read access to cascade table"))
	}
	rows, err := s.Tables.ReadFlatPair(run, s.Store, s.metadataRead(parent), child)
	if err != nil {
		return nil, err
	}
	graph, err := a.Inventory.graph(run, view, parent.GetID())
	if err != nil {
		return nil, err
	}
	out, err := graph.cascadePair(run, parent.GetID(), child.GetID())
	if err != nil {
		return nil, err
	}
	child, parent = child.SetSchema(rows[1].Schema), parent.SetSchema(rows[0].Schema)
	direct, err := s.candidate(run, parent, rows[0].Batch)
	if err != nil {
		return nil, err
	}
	q := updateRowChecks{a: s}
	result := compile.RowsSource{Table: parent, Batch: direct.after}
	if checked {
		if err := q.table(run, result, result); err != nil {
			return nil, err
		}
	}
	var actions []cascadeMatches
	left := a.Edges
	for _, link := range out {
		fields, err := BindForeignKey(run, link.child, child, parent)
		if err != nil {
			return nil, err
		}
		edges, err := duckdb.ReadUpdateEdges(run, duckdb.CascadeEdgesInput{Compiler: s.Compiler, Database: s.Database, Limit: max(1, left),
			Rows: compile.ForeignRowsArgs{Key: link.child, Child: child, Parent: parent, Children: rows[1].Batch, Parents: direct.before}})
		if err != nil {
			return nil, err
		}
		if len(edges) > left {
			return nil, errors.E(run, errors.CatResource, errors.TypeResourceExhausted, errors.Join(errors.New("cascade exceeds shared edge bound"), errors.ErrPermanent))
		}
		if len(edges) > 0 {
			actions = append(actions, cascadeMatches{fields, edges})
			left -= len(edges)
		}
	}
	step := CascadeStep{Parent: direct, Child: child, Before: rows[1].Batch}
	if err := step.assign(run, actions); err != nil {
		return nil, err
	}
	if checked {
		if err := q.table(run, compile.RowsSource{Table: child, Batch: step.After}, result); err != nil {
			return nil, err
		}
		if err := q.finish(run); err != nil {
			return nil, err
		}
	}
	return &step, nil
}

// cascadePair requires every incident link on either table to cascade from this parent to this distinct child.
func (g updateGraph) cascadePair(ctx context.Context, parent, child model.TableID) ([]updateLink, error) {
	out := g[child]
	if parent == child || len(out) == 0 || len(out) != len(g[parent]) {
		return nil, unsupportedStep(ctx)
	}
	for _, link := range out {
		if link.child.Table() != child || link.parent.Table() != parent || link.action != pb.ReferenceAction_REFERENCE_ACTION_CASCADE {
			return nil, unsupportedStep(ctx)
		}
	}
	return out, nil
}

// unsupportedStep refuses ambiguous preimages or dependencies outside the one-hop profile without a row verdict.
func unsupportedStep(ctx context.Context) error {
	return errors.E(ctx, errors.CatRequest, errors.TypeUnsupportedOperation,
		errors.Join(errors.New("cascade step needs unambiguous references from one child to one parent only"), errors.ErrPermanent))
}

// cascadeMatches pairs one stored FK's ordered fields with its original row matches.
type cascadeMatches struct {
	fields immutable.Slice[ForeignKeyPair]
	edges  map[duckdb.CascadeEdge]struct{}
}

// assign follows only verified original row positions. It borrows replacement scalar pointers in its private
// protobuf until the encoded size is known to fit, before FreezeBatch takes an independent copy.
func (s *CascadeStep) assign(ctx context.Context, actions []cascadeMatches) error {
	type slot struct {
		child, parent int
		required      bool
	}
	positions := func(schema *pb.Schema) map[int32]int {
		byID := make(map[int32]int, len(schema.Fields))
		for i, f := range schema.Fields {
			byID[f.Id] = i
		}
		return byID
	}
	cs := s.Child.GetSchema().Wire()
	children, sources := positions(cs), positions(s.Parent.table.GetSchema().Wire())
	type match struct {
		parent int
		slots  []slot
	}
	base := s.Before
	var explicit []int
	if s.Parent.table.GetID() == s.Child.GetID() {
		base = s.Parent.after
		for _, id := range s.Parent.request.UpdateTargetIDs(0) {
			c, ok := children[id]
			if !ok {
				return errors.ErrInvalidArgument(ctx, errors.New("missing direct UPDATE field"))
			}
			explicit = append(explicit, c)
		}
	}
	old, next, child := s.Parent.before.Wire(), s.Parent.after.Wire(), base.Wire()
	matches := make([][]match, len(child.Rows))
	for _, action := range actions {
		slots := make([]slot, 0, action.fields.Len())
		for _, field := range action.fields.All() {
			c, cok := children[field.Child]
			p, pok := sources[field.Parent]
			if !cok || !pok {
				return errors.ErrInvalidArgument(ctx, errors.New("missing bound cascade field"))
			}
			slots = append(slots, slot{c, p, cs.Fields[c].Required})
		}
		seen := make(map[int]bool, len(action.edges))
		for edge := range action.edges {
			if err := ctx.Err(); err != nil {
				return err
			}
			if seen[edge.Child] {
				return unsupportedStep(ctx)
			}
			seen[edge.Child] = true
			if s.Parent.matched.Get(edge.Parent) {
				matches[edge.Child] = append(matches[edge.Child], match{edge.Parent, slots})
			}
		}
	}
	changed := make([]bool, len(child.Rows))
	for i, row := range child.Rows {
		if err := ctx.Err(); err != nil {
			return err
		}
		assigned := make(map[int]*pb.Scalar)
		if len(explicit) != 0 && s.Parent.matched.Get(i) {
			for _, c := range explicit {
				assigned[c] = row.Values[c]
			}
		}
		for _, m := range matches[i] {
			fired := false
			for _, k := range m.slots {
				if !old.Rows[m.parent].Values[k.parent].EqualVT(next.Rows[m.parent].Values[k.parent]) {
					fired = true
					break
				}
			}
			if !fired {
				continue
			}
			for _, k := range m.slots {
				value := next.Rows[m.parent].Values[k.parent]
				if prior, ok := assigned[k.child]; ok {
					if !prior.EqualVT(value) {
						return errors.E(ctx, errors.CatTable, errors.TypeCascadeConflict,
							errors.Join(errors.New("cascade assigns different values to one child field"), errors.ErrPermanent))
					}
					continue
				}
				assigned[k.child] = value
				if value.GetNull() != nil && k.required {
					return errors.ErrInvalidArgument(ctx, errors.New("cascade would set a required physical field to NULL"))
				}
				if !row.Values[k.child].EqualVT(value) {
					row.Values[k.child], changed[i] = value, true
				}
			}
		}
	}
	room := 4 * sizes.MiB
	if s.Parent.table.GetID() != s.Child.GetID() {
		room -= next.SizeVT()
	}
	return s.freeze(ctx, child, changed, room)
}

// freeze charges the expanded encoding against the remaining image budget before taking an independent copy.
// Many child cells may alias one parent value, so even summing a row into an int must follow the per-cell bound.
func (s *CascadeStep) freeze(ctx context.Context, child *pb.Batch, changed []bool, limit int) error {
	room := limit
	for _, row := range child.Rows {
		if err := ctx.Err(); err != nil {
			return err
		}
		available := room
		for _, value := range row.Values {
			if n := value.SizeVT(); n > available {
				return cascadeSize(ctx)
			} else {
				available -= n
			}
		}
		if n := row.SizeVT(); n > room {
			return cascadeSize(ctx)
		} else {
			room -= n
		}
	}
	if child.SizeVT() > limit {
		return cascadeSize(ctx)
	}
	after, err := model.FreezeBatch(ctx, child)
	if err != nil {
		return err
	}
	s.After, s.Changed = after, immutable.NewSlice(changed)
	return ctx.Err()
}

// cascadeSize reports a permanent logical output bound, not a physical memory measurement.
func cascadeSize(ctx context.Context) error {
	return errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted,
		errors.Join(errors.New("cascade after-images exceed the flat byte bound"), errors.ErrPermanent))
}
