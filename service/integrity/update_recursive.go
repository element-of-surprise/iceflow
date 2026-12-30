package integrity

import (
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/engine/duckdb"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/gostdlib/base/values/sizes"
)

// RecursiveCascadeArgs bounds a read-only self-cascade candidate. All limits are logical counts, not a physical quota.
type RecursiveCascadeArgs struct {
	// Step supplies the single target, protected source, catalog limits and total original row-pair budget.
	Step CascadeStepArgs
	// Components bounds matched FK components across all rules and original edges, from one to 65536.
	Components int
	// Changes bounds distinct changed cells, including direct writes, from one to 65536.
	Changes int
	// Depth bounds the shortest propagation distance from a changed direct cell, from zero to 4096.
	Depth int
}

// validate checks all logical limits before reading the catalog.
func (a RecursiveCascadeArgs) validate(ctx context.Context) error {
	if a.Components <= 0 || a.Components > 65536 || a.Changes <= 0 || a.Changes > 65536 || a.Depth < 0 || a.Depth > 4096 {
		return errors.ErrInvalidArgument(ctx, errors.New("invalid recursive cascade work limits"))
	}
	return a.Step.validate(ctx)
}

// updateCell names a physical column in one original row of a single protected scan.
type updateCell struct{ row, col int }

// updateComponent is one component of an authenticated original FK match. Both original values are equal and non-NULL.
type updateComponent struct{ src, dst updateCell }

// PreviewRecursiveSelfUpdate computes a bounded candidate for a single UPDATE whose target has only self
// ON UPDATE CASCADE relationships. It follows original row identities to a fixed point, keeping explicit assignments
// even if unchanged. Conflicting proposals, physical requiredness, cancellation and limit failures return no images.
// Success verifies neither uniqueness nor final FK existence; it permits no staging, result delivery or write.
func PreviewRecursiveSelfUpdate(ctx context.Context, a RecursiveCascadeArgs) (*CascadeStep, error) {
	if err := a.validate(ctx); err != nil {
		return nil, err
	}
	s := a.Step.Source
	run, cancel := context.WithDeadline(ctx, s.Deadline)
	defer cancel()
	view, t, err := s.selection(run)
	if err != nil {
		return nil, err
	}
	if t.GetName() != a.Step.Child {
		return nil, errors.ErrInvalidArgument(run, errors.New("recursive self cascade requires the direct UPDATE target"))
	}
	flat, err := s.Tables.ReadRewriteTable(run, s.Store, s.metadataRead(t))
	if err != nil {
		return nil, err
	}
	links, err := a.Step.Inventory.direct(run, view, t.GetID())
	if err != nil {
		return nil, err
	}
	if len(links) == 0 {
		return nil, unsupportedRecursive(run)
	}
	for _, l := range links {
		if l.child.Table() != t.GetID() || l.parent.Table() != t.GetID() || l.action != pb.ReferenceAction_REFERENCE_ACTION_CASCADE {
			return nil, unsupportedRecursive(run)
		}
	}
	t = t.SetSchema(flat.Schema)
	p, err := s.candidate(run, t, flat.Batch)
	if err != nil {
		return nil, err
	}
	cols := map[int32]int{}
	for i, f := range flat.Schema.Wire().Fields {
		cols[f.Id] = i
	}
	var arcs [][]updateComponent
	left, room := a.Step.Edges, a.Components
	for _, l := range links {
		fields, err := BindForeignKey(run, l.child, t, t)
		if err != nil {
			return nil, err
		}
		edges, err := duckdb.ReadUpdateEdges(run, duckdb.CascadeEdgesInput{Compiler: s.Compiler, Database: s.Database, Limit: max(1, left),
			Rows: compile.ForeignRowsArgs{Key: l.child, Child: t, Parent: t, Children: flat.Batch, Parents: flat.Batch}})
		if err != nil {
			return nil, err
		}
		if len(edges) > left || len(edges) > room/fields.Len() {
			return nil, recursiveLimit(run)
		}
		left -= len(edges)
		room -= len(edges) * fields.Len()
		seen := map[int]bool{}
		for e := range edges {
			if err := run.Err(); err != nil {
				return nil, err
			}
			if seen[e.Child] {
				return nil, unsupportedRecursive(run)
			}
			seen[e.Child] = true
			arc := make([]updateComponent, 0, fields.Len())
			for _, f := range fields.All() {
				arc = append(arc, updateComponent{updateCell{e.Parent, cols[f.Parent]}, updateCell{e.Child, cols[f.Child]}})
			}
			arcs = append(arcs, arc)
		}
	}
	explicit := map[int]bool{}
	for _, id := range s.Request.UpdateTargetIDs(0) {
		explicit[cols[id]] = true
	}
	step := CascadeStep{Parent: p, Child: t, Before: flat.Batch}
	if err := step.propagate(run, arcs, explicit, a.Changes, a.Depth); err != nil {
		return nil, err
	}
	return &step, nil
}

// unsupportedRecursive refuses graphs whose complete original matches this self-only profile cannot establish.
func unsupportedRecursive(ctx context.Context) error {
	return errors.E(ctx, errors.CatRequest, errors.TypeUnsupportedOperation, errors.Join(
		errors.New("recursive UPDATE needs unambiguous original self CASCADE matches only"), errors.ErrPermanent))
}

// PreviewFinalSelfUpdate recomputes [PreviewRecursiveSelfUpdate] and checks every stored local and foreign
// row rule on the complete fixed-point image under the original deadline. An FK reads that same image as
// both child and parent. It checks final state only, not whether an intermediate direct or cascading write
// was legal when applied. It accepts no prior candidate, sets no build eligibility and grants no write authority.
func PreviewFinalSelfUpdate(ctx context.Context, a RecursiveCascadeArgs) (*CascadeStep, error) {
	run, cancel := context.WithDeadline(ctx, a.Step.Source.Deadline)
	defer cancel()
	step, err := PreviewRecursiveSelfUpdate(run, a)
	if err != nil {
		return nil, err
	}
	q := updateRowChecks{a: a.Step.Source}
	final := compile.RowsSource{Table: step.Child, Batch: step.After}
	if err := q.table(run, final, final); err != nil {
		return nil, err
	}
	if err := q.finish(run); err != nil {
		return nil, err
	}
	return step, nil
}

// recursiveLimit refuses a result rather than truncating discovery or propagation.
func recursiveLimit(ctx context.Context) error {
	return errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.Join(
		errors.New("recursive UPDATE exceeds its logical work bound"), errors.ErrPermanent))
}

// propagate spreads changed component values breadth first from explicit assignments. It checks all components
// of fired tuples only after the fixed point: an intermediate unchanged component may still receive a grounded change.
func (s *CascadeStep) propagate(ctx context.Context, arcs [][]updateComponent, explicit map[int]bool, limit, depth int) error {
	old, next := s.Before.Wire(), s.Parent.after.Wire()
	cell := func(b *pb.Batch, c updateCell) *pb.Scalar { return b.Rows[c.row].Values[c.col] }
	out := map[updateCell][]updateCell{}
	for _, arc := range arcs {
		if err := ctx.Err(); err != nil {
			return err
		}
		for _, p := range arc {
			out[p.src] = append(out[p.src], p.dst)
		}
	}
	changed := make([]bool, len(old.Rows))
	var frontier []updateCell
	for i, matched := range s.Parent.matched.All() {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !matched {
			continue
		}
		for col := range explicit {
			c := updateCell{i, col}
			if !cell(old, c).EqualVT(cell(next, c)) {
				if len(frontier) == limit {
					return recursiveLimit(ctx)
				}
				frontier = append(frontier, c)
			}
		}
	}
	schema := s.Child.GetSchema().Wire()
	work := len(frontier)
	for level := 0; len(frontier) > 0; level++ {
		// Compare this entire wave against the same image. Pending pointers are bounded by the
		// charged component count, and no cell consumes change capacity until the wave fits.
		pending := map[updateCell]*pb.Scalar{}
		requiredNull := false
		for _, src := range frontier {
			if err := ctx.Err(); err != nil {
				return err
			}
			value := cell(next, src)
			for _, dst := range out[src] {
				if err := ctx.Err(); err != nil {
					return err
				}
				current := cell(next, dst)
				if value.EqualVT(current) {
					continue
				}
				if s.Parent.matched.Get(dst.row) && explicit[dst.col] || !current.EqualVT(cell(old, dst)) {
					return recursiveConflict(ctx)
				}
				if prior, exists := pending[dst]; exists && !prior.EqualVT(value) {
					return recursiveConflict(ctx)
				}
				pending[dst] = value
				requiredNull = requiredNull || schema.Fields[dst.col].Required && value.GetNull() != nil
			}
		}
		if requiredNull {
			return errors.ErrInvalidArgument(ctx, errors.New("cascade would set a required physical field to NULL"))
		}
		if len(pending) > limit-work || level == depth && len(pending) != 0 {
			return recursiveLimit(ctx)
		}
		work += len(pending)
		frontier = frontier[:0]
		for dst, value := range pending {
			next.Rows[dst.row].Values[dst.col] = value
			changed[dst.row] = true
			frontier = append(frontier, dst)
		}
	}
	for _, arc := range arcs {
		if err := ctx.Err(); err != nil {
			return err
		}
		fired, agrees := false, true
		for _, p := range arc {
			if err := ctx.Err(); err != nil {
				return err
			}
			fired = fired || !cell(old, p.src).EqualVT(cell(next, p.src))
			agrees = agrees && cell(next, p.src).EqualVT(cell(next, p.dst))
		}
		if fired && !agrees {
			return recursiveConflict(ctx)
		}
	}
	return s.freeze(ctx, next, changed, 4*sizes.MiB)
}

// recursiveConflict refuses incompatible direct or propagated assignments without exposing cell values.
func recursiveConflict(ctx context.Context) error {
	return errors.E(ctx, errors.CatTable, errors.TypeCascadeConflict, errors.Join(
		errors.New("incompatible UPDATE assignments on an original row"), errors.ErrPermanent))
}
