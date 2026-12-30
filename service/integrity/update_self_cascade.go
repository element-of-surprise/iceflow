package integrity

import (
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/engine/duckdb"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
)

// PreviewSelfCascadeStep applies one self-referential ON UPDATE CASCADE to an exact protected preimage.
// Child must name the directly updated table. No other FK may touch it, and none of the FK's child fields may
// also be a parent key field: changing a referencing value therefore cannot fire another action. Explicit
// assignments on matched rows, even unchanged values, must agree with any cascade to the same field.
// Parent contains the direct observation; After includes the cascade. Neither permits staging or writing.
// Failure returns no images; success does not check PK uniqueness, final FK existence or other row rules.
func PreviewSelfCascadeStep(ctx context.Context, a CascadeStepArgs) (*CascadeStep, error) {
	return a.selfStep(ctx, false)
}

// selfStep computes the protected one-hop image. Registered replay checks immediate local obligations on the
// direct image and checks the whole final image, including FK existence and deferred rules, after the action.
func (a CascadeStepArgs) selfStep(ctx context.Context, checked bool) (*CascadeStep, error) {
	if err := a.validate(ctx); err != nil {
		return nil, err
	}
	s := a.Source
	run, cancel := context.WithDeadline(ctx, s.Deadline)
	defer cancel()
	view, t, err := s.selection(run)
	if err != nil {
		return nil, err
	}
	if t.GetName() != a.Child {
		return nil, errors.ErrInvalidArgument(run, errors.New("self cascade requires the direct UPDATE target"))
	}
	flat, err := s.Tables.ReadRewriteTable(run, s.Store, s.metadataRead(t))
	if err != nil {
		return nil, err
	}
	key, err := a.Inventory.selfCascadeKey(run, view, t.GetID())
	if err != nil {
		return nil, err
	}
	t = t.SetSchema(flat.Schema)
	mapping, err := BindForeignKey(run, key, t, t)
	if err != nil {
		return nil, err
	}
	parents := make(map[int32]bool, mapping.Len())
	for _, field := range mapping.All() {
		parents[field.Parent] = true
	}
	for _, field := range mapping.All() {
		if parents[field.Child] {
			return nil, unsupportedSelfCascade(run)
		}
	}
	direct, err := s.candidate(run, t, flat.Batch)
	if err != nil {
		return nil, err
	}
	if checked {
		// Deferred checks and FK existence belong to the combined image, not this intermediate one.
		q := updateRowChecks{a: s}
		rows := compile.RowsSource{Table: t, Batch: direct.after}
		for _, rule := range t.GetConstraints().All() {
			if _, _, _, fk := rule.UpdateReference(); !fk {
				if err := q.visit(run, updateCheck{rows: rows, key: model.NewConstraintKey(t.GetID(), rule.ID())}); err != nil {
					return nil, err
				}
			}
		}
	}
	edges, err := duckdb.ReadUpdateEdges(run, duckdb.CascadeEdgesInput{Compiler: s.Compiler, Database: s.Database, Limit: a.Edges,
		Rows: compile.ForeignRowsArgs{Key: key, Child: t, Parent: t, Children: flat.Batch, Parents: flat.Batch}})
	if err != nil {
		return nil, err
	}
	step := CascadeStep{Parent: direct, Child: t, Before: flat.Batch}
	if err := step.assign(run, []cascadeMatches{{mapping, edges}}); err != nil {
		return nil, err
	}
	if checked {
		final := compile.RowsSource{Table: t, Batch: step.After}
		q := updateRowChecks{a: s}
		if err := q.table(run, final, final); err != nil {
			return nil, err
		}
		if err := q.finish(run); err != nil {
			return nil, err
		}
	}
	return &step, nil
}

// selfCascadeKey requires exactly one incident FK, a self-referential ON UPDATE CASCADE. Hydrated field
// disjointness and original edge uniqueness must still be checked during protected replay.
func (l UpdateRuleLimits) selfCascadeKey(ctx context.Context, v model.ImCatalogSnapshot, id model.TableID) (model.ConstraintKey, error) {
	links, err := l.direct(ctx, v, id)
	if err != nil {
		return model.ConstraintKey{}, err
	}
	if len(links) != 1 || links[0].action != pb.ReferenceAction_REFERENCE_ACTION_CASCADE ||
		links[0].parent.Table() != id || links[0].child.Table() != id {
		return model.ConstraintKey{}, unsupportedSelfCascade(ctx)
	}
	return links[0].child, nil
}

// unsupportedSelfCascade refuses additional dependencies or field overlap that could require further propagation.
func unsupportedSelfCascade(ctx context.Context) error {
	return errors.E(ctx, errors.CatRequest, errors.TypeUnsupportedOperation, errors.Join(
		errors.New("self cascade needs one self-reference with disjoint child and parent fields"), errors.ErrPermanent))
}
