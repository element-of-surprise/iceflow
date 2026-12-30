package integrity

import (
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
)

// PreviewChildUpdate observes a single direct UPDATE on a child with one distinct referenced table. Expected
// names the caller's proposed read-only parent; it is not evidence that the dependency set is complete.
// Both protected reads use the same record, principal and combined flat read budget. Before computing a verdict
// it checks the full catalog for inbound FKs, self-references and other parents, refusing all three. Every child
// FK must reference the selected parent and at least one must exist. ON UPDATE actions on these outgoing FKs do
// not fire because the parent is unchanged. No parent rows escape and no replacement, publication or delivery is
// authorized. A failing read, cleanup or rule returns no preview.
func PreviewChildUpdate(ctx context.Context, a UpdatePreviewArgs, expected model.TableName, limits UpdateRuleLimits) (*UpdatePreview, error) {
	return a.pairPreview(ctx, expected, limits, false)
}

// PreviewParentUpdate observes one direct UPDATE of a parent with at least one incident FK, all from one
// distinct, unchanged child table. It scans and protects both tables as in [PreviewChildUpdate]. Every such
// FK must specify ON UPDATE RESTRICT or NO ACTION. RESTRICT uses the original row pairing after immediate local
// checks and before FK existence checks; existence uses the complete updated parent. No replacement is authorized.
func PreviewParentUpdate(ctx context.Context, a UpdatePreviewArgs, expected model.TableName, limits UpdateRuleLimits) (*UpdatePreview, error) {
	return a.pairPreview(ctx, expected, limits, true)
}

// pairPreview reads the exact writer and peer, then verifies their roles against all incident rules before compute.
func (a UpdatePreviewArgs) pairPreview(ctx context.Context, expected model.TableName, limits UpdateRuleLimits, inbound bool) (*UpdatePreview, error) {
	if err := limits.validate(ctx); err != nil {
		return nil, err
	}
	if a.Database == nil || a.Compiler == nil || a.Deadline.IsZero() {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("protected pair UPDATE requires bounded native compute"))
	}
	run, cancel := context.WithDeadline(ctx, a.Deadline)
	defer cancel()
	view, target, err := a.selection(run)
	if err != nil {
		return nil, err
	}
	peer, ok := view.GetTables().Get(expected)
	if !ok {
		return nil, errors.ErrUnauthorized(run, errors.New("no read access to UPDATE dependency"))
	}
	pair, err := a.Tables.ReadFlatPair(run, a.Store, a.metadataRead(target), peer)
	if err != nil {
		return nil, err
	}
	if err := limits.pairProfile(run, view, target.GetID(), peer.GetID(), inbound); err != nil {
		return nil, err
	}
	p, err := a.candidate(run, target.SetSchema(pair[0].Schema), pair[0].Batch)
	if err != nil {
		return nil, err
	}
	other := compile.RowsSource{Table: peer.SetSchema(pair[1].Schema), Batch: pair[1].Batch}
	if err := a.checkUpdateRows(run, p, &other, inbound); err != nil {
		return nil, err
	}
	return p, nil
}

// pairProfile requires all incident FKs to run in the selected direction between the same two tables.
// Inbound CASCADE is unsupported; an outgoing action does not fire when its parent is unchanged.
func (l UpdateRuleLimits) pairProfile(ctx context.Context, v model.ImCatalogSnapshot, target, peer model.TableID, inbound bool) error {
	links, err := l.direct(ctx, v, target)
	if err != nil {
		return err
	}
	child, parent := target, peer
	if inbound {
		child, parent = peer, target
	}
	ok := target != peer && len(links) != 0
	for _, link := range links {
		ok = ok && link.child.Table() == child && link.parent.Table() == parent &&
			(!inbound || link.action != pb.ReferenceAction_REFERENCE_ACTION_CASCADE)
	}
	if !ok {
		return errors.E(ctx, errors.CatRequest, errors.TypeUnsupportedOperation,
			errors.Join(errors.New("UPDATE dependencies exceed the one-peer non-cascading profile"), errors.ErrPermanent))
	}
	return ctx.Err()
}
