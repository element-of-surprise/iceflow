package integrity

import (
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
)

// PreviewPairUpdates computes both final row images for [model.Request.PairUpdates], in frozen write-set order.
// The caller must protect the exact record. Both reads use the flat pair scanner's shared source and output
// budgets. The combined working batches must still fit 4 MiB encoded after each statement. Each UPDATE
// sees its target's preceding image. Immediate local rules run at each statement and all
// local rules at the end. Incident FKs are unsupported. No rows escape a failure. This does not register writers,
// check WRITE grants or ownership, maintain indexes, stage files, authorize delivery or publish either image.
func PreviewPairUpdates(ctx context.Context, a UpdatePreviewArgs, limits UpdateRuleLimits) ([2]model.Batch, error) {
	pair, err := a.pairUpdates(ctx, limits)
	return pair.batches(err)
}

// PreviewPairMixed replays [model.Request.PairMixed] on two protected, FK-isolated tables. UPDATE and DELETE
// see prior statements on their own target; all final checks must pass before either image is returned. Its
// read protection, ordering and publication limits are the same as [PreviewPairUpdates].
func PreviewPairMixed(ctx context.Context, a UpdatePreviewArgs, limits UpdateRuleLimits) ([2]model.Batch, error) {
	pair, err := a.pairReplay(ctx, limits, model.Request.PairMixed)
	return pair.batches(err)
}

// batches exposes neither image if replay failed.
func (pair pairObservation) batches(err error) ([2]model.Batch, error) {
	if err != nil {
		return [2]model.Batch{}, err
	}
	return [2]model.Batch{pair.images[0].after, pair.images[1].after}, nil
}

// pairObservation retains the original frozen inputs and which writers had a match, even for an identity assignment.
type pairObservation struct {
	images  [2]localReplacement
	matched [2]bool
}

// pairUpdates performs the shared replay. Neither preimage nor match status escapes a failed final check.
func (a UpdatePreviewArgs) pairUpdates(ctx context.Context, limits UpdateRuleLimits) (pairObservation, error) {
	return a.pairReplay(ctx, limits, model.Request.PairUpdates)
}

// pairSelector validates the whole frozen sequence and returns the two writers and each mutation's target.
type pairSelector func(model.Request) ([2]model.TableName, []int, bool)

// pairReplay applies only operations admitted by the selected two-writer profile.
func (a UpdatePreviewArgs) pairReplay(ctx context.Context, limits UpdateRuleLimits, selectPair pairSelector) (pairObservation, error) {
	var zero, pair pairObservation
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if err := limits.validate(ctx); err != nil {
		return zero, err
	}
	if a.Compiler == nil || a.Database == nil || a.Deadline.IsZero() {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("pair UPDATE preview requires bounded native compute"))
	}
	names, sequence, ok := selectPair(a.Request)
	if !ok {
		return zero, errors.E(ctx, errors.CatRequest, errors.TypeUnsupportedOperation,
			errors.Join(errors.New("operation sequence does not match the selected two-writer profile"), errors.ErrPermanent))
	}
	call, cancel := context.WithDeadline(ctx, a.Deadline)
	defer cancel()
	view, first, err := a.selectNamed(call, names[0])
	if err != nil {
		return zero, err
	}
	second, ok := view.GetTables().Get(names[1])
	if !ok {
		return zero, errors.ErrUnauthorized(call, errors.New("no read access to mutation target"))
	}
	tables := [2]model.ImTable{first, second}
	if err := limits.isolatedPair(call, view, [2]model.TableID{first.GetID(), second.GetID()}); err != nil {
		return zero, err
	}
	flat, err := a.Tables.ReadFlatPair(call, a.Store, a.metadataRead(first), second)
	if err != nil {
		return zero, err
	}
	var rows [2]compile.RowsSource
	for i, t := range tables {
		rows[i] = compile.RowsSource{Table: t.SetSchema(flat[i].Schema), Batch: flat[i].Batch}
	}
	for i, which := range sequence {
		r := &rows[which]
		var matched bool
		r.Batch, matched, err = a.sequenceRowsFrom(call, *r, rows[1-which], i)
		if err != nil {
			return zero, err
		}
		if err := r.Batch.CheckWorkingPair(call, rows[1-which].Batch); err != nil {
			return zero, err
		}
		pair.matched[which] = pair.matched[which] || matched
		check := updateRowChecks{a: a}
		if err := check.table(call, *r, *r); err != nil {
			return zero, err
		}
	}
	for _, r := range rows {
		for _, rule := range r.Table.GetConstraints().All() {
			if err := (updateCheck{key: model.NewConstraintKey(r.Table.GetID(), rule.ID()), rows: r}).full(call, a); err != nil {
				return zero, err
			}
		}
	}
	if err := call.Err(); err != nil {
		return zero, err
	}
	for i, r := range rows {
		pair.images[i] = localReplacement{a.Store, a.Request, a.Snapshot, a.Record, r.Table, flat[i].Batch, r.Batch}
	}
	return pair, nil
}
