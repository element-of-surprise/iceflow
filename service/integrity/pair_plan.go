package integrity

import (
	"slices"
	"sync/atomic"

	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/tableio"
)

// PairUpdatePlan binds a bounded two-target request to one catalog record, replay profile and both definitions.
// It retains no credential or root. The current record may change before registration.
type PairUpdatePlan struct {
	writer     plannedWriter
	limits     UpdateRuleLimits
	selectPair pairSelector
	scan       bool
}

// PlanPairUpdates selects two unindexed FK-isolated writers. Both must occur in the frozen UPDATE sequence.
// It binds the same two IDs for reads and writes but checks neither current execution grants nor live ownership.
func PlanPairUpdates(ctx context.Context, args UpdatePlanArgs) (*PairUpdatePlan, error) {
	return planPair(ctx, args, model.Request.PairUpdates, false)
}

// PlanScanPairUpdates binds the same two-writer UPDATE sequence as [PlanPairUpdates], but requires an index
// on at least one base target. Replay checks rows by scan. Only a replaced target loses its descriptors.
func PlanScanPairUpdates(ctx context.Context, args UpdatePlanArgs) (*PairUpdatePlan, error) {
	return planPair(ctx, args, model.Request.PairUpdates, true)
}

// PlanPairDeletes binds [model.Request.PairDeletes] to two unindexed FK-isolated writers. A later delete on a
// writer sees only its surviving rows. Planning neither opens a writer registration nor authorizes a deletion.
func PlanPairDeletes(ctx context.Context, args UpdatePlanArgs) (*PairUpdatePlan, error) {
	return planPair(ctx, args, model.Request.PairDeletes, false)
}

// PlanScanPairDeletes binds the same request as [PlanPairDeletes] with at least one indexed writer. Replay scans
// native rows. Replacing a changed table removes its descriptors; a table with no matching row keeps its head.
func PlanScanPairDeletes(ctx context.Context, args UpdatePlanArgs) (*PairUpdatePlan, error) {
	return planPair(ctx, args, model.Request.PairDeletes, true)
}

// PlanPairMixed binds [model.Request.PairMixed] on exactly two FK-isolated unindexed writers. Both DELETE
// and UPDATE must occur. Registration, validation and publication retain the same fences as [PlanPairUpdates].
func PlanPairMixed(ctx context.Context, args UpdatePlanArgs) (*PairUpdatePlan, error) {
	return planPair(ctx, args, model.Request.PairMixed, false)
}

// PlanScanPairMixed binds [model.Request.PairMixed] on two FK-isolated writers, at least one of them indexed.
// As with [PlanScanPairUpdates], replay scans the working rows; replacement removes, rather than rebuilds,
// a target's index descriptors. A DELETE can therefore replace a table with an empty unindexed image.
func PlanScanPairMixed(ctx context.Context, args UpdatePlanArgs) (*PairUpdatePlan, error) {
	return planPair(ctx, args, model.Request.PairMixed, true)
}

// PlanPairQueryAppend binds [model.Request.PairQueryAppend] to two unindexed FK-isolated writers. The
// registered APPENDs project without a source or from either declared reader's image at their statement positions.
// Source-free queries require no declared reader. Both writers must be targeted; no operation publishes alone.
func PlanPairQueryAppend(ctx context.Context, args UpdatePlanArgs) (*PairUpdatePlan, error) {
	return planPair(ctx, args, model.Request.PairQueryAppend, false)
}

// PlanScanPairQueryAppend binds [model.Request.PairQueryAppend] when at least one of the two writers has indexes.
// Each scan reads the source's current working rows, not its index. Destination constraints are checked by scan;
// an unchanged destination retains its head and descriptors.
func PlanScanPairQueryAppend(ctx context.Context, args UpdatePlanArgs) (*PairUpdatePlan, error) {
	return planPair(ctx, args, model.Request.PairQueryAppend, true)
}

// PlanPairInlineAppend binds [model.Request.PairInlineAppend] to two unindexed FK-isolated writers. Each edit
// sees preceding appends to its target; validation checks both final row sets before either can be published.
func PlanPairInlineAppend(ctx context.Context, args UpdatePlanArgs) (*PairUpdatePlan, error) {
	return planPair(ctx, args, model.Request.PairInlineAppend, false)
}

// PlanScanPairInlineAppend opts into scan validation of [model.Request.PairInlineAppend] when at least one writer
// has indexes. Replaced heads lose their descriptors, unchanged heads keep theirs, and a failed append publishes neither.
func PlanScanPairInlineAppend(ctx context.Context, args UpdatePlanArgs) (*PairUpdatePlan, error) {
	return planPair(ctx, args, model.Request.PairInlineAppend, true)
}

// planPair checks the selected profile before binding the exact base and the two sorted participant IDs.
func planPair(ctx context.Context, args UpdatePlanArgs, selectPair pairSelector, scan bool) (*PairUpdatePlan, error) {
	a := SchemaPlanArgs(args)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := a.validate(ctx); err != nil {
		return nil, err
	}
	names, _, ok := selectPair(a.Request)
	if !ok {
		return nil, errors.E(ctx, errors.CatRequest, errors.TypeUnsupportedOperation,
			errors.Join(errors.New("command does not match the two-writer planning profile"), errors.ErrPermanent))
	}
	if err := proveRequestCaller(ctx, a.Store, a.Request, a.Credential); err != nil {
		return nil, err
	}
	base, err := a.Store.Current(ctx)
	if err != nil {
		return nil, err
	}
	var ids [2]model.TableID
	indexed := false
	for i, name := range names {
		t, ok := base.Snapshot.GetTables().Get(name)
		if !ok {
			return nil, errors.ErrUnauthorized(ctx, errors.New("no access to UPDATE dependency"))
		}
		indexed = indexed || t.GetIndexes().Len() != 0
		if !scan && indexed {
			return nil, errors.E(ctx, errors.CatRequest, errors.TypeUnsupportedOperation,
				errors.Join(errors.New("pair UPDATE cannot maintain target indexes"), errors.ErrPermanent))
		}
		ids[i] = t.GetID()
	}
	if err := a.Limits.isolatedPair(ctx, base.Snapshot, ids); err != nil {
		return nil, err
	}
	if scan && !indexed {
		return nil, errors.E(ctx, errors.CatRequest, errors.TypeUnsupportedOperation,
			errors.Join(errors.New("paired scan update requires an indexed target"), errors.ErrPermanent))
	}
	slices.SortFunc(ids[:], model.TableID.Compare)
	plan, err := bindMutationPlan(ctx, a.Store, base, planParticipants{reads: ids[:], writes: ids[:]})
	if err != nil {
		return nil, err
	}
	return &PairUpdatePlan{plannedWriter{a.Store, a.Request, base, plan}, a.Limits, selectPair, scan}, nil
}

// PairUpdateWriter holds an admitted command and its original writer registration. It owns neither renewal
// nor release. Its [PairUpdateWriter.BuildFiles] result can validate the original build but cannot publish it.
type PairUpdateWriter struct {
	plan PairUpdatePlan
	pairHold
}

// AdmitWriter registers the exact reserved command on the planned base, including current grants for both
// writers. The caller must maintain and release the returned registration and its own reservation.
func (p *PairUpdatePlan) AdmitWriter(ctx context.Context, a WriterPinArgs) (*PairUpdateWriter, error) {
	if p == nil {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("missing pair UPDATE plan"))
	}
	pin, err := p.writer.pin(ctx, a)
	if err != nil {
		return nil, err
	}
	return &PairUpdateWriter{*p, pairHold{pin, new(atomic.Bool), a.Identity, a.Reservation}}, nil
}

// Pinned returns the original registration for maintenance and release, not evidence that it is still live.
func (w PairUpdateWriter) Pinned() catalog.Pinned { return w.pin }

// Preview replays the registered operations at their original record with fresh READ on both writers. Success
// returns only local images; the registration is not permission to deliver rows or publish a change.
func (w *PairUpdateWriter) Preview(ctx context.Context, a RewriteRead) ([2]model.Batch, error) {
	pair, err := w.observe(ctx, a)
	if err != nil {
		return [2]model.Batch{}, err
	}
	return [2]model.Batch{pair.images[0].after, pair.images[1].after}, nil
}

// observe binds private replay to the registered command, record and deadline.
func (w *PairUpdateWriter) observe(ctx context.Context, a RewriteRead) (pairObservation, error) {
	if err := a.MaintenanceRead.validate(ctx); err != nil {
		return pairObservation{}, err
	}
	if w == nil || w.plan.writer.store == nil || a.Deadline.After(w.pin.Registration.Deadline) {
		return pairObservation{}, errors.ErrInvalidArgument(ctx, errors.New("pair UPDATE replay requires its registered writer and deadline"))
	}
	return w.plan.writer.source(a).pairReplay(ctx, w.plan.limits, w.plan.selectPair)
}

// Build replays the registered operations, then recaptures each original image with fresh READ before building its
// direct native overwrite under the registered attempt. Output positions follow frozen write-set order. A table
// with no match has a nil image; an identity assignment that matched has a replacement. Failure returns neither
// image. The caller owns returned bytes and its staging scope, including failed cleanup. Build declares no
// upload intent, writes no Blob and cannot validate a caller-supplied image for publication.
func (w *PairUpdateWriter) Build(ctx context.Context, a RewriteRead, s RewriteStaging) ([2]*tableio.FlatImageArgs, error) {
	var result [2]*tableio.FlatImageArgs
	pair, err := w.observe(ctx, a)
	if err != nil {
		return result, err
	}
	reg := w.pin.Registration
	build := UpdateBuildArgs{Tables: a.Tables, Credential: a.Credential, Deadline: a.Deadline, CloseTimeout: a.CloseTimeout,
		Attempt: model.NewAttemptKey(reg.Transaction, reg.Attempt), SnapshotID: s.SnapshotID, TimestampMS: s.TimestampMS,
		Staging: s.Scope, FileBytes: s.FileBytes}
	for i, image := range pair.images {
		result[i], err = image.build(ctx, build, !pair.matched[i])
		if err != nil {
			return [2]*tableio.FlatImageArgs{}, err
		}
	}
	return result, nil
}
