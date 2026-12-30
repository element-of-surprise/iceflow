package integrity

import (
	"slices"
	"sync/atomic"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// UpdatePlan binds one single-target UPDATE to its frozen request, original record and constraint definitions.
// It retains no credential or root and does not attest to permissions or ownership.
type UpdatePlan struct {
	writer plannedWriter
	limits UpdateRuleLimits
	rules  updatePolicy
}

// updateMode identifies the supported FK obligations of the sole writer.
type updateMode uint8

const (
	updateIsolated updateMode = iota
	updateSelf
	updateChild
	updateParent
	updateSelfCascade
	updateSequence
	mixedSequence
	deleteSequence
	appendSequence
	queryAppendSequence
)

// updatePolicy selects the exact FK profile to replay. A distinct peer is read-only and comes from the planning base.
type updatePolicy struct {
	mode        updateMode
	peer        model.ImTable
	edges       int
	dropIndexes bool
}

// UpdatePlanArgs supplies the single-target UPDATE, caller credential, catalog and constraint discovery limits.
type UpdatePlanArgs SchemaPlanArgs

// PlanIsolatedUpdate binds only an existing sole writer with no incident FKs or indexes. The UPDATE must have
// no explicit reads or requested results. Local constraints and assignments are evaluated during native replay,
// not during planning. This call starts no attempt and does not authorize or protect I/O.
func PlanIsolatedUpdate(ctx context.Context, args UpdatePlanArgs) (*UpdatePlan, error) {
	return args.plan(ctx, updatePolicy{mode: updateIsolated}, model.TableName{})
}

// PlanScanUpdate binds a result-free isolated UPDATE on an indexed table. It registers the normal closure,
// never probes an index, and uses the caller's bounded native scan to check all local constraints. A matched
// overwrite removes every target descriptor in the same candidate; no match builds nothing. It refuses incident FKs.
func PlanScanUpdate(ctx context.Context, args UpdatePlanArgs) (*UpdatePlan, error) {
	return args.plan(ctx, updatePolicy{mode: updateIsolated, dropIndexes: true}, model.TableName{})
}

// PlanUpdateSequence binds an unindexed isolated target for [PreviewUpdateSequence]'s bounded operation profile.
// Admission registers the entire original command; build and validation independently replay every operation.
// Only the checked final rows can be staged. No matching UPDATE yields no build. Indexed declarations and FK
// participants are unsupported. The caller must independently maintain registration, reservation and ownership.
func PlanUpdateSequence(ctx context.Context, args UpdatePlanArgs) (*UpdatePlan, error) {
	return args.plan(ctx, updatePolicy{mode: updateSequence}, model.TableName{})
}

// PlanMixedSequence binds a bounded sequence containing both UPDATE and DELETE and optional mode switches on one
// unindexed table without incident FKs. Every predicate sees the current overlay, not the originally scanned rows.
// Both build and validation replay the complete registered request. There is no intermediate write or result.
func PlanMixedSequence(ctx context.Context, args UpdatePlanArgs) (*UpdatePlan, error) {
	return args.plan(ctx, updatePolicy{mode: mixedSequence}, model.TableName{})
}

// PlanDeleteSequence binds repeated DELETEs or a single DELETE with mode switches on one unindexed FK-isolated writer.
// Predicates see the survivors of prior statements. Planning does not authorize or publish the deletion.
func PlanDeleteSequence(ctx context.Context, args UpdatePlanArgs) (*UpdatePlan, error) {
	return args.plan(ctx, updatePolicy{mode: deleteSequence}, model.TableName{})
}

// PlanScanDeleteSequence binds [PlanDeleteSequence]'s replay on an indexed isolated target. Only a matched
// rewrite may discard descriptors or replace them with a verified rebuild over the final rows.
func PlanScanDeleteSequence(ctx context.Context, args UpdatePlanArgs) (*UpdatePlan, error) {
	return args.plan(ctx, updatePolicy{mode: deleteSequence, dropIndexes: true}, model.TableName{})
}

// PlanScanUpdateSequence binds [PlanUpdateSequence]'s ordered replay to an indexed isolated target. No index
// is consulted. A matched overwrite removes its old descriptors or validates a rebuilt index on the final rows.
func PlanScanUpdateSequence(ctx context.Context, args UpdatePlanArgs) (*UpdatePlan, error) {
	return args.plan(ctx, updatePolicy{mode: updateSequence, dropIndexes: true}, model.TableName{})
}

// PlanScanMixedSequence binds [PlanMixedSequence]'s ordered replay to an indexed isolated target. All checks
// scan the overlay. A matched overwrite removes its old descriptors or validates a rebuilt index on the survivors.
func PlanScanMixedSequence(ctx context.Context, args UpdatePlanArgs) (*UpdatePlan, error) {
	return args.plan(ctx, updatePolicy{mode: mixedSequence, dropIndexes: true}, model.TableName{})
}

// ordered reports whether this writer replays multiple row operations against a single overlay.
func (m updateMode) ordered() bool {
	return m == updateSequence || m == mixedSequence || m == deleteSequence || m == appendSequence || m == queryAppendSequence
}

// selectSequence binds the frozen operation shape for an ordered writer; other policies select nothing.
func (m updateMode) selectSequence(req model.Request) (model.TableName, []*pb.SetConstraintMode, bool) {
	switch m {
	case updateSequence:
		return req.UpdateSequence()
	case mixedSequence:
		return req.MixedSequence()
	case deleteSequence:
		return req.DeleteSequence()
	case appendSequence:
		return req.AppendSequence()
	case queryAppendSequence:
		return req.QueryAppendSequence()
	}
	return model.TableName{}, nil, false
}

// PlanAppendSequence binds a bounded sequence with at least one inline APPEND to one unindexed FK-isolated
// target. Inputs must exactly match the decoded row schema; no query source, defaults or coercions are supported.
// Later operations see appended rows, and validation freshly replays the complete sequence. It grants no write permit.
func PlanAppendSequence(ctx context.Context, args UpdatePlanArgs) (*UpdatePlan, error) {
	return args.plan(ctx, updatePolicy{mode: appendSequence}, model.TableName{})
}

// PlanQueryAppendSequence binds a bounded sequence with a query-sourced APPEND to one unindexed FK-isolated
// target. A direct scan must declare the target for READ and uses the preceding overlay. A source-free query
// needs no declared read. Both execute through the supplied bounded compiler and must match the target columns.
func PlanQueryAppendSequence(ctx context.Context, args UpdatePlanArgs) (*UpdatePlan, error) {
	return args.plan(ctx, updatePolicy{mode: queryAppendSequence}, model.TableName{})
}

// PlanScanAppendSequence requires an indexed target and enforces [PlanAppendSequence]'s isolated-table checks.
// No index is consulted. A matched rewrite removes the old descriptors or rebuilds all of them from the final rows.
func PlanScanAppendSequence(ctx context.Context, args UpdatePlanArgs) (*UpdatePlan, error) {
	return args.plan(ctx, updatePolicy{mode: appendSequence, dropIndexes: true}, model.TableName{})
}

// PlanScanQueryAppendSequence applies [PlanQueryAppendSequence] to an indexed target. Queries read the overlay,
// never the index. A matched rewrite must drop or rebuild all base descriptors from the verified final child.
func PlanScanQueryAppendSequence(ctx context.Context, args UpdatePlanArgs) (*UpdatePlan, error) {
	return args.plan(ctx, updatePolicy{mode: queryAppendSequence, dropIndexes: true}, model.TableName{})
}

// PlanSelfUpdate binds a sole UPDATE writer with no indexes and only NO ACTION or RESTRICT self-references.
// Like [PlanIsolatedUpdate], it requires one result-free operation and starts no attempt. Both build and
// validation replay the immediate and deferred obligations, including identity-sensitive RESTRICT.
func PlanSelfUpdate(ctx context.Context, args UpdatePlanArgs) (*UpdatePlan, error) {
	return args.plan(ctx, updatePolicy{mode: updateSelf}, model.TableName{})
}

// PlanScanSelfUpdate binds the same self-FK checks as [PlanSelfUpdate] to an indexed sole writer. Replay scans
// the whole target; an overwrite must remove its old descriptors or validate a replacement over the new rows.
func PlanScanSelfUpdate(ctx context.Context, args UpdatePlanArgs) (*UpdatePlan, error) {
	return args.plan(ctx, updatePolicy{mode: updateSelf, dropIndexes: true}, model.TableName{})
}

// PlanChildUpdate binds a result-free UPDATE on an unindexed child and its one distinct read-only parent.
// Every incident FK must point from the child to that parent. Admission registers both dependencies; it does not
// grant caller READ on the parent. Build and validation require fresh READ on both. It supports no cascade write.
func PlanChildUpdate(ctx context.Context, args UpdatePlanArgs, parent model.TableName) (*UpdatePlan, error) {
	return args.plan(ctx, updatePolicy{mode: updateChild}, parent)
}

// PlanParentUpdate binds a result-free UPDATE on an unindexed parent with a single distinct referencing child.
// All incident FKs must be incoming NO ACTION or RESTRICT. Replay checks the unchanged child's references but never
// writes it. Registration names both readers and only the parent writer; ordinary protected scans still require READ.
func PlanParentUpdate(ctx context.Context, args UpdatePlanArgs, child model.TableName) (*UpdatePlan, error) {
	return args.plan(ctx, updatePolicy{mode: updateParent}, child)
}

// PlanScanChildUpdate binds the same dependency and FK checks as [PlanChildUpdate], but requires an indexed
// child. A matched overwrite removes its descriptors. The parent is scanned under fresh READ and never edited.
func PlanScanChildUpdate(ctx context.Context, args UpdatePlanArgs, parent model.TableName) (*UpdatePlan, error) {
	return args.plan(ctx, updatePolicy{mode: updateChild, dropIndexes: true}, parent)
}

// PlanScanParentUpdate binds the same dependency and FK checks as [PlanParentUpdate], but requires an indexed
// parent. A matched overwrite removes its descriptors. The child remains read-only, even if it is indexed.
func PlanScanParentUpdate(ctx context.Context, args UpdatePlanArgs, child model.TableName) (*UpdatePlan, error) {
	return args.plan(ctx, updatePolicy{mode: updateParent, dropIndexes: true}, child)
}

// PlanSelfCascadeUpdate binds a result-free single UPDATE with exactly one incident self ON UPDATE CASCADE.
// Edges bounds original matches from 1 to 4096. Protected build and validation require disjoint child and parent
// fields and unambiguous original matches, and check both direct and final rule timing before issuing any image.
func PlanSelfCascadeUpdate(ctx context.Context, args UpdatePlanArgs, edges int) (*UpdatePlan, error) {
	return args.plan(ctx, updatePolicy{mode: updateSelfCascade, edges: edges}, model.TableName{})
}

// PlanScanSelfCascadeUpdate requires an indexed target and enforces [PlanSelfCascadeUpdate]'s bounded one-hop
// replay, including final rows after the induced changes. No index substitutes for a row or edge check.
func PlanScanSelfCascadeUpdate(ctx context.Context, args UpdatePlanArgs, edges int) (*UpdatePlan, error) {
	return args.plan(ctx, updatePolicy{mode: updateSelfCascade, edges: edges, dropIndexes: true}, model.TableName{})
}

// plan binds the chosen FK policy to the exact authenticated request and base, without admitting a writer.
func (args UpdatePlanArgs) plan(ctx context.Context, policy updatePolicy, expected model.TableName) (*UpdatePlan, error) {
	a := SchemaPlanArgs(args)
	if policy.mode == updateSelfCascade && (policy.edges < 1 || policy.edges > 4096) {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("invalid self cascade edge limit"))
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := a.validate(ctx); err != nil {
		return nil, err
	}
	mode := policy.mode
	paired := mode == updateChild || mode == updateParent
	if paired && expected == (model.TableName{}) {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("paired UPDATE requires an expected dependency"))
	}
	name, ok := a.Request.SingleUpdateTarget()
	var modes []*pb.SetConstraintMode
	if mode.ordered() {
		name, modes, ok = mode.selectSequence(a.Request)
		if !ok {
			return nil, errors.E(ctx, errors.CatRequest, errors.TypeUnsupportedOperation,
				errors.Join(errors.New("unsupported ordered UPDATE sequence"), errors.ErrPermanent))
		}
	}
	if !ok {
		return nil, unsupportedUpdate(ctx)
	}
	if err := proveRequestCaller(ctx, a.Store, a.Request, a.Credential); err != nil {
		return nil, err
	}
	base, err := a.Store.Current(ctx)
	if err != nil {
		return nil, err
	}
	t, ok := base.Snapshot.GetTables().Get(name)
	if !ok {
		return nil, errors.ErrUnauthorized(ctx, errors.New("no access to UPDATE target"))
	}
	id := t.GetID()
	for _, m := range modes {
		for _, ref := range m.GetConstraints() {
			if ref.TableUuid != id.String() {
				return nil, errors.ErrInvalidArgument(ctx, errors.New("mode change outside the selected UPDATE table"))
			}
		}
	}
	reads := []model.TableID{id}
	if paired {
		peer, ok := base.Snapshot.GetTables().Get(expected)
		if !ok {
			return nil, errors.ErrUnauthorized(ctx, errors.New("no access to UPDATE dependency"))
		}
		if err := a.Limits.pairProfile(ctx, base.Snapshot, id, peer.GetID(), mode == updateParent); err != nil {
			return nil, err
		}
		policy.peer = peer
		reads = append(reads, peer.GetID())
		slices.SortFunc(reads, model.TableID.Compare)
	} else if mode == updateSelfCascade {
		if _, err := a.Limits.selfCascadeKey(ctx, base.Snapshot, id); err != nil {
			return nil, err
		}
	} else if err := a.Limits.profile(ctx, base.Snapshot, id, mode == updateSelf); err != nil {
		return nil, err
	}
	if policy.dropIndexes && t.GetIndexes().Len() == 0 {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("scan-mode UPDATE requires an indexed target"))
	}
	if !policy.dropIndexes && t.GetIndexes().Len() != 0 {
		return nil, errors.E(ctx, errors.CatRequest, errors.TypeUnsupportedOperation,
			errors.Join(errors.New("UPDATE writer cannot maintain indexes"), errors.ErrPermanent))
	}
	plan, err := bindMutationPlan(ctx, a.Store, base, planParticipants{reads: reads, writes: []model.TableID{id}})
	if err != nil {
		return nil, err
	}
	return &UpdatePlan{plannedWriter{a.Store, a.Request, base, plan}, a.Limits, policy}, nil
}

// UpdateWriter holds one registered UPDATE. The caller must maintain both registration and lane reservation.
type UpdateWriter struct {
	rowRegistration
}

// AdmitWriter authenticates the frozen request, checks its reservation and registers only at the original base.
// Success does not establish final publication authority or continuous protection.
func (p *UpdatePlan) AdmitWriter(ctx context.Context, a WriterPinArgs) (*UpdateWriter, error) {
	if p == nil {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("missing UPDATE plan"))
	}
	pin, err := p.writer.pin(ctx, a)
	if err != nil {
		return nil, err
	}
	return &UpdateWriter{rowRegistration{p.writer, p.limits, pin, a.Identity, a.Reservation, new(atomic.Uint32), p.rules, p.rules.dropIndexes}}, nil
}

// Pinned returns the original handle for maintenance or release, not evidence that the registration remains live.
func (w UpdateWriter) Pinned() catalog.Pinned { return w.pin }

// Build reruns the original UPDATE and its local and admitted FK checks under fresh READ and recaptures the
// original target. Output names derive solely from the registration. No match returns no build; a matched assignment
// may preserve values. This declares and uploads no files and issues no receipt.
func (w *UpdateWriter) Build(ctx context.Context, a RewriteRead, s RewriteStaging) (*RewriteBuild, error) {
	if w == nil {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("missing admitted UPDATE writer"))
	}
	return w.build(ctx, a, s)
}
