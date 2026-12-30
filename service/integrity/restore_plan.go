package integrity

import (
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// RestorePlanArgs supplies one restore-only command for metadata planning, not writer admission.
type RestorePlanArgs struct {
	// Store authenticates the principal and supplies the selected current catalog.
	Store *catalog.Store
	// Request is a frozen restore-only request, with no reads, results or repeated targets.
	Request model.Request
	// Credential must prove the context and request principal. It is not retained.
	Credential auth.Credential
	// Limits bounds the whole current table and definition inventory.
	Limits UpdateRuleLimits
	// Participants bounds explicit targets together with unchanged incident FK peers.
	Participants int
}

// validate rejects missing dependencies and invalid bounds before authentication or catalog I/O.
func (a RestorePlanArgs) validate(ctx context.Context) error {
	if a.Store == nil || a.Participants < 1 {
		return errors.ErrInvalidArgument(ctx, errors.New("restore planning needs a store and positive participant bound"))
	}
	return a.Limits.validate(ctx)
}

// RestorePlan contains only observations at the planning base. Neither the view nor the prospective execution
// plan keeps a snapshot protected, verifies a source, or provides RESTORE, WRITE or publication authority.
type RestorePlan struct {
	base       catalog.View
	execution  catalog.ExecutionPlan
	request    model.Request
	store      *catalog.Store
	limits     UpdateRuleLimits
	peers      int
	scanTarget model.TableID
}

// Base returns the view observed at planning, without a pin or an assurance that it remains current.
func (p RestorePlan) Base() catalog.View { return p.base }

// Execution returns the prospective participant and restore-root commitments, not an admission result.
func (p RestorePlan) Execution() catalog.ExecutionPlan { return p.execution }

// PinWriter attempts exact-base registration with this plan's own command and commitments. It reauthenticates
// the request principal and lets ordinary catalog admission check current grants and retained source bindings.
// The caller remains responsible for ownership, its reservation and the lifetime of a successful registration.
// Nothing here stages a restore or authorizes publication.
func (p *RestorePlan) PinWriter(ctx context.Context, a WriterPinArgs) (catalog.Pinned, error) {
	if err := ctx.Err(); err != nil {
		return catalog.Pinned{}, err
	}
	if p == nil {
		return catalog.Pinned{}, errors.ErrInvalidArgument(ctx, errors.New("missing restore plan"))
	}
	return (plannedWriter{p.store, p.request, p.base, p.execution}).pin(ctx, a)
}

// PlanRestore authenticates the frozen request's principal, then resolves the strict restore inventory and
// participant definition commitments against one selected current record. It does not open requested source
// snapshots, check their retention or grants, compute rows, acquire a reservation, or stage any output.
func PlanRestore(ctx context.Context, a RestorePlanArgs) (*RestorePlan, error) {
	return a.plan(ctx, false)
}

// PlanScanRestore binds one indexed restore target and its unchanged constraint peers. Validation requires a
// same-schema restore, replays the final rows and drops only that target's indexes. It neither adopts the
// historical indexes nor bypasses the normal source, grant, registration or closure checks.
func PlanScanRestore(ctx context.Context, a RestorePlanArgs) (*RestorePlan, error) {
	return a.plan(ctx, true)
}

// plan binds the restore inventory and, in scan mode, the one indexed writer whose descriptors must be removed.
func (a RestorePlanArgs) plan(ctx context.Context, scan bool) (*RestorePlan, error) {
	if err := a.validate(ctx); err != nil {
		return nil, err
	}
	selections, err := a.Request.RestoreSelections(ctx, min(a.Participants, a.Limits.Tables))
	if err != nil {
		return nil, err
	}
	if err := proveRequestCaller(ctx, a.Store, a.Request, a.Credential); err != nil {
		return nil, err
	}
	base, err := a.Store.Current(ctx)
	if err != nil {
		return nil, err
	}
	b, err := bindRestore(ctx, selections, base.Snapshot, a.Limits, a.Participants)
	if err != nil {
		return nil, err
	}
	var target model.TableID
	if scan {
		if len(b.Writes) != 1 {
			return nil, errors.ErrInvalidArgument(ctx, errors.New("scan restore requires one indexed restore target"))
		}
		tb, ok := base.Snapshot.GetTables().Get(selections[0].Name)
		if !ok || tb.GetIndexes().Len() == 0 || tb.GetID() != b.Writes[0] {
			return nil, errors.ErrInvalidArgument(ctx, errors.New("scan restore target has no bound indexes"))
		}
		target = tb.GetID()
	}
	plan, err := bindMutationPlan(ctx, a.Store, base, planParticipants{reads: b.Rules.Reads, writes: b.Writes, roots: b.Roots})
	if err != nil {
		return nil, err
	}
	return &RestorePlan{base: base, execution: plan, request: a.Request, store: a.Store, limits: a.Limits, peers: a.Participants, scanTarget: target}, nil
}
