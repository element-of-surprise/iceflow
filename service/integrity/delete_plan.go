package integrity

import (
	"time"

	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
)

// DeletePlanArgs selects a single-operation request for metadata-only planning at a freshly observed head.
type DeletePlanArgs struct {
	// Store authenticates the caller and supplies both the base snapshot and its constraint bindings.
	Store *catalog.Store
	// Request must contain only one DELETE of its only declared writer, without declared reads or results.
	Request model.Request
	// Credential must prove the request principal; it is not retained in the plan.
	Credential auth.Credential
	// Limits bounds discovery, not catalog ancestry. Planning validates only discovery limits; Preview requires
	// the retained limits to include valid row-analysis bounds as well.
	Limits DeleteSelectionLimits
}

// validate checks the local request profile before any catalog access.
func (a DeletePlanArgs) validate(ctx context.Context) error {
	if a.Store == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("DELETE planning requires a catalog"))
	}
	if !a.Request.IsSingleDelete() {
		return errors.E(ctx, errors.CatRequest, errors.TypeUnsupportedOperation,
			errors.Join(errors.New("plan requires one DELETE, one declared writer and no declared reads or results"), errors.ErrPermanent))
	}
	if !a.Limits.discovery().valid() {
		return errors.ErrInvalidArgument(ctx, errors.New("DELETE planning requires valid discovery limits"))
	}
	return nil
}

// proveRequestCaller requires the credential, context and frozen request to identify the same principal before lookup.
func proveRequestCaller(ctx context.Context, store *catalog.Store, req model.Request, cred auth.Credential) error {
	return proveCaller(ctx, store, req.Principal(), cred)
}

// proveCaller requires both context and freshly authenticated credential to name the frozen command's principal.
func proveCaller(ctx context.Context, store *catalog.Store, principal model.Principal, cred auth.Credential) error {
	p, err := auth.Principal(ctx)
	if err != nil {
		return err
	}
	if p != principal {
		return errors.ErrInvalidArgument(ctx, errors.New("context principal differs from frozen command"))
	}
	got, err := store.Authenticate(ctx, cred)
	if err != nil {
		return err
	}
	if got != p {
		return errors.ErrUnauthorized(ctx, errors.New("credential does not prove the command principal"))
	}
	return nil
}

// DeletePlan binds one frozen request, catalog, observed base and prospective plan. It retains no credential.
// Neither the plan nor possession of it is a write permit.
type DeletePlan struct {
	base      catalog.View
	execution catalog.ExecutionPlan
	request   model.Request
	store     *catalog.Store
	limits    DeleteSelectionLimits
}

// Base returns the view that was current at planning. Nothing keeps it current or pinned.
func (p DeletePlan) Base() catalog.View { return p.base }

// Execution returns the prospective plan with its immutable participant sets, name bindings and definitions.
func (p DeletePlan) Execution() catalog.ExecutionPlan { return p.execution }

// DeleteWriterArgs supplies the caller-held reservation and fresh credential for exact-base writer admission.
type DeleteWriterArgs struct {
	// Identity must be the durable identity of the plan's frozen command.
	Identity catalog.Identity
	// Reservation must be the same Store's held ticket for Identity and remains the caller's to release.
	Reservation model.PublicationTicket
	// Credential must authenticate the plan's principal, which must also be the context principal.
	Credential auth.Credential
	// Deadline is the requested registration deadline, no later than the reservation's hard deadline.
	Deadline time.Time
}

// WriterPinArgs supplies the same reservation and credential inputs for exact-base mutation admission.
type WriterPinArgs = DeleteWriterArgs

// PinWriter reauthenticates the context and frozen request principal, then attempts writer registration on the
// planning Store with the plan's own command, base and execution bindings. It never substitutes a plan or falls
// back to ordinary Pin. Ordinary catalog admission authenticates again and checks the current execute grants.
// The caller must independently establish ownership and maintain the ticket and any successful
// registration. A refusal is not an abort; a registration does not authorize publication.
func (p *DeletePlan) PinWriter(ctx context.Context, a DeleteWriterArgs) (catalog.Pinned, error) {
	if err := ctx.Err(); err != nil {
		return catalog.Pinned{}, err
	}
	if p == nil {
		return catalog.Pinned{}, errors.ErrInvalidArgument(ctx, errors.New("missing DELETE plan"))
	}
	return (plannedWriter{p.store, p.request, p.base, p.execution}).pin(ctx, a)
}

// plannedWriter carries a planner's immutable selection into the catalog's ordinary exact-base admission.
type plannedWriter struct {
	store     *catalog.Store
	request   model.Request
	base      catalog.View
	execution catalog.ExecutionPlan
}

// pin uses only the planner's store, request, base and execution commitments.
func (w plannedWriter) pin(ctx context.Context, a WriterPinArgs) (catalog.Pinned, error) {
	if err := ctx.Err(); err != nil {
		return catalog.Pinned{}, err
	}
	if w.store == nil || a.Deadline.IsZero() {
		return catalog.Pinned{}, errors.ErrInvalidArgument(ctx, errors.New("writer registration requires a bound plan and deadline"))
	}
	if err := proveRequestCaller(ctx, w.store, w.request, a.Credential); err != nil {
		return catalog.Pinned{}, err
	}
	cmd, err := model.FreezeExecute(ctx, w.request)
	if err != nil {
		return catalog.Pinned{}, err
	}
	return w.store.PinWriterAt(ctx, catalog.PinArgs{Kind: catalog.PinWriter, Command: cmd, Identity: &a.Identity,
		Reservation: &a.Reservation, Plan: &w.execution, Credential: a.Credential, Deadline: a.Deadline}, w.base)
}

// PlanSingleDelete authenticates the request principal, discovers all participants at one observed head and
// resolves their constraint commitments against that exact record. A head advance may leave the base historical;
// this call never rebases. Failure returns no plan. It does not evaluate the predicate, authenticate an owner,
// check grants, admit an attempt, register a pin, validate rows or authorize a write.
func PlanSingleDelete(ctx context.Context, a DeletePlanArgs) (*DeletePlan, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := a.validate(ctx); err != nil {
		return nil, err
	}
	if err := proveRequestCaller(ctx, a.Store, a.Request, a.Credential); err != nil {
		return nil, err
	}
	base, err := a.Store.Current(ctx)
	if err != nil {
		return nil, err
	}
	ids, err := RequestDeleteTables(ctx, DeleteSourceArgs{Snapshot: base.Snapshot, Request: a.Request, Limits: a.Limits})
	if err != nil {
		return nil, err
	}
	plan, err := bindMutationPlan(ctx, a.Store, base, planParticipants{reads: ids.Reads, writes: ids.Writes})
	if err != nil {
		return nil, err
	}
	return &DeletePlan{base: base, execution: plan, request: a.Request, store: a.Store, limits: a.Limits}, nil
}

// planParticipants contains the complete discovered sets for one already-selected catalog base.
type planParticipants struct {
	reads, writes []model.TableID
	roots         []model.SnapshotID
}

// bindMutationPlan commits to the selected record's constraint graph and every participant's definitions.
// The caller relinquishes the input slices. It verifies no historical source or current grant.
func bindMutationPlan(ctx context.Context, store *catalog.Store, base catalog.View, ids planParticipants) (catalog.ExecutionPlan, error) {
	var zero catalog.ExecutionPlan
	defs, err := store.BindDefinitions(ctx, base.Snapshot.GetID(), ids.reads)
	if err != nil {
		return zero, err
	}
	if defs.Record != base.Pointer.Snapshot.Digest {
		return zero, errors.E(ctx, errors.CatStorage, errors.TypeCorruptMetadata,
			errors.Join(errors.New("mutation base record differs from bound definition record"), errors.ErrPermanent))
	}
	bindings := make(map[model.TableName]model.TableID, len(ids.reads))
	for name, tb := range base.Snapshot.GetTables().All() {
		if _, ok := defs.Sets.Get(tb.GetID()); ok {
			bindings[name] = tb.GetID()
		}
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	return catalog.ExecutionPlan{Bindings: immutable.NewMap(bindings), ConstraintGraph: defs.Graph, RestoreRoots: immutable.NewSlice(ids.roots),
		Sets: model.EffectiveSets{Reads: immutable.NewSlice(ids.reads), Writes: immutable.NewSlice(ids.writes), Definitions: defs.Sets}}, nil
}
