package integrity

import (
	"sync/atomic"

	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// MaintenancePlanArgs supplies a frozen internal command and bounded current catalog discovery.
type MaintenancePlanArgs struct {
	// Store authenticates the caller and supplies the catalog record to plan against.
	Store *catalog.Store
	// Command must be a frozen Compact or Expire and supplies the only target UUID.
	Command model.FrozenCommand
	// Credential must prove Command's context principal; it is not retained.
	Credential auth.Credential
	// Limits bounds the whole catalog's table and constraint inventory.
	Limits UpdateRuleLimits
}

// validate rejects incomplete or unrelated commands before doing any storage work.
func (a MaintenancePlanArgs) validate(ctx context.Context) error {
	if a.Store == nil || !a.Command.Valid() || a.Command.Kind() != model.KindCompact && a.Command.Kind() != model.KindExpire {
		return errors.ErrInvalidArgument(ctx, errors.New("maintenance planning needs a store and a frozen Compact or Expire command"))
	}
	return a.Limits.validate(ctx)
}

// MaintenancePlan binds a single maintenance command to its observed base, target and execution dependencies.
// It retains no credential and protects no files.
type MaintenancePlan struct {
	store   *catalog.Store
	cmd     model.FrozenCommand
	base    catalog.View
	target  model.ImTable
	binding catalog.ExecutionPlan
}

// PlanMaintenance authenticates the caller and selects the command's exact target UUID on one observed
// current base. It refuses constrained or indexed targets and incident foreign keys. It neither registers
// a writer, verifies native contents or ownership, checks maintenance grants nor promises future currentness.
func PlanMaintenance(ctx context.Context, a MaintenancePlanArgs) (*MaintenancePlan, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := a.validate(ctx); err != nil {
		return nil, err
	}
	if err := proveCaller(ctx, a.Store, a.Command.Principal(), a.Credential); err != nil {
		return nil, err
	}
	cmd := a.Command.Command()
	var id model.TableID
	switch cmd.Type() {
	case model.CommandTypeCompact:
		id = cmd.Compact().Table()
	case model.CommandTypeExpire:
		id = cmd.Expire().Table()
	default:
		return nil, errors.ErrInvalidArgument(ctx, errors.New("unexpected maintenance operation"))
	}
	base, err := a.Store.Current(ctx)
	if err != nil {
		return nil, err
	}
	blocked, err := a.Limits.blockingReference(ctx, base.Snapshot, id, false)
	if err != nil {
		return nil, err
	}
	for _, tb := range base.Snapshot.GetTables().All() {
		if tb.GetID() != id {
			continue
		}
		if blocked || tb.GetConstraints().Len() != 0 || tb.GetIndexes().Len() != 0 {
			return nil, errors.E(ctx, errors.CatRequest, errors.TypeUnsupportedOperation,
				errors.Join(errors.New("maintenance writer cannot validate dependent constraints or indexes"), errors.ErrPermanent))
		}
		ids := []model.TableID{id}
		plan, err := bindMutationPlan(ctx, a.Store, base, planParticipants{reads: ids, writes: ids})
		if err != nil {
			return nil, err
		}
		return &MaintenancePlan{a.Store, a.Command, base, tb, plan}, nil
	}
	return nil, errors.E(ctx, errors.CatCatalog, errors.TypeNotFound, errors.Join(errors.New("maintenance target not found"), errors.ErrPermanent))
}

// MaintenanceWriter retains the command-plan association of a successful exact-base writer registration.
// The caller remains responsible for ownership, continuous registration and reservation maintenance.
type MaintenanceWriter struct {
	plan         MaintenancePlan
	pin          catalog.Pinned
	identity     catalog.Identity
	ticket       model.PublicationTicket
	declarations *atomic.Uint32
}

// AdmitWriter reauthenticates and invokes ordinary writer admission for the bound command, plan and base.
// It cannot rebase. Success transfers responsibility for releasing the registration to the caller; failure
// decides no outcome. Neither possession nor admission licenses publication or deletion of old data.
func (p *MaintenancePlan) AdmitWriter(ctx context.Context, a WriterPinArgs) (*MaintenanceWriter, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if p == nil || p.store == nil || a.Deadline.IsZero() {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("missing maintenance plan or admission deadline"))
	}
	if err := proveCaller(ctx, p.store, p.cmd.Principal(), a.Credential); err != nil {
		return nil, err
	}
	pin, err := p.store.PinWriterAt(ctx, catalog.PinArgs{Kind: catalog.PinWriter, Command: p.cmd, Plan: &p.binding, Identity: &a.Identity,
		Reservation: &a.Reservation, Deadline: a.Deadline, Credential: a.Credential}, p.base)
	if err != nil {
		return nil, err
	}
	return &MaintenanceWriter{plan: *p, pin: pin, identity: a.Identity, ticket: a.Reservation, declarations: new(atomic.Uint32)}, nil
}

// Pinned returns the original registration for maintenance and release, not evidence that it is still live.
func (w MaintenanceWriter) Pinned() catalog.Pinned { return w.pin }
