package integrity

import (
	"slices"
	"sync/atomic"

	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/constraintbind"
	"github.com/element-of-surprise/iceflow/service/model"
)

// MergePlanArgs supplies the same caller identity, current catalog and inventory limits as [SchemaPlanArgs],
// but Request must be a single explicitly keyed MERGE of the sole declared target with inline rows or a
// source-free query, or a direct query of the sole explicitly declared read. Planning does not execute that query.
type MergePlanArgs SchemaPlanArgs

// MergePlan binds the frozen MERGE to one exact catalog base and complete constraint graph. It retains no
// credential and grants neither write authority nor protection from garbage collection.
type MergePlan struct {
	writer      plannedWriter
	limits      UpdateRuleLimits
	dropIndexes bool
}

// PlanMerge authenticates and binds a single target by name, UUID and stored non-deferrable PK or UNIQUE ID.
// It refuses indexes and incident FKs. Hydrated field membership, nullable UNIQUE components, predicate, source,
// clause and constraint checks are deferred to preview. It checks no native file or writer grant and cannot rebase.
func PlanMerge(ctx context.Context, args MergePlanArgs) (*MergePlan, error) {
	return args.plan(ctx, false)
}

// PlanScanMerge binds the same keyed MERGE as [PlanMerge] but requires an indexed target. Both replay passes
// scan native rows. A changed row bag removes all target index descriptors in the same catalog edit; a distinct
// source remains read-only. Registration still requires the advertised index closure to resolve.
func PlanScanMerge(ctx context.Context, args MergePlanArgs) (*MergePlan, error) {
	return args.plan(ctx, true)
}

// plan binds the frozen operation and its dependencies without copying its source rows or expressions.
func (args MergePlanArgs) plan(ctx context.Context, drop bool) (*MergePlan, error) {
	a := SchemaPlanArgs(args)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := a.validate(ctx); err != nil {
		return nil, err
	}
	m, selected := a.Request.SelectMerge()
	if !selected {
		return nil, errors.E(ctx, errors.CatRequest, errors.TypeUnsupportedOperation,
			errors.Join(errors.New("merge plan requires a keyed MERGE with a supported local source and access set"), errors.ErrPermanent))
	}
	if err := proveRequestCaller(ctx, a.Store, a.Request, a.Credential); err != nil {
		return nil, err
	}
	base, err := a.Store.Current(ctx)
	if err != nil {
		return nil, err
	}
	t, err := a.Limits.mergeTarget(ctx, base.Snapshot, m)
	if err != nil {
		return nil, err
	}
	if drop && t.GetIndexes().Len() == 0 {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("scan-mode MERGE requires an indexed target"))
	}
	if !drop && t.GetIndexes().Len() != 0 {
		return nil, errors.E(ctx, errors.CatRequest, errors.TypeUnsupportedOperation,
			errors.Join(errors.New("MERGE writer cannot maintain indexes"), errors.ErrPermanent))
	}
	participants, err := mergeParticipants(ctx, base.Snapshot, t, m)
	if err != nil {
		return nil, err
	}
	plan, err := bindMutationPlan(ctx, a.Store, base, participants)
	if err != nil {
		return nil, err
	}
	return &MergePlan{plannedWriter{a.Store, a.Request, base, plan}, a.Limits, drop}, nil
}

// mergeTarget resolves the selected name and requested UUID and refuses every FK incident on the writer.
func (l UpdateRuleLimits) mergeTarget(ctx context.Context, base model.ImCatalogSnapshot, m model.MergeSelection) (model.ImTable, error) {
	t, ok := base.GetTables().Get(m.Target)
	if !ok || t.GetID().String() != m.TableUUID {
		return model.ImTable{}, errors.E(ctx, errors.CatTable, errors.TypeInvalidConstraint,
			errors.Join(errors.New("MERGE key does not identify the selected table"), errors.ErrPermanent))
	}
	if err := l.profile(ctx, base, t.GetID(), false); err != nil {
		return model.ImTable{}, err
	}
	return t, nil
}

// mergeParticipants binds the local key definition and optional scan after mergeTarget checks the inventory.
// It does not hydrate fields, evaluate any clause or check caller access.
func mergeParticipants(ctx context.Context, base model.ImCatalogSnapshot, t model.ImTable, m model.MergeSelection) (planParticipants, error) {
	key, err := constraintbind.Stored(ctx, t, m.ConstraintID)
	if err != nil {
		return planParticipants{}, err
	}
	if key.Deferrable || key.GetPrimaryKey() == nil && key.GetUnique() == nil {
		return planParticipants{}, errors.E(ctx, errors.CatTable, errors.TypeInvalidConstraint,
			errors.Join(errors.New("MERGE requires a non-deferrable primary or unique key"), errors.ErrPermanent))
	}
	reads := []model.TableID{t.GetID()}
	if m.Source != (model.TableName{}) && m.Source != m.Target {
		source, ok := base.GetTables().Get(m.Source)
		if !ok {
			return planParticipants{}, errors.ErrUnauthorized(ctx, errors.New("no read access to MERGE source"))
		}
		reads = append(reads, source.GetID())
		slices.SortFunc(reads, model.TableID.Compare)
	}
	return planParticipants{reads: reads, writes: []model.TableID{t.GetID()}}, nil
}

// MergeWriter holds one exact command-plan registration. Its caller owns registration and reservation maintenance.
type MergeWriter struct {
	rowRegistration
}

// rowRegistration retains the immutable request, selected base and constraints, and one shared declaration guard.
// Only exact-base admission of a supported single-target UPDATE or MERGE constructs it.
type rowRegistration struct {
	writer       plannedWriter
	limits       UpdateRuleLimits
	pin          catalog.Pinned
	identity     catalog.Identity
	ticket       model.PublicationTicket
	declarations *atomic.Uint32
	update       updatePolicy
	dropIndexes  bool
}

// AdmitWriter freshly authenticates the planned request and registers it with its own durable identity and
// reservation at its exact base. It returns no writer on refusal. Admission is not final publication authority.
func (p *MergePlan) AdmitWriter(ctx context.Context, a WriterPinArgs) (*MergeWriter, error) {
	if p == nil {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("missing MERGE plan"))
	}
	pin, err := p.writer.pin(ctx, a)
	if err != nil {
		return nil, err
	}
	return &MergeWriter{rowRegistration{p.writer, p.limits, pin, a.Identity, a.Reservation, new(atomic.Uint32), updatePolicy{}, p.dropIndexes}}, nil
}

// Pinned returns the original registration for maintenance and release, not evidence that it is still live.
func (w MergeWriter) Pinned() catalog.Pinned { return w.pin }
