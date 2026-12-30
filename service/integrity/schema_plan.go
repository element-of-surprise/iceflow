package integrity

import (
	"sync/atomic"
	"time"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/tableio"
)

// SchemaPlanArgs identifies one schema evolution operation on one freshly selected catalog record.
type SchemaPlanArgs struct {
	// Store authenticates the principal and supplies the catalog contents.
	Store *catalog.Store
	// Request must select a single supported edit or a sequence of renames and reorders on its sole writer.
	Request model.Request
	// Credential must prove the frozen request's principal; it is not retained.
	Credential auth.Credential
	// Limits bounds discovery of current FK participants across the complete base.
	Limits UpdateRuleLimits
}

// validate checks required resources and bounds before accessing the catalog.
func (a SchemaPlanArgs) validate(ctx context.Context) error {
	if a.Store == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("schema planning requires a catalog"))
	}
	return a.Limits.validate(ctx)
}

// SchemaPlan retains the request, exact base and execution commitments, not a credential or permission to write.
type SchemaPlan struct {
	writer  plannedWriter
	target  model.ImTable
	changes []*pb.SchemaChange
}

// PlanSchemaEdit binds one supported native schema operation to its named table on an observed current record. It
// refuses constrained or indexed targets and incident foreign keys. It neither admits a writer nor checks
// native metadata, READ grants, live ownership, grant authority to publish or future head stability.
func PlanSchemaEdit(ctx context.Context, a SchemaPlanArgs) (*SchemaPlan, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := a.validate(ctx); err != nil {
		return nil, err
	}
	name, ok := a.Request.SchemaEditTarget()
	if !ok {
		return nil, errors.E(ctx, errors.CatRequest, errors.TypeUnsupportedOperation,
			errors.Join(errors.New("schema plan requires a supported evolution on only its declared writer"), errors.ErrPermanent))
	}
	if err := proveRequestCaller(ctx, a.Store, a.Request, a.Credential); err != nil {
		return nil, err
	}
	base, err := a.Store.Current(ctx)
	if err != nil {
		return nil, err
	}
	tb, err := a.Limits.schemaTarget(ctx, base.Snapshot, name)
	if err != nil {
		return nil, err
	}
	ids := []model.TableID{tb.GetID()}
	plan, err := bindMutationPlan(ctx, a.Store, base, planParticipants{reads: ids, writes: ids})
	if err != nil {
		return nil, err
	}
	// The frozen request's shape cannot change. Copy the edits only for a successfully bound plan.
	_, changes, _ := a.Request.SchemaEdits()
	return &SchemaPlan{writer: plannedWriter{a.Store, a.Request, base, plan}, target: tb, changes: changes}, nil
}

// schemaTarget checks the entire bounded inventory before accepting an unindexed, constraint-free table with
// no incident foreign keys. It neither hydrates its native schema nor evaluates any proposed field change.
func (l UpdateRuleLimits) schemaTarget(ctx context.Context, base model.ImCatalogSnapshot, name model.TableName) (model.ImTable, error) {
	tb, ok := base.GetTables().Get(name)
	if !ok {
		return model.ImTable{}, errors.E(ctx, errors.CatCatalog, errors.TypeNotFound, errors.Join(errors.New("schema target not found"), errors.ErrPermanent))
	}
	blocked, err := l.blockingReference(ctx, base, tb.GetID(), false)
	if err != nil {
		return model.ImTable{}, err
	}
	if blocked || tb.GetConstraints().Len() != 0 || tb.GetIndexes().Len() != 0 {
		return model.ImTable{}, errors.E(ctx, errors.CatRequest, errors.TypeUnsupportedOperation,
			errors.Join(errors.New("schema writer cannot validate dependent constraints or indexes"), errors.ErrPermanent))
	}
	return tb, nil
}

// SchemaWriter retains one plan and the writer registration acquired for it; it does not maintain either hold.
type SchemaWriter struct {
	plan         SchemaPlan
	pin          catalog.Pinned
	identity     catalog.Identity
	ticket       model.PublicationTicket
	declarations *atomic.Bool
}

// AdmitWriter reauthenticates, checks grants and registers the plan on its original base without rebasing.
// The caller owns registration and reservation maintenance and release. Refusal decides no transaction outcome.
func (p *SchemaPlan) AdmitWriter(ctx context.Context, a WriterPinArgs) (*SchemaWriter, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if p == nil || len(p.changes) == 0 {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("missing schema plan"))
	}
	pin, err := p.writer.pin(ctx, a)
	if err != nil {
		return nil, err
	}
	return &SchemaWriter{plan: *p, pin: pin, identity: a.Identity, ticket: a.Reservation, declarations: new(atomic.Bool)}, nil
}

// Pinned returns the original registration for maintenance and release, not evidence of continuing protection.
func (w SchemaWriter) Pinned() catalog.Pinned { return w.pin }

// SchemaPreviewArgs supplies a fresh credential, the native reader, and bounded cursor lifetime, not a target or edit.
type SchemaPreviewArgs struct {
	// Tables reads the exact native metadata through the catalog and cache.
	Tables *tableio.Manager
	// Credential must prove the request principal and independently allow current READ.
	Credential auth.Credential
	// Deadline is the cursor's hard deadline, no later than the writer's registered deadline.
	Deadline time.Time
	// CloseTimeout bounds the cursor's independent release.
	CloseTimeout time.Duration
	// TimestampMS is the proposed metadata timestamp in Unix milliseconds, not a grant or server time.
	TimestampMS int64
}

// validate refuses incomplete native reader inputs.
func (a SchemaPreviewArgs) validate(ctx context.Context) error {
	if a.Tables == nil || a.Deadline.IsZero() || a.CloseTimeout <= 0 || a.TimestampMS <= 0 {
		return errors.ErrInvalidArgument(ctx, errors.New("invalid schema preview resources or time bounds"))
	}
	return nil
}

// Preview derives native metadata from only the admitted command and exact original table metadata under fresh READ.
// The caller must maintain the registration and reservation and stop on loss. Success returns caller-owned bytes;
// this does not confirm outputs, validate a candidate, prepare or publish a change.
func (w *SchemaWriter) Preview(ctx context.Context, a SchemaPreviewArgs) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := a.validate(ctx); err != nil {
		return nil, err
	}
	if w == nil || len(w.plan.changes) == 0 || a.Deadline.After(w.pin.Registration.Deadline) {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("schema preview requires the admitted writer and its deadline"))
	}
	p := w.plan.writer
	if err := proveRequestCaller(ctx, p.store, p.request, a.Credential); err != nil {
		return nil, err
	}
	ref := p.base.Pointer.Snapshot
	r := tableio.MetadataRead{Table: w.plan.target, Snapshot: p.base.Snapshot.GetID(), Record: model.NewObjectKey(ref.Location, ref.Digest),
		Credential: a.Credential, Deadline: a.Deadline, CloseTimeout: a.CloseTimeout}
	if len(w.plan.changes) > 1 {
		overlay := tableio.RenameOverlayArgs{TimestampMS: a.TimestampMS, Changes: w.plan.changes}
		return a.Tables.PreviewRenameOverlay(ctx, p.store, r, overlay)
	}
	switch c := w.plan.changes[0].GetChange().(type) {
	case *pb.SchemaChange_Add:
		return a.Tables.PreviewAddMetadata(ctx, p.store, r, tableio.AddColumnArgs{Field: c.Add, TimestampMS: a.TimestampMS})
	case *pb.SchemaChange_DropFieldId:
		return a.Tables.PreviewDropMetadata(ctx, p.store, r, tableio.DropColumnArgs{FieldID: c.DropFieldId, TimestampMS: a.TimestampMS})
	case *pb.SchemaChange_Reorder:
		return a.Tables.PreviewReorderMetadata(ctx, p.store, r, tableio.ReorderColumnArgs{FieldIDs: c.Reorder.GetFieldIds(), TimestampMS: a.TimestampMS})
	case *pb.SchemaChange_Rename:
		return a.Tables.PreviewRenameMetadata(ctx, p.store, r, tableio.RenameColumnArgs{FieldID: c.Rename.FieldId, Name: c.Rename.Name, TimestampMS: a.TimestampMS})
	case *pb.SchemaChange_Promote:
		return a.Tables.PreviewPromoteMetadata(ctx, p.store, r, tableio.PromoteColumnArgs{FieldID: c.Promote.FieldId,
			Type: c.Promote.Type.GetPrimitive(), Decimal: c.Promote.Type.GetDecimal(), TimestampMS: a.TimestampMS})
	default:
		return nil, errors.ErrInvalidArgument(ctx, errors.New("admitted schema edit is unset"))
	}
}
