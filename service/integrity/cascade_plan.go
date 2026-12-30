package integrity

import (
	"sync/atomic"

	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/tableio"
)

// CascadePlan binds a result-free UPDATE and its induced child writer to one exact catalog record.
// It retains no credential. Neither planning nor pinning validates rows or establishes owner authority.
type CascadePlan struct {
	writer plannedWriter
	child  model.TableName
	limits UpdateRuleLimits
}

// CascadeImages exposes local overwrite images, not a prepared catalog edit. Public descriptors can be replaced
// without changing the private inventory or receipt candidate. The original payload bytes are shared and must not
// be modified while in use. Changing their contents can invalidate declaration, confirmation and validation.
type CascadeImages struct {
	// Parent is present for every matched direct UPDATE, including a value-preserving assignment.
	Parent *tableio.FlatImageArgs
	// Child is present only when a referencing row changed.
	Child  *tableio.FlatImageArgs
	output *cascadeOutputs
}

// cascadeOutputs retains the exact descriptors from a successful build, independent of the public image fields.
type cascadeOutputs struct {
	writer CascadeWriter
	*pairedDeclarations
	edges int
}

// DeclareOutputs checks the original files together and spends the writer's only declaration pass, shared by
// all of its builds. A failed send is never replayed. Success observes each expected upload intent but neither
// uploads the payloads nor proves that the writer remains live. The caller must maintain both holds.
func (b *CascadeImages) DeclareOutputs(ctx context.Context, cred auth.Credential, limit int) error {
	if b == nil || b.output == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("missing admitted cascade build"))
	}
	return b.output.declare(ctx, cred, limit)
}

// ConfirmInventory authenticates the original caller and confirms this build's successfully declared inventory
// against durable intents and stored payload bytes. It returns fresh objects.pb bytes, not a receipt or evidence of
// row validity. It cannot adopt another build's declaration or turn a late intent into an acknowledged send.
func (b *CascadeImages) ConfirmInventory(ctx context.Context, cred auth.Credential, limit int) (model.ObjectRef, []byte, error) {
	if b == nil || b.output == nil {
		return model.ObjectRef{}, nil, errors.ErrInvalidArgument(ctx, errors.New("missing admitted cascade build"))
	}
	return b.output.confirm(ctx, cred, limit)
}

// Build recomputes the original two-table cascade, then separately recaptures each original image with fresh READ.
// Each replacement is reopened and compared against the corresponding checked rows. Both tables use the registered
// attempt and the supplied table-local snapshot ID, time and staging bounds. No match returns nil without error;
// any failure returns neither image. It issues no upload declaration, validation receipt or write permit.
func (w *CascadeWriter) Build(ctx context.Context, a RewriteRead, s RewriteStaging, edges int) (*CascadeImages, error) {
	step, err := w.Preview(ctx, a, edges)
	if err != nil {
		return nil, err
	}
	reg := w.pin.Registration
	build := UpdateBuildArgs{Tables: a.Tables, Credential: a.Credential, Deadline: a.Deadline, CloseTimeout: a.CloseTimeout,
		Attempt: model.NewAttemptKey(reg.Transaction, reg.Attempt), SnapshotID: s.SnapshotID, TimestampMS: s.TimestampMS,
		Staging: s.Scope, FileBytes: s.FileBytes}
	direct := step.Parent.replacement()
	direct.checkedStore = w.plan.writer.store
	parent, err := direct.build(ctx, build, !step.Parent.anyMatch())
	if err != nil {
		return nil, err
	}
	induced := direct
	induced.table, induced.before, induced.after = step.Child, step.Before, step.After
	child, err := induced.build(ctx, build, !step.childChanged())
	if err != nil || parent == nil {
		return nil, err
	}
	output, err := w.files(ctx, w.plan.writer, [2]*tableio.FlatImageArgs{parent, child})
	if err != nil {
		return nil, err
	}
	o := &cascadeOutputs{writer: *w, pairedDeclarations: output, edges: edges}
	return &CascadeImages{parent, child, o}, nil
}

// PlanCascadePair requires two distinct unindexed tables with only ON UPDATE CASCADE edges from the selected
// parent to the expected child. It discovers all participants independently of row matches and assignments.
// The child name is a profile check, not a way to narrow the discovered writes.
func PlanCascadePair(ctx context.Context, args UpdatePlanArgs, child model.TableName) (*CascadePlan, error) {
	a := SchemaPlanArgs(args)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := a.validate(ctx); err != nil {
		return nil, err
	}
	name, ok := a.Request.SingleUpdateTarget()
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
	parent, foundParent := base.Snapshot.GetTables().Get(name)
	peer, foundChild := base.Snapshot.GetTables().Get(child)
	if !foundParent || !foundChild {
		return nil, errors.ErrUnauthorized(ctx, errors.New("no access to UPDATE dependency"))
	}
	graph, err := a.Limits.graph(ctx, base.Snapshot, parent.GetID())
	if err != nil {
		return nil, err
	}
	if _, err := graph.cascadePair(ctx, parent.GetID(), peer.GetID()); err != nil {
		return nil, err
	}
	if parent.GetIndexes().Len() != 0 || peer.GetIndexes().Len() != 0 {
		return nil, errors.E(ctx, errors.CatRequest, errors.TypeUnsupportedOperation,
			errors.Join(errors.New("cascade pair cannot maintain indexes"), errors.ErrPermanent))
	}
	ids, err := graph.participants(ctx, parent.GetID(), 2, 1)
	if err != nil {
		return nil, err
	}
	plan, err := bindMutationPlan(ctx, a.Store, base, planParticipants{reads: ids.Reads, writes: ids.Writes})
	if err != nil {
		return nil, err
	}
	return &CascadePlan{plannedWriter{a.Store, a.Request, base, plan}, child, a.Limits}, nil
}

// CascadeWriter holds the two-table registration and its original replay plan, not a row verdict or write permit.
type CascadeWriter struct {
	plan CascadePlan
	pairHold
}

// AdmitWriter registers both potential writers against the original base and checks current execute grants.
// The caller owns registration and reservation maintenance and release. A pin permits no publication.
func (p *CascadePlan) AdmitWriter(ctx context.Context, a WriterPinArgs) (*CascadeWriter, error) {
	if p == nil {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("missing cascade plan"))
	}
	pin, err := p.writer.pin(ctx, a)
	if err != nil {
		return nil, err
	}
	return &CascadeWriter{*p, pairHold{pin, new(atomic.Bool), a.Identity, a.Reservation}}, nil
}

// Pinned returns the original handle for maintenance or release, not evidence that the registration remains live.
func (w CascadeWriter) Pinned() catalog.Pinned { return w.pin }

// Preview replays the registered command against its exact record under fresh READ on both tables, with a bound of
// one to 4096 original matches across all incident FKs. It checks immediate and deferred obligations and returns
// neither image on failure. The caller maintains both holds; this method prepares no output or receipt.
func (w *CascadeWriter) Preview(ctx context.Context, a RewriteRead, edges int) (*CascadeStep, error) {
	if err := a.MaintenanceRead.validate(ctx); err != nil {
		return nil, err
	}
	if w == nil || w.plan.writer.store == nil || a.Deadline.After(w.pin.Registration.Deadline) {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("cascade replay requires the admitted writer and its deadline"))
	}
	return PreviewCheckedCascadeStep(ctx, CascadeStepArgs{Source: w.plan.writer.source(a), Child: w.plan.child,
		Inventory: w.plan.limits, Edges: edges})
}
