package integrity

import (
	"slices"
	"strings"
	"sync/atomic"

	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/staging"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/element-of-surprise/iceflow/service/tableio"
	"github.com/gostdlib/db/sqldb"
)

// RewriteRead supplies fresh protected-read and native compute resources, never a request, base or target.
type RewriteRead struct {
	// MaintenanceRead supplies the reader, fresh credential and bounded cursor lifetimes.
	MaintenanceRead
	// Database is caller-owned, isolated DuckDB with native limits and external access disabled.
	Database *sqldb.DB
	// Compiler bounds materialization, source projection and local constraint scans.
	Compiler *compile.Compiler
}

// MergeRead is the protected replay input to the registered MERGE writer.
type MergeRead = RewriteRead

// RewriteStaging selects prospective Iceberg metadata and caller-owned bounded disposable space.
type RewriteStaging struct {
	// SnapshotID is the proposed positive Iceberg snapshot ID.
	SnapshotID int64
	// TimestampMS is the proposed native update time in Unix milliseconds.
	TimestampMS int64
	// Scope owns the staging files, including any failed cleanup.
	Scope staging.Scope
	// FileBytes is the per-file logical ceiling in bytes.
	FileBytes int64
}

// MergeStaging is the local staging input to the registered MERGE writer.
type MergeStaging = RewriteStaging

// rowObservation binds the result of protected replay to its local constraint checks and any read-only peer.
type rowObservation struct {
	image       localReplacement
	peer        model.ImTable
	dropIndexes bool
}

// preview computes the complete registered operation against the original base and fresh READ grants.
// The boolean indicates no required overwrite; for UPDATE this means no matching position.
func (w rowRegistration) preview(ctx context.Context, a RewriteRead) (*rowObservation, bool, error) {
	if err := a.MaintenanceRead.validate(ctx); err != nil {
		return nil, false, err
	}
	if w.declarations == nil || a.Deadline.After(w.pin.Registration.Deadline) {
		return nil, false, errors.ErrInvalidArgument(ctx, errors.New("row replay requires the admitted writer and its deadline"))
	}
	p := w.writer
	args := p.source(a)
	if w.update.mode.ordered() {
		p, unchanged, err := args.sequence(ctx, w.limits, w.update.mode)
		if err != nil {
			return nil, false, err
		}
		p.dropIndexes = w.dropIndexes
		return p, unchanged, nil
	}
	if target, ok := p.request.SingleUpdateTarget(); ok {
		peer := w.update.peer
		var u *UpdatePreview
		var err error
		switch w.update.mode {
		case updateIsolated, updateSelf:
			u, err = args.preview(ctx, &w.limits, w.update.mode == updateSelf)
		case updateChild, updateParent:
			u, err = args.pairPreview(ctx, peer.GetName(), w.limits, w.update.mode == updateParent)
		case updateSelfCascade:
			a := CascadeStepArgs{Source: args, Child: target, Inventory: w.limits, Edges: w.update.edges}
			step, err := a.selfStep(ctx, true)
			if err != nil {
				return nil, false, err
			}
			image := step.Parent.replacement()
			image.checkedStore, image.after = p.store, step.After
			return &rowObservation{image: image, dropIndexes: w.dropIndexes}, !step.Parent.anyMatch(), nil
		default:
			return nil, false, errors.ErrInvalidArgument(ctx, errors.New("unknown registered UPDATE profile"))
		}
		if err != nil {
			return nil, false, err
		}
		image := u.replacement()
		image.checkedStore = p.store
		return &rowObservation{image: image, peer: peer, dropIndexes: w.dropIndexes}, !u.anyMatch(), nil
	}
	m, err := PreviewIsolatedMerge(ctx, MergePreviewArgs(args), w.limits)
	if err != nil {
		return nil, false, err
	}
	same, err := m.image.before.SameRowBag(ctx, m.image.after)
	if err != nil {
		return nil, false, err
	}
	return &rowObservation{image: m.image, peer: m.peer, dropIndexes: w.dropIndexes}, same, nil
}

// source selects only the writer's original request and record for replay with freshly supplied read resources.
func (p plannedWriter) source(a RewriteRead) UpdatePreviewArgs {
	b := p.base.Pointer
	return UpdatePreviewArgs{Request: p.request, Store: p.store, Tables: a.Tables,
		Snapshot: b.SnapshotID, Record: model.NewObjectKey(b.Snapshot.Location, b.Snapshot.Digest), Credential: a.Credential,
		Deadline: a.Deadline, CloseTimeout: a.CloseTimeout, Database: a.Database, Compiler: a.Compiler}
}

// MergeBuild privately owns one registered MERGE's native replacement and single-table output inventory.
type MergeBuild = RewriteBuild

// RewriteBuild owns the native replacement and single-table output inventory of one checked UPDATE or MERGE.
type RewriteBuild struct {
	writer   rowRegistration
	output   rewriteFiles
	child    tableio.FlatImageArgs
	declared *atomic.Pointer[declaredIndex]
}

// Build recomputes the protected MERGE and constructs a verified local Iceberg overwrite in the registered
// attempt only. An unchanged bag returns nil and no error; it never declares, uploads or commits anything.
func (w *MergeWriter) Build(ctx context.Context, a MergeRead, s MergeStaging) (*MergeBuild, error) {
	if w == nil {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("missing admitted MERGE writer"))
	}
	return w.build(ctx, a, s)
}

// build captures only registered output names and the new child after protected request replay and readback.
func (w rowRegistration) build(ctx context.Context, a RewriteRead, s RewriteStaging) (*RewriteBuild, error) {
	p, unchanged, err := w.preview(ctx, a)
	if err != nil {
		return nil, err
	}
	reg := w.pin.Registration
	key := model.NewAttemptKey(reg.Transaction, reg.Attempt)
	child, err := p.image.build(ctx, UpdateBuildArgs{Tables: a.Tables, Credential: a.Credential, Deadline: a.Deadline,
		CloseTimeout: a.CloseTimeout, Attempt: key, SnapshotID: s.SnapshotID, TimestampMS: s.TimestampMS, Staging: s.Scope, FileBytes: s.FileBytes}, unchanged)
	if err != nil || child == nil {
		return nil, err
	}
	plan := w.writer
	cmd, err := model.FreezeExecute(ctx, plan.request)
	if err != nil {
		return nil, err
	}
	names, err := plan.store.IcebergAttempt(ctx, key)
	if err != nil {
		return nil, err
	}
	t := p.image.table
	files := make([]catalog.IcebergOutputFile, len(child.Objects))
	for i, o := range child.Objects {
		if !names.Matches(o.Object.Ref.Location, t.GetName(), o.Object.Role) {
			return nil, errors.ErrInvalidArgument(ctx, errors.New("row overwrite outside the registered attempt"))
		}
		files[i] = catalog.IcebergOutputFile{Table: t.GetName(), Object: o.Object, Bytes: o.Bytes}
	}
	slices.SortFunc(files, func(a, b catalog.IcebergOutputFile) int {
		return strings.Compare(a.Object.Ref.Location, b.Object.Ref.Location)
	})
	output := rewriteFiles{plan.store, cmd, plan.base, t, plan.execution, w.pin, w.identity, w.ticket, w.declarations, files, names}
	return &RewriteBuild{writer: w, output: output, child: *child, declared: new(atomic.Pointer[declaredIndex])}, nil
}

// Files returns independent copies of the output payloads in inventory order for upload. It records no intent.
func (b RewriteBuild) Files() []catalog.IcebergOutputFile {
	files := slices.Clone(b.output.files)
	for i := range files {
		files[i].Bytes = slices.Clone(files[i].Bytes)
	}
	return files
}

// DeclareOutputs reauthenticates and spends the original writer's only declaration pass. An uncertain reply
// is not permission to replay any send. This does not store a file payload or either control object.
func (b *RewriteBuild) DeclareOutputs(ctx context.Context, cred auth.Credential, limit int) error {
	if b == nil || b.output.declarations == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("missing admitted overwrite output set"))
	}
	return b.output.declare(ctx, cred, limit)
}

// Validate recomputes the frozen source, target actions and all target-local constraints under fresh READ, recaptures
// the parent and compares the complete reopened child's row bag, then verifies the current catalog record,
// durable writer plan and stored payloads. This native-only path requires the writer's native declaration
// pass; it cannot issue a receipt omitting a declared index. A receipt does not establish a commit or live holds.
func (b *RewriteBuild) Validate(ctx context.Context, a RewriteRead, limit int) (*ValidatedRewrite, error) {
	if b == nil || b.output.store == nil || limit <= 0 {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("row validation needs its registered build and positive control limit"))
	}
	if b.output.declarations.Load() != declarationNative {
		return nil, errors.E(ctx, errors.CatConflict, errors.TypePreconditionFailed, errors.New("validation requires the native declaration pass"))
	}
	run, cancel := context.WithDeadline(ctx, a.Deadline)
	defer cancel()
	p, err := b.replayChild(run, a)
	if err != nil {
		return nil, err
	}
	return b.output.checkedReceipt(run, b.child.Table.GetMetadata(), limit, p)
}

// replayChild checks the private overwrite against a fresh protected execution of its request and original base.
// The caller bounds ctx by the supplied read deadline.
func (b *RewriteBuild) replayChild(run context.Context, a RewriteRead) (*rowObservation, error) {
	p, _, err := b.writer.preview(run, a)
	if err != nil {
		return nil, err
	}
	i := p.image
	parent, err := a.Tables.CaptureFlat(run, i.checkedStore, tableio.MetadataRead{Table: i.table, Snapshot: i.snapshot,
		Record: i.record, Credential: a.Credential, Deadline: a.Deadline, CloseTimeout: a.CloseTimeout})
	if err != nil {
		return nil, err
	}
	rows, err := tableio.ReadFlatOverwriteFrom(run, parent.Image, b.child, i.before)
	if err != nil {
		return nil, err
	}
	if err := sameUpdateRows(run, rows.Batch, i.after); err != nil {
		return nil, err
	}
	now, err := i.checkedStore.Current(run)
	if err != nil {
		return nil, err
	}
	if now.Pointer.SnapshotID != i.snapshot || model.NewObjectKey(now.Pointer.Snapshot.Location, now.Pointer.Snapshot.Digest) != i.record {
		return nil, errors.E(run, errors.CatConflict, errors.TypePreconditionFailed,
			errors.Join(errors.New("row overwrite base is no longer current"), errors.ErrPermanent))
	}
	return p, nil
}
