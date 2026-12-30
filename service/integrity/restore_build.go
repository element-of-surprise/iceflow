package integrity

import (
	"slices"
	"strings"

	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/staging"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/tableio"
	"github.com/gostdlib/base/values/sizes"
)

// RestoreBuildArgs supplies local staging and limits, not table versions, rows, scope or an attempt namespace.
type RestoreBuildArgs struct {
	// Snapshots supplies one proposed native snapshot ID per explicit target; no entry for an unchanged peer.
	Snapshots map[model.TableID]int64
	// TimestampMS is the proposed child metadata time in Unix milliseconds.
	TimestampMS int64
	// Staging remains caller-owned, including pending cleanup.
	Staging staging.Scope
	// FileBytes is the per-file logical byte ceiling, at most 4 MiB.
	FileBytes int64
	// InputBytes bounds aggregate captured target source and parent file bytes, not peer rows or peak memory.
	InputBytes int64
	// OutputBytes bounds aggregate retained child file bytes.
	OutputBytes int64
	// Objects bounds the total number of retained child files.
	Objects int
}

// validate requires exact explicit target coverage and positive budgets before any catalog I/O.
func (a RestoreBuildArgs) validate(ctx context.Context, p RestorePlan) error {
	writes := p.execution.Sets.Writes
	if writes.Len() == 0 || len(a.Snapshots) != writes.Len() || a.TimestampMS <= 0 || a.Staging == (staging.Scope{}) || a.FileBytes <= 0 ||
		a.FileBytes > 4*sizes.MiB || a.InputBytes <= 0 || a.OutputBytes <= 0 || a.Objects <= 0 {
		return errors.ErrInvalidArgument(ctx, errors.New("invalid restore build inputs or limits"))
	}
	for _, id := range writes.All() {
		if a.Snapshots[id] <= 0 {
			return errors.ErrInvalidArgument(ctx, errors.New("missing restore target snapshot ID"))
		}
	}
	return nil
}

// restoreInputs holds two protected captures for one explicit target. Only their decoded schemas select the builder.
type restoreInputs struct {
	current, source tableio.FlatImageArgs
	evolved         bool
}

// restoreCaptures accounts for native target images retained for one local build.
type restoreCaptures struct {
	store  *catalog.Store
	tables *tableio.Manager
	room   int64
	pairs  map[model.TableID]restoreInputs
}

// capture charges each exact file once per capture, before passing the capture to the caller.
func (c *restoreCaptures) capture(ctx context.Context, r tableio.MetadataRead) (tableio.FlatCapture, error) {
	got, err := c.tables.CaptureFlat(ctx, c.store, r)
	if err != nil {
		return tableio.FlatCapture{}, err
	}
	for _, o := range got.Image.Objects {
		n := int64(len(o.Bytes))
		if n > c.room {
			return tableio.FlatCapture{}, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.Join(errors.New("restore inputs exceed byte bound"), errors.ErrPermanent))
		}
		c.room -= n
	}
	return got, nil
}

// RestoreBuild contains local images and the original files used for [RestoreBuild.Inventory].
type RestoreBuild struct {
	// Children contains one caller-owned local image per explicit target. Replacing entries cannot change the
	// inventory selection. The original payload bytes are shared with the inventory and must not be modified
	// while Inventory is running; changing their contents otherwise can invalidate a subsequent Inventory.
	Children   map[model.TableID]tableio.FlatImageArgs
	writer     RestoreWriter
	attempt    catalog.IcebergAttempt
	files      []catalog.IcebergOutputFile
	inputBytes int64
}

// Inventory returns fresh objects.pb bytes and their reference for the original build. It checks each original
// file's attempt, table, role, size and digest, not what the caller may later put in Children. The positive
// byte limit applies to the inventory encoding, not the payloads. An error returns neither bytes nor reference.
// This local check does not declare or upload files, check Blob presence or establish that a writer is live.
func (b *RestoreBuild) Inventory(ctx context.Context, limit int) (model.ObjectRef, []byte, error) {
	if err := ctx.Err(); err != nil {
		return model.ObjectRef{}, nil, err
	}
	if b == nil || len(b.files) == 0 {
		return model.ObjectRef{}, nil, errors.ErrInvalidArgument(ctx, errors.New("missing restore build files"))
	}
	return checkedInventory(ctx, b.attempt, b.files, limit)
}

// checkedInventory binds the ordered descriptors and checks the corresponding local bytes and attempt names.
func checkedInventory(ctx context.Context, a catalog.IcebergAttempt, files []catalog.IcebergOutputFile, limit int) (model.ObjectRef, []byte, error) {
	objects := make([]catalog.ClosureObject, len(files))
	for i, file := range files {
		objects[i] = file.Object
	}
	ref, raw, err := a.Inventory(ctx, objects, limit)
	if err != nil {
		return model.ObjectRef{}, nil, err
	}
	for _, file := range files {
		if err := a.CheckFile(ctx, file); err != nil {
			return model.ObjectRef{}, nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return model.ObjectRef{}, nil, err
	}
	return ref, raw, nil
}

// CheckDeclarations reauthenticates the original request principal, verifies the local files, and observes
// whether every file in the build has its matching upload intent for the original registration. It never writes
// an intent or reads a payload. A missing intent is not permission to resend. Success does not establish that no
// other intent exists, that files were uploaded, that the writer remains live or that publication is authorized.
func (b *RestoreBuild) CheckDeclarations(ctx context.Context, cred auth.Credential, limit int) error {
	ref, raw, err := b.declarationInputs(ctx, cred, limit)
	if err != nil {
		return err
	}
	return matchUploadIntents(ctx, b.writer.plan.store, b.writer.pin.Registration, ref, raw)
}

// declarationInputs reauthenticates before verifying the build's privately retained files and byte ceiling.
func (b *RestoreBuild) declarationInputs(ctx context.Context, cred auth.Credential, limit int) (model.ObjectRef, []byte, error) {
	if err := b.proveCaller(ctx, cred); err != nil {
		return model.ObjectRef{}, nil, err
	}
	return b.Inventory(ctx, limit)
}

// proveCaller requires a real restore build and freshly authenticates the principal of its frozen request.
func (b *RestoreBuild) proveCaller(ctx context.Context, cred auth.Credential) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if b == nil || b.writer.plan.store == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("missing admitted restore build"))
	}
	w := b.writer
	return proveRequestCaller(ctx, w.plan.store, w.plan.request, cred)
}

// ConfirmInventory authenticates the original request principal and asks the admitting store to check the original
// local files, recorded execution and upload intents before reading each exact native payload. Success returns fresh
// objects.pb bytes and their reference, not a stored inventory or proof of simultaneous presence. The caller must
// keep the objects protected and local bytes unchanged throughout. A failure returns neither bytes nor reference;
// an absent payload does not authorize another send. This does not recheck current grants or authorize publication.
func (b *RestoreBuild) ConfirmInventory(ctx context.Context, cred auth.Credential, limit int) (model.ObjectRef, []byte, error) {
	if err := b.proveCaller(ctx, cred); err != nil {
		return model.ObjectRef{}, nil, err
	}
	return b.confirm(ctx, limit)
}

// confirm observes this build's exact original inventory after its caller authenticated the request principal.
func (b *RestoreBuild) confirm(ctx context.Context, limit int) (model.ObjectRef, []byte, error) {
	w := b.writer
	return w.plan.store.ConfirmIcebergInventory(ctx, catalog.IcebergConfirmArgs{Registration: w.pin.Registration, Files: b.files, Limit: limit})
}

// DeclareOutputs checks the credential and original inventory before spending the admitted writer's single local
// declaration pass, shared by copies of the writer and builds made from it. It records upload intents in location
// order, stops on the first failure and checks all expected declarations on success. A lost reply can leave an
// intent able to arrive later. Observe with [RestoreBuild.CheckDeclarations]; never reconstruct or replay the
// operation. The caller must keep the writer live and the payloads unchanged during the call. This local guard
// is not distributed dispatch exclusion. No payload or inventory is uploaded, prepared or published.
func (b *RestoreBuild) DeclareOutputs(ctx context.Context, cred auth.Credential, limit int) error {
	ref, raw, err := b.declarationInputs(ctx, cred, limit)
	if err != nil {
		return err
	}
	w := b.writer
	if !w.declarations.CompareAndSwap(false, true) {
		return errors.E(ctx, errors.CatConflict, errors.TypePreconditionFailed, errors.Join(errors.New("restore writer already started output declarations"), errors.ErrPermanent))
	}
	return (declarationPass{w.plan.store, w.pin.Registration, b.files}).record(ctx, ref, raw)
}

// Build captures its registered targets and checks their final rows against the current constraints and unchanged
// peers before staging. It builds each child only from those captures, on its exact current parent,
// in this registration's attempt namespace. A schema change requires the entire request to have only
// unconstrained, unindexed targets without incident FKs, and [tableio.BuildEvolvedRestore]'s format profile.
// Budgets are checked after each individually bounded capture or build;
// they are not peak memory or physical disk limits. The caller must keep the original writer live and not mutate
// arguments during the call. Success returns caller-owned local images, not a validation receipt, uploaded
// inventory or permission to publish. Failure returns no partial image set and determines no transaction outcome.
func (w *RestoreWriter) Build(ctx context.Context, read RestoreCheckArgs, a RestoreBuildArgs) (*RestoreBuild, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if w == nil || w.plan.store == nil {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("missing admitted restore writer"))
	}
	if err := a.validate(ctx, w.plan); err != nil {
		return nil, err
	}
	c := restoreCaptures{store: w.plan.store, tables: read.Tables, room: a.InputBytes, pairs: make(map[model.TableID]restoreInputs, len(a.Snapshots))}
	if err := w.check(ctx, read, &c); err != nil {
		return nil, err
	}
	reg := w.pin.Registration
	key := model.NewAttemptKey(reg.Transaction, reg.Attempt)
	result := &RestoreBuild{writer: *w, inputBytes: a.InputBytes, Children: make(map[model.TableID]tableio.FlatImageArgs, len(c.pairs))}
	room := outputRoom{a.Objects, a.OutputBytes}
	for _, id := range w.plan.execution.Sets.Writes.All() {
		pair, ok := c.pairs[id]
		if !ok {
			return nil, errors.ErrInvalidArgument(ctx, errors.New("missing checked restore target"))
		}
		build := tableio.BuildFlatRestore
		if pair.evolved {
			build = tableio.BuildEvolvedRestore
		}
		child, err := build(ctx, tableio.FlatRestoreArgs{Current: pair.current, Source: pair.source, Attempt: key,
			SnapshotID: a.Snapshots[id], TimestampMS: a.TimestampMS, Staging: a.Staging, FileBytes: a.FileBytes})
		if err != nil {
			return nil, err
		}
		if err := room.take(ctx, child); err != nil {
			return nil, err
		}
		attempt, err := child.Scope.IcebergAttempt(ctx, key)
		if err != nil {
			return nil, err
		}
		if len(result.files) > 0 && result.attempt != attempt {
			return nil, errors.ErrInvalidArgument(ctx, errors.New("restore child scope differs from other targets"))
		}
		result.attempt = attempt
		for _, o := range child.Objects {
			result.files = append(result.files, catalog.IcebergOutputFile{Object: o.Object, Table: pair.current.Table.GetName(), Bytes: o.Bytes})
		}
		result.Children[id] = child
	}
	slices.SortFunc(result.files, func(x, y catalog.IcebergOutputFile) int {
		return strings.Compare(x.Object.Ref.Location, y.Object.Ref.Location)
	})
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return result, nil
}
