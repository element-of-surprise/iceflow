package integrity

import (
	"slices"
	"sync/atomic"

	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// buildReadback keeps the original build's verified descriptors and references to its child bytes, not its parents
// or row analysis. Only DeleteWriter.Build constructs it, before exposing the local images to the caller.
type buildReadback struct {
	DeleteWriter
	scope   catalog.Scope
	attempt catalog.IcebergAttempt
	objects []catalog.ClosureObject
	files   []catalog.IcebergOutputFile
	// declaring is spent once, before consulting the registry, across copies of this build.
	declaring atomic.Bool
}

// DeclareOutputs reauthenticates the build's request principal and preflights its privately bound file set
// and inventory byte limit. For nonempty output it calls [catalog.Store.RecordUploadOnce] per descriptor in
// location order, stopping at the first failure. Finally it checks all durable intents
// against the expected inventory. An empty set only checks the recorded writer. This never uploads a payload,
// saves objects.pb, or prepares a transaction. The caller must keep the bytes unchanged, independently maintain
// the reservation and registration, and stop on loss. Once preflight succeeds the call is single-use across
// copies of this build, even on failure. Earlier declarations or an unanswered create may persist; do not
// reconstruct a build to retry. Local single use is neither process-wide dispatch exclusion nor settlement.
func (b *DeleteBuild) DeclareOutputs(ctx context.Context, cred auth.Credential, limit int) error {
	want, raw, err := b.declarationInputs(ctx, cred, limit)
	if err != nil {
		return err
	}
	r := b.readback
	if !r.declaring.CompareAndSwap(false, true) {
		return errors.E(ctx, errors.CatConflict, errors.TypePreconditionFailed,
			errors.Join(errors.New("this DELETE build already started its output declarations"), errors.ErrPermanent))
	}
	return (declarationPass{r.plan.store, r.pin.Registration, r.files}).record(ctx, want, raw)
}

// declarationPass carries one preflighted file sequence after the caller has spent its single local send right.
type declarationPass struct {
	store *catalog.Store
	reg   model.Registration
	files []catalog.IcebergOutputFile
}

// record declares one file at a time without retry and observes the expected inventory only after the last.
func (p declarationPass) record(ctx context.Context, want model.ObjectRef, raw []byte) error {
	for _, file := range p.files {
		if err := p.store.RecordUploadOnce(ctx, catalog.UploadArgs{Registration: p.reg, Object: file.Object}); err != nil {
			return err
		}
	}
	return matchUploadIntents(ctx, p.store, p.reg, want, raw)
}

// CheckDeclarations reauthenticates and compares the build's entire original descriptor set with the recorded
// writer and durable upload intents, checking the same local bytes and limit as [DeleteBuild.DeclareOutputs].
// It makes no writes and neither consumes nor resets the build's single declaration call. It may be used
// after an uncertain create. A missing declaration is a failed observation, never permission to resend.
// Success is not proof of settlement, current writer liveness, payload presence or permission to upload.
func (b *DeleteBuild) CheckDeclarations(ctx context.Context, cred auth.Credential, limit int) error {
	want, raw, err := b.declarationInputs(ctx, cred, limit)
	if err != nil {
		return err
	}
	return b.readback.matchDeclarations(ctx, want, raw)
}

// declarationInputs authenticates the original caller and checks the privately bound file set before catalog I/O.
func (b *DeleteBuild) declarationInputs(ctx context.Context, cred auth.Credential, limit int) (model.ObjectRef, []byte, error) {
	var zero model.ObjectRef
	if err := ctx.Err(); err != nil {
		return zero, nil, err
	}
	if b == nil || b.readback == nil {
		return zero, nil, errors.ErrInvalidArgument(ctx, errors.New("native output declarations require an admitted DELETE build"))
	}
	r := b.readback
	if err := proveRequestCaller(ctx, r.plan.store, r.plan.request, cred); err != nil {
		return zero, nil, err
	}
	want, raw, err := r.attempt.Inventory(ctx, r.objects, limit)
	if err != nil {
		return zero, nil, err
	}
	for _, file := range r.files {
		if err := r.attempt.CheckFile(ctx, file); err != nil {
			return zero, nil, err
		}
	}
	return want, raw, nil
}

// matchDeclarations checks the independently derived reference as well as each recorded upload descriptor.
func (r *buildReadback) matchDeclarations(ctx context.Context, want model.ObjectRef, raw []byte) error {
	return matchUploadIntents(ctx, r.plan.store, r.pin.Registration, want, raw)
}

// matchUploadIntents observes the recorded writer and upload intents and requires the expected control reference.
func matchUploadIntents(ctx context.Context, s *catalog.Store, reg model.Registration, want model.ObjectRef, raw []byte) error {
	got, err := s.CheckUploadInventory(ctx, reg, raw)
	if err != nil {
		return err
	}
	if got != want {
		return errors.E(ctx, errors.CatInternal, errors.TypeInternal, errors.New("recorded native declarations differ from the bound inventory"))
	}
	return nil
}

// bindReadback binds a still-private, verified local build to its registered namespace without copying payload bytes.
func (b *DeleteBuild) bindReadback(ctx context.Context, scope catalog.Scope, w *DeleteWriter) error {
	reg := w.pin.Registration
	attempt, err := scope.IcebergAttempt(ctx, model.NewAttemptKey(reg.Transaction, reg.Attempt))
	if err != nil {
		return err
	}
	positions := make(map[catalog.ClosureObject]int, len(b.Outputs))
	for i, o := range b.Outputs {
		if err := ctx.Err(); err != nil {
			return err
		}
		positions[o] = i
	}
	r := &buildReadback{DeleteWriter: *w, scope: scope, attempt: attempt,
		objects: slices.Clone(b.Outputs), files: make([]catalog.IcebergOutputFile, len(b.Outputs))}
	for _, pair := range b.Pairs {
		for _, file := range pair.Child.Objects {
			if err := ctx.Err(); err != nil {
				return err
			}
			i, ok := positions[file.Object]
			if !ok {
				return errors.E(ctx, errors.CatInternal, errors.TypeInternal, errors.New("unmatched verified DELETE output"))
			}
			delete(positions, file.Object)
			r.files[i] = catalog.IcebergOutputFile{Object: file.Object, Table: pair.Child.Table.GetName(), Bytes: file.Bytes}
		}
	}
	if len(positions) != 0 {
		return errors.E(ctx, errors.CatInternal, errors.TypeInternal, errors.New("missing verified DELETE output"))
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	b.readback = r
	return nil
}

// DeleteObjectGet reads one output from the protected storage account. It must not substitute a cached object.
type DeleteObjectGet = func(context.Context, string) (blob.Object, error)

// ReadbackInventory returns objects.pb bytes and their reference only for a [DeleteWriter.Build] result. It
// encodes the original descriptor set within limit before any GET, then reads each file exactly once in order
// until failure. A no-match makes no GET. Replacing exported pairs or descriptors cannot select another object;
// this build retains the original child byte slices, whose contents must not change during the call and whose
// size and digest are checked before each GET. The caller supplies fresh authorized reads in the correct account
// and protects all objects throughout. Failure returns neither bytes nor reference. This neither writes the
// inventory nor checks continued registration, current dependencies, simultaneous presence or publication authority.
func (b *DeleteBuild) ReadbackInventory(ctx context.Context, get DeleteObjectGet, limit int) (model.ObjectRef, []byte, error) {
	var zero model.ObjectRef
	if err := ctx.Err(); err != nil {
		return zero, nil, err
	}
	if b == nil || b.readback == nil || get == nil {
		return zero, nil, errors.ErrInvalidArgument(ctx, errors.New("DELETE inventory requires a writer-bound build and reader"))
	}
	r := b.readback
	ref, raw, err := r.attempt.Inventory(ctx, r.objects, limit)
	if err != nil {
		return zero, nil, err
	}
	for _, file := range r.files {
		if err := r.attempt.CheckOutput(ctx, catalog.IcebergReadbackArgs{Get: get, Table: file.Table, Object: file.Object, Bytes: file.Bytes}); err != nil {
			return zero, nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return zero, nil, err
	}
	return ref, raw, nil
}
