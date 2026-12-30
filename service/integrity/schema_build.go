package integrity

import (
	"crypto/sha256"
	"slices"
	"uuid"

	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// SchemaBuild privately owns one locally generated metadata file. It contains no copy of retained data
// or manifests, and its existence says nothing about upload, registration lifetime or DDL validity.
type SchemaBuild struct {
	file    catalog.IcebergOutputFile
	attempt catalog.IcebergAttempt
	writer  SchemaWriter
	at      int64
}

// Build previews the admitted edit under fresh READ, then names the child in its original writer attempt
// under the admitting catalog's scope. Each call chooses a new file ID; it is not a retry of an upload.
// The preview's size and lifetime bounds apply. No file is declared or written.
func (w *SchemaWriter) Build(ctx context.Context, a SchemaPreviewArgs) (*SchemaBuild, error) {
	raw, err := w.Preview(ctx, a)
	if err != nil {
		return nil, err
	}
	reg := w.pin.Registration
	attempt, err := w.plan.writer.store.IcebergAttempt(ctx, model.NewAttemptKey(reg.Transaction, reg.Attempt))
	if err != nil {
		return nil, err
	}
	name := w.plan.target.GetName()
	loc, err := attempt.Output(ctx, name, uuid.New(), catalog.RoleIcebergMetadata)
	if err != nil {
		return nil, err
	}
	ref := model.ObjectRef{Location: loc, Size: int64(len(raw)), Digest: sha256.Sum256(raw)}
	file := catalog.IcebergOutputFile{Table: name, Object: catalog.ClosureObject{Ref: ref, Role: catalog.RoleIcebergMetadata}, Bytes: raw}
	return &SchemaBuild{file: file, attempt: attempt, writer: *w, at: a.TimestampMS}, nil
}

// File returns an independent copy of the metadata bytes and descriptor, not a confirmed Blob reference.
func (b SchemaBuild) File() catalog.IcebergOutputFile {
	f := b.file
	f.Bytes = slices.Clone(f.Bytes)
	return f
}

// Inventory encodes only the one new metadata descriptor, never unchanged historical files. The positive
// limit bounds encoded inventory bytes. Failure yields no bytes or reference. No storage is consulted.
func (b *SchemaBuild) Inventory(ctx context.Context, limit int) (model.ObjectRef, []byte, error) {
	if err := ctx.Err(); err != nil {
		return model.ObjectRef{}, nil, err
	}
	if b == nil {
		return model.ObjectRef{}, nil, errors.ErrInvalidArgument(ctx, errors.New("missing local schema build"))
	}
	if err := b.attempt.CheckFile(ctx, b.file); err != nil {
		return model.ObjectRef{}, nil, err
	}
	return b.attempt.Inventory(ctx, []catalog.ClosureObject{b.file.Object}, limit)
}

// proveCaller requires this build's admitted writer and fresh proof of its frozen request principal.
func (b *SchemaBuild) proveCaller(ctx context.Context, cred auth.Credential) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if b == nil || b.writer.declarations == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("missing admitted schema build"))
	}
	p := b.writer.plan.writer
	return proveRequestCaller(ctx, p.store, p.request, cred)
}

// DeclareOutput reauthenticates, checks the bounded local inventory and makes one attempt to record the
// metadata upload intent. It then observes that intent. Once preflight passes, the declaration is spent
// across copies of this writer and all its builds, even if the outcome is uncertain. This is local exclusion,
// not dispatch settlement. The caller must maintain both holds. No payload or inventory is uploaded.
func (b *SchemaBuild) DeclareOutput(ctx context.Context, cred auth.Credential, limit int) error {
	if err := b.proveCaller(ctx, cred); err != nil {
		return err
	}
	ref, raw, err := b.Inventory(ctx, limit)
	if err != nil {
		return err
	}
	w := b.writer
	if !w.declarations.CompareAndSwap(false, true) {
		return errors.E(ctx, errors.CatConflict, errors.TypePreconditionFailed,
			errors.Join(errors.New("schema writer already started its output declaration"), errors.ErrPermanent))
	}
	return (declarationPass{w.plan.writer.store, w.pin.Registration, []catalog.IcebergOutputFile{b.file}}).record(ctx, ref, raw)
}

// ConfirmInventory reauthenticates and reads the recorded execution, matching intent and exact metadata bytes
// through the admitting store. Success returns a fresh local inventory, not a stored control or a validated
// DDL candidate. This never retries an upload, rechecks READ or proves continued registration or ownership.
func (b *SchemaBuild) ConfirmInventory(ctx context.Context, cred auth.Credential, limit int) (model.ObjectRef, []byte, error) {
	if err := b.proveCaller(ctx, cred); err != nil {
		return model.ObjectRef{}, nil, err
	}
	w := b.writer
	return w.plan.writer.store.ConfirmIcebergInventory(ctx, catalog.IcebergConfirmArgs{
		Registration: w.pin.Registration, Files: []catalog.IcebergOutputFile{b.file}, Limit: limit,
	})
}
