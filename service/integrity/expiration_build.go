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
	"github.com/element-of-surprise/iceflow/service/tableio"
)

// ExpirationBuild retains one metadata-only child of an admitted Expire command and its original policy.
// Neither the child nor the build proves ongoing authority to publish or delete anything.
type ExpirationBuild struct {
	maintenanceFiles
	policy tableio.ExpirationPolicy
}

// BuildExpiration computes a child under fresh READ of the registered base. Policy supplies age, time,
// count and inventory bounds; its Retain must be empty because all explicit IDs come from the frozen
// command. No eligible snapshot returns nil without error. Otherwise the child gets a fresh name in this
// writer's attempt. This does not declare or upload metadata, remove files or extend either hold.
func (w *MaintenanceWriter) BuildExpiration(ctx context.Context, a MaintenanceRead, p tableio.ExpirationPolicy) (*ExpirationBuild, error) {
	if p.Retain.Len() != 0 {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("explicit retention comes from the registered expiration command"))
	}
	r, err := w.read(ctx, a, model.KindExpire)
	if err != nil {
		return nil, err
	}
	cmd := w.plan.cmd.Command()
	p.Retain = cmd.Expire().Retained()
	raw, err := a.Tables.PreviewExpiration(ctx, w.plan.store, r, p)
	if err != nil || raw == nil {
		return nil, err
	}
	reg := w.pin.Registration
	names, err := w.plan.store.IcebergAttempt(ctx, model.NewAttemptKey(reg.Transaction, reg.Attempt))
	if err != nil {
		return nil, err
	}
	name := w.plan.target.GetName()
	loc, err := names.Output(ctx, name, uuid.New(), catalog.RoleIcebergMetadata)
	if err != nil {
		return nil, err
	}
	ref := model.ObjectRef{Location: loc, Size: int64(len(raw)), Digest: sha256.Sum256(raw)}
	file := catalog.IcebergOutputFile{Table: name, Object: catalog.ClosureObject{Ref: ref, Role: catalog.RoleIcebergMetadata}, Bytes: raw}
	return &ExpirationBuild{maintenanceFiles: maintenanceFiles{writer: *w, attempt: names, files: []catalog.IcebergOutputFile{file}}, policy: p}, nil
}

// File returns an independent copy of the metadata and descriptor for the caller's upload. No data or
// manifest is part of this output; existing objects must remain protected.
func (b ExpirationBuild) File() catalog.IcebergOutputFile {
	if len(b.files) != 1 {
		return catalog.IcebergOutputFile{}
	}
	f := b.files[0]
	f.Bytes = slices.Clone(f.Bytes)
	return f
}

// Recheck recomputes the original metadata with its retained IDs, timestamp and policy and requires the
// registered catalog record and table head still be current. This reauthenticates and writes no payload.
func (b *ExpirationBuild) Recheck(ctx context.Context, a MaintenanceRead) error {
	if b == nil || len(b.files) != 1 {
		return errors.ErrInvalidArgument(ctx, errors.New("missing original expiration build"))
	}
	r, err := b.writer.read(ctx, a, model.KindExpire)
	if err != nil {
		return err
	}
	return a.Tables.RecheckExpiration(ctx, b.writer.plan.store, r, b.policy, b.files[0].Bytes)
}

// DeclareOutput reauthenticates and makes the admitted writer's single declaration pass for just the new
// metadata file. It declares no historical object, uploads nothing and grants no permission to delete.
func (b *ExpirationBuild) DeclareOutput(ctx context.Context, cred auth.Credential, limit int) error {
	if b == nil || b.writer.declarations == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("missing registered expiration build"))
	}
	return b.rewrite().declare(ctx, cred, limit)
}

// Validate replays the original expiration under fresh READ, confirms the metadata file and binds the
// metadata-only edit to its durable writer plan and a data-mode receipt. The positive limit applies to
// the inventory and receipt separately. Neither existing manifests nor data files are declared or removed.
func (b *ExpirationBuild) Validate(ctx context.Context, a MaintenanceRead, limit int) (*ValidatedMaintenance, error) {
	if limit <= 0 {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("expiration validation needs a positive control limit"))
	}
	if err := b.Recheck(ctx, a); err != nil {
		return nil, err
	}
	return b.rewrite().receipt(ctx, b.files[0].Object.Ref, limit)
}
