package integrity

import (
	"time"

	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/tableio"
)

// MaintenanceRead supplies fresh read authority and bounded cursor lifetimes for registered maintenance.
type MaintenanceRead struct {
	// Tables reads the exact registered table; the caller owns its configuration.
	Tables *tableio.Manager
	// Credential must independently prove the command principal and current READ.
	Credential auth.Credential
	// Deadline bounds the cursor and cannot exceed the registered writer deadline.
	Deadline time.Time
	// CloseTimeout bounds the independent cursor release.
	CloseTimeout time.Duration
}

// validate refuses incomplete read resources before authentication or I/O.
func (a MaintenanceRead) validate(ctx context.Context) error {
	if a.Tables == nil || a.Deadline.IsZero() || a.CloseTimeout <= 0 {
		return errors.ErrInvalidArgument(ctx, errors.New("maintenance replay requires a reader and positive lifetime bounds"))
	}
	return ctx.Err()
}

// read selects only the writer's bound command, principal and table on the registered base.
func (w *MaintenanceWriter) read(ctx context.Context, a MaintenanceRead, kind string) (tableio.MetadataRead, error) {
	if err := a.validate(ctx); err != nil {
		return tableio.MetadataRead{}, err
	}
	if w == nil || w.plan.store == nil || w.plan.cmd.Kind() != kind || a.Deadline.After(w.pin.Registration.Deadline) {
		return tableio.MetadataRead{}, errors.ErrInvalidArgument(ctx, errors.New("maintenance replay differs from admitted operation or deadline"))
	}
	p := w.plan
	if err := proveCaller(ctx, p.store, p.cmd.Principal(), a.Credential); err != nil {
		return tableio.MetadataRead{}, err
	}
	ref := p.base.Pointer.Snapshot
	return tableio.MetadataRead{Table: p.target, Snapshot: p.base.Pointer.SnapshotID, Record: model.NewObjectKey(ref.Location, ref.Digest),
		Credential: a.Credential, Deadline: a.Deadline, CloseTimeout: a.CloseTimeout}, nil
}

// RecheckCompaction requires every proposed object to belong to the registered compaction's target and
// attempt, then calls [tableio.Manager.RecheckCompaction] for its exact base. The caller must not modify the
// image during replay and must maintain both holds. Success checks the native graph, not other supplied
// catalog fields, blob existence, continuing ownership, write authorization or publication.
func (w *MaintenanceWriter) RecheckCompaction(ctx context.Context, a MaintenanceRead, limit int64, child tableio.FlatImageArgs) error {
	r, err := w.read(ctx, a, model.KindCompact)
	if err != nil {
		return err
	}
	reg := w.pin.Registration
	names, err := w.plan.store.IcebergAttempt(ctx, model.NewAttemptKey(reg.Transaction, reg.Attempt))
	if err != nil {
		return err
	}
	if len(child.Objects) == 0 || len(child.Objects) > 64 {
		return errors.ErrInvalidArgument(ctx, errors.New("invalid compaction object count"))
	}
	for _, file := range child.Objects {
		if !names.Matches(file.Object.Ref.Location, r.Table.GetName(), file.Object.Role) {
			return errors.ErrInvalidArgument(ctx, errors.New("compaction output is not in the registered target and attempt"))
		}
	}
	return a.Tables.RecheckCompaction(ctx, w.plan.store, r, limit, child)
}
