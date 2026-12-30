package integrity

import (
	"time"

	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/staging"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/tableio"
	"github.com/gostdlib/base/values/sizes"
)

// UpdateBuildArgs supplies protected re-read and disposable resources for one prospective local overwrite.
type UpdateBuildArgs struct {
	// Tables must address the same scope as the original Store and use a verified cache.
	Tables *tableio.Manager
	// Credential must freshly authenticate the original request principal.
	Credential auth.Credential
	// Deadline bounds capture, build and readback; CloseTimeout bounds the independent cursor release.
	Deadline time.Time
	// CloseTimeout is the positive budget for independent cursor cleanup.
	CloseTimeout time.Duration
	// Attempt selects a prospective object namespace, not a held writer registration.
	Attempt model.AttemptKey
	// SnapshotID is the proposed positive Iceberg snapshot ID.
	SnapshotID int64
	// TimestampMS is the proposed native metadata update time in Unix milliseconds.
	TimestampMS int64
	// Staging is a caller-owned disposable scope; any failed cleanup stays with it.
	Staging staging.Scope
	// FileBytes is the per-file logical ceiling, at most 4 MiB.
	FileBytes int64
}

// BuildReplacement recaptures the exact original table with current READ permission and builds only from a
// successful [PreviewIsolatedUpdate]. It verifies the complete parent and child row bags and the direct Iceberg
// overwrite. The positional UPDATE was determined before repartitioning; bag equality alone cannot establish
// its selection or row correspondence. A no-match returns a nil image without error after rechecking the parent.
// A matched assignment may produce a replacement even if it preserves values. The caller owns all returned bytes.
// This reserves no names, uploads nothing and establishes no write, publication or result-delivery authority.
func (p *UpdatePreview) BuildReplacement(ctx context.Context, a UpdateBuildArgs) (*tableio.FlatImageArgs, error) {
	if p == nil {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("missing isolated UPDATE preview"))
	}
	img := p.replacement()
	return img.build(ctx, a, !p.anyMatch())
}

// anyMatch checks positions rather than bag equality: a matched UPDATE can leave the values unchanged.
func (p UpdatePreview) anyMatch() bool {
	for _, yes := range p.matched.All() {
		if yes {
			return true
		}
	}
	return false
}

// replacement binds the paired images to the original selection. Only an isolated preview has a checked Store.
func (p UpdatePreview) replacement() localReplacement {
	return localReplacement{p.checkedStore, p.request, p.snapshot, p.record, p.table, p.before, p.after}
}

// localReplacement binds complete pre- and post-images to one observed request and exact catalog selection.
type localReplacement struct {
	checkedStore  *catalog.Store
	request       model.Request
	snapshot      model.SnapshotID
	record        model.ObjectKey
	table         model.ImTable
	before, after model.Batch
}

// build recaptures and rechecks the selected parent before returning either a verified local child or no image.
func (p localReplacement) build(ctx context.Context, a UpdateBuildArgs, unchanged bool) (*tableio.FlatImageArgs, error) {
	if p.checkedStore == nil || a.Tables == nil || a.Deadline.IsZero() || a.CloseTimeout <= 0 ||
		a.SnapshotID <= 0 || a.TimestampMS <= 0 || a.Staging == (staging.Scope{}) || a.FileBytes <= 0 || a.FileBytes > 4*sizes.MiB {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("local replacement requires an isolated preview and bounded resources"))
	}
	run, cancel := context.WithDeadline(ctx, a.Deadline)
	defer cancel()
	if err := proveRequestCaller(run, p.checkedStore, p.request, a.Credential); err != nil {
		return nil, err
	}
	parent, err := a.Tables.CaptureFlat(run, p.checkedStore, tableio.MetadataRead{Table: p.table, Snapshot: p.snapshot,
		Record: p.record, Credential: a.Credential, Deadline: a.Deadline, CloseTimeout: a.CloseTimeout})
	if err != nil {
		return nil, err
	}
	if _, err := parent.Image.Scope.IcebergAttempt(run, a.Attempt); err != nil {
		return nil, err
	}
	if unchanged {
		return nil, sameUpdateRows(run, parent.Rows.Batch, p.before)
	}
	child, err := tableio.BuildFlatReplacement(run, tableio.FlatReplacementArgs{Parent: parent.Image,
		Schema: p.table.GetSchema(), Rows: p.after, Attempt: a.Attempt, SnapshotID: a.SnapshotID,
		TimestampMS: a.TimestampMS, Staging: a.Staging, FileBytes: a.FileBytes})
	if err != nil {
		return nil, err
	}
	rows, err := tableio.ReadFlatOverwriteFrom(run, parent.Image, child, p.before)
	if err != nil {
		return nil, err
	}
	if err := sameUpdateRows(run, rows.Batch, p.after); err != nil {
		return nil, err
	}
	return &child, nil
}

// sameUpdateRows requires equal typed schemas and complete row multiplicities without assuming partition order.
func sameUpdateRows(ctx context.Context, a, b model.Batch) error {
	match, err := a.SameRowBag(ctx, b)
	if err != nil {
		return err
	}
	if !match {
		return errors.E(ctx, errors.CatStorage, errors.TypeCorruptMetadata,
			errors.Join(errors.New("flat overwrite image differs from the original mutation observation"), errors.ErrPermanent))
	}
	return ctx.Err()
}
