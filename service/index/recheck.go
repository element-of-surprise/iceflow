package index

import (
	"crypto/sha256"
	"time"

	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/tableio"
)

// BaselineRead selects one exact catalog record for independent, protected local baseline verification.
type BaselineRead struct {
	// Store resolves the catalog record and authenticates the credential.
	Store *catalog.Store
	// Tables scans live native rows under a fresh cursor with current READ permission.
	Tables *tableio.Manager
	// Snapshot and Record together select an exact catalog record, not necessarily today's current record.
	Snapshot model.SnapshotID
	Record   model.ObjectKey
	// Credential must prove the context principal; it is not retained.
	Credential auth.Credential
	// Deadline bounds selection, scanning and comparison; CloseTimeout bounds independent cursor cleanup.
	Deadline     time.Time
	CloseTimeout time.Duration
}

// validate rejects incomplete input before consulting storage.
func (r BaselineRead) validate(ctx context.Context) error {
	if r.Store == nil || r.Tables == nil || r.Snapshot.IsZero() || r.Record.Location() == "" || r.Deadline.IsZero() || r.CloseTimeout <= 0 {
		return errors.ErrInvalidArgument(ctx, errors.New("baseline replay needs an exact record and bounded protected reader"))
	}
	return nil
}

// Recheck derives the stored constraint and all counts afresh from an authenticated catalog record and its
// protected native rows. It checks the original manifest against that selection and reopens only this build's
// digest-verified local run, requiring exact counts by enumeration and whole-key filtered lookup. It returns
// the corresponding descriptor, or zero on failure. The original buffers must not change during the call.
// Success verifies local coverage at the selected record, not continued access, stored index bytes, writer
// registration, currentness, constraint satisfaction or authorization to publish or serve a probe.
func (b *Baseline) Recheck(ctx context.Context, r BaselineRead) (model.IndexRef, error) {
	var zero model.IndexRef
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if err := r.validate(ctx); err != nil {
		return zero, err
	}
	if b == nil || len(b.files) == 0 {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("missing original baseline"))
	}
	ctx, cancel := context.WithDeadline(ctx, r.Deadline)
	defer cancel()
	t, err := r.selectTable(ctx, b.files[0].File.Table)
	if err != nil {
		return zero, err
	}
	rows, err := r.Tables.ReadFlatRows(ctx, r.Store, tableio.MetadataRead{Table: t, Snapshot: r.Snapshot, Record: r.Record,
		Credential: r.Credential, Deadline: r.Deadline, CloseTimeout: r.CloseTimeout}, b.bounds.rows)
	if err != nil {
		return zero, err
	}
	names, err := r.Store.IcebergAttempt(ctx, b.attempt)
	if err != nil {
		return zero, err
	}
	return b.checkRows(ctx, names, t, rows)
}

// selectTable authenticates the principal and selects the stored entry from the requested exact record.
// The caller still needs a protected scan with current READ before returning any result.
func (r BaselineRead) selectTable(ctx context.Context, name model.TableName) (model.ImTable, error) {
	var zero model.ImTable
	p, err := auth.Principal(ctx)
	if err != nil {
		return zero, err
	}
	caller, err := r.Store.Authenticate(ctx, r.Credential)
	if err != nil {
		return zero, err
	}
	if caller != p {
		return zero, errors.ErrUnauthorized(ctx, errors.New("credential does not prove baseline replay principal"))
	}
	view, record, err := r.Store.AtRecord(ctx, r.Snapshot)
	if err != nil {
		return zero, err
	}
	if record != r.Record {
		return zero, errors.E(ctx, errors.CatConflict, errors.TypePreconditionFailed,
			errors.Join(errors.New("baseline replay catalog record mismatch"), errors.ErrPermanent))
	}
	t, ok := view.GetTables().Get(name)
	if !ok {
		return zero, errors.ErrUnauthorized(ctx, errors.New("no read access to baseline table"))
	}
	return t, nil
}

// CheckImage independently reopens a caller-trusted native image and checks the original manifest and run
// against its metadata, decoded snapshot, schema and rows. Its table supplies the constraint definition;
// any supplied hydrated schema must match the decoded schema as it must for the original build.
// It performs no storage access and grants no authority. The caller must establish the image's provenance
// and keep it and the baseline's original bytes unchanged until return. Failure returns a zero descriptor.
func (b *Baseline) CheckImage(ctx context.Context, image tableio.FlatImageArgs) (model.IndexRef, error) {
	var zero model.IndexRef
	if b == nil || len(b.files) == 0 || image.Table.GetName() != b.files[0].File.Table {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("index verification requires the original build and matching image table"))
	}
	names, err := image.Scope.IcebergAttempt(ctx, b.attempt)
	if err != nil {
		return zero, err
	}
	rows, err := tableio.ReadProjectionImageRows(ctx, image, b.bounds.rows)
	if err != nil {
		return zero, err
	}
	return b.checkRows(ctx, names, image.Table, rows)
}

// checkRows checks any supplied schema before comparing the build with counts derived from independently decoded rows.
func (b *Baseline) checkRows(ctx context.Context, names catalog.IcebergAttempt, t model.ImTable, rows tableio.FlatTable) (model.IndexRef, error) {
	var zero model.IndexRef
	f := b.files[0].File
	t, err := baselineTable(ctx, t, rows.Schema)
	if err != nil {
		return zero, err
	}
	key, counts, err := b.bounds.project(ctx, t, rows, f.Constraint)
	if err != nil {
		return zero, err
	}
	var manifest, run catalog.IndexPayload
	for _, file := range b.files {
		loc, err := names.IndexOutput(ctx, file.File)
		if err != nil {
			return zero, err
		}
		if loc != file.Ref.Location {
			return zero, errors.ErrInvalidArgument(ctx, errors.New("baseline file outside replay store's attempt scope"))
		}
		if file.File.Role == catalog.RoleIndexManifest {
			manifest = file
		} else {
			run = file
		}
	}
	idx := model.IndexRef{ConstraintID: f.Constraint, Manifest: manifest.Ref, CodecVersion: keyCodecVersion, Definition: key.Definition}
	refs, err := catalog.DecodeIndexRuns(ctx, manifest.Bytes, t, idx, rows.Layout.DataSnapshot())
	if err != nil {
		return zero, err
	}
	if len(counts) != 0 {
		if len(refs) != 1 || refs[0] != run.Ref || int64(len(run.Bytes)) != run.Ref.Size || sha256.Sum256(run.Bytes) != run.Ref.Digest {
			return zero, errors.E(ctx, errors.CatStorage, errors.TypeIndexUnavailable, errors.New("baseline replay differs from original run"))
		}
		if err := checkLocalRun(ctx, run.Bytes, counts, nil); err != nil {
			return zero, err
		}
	} else if len(refs) != 0 || run.Ref != (model.ObjectRef{}) {
		return zero, errors.E(ctx, errors.CatStorage, errors.TypeIndexUnavailable, errors.New("empty baseline replay has a run"))
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	return idx, nil
}
