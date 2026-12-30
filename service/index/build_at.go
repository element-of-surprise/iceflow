package index

import (
	"uuid"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/tableio"
)

// BuildAtArgs selects a published table version and names one prospective local baseline. The destination attempt
// is only a naming scope: the caller need not hold a writer and the build does not declare or store its files.
type BuildAtArgs struct {
	// Read supplies the credential, deadline, exact catalog record and expected table name, UUID and head.
	// The catalog, not Read.Table, supplies the schema, constraint definitions and index descriptors.
	Read tableio.MetadataRead
	// Attempt, Constraint, ManifestID and RunID name new outputs for the selected constraint.
	Attempt           model.AttemptKey
	Constraint        string
	ManifestID, RunID uuid.UUID
	// Rows and Keys limit scanned rows and distinct encoded keys. ManifestBytes limits encoded manifest bytes.
	Rows, Keys, ManifestBytes int
	// RunBuffer is exclusive caller scratch; a nonempty result borrows its used prefix as in [Baseline].
	RunBuffer []byte
}

// validate rejects incomplete input before performing catalog reads.
func (a BuildAtArgs) validate() error {
	head := a.Read.Table.GetMetadata()
	if a.Read.Table.GetID().IsZero() || head.Location == "" || head.Size < 0 ||
		a.Rows <= 0 || a.Keys <= 0 || a.ManifestBytes <= 0 || len(a.RunBuffer) == 0 {
		return errors.New("protected baseline build requires a table head and positive build limits")
	}
	return nil
}

// BuildAt constructs a local baseline for one stored PK, UNIQUE or child-FK definition by scanning the exact
// selected read-profile table under fresh READ. A negative expected metadata length is refused before storage;
// a positive length must match the scan.
// The manifest inventory must fit Rows before the scanner requests data files. Both empty and populated results
// retain their native snapshot identity. Every failure returns nil; scratch may have changed. Success confers no current access, writer
// registration, constraint satisfaction or authority to install the index, publish a write or answer a lookup.
func (m *Manager) BuildAt(ctx context.Context, a BuildAtArgs) (*Baseline, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if m == nil || m.args.Catalog == nil {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("protected baseline build requires a configured manager"))
	}
	if err := a.validate(); err != nil {
		return nil, errors.ErrInvalidArgument(ctx, err)
	}
	r := BaselineRead{Store: m.args.Catalog, Tables: m.args.Tables, Snapshot: a.Read.Snapshot, Record: a.Read.Record,
		Credential: a.Read.Credential, Deadline: a.Read.Deadline, CloseTimeout: a.Read.CloseTimeout}
	if err := r.validate(ctx); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithDeadline(ctx, r.Deadline)
	defer cancel()
	space, err := r.Store.IcebergAttempt(ctx, a.Attempt)
	if err != nil {
		return nil, err
	}
	keyBytes, buf := m.buildLimits(a.RunBuffer)
	args := BaselineArgs{Attempt: a.Attempt, Constraint: a.Constraint, ManifestID: a.ManifestID, RunID: a.RunID,
		Rows: a.Rows, Keys: a.Keys, KeyBytes: keyBytes, ManifestBytes: a.ManifestBytes, RunBuffer: buf}
	dest, loc, err := args.target(ctx, space, a.Read.Table.GetName())
	if err != nil {
		return nil, err
	}
	t, err := r.selectTable(ctx, a.Read.Table.GetName())
	if err != nil {
		return nil, err
	}
	head, expected := t.GetMetadata(), a.Read.Table.GetMetadata()
	if t.GetID() != a.Read.Table.GetID() || head.Location != expected.Location || head.Digest != expected.Digest {
		return nil, errors.ErrUnauthorized(ctx, errors.New("no read access to selected baseline head"))
	}
	read := a.Read
	read.Table = t
	rows, err := r.Tables.ReadFlatRows(ctx, r.Store, read, a.Rows)
	if err != nil {
		return nil, err
	}
	if err := rows.Layout.CheckMetadataSize(ctx, expected.Size); err != nil {
		return nil, err
	}
	return args.write(ctx, t, rows, dest, loc)
}
