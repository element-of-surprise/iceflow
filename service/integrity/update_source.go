package integrity

import (
	"time"

	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/engine/duckdb"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/element-of-surprise/iceflow/service/tableio"
	"github.com/gostdlib/base/values/immutable"
	"github.com/gostdlib/db/sqldb"
)

// UpdatePreviewArgs selects one complete table on a caller-protected exact catalog record for local observation.
// The credential belongs to this invocation only. The caller retains its original pin through all observations.
type UpdatePreviewArgs struct {
	// Store verifies the selected ancestor and admits each protected read.
	Store *catalog.Store
	// Tables must use the same Blob scope and verified cache as Store.
	Tables *tableio.Manager
	// Request is one UPDATE of a declared table without reads or results, unless [PreviewUpdateSequence] is used.
	Request model.Request
	// Snapshot is the selected catalog snapshot, which the caller must keep pinned.
	Snapshot model.SnapshotID
	// Record is the exact catalog record key corresponding to Snapshot.
	Record model.ObjectKey
	// Credential must prove the context and frozen request principal; it is not retained.
	Credential auth.Credential
	// Deadline bounds both data acquisition and compute.
	Deadline time.Time
	// CloseTimeout independently bounds cursor release.
	CloseTimeout time.Duration
	// Database is caller-owned, isolated DuckDB with native resource limits and external access disabled.
	Database *sqldb.DB
	// Compiler bounds flat materialization and supported expressions.
	Compiler *compile.Compiler
}

// UpdatePreview binds one direct UPDATE observation to its original request and exact protected preimage.
// The batches are immutable and positions apply only to this pair. It is not a validated replacement.
type UpdatePreview struct {
	request       model.Request
	checkedStore  *catalog.Store
	snapshot      model.SnapshotID
	record        model.ObjectKey
	table         model.ImTable
	before, after model.Batch
	matched       immutable.Slice[bool]
}

// Selection returns the observed catalog snapshot, its exact record and the selected, hydrated table.
func (p UpdatePreview) Selection() (model.SnapshotID, model.ObjectKey, model.ImTable) {
	return p.snapshot, p.record, p.table
}

// Rows returns the frozen before and after images in the same order and the matching positions. Matching a
// row does not imply changing its value. This observation is neither result delivery nor authority to stage rows.
func (p UpdatePreview) Rows() (model.Batch, model.Batch, immutable.Slice[bool]) {
	return p.before, p.after, p.matched
}

// PreviewProtectedUpdate computes a direct candidate for a trusted local caller. It neither admits a writer
// nor validates grants for result delivery, dependencies, constraints, cascades or overlays. No table files
// are staged or published. A refusal, cancellation or cleanup failure returns no partial preview.
func PreviewProtectedUpdate(ctx context.Context, args UpdatePreviewArgs) (*UpdatePreview, error) {
	return args.preview(ctx, nil, false)
}

// preview computes the direct after-image and, when limits are supplied, checks every local rule only after
// establishing from the same record that the chosen profile accounts for every FK involving the target.
func (args UpdatePreviewArgs) preview(ctx context.Context, limits *UpdateRuleLimits, self bool) (*UpdatePreview, error) {
	if args.Database == nil || args.Compiler == nil || args.Deadline.IsZero() {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("protected UPDATE preview requires bounded native compute"))
	}
	run, cancel := context.WithDeadline(ctx, args.Deadline)
	defer cancel()
	table, before, err := args.read(run, limits, self)
	if err != nil {
		return nil, err
	}
	p, err := args.candidate(run, table, before)
	if err != nil {
		return nil, err
	}
	if limits != nil {
		if err := args.checkUpdateRows(run, p, nil, false); err != nil {
			return nil, err
		}
	}
	if err := run.Err(); err != nil {
		return nil, err
	}
	if limits != nil && !self {
		p.checkedStore = args.Store
	}
	return p, nil
}

// candidate computes immutable paired images from the complete selected target under the caller's deadline.
func (s UpdatePreviewArgs) candidate(ctx context.Context, table model.ImTable, before model.Batch) (*UpdatePreview, error) {
	after, matched, err := duckdb.ReadUpdateCandidate(ctx, duckdb.UpdateCandidateInput{Database: s.Database,
		Compiler: s.Compiler, Rows: compile.UpdateCandidateArgs{Request: s.Request, Table: table, Before: before}})
	if err != nil {
		return nil, err
	}
	return &UpdatePreview{request: s.Request, snapshot: s.Snapshot, record: s.Record, table: table,
		before: before, after: after, matched: immutable.NewSlice(matched)}, nil
}

// target accepts only one UPDATE of exactly its declared target, with no reads, other operations or results.
// It binds the request shape, not the table UUID or its constraints.
func (s UpdatePreviewArgs) target(ctx context.Context) (model.TableName, error) {
	var zero model.TableName
	name, ok := s.Request.SingleUpdateTarget()
	if !ok {
		return zero, unsupportedUpdate(ctx)
	}
	return name, nil
}

// unsupportedUpdate refuses shapes whose additional dependencies a one-table preview cannot interpret.
func unsupportedUpdate(ctx context.Context) error {
	return errors.E(ctx, errors.CatRequest, errors.TypeUnsupportedOperation, errors.Join(
		errors.New("expected one UPDATE of the only declared target without reads or results"), errors.ErrPermanent))
}

// read authenticates before ancestry I/O, then admits the selected table by UUID, name, metadata key and
// catalog record. A read or cursor cleanup failure returns neither table nor rows. This checks READ, not
// WRITE, and neither discovers other participants nor establishes authority to deliver rows or stage files.
func (s UpdatePreviewArgs) read(ctx context.Context, limits *UpdateRuleLimits, self bool) (model.ImTable, model.Batch, error) {
	view, table, err := s.selection(ctx)
	if err != nil {
		return model.ImTable{}, model.Batch{}, err
	}
	flat, err := s.Tables.ReadRewriteTable(ctx, s.Store, s.metadataRead(table))
	if err != nil {
		return model.ImTable{}, model.Batch{}, err
	}
	if limits != nil {
		if err := limits.profile(ctx, view, table.GetID(), self); err != nil {
			return model.ImTable{}, model.Batch{}, err
		}
	}
	return table.SetSchema(flat.Schema), flat.Batch, nil
}

// metadataRead carries the verified record and this invocation's credential into a fresh cursor admission.
func (s UpdatePreviewArgs) metadataRead(t model.ImTable) tableio.MetadataRead {
	return tableio.MetadataRead{Table: t, Snapshot: s.Snapshot, Record: s.Record, Credential: s.Credential,
		Deadline: s.Deadline, CloseTimeout: s.CloseTimeout}
}

// selection authenticates the request and resolves its target on the exact selected record. It does not check grants.
func (s UpdatePreviewArgs) selection(ctx context.Context) (model.ImCatalogSnapshot, model.ImTable, error) {
	var v model.ImCatalogSnapshot
	var t model.ImTable
	if err := ctx.Err(); err != nil {
		return v, t, err
	}
	name, err := s.target(ctx)
	if err != nil {
		return v, t, err
	}
	return s.selectNamed(ctx, name)
}

// selectNamed proves the frozen request principal and resolves its prequalified target at exactly one catalog record.
// The caller must independently obtain READ permission for the selected table before opening data or exposing rows.
func (s UpdatePreviewArgs) selectNamed(ctx context.Context, name model.TableName) (model.ImCatalogSnapshot, model.ImTable, error) {
	var v model.ImCatalogSnapshot
	var t model.ImTable
	if s.Tables == nil || s.Store == nil || s.Snapshot.IsZero() || s.Record.Location() == "" || s.Deadline.IsZero() || s.CloseTimeout <= 0 {
		return v, t, errors.ErrInvalidArgument(ctx, errors.New("incomplete mutation source selection"))
	}
	if err := proveRequestCaller(ctx, s.Store, s.Request, s.Credential); err != nil {
		return v, t, err
	}
	view, record, err := s.Store.AtRecord(ctx, s.Snapshot)
	if err != nil {
		return v, t, err
	}
	if record != s.Record {
		return v, t, errors.E(ctx, errors.CatConflict, errors.TypePreconditionFailed,
			errors.Join(errors.New("mutation source differs from the selected catalog record"), errors.ErrPermanent))
	}
	table, ok := view.GetTables().Get(name)
	if !ok {
		return v, t, errors.ErrUnauthorized(ctx, errors.New("no read access to mutation target"))
	}
	return view, table, nil
}
