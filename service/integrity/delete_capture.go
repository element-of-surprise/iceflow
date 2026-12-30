package integrity

import (
	"time"

	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/element-of-surprise/iceflow/service/tableio"
	"github.com/gostdlib/db/sqldb"
)

// DeleteCaptureArgs selects a DELETE's inputs for independently admitted reads on one caller-pinned catalog snapshot.
type DeleteCaptureArgs struct {
	// Snapshot selects a committed ancestor of Store's current catalog. The caller must keep it pinned.
	Snapshot model.SnapshotID
	// Request is the frozen transaction request whose principal must match the context.
	Request model.Request
	// Operation is the zero-based index of the DELETE.
	Operation int
	// Limits bounds discovery and analysis, including the total input rows across all captures.
	Limits DeleteSelectionLimits
	// Tables performs each protected capture against Store.
	Tables *tableio.Manager
	// Store admits each exact table head on the selected snapshot.
	Store *catalog.Store
	// Credential is checked before the ancestor lookup and again for admission and borrows, not retained.
	Credential auth.Credential
	// Deadline is the absolute hard deadline requested for each read registration, not a transaction execution deadline.
	Deadline time.Time
	// CloseTimeout bounds each capture's independent root cleanup.
	CloseTimeout time.Duration
	// Bytes bounds the total native file bytes in a successful result, not intermediate allocations or decoded rows.
	Bytes int64
}

// CaptureRequestDelete discovers every source before reading any rows, then captures each in UUID order through
// [tableio.Manager.CaptureFlat]. Invalid discovery limits or an operation that is not the first mutation, a DELETE
// of a declared writer, are refused before authentication or ancestry I/O. After proving the caller, it resolves
// the definitions through [catalog.Store.AtRecord]. Every table admission must match that exact snapshot record
// as well as the expected table head. The caller must keep that snapshot pinned; individual captures close
// their own registrations.
// Even a check-only source with cached files requires current READ permission when its capture is admitted.
// The caller owns the returned map and image bytes. Bounds are checked after each per-table capture; any error
// returns no map. This does not obtain a shared multi-table registration, check write permissions or authorize reuse.
func CaptureRequestDelete(ctx context.Context, a DeleteCaptureArgs) (map[model.TableID]tableio.FlatCapture, error) {
	source, err := a.source(ctx)
	if err != nil {
		return nil, err
	}
	return a.capture(ctx, source, a.Tables.CaptureFlat)
}

// captureBase carries the verified record identity alongside the definitions used for table discovery.
type captureBase struct {
	DeleteSourceArgs
	record model.ObjectKey
}

// source checks local capture inputs, then authenticates the credential as the request principal before ancestry I/O.
func (a DeleteCaptureArgs) source(ctx context.Context) (captureBase, error) {
	if err := ctx.Err(); err != nil {
		return captureBase{}, err
	}
	if a.Store == nil || a.Tables == nil || a.Snapshot.IsZero() || a.Limits.InputRows <= 0 || !a.Limits.discovery().valid() ||
		a.Bytes <= 0 || a.CloseTimeout <= 0 || a.Deadline.IsZero() {
		return captureBase{}, errors.ErrInvalidArgument(ctx, errors.New("incomplete protected DELETE capture"))
	}
	if _, ok := a.Request.InitialDeleteTarget(a.Operation); !ok {
		return captureBase{}, errors.ErrInvalidArgument(ctx, errors.New("capture requires the first mutation to be a DELETE of a declared writer"))
	}
	if err := proveRequestCaller(ctx, a.Store, a.Request, a.Credential); err != nil {
		return captureBase{}, err
	}
	snapshot, key, err := a.Store.AtRecord(ctx, a.Snapshot)
	if err != nil {
		return captureBase{}, err
	}
	return captureBase{DeleteSourceArgs{Snapshot: snapshot, Request: a.Request, Operation: a.Operation, Limits: a.Limits}, key}, nil
}

// flatCaptures holds the row and file captures indexed by discovered table ID.
type flatCaptures = map[model.TableID]tableio.FlatCapture

// capture completes discovery before reading and returns no captures after a read, cleanup, limit or context error.
func (a DeleteCaptureArgs) capture(ctx context.Context, source captureBase, read deleteCaptureRead) (flatCaptures, error) {
	ids, err := RequestDeleteSources(ctx, source.DeleteSourceArgs)
	if err != nil {
		return nil, err
	}
	byID := make(map[model.TableID]model.ImTable)
	for _, tb := range source.Snapshot.GetTables().All() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		byID[tb.GetID()] = tb
	}
	out := make(map[model.TableID]tableio.FlatCapture, len(ids))
	rows, room := source.Limits.InputRows, a.Bytes
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		r := tableio.MetadataRead{Table: byID[id], Snapshot: source.Snapshot.GetID(), Record: source.record, Credential: a.Credential,
			Deadline: a.Deadline, CloseTimeout: a.CloseTimeout}
		c, err := read(ctx, a.Store, r)
		if err != nil {
			return nil, err
		}
		if c.Rows.Batch.NumRows() > rows {
			return nil, deleteLimit(ctx)
		}
		rows -= c.Rows.Batch.NumRows()
		for _, o := range c.Image.Objects {
			n := int64(len(o.Bytes))
			if n > room {
				return nil, deleteLimit(ctx)
			}
			room -= n
		}
		out[id] = c
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// deleteCaptureRead is the protected table reader, replaceable only inside package tests.
type deleteCaptureRead func(context.Context, *catalog.Store, tableio.MetadataRead) (tableio.FlatCapture, error)

// CapturedDeletePreview pairs a successful analysis with just the native parent images needed to build replacements.
type CapturedDeletePreview struct {
	scope catalog.Scope
	// Preview retains the frozen row analysis, including any still-deferred obligations.
	Preview *DeletePreview
	// Parents is a caller-owned map of caller-owned file bytes, keyed only by tables with actual deletions.
	// A no-match result has no parents. Mutating a parent does not change Preview's frozen rows.
	Parents map[model.TableID]tableio.FlatImageArgs
}

// PreviewProtectedDelete resolves the requested ancestor once, using that same snapshot for protected capture and
// [PreviewRequestDelete]. The caller supplies an isolated, resource-limited DuckDB and compiler and must
// keep the authenticated snapshot pinned through the analysis. There is no separate target, row map or direct mask.
// Any failure returns nil, including a predicate or FK failure after capture. Success neither discharges deferred
// obligations nor rechecks grants after the reads, reserves an attempt, authorizes a write or publishes anything.
func PreviewProtectedDelete(ctx context.Context, a DeleteCaptureArgs, db *sqldb.DB, c *compile.Compiler) (*CapturedDeletePreview, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	input := SnapshotDeleteInput{Database: db, Compiler: c, Limits: a.Limits}
	if err := input.validateRows(ctx); err != nil {
		return nil, err
	}
	s, err := a.source(ctx)
	if err != nil {
		return nil, err
	}
	return a.preview(ctx, input, s)
}

// DeletePreviewArgs supplies fresh read credentials, read budgets and native execution resources for a plan.
type DeletePreviewArgs struct {
	// Tables performs cursor-protected reads on the plan's catalog.
	Tables *tableio.Manager
	// Database is an isolated caller-owned DuckDB with native resource limits and external access disabled.
	Database *sqldb.DB
	// Compiler bounds compilation of the plan's frozen predicate.
	Compiler *compile.Compiler
	// Credential must prove the plan's principal and allow every participating table read.
	Credential auth.Credential
	// Deadline is the requested hard deadline of each cursor registration.
	Deadline time.Time
	// CloseTimeout bounds each cursor's independent release.
	CloseTimeout time.Duration
	// Bytes bounds total captured native payload bytes, not intermediate allocations.
	Bytes int64
}

// Preview analyzes the plan's single frozen DELETE using only its planning snapshot, catalog and selection limits.
// The caller must keep the snapshot protected throughout. Each table cursor checks the plan's exact record and
// current read grants; no supplied snapshot, operation or replacement predicate can override the plan. This is a
// read-only preview, not proof of writer admission, ownership, a live attempt or completed transaction validation.
func (p *DeletePlan) Preview(ctx context.Context, a DeletePreviewArgs) (*CapturedDeletePreview, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if p == nil || p.store == nil || a.Tables == nil || a.Bytes <= 0 || a.CloseTimeout <= 0 || a.Deadline.IsZero() {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("incomplete planned DELETE preview"))
	}
	input := SnapshotDeleteInput{Database: a.Database, Compiler: a.Compiler, Limits: p.limits}
	if err := input.validateRows(ctx); err != nil {
		return nil, err
	}
	if err := proveRequestCaller(ctx, p.store, p.request, a.Credential); err != nil {
		return nil, err
	}
	ref := p.base.Pointer.Snapshot
	source := captureBase{DeleteSourceArgs{Snapshot: p.base.Snapshot, Request: p.request, Limits: p.limits}, model.NewObjectKey(ref.Location, ref.Digest)}
	capture := DeleteCaptureArgs{Store: p.store, Tables: a.Tables, Credential: a.Credential, Deadline: a.Deadline,
		CloseTimeout: a.CloseTimeout, Bytes: a.Bytes}
	return capture.preview(ctx, input, source)
}

// preview reads and analyzes only the caller's authenticated source and validated native resources.
func (a DeleteCaptureArgs) preview(ctx context.Context, input SnapshotDeleteInput, s captureBase) (*CapturedDeletePreview, error) {
	input.Snapshot = s.Snapshot
	captures, err := a.capture(ctx, s, a.Tables.CaptureFlat)
	if err != nil {
		return nil, err
	}
	input.Target, err = (selectedDelete{s.Request, s.Operation}).target(ctx, s.Snapshot)
	if err != nil {
		return nil, err
	}
	input.Relations = make(map[model.TableID]DeleteRelation, len(captures))
	for id, captured := range captures {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		input.Relations[id] = DeleteRelation{Schema: captured.Rows.Schema, Before: captured.Rows.Batch}
	}
	p, err := PreviewRequestDelete(ctx, input, s.Request, s.Operation)
	if err != nil {
		return nil, err
	}
	parents := make(map[model.TableID]tableio.FlatImageArgs, len(p.changed))
	for id := range p.changed {
		parent, ok := captures[id]
		if !ok {
			return nil, errors.E(ctx, errors.CatInternal, errors.TypeInternal, errors.New("changed DELETE table lacks its protected capture"))
		}
		parents[id] = parent.Image
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &CapturedDeletePreview{Preview: p, Parents: parents, scope: captures[input.Target].Image.Scope}, nil
}
