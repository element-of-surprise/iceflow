package query

import (
	"time"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/engine/duckdb"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
)

// streamFiles holds one protected selection across synchronous sends. Group boundaries may shorten a page;
// an empty interior group yields no page and a terminal empty group still yields an authenticated EOF.
func (a FlatPageArgs) streamFiles(ctx context.Context, send func(*pb.ExecuteQueryResponse) error) error {
	p := a.Projection
	w := windowProjection{p: duckdb.RowsProject{Database: p.Database, Compiler: p.Compiler,
		Rows: compile.RowsArgs{Plan: p.Plan}}, rows: a.Rows, bytes: a.Bytes, remaining: p.Bytes}
	var pages *FlatPages
	return a.Tables.WalkFlatGroups(ctx, a.Store, a.Read, func(root *catalog.ReadRoot, schema model.Schema, b model.Batch, last bool) error {
		w.p.Rows.Table, w.p.Rows.Batch, w.offset, w.last = a.Read.Table.SetSchema(schema), b, 0, last
		if !last && b.NumRows() == 0 {
			return nil
		}
		if pages == nil {
			r, err := NewPageReader(ctx, PageReaderArgs{Root: root, Rows: a.Rows, Bytes: a.Bytes, Next: w.next})
			if err != nil {
				return err
			}
			s := &flatPageState{reader: r, root: root, hard: a.hard, idle: a.Idle}
			s.resetIdle(time.Now())
			pages = &FlatPages{s}
		}
		for {
			page, err := pages.Fetch(ctx, a.Read.Credential, w.number)
			if err != nil {
				return err
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := send(&pb.ExecuteQueryResponse{SnapshotId: a.Read.Snapshot.String(), Page: page}); err != nil {
				return err
			}
			if w.offset == b.NumRows() {
				w.p.Rows.Batch = model.Batch{}
				if !last {
					s := pages.state
					s.mu.Lock()
					expired := s.expire(time.Now())
					s.mu.Unlock()
					if expired {
						return flatExpired(ctx, ctx.Err())
					}
				}
				return ctx.Err()
			}
		}
	})
}

// NewWindowPageReader binds a protected materialized input to a demand-driven row-local projection.
// The trusted caller must bind p.Rows to root's exact record and table, own the isolated database and keep
// both alive through the final Fetch. Construction does no native work. Each new page submits just the next
// window to [duckdb.ProjectWindow] under its new page borrow; replay reauthorizes without reexecuting.
// Rows bounds input rows per statement. A window whose complete reply exceeds bytes fails without delivery,
// not with a truncated or retried query. p.Bytes bounds the cumulative encoded FetchCursorResponses, counting
// each schema and envelope anew but not charging replays. Only the EOF reply establishes a complete result.
// This does not stream the original file scan, authorize Blob reads, or impose a native process memory bound.
func NewWindowPageReader(ctx context.Context, root *catalog.ReadRoot, p duckdb.RowsProject, rows int, bytes int64) (*PageReader, error) {
	if p.Rows.Batch == (model.Batch{}) || p.Database == nil || p.Compiler == nil || p.Rows.Plan == (model.Query{}) ||
		p.Rows.Right != nil || p.Bytes <= 0 {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("window reader requires a bounded projection on one materialized input"))
	}
	w := &windowProjection{p: p, rows: rows, bytes: bytes, remaining: p.Bytes, last: true}
	return NewPageReader(ctx, PageReaderArgs{Root: root, Rows: rows, Bytes: bytes, Next: w.next})
}

// windowProjection advances one file at a time but accounts for encoded replies across the whole stream.
type windowProjection struct {
	p                duckdb.RowsProject
	rows, offset     int
	bytes, remaining int64
	number           uint64
	last             bool
}

// next submits one native input window after page admission and advances only on a complete, budgeted reply.
func (w *windowProjection) next(call context.Context) (model.Batch, bool, error) {
	limit := min(w.remaining, w.bytes)
	if limit == 0 {
		return model.Batch{}, false, windowBudget(call)
	}
	w.p.Bytes = limit
	batch, err := duckdb.ProjectWindow(call, w.p, w.offset, w.rows)
	if err != nil {
		return model.Batch{}, false, err
	}
	expected := min(w.rows, w.p.Rows.Batch.NumRows()-w.offset)
	if batch.NumRows() != expected {
		return model.Batch{}, false, errors.E(call, errors.CatInternal, errors.TypeInternal, errors.New("row-local projection changed window cardinality"))
	}
	eof := w.last && w.offset+expected == w.p.Rows.Batch.NumRows()
	n := batch.CursorPageBytes(w.number, eof)
	if n > limit {
		return model.Batch{}, false, windowBudget(call)
	}
	w.offset, w.number, w.remaining = w.offset+expected, w.number+1, w.remaining-n
	return batch, eof, nil
}

// windowBudget reports a reply that cannot fit the caller's per-page or cumulative wire budget.
func windowBudget(ctx context.Context) error {
	return errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted,
		errors.Join(errors.New("window reply exceeds the page or remaining stream byte limit"), errors.ErrPermanent))
}
