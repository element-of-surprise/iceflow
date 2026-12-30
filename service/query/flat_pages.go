package query

import (
	"time"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/engine/duckdb"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/element-of-surprise/iceflow/service/tableio"
	"github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/db/sqldb"
)

// FlatPageArgs selects a bounded native scan and limits each materialized reply.
type FlatPageArgs struct {
	// Projection optionally evaluates one typed query on the exact protected scan before paging its results.
	Projection *FlatProjection
	// Tables reads the selected metadata and data through its verified cache.
	Tables *tableio.Manager
	// Store admits the registration in the catalog that supplied Read.
	Store *catalog.Store
	// Read binds the opening principal's exact native table selection and registration deadline.
	Read tableio.MetadataRead
	// Rows bounds the number of rows per page.
	Rows int
	// Bytes bounds the encoded FetchCursorResponse length, excluding transport framing.
	Bytes int64
	// Idle optionally bounds time without a successful fetch. Zero disables the local idle check.
	Idle time.Duration
	// Lifetime optionally caps local elapsed time from the start of materialization, independently of Read.Deadline.
	// Zero disables this additional cap; neither activity nor registration renewal extends it.
	Lifetime time.Duration
	// hard is the fixed local stop of an IssueRequest that started before table selection.
	hard time.Time
}

// FlatProjection selects bounded DuckDB execution over a single already-materialized native table.
type FlatProjection struct {
	// Database is caller-owned, isolated DuckDB with external access disabled and native resource limits.
	Database *sqldb.DB
	// Compiler validates and lowers the supported typed query with parameterized input rows.
	Compiler *compile.Compiler
	// Plan is the frozen query. Its table binding must match the selected table.
	Plan model.Query
	// Bytes bounds the encoded entire result batch, independently of per-page bounds.
	Bytes int64
}

// validate checks required providers and output bounds before opening a registration.
func (a FlatPageArgs) validate() error {
	if a.Tables == nil || a.Store == nil || a.Rows <= 0 || a.Bytes <= 0 {
		return errors.New("flat pages require table and catalog providers and positive bounds")
	}
	if a.Idle < 0 {
		return errors.New("flat cursor idle timeout cannot be negative")
	}
	if a.Lifetime < 0 {
		return errors.New("flat cursor lifetime cannot be negative")
	}
	if p := a.Projection; p != nil && (p.Database == nil || p.Compiler == nil || p.Plan == (model.Query{}) || p.Bytes <= 0) {
		return errors.New("flat cursor projection needs isolated compute, a compiler, a plan and a positive result bound")
	}
	return nil
}

// FlatPages owns a materialized scan's read root. Copies share the same registration and replay window.
type FlatPages struct{ state *flatPageState }

// flatPageState keeps one cleanup owner across copies, including after a refused release.
type flatPageState struct {
	mu            sync.Mutex
	reader        *PageReader
	root          *catalog.ReadRoot
	refund        func()
	cancel        context.CancelFunc
	active        chan struct{}
	idle          time.Duration
	until         time.Time
	hard          time.Time
	openingExpiry time.Time
	expired       bool
}

// OpenFlatPages binds pages to the registration under which their source was materialized. When Projection is
// set, pages contain the bounded typed query result, not the underlying table rows.
// It retains no credential. The caller must close the result even after EOF; until then EOF remains replayable.
func OpenFlatPages(ctx context.Context, args FlatPageArgs) (*FlatPages, error) {
	pages, _, err := openFlatPages(ctx, args)
	return pages, err
}

// openFlatPages returns the frozen columns of the batch that will be paged without advancing its replay window.
func openFlatPages(ctx context.Context, args FlatPageArgs) (*FlatPages, model.ResultSchema, error) {
	if err := args.validate(); err != nil {
		return nil, model.ResultSchema{}, errors.ErrInvalidArgument(ctx, err)
	}
	hard := args.hard
	if hard.IsZero() && args.Lifetime > 0 {
		hard = time.Now().Add(args.Lifetime)
	}
	if !hard.IsZero() {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, hard)
		defer cancel()
	}
	t, root, err := args.Tables.OpenFlatTable(ctx, args.Store, args.Read)
	if err != nil {
		if !hard.IsZero() && !time.Now().Before(hard) {
			return nil, model.ResultSchema{}, flatExpired(ctx, err)
		}
		return nil, model.ResultSchema{}, err
	}
	batch, expiry, err := args.materialize(ctx, root, t)
	var reader *PageReader
	if err == nil {
		reader, err = NewBatchPageReader(ctx, root, batch, args.Rows, args.Bytes)
	}
	now := time.Now()
	if !hard.IsZero() && !now.Before(hard) {
		err = flatExpired(ctx, err)
	}
	if err != nil {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), args.Read.CloseTimeout)
		defer cancel()
		return nil, model.ResultSchema{}, errors.Join(err, root.Close(cleanup))
	}
	s := &flatPageState{reader: reader, root: root, idle: args.Idle, hard: hard, openingExpiry: expiry}
	s.resetIdle(now)
	return &FlatPages{s}, batch.ResultSchema(), nil
}

// materialize reauthorizes the opening after the native scan, optionally projects it under this admission and
// returns only the expiry persisted by that renewal. The lease's conservative local stop still governs delivery.
func (a FlatPageArgs) materialize(ctx context.Context, root *catalog.ReadRoot, t tableio.FlatTable) (model.Batch, time.Time, error) {
	lease, err := root.BorrowPage(ctx, a.Read.Credential)
	if err != nil {
		return model.Batch{}, time.Time{}, err
	}
	defer lease.Close()
	call, cancel := pageContext(ctx, lease)
	defer cancel()
	if err := lease.Check(call); err != nil {
		return model.Batch{}, time.Time{}, err
	}
	out := t.Batch
	if p := a.Projection; p != nil {
		out, err = duckdb.ProjectRows(call, duckdb.RowsProject{Database: p.Database, Compiler: p.Compiler, Bytes: p.Bytes,
			Rows: compile.RowsArgs{Table: a.Read.Table.SetSchema(t.Schema), Batch: t.Batch, Plan: p.Plan}})
		if err != nil {
			return model.Batch{}, time.Time{}, err
		}
	}
	if err := call.Err(); err != nil {
		return model.Batch{}, time.Time{}, err
	}
	if err := lease.Check(call); err != nil {
		return model.Batch{}, time.Time{}, err
	}
	return out, lease.StoredExpiry(), nil
}

// resetIdle starts a new idle interval on open or successful fetch while the state is exclusively owned.
func (s *flatPageState) resetIdle(now time.Time) {
	if s.idle > 0 {
		s.until = now.Add(s.idle)
	}
}

// expire latches expiry at the hard boundary or, between fetches, the idle boundary. The caller must hold mu.
func (s *flatPageState) expire(now time.Time) bool {
	hard := !s.hard.IsZero() && !now.Before(s.hard)
	idle := s.active == nil && !s.until.IsZero() && !now.Before(s.until)
	if hard && (s.reader != nil || s.active != nil) || idle && s.reader != nil {
		s.expired = true
		s.reader = nil
	}
	return s.expired
}

// Fetch authorizes and delivers one page, including replay, under the retained scan registration. If idle expiry
// is enabled only success restarts its interval. A hard deadline signals active work. Close, expiry and caller
// cancellation observed at the final handoff discard even a page that the underlying reader finished.
// Neither timeout preempts code ignoring cancellation or refunds the registration.
func (p *FlatPages) Fetch(ctx context.Context, credential auth.Credential, page uint64) (v *pb.FetchCursorResponse, err error) {
	if p == nil || p.state == nil {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("flat pages not initialized"))
	}
	s := p.state
	s.mu.Lock()
	if s.expire(time.Now()) {
		s.mu.Unlock()
		return nil, flatExpired(ctx, nil)
	}
	r := s.reader
	if r == nil {
		s.mu.Unlock()
		return nil, errors.E(ctx, errors.CatQuery, errors.TypePreconditionFailed, errors.Join(errors.New("flat pages closed"), errors.ErrPermanent))
	}
	if s.active != nil {
		s.mu.Unlock()
		return nil, errors.E(ctx, errors.CatQuery, errors.TypePreconditionFailed, errors.New("cursor fetch already active"))
	}
	var call context.Context
	var cancel context.CancelFunc
	if s.hard.IsZero() {
		call, cancel = context.WithCancel(ctx)
	} else {
		call, cancel = context.WithDeadline(ctx, s.hard)
	}
	s.cancel, s.active = cancel, make(chan struct{})
	s.mu.Unlock()
	defer func() {
		cancel()
		s.mu.Lock()
		defer s.mu.Unlock()
		if err = s.finishFetch(ctx, time.Now(), err); err != nil {
			v = nil
		}
	}()
	return r.Fetch(call, credential, page)
}

// finishFetch decides delivery under mu before signaling the join. A producer failure survives concurrent close;
// hard expiry still classifies the failure and preserves its cause. Only a deliverable page renews idle time.
func (s *flatPageState) finishFetch(ctx context.Context, now time.Time, err error) error {
	if s.expire(now) {
		err = flatExpired(ctx, err)
	} else if err == nil {
		err = ctx.Err()
		if err == nil && s.reader == nil {
			err = context.Canceled
		}
	}
	if err == nil {
		s.resetIdle(now)
	}
	close(s.active)
	s.cancel, s.active = nil, nil
	return err
}

// flatExpired classifies expiry of a local cursor limit and preserves any concurrent operation failure.
func flatExpired(ctx context.Context, cause error) error {
	return errors.E(ctx, errors.CatQuery, errors.TypeCursorExpired, errors.Join(errors.New("flat cursor lifetime elapsed"), errors.ErrPermanent, cause))
}

// Close detaches the materialized rows, cancels and joins the active fetch, then releases the registration under ctx.
// Only successful release refunds a pooled cursor's place. A failed release can be retried through any copy.
func (p *FlatPages) Close(ctx context.Context) error {
	if p == nil || p.state == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("flat pages not initialized"))
	}
	s := p.state
	root, active := s.stopFetch()
	if active != nil {
		select {
		case <-active:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if root == nil {
		return nil
	}

	if err := root.Close(ctx); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.root = nil
	if s.refund != nil {
		s.refund()
		s.refund = nil
	}
	return nil
}

// stopFetch detaches the reader and signals active work without waiting for it or releasing the root.
func (s *flatPageState) stopFetch() (*catalog.ReadRoot, <-chan struct{}) {
	s.mu.Lock()
	s.reader = nil
	root, active, cancel := s.root, s.active, s.cancel
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	return root, active
}
