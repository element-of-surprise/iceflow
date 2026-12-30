package query

import (
	"sync/atomic"
	"time"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// PageReaderArgs binds a caller-protected result stream to its own cursor registration. Its trusted caller
// must establish the pairing: the constructor cannot infer a producer's sources or snapshot from its rows.
type PageReaderArgs struct {
	// Root is the registration protecting the producer's exact snapshot and all its sources.
	Root *catalog.ReadRoot
	// Next advances that stream once. Every frozen batch, including EOF, must have the same ordered result schema.
	// It joins its work before returning.
	// It must bound its own resources and protect its storage reads; a page admission grants no Blob access.
	Next func(context.Context) (rows model.Batch, eof bool, err error)
	// Rows is the inclusive row limit for one page.
	Rows int
	// Bytes is the inclusive encoded FetchCursorResponse length, excluding transport framing.
	Bytes int64
}

// validate checks required resources and bounds, not producer provenance or current registration liveness.
func (a PageReaderArgs) validate() error {
	if _, ok := a.Root.Scope(); !ok || a.Next == nil || a.Rows <= 0 || a.Bytes <= 0 {
		return errors.New("page reader requires a read root, producer and positive bounds")
	}
	return nil
}

// PageReader retains one replay window for a trusted stream. Copies share its single active fetch. The caller
// owns the root and producer and must join fetches before releasing them; the reader has no background work.
type PageReader struct{ state *pageReaderState }

// pageReaderState shares admission and immutable dependencies across copies of a reader.
type pageReaderState struct {
	root        *catalog.ReadRoot
	next        pageSource
	window      *pageWindow
	active      atomic.Bool
	pages       metric.Int64Counter
	replayBytes metric.Int64Counter
	duration    metric.Float64Histogram
}

// NewPageReader binds a fresh window and fetch, page-selection and replay instruments from ctx without authorizing
// a fetch. An instrument creation error returns no reader. No credential is retained.
func NewPageReader(ctx context.Context, args PageReaderArgs) (*PageReader, error) {
	if err := args.validate(); err != nil {
		return nil, errors.ErrInvalidArgument(ctx, err)
	}
	w, err := newPageWindow(ctx, args.Rows, args.Bytes)
	if err != nil {
		return nil, err
	}
	pages, err := context.Meter(ctx).Int64Counter("iceflow.cursor.page_selections", metric.WithUnit("{page}"),
		metric.WithDescription("Fresh and replayed pages selected before final delivery checks"))
	if err != nil {
		return nil, errors.E(ctx, errors.CatInternal, errors.TypeInternal, err)
	}
	replayBytes, err := context.Meter(ctx).Int64Counter("iceflow.cursor.replay_bytes", metric.WithUnit("By"),
		metric.WithDescription("Encoded fetch reply bytes selected from the replay window before final delivery checks"))
	if err != nil {
		return nil, errors.E(ctx, errors.CatInternal, errors.TypeInternal, err)
	}
	duration, err := context.Meter(ctx).Float64Histogram("iceflow.cursor.fetch.duration", metric.WithUnit("s"),
		metric.WithDescription("Local protected page fetch duration, including refusals and borrow cleanup"))
	if err != nil {
		return nil, errors.E(ctx, errors.CatInternal, errors.TypeInternal, err)
	}
	return &PageReader{&pageReaderState{root: args.Root, next: args.Next, window: w, pages: pages,
		replayBytes: replayBytes, duration: duration}}, nil
}

// NewBatchPageReader pages an already frozen batch in input order without reexecuting its query. Its trusted
// caller must have produced the batch under the supplied root's exact snapshot and sources. It admits every
// fetch like [NewPageReader], including retries of EOF. Rows and bytes bound a page, not the input batch.
func NewBatchPageReader(ctx context.Context, root *catalog.ReadRoot, batch model.Batch, rows int, bytes int64) (*PageReader, error) {
	if batch == (model.Batch{}) {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("cannot page an uninitialized batch"))
	}
	offset, number := 0, uint64(0)
	return NewPageReader(ctx, PageReaderArgs{Root: root, Rows: rows, Bytes: bytes, Next: func(call context.Context) (model.Batch, bool, error) {
		page, eof, err := batch.CursorPage(call, offset, number, rows, bytes)
		if err == nil {
			offset += page.NumRows()
			if eof {
				batch = model.Batch{}
			} else {
				number++
			}
		}
		return page, eof, err
	}})
}

// Fetch freshly admits the credential for every request, including replay. It returns an independent wire copy
// only after checking caller cancellation and the fixed page lease again. An overlap is refused without waiting.
// Cancellation of the caller or lease signals production; it cannot preempt a producer that ignores its context.
// A producer fault invalidates the window. An admission refusal consumes no rows. Success is a local handoff,
// not proof that the response was transmitted or authorization for another request. Fresh and replayed selections
// are counted before the final handoff checks, not as delivered responses. Each replay counts the retained reply size.
// A recording caller span receives each selection's source and EOF flag, not page contents or identity.
// An initialized reader times each call through borrow cleanup, including refusals, without timing transport.
func (r *PageReader) Fetch(ctx context.Context, cred auth.Credential, number uint64) (*pb.FetchCursorResponse, error) {
	if r == nil || r.state == nil {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("page reader is not initialized"))
	}
	s := r.state
	start := time.Now()
	defer func() { s.duration.Record(ctx, time.Since(start).Seconds()) }()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !s.active.CompareAndSwap(false, true) {
		return nil, errors.E(ctx, errors.CatQuery, errors.TypePreconditionFailed, errors.New("cursor fetch already active"))
	}
	defer s.active.Store(false)
	lease, err := s.root.BorrowPage(ctx, cred)
	if err != nil {
		return nil, err
	}
	defer lease.Close()
	call, cancel := pageContext(ctx, lease)
	defer cancel()
	if err := lease.Check(ctx); err != nil {
		return nil, err
	}
	produced := false
	page, err := s.window.fetch(call, number, func(call context.Context) (model.Batch, bool, error) {
		produced = true
		rows, eof, err := s.next(call)
		if err == nil {
			err = lease.Check(call)
		}
		return rows, eof, err
	})
	if produced && (err != nil || page.eof) {
		s.next = nil
	}
	if err != nil {
		return nil, err
	}
	source := "replay"
	if produced {
		source = "fresh"
	} else {
		s.replayBytes.Add(ctx, page.bytes)
	}
	origin := attribute.String("source", source)
	s.pages.Add(ctx, 1, metric.WithAttributes(origin))
	context.Span(ctx).Event("iceflow.cursor.page_selected", origin, attribute.Bool("eof", page.eof))
	out := &pb.FetchCursorResponse{Page: page.number, Batch: page.rows.Wire(), Eof: page.eof}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := lease.Check(ctx); err != nil {
		return nil, err
	}
	return out, nil
}

// pageContext signals work when either its caller or the fixed catalog lease ends. Cleanup joins the callback.
func pageContext(ctx context.Context, lease *catalog.PageLease) (context.Context, func()) {
	call, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	stop := context.AfterFunc(lease.Context(), func() { cancel(); close(done) })
	return call, func() {
		if !stop() {
			<-done
		}
		cancel()
	}
}
