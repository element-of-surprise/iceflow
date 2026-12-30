package cache

import (
	"fmt"
	"io"
	"time"

	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/concurrency/sync"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// hitLabel and missLabel are the lookup counter's only dimensions; keys and credentials are never labels.
var (
	hitLabel       = metric.WithAttributes(attribute.String("result", "hit"))
	missLabel      = metric.WithAttributes(attribute.String("result", "miss"))
	readInstall    = metric.WithAttributes(attribute.String("source", "read"))
	publishInstall = metric.WithAttributes(attribute.String("source", "publish"))
	memoryTier     = metric.WithAttributes(attribute.String("tier", "memory"))
	diskTier       = metric.WithAttributes(attribute.String("tier", "disk"))
	handoffLabel   = metric.WithAttributes(attribute.String("change", "handoff"))
	abandonLabel   = metric.WithAttributes(attribute.String("change", "abandon"))
	fillOK         = metric.WithAttributes(attribute.String("result", "success"))
	fillError      = metric.WithAttributes(attribute.String("result", "error"))
)

// lease is the protection that one [Cache.Get] holds of the object that it reads; in production it is the
// [catalog.ReadBorrow] that the caller's [catalog.ReadRoot] granted. The cache owns each lease that it is given and
// closes it exactly once: when its call fails, when the [Handle] that it delivered is closed, or, for a lease that
// covers a fill's I/O, only once that I/O has joined. It never closes a lease while it holds its own lock. Live and
// Check may take the lease's locks but must never call into the cache.
type lease interface {
	// Object returns the captured reference of the leased object, whose Size is zero when its length is unknown.
	Object() model.ObjectRef
	// Context returns a context that is done once the lease may have stopped protecting its object. A context that is
	// not done is no proof of protection.
	Context() context.Context
	// Live reports whether the lease still protects its object.
	Live() bool
	// Check returns nil while the lease still protects its object and otherwise the classified reason it does not.
	Check(ctx context.Context) error
	// Close ends the lease; later Closes do nothing.
	Close()
}

// A ReadBorrow is the production lease.
var _ lease = (*catalog.ReadBorrow)(nil)

// flightKey identifies one generation of the fills of one key in a [Cache]'s Flight, so that a later generation never
// shares an earlier one's outcome.
type flightKey struct {
	// key is the complete identity of the filled object.
	key model.ObjectKey
	// gen is the fill's generation, unique within its cache.
	gen uint64
}

// outcome is the result of one fill: its entry, with the one delivery pin that the fill's seats share, or its error.
// It never changes once its fill has finished.
type outcome struct {
	// entry is the filled entry, whose delivery pin the last of the fill's seats to settle releases, or nil.
	entry *entry
	// err is the fill's failure, or nil when entry is set.
	err error
}

// fill is one generation of the production of one key's entry in a [Cache]: the seats that wait for it, whose leases
// cover its I/O, and, once it has finished, its outcome. At most one fill of a key is in the cache's fills at once;
// [Cache.finish] removes it, after which none of its fields under the cache's lock changes except pending and the
// seats' own state. Its I/O runs only through [Cache.produce], once per generation.
type fill struct {
	// key is the complete identity of the filled object.
	key model.ObjectKey
	// gen is the fill's generation, unique within its cache.
	gen uint64
	// ctx is the context of the fill's I/O: it derives from the cache's context, ends at the cache's fetch timeout and
	// is canceled with cancel once the fill loses its last covering lease or finishes.
	ctx context.Context
	// cancel cancels ctx with a cause.
	cancel context.CancelCauseFunc
	// stop releases ctx's timer.
	stop context.CancelFunc
	// joined is closed once the fill's I/O has joined, its outcome is recorded and its retained leases are closed.
	joined chan struct{}

	// The fields below are guarded by the cache's mu.

	// seats are every seat that joined the fill, in order. No seat joins once the fill is abandoned or finished, so it
	// never holds more seats than the cache's waiter bound.
	seats []*seat
	// pending counts the seats whose request job has not yet settled.
	pending int
	// retained holds the leases of covering seats whose callers left while no other covering lease was live; finish
	// closes them once the fill's I/O has joined.
	retained []lease
	// abandoned reports that the fill lost its last live covering lease and was canceled; no seat joins it after that.
	abandoned bool
	// out is the fill's outcome, set once by finish.
	out *outcome
}

// seat is one [Cache.Get] caller's place in a fill: its lease and the result that its request job settles for it.
type seat struct {
	// fill is the fill that the seat waits for.
	fill *fill
	// lease is the caller's lease, which the caller owns until it hands it to a delivered handle, closes it or adds it
	// to the fill's retained leases.
	lease lease
	// ready is closed once settled is set.
	ready chan struct{}

	// The fields below are guarded by the cache's mu.

	// covering reports that lease protects the fill's I/O: it is set from the seat's join until its caller leaves or
	// the fill finishes.
	covering bool
	// settled reports that the seat's request job has set h and err.
	settled bool
	// gone reports that the seat's caller has left; a settle after that closes any handle it made.
	gone bool
	// h is the handle that settle made for the seat, which the caller takes, or nil.
	h Handle
	// err is the fill's failure or the failure of the seat's handle.
	err error
}

// get serves key under l, a lease of key's object whose ownership get takes from its caller. It checks l, then
// delivers a hit of c's index through [Cache.deliver] or joins the fill of key through [Cache.join], submits the
// seat's request job to c's request pool and waits for its result, ctx's end or l's end. A fill that lost all of its
// covering leases is joined only once its I/O has, and get then looks again. Every failure closes l, and a handle that
// get returns owns l until its Close.
func (c *Cache) get(ctx context.Context, key model.ObjectKey, l lease) (Handle, error) {
	if obj := l.Object(); obj.Location != key.Location() || obj.Digest != key.Digest() {
		l.Close()
		cause := fmt.Errorf("cache read lease of %s protects another object", key.Location())
		return nil, errors.E(ctx, errors.CatInternal, errors.TypeInternal, cause)
	}
	for first := true; ; first = false {
		if err := l.Check(ctx); err != nil {
			l.Close()
			return nil, err
		}
		h, err := c.idx.lookup(ctx, key)
		if err != nil {
			l.Close()
			return nil, err
		}
		if first {
			label := missLabel
			if h != nil {
				label = hitLabel
			}
			c.lookups.Add(ctx, 1, label)
		}
		if h != nil {
			return c.deliver(ctx, h, l)
		}
		w, joined, err := c.join(ctx, key, l)
		switch {
		case err != nil:
			l.Close()
			return nil, err
		case joined != nil:
			ended := false
			select {
			case <-joined:
			case <-ctx.Done():
				ended = true
			case <-l.Context().Done():
				ended = true
			}
			c.unwait()
			if !ended {
				continue
			}
			err = c.why(ctx, l)
			l.Close()
			return nil, err
		}
		// The request pool is the Default pool and c.bg never ends, so Submit accepts; running a declined job inline
		// would keep every ownership rule and only lose the caller's early return.
		if !c.requests.Submit(c.bg, func() { c.request(w) }) {
			c.request(w)
		}
		select {
		case <-w.ready:
		case <-ctx.Done():
		case <-l.Context().Done():
		}
		return c.leave(ctx, w)
	}
}

// join counts one of c's waiting reads and places a covering seat for l in the fill of key, creating that fill as a
// new generation if none is in progress, and counts one work for the seat's request job, which the caller must then
// submit; that job returns the waiting read. If key's fill was abandoned, join instead returns its joined channel, so
// that the caller waits for its I/O to join before it looks again, and the caller returns the waiting read with
// [Cache.unwait] once that wait ends. It refuses a closed c with a permanent PreconditionFailed error and, while c
// already counts its waiter bound of waiting reads, fails with a retryable resource ResourceExhausted error that
// carries warning-level log metadata; neither changes anything.
func (c *Cache) join(ctx context.Context, key model.ObjectKey, l lease) (*seat, <-chan struct{}, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, nil, closedCache(ctx)
	}
	if c.waiting >= c.waiters {
		cause := fmt.Errorf("cache already has its limit of %d waiting reads", c.waiters)
		return nil, nil, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, cause, errors.WithLogLevel(errors.LevelWarn))
	}
	c.waiting++
	f := c.fills[key]
	if f != nil && f.abandoned {
		return nil, f.joined, nil
	}
	if f == nil {
		c.gen++
		fctx, cancel := context.WithCancelCause(c.ctx)
		tctx, stop := context.WithTimeout(fctx, c.timeout)
		f = &fill{key: key, gen: c.gen, ctx: tctx, cancel: cancel, stop: stop, joined: make(chan struct{})}
		c.fills[key] = f
	}
	w := &seat{fill: f, lease: l, ready: make(chan struct{}), covering: true}
	f.seats = append(f.seats, w)
	f.pending++
	c.work.add(1)
	return w, nil, nil
}

// unwait returns one waiting read that [Cache.join] counted, for a caller that waited for an abandoned fill or for a
// request job that has settled.
func (c *Cache) unwait() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.waiting--
}

// request is the job of seat w on c's request pool. It joins the fill's one production through c's Flight under the
// fill's generation and then settles w's result. It holds one of c's waiting reads and one count of c's work until
// settle has released everything that it owned.
func (c *Cache) request(w *seat) {
	defer c.work.done()
	f := w.fill
	out, _, _ := c.flight.Do(c.bg, flightKey{key: f.key, gen: f.gen}, func() (*outcome, error) { return c.produce(f), nil })
	c.settle(w, out)
}

// produce returns f's outcome, running its I/O at most once: a fill that has finished returns its recorded outcome, as
// a request job that reaches the Flight after the generation's call has returned sees it. Otherwise it runs
// [Cache.run] as one job of c's producer pool under f's context, joins that job and records the outcome with
// [Cache.finish]. A job that the producer pool declines, because f's context ended while it waited for a slot, or
// whose I/O failed because f's context ended, fails with the reason that [Cache.stopped] gives. The producer
// duration includes the pool wait but not lease release or delivery, and is not recorded on outcome reuse.
func (c *Cache) produce(f *fill) *outcome {
	c.mu.Lock()
	out := f.out
	c.mu.Unlock()
	if out != nil {
		return out
	}
	start := time.Now()
	g := c.producers.Group()
	g.Go(f.ctx, func(ctx context.Context) error {
		e, err := c.run(ctx, f.key)
		out = &outcome{entry: e, err: err}
		return nil
	})
	_ = g.Wait(c.bg)
	elapsed := time.Since(start)
	switch {
	case out == nil:
		out = &outcome{err: c.stopped(f)}
	case out.err != nil && f.ctx.Err() != nil && (errors.Is(out.err, context.Canceled) || errors.Is(out.err, context.DeadlineExceeded)):
		out.err = errors.Join(c.stopped(f), out.err)
	}
	c.finish(f, out)
	result := fillOK
	if out.err != nil {
		result = fillError
	}
	c.fillDuration.Record(c.bg, elapsed.Seconds(), result)
	return out
}

// run returns the entry of key with one delivery pin: one already resident in c's index, or one that [Cache.load]
// reads from c's Blob store and installs.
func (c *Cache) run(ctx context.Context, key model.ObjectKey) (*entry, error) {
	e, err := c.idx.pin(ctx, key)
	if err != nil || e != nil {
		return e, err
	}
	return c.load(ctx, key)
}

// stopped returns why f's context ended: its classified cause, such as the closed cache's or the lost covering lease's
// error, unchanged; for its fetch timeout a retryable resource TemporaryUnavailable error with warning-level log
// metadata; and otherwise a Canceled or DeadlineExceeded request error.
func (c *Cache) stopped(f *fill) error {
	cause := context.Cause(f.ctx)
	if _, ok := errors.AsType[errors.Error](cause); ok {
		return cause
	}
	switch {
	case cause == nil:
		return errors.E(c.bg, errors.CatInternal, errors.TypeInternal, errors.New("cache fill stopped while its context was live"))
	case errors.Is(cause, context.DeadlineExceeded):
		cause = fmt.Errorf("cache fill of %s exceeded its fetch timeout: %w", f.key.Location(), cause)
		return errors.E(c.bg, errors.CatResource, errors.TypeTemporaryUnavailable, cause, errors.WithLogLevel(errors.LevelWarn))
	}
	return contextError(c.bg, cause)
}

// finish records out as f's outcome once its I/O has joined: it removes f from c's fills, so that the next read of
// key starts a new generation, ends every seat's coverage, releases f's context and wakes every caller waiting for f
// to join. Only then does it close the leases that departed callers left retained, so a read root's Close that waits
// for one of them cannot release its registration while f's I/O, including its Blob body's Close, still runs. It
// records one histogram observation for the entire generation after releasing those leases, even if the fill failed.
func (c *Cache) finish(f *fill, out *outcome) {
	c.mu.Lock()
	f.out = out
	if c.fills[f.key] == f {
		delete(c.fills, f.key)
	}
	for _, w := range f.seats {
		w.covering = false
	}
	retained := f.retained
	f.retained = nil
	c.mu.Unlock()
	f.stop()
	f.cancel(nil)
	close(f.joined)
	for _, l := range retained {
		l.Close()
	}
	c.fillReaders.Record(c.bg, int64(len(f.seats)))
}

// settle hands w its share of out: a new handle of out's entry through c's handle budget, unless w's caller has left,
// or out's error. A handle made for a caller that left meanwhile is closed. The last seat of the fill to settle then
// releases the entry's delivery pin, and only after that does settle return w's waiting read, so an entry never holds
// more delivery pins than c has waiting reads. Cleanup failures stay pending, owned by c's index, and are logged.
func (c *Cache) settle(w *seat, out *outcome) {
	f := w.fill
	c.mu.Lock()
	gone := w.gone
	c.mu.Unlock()
	var h Handle
	err := out.err
	if err == nil && !gone {
		h, err = c.idx.budget.share(c.bg, out.entry)
	}
	c.mu.Lock()
	f.pending--
	last := f.pending == 0
	if !w.gone {
		w.h, w.err, w.settled = h, err, true
		h = nil
		close(w.ready)
	}
	c.mu.Unlock()
	if h != nil {
		if err := h.Close(); err != nil {
			context.Log(c.bg).Warn("cache cleanup after a departed read stays pending", "location", f.key.Location(), "error", err)
		}
	}
	if last && out.entry != nil {
		if err := out.entry.release(c.bg, true); err != nil {
			context.Log(c.bg).Warn("cache cleanup after a delivery stays pending", "location", f.key.Location(), "error", err)
		}
	}
	c.unwait()
}

// leave ends w's wait. A settled seat takes its result: an error closes w's lease and is returned, and a handle is
// delivered through [Cache.deliver]. Otherwise the caller leaves with the reason that [Cache.why] gives, and its lease
// is closed at once unless it still covers the fill's I/O while no other seat's covering lease is live: that lease is
// retained until the fill's I/O has joined, and the fill, now abandoned, is canceled. A lease is therefore handed off
// only to a seat that already holds a live lease of the same key, and the first caller to leave never cancels a fill
// that another live lease still covers. Only a handoff or the first abandonment counts as a coverage change.
func (c *Cache) leave(ctx context.Context, w *seat) (Handle, error) {
	var why error
	select {
	case <-w.ready:
	default:
		why = c.why(ctx, w.lease)
	}
	f := w.fill
	c.mu.Lock()
	if w.settled {
		h, err := w.h, w.err
		w.h, w.gone = nil, true
		c.mu.Unlock()
		if err != nil {
			w.lease.Close()
			return nil, err
		}
		return c.deliver(ctx, h, w.lease)
	}
	w.gone = true
	var drop lease
	var handoff, abandon bool
	switch {
	case !w.covering:
		drop = w.lease
	case c.covered(f, w):
		handoff = true
		drop = w.lease
	default:
		f.retained = append(f.retained, w.lease)
		abandon = !f.abandoned
		f.abandoned = true
	}
	w.covering = false
	c.mu.Unlock()
	if abandon {
		f.cancel(lostCover(c.bg))
	}
	if drop != nil {
		drop.Close()
	}
	if abandon {
		c.coverChanges.Add(c.bg, 1, abandonLabel)
	} else if handoff {
		c.coverChanges.Add(c.bg, 1, handoffLabel)
	}
	return nil, why
}

// covered reports whether a seat of f other than w still holds a covering lease that is live. The caller holds c.mu;
// Live takes only the lease's own locks.
func (c *Cache) covered(f *fill, w *seat) bool {
	for _, o := range f.seats {
		if o != w && o.covering && o.lease.Live() {
			return true
		}
	}
	return false
}

// why returns the reason a caller of c that holds l stops waiting: a permanent PreconditionFailed error once c is
// closing, a Canceled or DeadlineExceeded request error once ctx has ended, l's own failure once it no longer protects
// its object and otherwise a retryable resource TemporaryUnavailable error with warning-level log metadata.
func (c *Cache) why(ctx context.Context, l lease) error {
	switch {
	case c.ctx.Err() != nil:
		return closedCache(ctx)
	case ctx.Err() != nil:
		return contextError(ctx, ctx.Err())
	}
	if err := l.Check(ctx); err != nil {
		return err
	}
	cause := errors.New("cache read lease ended before its object was delivered")
	return errors.E(ctx, errors.CatResource, errors.TypeTemporaryUnavailable, cause, errors.WithLogLevel(errors.LevelWarn))
}

// deliver returns the handle that a caller receives for h, a handle of the entry of l's object: it requires that ctx
// has not ended and l is still live, and that the entry's verified length is the length that l recorded, unless that
// is unknown. A mismatch fails with a permanent storage ObjectUnavailable error. Every failure closes h and l and
// returns h's Close failure, if any, joined after its reason.
func (c *Cache) deliver(ctx context.Context, h Handle, l lease) (Handle, error) {
	var err error
	if ctx.Err() != nil {
		err = c.why(ctx, l)
	} else {
		err = l.Check(ctx)
	}
	if want := l.Object().Size; err == nil && want != 0 && want != h.Size() {
		cause := fmt.Errorf("cache object %s holds %d bytes, its read root recorded %d", l.Object().Location, h.Size(), want)
		err = unavailable(ctx, cause, true)
	}
	if err != nil {
		if cerr := h.Close(); cerr != nil {
			err = joinPending(err, []error{cerr})
		}
		l.Close()
		return nil, err
	}
	return &held{inner: h, lease: l}, nil
}

// lostCover is the retryable error of a fill that lost every live covering lease while callers still depended on it.
func lostCover(ctx context.Context) error {
	cause := errors.New("cache fill lost every live read lease that covered it")
	return errors.E(ctx, errors.CatResource, errors.TypeTemporaryUnavailable, cause, errors.WithLogLevel(errors.LevelWarn))
}

// held is the [Handle] that [Cache.Get] returns: a handle of a verified entry together with the lease under which the
// caller received it. Each read checks the lease before and after it reads, so no read succeeds once the lease has
// stopped protecting the object. Reads and Closes run one at a time. Its first Close closes the lease, after which
// the lease's read root may release its registration. Its methods are safe for concurrent use; it must not be copied.
type held struct {
	// inner is the handle of the entry, acquired through the cache's handle budget.
	inner Handle
	// lease is the caller's lease, which the held handle owns.
	lease lease

	// mu guards closed and holds reads and Closes one at a time.
	mu sync.Mutex
	// closed reports that a Close has closed the lease.
	closed bool
}

// Reader returns an [io.ReaderAt] of h's bytes. Each ReadAt returns a permanent InvalidArgument error once h is
// closed and the lease's failure once it no longer protects the object, before or after the read; a read that fails
// that check afterwards zeroes the bytes it read and returns none of them. Otherwise it reads as the entry's handle
// does, ending exactly with [io.EOF] at the end of the bytes.
func (h *held) Reader() io.ReaderAt {
	return heldReader{h: h}
}

// Size returns the verified length, in bytes, of h's bytes. It stays available after Close and grants no permission
// to read.
func (h *held) Size() int64 {
	return h.inner.Size()
}

// Close closes the entry's handle and, the first time, the lease, and returns the entry handle's Close error
// unchanged: a failed cleanup stays pending, owned by the cache's index, and a later Close retries it. It waits for a
// read of h in progress.
func (h *held) Close() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	err := h.inner.Close()
	if !h.closed {
		h.closed = true
		h.lease.Close()
	}
	return err
}

// heldReader is the [io.ReaderAt] that [held.Reader] returns.
type heldReader struct {
	// h is the held handle that the reader reads.
	h *held
}

// ReadAt reads len(p) bytes from byte offset off into p, as [held.Reader] describes.
func (r heldReader) ReadAt(p []byte, off int64) (int, error) {
	h := r.h
	h.mu.Lock()
	defer h.mu.Unlock()
	ctx := context.Background()
	if h.closed {
		return 0, errors.ErrInvalidArgument(ctx, errors.New("cache read through a closed handle"))
	}
	if err := h.lease.Check(ctx); err != nil {
		return 0, err
	}
	n, err := h.inner.Reader().ReadAt(p, off)
	if cerr := h.lease.Check(ctx); cerr != nil {
		clear(p[:n])
		return 0, cerr
	}
	return n, err
}
