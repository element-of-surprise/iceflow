// Package cache provides a bounded local cache of verified immutable Blob objects. It is never authoritative storage.
//
// A [Cache] holds each object under its complete [model.ObjectKey], its literal location and expected SHA-256, and
// serves bytes only after it has verified their exact length, their exact end and their digest. Entries live in memory
// first. When [Args.DiskBytes] is positive, an object that does not fit the memory left spills to a file of one
// private staging Scope that the cache creates; each file's ceiling is charged both to the cache's own disk limit and
// to the disposable-disk Ledger that composition shares through [Args.Ledger]. With DiskBytes zero the cache performs
// no file system operation at all.
//
// Every [Cache.Get], hit or miss, is admitted afresh through the caller's [catalog.ReadRoot]: its
// [catalog.ReadRoot.Borrow] authenticates the caller's fresh credential, checks the current grants and durably renews
// the root's registration, and the cache delivers bytes only while the resulting borrow is live. The cache owns that
// borrow until the [Handle] it delivered is closed, and each read of the Handle checks it, so a hit never grants access
// that the catalog does not grant now. While a miss reads the object from Blob storage, the borrows of the reads that
// wait for it cover that I/O: a reader that leaves gives up its borrow at once only if another waiting reader's
// already-admitted live borrow of the same object still covers the I/O, and the last covering borrow is otherwise kept
// until the I/O, including the Blob body's Close, has joined. A root's Close, which waits for its borrows, therefore
// cannot release a registration while the cache still reads under it.
//
// [Cache.Publish] warms the cache from bytes that its caller has already uploaded and confirmed. It writes nothing
// durable, decides no transaction outcome and grants no read authority.
//
// The cache bounds its entries, its open handles, its concurrent fill I/O, its waiting reads and its memory and disk
// bytes separately. It replaces entries first in, first out. A failed local cleanup stays charged and owned by the
// cache until a retry by [Cache.Evict] or [Cache.Close] succeeds. The cache bounds no other owner's disk use, the
// shared Ledger only accounts for declared bytes, and no physical file system quota is enforced.
package cache

import (
	"fmt"
	"io"
	"math"
	"time"

	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/disk"
	"github.com/element-of-surprise/iceflow/service/internal/required"
	"github.com/element-of-surprise/iceflow/service/internal/staging"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/concurrency/worker"
	"go.opentelemetry.io/otel/metric"
)

// Args holds the required inputs of [New]. Counts are counts, not bytes or workers, and byte limits count the logical
// bytes of object payloads and scratch buffers, not allocator or file system overhead.
type Args struct {
	// Store is the Blob store from which the cache reads a miss. A nil or typed-nil store is invalid.
	Store blob.Store
	// Directory is the absolute path of an existing trusted directory in which the cache creates its one private
	// staging directory when DiskBytes is positive, as [staging.ScopeArgs] requires of its Parent. It is unused when
	// DiskBytes is zero.
	Directory string
	// MemoryBytes is the most memory bytes that the cache charges at once: the scratch buffer and payload of each fill
	// and publish in progress and the bytes of each memory entry, resident or retired, until its release. It must be
	// positive. Each fill's scratch buffer holds the smaller of 32 KiB and a quarter of MemoryBytes, but at least one
	// byte, and an object is held in memory only if it fits MemoryBytes beside one scratch buffer. A spilled object's
	// seal reads its file back only into that charged scratch buffer, whose charge lasts until the seal has returned.
	MemoryBytes int64
	// DiskBytes is the most bytes that the cache's spill files reserve at once, whether resident, pinned by an open
	// handle or awaiting a cleanup retry. It must not be negative, and zero disables the disk tier and every file
	// system operation.
	DiskBytes int64
	// Entries is the most entries that the cache owns at once: resident ones, retired ones whose cleanup it has not
	// yet observed and the places of fills and publishes in progress. It bounds a count of objects, independently of
	// Handles, and must be positive.
	Entries int
	// Handles is the most open handles that the cache's hits and deliveries hold at once. It must be positive.
	Handles int
	// Flights is the most fills whose Blob I/O runs at once. Reads that wait for a fill park outside this bound. It
	// must be positive.
	Flights int
	// Waiters is the most reads that wait for fills at once, counting a read that left until the fill it joined has
	// settled. It must be positive, and Handles plus Waiters must fit an int.
	Waiters int
	// FetchTimeout bounds the Blob I/O of each fill. It must be positive.
	FetchTimeout time.Duration
	// Ledger is the disposable-disk account, which composition shares with the instance's other disposable-storage
	// owners, that the ceiling of every spill file is charged to. It must not be the zero Ledger when DiskBytes is
	// positive and is unused otherwise.
	Ledger disk.Ledger
}

// validate returns a plain error that describes the first invalid field of a, or nil. [staging.NewScope] validates
// Directory when the disk tier is enabled.
func (a Args) validate() error {
	switch {
	case required.Missing(a.Store):
		return errors.New("cache Blob store is nil")
	case a.MemoryBytes <= 0:
		return fmt.Errorf("cache memory limit of %d bytes is not positive", a.MemoryBytes)
	case a.DiskBytes < 0:
		return fmt.Errorf("cache disk limit of %d bytes is negative", a.DiskBytes)
	case a.Entries <= 0:
		return fmt.Errorf("cache entry limit of %d is not positive", a.Entries)
	case a.Handles <= 0:
		return fmt.Errorf("cache handle limit of %d is not positive", a.Handles)
	case a.Flights <= 0:
		return fmt.Errorf("cache fill limit of %d is not positive", a.Flights)
	case a.Waiters <= 0:
		return fmt.Errorf("cache waiter limit of %d is not positive", a.Waiters)
	case a.Handles > math.MaxInt-a.Waiters:
		return fmt.Errorf("cache handle limit of %d and waiter limit of %d overflow an int", a.Handles, a.Waiters)
	case a.FetchTimeout <= 0:
		return fmt.Errorf("cache fetch timeout of %v is not positive", a.FetchTimeout)
	case a.DiskBytes > 0 && a.Ledger == (disk.Ledger{}):
		return errors.New("cache disk tier is charged to the zero disk Ledger")
	}
	return nil
}

// GetArgs holds the required inputs of [Cache.Get].
type GetArgs struct {
	// Key is the complete identity of the object: its literal location, which is never normalized, and its expected
	// SHA-256. Its location must not be empty.
	Key model.ObjectKey
	// Root is the caller's read root, whose captured closure must hold Key. It must not be nil. Get borrows from it
	// and never closes it.
	Root *catalog.ReadRoot
	// Credential is the caller's fresh credential, which Root authenticates as its principal for this Get only. The
	// cache does not retain it.
	Credential auth.Credential
}

// validate returns a plain error that describes the first invalid field of a, or nil. The root checks the
// credential.
func (a GetArgs) validate() error {
	switch {
	case a.Key.Location() == "":
		return errors.New("cache read of a key without a location")
	case a.Root == nil:
		return errors.New("cache read without a read root")
	}
	return nil
}

// PublishArgs holds the required inputs of [Cache.Publish].
type PublishArgs struct {
	// Object is the confirmed reference of the uploaded object: its literal location, its SHA-256 and its exact length.
	// Its location must not be empty and its length must not be negative.
	Object model.ObjectRef
	// Source reads the object's bytes. A nil or typed-nil reader is invalid. The reader must return promptly once
	// its context ends. The caller owns it, and Publish never closes it.
	Source blob.Reader
}

// validate returns a plain error that describes the first invalid field of a, or nil.
func (a PublishArgs) validate() error {
	switch {
	case a.Object.Location == "":
		return errors.New("cache publish of an object without a location")
	case a.Object.Size < 0:
		return fmt.Errorf("cache publish of an object of %d bytes", a.Object.Size)
	case required.Missing(a.Source):
		return errors.New("cache publish without a source")
	}
	return nil
}

// Handle is an open, read-only view of a cached object's verified bytes. It owns its pin of the cache's entry, and
// for a [Cache.Get] the caller's read borrow, independently of the cancellation of the call that returned it, so its
// holder must Close it. Its methods are safe for concurrent use.
type Handle interface {
	// Reader returns an [io.ReaderAt] of the bytes. Each read that reaches their end returns exactly [io.EOF] with the
	// bytes read before it, and every read fails once the handle is closed or, for a Get, once its borrow no longer
	// protects the object.
	Reader() io.ReaderAt
	// Size returns the verified length of the bytes. It stays available after Close and grants no permission to read.
	Size() int64
	// Close releases the handle the first time; a later Close releases nothing more. It returns the failure of a
	// local cleanup that the release made, which stays pending, owned by the cache, and which a later Close retries.
	Close() error
}

// Cache is a bounded local cache of verified immutable Blob objects, as the package documentation describes. Make
// one with [New] and close it with [Cache.Close]. Its methods are safe for concurrent use; it must not be copied, and
// every method of a nil or zero Cache fails with a permanent InvalidArgument error.
//
// Locks are always taken in one order: the cache's mu, then the outstanding-work tracker's or a lease's own locks.
// The cache never holds mu across Blob or file I/O, a wait, a join, an index or entry operation or a lease's Close.
type Cache struct {
	// lookups counts the first hit or miss after borrow admission, not deliveries or backend requests.
	lookups metric.Int64Counter
	// installs counts newly resident verified entries by their source, not attempts or duplicate fills.
	installs metric.Int64Counter
	// installedBytes counts the logical payload bytes first made resident on each tier, not current usage.
	installedBytes metric.Int64Counter
	// coverChanges counts handoffs to live readers and first abandonment of an in-progress fill.
	coverChanges metric.Int64Counter
	// fillReaders records the number of admitted readers per finished fill generation, including departed readers.
	fillReaders metric.Int64Histogram
	// fillDuration measures producer pool wait and execution once per fill generation, not handle delivery.
	fillDuration metric.Float64Histogram
	// store is the Blob store that fills read.
	store blob.Store
	// timeout bounds the Blob I/O of each fill.
	timeout time.Duration
	// waiters is the most waiting reads at once.
	waiters int
	// pins is the pin limit of each entry: every open handle and one delivery pin of each fill that a waiting read
	// joined, so Handles plus Waiters.
	pins int
	// scratch is the length of each load's scratch buffer, which is charged to mem.
	scratch int64
	// entries is the index's entry limit, which also bounds relief rounds and the staging Scope's files.
	entries int
	// idx owns the cache's entries and its handle budget.
	idx *index
	// mem is the account of memory payload and scratch bytes.
	mem *memory
	// spill is the disk tier, or nil when DiskBytes is zero.
	spill *spill
	// flight coalesces the request jobs of each fill generation onto that generation's one production.
	flight sync.Flight[flightKey, *outcome]
	// producers is the Limited pool, of Flights slots, that runs fill I/O.
	producers *worker.Pool
	// requests is the Default pool on which request jobs and cancellation watchers park, outside producers' bound.
	requests *worker.Pool
	// ctx is the cache's own context, without the cancellation of New's context, canceled by cancel once Close
	// starts; every fill's context derives from it.
	ctx context.Context
	// cancel cancels ctx with the cause that Close gives.
	cancel context.CancelCauseFunc
	// bg is a view of ctx without its cancellation, for bookkeeping, cleanups and joins that must outlast Close's
	// start.
	bg context.Context
	// work counts the outstanding work that Close joins.
	work tracker

	// mu guards the fields below.
	mu sync.Mutex
	// closed reports that Close has started; no call or fill is admitted after it.
	closed bool
	// shut reports that a Close has completed every cleanup.
	shut bool
	// gen is the generation of the latest fill.
	gen uint64
	// fills maps the key of each fill in progress to it.
	fills map[model.ObjectKey]*fill
	// waiting counts the waiting reads: each is held by a request job until it has settled, or by a caller that waits
	// for an abandoned fill to join.
	waiting int
}

// New returns an open, empty [Cache] bounded by args. It creates the private staging Scope of the disk tier when
// args.DiskBytes is positive and otherwise touches no file system. The cache keeps the values of ctx but not its
// cancellation; its parked jobs run on the Default pool of ctx's worker pool, and its fill I/O on a Limited pool of
// args.Flights slots derived from it.
//
// Invalid [Args] fail with a permanent InvalidArgument error and a done ctx with a Canceled or DeadlineExceeded request
// error that keeps ctx's error as its cause, both before anything is created. New registers cache instruments with
// ctx's meter provider before allocating storage; an instrument error returns Internal. A staging Scope failure
// is returned as [staging.NewScope] classified it. Every error returns a nil Cache. The caller owns the returned
// cache and must close it with [Cache.Close].
func New(ctx context.Context, args Args) (*Cache, error) {
	if err := args.validate(); err != nil {
		return nil, errors.ErrInvalidArgument(ctx, err)
	}
	if err := ctx.Err(); err != nil {
		return nil, contextError(ctx, err)
	}
	lookups, err := context.Meter(ctx).Int64Counter("iceflow.cache.lookups", metric.WithUnit("{lookup}"),
		metric.WithDescription("First cache index hit or miss per admitted read"))
	if err != nil {
		return nil, errors.E(ctx, errors.CatInternal, errors.TypeInternal, fmt.Errorf("creating cache lookup counter: %w", err))
	}
	installs, err := context.Meter(ctx).Int64Counter("iceflow.cache.installs", metric.WithUnit("{entry}"),
		metric.WithDescription("Verified entries newly installed by a read or post-upload publish"))
	if err != nil {
		return nil, errors.E(ctx, errors.CatInternal, errors.TypeInternal, fmt.Errorf("creating cache install counter: %w", err))
	}
	installedBytes, err := context.Meter(ctx).Int64Counter("iceflow.cache.installed_bytes", metric.WithUnit("By"),
		metric.WithDescription("Verified payload bytes newly installed by cache tier"))
	if err != nil {
		return nil, errors.E(ctx, errors.CatInternal, errors.TypeInternal, fmt.Errorf("creating cache installed byte counter: %w", err))
	}
	coverChanges, err := context.Meter(ctx).Int64Counter("iceflow.cache.fill.cover_changes", metric.WithUnit("{change}"),
		metric.WithDescription("Changes of read coverage caused by departures from an in-progress fill"))
	if err != nil {
		return nil, errors.E(ctx, errors.CatInternal, errors.TypeInternal, fmt.Errorf("creating cache coverage counter: %w", err))
	}
	fillReaders, err := context.Meter(ctx).Int64Histogram("iceflow.cache.fill.readers", metric.WithUnit("{reader}"),
		metric.WithDescription("Admitted readers per finished fill generation"), metric.WithExplicitBucketBoundaries(1, 2, 4, 8, 16, 32, 64))
	if err != nil {
		return nil, errors.E(ctx, errors.CatInternal, errors.TypeInternal, fmt.Errorf("creating cache fill histogram: %w", err))
	}
	fillDuration, err := context.Meter(ctx).Float64Histogram("iceflow.cache.fill.duration", metric.WithUnit("s"),
		metric.WithDescription("Producer pool wait and execution time per fill generation"),
		metric.WithExplicitBucketBoundaries(.001, .005, .01, .05, .1, .5, 1, 5, 10, 30))
	if err != nil {
		return nil, errors.E(ctx, errors.CatInternal, errors.TypeInternal, fmt.Errorf("creating cache fill duration histogram: %w", err))
	}
	idx, err := newIndex(ctx, indexArgs{Entries: args.Entries, Handles: args.Handles})
	if err != nil {
		return nil, err
	}
	var sp *spill
	if args.DiskBytes > 0 {
		scope, err := staging.NewScope(ctx, staging.ScopeArgs{Parent: args.Directory, Ledger: args.Ledger, MaxFiles: args.Entries})
		if err != nil {
			return nil, err
		}
		sp = &spill{scope: scope, limit: args.DiskBytes}
	}
	pool := context.Pool(ctx).Default()
	cctx, cancel := context.WithCancelCause(context.WithoutCancel(ctx))
	return &Cache{
		lookups:        lookups,
		installs:       installs,
		installedBytes: installedBytes,
		coverChanges:   coverChanges,
		fillReaders:    fillReaders,
		fillDuration:   fillDuration,
		store:          args.Store,
		timeout:        args.FetchTimeout,
		waiters:        args.Waiters,
		pins:           args.Handles + args.Waiters,
		scratch:        min(int64(fetchChunk), max(1, args.MemoryBytes/4)),
		entries:        args.Entries,
		idx:            idx,
		mem:            &memory{limit: args.MemoryBytes},
		spill:          sp,
		producers:      pool.Limited(ctx, "", args.Flights),
		requests:       pool,
		ctx:            cctx,
		cancel:         cancel,
		bg:             context.WithoutCancel(cctx),
		fills:          map[model.ObjectKey]*fill{},
	}, nil
}

// Get returns an open [Handle] to the verified bytes of args.Key's object under a fresh admission through args.Root.
//
// Every Get, hit or miss, first borrows args.Key from args.Root with [catalog.ReadRoot.Borrow], which authenticates
// args.Credential as the root's principal, checks the current grants and durably renews the root's registration, and
// whose failure Get returns as Borrow classified it. A hit is then delivered at once. A miss joins the one fill of the
// key in progress, or starts one, and waits for it, its own context's end, its borrow's end or the cache's Close: the
// fill makes one Blob Get of the key's location and verifies the body's exact length, its exact end and its SHA-256
// before the entry becomes visible. A caller that stops waiting leaves the fill to the borrows of the other waiting
// reads, or, if none of them is live, cancels the fill and leaves its borrow to the cache until the fill's I/O joins.
// Its departure never cancels a fill that another live borrow covers.
//
// The handle is delivered only while ctx has not ended, the borrow is live and the entry's verified length is the
// length the root's closure recorded, unless that is unknown; a length mismatch is a permanent storage
// ObjectUnavailable error. The handle owns the borrow, checks it before and after each read and closes it on its first
// Close. Its reads and Closes run one at a time, and its Size stays available after Close.
//
// A nil or zero cache and invalid [GetArgs] fail with a permanent InvalidArgument error, a closed cache with a
// permanent PreconditionFailed error, a cache that already counts its Waiters waiting reads, or whose handles or entry
// pins are exhausted, with a retryable resource ResourceExhausted error, and a fill that exceeded the fetch timeout or
// lost every live covering borrow with a retryable resource TemporaryUnavailable error. A ctx that ends first is a
// Canceled or DeadlineExceeded request error and a borrow that stopped protecting the object fails with its own
// error. Fill failures are classified as the leaf fetch's are. Every error returns the nil Handle, and the cache keeps
// any work, borrow and local resources that it still owes until they have joined or been cleaned up.
func (c *Cache) Get(ctx context.Context, args GetArgs) (Handle, error) {
	if c == nil || c.idx == nil {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("cache read of a cache that New did not return"))
	}
	if err := args.validate(); err != nil {
		return nil, errors.ErrInvalidArgument(ctx, err)
	}
	return c.serve(ctx, args.Key, func(ctx context.Context) (lease, error) {
		b, err := args.Root.Borrow(ctx, args.Key, args.Credential)
		if err != nil {
			return nil, err
		}
		return b, nil
	})
}

// LocationArgs selects an exact reference from the admitted closure, for an Iceberg edge that carries a location
// but no digest. Neither the location nor the caller's expectation about its role authorizes a read.
type LocationArgs struct {
	// Root is the caller-owned protected closure, never closed by the cache.
	Root *catalog.ReadRoot
	// Credential is authenticated afresh, including on hits.
	Credential auth.Credential
	// Location is the literal name to resolve, without normalization.
	Location string
	// Role must match the unique captured object at Location.
	Role catalog.ObjectRole
	// MaxBytes is an inclusive, positive ceiling on the object's captured length. Unknown lengths are refused.
	MaxBytes int64
}

// validate rejects an incomplete location read before touching the cache or catalog.
func (a LocationArgs) validate() error {
	if a.Root == nil || a.Location == "" || a.MaxBytes <= 0 || a.Role <= catalog.RoleUnknown || a.Role > catalog.RoleIndexRun {
		return errors.New("incomplete closure location read")
	}
	return nil
}

// GetLocation gets the one captured object of the requested role and literal location. It borrows through
// [catalog.ReadRoot.BorrowLocation] before even checking the cache index and refuses an unknown or excessive length
// before starting a fill. Otherwise it shares the same complete digest-bearing key, fill and handle semantics as
// [Cache.Get]. All failures release or hand off the borrow under the same rules; it never falls back to a path read.
func (c *Cache) GetLocation(ctx context.Context, a LocationArgs) (Handle, error) {
	if c == nil || c.idx == nil {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("location read of uninitialized cache"))
	}
	if err := a.validate(); err != nil {
		return nil, errors.ErrInvalidArgument(ctx, err)
	}
	return c.whileOpen(ctx, func(ctx context.Context) (Handle, error) {
		b, err := a.Root.BorrowLocation(ctx, a.Location, a.Role, a.Credential)
		if err != nil {
			return nil, err
		}
		ref := b.Object()
		if ref.Size <= 0 || ref.Size > a.MaxBytes {
			b.Close()
			return nil, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.New("captured length unknown or above read limit"))
		}
		return c.get(ctx, model.NewObjectKey(ref.Location, ref.Digest), b)
	})
}

// serve is the body of [Cache.Get] for a valid key, whose lease borrow makes under the call's context once c has
// admitted the call: it counts the call as work that Close joins, binds ctx to c's Close, and then serves key under
// the lease that borrow returns through [Cache.get]. A borrow failure is returned as it was classified, and every
// error passes through [Cache.interrupted], which classifies a cancellation that c's Close caused as the closed
// cache's.
func (c *Cache) serve(ctx context.Context, key model.ObjectKey, borrow func(ctx context.Context) (lease, error)) (Handle, error) {
	return c.whileOpen(ctx, func(ctx context.Context) (Handle, error) {
		l, err := borrow(ctx)
		if err != nil {
			return nil, err
		}
		return c.get(ctx, key, l)
	})
}

// whileOpen admits one cache read through shutdown, binds its context to Close, and joins it before cleanup.
func (c *Cache) whileOpen(ctx context.Context, read func(context.Context) (Handle, error)) (Handle, error) {
	if err := c.enter(ctx); err != nil {
		return nil, err
	}
	defer c.work.done()
	bctx, stop := c.bind(ctx)
	defer stop()
	h, err := read(bctx)
	if err != nil {
		return nil, c.interrupted(ctx, err)
	}
	return h, nil
}

// Publish warms the cache with args.Object's bytes, which it reads from args.Source, after the caller has confirmed
// that the immutable object at args.Object.Location holds exactly those bytes, by its own confirmed upload or by
// verifying an identical object. It is a cache operation only: it writes nothing durable, decides no transaction
// outcome and grants no read authority, since every [Cache.Get] of the object still needs its own admission through a
// read root. Its error therefore never reverses or reclassifies a durable outcome that its caller observed.
//
// An object already resident under its exact key is left alone and Publish returns nil without reading. Otherwise
// Publish claims a place, charges memory first, or the disk tier if the object does not fit in memory, reads exactly
// args.Object.Size bytes and then exactly [io.EOF] through args.Source.ReadContext under ctx and verifies their SHA-256
// before the entry becomes visible. A source that yields other bytes, or more or fewer bytes, fails with a storage
// ObjectUnavailable error, and a failed source read is classified as [fetch] classifies a failed body read; each
// leaves nothing visible. A concurrent fill or publish of the same key may also have read it, and then only one entry
// stays resident. Publish never closes args.Source.
//
// A nil or zero cache and invalid [PublishArgs] fail with a permanent InvalidArgument error, a closed cache with a
// permanent PreconditionFailed error, an object that fits neither the memory nor the disk limit with a permanent
// request ResourceExhausted error, a cache whose entries, memory or disk are momentarily exhausted with a retryable
// resource ResourceExhausted error and a ctx that ends first with a Canceled or DeadlineExceeded request error. Every
// failure releases or retains for a later cleanup everything that Publish charged.
func (c *Cache) Publish(ctx context.Context, args PublishArgs) error {
	if c == nil || c.idx == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("cache publish to a cache that New did not return"))
	}
	if err := args.validate(); err != nil {
		return errors.ErrInvalidArgument(ctx, err)
	}
	if err := c.enter(ctx); err != nil {
		return err
	}
	defer c.work.done()
	bctx, stop := c.bind(ctx)
	defer stop()
	if err := c.publish(bctx, args); err != nil {
		return c.interrupted(ctx, err)
	}
	return nil
}

// publish is the body of [Cache.Publish] for a valid args under a bound ctx.
func (c *Cache) publish(ctx context.Context, args PublishArgs) error {
	key := model.NewObjectKey(args.Object.Location, args.Object.Digest)
	resident, err := c.idx.holds(ctx, key)
	if err != nil || resident {
		return err
	}
	l, err := c.begin(ctx, key)
	if err != nil {
		return err
	}
	size := args.Object.Size
	if err := l.place(ctx, size); err != nil {
		l.abandon(c.bg)
		return err
	}
	read := func(p []byte) (int, error) { return args.Source.ReadContext(ctx, p) }
	if _, err := l.pour(ctx, "upload source", size, read); err != nil {
		l.abandon(c.bg)
		return err
	}
	_, err = l.complete(ctx, size, false)
	return err
}

// Evict retires the entry resident under key's exact location and digest, if there is one, and then retries the
// cleanup of every entry that the cache retired earlier. An entry that open handles pin keeps its bytes and charges
// until its last handle closes. Evict returns the failures of those cleanups, which stay pending, owned by the cache,
// for a later Evict or Close; a nil error shows that no attempt failed, not that nothing is pending.
//
// A nil or zero cache and a key without a location fail with a permanent InvalidArgument error, a closed cache with a
// permanent PreconditionFailed error and a done ctx with a Canceled or DeadlineExceeded request error, each before
// anything changes. The cleanups are synchronous local I/O that cancellation does not interrupt.
func (c *Cache) Evict(ctx context.Context, key model.ObjectKey) error {
	if c == nil || c.idx == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("cache eviction from a cache that New did not return"))
	}
	if key.Location() == "" {
		return errors.ErrInvalidArgument(ctx, errors.New("cache eviction of a key without a location"))
	}
	if err := c.enter(ctx); err != nil {
		return err
	}
	defer c.work.done()
	return errors.Join(c.idx.evict(ctx, key), c.idx.reap(ctx))
}

// Close closes the cache. It refuses every later call and cancels every call and fill in progress, then waits until
// all of them, including each fill's Blob I/O and body Close and every parked job, have joined; only then are the
// read borrows that fills kept closed. It then retires every entry and retries every pending cleanup, and once the
// cache owns no entry it closes the staging Scope of the disk tier. Close never closes a caller's read root.
//
// A wait that ctx ends returns a retryable Canceled or DeadlineExceeded request error. An entry that an open
// [Handle] still pins returns a retryable resource TemporaryUnavailable error, and a cleanup failure, including the
// Scope's, is returned as it was classified. Each leaves the cache closed with its remaining entries, charges and
// Scope kept, and a later Close continues. Once a Close has returned nil, every later Close returns nil. A nil or zero
// cache fails with a permanent InvalidArgument error.
func (c *Cache) Close(ctx context.Context) error {
	if c == nil || c.idx == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("close of a cache that New did not return"))
	}
	c.mu.Lock()
	if c.shut {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	c.mu.Unlock()
	c.cancel(closedCache(c.bg))
	if err := c.work.wait(ctx); err != nil {
		return err
	}
	if err := c.idx.close(c.bg); err != nil {
		return err
	}
	if c.spill != nil {
		if err := c.spill.scope.Close(c.bg); err != nil {
			return err
		}
	}
	c.mu.Lock()
	c.shut = true
	c.mu.Unlock()
	return nil
}

// enter admits one public call, which it counts as outstanding work that Close joins; the caller must then call
// c.work.done once it no longer touches c's state. It refuses a closed c with a permanent PreconditionFailed error and
// a done ctx with a Canceled or DeadlineExceeded request error that keeps ctx's error as its cause.
func (c *Cache) enter(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch {
	case c.closed:
		return closedCache(ctx)
	case ctx.Err() != nil:
		return contextError(ctx, ctx.Err())
	}
	c.work.add(1)
	return nil
}

// bind returns a context of ctx that is also canceled, with the closed cache's error as its cause, once c's Close
// starts, and the stop function that the caller must call before it returns: stop cancels that context and joins the
// watcher job that bind parks on c's request pool. The watcher touches nothing but the returned context.
func (c *Cache) bind(ctx context.Context) (context.Context, func()) {
	bctx, cancel := context.WithCancelCause(ctx)
	g := &sync.Group{Pool: c.requests}
	g.Go(c.bg, func(context.Context) error {
		select {
		case <-c.ctx.Done():
			cancel(context.Cause(c.ctx))
		case <-bctx.Done():
		}
		return nil
	})
	stop := func() {
		cancel(nil)
		_ = g.Wait(c.bg)
	}
	return bctx, stop
}

// interrupted returns err, unless c's Close has started and err is a cancellation that is not already permanent: such
// an err is joined after the closed cache's permanent PreconditionFailed error, which then classifies it.
func (c *Cache) interrupted(ctx context.Context, err error) error {
	if c.ctx.Err() != nil && errors.Is(err, context.Canceled) && !errors.Is(err, errors.ErrPermanent) {
		return errors.Join(closedCache(ctx), err)
	}
	return err
}

// closedCache is the permanent request PreconditionFailed error of a use of a cache whose Close has started.
func closedCache(ctx context.Context) error {
	return errors.E(ctx, errors.CatRequest, errors.TypePreconditionFailed, errors.Join(errors.New("cache is closed"), errors.ErrPermanent))
}
