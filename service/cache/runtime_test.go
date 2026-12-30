package cache

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/disk"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/values/sizes"
	"google.golang.org/grpc/metadata"
)

var (
	// rtLapsed is the cause of the failure of an rtLease whose protection a test ended.
	rtLapsed = errors.New("injected lapse of a read lease")
	// rtRefused is the cause of a borrow that a test refuses.
	rtRefused = errors.New("injected refusal of a read borrow")
)

// rtSignal sends a signal on ch if ch has room and drops it otherwise, so that a fixture never blocks on a signal.
func rtSignal(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

// rtGate holds a fixture's call until the test opens it. Opening is idempotent, and every gate opens at the latest
// when its test's cleanups run, so that no fixture call stays held after its test.
type rtGate struct {
	// ch is closed once the gate opens.
	ch chan struct{}
	// open opens the gate; later calls do nothing.
	open func()
}

// rtGateFor returns a closed gate that opens at the latest when t's cleanups run.
func rtGateFor(t *testing.T) *rtGate {
	ch := make(chan struct{})
	g := &rtGate{ch: ch, open: sync.OnceFunc(func() { close(ch) })}
	t.Cleanup(g.open)
	return g
}

// rtLoc returns the literal location of the test object named name.
func rtLoc(name string) string {
	return "az://account/container/data/" + name + ".parquet"
}

// rtObject is one object of an rtStore: the bytes that its bodies yield, the reference that Get reports for it and
// the gates and failure that its bodies inject. A test sets its fields before the object's first Get and never
// changes them after it.
type rtObject struct {
	// content is the bytes that the object's bodies yield.
	content []byte
	// ref is the reference that the store's Get reports.
	ref model.ObjectRef
	// read, unless nil, holds each body's first read until it opens or the Get's context ends.
	read *rtGate
	// close, unless nil, holds each body's Close until it opens, or for at most bound as a failsafe.
	close *rtGate
	// readErr, unless nil, is returned by every read of a body instead of any byte, after its first read's gate.
	readErr error
}

// rtObjAt returns an object at loc that holds content and whose reference records exactly content.
func rtObjAt(loc string, content []byte) *rtObject {
	return &rtObject{content: content, ref: model.ObjectRef{Location: loc, Digest: sha256.Sum256(content), Size: int64(len(content))}}
}

// rtKey returns the complete key of the object that ref names.
func rtKey(ref model.ObjectRef) model.ObjectKey {
	return model.NewObjectKey(ref.Location, ref.Digest)
}

// rtStore is a blob.Store of fixed objects whose Get returns bodies that report their gated reads and Closes and count
// their completed Closes. Only Get is implemented. Its methods are safe for concurrent use.
type rtStore struct {
	// Store is nil, so that every method but Get panics.
	blob.Store
	// objects maps the location of each object to it. It never changes once newRtStore returns.
	objects map[string]*rtObject
	// parked receives a signal, if it has room, each time a body's gated first read starts to wait.
	parked chan struct{}
	// closing receives a signal, if it has room, each time a body's gated Close starts to wait.
	closing chan struct{}

	// mu guards the fields below.
	mu sync.Mutex
	// gets counts the calls of Get.
	gets int
	// active counts the bodies that Get returned and whose Close has not completed.
	active int
	// peak is the most bodies that were active at once.
	peak int
	// closed counts the completed body Closes.
	closed int
}

// newRtStore returns a store of objs, keyed by the location of each one's reference.
func newRtStore(objs ...*rtObject) *rtStore {
	s := &rtStore{objects: map[string]*rtObject{}, parked: make(chan struct{}, 16), closing: make(chan struct{}, 16)}
	for _, o := range objs {
		s.objects[o.ref.Location] = o
	}
	return s
}

// Get counts its call and returns a body of the object at loc, read under ctx, with the object's reference, or a plain
// error if s holds no object at loc.
func (s *rtStore) Get(ctx context.Context, loc string) (blob.Object, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.gets++
	o, ok := s.objects[loc]
	if !ok {
		return blob.Object{}, fmt.Errorf("no object at %s", loc)
	}
	s.active++
	s.peak = max(s.peak, s.active)
	return blob.Object{Body: &rtBody{store: s, obj: o, ctx: ctx}, Ref: o.ref}, nil
}

// counts returns s's counts of Gets, of bodies whose Close has not completed, of the most bodies active at once and
// of completed body Closes.
func (s *rtStore) counts() (gets, active, peak, closed int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.gets, s.active, s.peak, s.closed
}

// rtBody is the body of one Get of an rtStore. It is read by one goroutine at a time, and its Close is called once.
type rtBody struct {
	// store is the store whose counts the body's Close updates.
	store *rtStore
	// obj is the object whose bytes the body yields.
	obj *rtObject
	// ctx is the context of the Get, which ends a held first read.
	ctx context.Context
	// off is the offset of the body's next byte.
	off int
	// started reports that the body's first read has passed its gate.
	started bool
}

// Read holds the body's first read on its object's read gate, if any, reporting that on its store's parked channel,
// and returns the Get context's error if that context ends first. Then every read returns the object's readErr,
// unless it is nil, and otherwise copies the object's next bytes, ending with exactly io.EOF.
func (b *rtBody) Read(p []byte) (int, error) {
	if !b.started {
		b.started = true
		if g := b.obj.read; g != nil {
			rtSignal(b.store.parked)
			select {
			case <-g.ch:
			case <-b.ctx.Done():
				return 0, b.ctx.Err()
			}
		}
	}
	if b.obj.readErr != nil {
		return 0, b.obj.readErr
	}
	if b.off >= len(b.obj.content) {
		return 0, io.EOF
	}
	n := copy(p, b.obj.content[b.off:])
	b.off += n
	return n, nil
}

// Close holds on its object's close gate, if any, reporting that on its store's closing channel, and then counts the
// completed Close. It always succeeds.
func (b *rtBody) Close() error {
	if g := b.obj.close; g != nil {
		rtSignal(b.store.closing)
		select {
		case <-g.ch:
		case <-time.After(bound):
		}
	}
	b.store.mu.Lock()
	defer b.store.mu.Unlock()
	b.store.active--
	b.store.closed++
	return nil
}

// rtLease is a test lease of one object in place of a catalog ReadBorrow. It protects its object until the test ends
// it or it is closed, and it records its Closes and how many body Closes its store had completed at its first Close.
// Its methods are safe for concurrent use; its lock precedes its store's.
type rtLease struct {
	// ref is the captured reference of the leased object.
	ref model.ObjectRef
	// store, unless nil, is the store whose completed body Closes the first Close records.
	store *rtStore
	// ctx is done once the lease has ended or closed.
	ctx context.Context
	// cancel ends ctx.
	cancel context.CancelFunc

	// mu guards the fields below.
	mu sync.Mutex
	// err is nil while the lease protects its object and otherwise the failure that Check returns.
	err error
	// closes counts the calls of Close.
	closes int
	// seen is the count of body Closes that store had completed at the lease's first Close.
	seen int
}

// newRtLease returns a live lease of ref whose first Close records the body Closes of s, unless s is nil. Its context
// ends at the latest with t's.
func newRtLease(t *testing.T, s *rtStore, ref model.ObjectRef) *rtLease {
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	return &rtLease{ref: ref, store: s, ctx: ctx, cancel: cancel}
}

// Object returns the lease's captured reference.
func (l *rtLease) Object() model.ObjectRef {
	return l.ref
}

// Context returns a context that is done once the lease has ended or closed.
func (l *rtLease) Context() context.Context {
	return l.ctx
}

// Live reports whether the lease still protects its object.
func (l *rtLease) Live() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.err == nil
}

// Check returns nil while the lease protects its object and otherwise its failure.
func (l *rtLease) Check(context.Context) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.err
}

// Close counts its call. The first ends the lease with a permanent InvalidArgument error, unless it has already
// ended, records its store's completed body Closes and ends its context.
func (l *rtLease) Close() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.closes++
	if l.closes > 1 {
		return
	}
	if l.err == nil {
		l.err = errors.ErrInvalidArgument(context.Background(), errors.New("read through a closed lease"))
	}
	if l.store != nil {
		_, _, _, l.seen = l.store.counts()
	}
	l.cancel()
}

// end stops the lease's protection with a permanent Unauthorized error caused by rtLapsed, as a revoked grant or an
// expired root does, unless it has already ended or closed, and ends its context.
func (l *rtLease) end(ctx context.Context) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.err == nil {
		l.err = errors.ErrUnauthorized(ctx, rtLapsed)
	}
	l.cancel()
}

// state returns the count of the lease's Closes and the count of body Closes that its store had completed at its
// first Close.
func (l *rtLease) state() (closes, seen int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.closes, l.seen
}

// rtLent returns a borrow function for serve that lends l.
func rtLent(l *rtLease) func(context.Context) (lease, error) {
	return func(context.Context) (lease, error) { return l, nil }
}

// rtCall is one call of a cache's serve, run as a job of a test's group. Its h and err are read only once done is
// closed.
type rtCall struct {
	// ctx is the call's context, which ends after bound as a failsafe.
	ctx context.Context
	// cancel cancels ctx, which makes a waiting call leave.
	cancel context.CancelFunc
	// done is closed once the call has returned.
	done chan struct{}
	// h is the handle that the call returned, or nil.
	h Handle
	// err is the call's error.
	err error
}

// rtServe starts c.serve of key with borrow under a fresh context of ctx as a job of g and returns its call. ctx must
// not be done before the job runs.
func rtServe(ctx context.Context, g *sync.Group, c *Cache, key model.ObjectKey, borrow func(context.Context) (lease, error)) *rtCall {
	call := &rtCall{done: make(chan struct{})}
	call.ctx, call.cancel = context.WithTimeout(ctx, bound)
	g.Go(ctx, func(context.Context) error {
		defer close(call.done)
		defer call.cancel()
		call.h, call.err = c.serve(call.ctx, key, borrow)
		return nil
	})
	return call
}

// returned returns nil once the call has returned, or an error after bound.
func (call *rtCall) returned() error {
	select {
	case <-call.done:
		return nil
	case <-time.After(bound):
		return fmt.Errorf("the call did not return within %v", bound)
	}
}

// pending reports whether the call has not yet returned.
func (call *rtCall) pending() bool {
	select {
	case <-call.done:
		return false
	default:
		return true
	}
}

// rtAwait observes cond every millisecond until it holds and returns nil, or returns an error that names what once
// bound has passed. It waits for observed state, so it makes no timing claim.
func rtAwait(what string, cond func() bool) error {
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	limit := time.After(bound)
	for !cond() {
		select {
		case <-tick.C:
		case <-limit:
			return fmt.Errorf("%s did not happen within %v", what, bound)
		}
	}
	return nil
}

// rtFill returns the state of c's fill of key in progress, read under c's lock: its count of seats, whether it is
// abandoned and whether its context is live. ok is false if no fill of key is in progress.
func rtFill(c *Cache, key model.ObjectKey) (seats int, abandoned, live, ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	f := c.fills[key]
	if f == nil {
		return 0, false, false, false
	}
	return len(f.seats), f.abandoned, f.ctx.Err() == nil, true
}

// rtWaiting returns c's count of waiting reads, read under c's lock.
func rtWaiting(c *Cache) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.waiting
}

// rtUsed returns the bytes that c's memory and, if it has one, its spill have charged, each read under its own lock.
func rtUsed(c *Cache) (mem, spilled int64) {
	c.mem.mu.Lock()
	mem = c.mem.used
	c.mem.mu.Unlock()
	if c.spill != nil {
		c.spill.mu.Lock()
		spilled = c.spill.used
		c.spill.mu.Unlock()
	}
	return mem, spilled
}

// rtResident reports, for each of keys in order, whether an entry is resident in c's index under it, read under the
// index's lock.
func rtResident(c *Cache, keys ...model.ObjectKey) []bool {
	c.idx.mu.Lock()
	defer c.idx.mu.Unlock()
	got := make([]bool, len(keys))
	for i, k := range keys {
		_, got[i] = c.idx.resident[k]
	}
	return got
}

// rtEntry returns the entry resident in c's index under key, or nil, read under the index's lock.
func rtEntry(c *Cache, key model.ObjectKey) *entry {
	c.idx.mu.Lock()
	defer c.idx.mu.Unlock()
	return c.idx.resident[key]
}

// rtClosed returns nil if each of ls was closed exactly once, and otherwise an error that names the first that was not.
func rtClosed(ls ...*rtLease) error {
	for i, l := range ls {
		if closes, _ := l.state(); closes != 1 {
			return fmt.Errorf("lease %d was closed %d times, want once", i, closes)
		}
	}
	return nil
}

// rtNew returns a new cache of args, failing the test if New fails.
func rtNew(t *testing.T, args Args) *Cache {
	t.Helper()
	c, err := New(t.Context(), args)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return c
}

// rtArgs returns memory-only Args of s with ample bounds. dir is the trusted directory that a row that enables the
// disk tier uses.
func rtArgs(s blob.Store, dir string) Args {
	return Args{Store: s, Directory: dir, MemoryBytes: sizes.KiB, Entries: 4, Handles: 4, Flights: 2, Waiters: 4, FetchTimeout: bound}
}

// rtStaged returns nil if dir holds its unchanged sentinel, exactly scopes staging scope directories that hold files
// files in all and nothing else, and otherwise an error that describes dir.
func rtStaged(dir string, scopes, files int) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	gotScopes, gotFiles, found := 0, 0, false
	for _, e := range entries {
		switch {
		case e.Name() == sentinel:
			b, err := os.ReadFile(filepath.Join(dir, sentinel))
			if err != nil || string(b) != sentinelData {
				return fmt.Errorf("sentinel in %s reads %q: %v", dir, b, err)
			}
			found = true
		case e.IsDir() && strings.HasPrefix(e.Name(), "scope-"):
			inner, err := os.ReadDir(filepath.Join(dir, e.Name()))
			if err != nil {
				return err
			}
			gotScopes++
			gotFiles += len(inner)
		default:
			return fmt.Errorf("%s holds an unexpected entry %s", dir, e.Name())
		}
	}
	if !found || gotScopes != scopes || gotFiles != files {
		return fmt.Errorf("%s holds sentinel %t, %d scopes and %d files, want true, %d and %d",
			dir, found, gotScopes, gotFiles, scopes, files)
	}
	return nil
}

// rtHandle is a test Handle over fixed content that counts its reads and Closes, calls during inside each read and
// refuses its first refusals Closes. It is used by one goroutine at a time.
type rtHandle struct {
	// content is the handle's bytes.
	content []byte
	// during, unless nil, is called inside each read before it copies.
	during func()
	// refusals counts the Closes that the handle still refuses.
	refusals int
	// reads counts the calls of ReadAt.
	reads int
	// closes counts the calls of Close.
	closes int
}

// Reader returns the handle itself.
func (h *rtHandle) Reader() io.ReaderAt {
	return h
}

// Size returns the length of the handle's content.
func (h *rtHandle) Size() int64 {
	return int64(len(h.content))
}

// ReadAt counts the read, calls during, unless it is nil, and copies the content from off, ending with exactly io.EOF.
func (h *rtHandle) ReadAt(p []byte, off int64) (int, error) {
	h.reads++
	if h.during != nil {
		h.during()
	}
	if off >= int64(len(h.content)) {
		return 0, io.EOF
	}
	n := copy(p, h.content[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

// Close counts the call and, while refusals remain, refuses it with a retryable storage TemporaryUnavailable error
// caused by busy, as a pending cleanup does; otherwise it succeeds.
func (h *rtHandle) Close() error {
	h.closes++
	if h.refusals > 0 {
		h.refusals--
		ctx := context.Background()
		return errors.E(ctx, errors.CatStorage, errors.TypeTemporaryUnavailable, busy, errors.WithLogLevel(errors.LevelWarn))
	}
	return nil
}

// rtSource is a test upload source over fixed bytes that counts its reads and Closes and, unless err is nil, fails
// every read with err. It is read by one goroutine at a time.
type rtSource struct {
	// r yields the source's bytes.
	r *bytes.Reader
	// err, unless nil, is returned by every read.
	err error
	// reads counts the calls of ReadContext.
	reads int
	// closes counts the calls of Close, which Publish must never make.
	closes int
}

// newRtSource returns a source of content.
func newRtSource(content []byte) *rtSource {
	return &rtSource{r: bytes.NewReader(content)}
}

// ReadContext counts the read and returns ctx's error once ctx is done, err unless it is nil, and otherwise reads
// the source's next bytes.
func (s *rtSource) ReadContext(ctx context.Context, p []byte) (int, error) {
	s.reads++
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if s.err != nil {
		return 0, s.err
	}
	return s.r.Read(p)
}

// Close counts the call; Publish never owns its source, so a test requires that it is never made.
func (s *rtSource) Close() error {
	s.closes++
	return nil
}

// TestCacheServe checks that serve, the body of Get under a borrowed lease, fills a miss with one Blob Get whose
// length, exact end and SHA-256 it verifies, and serves later reads as hits without another Get, while every call, hit
// or miss, makes its own borrow and checks its own lease. It checks the classification of each failure: a lease of
// another literal location, a lapsed lease on a hit, a refused borrow, an exhausted handle budget, a length other than
// the lease recorded, a body other than the reference names, a missing object, a failed read, a fill past its fetch
// timeout, an object that fits no tier and a done context. Every call's lease is closed exactly once, every body is
// closed, the memory-only cache never touches its directory and its Close releases every charge.
//
// The test runs in parallel with the package's other tests because each row makes its own directory, store and cache.
func TestCacheServe(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// size is the length of the object's content.
		size int
		// corrupt makes the store's bodies yield other bytes, of the same length, than the reference names.
		corrupt bool
		// missing leaves the object out of the store.
		missing bool
		// readErr, unless nil, fails every read of the object's bodies.
		readErr error
		// stall holds each body's first read on a gate that the row never opens.
		stall bool
		// object, unless nil, changes the reference that the last call's lease captured.
		object func(ref model.ObjectRef) model.ObjectRef
		// lapsed ends the last call's lease before the cache checks it.
		lapsed bool
		// refuse makes the last call's borrow fail with an Unauthorized error caused by rtRefused.
		refuse bool
		// done gives the last call a context that is already canceled.
		done bool
		// calls is the count of sequential calls; each but the last must deliver the object.
		calls int
		// hold keeps the handles of the earlier calls open until the last call has returned.
		hold bool
		// args, unless nil, changes the cache's Args.
		args func(a Args) Args
		// wantGets is the count of Blob Gets that the calls made.
		wantGets int
		// wantResident is the count of resident entries once the calls have returned.
		wantResident int
		// wantLeases is the count of leases that the calls' borrows made.
		wantLeases int
		wantErr    bool
		// kind, permanent and warn are the classification of the last call's wanted error, and cause, unless nil, its
		// wanted cause.
		kind      pb.ErrorKind
		permanent bool
		warn      bool
		cause     error
	}{
		{
			name: "Success: a miss fills the object and a later read hits it",
			size: 300, calls: 2, wantGets: 1, wantResident: 1, wantLeases: 2,
		},
		{
			name: "Success: an empty object fills and hits",
			size: 0, calls: 2, wantGets: 1, wantResident: 1, wantLeases: 2,
		},
		{
			name:   "Success: a lease that recorded no length accepts the verified length",
			size:   300,
			object: func(ref model.ObjectRef) model.ObjectRef { ref.Size = 0; return ref },
			calls:  1, wantGets: 1, wantResident: 1, wantLeases: 1,
		},
		{
			// An Internal error is never retried as a shortage, and the cache never normalizes a lease's location to
			// match the key.
			name:   "Error: a lease of another literal location",
			size:   300,
			object: func(ref model.ObjectRef) model.ObjectRef { ref.Location = location; return ref },
			calls:  1, wantLeases: 1, wantErr: true,
			kind: pb.ErrorKind_ERROR_KIND_INTERNAL,
		},
		{
			// A caller re-admits under a fresh root on a permanent Unauthorized error rather than retrying a hit.
			name:  "Error: a hit under a lapsed lease",
			size:  300,
			calls: 2, lapsed: true, wantGets: 1, wantResident: 1, wantLeases: 2, wantErr: true,
			kind: pb.ErrorKind_ERROR_KIND_UNAUTHORIZED, permanent: true, cause: rtLapsed,
		},
		{
			// The root's own refusal reaches the caller unchanged, so its authorization branch sees it.
			name:  "Error: a refused borrow",
			size:  300,
			calls: 1, refuse: true, wantErr: true,
			kind: pb.ErrorKind_ERROR_KIND_UNAUTHORIZED, permanent: true, cause: rtRefused,
		},
		{
			// A caller's retry loop backs off and retries a hit that the full handle budget refused.
			name:  "Error: a hit while every handle is held",
			size:  300,
			calls: 2, hold: true,
			args:     func(a Args) Args { a.Handles = 1; return a },
			wantGets: 1, wantResident: 1, wantLeases: 2, wantErr: true,
			kind: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED, warn: true,
		},
		{
			// A caller stops on a permanent mismatch between the cache and its root's closure instead of rereading.
			name:   "Error: a verified length other than the lease recorded",
			size:   300,
			object: func(ref model.ObjectRef) model.ObjectRef { ref.Size++; return ref },
			calls:  1, wantGets: 1, wantResident: 1, wantLeases: 1, wantErr: true,
			kind: pb.ErrorKind_ERROR_KIND_OBJECT_UNAVAILABLE, permanent: true,
		},
		{
			// A caller stops on a permanent ObjectUnavailable error rather than refetching a corrupt object.
			name:  "Error: a body other than the reference names",
			size:  300,
			calls: 1, corrupt: true, wantGets: 1, wantLeases: 1, wantErr: true,
			kind: pb.ErrorKind_ERROR_KIND_OBJECT_UNAVAILABLE, permanent: true,
		},
		{
			// A caller's retry loop retries a transient Blob failure.
			name:  "Error: a missing object",
			size:  300,
			calls: 1, missing: true, wantGets: 1, wantLeases: 1, wantErr: true,
			kind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, warn: true,
		},
		{
			// A caller's retry loop retries a transient body failure.
			name:  "Error: a failed body read",
			size:  300,
			calls: 1, readErr: eio, wantGets: 1, wantLeases: 1, wantErr: true,
			kind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, warn: true, cause: eio,
		},
		{
			// A caller's retry loop retries a fill that its fetch timeout ended, not one that its own deadline ended.
			name:  "Error: a fill that outlasts its fetch timeout",
			size:  300,
			calls: 1, stall: true,
			args:     func(a Args) Args { a.FetchTimeout = 10 * time.Millisecond; return a },
			wantGets: 1, wantLeases: 1, wantErr: true,
			kind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, warn: true, cause: context.DeadlineExceeded,
		},
		{
			// A caller stops on a permanent request ResourceExhausted error, which no retry can relieve.
			name:  "Error: an object that fits neither memory nor disk",
			size:  800,
			calls: 1, wantGets: 1, wantLeases: 1, wantErr: true,
			kind: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED, permanent: true,
		},
		{
			// The caller's own cancellation branch sees a Canceled error, before any borrow.
			name:  "Error: a call whose context has ended",
			size:  300,
			calls: 1, done: true, wantErr: true,
			kind: pb.ErrorKind_ERROR_KIND_CANCELED, cause: context.Canceled,
		},
	}

	for _, test := range tests {
		content := data(test.size, 's')
		obj := rtObjAt(clean, content)
		obj.readErr = test.readErr
		if test.corrupt {
			obj.content = data(test.size, 't')
		}
		if test.stall {
			obj.read = rtGateFor(t)
		}
		s := newRtStore(obj)
		if test.missing {
			s = newRtStore()
		}
		dir := scratch(t)
		args := rtArgs(s, dir)
		if test.args != nil {
			args = test.args(args)
		}
		c := rtNew(t, args)

		var leases []*rtLease
		var hs []Handle
		var err error
		for i := range test.calls {
			last := i == test.calls-1
			ctx := t.Context()
			if last && test.done {
				ctx = ended(ctx, false)
			}
			borrow := func(ctx context.Context) (lease, error) {
				if last && test.refuse {
					return nil, errors.ErrUnauthorized(ctx, rtRefused)
				}
				ref := obj.ref
				if last && test.object != nil {
					ref = test.object(ref)
				}
				l := newRtLease(t, s, ref)
				if last && test.lapsed {
					l.end(ctx)
				}
				leases = append(leases, l)
				return l, nil
			}
			var h Handle
			h, err = c.serve(ctx, rtKey(obj.ref), borrow)
			if !last && err != nil {
				t.Errorf("TestCacheServe(%s): call %d: got err == %v, want nil", test.name, i, err)
			}
			if h == nil {
				continue
			}
			if rerr := readable(h, content); rerr != nil {
				t.Errorf("TestCacheServe(%s): call %d: %v", test.name, i, rerr)
			}
			hs = append(hs, h)
			if !test.hold {
				if cerr := closeHandles(hs); cerr != nil {
					t.Errorf("TestCacheServe(%s): call %d: closing its handle: %v", test.name, i, cerr)
				}
				hs = nil
			}
		}
		switch {
		case test.wantErr != (err != nil):
			t.Errorf("TestCacheServe(%s): got err == %v, want error %t", test.name, err, test.wantErr)
		case err != nil:
			if cerr := classified(err, test.kind, test.permanent, test.warn); cerr != nil {
				t.Errorf("TestCacheServe(%s): %v", test.name, cerr)
			}
			if test.cause != nil && !errors.Is(err, test.cause) {
				t.Errorf("TestCacheServe(%s): got err == %v, want it to keep its cause %v", test.name, err, test.cause)
			}
		}
		if cerr := closeHandles(hs); cerr != nil {
			t.Errorf("TestCacheServe(%s): closing the held handles: %v", test.name, cerr)
		}
		if live, pending := census(c.idx); live != test.wantResident || pending != 0 {
			t.Errorf("TestCacheServe(%s): got %d resident and %d retired entries, want %d and 0",
				test.name, live, pending, test.wantResident)
		}
		if cerr := c.Close(t.Context()); cerr != nil {
			t.Errorf("TestCacheServe(%s): Close: %v", test.name, cerr)
		}
		if gets, active, _, _ := s.counts(); gets != test.wantGets || active != 0 {
			t.Errorf("TestCacheServe(%s): got %d Gets and %d open bodies, want %d and 0", test.name, gets, active, test.wantGets)
		}
		if len(leases) != test.wantLeases {
			t.Errorf("TestCacheServe(%s): got %d borrowed leases, want %d", test.name, len(leases), test.wantLeases)
		}
		if cerr := rtClosed(leases...); cerr != nil {
			t.Errorf("TestCacheServe(%s): %v", test.name, cerr)
		}
		if mem, spilled := rtUsed(c); mem != 0 || spilled != 0 {
			t.Errorf("TestCacheServe(%s): after Close, %d memory and %d disk bytes stay charged", test.name, mem, spilled)
		}
		if serr := rtStaged(dir, 0, 0); serr != nil {
			t.Errorf("TestCacheServe(%s): the memory-only cache touched its directory: %v", test.name, serr)
		}
	}
}

// TestCacheHeld checks that the handle that Get returns checks its lease before and after each read: a lease that
// lapsed before a read reads nothing, one that lapses during a read zeroes the bytes it read and returns none of them,
// and a closed handle refuses to read. Its Close closes the lease once, retries the entry's pending cleanup on each
// later Close and leaves Size available.
//
// The test runs in parallel with the package's other tests because each row makes its own handle and lease.
func TestCacheHeld(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// lapse ends the lease before the read.
		lapse bool
		// during ends the lease inside the entry handle's read.
		during bool
		// closeFirst closes the handle before the read.
		closeFirst bool
		// refusals is the count of the entry handle's Closes that it refuses.
		refusals int
		// wantReads is the count of reads that reach the entry handle.
		wantReads int
		// wantCloses is the count of the entry handle's Closes.
		wantCloses int
		wantErr    bool
		// kind is the wanted error's kind; every wanted error is permanent.
		kind pb.ErrorKind
	}{
		{
			name:      "Success: a live lease reads the bytes",
			wantReads: 1, wantCloses: 1,
		},
		{
			name:      "Success: a refused cleanup stays pending and a later Close retries it",
			refusals:  1,
			wantReads: 1, wantCloses: 2,
		},
		{
			// A caller re-admits under a fresh root on a permanent Unauthorized error rather than rereading.
			name:  "Error: a lease that lapsed before the read",
			lapse: true, wantCloses: 1, wantErr: true,
			kind: pb.ErrorKind_ERROR_KIND_UNAUTHORIZED,
		},
		{
			// A caller re-admits under a fresh root and never uses bytes read while the lease lapsed.
			name:   "Error: a lease that lapses during the read",
			during: true, wantReads: 1, wantCloses: 1, wantErr: true,
			kind: pb.ErrorKind_ERROR_KIND_UNAUTHORIZED,
		},
		{
			// A caller stops on the permanent InvalidArgument error of its own use after Close.
			name:       "Error: a read through a closed handle",
			closeFirst: true, wantCloses: 2, wantErr: true,
			kind: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT,
		},
	}

	for _, test := range tests {
		content := data(64, 'h')
		l := newRtLease(t, nil, rtObjAt(clean, content).ref)
		inner := &rtHandle{content: content, refusals: test.refusals}
		if test.during {
			inner.during = func() { l.end(t.Context()) }
		}
		h := &held{inner: inner, lease: l}
		if test.lapse {
			l.end(t.Context())
		}
		if test.closeFirst {
			if err := h.Close(); err != nil {
				t.Errorf("TestCacheHeld(%s): the first Close: %v", test.name, err)
			}
		}

		p := make([]byte, len(content)+1)
		n, err := h.Reader().ReadAt(p, 0)
		switch {
		case test.wantErr != (err != io.EOF):
			t.Errorf("TestCacheHeld(%s): got err == %v, want error %t", test.name, err, test.wantErr)
		case test.wantErr:
			if cerr := classified(err, test.kind, true, false); cerr != nil {
				t.Errorf("TestCacheHeld(%s): %v", test.name, cerr)
			}
			if n != 0 || bytes.Count(p, []byte{0}) != len(p) {
				t.Errorf("TestCacheHeld(%s): a failed read returned %d bytes and left %q, want none", test.name, n, p)
			}
		case n != len(content) || !bytes.Equal(p[:n], content):
			t.Errorf("TestCacheHeld(%s): read %q, want %q", test.name, p[:n], content)
		}

		err = h.Close()
		if test.refusals > 0 {
			if cerr := cleanupRefused(err); cerr != nil {
				t.Errorf("TestCacheHeld(%s): %v", test.name, cerr)
			}
			err = h.Close()
		}
		if err != nil {
			t.Errorf("TestCacheHeld(%s): Close: %v", test.name, err)
		}
		if closes, _ := l.state(); closes != 1 {
			t.Errorf("TestCacheHeld(%s): the lease was closed %d times, want once", test.name, closes)
		}
		if inner.reads != test.wantReads || inner.closes != test.wantCloses {
			t.Errorf("TestCacheHeld(%s): the entry handle saw %d reads and %d Closes, want %d and %d",
				test.name, inner.reads, inner.closes, test.wantReads, test.wantCloses)
		}
		if got := h.Size(); got != int64(len(content)) {
			t.Errorf("TestCacheHeld(%s): Size after Close == %d, want %d", test.name, got, len(content))
		}
	}
}

// rtCheckContext records the context supplied to a delivered handle's lease check.
type rtCheckContext struct {
	lease
	last context.Context
}

// Check observes ctx before delegating the check to the fixture lease.
func (l *rtCheckContext) Check(ctx context.Context) error {
	l.last = ctx
	return l.lease.Check(ctx)
}

// rtReadContext records the context supplied to a delivered handle's backing read.
type rtReadContext struct {
	backing
	last context.Context
}

// ReadAt observes ctx before reading the backing.
func (b *rtReadContext) ReadAt(ctx context.Context, p []byte, off int64) (int, error) {
	b.last = ctx
	return b.backing.ReadAt(ctx, p, off)
}

// TestCacheHandleContext checks that delivered handles neither forward the acquiring RPC's metadata nor inherit
// its cancellation on later reads.
func TestCacheHandleContext(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	content := data(64, 'h')
	e := mustEntry(t, scratch(t), ledger(t), content, 1)
	defer func() {
		if err := e.evict(ctx); err != nil {
			t.Error(err)
		}
	}()
	b := &rtReadContext{backing: e.backing}
	e.backing = b
	request, cancel := context.WithCancel(metadata.NewIncomingContext(ctx, metadata.Pairs("authorization", "fixture")))
	defer cancel()
	inner, err := e.acquire(request)
	if err != nil {
		t.Fatal(err)
	}
	l := &rtCheckContext{lease: newRtLease(t, nil, rtObjAt(clean, content).ref)}
	c := rtNew(t, rtArgs(newRtStore(), scratch(t)))
	h, err := c.deliver(request, inner, l)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := h.Close(); err != nil {
			t.Error(err)
		}
	}()
	cancel()
	var p [1]byte
	if n, err := h.Reader().ReadAt(p[:], 0); n != 1 || err != nil || p[0] != content[0] {
		t.Fatalf("read returned %d bytes, %v", n, err)
	}
	for _, observed := range []context.Context{l.last, b.last} {
		if _, ok := metadata.FromIncomingContext(observed); ok || observed.Err() != nil {
			t.Error("handle read inherited opening RPC metadata or cancellation")
		}
	}
}

// TestCacheDeliver checks that deliver hands a caller a handle only while the caller's context has not ended, its
// lease is live and the entry's verified length is the length that the lease recorded, unless that is unknown, and that
// every refusal closes the entry handle and the lease and keeps a refused cleanup's failure beside its reason.
//
// The test runs in parallel with the package's other tests because each row makes its own directory, store and cache.
func TestCacheDeliver(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// unknown makes the lease record no length.
		unknown bool
		// longer makes the lease record one byte more than the entry holds.
		longer bool
		// done gives the call a context that has already ended: past its deadline if expired, and otherwise canceled.
		done    bool
		expired bool
		// lapsed ends the lease before the call.
		lapsed bool
		// closed closes the cache before the call.
		closed bool
		// refusals is the count of the entry handle's Closes that it refuses.
		refusals int
		wantErr  bool
		// kind and permanent are the wanted error's classification, and cause, unless nil, its wanted cause.
		kind      pb.ErrorKind
		permanent bool
		cause     error
	}{
		{
			name: "Success: a live lease that recorded the entry's length",
		},
		{
			name:    "Success: a live lease that recorded no length",
			unknown: true,
		},
		{
			// The caller's own cancellation branch sees a Canceled error.
			name: "Error: a canceled call",
			done: true, wantErr: true,
			kind: pb.ErrorKind_ERROR_KIND_CANCELED, cause: context.Canceled,
		},
		{
			// The caller's own deadline branch sees a DeadlineExceeded error.
			name: "Error: an expired call",
			done: true, expired: true, wantErr: true,
			kind: pb.ErrorKind_ERROR_KIND_DEADLINE_EXCEEDED, cause: context.DeadlineExceeded,
		},
		{
			// A caller re-admits under a fresh root on a permanent Unauthorized error.
			name:   "Error: a lapsed lease",
			lapsed: true, wantErr: true,
			kind: pb.ErrorKind_ERROR_KIND_UNAUTHORIZED, permanent: true, cause: rtLapsed,
		},
		{
			// A caller stops on a permanent mismatch between the cache and its root's closure.
			name:   "Error: a length other than the lease recorded",
			longer: true, wantErr: true,
			kind: pb.ErrorKind_ERROR_KIND_OBJECT_UNAVAILABLE, permanent: true,
		},
		{
			// The mismatch still classifies the error, and the refused cleanup stays visible beside it.
			name:   "Error: a length mismatch whose cleanup is refused",
			longer: true, refusals: 1, wantErr: true,
			kind: pb.ErrorKind_ERROR_KIND_OBJECT_UNAVAILABLE, permanent: true, cause: busy,
		},
		{
			// A caller stops on the permanent PreconditionFailed error of a closing cache rather than its own
			// cancellation.
			name:   "Error: a canceled call to a closing cache",
			closed: true, done: true, wantErr: true,
			kind: pb.ErrorKind_ERROR_KIND_PRECONDITION_FAILED, permanent: true,
		},
	}

	for _, test := range tests {
		c := rtNew(t, rtArgs(newRtStore(), scratch(t)))
		if test.closed {
			if err := c.Close(t.Context()); err != nil {
				t.Errorf("TestCacheDeliver(%s): the first Close: %v", test.name, err)
			}
		}
		content := data(64, 'v')
		ref := rtObjAt(clean, content).ref
		switch {
		case test.unknown:
			ref.Size = 0
		case test.longer:
			ref.Size++
		}
		l := newRtLease(t, nil, ref)
		if test.lapsed {
			l.end(t.Context())
		}
		inner := &rtHandle{content: content, refusals: test.refusals}
		ctx := t.Context()
		if test.done {
			ctx = ended(ctx, test.expired)
		}

		h, err := c.deliver(ctx, inner, l)
		switch {
		case test.wantErr != (err != nil):
			t.Errorf("TestCacheDeliver(%s): got err == %v, want error %t", test.name, err, test.wantErr)
		case err != nil:
			if cerr := classified(err, test.kind, test.permanent, false); cerr != nil {
				t.Errorf("TestCacheDeliver(%s): %v", test.name, cerr)
			}
			if test.cause != nil && !errors.Is(err, test.cause) {
				t.Errorf("TestCacheDeliver(%s): got err == %v, want it to keep its cause %v", test.name, err, test.cause)
			}
		}
		if h != nil {
			if rerr := readable(h, content); rerr != nil {
				t.Errorf("TestCacheDeliver(%s): %v", test.name, rerr)
			}
			if cerr := h.Close(); cerr != nil {
				t.Errorf("TestCacheDeliver(%s): Close: %v", test.name, cerr)
			}
		}
		if closes, _ := l.state(); closes != 1 || inner.closes != 1 {
			t.Errorf("TestCacheDeliver(%s): the lease was closed %d times and the entry handle %d, want once each",
				test.name, closes, inner.closes)
		}
		if cerr := c.Close(t.Context()); cerr != nil {
			t.Errorf("TestCacheDeliver(%s): Close: %v", test.name, cerr)
		}
	}
}

// TestCacheCover checks the ownership of the leases that cover a fill's Blob I/O while the fill's body read is held.
// A caller that leaves, by its own cancellation or by its lease's lapse, while another caller's live lease of the same
// key covers the fill, hands the fill off at once: its lease is closed before any body Close and the fill continues
// to deliver to the survivor. The last covering caller to leave instead leaves its lease to the cache, which cancels
// the fill and closes that lease only after the fill's I/O, including its held body Close, has joined; a caller that
// arrives meanwhile waits for that join and then fills the object again.
//
// The test runs in parallel with the package's other tests because each row makes its own directory, store, cache
// and gates.
func TestCacheCover(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// join starts a second call, B, that joins A's fill before anyone departs.
		join bool
		// lapse makes each departure end its caller's lease; otherwise it cancels the caller's context.
		lapse bool
		// order names the calls that depart, in order, while the fill's body read is held.
		order []string
		// retained names the departing call whose lease the cache must keep until the fill's I/O joins, or is empty if
		// every departing lease is closed at once.
		retained string
		// rejoin starts a third call, C, while the abandoned fill's body Close is held.
		rejoin bool
		// kind and permanent are the classification of every departing call's wanted error.
		kind      pb.ErrorKind
		permanent bool
		// wantGets is the count of Blob Gets.
		wantGets int
	}{
		{
			// The caller's own cancellation branch sees a Canceled error, not its survivor's outcome.
			name: "Success: a canceled caller hands the fill off to a live joined lease",
			join: true, order: []string{"A"},
			kind: pb.ErrorKind_ERROR_KIND_CANCELED, wantGets: 1,
		},
		{
			// A caller re-admits under a fresh root on a permanent Unauthorized error.
			name: "Success: a caller whose lease lapsed hands the fill off to a live joined lease",
			join: true, lapse: true, order: []string{"A"},
			kind: pb.ErrorKind_ERROR_KIND_UNAUTHORIZED, permanent: true, wantGets: 1,
		},
		{
			// The caller's own cancellation branch sees a Canceled error, not the abandoned fill's.
			name:  "Success: a caller that arrives at an abandoned fill waits for its I/O and fills again",
			order: []string{"A"}, retained: "A", rejoin: true,
			kind: pb.ErrorKind_ERROR_KIND_CANCELED, wantGets: 2,
		},
		{
			// A caller re-admits under a fresh root on a permanent Unauthorized error.
			name:  "Error: the last covering lease lapses and is kept until the fill's I/O joins",
			lapse: true, order: []string{"A"}, retained: "A",
			kind: pb.ErrorKind_ERROR_KIND_UNAUTHORIZED, permanent: true, wantGets: 1,
		},
		{
			// Each caller's own cancellation branch sees a Canceled error.
			name: "Error: the last of two canceled callers is kept after the first hands off",
			join: true, order: []string{"B", "A"}, retained: "A",
			kind: pb.ErrorKind_ERROR_KIND_CANCELED, wantGets: 1,
		},
	}

	for _, test := range tests {
		obj := rtObjAt(clean, data(300, 'c'))
		obj.read, obj.close = rtGateFor(t), rtGateFor(t)
		s := newRtStore(obj)
		ctx, reader := metricContext(t)
		c, err := New(ctx, rtArgs(s, scratch(t)))
		if err != nil {
			t.Fatal(err)
		}
		key := rtKey(obj.ref)
		g := context.Pool(t.Context()).Default().Group()
		leases, calls := map[string]*rtLease{}, map[string]*rtCall{}
		var started []string
		start := func(name string) {
			leases[name] = newRtLease(t, s, obj.ref)
			calls[name] = rtServe(t.Context(), &g, c, key, rtLent(leases[name]))
			started = append(started, name)
		}

		start("A")
		if err := signaled(t.Context(), s.parked); err != nil {
			t.Errorf("TestCacheCover(%s): A's fill never read its body: %v", test.name, err)
		}
		if test.join {
			start("B")
			joined := func() bool { seats, _, _, _ := rtFill(c, key); return seats == 2 }
			if err := rtAwait("B's seat in A's fill", joined); err != nil {
				t.Errorf("TestCacheCover(%s): %v", test.name, err)
			}
		}
		departed := map[string]bool{}
		for _, name := range test.order {
			departed[name] = true
			l, call := leases[name], calls[name]
			if test.lapse {
				l.end(t.Context())
			} else {
				call.cancel()
			}
			if err := call.returned(); err != nil {
				t.Errorf("TestCacheCover(%s): %s: %v", test.name, name, err)
				continue
			}
			if err := classified(call.err, test.kind, test.permanent, false); err != nil {
				t.Errorf("TestCacheCover(%s): %s: %v", test.name, name, err)
			}
			closes, seen := l.state()
			_, abandoned, live, ok := rtFill(c, key)
			if name == test.retained {
				if closes != 0 || !ok || !abandoned || live {
					t.Errorf("TestCacheCover(%s): after %s left, its lease was closed %d times and the fill is in progress %t, "+
						"abandoned %t and live %t, want 0, true, true and false", test.name, name, closes, ok, abandoned, live)
				}
				continue
			}
			if closes != 1 || seen != 0 || !ok || abandoned || !live {
				t.Errorf("TestCacheCover(%s): after %s left, its lease was closed %d times after %d body Closes and the fill is "+
					"in progress %t, abandoned %t and live %t, want 1, 0, true, false and true",
					test.name, name, closes, seen, ok, abandoned, live)
			}
		}
		if test.retained != "" {
			if err := signaled(t.Context(), s.closing); err != nil {
				t.Errorf("TestCacheCover(%s): the abandoned fill never closed its body: %v", test.name, err)
			}
			if closes, _ := leases[test.retained].state(); closes != 0 {
				t.Errorf("TestCacheCover(%s): the kept lease was closed %d times while its body Close was held, want 0", test.name, closes)
			}
		}
		if test.rejoin {
			start("C")
			// A's request job still holds its waiting read until its fill joins, and C's wait holds another.
			if err := rtAwait("C's wait for the abandoned fill", func() bool { return rtWaiting(c) == 2 }); err != nil {
				t.Errorf("TestCacheCover(%s): %v", test.name, err)
			}
		}
		obj.read.open()
		obj.close.open()
		if test.retained != "" {
			l := leases[test.retained]
			kept := func() bool { closes, seen := l.state(); return closes == 1 && seen >= 1 }
			if err := rtAwait("the kept lease's Close after its body Close", kept); err != nil {
				t.Errorf("TestCacheCover(%s): %v", test.name, err)
			}
		}
		for _, name := range started {
			if departed[name] {
				continue
			}
			call := calls[name]
			if err := call.returned(); err != nil {
				t.Errorf("TestCacheCover(%s): %s: %v", test.name, name, err)
				continue
			}
			if call.err != nil {
				t.Errorf("TestCacheCover(%s): %s: got err == %v, want nil", test.name, name, call.err)
				continue
			}
			if err := readable(call.h, obj.content); err != nil {
				t.Errorf("TestCacheCover(%s): %s: %v", test.name, name, err)
			}
			if err := call.h.Close(); err != nil {
				t.Errorf("TestCacheCover(%s): %s: Close: %v", test.name, name, err)
			}
		}

		if err := c.Close(t.Context()); err != nil {
			t.Errorf("TestCacheCover(%s): Close: %v", test.name, err)
		}
		if err := g.Wait(t.Context()); err != nil {
			t.Errorf("TestCacheCover(%s): joining the calls: %v", test.name, err)
		}
		var all []*rtLease
		for _, name := range started {
			all = append(all, leases[name])
		}
		if err := rtClosed(all...); err != nil {
			t.Errorf("TestCacheCover(%s): %v", test.name, err)
		}
		if gets, active, _, _ := s.counts(); gets != test.wantGets || active != 0 {
			t.Errorf("TestCacheCover(%s): got %d Gets and %d open bodies, want %d and 0", test.name, gets, active, test.wantGets)
		}
		failures := 0
		if test.retained != "" {
			failures = 1
		}
		checkFillMetrics(t, reader, test.wantGets, len(started), failures)
		changes := map[string]int64{}
		for _, name := range test.order {
			if name == test.retained {
				changes["abandon"]++
			} else {
				changes["handoff"]++
			}
		}
		checkCounts(t, reader, "iceflow.cache.fill.cover_changes", "change", changes)
		if mem, _ := rtUsed(c); mem != 0 || rtWaiting(c) != 0 {
			t.Errorf("TestCacheCover(%s): after Close, %d memory bytes stay charged and %d reads wait", test.name, mem, rtWaiting(c))
		}
	}
}

// TestCacheProducers checks that the producer pool bounds the fills whose Blob I/O runs at once independently of the
// reads that wait for them: while A's fill holds its body read and with it a producer slot, a hit is still served at
// once, a second read of A's key joins A's fill, and a fill of another key runs beside A's only while a producer slot
// remains, so with one slot it waits, holding its waiting read, until A's I/O has joined. A read that would exceed the
// waiter bound is refused without a Blob Get.
//
// The test runs in parallel with the package's other tests because each row makes its own directory, store, cache
// and gate.
func TestCacheProducers(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// flights is the cache's count of producer slots.
		flights int
		// wantGets is the count of Blob Gets and wantPeak the most bodies open at once.
		wantGets int
		wantPeak int
		// wantErr reports that E, the read of a fourth key once A, B and D wait, is refused.
		wantErr bool
	}{
		{
			name:    "Success: a second producer slot fills another key beside a held fill",
			flights: 2, wantGets: 3, wantPeak: 2,
		},
		{
			// A caller's retry loop backs off and retries a read that the full waiter bound refused.
			name:    "Error: with one producer slot another key's fill waits and the waiter bound refuses one more read",
			flights: 1, wantGets: 2, wantPeak: 1, wantErr: true,
		},
	}

	for _, test := range tests {
		one := rtObjAt(rtLoc("one"), data(300, 'o'))
		one.read = rtGateFor(t)
		two := rtObjAt(rtLoc("two"), data(200, 't'))
		three := rtObjAt(rtLoc("three"), data(100, 'h'))
		four := rtObjAt(rtLoc("four"), data(50, 'f'))
		s := newRtStore(one, two, four)
		args := rtArgs(s, scratch(t))
		args.MemoryBytes, args.Flights, args.Waiters = 4*sizes.KiB, test.flights, 3
		c := rtNew(t, args)
		g := context.Pool(t.Context()).Default().Group()
		var leases []*rtLease
		lend := func(o *rtObject) func(context.Context) (lease, error) {
			l := newRtLease(t, s, o.ref)
			leases = append(leases, l)
			return rtLent(l)
		}
		use := func(who string, h Handle, want []byte) {
			if err := readable(h, want); err != nil {
				t.Errorf("TestCacheProducers(%s): %s: %v", test.name, who, err)
			}
			if err := h.Close(); err != nil {
				t.Errorf("TestCacheProducers(%s): %s: Close: %v", test.name, who, err)
			}
		}

		if err := c.Publish(t.Context(), PublishArgs{Object: three.ref, Source: newRtSource(three.content)}); err != nil {
			t.Errorf("TestCacheProducers(%s): Publish: %v", test.name, err)
		}
		a := rtServe(t.Context(), &g, c, rtKey(one.ref), lend(one))
		if err := signaled(t.Context(), s.parked); err != nil {
			t.Errorf("TestCacheProducers(%s): A's fill never read its body: %v", test.name, err)
		}
		b := rtServe(t.Context(), &g, c, rtKey(two.ref), lend(two))
		if test.flights == 1 {
			filling := func() bool { _, _, _, ok := rtFill(c, rtKey(two.ref)); return ok }
			if err := rtAwait("B's fill", filling); err != nil {
				t.Errorf("TestCacheProducers(%s): %v", test.name, err)
			}
		} else {
			if err := b.returned(); err != nil {
				t.Errorf("TestCacheProducers(%s): B: %v", test.name, err)
			}
			// B's request job returns its waiting read once it has settled, after B may have returned.
			if err := rtAwait("B's settlement", func() bool { return rtWaiting(c) == 1 }); err != nil {
				t.Errorf("TestCacheProducers(%s): %v", test.name, err)
			}
		}
		if h, err := c.serve(t.Context(), rtKey(three.ref), lend(three)); err != nil {
			t.Errorf("TestCacheProducers(%s): C's hit: %v", test.name, err)
		} else {
			use("C", h, three.content)
		}
		d := rtServe(t.Context(), &g, c, rtKey(one.ref), lend(one))
		seated := func() bool {
			seats, _, _, _ := rtFill(c, rtKey(one.ref))
			return seats == 2
		}
		if err := rtAwait("D's seat in A's fill", seated); err != nil {
			t.Errorf("TestCacheProducers(%s): %v", test.name, err)
		}
		h, err := c.serve(t.Context(), rtKey(four.ref), lend(four))
		switch {
		case test.wantErr != (err != nil):
			t.Errorf("TestCacheProducers(%s): E: got err == %v, want error %t", test.name, err, test.wantErr)
		case err != nil:
			if cerr := classified(err, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED, false, true); cerr != nil {
				t.Errorf("TestCacheProducers(%s): E: %v", test.name, cerr)
			}
		default:
			use("E", h, four.content)
		}
		if test.flights == 1 {
			if gets, _, _, _ := s.counts(); !b.pending() || gets != 1 {
				t.Errorf("TestCacheProducers(%s): while A held the only producer slot, B returned %t after %d Gets, want false after 1",
					test.name, !b.pending(), gets)
			}
		}

		one.read.open()
		for _, r := range []struct {
			who  string
			call *rtCall
			want []byte
		}{{"A", a, one.content}, {"B", b, two.content}, {"D", d, one.content}} {
			if err := r.call.returned(); err != nil {
				t.Errorf("TestCacheProducers(%s): %s: %v", test.name, r.who, err)
				continue
			}
			if r.call.err != nil {
				t.Errorf("TestCacheProducers(%s): %s: got err == %v, want nil", test.name, r.who, r.call.err)
				continue
			}
			use(r.who, r.call.h, r.want)
		}

		if err := c.Close(t.Context()); err != nil {
			t.Errorf("TestCacheProducers(%s): Close: %v", test.name, err)
		}
		if err := g.Wait(t.Context()); err != nil {
			t.Errorf("TestCacheProducers(%s): joining the calls: %v", test.name, err)
		}
		if gets, active, peak, _ := s.counts(); gets != test.wantGets || peak != test.wantPeak || active != 0 {
			t.Errorf("TestCacheProducers(%s): got %d Gets, at most %d open bodies at once and %d open now, want %d, %d and 0",
				test.name, gets, peak, active, test.wantGets, test.wantPeak)
		}
		if err := rtClosed(leases...); err != nil {
			t.Errorf("TestCacheProducers(%s): %v", test.name, err)
		}
		if n := rtWaiting(c); n != 0 {
			t.Errorf("TestCacheProducers(%s): after Close, %d reads wait", test.name, n)
		}
	}
}

// TestCacheClose checks that Close refuses every later call at once and cancels a fill whose body read is held, but
// closes the lease that the fill's departed caller left to the cache only once the fill's I/O, including its held
// body Close, has joined, and that a Close whose context ends first returns a retryable error that leaves the cache
// closed, its work and that lease kept, for a later Close that completes it. A Close that has returned nil returns nil
// again.
//
// The test runs in parallel with the package's other tests because each row makes its own directory, store, cache
// and gates.
func TestCacheClose(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// done gives the first Close a context that has already ended: past its deadline if expired, and otherwise
		// canceled. Otherwise the first Close runs as a job under a live context.
		done    bool
		expired bool
		wantErr bool
		// kind is the first Close's wanted error's kind; every such error is retryable.
		kind pb.ErrorKind
	}{
		{
			name: "Success: Close waits for a held fill's I/O and only then closes the fill's kept lease",
		},
		{
			// A caller's shutdown retries Close on a retryable Canceled error.
			name: "Error: a Close whose context was canceled leaves its work to a later Close",
			done: true, wantErr: true,
			kind: pb.ErrorKind_ERROR_KIND_CANCELED,
		},
		{
			// A caller's shutdown retries Close on a retryable DeadlineExceeded error.
			name: "Error: a Close whose context expired leaves its work to a later Close",
			done: true, expired: true, wantErr: true,
			kind: pb.ErrorKind_ERROR_KIND_DEADLINE_EXCEEDED,
		},
	}

	for _, test := range tests {
		obj := rtObjAt(clean, data(300, 'x'))
		obj.read, obj.close = rtGateFor(t), rtGateFor(t)
		s := newRtStore(obj)
		dir := scratch(t)
		c := rtNew(t, rtArgs(s, dir))
		key := rtKey(obj.ref)
		g := context.Pool(t.Context()).Default().Group()
		la := newRtLease(t, s, obj.ref)
		a := rtServe(t.Context(), &g, c, key, rtLent(la))
		if err := signaled(t.Context(), s.parked); err != nil {
			t.Errorf("TestCacheClose(%s): A's fill never read its body: %v", test.name, err)
		}

		closed := make(chan struct{})
		var closeErr error
		if test.done {
			closeErr = c.Close(ended(t.Context(), test.expired))
			close(closed)
		} else {
			g.Go(t.Context(), func(context.Context) error {
				defer close(closed)
				closeErr = c.Close(t.Context())
				return nil
			})
		}

		// A waiting caller, and every later caller, stops on the permanent PreconditionFailed error of a closing cache
		// rather than retrying it.
		if err := a.returned(); err != nil {
			t.Errorf("TestCacheClose(%s): A: %v", test.name, err)
		} else if cerr := classified(a.err, pb.ErrorKind_ERROR_KIND_PRECONDITION_FAILED, true, false); cerr != nil {
			t.Errorf("TestCacheClose(%s): A: %v", test.name, cerr)
		}
		borrowed := false
		_, err := c.serve(t.Context(), key, func(context.Context) (lease, error) { borrowed = true; return nil, rtRefused })
		if cerr := classified(err, pb.ErrorKind_ERROR_KIND_PRECONDITION_FAILED, true, false); cerr != nil || borrowed {
			t.Errorf("TestCacheClose(%s): a later read borrowed %t: %v", test.name, borrowed, cerr)
		}
		err = c.Publish(t.Context(), PublishArgs{Object: obj.ref, Source: newRtSource(obj.content)})
		if cerr := classified(err, pb.ErrorKind_ERROR_KIND_PRECONDITION_FAILED, true, false); cerr != nil {
			t.Errorf("TestCacheClose(%s): a later Publish: %v", test.name, cerr)
		}
		if cerr := classified(c.Evict(t.Context(), key), pb.ErrorKind_ERROR_KIND_PRECONDITION_FAILED, true, false); cerr != nil {
			t.Errorf("TestCacheClose(%s): a later Evict: %v", test.name, cerr)
		}
		if err := signaled(t.Context(), s.closing); err != nil {
			t.Errorf("TestCacheClose(%s): the canceled fill never closed its body: %v", test.name, err)
		}
		if closes, _ := la.state(); closes != 0 {
			t.Errorf("TestCacheClose(%s): A's lease was closed %d times while its fill's body Close was held, want 0", test.name, closes)
		}
		if !test.done {
			select {
			case <-closed:
				t.Errorf("TestCacheClose(%s): Close returned %v while the fill's body Close was held", test.name, closeErr)
			default:
			}
		}

		obj.read.open()
		obj.close.open()
		if test.done {
			if test.wantErr != (closeErr != nil) {
				t.Errorf("TestCacheClose(%s): the first Close got err == %v, want error %t", test.name, closeErr, test.wantErr)
			} else if cerr := classified(closeErr, test.kind, false, false); closeErr != nil && cerr != nil {
				t.Errorf("TestCacheClose(%s): the first Close: %v", test.name, cerr)
			}
			if err := c.Close(t.Context()); err != nil {
				t.Errorf("TestCacheClose(%s): the second Close: %v", test.name, err)
			}
		} else {
			select {
			case <-closed:
				if closeErr != nil {
					t.Errorf("TestCacheClose(%s): Close: %v", test.name, closeErr)
				}
			case <-time.After(bound):
				t.Errorf("TestCacheClose(%s): Close did not return within %v", test.name, bound)
			}
		}
		if closes, seen := la.state(); closes != 1 || seen < 1 {
			t.Errorf("TestCacheClose(%s): once Close returned nil, A's lease was closed %d times after %d body Closes, want once after 1",
				test.name, closes, seen)
		}
		if err := c.Close(t.Context()); err != nil {
			t.Errorf("TestCacheClose(%s): a Close after success: %v", test.name, err)
		}
		if err := g.Wait(t.Context()); err != nil {
			t.Errorf("TestCacheClose(%s): joining the calls: %v", test.name, err)
		}
		if _, active, _, _ := s.counts(); active != 0 {
			t.Errorf("TestCacheClose(%s): %d bodies stay open", test.name, active)
		}
		if mem, _ := rtUsed(c); mem != 0 {
			t.Errorf("TestCacheClose(%s): after Close, %d memory bytes stay charged", test.name, mem)
		}
		if err := rtStaged(dir, 0, 0); err != nil {
			t.Errorf("TestCacheClose(%s): %v", test.name, err)
		}
	}
}

// TestCacheCloseHeld checks that closing one of two handles during shutdown ends only its own reads and lease.
// While the sibling remains open, Close still refuses retryably and keeps the entry charged and readable, including
// its file and scope on disk. After the last handle closes, shutdown releases all charges and removes the scope.
//
// The test runs in parallel with the package's other tests because each row makes its own directory, Ledger, store
// and cache.
func TestCacheCloseHeld(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// disk enables the disk tier and leaves too little memory for the object.
		disk bool
		// wantMem and wantDisk are the bytes that memory and disk keep charged while the handle is open.
		wantMem  int64
		wantDisk int64
		// wantScopes and wantFiles are the staging scopes and files that the directory holds meanwhile.
		wantScopes int
		wantFiles  int
	}{
		{
			name:    "Success: a memory entry held open through Close",
			wantMem: 300,
		},
		{
			name: "Success: a disk entry held open through Close",
			disk: true, wantDisk: 300, wantScopes: 1, wantFiles: 1,
		},
	}

	for _, test := range tests {
		obj := rtObjAt(clean, data(300, 'k'))
		// The store holds no object, so the read can only hit the published entry.
		s := newRtStore()
		dir := scratch(t)
		args := rtArgs(s, dir)
		var l disk.Ledger
		if test.disk {
			l = ledger(t)
			args.MemoryBytes, args.DiskBytes, args.Ledger = 256, sizes.KiB, l
		}
		c := rtNew(t, args)
		key := rtKey(obj.ref)
		if err := c.Publish(t.Context(), PublishArgs{Object: obj.ref, Source: newRtSource(obj.content)}); err != nil {
			t.Errorf("TestCacheCloseHeld(%s): Publish: %v", test.name, err)
		}
		la := newRtLease(t, s, obj.ref)
		h, err := c.serve(t.Context(), key, rtLent(la))
		if err != nil {
			t.Errorf("TestCacheCloseHeld(%s): the hit: %v", test.name, err)
			if cerr := c.Close(t.Context()); cerr != nil {
				t.Errorf("TestCacheCloseHeld(%s): Close after the failed hit: %v", test.name, cerr)
			}
			continue
		}

		// A caller's shutdown retries Close on a retryable TemporaryUnavailable error once its handles have closed.
		lb := newRtLease(t, s, obj.ref)
		sibling, err := c.serve(t.Context(), key, rtLent(lb))
		if err != nil {
			t.Fatal(test.name, "second hit:", errors.Join(err, h.Close(), c.Close(t.Context())))
		}
		reader := sibling.Reader()
		if err := classified(c.Close(t.Context()), pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, false, true); err != nil {
			t.Errorf("TestCacheCloseHeld(%s): Close with a held handle: %v", test.name, err)
		}
		if err := sibling.Close(); err != nil {
			t.Error(test.name, "closing one handle:", err)
		}
		if n, err := reader.ReadAt(make([]byte, 1), 0); n != 0 || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
			t.Errorf("%s: closed sibling read %d bytes, err=%v", test.name, n, err)
		}
		if closes, _ := la.state(); closes != 0 || rtClosed(lb) != nil {
			t.Error(test.name, "closing one handle did not isolate its lease")
		}
		if err := classified(c.Close(t.Context()), pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, false, true); err != nil {
			t.Error(test.name, "shutdown with the surviving handle:", err)
		}
		if err := readable(h, obj.content); err != nil {
			t.Errorf("TestCacheCloseHeld(%s): after Close: %v", test.name, err)
		}
		if mem, spilled := rtUsed(c); mem != test.wantMem || spilled != test.wantDisk {
			t.Errorf("TestCacheCloseHeld(%s): with the handle open, %d memory and %d disk bytes stay charged, want %d and %d",
				test.name, mem, spilled, test.wantMem, test.wantDisk)
		}
		if err := rtStaged(dir, test.wantScopes, test.wantFiles); err != nil {
			t.Errorf("TestCacheCloseHeld(%s): with the handle open: %v", test.name, err)
		}
		if test.disk {
			if err := unreserved(t.Context(), l, capacity-300); err != nil {
				t.Errorf("TestCacheCloseHeld(%s): with the handle open: %v", test.name, err)
			}
		}
		if err := h.Close(); err != nil {
			t.Errorf("TestCacheCloseHeld(%s): the handle's Close: %v", test.name, err)
		}
		if err := c.Close(t.Context()); err != nil {
			t.Errorf("TestCacheCloseHeld(%s): the final Close: %v", test.name, err)
		}
		if mem, spilled := rtUsed(c); mem != 0 || spilled != 0 {
			t.Errorf("TestCacheCloseHeld(%s): after Close, %d memory and %d disk bytes stay charged", test.name, mem, spilled)
		}
		if err := rtStaged(dir, 0, 0); err != nil {
			t.Errorf("TestCacheCloseHeld(%s): after Close: %v", test.name, err)
		}
		if test.disk {
			if err := unreserved(t.Context(), l, capacity); err != nil {
				t.Errorf("TestCacheCloseHeld(%s): after Close: %v", test.name, err)
			}
		}
		if err := rtClosed(la, lb); err != nil {
			t.Errorf("TestCacheCloseHeld(%s): %v", test.name, err)
		}
		if gets, _, _, _ := s.counts(); gets != 0 {
			t.Errorf("TestCacheCloseHeld(%s): got %d Gets, want 0", test.name, gets)
		}
	}
}

// TestCacheDuplicate checks that a Publish that completes while a fill of the same key holds its body read leaves
// exactly one resident entry: the fill's verified duplicate is retired and cleaned up, its caller receives the
// resident entry's bytes, every charge but the resident entry's is released and a later read hits without another
// Blob Get. Only the publish counts as an install.
//
// The test runs in parallel with the package's other tests because each row makes its own directory, Ledger, store,
// cache and gate.
func TestCacheDuplicate(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// disk enables the disk tier and leaves too little memory for the object.
		disk bool
		// wantMem and wantDisk are the bytes that memory and disk keep charged for the one resident entry.
		wantMem  int64
		wantDisk int64
		// wantScopes and wantFiles are the staging scopes and files that the directory holds meanwhile.
		wantScopes int
		wantFiles  int
	}{
		{
			name:    "Success: a duplicate memory fill is retired",
			wantMem: 300,
		},
		{
			name: "Success: a duplicate disk fill is retired and its file removed",
			disk: true, wantDisk: 300, wantScopes: 1, wantFiles: 1,
		},
	}

	for _, test := range tests {
		obj := rtObjAt(clean, data(300, 'd'))
		obj.read = rtGateFor(t)
		s := newRtStore(obj)
		dir := scratch(t)
		args := rtArgs(s, dir)
		args.MemoryBytes = 2 * sizes.KiB
		var l disk.Ledger
		if test.disk {
			l = ledger(t)
			args.MemoryBytes, args.DiskBytes, args.Ledger = 256, sizes.KiB, l
		}
		ctx, reader := metricContext(t)
		c, err := New(ctx, args)
		if err != nil {
			t.Fatal(err)
		}
		key := rtKey(obj.ref)
		g := context.Pool(t.Context()).Default().Group()
		la, lb := newRtLease(t, s, obj.ref), newRtLease(t, s, obj.ref)
		a := rtServe(t.Context(), &g, c, key, rtLent(la))
		if err := signaled(t.Context(), s.parked); err != nil {
			t.Errorf("TestCacheDuplicate(%s): A's fill never read its body: %v", test.name, err)
		}
		if err := c.Publish(t.Context(), PublishArgs{Object: obj.ref, Source: newRtSource(obj.content)}); err != nil {
			t.Errorf("TestCacheDuplicate(%s): Publish: %v", test.name, err)
		}
		obj.read.open()
		if err := a.returned(); err != nil {
			t.Errorf("TestCacheDuplicate(%s): A: %v", test.name, err)
		} else if a.err != nil {
			t.Errorf("TestCacheDuplicate(%s): A: got err == %v, want nil", test.name, a.err)
		} else {
			if err := readable(a.h, obj.content); err != nil {
				t.Errorf("TestCacheDuplicate(%s): A: %v", test.name, err)
			}
			if err := a.h.Close(); err != nil {
				t.Errorf("TestCacheDuplicate(%s): A: Close: %v", test.name, err)
			}
		}
		if err := g.Wait(t.Context()); err != nil {
			t.Errorf("TestCacheDuplicate(%s): joining A: %v", test.name, err)
		}
		// A's fill retires and cleans its duplicate up before A's result is ready, so neither check needs to wait.
		if live, pending := census(c.idx); live != 1 || pending != 0 {
			t.Errorf("TestCacheDuplicate(%s): got %d resident and %d retired entries, want 1 and 0", test.name, live, pending)
		}
		if mem, spilled := rtUsed(c); mem != test.wantMem || spilled != test.wantDisk {
			t.Errorf("TestCacheDuplicate(%s): %d memory and %d disk bytes are charged, want %d and %d",
				test.name, mem, spilled, test.wantMem, test.wantDisk)
		}
		if err := rtStaged(dir, test.wantScopes, test.wantFiles); err != nil {
			t.Errorf("TestCacheDuplicate(%s): %v", test.name, err)
		}
		h, err := c.serve(t.Context(), key, rtLent(lb))
		if err != nil {
			t.Errorf("TestCacheDuplicate(%s): the later hit: %v", test.name, err)
		} else {
			if err := readable(h, obj.content); err != nil {
				t.Errorf("TestCacheDuplicate(%s): the later hit: %v", test.name, err)
			}
			if err := h.Close(); err != nil {
				t.Errorf("TestCacheDuplicate(%s): the later hit: Close: %v", test.name, err)
			}
		}
		if gets, active, _, _ := s.counts(); gets != 1 || active != 0 {
			t.Errorf("TestCacheDuplicate(%s): got %d Gets and %d open bodies, want 1 and 0", test.name, gets, active)
		}

		if err := c.Close(t.Context()); err != nil {
			t.Errorf("TestCacheDuplicate(%s): Close: %v", test.name, err)
		}
		if mem, spilled := rtUsed(c); mem != 0 || spilled != 0 {
			t.Errorf("TestCacheDuplicate(%s): after Close, %d memory and %d disk bytes stay charged", test.name, mem, spilled)
		}
		if err := rtStaged(dir, 0, 0); err != nil {
			t.Errorf("TestCacheDuplicate(%s): after Close: %v", test.name, err)
		}
		if test.disk {
			if err := unreserved(t.Context(), l, capacity); err != nil {
				t.Errorf("TestCacheDuplicate(%s): after Close: %v", test.name, err)
			}
		}
		if err := rtClosed(la, lb); err != nil {
			t.Errorf("TestCacheDuplicate(%s): %v", test.name, err)
		}
		checkCounts(t, reader, "iceflow.cache.installs", "source", map[string]int64{"publish": 1})
		tier := "memory"
		if test.disk {
			tier = "disk"
		}
		checkCounts(t, reader, "iceflow.cache.installed_bytes", "tier", map[string]int64{tier: obj.ref.Size})
	}
}
