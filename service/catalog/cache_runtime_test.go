package catalog_test

// Integration tests of the public cache over actual read roots of the gg environment. Each test builds a real
// cache.Cache over a client of the fake Blob backend and real catalog.ReadRoots that Store.Protect admitted on actual
// catalog processes, so every Get is admitted by the catalog's own authentication, current access checks and durable
// renewals, and every fill reads the backend through the client's verified bodies. The tests observe the backend's
// journal, its body progress and the stored lifetime registry; neither the cache nor the catalog has a test hook. Each
// cache is memory-only and is given a directory holding only a sentinel, which must stay untouched.

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/values/sizes"

	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/cache"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

const (
	// crClient is the name of the fake Blob client through which every test cache reads.
	crClient = "cr-cache"
	// crSentinel is the name of the one file in a test cache's directory, which a memory-only cache must not touch.
	crSentinel = "sentinel"
	// crRegistry is the stored lifetime registry's name relative to the backend's prefix.
	crRegistry = "control/lifetimes.pb"
)

// crCache returns an open memory-only cache that reads through store, is given dir, which it must not touch, and
// counts at most waiters waiting reads at once. It registers a cleanup, which runs before the cleanups registered
// earlier, such as those of ptProtect, that closes the cache and reports a failure.
func crCache(t *testing.T, store blob.Store, dir string, waiters int) *cache.Cache {
	t.Helper()
	c, err := cache.New(t.Context(), cache.Args{
		Store: store, Directory: dir, MemoryBytes: 16 * sizes.KiB, Entries: 8, Handles: 4, Flights: 2, Waiters: waiters,
		FetchTimeout: fakeGuard,
	})
	if err != nil {
		t.Fatalf("cache.New: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), fakeGuard)
		defer cancel()
		if err := c.Close(ctx); err != nil {
			t.Errorf("closing a cache that the test left open: %v", err)
		}
	})
	return c
}

// crDir returns a fresh directory that holds only the sentinel file.
func crDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, crSentinel), []byte("cr"), 0o600); err != nil {
		t.Fatalf("crDir: %v", err)
	}
	return dir
}

// crUntouched returns a description of how dir differs from a directory that holds only the sentinel file, or "".
func crUntouched(dir string) string {
	entries, err := os.ReadDir(dir)
	switch {
	case err != nil:
		return err.Error()
	case len(entries) != 1 || entries[0].Name() != crSentinel:
		names := make([]string, 0, len(entries))
		for _, d := range entries {
			names = append(names, d.Name())
		}
		return "the directory holds " + strings.Join(names, ", ")
	}
	return ""
}

// crLeaf returns the first data file of closure, which a root that captured closure protects.
func crLeaf(t *testing.T, closure []model.ObjectRef) model.ObjectRef {
	t.Helper()
	for _, ref := range closure {
		if strings.HasSuffix(ref.Location, ".parquet") {
			return ref
		}
	}
	t.Fatal("crLeaf: the closure has no data file")
	return model.ObjectRef{}
}

// crRead returns every byte of h, read through its Reader.
func crRead(h cache.Handle) ([]byte, error) {
	return io.ReadAll(io.NewSectionReader(h.Reader(), 0, h.Size()))
}

// crGets returns the count of Blob Gets that the test caches' client made and that returned.
func crGets(e *ggEnv) int {
	return len(e.fb.journal(fakeReturned, func(r fakeRequest) bool { return r.Client == crClient && r.Op == fakeGet }))
}

// crGetOf returns a fault match of the test caches' Blob Get of rel. It calls nothing of the fake when it runs.
func crGetOf(e *ggEnv, rel string) func(fakeRequest) bool {
	on := e.fb.on(fakeGet, rel)
	return func(r fakeRequest) bool { return r.Client == crClient && on(r) }
}

// crWrites returns the count of events that are successful returns of requests that match accepts. It calls nothing
// of the fake, so an await condition may run it over the backend's journal.
func crWrites(events []fakeEvent, match func(fakeRequest) bool) int {
	n := 0
	for _, ev := range events {
		if ev.Kind == fakeReturned && ev.Err == nil && match(ev.Request) {
			n++
		}
	}
	return n
}

// crAwaitRegistry waits until at least n requests of op on the stored lifetime registry have returned successfully in
// all, failing the test after fakeGuard. Each Protect, Borrow renewal and Release holds the registry's lease, the
// lifetime gate, writes the registry once with a fakePut, then releases the gate with a fakeRelease, and sends the
// registry nothing more.
func crAwaitRegistry(t *testing.T, e *ggEnv, op fakeOp, n int) {
	t.Helper()
	match := e.fb.on(op, crRegistry)
	ctx, cancel := context.WithTimeout(t.Context(), fakeGuard)
	defer cancel()
	if err := e.fb.await(ctx, func() bool { return crWrites(e.fb.journalled, match) >= n }); err != nil {
		t.Fatalf("waiting for %d successful %v requests on the registry: %v", n, op, err)
	}
}

// crBody returns the progress of the last Get body of rel that the test caches' client opened.
func crBody(t *testing.T, e *ggEnv, rel string) fakeBodyState {
	t.Helper()
	name := e.fb.base + rel
	var found *fakeBodyState
	for _, b := range e.fb.bodyStates() {
		if b.Client == crClient && b.Name == name {
			found = &b
		}
	}
	if found == nil {
		t.Fatalf("crBody(%s): the cache's client opened no body", rel)
	}
	return *found
}

// crGated is a client of the fake backend whose Get bodies hold their Close until the test opens gate, so a test can
// observe what waits for a body's Close. Its other methods are the client's.
type crGated struct {
	// fakeStore is the client whose methods, other than Get, crGated is.
	*fakeStore
	// gate is closed by the test to let every held Close go on.
	gate chan struct{}
	// ended is done once the test ends, which also lets every held Close go on.
	ended context.Context
	// parked is closed once the first Close is held.
	parked chan struct{}

	// mu guards started.
	mu sync.Mutex
	// started reports that parked is closed.
	started bool
}

// Get opens location as the client does and wraps a returned body so that its Close is held.
func (g *crGated) Get(ctx context.Context, location string) (blob.Object, error) {
	obj, err := g.fakeStore.Get(ctx, location)
	if obj.Body != nil {
		obj.Body = &crGatedBody{ReadCloser: obj.Body, gated: g}
	}
	return obj, err
}

// park closes parked the first time.
func (g *crGated) park() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.started {
		g.started = true
		close(g.parked)
	}
}

// crGatedBody is a body of a crGated client, whose reads are the client body's.
type crGatedBody struct {
	// ReadCloser is the client's body, which Close closes once the gate opens.
	io.ReadCloser
	// gated is the client that opened the body.
	gated *crGated
}

// Close reports that it is held, waits until the test opens the gate or ends and then closes the client's body.
func (b *crGatedBody) Close() error {
	b.gated.park()
	select {
	case <-b.gated.gate:
	case <-b.gated.ended.Done():
	}
	return b.ReadCloser.Close()
}

// crResult is what one Get that a test ran as a job returned.
type crResult struct {
	// h is the handle that the Get returned, or nil.
	h cache.Handle
	// err is the Get's error.
	err error
}

// crReceive returns the next result that results delivers, failing the test, with what naming the awaited Get, if
// none arrives within fakeGuard. The bound is a failsafe against a Get that never returns, not an observation.
func crReceive(t *testing.T, results <-chan crResult, what string) crResult {
	t.Helper()
	select {
	case r := <-results:
		return r
	case <-time.After(fakeGuard):
		t.Fatalf("%s did not return within %v", what, fakeGuard)
		return crResult{}
	}
}

// TestCacheRuntimeGet checks that every Get of a real cache, hit or miss, is admitted afresh through the caller's
// cursor read root: the root authenticates the Get's own credential, checks the current READ grants and renews its
// registration, and only then does the cache deliver verified bytes. A hit reads nothing from Blob storage but is
// still refused once its grants are revoked, its credential is forgotten or another principal's, its root is closed
// or its registration expired; a key that the root did not capture is refused before any access call or Blob Get; and
// stored bytes that no longer match their digest are never delivered. No row touches the cache's directory.
func TestCacheRuntimeGet(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// hit first has the cache deliver, read and close the object once, so that the tested Get hits.
		hit bool
		// key returns the tested key; nil reads the closure's first data file.
		key func(e *ggEnv, leaf model.ObjectRef) model.ObjectKey
		// credential returns the tested credential; nil mints a fresh one of the root's principal.
		credential func(e *ggEnv, principal model.Principal) auth.Credential
		// before changes the environment or the root after any hit and before the tested Get.
		before func(t *testing.T, e *ggEnv, principal model.Principal, r *catalog.ReadRoot, leaf model.ObjectRef)
		// wantOps are the access calls of the tested Get, in order.
		wantOps []string
		// wantGets is the count of the cache's Blob Gets in the whole row.
		wantGets int
		wantErr  bool
		wantType errors.Type
		perm     rcPermanence
	}{
		{
			name:    "Success: a miss reads the object once",
			wantOps: []string{"authenticate", "read"}, wantGets: 1,
		},
		{
			name: "Success: a hit is admitted afresh and reads nothing", hit: true,
			wantOps: []string{"authenticate", "read"}, wantGets: 1,
		},
		{
			// A reader whose grants were revoked must not retry: no cached copy outlives the catalog's decision.
			name: "Error: a hit after the principal's grants were revoked", hit: true,
			before: func(_ *testing.T, e *ggEnv, principal model.Principal, _ *catalog.ReadRoot, _ model.ObjectRef) {
				e.access.policy.revoke(principal)
			},
			wantOps: []string{"authenticate", "read"}, wantGets: 1,
			wantErr: true, wantType: errors.TypeUnauthorized, perm: rcPermanent,
		},
		{
			// A caller whose credential no longer authenticates must obtain a new one, not retry the hit.
			name: "Error: a hit with a forgotten credential", hit: true,
			credential: func(e *ggEnv, principal model.Principal) auth.Credential {
				c := e.access.credential(principal)
				e.access.forget(c)
				return c
			},
			wantOps: []string{"authenticate"}, wantGets: 1,
			wantErr: true, wantType: errors.TypeUnauthenticated, perm: rcPermanent,
		},
		{
			// Another principal, even one allowed to read, never reads through a root it was not admitted to.
			name: "Error: a hit with another principal's credential", hit: true,
			credential: func(e *ggEnv, _ model.Principal) auth.Credential {
				other := newTestPrincipal()
				e.access.policy.allow(other, "read")
				return e.access.credential(other)
			},
			wantOps: []string{"authenticate"}, wantGets: 1,
			wantErr: true, wantType: errors.TypeUnauthorized, perm: rcPermanent,
		},
		{
			// A caller of a closed root must stop: no retry of the same root succeeds.
			name: "Error: a hit through a closed root", hit: true,
			before: func(t *testing.T, _ *ggEnv, _ model.Principal, r *catalog.ReadRoot, _ model.ObjectRef) {
				if err := r.Close(t.Context()); err != nil {
					t.Fatalf("Close: %v", err)
				}
			},
			wantGets: 1,
			wantErr:  true, wantType: errors.TypePreconditionFailed, perm: rcPermanent,
		},
		{
			// A cursor whose registration expired must be pinned again; a resident entry does not revive it.
			name: "Error: a hit through a root whose registration expired", hit: true,
			before: func(_ *testing.T, e *ggEnv, _ model.Principal, _ *catalog.ReadRoot, _ model.ObjectRef) {
				e.fb.clock.Advance(3 * time.Minute)
			},
			wantOps: []string{"authenticate", "read"}, wantGets: 1,
			wantErr: true, wantType: errors.TypeCursorExpired, perm: rcPermanent,
		},
		{
			// A key outside the admitted closure is the caller's error, refused before any I/O and never retried.
			name: "Error: a captured location with another digest",
			key: func(_ *ggEnv, leaf model.ObjectRef) model.ObjectKey {
				leaf.Digest[0] ^= 1
				return ptKey(leaf)
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			// As above, for a stored object that no snapshot references.
			name:    "Error: an object that the root did not capture",
			key:     func(e *ggEnv, _ model.ObjectRef) model.ObjectKey { return ptKey(e.orphan) },
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			// Damaged bytes at rest are refused permanently: a retry would read the same bytes.
			name: "Error: stored bytes that no longer match their digest",
			before: func(_ *testing.T, e *ggEnv, _ model.Principal, _ *catalog.ReadRoot, leaf model.ObjectRef) {
				rel := e.rel(leaf.Location)
				o, _ := e.fb.object(rel)
				o.Data[0] ^= 1
				e.fb.corrupt(rel, o.Data)
			},
			wantOps: []string{"authenticate", "read"}, wantGets: 1,
			wantErr: true, wantType: errors.TypeObjectUnavailable, perm: rcPermanent,
		},
	}

	for _, test := range tests {
		e := newGGEnv(t, ggOptions{})
		p := e.open()
		ggObserve(t, e, p)
		args, closure := ptCursor(e), e.head
		principal := args.Principal
		r := ptProtect(t, p, args, len(closure), 4)
		dir := crDir(t)
		c := crCache(t, e.fb.client(crClient, 1), dir, 4)
		leaf := crLeaf(t, closure)
		want, ok := e.fb.object(e.rel(leaf.Location))
		if !ok {
			t.Fatalf("TestCacheRuntimeGet(%s): %s is not stored", test.name, leaf.Location)
		}

		if test.hit {
			h, err := c.Get(t.Context(), cache.GetArgs{Key: ptKey(leaf), Root: r, Credential: e.access.credential(principal)})
			if err != nil {
				t.Fatalf("TestCacheRuntimeGet(%s): priming Get: %v", test.name, err)
			}
			if err := h.Close(); err != nil {
				t.Fatalf("TestCacheRuntimeGet(%s): priming Close: %v", test.name, err)
			}
		}
		if test.before != nil {
			test.before(t, e, principal, r, leaf)
		}
		key := ptKey(leaf)
		if test.key != nil {
			key = test.key(e, leaf)
		}
		credential := e.access.credential(principal)
		if test.credential != nil {
			credential = test.credential(e, principal)
		}
		calls0 := len(e.access.calls())

		h, err := c.Get(t.Context(), cache.GetArgs{Key: key, Root: r, Credential: credential})
		if msg := rcCheckErr(err, test.wantErr, test.wantType, test.perm); msg != "" {
			t.Errorf("TestCacheRuntimeGet(%s): %s", test.name, msg)
		}
		if got := ptOps(e.access.calls()[calls0:]); !slices.Equal(got, test.wantOps) {
			t.Errorf("TestCacheRuntimeGet(%s): the Get made access calls %v, want %v", test.name, got, test.wantOps)
		}
		if got := crGets(e); got != test.wantGets {
			t.Errorf("TestCacheRuntimeGet(%s): the cache made %d Blob Gets, want %d", test.name, got, test.wantGets)
		}
		if msg := crUntouched(dir); msg != "" {
			t.Errorf("TestCacheRuntimeGet(%s): a memory-only cache touched its directory: %s", test.name, msg)
		}
		if err != nil {
			if h != nil {
				t.Errorf("TestCacheRuntimeGet(%s): Get returned a handle beside its error", test.name)
				_ = h.Close()
			}
			continue
		}
		if got, err := crRead(h); err != nil || !bytes.Equal(got, want.Data) {
			t.Errorf("TestCacheRuntimeGet(%s): read %d bytes, %v, want the object's %d bytes", test.name, len(got), err, len(want.Data))
		}
		if h.Size() != int64(len(want.Data)) {
			t.Errorf("TestCacheRuntimeGet(%s): Size() == %d, want %d", test.name, h.Size(), len(want.Data))
		}
		for i := range 2 {
			if err := h.Close(); err != nil {
				t.Errorf("TestCacheRuntimeGet(%s): Close %d: %v", test.name, i, err)
			}
		}
	}
}

// TestCacheRuntimeHandoff checks, on one schedule over a Blob body held mid-read, that the reader whose Get started a
// fill hands the fill's protection, when it departs, to the already-admitted live borrow of another reader seated in
// the same fill. Reader A, of root R1, starts the fill, whose body parks after its first byte. Two readers of root R2,
// whose principal is another, then borrow the same key, the second once the first's renewal has released the lifetime
// gate, from a cache whose Waiters bound is two, of which A's waiting read already holds one, so exactly one of them
// is refused. Both of R2's borrows durably renewed its registration, so the refusal is the cache's waiter bound, which
// only the other R2 reader, seated beside A in the fill, can have filled. R1's Close then cancels A's borrow and, as
// the seated reader's live borrow still covers the fill, durably releases R1's registration while that one body is
// still open and unread: a Close that waited for the fill's I/O instead would wait for the held body and fail at its
// deadline. A fails as its root's Close requires. Once the body reads on, the seated reader receives exactly the
// object's verified bytes from the fill's one Blob Get, and the body is closed.
func TestCacheRuntimeHandoff(t *testing.T) {
	t.Parallel()

	e := newGGEnv(t, ggOptions{})
	p := e.open()
	ggObserve(t, e, p)
	_, live0 := ptRegistrations(t, e)
	a1, a2 := ptCursor(e), ptCursor(e)
	r1 := ptProtect(t, p, a1, len(e.head), 1)
	r2 := ptProtect(t, p, a2, len(e.head), 2)
	dir := crDir(t)
	c := crCache(t, e.fb.client(crClient, 1), dir, 2)
	leaf := crLeaf(t, e.head)
	rel := e.rel(leaf.Location)
	want, _ := e.fb.object(rel)
	armed := e.fb.arm(fakeFault{Match: crGetOf(e, rel), Body: fakeBodyStall, BodyAt: 1})

	gctx, stop := context.WithCancel(t.Context())
	g := context.Pool(t.Context()).Group()
	fromA, fromR2 := make(chan crResult, 1), make(chan crResult, 2)
	// On every path, a failure's included, the readers are canceled and joined and a handle that no check took is
	// closed before the cleanups close the cache and the roots. The last reader to leave cancels the fill, which ends
	// the held body read.
	defer func() {
		stop()
		_ = g.Wait(t.Context())
		for _, results := range []chan crResult{fromA, fromR2} {
			for len(results) > 0 {
				if r := <-results; r.h != nil {
					_ = r.h.Close()
				}
			}
		}
	}()
	get := func(r *catalog.ReadRoot, principal model.Principal, results chan<- crResult) {
		credential := e.access.credential(principal)
		g.Go(t.Context(), func(context.Context) error {
			h, err := c.Get(gctx, cache.GetArgs{Key: ptKey(leaf), Root: r, Credential: credential})
			results <- crResult{h: h, err: err}
			return nil
		})
	}

	get(r1, a1.Principal, fromA)
	armed.BodyParked()
	registry := func(op fakeOp) int { return crWrites(e.fb.events(), e.fb.on(op, crRegistry)) }
	writes, releases := registry(fakePut), registry(fakeRelease)
	// The second R2 Get starts once the first's renewal has released the lifetime gate, so the two renewals do not
	// contend for it.
	get(r2, a2.Principal, fromR2)
	crAwaitRegistry(t, e, fakeRelease, releases+1)
	get(r2, a2.Principal, fromR2)
	refused := crReceive(t, fromR2, "the first of R2's Gets")
	crAwaitRegistry(t, e, fakePut, writes+2)
	crAwaitRegistry(t, e, fakeRelease, releases+2)
	// The refused reader's caller retries once a waiting read returns. Its borrow was admitted, as R2 holds two Borrows
	// and both of its borrows renewed the registration, and while the only fill's body is held nothing is resident
	// whose handles or pins a Get could exhaust, so the error can only be the waiter bound: A's waiting read and the
	// other R2 reader's, seated in A's fill, filled it.
	if msg := rcCheckErr(refused.err, true, errors.TypeResourceExhausted, rcRetryable); msg != "" {
		t.Fatalf("TestCacheRuntimeHandoff: the refused R2 Get: %s", msg)
	}
	if refused.h != nil {
		t.Error("TestCacheRuntimeHandoff: the refused R2 Get returned a handle")
		_ = refused.h.Close()
	}

	ctx, cancel := context.WithTimeout(t.Context(), fakeGuard)
	err := r1.Close(ctx)
	cancel()
	if err != nil {
		t.Fatalf("TestCacheRuntimeHandoff: Close of R1 while the seated R2 reader's borrow covers the fill: %v", err)
	}
	if _, live := ptRegistrations(t, e); live != live0+1 {
		t.Errorf("TestCacheRuntimeHandoff: after R1's Close %d registrations are live, want only R2's: %d", live, live0+1)
	}
	if b := crBody(t, e, rel); b.Closed || b.Read >= b.Size {
		t.Errorf("TestCacheRuntimeHandoff: R1 released after the body was read or closed, not during the fill: %+v", b)
	}
	a := crReceive(t, fromA, "A's Get")
	// A's root is closing, so A must stop rather than retry the same root.
	if msg := rcCheckErr(a.err, true, errors.TypePreconditionFailed, rcPermanent); msg != "" {
		t.Errorf("TestCacheRuntimeHandoff: A's Get: %s", msg)
	}
	if a.h != nil {
		t.Error("TestCacheRuntimeHandoff: A's Get returned a handle")
		_ = a.h.Close()
	}

	armed.Resume(fakeBodyIntact)
	seated := crReceive(t, fromR2, "the seated R2 Get")
	if seated.err != nil {
		t.Fatalf("TestCacheRuntimeHandoff: the seated R2 Get: %v", seated.err)
	}
	if got, err := crRead(seated.h); err != nil || !bytes.Equal(got, want.Data) {
		t.Errorf("TestCacheRuntimeHandoff: the seated R2 reader read %d bytes, %v, want the object's %d bytes",
			len(got), err, len(want.Data))
	}
	if got := crGets(e); got != 1 {
		t.Errorf("TestCacheRuntimeHandoff: the cache made %d Blob Gets, want 1", got)
	}
	if b := crBody(t, e, rel); !b.Closed || !b.Verified {
		t.Errorf("TestCacheRuntimeHandoff: the delivered fill's body is not verified and closed: %+v", b)
	}
	if err := seated.h.Close(); err != nil {
		t.Errorf("TestCacheRuntimeHandoff: Close of the seated R2 reader's handle: %v", err)
	}
	ctx, cancel = context.WithTimeout(t.Context(), fakeGuard)
	err = r2.Close(ctx)
	cancel()
	if err != nil {
		t.Errorf("TestCacheRuntimeHandoff: Close of R2, which waits for both of its borrows: %v", err)
	}
	if _, live := ptRegistrations(t, e); live != live0 {
		t.Errorf("TestCacheRuntimeHandoff: after R2's Close %d registrations are live, want %d", live, live0)
	}
	if msg := crUntouched(dir); msg != "" {
		t.Errorf("TestCacheRuntimeHandoff: a memory-only cache touched its directory: %s", msg)
	}
}

// TestCacheRuntimeLastRoot checks, on one schedule, that a fill's last covering borrow outlives its reader until the
// fill's I/O, including the Blob body's Close, has joined. The only reader's context ends while the body is parked, so
// the reader returns Canceled and the fill is canceled; its body's Close is then held. Meanwhile the root's Close
// cannot release the registration: it fails retryably at its own deadline with the registration still live and the
// body still open. Once the body's Close goes on, the cache closes the retained borrow and a later Close of the root
// releases the registration. The cache made one Blob Get.
func TestCacheRuntimeLastRoot(t *testing.T) {
	t.Parallel()

	e := newGGEnv(t, ggOptions{})
	p := e.open()
	ggObserve(t, e, p)
	_, live0 := ptRegistrations(t, e)
	args := ptCursor(e)
	r := ptProtect(t, p, args, len(e.head), 1)
	gated := &crGated{fakeStore: e.fb.client(crClient, 1), gate: make(chan struct{}), ended: t.Context(), parked: make(chan struct{})}
	c := crCache(t, gated, crDir(t), 4)
	leaf := crLeaf(t, e.head)
	rel := e.rel(leaf.Location)
	armed := e.fb.arm(fakeFault{Match: crGetOf(e, rel), Body: fakeBodyStall, BodyAt: 1})
	credential := e.access.credential(args.Principal)

	gctx, stop := context.WithCancel(t.Context())
	var (
		h      cache.Handle
		getErr error
	)
	g := context.Pool(t.Context()).Group()
	// On every path, a failure's included, the reader is canceled and joined and its handle, if any, closed before the
	// cleanups close the cache and the root; the test's end lets a held body Close go on.
	defer func() {
		stop()
		_ = g.Wait(t.Context())
		if h != nil {
			_ = h.Close()
		}
	}()
	g.Go(t.Context(), func(context.Context) error {
		h, getErr = c.Get(gctx, cache.GetArgs{Key: ptKey(leaf), Root: r, Credential: credential})
		return nil
	})
	armed.BodyParked()
	stop()
	if err := g.Wait(t.Context()); err != nil {
		t.Fatalf("TestCacheRuntimeLastRoot: Wait: %v", err)
	}
	// The reader stopped on its own context's end, which its caller handles as its own cancellation.
	if msg := rcCheckErr(getErr, true, errors.TypeCanceled, rcAnyPermanence); msg != "" {
		t.Errorf("TestCacheRuntimeLastRoot: Get: %s", msg)
	}
	if h != nil {
		t.Error("TestCacheRuntimeLastRoot: a canceled Get returned a handle")
		_ = h.Close()
	}
	wctx, cancel := context.WithTimeout(t.Context(), fakeGuard)
	select {
	case <-gated.parked:
	case <-wctx.Done():
		cancel()
		t.Fatal("TestCacheRuntimeLastRoot: the canceled fill never closed its body")
	}
	cancel()

	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	err := r.Close(ctx)
	cancel()
	// The root's owner keeps the root and must close it again once the cache's retained borrow returns.
	if msg := rcCheckErr(err, true, errors.TypeDeadlineExceeded, rcRetryable); msg != "" {
		t.Errorf("TestCacheRuntimeLastRoot: Close while the body's Close is held: %s", msg)
	}
	if _, live := ptRegistrations(t, e); live != live0+1 {
		t.Errorf("TestCacheRuntimeLastRoot: the registration was released before the fill joined: %d live, want %d", live, live0+1)
	}
	if b := crBody(t, e, rel); b.Closed {
		t.Errorf("TestCacheRuntimeLastRoot: the body closed while its Close was held: %+v", b)
	}

	close(gated.gate)
	ctx, cancel = context.WithTimeout(t.Context(), fakeGuard)
	err = r.Close(ctx)
	cancel()
	if err != nil {
		t.Errorf("TestCacheRuntimeLastRoot: Close after the fill joined: %v", err)
	}
	if _, live := ptRegistrations(t, e); live != live0 {
		t.Errorf("TestCacheRuntimeLastRoot: after the root's Close %d registrations are live, want %d", live, live0)
	}
	if b := crBody(t, e, rel); !b.Closed {
		t.Errorf("TestCacheRuntimeLastRoot: the root released before the body closed: %+v", b)
	}
	if got := crGets(e); got != 1 {
		t.Errorf("TestCacheRuntimeLastRoot: the cache made %d Blob Gets, want 1", got)
	}
}

// TestCacheRuntimeHeld checks that a delivered handle reads only while the borrow it owns protects the object: a read
// past the borrow's own stop on the Store's clock, a read once the root's Close has started and a read through a
// closed handle all fail as their callers must handle them, without bytes. While the handle is open its root's Close
// cannot release the registration, and once the handle is closed the root's Close releases it. The handle's Size
// stays available after its Close.
func TestCacheRuntimeHeld(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// before changes the clock, the root or the handle after the handle was delivered.
		before   func(t *testing.T, e *ggEnv, live0 int, r *catalog.ReadRoot, h cache.Handle)
		wantErr  bool
		wantType errors.Type
		perm     rcPermanence
	}{
		{name: "Success: a read while the borrow is live"},
		{
			// A holder whose borrow lapsed while the registration may live must Get again, not give up.
			name: "Error: a read past the borrow's own stop",
			before: func(_ *testing.T, e *ggEnv, _ int, _ *catalog.ReadRoot, _ cache.Handle) {
				e.fb.clock.Advance(65 * time.Second)
			},
			wantErr: true, wantType: errors.TypeTemporaryUnavailable, perm: rcRetryable,
		},
		{
			// A holder whose root is closing must stop: no retry through the same root succeeds.
			name: "Error: a read once the root's Close started",
			before: func(t *testing.T, e *ggEnv, live0 int, r *catalog.ReadRoot, _ cache.Handle) {
				ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
				defer cancel()
				// The owner whose Close timed out still owns the root and must retry the Close.
				if msg := rcCheckErr(r.Close(ctx), true, errors.TypeDeadlineExceeded, rcRetryable); msg != "" {
					t.Errorf("Close while a handle is open: %s", msg)
				}
				if _, live := ptRegistrations(t, e); live != live0+1 {
					t.Errorf("an open handle's registration was released: %d live, want %d", live, live0+1)
				}
			},
			wantErr: true, wantType: errors.TypePreconditionFailed, perm: rcPermanent,
		},
		{
			// A read through a closed handle is the holder's error, never retried.
			name: "Error: a read through a closed handle",
			before: func(t *testing.T, _ *ggEnv, _ int, _ *catalog.ReadRoot, h cache.Handle) {
				if err := h.Close(); err != nil {
					t.Errorf("Close: %v", err)
				}
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
	}

	for _, test := range tests {
		e := newGGEnv(t, ggOptions{})
		p := e.open()
		ggObserve(t, e, p)
		_, live0 := ptRegistrations(t, e)
		args := ptCursor(e)
		r := ptProtect(t, p, args, len(e.head), 1)
		c := crCache(t, e.fb.client(crClient, 1), crDir(t), 4)
		leaf := crLeaf(t, e.head)
		want, _ := e.fb.object(e.rel(leaf.Location))
		h, err := c.Get(t.Context(), cache.GetArgs{Key: ptKey(leaf), Root: r, Credential: e.access.credential(args.Principal)})
		if err != nil {
			t.Fatalf("TestCacheRuntimeHeld(%s): Get: %v", test.name, err)
		}
		if test.before != nil {
			test.before(t, e, live0, r, h)
		}

		buf := make([]byte, h.Size())
		n, err := h.Reader().ReadAt(buf, 0)
		if err == io.EOF {
			err = nil
		}
		if msg := rcCheckErr(err, test.wantErr, test.wantType, test.perm); msg != "" {
			t.Errorf("TestCacheRuntimeHeld(%s): ReadAt: %s", test.name, msg)
		}
		switch {
		case err != nil && n != 0:
			t.Errorf("TestCacheRuntimeHeld(%s): a refused read returned %d bytes", test.name, n)
		case err == nil && !bytes.Equal(buf[:n], want.Data):
			t.Errorf("TestCacheRuntimeHeld(%s): read %d bytes, want the object's %d bytes", test.name, n, len(want.Data))
		}

		if err := h.Close(); err != nil {
			t.Errorf("TestCacheRuntimeHeld(%s): Close: %v", test.name, err)
		}
		if h.Size() != int64(len(want.Data)) {
			t.Errorf("TestCacheRuntimeHeld(%s): Size() after Close == %d, want %d", test.name, h.Size(), len(want.Data))
		}
		ctx, cancel := context.WithTimeout(t.Context(), fakeGuard)
		err = r.Close(ctx)
		cancel()
		if err != nil {
			t.Errorf("TestCacheRuntimeHeld(%s): Close of the root after the handle's Close: %v", test.name, err)
		}
		if _, live := ptRegistrations(t, e); live != live0 {
			t.Errorf("TestCacheRuntimeHeld(%s): after the root's Close %d registrations are live, want %d", test.name, live, live0)
		}
	}
}
