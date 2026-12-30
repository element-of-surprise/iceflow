package catalog_test

import (
	"crypto/sha256"
	"testing"
	"time"
	"uuid"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/service/cache"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"google.golang.org/protobuf/proto"
)

// cursorProvider opens an actual Store attached to a private dispatcher over e's existing catalog.
// recover reads the durable provider state using clients distinct from those used by the attached process.
func cursorProvider(t *testing.T, e *ggEnv, leases int) (*catalog.Store, func() error, func() [5]int64) {
	t.Helper()
	s, recoverPool, balance, _ := restartableProvider(t, e, leases)
	return s, recoverPool, balance
}

// restartableProvider also supplies a single cold restart over the same provider and catalog objects. Restart
// first closes the original Store, then starts a fresh recovery domain without copying any attachment receipts.
func restartableProvider(t *testing.T, e *ggEnv, leases int) (*catalog.Store, func() error, func() [5]int64, func() (*catalog.Store, error)) {
	t.Helper()
	return providerWithDeps(t, e, leases, e.args("").Dependencies)
}

// providerWithDeps uses deps for catalog checks and replaces only its dispatcher with the limited attachment.
func providerWithDeps(t *testing.T, e *ggEnv, leases int, deps catalog.Dependencies) (*catalog.Store, func() error, func() [5]int64, func() (*catalog.Store, error)) {
	t.Helper()
	ctx := t.Context()
	const pool = "pool.pb"
	cells := newFakeBlob(t, "provider", "p")
	cells.seed(pool, chMarshal(t, &dispatch.ScopeCells{FormatVersion: 1, Account: e.scope.Account, Container: e.scope.Container, Prefix: e.scope.Prefix, Capacity: e.capacity}))
	p := catalog.ProbeScopePool(cells.client("p", 1), e.fb.client("recover", 1), cells.location(pool), e.scope, e.capacity)
	d := catalog.ProbeIdentityDomain(p)
	if err := catalog.ProbeStartIdentity(d, ctx); err != nil {
		t.Fatal(err)
	}
	open := func(dispatcher storeIdentityDispatch) (*catalog.Store, error) {
		args := e.args(uuid.New().String())
		args.Dependencies = deps
		args.Dependencies.Control = dispatcher
		s, err := catalog.New(ctx, args)
		if err != nil {
			return nil, err
		}
		t.Cleanup(func() {
			if err := s.Close(context.Background()); err != nil {
				t.Error(err)
			}
		})
		s.SetTestClock(e.fb.clock.Now, func(ctx context.Context, d time.Duration) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			e.fb.clock.Advance(d)
			return nil
		})
		return s, nil
	}
	s, err := open(func(a catalog.ControlAttachArgs) (catalog.ControlClient, error) {
		return catalog.ProbeBindDispatch(d, ctx, a, e.fb.client("borrow", leases))
	})
	if err != nil {
		t.Fatal(err)
	}
	p2 := catalog.ProbeScopePool(cells.client("restart", 1), e.fb.client("restart", 1), cells.location(pool), e.scope, e.capacity)
	balance := func() [5]int64 {
		b, err := catalog.ProbeScopeBalance(ctx, p2)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	restart := func() (*catalog.Store, error) {
		if err := s.Close(ctx); err != nil {
			return nil, err
		}
		fresh := catalog.ProbeIdentityDomain(p2)
		if err := catalog.ProbeStartIdentity(fresh, ctx); err != nil {
			return nil, err
		}
		return open(func(a catalog.ControlAttachArgs) (catalog.ControlClient, error) {
			return catalog.ProbeBindDispatch(fresh, ctx, a, e.fb.client("cold-store", leases))
		})
	}
	return s, func() error { return catalog.ProbeRecoverPool(p2, ctx) }, balance, restart
}

// TestCursorBorrowStore requires each borrow to install a durable registry successor. Later renewals do
// not extend an earlier borrow, and neither restart nor release can erase a dropped renewal's evidence.
func TestCursorBorrowStore(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		reply   fakeReply
		wantErr bool
	}{
		{"Success: two borrows with independent expiries", fakeAnswered, false},
		{"Success: borrow after lost renewal acknowledgement", fakeLost, false},
		{"Error: dropped renewal grants no borrow and prevents unverified removal", fakeDropped, true},
	}
	for _, test := range tests {
		ctx := t.Context()
		e := newGGEnv(t, ggOptions{})
		const registry = crRegistry
		s, recoverPool, _ := cursorProvider(t, e, 4)
		pin := ptCursor(e)
		root, err := s.Protect(ctx, catalog.ProtectArgs{Pin: pin, Objects: len(e.head), Borrows: 2})
		if err != nil {
			t.Fatalf("%s: Protect: %v", test.name, err)
		}
		before, _ := e.fb.object(registry)
		e.fb.arm(fakeFault{Match: e.fb.on(fakePut, registry), Reply: test.reply})
		key := ptKey(e.head[0])
		first, err := root.Borrow(ctx, key, e.access.credential(pin.Principal))
		if (err != nil) != test.wantErr || (first == nil) != test.wantErr {
			t.Fatalf("%s: Borrow %v, %v", test.name, first, err)
		}
		if err := recoverPool(); (err != nil) != test.wantErr {
			t.Fatalf("%s: renewal recovery: %v", test.name, err)
		}
		want := 2
		if !test.wantErr {
			e.fb.clock.Advance(30 * time.Second)
			second, err := root.Borrow(ctx, key, e.access.credential(pin.Principal))
			if err != nil {
				first.Close()
				t.Fatalf("%s: second borrow: %v", test.name, err)
			}
			e.fb.clock.Advance(35 * time.Second)
			live1, live2 := first.Live(), second.Live()
			first.Close()
			second.Close()
			if live1 || !live2 {
				t.Fatalf("%s: fixed borrow expiries: live %v, %v", test.name, live1, live2)
			}
			want += 2
		}
		if err := root.Close(ctx); (err != nil) != test.wantErr {
			t.Fatalf("%s: release: %v", test.name, err)
		}
		if err := recoverPool(); (err != nil) != test.wantErr {
			t.Fatalf("%s: release recovery: %v", test.name, err)
		}
		puts := e.fb.journal(fakeSent, func(r fakeRequest) bool { return r.Client == "borrow" && e.fb.on(fakePut, registry)(r) })
		if len(puts) != want || puts[1].Request.IfMatch != before.ETag || puts[1].Request.Lease == puts[0].Request.Lease ||
			len(e.fb.journal(fakeSent, func(r fakeRequest) bool { return r.Client == "restart" && r.Op == fakePut })) != 0 {
			t.Fatalf("%s: unexpected physical registry writes: %v", test.name, puts)
		}
	}
}

// TestCacheRuntimeDispatcher requires both a fill and a resident hit to renew through the durable
// dispatcher. An unresolved renewal on the hit exposes no bytes and starts no replacement fill.
func TestCacheRuntimeDispatcher(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		reply   fakeReply
		wantErr bool
	}{
		{"Success: resident hit after lost renewal acknowledgement", fakeLost, false},
		{"Error: dropped renewal on resident hit", fakeDropped, true},
	}
	for _, test := range tests {
		ctx := t.Context()
		e := newGGEnv(t, ggOptions{})
		s, recoverPool, _ := cursorProvider(t, e, 4)
		pin := ptCursor(e)
		root, err := s.Protect(ctx, catalog.ProtectArgs{Pin: pin, Objects: len(e.head), Borrows: 1})
		if err != nil {
			t.Fatal(err)
		}
		c := crCache(t, e.fb.client(crClient, 1), crDir(t), 2)
		leaf := crLeaf(t, e.head)
		revision := ptRevision(t, e)
		for i := range 2 {
			if i == 1 {
				e.fb.clock.Advance(5 * time.Second)
				e.fb.arm(fakeFault{Match: e.fb.on(fakePut, crRegistry), Reply: test.reply})
			}
			h, err := c.Get(ctx, cache.GetArgs{Root: root, Key: ptKey(leaf), Credential: e.access.credential(pin.Principal)})
			wantErr := i == 1 && test.wantErr
			if (err != nil) != wantErr || (h == nil) != wantErr {
				t.Fatalf("%s: Get %d: %v, %v", test.name, i, h, err)
			}
			if h != nil {
				revision++
				data, err := crRead(h)
				closeErr := h.Close()
				if err != nil || closeErr != nil || sha256.Sum256(data) != leaf.Digest {
					t.Fatalf("%s: handle %d: read %v, close %v or wrong digest", test.name, i, err, closeErr)
				}
			}
		}
		if crGets(e) != 1 || ptRevision(t, e) != revision {
			t.Fatalf("%s: wrong fill or renewal count", test.name)
		}
		if err := recoverPool(); (err != nil) != test.wantErr {
			t.Fatalf("%s: recover hit: %v", test.name, err)
		}
		if err := root.Close(ctx); (err != nil) != test.wantErr {
			t.Fatalf("%s: close: %v", test.name, err)
		}
	}
}

// TestCursorRenewalSelector renews one of two readers whose common absolute deadline caps both expiries.
// Only the registry revision changes on the wire; the other reader must not consume a renewal receipt.
func TestCursorRenewalSelector(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	e := newGGEnv(t, ggOptions{})
	s, recoverPool, _ := cursorProvider(t, e, 24)
	call := ptCursor(e)
	call.Deadline = e.fb.clock.Now().Add(45 * time.Second)
	first, err := s.Pin(ctx, call)
	if err != nil {
		t.Fatal(err)
	}
	if err := recoverPool(); err != nil {
		t.Fatal(err)
	}
	second, err := s.Pin(ctx, call)
	if err != nil {
		t.Fatal(err)
	}
	before := ggRegistry(t, e)
	fresh, err := s.Renew(ctx, second.Registration)
	if err != nil || fresh.ID != second.Registration.ID {
		t.Fatalf("renew selected registration: %v, %v", fresh, err)
	}
	after := ggRegistry(t, e)
	before.Revision++
	if !proto.Equal(before, after) {
		t.Fatal("deadline-capped renewal changed more than the revision")
	}
	for i := 1; i < 16; i++ {
		if _, err := s.Renew(ctx, second.Registration); err != nil {
			t.Fatalf("renewal %d: %v", i+1, err)
		}
	}
	full := ptRevision(t, e)
	if _, err := s.Renew(ctx, second.Registration); fakeTypeOf(err) != errors.TypeResourceExhausted || ptRevision(t, e) != full {
		t.Fatalf("full renewal history should refuse without writing: %v", err)
	}
	if _, err := s.Renew(ctx, first.Registration); err != nil {
		t.Fatalf("other cursor lost its own renewal capacity: %v", err)
	}
	if err := s.Release(ctx, catalog.ReleaseArgs{Registration: first.Registration}); err != nil {
		t.Fatal(err)
	}
	if err := s.Release(ctx, catalog.ReleaseArgs{Registration: fresh}); err != nil {
		t.Fatal(err)
	}
	if err := recoverPool(); err != nil {
		t.Fatal(err)
	}
}
