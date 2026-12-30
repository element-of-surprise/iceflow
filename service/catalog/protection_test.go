package catalog_test

// Focused tests of read-root protection on actual catalog processes of the gg environment. Store.Protect admits a
// cursor through Pin's own path and captures its exact closure, and refuses a durable read and a writer before any
// I/O; each ReadRoot.Borrow authenticates a fresh credential, checks the current grants and durably renews the
// registration; each ReadBorrow protects only until its own renewal's fixed stop; and ReadRoot.Close waits for every
// borrow before it releases the registration once. The registry, access log, Blob journal and manual clock that the
// tests observe are the fixture's own; the catalog has no test hook.

import (
	"crypto/sha256"
	"slices"
	"testing"
	"time"

	"github.com/gostdlib/base/values/immutable"
	"google.golang.org/grpc/metadata"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// ptRegistrations returns the counts of all registrations and of live registrations in e's stored lifetime registry.
func ptRegistrations(t *testing.T, e *ggEnv) (all, live int) {
	t.Helper()
	for _, g := range ggRegistry(t, e).GetRegistrations() {
		all++
		if g.GetState() == storage.RegistrationState_REGISTRATION_STATE_LIVE {
			live++
		}
	}
	return all, live
}

// ptRevision returns the revision of e's stored lifetime registry, which every durable registry write advances.
func ptRevision(t *testing.T, e *ggEnv) uint64 {
	t.Helper()
	return ggRegistry(t, e).GetRevision()
}

// ptKey returns the complete key of ref: its literal location and its digest.
func ptKey(ref model.ObjectRef) model.ObjectKey {
	return model.NewObjectKey(ref.Location, ref.Digest)
}

// repeatedObject repeats the first resolved object with a caller-selected length adjustment.
type repeatedObject struct {
	catalog.ClosureResolver
	extra int64
}

// Resolve preserves the underlying closure and appends the repeated observation to a nonempty result.
func (r repeatedObject) Resolve(ctx context.Context, args catalog.ClosureArgs) (immutable.Slice[catalog.ClosureObject], error) {
	objects, err := r.ClosureResolver.Resolve(ctx, args)
	if err != nil || objects.Len() == 0 {
		return objects, err
	}
	o := objects.Get(0)
	o.Ref.Size += r.extra
	return immutable.NewSlice(append(objects.Copy(), o)), nil
}

// TestPinRepeatedObject checks that inconsistent observed lengths prevent registration without read-root capture.
func TestPinRepeatedObject(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		extra   int64
		wantErr bool
	}{
		{name: "Success: repeated exact observation"},
		{name: "Error: repeated location has a different length", extra: 1, wantErr: true},
	}
	for _, test := range tests {
		e := newGGEnv(t, ggOptions{})
		p, err := ggAttach(e, func(args *catalog.NewArgs) {
			args.Dependencies.Closure = repeatedObject{args.Dependencies.Closure, test.extra}
		})
		if err != nil {
			t.Fatal(err)
		}
		before := ptRevision(t, e)
		pin, err := p.s.Pin(t.Context(), ptCursor(e))
		if (err != nil) != test.wantErr || pin.Registration.ID.IsZero() != test.wantErr ||
			test.wantErr && (rcCheckErr(err, true, errors.TypeCorruptMetadata, rcPermanent) != "" || ptRevision(t, e) != before) {
			t.Fatalf("%s: registration %v, revisions %d -> %d, error %v", test.name, pin.Registration.ID, before, ptRevision(t, e), err)
		}
	}
}

// ptOps returns the operations of calls, in order.
func ptOps(calls []rcAccessCall) []string {
	ops := make([]string, 0, len(calls))
	for _, c := range calls {
		ops = append(ops, c.Op)
	}
	return ops
}

// ptCursor returns the arguments of a cursor of S2 whose sources are the orders v2 and items tables, so that its
// captured closure is exactly e.head.
func ptCursor(e *ggEnv) catalog.PinArgs {
	return e.cursor(2, e.tables.OrdersV2.TableID, e.tables.Items.TableID)
}

// ptProtect has p protect the cursor args with room for objects closure objects and borrows borrows, failing the
// test unless it succeeds. It registers a cleanup, which runs before the process's own, that closes the root and
// reports a failure; a root that the test already closed returns nil there.
func ptProtect(t *testing.T, p rcProcess, args catalog.PinArgs, objects, borrows int) *catalog.ReadRoot {
	t.Helper()
	r, err := p.s.Protect(t.Context(), catalog.ProtectArgs{Pin: args, Objects: objects, Borrows: borrows})
	if err != nil {
		t.Fatalf("Protect: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), fakeGuard)
		defer cancel()
		if err := r.Close(ctx); err != nil {
			t.Errorf("closing a read root that the test left open: %v", err)
		}
	})
	return r
}

// TestReadRootPage checks page admission independently of any object selection. A replay needs the original
// principal's fresh credential and current grants; its lease competes with object borrows and never outlives
// its own renewal, even if a later object borrow extends the registration.
func TestReadRootPage(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	e := newGGEnv(t, ggOptions{})
	p := e.open()
	ggObserve(t, e, p)
	args := ptCursor(e)
	r := ptProtect(t, p, args, len(e.head), 2)
	cred := e.access.credential(args.Principal)
	rev := ptRevision(t, e)
	other := newTestPrincipal()
	e.access.policy.allow(other, "read")
	if page, err := r.BorrowPage(ctx, e.access.credential(other)); page != nil || fakeTypeOf(err) != errors.TypeUnauthorized || ptRevision(t, e) != rev {
		t.Fatal("foreign credential renewed page registration", err)
	}
	mark := len(e.access.calls())
	page, err := r.BorrowPage(ctx, cred)
	if err != nil {
		t.Fatal(err)
	}
	defer page.Close()
	if err := page.Check(ctx); err != nil || ptRevision(t, e) <= rev || !slices.Equal(ptOps(e.access.calls()[mark:]), []string{"authenticate", "read"}) {
		t.Fatal("page not authenticated, authorized and renewed", err)
	}
	e.fb.clock.Advance(30 * time.Second)
	object, err := r.Borrow(ctx, ptKey(e.head[0]), cred)
	if err != nil {
		t.Fatal(err)
	}
	defer object.Close()
	if extra, err := r.BorrowPage(ctx, cred); extra != nil || fakeTypeOf(err) != errors.TypeResourceExhausted {
		t.Fatal("page escaped shared reference bound", err)
	}
	e.fb.clock.Advance(35 * time.Second)
	if err := page.Check(ctx); fakeTypeOf(err) != errors.TypeTemporaryUnavailable || !object.Live() {
		t.Fatal("page inherited object's later renewal", err)
	}
	page.Close()
	rev = ptRevision(t, e)
	e.access.policy.revoke(args.Principal)
	if replay, err := r.BorrowPage(ctx, cred); replay != nil || fakeTypeOf(err) != errors.TypeUnauthorized || ptRevision(t, e) != rev {
		t.Fatal("old admission authorized replay after withdrawal", err)
	}
}

// TestReadRootRequestContext checks that a lease outlives the opening RPC without carrying its metadata.
func TestReadRootRequestContext(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	e := newGGEnv(t, ggOptions{})
	p := e.open()
	ggObserve(t, e, p)
	args := ptCursor(e)
	open, cancel := context.WithCancel(metadata.NewIncomingContext(ctx, metadata.Pairs("authorization", "fixture")))
	defer cancel()
	root, err := p.s.Protect(open, catalog.ProtectArgs{Pin: args, Objects: len(e.head), Borrows: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := root.Close(ctx); err != nil {
			t.Error(err)
		}
	}()
	cancel()
	lease, err := root.BorrowPage(ctx, e.access.credential(args.Principal))
	if err != nil {
		t.Fatal(err)
	}
	defer lease.Close()
	if md, ok := metadata.FromIncomingContext(lease.Context()); ok || len(md) != 0 || lease.Context().Err() != nil {
		t.Fatal("lease inherited opening RPC metadata or cancellation")
	}
}

// TestReadRootSourceFreePage admits a fetch with no object key or source table, checks that closing the root
// cancels the lease but cannot release its registration until the fetch returns the counted reference.
func TestReadRootSourceFreePage(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	e := newGGEnv(t, ggOptions{})
	p := e.open()
	ggObserve(t, e, p)
	args := e.cursor(2)
	r := ptProtect(t, p, args, 1, 1)
	page, err := r.BorrowPage(ctx, e.access.credential(args.Principal))
	if err != nil {
		t.Fatal(err)
	}
	defer page.Close()
	wait, cancel := context.WithCancel(ctx)
	cancel()
	if err := r.Close(wait); fakeTypeOf(err) != errors.TypeCanceled {
		t.Fatal("close did not have to join fetch", err)
	}
	if page.Context().Err() == nil || fakeTypeOf(page.Check(ctx)) != errors.TypePreconditionFailed {
		t.Fatal("closing root left the page deliverable")
	}
	if _, live := ptRegistrations(t, e); live != 1 {
		t.Fatal("closing root released before the page holder returned")
	}
	page.Close()
	if err := r.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if _, live := ptRegistrations(t, e); live != 0 {
		t.Fatal("registration still live after the join")
	}
}

// ptDurable returns the arguments of a durable read through p, with an identity that p issued, whose plan reads only
// the items table and whose principal is granted reads and execution. Protect refuses them by their kind.
func ptDurable(t *testing.T, e *ggEnv, p rcProcess) catalog.PinArgs {
	t.Helper()
	principal := newTestPrincipal()
	e.access.policy.allow(principal, "read", model.KindExecute)
	now := e.fb.clock.Now()
	cmd := rtQuery(t, principal, now.Add(9*time.Minute))
	id, err := p.s.Identify(t.Context(), catalog.IdentityArgs{
		Command: cmd, Credential: e.access.credential(principal), Deadline: now.Add(5 * time.Minute),
	})
	if err != nil {
		t.Fatalf("ptDurable: Identify: %v", err)
	}
	items := e.tables.Items
	plan := &catalog.ExecutionPlan{
		Sets: model.EffectiveSets{
			Reads:       immutable.NewSlice([]model.TableID{items.TableID}),
			Definitions: immutable.NewMap(map[model.TableID]model.Digest{items.TableID: sha256.Sum256([]byte("pt definition"))}),
		},
		Bindings: immutable.NewMap(map[model.TableName]model.TableID{model.NewTableName(items.Namespace, items.Table): items.TableID}),
	}
	return catalog.PinArgs{
		Kind: catalog.PinDurableRead, Deadline: id.Deadline, Credential: e.access.credential(principal),
		Identity: &id, Command: cmd, Plan: plan,
	}
}

// TestProtect checks that Protect admits a cursor through Pin's own path and captures exactly the closure of its
// sources in its snapshot: it writes one live registration, every object of that closure and no other object can be
// borrowed, each borrow returns exactly its closure reference, and Close releases the registration. A durable read
// with an issued identity, a writer, an unknown kind, a bound that is not positive, a credential of another principal
// and a closure larger than the object bound are refused without writing any registration, so a caller that Protect
// refused never owes a release; the kind and bound refusals also precede every access call and Blob request.
func TestProtect(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// edit changes the valid cursor arguments, whose object bound is exactly the closure's size.
		edit func(t *testing.T, e *ggEnv, p rcProcess, args *catalog.ProtectArgs)
		// quiet requires the refusal to make no access call and no Blob request.
		quiet    bool
		wantErr  bool
		wantType errors.Type
		perm     rcPermanence
	}{
		{name: "Success: an object bound of exactly the closure's size captures the closure"},
		{
			name: "Error: a head with multiple sources",
			edit: func(_ *testing.T, _ *ggEnv, _ rcProcess, args *catalog.ProtectArgs) {
				args.Head = &catalog.TableHead{}
			},
			quiet: true, wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: a head cannot follow the current snapshot implicitly",
			edit: func(_ *testing.T, _ *ggEnv, _ rcProcess, args *catalog.ProtectArgs) {
				args.Pin.Sources = immutable.NewSlice([]model.TableID{args.Pin.Sources.Get(0)})
				args.Pin.Snapshot = model.SnapshotID{}
				args.Head = &catalog.TableHead{}
			},
			quiet: true, wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			// A caller that needs a durable read's result must pin and complete it itself: no retry makes it a root.
			name: "Error: a durable read with an issued identity is not a read root",
			edit: func(t *testing.T, e *ggEnv, p rcProcess, args *catalog.ProtectArgs) {
				args.Pin = ptDurable(t, e, p)
			},
			quiet: true, wantErr: true, wantType: errors.TypeUnsupportedOperation, perm: rcPermanent,
		},
		{
			// As above, for a writer.
			name: "Error: a writer's registration is not a read root",
			edit: func(_ *testing.T, _ *ggEnv, _ rcProcess, args *catalog.ProtectArgs) {
				args.Pin.Kind = catalog.PinWriter
			},
			quiet: true, wantErr: true, wantType: errors.TypeUnsupportedOperation, perm: rcPermanent,
		},
		{
			name: "Error: an unknown pin kind",
			edit: func(_ *testing.T, _ *ggEnv, _ rcProcess, args *catalog.ProtectArgs) {
				args.Pin.Kind = catalog.PinUnknown
			},
			quiet: true, wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name:  "Error: no object bound",
			edit:  func(_ *testing.T, _ *ggEnv, _ rcProcess, args *catalog.ProtectArgs) { args.Objects = 0 },
			quiet: true, wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name:  "Error: a negative borrow bound",
			edit:  func(_ *testing.T, _ *ggEnv, _ rcProcess, args *catalog.ProtectArgs) { args.Borrows = -1 },
			quiet: true, wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name:    "Error: a closure of one object more than the object bound",
			edit:    func(_ *testing.T, e *ggEnv, _ rcProcess, args *catalog.ProtectArgs) { args.Objects = len(e.head) - 1 },
			wantErr: true, wantType: errors.TypeResourceExhausted, perm: rcPermanent,
		},
		{
			name: "Error: a credential of another principal",
			edit: func(_ *testing.T, e *ggEnv, _ rcProcess, args *catalog.ProtectArgs) {
				args.Pin.Credential = e.access.credential(newTestPrincipal())
			},
			wantErr: true, wantType: errors.TypeUnauthorized, perm: rcPermanent,
		},
	}

	for _, test := range tests {
		e := newGGEnv(t, ggOptions{})
		p := e.open()
		ggObserve(t, e, p)
		args := catalog.ProtectArgs{Pin: ptCursor(e), Objects: len(e.head), Borrows: 1}
		if test.edit != nil {
			test.edit(t, e, p, &args)
		}
		all0, live0 := ptRegistrations(t, e)
		calls0, mark := len(e.access.calls()), len(e.fb.events())

		r, err := p.s.Protect(t.Context(), args)
		if msg := rcCheckErr(err, test.wantErr, test.wantType, test.perm); msg != "" {
			t.Errorf("TestProtect(%s): %s", test.name, msg)
			if r != nil {
				_ = r.Close(t.Context())
			}
			continue
		}
		if test.quiet {
			if calls, events := len(e.access.calls())-calls0, len(e.fb.events())-mark; calls != 0 || events != 0 {
				t.Errorf("TestProtect(%s): the refusal made %d access calls and %d Blob journal entries, want none",
					test.name, calls, events)
			}
		}
		if err != nil {
			// A refused caller owns no registration and so never releases one; a written one would be leaked.
			if r != nil {
				t.Errorf("TestProtect(%s): Protect returned a root beside its error", test.name)
			}
			if all, live := ptRegistrations(t, e); all != all0 || live != live0 {
				t.Errorf("TestProtect(%s): a refused Protect changed the registrations from %d (%d live) to %d (%d live)",
					test.name, all0, live0, all, live)
			}
			continue
		}
		if _, live := ptRegistrations(t, e); live != live0+1 {
			t.Errorf("TestProtect(%s): Protect left %d live registrations, want %d", test.name, live, live0+1)
		}
		for _, ref := range e.head {
			b, err := r.Borrow(t.Context(), ptKey(ref), e.access.credential(args.Pin.Principal))
			if err != nil {
				t.Errorf("TestProtect(%s): Borrow of captured %s: %v", test.name, ref.Location, err)
				continue
			}
			if got := b.Object(); got != ref {
				t.Errorf("TestProtect(%s): Borrow of %s returned object %+v, want its closure reference %+v",
					test.name, ref.Location, got, ref)
			}
			b.Close()
		}
		for _, ref := range append([]model.ObjectRef{e.orphan}, e.v1Only...) {
			_, err := r.Borrow(t.Context(), ptKey(ref), e.access.credential(args.Pin.Principal))
			// A cache that borrows an object outside the admitted closure must be refused before any I/O, as a request
			// that no retry fixes.
			if msg := rcCheckErr(err, true, errors.TypeInvalidArgument, rcPermanent); msg != "" {
				t.Errorf("TestProtect(%s): Borrow of uncaptured %s: %s", test.name, ref.Location, msg)
			}
		}
		if err := r.Close(t.Context()); err != nil {
			t.Errorf("TestProtect(%s): Close: %v", test.name, err)
		}
		if _, live := ptRegistrations(t, e); live != live0 {
			t.Errorf("TestProtect(%s): Close left %d live registrations, want %d", test.name, live, live0)
		}
	}
}

// TestReadRootBorrow checks that every Borrow is a fresh admission: it authenticates its own credential as the root's
// principal, checks the current READ grants and durably renews the registration, so a captured key with a fresh
// credential is granted a live borrow of exactly its closure reference. A key that the root did not capture is refused
// before any access call; a credential of another principal, a forgotten credential, revoked grants, an unavailable
// policy and a closed root are refused as they are classified. Each borrow on a root of one reference is followed by
// the root's Close, which succeeds within its bound only if no refused borrow kept that reference.
func TestReadRootBorrow(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// key returns the borrowed key; nil borrows the first object of the closure.
		key func(e *ggEnv) model.ObjectKey
		// credential returns the borrow's credential; nil mints a fresh one of the root's principal.
		credential func(e *ggEnv, principal model.Principal) auth.Credential
		// before changes the environment or the root after Protect and before the borrow.
		before func(t *testing.T, e *ggEnv, principal model.Principal, r *catalog.ReadRoot)
		// wantOps are the access calls that the borrow makes, in order.
		wantOps  []string
		wantErr  bool
		wantType errors.Type
		perm     rcPermanence
	}{
		{
			name:    "Success: a captured key with a fresh credential of the root's principal",
			wantOps: []string{"authenticate", "read"},
		},
		{
			name:    "Error: an unreferenced object that the root did not capture",
			key:     func(e *ggEnv) model.ObjectKey { return ptKey(e.orphan) },
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: a captured location with another digest",
			key: func(e *ggEnv) model.ObjectKey {
				ref := e.head[0]
				ref.Digest[0] ^= 1
				return ptKey(ref)
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: a credential of another principal, which the policy allows to read",
			credential: func(e *ggEnv, _ model.Principal) auth.Credential {
				other := newTestPrincipal()
				e.access.policy.allow(other, "read")
				return e.access.credential(other)
			},
			wantOps: []string{"authenticate"},
			wantErr: true, wantType: errors.TypeUnauthorized, perm: rcPermanent,
		},
		{
			name: "Error: a forgotten credential",
			credential: func(e *ggEnv, principal model.Principal) auth.Credential {
				c := e.access.credential(principal)
				e.access.forget(c)
				return c
			},
			wantOps: []string{"authenticate"},
			wantErr: true, wantType: errors.TypeUnauthenticated, perm: rcPermanent,
		},
		{
			name: "Error: grants revoked after Protect",
			before: func(_ *testing.T, e *ggEnv, principal model.Principal, _ *catalog.ReadRoot) {
				e.access.policy.revoke(principal)
			},
			wantOps: []string{"authenticate", "read"},
			wantErr: true, wantType: errors.TypeUnauthorized, perm: rcPermanent,
		},
		{
			name: "Error: an unavailable access policy",
			before: func(_ *testing.T, e *ggEnv, _ model.Principal, _ *catalog.ReadRoot) {
				e.access.policy.unavailable(1)
			},
			wantOps: []string{"authenticate", "read"},
			wantErr: true, wantType: errors.TypeTemporaryUnavailable, perm: rcRetryable,
		},
		{
			name: "Error: a closed root",
			before: func(t *testing.T, _ *ggEnv, _ model.Principal, r *catalog.ReadRoot) {
				if err := r.Close(t.Context()); err != nil {
					t.Fatalf("Close: %v", err)
				}
			},
			wantErr: true, wantType: errors.TypePreconditionFailed, perm: rcPermanent,
		},
	}

	for _, test := range tests {
		e := newGGEnv(t, ggOptions{})
		p := e.open()
		ggObserve(t, e, p)
		args := ptCursor(e)
		r := ptProtect(t, p, args, len(e.head), 1)
		_, live0 := ptRegistrations(t, e)
		if test.before != nil {
			test.before(t, e, args.Principal, r)
		}
		key := ptKey(e.head[0])
		if test.key != nil {
			key = test.key(e)
		}
		credential := e.access.credential(args.Principal)
		if test.credential != nil {
			credential = test.credential(e, args.Principal)
		}
		calls0, rev0 := len(e.access.calls()), ptRevision(t, e)

		b, err := r.Borrow(t.Context(), key, credential)
		if msg := rcCheckErr(err, test.wantErr, test.wantType, test.perm); msg != "" {
			t.Errorf("TestReadRootBorrow(%s): %s", test.name, msg)
			b.Close()
			continue
		}
		if got := ptOps(e.access.calls()[calls0:]); !slices.Equal(got, test.wantOps) {
			t.Errorf("TestReadRootBorrow(%s): the borrow made access calls %v, want %v", test.name, got, test.wantOps)
		}
		if err == nil {
			if got := b.Object(); got != e.head[0] {
				t.Errorf("TestReadRootBorrow(%s): Object() == %+v, want %+v", test.name, got, e.head[0])
			}
			if !b.Live() || b.Check(t.Context()) != nil || b.Context().Err() != nil {
				t.Errorf("TestReadRootBorrow(%s): a fresh borrow is not live: Check() == %v", test.name, b.Check(t.Context()))
			}
			if rev := ptRevision(t, e); rev <= rev0 {
				t.Errorf("TestReadRootBorrow(%s): the borrow left the registry at revision %d, want a durable renewal past %d",
					test.name, rev, rev0)
			}
			b.Close()
		} else if b != nil {
			t.Errorf("TestReadRootBorrow(%s): Borrow returned a borrow beside its error", test.name)
		}

		ctx, cancel := context.WithTimeout(t.Context(), fakeGuard)
		err = r.Close(ctx)
		cancel()
		if err != nil {
			t.Errorf("TestReadRootBorrow(%s): Close after the borrow, which waits for every reference: %v", test.name, err)
		}
		if _, live := ptRegistrations(t, e); live != live0-1 {
			t.Errorf("TestReadRootBorrow(%s): Close left %d live registrations, want %d", test.name, live, live0-1)
		}
	}
}

// TestReadRootBorrowBound checks the root's reference bound on one schedule. Two borrows fill a root of Borrows two,
// so a third fails with a retryable exhaustion, on which a caller retries once a reference returns; a refused borrow
// returns the reference that it counted, so a later borrow fits again; a borrow's Close returns its reference once
// however often it runs; and a closed borrow fails its Check with a permanent InvalidArgument error.
func TestReadRootBorrowBound(t *testing.T) {
	t.Parallel()

	e := newGGEnv(t, ggOptions{})
	p := e.open()
	ggObserve(t, e, p)
	args := ptCursor(e)
	r := ptProtect(t, p, args, len(e.head), 2)
	borrow := func(i int) *catalog.ReadBorrow {
		t.Helper()
		b, err := r.Borrow(t.Context(), ptKey(e.head[i]), e.access.credential(args.Principal))
		if err != nil {
			t.Fatalf("TestReadRootBorrowBound: Borrow of %s: %v", e.head[i].Location, err)
		}
		return b
	}
	// full requires a retryable exhaustion, the branch on which a caller backs off and retries rather than failing its
	// read permanently.
	full := func(step string) {
		t.Helper()
		_, err := r.Borrow(t.Context(), ptKey(e.head[0]), e.access.credential(args.Principal))
		if msg := rcCheckErr(err, true, errors.TypeResourceExhausted, rcRetryable); msg != "" {
			t.Errorf("TestReadRootBorrowBound: %s: %s", step, msg)
		}
	}

	b1, b2 := borrow(0), borrow(1)
	full("a third borrow of a full root")
	b2.Close()
	other := newTestPrincipal()
	e.access.policy.allow(other, "read")
	if _, err := r.Borrow(t.Context(), ptKey(e.head[0]), e.access.credential(other)); err == nil {
		t.Fatal("TestReadRootBorrowBound: a borrow with another principal's credential succeeded")
	}
	b3 := borrow(1)
	b1.Close()
	b1.Close()
	b4 := borrow(0)
	full("a borrow after a doubly closed borrow and its replacement")
	// A holder that keeps using a closed borrow must be refused permanently, never told to retry.
	if msg := rcCheckErr(b1.Check(t.Context()), true, errors.TypeInvalidArgument, rcPermanent); msg != "" {
		t.Errorf("TestReadRootBorrowBound: Check of a closed borrow: %s", msg)
	}
	if b1.Live() || b1.Context().Err() == nil {
		t.Error("TestReadRootBorrowBound: a closed borrow is still live or its context is not done")
	}
	if !b3.Live() || !b4.Live() {
		t.Error("TestReadRootBorrowBound: another borrow's Close ended a live borrow")
	}
	b3.Close()
	b4.Close()
	if err := r.Close(t.Context()); err != nil {
		t.Errorf("TestReadRootBorrowBound: Close: %v", err)
	}
}

// TestReadRootExpiry checks, on the store's own manual clock, that each borrow protects only until the fixed stop of
// its own renewal. A later borrow renews the registration but never extends an earlier borrow, which lapses with a
// retryable error, on which its holder borrows again, while the later one stays live. Once the registration itself has
// expired, a borrow fails with a permanent CursorExpired error, since a renewal never revives it, and Close still
// closes the registration.
func TestReadRootExpiry(t *testing.T) {
	t.Parallel()

	e := newGGEnv(t, ggOptions{})
	p := e.open()
	ggObserve(t, e, p)
	args := ptCursor(e)
	_, live0 := ptRegistrations(t, e)
	r := ptProtect(t, p, args, len(e.head), 2)
	borrow := func() (*catalog.ReadBorrow, error) {
		return r.Borrow(t.Context(), ptKey(e.head[0]), e.access.credential(args.Principal))
	}

	b1, err := borrow()
	if err != nil {
		t.Fatalf("TestReadRootExpiry: first Borrow: %v", err)
	}
	e.fb.clock.Advance(30 * time.Second)
	b2, err := borrow()
	if err != nil {
		t.Fatalf("TestReadRootExpiry: second Borrow: %v", err)
	}
	e.fb.clock.Advance(35 * time.Second)
	// A holder whose borrow lapsed while the registration lives must be told to borrow again, not to give up.
	if msg := rcCheckErr(b1.Check(t.Context()), true, errors.TypeTemporaryUnavailable, rcRetryable); msg != "" {
		t.Errorf("TestReadRootExpiry: Check of the first borrow past its own stop: %s", msg)
	}
	if b1.Live() {
		t.Error("TestReadRootExpiry: the first borrow is live past its own stop")
	}
	if err := b2.Check(t.Context()); err != nil || !b2.Live() {
		t.Errorf("TestReadRootExpiry: Check of the second borrow within its own stop: %v", err)
	}
	b1.Close()
	b2.Close()

	e.fb.clock.Advance(2 * time.Minute)
	b3, err := borrow()
	// A cursor whose registration expired must be pinned again: no retry of the same root succeeds.
	if msg := rcCheckErr(err, true, errors.TypeCursorExpired, rcPermanent); msg != "" {
		t.Errorf("TestReadRootExpiry: Borrow past the registration's expiry: %s", msg)
		b3.Close()
	}
	if err := r.Close(t.Context()); err != nil {
		t.Errorf("TestReadRootExpiry: Close of an expired root: %v", err)
	}
	if _, live := ptRegistrations(t, e); live != live0 {
		t.Errorf("TestReadRootExpiry: Close left %d live registrations, want %d", live, live0)
	}
}

// TestReadRootClose checks Close on one schedule. A Close whose context ends while a borrow is open returns a
// retryable DeadlineExceeded error and keeps the registration live, but has already refused later borrows and ended
// the open borrow, whose holder then closes it; a later Close releases the registration once and every Close after
// that returns nil. Two concurrent Closes of another root share one Release and both return nil.
func TestReadRootClose(t *testing.T) {
	t.Parallel()

	e := newGGEnv(t, ggOptions{})
	p := e.open()
	ggObserve(t, e, p)
	args := ptCursor(e)
	_, live0 := ptRegistrations(t, e)
	r := ptProtect(t, p, args, len(e.head), 1)
	borrow := func(r *catalog.ReadRoot) (*catalog.ReadBorrow, error) {
		return r.Borrow(t.Context(), ptKey(e.head[0]), e.access.credential(args.Principal))
	}

	b, err := borrow(r)
	if err != nil {
		t.Fatalf("TestReadRootClose: Borrow: %v", err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	err = r.Close(ctx)
	cancel()
	// The owner whose Close timed out still owns the root and must retry the Close.
	if msg := rcCheckErr(err, true, errors.TypeDeadlineExceeded, rcRetryable); msg != "" {
		t.Errorf("TestReadRootClose: Close while a borrow is open: %s", msg)
	}
	if _, live := ptRegistrations(t, e); live != live0+1 {
		t.Errorf("TestReadRootClose: an unfinished Close left %d live registrations, want %d", live, live0+1)
	}
	_, err = borrow(r)
	// A caller of a closing root must stop: no retry of the same root succeeds.
	if msg := rcCheckErr(err, true, errors.TypePreconditionFailed, rcPermanent); msg != "" {
		t.Errorf("TestReadRootClose: Borrow of a closing root: %s", msg)
	}
	if msg := rcCheckErr(b.Check(t.Context()), true, errors.TypePreconditionFailed, rcPermanent); msg != "" {
		t.Errorf("TestReadRootClose: Check of a borrow of a closing root: %s", msg)
	}
	if b.Live() || b.Context().Err() == nil {
		t.Error("TestReadRootClose: a borrow of a closing root is live or its context is not done")
	}
	b.Close()
	for i := range 2 {
		if err := r.Close(t.Context()); err != nil {
			t.Errorf("TestReadRootClose: Close %d after the borrow closed: %v", i, err)
		}
	}
	if _, live := ptRegistrations(t, e); live != live0 {
		t.Errorf("TestReadRootClose: Close left %d live registrations, want %d", live, live0)
	}

	r2 := ptProtect(t, p, ptCursor(e), len(e.head), 1)
	g := context.Pool(t.Context()).Group()
	for range 2 {
		g.Go(t.Context(), func(ctx context.Context) error { return r2.Close(ctx) })
	}
	if err := g.Wait(t.Context()); err != nil {
		t.Errorf("TestReadRootClose: concurrent Closes: %v", err)
	}
	if _, live := ptRegistrations(t, e); live != live0 {
		t.Errorf("TestReadRootClose: concurrent Closes left %d live registrations, want %d", live, live0)
	}
}

// TestReadRootZero checks that the methods of a nil or zero root or borrow, which Protect and Borrow never return,
// refuse with a permanent InvalidArgument error, or report a dead borrow, and never panic, so that a caller's
// programming error is never mistaken for an admission.
func TestReadRootZero(t *testing.T) {
	t.Parallel()

	var nilRoot *catalog.ReadRoot
	var nilBorrow *catalog.ReadBorrow
	key := model.NewObjectKey("az://account/container/data.parquet", model.Digest{})
	tests := []struct {
		name string
		// call makes the call under ctx and returns its error.
		call    func(ctx context.Context) error
		wantErr bool
	}{
		{
			name: "Error: Borrow of a nil root",
			call: func(ctx context.Context) error {
				_, err := nilRoot.Borrow(ctx, key, auth.Credential{})
				return err
			},
			wantErr: true,
		},
		{
			name: "Error: Borrow of a zero root",
			call: func(ctx context.Context) error {
				_, err := (&catalog.ReadRoot{}).Borrow(ctx, key, auth.Credential{})
				return err
			},
			wantErr: true,
		},
		{
			name:    "Error: Close of a nil root",
			call:    func(ctx context.Context) error { return nilRoot.Close(ctx) },
			wantErr: true,
		},
		{
			name:    "Error: Close of a zero root",
			call:    func(ctx context.Context) error { return (&catalog.ReadRoot{}).Close(ctx) },
			wantErr: true,
		},
		{
			name: "Error: Check of a nil borrow, whose Close does nothing",
			call: func(ctx context.Context) error {
				nilBorrow.Close()
				return nilBorrow.Check(ctx)
			},
			wantErr: true,
		},
		{
			name: "Error: Check of a zero borrow, whose Close does nothing",
			call: func(ctx context.Context) error {
				b := &catalog.ReadBorrow{}
				b.Close()
				return b.Check(ctx)
			},
			wantErr: true,
		},
	}

	for _, test := range tests {
		err := test.call(t.Context())
		// A caller holding no admitted root or borrow must be refused permanently, never told to retry.
		if msg := rcCheckErr(err, test.wantErr, errors.TypeInvalidArgument, rcPermanent); msg != "" {
			t.Errorf("TestReadRootZero(%s): %s", test.name, msg)
		}
	}
	if nilBorrow.Live() || (&catalog.ReadBorrow{}).Live() {
		t.Error("TestReadRootZero: a nil or zero borrow is live")
	}
}
