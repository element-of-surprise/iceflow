package catalog_test

import (
	"io"
	"slices"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// bindMode selects how TestCanonicalBind attaches.
type bindMode uint8

const (
	// bindOwn attaches through bindCanonical, with a client from the pool's own factory.
	bindOwn bindMode = iota
	// bindSame passes bind a caller client of the domain's backend.
	bindSame
	// bindOther passes bind a caller client of another backend.
	bindOther
	// bindNil passes bind no client.
	bindNil
)

// attachment is the part of the private catalog attachment these tests drive.
type attachment interface {
	// Get reads one scoped object.
	Get(ctx context.Context, location string) (blob.Object, error)
	// List visits the scoped listing.
	List(ctx context.Context, prefix string, visit func(blob.ObjectInfo) error) error
	// AcquireLease acquires a lease on a supported anchor.
	AcquireLease(ctx context.Context, args blob.LeaseArgs) (blob.Time, error)
	// RenewLease renews a lease on a supported anchor.
	RenewLease(ctx context.Context, location string, id blob.LeaseID) (blob.Time, error)
	// ReleaseLease releases a lease on a supported anchor.
	ReleaseLease(ctx context.Context, location string, id blob.LeaseID) error
	// Refresh reconciles the pool and takes an inventory.
	Refresh(ctx context.Context) error
	// Close joins the attachment's calls.
	Close(ctx context.Context) error
}

// attachArgs returns valid attachment arguments for a pool of capacity in chScope, with a fresh incarnation.
func attachArgs(capacity int64) catalog.ControlAttachArgs {
	return catalog.ControlAttachArgs{Scope: chScope, Incarnation: uuid.New().String(), RetainedControlBytes: capacity}
}

// readAll reads and closes a body.
func readAll(obj blob.Object) (string, error) {
	data, err := io.ReadAll(obj.Body)
	return string(data), errors.Join(err, obj.Body.Close())
}

// sentBy returns the number of op requests that client sent to fb.
func sentBy(fb *fakeBlob, client string, op fakeOp) int {
	return len(fb.journal(fakeSent, func(r fakeRequest) bool { return r.Client == client && r.Op == op }))
}

// TestCanonicalBind checks that a canonical pool attaches only clients of its own factory: a caller's client, of the
// same backend, another or none, is refused before any request or factory call, as are invalid arguments, while a
// legacy pool keeps binding its caller's client and refuses canonical attachment. A success reads through the client
// it was given.
func TestCanonicalBind(t *testing.T) {
	t.Parallel()
	const capacity = 100
	tests := []struct {
		name   string
		legacy bool
		mode   bindMode
		// nilClient makes the factory return no client after the recovery client.
		nilClient bool
		args      func(*catalog.ControlAttachArgs)
		canceled  bool
		// wantClient is the client name of the attachment's reads.
		wantClient string
		wantErr    errors.Type
	}{
		{name: "Success: a canonical pool attaches its factory's next client", wantClient: "pool-2"},
		{name: "Success: a legacy pool binds its caller's client", legacy: true, mode: bindSame, wantClient: "override"},
		{name: "Error: a canonical pool refuses a caller client of its backend", mode: bindSame, wantErr: errors.TypeInvalidArgument},
		{name: "Error: a canonical pool refuses a caller client of another backend", mode: bindOther, wantErr: errors.TypeInvalidArgument},
		{name: "Error: a canonical pool refuses a missing caller client", mode: bindNil, wantErr: errors.TypeInvalidArgument},
		{name: "Error: a legacy pool refuses canonical attachment", legacy: true, wantErr: errors.TypeInvalidArgument},
		{name: "Error: a factory that returns no client", nilClient: true, wantErr: errors.TypeInvalidArgument},
		{name: "Error: another scope", args: func(a *catalog.ControlAttachArgs) { a.Scope.Prefix = "other" },
			wantErr: errors.TypeInvalidArgument},
		{name: "Error: another capacity", args: func(a *catalog.ControlAttachArgs) { a.RetainedControlBytes-- },
			wantErr: errors.TypeInvalidArgument},
		{name: "Error: a noncanonical incarnation", args: func(a *catalog.ControlAttachArgs) { a.Incarnation = "incarnation" },
			wantErr: errors.TypeInvalidArgument},
		{name: "Error: a canceled context", canceled: true, wantErr: errors.TypeUnknown},
	}
	for _, test := range tests {
		ctx, cancel := context.WithCancel(t.Context())
		fb := newFakeBlob(t, chScope.Container, chScope.Prefix)
		fb.seed("catalog/current.pb", []byte("current"))
		fb.seed("pool.pb", canonicalRoot(t, chScope, capacity))
		fb.seed(catalog.ProbeCanonicalRoot, canonicalRoot(t, chScope, capacity))
		f := &clientFactory{fb: fb, prefix: "pool", acquisitions: 1}
		clients, recovered := f.client, false
		if test.nilClient {
			clients = func() blob.Store {
				s := f.client()
				if recovered {
					return (*fakeStore)(nil)
				}
				recovered = true
				return s
			}
		}
		store := fb.client("legacy", 1)
		p := catalog.ProbeScopePool(store, store, fb.location("pool.pb"), chScope, capacity)
		if !test.legacy {
			var err error
			if p, err = catalog.ProbeCanonicalPool(ctx, clients, chScope, capacity); err != nil {
				t.Fatalf("%s: %v", test.name, err)
			}
		}
		d := catalog.ProbeIdentityDomain(p)
		if err := catalog.ProbeStartIdentity(d, ctx); err != nil {
			t.Fatalf("%s: %v", test.name, err)
		}
		args := attachArgs(capacity)
		if test.args != nil {
			test.args(&args)
		}
		if test.canceled {
			cancel()
		}
		calls, before := f.count(), len(fb.events())
		var c attachment
		var err error
		switch test.mode {
		case bindOwn:
			c, err = catalog.ProbeBindCanonical(d, ctx, args)
		case bindSame:
			c, err = catalog.ProbeBindDispatch(d, ctx, args, fb.client("override", 1))
		case bindOther:
			c, err = catalog.ProbeBindDispatch(d, ctx, args, newFakeBlob(t, chScope.Container, chScope.Prefix).client("override", 1))
		case bindNil:
			c, err = catalog.ProbeBindDispatch(d, ctx, args, nil)
		}
		made := f.count() - calls
		if test.wantErr != 0 || test.canceled {
			if fakeTypeOf(err) != test.wantErr || test.canceled && err != ctx.Err() {
				t.Errorf("%s: got %v, want %v", test.name, err, test.wantErr)
			}
			if n := len(fb.events()) - before; n != 0 {
				t.Errorf("%s: refused attachment made %d storage events", test.name, n)
			}
			if want := map[bool]int{false: 0, true: 1}[test.nilClient]; made != want {
				t.Errorf("%s: refused attachment made %d clients, want %d", test.name, made, want)
			}
			cancel()
			continue
		}
		if err != nil {
			t.Fatalf("%s: %v", test.name, err)
		}
		if want := map[bool]int{false: 1, true: 0}[test.legacy]; made != want {
			t.Errorf("%s: attachment made %d clients, want %d", test.name, made, want)
		}
		obj, err := c.Get(ctx, "catalog/current.pb")
		if err != nil {
			t.Fatalf("%s: %v", test.name, err)
		}
		if data, err := readAll(obj); data != "current" || err != nil {
			t.Errorf("%s: read %q: %v", test.name, data, err)
		}
		if gets := fb.journal(fakeSent, fb.on(fakeGet, "catalog/current.pb")); len(gets) != 1 || gets[0].Request.Client != test.wantClient {
			t.Errorf("%s: attachment read through %v, want only client %s", test.name, gets, test.wantClient)
		}
		if err := c.Close(ctx); err != nil {
			t.Errorf("%s: close: %v", test.name, err)
		}
		cancel()
	}
}

// TestCanonicalAttachment drives two actual attachments of one canonical domain. Neither reads nor lists a provider
// record, which reads exactly as a missing object, yet each reconciles the provider root through its own client. Their
// lease histories are their own while their lease effects are shared: one cannot renew or release the other's lease,
// and each sees the other's lease on the backend.
func TestCanonicalAttachment(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	const capacity = 100
	fb := newFakeBlob(t, chScope.Container, chScope.Prefix)
	fb.seed(catalog.ProbeCanonicalRoot, canonicalRoot(t, chScope, capacity))
	fb.seed("catalog/current.pb", []byte("current"))
	fb.seed("dispatch/other", []byte("other"))
	f := &clientFactory{fb: fb, prefix: "c", acquisitions: 2}
	p, err := catalog.ProbeCanonicalPool(ctx, f.client, chScope, capacity)
	if err != nil {
		t.Fatal(err)
	}
	d := catalog.ProbeIdentityDomain(p)
	if err := catalog.ProbeStartIdentity(d, ctx); err != nil {
		t.Fatal(err)
	}
	tx := model.TransactionID(strings.Repeat("a", 64))
	if _, err := catalog.ProbeOpenCell(p, ctx, tx, 10); err != nil {
		t.Fatal(err)
	}
	cell := catalog.ProbeCanonicalRoot + ".cells/" + string(tx) + ".pb"
	a, err := catalog.ProbeBindCanonical(d, ctx, attachArgs(capacity))
	if err != nil {
		t.Fatal(err)
	}
	b, err := catalog.ProbeBindCanonical(d, ctx, attachArgs(capacity))
	if err != nil {
		t.Fatal(err)
	}

	_, err = a.Get(ctx, "catalog/missing.pb")
	missing := fakeTypeOf(err)
	if missing != errors.TypeNotFound {
		t.Fatalf("a missing object: %v", err)
	}
	for _, rel := range []string{catalog.ProbeCanonicalRoot, cell, "dispatch/other"} {
		if _, ok := fb.object(rel); !ok {
			t.Fatalf("provider record %s is absent", rel)
		}
		for _, loc := range []string{rel, fb.location(rel)} {
			before := len(fb.events())
			if _, err := a.Get(ctx, loc); fakeTypeOf(err) != missing || len(fb.events()) != before {
				t.Errorf("reading %s: %v after %d events, want a missing object before any", loc, err, len(fb.events())-before)
			}
		}
	}
	var raw, listed []string
	visit := func(into *[]string) func(blob.ObjectInfo) error {
		return func(info blob.ObjectInfo) error { *into = append(*into, info.Ref.Location); return nil }
	}
	if err := fb.client("raw", 1).List(ctx, "", visit(&raw)); err != nil {
		t.Fatal(err)
	}
	if err := a.List(ctx, "", visit(&listed)); err != nil {
		t.Fatal(err)
	}
	if want := []string{fb.location("catalog/current.pb")}; !slices.Equal(listed, want) || len(raw) != 4 {
		t.Errorf("attachment listed %v of the backend's %v, want only %v", listed, raw, want)
	}
	if err := a.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	if roots := fb.journal(fakeSent, fb.on(fakeGet, catalog.ProbeCanonicalRoot)); roots[len(roots)-1].Request.Client != "c-2" {
		t.Errorf("attachment reconciled its provider root through %s, want its own client", roots[len(roots)-1].Request.Client)
	}

	cur := fb.location("catalog/current.pb")
	lease := func(c attachment, id blob.LeaseID) error {
		_, err := c.AcquireLease(ctx, blob.LeaseArgs{Location: cur, ID: id, Duration: 15 * time.Second})
		return err
	}
	held := fakeNewLease()
	if err := lease(a, held); err != nil {
		t.Fatal(err)
	}
	if _, err := b.RenewLease(ctx, cur, held); fakeTypeOf(err) != errors.TypeInvalidArgument {
		t.Errorf("another attachment renewed the lease: %v", err)
	}
	if err := b.ReleaseLease(ctx, cur, held); fakeTypeOf(err) != errors.TypeInvalidArgument {
		t.Errorf("another attachment released the lease: %v", err)
	}
	if n := sentBy(fb, "c-3", fakeRenew) + sentBy(fb, "c-3", fakeRelease); n != 0 {
		t.Errorf("another attachment sent %d requests for a lease it never acquired", n)
	}
	if err := lease(b, fakeNewLease()); fakeTypeOf(err) != errors.TypePreconditionFailed || sentBy(fb, "c-3", fakeAcquire) != 1 {
		t.Errorf("another attachment's acquisition of the held lease: %v", err)
	}
	if _, err := a.RenewLease(ctx, cur, held); err != nil {
		t.Fatal(err)
	}
	if err := a.ReleaseLease(ctx, cur, held); err != nil {
		t.Fatal(err)
	}
	other := fakeNewLease()
	if err := lease(b, other); err != nil {
		t.Fatal(err)
	}
	if err := lease(a, fakeNewLease()); fakeTypeOf(err) != errors.TypePreconditionFailed {
		t.Errorf("acquisition of another attachment's lease: %v", err)
	}
	if err := b.ReleaseLease(ctx, cur, other); err != nil {
		t.Fatal(err)
	}
	if o, _ := fb.object("catalog/current.pb"); o.Leased {
		t.Error("the released lease is still held")
	}
	for _, c := range []attachment{a, b} {
		if err := c.Close(ctx); err != nil {
			t.Error(err)
		}
	}
}

// TestCanonicalAttachmentForgery checks that an actual attachment fails closed when its factory's client answers a
// listing with an out-of-scope entry or a read with another object.
func TestCanonicalAttachmentForgery(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	const capacity = 100
	fb := newFakeBlob(t, chScope.Container, chScope.Prefix)
	fb.seed(catalog.ProbeCanonicalRoot, canonicalRoot(t, chScope, capacity))
	fb.seed("catalog/current.pb", []byte("current"))
	fb.seed("catalog/other.pb", []byte("other"))
	forged := &forgingStore{fakeStore: fb.client("forged", 1)}
	recovery := fb.client("recovery", 1)
	clients := func() blob.Store {
		if recovery != nil {
			s := recovery
			recovery = nil
			return s
		}
		return forged
	}
	p, err := catalog.ProbeCanonicalPool(ctx, clients, chScope, capacity)
	if err != nil {
		t.Fatal(err)
	}
	d := catalog.ProbeIdentityDomain(p)
	if err := catalog.ProbeStartIdentity(d, ctx); err != nil {
		t.Fatal(err)
	}
	c, err := catalog.ProbeBindCanonical(d, ctx, attachArgs(capacity))
	if err != nil {
		t.Fatal(err)
	}
	current := blob.ObjectInfo{Ref: model.ObjectRef{Location: fb.location("catalog/current.pb"), Size: 1}, ETag: "\"0x1\""}
	forged.listed = []blob.ObjectInfo{current, {Ref: model.ObjectRef{Location: "az://iceflow/other/catalog/x.pb"}, ETag: "\"0x1\""}}
	var listed []string
	err = c.List(ctx, "", func(info blob.ObjectInfo) error { listed = append(listed, info.Ref.Location); return nil })
	if fakeTypeOf(err) != errors.TypeCorruptMetadata || !slices.Equal(listed, []string{current.Ref.Location}) {
		t.Errorf("forged listing: visited %v, got %v", listed, err)
	}
	forged.listed, forged.from = nil, fb.location("catalog/other.pb")
	if _, err := c.Get(ctx, "catalog/current.pb"); fakeTypeOf(err) != errors.TypeCorruptMetadata {
		t.Errorf("a read answered by another object: %v", err)
	}
	if err := c.Close(ctx); err != nil {
		t.Error(err)
	}
}
