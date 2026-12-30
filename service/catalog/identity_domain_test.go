package catalog_test

import (
	"strings"
	"testing"
	"uuid"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// TestReconcileWorkKey distinguishes a missing first-attempt enrollment from an unsupported key.
// Only the canonical transaction may reach either store, even if a malformed key has the right length.
func TestReconcileWorkKey(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	const root = "pool.pb"
	fb := newFakeBlob(t, "provider", "p")
	target := newFakeBlob(t, chScope.Container, chScope.Prefix)
	fb.seed(root, chMarshal(t, &dispatch.ScopeCells{FormatVersion: 1, Account: chScope.Account, Container: chScope.Container,
		Prefix: chScope.Prefix, Capacity: 100}))
	p := catalog.ProbeScopePool(fb.client("provider", 1), target.client("catalog", 1), fb.location(root), chScope, 100)
	d := catalog.ProbeIdentityDomain(p)
	if err := catalog.ProbeStartIdentity(d, ctx); err != nil {
		t.Fatal(err)
	}
	client := catalog.ProbeAttachIdentity(d)
	for _, test := range []struct {
		name, digest string
		attempt      model.AttemptID
		want         errors.Type
		read         bool
	}{
		{"Error: canonical but unenrolled first attempt", strings.Repeat("0", 64), 1, errors.TypePreconditionFailed, true},
		{"Error: uppercase identity digest", strings.Repeat("F", 64), 0, errors.TypeUnsupportedOperation, false},
		{"Error: nonhexadecimal attempt digest", strings.Repeat("z", 64), 1, errors.TypeUnsupportedOperation, false},
	} {
		before, targets := len(fb.events()), len(target.events())
		err := catalog.ProbeReconcileWork(client, ctx, catalog.ControlWork{Transaction: model.TransactionID(test.digest), Attempt: test.attempt})
		if fakeTypeOf(err) != test.want || (len(fb.events()) != before) != test.read || len(target.events()) != targets {
			t.Errorf("%s: got %v, provider events %d, target events %d", test.name, err, len(fb.events())-before, len(target.events())-targets)
		}
	}
}

// TestIdentityClientClose holds a target create across attachment shutdown. Stopping the wait must not abandon
// ownership, replay the request, or invalidate an independent attachment's recovery of the same durable effect.
func TestIdentityClientClose(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	rec, scope := slotIdentity(t)
	tx := model.TransactionID(rec.TransactionId)
	data, status := chMarshal(t, rec), chMarshal(t, chStatusRecord(rec, 0, 0))
	grant := int64(len(data) + len(status) + 23)
	const root = "pool.pb"
	fb, targets := newFakeBlob(t, "provider", "p"), newFakeBlob(t, scope.Container, scope.Prefix)
	fb.seed(root, chMarshal(t, &dispatch.ScopeCells{FormatVersion: 1, Account: scope.Account, Container: scope.Container,
		Prefix: scope.Prefix, Capacity: grant}))
	d := catalog.ProbeIdentityDomain(catalog.ProbeScopePool(fb.client("p", 1), targets.client("t", 1), fb.location(root), scope, grant))
	if err := catalog.ProbeStartIdentity(d, ctx); err != nil {
		t.Fatal(err)
	}
	a, b := catalog.ProbeAttachIdentity(d), catalog.ProbeAttachIdentity(d)
	s, err := catalog.ProbeIdentityOpen(a, ctx, tx, grant)
	if err != nil {
		t.Fatal(err)
	}
	h := targets.arm(fakeFault{Match: targets.on(fakePut, chTxRel(tx, "identity.pb")), Hold: true})
	g := context.Pool(ctx).Group()
	g.Go(ctx, func(ctx context.Context) error {
		_, err := catalog.ProbeClientBegin(s, ctx, uuid.New(), data, int64(len(status)+23))
		return err
	})
	h.InFlight()
	ended, cancel := context.WithCancel(ctx)
	cancel()
	if err := catalog.ProbeIdentityClose(a, ended); !errors.Is(err, context.Canceled) {
		t.Errorf("close returned before held create joined: %v", err)
	}
	before := len(fb.events())
	if _, err := catalog.ProbeIdentityOpen(a, ctx, tx, grant); fakeTypeOf(err) != errors.TypeTemporaryUnavailable {
		t.Errorf("closed client reopened: %v", err)
	}
	if err := catalog.ProbeClientReconcile(s, ctx); fakeTypeOf(err) != errors.TypeTemporaryUnavailable {
		t.Errorf("issued handle bypassed close: %v", err)
	}
	if len(fb.events()) != before {
		t.Error("closed attachment touched provider")
	}
	other, err := catalog.ProbeIdentityOpen(b, ctx, tx, grant)
	h.Apply()
	h.Respond(fakeLost)
	if err := g.Wait(ctx); err == nil {
		t.Fatal("unexpected acknowledgement")
	}
	if err != nil {
		t.Fatal(err)
	}
	if err := catalog.ProbeIdentityClose(a, ctx); err != nil {
		t.Fatal(err)
	}
	if err := catalog.ProbeClientReconcile(other, ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := catalog.ProbeClientComplete(other, ctx, uuid.New()); err != nil {
		t.Fatal(err)
	}
	if err := catalog.ProbeClientReconcile(other, ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := catalog.ProbeIdentityOpen(b, ctx, model.TransactionID(strings.Repeat("e", 64)), 23); err != nil {
		t.Fatalf("surviving attachment could not use settled surplus: %v", err)
	}
	if n := len(targets.journal(fakeSent, func(r fakeRequest) bool { return r.Op == fakePut })); n != 2 {
		t.Fatalf("sent %d target writes, want one identity and one initial status", n)
	}
}

// TestIdentityDomainAdmission holds recovery in storage while clients try to enter. A refused start must not
// touch storage or change the active pass. After a failed pass, a later pass is explicit; restart always regates.
func TestIdentityDomainAdmission(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		corrupt bool
	}{
		{"Success: clients share one successful recovery", false},
		{"Error: failed recovery leaves every client outside", true},
	}
	for _, test := range tests {
		ctx := t.Context()
		const root = "pool.pb"
		tx := model.TransactionID(strings.Repeat("a", 64))
		fb := newFakeBlob(t, "provider", "p")
		target := newFakeBlob(t, chScope.Container, chScope.Prefix)
		raw := chMarshal(t, &dispatch.ScopeCells{FormatVersion: 1, Account: chScope.Account, Container: chScope.Container,
			Prefix: chScope.Prefix, Capacity: 100})
		if test.corrupt {
			fb.seed(root, []byte{0xff})
		} else {
			fb.seed(root, raw)
		}
		p := catalog.ProbeScopePool(fb.client("provider", 1), target.client("catalog", 1), fb.location(root), chScope, 100)
		d := catalog.ProbeIdentityDomain(p)
		client := catalog.ProbeAttachIdentity(d)
		refuse := func() {
			t.Helper()
			before := len(fb.events())
			_, err := catalog.ProbeIdentityOpen(client, ctx, tx, 100)
			if fakeTypeOf(err) != errors.TypeTemporaryUnavailable || len(fb.events()) != before {
				t.Errorf("%s: not refused before I/O: %v", test.name, err)
			}
		}
		refuse()
		h := fb.arm(fakeFault{Match: fb.on(fakeGet, root), Hold: true})
		g := context.Pool(ctx).Group()
		g.Go(ctx, func(ctx context.Context) error { return catalog.ProbeStartIdentity(d, ctx) })
		h.InFlight()
		client = catalog.ProbeAttachIdentity(d)
		refuse()
		before := len(fb.events())
		if err := catalog.ProbeStartIdentity(d, ctx); fakeTypeOf(err) != errors.TypeTemporaryUnavailable || before != len(fb.events()) {
			t.Errorf("%s: competing recovery wasn't refused before I/O: %v", test.name, err)
		}
		h.Apply()
		h.Respond(fakeAnswered)
		if err := g.Wait(ctx); (err != nil) != test.corrupt {
			t.Fatalf("%s: recovery: %v", test.name, err)
		}
		if test.corrupt {
			refuse()
			fb.seed(root, raw)
			if err := catalog.ProbeStartIdentity(d, ctx); err != nil {
				t.Fatalf("%s: explicit recovery: %v", test.name, err)
			}
		}
		if _, err := catalog.ProbeIdentityOpen(client, ctx, tx, 100); err != nil {
			t.Fatalf("%s: post-recovery allocation: %v", test.name, err)
		}
		before = len(fb.events())
		if err := catalog.ProbeStartIdentity(d, ctx); err != nil || len(fb.events()) != before {
			t.Fatalf("%s: successful recovery replayed: %v", test.name, err)
		}
		client = catalog.ProbeAttachIdentity(catalog.ProbeIdentityDomain(p))
		refuse()
	}
}
