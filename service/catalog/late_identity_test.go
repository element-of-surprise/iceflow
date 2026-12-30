package catalog_test

import (
	"crypto/sha256"
	"strings"
	"testing"
	"uuid"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// TestLateIdentityRecovery abandons the actual pending target call before it applies, then attempts startup on
// an independent domain over the same storage. The absence observed during recovery is not proof of non-send.
// Only applying the old request can unblock the second domain; neither recovery pass sends it again.
// Even a peer already ready before enrollment must refuse unrelated growth while the target remains unresolved.
func TestLateIdentityRecovery(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		status bool
	}{
		{"Success: late identity remains owned across restart", false},
		{"Success: late initial status remains owned across restart", true},
	}
	for _, test := range tests {
		ctx := t.Context()
		rec, scope := slotIdentity(t)
		tx := model.TransactionID(rec.TransactionId)
		data, status := chMarshal(t, rec), chMarshal(t, chStatusRecord(rec, 0, 0))
		grant := int64(len(data) + len(status))
		capacity := grant + 1 // One byte is available for an unrelated cell once pending sends are resolved.
		const root = "pool.pb"
		fb, targets := newFakeBlob(t, "provider", "p"), newFakeBlob(t, scope.Container, scope.Prefix)
		fb.seed(root, chMarshal(t, &dispatch.ScopeCells{FormatVersion: 1, Account: scope.Account, Container: scope.Container, Prefix: scope.Prefix, Capacity: capacity}))
		p := catalog.ProbeScopePool(fb.client("p", 1), targets.client("t", 1), fb.location(root), scope, capacity)
		d := catalog.ProbeIdentityDomain(p)
		if err := catalog.ProbeStartIdentity(d, ctx); err != nil {
			t.Fatal(err)
		}
		c := catalog.ProbeAttachIdentity(d)
		peer := catalog.ProbeIdentityDomain(catalog.ProbeScopePool(fb.client("peer", 1), targets.client("peer", 1), fb.location(root), scope, capacity))
		if err := catalog.ProbeStartIdentity(peer, ctx); err != nil {
			t.Fatal(err)
		}
		ready := catalog.ProbeAttachIdentity(peer)
		other := model.TransactionID(strings.Repeat("f", 64))
		req := func(name string, b []byte) catalog.ControlWrite {
			return catalog.ControlWrite{ID: uuid.New(), Work: catalog.ControlWork{Transaction: tx}, Use: catalog.ControlNewGrowth,
				Begin: &catalog.ControlCompletionBudget{RetainedBytes: int64(len(status))},
				Put:   blob.PutArgs{Location: targets.location(chTxRel(tx, name)), Body: &chBody{data: b}, Size: int64(len(b)), SHA256: sha256.Sum256(b), IfNoneMatch: true}}
		}
		name := "identity.pb"
		w := req(name, data)
		if test.status {
			if _, err := catalog.ProbeClientWrite(c, ctx, w); err != nil {
				t.Fatal(err)
			}
			name = "status.pb"
			w = req(name, status)
			w.Use, w.Begin = catalog.ControlRequired, nil
		}
		match := targets.on(fakePut, chTxRel(tx, name))
		h := targets.arm(fakeFault{Match: match, Hold: true})
		call, cancel := context.WithCancel(ctx)
		g := context.Pool(ctx).Group()
		var writeErr error
		g.Go(ctx, func(context.Context) error { _, writeErr = catalog.ProbeClientWrite(c, call, w); return nil })
		h.InFlight()
		cancel()
		if err := g.Wait(ctx); err != nil || fakeTypeOf(writeErr) != errors.TypeIndeterminateCommit || !h.Abandoned() {
			t.Fatalf("%s: late write not ambiguous: %v, join %v", test.name, writeErr, err)
		}
		if err := catalog.ProbeIdentityClose(c, ctx); err != nil {
			t.Fatal(err)
		}
		balance, err := catalog.ProbeScopeBalance(ctx, p)
		if err != nil || balance[1] != w.Put.Size || balance[4] != 1 {
			t.Fatalf("%s: held write: balance %v, want %d pending and one free: %v", test.name, balance, w.Put.Size, err)
		}
		refused := func() {
			t.Helper()
			prior, exists := fb.object(root)
			peerPut := func(r fakeRequest) bool { return r.Client == "peer" && r.Op == fakePut }
			before := len(fb.journal(fakeSent, peerPut))
			// A ready caller waits for recovery and retries rather than treating this as exhausted capacity.
			if _, err := catalog.ProbeIdentityOpen(ready, ctx, other, 1); fakeTypeOf(err) != errors.TypeTemporaryUnavailable || errors.Is(err, errors.ErrPermanent) {
				t.Fatalf("%s: previously ready peer did not refuse growth retryably: %v", test.name, err)
			}
			if after, ok := fb.object(root); !exists || !ok || after.ETag != prior.ETag || len(fb.journal(fakeSent, peerPut)) != before {
				t.Fatalf("%s: refused peer allocation lost or changed the root or sent a provider Put", test.name)
			}
		}
		refused()
		restart := catalog.ProbeIdentityDomain(catalog.ProbeScopePool(fb.client("p2", 1), targets.client("t2", 1), fb.location(root), scope, capacity))
		if err := catalog.ProbeStartIdentity(restart, ctx); fakeTypeOf(err) != errors.TypeNotFound {
			t.Fatalf("%s: recovery admitted absent target: %v", test.name, err)
		}
		c = catalog.ProbeAttachIdentity(restart)
		if _, err := catalog.ProbeIdentityOpen(c, ctx, tx, grant); fakeTypeOf(err) != errors.TypeTemporaryUnavailable {
			t.Fatalf("%s: failed recovery opened gate: %v", test.name, err)
		}
		h.Apply()
		h.Respond(fakeAnswered)
		refused()
		if err := catalog.ProbeStartIdentity(restart, ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := catalog.ProbeIdentityOpen(c, ctx, tx, grant); err != nil {
			t.Fatal(err)
		}
		if _, err := catalog.ProbeIdentityOpen(ready, ctx, other, 1); err != nil {
			t.Fatalf("%s: resolved send still blocks the exact-fit peer allocation: %v", test.name, err)
		}
		if n := len(targets.journal(fakeSent, match)); n != 1 {
			t.Fatalf("%s: replayed original target, %d sends", test.name, n)
		}
	}
}
