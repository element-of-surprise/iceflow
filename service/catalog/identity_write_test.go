package catalog_test

import (
	"crypto/sha256"
	"testing"
	"uuid"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// budgetResetBody clears its caller's budget during the synchronous read, with no concurrent mutation.
type budgetResetBody struct {
	blob.Reader
	budget *catalog.ControlCompletionBudget
}

// ReadContext resets the caller-owned input before supplying the original request body.
func (b budgetResetBody) ReadContext(ctx context.Context, p []byte) (int, error) {
	b.budget.RetainedBytes = 0
	return b.Reader.ReadContext(ctx, p)
}

// TestIdentityWrite exercises the exact ControlWrite envelope, including status payload binding, through a
// recovered client, without pre-provisioning a cell. Invalid beginnings must consume no pool funding, and
// consuming a valid request's body must not change its admitted completion budget. A malformed terminal
// work key must not consume the body or touch a provider even when the status path repeats that exact key.
func TestIdentityWrite(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	rec, scope := slotIdentity(t)
	tx := model.TransactionID(rec.TransactionId)
	data, status := chMarshal(t, rec), chMarshal(t, chStatusRecord(rec, 0, 0))
	grant := int64(len(data) + len(status))
	const root = "pool.pb"
	fb, targets := newFakeBlob(t, "provider", "p"), newFakeBlob(t, scope.Container, scope.Prefix)
	fb.seed(root, chMarshal(t, &dispatch.ScopeCells{FormatVersion: 1, Account: scope.Account, Container: scope.Container, Prefix: scope.Prefix, Capacity: grant}))
	d := catalog.ProbeIdentityDomain(catalog.ProbeScopePool(fb.client("p", 1), targets.client("t", 1), fb.location(root), scope, grant))
	if err := catalog.ProbeStartIdentity(d, ctx); err != nil {
		t.Fatal(err)
	}
	s := catalog.ProbeAttachIdentity(d)
	req := func(dest string, raw []byte) catalog.ControlWrite {
		return catalog.ControlWrite{ID: uuid.New(), Work: catalog.ControlWork{Transaction: tx}, Use: catalog.ControlNewGrowth,
			Begin: &catalog.ControlCompletionBudget{RetainedBytes: int64(len(status))},
			Put:   blob.PutArgs{Location: targets.location(chTxRel(tx, dest)), Body: &chBody{data: raw}, Size: int64(len(raw)), SHA256: sha256.Sum256(raw), IfNoneMatch: true}}
	}
	cell := root + ".cells/" + string(tx) + ".pb"
	invalid := model.TransactionID("G" + string(tx)[1:])
	body := &chBody{data: status}
	terminal := catalog.ControlWrite{ID: uuid.New(), Work: catalog.ControlWork{Transaction: invalid, Attempt: 1}, Use: catalog.ControlRequired,
		Put: blob.PutArgs{Location: targets.location(chTxRel(invalid, "status.pb")), Body: body, Size: int64(len(status)), SHA256: sha256.Sum256(status), IfMatch: chUnknownETag}}
	before := len(fb.events())
	if _, err := catalog.ProbeClientWrite(s, ctx, terminal); fakeTypeOf(err) != errors.TypeUnsupportedOperation ||
		body.off != 0 || len(fb.events()) != before || len(targets.events()) != 0 {
		t.Fatalf("malformed terminal work reached its body or provider: %v", err)
	}
	tests := []struct {
		name   string
		change func(*catalog.ControlWrite)
	}{
		{"Error: attempt work on identity cell", func(w *catalog.ControlWrite) { w.Work.Attempt = 1 }},
		{"Error: another target destination", func(w *catalog.ControlWrite) { w.Put.Location = targets.location("catalog/current.pb") }},
		{"Error: lease-conditioned create", func(w *catalog.ControlWrite) { w.Put.LeaseID = blob.LeaseID(uuid.New()) }},
		{"Error: undersized body", func(w *catalog.ControlWrite) { w.Put.Size++ }},
		{"Error: oversized body", func(w *catalog.ControlWrite) { w.Put.Size-- }},
		{"Error: wrong digest", func(w *catalog.ControlWrite) { w.Put.SHA256[0] ^= 1 }},
		{"Error: underfunded initial status", func(w *catalog.ControlWrite) { w.Begin.RetainedBytes-- }},
		{"Error: status cannot provision missing cell", func(w *catalog.ControlWrite) {
			*w = req("status.pb", status)
			w.Use, w.Begin = catalog.ControlRequired, nil
		}},
		{"Error: malformed identity cannot reserve permanently", func(w *catalog.ControlWrite) {
			*w = req("identity.pb", []byte("invalid identity"))
		}},
		{"Error: identity key no longer derives its transaction", func(w *catalog.ControlWrite) {
			changed, _ := slotIdentity(t)
			// Keep the wire size and funding identical so a capacity refusal cannot mask the mismatch.
			changed.IdempotencyKey = "x" + changed.IdempotencyKey[1:]
			*w = req("identity.pb", chMarshal(t, changed))
		}},
	}
	for _, test := range tests {
		w := req("identity.pb", data)
		test.change(&w)
		before, _ := fb.object(root)
		_, err := catalog.ProbeClientWrite(s, ctx, w)
		after, _ := fb.object(root)
		_, exists := fb.object(cell)
		if err == nil || before.ETag != after.ETag || exists || len(targets.events()) != 0 {
			t.Fatalf("%s: request not refused before dispatch: %v", test.name, err)
		}
	}
	w := req("identity.pb", data)
	w.Put.Body = budgetResetBody{w.Put.Body, w.Begin}
	if _, err := catalog.ProbeClientWrite(s, ctx, w); err != nil || w.Begin.RetainedBytes != 0 {
		t.Fatalf("identity begin with caller budget reset during read: %v, caller budget %d", err, w.Begin.RetainedBytes)
	}
	for _, revision := range []uint64{1, 0} {
		raw := chMarshal(t, chStatusRecord(rec, revision, 0))
		w := req("status.pb", raw)
		w.Use, w.Begin = catalog.ControlRequired, nil
		_, err := catalog.ProbeClientWrite(s, ctx, w)
		if (err != nil) != (revision != 0) {
			t.Fatalf("status revision %d: %v", revision, err)
		}
	}
	obj, ok := targets.object(chTxRel(tx, "status.pb"))
	if !ok || obj.Digest != sha256.Sum256(status) || len(targets.journal(fakeSent, func(r fakeRequest) bool { return r.Op == fakePut })) != 2 {
		t.Fatal("expected exactly the identity and its initial status writes")
	}
}
