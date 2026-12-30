package catalog_test

import (
	"bytes"
	"crypto/sha256"
	"testing"
	"uuid"

	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/sizes"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// TestLateFirstAttempt closes a canonical v1 attachment after its first ADMITTING write loses the reply.
// Cold recovery sees the old version and leaves the grant alone. A ready peer cannot resubmit, even before
// the original request applies. Only later recovery of the new version transfers growth into retained bytes.
func TestLateFirstAttempt(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	rec, sc := slotIdentity(t)
	tx := model.TransactionID(rec.TransactionId)
	fb := newFakeBlob(t, sc.Container, sc.Prefix)
	const budget = 64 * sizes.MiB
	const root = catalog.ProbeCanonicalRoot
	identity, initial := chMarshal(t, rec), chMarshal(t, chStatusRecord(rec, 0, 0))
	a := chAttemptStatus(1, chAdmitting, chPendingO)
	a.UpdatedAt = timestamppb.New(fb.clock.Now())
	body := chMarshal(t, chStatusRecord(rec, 1, 1, a))
	base, growth := int64(len(identity)+len(initial)), int64(len(body)-len(initial))
	capacity := base + growth + budget
	fb.seed(root, canonicalRoot(t, sc, capacity))
	p, err := catalog.ProbeCanonicalPool(ctx, fakeClients(fb, "live", 1), sc, capacity)
	if err != nil {
		t.Fatal(err)
	}
	d := catalog.ProbeIdentityDomain(p)
	if err := catalog.ProbeStartIdentity(d, ctx); err != nil {
		t.Fatal(err)
	}
	attach := func() catalog.ControlClient {
		t.Helper()
		c, err := catalog.ProbeBindCanonical(d, ctx, catalog.ControlAttachArgs{Scope: sc, Incarnation: uuid.New().String(), RetainedControlBytes: capacity})
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	sender := attach()
	loc := func(rel string) string { return fb.location(chTxRel(tx, rel)) }
	begin := catalog.ControlWrite{ID: uuid.New(), Work: catalog.ControlWork{Transaction: tx}, Use: catalog.ControlNewGrowth, Begin: &catalog.ControlCompletionBudget{RetainedBytes: int64(len(initial))},
		Put: blob.PutArgs{Location: loc("identity.pb"), IfNoneMatch: true, Body: &chBody{data: identity}, Size: int64(len(identity)), SHA256: sha256.Sum256(identity)}}
	if _, err := sender.Write(ctx, begin); err != nil {
		t.Fatal(err)
	}
	if err := sender.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	start := catalog.ControlWrite{ID: uuid.New(), Work: begin.Work, Use: catalog.ControlRequired, Put: blob.PutArgs{
		Location: loc("status.pb"), IfNoneMatch: true, Body: &chBody{data: initial}, Size: int64(len(initial)), SHA256: sha256.Sum256(initial)}}
	if _, err := sender.Write(ctx, start); err != nil {
		t.Fatal(err)
	}
	if err := sender.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	rel := chTxRel(tx, "status.pb")
	old, ok := fb.object(rel)
	if !ok || !bytes.Equal(old.Data, initial) {
		t.Fatal("missing initial status")
	}
	req := catalog.ControlWrite{ID: uuid.New(), Work: catalog.ControlWork{Transaction: tx, Attempt: 1}, Use: catalog.ControlNewGrowth, Begin: &catalog.ControlCompletionBudget{RetainedBytes: budget},
		Put: blob.PutArgs{Location: loc("status.pb"), IfMatch: old.ETag, Size: int64(len(body)), SHA256: sha256.Sum256(body), Body: &chBody{data: body}}}
	mark := len(fb.events())
	h := fb.arm(fakeFault{Match: fb.on(fakePut, rel), Hold: true})
	call := chGo(ctx, func() error { _, err := sender.Write(ctx, req); return err })
	sent := h.InFlight()
	if sent.IfMatch != old.ETag || !bytes.Equal(sent.body, body) || sent.Digest != req.Put.SHA256 {
		t.Fatal("wrong held first attempt")
	}
	h.Respond(fakeLost)
	// The sender must retain the uncertain write, not treat a transport failure as a definite refusal.
	if diff := rcCheckErr(call.wait(t), true, errors.TypeIndeterminateCommit, rcRetryable); diff != "" {
		t.Fatal(diff)
	}
	if err := sender.Close(ctx); err != nil {
		t.Fatal(err)
	}
	enrolled, _ := fb.object(root)
	checkBalance := func(want [5]int64) {
		t.Helper()
		got, err := catalog.ProbeScopeBalance(ctx, p)
		if err != nil || got != want {
			t.Fatalf("balance %v, want %v: %v", got, want, err)
		}
	}
	pending := [5]int64{base, growth, budget, 0, 0}
	checkBalance(pending)
	cold, err := catalog.ProbeCanonicalPool(ctx, fakeClients(fb, "cold", 1), sc, capacity)
	if err != nil {
		t.Fatal(err)
	}
	restarted := catalog.ProbeIdentityDomain(cold)
	recoverAt := func(tag blob.ETag, wantErr bool) {
		t.Helper()
		before := len(fb.events())
		err := catalog.ProbeStartIdentity(restarted, ctx)
		// Startup must wait for positive evidence; an old version is retryable, not corruption.
		if diff := rcCheckErr(err, wantErr, errors.TypeTemporaryUnavailable, rcRetryable); diff != "" {
			t.Fatal(diff)
		}
		reads := 0
		for _, ev := range fb.events()[before:] {
			if ev.Kind == fakeApplied && ev.Request.Op == fakeGet && ev.Request.Name == sent.Name {
				if ev.Status/100 != 2 || ev.ETag != tag || ev.Request.Client != "cold-1" {
					t.Fatalf("wrong recovery read: %v", ev)
				}
				reads++
			}
		}
		if reads != 1 {
			t.Fatalf("recovery read %d status versions, want one", reads)
		}
	}
	recoverAt(old.ETag, true)
	peer := attach()
	req.Put.Body = &chBody{data: body}
	// The ready attachment must reject the duplicate enrollment rather than resend against the still-live condition.
	if _, err := peer.Write(ctx, req); fakeTypeOf(err) != errors.TypePreconditionFailed {
		t.Fatalf("duplicate enrollment: %v", err)
	}
	if err := peer.Close(ctx); err != nil {
		t.Fatal(err)
	}
	still, _ := fb.object(root)
	if still.ETag != enrolled.ETag || !bytes.Equal(still.Data, enrolled.Data) {
		t.Fatal("resubmission or old status changed enrollment")
	}
	checkBalance(pending)
	ev := h.Apply()
	target, _ := fb.object(rel)
	if ev.Status/100 != 2 || ev.ETag != target.ETag || target.ETag == old.ETag || !bytes.Equal(target.Data, body) {
		t.Fatal("original request did not land after refused recovery")
	}
	recoverAt(target.ETag, false)
	checkBalance([5]int64{base + growth, 0, budget, 0, 0})
	if n := len(cwWrites(fb.events()[mark:], fb.on(fakePut, rel))); n != 1 {
		t.Fatalf("sent %d status replacements, want only the original", n)
	}
}
