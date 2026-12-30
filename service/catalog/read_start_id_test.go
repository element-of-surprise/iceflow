package catalog_test

import (
	"strings"
	"testing"
	"uuid"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// readStartIDClient captures a read's immutable intent send. It substitutes that ID in the first backed status
// replacement only; an attempt to record admission failure afterward keeps its own ID.
type readStartIDClient struct {
	catalog.ControlClient
	intent uuid.UUID
	tried  bool
}

// Write injects the duplicate after intent enrollment and forwards all requests through the actual dispatcher.
func (c *readStartIDClient) Write(ctx context.Context, w catalog.ControlWrite) (blob.WriteResult, error) {
	if strings.HasSuffix(w.Put.Location, "/intent.pb") {
		c.intent = w.ID
	}
	if c.intent != uuid.Nil() && !c.tried && w.Use == catalog.ControlRequired && strings.HasSuffix(w.Put.Location, "/status.pb") {
		c.tried = true
		w.ID = c.intent
	}
	return c.ControlClient.Write(ctx, w)
}

// TestReadCompletionVersion presents an admitted status at versions replaced by its allocation and admission.
// No terminal enrollment or status send may follow. Restoring the actual version permits a terminal send; after
// a dropped request only exact terminal bytes at a fresh version confirm the completion without another send.
func TestReadCompletionVersion(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	e := newGGEnv(t, ggOptions{})
	h := handoffProvider(t, e, 12)
	call := ptDurable(t, e, rcProcess{s: h.s})
	pin, err := h.s.Pin(ctx, call)
	if err != nil {
		t.Fatal(err)
	}
	tx := call.Identity.Transaction
	if err := h.recoverPool(); err != nil {
		t.Fatal(err)
	}
	first := cwFirst(t, h.cells, string(tx))
	rel := chTxRel(tx, "status.pb")
	before, ok := e.fb.object(rel)
	if !ok || !first.GetReadAdmission().GetObserved() || first.IfMatch == first.ReadAdmission.IfMatch || string(before.ETag) == first.IfMatch {
		t.Fatal("missing distinct admitted status version")
	}
	name := e.fb.name(rel)
	setVersion := func(tag blob.ETag) {
		e.fb.mu.Lock()
		defer e.fb.mu.Unlock()
		e.fb.blobs[name].etag = tag
	}
	mark := len(e.fb.events())
	args := catalog.CompleteReadArgs{Pin: pin, Command: call.Command, Identity: *call.Identity, Result: pcResult(t, 2)}
	for _, bad := range []string{first.IfMatch, first.ReadAdmission.IfMatch} {
		setVersion(blob.ETag(bad))
		got, err := h.s.CompleteRead(ctx, args)
		if got.Transaction != "" || fakeTypeOf(err) != errors.TypePreconditionFailed || cwFirst(t, h.cells, string(tx)).Terminal != nil || len(cwWrites(e.fb.events()[mark:], e.fb.on(fakePut, rel))) != 0 {
			t.Fatalf("reused status version did not refuse before terminal enrollment: %v", err)
		}
	}
	setVersion(before.ETag)
	e.fb.arm(fakeFault{Match: e.fb.on(fakePut, rel), Reply: fakeDropped})
	got, err := h.s.CompleteRead(ctx, args)
	end := cwFirst(t, h.cells, string(tx)).Terminal
	if err == nil || got.Transaction != "" || end == nil || end.Observed || end.IfMatch != string(before.ETag) || len(cwWrites(e.fb.events()[mark:], e.fb.on(fakePut, rel))) != 1 {
		t.Fatalf("fresh status version did not permit one unconfirmed terminal send: %v", err)
	}
	fresh := e.fb.seed(rel, end.Body)
	setVersion(blob.ETag(first.ReadAdmission.IfMatch))
	beforeRoot, _ := h.cells.object(cwPool)
	err = h.recoverPool()
	afterRoot, _ := h.cells.object(cwPool)
	if msg := rcCheckErr(err, true, errors.TypeTemporaryUnavailable, rcRetryable); msg != "" || beforeRoot.ETag != afterRoot.ETag || cwFirst(t, h.cells, string(tx)).Terminal.Observed {
		t.Fatalf("cold confirmation accepted the admission predecessor: %s (%v)", msg, err)
	}
	setVersion(fresh)
	if err := h.recoverPool(); err != nil || !cwFirst(t, h.cells, string(tx)).Terminal.Observed {
		t.Fatalf("fresh cold confirmation: %v", err)
	}
	got, err = h.s.CompleteRead(ctx, args)
	if err != nil || got.State.Type() != model.ExecutionResultTypeReadComplete || len(cwWrites(e.fb.events()[mark:], e.fb.on(fakePut, rel))) != 1 {
		t.Fatalf("completed observation replayed or returned no receipt: %v", err)
	}
}

// TestReadStartOperationID refuses a read reusing its own previously enrolled intent ID on the transition to
// NEW. A refused Pin returns no handle and must not leave a pending admission whose target was never sent.
func TestReadStartOperationID(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	e := newGGEnv(t, ggOptions{})
	c := new(readStartIDClient)
	h := wrappedHandoffProvider(t, e, 16, func(inner catalog.ControlClient) catalog.ControlClient {
		c.ControlClient = inner
		return c
	})
	call := ptDurable(t, e, rcProcess{s: h.s})
	pin, err := h.s.Pin(ctx, call)
	if msg := rcCheckErr(err, true, errors.TypeIdempotencyMismatch, rcPermanent); msg != "" || !pin.Registration.ID.IsZero() || !c.tried {
		t.Fatalf("reused intent ID: tried %t, handle %s, error %v: %s", c.tried, pin.Registration.ID, err, msg)
	}
	f := cwFirst(t, h.cells, string(call.Identity.Transaction))
	if f.ReadAdmission != nil {
		t.Fatal("refusal spent the read-admission slot")
	}
	if err := h.recoverPool(); err != nil {
		t.Fatalf("cold recovery after refused read start: %v", err)
	}
	f = cwFirst(t, h.cells, string(call.Identity.Transaction))
	st, err := chCatalogStatus(e.fb, chTxRel(call.Identity.Transaction, "status.pb"))
	if err != nil {
		t.Fatal(err)
	}
	if !f.Terminal.GetObserved() || f.Terminal.GetOperationId() == c.intent.String() || f.ReadAdmission != nil ||
		len(st.Attempts) != 1 || st.Attempts[0].Outcome != storage.AttemptOutcome_ATTEMPT_OUTCOME_ADMISSION_FAILED ||
		len(ggRegistry(t, e).Registrations) != 0 {
		t.Fatal("refused read did not finish its admission failure and release its registration")
	}
}
