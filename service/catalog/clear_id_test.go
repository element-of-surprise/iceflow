package catalog_test

import (
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// clearIDClient forwards the sequential fixture's writes, recording its latest identity create and optionally
// substituting a captured physical operation ID for a first attempt, installation, renewal, terminal status or clear.
type clearIDClient struct {
	catalog.ControlClient
	identity  uuid.UUID
	reuse     bool
	installID uuid.UUID
	statusID  uuid.UUID
	firstID   uuid.UUID
}

// Write substitutes the selected ID only on the matching registry or status write.
func (c *clearIDClient) Write(ctx context.Context, w catalog.ControlWrite) (blob.WriteResult, error) {
	if strings.HasSuffix(w.Put.Location, "/identity.pb") {
		c.identity = w.ID
	}
	if c.reuse && w.Use == catalog.ControlRequired && strings.HasSuffix(w.Put.Location, "/control/lifetimes.pb") {
		w.ID = c.identity
	}
	if c.installID != uuid.Nil() && w.Use == catalog.ControlNewGrowth && strings.HasSuffix(w.Put.Location, "/control/lifetimes.pb") {
		w.ID = c.installID
	}
	if c.statusID != uuid.Nil() && w.Use == catalog.ControlRequired && strings.HasSuffix(w.Put.Location, "/status.pb") {
		w.ID = c.statusID
	}
	if c.firstID != uuid.Nil() && w.Work.Attempt == 1 && w.Begin != nil && strings.HasSuffix(w.Put.Location, "/status.pb") {
		w.ID = c.firstID
	}
	return c.ControlClient.Write(ctx, w)
}

// TestFirstAttemptOperationID refuses an already used physical ID before the successor spends the only
// first-attempt enrollment. Its next Reserve with a fresh ID can still allocate attempt one and clear its ticket.
func TestFirstAttemptOperationID(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	e := newGGEnv(t, ggOptions{})
	c := new(clearIDClient)
	h := wrappedHandoffProvider(t, e, 16, func(inner catalog.ControlClient) catalog.ControlClient { c.ControlClient = inner; return c })
	now := e.fb.clock.Now()
	x := pcTx{t: t, e: e.rcEnv, p: rcProcess{s: h.s}, principal: newTestPrincipal()}
	x.cmd = rcDrain(t, x.principal, "node-a", now.Add(9*time.Minute))
	e.access.policy.allow(x.principal, x.cmd.Kind())
	x.identify(now)
	foreign := c.identity
	x.cmd = rcDrain(t, x.principal, "node-b", now.Add(9*time.Minute))
	x.identify(now)
	if foreign == uuid.Nil() || foreign == c.identity {
		t.Fatal("missing distinct foreign identity ID")
	}
	if err := h.recoverPool(); err != nil {
		t.Fatal(err)
	}
	prior, _ := h.cells.object(cwPool)
	funded := h.balance()
	mark := len(e.fb.events())
	args := catalog.ReserveArgs{Identity: x.id, Command: x.cmd, Credential: e.access.credential(x.principal), Deadline: now.Add(4 * time.Minute)}
	c.firstID = foreign
	ticket, err := h.s.Reserve(ctx, args)
	c.firstID = uuid.Nil()
	if msg := rcCheckErr(err, true, errors.TypeIdempotencyMismatch, rcPermanent); msg != "" || ticket.ID != "" {
		t.Fatalf("duplicate attempt ID: %v: %s", ticket, msg)
	}
	after, _ := h.cells.object(cwPool)
	if prior.ETag != after.ETag || h.balance() != funded || len(cwWrites(e.fb.events()[mark:], func(fakeRequest) bool { return true })) != 0 {
		t.Fatal("refusal spent the first attempt's enrollment, funding or target write")
	}
	if err := h.recoverPool(); err != nil {
		t.Fatal(err)
	}
	ticket, err = h.s.Reserve(ctx, args)
	if err != nil || ticket.Attempt != 1 {
		t.Fatalf("fresh first attempt: %v %v", ticket, err)
	}
	if err := h.s.ReleaseReservation(ctx, ticket); err != nil {
		t.Fatal(err)
	}
	if err := h.recoverPool(); err != nil || ggRegistry(t, e).Reservation != nil {
		t.Fatalf("fresh ticket clearance: %v", err)
	}
}

// TestTicketInstallOperationID checks that an existing foreign ID cannot consume the provider's installation
// receipt. The Store may already have allocated its first attempt; recovery must not find an unsent reservation.
func TestTicketInstallOperationID(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	e := newGGEnv(t, ggOptions{})
	c := new(clearIDClient)
	h := wrappedHandoffProvider(t, e, 16, func(inner catalog.ControlClient) catalog.ControlClient {
		c.ControlClient = inner
		return c
	})
	start := e.fb.clock.Now()
	x := pcTx{t: t, e: e.rcEnv, p: rcProcess{s: h.s}, principal: newTestPrincipal()}
	x.cmd = rcDrain(t, x.principal, "node-a", start.Add(9*time.Minute))
	e.access.policy.allow(x.principal, "read", x.cmd.Kind())
	x.identify(start)
	c.installID = c.identity
	x.cmd = rcDrain(t, x.principal, "node-b", start.Add(9*time.Minute))
	x.identify(start)
	if c.installID == uuid.Nil() || c.installID == c.identity {
		t.Fatal("foreign ID not distinct")
	}
	before, _ := e.fb.object(crRegistry)
	mark := len(e.fb.events())
	ticket, err := h.s.Reserve(ctx, catalog.ReserveArgs{Identity: x.id, Command: x.cmd,
		Credential: e.access.credential(x.principal), Deadline: start.Add(4 * time.Minute)})
	if msg := rcCheckErr(err, true, errors.TypeIdempotencyMismatch, rcPermanent); msg != "" || ticket.ID != "" {
		t.Fatalf("reused installation ID: %v, %s", ticket, msg)
	}
	after, _ := e.fb.object(crRegistry)
	f := cwFirst(t, h.cells, string(x.id.Transaction))
	if f.Reservation != nil || after.ETag != before.ETag || len(cwWrites(e.fb.events()[mark:], e.fb.on(fakePut, crRegistry))) != 0 {
		t.Fatal("duplicate ID enrolled or sent an installation")
	}
	if err := h.recoverPool(); err != nil {
		t.Fatalf("cold recovery after refused installation: %v", err)
	}
}

// TestTicketRenewalOperationID checks that a foreign cell's existing ID cannot consume a renewal and leave the
// original ticket unable to clear. It also checks the terminal enrollment needed to release that renewed ticket.
// A new ID still works at each stage after the refusal.
func TestTicketRenewalOperationID(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	e := newGGEnv(t, ggOptions{})
	c := new(clearIDClient)
	h := wrappedHandoffProvider(t, e, 16, func(inner catalog.ControlClient) catalog.ControlClient {
		c.ControlClient = inner
		return c
	})
	start := e.fb.clock.Now()
	x := pcTx{t: t, e: e.rcEnv, p: rcProcess{s: h.s}, principal: newTestPrincipal()}
	x.cmd = rcDrain(t, x.principal, "node-a", start.Add(9*time.Minute))
	e.access.policy.allow(x.principal, "read", x.cmd.Kind())
	x.identify(start)
	ticket, err := h.s.Reserve(ctx, catalog.ReserveArgs{Identity: x.id, Command: x.cmd,
		Credential: e.access.credential(x.principal), Deadline: start.Add(4 * time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	x.cmd = rcDrain(t, x.principal, "node-b", start.Add(9*time.Minute))
	x.identify(start)
	if x.id.Transaction == ticket.Transaction || c.identity == uuid.Nil() {
		t.Fatal("foreign transaction not established")
	}
	if err := h.recoverPool(); err != nil {
		t.Fatal(err)
	}
	provider, _ := h.cells.object(cwPool)
	target, _ := e.fb.object(crRegistry)
	mark := len(e.fb.events())
	e.fb.clock.Advance(5 * time.Second)
	c.reuse = true
	_, err = h.s.RenewReservation(ctx, ticket)
	c.reuse = false
	afterRoot, _ := h.cells.object(cwPool)
	afterRegistry, _ := e.fb.object(crRegistry)
	if msg := rcCheckErr(err, true, errors.TypeIdempotencyMismatch, rcPermanent); msg != "" ||
		provider.ETag != afterRoot.ETag || target.ETag != afterRegistry.ETag ||
		len(cwWrites(e.fb.events()[mark:], e.fb.on(fakePut, crRegistry))) != 0 {
		t.Fatalf("reused ID: %s; provider %s -> %s, target %s -> %s", msg, provider.ETag, afterRoot.ETag, target.ETag, afterRegistry.ETag)
	}
	if _, err := h.s.RenewReservation(ctx, ticket); err != nil {
		t.Fatalf("fresh renewal: %v", err)
	}
	if err := h.recoverPool(); err != nil {
		t.Fatal(err)
	}
	provider, _ = h.cells.object(cwPool)
	target, _ = e.fb.object(crRegistry)
	status := chTxRel(ticket.Transaction, "status.pb")
	prior, _ := e.fb.object(status)
	mark = len(e.fb.events())
	c.statusID = c.identity
	err = h.s.ReleaseReservation(ctx, ticket)
	c.statusID = uuid.Nil()
	afterRoot, _ = h.cells.object(cwPool)
	afterStatus, _ := e.fb.object(status)
	afterRegistry, _ = e.fb.object(crRegistry)
	if msg := rcCheckErr(err, true, errors.TypeIdempotencyMismatch, rcPermanent); msg != "" ||
		provider.ETag != afterRoot.ETag || afterStatus.ETag != prior.ETag || afterRegistry.ETag != target.ETag ||
		len(cwWrites(e.fb.events()[mark:], e.fb.on(fakePut, status))) != 0 || len(cwWrites(e.fb.events()[mark:], e.fb.on(fakePut, crRegistry))) != 0 {
		t.Fatalf("reused terminal ID: %s; provider %s -> %s, status %s -> %s", msg, provider.ETag, afterRoot.ETag, prior.ETag, afterStatus.ETag)
	}
	if err := h.recoverPool(); err != nil {
		t.Fatalf("cold recovery before a fresh terminal ID: %v", err)
	}
	if err := h.s.ReleaseReservation(ctx, ticket); err != nil {
		t.Fatalf("release after renewal: %v", err)
	}
	if err := h.recoverPool(); err != nil {
		t.Fatal(err)
	}
	f := cwFirst(t, h.cells, string(ticket.Transaction))
	end := f.GetReservation()
	if !f.Terminal.GetObserved() || f.Terminal.GetOperationId() == c.identity.String() ||
		len(end.Renewals) != 1 || !end.Renewals[0].Observed || !end.GetClear().GetObserved() || ggRegistry(t, e).Reservation != nil {
		t.Fatal("holder did not finish one renewal and one clearance")
	}
}

// TestClearOperationID checks that an existing ID in either transaction's cell cannot consume the holder's single
// clear slot. The original holder can still clear with a new ID; neither a successful local release nor a provider
// read alone would prove that the target registry changed.
func TestClearOperationID(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		holder  bool
		wantErr bool
	}{
		{name: "Success: fresh clear ID"},
		{name: "Error: clear reuses another identity create ID", wantErr: true},
		{name: "Error: clear reuses its holder's identity create ID", holder: true, wantErr: true},
	}
	for _, test := range tests {
		ctx := t.Context()
		e := newGGEnv(t, ggOptions{})
		c := new(clearIDClient)
		h := wrappedHandoffProvider(t, e, 12, func(inner catalog.ControlClient) catalog.ControlClient {
			c.ControlClient = inner
			return c
		})
		start := e.fb.clock.Now()
		x := pcTx{t: t, e: e.rcEnv, p: rcProcess{s: h.s}, principal: newTestPrincipal()}
		x.cmd = rcDrain(t, x.principal, "node-a", start.Add(9*time.Minute))
		e.access.policy.allow(x.principal, "read", x.cmd.Kind())
		x.identify(start)
		ticket, err := h.s.Reserve(ctx, catalog.ReserveArgs{Identity: x.id, Command: x.cmd,
			Credential: e.access.credential(x.principal), Deadline: start.Add(4 * time.Minute)})
		if err != nil {
			t.Fatalf("TestClearOperationID(%s): Reserve: %v", test.name, err)
		}
		x.plan = catalog.ExecutionPlan{ConstraintGraph: pcGraph(t)}
		e.pubs.policy.allow(e.pubs.process(ticket.Holder), rcStage(catalog.StageAdmission))
		if err := x.tryPin(catalog.PinArgs{Kind: catalog.PinWriter, Deadline: start.Add(3 * time.Minute), Reservation: &ticket}); err == nil {
			t.Fatalf("TestClearOperationID(%s): unexpected writer pin", test.name)
		}
		first := c.identity
		x.cmd = rcDrain(t, x.principal, "node-b", start.Add(9*time.Minute))
		x.identify(start)
		if c.identity == uuid.Nil() || c.identity == first || x.id.Transaction == ticket.Transaction {
			t.Fatalf("TestClearOperationID(%s): missing distinct second identity", test.name)
		}
		if err := h.recoverPool(); err != nil {
			t.Fatalf("TestClearOperationID(%s): recovery before clearance: %v", test.name, err)
		}
		root, _ := h.cells.object(cwPool)
		held, _ := e.fb.object(crRegistry)
		mark := len(e.fb.events())
		c.reuse = test.wantErr
		if test.holder {
			c.identity = first
		}
		err = h.s.ReleaseReservation(ctx, ticket)
		if (err != nil) != test.wantErr {
			t.Fatalf("TestClearOperationID(%s): release: %v", test.name, err)
		}
		if test.wantErr {
			next, _ := h.cells.object(cwPool)
			o, _ := e.fb.object(crRegistry)
			// replace must not treat a known reused ID as an indeterminate registry write.
			if fakeTypeOf(err) != errors.TypeIdempotencyMismatch || !errors.Details(err).GetPermanent() ||
				next.ETag != root.ETag || o.ETag != held.ETag || len(cwWrites(e.fb.events()[mark:], e.fb.on(fakePut, crRegistry))) != 0 {
				t.Fatalf("TestClearOperationID(%s): refused ID changed provider %s -> %s or registry %s -> %s: %v", test.name, root.ETag, next.ETag, held.ETag, o.ETag, err)
			}
			c.reuse = false
			if err := h.s.ReleaseReservation(ctx, ticket); err != nil {
				t.Fatalf("TestClearOperationID(%s): fresh clear: %v", test.name, err)
			}
		}
		if err := h.recoverPool(); err != nil {
			t.Fatalf("TestClearOperationID(%s): final recovery: %v", test.name, err)
		}
		if ggRegistry(t, e).Reservation != nil || !cwFirst(t, h.cells, string(ticket.Transaction)).GetReservation().GetClear().GetObserved() ||
			len(cwWrites(e.fb.events()[mark:], e.fb.on(fakePut, crRegistry))) != 1 {
			t.Fatalf("TestClearOperationID(%s): expected exactly one sent and observed clear", test.name)
		}
	}
}
