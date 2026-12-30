package catalog_test

import (
	"testing"
	"time"

	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/proto"
)

// TestSuccessorLaneContention holds one successor's installation after dispatch but before it applies. A different
// identified transaction on a second Store cannot allocate an attempt behind its live lane. Once the first holder
// releases normally, the second transaction can reserve on a new call; neither takes over the old holder's clear.
func TestSuccessorLaneContention(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	e := newGGEnv(t, ggOptions{})
	// The contender needs a new physical acquisition ID for each 250 ms lane probe over the five-second wait.
	h := handoffProvider(t, e, 32)
	old := pendingHolder(t, e, h)
	if err := h.s.ReleaseReservation(ctx, old); err != nil {
		t.Fatal(err)
	}
	if err := h.s.Close(ctx); err != nil {
		t.Fatal(err)
	}
	now := e.fb.clock.Now()
	open := func(node string) (*catalog.Store, catalog.ReserveArgs) {
		t.Helper()
		s, recover, err := h.peer(node)
		if err != nil {
			t.Fatal(err)
		}
		if err := recover(); err != nil {
			t.Fatal(err)
		}
		x := pcTx{t: t, e: e.rcEnv, p: rcProcess{s: s}, principal: newTestPrincipal()}
		x.cmd = rcDrain(t, x.principal, node, now.Add(9*time.Minute))
		e.access.policy.allow(x.principal, "read", x.cmd.Kind())
		x.identify(now)
		return s, catalog.ReserveArgs{Identity: x.id, Command: x.cmd, Credential: e.access.credential(x.principal), Deadline: now.Add(4 * time.Minute)}
	}
	s1, a := open("node-b")
	s2, b := open("node-c")
	before, _ := e.fb.object(crRegistry)
	oldFirst := cwFirst(t, h.cells, string(old.Transaction))
	if ggRegistry(t, e).Reservation != nil || !oldFirst.Reservation.Clear.GetObserved() ||
		a.Identity.Transaction == b.Identity.Transaction {
		t.Fatal("expected a settled clearance and distinct successor transactions")
	}
	target := e.fb.arm(fakeFault{Match: e.fb.on(fakePut, crRegistry), Hold: true})
	var first model.PublicationTicket
	call := chGo(ctx, func() error {
		var err error
		first, err = s1.Reserve(ctx, a)
		return err
	})
	q := target.InFlight()
	mark, provider := len(e.fb.events()), len(h.cells.events())
	busy, err := s2.Reserve(ctx, b)
	events := e.fb.events()[mark:]
	refused := 0
	var firstProbe, lastProbe time.Time
	for _, ev := range events {
		if ev.Kind == fakeApplied && ev.Request.Client == "node-c" && e.fb.on(fakeAcquire, "control/publication")(ev.Request) {
			if ev.Code != "LeaseAlreadyPresent" {
				t.Errorf("unexpected lane acquisition result %d %q", ev.Status, ev.Code)
			}
			if refused == 0 {
				firstProbe = ev.At
			}
			lastProbe = ev.At
			refused++
		}
	}
	if msg := rcCheckErr(err, true, errors.TypeTemporaryUnavailable, rcRetryable); msg != "" || busy.ID != "" || refused != 20 || lastProbe.Sub(firstProbe) != 4750*time.Millisecond ||
		len(cwWrites(events, func(fakeRequest) bool { return true })) != 0 || len(cwWrites(h.cells.events()[provider:], func(fakeRequest) bool { return true })) != 0 {
		t.Errorf("contender did not exhaust its live lane wait: %s (%v); %d probes across %v", msg, err, refused, lastProbe.Sub(firstProbe))
	}
	held, _ := e.fb.object(crRegistry)
	if held.ETag != before.ETag || q.IfMatch != before.ETag || ggRegistry(t, e).Reservation != nil {
		t.Error("registry changed before the dispatched installation applied")
	}
	target.Apply()
	target.Respond(fakeAnswered)
	if err := call.wait(t); err != nil || first.Transaction != a.Identity.Transaction ||
		ggRegistry(t, e).GetReservation().GetTicketId() != first.ID {
		t.Fatalf("first installation: %v", err)
	}
	if err := s1.ReleaseReservation(ctx, first); err != nil {
		t.Fatal(err)
	}
	if err := h.recoverPool(); err != nil {
		t.Fatal(err)
	}
	if ggRegistry(t, e).Reservation != nil || !cwFirst(t, h.cells, string(first.Transaction)).GetReservation().GetClear().GetObserved() {
		t.Fatal("retry must begin after the first successor's clearance settled")
	}
	second, err := s2.Reserve(ctx, b)
	if err != nil || second.Transaction != b.Identity.Transaction || second.Holder == first.Holder ||
		ggRegistry(t, e).GetReservation().GetTicketId() != second.ID {
		t.Fatalf("contender after normal clearance: %v", err)
	}
	if err := s2.ReleaseReservation(ctx, second); err != nil {
		t.Fatal(err)
	}
	if err := h.recoverPool(); err != nil || ggRegistry(t, e).Reservation != nil ||
		!proto.Equal(oldFirst, cwFirst(t, h.cells, string(old.Transaction))) {
		t.Fatalf("last clearance: %v", err)
	}
}
