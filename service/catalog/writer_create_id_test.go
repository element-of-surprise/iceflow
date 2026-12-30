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
	"github.com/element-of-surprise/iceflow/service/model"
)

// writerCreateID substitutes an identity-create ID in the selected attempt-one immutable create.
type writerCreateID struct {
	catalog.ControlClient
	target   string
	identity uuid.UUID
	location string
}

// Write forwards all other writes unchanged, including the holder's terminal failure and ticket clearance.
func (c *writerCreateID) Write(ctx context.Context, w catalog.ControlWrite) (blob.WriteResult, error) {
	if strings.HasSuffix(w.Put.Location, "/identity.pb") {
		c.identity = w.ID
	}
	if w.Work.Attempt == 1 && w.Put.IfNoneMatch && strings.Contains(w.Put.Location, c.target) {
		w.ID, c.location = c.identity, w.Put.Location
	}
	return c.ControlClient.Write(ctx, w)
}

// TestWriterCreateOperationID checks that an immutable manifest or intent refused for a known duplicate ID
// does not leave a pending create blocking recovery. The holder's release, not this earlier Pin refusal, records
// the admission failure and clears its ticket.
func TestWriterCreateOperationID(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		intent bool
	}{
		{"Error: duplicate physical ID for writer roots", false},
		{"Error: duplicate physical ID for writer intent", true},
	}
	for _, test := range tests {
		ctx := t.Context()
		e := newGGEnv(t, ggOptions{})
		c := &writerCreateID{target: "/control/roots/"}
		if test.intent {
			c.target = "/intent.pb"
		}
		h := wrappedHandoffProvider(t, e, 12, func(inner catalog.ControlClient) catalog.ControlClient { c.ControlClient = inner; return c })
		now := e.fb.clock.Now()
		x := pcTx{t: t, e: e.rcEnv, p: rcProcess{s: h.s}, principal: newTestPrincipal()}
		x.cmd = rcDrain(t, x.principal, "node-a", now.Add(9*time.Minute))
		e.access.policy.allow(x.principal, "read", x.cmd.Kind())
		x.identify(now)
		ticket, err := h.s.Reserve(ctx, catalog.ReserveArgs{Identity: x.id, Command: x.cmd, Credential: e.access.credential(x.principal), Deadline: now.Add(4 * time.Minute)})
		if err != nil {
			t.Fatal(err)
		}
		x.plan = catalog.ExecutionPlan{ConstraintGraph: pcGraph(t)}
		e.pubs.policy.allow(e.pubs.process(ticket.Holder), rcStage(catalog.StageAdmission))
		mark := len(e.fb.events())
		err = x.tryPin(catalog.PinArgs{Kind: catalog.PinWriter, Deadline: now.Add(3 * time.Minute), Reservation: &ticket})
		if msg := rcCheckErr(err, true, errors.TypeIdempotencyMismatch, rcPermanent); msg != "" || c.location == "" || c.identity == uuid.Nil() {
			t.Fatalf("%s: duplicate not refused: %v", test.name, err)
		}
		if n := len(cwWrites(e.fb.events()[mark:], func(r fakeRequest) bool { return e.fb.locate(r.Name) == c.location })); n != 0 {
			t.Errorf("%s: sent refused create %d times", test.name, n)
		}
		root := cwPoolRecord(t, h.cells)
		if len(root.CursorRoots) != 0 && (!test.intent || len(root.CursorRoots) != 1 || root.CursorRoots[0].Transaction != string(ticket.Transaction) || root.CursorRoots[0].Intent != nil) || test.intent && len(root.CursorRoots) == 0 {
			t.Errorf("%s: wrong manifest inventory after refusal", test.name)
		}
		if err := h.recoverPool(); err != nil {
			t.Errorf("%s: unsent create blocks recovery: %v", test.name, err)
			continue
		}
		if cwFirst(t, h.cells, string(x.id.Transaction)).GetTerminal() != nil {
			t.Errorf("%s: writer terminated before its holder released", test.name)
		}
		if err := h.s.ReleaseReservation(ctx, ticket); err != nil {
			t.Errorf("%s: release: %v", test.name, err)
		}
		err = h.recoverPool()
		f := cwFirst(t, h.cells, string(x.id.Transaction))
		if err != nil || ggRegistry(t, e).Reservation != nil || !f.GetTerminal().GetObserved() || !f.GetReservation().GetClear().GetObserved() {
			t.Errorf("%s: ticket still present or recovery failed: %v", test.name, err)
		}
	}
}

// TestReadOutputOperationID refuses an already used physical ID without enrolling its declaration or result.
// The pre-existing read registration survives; an independently funded upload may already have succeeded.
func TestReadOutputOperationID(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, target string
		uploaded     bool
	}{
		{"Error: duplicate on read upload declaration", "/uploads/", false},
		{"Error: duplicate on read result payload", "/result.pb", true},
	}
	for _, test := range tests {
		ctx := t.Context()
		e := newGGEnv(t, ggOptions{})
		c := &writerCreateID{target: test.target}
		h := wrappedHandoffProvider(t, e, 16, func(inner catalog.ControlClient) catalog.ControlClient { c.ControlClient = inner; return c })
		call := ptDurable(t, e, rcProcess{s: h.s})
		pin, err := h.s.Pin(ctx, call)
		if err != nil {
			t.Fatal(err)
		}
		args := catalog.CompleteReadArgs{Pin: pin, Command: call.Command, Identity: *call.Identity, Result: pcResult(t, 2)}
		mark := len(e.fb.events())
		got, err := h.s.CompleteRead(ctx, args)
		if msg := rcCheckErr(err, true, errors.TypeIdempotencyMismatch, rcPermanent); msg != "" || got.Transaction != "" || c.location == "" || c.identity == uuid.Nil() {
			t.Fatalf("%s: wrong refusal: %v (%s)", test.name, err, msg)
		}
		if n := len(cwWrites(e.fb.events()[mark:], func(r fakeRequest) bool { return e.fb.locate(r.Name) == c.location })); n != 0 {
			t.Errorf("%s: sent refused create %d times", test.name, n)
		}
		root := cwPoolRecord(t, h.cells)
		if len(root.CursorRoots) != 1 {
			t.Fatal("expected one read manifest")
		}
		r := root.CursorRoots[0]
		if r.Transaction != string(call.Identity.Transaction) || r.Result != nil || (r.Upload != nil) != test.uploaded || r.Upload.GetObserved() != test.uploaded || len(ggRegistry(t, e).Registrations) != 1 {
			t.Errorf("%s: wrong output enrollment or registration", test.name)
		}
		if err := h.recoverPool(); err != nil {
			t.Errorf("%s: unsent output blocked recovery: %v", test.name, err)
			continue
		}
		c.target = "/never-injected/"
		got, err = h.s.CompleteRead(ctx, args)
		if err != nil || got.State.Type() != model.ExecutionResultTypeReadComplete {
			t.Errorf("%s: fresh completion: %v", test.name, err)
		}
	}
}
