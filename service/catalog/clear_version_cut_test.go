package catalog_test

import (
	"bytes"
	"crypto/sha256"
	"testing"
	"time"
	"uuid"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/proto"
)

// pendingHolder creates a first DrainMember ticket whose writer Pin was refused, and settles
// its terminal status without attempting to clear the installed registry.
func pendingHolder(t *testing.T, e *ggEnv, h cwHandoff) model.PublicationTicket {
	t.Helper()
	now := e.fb.clock.Now()
	x := pcTx{t: t, e: e.rcEnv, p: rcProcess{s: h.s}, principal: newTestPrincipal()}
	x.cmd = rcDrain(t, x.principal, "node-a", now.Add(9*time.Minute))
	e.access.policy.allow(x.principal, "read", x.cmd.Kind())
	x.identify(now)
	ticket, err := h.s.Reserve(t.Context(), catalog.ReserveArgs{Identity: x.id, Command: x.cmd, Credential: e.access.credential(x.principal), Deadline: now.Add(4 * time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	x.plan = catalog.ExecutionPlan{ConstraintGraph: pcGraph(t)}
	e.pubs.policy.allow(e.pubs.process(ticket.Holder), rcStage(catalog.StageAdmission))
	if err := x.tryPin(catalog.PinArgs{Kind: catalog.PinWriter, Deadline: now.Add(3 * time.Minute), Reservation: &ticket}); err == nil {
		t.Fatal("writer pin unexpectedly admitted")
	}
	if err := h.recoverPool(); err != nil {
		t.Fatal(err)
	}
	f := cwFirst(t, h.cells, string(ticket.Transaction))
	r := ggRegistry(t, e).GetReservation()
	b := h.balance()
	if !f.GetTerminal().GetObserved() || !f.GetReservation().GetObserved() || f.Reservation.Clear != nil ||
		r.GetTicketId() != ticket.ID || r.GetHolderIncarnation() != ticket.Holder || b[1] != 0 || b[2] != 0 || b[3] != 0 {
		t.Fatal("expected the terminal holder with a confirmed installation and no enrolled clearance")
	}
	return ticket
}

// TestClearVersionCut changes only the provider format marker through a conditional fixture write. It
// distinguishes an old clear's enrollment CAS, the version captured by its post-enrollment GET, and its target Put.
// No row implements a migration, deploys a new reader, or lets a successor issue a clear.
func TestClearVersionCut(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		stage   string
		wantErr bool
	}{
		{"Error: changed provider version refuses the delayed enrollment", "enroll", true},
		{"Error: new marker at the post-enrollment GET prevents dispatch", "new read", true},
		{"Success: old version returned after the marker permits a later target dispatch", "old read", false},
		{"Success: changed provider version cannot recall a dispatched target clear", "target", false},
	}
	for _, test := range tests {
		ctx := t.Context()
		e := newGGEnv(t, ggOptions{})
		h := handoffProvider(t, e, 12)
		ticket := pendingHolder(t, e, h)
		prior, _ := e.fb.object(crRegistry)
		var parked *fakeArmed
		switch test.stage {
		case "target":
			parked = e.fb.arm(fakeFault{Match: e.fb.on(fakePut, crRegistry), Hold: true})
		case "enroll":
			parked = h.cells.arm(fakeFault{Match: h.cells.on(fakePut, cwPool), Hold: true})
		default:
			put, get := h.cells.on(fakePut, cwPool), h.cells.on(fakeGet, cwPool)
			enrolled := false
			parked = h.cells.arm(fakeFault{Match: func(r fakeRequest) bool {
				enrolled = enrolled || (r.Client == "p" && put(r))
				return enrolled && r.Client == "p" && get(r)
			}, Hold: true})
		}
		mark := len(e.fb.events())
		call := chGo(ctx, func() error { return h.s.ReleaseReservation(ctx, ticket) })
		request := parked.InFlight()
		before, _ := h.cells.object(cwPool)
		var root dispatch.ScopeCells
		if err := proto.Unmarshal(before.Data, &root); err != nil {
			t.Fatal(err)
		}
		end := cwFirst(t, h.cells, string(ticket.Transaction)).GetReservation().GetClear()
		if (end != nil) != (test.stage != "enroll") || end.GetObserved() {
			t.Fatal("fixture paused on wrong side of enrollment")
		}
		var ev fakeEvent
		if test.stage == "old read" {
			ev = parked.Apply()
			if ev.ETag != before.ETag {
				t.Fatalf("%s: wrong pre-marker read", test.name)
			}
		}
		root.FormatVersion = 2
		data := chMarshal(t, &root)
		marker, err := h.cells.client("format-marker", 1).Put(ctx, blob.PutArgs{Location: h.cells.location(cwPool),
			Body: &chBody{data: data}, Size: int64(len(data)), SHA256: sha256.Sum256(data), IfMatch: before.ETag})
		if err != nil {
			t.Fatal(err)
		}
		cellMark, targetMark := len(h.cells.events()), len(e.fb.events())
		coldErr := h.recoverPool()
		coldGets := 0
		for _, event := range h.cells.events()[cellMark:] {
			if event.Kind == fakeApplied {
				if event.Request.Op != fakeGet || event.Request.Name != h.cells.name(cwPool) || event.ETag != marker.ETag {
					t.Errorf("%s: unexpected cold request %v", test.name, event)
				}
				coldGets++
			}
		}
		if msg := rcCheckErr(coldErr, true, errors.TypeCorruptMetadata, rcPermanent); msg != "" || coldGets != 1 || len(e.fb.events()) != targetMark || len(cwWrites(h.cells.events()[cellMark:], func(fakeRequest) bool { return true })) != 0 {
			t.Errorf("%s: old cold reader did not refuse read-only: %v", test.name, coldErr)
		}
		if test.stage != "old read" {
			ev = parked.Apply()
		}
		parked.Respond(fakeAnswered)
		err = call.wait(t)
		after, _ := e.fb.object(crRegistry)
		post, _ := h.cells.object(cwPool)
		writes := cwWrites(e.fb.events()[mark:], e.fb.on(fakePut, crRegistry))
		if post.ETag != marker.ETag || !bytes.Equal(post.Data, data) {
			t.Fatalf("%s: old caller overwrote the new marker", test.name)
		}
		if !test.wantErr {
			if err != nil || ev.Status/100 != 2 || len(writes) != 1 || writes[0].Request.Client != "borrow" ||
				writes[0].Request.IfMatch != prior.ETag || writes[0].Request.Lease == (blob.LeaseID{}) ||
				uuid.UUID(writes[0].Request.Lease).String() != end.GateLeaseId || !bytes.Equal(writes[0].Request.Digest[:], end.Sha256) ||
				(writes[0].Seq > targetMark) != (test.stage == "old read") || after.ETag == prior.ETag || ggRegistry(t, e).Reservation != nil {
				t.Errorf("%s: old target request %v status %d, release %v", test.name, request, ev.Status, err)
			}
		} else if request.Client != "p" || len(writes) != 0 || after.ETag != prior.ETag ||
			(test.stage == "enroll" && (err == nil || ev.Status != 412 || request.IfMatch != before.ETag)) ||
			(test.stage == "new read" && (ev.ETag != marker.ETag || rcCheckErr(err, true, errors.TypeCorruptMetadata, rcPermanent) != "")) {
			t.Errorf("%s: old enrollment request %v status %d, release %v", test.name, request, ev.Status, err)
		}
	}
}
