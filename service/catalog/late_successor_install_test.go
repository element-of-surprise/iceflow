package catalog_test

import (
	"bytes"
	"testing"
	"time"
	"uuid"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/proto"
)

// TestLateSuccessorInstall evaluates the successor's already-dispatched installation after Reserve returned no
// ticket and its Store stopped. A released lane and a refused cold start do not fence the held registry Put.
// With the registry version fixed, the fake accepts the live gate and refuses the expired gate. This is not
// evidence about Azure's clocks, delayed lease renewals or precedence between failing conditions.
func TestLateSuccessorInstall(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		expire  bool
		wantErr bool
	}{
		{"Success: fresh recovery confirms an installation applied after the caller stopped", false, false},
		{"Error: expired gate refuses the late installation but does not refund its enrollment", true, true},
	}
	for _, test := range tests {
		ctx := t.Context()
		e := newGGEnv(t, ggOptions{})
		h := handoffProvider(t, e, 16)
		old := pendingHolder(t, e, h)
		if err := h.s.ReleaseReservation(ctx, old); err != nil {
			t.Fatal(err)
		}
		s, start, err := h.reattach()
		if err != nil {
			t.Fatal(err)
		}
		if err := start(); err != nil {
			t.Fatal(err)
		}
		oldFirst := cwFirst(t, h.cells, string(old.Transaction))
		before, _ := e.fb.object(crRegistry)
		if ggRegistry(t, e).Reservation != nil || !oldFirst.GetReservation().GetClear().GetObserved() {
			t.Fatal("late installation needs the predecessor's ordinary clearance")
		}
		now := e.fb.clock.Now()
		x := pcTx{t: t, e: e.rcEnv, p: rcProcess{s: s}, principal: newTestPrincipal()}
		x.cmd = rcDrain(t, x.principal, "node-b", now.Add(9*time.Minute))
		e.access.policy.allow(x.principal, "read", x.cmd.Kind())
		x.identify(now)
		if err := h.recoverPool(); err != nil {
			t.Fatal(err)
		}
		baseline := h.balance()
		mark := len(e.fb.events())
		held := e.fb.arm(fakeFault{Match: e.fb.on(fakePut, crRegistry), Hold: true})
		var ticket model.PublicationTicket
		call := chGo(ctx, func() error {
			var err error
			ticket, err = s.Reserve(ctx, catalog.ReserveArgs{Identity: x.id, Command: x.cmd, Credential: e.access.credential(x.principal), Deadline: now.Add(4 * time.Minute)})
			return err
		})
		req := held.InFlight()
		held.Respond(fakeLost)
		err = call.wait(t)
		if msg := rcCheckErr(err, true, errors.TypeIndeterminateCommit, rcRetryable); msg != "" || ticket.ID != "" {
			t.Fatalf("%s: ambiguous installation returned a ticket or wrong error: %s (%v)", test.name, msg, err)
		}
		charge := h.balance()
		cut, pm := len(e.fb.events()), len(h.cells.events())
		if err := s.Close(ctx); err != nil {
			t.Fatal(err)
		}
		_, restart, err := h.peer("late-start")
		if err != nil {
			t.Fatal(err)
		}
		if len(e.fb.events()) != cut || len(h.cells.events()) != pm {
			t.Fatal("Store close or fresh attachment performed I/O")
		}
		root, _ := h.cells.object(cwPool)
		if err := restart(); rcCheckErr(err, true, errors.TypeTemporaryUnavailable, rcRetryable) != "" ||
			!successorRegistryRead(e, cut, "restart", string(before.ETag)) || cwReadsOnly(e.fb.events()[cut:]) != nil ||
			cwReadsOnly(h.cells.events()[pm:]) != nil || h.balance() != charge {
			t.Fatalf("%s: premature readiness or no observation of unchanged registry: %v", test.name, err)
		}
		f := cwFirst(t, h.cells, string(x.id.Transaction))
		r := f.Reservation
		lane, ok := e.fb.object("control/publication")
		if !ok || lane.Leased || lane.Lease != (blob.LeaseID{}) || r == nil || r.Observed || f.Terminal != nil || req.Client != "cold-store" || req.IfMatch != before.ETag ||
			r.GateLeaseId != uuid.UUID(req.Lease).String() || !bytes.Equal(req.Digest[:], r.Sha256) ||
			charge[1] != int64(len(r.Body)-len(before.Data)) || charge[1] <= 0 {
			t.Fatalf("%s: expected one funded pending installation with its lane no longer held", test.name)
		}
		var installed storage.LifetimesRecord
		if err := proto.Unmarshal(r.Body, &installed); err != nil {
			t.Fatal(err)
		}
		acquire, release := 0, 0
		for _, ev := range e.fb.events()[mark:cut] {
			q := ev.Request
			if ev.Kind != fakeApplied || ev.Status/100 != 2 || q.Client != req.Client || uuid.UUID(q.Lease).String() != installed.GetReservation().GetLaneLeaseId() {
				continue
			}
			if e.fb.on(fakeAcquire, "control/publication")(q) {
				acquire = ev.Seq
			}
			if e.fb.on(fakeRelease, "control/publication")(q) {
				release = ev.Seq
			}
		}
		statusName := chTxRel(x.id.Transaction, "status.pb")
		status, _ := e.fb.object(statusName)
		st, err := chCatalogStatus(e.fb, statusName)
		if err != nil || len(st.GetAttempts()) != 1 || st.Attempts[0].Phase != storage.AttemptPhase_ATTEMPT_PHASE_ADMITTING || acquire == 0 || release <= acquire {
			t.Fatalf("%s: missing admitting status or original lane release: %v", test.name, err)
		}
		growth := int64(len(f.Body)) - f.PriorSize
		reserved := charge[2] - baseline[2]
		if baseline[1] != 0 || reserved <= 0 || charge[3] != baseline[3] || charge[0] != baseline[0]+growth ||
			charge[4] != baseline[4]-growth-charge[1]-reserved {
			t.Fatalf("%s: admission funding: %v -> %v", test.name, baseline, charge)
		}
		if test.expire {
			e.fb.clock.Advance(16 * time.Second)
		}
		atCut, _ := e.fb.object(crRegistry)
		if atCut.Leased == test.expire || atCut.Lease != req.Lease || atCut.ETag != before.ETag {
			t.Fatalf("%s: wrong target conditions before late evaluation", test.name)
		}
		late := held.Apply()
		if late.Request.Call != req.Call || late.Request.Seq != req.Seq ||
			test.expire && (late.Status != 412 || late.Code != "LeaseNotPresentWithBlobOperation") || !test.expire && late.Status/100 != 2 {
			t.Fatalf("%s: late evaluation: %v", test.name, late)
		}
		if !test.expire {
			e.fb.clock.Advance(16 * time.Second)
		}
		atEnd, _ := e.fb.object(crRegistry)
		wantBody := r.Body
		if test.expire {
			wantBody = before.Data
		}
		cut, pm = len(e.fb.events()), len(h.cells.events())
		if err := restart(); rcCheckErr(err, test.wantErr, errors.TypeTemporaryUnavailable, rcRetryable) != "" ||
			!successorRegistryRead(e, cut, "restart", string(atEnd.ETag)) || !bytes.Equal(atEnd.Data, wantBody) || (atEnd.ETag == before.ETag) != test.expire {
			t.Fatalf("%s: wrong cold outcome after late evaluation: %v", test.name, err)
		}
		last := cwFirst(t, h.cells, string(x.id.Transaction))
		lastStatus, _ := e.fb.object(statusName)
		lastRoot, _ := h.cells.object(cwPool)
		writes := cwWrites(h.cells.events()[pm:], func(fakeRequest) bool { return true })
		wantWrites := 0
		end := h.balance()
		want := charge
		if !test.expire {
			want[0] += want[1]
			want[1] = 0
			f.Reservation.Observed = true
			wantWrites = 1
		}
		if !proto.Equal(last, f) || lastStatus.ETag != status.ETag || !bytes.Equal(lastStatus.Data, status.Data) ||
			cwReadsOnly(e.fb.events()[cut:]) != nil || (lastRoot.ETag == root.ETag) != test.expire || len(writes) != wantWrites ||
			wantWrites == 1 && (writes[0].Request.Client != "restart" || !h.cells.on(fakePut, cwPool)(writes[0].Request) || writes[0].Request.IfMatch != root.ETag) ||
			len(cwWrites(e.fb.events()[mark:], e.fb.on(fakePut, crRegistry))) != 1 || !proto.Equal(oldFirst, cwFirst(t, h.cells, string(old.Transaction))) ||
			end != want {
			t.Fatalf("%s: late recovery replayed, cleared or misaccounted the installation: %v -> %v", test.name, charge, end)
		}
	}
}
