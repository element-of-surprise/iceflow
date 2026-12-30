package catalog_test

import (
	"bytes"
	"testing"
	"time"
	"uuid"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"google.golang.org/protobuf/proto"
)

// TestSuccessorInstallOutcome faults the new writer's installation only after the old holder cleared normally.
// Losing the provider CAS reply cannot send the installation. Losing a target reply can return a ticket only
// after exact readback. A later recovery never sends either replacement or reverses the old clearance.
func TestSuccessorInstallOutcome(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name                         string
		provider                     bool
		reply                        fakeReply
		enrolled, installed, wantErr bool
	}{
		{"Error: provider loses installation before applying", true, fakeDropped, false, false, true},
		{"Error: provider applies installation enrollment but loses reply", true, fakeLost, true, false, true},
		{"Error: target drops installation", false, fakeDropped, true, false, true},
		{"Success: target applies installation then loses reply", false, fakeLost, true, true, false},
	}
	for _, test := range tests {
		ctx := t.Context()
		e := newGGEnv(t, ggOptions{})
		h := handoffProvider(t, e, 16)
		old := pendingHolder(t, e, h)
		previous := ggRegistry(t, e).GetReservation()
		if err := h.s.ReleaseReservation(ctx, old); err != nil {
			t.Fatal(err)
		}
		s, cold, err := h.reattach()
		if err != nil {
			t.Fatal(err)
		}
		if err := cold(); err != nil {
			t.Fatal(err)
		}
		before, _ := e.fb.object(crRegistry)
		if ggRegistry(t, e).Reservation != nil || !cwFirst(t, h.cells, string(old.Transaction)).Reservation.Clear.GetObserved() {
			t.Fatal("old clearance not settled")
		}
		now := e.fb.clock.Now()
		x := pcTx{t: t, e: e.rcEnv, p: rcProcess{s: s}, principal: newTestPrincipal()}
		x.cmd = rcDrain(t, x.principal, "node-b", now.Add(9*time.Minute))
		e.access.policy.allow(x.principal, "read", x.cmd.Kind())
		x.identify(now)
		if x.id.Transaction == old.Transaction {
			t.Fatal("expected a new transaction")
		}
		if err := h.recoverPool(); err != nil {
			t.Fatal(err)
		}
		baseline := h.balance()
		mark := len(e.fb.events())
		matched := false
		if test.provider {
			h.cells.arm(fakeFault{Match: func(q fakeRequest) bool {
				if q.Client != "restart" || !h.cells.on(fakePut, cwPool)(q) {
					return false
				}
				var r dispatch.ScopeCells
				if proto.Unmarshal(q.body, &r) != nil {
					return false
				}
				for _, a := range r.Allocations {
					if a.Transaction == string(x.id.Transaction) && a.GetFirstAttempt().GetReservation() != nil {
						matched = true
						return true
					}
				}
				return false
			}, Reply: test.reply})
		} else {
			e.fb.arm(fakeFault{Match: e.fb.on(fakePut, crRegistry), Reply: test.reply})
		}
		ticket, err := s.Reserve(ctx, catalog.ReserveArgs{Identity: x.id, Command: x.cmd, Credential: e.access.credential(x.principal), Deadline: now.Add(4 * time.Minute)})
		if msg := rcCheckErr(err, test.wantErr, errors.TypeIndeterminateCommit, rcRetryable); msg != "" || (ticket.ID == "") != test.wantErr || test.provider && !matched {
			t.Fatalf("%s: wrong Reserve outcome: %s (%v)", test.name, msg, err)
		}
		f := cwFirst(t, h.cells, string(x.id.Transaction))
		writes := cwWrites(e.fb.events()[mark:], e.fb.on(fakePut, crRegistry))
		n := 1
		if test.provider {
			n = 0
		}
		if (f.Reservation != nil) != test.enrolled || f.Terminal != nil || len(writes) != n ||
			n == 1 && (writes[0].Request.Client != "cold-store" || writes[0].Request.IfMatch != before.ETag) {
			t.Fatalf("%s: wrong enrollment or target dispatch", test.name)
		}
		st, err := chCatalogStatus(e.fb, chTxRel(x.id.Transaction, "status.pb"))
		if err != nil || len(st.GetAttempts()) != 1 || st.Attempts[0].Phase != storage.AttemptPhase_ATTEMPT_PHASE_ADMITTING {
			t.Fatalf("%s: lost admitting status: %v", test.name, err)
		}
		after, _ := e.fb.object(crRegistry)
		rec := ggRegistry(t, e)
		if (after.ETag != before.ETag) != test.installed || (rec.Reservation != nil) != test.installed || test.installed && (ticket.Holder == old.Holder || rec.Reservation.TicketId != ticket.ID || rec.Reservation.TransactionId != string(x.id.Transaction)) {
			t.Fatalf("%s: wrong registry after Reserve", test.name)
		}
		balance := h.balance()
		if !f.Observed || baseline[1] != 0 || baseline[2] != 0 || balance[2] <= baseline[2] {
			t.Fatalf("%s: admitting attempt lacks its separate completion reserve: %v -> %v", test.name, baseline, balance)
		}
		var delta int64
		if r := f.Reservation; r != nil {
			var body storage.LifetimesRecord
			if err := proto.Unmarshal(r.Body, &body); err != nil {
				t.Fatal(err)
			}
			v := body.GetReservation()
			oldRec := cwFirst(t, h.cells, string(old.Transaction)).Reservation
			if r.Observed || r.IfMatch != string(before.ETag) || !bytes.Equal(r.PriorBody, before.Data) ||
				v.GetTransactionId() != string(x.id.Transaction) || v.GetAttemptId() != 1 || v.GetHolderIncarnation() == previous.HolderIncarnation ||
				v.GetTicketId() == previous.TicketId || v.GetLaneLeaseId() == previous.LaneLeaseId || r.GateLeaseId == oldRec.GateLeaseId || r.GateLeaseId == oldRec.Clear.GateLeaseId {
				t.Fatalf("%s: wrong successor enrollment", test.name)
			}
			if n == 1 {
				q := writes[0].Request
				if uuid.UUID(q.Lease).String() != r.GateLeaseId || !bytes.Equal(q.Digest[:], r.Sha256) || q.Size != int64(len(r.Body)) {
					t.Fatalf("%s: target differs from funded installation", test.name)
				}
			}
			delta = int64(len(r.Body) - len(before.Data))
		}
		if balance[1] != delta {
			t.Fatalf("%s: installation pending growth %d, want %d", test.name, balance[1], delta)
		}
		if test.installed {
			if !successorRegistryRead(e, writes[0].Seq, "cold-store", string(after.ETag)) || !bytes.Equal(after.Data, f.Reservation.Body) {
				t.Fatalf("%s: lost reply did not lead to exact installation readback", test.name)
			}
			if err := s.ReleaseReservation(ctx, ticket); err != nil {
				t.Fatalf("%s: holder release before any outside recovery: %v", test.name, err)
			}
		}
		peer, startPeer, err := h.peer("next-start")
		if err != nil {
			t.Fatal(err)
		}
		targetMark := len(e.fb.events())
		root, _ := h.cells.object(cwPool)
		err = startPeer()
		blocked := test.enrolled && !test.installed
		if msg := rcCheckErr(err, blocked, errors.TypeTemporaryUnavailable, rcRetryable); msg != "" {
			t.Fatalf("%s: recovery: %s", test.name, msg)
		}
		f = cwFirst(t, h.cells, string(x.id.Transaction))
		current, _ := h.cells.object(cwPool)
		if f.GetReservation().GetObserved() != test.installed || len(cwWrites(e.fb.events()[targetMark:], func(fakeRequest) bool { return true })) != 0 ||
			blocked && h.balance() != balance || !cwFirst(t, h.cells, string(old.Transaction)).Reservation.Clear.GetObserved() {
			t.Fatalf("%s: recovery replayed or lost evidence", test.name)
		}
		if blocked && (root.ETag != current.ETag || !successorRegistryRead(e, targetMark, "restart", string(before.ETag))) {
			t.Fatalf("%s: expected refusal after reading the predecessor without changing provider evidence", test.name)
		}
		targetMark, providerMark := len(e.fb.events()), len(h.cells.events())
		id, err := peer.Identify(ctx, catalog.IdentityArgs{Command: x.cmd, Credential: e.access.credential(x.principal), Deadline: now.Add(5 * time.Minute)})
		if msg := rcCheckErr(err, blocked, errors.TypeTemporaryUnavailable, rcRetryable); msg != "" || !blocked && id.Transaction != x.id.Transaction ||
			blocked && (len(e.fb.events()) != targetMark || len(h.cells.events()) != providerMark) {
			t.Fatalf("%s: fresh domain admission: %s (%v)", test.name, msg, err)
		}
		if test.installed {
			end := h.balance()
			if !f.GetTerminal().GetObserved() || !f.Reservation.GetClear().GetObserved() || ggRegistry(t, e).Reservation != nil ||
				end[1] != 0 || end[2] != 0 || end[3] != 0 {
				t.Fatalf("%s: new holder did not settle terminal, clearance and funding: %v", test.name, end)
			}
		}

	}
}

// successorRegistryRead reports a successful read of the specified registry version by client after the journal cut.
func successorRegistryRead(e *ggEnv, mark int, client, version string) bool {
	for _, ev := range e.fb.events()[mark:] {
		if ev.Kind == fakeApplied && ev.Status/100 == 2 && ev.Request.Client == client &&
			e.fb.on(fakeGet, crRegistry)(ev.Request) && string(ev.ETag) == version {
			return true
		}
	}
	return false
}
