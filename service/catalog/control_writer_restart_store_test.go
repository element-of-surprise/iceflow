package catalog_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/proto"
)

// TestControlWriterRestart is a preimplementation recovery gate for the reservation that the first limited-dispatch
// DrainMember writer leaves after its Pin is refused at registry insertion, not a takeover route. After that Pin and
// a recovery that leaves no pending, reserved or held funding, each row ends the original ticket's hold differently,
// advances the fake clock past its hard deadline and reserves unrelated DrainMember transactions through the current
// Store, observing only the physical journal, durable fixture objects and the pool's balance.
//
// Recovery and readiness are observed apart from takeover. A cold restart sends no write and changes neither the
// balance nor the registry, and its fresh Store's release of the original ticket is refused without a write. Takeover
// is then a successor Reserve. After clearance it installs its own reservation over the cleared registry and holds
// reserved funding. Before clearance, with or without a restart, it is refused without a registry write: it sends only
// its own status's allocation and terminal ADMISSION_FAILED, leaves the registry's bytes and ETag unchanged and, after
// recovery, no pending, reserved or held funding, and a second successor is refused the same way. Every successor
// conserves the pool's total. The original ticket's later release then sends nothing and the reservation remains; its
// result distinguishes a foreign ticket after restart from an idempotent local release that confirms no durable
// clearance. Each successor is also checked against the opposite expectation, which must fail. Pool enrollment, the
// release of lease objects and process crashes are not observed.
func TestControlWriterRestart(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name           string
		clear, restart bool
		wantErr        bool
	}{
		{name: "Success: restart after clearance admits a successor", clear: true, restart: true},
		{name: "Error: restart before clearance strands the reservation against successors", restart: true, wantErr: true},
		{name: "Error: a refused successor strands the live owner's expired reservation", wantErr: true},
	}
	for _, test := range tests {
		ctx := t.Context()
		e := newGGEnv(t, ggOptions{})
		s, recoverPool, balance, restart := restartableProvider(t, e, 12)
		client := "borrow"
		x := pcTx{t: t, e: e.rcEnv, p: rcProcess{s: s}, principal: newTestPrincipal()}
		now := e.fb.clock.Now()
		x.cmd = rcDrain(t, x.principal, "node-a", now.Add(9*time.Minute))
		e.access.policy.allow(x.principal, "read", x.cmd.Kind())
		x.identify(now)
		ticket, err := s.Reserve(ctx, catalog.ReserveArgs{Identity: x.id, Command: x.cmd,
			Credential: e.access.credential(x.principal), Deadline: now.Add(4 * time.Minute)})
		if err != nil {
			t.Fatal(err)
		}
		x.plan = catalog.ExecutionPlan{ConstraintGraph: pcGraph(t)}
		holder := ggRegistry(t, e).GetReservation().GetHolderIncarnation()
		e.pubs.policy.allow(e.pubs.process(holder), rcStage(catalog.StageAdmission))
		if err := x.tryPin(catalog.PinArgs{Kind: catalog.PinWriter, Deadline: now.Add(3 * time.Minute), Reservation: &ticket}); err == nil {
			t.Fatalf("%s: unexpected writer pin", test.name)
		}
		statusRel := "transactions/" + string(x.id.Transaction) + "/status.pb"
		intentRel := "transactions/" + string(x.id.Transaction) + "/attempts/1/intent.pb"
		failed, _ := e.fb.object(statusRel)
		intentObj, _ := e.fb.object(intentRel)
		if test.clear {
			if err := s.ReleaseReservation(ctx, ticket); err != nil {
				t.Fatalf("%s: release after refused writer pin: %v", test.name, err)
			}
		}
		if err := recoverPool(); err != nil {
			t.Fatalf("%s: recovery after the refused Pin: %v", test.name, err)
		}
		funded := balance()
		if funded[1] != 0 || funded[2] != 0 || funded[3] != 0 {
			t.Fatalf("%s: the refused Pin left pending, reserved or held funding: %v", test.name, funded)
		}
		held, _ := e.fb.object(crRegistry)
		if r := ggRegistry(t, e).GetReservation(); (r != nil) == test.clear || r != nil && r.GetTicketId() != ticket.ID {
			t.Fatalf("%s: registry before takeover is not the original reservation or its clearance: %v", test.name, r)
		}

		if test.restart {
			mark := len(e.fb.events())
			if s, err = restart(); err != nil {
				t.Fatalf("%s: restart: %v", test.name, err)
			}
			client = "cold-store"
			if err := recoverPool(); err != nil {
				t.Fatalf("%s: recovery after restart: %v", test.name, err)
			}
			if b := balance(); b != funded {
				t.Fatalf("%s: restart changed the balance from %v to %v", test.name, funded, b)
			}
			if !test.clear {
				if err := s.ReleaseReservation(ctx, ticket); fakeTypeOf(err) != errors.TypeInvalidArgument {
					t.Fatalf("%s: release of another incarnation's ticket: %v", test.name, err)
				}
			}
			if w := cwWrites(e.fb.events()[mark:], func(fakeRequest) bool { return true }); len(w) != 0 {
				t.Fatalf("%s: restart and readiness sent writes: %v", test.name, w)
			}
			if o, _ := e.fb.object(crRegistry); o.ETag != held.ETag || o.Digest != held.Digest {
				t.Fatalf("%s: restart replaced the registry %s with %s", test.name, held.ETag, o.ETag)
			}
		}

		e.fb.clock.Advance(5 * time.Minute)
		now = e.fb.clock.Now()
		if !now.After(ticket.Deadline) || !now.After(ticket.ExpiresAt) {
			t.Fatalf("%s: successors would not follow the original ticket's expiry", test.name)
		}
		successors := []string{"node-b"}
		if test.wantErr {
			successors = append(successors, "node-c")
		}
		for _, node := range successors {
			prior, _ := e.fb.object(crRegistry)
			y := pcTx{t: t, e: e.rcEnv, p: rcProcess{s: s}, principal: newTestPrincipal()}
			y.cmd = rcDrain(t, y.principal, node, now.Add(9*time.Minute))
			e.access.policy.allow(y.principal, "read", y.cmd.Kind())
			y.identify(now)
			identified, _ := e.fb.object("transactions/" + string(y.id.Transaction) + "/status.pb")
			before := balance()
			mark := len(e.fb.events())
			next, err := s.Reserve(ctx, catalog.ReserveArgs{Identity: y.id, Command: y.cmd,
				Credential: e.access.credential(y.principal), Deadline: now.Add(4 * time.Minute)})
			if (err != nil) != test.wantErr {
				t.Fatalf("%s: successor %s Reserve: %v", test.name, node, err)
			}
			r := cwReserved{tx: y.id.Transaction, identified: identified, ticket: next, events: e.fb.events()[mark:]}
			if err := checkSuccessor(e, client, prior, r, !test.wantErr); err != nil {
				t.Fatalf("%s: successor %s: %v", test.name, node, err)
			}
			if checkSuccessor(e, client, prior, r, test.wantErr) == nil {
				t.Fatalf("%s: successor %s also satisfies the opposite expectation", test.name, node)
			}
			if err := recoverPool(); err != nil {
				t.Fatalf("%s: recovery after successor %s: %v", test.name, node, err)
			}
			after := balance()
			if cwTotal(after) != cwTotal(before) || after[1] != 0 || after[3] != 0 || (after[2] == 0) != test.wantErr {
				t.Fatalf("%s: successor %s moved funding from %v to %v", test.name, node, before, after)
			}
		}

		if o, _ := e.fb.object(statusRel); o.ETag != failed.ETag {
			t.Fatalf("%s: the original terminal status changed", test.name)
		}
		if o, _ := e.fb.object(intentRel); o.ETag != intentObj.ETag {
			t.Fatalf("%s: the original intent changed", test.name)
		}
		if !test.wantErr {
			continue
		}
		mark := len(e.fb.events())
		if !test.restart {
			if _, err := s.RenewReservation(ctx, ticket); fakeTypeOf(err) != errors.TypePreconditionFailed || !errors.Is(err, errors.ErrPermanent) {
				t.Fatalf("%s: renew of displaced local ticket: %v", test.name, err)
			}
		}
		err = s.ReleaseReservation(ctx, ticket)
		if test.restart && fakeTypeOf(err) != errors.TypeInvalidArgument || !test.restart && err != nil || len(e.fb.events()) != mark {
			t.Fatalf("%s: release after refused successors: %v, new storage events %d", test.name, err, len(e.fb.events())-mark)
		}
		o, _ := e.fb.object(crRegistry)
		if o.ETag != held.ETag || o.Digest != held.Digest || ggRegistry(t, e).GetReservation().GetTicketId() != ticket.ID {
			t.Fatalf("%s: the original reservation did not remain", test.name)
		}
	}
}

// cwReserved is one successor's Reserve: its transaction, the status object its identification left, the ticket that
// Reserve returned and the journal events from Reserve's start.
type cwReserved struct {
	tx         model.TransactionID
	identified fakeObjectState
	ticket     model.PublicationTicket
	events     []fakeEvent
}

// checkSuccessor checks r's writes, sent through client, and the resulting status and registry against prior, the
// registry before r's Reserve. An accepted successor must send exactly its status's allocation of one admitting attempt
// and then the installation of its own reservation over prior under a lease. A refused successor must send exactly
// its status's allocation and its terminal ADMISSION_FAILED replacement and leave prior's bytes and ETag. Every write
// must be an applied PUT. It returns the first violation it finds.
func checkSuccessor(e *ggEnv, client string, prior fakeObjectState, r cwReserved, accepted bool) error {
	statusRel := "transactions/" + string(r.tx) + "/status.pb"
	status, _ := e.fb.object(statusRel)
	reg, _ := e.fb.object(crRegistry)
	w := cwWrites(r.events, func(fakeRequest) bool { return true })
	if len(w) != 2 {
		return fmt.Errorf("sent %d writes, want 2: %v", len(w), w)
	}
	applied := make([]fakeEvent, len(w))
	for i, ev := range w {
		a, ok := cwApplied(r.events, ev)
		if ev.Request.Client != client || ev.Request.Op != fakePut || !ok || a.Status/100 != 2 {
			return fmt.Errorf("write %v is not %s's applied PUT", ev, client)
		}
		applied[i] = a
	}
	if w[0].Request.Name != e.fb.name(statusRel) || w[0].Request.IfMatch != r.identified.ETag {
		return fmt.Errorf("first write %v does not replace the identified status %s", w[0], r.identified.ETag)
	}
	var st storage.StatusRecord
	var before, after storage.LifetimesRecord
	if err := proto.Unmarshal(status.Data, &st); err != nil {
		return err
	}
	if err := proto.Unmarshal(prior.Data, &before); err != nil {
		return err
	}
	if err := proto.Unmarshal(reg.Data, &after); err != nil {
		return err
	}
	a := ocAttempt(&st, 1)
	if accepted {
		res := after.Reservation
		if w[0].Request.Digest != status.Digest || w[1].Request.Name != e.fb.name(crRegistry) || w[1].Request.Lease == (blob.LeaseID{}) ||
			w[1].Request.IfMatch != prior.ETag || w[1].Request.Digest != reg.Digest || applied[1].ETag != reg.ETag {
			return fmt.Errorf("writes %v are not the status allocation and the registry replacement of %s", w, prior.ETag)
		}
		if res.GetTicketId() != r.ticket.ID || res.GetTransactionId() != string(r.tx) || res.GetAttemptId() != 1 ||
			res.GetHolderIncarnation() != r.ticket.Holder || after.Revision != before.Revision+1 || len(after.Registrations) != 0 {
			return fmt.Errorf("registry %s does not install only the successor's reservation: %v", reg.ETag, &after)
		}
		if len(st.Attempts) != 1 || st.GetActiveAttempt() != 1 || a.GetPhase() != storage.AttemptPhase_ATTEMPT_PHASE_ADMITTING {
			return fmt.Errorf("status is not one active admitting attempt: %v", &st)
		}
		return nil
	}
	if w[1].Request.Name != w[0].Request.Name || w[1].Request.IfMatch != applied[0].ETag || w[1].Request.Digest != status.Digest ||
		applied[1].ETag != status.ETag {
		return fmt.Errorf("writes %v are not the status allocation and its replacement", w)
	}
	if reg.ETag != prior.ETag || reg.Digest != prior.Digest {
		return fmt.Errorf("registry %s replaced by %s", prior.ETag, reg.ETag)
	}
	if len(st.Attempts) != 1 || st.ActiveAttempt != nil || a.GetPhase() != storage.AttemptPhase_ATTEMPT_PHASE_TERMINAL ||
		a.GetOutcome() != storage.AttemptOutcome_ATTEMPT_OUTCOME_ADMISSION_FAILED {
		return fmt.Errorf("status is not one terminal admission failure: %v", &st)
	}
	return nil
}

// cwApplied returns the backend's applied answer to the sent request among events.
func cwApplied(events []fakeEvent, sent fakeEvent) (fakeEvent, bool) {
	for _, ev := range events {
		if ev.Kind == fakeApplied && ev.Request.Client == sent.Request.Client && ev.Request.Seq == sent.Request.Seq {
			return ev, true
		}
	}
	return fakeEvent{}, false
}

// cwTotal returns the sum of a pool balance's retained, pending, reserved, held and free bytes.
func cwTotal(b [5]int64) int64 {
	var n int64
	for _, v := range b {
		n += v
	}
	return n
}
