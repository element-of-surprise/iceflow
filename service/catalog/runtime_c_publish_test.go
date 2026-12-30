package catalog_test

// TEST-ONLY. 544's real-method publication schedules against main's frozen c11 (stageC/c11, SHA256SUMS ef0000cb), whose
// Prepare and Commit are c8's with c11's fence-time reauthentication, composed with c9's GC and c10's read.go. They
// cover the lane lease's authority at commit, a reservation handed off to a successor, pointer writes applied late
// against the capability's lease, a stale pointer write after a restart, a lost acknowledgement after an applied
// pointer write, the result retention clock, and a result a real GC collected while the reader's own clock sample
// still held its expiry. Every transaction is admitted through the catalog's own Identify, Reserve, Pin and Prepare, or
// Identify, Pin and CompleteRead, over rcEnv; only the caller-uploaded validation receipt and inventory are seeded, as
// main's pcWriter does. These rows are adversarial schedules, not C, runtime or Gemini acceptance.

import (
	"crypto/sha256"
	"net/http"
	"testing"
	"time"

	"github.com/gostdlib/base/values/immutable"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// rcpAdmit admits a DrainMember writer for node on p of e, an env already bootstrapped, as rcpWriter does, except
// that the answer to Reserve's publication lane acquisition reaches p slow after the server granted it. The lane
// lease's local expiry is anchored at the acquisition's send; the reservation and registration terms are anchored at
// the server time of the sections that follow. It returns the transaction and the lane grant's applied journal entry.
func rcpAdmit(t *testing.T, e *rcEnv, p rcProcess, node string, slow time.Duration) (*pcTx, fakeEvent) {
	t.Helper()
	x := &pcTx{t: t, e: e, p: p, principal: newTestPrincipal()}
	now := e.fb.clock.Now()
	x.cmd = rcDrain(t, x.principal, node, now.Add(9*time.Minute))
	e.access.policy.allow(x.principal, "read", x.cmd.Kind())
	x.identify(now)
	lane := e.fb.name("control/publication")
	held := e.fb.arm(fakeFault{
		Match: func(r fakeRequest) bool { return r.Client == p.client && r.Op == fakeAcquire && r.Name == lane },
		Hold:  true,
	})
	reserve := chGo(t.Context(), func() error {
		var err error
		x.ticket, err = p.s.Reserve(t.Context(), catalog.ReserveArgs{
			Identity: x.id, Command: x.cmd, Credential: e.access.credential(x.principal), Deadline: now.Add(4 * time.Minute),
		})
		return err
	})
	held.InFlight()
	grant := held.Apply()
	e.fb.clock.Advance(slow)
	held.Respond(fakeAnswered)
	if err := reserve.wait(t); err != nil || grant.Status != http.StatusCreated {
		t.Fatalf("rcpAdmit: Reserve = %v after a lane grant answered %d %s", err, grant.Status, grant.Code)
	}
	x.plan = catalog.ExecutionPlan{ConstraintGraph: pcGraph(t)}
	x.pin(catalog.PinArgs{Kind: catalog.PinWriter, Deadline: now.Add(3 * time.Minute), Reservation: &x.ticket})
	state := pcState(t)
	x.validation = x.seed("validation.pb", &storage.ValidationRecord{
		FormatVersion: 1, ValidatorVersion: 1, State: storage.ValidationState_VALIDATION_STATE_VALID,
		Mode: storage.ValidationMode_VALIDATION_MODE_CONTROL, TransactionId: string(x.id.Transaction), AttemptId: uint64(x.n()),
		RequestDigest: x.intent.GetRequestDigest(), Base: x.intent.GetBase(), BaseTableStateSha256: state, FinalTableStateSha256: state,
		ConstraintGraphSha256: x.intent.GetConstraintGraphSha256(), ValidatedAt: timestamppb.New(now),
	})
	x.inventory = x.seed("objects.pb", &storage.InventoryRecord{FormatVersion: 1, TransactionId: string(x.id.Transaction), AttemptId: uint64(x.n())})
	return x, grant
}

// rcpTerms returns the registry's server expiries of x's reservation and registration.
func rcpTerms(x *pcTx) (reservation, registration time.Time) {
	life := &storage.LifetimesRecord{}
	ocDecode(x.t, x.e, "control/lifetimes.pb", life)
	if res := life.GetReservation(); res.GetTicketId() == x.ticket.ID {
		reservation = res.GetExpiresAt().AsTime()
	}
	for _, g := range life.GetRegistrations() {
		if g.GetId() == x.pinned.Registration.ID.String() {
			registration = g.GetExpiresAt().AsTime()
		}
	}
	return reservation, registration
}

// rcpProposal returns the pointer bytes x's attempt proposed.
func rcpProposal(x *pcTx) []byte {
	proposal := &storage.ProposalRecord{}
	ocDecode(x.t, x.e, x.dir()+"proposal.pb", proposal)
	return proposal.GetPointerBytes()
}

// rcpPointer returns the current pointer's bytes.
func rcpPointer(t *testing.T, e *rcEnv) []byte {
	o, ok := e.fb.object(currentRel)
	if !ok {
		t.Fatalf("rcpPointer: no current pointer")
	}
	return o.Data
}

// rcpAudit reports what every schedule here keeps: x's capability lease was acquired at most once from mark on, a
// registration that no longer protects x's attempt belongs to a terminal attempt, and every body was read to its end,
// verified and closed.
func rcpAudit(t *testing.T, test string, x *pcTx, mark int, lease string) {
	t.Helper()
	if n := x.acquires(mark, lease); n > 1 {
		t.Errorf("%s: the capability's publication lease was acquired %d times", test, n)
	}
	if st, phase := x.registration(), x.attempt().GetPhase(); st != storage.RegistrationState_REGISTRATION_STATE_LIVE &&
		phase != storage.AttemptPhase_ATTEMPT_PHASE_TERMINAL {
		t.Errorf("%s: registration is %v while its attempt is %v; it may stop protecting only a terminal attempt", test, st, phase)
	}
	for _, b := range rcBodies(x.e) {
		t.Errorf("%s: %s", test, b)
	}
}

// rcpResult checks a commit outcome that is not a commit: Uncommitted with no error, or Indeterminate with a retryable
// IndeterminateCommit error. It returns a problem, or "".
func rcpResult(got model.TransactionResult, err error) string {
	switch {
	case got.Type() == model.TransactionResultTypeCommitted:
		return "committed"
	case err == nil && got.Type() == model.TransactionResultTypeUncommitted:
		return ""
	case got.Type() == model.TransactionResultTypeIndeterminate:
		if msg := rcCheckErr(err, true, errors.TypeIndeterminateCommit, rcRetryable); msg != "" {
			return msg
		}
		return ""
	}
	return "neither Uncommitted nor a retryable Indeterminate"
}

// rcpOutcome returns the type of a receipt's verified publication outcome, or NotSet for any other state.
func rcpOutcome(r model.Receipt) model.TransactionResultType {
	if r.State.Type() != model.ExecutionResultTypePublicationComplete {
		return model.TransactionResultTypeNotSet
	}
	o := r.State.PublicationComplete().Outcome
	return o.Type()
}

// TestRCPReservation commits after the publication lane's lease, the reservation's authority, lapsed. The lane
// acquisition's answer arrives 10s after its server grant, so the lane lease's local expiry, anchored at its send, falls
// about 10s before the registry's reservation and registration terms, anchored at the later sections' server time. At
// 62s past the grant the server has released the lane, though the reservation and registration remain certainly
// unexpired: DESIGN.md 4499-4504 lets no expired lane holder publish merely because its base remains current. A
// successor that takes the lane hands off the lapsed reservation and fences the attempt, and then publishes itself.
// The control commits at 55s, before the lane lease's local expiry.
func TestRCPReservation(t *testing.T) {
	t.Parallel()

	const slow = 10 * time.Second
	tests := []struct {
		name string
		// at is when Commit starts, after the lane grant's server application.
		at time.Duration
		// successor has another process reserve the lane, handing off the reservation, before the commit.
		successor bool
		committed bool
		// wantErr, wantType and perm are what Commit returns without a successor.
		wantErr  bool
		wantType errors.Type
		perm     rcPermanence
	}{
		{
			name: "Error: a holder whose lane lease expired commits nothing while its reservation and registration are unexpired",
			at:   62 * time.Second, wantErr: true, wantType: errors.TypePreconditionFailed, perm: rcPermanent,
		},
		{
			name: "Error: a holder whose lapsed reservation a successor took over commits nothing and the successor commits",
			at:   62 * time.Second, successor: true,
		},
		{
			name: "Success: a holder commits before its lane lease's local expiry",
			at:   55 * time.Second, committed: true,
		},
	}

	for _, test := range tests {
		e := newRCEnv(t, rcOptions{})
		p := rcpAttach(e, func(*catalog.NewArgs) {})
		e.bootstrap(p)
		x, grant := rcpAdmit(t, e, p, "node-a", slow)
		pp, err := p.s.Prepare(t.Context(), x.prepareArgs(pcResult(t, 3)))
		if err != nil {
			t.Fatalf("TestRCPReservation(%s): Prepare: %v", test.name, err)
		}
		lease := x.attempt().GetCapability().GetPublicationLeaseId()
		base := rcpPointer(t, e)
		commitAt := grant.At.Add(test.at)
		reservation, registration := rcpTerms(x)
		t.Logf("TestRCPReservation(%s): lane granted at %v (server %v); ticket expires +%v; reservation +%v; registration +%v; commit at +%v",
			test.name, grant.At.Format(time.StampMilli), grant.Server.Format(time.Stamp), x.ticket.ExpiresAt.Sub(grant.At),
			reservation.Sub(grant.At), registration.Sub(grant.At), test.at)
		if !reservation.After(commitAt.Add(2*time.Second)) || !registration.After(commitAt.Add(2*time.Second)) {
			t.Fatalf("TestRCPReservation(%s): schedule: the reservation or registration does not outlive the commit", test.name)
		}
		e.fb.clock.Advance(commitAt.Sub(e.fb.clock.Now()))

		var y *pcTx
		if test.successor {
			p2 := rcpAttach(e, func(*catalog.NewArgs) {})
			y, _ = rcpAdmit(t, e, p2, "node-b", 0)
			t.Logf("TestRCPReservation(%s): successor reserved ticket %s; the first attempt is now %v", test.name, y.ticket.ID, x.attempt().GetPhase())
		}

		mark := len(e.fb.events())
		got, err := x.commit(pp)
		t.Logf("TestRCPReservation(%s): Commit = (%v, %v)", test.name, got.Type(), err)
		switch {
		case test.committed:
			if err != nil || got.Type() != model.TransactionResultTypeCommitted {
				t.Errorf("TestRCPReservation(%s): Commit = (%v, %v), want Committed", test.name, got.Type(), err)
			}
		case test.successor:
			if got.Type() == model.TransactionResultTypeCommitted {
				t.Errorf("TestRCPReservation(%s): Commit after the hand-off = (%v, %v), want no commit", test.name, got.Type(), err)
			}
		default:
			if msg := rcCheckErr(err, test.wantErr, test.wantType, test.perm); msg != "" || got.Type() == model.TransactionResultTypeCommitted {
				t.Errorf("TestRCPReservation(%s): Commit = (%v, %v): %s", test.name, got.Type(), err, msg)
			}
			if phase := x.attempt().GetPhase(); phase != storage.AttemptPhase_ATTEMPT_PHASE_PREPARED {
				t.Errorf("TestRCPReservation(%s): a refusal before publication left the attempt %v, want PREPARED", test.name, phase)
			}
		}
		want := 0
		if test.committed {
			want = 1
		}
		if n := x.acquires(mark, lease); n != want {
			t.Errorf("TestRCPReservation(%s): the capability's lease was acquired %d times, want %d", test.name, n, want)
		}
		pointer := rcpPointer(t, e)
		switch installed := string(pointer) == string(rcpProposal(x)); {
		case installed != test.committed:
			t.Errorf("TestRCPReservation(%s): candidate pointer installed = %v, want %v", test.name, installed, test.committed)
		case !test.committed && string(pointer) != string(base):
			t.Errorf("TestRCPReservation(%s): a refused commit changed the current pointer", test.name)
		}

		if y != nil {
			ypp, err := y.p.s.Prepare(t.Context(), y.prepareArgs(pcResult(t, 1)))
			if err != nil {
				t.Fatalf("TestRCPReservation(%s): successor Prepare: %v", test.name, err)
			}
			again, err := y.commit(ypp)
			if err != nil || again.Type() != model.TransactionResultTypeCommitted || string(rcpPointer(t, e)) != string(rcpProposal(y)) {
				t.Errorf("TestRCPReservation(%s): successor Commit = (%v, %v), want its commit installed", test.name, again.Type(), err)
			}
		}

		e.fb.clock.Advance(2 * time.Minute)
		resolved, err := p.s.ResolveTransaction(t.Context(), x.id.Transaction)
		want2 := model.TransactionResultTypeUncommitted
		if test.committed {
			want2 = model.TransactionResultTypeCommitted
		}
		if err != nil || resolved.Type() != want2 {
			t.Errorf("TestRCPReservation(%s): ResolveTransaction after the reservation lapsed = (%v, %v), want %v", test.name, resolved.Type(), err, want2)
		}
		if n := x.acquires(mark, lease); n != want {
			t.Errorf("TestRCPReservation(%s): the capability's lease was acquired %d times in all, want %d", test.name, n, want)
		}
		rcpAudit(t, "TestRCPReservation("+test.name+")", x, mark, lease)
	}
}

// TestRCPPointerDelay holds Commit's pointer write in flight after it was sent under the capability's lease, and has
// the server apply it later: 11s on, past the paired section's 10s budget but under the 60s lease, or 61s on, after
// the lease expired. The backend judges the lease when it applies the write. A write applied under the lease is a
// commit, which Commit reports from the current ancestry even though its section can no longer record it; one the
// server rejected is never reported committed, and after the reservation lapses resolution concludes Uncommitted.
// The capability's lease is acquired once in all.
func TestRCPPointerDelay(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		delay     time.Duration
		committed bool
	}{
		{
			name:  "Success: a pointer write applied after the section's budget but under the capability's lease commits",
			delay: 11 * time.Second, committed: true,
		},
		{
			name:  "Error: a pointer write applied after the capability's lease expired is rejected and never reported committed",
			delay: 61 * time.Second,
		},
	}

	for _, test := range tests {
		e := newRCEnv(t, rcOptions{})
		p := rcpAttach(e, func(*catalog.NewArgs) {})
		x := rcpWriter(t, e, p)
		pp, err := p.s.Prepare(t.Context(), x.prepareArgs(pcResult(t, 3)))
		if err != nil {
			t.Fatalf("TestRCPPointerDelay(%s): Prepare: %v", test.name, err)
		}
		lease := x.attempt().GetCapability().GetPublicationLeaseId()
		base := rcpPointer(t, e)
		current := e.fb.name(currentRel)
		held := e.fb.arm(fakeFault{
			Match: func(r fakeRequest) bool { return r.Client == p.client && r.Op == fakePut && r.Name == current },
			Hold:  true,
		})
		mark := len(e.fb.events())
		var got model.TransactionResult
		commit := chGo(t.Context(), func() error {
			var err error
			got, err = x.commit(pp)
			return err
		})
		req := held.InFlight()
		e.fb.clock.Advance(test.delay)
		applied := held.Apply()
		held.Respond(fakeAnswered)
		err = commit.wait(t)
		t.Logf("TestRCPPointerDelay(%s): pointer write %v applied %v; Commit = (%v, %v)", test.name, req, applied, got.Type(), err)
		if req.Lease != rcpLease(x) {
			t.Fatalf("TestRCPPointerDelay(%s): schedule: the pointer write was not sent under the capability's lease", test.name)
		}
		if (applied.Status == http.StatusCreated) != test.committed {
			t.Fatalf("TestRCPPointerDelay(%s): schedule: the backend answered the late write %d %s", test.name, applied.Status, applied.Code)
		}

		want := model.TransactionResultTypeCommitted
		if test.committed {
			if err != nil || got.Type() != want {
				t.Errorf("TestRCPPointerDelay(%s): Commit = (%v, %v), want Committed", test.name, got.Type(), err)
			}
		} else {
			want = model.TransactionResultTypeUncommitted
			if msg := rcpResult(got, err); msg != "" {
				t.Errorf("TestRCPPointerDelay(%s): Commit of a rejected pointer write = (%v, %v): %s", test.name, got.Type(), err, msg)
			}
			if string(rcpPointer(t, e)) != string(base) {
				t.Errorf("TestRCPPointerDelay(%s): a rejected pointer write changed the current pointer", test.name)
			}
		}
		again, err := x.commit(pp)
		if test.committed && (err != nil || again.Type() != want) || !test.committed && rcpResult(again, err) != "" {
			t.Errorf("TestRCPPointerDelay(%s): repeated Commit = (%v, %v)", test.name, again.Type(), err)
		}
		rcpAudit(t, "TestRCPPointerDelay("+test.name+")", x, mark, lease)
		e.fb.clock.Advance(2 * time.Minute)
		resolved, err := p.s.ResolveTransaction(t.Context(), x.id.Transaction)
		if err != nil || resolved.Type() != want {
			t.Errorf("TestRCPPointerDelay(%s): ResolveTransaction after the reservation lapsed = (%v, %v), want %v", test.name, resolved.Type(), err, want)
		}
		if installed := string(rcpPointer(t, e)) == string(rcpProposal(x)); installed != test.committed {
			t.Errorf("TestRCPPointerDelay(%s): candidate pointer installed = %v, want %v", test.name, installed, test.committed)
		}
		if n := x.acquires(mark, lease); n != 1 {
			t.Errorf("TestRCPPointerDelay(%s): the capability's lease was acquired %d times in all, want once", test.name, n)
		}
		rcpAudit(t, "TestRCPPointerDelay("+test.name+")", x, mark, lease)
	}
}

// TestRCPStaleWrite abandons Commit's pointer write in flight: the caller's context ends while the write, sent under
// the capability's lease, is still undelivered. Two minutes later, after the lease and the reservation lapsed, a
// restarted process resolves the transaction, and the server applies the stale write either after the resolution's
// fence acquired the pointer lease or just before it. Azure grants any proposed lease ID, including the capability's
// expired one, so resolution must fence with a fresh ID: the stale write is then rejected, the resolution concludes
// Uncommitted and the pointer keeps its base. The capability's lease is acquired once in all.
func TestRCPStaleWrite(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// early applies the stale write before the resolution's pointer lease acquisition.
		early bool
	}{
		{name: "Error: a stale pointer write applied after the resolution's fence acquisition is rejected"},
		{name: "Error: a stale pointer write applied after its lease expired, before the resolution's fence, is rejected", early: true},
	}

	for _, test := range tests {
		e := newRCEnv(t, rcOptions{})
		p := rcpAttach(e, func(*catalog.NewArgs) {})
		x := rcpWriter(t, e, p)
		pp, err := p.s.Prepare(t.Context(), x.prepareArgs(pcResult(t, 3)))
		if err != nil {
			t.Fatalf("TestRCPStaleWrite(%s): Prepare: %v", test.name, err)
		}
		lease := x.attempt().GetCapability().GetPublicationLeaseId()
		base := rcpPointer(t, e)
		current := e.fb.name(currentRel)
		held := e.fb.arm(fakeFault{
			Match: func(r fakeRequest) bool { return r.Client == p.client && r.Op == fakePut && r.Name == current },
			Hold:  true,
		})
		mark := len(e.fb.events())
		ctx, cancel := context.WithCancel(t.Context())
		var got model.TransactionResult
		commit := chGo(t.Context(), func() error {
			var err error
			got, err = p.s.Commit(ctx, catalog.CommitArgs{Proposal: pp, Command: x.cmd, Credential: e.access.credential(x.principal)})
			return err
		})
		req := held.InFlight()
		cancel()
		err = commit.wait(t)
		held.Returned()
		t.Logf("TestRCPStaleWrite(%s): canceled Commit = (%v, %v); write abandoned = %v", test.name, got.Type(), err, held.Abandoned())
		if !held.Abandoned() || req.Lease != rcpLease(x) {
			t.Fatalf("TestRCPStaleWrite(%s): schedule: the pointer write was not abandoned in flight under the capability's lease", test.name)
		}
		if got.Type() == model.TransactionResultTypeCommitted {
			t.Errorf("TestRCPStaleWrite(%s): a Commit whose write never applied reported Committed", test.name)
		}

		e.fb.clock.Advance(2 * time.Minute)
		p2 := rcpAttach(e, func(*catalog.NewArgs) {})
		acq := e.fb.arm(fakeFault{
			Match: func(r fakeRequest) bool { return r.Client == p2.client && r.Op == fakeAcquire && r.Name == current },
			Hold:  true,
		})
		var resolved model.TransactionResult
		resolving := chGo(t.Context(), func() error {
			var err error
			resolved, err = p2.s.ResolveTransaction(t.Context(), x.id.Transaction)
			return err
		})
		fence := acq.InFlight()
		var stale, granted fakeEvent
		if test.early {
			stale = held.Apply()
			granted = acq.Apply()
		} else {
			granted = acq.Apply()
			stale = held.Apply()
		}
		acq.Respond(fakeAnswered)
		held.Respond(fakeAnswered)
		err = resolving.wait(t)
		t.Logf("TestRCPStaleWrite(%s): fence acquisition %v granted %v; stale write applied %v; ResolveTransaction = (%v, %v)",
			test.name, fence, granted, stale, resolved.Type(), err)
		if fence.Lease == rcpLease(x) {
			t.Errorf("TestRCPStaleWrite(%s): resolution fenced with the capability's own lease ID, which the stale write still carries", test.name)
		}
		if stale.Status != http.StatusPreconditionFailed {
			t.Errorf("TestRCPStaleWrite(%s): the stale pointer write was answered %d %s", test.name, stale.Status, stale.Code)
		}
		if err != nil || resolved.Type() != model.TransactionResultTypeUncommitted {
			t.Errorf("TestRCPStaleWrite(%s): ResolveTransaction = (%v, %v), want Uncommitted", test.name, resolved.Type(), err)
		}
		if string(rcpPointer(t, e)) != string(base) {
			t.Errorf("TestRCPStaleWrite(%s): the current pointer is not the base after the stale write", test.name)
		}
		again, err := p2.s.ResolveTransaction(t.Context(), x.id.Transaction)
		if err != nil || again.Type() != model.TransactionResultTypeUncommitted {
			t.Errorf("TestRCPStaleWrite(%s): repeated ResolveTransaction = (%v, %v), want Uncommitted", test.name, again.Type(), err)
		}
		if again, err := x.commit(pp); err == nil && again.Type() == model.TransactionResultTypeCommitted {
			t.Errorf("TestRCPStaleWrite(%s): a repeated Commit of the fenced attempt = (%v, %v)", test.name, again.Type(), err)
		}
		if n := x.acquires(mark, lease); n != 1 {
			t.Errorf("TestRCPStaleWrite(%s): the capability's lease was acquired %d times in all, want once", test.name, n)
		}
		rcpAudit(t, "TestRCPStaleWrite("+test.name+")", x, mark, lease)
	}
}

// TestRCPAckLoss fails the status write that records an acknowledged pointer write: it never leaves its client, or it
// is lost after it was sent and never applied. The pointer write applied, so Commit reports the commit from the current
// ancestry, but the attempt is not durably terminal: its registration must keep protecting it, and close only once a
// fence records the outcome. Release with a cause then records it committed. A lost write is ambiguous, so its
// section keeps the gate and the capability's pointer lease until they expire: the repeat waits out the 15s gate and
// Release waits out the 60s pointer lease, so that no busy gate spends the client's lease-ID budget.
func TestRCPAckLoss(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		fault func(fakeFault) fakeFault
		// repeat and release are how long after Commit returned the repeat and Release start.
		repeat, release time.Duration
	}{
		{
			name:  "Success: an unsent acknowledgement keeps the registration until a fence records the commit",
			fault: func(f fakeFault) fakeFault { f.Unsent = fakeNoConnection; return f },
		},
		{
			name:   "Success: a dropped acknowledgement keeps the registration until a fence records the commit",
			fault:  func(f fakeFault) fakeFault { f.Reply = fakeDropped; return f },
			repeat: 16 * time.Second, release: 61 * time.Second,
		},
	}

	for _, test := range tests {
		e := newRCEnv(t, rcOptions{})
		p := rcpAttach(e, func(*catalog.NewArgs) {})
		x := rcpWriter(t, e, p)
		pp, err := p.s.Prepare(t.Context(), x.prepareArgs(pcResult(t, 3)))
		if err != nil {
			t.Fatalf("TestRCPAckLoss(%s): Prepare: %v", test.name, err)
		}
		lease := x.attempt().GetCapability().GetPublicationLeaseId()
		status := e.fb.name(rtTxRel(x.id.Transaction, "status.pb"))
		// The first status write Commit sends records the attempt committing; the second records it committed.
		writes := 0
		armed := e.fb.arm(test.fault(fakeFault{Match: func(r fakeRequest) bool {
			if r.Client != p.client || r.Op != fakePut || r.Name != status {
				return false
			}
			writes++
			return writes == 2
		}}))
		mark := len(e.fb.events())
		got, err := x.commit(pp)
		phase := x.attempt().GetPhase()
		t.Logf("TestRCPAckLoss(%s): Commit = (%v, %v); attempt %v; registration %v", test.name, got.Type(), err, phase, x.registration())
		if err := armed.Returned(); err == nil {
			t.Fatalf("TestRCPAckLoss(%s): schedule: the acknowledgement's status write did not fail", test.name)
		}
		if err != nil || got.Type() != model.TransactionResultTypeCommitted {
			t.Errorf("TestRCPAckLoss(%s): Commit = (%v, %v), want Committed from the current ancestry", test.name, got.Type(), err)
		}
		if string(rcpPointer(t, e)) != string(rcpProposal(x)) {
			t.Fatalf("TestRCPAckLoss(%s): schedule: the pointer write did not apply", test.name)
		}
		if phase == storage.AttemptPhase_ATTEMPT_PHASE_TERMINAL {
			t.Fatalf("TestRCPAckLoss(%s): schedule: the attempt became terminal although its acknowledgement failed", test.name)
		}
		if st := x.registration(); st != storage.RegistrationState_REGISTRATION_STATE_LIVE {
			t.Errorf("TestRCPAckLoss(%s): registration is %v while the attempt is %v, want LIVE until a fence records the outcome", test.name, st, phase)
		}
		done := e.fb.clock.Now()
		e.fb.clock.Advance(test.repeat)
		again, err := x.commit(pp)
		if err != nil || again.Type() != model.TransactionResultTypeCommitted || again.Committed() != got.Committed() {
			t.Errorf("TestRCPAckLoss(%s): repeated Commit = (%v, %v), want the commit", test.name, again.Type(), err)
		}
		rcpAudit(t, "TestRCPAckLoss("+test.name+")", x, mark, lease)
		if st := x.registration(); x.attempt().GetPhase() != storage.AttemptPhase_ATTEMPT_PHASE_TERMINAL && st != storage.RegistrationState_REGISTRATION_STATE_LIVE {
			t.Errorf("TestRCPAckLoss(%s): after the repeat the registration is %v while the attempt is not terminal", test.name, st)
		}

		if d := done.Add(test.release).Sub(e.fb.clock.Now()); d > 0 {
			e.fb.clock.Advance(d)
		}
		cause := errors.E(t.Context(), errors.CatStorage, errors.TypeTemporaryUnavailable, errors.New("acknowledgement not recorded"))
		if err := p.s.Release(t.Context(), catalog.ReleaseArgs{Registration: x.pinned.Registration, Cause: cause}); err != nil {
			t.Fatalf("TestRCPAckLoss(%s): Release: %v", test.name, err)
		}
		a := x.attempt()
		if a.GetOutcome() != storage.AttemptOutcome_ATTEMPT_OUTCOME_COMMITTED || a.GetPhase() != storage.AttemptPhase_ATTEMPT_PHASE_TERMINAL {
			t.Errorf("TestRCPAckLoss(%s): after Release the attempt is %v/%v, want TERMINAL COMMITTED", test.name, a.GetPhase(), a.GetOutcome())
		}
		resolved, err := p.s.ResolveTransaction(t.Context(), x.id.Transaction)
		if err != nil || resolved.Type() != model.TransactionResultTypeCommitted || resolved.Committed() != got.Committed() {
			t.Errorf("TestRCPAckLoss(%s): ResolveTransaction = (%v, %v), want the commit", test.name, resolved.Type(), err)
		}
		if n := x.acquires(mark, lease); n != 1 {
			t.Errorf("TestRCPAckLoss(%s): the capability's lease was acquired %d times in all, want once", test.name, n)
		}
		rcpAudit(t, "TestRCPAckLoss("+test.name+")", x, mark, lease)
	}
}

// TestRCPRetentionClock commits gap after Prepare. The candidate snapshot's committed_at is Prepare's logical server
// time; the result payload's retention is a physical clock and must run from the latest server observation of the
// acknowledgement, never from that logical time. The recorded expiry is at least ResultPayload past the applied pointer
// write's server Date, and a combined Lookup 3s before it still reports the result unexpired, with v1's permanent
// UnsupportedOperation for row replay, while one 3s after it reports it expired.
func TestRCPRetentionClock(t *testing.T) {
	t.Parallel()

	const retention = time.Hour
	tests := []struct {
		name string
		gap  time.Duration
	}{
		{name: "Success: a commit right after Prepare retains its result from the acknowledgement"},
		{name: "Success: a commit 40s after Prepare retains its result from the acknowledgement, not from committed_at", gap: 40 * time.Second},
	}

	for _, test := range tests {
		e := newRCEnv(t, rcOptions{})
		p := rcpAttach(e, func(*catalog.NewArgs) {})
		x := rcpWriter(t, e, p)
		pp, err := p.s.Prepare(t.Context(), x.prepareArgs(pcResult(t, 3)))
		if err != nil {
			t.Fatalf("TestRCPRetentionClock(%s): Prepare: %v", test.name, err)
		}
		proposal := &storage.ProposalRecord{}
		ocDecode(t, e, x.dir()+"proposal.pb", proposal)
		logical := proposal.GetPreimage().GetSnapshot().GetCommittedAt().AsTime()
		e.fb.clock.Advance(test.gap)
		mark := len(e.fb.events())
		got, err := x.commit(pp)
		if err != nil || got.Type() != model.TransactionResultTypeCommitted {
			t.Fatalf("TestRCPRetentionClock(%s): Commit = (%v, %v), want Committed", test.name, got.Type(), err)
		}
		current := e.fb.name(currentRel)
		var applied *fakeEvent
		for _, ev := range e.fb.events()[mark:] {
			if ev.Kind == fakeApplied && ev.Request.Client == p.client && ev.Request.Op == fakePut && ev.Request.Name == current &&
				ev.Status == http.StatusCreated {
				applied = &ev
			}
		}
		if applied == nil {
			t.Fatalf("TestRCPRetentionClock(%s): schedule: no applied pointer write", test.name)
		}
		expires := x.attempt().GetResult().GetExpiresAt().AsTime()
		t.Logf("TestRCPRetentionClock(%s): committed_at %v; pointer write applied at server Date %v; result expires %v",
			test.name, logical.Format(time.StampMilli), applied.Server.Format(time.StampMilli), expires.Format(time.StampMilli))
		if expires.Before(applied.Server.Add(retention)) {
			t.Errorf("TestRCPRetentionClock(%s): result expires %v, before the acknowledged write's server Date %v plus %v",
				test.name, expires, applied.Server, retention)
		}

		lookup := func() (model.Receipt, error) {
			return p.s.Lookup(t.Context(), catalog.LookupArgs{
				Credential: e.access.credential(x.principal), Principal: x.principal, Key: x.cmd.Key(),
			})
		}
		e.fb.clock.Advance(expires.Add(-3 * time.Second).Sub(e.fb.clock.Now()))
		r, err := lookup()
		if msg := rcCheckErr(err, true, errors.TypeUnsupportedOperation, rcPermanent); msg != "" || r.Expired ||
			rcpOutcome(r) != model.TransactionResultTypeCommitted {
			t.Errorf("TestRCPRetentionClock(%s): Lookup 3s before expiry = (%v, expired %v, %v), want the unexpired commit with UnsupportedOperation: %s",
				test.name, r.State.Type(), r.Expired, err, msg)
		}
		e.fb.clock.Advance(6 * time.Second)
		r, err = lookup()
		if err != nil || !r.Expired || rcpOutcome(r) != model.TransactionResultTypeCommitted {
			t.Errorf("TestRCPRetentionClock(%s): Lookup 3s after expiry = (%v, expired %v, %v), want the expired commit", test.name, r.State.Type(), r.Expired, err)
		}
		rcpAudit(t, "TestRCPRetentionClock("+test.name+")", x, mark, x.attempt().GetCapability().GetPublicationLeaseId())
	}
}

// TestRCPResultInterval has a real GC collect a completed durable read's expired result, and then has the reader
// complete again. The result expires at E = X+250ms, X a whole second: CompleteRead stamps it at its section's upper
// server bound, the Date plus 1s plus ServerTimeError, plus ResultPayload. The GC process acquires its lifetime gate at
// X, so its sample's Date is X exactly, and its pass is held 800ms within the section: the advanced sample's lower
// bound, X-250ms+800ms(1-1000ppm), is past E, so GC certainly proves the expiry, seals the result and deletes it. The
// reader's fresh sample at X+800ms has the Date X truncated to the second, whose interval [X-250ms, X+1.25s] still
// holds E: it can neither prove the result expired nor that it is not, so a different result is retryably
// unavailable, never the corruption of a missing unexpired result. The identical completion still returns its
// receipt, and once the reader's Date passes E the different result conflicts. These are two real observers under
// ClockPolicy, not a deletion before GC could prove the expiry.
func TestRCPResultInterval(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// rows is the second completion's result; the first is one row.
		rows int
		// at is when the second completion starts, after X.
		at       time.Duration
		wantErr  bool
		wantType errors.Type
		perm     rcPermanence
	}{
		{
			name: "Error: a different result after GC proved the expiry on an advanced sample is unavailable while the reader's Date holds it",
			rows: 2, at: 800 * time.Millisecond, wantErr: true, wantType: errors.TypeTemporaryUnavailable, perm: rcRetryable,
		},
		{
			name: "Success: the identical completion after the same collection returns its receipt",
			rows: 1, at: 800 * time.Millisecond,
		},
		{
			name: "Error: a different result once the reader's fresh Date passes the expiry conflicts",
			rows: 2, at: 1250 * time.Millisecond, wantErr: true, wantType: errors.TypeAlreadyExists, perm: rcPermanent,
		},
	}

	for _, test := range tests {
		x := pcReader(t)
		e := x.e
		first, err := x.p.s.CompleteRead(t.Context(), x.readArgs(pcResult(t, 1)))
		if err != nil {
			t.Fatalf("TestRCPResultInterval(%s): first CompleteRead: %v", test.name, err)
		}
		expires := x.attempt().GetResult().GetExpiresAt().AsTime()
		whole := expires.Truncate(time.Second)
		if d := expires.Sub(whole); d >= 500*time.Millisecond {
			t.Fatalf("TestRCPResultInterval(%s): schedule: the result expires %v past a whole second", test.name, d)
		}
		rel := x.dir() + "result.pb"
		o, ok := e.fb.object(rel)
		if !ok {
			t.Fatalf("TestRCPResultInterval(%s): schedule: no stored result", test.name)
		}
		result := model.ObjectRef{Location: genesisLocation(e.genesis.Scope, rel), Digest: sha256.Sum256(o.Data), Size: int64(len(o.Data))}

		gc := rcpAttach(e, func(a *catalog.NewArgs) { a.Retention.OrphanGrace = 10 * time.Second })
		e.fb.clock.Advance(whole.Sub(e.fb.clock.Now()))
		lifetimes, current := e.fb.name("control/lifetimes.pb"), e.fb.name(currentRel)
		gated := false
		held := e.fb.arm(fakeFault{
			Match: func(r fakeRequest) bool {
				if r.Client != gc.client {
					return false
				}
				if r.Op == fakeAcquire && r.Name == lifetimes {
					gated = true
					return false
				}
				return gated && r.Op == fakeGet && r.Name == current
			},
			Hold: true,
		})
		var fence catalog.DeletionFence
		fencing := chGo(t.Context(), func() error {
			var err error
			fence, err = gc.s.FenceDeletion(t.Context(), immutable.NewSlice([]model.ObjectRef{result}))
			return err
		})
		held.InFlight()
		e.fb.clock.Advance(800 * time.Millisecond)
		held.Apply()
		held.Respond(fakeAnswered)
		ferr := fencing.wait(t)
		var gate fakeEvent
		for _, ev := range e.fb.events() {
			if ev.Kind == fakeApplied && ev.Request.Client == gc.client && ev.Request.Op == fakeAcquire && ev.Request.Name == lifetimes {
				gate = ev
			}
		}
		t.Logf("TestRCPResultInterval(%s): result expires %v; GC gate %v; FenceDeletion = (%v, %v)",
			test.name, expires.Format(time.StampMilli), gate, fence.Objects.Copy(), ferr)
		if ferr != nil || fence.Objects.Len() != 1 || fence.Objects.Get(0) != result || !gate.Server.Equal(whole) {
			t.Fatalf("TestRCPResultInterval(%s): schedule: GC did not seal the result on a gate sample dated %v", test.name, whole.Format(time.StampMilli))
		}
		if err := gc.s.CompleteDeletion(t.Context(), fence); err != nil {
			t.Fatalf("TestRCPResultInterval(%s): CompleteDeletion: %v", test.name, err)
		}
		if _, ok := e.fb.object(rel); ok {
			t.Fatalf("TestRCPResultInterval(%s): schedule: GC did not delete the result", test.name)
		}

		e.fb.clock.Advance(whole.Add(test.at).Sub(e.fb.clock.Now()))
		mark := len(e.fb.events())
		got, err := x.p.s.CompleteRead(t.Context(), x.readArgs(pcResult(t, test.rows)))
		// The reader's server samples: its gate acquisitions and its pointer reads.
		var samples []string
		for _, ev := range e.fb.events()[mark:] {
			r := ev.Request
			if ev.Kind == fakeApplied && r.Client == x.p.client && (r.Op == fakeAcquire && r.Name == lifetimes || r.Op == fakeGet && r.Name == current) {
				samples = append(samples, ev.String())
			}
		}
		t.Logf("TestRCPResultInterval(%s): second CompleteRead at %v, reader samples %q: err = %v", test.name,
			e.fb.clock.Now().Format(time.StampMilli), samples, err)
		if msg := rcCheckErr(err, test.wantErr, test.wantType, test.perm); msg != "" {
			t.Errorf("TestRCPResultInterval(%s): second CompleteRead: %s", test.name, msg)
		}
		if err == nil && (got.State.Type() != model.ExecutionResultTypeReadComplete || got.State.ReadComplete() != first.State.ReadComplete()) {
			t.Errorf("TestRCPResultInterval(%s): second CompleteRead = %+v, want the first completion %+v", test.name, got.State, first.State)
		}
		if a := x.attempt(); a.GetOutcome() != storage.AttemptOutcome_ATTEMPT_OUTCOME_READ_COMPLETE || !a.GetResult().GetExpiresAt().AsTime().Equal(expires) {
			t.Errorf("TestRCPResultInterval(%s): the attempt is %v, want its first completion kept", test.name, a)
		}
		for _, b := range rcBodies(e) {
			t.Errorf("TestRCPResultInterval(%s): %s", test.name, b)
		}
	}
}
