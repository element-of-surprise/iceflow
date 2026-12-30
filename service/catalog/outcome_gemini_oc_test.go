package catalog_test

import (
	"fmt"
	"testing"
	"time"
	"uuid"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// ocgReserved admits a DrainMember writer through the public Identify and Reserve only, leaving its attempt admitting,
// and returns the time it was admitted at. ocgPin completes the admission pcWriter makes.
func ocgReserved(t *testing.T) (*pcTx, time.Time) {
	t.Helper()
	e := newRCEnv(t, rcOptions{})
	p := e.open()
	e.bootstrap(p)
	x := &pcTx{t: t, e: e, p: p, principal: newTestPrincipal()}
	now := e.fb.clock.Now()
	x.cmd = rcDrain(t, x.principal, "node-a", now.Add(9*time.Minute))
	e.access.policy.allow(x.principal, "read", x.cmd.Kind())
	x.identify(now)
	ticket, err := p.s.Reserve(t.Context(), catalog.ReserveArgs{
		Identity: x.id, Command: x.cmd, Credential: e.access.credential(x.principal), Deadline: now.Add(4 * time.Minute),
	})
	if err != nil {
		t.Fatalf("ocgReserved: Reserve: %v", err)
	}
	x.ticket = ticket
	x.plan = catalog.ExecutionPlan{ConstraintGraph: pcGraph(t)}
	return x, now
}

// ocgPin pins x's admitting attempt and seeds the caller uploads pcWriter seeds.
func ocgPin(x *pcTx, now time.Time) {
	x.pin(catalog.PinArgs{Kind: catalog.PinWriter, Deadline: now.Add(3 * time.Minute), Reservation: &x.ticket})
	state := pcState(x.t)
	x.validation = x.seed("validation.pb", &storage.ValidationRecord{
		FormatVersion: 1, ValidatorVersion: 1, State: storage.ValidationState_VALIDATION_STATE_VALID,
		Mode: storage.ValidationMode_VALIDATION_MODE_CONTROL, TransactionId: string(x.id.Transaction), AttemptId: uint64(x.n()),
		RequestDigest: x.intent.GetRequestDigest(), Base: x.intent.GetBase(), BaseTableStateSha256: state, FinalTableStateSha256: state,
		ConstraintGraphSha256: x.intent.GetConstraintGraphSha256(), ValidatedAt: timestamppb.New(now),
	})
	x.inventory = x.seed("objects.pb", &storage.InventoryRecord{FormatVersion: 1, TransactionId: string(x.id.Transaction), AttemptId: uint64(x.n())})
}

// ocgResolve resolves x's transaction through ResolveTransaction or, with lookup, an outcome-only Lookup of x's key,
// whose receipt must be the completed publication of x's attempt.
func ocgResolve(x *pcTx, lookup bool) (model.TransactionResult, error) {
	if !lookup {
		return x.p.s.ResolveTransaction(x.t.Context(), x.id.Transaction)
	}
	r, err := x.p.s.Lookup(x.t.Context(), catalog.LookupArgs{
		Credential: x.e.access.credential(x.principal), Key: x.cmd.Key(), OutcomeOnly: true,
	})
	if err != nil {
		return model.TransactionResult{}, err
	}
	if r.Transaction != x.id.Transaction || r.Attempt != x.ticket.Attempt || r.Principal != x.principal ||
		r.State.Type() != model.ExecutionResultTypePublicationComplete {
		return model.TransactionResult{}, fmt.Errorf("Lookup returned receipt %+v, want attempt %d's completed publication", r, x.ticket.Attempt)
	}
	return r.State.PublicationComplete().Outcome, nil
}

// TestOutcomeGeminiStaleStatus checks that a resolution which read the attempt's status before its writer prepared
// and published, in real Prepare and Commit, still returns the commit the current ancestry proves, from the attempt's
// evidence as it stands when that ancestry was read, without a write or the capability's lease. In the parked rows the
// resolver's current pointer read is parked while the writer prepares and commits. In the fenced rows its read of the
// lifetimes record is answered too late to prove the reservation live, so it fences while the committer, parked after
// its pointer write, still holds the gate and the pointer lease, and it searches the ancestry again once the fence
// fails.
func TestOutcomeGeminiStaleStatus(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// lookup resolves through an outcome-only Lookup instead of ResolveTransaction.
		lookup bool
		// rejected has the backend apply the pointer write and answer it 412, so the attempt stays committing.
		rejected bool
		fenced   bool
		// admitting starts the resolution before the attempt is pinned.
		admitting bool
	}{
		{name: "Success: a commit made while the resolver's pointer read is parked"},
		{name: "Success: a commit made while Lookup's pointer read is parked", lookup: true},
		{name: "Success: a pointer write applied but answered 412 while the resolver's pointer read is parked", rejected: true},
		{name: "Success: a commit found again after a fence busy behind its committer", fenced: true},
		{name: "Success: Lookup finds a commit again after a fence busy behind its committer", fenced: true, lookup: true},
		{name: "Success: a commit of an attempt still admitting when resolution started", fenced: true, admitting: true},
	}

	for _, test := range tests {
		var x *pcTx
		var admitted time.Time
		if test.admitting {
			x, admitted = ocgReserved(t)
		} else {
			x = pcWriter(t)
		}
		fb, tx := x.e.fb, x.id.Transaction
		statusRel := rtTxRel(tx, "status.pb")

		var parked *fakeArmed
		if test.fenced {
			parked = fb.arm(fakeFault{Match: fb.on(fakeGet, "control/lifetimes.pb"), Hold: true})
		} else {
			parked = fb.arm(fakeFault{Match: fb.on(fakeGet, "catalog/current.pb"), Stall: true})
		}
		var got model.TransactionResult
		resolver := chGo(t.Context(), func() (err error) {
			got, err = ocgResolve(x, test.lookup)
			return err
		})
		if test.fenced {
			parked.InFlight()
		} else {
			parked.Stalled()
		}
		if test.admitting {
			ocgPin(x, admitted)
		}
		pp, err := x.p.s.Prepare(t.Context(), x.prepareArgs(pcResult(t, 2)))
		if err != nil {
			t.Fatalf("TestOutcomeGeminiStaleStatus(%s): Prepare: %v", test.name, err)
		}
		lease := x.attempt().GetCapability().GetPublicationLeaseId()
		mark := len(fb.events())

		var want model.TransactionResult
		var since int
		switch {
		case test.fenced:
			cas := fb.arm(fakeFault{Match: fb.on(fakePut, "catalog/current.pb"), Stall: true})
			var committed model.TransactionResult
			committer := chGo(t.Context(), func() (err error) {
				committed, err = x.commit(pp)
				return err
			})
			cas.Stalled()
			save := fb.arm(fakeFault{Match: fb.on(fakePut, statusRel), Stall: true})
			cas.Send()
			save.Stalled()
			// The lifetimes record's answer arrives too late for its Date to prove the reservation live.
			fb.clock.Advance(2 * time.Second)
			parked.Apply()
			since = len(fb.events())
			parked.Respond(fakeAnswered)
			err = resolver.wait(t)
			j := ocSince(x.e, since)
			if n := j.count(fakePut, nil); n != 0 {
				t.Errorf("TestOutcomeGeminiStaleStatus(%s): the resolver sent %d writes while the committer was parked", test.name, n)
			}
			if j.count(fakeAcquire, func(r fakeRequest) bool { return r.Name == fb.name("control/lifetimes.pb") }) == 0 {
				t.Errorf("TestOutcomeGeminiStaleStatus(%s): the resolver never tried to fence", test.name)
			}
			save.Send()
			if cerr := committer.wait(t); cerr != nil {
				t.Logf("TestOutcomeGeminiStaleStatus(%s): Commit after the resolver: %v (%+v)", test.name, cerr, committed)
			}
			var rerr error
			if want, rerr = x.p.s.ResolveTransaction(t.Context(), tx); rerr != nil || want.Type() != model.TransactionResultTypeCommitted {
				t.Fatalf("TestOutcomeGeminiStaleStatus(%s): resolution after Commit: got %+v, %v, want a commit", test.name, want, rerr)
			}
		default:
			if test.rejected {
				fb.arm(fakeFault{Match: fb.on(fakePut, "catalog/current.pb"), Reply: fakeRejected})
			}
			committed, cerr := x.commit(pp)
			if cerr != nil || committed.Type() != model.TransactionResultTypeCommitted {
				t.Fatalf("TestOutcomeGeminiStaleStatus(%s): Commit: got %+v, %v, want a commit", test.name, committed, cerr)
			}
			if phase := x.attempt().GetPhase(); test.rejected != (phase == storage.AttemptPhase_ATTEMPT_PHASE_COMMITTING) {
				t.Fatalf("TestOutcomeGeminiStaleStatus(%s): Commit left the attempt %v", test.name, phase)
			}
			want = committed
			since = len(fb.events())
			parked.Send()
			err = resolver.wait(t)
			j := ocSince(x.e, since)
			if n, m := j.count(fakePut, nil), j.count(fakeAcquire, nil); n != 0 || m != 0 {
				t.Errorf("TestOutcomeGeminiStaleStatus(%s): the resolver sent %d writes and %d lease acquisitions", test.name, n, m)
			}
		}
		if n := x.acquires(mark, lease); n != 1 {
			t.Errorf("TestOutcomeGeminiStaleStatus(%s): the capability's lease was acquired %d times, want once by its committer", test.name, n)
		}
		if msg := rcCheckErr(err, false, errors.TypeUnknown, rcAnyPermanence); msg != "" {
			t.Errorf("TestOutcomeGeminiStaleStatus(%s): %s", test.name, msg)
			continue
		}
		if got != want {
			t.Errorf("TestOutcomeGeminiStaleStatus(%s): got %+v, want %+v", test.name, got, want)
		}
	}
}

// ocgProposal replaces w's seeded proposal with a copy edit changes, keeping its digest, which hashes only the preimage.
func ocgProposal(w *ocWriter, edit func(p *storage.ProposalRecord)) {
	p := proto.Clone(w.proposal.Msg).(*storage.ProposalRecord)
	edit(p)
	w.proposal = w.e.genesis.encode(w.t, w.proposal.Rel, p, false)
	w.e.fb.seed(w.proposal.Rel, w.proposal.Raw)
}

// ocgIntent replaces w's intent with a copy edit changes and plants the status that references it.
func ocgIntent(w *ocWriter, edit func(i *storage.IntentRecord)) {
	intent := proto.Clone(w.intent).(*storage.IntentRecord)
	edit(intent)
	o := w.e.genesis.encode(w.t, w.attemptDir()+"intent.pb", intent, false)
	w.e.fb.seed(o.Rel, o.Raw)
	w.plant(func(_ *storage.StatusRecord, a *storage.AttemptStatus) { a.Execution.Intent = o.ref() })
}

// ocgRegistration is the registry's registration of w's attempt, or nil once it is gone.
func ocgRegistration(w *ocWriter) *storage.Registration {
	for _, g := range ocRegistry(w).GetRegistrations() {
		if a := g.GetAttempt(); a.GetTransactionId() == string(w.tx) && a.GetAttemptId() == uint64(w.n) {
			return g
		}
	}
	return nil
}

// TestOutcomeGeminiFenceProof checks that resolving a nonterminal attempt persists its terminal outcome, and closes its
// registration, only from evidence that outcome's verification later accepts: an intent bound to the request, a
// capability's proposal with every binding it repeats, and the base pointer the intent records. Resolving on evidence
// that fails is a permanent CorruptMetadata that leaves the status, the registration, which keeps protecting, and the
// reservation unchanged.
func TestOutcomeGeminiFenceProof(t *testing.T) {
	t.Parallel()

	otherRegistration := func(w *ocWriter) {
		ocgProposal(w, func(p *storage.ProposalRecord) { p.RegistrationId = uuid.New().String() })
	}
	// otherSnapshot gives w a proposal for another snapshot ID and publishes w's snapshot and pointer under that
	// proposal's digest, so every digest and hash agrees and only the link's ID shows the proposal is not for it.
	otherSnapshot := func(w *ocWriter) {
		t, g := w.t, w.e.genesis
		p := proto.Clone(w.proposal.Msg).(*storage.ProposalRecord)
		id, preimage := uuid.New().String(), p.GetPreimage()
		preimage.Snapshot.SnapshotId, preimage.Pointer.SnapshotId = id, id
		preimage.Pointer.SnapshotLocation = genesisLocation(g.Scope, "catalog/snapshots/"+id+".pb")
		w.digest = fixtureHash(t, "catalog_proposal", preimage)
		snapshot := proto.Clone(w.snapshot.Msg).(*storage.SnapshotRecord)
		snapshot.GetPublished().ProposalDigest = w.digest
		w.snapshot = g.encode(t, w.snapshot.Rel, snapshot, false)
		pointer := proto.Clone(w.pointer.Msg).(*storage.CurrentRecord)
		pointer.GetPublished().SnapshotSha256, pointer.GetPublished().ProposalDigest = w.snapshot.Sha256, w.digest
		w.pointer = g.encode(t, w.pointer.Rel, pointer, true)
		own := g.encode(t, w.pointer.Rel, &storage.CurrentRecord{
			FormatVersion: 1, Pointer: &storage.CurrentRecord_Published{Published: &storage.PublishedPointer{
				Body: preimage.GetPointer(), SnapshotSha256: w.snapshot.Sha256, ProposalDigest: w.digest,
			}},
		}, true)
		p.ProposalDigest, p.SnapshotSha256, p.PointerBytes = w.digest, w.snapshot.Sha256, own.Raw
		w.proposal = g.encode(t, w.proposal.Rel, p, false)
		for _, o := range []genesisObject{w.snapshot, w.proposal} {
			w.e.fb.seed(o.Rel, o.Raw)
		}
	}
	otherRequest := func(w *ocWriter) {
		ocgIntent(w, func(i *storage.IntentRecord) { i.RequestDigest = sha([]byte("ocg request")) })
	}
	otherBasePointer := func(w *ocWriter) {
		ocgIntent(w, func(i *storage.IntentRecord) { i.BasePointerSha256 = sha([]byte("ocg base pointer")) })
	}
	handOff := func(w, _ *ocWriter) error {
		w.lapse()
		return tcHandOff(w)
	}
	resolve := func(w, _ *ocWriter) error {
		w.lapse()
		_, err := w.p.s.ResolveTransaction(t.Context(), w.tx)
		return err
	}
	release := func(w, x *ocWriter) error {
		cause := errors.E(t.Context(), errors.CatResource, errors.TypeTemporaryUnavailable, errors.New("ocg read stopped"))
		return w.p.s.Release(t.Context(), catalog.ReleaseArgs{Registration: tcRegistration(x), Cause: cause})
	}
	reader := func(edit func(*ocWriter)) func(w *ocWriter) *ocWriter {
		return func(w *ocWriter) *ocWriter {
			r := w.read()
			if edit != nil {
				edit(r)
			}
			return r
		}
	}
	writer := func(edit func(*ocWriter)) func(w *ocWriter) *ocWriter {
		return func(w *ocWriter) *ocWriter {
			if edit != nil {
				edit(w)
			}
			return w
		}
	}

	tests := []struct {
		name string
		// setup plants the nonterminal attempt resolved and returns its writer or reader.
		setup func(w *ocWriter) *ocWriter
		// call resolves it through a public call of w's process.
		call func(w, x *ocWriter) error
		// want is the outcome a successful resolution records.
		want     storage.AttemptOutcome
		wantErr  bool
		wantType errors.Type
		perm     rcPermanence
	}{
		{
			name:  "Success: a hand-off fences a published attempt committed",
			setup: writer(func(w *ocWriter) { w.prepared(); w.publish() }),
			call:  handOff,
			want:  storage.AttemptOutcome_ATTEMPT_OUTCOME_COMMITTED,
		},
		{
			name:  "Success: a hand-off fences an admitted attempt definitively uncommitted",
			setup: writer(nil),
			call:  handOff,
			want:  storage.AttemptOutcome_ATTEMPT_OUTCOME_DEFINITIVELY_UNCOMMITTED,
		},
		{
			name:  "Success: Release fails a stopped read",
			setup: reader(nil),
			call:  release,
			want:  storage.AttemptOutcome_ATTEMPT_OUTCOME_READ_FAILED,
		},
		{
			name:    "Error: a hand-off of a published attempt whose proposal names another registration",
			setup:   writer(func(w *ocWriter) { otherRegistration(w); w.prepared(); w.publish() }),
			call:    handOff,
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
		},
		{
			name:    "Error: a hand-off of a published attempt whose proposal names another snapshot than the one published under its digest",
			setup:   writer(func(w *ocWriter) { otherSnapshot(w); w.prepared(); w.publish() }),
			call:    handOff,
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
		},
		{
			name:    "Error: a hand-off of a prepared attempt whose proposal names another registration",
			setup:   writer(func(w *ocWriter) { otherRegistration(w); w.prepared() }),
			call:    handOff,
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
		},
		{
			name:    "Error: a hand-off of an admitted attempt whose intent is for another request",
			setup:   writer(otherRequest),
			call:    handOff,
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
		},
		{
			name:    "Error: a hand-off of an admitted attempt whose intent records another base pointer",
			setup:   writer(otherBasePointer),
			call:    handOff,
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
		},
		{
			name:    "Error: ResolveTransaction fences an admitted attempt whose intent records another base pointer",
			setup:   writer(otherBasePointer),
			call:    resolve,
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
		},
		{
			name:    "Error: Release of a stopped read whose intent is for another request",
			setup:   reader(otherRequest),
			call:    release,
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
		},
	}

	for _, test := range tests {
		w := ocAdmit(t)
		x := test.setup(w)
		statusRel := rtTxRel(x.tx, "status.pb")
		before, _ := w.e.fb.object(statusRel)
		registration, reservation := ocgRegistration(x), ocRegistry(w).GetReservation()

		err := test.call(w, x)
		if msg := rcCheckErr(err, test.wantErr, test.wantType, test.perm); msg != "" {
			t.Errorf("TestOutcomeGeminiFenceProof(%s): %s", test.name, msg)
		}
		after, _ := w.e.fb.object(statusRel)
		g := ocgRegistration(x)
		if !test.wantErr {
			if got := ocAttempt(ocStatus(x), x.n).GetOutcome(); got != test.want {
				t.Errorf("TestOutcomeGeminiFenceProof(%s): resolved %v, want %v", test.name, got, test.want)
			}
			if g.GetState() == storage.RegistrationState_REGISTRATION_STATE_LIVE {
				t.Errorf("TestOutcomeGeminiFenceProof(%s): the resolved attempt's registration is still live", test.name)
			}
			continue
		}
		if string(after.Data) != string(before.Data) {
			a := ocAttempt(ocStatus(x), x.n)
			t.Errorf("TestOutcomeGeminiFenceProof(%s): the status changed to %v %v", test.name, a.GetPhase(), a.GetOutcome())
		}
		if !proto.Equal(g, registration) || !proto.Equal(ocRegistry(w).GetReservation(), reservation) {
			t.Errorf("TestOutcomeGeminiFenceProof(%s): the registry changed: registration %v, reservation of %s",
				test.name, g.GetState(), ocRegistry(w).GetReservation().GetTransactionId())
		}
	}
}
