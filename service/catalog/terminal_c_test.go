package catalog_test

import (
	"encoding/hex"
	"testing"
	"time"
	"uuid"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// tcRegistration is the handle Pin returned for x's registration, rebuilt from the registry entry Pin saved.
func tcRegistration(x *ocWriter) model.Registration {
	for _, g := range ocRegistry(x).GetRegistrations() {
		if a := g.GetAttempt(); a.GetTransactionId() == string(x.tx) && a.GetAttemptId() == uint64(x.n) {
			return model.Registration{
				ID: modelID(x.t, model.ParseRegistrationID, g.GetId()), Incarnation: g.GetIncarnation(), Deadline: g.GetAbsoluteDeadline().AsTime(),
				Transaction: x.tx, Attempt: x.n, Snapshot: modelID(x.t, model.ParseSnapshotID, g.GetRootSnapshot().GetSnapshotId()),
				RootManifest: tcRef(x.t, g.GetRootManifest()), Intent: tcRef(x.t, a.GetIntent()),
			}
		}
	}
	x.t.Fatalf("tcRegistration: attempt %d of %s has no registration", x.n, x.tx)
	return model.Registration{}
}

func tcRef(t *testing.T, r *storage.Ref) model.ObjectRef {
	t.Helper()
	ref := model.ObjectRef{Location: r.GetLocation()}
	if b, err := hex.DecodeString(r.GetSha256()); err != nil || copy(ref.Digest[:], b) != len(ref.Digest) {
		t.Fatalf("tcRef(%s): digest %q: %v", r.GetLocation(), r.GetSha256(), err)
	}
	return ref
}

// tcTicket is the ticket Reserve issued for w's reservation, which must still be the saved reservation.
func tcTicket(w *ocWriter) model.PublicationTicket {
	res := ocRegistry(w).GetReservation()
	if res.GetTicketId() != w.ticket.ID || res.GetTransactionId() != string(w.tx) || res.GetAttemptId() != uint64(w.n) {
		w.t.Fatalf("tcTicket: the reservation is not ticket %q of attempt %d of %s", w.ticket.ID, w.n, w.tx)
	}
	return w.ticket
}

// tcHandOff has another principal reserve the publication lane, which hands off a lapsed reservation of w's.
func tcHandOff(w *ocWriter) error {
	t, e := w.t, w.e
	principal := newTestPrincipal()
	now := e.fb.clock.Now()
	cmd := rcDrain(t, principal, "node-a", now.Add(9*time.Minute))
	e.access.policy.allow(principal, "read")
	e.access.policy.allow(principal, cmd.Kind())
	id, err := w.p.s.Identify(t.Context(), catalog.IdentityArgs{
		Command: cmd, Credential: e.access.credential(principal), Deadline: now.Add(5 * time.Minute),
	})
	if err != nil {
		t.Fatalf("tcHandOff: Identify: %v", err)
	}
	_, err = w.p.s.Reserve(t.Context(), catalog.ReserveArgs{
		Identity: id, Command: cmd, Credential: e.access.credential(principal), Deadline: now.Add(4 * time.Minute),
	})
	return err
}

// TestTerminalEvidenceClosure checks that every public call that closes what an already-terminal attempt settles,
// Release, ReleaseReservation and the hand-off of a lapsed reservation, closes it only once the attempt's retained
// evidence verifies. A verified failure's stored reason, of any classification, is that attempt's outcome and closes
// it. Missing or mismatched evidence is permanent corrupt metadata and unreadable evidence is retryable; either way
// the registration stays open and protecting, the reservation stays, and neither the registry nor the status changes.
func TestTerminalEvidenceClosure(t *testing.T) {
	t.Parallel()

	storedCorrupt := &pb.ErrorDetail{
		Category: pb.ErrorCategory(errors.CatStorage), Kind: pb.ErrorKind(errors.TypeCorruptMetadata), Permanent: true,
	}
	storedUnavailable := &pb.ErrorDetail{
		Category: pb.ErrorCategory(errors.CatResource), Kind: pb.ErrorKind(errors.TypeTemporaryUnavailable),
	}
	expires := func(w *ocWriter) time.Time { return w.e.fb.clock.Now().Add(time.Hour) }
	commit := func(w *ocWriter) *ocWriter {
		w.committed(w.publish(), expires(w), nil)
		return w
	}
	release := func(w, x *ocWriter) error {
		return w.p.s.Release(t.Context(), catalog.ReleaseArgs{Registration: tcRegistration(x)})
	}
	releaseReservation := func(w, x *ocWriter) error {
		return w.p.s.ReleaseReservation(t.Context(), tcTicket(x))
	}
	handOff := func(w, _ *ocWriter) error {
		w.lapse()
		return tcHandOff(w)
	}

	tests := []struct {
		name string
		// setup plants the terminal attempt whose closure is under test and returns its writer or reader.
		setup func(w *ocWriter) *ocWriter
		// call closes it through a public call of w's process.
		call func(w, x *ocWriter) error
		// unavailable fails the read of the attempt's intent once.
		unavailable bool
		// dropsReservation is set when a successful call also removes the attempt's reservation.
		dropsReservation bool
		wantErr          bool
		wantType         errors.Type
		perm             rcPermanence
	}{
		{
			name:  "Success: Release closes an acknowledged commit",
			setup: commit,
			call:  release,
		},
		{
			name: "Success: Release closes a stopped read whose stored reason is a permanent corrupt metadata failure",
			setup: func(w *ocWriter) *ocWriter {
				r := w.read()
				r.failed(storage.AttemptOutcome_ATTEMPT_OUTCOME_READ_FAILED, storedCorrupt)
				return r
			},
			call: release,
		},
		{
			name: "Success: Release closes a failed admission whose stored reason is retryable",
			setup: func(w *ocWriter) *ocWriter {
				w.failed(storage.AttemptOutcome_ATTEMPT_OUTCOME_ADMISSION_FAILED, storedUnavailable)
				return w
			},
			call: release,
		},
		{
			name: "Error: Release keeps a commit whose intent is absent",
			setup: func(w *ocWriter) *ocWriter {
				commit(w)
				w.e.fb.remove(w.attemptDir() + "intent.pb")
				return w
			},
			call:    release,
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
		},
		{
			name: "Error: Release keeps a commit whose capability names another proposal digest",
			setup: func(w *ocWriter) *ocWriter {
				commit(w)
				ocRewrite(w, func(a *storage.AttemptStatus) { a.Capability.ProposalDigest = sha([]byte(uuid.New().String())) })
				return w
			},
			call:    release,
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
		},
		{
			name: "Error: Release keeps a read completed at an ancestor of its base",
			setup: func(w *ocWriter) *ocWriter {
				w.other(w.intent.GetBase())
				r := w.readAt()
				r.completed(w.intent.GetBase(), expires(w))
				return r
			},
			call:    release,
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
		},
		{
			name: "Error: Release keeps a read stopped under another incarnation of its registration",
			setup: func(w *ocWriter) *ocWriter {
				r := w.read()
				r.failed(storage.AttemptOutcome_ATTEMPT_OUTCOME_READ_FAILED, storedCorrupt)
				ocRewrite(r, func(a *storage.AttemptStatus) { a.ReadStop.Incarnation = uuid.New().String() })
				return r
			},
			call:    release,
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
		},
		{
			name:        "Error: Release keeps a commit whose intent cannot be read",
			setup:       commit,
			call:        release,
			unavailable: true,
			wantErr:     true, wantType: errors.TypeTemporaryUnavailable, perm: rcRetryable,
		},
		{
			name:             "Success: ReleaseReservation closes an acknowledged commit and removes its reservation",
			setup:            commit,
			call:             releaseReservation,
			dropsReservation: true,
		},
		{
			name: "Error: ReleaseReservation keeps a commit whose intent is absent",
			setup: func(w *ocWriter) *ocWriter {
				commit(w)
				w.e.fb.remove(w.attemptDir() + "intent.pb")
				return w
			},
			call:    releaseReservation,
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
		},
		{
			name:        "Error: ReleaseReservation keeps a commit whose intent cannot be read",
			setup:       commit,
			call:        releaseReservation,
			unavailable: true,
			wantErr:     true, wantType: errors.TypeTemporaryUnavailable, perm: rcRetryable,
		},
		{
			name:             "Success: a hand-off closes a lapsed reservation's acknowledged commit",
			setup:            commit,
			call:             handOff,
			dropsReservation: true,
		},
		{
			name: "Error: a hand-off keeps a lapsed reservation's commit whose proposal is absent",
			setup: func(w *ocWriter) *ocWriter {
				commit(w)
				w.e.fb.remove(w.proposal.Rel)
				return w
			},
			call:    handOff,
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
		},
		{
			name:        "Error: a hand-off keeps a lapsed reservation's commit whose intent cannot be read",
			setup:       commit,
			call:        handOff,
			unavailable: true,
			wantErr:     true, wantType: errors.TypeTemporaryUnavailable, perm: rcRetryable,
		},
	}

	for _, test := range tests {
		w := ocAdmit(t)
		x := test.setup(w)
		var h *fakeArmed
		if test.unavailable {
			h = w.e.fb.arm(fakeFault{Match: w.e.fb.on(fakeGet, x.attemptDir()+"intent.pb"), Unsent: fakeNoConnection})
		}
		registry, status := ocRegistry(w), ocStatus(x)

		err := test.call(w, x)
		if msg := rcCheckErr(err, test.wantErr, test.wantType, test.perm); msg != "" {
			t.Errorf("TestTerminalEvidenceClosure(%s): %s", test.name, msg)
		}
		if open := ocOpen(x); open != test.wantErr {
			t.Errorf("TestTerminalEvidenceClosure(%s): the registration is open = %v, want %v", test.name, open, test.wantErr)
		}
		if h != nil {
			w.e.fb.mu.Lock()
			matched := h.req != nil
			w.e.fb.mu.Unlock()
			if !matched {
				t.Errorf("TestTerminalEvidenceClosure(%s): resolved without reading the attempt's intent", test.name)
			}
		}
		if test.wantErr {
			if !proto.Equal(ocRegistry(w), registry) {
				t.Errorf("TestTerminalEvidenceClosure(%s): the registry changed on unverified evidence", test.name)
			}
			if !proto.Equal(ocStatus(x), status) {
				t.Errorf("TestTerminalEvidenceClosure(%s): the attempt's status changed on unverified evidence", test.name)
			}
			continue
		}
		res := ocRegistry(w).GetReservation()
		if held := res.GetTransactionId() == string(x.tx) && res.GetAttemptId() == uint64(x.n); test.dropsReservation && held {
			t.Errorf("TestTerminalEvidenceClosure(%s): the closed attempt's reservation remains", test.name)
		}
	}
}

// TestTerminalEvidenceUnpin checks that a Pin that fails after saving its registration closes that registration, when
// the attempt its abandonment finds is already terminal, only once the attempt's evidence verifies. The write that
// moves a durable read's attempt to NEW is held back while a terminal status is planted in its place, so the write
// fails on its condition and the abandonment reads the planted attempt. A read stop of another incarnation of the
// registration keeps it live; one of its own closes it.
func TestTerminalEvidenceUnpin(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// foreign has the planted read stop name another incarnation of the registration.
		foreign  bool
		wantLive bool
	}{
		{name: "Error: a read stopped under another incarnation of its registration keeps it live", foreign: true, wantLive: true},
		{name: "Success: a read stopped under its own registration closes it"},
	}

	for _, test := range tests {
		e := newRTEnv(t, rtOptions{})
		e.seed(e.graph().Objects)
		read := e.read(e.process(64, nil).s)
		tx := read.id.Transaction
		p := e.process(64, nil)
		status := e.fb.name(rtTxRel(tx, "status.pb"))
		nth := newRTNth(func(r fakeRequest) bool { return r.Client == p.client && r.Op == fakePut && r.Name == status })
		// The first status write allocates the attempt and the second moves it to NEW once its registration is saved.
		h := e.fb.arm(fakeFault{Match: nth.at(2), Stall: true})

		pin := chGo(t.Context(), func() error {
			_, err := p.s.Pin(t.Context(), e.readArgs(&read))
			return err
		})
		st := &storage.StatusRecord{}
		if err := proto.Unmarshal(h.Stalled().body, st); err != nil {
			t.Fatalf("TestTerminalEvidenceUnpin(%s): the NEW status write: %v", test.name, err)
		}
		intent := &storage.IntentRecord{}
		o, ok := e.fb.object(rtTxRel(tx, "attempts/1/intent.pb"))
		if !ok || proto.Unmarshal(o.Data, intent) != nil {
			t.Fatalf("TestTerminalEvidenceUnpin(%s): no decodable intent of attempt 1", test.name)
		}
		incarnation := intent.GetRegistrationIncarnation()
		if test.foreign {
			incarnation = uuid.New().String()
		}
		now := timestamppb.New(e.fb.clock.Now())
		a := rtAttemptOf(st, 1)
		st.Revision++
		st.ActiveAttempt = nil
		a.Phase, a.Outcome, a.MayPublish, a.UpdatedAt = storage.AttemptPhase_ATTEMPT_PHASE_TERMINAL, storage.AttemptOutcome_ATTEMPT_OUTCOME_READ_FAILED, false, now
		a.Reason = &pb.ErrorDetail{Category: pb.ErrorCategory(errors.CatResource), Kind: pb.ErrorKind(errors.TypeTemporaryUnavailable)}
		a.ReadStop = &storage.ReadStop{
			RegistrationId: a.GetExecution().GetRegistrationId(), Incarnation: incarnation,
			RegistryRevision: rtRegistryOf(e).GetRevision(), StoppedAt: now,
		}
		planted := e.genesis.encode(t, rtTxRel(tx, "status.pb"), st, true)
		e.fb.seed(planted.Rel, planted.Raw)
		h.Send()

		if err := pin.wait(t); err == nil {
			t.Errorf("TestTerminalEvidenceUnpin(%s): Pin succeeded over a planted terminal status", test.name)
		}
		if live := rtLive(rtAttemptRegistration(e, tx, 1)); live != test.wantLive {
			t.Errorf("TestTerminalEvidenceUnpin(%s): the registration is live = %v, want %v", test.name, live, test.wantLive)
		}
		for _, v := range rtAudit(e) {
			t.Errorf("TestTerminalEvidenceUnpin(%s): %s", test.name, v)
		}
	}
}
