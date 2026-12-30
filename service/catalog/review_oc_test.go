package catalog_test

import (
	stdlog "log"
	"log/slog"
	"strings"
	"testing"
	"time"
	"uuid"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	baselog "github.com/gostdlib/base/telemetry/log"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// readAt admits a durable read like read, at whatever snapshot is current, which need not be the genesis snapshot.
func (w *ocWriter) readAt() *ocWriter {
	t, e := w.t, w.e
	planted := chActual(e.fb) - w.admitted
	principal := newTestPrincipal()
	e.access.policy.allow(principal, "read", model.KindExecute)
	now := e.fb.clock.Now()
	cmd := rtQuery(t, principal, now.Add(9*time.Minute))
	id, err := w.p.s.Identify(t.Context(), catalog.IdentityArgs{
		Command: cmd, Credential: e.access.credential(principal), Deadline: now.Add(5 * time.Minute),
	})
	if err != nil {
		t.Fatalf("ocWriter.readAt: Identify: %v", err)
	}
	pinned, err := w.p.s.Pin(t.Context(), catalog.PinArgs{
		Kind: catalog.PinDurableRead, Deadline: id.Deadline, Credential: e.access.credential(principal),
		Identity: &id, Command: cmd, Plan: &catalog.ExecutionPlan{},
	})
	if err != nil {
		t.Fatalf("ocWriter.readAt: Pin: %v", err)
	}
	r := &ocWriter{
		t: t, e: e, p: w.p, principal: principal, cmd: cmd, tx: id.Transaction, n: pinned.Registration.Attempt,
		admitted: chActual(e.fb) - planted,
	}
	r.status, r.intent = &storage.StatusRecord{}, &storage.IntentRecord{}
	ocDecode(t, e, rtTxRel(r.tx, "status.pb"), r.status)
	ocDecode(t, e, r.attemptDir()+"intent.pb", r.intent)
	r.result = e.genesis.encode(t, r.attemptDir()+"result.pb", &storage.ResultPayload{
		FormatVersion: 1, TransactionId: string(r.tx), AttemptId: uint64(r.n), RequestDigest: r.intent.GetRequestDigest(),
	}, false)
	e.fb.seed(r.result.Rel, r.result.Raw)
	return r
}

// ocCurrentRef is the reference of the published snapshot the current pointer names.
func ocCurrentRef(w *ocWriter) *storage.SnapshotRef {
	c := &storage.CurrentRecord{}
	ocDecode(w.t, w.e, "catalog/current.pb", c)
	body := c.GetPublished().GetBody()
	return &storage.SnapshotRef{
		SnapshotId: body.GetSnapshotId(), Location: body.GetSnapshotLocation(), Sha256: c.GetPublished().GetSnapshotSha256(),
		Sequence: body.GetSequence(),
	}
}

// failed plants read attempt r as terminal with outcome and reason, as an admission failure or a read stop saves it.
func (r *ocWriter) failed(outcome storage.AttemptOutcome, reason *pb.ErrorDetail) {
	revision := ocRegistry(r).GetRevision()
	r.plant(func(st *storage.StatusRecord, a *storage.AttemptStatus) {
		st.ActiveAttempt = nil
		a.Phase, a.Outcome, a.Reason, a.Result = storage.AttemptPhase_ATTEMPT_PHASE_TERMINAL, outcome, reason, nil
		switch outcome {
		case storage.AttemptOutcome_ATTEMPT_OUTCOME_ADMISSION_FAILED:
			a.Execution = nil
		case storage.AttemptOutcome_ATTEMPT_OUTCOME_READ_FAILED:
			a.ReadStop = &storage.ReadStop{
				RegistrationId: r.intent.GetRegistrationId(), Incarnation: r.intent.GetRegistrationIncarnation(),
				RegistryRevision: revision, StoppedAt: timestamppb.New(r.e.fb.clock.Now()),
			}
		}
	})
}

// TestLookupReadRoot checks that a read completion is reported only at the exact snapshot its intent pinned: another
// stored snapshot of a lower sequence, even an ancestor of the base, is corrupt evidence and returns no completion.
func TestLookupReadRoot(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// setup returns the read and the root its completion names.
		setup       func(w *ocWriter) (*ocWriter, *storage.SnapshotRef)
		outcomeOnly bool
		wantErr     bool
	}{
		{
			name: "Error: a read completion rooted at an ancestor of its base is corrupt",
			setup: func(w *ocWriter) (*ocWriter, *storage.SnapshotRef) {
				w.other(w.intent.GetBase())
				return w.readAt(), w.intent.GetBase()
			},
			outcomeOnly: true,
			wantErr:     true,
		},
		{
			name: "Error: asking for rows of a read rooted at an ancestor of its base returns no receipt",
			setup: func(w *ocWriter) (*ocWriter, *storage.SnapshotRef) {
				w.other(w.intent.GetBase())
				return w.readAt(), w.intent.GetBase()
			},
			wantErr: true,
		},
		{
			name: "Error: a read completion rooted at an unrelated earlier snapshot is corrupt",
			setup: func(w *ocWriter) (*ocWriter, *storage.SnapshotRef) {
				w.other(w.intent.GetBase())
				unrelated := ocCurrentRef(w)
				w.other(w.intent.GetBase())
				w.other(ocCurrentRef(w))
				return w.readAt(), unrelated
			},
			outcomeOnly: true,
			wantErr:     true,
		},
		{
			name: "Success: a read completion rooted at its exact later base is complete",
			setup: func(w *ocWriter) (*ocWriter, *storage.SnapshotRef) {
				w.other(w.intent.GetBase())
				w.other(ocCurrentRef(w))
				r := w.readAt()
				return r, r.intent.GetBase()
			},
			outcomeOnly: true,
		},
	}

	for _, test := range tests {
		w := ocAdmit(t)
		r, root := test.setup(w)
		if r.intent.GetBase().GetSequence() == 0 {
			t.Fatalf("TestLookupReadRoot(%s): the read's base is the genesis snapshot, want a later one", test.name)
		}
		r.completed(root, w.e.fb.clock.Now().Add(time.Hour))
		args := catalog.LookupArgs{
			Credential: w.e.access.credential(r.principal), Key: r.cmd.Key(), OutcomeOnly: test.outcomeOnly,
		}
		mark, planted := len(w.e.fb.events()), chActual(w.e.fb)-r.admitted

		got, err := w.p.s.Lookup(t.Context(), args)
		if msg := rcCheckErr(err, test.wantErr, errors.TypeCorruptMetadata, rcPermanent); msg != "" {
			t.Errorf("TestLookupReadRoot(%s): %s", test.name, msg)
			continue
		}
		var want model.Receipt
		if !test.wantErr {
			want = ocReadComplete(r)
		}
		if msg := ocDiff(got, want); msg != "" {
			t.Errorf("TestLookupReadRoot(%s): %s", test.name, msg)
		}
		j := ocSince(w.e, mark)
		if n, m := j.count(fakePut, nil), j.count(fakeAcquire, nil); n != 0 || m != 0 {
			t.Errorf("TestLookupReadRoot(%s): sent %d puts and %d acquisitions, want none", test.name, n, m)
		}
		if n := j.count(fakeGet, func(q fakeRequest) bool { return strings.HasSuffix(q.Name, "/result.pb") }); n != 0 {
			t.Errorf("TestLookupReadRoot(%s): read a stored result %d times", test.name, n)
		}
		for _, msg := range ocAudit(w, j, planted) {
			t.Errorf("TestLookupReadRoot(%s): %s", test.name, msg)
		}
	}
}

// TestLookupFailureDetail checks that a read's recorded failure is returned with its whole typed reason: category,
// kind, permanence, and the violated constraint or write redirect it names.
func TestLookupFailureDetail(t *testing.T) {
	t.Parallel()
	redirect := &pb.WriteRedirect{
		Table: &pb.TableIdentifier{Namespace: "sales", Name: "orders"},
		Owner: &pb.Owner{
			NodeId: "node-b", ProcessIncarnation: uuid.New().String(), ReplicaId: 2, Endpoint: "node-b.iceflow.test:7443",
			Generation: uuid.New().String(), Epoch: 7,
		},
	}
	tests := []struct {
		name    string
		outcome storage.AttemptOutcome
		reason  *pb.ErrorDetail
	}{
		{
			name:    "Error: a failed admission keeps its violated constraint",
			outcome: storage.AttemptOutcome_ATTEMPT_OUTCOME_ADMISSION_FAILED,
			reason: &pb.ErrorDetail{
				Category: pb.ErrorCategory(errors.CatTable), Kind: pb.ErrorKind(errors.TypeConstraintViolation), Permanent: true,
				ConstraintId: uuid.New().String(),
			},
		},
		{
			name:    "Error: a stopped read keeps its write redirect",
			outcome: storage.AttemptOutcome_ATTEMPT_OUTCOME_READ_FAILED,
			reason: &pb.ErrorDetail{
				Category: pb.ErrorCategory(errors.CatTable), Kind: pb.ErrorKind(errors.TypeWriteRedirect), Permanent: true,
				Redirect: redirect,
			},
		},
		{
			name:    "Error: a stopped read keeps a retryable constraint violation a peer reported",
			outcome: storage.AttemptOutcome_ATTEMPT_OUTCOME_READ_FAILED,
			reason: &pb.ErrorDetail{
				Category: pb.ErrorCategory(errors.CatTable), Kind: pb.ErrorKind(errors.TypeConstraintViolation),
				ConstraintId: uuid.New().String(),
			},
		},
		{
			name:    "Error: a failed admission keeps a constraint ID on another classification",
			outcome: storage.AttemptOutcome_ATTEMPT_OUTCOME_ADMISSION_FAILED,
			reason: &pb.ErrorDetail{
				Category: pb.ErrorCategory(errors.CatRequest), Kind: pb.ErrorKind(errors.TypeInvalidArgument), Permanent: true,
				ConstraintId: uuid.New().String(),
			},
		},
		{
			name:    "Error: a stopped read keeps both a constraint ID and a redirect",
			outcome: storage.AttemptOutcome_ATTEMPT_OUTCOME_READ_FAILED,
			reason: &pb.ErrorDetail{
				Category: pb.ErrorCategory(errors.CatTable), Kind: pb.ErrorKind(errors.TypeWriteRedirect), Permanent: true,
				ConstraintId: uuid.New().String(), Redirect: redirect,
			},
		},
		{
			name:    "Error: a failed admission keeps a permanent reason without metadata",
			outcome: storage.AttemptOutcome_ATTEMPT_OUTCOME_ADMISSION_FAILED,
			reason: &pb.ErrorDetail{
				Category: pb.ErrorCategory(errors.CatQuery), Kind: pb.ErrorKind(errors.TypeInvalidArgument), Permanent: true,
			},
		},
		{
			name:    "Error: a stopped read keeps a retryable reason's classification",
			outcome: storage.AttemptOutcome_ATTEMPT_OUTCOME_READ_FAILED,
			reason: &pb.ErrorDetail{
				Category: pb.ErrorCategory(errors.CatResource), Kind: pb.ErrorKind(errors.TypeTemporaryUnavailable),
			},
		},
	}

	for _, test := range tests {
		for _, outcomeOnly := range []bool{true, false} {
			w := ocAdmit(t)
			r := w.read()
			r.failed(test.outcome, test.reason)
			args := catalog.LookupArgs{
				Credential: w.e.access.credential(r.principal), Key: r.cmd.Key(), OutcomeOnly: outcomeOnly,
			}
			mark, planted := len(w.e.fb.events()), chActual(w.e.fb)-r.admitted

			got, err := w.p.s.Lookup(t.Context(), args)
			switch d := errors.Details(err); {
			case err == nil:
				t.Errorf("TestLookupFailureDetail(%s, outcome only %v): got err == nil, want the recorded failure", test.name, outcomeOnly)
			case !proto.Equal(d, test.reason):
				t.Errorf("TestLookupFailureDetail(%s, outcome only %v): got detail %v, want the recorded %v", test.name, outcomeOnly, d, test.reason)
			}
			if msg := ocDiff(got, model.Receipt{}); msg != "" {
				t.Errorf("TestLookupFailureDetail(%s, outcome only %v): %s", test.name, outcomeOnly, msg)
			}
			j := ocSince(w.e, mark)
			if n, m := j.count(fakePut, nil), j.count(fakeAcquire, nil); n != 0 || m != 0 {
				t.Errorf("TestLookupFailureDetail(%s, outcome only %v): sent %d puts and %d acquisitions, want none", test.name, outcomeOnly, n, m)
			}
			for _, msg := range ocAudit(w, j, planted) {
				t.Errorf("TestLookupFailureDetail(%s, outcome only %v): %s", test.name, outcomeOnly, msg)
			}
		}
	}
}

// ocLogs is a slog handler that keeps what it handles, without blocking a logger once full.
type ocLogs struct{ records chan slog.Record }

func (h ocLogs) Enabled(context.Context, slog.Level) bool { return true }

func (h ocLogs) Handle(_ context.Context, r slog.Record) error {
	select {
	case h.records <- r.Clone():
	default:
	}
	return nil
}

func (h ocLogs) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h ocLogs) WithGroup(string) slog.Handler      { return h }

// ocLogged returns a test context whose logger keeps its records. The process default loggers are swapped only while
// the context is attached, then restored, so nothing else logs into it.
func ocLogged(t *testing.T) (context.Context, chan slog.Record) {
	records := make(chan slog.Record, 64)
	prev, prevSlog, out, flags := baselog.Default(), slog.Default(), stdlog.Writer(), stdlog.Flags()
	baselog.Set(slog.New(ocLogs{records: records}))
	ctx := context.Attach(t.Context())
	baselog.Set(prev)
	slog.SetDefault(prevSlog)
	stdlog.SetOutput(out)
	stdlog.SetFlags(flags)
	// The capture must see what context.Log(ctx) writes, or counting its records proves nothing.
	context.Log(ctx).Warn("oc: capture check")
	select {
	case r := <-records:
		if r.Message != "oc: capture check" {
			t.Fatalf("ocLogged: captured %q, want the capture check", r.Message)
		}
	default:
		t.Fatalf("ocLogged: context.Log(ctx) does not reach the capture")
	}
	return ctx, records
}

// ocCloseWarnings drains records and returns the warnings that report tx's registration close failing, and how many
// records there were.
func ocCloseWarnings(records chan slog.Record, tx model.TransactionID) (int, int) {
	n, all := 0, 0
	for {
		select {
		case r := <-records:
			all++
			if r.Level != slog.LevelWarn || r.Message != "catalog: closing a resolved attempt's registration failed" {
				continue
			}
			r.Attrs(func(a slog.Attr) bool {
				if a.Key == "transaction" && a.Value.String() == string(tx) {
					n++
				}
				return true
			})
		default:
			return n, all
		}
	}
}

// ocOpen reports whether the stored registry still holds w's attempt's registration open.
func ocOpen(w *ocWriter) bool {
	for _, g := range ocRegistry(w).GetRegistrations() {
		if g.GetAttempt().GetTransactionId() == string(w.tx) && g.GetState() != storage.RegistrationState_REGISTRATION_STATE_CLOSED {
			return true
		}
	}
	return false
}

// TestOutcomeResolveCloseFailure checks that a registration close that fails after the fence saved its terminal status
// neither negates nor hides the settled outcome: the registration stays open and protecting, an ambiguous close keeps
// the section's leases, the failure is logged, and a later resolution verifies the outcome read-only. It is not
// parallel: ocLogged swaps the process loggers while it attaches the capture.
func TestOutcomeResolveCloseFailure(t *testing.T) {
	tests := []struct {
		name  string
		fault fakeFault
		// kept requires the section to keep its leases, as an ambiguous write does.
		kept bool
	}{
		{
			name:  "Success: a registry close that never leaves keeps the registration open and is logged",
			fault: fakeFault{Unsent: fakeNoConnection},
		},
		{
			name:  "Success: an ambiguous registry close keeps the registration open and the leases held and is logged",
			fault: fakeFault{Reply: fakeDropped},
			kept:  true,
		},
	}

	for _, test := range tests {
		w := ocAdmit(t)
		w.prepared()
		w.lapse()
		fault := test.fault
		fault.Match = w.e.fb.on(fakePut, "control/lifetimes.pb")
		armed := w.e.fb.arm(fault)
		ctx, records := ocLogged(t)
		mark, planted := len(w.e.fb.events()), chActual(w.e.fb)-w.admitted

		got, err := w.p.s.ResolveTransaction(ctx, w.tx)
		var want model.TransactionResult
		want.SetUncommitted(model.Uncommitted{Reason: pb.ErrorKind(errors.TypeTemporaryUnavailable)})
		if err != nil || got != want {
			t.Errorf("TestOutcomeResolveCloseFailure(%s): got %+v, %v, want %+v, nil", test.name, got, err, want)
			continue
		}
		if msg := ocFencedStatus(w); msg != "" {
			t.Errorf("TestOutcomeResolveCloseFailure(%s): %s", test.name, msg)
		}
		if !ocOpen(w) {
			t.Errorf("TestOutcomeResolveCloseFailure(%s): the failed close removed the attempt's registration", test.name)
		}
		if err := armed.Returned(); err == nil {
			t.Errorf("TestOutcomeResolveCloseFailure(%s): the faulted registry close returned no error", test.name)
		}
		j := ocSince(w.e, mark)
		if n := j.count(fakePut, func(q fakeRequest) bool { return strings.HasSuffix(q.Name, "control/lifetimes.pb") }); n > 1 {
			t.Errorf("TestOutcomeResolveCloseFailure(%s): sent %d registry writes, want at most the one close", test.name, n)
		}
		if released := j.count(fakeRelease, nil); test.kept && released != 0 {
			t.Errorf("TestOutcomeResolveCloseFailure(%s): released %d leases after an ambiguous registry write, want none", test.name, released)
		}
		if n, all := ocCloseWarnings(records, w.tx); n != 1 {
			t.Errorf("TestOutcomeResolveCloseFailure(%s): logged the failed close %d times among %d records, want once", test.name, n, all)
		}
		for _, msg := range ocAudit(w, j, planted) {
			t.Errorf("TestOutcomeResolveCloseFailure(%s): %s", test.name, msg)
		}

		// The settled outcome is verified again read-only; this resolver does not retry the close.
		mark = len(w.e.fb.events())
		again, err := w.p.s.ResolveTransaction(t.Context(), w.tx)
		if err != nil || again != got {
			t.Errorf("TestOutcomeResolveCloseFailure(%s): resolving again: got %+v, %v, want %+v", test.name, again, err, got)
		}
		if j := ocSince(w.e, mark); j.count(fakePut, nil) != 0 || j.count(fakeAcquire, nil) != 0 {
			t.Errorf("TestOutcomeResolveCloseFailure(%s): resolving a settled outcome again sent writes or acquisitions", test.name)
		}
		if !ocOpen(w) {
			t.Errorf("TestOutcomeResolveCloseFailure(%s): the registration closed without a section that resolved it", test.name)
			continue
		}

		// The next reservation hands off the lapsed one, resolving its settled attempt and closing the registration.
		w.e.fb.clock.Advance(2 * time.Minute)
		next := ocReserve(w)
		if ocOpen(w) {
			t.Errorf("TestOutcomeResolveCloseFailure(%s): the next reservation's hand-off left the settled registration open", test.name)
		}
		if res := ocRegistry(w).GetReservation(); res.GetTransactionId() != string(next) {
			t.Errorf("TestOutcomeResolveCloseFailure(%s): the reservation names %s, want the next one's %s", test.name, res.GetTransactionId(), next)
		}
		if again, err := w.p.s.ResolveTransaction(t.Context(), w.tx); err != nil || again != got {
			t.Errorf("TestOutcomeResolveCloseFailure(%s): resolving after the hand-off: got %+v, %v, want %+v", test.name, again, err, got)
		}
	}
}

// ocReserve reserves the publication lane for another principal's new writer and returns its transaction.
func ocReserve(w *ocWriter) model.TransactionID {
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
		t.Fatalf("ocReserve: Identify: %v", err)
	}
	if _, err := w.p.s.Reserve(t.Context(), catalog.ReserveArgs{
		Identity: id, Command: cmd, Credential: e.access.credential(principal), Deadline: now.Add(4 * time.Minute),
	}); err != nil {
		t.Fatalf("ocReserve: Reserve: %v", err)
	}
	return id.Transaction
}

// ocFencedStatus reports a status other than the definitively uncommitted one a fresh-lease fence saves.
func ocFencedStatus(w *ocWriter) string {
	a := ocAttempt(ocStatus(w), w.n)
	switch {
	case a.GetPhase() != storage.AttemptPhase_ATTEMPT_PHASE_TERMINAL ||
		a.GetOutcome() != storage.AttemptOutcome_ATTEMPT_OUTCOME_DEFINITIVELY_UNCOMMITTED:
		return "the attempt is " + a.GetPhase().String() + " " + a.GetOutcome().String() + ", want terminal definitively uncommitted"
	case a.GetFenceEvidence().GetLeaseId() == "" || a.GetFenceEvidence().GetLeaseId() == w.lease:
		return "the fence lease is not fresh"
	}
	return ""
}
