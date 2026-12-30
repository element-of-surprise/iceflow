package catalog_test

// Regressions for the review of the deletion lifecycle (S/stageC-gc-opus/review-r1): completion progress when every
// Delete response is slow, an orphan grace whose end overflows, and the evidence of a terminal attempt whose
// registration garbage collection closes. Each runs on actual catalog processes of the gg environment of gc_test.go.

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math"
	"net/http"
	"slices"
	"testing"
	"time"
	"uuid"

	"github.com/gostdlib/base/values/immutable"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// ggResponse is the manual time each held Delete response takes: two of them spend a 60s lease.
const ggResponse = 31 * time.Second

// ggGCLease is the garbage collection worker lease's blob.
const ggGCLease = "maintenance/gc-lease"

// ggOrphans returns a gg environment whose process p observed S2 and then waited, and n old orphans sorted by
// location, one of which is the environment's own orphan.
func ggOrphans(t *testing.T, n int) (*ggEnv, rcProcess, []model.ObjectRef) {
	t.Helper()
	e := newGGEnv(t, ggOptions{})
	refs := []model.ObjectRef{e.orphan}
	for len(refs) < n {
		refs = append(refs, e.store(ggDataRel("orders", sha([]byte(uuid.New().String())), "1")))
	}
	p := e.open()
	e.expire(p)
	return e, p, ggSorted(refs)
}

// ggHolds arms a held Delete of each ref.
func ggHolds(e *ggEnv, refs []model.ObjectRef) []*fakeArmed {
	out := make([]*fakeArmed, len(refs))
	for i, ref := range refs {
		out[i] = e.fb.arm(fakeFault{Match: e.fb.on(fakeDelete, e.rel(ref.Location)), Hold: true})
	}
	return out
}

// ggDisarm withdraws every armed fault that matched no request. Call it only once nothing can send another request
// a withdrawn fault would have matched.
func ggDisarm(e *ggEnv) {
	e.fb.mu.Lock()
	defer e.fb.mu.Unlock()
	e.fb.faults = slices.DeleteFunc(e.fb.faults, func(h *fakeArmed) bool { return h.req == nil })
}

// ggStart runs CompleteDeletion of fence on p under ctx in the background. ended reports, under the fake's lock,
// whether the call returned; wait joins it and returns its error.
func ggStart(t *testing.T, e *ggEnv, ctx context.Context, p rcProcess, fence catalog.DeletionFence) (ended func() bool, wait func() error) {
	t.Helper()
	var (
		err  error
		done bool // Guarded by e.fb.mu.
	)
	g := context.Pool(t.Context()).Group()
	g.Go(t.Context(), func(context.Context) error {
		cerr := p.s.CompleteDeletion(ctx, fence)
		e.fb.mu.Lock()
		err, done = cerr, true
		e.fb.notifyLocked()
		e.fb.mu.Unlock()
		return nil
	})
	ended = func() bool { return done }
	wait = func() error {
		t.Helper()
		if werr := g.Wait(t.Context()); werr != nil {
			t.Fatalf("ggStart: %v", werr)
		}
		e.fb.mu.Lock()
		defer e.fb.mu.Unlock()
		return err
	}
	return ended, wait
}

// ggSent waits until h's Delete is in flight, reporting true, or the call returned without sending it.
func ggSent(t *testing.T, e *ggEnv, h *fakeArmed, ended func() bool) bool {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), fakeGuard)
	defer cancel()
	if err := e.fb.await(ctx, func() bool { return h.dispatched || ended() }); err != nil {
		t.Fatalf("ggSent: waiting for a delete or the call's return: %v", err)
	}
	e.fb.mu.Lock()
	defer e.fb.mu.Unlock()
	return h.dispatched
}

// ggServe answers each held Delete the call sends ggResponse after it was sent, in order, until the call returns
// without sending the next. It returns the backend's status of each answered Delete.
func ggServe(t *testing.T, e *ggEnv, holds []*fakeArmed, ended func() bool) []int {
	t.Helper()
	var out []int
	for _, h := range holds {
		if !ggSent(t, e, h, ended) {
			break
		}
		e.fb.clock.Advance(ggResponse)
		out = append(out, h.Apply().Status)
		h.Respond(fakeAnswered)
	}
	return out
}

// ggSentBy counts the requests of op client sent.
func ggSentBy(e *ggEnv, client string, op fakeOp) int {
	return len(e.fb.journal(fakeSent, func(r fakeRequest) bool { return r.Client == client && r.Op == op }))
}

// ggBreak ends the worker lease outside any client, as an operator breaking it would.
func ggBreak(e *ggEnv) {
	e.t.Helper()
	o, ok := e.fb.object(ggGCLease)
	if !ok {
		e.t.Fatal("ggBreak: no worker lease blob")
	}
	e.fb.remove(ggGCLease)
	e.fb.seed(ggGCLease, o.Data)
}

// TestGCReviewCompleteProgress completes plans whose every Delete response, of a present or an absent candidate,
// takes ggResponse: longer than half the worker lease. A call whose caller budget suffices completes; a call whose
// budget ends, whose context is canceled or whose worker lease is lost stops dispatching, returns only after its
// in-flight delete, and leaves the plan sealed for a restarted process to complete with enough budget.
func TestGCReviewCompleteProgress(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// stop ends the first call's caller budget while its Delete stop is in flight, after the backend applied it
		// when applied; -1 never.
		stop    int
		applied bool
		// lose breaks the worker lease while the first call's Delete lose is in flight, after the backend applied it;
		// -1 never.
		lose    int
		wantErr bool
		// wantTypes are the acceptable error types; any when empty. A delete abandoned in flight has an unknown
		// outcome, so a stopped call may report it indeterminate instead of canceled.
		wantTypes []errors.Type
		perm      rcPermanence
		// sent is the number of deletes the first call sends.
		sent int
	}{
		{
			name: "Success: one call with enough caller budget completes a plan of slow deletes",
			stop: -1, lose: -1, sent: 3,
		},
		{
			name: "Error: a caller that stops mid-plan after a delete applied leaves it sealed for a restart that re-pays absent candidates",
			stop: 1, applied: true, lose: -1, sent: 2,
			wantErr: true, wantTypes: []errors.Type{errors.TypeCanceled, errors.TypeIndeterminateCommit}, perm: rcAnyPermanence,
		},
		{
			name: "Error: cancellation while a delete is in flight stops dispatch after abandoning it",
			stop: 0, lose: -1, sent: 1,
			wantErr: true, wantTypes: []errors.Type{errors.TypeCanceled, errors.TypeIndeterminateCommit}, perm: rcAnyPermanence,
		},
		{
			name: "Error: a worker lease lost before the next delete stops dispatch",
			stop: -1, lose: 0, sent: 1,
			wantErr: true, perm: rcRetryable,
		},
	}

	for _, test := range tests {
		e, p, want := ggOrphans(t, 3)
		fence, err := p.s.FenceDeletion(t.Context(), immutable.NewSlice(want))
		if err != nil {
			t.Errorf("TestGCReviewCompleteProgress(%s): FenceDeletion: %v", test.name, err)
			continue
		}
		etags := ggEtags(t, e, want)

		// A real hour is the budget of a caller that waits as long as completion takes; the manual clock never
		// moves a real deadline.
		ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
		holds := ggHolds(e, want)
		ended, wait := ggStart(t, e, ctx, p, fence)
		var statuses []int
		for i, h := range holds {
			if !ggSent(t, e, h, ended) {
				break
			}
			e.fb.clock.Advance(ggResponse)
			if i == test.stop {
				if test.applied {
					statuses = append(statuses, h.Apply().Status)
				}
				cancel()
				break
			}
			statuses = append(statuses, h.Apply().Status)
			if i == test.lose {
				ggBreak(e)
			}
			h.Respond(fakeAnswered)
		}
		err = wait()
		cancel()
		ggDisarm(e)
		deletes, renewals := ggSentBy(e, p.client, fakeDelete), ggSentBy(e, p.client, fakeRenew)
		t.Logf("TestGCReviewCompleteProgress(%s): the first call sent %d deletes answered %v and %d renewals, and returned %v",
			test.name, deletes, statuses, renewals, err)

		if msg := rcCheckErr(err, test.wantErr, errors.TypeUnknown, test.perm); msg != "" {
			t.Errorf("TestGCReviewCompleteProgress(%s): %s", test.name, msg)
		}
		if got := errors.Type(errors.Details(err).GetKind()); err != nil && len(test.wantTypes) != 0 && !slices.Contains(test.wantTypes, got) {
			t.Errorf("TestGCReviewCompleteProgress(%s): got error type %v, want one of %v: %v", test.name, got, test.wantTypes, err)
		}
		if deletes != test.sent {
			t.Errorf("TestGCReviewCompleteProgress(%s): the first call sent %d deletes, want %d", test.name, deletes, test.sent)
		}
		for i, h := range holds[:min(test.sent, len(holds))] {
			if i == test.stop && !h.Abandoned() {
				t.Errorf("TestGCReviewCompleteProgress(%s): delete %d in flight when the budget ended was not abandoned", test.name, i)
			}
		}
		if msg := ggCheckDeletes(e, etags); msg != "" {
			t.Errorf("TestGCReviewCompleteProgress(%s): %s", test.name, msg)
		}

		if test.wantErr {
			if ref := ggSweep(t, e, fence.ID); ref.GetState() != storage.SweepState_SWEEP_STATE_SEALED {
				t.Errorf("TestGCReviewCompleteProgress(%s): the stopped plan is %v, want sealed", test.name, ref.GetState())
			}
			gone := make([]bool, len(want))
			for i, o := range want {
				gone[i] = !e.exists(o)
			}
			q := e.open()
			list, err := q.s.SealedDeletions(t.Context())
			if err != nil || list.Len() != 1 || list.Get(0).ID != fence.ID {
				t.Errorf("TestGCReviewCompleteProgress(%s): a restarted process lists %d plans, %v; want the one sealed", test.name, list.Len(), err)
				continue
			}
			rctx, rcancel := context.WithTimeout(t.Context(), time.Hour)
			holds := ggHolds(e, want)
			ended, wait := ggStart(t, e, rctx, q, list.Get(0))
			statuses := ggServe(t, e, holds, ended)
			err = wait()
			rcancel()
			ggDisarm(e)
			if err != nil {
				t.Errorf("TestGCReviewCompleteProgress(%s): the restarted process's CompleteDeletion with enough budget: %v (answers %v)", test.name, err, statuses)
			}
			if len(statuses) != len(want) {
				t.Errorf("TestGCReviewCompleteProgress(%s): the restarted process answered %d deletes %v, want %d", test.name, len(statuses), statuses, len(want))
			}
			for i, status := range statuses {
				if absent := status == http.StatusNotFound; absent != gone[i] {
					t.Errorf("TestGCReviewCompleteProgress(%s): resumed delete %d was answered %d, but the candidate was absent=%v", test.name, i, status, gone[i])
				}
			}
		}

		for _, o := range want {
			if e.exists(o) {
				t.Errorf("TestGCReviewCompleteProgress(%s): %s survived", test.name, o.Location)
			}
		}
		if ref := ggSweep(t, e, fence.ID); ref.GetState() != storage.SweepState_SWEEP_STATE_COMPLETE {
			t.Errorf("TestGCReviewCompleteProgress(%s): the plan is %v, want complete", test.name, ref.GetState())
		}
		if n := ggSentBy(e, p.client, fakeDelete); n != deletes {
			t.Errorf("TestGCReviewCompleteProgress(%s): the first process sent %d deletes after its call returned", test.name, n-deletes)
		}
		if n := ggSentBy(e, p.client, fakeRenew); n != renewals {
			t.Errorf("TestGCReviewCompleteProgress(%s): the first process sent %d renewals after its call returned", test.name, n-renewals)
		}
	}
}

// ggAttach starts a catalog process as rcEnv.attach does, with the arguments edit leaves.
func ggAttach(e *ggEnv, edit func(*catalog.NewArgs)) (rcProcess, error) {
	t := e.t
	t.Helper()
	incarnation := uuid.New().String()
	e.pubs.policy.allow(e.pubs.process(incarnation), rcStages...)
	args := e.args(incarnation)
	edit(&args)
	s, err := catalog.New(t.Context(), args)
	if err != nil {
		return rcProcess{}, err
	}
	e.control.mu.Lock()
	client := fmt.Sprintf("catalog-ch%d", e.control.clients)
	e.control.mu.Unlock()
	s.SetTestClock(e.fb.clock.Now, func(ctx context.Context, d time.Duration) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		e.fb.clock.Advance(d)
		return nil
	})
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), fakeGuard)
		defer cancel()
		if err := s.Close(ctx); err != nil {
			t.Errorf("ggAttach: closing catalog process %s: %v", client, err)
		}
	})
	return rcProcess{s: s, incarnation: incarnation, client: client}, nil
}

// TestGCReviewGraceOverflow fences a fresh orphan on a process whose orphan grace is valid alone but whose sum with
// the server's Date quantum and time error overflows. The process is refused or the orphan is never sealed.
func TestGCReviewGraceOverflow(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		grace    time.Duration
		wantType errors.Type
		perm     rcPermanence
	}{
		{
			name:  "Error: a grace whose end overflows never makes a fresh orphan eligible",
			grace: math.MaxInt64, wantType: errors.TypeUnknown, perm: rcAnyPermanence,
		},
		{
			name:  "Error: a grace that ends centuries after the orphan was stored retains it",
			grace: math.MaxInt64 - time.Hour, wantType: errors.TypePreconditionFailed, perm: rcRetryable,
		},
	}

	for _, test := range tests {
		e := newGGEnv(t, ggOptions{})
		p, err := ggAttach(e, func(a *catalog.NewArgs) { a.Retention.OrphanGrace = test.grace })
		if err != nil {
			if msg := rcCheckErr(err, true, errors.TypeInvalidArgument, rcPermanent); msg != "" {
				t.Errorf("TestGCReviewGraceOverflow(%s): New: %s", test.name, msg)
			}
			continue
		}
		e.expire(p)
		fresh := e.store(ggDataRel("orders", sha([]byte(uuid.New().String())), "1"))
		before := ggRegistry(t, e)

		fence, err := p.s.FenceDeletion(t.Context(), immutable.NewSlice([]model.ObjectRef{fresh}))
		if msg := rcCheckErr(err, true, test.wantType, test.perm); msg != "" {
			t.Errorf("TestGCReviewGraceOverflow(%s): %s (sealed %v)", test.name, msg, fence.Objects.Copy())
		}
		if after := ggRegistry(t, e); len(after.GetSweeps()) != 0 || !proto.Equal(after, before) {
			t.Errorf("TestGCReviewGraceOverflow(%s): the registry holds %d plans after fencing a fresh orphan", test.name, len(after.GetSweeps()))
		}
		if n := len(ggDeletes(e)); n != 0 || !e.exists(fresh) {
			t.Errorf("TestGCReviewGraceOverflow(%s): fencing sent %d deletes; the orphan exists=%v", test.name, n, e.exists(fresh))
		}
	}
}

// ggAdmission is an attempt admitted through the public Identify, Reserve for a writer, and Pin.
type ggAdmission struct {
	tx model.TransactionID
	n  model.AttemptID
	// status and intent are the records Pin saved.
	status *storage.StatusRecord
	intent *storage.IntentRecord
}

func (a *ggAdmission) dir() string {
	return fmt.Sprintf("transactions/%s/attempts/%d/", a.tx, a.n)
}

// ggWriter admits a DrainMember writer through p whose plan writes sales.orders.
func ggWriter(e *ggEnv, p rcProcess) *ggAdmission {
	t := e.t
	t.Helper()
	principal := newTestPrincipal()
	now := e.fb.clock.Now()
	cmd := rcDrain(t, principal, "node-a", now.Add(9*time.Minute))
	e.access.policy.allow(principal, "read")
	e.access.policy.allow(principal, cmd.Kind())
	id, err := p.s.Identify(t.Context(), catalog.IdentityArgs{
		Command: cmd, Credential: e.access.credential(principal), Deadline: now.Add(5 * time.Minute),
	})
	if err != nil {
		t.Fatalf("ggWriter: Identify: %v", err)
	}
	ticket, err := p.s.Reserve(t.Context(), catalog.ReserveArgs{
		Identity: id, Command: cmd, Credential: e.access.credential(principal), Deadline: now.Add(4 * time.Minute),
	})
	if err != nil {
		t.Fatalf("ggWriter: Reserve: %v", err)
	}
	orders := e.tables.OrdersV2.TableID
	plan := &catalog.ExecutionPlan{
		Sets: model.EffectiveSets{
			Writes:      immutable.NewSlice([]model.TableID{orders}),
			Definitions: immutable.NewMap(map[model.TableID]model.Digest{orders: sha256.Sum256([]byte("gg definition"))}),
		},
		Bindings: immutable.NewMap(map[model.TableName]model.TableID{model.NewTableName("sales", "orders"): orders}),
	}
	pinned, err := p.s.Pin(t.Context(), catalog.PinArgs{
		Kind: catalog.PinWriter, Deadline: now.Add(3 * time.Minute), Credential: e.access.credential(principal),
		Identity: &id, Command: cmd, Plan: plan, Reservation: &ticket,
	})
	if err != nil {
		t.Fatalf("ggWriter: Pin: %v", err)
	}
	return ggLoad(e, id.Transaction, pinned.Registration.Attempt)
}

// ggReader admits a durable read through p.
func ggReader(e *ggEnv, p rcProcess) *ggAdmission {
	t := e.t
	t.Helper()
	principal := newTestPrincipal()
	e.access.policy.allow(principal, "read", model.KindExecute)
	now := e.fb.clock.Now()
	cmd := rtQuery(t, principal, now.Add(9*time.Minute))
	id, err := p.s.Identify(t.Context(), catalog.IdentityArgs{
		Command: cmd, Credential: e.access.credential(principal), Deadline: now.Add(5 * time.Minute),
	})
	if err != nil {
		t.Fatalf("ggReader: Identify: %v", err)
	}
	pinned, err := p.s.Pin(t.Context(), catalog.PinArgs{
		Kind: catalog.PinDurableRead, Deadline: id.Deadline, Credential: e.access.credential(principal),
		Identity: &id, Command: cmd, Plan: &catalog.ExecutionPlan{},
	})
	if err != nil {
		t.Fatalf("ggReader: Pin: %v", err)
	}
	return ggLoad(e, id.Transaction, pinned.Registration.Attempt)
}

func ggLoad(e *ggEnv, tx model.TransactionID, n model.AttemptID) *ggAdmission {
	t := e.t
	t.Helper()
	a := &ggAdmission{tx: tx, n: n, status: &storage.StatusRecord{}, intent: &storage.IntentRecord{}}
	ggDecode(t, e, rtTxRel(tx, "status.pb"), a.status)
	ggDecode(t, e, a.dir()+"intent.pb", a.intent)
	if at := ggAttemptOf(a.status, n); at == nil || at.GetExecution() == nil {
		t.Fatalf("ggLoad: attempt %d of %s has no execution state after Pin", n, tx)
	}
	if ggRegistration(t, e, a) == nil {
		t.Fatalf("ggLoad: attempt %d of %s is not registered after Pin", n, tx)
	}
	return a
}

func ggDecode(t *testing.T, e *ggEnv, rel string, m proto.Message) {
	t.Helper()
	o, ok := e.fb.object(rel)
	if !ok {
		t.Fatalf("ggDecode: %s is missing", rel)
	}
	if err := proto.Unmarshal(o.Data, m); err != nil {
		t.Fatalf("ggDecode(%s): %v", rel, err)
	}
}

func ggAttemptOf(st *storage.StatusRecord, n model.AttemptID) *storage.AttemptStatus {
	for _, a := range st.GetAttempts() {
		if a.GetAttemptId() == uint64(n) {
			return a
		}
	}
	return nil
}

// ggRegistration returns the stored registry's registration of a's attempt, or nil.
func ggRegistration(t *testing.T, e *ggEnv, a *ggAdmission) *storage.Registration {
	t.Helper()
	for _, g := range ggRegistry(t, e).GetRegistrations() {
		if g.GetAttempt().GetTransactionId() == string(a.tx) && g.GetAttempt().GetAttemptId() == uint64(a.n) {
			return g
		}
	}
	return nil
}

// plant stores the transaction's status with a's attempt terminal with outcome, as edit completes it.
func (a *ggAdmission) plant(e *ggEnv, outcome storage.AttemptOutcome, edit func(*storage.AttemptStatus)) {
	t := e.t
	t.Helper()
	st := proto.Clone(a.status).(*storage.StatusRecord)
	st.Revision++
	st.ActiveAttempt = nil
	at := ggAttemptOf(st, a.n)
	at.Phase, at.Outcome, at.MayPublish = storage.AttemptPhase_ATTEMPT_PHASE_TERMINAL, outcome, false
	at.UpdatedAt = timestamppb.New(e.fb.clock.Now())
	edit(at)
	o := e.genesis.encode(t, rtTxRel(a.tx, "status.pb"), st, true)
	e.fb.seed(o.Rel, o.Raw)
}

// ggReason is the persisted reason of an attempt resolved after its registration expired.
func ggReason(t *testing.T) *pb.ErrorDetail {
	return errors.Details(errors.E(t.Context(), errors.CatConflict, errors.TypeTemporaryUnavailable, errors.New("the registration expired")))
}

// ggFence is the evidence of fencing an attempt based on the head without a capability: the current pointer, unchanged.
func ggFence(e *ggEnv) *storage.FenceEvidence {
	o, ok := e.fb.object("catalog/current.pb")
	if !ok {
		e.t.Fatal("ggFence: no current pointer")
	}
	sum := sha256.Sum256(o.Data)
	return &storage.FenceEvidence{
		LeaseId: uuid.New().String(), PointerEtag: string(o.ETag), PointerBytes: o.Data, PointerSha256: hex.EncodeToString(sum[:]),
		Ancestry: []*storage.SnapshotRef{e.headRef()}, ObservedAt: timestamppb.New(e.fb.clock.Now()),
	}
}

// ggSuccessor returns the reference of a child of the head that was never stored, and the bytes of a pointer to it.
func ggSuccessor(e *ggEnv) (*storage.SnapshotRef, []byte) {
	t := e.t
	t.Helper()
	id := uuid.New().String()
	rel := "catalog/snapshots/" + id + ".pb"
	ref := &storage.SnapshotRef{
		SnapshotId: id, Location: genesisLocation(e.genesis.Scope, rel), Sha256: sha([]byte("never stored " + id)), Sequence: 3,
	}
	pointer := e.genesis.encode(t, "catalog/current.pb", &storage.CurrentRecord{
		FormatVersion: 1, Pointer: &storage.CurrentRecord_Published{Published: &storage.PublishedPointer{
			Body: &storage.PointerBody{
				SnapshotId: id, SnapshotLocation: ref.GetLocation(), Sequence: 3, TransactionId: sha([]byte(uuid.New().String())),
				AttemptId: 1, RequestDigest: sha([]byte(uuid.New().String())), GenerationRecord: e.genesis.GenObject.ref(),
			},
			SnapshotSha256: ref.GetSha256(), ProposalDigest: sha([]byte(uuid.New().String())),
		}},
	}, true)
	return ref, pointer.Raw
}

// TestGCReviewTerminalEvidence fences candidates while an expired registration's attempt is stored terminal. Closing
// the registration releases its roots and output prefixes, so it must rest on the attempt's verified evidence:
// missing or mismatched evidence aborts the fence as corruption and seals nothing, unavailable evidence keeps the
// registration live and its outputs protected, and valid evidence, including a failed read's or admission's stored
// business reason, closes it.
func TestGCReviewTerminalEvidence(t *testing.T) {
	t.Parallel()

	const (
		committed   = storage.AttemptOutcome_ATTEMPT_OUTCOME_COMMITTED
		uncommitted = storage.AttemptOutcome_ATTEMPT_OUTCOME_DEFINITIVELY_UNCOMMITTED
		readOK      = storage.AttemptOutcome_ATTEMPT_OUTCOME_READ_COMPLETE
		readFailed  = storage.AttemptOutcome_ATTEMPT_OUTCOME_READ_FAILED
		admission   = storage.AttemptOutcome_ATTEMPT_OUTCOME_ADMISSION_FAILED
	)
	type plant func(e *ggEnv, a *ggAdmission)
	terminal := func(outcome storage.AttemptOutcome, edit func(e *ggEnv, a *ggAdmission, at *storage.AttemptStatus)) plant {
		return func(e *ggEnv, a *ggAdmission) {
			a.plant(e, outcome, func(at *storage.AttemptStatus) { edit(e, a, at) })
		}
	}
	fenced := func(e *ggEnv, a *ggAdmission, at *storage.AttemptStatus) {
		at.FenceEvidence, at.Reason = ggFence(e), ggReason(e.t)
	}
	stopped := func(e *ggEnv, a *ggAdmission, at *storage.AttemptStatus) {
		at.Reason = ggReason(e.t)
		at.ReadStop = &storage.ReadStop{
			RegistrationId: a.intent.GetRegistrationId(), Incarnation: a.intent.GetRegistrationIncarnation(),
			RegistryRevision: ggRegistry(e.t, e).GetRevision(), StoppedAt: timestamppb.New(e.fb.clock.Now()),
		}
	}
	result := func(e *ggEnv, a *ggAdmission) *storage.AttemptResult {
		return &storage.AttemptResult{
			Result:    &storage.Ref{Location: genesisLocation(e.genesis.Scope, a.dir()+"result.pb"), Sha256: sha([]byte("gg result " + a.tx))},
			ExpiresAt: timestamppb.New(e.fb.clock.Now().Add(time.Hour)),
		}
	}

	tests := []struct {
		name string
		// reader admits a durable read; otherwise a writer of sales.orders is admitted.
		reader bool
		plant  plant
		// unavailable fails the read of the attempt's intent once.
		unavailable bool
		wantErr     bool
		wantType    errors.Type
		perm        rcPermanence
		// wantClosed is the registration's closure; a writer's own output is sealed exactly when it is closed.
		wantClosed bool
	}{
		{
			name: "Error: a definitively uncommitted attempt whose intent is absent",
			plant: func(e *ggEnv, a *ggAdmission) {
				terminal(uncommitted, fenced)(e, a)
				e.fb.remove(a.dir() + "intent.pb")
			},
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
		},
		{
			name: "Error: an attempt whose execution names another transaction's intent",
			plant: terminal(uncommitted, func(e *ggEnv, a *ggAdmission, at *storage.AttemptStatus) {
				other := proto.Clone(a.intent).(*storage.IntentRecord)
				other.TransactionId = sha([]byte(uuid.New().String()))
				o := e.genesis.encode(e.t, fmt.Sprintf("transactions/%s/attempts/%d/intent.pb", other.GetTransactionId(), a.n), other, false)
				e.fb.seed(o.Rel, o.Raw)
				at.Execution.Intent = o.ref()
				fenced(e, a, at)
			}),
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
		},
		{
			name: "Error: a committed attempt whose proposal is absent",
			plant: terminal(committed, func(e *ggEnv, a *ggAdmission, at *storage.AttemptStatus) {
				lease := uuid.New().String()
				snapshot, pointer := ggSuccessor(e)
				sum := sha256.Sum256(pointer)
				at.Capability = &storage.PublicationCapability{
					Proposal:       &storage.Ref{Location: genesisLocation(e.genesis.Scope, a.dir()+"proposal.pb"), Sha256: sha([]byte("gg proposal " + a.tx))},
					ProposalDigest: sha([]byte("gg proposal digest " + a.tx)), PublicationLeaseId: lease,
				}
				now := timestamppb.New(e.fb.clock.Now())
				at.CommitAck = &storage.CommitAck{
					PublicationLeaseId: lease, PointerEtag: `"0x8DEFFFFFFFFFFFF"`, PointerSha256: hex.EncodeToString(sum[:]),
					Snapshot: snapshot, SentAt: now, ReceivedAt: now, ServerTime: now,
				}
				at.Result = result(e, a)
			}),
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
		},
		{
			name: "Error: a definitively uncommitted attempt whose fence ancestry cannot be re-derived",
			plant: terminal(uncommitted, func(e *ggEnv, a *ggAdmission, at *storage.AttemptStatus) {
				snapshot, pointer := ggSuccessor(e)
				sum := sha256.Sum256(pointer)
				at.Reason = ggReason(e.t)
				at.FenceEvidence = &storage.FenceEvidence{
					LeaseId: uuid.New().String(), PointerEtag: `"0x8DEFFFFFFFFFFFF"`, PointerBytes: pointer,
					PointerSha256: hex.EncodeToString(sum[:]), Ancestry: []*storage.SnapshotRef{snapshot, e.headRef()},
					ObservedAt: timestamppb.New(e.fb.clock.Now()),
				}
			}),
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
		},
		{
			name:   "Error: a completed read whose root is not its intent's base",
			reader: true,
			plant: terminal(readOK, func(e *ggEnv, a *ggAdmission, at *storage.AttemptStatus) {
				s1 := &storage.SnapshotRef{SnapshotId: e.ids[1], Location: e.snaps[1].Location, Sha256: e.snaps[1].Sha256, Sequence: 1}
				at.Result = result(e, a)
				at.ReadCompletion = &storage.ReadCompletion{
					RegistrationId: a.intent.GetRegistrationId(), Incarnation: a.intent.GetRegistrationIncarnation(), RootSnapshot: s1,
					RegistryRevision: ggRegistry(e.t, e).GetRevision(), CompletedAt: timestamppb.New(e.fb.clock.Now()),
				}
			}),
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
		},
		{
			name:   "Error: a failed read stopped under another registration",
			reader: true,
			plant: terminal(readFailed, func(e *ggEnv, a *ggAdmission, at *storage.AttemptStatus) {
				other := uuid.New().String()
				at.Execution.RegistrationId = other
				at.Reason = ggReason(e.t)
				at.ReadStop = &storage.ReadStop{
					RegistrationId: other, Incarnation: uuid.New().String(), RegistryRevision: ggRegistry(e.t, e).GetRevision(),
					StoppedAt: timestamppb.New(e.fb.clock.Now()),
				}
			}),
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
		},
		{
			name:       "Success: a failed read's stored reason is valid evidence that closes it",
			reader:     true,
			plant:      terminal(readFailed, stopped),
			wantClosed: true,
		},
		{
			name: "Success: a failed admission's stored reason is valid evidence that closes it",
			plant: terminal(admission, func(e *ggEnv, a *ggAdmission, at *storage.AttemptStatus) {
				at.Execution, at.Reason = nil, ggReason(e.t)
			}),
			wantClosed: true,
		},
		{
			name:       "Success: a definitively uncommitted attempt fenced at its unchanged base closes it",
			plant:      terminal(uncommitted, fenced),
			wantClosed: true,
		},
		{
			name:        "Success: evidence that cannot be read keeps the registration live and its outputs protected",
			plant:       terminal(uncommitted, fenced),
			unavailable: true,
		},
	}

	for _, test := range tests {
		e := newGGEnv(t, ggOptions{})
		p := e.open()
		ggObserve(t, e, p)
		var a *ggAdmission
		if test.reader {
			a = ggReader(e, p)
		} else {
			a = ggWriter(e, p)
		}
		args := []model.ObjectRef{e.orphan}
		var own model.ObjectRef
		if !test.reader {
			own = e.store(ggDataRel("orders", string(a.tx), fmt.Sprint(a.n)))
			args = append(args, own)
		}
		e.fb.clock.Advance(ggWait)
		test.plant(e, a)
		var h *fakeArmed
		if test.unavailable {
			h = e.fb.arm(fakeFault{Match: e.fb.on(fakeGet, a.dir()+"intent.pb"), Unsent: fakeNoConnection})
		}
		before := ggRegistry(t, e)

		fence, err := p.s.FenceDeletion(t.Context(), immutable.NewSlice(args))
		ggDisarm(e)
		// The registry drops a registration it closes.
		g := ggRegistration(t, e, a)
		closed := g == nil || g.GetState() == storage.RegistrationState_REGISTRATION_STATE_CLOSED
		t.Logf("TestGCReviewTerminalEvidence(%s): FenceDeletion sealed %d candidates, %v; the registration is %v (closed=%v)",
			test.name, fence.Objects.Len(), err, g.GetState(), closed)

		if msg := rcCheckErr(err, test.wantErr, test.wantType, test.perm); msg != "" {
			t.Errorf("TestGCReviewTerminalEvidence(%s): %s", test.name, msg)
		}
		if closed != test.wantClosed {
			t.Errorf("TestGCReviewTerminalEvidence(%s): the registration's closure is %v, want %v", test.name, closed, test.wantClosed)
		}
		if h != nil {
			e.fb.mu.Lock()
			matched := h.req != nil
			e.fb.mu.Unlock()
			if !matched {
				t.Errorf("TestGCReviewTerminalEvidence(%s): the registration was resolved without reading its attempt's intent", test.name)
			}
		}
		if n := len(ggDeletes(e)); n != 0 {
			t.Errorf("TestGCReviewTerminalEvidence(%s): fencing sent %d deletes", test.name, n)
		}
		if test.wantErr {
			if after := ggRegistry(t, e); len(after.GetSweeps()) != 0 || !proto.Equal(after, before) {
				t.Errorf("TestGCReviewTerminalEvidence(%s): a fence aborted by bad evidence changed the registry: %d plans", test.name, len(after.GetSweeps()))
			}
			if err == nil {
				t.Errorf("TestGCReviewTerminalEvidence(%s): sealed %v on that evidence", test.name, fence.Objects.Copy())
			}
			continue
		}
		want := []model.ObjectRef{e.orphan}
		if !test.reader && test.wantClosed {
			want = append(want, own)
		}
		if msg := ggCheckSealed(t, e, fence, want); msg != "" {
			t.Errorf("TestGCReviewTerminalEvidence(%s): %s", test.name, msg)
		}
	}
}

// TestGCReviewSection holds one request of FenceDeletion's paired section until the section's own deadline passes in
// real time while the caller's context stays live. A spent section's pointer acquisition that never left, or its
// registry read, is retryable unavailability that seals nothing, and a retry seals; a seal whose write may still apply
// stays indeterminate and keeps the pointer lease.
func TestGCReviewSection(t *testing.T) {
	// Sequential: the rows measure real section deadlines, which parallel load would stretch.

	tests := []struct {
		name string
		// op and rel name the request parked: the first of its kind after the section's lifetime gate. A stalled
		// request is parked before it is sent; otherwise it is held in flight.
		op    fakeOp
		rel   string
		stall bool
		// wantType is the error's type and perm its permanence.
		wantType errors.Type
		perm     rcPermanence
		// retry is whether nothing may still apply, so a retried fence seals.
		retry bool
	}{
		{
			name: "Error: a section spent before its pointer acquisition leaves is retryable and seals nothing",
			op:   fakeAcquire, rel: "catalog/current.pb", stall: true,
			wantType: errors.TypeTemporaryUnavailable, perm: rcRetryable, retry: true,
		},
		{
			name: "Error: a section spent reading the registry is retryable and seals nothing",
			op:   fakeGet, rel: "control/lifetimes.pb", wantType: errors.TypeTemporaryUnavailable, perm: rcRetryable, retry: true,
		},
		{
			name: "Error: a section spent while the seal's registry write is in flight is indeterminate",
			op:   fakePut, rel: "control/lifetimes.pb", wantType: errors.TypeIndeterminateCommit, perm: rcAnyPermanence,
		},
	}

	for _, test := range tests {
		e := newGGEnv(t, ggOptions{})
		p, err := ggAttach(e, func(a *catalog.NewArgs) { a.PairedSection = pcSection })
		if err != nil {
			t.Fatalf("TestGCReviewSection(%s): %v", test.name, err)
		}
		e.expire(p)
		want := ggJoin(e.v1Only, []model.ObjectRef{e.orphan})
		before := ggRegistry(t, e)
		// Match runs under the backend's lock, so gated is only touched there.
		gated := false
		acquire, op := e.fb.on(fakeAcquire, "control/lifetimes.pb"), e.fb.on(test.op, test.rel)
		held := e.fb.arm(fakeFault{Match: func(r fakeRequest) bool {
			if r.Client == p.client && acquire(r) {
				gated = true
				return false
			}
			return r.Client == p.client && gated && op(r)
		}, Stall: test.stall, Hold: !test.stall})

		start := time.Now()
		fence, err := p.s.FenceDeletion(t.Context(), immutable.NewSlice(want))
		elapsed := time.Since(start)
		if msg := rcCheckErr(err, true, test.wantType, test.perm); msg != "" {
			t.Errorf("TestGCReviewSection(%s): %s", test.name, msg)
			continue
		}
		if fence.ID != "" {
			t.Errorf("TestGCReviewSection(%s): a failed fence returned plan %s", test.name, fence.ID)
		}
		switch {
		case test.stall:
			if r := held.Stalled(); r.Op != test.op {
				t.Errorf("TestGCReviewSection(%s): stalled a %s request, want %s", test.name, r.Op, test.op)
			}
			if held.Abandoned() {
				t.Errorf("TestGCReviewSection(%s): the stalled request was sent and abandoned, want never sent", test.name)
			}
		case !held.Abandoned():
			t.Errorf("TestGCReviewSection(%s): FenceDeletion returned without abandoning the held request", test.name)
		}
		if elapsed < pcSection {
			t.Errorf("TestGCReviewSection(%s): FenceDeletion returned after %v, before its section's %v budget was spent", test.name, elapsed, pcSection)
		}
		if n := len(ggDeletes(e)); n != 0 {
			t.Errorf("TestGCReviewSection(%s): sealing sent %d deletes", test.name, n)
		}
		if o, ok := e.fb.object("catalog/current.pb"); !ok || o.Leased == test.retry {
			t.Errorf("TestGCReviewSection(%s): the pointer is leased=%v, want %v", test.name, o.Leased, !test.retry)
		}
		if !test.retry {
			continue
		}
		if after := ggRegistry(t, e); !proto.Equal(after, before) {
			t.Errorf("TestGCReviewSection(%s): a fence that sent no write changed the registry", test.name)
		}
		fence, err = p.s.FenceDeletion(t.Context(), immutable.NewSlice(want))
		if err != nil {
			t.Errorf("TestGCReviewSection(%s): retried FenceDeletion: %v", test.name, err)
			continue
		}
		if msg := ggCheckSealed(t, e, fence, want); msg != "" {
			t.Errorf("TestGCReviewSection(%s): %s", test.name, msg)
		}
	}
}
