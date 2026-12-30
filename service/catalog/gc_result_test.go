package catalog_test

// Regressions of the r2 correction of the deletion lifecycle (S/stageC-gc-opus/candidate-r2): collecting an attempt's
// expired result payload. A completed durable read's result.pb is nominated with an old orphan; it is sealed with
// reason RESULT_EXPIRED only once its attempt's verified terminal status shows the result certainly expired and no
// live registration still protects it.

import (
	"cmp"
	"encoding/hex"
	"slices"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/gostdlib/base/values/immutable"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// ggResultGrace is the orphan grace of a process collecting results: shorter than a durable read's 60s registration.
const ggResultGrace = 10 * time.Second

// ggRead is a durable read admitted at T0 whose result payload is stored at T0.
type ggRead struct {
	*ggAdmission
	t0     time.Time
	result model.ObjectRef
}

// ggResultRead attaches a process collecting results, has it observe the head, admits a durable read through it and
// stores the read's result payload.
func ggResultRead(e *ggEnv) (rcProcess, *ggRead) {
	t := e.t
	t.Helper()
	p, err := ggAttach(e, func(a *catalog.NewArgs) { a.Retention.OrphanGrace = ggResultGrace })
	if err != nil {
		t.Fatalf("ggResultRead: %v", err)
	}
	ggObserve(t, e, p)
	a := ggReader(e, p)
	return p, &ggRead{ggAdmission: a, t0: e.fb.clock.Now(), result: e.store(a.dir() + "result.pb")}
}

// complete stores the read's status with its attempt completed now, its result the payload expiring after expires,
// as edit leaves it.
func (r *ggRead) complete(e *ggEnv, expires time.Duration, edit func(*storage.AttemptStatus)) {
	r.plant(e, storage.AttemptOutcome_ATTEMPT_OUTCOME_READ_COMPLETE, func(at *storage.AttemptStatus) {
		at.Result = &storage.AttemptResult{
			Result:    &storage.Ref{Location: r.result.Location, Sha256: hex.EncodeToString(r.result.Digest[:])},
			ExpiresAt: timestamppb.New(r.t0.Add(expires)),
		}
		at.ReadCompletion = &storage.ReadCompletion{
			RegistrationId: r.intent.GetRegistrationId(), Incarnation: r.intent.GetRegistrationIncarnation(),
			RootSnapshot: r.intent.GetBase(), RegistryRevision: ggRegistry(e.t, e).GetRevision(),
			CompletedAt: timestamppb.New(e.fb.clock.Now()),
		}
		if edit != nil {
			edit(at)
		}
	})
}

// release closes the read's registration, as its holder's release does once the read is terminal, so no resolution
// of the registration verifies the read's evidence before the result's expiry is checked.
func (r *ggRead) release(e *ggEnv) {
	t := e.t
	t.Helper()
	registry := ggRegistry(t, e)
	i := slices.IndexFunc(registry.GetRegistrations(), func(g *storage.Registration) bool {
		return g.GetId() == r.intent.GetRegistrationId()
	})
	if i < 0 {
		t.Fatalf("ggRead.release: the registry has no registration %s", r.intent.GetRegistrationId())
	}
	registry.Registrations[i].State = storage.RegistrationState_REGISTRATION_STATE_CLOSED
	registry.Revision++
	o := e.genesis.encode(t, "control/lifetimes.pb", registry, true)
	e.fb.seed(o.Rel, o.Raw)
}

// register stores a live result registration of the read's attempt, as a lookup of its result holds, until expires.
func (r *ggRead) register(e *ggEnv, expires time.Time) {
	t := e.t
	t.Helper()
	roots := e.genesis.encode(t, "control/roots/<sha256>.pb", &storage.RootsRecord{
		FormatVersion: 1, Snapshots: []*storage.SnapshotRef{e.headRef()},
	}, false)
	e.fb.seed(roots.Rel, roots.Raw)
	registry := ggRegistry(t, e)
	registry.Revision++
	registry.Registrations = append(registry.Registrations, &storage.Registration{
		Id: uuid.New().String(), Incarnation: uuid.New().String(), Kind: storage.RegistrationKind_REGISTRATION_KIND_RESULT,
		State: storage.RegistrationState_REGISTRATION_STATE_LIVE, RootSnapshot: e.headRef(), RootManifest: roots.ref(),
		ExpiresAt: timestamppb.New(expires), AbsoluteDeadline: timestamppb.New(expires),
		Attempt: &storage.RegistrationAttempt{TransactionId: string(r.tx), AttemptId: uint64(r.n)},
	})
	slices.SortFunc(registry.Registrations, func(a, b *storage.Registration) int {
		return cmp.Or(strings.Compare(a.GetId(), b.GetId()), strings.Compare(a.GetIncarnation(), b.GetIncarnation()))
	})
	o := e.genesis.encode(t, "control/lifetimes.pb", registry, true)
	e.fb.seed(o.Rel, o.Raw)
}

// ggCandidates returns the candidates sealed plan id records, by location.
func ggCandidates(t *testing.T, e *ggEnv, id string) map[string]*storage.Candidate {
	t.Helper()
	plan := &storage.SweepRecord{}
	ggDecode(t, e, "maintenance/sweeps/"+id+".pb", plan)
	list := &storage.CandidatesRecord{}
	ggDecode(t, e, e.rel(plan.GetCandidatesManifest().GetLocation()), list)
	out := map[string]*storage.Candidate{}
	for _, c := range list.GetCandidates() {
		out[c.GetObject().GetLocation()] = c
	}
	return out
}

// TestGCResultExpired fences a completed durable read's result payload with an old orphan. The payload is sealed
// only when its attempt's terminal status is verified, records exactly that payload, and shows it certainly expired
// on the section's server time, and no live registration protects it; it is then deleted at its sealed ETag. The
// read's registration is either left for the fence to resolve or already released; the payload's own expiry check
// verifies the read's evidence either way.
func TestGCResultExpired(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// incomplete leaves the read's attempt executing; otherwise it is completed with its result expiring expires
		// after T0, as edit leaves it.
		incomplete bool
		expires    time.Duration
		edit       func(e *ggEnv, r *ggRead, at *storage.AttemptStatus)
		// closed releases the read's registration after its completion.
		closed bool
		// register stores a live result registration of the attempt until T0+10min.
		register bool
		// unavailable fails the first read of the attempt's intent.
		unavailable bool
		// advance is the manual time from T0 to FenceDeletion; 2min when zero, past the read's 60s registration.
		advance time.Duration
		// nominate replaces the payload as the nominated candidate with an object stored at that name of the attempt.
		nominate   string
		wantResult bool
		wantErr    bool
		wantType   errors.Type
		perm       rcPermanence
	}{
		{
			name:    "Success: an expired result of a completed read whose registration closed is sealed and deleted",
			expires: 5 * time.Second, wantResult: true,
		},
		{
			name:    "Success: an expired result of a completed read whose registration was released is sealed and deleted",
			expires: 5 * time.Second, closed: true, wantResult: true,
		},
		{
			name:    "Success: a result that has not expired is retained",
			expires: time.Hour,
		},
		{
			name:    "Success: a result whose expiry the section's server time does not certainly pass is retained",
			expires: 2*time.Minute - 100*time.Millisecond,
		},
		{
			name:    "Success: a result under a live durable read's registration is retained",
			expires: 5 * time.Second, advance: 30 * time.Second,
		},
		{
			name:    "Success: a result a live result registration protects is retained",
			expires: 5 * time.Second, register: true,
		},
		{
			name:       "Success: a result of an attempt that is not terminal is retained",
			incomplete: true,
		},
		{
			name:    "Success: a stored payload whose digest is not the result its status records is retained",
			expires: 5 * time.Second,
			edit: func(e *ggEnv, r *ggRead, at *storage.AttemptStatus) {
				at.Result.Result.Sha256 = sha([]byte("another payload"))
			},
		},
		{
			name:    "Success: a completed read whose evidence cannot be read retains its result and seals the rest",
			expires: 5 * time.Second, unavailable: true,
		},
		{
			name:    "Error: a completed read whose result is not at its attempt's result name is corruption",
			expires: 5 * time.Second,
			edit: func(e *ggEnv, r *ggRead, at *storage.AttemptStatus) {
				at.Result.Result.Location = genesisLocation(e.genesis.Scope, r.dir()+"other.pb")
			},
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
		},
		{
			name:    "Error: a completed read whose root is not its pinned base is corruption that seals nothing",
			expires: 5 * time.Second,
			edit: func(e *ggEnv, r *ggRead, at *storage.AttemptStatus) {
				at.ReadCompletion.RootSnapshot = &storage.SnapshotRef{
					SnapshotId: e.ids[1], Location: e.snaps[1].Location, Sha256: e.snaps[1].Sha256, Sequence: 1,
				}
			},
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
		},
		{
			name:    "Success: a released read whose evidence cannot be read retains its result and seals the rest",
			expires: 5 * time.Second, closed: true, unavailable: true,
		},
		{
			name:    "Error: a released read whose result is not at its attempt's result name is corruption",
			expires: 5 * time.Second, closed: true,
			edit: func(e *ggEnv, r *ggRead, at *storage.AttemptStatus) {
				at.Result.Result.Location = genesisLocation(e.genesis.Scope, r.dir()+"other.pb")
			},
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
		},
		{
			name:    "Error: a released read whose root is not its pinned base is corruption that seals nothing",
			expires: 5 * time.Second, closed: true,
			edit: func(e *ggEnv, r *ggRead, at *storage.AttemptStatus) {
				at.ReadCompletion.RootSnapshot = &storage.SnapshotRef{
					SnapshotId: e.ids[1], Location: e.snaps[1].Location, Sha256: e.snaps[1].Sha256, Sequence: 1,
				}
			},
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
		},
		{
			name:    "Error: another record of the attempt is never a candidate",
			expires: 5 * time.Second, nominate: "proposal.pb",
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
	}

	for _, test := range tests {
		e := newGGEnv(t, ggOptions{})
		p, r := ggResultRead(e)
		if !test.incomplete {
			r.complete(e, test.expires, func(at *storage.AttemptStatus) {
				if test.edit != nil {
					test.edit(e, r, at)
				}
			})
		}
		if test.closed {
			r.release(e)
		}
		if test.register {
			r.register(e, r.t0.Add(10*time.Minute))
		}
		nominated := r.result
		if test.nominate != "" {
			nominated = e.store(r.dir() + test.nominate)
		}
		advance := cmp.Or(test.advance, 2*time.Minute)
		e.fb.clock.Advance(advance)
		if test.unavailable {
			e.fb.arm(fakeFault{Match: e.fb.on(fakeGet, r.dir()+"intent.pb"), Unsent: fakeNoConnection})
		}
		before := ggRegistry(t, e)

		fence, err := p.s.FenceDeletion(t.Context(), immutable.NewSlice([]model.ObjectRef{e.orphan, nominated}))
		ggDisarm(e)
		t.Logf("TestGCResultExpired(%s): FenceDeletion sealed %v, %v", test.name, fence.Objects.Copy(), err)
		if msg := rcCheckErr(err, test.wantErr, test.wantType, test.perm); msg != "" {
			t.Errorf("TestGCResultExpired(%s): %s", test.name, msg)
			continue
		}
		if err != nil {
			if after := ggRegistry(t, e); len(after.GetSweeps()) != 0 || !proto.Equal(after, before) {
				t.Errorf("TestGCResultExpired(%s): a refused fence changed the registry", test.name)
			}
			if !e.exists(nominated) || len(ggDeletes(e)) != 0 {
				t.Errorf("TestGCResultExpired(%s): a refused fence deleted a candidate", test.name)
			}
			continue
		}
		want := []model.ObjectRef{e.orphan}
		if test.wantResult {
			want = append(want, r.result)
		}
		if msg := ggCheckSealed(t, e, fence, want); msg != "" {
			t.Errorf("TestGCResultExpired(%s): %s", test.name, msg)
			continue
		}
		candidates := ggCandidates(t, e, fence.ID)
		if c := candidates[e.orphan.Location]; c.GetObject().GetRole() != storage.ObjectRole_OBJECT_ROLE_DATA ||
			c.GetReason() != storage.CandidateReason_CANDIDATE_REASON_UNREFERENCED {
			t.Errorf("TestGCResultExpired(%s): the orphan is sealed as %v for %v", test.name, c.GetObject().GetRole(), c.GetReason())
		}
		if test.wantResult {
			if c := candidates[r.result.Location]; c.GetObject().GetRole() != storage.ObjectRole_OBJECT_ROLE_RESULT ||
				c.GetReason() != storage.CandidateReason_CANDIDATE_REASON_RESULT_EXPIRED {
				t.Errorf("TestGCResultExpired(%s): the result is sealed as %v for %v", test.name, c.GetObject().GetRole(), c.GetReason())
			}
		}
		etags := ggEtags(t, e, want)

		q := e.open()
		list, err := q.s.SealedDeletions(t.Context())
		if err != nil || list.Len() != 1 || list.Get(0).ID != fence.ID {
			t.Errorf("TestGCResultExpired(%s): a restarted process lists %d plans, %v; want the one sealed", test.name, list.Len(), err)
			continue
		}
		if err := q.s.CompleteDeletion(t.Context(), list.Get(0)); err != nil {
			t.Errorf("TestGCResultExpired(%s): CompleteDeletion: %v", test.name, err)
			continue
		}
		if msg := ggCheckDeletes(e, etags); msg != "" {
			t.Errorf("TestGCResultExpired(%s): %s", test.name, msg)
		}
		if n := len(ggDeletes(e)); n != len(want) {
			t.Errorf("TestGCResultExpired(%s): completion sent %d deletes, want %d", test.name, n, len(want))
		}
		if e.exists(r.result) == test.wantResult {
			t.Errorf("TestGCResultExpired(%s): the result exists=%v after completion, want %v", test.name, !test.wantResult, !test.wantResult)
		}
		if ref := ggSweep(t, e, fence.ID); ref.GetState() != storage.SweepState_SWEEP_STATE_COMPLETE {
			t.Errorf("TestGCResultExpired(%s): the plan is %v, want complete", test.name, ref.GetState())
		}
	}
}

// TestGCResultFailed fences the result payload a failed attempt left. A durable read or a writer whose registration
// expired before it completed is resolved by a first fence itself, as READ_FAILED or DEFINITIVELY_UNCOMMITTED with no
// result. A second fence seals the payload only once the server certainly passed the attempt's verified terminal time
// plus the collecting process's result retention, and no live registration protects it; it is then deleted at its
// sealed ETag while the attempt's evidence stays. A terminal time before the attempt's own evidence, or missing
// evidence, is corruption that seals nothing; evidence that cannot be read now retains the payload.
func TestGCResultFailed(t *testing.T) {
	t.Parallel()

	backdate := func(e *ggEnv, a *ggAdmission, at *storage.AttemptStatus) {
		at.UpdatedAt = timestamppb.New(at.GetUpdatedAt().AsTime().Add(-time.Minute))
	}
	tests := []struct {
		name string
		// writer admits a writer instead of a durable read.
		writer bool
		// unresolved fails the first fence's first read of the attempt's intent, so it leaves the attempt unresolved.
		unresolved bool
		// edit rewrites the attempt the first fence resolved; remove deletes that record name of the attempt.
		edit   func(e *ggEnv, a *ggAdmission, at *storage.AttemptStatus)
		remove string
		// register stores a live result registration of the attempt that outlasts the second fence.
		register bool
		// unavailable fails the second fence's first read of the attempt's intent.
		unavailable bool
		// advance is the manual time from the first fence to the second; 61min when zero, past the result retention.
		advance     time.Duration
		wantOutcome storage.AttemptOutcome
		wantResult  bool
		wantErr     bool
		wantType    errors.Type
		perm        rcPermanence
	}{
		{
			name:        "Success: a failed read's result is sealed and deleted once the result retention passed",
			wantOutcome: storage.AttemptOutcome_ATTEMPT_OUTCOME_READ_FAILED, wantResult: true,
		},
		{
			name:   "Success: an uncommitted writer's result is sealed and deleted once the result retention passed",
			writer: true, wantOutcome: storage.AttemptOutcome_ATTEMPT_OUTCOME_DEFINITIVELY_UNCOMMITTED, wantResult: true,
		},
		{
			name:        "Success: a failed read's result within the result retention is retained",
			advance:     30 * time.Minute,
			wantOutcome: storage.AttemptOutcome_ATTEMPT_OUTCOME_READ_FAILED,
		},
		{
			name:   "Success: an uncommitted writer's result within the result retention is retained",
			writer: true, advance: 30 * time.Minute,
			wantOutcome: storage.AttemptOutcome_ATTEMPT_OUTCOME_DEFINITIVELY_UNCOMMITTED,
		},
		{
			name:        "Success: a failed read's result a live result registration protects is retained",
			register:    true,
			wantOutcome: storage.AttemptOutcome_ATTEMPT_OUTCOME_READ_FAILED,
		},
		{
			name:       "Success: a result of an attempt that was not resolved before the second fence is retained",
			unresolved: true, wantOutcome: storage.AttemptOutcome_ATTEMPT_OUTCOME_PENDING,
		},
		{
			name: "Success: a result of an attempt that failed admission is retained",
			edit: func(e *ggEnv, a *ggAdmission, at *storage.AttemptStatus) {
				at.Outcome, at.Execution, at.ReadStop = storage.AttemptOutcome_ATTEMPT_OUTCOME_ADMISSION_FAILED, nil, nil
			},
			wantOutcome: storage.AttemptOutcome_ATTEMPT_OUTCOME_READ_FAILED,
		},
		{
			name:        "Success: a failed read whose evidence cannot be read retains its result and seals the rest",
			unavailable: true,
			wantOutcome: storage.AttemptOutcome_ATTEMPT_OUTCOME_READ_FAILED,
		},
		{
			name: "Error: a failed read whose terminal time precedes its stop is corruption that seals nothing",
			edit: backdate, wantOutcome: storage.AttemptOutcome_ATTEMPT_OUTCOME_READ_FAILED,
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
		},
		{
			name:   "Error: an uncommitted writer whose terminal time precedes its fence is corruption that seals nothing",
			writer: true, edit: backdate, wantOutcome: storage.AttemptOutcome_ATTEMPT_OUTCOME_DEFINITIVELY_UNCOMMITTED,
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
		},
		{
			name:   "Error: a failed read whose intent is missing is corruption that seals nothing",
			remove: "intent.pb", wantOutcome: storage.AttemptOutcome_ATTEMPT_OUTCOME_READ_FAILED,
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
		},
	}

	for _, test := range tests {
		e := newGGEnv(t, ggOptions{})
		p, err := ggAttach(e, func(a *catalog.NewArgs) { a.Retention.OrphanGrace = ggResultGrace })
		if err != nil {
			t.Fatalf("TestGCResultFailed(%s): %v", test.name, err)
		}
		ggObserve(t, e, p)
		admit := ggReader
		if test.writer {
			admit = ggWriter
		}
		a := admit(e, p)
		result := e.store(a.dir() + "result.pb")

		e.fb.clock.Advance(5 * time.Minute)
		if test.unresolved {
			e.fb.arm(fakeFault{Match: e.fb.on(fakeGet, a.dir()+"intent.pb"), Unsent: fakeNoConnection})
		}
		_, err = p.s.FenceDeletion(t.Context(), immutable.NewSlice([]model.ObjectRef{e.orphan}))
		ggDisarm(e)
		if err != nil {
			t.Errorf("TestGCResultFailed(%s): the first FenceDeletion: %v", test.name, err)
			continue
		}
		st := &storage.StatusRecord{}
		ggDecode(t, e, rtTxRel(a.tx, "status.pb"), st)
		at := ggAttemptOf(st, a.n)
		if at.GetOutcome() != test.wantOutcome || at.GetResult() != nil {
			t.Errorf("TestGCResultFailed(%s): the first fence left the attempt %v with result %v, want %v with none", test.name, at.GetOutcome(), at.GetResult(), test.wantOutcome)
			continue
		}
		if test.edit != nil {
			test.edit(e, a, at)
			st.Revision++
			o := e.genesis.encode(t, rtTxRel(a.tx, "status.pb"), st, true)
			e.fb.seed(o.Rel, o.Raw)
		}
		if test.remove != "" {
			e.fb.remove(a.dir() + test.remove)
		}
		orphan := e.store(ggDataRel("orders", sha([]byte(uuid.New().String())), "1"))
		if test.register {
			(&ggRead{ggAdmission: a}).register(e, e.fb.clock.Now().Add(3*time.Hour))
		}
		e.fb.clock.Advance(cmp.Or(test.advance, time.Hour+time.Minute))
		var evidence *fakeArmed
		if test.unavailable {
			evidence = e.fb.arm(fakeFault{Match: e.fb.on(fakeGet, a.dir()+"intent.pb"), Unsent: fakeNoConnection})
		}
		before := ggRegistry(t, e)

		fence, err := p.s.FenceDeletion(t.Context(), immutable.NewSlice([]model.ObjectRef{orphan, result}))
		ggDisarm(e)
		if evidence != nil {
			e.fb.mu.Lock()
			read := evidence.req != nil
			e.fb.mu.Unlock()
			if !read {
				t.Errorf("TestGCResultFailed(%s): the fence never read the attempt's evidence", test.name)
			}
		}
		if msg := rcCheckErr(err, test.wantErr, test.wantType, test.perm); msg != "" {
			t.Errorf("TestGCResultFailed(%s): %s", test.name, msg)
			continue
		}
		if err != nil {
			if after := ggRegistry(t, e); !proto.Equal(after, before) {
				t.Errorf("TestGCResultFailed(%s): a refused fence changed the registry", test.name)
			}
			if !e.exists(result) || !e.exists(orphan) || len(ggDeletes(e)) != 0 {
				t.Errorf("TestGCResultFailed(%s): a refused fence deleted a candidate", test.name)
			}
			continue
		}
		want := []model.ObjectRef{orphan}
		if test.wantResult {
			want = append(want, result)
		}
		if msg := ggCheckSealed(t, e, fence, want); msg != "" {
			t.Errorf("TestGCResultFailed(%s): %s", test.name, msg)
			continue
		}
		if c := ggCandidates(t, e, fence.ID)[result.Location]; test.wantResult && (c.GetObject().GetRole() != storage.ObjectRole_OBJECT_ROLE_RESULT ||
			c.GetReason() != storage.CandidateReason_CANDIDATE_REASON_RESULT_EXPIRED) {
			t.Errorf("TestGCResultFailed(%s): the result is sealed as %v for %v", test.name, c.GetObject().GetRole(), c.GetReason())
		}
		etags := ggEtags(t, e, want)
		if err := p.s.CompleteDeletion(t.Context(), fence); err != nil {
			t.Errorf("TestGCResultFailed(%s): CompleteDeletion: %v", test.name, err)
			continue
		}
		if msg := ggCheckDeletes(e, etags); msg != "" {
			t.Errorf("TestGCResultFailed(%s): %s", test.name, msg)
		}
		if n := len(ggDeletes(e)); n != len(want) {
			t.Errorf("TestGCResultFailed(%s): completion sent %d deletes, want %d", test.name, n, len(want))
		}
		if e.exists(result) == test.wantResult {
			t.Errorf("TestGCResultFailed(%s): the result exists=%v after completion, want %v", test.name, !test.wantResult, !test.wantResult)
		}
		for _, rel := range []string{rtTxRel(a.tx, "identity.pb"), rtTxRel(a.tx, "status.pb"), a.dir() + "intent.pb"} {
			if _, ok := e.fb.object(rel); !ok {
				t.Errorf("TestGCResultFailed(%s): collecting the result removed the attempt's evidence %s", test.name, rel)
			}
		}
	}
}

// TestGCResultConflicted fences the result payload of a writer attempt fenced CONFLICTED behind a competing
// publication. FIXTURE-PLANTED: the attempt's PREPARED status and capability, its proposal, result and candidate
// snapshot, and the other transaction's child of its base are planted by ocAdmit, prepared and other as Prepare and
// another committer would leave them; ResolveTransaction then decides the outcome natively from them, and the stored
// CONFLICTED status, its fresh-lease fence evidence and two-snapshot ancestry, and its missing result are checked
// before any fence. A process collecting results seals the payload only once the server certainly passed the
// attempt's terminal time plus its result retention; it is then deleted at its sealed ETag while the evidence stays.
func TestGCResultConflicted(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// advance is the manual time from the resolution to the fence.
		advance    time.Duration
		wantResult bool
	}{
		{
			name:    "Success: a conflicted writer's result is sealed and deleted once the result retention passed",
			advance: time.Hour + time.Minute, wantResult: true,
		},
		{
			name:    "Success: a conflicted writer's result within the result retention is retained",
			advance: 30 * time.Minute,
		},
	}

	for _, test := range tests {
		w := ocAdmit(t)
		w.prepared()
		w.other(w.intent.GetBase())
		w.lapse()
		got, err := w.p.s.ResolveTransaction(t.Context(), w.tx)
		if err != nil {
			t.Errorf("TestGCResultConflicted(%s): ResolveTransaction: %v", test.name, err)
			continue
		}
		var conflicted model.TransactionResult
		conflicted.SetConflicted(model.Conflicted{Current: ocCurrentID(w)})
		if got != conflicted {
			t.Errorf("TestGCResultConflicted(%s): resolved %+v, want %+v", test.name, got, conflicted)
			continue
		}
		if msg := ocFencedAs(storage.AttemptOutcome_ATTEMPT_OUTCOME_CONFLICTED)(w); msg != "" {
			t.Errorf("TestGCResultConflicted(%s): %s", test.name, msg)
			continue
		}
		at := ocAttempt(ocStatus(w), w.n)
		evidence := at.GetFenceEvidence()
		if at.GetResult() != nil || len(evidence.GetAncestry()) != 2 || at.GetUpdatedAt().AsTime().Before(evidence.GetObservedAt().AsTime()) {
			t.Errorf("TestGCResultConflicted(%s): the resolution stored result %v, %d ancestry links, updated %v observed %v; want no result, 2 links, updated no earlier",
				test.name, at.GetResult(), len(evidence.GetAncestry()), at.GetUpdatedAt().AsTime(), evidence.GetObservedAt().AsTime())
			continue
		}

		e := &ggEnv{rcEnv: w.e}
		p, err := ggAttach(e, func(a *catalog.NewArgs) { a.Retention.OrphanGrace = ggResultGrace })
		if err != nil {
			t.Fatalf("TestGCResultConflicted(%s): %v", test.name, err)
		}
		result := rcRef(t, w.result)
		orphan := e.store(ggDataRel("orders", sha([]byte(uuid.New().String())), "1"))
		e.fb.clock.Advance(test.advance)

		fence, err := p.s.FenceDeletion(t.Context(), immutable.NewSlice([]model.ObjectRef{orphan, result}))
		if err != nil {
			t.Errorf("TestGCResultConflicted(%s): FenceDeletion: %v", test.name, err)
			continue
		}
		want := []model.ObjectRef{orphan}
		if test.wantResult {
			want = append(want, result)
		}
		if msg := ggCheckSealed(t, e, fence, want); msg != "" {
			t.Errorf("TestGCResultConflicted(%s): %s", test.name, msg)
			continue
		}
		if c := ggCandidates(t, e, fence.ID)[result.Location]; test.wantResult && (c.GetObject().GetRole() != storage.ObjectRole_OBJECT_ROLE_RESULT ||
			c.GetReason() != storage.CandidateReason_CANDIDATE_REASON_RESULT_EXPIRED) {
			t.Errorf("TestGCResultConflicted(%s): the result is sealed as %v for %v", test.name, c.GetObject().GetRole(), c.GetReason())
		}
		etags := ggEtags(t, e, want)
		if err := p.s.CompleteDeletion(t.Context(), fence); err != nil {
			t.Errorf("TestGCResultConflicted(%s): CompleteDeletion: %v", test.name, err)
			continue
		}
		if msg := ggCheckDeletes(e, etags); msg != "" {
			t.Errorf("TestGCResultConflicted(%s): %s", test.name, msg)
		}
		if n := len(ggDeletes(e)); n != len(want) {
			t.Errorf("TestGCResultConflicted(%s): completion sent %d deletes, want %d", test.name, n, len(want))
		}
		if e.exists(result) == test.wantResult {
			t.Errorf("TestGCResultConflicted(%s): the result exists=%v after completion, want %v", test.name, !test.wantResult, !test.wantResult)
		}
		for _, rel := range []string{rtTxRel(w.tx, "identity.pb"), rtTxRel(w.tx, "status.pb"), w.attemptDir() + "intent.pb", w.proposal.Rel} {
			if _, ok := e.fb.object(rel); !ok {
				t.Errorf("TestGCResultConflicted(%s): collecting the result removed the attempt's evidence %s", test.name, rel)
			}
		}
	}
}

// TestGCResultForged has a writer with access to storage rebind a sealed plan holding an expired result and an
// orphan to candidates whose reason their names do not give. Listing and completing the plan fail closed and delete
// nothing.
func TestGCResultForged(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// forge rewrites the candidate of the result payload or of the orphan.
		forge func(c *storage.Candidate, result, orphan string)
	}{
		{
			name: "Error: a result sealed as unreferenced",
			forge: func(c *storage.Candidate, result, _ string) {
				if c.GetObject().GetLocation() == result {
					c.Reason = storage.CandidateReason_CANDIDATE_REASON_UNREFERENCED
				}
			},
		},
		{
			name: "Error: a table object sealed as an expired result",
			forge: func(c *storage.Candidate, _, orphan string) {
				if c.GetObject().GetLocation() == orphan {
					c.Object.Role, c.Reason = storage.ObjectRole_OBJECT_ROLE_RESULT, storage.CandidateReason_CANDIDATE_REASON_RESULT_EXPIRED
				}
			},
		},
	}

	for _, test := range tests {
		e := newGGEnv(t, ggOptions{})
		p, r := ggResultRead(e)
		r.complete(e, 5*time.Second, nil)
		e.fb.clock.Advance(2 * time.Minute)
		fence, err := p.s.FenceDeletion(t.Context(), immutable.NewSlice([]model.ObjectRef{e.orphan, r.result}))
		if err != nil {
			t.Errorf("TestGCResultForged(%s): FenceDeletion: %v", test.name, err)
			continue
		}
		ggForge(e, fence.ID, func(c *storage.Candidate) { test.forge(c, r.result.Location, e.orphan.Location) })

		q := e.open()
		_, err = q.s.SealedDeletions(t.Context())
		if msg := rcCheckErr(err, true, errors.TypeCorruptMetadata, rcPermanent); msg != "" {
			t.Errorf("TestGCResultForged(%s): SealedDeletions: %s", test.name, msg)
		}
		err = q.s.CompleteDeletion(t.Context(), fence)
		if msg := rcCheckErr(err, true, errors.TypeCorruptMetadata, rcPermanent); msg != "" {
			t.Errorf("TestGCResultForged(%s): CompleteDeletion: %s", test.name, msg)
		}
		if n := len(ggDeletes(e)); n != 0 || !e.exists(r.result) || !e.exists(e.orphan) {
			t.Errorf("TestGCResultForged(%s): a forged plan sent %d deletes", test.name, n)
		}
	}
}
