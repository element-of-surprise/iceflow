package catalog_test

// TEST-ONLY, FIXTURE-PLANTED rows for the fence failures and context ends of ResolveTransaction and Lookup in outcome
// pin-r2 (stageC-outcome-opus/pin-r2, MANIFEST 548f8bf2). The attempt is admitted through the actual Identify, Reserve
// and Pin by 539's ocAdmit, whose helpers then plant the PREPARED status, proposal, candidate snapshot and current
// pointer that Prepare and Commit would persist. These rows qualify only the resolver over such records; once Commit
// is pinned they must be re-pointed at schedules it drives itself. They are not C acceptance.

import (
	"bytes"
	"testing"
	"time"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// rcoFaults arms faults for the next call of process p.
func rcoFaults(e *rcEnv, faults []fakeFault) []*fakeArmed {
	var out []*fakeArmed
	for _, f := range faults {
		out = append(out, e.fb.arm(f))
	}
	return out
}

// rcoUnmatched reports whether an armed fault never selected a request.
func rcoUnmatched(armed []*fakeArmed) bool {
	for _, h := range armed {
		h.svc.mu.Lock()
		matched := h.req != nil
		h.svc.mu.Unlock()
		if !matched {
			return true
		}
	}
	return false
}

// rcoClient matches process p's requests of op on rel.
func rcoClient(e *rcEnv, p rcProcess, op fakeOp, rel string) func(fakeRequest) bool {
	name := e.fb.name(rel)
	return func(r fakeRequest) bool { return r.Client == p.client && r.Op == op && r.Name == name }
}

// rcoNth matches the nth request match matches, counting from one. The fake calls a fault's Match under its lock, one
// request at a time, until it matches.
func rcoNth(match func(fakeRequest) bool, n int) func(fakeRequest) bool {
	seen := 0
	return func(r fakeRequest) bool {
		if !match(r) {
			return false
		}
		seen++
		return seen == n
	}
}

// rcoAcquires matches process p's first lease acquisition, which is its section's lifetime gate.
func rcoAcquires(p rcProcess) func(fakeRequest) bool {
	return func(r fakeRequest) bool { return r.Client == p.client && r.Op == fakeAcquire }
}

// TestRCOutcomeUnfenced resolves and looks up planted attempts whose fence cannot complete. A fence that fails or
// finds the pointer lease busy concludes nothing and writes nothing: an unpublished attempt stays unknown, Pending to
// Lookup, until a fence completes, and a publication on the authenticated ancestry still wins, whether it is found
// before the fence or by the search after its failure.
func TestRCOutcomeUnfenced(t *testing.T) {
	t.Parallel()

	committed := (*ocWriter).committedResult
	indeterminate := (*ocWriter).indeterminate
	complete := func(w *ocWriter) model.ExecutionResult { return rcoPublished(w.committedResult()) }
	pending := func(*ocWriter) model.ExecutionResult { return rcoPending() }
	uncommitted := func(*ocWriter) model.TransactionResult { return rcoUncommitted(errors.TypeTemporaryUnavailable) }
	const uncommittedAs = storage.AttemptOutcome_ATTEMPT_OUTCOME_DEFINITIVELY_UNCOMMITTED
	// unreachable fails the resolution's first read of the current pointer, after the reads an administrator's
	// lookup makes for its policy check, and its first lease acquisition.
	unreachable := func(e *rcEnv, p rcProcess, policy int) []fakeFault {
		return []fakeFault{
			{Match: rcoNth(rcoClient(e, p, fakeGet, "catalog/current.pb"), policy+1), Unsent: fakeNoConnection},
			{Match: rcoAcquires(p), Unsent: fakeNoConnection},
		}
	}
	gateless := func(_ *rcEnv, p rcProcess, _ int) []fakeFault {
		return []fakeFault{{Match: rcoAcquires(p), Unsent: fakeNoConnection}}
	}

	tests := []struct {
		name  string
		plant func(w *ocWriter)
		// faults are armed for each resolution and lookup of the faulted process, after policy reads of the current
		// pointer; all must match.
		faults func(e *rcEnv, p rcProcess, policy int) []fakeFault
		// acquires allows the faulted calls fresh lease acquisitions; none may write.
		acquires bool
		want     func(w *ocWriter) model.TransactionResult
		wantErr  bool
		// lookup is the receipt state of an administrator's lookup in both modes; replay adds the combined mode's
		// permanent UnsupportedOperation for an unexpired committed payload.
		lookup func(w *ocWriter) model.ExecutionResult
		replay bool
		// clear lets the condition that kept the fence from completing pass.
		clear func(w *ocWriter)
		// then is a later process's resolution without faults; fence allows it a fence's leases and writes and
		// requires the outcome stored, else it only reads.
		then  func(w *ocWriter) model.TransactionResult
		fence bool
	}{
		{
			name: "Success: a publication a failed search missed wins after its fence fails",
			plant: func(w *ocWriter) {
				w.prepared()
				w.publish()
				w.lapse()
			},
			faults: unreachable, acquires: true,
			want: committed, lookup: complete, replay: true,
			then: committed,
		},
		{
			name: "Error: a fence that fails leaves an unpublished lapsed attempt unknown, never uncommitted",
			plant: func(w *ocWriter) {
				w.prepared()
				w.lapse()
			},
			faults: gateless, acquires: true,
			want: indeterminate, wantErr: true, lookup: pending,
			then: uncommitted, fence: true,
		},
		{
			name: "Error: a lapsed attempt whose committer still holds the pointer lease stays unknown",
			plant: func(w *ocWriter) {
				w.prepared()
				w.lapse()
				w.hold()
			},
			acquires: true,
			want:     indeterminate, wantErr: true, lookup: pending,
			clear: func(w *ocWriter) { w.e.fb.clock.Advance(2 * time.Minute) },
			then:  uncommitted, fence: true,
		},
		{
			name: "Success: a publication wins while its committer still holds the pointer lease",
			plant: func(w *ocWriter) {
				w.prepared()
				w.publish()
				w.lapse()
				w.hold()
			},
			want: committed, lookup: complete, replay: true,
			then: committed,
		},
	}

	for _, test := range tests {
		ctx := t.Context()
		w := ocAdmit(t)
		e := w.e
		test.plant(w)
		start, planted := len(e.fb.events()), chActual(e.fb)-w.admitted
		statusRel := rtTxRel(w.tx, rcoStatus)
		before := [][]byte{rcoData(e, statusRel), rcoData(e, rcoLifetimes)}
		unchanged := func(when string) {
			for i, rel := range []string{statusRel, rcoLifetimes} {
				if !bytes.Equal(before[i], rcoData(e, rel)) {
					t.Errorf("TestRCOutcomeUnfenced(%s): %s changed %s", test.name, when, rel)
				}
			}
		}
		io := rcoIO{acquires: test.acquires}
		p := e.open()
		arm := func(when string, policy int) func() {
			if test.faults == nil {
				return func() {}
			}
			armed := rcoFaults(e, test.faults(e, p, policy))
			return func() {
				if rcoUnmatched(armed) {
					t.Errorf("TestRCOutcomeUnfenced(%s): %s left a fault unmatched", test.name, when)
				}
			}
		}

		done := arm("ResolveTransaction", 0)
		mark := len(e.fb.events())
		got, err := p.s.ResolveTransaction(ctx, w.tx)
		done()
		wantType, perm := errors.TypeUnknown, rcAnyPermanence
		if test.wantErr {
			wantType, perm = errors.TypeIndeterminateCommit, rcRetryable
		}
		if msg := rcCheckErr(err, test.wantErr, wantType, perm); msg != "" {
			t.Errorf("TestRCOutcomeUnfenced(%s): ResolveTransaction: %s", test.name, msg)
		}
		if want := test.want(w); got != want {
			t.Errorf("TestRCOutcomeUnfenced(%s): ResolveTransaction: got %+v, want %+v", test.name, got, want)
		}
		for _, msg := range rcoAudit(e, rcoSent(e, mark), rcoLeases(e, mark), io) {
			t.Errorf("TestRCOutcomeUnfenced(%s): ResolveTransaction %s", test.name, msg)
		}
		unchanged("ResolveTransaction")

		admin := newTestPrincipal()
		e.access.policy.allow(admin, "administer")
		wantReceipt := model.Receipt{Transaction: w.tx, Attempt: w.n, Principal: w.principal, State: test.lookup(w)}
		for _, only := range []bool{true, false} {
			wantErr, wantType := false, errors.TypeUnknown
			if !only && test.replay {
				wantErr, wantType = true, errors.TypeUnsupportedOperation
			}
			done := arm("Lookup", 1)
			calls, mark := len(e.access.calls()), len(e.fb.events())
			r, err := p.s.Lookup(ctx, catalog.LookupArgs{
				Credential: e.access.credential(admin), Principal: w.principal, Key: w.cmd.Key(), OutcomeOnly: only,
			})
			done()
			if msg := rcCheckErr(err, wantErr, wantType, rcPermanent); msg != "" {
				t.Errorf("TestRCOutcomeUnfenced(%s): Lookup(OutcomeOnly=%t): %s", test.name, only, msg)
			}
			if msg := rcoReceiptDiff(r, wantReceipt); msg != "" {
				t.Errorf("TestRCOutcomeUnfenced(%s): Lookup(OutcomeOnly=%t): %s", test.name, only, msg)
			}
			for _, msg := range rcoAudit(e, rcoSent(e, mark), rcoLeases(e, mark), io) {
				t.Errorf("TestRCOutcomeUnfenced(%s): Lookup(OutcomeOnly=%t) %s", test.name, only, msg)
			}
			for _, msg := range rcoLookupAudit(e.access.calls()[calls:], admin, w.principal, rcoCurrentID(w), false) {
				t.Errorf("TestRCOutcomeUnfenced(%s): Lookup(OutcomeOnly=%t) %s", test.name, only, msg)
			}
		}
		unchanged("Lookup")

		if test.clear != nil {
			test.clear(w)
		}
		q := e.open()
		mark = len(e.fb.events())
		again, err := q.s.ResolveTransaction(ctx, w.tx)
		if err != nil {
			t.Errorf("TestRCOutcomeUnfenced(%s): restarted ResolveTransaction: %v", test.name, err)
		}
		if want := test.then(w); again != want {
			t.Errorf("TestRCOutcomeUnfenced(%s): restarted ResolveTransaction: got %+v, want %+v", test.name, again, want)
		}
		then := rcoIO{}
		if test.fence {
			then = rcoIO{acquires: true, puts: []string{statusRel, rcoLifetimes}}
		}
		for _, msg := range rcoAudit(e, rcoSent(e, mark), rcoLeases(e, mark), then) {
			t.Errorf("TestRCOutcomeUnfenced(%s): restarted ResolveTransaction %s", test.name, msg)
		}
		a := ocAttempt(ocStatus(w), w.n)
		switch terminal := a.GetPhase() == storage.AttemptPhase_ATTEMPT_PHASE_TERMINAL; {
		case !test.fence:
			unchanged("restarted ResolveTransaction")
		case !terminal || a.GetOutcome() != uncommittedAs || a.GetCommitAck() != nil || a.GetFenceEvidence().GetLeaseId() == "" || a.GetResult() != nil:
			t.Errorf("TestRCOutcomeUnfenced(%s): fenced attempt %d is %v/%v with ack %v, fence evidence %v and result %v, want %v",
				test.name, w.n, a.GetPhase(), a.GetOutcome(), a.GetCommitAck(), a.GetFenceEvidence(), a.GetResult(), uncommittedAs)
		}
		for _, msg := range ocAudit(w, ocSince(e, start), planted) {
			t.Errorf("TestRCOutcomeUnfenced(%s): %s", test.name, msg)
		}
	}
}

// TestRCOutcomeCanceled resolves and looks up planted lapsed attempts for callers whose context ends. Such a caller
// keeps its context's end: a resolution returns an unknown outcome, never a conclusion, and a lookup no receipt, never
// Pending. A fence status write the
// caller abandoned may still land or be lost; either way a later process concludes the stored outcome, under fresh
// leases only when it must fence again.
func TestRCOutcomeCanceled(t *testing.T) {
	t.Parallel()

	const (
		early = iota
		landed
		lost
	)
	const uncommittedAs = storage.AttemptOutcome_ATTEMPT_OUTCOME_DEFINITIVELY_UNCOMMITTED

	tests := []struct {
		name string
		// when is when the caller's context ends: before the call, or while its fence's status write is in flight,
		// which the backend then applies late or never.
		when int
		// lookup makes the caller an administrator's outcome-only lookup rather than a resolution; a caller whose
		// context already ended also looks up in both modes.
		lookup bool
	}{
		{name: "Error: a caller whose context already ended is told nothing and changes nothing", when: early},
		{name: "Error: a caller whose context ends during its fence's status write is told nothing though the write lands", when: landed},
		{name: "Error: a caller whose context ends during its fence's status write is told nothing and the write is lost", when: lost},
		{name: "Error: a lookup whose context ends during its fence's status write returns no receipt though the write lands", when: landed, lookup: true},
		{name: "Error: a lookup whose context ends during its fence's status write returns no receipt and the write is lost", when: lost, lookup: true},
	}

	for _, test := range tests {
		w := ocAdmit(t)
		e := w.e
		w.prepared()
		w.lapse()
		start, planted := len(e.fb.events()), chActual(e.fb)-w.admitted
		statusRel := rtTxRel(w.tx, rcoStatus)
		before := [][]byte{rcoData(e, statusRel), rcoData(e, rcoLifetimes)}
		p := e.open()
		ctx, cancel := context.WithCancel(t.Context())
		admin := newTestPrincipal()
		e.access.policy.allow(admin, "administer")
		lookup := func(ctx context.Context, only bool) (model.Receipt, error) {
			return p.s.Lookup(ctx, catalog.LookupArgs{
				Credential: e.access.credential(admin), Principal: w.principal, Key: w.cmd.Key(), OutcomeOnly: only,
			})
		}
		method := "ResolveTransaction"
		if test.lookup {
			method = "Lookup(OutcomeOnly=true)"
		}

		mark := len(e.fb.events())
		var got model.TransactionResult
		var receipt model.Receipt
		var err error
		call := func() {
			if test.lookup {
				receipt, err = lookup(ctx, true)
				return
			}
			got, err = p.s.ResolveTransaction(ctx, w.tx)
		}
		switch test.when {
		case early:
			cancel()
			call()
		default:
			held := e.fb.arm(fakeFault{Match: rcoClient(e, p, fakePut, statusRel), Hold: true})
			resolving := chGo(t.Context(), func() error {
				call()
				return nil
			})
			held.InFlight()
			cancel()
			resolving.wait(t)
			if !held.Abandoned() {
				t.Errorf("TestRCOutcomeCanceled(%s): the caller waited for its status write", test.name)
			}
			if test.when == landed {
				held.Apply()
				held.Respond(fakeAnswered)
			} else {
				held.Respond(fakeDropped)
			}
		}
		cancel()
		if msg := rcCheckErr(err, true, errors.TypeCanceled, rcAnyPermanence); msg != "" {
			t.Errorf("TestRCOutcomeCanceled(%s): %s: %s", test.name, method, msg)
		}
		if !errors.Is(err, context.Canceled) {
			t.Errorf("TestRCOutcomeCanceled(%s): %s: got %v, want the context's end", test.name, method, err)
		}
		switch kind := got.Type(); {
		case test.lookup:
			if msg := rcoReceiptDiff(receipt, model.Receipt{}); msg != "" {
				t.Errorf("TestRCOutcomeCanceled(%s): %s: %s", test.name, method, msg)
			}
		case test.when != early && got != w.indeterminate():
			t.Errorf("TestRCOutcomeCanceled(%s): ResolveTransaction: got %+v, want %+v", test.name, got, w.indeterminate())
		case kind != model.TransactionResultTypeIndeterminate && kind != model.TransactionResultTypeNotSet:
			t.Errorf("TestRCOutcomeCanceled(%s): ResolveTransaction: got %+v, want no conclusion", test.name, got)
		}
		io := rcoIO{acquires: true, puts: []string{statusRel}}
		if test.when == early {
			io = rcoIO{}
		}
		for _, msg := range rcoAudit(e, rcoSent(e, mark), rcoLeases(e, mark), io) {
			t.Errorf("TestRCOutcomeCanceled(%s): %s %s", test.name, method, msg)
		}
		if test.when == early {
			for _, only := range []bool{true, false} {
				mark := len(e.fb.events())
				r, err := lookup(ctx, only)
				if err == nil || !errors.Is(err, context.Canceled) {
					t.Errorf("TestRCOutcomeCanceled(%s): Lookup(OutcomeOnly=%t): got error %v, want the context's end", test.name, only, err)
				}
				if msg := rcoReceiptDiff(r, model.Receipt{}); msg != "" {
					t.Errorf("TestRCOutcomeCanceled(%s): Lookup(OutcomeOnly=%t): %s", test.name, only, msg)
				}
				for _, msg := range rcoAudit(e, rcoSent(e, mark), rcoLeases(e, mark), rcoIO{}) {
					t.Errorf("TestRCOutcomeCanceled(%s): Lookup(OutcomeOnly=%t) %s", test.name, only, msg)
				}
			}
		}
		a := ocAttempt(ocStatus(w), w.n)
		terminal := a.GetPhase() == storage.AttemptPhase_ATTEMPT_PHASE_TERMINAL
		switch {
		case test.when == landed && (!terminal || a.GetOutcome() != uncommittedAs):
			t.Errorf("TestRCOutcomeCanceled(%s): the late status write left attempt %d %v/%v, want %v", test.name, w.n,
				a.GetPhase(), a.GetOutcome(), uncommittedAs)
		case test.when != landed && !bytes.Equal(before[0], rcoData(e, statusRel)):
			t.Errorf("TestRCOutcomeCanceled(%s): status changed though no status write landed", test.name)
		}
		if !bytes.Equal(before[1], rcoData(e, rcoLifetimes)) {
			t.Errorf("TestRCOutcomeCanceled(%s): the cancelled caller changed %s", test.name, rcoLifetimes)
		}

		// The cancelled caller's section leases, which an abandoned write may keep, expire before a later process
		// concludes: from the stored outcome when the write landed, else by fencing anew under fresh leases.
		e.fb.clock.Advance(2 * time.Minute)
		q := e.open()
		mark = len(e.fb.events())
		again, err := q.s.ResolveTransaction(t.Context(), w.tx)
		if err != nil {
			t.Errorf("TestRCOutcomeCanceled(%s): restarted ResolveTransaction: %v", test.name, err)
		}
		if want := rcoUncommitted(errors.TypeTemporaryUnavailable); again != want {
			t.Errorf("TestRCOutcomeCanceled(%s): restarted ResolveTransaction: got %+v, want %+v", test.name, again, want)
		}
		then := rcoIO{acquires: true, puts: []string{statusRel, rcoLifetimes}}
		if test.when == landed {
			then = rcoIO{}
		}
		for _, msg := range rcoAudit(e, rcoSent(e, mark), rcoLeases(e, mark), then) {
			t.Errorf("TestRCOutcomeCanceled(%s): restarted ResolveTransaction %s", test.name, msg)
		}
		if a := ocAttempt(ocStatus(w), w.n); a.GetOutcome() != uncommittedAs || a.GetFenceEvidence().GetLeaseId() == "" {
			t.Errorf("TestRCOutcomeCanceled(%s): attempt %d is %v with fence evidence %v, want %v", test.name, w.n,
				a.GetOutcome(), a.GetFenceEvidence(), uncommittedAs)
		}
		for _, msg := range ocAudit(w, ocSince(e, start), planted) {
			t.Errorf("TestRCOutcomeCanceled(%s): %s", test.name, msg)
		}
	}
}
