package catalog_test

// Regressions of the r2 correction of the deletion lifecycle (S/stageC-gc-opus/candidate-r2): the garbage collection
// worker lease is renewed, with a fresh successful renewal before each destructive dispatch, so a completion whose
// individual Delete responses each fit one lease progresses however their latencies vary, within the caller's own
// budget. Every renewal and Delete is bounded by the lease's proved span, but derives from the caller's context, not
// from the context of the lease's first span.

import (
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/gostdlib/base/values/immutable"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// ggVaried are Delete response latencies of which no past one predicts the next: after the first, the remaining
// lease exceeds half of it, and the second then outlasts that remainder. Each fits one lease.
var ggVaried = []time.Duration{5 * time.Second, 56 * time.Second, 5 * time.Second}

// ggServeCosts answers each held Delete the call sends costs[i] after it was sent, in order, until the call returns
// without sending the next. It returns the backend's status of each answered Delete.
func ggServeCosts(t *testing.T, e *ggEnv, holds []*fakeArmed, costs []time.Duration, ended func() bool) []int {
	t.Helper()
	var out []int
	for i, h := range holds {
		if !ggSent(t, e, h, ended) {
			break
		}
		e.fb.clock.Advance(costs[i])
		out = append(out, h.Apply().Status)
		h.Respond(fakeAnswered)
	}
	return out
}

// ggRenewals checks the renewals and Deletes client sent: every renewal is of the worker lease, never of the
// lifetime gate or the pointer lease, and every Delete was sent after a renewal sent after the previous Delete.
func ggRenewals(e *ggEnv, client string) string {
	var prev fakeOp
	for _, ev := range e.fb.journal(fakeSent, func(r fakeRequest) bool {
		return r.Client == client && (r.Op == fakeDelete || r.Op == fakeRenew)
	}) {
		switch r := ev.Request; {
		case r.Op == fakeRenew && r.Name != e.fb.base+ggGCLease:
			return "renewed " + r.Name + ", which is not the worker lease"
		case r.Op == fakeDelete && prev != fakeRenew:
			return "sent Delete " + r.Name + " without a fresh renewal of the worker lease after the previous Delete"
		}
		prev = ev.Request.Op
	}
	return ""
}

// TestGCWorkerRenewal completes plans of three candidates whose Delete responses, of present and absent candidates
// alike, take the same varied latencies in every call. A call with enough caller budget completes; a call whose
// caller stops, whose response outlasts the worker lease, or whose renewal fails or arrives at the previous
// rate-adjusted lease stop stops dispatching, and leaves the
// plan sealed for a restarted process with enough budget to complete at the same latencies.
func TestGCWorkerRenewal(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// costs are the manual times each Delete response of the first call takes, by candidate.
		costs []time.Duration
		// stop ends the first call's caller budget while its Delete stop is in flight, after the backend applied
		// it; -1 never.
		stop int
		// refuse fails the first call's renewal after Delete refuse was sent, before it leaves; -1 never.
		refuse    int
		lateRenew bool // Hold the first post-Delete renewal's answer until the earlier certain stop.
		wantErr   bool
		// wantTypes are the acceptable error types; any when empty. A delete abandoned in flight has an unknown
		// outcome, so a stopped call may report it indeterminate instead of canceled.
		wantTypes []errors.Type
		perm      rcPermanence
		// sent is the number of deletes the first call sends.
		sent int
	}{
		{
			name:  "Success: one call completes deletes whose varied latencies each fit one worker lease",
			costs: ggVaried, stop: -1, refuse: -1, sent: 3,
		},
		{
			name:  "Error: a caller that stops during the longest delete leaves the plan for a restart at the same latencies",
			costs: ggVaried, stop: 1, refuse: -1, sent: 2,
			wantErr: true, wantTypes: []errors.Type{errors.TypeCanceled, errors.TypeIndeterminateCommit}, perm: rcAnyPermanence,
		},
		{
			name:  "Error: a response that outlasts the worker lease stops dispatch without renewing the spent lease",
			costs: []time.Duration{61 * time.Second, 5 * time.Second, 5 * time.Second}, stop: -1, refuse: -1, sent: 1,
			wantErr: true, wantTypes: []errors.Type{errors.TypeTemporaryUnavailable}, perm: rcRetryable,
		},
		{
			name:  "Error: a renewal that fails stops dispatch",
			costs: ggVaried, stop: -1, refuse: 0, sent: 1,
			wantErr: true, wantTypes: []errors.Type{errors.TypeTemporaryUnavailable}, perm: rcRetryable,
		},
		{
			name:  "Error: a successful renewal answered at the earlier lease stop permits no further Delete",
			costs: ggVaried, stop: -1, refuse: -1, lateRenew: true, sent: 1,
			wantErr: true, wantTypes: []errors.Type{errors.TypeTemporaryUnavailable}, perm: rcRetryable,
		},
	}

	for _, test := range tests {
		e, p, want := ggOrphans(t, 3)
		fence, err := p.s.FenceDeletion(t.Context(), immutable.NewSlice(want))
		if err != nil {
			t.Errorf("TestGCWorkerRenewal(%s): FenceDeletion: %v", test.name, err)
			continue
		}
		etags := ggEtags(t, e, want)
		before := ggSentBy(e, p.client, fakeRenew)

		// A real hour is the budget of a caller that waits as long as completion takes; the manual clock never
		// moves a real deadline.
		ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
		holds := ggHolds(e, want)
		ended, wait := ggStart(t, e, ctx, p, fence)
		var statuses []int
		var spent []int // the worker renewals sent when each answered Delete was answered
		for i, h := range holds {
			if !ggSent(t, e, h, ended) {
				break
			}
			e.fb.clock.Advance(test.costs[i])
			statuses = append(statuses, h.Apply().Status)
			if i == test.stop {
				cancel()
				break
			}
			if i == test.refuse {
				e.fb.arm(fakeFault{Match: e.fb.on(fakeRenew, ggGCLease), Unsent: fakeNoConnection})
			}
			spent = append(spent, ggSentBy(e, p.client, fakeRenew))
			if i == 0 && test.lateRenew {
				r := e.fb.arm(fakeFault{Match: e.fb.on(fakeRenew, ggGCLease), Hold: true})
				h.Respond(fakeAnswered)
				r.InFlight()
				r.Apply()
				e.fb.clock.Advance(ggGCLeaseSpan - test.costs[0])
				r.Respond(fakeAnswered)
			} else {
				h.Respond(fakeAnswered)
			}
		}
		err = wait()
		cancel()
		ggDisarm(e)
		deletes, renewals := ggSentBy(e, p.client, fakeDelete), ggSentBy(e, p.client, fakeRenew)
		t.Logf("TestGCWorkerRenewal(%s): the first call sent %d deletes answered %v and %d renewals, and returned %v",
			test.name, deletes, statuses, renewals-before, err)

		if msg := rcCheckErr(err, test.wantErr, errors.TypeUnknown, test.perm); msg != "" {
			t.Errorf("TestGCWorkerRenewal(%s): %s", test.name, msg)
		}
		if got := errors.Type(errors.Details(err).GetKind()); err != nil && len(test.wantTypes) != 0 && !slices.Contains(test.wantTypes, got) {
			t.Errorf("TestGCWorkerRenewal(%s): got error type %v, want one of %v: %v", test.name, got, test.wantTypes, err)
		}
		if deletes != test.sent {
			t.Errorf("TestGCWorkerRenewal(%s): the first call sent %d deletes, want %d", test.name, deletes, test.sent)
		}
		if msg := ggRenewals(e, p.client); msg != "" {
			t.Errorf("TestGCWorkerRenewal(%s): the first call %s", test.name, msg)
		}
		if test.costs[0] > ggGCLeaseSpan && len(spent) != 0 && renewals != spent[0] {
			t.Errorf("TestGCWorkerRenewal(%s): the first call sent %d renewals after a response outlasted its lease", test.name, renewals-spent[0])
		}
		if msg := ggCheckDeletes(e, etags); msg != "" {
			t.Errorf("TestGCWorkerRenewal(%s): %s", test.name, msg)
		}

		if test.wantErr {
			if ref := ggSweep(t, e, fence.ID); ref.GetState() != storage.SweepState_SWEEP_STATE_SEALED {
				t.Errorf("TestGCWorkerRenewal(%s): the stopped plan is %v, want sealed", test.name, ref.GetState())
			}
			gone := make([]bool, len(want))
			for i, o := range want {
				gone[i] = !e.exists(o)
			}
			q := e.open()
			list, err := q.s.SealedDeletions(t.Context())
			if err != nil || list.Len() != 1 || list.Get(0).ID != fence.ID {
				t.Errorf("TestGCWorkerRenewal(%s): a restarted process lists %d plans, %v; want the one sealed", test.name, list.Len(), err)
				continue
			}
			rctx, rcancel := context.WithTimeout(t.Context(), time.Hour)
			holds := ggHolds(e, want)
			ended, wait := ggStart(t, e, rctx, q, list.Get(0))
			statuses := ggServeCosts(t, e, holds, ggVaried, ended)
			err = wait()
			rcancel()
			ggDisarm(e)
			if err != nil {
				t.Errorf("TestGCWorkerRenewal(%s): the restarted process's CompleteDeletion with enough budget: %v (answers %v)", test.name, err, statuses)
			}
			if len(statuses) != len(want) {
				t.Errorf("TestGCWorkerRenewal(%s): the restarted process answered %d deletes %v, want %d", test.name, len(statuses), statuses, len(want))
			}
			for i, status := range statuses {
				if absent := status == http.StatusNotFound; absent != gone[i] {
					t.Errorf("TestGCWorkerRenewal(%s): resumed delete %d was answered %d, but the candidate was absent=%v", test.name, i, status, gone[i])
				}
			}
			if msg := ggRenewals(e, q.client); msg != "" {
				t.Errorf("TestGCWorkerRenewal(%s): the restarted call %s", test.name, msg)
			}
		}

		for _, o := range want {
			if e.exists(o) {
				t.Errorf("TestGCWorkerRenewal(%s): %s survived", test.name, o.Location)
			}
		}
		if ref := ggSweep(t, e, fence.ID); ref.GetState() != storage.SweepState_SWEEP_STATE_COMPLETE {
			t.Errorf("TestGCWorkerRenewal(%s): the plan is %v, want complete", test.name, ref.GetState())
		}
		if n := ggSentBy(e, p.client, fakeDelete); n != deletes {
			t.Errorf("TestGCWorkerRenewal(%s): the first process sent %d deletes after its call returned", test.name, n-deletes)
		}
		if n := ggSentBy(e, p.client, fakeRenew); n != renewals {
			t.Errorf("TestGCWorkerRenewal(%s): the first process sent %d renewals after its call returned", test.name, n-renewals)
		}
	}
}

// ggGCLeaseSpan is the worker lease's certain local span under the rc clock policy's rate error.
const ggGCLeaseSpan = 60*time.Second - 60*time.Millisecond

// ggAbandoned reports whether h, sent, is abandoned by its caller within limit of real time.
func ggAbandoned(t *testing.T, e *ggEnv, h *fakeArmed, limit time.Duration) bool {
	ctx, cancel := context.WithTimeout(t.Context(), limit)
	defer cancel()
	return e.fb.await(ctx, func() bool { return h.abandoned }) == nil
}

// TestGCWorkerDeadline completes plans in which one worker lease request's response takes 58s of manual time,
// leaving about two seconds of the span it proves. The manual clock does not move real deadlines, so each row holds
// the request after it for seconds of real time to check the real context that bounds it:
//   - after a slow acquisition, a Delete runs under a fresh renewal's span derived from the caller's context, not
//     under the context of the lease's first span, which would end while the Delete is in flight;
//   - after a slow renewal, the Delete it authorizes is bounded by that renewal's short span, and is abandoned when
//     the span ends, although the caller's own context does not end;
//   - after a slow last Delete, recording the plan complete runs under a fresh renewal's span, not the last Delete's.
func TestGCWorkerDeadline(t *testing.T) {
	t.Parallel()

	const slow = 58 * time.Second
	tests := []struct {
		name string
		// acquire and renew hold the worker lease's acquisition and its first renewal for slow manual time.
		acquire, renew bool
		// last holds the last Delete for slow manual time, and holds the lifetime gate's acquisition that records the
		// plan complete for 3s of real time.
		last bool
		// abandon wants the first Delete abandoned in flight; such a call stops without completing.
		abandon bool
	}{
		{
			name:    "Success: a delete after a slow acquisition runs under a renewal from the caller's context",
			acquire: true,
		},
		{
			name:  "Error: a delete authorized by a slow renewal is abandoned when that renewal's span ends",
			renew: true, abandon: true,
		},
		{
			name: "Success: recording completion after a slow last delete runs under a fresh renewal",
			last: true,
		},
	}

	for _, test := range tests {
		e, p, want := ggOrphans(t, 3)
		fence, err := p.s.FenceDeletion(t.Context(), immutable.NewSlice(want))
		if err != nil {
			t.Errorf("TestGCWorkerDeadline(%s): FenceDeletion: %v", test.name, err)
			continue
		}

		// A real hour is the budget of a caller that waits as long as completion takes.
		ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
		var lease *fakeArmed
		switch {
		case test.acquire:
			lease = e.fb.arm(fakeFault{Match: e.fb.on(fakeAcquire, ggGCLease), Hold: true})
		case test.renew:
			lease = e.fb.arm(fakeFault{Match: e.fb.on(fakeRenew, ggGCLease), Hold: true})
		}
		holds := ggHolds(e, want)
		ended, wait := ggStart(t, e, ctx, p, fence)
		if lease != nil {
			lease.InFlight()
			e.fb.clock.Advance(slow)
			lease.Apply()
			lease.Respond(fakeAnswered)
		}
		if !ggSent(t, e, holds[0], ended) {
			cancel()
			t.Fatalf("TestGCWorkerDeadline(%s): the call returned %v without deleting", test.name, wait())
		}
		// A span that ends in real time ends about 1.94s after the response that proved it. An abandonment the row
		// does not expect must not happen within 3s; one it expects must happen within 10s, long before the caller's
		// own context ends.
		limit := 3 * time.Second
		if test.abandon {
			limit = 10 * time.Second
		}
		abandoned := ggAbandoned(t, e, holds[0], limit)
		var statuses []int
		var gate *fakeArmed
		gateAbandoned := false
		switch {
		case abandoned:
		case test.abandon:
			cancel()
		default:
			statuses = append(statuses, holds[0].Apply().Status)
			holds[0].Respond(fakeAnswered)
			statuses = append(statuses, ggServeCosts(t, e, holds[1:2], ggVaried[1:2], ended)...)
			if !test.last {
				statuses = append(statuses, ggServeCosts(t, e, holds[2:], ggVaried[2:], ended)...)
				break
			}
			if !ggSent(t, e, holds[2], ended) {
				break
			}
			// Armed while the last Delete is in flight, the hold matches the acquisition that records completion.
			gate = e.fb.arm(fakeFault{Match: e.fb.on(fakeAcquire, "control/lifetimes.pb"), Hold: true})
			e.fb.clock.Advance(slow)
			statuses = append(statuses, holds[2].Apply().Status)
			holds[2].Respond(fakeAnswered)
			gate.InFlight()
			if gateAbandoned = ggAbandoned(t, e, gate, 3*time.Second); !gateAbandoned {
				gate.Apply()
				gate.Respond(fakeAnswered)
			}
		}
		err = wait()
		cancel()
		ggDisarm(e)
		deletes := ggSentBy(e, p.client, fakeDelete)
		t.Logf("TestGCWorkerDeadline(%s): the first delete was abandoned=%v; the rest were answered %v; recording completion was abandoned=%v; the call sent %d deletes and returned %v",
			test.name, abandoned, statuses, gateAbandoned, deletes, err)

		if abandoned != test.abandon {
			t.Errorf("TestGCWorkerDeadline(%s): the first delete was abandoned=%v in real time, want %v", test.name, abandoned, test.abandon)
		}
		if gateAbandoned {
			t.Errorf("TestGCWorkerDeadline(%s): recording completion was abandoned when the last delete's span ended in real time", test.name)
		}
		if msg := ggRenewals(e, p.client); msg != "" {
			t.Errorf("TestGCWorkerDeadline(%s): the call %s", test.name, msg)
		}
		if test.abandon {
			// A Delete abandoned in flight has an unknown outcome, so the stop may report it indeterminate rather than
			// as the spent lease's unavailability; either is retryable, as the sealed plan resolves it.
			if msg := rcCheckErr(err, true, errors.TypeUnknown, rcRetryable); msg != "" {
				t.Errorf("TestGCWorkerDeadline(%s): %s", test.name, msg)
			}
			got := errors.Type(errors.Details(err).GetKind())
			if want := []errors.Type{errors.TypeTemporaryUnavailable, errors.TypeIndeterminateCommit}; err != nil && !slices.Contains(want, got) {
				t.Errorf("TestGCWorkerDeadline(%s): got error type %v, want one of %v: %v", test.name, got, want, err)
			}
			if deletes != 1 {
				t.Errorf("TestGCWorkerDeadline(%s): the call sent %d deletes, want 1", test.name, deletes)
			}
			if ref := ggSweep(t, e, fence.ID); ref.GetState() != storage.SweepState_SWEEP_STATE_SEALED {
				t.Errorf("TestGCWorkerDeadline(%s): the stopped plan is %v, want sealed", test.name, ref.GetState())
			}
			continue
		}
		if err != nil {
			t.Errorf("TestGCWorkerDeadline(%s): CompleteDeletion: %v", test.name, err)
		}
		if test.last && gate == nil {
			t.Errorf("TestGCWorkerDeadline(%s): the call returned before recording completion", test.name)
		}
		if ref := ggSweep(t, e, fence.ID); ref.GetState() != storage.SweepState_SWEEP_STATE_COMPLETE {
			t.Errorf("TestGCWorkerDeadline(%s): the plan is %v, want complete", test.name, ref.GetState())
		}
	}
}
