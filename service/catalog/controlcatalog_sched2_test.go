package catalog_test

import (
	"crypto/sha256"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// TestCHCatalogBlockedRefresh is required schedule 4 through catalog methods. The scope's observation is stale and a
// first process's Identify is blocked in its listing. A second process must list for itself: its own listing admits
// its growth, or, when that listing fails, nothing is admitted on the stale cut, by its Identify or by a direct write.
// The first listing, once it goes on, never replaces the second's newer cut; ended by its context, it installs nothing.
func TestCHCatalogBlockedRefresh(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// failSecond fails the second process's own listing before it is sent.
		failSecond bool
		// cancelFirst ends the first process's context while its listing is blocked, instead of letting it go on.
		cancelFirst bool
	}{
		{name: "Success: a second process lists for itself while the first's listing is blocked, which never replaces its cut"},
		{name: "Error: a second process whose own listing fails admits nothing on the stale cut", failSecond: true},
		{name: "Error: a blocked listing whose context ends installs nothing", cancelFirst: true},
		{name: "Error: a blocked listing whose context ends installs nothing on the stale cut", failSecond: true, cancelFirst: true},
	}

	for _, test := range tests {
		e := newRCEnv(t, rcOptions{})
		p1 := e.open()
		e.bootstrap(p1)
		p2 := e.open()
		sent := func(p rcProcess) int {
			return len(e.fb.journal(fakeSent, func(r fakeRequest) bool { return r.Op == fakePut && r.Client == p.client }))
		}
		// puts counts p's Puts after the bootstrap.
		base1, base2 := sent(p1), sent(p2)
		puts := func(p rcProcess) int {
			if p.client == p1.client {
				return sent(p) - base1
			}
			return sent(p) - base2
		}
		principal1, cmd1 := chCatalogCommand(t, e, false)
		principal2, cmd2 := chCatalogCommand(t, e, false)
		// The observation goes stale: no growth is admitted without a new listing.
		e.fb.clock.Advance(e.control.policy.CutTTL + time.Second)
		admitted := e.fb.clock.Now()
		stale := e.control.state()

		blocked := e.fb.arm(fakeFault{Match: func(r fakeRequest) bool { return r.Op == fakeList && r.Client == p1.client }, Stall: true})
		if test.failSecond {
			e.fb.arm(fakeFault{Match: func(r fakeRequest) bool { return r.Op == fakeList && r.Client == p2.client }, Unsent: fakeNoConnection})
		}
		ctx, cancel := context.WithCancel(t.Context())
		args1 := chCatalogIdentityArgs(e, principal1, cmd1, admitted)
		call := chGo(t.Context(), func() error {
			_, err := p1.s.Identify(ctx, args1)
			return err
		})
		blocked.Stalled()
		if got := e.control.state(); got.Refreshes != stale.Refreshes+1 || got.Cut != stale.Cut {
			t.Errorf("TestCHCatalogBlockedRefresh(%s): the blocked listing is not the first process's Refresh: %+v, before %+v", test.name, got, stale)
		}

		_, err := p2.s.Identify(t.Context(), chCatalogIdentityArgs(e, principal2, cmd2, admitted))
		second := e.control.state()
		if test.failSecond {
			if msg := rcCheckErr(err, true, errors.TypeTemporaryUnavailable, rcRetryable); msg != "" {
				t.Errorf("TestCHCatalogBlockedRefresh(%s): second Identify: %s", test.name, msg)
			}
			if got := puts(p2); got != 0 {
				t.Errorf("TestCHCatalogBlockedRefresh(%s): the second process sent %d Puts on the stale cut", test.name, got)
			}
			if second.Cut != stale.Cut {
				t.Errorf("TestCHCatalogBlockedRefresh(%s): the failed listing installed %+v", test.name, second.Cut)
			}
			const rel = "control/roots/stale.pb"
			c := chCatalogClient(t, e.control)
			_, werr := c.Write(t.Context(), chW(catalog.ControlWork{}, catalog.ControlNewGrowth, nil, chEnv{fb: e.fb, d: e.control}.create(rel, []byte{1})))
			if msg := rcCheckErr(werr, true, errors.TypeTemporaryUnavailable, rcRetryable); msg != "" {
				t.Errorf("TestCHCatalogBlockedRefresh(%s): a direct write on the stale cut: %s", test.name, msg)
			}
			if len(chCatalogOps(e.control, rel)) != 0 || chCatalogPuts(e.fb, rel) != 0 {
				t.Errorf("TestCHCatalogBlockedRefresh(%s): the refused direct write was recorded or sent", test.name)
			}
		} else {
			if msg := rcCheckErr(err, false, errors.TypeUnknown, rcAnyPermanence); msg != "" {
				t.Errorf("TestCHCatalogBlockedRefresh(%s): second Identify: %s", test.name, msg)
			}
			if second.Cut.Seq <= stale.Refreshes+1 || !second.Cut.At.Equal(admitted) {
				t.Errorf("TestCHCatalogBlockedRefresh(%s): the second process admitted on %+v, want its own listing after the first's", test.name, second.Cut)
			}
		}

		if test.cancelFirst {
			cancel()
		} else {
			blocked.Send()
		}
		err = call.wait(t)
		cancel()
		end := e.control.state()
		switch {
		case test.cancelFirst:
			if msg := rcCheckErr(err, true, errors.TypeCanceled, rcAnyPermanence); msg != "" {
				t.Errorf("TestCHCatalogBlockedRefresh(%s): first Identify: %s", test.name, msg)
			}
			if got := puts(p1); got != 0 {
				t.Errorf("TestCHCatalogBlockedRefresh(%s): the first process sent %d Puts", test.name, got)
			}
			if end.Cut != second.Cut {
				t.Errorf("TestCHCatalogBlockedRefresh(%s): the ended listing replaced cut %+v with %+v", test.name, second.Cut, end.Cut)
			}
		case test.failSecond:
			if err != nil {
				t.Errorf("TestCHCatalogBlockedRefresh(%s): first Identify: got err == %v, want err == nil", test.name, err)
			}
			if end.Cut.Seq != stale.Refreshes+1 {
				t.Errorf("TestCHCatalogBlockedRefresh(%s): got cut %+v, want the first process's listing, the newest that completed", test.name, end.Cut)
			}
		default:
			if err != nil {
				t.Errorf("TestCHCatalogBlockedRefresh(%s): first Identify: got err == %v, want err == nil", test.name, err)
			}
			if end.Cut != second.Cut {
				t.Errorf("TestCHCatalogBlockedRefresh(%s): the older listing replaced cut %+v with %+v", test.name, second.Cut, end.Cut)
			}
		}
		if msg := chCheckBound(e.control); msg != "" {
			t.Errorf("TestCHCatalogBlockedRefresh(%s): %s", test.name, msg)
		}
	}
}

// TestCHCatalogRepeatedOperation is required schedule 5 through catalog methods. Identify's status create is lost
// unapplied and resent once under a fresh operation ID, which applies. Each recorded operation is then repeated through
// a new client under its own ID: the exact pending one is never sent again, the exact applied one returns its recorded
// result unsent, and one with other bytes, another condition or another class is refused as a mismatch. Across the
// whole run every recorded operation was sent once, and every Put sent was one recorded operation.
func TestCHCatalogRepeatedOperation(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// applied repeats the applied resend's ID instead of the lost create's.
		applied bool
		// edit changes the repeated write; etag is the status record's current ETag.
		edit     func(w *catalog.ControlWrite, etag blob.ETag)
		wantErr  bool
		wantType errors.Type
		wantPerm rcPermanence
	}{
		{
			name:    "Error: the lost create repeated exactly through a new client is never sent again",
			wantErr: true, wantType: errors.TypeIndeterminateCommit, wantPerm: rcRetryable,
		},
		{
			name: "Error: the lost create's ID with other bytes is a mismatch",
			edit: chCatalogOtherBytes, wantErr: true, wantType: errors.TypeIdempotencyMismatch, wantPerm: rcPermanent,
		},
		{
			name: "Error: the lost create's ID as a compare-and-swap is a mismatch",
			edit: func(w *catalog.ControlWrite, etag blob.ETag) {
				w.Put.IfNoneMatch, w.Put.IfMatch = false, etag
			},
			wantErr: true, wantType: errors.TypeIdempotencyMismatch, wantPerm: rcPermanent,
		},
		{
			name: "Error: the lost create's ID as new growth is a mismatch",
			edit: func(w *catalog.ControlWrite, _ blob.ETag) {
				w.Use = catalog.ControlNewGrowth
			},
			wantErr: true, wantType: errors.TypeIdempotencyMismatch, wantPerm: rcPermanent,
		},
		{name: "Success: the applied resend repeated exactly returns its recorded result unsent", applied: true},
		{
			name: "Error: the applied resend's ID with other bytes is a mismatch", applied: true,
			edit: chCatalogOtherBytes, wantErr: true, wantType: errors.TypeIdempotencyMismatch, wantPerm: rcPermanent,
		},
	}

	for _, test := range tests {
		e := newRCEnv(t, rcOptions{})
		p := e.open()
		e.bootstrap(p)
		prefix := e.fb.name("transactions") + "/"
		e.fb.arm(fakeFault{
			Match: func(r fakeRequest) bool {
				return r.Op == fakePut && strings.HasPrefix(r.Name, prefix) && strings.HasSuffix(r.Name, "/status.pb")
			},
			Reply: fakeDropped,
		})
		x := chCatalogIdentify(t, e, p, false)
		rel := x.rel("status.pb")
		ops := chCatalogOps(e.control, rel)
		if len(ops) != 2 || ops[0].State != chPending || ops[1].State != chApplied {
			t.Errorf("TestCHCatalogRepeatedOperation(%s): status writes %+v, want the lost create pending and its resend applied", test.name, ops)
			continue
		}
		stored, _ := e.fb.object(rel)
		op := ops[0]
		if test.applied {
			op = ops[1]
		}
		if op.Digest != sha256.Sum256(stored.Data) {
			t.Errorf("TestCHCatalogRepeatedOperation(%s): the repeated operation's bytes are not the stored status", test.name)
			continue
		}
		w := catalog.ControlWrite{
			ID: op.ID, Work: op.Work, Use: op.Use,
			Put: blob.PutArgs{
				Location: e.fb.location(rel), Body: &chBody{data: slices.Clone(stored.Data)}, Size: op.Size, SHA256: op.Digest,
				IfMatch: op.IfMatch, IfNoneMatch: op.IfNoneMatch, LeaseID: op.Lease,
			},
		}
		if op.Begins {
			w.Begin = chBegin(op.Budget)
		}
		if test.edit != nil {
			test.edit(&w, stored.ETag)
		}

		allPuts, recorded := len(e.fb.journal(fakeSent, func(r fakeRequest) bool { return r.Op == fakePut })), e.control.state()
		res, err := chCatalogClient(t, e.control).Write(t.Context(), w)
		if msg := rcCheckErr(err, test.wantErr, test.wantType, test.wantPerm); msg != "" {
			t.Errorf("TestCHCatalogRepeatedOperation(%s): %s", test.name, msg)
		}
		if !test.wantErr && res.ETag != stored.ETag {
			t.Errorf("TestCHCatalogRepeatedOperation(%s): got ETag %s, want the recorded %s", test.name, res.ETag, stored.ETag)
		}
		if got := len(e.fb.journal(fakeSent, func(r fakeRequest) bool { return r.Op == fakePut })); got != allPuts {
			t.Errorf("TestCHCatalogRepeatedOperation(%s): the repeat sent %d Puts", test.name, got-allPuts)
		}
		if got := chCatalogOps(e.control, rel); !slices.EqualFunc(got, ops, chCatalogSameOp) {
			t.Errorf("TestCHCatalogRepeatedOperation(%s): the repeat changed the status writes from %+v to %+v", test.name, ops, got)
		}
		if got := e.control.state(); got.Debt != recorded.Debt || got.Settled != recorded.Settled || got.PendingOps != recorded.PendingOps {
			t.Errorf("TestCHCatalogRepeatedOperation(%s): the repeat changed the accounting from %+v to %+v", test.name, recorded, got)
		}

		e.control.mu.Lock()
		sent := 0
		for _, op := range e.control.ops {
			if op.Sends != 1 {
				t.Errorf("TestCHCatalogRepeatedOperation(%s): operation %s to %s was sent %d times", test.name, op.ID, op.Rel, op.Sends)
			}
			if op.State != chVoid {
				sent++
			}
		}
		e.control.mu.Unlock()
		if got := len(e.fb.journal(fakeSent, func(r fakeRequest) bool { return r.Op == fakePut })); got != sent {
			t.Errorf("TestCHCatalogRepeatedOperation(%s): %d Puts were sent for %d recorded operations", test.name, got, sent)
		}
	}
}

// chCatalogSameOp reports whether a and b are one recorded operation in the same state.
func chCatalogSameOp(a, b chOp) bool {
	return a.ID == b.ID && a.State == b.State && a.Forwarding == b.Forwarding && a.Sends == b.Sends && a.Envelope == b.Envelope
}

// chCatalogOtherBytes changes the last byte of a repeated write and its digest.
func chCatalogOtherBytes(w *catalog.ControlWrite, _ blob.ETag) {
	data := slices.Clone(w.Put.Body.(*chBody).data)
	data[len(data)-1] ^= 1
	w.Put.Body, w.Put.SHA256 = &chBody{data: data}, sha256.Sum256(data)
}

// TestCHCatalogTerminalDebt is required schedule 6 through catalog methods. A durable read's Pin sends one of its
// attempt's immutable creates, its intent or its roots manifest, whose answer is lost; the read-back finds it absent and
// the one resend is dropped, so Pin fails indeterminately and the attempt stays admitting. A second Pin of the same read
// resolves attempt 1 to a terminal outcome and reconciles its work: the terminal status does not settle the lost
// creates, which stay pending with their debt, and the attempt's reserve is not retired. When the backend applies the
// first create late, the debt covers it and a Reconcile charges both creates on its own read and retires the reserve;
// when it never applies, the creates stay pending. Roots manifests name their attempt's output prefix, so the second
// attempt never creates the first's.
func TestCHCatalogTerminalDebt(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// roots loses the roots manifest's create instead of the intent's.
		roots bool
		// apply has the backend apply the first lost create late, after the attempt's terminal resolution.
		apply bool
	}{
		{name: "Success: an intent create applied after its attempt's terminal status is charged when reconciled", apply: true},
		{name: "Error: an intent create never applied keeps its debt and its attempt's reserve after the terminal status"},
		{name: "Success: a roots create applied after its attempt's terminal status is charged when reconciled", roots: true, apply: true},
		{name: "Error: a roots create never applied keeps its debt and its attempt's reserve after the terminal status", roots: true},
	}

	for _, test := range tests {
		e := newRCEnv(t, rcOptions{})
		p := e.open()
		e.bootstrap(p)
		x := chCatalogIdentify(t, e, p, true)
		work := x.work(1)
		match := e.fb.on(fakePut, x.rel("attempts/1/intent.pb"))
		if test.roots {
			// The env pins one read, so the first roots Put after the bootstrap is its attempt's.
			prefix := e.fb.name("control/roots") + "/"
			match = func(r fakeRequest) bool { return r.Op == fakePut && strings.HasPrefix(r.Name, prefix) }
		}
		held := e.fb.arm(fakeFault{Match: match, Hold: true})
		e.fb.arm(fakeFault{Match: match, Reply: fakeDropped})
		call := chGo(t.Context(), func() error {
			_, err := p.s.Pin(t.Context(), x.read(e))
			return err
		})
		rel := strings.TrimPrefix(held.InFlight().Name, e.fb.base)
		if test.apply {
			held.Respond(fakeLost)
		} else {
			held.Respond(fakeDropped)
		}
		if msg := rcCheckErr(call.wait(t), true, errors.TypeIndeterminateCommit, rcAnyPermanence); msg != "" {
			t.Errorf("TestCHCatalogTerminalDebt(%s): first Pin: %s", test.name, msg)
			continue
		}
		creates := chCatalogOps(e.control, rel)
		var debt int64
		for _, op := range creates {
			if op.Work != work || op.Use != catalog.ControlNewGrowth || op.State != chPending || op.Sends != 1 {
				t.Errorf("TestCHCatalogTerminalDebt(%s): lost create %+v, want attempt 1's pending growth sent once", test.name, op)
			}
			debt += op.Envelope
		}
		if len(creates) != 2 || debt == 0 {
			t.Errorf("TestCHCatalogTerminalDebt(%s): %d creates of %s with debt %d, want the create and its resend", test.name, len(creates), rel, debt)
			continue
		}

		pinned, err := p.s.Pin(t.Context(), x.read(e))
		if err != nil {
			t.Errorf("TestCHCatalogTerminalDebt(%s): second Pin: %v", test.name, err)
			continue
		}
		if pinned.Registration.Attempt != 2 {
			t.Errorf("TestCHCatalogTerminalDebt(%s): the second Pin got attempt %d, want 2", test.name, pinned.Registration.Attempt)
		}
		want := storage.AttemptPhase_ATTEMPT_PHASE_TERMINAL.String() + "/" + storage.AttemptOutcome_ATTEMPT_OUTCOME_ADMISSION_FAILED.String() + " active=false"
		if phase, err := chCatalogPhase(e.fb, x.rel("status.pb"), 1); err != nil || phase != want {
			t.Errorf("TestCHCatalogTerminalDebt(%s): attempt 1 is %s (%v), want %s", test.name, phase, err, want)
		}
		for _, op := range creates {
			if got, _ := e.control.op(op.ID); got.State != chPending {
				t.Errorf("TestCHCatalogTerminalDebt(%s): after the terminal status lost create %s is %v, want pending", test.name, op.ID, got.State)
			}
		}
		if got := chCatalogPendingDebt(e.control); got != debt {
			t.Errorf("TestCHCatalogTerminalDebt(%s): after the terminal status pending debt is %d, want the lost creates' %d", test.name, got, debt)
		}
		if w, _ := e.control.work(work); w.Retired || w.Remaining == 0 {
			t.Errorf("TestCHCatalogTerminalDebt(%s): after the terminal status attempt 1's work is %+v, want its reserve kept", test.name, w)
		}
		if msg := chCheckBound(e.control); msg != "" {
			t.Errorf("TestCHCatalogTerminalDebt(%s): after the terminal status: %s", test.name, msg)
		}

		if test.apply {
			held.Apply()
			if msg := chCheckBound(e.control); msg != "" {
				t.Errorf("TestCHCatalogTerminalDebt(%s): after the late application: %s", test.name, msg)
			}
		}
		pre := e.control.state()
		if err := chCatalogReconcile(t, e.control, work); err != nil {
			t.Errorf("TestCHCatalogTerminalDebt(%s): Reconcile(%+v): %v", test.name, work, err)
			continue
		}
		post := e.control.state()
		wantState, moved := chPending, int64(0)
		if test.apply {
			wantState, moved = chCharged, debt
		}
		for _, op := range creates {
			if got, _ := e.control.op(op.ID); got.State != wantState || got.Sends != 1 {
				t.Errorf("TestCHCatalogTerminalDebt(%s): after Reconcile lost create %s is %v with %d sends, want %v with one",
					test.name, op.ID, got.State, got.Sends, wantState)
			}
		}
		if post.Debt != pre.Debt-moved || post.Settled != pre.Settled+moved {
			t.Errorf("TestCHCatalogTerminalDebt(%s): Reconcile moved debt %d -> %d and settled %d -> %d, want %d moved",
				test.name, pre.Debt, post.Debt, pre.Settled, post.Settled, moved)
		}
		if w, _ := e.control.work(work); w.Retired != test.apply {
			t.Errorf("TestCHCatalogTerminalDebt(%s): after Reconcile attempt 1's work is %+v, want retired %t", test.name, w, test.apply)
		}
		if got := chCatalogPuts(e.fb, rel); got != 2 {
			t.Errorf("TestCHCatalogTerminalDebt(%s): %d Puts of %s, want the create and its one resend", test.name, got, rel)
		}
		if msg := chCheckBound(e.control); msg != "" {
			t.Errorf("TestCHCatalogTerminalDebt(%s): after Reconcile: %s", test.name, msg)
		}
	}
}
