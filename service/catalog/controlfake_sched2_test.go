package catalog_test

import (
	"bytes"
	"testing"
	"time"
	"uuid"

	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// TestCHFakeBlockedRefresh is required schedule 4: while one client's Refresh is blocked, however it then ends,
// another client cannot admit growth on the observation that went stale, and an older listing never replaces a newer
// one.
func TestCHFakeBlockedRefresh(t *testing.T) {
	t.Parallel()

	type ending uint8
	const (
		endCancel ending = iota
		endDeadline
		endFailure
		endLater
	)
	tests := []struct {
		name string
		end  ending
		// want, when set, is the context sentinel the ended Refresh must keep.
		want     error
		wantErr  bool
		wantType errors.Type
	}{
		{name: "Error: the blocked refresh is cancelled", end: endCancel, want: context.Canceled, wantErr: true},
		{name: "Error: the blocked refresh's deadline passes", end: endDeadline, want: context.DeadlineExceeded, wantErr: true},
		{name: "Error: the blocked refresh's listing fails", end: endFailure, wantErr: true, wantType: errors.TypeTemporaryUnavailable},
		{name: "Success: the blocked refresh completes after a newer one", end: endLater},
	}

	for _, test := range tests {
		e := newCHEnv(t, nil)
		c1, c2 := e.attach(t), e.attach(t)
		growth := func(c *chClient) (catalog.ControlWrite, error) {
			w := chW(catalog.ControlWork{}, catalog.ControlNewGrowth, nil, e.create("control/roots/"+uuid.New().String()+".pb", chBytes(10, 'g')))
			_, err := c.Write(t.Context(), w)
			return w, err
		}
		e.refresh(t, c2)
		e.fb.clock.Advance(chTTL + time.Second)
		cut := e.d.state().Cut
		fault := fakeFault{Match: func(r fakeRequest) bool { return r.Op == fakeList && r.Client == c1.name }, Stall: true}
		if test.end == endFailure {
			fault.Unsent = fakeNoConnection
		}
		h := e.fb.arm(fault)
		cancelled, cancel := context.WithCancel(t.Context())
		deadline := newCHDeadline(t.Context())
		ctx := t.Context()
		switch test.end {
		case endCancel:
			ctx = cancelled
		case endDeadline:
			ctx = deadline
		}
		call := chGo(t.Context(), func() error { return c1.Refresh(ctx) })
		h.Stalled()

		if _, err := growth(c2); chCheckErr(err, true, errors.TypeTemporaryUnavailable, chRetryable) != "" {
			t.Errorf("TestCHFakeBlockedRefresh(%s): growth on the stale observation while another refresh is blocked: got %v, want TemporaryUnavailable", test.name, err)
		}
		switch test.end {
		case endCancel:
			cancel()
		case endDeadline:
			deadline.expire()
		case endFailure:
			h.Send()
		case endLater:
			e.refresh(t, c2)
			cut = e.d.state().Cut
			h.Send()
		}
		err := call.wait(t)
		cancel()
		if msg := chCheckErr(err, test.wantErr, test.wantType, chAnyPerm); msg != "" {
			t.Errorf("TestCHFakeBlockedRefresh(%s): %s", test.name, msg)
			continue
		}
		if test.want != nil && !errors.Is(err, test.want) {
			t.Errorf("TestCHFakeBlockedRefresh(%s): got %v, want an error that is %v", test.name, err, test.want)
		}
		if got := e.d.state().Cut; got != cut {
			t.Errorf("TestCHFakeBlockedRefresh(%s): the ended refresh replaced observation %+v with %+v", test.name, cut, got)
		}
		if test.end != endLater {
			if _, err := growth(c2); chCheckErr(err, true, errors.TypeTemporaryUnavailable, chRetryable) != "" {
				t.Errorf("TestCHFakeBlockedRefresh(%s): growth on the stale observation after the other refresh ended: got %v, want TemporaryUnavailable", test.name, err)
			}
			e.refresh(t, c2)
		}
		if w, err := growth(c2); err != nil || e.opState(w.ID) != chApplied {
			t.Errorf("TestCHFakeBlockedRefresh(%s): growth after a fresh observation is %v: %v", test.name, e.opState(w.ID), err)
		}
		if n := e.puts(""); n != 1 {
			t.Errorf("TestCHFakeBlockedRefresh(%s): got %d Puts, want only the admitted one", test.name, n)
		}
	}
}

// TestCHFakeRepeatedOperation is required schedule 5: an operation ID is physically sent at most once, from any client
// or after any outcome, and its reuse for another request is refused.
func TestCHFakeRepeatedOperation(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	type via uint8
	const (
		viaSame via = iota
		viaOther
		viaReattach
	)
	tests := []struct {
		name string
		// fault shapes the first write's Put; its Match is set per row. A held one is repeated while in flight.
		fault  *fakeFault
		via    via
		mutate func(e chEnv, tx model.TransactionID, w *catalog.ControlWrite)
		// wantSends is the Puts of the first write, which the repeat must not add to; wantKept that the backend
		// keeps its bytes.
		wantSends int
		// firstType is the type of the first, unheld write's error, or TypeUnknown when it succeeds.
		firstType errors.Type
		wantKept  bool
		wantErr   bool
		wantType  errors.Type
		perm      chPerm
	}{
		{name: "Success: a repeat of an applied write returns its result", wantSends: 1, wantKept: true},
		{name: "Success: a repeat from another client returns the result", via: viaOther, wantSends: 1, wantKept: true},
		{
			name:  "Error: a repeat of a write whose answer was lost",
			fault: &fakeFault{Reply: fakeLost}, wantSends: 1, wantKept: true, firstType: errors.TypeIndeterminateCommit,
			wantErr: true, wantType: errors.TypeIndeterminateCommit,
		},
		{
			name:  "Error: a repeat from a new client of a dropped write",
			fault: &fakeFault{Reply: fakeDropped}, via: viaReattach, wantSends: 1, firstType: errors.TypeIndeterminateCommit,
			wantErr: true, wantType: errors.TypeIndeterminateCommit,
		},
		{
			name:  "Error: a repeat while the write is in flight",
			fault: &fakeFault{Hold: true}, via: viaOther, wantSends: 1, wantKept: true,
			wantErr: true, wantType: errors.TypeIndeterminateCommit,
		},
		{
			name:  "Error: a repeat of a write that never left returns its error",
			fault: &fakeFault{Unsent: fakeNoConnection}, firstType: errors.TypeTemporaryUnavailable,
			wantErr: true, wantType: errors.TypeTemporaryUnavailable,
		},
		{
			name: "Error: other bytes",
			mutate: func(e chEnv, tx model.TransactionID, w *catalog.ControlWrite) {
				w.Put = e.create(chTxRel(tx, "identity.pb"), chBytes(100, 'x'))
			},
			wantSends: 1, wantKept: true, wantErr: true, wantType: errors.TypeIdempotencyMismatch, perm: chPermanent,
		},
		{
			name: "Error: another size",
			mutate: func(e chEnv, tx model.TransactionID, w *catalog.ControlWrite) {
				w.Put = e.create(chTxRel(tx, "identity.pb"), chBytes(101, 'i'))
			},
			wantSends: 1, wantKept: true, wantErr: true, wantType: errors.TypeIdempotencyMismatch, perm: chPermanent,
		},
		{
			name: "Error: another condition",
			mutate: func(e chEnv, tx model.TransactionID, w *catalog.ControlWrite) {
				w.Put = e.replace(chTxRel(tx, "identity.pb"), chBytes(100, 'i'), chUnknownETag)
			},
			wantSends: 1, wantKept: true, wantErr: true, wantType: errors.TypeIdempotencyMismatch, perm: chPermanent,
		},
		{
			name: "Error: a lease condition",
			mutate: func(_ chEnv, _ model.TransactionID, w *catalog.ControlWrite) {
				w.Put.LeaseID = blob.LeaseID(uuid.New())
			},
			wantSends: 1, wantKept: true, wantErr: true, wantType: errors.TypeIdempotencyMismatch, perm: chPermanent,
		},
		{
			name: "Error: another destination",
			mutate: func(e chEnv, tx model.TransactionID, w *catalog.ControlWrite) {
				w.Put = e.create(chTxRel(tx, "status.pb"), chBytes(100, 'i'))
			},
			wantSends: 1, wantKept: true, wantErr: true, wantType: errors.TypeIdempotencyMismatch, perm: chPermanent,
		},
		{
			name:      "Error: another work",
			mutate:    func(_ chEnv, tx model.TransactionID, w *catalog.ControlWrite) { w.Work.Attempt = 1 },
			wantSends: 1, wantKept: true, wantErr: true, wantType: errors.TypeIdempotencyMismatch, perm: chPermanent,
		},
		{
			name: "Error: another use",
			mutate: func(_ chEnv, _ model.TransactionID, w *catalog.ControlWrite) {
				w.Use, w.Begin = catalog.ControlRequired, nil
			},
			wantSends: 1, wantKept: true, wantErr: true, wantType: errors.TypeIdempotencyMismatch, perm: chPermanent,
		},
		{
			name:      "Error: another completion budget",
			mutate:    func(_ chEnv, _ model.TransactionID, w *catalog.ControlWrite) { w.Begin = chBegin(301) },
			wantSends: 1, wantKept: true, wantErr: true, wantType: errors.TypeIdempotencyMismatch, perm: chPermanent,
		},
		{
			name:      "Error: no Begin",
			mutate:    func(_ chEnv, _ model.TransactionID, w *catalog.ControlWrite) { w.Begin = nil },
			wantSends: 1, wantKept: true, wantErr: true, wantType: errors.TypeIdempotencyMismatch, perm: chPermanent,
		},
	}

	for _, test := range tests {
		e := newCHEnv(t, nil)
		tx := chNewTx()
		rel, data := chTxRel(tx, "identity.pb"), chBytes(100, 'i')
		c := e.attach(t)
		e.refresh(t, c)
		w := chW(catalog.ControlWork{Transaction: tx}, catalog.ControlNewGrowth, chBegin(300), e.create(rel, data))
		var h *fakeArmed
		if test.fault != nil {
			f := *test.fault
			f.Match = e.fb.on(fakePut, rel)
			h = e.fb.arm(f)
		}
		var first blob.WriteResult
		var call *chCall
		if h != nil && h.fault.Hold {
			call = chGo(ctx, func() error {
				var err error
				first, err = c.Write(ctx, w)
				return err
			})
			h.InFlight()
		} else {
			var err error
			first, err = c.Write(ctx, w)
			if msg := chCheckErr(err, test.firstType != errors.TypeUnknown, test.firstType, chAnyPerm); msg != "" {
				t.Errorf("TestCHFakeRepeatedOperation(%s): the first write: %s", test.name, msg)
				continue
			}
		}
		rc := c
		switch test.via {
		case viaOther:
			rc = e.attach(t)
		case viaReattach:
			if err := c.Close(ctx); err != nil {
				t.Fatalf("TestCHFakeRepeatedOperation(%s): Close: %v", test.name, err)
			}
			rc = e.attach(t)
		}

		again := w
		again.Put = e.create(rel, data)
		if test.mutate != nil {
			test.mutate(e, tx, &again)
		}
		res, err := rc.Write(ctx, again)
		if call != nil {
			h.Apply()
			h.Respond(fakeAnswered)
			if err := call.wait(t); err != nil {
				t.Fatalf("TestCHFakeRepeatedOperation(%s): the held write: %v", test.name, err)
			}
		}
		if msg := chCheckErr(err, test.wantErr, test.wantType, test.perm); msg != "" {
			t.Errorf("TestCHFakeRepeatedOperation(%s): %s", test.name, msg)
			continue
		}
		switch {
		case err == nil && res.ETag != first.ETag:
			t.Errorf("TestCHFakeRepeatedOperation(%s): the repeat returned ETag %s, want the recorded %s", test.name, res.ETag, first.ETag)
		case test.wantType == errors.TypeIndeterminateCommit && !res.Timing.Dispatched:
			t.Errorf("TestCHFakeRepeatedOperation(%s): the repeat's outcome is not marked dispatched", test.name)
		}
		if n := e.puts(""); n != test.wantSends {
			t.Errorf("TestCHFakeRepeatedOperation(%s): got %d Puts, want %d", test.name, n, test.wantSends)
		}
		if o, ok := e.fb.object(rel); ok != test.wantKept || ok && !bytes.Equal(o.Data, data) {
			t.Errorf("TestCHFakeRepeatedOperation(%s): the backend's identity exists %t with the first bytes %t, want %t",
				test.name, ok, ok && bytes.Equal(o.Data, data), test.wantKept)
		}
	}
}

// TestCHFakeTerminalDebt is required schedule 6: a terminal status saved while an immutable Put of its attempt is
// unresolved settles nothing; the Put's debt survives reconciliation, Close and a new client's listing until its
// late application is charged.
func TestCHFakeTerminalDebt(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	e := newCHEnv(t, chTight(780))
	a := e.seedTx()
	c1 := e.attach(t)
	e.refresh(t, c1)
	e.start(t, c1, &a, 200)
	intent := chTxRel(a.tx, "attempts/1/intent.pb")
	w := chW(a.work, catalog.ControlNewGrowth, nil, e.create(intent, chBytes(300, 'n')))
	h := e.held(t, c1, intent, w)
	e.write(t, c1, chW(a.work, catalog.ControlRequired, nil, e.replace(chTxRel(a.tx, "status.pb"), chBytes(100, 't'), a.status)))
	if err := c1.Reconcile(ctx, a.work); err != nil {
		t.Fatalf("TestCHFakeTerminalDebt: Reconcile: %v", err)
	}

	// 780 = 110 observed + 40 settled growth + 300 debt + 180 left of the budget + 100 anchor pool + 50 free.
	tooBig := func(c *chClient) error {
		_, err := c.Write(ctx, chW(catalog.ControlWork{}, catalog.ControlNewGrowth, nil, e.create("control/roots/"+uuid.New().String()+".pb", chBytes(51, 'r'))))
		return err
	}
	if e.opState(w.ID) != chPending || e.d.state().Debt != 300 {
		t.Errorf("TestCHFakeTerminalDebt: after the terminal status and Reconcile the intent is %v with debt %d, want pending with 300", e.opState(w.ID), e.d.state().Debt)
	}
	if err := tooBig(c1); chCheckErr(err, true, errors.TypeResourceExhausted, chRetryable) != "" {
		t.Errorf("TestCHFakeTerminalDebt: growth over the terminal attempt's debt: got %v, want ResourceExhausted", err)
	}
	if err := c1.Close(ctx); err != nil {
		t.Fatalf("TestCHFakeTerminalDebt: Close: %v", err)
	}
	c2 := e.attach(t)
	e.refresh(t, c2)
	if e.opState(w.ID) != chPending || e.d.state().Debt != 300 {
		t.Errorf("TestCHFakeTerminalDebt: after a new client's listing the intent is %v with debt %d, want pending with 300", e.opState(w.ID), e.d.state().Debt)
	}
	if err := tooBig(c2); chCheckErr(err, true, errors.TypeResourceExhausted, chRetryable) != "" {
		t.Errorf("TestCHFakeTerminalDebt: the new client's growth over the debt: got %v, want ResourceExhausted", err)
	}

	h.Apply()
	h.Respond(fakeAnswered)
	if msg := chCheckBound(e.d); msg != "" {
		t.Errorf("TestCHFakeTerminalDebt: after the late application: %s", msg)
	}
	if err := c2.Reconcile(ctx, a.work); err != nil {
		t.Fatalf("TestCHFakeTerminalDebt: Reconcile after the application: %v", err)
	}
	if e.opState(w.ID) != chCharged || e.d.state().Debt != 0 {
		t.Errorf("TestCHFakeTerminalDebt: after the application is reconciled the intent is %v with debt %d, want charged with 0", e.opState(w.ID), e.d.state().Debt)
	}
	if n := e.puts(intent); n != 1 {
		t.Errorf("TestCHFakeTerminalDebt: got %d Puts of the intent, want 1", n)
	}
}
