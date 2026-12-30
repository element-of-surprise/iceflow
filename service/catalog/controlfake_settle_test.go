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
)

func TestCHFakeForward(t *testing.T) {
	t.Parallel()

	const roots = "control/roots/f.pb"
	tests := []struct {
		name string
		// seed creates the destination before the observation; required writes the lifetimes anchor instead.
		seed     bool
		required bool
		// fault shapes the one Put; its Match is set per row.
		fault     *fakeFault
		wantErr   bool
		wantType  errors.Type
		wantState chOpState
		wantSends int
		// wantDebt and wantSettled are the operation's growth still unresolved and settled; wantSpent is the anchor
		// pool a required write spent.
		wantDebt, wantSettled, wantSpent, wantActual int64
	}{
		{
			name:      "Success: an answered create is applied and charged",
			wantState: chApplied, wantSends: 1, wantSettled: 100, wantActual: 100,
		},
		{
			name: "Success: an answered required write spends its anchor's pool", required: true,
			wantState: chApplied, wantSends: 1, wantSettled: 100, wantSpent: 100, wantActual: 100,
		},
		{
			name:  "Error: a create that never left is void",
			fault: &fakeFault{Unsent: fakeNoConnection}, wantErr: true, wantType: errors.TypeTemporaryUnavailable,
			wantState: chVoid,
		},
		{
			name: "Error: a required write that never left is void and refunds its anchor's pool", required: true,
			fault: &fakeFault{Unsent: fakeNoConnection}, wantErr: true, wantType: errors.TypeTemporaryUnavailable,
			wantState: chVoid,
		},
		{
			name:  "Error: a create applied and then answered 412 is charged",
			fault: &fakeFault{Reply: fakeRejected}, wantErr: true, wantType: errors.TypeUnknown,
			wantState: chCharged, wantSends: 1, wantSettled: 100, wantActual: 100,
		},
		{
			name: "Error: a create refused by the existing blob is charged", seed: true,
			wantErr: true, wantType: errors.TypeUnknown,
			wantState: chCharged, wantSends: 1, wantSettled: 100,
		},
		{
			name:  "Error: a create applied with its answer lost stays pending",
			fault: &fakeFault{Reply: fakeLost}, wantErr: true, wantType: errors.TypeIndeterminateCommit,
			wantState: chPending, wantSends: 1, wantDebt: 100, wantActual: 100,
		},
		{
			name:  "Error: a create dropped unapplied stays pending",
			fault: &fakeFault{Reply: fakeDropped}, wantErr: true, wantType: errors.TypeIndeterminateCommit,
			wantState: chPending, wantSends: 1, wantDebt: 100,
		},
		{
			name:  "Error: a create applied and answered without a Date stays pending",
			fault: &fakeFault{Reply: fakeNoDate}, wantErr: true, wantType: errors.TypeIndeterminateCommit,
			wantState: chPending, wantSends: 1, wantDebt: 100, wantActual: 100,
		},
	}

	for _, test := range tests {
		e := newCHEnv(t, nil)
		rel, use := roots, catalog.ControlNewGrowth
		if test.required {
			rel, use = chLifetimes, catalog.ControlRequired
		}
		if test.seed {
			e.fb.seed(rel, chBytes(100, 's'))
		}
		c := e.attach(t)
		e.refresh(t, c)
		if test.fault != nil {
			f := *test.fault
			f.Match = e.fb.on(fakePut, rel)
			e.fb.arm(f)
		}
		before := e.d.state()
		w := chW(catalog.ControlWork{}, use, nil, e.create(rel, chBytes(100, 'f')))
		_, err := c.Write(t.Context(), w)
		if msg := chCheckErr(err, test.wantErr, test.wantType, chAnyPerm); msg != "" {
			t.Errorf("TestCHFakeForward(%s): %s", test.name, msg)
			continue
		}
		after := e.d.state()
		if got := e.opState(w.ID); got != test.wantState {
			t.Errorf("TestCHFakeForward(%s): got operation %v, want %v", test.name, got, test.wantState)
		}
		if got := e.puts(rel); got != test.wantSends {
			t.Errorf("TestCHFakeForward(%s): got %d physical Puts, want %d", test.name, got, test.wantSends)
		}
		pending := 0
		if test.wantState == chPending {
			pending = 1
		}
		if after.Debt != test.wantDebt || after.Settled-before.Settled != test.wantSettled || after.PendingOps != pending {
			t.Errorf("TestCHFakeForward(%s): got debt %d, settled %d and %d pending, want %d, %d and %d",
				test.name, after.Debt, after.Settled-before.Settled, after.PendingOps, test.wantDebt, test.wantSettled, pending)
		}
		if spent := before.Anchors[chLifetimes] - after.Anchors[chLifetimes]; spent != test.wantSpent || before.Reserved-after.Reserved != spent {
			t.Errorf("TestCHFakeForward(%s): got %d of the anchor pool and %d reserved bytes spent, want %d",
				test.name, spent, before.Reserved-after.Reserved, test.wantSpent)
		}
		if seeded := map[bool]int64{true: 100}[test.seed]; chActual(e.fb)-seeded != test.wantActual {
			t.Errorf("TestCHFakeForward(%s): the backend retains %d bytes of the write, want %d", test.name, chActual(e.fb)-seeded, test.wantActual)
		}
		if msg := chCheckBound(e.d); msg != "" {
			t.Errorf("TestCHFakeForward(%s): %s", test.name, msg)
		}
	}
}

func TestCHFakeReconcile(t *testing.T) {
	t.Parallel()

	tx := chNewTx()
	work := catalog.ControlWork{Transaction: tx}
	identity, status := chTxRel(tx, "identity.pb"), chTxRel(tx, "status.pb")
	tests := []struct {
		name string
		// replace makes the dropped write an If-Match replacement of the identity instead of a create of the status.
		replace bool
		// after changes the backend after the write was dropped, as another writer or a late application would.
		after func(t *testing.T, e chEnv, c *chClient)
		// of reconciles another work.
		of        catalog.ControlWork
		wantErr   bool
		wantType  errors.Type
		wantState chOpState
		// wantGets counts Reconcile's Gets of the dropped write's name: one to judge it and, once the work has no
		// pending write, a second of the status as retirement evidence.
		wantGets int
	}{
		{name: "Success: a create whose name is absent stays pending", wantState: chPending, wantGets: 1},
		{
			name:      "Success: a create whose name exists is charged, then the status is read again as retirement evidence",
			after:     func(_ *testing.T, e chEnv, _ *chClient) { e.fb.seed(status, chBytes(50, 'x')) },
			wantState: chCharged, wantGets: 2,
		},
		{
			name: "Success: a create to a name once deleted through a client stays pending though it exists",
			after: func(t *testing.T, e chEnv, c *chClient) {
				if err := c.Delete(t.Context(), e.fb.location(status), chUnknownETag); chStatus(err) != 404 {
					t.Fatalf("TestCHFakeReconcile: deleting the absent status: got %v, want a 404", err)
				}
				e.fb.seed(status, chBytes(50, 'x'))
			},
			wantState: chPending, wantGets: 1,
		},
		{name: "Success: a replacement whose version is current stays pending", replace: true, wantState: chPending, wantGets: 1},
		{
			name: "Success: a replacement whose version was replaced is charged", replace: true,
			after:     func(_ *testing.T, e chEnv, _ *chClient) { e.fb.seed(identity, chBytes(50, 'x')) },
			wantState: chCharged, wantGets: 1,
		},
		{
			name: "Success: a replacement whose blob is gone is charged", replace: true,
			after:     func(_ *testing.T, e chEnv, _ *chClient) { e.fb.remove(identity) },
			wantState: chCharged, wantGets: 1,
		},
		{
			name:      "Success: another work's reconciliation reads nothing of this work",
			of:        catalog.ControlWork{Transaction: chNewTx()},
			after:     func(_ *testing.T, e chEnv, _ *chClient) { e.fb.seed(status, chBytes(50, 'x')) },
			wantState: chPending,
		},
		{
			name: "Error: a failed read stops reconciliation and settles nothing",
			after: func(_ *testing.T, e chEnv, _ *chClient) {
				e.fb.seed(status, chBytes(50, 'x'))
				e.fb.arm(fakeFault{Match: e.fb.on(fakeGet, status), Unsent: fakeNoConnection})
			},
			wantErr: true, wantType: errors.TypeTemporaryUnavailable, wantState: chPending,
		},
	}

	for _, test := range tests {
		e := newCHEnv(t, nil)
		c := e.attach(t)
		e.refresh(t, c)
		etag := e.write(t, c, chW(work, catalog.ControlNewGrowth, chBegin(1000), e.create(identity, chBytes(40, 'i')))).ETag
		rel, w := status, chW(work, catalog.ControlRequired, nil, e.create(status, chBytes(60, 's')))
		if test.replace {
			rel, w = identity, chW(work, catalog.ControlNewGrowth, nil, e.replace(identity, chBytes(60, 'j'), etag))
		}
		puts := e.puts(rel)
		e.fb.arm(fakeFault{Match: e.fb.on(fakePut, rel), Reply: fakeDropped})
		if _, err := c.Write(t.Context(), w); e.opState(w.ID) != chPending {
			t.Fatalf("TestCHFakeReconcile(%s): the dropped write is %v (%v), want pending", test.name, e.opState(w.ID), err)
		}
		if test.after != nil {
			test.after(t, e, c)
		}
		of := work
		if test.of != (catalog.ControlWork{}) {
			of = test.of
		}
		gets := len(e.fb.journal(fakeSent, e.fb.on(fakeGet, rel)))
		err := c.Reconcile(t.Context(), of)
		if msg := chCheckErr(err, test.wantErr, test.wantType, chAnyPerm); msg != "" {
			t.Errorf("TestCHFakeReconcile(%s): %s", test.name, msg)
			continue
		}
		if got := e.opState(w.ID); got != test.wantState {
			t.Errorf("TestCHFakeReconcile(%s): got operation %v, want %v", test.name, got, test.wantState)
		}
		if got := len(e.fb.journal(fakeSent, e.fb.on(fakeGet, rel))) - gets; got != test.wantGets {
			t.Errorf("TestCHFakeReconcile(%s): Reconcile sent %d Gets of %s, want %d", test.name, got, rel, test.wantGets)
		}
		if got := e.puts(rel) - puts; got != 1 {
			t.Errorf("TestCHFakeReconcile(%s): got %d Puts of %s for the dropped write, want 1", test.name, got, rel)
		}
	}
}

// TestCHFakeClose checks that Close joins the client's calls without releasing its leases or the shared model.
func TestCHFakeClose(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	const (
		publication = "control/publication"
		roots       = "control/roots/c.pb"
	)
	e := newCHEnv(t, nil)
	e.fb.seed(publication, nil)
	c1 := e.attach(t)
	e.refresh(t, c1)
	lease := blob.LeaseID(uuid.New())
	if _, err := c1.AcquireLease(ctx, blob.LeaseArgs{Location: e.fb.location(publication), ID: lease, Duration: 15 * time.Second}); err != nil {
		t.Fatalf("TestCHFakeClose: AcquireLease: %v", err)
	}

	held := e.fb.arm(fakeFault{Match: e.fb.on(fakePut, roots), Hold: true})
	data := chBytes(70, 'c')
	w := chW(catalog.ControlWork{}, catalog.ControlNewGrowth, nil, e.create(roots, data))
	var first blob.WriteResult
	write := chGo(ctx, func() error {
		var err error
		first, err = c1.Write(ctx, w)
		return err
	})
	held.InFlight()

	ended, cancel := context.WithCancel(ctx)
	cancel()
	if err := c1.Close(ended); !errors.Is(err, context.Canceled) {
		t.Errorf("TestCHFakeClose: Close with a call in flight and an ended context: got %v, want context.Canceled", err)
	}
	if msg := chCheckErr(c1.Refresh(ctx), true, errors.TypeInvalidArgument, chPermanent); msg != "" {
		t.Errorf("TestCHFakeClose: Refresh after Close: %s", msg)
	}

	// A Close with a live context joins the Put still in flight: it waits, and returns only after the Put returned.
	live := newCHWaiting(ctx)
	returned := make(chan struct{})
	closing := chGo(ctx, func() error {
		defer close(returned)
		return c1.Close(live)
	})
	guard, stop := context.WithTimeout(ctx, fakeGuard)
	select {
	case <-live.waiting:
	case <-returned:
		t.Errorf("TestCHFakeClose: Close with a live context returned while the client's Put was in flight")
	case <-guard.Done():
		t.Fatalf("TestCHFakeClose: Close with a live context neither waited nor returned")
	}
	stop()

	held.Apply()
	held.Respond(fakeAnswered)
	if err := write.wait(t); err != nil {
		t.Fatalf("TestCHFakeClose: the joined write: %v", err)
	}
	if err := closing.wait(t); err != nil {
		t.Errorf("TestCHFakeClose: Close with a live context that joined the write: %v", err)
	}
	if err := c1.Close(ctx); err != nil {
		t.Errorf("TestCHFakeClose: Close after the call returned: %v", err)
	}
	if o, _ := e.fb.object(publication); !o.Leased || o.Lease != lease {
		t.Errorf("TestCHFakeClose: Close released the client's publication lease")
	}

	c2 := e.attach(t)
	e.refresh(t, c2)
	again := w
	again.Put = e.create(roots, data)
	res, err := c2.Write(ctx, again)
	switch {
	case err != nil:
		t.Errorf("TestCHFakeClose: repeating the closed client's write from a new client: %v", err)
	case res.ETag != first.ETag:
		t.Errorf("TestCHFakeClose: the repeat returned ETag %s, want the recorded %s", res.ETag, first.ETag)
	}
	if n := e.puts(roots); n != 1 {
		t.Errorf("TestCHFakeClose: got %d Puts, want 1", n)
	}
	if o, _ := e.fb.object(roots); !bytes.Equal(o.Data, data) {
		t.Errorf("TestCHFakeClose: the backend lost the joined write")
	}
}
