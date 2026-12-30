package catalog_test

// Fake-level runs of the required control schedules of runtime-boundary-v1. They drive the TEST-ONLY dispatcher
// directly, playing the catalog's part by hand, so they check the provider, not the catalog runtime; the TestCHCatalog
// tests drive the same schedules through catalog methods.

import (
	"testing"
	"time"
	"uuid"

	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// chAttempt is one transaction with its seeded identity and status and an attempt begun by the status CAS that adds
// it, as Identify followed by an attempt's admission leaves them.
type chAttempt struct {
	tx     model.TransactionID
	work   catalog.ControlWork
	status blob.ETag
}

// seedTx seeds a transaction's 50-byte identity and 60-byte status before the first observation; start then begins
// its first attempt with an 80-byte status CAS carrying budget.
func (e chEnv) seedTx() chAttempt {
	tx := chNewTx()
	e.fb.seed(chTxRel(tx, "identity.pb"), chBytes(50, 'i'))
	return chAttempt{tx: tx, work: catalog.ControlWork{Transaction: tx, Attempt: 1}, status: e.fb.seed(chTxRel(tx, "status.pb"), chBytes(60, 's'))}
}

func (e chEnv) start(t *testing.T, c catalog.ControlClient, a *chAttempt, budget int64) {
	t.Helper()
	a.status = e.write(t, c, chW(a.work, catalog.ControlNewGrowth, chBegin(budget), e.replace(chTxRel(a.tx, "status.pb"), chBytes(80, 'a'), a.status))).ETag
}

// chHeld starts a write held in flight, then ends its caller's context, leaving an IndeterminateCommit whose request
// the test may still apply through the returned handle.
func (e chEnv) held(t *testing.T, c catalog.ControlClient, rel string, w catalog.ControlWrite) *fakeArmed {
	t.Helper()
	h := e.fb.arm(fakeFault{Match: e.fb.on(fakePut, rel), Hold: true})
	ctx, cancel := context.WithCancel(t.Context())
	var res blob.WriteResult
	call := chGo(t.Context(), func() error {
		var err error
		res, err = c.Write(ctx, w)
		return err
	})
	h.InFlight()
	cancel()
	err := call.wait(t)
	if msg := chCheckErr(err, true, errors.TypeIndeterminateCommit, chAnyPerm); msg != "" || !res.Timing.Dispatched || !h.Abandoned() {
		t.Fatalf("chEnv.held(%s): the cancelled write is not an abandoned dispatched IndeterminateCommit: %s", rel, msg)
	}
	return h
}

// TestCHFakeAmbiguousIdentity is required schedule 1: an ambiguous identity create survives a new Store and client
// whose listing shows it absent, and its delayed application is still charged.
func TestCHFakeAmbiguousIdentity(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	e := newCHEnv(t, chTight(700))
	tx := chNewTx()
	work := catalog.ControlWork{Transaction: tx}
	identity := chTxRel(tx, "identity.pb")
	c1 := e.attach(t)
	e.refresh(t, c1)
	w := chW(work, catalog.ControlNewGrowth, chBegin(300), e.create(identity, chBytes(200, 'i')))
	h := e.held(t, c1, identity, w)
	if err := c1.Close(ctx); err != nil {
		t.Fatalf("TestCHFakeAmbiguousIdentity: Close: %v", err)
	}

	c2 := e.attach(t)
	e.refresh(t, c2)
	if err := c2.Reconcile(ctx, work); err != nil {
		t.Fatalf("TestCHFakeAmbiguousIdentity: Reconcile of the absent identity: %v", err)
	}
	s := e.d.state()
	rec, _ := e.d.work(work)
	if s.Cut.Observed != 0 || s.Debt != 200 || e.opState(w.ID) != chPending || rec.Remaining != 300 {
		t.Errorf("TestCHFakeAmbiguousIdentity: after the new client's empty listing got observed %d, debt %d, operation %v and budget %d, want 0, 200, pending and 300",
			s.Cut.Observed, s.Debt, e.opState(w.ID), rec.Remaining)
	}
	// 700 = 200 debt + 300 budget + 100 anchor pool + 100 free: 101 bytes do not fit while the identity may apply.
	if _, err := c2.Write(ctx, chW(catalog.ControlWork{}, catalog.ControlNewGrowth, nil, e.create("control/roots/r.pb", chBytes(101, 'r')))); chCheckErr(err, true, errors.TypeResourceExhausted, chRetryable) != "" {
		t.Errorf("TestCHFakeAmbiguousIdentity: growth over the unresolved identity's debt: got %v, want ResourceExhausted", err)
	}

	h.Apply()
	h.Respond(fakeAnswered)
	if msg := chCheckBound(e.d); msg != "" {
		t.Errorf("TestCHFakeAmbiguousIdentity: after the late application: %s", msg)
	}
	if err := c2.Reconcile(ctx, work); err != nil {
		t.Fatalf("TestCHFakeAmbiguousIdentity: Reconcile of the applied identity: %v", err)
	}
	e.refresh(t, c2)
	s = e.d.state()
	switch {
	case e.opState(w.ID) != chCharged:
		t.Errorf("TestCHFakeAmbiguousIdentity: the applied identity is %v, want charged", e.opState(w.ID))
	case s.Debt != 0 || e.d.bound() != chActual(e.fb) || s.Cut.Observed != 200:
		t.Errorf("TestCHFakeAmbiguousIdentity: got debt %d, bound %d and observed %d, want 0, %d and 200", s.Debt, e.d.bound(), s.Cut.Observed, chActual(e.fb))
	}
	if n := e.puts(identity); n != 1 {
		t.Errorf("TestCHFakeAmbiguousIdentity: got %d Puts of the identity, want 1", n)
	}
}

// TestCHFakeExhaustedAttempt is required schedule 2: attempts refused for lack of capacity, repeated with the same or
// new IDs, attempts and budgets, change neither the durable status nor the model, while a begun attempt completes.
// Its rows are successive steps on one scope.
func TestCHFakeExhaustedAttempt(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	e := newCHEnv(t, chTight(570))
	a, b := e.seedTx(), e.seedTx()
	c := e.attach(t)
	e.refresh(t, c)
	// 220 observed + 100 anchor pool, then A's 20 bytes of growth and 200 of budget, leave 30 bytes.
	e.start(t, c, &a, 200)
	status := chTxRel(b.tx, "status.pb")
	cas := func(attempt model.AttemptID, budget int64) catalog.ControlWrite {
		return chW(catalog.ControlWork{Transaction: b.tx, Attempt: attempt}, catalog.ControlNewGrowth, chBegin(budget), e.replace(status, chBytes(80, 'b'), b.status))
	}
	first := cas(1, 200)
	tests := []struct {
		name  string
		write catalog.ControlWrite
	}{
		{name: "Error: B's first attempt", write: first},
		{name: "Error: B's first attempt again under the same ID", write: first},
		{name: "Error: B's first attempt under a new ID", write: cas(1, 200)},
		{name: "Error: B's second attempt", write: cas(2, 200)},
		{name: "Error: B's attempt with a budget that alone would fit", write: cas(1, 15)},
	}

	before := e.d.state()
	for _, test := range tests {
		w := test.write
		w.Put = e.replace(status, chBytes(80, 'b'), b.status)
		_, err := c.Write(ctx, w)
		if msg := chCheckErr(err, true, errors.TypeResourceExhausted, chRetryable); msg != "" {
			t.Errorf("TestCHFakeExhaustedAttempt(%s): %s", test.name, msg)
		}
		if _, ok := e.d.work(w.Work); ok {
			t.Errorf("TestCHFakeExhaustedAttempt(%s): the refused attempt was enrolled", test.name)
		}
		if _, ok := e.d.op(w.ID); ok {
			t.Errorf("TestCHFakeExhaustedAttempt(%s): the refused write was recorded", test.name)
		}
	}
	if got := e.etag(t, status); got != b.status || e.puts(status) != 0 {
		t.Errorf("TestCHFakeExhaustedAttempt: B's status is %s after %d Puts, want %s after none", got, e.puts(status), b.status)
	}
	if after := e.d.state(); after.Settled != before.Settled || after.Debt != before.Debt || after.Reserved != before.Reserved || after.PendingOps != 0 {
		t.Errorf("TestCHFakeExhaustedAttempt: the refusals changed the model from %+v to %+v", before, after)
	}
	terminal := chW(a.work, catalog.ControlRequired, nil, e.replace(chTxRel(a.tx, "status.pb"), chBytes(100, 't'), a.status))
	if _, err := c.Write(ctx, terminal); err != nil {
		t.Errorf("TestCHFakeExhaustedAttempt: A's backed terminal status: %v", err)
	}
	if msg := chCheckBound(e.d); msg != "" {
		t.Errorf("TestCHFakeExhaustedAttempt: %s", msg)
	}
}

// TestCHFakeBackedTerminal is required schedule 3: with new growth, the scope's capacity and the unreserved pending
// limits exhausted and the observation stale, backed terminal status, anchor maintenance, cleanup, lease I/O and
// reconciliation still proceed, while unbacked writes are refused.
func TestCHFakeBackedTerminal(t *testing.T) {
	t.Parallel()

	const (
		roots       = "control/roots/old.pb"
		publication = "control/publication"
	)
	type scope struct {
		e         chEnv
		c         *chClient
		a         chAttempt
		lifetimes blob.ETag
		roots     blob.ETag
	}
	setup := func(t *testing.T) scope {
		e := newCHEnv(t, func(p *chPolicy) {
			chTight(1000)(p)
			p.MaxPendingOps, p.ReservedOps = 4, 2
			p.MaxPendingBytes, p.ReservedBytes = 1000, 500
		})
		a := e.seedTx()
		s := scope{e: e, a: a, lifetimes: e.fb.seed(chLifetimes, chBytes(40, 'l')), roots: e.fb.seed(roots, chBytes(30, 'o'))}
		e.fb.seed(publication, nil)
		s.c = e.attach(t)
		e.refresh(t, s.c)
		e.start(t, s.c, &s.a, 200)
		for _, rel := range []string{"attempts/1/intent.pb", "attempts/1/proposal.pb"} {
			rel = chTxRel(a.tx, rel)
			e.fb.arm(fakeFault{Match: e.fb.on(fakePut, rel), Reply: fakeDropped})
			w := chW(a.work, catalog.ControlNewGrowth, nil, e.create(rel, chBytes(250, 'g')))
			if _, err := s.c.Write(t.Context(), w); e.opState(w.ID) != chPending {
				t.Fatalf("TestCHFakeBackedTerminal: the dropped %s is %v (%v), want pending", rel, e.opState(w.ID), err)
			}
		}
		st := e.d.state()
		if used := st.Cut.Observed + st.Settled - st.Cut.Mark + st.Debt + st.Reserved; used != 1000 || st.PendingOps != 2 || st.PendingBytes != 500 {
			t.Fatalf("TestCHFakeBackedTerminal: setup left %d committed bytes, %d pending operations and %d pending bytes, want 1000, 2 and 500",
				used, st.PendingOps, st.PendingBytes)
		}
		e.fb.clock.Advance(chTTL + time.Second)
		return s
	}
	lease := blob.LeaseID(uuid.New())
	tests := []struct {
		name     string
		do       func(t *testing.T, s scope) error
		wantErr  bool
		wantType errors.Type
	}{
		{
			name: "Success: the attempt's terminal status",
			do: func(t *testing.T, s scope) error {
				_, err := s.c.Write(t.Context(), chW(s.a.work, catalog.ControlRequired, nil, s.e.replace(chTxRel(s.a.tx, "status.pb"), chBytes(100, 't'), s.a.status)))
				return err
			},
		},
		{
			name: "Success: a lifetimes renewal",
			do: func(t *testing.T, s scope) error {
				_, err := s.c.Write(t.Context(), chW(catalog.ControlWork{}, catalog.ControlRequired, nil, s.e.replace(chLifetimes, chBytes(40, 'm'), s.lifetimes)))
				return err
			},
		},
		{
			name: "Success: cleanup deletes",
			do:   func(t *testing.T, s scope) error { return s.c.Delete(t.Context(), s.e.fb.location(roots), s.roots) },
		},
		{
			name: "Success: lease acquisition, renewal and release",
			do: func(t *testing.T, s scope) error {
				loc := s.e.fb.location(publication)
				if _, err := s.c.AcquireLease(t.Context(), blob.LeaseArgs{Location: loc, ID: lease, Duration: 15 * time.Second}); err != nil {
					return err
				}
				if _, err := s.c.RenewLease(t.Context(), loc, lease); err != nil {
					return err
				}
				return s.c.ReleaseLease(t.Context(), loc, lease)
			},
		},
		{
			name: "Success: reconciliation reads the attempt's unresolved writes",
			do:   func(t *testing.T, s scope) error { return s.c.Reconcile(t.Context(), s.a.work) },
		},
		{
			name: "Error: new growth on the stale observation",
			do: func(t *testing.T, s scope) error {
				_, err := s.c.Write(t.Context(), chW(catalog.ControlWork{}, catalog.ControlNewGrowth, nil, s.e.create("control/roots/n.pb", nil)))
				return err
			},
			wantErr: true, wantType: errors.TypeTemporaryUnavailable,
		},
		{
			name: "Error: empty new growth after a refresh, beyond the unreserved pending operations",
			do: func(t *testing.T, s scope) error {
				s.e.refresh(t, s.c)
				_, err := s.c.Write(t.Context(), chW(catalog.ControlWork{}, catalog.ControlNewGrowth, nil, s.e.create("control/roots/n.pb", nil)))
				return err
			},
			wantErr: true, wantType: errors.TypeResourceExhausted,
		},
		{
			name: "Error: a terminal status beyond the attempt's budget",
			do: func(t *testing.T, s scope) error {
				_, err := s.c.Write(t.Context(), chW(s.a.work, catalog.ControlRequired, nil, s.e.replace(chTxRel(s.a.tx, "status.pb"), chBytes(281, 't'), s.a.status)))
				return err
			},
			wantErr: true, wantType: errors.TypeResourceExhausted,
		},
		{
			name: "Error: a required write for an attempt never begun",
			do: func(t *testing.T, s scope) error {
				work := catalog.ControlWork{Transaction: s.a.tx, Attempt: 2}
				_, err := s.c.Write(t.Context(), chW(work, catalog.ControlRequired, nil, s.e.replace(chTxRel(s.a.tx, "status.pb"), chBytes(100, 't'), s.a.status)))
				return err
			},
			wantErr: true, wantType: errors.TypeInvalidArgument,
		},
		{
			name: "Error: lifetimes growth beyond its anchor's pool",
			do: func(t *testing.T, s scope) error {
				_, err := s.c.Write(t.Context(), chW(catalog.ControlWork{}, catalog.ControlRequired, nil, s.e.replace(chLifetimes, chBytes(141, 'm'), s.lifetimes)))
				return err
			},
			wantErr: true, wantType: errors.TypeResourceExhausted,
		},
	}

	for _, test := range tests {
		s := setup(t)
		puts := s.e.puts("")
		err := test.do(t, s)
		if msg := chCheckErr(err, test.wantErr, test.wantType, chAnyPerm); msg != "" {
			t.Errorf("TestCHFakeBackedTerminal(%s): %s", test.name, msg)
			continue
		}
		if test.wantErr && s.e.puts("") != puts {
			t.Errorf("TestCHFakeBackedTerminal(%s): the refused write was sent", test.name)
		}
		if msg := chCheckBound(s.e.d); msg != "" {
			t.Errorf("TestCHFakeBackedTerminal(%s): %s", test.name, msg)
		}
	}
}
