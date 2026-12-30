package catalog_test

// Self-checks that a retired identity initialization, Work{T, 0}, begins again only on a fresh Begin admitted
// normally, so a valid repeated Identify of its transaction stays valid, while every other write of the retired work
// stays refused and a repeated ID still returns its recorded outcome. They drive the TEST-ONLY fake directly and are
// not evidence about the catalog runtime.

import (
	"testing"
	"time"

	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// chReinitWrite is the write a row sends to a retired identity initialization.
type chReinitWrite uint8

const (
	// chReinitBegin is a fresh Begin with a new create of the transaction.
	chReinitBegin chReinitWrite = iota + 1
	// chReinitGrowth is the same create as new growth without a Begin.
	chReinitGrowth
	// chReinitRequired is the same create as a required write.
	chReinitRequired
	// chReinitRepeat repeats the ID of the identity create that began the work before it retired.
	chReinitRepeat
)

// chReinitSize is the size of a create a row sends.
const chReinitSize = 10

// TestCHFakeReinit retires an identity initialization on its matching identity and status, then sends it one write.
func TestCHFakeReinit(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		write chReinitWrite
		// over is how many bytes a fresh Begin's budget asks beyond what capacity can fund exactly.
		over int64
		// stale lets the cut age past its TTL before the write.
		stale bool
		// begun first begins the work again with an exact-fit fresh Begin that applies.
		begun bool
		// reconcile reconciles the work again after the write.
		reconcile bool
		wantErr   bool
		wantType  errors.Type
		wantPerm  chPerm
		// wantBegun expects the write to begin the work again with its budget.
		wantBegun bool
	}{
		{
			name:  "Success: a fresh Begin funded exactly by capacity begins the retired initialization again",
			write: chReinitBegin, wantBegun: true,
		},
		{
			name:  "Error: a fresh Begin one byte beyond what capacity funds is refused and the work stays retired",
			write: chReinitBegin, over: 1, wantErr: true, wantType: errors.TypeResourceExhausted,
		},
		{
			name:  "Error: a fresh Begin on a cut older than its TTL is refused and the work stays retired",
			write: chReinitBegin, stale: true, wantErr: true, wantType: errors.TypeTemporaryUnavailable,
		},
		{
			name:  "Error: new growth without a Begin is refused unsent",
			write: chReinitGrowth, wantErr: true, wantType: errors.TypeInvalidArgument, wantPerm: chPermanent,
		},
		{
			name:  "Error: a required write is refused unsent",
			write: chReinitRequired, wantErr: true, wantType: errors.TypeInvalidArgument, wantPerm: chPermanent,
		},
		{
			name:  "Success: repeating the identity create's ID returns its recorded result unsent and begins nothing",
			write: chReinitRepeat,
		},
		{
			name:  "Success: repeating the identity create's ID after the work began again returns its recorded result unsent",
			write: chReinitRepeat, begun: true,
		},
		{
			name:  "Success: Reconcile retires the initialization again once the fresh Begin's create applied",
			write: chReinitBegin, reconcile: true, wantBegun: true,
		},
	}

	for _, test := range tests {
		ctx := t.Context()
		e := newCHEnv(t, nil)
		c := e.attach(t)
		e.refresh(t, c)
		tx := chNewTx()
		work := catalog.ControlWork{Transaction: tx}
		id := chIdentityRecord(tx)
		identity, status := chMarshal(t, id), chMarshal(t, chStatusRecord(id, 1, 0))
		// The budget is twice the status create's, so a part is left to retire.
		begin := chW(work, catalog.ControlNewGrowth, chBegin(2*int64(len(status))), e.create(chTxRel(tx, "identity.pb"), identity))
		began := e.write(t, c, begin)
		e.write(t, c, chW(work, catalog.ControlRequired, nil, e.create(chTxRel(tx, "status.pb"), status)))
		if err := c.Reconcile(ctx, work); err != nil {
			t.Errorf("TestCHFakeReinit(%s): precondition: Reconcile: %v", test.name, err)
			continue
		}
		if w, _ := e.d.work(work); !w.Retired || w.Remaining != 0 {
			t.Errorf("TestCHFakeReinit(%s): precondition: the initialization is retired %t with %d left, want retired with none", test.name, w.Retired, w.Remaining)
			continue
		}
		// exact is the largest budget a fresh Begin of a chReinitSize create can be funded with now.
		exact := func() int64 {
			s := e.d.state()
			return e.d.policy.Capacity - (s.Cut.Observed + s.Settled - s.Cut.Mark + s.Debt + s.Reserved) - chReinitSize
		}
		fresh := func(rel string, budget int64) catalog.ControlWrite {
			return chW(work, catalog.ControlNewGrowth, chBegin(budget), e.create(chTxRel(tx, rel), chBytes(chReinitSize, 'r')))
		}
		if test.begun {
			if _, err := c.Write(ctx, fresh("first.pb", exact())); err != nil {
				t.Errorf("TestCHFakeReinit(%s): precondition: the first fresh Begin: %v", test.name, err)
				continue
			}
		}

		before, prior, puts := chLedger(e.d.state()), func() chWork { w, _ := e.d.work(work); return w }(), e.puts("")
		var w catalog.ControlWrite
		var budget int64
		switch test.write {
		case chReinitBegin:
			budget = exact() + test.over
			w = fresh("reinit.pb", budget)
		case chReinitGrowth:
			w = chW(work, catalog.ControlNewGrowth, nil, e.create(chTxRel(tx, "reinit.pb"), chBytes(chReinitSize, 'r')))
		case chReinitRequired:
			w = chW(work, catalog.ControlRequired, nil, e.create(chTxRel(tx, "reinit.pb"), chBytes(chReinitSize, 'r')))
		case chReinitRepeat:
			w = begin
			w.Put.Body = &chBody{data: identity}
		}
		if test.stale {
			e.fb.clock.Advance(e.d.policy.CutTTL + time.Second)
		}
		res, err := c.Write(ctx, w)
		if msg := chCheckErr(err, test.wantErr, test.wantType, test.wantPerm); msg != "" {
			t.Errorf("TestCHFakeReinit(%s): %s", test.name, msg)
		}
		if _, recorded := e.d.op(w.ID); recorded == test.wantErr {
			t.Errorf("TestCHFakeReinit(%s): the write is recorded %t, want %t", test.name, recorded, !test.wantErr)
		}
		if test.write == chReinitRepeat && res.ETag != began.ETag {
			t.Errorf("TestCHFakeReinit(%s): the repeat returned ETag %s, want the recorded %s", test.name, res.ETag, began.ETag)
		}
		wantPuts, want, wantWork := 0, before, prior
		if test.wantBegun {
			wantPuts = 1
			want.Reserved += budget
			want.Settled += chReinitSize
			wantWork = chWork{Remaining: budget, Begins: prior.Begins + 1}
		}
		if n := e.puts("") - puts; n != wantPuts {
			t.Errorf("TestCHFakeReinit(%s): sent %d Puts, want %d", test.name, n, wantPuts)
		}
		if got := chLedger(e.d.state()); !chSameLedger(got, want) {
			t.Errorf("TestCHFakeReinit(%s): got accounting %+v, want %+v", test.name, got, want)
		}
		if got, _ := e.d.work(work); got != wantWork {
			t.Errorf("TestCHFakeReinit(%s): got the initialization %+v, want %+v", test.name, got, wantWork)
		}
		if msg := chCheckBound(e.d); msg != "" {
			t.Errorf("TestCHFakeReinit(%s): %s", test.name, msg)
		}

		if test.reconcile {
			if err := c.Reconcile(ctx, work); err != nil {
				t.Errorf("TestCHFakeReinit(%s): the second Reconcile: %v", test.name, err)
			}
			want.Reserved -= budget
			if got := chLedger(e.d.state()); !chSameLedger(got, want) {
				t.Errorf("TestCHFakeReinit(%s): after the second Reconcile got accounting %+v, want %+v", test.name, got, want)
			}
			if got, _ := e.d.work(work); !got.Retired || got.Remaining != 0 {
				t.Errorf("TestCHFakeReinit(%s): the second Reconcile left the initialization retired %t with %d left, want retired with none", test.name, got.Retired, got.Remaining)
			}
			if msg := chCheckBound(e.d); msg != "" {
				t.Errorf("TestCHFakeReinit(%s): after the second Reconcile: %s", test.name, msg)
			}
		}
		for _, v := range chUnverifiedReads(e.fb) {
			t.Errorf("TestCHFakeReinit(%s): %s", test.name, v)
		}
	}
}
