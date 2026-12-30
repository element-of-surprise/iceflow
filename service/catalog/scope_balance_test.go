package catalog_test

import (
	"strings"
	"testing"
	"uuid"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// TestScopeBalance checks the disjoint balances across two funded cells. During one observation a cell changes
// while the observer is between collections; it must not return even a partial balance.
func TestScopeBalance(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	rec, scope := slotIdentity(t)
	tx := model.TransactionID(rec.TransactionId)
	data, status := chMarshal(t, rec), chMarshal(t, chStatusRecord(rec, 0, 0))
	d, n := int64(len(data)), int64(len(status))
	const root, surplus, other, spare = "pool.pb", 23, 31, 17
	grant := d + n + surplus
	total := grant + other + spare
	fb, targets := newFakeBlob(t, "provider", "p"), newFakeBlob(t, scope.Container, scope.Prefix)
	fb.seed(root, chMarshal(t, &dispatch.ScopeCells{FormatVersion: 1, Account: scope.Account, Container: scope.Container, Prefix: scope.Prefix, Capacity: total}))
	p := catalog.ProbeScopePool(fb.client("p", 1), targets.client("t", 1), fb.location(root), scope, total)
	s, err := catalog.ProbeOpenCell(p, ctx, tx, grant)
	if err != nil {
		t.Fatal(err)
	}
	missing := model.TransactionID(strings.Repeat("f", 64))
	fb.arm(fakeFault{Match: fb.on(fakePut, root), Reply: fakeLost})
	if _, err := catalog.ProbeOpenCell(p, ctx, missing, other); err == nil {
		t.Fatal("missing allocation loss")
	}
	check := func(retained, pending, reserved, held, free int64) {
		t.Helper()
		got, err := catalog.ProbeScopeBalance(ctx, p)
		want := [5]int64{retained, pending, reserved, held, free}
		if got != want || err != nil {
			t.Fatalf("pool balance %v, %v; want %v", got, err, want)
		}
	}
	check(0, 0, 0, grant+other, spare)
	observer := catalog.ProbeScopePool(fb.client("observer", 1), targets.client("unused", 1), fb.location(root), scope, total)
	reads := 0
	isRoot := fb.on(fakeGet, root)
	h := fb.arm(fakeFault{Match: func(r fakeRequest) bool {
		if r.Client != "observer" || !isRoot(r) {
			return false
		}
		reads++
		return reads == 2
	}, Hold: true})
	g := context.Pool(ctx).Group()
	var mixed [5]int64
	var observationErr error
	g.Go(ctx, func(ctx context.Context) error {
		mixed, observationErr = catalog.ProbeScopeBalance(ctx, observer)
		return nil
	})
	h.InFlight()
	_, beginErr := catalog.ProbeBegin(s, ctx, uuid.New(), data, n+surplus)
	h.Apply()
	h.Respond(fakeAnswered)
	if err := g.Wait(ctx); err != nil || fakeTypeOf(observationErr) != errors.TypeTemporaryUnavailable || mixed != [5]int64{} || beginErr != nil {
		t.Fatalf("changing observation: %v, %v; join: %v; begin: %v", mixed, observationErr, err, beginErr)
	}
	check(0, d, n+surplus, other, spare)
	if err := catalog.ProbeReconcile(s, ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := catalog.ProbeComplete(s, ctx, uuid.New()); err != nil {
		t.Fatal(err)
	}
	check(d, n, surplus, other, spare)
	if err := catalog.ProbeReconcile(s, ctx); err != nil {
		t.Fatal(err)
	}
	check(d+n, 0, 0, other+surplus, spare)
	if err := catalog.ProbeSettleCell(p, ctx, tx); err != nil {
		t.Fatal(err)
	}
	check(d+n, 0, 0, other, surplus+spare)
	if _, ok := fb.object(root + ".cells/" + string(missing) + ".pb"); ok {
		t.Fatal("observing balance repaired a missing cell")
	}
}
