package catalog_test

import (
	"strings"
	"testing"
	"uuid"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/encoding/protowire"
)

// TestScopeCellsCorruption checks that ambiguous or excessive allocation records cannot lead to partial recovery,
// even when a permissive protobuf decode would choose a matching capacity or merge fields.
func TestScopeCellsCorruption(t *testing.T) {
	t.Parallel()
	const root = "pool.pb"
	tests := []struct {
		name string
		edit func([]byte) []byte
	}{
		{"Error: duplicate matching capacity", func(b []byte) []byte {
			return protowire.AppendVarint(protowire.AppendTag(b, 5, protowire.VarintType), 100)
		}},
		{"Error: more than the maximum allocation count", func(b []byte) []byte {
			for range 4097 {
				b = protowire.AppendBytes(protowire.AppendTag(b, 6, protowire.BytesType), nil)
			}
			return b
		}},
		{"Error: truncated allocation record", func(b []byte) []byte {
			return protowire.AppendVarint(protowire.AppendTag(b, 6, protowire.BytesType), 1000)
		}},
		{"Error: duplicate nested allocation capacity", func(b []byte) []byte {
			a := chMarshal(t, &dispatch.CellAllocation{Transaction: strings.Repeat("a", 64), Capacity: 99})
			a = protowire.AppendVarint(protowire.AppendTag(a, 2, protowire.VarintType), 1)
			return protowire.AppendBytes(protowire.AppendTag(b, 6, protowire.BytesType), a)
		}},
	}
	for _, test := range tests {
		fb := newFakeBlob(t, "provider", "p")
		target := newFakeBlob(t, chScope.Container, chScope.Prefix)
		raw := chMarshal(t, &dispatch.ScopeCells{FormatVersion: 1, Account: chScope.Account, Container: chScope.Container,
			Prefix: chScope.Prefix, Capacity: 100})
		original := fb.seed(root, test.edit(raw))
		p := catalog.ProbeScopePool(fb.client("first", 1), target.client("first", 1), fb.location(root), chScope, 100)
		if err := catalog.ProbeRecoverPool(p, t.Context()); fakeTypeOf(err) != errors.TypeCorruptMetadata {
			t.Fatalf("%s: recovery did not refuse corrupt pool: %v", test.name, err)
		}
		if obj, ok := fb.object(root); !ok || obj.ETag != original || len(target.events()) != 0 {
			t.Fatalf("%s: corruption changed root or touched catalog", test.name)
		}
	}
}

// TestScopeCellsRestart checks allocation and cell creation separately across ambiguous provider writes. Only bytes
// in the permanent provider namespace survive the client switch; catalog writes are never necessary for provisioning.
func TestScopeCellsRestart(t *testing.T) {
	t.Parallel()
	const root = "pool.pb"
	tx := model.TransactionID(strings.Repeat("a", 64))
	cell := root + ".cells/" + string(tx) + ".pb"
	tests := []struct {
		name, fault      string
		reply            fakeReply
		funded, existing bool
	}{
		{"Error: lost allocation reply leaves funding but no cell", root, fakeLost, true, false},
		{"Error: malformed allocation acknowledgement leaves funding but no cell", root, fakeAnswered, true, false},
		{"Error: dropped allocation leaves neither funding nor cell", root, fakeDropped, false, false},
		{"Error: lost creation reply leaves funded cell", cell, fakeLost, true, true},
		{"Error: dropped creation leaves funded space for restart", cell, fakeDropped, true, false},
	}
	for _, test := range tests {
		ctx := t.Context()
		fb := newFakeBlob(t, "provider", "p")
		target := newFakeBlob(t, chScope.Container, chScope.Prefix)
		empty := &dispatch.ScopeCells{FormatVersion: 1, Account: chScope.Account, Container: chScope.Container,
			Prefix: chScope.Prefix, Capacity: 100}
		v := fb.seed(root, chMarshal(t, empty))
		var provider blob.Store = fb.client("first", 1)
		if test.reply == fakeAnswered {
			provider = enrollmentReply{Store: provider, tag: v}
		} else {
			fb.arm(fakeFault{Match: fb.on(fakePut, test.fault), Reply: test.reply})
		}
		p := catalog.ProbeScopePool(provider, target.client("first", 1), fb.location(root), chScope, 100)
		if _, err := catalog.ProbeOpenCell(p, ctx, tx, 80); fakeTypeOf(err) != errors.TypeIndeterminateCommit {
			t.Fatalf("%s: expected ambiguous provider write, got %v", test.name, err)
		}
		a, _ := fb.object(root)
		obj, exists := fb.object(cell)
		if (a.ETag != v) != test.funded || exists != test.existing {
			t.Fatalf("%s: unexpected durable state after loss", test.name)
		}
		p = catalog.ProbeScopePool(fb.client("restart", 1), target.client("restart", 1), fb.location(root), chScope, 100)
		if _, err := catalog.ProbeOpenCell(p, ctx, tx, 80); err != nil {
			t.Fatalf("%s: restart: %v", test.name, err)
		}
		after, _ := fb.object(root)
		recovered, ok := fb.object(cell)
		if !ok || (test.funded && after.ETag != a.ETag) || (exists && recovered.ETag != obj.ETag) {
			t.Fatalf("%s: restart lost cell or rewrote durable funding", test.name)
		}
		if _, err := catalog.ProbeOpenCell(p, ctx, tx, 79); fakeTypeOf(err) != errors.TypePreconditionFailed {
			t.Fatalf("%s: existing allocation resized: %v", test.name, err)
		}
		other := model.TransactionID(strings.Repeat("b", 64))
		if _, err := catalog.ProbeOpenCell(p, ctx, other, 21); fakeTypeOf(err) != errors.TypeResourceExhausted {
			t.Fatalf("%s: overbooking not refused: %v", test.name, err)
		}
		if _, err := catalog.ProbeOpenCell(p, ctx, other, 20); err != nil {
			t.Fatalf("%s: exact fit: %v", test.name, err)
		}
		if len(target.journal(fakeSent, func(r fakeRequest) bool { return r.Op != fakeList })) != 0 {
			t.Fatalf("%s: provisioning issued a non-list catalog request", test.name)
		}
	}
}

// TestScopeCellsSettle uses a real slot transition to fund exactly one additional transaction from the surplus.
// Applied and unapplied lost settlement replies must produce different durable balances, never two refunds.
func TestScopeCellsSettle(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name          string
		reply         fakeReply
		wantAvailable bool
	}{
		{"Success: lost settlement acknowledgement already freed surplus", fakeLost, true},
		{"Error: dropped settlement frees nothing until a fresh CAS", fakeDropped, false},
	}
	for _, test := range tests {
		ctx := t.Context()
		rec, scope := slotIdentity(t)
		tx := model.TransactionID(rec.TransactionId)
		data, status := chMarshal(t, rec), chMarshal(t, chStatusRecord(rec, 0, 0))
		const root, surplus = "pool.pb", 41
		total := int64(len(data) + len(status) + surplus)
		fb := newFakeBlob(t, "provider", "p")
		target := newFakeBlob(t, scope.Container, scope.Prefix)
		fb.seed(root, chMarshal(t, &dispatch.ScopeCells{FormatVersion: 1, Account: scope.Account, Container: scope.Container,
			Prefix: scope.Prefix, Capacity: total}))
		p := catalog.ProbeScopePool(fb.client("first", 1), target.client("first", 1), fb.location(root), scope, total)
		s, err := catalog.ProbeOpenCell(p, ctx, tx, total)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := catalog.ProbeBegin(s, ctx, uuid.New(), data, int64(len(status)+surplus)); err != nil {
			t.Fatal(err)
		}
		if err := catalog.ProbeReconcile(s, ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := catalog.ProbeComplete(s, ctx, uuid.New()); err != nil {
			t.Fatal(err)
		}
		if err := catalog.ProbeSettleCell(p, ctx, tx); fakeTypeOf(err) != errors.TypePreconditionFailed {
			t.Fatalf("%s: pending cell returned surplus: %v", test.name, err)
		}
		if err := catalog.ProbeReconcile(s, ctx); err != nil {
			t.Fatal(err)
		}
		fb.arm(fakeFault{Match: fb.on(fakePut, root), Reply: test.reply})
		if err := catalog.ProbeSettleCell(p, ctx, tx); err == nil {
			t.Fatalf("%s: ambiguous settlement acknowledged", test.name)
		}
		p = catalog.ProbeScopePool(fb.client("restart", 1), target.client("restart", 1), fb.location(root), scope, total)
		other := model.TransactionID(strings.Repeat("e", 64))
		_, err = catalog.ProbeOpenCell(p, ctx, other, surplus)
		if (err == nil) != test.wantAvailable || (err != nil && fakeTypeOf(err) != errors.TypeResourceExhausted) {
			t.Fatalf("%s: restart allocation: %v", test.name, err)
		}
		if err := catalog.ProbeSettleCell(p, ctx, tx); err != nil {
			t.Fatal(err)
		}
		if _, err := catalog.ProbeOpenCell(p, ctx, other, surplus); err != nil {
			t.Fatal(err)
		}
		if err := catalog.ProbeSettleCell(p, ctx, tx); err != nil {
			t.Fatal(err)
		}
		if _, err := catalog.ProbeOpenCell(p, ctx, model.TransactionID(strings.Repeat("f", 64)), 1); fakeTypeOf(err) != errors.TypeResourceExhausted {
			t.Fatalf("%s: original records undercharged after repeated settlement: %v", test.name, err)
		}
		fb.remove(root + ".cells/" + string(tx) + ".pb")
		if _, err := catalog.ProbeOpenCell(p, ctx, tx, total); fakeTypeOf(err) != errors.TypeNotFound {
			t.Fatalf("%s: missing settled cell was re-funded: %v", test.name, err)
		}
	}
}

// TestScopeCellsRecover restarts with two allocated cells: one not yet provisioned and one awaiting status
// observation. A lost create response permits settlement only when the expected status is actually present.
func TestScopeCellsRecover(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		reply   fakeReply
		wantErr bool
	}{
		{"Success: response lost after status applied", fakeLost, false},
		{"Error: absent status keeps entire grant charged", fakeDropped, true},
	}
	for _, test := range tests {
		ctx := t.Context()
		rec, scope := slotIdentity(t)
		tx := model.TransactionID(rec.TransactionId)
		first := model.TransactionID(strings.Repeat("0", 64))
		data, status := chMarshal(t, rec), chMarshal(t, chStatusRecord(rec, 0, 0))
		const root, surplus = "pool.pb", 41
		grant := int64(len(data) + len(status) + surplus)
		fb := newFakeBlob(t, "provider", "p")
		target := newFakeBlob(t, scope.Container, scope.Prefix)
		fb.seed(root, chMarshal(t, &dispatch.ScopeCells{FormatVersion: 1, Account: scope.Account, Container: scope.Container,
			Prefix: scope.Prefix, Capacity: grant + 1}))
		p := catalog.ProbeScopePool(fb.client("first", 1), target.client("first", 1), fb.location(root), scope, grant+1)
		fb.arm(fakeFault{Match: fb.on(fakePut, root), Reply: fakeLost})
		if _, err := catalog.ProbeOpenCell(p, ctx, first, 1); err == nil {
			t.Fatal("missing allocation loss")
		}
		s, err := catalog.ProbeOpenCell(p, ctx, tx, grant)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := catalog.ProbeBegin(s, ctx, uuid.New(), data, int64(len(status)+surplus)); err != nil {
			t.Fatal(err)
		}
		if err := catalog.ProbeReconcile(s, ctx); err != nil {
			t.Fatal(err)
		}
		target.arm(fakeFault{Match: target.on(fakePut, chTxRel(tx, "status.pb")), Reply: test.reply})
		if _, err := catalog.ProbeComplete(s, ctx, uuid.New()); err == nil {
			t.Fatal("missing target loss")
		}
		p = catalog.ProbeScopePool(fb.client("restart", 1), target.client("restart", 1), fb.location(root), scope, grant+1)
		if err := catalog.ProbeRecoverPool(p, ctx); (err != nil) != test.wantErr {
			t.Fatalf("%s: recover: %v", test.name, err)
		}
		if _, ok := fb.object(root + ".cells/" + string(first) + ".pb"); !ok {
			t.Fatalf("%s: did not recover missing funded cell", test.name)
		}
		other := model.TransactionID(strings.Repeat("f", 64))
		_, err = catalog.ProbeOpenCell(p, ctx, other, surplus)
		if (err != nil) != test.wantErr || (err != nil && fakeTypeOf(err) != errors.TypeResourceExhausted) {
			t.Fatalf("%s: surplus available incorrectly: %v", test.name, err)
		}
		before, _ := fb.object(root)
		err = catalog.ProbeRecoverPool(p, ctx)
		after, _ := fb.object(root)
		if (err != nil) != test.wantErr || before.ETag != after.ETag ||
			len(target.journal(fakeSent, func(r fakeRequest) bool { return r.Op == fakePut })) != 2 {
			t.Fatalf("%s: repeated recovery changed root or replayed a create: %v", test.name, err)
		}
	}
}

// TestScopeCellsRace holds one pool CAS until another client has taken the same capacity. The stale CAS cannot
// provision a cell and a fresh admission must refuse the overbooking without another physical write.
func TestScopeCellsRace(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	const root = "pool.pb"
	fb := newFakeBlob(t, "provider", "p")
	target := newFakeBlob(t, chScope.Container, chScope.Prefix)
	fb.seed(root, chMarshal(t, &dispatch.ScopeCells{FormatVersion: 1, Account: chScope.Account, Container: chScope.Container,
		Prefix: chScope.Prefix, Capacity: 100}))
	p := catalog.ProbeScopePool(fb.client("first", 1), target.client("first", 1), fb.location(root), chScope, 100)
	q := catalog.ProbeScopePool(fb.client("second", 1), target.client("second", 1), fb.location(root), chScope, 100)
	a, b := model.TransactionID(strings.Repeat("a", 64)), model.TransactionID(strings.Repeat("b", 64))
	held := fb.arm(fakeFault{Match: fb.on(fakePut, root), Hold: true})
	g := context.Pool(ctx).Group()
	g.Go(ctx, func(ctx context.Context) error {
		_, err := catalog.ProbeOpenCell(p, ctx, a, 60)
		return err
	})
	held.InFlight()
	_, win := catalog.ProbeOpenCell(q, ctx, b, 60)
	held.Apply()
	held.Respond(fakeAnswered)
	loss := g.Wait(ctx)
	if win != nil || loss == nil {
		t.Fatalf("overlapping allocation CAS: winner %v, loser %v", win, loss)
	}
	if _, err := catalog.ProbeOpenCell(p, ctx, a, 60); fakeTypeOf(err) != errors.TypeResourceExhausted {
		t.Fatalf("fresh read admitted unfunded cell: %v", err)
	}
	if _, ok := fb.object(root + ".cells/" + string(a) + ".pb"); ok {
		t.Fatal("stale client provisioned a cell")
	}
}
