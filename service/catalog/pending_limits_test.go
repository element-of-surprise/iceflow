package catalog_test

import (
	"strings"
	"testing"
	"uuid"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/proto"
)

// TestPendingLimits recovers an unprovisioned grant after an ambiguous pool CAS. Retained capacity alone could
// fund both cells in every row. The narrower pending policy must survive restart, cover both phases of the first
// grant, and become available for other work only after that grant's settlement is durable.
func TestPendingLimits(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name         string
		ops          uint32
		byteHeadroom int64
	}{
		{"Error: pending count binds despite spare bytes", 1, 10},
		{"Error: pending bytes bind despite spare count", 2, 0},
	}
	for _, test := range tests {
		ctx := t.Context()
		rec, scope := slotIdentity(t)
		tx := model.TransactionID(rec.TransactionId)
		data, status := chMarshal(t, rec), chMarshal(t, chStatusRecord(rec, 0, 0))
		grant := int64(len(data) + len(status))
		capacity := grant + 100
		other := model.TransactionID(strings.Repeat("e", 64))
		const root = "pool.pb"
		fb, targets := newFakeBlob(t, "provider", "p"), newFakeBlob(t, scope.Container, scope.Prefix)
		fb.seed(root, chMarshal(t, &dispatch.ScopeCells{FormatVersion: 1, Account: scope.Account, Container: scope.Container, Prefix: scope.Prefix,
			Capacity: capacity, PendingOperations: proto.Uint32(test.ops), PendingBytes: proto.Int64(grant + test.byteHeadroom)}))
		p := catalog.ProbeScopePool(fb.client("p", 1), targets.client("t", 1), fb.location(root), scope, capacity)
		fb.arm(fakeFault{Match: fb.on(fakePut, root), Reply: fakeLost})
		if _, err := catalog.ProbeOpenCell(p, ctx, tx, grant); err == nil {
			t.Fatal("missing lost allocation response")
		}
		p = catalog.ProbeScopePool(fb.client("restart", 1), targets.client("t2", 1), fb.location(root), scope, capacity)
		refuse := func() {
			t.Helper()
			before, _ := fb.object(root)
			_, err := catalog.ProbeOpenCell(p, ctx, other, 1)
			after, _ := fb.object(root)
			if fakeTypeOf(err) != errors.TypeResourceExhausted || before.ETag != after.ETag {
				t.Fatalf("%s: new grant not refused before dispatch: %v", test.name, err)
			}
		}
		refuse()
		s, err := catalog.ProbeOpenCell(p, ctx, tx, grant)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := catalog.ProbeBegin(s, ctx, uuid.New(), data, int64(len(status))); err != nil {
			t.Fatal(err)
		}
		if err := catalog.ProbeReconcile(s, ctx); err != nil {
			t.Fatal(err)
		}
		refuse()
		if _, err := catalog.ProbeComplete(s, ctx, uuid.New()); err != nil {
			t.Fatal(err)
		}
		if err := catalog.ProbeReconcile(s, ctx); err != nil {
			t.Fatal(err)
		}
		refuse()
		if err := catalog.ProbeSettleCell(p, ctx, tx); err != nil {
			t.Fatal(err)
		}
		if _, err := catalog.ProbeOpenCell(p, ctx, other, 1); err != nil {
			t.Fatalf("%s: final settlement retained pending envelope: %v", test.name, err)
		}
	}
}
