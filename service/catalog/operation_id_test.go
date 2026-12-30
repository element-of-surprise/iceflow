package catalog_test

import (
	"testing"
	"uuid"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// TestPoolOperationID uses separate clients on one pool. An ID already enrolled by one transaction cannot
// send through a second, even when the first enrollment CAS has applied but not yet returned to its caller.
func TestPoolOperationID(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name                          string
		overlap, status, secondStatus bool
	}{
		{"Error: previously sent identity ID", false, false, false},
		{"Error: previously sent status ID", false, true, false},
		{"Error: backed status reuses another identity ID", false, false, true},
		{"Error: overlapping enrollments see each other before either can send", true, false, false},
	}
	for _, test := range tests {
		ctx := t.Context()
		first, sc := slotIdentity(t)
		second, _ := slotIdentity(t)
		second.IdempotencyKey += "2"
		two, err := catalog.ProbeIdentityDigest(ctx, second.Catalog, second.Principal, second.IdempotencyKey)
		if err != nil {
			t.Fatal(err)
		}
		second.TransactionId = string(two)
		one := model.TransactionID(first.TransactionId)
		a, b := chMarshal(t, first), chMarshal(t, second)
		as, bs := int64(len(chMarshal(t, chStatusRecord(first, 0, 0)))), int64(len(chMarshal(t, chStatusRecord(second, 0, 0))))
		total := int64(len(a)+len(b)) + as + bs
		const root = "pool.pb"
		fb, targets := newFakeBlob(t, "provider", "p"), newFakeBlob(t, sc.Container, sc.Prefix)
		fb.seed(root, chMarshal(t, &dispatch.ScopeCells{FormatVersion: 1, Account: sc.Account, Container: sc.Container, Prefix: sc.Prefix, Capacity: total}))
		p := catalog.ProbeScopePool(fb.client("first", 1), targets.client("first", 1), fb.location(root), sc, total)
		q := catalog.ProbeScopePool(fb.client("second", 1), targets.client("second", 1), fb.location(root), sc, total)
		x, err := catalog.ProbeOpenCell(p, ctx, one, int64(len(a))+as)
		if err != nil {
			t.Fatal(err)
		}
		y, err := catalog.ProbeOpenCell(q, ctx, two, int64(len(b))+bs)
		if err != nil {
			t.Fatal(err)
		}
		id := uuid.New()
		want := 1
		if test.overlap {
			h := fb.arm(fakeFault{Match: fb.on(fakePut, root+".cells/"+string(one)+".pb"), Hold: true})
			g := context.Pool(ctx).Group()
			var firstErr error
			g.Go(ctx, func(ctx context.Context) error { _, firstErr = catalog.ProbeBegin(x, ctx, id, a, as); return nil })
			h.InFlight()
			h.Apply()
			_, err = catalog.ProbeBegin(y, ctx, id, b, bs)
			h.Respond(fakeAnswered)
			if join := g.Wait(ctx); join != nil || fakeTypeOf(firstErr) != errors.TypeIdempotencyMismatch {
				t.Fatalf("%s: first: %v; join: %v", test.name, firstErr, join)
			}
			want = 0
		} else {
			firstID := id
			if test.status {
				firstID = uuid.New()
			}
			if _, err := catalog.ProbeBegin(x, ctx, firstID, a, as); err != nil {
				t.Fatal(err)
			}
			if test.status {
				if err := catalog.ProbeReconcile(x, ctx); err != nil {
					t.Fatal(err)
				}
				if _, err := catalog.ProbeComplete(x, ctx, id); err != nil {
					t.Fatal(err)
				}
				want = 2
			}
			if test.secondStatus {
				if _, err := catalog.ProbeBegin(y, ctx, uuid.New(), b, bs); err != nil {
					t.Fatal(err)
				}
				if err := catalog.ProbeReconcile(y, ctx); err != nil {
					t.Fatal(err)
				}
				want++
				_, err = catalog.ProbeComplete(y, ctx, id)
			} else {
				_, err = catalog.ProbeBegin(y, ctx, id, b, bs)
			}
		}
		sends := targets.journal(fakeSent, func(r fakeRequest) bool { return r.Op == fakePut })
		if fakeTypeOf(err) != errors.TypeIdempotencyMismatch || len(sends) != want {
			t.Fatalf("%s: %d sends, second enrollment: %v", test.name, len(sends), err)
		}
	}
}
