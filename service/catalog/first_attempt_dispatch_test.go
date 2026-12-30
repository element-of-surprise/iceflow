package catalog_test

import (
	"crypto/sha256"
	"testing"
	"uuid"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/sizes"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// TestFirstAttemptDispatch restarts from provider records after the enrollment CAS or the original conditional
// status replacement loses its reply. Only exact readback can move growth into retained bytes; the completion
// envelope stays reserved, and neither an old status nor a competing successor authorizes replay.
func TestFirstAttemptDispatch(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, fault    string
		sent, observed bool
	}{
		{"Success: acknowledged conditional replacement", "", true, true},
		{"Success: lost replacement reply and exact successor", "lost", true, true},
		{"Error: lost enrollment reply grants no send", "enroll", false, false},
		{"Error: original version remains", "dropped", true, false},
		{"Error: other version replaces original", "other", true, false},
		{"Error: one byte short of required completion", "short", false, false},
	}
	for _, test := range tests {
		ctx := t.Context()
		rec, sc := slotIdentity(t)
		tx := model.TransactionID(rec.TransactionId)
		data, initial := chMarshal(t, rec), chMarshal(t, chStatusRecord(rec, 0, 0))
		rel := chTxRel(tx, "status.pb")
		const root = "pool.pb"
		const budget = int64(64 * sizes.MiB)
		fb, targets := newFakeBlob(t, "provider", "p"), newFakeBlob(t, sc.Container, sc.Prefix)
		a := chAttemptStatus(1, chAdmitting, chPendingO)
		a.UpdatedAt = timestamppb.New(targets.clock.Now())
		body := chMarshal(t, chStatusRecord(rec, 1, 1, a))
		capacity := budget + int64(len(data)+len(body))
		if test.fault == "short" {
			capacity--
		}
		fb.seed(root, chMarshal(t, &dispatch.ScopeCells{FormatVersion: 1, Account: sc.Account, Container: sc.Container, Prefix: sc.Prefix, Capacity: capacity}))
		p := catalog.ProbeScopePool(fb.client("p", 1), targets.client("t", 1), fb.location(root), sc, capacity)
		base := int64(len(data) + len(initial))
		cell, err := catalog.ProbeOpenCell(p, ctx, tx, base)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := catalog.ProbeBegin(cell, ctx, uuid.New(), data, int64(len(initial))); err != nil {
			t.Fatal(err)
		}
		if err := catalog.ProbeReconcile(cell, ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := catalog.ProbeComplete(cell, ctx, uuid.New()); err != nil {
			t.Fatal(err)
		}
		d := catalog.ProbeIdentityDomain(p)
		if err := catalog.ProbeStartIdentity(d, ctx); err != nil {
			t.Fatal(err)
		}
		c := catalog.ProbeAttachIdentity(d)
		old, _ := targets.object(rel)
		req := catalog.ControlWrite{ID: uuid.New(), Work: catalog.ControlWork{Transaction: tx, Attempt: 1}, Use: catalog.ControlNewGrowth, Begin: &catalog.ControlCompletionBudget{RetainedBytes: budget},
			Put: blob.PutArgs{Location: targets.location(rel), IfMatch: old.ETag, Body: &chBody{data: body}, Size: int64(len(body)), SHA256: sha256.Sum256(body)}}
		before, _ := fb.object(root)
		switch test.fault {
		case "enroll":
			fb.arm(fakeFault{Match: fb.on(fakePut, root), Reply: fakeLost})
		case "lost":
			targets.arm(fakeFault{Match: targets.on(fakePut, rel), Reply: fakeLost})
		case "dropped", "other":
			targets.arm(fakeFault{Match: targets.on(fakePut, rel), Reply: fakeDropped})
		}
		_, err = catalog.ProbeClientWrite(c, ctx, req)
		if (err != nil) != (test.fault != "") {
			t.Fatalf("%s: send %v", test.name, err)
		}
		if test.fault == "other" {
			targets.seed(rel, chMarshal(t, chStatusRecord(rec, 2, 1, a)))
		}
		if err := catalog.ProbeIdentityClose(c, ctx); err != nil {
			t.Fatal(err)
		}
		p = catalog.ProbeScopePool(fb.client("p2", 1), targets.client("t2", 1), fb.location(root), sc, capacity)
		if test.fault == "short" {
			after, _ := fb.object(root)
			if fakeTypeOf(err) != errors.TypeResourceExhausted || after.ETag != before.ETag {
				t.Fatalf("%s: refused after enrollment: %v", test.name, err)
			}
		} else {
			growth := int64(len(body) - len(initial))
			want := [5]int64{base, growth, budget, 0, 0}
			b, err := catalog.ProbeScopeBalance(ctx, p)
			if err != nil || b != want {
				t.Fatalf("%s: before recovery %v, %v", test.name, b, err)
			}
			if err := catalog.ProbeStartIdentity(catalog.ProbeIdentityDomain(p), ctx); (err == nil) != test.observed {
				t.Fatalf("%s: recovery %v", test.name, err)
			}
			if test.observed {
				want[0] += growth
				want[1] = 0
			}
			b, err = catalog.ProbeScopeBalance(ctx, p)
			if err != nil || b != want {
				t.Fatalf("%s: after recovery %v, %v", test.name, b, err)
			}
		}
		events := targets.journal(fakeSent, func(r fakeRequest) bool { return r.Op == fakePut && !r.IfNoneMatch })
		if len(events) > 1 || (len(events) == 1) != test.sent {
			t.Fatalf("%s: unexpected replacement sends: %v", test.name, events)
		}
		if test.sent {
			r := events[0].Request
			if r.IfMatch != old.ETag || r.Digest != req.Put.SHA256 || r.Lease != (blob.LeaseID{}) {
				t.Fatalf("%s: changed request: %+v", test.name, r)
			}
		}
	}
}
