package catalog_test

import (
	"crypto/sha256"
	"testing"
	"uuid"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/sizes"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// TestInspectFirst checks the read-only predecessor and transition checks against a real initialized pool cell.
// Identical bytes at a new ETag cannot satisfy the original If-Match condition, and consuming the body
// cannot change the completion budget already checked on entry.
func TestInspectFirst(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, fault string
		wantErr     bool
	}{
		{"Success: exact first allocation", "", false},
		{"Success: consuming the body cannot replace the original budget", "reset", false},
		{"Error: old ETag even with unchanged bytes", "etag", true},
		{"Error: observed history is not current status", "body", true},
		{"Error: valid status with different revision", "revision", true},
		{"Error: underfunded completion", "budget", true},
		{"Error: historical ID reused", "id", true},
		{"Error: incomplete initialization", "pending", true},
	}
	for _, test := range tests {
		ctx := t.Context()
		rec, sc := slotIdentity(t)
		tx := model.TransactionID(rec.TransactionId)
		data, initial := chMarshal(t, rec), chMarshal(t, chStatusRecord(rec, 0, 0))
		const root = "pool.pb"
		capacity := int64(len(data) + len(initial))
		fb, targets := newFakeBlob(t, "provider", "p"), newFakeBlob(t, sc.Container, sc.Prefix)
		fb.seed(root, chMarshal(t, &dispatch.ScopeCells{FormatVersion: 1, Account: sc.Account, Container: sc.Container, Prefix: sc.Prefix, Capacity: capacity}))
		p := catalog.ProbeScopePool(fb.client("p", 1), targets.client("t", 1), fb.location(root), sc, capacity)
		cell, err := catalog.ProbeOpenCell(p, ctx, tx, capacity)
		if err != nil {
			t.Fatal(err)
		}
		id := uuid.New()
		if _, err := catalog.ProbeBegin(cell, ctx, id, data, int64(len(initial))); err != nil {
			t.Fatal(err)
		}
		if err := catalog.ProbeReconcile(cell, ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := catalog.ProbeComplete(cell, ctx, uuid.New()); err != nil {
			t.Fatal(err)
		}
		if test.fault != "pending" {
			if err := catalog.ProbeReconcile(cell, ctx); err != nil {
				t.Fatal(err)
			}
		}
		rel := chTxRel(tx, "status.pb")
		old, _ := targets.object(rel)
		a := chAttemptStatus(1, chAdmitting, chPendingO)
		a.UpdatedAt = timestamppb.New(targets.clock.Now())
		proposed := chStatusRecord(rec, 1, 1, a)
		if test.fault == "revision" {
			proposed.Revision++
		}
		body := chMarshal(t, proposed)
		const budget = 64 * sizes.MiB
		w := catalog.ControlWrite{ID: uuid.New(), Work: catalog.ControlWork{Transaction: tx, Attempt: 1}, Use: catalog.ControlNewGrowth, Begin: &catalog.ControlCompletionBudget{RetainedBytes: budget},
			Put: blob.PutArgs{Location: targets.location(rel), IfMatch: old.ETag, Body: &chBody{data: body}, Size: int64(len(body)), SHA256: sha256.Sum256(body)}}
		switch test.fault {
		case "etag":
			targets.seed(rel, initial)
		case "body":
			w.Put.IfMatch = targets.seed(rel, body)
		case "budget":
			w.Begin.RetainedBytes--
		case "reset":
			w.Put.Body = budgetResetBody{w.Put.Body, w.Begin}
		case "id":
			w.ID = id
		}
		put := func(r fakeRequest) bool { return r.Op == fakePut }
		before := len(fb.journal(fakeSent, put)) + len(targets.journal(fakeSent, put))
		growth, completion, err := catalog.ProbeInspectFirst(p, ctx, w)
		if test.fault == "reset" && w.Begin.RetainedBytes != 0 {
			t.Fatal("body did not reset the caller's budget")
		}
		after := len(fb.journal(fakeSent, put)) + len(targets.journal(fakeSent, put))
		if (err != nil) != test.wantErr || before != after || (err != nil && (growth != 0 || completion != 0)) || (err == nil && (growth != int64(len(body)-len(initial)) || completion != budget)) {
			t.Fatalf("%s: growth %d, completion %d, writes %d, err %v", test.name, growth, completion, after-before, err)
		}
	}
}
