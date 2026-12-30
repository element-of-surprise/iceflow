package catalog_test

import (
	"strings"
	"testing"
	"uuid"

	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// TestColdProvisionRace delivers a genuine missing-cell response after a peer has provisioned that same
// funded cell and dispatched its identity or initial status. Only exact status readback allows settlement.
// A still-absent identity can pass canonical recovery only through a fresh inventory. No create is replayed.
func TestColdProvisionRace(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		identity bool
		reply    fakeReply
		wantErr  bool
	}{
		{"Success: peer status applied before missing reply returned", false, fakeLost, false},
		{"Error: peer status remains absent when missing reply returns", false, fakeDropped, true},
		{"Success: peer identity applied before missing reply returned", true, fakeLost, false},
		{"Success: still-absent identity requires fresh inventory", true, fakeDropped, false},
	}
	for _, test := range tests {
		ctx := t.Context()
		rec, scope := slotIdentity(t)
		tx := model.TransactionID(rec.TransactionId)
		body, status := chMarshal(t, rec), chMarshal(t, chStatusRecord(rec, 0, 0))
		n := int64(len(body) + len(status))
		fb := newFakeBlob(t, scope.Container, scope.Prefix)
		root := catalog.ProbeCanonicalRoot
		fb.seed(root, canonicalRoot(t, scope, n))
		peer, err := catalog.ProbeCanonicalPool(ctx, fakeClients(fb, "peer", 1), scope, n)
		if err != nil {
			t.Fatal(err)
		}
		fb.arm(fakeFault{Match: fb.on(fakePut, root), Reply: fakeLost})
		if _, err := catalog.ProbeOpenCell(peer, ctx, tx, n); fakeTypeOf(err) != errors.TypeIndeterminateCommit {
			t.Fatalf("%s: expected lost grant acknowledgement: %v", test.name, err)
		}
		cold, err := catalog.ProbeCanonicalPool(ctx, fakeClients(fb, "cold", 1), scope, n)
		if err != nil {
			t.Fatal(err)
		}
		cellName := root + ".cells/" + string(tx) + ".pb"
		h := fb.arm(fakeFault{Match: fb.on(fakeGet, cellName), Hold: true})
		g := context.Pool(ctx).Group()
		var recoveryErr error
		g.Go(ctx, func(ctx context.Context) error {
			recoveryErr = catalog.ProbeStartIdentity(catalog.ProbeIdentityDomain(cold), ctx)
			return recoveryErr
		})
		h.InFlight()
		if reply := h.Apply(); reply.Status != 404 {
			t.Fatalf("%s: first cell GET returned %d, want 404", test.name, reply.Status)
		}
		cell, err := catalog.ProbeOpenCell(peer, ctx, tx, n)
		if err != nil {
			t.Fatal(err)
		}
		name := chTxRel(tx, "status.pb")
		if test.identity {
			name = chTxRel(tx, "identity.pb")
			fb.arm(fakeFault{Match: fb.on(fakePut, name), Reply: test.reply})
			_, err = catalog.ProbeBegin(cell, ctx, uuid.New(), body, int64(len(status)))
		} else {
			if _, err := catalog.ProbeBegin(cell, ctx, uuid.New(), body, int64(len(status))); err != nil {
				t.Fatal(err)
			}
			if err := catalog.ProbeReconcile(cell, ctx); err != nil {
				t.Fatal(err)
			}
			fb.arm(fakeFault{Match: fb.on(fakePut, name), Reply: test.reply})
			_, err = catalog.ProbeComplete(cell, ctx, uuid.New())
		}
		if fakeTypeOf(err) != errors.TypeIndeterminateCommit {
			t.Fatalf("%s: expected ambiguous peer create: %v", test.name, err)
		}
		before, _ := fb.object(root)
		beforeCell, _ := fb.object(cellName)
		list := func(r fakeRequest) bool { return r.Op == fakeList && strings.HasPrefix(r.Client, "cold-") }
		lists := len(fb.journal(fakeSent, list))
		reads := len(fb.journal(fakeSent, fb.on(fakeGet, name)))
		h.Respond(fakeAnswered)
		err = g.Wait(ctx)
		after, _ := fb.object(root)
		afterCell, _ := fb.object(cellName)
		gotReads := len(fb.journal(fakeSent, fb.on(fakeGet, name))) - reads
		idSends := len(fb.journal(fakeSent, fb.on(fakePut, chTxRel(tx, "identity.pb"))))
		statusSends := len(fb.journal(fakeSent, fb.on(fakePut, chTxRel(tx, "status.pb"))))
		wantStatusSends := 1
		if test.identity {
			wantStatusSends = 0
		}
		wantList := test.identity && test.reply == fakeDropped
		listed := len(fb.journal(fakeSent, list)) != lists
		if (err != nil) != test.wantErr || (test.wantErr && !blob.MissingObject(recoveryErr)) ||
			(before.ETag != after.ETag) != (!test.identity && !test.wantErr) ||
			(beforeCell.ETag != afterCell.ETag) != (test.reply == fakeLost) ||
			listed != wantList || gotReads != 1 || idSends != 1 || statusSends != wantStatusSends {
			t.Errorf("%s: recovery %v; funding %s -> %s, cell %s -> %s; listed %t, reads %d, identity/status sends %d/%d",
				test.name, err, before.ETag, after.ETag, beforeCell.ETag, afterCell.ETag, listed, gotReads, idSends, statusSends)
		}
	}
}
