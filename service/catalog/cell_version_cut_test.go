package catalog_test

import (
	"bytes"
	"crypto/sha256"
	"testing"
	"uuid"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/proto"
)

// TestCellVersionCut parks an old sender's cell CAS, post-enrollment root GET, or immutable target Put.
// A change at the canonical root is not an ETag change at either destination and cannot recall an evaluated GET.
func TestCellVersionCut(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		stage   string
		wantErr bool
	}{
		{"Error: separately conditioned cell enrollment applies but old sender cannot dispatch", "cell", true},
		{"Success: previously dispatched identity can still apply under the old grant", "target", false},
		{"Success: an evaluated old root GET permits dispatch after the marker", "read", false},
	}
	for _, test := range tests {
		ctx := t.Context()
		rec, sc := slotIdentity(t)
		tx := model.TransactionID(rec.TransactionId)
		body, status := chMarshal(t, rec), chMarshal(t, chStatusRecord(rec, 0, 0))
		n := int64(len(body) + len(status))
		fb := newFakeBlob(t, sc.Container, sc.Prefix)
		const root = catalog.ProbeCanonicalRoot
		fb.seed(root, canonicalRoot(t, sc, n))
		p, err := catalog.ProbeCanonicalPool(ctx, fakeClients(fb, "old", 1), sc, n)
		if err != nil {
			t.Fatal(err)
		}
		cell, err := catalog.ProbeOpenCell(p, ctx, tx, n)
		if err != nil {
			t.Fatal(err)
		}
		cellRel := root + ".cells/" + string(tx) + ".pb"
		dest := chTxRel(tx, "identity.pb")
		match := fb.on(fakePut, cellRel)
		switch test.stage {
		case "target":
			match = fb.on(fakePut, dest)
		case "read":
			match = fb.on(fakeGet, root)
		}
		empty, _ := fb.object(cellRel)
		mark := len(fb.events())
		held := fb.arm(fakeFault{Match: match, Hold: true})
		id := uuid.New()
		call := chGo(ctx, func() error {
			_, err := catalog.ProbeBegin(cell, ctx, id, body, int64(len(status)))
			return err
		})
		req := held.InFlight()
		before, _ := fb.object(root)
		var record dispatch.ScopeCells
		if err := proto.Unmarshal(before.Data, &record); err != nil {
			t.Fatal(err)
		}
		if len(record.Allocations) != 1 || record.Allocations[0].Transaction != string(tx) || record.Allocations[0].Capacity != n || record.Allocations[0].FinalCharge != 0 {
			t.Fatal("missing unsettled grant")
		}
		priorCell, _ := fb.object(cellRel)
		if (priorCell.ETag != empty.ETag) != (test.stage != "cell") {
			t.Fatalf("%s: wrong held request", test.name)
		}
		var ev fakeEvent
		if test.stage == "read" {
			ev = held.Apply()
			if ev.ETag != before.ETag {
				t.Fatalf("%s: held GET did not read version one", test.name)
			}
		}
		record.FormatVersion = 2
		wire := chMarshal(t, &record)
		marker, err := fb.client("marker", 1).Put(ctx, blob.PutArgs{Location: fb.location(root), IfMatch: before.ETag,
			Size: int64(len(wire)), SHA256: sha256.Sum256(wire), Body: &chBody{data: wire}})
		if err != nil {
			t.Fatal(err)
		}
		cut := len(fb.events())
		if test.stage != "read" {
			ev = held.Apply()
		}
		held.Respond(fakeAnswered)
		err = call.wait(t)
		if msg := rcCheckErr(err, test.wantErr, errors.TypeCorruptMetadata, rcPermanent); msg != "" || ev.Status/100 != 2 || held.Returned() != nil {
			t.Fatalf("%s: physical request %v status %d, old caller %s", test.name, req, ev.Status, msg)
		}
		enrolled, _ := fb.object(cellRel)
		var evidence dispatch.IdentitySlot
		if err := proto.Unmarshal(enrolled.Data, &evidence); err != nil {
			t.Fatal(err)
		}
		r, b, s, err := catalog.ProbeCharge(ctx, cell)
		if evidence.Create.GetOperationId() != id.String() || !bytes.Equal(evidence.Create.Body, body) || evidence.Observed || evidence.Status != nil ||
			enrolled.ETag == empty.ETag || err != nil || r != 0 || b != int64(len(body)) || s != int64(len(status)) {
			t.Fatalf("%s: enrollment or charge changed: (%d,%d,%d) %v", test.name, r, b, s, err)
		}
		applied, exists := fb.object(dest)
		current, _ := fb.object(root)
		writes := cwWrites(fb.events()[mark:], fb.on(fakePut, dest))
		if current.ETag != marker.ETag || !bytes.Equal(current.Data, wire) || exists == test.wantErr ||
			(!test.wantErr && (len(writes) != 1 || !writes[0].Request.IfNoneMatch || !bytes.Equal(applied.Data, body) ||
				(writes[0].Seq > cut) != (test.stage == "read"))) ||
			(test.wantErr && (len(writes) != 0 || req.IfMatch != empty.ETag || enrolled.ETag != ev.ETag)) {
			t.Errorf("%s: unexpected target, root or cell after marker", test.name)
		}
	}
}
