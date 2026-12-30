package catalog_test

import (
	"bytes"
	"crypto/sha256"
	"os"
	"testing"
	"uuid"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// slotIdentity reads a frozen catalog identity, including its scope, request digest and execution mode.
func slotIdentity(t *testing.T) (*storage.IdentityRecord, catalog.Scope) {
	t.Helper()
	data, err := os.ReadFile("testdata/persisted/v1/identity.pb")
	if err != nil {
		t.Fatal(err)
	}
	var rec storage.IdentityRecord
	if err := proto.Unmarshal(data, &rec); err != nil {
		t.Fatal(err)
	}
	sc := rec.GetCatalog()
	return &rec, catalog.Scope{Account: sc.GetAccount(), Container: sc.GetContainer(), Prefix: sc.GetPrefix()}
}

// TestSlotAmbiguousWire rejects a provider record that would otherwise be accepted after protobuf merges two
// singular enrollment messages or silently takes the last observation. Neither recovery nor accounting may use it.
func TestSlotAmbiguousWire(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name        string
		appendField func([]byte) []byte
	}{
		{"Error: merge second enrollment message", func(b []byte) []byte {
			return protowire.AppendBytes(protowire.AppendTag(b, 4, protowire.BytesType), nil)
		}},
		{"Error: overwrite durable observation bit", func(b []byte) []byte {
			return protowire.AppendVarint(protowire.AppendTag(b, 5, protowire.VarintType), 0)
		}},
	}
	for _, test := range tests {
		ctx := t.Context()
		rec, scope := slotIdentity(t)
		tx := model.TransactionID(rec.TransactionId)
		data, status := chMarshal(t, rec), chMarshal(t, chStatusRecord(rec, 0, 0))
		const cell = "cell.pb"
		fb, targets := newFakeBlob(t, "provider", "p"), newFakeBlob(t, scope.Container, scope.Prefix)
		fb.seed(cell, chMarshal(t, &dispatch.IdentitySlot{FormatVersion: 1, Account: scope.Account, Destination: targets.location(chTxRel(tx, "identity.pb")), Capacity: int64(len(data) + len(status))}))
		s := catalog.ProbeSlot(fb.client("p", 1), targets.client("t", 1), fb.location(cell), scope, tx)
		if _, err := catalog.ProbeBegin(s, ctx, uuid.New(), data, int64(len(status))); err != nil {
			t.Fatal(err)
		}
		if err := catalog.ProbeReconcile(s, ctx); err != nil {
			t.Fatal(err)
		}
		obj, _ := fb.object(cell)
		etag := fb.seed(cell, test.appendField(obj.Data))
		before := len(targets.events())
		if err := catalog.ProbeReconcile(s, ctx); fakeTypeOf(err) != errors.TypeCorruptMetadata {
			t.Fatalf("%s: reconcile %v", test.name, err)
		}
		if r, p, b, err := catalog.ProbeCharge(ctx, s); fakeTypeOf(err) != errors.TypeCorruptMetadata || r != 0 || p != 0 || b != 0 {
			t.Fatalf("%s: nonempty charge or wrong refusal: %v", test.name, err)
		}
		after, _ := fb.object(cell)
		if len(targets.events()) != before || after.ETag != etag {
			t.Fatal("malformed cell caused target I/O or cell modification")
		}
	}
}

// TestPendingCellBinding rejects self-consistent provider hashes that describe the wrong transaction or leave
// too little funding to complete. Recovery must not use the matching target bytes to confirm either enrollment.
func TestPendingCellBinding(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		misbind bool
	}{
		{"Error: wrong key with matching body hash", true},
		{"Error: undersized completion with valid identity", false},
	}
	for _, test := range tests {
		ctx := t.Context()
		rec, scope := slotIdentity(t)
		tx := model.TransactionID(rec.TransactionId)
		completion := int64(len(chMarshal(t, chStatusRecord(rec, 0, 0))))
		if test.misbind {
			rec.IdempotencyKey += "x"
		} else {
			completion--
		}
		body := chMarshal(t, rec)
		hash := sha256.Sum256(body)
		fb, targets := newFakeBlob(t, "provider", "p"), newFakeBlob(t, scope.Container, scope.Prefix)
		const cell = "cell.pb"
		rel := chTxRel(tx, "identity.pb")
		ver := fb.seed(cell, chMarshal(t, &dispatch.IdentitySlot{FormatVersion: 1, Account: scope.Account, Destination: targets.location(rel), Capacity: int64(len(body)) + completion,
			Create: &dispatch.IdentityCreate{OperationId: uuid.New().String(), Body: body, Sha256: hash[:], CompletionBytes: completion}}))
		targets.seed(rel, body)
		s := catalog.ProbeSlot(fb.client("p", 1), targets.client("t", 1), fb.location(cell), scope, tx)
		err := catalog.ProbeReconcile(s, ctx)
		after, _ := fb.object(cell)
		if fakeTypeOf(err) != errors.TypeCorruptMetadata || ver != after.ETag || len(targets.journal(fakeSent, nil)) != 0 {
			t.Fatalf("%s: invalid pending enrollment not refused before target read: %v", test.name, err)
		}
	}
}

// TestStatusSlotRestart spends an exact-fit reservation after identity observation, then abandons the completing
// client. Recovery observes or refuses; it cannot reissue a target write, even with a fresh operation ID.
func TestStatusSlotRestart(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name        string
		reply       fakeReply
		enrollFault bool
		advanced    bool
		wantErr     bool
	}{
		{name: "Success: lost status acknowledgement and matching revision zero", reply: fakeLost},
		{name: "Error: status create dropped before application", reply: fakeDropped, wantErr: true},
		{name: "Error: enrollment applied but not acknowledged", enrollFault: true, reply: fakeLost, wantErr: true},
		{name: "Error: status advanced before observation", reply: fakeLost, advanced: true, wantErr: true},
	}
	for _, test := range tests {
		ctx := t.Context()
		rec, scope := slotIdentity(t)
		tx := model.TransactionID(rec.TransactionId)
		data, status := chMarshal(t, rec), chMarshal(t, chStatusRecord(rec, 0, 0))
		cells, targets := newFakeBlob(t, "provider", "slots"), newFakeBlob(t, scope.Container, scope.Prefix)
		rel, statusRel := chTxRel(tx, "identity.pb"), chTxRel(tx, "status.pb")
		const cell = "one.pb"
		capacity := int64(len(data) + len(status))
		cells.seed(cell, chMarshal(t, &dispatch.IdentitySlot{FormatVersion: 1, Account: scope.Account,
			Destination: targets.location(rel), Capacity: capacity}))
		id, statusID := uuid.New(), uuid.New()
		first := catalog.ProbeSlot(cells.client("first", 1), targets.client("first", 1), cells.location(cell), scope, tx)
		if _, err := catalog.ProbeBegin(first, ctx, id, data, int64(len(status)-1)); err == nil {
			t.Fatalf("%s: allowed undersized completion reservation", test.name)
		}
		if _, err := catalog.ProbeBegin(first, ctx, id, data, int64(len(status))); err != nil {
			t.Fatal(err)
		}
		if _, err := catalog.ProbeComplete(first, ctx, statusID); err == nil {
			t.Fatalf("%s: completed before identity observation", test.name)
		}
		if err := catalog.ProbeReconcile(first, ctx); err != nil {
			t.Fatal(err)
		}
		sender := catalog.ProbeSlot(cells.client("sender", 1), targets.client("sender", 1), cells.location(cell), scope, tx)
		if _, err := catalog.ProbeComplete(sender, ctx, id); err == nil {
			t.Fatalf("%s: reused identity operation ID", test.name)
		}
		wantSends := 1
		if test.enrollFault {
			cells.arm(fakeFault{Match: cells.on(fakePut, cell), Reply: test.reply})
			wantSends = 0
		} else {
			targets.arm(fakeFault{Match: targets.on(fakePut, statusRel), Reply: test.reply})
		}
		if _, err := catalog.ProbeComplete(sender, ctx, statusID); err == nil {
			t.Fatalf("%s: ambiguous send acknowledged", test.name)
		}
		if test.advanced {
			targets.seed(statusRel, chMarshal(t, chStatusRecord(rec, 1, 0)))
		}
		read := func() *dispatch.IdentitySlot {
			obj, ok := cells.object(cell)
			var state dispatch.IdentitySlot
			if !ok || proto.Unmarshal(obj.Data, &state) != nil {
				t.Fatalf("%s: missing durable cell", test.name)
			}
			return &state
		}
		pending := read()
		d := sha256.Sum256(status)
		if !pending.Observed || pending.StatusObserved || pending.GetStatus().GetOperationId() != statusID.String() ||
			!bytes.Equal(pending.Status.Body, status) || !bytes.Equal(pending.Status.Sha256, d[:]) ||
			pending.Create.CompletionBytes != int64(len(status)) || pending.Capacity != capacity {
			t.Fatalf("%s: initial status not durably funded and pending", test.name)
		}
		restart := catalog.ProbeSlot(cells.client("restart", 1), targets.client("restart", 1), cells.location(cell), scope, tx)
		if err := catalog.ProbeReconcile(restart, ctx); (err != nil) != test.wantErr {
			t.Fatalf("%s: reconcile: %v", test.name, err)
		}
		if _, err := catalog.ProbeComplete(restart, ctx, uuid.New()); err == nil {
			t.Fatalf("%s: replay accepted", test.name)
		}
		pending.StatusObserved = !test.wantErr
		if !proto.Equal(read(), pending) || len(targets.journal(fakeSent, targets.on(fakePut, statusRel))) != wantSends {
			t.Fatalf("%s: reservation changed, observation incorrect or extra target write", test.name)
		}
	}
}

// TestSlotRetirement loses the reply to the status observation CAS. Fresh clients observe the durable charges,
// never infer a refund from the reply, and can reconcile again without replay or a second refund.
func TestSlotRetirement(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name        string
		reply       fakeReply
		wantRetired bool
	}{
		{"Success: retirement applied before reply was lost", fakeLost, true},
		{"Error: dropped CAS keeps reservation until a new observation succeeds", fakeDropped, false},
	}
	for _, test := range tests {
		ctx := t.Context()
		rec, scope := slotIdentity(t)
		tx := model.TransactionID(rec.TransactionId)
		data := chMarshal(t, rec)
		identity := int64(len(data))
		status := int64(len(chMarshal(t, chStatusRecord(rec, 0, 0))))
		const unused, cell = 37, "one.pb"
		cells, targets := newFakeBlob(t, "provider", "slots"), newFakeBlob(t, scope.Container, scope.Prefix)
		cells.seed(cell, chMarshal(t, &dispatch.IdentitySlot{FormatVersion: 1, Account: scope.Account,
			Destination: targets.location(chTxRel(tx, "identity.pb")), Capacity: identity + status + unused}))
		slot := catalog.ProbeSlot(cells.client("sender", 1), targets.client("sender", 1), cells.location(cell), scope, tx)
		check := func(retained, pending, reserved int64) {
			t.Helper()
			r, p, b, err := catalog.ProbeCharge(ctx, slot)
			if err != nil || r != retained || p != pending || b != reserved {
				t.Fatalf("%s: retained/pending/reserved = %d/%d/%d, %v; want %d/%d/%d", test.name, r, p, b, err, retained, pending, reserved)
			}
		}
		check(0, 0, 0)
		if _, err := catalog.ProbeBegin(slot, ctx, uuid.New(), data, status+unused); err != nil {
			t.Fatal(err)
		}
		check(0, identity, status+unused)
		if err := catalog.ProbeReconcile(slot, ctx); err != nil {
			t.Fatal(err)
		}
		check(identity, 0, status+unused)
		if _, err := catalog.ProbeComplete(slot, ctx, uuid.New()); err != nil {
			t.Fatal(err)
		}
		check(identity, status, unused)
		cells.arm(fakeFault{Match: cells.on(fakePut, cell), Reply: test.reply})
		if err := catalog.ProbeReconcile(slot, ctx); err == nil {
			t.Fatalf("%s: unexpectedly acknowledged CAS", test.name)
		}
		slot = catalog.ProbeSlot(cells.client("restart", 1), targets.client("restart", 1), cells.location(cell), scope, tx)
		if test.wantRetired {
			check(identity+status, 0, 0)
		} else {
			check(identity, status, unused)
		}
		if err := catalog.ProbeReconcile(slot, ctx); err != nil {
			t.Fatal(err)
		}
		settled, _ := cells.object(cell)
		if err := catalog.ProbeReconcile(slot, ctx); err != nil {
			t.Fatal(err)
		}
		check(identity+status, 0, 0)
		final, _ := cells.object(cell)
		if final.ETag != settled.ETag || len(targets.journal(fakeSent, func(r fakeRequest) bool { return r.Op == fakePut })) != 2 {
			t.Fatalf("%s: repeated retirement wrote the cell or replayed a target create", test.name)
		}
	}
}

// enrollmentReply changes the reported version or dispatch flag of a successful write, not its durable effect.
type enrollmentReply struct {
	blob.Store
	tag     blob.ETag
	unsent  bool
	refusal error
}

// Put performs the request once. On success it can return a refusal beside the actual version, clear Dispatched or
// substitute the scripted ETag.
func (s enrollmentReply) Put(ctx context.Context, args blob.PutArgs) (blob.WriteResult, error) {
	res, err := s.Store.Put(ctx, args)
	if err == nil && s.refusal != nil {
		return res, s.refusal
	}
	if err == nil && s.unsent {
		res.Timing.Dispatched = false
	} else if err == nil {
		res.ETag = s.tag
	}
	return res, err
}

// TestIdentitySlotRestart abandons the sending client after a lost or malformed response. Every recovery uses new clients and
// only backend bytes. Neither recovery nor repeating the enrolled ID may physically recreate the identity.
func TestIdentitySlotRestart(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name        string
		reply       fakeReply
		enrollFault bool
		badReceipt  bool
		contradicts bool
		priorTag    bool
		unsent      bool
		conflict    bool
		short       bool
		wantErr     bool
	}{
		{name: "Success: identity applied but response lost", reply: fakeLost},
		{name: "Error: absent identity cannot settle dropped request", reply: fakeDropped, wantErr: true},
		{name: "Error: different identity bytes do not settle request", reply: fakeDropped, conflict: true, wantErr: true},
		{name: "Error: lost enrollment acknowledgement cannot authorize dispatch", reply: fakeLost, enrollFault: true, wantErr: true},
		{name: "Error: unversioned enrollment acknowledgement cannot authorize dispatch", badReceipt: true, wantErr: true},
		{name: "Error: unchanged enrollment version cannot authorize dispatch", badReceipt: true, priorTag: true, wantErr: true},
		{name: "Error: version alongside undispatched timing cannot authorize dispatch", badReceipt: true, unsent: true, wantErr: true},
		{name: "Error: applied enrollment version beside a permanent refusal authorizes no send", badReceipt: true, contradicts: true, wantErr: true},
		{name: "Error: unfunded completion refused before enrollment", short: true},
	}
	for _, test := range tests {
		ctx := t.Context()
		cells := newFakeBlob(t, "provider", "slots")
		identity, scope := slotIdentity(t)
		targets := newFakeBlob(t, scope.Container, scope.Prefix)
		tx := model.TransactionID(identity.TransactionId)
		id := uuid.New()
		data := chMarshal(t, identity)
		reserve := int64(len(chMarshal(t, chStatusRecord(identity, 0, 0))))
		digest := sha256.Sum256(data)
		const cell = "one.pb"
		rel := chTxRel(tx, "identity.pb")
		r := &dispatch.IdentitySlot{FormatVersion: 1, Account: scope.Account, Destination: targets.location(rel),
			Capacity: int64(len(data)) + reserve}
		if test.short {
			r.Capacity--
		}
		initial := cells.seed(cell, chMarshal(t, r))
		var provider blob.Store = cells.client("first", 1)
		refusal := errors.New("scripted refusal after applying enrollment")
		if test.badReceipt {
			receipt := enrollmentReply{Store: provider, unsent: test.unsent}
			if test.contradicts {
				receipt.refusal = errors.E(ctx, errors.CatStorage, errors.TypePreconditionFailed, errors.Join(refusal, errors.ErrPermanent))
			}
			if test.priorTag {
				receipt.tag = initial
			}
			provider = receipt
		} else if test.enrollFault {
			cells.arm(fakeFault{Match: cells.on(fakePut, cell), Reply: test.reply})
		} else if !test.short {
			targets.arm(fakeFault{Match: targets.on(fakePut, rel), Reply: test.reply})
		}
		first := catalog.ProbeSlot(provider, targets.client("first", 1), cells.location(cell), scope, tx)
		if _, err := catalog.ProbeBegin(first, ctx, id, data, reserve); err == nil || test.badReceipt && fakeTypeOf(err) != errors.TypeIndeterminateCommit ||
			test.contradicts && (!errors.Is(err, refusal) || errors.Details(err).GetPermanent()) {
			t.Fatalf("%s: begin returned %v", test.name, err)
		}
		if test.badReceipt {
			events := cells.journal(fakeSent, func(r fakeRequest) bool { return r.Client == "first" })
			if len(events) != 2 || events[0].Request.Op != fakeGet || events[1].Request.Op != fakePut || events[1].Request.IfMatch != initial {
				t.Fatalf("%s: expected one cell read and one conditional enrollment; got %v", test.name, events)
			}
		}
		slot := func() (*dispatch.IdentitySlot, fakeObjectState) {
			obj, ok := cells.object(cell)
			var state dispatch.IdentitySlot
			if !ok || proto.Unmarshal(obj.Data, &state) != nil {
				t.Fatalf("%s: missing or malformed durable cell", test.name)
			}
			return &state, obj
		}
		pending, obj := slot()
		wantSends := 1
		if test.short || test.enrollFault || test.badReceipt {
			wantSends = 0
		}
		sends := func() int { return len(targets.journal(fakeSent, targets.on(fakePut, rel))) }
		if sends() != wantSends {
			t.Fatalf("%s: sent %d target writes, want %d", test.name, sends(), wantSends)
		}
		if test.short {
			if obj.ETag != initial || pending.Create != nil {
				t.Fatalf("%s: unfunded enrollment changed cell", test.name)
			}
			continue
		}
		c := pending.GetCreate()
		if pending.Observed || c.GetOperationId() != id.String() || c.GetCompletionBytes() != reserve ||
			!bytes.Equal(c.GetBody(), data) || !bytes.Equal(c.GetSha256(), digest[:]) {
			t.Fatalf("%s: durable enrollment lost request or reservation", test.name)
		}
		if test.conflict {
			targets.seed(rel, []byte("different bytes"))
		}
		fresh := catalog.ProbeSlot(cells.client("restart", 1), targets.client("restart", 1), cells.location(cell), scope, tx)
		if err := catalog.ProbeReconcile(fresh, ctx); (err != nil) != test.wantErr || test.badReceipt && !blob.MissingObject(err) {
			t.Fatalf("%s: reconciliation: %v", test.name, err)
		}
		if _, err := catalog.ProbeBegin(fresh, ctx, id, data, reserve); err == nil {
			t.Fatalf("%s: repeated operation accepted", test.name)
		}
		after, stored := slot()
		pending.Observed = !test.wantErr
		if sends() != wantSends || !proto.Equal(after, pending) ||
			(stored.ETag == obj.ETag) != test.wantErr {
			t.Fatalf("%s: recovery changed enrollment, incorrectly settled, or replayed a write", test.name)
		}
		if test.badReceipt {
			retained, pendingBytes, reserved, err := catalog.ProbeCharge(ctx, fresh)
			if err != nil || retained != 0 || pendingBytes != int64(len(data)) || reserved != reserve {
				t.Fatalf("%s: retained/pending/reserved %d/%d/%d, %v", test.name, retained, pendingBytes, reserved, err)
			}
		}
	}
}
