package catalog

import (
	"bytes"
	"math"
	"testing"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/proto"
)

// TestWriterCleanupBounds checks structural refusals separately from a validated insertion. A caller cannot
// treat an unsupported projection as a partial cleanup allowance, or malformed predecessor bytes as a shortfall.
func TestWriterCleanupBounds(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, change string
		wantErr      bool
	}{
		{"Success: separate clearance uses the final registry revision", "exact", false},
		{"Error: clearance would wrap the registry revision", "short", true},
		{"Error: unrelated closed row would be pruned", "closed", true},
		{"Error: there is no installed ticket", "missing", true},
		{"Error: malformed predecessor is not a capacity shortfall", "malformed", true},
	}
	for _, test := range tests {
		ctx := t.Context()
		f := newHPFixture(t, ctx, hpConfig{kind: model.KindDrainMember, mode: storage.ExecutionMode_EXECUTION_MODE_PUBLICATION, reader: true})
		var r storage.LifetimesRecord
		if err := decodeRecord(ctx, f.latest, &r); err != nil {
			t.Fatal(err)
		}
		switch test.change {
		case "exact", "short":
			r.Revision = math.MaxUint64 - 3
			if test.change == "short" {
				r.Revision++
			}
		case "closed":
			r.Registrations[0].State = storage.RegistrationState_REGISTRATION_STATE_CLOSED
		case "missing":
			r.Reservation = nil
		}
		body := hpEncode(t, ctx, &r)
		kind := errors.TypeUnsupportedOperation
		if test.change == "malformed" {
			body, kind = []byte{0xff}, errors.TypeCorruptMetadata
		}
		got, err := writerCleanup(ctx, body)
		if (err != nil) != test.wantErr || test.wantErr && (got != (writerCleanupSize{}) || kindOf(err) != kind || !errors.Is(err, errors.ErrPermanent)) ||
			!test.wantErr && (got.clear == 0 || got.remove <= got.clear || got.combined != got.clear) {
			t.Fatalf("%s: wrong cleanup projection: %+v, %v", test.name, got, err)
		}
	}
}

// TestWriterRegistryRoom compares writer insertion and NEW status sizes with v1 pending room and the space
// left by its completion projection. Removing just the writer can exceed the ticket PUT even without a change
// to any other row. It compares retained needs with the existing pool balance but neither reserves nor releases funds.
func TestWriterRegistryRoom(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name        string
		before      uint64
		renew       bool
		removalOver int
		tightRoot   bool
	}{
		{"Success: removing the writer normally restores the ticket body size", 3, false, 0, false},
		{"Success: removal at revision 127 still fits the original ticket body size", 124, false, 0, false},
		{"Success: removing the writer crosses the one-byte revision boundary", 125, false, 1, false},
		{"Success: the insertion itself crosses the one-byte revision boundary", 126, false, 1, false},
		{"Success: removing the writer crosses the boundary after a renewal", 124, true, 1, false},
		{"Success: two mutable bodies fit pending capacity but not the completion-sized root", 3, false, 0, true},
	}
	for _, test := range tests {
		ctx := t.Context()
		cfg := hpConfig{kind: model.KindDrainMember, mode: storage.ExecutionMode_EXECUTION_MODE_PUBLICATION, revision: test.before, renew: test.renew}
		f := newHEFixture(t, ctx, cfg, heSucc{kind: cfg.kind, mode: cfg.mode})
		f.attempt.Terminal, f.status = nil, f.admitting
		m, base := f.manifest(t, ctx, hpWriter, true)
		v := f.intent(t, ctx, m, base, hpID(), f.holder, true)
		f.addRoots(m)
		g := hpReader(m, base, v)
		g.Kind = storage.RegistrationKind_REGISTRATION_KIND_WRITER
		ticketSize := len(f.attempt.Reservation.Body)
		if len(f.latest) != ticketSize {
			t.Fatalf("%s: latest ticket does not match the v1 envelope length", test.name)
		}
		f.root.PendingOperations = proto.Uint32(2)
		f.root.PendingBytes = proto.Int64(int64(len(f.admitting)+ticketSize) + attemptBudget)
		if test.tightRoot {
			// A synthetic long strong condition sizes this fixture; this is not a service ETag length claim.
			f.root.PendingOperations, f.root.PendingBytes = proto.Uint32(4), proto.Int64(f.root.Capacity)
			for range 3 {
				d := slotLimit - completionSize(f.root)
				if d == 0 {
					break
				}
				sizeWithCondition(t, f.root, &f.attempt.IfMatch, proto.Size(f.root)+d)
			}
		}
		s, p := newHEPool(t, ctx, f)
		root, _, room, err := p.loadRoom(ctx)
		if err != nil {
			t.Fatalf("%s: load: %v", test.name, err)
		}
		var reg storage.LifetimesRecord
		if err := decodeRecord(ctx, f.latest, &reg); err != nil {
			t.Fatal(err)
		}
		before := proto.CloneOf(&reg)
		reg.Registrations = []*storage.Registration{g}
		reg.Revision++
		insert := hpEncode(t, ctx, &reg)
		original, reads := proto.CloneOf(root), s.reads
		unconfirmed := proto.CloneOf(root)
		unconfirmed.CursorRoots[0].Intent.Observed = false
		proposal := writerProposal{tx: f.tx, body: insert}
		if got, err := p.measureWriter(ctx, unconfirmed, proposal); kindOf(err) != errors.TypeTemporaryUnavailable || got != (writerFootprint{}) {
			t.Fatalf("%s: unobserved intent yielded partial sizing: %+v, %v", test.name, got, err)
		}
		fp, err := p.measureWriter(ctx, root, proposal)
		if err != nil {
			t.Fatalf("%s: candidate comparison: %v", test.name, err)
		}
		var st storage.StatusRecord
		if err := decodeRecord(ctx, f.admitting, &st); err != nil {
			t.Fatal(err)
		}
		st.Revision++
		a := st.Attempts[0]
		a.Phase, a.UpdatedAt = storage.AttemptPhase_ATTEMPT_PHASE_NEW, v.CreatedAt
		a.Execution = &storage.AttemptExecution{RegistrationId: g.Id, BaseEtag: v.BaseEtag, Intent: g.Attempt.Intent}
		statusBytes := len(hpEncode(t, ctx, &st))
		// All existing operations are confirmed and the cells settled. Only the absent terminal and clear
		// still need encoding space. Marshal their padded v1 shape independently of the size projection.
		projected := proto.CloneOf(root)
		i, _ := allocationIndex(projected, f.tx)
		first := projected.Allocations[i].FirstAttempt
		first.Terminal = &dispatch.AttemptTerminal{Body: make([]byte, failureLimit)}
		first.Reservation.Clear = &dispatch.RegistryClear{Sha256: make([]byte, clearLimit)}
		encoded, err := proto.Marshal(projected)
		if err != nil {
			t.Fatal(err)
		}
		if !proto.Equal(original, root) || reads != s.reads || fp.registryBytes != int64(len(insert)) || fp.registryGrowth != int64(len(insert)-ticketSize) ||
			fp.statusBytes != int64(statusBytes) || fp.statusGrowth != int64(statusBytes-len(f.admitting)) ||
			fp.rootRoom != int64(slotLimit-len(encoded)) || fp.rootRoom >= int64(slotLimit-proto.Size(root)) {
			t.Fatalf("%s: wrong full bodies or retained deltas: %+v", test.name, fp)
		}
		reg.Registrations = nil
		reg.Revision++
		remove := hpEncode(t, ctx, &reg)
		before.Revision += 2
		combined := proto.CloneOf(&reg)
		combined.Reservation = nil
		bothBytes := hpEncode(t, ctx, combined)
		combined.Revision++
		clearBytes := hpEncode(t, ctx, combined)
		if fp.cleanup != (writerCleanupSize{remove: int64(len(remove)), clear: int64(len(clearBytes)), combined: int64(len(bothBytes))}) {
			t.Fatalf("%s: wrong cleanup sizes: %+v", test.name, fp.cleanup)
		}
		free, ops, pending := room.free, room.operations, room.bytes
		wantPending := int64(len(insert)+statusBytes-ticketSize) + 2*maxRecordBytes
		funding, err := pendingWriter(ctx, fp)
		if err != nil || funding.operations != 3 || funding.bytes != wantPending {
			t.Fatalf("%s: wrong incremental pending projection: %+v, want 3/%d: %v", test.name, funding, wantPending, err)
		}
		retained, err := retainedWriter(ctx, fp)
		if err != nil {
			t.Fatalf("%s: retained sizing: %v", test.name, err)
		}
		balance, err := p.observe(ctx)
		if err != nil {
			t.Fatalf("%s: observing actual v1 charges: %v", test.name, err)
		}
		if retained.registryNeed != int64(max(len(insert), len(remove), len(clearBytes), len(bothBytes))-ticketSize) ||
			retained.statusCreditAfterNEW+int64(statusBytes) != balance.reserved+int64(len(f.admitting)) ||
			balance.free != free || balance.free < retained.registryNeed {
			t.Fatalf("%s: retained targets lost or duplicated credit: %+v, %v", test.name, retained, err)
		}
		if test.tightRoot {
			if ops != 2 || pending < fp.registryBytes+fp.statusBytes || fp.rootRoom != 0 {
				t.Fatalf("%s: wrong independent limits: %+v, free ops/bytes %d/%d", test.name, fp, ops, pending)
			}
		} else if ops != 0 || pending != 0 {
			t.Fatalf("%s: v1 pending grants not exhausted: %d/%d", test.name, ops, pending)
		}
		if len(remove)-ticketSize != test.removalOver ||
			!proto.Equal(before, &reg) || bytes.Equal(remove, f.latest) || len(insert) <= len(remove) ||
			s.rootPuts != 0 || s.targetPuts != 0 {
			t.Fatalf("%s: ticket/insert/remove=%d/%d/%d, available retained/ops/pending=%d/%d/%d",
				test.name, ticketSize, len(insert), len(remove), free, ops, pending)
		}
	}
}
