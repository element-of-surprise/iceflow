package catalog

import (
	"strings"
	"testing"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// sizeWithCondition adjusts a strong synthetic predecessor condition until the containing fixture has size n.
// The second pass accounts for length-prefix width changes. No such ETag length is claimed for a live service.
func sizeWithCondition(t *testing.T, m proto.Message, condition *string, n int) {
	t.Helper()
	for range 4 {
		if d := n - proto.Size(m); d != 0 {
			width := len(*condition) - 2 + d
			if width < 0 || width > slotLimit {
				t.Fatalf("invalid padding width %d", width)
			}
			*condition = `"` + strings.Repeat("x", width) + `"`
		} else {
			return
		}
	}
	t.Fatalf("cannot size fixture to %d bytes", n)
}

// TestClearReserveWire compares a persisted version-one pool with a test-only nested second-clear projection.
// The old pool fits its own confirmation. Available count, pending bytes, and encoding space are independent:
// the whole record need not fit two confirmed histories even if the second field's framing was included.
func TestClearReserveWire(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		over  int
		count uint32
		short int64
	}{
		{"Success: exact count, bytes and projected wire fit", 0, 1, 0},
		{"Success: count and bytes fit but projected record exceeds ceiling", 1, 1, 0},
		{"Success: wire and count fit but byte envelope is short", 0, 1, 1},
		{"Success: wire and bytes fit but no second slot", 0, 0, 0},
	}
	for _, test := range tests {
		ctx := t.Context()
		cfg := hpConfig{kind: model.KindDrainMember, mode: storage.ExecutionMode_EXECUTION_MODE_PUBLICATION, renew: true}
		f := newHEFixture(t, ctx, cfg, heSucc{kind: cfg.kind, mode: cfg.mode})
		r := f.attempt.Reservation
		installed := int64(len(f.latest))
		f.root.PendingOperations = proto.Uint32(1 + test.count)
		f.root.PendingBytes = proto.Int64(int64(len(r.Body)) + installed - test.short)
		r.Clear = f.clear(true)
		sizeWithCondition(t, r.Clear, &r.Clear.IfMatch, clearLimit)
		sizeWithCondition(t, r, &r.IfMatch, (1<<14)-1)
		second := proto.CloneOf(r.Clear)
		second.OperationId, second.GateLeaseId = hpID(), hpID()
		body, err := proto.Marshal(second)
		if err != nil {
			t.Fatal(err)
		}
		field := protowire.AppendBytes(protowire.AppendTag(nil, 61, protowire.BytesType), body)
		singleSize := proto.Size(r)
		// The second field is hypothetical, confined to a size projection, and never passed to a provider.
		r.ProtoReflect().SetUnknown(field)
		sizeWithCondition(t, f.root, &f.attempt.IfMatch, slotLimit+test.over)
		doubleSize := proto.Size(r)
		if protowire.SizeVarint(uint64(singleSize)) != 2 || protowire.SizeVarint(uint64(doubleSize)) != 3 || doubleSize-singleSize != len(field) {
			t.Fatalf("%s: wrong enclosing reservation widths at %d/%d", test.name, singleSize, doubleSize)
		}
		full, err := proto.Marshal(f.root)
		if err != nil {
			t.Fatal(err)
		}
		r.ProtoReflect().SetUnknown(nil)
		one := proto.Size(f.root)
		if len(full) != slotLimit+test.over || one+len(field) != len(full)-1 || len(body) != clearLimit {
			t.Fatalf("%s: wrong boundary: one %d, field %d, both %d", test.name, one, len(field), len(full))
		}
		r.Clear.Observed = false
		s, p := newHEPool(t, ctx, f)
		old := s.objects[p.root].tag
		if err := p.saveRoot(ctx, old, f.root); err != nil {
			t.Fatalf("%s: version-one save: %v", test.name, err)
		}
		root, tag, _, err := p.load(ctx)
		if err != nil {
			t.Fatal(err)
		}
		_, ops, pending := heBalance(t, ctx, p)
		i, ok := allocationIndex(root, f.tx)
		if !ok {
			t.Fatal("missing ticket allocation")
		}
		if err := checkAllocation(ctx, root.Allocations[i], f.slot); err != nil {
			t.Fatalf("%s: invalid version-one allocation: %v", test.name, err)
		}
		if !proto.Equal(root, f.root) || tag == old || ops != test.count || pending != installed-test.short || s.rootPuts != 1 || s.targetPuts != 0 || s.leases != 0 || s.other != 0 {
			t.Fatalf("%s: ordinary root or free envelopes differ, operations %d, bytes %d", test.name, ops, pending)
		}
	}
}
