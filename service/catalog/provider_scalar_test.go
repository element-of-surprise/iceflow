package catalog

import (
	"testing"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// TestProviderScalarRange checks that a stored version, operation bound or observation bit cannot be obtained by
// narrowing a larger wire value. Fixtures inject just one varint into its original enclosing message, with neither
// a duplicate field nor a broken digest. The success controls include explicit false and true.
func TestProviderScalarRange(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, field string
		value       uint64
		wantErr     bool
	}{
		{"Success: explicit format one", "root", 1, false},
		{"Success: explicit one-operation envelope", "ops", 1, false},
		{"Success: explicit false is pending and can be confirmed", "observed", 0, false},
		{"Success: explicit true preserves historical confirmation", "observed", 1, false},
		{"Error: root format outside uint32 cannot mean version one", "root", 1<<32 + 1, true},
		{"Error: cell format outside uint32 cannot mean version one", "cell", 1<<32 + 1, true},
		{"Error: pending operation limit cannot wrap to one", "ops", 1<<32 + 1, true},
		{"Error: observation flag must not coerce two to true", "observed", 2, true},
	}
	for _, test := range tests {
		ctx := t.Context()
		cfg := hpConfig{kind: model.KindDrainMember, mode: storage.ExecutionMode_EXECUTION_MODE_PUBLICATION}
		f := newHEFixture(t, ctx, cfg, heSucc{kind: cfg.kind, mode: cfg.mode})
		f.attempt.Reservation.Clear = f.clear(false)
		f.registry = f.cleared
		var m proto.Message = f.root
		num := protowire.Number(1)
		switch test.field {
		case "root":
			f.root.FormatVersion = 0
		case "cell":
			m = f.slot
			f.slot.FormatVersion = 0
		case "ops":
			num = 7
			f.root.PendingOperations = nil
			f.root.PendingBytes = proto.Int64(f.root.Capacity)
		case "observed":
			m, num = f.attempt.Reservation.Clear, 6
		}
		m.ProtoReflect().SetUnknown(protowire.AppendVarint(protowire.AppendTag(nil, num, protowire.VarintType), test.value))
		s, p := newHEPool(t, ctx, f)
		before := s.objects[p.root].tag
		d := &identityDomain{pool: p}
		err := d.recover(ctx)
		writes := 1
		if test.wantErr || test.field == "observed" && test.value == 1 {
			writes = 0
		}
		if (err != nil) != test.wantErr || test.wantErr && (kindOf(err) != errors.TypeCorruptMetadata || !errors.Is(err, errors.ErrPermanent)) ||
			d.ready == test.wantErr || s.rootPuts != writes || (s.objects[p.root].tag != before) != (writes != 0) || s.targetPuts != 0 ||
			!test.wantErr && !heClear(t, s, f.tx).Observed {
			t.Errorf("%s: ready %t, provider writes %d, target writes %d, err %v", test.name, d.ready, s.rootPuts, s.targetPuts, err)
		}
	}
}
