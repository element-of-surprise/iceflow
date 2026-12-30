package catalog

import (
	"bytes"
	"crypto/sha256"
	"math"
	"strings"
	"testing"
	"uuid"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// TestWriterHistoryV1Load requires a v1 pool to refuse an unsupported root version even without new fields,
// and to refuse either the proposed nested writer history or the scope policy digest even when labeled v1.
func TestWriterHistoryV1Load(t *testing.T) {
	t.Parallel()
	cfg := hpConfig{kind: model.KindDrainMember, mode: storage.ExecutionMode_EXECUTION_MODE_PUBLICATION, renew: true}
	f := newHEFixture(t, t.Context(), cfg, heSucc{kind: cfg.kind, mode: cfg.mode})
	store, pool := newHEPool(t, t.Context(), f)
	history := historyFixture(t, writerHistorySizes{40, 1, 10, 10, 18, 18})
	field := protowire.AppendBytes(protowire.AppendTag(nil, 11, protowire.BytesType), history)
	pin := sha256.Sum256([]byte("trial policy"))
	scopeField := protowire.AppendBytes(protowire.AppendTag(nil, 11, protowire.BytesType), pin[:])
	tests := []struct {
		name            string
		version         uint32
		history, policy []byte
		wantErr         bool
	}{
		{"Success: current v1 ticket", 1, nil, nil, false},
		{"Error: future version without any new fields", 2, nil, nil, true},
		{"Error: nested history mislabeled as v1", 1, field, nil, true},
		{"Error: scope policy mislabeled as v1", 1, nil, scopeField, true},
	}
	for _, test := range tests {
		f.root.FormatVersion = test.version
		f.root.ProtoReflect().SetUnknown(test.policy)
		f.attempt.ProtoReflect().SetUnknown(test.history)
		f.save(t, store, pool)
		root, tag, free, err := pool.load(t.Context())
		if test.wantErr {
			if diff := bcCheckErr(err, true, errors.TypeCorruptMetadata, true); diff != "" || root != nil || tag != "" || free != 0 {
				t.Errorf("%s: partial root %t, tag %q, free %d: %s", test.name, root != nil, tag, free, diff)
			}
		} else if err != nil || !proto.Equal(root, f.root) || !tag.Valid() {
			t.Errorf("%s: root matches %t, tag %q, err %v", test.name, proto.Equal(root, f.root), tag, err)
		}
	}
}

// historyFixtureIDs returns distinct deterministic UUIDs for the operation and lease roles of fixture effects 1-7.
func historyFixtureIDs(field byte) (string, string) {
	op := uuid.UUID{6: 0x40, 8: 0x80, 15: field}
	gate := op
	gate[14] = 1
	return op.String(), gate.String()
}

// historyFixture encodes a small, fully populated wire-size example. Each body and both versions have their
// actual declared lengths, and the observation versions distinguish effects even at equal widths above two.
// This uses v1 message shapes for measurement only; it is not a storage encoder.
func historyFixture(t *testing.T, s writerHistorySizes) []byte {
	t.Helper()
	var raw []byte
	put := func(field protowire.Number, b []byte) {
		raw = protowire.AppendBytes(protowire.AppendTag(raw, field, protowire.BytesType), b)
	}
	effect := func(field protowire.Number, size, width uint32, leased bool) {
		body := bytes.Repeat([]byte{byte(field)}, int(size))
		tag := `"` + strings.Repeat("x", int(width)-2) + `"`
		seen := `"` + strings.Repeat(string(byte('a'+field-1)), int(width)-2) + `"`
		sum := sha256.Sum256(body)
		op, gate := historyFixtureIDs(byte(field))
		var m proto.Message = &dispatch.AttemptTerminal{OperationId: op, IfMatch: tag, Body: body, Sha256: sum[:], Observed: true}
		if leased {
			m = &dispatch.TicketRenewal{OperationId: op, IfMatch: tag, GateLeaseId: gate,
				Body: body, Sha256: sum[:], Observed: true}
		}
		b, err := proto.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		put(field, b)
		put(field+7, []byte(seen))
	}
	effect(1, s.insert, s.registryTag, true)
	effect(2, s.newStatus, s.statusTag, false)
	effect(3, s.laterStatus, s.statusTag, false)
	effect(4, s.laterStatus, s.statusTag, false)
	effect(5, s.laterReg, s.registryTag, true)
	effect(6, s.laterReg, s.registryTag, true)
	effect(7, s.laterReg, s.registryTag, true)
	return raw
}

// TestWriterHistoryBytes compares the complete proposed subtree against fully encoded fixtures, then exercises
// catalog-sized funding and refusals without allocating the hypothetical bodies or oversized version strings.
func TestWriterHistoryBytes(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		s       writerHistorySizes
		encode  bool
		wantErr errors.Type
	}{
		{"Success: distinct version widths and all body sizes", writerHistorySizes{120, 139, 1103, 17001, 18, 131}, true, 0},
		{"Success: registry versions smaller than status versions", writerHistorySizes{16384, 127, 16383, 128, 132, 17}, true, 0},
		// Moving the 40-byte insertion to the unleased NEW leaf adds a length-prefix byte there.
		// The leased leaf is already over 127 bytes even with the one-byte body.
		{"Success: only the short NEW fits a one-byte leaf length", writerHistorySizes{40, 1, 10, 10, 18, 18}, true, 0},
		{"Success: distinct leased and unleased framing near 127 bytes", writerHistorySizes{61, 125, 24, 9, 40, 61}, true, 0},
		{"Success: enough bytes for both full status and three full cleanup histories", writerHistorySizes{192, 256, maxRecordBytes, maxRecordBytes, 18, 18}, false, 0},
		{"Error: complete history exceeds protobuf while each leaf fits", writerHistorySizes{1, 1, 1, 1, 1 << 29, 18}, false, errors.TypeUnsupportedOperation},
		{"Error: a single unrepresentable condition", writerHistorySizes{1, 1, 1, 1, 18, math.MaxUint32}, false, errors.TypeUnsupportedOperation},
		{"Error: no status version contract", writerHistorySizes{1, 1, 1, 1, 0, 18}, false, errors.TypeInvalidArgument},
		{"Error: no registry version contract", writerHistorySizes{1, 1, 1, 1, 18, 0}, false, errors.TypeInvalidArgument},
		{"Error: missing registry cleanup allowance", writerHistorySizes{1, 1, 1, 0, 18, 18}, false, errors.TypeInvalidArgument},
		{"Error: larger than catalog ceiling", writerHistorySizes{1, 1, maxRecordBytes + 1, 1, 18, 18}, false, errors.TypeInvalidArgument},
	}
	for _, test := range tests {
		n, err := test.s.historyBytes(t.Context())
		switch {
		case err != nil:
			if test.wantErr == 0 || kindOf(err) != test.wantErr || n != 0 {
				t.Errorf("%s: got %d: %v", test.name, n, err)
			}
		case test.wantErr != 0:
			t.Errorf("%s: expected refusal, got %d", test.name, n)
		case test.encode:
			if want := len(historyFixture(t, test.s)); n != int64(want) {
				t.Errorf("%s: projected %d bytes, encoded %d", test.name, n, want)
			}
		default:
			// Five ceiling-sized later bodies plus the two small bodies, IDs, conditions, versions and framing.
			if n != 5*maxRecordBytes+1460 {
				t.Errorf("%s: full-size history unexpectedly costs %d bytes", test.name, n)
			}
		}
	}
}
