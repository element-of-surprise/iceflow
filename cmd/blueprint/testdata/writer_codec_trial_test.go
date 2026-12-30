package catalog

import (
	"bytes"
	"crypto/sha256"
	"os"
	"slices"
	"testing"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/types/descriptorpb"
)

// checkTrialBase removes only the three new top-level messages and the trial's two field 11s from the reflected
// candidate. All remaining descriptor data must equal the checkout as seen outside the overlay, including
// existing field names, numbers, types, presence and options. This is not a historical release baseline.
func checkTrialBase(t *testing.T) {
	t.Helper()
	raw, err := os.ReadFile(os.Getenv("ICEFLOW_TRIAL_V1_DESCRIPTOR"))
	if err != nil {
		t.Fatal(err)
	}
	var base descriptorpb.FileDescriptorProto
	if err := proto.Unmarshal(raw, &base); err != nil {
		t.Fatal(err)
	}
	got := protodesc.ToFileDescriptorProto((&dispatch.ScopeCells{}).ProtoReflect().Descriptor().ParentFile())
	for _, m := range got.MessageType {
		if m.GetName() == "FirstAttemptBegin" {
			m.Field = slices.DeleteFunc(m.Field, func(f *descriptorpb.FieldDescriptorProto) bool {
				return f.GetNumber() == 11 && f.GetName() == "writer_history" && f.GetTypeName() == ".iceflow.dispatch.WriterHistory"
			})
		}
		if m.GetName() == "ScopeCells" {
			m.Field = slices.DeleteFunc(m.Field, func(f *descriptorpb.FieldDescriptorProto) bool {
				return f.GetNumber() == 11 && f.GetName() == "policy_sha256" && f.GetType() == descriptorpb.FieldDescriptorProto_TYPE_BYTES
			})
		}
	}
	got.MessageType = slices.DeleteFunc(got.MessageType, func(m *descriptorpb.DescriptorProto) bool {
		return m.GetName() == "WriterHistory" || m.GetName() == "WriterRegistryEffect" || m.GetName() == "ScopePolicy"
	})
	if !proto.Equal(got, &base) {
		t.Fatal("trial descriptor changes the checkout outside the proposed history and policy")
	}
}

// TestWriterHistoryPolicyTrial decodes independent policy field numbers through both generated codecs.
// The root holds the SHA-256 of these exact bytes, not a hash of a decoded or reserialized message.
// Distinct values check the role of each ceiling. This tests encoding, not any loader or producer promise.
func TestWriterHistoryPolicyTrial(t *testing.T) {
	t.Parallel()
	var raw []byte
	put := func(n protowire.Number, v uint64) {
		raw = protowire.AppendVarint(protowire.AppendTag(raw, n, protowire.VarintType), v)
	}
	put(1, 2)
	for i, v := range []string{"account", "container", "prefix", "30000000-0000-4000-8000-000000000001"} {
		raw = protowire.AppendString(protowire.AppendTag(raw, protowire.Number(i+2), protowire.BytesType), v)
	}
	for i, v := range []uint64{1048576, 18, 23, 4096, 331, 499, 777} {
		put(protowire.Number(i+6), v)
	}
	want := &dispatch.ScopePolicy{FormatVersion: 2, Account: "account", Container: "container", Prefix: "prefix",
		ProvisionId: "30000000-0000-4000-8000-000000000001", RootBytes: 1048576, RegistryVersionBytes: 18,
		StatusVersionBytes: 23, InsertionBytes: 4096, NewStatusBytes: 331, LaterStatusBytes: 499, LaterRegistryBytes: 777}
	var g, v dispatch.ScopePolicy
	if err := proto.Unmarshal(raw, &g); err != nil || !proto.Equal(want, &g) {
		t.Fatalf("Go decoder changed proposed policy roles: %v", err)
	}
	if err := v.UnmarshalVT(raw); err != nil || !proto.Equal(want, &v) {
		t.Fatalf("VT decoder changed proposed policy roles: %v", err)
	}
	sum := sha256.Sum256(raw)
	b := protowire.AppendBytes(protowire.AppendTag(nil, 11, protowire.BytesType), sum[:])
	var r, goRoot dispatch.ScopeCells
	if err := r.UnmarshalVT(b); err != nil || !bytes.Equal(r.PolicySha256, sum[:]) {
		t.Fatalf("VT scope field 11 did not retain the policy digest: %v", err)
	}
	if err := proto.Unmarshal(b, &goRoot); err != nil || !bytes.Equal(goRoot.PolicySha256, sum[:]) {
		t.Fatalf("Go scope field 11 did not retain the policy digest: %v", err)
	}
}

// TestWriterHistoryCodecTrial reads an independently encoded sizing fixture with both disposable generated
// codecs. Each effect must land under the intended name, even when two fields have the same message type.
// The outer tree is a sizing example, not a valid catalog enrollment, confirmed decision or scope policy.
func TestWriterHistoryCodecTrial(t *testing.T) {
	t.Parallel()
	checkTrialBase(t)
	s := writerHistorySizes{120, 139, 1103, 17001, 18, 131}
	raw := historyFixture(t, s)
	var h dispatch.WriterHistory
	if err := h.UnmarshalVT(raw); err != nil {
		t.Fatal(err)
	}
	var g dispatch.WriterHistory
	if err := proto.Unmarshal(raw, &g); err != nil || !proto.Equal(&g, &h) || len(h.ProtoReflect().GetUnknown()) != 0 {
		t.Fatalf("generated codecs disagree on the independent history or retain unknown fields: %v", err)
	}
	type receipt interface {
		GetBody() []byte
		GetIfMatch() string
		GetSha256() []byte
		GetObserved() bool
		GetOperationId() string
	}
	tests := []struct {
		name          string
		effect        receipt
		version, gate string
		length, width uint32
	}{
		{"insertion", h.Insertion, h.InsertionVersion, h.Insertion.GetGateLeaseId(), s.insert, s.registryTag},
		{"NEW", h.NewStatus, h.NewVersion, "", s.newStatus, s.statusTag},
		{"failure", h.Failure, h.FailureVersion, "", s.laterStatus, s.statusTag},
		{"terminal", h.Terminal, h.TerminalVersion, "", s.laterStatus, s.statusTag},
		{"removal", h.Removal, h.RemovalVersion, h.Removal.GetGateLeaseId(), s.laterReg, s.registryTag},
		{"clear", h.Clear, h.ClearVersion, h.Clear.GetGateLeaseId(), s.laterReg, s.registryTag},
		{"recovery", h.Recovery, h.RecoveryVersion, h.Recovery.GetGateLeaseId(), s.laterReg, s.registryTag},
	}
	for i, test := range tests {
		body := bytes.Repeat([]byte{byte(i + 1)}, int(test.length))
		sum := sha256.Sum256(body)
		op, gate := historyFixtureIDs(byte(i + 1))
		tag := func(c byte) string { return `"` + string(bytes.Repeat([]byte{c}, int(test.width)-2)) + `"` }
		if !bytes.Equal(test.effect.GetBody(), body) || !bytes.Equal(test.effect.GetSha256(), sum[:]) || test.effect.GetIfMatch() != tag('x') || test.version != tag(byte('a'+i)) ||
			test.effect.GetOperationId() != op || !test.effect.GetObserved() || (i == 0 || i >= 4) && test.gate != gate {
			t.Fatalf("field %d did not decode as %s", i+1, test.name)
		}
	}
	in, final := completionFixture([]byte("trial"), false), completionFixture([]byte("trial"), true)
	a, b := in.Allocations[2], final.Allocations[2]
	a.Transaction, b.Transaction = "target", "target"
	in.FormatVersion, final.FormatVersion = 2, 2
	pin := sha256.Sum256([]byte("trial policy"))
	in.PolicySha256, final.PolicySha256 = pin[:], pin[:]
	b.FirstAttempt.WriterHistory = &h
	fields := b.FirstAttempt.ProtoReflect().Descriptor().Fields()
	if f := fields.ByName("writer_history"); f == nil || f.Number() != 11 {
		t.Fatal("writer_history must occupy first-attempt field 11")
	}
	want, err := s.historyBytes(t.Context())
	if err != nil || want != int64(len(raw)) {
		t.Fatalf("history size %d, want %d: %v", want, len(raw), err)
	}
	vt, err := final.MarshalVT()
	if err != nil {
		t.Fatal(err)
	}
	wire, err := proto.Marshal(final)
	if err != nil || !bytes.Equal(wire, vt) || int64(len(vt)) != projectedRoot(in, attemptSizing{tx: "target", history: want}) {
		t.Fatalf("root framing disagrees: Go %d bytes, VT %d: %v", len(wire), len(vt), err)
	}
	var decoded dispatch.ScopeCells
	if err := proto.Unmarshal(vt, &decoded); err != nil || !proto.Equal(final, &decoded) {
		t.Fatalf("root did not round-trip: %v", err)
	}
}
