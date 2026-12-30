package catalog

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gostdlib/base/values/sizes"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// goldenDir holds the frozen version-one persisted fixtures, which these tests read but never write.
const goldenDir = "testdata/persisted/v1"

// earlyAlloc is TestSnapshotCodecCeilings' bound on what a rejection may allocate first: room for an error and lazy
// initialization, yet well under what checking or converting the inputs that reach it allocates.
const earlyAlloc = 4 * sizes.MiB

type golden struct {
	entry *storage.FixtureEntry
	raw   []byte
}

// readGoldens returns the manifest's fixtures by file name, each with the exact bytes the manifest hashes.
func readGoldens(t *testing.T) map[string]golden {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(goldenDir, "manifest.pb"))
	if err != nil {
		t.Fatal(err)
	}
	manifest := &storage.FixtureManifest{}
	if err := proto.Unmarshal(raw, manifest); err != nil {
		t.Fatal(err)
	}
	goldens := map[string]golden{}
	for _, entry := range manifest.GetEntries() {
		raw, err := os.ReadFile(filepath.Join(goldenDir, entry.GetFile()))
		if err != nil {
			t.Fatal(err)
		}
		if sum := sha256.Sum256(raw); hex.EncodeToString(sum[:]) != entry.GetSha256() {
			t.Fatalf("%s: bytes do not match the manifest", entry.GetFile())
		}
		goldens[entry.GetFile()] = golden{entry: entry, raw: raw}
	}
	return goldens
}

// goldenMessage returns a fresh copy of the named fixture, unmarshaled without the catalog's checks.
func goldenMessage[T proto.Message](t *testing.T, goldens map[string]golden, file string) T {
	t.Helper()
	var m T
	m = m.ProtoReflect().Type().New().Interface().(T)
	g, ok := goldens[file]
	if !ok {
		t.Fatalf("no fixture %s", file)
	}
	if err := proto.Unmarshal(g.raw, m); err != nil {
		t.Fatalf("%s: %v", file, err)
	}
	return m
}

func mustHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// cancelOnSecondCheck is a context that is live at its first check and canceled from then on, so an operation fails
// only if it checks again after it starts.
type cancelOnSecondCheck struct {
	context.Context
	cancel context.CancelFunc
}

func (c cancelOnSecondCheck) Err() error {
	err := c.Context.Err()
	c.cancel()
	return err
}

func newCancelOnSecondCheck(t *testing.T) context.Context {
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	return cancelOnSecondCheck{Context: ctx, cancel: cancel}
}

// cancelOnceDecoded is a context that cancels itself at its first check after dest holds a field, so an operation
// that decodes into dest fails only if it checks again once it has unmarshaled.
type cancelOnceDecoded struct {
	context.Context
	cancel context.CancelFunc
	dest   proto.Message
}

func (c cancelOnceDecoded) Err() error {
	if proto.Size(c.dest) != 0 {
		c.cancel()
	}
	return c.Context.Err()
}

func newCancelOnceDecoded(t *testing.T, dest proto.Message) context.Context {
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	return cancelOnceDecoded{Context: ctx, cancel: cancel, dest: dest}
}

// reversedFields returns a message, unique to this test, whose field b (number 2) is declared before a (number 1).
func reversedFields(t *testing.T) protoreflect.MessageDescriptor {
	t.Helper()
	int32Field := func(name string, number int32) *descriptorpb.FieldDescriptorProto {
		return &descriptorpb.FieldDescriptorProto{
			Name: proto.String(name), Number: proto.Int32(number), JsonName: proto.String(name),
			Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
			Type:  descriptorpb.FieldDescriptorProto_TYPE_INT32.Enum(),
		}
	}
	fd, err := protodesc.NewFile(&descriptorpb.FileDescriptorProto{
		Name: proto.String("iceflow/test/cpb1order.proto"), Package: proto.String("iceflow.test.cpb1order"),
		Syntax: proto.String("proto3"),
		MessageType: []*descriptorpb.DescriptorProto{{
			Name: proto.String("Reversed"), Field: []*descriptorpb.FieldDescriptorProto{int32Field("b", 2), int32Field("a", 1)},
		}},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	return fd.Messages().Get(0)
}

func emptyAttempts(n int) []*storage.AttemptStatus {
	attempts := make([]*storage.AttemptStatus, n)
	for i := range attempts {
		attempts[i] = &storage.AttemptStatus{}
	}
	return attempts
}

func canceled(t *testing.T) context.Context {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	return ctx
}

func TestCPB1(t *testing.T) {
	t.Parallel()
	unknown := &storage.Ref{}
	unknown.ProtoReflect().SetUnknown(protowire.AppendVarint(protowire.AppendTag(nil, 99, protowire.VarintType), 1))
	deep := &pb.Expression{}
	for range recordDepth {
		deep = &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Arguments: []*pb.Expression{deep}}}}
	}
	reversed := dynamicpb.NewMessage(reversedFields(t))
	reversed.Set(reversed.Descriptor().Fields().ByName("a"), protoreflect.ValueOfInt32(1))
	reversed.Set(reversed.Descriptor().Fields().ByName("b"), protoreflect.ValueOfInt32(2))

	tests := []struct {
		name     string
		ctx      func(*testing.T) context.Context
		msg      proto.Message
		want     string
		wantErr  bool
		canceled bool
	}{
		{name: "Success: uint64 above 2^53", msg: &storage.SnapshotRef{Sequence: 1<<53 + 1}, want: "208180808080808010"},
		{name: "Success: maximum uint64", msg: &storage.SnapshotRef{Sequence: math.MaxUint64}, want: "20ffffffffffffffffff01"},
		{name: "Success: implicit default is omitted", msg: &storage.StatusRecord{}},
		{name: "Success: explicit zero is present", msg: &storage.StatusRecord{ActiveAttempt: proto.Uint64(0)}, want: "3000"},
		{name: "Success: sint64 uses zigzag", msg: &pb.Scalar{Value: &pb.Scalar_Integer{Integer: -1}}, want: "2001"},
		{
			name: "Success: negative int32 is sign extended",
			msg:  &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: -1}}, want: "18ffffffffffffffffff01",
		},
		{
			name: "Success: fixed32 is little endian",
			msg:  &pb.Scalar{Value: &pb.Scalar_Float32Bits{Float32Bits: 0x80000000}}, want: "2d00000080",
		},
		{
			name: "Success: fixed64 is little endian",
			msg:  &pb.Scalar{Value: &pb.Scalar_Float64Bits{Float64Bits: 0x8000000000000001}}, want: "310100000000000080",
		},
		{name: "Success: fields declared out of number order are written by number", msg: reversed, want: "08011002"},
		{
			name: "Success: the root and all but one more message are within the message ceiling",
			msg:  &storage.StatusRecord{Attempts: emptyAttempts(maxMessages - 1)}, want: strings.Repeat("3a00", maxMessages-1),
		},
		{
			name: "Error: the root and maxMessages more messages are over the message ceiling",
			msg:  &storage.StatusRecord{Attempts: emptyAttempts(maxMessages)}, wantErr: true,
		},
		{
			name: "Success: packed list keeps order and zero elements",
			msg:  &pb.KeyConstraint{FieldIds: []int32{1, 0, 300}}, want: "0a040100ac02",
		},
		{name: "Success: present empty message", msg: &pb.Scalar{Value: &pb.Scalar_Null{Null: &pb.Null{}}}, want: "1200"},
		{name: "Success: precomposed UTF-8 is exact", msg: &storage.Scope{Prefix: "\u00e9"}, want: "1a02c3a9"},
		{name: "Success: decomposed UTF-8 is not normalized", msg: &storage.Scope{Prefix: "e\u0301"}, want: "1a0365cc81"},
		{
			name: "Success: fields are written by number, not declaration",
			msg:  &storage.Scope{Account: "abc", Container: "def", Prefix: "x"}, want: "0a0361626312036465661a0178",
		},
		{name: "Error: invalid UTF-8", msg: &storage.Scope{Prefix: string([]byte{0xff})}, wantErr: true},
		{name: "Error: unknown nested field", msg: &storage.SnapshotBody{GenerationRecord: unknown}, wantErr: true},
		{name: "Error: unknown enum number", msg: &storage.Object{Role: storage.ObjectRole(999)}, wantErr: true},
		{name: "Error: floating-point field", msg: structpb.NewNumberValue(1), wantErr: true},
		{name: "Error: map field", msg: &structpb.Struct{Fields: map[string]*structpb.Value{"a": structpb.NewNullValue()}}, wantErr: true},
		{name: "Error: deeper than the record depth", msg: deep, wantErr: true},
		{name: "Error: canceled", ctx: canceled, msg: &storage.Scope{Account: "abc"}, wantErr: true, canceled: true},
	}

	for _, test := range tests {
		ctx := t.Context()
		if test.ctx != nil {
			ctx = test.ctx(t)
		}
		got, err := cpb1(ctx, test.msg.ProtoReflect())
		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestCPB1(%s): got err == nil, want err != nil", test.name)
		case err != nil && !test.wantErr:
			t.Errorf("TestCPB1(%s): got err == %s, want err == nil", test.name, err)
		case err != nil && test.canceled && !errors.Is(err, context.Canceled):
			t.Errorf("TestCPB1(%s): got err == %s, want context.Canceled", test.name, err)
		case err == nil && !bytes.Equal(got, mustHex(t, test.want)):
			t.Errorf("TestCPB1(%s): got %x, want %s", test.name, got, test.want)
		}
	}

	// Two wire orders of one message have one CPB1 encoding.
	for _, raw := range []string{"0a0361626312036465661a0178", "1a017812036465660a03616263"} {
		scope := &storage.Scope{}
		if err := proto.Unmarshal(mustHex(t, raw), scope); err != nil {
			t.Fatal(err)
		}
		got, err := cpb1(t.Context(), scope.ProtoReflect())
		if err != nil {
			t.Fatal(err)
		}
		if want := "0a0361626312036465661a0178"; hex.EncodeToString(got) != want {
			t.Errorf("TestCPB1(wire order %s): got %x, want %s", raw, got, want)
		}
	}
}

func TestSemanticDigest(t *testing.T) {
	t.Parallel()
	goldens := readGoldens(t)

	tests := []struct {
		name    string
		ctx     func(*testing.T) context.Context
		kind    semanticKind
		msg     proto.Message
		want    string
		wantErr bool
	}{
		{
			name: "Success: empty table state", kind: kindTableState, msg: &storage.TableStatePreimage{FormatVersion: 1},
			want: "f78d01344667918bb8a8913ff6ac31b186826ffd49fe88e1e2d8aa0c37cab9c1",
		},
		{
			name: "Success: the domain separates equal bytes", kind: kindConstraintGraph,
			msg:  &storage.ConstraintGraphPreimage{FormatVersion: 1},
			want: "35766f2328536095c1222ccaa5624c2f0ac8c23bf976dddca4d1e93f720a0d86",
		},
		{name: "Error: unknown kind", kind: "other", msg: &storage.TableStatePreimage{FormatVersion: 1}, wantErr: true},
		{name: "Error: another kind's preimage", kind: kindConstraintGraph, msg: &storage.TableStatePreimage{FormatVersion: 1}, wantErr: true},
		{name: "Error: nil preimage", kind: kindTableState, wantErr: true},
		{name: "Error: unsupported version", kind: kindTableState, msg: &storage.TableStatePreimage{FormatVersion: 2}, wantErr: true},
		{name: "Error: missing table UUID", kind: kindConstraintSet, msg: &storage.ConstraintSetPreimage{FormatVersion: 1}, wantErr: true},
		{
			name: "Error: request kind is not fully qualified", kind: kindRequest,
			msg: &storage.RequestPreimage{FormatVersion: 1, RequestKind: "ReplaceGrants"}, wantErr: true,
		},
		{
			name: "Error: invalid constraint definition", kind: kindConstraintDefinition,
			msg: &storage.ConstraintDefinitionPreimage{
				FormatVersion: 1, TableUuid: goldenUUID(1), ConstraintId: goldenUUID(2),
				Definition: &storage.ConstraintDefinitionPreimage_Unique{Unique: &pb.KeyConstraint{}},
			},
			wantErr: true,
		},
		{name: "Error: repeated key field", kind: kindKeySchema, msg: keySchema(t, goldens, 1, 1), wantErr: true},
		{name: "Error: nonpositive key field", kind: kindKeySchema, msg: keySchema(t, goldens, 0), wantErr: true},
		{name: "Error: first metadata column used as a key", kind: kindKeySchema, msg: keySchema(t, goldens, math.MaxInt32-199), wantErr: true},
		{
			name: "Error: floating-point key field", kind: kindKeySchema, wantErr: true,
			msg: func() proto.Message {
				m := keySchema(t, goldens, 1)
				m.KeySchema.Fields[0].Type = &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64}}
				return m
			}(),
		},
		{
			name: "Error: canceled", ctx: canceled, kind: kindTableState, msg: &storage.TableStatePreimage{FormatVersion: 1},
			wantErr: true,
		},
	}

	for _, test := range tests {
		ctx := t.Context()
		if test.ctx != nil {
			ctx = test.ctx(t)
		}
		got, err := semanticDigest(ctx, test.kind, test.msg)
		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestSemanticDigest(%s): got err == nil, want err != nil", test.name)
		case err != nil && !test.wantErr:
			t.Errorf("TestSemanticDigest(%s): got err == %s, want err == nil", test.name, err)
		case err == nil && digestText(got) != test.want:
			t.Errorf("TestSemanticDigest(%s): got %s, want %s", test.name, digestText(got), test.want)
		}
	}

	// A declared set hashes the same in any order, without changing the caller's message, and rejects a duplicate key.
	members := goldenMessage[*storage.MemberSetPreimage](t, goldens, "member-preimage.pb")
	second := proto.Clone(members.Members[0]).(*storage.Member)
	second.NodeId, second.ProcessIncarnation, second.ReplicaId = "node-b", goldenUUID(40), 2
	members.Members[0].ReplicaId = 10
	members.Members = append(members.Members, second)
	before := proto.Clone(members)
	a, err := semanticDigest(t.Context(), kindMemberSet, members)
	if err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(before, members) {
		t.Error("TestSemanticDigest(member set): hashing changed its input")
	}
	reversed := proto.Clone(members).(*storage.MemberSetPreimage)
	slices.Reverse(reversed.Members)
	if b, err := semanticDigest(t.Context(), kindMemberSet, reversed); err != nil || a != b {
		t.Errorf("TestSemanticDigest(member set): permutation got %x, %v, want %x", b, err, a)
	}
	reversed.Members[1].ReplicaId = reversed.Members[0].ReplicaId
	if _, err := semanticDigest(t.Context(), kindMemberSet, reversed); err == nil {
		t.Error("TestSemanticDigest(member set): duplicate replica got err == nil, want err != nil")
	}

	// An ordered list is not a set: reordering a key's fields changes its digest.
	key := goldenMessage[*storage.KeySchemaPreimage](t, goldens, "key-schema-preimage.pb")
	field := proto.Clone(key.KeySchema.Fields[0]).(*storage.KeyField)
	field.FieldId = 2
	key.KeySchema.Fields = append(key.KeySchema.Fields, field)
	a, err = semanticDigest(t.Context(), kindKeySchema, key)
	if err != nil {
		t.Fatal(err)
	}
	slices.Reverse(key.KeySchema.Fields)
	if b, err := semanticDigest(t.Context(), kindKeySchema, key); err != nil || a == b {
		t.Errorf("TestSemanticDigest(key schema): reordered fields got %x, %v, want a different digest", b, err)
	}

	// A proposal's snapshot sets are normalized as well.
	preimage := goldenMessage[*storage.ProposalPreimage](t, goldens, "proposal-preimage.pb")
	grant := proto.Clone(preimage.Snapshot.NamespaceCreateGrants[0]).(*storage.NamespaceGrant)
	grant.Namespace = "accounts"
	preimage.Snapshot.NamespaceCreateGrants = append(preimage.Snapshot.NamespaceCreateGrants, grant)
	unsorted, err := semanticDigest(t.Context(), kindProposal, preimage)
	if err != nil {
		t.Fatal(err)
	}
	slices.SortFunc(preimage.Snapshot.NamespaceCreateGrants, compareNamespaceGrants)
	if sorted, err := hashPreimage(t.Context(), kindProposal, preimage); err != nil || sorted != unsorted {
		t.Errorf("TestSemanticDigest(proposal): got %x, %v, want the sorted preimage's %x", unsorted, err, sorted)
	}

	if _, err := semanticDigest(newCancelOnSecondCheck(t), kindProposal, preimage); !errors.Is(err, context.Canceled) {
		t.Errorf("TestSemanticDigest(canceled while hashing): got err == %v, want context.Canceled", err)
	}
}

// keySchema returns the fixture key schema with one copy of its field for each ID.
func keySchema(t *testing.T, goldens map[string]golden, ids ...int32) *storage.KeySchemaPreimage {
	t.Helper()
	m := goldenMessage[*storage.KeySchemaPreimage](t, goldens, "key-schema-preimage.pb")
	field := m.KeySchema.Fields[0]
	m.KeySchema.Fields = nil
	for _, id := range ids {
		f := proto.Clone(field).(*storage.KeyField)
		f.FieldId = id
		m.KeySchema.Fields = append(m.KeySchema.Fields, f)
	}
	return m
}

// goldenUUID returns the n-th UUID in the fixtures' style.
func goldenUUID(n int) string {
	return fmt.Sprintf("00000000-0000-4000-8000-%012x", n)
}

func tableID(id string) *storage.TableID {
	return &storage.TableID{Table: &pb.TableIdentifier{Namespace: "sales", Name: "t" + id[len(id)-2:]}, TableUuid: id}
}

// TestRecordGoldens decodes every frozen control record with decodeRecord, re-encodes it with encodeRecord, and
// recomputes every semantic digest the fixture graph records.
func TestRecordGoldens(t *testing.T) {
	t.Parallel()
	goldens := readGoldens(t)
	covered := map[protoreflect.FullName]bool{}
	for file, g := range goldens {
		mt, err := protoregistry.GlobalTypes.FindMessageByName(protoreflect.FullName(g.entry.GetMessageName()))
		if err != nil {
			t.Fatalf("%s: %v", file, err)
		}
		want := mt.New().Interface()
		if err := proto.Unmarshal(g.raw, want); err != nil {
			t.Fatalf("%s: %v", file, err)
		}
		covered[mt.Descriptor().FullName()] = true
		if controlRecords[mt.Descriptor().FullName()] {
			got := mt.New().Interface()
			if err := decodeRecord(t.Context(), g.raw, got); err != nil {
				t.Errorf("TestRecordGoldens(%s): decodeRecord got err == %s, want err == nil", file, err)
				continue
			}
			if !proto.Equal(got, want) {
				t.Errorf("TestRecordGoldens(%s): decodeRecord does not match its unmarshaled bytes", file)
			}
			raw, err := encodeRecord(t.Context(), got)
			if err != nil {
				t.Errorf("TestRecordGoldens(%s): encodeRecord got err == %s, want err == nil", file, err)
				continue
			}
			again := mt.New().Interface()
			if err := decodeRecord(t.Context(), raw, again); err != nil || !proto.Equal(again, want) {
				t.Errorf("TestRecordGoldens(%s): re-encoded record does not decode to itself: %v", file, err)
			}
		}
		for kind, name := range semanticKinds {
			if name == mt.Descriptor().FullName() {
				if _, err := semanticDigest(t.Context(), kind, want); err != nil {
					t.Errorf("TestRecordGoldens(%s): semanticDigest got err == %s, want err == nil", file, err)
				}
			}
		}
	}
	for name := range controlRecords {
		if !covered[name] {
			t.Errorf("TestRecordGoldens: no fixture is a %s", name)
		}
	}
	for kind, name := range semanticKinds {
		if !covered[name] {
			t.Errorf("TestRecordGoldens: no fixture is a %s preimage", kind)
		}
	}

	// Each semantic digest a fixture records is recomputed from its preimage fixture.
	read := func(file string) proto.Message {
		mt, err := protoregistry.GlobalTypes.FindMessageByName(protoreflect.FullName(goldens[file].entry.GetMessageName()))
		if err != nil {
			t.Fatalf("%s: %v", file, err)
		}
		m := mt.New().Interface()
		if err := proto.Unmarshal(goldens[file].raw, m); err != nil {
			t.Fatalf("%s: %v", file, err)
		}
		return m
	}
	identity := func(file string) *storage.IdentityRecord { return read(file).(*storage.IdentityRecord) }
	tables := read("table-state-preimage.pb").(*storage.TableStatePreimage)
	index := read("index-manifest.pb").(*storage.IndexManifestRecord)
	recorded := []struct {
		preimage string
		kind     semanticKind
		want     string
	}{
		{"member-preimage.pb", kindMemberSet, read("genesis-generation.pb").(*storage.GenerationRecord).GetMemberSetSha256()},
		{"member-preimage.pb", kindMemberSet, read("genesis-authorization.pb").(*storage.AuthorizationRecord).GetBody().GetMemberSetSha256()},
		{"empty-tables-preimage.pb", kindTableState, read("genesis-validation.pb").(*storage.GenesisValidationRecord).GetFinalTableStateSha256()},
		{"empty-graph-preimage.pb", kindConstraintGraph, read("genesis-validation.pb").(*storage.GenesisValidationRecord).GetConstraintGraphSha256()},
		{"empty-tables-preimage.pb", kindTableState, read("validation.pb").(*storage.ValidationRecord).GetFinalTableStateSha256()},
		{"identity-preimage.pb", kindTransactionIdentity, identity("identity.pb").GetTransactionId()},
		{"request-preimage.pb", kindRequest, identity("identity.pb").GetRequestDigest()},
		{"read-identity-preimage.pb", kindTransactionIdentity, identity("read-identity.pb").GetTransactionId()},
		{"read-request-preimage.pb", kindRequest, identity("read-identity.pb").GetRequestDigest()},
		{"conflict-identity-preimage.pb", kindTransactionIdentity, identity("conflict-identity.pb").GetTransactionId()},
		{"proposal-preimage.pb", kindProposal, read("proposal.pb").(*storage.ProposalRecord).GetProposalDigest()},
		{"constraint-definition-preimage.pb", kindConstraintDefinition, index.GetDefinitionSha256()},
		{"constraint-set-preimage.pb", kindConstraintSet, tables.GetTables()[0].GetConstraintsSha256()},
		{"index-descriptors-preimage.pb", kindIndexDescriptors, tables.GetTables()[0].GetIndexDescriptorsSha256()},
		{"key-schema-preimage.pb", kindKeySchema, index.GetKeySchemaSha256()},
	}
	for _, test := range recorded {
		got, err := semanticDigest(t.Context(), test.kind, read(test.preimage))
		if err != nil || digestText(got) != test.want {
			t.Errorf("TestRecordGoldens(%s as %s): got %s, %v, want %s", test.preimage, test.kind, digestText(got), err, test.want)
		}
	}

	// The authorization payload is the domain, a zero byte and the body's CPB1 bytes.
	body := read("genesis-authorization.pb").(*storage.AuthorizationRecord).GetBody()
	payload, err := authorizationPayload(t.Context(), body)
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := cpb1(t.Context(), body.ProtoReflect())
	if err != nil {
		t.Fatal(err)
	}
	if want := append([]byte("iceflow/authorization/1\x00"), encoded...); !bytes.Equal(payload, want) {
		t.Errorf("TestRecordGoldens(authorization payload): got %x, want %x", payload, want)
	}
	body.NotBefore = body.ExpiresAt
	if _, err := authorizationPayload(t.Context(), body); err == nil {
		t.Error("TestRecordGoldens(authorization payload): empty validity window got err == nil, want err != nil")
	}

	// A recovery body is signed as is, but not one that recovers its own target generation.
	recovery := read("recovery-authorization.pb").(*storage.AuthorizationRecord).GetBody()
	payload, err = authorizationPayload(t.Context(), recovery)
	if err != nil {
		t.Fatalf("TestRecordGoldens(recovery authorization payload): got err == %s, want err == nil", err)
	}
	if encoded, err = cpb1(t.Context(), recovery.ProtoReflect()); err != nil {
		t.Fatal(err)
	}
	if want := append([]byte("iceflow/authorization/1\x00"), encoded...); !bytes.Equal(payload, want) {
		t.Errorf("TestRecordGoldens(recovery authorization payload): got %x, want %x", payload, want)
	}
	recovery.GetRecovery().Generation = recovery.TargetGeneration
	if _, err := authorizationPayload(t.Context(), recovery); err == nil {
		t.Error("TestRecordGoldens(authorization payload): self-recovery got err == nil, want err != nil")
	}
}

// TestRecordInvalid edits frozen fixtures into records that decodeRecord and encodeRecord must both reject.
func TestRecordInvalid(t *testing.T) {
	t.Parallel()
	goldens := readGoldens(t)
	edit := func(file string, change func(m proto.Message)) proto.Message {
		mt, err := protoregistry.GlobalTypes.FindMessageByName(protoreflect.FullName(goldens[file].entry.GetMessageName()))
		if err != nil {
			t.Fatalf("%s: %v", file, err)
		}
		m := mt.New().Interface()
		if err := proto.Unmarshal(goldens[file].raw, m); err != nil {
			t.Fatalf("%s: %v", file, err)
		}
		change(m)
		return m
	}
	fence := goldenMessage[*storage.StatusRecord](t, goldens, "fenced-commit-status.pb").GetAttempts()[0].GetFenceEvidence()
	state := func(id string) *storage.TableState {
		zero := strings.Repeat("0", 64)
		return &storage.TableState{
			TableUuid: id, Metadata: &storage.Ref{Location: "az://warehouse/iceflow/m.json", Sha256: zero},
			ConstraintsSha256: zero, IndexDescriptorsSha256: zero,
		}
	}
	validated := func(table *storage.ValidatedTable) proto.Message {
		return edit("validation.pb", func(m proto.Message) {
			m.(*storage.ValidationRecord).ValidatedTables = []*storage.ValidatedTable{table}
		})
	}
	// assigned assigns the given tables, or by default one table, to an owner in the given generation, or by default the
	// record's own.
	assigned := func(file, generation string, tables ...*storage.TableID) proto.Message {
		if len(tables) == 0 {
			tables = []*storage.TableID{tableID(goldenUUID(1))}
		}
		return edit(file, func(m proto.Message) {
			r := m.(*storage.GenerationRecord)
			if generation == "" {
				generation = r.Generation
			}
			member := r.Members[0]
			r.Assignments = nil
			for _, table := range tables {
				r.Assignments = append(r.Assignments, &storage.TableAssignment{Table: table, Owner: &pb.Owner{
					NodeId: member.NodeId, ProcessIncarnation: member.ProcessIncarnation, ReplicaId: member.ReplicaId,
					Endpoint: member.Endpoint, Generation: generation, Epoch: 1,
				}})
			}
		})
	}
	named := func(name, id string) *storage.TableID {
		return &storage.TableID{Table: &pb.TableIdentifier{Namespace: "sales", Name: name}, TableUuid: id}
	}
	candidates := func(role storage.ObjectRole, reason storage.CandidateReason) proto.Message {
		return edit("candidates.pb", func(m proto.Message) {
			m.(*storage.CandidatesRecord).Candidates = []*storage.Candidate{{
				Object: &storage.Object{Location: "az://warehouse/iceflow/x.pb", Sha256: strings.Repeat("0", 64), Role: role},
				Etag:   "etag", Reason: reason,
			}}
		})
	}
	// attempt edits the last attempt of a status fixture.
	attempt := func(file string, change func(a *storage.AttemptStatus)) proto.Message {
		return edit(file, func(m proto.Message) {
			r := m.(*storage.StatusRecord)
			change(r.Attempts[len(r.Attempts)-1])
		})
	}
	// history is a status of the given fixtures' attempts, numbered from one, that marks the given attempt active.
	history := func(active uint64, files ...string) proto.Message {
		return edit(files[0], func(m proto.Message) {
			r := m.(*storage.StatusRecord)
			r.Attempts, r.ActiveAttempt = nil, proto.Uint64(active)
			for i, file := range files {
				a := goldenMessage[*storage.StatusRecord](t, goldens, file).GetAttempts()[0]
				a.AttemptId = uint64(i + 1)
				r.Attempts = append(r.Attempts, a)
			}
		})
	}
	// expires has the result of a status fixture's attempt expire at offset from the time its success was proved.
	expires := func(file string, proved func(a *storage.AttemptStatus) *timestamppb.Timestamp, offset time.Duration) proto.Message {
		return attempt(file, func(a *storage.AttemptStatus) {
			a.Result.ExpiresAt = timestamppb.New(proved(a).AsTime().Add(offset))
		})
	}
	completed := func(a *storage.AttemptStatus) *timestamppb.Timestamp { return a.GetReadCompletion().GetCompletedAt() }
	acknowledged := func(a *storage.AttemptStatus) *timestamppb.Timestamp { return a.GetCommitAck().GetServerTime() }
	observed := func(a *storage.AttemptStatus) *timestamppb.Timestamp { return a.GetFenceEvidence().GetObservedAt() }
	// repoint rebinds the proposal fixture, then edits it and its pointer's published variant.
	repoint := func(change func(r *storage.ProposalRecord, p *storage.PublishedPointer)) proto.Message {
		return edit("proposal.pb", func(m proto.Message) {
			r := m.(*storage.ProposalRecord)
			rebindProposal(t, r)
			current := &storage.CurrentRecord{}
			if err := proto.Unmarshal(r.PointerBytes, current); err != nil {
				t.Fatal(err)
			}
			change(r, current.GetPublished())
			var err error
			if r.PointerBytes, err = proto.Marshal(current); err != nil {
				t.Fatal(err)
			}
		})
	}
	committed := goldenMessage[*storage.StatusRecord](t, goldens, "committed-status.pb").GetAttempts()[0]
	genesisFence := goldenMessage[*storage.StatusRecord](t, goldens, "uncommitted-status.pb").GetAttempts()[0].GetFenceEvidence()
	execution := goldenMessage[*storage.StatusRecord](t, goldens, "pending-status.pb").GetAttempts()[0].GetExecution()
	reason := goldenMessage[*storage.StatusRecord](t, goldens, "admission-failed-status.pb").GetAttempts()[0].GetReason()
	zero := strings.Repeat("0", 64)

	// Each error edits one fault into a fixture; the successes show that the constructions alone add none.
	type recordCase struct {
		name string
		msg  proto.Message
	}
	valid := []recordCase{
		{"Success: rebound proposal", edit("proposal.pb", func(m proto.Message) { rebindProposal(t, m.(*storage.ProposalRecord)) })},
		{"Success: unreferenced data candidate", candidates(
			storage.ObjectRole_OBJECT_ROLE_DATA, storage.CandidateReason_CANDIDATE_REASON_UNREFERENCED,
		)},
		{"Success: validated table with one image", validated(&storage.ValidatedTable{TableUuid: goldenUUID(1), Before: state(goldenUUID(1))})},
		{"Success: recovery assignment in its generation", assigned("recovery-generation.pb", "")},
		{"Success: recovery assignments of distinct tables", assigned(
			"recovery-generation.pb", "", named("a", goldenUUID(1)), named("b", goldenUUID(2)), named("c", goldenUUID(3)),
		)},
		{"Success: failed admission before the active attempt", history(2, "admission-failed-status.pb", "admitting-status.pb")},
		{"Success: executing attempt", attempt("pending-status.pb", func(a *storage.AttemptStatus) {
			a.Phase = storage.AttemptPhase_ATTEMPT_PHASE_EXECUTING
		})},
		{"Success: prepared attempt", attempt("pending-status.pb", func(a *storage.AttemptStatus) {
			a.Phase, a.Capability, a.MayPublish = storage.AttemptPhase_ATTEMPT_PHASE_PREPARED, committed.GetCapability(), true
		})},
		{"Success: committing attempt", attempt("pending-status.pb", func(a *storage.AttemptStatus) {
			a.Phase, a.Capability, a.MayPublish = storage.AttemptPhase_ATTEMPT_PHASE_COMMITTING, committed.GetCapability(), true
		})},
		{"Success: stopping attempt without a capability", attempt("pending-status.pb", func(a *storage.AttemptStatus) {
			a.Phase = storage.AttemptPhase_ATTEMPT_PHASE_STOPPING
		})},
		{"Success: stopping attempt that may still publish", attempt("pending-status.pb", func(a *storage.AttemptStatus) {
			a.Phase, a.Capability, a.MayPublish = storage.AttemptPhase_ATTEMPT_PHASE_STOPPING, committed.GetCapability(), true
		})},
		{"Success: result expires as its read completes", expires("read-complete-status.pb", completed, 0)},
		{"Success: result expires as its commit is acknowledged", expires("committed-status.pb", acknowledged, 0)},
		{"Success: result expires as its commit is observed", expires("fenced-commit-status.pb", observed, 0)},
		{"Success: read completes and its result expires at the epoch", attempt("read-complete-status.pb", func(a *storage.AttemptStatus) {
			a.ReadCompletion.CompletedAt, a.Result.ExpiresAt = &timestamppb.Timestamp{}, &timestamppb.Timestamp{}
		})},
		{"Success: read completes and its result expires in year one", attempt("read-complete-status.pb", func(a *storage.AttemptStatus) {
			const yearOne = -62135596800
			a.ReadCompletion.CompletedAt, a.Result.ExpiresAt = &timestamppb.Timestamp{Seconds: yearOne}, &timestamppb.Timestamp{Seconds: yearOne}
		})},
		{"Success: result registration without an intent", edit("read-lifetimes.pb", func(m proto.Message) {
			r := m.(*storage.LifetimesRecord).Registrations[0]
			r.Kind, r.Attempt.Intent, r.OutputPrefixes = storage.RegistrationKind_REGISTRATION_KIND_RESULT, nil, nil
		})},
	}
	invalid := []recordCase{
		{"Error: two assignments of one table", assigned(
			"recovery-generation.pb", "", named("a", goldenUUID(1)), named("b", goldenUUID(2)), named("c", goldenUUID(1)),
		)},
		{"Error: generation recovers itself", edit("recovery-generation.pb", func(m proto.Message) {
			r := m.(*storage.GenerationRecord)
			r.GetRecovery().Generation = r.Generation
		})},
		{"Error: authorization recovers its own target generation", edit("recovery-authorization.pb", func(m proto.Message) {
			b := m.(*storage.AuthorizationRecord).Body
			b.GetRecovery().Generation = b.TargetGeneration
		})},
		{"Error: validated table without an image", validated(&storage.ValidatedTable{TableUuid: goldenUUID(1)})},
		{"Error: validated table with another table's image", validated(&storage.ValidatedTable{
			TableUuid: goldenUUID(1), After: state(goldenUUID(2)),
		})},
		{"Error: genesis generation with an assignment", assigned("genesis-generation.pb", "")},
		{"Error: assignment to an owner of another generation", assigned("recovery-generation.pb", goldenUUID(98))},
		{"Error: unsupported format version", edit("identity.pb", func(m proto.Message) { m.(*storage.IdentityRecord).FormatVersion = 2 })},
		{"Error: empty principal tenant", edit("identity.pb", func(m proto.Message) { m.(*storage.IdentityRecord).Principal.TenantId = "" })},
		{"Error: Entra subject is not a UUID", edit("identity.pb", func(m proto.Message) { m.(*storage.IdentityRecord).Principal.SubjectId = "subject" })},
		{"Error: container name too long", edit("identity.pb", func(m proto.Message) {
			m.(*storage.IdentityRecord).Catalog.Container = "a" + strings.Repeat("-a", 40)
		})},
		{"Error: account name has upper case", edit("identity.pb", func(m proto.Message) { m.(*storage.IdentityRecord).Catalog.Account = "Store" })},
		{"Error: scope prefix has a trailing slash", edit("identity.pb", func(m proto.Message) { m.(*storage.IdentityRecord).Catalog.Prefix = "iceflow/" })},
		{"Error: request kind is not a method path", edit("identity.pb", func(m proto.Message) { m.(*storage.IdentityRecord).RequestKind = "ReplaceGrants" })},
		{"Error: unspecified execution mode", edit("identity.pb", func(m proto.Message) {
			m.(*storage.IdentityRecord).ExecutionMode = storage.ExecutionMode_EXECUTION_MODE_UNSPECIFIED
		})},
		{"Error: unknown execution mode", edit("identity.pb", func(m proto.Message) { m.(*storage.IdentityRecord).ExecutionMode = 99 })},
		{"Error: admitted after the requested deadline", edit("identity.pb", func(m proto.Message) {
			r := m.(*storage.IdentityRecord)
			r.AdmittedDeadline = timestamppb.New(r.RequestedDeadline.AsTime().Add(1))
		})},
		{"Error: timestamp outside years 0001 through 9999", edit("identity.pb", func(m proto.Message) {
			m.(*storage.IdentityRecord).CreatedAt = &timestamppb.Timestamp{Seconds: math.MinInt64}
		})},
		{"Error: transaction ID is upper-case hex", edit("identity.pb", func(m proto.Message) {
			r := m.(*storage.IdentityRecord)
			r.TransactionId = strings.ToUpper(r.TransactionId)
		})},
		{"Error: location escapes a safe byte", edit("intent.pb", func(m proto.Message) {
			m.(*storage.IntentRecord).Identity.Location = "az://warehouse/iceflow/%69dentity.pb"
		})},
		{"Error: output prefix without a trailing slash", edit("intent.pb", func(m proto.Message) {
			r := m.(*storage.IntentRecord)
			r.OutputPrefixes[0] = strings.TrimSuffix(r.OutputPrefixes[0], "/")
		})},
		{"Error: publication intent without a reservation", edit("intent.pb", func(m proto.Message) {
			m.(*storage.IntentRecord).ReservationTicketId = nil
		})},
		{"Error: read intent with a reservation", edit("read-intent.pb", func(m proto.Message) {
			m.(*storage.IntentRecord).ReservationTicketId = proto.String(goldenUUID(1))
		})},
		{"Error: unsorted effective reads", edit("intent.pb", func(m proto.Message) {
			m.(*storage.IntentRecord).EffectiveReads = []*storage.TableID{tableID(goldenUUID(2)), tableID(goldenUUID(1))}
		})},
		{"Error: duplicate effective writes", edit("intent.pb", func(m proto.Message) {
			m.(*storage.IntentRecord).EffectiveWrites = []*storage.TableID{tableID(goldenUUID(1)), tableID(goldenUUID(1))}
		})},
		{"Error: commit without its proof", edit("committed-status.pb", func(m proto.Message) {
			m.(*storage.StatusRecord).Attempts[0].CommitAck = nil
		})},
		{"Error: commit with two proofs", edit("committed-status.pb", func(m proto.Message) {
			m.(*storage.StatusRecord).Attempts[0].FenceEvidence = fence
		})},
		{"Error: terminal attempt marked active", edit("committed-status.pb", func(m proto.Message) {
			m.(*storage.StatusRecord).ActiveAttempt = proto.Uint64(1)
		})},
		{"Error: attempt after a commit", edit("committed-status.pb", func(m proto.Message) {
			r := m.(*storage.StatusRecord)
			next := proto.Clone(r.Attempts[0]).(*storage.AttemptStatus)
			next.AttemptId = 2
			r.Attempts = append(r.Attempts, next)
		})},
		{"Error: pending attempt not marked active", edit("pending-status.pb", func(m proto.Message) {
			m.(*storage.StatusRecord).ActiveAttempt = nil
		})},
		{"Error: admitting attempt with execution state", edit("admitting-status.pb", func(m proto.Message) {
			r := m.(*storage.StatusRecord)
			r.Attempts[len(r.Attempts)-1].Execution = goldenMessage[*storage.StatusRecord](t, goldens, "pending-status.pb").GetAttempts()[0].GetExecution()
		})},
		{"Error: fence bytes do not match their SHA-256", edit("fenced-commit-status.pb", func(m proto.Message) {
			f := m.(*storage.StatusRecord).Attempts[0].FenceEvidence
			f.PointerSha256 = strings.Repeat("0", 64)
		})},
		{"Error: fence ancestry does not start at its pointer", edit("fenced-commit-status.pb", func(m proto.Message) {
			m.(*storage.StatusRecord).Attempts[0].FenceEvidence.Ancestry[0].Sha256 = strings.Repeat("0", 64)
		})},
		{"Error: fence pointer is not a valid pointer", edit("fenced-commit-status.pb", func(m proto.Message) {
			f := m.(*storage.StatusRecord).Attempts[0].FenceEvidence
			f.PointerBytes = goldens["identity.pb"].raw
			sum := sha256.Sum256(f.PointerBytes)
			f.PointerSha256 = hex.EncodeToString(sum[:])
		})},
		{"Error: conflict without a competing publication", edit("conflicted-status.pb", func(m proto.Message) {
			f := m.(*storage.StatusRecord).Attempts[0].FenceEvidence
			f.Ancestry = f.Ancestry[:1]
		})},
		{"Error: registration expires after its deadline", edit("active-lifetimes.pb", func(m proto.Message) {
			r := m.(*storage.LifetimesRecord).Registrations[0]
			r.ExpiresAt = timestamppb.New(r.AbsoluteDeadline.AsTime().Add(1))
		})},
		{"Error: writer registration without an intent", edit("active-lifetimes.pb", func(m proto.Message) {
			r := m.(*storage.LifetimesRecord).Registrations[0]
			r.Attempt.Intent, r.OutputPrefixes = nil, nil
		})},
		{"Error: duplicate registration", edit("active-lifetimes.pb", func(m proto.Message) {
			r := m.(*storage.LifetimesRecord)
			r.Registrations = append(r.Registrations, r.Registrations[0])
		})},
		{"Error: reservation expires after its hard deadline", edit("active-lifetimes.pb", func(m proto.Message) {
			r := m.(*storage.LifetimesRecord).Reservation
			r.ExpiresAt = timestamppb.New(r.HardDeadline.AsTime().Add(1))
		})},
		{"Error: duplicate root snapshot", edit("roots.pb", func(m proto.Message) {
			r := m.(*storage.RootsRecord)
			r.Snapshots = append(r.Snapshots, r.Snapshots[0])
		})},
		{"Error: control validation changes table state", edit("validation.pb", func(m proto.Message) {
			m.(*storage.ValidationRecord).FinalTableStateSha256 = strings.Repeat("0", 64)
		})},
		{"Error: ordinary validation in genesis mode", edit("validation.pb", func(m proto.Message) {
			m.(*storage.ValidationRecord).Mode = storage.ValidationMode_VALIDATION_MODE_GENESIS
		})},
		{"Error: genesis receipt in control mode", edit("genesis-validation.pb", func(m proto.Message) {
			m.(*storage.GenesisValidationRecord).Mode = storage.ValidationMode_VALIDATION_MODE_CONTROL
		})},
		{"Error: generation member-set digest mismatch", edit("genesis-generation.pb", func(m proto.Message) {
			m.(*storage.GenerationRecord).Members[0].Weight = 2
		})},
		{"Error: authorization valid for no time", edit("genesis-authorization.pb", func(m proto.Message) {
			b := m.(*storage.AuthorizationRecord).Body
			b.NotBefore = b.ExpiresAt
		})},
		{"Error: authorization signature is not a detached JWS", edit("genesis-authorization.pb", func(m proto.Message) {
			m.(*storage.AuthorizationRecord).Signature = proto.String("header.payload.signature")
		})},
		{"Error: current pointer without a variant", edit("genesis-current.pb", func(m proto.Message) {
			m.(*storage.CurrentRecord).Pointer = nil
		})},
		{"Error: proposal digest is not its preimage's", edit("proposal.pb", func(m proto.Message) {
			m.(*storage.ProposalRecord).ProposalDigest = strings.Repeat("0", 64)
		})},
		{"Error: proposal pointer bytes are another pointer", edit("proposal.pb", func(m proto.Message) {
			m.(*storage.ProposalRecord).PointerBytes = goldens["genesis-current.pb"].raw
		})},
		{"Error: proposal for another attempt", edit("proposal.pb", func(m proto.Message) {
			m.(*storage.ProposalRecord).AttemptId = 2
		})},
		{"Error: proposal snapshot is invalid", edit("proposal.pb", func(m proto.Message) {
			r := m.(*storage.ProposalRecord)
			r.Preimage.Snapshot.ParentSnapshotSha256 = "parent"
			rebindProposal(t, r)
		})},
		{"Error: proposal pointer does not point to its snapshot", edit("proposal.pb", func(m proto.Message) {
			r := m.(*storage.ProposalRecord)
			r.Preimage.Pointer.SnapshotId = goldenUUID(99)
			rebindProposal(t, r)
		})},
		{"Error: sweep frozen at another sequence", edit("sweep.pb", func(m proto.Message) {
			m.(*storage.SweepRecord).FreezeSequence = 7
		})},
		{"Error: candidate is a catalog snapshot", candidates(
			storage.ObjectRole_OBJECT_ROLE_CATALOG_SNAPSHOT, storage.CandidateReason_CANDIDATE_REASON_UNREFERENCED,
		)},
		{"Error: expired-result candidate is not a result", candidates(
			storage.ObjectRole_OBJECT_ROLE_DATA, storage.CandidateReason_CANDIDATE_REASON_RESULT_EXPIRED,
		)},
		{"Error: invalid result batch", edit("typed-result.pb", func(m proto.Message) {
			r := m.(*storage.ResultPayload)
			r.Results[0].Rows[0].Values = nil
		})},
		{"Error: unset error category", edit("read-failed-status.pb", func(m proto.Message) {
			m.(*storage.StatusRecord).Attempts[0].Reason.Category = pb.ErrorCategory_ERROR_CATEGORY_UNSPECIFIED
		})},
		{"Error: active attempt before a later attempt", history(1, "admitting-status.pb", "admission-failed-status.pb")},
		{"Error: two active attempts", history(2, "admitting-status.pb", "admitting-status.pb")},
		{"Error: attempt IDs descend", edit("admission-failed-status.pb", func(m proto.Message) {
			r := m.(*storage.StatusRecord)
			first := proto.Clone(r.Attempts[0]).(*storage.AttemptStatus)
			first.AttemptId = 2
			r.Attempts = append([]*storage.AttemptStatus{first}, r.Attempts...)
		})},
		{"Error: read-only attempt with a capability", attempt("read-complete-status.pb", func(a *storage.AttemptStatus) {
			a.Capability = committed.GetCapability()
		})},
		{"Error: uncommitted attempt with a result", attempt("uncommitted-status.pb", func(a *storage.AttemptStatus) {
			a.Result = committed.GetResult()
		})},
		{"Error: pending attempt with a reason", attempt("pending-status.pb", func(a *storage.AttemptStatus) { a.Reason = reason })},
		{"Error: resolving attempt with fence evidence", attempt("indeterminate-status.pb", func(a *storage.AttemptStatus) {
			a.FenceEvidence = fence
		})},
		{"Error: executing attempt with a capability", attempt("pending-status.pb", func(a *storage.AttemptStatus) {
			a.Phase, a.Capability = storage.AttemptPhase_ATTEMPT_PHASE_EXECUTING, committed.GetCapability()
		})},
		{"Error: prepared attempt that may not publish", attempt("pending-status.pb", func(a *storage.AttemptStatus) {
			a.Phase, a.Capability = storage.AttemptPhase_ATTEMPT_PHASE_PREPARED, committed.GetCapability()
		})},
		{"Error: resolving attempt with a capability that may not publish", attempt("indeterminate-status.pb", func(a *storage.AttemptStatus) {
			a.MayPublish = false
		})},
		{"Error: indeterminate stopping attempt without a capability", attempt("pending-status.pb", func(a *storage.AttemptStatus) {
			a.Phase, a.Outcome = storage.AttemptPhase_ATTEMPT_PHASE_STOPPING, storage.AttemptOutcome_ATTEMPT_OUTCOME_INDETERMINATE
		})},
		{"Error: failed admission that may still publish", attempt("admission-failed-status.pb", func(a *storage.AttemptStatus) {
			a.MayPublish = true
		})},
		{"Error: failed admission with execution state", attempt("admission-failed-status.pb", func(a *storage.AttemptStatus) {
			a.Execution = execution
		})},
		{"Error: terminal attempt with a pending outcome", attempt("admission-failed-status.pb", func(a *storage.AttemptStatus) {
			a.Outcome = storage.AttemptOutcome_ATTEMPT_OUTCOME_PENDING
		})},
		{"Error: commit acknowledged under another lease", attempt("committed-status.pb", func(a *storage.AttemptStatus) {
			a.CommitAck.PublicationLeaseId = goldenUUID(99)
		})},
		{"Error: commit acknowledged at the genesis snapshot", attempt("committed-status.pb", func(a *storage.AttemptStatus) {
			a.CommitAck.Snapshot.Sequence = 0
		})},
		{"Error: commit proved by a genesis pointer", attempt("fenced-commit-status.pb", func(a *storage.AttemptStatus) {
			a.FenceEvidence = genesisFence
		})},
		{"Error: uncommitted attempt without a reason", attempt("uncommitted-status.pb", func(a *storage.AttemptStatus) { a.Reason = nil })},
		{"Error: conflicted attempt with a reason", attempt("conflicted-status.pb", func(a *storage.AttemptStatus) { a.Reason = reason })},
		{"Error: conflict observed at its own base", attempt("conflicted-status.pb", func(a *storage.AttemptStatus) {
			a.Execution.BaseEtag = a.FenceEvidence.PointerEtag
		})},
		{"Error: completed read with a reason", attempt("read-complete-status.pb", func(a *storage.AttemptStatus) { a.Reason = reason })},
		{"Error: read completed by another registration", attempt("read-complete-status.pb", func(a *storage.AttemptStatus) {
			a.ReadCompletion.RegistrationId = goldenUUID(99)
		})},
		{"Error: failed read without its stop", attempt("read-failed-status.pb", func(a *storage.AttemptStatus) { a.ReadStop = nil })},
		{"Error: failed read without a reason", attempt("read-failed-status.pb", func(a *storage.AttemptStatus) { a.Reason = nil })},
		{"Error: read stopped by another registration", attempt("read-failed-status.pb", func(a *storage.AttemptStatus) {
			a.ReadStop.RegistrationId = goldenUUID(99)
		})},
		{"Error: result expires before its read completes", expires("read-complete-status.pb", completed, -1)},
		{"Error: result expires before its commit is acknowledged", expires("committed-status.pb", acknowledged, -1)},
		{"Error: result expires before its commit is observed", expires("fenced-commit-status.pb", observed, -1)},
		{"Error: result expires at the epoch before its read completes", attempt("read-complete-status.pb", func(a *storage.AttemptStatus) {
			a.Result.ExpiresAt = &timestamppb.Timestamp{}
		})},
		{"Error: fence reuses the publication lease", attempt("uncommitted-status.pb", func(a *storage.AttemptStatus) {
			a.FenceEvidence.LeaseId = a.Capability.PublicationLeaseId
		})},
		{"Error: fence ancestry does not descend", attempt("fenced-commit-status.pb", func(a *storage.AttemptStatus) {
			a.FenceEvidence.Ancestry[1].Sequence = a.FenceEvidence.Ancestry[0].Sequence
		})},
		{"Error: fence pointer has an unsupported format version", attempt("fenced-commit-status.pb", func(a *storage.AttemptStatus) {
			current := &storage.CurrentRecord{}
			if err := proto.Unmarshal(a.FenceEvidence.PointerBytes, current); err != nil {
				t.Fatal(err)
			}
			current.FormatVersion = 2
			var err error
			if a.FenceEvidence.PointerBytes, err = proto.Marshal(current); err != nil {
				t.Fatal(err)
			}
			sum := sha256.Sum256(a.FenceEvidence.PointerBytes)
			a.FenceEvidence.PointerSha256 = hex.EncodeToString(sum[:])
		})},
		{"Error: intent created after its deadline", edit("intent.pb", func(m proto.Message) {
			r := m.(*storage.IntentRecord)
			r.CreatedAt = timestamppb.New(r.AbsoluteDeadline.AsTime().Add(1))
		})},
		{"Error: read intent with an effective write", edit("read-intent.pb", func(m proto.Message) {
			m.(*storage.IntentRecord).EffectiveWrites = []*storage.TableID{tableID(goldenUUID(1))}
		})},
		{"Error: read intent with two output prefixes", edit("read-intent.pb", func(m proto.Message) {
			r := m.(*storage.IntentRecord)
			r.OutputPrefixes = append(r.OutputPrefixes, "iceflow/u/")
		})},
		{"Error: writer registration without output prefixes", edit("active-lifetimes.pb", func(m proto.Message) {
			m.(*storage.LifetimesRecord).Registrations[0].OutputPrefixes = nil
		})},
		{"Error: durable reader registration without an intent", edit("read-lifetimes.pb", func(m proto.Message) {
			r := m.(*storage.LifetimesRecord).Registrations[0]
			r.Attempt.Intent, r.OutputPrefixes = nil, nil
		})},
		{"Error: result registration with an intent", edit("read-lifetimes.pb", func(m proto.Message) {
			m.(*storage.LifetimesRecord).Registrations[0].Kind = storage.RegistrationKind_REGISTRATION_KIND_RESULT
		})},
		{"Error: proposal and its pointer agree on another digest", repoint(func(r *storage.ProposalRecord, p *storage.PublishedPointer) {
			r.ProposalDigest, p.ProposalDigest = zero, zero
		})},
		{"Error: proposal pointer names another proposal digest", repoint(func(_ *storage.ProposalRecord, p *storage.PublishedPointer) {
			p.ProposalDigest = zero
		})},
		{"Error: proposal pointer names another snapshot hash", repoint(func(_ *storage.ProposalRecord, p *storage.PublishedPointer) {
			p.SnapshotSha256 = zero
		})},
		{"Error: proposal pointer body is at another sequence", repoint(func(_ *storage.ProposalRecord, p *storage.PublishedPointer) {
			p.Body.Sequence++
		})},
	}
	groups := []struct {
		tests   []recordCase
		wantErr bool
	}{{tests: valid}, {tests: invalid, wantErr: true}}

	for _, group := range groups {
		for _, test := range group.tests {
			raw, err := proto.Marshal(test.msg)
			if err != nil {
				t.Fatal(err)
			}
			if err := decodeRecord(t.Context(), raw, test.msg.ProtoReflect().Type().New().Interface()); (err != nil) != group.wantErr {
				t.Errorf("TestRecordInvalid(%s): decodeRecord got err == %v, want error %t", test.name, err, group.wantErr)
			}
			if _, err := encodeRecord(t.Context(), test.msg); (err != nil) != group.wantErr {
				t.Errorf("TestRecordInvalid(%s): encodeRecord got err == %v, want error %t", test.name, err, group.wantErr)
			}
		}
	}
}

// TestRecordRules requires a rule for every field of every message that a control record, preimage or authorization
// body reaches, and no rule for anything else, so the frozen layout and the rules cannot drift apart.
func TestRecordRules(t *testing.T) {
	t.Parallel()
	seen := map[protoreflect.FullName]bool{}
	var visit func(md protoreflect.MessageDescriptor)
	visit = func(md protoreflect.MessageDescriptor) {
		if seen[md.FullName()] || md.FullName() == timestampMd {
			return
		}
		seen[md.FullName()] = true
		fieldRules, ok := rules[md.FullName()]
		if !ok {
			t.Errorf("TestRecordRules: %s has no rules", md.FullName())
			return
		}
		for name := range fieldRules {
			if md.Fields().ByName(name) == nil {
				t.Errorf("TestRecordRules: %s has a rule for no field %s", md.FullName(), name)
			}
		}
		for i := 0; i < md.Fields().Len(); i++ {
			fd := md.Fields().Get(i)
			rule, ok := fieldRules[fd.Name()]
			switch {
			case !ok:
				t.Errorf("TestRecordRules: %s has no rule", fd.FullName())
				continue
			case fd.Kind() == protoreflect.BoolKind && !rule.optional:
				t.Errorf("TestRecordRules: %s is a bool, so false must be allowed", fd.FullName())
			case fd.Kind() == protoreflect.StringKind && rule.text == ruleAny && !rule.delegate:
				t.Errorf("TestRecordRules: %s has no text rule", fd.FullName())
			case fd.Kind() != protoreflect.StringKind && rule.text != ruleAny:
				t.Errorf("TestRecordRules: %s has a text rule but is not a string", fd.FullName())
			case rule.one && fd.Kind() != protoreflect.Uint32Kind:
				t.Errorf("TestRecordRules: %s is a version but not a uint32", fd.FullName())
			case !fd.IsList() && (rule.key != nil || rule.nonempty):
				t.Errorf("TestRecordRules: %s is not a list but has a set key or must be nonempty", fd.FullName())
			}
			if fd.Message() != nil && !rule.delegate {
				visit(fd.Message())
			}
		}
	}
	for name := range controlRecords {
		visit(messageDescriptor(t, name))
	}
	for _, name := range semanticKinds {
		visit(messageDescriptor(t, name))
	}
	for name := range rules {
		if !seen[name] {
			t.Errorf("TestRecordRules: %s has rules but no record reaches it", name)
		}
	}
}

func messageDescriptor(t *testing.T, name protoreflect.FullName) protoreflect.MessageDescriptor {
	t.Helper()
	mt, err := protoregistry.GlobalTypes.FindMessageByName(name)
	if err != nil {
		t.Fatal(err)
	}
	return mt.Descriptor()
}

// wireField appends field name of md holding value, which is the encoding of a message, string or bytes.
func wireField(b []byte, md protoreflect.MessageDescriptor, name protoreflect.Name, value []byte) []byte {
	b = protowire.AppendTag(b, md.Fields().ByName(name).Number(), protowire.BytesType)
	return protowire.AppendBytes(b, value)
}

// proposalWithConstraint returns a proposal record holding one table that holds one constraint with the given
// encoding. Only the scan's bounds are under test; the record is otherwise incomplete.
func proposalWithConstraint(constraints ...[]byte) []byte {
	var table []byte
	for _, c := range constraints {
		table = wireField(table, (&storage.CatalogTable{}).ProtoReflect().Descriptor(), "constraints", c)
	}
	body := wireField(nil, (&storage.SnapshotBody{}).ProtoReflect().Descriptor(), "tables", table)
	preimage := wireField(nil, (&storage.ProposalPreimage{}).ProtoReflect().Descriptor(), "snapshot", body)
	return wireField(nil, (&storage.ProposalRecord{}).ProtoReflect().Descriptor(), "preimage", preimage)
}

// keyRuns returns a constraint definition member holding one packed run of field IDs for each run.
func keyRuns(member protoreflect.Name, runs ...[]int32) []byte {
	var b []byte
	for _, run := range runs {
		var packed []byte
		for _, id := range run {
			packed = protowire.AppendVarint(packed, uint64(id))
		}
		key := wireField(nil, (&pb.KeyConstraint{}).ProtoReflect().Descriptor(), "field_ids", packed)
		b = wireField(b, (&pb.Constraint{}).ProtoReflect().Descriptor(), member, key)
	}
	return b
}

func idRange(from, count int) []int32 {
	ids := make([]int32, count)
	for i := range ids {
		ids[i] = int32(from + i)
	}
	return ids
}

// TestRecordCeilings rejects oversized, overly broad, overly deep and malformed encodings before they are unmarshaled.
func TestRecordCeilings(t *testing.T) {
	t.Parallel()
	goldens := readGoldens(t)
	identity := goldens["identity.pb"].raw
	attempts := protowire.Number((&storage.StatusRecord{}).ProtoReflect().Descriptor().Fields().ByName("attempts").Number())
	var broad []byte
	for range maxMessages {
		broad = protowire.AppendBytes(protowire.AppendTag(broad, attempts, protowire.BytesType), nil)
	}
	deep := &pb.Expression{}
	for range recordDepth {
		deep = &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Arguments: []*pb.Expression{deep}}}}
	}
	nested, err := proto.Marshal(&storage.ProposalRecord{Preimage: &storage.ProposalPreimage{Snapshot: &storage.SnapshotBody{
		Tables: []*storage.CatalogTable{{Constraints: []*pb.Constraint{{
			Definition: &pb.Constraint_Check{Check: &pb.CheckConstraint{Predicate: deep}},
		}}}},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	formatVersion := (&storage.IdentityRecord{}).ProtoReflect().Descriptor().Fields().ByName("format_version").Number()

	tests := []struct {
		name     string
		ctx      func(*testing.T) context.Context
		data     []byte
		msg      proto.Message
		canceled bool
	}{
		{name: "Error: more than 100,000 messages", data: broad, msg: &storage.StatusRecord{}},
		{name: "Error: deeper than the record depth", data: nested, msg: &storage.ProposalRecord{}},
		{
			name: "Error: unknown field",
			data: protowire.AppendVarint(protowire.AppendTag(slices.Clone(identity), 99, protowire.VarintType), 1),
			msg:  &storage.IdentityRecord{},
		},
		{
			name: "Error: wrong wire type",
			data: protowire.AppendBytes(protowire.AppendTag(slices.Clone(identity), formatVersion, protowire.BytesType), nil),
			msg:  &storage.IdentityRecord{},
		},
		{name: "Error: truncated", data: identity[:len(identity)-1], msg: &storage.IdentityRecord{}},
		{
			name: "Error: numbers outside a constraint definition",
			data: protowire.AppendVarint(protowire.AppendTag(nil, attempts, protowire.VarintType), 1),
			msg:  &storage.StatusRecord{},
		},
		{name: "Error: not a control record", data: goldens["genesis-snapshot.pb"].raw, msg: &storage.SnapshotRecord{}},
		{name: "Error: canceled before decoding", ctx: canceled, data: identity, msg: &storage.IdentityRecord{}, canceled: true},
		{
			name: "Error: canceled while decoding", ctx: newCancelOnSecondCheck, data: identity, msg: &storage.IdentityRecord{},
			canceled: true,
		},
	}

	for _, test := range tests {
		ctx := t.Context()
		if test.ctx != nil {
			ctx = test.ctx(t)
		}
		err := decodeRecord(ctx, test.data, test.msg)
		switch {
		case err == nil:
			t.Errorf("TestRecordCeilings(%s): got err == nil, want err != nil", test.name)
		case test.canceled && !errors.Is(err, context.Canceled):
			t.Errorf("TestRecordCeilings(%s): got err == %s, want context.Canceled", test.name, err)
		}
	}

	if _, err := encodeRecord(t.Context(), &storage.SnapshotRecord{}); err == nil {
		t.Error("TestRecordCeilings(encode a snapshot record): got err == nil, want err != nil")
	}
	unsorted := goldenMessage[*storage.RootsRecord](t, goldens, "roots.pb")
	unsorted.OutputPrefixes = []string{"b/", "a/"}
	if _, err := encodeRecord(t.Context(), unsorted); err == nil {
		t.Error("TestRecordCeilings(encode an unsorted set): got err == nil, want err != nil")
	}
}

// TestRecordPackedRuns decodes proposals whose snapshot constraints split their field IDs across packed runs.
// Unmarshaling copies a list's earlier numbers for every run, so these encodings, a few hundred kilobytes at most,
// would allocate about 72 MB if they were unmarshaled; the scan must charge that growth and reject them first. It
// measures process-wide allocation, so it is not parallel.
func TestRecordPackedRuns(t *testing.T) {
	split := make([][]int32, 6_000)
	for i := range split {
		split[i] = []int32{int32(i + 1)}
	}
	merged := make([][]int32, 850)
	for i := range merged {
		merged[i] = idRange(i*50+1, 50)
	}
	var fresh [][]byte
	for i := range 5_000 {
		// Each constraint merges two runs into its key and then replaces it, all within its own count.
		member := keyRuns("primary_key", []int32{1}, []int32{2})
		member = append(member, keyRuns("unique", nil, []int32{3})...)
		member = append(member, keyRuns("unique", idRange(i, 1))...)
		fresh = append(fresh, member)
	}

	tests := []struct {
		name    string
		data    []byte
		wantErr bool
	}{
		{name: "Success: fresh constraints keep their own counts", data: proposalWithConstraint(fresh...)},
		{name: "Error: one ID per run", data: proposalWithConstraint(keyRuns("primary_key", split...)), wantErr: true},
		{name: "Error: merged definitions", data: proposalWithConstraint(keyRuns("unique", merged...)), wantErr: true},
	}

	for _, test := range tests {
		var before, after runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&before)
		b := budget{ctx: t.Context()}
		b.scan(test.data, (&storage.ProposalRecord{}).ProtoReflect().Descriptor(), 1, true, nil)
		err := decodeRecord(t.Context(), test.data, &storage.ProposalRecord{})
		runtime.ReadMemStats(&after)
		switch {
		case (b.err != nil) != test.wantErr:
			t.Errorf("TestRecordPackedRuns(%s): scan got err == %v, want error %t", test.name, b.err, test.wantErr)
		case err == nil:
			t.Errorf("TestRecordPackedRuns(%s): decodeRecord accepted an incomplete proposal", test.name)
		}
		if grew := after.TotalAlloc - before.TotalAlloc; test.wantErr && grew > 16*sizes.MiB {
			t.Errorf("TestRecordPackedRuns(%s): decoding allocated %d bytes, want at most %d", test.name, grew, 16*sizes.MiB)
		}
	}
}

// TestRecordLateCancel cancels decodeRecord's context only once the record is unmarshaled, so the decode fails only
// if it checks its context again after it unmarshals and checks the record.
func TestRecordLateCancel(t *testing.T) {
	t.Parallel()
	raw := readGoldens(t)["initial-lifetimes.pb"].raw

	tests := []struct {
		name    string
		late    bool
		wantErr bool
	}{
		{name: "Success: live context"},
		{name: "Error: canceled once unmarshaled", late: true, wantErr: true},
	}

	for _, test := range tests {
		m := &storage.LifetimesRecord{}
		ctx := t.Context()
		if test.late {
			ctx = newCancelOnceDecoded(t, m)
		}
		err := decodeRecord(ctx, raw, m)
		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestRecordLateCancel(%s): got err == nil, want err != nil", test.name)
		case err != nil && !test.wantErr:
			t.Errorf("TestRecordLateCancel(%s): got err == %s, want err == nil", test.name, err)
		case err != nil && !errors.Is(err, context.Canceled):
			t.Errorf("TestRecordLateCancel(%s): got err == %s, want context.Canceled", test.name, err)
		}
	}
}

// TestRecordRawSize decodes, encodes, digests and signs valid records of exactly 64 MiB, and rejects each one a byte
// longer before its semantic checks. Those check a location by escaping it again, which allocates several times its
// length, so each record holds a 4 MiB location and pads the rest in text checked in place: checking the location
// first allocates more than earlyAlloc. It measures process-wide allocation, so it is not parallel.
func TestRecordRawSize(t *testing.T) {
	goldens := readGoldens(t)
	// sized lengthens m's location by 4 MiB, then pads m's text so m encodes in size bytes.
	sized := func(t *testing.T, m proto.Message, location, pad *string, size int) proto.Message {
		t.Helper()
		*location += strings.Repeat("a", 4*sizes.MiB)
		*pad += strings.Repeat("a", size-proto.Size(m))
		// The pad's length prefix grows too; trimming the excess does not shrink it again.
		*pad = (*pad)[:len(*pad)-(proto.Size(m)-size)]
		b := budget{ctx: t.Context()}
		if b.walk(m.ProtoReflect(), 1); b.err != nil || proto.Size(m) != size {
			t.Fatalf("TestRecordRawSize: %s of %d bytes, want %d: %v", m.ProtoReflect().Descriptor().FullName(), proto.Size(m), size, b.err)
		}
		return m
	}
	intent := func(t *testing.T, size int) proto.Message {
		r := goldenMessage[*storage.IntentRecord](t, goldens, "intent.pb")
		return sized(t, r, &r.Identity.Location, &r.BaseEtag, size)
	}
	preimage := func(t *testing.T, size int) proto.Message {
		p := goldenMessage[*storage.ProposalPreimage](t, goldens, "proposal-preimage.pb")
		return sized(t, p, &p.Snapshot.ParentSnapshotLocation, &p.Snapshot.NamespaceCreateGrants[0].Namespace, size)
	}
	recovery := func(t *testing.T, size int) proto.Message {
		b := goldenMessage[*storage.AuthorizationRecord](t, goldens, "recovery-authorization.pb").GetBody()
		return sized(t, b, &b.GetRecovery().ActivationSnapshot.Location, &b.Reason, size)
	}
	// Each call prepares its operation, so only the operation is measured.
	decode := func(t *testing.T, m proto.Message) func() error {
		data, err := proto.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		return func() error { return decodeRecord(t.Context(), data, m.ProtoReflect().Type().New().Interface()) }
	}
	encode := func(t *testing.T, m proto.Message) func() error {
		return func() error { _, err := encodeRecord(t.Context(), m); return err }
	}
	canonical := func(t *testing.T, m proto.Message) func() error {
		return func() error { _, err := cpb1(t.Context(), m.ProtoReflect()); return err }
	}
	digest := func(t *testing.T, m proto.Message) func() error {
		return func() error { _, err := semanticDigest(t.Context(), kindProposal, m); return err }
	}
	sign := func(t *testing.T, m proto.Message) func() error {
		return func() error { _, err := authorizationPayload(t.Context(), m.(*storage.AuthorizationBody)); return err }
	}

	tests := []struct {
		name    string
		build   func(t *testing.T, size int) proto.Message
		size    int
		call    func(t *testing.T, m proto.Message) func() error
		wantErr bool
	}{
		{name: "Success: decode 64 MiB", build: intent, size: maxRecordBytes, call: decode},
		{name: "Error: decode 64 MiB and a byte", build: intent, size: maxRecordBytes + 1, call: decode, wantErr: true},
		{name: "Success: encode 64 MiB", build: intent, size: maxRecordBytes, call: encode},
		{name: "Error: encode 64 MiB and a byte", build: intent, size: maxRecordBytes + 1, call: encode, wantErr: true},
		{name: "Success: CPB1 of 64 MiB", build: intent, size: maxRecordBytes, call: canonical},
		{name: "Error: CPB1 of 64 MiB and a byte", build: intent, size: maxRecordBytes + 1, call: canonical, wantErr: true},
		{name: "Success: digest 64 MiB", build: preimage, size: maxRecordBytes, call: digest},
		{name: "Error: digest 64 MiB and a byte", build: preimage, size: maxRecordBytes + 1, call: digest, wantErr: true},
		{name: "Success: sign 64 MiB", build: recovery, size: maxRecordBytes, call: sign},
		{name: "Error: sign 64 MiB and a byte", build: recovery, size: maxRecordBytes + 1, call: sign, wantErr: true},
	}

	for _, test := range tests {
		call := test.call(t, test.build(t, test.size))
		var before, after runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&before)
		err := call()
		runtime.ReadMemStats(&after)
		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestRecordRawSize(%s): got err == nil, want err != nil", test.name)
		case err != nil && !test.wantErr:
			t.Errorf("TestRecordRawSize(%s): got err == %s, want err == nil", test.name, err)
		}
		if allocated := after.TotalAlloc - before.TotalAlloc; test.wantErr && allocated >= earlyAlloc {
			t.Errorf("TestRecordRawSize(%s): allocated %d bytes before failing, want fewer than %d", test.name, allocated, earlyAlloc)
		}
	}
}

// TestRecordPointerBudget charges the current pointers that a status record's fence evidence embeds to the record's
// message ceiling, once each: the record's and its pointers' messages, merged occurrences included, may number at most
// maxMessages however they are split. A record holds outerMessages and an unmerged genesis pointer innerMessages; both
// are pinned, so the boundaries are exact.
func TestRecordPointerBudget(t *testing.T) {
	t.Parallel()
	const outerMessages, innerMessages = 9, 3
	const base = outerMessages + innerMessages
	goldens := readGoldens(t)
	genesis := goldenMessage[*storage.CurrentRecord](t, goldens, "genesis-current.pb")
	// current prepends extra empty genesis pointer occurrences, which unmarshaling merges, to the genesis pointer.
	current := func(extra int) []byte {
		var data []byte
		for range extra {
			data = protowire.AppendBytes(protowire.AppendTag(data, 2, protowire.BytesType), nil)
		}
		return append(data, goldens["genesis-current.pb"].raw...)
	}
	// uncommitted has one definitively uncommitted attempt for each extra, proved by a genesis pointer that holds that
	// many extra occurrences.
	uncommitted := func(extras ...int) *storage.StatusRecord {
		status := goldenMessage[*storage.StatusRecord](t, goldens, "fenced-commit-status.pb")
		template := status.Attempts[0]
		template.Outcome, template.Capability, template.Result = storage.AttemptOutcome_ATTEMPT_OUTCOME_DEFINITIVELY_UNCOMMITTED, nil, nil
		template.Reason = &pb.ErrorDetail{
			Category: pb.ErrorCategory_ERROR_CATEGORY_REQUEST, Kind: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, Permanent: true,
		}
		status.Attempts = nil
		for i, extra := range extras {
			a := proto.Clone(template).(*storage.AttemptStatus)
			a.AttemptId = uint64(i + 1)
			a.FenceEvidence.PointerBytes = current(extra)
			sum := sha256.Sum256(a.FenceEvidence.PointerBytes)
			a.FenceEvidence.PointerSha256 = hex.EncodeToString(sum[:])
			a.FenceEvidence.Ancestry = []*storage.SnapshotRef{pointerRef(genesis)}
			status.Attempts = append(status.Attempts, a)
		}
		return status
	}
	// merged encodes uncommitted(inner) with outer extra empty occurrences of its attempt's updated_at, which
	// unmarshaling merges.
	merged := func(outer, inner int) []byte {
		status := uncommitted(inner)
		attempt, err := proto.Marshal(status.Attempts[0])
		if err != nil {
			t.Fatal(err)
		}
		updatedAt := status.Attempts[0].ProtoReflect().Descriptor().Fields().ByName("updated_at").Number()
		for range outer {
			attempt = protowire.AppendBytes(protowire.AppendTag(attempt, updatedAt, protowire.BytesType), nil)
		}
		status.Attempts = nil
		data, err := proto.Marshal(status)
		if err != nil {
			t.Fatal(err)
		}
		attempts := status.ProtoReflect().Descriptor().Fields().ByName("attempts").Number()
		return protowire.AppendBytes(protowire.AppendTag(data, attempts, protowire.BytesType), attempt)
	}
	for _, pin := range []struct {
		name string
		m    proto.Message
		want int
	}{{"status", uncommitted(0), outerMessages}, {"genesis-current.pb", genesis, innerMessages}} {
		b := budget{ctx: t.Context()}
		if b.walk(pin.m.ProtoReflect(), 1); b.err != nil || b.messages != pin.want {
			t.Fatalf("TestRecordPointerBudget(%s): walk charged %d messages, want %d: %v", pin.name, b.messages, pin.want, b.err)
		}
	}

	// A record is encoded and decoded; data is only decoded.
	type row struct {
		name    string
		record  *storage.StatusRecord
		data    []byte
		wantErr bool
	}
	tests := []row{{name: "Success: two genesis pointers", record: uncommitted(0, 0)}}
	for _, total := range []int{maxMessages - 1, maxMessages} {
		tests = append(tests,
			row{name: fmt.Sprintf("Success: %d messages, 50,000 merged in the pointer", total), data: merged(total-base-50_000, 50_000)},
			row{name: fmt.Sprintf("Success: %d messages, merged in the record", total), data: merged(total-base, 0)},
			row{name: fmt.Sprintf("Success: %d messages, merged in the pointer", total), record: uncommitted(total - base)},
		)
	}
	tests = append(tests,
		row{name: "Error: two pointers of 60,003 messages", record: uncommitted(60_000, 60_000), wantErr: true},
		row{name: "Error: maxMessages+1 messages, merged in the pointer", record: uncommitted(maxMessages + 1 - base), wantErr: true},
		row{name: "Error: maxMessages+1 messages, 50,000 merged in the pointer", data: merged(maxMessages+1-base-50_000, 50_000), wantErr: true},
		row{name: "Error: 60,000 merged in the record and 50,000 in the pointer", data: merged(60_000, 50_000), wantErr: true},
	)

	for _, test := range tests {
		data := test.data
		if test.record != nil {
			if _, err := encodeRecord(t.Context(), test.record); (err != nil) != test.wantErr {
				t.Errorf("TestRecordPointerBudget(%s): encodeRecord got err == %v, want error %t", test.name, err, test.wantErr)
			}
			var err error
			if data, err = proto.Marshal(test.record); err != nil {
				t.Fatal(err)
			}
		}
		if len(data) > 500*sizes.KiB {
			t.Fatalf("TestRecordPointerBudget(%s): %d bytes, want at most 500 KiB", test.name, len(data))
		}
		if err := decodeRecord(t.Context(), data, &storage.StatusRecord{}); (err != nil) != test.wantErr {
			t.Errorf("TestRecordPointerBudget(%s): decodeRecord got err == %v, want error %t", test.name, err, test.wantErr)
		}
	}
}

// rebindProposal recomputes a proposal's digest after an edit to its preimage and rewrites its pointer bytes to name
// that digest, so the edit is the record's only fault.
func rebindProposal(t *testing.T, r *storage.ProposalRecord) {
	t.Helper()
	digest, err := hashPreimage(t.Context(), kindProposal, r.Preimage)
	if err != nil {
		t.Fatal(err)
	}
	current := &storage.CurrentRecord{}
	if err := proto.Unmarshal(r.PointerBytes, current); err != nil {
		t.Fatal(err)
	}
	r.ProposalDigest = digestText(digest)
	current.GetPublished().ProposalDigest, current.GetPublished().Body = r.ProposalDigest, r.Preimage.Pointer
	if r.PointerBytes, err = proto.Marshal(current); err != nil {
		t.Fatal(err)
	}
}
