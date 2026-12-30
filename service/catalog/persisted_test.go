package catalog_test

import (
	"bytes"
	"encoding/hex"
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/testing/protocmp"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
)

func TestPersistedCPB1(t *testing.T) {
	t.Parallel()
	unknownRef := &storage.Ref{}
	unknownRef.ProtoReflect().SetUnknown(protowire.AppendVarint(protowire.AppendTag(nil, 99, protowire.VarintType), 1))

	// These are primitive CPB1 vectors. An isolated message need not be a
	// domain-valid stored record.
	tests := []struct {
		name    string
		msg     proto.Message
		wantHex string
		wantErr bool
	}{
		{
			name:    "Success: uint64 above 2^53",
			msg:     &storage.SnapshotRef{Sequence: 9007199254740993},
			wantHex: "208180808080808010",
		},
		{
			name:    "Success: maximum uint64",
			msg:     &storage.SnapshotRef{Sequence: math.MaxUint64},
			wantHex: "20ffffffffffffffffff01",
		},
		{
			name: "Success: implicit default is omitted",
			msg:  &storage.StatusRecord{},
		},
		{
			name:    "Success: optional explicit zero is present",
			msg:     &storage.StatusRecord{ActiveAttempt: proto.Uint64(0)},
			wantHex: "3000",
		},
		{
			name:    "Success: sint64 oneof uses zigzag",
			msg:     &pb.Scalar{Value: &pb.Scalar_Integer{Integer: -1}},
			wantHex: "2001",
		},
		{
			name:    "Success: negative int32 oneof is sign extended",
			msg:     &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: -1}},
			wantHex: "18ffffffffffffffffff01",
		},
		{
			name:    "Success: fixed32 oneof is little endian",
			msg:     &pb.Scalar{Value: &pb.Scalar_Float32Bits{Float32Bits: 0x80000000}},
			wantHex: "2d00000080",
		},
		{
			name:    "Success: packed repeated keeps order and default elements",
			msg:     &pb.KeyConstraint{FieldIds: []int32{1, 0, 300}},
			wantHex: "0a040100ac02",
		},
		{
			name:    "Success: present empty oneof message",
			msg:     &pb.Scalar{Value: &pb.Scalar_Null{Null: &pb.Null{}}},
			wantHex: "1200",
		},
		{
			name:    "Success: precomposed UTF-8 is exact",
			msg:     &storage.Scope{Prefix: "\u00e9"},
			wantHex: "1a02c3a9",
		},
		{
			name:    "Success: decomposed UTF-8 is not normalized",
			msg:     &storage.Scope{Prefix: "e\u0301"},
			wantHex: "1a0365cc81",
		},
		{
			name:    "Error: invalid UTF-8",
			msg:     &storage.Scope{Prefix: string([]byte{0xff})},
			wantErr: true,
		},
		{
			name:    "Error: unknown field in nested message",
			msg:     &storage.SnapshotBody{GenerationRecord: unknownRef},
			wantErr: true,
		},
		{
			name:    "Error: unknown enum value",
			msg:     &storage.Object{Role: storage.ObjectRole(999)},
			wantErr: true,
		},
	}

	for _, test := range tests {
		want := hexVector(t, test.wantHex)
		got, err := cpb1(test.msg.ProtoReflect())
		if (err != nil) != test.wantErr {
			t.Errorf("%s: error %v, wantErr %v", test.name, err, test.wantErr)
			continue
		}
		if err == nil && !bytes.Equal(got, want) {
			t.Errorf("%s: got %x, want %x", test.name, got, want)
		}
	}
	canonical := hexVector(t, "0a0361626312036465661a0178")
	reordered := hexVector(t, "1a017812036465660a03616263")
	if sha(canonical) == sha(reordered) {
		t.Error("different raw protobuf encodings have the same object hash")
	}
	wantScope := &storage.Scope{Account: "abc", Container: "def", Prefix: "x"}
	for _, raw := range [][]byte{canonical, reordered} {
		got := &storage.Scope{}
		if err := decodeStrict(raw, got); err != nil {
			t.Fatal(err)
		}
		if diff := cmp.Diff(wantScope, got, protocmp.Transform()); diff != "" {
			t.Errorf("Scope (-want +got):\n%s", diff)
		}
		encoded, err := cpb1(got.ProtoReflect())
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(encoded, canonical) {
			t.Errorf("Scope: got CPB1 %x, want %x", encoded, canonical)
		}
	}
}

func TestPersistedSemanticHashes(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name, kind, want string
		msg              proto.Message
		wantErr          bool
	}{
		{"Success: empty table-state domain", "table_state", "f78d01344667918bb8a8913ff6ac31b186826ffd49fe88e1e2d8aa0c37cab9c1",
			&storage.TableStatePreimage{FormatVersion: 1}, false},
		{"Success: distinct graph domain", "constraint_graph", "35766f2328536095c1222ccaa5624c2f0ac8c23bf976dddca4d1e93f720a0d86",
			&storage.ConstraintGraphPreimage{FormatVersion: 1}, false},
		{"Error: unknown semantic kind", "other", "", &storage.TableStatePreimage{FormatVersion: 1}, true},
		{"Error: wrong message for domain", "constraint_graph", "", &storage.TableStatePreimage{FormatVersion: 1}, true},
		{"Error: unsupported version", "table_state", "", &storage.TableStatePreimage{FormatVersion: 2}, true},
		{"Error: missing semantic table identity", "constraint_set", "", &storage.ConstraintSetPreimage{FormatVersion: 1}, true},
	} {
		got, err := hsem(test.kind, test.msg)
		if (err != nil) != test.wantErr {
			t.Errorf("%s: error %v, wantErr %v", test.name, err, test.wantErr)
		} else if err == nil && got != test.want {
			t.Errorf("%s: got %s, want %s", test.name, got, test.want)
		}
	}
	files, err := readPersistedFixtures()
	if err != nil {
		t.Fatal(err)
	}
	members := fixtureClone[*storage.MemberSetPreimage](t, files, "member-preimage.pb")
	second := proto.Clone(members.Members[0]).(*storage.Member)
	second.NodeId, second.ProcessIncarnation, second.ReplicaId = "node-b", fixtureUUID(40), 2
	second.Endpoint, second.RaftEndpoint = "dns:///node-b.iceflow:443", "node-b:26000"
	members.Members[0].ReplicaId = 10
	members.Members = append(members.Members, second)
	before := proto.Clone(members)
	a := fixtureHash(t, "member_set", members)
	sorted := proto.Clone(members).(*storage.MemberSetPreimage)
	slices.Reverse(sorted.Members)
	b := fixtureHash(t, "member_set", sorted)
	if a != b {
		t.Error("member set permutation changed its semantic digest")
	}
	if diff := cmp.Diff(before, members, protocmp.Transform()); diff != "" {
		t.Errorf("hashing mutated its input (-want +got):\n%s", diff)
	}
	sorted.Members[1].ReplicaId = sorted.Members[0].ReplicaId
	if _, err := hsem("member_set", sorted); err == nil {
		t.Error("duplicate logical member keys were accepted")
	}
	key := fixtureClone[*storage.KeySchemaPreimage](t, files, "key-schema-preimage.pb")
	secondKey := proto.Clone(key.KeySchema.Fields[0]).(*storage.KeyField)
	secondKey.FieldId = 2
	key.KeySchema.Fields = append(key.KeySchema.Fields, secondKey)
	a = fixtureHash(t, "key_schema", key)
	slices.Reverse(key.KeySchema.Fields)
	if a == fixtureHash(t, "key_schema", key) {
		t.Error("ordered key fields did not affect the digest")
	}
	constraint := &pb.Constraint{
		Id: fixtureUUID(50), Name: "original", Definition: &pb.Constraint_Unique{Unique: &pb.KeyConstraint{FieldIds: []int32{1}}},
	}
	project := func(c *pb.Constraint) *storage.ConstraintDefinitionPreimage {
		return &storage.ConstraintDefinitionPreimage{
			FormatVersion: 1, TableUuid: fixtureUUID(51), ConstraintId: c.Id,
			Deferrable: c.Deferrable, InitiallyDeferred: c.InitiallyDeferred,
			Definition: &storage.ConstraintDefinitionPreimage_Unique{Unique: c.GetUnique()},
		}
	}
	a = fixtureHash(t, "constraint_definition", project(constraint))
	constraint.Name = "renamed"
	if a != fixtureHash(t, "constraint_definition", project(constraint)) {
		t.Error("display-name-only change altered the definition digest")
	}
	constraint.GetUnique().FieldIds[0] = 2
	if a == fixtureHash(t, "constraint_definition", project(constraint)) {
		t.Error("changed key definition did not alter its digest")
	}
}

func TestPersistedInvalidRecords(t *testing.T) {
	t.Parallel()
	files, err := readPersistedFixtures()
	if err != nil {
		t.Fatal(err)
	}
	badVersion := fixtureClone[*storage.IdentityRecord](t, files, "identity.pb")
	badVersion.FormatVersion = 2
	missingTenant := fixtureClone[*storage.IdentityRecord](t, files, "identity.pb")
	missingTenant.Principal.TenantId = ""
	badSubject := fixtureClone[*storage.IdentityRecord](t, files, "identity.pb")
	badSubject.Principal.SubjectId = "not-a-uuid"
	longContainer := fixtureClone[*storage.IdentityRecord](t, files, "identity.pb")
	longContainer.Catalog.Container = "a" + strings.Repeat("-a", 40)
	badEscape := fixtureClone[*storage.IntentRecord](t, files, "intent.pb")
	badEscape.Identity.Location = "az://warehouse/iceflow/%69dentity.pb"
	missingProof := fixtureClone[*storage.StatusRecord](t, files, "committed-status.pb")
	missingProof.Attempts[0].CommitAck = nil
	doubleProof := fixtureClone[*storage.StatusRecord](t, files, "committed-status.pb")
	doubleProof.Attempts[0].FenceEvidence = fixtureClone[*storage.StatusRecord](t, files, "fenced-commit-status.pb").Attempts[0].FenceEvidence
	stillActive := fixtureClone[*storage.StatusRecord](t, files, "committed-status.pb")
	stillActive.ActiveAttempt = proto.Uint64(1)
	badRead := fixtureClone[*storage.IntentRecord](t, files, "read-intent.pb")
	badRead.ReservationTicketId = proto.String(fixtureUUID(1))
	missingCategory := fixtureClone[*storage.StatusRecord](t, files, "read-failed-status.pb")
	missingCategory.Attempts[0].Reason.Category = pb.ErrorCategory_ERROR_CATEGORY_UNSPECIFIED
	badFence := fixtureClone[*storage.StatusRecord](t, files, "uncommitted-status.pb")
	badFence.Attempts[0].FenceEvidence.PointerBytes = []byte{0x08, 0x01}
	badAncestry := fixtureClone[*storage.StatusRecord](t, files, "uncommitted-status.pb")
	badAncestry.Attempts[0].FenceEvidence.Ancestry[0].Sha256 = strings.Repeat("0", 64)
	badConflict := fixtureClone[*storage.StatusRecord](t, files, "conflicted-status.pb")
	badConflict.Attempts[0].FenceEvidence = fixtureClone[*storage.StatusRecord](t, files, "uncommitted-status.pb").Attempts[0].FenceEvidence
	badAckLease := fixtureClone[*storage.StatusRecord](t, files, "committed-status.pb")
	badAckLease.Attempts[0].CommitAck.PublicationLeaseId = fixtureUUID(40)
	reusedFence := fixtureClone[*storage.StatusRecord](t, files, "fenced-commit-status.pb")
	reusedFence.Attempts[0].FenceEvidence.LeaseId = reusedFence.Attempts[0].Capability.PublicationLeaseId
	laterAttempt := fixtureClone[*storage.StatusRecord](t, files, "committed-status.pb")
	later := fixtureClone[*storage.StatusRecord](t, files, "admission-failed-status.pb").Attempts[0]
	later.AttemptId = 2
	laterAttempt.Attempts = append(laterAttempt.Attempts, later)
	genesis := fixtureClone[*storage.SnapshotRecord](t, files, "genesis-snapshot.pb")
	genesis.GetGenesis().ProtoReflect().SetUnknown(protowire.AppendVarint(protowire.AppendTag(nil, 20, protowire.VarintType), 1))
	badMode := fixtureClone[*storage.GenesisValidationRecord](t, files, "genesis-validation.pb")
	badMode.Mode = storage.ValidationMode_VALIDATION_MODE_DATA
	badRequestKind := fixtureClone[*storage.RequestPreimage](t, files, "request-preimage.pb")
	badRequestKind.RequestKind = "bad"
	badNamespace := fixtureClone[*storage.ProposalPreimage](t, files, "proposal-preimage.pb")
	badNamespace.Snapshot.NamespaceCreateGrants[0].Namespace = "sales/sub"
	floatingKey := fixtureClone[*storage.KeySchemaPreimage](t, files, "key-schema-preimage.pb")
	floatingKey.KeySchema.Fields[0].Type = primitive(pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT32)
	compoundKey := fixtureClone[*storage.KeySchemaPreimage](t, files, "key-schema-preimage.pb")
	compoundKey.KeySchema.Fields[0].Type = &pb.DataType{Kind: &pb.DataType_Structure{Structure: &pb.StructType{
		Fields: []*pb.Field{{Id: 2, Name: "nested", Type: primitive(pb.PrimitiveType_PRIMITIVE_TYPE_INT64)}},
	}}}
	badKeyHash := fixtureClone[*storage.IndexManifestRecord](t, files, "index-manifest.pb")
	badKeyHash.KeySchemaSha256 = strings.Repeat("0", 64)
	emptyWithRuns := fixtureClone[*storage.IndexManifestRecord](t, files, "index-manifest.pb")
	emptyWithRuns.Runs = []*storage.IndexRun{{
		Location: "az://warehouse/iceflow/index-run.sst", Sha256: strings.Repeat("0", 64), ByteLength: 1, Entries: 1,
	}}
	badInventory := fixtureClone[*storage.InventoryRecord](t, files, "inventory.pb")
	badInventory.Objects = []*storage.Object{fixtureClone[*storage.UploadIntentRecord](t, files, "upload-result.pb").Object}
	badField := fixtureClone[*storage.ConstraintDefinitionPreimage](t, files, "constraint-definition-preimage.pb")
	badField.GetPrimaryKey().FieldIds[0] = 0
	badDeferral := fixtureClone[*storage.ConstraintDefinitionPreimage](t, files, "constraint-definition-preimage.pb")
	badDeferral.InitiallyDeferred = true
	badNotNull := fixtureClone[*storage.ConstraintDefinitionPreimage](t, files, "constraint-definition-preimage.pb")
	badNotNull.Definition = &storage.ConstraintDefinitionPreimage_NotNull{NotNull: &pb.NotNullConstraint{FieldId: 1}}
	badNotNull.Deferrable = true
	validFK := fixtureClone[*storage.ConstraintDefinitionPreimage](t, files, "constraint-definition-preimage.pb")
	validFK.Definition = &storage.ConstraintDefinitionPreimage_ForeignKey{ForeignKey: &pb.ForeignKeyConstraint{
		ChildFieldIds: []int32{1}, ParentTableUuid: fixtureUUID(41), ParentConstraintId: fixtureUUID(42),
		OnDelete: pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION, OnUpdate: pb.ReferenceAction_REFERENCE_ACTION_RESTRICT,
	}}
	badFKAction := proto.Clone(validFK).(*storage.ConstraintDefinitionPreimage)
	badFKAction.GetForeignKey().OnDelete = pb.ReferenceAction_REFERENCE_ACTION_UNSPECIFIED
	badFKIdentity := proto.Clone(validFK).(*storage.ConstraintDefinitionPreimage)
	badFKIdentity.GetForeignKey().ParentTableUuid = "not-a-uuid"
	for _, test := range []struct {
		name    string
		msg     proto.Message
		wantErr bool
	}{
		{"Error: unsupported record version", badVersion, true},
		{"Error: missing principal tenant", missingTenant, true},
		{"Error: malformed Entra subject", badSubject, true},
		{"Error: oversized Azure container", longContainer, true},
		{"Error: noncanonical percent escape", badEscape, true},
		{"Error: commit without evidence", missingProof, true},
		{"Error: conflicting commit proofs", doubleProof, true},
		{"Error: terminal active marker", stillActive, true},
		{"Error: read has a publication ticket", badRead, true},
		{"Error: failure has no typed category", missingCategory, true},
		{"Error: changed observed pointer bytes", badFence, true},
		{"Error: ancestry hash differs from observed pointer", badAncestry, true},
		{"Error: conflict still observes the unchanged base", badConflict, true},
		{"Error: acknowledgement belongs to another lease", badAckLease, true},
		{"Error: fence reuses the publication lease", reusedFence, true},
		{"Error: attempt follows successful commitment", laterAttempt, true},
		{"Error: fabricated genesis field", genesis, true},
		{"Error: ordinary mode on genesis receipt", badMode, true},
		{"Error: malformed request kind", badRequestKind, true},
		{"Error: namespace contains a slash", badNamespace, true},
		{"Error: floating-point index key", floatingKey, true},
		{"Error: compound index key", compoundKey, true},
		{"Error: index key schema hash mismatch", badKeyHash, true},
		{"Error: index without a data snapshot has runs", emptyWithRuns, true},
		{"Error: table inventory includes the result", badInventory, true},
		{"Error: nonpositive constraint field ID", badField, true},
		{"Error: initially deferred nondeferrable key", badDeferral, true},
		{"Error: deferrable not-null constraint", badNotNull, true},
		{"Error: unspecified FK action", badFKAction, true},
		{"Error: malformed FK parent identity", badFKIdentity, true},
		{"Success: committed record", files["committed-status.pb"].msg, false},
		{"Success: read failure without publication fence", files["read-failed-status.pb"].msg, false},
		{"Success: resolved FK shape", validFK, false},
		{"Success: empty complete index", files["index-manifest.pb"].msg, false},
	} {
		raw, err := proto.Marshal(test.msg)
		if err != nil {
			t.Fatalf("%s: encode: %s", test.name, err)
		}
		decoded := test.msg.ProtoReflect().New().Interface()
		err = decodeStrict(raw, decoded)
		if err == nil {
			err = checkFixtureMessage(decoded)
		}
		if (err != nil) != test.wantErr {
			t.Errorf("%s: error %v, wantErr %v", test.name, err, test.wantErr)
		}
	}
	for _, test := range []struct {
		name, location string
		wantErr        bool
	}{
		{"Success: reserved container", "az://$web/iceflow/catalog/current.pb", false},
		{"Success: internal empty segment", "az://warehouse/iceflow//catalog/current.pb", false},
		{"Success: literal escaped dot segment", "az://warehouse/iceflow/%2E%2E/current.pb", false},
		{"Error: unescaped dot segment", "az://warehouse/iceflow/../current.pb", true},
		{"Error: escaped structural slash", "az://warehouse/iceflow%2Fcatalog/current.pb", true},
		{"Error: query in an object URI", "az://warehouse/iceflow/current.pb?token=x", true},
		{"Error: fragment in an object URI", "az://warehouse/iceflow/current.pb#", true},
	} {
		err := checkTextField("location", test.location)
		if (err != nil) != test.wantErr {
			t.Errorf("%s: error %v, wantErr %v", test.name, err, test.wantErr)
		}
	}
}

func TestPersistedGraphTampering(t *testing.T) {
	t.Parallel()
	baseline, err := readPersistedFixtures()
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name, file string
		change     func(proto.Message)
		rebuild    bool
		wantErr    bool
	}{
		{"Success: unchanged graph", "", nil, false, false},
		{"Success: synthetic graph without faults", "", nil, true, false},
		{"Error: proposal digest is not its semantic hash", "published-snapshot.pb", func(m proto.Message) {
			m.(*storage.SnapshotRecord).GetPublished().ProposalDigest = strings.Repeat("0", 64)
		}, true, true},
		{"Error: retained pointer bytes name another pointer", "proposal.pb", func(m proto.Message) {
			m.(*storage.ProposalRecord).PointerBytes = bytes.Clone(baseline["genesis-current.pb"].raw)
		}, true, true},
		{"Error: transaction ID does not hash its identity", "identity-preimage.pb", func(m proto.Message) {
			m.(*storage.TransactionIdentityPreimage).IdempotencyKey = "another-key"
		}, true, true},
		{"Error: mismatched receipt input", "validation.pb", func(m proto.Message) {
			m.(*storage.ValidationRecord).ConstraintGraphSha256 = strings.Repeat("0", 64)
		}, true, true},
		{"Error: committed capability names another digest", "committed-status.pb", func(m proto.Message) {
			m.(*storage.StatusRecord).Attempts[0].Capability.ProposalDigest = strings.Repeat("0", 64)
		}, false, true},
		{"Error: mutable pointer names another proposal", "published-current.pb", func(m proto.Message) {
			m.(*storage.CurrentRecord).GetPublished().ProposalDigest = strings.Repeat("0", 64)
		}, true, true},
		{"Error: read status names another registration", "read-complete-status.pb", func(m proto.Message) {
			m.(*storage.StatusRecord).Attempts[0].Execution.RegistrationId = fixtureUUID(30)
		}, false, true},
		{"Error: acknowledgement names a different valid snapshot", "committed-status.pb", func(m proto.Message) {
			m.(*storage.StatusRecord).Attempts[0].CommitAck.Snapshot = fixtureClone[*storage.IntentRecord](t, baseline, "intent.pb").Base
		}, false, true},
		{"Error: detached member preimage", "member-preimage.pb", func(m proto.Message) {
			m.(*storage.MemberSetPreimage).Members[0].Weight++
		}, false, true},
		{"Error: detached identity preimage", "identity-preimage.pb", func(m proto.Message) {
			m.(*storage.TransactionIdentityPreimage).IdempotencyKey = "another-key"
		}, false, true},
		{"Error: detached proposal preimage", "proposal-preimage.pb", func(m proto.Message) {
			m.(*storage.ProposalPreimage).Snapshot.NamespaceCreateGrants[0].Namespace = "another"
		}, false, true},
		{"Error: nonempty genesis table preimage", "empty-tables-preimage.pb", func(m proto.Message) {
			m.(*storage.TableStatePreimage).Tables = fixtureClone[*storage.TableStatePreimage](t, baseline, "table-state-preimage.pb").Tables
		}, false, true},
		{"Error: nonempty genesis constraint graph", "empty-graph-preimage.pb", func(m proto.Message) {
			set := fixtureClone[*storage.ConstraintSetPreimage](t, baseline, "constraint-set-preimage.pb")
			m.(*storage.ConstraintGraphPreimage).Tables = []*storage.TableConstraintSet{{
				TableUuid: set.TableUuid, ConstraintSetSha256: fixtureHash(t, "constraint_set", set),
			}}
		}, false, true},
		{"Error: recovery authorization disagrees with members", "recovery-authorization.pb", func(m proto.Message) {
			m.(*storage.AuthorizationRecord).Body.MemberSetSha256 = strings.Repeat("0", 64)
		}, true, true},
		{"Error: sweep names another candidate digest", "sweep.pb", func(m proto.Message) {
			m.(*storage.SweepRecord).CandidatesManifest.Sha256 = strings.Repeat("0", 64)
		}, false, true},
		{"Error: detached index key preimage", "key-schema-preimage.pb", func(m proto.Message) {
			m.(*storage.KeySchemaPreimage).KeySchema.Fields[0].Type = primitive(pb.PrimitiveType_PRIMITIVE_TYPE_INT32)
		}, false, true},
		{"Error: table-state names another constraint digest", "table-state-preimage.pb", func(m proto.Message) {
			m.(*storage.TableStatePreimage).Tables[0].ConstraintsSha256 = strings.Repeat("0", 64)
		}, false, true},
	} {
		files, err := readPersistedFixtures()
		if err != nil {
			t.Fatal(err)
		}
		if test.rebuild {
			// Inject before sealing dependents, so stale raw references cannot mask a semantic failure.
			files = buildPersistedFixtures(t, func(name string, m proto.Message) {
				if test.change != nil && name == test.file {
					test.change(m)
				}
			})
			if test.change == nil {
				if len(files) != len(baseline) {
					t.Errorf("%s: got %d fixtures, want %d", test.name, len(files), len(baseline))
				}
				for name, file := range files {
					golden := baseline[name]
					if golden == nil || !bytes.Equal(file.raw, golden.raw) || !proto.Equal(file.entry, golden.entry) {
						t.Errorf("%s: %s differs from its golden fixture", test.name, name)
					}
				}
			}
		} else if test.change != nil {
			file := files[test.file]
			test.change(file.msg)
			file.raw, err = proto.Marshal(file.msg)
			if err != nil {
				t.Fatal(err)
			}
			file.entry.Sha256 = sha(file.raw)
		}
		if err := checkFixtureGraph(files); (err != nil) != test.wantErr {
			t.Errorf("%s: error %v, wantErr %v", test.name, err, test.wantErr)
		}
	}
}

func TestResultPayload(t *testing.T) {
	t.Parallel()
	files, err := readPersistedFixtures()
	if err != nil {
		t.Fatal(err)
	}
	result := fixtureClone[*storage.ResultPayload](t, files, "typed-result.pb")
	row := result.Results[0].Rows[0]
	labels := []string{}
	for _, column := range result.Results[0].Schema.Columns {
		labels = append(labels, column.Label)
	}
	if diff := cmp.Diff([]string{"x", "X", "x", "bits", "decimal", "time", "nullable"}, labels); diff != "" {
		t.Errorf("ordered labels (-want +got):\n%s", diff)
	}
	if !bytes.Equal(row.Values[0].GetBinary(), []byte{0, 1, 255}) ||
		row.Values[1].GetText() != "e\u0301" || row.Values[2].GetInteger() != 9007199254740993 ||
		row.Values[3].GetFloat64Bits() != 0x8000000000000000 || row.Values[5].GetTemporal() != math.MaxInt64 ||
		row.Values[6].GetNull() == nil {
		t.Error("typed payload bytes/bits/presence changed")
	}
	badWidth := proto.Clone(result).(*storage.ResultPayload)
	badWidth.Results[0].Rows[0].Values = badWidth.Results[0].Rows[0].Values[:1]
	badType := proto.Clone(result).(*storage.ResultPayload)
	badType.Results[0].Rows[0].Values[2].Value = &pb.Scalar_Text{Text: "9007199254740993"}
	badDecimal := proto.Clone(result).(*storage.ResultPayload)
	badDecimal.Results[0].Rows[0].Values[4].Value = &pb.Scalar_Decimal{Decimal: "-0"}
	for _, test := range []struct {
		name    string
		value   *storage.ResultPayload
		wantErr bool
	}{
		{"Success: typed payload", result, false},
		{"Error: row width", badWidth, true},
		{"Error: wrong scalar arm", badType, true},
		{"Error: noncanonical decimal", badDecimal, true},
	} {
		err := checkFixtureMessage(test.value)
		if (err != nil) != test.wantErr {
			t.Errorf("%s: error %v, wantErr %v", test.name, err, test.wantErr)
		}
	}
}

func hexVector(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatalf("malformed hex vector %q: %s", s, err)
	}
	return b
}
