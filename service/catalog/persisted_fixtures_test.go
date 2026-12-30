package catalog_test

import (
	"flag"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/element-of-surprise/iceflow/proto"
	adminpb "github.com/element-of-surprise/iceflow/proto/admin"
	"github.com/element-of-surprise/iceflow/proto/storage"
)

const fixtureDir = "testdata/persisted/v1"

var updatePersisted = flag.Bool("update-persisted", false, "explicitly regenerate persisted protobuf fixtures")

type fixtureFile struct {
	entry *storage.FixtureEntry
	raw   []byte
	msg   proto.Message
}

type fixtureFiles map[string]*fixtureFile

type fixtureFault func(string, proto.Message)

func (fault fixtureFault) apply(name string, m proto.Message) {
	if fault != nil {
		fault(name, m)
	}
}

func fixtureUUID(n int) string {
	return fmt.Sprintf("00000000-0000-4000-8000-%012x", n)
}

func fixtureHash(t *testing.T, kind string, m proto.Message) string {
	t.Helper()
	digest, err := hsem(kind, m)
	if err != nil {
		t.Fatal(err)
	}
	return digest
}

func (f fixtureFiles) add(t *testing.T, name string, m proto.Message, location string, mutable bool) *storage.Ref {
	t.Helper()
	if !fixtureName(name) || f[name] != nil {
		t.Fatalf("invalid or duplicate fixture name %q", name)
	}
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha(raw)
	location = strings.ReplaceAll(location, "<sha256>", digest)
	entry := &storage.FixtureEntry{
		File: name, MessageName: string(m.ProtoReflect().Descriptor().FullName()),
		Sha256: digest, Scope: storage.FixtureScope_FIXTURE_SCOPE_GRAPH,
	}
	if location != "" {
		if mutable {
			entry.Location = &storage.FixtureEntry_MutableLocation{MutableLocation: location}
		} else {
			entry.Location = &storage.FixtureEntry_ImmutableLocation{ImmutableLocation: location}
		}
	}
	f[name] = &fixtureFile{entry: entry, raw: raw, msg: m}
	return &storage.Ref{Location: location, Sha256: digest}
}

func (f fixtureFiles) example(name, note string) {
	f[name].entry.Scope = storage.FixtureScope_FIXTURE_SCOPE_EXAMPLE
	f[name].entry.Note = note
}

func buildPersistedFixtures(t *testing.T, fault fixtureFault) fixtureFiles {
	t.Helper()
	f := fixtureFiles{}
	at := func(seconds int) *timestamppb.Timestamp {
		return timestamppb.New(time.Date(2026, 10, 1, 0, 0, seconds, 0, time.UTC))
	}
	scope := &storage.Scope{Account: "account", Container: "warehouse", Prefix: "iceflow"}
	principal := &pb.Principal{
		Provider: "entra", TenantId: fixtureUUID(1), SubjectId: fixtureUUID(2),
	}
	const root = "az://warehouse/iceflow/"
	generation, authorization := fixtureUUID(3), fixtureUUID(4)
	snapshot0, snapshot1, incarnation := fixtureUUID(5), fixtureUUID(6), fixtureUUID(7)
	registration, ticket, laneLease, publicationLease := fixtureUUID(8), fixtureUUID(9), fixtureUUID(10), fixtureUUID(11)
	members := &storage.MemberSetPreimage{FormatVersion: 1, Members: []*storage.Member{{
		NodeId: "node-a", ProcessIncarnation: incarnation, ReplicaId: 1,
		Endpoint: "dns:///node-a.iceflow:443", RaftEndpoint: "node-a:26000", Weight: 1,
	}}}
	emptyTables := &storage.TableStatePreimage{FormatVersion: 1}
	emptyGraph := &storage.ConstraintGraphPreimage{FormatVersion: 1}
	memberDigest := fixtureHash(t, "member_set", members)
	tableDigest := fixtureHash(t, "table_state", emptyTables)
	graphDigest := fixtureHash(t, "constraint_graph", emptyGraph)
	f.add(t, "member-preimage.pb", members, "", false)
	f.add(t, "empty-tables-preimage.pb", emptyTables, "", false)
	f.add(t, "empty-graph-preimage.pb", emptyGraph, "", false)
	auth := &storage.AuthorizationRecord{FormatVersion: 1, Body: &storage.AuthorizationBody{
		FormatVersion: 1, AuthorizationId: authorization,
		Origin:  &storage.AuthorizationBody_Genesis{Genesis: &storage.GenesisOrigin{}},
		Catalog: scope, TargetGeneration: generation, MemberSetSha256: memberDigest,
		IssuedBy: principal, IssuedAt: at(0), NotBefore: at(-60), ExpiresAt: at(86400),
		Reason: "structural genesis fixture; no live authority claim",
	}}
	authRef := f.add(t, "genesis-authorization.pb", auth, root+"control/genesis/"+authorization+".pb", false)
	f["genesis-authorization.pb"].entry.Note = "Unsigned structural example; no deployment permission or signature proof."
	gen := &storage.GenerationRecord{
		FormatVersion: 1, Generation: generation,
		Origin:        &storage.GenerationRecord_Genesis{Genesis: &storage.GenesisOrigin{}},
		Authorization: authRef, MemberSetSha256: memberDigest, Members: members.Members, CreatedAt: at(0),
	}
	genRef := f.add(t, "genesis-generation.pb", gen, root+"control/generations/"+generation+"/<sha256>.pb", false)
	genValidation := &storage.GenesisValidationRecord{
		FormatVersion: 1, ValidatorVersion: 1, State: storage.ValidationState_VALIDATION_STATE_VALID,
		Mode: storage.ValidationMode_VALIDATION_MODE_GENESIS, GenerationRecord: genRef,
		FinalTableStateSha256: tableDigest, ConstraintGraphSha256: graphDigest, ValidatedAt: at(1),
	}
	genReceipt := f.add(t, "genesis-validation.pb", genValidation, root+"control/genesis/receipts/<sha256>.pb", false)
	baseSnapshot := &storage.SnapshotRecord{
		FormatVersion: 1, Snapshot: &storage.SnapshotRecord_Genesis{Genesis: &storage.GenesisSnapshot{
			SnapshotId: snapshot0, CommittedAt: at(2), ClusterGeneration: generation,
			GenerationRecord: genRef, GenesisValidation: genReceipt,
		}},
	}
	baseRef := f.add(t, "genesis-snapshot.pb", baseSnapshot, root+"catalog/snapshots/"+snapshot0+".pb", false)
	base := &storage.SnapshotRef{SnapshotId: snapshot0, Location: baseRef.Location, Sha256: baseRef.Sha256}
	basePointer := &storage.CurrentRecord{
		FormatVersion: 1, Pointer: &storage.CurrentRecord_Genesis{Genesis: &storage.GenesisPointer{
			SnapshotId: snapshot0, SnapshotLocation: base.Location, SnapshotSha256: base.Sha256, GenerationRecord: genRef,
		}},
	}
	f.add(t, "genesis-current.pb", basePointer, root+"catalog/current.pb", true)
	f.add(t, "initial-lifetimes.pb", &storage.LifetimesRecord{FormatVersion: 1}, root+"control/lifetimes.pb", true)
	request := &adminpb.ReplaceGrantsRequest{
		Identity: &adminpb.ControlIdentity{Deadline: at(300)},
		Grants: &adminpb.GrantSet{Grants: &adminpb.GrantSet_NamespaceCreate{NamespaceCreate: &adminpb.NamespaceGrants{
			Namespace: "sales", Principals: []*pb.Principal{principal},
		}}},
	}
	requestBytes, err := cpb1(request.ProtoReflect())
	if err != nil {
		t.Fatal(err)
	}
	requestPreimage := &storage.RequestPreimage{
		FormatVersion: 1, RequestKind: "/iceflow.admin.AccessAdminService/ReplaceGrants", NormalizedRequest: requestBytes,
	}
	identityPreimage := &storage.TransactionIdentityPreimage{
		FormatVersion: 1, Catalog: scope, Principal: principal, IdempotencyKey: "fixture-grants",
	}
	tx := fixtureHash(t, "transaction_identity", identityPreimage)
	requestDigest := fixtureHash(t, "request", requestPreimage)
	fault.apply("identity-preimage.pb", identityPreimage)
	f.add(t, "request-preimage.pb", requestPreimage, "", false)
	f.add(t, "identity-preimage.pb", identityPreimage, "", false)
	txRoot := root + "transactions/" + tx + "/"
	attemptRoot := txRoot + "attempts/1/"
	outputPrefix := "iceflow/transactions/" + tx + "/attempts/1/"
	identity := &storage.IdentityRecord{
		FormatVersion: 1, TransactionId: tx, Catalog: scope, Principal: principal,
		IdempotencyKey: identityPreimage.IdempotencyKey, RequestKind: requestPreimage.RequestKind,
		RequestDigest: requestDigest, ExecutionMode: storage.ExecutionMode_EXECUTION_MODE_PUBLICATION,
		RequestedDeadline: at(300), AdmittedDeadline: at(300), CreatedAt: at(3),
	}
	identityRef := f.add(t, "identity.pb", identity, txRoot+"identity.pb", false)
	roots := &storage.RootsRecord{
		FormatVersion: 1, Snapshots: []*storage.SnapshotRef{base}, OutputPrefixes: []string{outputPrefix},
	}
	rootsRef := f.add(t, "roots.pb", roots, root+"control/roots/<sha256>.pb", false)
	intent := &storage.IntentRecord{
		FormatVersion: 1, TransactionId: tx, AttemptId: 1, RequestDigest: requestDigest,
		ExecutionMode: storage.ExecutionMode_EXECUTION_MODE_PUBLICATION, Identity: identityRef, Base: base,
		BaseEtag: "genesis-etag", BasePointerSha256: f["genesis-current.pb"].entry.Sha256,
		RegistrationId: registration, RegistrationIncarnation: incarnation, RootManifest: rootsRef,
		ReservationTicketId: proto.String(ticket), ConstraintGraphSha256: graphDigest,
		OutputPrefixes: []string{outputPrefix}, AbsoluteDeadline: at(300), CreatedAt: at(4),
	}
	intentRef := f.add(t, "intent.pb", intent, attemptRoot+"intent.pb", false)
	live := &storage.LifetimesRecord{
		FormatVersion: 1, Revision: 1, Registrations: []*storage.Registration{{
			Id: registration, Incarnation: incarnation, Kind: storage.RegistrationKind_REGISTRATION_KIND_WRITER,
			State: storage.RegistrationState_REGISTRATION_STATE_LIVE, RootSnapshot: base, RootManifest: rootsRef,
			OutputPrefixes: []string{outputPrefix}, ExpiresAt: at(240), AbsoluteDeadline: at(300),
			Attempt: &storage.RegistrationAttempt{TransactionId: tx, AttemptId: 1, Intent: intentRef},
		}},
		Reservation: &storage.Reservation{
			TicketId: ticket, HolderIncarnation: incarnation, LaneLeaseId: laneLease,
			TransactionId: tx, AttemptId: 1, ExpiresAt: at(240), HardDeadline: at(300),
		},
	}
	f.add(t, "active-lifetimes.pb", live, root+"control/lifetimes.pb", true)
	inventoryRef := f.add(t, "inventory.pb", &storage.InventoryRecord{
		FormatVersion: 1, TransactionId: tx, AttemptId: 1,
	}, attemptRoot+"objects.pb", false)
	validation := &storage.ValidationRecord{
		FormatVersion: 1, ValidatorVersion: 1, State: storage.ValidationState_VALIDATION_STATE_VALID,
		Mode: storage.ValidationMode_VALIDATION_MODE_CONTROL, TransactionId: tx, AttemptId: 1,
		RequestDigest: requestDigest, Base: base, BaseTableStateSha256: tableDigest,
		FinalTableStateSha256: tableDigest, ConstraintGraphSha256: graphDigest, ValidatedAt: at(10),
	}
	fault.apply("validation.pb", validation)
	validationRef := f.add(t, "validation.pb", validation, attemptRoot+"validation.pb", false)
	resultRef := f.add(t, "result.pb", &storage.ResultPayload{
		FormatVersion: 1, TransactionId: tx, AttemptId: 1, RequestDigest: requestDigest,
	}, attemptRoot+"result.pb", false)
	preimage := &storage.ProposalPreimage{
		FormatVersion: 1, Snapshot: &storage.SnapshotBody{
			SnapshotId: snapshot1, ParentSnapshotId: snapshot0, ParentSnapshotLocation: base.Location,
			ParentSnapshotSha256: base.Sha256, Sequence: 1, CommittedAt: at(11),
			TransactionId: tx, AttemptId: 1, RequestDigest: requestDigest,
			ClusterGeneration: generation, GenerationRecord: genRef,
			NamespaceCreateGrants: []*storage.NamespaceGrant{{Namespace: "sales", Principal: principal}},
		},
		Pointer: &storage.PointerBody{
			SnapshotId: snapshot1, SnapshotLocation: root + "catalog/snapshots/" + snapshot1 + ".pb",
			Sequence: 1, TransactionId: tx, AttemptId: 1, RequestDigest: requestDigest, GenerationRecord: genRef,
		},
		Result: resultRef, Validation: validationRef, PublicationLeaseId: publicationLease,
	}
	proposalDigest := fixtureHash(t, "catalog_proposal", preimage)
	f.add(t, "proposal-preimage.pb", preimage, "", false)
	finalSnapshot := &storage.SnapshotRecord{
		FormatVersion: 1, Snapshot: &storage.SnapshotRecord_Published{Published: &storage.PublishedSnapshot{
			Body: preimage.Snapshot, ProposalDigest: proposalDigest,
		}},
	}
	fault.apply("published-snapshot.pb", finalSnapshot)
	proposalDigest = finalSnapshot.GetPublished().ProposalDigest
	snapshotRef := f.add(t, "published-snapshot.pb", finalSnapshot, preimage.Pointer.SnapshotLocation, false)
	finalPointer := &storage.CurrentRecord{
		FormatVersion: 1, Pointer: &storage.CurrentRecord_Published{Published: &storage.PublishedPointer{
			Body: preimage.Pointer, SnapshotSha256: snapshotRef.Sha256, ProposalDigest: proposalDigest,
		}},
	}
	fault.apply("published-current.pb", finalPointer)
	f.add(t, "published-current.pb", finalPointer, root+"catalog/current.pb", true)
	proposal := &storage.ProposalRecord{
		FormatVersion: 1, TransactionId: tx, AttemptId: 1, RequestDigest: requestDigest,
		BaseEtag: intent.BaseEtag, Intent: intentRef, Inventory: inventoryRef, RegistrationId: registration,
		ReservationTicketId: ticket, Preimage: preimage, ProposalDigest: proposalDigest,
		SnapshotSha256: snapshotRef.Sha256, PointerBytes: f["published-current.pb"].raw,
	}
	fault.apply("proposal.pb", proposal)
	proposalRef := f.add(t, "proposal.pb", proposal, attemptRoot+"proposal.pb", false)
	for _, item := range []struct {
		name string
		ref  *storage.Ref
		role storage.ObjectRole
	}{
		{"result.pb", resultRef, storage.ObjectRole_OBJECT_ROLE_RESULT},
		{"published-snapshot.pb", snapshotRef, storage.ObjectRole_OBJECT_ROLE_CATALOG_SNAPSHOT},
	} {
		f.add(t, "upload-"+item.name, &storage.UploadIntentRecord{
			FormatVersion: 1, TransactionId: tx, AttemptId: 1, Object: &storage.Object{
				Location: item.ref.Location, Sha256: item.ref.Sha256,
				ByteLength: uint64(len(f[item.name].raw)), Role: item.role,
			},
		}, attemptRoot+"uploads/"+sha([]byte(item.ref.Location))+".pb", false)
	}
	execution := &storage.AttemptExecution{Intent: intentRef, RegistrationId: registration, BaseEtag: intent.BaseEtag}
	f.add(t, "pending-status.pb", &storage.StatusRecord{
		FormatVersion: 1, TransactionId: tx, RequestDigest: requestDigest,
		ExecutionMode: storage.ExecutionMode_EXECUTION_MODE_PUBLICATION, Revision: 1, ActiveAttempt: proto.Uint64(1),
		Attempts: []*storage.AttemptStatus{{
			AttemptId: 1, Phase: storage.AttemptPhase_ATTEMPT_PHASE_NEW,
			Outcome: storage.AttemptOutcome_ATTEMPT_OUTCOME_PENDING, UpdatedAt: at(5), Execution: execution,
		}},
	}, txRoot+"status.pb", true)
	committed := &storage.StatusRecord{
		FormatVersion: 1, TransactionId: tx, RequestDigest: requestDigest,
		ExecutionMode: storage.ExecutionMode_EXECUTION_MODE_PUBLICATION, Revision: 2,
		Attempts: []*storage.AttemptStatus{{
			AttemptId: 1, Phase: storage.AttemptPhase_ATTEMPT_PHASE_TERMINAL,
			Outcome: storage.AttemptOutcome_ATTEMPT_OUTCOME_COMMITTED, UpdatedAt: at(15), Execution: execution,
			Capability: &storage.PublicationCapability{
				Proposal: proposalRef, ProposalDigest: proposalDigest, PublicationLeaseId: publicationLease,
			},
			Result: &storage.AttemptResult{Result: resultRef, ExpiresAt: at(3600)},
			CommitAck: &storage.CommitAck{
				PublicationLeaseId: publicationLease, PointerEtag: "published-etag",
				PointerSha256: f["published-current.pb"].entry.Sha256,
				Snapshot: &storage.SnapshotRef{
					SnapshotId: snapshot1, Location: snapshotRef.Location, Sha256: snapshotRef.Sha256, Sequence: 1,
				},
				SentAt: at(12), ReceivedAt: at(14), ServerTime: at(13),
			},
		}},
	}
	f.add(t, "committed-status.pb", committed, txRoot+"status.pb", true)
	addPersistedExamples(t, f, fault)
	return f
}

func fixtureName(name string) bool {
	return name != "manifest.pb" && filepath.IsLocal(name) && filepath.Base(name) == name && strings.HasSuffix(name, ".pb")
}

func writePersistedFixtures(t *testing.T) {
	t.Helper()
	files := buildPersistedFixtures(t, nil)
	if err := os.MkdirAll(fixtureDir, 0o755); err != nil {
		t.Fatal(err)
	}
	manifest := &storage.FixtureManifest{FormatVersion: 1}
	for name, file := range files {
		if err := os.WriteFile(filepath.Join(fixtureDir, name), file.raw, 0o644); err != nil {
			t.Fatal(err)
		}
		manifest.Entries = append(manifest.Entries, file.entry)
	}
	slices.SortFunc(manifest.Entries, func(a, b *storage.FixtureEntry) int { return strings.Compare(a.File, b.File) })
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(fixtureDir, "manifest.pb"), raw, 0o644); err != nil {
		t.Fatal(err)
	}
}

var fixtureTypes = map[string]func() proto.Message{
	"CurrentRecord":               func() proto.Message { return &storage.CurrentRecord{} },
	"SnapshotRecord":              func() proto.Message { return &storage.SnapshotRecord{} },
	"IdentityRecord":              func() proto.Message { return &storage.IdentityRecord{} },
	"StatusRecord":                func() proto.Message { return &storage.StatusRecord{} },
	"IntentRecord":                func() proto.Message { return &storage.IntentRecord{} },
	"UploadIntentRecord":          func() proto.Message { return &storage.UploadIntentRecord{} },
	"InventoryRecord":             func() proto.Message { return &storage.InventoryRecord{} },
	"ValidationRecord":            func() proto.Message { return &storage.ValidationRecord{} },
	"ProposalRecord":              func() proto.Message { return &storage.ProposalRecord{} },
	"LifetimesRecord":             func() proto.Message { return &storage.LifetimesRecord{} },
	"RootsRecord":                 func() proto.Message { return &storage.RootsRecord{} },
	"AuthorizationRecord":         func() proto.Message { return &storage.AuthorizationRecord{} },
	"GenerationRecord":            func() proto.Message { return &storage.GenerationRecord{} },
	"GenesisValidationRecord":     func() proto.Message { return &storage.GenesisValidationRecord{} },
	"CandidatesRecord":            func() proto.Message { return &storage.CandidatesRecord{} },
	"SweepRecord":                 func() proto.Message { return &storage.SweepRecord{} },
	"IndexManifestRecord":         func() proto.Message { return &storage.IndexManifestRecord{} },
	"ResultPayload":               func() proto.Message { return &storage.ResultPayload{} },
	"TransactionIdentityPreimage": func() proto.Message { return &storage.TransactionIdentityPreimage{} },
	"RequestPreimage":             func() proto.Message { return &storage.RequestPreimage{} },
	"MemberSetPreimage":           func() proto.Message { return &storage.MemberSetPreimage{} },
	"ConstraintDefinitionPreimage": func() proto.Message {
		return &storage.ConstraintDefinitionPreimage{}
	},
	"ConstraintSetPreimage":    func() proto.Message { return &storage.ConstraintSetPreimage{} },
	"ConstraintGraphPreimage":  func() proto.Message { return &storage.ConstraintGraphPreimage{} },
	"IndexDescriptorsPreimage": func() proto.Message { return &storage.IndexDescriptorsPreimage{} },
	"TableStatePreimage":       func() proto.Message { return &storage.TableStatePreimage{} },
	"KeySchemaPreimage":        func() proto.Message { return &storage.KeySchemaPreimage{} },
	"ProposalPreimage":         func() proto.Message { return &storage.ProposalPreimage{} },
}

func readPersistedFixtures() (fixtureFiles, error) {
	raw, err := os.ReadFile(filepath.Join(fixtureDir, "manifest.pb"))
	if err != nil {
		return nil, err
	}
	manifest := &storage.FixtureManifest{}
	if err := decodeStrict(raw, manifest); err != nil {
		return nil, err
	}
	if err := checkFixtureMessage(manifest); err != nil {
		return nil, err
	}
	files, locations := fixtureFiles{}, map[string]string{}
	for _, entry := range manifest.Entries {
		if !fixtureName(entry.File) || files[entry.File] != nil {
			return nil, fmt.Errorf("invalid or duplicate fixture path %q", entry.File)
		}
		if entry.Scope != storage.FixtureScope_FIXTURE_SCOPE_GRAPH && entry.Scope != storage.FixtureScope_FIXTURE_SCOPE_EXAMPLE {
			return nil, fmt.Errorf("%s: unspecified fixture scope", entry.File)
		}
		if entry.Scope == storage.FixtureScope_FIXTURE_SCOPE_EXAMPLE && entry.Note == "" {
			return nil, fmt.Errorf("%s: example has no scope explanation", entry.File)
		}
		name, ok := strings.CutPrefix(entry.MessageName, "iceflow.storage.")
		newMessage := fixtureTypes[name]
		if !ok || newMessage == nil {
			return nil, fmt.Errorf("%s: unknown fixture type %s", entry.File, entry.MessageName)
		}
		raw, err := os.ReadFile(filepath.Join(fixtureDir, entry.File))
		if err != nil {
			return nil, err
		}
		if sha(raw) != entry.Sha256 {
			return nil, fmt.Errorf("%s: exact-byte hash mismatch", entry.File)
		}
		m := newMessage()
		if err := decodeStrict(raw, m); err != nil {
			return nil, fmt.Errorf("%s: %w", entry.File, err)
		}
		if err := checkFixtureMessage(m); err != nil {
			return nil, fmt.Errorf("%s: %w", entry.File, err)
		}
		record := strings.HasSuffix(name, "Record") || name == "ResultPayload"
		mutable := name == "CurrentRecord" || name == "StatusRecord" || name == "LifetimesRecord"
		located := entry.Location != nil
		if !record && located || record && entry.Scope == storage.FixtureScope_FIXTURE_SCOPE_GRAPH && !located ||
			located && mutable != (entry.GetMutableLocation() != "") {
			return nil, fmt.Errorf("%s: record/location mutability mismatch", entry.File)
		}
		if location := entry.GetImmutableLocation(); location != "" {
			if previous, exists := locations[location]; exists {
				return nil, fmt.Errorf("%s and %s alias an immutable location", previous, entry.File)
			}
			locations[location] = entry.File
			if contentAddressed(location) && path.Base(location) != entry.Sha256+".pb" {
				return nil, fmt.Errorf("%s: content-addressed name does not match its bytes", entry.File)
			}
		}
		files[entry.File] = &fixtureFile{entry: entry, raw: raw, msg: m}
	}
	entries, err := os.ReadDir(fixtureDir)
	if err != nil {
		return nil, err
	}
	for _, entry := range entries {
		if entry.IsDir() || (entry.Name() != "manifest.pb" && files[entry.Name()] == nil) {
			return nil, fmt.Errorf("unlisted fixture artifact %q", entry.Name())
		}
	}
	return files, nil
}

func contentAddressed(location string) bool {
	return strings.Contains(location, "/control/generations/") ||
		strings.Contains(location, "/control/genesis/receipts/") ||
		strings.Contains(location, "/control/roots/") || strings.Contains(location, "/maintenance/candidates/")
}

func checkFixtureMessage(m proto.Message) error {
	for _, check := range []func() error{
		func() error { return checkVersions(m.ProtoReflect()) },
		func() error { return checkPresence(m.ProtoReflect()) },
		func() error { return checkText(m.ProtoReflect()) },
		func() error { return walkSets(m.ProtoReflect(), false) },
	} {
		if err := check(); err != nil {
			return err
		}
	}
	return checkRecord(m)
}

func TestPersistedFixtures(t *testing.T) {
	// The opt-in generator owns a shared fixture directory; this test is not parallel.
	if *updatePersisted {
		writePersistedFixtures(t)
	}
	files, err := readPersistedFixtures()
	if err != nil {
		t.Fatal(err)
	}
	if err := checkFixtureGraph(files); err != nil {
		t.Fatal(err)
	}
	covered := map[string]bool{}
	for _, file := range files {
		covered[strings.TrimPrefix(file.entry.MessageName, "iceflow.storage.")] = true
	}
	for name := range fixtureTypes {
		if !covered[name] {
			t.Errorf("persisted schema %s has no fixture", name)
		}
	}
}
