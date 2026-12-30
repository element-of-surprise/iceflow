package catalog_test

import (
	"math"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
)

func fixtureClone[T proto.Message](t *testing.T, files fixtureFiles, name string) T {
	t.Helper()
	file := files[name]
	var zero T
	if file == nil {
		t.Fatalf("missing fixture %s", name)
		return zero
	}
	m, ok := file.msg.(T)
	if !ok {
		t.Fatalf("%s has unexpected type %T", name, file.msg)
		return zero
	}
	return proto.Clone(m).(T)
}

func primitive(p pb.PrimitiveType) *pb.DataType {
	return &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: p}}
}

func addPersistedExamples(t *testing.T, files fixtureFiles, fault fixtureFault) {
	t.Helper()
	const note = "Standalone shape; no live history, deletion authority, or backend compatibility claim."
	add := func(name string, m proto.Message) {
		files.add(t, name, m, "", false)
		files.example(name, note)
	}
	const root = "az://warehouse/iceflow/"
	base := fixtureClone[*storage.IntentRecord](t, files, "intent.pb").Base
	core := fixtureClone[*storage.StatusRecord](t, files, "committed-status.pb")
	original := core.Attempts[0]
	fence := &storage.FenceEvidence{
		LeaseId: fixtureUUID(20), PointerEtag: "genesis-etag", PointerBytes: files["genesis-current.pb"].raw,
		PointerSha256: files["genesis-current.pb"].entry.Sha256,
		Ancestry:      []*storage.SnapshotRef{base}, ObservedAt: original.UpdatedAt,
	}
	reason := &pb.ErrorDetail{
		Category: pb.ErrorCategory_ERROR_CATEGORY_REQUEST, Kind: pb.ErrorKind_ERROR_KIND_DEADLINE_EXCEEDED,
	}
	uncommitted := proto.Clone(core).(*storage.StatusRecord)
	a := uncommitted.Attempts[0]
	a.Outcome, a.Result, a.CommitAck = storage.AttemptOutcome_ATTEMPT_OUTCOME_DEFINITIVELY_UNCOMMITTED, nil, nil
	a.FenceEvidence, a.Reason = fence, reason
	add("uncommitted-status.pb", uncommitted)
	addConflictedExample(t, files)
	indeterminate := proto.Clone(core).(*storage.StatusRecord)
	indeterminate.ActiveAttempt = proto.Uint64(1)
	indeterminate.Attempts[0].Phase = storage.AttemptPhase_ATTEMPT_PHASE_RESOLVING
	indeterminate.Attempts[0].Outcome = storage.AttemptOutcome_ATTEMPT_OUTCOME_INDETERMINATE
	indeterminate.Attempts[0].MayPublish = true
	indeterminate.Attempts[0].Result, indeterminate.Attempts[0].CommitAck = nil, nil
	add("indeterminate-status.pb", indeterminate)
	fencedCommit := proto.Clone(core).(*storage.StatusRecord)
	fencedCommit.Attempts[0].FenceEvidence = &storage.FenceEvidence{
		LeaseId: fixtureUUID(21), PointerEtag: "published-etag",
		PointerBytes: files["published-current.pb"].raw, PointerSha256: files["published-current.pb"].entry.Sha256,
		Ancestry: []*storage.SnapshotRef{original.CommitAck.Snapshot, base}, ObservedAt: original.UpdatedAt,
	}
	fencedCommit.Attempts[0].CommitAck = nil
	add("fenced-commit-status.pb", fencedCommit)
	admission := &storage.StatusRecord{
		FormatVersion: 1, TransactionId: core.TransactionId, RequestDigest: core.RequestDigest,
		ExecutionMode: core.ExecutionMode, ActiveAttempt: proto.Uint64(1),
		Attempts: []*storage.AttemptStatus{{
			AttemptId: 1, Phase: storage.AttemptPhase_ATTEMPT_PHASE_ADMITTING,
			Outcome: storage.AttemptOutcome_ATTEMPT_OUTCOME_PENDING, UpdatedAt: original.UpdatedAt,
		}},
	}
	add("admitting-status.pb", admission)
	failedAdmission := proto.Clone(admission).(*storage.StatusRecord)
	failedAdmission.ActiveAttempt = nil
	failedAdmission.Attempts[0].Phase = storage.AttemptPhase_ATTEMPT_PHASE_TERMINAL
	failedAdmission.Attempts[0].Outcome = storage.AttemptOutcome_ATTEMPT_OUTCOME_ADMISSION_FAILED
	failedAdmission.Attempts[0].Reason = reason
	add("admission-failed-status.pb", failedAdmission)
	addPersistedReadExamples(t, files)
	candidatesRef := files.add(t, "candidates.pb", &storage.CandidatesRecord{FormatVersion: 1},
		root+"maintenance/candidates/<sha256>.pb", false)
	files.example("candidates.pb", note)
	sweepRoots := files.add(t, "sweep-roots.pb", &storage.RootsRecord{
		FormatVersion: 1, Snapshots: []*storage.SnapshotRef{base},
	}, root+"control/roots/<sha256>.pb", false)
	files.example("sweep-roots.pb", note)
	sweep := &storage.SweepRecord{
		FormatVersion: 1, SweepId: fixtureUUID(22), FreezeSnapshot: base,
		FrozenAt: original.UpdatedAt, RootsManifest: sweepRoots, CandidatesManifest: candidatesRef,
	}
	files.add(t, "sweep.pb", sweep, root+"maintenance/sweeps/"+sweep.SweepId+".pb", false)
	files.example("sweep.pb", "Empty-candidate plan only; no sealed registry reference or deletion permission.")

	auth := fixtureClone[*storage.AuthorizationRecord](t, files, "genesis-authorization.pb")
	gen := fixtureClone[*storage.GenerationRecord](t, files, "genesis-generation.pb")
	gen.Members[0].ProcessIncarnation, gen.Members[0].ReplicaId = fixtureUUID(23), 2
	memberDigest := fixtureHash(t, "member_set", &storage.MemberSetPreimage{FormatVersion: 1, Members: gen.Members})
	auth.Body.AuthorizationId, auth.Body.TargetGeneration, auth.Body.MemberSetSha256 = fixtureUUID(24), fixtureUUID(25), memberDigest
	auth.Body.Origin = &storage.AuthorizationBody_Recovery{Recovery: &storage.AuthorizationPredecessor{
		Generation: gen.Generation, ActivationSnapshot: base,
	}}
	fault.apply("recovery-authorization.pb", auth)
	recoveryAuth := files.add(t, "recovery-authorization.pb", auth,
		root+"control/recovery/"+auth.Body.AuthorizationId+".pb", false)
	files.example("recovery-authorization.pb", "Unsigned origin shape only; no recovery permission or quorum proof.")
	gen.Origin = &storage.GenerationRecord_Recovery{Recovery: &storage.GenerationPredecessor{
		Generation: gen.Generation, ActivationSnapshot: base,
		GenerationRecord: &storage.Ref{
			Location: files["genesis-generation.pb"].entry.GetImmutableLocation(), Sha256: files["genesis-generation.pb"].entry.Sha256,
		},
	}}
	gen.Generation, gen.Authorization, gen.MemberSetSha256 = auth.Body.TargetGeneration, recoveryAuth, memberDigest
	files.add(t, "recovery-generation.pb", gen, root+"control/generations/"+gen.Generation+"/<sha256>.pb", false)
	files.example("recovery-generation.pb", note)

	tableID, constraintID := fixtureUUID(26), fixtureUUID(27)
	definition := &storage.ConstraintDefinitionPreimage{
		FormatVersion: 1, TableUuid: tableID, ConstraintId: constraintID,
		Definition: &storage.ConstraintDefinitionPreimage_PrimaryKey{PrimaryKey: &pb.KeyConstraint{FieldIds: []int32{1}}},
	}
	definitionDigest := fixtureHash(t, "constraint_definition", definition)
	add("constraint-definition-preimage.pb", definition)
	constraints := &storage.ConstraintSetPreimage{
		FormatVersion: 1, TableUuid: tableID,
		Constraints: []*storage.ConstraintDigest{{ConstraintId: constraintID, DefinitionSha256: definitionDigest}},
	}
	add("constraint-set-preimage.pb", constraints)
	keys := &storage.KeySchema{
		Fields:    []*storage.KeyField{{FieldId: 1, Type: primitive(pb.PrimitiveType_PRIMITIVE_TYPE_INT64), Required: true}},
		Collation: storage.KeyCollation_KEY_COLLATION_BINARY, NullPolicy: storage.KeyNullPolicy_KEY_NULL_POLICY_REJECT,
		SemanticsVersion: 1,
	}
	keyPreimage := &storage.KeySchemaPreimage{FormatVersion: 1, KeySchema: keys}
	add("key-schema-preimage.pb", keyPreimage)
	index := &storage.IndexManifestRecord{
		FormatVersion: 1, TableUuid: tableID, ConstraintId: constraintID, DefinitionSha256: definitionDigest,
		Metadata: &storage.Ref{
			Location: root + "tables/sales/example/attempts/" + core.TransactionId + "/1/metadata/example.metadata.json",
			Sha256:   strings.Repeat("0", 64),
		},
		DataSnapshot: &storage.IndexManifestRecord_Empty{Empty: &storage.EmptyDataSnapshot{}},
		KeySchema:    keys, KeySchemaSha256: fixtureHash(t, "key_schema", keyPreimage),
		CodecVersion: 1, State: storage.IndexManifestState_INDEX_MANIFEST_STATE_COMPLETE,
	}
	indexRef := files.add(t, "index-manifest.pb", index,
		root+"tables/sales/example/attempts/"+core.TransactionId+"/1/indexes/"+constraintID+"/"+fixtureUUID(28)+".pb", false)
	files.example("index-manifest.pb", "Empty index shape only; the all-zero metadata SHA is an unresolved external reference, not an Iceberg fixture.")
	indexes := &storage.IndexDescriptorsPreimage{
		FormatVersion: 1, TableUuid: tableID, Indexes: []*storage.IndexDescriptor{{
			ConstraintId: constraintID, ManifestLocation: indexRef.Location, ManifestSha256: indexRef.Sha256,
		}},
	}
	add("index-descriptors-preimage.pb", indexes)
	add("table-state-preimage.pb", &storage.TableStatePreimage{
		FormatVersion: 1, Tables: []*storage.TableState{{
			TableUuid: tableID, Metadata: index.Metadata, ConstraintsSha256: fixtureHash(t, "constraint_set", constraints),
			IndexDescriptorsSha256: fixtureHash(t, "index_descriptors", indexes),
		}},
	})
}

func addConflictedExample(t *testing.T, files fixtureFiles) {
	t.Helper()
	const root = "az://warehouse/iceflow/"
	add := func(name string, m proto.Message, location string, mutable bool) *storage.Ref {
		ref := files.add(t, name, m, location, mutable)
		files.example(name, "Alternative transaction fenced after the core graph's competing publication; no live-history claim.")
		return ref
	}
	identity := fixtureClone[*storage.IdentityRecord](t, files, "identity.pb")
	identity.IdempotencyKey = "fixture-conflict"
	preimage := &storage.TransactionIdentityPreimage{
		FormatVersion: 1, Catalog: identity.Catalog, Principal: identity.Principal, IdempotencyKey: identity.IdempotencyKey,
	}
	identity.TransactionId = fixtureHash(t, "transaction_identity", preimage)
	add("conflict-identity-preimage.pb", preimage, "", false)
	txRoot := root + "transactions/" + identity.TransactionId + "/"
	attemptRoot := txRoot + "attempts/1/"
	identityRef := add("conflict-identity.pb", identity, txRoot+"identity.pb", false)
	intent := fixtureClone[*storage.IntentRecord](t, files, "intent.pb")
	intent.TransactionId, intent.Identity = identity.TransactionId, identityRef
	intent.RegistrationId, intent.ReservationTicketId = fixtureUUID(31), proto.String(fixtureUUID(32))
	intent.OutputPrefixes = []string{"iceflow/transactions/" + identity.TransactionId + "/attempts/1/"}
	intent.RootManifest = add("conflict-roots.pb", &storage.RootsRecord{
		FormatVersion: 1, Snapshots: []*storage.SnapshotRef{intent.Base}, OutputPrefixes: intent.OutputPrefixes,
	}, root+"control/roots/<sha256>.pb", false)
	intentRef := add("conflict-intent.pb", intent, attemptRoot+"intent.pb", false)
	conflicted := fixtureClone[*storage.StatusRecord](t, files, "committed-status.pb")
	conflicted.TransactionId = identity.TransactionId
	a := conflicted.Attempts[0]
	competing := a.CommitAck.Snapshot
	a.Outcome, a.Capability, a.Result, a.CommitAck = storage.AttemptOutcome_ATTEMPT_OUTCOME_CONFLICTED, nil, nil, nil
	a.Execution.Intent, a.Execution.RegistrationId = intentRef, intent.RegistrationId
	a.FenceEvidence = &storage.FenceEvidence{
		LeaseId: fixtureUUID(33), PointerEtag: "published-etag",
		PointerBytes: files["published-current.pb"].raw, PointerSha256: files["published-current.pb"].entry.Sha256,
		Ancestry: []*storage.SnapshotRef{competing, intent.Base}, ObservedAt: a.UpdatedAt,
	}
	add("conflicted-status.pb", conflicted, txRoot+"status.pb", true)
}

func addPersistedReadExamples(t *testing.T, files fixtureFiles) {
	t.Helper()
	const root = "az://warehouse/iceflow/"
	add := func(name string, m proto.Message, location string, mutable bool) *storage.Ref {
		ref := files.add(t, name, m, location, mutable)
		files.example(name, "Separately bound read example; complete and failed statuses are alternatives, not successive history.")
		return ref
	}
	identity := fixtureClone[*storage.IdentityRecord](t, files, "identity.pb")
	identity.IdempotencyKey = "fixture-read"
	identity.RequestKind = "/iceflow.TransactionService/ExecuteTransaction"
	identity.ExecutionMode = storage.ExecutionMode_EXECUTION_MODE_READ_ONLY
	identityPreimage := &storage.TransactionIdentityPreimage{
		FormatVersion: 1, Catalog: identity.Catalog, Principal: identity.Principal, IdempotencyKey: identity.IdempotencyKey,
	}
	identity.TransactionId = fixtureHash(t, "transaction_identity", identityPreimage)
	result := typedResultFixture(identity.TransactionId, "")
	query := &pb.QueryPlan{}
	for i, column := range result.Results[0].Schema.Columns {
		query.Select = append(query.Select, &pb.Projection{
			Label: column.Label, Expression: &pb.Expression{
				Node: &pb.Expression_Literal{Literal: result.Results[0].Rows[0].Values[i]},
			},
		})
	}
	request := &pb.ExecuteTransactionRequest{
		Version: 1, Deadline: identity.RequestedDeadline,
		Operations: []*pb.Operation{{Operation: &pb.Operation_Query{Query: query}}},
		Results:    []*pb.ResultProjection{{Operation: 0, Query: query}},
	}
	raw, err := cpb1(request.ProtoReflect())
	if err != nil {
		t.Fatal(err)
	}
	requestPreimage := &storage.RequestPreimage{
		FormatVersion: 1, RequestKind: identity.RequestKind, NormalizedRequest: raw,
	}
	identity.RequestDigest = fixtureHash(t, "request", requestPreimage)
	result.RequestDigest = identity.RequestDigest
	add("read-identity-preimage.pb", identityPreimage, "", false)
	add("read-request-preimage.pb", requestPreimage, "", false)
	txRoot := root + "transactions/" + identity.TransactionId + "/"
	attemptRoot := txRoot + "attempts/1/"
	identityRef := add("read-identity.pb", identity, txRoot+"identity.pb", false)
	intent := fixtureClone[*storage.IntentRecord](t, files, "intent.pb")
	intent.TransactionId, intent.RequestDigest, intent.Identity = identity.TransactionId, identity.RequestDigest, identityRef
	intent.ExecutionMode, intent.ReservationTicketId = storage.ExecutionMode_EXECUTION_MODE_READ_ONLY, nil
	intent.RegistrationId = fixtureUUID(29)
	intent.OutputPrefixes = []string{"iceflow/transactions/" + identity.TransactionId + "/attempts/1/"}
	intent.RootManifest = add("read-roots.pb", &storage.RootsRecord{
		FormatVersion: 1, Snapshots: []*storage.SnapshotRef{intent.Base}, OutputPrefixes: intent.OutputPrefixes,
	}, root+"control/roots/<sha256>.pb", false)
	intentRef := add("read-intent.pb", intent, attemptRoot+"intent.pb", false)
	live := fixtureClone[*storage.LifetimesRecord](t, files, "active-lifetimes.pb")
	live.Reservation = nil
	reg := live.Registrations[0]
	reg.Id, reg.Kind = intent.RegistrationId, storage.RegistrationKind_REGISTRATION_KIND_READER
	reg.RootManifest, reg.OutputPrefixes = intent.RootManifest, intent.OutputPrefixes
	reg.Attempt = &storage.RegistrationAttempt{TransactionId: identity.TransactionId, AttemptId: 1, Intent: intentRef}
	add("read-lifetimes.pb", live, root+"control/lifetimes.pb", true)
	resultRef := add("typed-result.pb", result, attemptRoot+"result.pb", false)
	read := fixtureClone[*storage.StatusRecord](t, files, "committed-status.pb")
	read.TransactionId, read.RequestDigest, read.ExecutionMode = identity.TransactionId, identity.RequestDigest, identity.ExecutionMode
	a := read.Attempts[0]
	a.Outcome, a.Capability, a.CommitAck = storage.AttemptOutcome_ATTEMPT_OUTCOME_READ_COMPLETE, nil, nil
	a.Execution.Intent, a.Execution.RegistrationId = intentRef, intent.RegistrationId
	a.Result.Result = resultRef
	a.ReadCompletion = &storage.ReadCompletion{
		RegistrationId: reg.Id, Incarnation: reg.Incarnation, RootSnapshot: intent.Base,
		RegistryRevision: live.Revision, CompletedAt: a.UpdatedAt,
	}
	add("read-complete-status.pb", read, txRoot+"status.pb", true)
	failed := proto.Clone(read).(*storage.StatusRecord)
	a = failed.Attempts[0]
	a.Outcome = storage.AttemptOutcome_ATTEMPT_OUTCOME_READ_FAILED
	a.ReadCompletion, a.Result = nil, nil
	a.Reason = &pb.ErrorDetail{
		Category: pb.ErrorCategory_ERROR_CATEGORY_REQUEST, Kind: pb.ErrorKind_ERROR_KIND_DEADLINE_EXCEEDED,
	}
	a.ReadStop = &storage.ReadStop{
		RegistrationId: reg.Id, Incarnation: reg.Incarnation, RegistryRevision: live.Revision, StoppedAt: a.UpdatedAt,
	}
	add("read-failed-status.pb", failed, txRoot+"status.pb", true)
}

func typedResultFixture(tx, request string) *storage.ResultPayload {
	types := []*pb.DataType{
		primitive(pb.PrimitiveType_PRIMITIVE_TYPE_BINARY),
		primitive(pb.PrimitiveType_PRIMITIVE_TYPE_STRING),
		primitive(pb.PrimitiveType_PRIMITIVE_TYPE_INT64),
		primitive(pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64),
		{Kind: &pb.DataType_Decimal{Decimal: &pb.DecimalType{Precision: 38, Scale: 2}}},
		primitive(pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP),
		primitive(pb.PrimitiveType_PRIMITIVE_TYPE_STRING),
	}
	labels := []string{"x", "X", "x", "bits", "decimal", "time", "nullable"}
	schema := &pb.ResultSchema{}
	for i, label := range labels {
		schema.Columns = append(schema.Columns, &pb.ResultColumn{Label: label, Type: types[i]})
	}
	return &storage.ResultPayload{
		FormatVersion: 1, TransactionId: tx, AttemptId: 1, RequestDigest: request,
		Results: []*pb.Batch{{Schema: schema, Rows: []*pb.Row{{Values: []*pb.Scalar{
			{Type: types[0], Value: &pb.Scalar_Binary{Binary: []byte{0, 1, 255}}},
			{Type: types[1], Value: &pb.Scalar_Text{Text: "e\u0301"}},
			{Type: types[2], Value: &pb.Scalar_Integer{Integer: 9007199254740993}},
			{Type: types[3], Value: &pb.Scalar_Float64Bits{Float64Bits: 0x8000000000000000}},
			{Type: types[4], Value: &pb.Scalar_Decimal{Decimal: "-12345678901234567890123456789012345678"}},
			{Type: types[5], Value: &pb.Scalar_Temporal{Temporal: math.MaxInt64}},
			{Type: types[6], Value: &pb.Scalar_Null{Null: &pb.Null{}}},
		}}}}},
	}
}
