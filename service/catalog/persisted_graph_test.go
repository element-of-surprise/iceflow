package catalog_test

import (
	"bytes"
	"fmt"
	"slices"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	pb "github.com/element-of-surprise/iceflow/proto"
	adminpb "github.com/element-of-surprise/iceflow/proto/admin"
	"github.com/element-of-surprise/iceflow/proto/storage"
)

func checkFixtureGraph(files fixtureFiles) error {
	auth, gen := &storage.AuthorizationRecord{}, &storage.GenerationRecord{}
	genValidation, baseSnapshot := &storage.GenesisValidationRecord{}, &storage.SnapshotRecord{}
	basePointer, finalPointer := &storage.CurrentRecord{}, &storage.CurrentRecord{}
	identity, request := &storage.IdentityRecord{}, &storage.RequestPreimage{}
	roots, intent := &storage.RootsRecord{}, &storage.IntentRecord{}
	live, initial := &storage.LifetimesRecord{}, &storage.LifetimesRecord{}
	inventory, validation := &storage.InventoryRecord{}, &storage.ValidationRecord{}
	result, proposal := &storage.ResultPayload{}, &storage.ProposalRecord{}
	finalSnapshot, committed, pending := &storage.SnapshotRecord{}, &storage.StatusRecord{}, &storage.StatusRecord{}
	members, tables, graph := &storage.MemberSetPreimage{}, &storage.TableStatePreimage{}, &storage.ConstraintGraphPreimage{}
	idPreimage, proposalPreimage := &storage.TransactionIdentityPreimage{}, &storage.ProposalPreimage{}
	expected := map[string]proto.Message{
		"genesis-authorization.pb": auth, "genesis-generation.pb": gen,
		"genesis-validation.pb": genValidation, "genesis-snapshot.pb": baseSnapshot, "genesis-current.pb": basePointer,
		"identity.pb": identity, "request-preimage.pb": request, "roots.pb": roots, "intent.pb": intent,
		"active-lifetimes.pb": live, "initial-lifetimes.pb": initial, "inventory.pb": inventory,
		"validation.pb": validation, "result.pb": result, "proposal.pb": proposal,
		"published-snapshot.pb": finalSnapshot, "published-current.pb": finalPointer,
		"committed-status.pb": committed, "pending-status.pb": pending,
		"member-preimage.pb": members, "empty-tables-preimage.pb": tables, "empty-graph-preimage.pb": graph,
		"identity-preimage.pb": idPreimage, "proposal-preimage.pb": proposalPreimage,
	}
	if err := decodeFixtureGroup(files, expected, storage.FixtureScope_FIXTURE_SCOPE_GRAPH); err != nil {
		return err
	}
	immutable := map[string]*fixtureFile{}
	for name, file := range files {
		if file.entry.Sha256 != sha(file.raw) {
			return fmt.Errorf("%s: raw object hash mismatch", name)
		}
		if location := file.entry.GetImmutableLocation(); location != "" {
			if immutable[location] != nil {
				return fmt.Errorf("%s: duplicate immutable location", name)
			}
			immutable[location] = file
		}
	}
	for name, file := range files {
		if file.entry.Scope != storage.FixtureScope_FIXTURE_SCOPE_GRAPH {
			continue
		}
		if err := walk(file.msg.ProtoReflect(), func(m protoreflect.Message) error {
			var location, digest string
			switch ref := m.Interface().(type) {
			case *storage.Ref:
				location, digest = ref.Location, ref.Sha256
			case *storage.SnapshotRef:
				location, digest = ref.Location, ref.Sha256
			case *storage.Object:
				location, digest = ref.Location, ref.Sha256
			}
			if location != "" {
				target := immutable[location]
				if target == nil || target.entry.Sha256 != digest || sha(target.raw) != digest {
					return fmt.Errorf("unresolved or mismatched reference %s", location)
				}
				switch ref := m.Interface().(type) {
				case *storage.SnapshotRef:
					snapshot, ok := target.msg.(*storage.SnapshotRecord)
					if !ok {
						return fmt.Errorf("snapshot reference targets another message type")
					}
					id, sequence := snapshotIdentity(snapshot)
					if ref.SnapshotId != id || ref.Sequence != sequence {
						return fmt.Errorf("snapshot reference identity mismatch")
					}
				case *storage.Object:
					if ref.ByteLength != uint64(len(target.raw)) {
						return fmt.Errorf("inventory length mismatch")
					}
					switch ref.Role {
					case storage.ObjectRole_OBJECT_ROLE_RESULT:
						if _, ok := target.msg.(*storage.ResultPayload); !ok {
							return fmt.Errorf("result role targets another type")
						}
					case storage.ObjectRole_OBJECT_ROLE_CATALOG_SNAPSHOT:
						if _, ok := target.msg.(*storage.SnapshotRecord); !ok {
							return fmt.Errorf("catalog role targets another type")
						}
					default:
						return fmt.Errorf("core graph has an unsupported vendor-object role")
					}
				}
			}
			for _, field := range []string{"transaction_id", "request_digest", "attempt_id"} {
				fd := m.Descriptor().Fields().ByName(protoreflect.Name(field))
				if fd == nil {
					continue
				}
				value := m.Get(fd)
				if field == "transaction_id" && value.String() != identity.TransactionId ||
					field == "request_digest" && value.String() != identity.RequestDigest ||
					field == "attempt_id" && value.Uint() != 1 {
					return fmt.Errorf("%s: transaction identity mismatch", fd.FullName())
				}
			}
			return nil
		}); err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
	}
	if auth.Body.GetGenesis() == nil || gen.GetGenesis() == nil ||
		baseSnapshot.GetGenesis() == nil || basePointer.GetGenesis() == nil ||
		finalSnapshot.GetPublished() == nil || finalPointer.GetPublished() == nil {
		return fmt.Errorf("genesis/publication variant mismatch")
	}
	if !proto.Equal(members, &storage.MemberSetPreimage{FormatVersion: 1, Members: gen.Members}) ||
		len(tables.Tables) != 0 || len(graph.Tables) != 0 {
		return fmt.Errorf("genesis preimage fixtures disagree with the empty catalog")
	}
	memberDigest, err := hsem("member_set", members)
	if err != nil {
		return err
	}
	tableDigest, err := hsem("table_state", tables)
	if err != nil {
		return err
	}
	graphDigest, err := hsem("constraint_graph", graph)
	if err != nil {
		return err
	}
	if auth.Body.MemberSetSha256 != memberDigest || gen.MemberSetSha256 != memberDigest ||
		auth.Body.TargetGeneration != gen.Generation || !proto.Equal(auth.Body.Catalog, identity.Catalog) ||
		gen.Authorization.Sha256 != files["genesis-authorization.pb"].entry.Sha256 ||
		genValidation.GenerationRecord.Sha256 != files["genesis-generation.pb"].entry.Sha256 ||
		genValidation.FinalTableStateSha256 != tableDigest || genValidation.ConstraintGraphSha256 != graphDigest {
		return fmt.Errorf("genesis authorization/generation/empty-state mismatch")
	}
	gs, gp := baseSnapshot.GetGenesis(), basePointer.GetGenesis()
	if gs.ClusterGeneration != gen.Generation || gs.SnapshotId != gp.SnapshotId ||
		gp.SnapshotLocation != files["genesis-snapshot.pb"].entry.GetImmutableLocation() ||
		gp.SnapshotSha256 != files["genesis-snapshot.pb"].entry.Sha256 ||
		gs.GenesisValidation.Sha256 != files["genesis-validation.pb"].entry.Sha256 ||
		gs.GenerationRecord.Sha256 != files["genesis-generation.pb"].entry.Sha256 ||
		!proto.Equal(gs.GenerationRecord, gp.GenerationRecord) {
		return fmt.Errorf("genesis snapshot/pointer mismatch")
	}
	if !proto.Equal(idPreimage, &storage.TransactionIdentityPreimage{
		FormatVersion: 1, Catalog: identity.Catalog, Principal: identity.Principal, IdempotencyKey: identity.IdempotencyKey,
	}) {
		return fmt.Errorf("transaction identity preimage fixture disagrees with the identity")
	}
	txDigest, err := hsem("transaction_identity", idPreimage)
	if err != nil {
		return err
	}
	requestDigest, err := hsem("request", request)
	if err != nil {
		return err
	}
	if identity.TransactionId != txDigest || identity.RequestDigest != requestDigest ||
		identity.RequestKind != request.RequestKind || request.RequestKind != "/iceflow.admin.AccessAdminService/ReplaceGrants" {
		return fmt.Errorf("identity/request hash mismatch")
	}
	rpc := &adminpb.ReplaceGrantsRequest{}
	if err := decodeStrict(request.NormalizedRequest, rpc); err != nil {
		return err
	}
	canonicalRequest, err := cpb1(rpc.ProtoReflect())
	if err != nil {
		return err
	}
	grant := rpc.GetGrants().GetNamespaceCreate()
	if !bytes.Equal(canonicalRequest, request.NormalizedRequest) || rpc.Identity == nil ||
		rpc.Identity.IdempotencyKey != "" || !proto.Equal(rpc.Identity.Deadline, identity.RequestedDeadline) ||
		grant == nil || len(grant.Principals) != 1 || !proto.Equal(grant.Principals[0], identity.Principal) {
		return fmt.Errorf("normalized grant request mismatch")
	}
	scope := identity.Catalog
	root := "az://" + scope.Container + "/" + scope.Prefix + "/"
	attempt := "transactions/" + identity.TransactionId + "/attempts/1/"
	expectedPrefix := scope.Prefix + "/" + attempt
	locations := map[string]string{
		"genesis-authorization.pb": root + "control/genesis/" + auth.Body.AuthorizationId + ".pb",
		"genesis-generation.pb":    root + "control/generations/" + gen.Generation + "/" + files["genesis-generation.pb"].entry.Sha256 + ".pb",
		"genesis-validation.pb":    root + "control/genesis/receipts/" + files["genesis-validation.pb"].entry.Sha256 + ".pb",
		"genesis-current.pb":       root + "catalog/current.pb",
		"published-current.pb":     root + "catalog/current.pb",
		"initial-lifetimes.pb":     root + "control/lifetimes.pb",
		"active-lifetimes.pb":      root + "control/lifetimes.pb",
		"identity.pb":              root + "transactions/" + identity.TransactionId + "/identity.pb",
		"intent.pb":                root + attempt + "intent.pb",
		"inventory.pb":             root + attempt + "objects.pb",
		"validation.pb":            root + attempt + "validation.pb",
		"result.pb":                root + attempt + "result.pb",
		"proposal.pb":              root + attempt + "proposal.pb",
		"pending-status.pb":        root + "transactions/" + identity.TransactionId + "/status.pb",
		"committed-status.pb":      root + "transactions/" + identity.TransactionId + "/status.pb",
		"roots.pb":                 root + "control/roots/" + files["roots.pb"].entry.Sha256 + ".pb",
	}
	for name, want := range locations {
		entry := files[name].entry
		got := entry.GetImmutableLocation()
		if got == "" {
			got = entry.GetMutableLocation()
		}
		if got != want {
			return fmt.Errorf("%s: unexpected Blob location %s", name, got)
		}
	}
	if len(roots.Snapshots) != 1 || !proto.Equal(roots.Snapshots[0], intent.Base) ||
		intent.Base.SnapshotId != gs.SnapshotId || intent.Base.Sequence != 0 ||
		intent.BasePointerSha256 != files["genesis-current.pb"].entry.Sha256 ||
		intent.Identity.Sha256 != files["identity.pb"].entry.Sha256 ||
		intent.RootManifest.Sha256 != files["roots.pb"].entry.Sha256 ||
		intent.ConstraintGraphSha256 != graphDigest || len(intent.OutputPrefixes) != 1 || intent.OutputPrefixes[0] != expectedPrefix ||
		!slices.Equal(roots.OutputPrefixes, intent.OutputPrefixes) || len(intent.EffectiveReads) != 0 ||
		len(intent.EffectiveWrites) != 0 || len(intent.DefinitionDigests) != 0 || len(inventory.Objects) != 0 ||
		after(intent.AbsoluteDeadline, identity.AdmittedDeadline) {
		return fmt.Errorf("control intent/root/namespace mismatch")
	}
	if initial.Revision != 0 || len(initial.Registrations) != 0 || initial.Reservation != nil ||
		live.Revision != 1 || len(live.Registrations) != 1 || live.Reservation == nil {
		return fmt.Errorf("unexpected registry revisions")
	}
	reg, reservation := live.Registrations[0], live.Reservation
	if reg.Id != intent.RegistrationId || reg.Incarnation != intent.RegistrationIncarnation ||
		reg.Kind != storage.RegistrationKind_REGISTRATION_KIND_WRITER || reg.State != storage.RegistrationState_REGISTRATION_STATE_LIVE ||
		!proto.Equal(reg.RootSnapshot, intent.Base) || !proto.Equal(reg.RootManifest, intent.RootManifest) ||
		!slices.Equal(reg.OutputPrefixes, intent.OutputPrefixes) || !proto.Equal(reg.Attempt.Intent, proposal.Intent) ||
		reservation.TicketId != intent.GetReservationTicketId() || reservation.TicketId != proposal.ReservationTicketId ||
		reservation.HolderIncarnation != reg.Incarnation || proposal.RegistrationId != reg.Id ||
		after(reg.AbsoluteDeadline, identity.AdmittedDeadline) || after(reservation.HardDeadline, identity.AdmittedDeadline) {
		return fmt.Errorf("registration/reservation binding mismatch")
	}
	if validation.Mode != storage.ValidationMode_VALIDATION_MODE_CONTROL ||
		validation.BaseTableStateSha256 != tableDigest || validation.FinalTableStateSha256 != tableDigest ||
		validation.ConstraintGraphSha256 != graphDigest || !proto.Equal(validation.Base, intent.Base) ||
		len(validation.ValidatedTables) != 0 || len(validation.EffectiveReads) != 0 || len(validation.EffectiveWrites) != 0 {
		return fmt.Errorf("control validation changes logical state")
	}
	preimage := proposal.Preimage
	if !proto.Equal(preimage, proposalPreimage) {
		return fmt.Errorf("proposal preimage fixture disagrees with the stored proposal")
	}
	published, pointer := finalSnapshot.GetPublished(), finalPointer.GetPublished()
	proposalDigest, err := hsem("catalog_proposal", proposalPreimage)
	if err != nil {
		return err
	}
	if proposal.ProposalDigest != proposalDigest || published.ProposalDigest != proposalDigest ||
		pointer.ProposalDigest != proposalDigest || !proto.Equal(preimage.Snapshot, published.Body) ||
		!proto.Equal(preimage.Pointer, pointer.Body) || proposal.BaseEtag != intent.BaseEtag ||
		proposal.Inventory.Sha256 != files["inventory.pb"].entry.Sha256 ||
		preimage.Result.Sha256 != files["result.pb"].entry.Sha256 ||
		preimage.Validation.Sha256 != files["validation.pb"].entry.Sha256 ||
		proposal.SnapshotSha256 != files["published-snapshot.pb"].entry.Sha256 ||
		pointer.SnapshotSha256 != proposal.SnapshotSha256 ||
		!bytes.Equal(proposal.PointerBytes, files["published-current.pb"].raw) {
		return fmt.Errorf("proposal/raw snapshot/pointer binding mismatch")
	}
	body := published.Body
	if body.ParentSnapshotId != gs.SnapshotId || body.ParentSnapshotLocation != intent.Base.Location ||
		body.ParentSnapshotSha256 != intent.Base.Sha256 || body.Sequence != 1 ||
		body.SnapshotId != pointer.Body.SnapshotId || pointer.Body.Sequence != 1 ||
		pointer.Body.SnapshotLocation != files["published-snapshot.pb"].entry.GetImmutableLocation() ||
		body.ClusterGeneration != gen.Generation || !proto.Equal(body.GenerationRecord, gs.GenerationRecord) ||
		!proto.Equal(pointer.Body.GenerationRecord, gs.GenerationRecord) || len(body.Tables) != 0 ||
		len(body.NamespaceCreateGrants) != 1 || body.NamespaceCreateGrants[0].Namespace != grant.Namespace ||
		!proto.Equal(body.NamespaceCreateGrants[0].Principal, grant.Principals[0]) {
		return fmt.Errorf("published state does not implement the requested grant change")
	}
	if len(pending.Attempts) != 1 || len(committed.Attempts) != 1 || pending.Revision >= committed.Revision {
		return fmt.Errorf("unexpected attempt history")
	}
	a := committed.Attempts[0]
	if a.Outcome != storage.AttemptOutcome_ATTEMPT_OUTCOME_COMMITTED ||
		!proto.Equal(a.Execution, pending.Attempts[0].Execution) ||
		a.Execution.Intent.Sha256 != files["intent.pb"].entry.Sha256 ||
		a.Capability.Proposal.Sha256 != files["proposal.pb"].entry.Sha256 ||
		a.Capability.ProposalDigest != proposalDigest || a.Capability.PublicationLeaseId != preimage.PublicationLeaseId ||
		a.CommitAck == nil || a.CommitAck.PublicationLeaseId != preimage.PublicationLeaseId ||
		a.CommitAck.PointerSha256 != files["published-current.pb"].entry.Sha256 ||
		!proto.Equal(a.CommitAck.Snapshot, &storage.SnapshotRef{
			SnapshotId: pointer.Body.SnapshotId, Location: pointer.Body.SnapshotLocation,
			Sha256: pointer.SnapshotSha256, Sequence: pointer.Body.Sequence,
		}) ||
		a.Result.Result.Sha256 != files["result.pb"].entry.Sha256 || after(a.CommitAck.ReceivedAt, a.Result.ExpiresAt) ||
		after(a.CommitAck.SentAt, a.CommitAck.ReceivedAt) || len(result.Results) != 0 {
		return fmt.Errorf("committed result/evidence mismatch")
	}
	for _, name := range []string{"upload-result.pb", "upload-published-snapshot.pb"} {
		file := files[name]
		if file == nil {
			return fmt.Errorf("missing upload intent %s", name)
		}
		upload, ok := file.msg.(*storage.UploadIntentRecord)
		if !ok || file.entry.GetImmutableLocation() != root+attempt+"uploads/"+sha([]byte(upload.Object.Location))+".pb" {
			return fmt.Errorf("upload intent location binding mismatch")
		}
	}
	if err := checkReadExamples(files); err != nil {
		return err
	}
	if err := checkConflictExample(files, intent.Base); err != nil {
		return err
	}
	return checkCoupledExamples(files, intent.Base, gen)
}

func checkReadExamples(files fixtureFiles) error {
	identity, idPreimage := &storage.IdentityRecord{}, &storage.TransactionIdentityPreimage{}
	request, intent := &storage.RequestPreimage{}, &storage.IntentRecord{}
	roots, live := &storage.RootsRecord{}, &storage.LifetimesRecord{}
	result, complete, failed := &storage.ResultPayload{}, &storage.StatusRecord{}, &storage.StatusRecord{}
	expected := map[string]proto.Message{
		"read-identity.pb": identity, "read-identity-preimage.pb": idPreimage,
		"read-request-preimage.pb": request, "read-intent.pb": intent, "read-roots.pb": roots,
		"read-lifetimes.pb": live, "typed-result.pb": result,
		"read-complete-status.pb": complete, "read-failed-status.pb": failed,
	}
	if err := decodeFixtureGroup(files, expected, storage.FixtureScope_FIXTURE_SCOPE_EXAMPLE); err != nil {
		return err
	}
	tx, err := hsem("transaction_identity", idPreimage)
	if err != nil {
		return err
	}
	digest, err := hsem("request", request)
	if err != nil {
		return err
	}
	if identity.TransactionId != tx || identity.RequestDigest != digest ||
		identity.RequestKind != request.RequestKind || request.RequestKind != "/iceflow.TransactionService/ExecuteTransaction" ||
		identity.ExecutionMode != storage.ExecutionMode_EXECUTION_MODE_READ_ONLY ||
		!proto.Equal(identity.Catalog, idPreimage.Catalog) || !proto.Equal(identity.Principal, idPreimage.Principal) ||
		identity.IdempotencyKey != idPreimage.IdempotencyKey {
		return fmt.Errorf("read identity/request mismatch")
	}
	ref := func(name string) *storage.Ref {
		file := files[name]
		return &storage.Ref{Location: file.entry.GetImmutableLocation(), Sha256: sha(file.raw)}
	}
	prefix := identity.Catalog.Prefix + "/transactions/" + tx + "/attempts/1/"
	root := "az://" + identity.Catalog.Container + "/"
	if intent.TransactionId != tx || intent.RequestDigest != digest || intent.AttemptId != 1 ||
		intent.ExecutionMode != storage.ExecutionMode_EXECUTION_MODE_READ_ONLY || !proto.Equal(intent.Identity, ref("read-identity.pb")) ||
		!proto.Equal(intent.RootManifest, ref("read-roots.pb")) || len(roots.Snapshots) != 1 ||
		!proto.Equal(roots.Snapshots[0], intent.Base) || len(intent.EffectiveReads) != 0 || len(intent.EffectiveWrites) != 0 ||
		!slices.Equal(intent.OutputPrefixes, []string{prefix}) || !slices.Equal(roots.OutputPrefixes, intent.OutputPrefixes) ||
		ref("read-intent.pb").Location != root+prefix+"intent.pb" || ref("typed-result.pb").Location != root+prefix+"result.pb" ||
		after(intent.AbsoluteDeadline, identity.AdmittedDeadline) {
		return fmt.Errorf("read intent/root/namespace mismatch")
	}
	if live.Reservation != nil || len(live.Registrations) != 1 {
		return fmt.Errorf("read registry has publication state")
	}
	reg := live.Registrations[0]
	if reg.Kind != storage.RegistrationKind_REGISTRATION_KIND_READER || reg.State != storage.RegistrationState_REGISTRATION_STATE_LIVE ||
		reg.Id != intent.RegistrationId || reg.Incarnation != intent.RegistrationIncarnation ||
		!proto.Equal(reg.RootSnapshot, intent.Base) || !proto.Equal(reg.RootManifest, intent.RootManifest) ||
		!slices.Equal(reg.OutputPrefixes, intent.OutputPrefixes) || reg.Attempt == nil ||
		reg.Attempt.TransactionId != tx || reg.Attempt.AttemptId != 1 || !proto.Equal(reg.Attempt.Intent, ref("read-intent.pb")) {
		return fmt.Errorf("read registration binding mismatch")
	}
	for _, s := range []*storage.StatusRecord{complete, failed} {
		if s.TransactionId != tx || s.RequestDigest != digest || s.ExecutionMode != identity.ExecutionMode || len(s.Attempts) != 1 {
			return fmt.Errorf("read status identity mismatch")
		}
		a := s.Attempts[0]
		if a.AttemptId != 1 || a.Execution == nil || !proto.Equal(a.Execution.Intent, ref("read-intent.pb")) ||
			a.Execution.RegistrationId != reg.Id || a.Execution.BaseEtag != intent.BaseEtag {
			return fmt.Errorf("read status execution mismatch")
		}
	}
	a, b := complete.Attempts[0], failed.Attempts[0]
	if a.Outcome != storage.AttemptOutcome_ATTEMPT_OUTCOME_READ_COMPLETE || b.Outcome != storage.AttemptOutcome_ATTEMPT_OUTCOME_READ_FAILED ||
		!proto.Equal(a.Result.Result, ref("typed-result.pb")) || a.ReadCompletion.RegistrationId != reg.Id ||
		a.ReadCompletion.Incarnation != reg.Incarnation || !proto.Equal(a.ReadCompletion.RootSnapshot, intent.Base) ||
		a.ReadCompletion.RegistryRevision != live.Revision || after(a.ReadCompletion.CompletedAt, a.Result.ExpiresAt) ||
		b.ReadStop.RegistrationId != reg.Id || b.ReadStop.Incarnation != reg.Incarnation || b.ReadStop.RegistryRevision != live.Revision ||
		result.TransactionId != tx || result.RequestDigest != digest || result.AttemptId != 1 {
		return fmt.Errorf("read outcome/result evidence mismatch")
	}
	rpc := &pb.ExecuteTransactionRequest{}
	if err := decodeStrict(request.NormalizedRequest, rpc); err != nil {
		return err
	}
	raw, err := cpb1(rpc.ProtoReflect())
	if err != nil {
		return err
	}
	if !bytes.Equal(raw, request.NormalizedRequest) || rpc.Version != 1 || rpc.IdempotencyKey != "" ||
		!proto.Equal(rpc.Deadline, identity.RequestedDeadline) || len(rpc.ReadSet) != 0 || len(rpc.WriteSet) != 0 ||
		len(rpc.Operations) != 1 || rpc.Operations[0].GetQuery() == nil || len(rpc.Results) != 1 ||
		rpc.Results[0].Operation != 0 || !proto.Equal(rpc.Results[0].Query, rpc.Operations[0].GetQuery()) ||
		len(result.Results) != 1 || len(result.Results[0].Rows) != 1 {
		return fmt.Errorf("normalized literal-read request mismatch")
	}
	query, batch := rpc.Operations[0].GetQuery(), result.Results[0]
	if query.From != nil || len(query.Select) != len(batch.Schema.Columns) {
		return fmt.Errorf("read result projections mismatch")
	}
	for i, projection := range query.Select {
		if projection.Label != batch.Schema.Columns[i].Label || !proto.Equal(projection.Expression.GetLiteral(), batch.Rows[0].Values[i]) {
			return fmt.Errorf("read result column %d differs from its literal projection", i)
		}
	}
	return nil
}

func decodeFixtureGroup(files fixtureFiles, messages map[string]proto.Message, scope storage.FixtureScope) error {
	for name, m := range messages {
		file := files[name]
		if file == nil || file.entry.MessageName != string(m.ProtoReflect().Descriptor().FullName()) || file.entry.Scope != scope {
			return fmt.Errorf("%s: missing/wrong fixture", name)
		}
		if sha(file.raw) != file.entry.Sha256 {
			return fmt.Errorf("%s: exact-byte hash mismatch", name)
		}
		if err := decodeStrict(file.raw, m); err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		if err := checkFixtureMessage(m); err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
	}
	return nil
}

func matchesFixtureRef(files fixtureFiles, name string, ref *storage.Ref) bool {
	file := files[name]
	return file != nil && ref != nil && file.entry.GetImmutableLocation() == ref.Location && sha(file.raw) == ref.Sha256
}

func checkConflictExample(files fixtureFiles, base *storage.SnapshotRef) error {
	identity, preimage := &storage.IdentityRecord{}, &storage.TransactionIdentityPreimage{}
	intent, roots, status := &storage.IntentRecord{}, &storage.RootsRecord{}, &storage.StatusRecord{}
	if err := decodeFixtureGroup(files, map[string]proto.Message{
		"conflict-identity.pb": identity, "conflict-identity-preimage.pb": preimage,
		"conflict-intent.pb": intent, "conflict-roots.pb": roots, "conflicted-status.pb": status,
	}, storage.FixtureScope_FIXTURE_SCOPE_EXAMPLE); err != nil {
		return err
	}
	tx, err := hsem("transaction_identity", preimage)
	if err != nil {
		return err
	}
	if !proto.Equal(preimage.Catalog, identity.Catalog) || !proto.Equal(preimage.Principal, identity.Principal) ||
		preimage.IdempotencyKey != identity.IdempotencyKey || identity.TransactionId != tx || intent.TransactionId != tx ||
		status.TransactionId != tx || status.RequestDigest != identity.RequestDigest || intent.RequestDigest != identity.RequestDigest ||
		identity.ExecutionMode != storage.ExecutionMode_EXECUTION_MODE_PUBLICATION || intent.ExecutionMode != identity.ExecutionMode ||
		status.ExecutionMode != identity.ExecutionMode || intent.AttemptId != 1 || len(status.Attempts) != 1 ||
		!matchesFixtureRef(files, "conflict-identity.pb", intent.Identity) || !matchesFixtureRef(files, "conflict-roots.pb", intent.RootManifest) ||
		!proto.Equal(intent.Base, base) || len(roots.Snapshots) != 1 || !proto.Equal(roots.Snapshots[0], base) {
		return fmt.Errorf("conflict identity/intent/root binding mismatch")
	}
	prefix := identity.Catalog.Prefix + "/transactions/" + tx + "/attempts/1/"
	if !slices.Equal(intent.OutputPrefixes, []string{prefix}) || !slices.Equal(roots.OutputPrefixes, intent.OutputPrefixes) {
		return fmt.Errorf("conflict output namespace mismatch")
	}
	a := status.Attempts[0]
	if a.Outcome != storage.AttemptOutcome_ATTEMPT_OUTCOME_CONFLICTED || a.AttemptId != 1 ||
		!matchesFixtureRef(files, "conflict-intent.pb", a.Execution.Intent) || a.Execution.RegistrationId != intent.RegistrationId ||
		a.Execution.BaseEtag != intent.BaseEtag || !bytes.Equal(a.FenceEvidence.PointerBytes, files["published-current.pb"].raw) ||
		len(a.FenceEvidence.Ancestry) != 2 || !proto.Equal(a.FenceEvidence.Ancestry[1], base) {
		return fmt.Errorf("conflict evidence does not bind the competing publication and base")
	}
	current := &storage.CurrentRecord{}
	if err := decodeStrict(a.FenceEvidence.PointerBytes, current); err != nil {
		return err
	}
	if current.GetPublished().Body.TransactionId == tx {
		return fmt.Errorf("conflict points to its own publication")
	}
	return nil
}

func checkCoupledExamples(files fixtureFiles, base *storage.SnapshotRef, predecessor *storage.GenerationRecord) error {
	auth, gen := &storage.AuthorizationRecord{}, &storage.GenerationRecord{}
	candidates, roots, sweep := &storage.CandidatesRecord{}, &storage.RootsRecord{}, &storage.SweepRecord{}
	definition, constraints := &storage.ConstraintDefinitionPreimage{}, &storage.ConstraintSetPreimage{}
	keys, index := &storage.KeySchemaPreimage{}, &storage.IndexManifestRecord{}
	indexes, tables := &storage.IndexDescriptorsPreimage{}, &storage.TableStatePreimage{}
	if err := decodeFixtureGroup(files, map[string]proto.Message{
		"recovery-authorization.pb": auth, "recovery-generation.pb": gen,
		"candidates.pb": candidates, "sweep-roots.pb": roots, "sweep.pb": sweep,
		"constraint-definition-preimage.pb": definition, "constraint-set-preimage.pb": constraints,
		"key-schema-preimage.pb": keys, "index-manifest.pb": index,
		"index-descriptors-preimage.pb": indexes, "table-state-preimage.pb": tables,
	}, storage.FixtureScope_FIXTURE_SCOPE_EXAMPLE); err != nil {
		return err
	}
	memberDigest, err := hsem("member_set", &storage.MemberSetPreimage{FormatVersion: 1, Members: gen.Members})
	if err != nil {
		return err
	}
	ap, gp := auth.Body.GetRecovery(), gen.GetRecovery()
	if ap == nil || gp == nil || ap.Generation != predecessor.Generation || gp.Generation != predecessor.Generation ||
		!proto.Equal(ap.ActivationSnapshot, base) || !proto.Equal(gp.ActivationSnapshot, base) ||
		!matchesFixtureRef(files, "genesis-generation.pb", gp.GenerationRecord) ||
		gen.Generation != auth.Body.TargetGeneration || gen.Generation == predecessor.Generation ||
		gen.MemberSetSha256 != memberDigest || auth.Body.MemberSetSha256 != memberDigest ||
		!matchesFixtureRef(files, "recovery-authorization.pb", gen.Authorization) {
		return fmt.Errorf("recovery authorization/generation binding mismatch")
	}
	if !matchesFixtureRef(files, "sweep-roots.pb", sweep.RootsManifest) ||
		!matchesFixtureRef(files, "candidates.pb", sweep.CandidatesManifest) ||
		!proto.Equal(sweep.FreezeSnapshot, base) || len(roots.Snapshots) != 1 ||
		!proto.Equal(roots.Snapshots[0], base) || len(candidates.Candidates) != 0 {
		return fmt.Errorf("empty sweep example binding mismatch")
	}
	definitionDigest, err := hsem("constraint_definition", definition)
	if err != nil {
		return err
	}
	constraintsDigest, err := hsem("constraint_set", constraints)
	if err != nil {
		return err
	}
	keyDigest, err := hsem("key_schema", keys)
	if err != nil {
		return err
	}
	indexesDigest, err := hsem("index_descriptors", indexes)
	if err != nil {
		return err
	}
	if index.TableUuid != definition.TableUuid || index.ConstraintId != definition.ConstraintId ||
		index.DefinitionSha256 != definitionDigest || constraints.TableUuid != index.TableUuid ||
		len(constraints.Constraints) != 1 || constraints.Constraints[0].ConstraintId != index.ConstraintId ||
		constraints.Constraints[0].DefinitionSha256 != definitionDigest || !proto.Equal(keys.KeySchema, index.KeySchema) ||
		index.KeySchemaSha256 != keyDigest || indexes.TableUuid != index.TableUuid || len(indexes.Indexes) != 1 ||
		indexes.Indexes[0].ConstraintId != index.ConstraintId ||
		!matchesFixtureRef(files, "index-manifest.pb", &storage.Ref{
			Location: indexes.Indexes[0].ManifestLocation, Sha256: indexes.Indexes[0].ManifestSha256,
		}) || len(tables.Tables) != 1 {
		return fmt.Errorf("constraint/key/index semantic binding mismatch")
	}
	table := tables.Tables[0]
	if table.TableUuid != index.TableUuid || !proto.Equal(table.Metadata, index.Metadata) ||
		table.ConstraintsSha256 != constraintsDigest || table.IndexDescriptorsSha256 != indexesDigest {
		return fmt.Errorf("table-state example binding mismatch")
	}
	return nil
}

func snapshotIdentity(s *storage.SnapshotRecord) (string, uint64) {
	if g := s.GetGenesis(); g != nil {
		return g.SnapshotId, 0
	}
	return s.GetPublished().Body.SnapshotId, s.GetPublished().Body.Sequence
}
