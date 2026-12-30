package catalog

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"regexp"
	"strings"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/internal/blobname"
	"github.com/element-of-surprise/iceflow/service/internal/fieldid"
	"github.com/element-of-surprise/iceflow/service/model"
)

// recordFormat is the format version of every version-one control record and semantic preimage.
const recordFormat = 1

// controlRecords are the version-one control records that decodeRecord and encodeRecord handle. Snapshot records
// have their own codec. Index manifest decoding shares these strict record rules.
var controlRecords = map[protoreflect.FullName]bool{
	"iceflow.storage.CurrentRecord":           true,
	"iceflow.storage.IdentityRecord":          true,
	"iceflow.storage.StatusRecord":            true,
	"iceflow.storage.IntentRecord":            true,
	"iceflow.storage.UploadIntentRecord":      true,
	"iceflow.storage.InventoryRecord":         true,
	"iceflow.storage.LifetimesRecord":         true,
	"iceflow.storage.RootsRecord":             true,
	"iceflow.storage.ProposalRecord":          true,
	"iceflow.storage.ValidationRecord":        true,
	"iceflow.storage.AuthorizationRecord":     true,
	"iceflow.storage.GenerationRecord":        true,
	"iceflow.storage.GenesisValidationRecord": true,
	"iceflow.storage.CandidatesRecord":        true,
	"iceflow.storage.SweepRecord":             true,
	"iceflow.storage.ResultPayload":           true,
	"iceflow.storage.IndexManifestRecord":     true,
}

// decodeRecord strictly decodes data, the exact bytes of a version-one control record, into m, which it resets. As
// for a snapshot record, data may be at most 64 MiB and is scanned against the codec's message, payload and depth
// ceilings before anything is unmarshaled, and any valid protobuf encoding is accepted; a current pointer that the
// record embeds as bytes is scanned against what remains of the same ceilings before it is unmarshaled. The record
// must then pass the structural and semantic checks of checker: known fields and enums only, required fields,
// canonical text, strictly increasing sets and the rules that relate one record's own fields. Whether its references
// lie within the catalog's scope and layout, and how it relates to other records, leases, clocks and authority, is
// the caller's check, as is verifying data's SHA-256 against a reference first. The failure is unclassified;
// cancellation wraps the context's error.
func decodeRecord(ctx context.Context, data []byte, m proto.Message) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	md := m.ProtoReflect().Descriptor()
	if !controlRecords[md.FullName()] {
		return fmt.Errorf("%s is not a control record the catalog decodes", md.FullName())
	}
	if len(data) > maxRecordBytes {
		return fmt.Errorf("record of %d bytes is more than %d", len(data), maxRecordBytes)
	}
	b := budget{ctx: ctx}
	if b.check(); b.err == nil {
		b.scan(data, md, 1, true, nil)
	}
	if b.check(); b.err != nil {
		return b.err
	}
	if err := (proto.UnmarshalOptions{RecursionLimit: recordDepth}).Unmarshal(data, m); err != nil {
		return fmt.Errorf("%s is not valid protobuf: %w", md.FullName(), err)
	}
	// The scan has charged every occurrence in data, which the unmarshaled record may merge, so the walk only
	// validates what the scan cannot see, on a budget of its own, and the checks go on charging the scan's budget.
	scratch := budget{ctx: ctx}
	if scratch.walk(m.ProtoReflect(), 1); scratch.err != nil {
		return scratch.err
	}
	c := checker{parser: parser{budget: b}}
	c.message(m.ProtoReflect(), 1)
	c.check()
	return c.err
}

// encodeRecord returns the bytes of m, a version-one control record that must pass the checks decodeRecord applies,
// with its sets already in their key order; m is not changed. The bytes are at most 64 MiB. Marshaling is not a
// canonicalization: a caller hashes and retains the bytes it writes and never re-encodes to verify or retry them.
func encodeRecord(ctx context.Context, m proto.Message) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	md := m.ProtoReflect().Descriptor()
	if !controlRecords[md.FullName()] {
		return nil, fmt.Errorf("%s is not a control record the catalog encodes", md.FullName())
	}
	c := checker{parser: parser{budget: budget{ctx: ctx}}}
	if c.sized(m); c.err == nil {
		c.message(m.ProtoReflect(), 1)
	}
	if c.err != nil {
		return nil, c.err
	}
	data, err := proto.MarshalOptions{UseCachedSize: true}.Marshal(m)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return data, nil
}

// textRule is the canonical form of a string field.
type textRule uint8

const (
	// ruleAny is a field that is not a string, or whose text a dedicated check validates.
	ruleAny textRule = iota
	// ruleUUID is the canonical lowercase text of a non-nil UUID.
	ruleUUID
	// ruleHex is a lowercase SHA-256 hex digest.
	ruleHex
	// ruleLocation is a canonical az://<container>/<escaped-blob-name> location.
	ruleLocation
	// ruleExact is nonempty text kept exactly, such as a key, ETag, node ID, endpoint or reason.
	ruleExact
	// ruleIdentifier is a namespace or table name segment.
	ruleIdentifier
	// rulePrefix is a decoded Blob-name prefix that ends in one slash.
	rulePrefix
	// ruleAccount is a storage account name.
	ruleAccount
	// ruleContainer is a container name.
	ruleContainer
	// ruleScopePrefix is a catalog prefix without a leading or trailing slash; it may be empty.
	ruleScopePrefix
	// ruleKind is a fully qualified gRPC method path or a versioned internal operation name.
	ruleKind
	// ruleSignature is a detached compact JWS.
	ruleSignature
)

// field is the rule for one field. Without optional, a singular field is required: present, or for an implicit
// scalar not its zero value, so an UNSPECIFIED enum is rejected. A list is a set when it has a key, whose elements'
// keys must strictly increase, and is otherwise ordered.
type field struct {
	text     textRule
	optional bool
	nonempty bool
	// one marks a version number that must be 1.
	one bool
	// delegate marks a field that a dedicated check validates rather than the generic one.
	delegate bool
	key      func(protoreflect.Value) string
}

var (
	required  = field{}
	optional  = field{optional: true}
	version   = field{one: true}
	delegated = field{delegate: true}
	uuidField = field{text: ruleUUID}
	hexField  = field{text: ruleHex}
	location  = field{text: ruleLocation}
	exact     = field{text: ruleExact}
	ordered   = field{}
)

func set(key func(protoreflect.Value) string) field { return field{key: key} }

func tableUUIDKey(v protoreflect.Value) string {
	return v.Message().Interface().(interface{ GetTableUuid() string }).GetTableUuid()
}

func constraintIDKey(v protoreflect.Value) string {
	return v.Message().Interface().(interface{ GetConstraintId() string }).GetConstraintId()
}

func locationKey(v protoreflect.Value) string {
	return v.Message().Interface().(interface{ GetLocation() string }).GetLocation()
}

func snapshotIDKey(v protoreflect.Value) string {
	return v.Message().Interface().(*storage.SnapshotRef).GetSnapshotId()
}

func planKey(v protoreflect.Value) string {
	return v.Message().Interface().(*storage.SweepReference).GetPlanLocation()
}

func candidateKey(v protoreflect.Value) string {
	return v.Message().Interface().(*storage.Candidate).GetObject().GetLocation()
}

// registrationKey orders by ID then incarnation; both are UUIDs, which hold no NUL.
func registrationKey(v protoreflect.Value) string {
	r := v.Message().Interface().(*storage.Registration)
	return r.GetId() + "\x00" + r.GetIncarnation()
}

// replicaKey orders by numeric replica ID.
func replicaKey(v protoreflect.Value) string {
	return string(binary.BigEndian.AppendUint64(nil, v.Message().Interface().(*storage.Member).GetReplicaId()))
}

// assignmentKey orders by namespace then name, comparing each component's bytes; an identifier holds no NUL.
func assignmentKey(v protoreflect.Value) string {
	t := v.Message().Interface().(*storage.TableAssignment).GetTable().GetTable()
	return t.GetNamespace() + "\x00" + t.GetName()
}

func textKey(v protoreflect.Value) string { return v.String() }

var (
	prefixSet   = field{text: rulePrefix, key: textKey}
	tableSet    = set(tableUUIDKey)
	timestampMd = (&timestamppb.Timestamp{}).ProtoReflect().Descriptor().FullName()
)

// rules holds the rule of every field of every message that a control record, preimage or authorization body
// reaches, other than the fields that dedicated checks validate. A message or field without a rule is rejected, so a
// layout change cannot pass unvalidated.
var rules = map[protoreflect.FullName]map[protoreflect.Name]field{
	"iceflow.storage.Ref":         {"location": location, "sha256": hexField},
	"iceflow.storage.SnapshotRef": {"snapshot_id": uuidField, "location": location, "sha256": hexField, "sequence": optional},
	"iceflow.storage.Scope": {
		"account": {text: ruleAccount}, "container": {text: ruleContainer},
		"prefix": {text: ruleScopePrefix, optional: true},
	},
	"iceflow.storage.TableID": {"table": required, "table_uuid": uuidField},
	"iceflow.storage.Object":  {"location": location, "sha256": hexField, "byte_length": optional, "role": required},
	"iceflow.storage.PointerBody": {
		"snapshot_id": uuidField, "snapshot_location": location, "sequence": required, "transaction_id": hexField,
		"attempt_id": required, "request_digest": hexField, "generation_record": required,
	},
	"iceflow.storage.PublishedPointer": {"body": required, "snapshot_sha256": hexField, "proposal_digest": hexField},
	"iceflow.storage.GenesisPointer": {
		"snapshot_id": uuidField, "snapshot_location": location, "snapshot_sha256": hexField,
		"generation_record": required,
	},
	"iceflow.storage.CurrentRecord": {"format_version": version, "genesis": required, "published": required},
	"iceflow.storage.IdentityRecord": {
		"format_version": version, "transaction_id": hexField, "catalog": required, "principal": required,
		"idempotency_key": exact, "request_kind": {text: ruleKind}, "request_digest": hexField,
		"execution_mode": required, "requested_deadline": required, "admitted_deadline": required,
		"created_at": required,
	},
	"iceflow.storage.AttemptExecution": {"intent": required, "registration_id": uuidField, "base_etag": exact},
	"iceflow.storage.PublicationCapability": {
		"proposal": required, "proposal_digest": hexField, "publication_lease_id": uuidField,
	},
	"iceflow.storage.AttemptResult": {"result": required, "expires_at": required},
	"iceflow.storage.CommitAck": {
		"publication_lease_id": uuidField, "pointer_etag": exact, "pointer_sha256": hexField, "snapshot": required,
		"sent_at": required, "received_at": required, "server_time": required,
	},
	"iceflow.storage.FenceEvidence": {
		"lease_id": uuidField, "pointer_etag": exact, "pointer_bytes": required, "pointer_sha256": hexField,
		"ancestry": {nonempty: true}, "observed_at": required,
	},
	"iceflow.storage.ReadCompletion": {
		"registration_id": uuidField, "incarnation": uuidField, "root_snapshot": required,
		"registry_revision": optional, "completed_at": required,
	},
	"iceflow.storage.ReadStop": {
		"registration_id": uuidField, "incarnation": uuidField, "registry_revision": optional, "stopped_at": required,
	},
	"iceflow.storage.AttemptStatus": {
		"attempt_id": required, "phase": required, "outcome": required, "may_publish": optional,
		"updated_at": required, "execution": optional, "capability": optional, "result": optional,
		"commit_ack": optional, "fence_evidence": optional, "reason": optional, "read_completion": optional,
		"read_stop": optional,
	},
	"iceflow.storage.StatusRecord": {
		"format_version": version, "transaction_id": hexField, "request_digest": hexField,
		"execution_mode": required, "revision": optional, "active_attempt": optional, "attempts": ordered,
	},
	"iceflow.storage.DefinitionDigest": {"table_uuid": uuidField, "sha256": hexField},
	"iceflow.storage.IntentRecord": {
		"format_version": version, "transaction_id": hexField, "attempt_id": required, "request_digest": hexField,
		"execution_mode": required, "identity": required, "base": required, "base_etag": exact,
		"base_pointer_sha256": hexField, "registration_id": uuidField, "registration_incarnation": uuidField,
		"root_manifest": required, "reservation_ticket_id": {text: ruleUUID, optional: true},
		"effective_reads": tableSet, "effective_writes": tableSet, "constraint_graph_sha256": hexField,
		"definition_digests": tableSet, "output_prefixes": {text: rulePrefix, key: textKey, nonempty: true},
		"absolute_deadline": required, "created_at": required,
	},
	"iceflow.storage.UploadIntentRecord": {
		"format_version": version, "transaction_id": hexField, "attempt_id": required, "object": required,
	},
	"iceflow.storage.InventoryRecord": {
		"format_version": version, "transaction_id": hexField, "attempt_id": required, "objects": set(locationKey),
	},
	"iceflow.storage.TableState": {
		"table_uuid": uuidField, "metadata": required, "constraints_sha256": hexField,
		"index_descriptors_sha256": hexField,
	},
	"iceflow.storage.ValidatedTable": {"table_uuid": uuidField, "before": optional, "after": optional},
	"iceflow.storage.ValidationRecord": {
		"format_version": version, "validator_version": version, "state": required, "mode": required,
		"transaction_id": hexField, "attempt_id": required, "request_digest": hexField, "base": required,
		"base_table_state_sha256": hexField, "final_table_state_sha256": hexField,
		"constraint_graph_sha256": hexField, "effective_reads": tableSet, "effective_writes": tableSet,
		"validated_tables": tableSet, "validated_at": required,
	},
	"iceflow.storage.ProposalPreimage": {
		"format_version": version, "snapshot": delegated, "pointer": required, "result": required,
		"validation": required, "publication_lease_id": uuidField,
	},
	"iceflow.storage.ProposalRecord": {
		"format_version": version, "transaction_id": hexField, "attempt_id": required, "request_digest": hexField,
		"base_etag": exact, "intent": required, "inventory": required, "registration_id": uuidField,
		"reservation_ticket_id": uuidField, "preimage": required, "proposal_digest": hexField,
		"snapshot_sha256": hexField, "pointer_bytes": required,
	},
	"iceflow.storage.RegistrationAttempt": {"transaction_id": hexField, "attempt_id": required, "intent": optional},
	"iceflow.storage.Registration": {
		"id": uuidField, "incarnation": uuidField, "kind": required, "state": required, "root_snapshot": required,
		"root_manifest": required, "output_prefixes": prefixSet, "expires_at": required,
		"absolute_deadline": required, "attempt": optional,
	},
	"iceflow.storage.Reservation": {
		"ticket_id": uuidField, "holder_incarnation": uuidField, "lane_lease_id": uuidField,
		"transaction_id": hexField, "attempt_id": required, "expires_at": required, "hard_deadline": required,
	},
	"iceflow.storage.SweepReference": {
		"sweep_id": uuidField, "plan_location": location, "plan_sha256": hexField, "state": required,
	},
	"iceflow.storage.LifetimesRecord": {
		"format_version": version, "revision": optional, "registrations": set(registrationKey),
		"reservation": optional, "sweeps": set(planKey),
	},
	"iceflow.storage.RootsRecord": {
		"format_version": version, "snapshots": set(snapshotIDKey), "objects": set(locationKey),
		"output_prefixes": prefixSet,
	},
	"iceflow.storage.GenesisOrigin":            {},
	"iceflow.storage.AuthorizationPredecessor": {"generation": uuidField, "activation_snapshot": required},
	"iceflow.storage.AuthorizationBody": {
		"format_version": version, "authorization_id": uuidField, "genesis": required, "recovery": required,
		"catalog": required, "target_generation": uuidField, "member_set_sha256": hexField, "issued_by": required,
		"issued_at": required, "not_before": required, "expires_at": required, "reason": exact,
	},
	"iceflow.storage.AuthorizationRecord": {
		"format_version": version, "body": required, "signature": {text: ruleSignature, optional: true},
	},
	"iceflow.storage.GenerationPredecessor": {
		"generation": uuidField, "activation_snapshot": required, "generation_record": required,
	},
	"iceflow.storage.Member": {
		"node_id": exact, "process_incarnation": uuidField, "replica_id": required, "endpoint": exact,
		"raft_endpoint": exact, "weight": required,
	},
	"iceflow.storage.TableAssignment": {"table": required, "owner": required},
	"iceflow.storage.GenerationRecord": {
		"format_version": version, "generation": uuidField, "genesis": required, "recovery": required,
		"authorization": required, "member_set_sha256": hexField,
		"members": {key: replicaKey, nonempty: true}, "assignments": set(assignmentKey), "created_at": required,
	},
	"iceflow.storage.GenesisValidationRecord": {
		"format_version": version, "validator_version": version, "state": required, "mode": required,
		"generation_record": required, "final_table_state_sha256": hexField, "constraint_graph_sha256": hexField,
		"validated_at": required,
	},
	"iceflow.storage.Candidate":        {"object": required, "etag": exact, "reason": required},
	"iceflow.storage.CandidatesRecord": {"format_version": version, "candidates": set(candidateKey)},
	"iceflow.storage.SweepRecord": {
		"format_version": version, "sweep_id": uuidField, "freeze_snapshot": required, "freeze_sequence": optional,
		"registry_revision": optional, "frozen_at": required, "roots_manifest": required,
		"candidates_manifest": required,
	},
	"iceflow.storage.KeyField":          {"field_id": required, "type": delegated, "required": optional},
	"iceflow.storage.EmptyDataSnapshot": {},
	"iceflow.storage.IndexManifestRecord": {
		"format_version": version, "table_uuid": uuidField, "constraint_id": uuidField, "definition_sha256": hexField,
		"metadata": required, "empty": required, "snapshot_id": required, "key_schema": required,
		"key_schema_sha256": hexField, "codec_version": version, "state": required, "runs": ordered,
	},
	"iceflow.storage.IndexRun": {
		"location": location, "sha256": hexField, "byte_length": required, "entries": required,
		"minimum_key": required, "maximum_key": required,
	},
	"iceflow.storage.KeySchema": {
		"fields": {nonempty: true}, "collation": required, "null_policy": required, "semantics_version": version,
	},
	"iceflow.storage.TransactionIdentityPreimage": {
		"format_version": version, "catalog": required, "principal": required, "idempotency_key": exact,
	},
	"iceflow.storage.RequestPreimage": {
		"format_version": version, "request_kind": {text: ruleKind}, "normalized_request": optional,
	},
	"iceflow.storage.MemberSetPreimage": {"format_version": version, "members": {key: replicaKey, nonempty: true}},
	"iceflow.storage.ConstraintDefinitionPreimage": {
		"format_version": version, "table_uuid": uuidField, "constraint_id": uuidField, "deferrable": optional,
		"initially_deferred": optional, "not_null": delegated, "check": delegated, "unique": delegated,
		"primary_key": delegated, "foreign_key": delegated,
	},
	"iceflow.storage.ConstraintDigest": {"constraint_id": uuidField, "definition_sha256": hexField},
	"iceflow.storage.ConstraintSetPreimage": {
		"format_version": version, "table_uuid": uuidField, "constraints": set(constraintIDKey),
	},
	"iceflow.storage.TableConstraintSet":       {"table_uuid": uuidField, "constraint_set_sha256": hexField},
	"iceflow.storage.ConstraintGraphPreimage":  {"format_version": version, "tables": tableSet},
	"iceflow.storage.IndexDescriptor":          {"constraint_id": uuidField, "manifest_location": location, "manifest_sha256": hexField},
	"iceflow.storage.IndexDescriptorsPreimage": {"format_version": version, "table_uuid": uuidField, "indexes": set(constraintIDKey)},
	"iceflow.storage.TableStatePreimage":       {"format_version": version, "tables": tableSet},
	"iceflow.storage.KeySchemaPreimage":        {"format_version": version, "key_schema": required},
	"iceflow.storage.ResultPayload": {
		"format_version": version, "transaction_id": hexField, "attempt_id": required, "request_digest": hexField,
		"results": {delegate: true, optional: true},
	},
	"iceflow.TableIdentifier": {"namespace": {text: ruleIdentifier}, "name": {text: ruleIdentifier}},
	// An Entra principal's tenant and subject are also UUIDs, which checker.semantics checks.
	"iceflow.Principal": {"provider": exact, "tenant_id": exact, "subject_id": exact},
	"iceflow.Owner": {
		"node_id": exact, "process_incarnation": uuidField, "replica_id": required, "endpoint": exact,
		"generation": uuidField, "epoch": optional,
	},
	"iceflow.WriteRedirect": {"table": required, "owner": required},
	"iceflow.ErrorDetail": {
		"kind": required, "permanent": optional, "constraint_id": {text: ruleUUID, optional: true},
		"redirect": optional, "category": required,
	},
}

var (
	accountText   = regexp.MustCompile(`^[a-z0-9]{3,24}$`)
	kindText      = regexp.MustCompile(`^(/iceflow(\.[A-Za-z_][A-Za-z0-9_]*)+/[A-Za-z_][A-Za-z0-9_]*|iceflow\.internal\.v1\.[A-Za-z_][A-Za-z0-9_]*)$`)
	signatureText = regexp.MustCompile(`^[A-Za-z0-9_-]+\.\.[A-Za-z0-9_-]+$`)
)

// checker validates a walked control record, preimage or authorization body. Its budget, which the record's walk or
// scan has already charged, keeps the first failure and checks for cancellation as the checks proceed.
type checker struct {
	parser
}

// sized walks m and rejects it if its encoding is more than maxRecordBytes, before any check that allocates in
// proportion to m. A walked message has no unknown fields, so its encoding has CPB1's length.
func (c *checker) sized(m proto.Message) {
	if c.walk(m.ProtoReflect(), 1); c.err != nil {
		return
	}
	if size := proto.Size(m); size > maxRecordBytes {
		c.fail("%s of %d bytes is more than %d", m.ProtoReflect().Descriptor().FullName(), size, maxRecordBytes)
	}
}

// message applies the rules of m's fields, requires one member of each real oneof, then the checks that relate m's
// own fields. A Timestamp must lie in years 0001 through 9999.
func (c *checker) message(m protoreflect.Message, depth int) {
	if c.err != nil {
		return
	}
	md := m.Descriptor()
	if md.FullName() == timestampMd {
		c.timestamp(string(md.FullName()), m.Interface().(*timestamppb.Timestamp))
		return
	}
	fieldRules, ok := rules[md.FullName()]
	if !ok {
		c.fail("%s has no validation rules", md.FullName())
		return
	}
	c.step(1)
	for i := 0; i < md.Fields().Len() && c.err == nil; i++ {
		fd := md.Fields().Get(i)
		rule, ok := fieldRules[fd.Name()]
		if !ok {
			c.fail("%s has no validation rule", fd.FullName())
			return
		}
		c.field(m, fd, rule, depth)
	}
	for i := 0; i < md.Oneofs().Len() && c.err == nil; i++ {
		if o := md.Oneofs().Get(i); !o.IsSynthetic() && m.WhichOneof(o) == nil {
			c.fail("%s has no member set", o.FullName())
		}
	}
	if c.err == nil {
		c.semantics(m.Interface())
	}
}

func (c *checker) field(m protoreflect.Message, fd protoreflect.FieldDescriptor, rule field, depth int) {
	switch o := fd.ContainingOneof(); {
	case fd.IsList():
		list := m.Get(fd).List()
		if rule.nonempty && list.Len() == 0 {
			c.fail("%s is empty", fd.FullName())
			return
		}
		if rule.delegate {
			return
		}
		previous := ""
		for i := 0; i < list.Len() && c.err == nil; i++ {
			v := list.Get(i)
			c.value(fd, rule, v, depth)
			if rule.key == nil {
				continue
			}
			if key := rule.key(v); i > 0 && key <= previous {
				c.fail("%s is not strictly increasing by its key", fd.FullName())
			} else {
				previous = key
			}
		}
	case !m.Has(fd):
		if !rule.optional && (o == nil || o.IsSynthetic()) {
			c.fail("%s is unset", fd.FullName())
		}
	case !rule.delegate:
		c.value(fd, rule, m.Get(fd), depth)
	}
}

func (c *checker) value(fd protoreflect.FieldDescriptor, rule field, v protoreflect.Value, depth int) {
	c.step(1)
	switch fd.Kind() {
	case protoreflect.MessageKind:
		c.message(v.Message(), depth+1)
	case protoreflect.StringKind:
		c.text(fd, rule.text, v.String())
	case protoreflect.Uint32Kind, protoreflect.Uint64Kind:
		if rule.one && v.Uint() != recordFormat {
			c.fail("%s %d is unsupported", fd.FullName(), v.Uint())
		}
	}
}

func (c *checker) text(fd protoreflect.FieldDescriptor, rule textRule, s string) {
	what := string(fd.FullName())
	switch rule {
	case ruleUUID:
		c.uuid(what, s)
	case ruleHex:
		c.digest(what, s)
	case ruleLocation:
		c.location(what, s)
	case ruleExact:
		if s == "" {
			c.fail("%s is empty", what)
		}
	case ruleIdentifier:
		c.identifier(what, s)
	case rulePrefix:
		if s == "" || strings.HasPrefix(s, "/") || !strings.HasSuffix(s, "/") || strings.HasSuffix(s, "//") {
			c.fail("%s is not a canonical Blob-name prefix", what)
		}
	case ruleAccount:
		if !accountText.MatchString(s) {
			c.fail("%s is not a storage account name", what)
		}
	case ruleContainer:
		if err := blobname.Container(s); err != nil {
			c.fail("%s is not a container name", what)
		}
	case ruleScopePrefix:
		if strings.HasPrefix(s, "/") || strings.HasSuffix(s, "/") {
			c.fail("%s has a leading or trailing slash", what)
		}
	case ruleKind:
		if !kindText.MatchString(s) {
			c.fail("%s is not a fully qualified request kind", what)
		}
	case ruleSignature:
		if !signatureText.MatchString(s) {
			c.fail("%s is not a detached compact JWS", what)
		}
	default:
		c.fail("%s has no text rule", what)
	}
}

// semantics applies the checks that relate the fields of one message, beyond each field's own rule.
func (c *checker) semantics(m proto.Message) {
	switch v := m.(type) {
	case *pb.Principal:
		c.principal(string(v.ProtoReflect().Descriptor().FullName()), v)
	case *storage.IdentityRecord:
		if after(v.GetCreatedAt(), v.GetAdmittedDeadline()) || after(v.GetAdmittedDeadline(), v.GetRequestedDeadline()) {
			c.fail("identity is created after its admitted deadline, or admits a deadline after the requested one")
		}
	case *storage.StatusRecord:
		c.status(v)
	case *storage.IntentRecord:
		c.intent(v)
	case *storage.InventoryRecord:
		for _, o := range v.GetObjects() {
			if role := o.GetRole(); role == storage.ObjectRole_OBJECT_ROLE_RESULT || role == storage.ObjectRole_OBJECT_ROLE_CATALOG_SNAPSHOT {
				c.fail("inventory lists %s with role %s", o.GetLocation(), role)
				return
			}
		}
	case *storage.ValidatedTable:
		before, after := v.GetBefore(), v.GetAfter()
		switch {
		case before == nil && after == nil:
			c.fail("validated table %s has neither a before nor an after image", v.GetTableUuid())
		case before != nil && before.GetTableUuid() != v.GetTableUuid(), after != nil && after.GetTableUuid() != v.GetTableUuid():
			c.fail("validated table %s has an image of another table", v.GetTableUuid())
		}
	case *storage.ValidationRecord:
		switch {
		case v.GetState() != storage.ValidationState_VALIDATION_STATE_VALID:
			c.fail("validation receipt is not valid")
		case v.GetMode() == storage.ValidationMode_VALIDATION_MODE_GENESIS:
			c.fail("ordinary validation receipt has the genesis mode")
		case v.GetMode() == storage.ValidationMode_VALIDATION_MODE_CONTROL && v.GetBaseTableStateSha256() != v.GetFinalTableStateSha256():
			c.fail("control validation receipt changes table state")
		}
	case *storage.GenesisValidationRecord:
		if v.GetState() != storage.ValidationState_VALIDATION_STATE_VALID || v.GetMode() != storage.ValidationMode_VALIDATION_MODE_GENESIS {
			c.fail("genesis validation receipt is not a valid genesis receipt")
		}
	case *storage.GenerationRecord:
		c.generation(v)
	case *storage.AuthorizationBody:
		switch {
		case !v.GetNotBefore().AsTime().Before(v.GetExpiresAt().AsTime()) || after(v.GetIssuedAt(), v.GetExpiresAt()):
			c.fail("authorization is not valid before it expires, or is issued after it expires")
		case v.GetRecovery() != nil && v.GetRecovery().GetGeneration() == v.GetTargetGeneration():
			c.fail("authorization recovers its own target generation %s", v.GetTargetGeneration())
		}
	case *storage.Registration:
		c.registration(v)
	case *storage.Reservation:
		if after(v.GetExpiresAt(), v.GetHardDeadline()) {
			c.fail("reservation expires after its hard deadline")
		}
	case *storage.FenceEvidence:
		c.fence(v)
	case *storage.Candidate:
		switch role := v.GetObject().GetRole(); {
		case role == storage.ObjectRole_OBJECT_ROLE_CATALOG_SNAPSHOT:
			c.fail("deletion candidate is a catalog snapshot")
		case v.GetReason() == storage.CandidateReason_CANDIDATE_REASON_RESULT_EXPIRED && role != storage.ObjectRole_OBJECT_ROLE_RESULT:
			c.fail("expired-result deletion candidate is not a result")
		}
	case *storage.SweepRecord:
		if v.GetFreezeSnapshot().GetSequence() != v.GetFreezeSequence() {
			c.fail("sweep's frozen snapshot is not at its freeze sequence")
		}
	case *storage.KeySchema:
		c.keySchema(v)
	case *storage.ConstraintDefinitionPreimage:
		c.definition(v)
	case *storage.ProposalPreimage:
		c.preimage(v)
	case *storage.ProposalRecord:
		c.proposal(v)
	case *storage.ResultPayload:
		for _, batch := range v.GetResults() {
			if err := model.ValidateBatch(c.ctx, batch); err != nil {
				c.fail("result batch is invalid: %w", err)
				return
			}
			c.check()
		}
	}
}

func after(a, b *timestamppb.Timestamp) bool { return a.AsTime().After(b.AsTime()) }

// status checks the attempt history against DESIGN's attempt-state table: ascending attempt IDs, at most one
// nonterminal attempt and it the last and the active marker, each phase and outcome with exactly the evidence it
// requires, and no attempt after a committed or completed-read one.
func (c *checker) status(s *storage.StatusRecord) {
	publication := s.GetExecutionMode() == storage.ExecutionMode_EXECUTION_MODE_PUBLICATION
	var previous, active uint64
	var succeeded bool
	for _, a := range s.GetAttempts() {
		id := a.GetAttemptId()
		switch {
		case succeeded:
			c.fail("attempt %d follows a successful attempt", id)
		case active != 0:
			c.fail("attempt %d follows active attempt %d", id, active)
		case id <= previous:
			c.fail("attempt %d does not follow attempt %d", id, previous)
		case a.GetCapability() != nil && !publication:
			c.fail("read-only attempt %d has a publication capability", id)
		case a.GetResult() != nil && a.GetOutcome() != storage.AttemptOutcome_ATTEMPT_OUTCOME_COMMITTED &&
			a.GetOutcome() != storage.AttemptOutcome_ATTEMPT_OUTCOME_READ_COMPLETE:
			c.fail("attempt %d has a result without a successful outcome", id)
		}
		if c.err != nil {
			return
		}
		previous = id
		if a.GetPhase() != storage.AttemptPhase_ATTEMPT_PHASE_TERMINAL {
			active = id
			c.pending(publication, a)
			continue
		}
		succeeded = c.terminal(publication, a)
	}
	switch {
	case c.err != nil:
	case active == 0 && s.ActiveAttempt != nil:
		c.fail("status marks an active attempt but has none")
	case active != 0 && s.GetActiveAttempt() != active:
		c.fail("status does not mark its active attempt %d", active)
	}
}

func (c *checker) pending(publication bool, a *storage.AttemptStatus) {
	id, execution, capability := a.GetAttemptId(), a.GetExecution() != nil, a.GetCapability() != nil
	pending := a.GetOutcome() == storage.AttemptOutcome_ATTEMPT_OUTCOME_PENDING
	if a.GetCommitAck() != nil || a.GetFenceEvidence() != nil || a.GetReadCompletion() != nil || a.GetReadStop() != nil ||
		a.GetReason() != nil {
		c.fail("nonterminal attempt %d has terminal evidence", id)
		return
	}
	switch a.GetPhase() {
	case storage.AttemptPhase_ATTEMPT_PHASE_ADMITTING:
		if execution || capability || a.GetMayPublish() || !pending {
			c.fail("admitting attempt %d is not pending without execution state", id)
		}
	case storage.AttemptPhase_ATTEMPT_PHASE_NEW, storage.AttemptPhase_ATTEMPT_PHASE_EXECUTING:
		if !execution || capability || a.GetMayPublish() || !pending {
			c.fail("executing attempt %d is not pending with only its execution state", id)
		}
	case storage.AttemptPhase_ATTEMPT_PHASE_PREPARED, storage.AttemptPhase_ATTEMPT_PHASE_COMMITTING:
		if !publication || !execution || !capability || !a.GetMayPublish() || !pending {
			c.fail("prepared attempt %d is not a pending publication with its capability", id)
		}
	case storage.AttemptPhase_ATTEMPT_PHASE_STOPPING, storage.AttemptPhase_ATTEMPT_PHASE_RESOLVING:
		indeterminate := a.GetOutcome() == storage.AttemptOutcome_ATTEMPT_OUTCOME_INDETERMINATE
		if !execution || a.GetMayPublish() != capability || !pending && !(indeterminate && capability) {
			c.fail("stopping attempt %d does not match its capability and outcome", id)
		}
	default:
		c.fail("attempt %d has an unspecified phase", id)
	}
}

// terminal checks a terminal attempt and reports whether it succeeded.
func (c *checker) terminal(publication bool, a *storage.AttemptStatus) bool {
	id := a.GetAttemptId()
	execution, capability, result := a.GetExecution() != nil, a.GetCapability() != nil, a.GetResult() != nil
	ack, fence := a.GetCommitAck() != nil, a.GetFenceEvidence() != nil
	read, stopped, reason := a.GetReadCompletion() != nil, a.GetReadStop() != nil, a.GetReason() != nil
	if a.GetMayPublish() {
		c.fail("terminal attempt %d may still publish", id)
		return false
	}
	succeeded := false
	switch a.GetOutcome() {
	case storage.AttemptOutcome_ATTEMPT_OUTCOME_COMMITTED:
		expires := a.GetResult().GetExpiresAt()
		switch {
		case !publication || !execution || !capability || !result || ack == fence || read || stopped || reason:
			c.fail("committed attempt %d lacks exactly one publication proof or has other evidence", id)
		case ack && a.GetCommitAck().GetPublicationLeaseId() != a.GetCapability().GetPublicationLeaseId():
			c.fail("committed attempt %d is acknowledged under another publication lease", id)
		case ack && a.GetCommitAck().GetSnapshot().GetSequence() == 0:
			c.fail("committed attempt %d is acknowledged at a genesis snapshot", id)
		case ack && after(a.GetCommitAck().GetServerTime(), expires):
			c.fail("committed attempt %d's result expires before its commit is acknowledged", id)
		case fence && a.GetFenceEvidence().GetAncestry()[0].GetSequence() == 0:
			c.fail("committed attempt %d is proved by a genesis pointer", id)
		case fence && after(a.GetFenceEvidence().GetObservedAt(), expires):
			c.fail("committed attempt %d's result expires before its commit is observed", id)
		}
		succeeded = true
	case storage.AttemptOutcome_ATTEMPT_OUTCOME_DEFINITIVELY_UNCOMMITTED:
		if !publication || !execution || !fence || ack || read || stopped || !reason {
			c.fail("uncommitted attempt %d lacks fence evidence and a reason", id)
		}
	case storage.AttemptOutcome_ATTEMPT_OUTCOME_CONFLICTED:
		switch {
		case !publication || !execution || !fence || ack || read || stopped || reason:
			c.fail("conflicted attempt %d lacks fence evidence or has a reason", id)
		case a.GetFenceEvidence().GetPointerEtag() == a.GetExecution().GetBaseEtag() || len(a.GetFenceEvidence().GetAncestry()) < 2:
			c.fail("conflicted attempt %d has no competing publication", id)
		}
	case storage.AttemptOutcome_ATTEMPT_OUTCOME_READ_COMPLETE:
		switch {
		case publication || !execution || !result || !read || ack || fence || stopped || reason:
			c.fail("completed read %d lacks its result and completion or has other evidence", id)
		case a.GetReadCompletion().GetRegistrationId() != a.GetExecution().GetRegistrationId():
			c.fail("completed read %d is completed by another registration", id)
		case after(a.GetReadCompletion().GetCompletedAt(), a.GetResult().GetExpiresAt()):
			c.fail("completed read %d's result expires before the read completes", id)
		}
		succeeded = true
	case storage.AttemptOutcome_ATTEMPT_OUTCOME_READ_FAILED:
		switch {
		case publication || !execution || !stopped || !reason || ack || fence || read:
			c.fail("failed read %d lacks its stop evidence and reason", id)
		case a.GetReadStop().GetRegistrationId() != a.GetExecution().GetRegistrationId():
			c.fail("failed read %d is stopped by another registration", id)
		}
	case storage.AttemptOutcome_ATTEMPT_OUTCOME_ADMISSION_FAILED:
		if execution || capability || !reason || ack || fence || read || stopped {
			c.fail("failed admission %d has execution state or lacks a reason", id)
		}
	default:
		c.fail("terminal attempt %d has a nonterminal outcome", id)
	}
	if fence && capability && a.GetFenceEvidence().GetLeaseId() == a.GetCapability().GetPublicationLeaseId() {
		c.fail("attempt %d's fence reuses its publication lease", id)
	}
	return succeeded
}

func (c *checker) intent(v *storage.IntentRecord) {
	switch {
	case after(v.GetCreatedAt(), v.GetAbsoluteDeadline()):
		c.fail("intent is created after its deadline")
	case v.GetExecutionMode() == storage.ExecutionMode_EXECUTION_MODE_PUBLICATION:
		if v.ReservationTicketId == nil {
			c.fail("publication intent has no reservation ticket")
		}
	case v.ReservationTicketId != nil || len(v.GetEffectiveWrites()) != 0 || len(v.GetOutputPrefixes()) != 1:
		c.fail("read-only intent has a reservation, effective writes or other than one output prefix")
	}
}

func (c *checker) generation(v *storage.GenerationRecord) {
	if v.GetGenesis() != nil && len(v.GetAssignments()) != 0 {
		c.fail("genesis generation has table assignments")
		return
	}
	if v.GetRecovery() != nil && v.GetRecovery().GetGeneration() == v.GetGeneration() {
		c.fail("generation %s recovers itself", v.GetGeneration())
		return
	}
	// Assignments are in table-name order, so two of one table need not be adjacent.
	tables := make(map[string]bool, len(v.GetAssignments()))
	for _, a := range v.GetAssignments() {
		if a.GetOwner().GetGeneration() != v.GetGeneration() {
			c.fail("generation %s assigns a table to an owner of another generation", v.GetGeneration())
			return
		}
		id := a.GetTable().GetTableUuid()
		if tables[id] {
			c.fail("generation %s assigns table %s more than once", v.GetGeneration(), id)
			return
		}
		tables[id] = true
	}
	digest, err := hashPreimage(c.ctx, kindMemberSet, &storage.MemberSetPreimage{FormatVersion: recordFormat, Members: v.GetMembers()})
	switch {
	case err != nil:
		c.fail("generation member set: %w", err)
	case digestText(digest) != v.GetMemberSetSha256():
		c.fail("generation member-set digest does not match its members")
	}
}

func (c *checker) registration(v *storage.Registration) {
	attempt := v.GetAttempt() != nil
	intent := attempt && v.GetAttempt().GetIntent() != nil
	switch kind := v.GetKind(); {
	case after(v.GetExpiresAt(), v.GetAbsoluteDeadline()):
		c.fail("registration expires after its hard deadline")
	case intent != (len(v.GetOutputPrefixes()) != 0):
		c.fail("registration protects output prefixes exactly when it has an intent")
	case kind == storage.RegistrationKind_REGISTRATION_KIND_WRITER && !intent:
		c.fail("writer registration has no intent")
	case kind == storage.RegistrationKind_REGISTRATION_KIND_READER && attempt && !intent:
		c.fail("durable reader registration has no intent")
	case kind == storage.RegistrationKind_REGISTRATION_KIND_RESULT && (!attempt || intent):
		c.fail("result registration needs an attempt without an intent")
	}
}

// fence checks that the fence's exact pointer bytes have its SHA-256 and decode as a valid current pointer, and that
// its ancestry starts at that pointer's snapshot and descends strictly by sequence.
func (c *checker) fence(v *storage.FenceEvidence) {
	if sum := sha256.Sum256(v.GetPointerBytes()); hex.EncodeToString(sum[:]) != v.GetPointerSha256() {
		c.fail("fence pointer bytes do not have its SHA-256")
		return
	}
	current := c.pointer("fence pointer", v.GetPointerBytes())
	if c.err != nil {
		return
	}
	if !proto.Equal(v.GetAncestry()[0], pointerRef(current)) {
		c.fail("fence ancestry does not start at the observed pointer's snapshot")
		return
	}
	for i := 1; i < len(v.GetAncestry()); i++ {
		if v.GetAncestry()[i-1].GetSequence() <= v.GetAncestry()[i].GetSequence() {
			c.fail("fence ancestry does not descend by sequence")
			return
		}
	}
}

// pointer strictly decodes data as a current pointer within c's record. Its encoding is charged to c's budget, as
// part of the record that holds it, before it is unmarshaled; the unmarshaled pointer is then walked and checked on
// a checker of its own, which validates what the scan cannot see without charging the pointer twice.
func (c *checker) pointer(what string, data []byte) *storage.CurrentRecord {
	if c.err != nil {
		return nil
	}
	current := &storage.CurrentRecord{}
	if c.scan(data, current.ProtoReflect().Descriptor(), 1, true, nil); c.err != nil {
		c.err = fmt.Errorf("%s: %w", what, c.err)
		return nil
	}
	if err := (proto.UnmarshalOptions{RecursionLimit: recordDepth}).Unmarshal(data, current); err != nil {
		c.fail("%s is not valid protobuf: %w", what, err)
		return nil
	}
	p := checker{parser: parser{budget: budget{ctx: c.ctx}}}
	if p.walk(current.ProtoReflect(), 1); p.err == nil {
		p.message(current.ProtoReflect(), 1)
	}
	if p.err != nil {
		c.fail("%s: %w", what, p.err)
		return nil
	}
	return current
}

// pointerRef is the reference to the snapshot that current points to; a genesis snapshot is at sequence zero.
func pointerRef(current *storage.CurrentRecord) *storage.SnapshotRef {
	if g := current.GetGenesis(); g != nil {
		return &storage.SnapshotRef{SnapshotId: g.GetSnapshotId(), Location: g.GetSnapshotLocation(), Sha256: g.GetSnapshotSha256()}
	}
	p := current.GetPublished()
	return &storage.SnapshotRef{
		SnapshotId: p.GetBody().GetSnapshotId(), Location: p.GetBody().GetSnapshotLocation(),
		Sha256: p.GetSnapshotSha256(), Sequence: p.GetBody().GetSequence(),
	}
}

// keySchema requires distinct Iceberg user field IDs of the scalar types an index key supports: a specified primitive
// other than floating point, a decimal of precision 1 through 38 with scale at most its precision, or a positive
// fixed byte width.
func (c *checker) keySchema(v *storage.KeySchema) {
	seen := make(map[int32]bool, len(v.GetFields()))
	for _, f := range v.GetFields() {
		id := f.GetFieldId()
		if !fieldid.User(id) || seen[id] {
			c.fail("index key field %d is outside the user range or repeats", id)
			return
		}
		seen[id] = true
		switch kind := f.GetType().GetKind().(type) {
		case *pb.DataType_Primitive:
			switch kind.Primitive {
			case pb.PrimitiveType_PRIMITIVE_TYPE_UNSPECIFIED, pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT32, pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64:
				c.fail("index key field %d has an unspecified or floating-point type", id)
			}
		case *pb.DataType_Decimal:
			if p, s := kind.Decimal.GetPrecision(), kind.Decimal.GetScale(); p < 1 || p > 38 || s > p {
				c.fail("index key field %d has an invalid decimal type", id)
			}
		case *pb.DataType_FixedBytes:
			if kind.FixedBytes == 0 {
				c.fail("index key field %d has a zero fixed byte width", id)
			}
		default:
			c.fail("index key field %d has no type or a compound type", id)
		}
		if c.err != nil {
			return
		}
	}
}

// definitionName stands in for the constraint name that a definition preimage omits, so the model validates the
// definition as it validates a constraint.
const definitionName = "definition"

func (c *checker) definition(v *storage.ConstraintDefinitionPreimage) {
	constraint := &pb.Constraint{
		Id: v.GetConstraintId(), Name: definitionName, Deferrable: v.GetDeferrable(),
		InitiallyDeferred: v.GetInitiallyDeferred(),
	}
	switch d := v.GetDefinition().(type) {
	case *storage.ConstraintDefinitionPreimage_NotNull:
		constraint.Definition = &pb.Constraint_NotNull{NotNull: d.NotNull}
	case *storage.ConstraintDefinitionPreimage_Check:
		constraint.Definition = &pb.Constraint_Check{Check: d.Check}
	case *storage.ConstraintDefinitionPreimage_Unique:
		constraint.Definition = &pb.Constraint_Unique{Unique: d.Unique}
	case *storage.ConstraintDefinitionPreimage_PrimaryKey:
		constraint.Definition = &pb.Constraint_PrimaryKey{PrimaryKey: d.PrimaryKey}
	case *storage.ConstraintDefinitionPreimage_ForeignKey:
		constraint.Definition = &pb.Constraint_ForeignKey{ForeignKey: d.ForeignKey}
	}
	if _, err := model.FreezeConstraint(c.ctx, constraint); err != nil {
		c.fail("constraint definition is invalid: %w", err)
	}
}

// standInDigest stands in for the proposal digest that a preimage's snapshot body cannot hold, so the snapshot codec
// validates the body as it validates a published snapshot record.
var standInDigest = strings.Repeat("0", hexDigest)

// preimage validates the snapshot body as the snapshot codec does and requires the pointer body to point to it.
func (c *checker) preimage(v *storage.ProposalPreimage) {
	body, pointer := v.GetSnapshot(), v.GetPointer()
	record := &storage.SnapshotRecord{FormatVersion: snapshotFormat, Snapshot: &storage.SnapshotRecord_Published{
		Published: &storage.PublishedSnapshot{Body: body, ProposalDigest: standInDigest},
	}}
	if _, err := parseRecord(c.ctx, record); err != nil {
		c.fail("proposal snapshot is invalid: %w", err)
		return
	}
	if pointer.GetSnapshotId() != body.GetSnapshotId() || pointer.GetSequence() != body.GetSequence() ||
		pointer.GetTransactionId() != body.GetTransactionId() || pointer.GetAttemptId() != body.GetAttemptId() ||
		pointer.GetRequestDigest() != body.GetRequestDigest() ||
		!proto.Equal(pointer.GetGenerationRecord(), body.GetGenerationRecord()) {
		c.fail("proposal pointer does not point to its snapshot")
	}
}

// proposal requires the record's digest to be its preimage's semantic digest, and its exact pointer bytes to be a
// published pointer to that preimage's body, snapshot hash and digest, for the record's transaction, attempt and
// request.
func (c *checker) proposal(v *storage.ProposalRecord) {
	preimage := v.GetPreimage()
	digest, err := hashPreimage(c.ctx, kindProposal, preimage)
	switch {
	case err != nil:
		c.fail("proposal preimage: %w", err)
		return
	case digestText(digest) != v.GetProposalDigest():
		c.fail("proposal digest is not its preimage's semantic digest")
		return
	}
	body := preimage.GetSnapshot()
	if body.GetTransactionId() != v.GetTransactionId() || body.GetAttemptId() != v.GetAttemptId() ||
		body.GetRequestDigest() != v.GetRequestDigest() {
		c.fail("proposal preimage is for another transaction, attempt or request")
		return
	}
	current := c.pointer("proposal pointer", v.GetPointerBytes())
	if c.err != nil {
		return
	}
	published := current.GetPublished()
	switch {
	case published == nil:
		c.fail("proposal pointer is not a published pointer")
	case !proto.Equal(published.GetBody(), preimage.GetPointer()):
		c.fail("proposal pointer body is not its preimage's")
	case published.GetSnapshotSha256() != v.GetSnapshotSha256() || published.GetProposalDigest() != v.GetProposalDigest():
		c.fail("proposal pointer names another snapshot hash or proposal digest")
	}
}

// hashPreimage returns H_sem(kind, m) for a preimage that is already validated and normalized.
func hashPreimage(ctx context.Context, kind semanticKind, m proto.Message) (model.Digest, error) {
	data, err := cpb1(ctx, m.ProtoReflect())
	if err != nil {
		return model.Digest{}, err
	}
	h := sha256.New()
	h.Write([]byte("iceflow/" + string(kind) + "/1"))
	h.Write([]byte{0})
	h.Write(data)
	return model.Digest(h.Sum(nil)), nil
}
