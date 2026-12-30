package catalog_test

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	pb "github.com/element-of-surprise/iceflow/proto"
)

// This file is a test-only reference gate for persisted format v1. It is not
// a production codec or validator. Passing it proves record structure and
// fixture bindings only, not Blob fencing, authority, leases, clocks or row
// validation.

// cpb1 returns the canonical protobuf v1 encoding of m. Callers normalize
// declared sets first; see semanticPayload.
func cpb1(m protoreflect.Message) ([]byte, error) {
	return appendCPB1(nil, m)
}

func appendCPB1(b []byte, m protoreflect.Message) ([]byte, error) {
	md := m.Descriptor()
	if len(m.GetUnknown()) != 0 {
		return nil, fmt.Errorf("%s: unknown fields are outside CPB1", md.FullName())
	}
	var err error
	m.Range(func(fd protoreflect.FieldDescriptor, _ protoreflect.Value) bool {
		if fd.IsExtension() {
			err = fmt.Errorf("%s: extensions are outside CPB1", fd.FullName())
		}
		return err == nil
	})
	if err != nil {
		return nil, err
	}
	fields := make([]protoreflect.FieldDescriptor, md.Fields().Len())
	for i := range fields {
		fields[i] = md.Fields().Get(i)
	}
	slices.SortFunc(fields, func(a, b protoreflect.FieldDescriptor) int { return int(a.Number()) - int(b.Number()) })
	for _, fd := range fields {
		switch {
		case fd.IsMap(), fd.Kind() == protoreflect.GroupKind, fd.Kind() == protoreflect.FloatKind, fd.Kind() == protoreflect.DoubleKind:
			return nil, fmt.Errorf("%s: %v fields are outside CPB1", fd.FullName(), fd.Kind())
		case fd.IsList():
			list := m.Get(fd).List()
			if list.Len() == 0 {
				continue
			}
			if fd.IsPacked() {
				var packed []byte
				for i := 0; i < list.Len(); i++ {
					if packed, err = appendScalar(packed, fd, list.Get(i)); err != nil {
						return nil, err
					}
				}
				b = protowire.AppendBytes(protowire.AppendTag(b, fd.Number(), protowire.BytesType), packed)
				continue
			}
			for i := 0; i < list.Len(); i++ {
				if b, err = appendField(b, fd, list.Get(i)); err != nil {
					return nil, err
				}
			}
		case m.Has(fd):
			// Has omits implicit defaults but keeps explicit presence and
			// empty present messages.
			if b, err = appendField(b, fd, m.Get(fd)); err != nil {
				return nil, err
			}
		}
	}
	return b, nil
}

func appendField(b []byte, fd protoreflect.FieldDescriptor, v protoreflect.Value) ([]byte, error) {
	switch fd.Kind() {
	case protoreflect.MessageKind:
		sub, err := appendCPB1(nil, v.Message())
		if err != nil {
			return nil, err
		}
		return protowire.AppendBytes(protowire.AppendTag(b, fd.Number(), protowire.BytesType), sub), nil
	case protoreflect.StringKind:
		if !utf8.ValidString(v.String()) {
			return nil, fmt.Errorf("%s: invalid UTF-8", fd.FullName())
		}
		return protowire.AppendString(protowire.AppendTag(b, fd.Number(), protowire.BytesType), v.String()), nil
	case protoreflect.BytesKind:
		return protowire.AppendBytes(protowire.AppendTag(b, fd.Number(), protowire.BytesType), v.Bytes()), nil
	}
	wire := protowire.VarintType
	switch fd.Kind() {
	case protoreflect.Fixed32Kind, protoreflect.Sfixed32Kind:
		wire = protowire.Fixed32Type
	case protoreflect.Fixed64Kind, protoreflect.Sfixed64Kind:
		wire = protowire.Fixed64Type
	}
	return appendScalar(protowire.AppendTag(b, fd.Number(), wire), fd, v)
}

func appendScalar(b []byte, fd protoreflect.FieldDescriptor, v protoreflect.Value) ([]byte, error) {
	switch fd.Kind() {
	case protoreflect.BoolKind:
		return protowire.AppendVarint(b, protowire.EncodeBool(v.Bool())), nil
	case protoreflect.EnumKind:
		if fd.Enum().Values().ByNumber(v.Enum()) == nil {
			return nil, fmt.Errorf("%s: unknown enum value %d", fd.FullName(), v.Enum())
		}
		return protowire.AppendVarint(b, uint64(int64(v.Enum()))), nil
	case protoreflect.Int32Kind, protoreflect.Int64Kind:
		return protowire.AppendVarint(b, uint64(v.Int())), nil
	case protoreflect.Uint32Kind, protoreflect.Uint64Kind:
		return protowire.AppendVarint(b, v.Uint()), nil
	case protoreflect.Sint32Kind, protoreflect.Sint64Kind:
		return protowire.AppendVarint(b, protowire.EncodeZigZag(v.Int())), nil
	case protoreflect.Fixed32Kind:
		return protowire.AppendFixed32(b, uint32(v.Uint())), nil
	case protoreflect.Sfixed32Kind:
		return protowire.AppendFixed32(b, uint32(v.Int())), nil
	case protoreflect.Fixed64Kind:
		return protowire.AppendFixed64(b, v.Uint()), nil
	case protoreflect.Sfixed64Kind:
		return protowire.AppendFixed64(b, uint64(v.Int())), nil
	}
	return nil, fmt.Errorf("%s: %v values are outside CPB1", fd.FullName(), fd.Kind())
}

// semanticKinds is the closed kind registry. authorization is the signing
// domain for AuthorizationBody, not a digest kind.
var semanticKinds = map[string]protoreflect.FullName{
	"transaction_identity":  "iceflow.storage.TransactionIdentityPreimage",
	"request":               "iceflow.storage.RequestPreimage",
	"catalog_proposal":      "iceflow.storage.ProposalPreimage",
	"member_set":            "iceflow.storage.MemberSetPreimage",
	"constraint_definition": "iceflow.storage.ConstraintDefinitionPreimage",
	"constraint_set":        "iceflow.storage.ConstraintSetPreimage",
	"constraint_graph":      "iceflow.storage.ConstraintGraphPreimage",
	"index_descriptors":     "iceflow.storage.IndexDescriptorsPreimage",
	"table_state":           "iceflow.storage.TableStatePreimage",
	"key_schema":            "iceflow.storage.KeySchemaPreimage",
	"authorization":         "iceflow.storage.AuthorizationBody",
}

// semanticPayload returns ASCII "iceflow/<kind>/1", one NUL byte and the CPB1
// encoding of m after declared sets are normalized.
func semanticPayload(kind string, m proto.Message) ([]byte, error) {
	name, ok := semanticKinds[kind]
	if got := m.ProtoReflect().Descriptor().FullName(); !ok || got != name {
		return nil, fmt.Errorf("semantic kind %q does not accept %s", kind, got)
	}
	normalized := proto.Clone(m).ProtoReflect()
	if err := walkSets(normalized, true); err != nil {
		return nil, err
	}
	if err := checkFixtureMessage(normalized.Interface()); err != nil {
		return nil, err
	}
	encoded, err := cpb1(normalized)
	if err != nil {
		return nil, err
	}
	return append(append([]byte("iceflow/"+kind+"/1"), 0), encoded...), nil
}

// hsem returns H_sem(kind, m) as lowercase hexadecimal.
func hsem(kind string, m proto.Message) (string, error) {
	if kind == "authorization" {
		return "", fmt.Errorf("authorization is a signing domain, not a digest kind")
	}
	payload, err := semanticPayload(kind, m)
	if err != nil {
		return "", err
	}
	return sha(payload), nil
}

func sha(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// setKey returns a set element's key components, compared bytewise in order.
type setKey func(protoreflect.Value) []string

// keyOf builds a key from dotted field paths; "" names a scalar element.
func keyOf(paths ...string) setKey {
	return func(v protoreflect.Value) []string {
		key := make([]string, len(paths))
		for i, path := range paths {
			if path == "" {
				key[i] = v.String()
				continue
			}
			m := v.Message()
			names := strings.Split(path, ".")
			for _, name := range names[:len(names)-1] {
				m = m.Get(m.Descriptor().Fields().ByName(protoreflect.Name(name))).Message()
			}
			switch x := m.Get(m.Descriptor().Fields().ByName(protoreflect.Name(names[len(names)-1]))).Interface().(type) {
			case string:
				key[i] = x
			case uint64:
				key[i] = string(binary.BigEndian.AppendUint64(nil, x))
			default:
				panic(fmt.Sprintf("unsupported set key %s", path))
			}
		}
		return key
	}
}

// setKeys declares every set field and its key. Unlisted repeated fields are
// ordered lists.
var setKeys = map[protoreflect.FullName]setKey{
	"iceflow.storage.CatalogTable.acl":                     keyOf("principal.provider", "principal.tenant_id", "principal.subject_id"),
	"iceflow.storage.CatalogTable.restore_grants":          keyOf("provider", "tenant_id", "subject_id"),
	"iceflow.storage.CatalogTable.reference_grants":        keyOf("provider", "tenant_id", "subject_id"),
	"iceflow.storage.CatalogTable.constraints":             keyOf("id"),
	"iceflow.storage.CatalogTable.constraint_indexes":      keyOf("constraint_id"),
	"iceflow.storage.SnapshotBody.namespace_create_grants": keyOf("namespace", "principal.provider", "principal.tenant_id", "principal.subject_id"),
	"iceflow.storage.SnapshotBody.tables":                  keyOf("table.namespace", "table.name"),
	"iceflow.storage.IntentRecord.effective_reads":         keyOf("table_uuid"),
	"iceflow.storage.IntentRecord.effective_writes":        keyOf("table_uuid"),
	"iceflow.storage.IntentRecord.definition_digests":      keyOf("table_uuid"),
	"iceflow.storage.IntentRecord.output_prefixes":         keyOf(""),
	"iceflow.storage.InventoryRecord.objects":              keyOf("location"),
	"iceflow.storage.ValidationRecord.effective_reads":     keyOf("table_uuid"),
	"iceflow.storage.ValidationRecord.effective_writes":    keyOf("table_uuid"),
	"iceflow.storage.ValidationRecord.validated_tables":    keyOf("table_uuid"),
	"iceflow.storage.Registration.output_prefixes":         keyOf(""),
	"iceflow.storage.LifetimesRecord.registrations":        keyOf("id", "incarnation"),
	"iceflow.storage.LifetimesRecord.sweeps":               keyOf("plan_location"),
	"iceflow.storage.RootsRecord.snapshots":                keyOf("snapshot_id"),
	"iceflow.storage.RootsRecord.objects":                  keyOf("location"),
	"iceflow.storage.RootsRecord.output_prefixes":          keyOf(""),
	"iceflow.storage.GenerationRecord.members":             keyOf("replica_id"),
	"iceflow.storage.GenerationRecord.assignments":         keyOf("table.table.namespace", "table.table.name"),
	"iceflow.storage.CandidatesRecord.candidates":          keyOf("object.location"),
	"iceflow.storage.MemberSetPreimage.members":            keyOf("replica_id"),
	"iceflow.storage.ConstraintSetPreimage.constraints":    keyOf("constraint_id"),
	"iceflow.storage.ConstraintGraphPreimage.tables":       keyOf("table_uuid"),
	"iceflow.storage.IndexDescriptorsPreimage.indexes":     keyOf("constraint_id"),
	"iceflow.storage.TableStatePreimage.tables":            keyOf("table_uuid"),
	"iceflow.storage.FixtureManifest.entries":              keyOf("file"),
}

// walkSets checks that every declared set is strictly increasing by key. With
// normalize it first sorts each set; duplicate keys are always rejected.
func walkSets(m protoreflect.Message, normalize bool) error {
	var fields []protoreflect.FieldDescriptor
	m.Range(func(fd protoreflect.FieldDescriptor, _ protoreflect.Value) bool {
		fields = append(fields, fd)
		return true
	})
	for _, fd := range fields {
		switch {
		case fd.IsMap():
			return fmt.Errorf("%s: maps are not allowed", fd.FullName())
		case fd.IsList():
			list := m.Get(fd).List()
			if normalize {
				list = m.Mutable(fd).List()
			}
			for i := 0; fd.Message() != nil && i < list.Len(); i++ {
				if err := walkSets(list.Get(i).Message(), normalize); err != nil {
					return err
				}
			}
			if key, ok := setKeys[fd.FullName()]; ok {
				if err := orderSet(fd, list, key, normalize); err != nil {
					return err
				}
			}
		case fd.Message() != nil:
			if err := walkSets(m.Get(fd).Message(), normalize); err != nil {
				return err
			}
		}
	}
	return nil
}

func orderSet(fd protoreflect.FieldDescriptor, list protoreflect.List, key setKey, normalize bool) error {
	values := make([]protoreflect.Value, list.Len())
	for i := range values {
		values[i] = list.Get(i)
	}
	compare := func(a, b protoreflect.Value) int { return slices.Compare(key(a), key(b)) }
	if normalize {
		slices.SortStableFunc(values, compare)
		for i, v := range values {
			list.Set(i, v)
		}
	}
	for i := 1; i < len(values); i++ {
		switch c := compare(values[i-1], values[i]); {
		case c == 0:
			return fmt.Errorf("%s: duplicate set key %q", fd.FullName(), key(values[i]))
		case c > 0:
			return fmt.Errorf("%s: set is not in increasing key order", fd.FullName())
		}
	}
	return nil
}

// walk visits m and every populated nested message.
func walk(m protoreflect.Message, visit func(protoreflect.Message) error) error {
	if err := visit(m); err != nil {
		return err
	}
	var err error
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		switch {
		case fd.IsMap():
			err = fmt.Errorf("%s: maps are not allowed", fd.FullName())
		case fd.IsList() && fd.Message() != nil:
			for i := 0; i < v.List().Len() && err == nil; i++ {
				err = walk(v.List().Get(i).Message(), visit)
			}
		case !fd.IsList() && fd.Message() != nil:
			err = walk(v.Message(), visit)
		}
		return err == nil
	})
	return err
}

// decodeStrict decodes data and rejects unknown fields and unknown enum
// values at every depth. Invalid UTF-8 is rejected by proto3 decoding.
func decodeStrict(data []byte, m proto.Message) error {
	if err := proto.Unmarshal(data, m); err != nil {
		return err
	}
	return walk(m.ProtoReflect(), func(m protoreflect.Message) error {
		if len(m.GetUnknown()) != 0 {
			return fmt.Errorf("%s: unknown fields", m.Descriptor().FullName())
		}
		var err error
		m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
			if fd.Kind() != protoreflect.EnumKind {
				return true
			}
			values := []protoreflect.Value{v}
			if fd.IsList() {
				values = values[:0]
				for i := 0; i < v.List().Len(); i++ {
					values = append(values, v.List().Get(i))
				}
			}
			for _, x := range values {
				if fd.Enum().Values().ByNumber(x.Enum()) == nil {
					err = fmt.Errorf("%s: unknown enum value %d", fd.FullName(), x.Enum())
				}
			}
			return err == nil
		})
		return err
	})
}

// checkVersions requires format_version 1 wherever it is declared.
func checkVersions(m protoreflect.Message) error {
	return walk(m, func(m protoreflect.Message) error {
		if fd := m.Descriptor().Fields().ByName("format_version"); fd != nil && m.Get(fd).Uint() != 1 {
			return fmt.Errorf("%s: format_version %d is not 1", m.Descriptor().FullName(), m.Get(fd).Uint())
		}
		return nil
	})
}

// optionalFields may be absent or zero. Every other singular storage field
// is required; validateRecord checks conditional presence.
var optionalFields = map[protoreflect.FullName]bool{
	"iceflow.storage.SnapshotRef.sequence":                            true,
	"iceflow.storage.Scope.prefix":                                    true,
	"iceflow.storage.Object.byte_length":                              true,
	"iceflow.storage.AttemptStatus.may_publish":                       true,
	"iceflow.storage.AttemptStatus.execution":                         true,
	"iceflow.storage.AttemptStatus.capability":                        true,
	"iceflow.storage.AttemptStatus.result":                            true,
	"iceflow.storage.AttemptStatus.commit_ack":                        true,
	"iceflow.storage.AttemptStatus.fence_evidence":                    true,
	"iceflow.storage.AttemptStatus.reason":                            true,
	"iceflow.storage.AttemptStatus.read_completion":                   true,
	"iceflow.storage.AttemptStatus.read_stop":                         true,
	"iceflow.storage.StatusRecord.revision":                           true,
	"iceflow.storage.LifetimesRecord.revision":                        true,
	"iceflow.storage.LifetimesRecord.reservation":                     true,
	"iceflow.storage.Registration.attempt":                            true,
	"iceflow.storage.RegistrationAttempt.intent":                      true,
	"iceflow.storage.ReadCompletion.registry_revision":                true,
	"iceflow.storage.ReadStop.registry_revision":                      true,
	"iceflow.storage.SweepRecord.freeze_sequence":                     true,
	"iceflow.storage.SweepRecord.registry_revision":                   true,
	"iceflow.storage.ValidatedTable.before":                           true,
	"iceflow.storage.ValidatedTable.after":                            true,
	"iceflow.storage.KeyField.required":                               true,
	"iceflow.storage.ConstraintDefinitionPreimage.deferrable":         true,
	"iceflow.storage.ConstraintDefinitionPreimage.initially_deferred": true,
	"iceflow.storage.RequestPreimage.normalized_request":              true,
	"iceflow.storage.FixtureEntry.note":                               true,
	// Semantic preimage fixtures have no Blob location.
	"iceflow.storage.FixtureEntry.location": true,
}

var nonemptyLists = map[protoreflect.FullName]bool{
	"iceflow.storage.FenceEvidence.ancestry":       true,
	"iceflow.storage.IntentRecord.output_prefixes": true,
	"iceflow.storage.GenerationRecord.members":     true,
	"iceflow.storage.MemberSetPreimage.members":    true,
	"iceflow.storage.KeySchema.fields":             true,
}

// publicRequired lists the required fields of reused public messages.
var publicRequired = map[protoreflect.FullName]bool{
	"iceflow.TableIdentifier.namespace":                 true,
	"iceflow.TableIdentifier.name":                      true,
	"iceflow.Principal.provider":                        true,
	"iceflow.Principal.tenant_id":                       true,
	"iceflow.Principal.subject_id":                      true,
	"iceflow.Grant.principal":                           true,
	"iceflow.Grant.permission":                          true,
	"iceflow.Owner.node_id":                             true,
	"iceflow.Owner.process_incarnation":                 true,
	"iceflow.Owner.replica_id":                          true,
	"iceflow.Owner.endpoint":                            true,
	"iceflow.Owner.generation":                          true,
	"iceflow.Constraint.id":                             true,
	"iceflow.Constraint.name":                           true,
	"iceflow.Scalar.type":                               true,
	"iceflow.ResultColumn.type":                         true,
	"iceflow.Batch.schema":                              true,
	"iceflow.ErrorDetail.category":                      true,
	"iceflow.ErrorDetail.kind":                          true,
	"iceflow.ForeignKeyConstraint.parent_table_uuid":    true,
	"iceflow.ForeignKeyConstraint.parent_constraint_id": true,
	"iceflow.ForeignKeyConstraint.on_delete":            true,
	"iceflow.ForeignKeyConstraint.on_update":            true,
	"iceflow.CheckConstraint.predicate":                 true,
}

// checkPresence enforces required fields, nonempty lists and one variant of
// every real oneof.
func checkPresence(m protoreflect.Message) error {
	return walk(m, func(m protoreflect.Message) error {
		md := m.Descriptor()
		owned := md.ParentFile().Package() == "iceflow.storage"
		for i := 0; i < md.Fields().Len(); i++ {
			fd := md.Fields().Get(i)
			switch name := fd.FullName(); {
			case fd.IsList():
				if nonemptyLists[name] && m.Get(fd).List().Len() == 0 {
					return fmt.Errorf("%s: must not be empty", name)
				}
			case fd.ContainingOneof() != nil, m.Has(fd), optionalFields[name]:
			case owned || publicRequired[name]:
				return fmt.Errorf("%s: required field is unset", name)
			}
		}
		for i := 0; i < md.Oneofs().Len(); i++ {
			od := md.Oneofs().Get(i)
			if !od.IsSynthetic() && m.WhichOneof(od) == nil && !optionalFields[od.FullName()] {
				return fmt.Errorf("%s: no variant is set", od.FullName())
			}
		}
		return nil
	})
}

var (
	uuidText        = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)
	hexText         = regexp.MustCompile(`^[0-9a-f]{64}$`)
	accountText     = regexp.MustCompile(`^[a-z0-9]{3,24}$`)
	containerText   = regexp.MustCompile(`^[a-z0-9]+(-[a-z0-9]+)*$`)
	requestKindText = regexp.MustCompile(`^(/iceflow(\.[A-Za-z_][A-Za-z0-9_]*)+/[A-Za-z_][A-Za-z0-9_]*|iceflow\.internal\.v1\.[A-Za-z_][A-Za-z0-9_]*)$`)
	minTime         = time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC).Unix()
	maxTime         = time.Date(9999, 12, 31, 23, 59, 59, 0, time.UTC).Unix()
)

// checkText applies canonical text forms by field name and bounds every
// timestamp to UTC years 0001 through 9999.
func checkText(m protoreflect.Message) error {
	return walk(m, func(m protoreflect.Message) error {
		md := m.Descriptor()
		if md.FullName() == "google.protobuf.Timestamp" {
			sec, nanos := m.Get(md.Fields().ByName("seconds")).Int(), m.Get(md.Fields().ByName("nanos")).Int()
			if nanos < 0 || nanos > 999_999_999 || sec < minTime || sec > maxTime {
				return fmt.Errorf("timestamp %d.%09d is outside years 0001 through 9999", sec, nanos)
			}
			return nil
		}
		if md.ParentFile().Package() != "iceflow.storage" {
			switch v := m.Interface().(type) {
			case *pb.TableIdentifier:
				if err := checkIdentifier(v.Namespace); err != nil {
					return err
				}
				return checkIdentifier(v.Name)
			case *pb.Principal:
				if v.Provider != "entra" {
					return nil
				}
				if err := checkTextField("tenant_id", v.TenantId); err != nil {
					return err
				}
				return checkTextField("subject_id", v.SubjectId)
			case *pb.Owner, *pb.Constraint, *pb.ForeignKeyConstraint, *pb.ErrorDetail:
				// These stored public messages also carry canonical identity fields.
			default:
				return nil
			}
		}
		var err error
		m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
			if fd.Kind() != protoreflect.StringKind {
				return true
			}
			values := []string{v.String()}
			if fd.IsList() {
				values = values[:0]
				for i := 0; i < v.List().Len(); i++ {
					values = append(values, v.List().Get(i).String())
				}
			}
			for _, s := range values {
				if err = checkTextField(string(fd.Name()), s); err != nil {
					err = fmt.Errorf("%s: %w", fd.FullName(), err)
					return false
				}
			}
			return true
		})
		return err
	})
}

func checkTextField(name, s string) error {
	switch {
	case name == "request_kind":
		if !requestKindText.MatchString(s) {
			return fmt.Errorf("%q is not a fully qualified request kind", s)
		}
	case name == "namespace":
		return checkIdentifier(s)
	case name == "transaction_id" || strings.HasSuffix(name, "sha256") || strings.HasSuffix(name, "digest"):
		if !hexText.MatchString(s) {
			return fmt.Errorf("%q is not lowercase SHA-256 hex", s)
		}
	case name == "id" || strings.HasSuffix(name, "_uuid") || name == "generation" || strings.HasSuffix(name, "_generation") ||
		strings.HasSuffix(name, "incarnation") || (strings.HasSuffix(name, "_id") && name != "node_id"):
		if !uuidText.MatchString(s) || s == "00000000-0000-0000-0000-000000000000" {
			return fmt.Errorf("%q is not a canonical non-nil UUID", s)
		}
	case name == "location" || strings.HasSuffix(name, "_location"):
		u, err := url.Parse(s)
		if err != nil || u.Scheme != "az" || u.User != nil || u.Opaque != "" ||
			u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || strings.Contains(s, "#") ||
			!validContainer(u.Host) || !strings.HasPrefix(u.Path, "/") {
			return fmt.Errorf("%q is not a canonical object location", s)
		}
		object := strings.TrimPrefix(u.Path, "/")
		if object == "" || strings.HasPrefix(object, "/") || strings.HasSuffix(object, "/") ||
			!utf8.ValidString(object) || canonicalLocation(u.Host, object) != s {
			return fmt.Errorf("%q is not a canonical object location", s)
		}
	case name == "output_prefixes":
		if s == "" || strings.HasPrefix(s, "/") || !strings.HasSuffix(s, "/") || strings.HasSuffix(s, "//") {
			return fmt.Errorf("%q is not a canonical blob prefix", s)
		}
	case name == "account":
		if !accountText.MatchString(s) {
			return fmt.Errorf("%q is not a storage account name", s)
		}
	case name == "container":
		if !validContainer(s) {
			return fmt.Errorf("%q is not a container name", s)
		}
	case name == "prefix":
		if strings.HasPrefix(s, "/") || strings.HasSuffix(s, "/") {
			return fmt.Errorf("%q has a leading or trailing slash", s)
		}
	}
	return nil
}

func checkIdentifier(s string) error {
	if s == "" || !utf8.ValidString(s) || strings.Contains(s, "/") || strings.ContainsFunc(s, unicode.IsControl) {
		return fmt.Errorf("%q is not a namespace/table identifier", s)
	}
	return nil
}

func validContainer(s string) bool {
	return s == "$root" || s == "$web" || (len(s) >= 3 && len(s) <= 63 && containerText.MatchString(s))
}

func canonicalLocation(container, object string) string {
	const digits = "0123456789ABCDEF"
	segments := strings.Split(object, "/")
	for i, segment := range segments {
		if segment == "." || segment == ".." {
			segments[i] = strings.Repeat("%2E", len(segment))
			continue
		}
		var encoded strings.Builder
		for _, b := range []byte(segment) {
			if b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z' || b >= '0' && b <= '9' ||
				b == '-' || b == '.' || b == '_' || b == '~' {
				encoded.WriteByte(b)
			} else {
				encoded.WriteByte('%')
				encoded.WriteByte(digits[b>>4])
				encoded.WriteByte(digits[b&15])
			}
		}
		segments[i] = encoded.String()
	}
	return "az://" + container + "/" + strings.Join(segments, "/")
}
