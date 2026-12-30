package catalog

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/values/immutable"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// semanticKind names a preimage of DESIGN's closed semantic-hash registry. Its digest is
// H(ASCII("iceflow/" + kind + "/1") || 0x00 || CPB1(preimage)).
type semanticKind string

const (
	kindTransactionIdentity  semanticKind = "transaction_identity"
	kindRequest              semanticKind = "request"
	kindProposal             semanticKind = "catalog_proposal"
	kindMemberSet            semanticKind = "member_set"
	kindConstraintDefinition semanticKind = "constraint_definition"
	kindConstraintSet        semanticKind = "constraint_set"
	kindConstraintGraph      semanticKind = "constraint_graph"
	kindIndexDescriptors     semanticKind = "index_descriptors"
	kindTableState           semanticKind = "table_state"
	kindKeySchema            semanticKind = "key_schema"
)

// semanticKinds is the closed registry of each kind's preimage message.
var semanticKinds = map[semanticKind]protoreflect.FullName{
	kindTransactionIdentity:  "iceflow.storage.TransactionIdentityPreimage",
	kindRequest:              "iceflow.storage.RequestPreimage",
	kindProposal:             "iceflow.storage.ProposalPreimage",
	kindMemberSet:            "iceflow.storage.MemberSetPreimage",
	kindConstraintDefinition: "iceflow.storage.ConstraintDefinitionPreimage",
	kindConstraintSet:        "iceflow.storage.ConstraintSetPreimage",
	kindConstraintGraph:      "iceflow.storage.ConstraintGraphPreimage",
	kindIndexDescriptors:     "iceflow.storage.IndexDescriptorsPreimage",
	kindTableState:           "iceflow.storage.TableStatePreimage",
	kindKeySchema:            "iceflow.storage.KeySchemaPreimage",
}

// authorizationDomain prefixes the CPB1 bytes of an AuthorizationBody in the payload its detached JWS signs.
const authorizationDomain = "iceflow/authorization/1"

// semanticDigest returns H_sem(kind, m). m must be kind's preimage. It is charged against the codec's ceilings and
// validated as strictly as a stored record, except that its declared sets may come in any order: they are normalized
// in a copy, never in m, and a duplicate key is rejected rather than merged. Ordered lists keep their order. The
// failure is unclassified; cancellation wraps the context's error.
func semanticDigest(ctx context.Context, kind semanticKind, m proto.Message) (model.Digest, error) {
	if err := ctx.Err(); err != nil {
		return model.Digest{}, err
	}
	name, ok := semanticKinds[kind]
	if !ok {
		return model.Digest{}, fmt.Errorf("semantic kind %q is not registered", kind)
	}
	if m == nil || m.ProtoReflect().Descriptor().FullName() != name {
		return model.Digest{}, fmt.Errorf("semantic kind %q requires %s", kind, name)
	}
	c := checker{parser: parser{budget: budget{ctx: ctx}}}
	if c.sized(m); c.err != nil {
		return model.Digest{}, c.err
	}
	if !normalized(m) {
		m = proto.Clone(m)
		normalize(m)
	}
	if c.message(m.ProtoReflect(), 1); c.err != nil {
		return model.Digest{}, c.err
	}
	return hashPreimage(ctx, kind, m)
}

// authorizationPayload returns the bytes a detached JWS over body signs: ASCII("iceflow/authorization/1") || 0x00 ||
// CPB1(body). body is validated as strictly as a stored one first.
func authorizationPayload(ctx context.Context, body *storage.AuthorizationBody) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c := checker{parser: parser{budget: budget{ctx: ctx}}}
	if c.sized(body); c.err == nil {
		c.message(body.ProtoReflect(), 1)
	}
	if c.err != nil {
		return nil, c.err
	}
	data, err := cpb1(ctx, body.ProtoReflect())
	if err != nil {
		return nil, err
	}
	return append(append([]byte(authorizationDomain), 0), data...), nil
}

// normalized reports whether every declared set of the preimage m is already in its key order, so m can be hashed
// as is. A set with a duplicate key is not normalized; validation rejects it after sorting.
func normalized(m proto.Message) bool {
	switch v := m.(type) {
	case *storage.MemberSetPreimage:
		return increasing(v.GetMembers(), compareMembers)
	case *storage.ConstraintSetPreimage:
		return increasing(v.GetConstraints(), compareConstraintDigests)
	case *storage.ConstraintGraphPreimage:
		return increasing(v.GetTables(), byTableUUID[*storage.TableConstraintSet])
	case *storage.IndexDescriptorsPreimage:
		return increasing(v.GetIndexes(), compareIndexes)
	case *storage.TableStatePreimage:
		return increasing(v.GetTables(), byTableUUID[*storage.TableState])
	case *storage.ProposalPreimage:
		return normalizedBody(v.GetSnapshot())
	}
	return true
}

func normalizedBody(b *storage.SnapshotBody) bool {
	if !increasing(b.GetNamespaceCreateGrants(), compareNamespaceGrants) || !increasing(b.GetTables(), compareTables) {
		return false
	}
	for _, t := range b.GetTables() {
		if !increasing(t.GetAcl(), compareGrants) || !increasing(t.GetRestoreGrants(), comparePrincipals) ||
			!increasing(t.GetReferenceGrants(), comparePrincipals) || !increasing(t.GetConstraints(), compareConstraints) ||
			!increasing(t.GetConstraintIndexes(), compareIndexes) {
			return false
		}
	}
	return true
}

// normalize sorts every declared set of the preimage m, which the caller owns, by its key.
func normalize(m proto.Message) {
	switch v := m.(type) {
	case *storage.MemberSetPreimage:
		slices.SortFunc(v.Members, compareMembers)
	case *storage.ConstraintSetPreimage:
		slices.SortFunc(v.Constraints, compareConstraintDigests)
	case *storage.ConstraintGraphPreimage:
		slices.SortFunc(v.Tables, byTableUUID[*storage.TableConstraintSet])
	case *storage.IndexDescriptorsPreimage:
		slices.SortFunc(v.Indexes, compareIndexes)
	case *storage.TableStatePreimage:
		slices.SortFunc(v.Tables, byTableUUID[*storage.TableState])
	case *storage.ProposalPreimage:
		b := v.GetSnapshot()
		if b == nil {
			return
		}
		slices.SortFunc(b.NamespaceCreateGrants, compareNamespaceGrants)
		slices.SortFunc(b.Tables, compareTables)
		for _, t := range b.Tables {
			slices.SortFunc(t.Acl, compareGrants)
			slices.SortFunc(t.RestoreGrants, comparePrincipals)
			slices.SortFunc(t.ReferenceGrants, comparePrincipals)
			slices.SortFunc(t.Constraints, compareConstraints)
			slices.SortFunc(t.ConstraintIndexes, compareIndexes)
		}
	}
}

func compareMembers(a, b *storage.Member) int { return cmp.Compare(a.GetReplicaId(), b.GetReplicaId()) }

func compareConstraintDigests(a, b *storage.ConstraintDigest) int {
	return strings.Compare(a.GetConstraintId(), b.GetConstraintId())
}

func byTableUUID[T interface{ GetTableUuid() string }](a, b T) int {
	return strings.Compare(a.GetTableUuid(), b.GetTableUuid())
}

// cpb1 returns the CPB1 encoding of m: its known populated fields in increasing field-number order, packed lists as
// one segment, implicit scalars only when not default, explicitly present fields even when zero, and present empty
// messages as a tag and zero length. Maps, groups, extensions, unknown fields, floating-point fields, unknown enum
// numbers, invalid UTF-8 and nesting deeper than recordDepth are rejected. The caller validates m's domain rules
// first. The encoding is sized in one pass and written in a second, so it is allocated once and at most
// maxRecordBytes long; both passes check ctx.
func cpb1(ctx context.Context, m protoreflect.Message) ([]byte, error) {
	e := encoder{ctx: ctx}
	size := e.size(m, 1)
	if e.err == nil {
		e.check()
	}
	if e.err != nil {
		return nil, e.err
	}
	e.out = make([]byte, 0, size)
	e.next = 0
	e.write(m)
	if e.err == nil {
		e.check()
	}
	if e.err != nil {
		return nil, e.err
	}
	if len(e.out) != size {
		return nil, errors.New("CPB1 encoding changed size while it was written")
	}
	return e.out, nil
}

// encoder holds the state of cpb1's two passes. sizes holds each message's encoded length, in the order both passes
// visit messages.
type encoder struct {
	ctx   context.Context
	err   error
	work  int
	sizes []int
	next  int
	out   []byte
}

func (e *encoder) fail(format string, args ...any) {
	if e.err == nil {
		e.err = fmt.Errorf(format, args...)
	}
}

func (e *encoder) check() {
	if e.err == nil {
		e.err = e.ctx.Err()
	}
}

func (e *encoder) step(n int) {
	before := e.work / cancelEvery
	if e.work += n; e.work/cancelEvery != before {
		e.check()
	}
}

// numbered caches each message's fields in increasing number order, which need not be their declaration order. It is
// keyed by the descriptor itself: distinct descriptors may share a full name, and a field belongs only to its own.
// Descriptors are immutable, so every caller shares an entry read-only.
var numbered sync.ShardedMap[protoreflect.MessageDescriptor, immutable.Slice[protoreflect.FieldDescriptor]]

// fields returns md's fields in increasing number order.
func fields(md protoreflect.MessageDescriptor) immutable.Slice[protoreflect.FieldDescriptor] {
	if fds, ok := numbered.Get(md); ok {
		return fds
	}
	fds := make([]protoreflect.FieldDescriptor, md.Fields().Len())
	for i := range fds {
		fds[i] = md.Fields().Get(i)
	}
	slices.SortFunc(fds, func(a, b protoreflect.FieldDescriptor) int { return cmp.Compare(a.Number(), b.Number()) })
	sorted := immutable.NewSlice(fds)
	numbered.Set(md, sorted)
	return sorted
}

// size validates m and returns its encoded length, recording the length of every message it visits.
func (e *encoder) size(m protoreflect.Message, depth int) int {
	switch {
	case e.err != nil:
		return 0
	case !m.IsValid():
		e.fail("CPB1 message is unset")
		return 0
	case depth > recordDepth:
		e.fail("CPB1 message nests more than %d messages", recordDepth)
		return 0
	case len(m.GetUnknown()) != 0:
		e.fail("%s has unknown fields", m.Descriptor().FullName())
		return 0
	case len(e.sizes) >= maxMessages:
		e.fail("CPB1 message holds more than %d messages", maxMessages)
		return 0
	}
	slot := len(e.sizes)
	e.sizes = append(e.sizes, 0)
	m.Range(func(fd protoreflect.FieldDescriptor, _ protoreflect.Value) bool {
		if fd.IsExtension() {
			e.fail("%s has an extension", m.Descriptor().FullName())
		}
		return e.err == nil
	})
	total := 0
	fds := fields(m.Descriptor())
	for i := range fds.Len() {
		fd := fds.Get(i)
		if e.err != nil || !m.Has(fd) {
			continue
		}
		switch {
		case fd.IsMap() || fd.Kind() == protoreflect.GroupKind:
			e.fail("%s is a map or group field, which CPB1 does not encode", fd.FullName())
			continue
		case fd.Kind() == protoreflect.FloatKind || fd.Kind() == protoreflect.DoubleKind:
			e.fail("%s is a floating-point field, which CPB1 does not encode", fd.FullName())
			continue
		}
		v := m.Get(fd)
		tag := protowire.SizeTag(fd.Number())
		switch {
		case !fd.IsList():
			total += tag + e.valueSize(fd, v, depth)
		case fd.IsPacked():
			list, n := v.List(), 0
			for i := 0; i < list.Len() && e.err == nil; i++ {
				n += e.valueSize(fd, list.Get(i), depth)
			}
			total += tag + protowire.SizeBytes(n)
		default:
			list := v.List()
			for i := 0; i < list.Len() && e.err == nil; i++ {
				total += tag + e.valueSize(fd, list.Get(i), depth)
			}
		}
		if total > maxRecordBytes {
			e.fail("CPB1 encoding is more than %d bytes", maxRecordBytes)
		}
	}
	e.sizes[slot] = total
	return total
}

// valueSize validates one value and returns its encoded length without its tag.
func (e *encoder) valueSize(fd protoreflect.FieldDescriptor, v protoreflect.Value, depth int) int {
	e.step(1)
	switch fd.Kind() {
	case protoreflect.MessageKind:
		return protowire.SizeBytes(e.size(v.Message(), depth+1))
	case protoreflect.StringKind:
		if !utf8.ValidString(v.String()) {
			e.fail("%s is not valid UTF-8", fd.FullName())
		}
		e.step(len(v.String()))
		return protowire.SizeBytes(len(v.String()))
	case protoreflect.BytesKind:
		e.step(len(v.Bytes()))
		return protowire.SizeBytes(len(v.Bytes()))
	case protoreflect.EnumKind:
		if fd.Enum().Values().ByNumber(v.Enum()) == nil {
			e.fail("%s has an unknown enum number", fd.FullName())
		}
		return protowire.SizeVarint(uint64(v.Enum()))
	case protoreflect.BoolKind:
		return 1
	case protoreflect.Int32Kind, protoreflect.Int64Kind:
		return protowire.SizeVarint(uint64(v.Int()))
	case protoreflect.Uint32Kind, protoreflect.Uint64Kind:
		return protowire.SizeVarint(v.Uint())
	case protoreflect.Sint32Kind, protoreflect.Sint64Kind:
		return protowire.SizeVarint(protowire.EncodeZigZag(v.Int()))
	case protoreflect.Fixed32Kind, protoreflect.Sfixed32Kind:
		return protowire.SizeFixed32()
	case protoreflect.Fixed64Kind, protoreflect.Sfixed64Kind:
		return protowire.SizeFixed64()
	}
	e.fail("%s has a kind CPB1 does not encode", fd.FullName())
	return 0
}

// write appends m, whose sizes the first pass recorded.
func (e *encoder) write(m protoreflect.Message) {
	if e.err != nil {
		return
	}
	e.next++
	fds := fields(m.Descriptor())
	for i := range fds.Len() {
		fd := fds.Get(i)
		if e.err != nil || !m.Has(fd) {
			continue
		}
		v := m.Get(fd)
		switch {
		case !fd.IsList():
			e.out = protowire.AppendTag(e.out, fd.Number(), wireType(fd.Kind()))
			e.value(fd, v)
		case fd.IsPacked():
			list, n := v.List(), 0
			for i := 0; i < list.Len(); i++ {
				n += e.scalarSize(fd, list.Get(i))
			}
			e.out = protowire.AppendTag(e.out, fd.Number(), protowire.BytesType)
			e.out = protowire.AppendVarint(e.out, uint64(n))
			for i := 0; i < list.Len() && e.err == nil; i++ {
				e.value(fd, list.Get(i))
			}
		default:
			list := v.List()
			for i := 0; i < list.Len() && e.err == nil; i++ {
				e.out = protowire.AppendTag(e.out, fd.Number(), wireType(fd.Kind()))
				e.value(fd, list.Get(i))
			}
		}
	}
}

// scalarSize is the encoded length of a number within a packed run.
func (e *encoder) scalarSize(fd protoreflect.FieldDescriptor, v protoreflect.Value) int {
	switch fd.Kind() {
	case protoreflect.EnumKind:
		return protowire.SizeVarint(uint64(v.Enum()))
	case protoreflect.BoolKind:
		return 1
	case protoreflect.Int32Kind, protoreflect.Int64Kind:
		return protowire.SizeVarint(uint64(v.Int()))
	case protoreflect.Uint32Kind, protoreflect.Uint64Kind:
		return protowire.SizeVarint(v.Uint())
	case protoreflect.Sint32Kind, protoreflect.Sint64Kind:
		return protowire.SizeVarint(protowire.EncodeZigZag(v.Int()))
	case protoreflect.Fixed32Kind, protoreflect.Sfixed32Kind:
		return protowire.SizeFixed32()
	}
	return protowire.SizeFixed64()
}

func (e *encoder) value(fd protoreflect.FieldDescriptor, v protoreflect.Value) {
	e.step(1)
	switch fd.Kind() {
	case protoreflect.MessageKind:
		e.out = protowire.AppendVarint(e.out, uint64(e.sizes[e.next]))
		e.write(v.Message())
	case protoreflect.StringKind:
		e.out = protowire.AppendString(e.out, v.String())
	case protoreflect.BytesKind:
		e.out = protowire.AppendBytes(e.out, v.Bytes())
	case protoreflect.EnumKind:
		e.out = protowire.AppendVarint(e.out, uint64(v.Enum()))
	case protoreflect.BoolKind:
		e.out = protowire.AppendVarint(e.out, protowire.EncodeBool(v.Bool()))
	case protoreflect.Int32Kind, protoreflect.Int64Kind:
		e.out = protowire.AppendVarint(e.out, uint64(v.Int()))
	case protoreflect.Uint32Kind, protoreflect.Uint64Kind:
		e.out = protowire.AppendVarint(e.out, v.Uint())
	case protoreflect.Sint32Kind, protoreflect.Sint64Kind:
		e.out = protowire.AppendVarint(e.out, protowire.EncodeZigZag(v.Int()))
	case protoreflect.Fixed32Kind:
		e.out = protowire.AppendFixed32(e.out, uint32(v.Uint()))
	case protoreflect.Sfixed32Kind:
		e.out = protowire.AppendFixed32(e.out, uint32(v.Int()))
	case protoreflect.Fixed64Kind:
		e.out = protowire.AppendFixed64(e.out, v.Uint())
	case protoreflect.Sfixed64Kind:
		e.out = protowire.AppendFixed64(e.out, uint64(v.Int()))
	}
}
