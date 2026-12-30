package catalog

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"iter"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
	"uuid"

	"github.com/gostdlib/base/values/sizes"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/blobname"
	"github.com/element-of-surprise/iceflow/service/model"
)

const snapshotFormat = 1

// The codec's resource ceilings are fixed properties of the version-one record codec, not wire grammar and not
// per-deployment limits: they bound the memory and work of encoding or decoding one record however its bytes nest,
// repeat or share strings, and lower runtime quotas apply separately. Exceeding one is an invalid snapshot to encode
// and a corrupt record to decode.
const (
	// maxRecordBytes is the most bytes of an encoded record.
	maxRecordBytes = 64 * sizes.MiB
	// maxMessages is the most message occurrences a record holds, counting the record itself.
	maxMessages = 100_000
	// maxPayload is the most bytes a record's strings, bytes and repeated numbers expand to in memory, counting each
	// occurrence and each number at its in-memory width, and when decoding, each number that a later packed run of
	// its list copies. It bounds that payload rather than every byte the allocator reserves for it: appending
	// unpacked numbers one at a time may reserve a constant factor more.
	maxPayload = 64 * sizes.MiB
	// recordDepth is the deepest message a snapshot record holds: a constraint is the fifth level of its record, and
	// the model accepts constraints whose messages nest at most 128 levels counting the constraint as the first.
	recordDepth = 4 + 128
	// constraintDepth is the level of a record at which its constraints are held.
	constraintDepth = 5
	// cancelEvery is how much work, in messages, values and bytes, the codec does between cancellation checks.
	cancelEvery = 4096
	// hexDigest is the length of a SHA-256 in hex.
	hexDigest = 2 * sha256.Size
)

var hexText = regexp.MustCompile(`^[0-9a-f]{64}$`)

// EncodeSnapshot returns the version-one storage.SnapshotRecord bytes of snapshot and their SHA-256. Sequence zero
// encodes the genesis variant and any other sequence the published one; each requires exactly the fields that
// model.CatalogSnapshot documents for it. Only persisted fields are written: a reference's Size, a table's Schema and
// an index's Definition and CodecVersion are runtime enrichment and are omitted. Declared sets are written in their
// key order whatever their native order, while the key lists inside constraints keep their semantic order.
//
// Before conversion, everything but the constraints is charged against the codec's ceilings of 100,000 messages and
// 64 MiB of expanded payload; each constraint, already bounded by the model, is charged as it is copied, so a
// rejection may follow one such copy. The converted record must then be at most 64 MiB of bytes, and pass the
// semantic checks and message and payload ceilings that DecodeSnapshot applies after unmarshaling, before it is
// marshaled. As for a decoded snapshot, whether its locations lie within the catalog's scope and expected layout and
// name eligible Blobs is the caller's check. A snapshot that cannot be encoded is a permanent InvalidArgument error;
// cancellation is Canceled or DeadlineExceeded. Marshaling is not a semantic canonicalization, so a caller that
// retries a write reuses the bytes and digest it retained rather than encoding again.
func EncodeSnapshot(ctx context.Context, snapshot model.ImCatalogSnapshot) ([]byte, model.Digest, error) {
	data, err := encodeSnapshot(ctx, &snapshot)
	if err != nil {
		return nil, model.Digest{}, codecError(ctx, errors.CatRequest, errors.TypeInvalidArgument, err)
	}
	return data, sha256.Sum256(data), nil
}

func encodeSnapshot(ctx context.Context, snapshot *model.ImCatalogSnapshot) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if snapshot.GetVersion() != snapshotFormat {
		return nil, fmt.Errorf("snapshot version %d is unsupported", snapshot.GetVersion())
	}
	b := budget{ctx: ctx}
	if b.snapshot(snapshot); b.err != nil {
		return nil, b.err
	}
	record, err := snapshotRecord(&b, snapshot)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// The record's size is checked before validation, which may build strings as long as the record's.
	if size := proto.Size(record); size > maxRecordBytes {
		return nil, fmt.Errorf("snapshot record of %d bytes is more than %d", size, maxRecordBytes)
	}
	if _, err := parseRecord(ctx, record); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	data, err := proto.MarshalOptions{UseCachedSize: true}.Marshal(record)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return data, nil
}

// DecodeSnapshot verifies that the SHA-256 of data is expected before decoding it, then strictly decodes a
// version-one storage.SnapshotRecord. Any valid protobuf encoding is accepted, but the record must hold only known
// fields and enum values and canonical text, keep every declared set strictly increasing by its key, and bind every
// index descriptor and foreign key to a constraint the snapshot holds. The record may be at most 64 MiB of bytes,
// and before anything is unmarshaled its encoding is scanned against the codec's ceilings of 100,000 messages and
// 64 MiB of expanded payload, charging every occurrence of a field, even of a singular one that unmarshaling replaces
// or merges, and charging each packed run of numbers that is not empty for the earlier numbers of its list, which
// unmarshaling copies. The unmarshaled record is held to those ceilings again.
//
// The returned snapshot owns its data rather than aliasing data. It leaves the runtime enrichment that EncodeSnapshot
// omits unset until its owner loads it. A digest mismatch or a record that fails these checks is a permanent
// CorruptMetadata error; cancellation is Canceled or DeadlineExceeded. The codec checks only that each location is a
// canonical az:// location; whether it lies within the catalog's scope and expected layout and names an eligible Blob
// is the caller's check, and a caller classifies a stored reference that fails it as CorruptMetadata too.
func DecodeSnapshot(ctx context.Context, data []byte, expected model.Digest) (model.ImCatalogSnapshot, error) {
	snapshot, err := decodeSnapshot(ctx, data, expected)
	if err != nil {
		return model.ImCatalogSnapshot{}, codecError(ctx, errors.CatCatalog, errors.TypeCorruptMetadata, err)
	}
	return snapshot, nil
}

func decodeSnapshot(ctx context.Context, data []byte, expected model.Digest) (model.ImCatalogSnapshot, error) {
	if err := ctx.Err(); err != nil {
		return model.ImCatalogSnapshot{}, err
	}
	if len(data) > maxRecordBytes {
		return model.ImCatalogSnapshot{}, fmt.Errorf("snapshot record of %d bytes is more than %d", len(data), maxRecordBytes)
	}
	if sha256.Sum256(data) != expected {
		return model.ImCatalogSnapshot{}, errors.New("snapshot bytes do not have the expected SHA-256")
	}
	var record storage.SnapshotRecord
	b := budget{ctx: ctx}
	if b.check(); b.err == nil {
		b.scan(data, record.ProtoReflect().Descriptor(), 1, true, nil)
	}
	if b.check(); b.err != nil {
		return model.ImCatalogSnapshot{}, b.err
	}
	if err := (proto.UnmarshalOptions{RecursionLimit: recordDepth}).Unmarshal(data, &record); err != nil {
		return model.ImCatalogSnapshot{}, fmt.Errorf("snapshot record is not valid protobuf: %w", err)
	}
	return parseRecord(ctx, &record)
}

// codecError classifies a codec failure as c and t, or as a retryable cancellation or deadline that keeps its context
// cause. Any other failure is permanent. errors.E returns an already-classified cause unchanged, such as a model
// validation error, so that cause is wrapped to take this classification while errors.Is and errors.As still find it.
func codecError(ctx context.Context, c errors.Category, t errors.Type, cause error) error {
	switch {
	case errors.Is(cause, context.Canceled):
		c, t = errors.CatRequest, errors.TypeCanceled
	case errors.Is(cause, context.DeadlineExceeded):
		c, t = errors.CatRequest, errors.TypeDeadlineExceeded
	default:
		cause = errors.Join(cause, errors.ErrPermanent)
	}
	if _, ok := cause.(errors.Error); ok {
		cause = errors.Join(cause)
	}
	return errors.E(ctx, c, t, cause)
}

// snapshotRecord converts the persisted fields of s, rejecting a native field that its variant cannot hold. Every
// other rule is left to parseRecord, which checks the result. b has already been charged for everything but the
// constraints, which are charged as they are copied, and is checked for cancellation as conversion proceeds.
func snapshotRecord(b *budget, s *model.ImCatalogSnapshot) (*storage.SnapshotRecord, error) {
	if s.GetSequence() == 0 {
		return genesisRecord(s)
	}
	if present(s.GetGenesisValidation()) {
		return nil, errors.New("published snapshot has a genesis validation receipt")
	}
	grants := make([]*storage.NamespaceGrant, 0, s.GetCreateGrants().Len())
	for _, g := range s.GetCreateGrants().All() {
		if b.step(1); b.err != nil {
			return nil, b.err
		}
		grants = append(grants, &storage.NamespaceGrant{Namespace: g.Namespace, Principal: storedPrincipal(g.Principal)})
	}
	slices.SortFunc(grants, compareNamespaceGrants)
	tables := make([]*storage.CatalogTable, 0, s.GetTables().Len())
	for name, table := range s.GetTables().All() {
		stored, err := storedTable(b, name, &table)
		if err != nil {
			return nil, err
		}
		tables = append(tables, stored)
	}
	slices.SortFunc(tables, compareTables)
	return &storage.SnapshotRecord{FormatVersion: snapshotFormat, Snapshot: &storage.SnapshotRecord_Published{
		Published: &storage.PublishedSnapshot{
			Body: &storage.SnapshotBody{
				SnapshotId:             s.GetID().String(),
				ParentSnapshotId:       s.GetParentID().String(),
				ParentSnapshotLocation: s.GetParent().Location,
				ParentSnapshotSha256:   digestText(s.GetParent().Digest),
				Sequence:               s.GetSequence(),
				CommittedAt:            storedTime(s.GetCommittedAt()),
				TransactionId:          string(s.GetTransaction()),
				AttemptId:              uint64(s.GetAttempt()),
				RequestDigest:          digestText(s.GetRequestDigest()),
				ClusterGeneration:      s.GetGeneration().String(),
				GenerationRecord:       storedRef(s.GetGenerationProof()),
				NamespaceCreateGrants:  grants,
				Tables:                 tables,
			},
			ProposalDigest: digestText(s.GetProposalDigest()),
		},
	}}, nil
}

func genesisRecord(s *model.ImCatalogSnapshot) (*storage.SnapshotRecord, error) {
	switch {
	case !s.GetParentID().IsZero() || present(s.GetParent()) || s.GetTransaction() != "" || s.GetAttempt() != 0:
		return nil, errors.New("genesis snapshot has a parent, transaction or attempt")
	case s.GetRequestDigest() != (model.Digest{}) || s.GetProposalDigest() != (model.Digest{}):
		return nil, errors.New("genesis snapshot has a request or proposal digest")
	case s.GetCreateGrants().Len() != 0 || s.GetTables().Len() != 0:
		return nil, errors.New("genesis snapshot has create grants or tables")
	}
	return &storage.SnapshotRecord{FormatVersion: snapshotFormat, Snapshot: &storage.SnapshotRecord_Genesis{
		Genesis: &storage.GenesisSnapshot{
			SnapshotId:        s.GetID().String(),
			CommittedAt:       storedTime(s.GetCommittedAt()),
			ClusterGeneration: s.GetGeneration().String(),
			GenerationRecord:  storedRef(s.GetGenerationProof()),
			GenesisValidation: storedRef(s.GetGenesisValidation()),
		},
	}}, nil
}

func storedTable(b *budget, key model.TableName, t *model.ImTable) (*storage.CatalogTable, error) {
	if b.step(1); b.err != nil {
		return nil, b.err
	}
	name := t.GetName()
	if name != key {
		return nil, errors.New("table is stored under another table's name")
	}
	stored := &storage.CatalogTable{
		Table:            &pb.TableIdentifier{Namespace: name.Namespace(), Name: name.Name()},
		TableUuid:        t.GetID().String(),
		MetadataLocation: t.GetMetadata().Location,
		MetadataSha256:   digestText(t.GetMetadata().Digest),
		Owner:            storedOwner(t.GetOwner()),
	}
	for _, g := range t.GetACL().All() {
		if b.step(1); b.err != nil {
			return nil, b.err
		}
		stored.Acl = append(stored.Acl, &pb.Grant{Principal: storedPrincipal(g.Principal), Permission: g.Permission})
	}
	slices.SortFunc(stored.Acl, compareGrants)
	if stored.RestoreGrants = storedPrincipals(b, t.GetRestoreGrants().All()); b.err != nil {
		return nil, b.err
	}
	if stored.ReferenceGrants = storedPrincipals(b, t.GetReferenceGrants().All()); b.err != nil {
		return nil, b.err
	}
	for _, c := range t.GetConstraints().All() {
		wire := c.Wire()
		if wire == nil {
			return nil, errors.New("table has an unset constraint")
		}
		// The model bounds each constraint, so the copy is charged before it is kept rather than before it is made.
		if b.walk(wire.ProtoReflect(), constraintDepth); b.err != nil {
			return nil, b.err
		}
		stored.Constraints = append(stored.Constraints, wire)
	}
	slices.SortFunc(stored.Constraints, compareConstraints)
	for _, index := range t.GetIndexes().All() {
		if b.step(1); b.err != nil {
			return nil, b.err
		}
		stored.ConstraintIndexes = append(stored.ConstraintIndexes, &storage.IndexDescriptor{
			ConstraintId:     index.ConstraintID,
			ManifestLocation: index.Manifest.Location,
			ManifestSha256:   digestText(index.Manifest.Digest),
		})
	}
	slices.SortFunc(stored.ConstraintIndexes, compareIndexes)
	return stored, nil
}

// storedOwner is the stored form of o. The zero generation is stored as absent text.
func storedOwner(o model.Owner) *pb.Owner {
	return &pb.Owner{
		NodeId:             string(o.Node),
		ProcessIncarnation: o.Incarnation,
		ReplicaId:          o.ReplicaID,
		Endpoint:           o.Endpoint,
		Generation:         o.Generation.String(),
		Epoch:              o.Epoch,
	}
}

func storedPrincipals(b *budget, principals iter.Seq2[int, model.Principal]) []*pb.Principal {
	var stored []*pb.Principal
	for _, p := range principals {
		if b.step(1); b.err != nil {
			return nil
		}
		stored = append(stored, storedPrincipal(p))
	}
	slices.SortFunc(stored, comparePrincipals)
	return stored
}

func storedPrincipal(p model.Principal) *pb.Principal {
	return &pb.Principal{Provider: p.Provider, TenantId: p.TenantID, SubjectId: p.SubjectID}
}

// storedRef returns nil for an absent reference. A reference is present when it has a location or a nonzero digest;
// its Size is runtime enrichment.
func storedRef(r model.ObjectRef) *storage.Ref {
	if !present(r) {
		return nil
	}
	return &storage.Ref{Location: r.Location, Sha256: digestText(r.Digest)}
}

// present reports whether r is not the zero reference that stands for an absent one. A present reference may have
// the all-zero digest.
func present(r model.ObjectRef) bool {
	return r.Location != "" || r.Digest != (model.Digest{})
}

// digestText returns the lowercase hex of d. The all-zero digest is a value like any other.
func digestText(d model.Digest) string {
	return hex.EncodeToString(d[:])
}

// storedTime returns t as a timestamp. The zero time.Time is 0001-01-01T00:00:00Z, the earliest instant the format
// holds, rather than absence.
func storedTime(t time.Time) *timestamppb.Timestamp {
	return timestamppb.New(t)
}

func comparePrincipals(a, b *pb.Principal) int {
	return cmp.Or(
		strings.Compare(a.GetProvider(), b.GetProvider()),
		strings.Compare(a.GetTenantId(), b.GetTenantId()),
		strings.Compare(a.GetSubjectId(), b.GetSubjectId()),
	)
}

func compareGrants(a, b *pb.Grant) int {
	return comparePrincipals(a.GetPrincipal(), b.GetPrincipal())
}

func compareNamespaceGrants(a, b *storage.NamespaceGrant) int {
	return cmp.Or(strings.Compare(a.GetNamespace(), b.GetNamespace()), comparePrincipals(a.GetPrincipal(), b.GetPrincipal()))
}

func compareTables(a, b *storage.CatalogTable) int {
	return cmp.Or(
		strings.Compare(a.GetTable().GetNamespace(), b.GetTable().GetNamespace()),
		strings.Compare(a.GetTable().GetName(), b.GetTable().GetName()),
	)
}

func compareConstraints(a, b *pb.Constraint) int {
	return strings.Compare(a.GetId(), b.GetId())
}

func compareIndexes(a, b *storage.IndexDescriptor) int {
	return strings.Compare(a.GetConstraintId(), b.GetConstraintId())
}

// increasing reports whether xs is strictly increasing under compare, the order of a stored set.
func increasing[T any](xs []T, compare func(a, b T) int) bool {
	for i := 1; i < len(xs); i++ {
		if compare(xs[i-1], xs[i]) >= 0 {
			return false
		}
	}
	return true
}

// parseRecord strictly validates record and returns the snapshot it holds, with runtime enrichment unset.
func parseRecord(ctx context.Context, record *storage.SnapshotRecord) (model.ImCatalogSnapshot, error) {
	p := parser{budget: budget{ctx: ctx}, keys: map[string]map[string]*pb.Constraint{}, ids: map[string]bool{}}
	if p.check(); p.err == nil {
		p.walk(record.ProtoReflect(), 1)
	}
	if p.err != nil {
		return model.ImCatalogSnapshot{}, p.err
	}
	if record.GetFormatVersion() != snapshotFormat {
		return model.ImCatalogSnapshot{}, fmt.Errorf("snapshot format version %d is unsupported", record.GetFormatVersion())
	}
	s := model.CatalogSnapshot{Version: snapshotFormat}
	switch v := record.GetSnapshot().(type) {
	case *storage.SnapshotRecord_Genesis:
		if v == nil || v.Genesis == nil {
			return model.ImCatalogSnapshot{}, errors.New("genesis snapshot is unset")
		}
		p.genesis(&s, v.Genesis)
	case *storage.SnapshotRecord_Published:
		if v == nil || v.Published == nil {
			return model.ImCatalogSnapshot{}, errors.New("published snapshot is unset")
		}
		p.published(&s, v.Published)
	default:
		return model.ImCatalogSnapshot{}, errors.New("snapshot record has no snapshot")
	}
	if p.err != nil {
		return model.ImCatalogSnapshot{}, p.err
	}
	return s.Immutable(), nil
}

// budget charges the message occurrences and expanded payload of one record against the codec's ceilings, and checks
// for cancellation as the work it is told of accrues. It keeps the first failure; once one is recorded, later charges
// and checks are skipped.
type budget struct {
	ctx      context.Context
	err      error
	messages int
	payload  int
	work     int
}

func (b *budget) fail(format string, args ...any) {
	if b.err == nil {
		b.err = fmt.Errorf(format, args...)
	}
}

// check records whether the context is done now.
func (b *budget) check() {
	if b.err == nil {
		b.err = b.ctx.Err()
	}
}

// step records n units of work and checks for cancellation each time the work passes a multiple of cancelEvery.
func (b *budget) step(n int) {
	before := b.work / cancelEvery
	if b.work += n; b.work/cancelEvery != before {
		b.check()
	}
}

// message charges one message occurrence.
func (b *budget) message() {
	if b.err != nil {
		return
	}
	if b.messages++; b.messages > maxMessages {
		b.fail("snapshot record holds more than %d messages", maxMessages)
		return
	}
	b.step(1)
}

// spend charges count values of size bytes each against the expanded payload without overflow.
func (b *budget) spend(count, size int) {
	if b.err != nil {
		return
	}
	if count > (maxPayload-b.payload)/size {
		b.fail("snapshot record expands to more than %d bytes of strings, bytes and repeated numbers", maxPayload)
		return
	}
	b.payload += count * size
	b.step(count)
}

// text charges strings.
func (b *budget) text(ss ...string) {
	for _, s := range ss {
		b.spend(len(s), 1)
	}
}

// snapshot charges, before any of it is allocated, the record that snapshotRecord builds from s other than its
// constraints, exactly as walk charges that record. A field is charged only if s's variant writes it; snapshotRecord
// rejects a native field that the variant cannot hold.
func (b *budget) snapshot(s *model.ImCatalogSnapshot) {
	b.message() // the record
	b.message() // its genesis or published snapshot
	b.message() // the commit time
	b.text(s.GetID().String(), s.GetGeneration().String())
	b.ref(s.GetGenerationProof())
	if s.GetSequence() == 0 {
		b.ref(s.GetGenesisValidation())
		return
	}
	b.message() // the published snapshot's body
	b.text(s.GetParentID().String(), s.GetParent().Location, string(s.GetTransaction()))
	b.spend(3, hexDigest) // the parent's, request's and proposal's digests
	for _, g := range s.GetCreateGrants().All() {
		if b.err != nil {
			return
		}
		b.message()
		b.text(g.Namespace)
		b.principal(g.Principal)
	}
	for _, t := range s.GetTables().All() {
		if b.err != nil {
			return
		}
		b.table(&t)
	}
}

func (b *budget) table(t *model.ImTable) {
	name, owner := t.GetName(), t.GetOwner()
	b.message() // the table
	b.message() // its identifier
	b.message() // its owner
	b.text(name.Namespace(), name.Name(), t.GetID().String(), t.GetMetadata().Location, string(owner.Node),
		owner.Incarnation, owner.Endpoint, owner.Generation.String())
	b.spend(1, hexDigest)
	for _, g := range t.GetACL().All() {
		if b.err != nil {
			return
		}
		b.message()
		b.principal(g.Principal)
	}
	for _, principals := range []iter.Seq2[int, model.Principal]{t.GetRestoreGrants().All(), t.GetReferenceGrants().All()} {
		for _, p := range principals {
			if b.err != nil {
				return
			}
			b.principal(p)
		}
	}
	for _, index := range t.GetIndexes().All() {
		if b.err != nil {
			return
		}
		b.message()
		b.text(index.ConstraintID, index.Manifest.Location)
		b.spend(1, hexDigest)
	}
}

func (b *budget) principal(p model.Principal) {
	b.message()
	b.text(p.Provider, p.TenantID, p.SubjectID)
}

// ref charges a reference that storedRef writes.
func (b *budget) ref(r model.ObjectRef) {
	if present(r) {
		b.message()
		b.text(r.Location)
		b.spend(1, hexDigest)
	}
}

// walk charges m and every message, string, bytes and repeated number beneath it, and rejects what protobuf decoding
// accepts but a stored record must not hold: an unset or overly deep message, unknown fields, unknown enum numbers,
// map fields and invalid UTF-8.
func (b *budget) walk(m protoreflect.Message, depth int) {
	switch {
	case b.err != nil:
		return
	case !m.IsValid():
		b.fail("record holds an unset message")
		return
	case depth > recordDepth:
		b.fail("record nests more than %d messages", recordDepth)
		return
	case len(m.GetUnknown()) != 0:
		b.fail("%s has unknown fields", m.Descriptor().FullName())
		return
	}
	b.message()
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		switch {
		case fd.IsMap():
			b.fail("%s is an unsupported map field", fd.FullName())
		case !fd.IsList():
			b.value(fd, v, depth)
		default:
			list := v.List()
			// Repeated numbers are charged at their in-memory width; only enum numbers need checking one by one.
			if size := scalarSize(fd.Kind()); size > 0 {
				if b.spend(list.Len(), size); fd.Kind() != protoreflect.EnumKind {
					break
				}
			}
			for i := 0; i < list.Len() && b.err == nil; i++ {
				b.value(fd, list.Get(i), depth)
			}
		}
		return b.err == nil
	})
}

func (b *budget) value(fd protoreflect.FieldDescriptor, v protoreflect.Value, depth int) {
	switch fd.Kind() {
	case protoreflect.MessageKind, protoreflect.GroupKind:
		b.walk(v.Message(), depth+1)
	case protoreflect.EnumKind:
		if fd.Enum().Values().ByNumber(v.Enum()) == nil {
			b.fail("%s has an unknown enum number", fd.FullName())
		}
	case protoreflect.StringKind:
		s := v.String()
		if b.spend(len(s), 1); b.err == nil && !utf8.ValidString(s) {
			b.fail("%s is not valid UTF-8", fd.FullName())
		}
	case protoreflect.BytesKind:
		b.spend(len(v.Bytes()), 1)
	}
}

// scan charges the encoding data of a message described by md, and every message, string, bytes and repeated number
// within it, as walk would charge the message unmarshaled from it, before unmarshaling allocates any of them. It
// rejects what unmarshaling would accept or keep as unknown fields but a stored record must not hold: an unknown
// field number, a map or group field, a wire type its field does not have and nesting deeper than recordDepth.
// Fields may come in any order and a singular field may repeat, as protobuf permits; every occurrence is charged,
// although unmarshaling keeps only the last singular value or merges singular messages. Repeated numbers may be
// packed or not.
//
// Unmarshaling grows a list of numbers for each packed run that is not empty by copying the numbers the list already
// holds into a new array, so each such run is charged once for those as well; numbers counts them. That count relies
// on the version-one layout, in which repeated numbers occur only in the one list of each member of a Constraint's
// definition oneof, and every Constraint is a new element of a repeated field. So a fresh message, the record or an
// element of a repeated field, all of whose field occurrences data holds, tracks the member of its oneof set last as
// unmarshaling does: another occurrence of that member merges into it and keeps its count, while any other member
// replaces it and starts a new count, though the replaced member's charges stand. A list of numbers anywhere else is
// rejected rather than left unbounded, so a change to the layout must revisit this count.
func (b *budget) scan(data []byte, md protoreflect.MessageDescriptor, depth int, fresh bool, numbers *int) {
	if depth > recordDepth {
		b.fail("record nests more than %d messages", recordDepth)
		return
	}
	b.message()
	// last is the member of the oneof that this message, if fresh, set last, and how many numbers its list holds.
	var last struct {
		oneof   protoreflect.OneofDescriptor
		member  protowire.Number
		numbers int
	}
	for len(data) > 0 && b.err == nil {
		number, typ, n := protowire.ConsumeTag(data)
		if n < 0 {
			b.fail("snapshot record is not valid protobuf: %w", protowire.ParseError(n))
			return
		}
		fd := md.Fields().ByNumber(number)
		switch {
		case fd == nil:
			b.fail("%s has unknown fields", md.FullName())
			return
		case fd.IsMap() || fd.Kind() == protoreflect.GroupKind:
			b.fail("%s is an unsupported map or group field", fd.FullName())
			return
		}
		want := wireType(fd.Kind())
		packed := fd.IsList() && want != protowire.BytesType && typ == protowire.BytesType
		switch {
		case typ != want && !packed:
			b.fail("%s has the wrong wire type", fd.FullName())
			return
		case fd.IsList() && want != protowire.BytesType && numbers == nil:
			b.fail("%s is a list of numbers outside the layout the codec bounds", fd.FullName())
			return
		}
		m := protowire.ConsumeFieldValue(number, typ, data[n:])
		if m < 0 {
			b.fail("snapshot record is not valid protobuf: %w", protowire.ParseError(m))
			return
		}
		value := data[n : n+m]
		data = data[n+m:]
		b.step(1)
		var member *int
		if o := fd.ContainingOneof(); fresh && o != nil && !o.IsSynthetic() && (last.oneof == nil || last.oneof == o) {
			if last.member != number {
				last.oneof, last.member, last.numbers = o, number, 0
			}
			member = &last.numbers
		}
		switch {
		case packed:
			b.packed(fd, value, numbers)
		case want == protowire.BytesType:
			v, _ := protowire.ConsumeBytes(value)
			if fd.Kind() == protoreflect.MessageKind {
				b.scan(v, fd.Message(), depth+1, fd.IsList(), member)
			} else {
				b.spend(len(v), 1)
			}
		case fd.IsList():
			b.spend(1, scalarSize(fd.Kind()))
			*numbers++
		}
	}
}

// packed charges a packed run of repeated numbers appended to a list that already holds *numbers, and adds the run's
// count to *numbers. A run that is not empty is charged once for the numbers its list already holds, which
// unmarshaling copies. A run of varints is counted by the bytes that end one, as unmarshaling counts it to allocate,
// and must not end inside a varint.
func (b *budget) packed(fd protoreflect.FieldDescriptor, value []byte, numbers *int) {
	run, _ := protowire.ConsumeBytes(value)
	size := scalarSize(fd.Kind())
	if len(run) > 0 {
		b.spend(*numbers, size)
	}
	if wireType(fd.Kind()) != protowire.VarintType {
		// A fixed-width number has the same width on the wire as in memory.
		if len(run)%size != 0 {
			b.fail("packed %s ends inside a number", fd.FullName())
		}
		b.spend(len(run)/size, size)
		*numbers += len(run) / size
		return
	}
	if len(run) > 0 && run[len(run)-1] >= 0x80 {
		b.fail("packed %s ends inside a varint", fd.FullName())
		return
	}
	for chunk := range slices.Chunk(run, cancelEvery) {
		count := 0
		for _, c := range chunk {
			if c < 0x80 {
				count++
			}
		}
		b.spend(count, size)
		b.step(len(chunk) - count)
		*numbers += count
		if b.err != nil {
			return
		}
	}
}

// wireType is the wire type of one value of kind, or of a packed run if a repeated number is BytesType.
func wireType(kind protoreflect.Kind) protowire.Type {
	switch kind {
	case protoreflect.MessageKind, protoreflect.StringKind, protoreflect.BytesKind:
		return protowire.BytesType
	case protoreflect.Fixed32Kind, protoreflect.Sfixed32Kind, protoreflect.FloatKind:
		return protowire.Fixed32Type
	case protoreflect.Fixed64Kind, protoreflect.Sfixed64Kind, protoreflect.DoubleKind:
		return protowire.Fixed64Type
	}
	return protowire.VarintType
}

// scalarSize is the in-memory width of a number of kind, or zero for a kind that is not a number.
func scalarSize(kind protoreflect.Kind) int {
	switch kind {
	case protoreflect.BoolKind:
		return 1
	case protoreflect.EnumKind, protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Uint32Kind,
		protoreflect.Sfixed32Kind, protoreflect.Fixed32Kind, protoreflect.FloatKind:
		return 4
	case protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Uint64Kind,
		protoreflect.Sfixed64Kind, protoreflect.Fixed64Kind, protoreflect.DoubleKind:
		return 8
	}
	return 0
}

// parser converts a walked record. Its budget keeps the first failure; once one is recorded, later checks are skipped
// and their results are unused.
type parser struct {
	budget
	// keys holds each table's constraints by table UUID and constraint ID, for binding foreign keys.
	keys map[string]map[string]*pb.Constraint
	// ids holds every constraint ID in the snapshot, which no two constraints share.
	ids map[string]bool
}

func (p *parser) genesis(s *model.CatalogSnapshot, g *storage.GenesisSnapshot) {
	s.ID = model.SnapshotID(p.id("snapshot ID", g.GetSnapshotId()))
	s.CommittedAt = p.timestamp("commit time", g.GetCommittedAt())
	s.Generation = model.GenerationID(p.id("cluster generation", g.GetClusterGeneration()))
	s.GenerationProof = p.ref("generation record", g.GetGenerationRecord())
	s.GenesisValidation = p.ref("genesis validation receipt", g.GetGenesisValidation())
}

func (p *parser) published(s *model.CatalogSnapshot, published *storage.PublishedSnapshot) {
	b := published.GetBody()
	if b == nil {
		p.fail("published snapshot has no body")
		return
	}
	s.ID = model.SnapshotID(p.id("snapshot ID", b.GetSnapshotId()))
	s.ParentID = model.SnapshotID(p.id("parent snapshot ID", b.GetParentSnapshotId()))
	if s.ParentID == s.ID {
		p.fail("snapshot is its own parent")
	}
	s.Parent = model.ObjectRef{
		Location: p.location("parent snapshot location", b.GetParentSnapshotLocation()),
		Digest:   p.digest("parent snapshot SHA-256", b.GetParentSnapshotSha256()),
	}
	if s.Sequence = b.GetSequence(); s.Sequence == 0 {
		p.fail("published snapshot sequence is zero")
	}
	s.CommittedAt = p.timestamp("commit time", b.GetCommittedAt())
	if s.Transaction = model.TransactionID(b.GetTransactionId()); !hexText.MatchString(b.GetTransactionId()) {
		p.fail("transaction ID is not lowercase SHA-256 hex")
	}
	if s.Attempt = model.AttemptID(b.GetAttemptId()); s.Attempt == 0 {
		p.fail("attempt ID is zero")
	}
	s.RequestDigest = p.digest("request digest", b.GetRequestDigest())
	s.ProposalDigest = p.digest("proposal digest", published.GetProposalDigest())
	s.Generation = model.GenerationID(p.id("cluster generation", b.GetClusterGeneration()))
	s.GenerationProof = p.ref("generation record", b.GetGenerationRecord())
	s.CreateGrants = p.createGrants(b.GetNamespaceCreateGrants())
	s.Tables = p.tables(b.GetTables(), s.Generation)
}

func (p *parser) createGrants(stored []*storage.NamespaceGrant) []model.NamespaceGrant {
	grants := make([]model.NamespaceGrant, 0, len(stored))
	for _, g := range stored {
		if p.step(1); p.err != nil {
			return nil
		}
		grants = append(grants, model.NamespaceGrant{
			Namespace: p.identifier("create grant namespace", g.GetNamespace()),
			Principal: p.principal("create grant", g.GetPrincipal()),
		})
	}
	if !increasing(stored, compareNamespaceGrants) {
		p.fail("create grants are not strictly increasing by namespace and principal")
	}
	return grants
}

// tables converts the stored tables, each of whose owners must be in the snapshot's cluster generation.
func (p *parser) tables(stored []*storage.CatalogTable, generation model.GenerationID) map[model.TableName]model.ImTable {
	tables := make(map[model.TableName]model.ImTable, len(stored))
	for i, t := range stored {
		if p.check(); p.err != nil {
			return nil
		}
		table := p.table(t, generation)
		if p.err != nil {
			p.err = fmt.Errorf("table %d: %w", i, p.err)
			return nil
		}
		tables[table.Name] = table.Immutable()
	}
	if !increasing(stored, compareTables) {
		p.fail("tables are not strictly increasing by namespace and name")
	}
	for _, t := range stored {
		p.foreignKeys(t)
	}
	return tables
}

func (p *parser) table(t *storage.CatalogTable, generation model.GenerationID) model.Table {
	id := t.GetTable()
	if id == nil {
		p.fail("table identifier is unset")
		return model.Table{}
	}
	table := model.Table{
		Name: model.NewTableName(p.identifier("table namespace", id.GetNamespace()), p.identifier("table name", id.GetName())),
		ID:   model.TableID(p.id("table UUID", t.GetTableUuid())),
		Metadata: model.ObjectRef{
			Location: p.location("table metadata location", t.GetMetadataLocation()),
			Digest:   p.digest("table metadata SHA-256", t.GetMetadataSha256()),
		},
		Owner:           p.owner(t.GetOwner(), generation),
		ACL:             p.acl(t.GetAcl()),
		RestoreGrants:   p.principals("restore grant", t.GetRestoreGrants()),
		ReferenceGrants: p.principals("reference grant", t.GetReferenceGrants()),
	}
	if p.err != nil {
		return model.Table{}
	}
	if p.keys[t.GetTableUuid()] != nil {
		p.fail("table UUID repeats another table's")
		return model.Table{}
	}
	keys := map[string]*pb.Constraint{}
	p.keys[t.GetTableUuid()] = keys
	table.Constraints = p.constraints(t.GetConstraints(), keys)
	table.Indexes = p.indexes(t.GetConstraintIndexes(), keys)
	return table
}

// owner converts a table's owner, which must be in the snapshot's cluster generation: recovery that changes the
// generation reassigns every table, and a table is created owned in the current one.
func (p *parser) owner(o *pb.Owner, generation model.GenerationID) model.Owner {
	switch {
	case o == nil:
		p.fail("table owner is unset")
	case o.GetNodeId() == "" || o.GetEndpoint() == "":
		p.fail("table owner has no node or endpoint")
	case o.GetReplicaId() == 0:
		p.fail("table owner replica ID is zero")
	}
	owner := model.Owner{
		Node:        model.NodeID(o.GetNodeId()),
		Incarnation: p.uuid("table owner incarnation", o.GetProcessIncarnation()),
		ReplicaID:   o.GetReplicaId(),
		Endpoint:    o.GetEndpoint(),
		Generation:  model.GenerationID(p.id("table owner generation", o.GetGeneration())),
		Epoch:       o.GetEpoch(),
	}
	if owner.Generation != generation {
		p.fail("table owner generation is not the snapshot's cluster generation")
	}
	return owner
}

func (p *parser) acl(stored []*pb.Grant) []model.Grant {
	acl := make([]model.Grant, 0, len(stored))
	for _, g := range stored {
		if p.step(1); p.err != nil {
			return nil
		}
		switch g.GetPermission() {
		case pb.TablePermission_TABLE_PERMISSION_READ, pb.TablePermission_TABLE_PERMISSION_WRITE,
			pb.TablePermission_TABLE_PERMISSION_READ_WRITE:
		default:
			p.fail("ACL permission is not READ, WRITE or READ_WRITE")
		}
		acl = append(acl, model.Grant{Principal: p.principal("ACL", g.GetPrincipal()), Permission: g.GetPermission()})
	}
	if !increasing(stored, compareGrants) {
		p.fail("ACL is not strictly increasing by principal")
	}
	return acl
}

func (p *parser) principals(what string, stored []*pb.Principal) []model.Principal {
	principals := make([]model.Principal, 0, len(stored))
	for _, s := range stored {
		if p.step(1); p.err != nil {
			return nil
		}
		principals = append(principals, p.principal(what, s))
	}
	if !increasing(stored, comparePrincipals) {
		p.fail("%ss are not strictly increasing by principal", what)
	}
	return principals
}

// constraints validates each stored definition through the model and records it in keys. Foreign keys are bound
// once every table is known, because one may reference its own table or a later one. A constraint ID is unique in
// the whole snapshot, not only its table.
func (p *parser) constraints(stored []*pb.Constraint, keys map[string]*pb.Constraint) []model.Constraint {
	constraints := make([]model.Constraint, 0, len(stored))
	names := make(map[string]bool, len(stored))
	primary := false
	for i, c := range stored {
		if p.err != nil {
			return nil
		}
		frozen, err := model.FreezeConstraint(p.ctx, c)
		if err != nil {
			p.err = fmt.Errorf("constraint %d: %w", i, err)
			return nil
		}
		if names[c.GetName()] {
			p.fail("constraint name repeats another constraint's")
		}
		names[c.GetName()] = true
		if p.ids[c.GetId()] {
			p.fail("constraint ID repeats another constraint's in the snapshot")
		}
		p.ids[c.GetId()] = true
		if _, ok := c.GetDefinition().(*pb.Constraint_PrimaryKey); ok {
			if primary {
				p.fail("table has more than one primary key")
			}
			primary = true
		}
		keys[c.GetId()] = c
		constraints = append(constraints, frozen)
	}
	if !increasing(stored, compareConstraints) {
		p.fail("constraints are not strictly increasing by ID")
	}
	return constraints
}

// indexes requires each descriptor to name a primary key, unique or foreign key constraint of its own table.
func (p *parser) indexes(stored []*storage.IndexDescriptor, keys map[string]*pb.Constraint) []model.IndexRef {
	indexes := make([]model.IndexRef, 0, len(stored))
	for _, d := range stored {
		if p.step(1); p.err != nil {
			return nil
		}
		id := p.uuid("index constraint ID", d.GetConstraintId())
		switch keys[id].GetDefinition().(type) {
		case *pb.Constraint_PrimaryKey, *pb.Constraint_Unique, *pb.Constraint_ForeignKey:
		default:
			p.fail("index descriptor does not name a key or foreign key constraint of its table")
		}
		indexes = append(indexes, model.IndexRef{
			ConstraintID: id,
			Manifest: model.ObjectRef{
				Location: p.location("index manifest location", d.GetManifestLocation()),
				Digest:   p.digest("index manifest SHA-256", d.GetManifestSha256()),
			},
		})
	}
	if !increasing(stored, compareIndexes) {
		p.fail("index descriptors are not strictly increasing by constraint ID")
	}
	return indexes
}

// foreignKeys requires each foreign key of t to reference a non-deferrable primary key or unique constraint of a
// table in the snapshot, possibly t itself, with as many child fields as the key has. Matching field types is left
// to whoever loads the schemas.
func (p *parser) foreignKeys(t *storage.CatalogTable) {
	for _, c := range t.GetConstraints() {
		fk := c.GetForeignKey()
		if p.err != nil || fk == nil {
			continue
		}
		parent := p.keys[fk.GetParentTableUuid()][fk.GetParentConstraintId()]
		var fields []int32
		switch d := parent.GetDefinition().(type) {
		case *pb.Constraint_PrimaryKey:
			fields = d.PrimaryKey.GetFieldIds()
		case *pb.Constraint_Unique:
			fields = d.Unique.GetFieldIds()
		default:
			p.fail("foreign key does not reference a key constraint of a table in the snapshot")
			continue
		}
		switch {
		case parent.GetDeferrable():
			p.fail("foreign key references a deferrable key")
		case len(fields) != len(fk.GetChildFieldIds()):
			p.fail("foreign key has %d child fields but its key has %d", len(fk.GetChildFieldIds()), len(fields))
		}
	}
}

// uuid requires s to be the canonical lowercase hex-and-dash text of a non-nil UUID.
func (p *parser) uuid(what, s string) string {
	p.id(what, s)
	return s
}

// id decodes the canonical lowercase hex-and-dash text of a non-nil UUID, or records a failure and returns the nil
// UUID.
func (p *parser) id(what, s string) uuid.UUID {
	id, ok := parseID[uuid.UUID](s)
	if !ok {
		p.fail("%s is not a canonical non-nil UUID", what)
	}
	return id
}

// digest decodes lowercase SHA-256 hex. The all-zero digest is a value like any other.
func (p *parser) digest(what, s string) model.Digest {
	var d model.Digest
	if !hexText.MatchString(s) {
		p.fail("%s is not lowercase SHA-256 hex", what)
		return d
	}
	if _, err := hex.Decode(d[:], []byte(s)); err != nil {
		p.fail("%s is not lowercase SHA-256 hex", what)
	}
	return d
}

// timestamp requires a valid timestamp in years 0001 through 9999. 0001-01-01T00:00:00Z is the zero time.Time.
func (p *parser) timestamp(what string, ts *timestamppb.Timestamp) time.Time {
	if ts == nil {
		p.fail("%s is unset", what)
		return time.Time{}
	}
	if err := ts.CheckValid(); err != nil {
		p.fail("%s is not a valid timestamp in years 0001 through 9999", what)
		return time.Time{}
	}
	return ts.AsTime()
}

func (p *parser) ref(what string, r *storage.Ref) model.ObjectRef {
	if r == nil {
		p.fail("%s is unset", what)
		return model.ObjectRef{}
	}
	return model.ObjectRef{Location: p.location(what+" location", r.GetLocation()), Digest: p.digest(what+" SHA-256", r.GetSha256())}
}

func (p *parser) principal(what string, s *pb.Principal) model.Principal {
	principal := model.Principal{Provider: s.GetProvider(), TenantID: s.GetTenantId(), SubjectID: s.GetSubjectId()}
	switch {
	case s == nil:
		p.fail("%s principal is unset", what)
	case principal.Provider == "" || principal.TenantID == "" || principal.SubjectID == "":
		p.fail("%s principal has an empty provider, tenant or subject", what)
	case principal.Provider == "entra":
		p.uuid(what+" principal tenant", principal.TenantID)
		p.uuid(what+" principal subject", principal.SubjectID)
	}
	return principal
}

// identifier requires an exact-case namespace or table name segment: nonempty UTF-8 without a slash or control
// character.
func (p *parser) identifier(what, s string) string {
	if s == "" || !utf8.ValidString(s) || strings.Contains(s, "/") || strings.ContainsFunc(s, unicode.IsControl) {
		p.fail("%s is not a valid identifier", what)
	}
	return s
}

// location requires a canonical az://<container>/<escaped-blob-name> URI: the blob name is nonempty UTF-8 without a
// leading or trailing slash, and escaping it again reproduces the text exactly. Scope and layout are the caller's.
func (p *parser) location(what, s string) string {
	rest, ok := strings.CutPrefix(s, "az://")
	container, escaped, found := strings.Cut(rest, "/")
	if !ok || !found || blobname.Container(container) != nil {
		p.fail("%s is not a canonical az:// location", what)
		return s
	}
	name, err := url.PathUnescape(escaped)
	if err != nil || name == "" || !utf8.ValidString(name) || strings.HasPrefix(name, "/") ||
		strings.HasSuffix(name, "/") || blobname.Escape(name) != escaped {
		p.fail("%s is not a canonical az:// location", what)
	}
	return s
}
