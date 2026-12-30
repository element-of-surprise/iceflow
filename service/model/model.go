// Package model owns dependency-neutral identities and immutable boundary values.
// Frozen protobuf wrappers never retain caller-owned messages or return their backing message.
package model

import (
	"slices"
	"time"
	"unicode/utf8"
	"uuid"

	"github.com/element-of-surprise/iceflow/internal/pagetie"
	"github.com/element-of-surprise/iceflow/internal/querybound"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/gostdlib/base/values/immutable"
	"github.com/gostdlib/base/values/sizes"
)

//go:generate go tool github.com/gostdlib/base/values/generators/tuple -p TableName namespace:string,name:string
//go:generate go tool github.com/gostdlib/base/values/generators/tuple -p ObjectKey location:string,digest:Digest
//go:generate go tool github.com/gostdlib/base/values/generators/tuple -p AttemptKey transaction:TransactionID,attempt:AttemptID
//go:generate go tool github.com/gostdlib/base/values/generators/tuple -p ConstraintKey table:TableID,constraint:string
//go:generate go tool github.com/gostdlib/base/values/generators/immutable -type Table -copy
//go:generate go tool github.com/gostdlib/base/values/generators/immutable -type CatalogSnapshot -copy
//go:generate go tool github.com/gostdlib/base/values/generators/union -n TransactionResult -t Committed,Uncommitted,Conflicted,Indeterminate
//go:generate go tool github.com/gostdlib/base/values/generators/union -n ExecutionResult -t Pending,ReadComplete,PublicationComplete

// TableID is a table's stable UUID. A table created under a dropped table's name gets a new TableID and inherits none
// of the dropped table's grants or constraints. The zero TableID is the nil UUID and names no table; ParseTableID
// accepts only a non-nil UUID's canonical lowercase text, which String returns.
type TableID uuid.UUID

// SnapshotID is a catalog snapshot's UUID. The zero SnapshotID is the nil UUID and names no snapshot.
type SnapshotID uuid.UUID

// TransactionID is a transaction's ID, the lowercase hex SHA-256 the catalog derives from its scope, the principal
// and the idempotency key. Retrying the same key as the same principal therefore names the same transaction. Every
// SHA-256, including all zeros, names a transaction, so only the empty TransactionID means none.
type TransactionID string

// Valid reports whether id is exactly a lowercase hexadecimal SHA-256, including the all-zero digest.
// It checks the representation only, not the transaction's existence or principal.
func (id TransactionID) Valid() bool {
	if len(id) != 2*len(Digest{}) {
		return false
	}
	for _, c := range id {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

// AttemptID numbers a transaction's attempts, strictly increasing from 1. Zero means no attempt.
type AttemptID uint64

// RegistrationID is the UUID of a lifetime registration in the catalog's registry. The zero RegistrationID is the nil
// UUID and names no registration.
type RegistrationID uuid.UUID

// GenerationID is a cluster generation's UUID. The zero GenerationID is the nil UUID and names no generation.
type GenerationID uuid.UUID

// NodeID is a cluster node's nonempty configured name. It is not a UUID and not a process identity: a replacement
// process may run under the same NodeID with a new incarnation.
type NodeID string

// Digest is a SHA-256 digest. Every value is a valid digest, including all zeros, so the zero Digest does not by
// itself mean that a digest is absent.
type Digest [32]byte

// Principal is an authenticated caller identity, compared exactly and ordered by (Provider, TenantID, SubjectID). A
// valid Principal has nonempty, valid UTF-8 fields; the zero Principal names no one.
type Principal struct {
	// Provider names the authentication provider that established the identity, such as "entra".
	Provider string
	// TenantID is the provider's tenant. For the "entra" provider it is a canonical lowercase non-nil UUID.
	TenantID string
	// SubjectID is the subject within the tenant. For the "entra" provider it is a canonical lowercase non-nil UUID.
	SubjectID string
}

// Validate checks p's representation: every field is nonempty valid UTF-8, and an "entra" principal's TenantID and
// SubjectID are canonical lowercase non-nil UUIDs. It does not authenticate anyone; only the provider that names
// itself in Provider establishes the identity. An invalid principal is a permanent InvalidArgument error.
func (p Principal) Validate(ctx context.Context) error {
	if err := validPrincipal(p); err != nil {
		return errors.ErrInvalidArgument(ctx, err)
	}
	return nil
}

// Owner identifies the process that owns a table's writes. A node ID or endpoint alone does not identify that
// process: a write requires the catalog entry and the linearizable Raft assignment to match every field but Endpoint.
// A configured cluster member's Owner describes only a candidate, so it leaves Generation and Epoch zero.
type Owner struct {
	// Node is the owner's nonempty node ID.
	Node NodeID
	// Incarnation is the owning process's incarnation, a canonical lowercase non-nil UUID. A replacement process under
	// the same node ID has a new one.
	Incarnation string
	// ReplicaID is the owner's nonzero Raft replica ID.
	ReplicaID uint64
	// Endpoint is the owner's nonempty client endpoint, to which a redirected write is sent.
	Endpoint string
	// Generation is the cluster generation the ownership belongs to. A table's owner is always in its snapshot's
	// cluster generation.
	Generation GenerationID
	// Epoch is the table's ownership epoch, which increments whenever the table changes owner or incarnation, within
	// or across generations. Zero is a valid epoch.
	Epoch uint64
}

// Wire returns a fresh protobuf encoding of the published owner, including its incarnation, generation and epoch.
func (o Owner) Wire() *pb.Owner {
	return &pb.Owner{NodeId: string(o.Node), ProcessIncarnation: o.Incarnation, ReplicaId: o.ReplicaID,
		Endpoint: o.Endpoint, Generation: o.Generation.String(), Epoch: o.Epoch}
}

// Grant is one table ACL entry: a principal and the permission it holds on the table.
type Grant struct {
	// Principal is the grantee.
	Principal Principal
	// Permission is the granted permission. A stored ACL holds only READ, WRITE and READ_WRITE.
	Permission pb.TablePermission
}

// NamespaceGrant delegates CREATE in one exact namespace to a principal. It permits creating tables there, not in
// any other namespace, and grants no authority over existing tables or grants.
type NamespaceGrant struct {
	// Namespace is the exact one-segment namespace covered, which need not have any tables yet.
	Namespace string
	// Principal is the grantee.
	Principal Principal
}

// ObjectRef references one immutable stored object by location and content digest. The zero ObjectRef stands for an
// absent reference. A reference with a Location is present even when its Digest is all zeros.
type ObjectRef struct {
	// Location is the object's canonical az:// location. Whether it lies within the catalog's scope and expected
	// layout is the reader's check.
	Location string
	// Digest is the SHA-256 of the object's exact bytes.
	Digest Digest
	// Size is the observed byte length. Persisted references carry only the location and digest, so it is runtime
	// enrichment: encoding a catalog snapshot omits it and decoding one leaves it zero. A zero Size therefore may mean
	// that the size is unknown, not that the object is empty.
	Size int64
}

// IndexRef references the immutable index manifest of one of a table's key or foreign key constraints.
type IndexRef struct {
	// ConstraintID is the ID of the PRIMARY KEY, UNIQUE or FOREIGN KEY constraint of the same table that the index
	// serves.
	ConstraintID string
	// Definition is the semantic digest of the constraint definition the index was built for. Like CodecVersion, it
	// comes from the referenced index manifest, not the persisted descriptor, which names only the constraint and
	// manifest. A decoded catalog snapshot leaves it zero until the manifest is loaded.
	Definition Digest
	// CodecVersion is the version of the index's key codec. It comes from the index manifest, which requires a
	// positive version, and is zero in a decoded catalog snapshot until the manifest is loaded.
	CodecVersion uint32
	// Manifest references the index manifest.
	Manifest ObjectRef
}

// Table is the mutable construction form of one table's catalog entry; Immutable converts it to the ImTable that a
// catalog snapshot holds. Its ACL, grant, constraint and index slices are sets that may be empty: a stored entry keeps
// them strictly increasing by principal or constraint ID whatever their order here, and a decoded entry holds them
// in that order.
type Table struct {
	// Name is the table's namespace and name, matched exactly, and its CatalogSnapshot.Tables key.
	Name TableName
	// ID is the table's stable UUID, unique within its snapshot.
	ID TableID
	// Metadata references the table's current Iceberg metadata file.
	Metadata ObjectRef
	// Owner is the table's current write owner, in its snapshot's cluster generation.
	Owner Owner
	// Schema is hydrated from the table's Iceberg metadata, which a catalog snapshot references rather than
	// duplicates. A decoded catalog snapshot leaves it as the zero Schema until the metadata is loaded.
	Schema Schema
	// ACL holds the principals' table permissions, at most one grant per principal. An empty ACL denies table access
	// to all but cluster administrators.
	ACL []Grant
	// RestoreGrants are the principals with RESTORE capability on this table ID. Restoring also requires WRITE, and
	// RESTORE permits no reads of the table's data.
	RestoreGrants []Principal
	// ReferenceGrants are the principals that may define foreign keys referencing this table's keys. They permit no
	// reads of its rows.
	ReferenceGrants []Principal
	// Constraints are the table's stored constraint definitions. A constraint's ID is unique within the snapshot and
	// its name within the table, and at most one is a primary key.
	Constraints []Constraint
	// Indexes reference the table's key and foreign key index manifests.
	Indexes []IndexRef
}

// CatalogSnapshot is the mutable construction form of a catalog version; Immutable converts it to the
// ImCatalogSnapshot that catalog APIs publish and return. Every snapshot has an ID, commit time, cluster Generation
// and GenerationProof. Sequence zero is the empty genesis snapshot: it has no parent, transaction, attempt, request or
// proposal digest, create grants or tables, and is the only snapshot with a GenesisValidation. Every later snapshot is
// a published one: it has a parent, transaction, attempt and request and proposal digests but no GenesisValidation,
// and its create grants and tables may be empty. Every table's owner is in the snapshot's Generation, and no two
// constraints in the snapshot share an ID.
//
// The fields a snapshot's variant does not have are zero. The digests it has may still be all zeros, and CommittedAt
// may be the zero time.Time, 0001-01-01T00:00:00Z, the earliest instant a snapshot record holds.
type CatalogSnapshot struct {
	// Version is the record format version; only 1 is supported.
	Version uint32
	// ID is the snapshot's ID.
	ID SnapshotID
	// ParentID is the ID of the snapshot this one succeeds.
	ParentID SnapshotID
	// Parent references the parent snapshot's record.
	Parent ObjectRef
	// Sequence is the snapshot's chain position; zero is genesis.
	Sequence uint64
	// CommittedAt is the commit time; zero is a valid instant.
	CommittedAt time.Time
	// Transaction is the transaction that published the snapshot.
	Transaction TransactionID
	// Attempt is the attempt that published the snapshot.
	Attempt AttemptID
	// RequestDigest is the publishing transaction's request digest.
	RequestDigest Digest
	// ProposalDigest is the publishing attempt's proposal digest.
	ProposalDigest Digest
	// Generation is the cluster generation every table owner is in.
	Generation GenerationID
	// GenerationProof references the immutable record of Generation.
	GenerationProof ObjectRef
	// GenesisValidation references the genesis validation receipt that admitted the empty genesis state. Only the
	// genesis snapshot has one.
	GenesisValidation ObjectRef
	// CreateGrants are distinct (namespace, principal) CREATE grants.
	CreateGrants []NamespaceGrant
	// Tables maps each table's own Name to its entry.
	Tables map[TableName]ImTable
}

// CurrentPointer is a decoded current-pointer record: it names the catalog's current snapshot and repeats the
// snapshot fields needed to check it, each of which must equal its snapshot's. The genesis variant sets only Version,
// SnapshotID, Snapshot and GenerationProof, so its Sequence is zero like its snapshot's and its Transaction, Attempt
// and digests are zero. The published variant sets every field, though its digests may be all zeros. The pointer's
// ETag is not part of the record; the view that read the pointer holds it.
type CurrentPointer struct {
	// Version is the current-pointer record's format version.
	Version uint32
	// SnapshotID is the ID of the current snapshot.
	SnapshotID SnapshotID
	// Snapshot references the current snapshot's record. Its Digest is the SHA-256 of the record's bytes and its Size
	// is unset.
	Snapshot ObjectRef
	// Sequence is the current snapshot's sequence.
	Sequence uint64
	// Transaction is the transaction that published the current snapshot; it is empty for genesis.
	Transaction TransactionID
	// Attempt is the attempt that published the current snapshot; it is zero for genesis.
	Attempt AttemptID
	// RequestDigest is the publishing transaction's request digest; it is zero for genesis.
	RequestDigest Digest
	// ProposalDigest is the publishing attempt's proposal digest; it is zero for genesis.
	ProposalDigest Digest
	// GenerationProof references the immutable record of the current snapshot's cluster generation.
	GenerationProof ObjectRef
}

// Query is a frozen query plan: a validated deep copy whose unspecified ordering defaults are filled in. The zero
// Query holds no plan.
type Query struct {
	// wire is the frozen plan. Only this value and its copies reference it, and nothing mutates it; it is nil for the
	// zero Query.
	wire *pb.QueryPlan
}

// Schema is a frozen table schema whose field identities and types are validated. The zero Schema holds no schema.
type Schema struct {
	// wire is the frozen schema. Only this value and its copies reference it, and nothing mutates it; it is nil for
	// the zero Schema.
	wire *pb.Schema
}

// ResultSchema is a frozen result schema whose column types are validated; its labels stay ordered and opaque. The
// zero ResultSchema holds no schema.
type ResultSchema struct {
	// wire is the frozen result schema. Only this value and its copies reference it, and nothing mutates it; it is nil
	// for the zero ResultSchema.
	wire *pb.ResultSchema
}

// Constraint is a frozen stored constraint definition, which carries its allocated UUID. The zero Constraint holds
// no definition.
type Constraint struct {
	// wire is the frozen definition. Only this value and its copies reference it, and nothing mutates it; it is nil
	// for the zero Constraint.
	wire *pb.Constraint
}

// Batch is a frozen batch of result rows whose widths and exact scalar types match its result schema. The zero Batch
// holds no rows.
type Batch struct {
	// wire is nil for the zero Batch. No reachable message is mutable; partitions may share frozen rows and schema.
	wire *pb.Batch
}

// Request is a frozen ExecuteTransaction request bound to the authenticated principal that made it. Its shape is
// validated and its declared sets normalized, but its deadline is the requested one: admission, not freezing,
// relates it to the clock. The zero Request is not frozen.
type Request struct {
	// principal is the authenticated principal bound when the request was frozen.
	principal Principal
	// wire is the frozen, normalized request. Only this value and its copies reference it, and nothing mutates it; it
	// is nil for the zero Request.
	wire *pb.ExecuteTransactionRequest
}

// FreezeQuery validates wire and owns a deep copy whose unspecified ordering defaults are filled in.
func FreezeQuery(ctx context.Context, wire *pb.QueryPlan) (Query, error) {
	owned, err := freeze(ctx, wire, normalizeQuery)
	return Query{wire: owned}, err
}

// FreezeCursorPlan checks the complete OpenCursorRequest's structure and inclusive encoded byte limit before
// copying and normalizing its query. It does not interpret the deadline, page limits or snapshot selector,
// authenticate the request or bound transport decoding. Every failure returns the zero Query.
func FreezeCursorPlan(ctx context.Context, wire *pb.OpenCursorRequest, bytes int64) (Query, error) {
	return freezeCursor(ctx, wire, wire.GetPlan(), bytes)
}

// FreezeStreamPlan is like [FreezeCursorPlan] but checks the complete ExecuteQueryRequest, including the outer
// message's structure and encoded overhead. Only the normalized query plan is copied and returned.
func FreezeStreamPlan(ctx context.Context, wire *pb.ExecuteQueryRequest, bytes int64) (Query, error) {
	return freezeCursor(ctx, wire, wire.GetQuery().GetPlan(), bytes)
}

// Wire returns an independent deep copy, or nil for the zero Query.
func (q Query) Wire() *pb.QueryPlan { return q.wire.CloneVT() }

// RowBound reports a known upper bound on successful output without copying the frozen query. It does not bound
// input work or imply that any rows must exist. An unknown bound, including for the zero Query, returns false.
func (q Query) RowBound() (uint64, bool) { return querybound.Rows(q.wire) }

// CheckOutput rejects an absent evaluator batch, excess rows, mismatched positional labels or known types,
// and invalid direct COUNT or total predicate cells without copying either frozen value.
// A live caller gets an internal error for an evaluator violation;
// observed cancellation is returned unchanged. Success does not establish that the query was evaluated correctly.
func (q Query) CheckOutput(ctx context.Context, batch Batch) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if q.wire == nil || batch.wire == nil {
		return errors.E(ctx, errors.CatInternal, errors.TypeInternal, errors.New("projection evaluator lacks a query or batch"))
	}
	if limit, ok := q.RowBound(); ok && uint64(batch.NumRows()) > limit {
		return errors.E(ctx, errors.CatInternal, errors.TypeInternal, errors.New("projection evaluator exceeded its output row bound"))
	}
	if err := querybound.CheckSchema(q.wire, batch.wire.Schema); err != nil {
		return errors.E(ctx, errors.CatInternal, errors.TypeInternal, err)
	}
	if err := querybound.ProjectedCells(q.wire).Check(ctx, batch.wire); err != nil {
		if stopped := ctx.Err(); stopped != nil {
			return stopped
		}
		return errors.E(ctx, errors.CatInternal, errors.TypeInternal, err)
	}
	return nil
}

// ScanTable returns the name of a single direct FROM table without copying the query. A join or a source-free
// query returns false. The name identifies a requested input, not a catalog binding or permission to read.
func (q Query) ScanTable() (TableName, bool) {
	t := q.wire.GetFrom().GetTable().GetTable()
	if t == nil {
		return TableName{}, false
	}
	return NewTableName(t.Namespace, t.Name), true
}

// FreezeSchema validates Iceberg user field identities, including nested declarations, and types, then owns a
// deep copy of wire. The highest 200 signed int32 field IDs are reserved for Iceberg metadata.
func FreezeSchema(ctx context.Context, wire *pb.Schema) (Schema, error) {
	owned, err := freeze(ctx, wire, validSchema)
	return Schema{wire: owned}, err
}

// Wire returns an independent deep copy, or nil for the zero Schema.
func (s Schema) Wire() *pb.Schema { return s.wire.CloneVT() }

// CheckConstraintFields requires every local field referenced by the frozen stored definitions to occur in s.
// Nested field IDs count as declared. For foreign keys it checks only child IDs; it does not resolve a parent,
// check type compatibility or establish that any row satisfies the definitions.
func (s Schema) CheckConstraintFields(ctx context.Context, constraints immutable.Slice[Constraint]) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.wire == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("missing schema for constraint field check"))
	}
	if constraints.Len() == 0 {
		return nil
	}
	fields := fieldIDs{}
	if err := schemaIDs(s.wire, fields); err != nil {
		return errors.ErrInvalidArgument(ctx, err)
	}
	for _, c := range constraints.All() {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !declaredConstraintFields(c.wire, fields) {
			return errors.ErrInvalidArgument(ctx, errors.New("constraint is missing or references an undeclared local field"))
		}
	}
	return ctx.Err()
}

// NumFields returns the number of top-level fields without copying them. The zero Schema reports zero.
func (s Schema) NumFields() int { return len(s.wire.GetFields()) }

// ProjectedField is a top-level field selected from a frozen schema.
type ProjectedField struct {
	// Position is the zero-based column position in the original schema.
	Position int
	// Field is a caller-owned deep copy, independent of the schema and every other selection.
	Field *pb.Field
}

// ProjectFields selects top-level stable IDs in request order, retaining duplicates. An empty selection succeeds;
// a missing ID returns nil, false. It scans the schema once without copying unrelated fields.
func (s Schema) ProjectFields(ids []int32) ([]ProjectedField, bool) {
	if len(ids) == 0 {
		return nil, true
	}
	positions := make(map[int32]int, len(ids))
	for _, id := range ids {
		positions[id] = -1
	}
	fields := s.wire.GetFields()
	left := len(positions)
	for i, f := range fields {
		if _, ok := positions[f.Id]; ok {
			positions[f.Id] = i
			left--
			if left == 0 {
				break
			}
		}
	}
	if left != 0 {
		return nil, false
	}
	out := make([]ProjectedField, len(ids))
	for i, id := range ids {
		pos := positions[id]
		out[i] = ProjectedField{pos, fields[pos].CloneVT()}
	}
	return out, true
}

// EncodedBytes returns the unframed protobuf size of the frozen schema without copying it.
func (s Schema) EncodedBytes() int { return s.wire.SizeVT() }

// MaterializedWire returns a caller-owned schema for a bounded flat compute input. Unlike [Schema.Wire],
// it requires a hydrated schema and checks the 64-field and 4 MiB encoded limits before making a copy.
// It neither validates individual types for an operation nor bounds native memory.
func (s Schema) MaterializedWire(ctx context.Context) (*pb.Schema, error) {
	if err := s.checkMaterialized(ctx); err != nil {
		return nil, err
	}
	return s.Wire(), nil
}

// FieldKind describes a direct table column without exposing its frozen field or any nested definition.
type FieldKind struct {
	// Primitive is UNSPECIFIED for a nonprimitive column; that column is still present in the lookup.
	Primitive pb.PrimitiveType
	// Required reports the schema declaration, not non-nullability inferred from a constraint.
	Required bool
	// DecimalOrFixed distinguishes these exact scalar types from nested fields. It does not establish type equality.
	DecimalOrFixed bool
	// FixedBytes is the declared width of a fixed binary column, zero for every other type.
	FixedBytes uint32
	// Precision is the declared decimal precision, zero for every other type.
	Precision uint32
	// Scale is the declared decimal scale, meaningful only when Precision is nonzero.
	Scale uint32
}

// MaterializedKinds returns caller-owned top-level field kinds keyed by stable ID, under the same schema limits as
// [Schema.MaterializedWire]. It neither copies nested definitions nor establishes that a type is a supported key.
func (s Schema) MaterializedKinds(ctx context.Context) (map[int32]FieldKind, error) {
	if err := s.checkMaterialized(ctx); err != nil {
		return nil, err
	}
	kinds := make(map[int32]FieldKind, s.NumFields())
	for _, field := range s.wire.Fields {
		d := field.Type.GetDecimal()
		kinds[field.Id] = FieldKind{Primitive: field.Type.GetPrimitive(), Required: field.Required,
			DecimalOrFixed: d != nil || field.Type.GetFixedBytes() != 0, FixedBytes: field.Type.GetFixedBytes(),
			Precision: d.GetPrecision(), Scale: d.GetScale()}
	}
	if err := ctx.Err(); err != nil {
		return nil, boundaryError(ctx, err)
	}
	return kinds, nil
}

// checkMaterialized enforces hydration and the shared flat compute schema limits before projecting or copying fields.
func (s Schema) checkMaterialized(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return boundaryError(ctx, err)
	}
	if s.wire == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("materialized relation requires a hydrated schema"))
	}
	if s.NumFields() > 64 || s.EncodedBytes() > 4*sizes.MiB {
		return errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted,
			errors.Join(errors.New("materialized schema exceeds field or byte limit"), errors.ErrPermanent))
	}
	return nil
}

// Equal compares the full frozen schema, including field order, identities and types, without copying it.
// Two zero schemas are equal; a zero schema is not equal to any hydrated schema.
func (s Schema) Equal(other Schema) bool { return s.wire == other.wire || s.wire.EqualVT(other.wire) }

// FreezeResultSchema validates column types and owns a deep copy; labels stay ordered and opaque.
func FreezeResultSchema(ctx context.Context, wire *pb.ResultSchema) (ResultSchema, error) {
	owned, err := freeze(ctx, wire, validResultSchema)
	return ResultSchema{wire: owned}, err
}

// Wire returns an independent deep copy, or nil for the zero ResultSchema.
func (s ResultSchema) Wire() *pb.ResultSchema { return s.wire.CloneVT() }

// NumColumns returns the physical width without copying column labels or types. The zero ResultSchema has width zero.
func (s ResultSchema) NumColumns() int { return len(s.wire.GetColumns()) }

// Equal compares ordered column labels and types without copying either schema. Two zero schemas compare equal.
func (s ResultSchema) Equal(other ResultSchema) bool { return s.wire.EqualVT(other.wire) }

// MatchesTable reports whether the frozen result has the table schema's exact ordered field names and types.
// Unset schemas never match. Result columns carry neither field IDs nor requiredness, so agreement is not
// evidence of table identity, non-NULL rows or snapshot provenance. It copies neither schema.
func (s ResultSchema) MatchesTable(table Schema) bool {
	if s.wire == nil || table.wire == nil || s.NumColumns() != table.NumFields() {
		return false
	}
	for i, f := range table.wire.Fields {
		c := s.wire.Columns[i]
		if c.Label != f.Name || !c.Type.EqualVT(f.Type) {
			return false
		}
	}
	return true
}

// FreezeConstraint validates a stored definition, which already carries its allocated UUID.
func FreezeConstraint(ctx context.Context, wire *pb.Constraint) (Constraint, error) {
	owned, err := freeze(ctx, wire, func(c *pb.Constraint) error { return normalizeConstraint(c, false) })
	return Constraint{wire: owned}, err
}

// Wire returns an independent deep copy, or nil for the zero Constraint.
func (c Constraint) Wire() *pb.Constraint { return c.wire.CloneVT() }

// ID returns the stored definition's stable constraint ID without copying its expression, or "" for a zero Constraint.
func (c Constraint) ID() string { return c.wire.GetId() }

// ConstraintTiming contains only the declaration facts needed to schedule a stored rule's row check.
type ConstraintTiming struct {
	// Deferrable permits a request-local override to defer the check.
	Deferrable bool
	// InitiallyDeferred is the declared mode before any override.
	InitiallyDeferred bool
	// Primary distinguishes a primary key, whose NULL check is never deferred.
	Primary bool
	// Foreign distinguishes a foreign key's parent-existence check from a local row check.
	Foreign bool
}

// Timing returns scalar declaration facts without copying the rule or interpreting request-local overrides.
// A zero Constraint returns zero facts, not a valid rule or a scheduling decision.
func (c Constraint) Timing() ConstraintTiming {
	w := c.wire
	return ConstraintTiming{Deferrable: w.GetDeferrable(), InitiallyDeferred: w.GetInitiallyDeferred(),
		Primary: w.GetPrimaryKey() != nil, Foreign: w.GetForeignKey() != nil}
}

// ImmediateNonNullFields yields the field IDs of a non-deferrable NOT NULL or PRIMARY KEY in definition order,
// without copying the definition or exposing its storage. Other constraints and the zero value yield nothing.
// The declaration alone does not establish that stored rows satisfy it.
func (c Constraint) ImmediateNonNullFields(yield func(int32) bool) {
	if c.wire.GetDeferrable() {
		return
	}
	if n := c.wire.GetNotNull(); n != nil {
		yield(n.FieldId)
		return
	}
	for _, id := range c.wire.GetPrimaryKey().GetFieldIds() {
		if !yield(id) {
			return
		}
	}
}

// DeleteReference returns a stored foreign key's canonical parent table UUID and normalized ON DELETE action
// without copying its definition. A non-FK or zero Constraint returns "", the unspecified action and false.
// This projection neither resolves the parent nor binds its referenced key.
func (c Constraint) DeleteReference() (string, pb.ReferenceAction, bool) {
	fk := c.wire.GetForeignKey()
	return fk.GetParentTableUuid(), fk.GetOnDelete(), fk != nil
}

// UpdateReference returns a stored FK's parent table UUID, referenced key ID and ON UPDATE action without
// copying the definition. For any other constraint it returns empty IDs, the unspecified action and false.
// The projection does not bind fields or establish that a referenced value changed.
func (c Constraint) UpdateReference() (string, string, pb.ReferenceAction, bool) {
	fk := c.wire.GetForeignKey()
	return fk.GetParentTableUuid(), fk.GetParentConstraintId(), fk.GetOnUpdate(), fk != nil
}

// ValidateLiteral checks a borrowed scalar's wire bounds, logical type and selected value without taking ownership.
// The caller must not mutate it during validation or rely on this check after any mutation. A typed NULL is valid;
// this function checks neither a destination's type or requiredness nor an expression engine's supported types.
// Standalone text and binary pay the same expanded payload bound as nested values; fixed binary must also match its width.
// A primitive NULL must still name a declared type and carry a present, field-free NULL marker.
// Cancellation observed after successful validation is returned instead of success.
func ValidateLiteral(ctx context.Context, wire *pb.Scalar) error {
	// These scalar arms have no recursive edges.
	leaf := false
	switch v := wire.GetValue().(type) {
	case *pb.Scalar_Null:
		if k, ok := wire.GetType().GetKind().(*pb.DataType_Primitive); ok && k != nil &&
			k.Primitive != pb.PrimitiveType_PRIMITIVE_TYPE_UNSPECIFIED && k.Primitive.Descriptor().Values().ByNumber(k.Primitive.Number()) != nil &&
			v != nil && v.Null != nil && len(v.Null.ProtoReflect().GetUnknown()) == 0 &&
			len(wire.ProtoReflect().GetUnknown()) == 0 && len(wire.Type.ProtoReflect().GetUnknown()) == 0 {
			if err := ctx.Err(); err != nil {
				return boundaryError(ctx, err)
			}
			return nil
		}
	case *pb.Scalar_Integer:
		leaf = v != nil
	case *pb.Scalar_Temporal:
		leaf = v != nil
	case *pb.Scalar_Uuid:
		leaf = v != nil
	case *pb.Scalar_Text:
		leaf = v != nil
	case *pb.Scalar_Binary:
		leaf = v != nil
	}
	if leaf {
		matches := false
		switch k := wire.GetType().GetKind().(type) {
		case *pb.DataType_Primitive:
			matches = k != nil && primitiveValue(k.Primitive, wire.Value, false)
		case *pb.DataType_FixedBytes:
			v, ok := wire.Value.(*pb.Scalar_Binary)
			matches = k != nil && k.FixedBytes != 0 && ok && uint64(len(v.Binary)) == uint64(k.FixedBytes)
		}
		if matches && len(wire.ProtoReflect().GetUnknown()) == 0 && len(wire.Type.ProtoReflect().GetUnknown()) == 0 {
			switch wire.Value.(type) {
			case *pb.Scalar_Text, *pb.Scalar_Binary:
				if err := ctx.Err(); err != nil {
					return boundaryError(ctx, err)
				}
				if len(wire.GetText()) > MaxExpandedPayloadBytes || len(wire.GetBinary()) > MaxExpandedPayloadBytes {
					return errors.ErrInvalidArgument(ctx, errors.New("scalar exceeds expanded payload limit"))
				}
				if !utf8.ValidString(wire.GetText()) {
					return errors.ErrInvalidArgument(ctx, errors.New("string scalar is not valid UTF-8"))
				}
			}
			if err := ctx.Err(); err != nil {
				return boundaryError(ctx, err)
			}
			return nil
		}
	}
	if err := prewalk(ctx, wire.ProtoReflect()); err != nil {
		return boundaryError(ctx, err)
	}
	if err := validScalar(wire, false); err != nil {
		return errors.ErrInvalidArgument(ctx, err)
	}
	if err := ctx.Err(); err != nil {
		return boundaryError(ctx, err)
	}
	return nil
}

// ValidateBatch checks a borrowed batch's structural limits, schema, row widths and exact scalar types without
// copying or retaining it. The caller must not mutate it during validation or rely on the result after mutation.
// Call [FreezeBatch] instead to retain an immutable batch.
func ValidateBatch(ctx context.Context, wire *pb.Batch) error {
	if err := prewalk(ctx, wire.ProtoReflect()); err != nil {
		return boundaryError(ctx, err)
	}
	if err := validBatch(wire); err != nil {
		return errors.ErrInvalidArgument(ctx, err)
	}
	return ctx.Err()
}

// FreezeBatch validates row widths and exact scalar types against the result schema, then owns a deep copy.
func FreezeBatch(ctx context.Context, wire *pb.Batch) (Batch, error) {
	owned, err := freeze(ctx, wire, validBatch)
	return Batch{wire: owned}, err
}

// FreezeBoundedBatch is [FreezeBatch] with a required positive encoded byte limit. After the structural checks
// and before cloning, it measures the whole protobuf, including the schema and every occurrence of shared rows.
// An oversized batch returns permanent ResourceExhausted and no image. This is not a transport or memory limit.
func FreezeBoundedBatch(ctx context.Context, wire *pb.Batch, bytes int) (Batch, error) {
	if bytes <= 0 {
		return Batch{}, errors.ErrInvalidArgument(ctx, errors.New("batch requires a positive byte limit"))
	}
	if err := prewalk(ctx, wire.ProtoReflect()); err != nil {
		return Batch{}, boundaryError(ctx, err)
	}
	if wire.SizeVT() > bytes {
		return Batch{}, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted,
			errors.Join(errors.New("batch exceeds its encoded byte limit"), errors.ErrPermanent))
	}
	owned, err := ownValidated(ctx, wire, validBatch)
	return Batch{wire: owned}, err
}

// Wire returns an independent deep copy, or nil for the zero Batch.
func (b Batch) Wire() *pb.Batch { return b.wire.CloneVT() }

// ResultSchema returns the frozen ordered columns without copying or retaining the batch's rows.
// The zero Batch returns the zero ResultSchema.
func (b Batch) ResultSchema() ResultSchema { return ResultSchema{wire: b.wire.GetSchema()} }

// NumRows returns the number of frozen rows without copying their values. The zero Batch reports zero.
func (b Batch) NumRows() int { return len(b.wire.GetRows()) }

// EncodedBytes returns the unframed protobuf size, including the schema, without copying the frozen rows.
// The zero Batch reports zero.
func (b Batch) EncodedBytes() int { return b.wire.SizeVT() }

// Cell returns an independent copy of one scalar, including its type and any binary payload, without copying
// the schema, other columns or neighboring rows. Positions are zero-based in the frozen batch's physical order.
// A SQL NULL is a typed scalar; an absent position or cancellation observed before or after copying returns no scalar.
func (b Batch) Cell(ctx context.Context, row, column int) (*pb.Scalar, error) {
	v, err := b.cell(ctx, row, column)
	if err != nil {
		return nil, err
	}
	owned := v.CloneVT()
	if err := ctx.Err(); err != nil {
		return nil, boundaryError(ctx, err)
	}
	return owned, nil
}

// TextBinaryBytes returns the byte length of a text or binary value (including fixed binary) without copying it.
// NULL and other scalar variants report zero. It checks cancellation before looking up the position.
func (b Batch) TextBinaryBytes(ctx context.Context, row, column int) (int, error) {
	v, err := b.cell(ctx, row, column)
	if err != nil {
		return 0, err
	}
	return len(v.GetText()) + len(v.GetBinary()), nil
}

// cell borrows one scalar from the frozen batch for internal read-only access.
func (b Batch) cell(ctx context.Context, row, column int) (*pb.Scalar, error) {
	if err := ctx.Err(); err != nil {
		return nil, boundaryError(ctx, err)
	}
	if row < 0 || row >= b.NumRows() || column < 0 || column >= len(b.wire.Rows[row].Values) {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("batch cell position out of range"))
	}
	return b.wire.Rows[row].Values[column], nil
}

// CursorPageBytes returns the encoded protobuf size of the complete FetchCursorResponse containing this batch,
// page number and EOF flag, without copying the rows. It excludes transport framing and compression.
func (b Batch) CursorPageBytes(page uint64, eof bool) int64 {
	return int64((&pb.FetchCursorResponse{Page: page, Batch: b.wire, Eof: eof}).SizeVT())
}

// Partition returns the marked and unmarked rows, respectively, in their original order with the full schema on
// both results, even when either is empty. The mask is borrowed only during the call. A zero batch or a missing
// or wrong-length mask is permanent InvalidArgument. Observed cancellation returns two zero batches, never a
// partial partition.
// A uniform mask can reuse the whole frozen input. Mixed results share frozen rows and schema, but neither
// retains the other side's row pointers. [Batch.Wire] still gives independent copies.
func (b Batch) Partition(ctx context.Context, marked []bool) (Batch, Batch, error) {
	return b.partition(ctx, marked, true, true)
}

// SelectMarked returns only the rows whose positional mark equals value, in input order with the original schema.
// Like [Batch.Partition], it requires an explicit mark for every row, including a non-nil empty mask for empty
// input. It never allocates the opposite result. The caller retains its mask; errors return no batch.
func (b Batch) SelectMarked(ctx context.Context, marked []bool, value bool) (Batch, error) {
	yes, no, err := b.partition(ctx, marked, value, !value)
	if value {
		return yes, err
	}
	return no, err
}

// SelectPositions returns the specified zero-based rows in caller order with the original schema. Positions
// are borrowed only for this call; nil or empty selects no rows. A full selection in input order reuses the frozen
// batch; other selections own their row pointer slice and share only immutable rows and schema. Duplicate positions
// are refused so selection cannot amplify the frozen image. A zero batch, an invalid
// position or observed cancellation returns no batch.
func (b Batch) SelectPositions(ctx context.Context, positions []int) (Batch, error) {
	if err := ctx.Err(); err != nil {
		return Batch{}, boundaryError(ctx, err)
	}
	if b.wire == nil || len(positions) > b.NumRows() {
		return Batch{}, errors.ErrInvalidArgument(ctx, errors.New("row selection requires a frozen batch and distinct positions"))
	}
	var rows []*pb.Row
	if len(positions) != b.NumRows() {
		rows = make([]*pb.Row, len(positions))
	}
	descending := len(positions) > 1 && positions[0] > positions[len(positions)-1]
	ordered := true
	for i, pos := range positions {
		if err := ctx.Err(); err != nil {
			return Batch{}, boundaryError(ctx, err)
		}
		if pos < 0 || pos >= b.NumRows() {
			return Batch{}, errors.ErrInvalidArgument(ctx, errors.New("row selection contains an invalid or repeated position"))
		}
		if i > 0 && (pos == positions[i-1] || (pos < positions[i-1]) != descending) {
			ordered = false
		}
		if rows == nil {
			if pos == i {
				continue
			}
			rows = make([]*pb.Row, len(positions))
			copy(rows, b.wire.Rows[:i])
		}
		rows[i] = b.wire.Rows[pos]
	}
	if !ordered {
		// Dense permutations use one bit per input row; sparse selections need space only for requested positions.
		var bits []uint64
		var sparse map[int]bool
		if words := (b.NumRows()-1)/64 + 1; words <= len(positions) {
			bits = make([]uint64, words)
		} else {
			sparse = make(map[int]bool, len(positions))
		}
		for _, pos := range positions {
			if err := ctx.Err(); err != nil {
				return Batch{}, boundaryError(ctx, err)
			}
			if bits != nil {
				word, mask := pos/64, uint64(1)<<(pos%64)
				if bits[word]&mask == 0 {
					bits[word] |= mask
					continue
				}
			} else if !sparse[pos] {
				sparse[pos] = true
				continue
			}
			return Batch{}, errors.ErrInvalidArgument(ctx, errors.New("row selection contains an invalid or repeated position"))
		}
	}
	if err := ctx.Err(); err != nil {
		return Batch{}, boundaryError(ctx, err)
	}
	if rows == nil {
		return b, nil
	}
	return Batch{wire: &pb.Batch{Schema: b.wire.Schema, Rows: rows}}, nil
}

// partition builds just the requested sides of a validated selection. An unset side retains no row slice.
func (b Batch) partition(ctx context.Context, marked []bool, keepYes, keepNo bool) (Batch, Batch, error) {
	if err := ctx.Err(); err != nil {
		return Batch{}, Batch{}, boundaryError(ctx, err)
	}
	if b.wire == nil || marked == nil || len(marked) != b.NumRows() {
		return Batch{}, Batch{}, errors.ErrInvalidArgument(ctx, errors.New("batch partition requires one explicit mark per row"))
	}
	n := 0
	for _, mark := range marked {
		if err := ctx.Err(); err != nil {
			return Batch{}, Batch{}, boundaryError(ctx, err)
		}
		if mark {
			n++
		}
	}
	if err := ctx.Err(); err != nil {
		return Batch{}, Batch{}, boundaryError(ctx, err)
	}
	side := func(want bool, count int) Batch {
		if !want {
			return Batch{}
		}
		if count == len(marked) {
			return b
		}
		if count == 0 {
			return Batch{wire: &pb.Batch{Schema: b.wire.Schema}}
		}
		return Batch{wire: &pb.Batch{Schema: b.wire.Schema, Rows: make([]*pb.Row, 0, count)}}
	}
	yes, no := side(keepYes, n), side(keepNo, len(marked)-n)
	if n == 0 || n == len(marked) {
		return yes, no, nil
	}
	for i, row := range b.wire.Rows {
		if err := ctx.Err(); err != nil {
			return Batch{}, Batch{}, boundaryError(ctx, err)
		}
		if marked[i] && keepYes {
			yes.wire.Rows = append(yes.wire.Rows, row)
		} else if !marked[i] && keepNo {
			no.wire.Rows = append(no.wire.Rows, row)
		}
	}
	if err := ctx.Err(); err != nil {
		return Batch{}, Batch{}, boundaryError(ctx, err)
	}
	return yes, no, nil
}

// FreezeRequest validates the authenticated principal and request shape, then owns a normalized deep copy.
// CREATE and ADD fields must be Iceberg user IDs, and PROMOTE cannot target a compound type.
// CREATE constraint fields local to the new table must occur in its schema. This does not bind parent tables
// or type-check expressions against an overlay.
// It allocates no identities and leaves the deadline's relation to the clock to admission.
func FreezeRequest(ctx context.Context, principal Principal, wire *pb.ExecuteTransactionRequest) (Request, error) {
	if err := prewalk(ctx, wire.ProtoReflect()); err != nil {
		return Request{}, boundaryError(ctx, err)
	}
	return ownRequest(ctx, principal, wire)
}

// FreezeBoundedRequest is [FreezeRequest] with inclusive positive limits on the incoming operation count and
// protobuf-encoded bytes. It checks the count before walking the graph and its structure before calling SizeVT.
// Neither refusal clones the request. Normalization can change the encoded size; [Request.CheckLimits] checks
// that size separately. Neither check bounds transport decoding or process memory.
func FreezeBoundedRequest(ctx context.Context, p Principal, wire *pb.ExecuteTransactionRequest, operations int, bytes int64) (Request, error) {
	if err := ctx.Err(); err != nil {
		return Request{}, boundaryError(ctx, err)
	}
	if wire == nil || operations <= 0 || bytes <= 0 {
		return Request{}, errors.ErrInvalidArgument(ctx, errors.New("request and positive admission limits are required"))
	}
	if len(wire.Operations) > operations {
		return Request{}, requestLimit(ctx)
	}
	if err := prewalk(ctx, wire.ProtoReflect()); err != nil {
		return Request{}, boundaryError(ctx, err)
	}
	if int64(wire.SizeVT()) > bytes {
		return Request{}, requestLimit(ctx)
	}
	return ownRequest(ctx, p, wire)
}

// ownRequest checks the principal before copying structurally checked input and withholds a canceled normalization.
func ownRequest(ctx context.Context, principal Principal, wire *pb.ExecuteTransactionRequest) (Request, error) {
	if err := validPrincipal(principal); err != nil {
		return Request{}, errors.ErrInvalidArgument(ctx, err)
	}
	owned, err := ownValidated(ctx, wire, normalizeRequest)
	if err != nil {
		return Request{}, err
	}
	return Request{principal: principal, wire: owned}, nil
}

// Wire returns an independent deep copy, or nil for the zero Request.
func (r Request) Wire() *pb.ExecuteTransactionRequest { return r.wire.CloneVT() }

// CheckLimits checks a frozen request's operation count and protobuf-encoded size against inclusive positive limits.
// It makes no copy and does not authorize or admit the request. The size is not a bound on transport or native memory.
func (r Request) CheckLimits(ctx context.Context, operations int, bytes int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if r.wire == nil || operations <= 0 || bytes <= 0 {
		return errors.ErrInvalidArgument(ctx, errors.New("request and positive admission limits are required"))
	}
	if len(r.wire.Operations) > operations || int64(r.wire.SizeVT()) > bytes {
		return requestLimit(ctx)
	}
	return nil
}

// requestLimit refuses a request that cannot fit unchanged under the configured admission limits.
func requestLimit(ctx context.Context) error {
	return errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted,
		errors.Join(errors.New("transaction request exceeds configured admission limits"), errors.ErrPermanent))
}

// DeleteAt returns an independent copy of the validated DELETE at zero-based operation index, or nil if absent
// or another operation kind. No other request operations are copied. This is not authorization to delete.
func (r Request) DeleteAt(index int) *pb.Delete {
	return r.deleteAt(index).CloneVT()
}

// IsDeleteAt reports whether the zero-based position holds a DELETE without copying its predicate. It does not
// bind or authorize the target and does not require this to be the first mutation.
func (r Request) IsDeleteAt(index int) bool { return r.deleteAt(index) != nil }

// deleteAt borrows the frozen DELETE for internal selection, or returns nil when the position names no DELETE.
func (r Request) deleteAt(index int) *pb.Delete {
	ops := r.wire.GetOperations()
	if index < 0 || index >= len(ops) {
		return nil
	}
	return ops[index].GetDelete()
}

// UpdateAt returns an independent copy of the validated UPDATE at zero-based operation index, or nil if absent
// or another operation kind. No other request operations are copied. Its assignments are frozen in request order
// with positive, distinct target IDs, but neither bound to a schema nor type-checked. This is not authorization to
// update.
func (r Request) UpdateAt(index int) *pb.Update {
	return r.updateAt(index).CloneVT()
}

// UpdateTargetIDs returns the selected UPDATE's assignment field IDs in request order, or nil for another
// operation or an absent index. The caller owns the slice. No predicate or value expression is copied or bound.
func (r Request) UpdateTargetIDs(index int) []int32 {
	u := r.updateAt(index)
	if u == nil {
		return nil
	}
	ids := make([]int32, len(u.Assignments))
	for i, assignment := range u.Assignments {
		ids[i] = assignment.FieldId
	}
	return ids
}

// updateAt borrows the frozen UPDATE for internal selection, or returns nil if the index names no UPDATE.
func (r Request) updateAt(index int) *pb.Update {
	ops := r.wire.GetOperations()
	if index < 0 || index >= len(ops) {
		return nil
	}

	return ops[index].GetUpdate()
}

// SingleInlineMerge returns an owned copy of one keyed inline MERGE of the sole declared writer, with no reads,
// other operations or results. Nil rejects all other shapes, including legacy keyless requests. It does not
// resolve names, authorize a read or validate row or constraint semantics.
func (r Request) SingleInlineMerge() *pb.Merge {
	m, inline := r.selectedMerge()
	if !inline {
		return nil
	}
	return m.CloneVT()
}

// SingleQueryMerge returns an owned keyed MERGE whose source either names no relation and declares no reads, or
// directly scans the only explicitly declared read. The sole writer must be the MERGE target. A direct scan may
// paginate a single supported global aggregate row or use ORDER BY to cover the fields in each projected value.
// An ungrouped scan can instead order by a projected field null test or COALESCE with a signed integer fallback.
// Together, a field's null test and its field-first COALESCE with such a fallback also order the original field.
// A group page may order by all grouping fields or cover the projected fields and exact supported aggregate
// expressions, including null tests. Ordering by an aggregate's nullness does not order its non-NULL values.
// A literal-only projection needs no tie breaker: each qualifying row produces the same tuple.
// An explicit LIMIT 0 needs no ordering even with an offset.
// Neither permissions nor the query's result shape are established here.
func (r Request) SingleQueryMerge() *pb.Merge {
	m, inline := r.selectedMerge()
	if inline {
		return nil
	}
	return m.CloneVT()
}

// MergeSelection names the catalog inputs of a selected keyed MERGE without exposing its owned protobuf data.
type MergeSelection struct {
	// Target is the sole declared writer. Source is the declared direct scan or zero for inline or source-free input.
	Target, Source TableName
	// TableUUID and ConstraintID are the requested target-key coordinates, not evidence that the key exists.
	TableUUID, ConstraintID string
	// Inline distinguishes inline rows from a query, including a source-free query.
	Inline bool
}

// SelectMerge returns the coordinates of [Request.SingleInlineMerge] or [Request.SingleQueryMerge] without
// cloning rows, expressions or WHEN clauses. It checks request shape only; it binds no catalog key or permission.
func (r Request) SelectMerge() (MergeSelection, bool) {
	m, inline := r.selectedMerge()
	if m == nil {
		return MergeSelection{}, false
	}
	out := MergeSelection{Target: NewTableName(m.Table.Namespace, m.Table.Name), TableUUID: m.TargetKey.TableUuid,
		ConstraintID: m.TargetKey.ConstraintId, Inline: inline}
	if scan := m.Source.GetQuery().GetFrom().GetTable().GetTable(); scan != nil {
		out.Source = NewTableName(scan.Namespace, scan.Name)
	}
	return out, true
}

// selectedMerge borrows a frozen keyed operation after validating its complete source and read declaration.
// The flag is true only for inline input. A borrowed message must never escape or be modified.
func (r Request) selectedMerge() (*pb.Merge, bool) {
	m := r.soleMerge()
	if m.GetSource().GetRows() != nil && len(r.wire.GetReadSet()) == 0 {
		return m, true
	}
	q := m.GetSource().GetQuery()
	if q == nil {
		return nil, false
	}
	reads := r.wire.GetReadSet()
	if q.From == nil {
		if len(reads) != 0 {
			return nil, false
		}
	} else if t := q.From.GetTable().GetTable(); t == nil || len(reads) != 1 || compareTables(reads[0], t) != 0 ||
		!stableScanPage(q) {
		return nil, false
	}
	return m, false
}

// stableScanPage accepts unsliced and empty scans, constant tuples, a single ungrouped aggregate row, or a flat page
// ordered by every projected stable-ID field with the same binding, including those inside nested scalar expressions.
// On an ungrouped scan, an exact scalar sort expression determines its result. Ordering NOT of a Boolean field
// also determines the field, as does ordinary equality or inequality with a present Boolean literal on either side:
// true, false and NULL remain three distinct sort values. An injective signed operation
// recognized by [pagetie.IntegerField] retains its field even when a tie is cut. A Boolean or signed field coalesced
// with typed NULL on either side also determines the field itself. A field-first non-NULL fallback needs a separate
// ordering on that field's nullness to distinguish NULL from the fallback value. A null-safe comparison to a
// typed NULL on either side supplies that nullness key, not the field's value. This inferred coverage does not
// replace or conflict with explicitly ordered fields.
// In an explicit group page, ordering every group field determines every supported aggregate. A partial key
// suffices if each projected value is determined by ordered group fields, literals or an exactly ordered aggregate
// expression. An aggregate null test orders its Boolean result, not the aggregate's underlying value.
// HAVING filters groups before pagination and provides no ordering of its own.
// Ties agree for the materialized compiler's comparable field types. It does not bind types or authorize the scan.
func stableScanPage(q *pb.QueryPlan) bool {
	if q.GetLimit() == 0 && (q.Limit != nil || q.Offset == 0) {
		return true
	}
	if len(q.Select) == 0 {
		return false
	}
	type orderKey struct {
		field   *pb.ColumnReference
		grouped bool
	}
	keys := make(map[int32]orderKey)
	type sortField struct {
		binding string
		id      int32
	}
	// Two independent observations determine the original field: its presence and its value when present.
	const presence, whenPresent = 1, 2
	observations := make(map[sortField]int)
	var ranking []*pb.Call
	var scalarOrder []*pb.Call
	for _, o := range q.OrderBy {
		c := o.GetExpression().GetCall()
		if stableAggregateOutput(c) {
			ranking = append(ranking, c)
			continue
		}
		field := o.GetExpression().GetColumn()
		if len(q.GroupBy) == 0 && q.Having == nil && stableScalarOrder(c) {
			scalarOrder = append(scalarOrder, c)
			component := c.Arguments[0].GetColumn()
			var fact int
			switch c.Function {
			case pb.Function_FUNCTION_NOT:
				field = component
			case pb.Function_FUNCTION_EQUAL, pb.Function_FUNCTION_NOT_EQUAL:
				for i, arg := range c.Arguments {
					if _, ok := arg.GetLiteral().GetValue().(*pb.Scalar_Boolean); ok {
						component, fact = c.Arguments[1-i].GetColumn(), presence|whenPresent
					}
				}
			case pb.Function_FUNCTION_IS_DISTINCT_FROM, pb.Function_FUNCTION_IS_NOT_DISTINCT_FROM:
				for i, arg := range c.Arguments {
					switch arg.GetLiteral().GetValue().(type) {
					case *pb.Scalar_Null:
						component, fact = c.Arguments[1-i].GetColumn(), presence
					case *pb.Scalar_Boolean:
						component, fact = c.Arguments[1-i].GetColumn(), whenPresent
					}
				}
			case pb.Function_FUNCTION_IS_NULL, pb.Function_FUNCTION_IS_NOT_NULL:
				fact = presence
			case pb.Function_FUNCTION_COALESCE:
				fact = whenPresent
				for i, arg := range c.Arguments {
					if arg.GetLiteral().GetNull() != nil {
						field = c.Arguments[1-i].GetColumn()
					}
				}
			default:
				if f := pagetie.IntegerField(c).GetColumn(); f != nil {
					observations[sortField{f.Binding, f.GetFieldId()}] = presence | whenPresent
				}
			}
			if field == nil && fact != 0 && component.GetFieldId() > 0 {
				k := sortField{component.Binding, component.GetFieldId()}
				observations[k] |= fact
			}
			if field == nil {
				continue
			}
		}
		if field.GetFieldId() <= 0 {
			return false
		}
		if prev := keys[field.GetFieldId()].field; prev != nil && !prev.EqualVT(field) {
			return false
		}
		keys[field.GetFieldId()] = orderKey{field: field}
	}
	if len(keys) == 0 && len(scalarOrder) == 0 && len(q.GroupBy) == 0 {
		literal := func(e *pb.Expression) bool { return e.GetLiteral() != nil }
		for _, p := range q.Select {
			e := p.GetExpression()
			if !stableAggregateOutput(e.GetCall()) && !stablePageValue(e, literal) {
				return false
			}
		}
		return true
	}
	if len(q.GroupBy) == 0 && (q.Having != nil || len(ranking) != 0) {
		// Direct input fields cannot order an implicit global group.
		return false
	}
	covered := func(e *pb.Expression) bool {
		if call := e.GetCall(); call != nil && slices.ContainsFunc(scalarOrder, call.EqualVT) {
			return true
		}
		field := e.GetColumn()
		id := field.GetFieldId()
		return e.GetLiteral() != nil || id > 0 && (field.EqualVT(keys[id].field) || observations[sortField{field.Binding, id}] == presence|whenPresent)
	}
	groupKeys := 0
	complete := true
	for _, key := range q.GroupBy {
		if key.GetColumn().GetFieldId() <= 0 {
			return false
		}
		if !covered(key) {
			complete = false
		} else if id := key.GetColumn().GetFieldId(); !keys[id].grouped {
			groupKeys++
			keys[id] = orderKey{field: key.GetColumn(), grouped: true}
		}
	}
	if !complete && groupKeys != len(keys) {
		return false
	}
	for _, p := range q.Select {
		e := p.GetExpression()
		if c := e.GetCall(); len(q.GroupBy) != 0 && stableAggregateOutput(c) {
			if complete || slices.ContainsFunc(ranking, c.EqualVT) {
				continue
			}
		}
		if !stablePageValue(e, covered) {
			return false
		}
	}
	return true
}

// stableScalarOrder recognizes sort expressions with an exact Boolean or signed integer result. A typed fallback
// on either side fixes the COALESCE result type because the compiler rejects arguments of different types. Arithmetic
// and comparisons on scalar inputs determine the computed result only; neither operand need be determined by it.
func stableScalarOrder(c *pb.Call) bool {
	switch c.GetFunction() {
	case pb.Function_FUNCTION_NOT, pb.Function_FUNCTION_IS_NULL, pb.Function_FUNCTION_IS_NOT_NULL:
		return len(c.Arguments) == 1 && c.Arguments[0].GetColumn() != nil
	case pb.Function_FUNCTION_ADD, pb.Function_FUNCTION_SUBTRACT, pb.Function_FUNCTION_MULTIPLY, pb.Function_FUNCTION_DIVIDE,
		pb.Function_FUNCTION_EQUAL, pb.Function_FUNCTION_NOT_EQUAL, pb.Function_FUNCTION_LESS, pb.Function_FUNCTION_LESS_EQUAL,
		pb.Function_FUNCTION_GREATER, pb.Function_FUNCTION_GREATER_EQUAL, pb.Function_FUNCTION_IS_DISTINCT_FROM,
		pb.Function_FUNCTION_IS_NOT_DISTINCT_FROM:
		leaf := func(e *pb.Expression) bool { return e.GetLiteral() != nil || e.GetColumn().GetFieldId() > 0 }
		return len(c.Arguments) == 2 && stablePageValue(c.Arguments[0], leaf) && stablePageValue(c.Arguments[1], leaf)
	case pb.Function_FUNCTION_COALESCE:
		if len(c.Arguments) != 2 {
			return false
		}
		for i, arg := range c.Arguments {
			k := arg.GetLiteral().GetType().GetPrimitive()
			switch k {
			case pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN, pb.PrimitiveType_PRIMITIVE_TYPE_INT32, pb.PrimitiveType_PRIMITIVE_TYPE_INT64:
				return c.Arguments[1-i].GetColumn() != nil
			}
		}
	}
	return false
}

// stableAggregateOutput recognizes a direct aggregate or a single null test on one, without stripping the test
// from the expression used for exact ordering comparisons.
func stableAggregateOutput(c *pb.Call) bool {
	switch c.GetFunction() {
	case pb.Function_FUNCTION_IS_NULL, pb.Function_FUNCTION_IS_NOT_NULL:
		return len(c.Arguments) == 1 && stableAggregate(c.Arguments[0].GetCall())
	}
	return stableAggregate(c)
}

// stableAggregate recognizes order-independent field aggregates, INT32 literal sums and literal COUNT, MIN and MAX.
// FreezeRequest checked arity; the materialized compiler still binds the arguments and checks their types.
func stableAggregate(c *pb.Call) bool {
	switch c.GetFunction() {
	case pb.Function_FUNCTION_SUM:
		return len(c.Arguments) == 1 && (c.Arguments[0].GetColumn() != nil ||
			c.Arguments[0].GetLiteral().GetType().GetPrimitive() == pb.PrimitiveType_PRIMITIVE_TYPE_INT32)
	case pb.Function_FUNCTION_MIN, pb.Function_FUNCTION_MAX:
		return len(c.Arguments) == 1 && (c.Arguments[0].GetColumn() != nil || c.Arguments[0].GetLiteral() != nil)
	case pb.Function_FUNCTION_COUNT:
		for _, arg := range c.Arguments {
			if arg.GetColumn() == nil && arg.GetLiteral() == nil {
				return false
			}
		}
		return true
	}
	return false
}

// stablePageValue checks that ordering determines a frozen projection, either directly or through deterministic
// scalar operations on covered values. Freezing bounded expression depth; the compiler still checks operand types
// and evaluation can fail (for example on integer overflow).
func stablePageValue(e *pb.Expression, covered func(*pb.Expression) bool) bool {
	if covered(e) {
		return true
	}
	call := e.GetCall()
	switch call.GetFunction() {
	case pb.Function_FUNCTION_AND, pb.Function_FUNCTION_OR, pb.Function_FUNCTION_NOT,
		pb.Function_FUNCTION_ADD, pb.Function_FUNCTION_SUBTRACT, pb.Function_FUNCTION_MULTIPLY, pb.Function_FUNCTION_DIVIDE,
		pb.Function_FUNCTION_COALESCE, pb.Function_FUNCTION_IS_NULL, pb.Function_FUNCTION_IS_NOT_NULL,
		pb.Function_FUNCTION_EQUAL, pb.Function_FUNCTION_NOT_EQUAL, pb.Function_FUNCTION_LESS, pb.Function_FUNCTION_LESS_EQUAL,
		pb.Function_FUNCTION_GREATER, pb.Function_FUNCTION_GREATER_EQUAL, pb.Function_FUNCTION_IS_DISTINCT_FROM,
		pb.Function_FUNCTION_IS_NOT_DISTINCT_FROM:
		for _, arg := range call.Arguments {
			if !stablePageValue(arg, covered) {
				return false
			}
		}
	default:
		return false
	}
	return true
}

// soleMerge borrows the only operation if it is keyed and targets the sole writer without requested results.
// Each source-specific accessor checks its own read-set contract.
func (r Request) soleMerge() *pb.Merge {
	w := r.wire
	if len(w.GetOperations()) != 1 || len(w.GetWriteSet()) != 1 || len(w.GetResults()) != 0 {
		return nil
	}
	m := w.Operations[0].GetMerge()
	if m.GetTargetKey() == nil || m.GetTable() == nil || compareTables(w.WriteSet[0], m.Table) != 0 {
		return nil
	}
	return m
}

// SingleUpdateTarget returns the sole declared writer when the frozen request consists of one UPDATE of that
// table with no declared reads or results. It neither copies expressions nor resolves or authorizes the name.
func (r Request) SingleUpdateTarget() (TableName, bool) {
	w := r.wire
	if len(w.GetOperations()) != 1 || len(w.GetWriteSet()) != 1 || len(w.GetReadSet()) != 0 || len(w.GetResults()) != 0 {
		return TableName{}, false
	}
	t := w.GetOperations()[0].GetUpdate().GetTable()
	if t == nil || compareTables(w.GetWriteSet()[0], t) != 0 {
		return TableName{}, false
	}
	return NewTableName(t.Namespace, t.Name), true
}

// InitialDeleteTarget returns the exact table name of a frozen DELETE only when its explicit target is in the
// normalized declared write set and every earlier operation is a query. It does not check other operations' sets.
// It copies no expressions. Success does not attest that earlier queries succeeded, resolve the name to an ID
// or grant access. It permits observing the first mutation against starting definitions, modes and rows only.
func (r Request) InitialDeleteTarget(index int) (TableName, bool) {
	ops := r.wire.GetOperations()
	if index < 0 || index >= len(ops) || ops[index].GetDelete() == nil {
		return TableName{}, false
	}
	for _, prior := range ops[:index] {
		if prior.GetQuery() == nil {
			return TableName{}, false
		}
	}
	t := ops[index].GetDelete().GetTable()
	if _, ok := slices.BinarySearchFunc(r.wire.GetWriteSet(), t, compareTables); !ok {
		return TableName{}, false
	}
	return NewTableName(t.GetNamespace(), t.GetName()), true
}

// IsSingleDelete reports whether the frozen request consists solely of a DELETE of its one declared writer,
// without declared reads or result projections. It copies no expressions and does not resolve or authorize the table.
func (r Request) IsSingleDelete() bool {
	if len(r.wire.GetOperations()) != 1 || len(r.wire.GetWriteSet()) != 1 ||
		len(r.wire.GetReadSet()) != 0 || len(r.wire.GetResults()) != 0 {
		return false
	}
	_, ok := r.InitialDeleteTarget(0)
	return ok
}

// Principal returns the principal bound when the request was frozen.
func (r Request) Principal() Principal { return r.principal }

// Committed is the outcome of a transaction whose attempt's snapshot is on the authenticated catalog ancestry or whose
// retained commit evidence verifies.
type Committed struct {
	// Snapshot is the ID of the snapshot the transaction published.
	Snapshot SnapshotID
	// Sequence is that snapshot's sequence.
	Sequence uint64
	// Result references the result the committed proposal recorded.
	Result ObjectRef
}

// Uncommitted is the outcome of a transaction proven not to have committed, for a reason other than a competing
// publication: for example, its admission failed or it was fenced before it published. A new attempt may be
// authorized.
type Uncommitted struct {
	// Reason is the kind of the recorded failure that left the transaction uncommitted.
	Reason pb.ErrorKind
}

// Conflicted is the outcome of a transaction, proven uncommitted, whose base another publication consumed. Retrying it
// requires full execution on a fresh base.
type Conflicted struct {
	// Current is the ID of the current snapshot that the fence found succeeding the transaction's base.
	Current SnapshotID
}

// Indeterminate is the outcome of a transaction that resolution has not decided. The caller may only poll or look it
// up, never repeat its work under another key.
type Indeterminate struct {
	// Evidence references the proposal of the attempt's publication capability; it is zero when the attempt has none.
	Evidence ObjectRef
}

// Pending is the execution state of a transaction that is not yet terminal. It is an execution state, not an outcome.
type Pending struct{}

// ReadComplete is the execution state of a completed durable read.
type ReadComplete struct {
	// Snapshot is the ID of the pinned base snapshot the read observed.
	Snapshot SnapshotID
	// Result references the read's stored result.
	Result ObjectRef
}

// PublicationComplete is the execution state of a publication transaction whose verified outcome is decided.
type PublicationComplete struct {
	// Outcome is the verified outcome: Committed, Uncommitted or Conflicted.
	Outcome TransactionResult
}

// Receipt reports a transaction's execution state. A Lookup receipt carries no result rows and no read tables.
type Receipt struct {
	// Transaction is the transaction's ID.
	Transaction TransactionID
	// Attempt is the attempt the receipt describes; it is zero when the transaction has no attempt.
	Attempt AttemptID
	// Principal is the principal whose idempotency key names the transaction.
	Principal Principal
	// ReadTables are the table UUIDs of a completed durable read's effective read set.
	ReadTables immutable.Slice[TableID]
	// State is the execution state: Pending, ReadComplete or PublicationComplete.
	State ExecutionResult
	// Results are the result batches returned with the receipt.
	Results immutable.Slice[Batch]
	// Expired reports that the attempt's stored result has certainly expired by the server time its status read proves.
	// An uncertain time is not expired.
	Expired bool
}

// EffectiveSets are the dependencies an attempt is admitted with: the tables it explicitly reads or writes together
// with those its integrity checks and cascades read or write. Each set holds distinct table UUIDs.
type EffectiveSets struct {
	// Reads are the tables the attempt reads, including those it reads only for integrity checks.
	Reads immutable.Slice[TableID]
	// Writes are the tables the attempt may write, including every potential cascade target. A durable read has none.
	Writes immutable.Slice[TableID]
	// Definitions binds every effective table to the constraint-set digest admitted with the plan. An empty constraint
	// set still has its real digest.
	Definitions immutable.Map[TableID, Digest]
}

// Registration is this process's handle on one lifetime registration. Its durable record protects the pinned roots
// and output prefixes while it remains live; the handle alone does not prove liveness. A cursor has no transaction
// attempt, so its Transaction, Attempt, Dependencies and Intent are zero.
type Registration struct {
	// ID is the registration's ID.
	ID RegistrationID
	// Roots reference the protected root snapshots: the pinned snapshot and any restore roots its plan reads.
	Roots immutable.Slice[ObjectRef]
	// Deadline is the registration's hard deadline in UTC, no later than a transaction's admitted deadline. Renewal
	// never extends the registration past it.
	Deadline time.Time
	// ExpiresAt is the holder's conservative local expiry: an instant on this process's clock before which the
	// registration's stored, renewable server expiry has certainly not been reached. The holder must stop I/O and
	// delivery before it. It is not a server time, and Renew recomputes it.
	ExpiresAt time.Time
	// StoredExpiry is the UTC expiry written to the catalog by the successful pin or renewal. It is descriptive
	// metadata, not the conservative process-local stop used for I/O, and later renewals can change it.
	StoredExpiry time.Time
	// Incarnation is the incarnation of the process that holds the registration; only that process may use it.
	Incarnation string
	// Transaction is the transaction of a durable read's or writer's attempt; it is empty for a cursor.
	Transaction TransactionID
	// Attempt is the attempt the registration protects; it is zero for a cursor.
	Attempt AttemptID
	// Dependencies are the effective sets of the admitted plan; they are zero for a cursor.
	Dependencies EffectiveSets
	// Snapshot is the registration's root snapshot, the one it pinned.
	Snapshot SnapshotID
	// RootManifest references the immutable roots manifest the registration protects.
	RootManifest ObjectRef
	// Intent references the attempt intent of a writer or durable read; it is zero for other registrations.
	Intent ObjectRef
}

// PublicationTicket is this process's handle on its reservation of the exclusive publication lane for one attempt of a
// publication transaction. The holder renews it with RenewReservation and ends it with ReleaseReservation. Retain the
// issued ticket, including the identity reference's size. Only ExpiresAt is refreshed; a copy with an earlier expiry
// can identify the same reservation but is not evidence that the reservation is still live.
type PublicationTicket struct {
	// ID is the reservation's ticket ID.
	ID string
	// Transaction is the publication transaction the lane is reserved for.
	Transaction TransactionID
	// Attempt is the attempt allocated with the reservation.
	Attempt AttemptID
	// Deadline is the reservation's hard deadline in UTC, no later than the transaction's admitted deadline. Renewal
	// never extends the reservation past it.
	Deadline time.Time
	// Generation is the current snapshot's cluster generation when the lane was reserved.
	Generation GenerationID
	// Holder is the process incarnation that holds the ticket.
	Holder string
	// ExpiresAt is the holder's conservative local expiry of the reservation: an instant on this process's clock
	// before which the reservation's stored server expiry has certainly not been reached and its lane lease has not
	// ended. It is not a server time, and RenewReservation recomputes it.
	ExpiresAt time.Time
	// Identity references the transaction's immutable identity record.
	Identity ObjectRef
}

// PreparedProposal is a prepared writer attempt's publication proposal, which Commit installs. Preparing proves no
// commit; publication and resolution decide the outcome.
type PreparedProposal struct {
	// Transaction is the prepared attempt's transaction.
	Transaction TransactionID
	// Attempt is the prepared attempt.
	Attempt AttemptID
	// Request is the transaction's request digest.
	Request Digest
	// Proposal is the proposal digest that the candidate snapshot and Pointer carry.
	Proposal Digest
	// Candidate references the uploaded candidate snapshot.
	Candidate ObjectRef
	// Inventory references the inventory of the objects the attempt uploaded.
	Inventory ObjectRef
	// Validation references the validation receipt that covers the candidate's change.
	Validation ObjectRef
	// Result references the attempt's stored, bounded result.
	Result ObjectRef
	// Pointer is the current pointer that publishing the candidate installs.
	Pointer CurrentPointer
}

// TableChange is an attempt-private change to one table relative to the attempt's pinned base.
type TableChange struct {
	// Before is the table's UUID in the base; it is zero for a table the attempt creates.
	Before TableID
	// After is the table's entry once the change applies.
	After ImTable
	// Dropped reports whether the change drops the table.
	Dropped bool
}

// StagedTable is an attempt-private table version that the attempt staged but has not published.
type StagedTable struct {
	// Table is the staged table's UUID.
	Table TableID
	// Schema is the staged version's schema.
	Schema Schema
	// Files reference the data files staged for the table.
	Files immutable.Slice[ObjectRef]
	// RowCount is the staged version's row count.
	RowCount int64
	// Metadata references the staged Iceberg metadata file.
	Metadata ObjectRef
	// Indexes reference the staged version's index manifests.
	Indexes immutable.Slice[IndexRef]
	// Attempt is the transaction attempt that staged the table.
	Attempt AttemptKey
}

// Overlay is attempt-private. Published values inside it remain immutable. It is the read-your-writes state the
// attempt's ordered operations read and change, falling back to the pinned base; only the final overlay is published.
type Overlay struct {
	// Base is the pinned base snapshot.
	Base ImCatalogSnapshot
	// Tables are the attempt's current table entries, keyed by name.
	Tables map[TableName]ImTable
	// Staged are the attempt's staged table versions, keyed by table UUID.
	Staged map[TableID]StagedTable
	// Changes are the attempt's table changes relative to Base, keyed by name.
	Changes map[TableName]TableChange
	// Modes are the request-local constraint modes set by SetConstraintMode operations. A constraint without one keeps
	// its declared initial mode.
	Modes map[ConstraintKey]pb.ConstraintMode
}
