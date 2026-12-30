package catalog

import (
	"bytes"
	"crypto/sha256"
	"math"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/constraintbind"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/isset"
	"google.golang.org/protobuf/proto"
)

// DecodeIndexRuns validates the bytes of a trusted table descriptor's v1 manifest against its exact table, current
// data snapshot (unset for an empty table), constraint and hydrated schema. It returns caller-owned run references
// in manifest order, not verified runs. A supplied manifest length must match; a descriptor enriched with a codec
// or definition must supply the matching pair. A persisted descriptor carries none of this enrichment.
// Each run must have two nonempty encoded key bounds. Its entry count must agree with whether the bounds coincide;
// the caller must still check scope, length and SHA-256 through Blob. Neither this binding nor byte verification
// establishes run contents, coverage or permission to answer an index probe.
func DecodeIndexRuns(ctx context.Context, b []byte, t model.ImTable, idx model.IndexRef, snap isset.Int64) ([]model.ObjectRef, error) {
	fail := func(err error) ([]model.ObjectRef, error) {
		return nil, codecError(ctx, errors.CatStorage, errors.TypeIndexUnavailable, err)
	}
	if err := ctx.Err(); err != nil {
		return fail(err)
	}
	if len(b) > maxRecordBytes || (idx.Manifest.Size != 0 && idx.Manifest.Size != int64(len(b))) || sha256.Sum256(b) != idx.Manifest.Digest {
		return fail(errors.New("index manifest size or digest mismatch"))
	}
	m := &storage.IndexManifestRecord{}
	if err := decodeRecord(ctx, b, m); err != nil {
		return fail(err)
	}
	ref := t.GetMetadata()
	if m.TableUuid != t.GetID().String() || m.ConstraintId != idx.ConstraintID ||
		m.Metadata.Location != ref.Location || m.Metadata.Sha256 != digestText(ref.Digest) ||
		m.State != storage.IndexManifestState_INDEX_MANIFEST_STATE_COMPLETE {
		return fail(errors.New("incomplete or misbound index manifest"))
	}
	if m.GetEmpty() != nil {
		if snap.IsSet() || len(m.Runs) != 0 {
			return fail(errors.New("invalid empty index binding"))
		}
	} else if !snap.IsSet() || m.GetSnapshotId() != snap.V() {
		return fail(errors.New("index refers to another data snapshot"))
	}
	bound, err := deriveIndexKey(ctx, t, idx.ConstraintID)
	if err != nil {
		return fail(err)
	}
	if digestText(bound.Definition) != m.DefinitionSha256 || digestText(bound.SchemaDigest) != m.KeySchemaSha256 || !proto.Equal(bound.Schema, m.KeySchema) {
		return fail(errors.New("index definition or key schema differs from selected table"))
	}
	if idx.CodecVersion != 0 || idx.Definition != (model.Digest{}) {
		if idx.CodecVersion != m.CodecVersion || idx.Definition != bound.Definition {
			return fail(errors.New("enriched index descriptor differs from bound manifest"))
		}
	}
	out := make([]model.ObjectRef, 0, len(m.Runs))
	seen := map[string]bool{}
	for _, r := range m.Runs {
		if seen[r.Location] || r.ByteLength > math.MaxInt64 {
			return fail(errors.New("invalid or duplicate index run reference"))
		}
		order := bytes.Compare(r.MinimumKey, r.MaximumKey)
		if order > 0 || (order == 0) != (r.Entries == 1) {
			return fail(errors.New("index run key bounds contradict its distinct entry count"))
		}
		seen[r.Location] = true
		ref, err := refOf(ctx, r.Location, r.Sha256)
		if err != nil {
			return fail(err)
		}
		ref.Size = int64(r.ByteLength)
		out = append(out, ref)
	}
	return out, nil
}

// IndexKeyBinding is the semantic identity of an index key derived from a hydrated table, not a manifest or
// proof of row coverage. The caller owns Schema; changing it invalidates SchemaDigest.
type IndexKeyBinding struct {
	// Definition is the domain-separated hash of the stored constraint definition, bound to its table UUID.
	Definition model.Digest
	// Schema is the ordered key fields, exact types and requiredness, binary collation and constraint null policy.
	Schema *storage.KeySchema
	// SchemaDigest is the semantic hash of Schema as returned.
	SchemaDigest model.Digest
}

// DeriveIndexKey derives a PK, UNIQUE or child-FK key from a table's stored constraint and hydrated schema.
// It refuses unsupported key fields and absent or ambiguous constraints, reads no storage, and authorizes no use.
func DeriveIndexKey(ctx context.Context, t model.ImTable, id string) (IndexKeyBinding, error) {
	b, err := deriveIndexKey(ctx, t, id)
	if err != nil {
		return IndexKeyBinding{}, codecError(ctx, errors.CatStorage, errors.TypeIndexUnavailable, err)
	}
	return b, nil
}

// deriveIndexKey forms the same ordered projection for construction and manifest checks, copying only the selected
// constraint after its ID is known to be unambiguous and only its selected top-level fields.
func deriveIndexKey(ctx context.Context, t model.ImTable, id string) (IndexKeyBinding, error) {
	var zero IndexKeyBinding
	constraint, err := constraintbind.Stored(ctx, t, id)
	if err != nil {
		return zero, err
	}
	hash, err := definitionDigest(ctx, t.GetID().String(), constraint)
	if err != nil {
		return zero, err
	}
	var ids []int32
	nulls := storage.KeyNullPolicy_KEY_NULL_POLICY_OMIT
	switch {
	case constraint.GetPrimaryKey() != nil:
		ids, nulls = constraint.GetPrimaryKey().FieldIds, storage.KeyNullPolicy_KEY_NULL_POLICY_REJECT
	case constraint.GetUnique() != nil:
		ids = constraint.GetUnique().FieldIds
	case constraint.GetForeignKey() != nil:
		ids = constraint.GetForeignKey().ChildFieldIds
	default:
		return zero, errors.New("constraint does not support a key index")
	}
	keys := &storage.KeySchema{NullPolicy: nulls, Collation: storage.KeyCollation_KEY_COLLATION_BINARY, SemanticsVersion: 1}
	fields, ok := t.GetSchema().ProjectFields(ids)
	if !ok {
		return zero, errors.New("index key field absent from table schema")
	}
	for _, field := range fields {
		f := field.Field
		keys.Fields = append(keys.Fields, &storage.KeyField{FieldId: f.Id, Required: f.Required, Type: f.Type})
	}
	digest, err := semanticDigest(ctx, kindKeySchema, &storage.KeySchemaPreimage{FormatVersion: recordFormat, KeySchema: keys})
	if err != nil {
		return zero, err
	}
	return IndexKeyBinding{Definition: hash, Schema: keys, SchemaDigest: digest}, nil
}
