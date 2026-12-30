package constraintbind

import (
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
)

// BindMergeKey resolves only the explicit target key of a MERGE against a trusted hydrated overlay table.
// It returns the persisted component IDs in order, never inferring a key from column names or a predicate.
// A UNIQUE key needs non-null components by schema, immediate NOT NULL or immediate PRIMARY KEY;
// a deferrable key is never eligible. Binding inspects other rules' immediate non-null field IDs without
// copying their definitions. [model.Schema.MaterializedKinds] checks the target schema limits without cloning its fields.
// The flat profile accepts the same key types as [BindForeignKey].
// Source and target rows must still be bound against the identical target schema. UPDATE actions cannot assign
// a key field; INSERT assignments to key fields
// must copy the same source component so the inserted identity is the one tested for a match. This neither validates source
// keys or general clause semantics, reads any rows, nor establishes authorization.
func BindMergeKey(ctx context.Context, m *pb.Merge, t model.ImTable) (immutable.Slice[int32], error) {
	var zero immutable.Slice[int32]
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	bad := func(msg string) error {
		return errors.E(ctx, errors.CatTable, errors.TypeInvalidConstraint, errors.Join(errors.New(msg), errors.ErrPermanent))
	}
	ref, name := m.GetTargetKey(), t.GetName()
	if t.GetID().IsZero() || ref.GetTableUuid() != t.GetID().String() || m.GetTable() == nil ||
		m.Table.Namespace != name.Namespace() || m.Table.Name != name.Name() || ref.GetConstraintId() == "" {
		return zero, bad("merge requires its target table's exact name, UUID and persisted key ID")
	}
	c, err := Stored(ctx, t, ref.ConstraintId)
	if err != nil {
		return zero, err
	}
	key := c.GetPrimaryKey()
	if key == nil {
		key = c.GetUnique()
	}
	if c.Deferrable || len(key.GetFieldIds()) == 0 {
		return zero, bad("merge requires a non-deferrable primary or unique key")
	}
	fields, err := t.GetSchema().MaterializedKinds(ctx)
	if err != nil {
		return zero, err
	}
	needsProof := make(map[int32]bool)
	if c.GetUnique() != nil {
		for _, id := range key.FieldIds {
			if f, ok := fields[id]; ok && !f.Required {
				needsProof[id] = true
			}
		}
	}
	for _, rule := range t.GetConstraints().All() {
		if len(needsProof) == 0 {
			break
		}
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		for id := range rule.ImmediateNonNullFields {
			delete(needsProof, id)
			if len(needsProof) == 0 {
				break
			}
		}
	}
	components := make(map[int32]bool, len(key.FieldIds))
	for _, id := range key.FieldIds {
		f, ok := fields[id]
		if !ok || components[id] || needsProof[id] {
			return zero, bad("merge key has a missing, repeated or nullable component")
		}
		if !flatKeyType(f.Primitive) && !f.DecimalOrFixed {
			return zero, errors.E(ctx, errors.CatTable, errors.TypeUnsupportedSchema, errors.Join(errors.New("unsupported merge key type"), errors.ErrPermanent))
		}
		components[id] = true
	}
	for _, clause := range m.When {
		for _, a := range clause.GetUpdate().GetAssignments() {
			if components[a.GetFieldId()] {
				return zero, bad("merge update assigns a target key field")
			}
		}
		for _, a := range clause.GetInsert().GetAssignments() {
			ref := a.GetValue().GetColumn()
			if components[a.GetFieldId()] && (ref.GetBinding() != "source" || ref.GetFieldId() != a.GetFieldId()) {
				return zero, bad("merge insert changes a matched key component")
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	return immutable.NewSlice(key.FieldIds), nil
}
