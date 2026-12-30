// Package constraintbind resolves stored constraint definitions on caller-selected overlay tables.
package constraintbind

import (
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
)

// ForeignKeyPair identifies one ordered component in a bound flat foreign key. Column names and field
// requiredness are not part of equality; string components require binary comparison.
type ForeignKeyPair struct {
	// Child is the referencing field ID. One child field may occur in more than one pair.
	Child int32
	// Parent is the referenced key field ID at the same position.
	Parent int32
	// Type is the exact primitive type shared by both fields, or UNSPECIFIED for fixed binary and decimal.
	Type pb.PrimitiveType
	// FixedBytes is the shared width for fixed binary, zero otherwise.
	FixedBytes uint32
	// Precision is the shared decimal precision, zero otherwise.
	Precision uint32
	// Scale is the shared decimal scale, meaningful only when Precision is nonzero.
	Scale uint32
}

// ForeignBinding records the component mapping and actions of one resolved stored FK. It grants no mutation authority.
type ForeignBinding struct {
	// Pairs maps child to parent field IDs in the declared key order.
	Pairs immutable.Slice[ForeignKeyPair]
	// OnDelete is the delete action from the selected child constraint.
	OnDelete pb.ReferenceAction
	// OnUpdate is the update action from that same constraint, independent of OnDelete.
	OnUpdate pb.ReferenceAction
}

// flatKeyType reports whether the native flat scan can compare components of this exact type for equality.
func flatKeyType(t pb.PrimitiveType) bool {
	switch t {
	case pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN, pb.PrimitiveType_PRIMITIVE_TYPE_INT32, pb.PrimitiveType_PRIMITIVE_TYPE_INT64,
		pb.PrimitiveType_PRIMITIVE_TYPE_DATE, pb.PrimitiveType_PRIMITIVE_TYPE_TIME,
		pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP, pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ,
		pb.PrimitiveType_PRIMITIVE_TYPE_UUID, pb.PrimitiveType_PRIMITIVE_TYPE_STRING, pb.PrimitiveType_PRIMITIVE_TYPE_BINARY:
		return true
	}
	return false
}

// BindForeignKey resolves key on child against the exact parent UUID and its stored non-deferrable UNIQUE or
// PRIMARY KEY. Both tables must come from the caller's same trusted, hydrated overlay. For a self reference
// child supplies both definitions and schemas. The bounded flat scan profile supports top-level boolean, int32,
// int64, date, time, timestamp, timestamptz, UUID, string, raw binary, equal-width fixed binary and decimals of identical
// precision and scale. Wall and instant components must match exactly. [model.Schema.MaterializedKinds] checks both
// schema limits without copying nested definitions.
// Success returns the positional mapping and the same definition's actions: no grant or row scan.
// Missing components and unequal primitive types take precedence over unsupported key types. A bad definition
// returns permanent InvalidConstraint, unsupported types return permanent UnsupportedSchema, and missing hydration
// returns InvalidArgument. Cancellation discards the entire mapping.
func BindForeignKey(ctx context.Context, key model.ConstraintKey, child, parent model.ImTable) (ForeignBinding, error) {
	var zero ForeignBinding
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if child.GetID().IsZero() || key.Table() != child.GetID() || key.Constraint() == "" {
		return zero, invalidDefinition(ctx, "foreign key does not select the child table")
	}
	rule, err := Stored(ctx, child, key.Constraint())
	if err != nil {
		return zero, err
	}
	fk := rule.GetForeignKey()
	if fk == nil || parent.GetID().IsZero() || parent.GetID().String() != fk.ParentTableUuid {
		return zero, invalidDefinition(ctx, "foreign key does not select the supplied parent")
	}
	if parent.GetID() == child.GetID() {
		parent = child
	}
	target, err := Stored(ctx, parent, fk.ParentConstraintId)
	if err != nil {
		return zero, err
	}
	ids := target.GetPrimaryKey().GetFieldIds()
	if target.GetUnique() != nil {
		ids = target.GetUnique().GetFieldIds()
	}
	if len(ids) == 0 || len(ids) != len(fk.ChildFieldIds) || target.Deferrable {
		return zero, invalidDefinition(ctx, "foreign key requires an equal-arity non-deferrable parent key")
	}
	cf, err := child.GetSchema().MaterializedKinds(ctx)
	if err != nil {
		return zero, err
	}
	pf := cf
	if parent.GetID() != child.GetID() {
		pf, err = parent.GetSchema().MaterializedKinds(ctx)
		if err != nil {
			return zero, err
		}
	}
	if len(ids) > len(pf) {
		return zero, invalidDefinition(ctx, "parent key has more distinct components than top-level fields")
	}
	unsupported := false
	for i, pid := range ids {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		cid := fk.ChildFieldIds[i]
		c, childOK := cf[cid]
		p, parentOK := pf[pid]
		if !childOK || !parentOK {
			return zero, invalidDefinition(ctx, "foreign key references an absent or non-top-level field")
		}
		ct, pt := c.Primitive, p.Primitive
		if c.Precision != 0 || p.Precision != 0 {
			if c.Precision != p.Precision || c.Scale != p.Scale {
				return zero, invalidDefinition(ctx, "foreign key decimal component types differ")
			}
			continue
		}
		if c.FixedBytes != 0 || p.FixedBytes != 0 {
			if c.FixedBytes != p.FixedBytes {
				return zero, invalidDefinition(ctx, "foreign key fixed binary component types differ")
			}
			continue
		}
		if ct == pb.PrimitiveType_PRIMITIVE_TYPE_UNSPECIFIED || pt == pb.PrimitiveType_PRIMITIVE_TYPE_UNSPECIFIED {
			unsupported = true
			continue
		}
		if ct != pt {
			return zero, invalidDefinition(ctx, "foreign key component types differ")
		}
		if !flatKeyType(ct) {
			unsupported = true
		}
	}
	if unsupported {
		return zero, errors.E(ctx, errors.CatTable, errors.TypeUnsupportedSchema,
			errors.Join(errors.New("unsupported foreign key scan type"), errors.ErrPermanent))
	}
	pairs := make([]ForeignKeyPair, len(ids))
	for i, pid := range ids {
		p := pf[pid]
		pairs[i] = ForeignKeyPair{Child: fk.ChildFieldIds[i], Parent: pid, Type: p.Primitive, FixedBytes: p.FixedBytes,
			Precision: p.Precision, Scale: p.Scale}
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	return ForeignBinding{Pairs: immutable.NewSlice(pairs), OnDelete: fk.OnDelete, OnUpdate: fk.OnUpdate}, nil
}

// Stored returns a caller-owned copy of one exact table-owned definition. It checks cancellation even for an
// empty inventory. A missing or ambiguous definition is InvalidConstraint. It establishes no table authority.
func Stored(ctx context.Context, t model.ImTable, id string) (*pb.Constraint, error) {
	found, err := Lookup(ctx, t, id)
	if err != nil {
		return nil, err
	}
	return found.Wire(), nil
}

// Lookup selects the unique immutable definition without copying its contents. A missing or ambiguous ID
// returns InvalidConstraint; cancellation returns no definition. No ownership or permission is inferred.
func Lookup(ctx context.Context, t model.ImTable, id string) (model.Constraint, error) {
	var found model.Constraint
	if err := ctx.Err(); err != nil {
		return model.Constraint{}, err
	}
	for _, r := range t.GetConstraints().All() {
		if err := ctx.Err(); err != nil {
			return model.Constraint{}, err
		}
		if r.ID() != id {
			continue
		}
		if found.ID() != "" {
			return model.Constraint{}, invalidDefinition(ctx, "constraint ID selects multiple definitions")
		}
		found = r
	}
	if err := ctx.Err(); err != nil {
		return model.Constraint{}, err
	}
	if found.ID() == "" {
		return model.Constraint{}, invalidDefinition(ctx, "constraint definition absent")
	}
	return found, nil
}

// invalidDefinition marks a fixed constraint binding refusal without exposing schema names.
func invalidDefinition(ctx context.Context, reason string) error {
	return errors.E(ctx, errors.CatTable, errors.TypeInvalidConstraint, errors.Join(errors.New(reason), errors.ErrPermanent))
}
