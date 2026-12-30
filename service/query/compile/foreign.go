package compile

import (
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/db/duckdbx"
	"github.com/element-of-surprise/iceflow/service/engine"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/constraintbind"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/db/sqldb"
)

// ForeignRowsArgs selects a stored FK and two independently bounded materialized relations. The caller must
// establish both tables' provenance, registration, authorization and completeness on the same overlay.
type ForeignRowsArgs struct {
	// Key selects a stored rule on Child.
	Key model.ConstraintKey
	// Child supplies the referencing schema and definition.
	Child model.ImTable
	// Parent selects the referenced table UUID.
	Parent model.ImTable
	// Children holds referencing rows in schema order.
	Children model.Batch
	// Parents holds referenced rows in schema order. For self-references Children alone serves both roles.
	Parents model.Batch
}

// ForeignKeyRows counts child rows with no matching parent, including repeated orphan rows. MATCH SIMPLE
// exempts a child with any NULL component. A self reference reads exactly one relation in both roles.
// Two scan nodes and one node per component at depth two are required. Zero on an incomplete batch is
// not a validation receipt. No permission, row lifetime or parent uniqueness is established.
func (c *Compiler) ForeignKeyRows(ctx context.Context, a ForeignRowsArgs) (engine.Statement, error) {
	return c.foreignRows(ctx, a, orphanScan, model.Batch{}, nil)
}

// RestrictDeleteArgs identifies a stored FK and the two relations needed to test an ON DELETE RESTRICT action.
// The caller must supply complete, authorized inputs for the triggering operation under its protected overlay.
type RestrictDeleteArgs struct {
	// Key selects the stored constraint on Child.
	Key model.ConstraintKey
	// Child supplies the referencing table and schema.
	Child model.ImTable
	// Parent supplies the distinct referenced table and schema.
	Parent model.ImTable
	// References holds all surviving child rows with their keys as of the action check. It excludes rows deleted
	// by the operation and does not retain obsolete keys from rows the operation re-keyed.
	References model.Batch
	// Deleted holds all old parent rows the operation deletes, directly or by cascade, not the surviving parents.
	Deleted model.Batch
}

// RestrictDeleteRows counts referencing rows matching any deleted parent key under the stored FK's ON DELETE
// RESTRICT action, regardless of its deferral mode. MATCH SIMPLE exempts NULL-bearing keys. Self-references are
// unsupported: this check does not resolve a row that is both referencing and deleted by the same statement.
// For one fully marked pre-operation image, use [Compiler.SelfRestrictDeleteRows].
// The caller chooses when to run it. Two scan nodes and one node per component at depth two are required.
// Binding failures propagate; an unsupported action or self-reference returns UnsupportedOperation, malformed inputs
// return InvalidArgument and exceeded traversal limits return permanent ResourceExhausted. Refusal returns no statement.
// A count is not proof of complete input, admission or permission to delete. No rows are mutated.
func (c *Compiler) RestrictDeleteRows(ctx context.Context, a RestrictDeleteArgs) (engine.Statement, error) {
	return c.foreignRows(ctx, ForeignRowsArgs{Key: a.Key, Child: a.Child, Parent: a.Parent, Children: a.References, Parents: a.Deleted}, deleteScan, model.Batch{}, nil)
}

// SelfDeleteArgs selects rows of one complete pre-operation table for a delete-only self-reference observation.
type SelfDeleteArgs struct {
	// Key selects the stored self-referencing ON DELETE RESTRICT constraint.
	Key model.ConstraintKey
	// Table supplies the trusted hydrated schema and both constraint definitions.
	Table model.ImTable
	// Before holds all pre-operation rows; surviving rows must not be re-keyed by the operation.
	Before model.Batch
	// Deleted is a required caller-owned mask in Before's exact row order. It must not change during compilation.
	Deleted []bool
}

// SelfRestrictDeleteRows counts surviving child rows with a non-NULL key referencing any deleted row of one self-FK.
// Both roles use one marked relation. It requires a complete delete-only operation (all cascaded deletes included);
// no row pairing across images, re-keying, cascade discovery, mutation, permission or validation receipt is implied.
// A missing or mismatched mask is InvalidArgument before binding. An FK targeting another table cannot bind to
// the sole supplied table and returns InvalidConstraint. Other action and traversal checks match [Compiler.RestrictDeleteRows].
func (c *Compiler) SelfRestrictDeleteRows(ctx context.Context, a SelfDeleteArgs) (engine.Statement, error) {
	if err := ctx.Err(); err != nil {
		return engine.Statement{}, err
	}
	if a.Deleted == nil || len(a.Deleted) != a.Before.NumRows() {
		return engine.Statement{}, errors.ErrInvalidArgument(ctx, errors.New("self delete requires an explicit selection for every input row"))
	}
	return c.foreignRows(ctx, ForeignRowsArgs{Key: a.Key, Child: a.Table, Parent: a.Table, Children: a.Before}, selfDeleteScan, model.Batch{}, a.Deleted)
}

// RestrictUpdateArgs selects a distinct-table FK and the protected relations for one ON UPDATE RESTRICT check.
type RestrictUpdateArgs struct {
	// Key selects the stored constraint on Child.
	Key model.ConstraintKey
	// Child supplies the referencing table and schema.
	Child model.ImTable
	// Parent supplies the referenced table and schema for both images.
	Parent model.ImTable
	// References holds every surviving child row with its current key at the action check.
	References model.Batch
	// Before holds the old images of every parent row updated directly or by cascade in the operation.
	Before model.Batch
	// After holds those same rows' new images in exactly Before's order. The caller must establish the pairing by
	// pre-operation row identity; matching counts or matching key sets cannot prove it.
	After model.Batch
}

// RestrictUpdateRows counts child rows matching an old key that changed in its paired new image. Non-key updates
// and unchanged keys do not restrict; NULL-bearing child keys are exempt. Comparison is binary for strings and
// does not consult deferral. It requires three scan nodes and two nodes per key component at depth two.
// Missing or unequal image batches return InvalidArgument; other actions and self-references are unsupported.
// Bind and limit errors return no statement. The caller supplies complete, authorized, properly paired images
// and chooses when to check; no mutation, identity tracking, cascade or final validation runs here.
func (c *Compiler) RestrictUpdateRows(ctx context.Context, a RestrictUpdateArgs) (engine.Statement, error) {
	return c.foreignRows(ctx, ForeignRowsArgs{Key: a.Key, Child: a.Child, Parent: a.Parent, Children: a.References, Parents: a.Before}, updateScan, a.After, nil)
}

// SelfUpdateArgs supplies two complete images of a single table for an update-only self-FK check.
type SelfUpdateArgs struct {
	// Key selects the stored self-referencing ON UPDATE RESTRICT constraint.
	Key model.ConstraintKey
	// Table supplies the schema and both constraint definitions.
	Table model.ImTable
	// Before holds every pre-operation row, including unchanged rows.
	Before model.Batch
	// After holds those same rows after all direct and cascaded updates in Before's exact identity order.
	// The caller establishes the pairing; positions alone cannot detect a reordered or incomplete image.
	After model.Batch
}

// SelfRestrictUpdateRows counts post-update child rows referencing a changed parent's old key. It binds
// each complete image once and pairs by position, using After as both child and new parent. No insertions or
// deletions are supported. MATCH SIMPLE exempts NULL child components; parent key changes are NULL-safe and
// string comparisons are binary. Deferral is ignored. Three scan nodes and two nodes per component at depth
// two are required. Invalid images return InvalidArgument, a different parent returns InvalidConstraint, other
// update actions return UnsupportedOperation and traversal exhaustion returns permanent ResourceExhausted.
// Refusal returns no statement. This does not authenticate inputs, discover cascades or issue a validation receipt.
func (c *Compiler) SelfRestrictUpdateRows(ctx context.Context, a SelfUpdateArgs) (engine.Statement, error) {
	return c.foreignRows(ctx, ForeignRowsArgs{Key: a.Key, Child: a.Table, Parent: a.Table, Children: a.After, Parents: a.Before}, selfUpdateScan, a.After, nil)
}

// foreignScan selects the stored action and the meaning of the supplied parent rows.
type foreignScan uint8

const (
	orphanScan foreignScan = iota
	deleteScan
	updateScan
	selfDeleteScan
	selfUpdateScan
)

// foreignRows uses the same FK binding for its action and field pairs and emits an existence or absence count.
// Decimal and fixed-width binary payloads may be bound, but only the previously validated FK pairs are compared.
// The self-delete separates roles by its mask; the self-update uses the numbered after image in two roles.
func (c *Compiler) foreignRows(ctx context.Context, a ForeignRowsArgs, scan foreignScan, after model.Batch, deleted []bool) (engine.Statement, error) {
	var zero engine.Statement
	binding, err := constraintbind.BindForeignKey(ctx, a.Key, a.Child, a.Parent)
	if err != nil {
		return zero, err
	}
	if c == nil || c.limits.Depth <= 0 || c.limits.Nodes <= 0 {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("uninitialized query compiler"))
	}
	update := scan == updateScan || scan == selfUpdateScan
	pairs := binding.Pairs
	if scan != orphanScan {
		action := binding.OnDelete
		if update {
			action = binding.OnUpdate
		}
		if action != pb.ReferenceAction_REFERENCE_ACTION_RESTRICT || (a.Child.GetID() == a.Parent.GetID()) != (scan == selfDeleteScan || scan == selfUpdateScan) {
			return zero, unsupported(ctx, "reference action scan requires the selected RESTRICT action and table roles")
		}
		if update && a.Parents.NumRows() != after.NumRows() {
			return zero, errors.ErrInvalidArgument(ctx, errors.New("parent update images must have equal row counts"))
		}
	}
	b := duckdbx.Builder()
	s := selection{builder: b, depth: c.limits.Depth, remaining: c.limits.Nodes}
	scans, uses := 2, 1
	if update {
		scans, uses = 3, 2
	}
	for range scans {
		if err := s.step(ctx, 1); err != nil {
			return zero, err
		}
	}
	for range uses {
		for range pairs.All() {
			if err := s.step(ctx, 2); err != nil {
				return zero, err
			}
		}
	}
	child, err := (rowSource{table: a.Child, batch: a.Children, profile: joinFields, deleted: deleted, numbered: scan == selfUpdateScan}).bind(ctx, b)
	if err != nil {
		return zero, err
	}
	b.Add("SELECT COUNT(*) FROM ").Ident(child.Alias).Add(" AS ").Ident("c").Add(" WHERE ")
	if scan == selfDeleteScan {
		b.Add("NOT ").Ident("c").Add(".").Ident("_if_deleted").Add(" AND ")
	}
	for _, pair := range pairs.All() {
		b.Ident("c").Add(".").Ident(fieldName(pair.Child)).Add(" IS NOT NULL AND ")
	}
	label := "orphan_rows"
	if scan != orphanScan {
		label = "referencing_rows"
	} else {
		b.Add("NOT ")
	}
	b.Add("EXISTS (SELECT 1 FROM ")
	if a.Child.GetID() == a.Parent.GetID() && scan != selfUpdateScan {
		b.Ident(child.Alias)
	} else {
		// The nested WITH owns a separate namespace; no native relation can shadow either input.
		b.Add("(")
		parent, err := (rowSource{table: a.Parent, batch: a.Parents, profile: joinFields, numbered: update}).bind(ctx, b)
		if err != nil {
			return zero, err
		}
		b.Add("SELECT * FROM ").Ident(parent.Alias).Add(")")
	}
	b.Add(" AS ").Ident("p")
	if update {
		b.Add(" JOIN ")
		if scan == selfUpdateScan {
			b.Ident(child.Alias)
		} else {
			b.Add("(")
			next, err := (rowSource{table: a.Parent, batch: after, profile: joinFields, numbered: true}).bind(ctx, b)
			if err != nil {
				return zero, err
			}
			b.Add("SELECT * FROM ").Ident(next.Alias).Add(")")
		}
		b.Add(" AS ").Ident("n").Add(" ON ")
		b.Ident("p").Add(".").Ident("_if_pos").Add(" = ").Ident("n").Add(".").Ident("_if_pos")
	}
	b.Add(" WHERE ")
	if scan == selfDeleteScan {
		b.Ident("p").Add(".").Ident("_if_deleted").Add(" AND ")
	}
	if update {
		b.Add("(")
		for i, pair := range pairs.All() {
			if i != 0 {
				b.Add(" OR ")
			}
			foreignField(b, "p", pair.Parent, pair.Type)
			b.Add(" IS DISTINCT FROM ")
			foreignField(b, "n", pair.Parent, pair.Type)
		}
		b.Add(") AND ")
	}
	for i, pair := range pairs.All() {
		if i != 0 {
			b.Add(" AND ")
		}
		foreignField(b, "p", pair.Parent, pair.Type)
		b.Add(" = ")
		foreignField(b, "c", pair.Child, pair.Type)
	}
	b.Add(")")
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	return finishStatement(ctx, b, &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: label, Type: typ}}})
}

// foreignField emits an internally qualified stable field and makes string equality independent of default collation.
func foreignField(b *sqldb.Builder, alias string, id int32, typ pb.PrimitiveType) {
	b.Ident(alias).Add(".").Ident(fieldName(id))
	if typ == pb.PrimitiveType_PRIMITIVE_TYPE_STRING {
		b.Add(" COLLATE ").Ident("C")
	}
}
