package compile

import (
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/db/duckdbx"
	"github.com/element-of-surprise/iceflow/service/engine"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// DeleteMarksArgs selects one frozen DELETE and the caller-protected target's complete pre-operation image.
type DeleteMarksArgs struct {
	// Request is shape-validated. Neither its principal nor its declared access sets grant access here.
	Request model.Request
	// Operation is the zero-based operation index of the DELETE.
	Operation int
	// Table must be the exact target in the caller's protected overlay, with its hydrated schema.
	Table model.ImTable
	// Before supplies every pre-operation row in its stable staging order.
	Before model.Batch
}

// DeleteMarks compiles a read-only observation, never a DELETE statement. It emits one (BIGINT position, BOOLEAN
// mark) per input row with no promised output order. Only SQL TRUE marks a row; NULL and FALSE do not. An omitted
// predicate selects all rows, but still binds the relation and charges the scan node. Scalar predicates start
// at depth two. Field resolution uses the exact selected table, binary string equality and the bounded single-input
// grammar. Decimal comparisons require identical precision and scale, and fixed-binary comparisons require identical
// widths. A missing/wrong operation, target or non-boolean predicate is InvalidArgument. Binding, traversal
// and unsupported-expression refusals propagate. No row identity survives a different staging order.
func (c *Compiler) DeleteMarks(ctx context.Context, a DeleteMarksArgs) (engine.Statement, error) {
	var zero engine.Statement
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	d := a.Request.DeleteAt(a.Operation)
	name := a.Table.GetName()
	if c == nil || c.limits.Nodes <= 0 || c.limits.Depth <= 0 || d == nil || d.GetTable().GetName() != name.Name() || d.GetTable().GetNamespace() != name.Namespace() {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("delete marks require a compiler and the selected DELETE target"))
	}
	b := duckdbx.Builder()
	sel := selection{builder: b, remaining: c.limits.Nodes, depth: c.limits.Depth, profile: compareFields}
	if err := sel.step(ctx, 1); err != nil {
		return zero, err
	}
	binding, err := (rowSource{table: a.Table, batch: a.Before, numbered: true, profile: sel.profile}).bind(ctx, b)
	if err != nil {
		return zero, err
	}
	if err := sel.bindFields(ctx, binding); err != nil {
		return zero, err
	}
	b.Add("SELECT ").Ident(binding.Alias).Add(".").Ident("_if_pos").Add(", ")
	if d.Predicate == nil {
		b.Add("TRUE")
	} else {
		b.Add("(")
		typ, err := sel.expression(ctx, d.Predicate, 2, inputScope)
		if err != nil {
			return zero, err
		}
		if typ.GetPrimitive() != pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN {
			return zero, errors.ErrInvalidArgument(ctx, errors.New("DELETE predicate must be boolean"))
		}
		b.Add(") IS TRUE")
	}
	b.Add(" FROM ").Ident(binding.Alias)
	pos := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	mark := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN}}
	return finishStatement(ctx, b, &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "row_pos", Type: pos}, {Label: "selected", Type: mark}}})
}
