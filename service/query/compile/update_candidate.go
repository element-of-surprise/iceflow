package compile

import (
	"math"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/db/duckdbx"
	"github.com/element-of-surprise/iceflow/service/engine"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/sizes"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// updateBytes is the inclusive encoded size of a candidate post-operation batch, the bound of its materialized input.
const updateBytes = 4 * sizes.MiB

// UpdateCandidateArgs selects one frozen UPDATE and the caller-protected target's complete pre-operation image.
type UpdateCandidateArgs struct {
	// Request is shape-validated. Neither its principal nor its declared access sets grant access here.
	Request model.Request
	// Operation is the zero-based operation index of the UPDATE.
	Operation int
	// Table must be the exact target in the caller's protected overlay, with its hydrated flat schema.
	Table model.ImTable
	// Before supplies every pre-operation row in its stable staging order, labeled and typed as Table's fields.
	Before model.Batch
}

// UpdateCandidate compiles a read-only observation of one frozen UPDATE over Before, never an UPDATE statement.
// It emits one row per input row with no promised output order: the BIGINT input position, the BOOLEAN decision,
// then one value per assignment in request order, labeled and typed as its target field. Only SQL TRUE selects a
// row; NULL and FALSE retain it, and an omitted predicate selects every row. A selected row's values are all
// computed from its original fields, so no assignment observes another's result. Each value is guarded by its
// row's decision, and a retained row's values are NULL. Each target must name a field of the exact selected table
// by stable ID, and each value must have exactly that field's type, without implicit coercion. A NULL value is
// compiled even for a required field, since only selected rows receive it: the caller must refuse a selected NULL.
// Decimal comparisons and assignments preserve declared precision and scale; fixed-binary values preserve width.
//
// The scan is charged at depth one, the predicate and each assignment at depth two, and each value from depth
// three. Before is bounded as [Compiler.Rows] bounds one relation: at most 64 supported flat fields,
// 4096 cells and 4 MiB encoded, with the byte limit checked before copying and no NULL in a required field.
// The statement is also refused, whatever the
// predicate would select, if the sum of each row's larger retained or fully assigned encoding could exceed 4 MiB
// including the batch schema and framing. Each assignment is bounded on the original row. COALESCE sizing stops at a
// guaranteed non-NULL input for that row, without omitting later arguments from type checking or SQL. A missing or wrong
// operation or target, an absent target field, a non-boolean predicate or a mismatched value type is
// InvalidArgument; bound refusals are permanent ResourceExhausted. Binding, traversal and unsupported-expression
// refusals propagate. It checks no stored constraint and grants no permission to write.
func (c *Compiler) UpdateCandidate(ctx context.Context, a UpdateCandidateArgs) (engine.Statement, error) {
	var zero engine.Statement
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	u := a.Request.UpdateAt(a.Operation)
	name := a.Table.GetName()
	if c == nil || c.limits.Nodes <= 0 || c.limits.Depth <= 0 || u == nil || u.GetTable().GetName() != name.Name() || u.GetTable().GetNamespace() != name.Namespace() {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("update candidate requires a compiler and the selected UPDATE target"))
	}
	b := duckdbx.Builder()
	sel := selection{builder: b, remaining: c.limits.Nodes, depth: c.limits.Depth, profile: compareFields}
	if err := sel.step(ctx, 1); err != nil {
		return zero, err
	}
	wire, err := materializedWire(ctx, a.Before)
	if err != nil {
		return zero, err
	}
	binding, err := (rowSource{table: a.Table, numbered: true, profile: sel.profile}).emit(ctx, b, wire)
	if err != nil {
		return zero, err
	}
	if err := sel.bindFields(ctx, binding); err != nil {
		return zero, err
	}
	b.Add(", ").Ident("_if_t1").Add(" AS (SELECT ").Ident(binding.Alias).Add(".*, ")
	if u.Predicate == nil {
		b.Add("TRUE")
	} else {
		b.Add("(")
		typ, err := sel.expression(ctx, u.Predicate, 2, inputScope)
		if err != nil {
			return zero, err
		}
		if typ.GetPrimitive() != pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN {
			return zero, errors.ErrInvalidArgument(ctx, errors.New("UPDATE predicate must be boolean"))
		}
		b.Add(") IS TRUE")
	}
	b.Add(" AS ").Ident("_if_sel").Add(" FROM ").Ident(binding.Alias).Add(") SELECT ")
	b.Ident("_if_t1").Add(".").Ident("_if_pos").Add(", ").Ident("_if_t1").Add(".").Ident("_if_sel")
	// Values read the decided relation's unchanged original fields under the same field maps.
	sel.alias = "_if_t1"
	values := make(map[int32]*pb.Expression, len(u.Assignments))
	pos := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	mark := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN}}
	result := &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "row_pos", Type: pos}, {Label: "selected", Type: mark}}}
	for _, as := range u.Assignments {
		if err := sel.step(ctx, 2); err != nil {
			return zero, err
		}
		f := sel.byID[as.FieldId]
		if f == nil {
			return zero, errors.ErrInvalidArgument(ctx, errors.New("UPDATE target is absent from the bound schema"))
		}
		b.Add(", CASE WHEN ").Ident("_if_t1").Add(".").Ident("_if_sel").Add(" THEN ")
		typ, err := sel.expression(ctx, as.Value, 3, inputScope)
		if err != nil {
			return zero, err
		}
		if !typ.EqualVT(f.Type) {
			return zero, errors.ErrInvalidArgument(ctx, errors.New("UPDATE value type differs from its target field"))
		}
		b.Add(" END")
		values[f.Id] = as.Value
		result.Columns = append(result.Columns, &pb.ResultColumn{Label: f.Name, Type: f.Type})
	}
	b.Add(" FROM ").Ident("_if_t1")
	if !sel.updateFits(wire, a.Table.GetSchema().Wire().GetFields(), values) {
		return zero, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted,
			errors.Join(errors.New("UPDATE candidate exceeds compiler bounds"), errors.ErrPermanent))
	}
	return finishStatement(ctx, b, result)
}

// valueSize bounds the encoded cell of a value of field type t, already compiled against s's relation, over one
// original input row whose cells are in the order that at maps field IDs to. The second result is true only if
// a literal, column or COALESCE is known to be non-NULL on that row. Arithmetic and predicates are not evaluated.
func (s *selection) valueSize(e *pb.Expression, t *pb.DataType, row []*pb.Scalar, at map[int32]int) (int, bool) {
	switch v := e.GetNode().(type) {
	case *pb.Expression_Literal:
		return proto.Size(&pb.Scalar{Type: t, Value: v.Literal.Value}), v.Literal.GetNull() == nil
	case *pb.Expression_Column:
		cell := row[at[s.field(v.Column).Id]]
		return proto.Size(&pb.Scalar{Type: t, Value: cell.Value}), cell.GetNull() == nil
	}
	call := e.GetCall()
	switch call.GetFunction() {
	case pb.Function_FUNCTION_ADD, pb.Function_FUNCTION_SUBTRACT, pb.Function_FUNCTION_MULTIPLY, pb.Function_FUNCTION_DIVIDE:
		n := int64(math.MinInt64)
		if t.GetPrimitive() == pb.PrimitiveType_PRIMITIVE_TYPE_INT32 {
			n = math.MinInt32
		}
		return proto.Size(&pb.Scalar{Type: t, Value: &pb.Scalar_Integer{Integer: n}}), false
	case pb.Function_FUNCTION_COALESCE:
	default:
		return proto.Size(&pb.Scalar{Type: t, Value: &pb.Scalar_Boolean{Boolean: true}}), false
	}
	size := 0
	for _, arg := range call.Arguments {
		n, nonNull := s.valueSize(arg, t, row, at)
		size = max(size, n)
		if nonNull {
			return size, true
		}
	}
	return size, false
}

// updateFits reports whether before's candidate fits [updateBytes] whichever rows are selected. All assignments on
// a selected row take effect together; a retained row keeps all its original cells. Rows may decide independently.
// Values are compiled against s's relation. The input's 4096-cell bound also bounds the candidate's cell count.
func (s *selection) updateFits(before *pb.Batch, fields []*pb.Field, values map[int32]*pb.Expression) bool {
	at := make(map[int32]int, len(fields))
	for i, f := range fields {
		at[f.Id] = i
	}
	size := int64(proto.Size(&pb.Batch{Schema: before.Schema}))
	for _, row := range before.Rows {
		retained, assigned := 0, 0
		for i, f := range fields {
			cell := proto.Size(row.Values[i])
			retained += protowire.SizeTag(1) + protowire.SizeBytes(cell)
			if e := values[f.Id]; e != nil {
				cell, _ = s.valueSize(e, f.Type, row.Values, at)
			}
			assigned += protowire.SizeTag(1) + protowire.SizeBytes(cell)
		}
		size += int64(protowire.SizeTag(2) + protowire.SizeBytes(max(retained, assigned)))
		if size > updateBytes {
			return false
		}
	}
	return size <= updateBytes
}
