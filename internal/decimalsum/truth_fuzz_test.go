package decimalsum

import (
	"bytes"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
)

// FuzzTruthProof checks filter, nullability and distinct Boolean bounds over all nine assignments to two nullable columns.
// Postfix instructions build both the protobuf and its truth table, including flat two- and three-operand AND and
// OR calls. An inconclusive proof is always permitted.
func FuzzTruthProof(f *testing.F) {
	f.Add([]byte{3, 1, 8, 4, 2, 9, 11, 5, 1, 13})
	f.Add([]byte{0, 3, 9, 1, 8, 6})
	f.Add([]byte{3, 1, 9, 1, 8})
	f.Add([]byte{3, 1, 0, 14, 6})
	f.Add([]byte{4, 1, 2, 15, 5})
	f.Add([]byte{0, 2, 3, 15, 4, 1, 14})
	f.Add(append(append([]byte{3}, bytes.Repeat([]byte{5}, 64)...), 0, 8))
	f.Fuzz(func(t *testing.T, program []byte) {
		if len(program) > 96 {
			return
		}
		type term struct {
			expr   *pb.Expression
			values [9]int
		}
		boolean := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN}}
		ops := [...]pb.Function{pb.Function_FUNCTION_NOT, pb.Function_FUNCTION_IS_NULL, pb.Function_FUNCTION_IS_NOT_NULL,
			pb.Function_FUNCTION_AND, pb.Function_FUNCTION_OR, pb.Function_FUNCTION_EQUAL, pb.Function_FUNCTION_NOT_EQUAL,
			pb.Function_FUNCTION_IS_DISTINCT_FROM, pb.Function_FUNCTION_IS_NOT_DISTINCT_FROM,
			pb.Function_FUNCTION_AND, pb.Function_FUNCTION_OR}
		var stack []term
		for _, b := range program {
			op := int(b) % (5 + len(ops))
			var out term
			switch {
			case op < 3:
				// Order the values FALSE < UNKNOWN < TRUE so min and max implement SQL AND and OR.
				s := &pb.Scalar{Type: boolean, Value: &pb.Scalar_Boolean{Boolean: op == 2}}
				if op == 1 {
					s.Value = &pb.Scalar_Null{Null: &pb.Null{}}
				}
				out.expr = &pb.Expression{Node: &pb.Expression_Literal{Literal: s}}
				for i := range out.values {
					out.values[i] = op
				}
			case op < 5:
				col := &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: int32(op - 2)}}
				out.expr = &pb.Expression{Node: &pb.Expression_Column{Column: col}}
				for i := range out.values {
					if op == 3 {
						out.values[i] = i / 3
					} else {
						out.values[i] = i % 3
					}
				}
			default:
				fn := ops[op-5]
				arity := 1
				if op >= 8 {
					arity = 2
				}
				if op >= 14 {
					arity = 3
				}
				if len(stack) < arity {
					continue
				}
				args := stack[len(stack)-arity:]
				c := &pb.Call{Function: fn}
				for _, arg := range args {
					c.Arguments = append(c.Arguments, arg.expr)
				}
				out.expr = &pb.Expression{Node: &pb.Expression_Call{Call: c}}
				for i, x := range args[0].values {
					y := args[arity-1].values[i]
					var truth bool
					switch fn {
					case pb.Function_FUNCTION_NOT:
						out.values[i] = 2 - x
						continue
					case pb.Function_FUNCTION_AND:
						out.values[i] = x
						for _, arg := range args[1:] {
							out.values[i] = min(out.values[i], arg.values[i])
						}
						continue
					case pb.Function_FUNCTION_OR:
						out.values[i] = x
						for _, arg := range args[1:] {
							out.values[i] = max(out.values[i], arg.values[i])
						}
						continue
					case pb.Function_FUNCTION_IS_NULL, pb.Function_FUNCTION_IS_NOT_NULL:
						truth = (x == 1) == (fn == pb.Function_FUNCTION_IS_NULL)
					case pb.Function_FUNCTION_EQUAL, pb.Function_FUNCTION_NOT_EQUAL:
						if x == 1 || y == 1 {
							out.values[i] = 1
							continue
						}
						truth = (x == y) == (fn == pb.Function_FUNCTION_EQUAL)
					case pb.Function_FUNCTION_IS_DISTINCT_FROM, pb.Function_FUNCTION_IS_NOT_DISTINCT_FROM:
						truth = (x == y) == (fn == pb.Function_FUNCTION_IS_NOT_DISTINCT_FROM)
					}
					if truth {
						out.values[i] = 2
					}
				}
				stack = stack[:len(stack)-arity]
				keep, exclude, present := KeepsAll(out.expr), ExcludesAll(out.expr), NeverNull(out.expr)
				var hasTrue, hasFalse bool
				for i, value := range out.values {
					hasTrue = hasTrue || value == 2
					hasFalse = hasFalse || value == 0
					if keep && value != 2 || exclude && value == 2 || present && value == 1 {
						t.Fatalf("%v: assignment (%d,%d) gives %d, keep=%t exclude=%t present=%t", out.expr, i/3, i%3, value, keep, exclude, present)
					}
				}
				if hasTrue && hasFalse && AtMostOneBoolean(out.expr) {
					t.Fatalf("%v: both FALSE and TRUE occur", out.expr)
				}
				if (hasTrue || hasFalse) && AlwaysUnknown(out.expr) {
					t.Fatalf("%v: a non-NULL result occurs despite an always-UNKNOWN proof", out.expr)
				}
			}
			stack = append(stack, out)
		}
	})
}
