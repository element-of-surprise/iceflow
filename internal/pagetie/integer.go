// Package pagetie recognizes typed sort expressions whose ties preserve an input value.
package pagetie

import pb "github.com/element-of-surprise/iceflow/proto"

// IntegerField borrows the direct field from an injective, everywhere-defined signed integer operation on a field
// and a literal, or returns nil if not recognized. The caller must still bind the expression and check operand types.
// All recognized operations preserve NULL. In particular -1 minus the field reverses the full signed range.
func IntegerField(call *pb.Call) *pb.Expression {
	if len(call.GetArguments()) != 2 {
		return nil
	}
	for i, arg := range call.Arguments {
		field := call.Arguments[1-i]
		n, ok := arg.GetLiteral().GetValue().(*pb.Scalar_Integer)
		if !ok || field.GetColumn() == nil {
			continue
		}
		switch call.Function {
		case pb.Function_FUNCTION_ADD:
			if n.Integer == 0 {
				return field
			}
		case pb.Function_FUNCTION_SUBTRACT:
			if i == 1 && n.Integer == 0 || i == 0 && n.Integer == -1 {
				return field
			}
		case pb.Function_FUNCTION_MULTIPLY, pb.Function_FUNCTION_DIVIDE:
			if n.Integer == 1 && (call.Function == pb.Function_FUNCTION_MULTIPLY || i == 1) {
				return field
			}
		}
	}
	return nil
}
