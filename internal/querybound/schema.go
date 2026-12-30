package querybound

import (
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// CheckSchema compares the result width and positional labels of a validated plan, including duplicate and empty
// labels. It checks literal and literal MIN/MAX types and nullable predicate types without binding input columns.
// [CellChecks.Check] handles direct COUNT and total predicates. Agreement does not prove correct query execution.
func CheckSchema(plan *pb.QueryPlan, schema *pb.ResultSchema) error {
	columns := schema.GetColumns()
	if len(columns) != len(plan.GetSelect()) {
		return errors.New("result column count differs from query projection")
	}
	for i, p := range plan.GetSelect() {
		if columns[i].GetLabel() != p.GetLabel() {
			return errors.New("result column label differs from query projection")
		}
		expr, got := p.GetExpression(), columns[i].GetType()
		if lit := expr.GetLiteral(); lit != nil && !lit.GetType().EqualVT(got) {
			return errors.New("result column type differs from projected literal type")
		}
		switch expr.GetCall().GetFunction() {
		case pb.Function_FUNCTION_MIN, pb.Function_FUNCTION_MAX:
			if args := expr.GetCall().GetArguments(); len(args) == 1 {
				if lit := args[0].GetLiteral(); lit != nil && !lit.GetType().EqualVT(got) {
					return errors.New("result column type differs from the MIN/MAX literal type")
				}
			}
		case pb.Function_FUNCTION_EQUAL, pb.Function_FUNCTION_NOT_EQUAL, pb.Function_FUNCTION_LESS,
			pb.Function_FUNCTION_LESS_EQUAL, pb.Function_FUNCTION_GREATER, pb.Function_FUNCTION_GREATER_EQUAL,
			pb.Function_FUNCTION_AND, pb.Function_FUNCTION_OR, pb.Function_FUNCTION_NOT:
			if got.GetPrimitive() != pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN {
				return errors.New("projected predicate requires a BOOLEAN result column")
			}
		}
	}
	return nil
}
