package querybound

import (
	"math"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
)

// TestGroupRows checks bounds from grouping keys even when they are not projected, before applying OFFSET and LIMIT.
func TestGroupRows(t *testing.T) {
	t.Parallel()
	field := &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 1}}}}
	nullTest := &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_IS_NULL, Arguments: []*pb.Expression{field}}}}
	present := &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_NOT, Arguments: []*pb.Expression{nullTest}}}}
	equal := &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_EQUAL, Arguments: []*pb.Expression{field, field}}}}
	count := &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_COUNT}}}
	unknown := &pb.Expression{Node: &pb.Expression_Literal{Literal: &pb.Scalar{
		Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN}}, Value: &pb.Scalar_Null{Null: &pb.Null{}}}}}
	orUnknown := &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_OR, Arguments: []*pb.Expression{equal, unknown}}}}
	table := &pb.Relation{Source: &pb.Relation_Table{Table: &pb.Scan{Table: &pb.TableIdentifier{Name: "t"}}}}
	tests := []struct {
		name     string
		keys     []*pb.Expression
		project  *pb.Expression
		distinct bool
		offset   uint64
		want     uint64
	}{
		{"Success: hidden null test permits two groups", []*pb.Expression{nullTest}, count, false, 0, 2},
		{"Success: hidden negated null test permits two groups", []*pb.Expression{present}, count, false, 0, 2},
		{"Success: hidden disjunction with UNKNOWN leaves no third group after offset", []*pb.Expression{orUnknown}, count, false, 2, 0},
		{"Success: offset follows grouping of nullable predicates", []*pb.Expression{equal, nullTest}, count, false, 2, 4},
		{"Success: smaller distinct projection bound survives", []*pb.Expression{equal, nullTest}, nullTest, true, 0, 2},
		{"Success: unknown grouping key leaves the output limit", []*pb.Expression{field}, count, false, 0, 10},
	}
	for _, test := range tests {
		q := &pb.QueryPlan{From: table, Select: []*pb.Projection{{Expression: test.project}}, GroupBy: test.keys,
			Distinct: test.distinct, Offset: test.offset, Limit: new(uint64(10))}
		if got, ok := Rows(q); !ok || got != test.want {
			t.Errorf("%s: got (%d,%t), want (%d,true)", test.name, got, ok, test.want)
		}
	}
}

// TestDistinctRows checks nullable and non-nullable predicate domains without assuming independent columns or inputs.
func TestDistinctRows(t *testing.T) {
	t.Parallel()
	col := func(id int32) *pb.Expression {
		return &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: id}}}}
	}
	field := col(1)
	call := func(f pb.Function, args ...*pb.Expression) *pb.Expression {
		return &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: f, Arguments: args}}}
	}
	nullable := call(pb.Function_FUNCTION_EQUAL, field, col(2))
	total := call(pb.Function_FUNCTION_IS_NOT_DISTINCT_FROM, field, col(2))
	truth := &pb.Expression{Node: &pb.Expression_Literal{Literal: &pb.Scalar{
		Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN}}, Value: &pb.Scalar_Boolean{Boolean: true}}}}
	keys := []*pb.Expression{call(pb.Function_FUNCTION_IS_NULL, col(3)), nullable}
	null := &pb.Expression{Node: &pb.Expression_Literal{Literal: &pb.Scalar{Type: truth.GetLiteral().Type,
		Value: &pb.Scalar_Null{Null: &pb.Null{}}}}}
	many := make([]*pb.Expression, 64)
	for i := range many {
		many[i] = call(pb.Function_FUNCTION_IS_NULL, col(int32(i+1)))
	}
	tests := []struct {
		name     string
		keys     []*pb.Expression
		distinct bool
		offset   uint64
		want     uint64
		known    bool
	}{
		{"Success: ordinary equality admits UNKNOWN", []*pb.Expression{nullable}, true, 0, 3, true},
		{"Success: equality of total predicates cannot produce a third key", []*pb.Expression{call(pb.Function_FUNCTION_EQUAL,
			call(pb.Function_FUNCTION_IS_NULL, field), total)}, true, 2, 0, true},
		{"Success: true disjunct leaves no second key after offset", []*pb.Expression{call(pb.Function_FUNCTION_OR,
			nullable, total, truth)}, true, 1, 0, true},
		{"Success: UNKNOWN conjunct can still produce false or NULL", []*pb.Expression{call(pb.Function_FUNCTION_AND,
			null, nullable)}, true, 0, 2, true},
		{"Success: conjunction of total predicates leaves no third distinct key", []*pb.Expression{call(pb.Function_FUNCTION_AND,
			total, call(pb.Function_FUNCTION_IS_NULL, field))}, true, 2, 0, true},
		{"Success: disjunction with nullable equality can still yield UNKNOWN", []*pb.Expression{call(pb.Function_FUNCTION_OR,
			total, nullable)}, true, 0, 3, true},
		{"Success: null test of ordinary equality can distinguish two keys", []*pb.Expression{call(pb.Function_FUNCTION_IS_NULL, nullable)}, true, 0, 2, true},
		{"Success: null test of null-safe equality leaves no second key", []*pb.Expression{call(pb.Function_FUNCTION_IS_NULL, total)}, true, 1, 0, true},
		{"Success: presence test of a negated comparison to NULL leaves no second key", []*pb.Expression{call(pb.Function_FUNCTION_IS_NOT_NULL,
			call(pb.Function_FUNCTION_NOT, call(pb.Function_FUNCTION_EQUAL, null, field)))}, true, 1, 0, true},
		{"Success: two literal operands yield one null-safe comparison key", []*pb.Expression{call(pb.Function_FUNCTION_IS_DISTINCT_FROM, null, truth)}, true, 0, 1, true},
		{"Success: negated comparison to NULL has only UNKNOWN", []*pb.Expression{call(pb.Function_FUNCTION_NOT,
			call(pb.Function_FUNCTION_NOT_EQUAL, null, field))}, true, 1, 0, true},
		{"Success: null-safe equality never yields UNKNOWN", []*pb.Expression{total}, true, 0, 2, true},
		{"Success: negating null-safe equality leaves no third value after offset", []*pb.Expression{call(pb.Function_FUNCTION_NOT, total)}, true, 2, 0, true},
		{"Success: double negation preserves a nullable field domain", []*pb.Expression{call(pb.Function_FUNCTION_NOT, call(pb.Function_FUNCTION_NOT, field))}, true, 0, 3, true},
		{"Success: a negated Boolean literal is still constant", []*pb.Expression{call(pb.Function_FUNCTION_NOT, truth)}, true, 0, 1, true},
		{"Success: mixed predicate tuple before offset", keys, true, 1, 5, true},
		{"Success: ordinary projection can repeat", keys, false, 0, 0, false},
		{"Success: unknown field can distinguish more tuples", append([]*pb.Expression{field}, keys...), true, 0, 0, false},
		{"Success: representable tuple product", many[:63], true, 1, 1<<63 - 1, true},
		{"Success: overflowing product remains unknown before offset", many, true, math.MaxUint64, 0, false},
	}
	for _, test := range tests {
		q := &pb.QueryPlan{From: &pb.Relation{Source: &pb.Relation_Table{Table: &pb.Scan{Table: &pb.TableIdentifier{Name: "t"}}}},
			Distinct: test.distinct, Offset: test.offset}
		for _, key := range test.keys {
			q.Select = append(q.Select, &pb.Projection{Expression: key})
		}
		if got, ok := Rows(q); got != test.want || ok != test.known {
			t.Errorf("%s: got (%d,%t), want (%d,%t)", test.name, got, ok, test.want, test.known)
		}
	}
}
