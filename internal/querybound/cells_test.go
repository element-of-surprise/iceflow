package querybound

import (
	"math"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
)

// TestCountWithinGroup checks each group's size and the distinct domain of a negated null test, regardless of position.
func TestCountWithinGroup(t *testing.T) {
	t.Parallel()
	field := &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 1}}}}
	count := func(distinct bool, args ...*pb.Expression) *pb.Projection {
		call := &pb.Call{Function: pb.Function_FUNCTION_COUNT, Arguments: args, Distinct: distinct}
		return &pb.Projection{Expression: &pb.Expression{Node: &pb.Expression_Call{Call: call}}}
	}
	call := func(fn pb.Function, arg *pb.Expression) *pb.Expression {
		return &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: fn, Arguments: []*pb.Expression{arg}}}}
	}
	total := call(pb.Function_FUNCTION_NOT, call(pb.Function_FUNCTION_IS_NULL, field))
	plan := &pb.QueryPlan{From: &pb.Relation{Source: &pb.Relation_Table{Table: &pb.Scan{Table: &pb.TableIdentifier{Name: "t"}}}},
		Select: []*pb.Projection{count(true, field), count(false), count(false, field), count(false), count(true, total)}}
	wide := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	schema := &pb.ResultSchema{}
	for range plan.Select {
		schema.Columns = append(schema.Columns, &pb.ResultColumn{Type: wide})
	}
	for _, test := range []struct {
		name    string
		counts  [][]int64
		grouped bool
		wantErr bool
	}{
		{"Success: empty global group", [][]int64{{0, 0, 0, 0, 0}}, false, false},
		{"Success: group sizes may decrease", [][]int64{{2, 4, 3, 4, 2}, {0, 1, 0, 1, 1}}, true, false},
		{"Error: distinct count before star exceeds group size", [][]int64{{3, 2, 2, 2, 1}}, true, true},
		{"Error: ordinary count after star exceeds group size", [][]int64{{1, 2, 3, 2, 1}}, false, true},
		{"Error: repeated stars disagree", [][]int64{{0, 2, 0, 3, 1}}, false, true},
		{"Error: three distinct null-test results", [][]int64{{1, 4, 3, 4, 3}}, false, true},
		{"Error: nonempty all-NULL input still has one distinct null-test result", [][]int64{{0, 4, 0, 4, 0}}, false, true},
	} {
		plan.GroupBy = nil
		if test.grouped {
			plan.GroupBy = []*pb.Expression{{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 2}}}}}
		}
		batch := &pb.Batch{Schema: schema}
		for _, counts := range test.counts {
			row := &pb.Row{}
			for _, n := range counts {
				row.Values = append(row.Values, &pb.Scalar{Type: wide, Value: &pb.Scalar_Integer{Integer: n}})
			}
			batch.Rows = append(batch.Rows, row)
		}
		if err := ProjectedCells(plan).Check(t.Context(), batch); (err != nil) != test.wantErr {
			t.Errorf("%s: got %v, wantErr %t", test.name, err, test.wantErr)
		}
	}
}

// TestCountNullablePredicate checks that UNKNOWN contributes nothing to a distinct count, even for a nonempty group.
func TestCountNullablePredicate(t *testing.T) {
	t.Parallel()
	field := func(id int32) *pb.Expression {
		return &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: id}}}}
	}
	call := func(fn pb.Function, args ...*pb.Expression) *pb.Expression {
		return &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: fn, Arguments: args}}}
	}
	less := call(pb.Function_FUNCTION_LESS, field(1), field(2))
	unknown := &pb.Expression{Node: &pb.Expression_Literal{Literal: &pb.Scalar{
		Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN}}, Value: &pb.Scalar_Null{Null: &pb.Null{}}}}}
	falsity := &pb.Expression{Node: &pb.Expression_Literal{Literal: &pb.Scalar{
		Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN}}, Value: &pb.Scalar_Boolean{}}}}
	null := &pb.Expression{Node: &pb.Expression_Literal{Literal: &pb.Scalar{
		Type:  &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}},
		Value: &pb.Scalar_Null{Null: &pb.Null{}},
	}}}
	tests := []struct {
		name     string
		arg      *pb.Expression
		distinct bool
		n        int64
		wantErr  bool
	}{
		{"Success: all inputs UNKNOWN", less, true, 0, false},
		{"Error: equality of two null tests contributes every row in a nonempty group", call(pb.Function_FUNCTION_EQUAL,
			call(pb.Function_FUNCTION_IS_NULL, field(1)), call(pb.Function_FUNCTION_IS_NULL, field(2))), false, 0, true},
		{"Success: equality with one nullable operand may contribute no rows", call(pb.Function_FUNCTION_EQUAL,
			call(pb.Function_FUNCTION_IS_NULL, field(1)), less), false, 0, false},
		{"Error: an ordinary count cannot include an always-UNKNOWN conjunction", call(pb.Function_FUNCTION_AND,
			call(pb.Function_FUNCTION_OR, less, unknown), unknown), false, 1, true},
		{"Error: an always-UNKNOWN disjunction has no distinct non-NULL value", call(pb.Function_FUNCTION_OR,
			call(pb.Function_FUNCTION_AND, less, unknown), unknown), true, 1, true},
		{"Success: conjunction with UNKNOWN can be NULL throughout a nonempty group", call(pb.Function_FUNCTION_AND, less, unknown), true, 0, false},
		{"Success: disjunction with UNKNOWN can count TRUE", call(pb.Function_FUNCTION_OR, less, unknown), true, 1, false},
		{"Error: FALSE is the only countable conjunction result", call(pb.Function_FUNCTION_AND, less, unknown), true, 2, true},
		{"Error: TRUE is the only countable disjunction result", call(pb.Function_FUNCTION_OR, less, unknown), true, 2, true},
		{"Error: a false conjunct leaves only one distinct value", call(pb.Function_FUNCTION_AND,
			less, falsity), true, 2, true},
		{"Error: nonempty group must count at least one distinct conjunction of null tests", call(pb.Function_FUNCTION_AND,
			call(pb.Function_FUNCTION_IS_NULL, field(1)), call(pb.Function_FUNCTION_IS_NULL, field(2))), true, 0, true},
		{"Success: disjunction with a nullable comparison can be UNKNOWN throughout the group", call(pb.Function_FUNCTION_OR,
			call(pb.Function_FUNCTION_IS_NULL, field(1)), less), true, 0, false},
		{"Success: null test of a nullable comparison can have two values", call(pb.Function_FUNCTION_IS_NULL, less), true, 2, false},
		{"Error: null test of a literal cannot count twice", call(pb.Function_FUNCTION_IS_NOT_NULL, null), true, 2, true},
		{"Error: testing an always-UNKNOWN comparison cannot count twice", call(pb.Function_FUNCTION_IS_NULL,
			call(pb.Function_FUNCTION_LESS, field(1), null)), true, 2, true},
		{"Error: negated null-safe comparison cannot have two nullness states", call(pb.Function_FUNCTION_IS_NULL,
			call(pb.Function_FUNCTION_NOT, call(pb.Function_FUNCTION_IS_DISTINCT_FROM, field(1), field(2)))), true, 2, true},
		{"Success: both non-NULL Boolean values", call(pb.Function_FUNCTION_NOT, field(3)), true, 2, false},
		{"Success: ordinary predicate count can exceed two", less, false, 3, false},
		{"Success: null-safe comparison against NULL contributes every row", call(pb.Function_FUNCTION_IS_DISTINCT_FROM, null, field(2)), false, 3, false},
		{"Error: ordinary count of negated comparison to NULL must be zero", call(pb.Function_FUNCTION_NOT,
			call(pb.Function_FUNCTION_GREATER_EQUAL, null, field(2))), false, 1, true},
		{"Error: UNKNOWN counted as a third distinct comparison result", less, true, 3, true},
		{"Error: negated field has no third countable value", call(pb.Function_FUNCTION_NOT, field(3)), true, 3, true},
	}
	for _, test := range tests {
		count := call(pb.Function_FUNCTION_COUNT, test.arg)
		count.GetCall().Distinct = test.distinct
		q := &pb.QueryPlan{From: &pb.Relation{Source: &pb.Relation_Table{Table: &pb.Scan{Table: &pb.TableIdentifier{Name: "t"}}}},
			GroupBy: []*pb.Expression{field(4)}, Select: []*pb.Projection{{Expression: count}}}
		wide := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
		b := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Type: wide}}},
			Rows: []*pb.Row{{Values: []*pb.Scalar{{Type: wide, Value: &pb.Scalar_Integer{Integer: test.n}}}}}}
		if err := ProjectedCells(q).Check(t.Context(), b); (err != nil) != test.wantErr {
			t.Errorf("%s: got %v, wantErr %t", test.name, err, test.wantErr)
		}
	}
}

// TestCountLiteral checks NULL exclusion, constant multiplicity and DISTINCT against empty and nonempty groups.
func TestCountLiteral(t *testing.T) {
	t.Parallel()
	wide := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	number := func(n int64) *pb.Scalar { return &pb.Scalar{Type: wide, Value: &pb.Scalar_Integer{Integer: n}} }
	null := &pb.Scalar{Type: wide, Value: &pb.Scalar_Null{Null: &pb.Null{}}}
	for _, test := range []struct {
		name              string
		literal           *pb.Scalar
		distinct, grouped bool
		count, star       int64
		wantErr           bool
	}{
		{"Success: NULLs do not contribute", null, false, true, 0, 4, false},
		{"Error: distinct NULL was counted", null, true, true, 1, 4, true},
		{"Success: ordinary literal contributes per row", number(0), false, true, 4, 4, false},
		{"Error: ordinary literal misses a row", number(0), false, true, 3, 4, true},
		{"Success: distinct literal in empty global group", number(0), true, false, 0, 0, false},
		{"Success: distinct literal counted once", number(0), true, true, 1, 4, false},
		{"Error: distinct literal counted twice", number(0), true, false, 2, 4, true},
		{"Error: nonempty group missed its only distinct literal", number(0), true, false, 0, 4, true},
	} {
		arg := &pb.Expression{Node: &pb.Expression_Literal{Literal: test.literal}}
		projection := func(call *pb.Call) *pb.Projection {
			return &pb.Projection{Expression: &pb.Expression{Node: &pb.Expression_Call{Call: call}}}
		}
		plan := &pb.QueryPlan{From: &pb.Relation{Source: &pb.Relation_Table{Table: &pb.Scan{Table: &pb.TableIdentifier{Name: "t"}}}},
			Select: []*pb.Projection{projection(&pb.Call{Function: pb.Function_FUNCTION_COUNT, Arguments: []*pb.Expression{arg}, Distinct: test.distinct}),
				projection(&pb.Call{Function: pb.Function_FUNCTION_COUNT})}}
		if test.grouped {
			plan.GroupBy = []*pb.Expression{arg}
		}
		b := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Type: wide}, {Type: wide}}},
			Rows: []*pb.Row{{Values: []*pb.Scalar{number(test.count), number(test.star)}}}}
		if err := ProjectedCells(plan).Check(t.Context(), b); (err != nil) != test.wantErr {
			t.Errorf("%s: got %v, wantErr %t", test.name, err, test.wantErr)
		}
		plan.Select[0], plan.Select[1] = plan.Select[1], plan.Select[0]
		values := b.Rows[0].Values
		values[0], values[1] = values[1], values[0]
		if err := ProjectedCells(plan).Check(t.Context(), b); (err != nil) != test.wantErr {
			t.Errorf("%s (star first): got %v, wantErr %t", test.name, err, test.wantErr)
		}
	}
}

// TestCountPageRefusal verifies a rejected batch cannot spend input rows on its valid prefix.
func TestCountPageRefusal(t *testing.T) {
	t.Parallel()
	wide := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	count := &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_COUNT}}}
	checks := ProjectedCells(&pb.QueryPlan{Select: []*pb.Projection{{Expression: count}}})
	schema := &pb.ResultSchema{Columns: []*pb.ResultColumn{{Type: wide}}}
	one := &pb.Row{Values: []*pb.Scalar{{Type: wide, Value: &pb.Scalar_Integer{Integer: 1}}}}
	// One source-free input is available for the entire sequence, not for each attempt.
	tests := []struct {
		name    string
		rows    []*pb.Row
		wantErr bool
	}{
		{"Error: failure after a valid prefix", []*pb.Row{one, {}}, true},
		{"Success: rejected prefix spent nothing", []*pb.Row{one}, false},
		{"Error: accepted page spent the input", []*pb.Row{one}, true},
	}
	for _, test := range tests {
		if err := checks.Check(t.Context(), &pb.Batch{Schema: schema, Rows: test.rows}); (err != nil) != test.wantErr {
			t.Errorf("%s: got %v, wantErr %t", test.name, err, test.wantErr)
		}
	}
}

// TestCountInputBound distinguishes limits before aggregation from those applied to the aggregate output.
func TestCountInputBound(t *testing.T) {
	t.Parallel()
	table := &pb.Relation{Source: &pb.Relation_Table{Table: &pb.Scan{Table: &pb.TableIdentifier{Name: "t"}}}}
	field := &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 1}}}}
	three, one := uint64(3), uint64(1)
	derived := &pb.Relation{Source: &pb.Relation_Derived{Derived: &pb.DerivedRelation{Alias: "s",
		Query: &pb.QueryPlan{From: table, Select: []*pb.Projection{{Expression: field}}, Limit: &three}}}}
	never := &pb.Expression{Node: &pb.Expression_Literal{Literal: &pb.Scalar{
		Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN}}, Value: &pb.Scalar_Boolean{}}}}
	unequal := &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_NOT_EQUAL, Arguments: []*pb.Expression{never, never}}}}
	nested := &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_NOT_EQUAL, Arguments: []*pb.Expression{never, unequal}}}}
	always := &pb.Expression{Node: &pb.Expression_Literal{Literal: &pb.Scalar{
		Type: never.GetLiteral().Type, Value: &pb.Scalar_Boolean{Boolean: true}}}}
	present := &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_IS_NOT_NULL, Arguments: []*pb.Expression{never}}}}
	unknown := &pb.Expression{Node: &pb.Expression_Literal{Literal: &pb.Scalar{Type: never.GetLiteral().Type, Value: &pb.Scalar_Null{Null: &pb.Null{}}}}}
	different := &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_IS_DISTINCT_FROM, Arguments: []*pb.Expression{never, unknown}}}}
	not := func(e *pb.Expression) *pb.Expression {
		return &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_NOT, Arguments: []*pb.Expression{e}}}}
	}
	boundary := never
	for range 63 {
		boundary = not(boundary)
	}
	wide := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	count := &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_COUNT}}}
	for _, test := range []struct {
		name    string
		from    *pb.Relation
		where   *pb.Expression
		value   int64
		wantErr bool
	}{
		{"Success: outer limit does not bound table input", table, nil, math.MaxInt64, false},
		{"Success: unfiltered source-free input has one row", nil, nil, 1, false},
		{"Error: unfiltered source-free input cannot be empty", nil, nil, 0, true},
		{"Success: literal true retains the implicit row", nil, always, 1, false},
		{"Error: literal true cannot remove the implicit row", nil, always, 0, true},
		{"Success: literal true cannot supply a missing table row", table, always, 0, false},
		{"Error: FALSE IS NOT NULL cannot remove the implicit row", nil, present, 0, true},
		{"Error: FALSE IS DISTINCT FROM NULL cannot remove the implicit row", nil, different, 0, true},
		{"Success: a total predicate cannot supply a missing table row", table, present, 0, false},
		{"Success: UNKNOWN is not false but still removes the implicit row", nil, unknown, 0, false},
		{"Error: NOT FALSE cannot remove the implicit row", nil, not(never), 0, true},
		{"Error: TRUE OR UNKNOWN cannot remove the implicit row", nil, &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{
			Function: pb.Function_FUNCTION_OR, Arguments: []*pb.Expression{always, unknown},
		}}}, 0, true},
		{"Error: double negation keeps a total null test", nil, not(not(present)), 0, true},
		{"Success: NOT UNKNOWN still removes the implicit row", nil, not(unknown), 0, false},
		{"Error: literal reached on the final proof node", nil, boundary, 0, true},
		{"Success: no proof beyond the node budget", nil, not(not(boundary)), 0, false},
		{"Success: filter removes the implicit source-free row", nil, never, 0, false},
		{"Success: exactly the inner limit", derived, nil, 3, false},
		{"Error: exceeds the inner limit", derived, nil, 4, true},
		{"Success: impossible filter still permits a zero count", table, never, 0, false},
		{"Error: impossible filter excludes every input", table, never, 1, true},
		{"Error: false differs from false admits no counted rows", table, unequal, 1, true},
		{"Success: nested false comparison permits count zero", table, nested, 0, false},
		{"Error: nested false comparison admits no counted rows", table, nested, 1, true},
	} {
		query := &pb.QueryPlan{From: test.from, Select: []*pb.Projection{{Expression: count}}, Filter: test.where, Limit: &one}
		batch := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Type: wide}}},
			Rows: []*pb.Row{{Values: []*pb.Scalar{{Type: wide, Value: &pb.Scalar_Integer{Integer: test.value}}}}}}
		if err := ProjectedCells(query).Check(t.Context(), batch); (err != nil) != test.wantErr {
			t.Errorf("%s: got %v, wantErr %t", test.name, err, test.wantErr)
		}
	}
}
