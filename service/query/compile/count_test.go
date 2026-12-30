package compile_test

import (
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/engine"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/gostdlib/base/values/immutable"
)

// TestDistinctIntegerFallback checks that sorting a projected COALESCE preserves the exact bound literal,
// its position and NULL versus zero. Arithmetic sharing the same operands cannot stand in for a projected operation.
func TestDistinctIntegerFallback(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	sc, err := model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{{Id: 1, Name: "id", Type: typ}}})
	if err != nil {
		t.Fatal(err)
	}
	b := engine.Binding{Table: model.TableID{1}, Name: model.NewTableName("s", "t"), LogicalAlias: "t", Alias: "_if_t0",
		Schema: sc, FieldNames: immutable.NewMap(map[int32]string{1: "_if_f1"}), Metadata: model.ObjectRef{Location: "fixture"}}
	c, err := compile.New(ctx, compile.Limits{Depth: 8, Nodes: 32})
	if err != nil {
		t.Fatal(err)
	}
	field := joinCol("t", 1)
	lit := func(n int64) *pb.Expression {
		return &pb.Expression{Node: &pb.Expression_Literal{Literal: &pb.Scalar{Type: typ, Value: &pb.Scalar_Integer{Integer: n}}}}
	}
	null := lit(0)
	null.GetLiteral().Value = &pb.Scalar_Null{Null: &pb.Null{}}
	fallback := func(a, b *pb.Expression) *pb.Expression { return joinCall(pb.Function_FUNCTION_COALESCE, a, b) }
	for _, test := range []struct {
		name    string
		order   *pb.Expression
		wantErr bool
	}{
		{"Success: same projected fallback", fallback(field, lit(0)), false},
		{"Error: changed integer", fallback(field, lit(1)), true},
		{"Error: zero is not NULL", fallback(field, null), true},
		{"Error: reversed operands", fallback(lit(0), field), true},
		{"Error: addition is not the selected fallback", joinCall(pb.Function_FUNCTION_ADD, field, lit(0)), true},
		{"Error: standalone field is not its fallback", field, true},
	} {
		q := &pb.QueryPlan{Distinct: true, From: &pb.Relation{Source: &pb.Relation_Table{Table: &pb.Scan{Table: &pb.TableIdentifier{Namespace: "s", Name: "t"}}}},
			Select:  []*pb.Projection{{Label: "k", Expression: fallback(field, lit(0))}},
			OrderBy: []*pb.Ordering{{Expression: test.order, Direction: pb.Direction_DIRECTION_ASCENDING, Nulls: pb.NullOrder_NULL_ORDER_LAST}}}
		plan, err := model.FreezeQuery(ctx, q)
		if err != nil {
			t.Fatal(test.name, err)
		}
		stmt, err := c.Query(ctx, compile.QueryArgs{Plan: plan, Bindings: immutable.NewSlice([]engine.Binding{b})})
		if test.wantErr {
			if errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION || stmt.Query.IsSafe() {
				t.Fatalf("%s: expected refusal without executable SQL: %v", test.name, err)
			}
		} else if err != nil || stmt.Args.Len() != 2 || stmt.Args.Get(0) != int64(0) || stmt.Args.Get(1) != int64(0) {
			t.Fatalf("%s: missing bound fallback: %v", test.name, err)
		}
	}
}

// TestComputedGlobalQuery checks bound argument order and distinguishes fields inside an aggregate from
// ungrouped fields anywhere else in the output, including an earlier argument of the enclosing expression.
func TestComputedGlobalQuery(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	sc, err := model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{{Id: 1, Name: "id", Type: typ}}})
	if err != nil {
		t.Fatal(err)
	}
	b := engine.Binding{Table: model.TableID{1}, Name: model.NewTableName("s", "t"), LogicalAlias: "t", Alias: "_if_t0", Schema: sc, FieldNames: immutable.NewMap(map[int32]string{1: "_if_f1"}), Metadata: model.ObjectRef{Location: "fixture"}}
	ref := &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 1}}}}
	lit := func(n int64) *pb.Expression {
		return &pb.Expression{Node: &pb.Expression_Literal{Literal: &pb.Scalar{Type: typ, Value: &pb.Scalar_Integer{Integer: n}}}}
	}
	call := func(f pb.Function, args ...*pb.Expression) *pb.Expression {
		return &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: f, Arguments: args}}}
	}
	max := call(pb.Function_FUNCTION_MAX, ref)
	fallback := call(pb.Function_FUNCTION_COALESCE, max, lit(7), lit(9))
	tests := []struct {
		name    string
		outputs []*pb.Expression
		order   *pb.Expression
		wantErr bool
	}{
		{"Success: computed global aggregate binds both fallbacks", []*pb.Expression{fallback}, nil, false},
		{"Success: ordering by an unprojected aggregate", []*pb.Expression{fallback}, max, false},
		{"Error: free field before aggregate", []*pb.Expression{call(pb.Function_FUNCTION_COALESCE, ref, max)}, nil, true},
		{"Error: free field projected before aggregate", []*pb.Expression{ref, fallback}, nil, true},
		{"Error: free field projected after aggregate", []*pb.Expression{fallback, ref}, nil, true},
		{"Error: free field inside global ordering expression", []*pb.Expression{fallback}, call(pb.Function_FUNCTION_COALESCE, max, ref), true},
		{"Error: ordering aggregate cannot collapse a projected input field", []*pb.Expression{ref}, max, true},
	}
	c, err := compile.New(ctx, compile.Limits{Depth: 8, Nodes: 32})
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range tests {
		q := &pb.QueryPlan{From: &pb.Relation{Source: &pb.Relation_Table{Table: &pb.Scan{Table: &pb.TableIdentifier{Namespace: "s", Name: "t"}}}}}
		for _, out := range test.outputs {
			q.Select = append(q.Select, &pb.Projection{Label: "v", Expression: out})
		}
		if test.order != nil {
			q.OrderBy = []*pb.Ordering{{Expression: test.order, Direction: pb.Direction_DIRECTION_ASCENDING, Nulls: pb.NullOrder_NULL_ORDER_LAST}}
		}
		plan, err := model.FreezeQuery(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", test.name, err)
		}
		stmt, err := c.Query(ctx, compile.QueryArgs{Plan: plan, Bindings: immutable.NewSlice([]engine.Binding{b})})
		if test.wantErr {
			if errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION || stmt.Query.IsSafe() || stmt.Args.Len() != 0 || stmt.Result.Wire() != nil {
				t.Fatalf("%s: partial statement or wrong error: %v", test.name, err)
			}
			continue
		}
		want := `SELECT COALESCE(MAX("_if_t0"."_if_f1"), CAST(? AS BIGINT), CAST(? AS BIGINT)) FROM "_if_t0"`
		if test.order != nil {
			want += ` ORDER BY MAX("_if_t0"."_if_f1") ASC NULLS LAST`
		}
		if err != nil || stmt.Query.String() != want || stmt.Args.Len() != 2 || stmt.Args.Get(0) != int64(7) || stmt.Args.Get(1) != int64(9) {
			t.Fatalf("%s: got %v, %v", test.name, stmt, err)
		}
	}
}

// TestCountQuery checks direct global COUNT projections, nested argument charges and bound parameters.
// Unsupported clauses return no executable partial statement.
func TestCountQuery(t *testing.T) {
	t.Parallel()
	count := func(args ...*pb.Expression) *pb.Expression {
		return &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_COUNT, Arguments: args}}}
	}
	lit := &pb.Expression{Node: &pb.Expression_Literal{Literal: &pb.Scalar{
		Type:  &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_STRING}},
		Value: &pb.Scalar_Text{Text: "x'y"},
	}}}
	tests := []struct {
		name    string
		edit    func(*pb.QueryPlan)
		depth   int
		wantErr pb.ErrorKind
	}{
		{"Success: two global counts and one bound argument", nil, 4, 0},
		{"Error: count argument exceeds depth", nil, 3, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{"Error: aggregate in filter", func(q *pb.QueryPlan) { q.Filter = count() }, 4, pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{"Error: aggregate inside aggregate", func(q *pb.QueryPlan) { q.Select[0].Expression = count(count()) }, 4, pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{"Error: summing INT64 would require a wider result", func(q *pb.QueryPlan) {
			call := q.Select[1].Expression.GetCall()
			call.Function = pb.Function_FUNCTION_SUM
			call.Arguments[0] = &pb.Expression{Node: &pb.Expression_Literal{Literal: &pb.Scalar{
				Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}, Value: &pb.Scalar_Integer{Integer: 1},
			}}}
		}, 4, pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{"Error: Boolean minimum has no supported ordering", func(q *pb.QueryPlan) {
			call := q.Select[1].Expression.GetCall()
			call.Function = pb.Function_FUNCTION_MIN
			call.Arguments[0] = &pb.Expression{Node: &pb.Expression_Literal{Literal: &pb.Scalar{
				Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN}}, Value: &pb.Scalar_Boolean{Boolean: true},
			}}}
		}, 4, pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{"Error: ordered comparison does not coerce integer widths", func(q *pb.QueryPlan) {
			args := []*pb.Expression{}
			for _, p := range []pb.PrimitiveType{pb.PrimitiveType_PRIMITIVE_TYPE_INT32, pb.PrimitiveType_PRIMITIVE_TYPE_INT64} {
				args = append(args, &pb.Expression{Node: &pb.Expression_Literal{Literal: &pb.Scalar{
					Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: p}}, Value: &pb.Scalar_Integer{Integer: 1},
				}}})
			}
			q.Filter = &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_LESS, Arguments: args}}}
		}, 4, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: unresolved grouping", func(q *pb.QueryPlan) { q.GroupBy = []*pb.Expression{lit} }, 4, pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{"Error: nested aggregate in ordering", func(q *pb.QueryPlan) {
			q.OrderBy = []*pb.Ordering{{Expression: count(count()), Direction: pb.Direction_DIRECTION_ASCENDING}}
		}, 4, pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
	}
	for _, test := range tests {
		q := &pb.QueryPlan{Select: []*pb.Projection{{Label: "all", Expression: count()}, {Label: "some", Expression: count(lit)}}}
		q.Select[1].Expression.GetCall().Distinct = true
		if test.edit != nil {
			test.edit(q)
		}
		plan, err := model.FreezeQuery(t.Context(), q)
		if err != nil {
			t.Fatalf("%s: fixture: %v", test.name, err)
		}
		c, err := compile.New(t.Context(), compile.Limits{Depth: test.depth, Nodes: 12})
		if err != nil {
			t.Fatal(err)
		}
		stmt, err := c.Query(t.Context(), compile.QueryArgs{Plan: plan})
		if test.wantErr != 0 {
			if errors.Details(err).GetKind() != test.wantErr || stmt.Query.IsSafe() || stmt.Args.Len() != 0 || stmt.Result.Wire() != nil {
				t.Fatalf("%s: executable statement or wrong refusal: %v", test.name, err)
			}
			continue
		}
		if err != nil || stmt.Query.String() != `SELECT COUNT(*), COUNT(DISTINCT CAST(? AS VARCHAR) COLLATE "C")` ||
			stmt.Args.Len() != 1 || stmt.Args.Get(0) != "x'y" {
			t.Fatalf("%s: %v, %v", test.name, stmt, err)
		}
	}
}
