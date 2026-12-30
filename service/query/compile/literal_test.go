package compile_test

import (
	"math"
	"slices"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
)

// TestPredicateQuery checks SQL grouping, argument order and absence of implicit coercion without running DuckDB.
func TestPredicateQuery(t *testing.T) {
	t.Parallel()
	call := func(op pb.Function, args ...*pb.Expression) *pb.Expression {
		return &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: op, Arguments: args}}}
	}
	integer := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT32}}
	one := &pb.Expression{Node: &pb.Expression_Literal{Literal: &pb.Scalar{Type: integer, Value: &pb.Scalar_Integer{Integer: 1}}}}
	null := &pb.Expression{Node: &pb.Expression_Literal{Literal: &pb.Scalar{Type: integer, Value: &pb.Scalar_Null{Null: &pb.Null{}}}}}
	unset := call(pb.Function_FUNCTION_IS_NULL, null)
	set := call(pb.Function_FUNCTION_IS_NOT_NULL, one)
	ne := call(pb.Function_FUNCTION_NOT_EQUAL, null, one)
	const arg = "CAST(? AS INTEGER)"
	tests := []struct {
		name    string
		expr    *pb.Expression
		wantSQL string
		args    []any
		wantErr bool
	}{
		{"Success: nested variadic disjunction", call(pb.Function_FUNCTION_OR, unset, call(pb.Function_FUNCTION_NOT, set), ne),
			"((" + arg + " IS NULL) OR (NOT (" + arg + " IS NOT NULL)) OR (" + arg + " <> " + arg + "))", []any{nil, int32(1), nil, int32(1)}, false},
		{"Success: conjunction of null-safe comparisons", call(pb.Function_FUNCTION_AND, call(pb.Function_FUNCTION_IS_DISTINCT_FROM, null, one),
			call(pb.Function_FUNCTION_IS_NOT_DISTINCT_FROM, one, null)), "((" + arg + " IS DISTINCT FROM " + arg + ") AND (" + arg + " IS NOT DISTINCT FROM " + arg + "))",
			[]any{nil, int32(1), int32(1), nil}, false},
		{"Error: mixed equality types", call(pb.Function_FUNCTION_EQUAL, unset, one), "", nil, true},
		{"Error: nonboolean later operand", call(pb.Function_FUNCTION_OR, unset, set, null), "", nil, true},
		{"Error: nonboolean filter", one, "", nil, true},
	}
	c, err := compile.New(t.Context(), compile.Limits{Depth: 8, Nodes: 32})
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range tests {
		q, err := model.FreezeQuery(t.Context(), &pb.QueryPlan{Select: []*pb.Projection{{Label: "row", Expression: one}}, Filter: test.expr})
		if err != nil {
			t.Fatalf("%s: freeze: %v", test.name, err)
		}
		got, err := c.Query(t.Context(), compile.QueryArgs{Plan: q})
		if test.wantErr {
			if err == nil || got.Query.IsSafe() || got.Args.Len() != 0 || got.Result.Wire() != nil {
				t.Fatalf("%s: got partial statement or missing error: %v, %v", test.name, got, err)
			}
			continue
		}
		if err != nil || got.Query.String() != "SELECT "+arg+" WHERE "+test.wantSQL ||
			!slices.Equal(got.Args.Copy(), append([]any{int32(1)}, test.args...)) {
			t.Errorf("%s: got %v, %v", test.name, got, err)
		}
	}
}

// TestLiteralQuery checks actual trusted SQL, bound values and positional output labels at the exact plan bounds.
// Nothing opens a database; a refused clause, type or bound must not produce a usable partial statement.
func TestLiteralQuery(t *testing.T) {
	t.Parallel()
	const text = `a'quoted"literal`
	proj := func(v *pb.Scalar) *pb.Projection {
		return &pb.Projection{Label: text, Expression: &pb.Expression{Node: &pb.Expression_Literal{Literal: v}}}
	}
	typ := func(p pb.PrimitiveType) *pb.DataType { return &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: p}} }
	tests := []struct {
		name    string
		depth   int
		nodes   int
		edit    func(*pb.QueryPlan)
		wantErr bool
	}{
		{"Success: duplicate labels and typed NULL at both limits", 3, 5, nil, false},
		{"Error: depth limit", 2, 5, nil, true},
		{"Error: node limit", 3, 4, nil, true},
		{"Error: limit outside native range", 3, 5, func(q *pb.QueryPlan) {
			n := uint64(math.MaxInt64) + 1
			q.Limit = &n
		}, true},
		{"Error: offset outside native range", 3, 5, func(q *pb.QueryPlan) { q.Offset = math.MaxUint64 }, true},
		{"Error: order expression is counted even when also projected", 3, 6, func(q *pb.QueryPlan) {
			q.OrderBy = []*pb.Ordering{{Expression: q.Select[0].Expression}}
		}, true},
		{"Error: unsupported clause not silently erased", 3, 5, func(q *pb.QueryPlan) { q.GroupBy = []*pb.Expression{q.Select[0].Expression} }, true},
		{"Error: DISTINCT ordering is limited to projected bound fields", 4, 10, func(q *pb.QueryPlan) {
			q.Distinct = true
			q.OrderBy = []*pb.Ordering{{Expression: q.Select[0].Expression, Direction: pb.Direction_DIRECTION_ASCENDING, Nulls: pb.NullOrder_NULL_ORDER_FIRST}}
		}, true},
		{"Error: unsupported typed NULL not coerced to string", 3, 5, func(q *pb.QueryPlan) {
			q.Select[1].Expression.GetLiteral().Type = &pb.DataType{Kind: &pb.DataType_FixedBytes{FixedBytes: 16}}
		}, true},
		{"Error: timestamp before supported civil calendar", 3, 5, func(q *pb.QueryPlan) {
			q.Select[0] = proj(&pb.Scalar{Type: typ(pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP), Value: &pb.Scalar_Temporal{Temporal: -62135596800000001}})
		}, true},
		{"Error: timestamp instant after supported civil calendar", 3, 5, func(q *pb.QueryPlan) {
			q.Select[0] = proj(&pb.Scalar{Type: typ(pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ), Value: &pb.Scalar_Temporal{Temporal: 253402300800000000}})
		}, true},
		{"Error: DATE before supported civil calendar", 3, 5, func(q *pb.QueryPlan) {
			q.Select[0] = proj(&pb.Scalar{Type: typ(pb.PrimitiveType_PRIMITIVE_TYPE_DATE), Value: &pb.Scalar_Temporal{Temporal: -719163}})
		}, true},
		{"Error: DATE after supported civil calendar", 3, 5, func(q *pb.QueryPlan) {
			q.Select[0] = proj(&pb.Scalar{Type: typ(pb.PrimitiveType_PRIMITIVE_TYPE_DATE), Value: &pb.Scalar_Temporal{Temporal: 2932897}})
		}, true},
		{"Error: NaN payload must not be silently canonicalized", 3, 5, func(q *pb.QueryPlan) {
			q.Select[0] = proj(&pb.Scalar{Type: typ(pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT32), Value: &pb.Scalar_Float32Bits{Float32Bits: 0x7fc00001}})
		}, true},
		{"Error: negative infinity is outside the finite float subset", 3, 5, func(q *pb.QueryPlan) {
			q.Select[0] = proj(&pb.Scalar{Type: typ(pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64), Value: &pb.Scalar_Float64Bits{Float64Bits: 0xfff0000000000000}})
		}, true},
	}
	for _, test := range tests {
		ctx := t.Context()
		q := &pb.QueryPlan{Select: []*pb.Projection{
			proj(&pb.Scalar{Type: typ(pb.PrimitiveType_PRIMITIVE_TYPE_STRING), Value: &pb.Scalar_Text{Text: text}}),
			proj(&pb.Scalar{Type: typ(pb.PrimitiveType_PRIMITIVE_TYPE_INT32), Value: &pb.Scalar_Null{Null: &pb.Null{}}}),
		}}
		if test.edit != nil {
			test.edit(q)
		}
		plan, err := model.FreezeQuery(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		c, err := compile.New(ctx, compile.Limits{Depth: test.depth, Nodes: test.nodes})
		if err != nil {
			t.Fatal(err)
		}
		got, err := c.Query(ctx, compile.QueryArgs{Plan: plan})
		if test.wantErr {
			if err == nil || got.Query.IsSafe() || got.Args.Len() != 0 || got.Result.Wire() != nil {
				t.Fatalf("%s: partial statement or missing error: %v, %v", test.name, got, err)
			}
			continue
		}
		if err != nil || !got.Query.IsSafe() || got.Query.String() != "SELECT CAST(? AS VARCHAR), CAST(? AS INTEGER)" ||
			got.Args.Len() != 2 || got.Args.Get(0) != text || got.Args.Get(1) != nil {
			t.Fatalf("%s: got %v, %v", test.name, got, err)
		}
		cols := got.Result.Wire().Columns
		if len(cols) != 2 || cols[0].Label != text || cols[1].Label != text || cols[0].Type.GetPrimitive() != pb.PrimitiveType_PRIMITIVE_TYPE_STRING ||
			cols[1].Type.GetPrimitive() != pb.PrimitiveType_PRIMITIVE_TYPE_INT32 {
			t.Fatalf("%s: output columns %v", test.name, cols)
		}
	}
}
