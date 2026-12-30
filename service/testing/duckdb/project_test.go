package duckdb_test

import (
	"math"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/engine/duckdb"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"google.golang.org/protobuf/proto"
)

// TestProjectionPage checks exact native pages and refusal without a batch when either count exceeds the signed range.
func TestProjectionPage(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, err := compile.New(ctx, compile.Limits{Depth: 3, Nodes: 5})
	if err != nil {
		t.Fatal(err)
	}
	db := openMemory(t)
	literal := &pb.Expression{Node: &pb.Expression_Literal{Literal: &pb.Scalar{
		Type:  &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT32}},
		Value: &pb.Scalar_Integer{Integer: 23},
	}}}
	zero, high, over := uint64(0), uint64(math.MaxInt64), uint64(math.MaxInt64)+1
	tests := []struct {
		name    string
		limit   *uint64
		offset  uint64
		rows    int
		wantErr bool
	}{
		{"Success: absent limit admits the row", nil, 0, 1, false},
		{"Success: explicit zero returns only the schema", &zero, 0, 0, false},
		{"Success: maximum limit does not truncate", &high, 0, 1, false},
		{"Success: offset without limit", nil, high, 0, false},
		{"Success: large offset and limit do not wrap", &high, high, 0, false},
		{"Error: limit exceeds native range by one", &over, 0, 0, true},
		{"Error: zero limit cannot hide offset outside native range", &zero, over, 0, true},
	}
	for _, test := range tests {
		plan, err := model.FreezeQuery(ctx, &pb.QueryPlan{Select: []*pb.Projection{{Label: "v", Expression: literal}},
			OrderBy: []*pb.Ordering{{Expression: literal}}, Limit: test.limit, Offset: test.offset})
		if err != nil {
			t.Fatal(err)
		}
		got, err := duckdb.Project(ctx, duckdb.ProjectArgs{Compiler: c, Database: db, Plan: plan, Bytes: 256})
		b := got.Wire()
		if test.wantErr {
			// A caller must distinguish an unsupported page count from a successful empty page.
			if errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION || b != nil {
				t.Fatalf("%s: got %v, %v", test.name, b, err)
			}
			continue
		}
		v := literal.GetLiteral()
		want := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "v", Type: v.Type}}}}
		if test.rows == 1 {
			want.Rows = []*pb.Row{{Values: []*pb.Scalar{v}}}
		}
		if err != nil || !proto.Equal(b, want) {
			t.Fatalf("%s: got %v, %v; want %v", test.name, b, err, want)
		}
	}
}

// TestSourceFreeCount checks star, null-test and negated literal counts against DuckDB's implicit input row.
// For filters with a known outcome, including a decisive third operand after UNKNOWN, the native count must pass
// and its opposite must fail in the same result schema.
// OFFSET removes the row, not its schema.
func TestSourceFreeCount(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := openMemory(t)
	c, err := compile.New(ctx, compile.Limits{Depth: 5, Nodes: 32})
	if err != nil {
		t.Fatal(err)
	}
	count := &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_COUNT}}}
	never := &pb.Expression{Node: &pb.Expression_Literal{Literal: &pb.Scalar{
		Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN}}, Value: &pb.Scalar_Boolean{},
	}}}
	always := &pb.Expression{Node: &pb.Expression_Literal{Literal: &pb.Scalar{
		Type: never.GetLiteral().Type, Value: &pb.Scalar_Boolean{Boolean: true}}}}
	unknown := &pb.Expression{Node: &pb.Expression_Literal{Literal: &pb.Scalar{
		Type: never.GetLiteral().Type, Value: &pb.Scalar_Null{Null: &pb.Null{}}}}}
	call := func(fn pb.Function, args ...*pb.Expression) *pb.Expression {
		return &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: fn, Arguments: args}}}
	}
	countTest := call(pb.Function_FUNCTION_COUNT, call(pb.Function_FUNCTION_IS_NOT_NULL, unknown))
	countFalse := call(pb.Function_FUNCTION_COUNT, call(pb.Function_FUNCTION_NOT, always))
	countFalse.GetCall().Distinct = true
	countNull := call(pb.Function_FUNCTION_COUNT, call(pb.Function_FUNCTION_NOT, unknown))
	countComparison := call(pb.Function_FUNCTION_COUNT, call(pb.Function_FUNCTION_EQUAL, always, unknown))
	countComparison.GetCall().Distinct = true
	countConstant := call(pb.Function_FUNCTION_COUNT, call(pb.Function_FUNCTION_NOT_EQUAL, always, always))
	countConstant.GetCall().Distinct = true
	for _, test := range []struct {
		name   string
		filter *pb.Expression
		offset uint64
		rows   int
		count  int64
	}{
		{"Success: implicit input row contributes", nil, 0, 1, 1},
		{"Success: literal true retains the implicit input row", always, 0, 1, 1},
		{"Success: NOT FALSE keeps the implicit input row", call(pb.Function_FUNCTION_NOT, never), 0, 1, 1},
		{"Success: FALSE equals FALSE retains the implicit input row", call(pb.Function_FUNCTION_EQUAL, never, never), 0, 1, 1},
		{"Success: TRUE differs from FALSE", call(pb.Function_FUNCTION_NOT_EQUAL, always, never), 0, 1, 1},
		{"Success: FALSE equals FALSE AND UNKNOWN", call(pb.Function_FUNCTION_EQUAL,
			never, call(pb.Function_FUNCTION_AND, never, unknown)), 0, 1, 1},
		{"Success: TRUE OR UNKNOWN differs from FALSE", call(pb.Function_FUNCTION_NOT_EQUAL,
			call(pb.Function_FUNCTION_OR, always, unknown), never), 0, 1, 1},
		{"Success: TRUE AND UNKNOWN does not compare unequal to FALSE", call(pb.Function_FUNCTION_NOT_EQUAL,
			call(pb.Function_FUNCTION_AND, always, unknown), never), 0, 1, 0},
		{"Success: TRUE differs from UNKNOWN yields UNKNOWN", call(pb.Function_FUNCTION_NOT_EQUAL, always, unknown), 0, 1, 0},
		{"Success: FALSE IS NOT NULL retains the implicit input row", call(pb.Function_FUNCTION_IS_NOT_NULL, never), 0, 1, 1},
		{"Success: ordinary equality to NULL is NULL", call(pb.Function_FUNCTION_IS_NULL,
			call(pb.Function_FUNCTION_EQUAL, always, unknown)), 0, 1, 1},
		{"Success: ordinary inequality to NULL is never non-NULL", call(pb.Function_FUNCTION_IS_NOT_NULL,
			call(pb.Function_FUNCTION_NOT_EQUAL, unknown, never)), 0, 1, 0},
		{"Success: NOT preserves UNKNOWN under IS NULL", call(pb.Function_FUNCTION_IS_NULL,
			call(pb.Function_FUNCTION_NOT, call(pb.Function_FUNCTION_EQUAL, unknown, always))), 0, 1, 1},
		{"Success: negated null-safe comparison remains non-NULL", call(pb.Function_FUNCTION_IS_NULL,
			call(pb.Function_FUNCTION_NOT, call(pb.Function_FUNCTION_IS_DISTINCT_FROM, unknown, always))), 0, 1, 0},
		{"Success: computed UNKNOWN is not distinct from NULL", call(pb.Function_FUNCTION_IS_NOT_DISTINCT_FROM,
			call(pb.Function_FUNCTION_EQUAL, always, unknown), unknown), 0, 1, 1},
		{"Success: NULL is not distinct from negated UNKNOWN", call(pb.Function_FUNCTION_IS_DISTINCT_FROM,
			unknown, call(pb.Function_FUNCTION_NOT, unknown)), 0, 1, 0},
		{"Success: a false comparison is distinct from NULL", call(pb.Function_FUNCTION_IS_DISTINCT_FROM,
			call(pb.Function_FUNCTION_EQUAL, never, always), unknown), 0, 1, 1},
		{"Success: a null test is never NULL", call(pb.Function_FUNCTION_IS_NOT_NULL, call(pb.Function_FUNCTION_IS_NULL, unknown)), 0, 1, 1},
		{"Success: null-safe inequality cannot yield NULL", call(pb.Function_FUNCTION_IS_NULL,
			call(pb.Function_FUNCTION_IS_DISTINCT_FROM, unknown, never)), 0, 1, 0},
		{"Success: UNKNOWN OR TRUE retains the implicit input row", call(pb.Function_FUNCTION_OR, unknown, always), 0, 1, 1},
		{"Success: final TRUE overrides UNKNOWN in flat OR", call(pb.Function_FUNCTION_OR, never, unknown, always), 0, 1, 1},
		{"Success: final FALSE leaves flat OR unknown", call(pb.Function_FUNCTION_OR, never, unknown, never), 0, 1, 0},
		{"Success: final FALSE decides negated flat AND", call(pb.Function_FUNCTION_NOT,
			call(pb.Function_FUNCTION_AND, always, unknown, never)), 0, 1, 1},
		{"Success: final TRUE leaves negated flat AND unknown", call(pb.Function_FUNCTION_NOT,
			call(pb.Function_FUNCTION_AND, always, unknown, always)), 0, 1, 0},
		{"Success: UNKNOWN OR TRUE passes a presence test", call(pb.Function_FUNCTION_IS_NOT_NULL,
			call(pb.Function_FUNCTION_OR, unknown, always)), 0, 1, 1},
		{"Success: UNKNOWN AND FALSE fails a null test", call(pb.Function_FUNCTION_IS_NULL,
			call(pb.Function_FUNCTION_AND, unknown, never)), 0, 1, 0},
		{"Success: TRUE is not distinct from UNKNOWN OR TRUE", call(pb.Function_FUNCTION_IS_NOT_DISTINCT_FROM,
			always, call(pb.Function_FUNCTION_OR, unknown, always)), 0, 1, 1},
		{"Success: UNKNOWN AND FALSE is not distinct from FALSE", call(pb.Function_FUNCTION_IS_DISTINCT_FROM,
			call(pb.Function_FUNCTION_AND, unknown, never), never), 0, 1, 0},
		{"Success: UNKNOWN AND TRUE is distinct from FALSE", call(pb.Function_FUNCTION_IS_DISTINCT_FROM,
			call(pb.Function_FUNCTION_AND, unknown, always), never), 0, 1, 1},
		{"Success: TRUE AND UNKNOWN leaves an empty global group", call(pb.Function_FUNCTION_AND, always, unknown), 0, 1, 0},
		{"Success: false WHERE leaves an empty global group", never, 0, 1, 0},
		{"Success: OFFSET removes the aggregate row", nil, 1, 0, 0},
	} {
		columns := []*pb.Projection{{Label: "n", Expression: count}, {Label: "tested", Expression: countTest},
			{Label: "distinct_false", Expression: countFalse}, {Label: "constant_comparison", Expression: countConstant},
			{Label: "unknown", Expression: countNull}, {Label: "null_comparison", Expression: countComparison}}
		q, err := model.FreezeQuery(ctx, &pb.QueryPlan{Select: columns, Filter: test.filter, Offset: test.offset})
		if err != nil {
			t.Fatal(test.name, err)
		}
		b, err := duckdb.Project(ctx, duckdb.ProjectArgs{Compiler: c, Database: db, Plan: q, Bytes: 512})
		if err != nil {
			t.Fatal(test.name, err)
		}
		if err := q.CheckOutput(ctx, b); err != nil || b.NumRows() != test.rows {
			t.Fatalf("%s: got %d rows, check: %v", test.name, b.NumRows(), err)
		}
		if test.rows == 0 {
			continue
		}
		// Change all counts of non-NULL arguments together: agreement between columns cannot explain this refusal.
		changed := b.Wire()
		for _, cell := range changed.Rows[0].Values[:4] {
			cell.Value = &pb.Scalar_Integer{Integer: 1 - test.count}
		}
		consistent, err := model.FreezeBatch(ctx, changed)
		if err != nil {
			t.Fatal(test.name, err)
		}
		if err := q.CheckOutput(ctx, consistent); err == nil {
			t.Fatalf("%s: accepted mutually consistent counts for the opposite filter outcome", test.name)
		}
		for i, want := range []int64{test.count, test.count, test.count, test.count, 0, 0} {
			cell, err := b.Cell(ctx, 0, i)
			if err != nil || cell.GetInteger() != want {
				t.Fatalf("%s (%s): got %v, want %d: %v", test.name, columns[i].Label, cell, want, err)
			}
			changed := b.Wire()
			changed.Rows[0].Values[i].Value = &pb.Scalar_Integer{Integer: 1 - want}
			other, err := model.FreezeBatch(ctx, changed)
			if err != nil {
				t.Fatal(test.name, err)
			}
			if err := q.CheckOutput(ctx, other); err == nil {
				t.Fatalf("%s (%s): accepted %d instead of the native count %d", test.name, columns[i].Label, 1-want, want)
			}
		}
	}
}

// TestIntegerArithmetic checks native width, subtraction order, NULL propagation and failure without rows
// on overflow or division by zero, strict NULL division, and exact widening for mixed integer operands.
func TestIntegerArithmetic(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := openMemory(t)
	c, err := compile.New(ctx, compile.Limits{Depth: 4, Nodes: 10})
	if err != nil {
		t.Fatal(err)
	}
	const small, large = pb.PrimitiveType_PRIMITIVE_TYPE_INT32, pb.PrimitiveType_PRIMITIVE_TYPE_INT64
	value := func(k pb.PrimitiveType, n int64) *pb.Scalar {
		return &pb.Scalar{Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: k}}, Value: &pb.Scalar_Integer{Integer: n}}
	}
	null := value(large, 0)
	null.Value = &pb.Scalar_Null{Null: &pb.Null{}}
	for _, test := range []struct {
		name        string
		op          pb.Function
		left, right *pb.Scalar
		want        *pb.Scalar
	}{
		{"Success: INT32 exact upper boundary", pb.Function_FUNCTION_ADD, value(small, math.MaxInt32-1), value(small, 1), value(small, math.MaxInt32)},
		{"Success: subtraction preserves order", pb.Function_FUNCTION_SUBTRACT, value(large, 2), value(large, 9), value(large, -7)},
		{"Success: product above INT32", pb.Function_FUNCTION_MULTIPLY, value(large, 1<<30), value(large, -4), value(large, -1<<32)},
		{"Success: typed NULL product", pb.Function_FUNCTION_MULTIPLY, null, value(large, 0), null},
		{"Error: INT32 addition overflow", pb.Function_FUNCTION_ADD, value(small, math.MaxInt32), value(small, 1), nil},
		{"Error: INT64 subtraction underflow", pb.Function_FUNCTION_SUBTRACT, value(large, math.MinInt64), value(large, 1), nil},
		{"Error: INT64 multiplication overflow", pb.Function_FUNCTION_MULTIPLY, value(large, math.MinInt64), value(large, -1), nil},
		{"Success: widen before adding", pb.Function_FUNCTION_ADD, value(small, math.MaxInt32), value(large, 1), value(large, 1<<31)},
		{"Success: negative wide difference", pb.Function_FUNCTION_SUBTRACT, value(large, math.MinInt32), value(small, 1), value(large, -1<<31-1)},
		{"Success: mixed NULL keeps wide type", pb.Function_FUNCTION_MULTIPLY, value(small, 2), null, null},
		{"Error: wider result still overflows", pb.Function_FUNCTION_ADD, value(large, math.MaxInt64), value(small, 1), nil},
		{"Success: negative quotient truncates toward zero", pb.Function_FUNCTION_DIVIDE, value(large, -7), value(small, 3), value(large, -2)},
		{"Success: divide above float precision", pb.Function_FUNCTION_DIVIDE, value(large, 9007199254740995), value(large, 3), value(large, 3002399751580331)},
		{"Success: NULL divided by zero stays NULL", pb.Function_FUNCTION_DIVIDE, null, value(small, 0), null},
		{"Success: zero divided by NULL stays NULL", pb.Function_FUNCTION_DIVIDE, value(small, 0), null, null},
		{"Success: promote before dividing signed minimum", pb.Function_FUNCTION_DIVIDE, value(small, math.MinInt32), value(large, -1), value(large, 1<<31)},
		{"Error: division by zero", pb.Function_FUNCTION_DIVIDE, value(large, 1), value(small, 0), nil},
		{"Error: INT32 division overflow", pb.Function_FUNCTION_DIVIDE, value(small, math.MinInt32), value(small, -1), nil},
		{"Error: INT64 division overflow", pb.Function_FUNCTION_DIVIDE, value(large, math.MinInt64), value(large, -1), nil},
	} {
		call := &pb.Call{Function: test.op}
		for _, v := range []*pb.Scalar{test.left, test.right} {
			call.Arguments = append(call.Arguments, &pb.Expression{Node: &pb.Expression_Literal{Literal: v}})
		}
		q, err := model.FreezeQuery(ctx, &pb.QueryPlan{Select: []*pb.Projection{{Label: "n", Expression: &pb.Expression{Node: &pb.Expression_Call{Call: call}}}}})
		if err != nil {
			t.Fatal(test.name, err)
		}
		got, err := duckdb.Project(ctx, duckdb.ProjectArgs{Compiler: c, Database: db, Plan: q, Bytes: 256})
		if test.want == nil {
			if err == nil || got.Wire() != nil {
				t.Fatal(test.name, got.Wire(), err)
			}
			continue
		}
		v, cellErr := got.Cell(ctx, 0, 0)
		if err != nil || cellErr != nil || !v.EqualVT(test.want) || got.NumRows() != 1 {
			t.Fatal(test.name, v, err, cellErr)
		}
	}
}

// TestCoalesce distinguishes NULL from empty text and integer zero. An unreachable fallback must type-check but
// need not evaluate; a reached division by zero returns no partial batch.
func TestCoalesce(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := openMemory(t)
	c, err := compile.New(ctx, compile.Limits{Depth: 8, Nodes: 32})
	if err != nil {
		t.Fatal(err)
	}
	text := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_STRING}}
	null := &pb.Scalar{Type: text, Value: &pb.Scalar_Null{Null: &pb.Null{}}}
	empty := &pb.Scalar{Type: text, Value: &pb.Scalar_Text{Text: ""}}
	word := &pb.Scalar{Type: text, Value: &pb.Scalar_Text{Text: "fallback"}}
	num := &pb.Scalar{Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}, Value: &pb.Scalar_Integer{Integer: 4}}
	lit := func(s *pb.Scalar) *pb.Expression { return &pb.Expression{Node: &pb.Expression_Literal{Literal: s}} }
	zero := lit(&pb.Scalar{Type: num.Type, Value: &pb.Scalar_Integer{}})
	nullInt := lit(&pb.Scalar{Type: num.Type, Value: &pb.Scalar_Null{Null: &pb.Null{}}})
	div := &pb.Call{Function: pb.Function_FUNCTION_DIVIDE, Arguments: []*pb.Expression{lit(num), zero}}
	fault := &pb.Expression{Node: &pb.Expression_Call{Call: div}}
	tests := []struct {
		name string
		args []*pb.Expression
		want *pb.Scalar
		kind pb.ErrorKind
	}{
		{"Success: skip NULL but not empty", []*pb.Expression{lit(null), lit(empty), lit(word)}, empty, 0},
		{"Success: typed NULL", []*pb.Expression{lit(null), lit(null)}, null, 0},
		{"Success: singleton", []*pb.Expression{lit(word)}, word, 0},
		{"Success: zero skips the division after it", []*pb.Expression{nullInt, zero, fault}, zero.GetLiteral(), 0},
		{"Error: NULL reaches the division", []*pb.Expression{nullInt, nullInt, fault}, nil, pb.ErrorKind_ERROR_KIND_INTERNAL},
		{"Error: unreachable argument has another type", []*pb.Expression{lit(word), lit(num)}, nil, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
	}
	for _, test := range tests {
		call := &pb.Call{Function: pb.Function_FUNCTION_COALESCE, Arguments: test.args}
		q, err := model.FreezeQuery(ctx, &pb.QueryPlan{Select: []*pb.Projection{{Label: "v", Expression: &pb.Expression{Node: &pb.Expression_Call{Call: call}}}}})
		if err != nil {
			t.Fatal(err)
		}
		b, err := duckdb.Project(ctx, duckdb.ProjectArgs{Compiler: c, Database: db, Plan: q, Bytes: 256})
		if test.want == nil {
			if errors.Details(err).GetKind() != test.kind || b.Wire() != nil {
				t.Fatalf("%s: wrong refusal or partial result: %v", test.name, err)
			}
			continue
		}
		rows := b.Wire().GetRows()
		if err != nil || len(rows) != 1 || len(rows[0].Values) != 1 || !proto.Equal(rows[0].Values[0], test.want) {
			t.Fatalf("%s: unexpected value or error: %v", test.name, err)
		}
	}
}

// TestProject verifies the actual frozen batch, including metadata for a filtered-out row and the exact wire bound.
func TestProject(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := openMemory(t)
	c, err := compile.New(ctx, compile.Limits{Nodes: 64, Depth: 8})
	if err != nil {
		t.Fatal(err)
	}
	scalar := func(p pb.PrimitiveType, v *pb.Scalar) *pb.Scalar {
		v.Type = &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: p}}
		return v
	}
	values := []*pb.Scalar{
		scalar(pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN, &pb.Scalar{Value: &pb.Scalar_Boolean{Boolean: false}}),
		scalar(pb.PrimitiveType_PRIMITIVE_TYPE_INT32, &pb.Scalar{Value: &pb.Scalar_Integer{Integer: -2147483648}}),
		scalar(pb.PrimitiveType_PRIMITIVE_TYPE_INT64, &pb.Scalar{Value: &pb.Scalar_Integer{Integer: 4294967300}}),
		scalar(pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT32, &pb.Scalar{Value: &pb.Scalar_Float32Bits{Float32Bits: 0x80000000}}),
		scalar(pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT32, &pb.Scalar{Value: &pb.Scalar_Float32Bits{Float32Bits: 1}}),
		scalar(pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64, &pb.Scalar{Value: &pb.Scalar_Float64Bits{Float64Bits: 1}}),
		scalar(pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64, &pb.Scalar{Value: &pb.Scalar_Float64Bits{Float64Bits: 0x8000000000000000}}),
		scalar(pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64, &pb.Scalar{Value: &pb.Scalar_Null{Null: &pb.Null{}}}),
		scalar(pb.PrimitiveType_PRIMITIVE_TYPE_STRING, &pb.Scalar{Value: &pb.Scalar_Text{Text: "a' ; --"}}),
		scalar(pb.PrimitiveType_PRIMITIVE_TYPE_STRING, &pb.Scalar{Value: &pb.Scalar_Null{Null: &pb.Null{}}}),
		scalar(pb.PrimitiveType_PRIMITIVE_TYPE_BINARY, &pb.Scalar{Value: &pb.Scalar_Binary{Binary: []byte{0xff, 0, 0x80}}}),
		scalar(pb.PrimitiveType_PRIMITIVE_TYPE_BINARY, &pb.Scalar{Value: &pb.Scalar_Binary{}}),
		scalar(pb.PrimitiveType_PRIMITIVE_TYPE_BINARY, &pb.Scalar{Value: &pb.Scalar_Null{Null: &pb.Null{}}}),
		scalar(pb.PrimitiveType_PRIMITIVE_TYPE_DATE, &pb.Scalar{Value: &pb.Scalar_Temporal{Temporal: -719162}}),
		scalar(pb.PrimitiveType_PRIMITIVE_TYPE_DATE, &pb.Scalar{Value: &pb.Scalar_Temporal{Temporal: 2932896}}),
		scalar(pb.PrimitiveType_PRIMITIVE_TYPE_DATE, &pb.Scalar{Value: &pb.Scalar_Null{Null: &pb.Null{}}}),
		scalar(pb.PrimitiveType_PRIMITIVE_TYPE_TIME, &pb.Scalar{Value: &pb.Scalar_Temporal{Temporal: 0}}),
		scalar(pb.PrimitiveType_PRIMITIVE_TYPE_TIME, &pb.Scalar{Value: &pb.Scalar_Temporal{Temporal: 86399999999}}),
		scalar(pb.PrimitiveType_PRIMITIVE_TYPE_TIME, &pb.Scalar{Value: &pb.Scalar_Null{Null: &pb.Null{}}}),
		scalar(pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP, &pb.Scalar{Value: &pb.Scalar_Temporal{Temporal: -1}}),
		scalar(pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP, &pb.Scalar{Value: &pb.Scalar_Temporal{Temporal: -62135596800000000}}),
		scalar(pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP, &pb.Scalar{Value: &pb.Scalar_Null{Null: &pb.Null{}}}),
		scalar(pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ, &pb.Scalar{Value: &pb.Scalar_Temporal{Temporal: 253402300799999999}}),
		scalar(pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ, &pb.Scalar{Value: &pb.Scalar_Null{Null: &pb.Null{}}}),
	}
	tests := []struct {
		name         string
		filter, from bool
		delta        int64
		wantErr      bool
	}{
		{"Success: exact encoded batch limit", false, false, 0, false},
		{"Success: empty row set retains repeated labels and types", true, false, 0, false},
		{"Error: nonempty batch one byte over", false, false, -1, true},
		{"Error: empty batch one byte over", true, false, -1, true},
		{"Error: external relation is not a projection", false, true, 0, true},
	}
	for _, test := range tests {
		wire := &pb.QueryPlan{}
		want := &pb.Batch{Schema: &pb.ResultSchema{}}
		for _, v := range values {
			wire.Select = append(wire.Select, &pb.Projection{Label: "same", Expression: &pb.Expression{Node: &pb.Expression_Literal{Literal: v}}})
			want.Schema.Columns = append(want.Schema.Columns, &pb.ResultColumn{Label: "same", Type: v.Type})
		}
		if test.filter {
			wire.Filter = wire.Select[0].Expression
		} else {
			want.Rows = []*pb.Row{{Values: values}}
		}
		if test.from {
			wire.From = &pb.Relation{Source: &pb.Relation_Table{Table: &pb.Scan{Table: &pb.TableIdentifier{Namespace: "fixture", Name: "denied"}}}}
		}
		q, err := model.FreezeQuery(ctx, wire)
		if err != nil {
			t.Fatal(err)
		}
		got, err := duckdb.Project(ctx, duckdb.ProjectArgs{Compiler: c, Database: db, Plan: q, Bytes: int64(proto.Size(want)) + test.delta})
		if test.wantErr {
			kind := pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED
			if test.from {
				kind = pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION
			}
			// Callers must distinguish an unsupported relation from a result exceeding its byte limit.
			if got.Wire() != nil || errors.Details(err).GetKind() != kind {
				t.Fatalf("%s: got %v, %v", test.name, got, err)
			}
		} else if err != nil || !proto.Equal(got.Wire(), want) {
			t.Errorf("%s: got %v, %v; want %v", test.name, got.Wire(), err, want)
		}
	}
}
