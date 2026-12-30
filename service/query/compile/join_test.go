package compile_test

import (
	"strings"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
)

// joinPrim returns a primitive logical type for the join fixtures.
func joinPrim(p pb.PrimitiveType) *pb.DataType {
	return &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: p}}
}

// joinCol references one field by ID under an explicit logical binding.
func joinCol(binding string, id int32) *pb.Expression {
	c := &pb.ColumnReference{Binding: binding, Column: &pb.ColumnReference_FieldId{FieldId: id}}
	return &pb.Expression{Node: &pb.Expression_Column{Column: c}}
}

// joinNamed references one field by its exact name under an explicit logical binding.
func joinNamed(binding, name string) *pb.Expression {
	c := &pb.ColumnReference{Binding: binding, Column: &pb.ColumnReference_Name{Name: name}}
	return &pb.Expression{Node: &pb.Expression_Column{Column: c}}
}

// joinCall builds one typed function call.
func joinCall(f pb.Function, args ...*pb.Expression) *pb.Expression {
	return &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: f, Arguments: args}}}
}

// joinScan scans one table of the fixture namespace, optionally under an alias.
func joinScan(name, alias string) *pb.Relation {
	return &pb.Relation{Source: &pb.Relation_Table{Table: &pb.Scan{Table: &pb.TableIdentifier{Namespace: "sales", Name: name}, Alias: alias}}}
}

// joinOf joins two relations.
func joinOf(kind pb.JoinKind, left, right *pb.Relation, on *pb.Expression) *pb.Relation {
	return &pb.Relation{Source: &pb.Relation_Join{Join: &pb.Join{Kind: kind, Left: left, Right: right, Predicate: on}}}
}

// joinTable builds a complete materialized table identity for the fixture.
func joinTable(t testing.TB, id, name string, fields ...*pb.Field) model.ImTable {
	t.Helper()
	tid, err := model.ParseTableID(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	s, err := model.FreezeSchema(t.Context(), &pb.Schema{Fields: fields})
	if err != nil {
		t.Fatal(err)
	}
	var tab model.ImTable
	tab = tab.SetID(tid)
	tab = tab.SetName(model.NewTableName("sales", name))
	tab = tab.SetSchema(s)
	return tab.SetMetadata(model.ObjectRef{Location: "fixture-only"})
}

// joinBatch freezes rows under the result columns that match fields.
func joinBatch(t testing.TB, fields []*pb.Field, rows [][]*pb.Scalar) model.Batch {
	t.Helper()
	b := &pb.Batch{Schema: &pb.ResultSchema{}}
	for _, f := range fields {
		b.Schema.Columns = append(b.Schema.Columns, &pb.ResultColumn{Label: f.Name, Type: f.Type})
	}
	for _, r := range rows {
		b.Rows = append(b.Rows, &pb.Row{Values: r})
	}
	frozen, err := model.FreezeBatch(t.Context(), b)
	if err != nil {
		t.Fatal(err)
	}
	return frozen
}

// TestJoinRows compiles bounded materialized joins. Same field IDs on both sides and case-distinct
// logical aliases and field names must resolve to distinct bindings, with one parameter set for a self-join. Every
// inconsistent table or alias and every fixed traversal, cell, byte, pair, output and message bound must be refused
// with no partial statement; a bound refusal must be permanent so a caller does not retry it unchanged.
func TestJoinRows(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	i64, i32, str := joinPrim(pb.PrimitiveType_PRIMITIVE_TYPE_INT64), joinPrim(pb.PrimitiveType_PRIMITIVE_TYPE_INT32), joinPrim(pb.PrimitiveType_PRIMITIVE_TYPE_STRING)
	left := []*pb.Field{{Id: 1, Name: "id", Type: i64, Required: true}, {Id: 2, Name: "Name", Type: str}}
	right := []*pb.Field{{Id: 1, Name: "order", Type: i64}, {Id: 2, Name: "name", Type: str}, {Id: 3, Name: "qty", Type: i32}}
	const ordersID, itemsID = "00000000-0000-4000-8000-000000000001", "00000000-0000-4000-8000-000000000002"
	orders, items := joinTable(t, ordersID, "orders", left...), joinTable(t, itemsID, "items", right...)
	n := func(v int64) *pb.Scalar { return &pb.Scalar{Type: i64, Value: &pb.Scalar_Integer{Integer: v}} }
	q := func(v int64) *pb.Scalar { return &pb.Scalar{Type: i32, Value: &pb.Scalar_Integer{Integer: v}} }
	s := func(v string) *pb.Scalar { return &pb.Scalar{Type: str, Value: &pb.Scalar_Text{Text: v}} }
	null := func(typ *pb.DataType) *pb.Scalar {
		return &pb.Scalar{Type: typ, Value: &pb.Scalar_Null{Null: &pb.Null{}}}
	}
	leftRows := func(count int, text string) [][]*pb.Scalar {
		var out [][]*pb.Scalar
		for i := range count {
			out = append(out, []*pb.Scalar{n(int64(i)), s(text)})
		}
		return out
	}
	rightRows := func(count int, text string) [][]*pb.Scalar {
		var out [][]*pb.Scalar
		for i := range count {
			out = append(out, []*pb.Scalar{n(int64(i)), s(text), q(int64(i))})
		}
		return out
	}
	defaultLeft := [][]*pb.Scalar{{n(1), s("a")}, {n(2), s("b")}}
	defaultRight := [][]*pb.Scalar{{n(1), s("a"), q(5)}, {n(1), s("A"), q(6)}, {null(i64), s("b"), null(i32)}}
	asc := func(e *pb.Expression) *pb.Ordering {
		return &pb.Ordering{Expression: e, Direction: pb.Direction_DIRECTION_ASCENDING, Nulls: pb.NullOrder_NULL_ORDER_LAST}
	}
	base := func() *pb.QueryPlan {
		limit := uint64(10)
		return &pb.QueryPlan{
			From: joinOf(pb.JoinKind_JOIN_KIND_INNER, joinScan("orders", "Orders"), joinScan("items", "orders"),
				joinCall(pb.Function_FUNCTION_EQUAL, joinCol("Orders", 1), joinCol("orders", 1))),
			Select: []*pb.Projection{{Expression: joinNamed("Orders", "Name"), Label: "name"},
				{Expression: joinNamed("orders", "name"), Label: "name"}, {Expression: joinCol("Orders", 1), Label: "id"}},
			OrderBy: []*pb.Ordering{asc(joinCol("Orders", 1))},
			Limit:   &limit,
		}
	}
	wide, err := compile.New(ctx, compile.Limits{Depth: 8, Nodes: 1000})
	if err != nil {
		t.Fatal(err)
	}
	limits := func(depth, nodes int) *compile.Compiler {
		c, err := compile.New(ctx, compile.Limits{Depth: depth, Nodes: nodes})
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	const (
		cte0    = `WITH "_if_t0"("_if_f1", "_if_f2") AS (`
		cte1    = `, "_if_t1"("_if_f1", "_if_f2", "_if_f3") AS (`
		project = `SELECT "_if_t0"."_if_f2", "_if_t1"."_if_f2", "_if_t0"."_if_f1" FROM "_if_t0" INNER JOIN "_if_t1" ON `
		page    = ` ORDER BY "_if_t0"."_if_f1" ASC NULLS LAST LIMIT ?`
	)
	big := strings.Repeat("x", 3*1024*1024)
	withNull := rightRows(64, "a")
	withNull[63][2] = null(i32)
	decimal := &pb.DataType{Kind: &pb.DataType_Decimal{Decimal: &pb.DecimalType{Precision: 38, Scale: 4}}}
	decimalFields := []*pb.Field{right[0], right[1], {Id: 3, Name: "qty", Type: decimal}}
	decimalTable := joinTable(t, itemsID, "items", decimalFields...)
	decimalRows := rightRows(64, "a")
	for _, row := range decimalRows {
		row[2] = &pb.Scalar{Type: decimal, Value: &pb.Scalar_Decimal{Decimal: "0"}}
	}
	addQty := func(count int) func(*pb.QueryPlan) {
		return func(p *pb.QueryPlan) {
			for range count {
				p.Select = append(p.Select, &pb.Projection{Expression: joinCol("orders", 3), Label: "qty"})
			}
		}
	}
	projectFallback := func(kind pb.JoinKind) func(*pb.QueryPlan) {
		return func(p *pb.QueryPlan) {
			p.From.GetJoin().Kind = kind
			c := joinCall(pb.Function_FUNCTION_COALESCE, joinCol("orders", 2), joinCol("Orders", 2))
			p.Select = []*pb.Projection{{Expression: c, Label: "key"}, {Expression: c.CloneVT(), Label: "again"}}
		}
	}
	groupLeft := func(kind pb.JoinKind, both bool) func(*pb.QueryPlan) {
		return func(p *pb.QueryPlan) {
			p.From.GetJoin().Kind = kind
			p.GroupBy, p.OrderBy = []*pb.Expression{joinCol("Orders", 1)}, nil
			if both {
				p.GroupBy = append(p.GroupBy, joinCol("orders", 1))
			}
			p.Select = []*pb.Projection{{Expression: joinCall(pb.Function_FUNCTION_MAX, joinCol("Orders", 2)), Label: "largest"}}
		}
	}
	boolean := joinPrim(pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN)
	constantJoin := func(kind pb.JoinKind, on *pb.Scalar) func(*pb.QueryPlan) {
		return func(p *pb.QueryPlan) {
			p.From.GetJoin().Kind = kind
			p.From.GetJoin().Predicate = &pb.Expression{Node: &pb.Expression_Literal{Literal: on}}
		}
	}
	yes := &pb.Scalar{Type: boolean, Value: &pb.Scalar_Boolean{Boolean: true}}
	no := &pb.Scalar{Type: boolean, Value: &pb.Scalar_Boolean{Boolean: false}}
	tests := []struct {
		name                   string
		compiler               *compile.Compiler
		uninitialized, noRight bool
		self                   bool
		edit                   func(*pb.QueryPlan)
		leftRows, rightRow     [][]*pb.Scalar
		rightTable             *model.ImTable
		rightFields            []*pb.Field
		wantSuffix             string
		wantArgs               int
		wantErr                pb.ErrorKind
	}{
		{name: "Success: same field IDs and case-distinct aliases resolve to distinct relations", compiler: limits(4, 15),
			wantSuffix: project + `("_if_t0"."_if_f1" = "_if_t1"."_if_f1")` + page, wantArgs: 2*2 + 3*3 + 1},
		{name: "Success: self-join binds each input value once", self: true, edit: func(p *pb.QueryPlan) {
			p.From.GetJoin().Right = joinScan("orders", "orders")
			p.Select[1].Expression = joinNamed("orders", "Name")
		}, wantSuffix: `FROM "_if_t0" INNER JOIN "_if_t0" AS "_if_t1" ON ("_if_t0"."_if_f1" = "_if_t1"."_if_f1")` + page, wantArgs: 2*2 + 1},
		{name: "Success: conjunctive key with binary string equality and a qualified filter", edit: func(p *pb.QueryPlan) {
			p.From.GetJoin().Predicate = joinCall(pb.Function_FUNCTION_AND, p.From.GetJoin().Predicate,
				joinCall(pb.Function_FUNCTION_EQUAL, joinNamed("orders", "name"), joinNamed("Orders", "Name")))
			p.Filter = joinCall(pb.Function_FUNCTION_IS_NOT_NULL, joinCol("orders", 3))
		}, wantSuffix: project + `(("_if_t0"."_if_f1" = "_if_t1"."_if_f1") AND ("_if_t1"."_if_f2" COLLATE "C" = "_if_t0"."_if_f2" COLLATE "C"))` +
			` WHERE ("_if_t1"."_if_f3" IS NOT NULL)` + page, wantArgs: 2*2 + 3*3 + 1},
		{name: "Success: empty right input is a typed zero-row relation", rightRow: [][]*pb.Scalar{},
			wantSuffix: project + `("_if_t0"."_if_f1" = "_if_t1"."_if_f1")` + page, wantArgs: 2*2 + 3 + 1},
		{name: "Error: one node short of the plan", compiler: limits(4, 14), wantErr: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{name: "Error: a bare integer field cannot match a pair by truthiness", edit: func(p *pb.QueryPlan) {
			p.From.GetJoin().Predicate = joinCol("orders", 1)
		}, wantErr: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{name: "Error: join key fields exceed depth", compiler: limits(3, 15), wantErr: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{name: "Success: negated comparison fits exactly one extra node and level", compiler: limits(5, 16), edit: func(p *pb.QueryPlan) {
			p.From.GetJoin().Predicate = joinCall(pb.Function_FUNCTION_NOT, p.From.GetJoin().Predicate)
		}, wantSuffix: project + `(NOT ("_if_t0"."_if_f1" = "_if_t1"."_if_f1"))` + page, wantArgs: 2*2 + 3*3 + 1},
		{name: "Error: negation cannot bypass the node bound", compiler: limits(5, 15), edit: func(p *pb.QueryPlan) {
			p.From.GetJoin().Predicate = joinCall(pb.Function_FUNCTION_NOT, p.From.GetJoin().Predicate)
		}, wantErr: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{name: "Success: negated null test is applied to the bound input in ON", edit: func(p *pb.QueryPlan) {
			p.From.GetJoin().Predicate = joinCall(pb.Function_FUNCTION_NOT, joinCall(pb.Function_FUNCTION_IS_NULL, joinCol("orders", 3)))
		}, wantSuffix: project + `(NOT ("_if_t1"."_if_f3" IS NULL))` + page, wantArgs: 2*2 + 3*3 + 1},
		{name: "Success: negation preserves a same-side comparison inside ON", edit: func(p *pb.QueryPlan) {
			p.From.GetJoin().Predicate = joinCall(pb.Function_FUNCTION_NOT, joinCall(pb.Function_FUNCTION_LESS, joinCol("orders", 1), joinCol("orders", 1)))
		}, wantSuffix: project + `(NOT ("_if_t1"."_if_f1" < "_if_t1"."_if_f1"))` + page, wantArgs: 14},
		{name: "Success: a field test and join key keep their OR inside ON", edit: func(p *pb.QueryPlan) {
			p.From.GetJoin().Predicate = joinCall(pb.Function_FUNCTION_OR, joinCall(pb.Function_FUNCTION_IS_NULL, joinCol("orders", 3)), p.From.GetJoin().Predicate)
		}, wantSuffix: project + `(("_if_t1"."_if_f3" IS NULL) OR ("_if_t0"."_if_f1" = "_if_t1"."_if_f1"))` + page, wantArgs: 2*2 + 3*3 + 1},
		{name: "Error: an integer is not Boolean inside a conjunction", edit: func(p *pb.QueryPlan) {
			p.From.GetJoin().Predicate = joinCall(pb.Function_FUNCTION_AND, p.From.GetJoin().Predicate, joinCol("orders", 1))
		}, wantErr: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{name: "Error: nested conjunction still charges its deepest fields", compiler: limits(5, 100), edit: func(p *pb.QueryPlan) {
			eq := p.From.GetJoin().Predicate
			p.From.GetJoin().Predicate = joinCall(pb.Function_FUNCTION_AND, eq, joinCall(pb.Function_FUNCTION_AND, eq.CloneVT(), eq.CloneVT()))
		}, wantErr: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{name: "Error: uninitialized compiler", uninitialized: true, wantErr: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{name: "Error: disjoint one-row sides can yield two full join rows", leftRows: leftRows(1, big), rightRow: [][]*pb.Scalar{{n(1), s("a"), q(0)}},
			edit:    func(p *pb.QueryPlan) { p.From.GetJoin().Kind = pb.JoinKind_JOIN_KIND_FULL },
			wantErr: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{name: "Success: FULL ON TRUE matches both singleton inputs in one wide row", leftRows: leftRows(1, big), rightRow: rightRows(1, "a"),
			edit: constantJoin(pb.JoinKind_JOIN_KIND_FULL, yes), wantArgs: 2 + 3 + 2},
		{name: "Success: LEFT ON NULL emits only the preserved wide row", leftRows: leftRows(1, big), rightRow: rightRows(8, "a"),
			edit: constantJoin(pb.JoinKind_JOIN_KIND_LEFT, null(boolean)), wantArgs: 2 + 8*3 + 2},
		{name: "Success: RIGHT ON FALSE never copies the wide left value into its eight rows", leftRows: leftRows(1, big), rightRow: rightRows(8, "a"),
			edit: constantJoin(pb.JoinKind_JOIN_KIND_RIGHT, no), wantArgs: 2 + 8*3 + 2},
		{name: "Error: FULL ON FALSE keeps both singleton rows", leftRows: leftRows(1, big), rightRow: rightRows(1, "a"),
			edit: constantJoin(pb.JoinKind_JOIN_KIND_FULL, no), wantErr: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{name: "Error: INNER ON FALSE cannot waive the pair limit", leftRows: leftRows(65, "a"), rightRow: rightRows(64, "a"),
			edit: constantJoin(pb.JoinKind_JOIN_KIND_INNER, no), wantErr: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{name: "Success: CROSS join emits no synthetic predicate", edit: func(p *pb.QueryPlan) {
			p.From.GetJoin().Kind, p.From.GetJoin().Predicate = pb.JoinKind_JOIN_KIND_CROSS, nil
		}, wantSuffix: ` FROM "_if_t0" CROSS JOIN "_if_t1"` + page, wantArgs: 2*2 + 3*3 + 1},
		{name: "Error: CROSS product over the pair bound even with LIMIT", leftRows: leftRows(65, "a"), rightRow: rightRows(64, "a"),
			edit: func(p *pb.QueryPlan) {
				p.From.GetJoin().Kind, p.From.GetJoin().Predicate = pb.JoinKind_JOIN_KIND_CROSS, nil
			},
			wantErr: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{name: "Error: nested join input", edit: func(p *pb.QueryPlan) {
			j := p.From.GetJoin()
			j.Right = joinOf(pb.JoinKind_JOIN_KIND_INNER, j.Right, joinScan("other", ""), joinCall(pb.Function_FUNCTION_EQUAL, joinCol("orders", 1), joinCol("other", 1)))
		}, wantErr: pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{name: "Error: derived input", edit: func(p *pb.QueryPlan) {
			sub := &pb.QueryPlan{From: joinScan("items", ""), Select: []*pb.Projection{{Expression: joinCol("", 1), Label: "order"}}}
			p.From.GetJoin().Right = &pb.Relation{Source: &pb.Relation_Derived{Derived: &pb.DerivedRelation{Query: sub, Alias: "orders"}}}
		}, wantErr: pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{name: "Error: DISTINCT ordering by an unprojected field of the same ID on the other side", edit: func(p *pb.QueryPlan) {
			p.Distinct = true
			p.OrderBy = []*pb.Ordering{asc(joinCol("orders", 1))}
		}, wantErr: pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{name: "Error: grouping the left ID does not group the same ID on the right", edit: func(p *pb.QueryPlan) {
			p.GroupBy = []*pb.Expression{joinCol("Orders", 1)}
			p.Select, p.OrderBy = []*pb.Projection{{Expression: joinCol("orders", 1), Label: "id"}}, nil
		}, wantErr: pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{name: "Error: DISTINCT cannot order grouped counts by a hidden distinct count", edit: func(p *pb.QueryPlan) {
			p.Distinct = true
			p.GroupBy = []*pb.Expression{joinCol("orders", 1)}
			count := joinCall(pb.Function_FUNCTION_COUNT, joinCol("Orders", 1))
			p.Select = []*pb.Projection{{Expression: count, Label: "n"}}
			sort := count.CloneVT()
			sort.GetCall().Distinct = true
			p.OrderBy = []*pb.Ordering{asc(sort)}
		}, wantErr: pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{name: "Error: HAVING cannot test the other table's ungrouped field with the same ID", edit: func(p *pb.QueryPlan) {
			p.GroupBy, p.OrderBy = []*pb.Expression{joinCol("Orders", 1)}, nil
			p.Select = []*pb.Projection{{Expression: joinCall(pb.Function_FUNCTION_COUNT), Label: "n"}}
			p.Having = joinCall(pb.Function_FUNCTION_IS_NULL, joinCol("orders", 1))
		}, wantErr: pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{name: "Error: integer grouping field is not a Boolean HAVING condition", edit: func(p *pb.QueryPlan) {
			p.GroupBy, p.OrderBy = []*pb.Expression{joinCol("Orders", 1)}, nil
			p.Select = []*pb.Projection{{Expression: joinCol("Orders", 1), Label: "id"}}
			p.Having = joinCol("Orders", 1)
		}, wantErr: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{name: "Error: joined HAVING cannot nest aggregates", edit: func(p *pb.QueryPlan) {
			p.GroupBy, p.OrderBy = []*pb.Expression{joinCol("Orders", 1)}, nil
			p.Select = []*pb.Projection{{Expression: joinCol("Orders", 1), Label: "id"}}
			p.Having = joinCall(pb.Function_FUNCTION_IS_NULL, joinCall(pb.Function_FUNCTION_COUNT, joinCall(pb.Function_FUNCTION_COUNT)))
		}, wantErr: pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{name: "Error: grouped extrema cannot budget for just one output row", leftRows: leftRows(1, big[:1024*1024]), rightRow: rightRows(8, "a"),
			edit: func(p *pb.QueryPlan) {
				p.GroupBy, p.OrderBy = []*pb.Expression{joinCol("orders", 1)}, nil
				p.Select = []*pb.Projection{{Expression: joinCall(pb.Function_FUNCTION_MAX, joinCol("Orders", 2)), Label: "largest"}}
			}, wantErr: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{name: "Success: one left key bounds the groups across many possible matches", leftRows: leftRows(1, big), rightRow: rightRows(8, "a"),
			edit: groupLeft(pb.JoinKind_JOIN_KIND_LEFT, false), wantArgs: 2 + 8*3 + 1},
		{name: "Success: FULL ON TRUE has no extra NULL grouping key when both inputs are populated",
			leftRows: leftRows(1, big), rightRow: rightRows(8, "a"), edit: func(p *pb.QueryPlan) {
				groupLeft(pb.JoinKind_JOIN_KIND_FULL, false)(p)
				constantJoin(pb.JoinKind_JOIN_KIND_FULL, yes)(p)
			}, wantArgs: 2 + 8*3 + 2},
		{name: "Success: LEFT ON FALSE groups only on one extended right tuple",
			leftRows: [][]*pb.Scalar{{n(1), s(big)}, {n(2), s("x")}}, rightRow: rightRows(8, "a"), edit: func(p *pb.QueryPlan) {
				groupLeft(pb.JoinKind_JOIN_KIND_LEFT, false)(p)
				p.GroupBy = []*pb.Expression{joinCol("orders", 1)}
				constantJoin(pb.JoinKind_JOIN_KIND_LEFT, no)(p)
			}, wantArgs: 4 + 8*3 + 2},
		{name: "Error: right-only rows can add an all-NULL left key", leftRows: leftRows(1, big), rightRow: rightRows(8, "a"),
			edit: groupLeft(pb.JoinKind_JOIN_KIND_FULL, false), wantErr: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{name: "Error: grouping on both bindings is not limited to left keys", leftRows: leftRows(1, big), rightRow: rightRows(8, "a"),
			edit: groupLeft(pb.JoinKind_JOIN_KIND_LEFT, true), wantErr: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{name: "Error: nested computed projection", edit: func(p *pb.QueryPlan) {
			a, b := joinNamed("Orders", "Name"), joinNamed("orders", "name")
			p.Select[0].Expression = joinCall(pb.Function_FUNCTION_COALESCE, a, joinCall(pb.Function_FUNCTION_COALESCE, a, b))
		}, wantErr: pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{name: "Success: a non-NULL first field makes the wide COALESCE fallback unreachable", leftRows: leftRows(1, big), rightRow: rightRows(2, ""),
			edit: projectFallback(pb.JoinKind_JOIN_KIND_INNER), wantArgs: 2 + 2*3 + 1},
		{name: "Error: a stored NULL first field can reach the wide COALESCE fallback", leftRows: leftRows(1, big),
			rightRow: [][]*pb.Scalar{{n(0), null(str), q(0)}}, edit: projectFallback(pb.JoinKind_JOIN_KIND_INNER), wantErr: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{name: "Error: LEFT join can NULL-extend the first COALESCE field even with non-NULL inputs", leftRows: leftRows(1, big), rightRow: rightRows(2, ""),
			edit: projectFallback(pb.JoinKind_JOIN_KIND_LEFT), wantErr: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{name: "Error: whole-join count mixed with a free field", edit: func(p *pb.QueryPlan) {
			p.Select[0].Expression, p.OrderBy = joinCall(pb.Function_FUNCTION_COUNT), nil
		}, wantErr: pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{name: "Error: whole-join count cannot order by a free field", edit: func(p *pb.QueryPlan) {
			p.Select = []*pb.Projection{{Expression: joinCall(pb.Function_FUNCTION_COUNT), Label: "n"}}
		}, wantErr: pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{name: "Success: whole-join count sorts by unprojected right extremum", edit: func(p *pb.QueryPlan) {
			p.Select = []*pb.Projection{{Expression: joinCall(pb.Function_FUNCTION_COUNT), Label: "n"}}
			p.OrderBy = []*pb.Ordering{asc(joinCall(pb.Function_FUNCTION_MAX, joinCol("orders", 3)))}
		}, wantSuffix: ` ORDER BY MAX("_if_t1"."_if_f3") ASC NULLS LAST LIMIT ?`, wantArgs: 2*2 + 3*3 + 1},
		{name: "Error: repeated wide string extrema exceed the encoded bound even in one row", leftRows: leftRows(1, big),
			edit: func(p *pb.QueryPlan) {
				ext := joinCall(pb.Function_FUNCTION_MAX, joinCol("Orders", 2))
				p.Select, p.OrderBy = []*pb.Projection{{Expression: ext, Label: "a"}, {Expression: ext.CloneVT(), Label: "b"}}, nil
			}, wantErr: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{name: "Success: whole-join INT64 sum widens rather than narrowing", edit: func(p *pb.QueryPlan) {
			p.Select, p.OrderBy = []*pb.Projection{{Expression: joinCall(pb.Function_FUNCTION_SUM, joinCol("orders", 1)), Label: "total"}}, nil
		}, wantArgs: 2*2 + 3*3 + 1},
		{name: "Error: decimal join sum needs headroom for repeated matches", rightTable: &decimalTable,
			rightFields: decimalFields, rightRow: decimalRows, edit: func(p *pb.QueryPlan) {
				p.Select, p.OrderBy = []*pb.Projection{{Expression: joinCall(pb.Function_FUNCTION_SUM, joinCol("orders", 3)), Label: "total"}}, nil
			}, wantErr: pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{name: "Error: repeated literal coefficient exceeds join pair headroom", edit: func(p *pb.QueryPlan) {
			v := &pb.Scalar{Type: decimal, Value: &pb.Scalar_Decimal{Decimal: "-" + strings.Repeat("9", 38)}}
			sum := joinCall(pb.Function_FUNCTION_SUM, &pb.Expression{Node: &pb.Expression_Literal{Literal: v}})
			p.Select, p.OrderBy = []*pb.Projection{{Expression: sum, Label: "total"}}, nil
		}, wantErr: pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{name: "Error: a single count result does not waive the pair bound", leftRows: leftRows(65, "a"), rightRow: rightRows(64, "a"),
			edit: func(p *pb.QueryPlan) {
				p.Select, p.OrderBy = p.Select[:1], nil
				p.Select[0].Expression = joinCall(pb.Function_FUNCTION_COUNT)
			}, wantErr: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{name: "Error: DISTINCT cannot reverse COALESCE operands inside a projected null test", edit: func(p *pb.QueryPlan) {
			p.Distinct = true
			p.Select = []*pb.Projection{{Label: "missing", Expression: joinCall(pb.Function_FUNCTION_IS_NULL,
				joinCall(pb.Function_FUNCTION_COALESCE, joinCol("orders", 1), joinCol("Orders", 1)))}}
			p.OrderBy = []*pb.Ordering{asc(joinCall(pb.Function_FUNCTION_IS_NULL,
				joinCall(pb.Function_FUNCTION_COALESCE, joinCol("Orders", 1), joinCol("orders", 1))))}
		}, wantErr: pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{name: "Error: unqualified projection", edit: func(p *pb.QueryPlan) { p.Select[2].Expression = joinCol("", 1) },
			wantErr: pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{name: "Error: alias differing only in case from both relations", edit: func(p *pb.QueryPlan) { p.Select[2].Expression = joinCol("ORDERS", 1) },
			wantErr: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{name: "Error: field name of the other relation's case", edit: func(p *pb.QueryPlan) { p.Select[0].Expression = joinNamed("Orders", "name") },
			wantErr: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{name: "Error: FULL join cannot use a same-input equality key", edit: func(p *pb.QueryPlan) {
			p.From.GetJoin().Kind = pb.JoinKind_JOIN_KIND_FULL
			p.From.GetJoin().Predicate = joinCall(pb.Function_FUNCTION_EQUAL, joinCol("orders", 1), joinCol("orders", 1))
		}, wantErr: pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{name: "Success: ordered cross-relation join condition", edit: func(p *pb.QueryPlan) {
			p.From.GetJoin().Predicate = joinCall(pb.Function_FUNCTION_LESS, joinCol("Orders", 1), joinCol("orders", 1))
		}, wantSuffix: project + `("_if_t0"."_if_f1" < "_if_t1"."_if_f1")` + page, wantArgs: 2*2 + 3*3 + 1},
		{name: "Error: ordered comparison cannot coerce INT32 to INT64", edit: func(p *pb.QueryPlan) {
			p.From.GetJoin().Predicate = joinCall(pb.Function_FUNCTION_GREATER_EQUAL, joinCol("Orders", 1), joinCol("orders", 3))
		}, wantErr: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{name: "Success: inequality on strings uses binary collation on both sides", edit: func(p *pb.QueryPlan) {
			p.From.GetJoin().Predicate = joinCall(pb.Function_FUNCTION_NOT_EQUAL, joinCol("Orders", 2), joinCol("orders", 2))
		}, wantSuffix: project + `("_if_t0"."_if_f2" COLLATE "C" <> "_if_t1"."_if_f2" COLLATE "C")` + page, wantArgs: 2*2 + 3*3 + 1},
		{name: "Success: null-safe inequality compares fields on one input", edit: func(p *pb.QueryPlan) {
			p.From.GetJoin().Predicate = joinCall(pb.Function_FUNCTION_IS_DISTINCT_FROM, joinCol("orders", 1), joinCol("orders", 1))
		}, wantSuffix: project + `("_if_t1"."_if_f1" IS DISTINCT FROM "_if_t1"."_if_f1")` + page, wantArgs: 14},
		{name: "Success: disjunction retains both the cross-input and same-input equality", edit: func(p *pb.QueryPlan) {
			p.From.GetJoin().Predicate = joinCall(pb.Function_FUNCTION_OR, p.From.GetJoin().Predicate,
				joinCall(pb.Function_FUNCTION_EQUAL, joinCol("orders", 1), joinCol("orders", 1)))
		}, wantSuffix: project + `(("_if_t0"."_if_f1" = "_if_t1"."_if_f1") OR ("_if_t1"."_if_f1" = "_if_t1"."_if_f1"))` + page, wantArgs: 14},
		{name: "Success: join key compared with a bound literal", edit: func(p *pb.QueryPlan) {
			lit := &pb.Expression{Node: &pb.Expression_Literal{Literal: n(1)}}
			p.From.GetJoin().Predicate = joinCall(pb.Function_FUNCTION_EQUAL, joinCol("Orders", 1), lit)
		}, wantSuffix: project + `("_if_t0"."_if_f1" = CAST(? AS BIGINT))` + page, wantArgs: 2*2 + 3*3 + 2},
		{name: "Error: INT64 key equated with an INT32 field", edit: func(p *pb.QueryPlan) {
			p.From.GetJoin().Predicate = joinCall(pb.Function_FUNCTION_EQUAL, joinCol("Orders", 1), joinCol("orders", 3))
		}, wantErr: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{name: "Error: non-boolean filter", edit: func(p *pb.QueryPlan) { p.Filter = joinCol("orders", 2) },
			wantErr: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{name: "Error: right scan names another table", edit: func(p *pb.QueryPlan) { p.From.GetJoin().Right = joinScan("Items", "orders") },
			wantErr: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{name: "Error: scans swap the supplied tables", edit: func(p *pb.QueryPlan) {
			j := p.From.GetJoin()
			j.Left, j.Right = joinScan("items", "orders"), joinScan("orders", "Orders")
		}, wantErr: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{name: "Error: default alias collides with an explicit alias", edit: func(p *pb.QueryPlan) {
			p.From.GetJoin().Left = joinScan("orders", "")
		}, wantErr: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{name: "Error: separately frozen batch cannot stand in for the self-join source", rightTable: &orders, rightFields: left, rightRow: defaultLeft, edit: func(p *pb.QueryPlan) {
			p.From.GetJoin().Right = joinScan("orders", "orders")
		}, wantErr: pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{name: "Error: one name for two table IDs", rightTable: func() *model.ImTable {
			other := joinTable(t, itemsID, "orders", left...)
			return &other
		}(), rightFields: left, rightRow: defaultLeft, edit: func(p *pb.QueryPlan) { p.From.GetJoin().Right = joinScan("orders", "orders") },
			wantErr: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{name: "Error: join plan without a right relation", noRight: true, wantErr: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{name: "Error: right relation without a join", edit: func(p *pb.QueryPlan) {
			p.From = joinScan("orders", "Orders")
			p.Select, p.OrderBy = p.Select[2:], nil
		}, wantErr: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{name: "Error: right batch types INT32 quantity as INT64", rightFields: []*pb.Field{right[0], right[1], {Id: 3, Name: "qty", Type: i64}},
			rightRow: [][]*pb.Scalar{{n(1), s("a"), n(5)}}, wantErr: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{name: "Error: worst-case pairs exceed the profile", leftRows: leftRows(65, "a"), rightRow: rightRows(64, "a"),
			wantErr: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{name: "Error: combined cells exceed the profile", leftRows: leftRows(2048, "a"), rightRow: rightRows(1, "a"),
			wantErr: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{name: "Error: combined input bytes exceed the profile", leftRows: leftRows(1, big), rightRow: rightRows(1, big),
			wantErr: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{name: "Error: projected worst-case output exceeds the profile", leftRows: leftRows(1, big[:1024*1024]), rightRow: rightRows(8, "a"),
			wantErr: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{name: "Error: repeated literal exceeds the result byte bound before DISTINCT", edit: func(p *pb.QueryPlan) {
			p.Distinct = true
			p.Select[0].Expression = &pb.Expression{Node: &pb.Expression_Literal{Literal: s(big[:1024*1024])}}
		}, wantErr: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{name: "Error: largest projected cell occurs after the first row", leftRows: [][]*pb.Scalar{{n(1), s("a")}, {n(1), s(big[:1024*1024])}},
			rightRow: rightRows(4, "a"), wantErr: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{name: "Success: same inputs fit without projecting the large field", leftRows: leftRows(1, big[:1024*1024]), rightRow: rightRows(8, "a"),
			edit: func(p *pb.QueryPlan) { p.Select = p.Select[1:] }, wantSuffix: `SELECT "_if_t1"."_if_f2", "_if_t0"."_if_f1" FROM "_if_t0" INNER JOIN "_if_t1" ON ` +
				`("_if_t0"."_if_f1" = "_if_t1"."_if_f1")` + page, wantArgs: 1*2 + 8*3 + 1},
		{name: "Error: worst-case result messages exceed the frozen batch limit", leftRows: leftRows(64, "a"), rightRow: rightRows(64, "a"),
			edit: addQty(9), wantErr: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{name: "Success: same pairs fit the message limit with fewer fields", leftRows: leftRows(64, "a"), rightRow: rightRows(64, "a"),
			edit: addQty(8), wantArgs: 64*2 + 64*3 + 1},
		{name: "Error: projected decimal types exceed the message limit before execution", leftRows: leftRows(64, "a"),
			rightRow: decimalRows, rightFields: decimalFields, rightTable: &decimalTable, edit: addQty(6),
			wantErr: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{name: "Error: a possible NULL adds enough nested messages to exceed the limit", leftRows: leftRows(64, "a"), rightRow: withNull,
			edit: addQty(8), wantErr: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{name: "Error: unmatched right fields count as NULL even with null-free inputs", leftRows: leftRows(64, "a"), rightRow: rightRows(64, "a"),
			edit:    func(p *pb.QueryPlan) { p.From.GetJoin().Kind = pb.JoinKind_JOIN_KIND_LEFT; addQty(8)(p) },
			wantErr: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{name: "Error: an empty right side does not zero the LEFT join output bound", leftRows: leftRows(1, big), rightRow: [][]*pb.Scalar{},
			edit: func(p *pb.QueryPlan) {
				p.From.GetJoin().Kind = pb.JoinKind_JOIN_KIND_LEFT
				p.Select = append(p.Select, p.Select[0].CloneVT())
			}, wantErr: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
	}
	for _, test := range tests {
		c := wide
		if test.compiler != nil || test.uninitialized {
			c = test.compiler
		}
		wire := base()
		if test.edit != nil {
			test.edit(wire)
		}
		plan, err := model.FreezeQuery(ctx, wire)
		if err != nil {
			t.Fatalf("%s: freezing: %v", test.name, err)
		}
		lr, rr := defaultLeft, defaultRight
		if test.leftRows != nil {
			lr = test.leftRows
		}
		if test.rightRow != nil {
			rr = test.rightRow
		}
		rt, rf := items, right
		if test.rightTable != nil {
			rt = *test.rightTable
		}
		if test.rightFields != nil {
			rf = test.rightFields
		}
		a := compile.RowsArgs{Table: orders, Batch: joinBatch(t, left, lr), Plan: plan, Right: &compile.RowsSource{Table: rt, Batch: joinBatch(t, rf, rr)}}
		if test.self {
			a.Right = &compile.RowsSource{Table: a.Table, Batch: a.Batch}
		}
		if test.noRight {
			a.Right = nil
		}
		stmt, err := c.Rows(ctx, a)
		if test.wantErr != 0 {
			if err == nil || errors.Details(err).GetKind() != test.wantErr || stmt.Query.IsSafe() || stmt.Args.Len() != 0 || stmt.Result.Wire() != nil {
				t.Errorf("%s: partial statement or wrong refusal: %v", test.name, err)
			} else if test.wantErr == pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED && !errors.Details(err).GetPermanent() {
				t.Errorf("%s: caller would retry a join that cannot fit", test.name)
			}
			continue
		}
		if err != nil || !stmt.Query.IsSafe() || stmt.Args.Len() != test.wantArgs || len(stmt.Result.Wire().Columns) != len(wire.Select) {
			t.Errorf("%s: incomplete statement or error: %v", test.name, err)
			continue
		}
		got := stmt.Query.String()
		if !strings.HasPrefix(got, cte0) || strings.Contains(got, cte1) == test.self || !strings.HasSuffix(got, test.wantSuffix) {
			t.Errorf("%s: got %q", test.name, got)
		}
	}
}
