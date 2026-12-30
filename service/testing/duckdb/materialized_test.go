package duckdb_test

import (
	"math"
	"slices"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/engine/duckdb"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/gostdlib/db/safe"
	"github.com/gostdlib/db/sqldb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// TestMaterializedPredicateAppend selects a page that cuts through a tie between rows with different original flags.
// Reversing the source changes input positions but not the appended values. A filtered literal-only projection
// needs no sort, but still uses the input cardinality when applying OFFSET and LIMIT. By contrast, a
// paginated global minimum contributes one typed NULL row when no source row passes the filter. A grouped
// count skips the NULL key and appends the non-NULL group's multiplicity, not the grouping field's value.
// HAVING removes groups before the offset and may suppress the only global aggregate tuple.
// Ranking by count before the grouping key reverses which group's multiplicity is appended. Ranking by the
// projected maximum alone can skip the non-NULL group without projecting or sorting by group identity.
// When NULL and -1 tie on COALESCE(n, -1), a second key on nullness selects NULL in both input orders, including
// with a further explicit ordering on the qualified field. A nullness key also distinguishes NULL from a false
// Boolean fallback. Equality to false alone distinguishes all three flag values. DISTINCT may order a repeated
// projected sum or comparison, but not a subexpression
// inside another projection, even when that subexpression suffices for a stable non-DISTINCT page. Sorting by -1 minus
// the field also distinguishes the two signed extrema after skipping NULL.
func TestMaterializedPredicateAppend(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := openMemory(t)
	c, err := compile.New(ctx, compile.Limits{Depth: 8, Nodes: 32})
	if err != nil {
		t.Fatal(err)
	}
	num := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	flag := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN}}
	sc, err := model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{{Id: 7, Name: "n", Type: num}, {Id: 3, Name: "flag", Type: flag}}})
	if err != nil {
		t.Fatal(err)
	}
	tab := model.Table{Name: model.NewTableName("fixture", "src"), ID: model.TableID{1}, Metadata: model.ObjectRef{Location: "fixture"}, Schema: sc}
	name := &pb.TableIdentifier{Namespace: "fixture", Name: "src"}
	col := &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 7}}}}
	minus := &pb.Scalar{Type: num, Value: &pb.Scalar_Integer{Integer: -1}}
	lit := &pb.Expression{Node: &pb.Expression_Literal{Literal: minus}}
	call := func(fn pb.Function, args ...*pb.Expression) *pb.Expression {
		return &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: fn, Arguments: args}}}
	}
	pred := call(pb.Function_FUNCTION_NOT, call(pb.Function_FUNCTION_OR, call(pb.Function_FUNCTION_NOT_EQUAL, col, lit),
		call(pb.Function_FUNCTION_IS_NULL, col)))
	q := &pb.QueryPlan{From: &pb.Relation{Source: &pb.Relation_Table{Table: &pb.Scan{Table: name}}},
		Select: []*pb.Projection{{Label: "n", Expression: col}, {Label: "flag", Expression: pred}}, Limit: new(uint64(2)),
		OrderBy: []*pb.Ordering{{Expression: col, Direction: pb.Direction_DIRECTION_ASCENDING, Nulls: pb.NullOrder_NULL_ORDER_FIRST}}}
	selectPlan := func(q *pb.QueryPlan) model.Query {
		t.Helper()
		add := &pb.Append{Table: name, Source: &pb.DataSource{Source: &pb.DataSource_Query{Query: q}}}
		request, err := model.FreezeRequest(ctx, model.Principal{Provider: "local", TenantID: "tenant", SubjectID: "subject"},
			&pb.ExecuteTransactionRequest{Version: 1, IdempotencyKey: "page", Deadline: &timestamppb.Timestamp{Seconds: 1_900_000_000},
				ReadSet: []*pb.TableIdentifier{name}, WriteSet: []*pb.TableIdentifier{name}, Operations: []*pb.Operation{{Operation: &pb.Operation_Append{Append: add}}}})
		if err != nil {
			t.Fatal(err)
		}
		if target, _, ok := request.QueryAppendSequence(); !ok || target != tab.Name {
			t.Fatal("stable page did not select the self append")
		}
		plan, scans := request.QueryAppendAt(0)
		if !scans {
			t.Fatal("lost the declared self scan")
		}
		return plan
	}
	null := func(t *pb.DataType) *pb.Scalar { return &pb.Scalar{Type: t, Value: &pb.Scalar_Null{Null: &pb.Null{}}} }
	truth := &pb.Scalar{Type: flag, Value: &pb.Scalar_Boolean{Boolean: true}}
	no := &pb.Scalar{Type: flag, Value: &pb.Scalar_Boolean{Boolean: false}}
	input := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "n", Type: num}, {Label: "flag", Type: flag}}},
		Rows: []*pb.Row{{Values: []*pb.Scalar{minus, no}}, {Values: []*pb.Scalar{null(num), truth}}, {Values: []*pb.Scalar{minus, null(flag)}}}}
	constants := q.CloneVT()
	constants.OrderBy = nil
	constants.Select[0].Expression = lit
	constants.Select[1].Expression = &pb.Expression{Node: &pb.Expression_Literal{Literal: null(flag)}}
	constants.Filter = call(pb.Function_FUNCTION_IS_NOT_NULL, col)
	constants.Offset = 1
	computedConstants := constants.CloneVT()
	computedConstants.Select[0].Expression = call(pb.Function_FUNCTION_SUBTRACT, lit, lit)
	computedConstants.Select[1].Expression = call(pb.Function_FUNCTION_IS_NULL, computedConstants.Select[0].Expression)
	byNegation := q.CloneVT()
	flagCol := col.CloneVT()
	flagCol.GetColumn().Column = &pb.ColumnReference_FieldId{FieldId: 3}
	byNegation.OrderBy[0].Expression = call(pb.Function_FUNCTION_NOT, flagCol)
	byNegation.Select[0].Expression, byNegation.Select[1].Expression = lit, flagCol
	byFlagEquality := byNegation.CloneVT()
	byFlagEquality.OrderBy[0].Expression = call(pb.Function_FUNCTION_EQUAL, &pb.Expression{Node: &pb.Expression_Literal{Literal: no}}, flagCol)
	byComparison := byNegation.CloneVT()
	equal := call(pb.Function_FUNCTION_EQUAL, col, lit)
	byComparison.OrderBy[0].Expression = equal
	byComparison.Select[1].Expression = call(pb.Function_FUNCTION_NOT, equal)
	distinctComparison := byComparison.CloneVT()
	distinctComparison.Distinct = true
	distinctComparison.Select[1].Expression = equal.CloneVT()
	distinctComparison.Offset = 1
	flagTie := byNegation.CloneVT()
	flagTie.OrderBy[0].Expression = call(pb.Function_FUNCTION_COALESCE, flagCol, &pb.Expression{Node: &pb.Expression_Literal{Literal: no}})
	flagTie.OrderBy = append(flagTie.OrderBy, &pb.Ordering{Expression: call(pb.Function_FUNCTION_IS_NULL, flagCol),
		Direction: pb.Direction_DIRECTION_DESCENDING, Nulls: pb.NullOrder_NULL_ORDER_LAST})
	flagMatch := flagTie.CloneVT()
	flagMatch.OrderBy[0].Expression = call(pb.Function_FUNCTION_IS_NOT_DISTINCT_FROM, flagCol, &pb.Expression{Node: &pb.Expression_Literal{Literal: truth}})
	fallbackTie := q.CloneVT()
	fallbackTie.Limit = new(uint64(1))
	fallbackTie.OrderBy[0].Expression = call(pb.Function_FUNCTION_COALESCE, col, lit)
	fallbackTie.OrderBy = append(fallbackTie.OrderBy, &pb.Ordering{Expression: call(pb.Function_FUNCTION_IS_NULL, col),
		Direction: pb.Direction_DIRECTION_DESCENDING, Nulls: pb.NullOrder_NULL_ORDER_LAST})
	nullSafeTie := fallbackTie.CloneVT()
	nullSafeTie.OrderBy[1].Expression = call(pb.Function_FUNCTION_IS_NOT_DISTINCT_FROM,
		&pb.Expression{Node: &pb.Expression_Literal{Literal: null(num)}}, col)
	directTie := fallbackTie.CloneVT()
	qualified := col.CloneVT()
	qualified.GetColumn().Binding = name.Name
	directTie.OrderBy = append(directTie.OrderBy, &pb.Ordering{Expression: qualified,
		Direction: pb.Direction_DIRECTION_ASCENDING, Nulls: pb.NullOrder_NULL_ORDER_FIRST})
	directTie.Select[0].Expression = qualified
	arithmetic := q.CloneVT()
	product := call(pb.Function_FUNCTION_MULTIPLY, col, lit)
	arithmetic.Select[0].Expression = call(pb.Function_FUNCTION_ADD, product, product)
	arithmetic.Select[1].Expression = call(pb.Function_FUNCTION_GREATER, product, lit)
	arithmetic.Offset = 1
	byProduct := arithmetic.CloneVT()
	byProduct.OrderBy[0].Expression = product.CloneVT()
	distinctSum := arithmetic.CloneVT()
	distinctSum.Distinct = true
	distinctSum.OrderBy[0].Expression = distinctSum.Select[0].Expression.CloneVT()
	distinctSum.Select[1].Expression = call(pb.Function_FUNCTION_GREATER, distinctSum.Select[0].Expression, lit)
	empty := constants.CloneVT()
	empty.Offset = 2
	minimum := constants.CloneVT()
	minimum.Select[0].Expression = call(pb.Function_FUNCTION_MIN, col)
	minimum.Filter = call(pb.Function_FUNCTION_LESS, col, lit)
	minimum.Offset = 0
	groupCount := q.CloneVT()
	groupCount.Select[0].Expression = call(pb.Function_FUNCTION_COUNT)
	groupCount.Select[1].Expression = constants.Select[1].Expression
	groupCount.GroupBy = []*pb.Expression{col}
	groupCount.Offset = 1
	ranked := groupCount.CloneVT()
	rank := &pb.Ordering{Expression: call(pb.Function_FUNCTION_COUNT), Direction: pb.Direction_DIRECTION_DESCENDING, Nulls: pb.NullOrder_NULL_ORDER_LAST}
	ranked.OrderBy = append([]*pb.Ordering{rank}, ranked.OrderBy...)
	byMaximum := groupCount.CloneVT()
	byMaximum.Select[0].Expression = call(pb.Function_FUNCTION_MAX, col)
	byMaximum.OrderBy = []*pb.Ordering{{Expression: byMaximum.Select[0].Expression.CloneVT(),
		Direction: pb.Direction_DIRECTION_ASCENDING, Nulls: pb.NullOrder_NULL_ORDER_LAST}}
	global := minimum.CloneVT()
	global.OrderBy = []*pb.Ordering{rank}
	suppressed := minimum.CloneVT()
	suppressed.Having = call(pb.Function_FUNCTION_IS_NOT_NULL, minimum.Select[0].Expression)
	filteredGroups := groupCount.CloneVT()
	filteredGroups.Having = call(pb.Function_FUNCTION_IS_NOT_NULL, col)
	tests := []struct {
		name string
		page *pb.QueryPlan
		want []*pb.Row
	}{
		{"Success: ordered comparison across a tie", q, []*pb.Row{{Values: []*pb.Scalar{null(num), no}}, {Values: []*pb.Scalar{minus, truth}}}},
		{"Success: negation orders the original nullable flag", byNegation, []*pb.Row{
			{Values: []*pb.Scalar{minus, null(flag)}}, {Values: []*pb.Scalar{minus, truth}}}},
		{"Success: equality to false orders the original nullable flag", byFlagEquality, []*pb.Row{
			{Values: []*pb.Scalar{minus, null(flag)}}, {Values: []*pb.Scalar{minus, truth}}}},
		{"Success: comparison orders its negation across a boundary tie", byComparison, []*pb.Row{
			{Values: []*pb.Scalar{minus, null(flag)}}, {Values: []*pb.Scalar{minus, no}}}},
		{"Success: DISTINCT orders the projected comparison before offset", distinctComparison, []*pb.Row{
			{Values: []*pb.Scalar{minus, truth}}}},
		{"Success: presence separates NULL from the false fallback", flagTie, []*pb.Row{
			{Values: []*pb.Scalar{minus, null(flag)}}, {Values: []*pb.Scalar{minus, no}}}},
		{"Success: presence separates both flags that do not match TRUE", flagMatch, []*pb.Row{
			{Values: []*pb.Scalar{minus, null(flag)}}, {Values: []*pb.Scalar{minus, no}}}},
		{"Success: nested integer arithmetic and comparison agree across the page tie", arithmetic, []*pb.Row{
			{Values: []*pb.Scalar{{Type: num, Value: &pb.Scalar_Integer{Integer: 2}}, truth}},
			{Values: []*pb.Scalar{{Type: num, Value: &pb.Scalar_Integer{Integer: 2}}, truth}}}},
		{"Success: ordering the product determines both computed projections", byProduct, []*pb.Row{
			{Values: []*pb.Scalar{{Type: num, Value: &pb.Scalar_Integer{Integer: 2}}, truth}},
			{Values: []*pb.Scalar{{Type: num, Value: &pb.Scalar_Integer{Integer: 2}}, truth}}}},
		{"Success: DISTINCT orders the repeated nested sum before offset", distinctSum, []*pb.Row{
			{Values: []*pb.Scalar{{Type: num, Value: &pb.Scalar_Integer{Integer: 2}}, truth}}}},
		{"Success: presence selects NULL over an actual fallback value", fallbackTie, []*pb.Row{{Values: []*pb.Scalar{null(num), no}}}},
		{"Success: null-safe equality breaks a tie between NULL and minus one", nullSafeTie, []*pb.Row{{Values: []*pb.Scalar{null(num), no}}}},
		{"Success: fallback pair does not shadow an explicitly qualified ordering", directTie, []*pb.Row{{Values: []*pb.Scalar{null(num), no}}}},
		{"Success: one literal tuple after filter and offset", constants, []*pb.Row{{Values: []*pb.Scalar{minus, null(flag)}}}},
		{"Success: computed constants retain filtered multiplicity before offset", computedConstants, []*pb.Row{
			{Values: []*pb.Scalar{{Type: num, Value: &pb.Scalar_Integer{Integer: 0}}, no}}}},
		{"Success: offset exhausts literal projection", empty, nil},
		{"Success: global minimum over an empty filtered scan", minimum, []*pb.Row{{Values: []*pb.Scalar{null(num), null(flag)}}}},
		{"Success: aggregate ordering retains the single empty-input group", global, []*pb.Row{{Values: []*pb.Scalar{null(num), null(flag)}}}},
		{"Success: ranking by the visible maximum skips the nonnull group", byMaximum, []*pb.Row{{Values: []*pb.Scalar{null(num), null(flag)}}}},
		{"Success: ranking before the group key skips the larger group", ranked, []*pb.Row{{Values: []*pb.Scalar{
			{Type: num, Value: &pb.Scalar_Integer{Integer: 1}}, null(flag),
		}}}},
		{"Success: HAVING rejects the only global minimum", suppressed, nil},
		{"Success: offset skips the only group surviving HAVING", filteredGroups, nil},
		{"Success: hidden group key orders the count page", groupCount, []*pb.Row{{Values: []*pb.Scalar{
			{Type: num, Value: &pb.Scalar_Integer{Integer: 2}}, null(flag),
		}}}},
	}
	for _, test := range tests {
		plan := selectPlan(test.page)
		for range 2 {
			before, err := model.FreezeBatch(ctx, input)
			if err != nil {
				t.Fatal(err)
			}
			page, err := duckdb.ProjectRows(ctx, duckdb.RowsProject{Database: db, Compiler: c, Bytes: 4096,
				Rows: compile.RowsArgs{Table: tab.Immutable(), Batch: before, Plan: plan}})
			if err != nil {
				t.Fatal(err)
			}
			after, err := before.AppendFlat(ctx, page, sc)
			expected := &pb.Batch{Schema: input.Schema, Rows: append(slices.Clone(input.Rows), test.want...)}
			if err != nil || !proto.Equal(after.Wire(), expected) {
				t.Fatal(test.name, "wrong appended page", after.Wire(), err)
			}
			slices.Reverse(input.Rows)
		}
	}
	reverse := q.CloneVT()
	reverse.OrderBy[0].Expression = call(pb.Function_FUNCTION_SUBTRACT, lit, col)
	reverse.Select[1].Expression = constants.Select[1].Expression
	reverse.Offset = 1
	endpoints := input.CloneVT()
	for i, n := range []int64{math.MinInt64, math.MaxInt64} {
		endpoints.Rows[i].Values[0] = &pb.Scalar{Type: num, Value: &pb.Scalar_Integer{Integer: n}}
	}
	endpoints.Rows[2].Values[0] = null(num)
	extremes, err := model.FreezeBatch(ctx, endpoints)
	if err != nil {
		t.Fatal(err)
	}
	reversed, err := duckdb.ProjectRows(ctx, duckdb.RowsProject{Database: db, Compiler: c, Bytes: 4096,
		Rows: compile.RowsArgs{Table: tab.Immutable(), Batch: extremes, Plan: selectPlan(reverse)}})
	if err != nil || reversed.NumRows() != 2 || reversed.Wire().Rows[0].Values[0].GetInteger() != math.MaxInt64 ||
		reversed.Wire().Rows[1].Values[0].GetInteger() != math.MinInt64 {
		t.Fatal("signed reversal did not skip NULL and return maximum before minimum", reversed.Wire(), err)
	}
	byProduct.Distinct = true
	byComparison.Distinct = true
	before, err := model.FreezeBatch(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []*pb.QueryPlan{byProduct, byComparison} {
		page, err := duckdb.ProjectRows(ctx, duckdb.RowsProject{Database: db, Compiler: c, Bytes: 4096,
			Rows: compile.RowsArgs{Table: tab.Immutable(), Batch: before, Plan: selectPlan(test)}})
		if errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION || page.Wire() != nil {
			t.Fatal("DISTINCT returned a page or failed to refuse the unprojected subexpression", err)
		}
	}
}

// TestMaterializedRows runs case-distinct fields in an isolated per-statement relation, including a typed empty
// relation. It checks duplicate output labels, exact bytes at the result limit, no partial oversized result and
// binary string ordering under a NOCASE default, global counts over duplicate, NULL and empty inputs,
// computed aggregates and refusal of a free field.
func TestMaterializedRows(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := openMemory(t)
	if _, err := db.Exec(ctx, safe.NewSafe("SET default_collation = 'nocase'")); err != nil {
		t.Fatal(err)
	}
	c, err := compile.New(ctx, compile.Limits{Depth: 8, Nodes: 64})
	if err != nil {
		t.Fatal(err)
	}
	text := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_STRING}}
	sc, err := model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{{Id: 7, Name: "x", Type: text}, {Id: 3, Name: "X", Type: text}}})
	if err != nil {
		t.Fatal(err)
	}
	id, err := model.ParseTableID(ctx, "00000000-0000-4000-8000-000000000001")
	if err != nil {
		t.Fatal(err)
	}
	const name = `quoted" table`
	var tab model.ImTable
	tab = tab.SetID(id)
	tab = tab.SetName(model.NewTableName("fixture", name))
	tab = tab.SetSchema(sc)
	tab = tab.SetMetadata(model.ObjectRef{Location: "fixture-only"})
	schema := &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "x", Type: text}, {Label: "X", Type: text}}}
	s := func(v string) *pb.Scalar { return &pb.Scalar{Type: text, Value: &pb.Scalar_Text{Text: v}} }
	null := &pb.Scalar{Type: text, Value: &pb.Scalar_Null{Null: &pb.Null{}}}
	row := func(a, b *pb.Scalar) *pb.Row { return &pb.Row{Values: []*pb.Scalar{a, b}} }
	input := []*pb.Row{row(s("one's value"), s("b")), row(null, s("Z")), row(s(""), s("b"))}
	q := &pb.QueryPlan{From: &pb.Relation{Source: &pb.Relation_Table{Table: &pb.Scan{Table: &pb.TableIdentifier{Namespace: "fixture", Name: name}}}}}
	for _, ref := range []*pb.ColumnReference{{Column: &pb.ColumnReference_Name{Name: "X"}}, {Column: &pb.ColumnReference_FieldId{FieldId: 7}}} {
		q.Select = append(q.Select, &pb.Projection{Label: "same", Expression: &pb.Expression{Node: &pb.Expression_Column{Column: ref}}})
	}
	q.OrderBy = []*pb.Ordering{{Expression: q.Select[0].Expression, Direction: pb.Direction_DIRECTION_ASCENDING},
		{Expression: q.Select[1].Expression, Direction: pb.Direction_DIRECTION_ASCENDING}}
	plan, err := model.FreezeQuery(ctx, q)
	if err != nil {
		t.Fatal(err)
	}
	want := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "same", Type: text}, {Label: "same", Type: text}}},
		Rows: []*pb.Row{row(s("Z"), null), row(s("b"), s("")), row(s("b"), s("one's value"))}}
	checkProjectionWindows(t, duckdb.RowsProject{Database: db, Compiler: c, Rows: compile.RowsArgs{Table: tab, Plan: plan},
		Bytes: 1024}, schema, input, want.Schema)
	keyRows, err := model.FreezeBatch(ctx, &pb.Batch{Schema: schema, Rows: []*pb.Row{
		row(null, s("b")), row(null, s("B")), row(null, s("B")), row(null, null), row(null, null),
	}})
	if err != nil {
		t.Fatal(err)
	}
	checkStringKeys(t, duckdb.RowsProject{Database: db, Compiler: c, Rows: compile.RowsArgs{Table: tab, Plan: plan, Batch: keyRows}, Bytes: 1024})
	tests := []struct {
		name    string
		rows    []*pb.Row
		limit   int
		wantErr pb.ErrorKind
	}{
		{"Success: exact result bound", input, proto.Size(want), 0},
		{"Error: result one byte over limit", input, proto.Size(want) - 1, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{"Success: empty input has a typed zero-row result", nil, proto.Size(want), 0},
	}
	for _, test := range tests {
		b, err := model.FreezeBatch(ctx, &pb.Batch{Schema: schema, Rows: test.rows})
		if err != nil {
			t.Fatal(err)
		}
		got, err := duckdb.ProjectRows(ctx, duckdb.RowsProject{Database: db, Compiler: c,
			Rows: compile.RowsArgs{Table: tab, Batch: b, Plan: plan}, Bytes: int64(test.limit)})
		if test.wantErr != 0 {
			if got.Wire() != nil || errors.Details(err).GetKind() != test.wantErr {
				t.Fatalf("%s: partial result or wrong refusal: %v", test.name, err)
			}
			continue
		}
		expect := want.CloneVT()
		if test.rows == nil {
			expect.Rows = nil
		}
		if err != nil || !proto.Equal(got.Wire(), expect) {
			t.Fatalf("%s: %v, %v; want %v", test.name, got.Wire(), err, expect)
		}
		checkCounts(t, duckdb.RowsProject{Database: db, Compiler: c, Bytes: 256,
			Rows: compile.RowsArgs{Table: tab, Batch: b, Plan: plan}}, len(test.rows) == 0)
	}
}

// TestNullableKeyBounds compares frozen plan ceilings with exact SQL key populations on a mixed Boolean input.
// The fixed SQL is an independent witness, not output of the Iceflow compiler's direct-field GROUP BY profile.
func TestNullableKeyBounds(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := openMemory(t)
	const input = " FROM (VALUES (true), (false), (NULL::BOOLEAN), (false)) t(p)"
	const counts = "SELECT count(*) FILTER (WHERE k IS FALSE), count(*) FILTER (WHERE k IS TRUE), count(*) FILTER (WHERE k IS NULL) FROM ("
	distinct := safe.NewSafe(counts + "SELECT DISTINCT p AND NULL AS k" + input + ") s")
	group := safe.NewSafe(counts + "SELECT p OR NULL AS k" + input + " GROUP BY 1 ORDER BY 1 OFFSET ?) s")
	p := &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_Name{Name: "p"}}}}
	null := &pb.Expression{Node: &pb.Expression_Literal{Literal: &pb.Scalar{
		Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN}}, Value: &pb.Scalar_Null{Null: &pb.Null{}}}}}
	for _, test := range []struct {
		name   string
		fn     pb.Function
		offset uint64
		want   [3]int
	}{
		{"Success: DISTINCT retains FALSE and NULL", pb.Function_FUNCTION_AND, 0, [3]int{1, 0, 1}},
		{"Success: grouping retains TRUE and NULL", pb.Function_FUNCTION_OR, 0, [3]int{0, 1, 1}},
		{"Success: offset skips both groups", pb.Function_FUNCTION_OR, 2, [3]int{}},
	} {
		key := &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: test.fn, Arguments: []*pb.Expression{p, null}}}}
		q := &pb.QueryPlan{From: &pb.Relation{Source: &pb.Relation_Table{Table: &pb.Scan{Table: &pb.TableIdentifier{Namespace: "fixture", Name: "t"}}}},
			Select: []*pb.Projection{{Label: "k", Expression: key}}, Offset: test.offset}
		stmt := distinct
		var args []any
		if test.fn == pb.Function_FUNCTION_AND {
			q.Distinct = true
		} else {
			q.GroupBy = []*pb.Expression{key}
			q.OrderBy = []*pb.Ordering{{Expression: key, Direction: pb.Direction_DIRECTION_ASCENDING, Nulls: pb.NullOrder_NULL_ORDER_LAST}}
			stmt, args = group, []any{int64(test.offset)}
		}
		plan, err := model.FreezeQuery(ctx, q)
		if err != nil {
			t.Fatal(test.name, err)
		}
		var got [3]int
		if err := db.QueryRow(ctx, stmt, args...).Scan(&got[0], &got[1], &got[2]); err != nil || got != test.want {
			t.Fatalf("%s: native populations %v, want %v: %v", test.name, got, test.want, err)
		}
		if n, ok := plan.RowBound(); !ok || n != uint64(got[0]+got[1]+got[2]) {
			t.Fatalf("%s: bound (%d,%t) differs from reachable native populations %v", test.name, n, ok, got)
		}
	}
}

// TestMaterializedFloats checks exact widths, subnormals, signed zeros and NULL through both native read paths.
// A whole-table null filter cannot hide a nonfinite input. Windows do not admit filters.
func TestMaterializedFloats(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := openMemory(t)
	c, err := compile.New(ctx, compile.Limits{Depth: 8, Nodes: 32})
	if err != nil {
		t.Fatal(err)
	}
	f := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT32}}
	d := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64}}
	sc, err := model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{{Id: 7, Name: "f", Type: f}, {Id: 2, Name: "d", Type: d}}})
	if err != nil {
		t.Fatal(err)
	}
	tab := model.Table{Name: model.NewTableName("fixture", "t"), ID: model.TableID{1}, Metadata: model.ObjectRef{Location: "fixture"}, Schema: sc}
	q := &pb.QueryPlan{From: &pb.Relation{Source: &pb.Relation_Table{Table: &pb.Scan{Table: &pb.TableIdentifier{Namespace: "fixture", Name: "t"}}}}}
	for _, field := range sc.Wire().Fields {
		col := &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: field.Id}}
		q.Select = append(q.Select, &pb.Projection{Label: field.Name, Expression: &pb.Expression{Node: &pb.Expression_Column{Column: col}}})
	}
	checkFloatCounts(t, duckdb.RowsProject{Database: db, Compiler: c, Rows: compile.RowsArgs{Table: tab.Immutable()}, Bytes: 4096}, q, f, d)
	for _, test := range []struct {
		name     string
		fbits    uint32
		dbits    uint64
		distinct bool
		wantErr  bool
	}{
		{"Success: negative single zero and least double subnormal", 1 << 31, 1, false, false},
		{"Success: least single subnormal and negative double zero", 1, 1 << 63, false, false},
		{"Error: nonfinite single", 0x7fc00001, 1, false, true},
		{"Error: nonfinite double", 1, 0x7ff0000000000000, false, true},
		{"Error: DISTINCT is not a direct projection", 0, 0, true, true},
	} {
		q.Distinct = test.distinct
		plan, err := model.FreezeQuery(ctx, q)
		if err != nil {
			t.Fatal(test.name, err)
		}
		wire := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "f", Type: f}, {Label: "d", Type: d}}},
			Rows: []*pb.Row{{Values: []*pb.Scalar{{Type: f, Value: &pb.Scalar_Float32Bits{Float32Bits: test.fbits}},
				{Type: d, Value: &pb.Scalar_Float64Bits{Float64Bits: test.dbits}}}},
				{Values: []*pb.Scalar{{Type: f, Value: &pb.Scalar_Null{Null: &pb.Null{}}}, {Type: d, Value: &pb.Scalar_Null{Null: &pb.Null{}}}}}}}
		batch, err := model.FreezeBatch(ctx, wire)
		if err != nil {
			t.Fatal(test.name, err)
		}
		a := duckdb.RowsProject{Database: db, Compiler: c, Rows: compile.RowsArgs{Table: tab.Immutable(), Plan: plan, Batch: batch}, Bytes: 4096}
		for _, window := range []bool{false, true} {
			var got model.Batch
			if window {
				got, err = duckdb.ProjectWindow(ctx, a, 0, len(wire.Rows))
			} else {
				got, err = duckdb.ProjectRows(ctx, a)
			}
			if test.wantErr {
				if got.Wire() != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION {
					t.Fatalf("%s (window=%t): partial result or wrong refusal: %v", test.name, window, err)
				}
			} else if err != nil || !proto.Equal(got.Wire(), wire) {
				t.Fatalf("%s (window=%t): %v, %v", test.name, window, got.Wire(), err)
			}
		}
		if !test.distinct {
			checkFilteredFloatPresence(t, a, q, test.wantErr)
		}
	}
}

// checkFilteredFloatPresence requires validation of both float columns even when the filter drops the non-NULL row.
func checkFilteredFloatPresence(t *testing.T, a duckdb.RowsProject, projection *pb.QueryPlan, wantErr bool) {
	t.Helper()
	q := projection.CloneVT()
	missing := &pb.Call{Function: pb.Function_FUNCTION_IS_NULL, Arguments: []*pb.Expression{q.Select[0].Expression}}
	present := &pb.Call{Function: pb.Function_FUNCTION_IS_NOT_NULL, Arguments: []*pb.Expression{q.Select[1].Expression}}
	q.Filter = &pb.Expression{Node: &pb.Expression_Call{Call: missing}}
	q.Select = []*pb.Projection{{Label: "present", Expression: &pb.Expression{Node: &pb.Expression_Call{Call: present}}}}
	plan, err := model.FreezeQuery(t.Context(), q)
	if err != nil {
		t.Fatal(err)
	}
	a.Rows.Plan = plan
	for _, window := range []bool{false, true} {
		var got model.Batch
		if window {
			got, err = duckdb.ProjectWindow(t.Context(), a, 0, 2)
		} else {
			got, err = duckdb.ProjectRows(t.Context(), a)
		}
		if wantErr || window {
			if got.Wire() != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION {
				t.Fatalf("expected filter refusal (nonfinite=%t, window=%t): %v, %v", wantErr, window, got.Wire(), err)
			}
			continue
		}
		boolean := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN}}
		want := &pb.Scalar{Type: boolean, Value: &pb.Scalar_Boolean{Boolean: false}}
		if err != nil || got.NumRows() != 1 || !proto.Equal(got.Wire().Rows[0].Values[0], want) {
			t.Fatalf("filtered presence (window=%t): %v, %v", window, got.Wire(), err)
		}
	}
}

// checkFloatCounts distinguishes numeric equality in DISTINCT counts from bit equality. Such counts permit
// neither floating extrema nor a comparison filter on floating fields. Returning a Boolean expression does
// not admit a floating comparison hidden in one branch of a projected presence test.
func checkFloatCounts(t *testing.T, a duckdb.RowsProject, projection *pb.QueryPlan, f, d *pb.DataType) {
	t.Helper()
	q := projection.CloneVT()
	for _, p := range q.Select {
		call := &pb.Call{Function: pb.Function_FUNCTION_COUNT, Distinct: true, Arguments: []*pb.Expression{p.Expression}}
		p.Expression = &pb.Expression{Node: &pb.Expression_Call{Call: call}}
	}
	ctx := t.Context()
	plan, err := model.FreezeQuery(ctx, q)
	if err != nil {
		t.Fatal(err)
	}
	a.Rows.Plan = plan
	row := func(x uint32, y uint64) *pb.Row {
		return &pb.Row{Values: []*pb.Scalar{{Type: f, Value: &pb.Scalar_Float32Bits{Float32Bits: x}},
			{Type: d, Value: &pb.Scalar_Float64Bits{Float64Bits: y}}}}
	}
	nulls := &pb.Row{Values: []*pb.Scalar{{Type: f, Value: &pb.Scalar_Null{Null: &pb.Null{}}}, {Type: d, Value: &pb.Scalar_Null{Null: &pb.Null{}}}}}
	midpoint := math.Float64bits(0x1p-150)
	tests := []struct {
		name    string
		rows    []*pb.Row
		want    [2]int64
		wantErr bool
	}{
		{"Success: zero signs tie but adjacent subnormals do not", []*pb.Row{row(0, 0), row(1<<31, 1<<63), row(1, 1), row(2, 1), nulls}, [2]int64{3, 2}, false},
		{"Success: distinct doubles around the binary32 rounding midpoint",
			[]*pb.Row{row(1<<31, 1<<63), row(0, 0), row(0, midpoint-1), row(0, midpoint), row(1, midpoint+1),
				row(1, math.Float64bits(0x1p-149)), nulls}, [2]int64{2, 5}, false},
		{"Success: NULL does not count", []*pb.Row{nulls}, [2]int64{}, false},
		{"Success: empty global group", nil, [2]int64{}, false},
		{"Error: nonfinite input is not a countable key", []*pb.Row{row(0, 0x7ff0000000000000)}, [2]int64{}, true},
	}
	schema := &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "f", Type: f}, {Label: "d", Type: d}}}
	for _, test := range tests {
		batch, err := model.FreezeBatch(ctx, &pb.Batch{Schema: schema, Rows: test.rows})
		if err != nil {
			t.Fatal(test.name, err)
		}
		a.Rows.Batch = batch
		got, err := duckdb.ProjectRows(ctx, a)
		if test.wantErr {
			if got.Wire() != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION {
				t.Fatal(test.name, got.Wire(), err)
			}
			continue
		}
		if err != nil || got.NumRows() != 1 || got.ResultSchema().NumColumns() != 2 {
			t.Fatal(test.name, got.Wire(), err)
		}
		for i, value := range got.Wire().Rows[0].Values {
			if value.Type.GetPrimitive() != pb.PrimitiveType_PRIMITIVE_TYPE_INT64 || value.GetNull() != nil || value.GetInteger() != test.want[i] {
				t.Fatal(test.name, i, value)
			}
		}
		if partial, err := duckdb.ProjectWindow(ctx, a, 0, max(1, len(test.rows))); partial.Wire() != nil ||
			errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION {
			t.Fatal(test.name, "windowed global count", partial.Wire(), err)
		}
	}
	a.Rows.Batch, err = model.FreezeBatch(ctx, &pb.Batch{Schema: schema, Rows: []*pb.Row{row(0, 0)}})
	if err != nil {
		t.Fatal(err)
	}
	for i, function := range []pb.Function{pb.Function_FUNCTION_MIN, pb.Function_FUNCTION_MAX} {
		mixed := q.CloneVT()
		mixed.Select[i].Expression.GetCall().Function = function
		a.Rows.Plan, err = model.FreezeQuery(ctx, mixed)
		if err != nil {
			t.Fatal(err)
		}
		if got, err := duckdb.ProjectRows(ctx, a); got.Wire() != nil ||
			errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION {
			t.Fatal("count alongside floating extremum", function, got.Wire(), err)
		}
	}
	field := projection.Select[0].Expression
	eq := &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_EQUAL, Arguments: []*pb.Expression{field, field}}}}
	present := &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_IS_NOT_NULL, Arguments: []*pb.Expression{field}}}}
	mixed := &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_OR, Arguments: []*pb.Expression{present, eq}}}}
	literal := &pb.Expression{Node: &pb.Expression_Literal{Literal: &pb.Scalar{Type: d, Value: &pb.Scalar_Float64Bits{Float64Bits: midpoint}}}}
	less := &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_LESS,
		Arguments: []*pb.Expression{projection.Select[1].Expression, literal}}}}
	for _, filter := range []*pb.Expression{eq, mixed, less} {
		q.Filter = filter
		a.Rows.Plan, err = model.FreezeQuery(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		if got, err := duckdb.ProjectRows(ctx, a); got.Wire() != nil ||
			errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION {
			t.Fatal("floating field comparison cannot enable filtered counts", filter, got.Wire(), err)
		}
	}
	q = projection.CloneVT()
	q.Select[0].Expression = mixed
	a.Rows.Plan, err = model.FreezeQuery(ctx, q)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := duckdb.ProjectWindow(ctx, a, 0, 1); got.Wire() != nil ||
		errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION {
		t.Fatal("presence projection cannot hide a floating comparison", got.Wire(), err)
	}
}

// TestMaterializedFixed verifies fixed-width results and unsigned byte ordering over DuckDB BLOBs.
func TestMaterializedFixed(t *testing.T) {
	t.Parallel()
	typ := &pb.DataType{Kind: &pb.DataType_FixedBytes{FixedBytes: 16}}
	fixed := func(first, last byte) *pb.Scalar {
		b := make([]byte, 16)
		b[0], b[15] = first, last
		return &pb.Scalar{Type: typ, Value: &pb.Scalar_Binary{Binary: b}}
	}
	a, b, c := fixed(0, 0xff), fixed(0x80, 0), fixed(0x80, 1)
	checkDirectCells(t, typ, []*pb.Scalar{c, b, a, b}, []*pb.Scalar{a, b, c})
}

// TestMaterializedDecimal verifies that direct native projections retain signed 38-digit coefficients and scale.
func TestMaterializedDecimal(t *testing.T) {
	t.Parallel()
	typ := &pb.DataType{Kind: &pb.DataType_Decimal{Decimal: &pb.DecimalType{Precision: 38, Scale: 4}}}
	var cells []*pb.Scalar
	for _, v := range []string{"-99999999999999999999999999999999999999", "99999999999999999999999999999999999999", "0", "123400"} {
		cells = append(cells, &pb.Scalar{Type: typ, Value: &pb.Scalar_Decimal{Decimal: v}})
	}
	checkDirectCells(t, typ, append(cells, cells[2]), []*pb.Scalar{cells[0], cells[2], cells[3], cells[1]})
}

// checkDirectCells compares complete and windowed native projections, typed empty input, and DISTINCT and direct
// ordering with and without pagination or a direct null filter. Constant pages may also slice groups rather than rows.
// A literal beside the field retains its own type and value, even for a window, and does not resolve unordered
// pagination. The sorted slice lists distinct non-NULL cells in order.
func checkDirectCells(t *testing.T, typ *pb.DataType, cells, sorted []*pb.Scalar) {
	t.Helper()
	ctx := t.Context()
	db := openMemory(t)
	c, err := compile.New(ctx, compile.Limits{Depth: 8, Nodes: 40})
	if err != nil {
		t.Fatal(err)
	}
	s, err := model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{{Id: 7, Name: "payload", Type: typ}}})
	if err != nil {
		t.Fatal(err)
	}
	tab := model.Table{Name: model.NewTableName("fixture", "t"), ID: model.TableID{1}, Metadata: model.ObjectRef{Location: "fixture"}, Schema: s}
	col := &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 7}}}}
	q := &pb.QueryPlan{From: &pb.Relation{Source: &pb.Relation_Table{Table: &pb.Scan{Table: &pb.TableIdentifier{Namespace: "fixture", Name: "t"}}}},
		Select: []*pb.Projection{{Label: "payload", Expression: col}}}
	var rows []*pb.Row
	for _, cell := range append(cells, &pb.Scalar{Type: typ, Value: &pb.Scalar_Null{Null: &pb.Null{}}}) {
		rows = append(rows, &pb.Row{Values: []*pb.Scalar{cell}})
	}
	ordered := []*pb.Row{rows[len(rows)-1]}
	for _, cell := range sorted {
		ordered = append(ordered, &pb.Row{Values: []*pb.Scalar{cell}})
	}
	checkFieldComparisons(t, db, c, tab, q, sorted)
	checkDirectAggregates(t, duckdb.RowsProject{Database: db, Compiler: c, Rows: compile.RowsArgs{Table: tab.Immutable()}, Bytes: 4096},
		q, rows, sorted)
	checkDirectGroups(t, duckdb.RowsProject{Database: db, Compiler: c, Rows: compile.RowsArgs{Table: tab.Immutable()}, Bytes: 4096},
		q, rows, ordered)
	checkDirectNullRules(t, duckdb.CheckInput{Database: db, Compiler: c, Table: tab.Immutable()}, col, rows)
	marker := &pb.Scalar{Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN}},
		Value: &pb.Scalar_Boolean{Boolean: true}}
	for _, test := range []struct {
		name       string
		rows       []*pb.Row
		wantRows   []*pb.Row
		distinct   bool
		order      bool
		page       bool
		constant   bool
		mixed      *pb.Scalar
		grouped    bool
		zero       bool
		wantErr    bool
		filter     pb.Function
		boolFilter *pb.Scalar
	}{
		{name: "Success: values and NULL retain their declared type", rows: rows, wantRows: rows},
		{name: "Success: true retains typed values including NULL", rows: rows, wantRows: rows, boolFilter: marker},
		{name: "Success: false drops every row", rows: rows, boolFilter: &pb.Scalar{Type: marker.Type, Value: &pb.Scalar_Boolean{}}},
		{name: "Success: unknown drops every row", rows: rows, boolFilter: &pb.Scalar{Type: marker.Type, Value: &pb.Scalar_Null{Null: &pb.Null{}}}},
		{name: "Success: literal beside direct field preserves every row", mixed: marker, rows: rows, wantRows: rows},
		{name: "Success: exact typed literal beside direct field preserves every row", mixed: cells[0], rows: rows, wantRows: rows},
		{name: "Success: typed NULL literal beside direct field preserves every row", mixed: rows[len(rows)-1].Values[0], rows: rows, wantRows: rows},
		{name: "Success: literal beside ordered distinct field preserves its page", mixed: marker, distinct: true, order: true,
			page: true, rows: rows, wantRows: ordered[3:4]},
		{name: "Error: extra literal does not order an unordered field page", mixed: marker, page: true, rows: rows, wantErr: true},
		{name: "Success: empty relation retains its schema"},
		{name: "Success: DISTINCT on empty typed input", distinct: true},
		{name: "Success: direct ordering on empty typed input", order: true},
		{name: "Success: ordered page on empty typed input", order: true, page: true},
		{name: "Success: distinct values in order after NULL", rows: rows, wantRows: ordered, distinct: true, order: true},
		{name: "Success: page after DISTINCT and NULL first", rows: rows, wantRows: ordered[3:4], distinct: true, order: true, page: true},
		{name: "Success: null filter preserves typed NULL", rows: rows, wantRows: ordered[:1], filter: pb.Function_FUNCTION_IS_NULL},
		{name: "Success: filtered distinct nonnull values in order", rows: rows, wantRows: ordered[1:], distinct: true, order: true, filter: pb.Function_FUNCTION_IS_NOT_NULL},
		{name: "Error: pagination alone cannot enable direct-field types", page: true, wantErr: true},
		{name: "Success: filtered constant page preserves one copy after offset", rows: rows, constant: true, page: true,
			filter: pb.Function_FUNCTION_IS_NOT_NULL, wantRows: []*pb.Row{{Values: []*pb.Scalar{marker}}}},
		{name: "Success: offset follows DISTINCT on a constant", rows: rows, constant: true, distinct: true, page: true},
		{name: "Success: fourth group yields one constant", rows: rows, constant: true, grouped: true, page: true,
			wantRows: []*pb.Row{{Values: []*pb.Scalar{marker}}}},
		{name: "Success: four equal inputs form only one group before offset", rows: slices.Repeat(rows[:1], 4), constant: true, grouped: true, page: true},
		{name: "Error: unordered projected group key still distinguishes tuples", rows: rows, grouped: true, page: true, wantErr: true},
		{name: "Success: zero limit returns a typed empty batch without ordering", rows: rows, zero: true},
		{name: "Success: offset before an empty DISTINCT page needs no ordering", rows: rows, distinct: true, page: true, zero: true},
	} {
		q.Filter = nil
		q.GroupBy = nil
		if test.grouped {
			q.GroupBy = []*pb.Expression{col}
		}
		q.Select = q.Select[:1]
		q.Select[0].Expression = col
		if test.mixed != nil {
			q.Select = append(q.Select, &pb.Projection{Label: "marker", Expression: &pb.Expression{Node: &pb.Expression_Literal{Literal: test.mixed}}})
		}
		if test.constant {
			q.Select[0].Expression = &pb.Expression{Node: &pb.Expression_Literal{Literal: marker}}
		}
		if test.filter != 0 {
			q.Filter = &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: test.filter, Arguments: []*pb.Expression{col}}}}
		}
		if test.boolFilter != nil {
			q.Filter = &pb.Expression{Node: &pb.Expression_Literal{Literal: test.boolFilter}}
		}
		q.Distinct = test.distinct
		q.OrderBy = nil
		q.Limit = nil
		q.Offset = 0
		if test.page {
			q.Limit = new(uint64(1))
			q.Offset = 3
		}
		if test.zero {
			q.Limit = new(uint64)
		}
		if test.order {
			q.OrderBy = []*pb.Ordering{{Expression: col, Direction: pb.Direction_DIRECTION_ASCENDING, Nulls: pb.NullOrder_NULL_ORDER_FIRST}}
		}
		plan, err := model.FreezeQuery(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		wire := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "payload", Type: typ}}}, Rows: test.rows}
		batch, err := model.FreezeBatch(ctx, wire)
		if err != nil {
			t.Fatal(err)
		}
		want := &pb.Batch{Schema: wire.Schema, Rows: test.wantRows}
		if test.constant {
			want.Schema = &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "payload", Type: marker.Type}}}
		}
		if test.mixed != nil {
			want = want.CloneVT()
			want.Schema.Columns = append(want.Schema.Columns, &pb.ResultColumn{Label: "marker", Type: test.mixed.Type})
			for _, row := range want.Rows {
				row.Values = append(row.Values, test.mixed)
			}
		}
		a := duckdb.RowsProject{Database: db, Compiler: c, Rows: compile.RowsArgs{Table: tab.Immutable(), Plan: plan, Batch: batch}, Bytes: 4096}
		for _, window := range []bool{false, true} {
			var got model.Batch
			if window {
				got, err = duckdb.ProjectWindow(ctx, a, 0, max(1, len(test.rows)))
			} else {
				got, err = duckdb.ProjectRows(ctx, a)
			}
			if test.wantErr || (test.order || test.distinct || test.page || test.zero || q.Filter != nil) && window {
				if got.Wire() != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION {
					t.Fatal(test.name, window, err)
				}
			} else if err != nil || !proto.Equal(got.Wire(), want) {
				t.Fatal(test.name, window, got.Wire(), err)
			}
		}
	}
}

// checkFieldComparisons checks ordering, three-valued filters and projections, comparisons of grouping keys and filtered extrema.
// It checks DISTINCT pagination by the comparison itself and refuses incompatible declarations even on empty input.
func checkFieldComparisons(t *testing.T, db *sqldb.DB, c *compile.Compiler, tab model.Table, query *pb.QueryPlan, cells []*pb.Scalar) {
	t.Helper()
	ctx := t.Context()
	q := query.CloneVT()
	left := q.Select[0].Expression
	right := &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 8}}}}
	lo, hi := cells[0], cells[len(cells)-1]
	missing := &pb.Scalar{Type: lo.Type, Value: &pb.Scalar_Null{Null: &pb.Null{}}}
	s := tab.Schema.Wire()
	s.Fields = append(s.Fields, &pb.Field{Id: 8, Name: "other", Type: lo.Type})
	var err error
	tab.Schema, err = model.FreezeSchema(ctx, s)
	if err != nil {
		t.Fatal(err)
	}
	columns := []*pb.ResultColumn{{Label: "payload", Type: lo.Type}, {Label: "other", Type: lo.Type}}
	var rows []*pb.Row
	for _, pair := range [][]*pb.Scalar{{lo, hi}, {hi, lo}, {hi, hi}, {missing, lo}, {missing, missing}} {
		rows = append(rows, &pb.Row{Values: pair})
	}
	batch, err := model.FreezeBatch(ctx, &pb.Batch{Schema: &pb.ResultSchema{Columns: columns}, Rows: rows})
	if err != nil {
		t.Fatal(err)
	}
	call := func(fn pb.Function, args ...*pb.Expression) *pb.Expression {
		return &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: fn, Arguments: args}}}
	}
	less := call(pb.Function_FUNCTION_LESS, left, right)
	equal := call(pb.Function_FUNCTION_IS_NOT_DISTINCT_FROM, left, right)
	lit := func(v *pb.Scalar) *pb.Expression { return &pb.Expression{Node: &pb.Expression_Literal{Literal: v}} }
	boolean := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN}}
	unknown := lit(&pb.Scalar{Type: boolean, Value: &pb.Scalar_Null{Null: &pb.Null{}}})
	no := lit(&pb.Scalar{Type: boolean, Value: &pb.Scalar_Boolean{Boolean: false}})
	for _, test := range []struct {
		name    string
		pred    *pb.Expression
		want    []*pb.Scalar
		grouped bool
	}{
		{"Success: less excludes equal and unknown", less, []*pb.Scalar{lo}, false},
		{"Success: IS UNKNOWN selects only unknown comparisons", call(pb.Function_FUNCTION_IS_NOT_DISTINCT_FROM, less, unknown), []*pb.Scalar{missing, missing}, false},
		{"Success: IS NOT FALSE selects true and unknown", call(pb.Function_FUNCTION_IS_DISTINCT_FROM, less, no), []*pb.Scalar{lo, missing, missing}, false},
		{"Success: greater includes the reversed pair", call(pb.Function_FUNCTION_GREATER, left, right), []*pb.Scalar{hi}, false},
		{"Success: null-safe equality includes two NULLs", equal, []*pb.Scalar{hi, missing}, false},
		{"Success: field below exact typed upper bound", call(pb.Function_FUNCTION_LESS, left, lit(hi)), []*pb.Scalar{lo}, false},
		{"Success: typed lower bound on left", call(pb.Function_FUNCTION_LESS, lit(lo), left), []*pb.Scalar{hi, hi}, false},
		{"Success: null-safe typed NULL matches both NULL fields", call(pb.Function_FUNCTION_IS_NOT_DISTINCT_FROM, left, lit(missing)), []*pb.Scalar{missing, missing}, false},
		{"Success: typed literal HAVING checks the grouping field", call(pb.Function_FUNCTION_GREATER, lit(hi), left), []*pb.Scalar{lo}, true},
		{"Success: OR retains an unknown comparison when the other operand is true",
			call(pb.Function_FUNCTION_OR, less, call(pb.Function_FUNCTION_IS_NULL, right)), []*pb.Scalar{lo, missing}, false},
		{"Success: HAVING excludes equal and unknown keys", less, []*pb.Scalar{lo}, true},
		{"Success: HAVING retains equal and paired NULL keys", equal, []*pb.Scalar{hi, missing}, true},
	} {
		q.Filter = test.pred
		q.GroupBy, q.Having = nil, nil
		if test.grouped {
			q.GroupBy, q.Having, q.Filter = []*pb.Expression{left, right}, q.Filter, nil
		}
		q.OrderBy = []*pb.Ordering{{Expression: left, Direction: pb.Direction_DIRECTION_ASCENDING, Nulls: pb.NullOrder_NULL_ORDER_LAST}}
		plan, err := model.FreezeQuery(ctx, q)
		if err != nil {
			t.Fatal(test.name, err)
		}
		got, err := duckdb.ProjectRows(ctx, duckdb.RowsProject{Database: db, Compiler: c, Rows: compile.RowsArgs{
			Table: tab.Immutable(), Batch: batch, Plan: plan}, Bytes: 4096})
		want := &pb.Batch{Schema: &pb.ResultSchema{Columns: columns[:1]}}
		for _, v := range test.want {
			want.Rows = append(want.Rows, &pb.Row{Values: []*pb.Scalar{v}})
		}
		if err != nil || !proto.Equal(got.Wire(), want) {
			t.Fatal(test.name, got.Wire(), err)
		}
	}
	q.OrderBy, q.GroupBy, q.Having = nil, nil, nil
	q.Filter = equal
	q.Select[0].Expression = less
	projected, err := model.FreezeQuery(ctx, q)
	if err != nil {
		t.Fatal(err)
	}
	result, err := duckdb.ProjectRows(ctx, duckdb.RowsProject{Database: db, Compiler: c, Rows: compile.RowsArgs{
		Table: tab.Immutable(), Batch: batch, Plan: projected}, Bytes: 4096})
	if err != nil {
		t.Fatal(err)
	}
	flags := result.Wire()
	if len(flags.Rows) != 2 || flags.Schema.Columns[0].Type.GetPrimitive() != pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN {
		t.Fatal("expected a nullable comparison for both matching pairs", flags)
	}
	var nulls, falses int
	for _, row := range flags.Rows {
		switch v := row.Values[0].Value.(type) {
		case *pb.Scalar_Null:
			nulls++
		case *pb.Scalar_Boolean:
			if !v.Boolean {
				falses++
			}
		}
	}
	if nulls != 1 || falses != 1 {
		t.Fatal("NULL pair must project unknown, equal nonnull pair must project false", flags)
	}
	q.OrderBy = []*pb.Ordering{{Expression: left, Direction: pb.Direction_DIRECTION_ASCENDING, Nulls: pb.NullOrder_NULL_ORDER_FIRST}}
	q.Offset, q.Limit = 1, new(uint64(1))
	projected, err = model.FreezeQuery(ctx, q)
	if err != nil {
		t.Fatal(err)
	}
	ordered := duckdb.RowsProject{Database: db, Compiler: c, Rows: compile.RowsArgs{Table: tab.Immutable(), Batch: batch, Plan: projected}, Bytes: 4096}
	result, err = duckdb.ProjectRows(ctx, ordered)
	wantFalse := &pb.Batch{Schema: flags.Schema, Rows: []*pb.Row{{Values: []*pb.Scalar{{Type: flags.Schema.Columns[0].Type, Value: &pb.Scalar_Boolean{Boolean: false}}}}}}
	if err != nil || !proto.Equal(result.Wire(), wantFalse) {
		t.Fatal("OFFSET must skip the NULL pair and project false for the equal nonnull pair", result.Wire(), err)
	}
	if got, err := duckdb.ProjectWindow(ctx, ordered, 0, 1); err == nil || got.Wire() != nil {
		t.Fatal("window applied whole-table ordering to a local comparison", got.Wire(), err)
	}
	distinct := q.CloneVT()
	distinct.Filter, distinct.Distinct = nil, true
	distinct.OrderBy[0].Expression = less.CloneVT()
	ordered.Rows.Plan, err = model.FreezeQuery(ctx, distinct)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := duckdb.ProjectRows(ctx, ordered); err != nil || !proto.Equal(got.Wire(), wantFalse) {
		t.Fatal("DISTINCT comparison page must skip unknown and return false before true", got.Wire(), err)
	}
	q.OrderBy, q.Offset, q.Limit = nil, 0, nil
	q.Filter = nil
	q.Select[0].Expression = call(pb.Function_FUNCTION_NOT, less)
	projected, err = model.FreezeQuery(ctx, q)
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		offset, count int
		want          []string
	}{
		{0, 2, []string{"false", "true"}},
		{2, 3, []string{"true", "NULL", "NULL"}},
	} {
		got, err := duckdb.ProjectWindow(ctx, duckdb.RowsProject{Database: db, Compiler: c, Rows: compile.RowsArgs{
			Table: tab.Immutable(), Batch: batch, Plan: projected}, Bytes: 4096}, test.offset, test.count)
		if err != nil || got.NumRows() != test.count {
			t.Fatal("row-local comparison changed window length", got.Wire(), err)
		}
		for i, row := range got.Wire().Rows {
			value := row.Values[0]
			if value.Type.GetPrimitive() != pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN ||
				(value.GetNull() != nil) != (test.want[i] == "NULL") || value.GetBoolean() != (test.want[i] == "true") {
				t.Fatal("wrong nullable Boolean at row", test.offset+i, value)
			}
		}
	}
	q.Select[0].Expression = &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_MIN, Arguments: []*pb.Expression{left}}}}
	for _, test := range []struct {
		name string
		rhs  *pb.Expression
		want *pb.Scalar
	}{
		{"Success: minimum after field comparison", right, lo},
		{"Success: typed NULL minimum after eliminating all rows", left, missing},
	} {
		q.Filter = &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_LESS, Arguments: []*pb.Expression{left, test.rhs}}}}
		plan, err := model.FreezeQuery(ctx, q)
		if err != nil {
			t.Fatal(test.name, err)
		}
		got, err := duckdb.ProjectRows(ctx, duckdb.RowsProject{Database: db, Compiler: c, Rows: compile.RowsArgs{
			Table: tab.Immutable(), Batch: batch, Plan: plan}, Bytes: 4096})
		want := &pb.Batch{Schema: &pb.ResultSchema{Columns: columns[:1]}, Rows: []*pb.Row{{Values: []*pb.Scalar{test.want}}}}
		if err != nil || !proto.Equal(got.Wire(), want) {
			t.Fatal(test.name, got.Wire(), err)
		}
	}
	q.Select[0].Expression = left
	other := lo.Type.CloneVT()
	if d := other.GetDecimal(); d != nil {
		d.Scale--
	} else {
		other.Kind = &pb.DataType_FixedBytes{FixedBytes: other.GetFixedBytes() + 1}
	}
	s.Fields[1].Type, columns[1].Type = other, other
	tab.Schema, err = model.FreezeSchema(ctx, s)
	if err != nil {
		t.Fatal(err)
	}
	batch, err = model.FreezeBatch(ctx, &pb.Batch{Schema: &pb.ResultSchema{Columns: columns}})
	if err != nil {
		t.Fatal(err)
	}
	for _, rhs := range []*pb.Expression{right, lit(&pb.Scalar{Type: other, Value: &pb.Scalar_Null{Null: &pb.Null{}}})} {
		q.Filter = call(pb.Function_FUNCTION_EQUAL, left, rhs)
		plan, err := model.FreezeQuery(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		got, err := duckdb.ProjectRows(ctx, duckdb.RowsProject{Database: db, Compiler: c, Rows: compile.RowsArgs{
			Table: tab.Immutable(), Batch: batch, Plan: plan}, Bytes: 4096})
		if got.Wire() != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
			t.Fatal("incompatible field or literal comparison must not return an empty success", got.Wire(), err)
		}
	}
}

// checkDirectNullRules executes stored presence checks on complete typed rows, including their single NULL.
func checkDirectNullRules(t *testing.T, input duckdb.CheckInput, col *pb.Expression, rows []*pb.Row) {
	t.Helper()
	ctx := t.Context()
	tab := input.Table.Mutable()
	schema := &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "payload", Type: rows[0].Values[0].Type}}}
	batch, err := model.FreezeBatch(ctx, &pb.Batch{Schema: schema, Rows: rows})
	if err != nil {
		t.Fatal(err)
	}
	input.Batch = batch
	for _, test := range []struct {
		fn   pb.Function
		want int64
	}{{pb.Function_FUNCTION_IS_NULL, int64(len(rows) - 1)}, {pb.Function_FUNCTION_IS_NOT_NULL, 1}} {
		pred := &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: test.fn, Arguments: []*pb.Expression{col}}}}
		r, err := model.FreezeConstraint(ctx, &pb.Constraint{Id: "00000000-0000-4000-8000-000000000009", Name: "presence",
			Definition: &pb.Constraint_Check{Check: &pb.CheckConstraint{Predicate: pred}}})
		if err != nil {
			t.Fatal(err)
		}
		tab.Constraints = []model.Constraint{r}
		input.Table, input.Key = tab.Immutable(), model.NewConstraintKey(tab.ID, r.ID())
		if n, err := duckdb.CountCheck(ctx, input); err != nil || n != test.want {
			t.Fatalf("%s: count %d, want %d: %v", test.fn, n, test.want, err)
		}
	}
}

// checkDirectGroups checks ordering by keys, null tests, aggregates and an extremum comparison, including its NULL group.
func checkDirectGroups(t *testing.T, a duckdb.RowsProject, query *pb.QueryPlan, rows, keys []*pb.Row) {
	t.Helper()
	q := query.CloneVT()
	col := q.Select[0].Expression
	q.GroupBy = []*pb.Expression{col}
	keyOrder := &pb.Ordering{Expression: col, Direction: pb.Direction_DIRECTION_ASCENDING, Nulls: pb.NullOrder_NULL_ORDER_FIRST}
	for _, spec := range []struct {
		label    string
		distinct bool
		args     []*pb.Expression
	}{{"rows", false, nil}, {"set", false, []*pb.Expression{col}}, {"different", true, []*pb.Expression{col}}} {
		call := &pb.Call{Function: pb.Function_FUNCTION_COUNT, Arguments: spec.args, Distinct: spec.distinct}
		q.Select = append(q.Select, &pb.Projection{Label: spec.label, Expression: &pb.Expression{Node: &pb.Expression_Call{Call: call}}})
	}
	for _, fn := range []pb.Function{pb.Function_FUNCTION_MIN, pb.Function_FUNCTION_MAX} {
		call := &pb.Call{Function: fn, Arguments: []*pb.Expression{col}}
		q.Select = append(q.Select, &pb.Projection{Label: fn.String(), Expression: &pb.Expression{Node: &pb.Expression_Call{Call: call}}})
	}
	marker := rows[0].Values[0]
	q.Select = append(q.Select, &pb.Projection{Label: "marker", Expression: &pb.Expression{Node: &pb.Expression_Literal{Literal: marker}}})
	present := &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_IS_NOT_NULL, Arguments: []*pb.Expression{col}}}}
	q.Select = append(q.Select, &pb.Projection{Label: "present", Expression: present})
	minimumPresent := present.CloneVT()
	minimumPresent.GetCall().Arguments[0] = q.Select[4].Expression
	q.Select = append(q.Select, &pb.Projection{Label: "minimum_present", Expression: minimumPresent})
	compared := &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_LESS_EQUAL,
		Arguments: []*pb.Expression{q.Select[4].Expression, col}}}}
	q.Select = append(q.Select, &pb.Projection{Label: "minimum_at_most_key", Expression: compared})
	ctx := t.Context()
	schema := &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "payload", Type: rows[0].Values[0].Type}}}
	descending := slices.Clone(keys)
	slices.Reverse(descending)
	for _, test := range []struct {
		name        string
		input, want []*pb.Row
		filter      pb.Function
		postGroup   bool
		filterArg   *pb.Expression
		orderBy     *pb.Expression
		distinct    bool
	}{
		{name: "Success: empty input has no groups"},
		{name: "Success: all groups", input: rows, want: keys},
		{name: "Success: DISTINCT orders by the projected minimum null test", input: rows, distinct: true,
			want: append(keys[1:len(keys):len(keys)], keys[0]), orderBy: minimumPresent},
		{name: "Success: order by group key presence then exact value", input: rows,
			want: append(keys[1:len(keys):len(keys)], keys[0]), orderBy: present},
		{name: "Success: order by minimum compared with grouping key", input: rows,
			want: append(keys[1:len(keys):len(keys)], keys[0]), orderBy: compared},
		{name: "Success: order groups by distinct nonnull count then exact key", input: rows,
			want: append(keys[1:len(keys):len(keys)], keys[0]), orderBy: q.Select[3].Expression},
		{name: "Success: order groups by descending maximum with NULL last", input: rows,
			want: descending, orderBy: q.Select[5].Expression},
		{name: "Success: only NULL group", input: rows, want: keys[:1], filter: pb.Function_FUNCTION_IS_NULL},
		{name: "Success: only non-NULL groups", input: rows, want: keys[1:], filter: pb.Function_FUNCTION_IS_NOT_NULL},
		{name: "Success: filtered empty input has no aggregate row", input: keys[:1], filter: pb.Function_FUNCTION_IS_NOT_NULL},
		{name: "Success: HAVING retains only non-NULL groups", input: rows, want: keys[1:], filter: pb.Function_FUNCTION_IS_NOT_NULL, postGroup: true},
		{name: "Success: HAVING retains only group with a NULL minimum", input: rows, want: keys[:1],
			filter: pb.Function_FUNCTION_IS_NULL, postGroup: true, filterArg: q.Select[4].Expression},
	} {
		q.Filter, q.Having = nil, nil
		q.Distinct = test.distinct
		q.OrderBy = []*pb.Ordering{keyOrder}
		if test.orderBy != nil {
			q.OrderBy = []*pb.Ordering{{Expression: test.orderBy, Direction: pb.Direction_DIRECTION_DESCENDING,
				Nulls: pb.NullOrder_NULL_ORDER_LAST}, keyOrder}
		}
		if test.filter != pb.Function_FUNCTION_UNSPECIFIED {
			arg := test.filterArg
			if arg == nil {
				arg = col
			}
			testExpr := &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: test.filter, Arguments: []*pb.Expression{arg}}}}
			if test.postGroup {
				q.Having = testExpr
			} else {
				q.Filter = testExpr
			}
		}
		plan, err := model.FreezeQuery(ctx, q)
		if err != nil {
			t.Fatal(test.name, err)
		}
		a.Rows.Plan = plan
		a.Rows.Batch, err = model.FreezeBatch(ctx, &pb.Batch{Schema: schema, Rows: test.input})
		if err != nil {
			t.Fatal(err)
		}
		got, err := duckdb.ProjectRows(ctx, a)
		if err != nil {
			t.Fatal("group by exact key", err)
		}
		if test.distinct {
			unprojected := q.CloneVT()
			unprojected.OrderBy[0].Expression.GetCall().Function = pb.Function_FUNCTION_IS_NULL
			invalid := a
			invalid.Rows.Plan, err = model.FreezeQuery(ctx, unprojected)
			if err != nil {
				t.Fatal(test.name, err)
			}
			if result, err := duckdb.ProjectRows(ctx, invalid); result.Wire() != nil ||
				errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION {
				t.Fatalf("%s: DISTINCT accepted a different null test: %v", test.name, err)
			}
		}
		out := got.Wire()
		if len(out.Rows) != len(test.want) {
			t.Fatalf("%s: got %d groups, want %d", test.name, len(out.Rows), len(test.want))
		}
		for i, key := range test.want {
			var count int64
			for _, row := range test.input {
				if proto.Equal(row, key) {
					count++
				}
			}
			v := out.Rows[i].Values
			nonNull, distinct := int64(0), int64(0)
			if key.Values[0].GetNull() == nil {
				nonNull, distinct = count, 1
			}
			if len(v) != 10 || v[9].GetType().GetPrimitive() != pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN ||
				(v[9].GetNull() != nil) != (nonNull == 0) || v[9].GetBoolean() != (nonNull != 0) ||
				!proto.Equal(v[6], marker) || v[7].GetNull() != nil || v[7].GetBoolean() != (nonNull != 0) ||
				!proto.Equal(v[7], v[8]) ||
				!proto.Equal(v[0], key.Values[0]) || v[1].GetInteger() != count ||
				v[2].GetInteger() != nonNull || v[3].GetInteger() != distinct || !proto.Equal(v[4], v[0]) || !proto.Equal(v[5], v[0]) {
				t.Fatal("incorrect grouped result", v, key, count)
			}
		}
	}
}

// checkDirectAggregates compares field and literal counts and extrema over values, all NULLs and empty input. HAVING can remove
// the single global row by testing an extremum or comparing counts, as can LIMIT or OFFSET, even though
// filtering every input row alone cannot. Comparing the two extrema preserves NULL and may be the only group
// expression in a projection or in the ordering of a marker-only result. SELECT DISTINCT preserves aggregate
// input multiplicities and requires its ordering aggregate to appear in the projection.
func checkDirectAggregates(t *testing.T, a duckdb.RowsProject, query *pb.QueryPlan, rows []*pb.Row, sorted []*pb.Scalar) {
	t.Helper()
	q := query.CloneVT()
	col, typ := q.Select[0].Expression, rows[0].Values[0].Type
	constant := &pb.Expression{Node: &pb.Expression_Literal{Literal: &pb.Scalar{
		Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN}}, Value: &pb.Scalar_Boolean{Boolean: false},
	}}}
	q.Select = nil
	exact := &pb.Expression{Node: &pb.Expression_Literal{Literal: sorted[0]}}
	for _, spec := range []struct {
		label    string
		distinct bool
		args     []*pb.Expression
	}{{"rows", false, nil}, {"set", false, []*pb.Expression{col}}, {"different", true, []*pb.Expression{col}}, {"constant", true, []*pb.Expression{exact}}} {
		call := &pb.Call{Function: pb.Function_FUNCTION_COUNT, Arguments: spec.args, Distinct: spec.distinct}
		q.Select = append(q.Select, &pb.Projection{Label: spec.label, Expression: &pb.Expression{Node: &pb.Expression_Call{Call: call}}})
	}
	for _, fn := range []pb.Function{pb.Function_FUNCTION_MIN, pb.Function_FUNCTION_MAX} {
		call := &pb.Call{Function: fn, Arguments: []*pb.Expression{col}, Distinct: fn == pb.Function_FUNCTION_MAX}
		q.Select = append(q.Select, &pb.Projection{Label: fn.String(), Expression: &pb.Expression{Node: &pb.Expression_Call{Call: call}}})
	}
	q.Select = append(q.Select, &pb.Projection{Label: "marker", Expression: constant})
	missing := &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_IS_NULL,
		Arguments: []*pb.Expression{q.Select[4].Expression}}}}
	q.Select = append(q.Select, &pb.Projection{Label: "missing", Expression: missing})
	q.Select = append(q.Select, &pb.Projection{Label: "least_constant", Expression: &pb.Expression{Node: &pb.Expression_Call{
		Call: &pb.Call{Function: pb.Function_FUNCTION_MIN, Distinct: true, Arguments: []*pb.Expression{exact}},
	}}})
	spread := &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_LESS,
		Arguments: []*pb.Expression{q.Select[4].Expression, q.Select[5].Expression}}}}
	nullLiteral := &pb.Expression{Node: &pb.Expression_Literal{Literal: rows[len(rows)-1].Values[0]}}
	isNull := func(arg *pb.Expression) *pb.Expression {
		return &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_IS_NULL, Arguments: []*pb.Expression{arg}}}}
	}
	ctx := t.Context()
	for _, test := range []struct {
		name           string
		rows           []*pb.Row
		want           [4]int64
		filter, having pb.Function
		limit          *uint64
		offset         uint64
		emptyResult    bool
		compareCounts  bool
		markerOnly     bool
		compareExtrema bool
		distinct       bool
		wantErr        bool
		literalHaving  *pb.Expression
	}{
		{name: "Success: NULL and duplicates differ across counts", rows: rows, want: [4]int64{int64(len(rows)), int64(len(rows) - 1), int64(len(sorted)), 1}},
		{name: "Success: all NULL", rows: rows[len(rows)-1:], want: [4]int64{1, 0, 0, 1}},
		{name: "Success: empty input still has one global group"},
		{name: "Success: constant HAVING alone forms one group over empty input", markerOnly: true,
			literalHaving: &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_NOT, Arguments: []*pb.Expression{constant}}}}},
		{name: "Success: constant false removes global group over nonempty input", rows: rows, literalHaving: constant, emptyResult: true},
		{name: "Success: HAVING typed NULL IS NULL keeps the empty-input group", markerOnly: true, literalHaving: isNull(nullLiteral)},
		{name: "Success: HAVING nonnull literal IS NULL drops the group", markerOnly: true, rows: rows, literalHaving: isNull(exact), emptyResult: true},
		{name: "Success: count just the NULL rows", rows: rows, want: [4]int64{1, 0, 0, 1}, filter: pb.Function_FUNCTION_IS_NULL},
		{name: "Success: extrema ignore filtered NULL rows", rows: rows, want: [4]int64{int64(len(rows) - 1), int64(len(rows) - 1), int64(len(sorted)), 1}, filter: pb.Function_FUNCTION_IS_NOT_NULL},
		{name: "Success: filter removes all rows but not the aggregate group", rows: rows[len(rows)-1:], filter: pb.Function_FUNCTION_IS_NOT_NULL},
		{name: "Success: HAVING retains empty input's NULL minimum", having: pb.Function_FUNCTION_IS_NULL},
		{name: "Success: HAVING removes the group with a nonnull minimum", rows: rows, having: pb.Function_FUNCTION_IS_NULL, emptyResult: true},
		{name: "Success: zero limit drops the global row", rows: rows, limit: new(uint64), emptyResult: true},
		{name: "Success: offset skips the surviving empty-input group", having: pb.Function_FUNCTION_IS_NULL, offset: 1, emptyResult: true},
		{name: "Success: count comparison retains mixed input with a NULL", rows: rows, compareCounts: true,
			want: [4]int64{int64(len(rows)), int64(len(rows) - 1), int64(len(sorted)), 1}},
		{name: "Success: both counts are zero on empty input", compareCounts: true, emptyResult: true},
		{name: "Success: unprojected minimum filters the one marker on empty input", markerOnly: true, having: pb.Function_FUNCTION_IS_NULL},
		{name: "Success: unprojected minimum suppresses the marker on nonempty input", markerOnly: true, rows: rows,
			having: pb.Function_FUNCTION_IS_NULL, emptyResult: true},
		{name: "Success: unprojected ordering maximum forms one group over duplicate inputs", markerOnly: true, rows: rows},
		{name: "Success: distinct extrema compare true", rows: rows, compareExtrema: true, want: [4]int64{2: int64(len(sorted))}},
		{name: "Success: equal extrema compare false", rows: rows[:1], compareExtrema: true, want: [4]int64{2: 1}},
		{name: "Success: empty input extrema compare unknown", compareExtrema: true},
		{name: "Success: only the ordering compares extrema", rows: rows, compareExtrema: true, markerOnly: true},
		{name: "Success: DISTINCT keeps duplicates in the aggregate input", rows: rows, distinct: true,
			want: [4]int64{int64(len(rows)), int64(len(rows) - 1), int64(len(sorted)), 1}},
		{name: "Success: DISTINCT keeps the empty input aggregate row", distinct: true},
		{name: "Error: DISTINCT cannot order a literal by a hidden maximum", rows: rows, distinct: true, markerOnly: true, wantErr: true},
	} {
		q.Limit, q.Offset = test.limit, test.offset
		q.Having = test.literalHaving
		if test.having != 0 {
			q.Having = &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: test.having, Arguments: []*pb.Expression{q.Select[4].Expression}}}}
		}
		if test.compareCounts {
			q.Having = &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_GREATER,
				Arguments: []*pb.Expression{q.Select[0].Expression, q.Select[1].Expression}}}}
		}
		q.Filter = nil
		if test.filter != 0 {
			q.Filter = &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: test.filter, Arguments: []*pb.Expression{col}}}}
		}
		selected := q
		if test.markerOnly {
			selected = q.CloneVT()
			selected.Select = selected.Select[6:7]
			if q.Having == nil {
				order := q.Select[5].Expression
				if test.compareExtrema {
					order = spread
				}
				selected.OrderBy = []*pb.Ordering{{Expression: order,
					Direction: pb.Direction_DIRECTION_ASCENDING, Nulls: pb.NullOrder_NULL_ORDER_LAST}}
			}
		} else if test.compareExtrema {
			selected = q.CloneVT()
			selected.Select = []*pb.Projection{{Label: "spread", Expression: spread}}
		}
		if test.distinct {
			selected = selected.CloneVT()
			selected.Distinct = true
			if !test.markerOnly {
				selected.OrderBy = []*pb.Ordering{{Expression: selected.Select[4].Expression,
					Direction: pb.Direction_DIRECTION_ASCENDING, Nulls: pb.NullOrder_NULL_ORDER_FIRST}}
			}
		}
		plan, err := model.FreezeQuery(ctx, selected)
		if err != nil {
			t.Fatal(test.name, err)
		}
		a.Rows.Plan = plan
		wire := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "payload", Type: typ}}}, Rows: test.rows}
		a.Rows.Batch, err = model.FreezeBatch(ctx, wire)
		if err != nil {
			t.Fatal(test.name, err)
		}
		got, err := duckdb.ProjectRows(ctx, a)
		if test.wantErr {
			if got.Wire() != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION {
				t.Fatal(test.name, got.Wire(), err)
			}
			continue
		}
		if test.emptyResult {
			if err != nil || got.Wire().GetSchema() == nil || got.NumRows() != 0 {
				t.Fatal(test.name, got.Wire(), err)
			}
			continue
		}
		if err != nil || got.NumRows() != 1 {
			t.Fatal(test.name, got.Wire(), err)
		}
		values := got.Wire().Rows[0].Values
		if test.markerOnly {
			if len(values) != 1 || !proto.Equal(values[0], constant.GetLiteral()) {
				t.Fatal(test.name, values)
			}
			continue
		}
		if test.compareExtrema {
			if len(values) != 1 || values[0].GetType().GetPrimitive() != pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN ||
				(values[0].GetNull() != nil) != (test.want[2] == 0) || values[0].GetBoolean() != (test.want[2] > 1) {
				t.Fatal(test.name, values)
			}
			continue
		}
		wantConstant := exact.GetLiteral()
		if test.want[0] == 0 {
			wantConstant = rows[len(rows)-1].Values[0]
		}
		if len(values) != len(test.want)+5 || !proto.Equal(values[8], wantConstant) || !proto.Equal(values[6], constant.GetLiteral()) ||
			values[7].GetNull() != nil || values[7].GetBoolean() != (test.want[1] == 0) {
			t.Fatal(test.name, values)
		}
		for i, v := range values[:len(test.want)] {
			n, ok := v.Value.(*pb.Scalar_Integer)
			if !ok || v.Type.GetPrimitive() != pb.PrimitiveType_PRIMITIVE_TYPE_INT64 || n.Integer != test.want[i] {
				t.Fatal(test.name, i, v)
			}
		}
		lo, hi := rows[len(rows)-1].Values[0], rows[len(rows)-1].Values[0]
		if test.want[1] != 0 {
			lo, hi = sorted[0], sorted[len(sorted)-1]
		}
		extrema := values[len(test.want):]
		if !proto.Equal(extrema[0], lo) || !proto.Equal(extrema[1], hi) {
			t.Fatal(test.name, "unexpected extrema", extrema, lo, hi)
		}
		if partial, err := duckdb.ProjectWindow(ctx, a, 0, max(1, len(test.rows))); partial.Wire() != nil ||
			errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION {
			t.Fatal(test.name, "windowed global count", partial.Wire(), err)
		}
	}
	invalid := query.CloneVT()
	comparison := spread.CloneVT()
	comparison.GetCall().Arguments[1] = col
	invalid.Select = []*pb.Projection{{Expression: comparison}}
	plan, err := model.FreezeQuery(ctx, invalid)
	if err != nil {
		t.Fatal(err)
	}
	a.Rows.Plan = plan
	if got, err := duckdb.ProjectRows(ctx, a); got.Wire() != nil ||
		errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION {
		t.Fatal("global minimum compared with ungrouped field", got.Wire(), err)
	}
}

// TestMaterializedBinary compares a stable-ID BLOB column with a bound literal on a real DuckDB connection.
// Empty bytes and a typed NULL select different rows; duplicate arbitrary byte strings retain multiplicity.
func TestMaterializedBinary(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := openMemory(t)
	c, err := compile.New(ctx, compile.Limits{Depth: 8, Nodes: 32})
	if err != nil {
		t.Fatal(err)
	}
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BINARY}}
	sc, err := model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{{Id: 7, Name: "payload", Type: typ}}})
	if err != nil {
		t.Fatal(err)
	}
	tab := model.Table{Name: model.NewTableName("fixture", "t"), ID: model.TableID{1}, Metadata: model.ObjectRef{Location: "fixture"}, Schema: sc}
	col := &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 7}}}}
	payload := &pb.Scalar{Type: typ, Value: &pb.Scalar_Binary{Binary: []byte{0xff, 0, 0x80}}}
	checkBinaryExtrema(t, duckdb.RowsProject{Database: db, Compiler: c, Bytes: 4096,
		Rows: compile.RowsArgs{Table: tab.Immutable()}}, col, typ)
	empty := &pb.Scalar{Type: typ, Value: &pb.Scalar_Binary{}}
	null := &pb.Scalar{Type: typ, Value: &pb.Scalar_Null{Null: &pb.Null{}}}
	b := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "payload", Type: typ}}}}
	for _, v := range []*pb.Scalar{null, payload, empty, payload} {
		b.Rows = append(b.Rows, &pb.Row{Values: []*pb.Scalar{v}})
	}
	batch, err := model.FreezeBatch(ctx, b)
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name string
		v    *pb.Scalar
		rows int
	}{
		{"Success: duplicate byte strings", payload, 2},
		{"Success: empty is not NULL", empty, 1},
		{"Success: null-safe match", null, 1},
	} {
		lit := &pb.Expression{Node: &pb.Expression_Literal{Literal: test.v}}
		call := &pb.Call{Function: pb.Function_FUNCTION_IS_NOT_DISTINCT_FROM, Arguments: []*pb.Expression{col, lit}}
		q, err := model.FreezeQuery(ctx, &pb.QueryPlan{From: &pb.Relation{Source: &pb.Relation_Table{Table: &pb.Scan{
			Table: &pb.TableIdentifier{Namespace: "fixture", Name: "t"}}}}, Filter: &pb.Expression{Node: &pb.Expression_Call{Call: call}},
			Select: []*pb.Projection{{Label: "out", Expression: col}}})
		if err != nil {
			t.Fatal(test.name, err)
		}
		got, err := duckdb.ProjectRows(ctx, duckdb.RowsProject{Database: db, Compiler: c, Bytes: 4096,
			Rows: compile.RowsArgs{Table: tab.Immutable(), Batch: batch, Plan: q}})
		if err != nil || got.NumRows() != test.rows {
			t.Fatal(test.name, got.Wire(), err)
		}
		for _, row := range got.Wire().Rows {
			if len(row.Values) != 1 || !proto.Equal(row.Values[0], test.v) {
				t.Fatal(test.name, row)
			}
		}
	}
}

// checkBinaryExtrema checks native typed MIN/MAX against the pinned bytea extrema and the empty cases.
func checkBinaryExtrema(t *testing.T, a duckdb.RowsProject, col *pb.Expression, typ *pb.DataType) {
	t.Helper()
	call := func(fn pb.Function) *pb.Expression {
		return &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: fn, Arguments: []*pb.Expression{col}}}}
	}
	q := &pb.QueryPlan{From: &pb.Relation{Source: &pb.Relation_Table{Table: &pb.Scan{Table: &pb.TableIdentifier{Namespace: "fixture", Name: "t"}}}},
		Select: []*pb.Projection{{Label: "min", Expression: call(pb.Function_FUNCTION_MIN)}, {Label: "max", Expression: call(pb.Function_FUNCTION_MAX)}}}
	plan, err := model.FreezeQuery(t.Context(), q)
	if err != nil {
		t.Fatal(err)
	}
	a.Rows.Plan = plan
	val := func(b []byte) *pb.Scalar {
		if b == nil {
			return &pb.Scalar{Type: typ, Value: &pb.Scalar_Null{Null: &pb.Null{}}}
		}
		return &pb.Scalar{Type: typ, Value: &pb.Scalar_Binary{Binary: b}}
	}
	for _, test := range []struct {
		name     string
		rows     [][]byte
		min, max []byte
	}{
		{"Success: PostgreSQL binary extrema", [][]byte{{0xff}, {0xaa}, {0xff, 0xff}, {0xaa, 0xaa}}, []byte{0xaa}, []byte{0xff, 0xff}},
		{"Success: empty bytes sort before nonempty, NULL ignored", [][]byte{nil, {0}, {}}, []byte{}, []byte{0}},
		{"Success: empty input yields typed NULLs", nil, nil, nil},
	} {
		b := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "payload", Type: typ}}}}
		for _, raw := range test.rows {
			b.Rows = append(b.Rows, &pb.Row{Values: []*pb.Scalar{val(raw)}})
		}
		a.Rows.Batch, err = model.FreezeBatch(t.Context(), b)
		if err != nil {
			t.Fatal(test.name, err)
		}
		got, err := duckdb.ProjectRows(t.Context(), a)
		if err != nil || got.NumRows() != 1 {
			t.Fatal(test.name, err)
		}
		out := got.Wire().Rows[0].Values
		if len(out) != 2 || !proto.Equal(out[0], val(test.min)) || !proto.Equal(out[1], val(test.max)) {
			t.Fatal(test.name, out)
		}
	}
}

// checkStringKeys distinguishes duplicate elimination from native case folding, retaining one NULL key
// for SELECT DISTINCT and GROUP BY and excluding NULL from COUNT(DISTINCT field) and binary string extrema.
func checkStringKeys(t *testing.T, a duckdb.RowsProject) {
	t.Helper()
	tests := []struct{ name, mode string }{
		{"Success: binary DISTINCT rows", "distinct"},
		{"Success: binary grouping keys", "group"},
		{"Success: binary distinct aggregate", "count"},
		{"Success: case-distinct minimum and maximum", "extrema"},
	}
	for _, test := range tests {
		q := a.Rows.Plan.Wire()
		field := q.Select[0].Expression
		q.Select, q.OrderBy = q.Select[:1], q.OrderBy[:1]
		q.OrderBy[0].Nulls = pb.NullOrder_NULL_ORDER_LAST
		count := &pb.Call{Function: pb.Function_FUNCTION_COUNT}
		agg := &pb.Projection{Label: "n", Expression: &pb.Expression{Node: &pb.Expression_Call{Call: count}}}
		switch test.mode {
		case "distinct":
			q.Distinct = true
		case "group":
			q.GroupBy = []*pb.Expression{field}
			q.Select = append(q.Select, agg)
		case "count":
			count.Distinct, count.Arguments = true, []*pb.Expression{field}
			q.Select, q.OrderBy = []*pb.Projection{agg}, nil
		case "extrema":
			q.Select, q.OrderBy = nil, nil
			for _, f := range []pb.Function{pb.Function_FUNCTION_MIN, pb.Function_FUNCTION_MAX} {
				call := &pb.Call{Function: f, Arguments: []*pb.Expression{field}}
				q.Select = append(q.Select, &pb.Projection{Label: "v", Expression: &pb.Expression{Node: &pb.Expression_Call{Call: call}}})
			}
		}
		p := a
		var err error
		p.Rows.Plan, err = model.FreezeQuery(t.Context(), q)
		if err != nil {
			t.Fatal(err)
		}
		result, err := duckdb.ProjectRows(t.Context(), p)
		if err != nil {
			t.Fatal(test.name, err)
		}
		rows := result.Wire().Rows
		if test.mode == "extrema" {
			if len(rows) != 1 || len(rows[0].Values) != 2 || rows[0].Values[0].GetText() != "B" || rows[0].Values[1].GetText() != "b" {
				t.Fatalf("%s: got %v", test.name, rows)
			}
			continue
		}
		if test.mode == "count" {
			if len(rows) != 1 || rows[0].Values[0].GetInteger() != 2 {
				t.Fatalf("%s: got %v", test.name, rows)
			}
			continue
		}
		if len(rows) != 3 || rows[0].Values[0].GetText() != "B" || rows[1].Values[0].GetText() != "b" || rows[2].Values[0].GetNull() == nil {
			t.Fatalf("%s: got %v", test.name, rows)
		}
		if test.mode == "group" {
			for i, want := range []int64{2, 1, 2} {
				if rows[i].Values[1].GetInteger() != want {
					t.Fatalf("%s: wrong group count: %v", test.name, rows)
				}
			}
		}
	}
}

// checkProjectionWindows proves the compiler sees only requested rows: the complete two-column input exceeds its
// 4096-cell bound, but its tail projects through one statement. Scalar expressions see each window's input;
// global ordering and aggregates, including a nested aggregate in a constant's fallback, cannot restart per window.
func checkProjectionWindows(t *testing.T, a duckdb.RowsProject, schema *pb.ResultSchema, input []*pb.Row, output *pb.ResultSchema) {
	t.Helper()
	ctx := t.Context()
	rows := make([]*pb.Row, 2047, 2049)
	for i := range rows {
		rows[i] = input[0]
	}
	rows = append(rows, input[1:]...)
	var err error
	a.Rows.Batch, err = model.FreezeBatch(ctx, &pb.Batch{Schema: schema, Rows: rows})
	if err != nil {
		t.Fatal(err)
	}
	if b, err := duckdb.ProjectWindow(ctx, a, 2047, 2); b != (model.Batch{}) || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION {
		t.Fatal("an ordered plan must not silently sort only the window", err)
	}
	q := a.Rows.Plan.Wire()
	q.OrderBy = nil
	call := func(f pb.Function, args ...*pb.Expression) *pb.Expression {
		return &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: f, Arguments: args}}}
	}
	fallback := &pb.Scalar{Type: output.Columns[1].Type, Value: &pb.Scalar_Text{Text: "missing"}}
	lit := &pb.Expression{Node: &pb.Expression_Literal{Literal: fallback}}
	field := q.Select[1].Expression
	agg := q.CloneVT()
	integer := &pb.Scalar{Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}},
		Value: &pb.Scalar_Integer{Integer: 17}}
	agg.Select = []*pb.Projection{{Label: "fallback", Expression: call(pb.Function_FUNCTION_COALESCE,
		&pb.Expression{Node: &pb.Expression_Literal{Literal: integer}}, call(pb.Function_FUNCTION_COUNT, field))}}
	a.Rows.Plan, err = model.FreezeQuery(ctx, agg)
	if err != nil {
		t.Fatal(err)
	}
	control := a
	control.Rows.Batch, err = a.Rows.Batch.RowWindow(ctx, 2047, 2)
	if err != nil {
		t.Fatal(err)
	}
	if b, err := duckdb.ProjectRows(ctx, control); err != nil || b.NumRows() != 1 || b.Wire().Rows[0].Values[0].GetInteger() != 17 {
		t.Fatal("ordinary global projection did not return the constant", err)
	}
	if b, err := duckdb.ProjectWindow(ctx, a, 2047, 2); b != (model.Batch{}) || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION {
		t.Fatal("an aggregate must be refused even under a non-NULL constant's fallback", err)
	}
	q.Select = append(q.Select, &pb.Projection{Label: "fallback", Expression: call(pb.Function_FUNCTION_COALESCE, field, lit)})
	output = output.CloneVT()
	output.Columns = append(output.Columns, &pb.ResultColumn{Label: "fallback", Type: fallback.Type})
	a.Rows.Plan, err = model.FreezeQuery(ctx, q)
	if err != nil {
		t.Fatal(err)
	}
	if b, err := duckdb.ProjectRows(ctx, a); b != (model.Batch{}) || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED {
		t.Fatal("whole input must exceed the native binding limit", err)
	}
	for _, test := range []struct {
		name               string
		offset, count, end int
	}{
		{"Success: stop before a different row in the same input", 2046, 2, 2048},
		{"Success: tail contains NULL and empty text", 2047, math.MaxInt, 2049},
		{"Success: exact end keeps duplicate labels", 2049, math.MaxInt, 2049},
	} {
		got, err := duckdb.ProjectWindow(ctx, a, test.offset, test.count)
		want := &pb.Batch{Schema: output}
		for _, r := range rows[test.offset:test.end] {
			value := r.Values[0]
			if value.GetNull() != nil {
				value = fallback
			}
			want.Rows = append(want.Rows, &pb.Row{Values: []*pb.Scalar{r.Values[1], r.Values[0], value}})
		}
		expected, freezeErr := model.FreezeBatch(ctx, want)
		same, cmpErr := got.SameRowBag(ctx, expected)
		if err != nil || freezeErr != nil || cmpErr != nil || !same {
			t.Fatal(test.name, err, freezeErr, cmpErr, same)
		}
	}
}

// TestProjectionGraphLimit reaches the exact occurrence ceiling on either a row or a NULL charge according to
// output ordering. One more NULL must refuse the result while its bytes still fit.
func TestProjectionGraphLimit(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := openMemory(t)
	c, err := compile.New(ctx, compile.Limits{Depth: 8, Nodes: 64})
	if err != nil {
		t.Fatal(err)
	}
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT32}}
	sc, err := model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{{Id: 1, Name: "v", Type: typ}}})
	if err != nil {
		t.Fatal(err)
	}
	tab := model.Table{ID: model.TableID{1}, Name: model.NewTableName("s", "t"), Schema: sc, Metadata: model.ObjectRef{Location: "fixture-only"}}
	q := &pb.QueryPlan{From: &pb.Relation{Source: &pb.Relation_Table{Table: &pb.Scan{Table: &pb.TableIdentifier{Namespace: "s", Name: "t"}}}}}
	for range 11 {
		v := &pb.Scalar{Type: typ, Value: &pb.Scalar_Integer{Integer: 1}}
		q.Select = append(q.Select, &pb.Projection{Label: "v", Expression: &pb.Expression{Node: &pb.Expression_Literal{Literal: v}}})
	}
	col := &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 1}}
	ref := &pb.Expression{Node: &pb.Expression_Column{Column: col}}
	q.Select = append(q.Select, &pb.Projection{Label: "v", Expression: ref})
	q.OrderBy = []*pb.Ordering{{Expression: ref, Direction: pb.Direction_DIRECTION_ASCENDING, Nulls: pb.NullOrder_NULL_ORDER_LAST}}
	tests := []struct {
		name    string
		nulls   int
		order   pb.NullOrder
		wantErr bool
	}{
		{"Success: exactly 100000 on a row charge", 24, pb.NullOrder_NULL_ORDER_FIRST, false},
		{"Success: exactly 100000 on a NULL charge", 24, pb.NullOrder_NULL_ORDER_LAST, false},
		{"Error: same row and cell counts but one extra NULL message", 25, pb.NullOrder_NULL_ORDER_LAST, true},
	}
	for _, test := range tests {
		q.OrderBy[0].Nulls = test.order
		plan, err := model.FreezeQuery(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		w := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "v", Type: typ}}}}
		for i := range 3998 {
			cell := &pb.Scalar{Type: typ, Value: &pb.Scalar_Integer{Integer: 0}}
			if i < test.nulls {
				cell.Value = &pb.Scalar_Null{Null: &pb.Null{}}
			}
			w.Rows = append(w.Rows, &pb.Row{Values: []*pb.Scalar{cell}})
		}
		batch, err := model.FreezeBatch(ctx, w)
		if err != nil {
			t.Fatal(err)
		}
		got, err := duckdb.ProjectRows(ctx, duckdb.RowsProject{Database: db, Compiler: c, Bytes: 4 << 20,
			Rows: compile.RowsArgs{Table: tab.Immutable(), Plan: plan, Batch: batch}})
		if test.wantErr {
			d := errors.Details(err)
			if got.Wire() != nil || d.GetCategory() != pb.ErrorCategory_ERROR_CATEGORY_RESOURCE ||
				d.GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED || !d.GetPermanent() {
				t.Fatalf("%s: partial result or wrong refusal: %v", test.name, err)
			}
		} else if err != nil || got.NumRows() != 3998 {
			t.Fatalf("%s: rows %d: %v", test.name, got.NumRows(), err)
		}
	}
}

// checkCounts compares global counts and computed projections over nonempty and empty input. It checks distinct
// Boolean counts, including always-UNKNOWN arguments and equality between null tests, against native rows, a DISTINCT
// literal sum used only in HAVING, and refusal of a free field.
func checkCounts(t *testing.T, a duckdb.RowsProject, empty bool) {
	t.Helper()
	q := a.Rows.Plan.Wire()
	count := func(distinct bool, args ...*pb.Expression) *pb.Projection {
		return &pb.Projection{Label: "count", Expression: &pb.Expression{Node: &pb.Expression_Call{
			Call: &pb.Call{Function: pb.Function_FUNCTION_COUNT, Distinct: distinct, Arguments: args},
		}}}
	}
	q.OrderBy = nil
	call := func(f pb.Function, args ...*pb.Expression) *pb.Expression {
		return &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: f, Arguments: args}}}
	}
	unknown := &pb.Expression{Node: &pb.Expression_Literal{Literal: &pb.Scalar{
		Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN}}, Value: &pb.Scalar_Null{Null: &pb.Null{}}}}}
	present := call(pb.Function_FUNCTION_IS_NOT_NULL, q.Select[0].Expression)
	p := call(pb.Function_FUNCTION_LESS, q.Select[0].Expression, q.Select[1].Expression)
	q.Select = []*pb.Projection{count(false), count(false, q.Select[1].Expression), count(true, q.Select[0].Expression),
		count(true, call(pb.Function_FUNCTION_AND, present, unknown)), count(true, call(pb.Function_FUNCTION_OR, present, unknown)),
		count(false, call(pb.Function_FUNCTION_AND, call(pb.Function_FUNCTION_OR, p, unknown), unknown)),
		count(true, call(pb.Function_FUNCTION_OR, call(pb.Function_FUNCTION_AND, p, unknown), unknown)),
		count(false, call(pb.Function_FUNCTION_EQUAL, present, call(pb.Function_FUNCTION_IS_NOT_NULL, q.Select[1].Expression)))}
	plan, err := model.FreezeQuery(t.Context(), q)
	if err != nil {
		t.Fatal(err)
	}
	a.Rows.Plan = plan
	got, err := duckdb.ProjectRows(t.Context(), a)
	b := got.Wire()
	want := [...]int64{3, 2, 2, 0, 1, 0, 0, 3}
	if err != nil || len(b.GetRows()) != 1 || len(b.Rows[0].Values) != len(want) || len(b.GetSchema().GetColumns()) != len(want) {
		t.Fatalf("global counts: %v, %v", b, err)
	}
	if err := plan.CheckOutput(t.Context(), got); err != nil {
		t.Fatal("validator refused native counts", err)
	}
	if empty {
		clear(want[:])
	}
	for i, v := range b.Rows[0].Values {
		num, ok := v.Value.(*pb.Scalar_Integer)
		if !ok || num.Integer != want[i] || v.Type.GetPrimitive() != pb.PrimitiveType_PRIMITIVE_TYPE_INT64 ||
			b.Schema.Columns[i].Label != "count" || !proto.Equal(b.Schema.Columns[i].Type, v.Type) {
			t.Fatalf("count %d: got %v, want BIGINT %d", i, v, want[i])
		}
	}
	if !empty {
		for _, test := range []struct {
			pos   int
			value int64
		}{{3, 2}, {4, 2}, {5, 1}, {6, 1}, {7, 2}} {
			changed := got.Wire()
			changed.Rows[0].Values[test.pos].Value = &pb.Scalar_Integer{Integer: test.value}
			batch, err := model.FreezeBatch(t.Context(), changed)
			if err != nil {
				t.Fatal(err)
			}
			if err := plan.CheckOutput(t.Context(), batch); errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INTERNAL {
				t.Fatalf("column %d: expected refusal of count %d, got %v", test.pos, test.value, err)
			}
		}
	}
	lit := func(n int64) *pb.Expression {
		return &pb.Expression{Node: &pb.Expression_Literal{Literal: &pb.Scalar{Type: b.Rows[0].Values[0].Type, Value: &pb.Scalar_Integer{Integer: n}}}}
	}
	col := q.Select[1].Expression.GetCall().Arguments[0]
	q.Select = []*pb.Projection{{Label: "fallback", Expression: call(pb.Function_FUNCTION_COALESCE, call(pb.Function_FUNCTION_MIN, lit(7)), lit(99))},
		{Label: "has_text", Expression: call(pb.Function_FUNCTION_GREATER, count(false, col).Expression, lit(0))},
		{Label: "marker", Expression: lit(33)}}
	q.Having = call(pb.Function_FUNCTION_IS_NOT_NULL, count(false).Expression)
	plan, err = model.FreezeQuery(t.Context(), q)
	if err != nil {
		t.Fatal(err)
	}
	a.Rows.Plan = plan
	result, err := duckdb.ProjectRows(t.Context(), a)
	computed := result.Wire()
	expected := int64(7)
	if empty {
		expected = 99
	}
	cols := computed.GetSchema().GetColumns()
	if err != nil || len(computed.GetRows()) != 1 || len(computed.Rows[0].Values) != 3 || len(cols) != 3 || cols[0].Label != "fallback" || cols[1].Label != "has_text" || cols[2].Label != "marker" {
		t.Fatalf("computed aggregate: %v %v", computed, err)
	}
	values := computed.Rows[0].Values
	truth, isBool := values[1].Value.(*pb.Scalar_Boolean)
	if values[0].GetInteger() != expected || !isBool || truth.Boolean == empty || values[2].GetInteger() != 33 {
		t.Fatalf("computed aggregate values: %v", values)
	}
	retained := result
	for _, aggregate := range []*pb.Projection{count(false), count(false, col), count(true, col)} {
		q.Having = call(pb.Function_FUNCTION_IS_NULL, aggregate.Expression)
		plan, err = model.FreezeQuery(t.Context(), q)
		if err != nil {
			t.Fatal(err)
		}
		a.Rows.Plan = plan
		result, err = duckdb.ProjectRows(t.Context(), a)
		if err != nil || result.Wire() == nil || result.NumRows() != 0 || !proto.Equal(result.Wire().Schema, computed.Schema) {
			t.Fatalf("false HAVING lost schema or returned a group: %v %v", result.Wire(), err)
		}
		if err := plan.CheckOutput(t.Context(), retained); errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INTERNAL {
			t.Fatalf("validator did not reject the otherwise valid group under HAVING COUNT IS NULL: %v", err)
		}
	}
	q.Select[1].Expression = call(pb.Function_FUNCTION_AND, q.Select[1].Expression, call(pb.Function_FUNCTION_IS_NOT_NULL, col))
	plan, err = model.FreezeQuery(t.Context(), q)
	if err != nil {
		t.Fatal(err)
	}
	a.Rows.Plan = plan
	result, err = duckdb.ProjectRows(t.Context(), a)
	if result.Wire() != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION {
		t.Fatalf("aggregate mixed with free field: %v %v", result.Wire(), err)
	}
	q.Select = []*pb.Projection{{Label: "marker", Expression: lit(33)}}
	perRow := lit(-2)
	perRow.GetLiteral().Type = &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT32}}
	uniqueSum := call(pb.Function_FUNCTION_SUM, perRow)
	uniqueSum.GetCall().Distinct = true
	for _, test := range []struct {
		name string
		pred *pb.Expression
		keep bool
	}{
		{"Success: aggregate only in HAVING", call(pb.Function_FUNCTION_GREATER, count(false).Expression, lit(0)), !empty},
		{"Success: distinct literal sum contributes once, or NULL over no rows", call(pb.Function_FUNCTION_EQUAL, uniqueSum, lit(-2)), !empty},
		{"Success: constant true retains the implicit group", call(pb.Function_FUNCTION_GREATER, lit(1), lit(0)), true},
		{"Success: constant false drops the implicit group", call(pb.Function_FUNCTION_GREATER, lit(0), lit(1)), false},
		{"Success: aggregate only in ORDER BY forms one group", nil, true},
	} {
		q.Having = test.pred
		q.OrderBy = nil
		if test.pred == nil {
			q.OrderBy = []*pb.Ordering{{Expression: count(false).Expression, Direction: pb.Direction_DIRECTION_ASCENDING, Nulls: pb.NullOrder_NULL_ORDER_LAST}}
		}
		plan, err = model.FreezeQuery(t.Context(), q)
		if err != nil {
			t.Fatal(test.name, err)
		}
		a.Rows.Plan = plan
		result, err = duckdb.ProjectRows(t.Context(), a)
		out := result.Wire()
		columns := out.GetSchema().GetColumns()
		if err != nil || len(columns) != 1 || columns[0].Label != "marker" || !proto.Equal(columns[0].Type, lit(33).GetLiteral().Type) ||
			!test.keep && result.NumRows() != 0 || test.keep && (result.NumRows() != 1 || out.Rows[0].Values[0].GetInteger() != 33) {
			t.Fatalf("%s, empty=%t: %v %v", test.name, empty, out, err)
		}
	}
}
