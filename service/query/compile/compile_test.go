package compile_test

import (
	"strings"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/engine"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/gostdlib/base/values/immutable"
)

// TestCheckBinding requires a typed boolean predicate, a complete physical mapping and a bounded compiler.
// No failed binding may hand even a partially compiled statement to the future integrity scan.
func TestCheckBinding(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	id, err := model.ParseTableID(ctx, "00000000-0000-4000-8000-000000000001")
	if err != nil {
		t.Fatal(err)
	}
	column := &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 1}}
	rule, err := model.FreezeConstraint(ctx, &pb.Constraint{Id: id.String(), Name: "flag", Definition: &pb.Constraint_Check{
		Check: &pb.CheckConstraint{Predicate: &pb.Expression{Node: &pb.Expression_Column{Column: column}}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name, physical string
		typ            pb.PrimitiveType
		depth, nodes   int
		want           pb.ErrorKind
	}{
		{"Success: renamed flag binds by ID at exact limits", "_if_f1", pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN, 2, 2, 0},
		{"Error: integer rule cannot use native boolean coercion", "_if_f1", pb.PrimitiveType_PRIMITIVE_TYPE_INT32, 2, 2, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: incomplete physical binding", "_if_f2", pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN, 2, 2, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: insufficient node budget", "_if_f1", pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN, 2, 1, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{"Error: insufficient depth budget", "_if_f1", pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN, 1, 2, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
	}
	for _, test := range tests {
		typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: test.typ}}
		schema, err := model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{{Id: 1, Name: "renamed", Type: typ}}})
		if err != nil {
			t.Fatal(err)
		}
		c, err := compile.New(ctx, compile.Limits{Depth: test.depth, Nodes: test.nodes})
		if err != nil {
			t.Fatal(err)
		}
		stmt, err := c.Check(ctx, model.NewConstraintKey(id, id.String()), rule, engine.Binding{Table: id, Name: model.NewTableName("sales", "t"), LogicalAlias: "t", Alias: "_if_t0",
			Schema: schema, FieldNames: immutable.NewMap(map[int32]string{1: test.physical}), Metadata: model.ObjectRef{Location: "fixture-only"}})
		if test.want == 0 {
			cols := stmt.Result.Wire().GetColumns()
			if err != nil || stmt.Query.String() != `SELECT COUNT(*) FROM "_if_t0" WHERE (NOT "_if_t0"."_if_f1")` ||
				!stmt.Query.IsSafe() || stmt.Args.Len() != 0 || len(cols) != 1 || cols[0].Label != "violations" ||
				cols[0].Type.GetPrimitive() != pb.PrimitiveType_PRIMITIVE_TYPE_INT64 {
				t.Fatalf("%s: no safe statement: %v", test.name, err)
			}
		} else if err == nil || errors.Details(err).GetKind() != test.want || stmt.Query.IsSafe() || stmt.Result.Wire() != nil {
			t.Fatalf("%s: partial statement or wrong refusal: %v", test.name, err)
		} else if test.want == pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED && !errors.Details(err).GetPermanent() {
			t.Fatalf("%s: caller would retry a plan exceeding fixed compiler limits", test.name)
		}
	}
}

// TestCheckStrings pins each stored string operand independently; the native table can have different declared
// collations on its two columns even when the SQL session default is binary.
func TestCheckStrings(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_STRING}}
	sc, err := model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{{Id: 1, Name: "a", Type: typ}, {Id: 2, Name: "b", Type: typ}}})
	if err != nil {
		t.Fatal(err)
	}
	call := &pb.Call{Function: pb.Function_FUNCTION_EQUAL}
	for _, id := range []int32{1, 2} {
		ref := &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: id}}
		call.Arguments = append(call.Arguments, &pb.Expression{Node: &pb.Expression_Column{Column: ref}})
	}
	r, err := model.FreezeConstraint(ctx, &pb.Constraint{Id: "00000000-0000-4000-8000-000000000007", Name: "rule",
		Definition: &pb.Constraint_Check{Check: &pb.CheckConstraint{Predicate: &pb.Expression{Node: &pb.Expression_Call{Call: call}}}}})
	if err != nil {
		t.Fatal(err)
	}
	c, err := compile.New(ctx, compile.Limits{Depth: 3, Nodes: 4})
	if err != nil {
		t.Fatal(err)
	}
	b := engine.Binding{Table: model.TableID{1}, Alias: "_if_t0", Schema: sc, Metadata: model.ObjectRef{Location: "fixture-only"},
		FieldNames: immutable.NewMap(map[int32]string{1: "_if_f1", 2: "_if_f2"})}
	stmt, err := c.Check(ctx, model.NewConstraintKey(b.Table, r.ID()), r, b)
	const want = `SELECT COUNT(*) FROM "_if_t0" WHERE (NOT ("_if_t0"."_if_f1" COLLATE "C" = "_if_t0"."_if_f2" COLLATE "C"))`
	if err != nil || stmt.Query.String() != want {
		t.Fatalf("expected separately collated CHECK operands; SQL %q, error %v", stmt.Query.String(), err)
	}
}

// TestStoredCheck compiles an already frozen, deeply nested CHECK without wrapping it in another wire message.
// A matching field layout in a different table cannot satisfy the supplied table/constraint key.
func TestStoredCheck(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	id := model.TableID{1}
	other := model.TableID{2}
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN}}
	schema, err := model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{{Id: 1, Name: "flag", Type: typ}}})
	if err != nil {
		t.Fatal(err)
	}
	e := &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 1}}}}
	for range 62 {
		e = &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_NOT, Arguments: []*pb.Expression{e}}}}
	}
	d := &pb.Constraint{Id: "00000000-0000-4000-8000-000000000003", Name: "rule", Definition: &pb.Constraint_Check{
		Check: &pb.CheckConstraint{Predicate: e},
	}}
	deep, err := model.FreezeConstraint(ctx, d)
	if err != nil {
		t.Fatal(err)
	}
	d.Definition = &pb.Constraint_NotNull{NotNull: &pb.NotNullConstraint{FieldId: 1}}
	nn, err := model.FreezeConstraint(ctx, d)
	if err != nil {
		t.Fatal(err)
	}
	c, err := compile.New(ctx, compile.Limits{Depth: 64, Nodes: 64})
	if err != nil {
		t.Fatal(err)
	}
	b := engine.Binding{Table: id, Schema: schema, Alias: "_if_t0", Metadata: model.ObjectRef{Location: "fixture-only"},
		FieldNames: immutable.NewMap(map[int32]string{1: "_if_f1"})}
	key := model.NewConstraintKey(id, d.Id)
	tests := []struct {
		name string
		key  model.ConstraintKey
		rule model.Constraint
		want pb.ErrorKind
	}{
		{"Success: stored predicate compiles without extra wire nesting", key, deep, 0},
		{"Error: same field ID from another table", model.NewConstraintKey(other, d.Id), deep, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: another rule on the same table", model.NewConstraintKey(id, other.String()), deep, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: not a CHECK", key, nn, pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{"Error: zero rule", key, model.Constraint{}, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
	}
	for _, test := range tests {
		stmt, err := c.Check(ctx, test.key, test.rule, b)
		if test.want == 0 {
			if err != nil || !stmt.Query.IsSafe() || strings.Count(stmt.Query.String(), "NOT ") != 63 {
				t.Fatalf("%s: incomplete predicate or error: %v", test.name, err)
			}
		} else if err == nil || errors.Details(err).GetKind() != test.want || stmt.Query.IsSafe() || stmt.Result.Wire() != nil {
			t.Fatalf("%s: partial statement or wrong refusal: %v", test.name, err)
		}
	}
}

// TestCheckRows requires the rule to be unambiguous in the selected table and the rows to fit its declared schema
// and the materialization bound. A rejected input supplies no executable query or positional data.
func TestCheckRows(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN}}
	schema, err := model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{{Id: 1, Name: "ok", Type: typ, Required: true}}})
	if err != nil {
		t.Fatal(err)
	}
	col := &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 1}}}}
	r, err := model.FreezeConstraint(ctx, &pb.Constraint{Id: "00000000-0000-4000-8000-000000000007", Name: "rule",
		Definition: &pb.Constraint_Check{Check: &pb.CheckConstraint{Predicate: col}}})
	if err != nil {
		t.Fatal(err)
	}
	other := r.Wire()
	other.Definition = &pb.Constraint_NotNull{NotNull: &pb.NotNullConstraint{FieldId: 1}}
	nn, err := model.FreezeConstraint(ctx, other)
	if err != nil {
		t.Fatal(err)
	}
	c, err := compile.New(ctx, compile.Limits{Depth: 2, Nodes: 2})
	if err != nil {
		t.Fatal(err)
	}
	id := model.TableID{1}
	badField := nn.Wire()
	badField.GetNotNull().FieldId = 99
	absentField, err := model.FreezeConstraint(ctx, badField)
	if err != nil {
		t.Fatal(err)
	}
	notNull, err := compile.New(ctx, compile.Limits{Depth: 3, Nodes: 3})
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name    string
		table   model.TableID
		rules   []model.Constraint
		rows    int
		null    bool
		want    pb.ErrorKind
		notNull bool
	}{
		{"Success: matching rule with one complete row", id, []model.Constraint{r}, 1, false, 0, false},
		{"Error: key selects another table", model.TableID{2}, []model.Constraint{r}, 1, false, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, false},
		{"Error: rule is not on table", id, nil, 1, false, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, false},
		{"Error: rule occurs twice", id, []model.Constraint{r, r}, 1, false, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, false},
		{"Error: non-CHECK refused before encoding oversized input", id, []model.Constraint{nn}, 4097, false, pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION, false},
		{"Error: required cell is NULL", id, []model.Constraint{r}, 1, true, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, false},
		{"Error: too many materialized cells", id, []model.Constraint{r}, 4097, false, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED, false},
		{"Success: required NULL candidate admitted for its own constraint", id, []model.Constraint{nn}, 1, true, 0, true},
		{"Error: NOT NULL selects a different table with the same rule ID", model.TableID{2}, []model.Constraint{nn}, 1, false, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, true},
		{"Error: non-NOT NULL refused before encoding oversized input", id, []model.Constraint{r}, 4097, false, pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION, true},
		{"Error: NOT NULL field is not in table", id, []model.Constraint{absentField}, 1, false, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, true},
	}
	for _, test := range tests {
		tb := model.Table{ID: test.table, Name: model.NewTableName("s", "t"), Metadata: model.ObjectRef{Location: "fixture-only"},
			Schema: schema, Constraints: test.rules}
		cell := &pb.Scalar{Type: typ, Value: &pb.Scalar_Boolean{Boolean: true}}
		if test.null {
			cell.Value = &pb.Scalar_Null{Null: &pb.Null{}}
		}
		b := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "ok", Type: typ}}}}
		for range test.rows {
			b.Rows = append(b.Rows, &pb.Row{Values: []*pb.Scalar{cell}})
		}
		batch, err := model.FreezeBatch(ctx, b)
		if err != nil {
			t.Fatal(err)
		}
		probe := c.CheckRows
		if test.notNull {
			probe = notNull.NotNullRows
		}
		stmt, err := probe(ctx, model.NewConstraintKey(id, r.ID()), tb.Immutable(), batch)
		if test.want == 0 {
			if err != nil || !stmt.Query.IsSafe() || stmt.Args.Len() != 1 {
				t.Fatalf("%s: invalid statement or error: %v", test.name, err)
			}
			if test.notNull && !strings.HasSuffix(stmt.Query.String(), `WHERE (NOT ("_if_t0"."_if_f1" IS NOT NULL))`) {
				t.Errorf("%s: wrong NULL predicate: %s", test.name, stmt.Query.String())
			}
		} else if err == nil || errors.Details(err).GetKind() != test.want || stmt.Query.IsSafe() || stmt.Args.Len() != 0 || stmt.Result.Wire() != nil {
			t.Fatalf("%s: partial statement or wrong refusal: %v", test.name, err)
		} else if test.want == pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED && !errors.Details(err).GetPermanent() {
			t.Fatalf("%s: caller would retry a batch that cannot fit", test.name)
		}
	}
}

// TestCandidateNulls distinguishes the NOT NULL probe's single exception from an ordinary materialized read.
func TestCandidateNulls(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN}}
	c, err := compile.New(ctx, compile.Limits{Depth: 32, Nodes: 32})
	if err != nil {
		t.Fatal(err)
	}
	const ruleID = "00000000-0000-4000-8000-000000000007"
	r, err := model.FreezeConstraint(ctx, &pb.Constraint{Id: ruleID, Name: "required", Definition: &pb.Constraint_NotNull{NotNull: &pb.NotNullConstraint{FieldId: 1}}})
	if err != nil {
		t.Fatal(err)
	}
	ref := &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 1}}}}
	plan, err := model.FreezeQuery(ctx, &pb.QueryPlan{From: &pb.Relation{Source: &pb.Relation_Table{Table: &pb.Scan{Table: &pb.TableIdentifier{Namespace: "s", Name: "t"}}}}, Select: []*pb.Projection{{Expression: ref, Label: "v"}}})
	if err != nil {
		t.Fatal(err)
	}
	null := &pb.Scalar{Type: typ, Value: &pb.Scalar_Null{Null: &pb.Null{}}}
	tests := []struct {
		name                        string
		compiler                    *compile.Compiler
		required, ordinary, wantErr bool
	}{
		{"Success: optional non-target NULL remains admissible", c, false, false, false},
		{"Error: probe cannot exempt two required NULLs", c, true, false, true},
		{"Error: ordinary read cannot exempt its required target", c, false, true, true},
		{"Success: ordinary read accepts a present target", c, false, true, false},
		{"Error: absent compiler cannot run a valid probe", nil, false, false, true},
	}
	for _, test := range tests {
		fields := []*pb.Field{{Id: 1, Name: "v", Type: typ, Required: true}, {Id: 2, Name: "x", Type: typ, Required: test.required}}
		s, err := model.FreezeSchema(ctx, &pb.Schema{Fields: fields})
		if err != nil {
			t.Fatal(err)
		}
		tab := model.Table{ID: model.TableID{1}, Name: model.NewTableName("s", "t"), Metadata: model.ObjectRef{Location: "fixture-only"}, Schema: s, Constraints: []model.Constraint{r}}
		target := null
		if test.ordinary && !test.wantErr {
			target = &pb.Scalar{Type: typ, Value: &pb.Scalar_Boolean{Boolean: false}}
		}
		b, err := model.FreezeBatch(ctx, &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "v", Type: typ}, {Label: "x", Type: typ}}}, Rows: []*pb.Row{{Values: []*pb.Scalar{target, null}}}})
		if err != nil {
			t.Fatal(err)
		}
		var stmt engine.Statement
		if test.ordinary {
			stmt, err = test.compiler.Rows(ctx, compile.RowsArgs{Table: tab.Immutable(), Batch: b, Plan: plan})
		} else {
			stmt, err = test.compiler.NotNullRows(ctx, model.NewConstraintKey(tab.ID, r.ID()), tab.Immutable(), b)
		}
		if test.wantErr {
			if errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT || stmt.Query.IsSafe() || stmt.Args.Len() != 0 || stmt.Result.Wire() != nil {
				t.Errorf("%s: partial statement or wrong refusal: %v", test.name, err)
			}
		} else if err != nil || !stmt.Query.IsSafe() || stmt.Args.Len() != 2 {
			t.Errorf("%s: incomplete statement or error: %v", test.name, err)
		}
	}
}

// TestQueryBindsLiteralsAndFieldIdentities requires exact logical resolution before generation of physical names.
func TestQueryBindsLiteralsAndFieldIdentities(t *testing.T) {
	t.Parallel()
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_STRING}}
	schema, err := model.FreezeSchema(t.Context(), &pb.Schema{Id: 1, Fields: []*pb.Field{
		{Id: 1, Name: "x", Type: typ}, {Id: 2, Name: "X", Type: typ},
	}})
	if err != nil {
		t.Fatal(err)
	}
	table, err := model.ParseTableID(t.Context(), "00000000-0000-4000-8000-000000000001")
	if err != nil {
		t.Fatal(err)
	}
	compiler, err := compile.New(t.Context(), compile.Limits{Depth: 32, Nodes: 1000})
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name    string
		column  string
		literal string
		edit    func(*pb.QueryPlan)
		badMap  bool
		wantErr bool
	}{
		{name: "Success: lower-case field and hostile literal", column: "x", literal: "'; DROP TABLE orders; --"},
		{name: "Success: distinct upper-case field", column: "X", literal: "value"},
		{name: "Error: unbound field", column: "missing", literal: "value", wantErr: true},
		{name: "Error: grouped ordering cannot use a raw ungrouped field", column: "x", edit: func(q *pb.QueryPlan) {
			q.GroupBy = []*pb.Expression{q.Select[0].Expression}
			other := q.Select[0].Expression.CloneVT()
			other.GetColumn().Column = &pb.ColumnReference_Name{Name: "X"}
			q.OrderBy = []*pb.Ordering{{Expression: other, Direction: pb.Direction_DIRECTION_ASCENDING, Nulls: pb.NullOrder_NULL_ORDER_FIRST}}
		}, wantErr: true},
		{name: "Error: HAVING cannot inspect another case-distinct field", column: "x", edit: func(q *pb.QueryPlan) {
			q.GroupBy = []*pb.Expression{q.Select[0].Expression}
			q.Having = q.Filter.CloneVT()
			q.Having.GetCall().Arguments[0].GetColumn().Column = &pb.ColumnReference_Name{Name: "X"}
		}, wantErr: true},
		{name: "Error: scalar projection cannot introduce a global group with HAVING", column: "x", edit: func(q *pb.QueryPlan) {
			q.Having = q.Filter.CloneVT()
			q.Having.GetCall().Arguments[0] = q.Having.GetCall().Arguments[1].CloneVT()
		}, wantErr: true},
		{name: "Error: global HAVING cannot inspect an input row outside an aggregate", column: "x", edit: func(q *pb.QueryPlan) {
			q.Select[0].Expression = &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_COUNT}}}
			q.Having = q.Filter.CloneVT()
		}, wantErr: true},
		{name: "Error: aggregate only in HAVING cannot legitimize a free projection field", column: "x", edit: func(q *pb.QueryPlan) {
			count := &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_COUNT}}}
			q.Having = &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_IS_NOT_NULL, Arguments: []*pb.Expression{count}}}}
		}, wantErr: true},
		{name: "Error: HAVING requires a boolean even for a group key", column: "x", edit: func(q *pb.QueryPlan) {
			q.GroupBy = []*pb.Expression{q.Select[0].Expression}
			q.Having = q.Select[0].Expression
		}, wantErr: true},
		{name: "Error: nested aggregates in HAVING", column: "x", edit: func(q *pb.QueryPlan) {
			q.GroupBy = []*pb.Expression{q.Select[0].Expression}
			call := func(f pb.Function, args ...*pb.Expression) *pb.Expression {
				return &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: f, Arguments: args}}}
			}
			q.Having = call(pb.Function_FUNCTION_IS_NOT_NULL, call(pb.Function_FUNCTION_COUNT, call(pb.Function_FUNCTION_COUNT)))
		}, wantErr: true},
		{name: "Error: mapping collapses distinct fields", column: "x", literal: "value", badMap: true, wantErr: true},
		{name: "Error: projecting another field beside group key", column: "X", edit: func(q *pb.QueryPlan) {
			q.GroupBy = []*pb.Expression{{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 1}}}}}
		}, wantErr: true},
		{name: "Error: grouping twice by name and ID", column: "x", edit: func(q *pb.QueryPlan) {
			q.GroupBy = []*pb.Expression{q.Select[0].Expression, {Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 1}}}}}
		}, wantErr: true},
		{name: "Error: grouped projection cannot hide an ungrouped field inside a comparison", column: "X", edit: func(q *pb.QueryPlan) {
			q.GroupBy = []*pb.Expression{{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 1}}}}}
			q.Select[0].Expression = q.Filter.CloneVT()
		}, wantErr: true},
		{name: "Error: DISTINCT ordering by a case-distinct unprojected field", column: "x", edit: func(q *pb.QueryPlan) {
			q.Distinct = true
			q.OrderBy = []*pb.Ordering{{Expression: &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_Name{Name: "X"}}}},
				Direction: pb.Direction_DIRECTION_ASCENDING, Nulls: pb.NullOrder_NULL_ORDER_FIRST}}
		}, wantErr: true},
		{name: "Error: DISTINCT null test does not project its opposite", column: "x", edit: func(q *pb.QueryPlan) {
			q.Distinct = true
			test := &pb.Call{Function: pb.Function_FUNCTION_IS_NULL, Arguments: []*pb.Expression{q.Select[0].Expression}}
			q.Select[0].Expression = &pb.Expression{Node: &pb.Expression_Call{Call: test}}
			key := q.Select[0].Expression.CloneVT()
			key.GetCall().Function = pb.Function_FUNCTION_IS_NOT_NULL
			q.OrderBy = []*pb.Ordering{{Expression: key, Direction: pb.Direction_DIRECTION_ASCENDING, Nulls: pb.NullOrder_NULL_ORDER_FIRST}}
		}, wantErr: true},
	}
	for _, test := range tests {
		column := &pb.Expression{Node: &pb.Expression_Column{
			Column: &pb.ColumnReference{Binding: "t", Column: &pb.ColumnReference_Name{Name: test.column}},
		}}
		wire := &pb.QueryPlan{
			From: &pb.Relation{Source: &pb.Relation_Table{Table: &pb.Scan{
				Table: &pb.TableIdentifier{Namespace: "sales", Name: "Orders"}, Alias: "t",
			}}},
			Select: []*pb.Projection{{Expression: column, Label: "ExactLabel"}},
			Filter: &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{
				Function: pb.Function_FUNCTION_EQUAL,
				Arguments: []*pb.Expression{
					column,
					{Node: &pb.Expression_Literal{Literal: &pb.Scalar{Type: typ, Value: &pb.Scalar_Text{Text: test.literal}}}},
				},
			}}},
		}
		if test.edit != nil {
			test.edit(wire)
		}
		plan, err := model.FreezeQuery(t.Context(), wire)
		if err != nil {
			t.Fatalf("%s: freezing: %v", test.name, err)
		}
		names := map[int32]string{1: "_if_f1", 2: "_if_f2"}
		if test.badMap {
			names[2] = names[1]
		}
		statement, err := compiler.Query(t.Context(), compile.QueryArgs{
			Plan: plan, Bindings: immutable.NewSlice([]engine.Binding{{
				Table: table, Name: model.NewTableName("sales", "Orders"),
				LogicalAlias: "t", Alias: "_if_t0", Schema: schema,
				Metadata:   model.ObjectRef{Location: "az://warehouse/pinned/metadata.json"},
				FieldNames: immutable.NewMap(names),
			}}),
		})
		if (err != nil) != test.wantErr {
			t.Fatalf("%s: error=%v wantErr=%v", test.name, err, test.wantErr)
		}
		if test.wantErr {
			if statement.Query.IsSafe() || statement.Args.Len() != 0 || statement.Result.Wire() != nil {
				t.Fatalf("%s: returned a partial executable statement", test.name)
			}
			continue
		}
		if !statement.Query.IsSafe() {
			t.Fatalf("%s: compiler emitted an unsafe query", test.name)
		}
		bound := false
		for _, argument := range statement.Args.All() {
			if value, ok := argument.(string); ok && value == test.literal {
				bound = true
			}
		}
		if !bound {
			t.Errorf("%s: literal was not preserved as a bound value", test.name)
		}
		result := statement.Result.Wire()
		field := "_if_f1"
		if test.column == "X" {
			field = "_if_f2"
		}
		physical := `"_if_t0"."` + field + `"`
		wantSQL := `SELECT ` + physical + ` FROM "_if_t0" WHERE (` + physical + ` COLLATE "C" = CAST(? AS VARCHAR) COLLATE "C")`
		if got := statement.Query.String(); got != wantSQL || strings.Contains(got, test.literal) {
			t.Errorf("%s: got %q, want %q", test.name, got, wantSQL)
		}
		if len(result.Columns) != 1 || result.Columns[0].Label != "ExactLabel" {
			t.Errorf("%s: output labels were delegated to the engine", test.name)
		}
	}
}
