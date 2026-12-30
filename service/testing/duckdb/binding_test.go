package duckdb_test

import (
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/engine"
	native "github.com/element-of-surprise/iceflow/service/engine/duckdb"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/gostdlib/base/values/immutable"
	"github.com/gostdlib/db/safe"
	"github.com/gostdlib/db/sqldb"
)

// TestCheckScan executes a frozen CHECK on an isolated native relation. It distinguishes FALSE from UNKNOWN,
// counts violations rather than distinct values, and binds the selected field by ID across a case collision.
func TestCheckScan(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN}}
	schema, err := model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{{Id: 7, Name: "OK", Type: typ}, {Id: 3, Name: "ok", Type: typ}}})
	if err != nil {
		t.Fatal(err)
	}
	id, err := model.ParseTableID(ctx, "00000000-0000-4000-8000-000000000007")
	if err != nil {
		t.Fatal(err)
	}
	b := engine.Binding{Table: id, Name: model.NewTableName("sales", "orders"), LogicalAlias: "orders", Alias: "_if_t0",
		Schema: schema, FieldNames: immutable.NewMap(map[int32]string{3: "_if_f3", 7: "_if_f7"}), Metadata: model.ObjectRef{Location: "fixture-only"}}
	col := &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 3}}
	def := &pb.Constraint{Id: "00000000-0000-4000-8000-000000000003", Name: "rule", Definition: &pb.Constraint_Check{
		Check: &pb.CheckConstraint{Predicate: &pb.Expression{Node: &pb.Expression_Column{Column: col}}},
	}}
	rule, err := model.FreezeConstraint(ctx, def)
	if err != nil {
		t.Fatal(err)
	}
	c, err := compile.New(ctx, compile.Limits{Depth: 8, Nodes: 16})
	if err != nil {
		t.Fatal(err)
	}
	key := model.NewConstraintKey(id, def.Id)
	stmt, err := c.Check(ctx, key, rule, b)
	if err != nil {
		t.Fatal(err)
	}
	result := stmt.Result.Wire().GetColumns()
	if len(result) != 1 || result[0].Label != "violations" || result[0].Type.GetPrimitive() != pb.PrimitiveType_PRIMITIVE_TYPE_INT64 {
		t.Fatal("expected one INT64 violation count")
	}
	db := openMemory(t)
	if _, err := db.Exec(ctx, safe.NewSafe("CREATE TABLE _if_t0(_if_f7 BOOLEAN, _if_f3 BOOLEAN)")); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name string
		add  safe.Query
		want int64
	}{
		{"Success: empty input", safe.NewSafe("INSERT INTO _if_t0 SELECT TRUE, FALSE WHERE FALSE"), 0},
		{"Success: TRUE and UNKNOWN pass", safe.NewSafe("INSERT INTO _if_t0 VALUES (FALSE, TRUE), (FALSE, NULL)"), 0},
		{"Success: both FALSE rows violate", safe.NewSafe("INSERT INTO _if_t0 VALUES (TRUE, FALSE), (TRUE, FALSE)"), 2},
	}
	for _, test := range tests {
		if _, err := db.Exec(ctx, test.add); err != nil {
			t.Fatal(err)
		}
		var got int64
		if err := db.QueryRow(ctx, stmt.Query, stmt.Args.Copy()...).Scan(&got); err != nil || got != test.want {
			t.Fatalf("%s: count %d, want %d: %v", test.name, got, test.want, err)
		}
	}
	col.Column = &pb.ColumnReference_FieldId{FieldId: 99}
	unbound, err := model.FreezeConstraint(ctx, def)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := c.Check(ctx, key, unbound, b); errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT || got.Query.IsSafe() {
		t.Fatalf("unbound CHECK yielded a statement or the wrong refusal: %v", err)
	}
}

// TestMaterializedCheck executes a table-owned CHECK on an explicit batch, alongside an unrelated native relation
// with the same physical name. Both row values and the predicate literal must bind in emitted placeholder order.
func TestMaterializedCheck(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_STRING}}
	s, err := model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{{Id: 9, Name: "value", Type: typ}}})
	if err != nil {
		t.Fatal(err)
	}
	const allowed = "a'?; --"
	text := func(v string) *pb.Scalar { return &pb.Scalar{Type: typ, Value: &pb.Scalar_Text{Text: v}} }
	col := &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 9}}
	predicate := &pb.Call{Function: pb.Function_FUNCTION_EQUAL, Arguments: []*pb.Expression{
		{Node: &pb.Expression_Column{Column: col}}, {Node: &pb.Expression_Literal{Literal: text(allowed)}},
	}}
	r, err := model.FreezeConstraint(ctx, &pb.Constraint{Id: "00000000-0000-4000-8000-000000000009", Name: "accepted",
		Definition: &pb.Constraint_Check{Check: &pb.CheckConstraint{Predicate: &pb.Expression{Node: &pb.Expression_Call{Call: predicate}}}}})
	if err != nil {
		t.Fatal(err)
	}
	tb := model.Table{ID: model.TableID{1}, Name: model.NewTableName("ns", "t"), Schema: s,
		Metadata: model.ObjectRef{Location: "fixture-only"}, Constraints: []model.Constraint{r}}
	key := model.NewConstraintKey(tb.ID, r.ID())
	c, err := compile.New(ctx, compile.Limits{Depth: 8, Nodes: 16})
	if err != nil {
		t.Fatal(err)
	}
	db := openMemory(t)
	if _, err := db.Exec(ctx, safe.NewSafe("CREATE TABLE _if_t0 AS SELECT 'unrelated' AS _if_f9")); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, safe.NewSafe("SET default_collation = 'nocase'")); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name string
		rows []*pb.Scalar
		want int64
	}{
		{"Success: empty batch shadows populated native table", nil, 0},
		{"Success: every row violates", []*pb.Scalar{text("one"), text("two")}, 2},
		{"Success: CHECK equality is binary despite the native default collation", []*pb.Scalar{text("A'?; --")}, 1},
		{"Success: row parameters precede the predicate parameter", []*pb.Scalar{
			text("x"), text(allowed), {Type: typ, Value: &pb.Scalar_Null{Null: &pb.Null{}}},
		}, 1},
		{"Success: only false rows violate the stored literal comparison", []*pb.Scalar{
			text(allowed), text("x"), {Type: typ, Value: &pb.Scalar_Null{Null: &pb.Null{}}}, text("x"),
		}, 2},
	}
	for _, test := range tests {
		b := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "value", Type: typ}}}}
		for _, v := range test.rows {
			b.Rows = append(b.Rows, &pb.Row{Values: []*pb.Scalar{v}})
		}
		batch, err := model.FreezeBatch(ctx, b)
		if err != nil {
			t.Fatal(err)
		}
		input := native.CheckInput{Database: db, Compiler: c, Key: key, Table: tb.Immutable(), Batch: batch}
		checkLocalRejection(t, test.name, input, test.want)
		n, err := native.CountCheck(ctx, input)
		if err != nil || n != test.want {
			t.Fatalf("%s: count %d, want %d: %v", test.name, n, test.want, err)
		}
	}
}

// TestMaterializedNotNull counts candidates for the stored field ID, even when its Iceberg field is required.
// The other required field remains checked and a colliding native table cannot supply rows. The target's
// declared type may be decimal, fixed binary or floating point without enabling comparisons on those values.
func TestMaterializedNotNull(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := openMemory(t)
	if _, err := db.Exec(ctx, safe.NewSafe("CREATE TABLE _if_t0 AS SELECT NULL::VARCHAR AS _if_f9, '' AS _if_f4")); err != nil {
		t.Fatal(err)
	}
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_STRING}}
	fields := []*pb.Field{{Id: 4, Name: "X", Type: typ, Required: true}, {Id: 9, Name: "x", Type: typ, Required: true}}
	r, err := model.FreezeConstraint(ctx, &pb.Constraint{Id: "00000000-0000-4000-8000-000000000009", Name: "present",
		Definition: &pb.Constraint_NotNull{NotNull: &pb.NotNullConstraint{FieldId: 9}}})
	if err != nil {
		t.Fatal(err)
	}
	tb := model.Table{ID: model.TableID{1}, Metadata: model.ObjectRef{Location: "fixture-only"}, Constraints: []model.Constraint{r}}
	c, err := compile.New(ctx, compile.Limits{Depth: 3, Nodes: 3})
	if err != nil {
		t.Fatal(err)
	}
	empty := &pb.Scalar{Type: typ, Value: &pb.Scalar_Text{}}
	null := &pb.Scalar{Type: typ, Value: &pb.Scalar_Null{Null: &pb.Null{}}}
	decimal := &pb.DataType{Kind: &pb.DataType_Decimal{Decimal: &pb.DecimalType{Precision: 38, Scale: 4}}}
	fixed := &pb.DataType{Kind: &pb.DataType_FixedBytes{FixedBytes: 2}}
	floating := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64}}
	tests := []struct {
		name    string
		rows    [][]*pb.Scalar
		want    int64
		wantErr bool
	}{
		{"Success: empty candidate set shadows native table", nil, 0, false},
		{"Success: only target NULLs count including duplicates", [][]*pb.Scalar{{empty, null}, {empty, empty}, {empty, null}}, 2, false},
		{"Success: zero decimal coefficient is present", [][]*pb.Scalar{{empty, {Type: decimal, Value: &pb.Scalar_Decimal{Decimal: "0"}}},
			{empty, {Type: decimal, Value: null.Value}}}, 1, false},
		{"Success: zero fixed bytes are present", [][]*pb.Scalar{{empty, {Type: fixed, Value: &pb.Scalar_Binary{Binary: []byte{0, 0}}}}}, 0, false},
		{"Success: floating NULL violates the selected rule", [][]*pb.Scalar{{empty, {Type: floating, Value: null.Value}}}, 1, false},
		{"Error: another required field contains NULL", [][]*pb.Scalar{{null, empty}}, 0, true},
	}
	for _, test := range tests {
		target := typ
		if len(test.rows) != 0 {
			target = test.rows[0][1].Type
		}
		fields[1].Type = target
		tb.Schema, err = model.FreezeSchema(ctx, &pb.Schema{Fields: fields})
		if err != nil {
			t.Fatal(test.name, err)
		}
		b := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "X", Type: typ}, {Label: "x", Type: target}}}}
		for _, row := range test.rows {
			b.Rows = append(b.Rows, &pb.Row{Values: row})
		}
		batch, err := model.FreezeBatch(ctx, b)
		if err != nil {
			t.Fatal(err)
		}
		stmt, err := c.NotNullRows(ctx, model.NewConstraintKey(tb.ID, r.ID()), tb.Immutable(), batch)
		if test.wantErr {
			if errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT || stmt.Query.IsSafe() {
				t.Errorf("%s: expected invalid input and no query, got %v", test.name, err)
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		var n int64
		checkLocalRejection(t, test.name, native.CheckInput{Database: db, Compiler: c, Key: model.NewConstraintKey(tb.ID, r.ID()), Table: tb.Immutable(), Batch: batch}, test.want)
		if err := db.QueryRow(ctx, stmt.Query, stmt.Args.Copy()...).Scan(&n); err != nil || n != test.want {
			t.Errorf("%s: count %d, want %d: %v", test.name, n, test.want, err)
		}
	}
}

// TestCheckCollation compares two nullable string fields under a nonbinary session default. Ordinary comparisons
// admit UNKNOWN, whereas null-safe comparisons return TRUE or FALSE even when exactly one operand is NULL.
func TestCheckCollation(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := openMemory(t)
	if _, err := db.Exec(ctx, safe.NewSafe("SET default_collation = 'nocase'")); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, safe.NewSafe("CREATE TABLE _if_t0(_if_f1 VARCHAR COLLATE NOCASE, _if_f2 VARCHAR COLLATE NOACCENT)")); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, safe.NewSafe("INSERT INTO _if_t0 VALUES ('A','a'), ('B','b'), ('',''), (NULL,'a'), (NULL,NULL)")); err != nil {
		t.Fatal(err)
	}
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_STRING}}
	s, err := model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{{Id: 1, Name: "a", Type: typ}, {Id: 2, Name: "b", Type: typ}}})
	if err != nil {
		t.Fatal(err)
	}
	b := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "a", Type: typ}, {Label: "b", Type: typ}}}}
	txt := func(v string) *pb.Scalar { return &pb.Scalar{Type: typ, Value: &pb.Scalar_Text{Text: v}} }
	null := &pb.Scalar{Type: typ, Value: &pb.Scalar_Null{Null: &pb.Null{}}}
	for _, pair := range [][]*pb.Scalar{{txt("A"), txt("a")}, {txt("B"), txt("b")}, {txt(""), txt("")}, {null, txt("a")}, {null, null}} {
		b.Rows = append(b.Rows, &pb.Row{Values: pair})
	}
	batch, err := model.FreezeBatch(ctx, b)
	if err != nil {
		t.Fatal(err)
	}
	var args []*pb.Expression
	for _, id := range []int32{1, 2} {
		args = append(args, &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: id}}}})
	}
	c, err := compile.New(ctx, compile.Limits{Depth: 8, Nodes: 16})
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name string
		op   pb.Function
		want int64
	}{
		{"Success: equal", pb.Function_FUNCTION_EQUAL, 2},
		{"Success: not equal", pb.Function_FUNCTION_NOT_EQUAL, 1},
		{"Success: distinct from", pb.Function_FUNCTION_IS_DISTINCT_FROM, 2},
		{"Success: not distinct from", pb.Function_FUNCTION_IS_NOT_DISTINCT_FROM, 3},
	}
	for _, test := range tests {
		e := &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: test.op, Arguments: args}}}
		r, err := model.FreezeConstraint(ctx, &pb.Constraint{Id: "00000000-0000-4000-8000-000000000009", Name: "rule",
			Definition: &pb.Constraint_Check{Check: &pb.CheckConstraint{Predicate: e}}})
		if err != nil {
			t.Fatal(err)
		}
		tb := model.Table{ID: model.TableID{1}, Name: model.NewTableName("ns", "t"), Metadata: model.ObjectRef{Location: "fixture-only"},
			Schema: s, Constraints: []model.Constraint{r}}
		n, err := native.CountCheck(ctx, native.CheckInput{Database: db, Compiler: c, Table: tb.Immutable(), Key: model.NewConstraintKey(tb.ID, r.ID()), Batch: batch})
		if err != nil || n != test.want {
			t.Fatalf("%s: got %d, want %d: %v", test.name, n, test.want, err)
		}
		stmt, err := c.Check(ctx, model.NewConstraintKey(tb.ID, r.ID()), r, engine.Binding{
			Table: tb.ID, Schema: s, Alias: "_if_t0", Metadata: tb.Metadata, FieldNames: immutable.NewMap(map[int32]string{1: "_if_f1", 2: "_if_f2"}),
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := db.QueryRow(ctx, stmt.Query, stmt.Args.Copy()...).Scan(&n); err != nil || n != test.want {
			t.Fatalf("%s: bound columns with different collations: got %d, want %d: %v", test.name, n, test.want, err)
		}
	}
}

// TestIsolatedBindings registers the same physical names in two simultaneously open native databases.
// It checks exact-case and ID lookup by position on a sorted page; the native tables are fixtures, not Iceberg scans.
func TestIsolatedBindings(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_STRING}}
	schema, err := model.FreezeSchema(ctx, &pb.Schema{Id: 1, Fields: []*pb.Field{{Id: 7, Name: "X", Type: typ}, {Id: 3, Name: "x", Type: typ}}})
	if err != nil {
		t.Fatal(err)
	}
	id, err := model.ParseTableID(ctx, "00000000-0000-4000-8000-000000000007")
	if err != nil {
		t.Fatal(err)
	}
	const name = `orders" raw`
	q := &pb.QueryPlan{From: &pb.Relation{Source: &pb.Relation_Table{Table: &pb.Scan{Table: &pb.TableIdentifier{Namespace: "sales", Name: name}}}}}
	for _, ref := range []*pb.ColumnReference{
		{Column: &pb.ColumnReference_Name{Name: "x"}},
		{Column: &pb.ColumnReference_Name{Name: "X"}},
		{Column: &pb.ColumnReference_FieldId{FieldId: 3}},
	} {
		q.Select = append(q.Select, &pb.Projection{Expression: &pb.Expression{Node: &pb.Expression_Column{Column: ref}}, Label: "same"})
	}
	limit := uint64(1)
	q.OrderBy = []*pb.Ordering{{Expression: q.Select[0].Expression, Direction: pb.Direction_DIRECTION_DESCENDING}}
	q.Limit, q.Offset = &limit, 1
	plan, err := model.FreezeQuery(ctx, q)
	if err != nil {
		t.Fatal(err)
	}
	c, err := compile.New(ctx, compile.Limits{Depth: 8, Nodes: 16})
	if err != nil {
		t.Fatal(err)
	}
	stmt, err := c.Query(ctx, compile.QueryArgs{Plan: plan, Bindings: immutable.NewSlice([]engine.Binding{{
		Table: id, Name: model.NewTableName("sales", name), Schema: schema, LogicalAlias: name, Alias: "_if_t0",
		FieldNames: immutable.NewMap(map[int32]string{7: "_if_f7", 3: "_if_f3"}), Metadata: model.ObjectRef{Location: "fixture-only"},
	}})})
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name         string
		db           *sqldb.DB
		lower, upper string
	}{
		{"Success: first database", openMemory(t), "lower one", "upper one"},
		{"Success: second database", openMemory(t), "lower two", "upper two"},
	}
	for _, test := range tests {
		if _, err := test.db.Exec(ctx, safe.NewSafe("CREATE TABLE _if_t0(_if_f7 VARCHAR, _if_f3 VARCHAR)")); err != nil {
			t.Fatalf("%s: create: %v", test.name, err)
		}
		if _, err := test.db.Exec(ctx, safe.NewSafe("INSERT INTO _if_t0 VALUES ('last', 'a'), (?, ?), ('first', NULL)"), test.upper, test.lower); err != nil {
			t.Fatalf("%s: insert: %v", test.name, err)
		}
	}
	for _, test := range tests {
		var lower, upper, byID string
		err := test.db.QueryRow(ctx, stmt.Query, stmt.Args.Copy()...).Scan(&lower, &upper, &byID)
		if err != nil || lower != test.lower || upper != test.upper || byID != lower {
			t.Errorf("%s: got %q, %q, %q, %v", test.name, lower, upper, byID, err)
		}
	}
}
