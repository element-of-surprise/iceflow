package duckdb_test

import (
	"encoding/json"
	"math"
	"slices"
	"strings"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/engine/duckdb"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/element-of-surprise/iceflow/service/testing/adapter"
	"github.com/gostdlib/base/values/sizes"
	"github.com/gostdlib/db/safe"
	pg "github.com/pganalyze/pg_query_go/v6"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// TestMaterializedJoin executes compiled inner and outer equijoins of two case-distinct tables whose fields share IDs and
// differ only in name case, under a native NOCASE default collation and beside native tables named like the
// generated relations. Duplicate keys must multiply, only null-safe equality may match NULLs, and strings match only
// as exact binary values. Fixed binary keys require equal widths and decimal keys require equal precision and scale.
// Each successful native result must fit its frozen plan's known output row and direct call constraints.
// Joined filters compare exact signed coefficients or unsigned fixed bytes without matching NULLs.
// Typed literals preserve all coefficient digits and fixed bytes in filtering and projection.
// One full join runs a serialized PostgreSQL read action through the fixture translator before native execution.
// A keyless NATURAL FULL join translated with a column alias preserves a left row against an empty right input.
// A self-join over one frozen batch distinguishes case-sensitive bindings and retains every duplicate-key pairing.
// DISTINCT on the projected string pair must eliminate duplicates but preserve case even under NOCASE. Ordering a
// distinct merged FULL join key retains unmatched values from either side and never substitutes the reversed pair.
// A projected null test sees the null extension of a required input field before duplicate elimination.
// A left-side ON null test instead sees the stored value before deciding whether to preserve an unmatched row.
// Whole-join counts retain duplicate matches, skip NULL arguments and return a row of zeros on empty input.
// Null tests on joined aggregates produce Boolean results even on empty input. DISTINCT ordering must repeat the test.
// Groups with equal counts collapse under SELECT DISTINCT before ordering and pagination.
// DISTINCT on a grouped field's null test collapses non-NULL groups while retaining an outer-extended NULL group.
// Extrema preserve exact key types and INT32 sums widen before returning duplicate contributions.
// With no matching pairs, an ordinary decimal field sum counts only its own side's preserved values.
// A wrong table, an uncoerced key type, a worst-case pair count over the fixed profile and
// a result one byte over the caller's limit must each return no batch.
func TestMaterializedJoin(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := openMemory(t)
	for _, stmt := range []safe.Query{
		safe.NewSafe("SET default_collation = 'nocase'"),
		safe.NewSafe("CREATE TABLE _if_t0 AS SELECT 1::BIGINT AS _if_f1, 'a' AS _if_f2, 99::INTEGER AS _if_f3"),
		safe.NewSafe("CREATE TABLE _if_t1 AS SELECT 1::BIGINT AS _if_f1, 'a' AS _if_f2, 99::INTEGER AS _if_f3"),
	} {
		if _, err := db.Exec(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	c, err := compile.New(ctx, compile.Limits{Depth: 8, Nodes: 64})
	if err != nil {
		t.Fatal(err)
	}
	prim := func(p pb.PrimitiveType) *pb.DataType { return &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: p}} }
	i64, i32, str := prim(pb.PrimitiveType_PRIMITIVE_TYPE_INT64), prim(pb.PrimitiveType_PRIMITIVE_TYPE_INT32), prim(pb.PrimitiveType_PRIMITIVE_TYPE_STRING)
	table := func(id, name string, fields ...*pb.Field) model.ImTable {
		tid, err := model.ParseTableID(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		s, err := model.FreezeSchema(ctx, &pb.Schema{Fields: fields})
		if err != nil {
			t.Fatal(err)
		}
		var tab model.ImTable
		tab = tab.SetID(tid)
		tab = tab.SetName(model.NewTableName("fixture", name))
		tab = tab.SetSchema(s)
		return tab.SetMetadata(model.ObjectRef{Location: "fixture-only"})
	}
	leftFields := []*pb.Field{{Id: 1, Name: "id", Type: i64, Required: true}, {Id: 2, Name: "Key", Type: str}, {Id: 3, Name: "n", Type: i32}}
	rightFields := []*pb.Field{{Id: 1, Name: "id", Type: i64}, {Id: 2, Name: "key", Type: str}, {Id: 3, Name: "qty", Type: i32}}
	orders := table("00000000-0000-4000-8000-000000000001", "orders", leftFields...)
	upper := table("00000000-0000-4000-8000-000000000002", "Orders", rightFields...)
	other := table("00000000-0000-4000-8000-000000000003", "other", rightFields...)
	n := func(v int64) *pb.Scalar { return &pb.Scalar{Type: i64, Value: &pb.Scalar_Integer{Integer: v}} }
	q := func(v int64) *pb.Scalar { return &pb.Scalar{Type: i32, Value: &pb.Scalar_Integer{Integer: v}} }
	s := func(v string) *pb.Scalar { return &pb.Scalar{Type: str, Value: &pb.Scalar_Text{Text: v}} }
	null := func(typ *pb.DataType) *pb.Scalar {
		return &pb.Scalar{Type: typ, Value: &pb.Scalar_Null{Null: &pb.Null{}}}
	}
	batch := func(fields []*pb.Field, rows ...[]*pb.Scalar) model.Batch {
		b := &pb.Batch{Schema: &pb.ResultSchema{}}
		for _, f := range fields {
			b.Schema.Columns = append(b.Schema.Columns, &pb.ResultColumn{Label: f.Name, Type: f.Type})
		}
		for _, r := range rows {
			b.Rows = append(b.Rows, &pb.Row{Values: r})
		}
		frozen, err := model.FreezeBatch(ctx, b)
		if err != nil {
			t.Fatal(err)
		}
		return frozen
	}
	left := batch(leftFields, []*pb.Scalar{n(1), s("a"), q(1)}, []*pb.Scalar{n(1), s("A"), q(2)},
		[]*pb.Scalar{n(2), null(str), q(3)}, []*pb.Scalar{n(3), s("b"), q(4)})
	right := batch(rightFields, []*pb.Scalar{n(1), s("a"), q(10)}, []*pb.Scalar{n(1), s("a"), q(11)},
		[]*pb.Scalar{null(i64), s("A"), q(12)}, []*pb.Scalar{n(2), null(str), q(13)}, []*pb.Scalar{n(4), s("b"), null(i32)})
	var wide, wider [][]*pb.Scalar
	for i := range 65 {
		wide = append(wide, []*pb.Scalar{n(int64(i)), s("k"), q(int64(i))})
	}
	for i := range 64 {
		wider = append(wider, []*pb.Scalar{n(int64(i)), s("k"), q(int64(i))})
	}
	ref := func(binding string, id int32) *pb.Expression {
		return &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Binding: binding, Column: &pb.ColumnReference_FieldId{FieldId: id}}}}
	}
	named := func(binding, name string) *pb.Expression {
		return &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Binding: binding, Column: &pb.ColumnReference_Name{Name: name}}}}
	}
	call := func(f pb.Function, args ...*pb.Expression) *pb.Expression {
		return &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: f, Arguments: args}}}
	}
	scan := func(name, alias string) *pb.Relation {
		return &pb.Relation{Source: &pb.Relation_Table{Table: &pb.Scan{Table: &pb.TableIdentifier{Namespace: "fixture", Name: name}, Alias: alias}}}
	}
	// plan joins orders (L) with Orders (R) on and projects L.n, L.Key, R.key and R.qty ordered by L.n, then R.qty.
	plan := func(l, r string, on *pb.Expression, filter *pb.Expression) model.Query {
		asc := func(e *pb.Expression) *pb.Ordering {
			return &pb.Ordering{Expression: e, Direction: pb.Direction_DIRECTION_ASCENDING, Nulls: pb.NullOrder_NULL_ORDER_LAST}
		}
		lb, rb := "orders", "Orders"
		if l != "" {
			lb, rb = l, r
		}
		wire := &pb.QueryPlan{
			From: &pb.Relation{Source: &pb.Relation_Join{Join: &pb.Join{Kind: pb.JoinKind_JOIN_KIND_INNER,
				Left: scan("orders", l), Right: scan("Orders", r), Predicate: on}}},
			Select: []*pb.Projection{{Expression: ref(lb, 3), Label: "n"}, {Expression: named(lb, "Key"), Label: "key"},
				{Expression: named(rb, "key"), Label: "key"}, {Expression: ref(rb, 3), Label: "qty"}},
			Filter:  filter,
			OrderBy: []*pb.Ordering{asc(ref(lb, 3)), asc(ref(rb, 3))},
		}
		frozen, err := model.FreezeQuery(ctx, wire)
		if err != nil {
			t.Fatal(err)
		}
		return frozen
	}
	byID := call(pb.Function_FUNCTION_EQUAL, ref("orders", 1), ref("Orders", 1))
	self, err := pg.Parse(`SELECT src.n,"SRC".n FROM orders src JOIN orders "SRC" ON src.id="SRC".id ORDER BY 1,2`)
	if err != nil {
		t.Fatal(err)
	}
	description := &pb.TableInfo{Table: &pb.TableIdentifier{Namespace: "fixture", Name: "orders"}, Schema: &pb.Schema{Fields: leftFields}}
	selfPlan, err := adapter.JoinedProjection(ctx, self.Stmts[0].Stmt, description, description)
	if err != nil {
		t.Fatal(err)
	}
	selfWant := batch([]*pb.Field{leftFields[2], leftFields[2]}, []*pb.Scalar{q(1), q(1)}, []*pb.Scalar{q(1), q(2)},
		[]*pb.Scalar{q(2), q(1)}, []*pb.Scalar{q(2), q(2)}, []*pb.Scalar{q(3), q(3)}, []*pb.Scalar{q(4), q(4)}).Wire()
	byKey := call(pb.Function_FUNCTION_EQUAL, named("orders", "Key"), named("Orders", "key"))
	merged := plan("", "", byID, nil).Wire()
	merged.From.GetJoin().Kind = pb.JoinKind_JOIN_KIND_FULL
	key := call(pb.Function_FUNCTION_COALESCE, ref("orders", 1), ref("Orders", 1))
	merged.Select = []*pb.Projection{{Label: "id", Expression: key}}
	merged.OrderBy = merged.OrderBy[:1]
	merged.OrderBy[0].Expression = key
	mergedPlan, err := model.FreezeQuery(ctx, merged)
	if err != nil {
		t.Fatal(err)
	}
	mergedWant := batch([]*pb.Field{{Name: "id", Type: i64}}, []*pb.Scalar{n(1)}, []*pb.Scalar{n(1)},
		[]*pb.Scalar{n(1)}, []*pb.Scalar{n(1)}, []*pb.Scalar{n(2)}, []*pb.Scalar{n(3)}, []*pb.Scalar{n(4)}, []*pb.Scalar{null(i64)}).Wire()
	constants := mergedPlan.Wire()
	constants.Distinct, constants.OrderBy = true, nil
	constants.Select = []*pb.Projection{
		{Label: "v", Expression: &pb.Expression{Node: &pb.Expression_Literal{Literal: null(str)}}},
		{Label: "v", Expression: &pb.Expression{Node: &pb.Expression_Literal{Literal: s("")}}},
	}
	constantPlan, err := model.FreezeQuery(ctx, constants)
	if err != nil {
		t.Fatal(err)
	}
	constantFields := []*pb.Field{{Name: "v", Type: str}, {Name: "v", Type: str}}
	ast, err := pg.Parse(`SELECT * FROM orders FULL JOIN "Orders" USING (id) WHERE id >= 1
		ORDER BY id DESC, "Key" COLLATE pg_catalog."C", qty`)
	if err != nil {
		t.Fatal(err)
	}
	op, err := protojson.Marshal(ast.Stmts[0].Stmt)
	if err != nil {
		t.Fatal(err)
	}
	info := func(name string, fields []*pb.Field) *pb.TableInfo {
		return &pb.TableInfo{Table: &pb.TableIdentifier{Namespace: "fixture", Name: name}, Schema: &pb.Schema{Fields: fields}}
	}
	withLiteral := func(sql string) model.Query {
		t.Helper()
		stmt, err := pg.Parse(sql)
		if err != nil {
			t.Fatal(err)
		}
		p, err := adapter.JoinedProjection(ctx, stmt.Stmts[0].Stmt, info("orders", leftFields), info("Orders", rightFields))
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	globalLiteral := withLiteral(`SELECT NULL::text AS v, count(*) AS v FROM orders JOIN "Orders" USING (id) HAVING count(*)=0 LIMIT 1`)
	groupLiteral := withLiteral(`SELECT DISTINCT ''::text AS v, count(*) AS v FROM orders JOIN "Orders" USING (id) GROUP BY orders.id ORDER BY 2`)
	literalCount := []*pb.Field{{Name: "v", Type: str}, {Name: "v", Type: i64}}
	havingLiteral := withLiteral(`SELECT ''::text AS v FROM orders JOIN "Orders" USING (id) HAVING true`)
	orderedLiteral := withLiteral(`SELECT ''::text AS v FROM orders JOIN "Orders" USING (id) ORDER BY count(*)`)
	distinctAST, err := pg.Parse(`SELECT DISTINCT id FROM orders FULL JOIN "Orders" USING (id) ORDER BY id NULLS LAST`)
	if err != nil {
		t.Fatal(err)
	}
	distinctMerged, err := adapter.JoinedProjection(ctx, distinctAST.Stmts[0].Stmt, info("orders", leftFields), info("Orders", rightFields))
	if err != nil {
		t.Fatal(err)
	}
	mergedKeys := batch([]*pb.Field{{Name: "id", Type: i64}}, []*pb.Scalar{n(1)}, []*pb.Scalar{n(2)},
		[]*pb.Scalar{n(3)}, []*pb.Scalar{n(4)}, []*pb.Scalar{null(i64)}).Wire()
	nullAST, err := pg.Parse(`SELECT DISTINCT orders.id IS NULL AS missing FROM orders FULL JOIN "Orders" USING (id) ORDER BY orders.id IS NULL`)
	if err != nil {
		t.Fatal(err)
	}
	missing, err := adapter.JoinedProjection(ctx, nullAST.Stmts[0].Stmt, info("orders", leftFields), info("Orders", rightFields))
	if err != nil {
		t.Fatal(err)
	}
	boolean := prim(pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN)
	missingWant := batch([]*pb.Field{{Name: "missing", Type: boolean}},
		[]*pb.Scalar{{Type: boolean, Value: &pb.Scalar_Boolean{Boolean: false}}},
		[]*pb.Scalar{{Type: boolean, Value: &pb.Scalar_Boolean{Boolean: true}}}).Wire()
	mergedNullAST, err := pg.Parse(`SELECT DISTINCT id IS NULL AS missing FROM orders FULL JOIN "Orders" USING (id)
		WHERE orders.id IS NULL AND "Orders".id IS NOT NULL ORDER BY id IS NULL`)
	if err != nil {
		t.Fatal(err)
	}
	groupNullAST, err := pg.Parse(`SELECT DISTINCT orders.id IS NULL AS missing FROM orders FULL JOIN "Orders" USING (id)
		GROUP BY orders.id ORDER BY missing LIMIT 2`)
	if err != nil {
		t.Fatal(err)
	}
	groupMissing, err := adapter.JoinedProjection(ctx, groupNullAST.Stmts[0].Stmt, info("orders", leftFields), info("Orders", rightFields))
	if err != nil {
		t.Fatal(err)
	}
	mergedMissing, err := adapter.JoinedProjection(ctx, mergedNullAST.Stmts[0].Stmt, info("orders", leftFields), info("Orders", rightFields))
	if err != nil {
		t.Fatal(err)
	}
	mergedMissingWant := batch([]*pb.Field{{Name: "missing", Type: boolean}},
		[]*pb.Scalar{{Type: boolean, Value: &pb.Scalar_Boolean{Boolean: false}}}).Wire()
	present := withLiteral(`SELECT DISTINCT NOT (orders.id IS NULL) AS missing FROM orders FULL JOIN "Orders" USING (id)
		WHERE orders.id IS NULL AND "Orders".id IS NOT NULL ORDER BY NOT (orders.id IS NULL)`)
	if n, ok := present.RowBound(); !ok || n != 2 {
		t.Fatalf("DISTINCT negated null test: bound (%d,%t), want (2,true)", n, ok)
	}
	presentWire := present.Wire()
	presentWire.OrderBy[0].Expression = presentWire.OrderBy[0].Expression.GetCall().Arguments[0]
	unprojected, err := model.FreezeQuery(ctx, presentWire)
	if err != nil {
		t.Fatal(err)
	}
	textKeys := mergedPlan.Wire()
	textKeys.Distinct = true
	textKeys.Select[0] = &pb.Projection{Label: "k", Expression: call(pb.Function_FUNCTION_COALESCE, named("orders", "Key"), named("Orders", "key"))}
	textKeys.OrderBy[0].Expression = call(pb.Function_FUNCTION_COALESCE, ref("orders", 2), ref("Orders", 2))
	distinctText, err := model.FreezeQuery(ctx, textKeys)
	if err != nil {
		t.Fatal(err)
	}
	mergedText := batch([]*pb.Field{{Name: "k", Type: str}}, []*pb.Scalar{s("A")}, []*pb.Scalar{s("a")}, []*pb.Scalar{s("b")}, []*pb.Scalar{null(str)}).Wire()
	textKeys.From.GetJoin().Kind = pb.JoinKind_JOIN_KIND_LEFT
	leftText, err := model.FreezeQuery(ctx, textKeys)
	if err != nil {
		t.Fatal(err)
	}
	leftTextWant := batch([]*pb.Field{{Name: "k", Type: str}}, []*pb.Scalar{s("k")}).Wire()
	reversed := distinctMerged.Wire()
	operands := reversed.OrderBy[0].Expression.GetCall().Arguments
	operands[0], operands[1] = operands[1], operands[0]
	reversedMerged, err := model.FreezeQuery(ctx, reversed)
	if err != nil {
		t.Fatal(err)
	}
	translated, err := adapter.ReadJoinedAction(ctx, "commit", []json.RawMessage{op}, info("orders", leftFields), info("Orders", rightFields))
	if err != nil {
		t.Fatal(err)
	}
	keylessSQL, err := pg.Parse(`SELECT l.n,l."Key" AS key,r.key,r.qty FROM orders l NATURAL FULL JOIN "Orders" r(other_id)`)
	if err != nil {
		t.Fatal(err)
	}
	keyless, err := adapter.JoinedProjection(ctx, keylessSQL.Stmts[0].Stmt, info("orders", leftFields), info("Orders", rightFields))
	if err != nil {
		t.Fatal(err)
	}
	translatedWant := batch([]*pb.Field{leftFields[0], leftFields[1], leftFields[2], rightFields[1], rightFields[2]},
		[]*pb.Scalar{n(4), null(str), null(i32), s("b"), null(i32)}, []*pb.Scalar{n(3), s("b"), q(4), null(str), null(i32)},
		[]*pb.Scalar{n(2), null(str), q(3), null(str), q(13)}, []*pb.Scalar{n(1), s("A"), q(2), s("a"), q(10)},
		[]*pb.Scalar{n(1), s("A"), q(2), s("a"), q(11)}, []*pb.Scalar{n(1), s("a"), q(1), s("a"), q(10)},
		[]*pb.Scalar{n(1), s("a"), q(1), s("a"), q(11)}).Wire()
	countWire := plan("", "", byID, nil).Wire()
	countWire.OrderBy = nil
	keyCount := call(pb.Function_FUNCTION_COUNT, ref("orders", 2))
	distinctCount := keyCount.CloneVT()
	distinctCount.GetCall().Distinct = true
	countWire.Select = []*pb.Projection{{Label: "rows", Expression: call(pb.Function_FUNCTION_COUNT)},
		{Label: "keys", Expression: keyCount}, {Label: "distinct", Expression: distinctCount}}
	countPlan, err := model.FreezeQuery(ctx, countWire)
	if err != nil {
		t.Fatal(err)
	}
	countFields := []*pb.Field{{Name: "rows", Type: i64}, {Name: "keys", Type: i64}, {Name: "distinct", Type: i64}}
	countWant := batch(countFields, []*pb.Scalar{n(5), n(4), n(2)}).Wire()
	emptyCount := batch(countFields, []*pb.Scalar{n(0), n(0), n(0)}).Wire()
	emptyAggregateNull := withLiteral(`SELECT max("Orders".qty) IS NULL AS missing FROM orders JOIN "Orders" USING (id)`)
	groupAggregateNull := withLiteral(`SELECT DISTINCT max("Orders".key COLLATE pg_catalog."C") IS NULL AS missing
		FROM orders JOIN "Orders" USING (id) GROUP BY orders.id ORDER BY missing`)
	opposite := groupAggregateNull.Wire()
	opposite.OrderBy[0].Expression.GetCall().Function = pb.Function_FUNCTION_IS_NOT_NULL
	oppositeTest, err := model.FreezeQuery(ctx, opposite)
	if err != nil {
		t.Fatal(err)
	}
	aggregateCompare := func(base model.Query, fn pb.Function, peer *pb.Expression) model.Query {
		wire := base.Wire()
		wire.Select[0].Expression = call(fn, wire.Select[0].Expression.GetCall().Arguments[0], peer)
		if len(wire.OrderBy) != 0 {
			wire.OrderBy[0].Expression = wire.Select[0].Expression
		}
		frozen, err := model.FreezeQuery(ctx, wire)
		if err != nil {
			t.Fatal(err)
		}
		return frozen
	}
	emptyComparison := aggregateCompare(emptyAggregateNull, pb.Function_FUNCTION_EQUAL, call(pb.Function_FUNCTION_MIN, ref("orders", 3)))
	groupComparison := aggregateCompare(groupAggregateNull, pb.Function_FUNCTION_IS_NOT_DISTINCT_FROM,
		call(pb.Function_FUNCTION_MIN, ref("orders", 2)))
	ungroupedPeer := aggregateCompare(groupAggregateNull, pb.Function_FUNCTION_EQUAL, ref("orders", 2))
	distinctWire := plan("", "", byID, nil).Wire()
	distinctWire.Select = distinctWire.Select[1:3]
	distinctWire.Distinct = true
	distinctWire.OrderBy[0].Expression, distinctWire.OrderBy[1].Expression = ref("orders", 2), ref("Orders", 2)
	distinctPlan, err := model.FreezeQuery(ctx, distinctWire)
	if err != nil {
		t.Fatal(err)
	}
	distinctWant := batch([]*pb.Field{{Name: "key", Type: str}, {Name: "key", Type: str}},
		[]*pb.Scalar{s("A"), s("a")}, []*pb.Scalar{s("a"), s("a")}, []*pb.Scalar{null(str), null(str)}).Wire()
	groupWire := distinctPlan.Wire()
	groupWire.Distinct = false
	groupWire.GroupBy = []*pb.Expression{ref("orders", 2), ref("Orders", 2)}
	groupWire.Select = append(groupWire.Select, &pb.Projection{Expression: call(pb.Function_FUNCTION_COUNT), Label: "matches"})
	groupPlan, err := model.FreezeQuery(ctx, groupWire)
	if err != nil {
		t.Fatal(err)
	}
	groupFields := []*pb.Field{{Name: "key", Type: str}, {Name: "key", Type: str}, {Name: "matches", Type: i64}}
	groupCounts := groupPlan.Wire()
	groupCounts.Distinct = true
	groupCounts.Select = groupCounts.Select[2:]
	groupCounts.OrderBy = groupCounts.OrderBy[:1]
	groupCounts.OrderBy[0].Expression = groupCounts.Select[0].Expression
	groupCounts.OrderBy[0].Direction = pb.Direction_DIRECTION_DESCENDING
	groupCounts.Offset = 1
	distinctGroups, err := model.FreezeQuery(ctx, groupCounts)
	if err != nil {
		t.Fatal(err)
	}
	groupWant := batch(groupFields, []*pb.Scalar{s("A"), s("a"), n(2)}, []*pb.Scalar{s("a"), s("a"), n(2)},
		[]*pb.Scalar{null(str), null(str), n(1)}).Wire()
	oneSide := groupPlan.Wire()
	oneSide.From.GetJoin().Kind = pb.JoinKind_JOIN_KIND_LEFT
	oneSide.GroupBy = []*pb.Expression{ref("Orders", 1)}
	oneSide.OrderBy = oneSide.OrderBy[:1]
	oneSide.OrderBy[0].Expression = ref("Orders", 1)
	oneSide.Select = []*pb.Projection{{Label: "key", Expression: call(pb.Function_FUNCTION_MAX, ref("Orders", 2))},
		{Label: "matches", Expression: call(pb.Function_FUNCTION_COUNT)}}
	rightGroups, err := model.FreezeQuery(ctx, oneSide)
	if err != nil {
		t.Fatal(err)
	}
	largeKey := s(strings.Repeat("x", sizes.MiB))
	rightGroupsWant := batch(groupFields[1:], []*pb.Scalar{largeKey, n(2)}, []*pb.Scalar{null(str), n(2)}).Wire()
	orderWire := groupPlan.Wire()
	orderWire.OrderBy[0].Expression = call(pb.Function_FUNCTION_MAX, ref("orders", 2))
	orderWire.OrderBy[0].Direction = pb.Direction_DIRECTION_DESCENDING
	extremaOrder, err := model.FreezeQuery(ctx, orderWire)
	if err != nil {
		t.Fatal(err)
	}
	groupWire.Having = call(pb.Function_FUNCTION_IS_DISTINCT_FROM, ref("orders", 2), ref("Orders", 2))
	groupFilter, err := model.FreezeQuery(ctx, groupWire)
	if err != nil {
		t.Fatal(err)
	}
	outerPlan := func(kind pb.JoinKind) model.Query {
		wire := plan("", "", byKey, nil).Wire()
		wire.From.GetJoin().Kind = kind
		frozen, err := model.FreezeQuery(ctx, wire)
		if err != nil {
			t.Fatal(err)
		}
		return frozen
	}
	leftPlan := outerPlan(pb.JoinKind_JOIN_KIND_LEFT)
	lit := func(v *pb.Scalar) *pb.Expression { return &pb.Expression{Node: &pb.Expression_Literal{Literal: v}} }
	aggWire := leftPlan.Wire()
	aggWire.OrderBy = nil
	aggWire.Select = []*pb.Projection{{Label: "min", Expression: call(pb.Function_FUNCTION_MIN, ref("orders", 2))},
		{Label: "max", Expression: call(pb.Function_FUNCTION_MAX, ref("orders", 2))},
		{Label: "sum", Expression: call(pb.Function_FUNCTION_SUM, ref("orders", 3))},
		{Label: "perRow", Expression: call(pb.Function_FUNCTION_SUM, lit(q(-2)))}}
	aggPlan, err := model.FreezeQuery(ctx, aggWire)
	if err != nil {
		t.Fatal(err)
	}
	aggWant := func(typ *pb.DataType, lo, hi, sum, perRow *pb.Scalar) *pb.Batch {
		return batch([]*pb.Field{{Name: "min", Type: typ}, {Name: "max", Type: typ}, {Name: "sum", Type: i64}, {Name: "perRow", Type: i64}},
			[]*pb.Scalar{lo, hi, sum, perRow}).Wire()
	}
	either := outerPlan(pb.JoinKind_JOIN_KIND_FULL).Wire()
	either.From.GetJoin().Predicate = call(pb.Function_FUNCTION_OR, byID, byKey)
	fullEither, err := model.FreezeQuery(ctx, either)
	if err != nil {
		t.Fatal(err)
	}
	both := call(pb.Function_FUNCTION_AND, call(pb.Function_FUNCTION_EQUAL, ref("X", 1), ref("x", 1)),
		call(pb.Function_FUNCTION_EQUAL, named("x", "key"), named("X", "Key")))
	nullSafeBoth := both.CloneVT()
	nullSafeBoth.GetCall().Arguments[1].GetCall().Function = pb.Function_FUNCTION_IS_NOT_DISTINCT_FROM
	above := call(pb.Function_FUNCTION_GREATER, ref("x", 3), &pb.Expression{Node: &pb.Expression_Literal{Literal: q(10)}})
	result := func(rows ...[]*pb.Scalar) *pb.Batch {
		b := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "n", Type: i32}, {Label: "key", Type: str},
			{Label: "key", Type: str}, {Label: "qty", Type: i32}}}}
		for _, r := range rows {
			b.Rows = append(b.Rows, &pb.Row{Values: r})
		}
		return b
	}
	byIDWant := result([]*pb.Scalar{q(1), s("a"), s("a"), q(10)}, []*pb.Scalar{q(1), s("a"), s("a"), q(11)},
		[]*pb.Scalar{q(2), s("A"), s("a"), q(10)}, []*pb.Scalar{q(2), s("A"), s("a"), q(11)}, []*pb.Scalar{q(3), null(str), null(str), q(13)})
	fixed := &pb.DataType{Kind: &pb.DataType_FixedBytes{FixedBytes: 2}}
	retype := func(fields []*pb.Field, typ *pb.DataType) []*pb.Field {
		f := slices.Clone(fields)
		f[1] = f[1].CloneVT()
		f[1].Type = typ
		return f
	}
	lf, rf := retype(leftFields, fixed), retype(rightFields, fixed)
	ft := table(orders.GetID().String(), "orders", lf...)
	bin := func(v byte) *pb.Scalar {
		return &pb.Scalar{Type: fixed, Value: &pb.Scalar_Binary{Binary: []byte{0, v}}}
	}
	fl := batch(lf, []*pb.Scalar{n(1), bin(0xff), q(1)}, []*pb.Scalar{n(1), bin(0), q(2)}, []*pb.Scalar{n(2), null(fixed), q(3)})
	fr := compile.RowsSource{Table: table(upper.GetID().String(), "Orders", rf...), Batch: batch(rf,
		[]*pb.Scalar{n(7), bin(0xff), q(10)}, []*pb.Scalar{n(8), bin(0xff), q(11)}, []*pb.Scalar{n(9), null(fixed), q(12)})}
	fixedWant := result([]*pb.Scalar{q(1), bin(0xff), bin(0xff), q(10)}, []*pb.Scalar{q(1), bin(0xff), bin(0xff), q(11)},
		[]*pb.Scalar{q(2), bin(0), null(fixed), null(i32)}, []*pb.Scalar{q(3), null(fixed), null(fixed), null(i32)})
	fixedWant.Schema.Columns[1].Type, fixedWant.Schema.Columns[2].Type = fixed, fixed
	decimal := func(p, s uint32) *pb.DataType {
		return &pb.DataType{Kind: &pb.DataType_Decimal{Decimal: &pb.DecimalType{Precision: p, Scale: s}}}
	}
	d := decimal(38, 4)
	sumWire := plan("", "", byID, nil).Wire()
	sumWire.Select = []*pb.Projection{{Label: "integer", Expression: call(pb.Function_FUNCTION_SUM, ref("orders", 1))},
		{Label: "scaled", Expression: call(pb.Function_FUNCTION_SUM, ref("orders", 2))},
		{Label: "per_match", Expression: call(pb.Function_FUNCTION_SUM, lit(n(math.MaxInt64)))}}
	sumWire.OrderBy = nil
	wideSum, err := model.FreezeQuery(ctx, sumWire)
	if err != nil {
		t.Fatal(err)
	}
	scaled := decimal(37, 4)
	sumLeft := retype(leftFields, scaled)
	sumFields := []*pb.Field{{Name: "integer", Type: decimal(38, 0)}, {Name: "scaled", Type: d}, {Name: "per_match", Type: decimal(38, 0)}}
	sumWant := batch(sumFields, []*pb.Scalar{
		{Type: sumFields[0].Type, Value: &pb.Scalar_Decimal{Decimal: "-18446744073709551616"}},
		{Type: d, Value: &pb.Scalar_Decimal{Decimal: "-19999999999999999999999999999999999998"}},
		{Type: sumFields[2].Type, Value: &pb.Scalar_Decimal{Decimal: "18446744073709551614"}},
	}).Wire()
	coeff := func(v string) *pb.Scalar { return &pb.Scalar{Type: d, Value: &pb.Scalar_Decimal{Decimal: v}} }
	match, neighbor := coeff("-99999999999999999999999999999999999999"), coeff("-99999999999999999999999999999999999998")
	crossSum := func(binding string, distinct bool) model.Query {
		wire := wideSum.Wire()
		wire.From.GetJoin().Kind, wire.From.GetJoin().Predicate = pb.JoinKind_JOIN_KIND_CROSS, nil
		sum := call(pb.Function_FUNCTION_SUM, ref(binding, 2))
		sum.GetCall().Distinct = distinct
		wire.Select = []*pb.Projection{{Label: "scaled", Expression: sum}}
		plan, err := model.FreezeQuery(ctx, wire)
		if err != nil {
			t.Fatal(err)
		}
		return plan
	}
	constantSum := func(kind pb.JoinKind) model.Query {
		wire := wideSum.Wire()
		wire.From.GetJoin().Kind = kind
		wire.From.GetJoin().Predicate = lit(&pb.Scalar{Type: boolean, Value: &pb.Scalar_Boolean{Boolean: false}})
		wire.Select = []*pb.Projection{{Label: "scaled", Expression: call(pb.Function_FUNCTION_SUM, lit(match))}}
		frozen, err := model.FreezeQuery(ctx, wire)
		if err != nil {
			t.Fatal(err)
		}
		return frozen
	}
	unmatchedSum := func(kind pb.JoinKind, binding string) model.Query {
		wire := constantSum(kind).Wire()
		wire.Select[0].Expression.GetCall().Arguments[0] = ref(binding, 2)
		frozen, err := model.FreezeQuery(ctx, wire)
		if err != nil {
			t.Fatal(err)
		}
		return frozen
	}
	onNull := func(kind pb.JoinKind, cmp pb.Function) model.Query {
		wire := constantSum(kind).Wire()
		wire.From.GetJoin().Predicate = call(cmp, ref("orders", 2), lit(null(d)))
		frozen, err := model.FreezeQuery(ctx, wire)
		if err != nil {
			t.Fatal(err)
		}
		return frozen
	}
	filteredSum := constantSum(pb.JoinKind_JOIN_KIND_LEFT).Wire()
	filteredSum.Filter = lit(null(boolean))
	nullFilteredSum, err := model.FreezeQuery(ctx, filteredSum)
	if err != nil {
		t.Fatal(err)
	}
	dlf, drf := retype(leftFields, d), retype(rightFields, d)
	dt := table(orders.GetID().String(), "orders", dlf...)
	dl := batch(dlf, []*pb.Scalar{n(1), match, q(1)}, []*pb.Scalar{n(2), neighbor, q(2)})
	dr := compile.RowsSource{Table: table(upper.GetID().String(), "Orders", drf...), Batch: batch(drf, []*pb.Scalar{n(7), match, q(10)})}
	decimalWant := result([]*pb.Scalar{q(1), match, match, q(10)}, []*pb.Scalar{q(2), neighbor, null(d), null(i32)})
	decimalWant.Schema.Columns[1].Type, decimalWant.Schema.Columns[2].Type = d, d
	filteredPair := func(op pb.Function) model.Query {
		p := plan("", "", byKey, call(op, named("orders", "Key"), named("Orders", "key"))).Wire()
		p.From.GetJoin().Kind, p.From.GetJoin().Predicate = pb.JoinKind_JOIN_KIND_CROSS, nil
		frozen, err := model.FreezeQuery(ctx, p)
		if err != nil {
			t.Fatal(err)
		}
		return frozen
	}
	decimalGreater := result([]*pb.Scalar{q(2), neighbor, match, q(10)})
	decimalGreater.Schema = decimalWant.Schema
	exactWire := filteredPair(pb.Function_FUNCTION_GREATER).Wire()
	exactWire.Filter = call(pb.Function_FUNCTION_GREATER, ref("orders", 2), lit(match))
	exactWire.Select = []*pb.Projection{{Label: "id", Expression: ref("orders", 1)}, {Label: "threshold", Expression: lit(match)},
		{Label: "bytes", Expression: lit(bin(0xff))}, {Label: "absent", Expression: lit(null(d))}}
	exactPlan, err := model.FreezeQuery(ctx, exactWire)
	if err != nil {
		t.Fatal(err)
	}
	exactWant := batch([]*pb.Field{{Name: "id", Type: i64}, {Name: "threshold", Type: d}, {Name: "bytes", Type: fixed}, {Name: "absent", Type: d}},
		[]*pb.Scalar{n(2), match, bin(0xff), null(d)}).Wire()
	groupExactWire := exactPlan.Wire()
	groupExactWire.Filter, groupExactWire.OrderBy = nil, nil
	groupExactWire.GroupBy = []*pb.Expression{ref("orders", 2)}
	groupExactWire.Select = []*pb.Projection{{Label: "key", Expression: ref("orders", 2)},
		{Label: "marker", Expression: call(pb.Function_FUNCTION_MAX, lit(bin(0xff)))}}
	groupExactWire.Having = call(pb.Function_FUNCTION_AND,
		call(pb.Function_FUNCTION_GREATER, call(pb.Function_FUNCTION_MIN, ref("orders", 2)), lit(match)),
		call(pb.Function_FUNCTION_LESS, ref("orders", 2), lit(coeff("0"))))
	groupExact, err := model.FreezeQuery(ctx, groupExactWire)
	if err != nil {
		t.Fatal(err)
	}
	groupExactWant := batch([]*pb.Field{{Name: "key", Type: d}, {Name: "marker", Type: fixed}}, []*pb.Scalar{neighbor, bin(0xff)}).Wire()
	groupExactLeft := batch(dlf, []*pb.Scalar{n(1), match, q(1)}, []*pb.Scalar{n(2), neighbor, q(2)},
		[]*pb.Scalar{n(3), coeff("0"), q(3)}, []*pb.Scalar{n(4), null(d), q(4)})
	groupSum := func(binding, name string, distinct bool) model.Query {
		p := groupExact.Wire()
		p.Having = nil
		sum := call(pb.Function_FUNCTION_SUM, named(binding, name))
		sum.GetCall().Distinct = distinct
		p.Select = []*pb.Projection{{Label: "scaled", Expression: sum}}
		p.OrderBy = []*pb.Ordering{{Expression: p.GroupBy[0], Direction: pb.Direction_DIRECTION_ASCENDING, Nulls: pb.NullOrder_NULL_ORDER_LAST}}
		frozen, err := model.FreezeQuery(ctx, p)
		if err != nil {
			t.Fatal(err)
		}
		return frozen
	}
	groupPeers := compile.RowsSource{Table: dr.Table, Batch: batch(drf, []*pb.Scalar{n(7), match, q(10)}, []*pb.Scalar{n(8), neighbor, q(11)})}
	filterSum := func(binding, name string, distinct bool, filter *pb.Expression) model.Query {
		p := groupSum(binding, name, distinct).Wire()
		p.GroupBy, p.OrderBy = nil, nil
		p.Filter = filter
		plan, err := model.FreezeQuery(ctx, p)
		if err != nil {
			t.Fatal(err)
		}
		return plan
	}
	onlyNull := call(pb.Function_FUNCTION_IS_NULL, ref("orders", 2))
	onlyMatch := call(pb.Function_FUNCTION_IS_NOT_DISTINCT_FROM, ref("orders", 2), lit(match))
	groupSumWant := batch(sumFields[1:2], []*pb.Scalar{match}, []*pb.Scalar{neighbor}, []*pb.Scalar{coeff("0")}, []*pb.Scalar{null(d)}).Wire()
	fixedLess := result([]*pb.Scalar{q(2), bin(0), bin(0xff), q(10)}, []*pb.Scalar{q(2), bin(0), bin(0xff), q(11)})
	fixedLess.Schema = fixedWant.Schema
	wideLeft := leftPlan.Wire()
	wideLeft.From.GetJoin().Predicate = &pb.Expression{Node: &pb.Expression_Literal{Literal: null(boolean)}}
	neverMatch, err := model.FreezeQuery(ctx, wideLeft)
	if err != nil {
		t.Fatal(err)
	}
	unmatchedWide := result([]*pb.Scalar{q(7), largeKey, null(str), null(i32)})
	filterEmpty := func(p model.Query) model.Query {
		wire := p.Wire()
		wire.Filter = lit(null(boolean))
		plan, err := model.FreezeQuery(ctx, wire)
		if err != nil {
			t.Fatal(err)
		}
		return plan
	}
	wideInput := batch(leftFields, []*pb.Scalar{n(1), s(strings.Repeat("x", 2*sizes.MiB)), q(7)})
	suppressGroups := func(p model.Query) model.Query {
		wire := p.Wire()
		wire.Having = lit(null(boolean))
		plan, err := model.FreezeQuery(ctx, wire)
		if err != nil {
			t.Fatal(err)
		}
		return plan
	}
	emptyExtrema := &pb.Batch{Schema: aggWant(str, null(str), null(str), null(i64), null(i64)).Schema}
	nullWire := leftPlan.Wire()
	nullWire.From.GetJoin().Predicate = call(pb.Function_FUNCTION_IS_NULL, ref("orders", 2))
	nullInput, err := model.FreezeQuery(ctx, nullWire)
	if err != nil {
		t.Fatal(err)
	}
	emptyRight := func(typ *pb.DataType) compile.RowsSource {
		f := retype(rightFields, typ)
		return compile.RowsSource{Table: table(upper.GetID().String(), "Orders", f...), Batch: batch(f)}
	}
	tests := []struct {
		name          string
		plan          model.Query
		right         compile.RowsSource
		left          model.Batch
		leftTable     model.ImTable
		bytes         int
		want          *pb.Batch
		wantErr       pb.ErrorKind
		wantPermanent bool
	}{
		{name: "Success: duplicate keys multiply and NULL keys never match", plan: plan("", "", byID, nil),
			right: compile.RowsSource{Table: upper, Batch: right}, left: left, bytes: proto.Size(byIDWant), want: byIDWant},
		{name: "Success: equality OR UNKNOWN keeps the five matching pairs and no others",
			plan: withLiteral(`SELECT count(*) AS n FROM orders JOIN "Orders" ON orders.id="Orders".id OR NULL::boolean`),
			left: left, right: compile.RowsSource{Table: upper, Batch: right}, bytes: 4096,
			want: batch([]*pb.Field{{Name: "n", Type: i64}}, []*pb.Scalar{n(5)}).Wire()},
		{name: "Success: equality AND UNKNOWN leaves one unmatched row per left row",
			plan: withLiteral(`SELECT count(*) AS n FROM orders LEFT JOIN "Orders" ON orders.id="Orders".id AND NULL::boolean`),
			left: left, right: compile.RowsSource{Table: upper, Batch: right}, bytes: 4096,
			want: batch([]*pb.Field{{Name: "n", Type: i64}}, []*pb.Scalar{n(4)}).Wire()},
		{name: "Success: nested ON keeps negation and UNKNOWN inside the outer join",
			plan: withLiteral(`SELECT l.n,r.qty FROM orders l LEFT JOIN "Orders" r
				ON (l.id=r.id OR r.qty IS NULL) AND NOT (l.n=2 OR r.qty=11) ORDER BY l.n,r.qty`),
			left: left, right: compile.RowsSource{Table: upper, Batch: right}, bytes: 4096,
			want: batch([]*pb.Field{leftFields[2], rightFields[2]}, []*pb.Scalar{q(1), q(10)}, []*pb.Scalar{q(2), null(i32)},
				[]*pb.Scalar{q(3), q(13)}, []*pb.Scalar{q(4), null(i32)}).Wire()},
		{name: "Success: LEFT ON a stored NULL matches every right row and preserves the nonmatching left row", plan: nullInput,
			left:  batch(leftFields, []*pb.Scalar{n(1), s("x"), q(1)}, []*pb.Scalar{n(2), null(str), q(2)}),
			right: compile.RowsSource{Table: upper, Batch: batch(rightFields, []*pb.Scalar{n(7), s("a"), q(10)}, []*pb.Scalar{n(8), s("b"), q(11)})},
			bytes: 4096, want: result([]*pb.Scalar{q(1), s("x"), null(str), null(i32)},
				[]*pb.Scalar{q(2), null(str), s("a"), q(10)}, []*pb.Scalar{q(2), null(str), s("b"), q(11)})},
		{name: "Success: LEFT ON NULL returns one wide preserved row at its exact byte limit", plan: neverMatch,
			right: compile.RowsSource{Table: upper, Batch: right}, left: batch(leftFields, []*pb.Scalar{n(1), largeKey, q(7)}),
			bytes: proto.Size(unmatchedWide), want: unmatchedWide},
		{name: "Success: WHERE NULL returns only the joined schema despite wide input values", plan: filterEmpty(leftPlan),
			right: compile.RowsSource{Table: upper, Batch: right}, left: wideInput, bytes: proto.Size(result()), want: result()},
		{name: "Success: WHERE NULL yields typed NULL extrema rather than two copies of the wide input", plan: filterEmpty(aggPlan),
			right: compile.RowsSource{Table: upper, Batch: right}, left: wideInput, bytes: 4096,
			want: aggWant(str, null(str), null(str), null(i64), null(i64))},
		{name: "Success: HAVING NULL delivers no row even with two wide extrema", plan: suppressGroups(aggPlan),
			right: compile.RowsSource{Table: upper, Batch: right}, left: wideInput, bytes: proto.Size(emptyExtrema), want: emptyExtrema},
		{name: "Error: HAVING NULL cannot make an overflowing input sum fit", plan: suppressGroups(constantSum(pb.JoinKind_JOIN_KIND_LEFT)),
			leftTable: dt, left: dl, right: dr, bytes: 4096, wantErr: pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION, wantPermanent: true},
		{name: "Success: FULL join orders the merged key including both unmatched sides and a NULL", plan: mergedPlan,
			right: compile.RowsSource{Table: upper, Batch: right}, left: left, bytes: proto.Size(mergedWant), want: mergedWant},
		{name: "Success: DISTINCT literal outputs retain NULL and empty text at duplicate positions", plan: constantPlan,
			right: compile.RowsSource{Table: upper, Batch: right}, left: left, bytes: 4096,
			want: batch(constantFields, []*pb.Scalar{null(str), s("")}).Wire()},
		{name: "Success: constant projection cannot manufacture a row for two empty inputs", plan: constantPlan,
			right: compile.RowsSource{Table: upper, Batch: batch(rightFields)}, left: batch(leftFields), bytes: 4096,
			want: batch(constantFields).Wire()},
		{name: "Success: empty whole join returns the leading NULL beside zero", plan: globalLiteral,
			right: compile.RowsSource{Table: upper, Batch: batch(rightFields)}, left: left, bytes: 4096,
			want: batch(literalCount, []*pb.Scalar{null(str), n(0)}).Wire()},
		{name: "Success: literal beside a global count cannot bypass HAVING", plan: globalLiteral,
			right: compile.RowsSource{Table: upper, Batch: right}, left: left, bytes: 4096, want: batch(literalCount).Wire()},
		{name: "Success: constant HAVING forms one group even over two empty inputs", plan: havingLiteral,
			right: compile.RowsSource{Table: upper, Batch: batch(rightFields)}, left: batch(leftFields), bytes: 4096,
			want: batch(literalCount[:1], []*pb.Scalar{s("")}).Wire()},
		{name: "Success: ordering count forms one group over duplicate matches", plan: orderedLiteral,
			right: compile.RowsSource{Table: upper, Batch: right}, left: left, bytes: 4096,
			want: batch(literalCount[:1], []*pb.Scalar{s("")}).Wire()},
		{name: "Success: literal repeated for each distinct group result", plan: groupLiteral,
			right: compile.RowsSource{Table: upper, Batch: right}, left: left, bytes: 4096,
			want: batch(literalCount, []*pb.Scalar{s(""), n(1)}, []*pb.Scalar{s(""), n(4)}).Wire()},
		{name: "Success: DISTINCT merged FULL join key retains unmatched sides and one NULL", plan: distinctMerged,
			right: compile.RowsSource{Table: upper, Batch: right}, left: left, bytes: proto.Size(mergedKeys), want: mergedKeys},
		{name: "Success: null extension of required left field is visible to DISTINCT", plan: missing,
			right: compile.RowsSource{Table: upper, Batch: right}, left: left, bytes: proto.Size(missingWant), want: missingWant},
		{name: "Success: merged key remains non-NULL for an unmatched non-NULL right key", plan: mergedMissing,
			right: compile.RowsSource{Table: upper, Batch: right}, left: left, bytes: proto.Size(mergedMissingWant), want: mergedMissingWant},
		{name: "Success: DISTINCT text fallback orders exact bytes under NOCASE", plan: distinctText,
			right: compile.RowsSource{Table: upper, Batch: right}, left: left, bytes: proto.Size(mergedText), want: mergedText},
		{name: "Success: preserved non-NULL keys skip a wide fallback for matched and unmatched rows", plan: leftText,
			left: batch(leftFields, wide[:4]...), right: compile.RowsSource{Table: upper, Batch: batch(rightFields, []*pb.Scalar{n(1), largeKey, q(0)})},
			bytes: proto.Size(leftTextWant), want: leftTextWant},
		{name: "Error: DISTINCT cannot order by the reversed merged operands", plan: reversedMerged,
			right: compile.RowsSource{Table: upper, Batch: right}, left: left, bytes: 4096, wantErr: pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION, wantPermanent: true},
		{name: "Success: translated full join filters and orders merged keys and preserves binary text order", plan: translated,
			right: compile.RowsSource{Table: upper, Batch: right}, left: left, bytes: 4096, want: translatedWant},
		{name: "Success: case-sensitive groups on both relations with equal field IDs", plan: groupPlan,
			right: compile.RowsSource{Table: upper, Batch: right}, left: left, bytes: proto.Size(groupWant), want: groupWant},
		{name: "Success: DISTINCT tests grouped keys after FULL join null extension", plan: groupMissing,
			right: compile.RowsSource{Table: upper, Batch: right}, left: left, bytes: proto.Size(missingWant), want: missingWant},
		{name: "Success: negated left null test is false on a right-only row", plan: present,
			right: compile.RowsSource{Table: upper, Batch: right}, left: left, bytes: proto.Size(mergedMissingWant), want: mergedMissingWant},
		{name: "Error: ordering without the projected negation is a different DISTINCT key", plan: unprojected,
			right: compile.RowsSource{Table: upper, Batch: right}, left: left, bytes: 4096, wantErr: pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION, wantPermanent: true},
		{name: "Success: wide right extremum fits once per group plus the unmatched group", plan: rightGroups, left: left,
			right: compile.RowsSource{Table: upper, Batch: batch(rightFields, []*pb.Scalar{n(1), largeKey, q(0)})},
			bytes: proto.Size(rightGroupsWant), want: rightGroupsWant},
		{name: "Success: duplicate group counts collapse before offset", plan: distinctGroups,
			right: compile.RowsSource{Table: upper, Batch: right}, left: left, bytes: 4096,
			want: batch(groupFields[2:], []*pb.Scalar{n(1)}).Wire()},
		{name: "Success: descending hidden text extremum orders a before A with NULL last", plan: extremaOrder,
			right: compile.RowsSource{Table: upper, Batch: right}, left: left, bytes: proto.Size(groupWant),
			want: batch(groupFields, groupWant.Rows[1].Values, groupWant.Rows[0].Values, groupWant.Rows[2].Values).Wire()},
		{name: "Success: grouped HAVING distinguishes letter case but not two NULLs", plan: groupFilter,
			right: compile.RowsSource{Table: upper, Batch: right}, left: left, bytes: proto.Size(groupWant),
			want: batch(groupFields, []*pb.Scalar{s("A"), s("a"), n(2)}).Wire()},
		{name: "Success: empty grouped join returns no count row", plan: groupPlan, left: left,
			right: compile.RowsSource{Table: upper, Batch: batch(rightFields)}, bytes: 4096, want: batch(groupFields).Wire()},
		{name: "Success: row, non-NULL and binary distinct counts on duplicate matches", plan: countPlan,
			right: compile.RowsSource{Table: upper, Batch: right}, left: left, bytes: proto.Size(countWant), want: countWant},
		{name: "Success: empty join extremum is NULL in the one global group", plan: emptyAggregateNull,
			right: compile.RowsSource{Table: upper, Batch: batch(rightFields)}, left: left, bytes: 4096,
			want: &pb.Batch{Schema: missingWant.Schema, Rows: missingWant.Rows[1:]}},
		{name: "Success: grouped DISTINCT orders the projected aggregate null test", plan: groupAggregateNull,
			right: compile.RowsSource{Table: upper, Batch: right}, left: left, bytes: proto.Size(missingWant), want: missingWant},
		{name: "Success: ordinary comparison of two empty extrema returns SQL NULL", plan: emptyComparison,
			right: compile.RowsSource{Table: upper, Batch: batch(rightFields)}, left: left, bytes: 4096,
			want: batch([]*pb.Field{{Name: "missing", Type: boolean}}, []*pb.Scalar{null(boolean)}).Wire()},
		{name: "Success: grouped DISTINCT orders null-safe binary text aggregate comparisons", plan: groupComparison,
			right: compile.RowsSource{Table: upper, Batch: right}, left: left, bytes: proto.Size(missingWant), want: missingWant},
		{name: "Error: aggregate comparison cannot project a peer outside the grouping keys", plan: ungroupedPeer,
			right: compile.RowsSource{Table: upper, Batch: right}, left: left, bytes: 4096, wantErr: pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION, wantPermanent: true},
		{name: "Error: opposite aggregate null test is not the DISTINCT projection", plan: oppositeTest,
			right: compile.RowsSource{Table: upper, Batch: right}, left: left, bytes: 4096, wantErr: pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION, wantPermanent: true},
		{name: "Success: one row of zero counts for an empty inner join", plan: countPlan,
			right: compile.RowsSource{Table: upper, Batch: batch(rightFields)}, left: left, bytes: proto.Size(emptyCount), want: emptyCount},
		{name: "Success: unsigned fixed extrema and a duplicated minimum INT32 sum", plan: aggPlan, leftTable: ft, right: fr,
			left:  batch(lf, []*pb.Scalar{n(1), bin(0xff), q(-1 << 31)}, []*pb.Scalar{n(2), bin(0), null(i32)}),
			bytes: 4096, want: aggWant(fixed, bin(0), bin(0xff), n(-1<<32), n(-6))},
		{name: "Success: adjacent negative decimal extrema include the unmatched left row", plan: aggPlan, leftTable: dt,
			left: dl, right: dr, bytes: 4096, want: aggWant(d, match, neighbor, n(3), n(-4))},
		{name: "Success: duplicate matches widen both sums without losing decimal scale", plan: wideSum,
			leftTable: table(orders.GetID().String(), "orders", sumLeft...),
			left:      batch(sumLeft, []*pb.Scalar{n(-1 << 63), {Type: scaled, Value: &pb.Scalar_Decimal{Decimal: "-9999999999999999999999999999999999999"}}, q(0)}),
			right:     compile.RowsSource{Table: upper, Batch: batch(rightFields, []*pb.Scalar{n(-1 << 63), s("a"), q(1)}, []*pb.Scalar{n(-1 << 63), s("b"), q(2)})},
			bytes:     proto.Size(sumWant), want: sumWant},
		{name: "Success: RIGHT ON FALSE sums a full-width literal once for its one preserved row", plan: constantSum(pb.JoinKind_JOIN_KIND_RIGHT),
			leftTable: dt, left: dl, right: dr, bytes: 4096, want: batch(sumFields[1:2], []*pb.Scalar{match}).Wire()},
		{name: "Success: RIGHT ON ordinary comparison to NULL sums once for the preserved right row",
			plan: onNull(pb.JoinKind_JOIN_KIND_RIGHT, pb.Function_FUNCTION_LESS), leftTable: dt, left: dl, right: dr,
			bytes: 4096, want: batch(sumFields[1:2], []*pb.Scalar{match}).Wire()},
		{name: "Error: RIGHT ON null-safe inequality can repeat the literal for both matches",
			plan: onNull(pb.JoinKind_JOIN_KIND_RIGHT, pb.Function_FUNCTION_IS_DISTINCT_FROM), leftTable: dt, left: dl, right: dr,
			bytes: 4096, wantErr: pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION, wantPermanent: true},
		{name: "Success: INNER ON FALSE sums no values and retains its decimal scale", plan: constantSum(pb.JoinKind_JOIN_KIND_INNER),
			leftTable: dt, left: dl, right: dr, bytes: 4096, want: batch(sumFields[1:2], []*pb.Scalar{null(d)}).Wire()},
		{name: "Error: LEFT ON FALSE still repeats the full-width literal for its two preserved rows", plan: constantSum(pb.JoinKind_JOIN_KIND_LEFT),
			leftTable: dt, left: dl, right: dr, bytes: 4096, wantErr: pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION, wantPermanent: true},
		{name: "Success: FULL ON FALSE preserves the single right amount without summing the two NULL extensions", plan: unmatchedSum(pb.JoinKind_JOIN_KIND_FULL, "Orders"),
			leftTable: dt, left: dl, right: dr, bytes: 4096, want: batch(sumFields[1:2], []*pb.Scalar{match}).Wire()},
		{name: "Success: RIGHT ON FALSE sums only NULLs from the nonpreserved left input", plan: unmatchedSum(pb.JoinKind_JOIN_KIND_RIGHT, "orders"),
			leftTable: dt, left: dl, right: compile.RowsSource{Table: dr.Table, Batch: batch(drf, []*pb.Scalar{n(7), match, q(1)}, []*pb.Scalar{n(8), neighbor, q(2)})},
			bytes: 4096, want: batch(sumFields[1:2], []*pb.Scalar{null(d)}).Wire()},
		{name: "Error: FULL ON FALSE still sums both preserved left amounts", plan: unmatchedSum(pb.JoinKind_JOIN_KIND_FULL, "orders"),
			leftTable: dt, left: dl, right: dr, bytes: 4096, wantErr: pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION, wantPermanent: true},
		{name: "Success: NULL filter removes even the preserved LEFT rows before SUM", plan: nullFilteredSum,
			leftTable: dt, left: dl, right: dr, bytes: 4096, want: batch(sumFields[1:2], []*pb.Scalar{null(d)}).Wire()},
		{name: "Success: DISTINCT counts the singleton right value once across both joined rows", plan: crossSum("Orders", true),
			leftTable: dt, left: dl, right: dr, bytes: 4096, want: batch(sumFields[1:2], []*pb.Scalar{match}).Wire()},
		{name: "Error: ordinary SUM repeats the singleton right value", plan: crossSum("Orders", false),
			leftTable: dt, left: dl, right: dr, bytes: 4096, wantErr: pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION, wantPermanent: true},
		{name: "Error: a singleton peer does not narrow DISTINCT on the two left values", plan: crossSum("orders", true),
			leftTable: dt, left: dl, right: dr, bytes: 4096, wantErr: pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION, wantPermanent: true},
		{name: "Success: empty LEFT join gives typed NULL extrema and sum", plan: aggPlan, leftTable: dt,
			left: batch(dlf), right: dr, bytes: 4096, want: aggWant(d, null(d), null(d), null(i64), null(i64))},
		{name: "Success: DISTINCT collapses projected pairs without folding case or dropping NULL", plan: distinctPlan,
			right: compile.RowsSource{Table: upper, Batch: right}, left: left, bytes: proto.Size(distinctWant), want: distinctWant},
		{name: "Success: fixed keys multiply exact matches and outer extension retains the width", plan: leftPlan,
			leftTable: ft, left: fl, right: fr, bytes: proto.Size(fixedWant), want: fixedWant},
		{name: "Success: adjacent 38-digit coefficients do not match and outer NULL retains scale", plan: leftPlan,
			leftTable: dt, left: dl, right: dr, bytes: proto.Size(decimalWant), want: decimalWant},
		{name: "Success: exact joined literals in the filter and result", plan: exactPlan,
			leftTable: dt, left: dl, right: dr, bytes: proto.Size(exactWant), want: exactWant},
		{name: "Success: compound decimal HAVING distinguishes adjacent joined groups", plan: groupExact,
			leftTable: dt, left: groupExactLeft, right: dr, bytes: proto.Size(groupExactWant), want: groupExactWant},
		{name: "Success: DISTINCT sum of a grouping field contributes one exact decimal or NULL despite repeated matches", plan: groupSum("orders", "Key", true),
			leftTable: dt, left: groupExactLeft, right: groupPeers, bytes: proto.Size(groupSumWant), want: groupSumWant},
		{name: "Error: ordinary sum repeats its wide grouping field", plan: groupSum("orders", "Key", false),
			leftTable: dt, left: groupExactLeft, right: groupPeers, bytes: 4096, wantErr: pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION, wantPermanent: true},
		{name: "Success: only NULL from the filtered binding can contribute to its sum", plan: filterSum("orders", "Key", false, onlyNull),
			leftTable: dt, left: groupExactLeft, right: groupPeers, bytes: 4096, want: batch(sumFields[1:2], []*pb.Scalar{null(d)}).Wire()},
		{name: "Error: null filter on the other binding cannot bound the sum", plan: filterSum("Orders", "key", false, onlyNull),
			leftTable: dt, left: groupExactLeft, right: groupPeers, bytes: 4096, wantErr: pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION, wantPermanent: true},
		{name: "Success: DISTINCT sum of a full-width equality key", plan: filterSum("orders", "Key", true, onlyMatch),
			leftTable: dt, left: groupExactLeft, right: groupPeers, bytes: 4096, want: batch(sumFields[1:2], []*pb.Scalar{match}).Wire()},
		{name: "Error: the other binding is not fixed by WHERE equality", plan: filterSum("Orders", "key", true, onlyMatch),
			leftTable: dt, left: groupExactLeft, right: groupPeers, bytes: 4096, wantErr: pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION, wantPermanent: true},
		{name: "Error: peer with the same field ID is not the grouping field", plan: groupSum("Orders", "key", true),
			leftTable: dt, left: groupExactLeft, right: groupPeers, bytes: 4096, wantErr: pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION, wantPermanent: true},
		{name: "Error: exact literal result exceeds the delivery budget by one byte", plan: exactPlan,
			leftTable: dt, left: dl, right: dr, bytes: proto.Size(exactWant) - 1, wantErr: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{name: "Success: joined filter orders adjacent negative 38-digit coefficients", plan: filteredPair(pb.Function_FUNCTION_GREATER),
			leftTable: dt, left: dl, right: dr, bytes: proto.Size(decimalGreater), want: decimalGreater},
		{name: "Success: joined filter orders unsigned fixed bytes and omits NULL comparisons", plan: filteredPair(pb.Function_FUNCTION_LESS),
			leftTable: ft, left: fl, right: fr, bytes: proto.Size(fixedLess), want: fixedLess},
		{name: "Error: joined filter cannot order different decimal scales", plan: filteredPair(pb.Function_FUNCTION_GREATER),
			leftTable: dt, left: dl, right: emptyRight(decimal(38, 3)), bytes: 4096,
			wantErr: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, wantPermanent: true},
		{name: "Error: decimal scale mismatch even on empty input", plan: leftPlan, leftTable: dt, left: dl,
			right: emptyRight(decimal(38, 3)), bytes: 4096, wantErr: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, wantPermanent: true},
		{name: "Error: decimal precision mismatch even on empty input", plan: leftPlan, leftTable: dt, left: dl,
			right: emptyRight(decimal(37, 4)), bytes: 4096, wantErr: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, wantPermanent: true},
		{name: "Error: unequal fixed widths on an empty right input", plan: leftPlan, leftTable: ft, left: fl,
			right: emptyRight(&pb.DataType{Kind: &pb.DataType_FixedBytes{FixedBytes: 3}}), bytes: 4096,
			wantErr: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, wantPermanent: true},
		{name: "Error: fixed keys do not coerce to variable binary", plan: leftPlan, leftTable: ft, left: fl,
			right: emptyRight(prim(pb.PrimitiveType_PRIMITIVE_TYPE_BINARY)), bytes: 4096,
			wantErr: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, wantPermanent: true},
		{name: "Success: full disjunction counts a pair matching both keys once and preserves unmatched rows",
			plan: fullEither, left: left, right: compile.RowsSource{Table: upper, Batch: batch(rightFields,
				[]*pb.Scalar{n(1), s("a"), q(10)}, []*pb.Scalar{null(i64), s("b"), q(11)}, []*pb.Scalar{null(i64), null(str), q(12)})},
			bytes: 4 * sizes.KiB, want: result([]*pb.Scalar{q(1), s("a"), s("a"), q(10)}, []*pb.Scalar{q(2), s("A"), s("a"), q(10)},
				[]*pb.Scalar{q(3), null(str), null(str), null(i32)}, []*pb.Scalar{q(4), s("b"), s("b"), q(11)},
				[]*pb.Scalar{null(i32), null(str), null(str), q(12)})},
		{name: "Error: same result one byte over the caller's limit", plan: plan("", "", byID, nil),
			right: compile.RowsSource{Table: upper, Batch: right}, left: left, bytes: proto.Size(byIDWant) - 1,
			wantErr: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{name: "Success: case-distinct string keys match only exactly despite NOCASE", plan: plan("", "", byKey, nil),
			right: compile.RowsSource{Table: upper, Batch: right}, left: left, bytes: 4 * sizes.KiB,
			want: result([]*pb.Scalar{q(1), s("a"), s("a"), q(10)}, []*pb.Scalar{q(1), s("a"), s("a"), q(11)},
				[]*pb.Scalar{q(2), s("A"), s("A"), q(12)}, []*pb.Scalar{q(4), s("b"), s("b"), null(i32)})},
		{name: "Success: conjunctive keys and a filter under case-distinct explicit aliases", plan: plan("X", "x", both, above),
			right: compile.RowsSource{Table: upper, Batch: right}, left: left, bytes: 4 * sizes.KiB,
			want: result([]*pb.Scalar{q(1), s("a"), s("a"), q(11)})},
		{name: "Success: a null-safe string component still compares non-NULL strings as binary", plan: plan("X", "x", nullSafeBoth, above),
			right: compile.RowsSource{Table: upper, Batch: right}, left: left, bytes: 4 * sizes.KiB,
			want: result([]*pb.Scalar{q(1), s("a"), s("a"), q(11)}, []*pb.Scalar{q(3), null(str), null(str), q(13)})},
		{name: "Success: nested three-field key preserves NULL-safe text and rejects partial matches",
			plan: plan("X", "x", call(pb.Function_FUNCTION_AND, nullSafeBoth, call(pb.Function_FUNCTION_EQUAL, ref("X", 3), ref("x", 3))), nil),
			right: compile.RowsSource{Table: upper, Batch: batch(rightFields, []*pb.Scalar{n(2), null(str), q(3)},
				[]*pb.Scalar{n(2), null(str), q(4)}, []*pb.Scalar{n(2), s("b"), q(3)}, []*pb.Scalar{n(1), null(str), q(3)})},
			left: left, bytes: 4 * sizes.KiB, want: result([]*pb.Scalar{q(3), null(str), null(str), q(3)})},
		{name: "Success: self-join preserves both bindings and duplicate keys", plan: selfPlan,
			right: compile.RowsSource{Table: orders, Batch: left}, left: left, bytes: 4 * sizes.KiB, want: selfWant},
		{name: "Error: shared self-join batch cannot stand in for another metadata revision", plan: selfPlan,
			right: compile.RowsSource{Table: orders.SetMetadata(model.ObjectRef{Location: "other-revision"}), Batch: left},
			left:  left, bytes: 4 * sizes.KiB, wantErr: pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION, wantPermanent: true},
		{name: "Error: shared self-join batch cannot stand in for another schema", plan: selfPlan,
			right: compile.RowsSource{Table: orders.SetSchema(upper.GetSchema()), Batch: left},
			left:  left, bytes: 4 * sizes.KiB, wantErr: pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION, wantPermanent: true},
		{name: "Success: empty right input joins nothing", plan: plan("", "", byID, nil),
			right: compile.RowsSource{Table: upper, Batch: batch(rightFields)}, left: left, bytes: 4 * sizes.KiB, want: result()},
		{name: "Success: keyless FULL join preserves the left row against an empty right side", plan: keyless,
			right: compile.RowsSource{Table: upper, Batch: batch(rightFields)}, left: batch(leftFields, []*pb.Scalar{n(4), s("A"), q(6)}),
			bytes: 4096, want: result([]*pb.Scalar{q(6), s("A"), null(str), null(i32)})},
		{name: "Success: LEFT join multiplies matches and preserves an unmatched NULL key", plan: leftPlan,
			right: compile.RowsSource{Table: upper, Batch: right}, left: left, bytes: 4 * sizes.KiB,
			want: result([]*pb.Scalar{q(1), s("a"), s("a"), q(10)}, []*pb.Scalar{q(1), s("a"), s("a"), q(11)},
				[]*pb.Scalar{q(2), s("A"), s("A"), q(12)}, []*pb.Scalar{q(3), null(str), null(str), null(i32)},
				[]*pb.Scalar{q(4), s("b"), s("b"), null(i32)})},
		{name: "Success: empty right input supplies typed NULLs for every left row", plan: leftPlan,
			right: compile.RowsSource{Table: upper, Batch: batch(rightFields)}, left: left, bytes: 4 * sizes.KiB,
			want: result([]*pb.Scalar{q(1), s("a"), null(str), null(i32)}, []*pb.Scalar{q(2), s("A"), null(str), null(i32)},
				[]*pb.Scalar{q(3), null(str), null(str), null(i32)}, []*pb.Scalar{q(4), s("b"), null(str), null(i32)})},
		{name: "Success: right join retains only the right unmatched NULL key", plan: outerPlan(pb.JoinKind_JOIN_KIND_RIGHT),
			right: compile.RowsSource{Table: upper, Batch: right}, left: left, bytes: 4 * sizes.KiB,
			want: result([]*pb.Scalar{q(1), s("a"), s("a"), q(10)}, []*pb.Scalar{q(1), s("a"), s("a"), q(11)},
				[]*pb.Scalar{q(2), s("A"), s("A"), q(12)}, []*pb.Scalar{q(4), s("b"), s("b"), null(i32)},
				[]*pb.Scalar{null(i32), null(str), null(str), q(13)})},
		{name: "Success: full join keeps each NULL key separately alongside duplicate matches", plan: outerPlan(pb.JoinKind_JOIN_KIND_FULL),
			right: compile.RowsSource{Table: upper, Batch: right}, left: left, bytes: 4 * sizes.KiB,
			want: result([]*pb.Scalar{q(1), s("a"), s("a"), q(10)}, []*pb.Scalar{q(1), s("a"), s("a"), q(11)},
				[]*pb.Scalar{q(2), s("A"), s("A"), q(12)}, []*pb.Scalar{q(3), null(str), null(str), null(i32)},
				[]*pb.Scalar{q(4), s("b"), s("b"), null(i32)}, []*pb.Scalar{null(i32), null(str), null(str), q(13)})},
		{name: "Error: right input is another table", plan: plan("", "", byID, nil),
			right: compile.RowsSource{Table: other, Batch: right}, left: left, bytes: 4 * sizes.KiB,
			wantErr: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, wantPermanent: true},
		{name: "Error: INT64 key is not coerced to an INT32 field", plan: plan("", "", call(pb.Function_FUNCTION_EQUAL, ref("orders", 1), ref("Orders", 3)), nil),
			right: compile.RowsSource{Table: upper, Batch: right}, left: left, bytes: 4 * sizes.KiB,
			wantErr: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, wantPermanent: true},
		{name: "Error: worst-case pairs exceed the fixed profile", plan: plan("", "", byID, nil),
			right: compile.RowsSource{Table: upper, Batch: batch(rightFields, wider...)}, left: batch(leftFields, wide...), bytes: 4 * sizes.MiB,
			wantErr: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED, wantPermanent: true},
	}
	for _, test := range tests {
		right := test.right
		source := test.leftTable
		if source.GetID().IsZero() {
			source = orders
		}
		got, err := duckdb.ProjectRows(ctx, duckdb.RowsProject{Database: db, Compiler: c, Bytes: int64(test.bytes),
			Rows: compile.RowsArgs{Table: source, Batch: test.left, Plan: test.plan, Right: &right}})
		if test.wantErr != 0 {
			if got.Wire() != nil || errors.Details(err).GetKind() != test.wantErr || errors.Details(err).GetPermanent() != test.wantPermanent {
				t.Errorf("%s: partial result or wrong refusal: %v", test.name, err)
			}
			continue
		}
		if err != nil || !proto.Equal(got.Wire(), test.want) {
			t.Errorf("%s: got %v, %v; want %v", test.name, got.Wire(), err, test.want)
			continue
		}
		if err := test.plan.CheckOutput(ctx, got); err != nil {
			t.Errorf("%s: valid native result refused by frozen plan: %v", test.name, err)
		}
	}
}
