package duckdb_test

import (
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	native "github.com/element-of-surprise/iceflow/service/engine/duckdb"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
)

// TestMergeExactPayload compares exact non-key payloads in a matched condition and copies the selected source cell.
func TestMergeExactPayload(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := openMemory(t)
	c, err := compile.New(ctx, compile.Limits{Nodes: 32, Depth: 6})
	if err != nil {
		t.Fatal(err)
	}
	const keyID = "00000000-0000-4000-8000-000000000008"
	key, err := model.FreezeConstraint(ctx, &pb.Constraint{Id: keyID, Name: "pk",
		Definition: &pb.Constraint_PrimaryKey{PrimaryKey: &pb.KeyConstraint{FieldIds: []int32{1}}}})
	if err != nil {
		t.Fatal(err)
	}
	id := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	decimal := &pb.DataType{Kind: &pb.DataType_Decimal{Decimal: &pb.DecimalType{Precision: 38, Scale: 4}}}
	fixed := &pb.DataType{Kind: &pb.DataType_FixedBytes{FixedBytes: 2}}
	uuidType := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_UUID}}
	instant := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ}}
	lowID, highID := [16]byte{0x7f}, [16]byte{0x80}
	for i := 1; i < len(lowID); i++ {
		lowID[i] = 0xff
	}
	col := func(binding string, id int32) *pb.Expression {
		return &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Binding: binding, Column: &pb.ColumnReference_FieldId{FieldId: id}}}}
	}
	compare := func(fn pb.Function, field int32) *pb.Expression {
		return &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: fn, Arguments: []*pb.Expression{col("target", field), col("source", field)}}}}
	}
	for _, test := range []struct {
		name      string
		low, high *pb.Scalar
	}{
		{"Success: adjacent decimal coefficients above binary64 precision",
			&pb.Scalar{Type: decimal, Value: &pb.Scalar_Decimal{Decimal: "9007199254740992"}},
			&pb.Scalar{Type: decimal, Value: &pb.Scalar_Decimal{Decimal: "9007199254740993"}}},
		{"Success: equal-width binary payloads with a common non-UTF-8 prefix",
			&pb.Scalar{Type: fixed, Value: &pb.Scalar_Binary{Binary: []byte{0xff, 0}}},
			&pb.Scalar{Type: fixed, Value: &pb.Scalar_Binary{Binary: []byte{0xff, 1}}}},
		{"Success: consecutive UUID payloads across the high bit",
			&pb.Scalar{Type: uuidType, Value: &pb.Scalar_Uuid{Uuid: lowID[:]}},
			&pb.Scalar{Type: uuidType, Value: &pb.Scalar_Uuid{Uuid: highID[:]}}},
		{"Success: adjacent pre-epoch instants indistinguishable as binary64 microseconds",
			&pb.Scalar{Type: instant, Value: &pb.Scalar_Temporal{Temporal: -(1 << 53) - 4}},
			&pb.Scalar{Type: instant, Value: &pb.Scalar_Temporal{Temporal: -(1 << 53) - 3}}},
	} {
		s, err := model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{{Id: 1, Name: "id", Type: id, Required: true},
			{Id: 2, Name: "v", Type: test.low.Type}}})
		if err != nil {
			t.Fatal(test.name, err)
		}
		table := model.Table{Name: model.NewTableName("n", "t"), ID: model.TableID{1}, Metadata: model.ObjectRef{Location: "fixture"}, Schema: s, Constraints: []model.Constraint{key}}
		batch := func(values ...*pb.Scalar) *pb.Batch {
			b := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "id", Type: id}, {Label: "v", Type: test.low.Type}}}}
			for i, v := range values {
				b.Rows = append(b.Rows, &pb.Row{Values: []*pb.Scalar{{Type: id, Value: &pb.Scalar_Integer{Integer: int64(i + 1)}}, v}})
			}
			return b
		}
		before, err := model.FreezeBatch(ctx, batch(test.low, test.high))
		if err != nil {
			t.Fatal(test.name, err)
		}
		m := &pb.Merge{Table: &pb.TableIdentifier{Namespace: "n", Name: "t"}, TargetKey: &pb.ConstraintReference{TableUuid: table.ID.String(), ConstraintId: keyID},
			Source: &pb.DataSource{Source: &pb.DataSource_Rows{Rows: batch(test.high, test.low)}}, Predicate: compare(pb.Function_FUNCTION_EQUAL, 1),
			When: []*pb.MergeWhen{{Match: pb.MatchKind_MATCH_KIND_MATCHED, Condition: compare(pb.Function_FUNCTION_LESS, 2),
				Action: &pb.MergeWhen_Update{Update: &pb.MergeUpdate{Assignments: []*pb.Assignment{{FieldId: 2, Value: col("source", 2)}}}}}}}
		after, err := native.ReadMergeCandidate(ctx, native.MergeInput{Database: db, Compiler: c, Table: table.Immutable(), Operation: m}, before)
		if err != nil || !after.Wire().EqualVT(batch(test.high, test.high)) {
			t.Errorf("%s: got %v, error %v", test.name, after.Wire(), err)
		}
	}
}

// TestMergeAssignmentImages checks simultaneous assignments against each row's own original target values,
// including a condition that requires exact source/target pairing in reverse target order, and selected
// NULL-to-required assignment refusal.
func TestMergeAssignmentImages(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := openMemory(t)
	c, err := compile.New(ctx, compile.Limits{Nodes: 16, Depth: 6})
	if err != nil {
		t.Fatal(err)
	}
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	fields := []*pb.Field{{Id: 7, Name: "a", Type: typ, Required: true}, {Id: 3, Name: "id", Type: typ, Required: true}, {Id: 8, Name: "b", Type: typ}}
	s, err := model.FreezeSchema(ctx, &pb.Schema{Fields: fields})
	if err != nil {
		t.Fatal(err)
	}
	const keyID = "00000000-0000-4000-8000-000000000008"
	k, err := model.FreezeConstraint(ctx, &pb.Constraint{Id: keyID, Name: "k", Definition: &pb.Constraint_PrimaryKey{PrimaryKey: &pb.KeyConstraint{FieldIds: []int32{3}}}})
	if err != nil {
		t.Fatal(err)
	}
	table := model.Table{Name: model.NewTableName("n", "t"), ID: model.TableID{1}, Metadata: model.ObjectRef{Location: "fixture"}, Schema: s, Constraints: []model.Constraint{k}}
	batch := func(a, id, b int64) *pb.Batch {
		row := &pb.Row{}
		schema := &pb.ResultSchema{}
		for i, v := range []int64{a, id, b} {
			schema.Columns = append(schema.Columns, &pb.ResultColumn{Label: fields[i].Name, Type: typ})
			row.Values = append(row.Values, &pb.Scalar{Type: typ, Value: &pb.Scalar_Integer{Integer: v}})
		}
		return &pb.Batch{Schema: schema, Rows: []*pb.Row{row}}
	}
	col := func(alias string, id int32) *pb.Expression {
		return &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Binding: alias, Column: &pb.ColumnReference_FieldId{FieldId: id}}}}
	}
	wire := batch(13, 1, 21)
	wire.Rows = append(wire.Rows, batch(89, 3, 144).Rows[0])
	base, err := model.FreezeBatch(ctx, wire)
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name, alias string
		null        bool
		want        int64
		wantErr     bool
	}{
		{"Success: target swap uses two original values", "target", false, 21, false},
		{"Success: different source field and pre-update target", "source", false, 55, false},
		{"Error: selected nullable source is NULL for a required target", "source", true, 0, true},
	} {
		b := batch(34, 1, 55)
		// The source is not an Iceberg row: a required target field may be NULL in the unassigned input.
		b.Rows[0].Values[0].Value = &pb.Scalar_Null{Null: &pb.Null{}}
		if test.null {
			b.Rows[0].Values[2].Value = &pb.Scalar_Null{Null: &pb.Null{}}
		}
		other := batch(0, 3, 233).Rows[0]
		other.Values[0].Value = &pb.Scalar_Null{Null: &pb.Null{}}
		b.Rows = []*pb.Row{other, b.Rows[0]}
		m := &pb.Merge{TargetKey: &pb.ConstraintReference{ConstraintId: keyID, TableUuid: table.ID.String()},
			Table: &pb.TableIdentifier{Namespace: "n", Name: "t"}, Source: &pb.DataSource{Source: &pb.DataSource_Rows{Rows: b}},
			Predicate: &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_EQUAL,
				Arguments: []*pb.Expression{col("source", 3), col("target", 3)}}}},
			When: []*pb.MergeWhen{{Match: pb.MatchKind_MATCH_KIND_MATCHED, Condition: &pb.Expression{Node: &pb.Expression_Call{
				Call: &pb.Call{Function: pb.Function_FUNCTION_IS_NULL, Arguments: []*pb.Expression{col("source", 7)}}}}, Action: &pb.MergeWhen_Update{Update: &pb.MergeUpdate{
				Assignments: []*pb.Assignment{{FieldId: 7, Value: col(test.alias, 8)}, {FieldId: 8, Value: col("target", 7)}}}}}}}
		// Both conditions hold for both rows only if the target positions remain paired with the reversed source.
		m.When[0].Condition = &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_AND,
			Arguments: []*pb.Expression{m.When[0].Condition, m.Predicate}}}}
		got, err := native.ReadMergeCandidate(ctx, native.MergeInput{Database: db, Compiler: c, Table: table.Immutable(), Operation: m}, base)
		want := batch(test.want, 1, 13)
		next := int64(144)
		if test.alias == "source" {
			next = 233
		}
		want.Rows = append(want.Rows, batch(next, 3, 89).Rows[0])
		if (err != nil) != test.wantErr || test.wantErr && got.Wire() != nil || !test.wantErr && !got.Wire().EqualVT(want) {
			t.Errorf("%s: candidate %v, error %v", test.name, got.Wire(), err)
		}
		if !test.wantErr {
			// An unmatched source row selected for INSERT cannot use that same NULL.
			newRow := batch(1, 2, 3).Rows[0]
			newRow.Values[0].Value = &pb.Scalar_Null{Null: &pb.Null{}}
			b.Rows = append(b.Rows, newRow)
			insert := &pb.MergeInsert{}
			for _, f := range fields {
				insert.Assignments = append(insert.Assignments, &pb.Assignment{FieldId: f.Id, Value: col("source", f.Id)})
			}
			m.When = append(m.When, &pb.MergeWhen{Match: pb.MatchKind_MATCH_KIND_NOT_MATCHED_BY_TARGET, Action: &pb.MergeWhen_Insert{Insert: insert}})
			got, err := native.ReadMergeCandidate(ctx, native.MergeInput{Database: db, Compiler: c, Table: table.Immutable(), Operation: m}, base)
			if err == nil || got.Wire() != nil {
				t.Errorf("%s: selected NULL insert returned %v, %v", test.name, got.Wire(), err)
			}
			// Swap the two source payloads. Requiredness follows the destination, not the source ordinal.
			insert.Assignments[0].Value = col("source", 8)
			insert.Assignments[2].Value = col("source", 7)
			got, err = native.ReadMergeCandidate(ctx, native.MergeInput{Database: db, Compiler: c, Table: table.Immutable(), Operation: m}, base)
			appended := batch(3, 2, 0).Rows[0]
			appended.Values[2].Value = &pb.Scalar_Null{Null: &pb.Null{}}
			want.Rows = append(want.Rows, appended)
			if err != nil || !got.Wire().EqualVT(want) {
				t.Errorf("%s: reassigned insert returned %v, %v", test.name, got.Wire(), err)
			}
		}
	}
}

// TestMaterializedMergeCandidate compares complete ordered post-images, including unaffected, modified, deleted
// and inserted rows. Conditions still bind in an empty match class. A failed operation must never return a partial candidate.
func TestMaterializedMergeCandidate(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := openMemory(t)
	c, err := compile.New(ctx, compile.Limits{Nodes: 32, Depth: 6})
	if err != nil {
		t.Fatal(err)
	}
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	s, err := model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{{Id: 7, Name: "payload", Type: typ}, {Id: 3, Name: "id", Type: typ, Required: true}}})
	if err != nil {
		t.Fatal(err)
	}
	const keyID = "00000000-0000-4000-8000-000000000008"
	k, err := model.FreezeConstraint(ctx, &pb.Constraint{Id: keyID, Name: "k", Definition: &pb.Constraint_PrimaryKey{PrimaryKey: &pb.KeyConstraint{FieldIds: []int32{3}}}})
	if err != nil {
		t.Fatal(err)
	}
	tab := model.Table{Name: model.NewTableName("n", "t"), ID: model.TableID{1}, Metadata: model.ObjectRef{Location: "fixture"}, Schema: s, Constraints: []model.Constraint{k}}
	batch := func(rows ...[2]int64) *pb.Batch {
		b := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "payload", Type: typ}, {Label: "id", Type: typ}}}}
		for _, pair := range rows {
			r := &pb.Row{}
			for _, v := range pair {
				r.Values = append(r.Values, &pb.Scalar{Type: typ, Value: &pb.Scalar_Integer{Integer: v}})
			}
			b.Rows = append(b.Rows, r)
		}
		return b
	}
	col := func(alias string, id int32) *pb.Expression {
		return &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Binding: alias, Column: &pb.ColumnReference_FieldId{FieldId: id}}}}
	}
	assign := func(id int32) *pb.Assignment { return &pb.Assignment{FieldId: id, Value: col("source", id)} }
	update := &pb.MergeWhen{Match: pb.MatchKind_MATCH_KIND_MATCHED, Action: &pb.MergeWhen_Update{Update: &pb.MergeUpdate{Assignments: []*pb.Assignment{assign(7)}}}}
	fromTarget := update.CloneVT()
	fromTarget.GetUpdate().Assignments[0].Value = col("target", 3)
	updateMissing := fromTarget.CloneVT()
	updateMissing.Match = pb.MatchKind_MATCH_KIND_NOT_MATCHED_BY_SOURCE
	noSource := update.CloneVT()
	noSource.Match = pb.MatchKind_MATCH_KIND_NOT_MATCHED_BY_SOURCE
	del := &pb.MergeWhen{Match: pb.MatchKind_MATCH_KIND_MATCHED, Action: &pb.MergeWhen_Delete{Delete: &pb.Null{}}}
	missing := &pb.MergeWhen{Match: pb.MatchKind_MATCH_KIND_NOT_MATCHED_BY_SOURCE, Action: &pb.MergeWhen_Delete{Delete: &pb.Null{}}}
	conditional := func(w *pb.MergeWhen, e *pb.Expression) *pb.MergeWhen {
		out := w.CloneVT()
		out.Condition = e
		return out
	}
	eq := func(x, y *pb.Expression) *pb.Expression {
		return &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_EQUAL, Arguments: []*pb.Expression{x, y}}}}
	}
	intLit := func(v int64) *pb.Expression {
		return &pb.Expression{Node: &pb.Expression_Literal{Literal: &pb.Scalar{Type: typ, Value: &pb.Scalar_Integer{Integer: v}}}}
	}
	null := &pb.Expression{Node: &pb.Expression_Literal{Literal: &pb.Scalar{Type: typ, Value: &pb.Scalar_Null{Null: &pb.Null{}}}}}
	insert := &pb.MergeWhen{Match: pb.MatchKind_MATCH_KIND_NOT_MATCHED_BY_TARGET, Action: &pb.MergeWhen_Insert{Insert: &pb.MergeInsert{Assignments: []*pb.Assignment{assign(3), assign(7)}}}}
	copyKey := insert.CloneVT()
	copyKey.GetInsert().Assignments[1].Value = col("source", 3)
	redirectKey := insert.CloneVT()
	redirectKey.GetInsert().Assignments[0].Value = col("source", 7)
	absentTarget := insert.CloneVT()
	absentTarget.GetInsert().Assignments[1].Value = col("target", 7)
	literalInsert := insert.CloneVT()
	literalInsert.GetInsert().Assignments[1].Value = intLit(-12)
	literalUpdate := updateMissing.CloneVT()
	literalUpdate.GetUpdate().Assignments[0].Value = intLit(0)
	wrongArm := conditional(literalUpdate, eq(intLit(1), intLit(2)))
	wrongArm.GetUpdate().Assignments[0].Value.GetLiteral().Value = &pb.Scalar_Text{Text: "0"}
	literalKey := insert.CloneVT()
	literalKey.GetInsert().Assignments[0].Value = intLit(4)
	unselected := conditional(del, eq(col("source", 7), intLit(-1)))
	noInsert := conditional(insert, eq(col("source", 7), intLit(-1)))
	before, err := model.FreezeBatch(ctx, batch([2]int64{100, 1}, [2]int64{200, 2}, [2]int64{100, 3}))
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name    string
		when    []*pb.MergeWhen
		want    [][2]int64
		wantErr bool
	}{
		{"Success: false matched condition retains the frozen target", []*pb.MergeWhen{unselected}, [][2]int64{{100, 1}, {200, 2}, {100, 3}}, false},
		{"Success: false insert condition on source alone retains the frozen target", []*pb.MergeWhen{noInsert}, [][2]int64{{100, 1}, {200, 2}, {100, 3}}, false},
		{"Success: replace non-key payload then append unmatched in source order", []*pb.MergeWhen{insert, update}, [][2]int64{{100, 1}, {22, 2}, {100, 3}, {44, 4}, {55, 5}}, false},
		{"Success: update payload from a different target field", []*pb.MergeWhen{fromTarget}, [][2]int64{{100, 1}, {2, 2}, {100, 3}}, false},
		{"Success: update only target rows absent from source", []*pb.MergeWhen{updateMissing}, [][2]int64{{1, 1}, {200, 2}, {3, 3}}, false},
		{"Error: unmatched target update has no source values", []*pb.MergeWhen{noSource}, nil, true},
		{"Success: remove matched target and insert unmatched", []*pb.MergeWhen{del, insert}, [][2]int64{{100, 1}, {100, 3}, {44, 4}, {55, 5}}, false},
		{"Success: matched rows unchanged for insert only", []*pb.MergeWhen{insert}, [][2]int64{{100, 1}, {200, 2}, {100, 3}, {44, 4}, {55, 5}}, false},
		{"Success: insert payload from source key without changing the matched identity", []*pb.MergeWhen{copyKey}, [][2]int64{{100, 1}, {200, 2}, {100, 3}, {4, 4}, {5, 5}}, false},
		{"Error: insert substitutes another value for the matched key", []*pb.MergeWhen{redirectKey}, nil, true},
		{"Error: insert assignment reads absent target", []*pb.MergeWhen{absentTarget}, nil, true},
		{"Success: literal insert and target-only update", []*pb.MergeWhen{literalInsert, literalUpdate}, [][2]int64{{0, 1}, {200, 2}, {0, 3}, {-12, 4}, {-12, 5}}, false},
		{"Error: malformed literal in a false clause", []*pb.MergeWhen{wrongArm}, nil, true},
		{"Error: constant cannot replace source key for insert", []*pb.MergeWhen{literalKey}, nil, true},
		{"Success: unmatched source ignored for delete only", []*pb.MergeWhen{del}, [][2]int64{{100, 1}, {100, 3}}, false},
		{"Success: delete only target rows absent from source", []*pb.MergeWhen{missing}, [][2]int64{{200, 2}}, false},
		{"Success: three disjoint clauses keep the matched update and both inserts", []*pb.MergeWhen{missing, insert, update}, [][2]int64{{22, 2}, {44, 4}, {55, 5}}, false},
		{"Success: matched and missing deletes leave no target rows", []*pb.MergeWhen{del, missing}, nil, false},
		{"Success: conditional target update after matched deletion keeps original ordinals", []*pb.MergeWhen{
			del, conditional(updateMissing, eq(col("target", 3), intLit(3))), insert},
			[][2]int64{{100, 1}, {3, 3}, {44, 4}, {55, 5}}, false},
		{"Success: SQL NULL falls through to the next matched condition", []*pb.MergeWhen{
			conditional(del, eq(col("target", 7), null)), conditional(update, eq(col("source", 3), col("target", 3))), del,
			conditional(insert, eq(col("source", 3), intLit(5))), conditional(missing, eq(col("target", 3), intLit(1)))},
			[][2]int64{{22, 2}, {100, 3}, {55, 5}}, false},
		{"Success: first true matched action wins", []*pb.MergeWhen{
			conditional(del, eq(col("source", 7), intLit(22))), conditional(update, eq(col("target", 7), intLit(200)))},
			[][2]int64{{100, 1}, {100, 3}}, false},
		{"Error: target reference where only source exists", []*pb.MergeWhen{conditional(insert, eq(col("target", 3), intLit(4)))}, nil, true},
		{"Error: conditional clause not silently executed", []*pb.MergeWhen{{Match: del.Match, Action: del.Action, Condition: col("source", 3)}}, nil, true},
		{"Error: matched key update", []*pb.MergeWhen{{Match: update.Match, Action: &pb.MergeWhen_Update{Update: &pb.MergeUpdate{Assignments: []*pb.Assignment{assign(3)}}}}}, nil, true},
		{"Error: duplicate unconditional match", []*pb.MergeWhen{update, del}, nil, true},
		{"Error: no implied insert values", []*pb.MergeWhen{{Match: insert.Match, Action: &pb.MergeWhen_Insert{Insert: &pb.MergeInsert{Assignments: []*pb.Assignment{assign(3)}}}}}, nil, true},
	} {
		m := &pb.Merge{TargetKey: &pb.ConstraintReference{ConstraintId: keyID, TableUuid: tab.ID.String()},
			Table: &pb.TableIdentifier{Namespace: "n", Name: "t"}, When: test.when,
			Source: &pb.DataSource{Source: &pb.DataSource_Rows{Rows: batch([2]int64{44, 4}, [2]int64{22, 2}, [2]int64{55, 5})}},
			Predicate: &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_EQUAL,
				Arguments: []*pb.Expression{col("source", 3), col("target", 3)}}}}}
		got, err := native.ReadMergeCandidate(ctx, native.MergeInput{Database: db, Compiler: c, Table: tab.Immutable(), Operation: m}, before)
		if (err != nil) != test.wantErr || test.wantErr && got.Wire() != nil || !test.wantErr && !got.Wire().EqualVT(batch(test.want...)) {
			t.Errorf("%s: candidate %v, error %v", test.name, got.Wire(), err)
		}
		if len(test.when) == 1 && (test.when[0] == unselected || test.when[0] == noInsert) && got != before {
			t.Errorf("%s: expected the unchanged frozen target", test.name)
		}
	}
	for _, test := range []struct {
		name    string
		field   int32
		wantErr bool
	}{
		{"Success: no matches for a valid target condition", 7, false},
		{"Error: no matches cannot hide an unknown target field", 8, true},
	} {
		m := &pb.Merge{TargetKey: &pb.ConstraintReference{ConstraintId: keyID, TableUuid: tab.ID.String()},
			Table: &pb.TableIdentifier{Namespace: "n", Name: "t"}, Predicate: eq(col("source", 3), col("target", 3)),
			Source: &pb.DataSource{Source: &pb.DataSource_Rows{Rows: batch([2]int64{44, 4})}},
			When:   []*pb.MergeWhen{conditional(del, eq(col("target", test.field), intLit(100)))}}
		got, err := native.ReadMergeCandidate(ctx, native.MergeInput{Database: db, Compiler: c, Table: tab.Immutable(), Operation: m}, before)
		if (err != nil) != test.wantErr || test.wantErr && got.Wire() != nil || !test.wantErr && got != before {
			t.Errorf("%s: candidate %v, error %v", test.name, got.Wire(), err)
		}
	}
}
