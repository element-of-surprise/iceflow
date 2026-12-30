package duckdb_test

import (
	"slices"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	native "github.com/element-of-surprise/iceflow/service/engine/duckdb"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/gostdlib/db/safe"
	"github.com/gostdlib/db/sqldb"
)

// TestMaterializedUnique checks composite NULLS DISTINCT and binary equality under nonbinary native defaults.
// Counts are distinct conflicting groups, independent of how many rows or duplicate pairs a group contains.
func TestMaterializedUnique(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := openMemory(t)
	if _, err := db.Exec(ctx, safe.NewSafe("SET default_collation = 'nocase'")); err != nil {
		t.Fatal(err)
	}
	c, err := compile.New(ctx, compile.Limits{Depth: 2, Nodes: 3})
	if err != nil {
		t.Fatal(err)
	}
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_STRING}}
	fields := []*pb.Field{{Id: 8, Name: "K", Type: typ}, {Id: 3, Name: "k", Type: typ}}
	tests := []struct {
		name            string
		ids             []int32
		rows            [][2]string
		unique, primary int64
		kind            pb.ErrorKind
	}{
		{"Success: empty relation", []int32{3, 8}, nil, 0, 0, 0},
		{"Success: both component comparisons are binary", []int32{3, 8}, [][2]string{{"a", "x"}, {"A", "x"}, {"a", "X"}}, 0, 0, 0},
		{"Success: NULL in either position distinguishes PK from UNIQUE", []int32{3, 8}, [][2]string{{"-", "a"}, {"a", "-"}, {"-", "-"}, {"-", "-"}}, 0, 3, 0},
		{"Success: a triple and a pair make two groups", []int32{3, 8}, [][2]string{{"", "a"}, {"", "a"}, {"", "a"}, {"a", ""}, {"a", ""}, {"a", "b"}}, 2, 2, 0},
		{"Success: single stored component ignores other column", []int32{3}, [][2]string{{"a", "x"}, {"b", "x"}}, 1, 1, 0},
		{"Error: missing second field even on empty input", []int32{3, 99}, nil, 0, 0, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
	}
	for _, primary := range []bool{false, true} {
		fields[0].Required, fields[1].Required = primary, primary
		schema, err := model.FreezeSchema(ctx, &pb.Schema{Fields: fields})
		if err != nil {
			t.Fatal(err)
		}
		for _, test := range tests {
			k := &pb.KeyConstraint{FieldIds: test.ids}
			def := &pb.Constraint{Id: "00000000-0000-4000-8000-000000000008", Name: "key", Definition: &pb.Constraint_Unique{Unique: k}}
			probe, want := c.UniqueRows, test.unique
			if primary {
				def.Definition = &pb.Constraint_PrimaryKey{PrimaryKey: k}
				probe, want = c.PrimaryKeyRows, test.primary
			}
			rule, err := model.FreezeConstraint(ctx, def)
			if err != nil {
				t.Fatal(err)
			}
			tab := model.Table{ID: model.TableID{1}, Schema: schema, Metadata: model.ObjectRef{Location: "fixture-only"}, Constraints: []model.Constraint{rule}}
			w := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "K", Type: typ}, {Label: "k", Type: typ}}}}
			for _, pair := range test.rows {
				row := &pb.Row{}
				for _, v := range pair {
					cell := &pb.Scalar{Type: typ, Value: &pb.Scalar_Text{Text: v}}
					if v == "-" {
						cell.Value = &pb.Scalar_Null{Null: &pb.Null{}}
					}
					row.Values = append(row.Values, cell)
				}
				w.Rows = append(w.Rows, row)
			}
			batch, err := model.FreezeBatch(ctx, w)
			if err != nil {
				t.Fatal(err)
			}
			stmt, err := probe(ctx, model.NewConstraintKey(tab.ID, rule.ID()), tab.Immutable(), batch)
			if test.kind != 0 {
				if errors.Details(err).GetKind() != test.kind || stmt.Query.IsSafe() {
					t.Errorf("%s: partial statement or wrong refusal: %v", test.name, err)
				}
				continue
			}
			if err != nil {
				t.Fatal(err)
			}
			var n int64
			checkLocalRejection(t, test.name, native.CheckInput{Database: db, Compiler: c, Table: tab.Immutable(), Key: model.NewConstraintKey(tab.ID, rule.ID()), Batch: batch}, want)
			if err := db.QueryRow(ctx, stmt.Query, stmt.Args.Copy()...).Scan(&n); err != nil || n != want {
				t.Errorf("%s (primary=%t): count %d, want %d: %v", test.name, primary, n, want, err)
			}
			checkMergeGroups(t, db, tab, w, test.ids, test.primary)
			if primary {
				stmt, err := c.PrimaryKeyNullRows(ctx, model.NewConstraintKey(tab.ID, rule.ID()), tab.Immutable(), batch)
				if err != nil {
					t.Fatal(err)
				}
				var nulls int64
				for _, row := range test.rows {
					if row[1] == "-" || len(test.ids) > 1 && row[0] == "-" {
						nulls++
					}
				}
				if err := db.QueryRow(ctx, stmt.Query, stmt.Args.Copy()...).Scan(&n); err != nil || n != nulls {
					t.Errorf("%s: PK NULL rows %d want %d: %v", test.name, n, nulls, err)
				}
			}

		}
	}
}

// TestMaterializedExactKey checks composite decimal and fixed-width binary grouping without rounding or text coercion.
// A repeated NULL-bearing tuple counts as one invalid primary group, two NULL rows and no UNIQUE conflict.
// MERGE must distinguish both components when matching and reject ambiguous targets and duplicate or NULL source keys.
func TestMaterializedExactKey(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := openMemory(t)
	c, err := compile.New(ctx, compile.Limits{Depth: 2, Nodes: 3})
	if err != nil {
		t.Fatal(err)
	}
	dec := &pb.DataType{Kind: &pb.DataType_Decimal{Decimal: &pb.DecimalType{Precision: 38, Scale: 4}}}
	bin := &pb.DataType{Kind: &pb.DataType_FixedBytes{FixedBytes: 2}}
	schema, err := model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{{Id: 9, Name: "d", Type: dec}, {Id: 2, Name: "b", Type: bin}}})
	if err != nil {
		t.Fatal(err)
	}
	w := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "d", Type: dec}, {Label: "b", Type: bin}}}}
	const a, b = "99999999999999999999999999999999999999", "99999999999999999999999999999999999998"
	for _, pair := range []struct {
		value string
		last  byte
	}{{a, 0xff}, {a, 0xff}, {b, 0xff}, {b, 0xff}, {a, 0xfe}, {a, 0xfe}, {"", 0xff}, {"", 0xff}} {
		d := &pb.Scalar{Type: dec, Value: &pb.Scalar_Decimal{Decimal: pair.value}}
		if pair.value == "" {
			d.Value = &pb.Scalar_Null{Null: &pb.Null{}}
		}
		w.Rows = append(w.Rows, &pb.Row{Values: []*pb.Scalar{d, {Type: bin, Value: &pb.Scalar_Binary{Binary: []byte{0, pair.last}}}}})
	}
	rows, err := model.FreezeBatch(ctx, w)
	if err != nil {
		t.Fatal(err)
	}
	key := &pb.KeyConstraint{FieldIds: []int32{2, 9}}
	definition, err := model.FreezeConstraint(ctx, &pb.Constraint{Id: "00000000-0000-4000-8000-000000000008", Name: "pk",
		Definition: &pb.Constraint_PrimaryKey{PrimaryKey: key}})
	if err != nil {
		t.Fatal(err)
	}
	table := model.Table{ID: model.TableID{1}, Schema: schema, Metadata: model.ObjectRef{Location: "fixture"}, Constraints: []model.Constraint{definition}}
	distinct := &pb.Batch{Schema: w.Schema, Rows: []*pb.Row{w.Rows[0], w.Rows[2], w.Rows[4]}}
	checkMergeGroups(t, db, table, distinct, key.FieldIds, 0)
	checkMergeGroups(t, db, table, w, key.FieldIds, 4)
	for _, test := range []struct {
		name    string
		primary bool
		nulls   bool
		want    int64
	}{{"Success: unique excludes NULL", false, false, 3}, {"Success: primary includes NULL group", true, false, 4},
		{"Success: primary NULL check counts both rows", true, true, 2}} {
		def := &pb.Constraint{Id: "00000000-0000-4000-8000-000000000008", Name: "key", Definition: &pb.Constraint_Unique{Unique: key}}
		probe := c.UniqueRows
		if test.primary {
			def.Definition, probe = &pb.Constraint_PrimaryKey{PrimaryKey: key}, c.PrimaryKeyRows
		}
		if test.nulls {
			probe = c.PrimaryKeyNullRows
		}
		rule, err := model.FreezeConstraint(ctx, def)
		if err != nil {
			t.Fatal(err)
		}
		tab := model.Table{ID: model.TableID{1}, Schema: schema, Metadata: model.ObjectRef{Location: "fixture"}, Constraints: []model.Constraint{rule}}
		stmt, err := probe(ctx, model.NewConstraintKey(tab.ID, rule.ID()), tab.Immutable(), rows)
		if err != nil {
			t.Fatalf("%s: %v", test.name, err)
		}
		var got int64
		if err := db.QueryRow(ctx, stmt.Query, stmt.Args.Copy()...).Scan(&got); err != nil || got != test.want {
			t.Errorf("%s: got %d, want %d: %v", test.name, got, test.want, err)
		}
	}
}

// TestMaterializedCompositeMergeKey matches three-component keys through a flat conjunction. Dropping any component
// would merge distinct source rows; the fixture also checks the candidate after deleting matches and inserting the miss.
// A NULL in any one component makes the group invalid even without a duplicate.
func TestMaterializedCompositeMergeKey(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := openMemory(t)
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT32}}
	ids := []int32{7, 3, 5}
	schema := &pb.Schema{}
	rows := &pb.Batch{Schema: &pb.ResultSchema{}}
	for i, name := range []string{"a", "b", "c"} {
		schema.Fields = append(schema.Fields, &pb.Field{Id: ids[i], Name: name, Type: typ, Required: true})
		rows.Schema.Columns = append(rows.Schema.Columns, &pb.ResultColumn{Label: name, Type: typ})
	}
	s, err := model.FreezeSchema(ctx, schema)
	if err != nil {
		t.Fatal(err)
	}
	rule, err := model.FreezeConstraint(ctx, &pb.Constraint{Id: "00000000-0000-4000-8000-000000000008", Name: "pk",
		Definition: &pb.Constraint_PrimaryKey{PrimaryKey: &pb.KeyConstraint{FieldIds: []int32{5, 7, 3}}}})
	if err != nil {
		t.Fatal(err)
	}
	tab := model.Table{ID: model.TableID{1}, Schema: s, Metadata: model.ObjectRef{Location: "fixture"}, Constraints: []model.Constraint{rule}}
	for _, tuple := range [][3]int64{{0, 0, 0}, {1, 0, 0}, {0, 1, 0}, {0, 0, 1}} {
		row := &pb.Row{}
		for _, v := range tuple {
			row.Values = append(row.Values, &pb.Scalar{Type: typ, Value: &pb.Scalar_Integer{Integer: v}})
		}
		rows.Rows = append(rows.Rows, row)
	}
	checkMergeGroups(t, db, tab, rows, ids, 0)
	for i := range ids {
		row := rows.Rows[0].CloneVT()
		row.Values[i].Value = &pb.Scalar_Null{Null: &pb.Null{}}
		rows.Rows = append(rows.Rows, row)
	}
	checkMergeGroups(t, db, tab, rows, ids, 3)
	rows.Rows = append(rows.Rows, rows.Rows[len(rows.Rows)-1].CloneVT())
	checkMergeGroups(t, db, tab, rows, ids, 3)
}

// TestMaterializedBinaryMergeKey checks matches by exact bytes, including zero-length values, embedded NUL
// and high-bit prefixes. A NULL or duplicate source key cannot be matched, and a duplicate target is ambiguous.
func TestMaterializedBinaryMergeKey(t *testing.T) {
	t.Parallel()
	db := openMemory(t)
	ctx := t.Context()
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BINARY}}
	id := int32(7)
	s, err := model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{{Id: id, Name: "payload", Type: typ, Required: true}}})
	if err != nil {
		t.Fatal(err)
	}
	rule, err := model.FreezeConstraint(ctx, &pb.Constraint{Id: "00000000-0000-4000-8000-000000000008", Name: "pk",
		Definition: &pb.Constraint_PrimaryKey{PrimaryKey: &pb.KeyConstraint{FieldIds: []int32{id}}}})
	if err != nil {
		t.Fatal(err)
	}
	tab := model.Table{ID: model.TableID{1}, Schema: s, Metadata: model.ObjectRef{Location: "fixture"}, Constraints: []model.Constraint{rule}}
	for _, test := range []struct {
		rows [][]byte
		want int64
	}{
		{[][]byte{{}, {0xff}, {0xff, 0}, {0, 0xff}}, 0},
		{[][]byte{{}, {}, nil, {0xff}, {0xff}, {0xff, 0}}, 3},
	} {
		rows := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "payload", Type: typ}}}}
		for _, raw := range test.rows {
			v := &pb.Scalar{Type: typ, Value: &pb.Scalar_Binary{Binary: raw}}
			if raw == nil {
				v.Value = &pb.Scalar_Null{Null: &pb.Null{}}
			}
			rows.Rows = append(rows.Rows, &pb.Row{Values: []*pb.Scalar{v}})
		}
		checkMergeGroups(t, db, tab, rows, []int32{id}, test.want)
	}
}

// TestMaterializedTypedMergeKey checks exact match positions for dates, clocks, wall timestamps, instants and UUIDs.
// Duplicate and NULL source groups must refuse a candidate.
func TestMaterializedTypedMergeKey(t *testing.T) {
	t.Parallel()
	db := openMemory(t)
	ctx := t.Context()
	rule, err := model.FreezeConstraint(ctx, &pb.Constraint{Id: "00000000-0000-4000-8000-000000000008", Name: "pk",
		Definition: &pb.Constraint_PrimaryKey{PrimaryKey: &pb.KeyConstraint{FieldIds: []int32{7}}}})
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		field  string
		kind   pb.PrimitiveType
		values [3]int64
	}{
		{"day", pb.PrimitiveType_PRIMITIVE_TYPE_DATE, [3]int64{-1, 0, 11016}},
		{"clock", pb.PrimitiveType_PRIMITIVE_TYPE_TIME, [3]int64{0, 86399999998, 86399999999}},
		{"wall", pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP, [3]int64{-1, 9007199254740992, 9007199254740993}},
		{"instant", pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ, [3]int64{1, -9007199254740992, -9007199254740993}},
		{"id", pb.PrimitiveType_PRIMITIVE_TYPE_UUID, [3]int64{0, 128, 255}},
	} {
		typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: test.kind}}
		s, err := model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{{Id: 7, Name: test.field, Type: typ, Required: true}}})
		if err != nil {
			t.Fatal(test.field, err)
		}
		tab := model.Table{ID: model.TableID{1}, Schema: s, Metadata: model.ObjectRef{Location: "fixture"}, Constraints: []model.Constraint{rule}}
		rows := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: test.field, Type: typ}}}}
		for _, v := range test.values {
			cell := &pb.Scalar{Type: typ, Value: &pb.Scalar_Temporal{Temporal: v}}
			if test.kind == pb.PrimitiveType_PRIMITIVE_TYPE_UUID {
				raw := [16]byte{15: byte(v)}
				cell.Value = &pb.Scalar_Uuid{Uuid: raw[:]}
			}
			rows.Rows = append(rows.Rows, &pb.Row{Values: []*pb.Scalar{cell}})
		}
		checkMergeGroups(t, db, tab, rows, []int32{7}, 0)
		rows.Rows = append(rows.Rows, rows.Rows[1].CloneVT())
		checkMergeGroups(t, db, tab, rows, []int32{7}, 1)
		rows.Rows = append(rows.Rows, &pb.Row{Values: []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Null{Null: &pb.Null{}}}}})
		checkMergeGroups(t, db, tab, rows, []int32{7}, 2)
	}
}

// checkMergeGroups checks inline source groups, matches a reversed target subset and previews deleting
// the matches and inserting the missing source row. NULL or duplicate source groups cannot produce a match.
func checkMergeGroups(t *testing.T, db *sqldb.DB, tab model.Table, rows *pb.Batch, ids []int32, want int64) {
	t.Helper()
	ctx := t.Context()
	c, err := compile.New(ctx, compile.Limits{Depth: 3, Nodes: 3 + 4*len(ids)})
	if err != nil {
		t.Fatal(err)
	}
	s := tab.Schema.Wire()
	for _, field := range s.Fields {
		field.Required = true
	}
	tab.Schema, err = model.FreezeSchema(ctx, s)
	if err != nil {
		t.Fatal(err)
	}
	tab.Name = model.NewTableName("n", "t")
	m := &pb.Merge{TargetKey: &pb.ConstraintReference{ConstraintId: tab.Constraints[0].ID(), TableUuid: tab.ID.String()},
		Table: &pb.TableIdentifier{Namespace: "n", Name: "t"}, Source: &pb.DataSource{Source: &pb.DataSource_Rows{Rows: rows}}}
	col := func(binding string, id int32) *pb.Expression {
		return &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Binding: binding, Column: &pb.ColumnReference_FieldId{FieldId: id}}}}
	}
	var terms []*pb.Expression
	for _, id := range ids {
		e := &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_EQUAL,
			Arguments: []*pb.Expression{col("target", id), col("source", id)}}}}
		terms = append(terms, e)
	}
	m.Predicate = terms[0]
	if len(terms) > 1 {
		m.Predicate = &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_AND, Arguments: terms}}}
	}
	stmt, err := c.MergeSourceKeys(ctx, m, tab.Immutable())
	if err != nil {
		t.Fatal(err)
	}
	var got int64
	if err := db.QueryRow(ctx, stmt.Query, stmt.Args.Copy()...).Scan(&got); err != nil || got != want {
		t.Errorf("MERGE source key %v on %d rows: got %d invalid groups, want %d: %v", ids, len(rows.Rows), got, want, err)
	}
	input := native.MergeInput{Database: db, Compiler: c, Table: tab.Immutable(), Operation: m}
	err = native.CheckMergeSource(ctx, input)
	d := errors.Details(err)
	if want == 0 && err != nil || want != 0 && (d.GetKind() != pb.ErrorKind_ERROR_KIND_CONSTRAINT_VIOLATION ||
		!d.GetPermanent() || d.GetConstraintId() != m.TargetKey.ConstraintId) {
		t.Errorf("MERGE source key %v on %d rows: want %d invalid groups, refusal %v", ids, len(rows.Rows), want, err)
	}
	if want != 0 {
		return
	}
	dst := rows.CloneVT()
	if len(dst.Rows) != 0 {
		dst.Rows = dst.Rows[:len(dst.Rows)-1]
		slices.Reverse(dst.Rows)
	}
	target, err := model.FreezeBatch(ctx, dst)
	if err != nil {
		t.Fatal(err)
	}
	matches, err := native.MatchMergeSource(ctx, input, target)
	expected := make([]int, len(rows.Rows))
	for i := range expected {
		expected[i] = len(dst.Rows) - 1 - i
	}
	if err != nil || !slices.Equal(matches.Copy(), expected) {
		t.Errorf("MERGE matched source positions: got %v, want %v: %v", matches.Copy(), expected, err)
	}
	insert := &pb.MergeInsert{}
	for _, field := range s.Fields {
		insert.Assignments = append(insert.Assignments, &pb.Assignment{FieldId: field.Id, Value: col("source", field.Id)})
	}
	m.When = []*pb.MergeWhen{
		{Match: pb.MatchKind_MATCH_KIND_MATCHED, Action: &pb.MergeWhen_Delete{Delete: &pb.Null{}}},
		{Match: pb.MatchKind_MATCH_KIND_NOT_MATCHED_BY_TARGET, Action: &pb.MergeWhen_Insert{Insert: insert}},
	}
	after, err := native.ReadMergeCandidate(ctx, input, target)
	remaining := rows.CloneVT()
	if n := len(remaining.Rows); n > 0 {
		remaining.Rows = remaining.Rows[n-1:]
	}
	if err != nil || !after.Wire().EqualVT(remaining) {
		t.Errorf("MERGE delete and insert on key %v: got %v, want %v: %v", ids, after.Wire(), remaining, err)
	}
	if len(dst.Rows) == 0 {
		return
	}
	dst.Rows = append(dst.Rows, dst.Rows[0])
	target, err = model.FreezeBatch(ctx, dst)
	if err != nil {
		t.Fatal(err)
	}
	matches, err = native.MatchMergeSource(ctx, input, target)
	if d := errors.Details(err); matches.Len() != 0 || d.GetKind() != pb.ErrorKind_ERROR_KIND_CONSTRAINT_VIOLATION ||
		d.GetConstraintId() != m.TargetKey.ConstraintId {
		t.Errorf("ambiguous target: got positions %v, error %v", matches.Copy(), err)
	}
}

// checkLocalRejection checks the typed caller branch independently of the numeric result from the raw query.
func checkLocalRejection(t *testing.T, name string, input native.CheckInput, want int64) {
	t.Helper()
	err := native.RejectLocalViolation(t.Context(), input)
	if want == 0 {
		if err != nil {
			t.Errorf("%s: unexpected local refusal: %v", name, err)
		}
		return
	}
	d := errors.Details(err)
	if !d.GetPermanent() || d.GetKind() != pb.ErrorKind_ERROR_KIND_CONSTRAINT_VIOLATION || d.GetConstraintId() != input.Key.Constraint() {
		t.Errorf("%s: expected violation for %s, got %v", name, input.Key.Constraint(), err)
	}
}
