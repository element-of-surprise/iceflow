package compile_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/engine"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/gostdlib/base/values/sizes"
)

// BenchmarkMergeChoiceCellRefusal measures the cost of refusing two frozen inputs one row pair over the cell limit.
func BenchmarkMergeChoiceCellRefusal(b *testing.B) {
	ctx := b.Context()
	c, err := compile.New(ctx, compile.Limits{Nodes: 10, Depth: 3})
	if err != nil {
		b.Fatal(err)
	}
	typ := joinPrim(pb.PrimitiveType_PRIMITIVE_TYPE_INT32)
	fields := []*pb.Field{{Id: 1, Name: "id", Type: typ}}
	rows := make([][]*pb.Scalar, 2049)
	for i := range rows {
		rows[i] = []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Integer{Integer: int64(i)}}}
	}
	input := joinBatch(b, fields, rows)
	args := compile.MergeChoiceArgs{Table: joinTable(b, "00000000-0000-4000-8000-000000000001", "t", fields...),
		Source: input, Target: input, Kind: pb.MatchKind_MATCH_KIND_MATCHED, Clauses: []*pb.MergeWhen{{Match: pb.MatchKind_MATCH_KIND_MATCHED}}}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := c.MergeChoices(ctx, args); err == nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED {
			b.Fatal("oversized pair was not refused at the resource bound", err)
		}
	}
}

// TestMergeChoiceBounds checks combined and one-sided input limits, and cancellation before size rejection.
func TestMergeChoiceBounds(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, err := compile.New(ctx, compile.Limits{Nodes: 10, Depth: 3})
	if err != nil {
		t.Fatal(err)
	}
	typ := joinPrim(pb.PrimitiveType_PRIMITIVE_TYPE_BINARY)
	fields := []*pb.Field{{Id: 1, Name: "payload", Type: typ}}
	table := joinTable(t, "00000000-0000-4000-8000-000000000001", "t", fields...)
	payload := make([]byte, 4*sizes.MiB)
	batch := func(n int) model.Batch {
		return joinBatch(t, fields, [][]*pb.Scalar{{{Type: typ, Value: &pb.Scalar_Binary{Binary: payload[:n]}}}})
	}
	large, tiny := batch(len(payload)), batch(0)
	exact := batch(len(payload) - (large.EncodedBytes() - len(payload)) - tiny.EncodedBytes())
	if exact.EncodedBytes()+tiny.EncodedBytes() != len(payload) {
		t.Fatal("invalid combined byte boundary fixture")
	}
	var absent model.Batch
	for _, test := range []struct {
		name        string
		kind        pb.MatchKind
		left, right model.Batch
		wantErr     bool
	}{
		{"Success: matched rows exactly fit", pb.MatchKind_MATCH_KIND_MATCHED, tiny, exact, false},
		{"Error: matched images each fit but not together", pb.MatchKind_MATCH_KIND_MATCHED, exact, exact, true},
		{"Error: source alone over limit", pb.MatchKind_MATCH_KIND_NOT_MATCHED_BY_TARGET, large, absent, true},
		{"Error: target alone over limit", pb.MatchKind_MATCH_KIND_NOT_MATCHED_BY_SOURCE, absent, large, true},
	} {
		args := compile.MergeChoiceArgs{Table: table, Kind: test.kind, Source: test.left, Target: test.right,
			Clauses: []*pb.MergeWhen{{Match: test.kind}}}
		stmt, err := c.MergeChoices(ctx, args)
		if (err != nil) != test.wantErr || stmt.Query.IsSafe() == test.wantErr ||
			err != nil && (errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED || !errors.Details(err).GetPermanent()) {
			t.Errorf("%s: safe %t, error %v", test.name, stmt.Query.IsSafe(), err)
		}
		stopped, cancel := context.WithCancel(ctx)
		cancel()
		if stmt, err := c.MergeChoices(stopped, args); stmt.Query.IsSafe() || !errors.Is(err, context.Canceled) {
			t.Errorf("%s: canceled compile: safe %t, error %v", test.name, stmt.Query.IsSafe(), err)
		}
	}
	child, cancel := context.WithCancel(ctx)
	defer cancel()
	cut := &choiceSizeCut{Context: child, cancel: cancel, remaining: 3}
	kind := pb.MatchKind_MATCH_KIND_MATCHED
	args := compile.MergeChoiceArgs{Table: table, Kind: kind, Source: exact, Target: exact, Clauses: []*pb.MergeWhen{{Match: kind}}}
	if stmt, err := c.MergeChoices(cut, args); stmt.Query.IsSafe() || !errors.Is(err, context.Canceled) {
		t.Errorf("Error: cancellation before sizing oversized matched rows: safe %t, error %v", stmt.Query.IsSafe(), err)
	}
}

// choiceSizeCut ends the caller's context at a selected synchronous admission check.
type choiceSizeCut struct {
	context.Context
	cancel    context.CancelFunc
	remaining int
}

// Err triggers cancellation when the selected check is reached.
func (c *choiceSizeCut) Err() error {
	c.remaining--
	if c.remaining == 0 {
		c.cancel()
	}
	return c.Context.Err()
}

// mergeSourceFixture binds string fields in reverse persisted key order with alternating equality operand directions.
func mergeSourceFixture(t testing.TB, ids ...int32) (model.ImTable, *pb.Merge) {
	t.Helper()
	ctx := t.Context()
	const keyID = "00000000-0000-4000-8000-000000000008"
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_STRING}}
	schema, source := &pb.Schema{}, &pb.ResultSchema{}
	var terms []*pb.Expression
	for i, id := range ids {
		name := fmt.Sprintf("f%d", id)
		schema.Fields = append(schema.Fields, &pb.Field{Id: id, Name: name, Type: typ})
		source.Columns = append(source.Columns, &pb.ResultColumn{Label: name, Type: typ})
		x, y := joinCol("target", id), joinCol("source", id)
		if i%2 == 0 {
			x, y = y, x
		}
		terms = append(terms, joinCall(pb.Function_FUNCTION_EQUAL, x, y))
	}
	s, err := model.FreezeSchema(ctx, schema)
	if err != nil {
		t.Fatal(err)
	}
	order := slices.Clone(ids)
	slices.Reverse(order)
	k, err := model.FreezeConstraint(ctx, &pb.Constraint{Id: keyID, Name: "k", Definition: &pb.Constraint_PrimaryKey{
		PrimaryKey: &pb.KeyConstraint{FieldIds: order}}})
	if err != nil {
		t.Fatal(err)
	}
	tab := model.Table{Name: model.NewTableName("n", "t"), ID: model.TableID{1}, Metadata: model.ObjectRef{Location: "fixture"},
		Schema: s, Constraints: []model.Constraint{k}}
	m := &pb.Merge{TargetKey: &pb.ConstraintReference{ConstraintId: keyID, TableUuid: tab.ID.String()},
		Table: &pb.TableIdentifier{Namespace: "n", Name: "t"}, Predicate: joinCall(pb.Function_FUNCTION_AND, terms...),
		Source: &pb.DataSource{Source: &pb.DataSource_Rows{Rows: &pb.Batch{Schema: source}}}}
	return tab.Immutable(), m
}

// TestMergeKeyTypes requires exact source declarations even for empty inputs that contain no values to compare.
func TestMergeKeyTypes(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, err := compile.New(ctx, compile.Limits{Nodes: 16, Depth: 4})
	if err != nil {
		t.Fatal(err)
	}
	decimal := func(p, s uint32) *pb.DataType {
		return &pb.DataType{Kind: &pb.DataType_Decimal{Decimal: &pb.DecimalType{Precision: p, Scale: s}}}
	}
	fixed := func(n uint32) *pb.DataType { return &pb.DataType{Kind: &pb.DataType_FixedBytes{FixedBytes: n}} }
	for _, test := range []struct {
		name           string
		target, source *pb.DataType
		wantErr        bool
	}{
		{"Success: identical decimal", decimal(38, 4), decimal(38, 4), false},
		{"Error: decimal precision differs", decimal(38, 4), decimal(37, 4), true},
		{"Error: decimal scale differs", decimal(38, 4), decimal(38, 3), true},
		{"Success: identical fixed width", fixed(2), fixed(2), false},
		{"Error: fixed width differs", fixed(2), fixed(3), true},
		{"Error: variable binary is not fixed binary", fixed(2), &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BINARY}}, true},
	} {
		tab, m := mergeSourceFixture(t, 3, 6)
		s := tab.GetSchema().Wire()
		s.Fields[0].Type = test.target
		frozen, err := model.FreezeSchema(ctx, s)
		if err != nil {
			t.Fatal(test.name, err)
		}
		m.Source.GetRows().Schema.Columns[0].Type = test.source
		stmt, err := c.MergeSourceKeys(ctx, m, tab.SetSchema(frozen))
		if (err != nil) != test.wantErr || stmt.Query.IsSafe() == test.wantErr {
			t.Errorf("%s: statement returned %t, error %v", test.name, stmt.Query.IsSafe(), err)
		}
	}
}

// BenchmarkMergeMatchCompile measures compilation of two typed empty relations with a composite string key.
// It does not open DuckDB or execute the statement.
func BenchmarkMergeMatchCompile(b *testing.B) {
	ctx := b.Context()
	ids := make([]int32, 16)
	for i := range ids {
		ids[i] = int32(i + 1)
	}
	table, m := mergeSourceFixture(b, ids...)
	target, err := model.FreezeBatch(ctx, m.Source.GetRows())
	if err != nil {
		b.Fatal(err)
	}
	c, err := compile.New(ctx, compile.Limits{Nodes: 128, Depth: 6})
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := c.MergeMatches(ctx, m, table, target); err != nil {
			b.Fatal(err)
		}
	}
}

// TestMergeSourceKeys requires full, unambiguous equality coverage even for an empty source.
func TestMergeSourceKeys(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	tab, m := mergeSourceFixture(t, 3, 6, 9)
	terms := m.Predicate.GetCall().Arguments
	x, y, z := terms[0], terms[1], terms[2]
	const and = pb.Function_FUNCTION_AND
	const eq = pb.Function_FUNCTION_EQUAL
	for _, test := range []struct {
		name         string
		pred         *pb.Expression
		nodes, depth int
		wantErr      bool
	}{
		{"Success: flat reversed equalities in different order", m.Predicate, 14, 3, false},
		{"Success: nested conjunction fits its extra node and level", joinCall(and, x, joinCall(and, z, y)), 15, 4, false},
		{"Error: nesting does not flatten the depth charge", joinCall(and, x, joinCall(and, z, y)), 15, 3, true},
		{"Error: omitted component", joinCall(and, x, y), 14, 3, true},
		{"Error: repeated component", joinCall(and, x, y, x), 14, 3, true},
		{"Error: unequal field IDs", joinCall(and, x, z, joinCall(eq, joinCol("target", 6), joinCol("source", 3))), 14, 3, true},
		{"Error: same-side equality", joinCall(and, x, z, joinCall(eq, joinCol("source", 6), joinCol("source", 6))), 14, 3, true},
		{"Error: disjunction", joinCall(pb.Function_FUNCTION_OR, x, y, z), 14, 3, true},
		{"Error: one shared node budget for predicate and scan", m.Predicate, 13, 3, true},
	} {
		c, err := compile.New(ctx, compile.Limits{Nodes: test.nodes, Depth: test.depth})
		if err != nil {
			t.Fatal(err)
		}
		m.Predicate = test.pred
		stmt, err := c.MergeSourceKeys(ctx, m, tab)
		if (err != nil) != test.wantErr || stmt.Query.IsSafe() == test.wantErr {
			t.Errorf("%s: safe %t, error %v", test.name, stmt.Query.IsSafe(), err)
		}
	}
}

// TestMergeScanBudget checks the exact node budget and that its refusal precedes validation of inline row values.
func TestMergeScanBudget(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	tab, m := mergeSourceFixture(t, 3, 6)
	src := m.Source.GetRows()
	target, err := model.FreezeBatch(ctx, src)
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name  string
		match bool
		nodes int
		bad   bool
		want  pb.ErrorKind
	}{
		{"Success: source scan fits", false, 10, false, 0},
		{"Success: match scan fits", true, 11, false, 0},
		{"Error: source scan exceeds remaining nodes before row validation", false, 9, true, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{"Error: match scan exceeds remaining nodes before row validation", true, 10, true, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{"Error: admitted source still validates rows", false, 10, true, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: admitted match still validates rows", true, 11, true, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
	} {
		c, err := compile.New(ctx, compile.Limits{Nodes: test.nodes, Depth: 3})
		if err != nil {
			t.Fatal(err)
		}
		src.Rows = nil
		if test.bad {
			src.Rows = []*pb.Row{{}}
		}
		var stmt engine.Statement
		if test.match {
			stmt, err = c.MergeMatches(ctx, m, tab, target)
		} else {
			stmt, err = c.MergeSourceKeys(ctx, m, tab)
		}
		if (err != nil) != (test.want != 0) || errors.Details(err).GetKind() != test.want || stmt.Query.IsSafe() != (err == nil) {
			t.Errorf("%s: safe %t, error %v", test.name, stmt.Query.IsSafe(), err)
		}
	}
}

// TestMergeMatchBounds checks the exact combined byte boundary and rejection before cloning an invalid inline row.
func TestMergeMatchBounds(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, err := compile.New(ctx, compile.Limits{Nodes: 32, Depth: 4})
	if err != nil {
		t.Fatal(err)
	}
	tab, m := mergeSourceFixture(t, 3, 6)
	src := m.Source.GetRows()
	text := strings.Repeat("x", 4*sizes.MiB)
	cell := &pb.Scalar{Type: src.Schema.Columns[0].Type, Value: &pb.Scalar_Text{Text: text[:sizes.MiB]}}
	cells := []*pb.Scalar{cell, {Type: cell.Type, Value: &pb.Scalar_Text{}}}
	src.Rows = []*pb.Row{{Values: cells}}
	target, err := model.FreezeBatch(ctx, src)
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name string
		over int
		bad  bool
		want pb.ErrorKind
	}{
		{name: "Success: both images fit exactly"},
		{name: "Error: one excess byte across valid images", over: 1, want: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{name: "Error: oversized source rejected before row-width validation", over: 1, bad: true, want: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{name: "Error: invalid row still refused at exact fit", bad: true, want: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
	} {
		src.Rows[0].Values = cells
		if test.bad {
			src.Rows[0].Values = cells[:1]
		}
		cell.Value = &pb.Scalar_Text{Text: text}
		overhead := src.SizeVT() - len(text)
		n := len(text) - target.EncodedBytes() - overhead + test.over
		cell.Value = &pb.Scalar_Text{Text: text[:n]}
		if src.SizeVT()+target.EncodedBytes() != len(text)+test.over {
			t.Fatal("invalid combined input size fixture")
		}
		stmt, err := c.MergeMatches(ctx, m, tab, target)
		if (err == nil) != (test.want == 0) || stmt.Query.IsSafe() != (test.want == 0) || errors.Details(err).GetKind() != test.want ||
			test.want == pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED && !errors.Details(err).GetPermanent() {
			t.Errorf("%s: safe %t, error %v", test.name, stmt.Query.IsSafe(), err)
		}
	}
}
