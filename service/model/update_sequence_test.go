package model_test

import (
	"slices"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/sizes"
)

// TestBatchAppendFlat checks exact input order, the required-field boundary, and limits on the combined overlay.
func TestBatchAppendFlat(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name        string
		rows, bytes int
		required    bool
		emptyBase   bool
		wantErr     bool
	}{
		{name: "Success: append a typed NULL after the existing value", rows: 1},
		{name: "Success: empty source preserves the target", rows: 0},
		{name: "Success: append into empty target", rows: 2, emptyBase: true},
		{name: "Success: typed empty result", emptyBase: true},
		{name: "Success: exact combined row limit", rows: 4095},
		{name: "Error: combined row count above the limit", rows: 4096, wantErr: true},
		{name: "Error: two individually bounded payloads exceed the byte limit", rows: 1, bytes: 2 * sizes.MiB, wantErr: true},
		{name: "Error: NULL appended to a required column", rows: 1, required: true, wantErr: true},
		{name: "Error: empty target still requires non-NULL input", rows: 1, emptyBase: true, required: true, wantErr: true},
		{name: "Error: empty source cannot hide oversized target", bytes: 4 * sizes.MiB, wantErr: true},
		{name: "Error: empty target cannot hide oversized source", rows: 1, emptyBase: true, bytes: 4 * sizes.MiB, wantErr: true},
	}
	for _, test := range tests {
		ctx := t.Context()
		base, add := binaryBatch(), binaryBatch()
		base.Rows = base.Rows[:1]
		row := add.Rows[1]
		if test.bytes != 0 {
			base.Rows[0].Values[0] = binary(make([]byte, test.bytes)...)
			row = base.Rows[0]
		}
		if test.emptyBase {
			base.Rows = nil
		}
		add.Rows = make([]*pb.Row, test.rows)
		for i := range add.Rows {
			add.Rows[i] = row
		}
		before, err := model.FreezeBatch(ctx, base)
		if err != nil {
			t.Fatal(test.name, err)
		}
		extra, err := model.FreezeBatch(ctx, add)
		if err != nil {
			t.Fatal(test.name, err)
		}
		schema, err := model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{{Id: 7, Name: "payload", Type: primitive(binaryType), Required: test.required}}})
		if err != nil {
			t.Fatal(test.name, err)
		}
		got, err := before.AppendFlat(ctx, extra, schema)
		if (err != nil) != test.wantErr || err != nil && got != (model.Batch{}) {
			t.Fatalf("%s: wrong result: %v", test.name, err)
		}
		if err == nil {
			want := &pb.Batch{Schema: base.Schema, Rows: slices.Concat(base.Rows, add.Rows)}
			if !want.EqualVT(got.Wire()) {
				t.Fatal(test.name, "wrong combined image")
			}
		}
	}
}

// BenchmarkEmptyAppendFlat measures an empty query result appended to an already materialized target.
func BenchmarkEmptyAppendFlat(b *testing.B) {
	ctx := b.Context()
	w := binaryBatch()
	w.Rows = slices.Repeat(w.Rows, 512)
	before, err := model.FreezeBatch(ctx, w)
	if err != nil {
		b.Fatal(err)
	}
	extra, err := model.FreezeBatch(ctx, &pb.Batch{Schema: w.Schema})
	if err != nil {
		b.Fatal(err)
	}
	schema, err := model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{{Id: 7, Name: "payload", Type: primitive(binaryType)}}})
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := before.AppendFlat(ctx, extra, schema); err != nil {
			b.Fatal(err)
		}
	}
}

// TestRequestAppendSequence distinguishes inline rows from a query source and refuses a different append target.
func TestRequestAppendSequence(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name               string
		query, wrongTarget bool
		wantErr            bool
	}{
		{name: "Success: inline append on the only writer"},
		{name: "Error: query source even with no declared reads", query: true, wantErr: true},
		{name: "Error: append outside the declared writer", wrongTarget: true, wantErr: true},
	}
	for _, test := range tests {
		w := mixedRequest()
		add := w.Operations[1].GetAppend()
		w.ReadSet, w.Results = nil, nil
		w.WriteSet = []*pb.TableIdentifier{add.Table.CloneVT()}
		if test.query {
			add.Source = w.Operations[4].GetMerge().Source
		}
		if test.wrongTarget {
			add.Table = table("other")
		}
		w.Operations = w.Operations[1:2]
		req, err := model.FreezeRequest(t.Context(), model.Principal{Provider: "entra", TenantID: uuid(1), SubjectID: uuid(2)}, w)
		if err != nil {
			t.Fatal(test.name, err)
		}
		name, modes, ok := req.AppendSequence()
		if test.wantErr {
			if ok || modes != nil || name != (model.TableName{}) {
				t.Fatal(test.name, "partial selection")
			}
		} else if !ok || len(modes) != 1 || modes[0] != nil || name != model.NewTableName("sales", "staging") {
			t.Fatal(test.name, "wrong target or operation")
		}
	}
}

// TestRequestQueryAppendSequence distinguishes source-free projections from reads of the declared target and checks
// whether a page's ordering determines the projected values, including when a Boolean fallback ties with NULL.
func TestRequestQueryAppendSequence(t *testing.T) {
	t.Parallel()
	fallback := func(n int64) *pb.Expression {
		return call(pb.Function_FUNCTION_COALESCE, field(2), literal(integer(pb.PrimitiveType_PRIMITIVE_TYPE_INT64, n)))
	}
	missing := call(pb.Function_FUNCTION_IS_NULL, field(2))
	falseLiteral := literal(&pb.Scalar{
		Type: primitive(pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN), Value: &pb.Scalar_Boolean{Boolean: false},
	})
	boolFallback := call(pb.Function_FUNCTION_COALESCE, field(2), falseLiteral)
	unlikeFalse := call(pb.Function_FUNCTION_IS_DISTINCT_FROM, falseLiteral, field(2))
	minimum := call(pb.Function_FUNCTION_MIN, field(2))
	missingMinimum := call(pb.Function_FUNCTION_IS_NULL, minimum)
	absent := literal(typedNull(primitive(pb.PrimitiveType_PRIMITIVE_TYPE_INT64)))
	leastNull := call(pb.Function_FUNCTION_MIN, absent)
	sumLiteral := call(pb.Function_FUNCTION_SUM, literal(integer(pb.PrimitiveType_PRIMITIVE_TYPE_INT32, -2)))
	difference := call(pb.Function_FUNCTION_SUBTRACT, field(1), field(2))
	integerLit := func(n int64) *pb.Expression { return literal(integer(pb.PrimitiveType_PRIMITIVE_TYPE_INT64, n)) }
	compared := call(pb.Function_FUNCTION_LESS, field(1), field(2))
	tests := []struct {
		name, source, read  string
		limit               *uint64
		offset              uint64
		order               []int32
		project             pb.Function
		constant            bool
		grouped             bool
		secondGroup         bool
		rank                bool
		rankProjection      bool
		pageSort, pageValue *pb.Expression
		secondSort          *pb.Expression
		wantErr             bool
	}{
		{name: "Success: no source or read declaration"},
		{name: "Success: ordering the difference determines its square", source: "staging", read: "staging", offset: 1,
			pageValue: call(pb.Function_FUNCTION_MULTIPLY, difference, difference), pageSort: difference},
		{name: "Error: ordering the difference does not determine its minuend", source: "staging", read: "staging", offset: 1,
			pageValue: field(1), pageSort: difference, wantErr: true},
		{name: "Success: signed range reversal orders its field", source: "staging", read: "staging", offset: 1,
			pageValue: field(1), pageSort: call(pb.Function_FUNCTION_SUBTRACT, integerLit(-1), field(1))},
		{name: "Success: exact division by one orders its dividend", source: "staging", read: "staging", offset: 1,
			pageValue: field(1), pageSort: call(pb.Function_FUNCTION_DIVIDE, field(1), integerLit(1))},
		{name: "Error: integer division by two collapses adjacent dividends", source: "staging", read: "staging", offset: 1,
			pageValue: field(1), pageSort: call(pb.Function_FUNCTION_DIVIDE, field(1), integerLit(2)), wantErr: true},
		{name: "Success: ordering a negated Boolean determines the original flag", source: "staging", read: "staging", offset: 1,
			pageValue: field(2), pageSort: call(pb.Function_FUNCTION_NOT, field(2))},
		{name: "Success: nullable flag ordered by equality to false", source: "staging", read: "staging", offset: 1,
			pageValue: field(2), pageSort: call(pb.Function_FUNCTION_EQUAL, field(2), falseLiteral)},
		{name: "Success: inequality with a leading Boolean literal orders the flag", source: "staging", read: "staging", offset: 1,
			pageValue: field(2), pageSort: call(pb.Function_FUNCTION_NOT_EQUAL, falseLiteral, field(2))},
		{name: "Error: ordinary equality to NULL does not distinguish flags", source: "staging", read: "staging", offset: 1,
			pageValue: field(2), pageSort: call(pb.Function_FUNCTION_EQUAL, field(2), literal(typedNull(primitive(pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN)))), wantErr: true},
		{name: "Error: null-safe equality to false merges true and NULL", source: "staging", read: "staging", offset: 1,
			pageValue: field(2), pageSort: call(pb.Function_FUNCTION_IS_NOT_DISTINCT_FROM, field(2), falseLiteral), wantErr: true},
		{name: "Error: ordering a negated flag cannot distinguish other fields", source: "staging", read: "staging", offset: 1,
			pageValue: field(1), pageSort: call(pb.Function_FUNCTION_NOT, field(2)), wantErr: true},
		{name: "Success: nested arithmetic uses only ordered operands", source: "staging", read: "staging", offset: 1,
			pageValue: call(pb.Function_FUNCTION_MULTIPLY, difference, difference), pageSort: field(1), secondSort: field(2)},
		{name: "Error: ordering only the minuend cannot determine the product", source: "staging", read: "staging", offset: 1,
			pageValue: call(pb.Function_FUNCTION_MULTIPLY, difference, difference), pageSort: field(1), wantErr: true},
		{name: "Success: overlay scan with exact declaration", source: "staging", read: "staging"},
		{name: "Error: missing read declaration", source: "staging", wantErr: true},
		{name: "Error: spurious read declaration", read: "staging", wantErr: true},
		{name: "Error: scan outside the overlay", source: "other", read: "staging", wantErr: true},
		{name: "Error: different declared read", source: "staging", read: "other", wantErr: true},
		{name: "Success: empty overlay scan still declares the reader", source: "staging", read: "staging", limit: new(uint64)},
		{name: "Success: offset cannot change an explicitly empty page", source: "staging", read: "staging", limit: new(uint64), offset: 1},
		{name: "Error: offset alone still slices an unordered scan", source: "staging", read: "staging", offset: 1, wantErr: true},
		{name: "Error: empty overlay scan missing read declaration", source: "staging", limit: new(uint64), wantErr: true},
		{name: "Error: limited overlay scan", source: "staging", read: "staging", limit: new(uint64(1)), wantErr: true},
		{name: "Success: offset and limit select identical literal tuples", source: "staging", read: "staging", offset: 1, limit: new(uint64(2)), constant: true},
		{name: "Success: unordered groups contribute identical literal tuples", source: "staging", read: "staging", offset: 1, limit: new(uint64(1)), constant: true, grouped: true},
		{name: "Error: unordered group keys produce distinguishable tuples", source: "staging", read: "staging", offset: 1, grouped: true, wantErr: true},
		{name: "Success: hidden second grouping field need not break ties on projected first field", source: "staging", read: "staging", offset: 1, grouped: true, secondGroup: true, order: []int32{1}},
		{name: "Error: ordering only the hidden grouping field leaves different visible tuples", source: "staging", read: "staging", offset: 1, grouped: true, secondGroup: true, order: []int32{2}, wantErr: true},
		{name: "Error: unordered second group may have a different count", source: "staging", read: "staging", offset: 1, grouped: true, secondGroup: true, order: []int32{1}, project: pb.Function_FUNCTION_COUNT, wantErr: true},
		{name: "Error: literal page still requires the source declaration", source: "staging", offset: 1, constant: true, wantErr: true},
		{name: "Success: offset can skip the only global count", source: "staging", read: "staging", offset: 1, project: pb.Function_FUNCTION_COUNT},
		{name: "Success: global minimum presence orders the only aggregate row", source: "staging", read: "staging", offset: 1, pageSort: missingMinimum, pageValue: minimum},
		{name: "Success: a literal extremum also produces one global row", source: "staging", read: "staging", limit: new(uint64(1)), pageSort: missingMinimum, pageValue: leastNull},
		{name: "Success: a global literal sum has one row", source: "staging", read: "staging", limit: new(uint64(1)), pageSort: missingMinimum, pageValue: sumLiteral},
		{name: "Error: equal group sizes can tie on a literal sum", source: "staging", read: "staging", offset: 1, grouped: true, pageSort: sumLiteral, pageValue: field(1), wantErr: true},
		{name: "Error: a literal extremum cannot rank different grouping keys", source: "staging", read: "staging", offset: 1, grouped: true, pageSort: leastNull, pageValue: field(1), wantErr: true},
		{name: "Success: groups tied on projected minimum nullness agree", source: "staging", read: "staging", offset: 1, grouped: true, pageSort: missingMinimum, pageValue: missingMinimum},
		{name: "Error: minimum nullness leaves distinct nonnull minima tied", source: "staging", read: "staging", offset: 1, grouped: true, pageSort: missingMinimum, pageValue: minimum, wantErr: true},
		{name: "Success: limit retains the only global minimum", source: "staging", read: "staging", limit: new(uint64(1)), project: pb.Function_FUNCTION_MIN},
		{name: "Success: offset skips the only global sum", source: "staging", read: "staging", offset: 1, project: pb.Function_FUNCTION_SUM},
		{name: "Error: unordered page across grouped extrema", source: "staging", read: "staging", offset: 1, project: pb.Function_FUNCTION_MAX, grouped: true, wantErr: true},
		{name: "Error: offset could select different groups' counts", source: "staging", read: "staging", offset: 1, project: pb.Function_FUNCTION_COUNT, grouped: true, wantErr: true},
		{name: "Success: order covers the group, not the counted argument", source: "staging", read: "staging", offset: 1, order: []int32{1}, project: pb.Function_FUNCTION_COUNT, grouped: true},
		{name: "Success: rank by count then break ties with the group key", source: "staging", read: "staging", offset: 1, order: []int32{1}, project: pb.Function_FUNCTION_COUNT, grouped: true, rank: true},
		{name: "Error: equal counts do not break group ties", source: "staging", read: "staging", offset: 1, project: pb.Function_FUNCTION_COUNT, grouped: true, rank: true, wantErr: true},
		{name: "Success: equal ranked distinct counts give the same visible tuple", source: "staging", read: "staging", offset: 1, project: pb.Function_FUNCTION_COUNT, grouped: true, rankProjection: true},
		{name: "Success: projected distinct sum is the ranking expression", source: "staging", read: "staging", offset: 1, project: pb.Function_FUNCTION_SUM, grouped: true, rankProjection: true},
		{name: "Error: equally numerous groups can have different maxima", source: "staging", read: "staging", offset: 1, project: pb.Function_FUNCTION_MAX, grouped: true, rank: true, wantErr: true},
		{name: "Error: a count ranking leaves the projected group identity ambiguous", source: "staging", read: "staging", offset: 1, grouped: true, rank: true, wantErr: true},
		{name: "Success: aggregate-only order on the single global group", source: "staging", read: "staging", offset: 1, project: pb.Function_FUNCTION_MIN, rank: true},
		{name: "Error: aggregate order does not cover an ungrouped input projection", source: "staging", read: "staging", offset: 1, rank: true, wantErr: true},
		{name: "Error: order covers only the counted argument", source: "staging", read: "staging", offset: 1, order: []int32{2}, project: pb.Function_FUNCTION_COUNT, grouped: true, wantErr: true},
		{name: "Success: both projected fields order the page", source: "staging", read: "staging", limit: new(uint64(1)), order: []int32{1, 2}},
		{name: "Success: secondary key precedes the first projected field", source: "staging", read: "staging", limit: new(uint64(1)), order: []int32{2, 1}},
		{name: "Success: every COALESCE operand covered", source: "staging", read: "staging", limit: new(uint64(1)), order: []int32{2, 1}, project: pb.Function_FUNCTION_COALESCE},
		{name: "Error: unordered COALESCE fallback could change a tied row", source: "staging", read: "staging", limit: new(uint64(1)), order: []int32{1}, project: pb.Function_FUNCTION_COALESCE, wantErr: true},
		{name: "Success: order covers both nullable comparison operands", source: "staging", read: "staging", limit: new(uint64(1)), order: []int32{2, 1}, project: pb.Function_FUNCTION_LESS},
		{name: "Success: ordering a comparison determines its negation", source: "staging", read: "staging", offset: 1, pageSort: compared, pageValue: call(pb.Function_FUNCTION_NOT, compared)},
		{name: "Error: ordering a comparison cannot distinguish operand values", source: "staging", read: "staging", offset: 1, pageSort: compared, pageValue: field(1), wantErr: true},
		{name: "Error: null-safe comparison can distinguish ties on just the first operand", source: "staging", read: "staging", limit: new(uint64(1)), order: []int32{1}, project: pb.Function_FUNCTION_IS_NOT_DISTINCT_FROM, wantErr: true},
		{name: "Success: null test on the only sort field", source: "staging", read: "staging", limit: new(uint64(1)), order: []int32{1}, project: pb.Function_FUNCTION_IS_NULL},
		{name: "Success: tied null tests produce identical booleans", source: "staging", read: "staging", offset: 1, pageSort: missing, pageValue: missing},
		{name: "Error: presence alone cannot order distinct nonnull values", source: "staging", read: "staging", offset: 1, pageSort: missing, pageValue: field(2), wantErr: true},
		{name: "Success: tied integer fallbacks produce identical values", source: "staging", read: "staging", offset: 1, pageSort: fallback(0), pageValue: fallback(0)},
		{name: "Success: presence separates NULL from the fallback value", source: "staging", read: "staging", offset: 1, pageSort: missing, secondSort: fallback(0), pageValue: field(2)},
		{name: "Success: presence can break a tie on the fallback", source: "staging", read: "staging", offset: 1, pageSort: fallback(0), secondSort: call(pb.Function_FUNCTION_IS_NOT_NULL, field(2)), pageValue: field(2)},
		{name: "Success: field distinct from NULL breaks a fallback tie", source: "staging", read: "staging", offset: 1,
			pageSort: fallback(0), secondSort: call(pb.Function_FUNCTION_IS_DISTINCT_FROM, field(2), absent), pageValue: field(2)},
		{name: "Success: leading NULL in a null-safe comparison supplies presence", source: "staging", read: "staging", offset: 1,
			pageSort: call(pb.Function_FUNCTION_IS_NOT_DISTINCT_FROM, absent, field(2)), secondSort: fallback(0), pageValue: field(2)},
		{name: "Error: ordinary inequality with NULL cannot break a fallback tie", source: "staging", read: "staging", offset: 1,
			pageSort: fallback(0), secondSort: call(pb.Function_FUNCTION_NOT_EQUAL, field(2), absent), pageValue: field(2), wantErr: true},
		{name: "Error: null-safe comparison to NULL alone cannot order present values", source: "staging", read: "staging", offset: 1,
			pageSort: call(pb.Function_FUNCTION_IS_NOT_DISTINCT_FROM, absent, field(2)), pageValue: field(2), wantErr: true},
		{name: "Error: another field's nullness cannot resolve a fallback tie", source: "staging", read: "staging", offset: 1, pageSort: call(pb.Function_FUNCTION_IS_NULL, field(1)), secondSort: fallback(0), pageValue: field(2), wantErr: true},
		{name: "Error: another binding's nullness cannot resolve a fallback tie", source: "staging", read: "staging", offset: 1, pageSort: call(pb.Function_FUNCTION_IS_NULL, column("other", 2)), secondSort: fallback(0), pageValue: field(2), wantErr: true},
		{name: "Error: constant-first fallback does not distinguish nonnull values", source: "staging", read: "staging", offset: 1, pageSort: missing, secondSort: call(pb.Function_FUNCTION_COALESCE, literal(integer(pb.PrimitiveType_PRIMITIVE_TYPE_INT64, 0)), field(2)), pageValue: field(2), wantErr: true},
		{name: "Success: NULL before the field preserves the whole sort key", source: "staging", read: "staging", offset: 1, pageSort: call(pb.Function_FUNCTION_COALESCE, absent, field(2)), pageValue: field(2)},
		{name: "Success: Boolean fallback and presence determine original flag", source: "staging", read: "staging", offset: 1, pageSort: boolFallback, secondSort: missing, pageValue: field(2)},
		{name: "Success: presence separates a null-safe Boolean comparison's tie", source: "staging", read: "staging", offset: 1,
			pageSort: unlikeFalse, secondSort: missing, pageValue: field(2)},
		{name: "Error: two copies of the same null-safe Boolean key still tie", source: "staging", read: "staging", offset: 1,
			pageSort: unlikeFalse, secondSort: unlikeFalse, pageValue: field(2), wantErr: true},
		{name: "Error: Boolean fallback alone collapses false and NULL", source: "staging", read: "staging", offset: 1, pageSort: boolFallback, pageValue: field(2), wantErr: true},
		{name: "Success: NULL after the field also preserves the key", source: "staging", read: "staging", offset: 1, pageSort: call(pb.Function_FUNCTION_COALESCE, field(2), absent), pageValue: field(2)},
		{name: "Error: constant first operand does not determine a field", source: "staging", read: "staging", offset: 1, pageSort: call(pb.Function_FUNCTION_COALESCE, literal(integer(pb.PrimitiveType_PRIMITIVE_TYPE_INT64, 0)), field(2)), pageValue: field(2), wantErr: true},
		{name: "Error: a zero and NULL tied on the sort use different output fallbacks", source: "staging", read: "staging", offset: 1, pageSort: fallback(0), pageValue: fallback(1), wantErr: true},
		{name: "Success: nested disjunction covers both sort fields", source: "staging", read: "staging", limit: new(uint64(1)), order: []int32{1, 2}, project: pb.Function_FUNCTION_OR},
		{name: "Error: nested negation tests an unordered field", source: "staging", read: "staging", limit: new(uint64(1)), order: []int32{1}, project: pb.Function_FUNCTION_OR, wantErr: true},
		{name: "Error: page could choose between different projected payloads", source: "staging", read: "staging", limit: new(uint64(1)), order: []int32{1}, wantErr: true},
		{name: "Error: repeated order key cannot cover a different projected field", source: "staging", read: "staging", limit: new(uint64(1)), order: []int32{1, 1}, wantErr: true},
	}
	for _, test := range tests {
		w := mixedRequest()
		w.ReadSet, w.Results = nil, nil
		w.Operations = w.Operations[1:2]
		add := w.Operations[0].GetAppend()
		w.WriteSet = []*pb.TableIdentifier{add.Table}
		q := plan(nil, literal(text("constant")))
		if test.source != "" {
			q.From = scan(test.source, "")
			if !test.constant {
				q.Select[0].Expression = field(1)
			}
		}
		if test.read != "" {
			w.ReadSet = []*pb.TableIdentifier{table(test.read)}
		}
		q.Limit, q.Offset = test.limit, test.offset
		switch test.project {
		case pb.Function_FUNCTION_COUNT, pb.Function_FUNCTION_MIN, pb.Function_FUNCTION_MAX, pb.Function_FUNCTION_SUM:
			q.Select[0].Expression = distinct(test.project, field(2))
		}
		if test.grouped {
			q.GroupBy = []*pb.Expression{field(1)}
			if test.secondGroup {
				q.GroupBy = append(q.GroupBy, field(2))
			}
		}
		if len(test.order) != 0 && !test.grouped {
			q.Select = []*pb.Projection{{Label: "k", Expression: field(1)}, {Label: "payload", Expression: field(2)}}
			if test.project == pb.Function_FUNCTION_IS_NULL {
				q.Select[1].Expression = call(test.project, field(1))
			} else if test.project == pb.Function_FUNCTION_OR {
				q.Select[1].Expression = call(test.project, call(pb.Function_FUNCTION_IS_NULL, field(1)),
					call(pb.Function_FUNCTION_NOT, call(pb.Function_FUNCTION_IS_NULL, field(2))))
			} else if test.project != 0 {
				q.Select[1].Expression = call(test.project, field(1), field(2))
			}
		}
		if test.rank {
			q.OrderBy = append(q.OrderBy, &pb.Ordering{Expression: call(pb.Function_FUNCTION_COUNT), Direction: pb.Direction_DIRECTION_DESCENDING, Nulls: pb.NullOrder_NULL_ORDER_LAST})
		}
		if test.rankProjection {
			q.OrderBy = append(q.OrderBy, &pb.Ordering{Expression: q.Select[0].Expression.CloneVT(), Direction: pb.Direction_DIRECTION_ASCENDING, Nulls: pb.NullOrder_NULL_ORDER_LAST})
		}
		if test.pageSort != nil {
			q.Select[0].Expression = test.pageValue
			q.OrderBy = append(q.OrderBy, &pb.Ordering{Expression: test.pageSort, Direction: pb.Direction_DIRECTION_ASCENDING, Nulls: pb.NullOrder_NULL_ORDER_LAST})
		}
		if test.secondSort != nil {
			q.OrderBy = append(q.OrderBy, &pb.Ordering{Expression: test.secondSort, Direction: pb.Direction_DIRECTION_ASCENDING, Nulls: pb.NullOrder_NULL_ORDER_LAST})
		}
		for _, id := range test.order {
			q.OrderBy = append(q.OrderBy, &pb.Ordering{Expression: field(id), Direction: pb.Direction_DIRECTION_ASCENDING, Nulls: pb.NullOrder_NULL_ORDER_LAST})
		}
		add.Source = &pb.DataSource{Source: &pb.DataSource_Query{Query: q}}
		req, err := model.FreezeRequest(t.Context(), model.Principal{Provider: "entra", TenantID: uuid(1), SubjectID: uuid(2)}, w)
		if err != nil {
			t.Fatal(test.name, err)
		}
		target, modes, ok := req.QueryAppendSequence()
		if test.wantErr {
			if ok || modes != nil || target != (model.TableName{}) {
				t.Fatal(test.name, "partial selection")
			}
		} else if !ok || len(modes) != 1 || target != model.NewTableName("sales", "staging") {
			t.Fatal(test.name, "wrong target or operations")
		}
	}
}

// TestRequestPairDeletes distinguishes a pure two-target delete sequence from mixed edits and one-target deletes.
func TestRequestPairDeletes(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name, second string
		update       bool
		wantErr      bool
	}{
		{"Success: both writers in reverse frozen order", "a", false, false},
		{"Error: second writer never targeted", "z", false, true},
		{"Error: an UPDATE beside a DELETE", "a", true, true},
	} {
		w := mixedRequest()
		w.ReadSet, w.Results = nil, nil
		w.WriteSet = []*pb.TableIdentifier{table("z"), table("a")}
		w.Operations = []*pb.Operation{
			{Operation: &pb.Operation_Delete{Delete: &pb.Delete{Table: table("z")}}},
			{Operation: &pb.Operation_Delete{Delete: &pb.Delete{Table: table(test.second)}}},
		}
		if test.update {
			w.Operations[1] = &pb.Operation{Operation: &pb.Operation_Update{Update: &pb.Update{Table: table(test.second), Assignments: assign(2)}}}
		}
		r, err := model.FreezeRequest(t.Context(), model.Principal{Provider: "entra", TenantID: uuid(1), SubjectID: uuid(2)}, w)
		if err != nil {
			t.Fatal(test.name, err)
		}
		names, seq, ok := r.PairDeletes()
		if test.wantErr {
			if ok || names != ([2]model.TableName{}) || seq != nil {
				t.Fatal(test.name, "partial delete selection")
			}
		} else if !ok || names != ([2]model.TableName{model.NewTableName("sales", "a"), model.NewTableName("sales", "z")}) ||
			len(seq) != 2 || seq[0] != 1 || seq[1] != 0 {
			t.Fatal(test.name, names, seq)
		}
	}
}

// TestRequestPairInlineAppend requires inline sources, both declared writers and no separate read or result.
func TestRequestPairInlineAppend(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		change  func(*pb.ExecuteTransactionRequest)
		wantErr bool
	}{
		{"Success: inline appends alone on both writers", nil, false},
		{"Error: one query source beside a valid inline source", func(w *pb.ExecuteTransactionRequest) {
			w.Operations[0].GetAppend().Source = &pb.DataSource{Source: &pb.DataSource_Query{Query: plan(nil, literal(text("x")))}}
		}, true},
		{"Error: only one writer used", func(w *pb.ExecuteTransactionRequest) {
			w.Operations[0].GetAppend().Table = w.Operations[1].GetAppend().Table
		}, true},
		{"Error: read declared", func(w *pb.ExecuteTransactionRequest) { w.ReadSet = w.WriteSet[:1] }, true},
	}
	for _, test := range tests {
		w := mixedRequest()
		add := w.Operations[1]
		w.Operations = []*pb.Operation{add, add.CloneVT()}
		w.Operations[0].GetAppend().Table = table("z")
		w.Operations[1].GetAppend().Table = table("a")
		w.ReadSet, w.Results = nil, nil
		w.WriteSet = []*pb.TableIdentifier{table("z"), table("a")}
		if test.change != nil {
			test.change(w)
		}
		r, err := model.FreezeRequest(t.Context(), model.Principal{Provider: "entra", TenantID: uuid(1), SubjectID: uuid(2)}, w)
		if err != nil {
			t.Fatal(test.name, err)
		}
		names, seq, ok := r.PairInlineAppend()
		if test.wantErr {
			if ok || names != ([2]model.TableName{}) || seq != nil {
				t.Fatal(test.name, "partial selection")
			}
		} else if !ok || names[0] != model.NewTableName("sales", "a") || len(seq) != 2 || seq[0] != 1 || seq[1] != 0 {
			t.Fatal(test.name, names, seq)
		}
	}
}

// TestRequestPairQueryAppend distinguishes each local edit's writer from the query APPEND's source.
func TestRequestPairQueryAppend(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, source, target, read, scan string
		deletes                          int
		deleteFrom                       string
		offset, wantErr                  bool
	}{
		{"Success: UPDATE is the second writer in frozen order", "z", "a", "z", "z", 0, "", false, false},
		{"Success: full 64-operation sequence", "z", "a", "z", "z", 62, "z", false, false},
		{"Error: too many edits", "z", "a", "z", "z", 63, "z", false, true},
		{"Success: intermediate DELETE on destination", "z", "a", "z", "z", 1, "a", false, false},
		{"Error: intermediate DELETE on undeclared table", "z", "a", "z", "z", 1, "elsewhere", false, true},
		{"Error: missing declared source", "z", "a", "", "z", 0, "", false, true},
		{"Error: receiving table was not declared as a reader", "z", "a", "z", "a", 0, "", false, true},
		{"Success: peer update and declared destination self scan", "z", "a", "a", "a", 0, "", false, false},
		{"Error: third-table scan", "z", "a", "z", "elsewhere", 0, "", false, true},
		{"Error: offset slices unordered working rows", "z", "a", "z", "z", 0, "", true, true},
	}
	for _, test := range tests {
		w := mixedRequest()
		u, add := w.Operations[2], w.Operations[1]
		u.GetUpdate().Table, add.GetAppend().Table = table(test.source), table(test.target)
		w.Operations = []*pb.Operation{u}
		for range test.deletes {
			w.Operations = append(w.Operations, &pb.Operation{Operation: &pb.Operation_Delete{Delete: &pb.Delete{Table: table(test.deleteFrom)}}})
		}
		w.Operations = append(w.Operations, add)
		w.Results, w.ReadSet = nil, nil
		w.WriteSet = []*pb.TableIdentifier{add.GetAppend().Table, u.GetUpdate().Table}
		if test.read != "" {
			w.ReadSet = []*pb.TableIdentifier{table(test.read)}
		}
		q := plan(scan(test.scan, ""), field(1))
		if test.offset {
			q.Offset = 1
		}
		add.GetAppend().Source = &pb.DataSource{Source: &pb.DataSource_Query{Query: q}}
		req, err := model.FreezeRequest(t.Context(), model.Principal{Provider: "entra", TenantID: uuid(1), SubjectID: uuid(2)}, w)
		if err != nil {
			t.Fatal(test.name, err)
		}
		names, positions, ok := req.PairQueryAppend()
		if test.wantErr {
			if ok || names != ([2]model.TableName{}) || positions != nil {
				t.Fatal(test.name, "partial selection")
			}
		} else if !ok || len(positions) != len(w.Operations) || positions[len(positions)-1] != 0 ||
			names[1] != model.NewTableName("sales", test.source) || names[0] != model.NewTableName("sales", test.target) {
			t.Fatal(test.name, "wrong assignment to the frozen write set", names, positions)
		} else {
			for i, pos := range positions[:len(positions)-1] {
				want := 1
				if i > 0 && test.deleteFrom == test.target {
					want = 0
				}
				if pos != want {
					t.Fatal(test.name, "edit assigned to wrong writer", positions)
				}
			}
		}
	}
}

// TestPairQueryAppendSource distinguishes source edits from destination queries at each statement position
// and requires the declared readers to match the actual scan directions.
func TestPairQueryAppendSource(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, edit, midTarget, midSource       string
		secondRead                             string
		offset, queryFirst, editsOnly, wantErr bool
		constantOnly, noReads                  bool
	}{
		{name: "Success: inline append on scanned writer", edit: "z"},
		{name: "Error: inline append on receiving writer", edit: "a", wantErr: true},
		{name: "Success: intermediate query follows source edit", edit: "z", midTarget: "a", midSource: "z"},
		{name: "Success: both writers scanned in opposite directions", edit: "z", midTarget: "z", midSource: "a", secondRead: "a"},
		{name: "Error: reverse copy lacks its declared source", edit: "z", midTarget: "z", midSource: "a", wantErr: true},
		{name: "Error: unused second reader", edit: "z", secondRead: "a", wantErr: true},
		{name: "Error: second reader outside pair", edit: "z", secondRead: "other", wantErr: true},
		{name: "Success: query before source edit", edit: "z", midTarget: "a", midSource: "z", queryFirst: true},
		{name: "Error: queries with no source edit", midTarget: "a", midSource: "z", wantErr: true},
		{name: "Success: opposite-direction queries target both writers without a local edit", midTarget: "z", midSource: "a", secondRead: "a"},
		{name: "Success: append from a source-free query before a cross-table scan", midTarget: "z"},
		{name: "Success: source-free queries on both writers without readers", midTarget: "z", constantOnly: true, noReads: true},
		{name: "Error: source-free queries leave a reader unused", midTarget: "z", constantOnly: true, wantErr: true},
		{name: "Error: source-free query cannot justify a declared scan", midTarget: "z", secondRead: "a", wantErr: true},
		{name: "Success: offset on source-free query does not add a reader", midTarget: "z", offset: true},
		{name: "Error: edits with no destination query", edit: "z", editsOnly: true, wantErr: true},
		{name: "Success: self copy before cross-table copy", edit: "z", midTarget: "z", midSource: "z"},
		{name: "Success: declared destination self scan alongside a cross-table scan", edit: "z", midTarget: "a", midSource: "a", secondRead: "a"},
		{name: "Error: intermediate query scans destination", edit: "z", midTarget: "a", midSource: "a", wantErr: true},
		{name: "Success: offset selects identical tuples in an intermediate copy", edit: "z", midTarget: "a", midSource: "z", offset: true},
	}
	for _, test := range tests {
		w := mixedRequest()
		edit := w.Operations[1]
		edit.GetAppend().Table = table(test.edit)
		add := edit.CloneVT()
		add.GetAppend().Table = table("a")
		add.GetAppend().Source = &pb.DataSource{Source: &pb.DataSource_Query{Query: plan(scan("z", ""), literal(text("v")))}}
		if test.constantOnly {
			add.GetAppend().GetSource().GetQuery().From = nil
		}
		w.Operations = []*pb.Operation{edit, add}
		if test.editsOnly {
			w.Operations[1] = edit.CloneVT()
		}
		want := []int{1, 0}
		if test.midTarget != "" {
			mid := add.CloneVT()
			mid.GetAppend().Table = table(test.midTarget)
			q := mid.GetAppend().GetSource().GetQuery()
			q.From = nil
			if test.midSource != "" {
				q.From = scan(test.midSource, "")
			}
			if test.offset {
				q.Offset = 1
			}
			w.Operations = []*pb.Operation{edit, mid, add}
			want = []int{1, 0, 0}
			if test.midTarget == "z" {
				want[1] = 1
			}
			if test.queryFirst {
				w.Operations = []*pb.Operation{mid, add, edit}
				want = []int{0, 0, 1}
			} else if test.edit == "" {
				w.Operations = []*pb.Operation{mid, add}
				want = want[1:]
			}
		}
		w.WriteSet, w.ReadSet, w.Results = []*pb.TableIdentifier{table("a"), table("z")}, []*pb.TableIdentifier{table("z")}, nil
		if test.noReads {
			w.ReadSet = nil
		}
		if test.secondRead != "" {
			w.ReadSet = append(w.ReadSet, table(test.secondRead))
		}
		req, err := model.FreezeRequest(t.Context(), model.Principal{Provider: "entra", TenantID: uuid(1), SubjectID: uuid(2)}, w)
		if err != nil {
			t.Fatal(test.name, err)
		}
		names, positions, ok := req.PairQueryAppend()
		if ok == test.wantErr || test.wantErr && (names != ([2]model.TableName{}) || positions != nil) ||
			ok && !slices.Equal(positions, want) {
			t.Fatal(test.name, names, positions, ok)
		}
	}
}

// BenchmarkDeleteDispatch compares inspecting a frozen operation kind with obtaining an owned DELETE for binding.
func BenchmarkDeleteDispatch(b *testing.B) {
	r, err := model.FreezeRequest(b.Context(), model.Principal{Provider: "entra", TenantID: uuid(1), SubjectID: uuid(2)}, mixedRequest())
	if err != nil {
		b.Fatal(err)
	}
	b.Run("owned", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if r.DeleteAt(3) == nil {
				b.Fatal("missing DELETE")
			}
		}
	})
	b.Run("kind", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if !r.IsDeleteAt(3) {
				b.Fatal("missing DELETE")
			}
		}
	})
}

// TestRequestMixedSequence requires both mutation kinds to target the declared writer and rejects a partial sequence.
func TestRequestMixedSequence(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name        string
		order       []int
		wrongDelete bool
		wantErr     bool
	}{
		{"Success: mode between DELETE and UPDATE", []int{3, 7, 2}, false, false},
		{"Error: UPDATE-only request", []int{2, 7}, false, true},
		{"Error: DELETE-only request", []int{7, 3}, false, true},
		{"Error: DELETE names another table", []int{2, 3}, true, true},
		{"Error: additional MERGE", []int{2, 3, 4}, false, true},
	}
	for _, test := range tests {
		w := mixedRequest()
		ops := w.Operations
		w.ReadSet, w.Results, w.Operations = nil, nil, nil
		w.WriteSet = []*pb.TableIdentifier{ops[2].GetUpdate().Table}
		if test.wrongDelete {
			ops[3].GetDelete().Table = table("other")
		}
		for _, i := range test.order {
			w.Operations = append(w.Operations, ops[i])
		}
		req, err := model.FreezeRequest(t.Context(), model.Principal{Provider: "entra", TenantID: uuid(1), SubjectID: uuid(2)}, w)
		if err != nil {
			t.Fatalf("%s: %v", test.name, err)
		}
		name, modes, ok := req.MixedSequence()
		if test.wantErr {
			if ok || modes != nil || name != (model.TableName{}) {
				t.Fatal(test.name, "partial mixed sequence")
			}
		} else if !ok || name != model.NewTableName("sales", "orders") || len(modes) != 3 || modes[0] != nil || modes[1] == nil || modes[2] != nil {
			t.Fatal(test.name, "wrong target or operation positions")
		}
	}
}

// TestRequestDeleteSequence requires a multi-operation request with a DELETE and preserves all mode positions.
func TestRequestDeleteSequence(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		order   []int
		wantErr bool
	}{
		{"Success: mode between repeated DELETEs", []int{3, 7, 3}, false},
		{"Success: one DELETE followed by a mode switch", []int{3, 7}, false},
		{"Success: mode switch before the only DELETE", []int{7, 3}, false},
		{"Error: standalone DELETE", []int{3}, true},
		{"Error: mode changes without any DELETE", []int{7, 7}, true},
		{"Error: UPDATE beside two DELETEs", []int{3, 2, 3}, true},
	}
	for _, test := range tests {
		w := mixedRequest()
		ops := w.Operations
		w.ReadSet, w.Results, w.Operations = nil, nil, nil
		w.WriteSet = []*pb.TableIdentifier{ops[3].GetDelete().Table}
		for _, i := range test.order {
			w.Operations = append(w.Operations, ops[i])
		}
		req, err := model.FreezeRequest(t.Context(), model.Principal{Provider: "entra", TenantID: uuid(1), SubjectID: uuid(2)}, w)
		if err != nil {
			t.Fatal(test.name, err)
		}
		name, modes, ok := req.DeleteSequence()
		if test.wantErr {
			if ok || modes != nil || name != (model.TableName{}) {
				t.Fatal(test.name, "partial delete sequence")
			}
			continue
		}
		if !ok || name != model.NewTableName("sales", "orders") || len(modes) != len(test.order) {
			t.Fatal(test.name, "wrong target or operation count")
		}
		for i, op := range test.order {
			if (modes[i] != nil) != (op == 7) {
				t.Fatal(test.name, "wrong mode position", i)
			}
		}
	}
}

// TestRequestUpdateSequence checks the operation and reference bounds independently and refuses an implicit target.
func TestRequestUpdateSequence(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name        string
		steps, refs int
		wrongTarget bool
		wantErr     bool
	}{
		{"Success: both limits exact across two mode operations", 64, 64, false, false},
		{"Error: one extra UPDATE", 65, 64, false, true},
		{"Error: one extra reference across mode operations", 64, 65, false, true},
		{"Error: a later UPDATE names a different table", 64, 64, true, true},
	}
	for _, test := range tests {
		w := mixedRequest()
		u, m := w.Operations[2], w.Operations[7]
		w.ReadSet, w.Results = nil, nil
		w.WriteSet = []*pb.TableIdentifier{u.GetUpdate().Table}
		w.Operations = []*pb.Operation{m, m.CloneVT()}
		for i := 2; i < test.refs; i++ {
			r := reference()
			r.ConstraintId = uuid(100 + i)
			mode := w.Operations[i%2].GetConstraintMode()
			mode.Constraints = append(mode.Constraints, r)
		}
		for len(w.Operations) < test.steps {
			w.Operations = append(w.Operations, u.CloneVT())
		}
		if test.wrongTarget {
			w.Operations[test.steps-1].GetUpdate().Table = table("other")
		}
		req, err := model.FreezeRequest(t.Context(), model.Principal{Provider: "entra", TenantID: uuid(1), SubjectID: uuid(2)}, w)
		if err != nil {
			t.Fatalf("%s: %v", test.name, err)
		}
		name, modes, ok := req.UpdateSequence()
		if test.wantErr {
			if ok || modes != nil || name != (model.TableName{}) {
				t.Fatal(test.name, "partial selection")
			}
			continue
		}
		if !ok || name != model.NewTableName("sales", "orders") || len(modes) != test.steps || modes[2] != nil {
			t.Fatal(test.name, "wrong target or operation order")
		}
		modes[0].Constraints[0].ConstraintId = "changed"
		_, next, _ := req.UpdateSequence()
		if next[0].Constraints[0].ConstraintId != reference().ConstraintId {
			t.Fatal(test.name, "selection retained caller mutation")
		}
	}
}
