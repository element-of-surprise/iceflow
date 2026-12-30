package duckdb_test

import (
	"math"
	"math/big"
	"strconv"
	"strings"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/engine/duckdb"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
)

// TestDecimalSum checks field and literal precision against the complete row count, including powers of ten.
// Repeated signed coefficients can exceed their input precision when summed; DISTINCT retains just one.
// A DISTINCT constant at precision 38 needs no headroom even across repeated rows. Empty and all-NULL inputs
// return typed NULL at the declared scale, including full fractional precision.
// At the one-column input ceiling, equality fixes the field to a coefficient whose repeated sum just fits
// or whose magnitude reaches the exclusive precision bound exactly.
func TestDecimalSum(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := openMemory(t)
	c, err := compile.New(ctx, compile.Limits{Depth: 8, Nodes: 128})
	if err != nil {
		t.Fatal(err)
	}
	tab := model.Table{Name: model.NewTableName("local", "r"), ID: model.TableID{1}, Metadata: model.ObjectRef{Location: "fixture"}}
	q := &pb.QueryPlan{From: &pb.Relation{Source: &pb.Relation_Table{Table: &pb.Scan{Table: &pb.TableIdentifier{Namespace: "local", Name: "r"}}}}}
	col := &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 7}}}}
	nines37, nines38 := strings.Repeat("9", 37), strings.Repeat("9", 38)
	const fit4096 = "-24414062499999999999999999999999999"
	const overflow4096 = "-24414062500000000000000000000000000"
	boolean := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN}}
	truth := func(v bool) *pb.Expression {
		return &pb.Expression{Node: &pb.Expression_Literal{Literal: &pb.Scalar{Type: boolean, Value: &pb.Scalar_Boolean{Boolean: v}}}}
	}
	onlyNull := &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_IS_NULL, Arguments: []*pb.Expression{col}}}}
	equal := func(coefficient string) *pb.Expression {
		typ := &pb.DataType{Kind: &pb.DataType_Decimal{Decimal: &pb.DecimalType{Precision: 38, Scale: 4}}}
		v := &pb.Scalar{Type: typ, Value: &pb.Scalar_Decimal{Decimal: coefficient}}
		return &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_EQUAL,
			Arguments: []*pb.Expression{{Node: &pb.Expression_Literal{Literal: v}}, col}}}}
	}
	nullRange := equal("")
	nullRange.GetCall().Function = pb.Function_FUNCTION_GREATER
	nullRange.GetCall().Arguments[0].GetLiteral().Value = &pb.Scalar_Null{Null: &pb.Null{}}
	nullSafe := nullRange.CloneVT()
	nullSafe.GetCall().Function = pb.Function_FUNCTION_IS_DISTINCT_FROM
	logical := func(fn pb.Function, args ...*pb.Expression) *pb.Expression {
		return &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: fn, Arguments: args}}}
	}
	never := logical(pb.Function_FUNCTION_NOT, logical(pb.Function_FUNCTION_OR, truth(false), onlyNull, nullRange))
	maybe := logical(pb.Function_FUNCTION_NOT, logical(pb.Function_FUNCTION_AND, truth(true), nullRange, onlyNull))
	absent := logical(pb.Function_FUNCTION_IS_NOT_NULL, nullRange.GetCall().Arguments[0])
	notFalse := logical(pb.Function_FUNCTION_IS_DISTINCT_FROM, nullRange, truth(false))
	isFalse := logical(pb.Function_FUNCTION_NOT, notFalse)
	reversedFalse := logical(pb.Function_FUNCTION_IS_NOT_DISTINCT_FROM, truth(false), nullRange)
	reversedNotFalse := logical(pb.Function_FUNCTION_IS_DISTINCT_FROM, truth(false), nullRange)
	same := logical(pb.Function_FUNCTION_IS_DISTINCT_FROM, truth(false), truth(false))
	different := logical(pb.Function_FUNCTION_IS_DISTINCT_FROM, truth(true), truth(false))
	paddedBound := func(padding int) *pb.Expression {
		args := make([]*pb.Expression, padding, padding+1)
		for i := range args {
			args[i] = truth(true)
		}
		return logical(pb.Function_FUNCTION_AND, append(args, equal("-1"))...)
	}
	for _, test := range []struct {
		name, coefficient string
		precision, scale  uint32
		count             int
		wantErr           bool
		filter            *pb.Expression
	}{
		{"Success: 38 input digits fit a singleton", nines38, 38, 4, 1, false, nil},
		{"Success: 37 input digits leave one spare digit for ten rows", nines37, 37, 4, 10, false, nil},
		{"Success: largest negative literal for two rows", "1", 37, 4, 2, false, nil},
		{"Success: negative full-scale fraction", "-" + nines38, 38, 38, 1, false, nil},
		{"Success: ten negative fractions sum below minus one", "-" + nines37, 37, 37, 10, false, nil},
		{"Success: no rows at maximum scale", "", 38, 38, 0, false, nil},
		{"Success: NULL without a coefficient", "", 37, 37, 2, false, nil},
		{"Error: 38 input digits leave no room for two rows", nines38, 38, 4, 2, true, nil},
		{"Error: eleven rows require two spare digits", nines37, 37, 4, 11, true, nil},
		{"Success: false excludes both full-width field values", nines38, 38, 4, 2, false, truth(false)},
		{"Success: NULL compared with the field excludes both full-width values", nines38, 38, 4, 2, false, nullRange},
		{"Error: null-safe inequality preserves both full-width values", nines38, 38, 4, 2, true, nullSafe},
		{"Success: NOT of UNKNOWN OR a field test cannot be true", nines38, 38, 4, 2, false, never},
		{"Success: typed NULL is never present", nines38, 38, 4, 2, false, absent},
		{"Success: UNKNOWN is never FALSE", nines38, 38, 4, 2, false, isFalse},
		{"Success: FALSE cannot match an UNKNOWN comparison", nines38, 38, 4, 2, false, reversedFalse},
		{"Success: FALSE differs from UNKNOWN on the singleton", nines38, 38, 4, 1, false, reversedNotFalse},
		{"Error: FALSE differs from UNKNOWN on both input rows", nines38, 38, 4, 2, true, reversedNotFalse},
		{"Success: identical Boolean literals exclude both inputs under IS DISTINCT FROM", nines38, 38, 4, 2, false, same},
		{"Error: different Boolean literals admit both inputs under IS DISTINCT FROM", nines38, 38, 4, 2, true, different},
		{"Error: UNKNOWN satisfies IS NOT FALSE", nines38, 38, 4, 2, true, notFalse},
		{"Error: a present false literal admits both rows", nines38, 38, 4, 2, true, logical(pb.Function_FUNCTION_IS_NOT_NULL, truth(false))},
		{"Error: NOT of UNKNOWN AND a false field test admits both values", nines38, 38, 4, 2, true, maybe},
		{"Error: true retains both full-width field values", nines38, 38, 4, 2, true, truth(true)},
		{"Success: null-only field sum retains both rows for other aggregates", "", 38, 4, 2, false, onlyNull},
		{"Success: fixed small coefficient at full precision repeats twice", "-1", 38, 4, 2, false, equal("-1")},
		{"Success: last fitting magnitude across a full input batch", fit4096, 38, 4, 4096, false, equal(fit4096)},
		{"Error: next magnitude sums to minus ten to the 38th", overflow4096, 38, 4, 4096, true, equal(overflow4096)},
		{"Success: required conjunct fixes the repeated coefficient", "-1", 38, 4, 2, false, logical(pb.Function_FUNCTION_AND, truth(true), equal("-1"))},
		{"Success: last in-budget operand fixes the coefficient", "-1", 38, 4, 2, false, paddedBound(60)},
		{"Error: fixed coefficient depends on an out-of-budget operand", "-1", 38, 4, 2, true, paddedBound(61)},
		{"Error: alternative permits unbounded coefficients", nines38, 38, 4, 2, true, logical(pb.Function_FUNCTION_OR, truth(true), equal("-1"))},
		{"Error: fixing a full-width coefficient does not bound its repeated sum", nines38, 38, 4, 2, true, equal(nines38)},
	} {
		typ := &pb.DataType{Kind: &pb.DataType_Decimal{Decimal: &pb.DecimalType{Precision: test.precision, Scale: test.scale}}}
		tab.Schema, err = model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{{Id: 7, Name: "amount", Type: typ}}})
		if err != nil {
			t.Fatal(err)
		}
		cell := &pb.Scalar{Type: typ, Value: &pb.Scalar_Null{Null: &pb.Null{}}}
		if test.coefficient != "" {
			cell.Value = &pb.Scalar_Decimal{Decimal: test.coefficient}
		}
		q.Select = nil
		q.Filter = test.filter
		full := &pb.DataType{Kind: &pb.DataType_Decimal{Decimal: &pb.DecimalType{Precision: 38, Scale: test.scale}}}
		literal := &pb.Scalar{Type: full, Value: &pb.Scalar_Decimal{Decimal: "-1"}}
		if test.count == 2 && test.coefficient != "" {
			literal.Value = &pb.Scalar_Decimal{Decimal: "-4" + nines37}
		}
		if test.count > 0 && test.coefficient == "" {
			literal.Value = &pb.Scalar_Null{Null: &pb.Null{}}
		}
		for _, arg := range []*pb.Expression{{Node: &pb.Expression_Literal{Literal: literal}}, col} {
			for _, distinct := range []bool{false, true} {
				sum := &pb.Call{Function: pb.Function_FUNCTION_SUM, Arguments: []*pb.Expression{arg}, Distinct: distinct}
				q.Select = append(q.Select, &pb.Projection{Label: "total", Expression: &pb.Expression{Node: &pb.Expression_Call{Call: sum}}})
			}
		}
		for _, v := range []*pb.Scalar{{Type: full, Value: &pb.Scalar_Decimal{Decimal: "-" + nines38}}, {Type: full, Value: &pb.Scalar_Null{Null: &pb.Null{}}}} {
			arg := &pb.Expression{Node: &pb.Expression_Literal{Literal: v}}
			sum := &pb.Call{Function: pb.Function_FUNCTION_SUM, Arguments: []*pb.Expression{arg}, Distinct: v.GetNull() == nil}
			q.Select = append(q.Select, &pb.Projection{Label: "total", Expression: &pb.Expression{Node: &pb.Expression_Call{Call: sum}}})
		}
		plan, err := model.FreezeQuery(ctx, q)
		if err != nil {
			t.Fatal(test.name, err)
		}
		row := &pb.Row{Values: []*pb.Scalar{cell}}
		wire := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "amount", Type: typ}}}}
		for range test.count {
			wire.Rows = append(wire.Rows, row)
		}
		input, err := model.FreezeBatch(ctx, wire)
		if err != nil {
			t.Fatal(err)
		}
		out, err := duckdb.ProjectRows(ctx, duckdb.RowsProject{Database: db, Compiler: c, Rows: compile.RowsArgs{Table: tab.Immutable(), Batch: input, Plan: plan}, Bytes: 512})
		if test.wantErr {
			if errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION || out.Wire() != nil {
				t.Fatal(test.name, "expected unsupported input without partial result", err)
			}
			continue
		}
		rows := out.Wire().GetRows()
		if err != nil || len(rows) != 1 || len(rows[0].Values) != 6 {
			t.Fatal(test.name, rows, err)
		}
		wantSum := ""
		if test.coefficient != "" {
			sum, ok := new(big.Int).SetString(test.coefficient, 10)
			if !ok {
				t.Fatal(test.name, "invalid coefficient fixture")
			}
			wantSum = sum.Mul(sum, big.NewInt(int64(test.count))).String()
		}
		literalSum, literalDistinct := "", ""
		if literal.GetNull() == nil && test.count != 0 {
			literalSum, literalDistinct = strconv.Itoa(-test.count), "-1"
			if literal.GetDecimal() != "-1" {
				literalSum, literalDistinct = "-"+nines37+"8", "-4"+nines37
			}
		}
		fullDistinct := ""
		if test.count != 0 {
			fullDistinct = "-" + nines38
		}
		for i, want := range []string{literalSum, literalDistinct, wantSum, test.coefficient, fullDistinct, ""} {
			if lit := test.filter.GetLiteral(); test.filter == nullRange || test.filter == never || test.filter == absent ||
				test.filter == isFalse || test.filter == reversedFalse || test.filter == same || lit != nil && !lit.GetBoolean() {
				want = ""
			}
			v := rows[0].Values[i]
			if v.Type.GetDecimal().GetPrecision() != 38 || v.Type.GetDecimal().GetScale() != test.scale ||
				(v.GetNull() != nil) != (want == "") || v.GetDecimal() != want {
				t.Fatal(test.name, "wrong widened coefficient or scale", v)
			}
		}
	}
}

// TestIntegerRanges executes global signed extrema and counts after range selection in a bound single-table
// relation. It checks field sums and bounded INT64 literal sums, including DISTINCT, totals outside the input range
// and typed NULL. Opposite values of equal magnitude can cancel to zero under DISTINCT without canceling the bag sum.
// A true HAVING on empty input retains the global aggregate row rather than treating it as zero explicit groups.
func TestIntegerRanges(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := openMemory(t)
	c, err := compile.New(ctx, compile.Limits{Depth: 8, Nodes: 48})
	if err != nil {
		t.Fatal(err)
	}
	tableID, err := model.ParseTableID(ctx, "00000000-0000-4000-8000-000000000001")
	if err != nil {
		t.Fatal(err)
	}
	col := &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 7}}}}
	call := func(fn pb.Function, args ...*pb.Expression) *pb.Expression {
		return &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: fn, Arguments: args}}}
	}
	for _, width := range []pb.PrimitiveType{pb.PrimitiveType_PRIMITIVE_TYPE_INT32, pb.PrimitiveType_PRIMITIVE_TYPE_INT64} {
		typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: width}}
		schema, err := model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{{Id: 7, Name: "key", Type: typ}}})
		if err != nil {
			t.Fatal(err)
		}
		var tab model.ImTable
		tab = tab.SetID(tableID)
		tab = tab.SetName(model.NewTableName("local", "r"))
		tab = tab.SetSchema(schema)
		tab = tab.SetMetadata(model.ObjectRef{Location: "fixture-only"})
		low, high := int64(math.MinInt64), int64(math.MaxInt64)
		if width == pb.PrimitiveType_PRIMITIVE_TYPE_INT32 {
			low, high = math.MinInt32, math.MaxInt32
		}
		value := func(n int64) *pb.Scalar { return &pb.Scalar{Type: typ, Value: &pb.Scalar_Integer{Integer: n}} }
		null := &pb.Scalar{Type: typ, Value: &pb.Scalar_Null{Null: &pb.Null{}}}
		input := []*pb.Scalar{null, value(low), value(0), value(0), value(high)}
		lowText, highText := strconv.FormatInt(low, 10), strconv.FormatInt(high, 10)
		doubleLow, doubleHigh := "-18446744073709551616", "18446744073709551614"
		if width == pb.PrimitiveType_PRIMITIVE_TYPE_INT32 {
			doubleLow, doubleHigh = "-4294967296", "4294967294"
		}
		tests := []struct {
			name            string
			values          []*pb.Scalar
			operator        pb.Function
			count, min, max int64
			sum, uniqueSum  string
		}{
			{"Success: less than zero", input, pb.Function_FUNCTION_LESS, 1, low, low, lowText, lowText},
			{"Success: less or equal includes both zeroes", input, pb.Function_FUNCTION_LESS_EQUAL, 3, low, 0, lowText, lowText},
			{"Success: greater than zero", input, pb.Function_FUNCTION_GREATER, 1, high, high, highText, highText},
			{"Success: greater or equal includes both zeroes", input, pb.Function_FUNCTION_GREATER_EQUAL, 3, 0, high, highText, highText},
			{"Success: extrema ignore NULL without a filter", input, 0, 4, low, high, "-1", "-1"},
			{"Success: doubled maximum", []*pb.Scalar{value(high), value(high)}, 0, 2, high, high, doubleHigh, highText},
			{"Success: duplicate maximum survives cancellation only in the bag sum",
				[]*pb.Scalar{value(high), value(high), null, value(-high)}, 0, 3, -high, high, highText, "0"},
			{"Success: doubled minimum", []*pb.Scalar{value(low), value(low)}, 0, 2, low, low, doubleLow, lowText},
			{"Success: only NULL yields typed NULL extrema", []*pb.Scalar{null}, 0, 0, 0, 0, "", ""},
			{"Success: empty input yields typed NULL extrema", nil, 0, 0, 0, 0, "", ""},
			{"Success: global HAVING retains an empty-input row", nil, pb.Function_FUNCTION_IS_NULL, 0, 0, 0, "", ""},
		}
		for _, test := range tests {
			wire := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "key", Type: typ}}}}
			for _, v := range test.values {
				wire.Rows = append(wire.Rows, &pb.Row{Values: []*pb.Scalar{v}})
			}
			b, err := model.FreezeBatch(ctx, wire)
			if err != nil {
				t.Fatal(err)
			}
			q := &pb.QueryPlan{From: &pb.Relation{Source: &pb.Relation_Table{Table: &pb.Scan{Table: &pb.TableIdentifier{Namespace: "local", Name: "r"}}}}}
			for _, fn := range []pb.Function{pb.Function_FUNCTION_COUNT, pb.Function_FUNCTION_MIN, pb.Function_FUNCTION_MAX} {
				expr := call(fn, col)
				expr.GetCall().Distinct = fn == pb.Function_FUNCTION_MAX
				q.Select = append(q.Select, &pb.Projection{Label: "out", Expression: expr})
			}
			wantValues := []int64{test.count, test.min, test.max}
			for _, distinct := range []bool{false, true} {
				expr := call(pb.Function_FUNCTION_SUM, col)
				expr.GetCall().Distinct = distinct
				q.Select = append(q.Select, &pb.Projection{Label: "sum", Expression: expr})
			}
			if width == pb.PrimitiveType_PRIMITIVE_TYPE_INT64 {
				for _, arg := range []struct {
					value    *pb.Scalar
					distinct bool
				}{{value(low), false}, {value(low), true}, {null, false}} {
					expr := call(pb.Function_FUNCTION_SUM, &pb.Expression{Node: &pb.Expression_Literal{Literal: arg.value}})
					expr.GetCall().Distinct = arg.distinct
					q.Select = append(q.Select, &pb.Projection{Label: "constant_sum", Expression: expr})
				}
			}
			if test.operator == pb.Function_FUNCTION_IS_NULL {
				q.Having = call(test.operator, call(pb.Function_FUNCTION_MIN, col))
				q.OrderBy = []*pb.Ordering{{Expression: call(pb.Function_FUNCTION_COUNT, col),
					Direction: pb.Direction_DIRECTION_DESCENDING, Nulls: pb.NullOrder_NULL_ORDER_FIRST}}
			} else if test.operator != 0 {
				q.Filter = call(test.operator, col, &pb.Expression{Node: &pb.Expression_Literal{Literal: value(0)}})
			}
			plan, err := model.FreezeQuery(ctx, q)
			if err != nil {
				t.Fatal(err)
			}
			got, err := duckdb.ProjectRows(ctx, duckdb.RowsProject{Database: db, Compiler: c, Rows: compile.RowsArgs{Table: tab, Batch: b, Plan: plan}, Bytes: 512})
			rows := got.Wire().GetRows()
			if err != nil || len(rows) != 1 || len(rows[0].Values) != len(q.Select) {
				t.Fatalf("%s/%s: missing aggregate row: %v", width, test.name, err)
			}
			for i, want := range wantValues {
				v := rows[0].Values[i]
				expect := width
				if i == 0 {
					expect = pb.PrimitiveType_PRIMITIVE_TYPE_INT64
				}
				wantNull := i != 0 && test.count == 0
				num, ok := v.Value.(*pb.Scalar_Integer)
				if v.Type.GetPrimitive() != expect || (v.GetNull() != nil) != wantNull || !wantNull && (!ok || num.Integer != want) {
					t.Fatalf("%s/%s: column %d: %v", width, test.name, i, v)
				}
			}
			sums := []string{test.sum, test.uniqueSum}
			if width == pb.PrimitiveType_PRIMITIVE_TYPE_INT64 {
				n := test.count
				if test.operator == 0 || test.operator == pb.Function_FUNCTION_IS_NULL {
					n = int64(len(test.values))
				}
				total, unique := "", ""
				if n != 0 {
					total, unique = new(big.Int).Mul(big.NewInt(low), big.NewInt(n)).String(), lowText
				}
				sums = append(sums, total, unique, "")
			}
			for i, want := range sums {
				v := rows[0].Values[len(wantValues)+i]
				text := v.GetDecimal()
				if width == pb.PrimitiveType_PRIMITIVE_TYPE_INT64 {
					if d := v.Type.GetDecimal(); d == nil || d.Precision != 38 || d.Scale != 0 {
						t.Fatalf("%s/%s: wrong wide SUM type: %v", width, test.name, v)
					}
				} else {
					if v.Type.GetPrimitive() != pb.PrimitiveType_PRIMITIVE_TYPE_INT64 {
						t.Fatalf("%s/%s: wrong SUM type: %v", width, test.name, v)
					}
					text = strconv.FormatInt(v.GetInteger(), 10)
				}
				if (v.GetNull() != nil) != (want == "") || want != "" && text != want {
					t.Fatalf("%s/%s: SUM column %d: got %v, want %q", width, test.name, i, v, want)
				}
			}
		}
	}
}
