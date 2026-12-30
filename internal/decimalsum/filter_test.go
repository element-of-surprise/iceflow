package decimalsum

import (
	"strings"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
)

// TestExcludesAll checks three-valued Boolean comparisons and NULL propagation without assuming a field is non-NULL.
func TestExcludesAll(t *testing.T) {
	t.Parallel()
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	null := &pb.Expression{Node: &pb.Expression_Literal{Literal: &pb.Scalar{Type: typ, Value: &pb.Scalar_Null{Null: &pb.Null{}}}}}
	zero := &pb.Expression{Node: &pb.Expression_Literal{Literal: &pb.Scalar{Type: typ, Value: &pb.Scalar_Integer{}}}}
	field := &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 1}}}}
	for _, test := range []struct {
		name  string
		fn    pb.Function
		left  *pb.Expression
		right *pb.Expression
		empty bool
	}{
		{"Success: ordinary equality cannot match a NULL field to NULL", pb.Function_FUNCTION_EQUAL, field, null, true},
		{"Success: ordinary inequality against NULL never holds", pb.Function_FUNCTION_NOT_EQUAL, null, field, true},
		{"Success: ordered equality bound is UNKNOWN even for two NULLs", pb.Function_FUNCTION_LESS_EQUAL, null, null, true},
		{"Success: null-safe equality can match NULL field values", pb.Function_FUNCTION_IS_NOT_DISTINCT_FROM, field, null, false},
		{"Success: null-safe inequality can match non-NULL field values", pb.Function_FUNCTION_IS_DISTINCT_FROM, null, field, false},
		{"Success: two literal NULLs cannot be distinct", pb.Function_FUNCTION_IS_DISTINCT_FROM, null, null, true},
		{"Success: zero cannot match literal NULL", pb.Function_FUNCTION_IS_NOT_DISTINCT_FROM, zero, null, true},
		{"Success: literal NULL is distinct from zero", pb.Function_FUNCTION_IS_DISTINCT_FROM, null, zero, false},
		{"Success: ordinary equality can match non-NULL field values", pb.Function_FUNCTION_EQUAL, field, field, false},
	} {
		filter := &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: test.fn, Arguments: []*pb.Expression{test.left, test.right}}}}
		if got := ExcludesAll(filter); got != test.empty {
			t.Errorf("%s: got %t, want %t", test.name, got, test.empty)
		}
	}
	boolean := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN}}
	values := []*pb.Scalar{
		{Type: boolean, Value: &pb.Scalar_Boolean{}},
		{Type: boolean, Value: &pb.Scalar_Null{Null: &pb.Null{}}},
		{Type: boolean, Value: &pb.Scalar_Boolean{Boolean: true}},
	}
	call := func(fn pb.Function, args ...*pb.Expression) *pb.Expression {
		return &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: fn, Arguments: args}}}
	}
	lit := func(s *pb.Scalar) *pb.Expression { return &pb.Expression{Node: &pb.Expression_Literal{Literal: s}} }
	for _, test := range []struct {
		name string
		arg  *pb.Expression
		want bool
	}{
		{"Success: FALSE masks nullable input", call(pb.Function_FUNCTION_AND, lit(values[1]), lit(values[0])), true},
		{"Success: TRUE masks nullable input", call(pb.Function_FUNCTION_OR, field, lit(values[2])), true},
		{"Success: total predicates have a non-NULL conjunction", call(pb.Function_FUNCTION_AND,
			call(pb.Function_FUNCTION_IS_NULL, field), call(pb.Function_FUNCTION_IS_DISTINCT_FROM, field, null)), true},
		{"Success: FALSE does not mask nullable disjunct", call(pb.Function_FUNCTION_OR, lit(values[0]), field), false},
		{"Success: TRUE does not mask nullable conjunct", call(pb.Function_FUNCTION_AND, field, lit(values[2])), false},
	} {
		if got := KeepsAll(call(pb.Function_FUNCTION_IS_NOT_NULL, test.arg)); got != test.want {
			t.Errorf("%s: got %t, want %t", test.name, got, test.want)
		}
	}
	nested := lit(values[0])
	for range 61 {
		nested = call(pb.Function_FUNCTION_NOT, nested)
	}
	if !KeepsAll(call(pb.Function_FUNCTION_EQUAL, nested, lit(values[2]))) ||
		KeepsAll(call(pb.Function_FUNCTION_NOT_EQUAL, call(pb.Function_FUNCTION_NOT, nested), lit(values[2]))) {
		t.Fatal("ordinary comparison retention must use the operand only within the shared node budget")
	}
	for _, v := range values {
		for _, op := range []pb.Function{pb.Function_FUNCTION_IS_NULL, pb.Function_FUNCTION_IS_NOT_NULL} {
			e := call(op, lit(v))
			trueResult := (v.GetNull() != nil) == (op == pb.Function_FUNCTION_IS_NULL)
			if ExcludesAll(e) == trueResult || ExcludesAll(call(pb.Function_FUNCTION_NOT, e)) != trueResult {
				t.Fatalf("wrong nullness for %v under %s", v, op)
			}
		}
	}
	absent := call(pb.Function_FUNCTION_IS_NULL, lit(values[0]))
	for range 62 {
		absent = call(pb.Function_FUNCTION_NOT, absent)
	}
	if !ExcludesAll(absent) || ExcludesAll(call(pb.Function_FUNCTION_AND, absent, lit(values[0]))) {
		t.Fatal("literal nullness proof did not respect the remaining node budget")
	}
	negatedNull := lit(values[1])
	for range 62 {
		negatedNull = call(pb.Function_FUNCTION_NOT, negatedNull)
	}
	if !KeepsAll(call(pb.Function_FUNCTION_IS_NULL, negatedNull)) ||
		KeepsAll(call(pb.Function_FUNCTION_IS_NULL, call(pb.Function_FUNCTION_NOT, negatedNull))) {
		t.Fatal("nullness proof through NOT must charge each negation and its operand")
	}
	// With 61 NOTs the comparison and both operands exactly fit. With 62, only its first operand fits.
	for _, test := range []struct {
		first, second *pb.Expression
		nots          int
		proves        bool
	}{
		{field, null, 61, true}, {field, null, 62, false}, {null, field, 62, true}, {null, field, 63, false},
		{lit(values[2]), lit(values[2]), 61, true}, {lit(values[2]), lit(values[0]), 62, false},
	} {
		e := call(pb.Function_FUNCTION_EQUAL, test.first, test.second)
		for range test.nots {
			e = call(pb.Function_FUNCTION_NOT, e)
		}
		if got := ExcludesAll(e); got != test.proves {
			t.Errorf("comparison under %d negations: got %t, want %t", test.nots, got, test.proves)
		}
	}
	// In the ordering FALSE < UNKNOWN < TRUE, AND is minimum, OR maximum, and NOT reverses the order.
	for a, x := range values {
		for b, y := range values {
			for _, fn := range []pb.Function{pb.Function_FUNCTION_EQUAL, pb.Function_FUNCTION_NOT_EQUAL} {
				unknown := a == 1 || b == 1
				truth := (a == b) == (fn == pb.Function_FUNCTION_EQUAL)
				// Double negation preserves all three values while making one operand a predicate rather than a literal.
				predicate := call(pb.Function_FUNCTION_NOT, call(pb.Function_FUNCTION_NOT, lit(y)))
				for _, e := range []*pb.Expression{call(fn, lit(x), lit(y)), call(fn, lit(x), predicate), call(fn, predicate, lit(x))} {
					if KeepsAll(e) != (!unknown && truth) || KeepsAll(call(pb.Function_FUNCTION_NOT, e)) != (!unknown && !truth) {
						t.Fatalf("incorrect ordinary comparison retention for %d %s %d or its negation", a, fn, b)
					}
					if ExcludesAll(e) != (unknown || !truth) || ExcludesAll(call(pb.Function_FUNCTION_NOT, e)) != (unknown || truth) {
						t.Fatalf("incorrect ordinary comparison for %d %s %d or its negation", a, fn, b)
					}
				}
			}
			for _, fn := range []pb.Function{pb.Function_FUNCTION_IS_DISTINCT_FROM, pb.Function_FUNCTION_IS_NOT_DISTINCT_FROM} {
				e := call(fn, lit(x), lit(y))
				equal := (a == b) == (fn == pb.Function_FUNCTION_IS_NOT_DISTINCT_FROM)
				if ExcludesAll(e) == equal || ExcludesAll(call(pb.Function_FUNCTION_NOT, e)) != equal {
					t.Fatalf("incorrect null-safe truth bound for %d %s %d or its negation", a, fn, b)
				}
				if x.GetNull() == nil {
					predicate := call(pb.Function_FUNCTION_NOT, call(pb.Function_FUNCTION_NOT, lit(y)))
					for _, wrapped := range []*pb.Expression{call(fn, lit(x), predicate), call(fn, predicate, lit(x))} {
						if KeepsAll(wrapped) != equal || ExcludesAll(wrapped) == equal {
							t.Fatalf("incorrect null-safe predicate comparison for %d %s %d", a, fn, b)
						}
					}
				}
			}
			for _, fn := range []pb.Function{pb.Function_FUNCTION_AND, pb.Function_FUNCTION_OR} {
				e := call(fn, lit(x), lit(y))
				truth := min(a, b)
				if fn == pb.Function_FUNCTION_OR {
					truth = max(a, b)
				}
				if ExcludesAll(e) != (truth != 2) || ExcludesAll(call(pb.Function_FUNCTION_NOT, e)) != (truth != 0) {
					t.Fatalf("incorrect truth bound for %d %s %d or its negation", a, fn, b)
				}
				if KeepsAll(e) != (truth == 2) || KeepsAll(call(pb.Function_FUNCTION_NOT, e)) != (truth == 0) {
					t.Fatalf("incorrect retention bound for %d %s %d or its negation", a, fn, b)
				}
			}
		}
	}
	e := lit(values[1])
	unknown := call(pb.Function_FUNCTION_EQUAL, field, null)
	for _, args := range [][]*pb.Expression{{unknown, lit(values[0])}, {lit(values[0]), unknown}} {
		test := call(pb.Function_FUNCTION_IS_NOT_DISTINCT_FROM, args...)
		for range 59 {
			test = call(pb.Function_FUNCTION_AND, test, lit(values[2]))
		}
		if !ExcludesAll(test) || ExcludesAll(call(pb.Function_FUNCTION_AND, test, lit(values[2]))) {
			t.Fatal("Boolean truth test did not charge its literal and compared expression at the node boundary")
		}
	}
	for range 63 {
		e = call(pb.Function_FUNCTION_NOT, e)
	}
	if !ExcludesAll(e) || ExcludesAll(call(pb.Function_FUNCTION_NOT, e)) {
		t.Fatal("an unexamined operand supplied a truth bound or the in-budget NULL proof was lost")
	}
	args := make([]*pb.Expression, 63)
	for i := range args {
		args[i] = lit(values[1])
	}
	if !ExcludesAll(call(pb.Function_FUNCTION_OR, args...)) || ExcludesAll(call(pb.Function_FUNCTION_OR, append(args, lit(values[2]))...)) {
		t.Fatal("a wide OR ignored an unexamined operand or lost its all-NULL bound")
	}
	args[62] = lit(values[2])
	if !KeepsAll(call(pb.Function_FUNCTION_OR, args...)) || KeepsAll(call(pb.Function_FUNCTION_OR, append([]*pb.Expression{field}, args...)...)) {
		t.Fatal("a wide OR missed its in-budget TRUE or proved retention from an unexamined operand")
	}
	present := func(args []*pb.Expression) bool {
		return KeepsAll(call(pb.Function_FUNCTION_IS_NOT_NULL, call(pb.Function_FUNCTION_OR, args...)))
	}
	if !present(args[1:]) || present(args) {
		t.Fatal("a null test must charge the OR itself and reach its decisive literal within the remaining budget")
	}
}

// TestWhere checks how a filter fixes one field, independently of name resolution or native evaluation.
func TestWhere(t *testing.T) {
	t.Parallel()
	column := &pb.ColumnReference{Binding: "r", Column: &pb.ColumnReference_FieldId{FieldId: 7}}
	field := &pb.Expression{Node: &pb.Expression_Column{Column: column}}
	typ := &pb.DataType{Kind: &pb.DataType_Decimal{Decimal: &pb.DecimalType{Precision: 38, Scale: 4}}}
	lit := &pb.Expression{Node: &pb.Expression_Literal{Literal: &pb.Scalar{Type: typ, Value: &pb.Scalar_Decimal{Decimal: strings.Repeat("9", 38)}}}}
	for _, test := range []struct {
		name                      string
		fn                        pb.Function
		args                      []*pb.Expression
		fixed, ordinary, distinct bool
	}{
		{"Success: null-only field contributes nothing", pb.Function_FUNCTION_IS_NULL, []*pb.Expression{field}, true, true, true},
		{"Success: maximum coefficient can contribute only once", pb.Function_FUNCTION_EQUAL, []*pb.Expression{lit, field}, true, false, true},
		{"Success: null-safe equality fixes the left operand", pb.Function_FUNCTION_IS_NOT_DISTINCT_FROM, []*pb.Expression{field, lit}, true, false, true},
		{"Error: inequality admits many coefficients", pb.Function_FUNCTION_NOT_EQUAL, []*pb.Expression{field, lit}, false, false, false},
		{"Error: equality between fields does not fix a coefficient", pb.Function_FUNCTION_EQUAL, []*pb.Expression{field, field}, false, false, false},
	} {
		bounds := Where(&pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: test.fn, Arguments: test.args}}})
		var b Bound
		if len(bounds) > 1 {
			t.Fatal(test.name, "multiple bounds from one test")
		}
		if len(bounds) != 0 {
			b = bounds[0]
		}
		if (b.Column == column) != test.fixed || b.Fits(false, 2) != test.ordinary || b.Fits(true, 2) != test.distinct {
			t.Errorf("%s: bound %v, ordinary %t, distinct %t", test.name, b.Column, b.Fits(false, 2), b.Fits(true, 2))
		}
		call := func(fn pb.Function, args ...*pb.Expression) *pb.Expression {
			return &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: fn, Arguments: args}}}
		}
		isNull := call(pb.Function_FUNCTION_IS_NULL, field)
		args := make([]*pb.Expression, 64)
		for i := range args {
			args[i] = field
		}
		args[61], args[62] = isNull, isNull
		if got := Where(call(pb.Function_FUNCTION_AND, args...)); len(got) != 1 || got[0].Column != column {
			t.Fatal("conjunct proof missed the last in-budget bound or inspected the next one")
		}
		args[61], args[62] = field, isNull
		if got := Where(call(pb.Function_FUNCTION_AND, args...)); len(got) != 0 {
			t.Fatal("a null test supplied a bound without inspecting its column")
		}
		args[62] = field
		equal := call(pb.Function_FUNCTION_EQUAL, lit, field)
		args[61] = equal
		if got := Where(call(pb.Function_FUNCTION_AND, args...)); len(got) != 0 {
			t.Fatal("an equality supplied a bound without inspecting both operands")
		}
		args[60] = equal
		if got := Where(call(pb.Function_FUNCTION_AND, args...)); len(got) != 1 || got[0].Column != column {
			t.Fatal("an equality that exactly fit its budget lost its bound")
		}
		alternative := call(pb.Function_FUNCTION_OR, isNull, field)
		negated := call(pb.Function_FUNCTION_NOT, isNull)
		if got := Where(call(pb.Function_FUNCTION_AND, alternative, negated)); len(got) != 0 {
			t.Fatal("a disjunct or negated null test was treated as required")
		}
	}
}
