package adapter

import (
	"fmt"

	"github.com/element-of-surprise/iceflow/internal/decimalsum"
	"github.com/element-of-surprise/iceflow/internal/decimaltext"
	pb "github.com/element-of-surprise/iceflow/proto"
	pg "github.com/pganalyze/pg_query_go/v6"
)

// aggregateTarget binds COUNT, signed integer, temporal, bytea or explicitly collated text MIN/MAX and INT32 SUM.
// Each aggregate accepts DISTINCT on its supported column types; text requires explicit binary collation.
// A direct whole-table binding can additionally count or take extrema of decimal fields. MIN/MAX accept signed integer,
// temporal and bytea literals and explicitly C-collated text literals, including typed NULLs. COUNT also accepts
// star, Boolean, untyped NULL, and explicitly typed decimal, text or UUID literals. DISTINCT counts at most one
// constant. An explicit qualifier must be pg_catalog.
// Unqualified calls require a fixture without shadowing user-defined functions.
func (b *filterBinding) aggregateTarget(node *pg.Node, label string) (*pb.Projection, error) {
	return bindAggregate(node, label, false, b.aggregateColumn)
}

// wideAggregate admits wide sums and decimal literal extrema for uses that do not expose unconstrained numeric:
// null tests, sort keys, and projections that separately verify the explicit result cast.
func (b *filterBinding) wideAggregate(node *pg.Node, label string) (*pb.Projection, error) {
	p, err := bindAggregate(node, label, true, b.aggregateColumn)
	if err != nil {
		return nil, err
	}
	if c := p.Expression.GetCall(); c.Function == pb.Function_FUNCTION_SUM {
		if !b.sums.fits(c, b.aggregateDecimal(c.Arguments[0])) {
			return nil, fmt.Errorf("decimal SUM input exceeds supported precision")
		}
	}
	return p, nil
}

// aggregateDecimal returns the input's declared decimal type for either a literal or a resolved table field.
func (b *filterBinding) aggregateDecimal(arg *pb.Expression) *pb.DecimalType {
	if lit := arg.GetLiteral(); lit != nil {
		return lit.Type.GetDecimal()
	}
	return b.aggregateDecimals[arg.GetColumn().GetFieldId()]
}

// sumField identifies a directly bound input column. Two scans of the same table still have different bindings.
type sumField struct {
	binding string
	id      int32
}

// sumBounds records the grouping keys needed by wide DISTINCT sums while a single fixture plan is being bound.
type sumBounds struct {
	empty  bool
	filter []decimalsum.Bound
	keys   map[sumField]bool
}

// filterSumBounds records a WHERE that excludes all rows or fixes direct decimal fields through required conjuncts.
func filterSumBounds(filter *pb.Expression) sumBounds {
	return sumBounds{empty: decimalsum.ExcludesAll(filter), filter: decimalsum.Where(filter)}
}

// fits checks 4096-row headroom using the field's precision or its WHERE-constrained coefficient. A DISTINCT
// field that needs a grouping guarantee is provisionally accepted; finish must discharge it before returning the plan.
func (b *sumBounds) fits(call *pb.Call, d *pb.DecimalType) bool {
	if b.empty || d.GetPrecision() <= 34 {
		return true
	}
	arg := call.Arguments[0]
	if lit := arg.GetLiteral(); lit != nil {
		return call.Distinct || lit.GetNull() != nil || decimaltext.RepeatedFits(lit.GetDecimal(), 4096)
	}
	col := arg.GetColumn()
	for _, bound := range b.filter {
		if f := bound.Column; col.GetFieldId() > 0 && f.GetFieldId() == col.GetFieldId() && f.Binding == col.Binding && bound.Fits(call.Distinct, 4096) {
			return true
		}
	}
	if !call.Distinct || col.GetFieldId() <= 0 {
		return false
	}
	if b.keys == nil {
		b.keys = make(map[sumField]bool)
	}
	b.keys[sumField{col.Binding, col.GetFieldId()}] = true
	return true
}

// finish consumes the actual resolved grouping tuple, not SELECT labels or HAVING predicates.
func (b *sumBounds) finish(groups []*pb.Expression) error {
	if len(b.keys) == 0 {
		return nil
	}
	for _, g := range groups {
		col := g.GetColumn()
		delete(b.keys, sumField{col.GetBinding(), col.GetFieldId()})
	}
	if len(b.keys) != 0 {
		return fmt.Errorf("wide DISTINCT decimal SUM requires its input field in GROUP BY")
	}
	return nil
}

// aggregateColumn resolves a single-table field and reports whether its decimal type was explicitly bound.
func (b *filterBinding) aggregateColumn(node *pg.Node) (*pb.Expression, pb.PrimitiveType, bool, error) {
	field, ok := inputField(node, b.relation)
	n := field.GetString_()
	id, found := b.ids[n.GetSval()]
	if !ok || !only(field, "string") || !only(n, "sval") || !found {
		return nil, 0, false, fmt.Errorf("aggregate requires a bound input column")
	}
	return fieldExpr(id), b.types[id], b.aggregateDecimals[id] != nil, nil
}

// aggregateColumn resolves a direct field against the selected input namespace, without losing its binding.
type aggregateColumn func(*pg.Node) (*pb.Expression, pb.PrimitiveType, bool, error)

// bindAggregate checks the built-in, collation and argument type. wide allows a BIGINT or decimal sum only for
// a bounded caller that checks precision and requires an exact cast when projecting the result. The same callers
// may bind extrema of exact decimal literals whose input supplies both precision and scale. Literal SUM
// arguments must resolve to INT32, or INT64 or explicit numeric(p,s) on the wide path, without guessing a bare NULL's type.
func bindAggregate(node *pg.Node, label string, wide bool, resolve aggregateColumn) (*pb.Projection, error) {
	f := node.GetFuncCall()
	if !only(node, "func_call") || !only(f, "funcname", "args", "agg_star", "agg_distinct", "funcformat", "location") ||
		f.Funcformat != pg.CoercionForm_COERCE_EXPLICIT_CALL || len(f.Funcname) < 1 || len(f.Funcname) > 2 {
		return nil, fmt.Errorf("unsupported aggregate call")
	}
	if len(f.Funcname) == 2 {
		schema := f.Funcname[0]
		if !only(schema, "string") || !only(schema.GetString_(), "sval") || schema.GetString_().GetSval() != "pg_catalog" {
			return nil, fmt.Errorf("aggregate qualifier must be pg_catalog")
		}
	}
	name := f.Funcname[len(f.Funcname)-1]
	if !only(name, "string") || !only(name.GetString_(), "sval") {
		return nil, fmt.Errorf("expected aggregate name")
	}
	builtin := name.GetString_().GetSval()
	call := &pb.Call{Distinct: f.AggDistinct}
	switch builtin {
	case "count":
		call.Function = pb.Function_FUNCTION_COUNT
	case "min":
		call.Function = pb.Function_FUNCTION_MIN
	case "max":
		call.Function = pb.Function_FUNCTION_MAX
	case "sum":
		call.Function = pb.Function_FUNCTION_SUM
	default:
		return nil, fmt.Errorf("unsupported aggregate %q", builtin)
	}
	switch {
	case builtin == "count" && f.AggStar && !f.AggDistinct && len(f.Args) == 0:
	case !f.AggStar && len(f.Args) == 1:
		input := f.Args[0]
		binary := input.GetCollateClause() != nil
		if binary {
			var err error
			input, err = binaryInput(input)
			if err != nil {
				return nil, err
			}
		}
		if input.GetAConst() != nil || input.GetTypeCast() != nil {
			arg, err := countLiteral(input)
			if err != nil {
				return nil, err
			}
			kind := arg.GetLiteral().Type.GetPrimitive()
			if binary && kind != pb.PrimitiveType_PRIMITIVE_TYPE_STRING {
				return nil, fmt.Errorf("collation requires a text literal")
			}
			decimal := wide && arg.GetLiteral().Type.GetDecimal() != nil
			if builtin == "sum" && (input.GetAConst().GetIsnull() || kind != pb.PrimitiveType_PRIMITIVE_TYPE_INT32 &&
				!(wide && kind == pb.PrimitiveType_PRIMITIVE_TYPE_INT64) && !decimal) {
				return nil, fmt.Errorf("literal SUM requires a supported integer or decimal type")
			}
			if (builtin == "min" || builtin == "max") && !binary && !decimal && (input.GetAConst().GetIsnull() || !orderedAggregatePrimitive(kind)) {
				return nil, fmt.Errorf("%s requires a typed, ordered literal", builtin)
			}
			call.Arguments = []*pb.Expression{arg}
			break
		}
		field, kind, decimal, err := resolve(input)
		if err != nil {
			return nil, err
		}
		if !decimal {
			if _, err := observationType(kind); err != nil {
				return nil, err
			}
		}
		if binary && kind != pb.PrimitiveType_PRIMITIVE_TYPE_STRING {
			return nil, fmt.Errorf("collation requires a string input")
		}
		if f.AggDistinct && kind == pb.PrimitiveType_PRIMITIVE_TYPE_STRING && !binary {
			return nil, fmt.Errorf("aggregate DISTINCT on text requires a collation binding")
		}
		switch builtin {
		case "sum":
			if kind != pb.PrimitiveType_PRIMITIVE_TYPE_INT32 && !(wide && (kind == pb.PrimitiveType_PRIMITIVE_TYPE_INT64 || decimal)) {
				return nil, fmt.Errorf("SUM requires INT32 input or an exact numeric result cast on a supported field")
			}
		case "min", "max":
			if !orderedAggregatePrimitive(kind) && !binary && !decimal {
				return nil, fmt.Errorf("%s requires signed integer, temporal, bytea or explicitly collated text input", builtin)
			}
		}
		call.Arguments = []*pb.Expression{field}
	default:
		return nil, fmt.Errorf("unsupported %s arguments", builtin)
	}
	if label == "" {
		label = builtin
	}
	return &pb.Projection{Label: label, Expression: &pb.Expression{Node: &pb.Expression_Call{Call: call}}}, nil
}

// orderedAggregatePrimitive reports the PostgreSQL extrema types bound without a collation or decimal declaration.
func orderedAggregatePrimitive(kind pb.PrimitiveType) bool {
	switch kind {
	case pb.PrimitiveType_PRIMITIVE_TYPE_INT32, pb.PrimitiveType_PRIMITIVE_TYPE_INT64, pb.PrimitiveType_PRIMITIVE_TYPE_BINARY,
		pb.PrimitiveType_PRIMITIVE_TYPE_DATE, pb.PrimitiveType_PRIMITIVE_TYPE_TIME,
		pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP, pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ:
		return true
	}
	return false
}

// decimalAggregate binds field and literal aggregates with explicit numeric result metadata. PostgreSQL
// drops numeric typmod from decimal extrema and wide SUM. Only a cast matching the exact result can be elided.
func (b *filterBinding) decimalAggregate(t *pg.ResTarget) (*pb.Projection, error) {
	node := t.Val
	cast := node.GetTypeCast()
	if cast != nil {
		if !only(node, "type_cast") || !only(cast, "arg", "type_name", "location") {
			return nil, fmt.Errorf("decimal aggregate result requires an exact numeric cast")
		}
		node = cast.Arg
	}
	p, err := b.wideAggregate(node, t.Name)
	if err != nil {
		return nil, err
	}
	call := p.Expression.GetCall()
	switch call.Function {
	case pb.Function_FUNCTION_SUM:
		d := b.aggregateDecimal(call.Arguments[0])
		if aggregateKind(call, b.types) == pb.PrimitiveType_PRIMITIVE_TYPE_UNSPECIFIED {
			if exactNumeric(cast.GetTypeName(), &pb.DecimalType{Precision: 38, Scale: d.GetScale()}) {
				return p, nil
			}
			return nil, fmt.Errorf("wide SUM projection requires numeric(38,s) at the input scale")
		}
		fallthrough
	case pb.Function_FUNCTION_COUNT:
		if cast == nil {
			return p, nil
		}
	case pb.Function_FUNCTION_MIN, pb.Function_FUNCTION_MAX:
		d := b.aggregateDecimal(call.Arguments[0])
		if d == nil && cast == nil || d != nil && exactNumeric(cast.GetTypeName(), d) {
			return p, nil
		}
	}
	return nil, fmt.Errorf("numeric cast does not match the aggregate result")
}

// exactNumeric recognizes pg_catalog.numeric(p,s) at the field's exact precision and scale. With one modifier,
// PostgreSQL supplies scale zero, not the scale of the input.
func exactNumeric(t *pg.TypeName, d *pb.DecimalType) bool {
	if !only(t, "names", "typmods", "typemod", "location") || t.Typemod != -1 || len(t.Names) != 2 {
		return false
	}
	if len(t.Typmods) != 2 && !(len(t.Typmods) == 1 && d.Scale == 0) {
		return false
	}
	for i, name := range []string{"pg_catalog", "numeric"} {
		n := t.Names[i]
		if !only(n, "string") || !only(n.GetString_(), "sval") || n.GetString_().Sval != name {
			return false
		}
	}
	want := [2]uint32{d.Precision, d.Scale}
	for i, n := range t.Typmods {
		c := n.GetAConst()
		if !only(n, "a_const") || !only(c, "ival", "location") || !only(c.GetIval(), "ival") || int64(c.GetIval().Ival) != int64(want[i]) {
			return false
		}
	}
	return true
}

// comparisonOp distinguishes ordinary and null-safe comparisons by their AST kind without changing operand order.
func comparisonOp(kind pg.A_Expr_Kind, symbol string) (pb.Function, error) {
	switch kind {
	case pg.A_Expr_Kind_AEXPR_DISTINCT:
		if symbol == "=" {
			return pb.Function_FUNCTION_IS_DISTINCT_FROM, nil
		}
	case pg.A_Expr_Kind_AEXPR_NOT_DISTINCT:
		if symbol == "=" {
			return pb.Function_FUNCTION_IS_NOT_DISTINCT_FROM, nil
		}
	}
	if kind != pg.A_Expr_Kind_AEXPR_OP {
		return 0, fmt.Errorf("unsupported comparison kind or operator")
	}
	switch symbol {
	case "=":
		return pb.Function_FUNCTION_EQUAL, nil
	case "<>":
		return pb.Function_FUNCTION_NOT_EQUAL, nil
	case "<":
		return pb.Function_FUNCTION_LESS, nil
	case "<=":
		return pb.Function_FUNCTION_LESS_EQUAL, nil
	case ">":
		return pb.Function_FUNCTION_GREATER, nil
	case ">=":
		return pb.Function_FUNCTION_GREATER_EQUAL, nil
	}
	return 0, fmt.Errorf("unsupported comparison operator")
}

// aggregateKind returns the primitive result of a bound aggregate, or zero for a decimal result.
func aggregateKind(call *pb.Call, types map[int32]pb.PrimitiveType) pb.PrimitiveType {
	if call.Function == pb.Function_FUNCTION_MIN || call.Function == pb.Function_FUNCTION_MAX {
		if lit := call.Arguments[0].GetLiteral(); lit != nil {
			return lit.Type.GetPrimitive()
		}
		return types[call.Arguments[0].GetColumn().GetFieldId()]
	}
	if call.Function == pb.Function_FUNCTION_SUM {
		arg := call.Arguments[0]
		kind := types[arg.GetColumn().GetFieldId()]
		if lit := arg.GetLiteral(); lit != nil {
			kind = lit.Type.GetPrimitive()
		}
		if kind != pb.PrimitiveType_PRIMITIVE_TYPE_INT32 {
			return pb.PrimitiveType_PRIMITIVE_TYPE_UNSPECIFIED
		}
	}
	return pb.PrimitiveType_PRIMITIVE_TYPE_INT64 // COUNT and SUM(INT32).
}

// countLiteral preserves the inferred integer or Boolean type, or the explicit supported cast type of a literal.
// Text requires an explicit cast of a string or NULL, never conversion from another type. Untyped NULL uses INT32
// because only its absence matters to COUNT. A bounded numeric cast supplies its own precision and scale;
// the exact decimal binder checks the full cast shape and refuses rounding.
func countLiteral(input *pg.Node) (*pb.Expression, error) {
	if cast := input.GetTypeCast(); cast != nil {
		kind := literalCastType(cast.TypeName)
		if mods := cast.TypeName.GetTypmods(); kind == 0 && (len(mods) == 1 || len(mods) == 2) {
			p, s := mods[0].GetAConst().GetIval().GetIval(), int32(0)
			if len(mods) == 2 {
				s = mods[1].GetAConst().GetIval().GetIval()
			}
			if p >= 1 && p <= 38 && s >= 0 && s <= p {
				return exactDecimalLiteral(input, &pb.DecimalType{Precision: uint32(p), Scale: uint32(s)})
			}
		}
		if kind == pb.PrimitiveType_PRIMITIVE_TYPE_STRING {
			return textLiteral(input)
		}
		return comparisonLiteral(input, kind)
	}
	c := input.GetAConst()
	kind := pb.PrimitiveType_PRIMITIVE_TYPE_INT32
	if c.GetBoolval() != nil {
		kind = pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN
	} else if c.GetFval() != nil {
		var err error
		_, kind, err = decimalInteger(c.GetFval().Fval)
		if err != nil {
			return nil, err
		}
	}
	return comparisonLiteral(input, kind)
}

// having binds predicates on grouping keys and null tests or comparisons on supported aggregates.
// Text extrema require explicitly binary-collated inputs; their comparison accepts another such extremum or a literal.
// Decimal extrema compare at their declared precision and scale. In a keyed group either comparison operand
// may be a grouping field of the aggregate's exact type.
func (b *filterBinding) having(node *pg.Node, depth int) (*pb.Expression, error) {
	a := node.GetAExpr()
	if b.grouped != nil && node.GetNullTest().GetArg().GetFuncCall() == nil &&
		a.GetLexpr().GetFuncCall() == nil && a.GetRexpr().GetFuncCall() == nil {
		return b.leaf(node, depth)
	}
	if n := node.GetNullTest(); n != nil {
		op, err := nullOperator(node)
		if err != nil {
			return nil, err
		}
		p, err := b.wideAggregate(n.Arg, "")
		if err != nil {
			return nil, err
		}
		return predicateCall(op, []*pb.Expression{p.Expression}), nil
	}
	if !only(node, "a_expr") || !only(a, "kind", "name", "lexpr", "rexpr", "location") ||
		len(a.Name) != 1 || !only(a.Name[0], "string") || !only(a.Name[0].GetString_(), "sval") {
		return nil, fmt.Errorf("HAVING requires a binary aggregate comparison")
	}
	op, err := comparisonOp(a.Kind, a.Name[0].GetString_().Sval)
	if err != nil {
		return nil, err
	}
	nodes := [2]*pg.Node{a.Lexpr, a.Rexpr}
	args := make([]*pb.Expression, 2)
	var kind pb.PrimitiveType
	var decimal *pb.DecimalType
	lookup := decimalLookup(func(col *pb.ColumnReference) *pb.DecimalType { return b.aggregateDecimals[col.GetFieldId()] })
	for i, n := range nodes {
		if n.GetFuncCall() == nil {
			continue
		}
		p, err := b.aggregateTarget(n, "")
		if err != nil {
			return nil, err
		}
		k := aggregateKind(p.Expression.GetCall(), b.types)
		d := lookup.result(p.Expression, k)
		if d == nil && !comparisonKey(k) && k != pb.PrimitiveType_PRIMITIVE_TYPE_STRING ||
			i == 1 && args[0] != nil && (kind != k || !decimal.EqualVT(d)) {
			return nil, fmt.Errorf("HAVING requires matching aggregate types")
		}
		kind, decimal, args[i] = k, d, p.Expression
	}
	if kind == 0 && decimal == nil {
		return nil, fmt.Errorf("global HAVING comparison requires a supported aggregate or two signed integer literals")
	}
	for i, n := range nodes {
		if args[i] == nil {
			if decimal != nil && b.grouped != nil {
				args[i], err = b.decimalOperand(n, decimal)
			} else if decimal != nil {
				args[i], err = exactDecimalLiteral(n, decimal)
			} else if kind == pb.PrimitiveType_PRIMITIVE_TYPE_STRING {
				args[i], err = textLiteral(n)
			} else if b.grouped != nil {
				args[i], err = b.comparisonOperand(n, kind)
			} else {
				args[i], err = comparisonLiteral(n, kind)
			}
			if err != nil {
				return nil, err
			}
		}
	}
	return predicateCall(op, args), nil
}
