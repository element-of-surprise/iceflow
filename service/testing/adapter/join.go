package adapter

import (
	"fmt"
	"slices"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/model"
	pg "github.com/pganalyze/pg_query_go/v6"
)

// JoinedProjection binds a SELECT of stars or optionally labeled direct columns from two table scans on integer,
// temporal, Boolean, UUID or binary columns of identical type, or a Cartesian product written as CROSS JOIN or a FROM list.
// A self-join reuses one description for both scans and requires distinct visible qualifiers. If the caller
// supplies two descriptions of the same name they must be the same pointer. Table aliases hide
// the original qualifier. Positional column aliases replace a prefix of each input's names
// without changing field IDs or types; visible names within an input must be distinct. USING merges same-type keys
// in clause order. A USING alias qualifies just those merged keys, without hiding either input; its star
// expands in USING order. NATURAL joins merge all common names in left schema order. Without a common name,
// NATURAL INNER is a Cartesian product and the outer forms preserve their sides using ON TRUE.
// A Boolean literal or NULL as the entire ON condition preserves the requested join kind and merges no fields.
// INNER, LEFT and RIGHT also accept a Boolean field, field truth or null test, or comparison of a direct field
// with a matching literal, standalone, under NOT, or in a flat AND or OR alongside cross-relation comparisons.
// A comparison of two direct noncollatable fields may use the same input in these three join kinds.
// Text field/literal comparisons in ON require explicit pg_catalog."C" on at least one operand.
// ON fields can omit their qualifier when their name is visible on exactly one input after positional aliasing.
// Either input may wrap one direct table in up to eight named SELECT-star subqueries. Each star may use only
// its immediate input's visible qualifier. Outer column aliases replace the corresponding inner names by position.
// Filters, computations and joins inside these subqueries are unsupported.
// An ON comparison between input columns keeps both columns and the SQL operand order.
// A flat AND or OR may combine up to 31 such comparisons. NOT may negate one comparison in INNER, LEFT or RIGHT
// joins without changing how NULL operands match. INNER, LEFT and RIGHT accept ordinary and null-safe
// comparisons; ordered Boolean keys compare false before true and return UNKNOWN on a NULL operand.
// This adapter's FULL profile requires an ordinary equality key but also preserves other conjuncts.
// WHERE binds bounded Boolean combinations of scalar null tests and uncollated scalar comparisons against same-type
// input columns, matching literals or NULL. A literal may appear on either side without reversing the comparison.
// Boolean columns can stand alone or be nested under logical operators and truth tests. Boolean constants and
// truth tests use the single-table predicate rules.
// Text comparisons require an explicit pg_catalog."C" collation on at least one operand.
// ORDER BY accepts integer, temporal, Boolean, UUID and binary columns and
// text with explicit pg_catalog."C" collation. Unqualified names must identify one output; qualifying the USING
// key selects that input's potentially NULL-extended value, not the merged key. The two descriptions may arrive in
// either order; the query determines the sides and output order. A table-qualified star returns just that input's
// columns. A bare ORDER BY name prefers a selected column; an ordinal can select a sortable output.
// Ungrouped nonaggregate joins may also return literal targets, including in plain DISTINCT. They do not expose
// a sort key. LIMIT and OFFSET require ties to agree on every projected value: a joined null test may order
// by its result or its exact operand. A merged FULL key is not interchangeable with either input.
// A whole-join aggregate query selects COUNT(*), or supported counts, sums and extrema on direct
// input fields. ORDER BY may use these aggregates by call, output label or ordinal, but not a free field.
// One scalar null test on an aggregate may be projected or ordered. Under DISTINCT, order such a test
// by output label or position so translation cannot erase a difference between PostgreSQL expressions.
// Two COUNT calls over stars or direct columns may also be compared as a Boolean output or order key.
// Literal outputs may occur anywhere beside global or grouped aggregates. HAVING may filter the single global
// group even when the join is empty. HAVING or a supported ordering aggregate also forms this group for a
// literal-only projection; without either, a literal alone still produces one row per joined row.
// COUNT also accepts the same literal inputs as single-table aggregates, and COUNT or COUNT(DISTINCT) of a direct
// decimal field returns BIGINT even when the field's precision is too large for SUM.
// LIMIT and OFFSET can slice its single row without sorting.
// GROUP BY accepts direct integer, decimal, temporal, Boolean, UUID and binary inputs, projection positions and output names when no
// input bears that name. Equivalent keys are grouped once. Projections may mix grouping keys, null tests of direct
// grouping fields and aggregates. The same null tests can order groups, subject to the usual DISTINCT and paging rules.
// A projected BIGINT SUM requires an explicit numeric(38,0) or numeric(38) cast. HAVING and non-DISTINCT ordering
// need no result cast: they do not return PostgreSQL's unconstrained numeric type.
// A decimal SUM reserves four digits above a field's precision or a repeated literal's coefficient width.
// A DISTINCT literal or typed NULL contributes at most once.
// Its result cast, required when projected, must preserve
// the input scale at precision 38. HAVING may compare wide sums only at equal scales or test them for nullness.
// Decimal MIN/MAX preserve their input precision and scale. Exposing either result requires that exact cast;
// Group predicates may compare decimal grouping fields and aggregates with identical types, not merely equal scales.
// Plain SELECT DISTINCT accepts noncollatable direct or merged FULL join keys. Sorting a merged key requires
// projecting that value, not either qualified input key. An ungrouped projection may also test a direct input
// field or merged USING key with IS [NOT] NULL, including a NULL introduced by the join.
// Grouped ORDER BY accepts grouping keys, counts, sums and integer or explicitly C-collated text extrema,
// written directly or selected by label or position. Aggregate arguments resolve against the input, never output
// aliases. With SELECT DISTINCT only projected keys and aggregates may order the result. Pagination must order every
// grouping key or every nonconstant projected value, whether or not duplicates are eliminated. HAVING may test an exact-cast
// BIGINT sum for nullness or compare two such sums without narrowing either coefficient.
// An ungrouped projection or sort may negate a joined field's null test once.
// WHERE and explicitly collated sort expressions resolve against the join. Both descriptions
// must come from the caller's selected snapshot.
// Translation does not verify their provenance, read either table or authorize a read.
func JoinedProjection(ctx context.Context, node *pg.Node, left, right *pb.TableInfo) (model.Query, error) {
	var zero model.Query
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	q := node.GetSelectStmt()
	if !only(node, "select_stmt") || !only(q, "op", "target_list", "from_clause", "where_clause", "sort_clause",
		"group_clause", "having_clause", "distinct_clause", "limit_count", "limit_offset", "limit_option") ||
		q.Op != pg.SetOperation_SETOP_NONE || len(q.GroupClause) > maxTargets ||
		len(q.TargetList) == 0 || len(q.TargetList) > maxTargets || len(q.SortClause) > maxTargets {
		return zero, fmt.Errorf("expected a bounded joined SELECT")
	}
	j, err := joinedFrom(q.FromClause)
	if err != nil {
		return zero, err
	}
	if left.GetTable().GetName() == "" || right.GetTable().GetName() == "" {
		return zero, fmt.Errorf("joined projection requires both named table descriptions")
	}
	if left != right && left.GetTable().GetName() == right.GetTable().GetName() {
		return zero, fmt.Errorf("a self-join requires a single shared description")
	}
	ls, err := identityScan(j.Larg, maxScanWrappers)
	if err != nil {
		return zero, err
	}
	rs, err := identityScan(j.Rarg, maxScanWrappers)
	if err != nil {
		return zero, err
	}
	if ls.Relname == right.GetTable().GetName() {
		left, right = right, left
	}
	self := ls.Relname == rs.Relname
	if self {
		right = left
	}
	lname, err := joinQualifier(ls)
	if err != nil {
		return zero, err
	}
	rname, err := joinQualifier(rs)
	if err != nil {
		return zero, err
	}
	if lname == rname {
		return zero, fmt.Errorf("joined input qualifiers must differ")
	}
	l, err := usingInput(ctx, ls, left)
	if err != nil {
		return zero, err
	}
	r, err := usingInput(ctx, rs, right)
	if err != nil {
		return zero, err
	}
	if self {
		l.scan.GetTable().Alias, r.scan.GetTable().Alias = lname, rname
	}
	names, err := mergedNames(j, l, r)
	if err != nil {
		return zero, err
	}
	usingAlias := j.JoinUsingAlias.GetAliasname()
	if j.JoinUsingAlias != nil && (len(j.UsingClause) == 0 || !only(j.JoinUsingAlias, "aliasname") ||
		usingAlias == "" || usingAlias == lname || usingAlias == rname) {
		return zero, fmt.Errorf("expected a distinct USING alias")
	}
	if len(l.fields)+len(r.fields)-len(names) > maxTargets {
		return zero, fmt.Errorf("joined star exceeds projection limit")
	}
	join, merged, err := bindJoin(j, names, lname, rname, l, r)
	if err != nil {
		return zero, err
	}
	plan := &pb.QueryPlan{From: &pb.Relation{Source: &pb.Relation_Join{Join: join}}}
	var joined []joinedColumn
	inputs := make(map[string]joinedColumn)
	add := func(f *pb.Field, e *pb.Expression) {
		col := joinedColumn{label: f.Name, expr: e, kind: f.Type.GetPrimitive()}
		joined = append(joined, col)
		if _, exists := inputs[f.Name]; exists {
			col.expr = nil
		}
		inputs[f.Name] = col
	}
	mergedKey := make(map[string]bool, len(names))
	for i, name := range names {
		add(l.byName[name], merged[i])
		mergedKey[name] = true
	}
	for _, input := range []usingRelation{l, r} {
		for _, f := range input.fields {
			if !mergedKey[f.Name] {
				add(f, input.ref(f))
			}
		}
	}
	relations := map[string]*usingRelation{lname: &l, rname: &r}
	var decimal decimalLookup = func(c *pb.ColumnReference) *pb.DecimalType {
		for _, u := range []*usingRelation{&l, &r} {
			if c.Binding == u.binding() {
				for _, f := range u.fields {
					if f.Id == c.GetFieldId() {
						return f.Type.GetDecimal()
					}
				}
			}
		}
		return nil
	}
	resolve := func(node *pg.Node) (*pb.Expression, pb.PrimitiveType, error) {
		if f, ok := inputField(node, ""); ok && only(f, "string") && only(f.GetString_(), "sval") {
			label := f.GetString_().GetSval()
			if col := inputs[label]; col.expr != nil {
				return col.expr, col.kind, nil
			}
		} else if fields := node.GetColumnRef().GetFields(); len(fields) == 2 {
			qualifier := fields[0].GetString_().GetSval()
			input := relations[qualifier]
			if f, ok := inputField(node, qualifier); ok && only(f, "string") && only(f.GetString_(), "sval") {
				name := f.GetString_().Sval
				if qualifier == usingAlias && mergedKey[name] {
					return inputs[name].expr, inputs[name].kind, nil
				}
				if input != nil {
					if col := input.byName[name]; col != nil {
						return input.ref(col), col.Type.GetPrimitive(), nil
					}
				}
			}
		}
		return nil, 0, fmt.Errorf("expected an unambiguous joined column")
	}
	if q.WhereClause != nil {
		var predicates filterBinding
		plan.Filter, err = predicates.bind(q.WhereClause, 1, joinedResolver(resolve).leaf)
		if err != nil {
			return zero, err
		}
	}
	sums := filterSumBounds(plan.Filter)
	bindAggregateTarget := func(node *pg.Node, label string, hidden bool) (joinedColumn, error) {
		if node.GetAExpr() != nil {
			return joinedResolver(resolve).countComparison(node, label, decimal, &sums)
		}
		if arg := node.GetNullTest().GetArg(); arg != nil {
			op, err := nullOperator(node)
			if err != nil {
				return joinedColumn{}, err
			}
			col, err := joinedResolver(resolve).aggregate(arg, "", true, decimal, &sums)
			if err != nil {
				return joinedColumn{}, err
			}
			if label == "" {
				label = "?column?"
			}
			col.label, col.kind = label, pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN
			col.expr = predicateCall(op, []*pb.Expression{col.expr})
			col.testedCast = arg.GetTypeCast() != nil
			return col, nil
		}
		return joinedResolver(resolve).aggregate(node, label, hidden, decimal, &sums)
	}
	grouped := len(q.GroupClause) != 0
	projectedTest := func(n *pg.Node) bool {
		b := n.GetBoolExpr()
		return n.GetNullTest() != nil || !grouped && b.GetBoolop() == pg.BoolExprType_NOT_EXPR &&
			len(b.GetArgs()) == 1 && b.Args[0].GetNullTest().GetArg().GetColumnRef() != nil
	}
	bindTest := func(n *pg.Node) (*pb.Expression, error) {
		leaf := joinedResolver(resolve).leaf
		if n.GetBoolExpr() != nil {
			return (&filterBinding{}).logical(n, 1, leaf)
		}
		return leaf(n, 1)
	}
	var selected []joinedColumn
	aggregateTarget := func(node *pg.Node) bool {
		if a := node.GetAExpr(); a != nil {
			return a.Lexpr.GetFuncCall() != nil || a.Rexpr.GetFuncCall() != nil
		}
		if arg := node.GetNullTest().GetArg(); arg != nil {
			node = arg
		}
		return node.GetFuncCall() != nil || node.GetTypeCast().GetArg().GetFuncCall() != nil
	}
	global := !grouped && (q.HavingClause != nil || slices.ContainsFunc(q.TargetList, func(n *pg.Node) bool {
		return aggregateTarget(n.GetResTarget().GetVal())
	}) || slices.ContainsFunc(q.SortClause, func(n *pg.Node) bool { return aggregateTarget(n.GetSortBy().GetNode()) }))
	if len(q.DistinctClause) != 0 {
		if !plainDistinct(q.DistinctClause) {
			return zero, fmt.Errorf("joined DISTINCT ON is unsupported")
		}
		plan.Distinct = true
	}
	for _, target := range q.TargetList {
		t := target.GetResTarget()
		if !only(target, "res_target") || !only(t, "name", "val", "location") {
			return zero, fmt.Errorf("unsupported joined projection")
		}
		literal := literalOperand(t.Val)
		if global && !literal || grouped && aggregateTarget(t.Val) {
			col, err := bindAggregateTarget(t.Val, t.Name, false)
			if err != nil {
				return zero, err
			}
			if len(selected) == maxTargets {
				return zero, fmt.Errorf("expanded joined projection exceeds limit")
			}
			selected = append(selected, col)
			continue
		}
		var relation *usingRelation
		qualifier := ""
		if fields := t.Val.GetColumnRef().GetFields(); len(fields) == 2 {
			qualifier = fields[0].GetString_().GetSval()
			relation = relations[qualifier]
			if relation == nil && (usingAlias == "" || qualifier != usingAlias) {
				return zero, fmt.Errorf("unknown joined projection qualifier")
			}
		}
		f, ok := inputField(t.Val, qualifier)
		switch {
		case literal:
			p, err := projectedLiteral(t)
			if err != nil {
				return zero, err
			}
			selected = append(selected, joinedColumn{label: p.Label, expr: p.Expression, kind: p.Expression.GetLiteral().GetType().GetPrimitive()})
		case projectedTest(t.Val):
			expr, err := bindTest(t.Val)
			if err != nil {
				return zero, err
			}
			label := t.Name
			if label == "" {
				label = "?column?"
			}
			selected = append(selected, joinedColumn{label: label, expr: expr, kind: pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN})
		case ok && only(f, "a_star") && only(f.GetAStar()) && t.Name == "":
			if usingAlias != "" && qualifier == usingAlias {
				selected = append(selected, joined[:len(names)]...)
			} else if relation == nil {
				selected = append(selected, joined...)
			} else {
				for _, col := range relation.fields {
					selected = append(selected, joinedColumn{label: col.Name, expr: relation.ref(col), kind: col.Type.GetPrimitive()})
				}
			}
		case ok && only(f, "string") && only(f.GetString_(), "sval"):
			expr, kind, err := resolve(t.Val)
			if err != nil {
				return zero, err
			}
			label := t.Name
			if label == "" {
				label = f.GetString_().Sval
			}
			selected = append(selected, joinedColumn{label: label, expr: expr, kind: kind})
		default:
			return zero, fmt.Errorf("joined projection requires a direct column or star")
		}
		if len(selected) > maxTargets {
			return zero, fmt.Errorf("expanded joined projection exceeds limit")
		}
	}
	isKey := func(e *pb.Expression) bool { return slices.ContainsFunc(plan.GroupBy, e.EqualVT) }
	groupOperand := func(e *pb.Expression) *pb.Expression {
		c := e.GetCall()
		if aggregateNullTest(c) {
			return nil
		}
		if c.GetFunction() == pb.Function_FUNCTION_IS_NULL || c.GetFunction() == pb.Function_FUNCTION_IS_NOT_NULL {
			return c.Arguments[0]
		}
		if e.GetColumn() != nil || c.GetFunction() == pb.Function_FUNCTION_COALESCE {
			return e
		}
		return nil
	}
	for _, n := range q.GroupClause {
		e, kind, err := resolve(n)
		if pos, ok := projectionPosition(n, len(selected)); ok {
			e, kind, err = selected[pos].expr, selected[pos].kind, nil
		} else if f, ok := inputField(n, ""); ok && only(f, "string") && only(f.GetString_(), "sval") {
			name := f.GetString_().Sval
			if _, exists := inputs[name]; !exists {
				if col, matchErr := joinedLabel(selected, name); matchErr != nil {
					return zero, matchErr
				} else if col.expr != nil {
					e, kind, err = col.expr, col.kind, nil
				}
			}
		}
		if err != nil {
			return zero, err
		}
		if e.GetColumn() == nil || !comparisonKey(kind) && decimal.result(e, kind) == nil {
			return zero, fmt.Errorf("joined grouping requires direct supported noncollatable fields")
		}
		if !isKey(e) {
			plan.GroupBy = append(plan.GroupBy, e)
		}
	}
	for _, col := range selected {
		if plan.Distinct && col.expr.GetLiteral() == nil && !distinctKey(col.kind) && decimal.result(col.expr, col.kind) == nil {
			return zero, fmt.Errorf("unsupported joined DISTINCT key")
		}
		if operand := groupOperand(col.expr); grouped && operand != nil && !isKey(operand) {
			return zero, fmt.Errorf("joined projection is not a grouping key or aggregate")
		}
		plan.Select = append(plan.Select, &pb.Projection{Label: col.label, Expression: col.expr})
	}
	if q.HavingClause != nil {
		if !grouped && !global {
			return zero, fmt.Errorf("joined HAVING requires grouping or an aggregate projection")
		}
		groupField := joinedResolver(func(node *pg.Node) (*pb.Expression, pb.PrimitiveType, error) {
			if aggregateTarget(node) {
				col, err := bindAggregateTarget(node, "", true)
				return col.expr, col.kind, err
			}
			field, kind, err := resolve(node)
			if err == nil && !isKey(field) {
				return nil, 0, fmt.Errorf("joined HAVING references an ungrouped input")
			}
			return field, kind, err
		})
		var predicates filterBinding
		plan.Having, err = predicates.bind(q.HavingClause, 1, func(node *pg.Node, _ int) (*pb.Expression, error) {
			return groupField.predicate(node, decimal)
		})
		if err != nil {
			return zero, err
		}
	}
	for _, sort := range q.SortClause {
		s := sort.GetSortBy()
		if !only(sort, "sort_by") || !only(s, "node", "sortby_dir", "sortby_nulls", "location") {
			return zero, fmt.Errorf("unsupported joined sort")
		}
		n := s.Node
		collated := n.GetCollateClause() != nil
		if collated {
			n, err = binaryInput(n)
			if err != nil {
				return zero, err
			}
		}
		field, kind, err := resolve(n)
		// Only a standalone unqualified sort name can refer to an output column in PostgreSQL.
		if !global && projectedTest(n) && !aggregateTarget(n) {
			field, err = bindTest(n)
			kind = pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN
		} else if (grouped || global) && aggregateTarget(n) {
			if plan.Distinct && n.GetNullTest() != nil {
				return zero, fmt.Errorf("DISTINCT aggregate null-test ordering requires its output label or position")
			}
			col, bindErr := bindAggregateTarget(n, "", !plan.Distinct)
			if bindErr != nil {
				return zero, bindErr
			}
			field, kind, err = col.expr, col.kind, nil
		} else if !collated {
			if pos, ok := projectionPosition(n, len(selected)); ok {
				field, kind, err = selected[pos].expr, selected[pos].kind, nil
			} else if f, ok := inputField(n, ""); ok && only(f, "string") && only(f.GetString_(), "sval") {
				col, matchErr := joinedLabel(selected, f.GetString_().Sval)
				if matchErr != nil {
					return zero, matchErr
				}
				if col.expr != nil {
					field, kind, err = col.expr, col.kind, nil
				}
			}
		}
		if err != nil {
			return zero, err
		}
		if field.GetLiteral() != nil {
			return zero, fmt.Errorf("joined ordering requires a nonconstant key")
		}
		if global || grouped && !isKey(groupOperand(field)) {
			switch field.GetCall().GetFunction() {
			case pb.Function_FUNCTION_MIN, pb.Function_FUNCTION_MAX:
				// bindAggregate accepts a text extremum only over an explicitly C-collated argument.
				collated = collated || kind == pb.PrimitiveType_PRIMITIVE_TYPE_STRING
			case pb.Function_FUNCTION_COUNT, pb.Function_FUNCTION_SUM:
			case pb.Function_FUNCTION_IS_NULL, pb.Function_FUNCTION_IS_NOT_NULL:
				if !aggregateNullTest(field.GetCall()) {
					return zero, fmt.Errorf("joined aggregate ordering requires a test on an aggregate")
				}
			default:
				if !pageComparison(field.GetCall().GetFunction()) {
					return zero, fmt.Errorf("joined grouped ordering requires a grouping key or aggregate")
				}
			}
		}
		if plan.Distinct && !slices.ContainsFunc(selected, func(col joinedColumn) bool { return field.EqualVT(col.expr) }) {
			return zero, fmt.Errorf("joined DISTINCT ordering requires a projected field")
		}
		if collated && kind != pb.PrimitiveType_PRIMITIVE_TYPE_STRING ||
			!collated && !comparisonKey(kind) && decimal.result(field, kind) == nil {
			return zero, fmt.Errorf("joined ordering requires a supported noncollatable key or explicitly C-collated text key")
		}
		o, err := sortDirection(s, field)
		if err != nil {
			return zero, err
		}
		plan.OrderBy = append(plan.OrderBy, o)
	}
	limit, offset, err := pageCounts(q)
	if err != nil {
		return zero, err
	}
	if err := bindPage(plan, global, limit, offset); err != nil {
		return zero, err
	}
	if err := sums.finish(plan.GroupBy); err != nil {
		return zero, err
	}
	return model.FreezeQuery(ctx, plan)
}

// joinedFrom preserves FROM order. Exactly two comma-separated inputs form a keyless inner join;
// joinScan checks each input independently of the join spelling.
func joinedFrom(from []*pg.Node) (*pg.JoinExpr, error) {
	switch len(from) {
	case 1:
		j := from[0].GetJoinExpr()
		if only(from[0], "join_expr") && only(j, "jointype", "larg", "rarg", "using_clause", "join_using_alias", "quals", "is_natural") {
			return j, nil
		}
	case 2:
		return &pg.JoinExpr{Jointype: pg.JoinType_JOIN_INNER, Larg: from[0], Rarg: from[1]}, nil
	}
	return nil, fmt.Errorf("expected two direct joined tables")
}

// maxScanWrappers bounds identity subqueries independently for each input table.
const maxScanWrappers = 8

// identityScan resolves a direct table within the remaining budget of named, non-lateral identity subqueries.
// It checks each star in its own namespace before overlaying positional aliases and never mutates the AST.
func identityScan(node *pg.Node, remaining int) (*pg.RangeVar, error) {
	if only(node, "range_var") && node.GetRangeVar() != nil {
		return node.GetRangeVar(), nil
	}
	if remaining == 0 {
		return nil, fmt.Errorf("input exceeds identity subquery depth limit")
	}
	sub := node.GetRangeSubselect()
	q := sub.GetSubquery().GetSelectStmt()
	if !only(node, "range_subselect") || !only(sub, "subquery", "alias") || sub.GetAlias() == nil ||
		!only(sub.Subquery, "select_stmt") || !only(q, "op", "limit_option", "target_list", "from_clause") ||
		q.Op != pg.SetOperation_SETOP_NONE || q.LimitOption != pg.LimitOption_LIMIT_OPTION_DEFAULT ||
		len(q.TargetList) != 1 || len(q.FromClause) != 1 {
		return nil, fmt.Errorf("expected a direct table or an aliased SELECT * FROM table")
	}
	target, source := q.TargetList[0], q.FromClause[0]
	r, err := identityScan(source, remaining-1)
	if err != nil {
		return nil, err
	}
	if !only(r, "relname", "inh", "relpersistence", "location", "alias") {
		return nil, fmt.Errorf("unsupported table in identity subquery")
	}
	name, err := joinQualifier(r)
	if err != nil {
		return nil, err
	}
	f, ok := inputField(target.GetResTarget().GetVal(), name)
	if !only(target, "res_target") || !only(target.GetResTarget(), "val", "location") || !ok ||
		!only(f, "a_star") || !only(f.GetAStar()) {
		return nil, fmt.Errorf("identity subquery must project the star of its immediate input")
	}
	scan := &pg.RangeVar{Relname: r.Relname, Inh: r.Inh, Relpersistence: r.Relpersistence, Alias: sub.Alias}
	inner, outer := r.GetAlias().GetColnames(), sub.Alias.Colnames
	if _, err := joinQualifier(scan); err != nil {
		return nil, err
	}
	if max(len(inner), len(outer)) > maxTargets {
		return nil, fmt.Errorf("joined subquery exceeds column alias limit")
	}
	for _, alias := range inner[:min(len(inner), len(outer))] {
		if !validJoinedAlias(alias) {
			return nil, fmt.Errorf("expected a joined input column alias")
		}
	}
	if len(inner) > len(outer) {
		scan.Alias = &pg.Alias{Aliasname: sub.Alias.Aliasname, Colnames: slices.Concat(outer, inner[len(outer):])}
	}
	return scan, nil
}

// validJoinedAlias reports whether a positional alias is a single nonempty SQL identifier.
func validJoinedAlias(a *pg.Node) bool {
	return only(a, "string") && only(a.GetString_(), "sval") && a.GetString_().GetSval() != ""
}

// joinedResolver binds column references against the joined input namespace, never the projected labels.
type joinedResolver predicateColumn

// decimalLookup identifies a decimal by scan binding and stable field ID, not by ID alone.
type decimalLookup func(*pb.ColumnReference) *pb.DecimalType

// result returns the exact decimal type of a bound field, extremum or wide sum. Input-row predicates use no lookup.
func (lookup decimalLookup) result(e *pb.Expression, kind pb.PrimitiveType) *pb.DecimalType {
	if kind != 0 || lookup == nil {
		return nil
	}
	if col := e.GetColumn(); col != nil {
		return lookup(col)
	}
	c := e.GetCall()
	if len(c.GetArguments()) != 1 {
		return nil
	}
	switch c.Function {
	case pb.Function_FUNCTION_MIN, pb.Function_FUNCTION_MAX:
		if lit := c.Arguments[0].GetLiteral(); lit != nil {
			return lit.Type.GetDecimal()
		}
		return lookup(c.Arguments[0].GetColumn())
	case pb.Function_FUNCTION_SUM:
		if col := c.Arguments[0].GetColumn(); col != nil {
			return &pb.DecimalType{Precision: 38, Scale: lookup(col).GetScale()}
		}
		t := c.Arguments[0].GetLiteral().GetType()
		if t.GetPrimitive() == pb.PrimitiveType_PRIMITIVE_TYPE_INT64 || t.GetDecimal() != nil {
			return &pb.DecimalType{Precision: 38, Scale: t.GetDecimal().GetScale()}
		}
	}
	return nil
}

// aggregate binds a joined aggregate for projection, HAVING or ordering. Extrema retain the resolved input type;
// counts and INT32 sums return INT64. Unless hidden, a wide sum requires an exact numeric(38,s) cast.
// A bound WHERE that excludes all rows permits wide inputs without spare digits. A wide result has no primitive kind.
func (r joinedResolver) aggregate(node *pg.Node, label string, hidden bool, decimal decimalLookup, sums *sumBounds) (joinedColumn, error) {
	var kind pb.PrimitiveType
	var d *pb.DecimalType
	cast := node.GetTypeCast()
	if cast != nil {
		if !only(node, "type_cast") || !only(cast, "arg", "type_name", "location") {
			return joinedColumn{}, fmt.Errorf("unsupported joined aggregate cast")
		}
		node = cast.Arg
	}
	p, err := bindAggregate(node, label, hidden || cast != nil, func(arg *pg.Node) (*pb.Expression, pb.PrimitiveType, bool, error) {
		field, typ, err := r(arg)
		if err == nil && field.GetColumn() == nil {
			return nil, 0, false, fmt.Errorf("joined aggregate does not accept a computed input")
		}
		kind = typ
		if err == nil && typ == 0 {
			d = decimal(field.GetColumn())
		}
		return field, typ, d != nil, err
	})
	if err != nil {
		return joinedColumn{}, err
	}
	call := p.Expression.GetCall()
	if len(call.Arguments) == 1 && call.Arguments[0].GetLiteral() != nil {
		kind = call.Arguments[0].GetLiteral().Type.GetPrimitive()
		d = call.Arguments[0].GetLiteral().Type.GetDecimal()
	}
	if call.Function == pb.Function_FUNCTION_SUM && (kind == pb.PrimitiveType_PRIMITIVE_TYPE_INT64 || d != nil) {
		if !sums.fits(call, d) || cast != nil && !exactNumeric(cast.TypeName, &pb.DecimalType{Precision: 38, Scale: d.GetScale()}) {
			return joinedColumn{}, fmt.Errorf("joined wide SUM requires a supported precision and numeric(38,s) at the input scale")
		}
		return joinedColumn{label: p.Label, expr: p.Expression}, nil
	}
	op := p.Expression.GetCall().Function
	if d != nil && (op == pb.Function_FUNCTION_MIN || op == pb.Function_FUNCTION_MAX) {
		if cast == nil && !hidden || cast != nil && !exactNumeric(cast.TypeName, d) {
			return joinedColumn{}, fmt.Errorf("joined decimal extremum requires an exact input-type cast")
		}
		return joinedColumn{label: p.Label, expr: p.Expression}, nil
	}
	if cast != nil {
		return joinedColumn{}, fmt.Errorf("joined numeric result cast requires a wide SUM or decimal MIN/MAX")
	}
	col := joinedColumn{label: p.Label, expr: p.Expression, kind: kind}
	args := node.GetFuncCall().GetArgs()
	if len(args) == 1 {
		col.collated = args[0].GetCollateClause() != nil
		col.unknownNull = args[0].GetAConst().GetIsnull()
	}
	switch p.Expression.GetCall().Function {
	case pb.Function_FUNCTION_COUNT, pb.Function_FUNCTION_SUM:
		col.kind = pb.PrimitiveType_PRIMITIVE_TYPE_INT64
	case pb.Function_FUNCTION_MIN, pb.Function_FUNCTION_MAX:
		if lit := p.Expression.GetCall().Arguments[0].GetLiteral(); lit != nil {
			col.kind = lit.Type.GetPrimitive()
		}
	}
	return col, nil
}

// countComparison compares two COUNT results or one COUNT with a bare PostgreSQL integer constant, in operand order.
// A count accepts only stars or direct fields. Integer tokens must fit the count's BIGINT result exactly.
func (r joinedResolver) countComparison(node *pg.Node, label string, decimal decimalLookup, sums *sumBounds) (joinedColumn, error) {
	a := node.GetAExpr()
	left, right := a.GetLexpr(), a.GetRexpr()
	if left.GetFuncCall() == nil {
		left, right = right, left
	}
	// PostgreSQL uses a Float token for integers outside int32. comparisonLiteral checks its exact decimal spelling.
	if left.GetFuncCall() == nil || right.GetFuncCall() == nil && right.GetAConst().GetIval() == nil && right.GetAConst().GetFval() == nil {
		return joinedColumn{}, fmt.Errorf("joined result comparison requires two counts or a count and an integer literal")
	}
	count := joinedResolver(func(arg *pg.Node) (*pb.Expression, pb.PrimitiveType, error) {
		f := arg.GetFuncCall()
		if len(f.Args) != 0 && (len(f.Args) != 1 || f.Args[0].GetColumnRef() == nil) {
			return nil, 0, fmt.Errorf("joined count comparison requires stars or direct columns")
		}
		col, err := r.aggregate(arg, "", true, decimal, sums)
		if err != nil {
			return nil, 0, err
		}
		if col.expr.GetCall().Function != pb.Function_FUNCTION_COUNT {
			return nil, 0, fmt.Errorf("joined result comparison requires two counts")
		}
		return col.expr, col.kind, nil
	})
	expr, err := count.predicate(node, decimal)
	if err != nil {
		return joinedColumn{}, err
	}
	if label == "" {
		label = "?column?"
	}
	return joinedColumn{label: label, expr: expr, kind: pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN}, nil
}

// leaf binds a predicate over input rows, where no aggregate is visible.
func (resolve joinedResolver) leaf(node *pg.Node, _ int) (*pb.Expression, error) {
	return resolve.predicate(node, nil)
}

// predicate binds an input or group predicate. Decimal aggregates compare only at the same precision and scale.
// The shared binder accounts for depth and nodes and preserves three-valued logical operations.
func (resolve joinedResolver) predicate(node *pg.Node, decimal decimalLookup) (*pb.Expression, error) {
	if node.GetColumnRef() != nil {
		field, kind, err := resolve(node)
		if err != nil {
			return nil, err
		}
		if kind != pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN {
			return nil, fmt.Errorf("a joined predicate field must be Boolean")
		}
		return field, nil
	}
	if n := node.GetNullTest(); n != nil {
		op, err := nullOperator(node)
		if err != nil {
			return nil, err
		}
		field, _, err := resolve(n.Arg)
		if err != nil {
			return nil, err
		}
		return predicateCall(op, []*pb.Expression{field}), nil
	}
	a := node.GetAExpr()
	if !only(node, "a_expr") || !only(a, "kind", "name", "lexpr", "rexpr", "location") ||
		len(a.Name) != 1 || !only(a.Name[0], "string") || !only(a.Name[0].GetString_(), "sval") {
		return nil, fmt.Errorf("unsupported joined filter")
	}
	op, err := comparisonOp(a.Kind, a.Name[0].GetString_().Sval)
	if err != nil {
		return nil, err
	}
	if a.Lexpr.GetCollateClause() != nil || a.Rexpr.GetCollateClause() != nil {
		return textComparison(op, a.Lexpr, a.Rexpr, predicateColumn(resolve))
	}
	column, peer := a.Lexpr, a.Rexpr
	literalFirst := literalOperand(column)
	if literalFirst {
		column, peer = peer, column
	}
	field, kind, err := resolve(column)
	if err != nil {
		return nil, err
	}
	result := decimal.result(field, kind)
	if !comparisonKey(kind) && result == nil {
		return nil, fmt.Errorf("joined filter requires a supported noncollatable comparison key")
	}
	var v *pb.Expression
	if peer.GetColumnRef() != nil || peer.GetFuncCall() != nil || peer.GetTypeCast().GetArg().GetFuncCall() != nil {
		var other pb.PrimitiveType
		v, other, err = resolve(peer)
		if err == nil && (other != kind || result != nil && !result.EqualVT(decimal.result(v, other))) {
			return nil, fmt.Errorf("joined comparison requires identical field types")
		}
	} else if result != nil {
		return nil, fmt.Errorf("joined decimal comparison requires a field or aggregate of the same type")
	} else {
		v, err = comparisonLiteral(peer, kind)
	}
	if err != nil {
		return nil, err
	}
	if literalFirst {
		field, v = v, field
	}
	return predicateCall(op, []*pb.Expression{field, v}), nil
}

// joinedColumn binds a label to its expression and ordering type. SQL name resolution retains an aggregate
// argument's explicit C collation and distinguishes bare NULL from the typed NULL used to execute its count.
// Testing an aggregate for nullness also retains any exact numeric cast that the typed plan omits.
type joinedColumn struct {
	label       string
	expr        *pb.Expression
	kind        pb.PrimitiveType
	collated    bool
	unknownNull bool
	testedCast  bool
}

// joinedLabel finds one output expression for a label. Repeated equivalent expressions are unambiguous;
// no match returns a zero column so the caller can apply its clause's input-name precedence.
func joinedLabel(selected []joinedColumn, name string) (joinedColumn, error) {
	var found joinedColumn
	for _, col := range selected {
		if col.label == name {
			if found.expr != nil && (found.collated != col.collated || found.unknownNull != col.unknownNull ||
				found.testedCast != col.testedCast || !found.expr.EqualVT(col.expr)) {
				return joinedColumn{}, fmt.Errorf("ambiguous joined output label")
			}
			found = col
		}
	}
	return found, nil
}

// joinQualifier returns the only visible SQL qualifier for a joined input. usingInput validates the column aliases.
func joinQualifier(r *pg.RangeVar) (string, error) {
	if alias := r.GetAlias(); alias != nil {
		if !only(alias, "aliasname", "colnames") || alias.Aliasname == "" {
			return "", fmt.Errorf("expected a named joined table alias")
		}
		return alias.Aliasname, nil
	}
	return r.GetRelname(), nil
}

// joinedKeys names each input's key in table order, independently of the comparison's operand order.
type joinedKeys struct {
	left, right string
	op          pb.Function
	reversed    bool
}

// bindJoin binds each key to its own relation. An explicit ON retains its connective; composite USING and
// NATURAL keys require every comparison to be true. A FULL join with column comparisons requires an ordinary
// equality within the conjunction. INNER, LEFT and RIGHT can also compare fields within one input, compare a field
// with a literal in either order, or test a field for truth or nullness. An ON field may omit its qualifier if unambiguous.
// Those joins retain nested Boolean connectives under one predicate budget. Only USING and NATURAL produce merged columns.
func bindJoin(j *pg.JoinExpr, names []string, left, right string, l, r usingRelation) (*pb.Join, []*pb.Expression, error) {
	join := &pb.Join{Left: l.scan, Right: r.scan}
	switch j.Jointype {
	case pg.JoinType_JOIN_INNER:
		join.Kind = pb.JoinKind_JOIN_KIND_INNER
	case pg.JoinType_JOIN_LEFT:
		join.Kind = pb.JoinKind_JOIN_KIND_LEFT
	case pg.JoinType_JOIN_RIGHT:
		join.Kind = pb.JoinKind_JOIN_KIND_RIGHT
	case pg.JoinType_JOIN_FULL:
		join.Kind = pb.JoinKind_JOIN_KIND_FULL
	default:
		return nil, nil, fmt.Errorf("unsupported join kind")
	}
	var terms []*pg.Node
	if len(names) == 0 {
		if j.Quals.GetAConst() != nil || j.Quals.GetTypeCast() != nil {
			predicate, err := comparisonLiteral(j.Quals, pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN)
			if err != nil {
				return nil, nil, err
			}
			join.Predicate = predicate
			return join, nil, nil
		}
		if j.IsNatural && j.Jointype != pg.JoinType_JOIN_INNER {
			join.Predicate = &pb.Expression{Node: &pb.Expression_Literal{Literal: &pb.Scalar{
				Type:  &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN}},
				Value: &pb.Scalar_Boolean{Boolean: true},
			}}}
			return join, nil, nil
		}
		if j.Jointype == pg.JoinType_JOIN_INNER && j.Quals == nil {
			join.Kind = pb.JoinKind_JOIN_KIND_CROSS
			return join, nil, nil
		}
		if j.Jointype != pg.JoinType_JOIN_FULL {
			resolve := joinedResolver(func(node *pg.Node) (*pb.Expression, pb.PrimitiveType, error) {
				if f := l.byName[l.onColumn(node, left, r)]; f != nil {
					return l.ref(f), f.Type.GetPrimitive(), nil
				}
				if f := r.byName[r.onColumn(node, right, l)]; f != nil {
					return r.ref(f), f.Type.GetPrimitive(), nil
				}
				return nil, 0, fmt.Errorf("ON requires an unambiguous input field")
			})
			var b filterBinding
			predicate, err := b.on(j.Quals, 1, resolve)
			if err != nil {
				return nil, nil, err
			}
			join.Predicate = predicate
			return join, nil, nil
		}
		terms = []*pg.Node{j.Quals}
		if b := j.Quals.GetBoolExpr(); b != nil {
			if !only(j.Quals, "bool_expr") || !only(b, "boolop", "args", "location") ||
				b.Boolop != pg.BoolExprType_AND_EXPR || len(b.Args) < 2 || len(b.Args) > 31 {
				return nil, nil, fmt.Errorf("FULL join requires a bounded conjunction of keys")
			}
			terms = b.Args
		}
	}
	var conditions, merged []*pb.Expression
	hasEquality := false
	for i := range max(len(names), len(terms)) {
		var key joinedKeys
		if len(names) != 0 {
			key = joinedKeys{left: names[i], right: names[i], op: pb.Function_FUNCTION_EQUAL}
		} else {
			var err error
			key, err = joinKey(terms[i], left, right, l, r)
			if err != nil {
				return nil, nil, err
			}
		}
		lf, rf := l.byName[key.left], r.byName[key.right]
		kind := lf.GetType().GetPrimitive()
		if lf == nil || rf == nil || !lf.Type.EqualVT(rf.Type) || !comparisonKey(kind) {
			return nil, nil, fmt.Errorf("expected same-type supported noncollatable join keys")
		}
		a, b := l.ref(lf), r.ref(rf)
		if key.reversed {
			a, b = b, a
		}
		conditions = append(conditions, predicateCall(key.op, []*pb.Expression{a, b}))
		hasEquality = hasEquality || key.op == pb.Function_FUNCTION_EQUAL
		if len(names) != 0 {
			switch j.Jointype {
			case pg.JoinType_JOIN_RIGHT:
				merged = append(merged, b)
			case pg.JoinType_JOIN_FULL:
				merged = append(merged, predicateCall(pb.Function_FUNCTION_COALESCE, []*pb.Expression{a, b}))
			default:
				merged = append(merged, a)
			}
		}
	}
	if j.Jointype == pg.JoinType_JOIN_FULL && !hasEquality {
		return nil, nil, fmt.Errorf("FULL JOIN requires an ordinary equality key")
	}
	join.Predicate = conditions[0]
	if len(conditions) > 1 {
		join.Predicate = predicateCall(pb.Function_FUNCTION_AND, conditions)
	}
	return join, merged, nil
}

// on binds a non-FULL join's AND, OR and NOT tree without admitting general WHERE expressions as ON leaves.
// The connective and leaf binders share the same depth and node budget across both branches.
func (b *filterBinding) on(term *pg.Node, depth int, resolve joinedResolver) (*pb.Expression, error) {
	if term.GetBoolExpr() != nil {
		b.nodes++
		if depth > 8 || b.nodes > 32 {
			return nil, fmt.Errorf("expression exceeds adapter predicate limits")
		}
		return b.logical(term, depth, func(n *pg.Node, d int) (*pb.Expression, error) { return b.on(n, d, resolve) })
	}
	a := term.GetAExpr()
	if term.GetBooleanTest().GetArg().GetColumnRef() != nil || term.GetNullTest().GetArg().GetColumnRef() != nil ||
		term.GetColumnRef() != nil || literalOperand(term) || a.GetLexpr().GetColumnRef() != nil && a.GetRexpr().GetColumnRef() != nil ||
		joinScalar(a.GetLexpr(), a.GetRexpr()) || joinScalar(a.GetRexpr(), a.GetLexpr()) {
		return b.bind(term, depth, resolve.leaf)
	}
	return nil, fmt.Errorf("unsupported ON operand")
}

// joinScalar recognizes a direct field and literal, looking through one optional collation on either operand for
// shape only. The predicate binder sees the original operands and checks every collation, field type and literal.
func joinScalar(field, literal *pg.Node) bool {
	if c := field.GetCollateClause(); c != nil {
		field = c.Arg
	}
	if c := literal.GetCollateClause(); c != nil {
		literal = c.Arg
	}
	return field.GetColumnRef() != nil && literalOperand(literal)
}

// mergedNames returns explicit USING names in clause order or all NATURAL keys in left field order.
// It refuses duplicate explicit names. A NATURAL join with no common column has no merged output fields.
func mergedNames(j *pg.JoinExpr, l, r usingRelation) ([]string, error) {
	var names []string
	if j.IsNatural {
		if j.Quals != nil || len(j.UsingClause) != 0 {
			return nil, fmt.Errorf("NATURAL join cannot have an explicit condition")
		}
		for _, f := range l.fields {
			if r.byName[f.Name] != nil {
				names = append(names, f.Name)
			}
		}
	} else if len(j.UsingClause) != 0 {
		if j.Quals != nil || len(j.UsingClause) > maxTargets {
			return nil, fmt.Errorf("unsupported USING clause")
		}
		seen := make(map[string]bool, len(j.UsingClause))
		for _, key := range j.UsingClause {
			name := key.GetString_().GetSval()
			if !only(key, "string") || !only(key.GetString_(), "sval") || name == "" || seen[name] {
				return nil, fmt.Errorf("expected distinct USING column names")
			}
			seen[name] = true
			names = append(names, name)
		}
	}
	return names, nil
}

// joinKey recognizes one ON comparison between direct columns of opposite inputs, keeping its operand direction.
func joinKey(term *pg.Node, left, right string, lhs, rhs usingRelation) (joinedKeys, error) {
	a := term.GetAExpr()
	if !only(term, "a_expr") || !only(a, "kind", "name", "lexpr", "rexpr", "location") ||
		len(a.Name) != 1 || !only(a.Name[0], "string") || !only(a.Name[0].GetString_(), "sval") {
		return joinedKeys{}, fmt.Errorf("expected an ON column comparison")
	}
	fn, err := comparisonOp(a.Kind, a.Name[0].GetString_().Sval)
	if err != nil {
		return joinedKeys{}, err
	}
	l, r := lhs.onColumn(a.Lexpr, left, rhs), rhs.onColumn(a.Rexpr, right, lhs)
	if l != "" && r != "" {
		return joinedKeys{left: l, right: r, op: fn}, nil
	}
	l, r = lhs.onColumn(a.Rexpr, left, rhs), rhs.onColumn(a.Lexpr, right, lhs)
	if l == "" || r == "" {
		return joinedKeys{}, fmt.Errorf("ON requires one unambiguous column from each input")
	}
	return joinedKeys{left: l, right: r, op: fn, reversed: true}, nil
}

// onColumn resolves a direct field of u. A qualifier must match its visible alias; a bare name must not
// also be visible on the other input, even when the comparison's other operand has an explicit qualifier.
func (u usingRelation) onColumn(node *pg.Node, relation string, other usingRelation) string {
	f, ok := inputField(node, relation)
	if !ok || !only(f, "string") || !only(f.GetString_(), "sval") {
		return ""
	}
	name := f.GetString_().Sval
	if u.byName[name] == nil || len(node.GetColumnRef().GetFields()) == 1 && other.byName[name] != nil {
		return ""
	}
	return name
}

// usingRelation holds the scan and its detached schema fields in table order.
type usingRelation struct {
	scan   *pb.Relation
	fields []*pb.Field
	byName map[string]*pb.Field
}

// ref qualifies the stable field ID with its scan's binding, keeping the sides of a self-join distinct.
func (u usingRelation) ref(f *pb.Field) *pb.Expression {
	e := fieldExpr(f.Id)
	e.GetColumn().Binding = u.binding()
	return e
}

// binding returns the plan's scan identity, which differs between the two sides of a self-join.
func (u usingRelation) binding() string {
	if alias := u.scan.GetTable().Alias; alias != "" {
		return alias
	}
	return u.scan.GetTable().Table.Name
}

// usingInput applies positional aliases to a private schema copy; unnamed trailing fields keep their original names.
// It refuses duplicate visible names, excess aliases and unsupported result types or widths.
func usingInput(ctx context.Context, r *pg.RangeVar, binding *pb.TableInfo) (usingRelation, error) {
	var zero usingRelation
	t := binding.GetTable()
	if !only(r, "relname", "inh", "relpersistence", "location", "alias") || !r.Inh || r.Relpersistence != "p" ||
		t.GetNamespace() == "" || t.GetName() == "" || r.Relname != t.Name {
		return zero, fmt.Errorf("unsupported or unbound USING relation")
	}
	if len(binding.GetSchema().GetFields()) > maxTargets {
		return zero, fmt.Errorf("joined input exceeds projection limit")
	}
	schema, err := model.FreezeSchema(ctx, binding.Schema)
	if err != nil {
		return zero, err
	}
	u := usingRelation{scan: &pb.Relation{Source: &pb.Relation_Table{Table: &pb.Scan{Table: t}}}, fields: schema.Wire().Fields}
	u.byName = make(map[string]*pb.Field, len(u.fields))
	aliases := r.GetAlias().GetColnames()
	if len(aliases) > len(u.fields) {
		return zero, fmt.Errorf("joined input declares more aliases than columns")
	}
	for i, f := range u.fields {
		if _, err := columnType(f.Type); err != nil {
			return zero, err
		}
		if i < len(aliases) {
			a := aliases[i]
			if !validJoinedAlias(a) {
				return zero, fmt.Errorf("expected a joined input column alias")
			}
			f.Name = a.GetString_().Sval
		}
		if u.byName[f.Name] != nil {
			return zero, fmt.Errorf("duplicate joined input column name %q", f.Name)
		}
		u.byName[f.Name] = f
	}
	return u, nil
}
