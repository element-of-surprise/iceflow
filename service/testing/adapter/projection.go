// Package adapter translates supported conformance AST shapes to typed plans. It does not execute requests.
package adapter

import (
	"encoding/hex"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/element-of-surprise/iceflow/internal/civildate"
	"github.com/element-of-surprise/iceflow/internal/decimaltext"
	"github.com/element-of-surprise/iceflow/internal/pagetie"
	"github.com/element-of-surprise/iceflow/internal/uuidtext"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/model"
	pg "github.com/pganalyze/pg_query_go/v6"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// maxTargets bounds both the AST target list and the expanded Iceflow projection.
const maxTargets = 4096

// only rejects populated fields outside a node's translated shape, including unknown wire fields.
func only(m protoreflect.ProtoMessage, fields ...protoreflect.Name) bool {
	r := m.ProtoReflect()
	if !r.IsValid() || len(r.GetUnknown()) != 0 {
		return false
	}
	ok := true
	r.Range(func(f protoreflect.FieldDescriptor, _ protoreflect.Value) bool {
		for _, name := range fields {
			if f.Name() == name {
				return true
			}
		}
		ok = false
		return false
	})
	return ok
}

// Projection translates a bounded SELECT from one unqualified fixture table. In an ungrouped
// projection without pagination, a target may add, subtract, multiply or divide a direct signed integer column and another
// column or decimal integer literal, or NULL. Mixed integer widths yield BIGINT. An unaliased result is named "?column?".
// A plain arithmetic projection may order by a direct input field. On non-decimal inputs with or without plain
// DISTINCT, an overflow-free arithmetic output may itself be ordered by label, ordinal or repeated expression.
// Two operands of the same width may be projected as COALESCE in a plain SELECT, in either order; bare NULL
// takes the other operand's type. Plain DISTINCT can order by the projected COALESCE or by directly projected fields.
// Ordered DISTINCT arithmetic additionally requires an overflow-free operation.
// Without an explicit label the result is named coalesce. On non-decimal inputs with or without plain DISTINCT, an unambiguous
// output label, ordinal or repeated COALESCE with the same bound operands may order by that result. The repeated
// expression binds column names against the input, not output labels. This fixes the fallback across a page boundary
// but does not order its individual operands unless one is literal NULL: in that case it orders the other field.
// Alternatively the order may cover every nonliteral operand.
// An explicit integer or bigint literal cast supplies its width on either side of the operator. Input
// references may use the table name as a qualifier, or its exact alias instead when one is declared.
// A relation alias may rename a prefix of columns in schema order; visible input names must remain unique.
// Up to eight named SELECT-star wrappers may expose a table without changing its rows, order of columns or field IDs.
// The caller binds that PostgreSQL relation to its exact Iceflow table description; the schema's stable field IDs,
// not PostgreSQL ordinals, identify columns. ORDER BY may use one-based positions, output labels or sortable
// Boolean, temporal, UUID, bytea or signed integer inputs; a plain SELECT need not return the input sort key.
// Direct field projections, including those with additional literal targets, may sort by decimal fields before pagination.
// An unqualified name prefers the output label. A string input
// may be ordered with explicit pg_catalog."C" collation. NULL ordering is explicit.
// WHERE and HAVING may test any supported Boolean predicate with IS NULL or IS NOT NULL.
// WHERE supports scalar null tests and comparisons, symmetric and asymmetric ranges and bounded membership for
// signed integers, dates, times, timestamps, UUIDs and bytea. Wall and instant timestamp types must match.
// UUID literals require canonical lowercase hyphenated text.
// Date fields infer only four-digit ISO calendar literals in years 0001
// through 9999; time fields accept HH:MM:SS with up to six fractional digits. Bounds may be same-type inputs;
// list members may also be same-type inputs. Integer widths must match;
// bytea literals require a \x prefix and whole hex pairs, or NULL. Two signed integer literals may also be
// compared without a field; both are bound as BIGINT if either requires that width. An explicit temporal, bytea or
// UUID literal can likewise supply the type for a comparison with another literal, including a bare string or NULL.
// Explicit integer and bigint casts bind only exact in-range integer literals or NULL, not strings or fractions.
// Explicit Boolean casts bind TRUE, FALSE or NULL without accepting PostgreSQL's text-to-Boolean coercions.
// A string field can be compared with a string or NULL literal or another string field when either operand explicitly
// uses pg_catalog."C" and no conflicting collation is supplied. Boolean inputs support equality, null-safe
// equality, ordering, ranges and bounded membership against Boolean fields or Boolean or NULL literals. Boolean fields
// and Boolean or NULL literals, including explicitly Boolean-typed literals, are predicates.
// In a plain SELECT a supported predicate can also be projected. Comparisons, membership and range predicates,
// null and truth tests, and logical connectives without aliases retain PostgreSQL's ?column? label, including duplicates.
// A projected NULL is data, not a row filter. Plain DISTINCT eliminates duplicate result tuples, including duplicate
// NULLs, before paging. It may order by a projected field, its projected IS [NOT] NULL result, a projected comparison
// by output label or ordinal, or a projected integer COALESCE or overflow-free arithmetic expression, not a hidden field.
// Without DISTINCT, ordering may also use unprojected inputs. Scalar null tests, Boolean truth tests, comparisons
// (including null-safe equality), AND, OR and NOT can be nested in a paginated target if the order covers every field operand,
// at least one operand is a field, and the remaining leaves are literals. This includes bound membership and ranges.
// AND, OR and NOT combine these without coercing NULL to false. IS [NOT] TRUE, FALSE and UNKNOWN test any predicate.
// Plain DISTINCT permits literal targets alongside supported fields. A constant, even text or NULL, cannot distinguish
// two input rows, and it does not expose a hidden field for ordering. Empty input still produces no row.
// DISTINCT ON is equivalent here only when its keys are exactly the projected direct fields; other outputs
// must be literals, supported predicates, integer COALESCE or overflow-free arithmetic. Every field in a
// computed output must be a key.
// Only direct fields may order this form.
// A direct ungrouped projection also supports DISTINCT on decimal fields. Its WHERE may combine Boolean literals,
// direct column null tests and comparisons of decimal fields of identical precision and scale using AND, OR or NOT.
// One operand may instead be canonical quoted fixed-point text or NULL explicitly cast to that exact numeric type.
// Decimal BETWEEN and NOT BETWEEN, including SYMMETRIC, accept a field and two such fields or literals as bounds.
// Decimal IN and NOT IN compare a field with each member of a nonempty list under the same exact typing rules.
// With such a WHERE and no grouping, the projection may also return these predicates alongside direct fields.
// A direct decimal comparison, range or membership test can be projected without a WHERE. Direct-field ordering
// is supported; a page boundary requires coverage of every projected operand unless the result itself orders the page.
// On a decimal relation, a global or grouped aggregate may use those same filters. A literal may accompany
// a projected global aggregate or appear once per keyed group; it supplies neither a grouping nor an ordering key. MIN/MAX of a direct
// decimal requires a named cast to its exact declared numeric precision and scale to preserve PostgreSQL result metadata.
// MIN/MAX of an explicitly typed decimal literal requires the same exact result cast.
// A projection may instead contain global or grouped COUNT, signed integer, temporal, bytea or binary string MIN/MAX,
// or INT32 SUM. Wide SUM requires numeric(38,s) at the input scale. Decimal fields reserve four digits unless
// a bound literal WHERE excludes every row or DISTINCT sums a grouping field. A known literal coefficient
// needs room only for its possible repetitions.
// DISTINCT on an aggregate argument is preserved independently of SELECT DISTINCT. A DISTINCT aggregate
// query may order by a projected aggregate's label or position, or repeat COUNT(*) or an aggregate of a non-text
// field with its required result cast. Literal coercions and text collations are not inferred from typed plan equality.
// These built-ins may be unqualified or explicitly qualified by pg_catalog, including in HAVING and ORDER BY.
// Timestamp literals use a space or T between date and time, with up to six fractional digits.
// Instant literals require an explicit zone accepted by [timestampMicros].
// In a plain projection, named signed integer, Boolean, text, temporal, UUID or NULL literals repeat for each
// input row. Uncast integer, Boolean, string and NULL literals need no alias; each defaults to "?column?".
// For a supported cast of a literal, the default label is the final parsed type name (for example, int8 for bigint).
// Literal targets need no sort key of their own for pagination. A page projecting only literals needs no ordering:
// its cardinality depends on the input count, but all its rows are identical.
// In a global aggregate or HAVING query they may accompany the single group, even
// on empty input. String and NULL output literals may take PostgreSQL's text result type implicitly or by explicit cast.
// HAVING supports Boolean combinations of integer, temporal or bytea aggregate comparisons, including comparisons with
// matching grouping keys or literals, and null tests on supported aggregates. Scalar predicates may reference
// only grouping fields, including unprojected keys, by input name rather than output alias.
// Text extrema with explicitly binary-collated inputs may be compared with each other or a plain text or NULL literal.
// GROUP BY admits direct integer, Boolean, temporal, UUID and bytea keys by input field, output label or position.
// On decimal relations, grouped queries may return direct keys and the same aggregates as global queries, and order by
// direct keys or supported aggregates. SELECT and ORDER BY may test a direct grouping key or supported aggregate
// for nullness. A DISTINCT grouped query may order an aggregate null test by its output label or position.
// HAVING admits a Boolean literal, a group-key or aggregate null test,
// a same-type decimal field comparison, or a comparison involving an aggregate with a supported primitive result type.
// AND, OR and NOT may combine these tests. Plain DISTINCT can collapse equal projected groups after HAVING.
// Grouping preserves scale.
// Repeated references to the same grouping field contribute a single key, not another grouping set.
// Grouped ORDER BY may also use an unprojected grouping field; it does not add that field to the result.
// An unqualified grouping name prefers the input field, unlike ORDER BY. Grouped results may sort by a projected
// aggregate's unambiguous label or ordinal, or by a supported aggregate call that need not be projected.
// Repeated COUNT(*) or identical aggregates of a non-text field may share their sort label.
// Global aggregates may order by the same aggregate calls, labels or ordinals, but never by a free input field.
// A direct aggregate call in ORDER BY can itself establish the global group for a literal projection.
// For grouped pages, ordering all grouping keys suffices. Alternatively every nonconstant output must be ordered:
// indistinguishable groups may trade positions without changing the visible tuple. A global aggregate needs no order.
// LIMIT ALL, LIMIT NULL, OFFSET NULL and OFFSET 0 impose no boundary, including on computed targets and decimal aggregates.
// LIMIT and OFFSET also accept an untyped string of decimal digits in bigint range, or an in-range integer or NULL
// explicitly cast to integer or bigint.
// WITH TIES, negative counts and counts requiring expression evaluation are unsupported.
// Unknown clauses, ambiguous bindings and empty projections fail closed.
// Success returns a frozen plan, not evidence that the binding is current, authenticated or authorized.
func Projection(ctx context.Context, node *pg.Node, binding *pb.TableInfo) (model.Query, error) {
	var zero model.Query
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	q := node.GetSelectStmt()
	if !only(node, "select_stmt") || !only(q, "target_list", "from_clause", "limit_option", "limit_count", "limit_offset",
		"op", "sort_clause", "where_clause", "distinct_clause", "group_clause", "having_clause") || q.Op != pg.SetOperation_SETOP_NONE ||
		len(q.FromClause) != 1 || len(q.TargetList) == 0 || len(q.TargetList) > maxTargets || len(q.SortClause) > maxTargets {
		return zero, fmt.Errorf("unsupported SELECT shape")
	}
	r, err := identityScan(q.FromClause[0], maxScanWrappers)
	if err != nil {
		return zero, err
	}
	table := binding.GetTable()
	if !only(r, "relname", "inh", "relpersistence", "alias", "location") || !r.Inh || r.Relpersistence != "p" ||
		table.GetNamespace() == "" || table.GetName() == "" || r.Relname != table.Name {
		return zero, fmt.Errorf("unsupported or unbound SELECT relation")
	}
	qualifier := table.Name
	if alias := r.Alias; alias != nil {
		if !only(alias, "aliasname", "colnames") || alias.Aliasname == "" {
			return zero, fmt.Errorf("invalid relation alias")
		}
		qualifier = alias.Aliasname
	}
	schema, err := model.FreezeSchema(ctx, binding.Schema)
	if err != nil {
		return zero, err
	}
	fields := schema.Wire().Fields
	aliases := r.Alias.GetColnames()
	if len(aliases) > len(fields) || len(aliases) > maxTargets {
		return zero, fmt.Errorf("too many relation column aliases")
	}
	ids := make(map[string]int32, len(fields))
	types := make(map[int32]pb.PrimitiveType, len(fields))
	decimals := make(map[int32]*pb.DecimalType)
	for i, field := range fields {
		if i < len(aliases) {
			n := aliases[i]
			if !only(n, "string") || !only(n.GetString_(), "sval") || n.GetString_().GetSval() == "" {
				return zero, fmt.Errorf("invalid relation column alias")
			}
			field.Name = n.GetString_().Sval
		}
		if _, exists := ids[field.Name]; exists {
			return zero, fmt.Errorf("ambiguous fixture column")
		}
		ids[field.Name] = field.Id
		types[field.Id] = field.Type.GetPrimitive()
		if field.Type.GetDecimal() != nil {
			decimals[field.Id] = field.Type.GetDecimal()
		}
	}
	plan := &pb.QueryPlan{From: &pb.Relation{Source: &pb.Relation_Table{Table: &pb.Scan{Table: table}}}}
	grouped := len(q.GroupClause) != 0
	decimalGroups := grouped && len(decimals) != 0
	if grouped && (len(q.GroupClause) > maxTargets || len(q.DistinctClause) != 0 && !plainDistinct(q.DistinctClause)) {
		return zero, fmt.Errorf("unsupported grouped SELECT shape")
	}
	if len(q.DistinctClause) > maxTargets {
		return zero, fmt.Errorf("DISTINCT key list exceeds projection limit")
	}
	plan.Distinct = len(q.DistinctClause) != 0
	filter := filterBinding{relation: qualifier, ids: ids, types: types, aggregateDecimals: decimals}
	orderNames := orderBinding{qualifier: qualifier, inputs: make(map[string]*pb.Expression), labels: make(map[string]*pb.Expression)}
	project := func(name, label string) error {
		id := ids[name]
		if plan.Distinct && !distinctKey(types[id]) && decimals[id] == nil {
			return fmt.Errorf("unsupported DISTINCT output type")
		}
		expr := fieldExpr(id)
		plan.Select = append(plan.Select, &pb.Projection{Label: label, Expression: expr})
		orderNames.inputs[name] = expr
		if prior, exists := orderNames.labels[label]; !exists {
			orderNames.labels[label] = expr
		} else if prior != nil && prior.GetColumn().GetFieldId() != id {
			orderNames.labels[label] = nil
		}
		return nil
	}
	global := !grouped && q.HavingClause != nil
	if !grouped && !global {
		for _, target := range q.TargetList {
			val := target.GetResTarget().GetVal()
			if val.GetFuncCall() != nil || val.GetTypeCast().GetArg().GetFuncCall() != nil || val.GetNullTest().GetArg().GetFuncCall() != nil {
				global = true
				break
			}
		}
		if !global {
			for _, order := range q.SortClause {
				node := order.GetSortBy().GetNode()
				if node.GetFuncCall() != nil || node.GetNullTest().GetArg().GetFuncCall() != nil {
					global = true
					break
				}
			}
		}
	}
	limit, offset, err := pageCounts(q)
	if err != nil {
		return zero, err
	}
	paged := limit != nil || offset != nil
	filteredPredicates := len(decimals) != 0 && q.WhereClause != nil && !grouped && !global
	predicateTargets := 0
	literalTargets := 0
	var projectedNullTests []*pb.Expression
	if q.WhereClause != nil {
		if len(decimals) != 0 {
			plan.Filter, err = filter.fieldTree(q.WhereClause, 1, filter.decimalComparison)
		} else {
			plan.Filter, err = filter.bind(q.WhereClause, 1, filter.leaf)
		}
		if err != nil {
			return zero, err
		}
		filter.sums = filterSumBounds(plan.Filter)
	}
	for _, target := range q.TargetList {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		t := target.GetResTarget()
		if !only(target, "res_target") || !only(t, "name", "val", "location") {
			return zero, fmt.Errorf("unsupported SELECT target")
		}
		c, cast := t.Val.GetAConst(), t.Val.GetTypeCast()
		if c != nil || cast != nil && cast.Arg.GetAConst() != nil {
			if len(plan.Select) >= maxTargets {
				return zero, fmt.Errorf("unsupported literal projection shape")
			}
			p, err := projectedLiteral(t)
			if err != nil {
				return zero, err
			}
			plan.Select = append(plan.Select, p)
			literalTargets++
			orderNames.labels[p.Label] = nil // A literal shadows the input name but is not an input sort key.
			continue
		}
		if t.Val.GetNullTest().GetArg().GetFuncCall() != nil {
			expr, err := filter.bind(t.Val, 1, filter.having)
			if err != nil {
				return zero, err
			}
			label := t.Name
			if label == "" {
				label = "?column?"
			}
			plan.Select = append(plan.Select, &pb.Projection{Label: label, Expression: expr})
			orderNames.computedLabel(label, expr)
			continue
		}
		if global && len(decimals) != 0 || decimalGroups && t.Val.GetFuncCall() != nil || cast.GetArg().GetFuncCall() != nil {
			agg, err := filter.decimalAggregate(t)
			if err != nil {
				return zero, err
			}
			plan.Select = append(plan.Select, agg)
			orderNames.aggregateLabel(agg, types)
			continue
		}
		if global || grouped && t.Val.GetFuncCall() != nil {
			agg, err := filter.aggregateTarget(t.Val, t.Name)
			if err != nil {
				return zero, err
			}
			plan.Select = append(plan.Select, agg)
			orderNames.aggregateLabel(agg, types)
			continue
		}
		if t.Val.GetCoalesceExpr() != nil {
			if grouped || len(plan.Select) >= maxTargets {
				return zero, fmt.Errorf("COALESCE requires a bounded ungrouped projection")
			}
			expr, err := filter.integerFallback(t.Val)
			if err != nil {
				return zero, err
			}
			label := t.Name
			if label == "" {
				label = "coalesce"
			}
			plan.Select = append(plan.Select, &pb.Projection{Label: label, Expression: expr})
			orderNames.computedLabel(label, expr)
			continue
		}
		if a := t.Val.GetAExpr(); a != nil || t.Val.GetNullTest() != nil || t.Val.GetBooleanTest() != nil || t.Val.GetBoolExpr() != nil {
			if grouped && t.Val.GetNullTest().GetArg().GetColumnRef() == nil || len(plan.Select) >= maxTargets {
				return zero, fmt.Errorf("unsupported computed target or projection width")
			}
			if a != nil && len(a.Name) == 1 {
				switch a.Name[0].GetString_().GetSval() {
				case "+", "-", "*", "/":
					expr, err := filter.integerArithmetic(t.Val)
					if err != nil {
						return zero, err
					}
					if plan.Distinct && len(q.SortClause) != 0 && !totalArithmetic(expr.GetCall()) {
						return zero, fmt.Errorf("ordered DISTINCT requires overflow-free arithmetic")
					}
					label := t.Name
					if label == "" {
						label = "?column?"
					}
					plan.Select = append(plan.Select, &pb.Projection{Label: label, Expression: expr})
					orderNames.computedLabel(label, expr)
					continue
				}
			}
			var expr *pb.Expression
			if grouped {
				expr, err = filter.directNull(t.Val)
			} else if filteredPredicates || !global && len(decimals) != 0 && filter.decimalInput(t.Val) {
				expr, err = filter.fieldTree(t.Val, 1, filter.decimalComparison)
				predicateTargets++
			} else {
				expr, err = filter.bind(t.Val, 1, filter.leaf)
			}
			if err != nil {
				return zero, err
			}
			if paged && !pagePredicate(t.Val, expr) {
				return zero, fmt.Errorf("unsupported paginated predicate projection")
			}
			// A Boolean IS UNKNOWN can lower to the same call but is not the same PostgreSQL sort expression.
			if t.Val.GetNullTest().GetArg().GetColumnRef() != nil && fieldNullTest(expr.GetCall()) {
				projectedNullTests = append(projectedNullTests, expr)
			}
			label := t.Name
			if label == "" {
				label = "?column?"
			}
			plan.Select = append(plan.Select, &pb.Projection{Label: label, Expression: expr})
			orderNames.computedLabel(label, expr)
			continue
		}
		f, ok := inputField(t.Val, qualifier)
		if !ok {
			return zero, fmt.Errorf("expected a field of the bound input table")
		}
		if f.GetAStar() != nil && only(f, "a_star") && only(f.GetAStar()) && t.Name == "" {
			if grouped || len(fields) == 0 || len(fields) > maxTargets-len(plan.Select) {
				return zero, fmt.Errorf("star expansion outside projection limits")
			}
			for _, field := range fields {
				if err := project(field.Name, field.Name); err != nil {
					return zero, err
				}
			}
			continue
		}
		name := f.GetString_().GetSval()
		_, found := ids[name]
		if !only(f, "string") || !only(f.GetString_(), "sval") || !found || len(plan.Select) >= maxTargets {
			return zero, fmt.Errorf("unbound or unsupported projection field")
		}
		label := t.Name
		if label == "" {
			label = name
		}
		if err := project(name, label); err != nil {
			return zero, err
		}
	}
	if len(q.SortClause) != 0 && !grouped && !global && !plan.Distinct {
		orderNames.hidden = ids
	}
	if grouped {
		if err := orderNames.bindGroups(q.GroupClause, plan, &filter, decimals); err != nil {
			return zero, err
		}
	}
	if q.HavingClause != nil {
		if len(decimals) == 0 {
			plan.Having, err = filter.bind(q.HavingClause, 1, filter.having)
		} else {
			plan.Having, err = filter.decimalHaving(q.HavingClause, 1)
		}
		if err != nil {
			return zero, err
		}
	}
	nonFields := 0
	for _, projection := range plan.Select {
		if projection.Expression.GetColumn() == nil {
			nonFields++
		}
	}
	if plan.Distinct && !plainDistinct(q.DistinctClause) && !orderNames.distinctFields(q.DistinctClause, plan.Select) {
		return zero, fmt.Errorf("DISTINCT ON requires exactly the projected direct fields")
	}
	fieldsAndLiterals := !global && !grouped && nonFields == literalTargets && nonFields < len(plan.Select)
	if len(decimals) != 0 && !global && !grouped && len(q.SortClause) != 0 && literalTargets != 0 && !fieldsAndLiterals {
		return zero, fmt.Errorf("ordered literal projection on a decimal relation requires direct fields")
	}
	if len(decimals) != 0 && !global && !grouped && !fieldsAndLiterals && (plan.Distinct || plan.Filter != nil) &&
		nonFields != predicateTargets && literalTargets != len(plan.Select) {
		return zero, fmt.Errorf("unsupported computed projection on filtered or DISTINCT decimal relation")
	}
	for _, sort := range q.SortClause {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		node := sort.GetSortBy().GetNode()
		var expr *pb.Expression
		if node.GetNullTest().GetArg().GetFuncCall() != nil {
			if plan.Distinct {
				return zero, fmt.Errorf("DISTINCT aggregate null-test ordering requires its output label or position")
			}
			expr, err = filter.bind(node, 1, filter.having)
		} else if !global && node.GetNullTest() != nil {
			// Inside an ORDER BY expression even a bare column is an input, not a SELECT label.
			expr, err = filter.directNull(node)
			if err == nil && !grouped && !slices.ContainsFunc(projectedNullTests, expr.EqualVT) {
				return zero, fmt.Errorf("ORDER BY null test must match a projected field test")
			}
		} else if !grouped && !global && len(decimals) == 0 && (node.GetCoalesceExpr() != nil || node.GetAExpr() != nil) {
			if node.GetCoalesceExpr() != nil {
				expr, err = filter.integerFallback(node)
			} else {
				expr, err = filter.integerArithmetic(node)
			}
			if err == nil && !slices.ContainsFunc(plan.Select, func(p *pb.Projection) bool { return expr.EqualVT(p.Expression) }) {
				return zero, fmt.Errorf("ORDER BY integer expression must match a projected expression")
			}
		} else if (grouped || global) && plan.Distinct && (node.GetFuncCall() != nil || node.GetTypeCast().GetArg().GetFuncCall() != nil) {
			agg, err := filter.decimalAggregate(&pg.ResTarget{Val: node})
			if err != nil {
				return zero, err
			}
			expr = agg.Expression
			if !slices.ContainsFunc(plan.Select, func(p *pb.Projection) bool { return sameAggregateLabel(p.Expression, expr, types) }) {
				return zero, fmt.Errorf("DISTINCT ordering requires a matching projected aggregate or its output label or position")
			}
		} else if (grouped || global) && node.GetFuncCall() != nil {
			agg, err := filter.wideAggregate(node, "")
			if err != nil {
				return zero, err
			}
			expr = agg.Expression
		} else {
			expr, err = orderNames.target(node, plan.Select)
		}
		if err != nil {
			return zero, err
		}
		if (grouped || global) && plan.Distinct && !slices.ContainsFunc(plan.Select, func(p *pb.Projection) bool { return expr.EqualVT(p.Expression) }) {
			return zero, fmt.Errorf("DISTINCT ordering requires a projected grouping key or aggregate")
		}
		if plan.Distinct && !plainDistinct(q.DistinctClause) && expr.GetColumn() == nil {
			return zero, fmt.Errorf("DISTINCT ON ordering requires a direct key field")
		}
		if global && expr.GetCall() == nil {
			return zero, fmt.Errorf("global ORDER BY requires an aggregate")
		}
		call := expr.GetCall()
		computed := fieldNullTest(call) || pageComparison(call.GetFunction()) || len(decimals) == 0 && sortableInteger(call)
		if expr.GetColumn() == nil && !grouped && !global && !computed {
			return zero, fmt.Errorf("this ORDER BY requires an input field")
		}
		field := expr.GetColumn()
		if call := expr.GetCall(); call.GetFunction() == pb.Function_FUNCTION_MIN || call.GetFunction() == pb.Function_FUNCTION_MAX {
			field = call.Arguments[0].GetColumn()
		}
		decimalOrder := fieldsAndLiterals || grouped || global || predicateTargets > 0 && predicateTargets == nonFields
		decimalKey := decimals[field.GetFieldId()] != nil || call.GetFunction() == pb.Function_FUNCTION_SUM && aggregateKind(call, types) == 0
		if call.GetFunction() == pb.Function_FUNCTION_MIN || call.GetFunction() == pb.Function_FUNCTION_MAX {
			decimalKey = decimalKey || call.Arguments[0].GetLiteral().GetType().GetDecimal() != nil
		}
		order, err := boundOrder(sort, expr, types, decimalOrder && decimalKey)
		if err != nil {
			return zero, err
		}
		plan.OrderBy = append(plan.OrderBy, order)
	}
	if err := bindPage(plan, global, limit, offset); err != nil {
		return zero, err
	}
	if err := filter.sums.finish(plan.GroupBy); err != nil {
		return zero, err
	}
	return model.FreezeQuery(ctx, plan)
}

// pageComparison admits bound scalar comparisons whose results depend only on their two operands.
func pageComparison(op pb.Function) bool {
	switch op {
	case pb.Function_FUNCTION_EQUAL, pb.Function_FUNCTION_NOT_EQUAL, pb.Function_FUNCTION_IS_DISTINCT_FROM, pb.Function_FUNCTION_IS_NOT_DISTINCT_FROM,
		pb.Function_FUNCTION_LESS, pb.Function_FUNCTION_LESS_EQUAL, pb.Function_FUNCTION_GREATER, pb.Function_FUNCTION_GREATER_EQUAL:
		return true
	}
	return false
}

// pagePredicate admits direct tests, comparisons and logical targets for the subsequent order check in bindPage.
func pagePredicate(node *pg.Node, expr *pb.Expression) bool {
	if node.GetBoolExpr() != nil || node.GetNullTest() != nil || node.GetBooleanTest() != nil {
		return true
	}
	a := node.GetAExpr()
	if a == nil {
		return false
	}
	switch a.Kind {
	case pg.A_Expr_Kind_AEXPR_IN, pg.A_Expr_Kind_AEXPR_BETWEEN, pg.A_Expr_Kind_AEXPR_NOT_BETWEEN,
		pg.A_Expr_Kind_AEXPR_BETWEEN_SYM, pg.A_Expr_Kind_AEXPR_NOT_BETWEEN_SYM:
		return true // Already lowered to comparisons and logical calls; bindPage checks every input.
	case pg.A_Expr_Kind_AEXPR_OP, pg.A_Expr_Kind_AEXPR_DISTINCT, pg.A_Expr_Kind_AEXPR_NOT_DISTINCT:
		return pageComparison(expr.GetCall().GetFunction()) && (a.Lexpr.GetColumnRef() != nil || a.Rexpr.GetColumnRef() != nil)
	}
	return false
}

// integerArithmetic binds one signed integer infix operation, preserving operand order and each operand's width.
func (b *filterBinding) integerArithmetic(node *pg.Node) (*pb.Expression, error) {
	a := node.GetAExpr()
	if !only(node, "a_expr") || !only(a, "kind", "name", "lexpr", "rexpr", "location") ||
		a.Kind != pg.A_Expr_Kind_AEXPR_OP || len(a.Name) != 1 || !only(a.Name[0], "string") || !only(a.Name[0].GetString_(), "sval") {
		return nil, fmt.Errorf("arithmetic target requires a binary expression")
	}
	var op pb.Function
	switch a.Name[0].GetString_().GetSval() {
	case "+":
		op = pb.Function_FUNCTION_ADD
	case "-":
		op = pb.Function_FUNCTION_SUBTRACT
	case "*":
		op = pb.Function_FUNCTION_MULTIPLY
	case "/":
		op = pb.Function_FUNCTION_DIVIDE
	default:
		return nil, fmt.Errorf("unsupported arithmetic operator")
	}
	args, err := b.integerPair(a.Lexpr, a.Rexpr, true)
	if err != nil {
		return nil, err
	}
	return predicateCall(op, args), nil
}

// integerPair binds signed operands in source order. A bare NULL takes the field's width; only arithmetic accepts
// two different widths. At least one operand must be a field.
func (b *filterBinding) integerPair(field, peer *pg.Node, mixed bool) ([]*pb.Expression, error) {
	literalFirst := field.GetAConst() != nil || field.GetTypeCast() != nil
	if literalFirst {
		field, peer = peer, field
	}
	id, kind, err := b.field(field)
	if err != nil {
		return nil, err
	}
	if kind != pb.PrimitiveType_PRIMITIVE_TYPE_INT32 && kind != pb.PrimitiveType_PRIMITIVE_TYPE_INT64 {
		return nil, fmt.Errorf("expected a signed integer column")
	}
	var rhs *pb.Expression
	var other pb.PrimitiveType
	switch {
	case peer.GetAConst().GetIsnull():
		rhs, err = comparisonLiteral(peer, kind)
		other = kind
	case peer.GetColumnRef() != nil:
		var id int32
		id, other, err = b.field(peer)
		rhs = fieldExpr(id)
	default:
		rhs, err = countLiteral(peer)
		other = rhs.GetLiteral().GetType().GetPrimitive()
	}
	if err != nil {
		return nil, err
	}
	if other != pb.PrimitiveType_PRIMITIVE_TYPE_INT32 && other != pb.PrimitiveType_PRIMITIVE_TYPE_INT64 || !mixed && other != kind {
		return nil, fmt.Errorf("incompatible integer operands")
	}
	args := []*pb.Expression{fieldExpr(id), rhs}
	if literalFirst {
		args[0], args[1] = args[1], args[0]
	}
	return args, nil
}

// integerFallback binds exactly two same-width integer operands in input scope, preserving their fallback order.
func (b *filterBinding) integerFallback(node *pg.Node) (*pb.Expression, error) {
	c := node.GetCoalesceExpr()
	if !only(node, "coalesce_expr") || !only(c, "args", "location") || len(c.Args) != 2 {
		return nil, fmt.Errorf("COALESCE requires two operands")
	}
	args, err := b.integerPair(c.Args[0], c.Args[1], false)
	if err != nil {
		return nil, err
	}
	return predicateCall(pb.Function_FUNCTION_COALESCE, args), nil
}

// pageCounts checks the entire page clause and returns its effective limit and offset. A nil count is unbounded;
// a zero offset skips nothing, but a zero limit remains present and returns no rows.
func pageCounts(q *pg.SelectStmt) (*uint64, *uint64, error) {
	if q.LimitCount == nil && q.LimitOffset == nil && q.LimitOption == pg.LimitOption_LIMIT_OPTION_DEFAULT {
		return nil, nil, nil
	}
	if q.LimitOption != pg.LimitOption_LIMIT_OPTION_COUNT || q.LimitCount == nil && q.LimitOffset == nil {
		return nil, nil, fmt.Errorf("unsupported LIMIT or OFFSET shape")
	}
	limit, err := pageCount(q.LimitCount)
	if err != nil {
		return nil, nil, err
	}
	offset, err := pageCount(q.LimitOffset)
	if err != nil {
		return nil, nil, err
	}
	if offset != nil && *offset == 0 {
		offset = nil
	}
	return limit, offset, nil
}

// pagePredicateCall reports whether a bound call's predicate value is fixed by the values of its arguments.
// Only these comparisons, null tests and logical connectives are admitted by the recursive page check.
func pagePredicateCall(fn pb.Function) bool {
	switch fn {
	case pb.Function_FUNCTION_NOT, pb.Function_FUNCTION_AND, pb.Function_FUNCTION_OR, pb.Function_FUNCTION_IS_NULL, pb.Function_FUNCTION_IS_NOT_NULL:
		return true
	}
	return pageComparison(fn)
}

// predicateFields checks that a bounded, already-bound predicate depends only on admitted fields and literals.
// A literal-only tree or any unrecognized computed operand remains outside this profile.
func predicateFields(expr *pb.Expression, admitted func(*pb.Expression) bool) bool {
	hasField := false
	var visit func(*pb.Expression) bool
	visit = func(e *pb.Expression) bool {
		if e.GetColumn() != nil {
			hasField = true
			return admitted(e)
		}
		if pagePredicateCall(e.GetCall().GetFunction()) {
			for _, arg := range e.GetCall().Arguments {
				if !visit(arg) {
					return false
				}
			}
			return true
		}
		return e.GetLiteral() != nil
	}
	return visit(expr) && hasField
}

// computedLabel binds a sortable computed output name only on its first occurrence. A duplicate or an unsupported
// expression still shadows an input with the same name.
func (b orderBinding) computedLabel(label string, expr *pb.Expression) {
	c := expr.GetCall()
	if _, exists := b.labels[label]; exists || !(sortableInteger(c) || fieldNullTest(c) || aggregateNullTest(c) || pageComparison(c.GetFunction())) {
		b.labels[label] = nil
		return
	}
	b.labels[label] = expr
}

// fieldNullTest recognizes a Boolean sort key whose only operand is a bound input field.
func fieldNullTest(call *pb.Call) bool {
	return (call.GetFunction() == pb.Function_FUNCTION_IS_NULL || call.GetFunction() == pb.Function_FUNCTION_IS_NOT_NULL) &&
		len(call.Arguments) == 1 && call.Arguments[0].GetColumn() != nil
}

// aggregateNullTest recognizes a scalar null test whose single operand is an already-bound aggregate call.
func aggregateNullTest(call *pb.Call) bool {
	if (call.GetFunction() != pb.Function_FUNCTION_IS_NULL && call.GetFunction() != pb.Function_FUNCTION_IS_NOT_NULL) || len(call.Arguments) != 1 {
		return false
	}
	switch call.Arguments[0].GetCall().GetFunction() {
	case pb.Function_FUNCTION_COUNT, pb.Function_FUNCTION_MIN, pb.Function_FUNCTION_MAX, pb.Function_FUNCTION_SUM:
		return true
	}
	return false
}

// sortableInteger reports whether sorting the bound output cannot introduce an overflowing integer operation.
func sortableInteger(call *pb.Call) bool {
	return call.GetFunction() == pb.Function_FUNCTION_COALESCE || totalArithmetic(call)
}

// totalArithmetic recognizes signed expressions from integerArithmetic that cannot overflow or divide by zero on any row,
// including rows skipped by a page. For signed integers, -1 minus the field reverses the entire representable
// interval without overflowing. The check does not simplify the expression or discard SQL NULL propagation.
func totalArithmetic(call *pb.Call) bool {
	if len(call.GetArguments()) != 2 {
		return false
	}
	left, right := call.Arguments[0], call.Arguments[1]
	switch call.Function {
	case pb.Function_FUNCTION_SUBTRACT:
		if left.GetColumn() != nil && left.EqualVT(right) {
			return true
		}
	case pb.Function_FUNCTION_ADD, pb.Function_FUNCTION_MULTIPLY, pb.Function_FUNCTION_DIVIDE:
	default:
		return false
	}
	for i, arg := range call.Arguments {
		v := arg.GetLiteral()
		if v.GetNull() != nil {
			return true
		}
		n, ok := v.GetValue().(*pb.Scalar_Integer)
		if !ok {
			continue
		}
		switch call.Function {
		case pb.Function_FUNCTION_SUBTRACT:
			return (i == 1 && n.Integer == 0) || (i == 0 && n.Integer == -1)
		case pb.Function_FUNCTION_ADD:
			return n.Integer == 0
		case pb.Function_FUNCTION_MULTIPLY:
			return n.Integer == 0 || n.Integer == 1
		case pb.Function_FUNCTION_DIVIDE:
			return i == 1 && n.Integer != 0 && n.Integer != -1
		}
	}
	return false
}

// tieOperand returns a direct field when equal sort results imply equal field values, including NULL. Signed -1 minus
// the field reverses its domain without merging values. This proof does not change the emitted sort direction or key.
func tieOperand(call *pb.Call) *pb.Expression {
	if len(call.GetArguments()) != 2 {
		return nil
	}
	if call.Function != pb.Function_FUNCTION_COALESCE {
		return pagetie.IntegerField(call)
	}
	if call.Arguments[0].GetColumn() != nil && call.Arguments[0].EqualVT(call.Arguments[1]) {
		return call.Arguments[0]
	}
	for i, arg := range call.Arguments {
		field := call.Arguments[1-i]
		if arg.GetLiteral().GetNull() != nil && field.GetColumn() != nil {
			return field
		}
	}
	return nil
}

// bindPage preserves effective counts, including a zero limit, without assuming input uniqueness or adding tie breakers.
// NULL counts impose no boundary and do not require ordering by themselves. Join keys compare as bound
// expressions, so overlapping field IDs and a merged USING key cannot stand in for one another. In a single-table
// COALESCE, overflow-free arithmetic or predicate target, ordering every nonconstant operand makes ties identical.
// Ordering the projected comparison itself also fixes its result without distinguishing its input values.
// A joined null test is constant within ties on its exact operand, even for an outer join's merged key.
// A literal target is identical across all input rows even without any ordering. A single-table ungrouped LIMIT 0
// need not order a direct output field: it delivers no row. Computed targets still undergo their normal checks.
// After grouped DISTINCT,
// ordering every nonconstant output suffices even when the underlying grouping keys are not projected. The same
// proof applies to ordinary groups without collapsing their multiplicity. On joins expression equality includes
// the input binding, so a same-numbered field from the other input cannot establish the order.
// Wide single-table projections index unqualified field sort keys. Ordering an injective signed operation also
// determines its field for the tie check; neither the emitted sort nor PostgreSQL name binding changes.
func bindPage(plan *pb.QueryPlan, global bool, limit, offset *uint64) error {
	if limit == nil && offset == nil {
		return nil
	}
	var fields map[int32]*pb.Expression
	if !global && plan.From.GetTable() != nil && len(plan.OrderBy) > 8 && max(len(plan.GroupBy), len(plan.Select)) > 8 {
		fields = make(map[int32]*pb.Expression, len(plan.OrderBy))
		for _, key := range plan.OrderBy {
			field := key.Expression
			if field.GetColumn() == nil {
				field = tieOperand(field.GetCall())
			}
			if col := field.GetColumn(); col.GetFieldId() > 0 && col.Binding == "" {
				fields[col.GetFieldId()] = field
			}
		}
	}
	ordered := func(expr *pb.Expression) bool {
		if col := expr.GetColumn(); fields != nil && col.GetFieldId() > 0 && col.Binding == "" {
			key, ok := fields[col.GetFieldId()]
			if !ok {
				return false
			}
			if key.EqualVT(expr) {
				return true
			}
		}
		for _, key := range plan.OrderBy {
			if key.Expression.EqualVT(expr) {
				return true
			}
			if plan.From.GetTable() != nil && expr.GetColumn() != nil {
				if field := tieOperand(key.Expression.GetCall()); field != nil && field.EqualVT(expr) {
					return true
				}
			}
		}
		return false
	}
	if len(plan.GroupBy) != 0 && plan.Distinct {
		for _, target := range plan.Select {
			if target.Expression.GetLiteral() == nil && !ordered(target.Expression) {
				return fmt.Errorf("paging DISTINCT groups requires ordering every nonconstant output")
			}
		}
	} else if len(plan.GroupBy) != 0 {
		for _, key := range plan.GroupBy {
			if ordered(key) {
				continue
			}
			if slices.ContainsFunc(plan.Select, func(p *pb.Projection) bool {
				return p.Expression.GetLiteral() == nil && !ordered(p.Expression)
			}) {
				return fmt.Errorf("group page ordering does not determine every projected value")
			}
			break
		}
	} else if !global {
		for _, target := range plan.Select {
			if target.Expression.GetLiteral() != nil || limit != nil && *limit == 0 && plan.From.GetTable() != nil && target.Expression.GetColumn() != nil {
				continue
			}
			call := target.Expression.GetCall()
			fn := call.GetFunction()
			if plan.From.GetJoin() != nil && (fn == pb.Function_FUNCTION_IS_NULL || fn == pb.Function_FUNCTION_IS_NOT_NULL) &&
				len(call.Arguments) == 1 && ordered(call.Arguments[0]) {
				continue
			}
			if plan.From.GetTable() != nil && pagePredicateCall(fn) {
				if (fieldNullTest(call) || pageComparison(fn)) && ordered(target.Expression) {
					continue
				}
				if !predicateFields(target.Expression, ordered) {
					return fmt.Errorf("paginated predicate requires ordered field inputs and supported predicate calls")
				}
				continue
			}
			if plan.From.GetTable() != nil && sortableInteger(call) {
				if ordered(target.Expression) {
					continue
				}
				for _, arg := range call.Arguments {
					if arg.GetLiteral() == nil && (arg.GetColumn() == nil || !ordered(arg)) {
						return fmt.Errorf("LIMIT or OFFSET requires ORDER BY on every computed target input field")
					}
				}
				continue
			}
			if target.Expression.GetColumn() == nil && plan.From.GetJoin() == nil || !ordered(target.Expression) {
				return fmt.Errorf("LIMIT or OFFSET requires ORDER BY on every projected field")
			}
		}
	}
	plan.Limit = limit
	if offset != nil {
		plan.Offset = *offset
	}
	return nil
}

// projectedLiteral binds a literal target, including a fixed-scale numeric cast, preserving its PostgreSQL label.
func projectedLiteral(t *pg.ResTarget) (*pb.Projection, error) {
	c, cast := t.Val.GetAConst(), t.Val.GetTypeCast()
	var expr *pb.Expression
	var err error
	switch {
	case cast == nil && (c.GetSval() != nil || c.GetIsnull()):
		expr, err = textLiteral(t.Val)
	default:
		expr, err = countLiteral(t.Val)
	}
	if err != nil {
		return nil, err
	}
	label := t.Name
	if label == "" {
		label = "?column?"
		if cast != nil {
			names := cast.TypeName.Names
			label = names[len(names)-1].GetString_().GetSval()
		}
	}
	return &pb.Projection{Label: label, Expression: expr}, nil
}

// pageCount binds a nonnegative integer literal without rounding through floating point. An explicit integer
// or bigint cast restricts the allowed width. An untyped string of decimal digits binds directly to PostgreSQL's
// bigint count type. Missing and NULL counts impose no bound.
func pageCount(node *pg.Node) (*uint64, error) {
	if node == nil {
		return nil, nil
	}
	if c := node.GetAConst(); only(node, "a_const") && only(c, "sval", "location") && only(c.GetSval(), "sval") {
		n, err := strconv.ParseUint(c.GetSval().Sval, 10, 63)
		if err != nil {
			return nil, fmt.Errorf("quoted page count must be decimal digits within bigint range")
		}
		return &n, nil
	}
	kind := pb.PrimitiveType_PRIMITIVE_TYPE_INT64
	if cast := node.GetTypeCast(); cast != nil {
		kind = literalCastType(cast.TypeName)
		if kind != pb.PrimitiveType_PRIMITIVE_TYPE_INT32 && kind != pb.PrimitiveType_PRIMITIVE_TYPE_INT64 {
			return nil, fmt.Errorf("expected integer or bigint page count cast")
		}
	}
	expr, err := comparisonLiteral(node, kind)
	if err != nil {
		return nil, err
	}
	lit := expr.GetLiteral()
	if lit.GetNull() != nil {
		return nil, nil
	}
	if lit.GetInteger() < 0 {
		return nil, fmt.Errorf("expected a nonnegative page count")
	}
	n := uint64(lit.GetInteger())
	return &n, nil
}

// distinctKey reports whether both databases group this primitive without a collation or numeric normalization.
func distinctKey(kind pb.PrimitiveType) bool {
	switch kind {
	case pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN, pb.PrimitiveType_PRIMITIVE_TYPE_INT32,
		pb.PrimitiveType_PRIMITIVE_TYPE_INT64, pb.PrimitiveType_PRIMITIVE_TYPE_DATE, pb.PrimitiveType_PRIMITIVE_TYPE_TIME,
		pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP, pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ,
		pb.PrimitiveType_PRIMITIVE_TYPE_UUID, pb.PrimitiveType_PRIMITIVE_TYPE_BINARY:
		return true
	}
	return false
}

// plainDistinct recognizes the pinned parser's single empty node for DISTINCT, never a DISTINCT ON expression.
func plainDistinct(clause []*pg.Node) bool {
	return len(clause) == 1 && only(clause[0])
}

// distinctFields requires every key as a direct output. Literals, supported predicates, integer fallbacks and overflow-free
// arithmetic depending only on keys cannot distinguish rows within a group. Bare names prefer output labels and
// ordinals select output positions.
func (b orderBinding) distinctFields(keys []*pg.Node, targets []*pb.Projection) bool {
	seen := make(map[int32]bool)
	for _, k := range keys {
		if k.GetCollateClause() != nil {
			return false
		}
		e, err := b.target(k, targets)
		if err != nil || e.GetColumn() == nil {
			return false
		}
		seen[e.GetColumn().GetFieldId()] = false
	}
	for _, p := range targets {
		if p.Expression.GetLiteral() != nil {
			continue
		}
		c := p.Expression.GetCall()
		if pagePredicateCall(c.GetFunction()) {
			if !predicateFields(p.Expression, func(e *pb.Expression) bool {
				_, ok := seen[e.GetColumn().GetFieldId()]
				return ok
			}) {
				return false
			}
			continue
		}
		if sortableInteger(c) {
			for _, arg := range c.Arguments {
				if arg.GetLiteral() != nil {
					continue
				}
				if col := arg.GetColumn(); col == nil {
					return false
				} else if _, ok := seen[col.GetFieldId()]; !ok {
					return false
				}
			}
			continue
		}
		id := p.Expression.GetColumn().GetFieldId()
		if _, ok := seen[id]; !ok || p.Expression.GetColumn() == nil {
			return false
		}
		seen[id] = true
	}
	for _, projected := range seen {
		if !projected {
			return false
		}
	}
	return true
}

// fieldExpr constructs a column expression for an already resolved stable field ID.
func fieldExpr(id int32) *pb.Expression {
	col := &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: id}}
	return &pb.Expression{Node: &pb.Expression_Column{Column: col}}
}

// inputField extracts the final component of a direct field or star. Only a supplied matching relation name
// can qualify it; an empty relation admits unqualified references only.
func inputField(node *pg.Node, relation string) (*pg.Node, bool) {
	col := node.GetColumnRef()
	if !only(node, "column_ref") || !only(col, "fields", "location") {
		return nil, false
	}
	switch len(col.Fields) {
	case 1:
		return col.Fields[0], true
	case 2:
		first := col.Fields[0]
		qualifier := first.GetString_()
		if relation != "" && only(first, "string") && only(qualifier, "sval") && qualifier.Sval == relation {
			return col.Fields[1], true
		}
	}
	return nil, false
}

// filterBinding resolves input fields and shares one node budget across WHERE, projections and HAVING.
type filterBinding struct {
	relation          string
	ids               map[string]int32
	types             map[int32]pb.PrimitiveType
	nodes             int
	grouped           map[int32]bool
	aggregateDecimals map[int32]*pb.DecimalType
	sums              sumBounds
}

// bind preserves Boolean grouping, nested null tests and argument order, using the scope-specific leaf binder at every level.
// It refuses trees over eight levels or 32 predicate nodes, independently of the server's whole-plan expression limits.
func (b *filterBinding) bind(node *pg.Node, depth int, leaf func(*pg.Node, int) (*pb.Expression, error)) (*pb.Expression, error) {
	b.nodes++
	if depth > 8 || b.nodes > 32 {
		return nil, fmt.Errorf("expression exceeds adapter predicate limits")
	}
	if test := node.GetNullTest(); test != nil {
		arg := test.Arg
		if arg.GetAExpr() != nil || arg.GetBoolExpr() != nil || arg.GetBooleanTest() != nil || arg.GetNullTest() != nil ||
			arg.GetAConst().GetBoolval() != nil || arg.GetAConst().GetIsnull() ||
			literalCastType(arg.GetTypeCast().GetTypeName()) == pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN {
			op, err := nullOperator(node)
			if err != nil {
				return nil, err
			}
			expr, err := b.bind(arg, depth+1, leaf)
			if err != nil {
				return nil, err
			}
			return predicateCall(op, []*pb.Expression{expr}), nil
		}
	}
	if a := node.GetAExpr(); literalOperand(a.GetLexpr()) && literalOperand(a.GetRexpr()) {
		return literalComparison(node)
	}
	if node.GetAConst() != nil || node.GetTypeCast() != nil {
		return comparisonLiteral(node, pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN)
	}
	if test := node.GetBooleanTest(); test != nil {
		return b.bindTruth(node, depth, func(n *pg.Node, d int) (*pb.Expression, error) { return b.bind(n, d, leaf) })
	}
	if node.GetBoolExpr() == nil {
		return leaf(node, depth)
	}
	return b.logical(node, depth, func(arg *pg.Node, d int) (*pb.Expression, error) { return b.bind(arg, d, leaf) })
}

// fieldTree binds Boolean and truth tests of literals, presence tests and optionally direct decimal comparisons.
// The comparison binder charges the whole leaf; null tests and connectives share its depth and node limits.
func (b *filterBinding) fieldTree(node *pg.Node, depth int, compare func(*pg.Node, int) (*pb.Expression, error)) (*pb.Expression, error) {
	if depth > 8 || b.nodes >= 32 {
		return nil, fmt.Errorf("expression exceeds adapter predicate limits")
	}
	if literalOperand(node) {
		b.nodes++
		return comparisonLiteral(node, pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN)
	}
	if depth == 8 {
		return nil, fmt.Errorf("expression exceeds adapter predicate limits")
	}
	if compare != nil && node.GetAExpr() != nil {
		return compare(node, depth)
	}
	b.nodes++
	if node.GetBooleanTest() != nil {
		return b.bindTruth(node, depth, func(n *pg.Node, d int) (*pb.Expression, error) { return b.fieldTree(n, d, compare) })
	}
	if arg := node.GetNullTest().GetArg(); literalOperand(arg) {
		op, err := nullOperator(node)
		if err != nil {
			return nil, err
		}
		v, err := b.fieldTree(arg, depth+1, compare)
		if err != nil {
			return nil, err
		}
		return predicateCall(op, []*pb.Expression{v}), nil
	}
	if node.GetBoolExpr() == nil {
		return b.directNull(node)
	}
	return b.logical(node, depth, func(n *pg.Node, d int) (*pb.Expression, error) { return b.fieldTree(n, d, compare) })
}

// bindTruth binds the operand under the caller's grammar and charges the synthesized Boolean literal. The caller
// has already charged the operator; neither child of its distinctness comparison may exceed the plan depth.
func (b *filterBinding) bindTruth(node *pg.Node, depth int, child func(*pg.Node, int) (*pb.Expression, error)) (*pb.Expression, error) {
	test := node.GetBooleanTest()
	if !only(node, "boolean_test") || !only(test, "arg", "booltesttype", "location") {
		return nil, fmt.Errorf("unsupported Boolean test")
	}
	b.nodes++
	if depth >= 8 || b.nodes >= 32 {
		return nil, fmt.Errorf("expression exceeds adapter predicate limits")
	}
	arg, err := child(test.Arg, depth+1)
	if err != nil {
		return nil, err
	}
	return truthTest(test.Booltesttype, arg)
}

// logical binds a charged Boolean connective after checking its shape and arity. Each child uses its caller's grammar.
func (b *filterBinding) logical(node *pg.Node, depth int, child func(*pg.Node, int) (*pb.Expression, error)) (*pb.Expression, error) {
	logical := node.GetBoolExpr()
	if !only(node, "bool_expr") || !only(logical, "boolop", "args", "location") || len(logical.Args) > 32-b.nodes {
		return nil, fmt.Errorf("unsupported logical predicate")
	}
	var f pb.Function
	switch {
	case logical.Boolop == pg.BoolExprType_NOT_EXPR && len(logical.Args) == 1:
		f = pb.Function_FUNCTION_NOT
	case logical.Boolop == pg.BoolExprType_AND_EXPR && len(logical.Args) >= 2:
		f = pb.Function_FUNCTION_AND
	case logical.Boolop == pg.BoolExprType_OR_EXPR && len(logical.Args) >= 2:
		f = pb.Function_FUNCTION_OR
	default:
		return nil, fmt.Errorf("invalid logical predicate kind or arity")
	}
	args := make([]*pb.Expression, 0, len(logical.Args))
	for _, arg := range logical.Args {
		expr, err := child(arg, depth+1)
		if err != nil {
			return nil, err
		}
		args = append(args, expr)
	}
	return predicateCall(f, args), nil
}

// literalOperand reports whether a parser node is a constant or a direct cast of one, never a cast of a field or aggregate.
func literalOperand(n *pg.Node) bool {
	return n.GetAConst() != nil || n.GetTypeCast().GetArg().GetAConst() != nil
}

// literalComparison binds two constants without a row or group. Integers use a common exact width, Booleans
// support equality and distinctness, and a temporal, bytea or UUID cast can type a bare string or NULL peer.
func literalComparison(node *pg.Node) (*pb.Expression, error) {
	a := node.GetAExpr()
	if !only(node, "a_expr") || !only(a, "kind", "name", "lexpr", "rexpr", "location") || len(a.Name) != 1 ||
		!only(a.Name[0], "string") || !only(a.Name[0].GetString_(), "sval") {
		return nil, fmt.Errorf("expected a binary literal comparison")
	}
	op, err := comparisonOp(a.Kind, a.Name[0].GetString_().Sval)
	if err != nil {
		return nil, err
	}
	kind, err := literalPairType(a)
	if err != nil {
		return nil, err
	}
	left, err := comparisonLiteral(a.Lexpr, kind)
	if err != nil {
		return nil, err
	}
	right, err := comparisonLiteral(a.Rexpr, kind)
	if err != nil {
		return nil, err
	}
	return predicateCall(op, []*pb.Expression{left, right}), nil
}

// literalPairType selects a common type. Each operand must still bind to it without an implicit value conversion.
func literalPairType(a *pg.A_Expr) (pb.PrimitiveType, error) {
	for _, n := range [...]*pg.Node{a.Lexpr, a.Rexpr} {
		if cast := n.GetTypeCast(); cast != nil {
			kind := literalCastType(cast.TypeName)
			if kind == 0 {
				return 0, fmt.Errorf("unsupported literal cast")
			}
			return kind, nil
		}
	}
	var integer, wide, boolean bool
	for _, n := range [...]*pg.Node{a.Lexpr, a.Rexpr} {
		switch c := n.GetAConst(); {
		case c.GetIval() != nil:
			integer = true
		case c.GetFval() != nil:
			_, kind, err := decimalInteger(c.GetFval().Fval)
			if err != nil {
				return 0, err
			}
			integer, wide = true, wide || kind == pb.PrimitiveType_PRIMITIVE_TYPE_INT64
		case c.GetBoolval() != nil:
			boolean = true
		case !c.GetIsnull():
			return 0, fmt.Errorf("unsupported comparison literal")
		}
	}
	kind := pb.PrimitiveType_PRIMITIVE_TYPE_INT32
	switch {
	case integer == boolean:
		return 0, fmt.Errorf("comparison requires one unambiguous literal type")
	case wide:
		kind = pb.PrimitiveType_PRIMITIVE_TYPE_INT64
	case boolean:
		kind = pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN
	}

	return kind, nil
}

// directNull binds a single input null test without interpreting the column's type. Once groups are bound,
// the field must be a grouping key; bindGroups checks projected tests bound before that point.
func (b *filterBinding) directNull(node *pg.Node) (*pb.Expression, error) {
	fn, err := nullOperator(node)
	if err != nil {
		return nil, err
	}
	id, found := b.directID(node.GetNullTest().GetArg())
	if !found || b.grouped != nil && !b.grouped[id] {
		return nil, fmt.Errorf("null test requires a direct column in this clause's scope")
	}
	b.nodes++
	if b.nodes > 32 {
		return nil, fmt.Errorf("expression exceeds adapter predicate limits")
	}
	return predicateCall(fn, []*pb.Expression{fieldExpr(id)}), nil
}

// directID resolves a direct field of any type using only names visible through the bound relation.
func (b *filterBinding) directID(node *pg.Node) (int32, bool) {
	field, direct := inputField(node, b.relation)
	name := field.GetString_()
	id, found := b.ids[name.GetSval()]
	return id, direct && only(field, "string") && only(name, "sval") && found
}

// decimalHaving binds logical connectives over Boolean literals, literal null tests, group-key and aggregate predicates. They
// share the WHERE budget; global groups cannot read a field outside an aggregate.
func (b *filterBinding) decimalHaving(node *pg.Node, depth int) (*pb.Expression, error) {
	if literalOperand(node) {
		return b.fieldTree(node, depth, nil)
	}
	if depth >= 8 {
		return nil, fmt.Errorf("expression exceeds adapter predicate limits")
	}
	if arg := node.GetNullTest().GetArg(); literalOperand(arg) {
		b.nodes += 2
		if b.nodes > 32 {
			return nil, fmt.Errorf("expression exceeds adapter predicate limits")
		}
		op, err := nullOperator(node)
		if err != nil {
			return nil, err
		}
		v, err := countLiteral(arg)
		if err != nil {
			return nil, err
		}
		return predicateCall(op, []*pb.Expression{v}), nil
	}
	if node.GetBoolExpr() != nil {
		b.nodes++
		return b.logical(node, depth, b.decimalHaving)
	}
	a := node.GetAExpr()
	if node.GetNullTest().GetArg().GetFuncCall() != nil || a.GetLexpr().GetFuncCall() != nil || a.GetRexpr().GetFuncCall() != nil {
		return b.bind(node, depth, b.having)
	}
	if b.grouped == nil {
		return nil, fmt.Errorf("global decimal HAVING requires a supported aggregate null test or comparison")
	}
	return b.decimalPredicate(node, depth)
}

// decimalPredicate binds a standalone decimal-relation predicate, charging the operator and its field operands.
func (b *filterBinding) decimalPredicate(node *pg.Node, depth int) (*pb.Expression, error) {
	if node.GetAExpr() != nil {
		return b.decimalComparison(node, depth)
	}
	b.nodes++ // directNull accounts for the field, not the operator.
	return b.directNull(node)
}

// decimalInput selects the exact-decimal grammar for an unfiltered comparison or null test with a direct
// decimal operand. Primitive predicates on the same relation keep their own grammar.
func (b *filterBinding) decimalInput(target *pg.Node) bool {
	a := target.GetAExpr()
	for _, node := range [3]*pg.Node{target.GetNullTest().GetArg(), a.GetLexpr(), a.GetRexpr()} {
		if id, ok := b.directID(node); ok && b.aggregateDecimals[id] != nil {
			return true
		}
	}
	return false
}

// decimalComparison binds a same-type binary comparison, range or membership test on a decimal field.
// A literal charges one plan node just like a field. No precision, scale or grouping scope is inferred for a field.
func (b *filterBinding) decimalComparison(node *pg.Node, depth int) (*pb.Expression, error) {
	a := node.GetAExpr()
	if !only(node, "a_expr") || !only(a, "kind", "name", "lexpr", "rexpr", "location") || len(a.Name) != 1 ||
		!only(a.Name[0], "string") || !only(a.Name[0].GetString_(), "sval") {
		return nil, fmt.Errorf("expected a direct decimal field comparison")
	}
	symbol := a.Name[0].GetString_().Sval
	if fn, symmetric := rangeOperator(a.Kind, symbol); fn != 0 {
		return b.decimalRange(a, fn, symmetric, depth)
	}
	if a.Kind == pg.A_Expr_Kind_AEXPR_IN && (symbol == "=" || symbol == "<>") {
		return b.decimalMembership(a, symbol == "<>", depth)
	}
	op, err := comparisonOp(a.Kind, symbol)
	if err != nil {
		return nil, err
	}
	inputs := [2]*pg.Node{a.Lexpr, a.Rexpr}
	var args [2]*pb.Expression
	var d *pb.DecimalType
	for i, input := range inputs {
		if id, ok := b.directID(input); ok {
			next := b.aggregateDecimals[id]
			if next == nil || d != nil && !d.EqualVT(next) || b.grouped != nil && !b.grouped[id] {
				return nil, fmt.Errorf("decimal comparison requires in-scope fields of identical precision and scale")
			}
			d, args[i] = next, fieldExpr(id)
		}
	}
	if d == nil {
		return nil, fmt.Errorf("decimal comparison requires a decimal field")
	}
	for i, input := range inputs {
		if args[i] == nil {
			args[i], err = exactDecimalLiteral(input, d)
			if err != nil {
				return nil, err
			}
		}
	}
	b.nodes += 3
	if b.nodes > 32 {
		return nil, fmt.Errorf("expression exceeds adapter predicate limits")
	}
	return predicateCall(op, args[:]), nil
}

// decimalRange charges the expanded expression and checks both bounds in grouping scope before lowering the predicate.
func (b *filterBinding) decimalRange(a *pg.A_Expr, fn pb.Function, symmetric bool, depth int) (*pb.Expression, error) {
	id, ok := b.directID(a.Lexpr)
	d := b.aggregateDecimals[id]
	list := a.Rexpr.GetList()
	if !ok || d == nil || b.grouped != nil && !b.grouped[id] || !only(a.Rexpr, "list") || !only(list, "items") || len(list.Items) != 2 {
		return nil, fmt.Errorf("decimal range requires an in-scope decimal field and two bounds")
	}
	nodes, levels := 7, 2
	if symmetric {
		nodes, levels = 15, 3
	}
	if nodes > 32-b.nodes || depth+levels > 8 {
		return nil, fmt.Errorf("decimal range exceeds adapter predicate limits")
	}
	b.nodes += nodes
	var bounds [2]*pb.Expression
	for i, item := range list.Items {
		v, err := b.decimalOperand(item, d)
		if err != nil {
			return nil, err
		}
		bounds[i] = v
	}
	return rangePredicate(fn, fieldExpr(id), bounds[0], bounds[1], symmetric), nil
}

// decimalOperand binds a field of exactly d in the current scope, or an explicitly cast literal of that type.
func (b *filterBinding) decimalOperand(item *pg.Node, d *pb.DecimalType) (*pb.Expression, error) {
	if peer, ok := b.directID(item); ok {
		if !d.EqualVT(b.aggregateDecimals[peer]) || b.grouped != nil && !b.grouped[peer] {
			return nil, fmt.Errorf("decimal operand requires a matching in-scope field")
		}
		return fieldExpr(peer), nil
	}
	return exactDecimalLiteral(item, d)
}

// decimalMembership charges every comparison occurrence before binding its list. Keeping NULL operands in place
// preserves SQL three-valued logic: a nonmatch with a NULL member is unknown, not false.
func (b *filterBinding) decimalMembership(a *pg.A_Expr, negated bool, depth int) (*pb.Expression, error) {
	id, ok := b.directID(a.Lexpr)
	d := b.aggregateDecimals[id]
	list := a.Rexpr.GetList()
	if !ok || d == nil || b.grouped != nil && !b.grouped[id] || !only(a.Rexpr, "list") || !only(list, "items") || len(list.Items) == 0 {
		return nil, fmt.Errorf("decimal membership requires an in-scope decimal field and a nonempty list")
	}
	extra := 0
	if len(list.Items) > 1 {
		extra = 1 // The connective above the comparisons.
	}
	if len(list.Items) > (32-b.nodes-extra)/3 || depth+1+extra > 8 {
		return nil, fmt.Errorf("decimal membership exceeds adapter predicate limits")
	}
	b.nodes += extra + 3*len(list.Items)
	op, combine := pb.Function_FUNCTION_EQUAL, pb.Function_FUNCTION_OR
	if negated {
		op, combine = pb.Function_FUNCTION_NOT_EQUAL, pb.Function_FUNCTION_AND
	}
	args := make([]*pb.Expression, len(list.Items))
	for i, item := range list.Items {
		value, err := b.decimalOperand(item, d)
		if err != nil {
			return nil, err
		}
		args[i] = predicateCall(op, []*pb.Expression{fieldExpr(id), value})
	}
	if len(args) == 1 {
		return args[0], nil
	}
	return predicateCall(combine, args), nil
}

// exactDecimalLiteral accepts a quoted canonical fixed-point value or NULL cast to the field's exact numeric type.
func exactDecimalLiteral(node *pg.Node, d *pb.DecimalType) (*pb.Expression, error) {
	cast := node.GetTypeCast()
	if !only(node, "type_cast") || !only(cast, "arg", "type_name", "location") || !exactNumeric(cast.TypeName, d) ||
		!only(cast.Arg, "a_const") {
		return nil, fmt.Errorf("decimal literal requires an explicit matching numeric cast")
	}
	c := cast.Arg.GetAConst()
	v := &pb.Scalar{Type: &pb.DataType{Kind: &pb.DataType_Decimal{Decimal: d}}}
	switch {
	case only(c, "isnull", "location") && c.GetIsnull():
		v.Value = &pb.Scalar_Null{Null: &pb.Null{}}
	case only(c, "sval", "location") && only(c.GetSval(), "sval"):
		coefficient, ok := decimaltext.Parse(c.GetSval().Sval, d.Precision, d.Scale)
		if !ok {
			return nil, fmt.Errorf("decimal literal requires canonical fixed-point text at the declared scale")
		}
		v.Value = &pb.Scalar_Decimal{Decimal: coefficient}
	default:
		return nil, fmt.Errorf("expected a quoted decimal literal or NULL")
	}
	return &pb.Expression{Node: &pb.Expression_Literal{Literal: v}}, nil
}

// nullOperator checks the complete scalar null-test shape. A row null test has different SQL semantics.
func nullOperator(node *pg.Node) (pb.Function, error) {
	test := node.GetNullTest()
	if only(node, "null_test") && only(test, "arg", "nulltesttype", "location") && test.Arg != nil {
		switch test.Nulltesttype {
		case pg.NullTestType_IS_NULL:
			return pb.Function_FUNCTION_IS_NULL, nil
		case pg.NullTestType_IS_NOT_NULL:
			return pb.Function_FUNCTION_IS_NOT_NULL, nil
		}
	}
	return 0, fmt.Errorf("expected a scalar null test")
}

// truthTest compares a bound Boolean predicate without losing the distinction between false and unknown.
func truthTest(kind pg.BoolTestType, arg *pb.Expression) (*pb.Expression, error) {
	f := pb.Function_FUNCTION_IS_NOT_DISTINCT_FROM
	value := &pb.Scalar{Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN}}}
	switch kind {
	case pg.BoolTestType_IS_TRUE, pg.BoolTestType_IS_NOT_TRUE:
		value.Value = &pb.Scalar_Boolean{Boolean: true}
	case pg.BoolTestType_IS_FALSE, pg.BoolTestType_IS_NOT_FALSE:
		value.Value = &pb.Scalar_Boolean{Boolean: false}
	case pg.BoolTestType_IS_UNKNOWN, pg.BoolTestType_IS_NOT_UNKNOWN:
		value.Value = &pb.Scalar_Null{Null: &pb.Null{}}
	default:
		return nil, fmt.Errorf("unknown Boolean test kind")
	}
	if kind == pg.BoolTestType_IS_NOT_TRUE || kind == pg.BoolTestType_IS_NOT_FALSE || kind == pg.BoolTestType_IS_NOT_UNKNOWN {
		f = pb.Function_FUNCTION_IS_DISTINCT_FROM
	}
	lit := &pb.Expression{Node: &pb.Expression_Literal{Literal: value}}
	return predicateCall(f, []*pb.Expression{arg, lit}), nil
}

// field resolves one primitive input field by its visible name, optionally qualified by the current range name.
func (b *filterBinding) field(node *pg.Node) (int32, pb.PrimitiveType, error) {
	field, direct := inputField(node, b.relation)
	name := field.GetString_()
	id, found := b.ids[name.GetSval()]
	kind := b.types[id]
	if !direct || !only(field, "string") || !only(name, "sval") || !found || kind == pb.PrimitiveType_PRIMITIVE_TYPE_UNSPECIFIED {
		return 0, 0, fmt.Errorf("predicate requires a primitive input column")
	}
	if b.grouped != nil && !b.grouped[id] {
		return 0, 0, fmt.Errorf("HAVING references an ungrouped input column")
	}
	return id, kind, nil
}

// leaf binds a Boolean field, scalar null test, or a Boolean, integer, date, time, bytea or binary string comparison.
// Both null-safe comparisons have the AST operator "="; their expression kinds determine their different NULL
// semantics. A literal takes its type from the column regardless of which operand comes first.
func (b *filterBinding) leaf(node *pg.Node, depth int) (*pb.Expression, error) {
	p := node.GetNullTest()
	a := node.GetAExpr()
	var column, literal *pg.Node
	var literalFirst bool
	var f pb.Function
	switch {
	case node.GetColumnRef() != nil:
		column = node
	case p != nil:
		column = p.Arg
		var err error
		if f, err = nullOperator(node); err != nil {
			return nil, err
		}
	case a != nil && only(node, "a_expr") && only(a, "kind", "name", "lexpr", "rexpr", "location") && len(a.Name) == 1:
		column, literal = a.Lexpr, a.Rexpr
		if a.Lexpr.GetAConst() != nil || a.Lexpr.GetTypeCast() != nil {
			column, literal = a.Rexpr, a.Lexpr
			literalFirst = true
		}
		op := a.Name[0]
		if !only(op, "string") || !only(op.GetString_(), "sval") {
			return nil, fmt.Errorf("invalid comparison operator")
		}
		symbol := op.GetString_().Sval
		if a.Kind != pg.A_Expr_Kind_AEXPR_OP && a.Kind != pg.A_Expr_Kind_AEXPR_DISTINCT && a.Kind != pg.A_Expr_Kind_AEXPR_NOT_DISTINCT {
			f, _ = rangeOperator(a.Kind, symbol)
			if f != 0 {
				break
			}
			switch {
			case symbol == "=" && a.Kind == pg.A_Expr_Kind_AEXPR_IN:
				f = pb.Function_FUNCTION_OR
			case symbol == "<>" && a.Kind == pg.A_Expr_Kind_AEXPR_IN:
				f = pb.Function_FUNCTION_AND
			default:
				return nil, fmt.Errorf("unsupported comparison kind")
			}
			break
		}
		var err error
		if f, err = comparisonOp(a.Kind, symbol); err != nil {
			return nil, err
		}
	default:
		return nil, fmt.Errorf("unsupported WHERE predicate")
	}
	if a != nil && (a.Lexpr.GetCollateClause() != nil || a.Rexpr.GetCollateClause() != nil) {
		if a.Kind != pg.A_Expr_Kind_AEXPR_OP && a.Kind != pg.A_Expr_Kind_AEXPR_DISTINCT && a.Kind != pg.A_Expr_Kind_AEXPR_NOT_DISTINCT {
			return nil, fmt.Errorf("unsupported collated predicate")
		}
		return textComparison(f, a.Lexpr, a.Rexpr, b.predicateField)
	}
	id, kind, err := b.field(column)
	if err != nil {
		return nil, err
	}
	col := fieldExpr(id)
	if node.GetColumnRef() != nil {
		if kind != pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN {
			return nil, fmt.Errorf("direct WHERE field must be Boolean")
		}
		return col, nil
	}
	args := []*pb.Expression{col}
	if a != nil {
		if f == pb.Function_FUNCTION_AND || f == pb.Function_FUNCTION_OR {
			list := a.Rexpr.GetList()
			membership := a.Kind == pg.A_Expr_Kind_AEXPR_IN
			if literalFirst || !only(a.Rexpr, "list") || !only(list, "items") || len(list.Items) == 0 || !membership && len(list.Items) != 2 {
				return nil, fmt.Errorf("invalid comparison operand list")
			}
			symmetric := a.Kind == pg.A_Expr_Kind_AEXPR_BETWEEN_SYM || a.Kind == pg.A_Expr_Kind_AEXPR_NOT_BETWEEN_SYM
			if n := len(list.Items); n > 1 {
				levels := 1
				if symmetric {
					n, levels = 6, 2 // Two range predicates and four comparisons below the outer connective.
				}
				if n > 32-b.nodes || depth+levels > 8 {
					return nil, fmt.Errorf("operand list exceeds adapter predicate limits")
				}
				b.nodes += n
			}
			args = make([]*pb.Expression, 0, len(list.Items))
			for _, bound := range list.Items {
				lit, err := b.comparisonOperand(bound, kind)
				if err != nil {
					return nil, err
				}
				if membership {
					op := pb.Function_FUNCTION_EQUAL
					if f == pb.Function_FUNCTION_AND {
						op = pb.Function_FUNCTION_NOT_EQUAL
					}
					lit = predicateCall(op, []*pb.Expression{col, lit})
				}
				args = append(args, lit)
			}
			if !membership {
				return rangePredicate(f, col, args[0], args[1], symmetric), nil
			}
			if len(args) == 1 {
				return args[0], nil
			}
			return predicateCall(f, args), nil
		}
		lit, err := b.comparisonOperand(literal, kind)
		if err != nil {
			return nil, err
		}
		args = append(args, lit)
		if literalFirst {
			args[0], args[1] = args[1], args[0]
		}
	}
	return predicateCall(f, args), nil
}

// comparisonOperand binds a literal or an input column of the exact comparison type, without implicit casts.
func (b *filterBinding) comparisonOperand(n *pg.Node, kind pb.PrimitiveType) (*pb.Expression, error) {
	if n.GetColumnRef() == nil {
		return comparisonLiteral(n, kind)
	}
	id, other, err := b.field(n)
	if err != nil {
		return nil, err
	}
	if kind != other || !comparisonKey(kind) {
		return nil, fmt.Errorf("column comparison requires matching Boolean, signed integer, temporal, UUID or bytea types")
	}
	return fieldExpr(id), nil
}

// rangeOperator recognizes only matching PostgreSQL range kinds and spellings.
func rangeOperator(kind pg.A_Expr_Kind, symbol string) (pb.Function, bool) {
	switch {
	case kind == pg.A_Expr_Kind_AEXPR_BETWEEN && symbol == "BETWEEN":
		return pb.Function_FUNCTION_AND, false
	case kind == pg.A_Expr_Kind_AEXPR_NOT_BETWEEN && symbol == "NOT BETWEEN":
		return pb.Function_FUNCTION_OR, false
	case kind == pg.A_Expr_Kind_AEXPR_BETWEEN_SYM && symbol == "BETWEEN SYMMETRIC":
		return pb.Function_FUNCTION_AND, true
	case kind == pg.A_Expr_Kind_AEXPR_NOT_BETWEEN_SYM && symbol == "NOT BETWEEN SYMMETRIC":
		return pb.Function_FUNCTION_OR, true
	}
	return 0, false
}

// rangePredicate builds both directed comparisons for a symmetric range without sorting or discarding NULL bounds.
func rangePredicate(f pb.Function, col, lo, hi *pb.Expression, symmetric bool) *pb.Expression {
	left, right, outer := pb.Function_FUNCTION_GREATER_EQUAL, pb.Function_FUNCTION_LESS_EQUAL, pb.Function_FUNCTION_OR
	if f == pb.Function_FUNCTION_OR {
		left, right, outer = pb.Function_FUNCTION_LESS, pb.Function_FUNCTION_GREATER, pb.Function_FUNCTION_AND
	}
	directed := func(a, b *pb.Expression) *pb.Expression {
		return predicateCall(f, []*pb.Expression{
			predicateCall(left, []*pb.Expression{col, a}), predicateCall(right, []*pb.Expression{col, b}),
		})
	}
	first := directed(lo, hi)
	if !symmetric {
		return first
	}
	return predicateCall(outer, []*pb.Expression{first, directed(hi, lo)})
}

// binaryInput unwraps only the explicitly schema-qualified built-in binary collation.
// The caller must verify that the enclosed expression binds to a string.
func binaryInput(column *pg.Node) (*pg.Node, error) {
	c := column.GetCollateClause()
	if !only(column, "collate_clause") || !only(c, "arg", "collname", "location") || len(c.Collname) != 2 {
		return nil, fmt.Errorf("expected explicit pg_catalog.C collation")
	}
	for i, want := range [...]string{"pg_catalog", "C"} {
		n := c.Collname[i]
		if !only(n, "string") || !only(n.GetString_(), "sval") || n.GetString_().Sval != want {
			return nil, fmt.Errorf("unsupported string collation")
		}
	}
	return c.Arg, nil
}

// predicateField binds a single-table predicate column, retaining the current grouping restrictions.
func (b *filterBinding) predicateField(n *pg.Node) (*pb.Expression, pb.PrimitiveType, error) {
	id, kind, err := b.field(n)
	if err != nil {
		return nil, 0, err
	}
	return fieldExpr(id), kind, nil
}

// predicateColumn resolves an input field in the caller's predicate namespace.
type predicateColumn func(*pg.Node) (*pb.Expression, pb.PrimitiveType, error)

// textComparison binds a comparison with an explicit binary collation on either operand and at least one
// input field. It checks every supplied collation and preserves operand order.
func textComparison(f pb.Function, left, right *pg.Node, resolve predicateColumn) (*pb.Expression, error) {
	args := make([]*pb.Expression, 2)
	for i, n := range [...]*pg.Node{left, right} {
		if n.GetCollateClause() != nil {
			input, err := binaryInput(n)
			if err != nil {
				return nil, err
			}
			n = input
		}
		if n.GetColumnRef() != nil {
			field, kind, err := resolve(n)
			if err != nil {
				return nil, err
			}
			if kind != pb.PrimitiveType_PRIMITIVE_TYPE_STRING {
				return nil, fmt.Errorf("binary collation requires a string field")
			}
			args[i] = field
			continue
		}
		lit, err := textLiteral(n)
		if err != nil {
			return nil, err
		}
		args[i] = lit
	}
	if args[0].GetColumn() == nil && args[1].GetColumn() == nil {
		return nil, fmt.Errorf("binary comparison requires an input field")
	}
	return predicateCall(f, args), nil
}

// textLiteral binds a string or NULL constant, optionally cast directly to unmodified text. It never stringifies a value.
func textLiteral(literal *pg.Node) (*pb.Expression, error) {
	if cast := literal.GetTypeCast(); cast != nil {
		if !only(literal, "type_cast") || !only(cast, "arg", "type_name", "location") ||
			literalCastType(cast.TypeName) != pb.PrimitiveType_PRIMITIVE_TYPE_STRING {
			return nil, fmt.Errorf("expected a text literal cast")
		}
		literal = cast.Arg
	}
	if !only(literal, "a_const") {
		return nil, fmt.Errorf("expected a string or NULL literal")
	}
	v := literal.GetAConst()
	value := &pb.Scalar{Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_STRING}}}
	switch {
	case only(v, "sval", "location") && only(v.GetSval(), "sval"):
		value.Value = &pb.Scalar_Text{Text: v.GetSval().Sval}
	case only(v, "isnull", "location") && v.GetIsnull():
		value.Value = &pb.Scalar_Null{Null: &pb.Null{}}
	default:
		return nil, fmt.Errorf("expected a string or NULL literal")
	}
	return &pb.Expression{Node: &pb.Expression_Literal{Literal: value}}, nil
}

// predicateCall assembles a typed predicate without reordering or evaluating its arguments.
func predicateCall(f pb.Function, args []*pb.Expression) *pb.Expression {
	return &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: f, Arguments: args}}}
}

// comparisonKey reports which uncollated column types the adapter binds in comparison predicates.
func comparisonKey(kind pb.PrimitiveType) bool {
	return distinctKey(kind)
}

// decimalInteger resolves a decimal integer carried in a PostgreSQL Float token without passing through float64.
// A negated token can fit INT32 even when its unsigned magnitude did not fit the parser's Integer node.
func decimalInteger(token string) (int64, pb.PrimitiveType, error) {
	n, err := strconv.ParseInt(token, 10, 64)
	if err != nil {
		return 0, 0, fmt.Errorf("expected a signed decimal integer")
	}
	if n >= math.MinInt32 && n <= math.MaxInt32 {
		return n, pb.PrimitiveType_PRIMITIVE_TYPE_INT32, nil
	}
	return n, pb.PrimitiveType_PRIMITIVE_TYPE_INT64, nil
}

// comparisonLiteral binds a supported scalar constant. An explicit cast must match the selected type and wrap one
// literal, not a column or expression. Quoted Boolean values require a Boolean cast and the spelling true or false.
// Timestamp instants require Z or a signed numeric offset.
func comparisonLiteral(node *pg.Node, kind pb.PrimitiveType) (*pb.Expression, error) {
	cast := node.GetTypeCast()
	if cast != nil {
		if kind == 0 || !only(node, "type_cast") || !only(cast, "arg", "type_name", "location") || literalCastType(cast.TypeName) != kind {
			return nil, fmt.Errorf("expected a matching supported literal cast")
		}
		node = cast.Arg
	}
	v := node.GetAConst()
	timestamp := kind == pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP || kind == pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ
	if !comparisonKey(kind) || !only(node, "a_const") {
		return nil, fmt.Errorf("unsupported literal or comparison type")
	}
	lit := &pb.Scalar{Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: kind}}}
	switch {
	case timestamp && only(v, "sval", "location") && only(v.GetSval(), "sval"):
		us, err := timestampMicros(v.GetSval().Sval, kind == pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ)
		if err != nil {
			return nil, err
		}
		lit.Value = &pb.Scalar_Temporal{Temporal: us}
	case kind == pb.PrimitiveType_PRIMITIVE_TYPE_UUID && only(v, "sval", "location") && only(v.GetSval(), "sval"):
		text := v.GetSval().Sval
		id, ok := uuidtext.ParseValue(text)
		if !ok {
			return nil, fmt.Errorf("expected a canonical lowercase UUID")
		}
		lit.Value = &pb.Scalar_Uuid{Uuid: id[:]}
	case kind == pb.PrimitiveType_PRIMITIVE_TYPE_DATE && only(v, "sval", "location") && only(v.GetSval(), "sval"):
		days, ok := civildate.Parse(v.GetSval().Sval)
		if !ok {
			return nil, fmt.Errorf("expected a four-digit ISO calendar date")
		}
		lit.Value = &pb.Scalar_Temporal{Temporal: days}
	case kind == pb.PrimitiveType_PRIMITIVE_TYPE_TIME && only(v, "sval", "location") && only(v.GetSval(), "sval"):
		text := v.GetSval().Sval
		layout := "15:04:05"
		if _, frac, ok := strings.Cut(text, "."); ok {
			if len(frac) == 0 || len(frac) > 6 {
				return nil, fmt.Errorf("TIME requires one through six digits after the decimal point")
			}
			layout += "." + strings.Repeat("0", len(frac))
		}
		t, err := time.Parse(layout, text)
		if err != nil || t.Format(layout) != text {
			return nil, fmt.Errorf("expected HH:MM:SS with at most six fractional digits")
		}
		us := int64((t.Hour()*60+t.Minute())*60+t.Second())*1000000 + int64(t.Nanosecond()/1000)
		lit.Value = &pb.Scalar_Temporal{Temporal: us}
	case kind == pb.PrimitiveType_PRIMITIVE_TYPE_BINARY && only(v, "sval", "location") && only(v.GetSval(), "sval"):
		digits, ok := strings.CutPrefix(v.GetSval().Sval, `\x`)
		if !ok {
			return nil, fmt.Errorf("expected a hex bytea literal")
		}
		raw, err := hex.DecodeString(digits)
		if err != nil {
			return nil, fmt.Errorf("invalid hex bytea literal: %w", err)
		}
		lit.Value = &pb.Scalar_Binary{Binary: raw}
	case kind == pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN && only(v, "boolval", "location") && only(v.GetBoolval(), "boolval"):
		lit.Value = &pb.Scalar_Boolean{Boolean: v.GetBoolval().Boolval}
	case kind == pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN && cast != nil && only(v, "sval", "location") && only(v.GetSval(), "sval"):
		text := v.GetSval().Sval
		if text != "true" && text != "false" {
			return nil, fmt.Errorf("quoted Boolean requires true or false")
		}
		lit.Value = &pb.Scalar_Boolean{Boolean: text == "true"}
	case (kind == pb.PrimitiveType_PRIMITIVE_TYPE_INT32 || kind == pb.PrimitiveType_PRIMITIVE_TYPE_INT64) && only(v, "ival", "location") && only(v.GetIval(), "ival"):
		lit.Value = &pb.Scalar_Integer{Integer: int64(v.GetIval().Ival)}
	case (kind == pb.PrimitiveType_PRIMITIVE_TYPE_INT32 || kind == pb.PrimitiveType_PRIMITIVE_TYPE_INT64) && only(v, "fval", "location") && only(v.GetFval(), "fval"):
		n, width, err := decimalInteger(v.GetFval().Fval)
		if err != nil {
			return nil, err
		}
		if kind == pb.PrimitiveType_PRIMITIVE_TYPE_INT32 && kind != width {
			return nil, fmt.Errorf("integer literal exceeds column width")
		}
		lit.Value = &pb.Scalar_Integer{Integer: n}
	case only(v, "isnull", "location") && v.GetIsnull():
		lit.Value = &pb.Scalar_Null{Null: &pb.Null{}}
	default:
		return nil, fmt.Errorf("unsupported comparison literal")
	}
	return &pb.Expression{Node: &pb.Expression_Literal{Literal: lit}}, nil
}

// timestampMicros accepts a civil timestamp with a space or T separator and an optional one-to-six digit fraction.
// Exactly 24:00:00 denotes the following local midnight. Instants require Z or a signed displacement up to 15:59:59.
// Colon-separated offset fields may have one or two digits; compact offsets with minutes end in two minute digits.
// Years fit 1..9999 both locally and in UTC.
func timestampMicros(text string, instant bool) (int64, error) {
	text, zoned := strings.CutSuffix(text, "Z")
	var offset int64
	const seconds = len("2006-01-02 15:04:05")
	if instant && !zoned && len(text) > seconds {
		if pos := strings.IndexAny(text[seconds:], "+-"); pos >= 0 {
			i := seconds + pos
			zone := text[i+1:]
			hour, rest, separated := strings.Cut(zone, ":")
			minute, second := "0", "0"
			if separated {
				minute = rest
				if m, s, ok := strings.Cut(rest, ":"); ok {
					minute, second = m, s
				}
			} else if len(zone) > 2 {
				hour, minute = zone[:len(zone)-2], zone[len(zone)-2:]
			}
			if len(hour) > 2 || len(minute) > 2 || len(second) > 2 {
				return 0, fmt.Errorf("invalid timestamp zone displacement")
			}
			h, eh := strconv.ParseUint(hour, 10, 8)
			m, em := strconv.ParseUint(minute, 10, 8)
			s, es := strconv.ParseUint(second, 10, 8)
			if eh != nil || em != nil || es != nil || h > 15 || m > 59 || s > 59 {
				return 0, fmt.Errorf("invalid timestamp zone displacement")
			}
			offset = int64((h*60+m)*60+s) * time.Second.Microseconds()
			if text[i] == '-' {
				offset = -offset
			}
			text, zoned = text[:i], true
		}
	}
	if zoned != instant {
		return 0, fmt.Errorf("timestamp literal zone does not match declared type")
	}
	layout := "2006-01-02 15:04:05"
	if len(text) > len("2006-01-02") && text[len("2006-01-02")] == 'T' {
		layout = "2006-01-02T15:04:05"
	}
	if _, frac, ok := strings.Cut(text, "."); ok {
		if len(frac) == 0 || len(frac) > 6 {
			return 0, fmt.Errorf("timestamp fraction must have one through six digits")
		}
		layout += "." + strings.Repeat("0", len(frac))
	}
	const clock = len("2006-01-02 ")
	nextDay := len(text) >= seconds && text[clock:seconds] == "24:00:00"
	if nextDay {
		text = text[:clock] + "00" + text[clock+2:]
	}
	t, err := time.Parse(layout, text)
	if err != nil || t.Year() < 1 || t.Format(layout) != text {
		return 0, fmt.Errorf("expected a four-digit year and exact microsecond timestamp")
	}
	if nextDay {
		t = t.AddDate(0, 0, 1)
		if t.Nanosecond() != 0 || t.Year() > 9999 {
			return 0, fmt.Errorf("end of day requires an exact supported local midnight")
		}
	}
	us := t.UnixMicro() - offset
	if !civildate.ValidMicros(us) {
		return 0, fmt.Errorf("timestamp displacement exceeds supported UTC range")
	}
	return us, nil
}

// literalCastType recognizes unmodified Boolean, integer, text, temporal, bytea and UUID types, optionally in pg_catalog.
// Unqualified names assume the same unshadowed fixture catalog as the adapter's aggregate names.
func literalCastType(t *pg.TypeName) pb.PrimitiveType {
	if !only(t, "names", "typemod", "location") || t.Typemod != -1 || len(t.Names) < 1 || len(t.Names) > 2 {
		return 0
	}
	for i, n := range t.Names {
		if !only(n, "string") || !only(n.GetString_(), "sval") {
			return 0
		}
		name := n.GetString_().Sval
		if i == len(t.Names)-1 {
			switch name {
			case "bool":
				return pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN
			case "int4":
				return pb.PrimitiveType_PRIMITIVE_TYPE_INT32
			case "int8":
				return pb.PrimitiveType_PRIMITIVE_TYPE_INT64
			case "text":
				return pb.PrimitiveType_PRIMITIVE_TYPE_STRING
			case "bytea":
				return pb.PrimitiveType_PRIMITIVE_TYPE_BINARY
			case "date":
				return pb.PrimitiveType_PRIMITIVE_TYPE_DATE
			case "time":
				return pb.PrimitiveType_PRIMITIVE_TYPE_TIME
			case "timestamp":
				return pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP
			case "timestamptz":
				return pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ
			case "uuid":
				return pb.PrimitiveType_PRIMITIVE_TYPE_UUID
			}
		} else if name != "pg_catalog" {
			return 0
		}
	}
	return 0
}

// orderBinding keeps sortable inputs (projected fields or grouping keys) separate from output labels.
type orderBinding struct {
	qualifier string
	inputs    map[string]*pb.Expression
	labels    map[string]*pb.Expression
	hidden    map[string]int32
}

// aggregateLabel records a sortable aggregate without resolving a conflicting label by projection order.
func (b orderBinding) aggregateLabel(p *pb.Projection, types map[int32]pb.PrimitiveType) {
	if prior, exists := b.labels[p.Label]; !exists {
		b.labels[p.Label] = p.Expression
	} else if !sameAggregateLabel(prior, p.Expression, types) {
		b.labels[p.Label] = nil
	}
}

// sameAggregateLabel accepts identical counts of rows or aggregates of a bound non-text field. Literal coercions
// and explicit text collations can disappear in the typed plan, so plan equality alone is insufficient for those.
func sameAggregateLabel(a, b *pb.Expression, types map[int32]pb.PrimitiveType) bool {
	if a.GetCall() == nil || !a.EqualVT(b) {
		return false
	}
	args := a.GetCall().GetArguments()
	if len(args) == 0 {
		return true
	}
	col := args[0].GetColumn()
	return col != nil && types[col.GetFieldId()] != pb.PrimitiveType_PRIMITIVE_TYPE_STRING
}

// input resolves a projected or grouping field, or a hidden field when this sort scope admits one.
func (b orderBinding) input(name string) *pb.Expression {
	if expr := b.inputs[name]; expr != nil {
		return expr
	}
	if id, ok := b.hidden[name]; ok {
		return fieldExpr(id)
	}
	return nil
}

// bindGroups records each resolved field ID once in first-mention order, resolving inputs before output labels,
// and checks projected nonaggregates.
func (b orderBinding) bindGroups(keys []*pg.Node, p *pb.QueryPlan, filter *filterBinding, decimals map[int32]*pb.DecimalType) error {
	groups := make(map[int32]bool, len(keys))
	for _, key := range keys {
		var id int32
		if pos, ok := projectionPosition(key, len(p.Select)); ok {
			id = p.Select[pos].Expression.GetColumn().GetFieldId()
		} else if field, direct := inputField(key, b.qualifier); direct && only(field, "string") && only(field.GetString_(), "sval") {
			name := field.GetString_().GetSval()
			var found bool
			id, found = filter.ids[name]
			if !found && len(key.GetColumnRef().Fields) == 1 {
				id = b.labels[name].GetColumn().GetFieldId()
			}
		}
		if !distinctKey(filter.types[id]) && decimals[id] == nil {
			return fmt.Errorf("unsupported GROUP BY input type")
		}
		if groups[id] {
			continue
		}
		groups[id] = true
		p.GroupBy = append(p.GroupBy, fieldExpr(id))
	}
	for _, target := range p.Select {
		col := target.Expression.GetColumn()
		if call := target.Expression.GetCall(); fieldNullTest(call) {
			col = call.Arguments[0].GetColumn()
		}
		if col != nil && !groups[col.GetFieldId()] {
			return fmt.Errorf("projected field is not grouped")
		}
	}
	for name, id := range filter.ids {
		if groups[id] {
			b.inputs[name] = fieldExpr(id)
		}
	}
	filter.grouped = groups
	return nil
}

// target resolves positions after star expansion or names of sortable fields. An unqualified name consults
// the input only when no output label matches, not when the matching label is ambiguous. A COLLATE expression
// instead resolves only an input field admitted in this scope, never an output label or ordinal.
func (b orderBinding) target(node *pg.Node, targets []*pb.Projection) (*pb.Expression, error) {
	if node.GetCollateClause() != nil {
		input, err := binaryInput(node)
		if err != nil {
			return nil, err
		}
		field, ok := inputField(input, b.qualifier)
		name := field.GetString_()
		expr := b.input(name.GetSval())
		if ok && only(field, "string") && only(name, "sval") && expr != nil {
			return expr, nil
		}
		return nil, fmt.Errorf("collated ORDER BY requires a sortable input field")
	}
	if col := node.GetColumnRef(); col != nil {
		field, ok := inputField(node, b.qualifier)
		name := field.GetString_()
		expr, labeled := b.labels[name.GetSval()]
		if len(col.Fields) == 2 || !labeled {
			expr = b.input(name.GetSval())
		}
		if ok && only(field, "string") && only(name, "sval") && expr != nil {
			return expr, nil
		}
		return nil, fmt.Errorf("ORDER BY requires a sortable input, grouping key or unambiguous output label")
	}
	if pos, ok := projectionPosition(node, len(targets)); ok {
		return targets[pos].Expression, nil
	}
	return nil, fmt.Errorf("expected ORDER BY projection ordinal")
}

// projectionPosition resolves a one-based integer literal against the select list, never against a field ID.
func projectionPosition(node *pg.Node, count int) (int, bool) {
	literal := node.GetAConst()
	n := int(literal.GetIval().GetIval())
	if !only(node, "a_const") || !only(literal, "ival", "location") || !only(literal.GetIval(), "ival") || n < 1 || n > count {
		return 0, false
	}
	return n - 1, true
}

// boundOrder preserves PostgreSQL's NULL placement for sortable fields, comparisons and aggregate outputs. Decimal is true
// only for a direct decimal field or a decimal aggregate result in a projection that admits coefficient ordering.
func boundOrder(node *pg.Node, expr *pb.Expression, types map[int32]pb.PrimitiveType, decimal bool) (*pb.Ordering, error) {
	s := node.GetSortBy()
	if !only(node, "sort_by") || !only(s, "node", "sortby_dir", "sortby_nulls", "location") {
		return nil, fmt.Errorf("unsupported ORDER BY shape")
	}
	kind := types[expr.GetColumn().GetFieldId()]
	call := expr.GetCall()
	if fieldNullTest(call) || aggregateNullTest(call) || pageComparison(call.GetFunction()) {
		kind = pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN
	} else if sortableInteger(call) {
		kind = pb.PrimitiveType_PRIMITIVE_TYPE_INT32
		for _, arg := range call.Arguments {
			k := arg.GetLiteral().GetType().GetPrimitive()
			if col := arg.GetColumn(); col != nil {
				k = types[col.GetFieldId()]
			}
			if k == pb.PrimitiveType_PRIMITIVE_TYPE_INT64 {
				kind = k
				break
			}
		}
	} else if call != nil {
		kind = aggregateKind(call, types)
	}
	if s.Node.GetCollateClause() != nil {
		if kind != pb.PrimitiveType_PRIMITIVE_TYPE_STRING {
			return nil, fmt.Errorf("collated order key must be text")
		}
	} else if !decimal && !distinctKey(kind) && !(call != nil && kind == pb.PrimitiveType_PRIMITIVE_TYPE_STRING) {
		// The only admitted text aggregate is an extremum over an explicitly C-collated input.
		return nil, fmt.Errorf("ordering requires a Boolean, signed integer, temporal, UUID, bytea or explicitly binary text column")
	}
	return sortDirection(s, expr)
}

// sortDirection binds an already validated sort key with PostgreSQL's direction-dependent default NULL placement.
func sortDirection(s *pg.SortBy, expr *pb.Expression) (*pb.Ordering, error) {
	o := &pb.Ordering{Expression: expr, Direction: pb.Direction_DIRECTION_ASCENDING, Nulls: pb.NullOrder_NULL_ORDER_LAST}
	switch s.SortbyDir {
	case pg.SortByDir_SORTBY_DEFAULT, pg.SortByDir_SORTBY_ASC:
	case pg.SortByDir_SORTBY_DESC:
		o.Direction, o.Nulls = pb.Direction_DIRECTION_DESCENDING, pb.NullOrder_NULL_ORDER_FIRST
	default:
		return nil, fmt.Errorf("unsupported ORDER BY direction")
	}
	switch s.SortbyNulls {
	case pg.SortByNulls_SORTBY_NULLS_DEFAULT:
	case pg.SortByNulls_SORTBY_NULLS_FIRST:
		o.Nulls = pb.NullOrder_NULL_ORDER_FIRST
	case pg.SortByNulls_SORTBY_NULLS_LAST:
		o.Nulls = pb.NullOrder_NULL_ORDER_LAST
	default:
		return nil, fmt.Errorf("unsupported ORDER BY null placement")
	}
	return o, nil
}
