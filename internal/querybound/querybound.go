// Package querybound derives upper bounds on the output row count of validated query plans.
package querybound

import (
	"math"
	"math/bits"

	"github.com/element-of-surprise/iceflow/internal/decimalsum"
	pb "github.com/element-of-surprise/iceflow/proto"
)

// Rows bounds successful output, not input work. It borrows a depth-bounded plan and returns false when its
// output has no known bound. An impossible HAVING removes even a global group; only a global group can survive
// an impossible WHERE. Before OFFSET and LIMIT, a source-free projection or a global group produces at most
// one row. GROUP BY keys and DISTINCT projections consisting of literals and predicates bound output by their possible
// tuples, even when a grouping key is not projected.
// Derived sources, bounded join inputs and joins with provably no matches
// can also bound non-global output. No input cardinality is inferred from a table name.
func Rows(plan *pb.QueryPlan) (uint64, bool) {
	if plan == nil {
		return 0, false
	}
	global := globalGroup(plan)
	if decimalsum.ExcludesAll(plan.GetHaving()) || !global && decimalsum.ExcludesAll(plan.GetFilter()) {
		return 0, true
	}
	var bound uint64
	known := global || plan.From == nil
	if known {
		bound = 1
	} else if plan.Distinct {
		bound, known = tupleRows(len(plan.Select), func(i int) *pb.Expression { return plan.Select[i].GetExpression() })
	}
	if len(plan.GroupBy) != 0 {
		if n, ok := tupleRows(len(plan.GroupBy), func(i int) *pb.Expression { return plan.GroupBy[i] }); ok && (!known || n < bound) {
			bound, known = n, true
		}
	}
	if !global && plan.From != nil {
		if n, ok := sourceRows(plan.From); ok && (!known || n < bound) {
			bound, known = n, true
		}
	}
	if known {
		bound -= min(bound, plan.Offset)
		if plan.Limit != nil {
			bound = min(bound, *plan.Limit)
		}
		return bound, true
	}
	return plan.GetLimit(), plan.Limit != nil
}

// tupleRows bounds the number of distinct nonempty key tuples by the product of their component domain sizes.
// A nullable predicate with at most one non-NULL truth value contributes at most two keys, including NULL.
// Boolean negation preserves its operand's domain size. Correlated components may overestimate
// the count. Unknown domains and overflow yield no tuple bound.
func tupleRows(count int, key func(int) *pb.Expression) (uint64, bool) {
	product := uint64(1)
	for i := range count {
		e := key(i)
		base := beforeNot(e)
		if _, known := constantNullness(base); known {
			continue
		}
		n := predicateDomain(base, base != e)
		if n == 0 {
			return 0, false
		}
		if n == 3 && decimalsum.AtMostOneBoolean(base) {
			n = 2
		}
		hi, lo := bits.Mul64(product, n)
		if hi != 0 {
			return 0, false
		}
		product = lo
	}
	return product, count != 0
}

// constantNullness recognizes single-valued literals and predicates and reports whether that value is NULL.
// A null test over a single-valued or provably non-NULL input is itself single-valued and non-NULL.
// An AND or OR that excludes both truth values is NULL; excluding TRUE alone proves FALSE only if NULL is impossible.
// The first return is meaningful only when known.
func constantNullness(e *pb.Expression) (isNull, known bool) {
	if lit := e.GetLiteral(); lit != nil {
		return lit.GetNull() != nil, true
	}
	c := e.GetCall()
	if c.GetFunction() == pb.Function_FUNCTION_AND || c.GetFunction() == pb.Function_FUNCTION_OR {
		if decimalsum.AlwaysUnknown(e) {
			return true, true
		}
		return false, decimalsum.KeepsAll(e) || decimalsum.ExcludesAll(e) && decimalsum.NeverNull(e)
	}
	if len(c.GetArguments()) == 1 && (c.Function == pb.Function_FUNCTION_IS_NULL || c.Function == pb.Function_FUNCTION_IS_NOT_NULL) {
		arg := beforeNot(c.Arguments[0])
		if decimalsum.NeverNull(arg) {
			return false, true
		}
		_, known := constantNullness(arg)
		return false, known
	}
	if len(c.GetArguments()) != 2 {
		return false, false
	}
	a, b := c.Arguments[0].GetLiteral(), c.Arguments[1].GetLiteral()
	switch c.GetFunction() {
	case pb.Function_FUNCTION_EQUAL, pb.Function_FUNCTION_NOT_EQUAL, pb.Function_FUNCTION_LESS,
		pb.Function_FUNCTION_LESS_EQUAL, pb.Function_FUNCTION_GREATER, pb.Function_FUNCTION_GREATER_EQUAL:
		if a.GetNull() != nil || b.GetNull() != nil {
			return true, true
		}
	case pb.Function_FUNCTION_IS_DISTINCT_FROM, pb.Function_FUNCTION_IS_NOT_DISTINCT_FROM:
		// NULL operands do not propagate through null-safe comparisons.
	default:
		return false, false
	}
	return false, a != nil && b != nil
}

// predicateDomain bounds the Boolean domain including UNKNOWN, or returns zero if the result type is unknown.
// base is the expression after stripping unary NOT; a stripped NOT establishes the Boolean type even for a field.
// Successful ordinary comparisons have at most two values when both operands are provably non-NULL. AND and OR
// also have at most two values when the bounded nullness proof rules out UNKNOWN.
func predicateDomain(base *pb.Expression, negated bool) uint64 {
	switch base.GetCall().GetFunction() {
	case pb.Function_FUNCTION_IS_NULL, pb.Function_FUNCTION_IS_NOT_NULL,
		pb.Function_FUNCTION_IS_DISTINCT_FROM, pb.Function_FUNCTION_IS_NOT_DISTINCT_FROM:
		return 2
	case pb.Function_FUNCTION_EQUAL, pb.Function_FUNCTION_NOT_EQUAL, pb.Function_FUNCTION_LESS,
		pb.Function_FUNCTION_LESS_EQUAL, pb.Function_FUNCTION_GREATER, pb.Function_FUNCTION_GREATER_EQUAL:
		args := base.GetCall().Arguments
		if len(args) == 2 && decimalsum.NeverNull(args[0]) && decimalsum.NeverNull(args[1]) {
			return 2
		}
		return 3
	case pb.Function_FUNCTION_NOT:
		return 3
	case pb.Function_FUNCTION_AND, pb.Function_FUNCTION_OR:
		if decimalsum.NeverNull(base) {
			return 2
		}
		return 3
	}
	if negated {
		return 3
	}
	return 0
}

// beforeNot strips unary Boolean negations from a depth-bounded expression. NOT preserves nullability and
// the number of possible values, but need not preserve the value itself.
func beforeNot(e *pb.Expression) *pb.Expression {
	for c := e.GetCall(); c.GetFunction() == pb.Function_FUNCTION_NOT && len(c.Arguments) == 1; c = e.GetCall() {
		e = c.Arguments[0]
	}
	return e
}

// sourceRows bounds an unmatched join by the sides it preserves, including when an empty input rules out all
// matches. With possible matches and two positive input bounds it uses the maximum pair count, also allowing
// all rows on both sides to be unmatched for FULL unless the predicate is proven true for every pair.
// An unrepresentable upper bound is unknown.
func sourceRows(r *pb.Relation) (uint64, bool) {
	if sub := r.GetDerived().GetQuery(); sub != nil {
		return Rows(sub)
	}
	j := r.GetJoin()
	if j == nil {
		return 0, false
	}
	left, lk := sourceRows(j.Left)
	right, rk := sourceRows(j.Right)
	if !(lk && left == 0 || rk && right == 0) && !decimalsum.ExcludesAll(j.Predicate) {
		if !lk || !rk {
			return 0, false
		}
		hi, pairs := bits.Mul64(left, right)
		if hi != 0 {
			return 0, false
		}
		switch j.Kind {
		case pb.JoinKind_JOIN_KIND_INNER, pb.JoinKind_JOIN_KIND_CROSS, pb.JoinKind_JOIN_KIND_LEFT, pb.JoinKind_JOIN_KIND_RIGHT:
			return pairs, true
		case pb.JoinKind_JOIN_KIND_FULL:
			// With positive bounds the product covers either side surviving alone. Only a singleton
			// bound lets the unmatched sum exceed the product, and ON TRUE cannot leave both sides unmatched.
			if (left == 1 || right == 1) && j.Predicate != nil && decimalsum.KeepsAll(j.Predicate) {
				return pairs, true
			}
			// With at least one match, each unmatched row can be paired with a matched row on the
			// opposite side to charge it to a distinct unused pair. With no matches both sides survive.
			if left <= math.MaxUint64-right {
				return max(pairs, left+right), true
			}
		}
		return 0, false
	}
	switch j.Kind {
	case pb.JoinKind_JOIN_KIND_INNER, pb.JoinKind_JOIN_KIND_CROSS:
		return 0, true
	case pb.JoinKind_JOIN_KIND_LEFT:
		return left, lk
	case pb.JoinKind_JOIN_KIND_RIGHT:
		return right, rk
	case pb.JoinKind_JOIN_KIND_FULL:
		if lk && rk && left <= math.MaxUint64-right {
			return left + right, true
		}
	}
	return 0, false
}

// globalGroup reports whether the plan groups its entire input, including when only its ordering contains an aggregate.
func globalGroup(plan *pb.QueryPlan) bool {
	if len(plan.GroupBy) != 0 {
		return false
	}
	if plan.Having != nil {
		return true
	}
	for _, p := range plan.Select {
		if containsAggregate(p.GetExpression()) {
			return true
		}
	}
	for _, o := range plan.OrderBy {
		if containsAggregate(o.GetExpression()) {
			return true
		}
	}
	return false
}

// containsAggregate identifies aggregate calls anywhere within a frozen scalar expression.
func containsAggregate(expr *pb.Expression) bool {
	c := expr.GetCall()
	switch c.GetFunction() {
	case pb.Function_FUNCTION_COUNT, pb.Function_FUNCTION_MIN, pb.Function_FUNCTION_MAX,
		pb.Function_FUNCTION_SUM, pb.Function_FUNCTION_AVERAGE:
		return true
	}
	for _, arg := range c.GetArguments() {
		if containsAggregate(arg) {
			return true
		}
	}
	return false
}
