// Package decimalsum recognizes WHERE predicates that bound a decimal field's contribution to SUM.
package decimalsum

import (
	"github.com/element-of-surprise/iceflow/internal/decimaltext"
	pb "github.com/element-of-surprise/iceflow/proto"
)

// ExcludesAll reports whether a validated predicate cannot be true under SQL's three-valued logic. It recognizes
// Boolean literals, null tests on literals, non-nullable predicates or ordinary comparisons to NULL, ordinary equality
// and inequality against a Boolean literal, ordinary comparisons to literal NULL, null-safe comparisons of Boolean
// literals or of a literal NULL with an operand of known nullness, Boolean truth tests and AND, OR and NOT. Under a null test,
// NOT preserves its operand's nullness. AND and OR are non-NULL when every operand is known non-NULL or a
// literal FALSE (AND) or TRUE (OR) determines the result regardless of the other operands. In an aggregate
// predicate COUNT is non-NULL even for an empty input group; no other aggregate gets that assumption.
// For a truth test, ruling out equality to TRUE or FALSE does not establish that the operand is non-NULL. The proof visits
// at most 64 expression nodes; unexamined or unrecognized terms can be either true or false.
func ExcludesAll(filter *pb.Expression) bool {
	left := 64
	return excludesTruth(filter, true, &left)
}

// AtMostOneBoolean reports whether a validated Boolean expression cannot yield both FALSE and TRUE across rows.
// NULL may still occur. The two exclusion checks share one 64-node budget; an inconclusive proof returns false.
func AtMostOneBoolean(e *pb.Expression) bool {
	left := 64
	return excludesTruth(e, true, &left) || excludesTruth(e, false, &left)
}

// AlwaysUnknown reports whether a validated Boolean expression can return neither TRUE nor FALSE.
// Both exclusions must succeed within a shared 64-node budget. Failure to prove either leaves the result unknown.
func AlwaysUnknown(e *pb.Expression) bool {
	left := 64
	return excludesTruth(e, true, &left) && excludesTruth(e, false, &left)
}

// NeverNull reports whether a successful evaluation must produce a non-NULL value. It uses the same nullness rules
// as filter proofs and inspects at most 64 expression nodes. It does not imply that the value is constant.
func NeverNull(e *pb.Expression) bool {
	left := 63
	isNull, known := nodeNullness(e, &left)
	return known && !isNull
}

// KeepsAll recognizes an absent filter or a predicate proven true from Boolean literals, comparisons to those literals,
// null tests and null-safe comparisons composed with AND, OR and NOT. It visits at most 64 nodes; UNKNOWN is not TRUE.
func KeepsAll(filter *pb.Expression) bool {
	left := 64
	return filter == nil || provesTruth(filter, true, &left)
}

// provesTruth requires the requested value, not merely the absence of its opposite. Siblings share one node budget.
func provesTruth(e *pb.Expression, truth bool, left *int) bool {
	if *left == 0 {
		return false
	}
	*left--
	return provesNode(e, truth, left)
}

// provesNode checks an already charged node for an exact Boolean value. UNKNOWN proves neither value.
func provesNode(e *pb.Expression, truth bool, left *int) bool {
	c := e.GetCall()
	if c.GetDistinct() {
		return false
	}
	switch c.GetFunction() {
	case pb.Function_FUNCTION_EQUAL, pb.Function_FUNCTION_NOT_EQUAL:
		if len(c.Arguments) != 2 || *left < 2 {
			return false
		}
		*left -= 2
		wantEqual := truth == (c.Function == pb.Function_FUNCTION_EQUAL)
		for i, arg := range c.Arguments {
			if literal, ok := boolValue(arg); ok {
				return provesNode(c.Arguments[1-i], literal == wantEqual, left)
			}
		}
		return false
	case pb.Function_FUNCTION_NOT:
		return len(c.Arguments) == 1 && provesTruth(c.Arguments[0], !truth, left)
	case pb.Function_FUNCTION_AND, pb.Function_FUNCTION_OR:
		if len(c.Arguments) < 2 {
			return false
		}
		oneSuffices := (c.Function == pb.Function_FUNCTION_OR) == truth
		for _, arg := range c.Arguments {
			if *left == 0 {
				return false
			}
			if provesTruth(arg, truth, left) == oneSuffices {
				return oneSuffices
			}
		}
		return !oneSuffices
	case pb.Function_FUNCTION_IS_NULL, pb.Function_FUNCTION_IS_NOT_NULL,
		pb.Function_FUNCTION_IS_DISTINCT_FROM, pb.Function_FUNCTION_IS_NOT_DISTINCT_FROM:
		return excludesNode(e, !truth, left)
	}
	v, ok := boolValue(e)
	return ok && v == truth
}

// excludesTruth proves that a predicate cannot have the requested truth value. UNKNOWN satisfies neither request.
func excludesTruth(e *pb.Expression, truth bool, left *int) bool {
	if *left == 0 {
		return false
	}
	*left--
	return excludesNode(e, truth, left)
}

// excludesNode checks an already charged node. Inspecting either child must still spend its own node budget.
func excludesNode(e *pb.Expression, truth bool, left *int) bool {
	if lit := e.GetLiteral(); lit.GetType().GetPrimitive() == pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN {
		b, ok := lit.Value.(*pb.Scalar_Boolean)
		return lit.GetNull() != nil || ok && b.Boolean != truth
	}
	c := e.GetCall()
	if c == nil || c.Distinct {
		return false
	}
	switch c.Function {
	case pb.Function_FUNCTION_IS_NOT_DISTINCT_FROM, pb.Function_FUNCTION_IS_DISTINCT_FROM:
		if len(c.Arguments) != 2 || *left < 2 {
			return false
		}
		*left -= 2
		a, b := c.Arguments[0], c.Arguments[1]
		x, y := a.GetLiteral(), b.GetLiteral()
		wantEqual := truth == (c.Function == pb.Function_FUNCTION_IS_NOT_DISTINCT_FROM)
		if x.GetNull() != nil || y.GetNull() != nil {
			operand := a
			if x.GetNull() != nil {
				operand = b
			}
			isNull, known := nodeNullness(operand, left)
			return known && isNull != wantEqual
		}
		u, aBool := boolValue(a)
		v, bBool := boolValue(b)
		if aBool && bBool {
			return (u == v) != wantEqual
		}
		if !aBool && !bBool {
			return false
		}
		operand, literal := a, v
		if aBool {
			operand, literal = b, u
		}
		if wantEqual {
			return excludesNode(operand, literal, left)
		}
		// Inequality also accepts UNKNOWN. Only proof of the exact literal rules it out.
		return provesNode(operand, literal, left)
	case pb.Function_FUNCTION_IS_NULL, pb.Function_FUNCTION_IS_NOT_NULL:
		if len(c.Arguments) != 1 || *left == 0 {
			return false
		}
		*left--
		isNull, known := nodeNullness(c.Arguments[0], left)
		return known && (isNull == (c.Function == pb.Function_FUNCTION_IS_NULL)) != truth
	case pb.Function_FUNCTION_NOT:
		return len(c.Arguments) == 1 && excludesTruth(c.Arguments[0], !truth, left)
	case pb.Function_FUNCTION_AND, pb.Function_FUNCTION_OR:
		if len(c.Arguments) < 2 {
			return false
		}
		// To rule out AND being true (or OR being false), one operand suffices. Otherwise all must agree.
		oneSuffices := (c.Function == pb.Function_FUNCTION_AND) == truth
		for _, arg := range c.Arguments {
			if *left == 0 {
				return false
			}
			if excludesTruth(arg, truth, left) == oneSuffices {
				return oneSuffices
			}
		}
		return !oneSuffices
	case pb.Function_FUNCTION_EQUAL, pb.Function_FUNCTION_NOT_EQUAL, pb.Function_FUNCTION_LESS,
		pb.Function_FUNCTION_LESS_EQUAL, pb.Function_FUNCTION_GREATER, pb.Function_FUNCTION_GREATER_EQUAL:
		if len(c.Arguments) == 2 {
			both := *left >= 2
			if isNull, _ := comparisonNullness(c.Arguments, left); isNull {
				return true
			}
			if both && (c.Function == pb.Function_FUNCTION_EQUAL || c.Function == pb.Function_FUNCTION_NOT_EQUAL) {
				wantEqual := (c.Function == pb.Function_FUNCTION_EQUAL) == truth
				for i, arg := range c.Arguments {
					if v, ok := boolValue(arg); ok {
						// Unlike a null-safe comparison, UNKNOWN can satisfy neither ordinary comparison result.
						return excludesNode(c.Arguments[1-i], v == wantEqual, left)
					}
				}
			}
		}
	}
	return false
}

// nodeNullness checks an already charged operand of a null test or a null-safe comparison to NULL.
func nodeNullness(arg *pb.Expression, left *int) (isNull, known bool) {
	for neg := arg.GetCall(); neg.GetFunction() == pb.Function_FUNCTION_NOT; neg = arg.GetCall() {
		if neg.Distinct || len(neg.Arguments) != 1 || *left == 0 {
			return false, false
		}
		*left--
		arg = neg.Arguments[0]
	}
	if lit := arg.GetLiteral(); lit.GetValue() != nil {
		return lit.GetNull() != nil, true
	}
	c := arg.GetCall()
	if c.GetFunction() == pb.Function_FUNCTION_COUNT {
		return false, len(c.Arguments) == 1 || len(c.Arguments) == 0 && !c.Distinct
	}
	if !c.GetDistinct() {
		switch c.GetFunction() {
		case pb.Function_FUNCTION_IS_NULL, pb.Function_FUNCTION_IS_NOT_NULL:
			return false, len(c.Arguments) == 1
		case pb.Function_FUNCTION_IS_DISTINCT_FROM, pb.Function_FUNCTION_IS_NOT_DISTINCT_FROM:
			return false, len(c.Arguments) == 2
		case pb.Function_FUNCTION_AND, pb.Function_FUNCTION_OR:
			if len(c.Arguments) < 2 {
				return false, false
			}
			allPresent := true
			for _, operand := range c.Arguments {
				if *left == 0 {
					return false, false
				}
				*left--
				if v, ok := boolValue(operand); ok && v == (c.Function == pb.Function_FUNCTION_OR) {
					return false, true
				}
				if allPresent {
					isNull, known := nodeNullness(operand, left)
					allPresent = known && !isNull
				}
			}
			return false, allPresent
		case pb.Function_FUNCTION_EQUAL, pb.Function_FUNCTION_NOT_EQUAL, pb.Function_FUNCTION_LESS,
			pb.Function_FUNCTION_LESS_EQUAL, pb.Function_FUNCTION_GREATER, pb.Function_FUNCTION_GREATER_EQUAL:
			if len(c.Arguments) == 2 {
				return comparisonNullness(c.Arguments, left)
			}
		}
	}
	return false, false
}

// comparisonNullness charges the operands of an ordinary binary comparison. Either literal NULL makes the result NULL;
// proving it non-NULL requires both literals to be present. Uninspected operands cannot establish either result.
func comparisonNullness(args []*pb.Expression, left *int) (isNull, known bool) {
	allPresent := true
	for _, arg := range args {
		if *left == 0 {
			return false, false
		}
		*left--
		lit := arg.GetLiteral()
		if lit.GetNull() != nil {
			return true, true
		}
		allPresent = allPresent && lit.GetValue() != nil
	}
	return false, allPresent
}

// boolValue reports a present Boolean literal; typed NULL is not false.
func boolValue(e *pb.Expression) (bool, bool) {
	lit := e.GetLiteral()
	v, ok := lit.GetValue().(*pb.Scalar_Boolean)
	if !ok || lit.GetType().GetPrimitive() != pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN {
		return false, false
	}
	return v.Boolean, true
}

// Bound borrows a direct column and its fixed value from the predicate. Its zero value proves nothing.
type Bound struct {
	// Column is the field reference the caller must resolve and match in the aggregate's input scope.
	Column *pb.ColumnReference
	value  *pb.Scalar
}

// Where borrows fixed-field bounds from the predicate's required conjuncts, including a direct test at the root.
// It visits at most 64 nodes, never descending through OR or NOT. The caller owns the returned slice and must
// still validate and emit the complete predicate, including exact logical type matching.
func Where(filter *pb.Expression) []Bound {
	var bounds []Bound
	left := 64
	var visit func(*pb.Expression)
	visit = func(e *pb.Expression) {
		left--
		if c := e.GetCall(); c != nil && c.Function == pb.Function_FUNCTION_AND && !c.Distinct && len(c.Arguments) >= 2 {
			for _, arg := range c.Arguments {
				if left == 0 {
					break
				}
				visit(arg)
			}
		} else if b := fixed(e, &left); b.Column != nil {
			bounds = append(bounds, b)
		}
	}
	visit(filter)
	return bounds
}

// fixed recognizes a direct null test or equality to a typed decimal literal in either operand order. The caller has
// charged the expression itself; fixed charges the operands before consulting their values.
func fixed(filter *pb.Expression, left *int) Bound {
	c := filter.GetCall()
	if c == nil || c.Distinct {
		return Bound{}
	}
	switch c.Function {
	case pb.Function_FUNCTION_IS_NULL:
		if len(c.Arguments) == 1 && *left >= 1 {
			*left--
			return Bound{Column: c.Arguments[0].GetColumn()}
		}
	case pb.Function_FUNCTION_EQUAL, pb.Function_FUNCTION_IS_NOT_DISTINCT_FROM:
		if len(c.Arguments) == 2 && *left >= 2 {
			*left -= 2
			for i, arg := range c.Arguments {
				lit := c.Arguments[1-i].GetLiteral()
				if col := arg.GetColumn(); col != nil && lit.GetType().GetDecimal() != nil {
					return Bound{Column: col, value: lit}
				}
			}
		}
	}
	return Bound{}
}

// Fits reports whether the selected field's sum fits precision 38 at the validated row bound. A NULL
// contributes nothing and DISTINCT contributes at most one copy; ordinary sums can repeat the coefficient.
func (b Bound) Fits(distinct bool, rows int) bool {
	return b.Column != nil && rows >= 0 && (b.value == nil || b.value.GetNull() != nil || distinct ||
		decimaltext.RepeatedFits(b.value.GetDecimal(), rows))
}
