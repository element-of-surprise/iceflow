package querybound

import (
	"github.com/element-of-surprise/iceflow/internal/decimalsum"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// CellChecks verifies successive batches of one query result. A single caller owns it and checks each page once,
// in delivery order. It retains neither the plan nor a batch. The zero value applies no constraints.
type CellChecks struct {
	columns       []cellCheck
	remaining     uint64
	boundedCount  bool
	nonemptyGroup bool
}

// cellCheck identifies a direct call by its column position, independent of its display label.
type cellCheck struct {
	column   int
	fn       pb.Function
	count    countRule
	onlyNull bool
}

// countRule records what a validated COUNT argument contributes without retaining the expression.
type countRule uint8

const (
	countUnknown countRule = iota
	countEveryRow
	countNoRows
	countOneIfNonempty
	countAtMostOne
	countDistinctTotal
	countDistinctNullableBool
)

// classifyCount recognizes stars, literals and Boolean predicates. NOT preserves nullness and constant multiplicity.
func classifyCount(call *pb.Call) countRule {
	args := call.GetArguments()
	if len(args) == 0 {
		return countEveryRow
	}
	if len(args) == 1 {
		arg := beforeNot(args[0])
		if isNull, known := constantNullness(arg); known {
			switch {
			case isNull:
				return countNoRows
			case call.Distinct:
				return countOneIfNonempty
			default:
				return countEveryRow
			}
		}
		switch predicateDomain(arg, arg != args[0]) {
		case 2:
			if call.Distinct {
				return countDistinctTotal
			}
			return countEveryRow
		case 3:
			if call.Distinct {
				if decimalsum.AtMostOneBoolean(arg) {
					return countAtMostOne
				}
				return countDistinctNullableBool
			}
		}
	}
	return countUnknown
}

// ProjectedCells collects direct counts and predicates of known nullness, including comparisons to a literal NULL,
// total AND and OR expressions and their negations. For COUNT it bounds input before grouping, not the limited output.
// Without FROM, a filter that [decimalsum.KeepsAll] recognizes preserves the implicit input row.
// A direct COUNT(*) reports its group's size.
// A nested COUNT does not constrain its parent expression. Each result needs its own checks.
func ProjectedCells(plan *pb.QueryPlan) *CellChecks {
	checks := &CellChecks{nonemptyGroup: len(plan.GetGroupBy()) != 0 || plan.GetFrom() == nil && decimalsum.KeepsAll(plan.GetFilter())}
	hasCount := false
	for i, p := range plan.GetSelect() {
		expr := p.GetExpression()
		base := beforeNot(expr)
		call := base.GetCall()
		fn := call.GetFunction()
		check := cellCheck{column: i, fn: fn}
		if fn == pb.Function_FUNCTION_COUNT {
			if expr != base {
				continue
			}
			hasCount = true
			check.count = classifyCount(call)
		} else {
			switch predicateDomain(base, expr != base) {
			case 0:
				continue
			case 3:
				isNull, known := constantNullness(base)
				if !known {
					continue
				}
				check.onlyNull = isNull
			}
		}
		checks.columns = append(checks.columns, check)
	}
	if hasCount {
		switch {
		case decimalsum.ExcludesAll(plan.Filter):
			checks.boundedCount = true
		case plan.From == nil:
			checks.remaining, checks.boundedCount = 1, true
		default:
			checks.remaining, checks.boundedCount = sourceRows(plan.From)
		}
	}
	return checks
}

// Check verifies the constrained column types even for an empty batch, refusing absent cells, negative or NULL
// counts, counts exceeding a known input ceiling, and predicate results that contradict known nullness. A row's
// COUNT(*) values must agree with non-DISTINCT counts of non-NULL literals and cover every direct COUNT. A keyed group or a
// source-free group whose filter is known to keep the implicit input row is nonempty.
// COUNT of a NULL literal must be zero; DISTINCT on a non-NULL literal reports whether the group has any input rows.
// A total predicate contributes every row to an ordinary count and one or two distinct values in a nonempty group.
// A nullable predicate has at most two countable distinct values, or one when either truth value is ruled out.
// It can have none even in a nonempty group.
// Each accepted group consumes at least its largest direct count from the remaining input, and at least one row for
// a known nonempty group. An error, including observed cancellation, consumes nothing. Check does not evaluate filters.
func (c *CellChecks) Check(ctx context.Context, b *pb.Batch) error {
	if err := ctx.Err(); err != nil || len(c.columns) == 0 {
		return err
	}
	cols := b.GetSchema().GetColumns()
	for _, check := range c.columns {
		want := pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN
		if check.fn == pb.Function_FUNCTION_COUNT {
			want = pb.PrimitiveType_PRIMITIVE_TYPE_INT64
		}
		if check.column >= len(cols) || cols[check.column].GetType().GetPrimitive() != want {
			return errors.New("result column type differs from projected call")
		}
	}
	remaining := c.remaining
	for _, row := range b.GetRows() {
		if err := ctx.Err(); err != nil {
			return err
		}
		values := row.GetValues()
		star, largest := int64(-1), int64(0)
		requiresEmpty := false
		for _, check := range c.columns {
			if check.column >= len(values) {
				return errors.New("result row omits a projected cell")
			}
			value := values[check.column].GetValue()
			if check.fn == pb.Function_FUNCTION_COUNT {
				n, ok := value.(*pb.Scalar_Integer)
				if !ok || n == nil || n.Integer < 0 {
					return errors.New("projected COUNT requires a nonnegative integer")
				}
				largest = max(largest, n.Integer)
				switch check.count {
				case countNoRows:
					if n.Integer != 0 {
						return errors.New("COUNT of a NULL literal must be zero")
					}
				case countOneIfNonempty, countAtMostOne:
					if n.Integer > 1 {
						return errors.New("distinct count exceeds one possible non-NULL value")
					}
					requiresEmpty = requiresEmpty || check.count == countOneIfNonempty && n.Integer == 0
				case countDistinctTotal, countDistinctNullableBool:
					if n.Integer > 2 {
						return errors.New("distinct Boolean count exceeds two")
					}
					requiresEmpty = requiresEmpty || check.count == countDistinctTotal && n.Integer == 0
				case countEveryRow:
					if c.nonemptyGroup && n.Integer == 0 {
						return errors.New("row count is zero for a known nonempty group")
					}
					if star >= 0 && n.Integer != star {
						return errors.New("projected group sizes disagree")
					}
					star = n.Integer
				}
			} else if check.onlyNull {
				if values[check.column].GetNull() == nil {
					return errors.New("projected predicate requires SQL NULL")
				}
			} else if v, ok := value.(*pb.Scalar_Boolean); !ok || v == nil {
				return errors.New("projected total predicate requires a non-NULL Boolean")
			}
		}
		if requiresEmpty && (c.nonemptyGroup || largest > 0) {
			return errors.New("nonempty group has a zero distinct count for a non-NULL argument")
		}
		if star >= 0 && largest > star {
			return errors.New("projected COUNT exceeds COUNT(*) in the same group")
		}
		if c.boundedCount {
			if c.nonemptyGroup {
				largest = max(1, largest)
			}
			if uint64(largest) > remaining {
				return errors.New("projected counts exceed the remaining input row bound")
			}
			remaining -= uint64(largest)
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	c.remaining = remaining
	return nil
}
