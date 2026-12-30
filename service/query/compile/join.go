package compile

import (
	"math"
	"slices"

	"github.com/element-of-surprise/iceflow/internal/decimalsum"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/engine"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/sizes"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// The fixed profile of one materialized join. A pair is one left row combined with one right row; the pair bound
// equals the row bound with which the native collector reads a materialized result.
const (
	joinCells  = 4096
	joinInput  = 4 * sizes.MiB
	joinPairs  = 4096
	joinOutput = 4 * sizes.MiB
)

// joinExhausted reports that an unchanged join request cannot fit the compiler's fixed materialized join profile.
func joinExhausted(ctx context.Context) error {
	return errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted,
		errors.Join(errors.New("materialized join exceeds compiler bounds"), errors.ErrPermanent))
}

// cellProfile is the largest result encoding of any one cell of a materialized field and whether any is NULL.
type cellProfile struct {
	size int
	null bool
}

// nullable includes the encoded size and message cost of a possible typed NULL.
func (c cellProfile) nullable(t *pb.DataType) cellProfile {
	c.null = true
	c.size = max(c.size, proto.Size(&pb.Scalar{Type: t, Value: &pb.Scalar_Null{Null: &pb.Null{}}}))
	return c
}

// fieldCoalesce admits only two direct fields; the binder still checks their qualifications and exact logical types.
func fieldCoalesce(e *pb.Expression) bool {
	c := e.GetCall()
	return c.GetFunction() == pb.Function_FUNCTION_COALESCE && len(c.Arguments) == 2 &&
		c.Arguments[0].GetColumn() != nil && c.Arguments[1].GetColumn() != nil
}

// joinedNullOperand returns the operand of a null test, optionally under one ordinary NOT.
// The expression compiler still binds the original tree, including its negation.
func joinedNullOperand(e *pb.Expression) *pb.Expression {
	if c := e.GetCall(); c.GetFunction() == pb.Function_FUNCTION_NOT && !c.Distinct && len(c.Arguments) == 1 {
		e = c.Arguments[0]
	}
	return nullTestOperand(e)
}

// joinedValue admits a direct field, a two-field COALESCE, or one optionally negated null test on either value.
func joinedValue(e *pb.Expression) bool {
	if operand := joinedNullOperand(e); operand != nil {
		e = operand
	}
	return e.GetColumn() != nil || fieldCoalesce(e)
}

// directJoinValue reports a direct field, optionally tested for nullness. It does not resolve or type the field.
func directJoinValue(e *pb.Expression) bool {
	return e.GetColumn() != nil || nullTestOperand(e).GetColumn() != nil
}

// fieldCondition recognizes a field test or a comparison of direct fields or a direct field and a literal.
// Expression compilation checks types and bindings and binds the literal as a parameter.
func fieldCondition(e *pb.Expression) bool {
	if directJoinValue(e) {
		return true
	}
	args := comparisonArgs(e)
	if args == nil {
		return false
	}
	return args[0].GetColumn() != nil && (args[1].GetColumn() != nil || args[1].GetLiteral() != nil) ||
		args[1].GetColumn() != nil && args[0].GetLiteral() != nil
}

// boundJoinSums bounds a direct field's contributions after pair admission. A source row contributes once
// per match or once if preserved unmatched, never both. Rows supplied solely by NULL extension contribute nothing.
func (r *relation) boundJoinSums(rows, peers int, preserved, noMatches bool) {
	if noMatches {
		peers = 0
		if !preserved {
			rows = 0
		}
	}
	r.sumPrecision = decimalSumPrecision(rows * max(peers, 1))
	r.distinctPrecision = decimalSumPrecision(rows)
}

// joinRows compiles one bounded join of two complete materialized tables, as [Compiler.Rows] documents.
// It checks the combined frozen byte size before copying either batch and all input bounds before emitting rows,
// then checks projections (including literal counts), the output profile, join condition, filter and ordering.
// A self-join charges both logical inputs but binds its rows once and uses two SQL aliases for that relation.
// A Boolean literal condition or ordinary ON comparison to a literal NULL gives an exact pre-filter row count
// for output sizing and SUM headroom without relaxing the pair limit. A WHERE predicate that excludes every row
// still leaves one candidate row for a global aggregate, with zero counts and NULL sums and extrema. INNER, LEFT and
// RIGHT can also test one input field for nullness or one Boolean input field for truth in ON, before NULL extension.
// A Boolean literal as the whole condition preserves the join kind even if false or NULL matches no pair. HAVING can filter
// explicit groups or the single whole-join aggregate row. HAVING FALSE or NULL charges only the delivered schema,
// without reducing the aggregate input bound. Single-input grouping omits impossible input rows and
// impossible NULL extension when the condition is constant. HAVING or an ordering aggregate alone can establish
// that group when only literals are projected. Projections and ordering may test an aggregate for nullness or
// compare it to a literal, another aggregate or an explicit grouping key.
// That row may sort by supported aggregates, including ones
// absent from a non-DISTINCT projection; only aggregate arguments can read ungrouped fields. Plain DISTINCT can use a projected
// two-field COALESCE for ordering without substituting either input field for the merged key. A scalar literal
// in the join field profile may accompany fields or aggregates; charge its full encoded size for each possible row. A projected
// COALESCE stops charging fallbacks once a field cannot be NULL in either the input or an outer-extended row.
// Every refusal returns no partial statement.
func (sel *selection) joinRows(ctx context.Context, a RowsArgs, q *pb.QueryPlan) (engine.Statement, error) {
	var zero engine.Statement
	if a.Right == nil {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("join requires a second materialized relation"))
	}
	right := *a.Right
	if len(q.Select) == 0 {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("query requires a frozen projection"))
	}
	// The plan root, then its join relation and the join's two scans.
	for _, depth := range []int{1, 2, 3, 3} {
		if err := sel.step(ctx, depth); err != nil {
			return zero, err
		}
	}
	j := q.From.GetJoin()
	keepLeft := j.Kind == pb.JoinKind_JOIN_KIND_LEFT || j.Kind == pb.JoinKind_JOIN_KIND_FULL
	keepRight := j.Kind == pb.JoinKind_JOIN_KIND_RIGHT || j.Kind == pb.JoinKind_JOIN_KIND_FULL
	if !keepLeft && !keepRight && j.Kind != pb.JoinKind_JOIN_KIND_INNER && j.Kind != pb.JoinKind_JOIN_KIND_CROSS {
		return zero, unsupported(ctx, "unknown materialized join kind")
	}
	grouped := len(q.GroupBy) != 0
	ls, rs := j.Left.GetTable(), j.Right.GetTable()
	if ls == nil || rs == nil {
		return zero, unsupported(ctx, "materialized join inputs must be direct table scans")
	}
	aggregated := !grouped && (q.Having != nil ||
		slices.ContainsFunc(q.Select, func(p *pb.Projection) bool { return aggregateValue(p.Expression, false) }) ||
		slices.ContainsFunc(q.OrderBy, func(o *pb.Ordering) bool { return aggregateValue(o.Expression, false) }))
	for _, p := range q.Select {
		if lit := p.Expression.GetLiteral(); lit != nil && joinFields.permits(lit.Type) {
			continue
		}
		if aggregated || grouped && !directJoinValue(p.Expression) {
			if !aggregateValue(p.Expression, grouped) {
				return zero, unsupported(ctx, "unsupported joined aggregate argument")
			}
		} else if !joinedValue(p.Expression) {
			return zero, unsupported(ctx, "unsupported materialized join projection")
		}
	}
	for _, o := range q.OrderBy {
		if (grouped || aggregated) && aggregateValue(o.Expression, grouped) {
			continue
		}
		if aggregated {
			return zero, unsupported(ctx, "whole-join ordering requires an aggregate")
		}
		if !joinedValue(o.Expression) || grouped && !directJoinValue(o.Expression) {
			return zero, unsupported(ctx, "materialized join ordering requires a field, two-field COALESCE or their optionally negated null test")
		}
	}
	leftLogical, err := scanLogical(ctx, ls, a.Table)
	if err != nil {
		return zero, err
	}
	rightLogical, err := scanLogical(ctx, rs, right.Table)
	if err != nil {
		return zero, err
	}
	sameID, sameName := a.Table.GetID() == right.Table.GetID(), a.Table.GetName() == right.Table.GetName()
	switch {
	case sameID != sameName:
		return zero, errors.ErrInvalidArgument(ctx, errors.New("materialized join inputs have inconsistent table identities"))
	case sameID && (a.Batch != right.Batch || a.Table.GetSchema() != right.Table.GetSchema() || a.Table.GetMetadata() != right.Table.GetMetadata()):
		return zero, unsupported(ctx, "a self-join requires the same frozen batch, schema and metadata")
	case leftLogical == rightLogical:
		return zero, errors.ErrInvalidArgument(ctx, errors.New("materialized join inputs share a logical alias"))
	}
	lr, rr := a.Batch.NumRows(), right.Batch.NumRows()
	if lr > joinPairs || rr > joinPairs {
		return zero, joinExhausted(ctx)
	}
	// With matches, replacing all unmatched rows by their possible pairs cannot reduce the bound.
	// Without matches each preserved input contributes one row per original row.
	unmatched := 0
	if keepLeft {
		unmatched += lr
	}
	if keepRight {
		unmatched += rr
	}
	pairs := max(lr*rr, unmatched)
	if pairs > joinPairs {
		return zero, joinExhausted(ctx)
	}
	if err := a.Batch.CheckWorkingPair(ctx, right.Batch); err != nil {
		return zero, err
	}
	if batchCells(a.Batch)+batchCells(right.Batch) > joinCells {
		return zero, joinExhausted(ctx)
	}
	lw := a.Batch.Wire()
	sel.profile = joinFields
	lb, err := rowSource{table: a.Table, profile: joinFields}.emit(ctx, sel.builder, lw)
	if err != nil {
		return zero, err
	}
	rb := lb
	var rw *pb.Batch
	if sameID {
		rb.Alias = "_if_t1"
	} else {
		rw = right.Batch.Wire()
		rb, err = (rowSource{table: right.Table, ordinal: 1, profile: joinFields}).emit(ctx, sel.builder, rw)
		if err != nil {
			return zero, err
		}
	}
	lb.LogicalAlias, rb.LogicalAlias = leftLogical, rightLogical
	sel.right = &relation{}
	if err := sel.relation.bind(ctx, lb, "_if_t0"); err != nil {
		return zero, err
	}
	if err := sel.right.bind(ctx, rb, "_if_t1"); err != nil {
		return zero, err
	}
	sel.bindSumFilter(q.Filter)
	keys, err := sel.groupKeys(ctx, q.GroupBy)
	if err != nil {
		return zero, err
	}
	resultRows, scope := pairs, inputScope
	noMatches := lr == 0 || rr == 0 || decimalsum.ExcludesAll(j.Predicate)
	allMatch := !noMatches && j.Predicate.GetLiteral().GetBoolean()
	if noMatches {
		resultRows = unmatched
	} else if allMatch {
		resultRows = lr * rr
	}
	resultRows = filteredRows(resultRows, q.Filter)
	sel.sumRows = resultRows
	sel.relation.boundJoinSums(lr, rr, keepLeft, noMatches)
	sel.right.boundJoinSums(rr, lr, keepRight, noMatches)
	if aggregated {
		resultRows, scope = 1, projectionScope
		sel.projectionAggregate = true
	} else if grouped {
		scope = groupScope
		alias := keys[0].alias
		if !slices.ContainsFunc(keys, func(k groupKey) bool { return k.alias != alias }) {
			rows, kept, extend := lr, keepLeft, keepRight && rr != 0
			if alias == sel.right.alias {
				rows, kept, extend = rr, keepRight, keepLeft && lr != 0
			}
			if noMatches && !kept {
				rows = 0
			}
			if extend && !allMatch {
				rows++ // All null-extended rows contribute the same grouping tuple.
			}
			resultRows = min(resultRows, rows)
		}
	}
	resultRows = filteredRows(resultRows, q.Having)
	leftProfiles, rightProfiles := joinProfiles{batch: lw}, joinProfiles{batch: rw}
	profile := func(alias string, f *pb.Field) cellProfile {
		if noMatches && (alias == sel.right.alias && !keepRight || alias == sel.alias && !keepLeft) {
			return cellProfile{}.nullable(f.Type)
		}
		input := &leftProfiles
		if !sameID && alias == sel.right.alias {
			input = &rightProfiles
		}
		cell := input.field(f)
		if !allMatch && (alias == sel.right.alias && keepLeft && lr != 0 || alias == sel.alias && keepRight && rr != 0) {
			return cell.nullable(f.Type)
		}
		return cell
	}
	sel.beginSelect(q.Distinct)
	schema := &pb.ResultSchema{}
	var cells []cellProfile
	for i, p := range q.Select {
		if err := sel.step(ctx, 2); err != nil {
			return zero, err
		}
		if i != 0 {
			sel.builder.Add(", ")
		}
		typ, err := sel.expression(ctx, p.Expression, 3, scope)
		if err != nil {
			return zero, err
		}
		schema.Columns = append(schema.Columns, &pb.ResultColumn{Label: p.Label, Type: typ})
		if q.Distinct {
			sel.distinctKey(typ, p.Expression)
		}
		if resultRows == 0 {
			cells = append(cells, cellProfile{})
			continue
		}
		if lit := p.Expression.GetLiteral(); lit != nil {
			cells = append(cells, cellProfile{size: proto.Size(lit), null: lit.GetNull() != nil})
			continue
		}
		col := p.Expression.GetColumn()
		if col == nil {
			call := p.Expression.GetCall()
			if joinedNullOperand(p.Expression) != nil || comparisonArgs(p.Expression) != nil {
				cell := cellProfile{size: proto.Size(&pb.Scalar{Type: typ, Value: &pb.Scalar_Boolean{Boolean: true}})}
				if comparisonArgs(p.Expression) != nil && call.Function != pb.Function_FUNCTION_IS_DISTINCT_FROM &&
					call.Function != pb.Function_FUNCTION_IS_NOT_DISTINCT_FROM {
					cell = cell.nullable(typ)
				}
				cells = append(cells, cell)
				continue
			}
			if aggregated && sel.sumRows == 0 {
				cell := cellProfile{}
				if call.Function == pb.Function_FUNCTION_COUNT {
					cell.size = proto.Size(&pb.Scalar{Type: typ, Value: &pb.Scalar_Integer{Integer: 0}})
				} else {
					cell = cell.nullable(typ)
				}
				cells = append(cells, cell)
				continue
			}
			switch call.Function {
			case pb.Function_FUNCTION_COALESCE:
				var cell cellProfile
				for _, arg := range call.Arguments {
					f, alias := sel.resolve(arg.GetColumn())
					argProfile := profile(alias, f)
					cell.size = max(cell.size, argProfile.size)
					cell.null = argProfile.null
					if !cell.null {
						break
					}
				}
				cells = append(cells, cell)
				continue
			case pb.Function_FUNCTION_COUNT, pb.Function_FUNCTION_SUM:
				if typ.GetDecimal() != nil {
					// A signed precision-38 coefficient has at most 38 digits and one minus sign.
					v := &pb.Scalar{Type: typ, Value: &pb.Scalar_Decimal{Decimal: "-99999999999999999999999999999999999999"}}
					cells = append(cells, cellProfile{size: proto.Size(v)}.nullable(typ))
					continue
				}
				bound := int64(pairs)
				if call.Function == pb.Function_FUNCTION_SUM {
					// A nondecimal sum has INT32 inputs; this also bounds every positive sum's zigzag size.
					bound *= math.MinInt32
				}
				cell := cellProfile{size: proto.Size(&pb.Scalar{Type: typ, Value: &pb.Scalar_Integer{Integer: bound}})}
				if call.Function == pb.Function_FUNCTION_SUM {
					cell = cell.nullable(typ)
				}
				cells = append(cells, cell)
				continue
			default: // MIN/MAX select an input value, or NULL if no non-NULL input survives.
				if lit := call.Arguments[0].GetLiteral(); lit != nil {
					cells = append(cells, cellProfile{size: proto.Size(lit)}.nullable(typ))
					continue
				}
				col = call.Arguments[0].GetColumn()
			}
		}
		f, alias := sel.resolve(col)
		cell := profile(alias, f)
		if p.Expression.GetCall() != nil {
			cell = cell.nullable(typ)
		}
		cells = append(cells, cell)
	}
	if !joinFits(schema, cells, resultRows) {
		return zero, joinExhausted(ctx)
	}
	sel.builder.Add(" FROM ").Ident(sel.alias)
	switch j.Kind {
	case pb.JoinKind_JOIN_KIND_LEFT:
		sel.builder.Add(" LEFT JOIN ")
	case pb.JoinKind_JOIN_KIND_RIGHT:
		sel.builder.Add(" RIGHT JOIN ")
	case pb.JoinKind_JOIN_KIND_FULL:
		sel.builder.Add(" FULL JOIN ")
	case pb.JoinKind_JOIN_KIND_INNER:
		sel.builder.Add(" INNER JOIN ")
	case pb.JoinKind_JOIN_KIND_CROSS:
		sel.builder.Add(" CROSS JOIN ")
	}
	if sameID {
		sel.builder.Ident(sel.alias).Add(" AS ")
	}
	sel.builder.Ident(sel.right.alias)
	if j.Kind != pb.JoinKind_JOIN_KIND_CROSS {
		sel.builder.Add(" ON ")
		lit := j.Predicate.GetLiteral()
		if lit.GetType().GetPrimitive() == pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN {
			typ, err := sel.expression(ctx, j.Predicate, 3, inputScope)
			if err != nil {
				return zero, err
			}
			if typ.GetPrimitive() != pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN {
				return zero, errors.ErrInvalidArgument(ctx, errors.New("join condition must be boolean"))
			}
		} else if err := sel.joinCondition(ctx, j.Predicate, 3, j.Kind != pb.JoinKind_JOIN_KIND_FULL); err != nil {
			return zero, err
		}
	}
	if q.Filter != nil {
		sel.builder.Add(" WHERE ")
		typ, err := sel.expression(ctx, q.Filter, 2, inputScope)
		if err != nil {
			return zero, err
		}
		if typ.GetPrimitive() != pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN {
			return zero, errors.ErrInvalidArgument(ctx, errors.New("filter expression must be boolean"))
		}
	}
	sel.emitGroup(keys)
	if aggregated && q.Having != nil {
		sel.builder.Add(" GROUP BY ()")
	}
	if q.Having != nil {
		sel.builder.Add(" HAVING ")
		typ, err := sel.expression(ctx, q.Having, 2, groupScope)
		if err != nil {
			return zero, err
		}
		if typ.GetPrimitive() != pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN {
			return zero, errors.ErrInvalidArgument(ctx, errors.New("joined HAVING expression must be boolean"))
		}
	}
	if err := sel.page(ctx, q); err != nil {
		return zero, err
	}
	return finishStatement(ctx, sel.builder, schema)
}

// scanLogical requires a join scan to name exactly the supplied table and returns its logical alias: the scan's
// alias or, without one, the table's own name. Namespaces, names and aliases compare byte for byte.
func scanLogical(ctx context.Context, scan *pb.Scan, t model.ImTable) (string, error) {
	name := t.GetName()
	if t.GetID().IsZero() || name.Name() == "" ||
		scan.GetTable().GetNamespace() != name.Namespace() || scan.GetTable().GetName() != name.Name() {
		return "", errors.ErrInvalidArgument(ctx, errors.New("join scan does not match its materialized relation"))
	}
	if scan.Alias != "" {
		return scan.Alias, nil
	}
	return name.Name(), nil
}

// joinProfiles measures only columns whose input values contribute to the output size bound.
// Both bindings of a self-join share these measurements, not their outer-join nullability.
type joinProfiles struct {
	batch    *pb.Batch
	ordinals map[string]int
	measured map[int32]cellProfile
}

// field returns the largest encoded cell and observed nullability of a resolved field. The binding and batch must
// already have passed bind and emit, which require unique field names and matching result labels and types.
func (p *joinProfiles) field(f *pb.Field) cellProfile {
	if v, ok := p.measured[f.Id]; ok {
		return v
	}
	if p.ordinals == nil {
		p.ordinals = make(map[string]int, len(p.batch.Schema.Columns))
		p.measured = make(map[int32]cellProfile)
		for i, col := range p.batch.Schema.Columns {
			p.ordinals[col.Label] = i
		}
	}
	var v cellProfile
	i := p.ordinals[f.Name]
	for _, row := range p.batch.Rows {
		cell := row.Values[i]
		v.null = v.null || cell.GetNull() != nil
		v.size = max(v.size, proto.Size(&pb.Scalar{Type: f.Type, Value: cell.Value}))
	}
	p.measured[f.Id] = v
	return v
}

// joinFits reports whether the given row bound and worst-case encoded cells, including possible NULL extensions,
// fit the join's encoded output bound and frozen batch message limit. It
// charges messages as the native collector does: the batch and schema, two per column, then per row one, two per
// cell, one per NULL and one per nested decimal type in the schema and each row.
func joinFits(schema *pb.ResultSchema, cells []cellProfile, pairs int) bool {
	columns := 2 * len(cells)
	for _, column := range schema.Columns {
		if column.Type.GetDecimal() != nil {
			columns++
		}
	}
	row, messages := 0, 1+columns
	for _, c := range cells {
		row += protowire.SizeTag(1) + protowire.SizeBytes(c.size)
		if c.null {
			messages++
		}
	}
	size := int64(proto.Size(&pb.Batch{Schema: schema})) + int64(pairs)*int64(protowire.SizeTag(2)+protowire.SizeBytes(row))
	return size <= joinOutput && int64(pairs)*int64(messages) <= int64(model.MaxMessageOccurrences-2-columns)
}

// joinCondition emits a comparison or a parenthesized AND/OR/NOT tree. When fields is true a leaf can also
// bind a Boolean literal or test fields from a single input before NULL extension. Neither substitutes for a FULL join key.
// Each connective, comparison and field is charged at its original depth. SQL NOT preserves UNKNOWN.
func (s *selection) joinCondition(ctx context.Context, e *pb.Expression, depth int, fields bool) error {
	call := e.GetCall()
	switch call.GetFunction() {
	case pb.Function_FUNCTION_AND, pb.Function_FUNCTION_OR, pb.Function_FUNCTION_NOT:
	default:
		if fields && (fieldCondition(e) || e.GetLiteral().GetType().GetPrimitive() == pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN) {
			typ, err := s.expression(ctx, e, depth, inputScope)
			if err == nil && typ.GetPrimitive() != pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN {
				return errors.ErrInvalidArgument(ctx, errors.New("join condition must be boolean"))
			}
			return err
		}
		return s.joinKey(ctx, e, depth)
	}
	if err := s.step(ctx, depth); err != nil {
		return err
	}
	s.builder.Add("(")
	if call.Function == pb.Function_FUNCTION_NOT {
		s.builder.Add("NOT ")
	}
	for i, arg := range call.Arguments {
		if i != 0 {
			if call.Function == pb.Function_FUNCTION_OR {
				s.builder.Add(" OR ")
			} else {
				s.builder.Add(" AND ")
			}
		}
		if err := s.joinCondition(ctx, arg, depth+1, fields); err != nil {
			return err
		}
	}
	s.builder.Add(")")
	return nil
}

// joinKey emits one ordinary, null-safe or ordered comparison between direct fields of different relations.
// The shared predicate checks exact logical types and applies binary string collation.
func (s *selection) joinKey(ctx context.Context, e *pb.Expression, depth int) error {
	call := e.GetCall()
	switch call.GetFunction() {
	case pb.Function_FUNCTION_EQUAL, pb.Function_FUNCTION_NOT_EQUAL, pb.Function_FUNCTION_IS_DISTINCT_FROM, pb.Function_FUNCTION_IS_NOT_DISTINCT_FROM,
		pb.Function_FUNCTION_LESS, pb.Function_FUNCTION_LESS_EQUAL, pb.Function_FUNCTION_GREATER, pb.Function_FUNCTION_GREATER_EQUAL:
	default:
		return unsupported(ctx, "unsupported materialized join comparison")
	}
	if len(call.Arguments) != 2 || call.Arguments[0].GetColumn() == nil || call.Arguments[1].GetColumn() == nil {
		return unsupported(ctx, "materialized join condition requires two direct fields")
	}
	lf, la := s.resolve(call.Arguments[0].GetColumn())
	rf, ra := s.resolve(call.Arguments[1].GetColumn())
	if lf != nil && rf != nil && la == ra {
		return unsupported(ctx, "materialized join condition must compare one field of each relation")
	}
	_, err := s.expression(ctx, e, depth, inputScope)
	return err
}
