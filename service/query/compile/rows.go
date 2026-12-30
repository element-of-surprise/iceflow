package compile

import (
	"slices"
	"strconv"

	"github.com/element-of-surprise/iceflow/internal/decimalsum"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/engine"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
	"github.com/gostdlib/base/values/sizes"
	"github.com/gostdlib/db/sqldb"
	"google.golang.org/protobuf/proto"
)

// RowsArgs describes one caller-authorized, materialized relation, or two for a bounded join. Table must
// carry the selected catalog identity, metadata reference and exact Iceberg schema used to decode Batch, not a schema
// inferred by name.
type RowsArgs struct {
	// Table must be the selected table with its exact hydrated schema.
	Table model.ImTable
	// Batch holds that schema's complete data in stable field order.
	Batch model.Batch
	// Plan selects from that table exactly once using the supported typed query grammar. A join plan's left scan
	// must select Table and its right scan Right's table.
	Plan model.Query
	// Right supplies the second scan of a join. It must be nil for a single-table plan and set for a join plan;
	// [Compiler.Rows] copies it once on entry and never retains or modifies it.
	Right *RowsSource
}

// RowsSource is one more caller-authorized, complete materialized table. Its Table and Batch have the same
// requirements as [RowsArgs.Table] and [RowsArgs.Batch]; nothing here authenticates them or proves completeness.
type RowsSource struct {
	// Table must be the selected table with its exact hydrated schema.
	Table model.ImTable
	// Batch holds that schema's complete data in stable field order.
	Batch model.Batch
}

// Rows compiles a single statement whose only relations are its own bounded, parameterized CTEs. It creates
// no native table and shares no mutable binding across connections or concurrent requests. Each input
// position corresponds to a schema field ID; names and types are checked as consistency evidence only.
// An empty input supplies a typed zero-row relation. At most 64 fields, 4096 cells and 4 MiB of encoded input
// are supported per relation; cell and encoded input limits are checked before copying the frozen rows.
// Exceeding a fixed bound is permanent ResourceExhausted. This does not prove a complete
// table scan.
// A single-table projection of direct fields can also bind fixed binary, decimal, FLOAT32 and FLOAT64.
// An ungrouped projection without DISTINCT, ordering, pagination or HAVING may mix these fields with direct field
// IS NULL and IS NOT NULL results, including Boolean combinations with AND, OR and NOT. These tests inspect
// presence without comparing or converting the stored value.
// A whole-table projection may restrict input by Boolean literals (including typed NULL) and direct column
// IS NULL or IS NOT NULL tests combined with AND, OR or NOT.
// Direct projections and grouped or whole-relation field aggregates can filter by Boolean combinations of null tests and
// comparisons between columns with identical decimal declarations or fixed widths, or between a column and an exactly
// matching typed decimal or fixed-binary literal on either side. A null-safe comparison of one such predicate
// with a Boolean literal (including NULL) tests its truth value. An ungrouped projection without
// DISTINCT or HAVING can also return those predicates as nullable Boolean columns. A whole-relation query may order
// by direct fields and paginate the result; an unfiltered cursor window may project predicates but may not order rows.
// This does not interpret fixed bytes as a UUID or
// rescale decimal coefficients. These comparison-filtered relations cannot include floating-point fields.
// Such a projection may order fixed binary, decimal and ordinary fields by direct columns or deduplicate projected
// tuples over the whole relation. Fixed bytes compare lexicographically without interpreting a width as UUID.
// Each decimal position compares signed coefficients of one declared scale; no expression
// or rescaling is admitted this way. LIMIT and OFFSET may follow direct ordering of the whole relation;
// DISTINCT may order only by projected fields. Without ordering, a projection consisting entirely of scalar
// literals may paginate a decimal or fixed-binary scan: all qualifying tuples agree, including after DISTINCT
// or grouping. With GROUP BY, each surviving group contributes one tuple before DISTINCT and pagination.
// A whole-table GROUP BY may also use direct decimal or fixed-binary keys, project grouped fields, literals, counts,
// direct-field extrema and INT32 sums, and project or order by comparisons of direct aggregates with other aggregates,
// grouping fields or literals of matching type, or by null tests on direct grouping fields. Null tests may
// restrict the rows before grouping. HAVING may use Boolean literals, test a literal, grouping key or aggregate for nullness,
// compare direct grouping keys, or compare an aggregate with another aggregate, grouping key or literal of matching type.
// AND, OR and NOT may combine these HAVING predicates without changing SQL NULL semantics.
// SELECT DISTINCT may collapse equal projected groups without changing aggregate input multiplicities. It may
// also retain the single global aggregate row, including exact decimal and fixed-binary extrema; an ordering
// aggregate must still be projected.
// A whole-table query projecting COUNT(*), COUNT, ordered MIN/MAX or INT32 SUM of a literal or direct field
// may bind the same decimal and fixed-binary inputs. The projection or ordering may compare direct aggregates
// with one another or with a matching literal. Supported scalar literals may accompany these aggregates. As an alternative
// to comparing two fields, it may filter on the same Boolean combinations of column null tests. These field aggregates
// ignore NULL; extrema preserve the declared type. Grouped and global SUM over a direct INT64 field produces
// decimal(38,0), preserving sums outside INT64. The same widening applies to INT64 literals on a bounded
// single-table batch. Decimal SUM of a literal or field retains scale and returns precision 38 when the input
// coefficient width (declared precision for fields) leaves enough digits for the aggregate input bound.
// A literal FALSE, Boolean NULL or ordinary comparison with literal NULL excludes all input rows. DISTINCT literals,
// NULL literals and DISTINCT fields in the grouping tuple need no spare digits.
// A single global group may order by these aggregates,
// including unprojected ones, but LIMIT and OFFSET need no order for a single group.
// Grouped and global projections and sort keys may test one such aggregate with IS NULL or IS NOT NULL.
// Finite floating inputs may be counted alongside extrema of other supported types. COUNT(DISTINCT field) counts the two
// signs of zero once. It does not choose a floating representative or permit extrema, ordering or grouping of floats.
// All floating cells in the supplied relation must be finite or NULL, even in an unprojected field.
//
// A join plan must join two direct scans with distinct logical bindings. A self-join must reuse the same
// frozen Batch and Schema values and exact metadata reference on both sides; both sides count toward every bound.
// A CROSS join returns their Cartesian product without an ON condition. An inner or outer join may use one comparison
// or an AND/OR/NOT tree of comparisons, each between one field of each relation. INNER, LEFT and RIGHT also admit
// comparisons between same-input fields or a field and literal, a direct Boolean field, or IS [NOT] NULL on a
// direct field. These predicates operate before NULL extension.
// Fixed binary keys compare exact bytes at equal declared widths only; BLOB and UUID are not interchangeable with them. Decimal keys require
// identical precision and scale and compare exact signed coefficients. Ordinary = and <> never match NULL.
// With a NULL operand, IS NOT DISTINCT FROM matches if both are NULL and IS DISTINCT FROM matches if only one is NULL.
// Strings compare as binary values. Outer joins preserve unmatched rows from their selected sides with typed NULLs
// for absent fields; both rows and NULLs count toward the output bounds.
// Both ON and WHERE admit <, <=, > and >= for ordered types, including same-type decimal and fixed binary.
// Every column reference names one relation's exact logical alias. Ungrouped, non-DISTINCT joins may project
// and order by direct fields or COALESCE of two same-type direct fields. Ungrouped nonaggregate joins, including
// DISTINCT, may also project Boolean, signed integer, temporal, text, binary, UUID, decimal or fixed-binary literals,
// including typed NULL.
// Literal output does not provide an ordering key. A projection may instead mix literals with
// COUNT(*), COUNT, INT32 SUM and ordered MIN/MAX over direct fields. HAVING or an aggregate sort key can
// form the single group even if only literals are projected. The resulting group may sort by any of these
// aggregates, projected or not. COUNT, ordered MIN/MAX and signed integer SUM can also take literals, including typed NULLs.
// Aggregates admit DISTINCT field arguments. They aggregate after WHERE
// and before pagination. Empty input forms one group: counts are zero, sums and extrema are typed NULLs.
// HAVING emits that group's row only if its predicate is true; input fields must be inside aggregates.
// INT32 SUM returns INT64. INT64 and decimal sums of fields or literals have the same precision and scale rules as on
// a bounded single-table scan. MIN/MAX preserve the field type. One aggregate row does not relax the input or pair bounds.
// Ungrouped joins may test a direct field or two-field COALESCE with IS [NOT] NULL after outer-join null extension.
// DISTINCT ordering must match the projected fields in order and apply the same null test, if any.
// A Boolean literal join condition matches every pair if true and none if false or NULL.
// An outer join still returns its preserved rows when no pair matches. Output accounting uses the exact number
// of rows before filtering for a literal condition; the Cartesian pair limit still applies.
// GROUP BY on distinct qualified fields supports those same aggregates and direct grouping fields in
// the projection and ordering. Both may also test a direct grouping field for nullness. Empty input yields no groups.
// HAVING accepts Boolean expressions over grouping fields, literals and aggregates of joined input rows. SELECT DISTINCT
// eliminates duplicate projected groups after HAVING; ordering may not introduce a hidden aggregate or field.
// Joined groups may also project or sort by a single IS NULL or IS NOT NULL test on a supported aggregate.
// Nested or derived inputs are refused as UnsupportedOperation.
// Both inputs together are limited to 4096 cells and 4 MiB encoded. Both the Cartesian product and the number of
// preserved rows if no keys match must fit 4096 rows. Grouping by fields from only one binding bounds the result
// by that input's rows plus at most one null-extended group. At the result bound, the largest projected cells and
// possible NULL extensions must fit 4 MiB encoded and the frozen batch's message limit. Exceeding any fixed
// bound is permanent ResourceExhausted.
func (c *Compiler) Rows(ctx context.Context, a RowsArgs) (engine.Statement, error) {
	return c.rows(ctx, a, false)
}

// WindowRows compiles a projection that preserves input cardinality and depends only on each input row. The
// caller supplies the window as Batch. Literals, fields and supported scalar expressions may be composed;
// global clauses, filters, joins, aggregates and pagination cannot be applied independently to each window.
func (c *Compiler) WindowRows(ctx context.Context, a RowsArgs) (engine.Statement, error) {
	return c.rows(ctx, a, true)
}

// rows checks the selected query profile before binding either the complete relation or a caller-selected window.
func (c *Compiler) rows(ctx context.Context, a RowsArgs, window bool) (engine.Statement, error) {
	var zero engine.Statement
	sel, err := c.selection(ctx)
	if err != nil {
		return zero, err
	}
	q := a.Plan.Wire()
	if window && (q.GetFrom().GetTable() == nil || a.Right != nil || q.Filter != nil || len(q.GroupBy) != 0 ||
		q.Having != nil || len(q.OrderBy) != 0 || q.Distinct || q.Limit != nil || q.Offset != 0) {
		return zero, unsupported(ctx, "window requires a row-local projection over one table")
	}
	if q.GetFrom().GetJoin() != nil {
		return sel.joinRows(ctx, a, q)
	}
	if q.GetFrom().GetTable() == nil {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("incomplete materialized relation"))
	}
	if a.Right != nil {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("second materialized relation without a join"))
	}
	sel.profile = materializedProfile(q)
	binding, err := (rowSource{table: a.Table, batch: a.Batch, profile: sel.profile}).bind(ctx, sel.builder)
	if err != nil {
		return zero, err
	}
	sel.boundedScan = !window
	if !window {
		sel.sumRows = filteredRows(a.Batch.NumRows(), q.Filter)
	}
	if logical := q.From.GetTable().Alias; logical != "" {
		binding.LogicalAlias = logical
	}
	return sel.query(ctx, q, immutable.NewSlice([]engine.Binding{binding}), window)
}

// filteredRows bounds rows or groups at the predicate's evaluation stage. The binder still checks and emits the predicate.
func filteredRows(rows int, filter *pb.Expression) int {
	if decimalsum.ExcludesAll(filter) {
		return 0
	}
	return rows
}

// materializedProfile distinguishes direct fields, key groups, whole-relation aggregates, DISTINCT and ordering.
// Grouped order keys may use the same aggregate shapes as grouped projections. A tree of direct field comparisons
// and column null tests can restrict the input. HAVING may combine null tests and comparisons of aggregates
// with a literal, another aggregate, or (in a keyed group) a grouping field of the same type.
// Ungrouped projections may mix direct fields, literals, direct field null tests and same-type field comparisons.
// Grouped projections and order keys may compare aggregates or test a grouping field for NULL. DISTINCT still
// requires projecting the order key and uses the comparable-field profile even for a global aggregate.
// Without ordering, a page must be explicitly empty, operate on a single global group, or project only literals.
// In an ungrouped scan a direct comparison may itself be the Boolean sort key.
func materializedProfile(q *pb.QueryPlan) fieldProfile {
	if q.GetFrom().GetTable() == nil || len(q.Select) == 0 {
		return ordinaryFields
	}
	grouped := len(q.GroupBy) != 0
	if q.Having != nil && !materializedHaving(q.Having, grouped) {
		return ordinaryFields
	}
	fieldComparison := q.Filter != nil && !fieldPredicate(q.Filter, false)
	if fieldComparison && !fieldPredicate(q.Filter, true) {
		return ordinaryFields
	}
	if !grouped {
		if profile := aggregateProfile(q); profile != ordinaryFields {
			if fieldComparison || q.Distinct {
				return compareFields
			}
			return profile
		}
	}
	plain := !grouped && q.Having == nil
	if (plain || grouped) && len(q.OrderBy) == 0 && !slices.ContainsFunc(q.Select, func(p *pb.Projection) bool {
		return p.GetExpression().GetLiteral() == nil
	}) {
		if grouped || q.Distinct || fieldComparison {
			return compareFields
		}
		return projectFields
	}
	if len(q.OrderBy) == 0 && (q.GetLimit() != 0 || q.Limit == nil && q.Offset != 0) {
		return ordinaryFields
	}
	for _, p := range q.Select {
		if p.GetExpression().GetLiteral() != nil || grouped && aggregateValue(p.GetExpression(), true) {
			continue
		}
		if grouped && nullTestOperand(p.GetExpression()).GetColumn() != nil {
			continue
		}
		if plain && fieldPredicate(p.GetExpression(), false) {
			continue
		}
		if plain && fieldPredicate(p.GetExpression(), true) {
			fieldComparison = true
			continue
		}
		if p.GetExpression().GetColumn() == nil {
			return ordinaryFields
		}
	}
	for _, o := range q.OrderBy {
		expr := o.GetExpression()
		if grouped && aggregateValue(expr, true) {
			continue
		}
		if (plain || grouped) && nullTestOperand(expr).GetColumn() != nil {
			continue
		}
		if plain && directComparison(expr) {
			continue
		}
		if expr.GetColumn() == nil {
			return ordinaryFields
		}
	}
	if grouped || q.Distinct || fieldComparison || len(q.OrderBy) != 0 {
		return compareFields
	}
	return projectFields
}

// fieldPredicate recognizes Boolean literals, null tests on fields or literals and, when allowed, direct comparisons,
// including Boolean combinations of these leaves and null-safe truth tests with a Boolean literal on either side.
// The predicate binder still checks field identity, exact types, depth and node limits.
func fieldPredicate(expr *pb.Expression, comparisons bool) bool {
	operand := nullTestOperand(expr)
	if expr.GetLiteral().GetType().GetPrimitive() == pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN ||
		operand.GetColumn() != nil || operand.GetLiteral() != nil || comparisons && directComparison(expr) {
		return true
	}
	call := expr.GetCall()
	switch call.GetFunction() {
	case pb.Function_FUNCTION_IS_DISTINCT_FROM, pb.Function_FUNCTION_IS_NOT_DISTINCT_FROM:
		args := comparisonArgs(expr)
		if len(args) == 2 {
			for i, arg := range args {
				if arg.GetLiteral().GetType().GetPrimitive() == pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN {
					return fieldPredicate(args[1-i], comparisons)
				}
			}
		}
		return false
	case pb.Function_FUNCTION_NOT, pb.Function_FUNCTION_AND, pb.Function_FUNCTION_OR:
		for _, arg := range call.Arguments {
			if !fieldPredicate(arg, comparisons) {
				return false
			}
		}
		return true // FreezeQuery checked arity.
	}
	return false
}

// materializedHaving admits Boolean literals, null tests on literals, and group-scoped comparisons and null tests,
// combined by AND, OR and NOT.
// The expression binder still enforces the node budget, aggregate argument types and grouping-field membership.
func materializedHaving(expr *pb.Expression, grouped bool) bool {
	arg := nullTestOperand(expr)
	if expr.GetLiteral().GetType().GetPrimitive() == pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN ||
		arg.GetLiteral() != nil || materializedAggregate(arg.GetCall()) || aggregateComparison(expr, grouped) ||
		grouped && (arg.GetColumn() != nil || directComparison(expr)) {
		return true
	}
	call := expr.GetCall()
	switch call.GetFunction() {
	case pb.Function_FUNCTION_NOT, pb.Function_FUNCTION_AND, pb.Function_FUNCTION_OR:
		for _, child := range call.Arguments {
			if !materializedHaving(child, grouped) {
				return false
			}
		}
		return true
	}
	return false
}

// directComparison recognizes two direct fields or one field and a decimal or fixed-binary literal.
// The predicate binder compares the complete logical types, even when the literal is NULL.
func directComparison(expr *pb.Expression) bool {
	args := comparisonArgs(expr)
	if args == nil {
		return false
	}
	field, other := args[0], args[1]
	if field.GetColumn() == nil {
		field, other = other, field
	}
	typ := other.GetLiteral().GetType()
	return field.GetColumn() != nil && (other.GetColumn() != nil || typ.GetDecimal() != nil || typ.GetFixedBytes() != 0)
}

// aggregateComparison recognizes a binary comparison with at least one direct aggregate. The binder still checks
// argument types and resolves each bare column against the grouping keys.
func aggregateComparison(expr *pb.Expression, grouped bool) bool {
	aggregate := false
	for _, arg := range comparisonArgs(expr) {
		if materializedAggregate(arg.GetCall()) {
			aggregate = true
		} else if arg.GetLiteral() == nil && !(grouped && arg.GetColumn() != nil) {
			return false
		}
	}
	return aggregate
}

// comparisonArgs returns the operands of an ordinary or null-safe binary comparison, or nil for any other call.
func comparisonArgs(expr *pb.Expression) []*pb.Expression {
	c := expr.GetCall()
	if c.GetDistinct() || len(c.GetArguments()) != 2 {
		return nil
	}
	switch c.Function {
	case pb.Function_FUNCTION_EQUAL, pb.Function_FUNCTION_NOT_EQUAL, pb.Function_FUNCTION_IS_DISTINCT_FROM,
		pb.Function_FUNCTION_IS_NOT_DISTINCT_FROM, pb.Function_FUNCTION_LESS, pb.Function_FUNCTION_LESS_EQUAL,
		pb.Function_FUNCTION_GREATER, pb.Function_FUNCTION_GREATER_EQUAL:
		return c.Arguments
	}
	return nil
}

// nullTestOperand returns the single operand of a scalar null test, or nil for any other shape.
// The caller chooses whether its clause admits a direct field, a grouped aggregate, or neither.
func nullTestOperand(expr *pb.Expression) *pb.Expression {
	call := expr.GetCall()
	if (call.GetFunction() == pb.Function_FUNCTION_IS_NULL || call.GetFunction() == pb.Function_FUNCTION_IS_NOT_NULL) &&
		!call.Distinct && len(call.Arguments) == 1 {
		return call.Arguments[0]
	}
	return nil
}

// materializedAggregate checks grouped and ungrouped argument shapes. The binder checks their types;
// SUM admits integer and decimal literals subject to the binder's bounded-relation rules.
func materializedAggregate(call *pb.Call) bool {
	switch call.GetFunction() {
	case pb.Function_FUNCTION_SUM, pb.Function_FUNCTION_MIN, pb.Function_FUNCTION_MAX:
		if len(call.Arguments) != 1 {
			return false
		}
	case pb.Function_FUNCTION_COUNT:
	default:
		return false
	}
	switch len(call.Arguments) {
	case 0:
		return !call.Distinct
	case 1:
		arg := call.Arguments[0]
		return arg.GetColumn() != nil || arg.GetLiteral() != nil
	}
	return false
}

// aggregateResult recognizes a supported aggregate result or a direct null test on it. It does not admit
// nested aggregates or change which input types the binder accepts.
func aggregateResult(expr *pb.Expression) bool {
	return materializedAggregate(expr.GetCall()) || materializedAggregate(nullTestOperand(expr).GetCall())
}

// aggregateValue admits a direct aggregate, its null test, or a binary comparison involving an aggregate.
// Only an explicit group can supply a bare peer field, and the binder verifies that it is a grouping key.
func aggregateValue(e *pb.Expression, grouped bool) bool {
	return aggregateResult(e) || aggregateComparison(e, grouped)
}

// aggregateProfile selects a whole-relation implicit group, including one established only by a supported
// HAVING, ordering aggregate, null test or comparison involving an aggregate. A bare operand field cannot supply
// a value from the implicit group. Without a grouping expression a literal alone produces one row per input.
func aggregateProfile(q *pb.QueryPlan) fieldProfile {
	found := q.Having != nil // materializedProfile already checked its group scope and shape.
	for _, p := range q.Select {
		if p.GetExpression().GetLiteral() != nil {
			continue
		}
		if !aggregateValue(p.GetExpression(), false) {
			return ordinaryFields
		}
		found = true
	}
	for _, o := range q.OrderBy {
		if !aggregateValue(o.GetExpression(), false) {
			return ordinaryFields
		}
		found = true
	}
	if !found {
		return ordinaryFields
	}
	return aggregateFields
}

// rowSource describes one private VALUES relation. Numbered sources include a generated position, not a stored
// field or persistent row identity, to join caller-paired old and new parent images without relying on scan order.
type rowSource struct {
	// inlineSource denotes a MERGE input relation, not a stored target image with physical requiredness.
	inlineSource bool
	profile      fieldProfile
	table        model.ImTable
	batch        model.Batch
	nulls        map[int32]bool
	numbered     bool
	deleted      []bool
	// ordinal is the relation's position among one statement's private relations and selects its generated alias.
	// Zero opens the WITH clause; a later ordinal continues it and must be emitted directly after its predecessor.
	ordinal int
}

// bind checks the byte limit before copying a relation. The optional internal position is not a user field.
func (src rowSource) bind(ctx context.Context, sql *sqldb.Builder) (engine.Binding, error) {
	b, err := materializedWire(ctx, src.batch)
	if err != nil {
		return engine.Binding{}, err
	}
	return src.emit(ctx, sql, b)
}

// batchCells counts cells without traversing or copying rows. Frozen batches have uniform width and their total
// scalar count already fits the model's message bound. An absent input contributes zero cells, not a valid binding.
func batchCells(b model.Batch) int { return b.NumRows() * b.ResultSchema().NumColumns() }

// materializedWire checks the frozen input's cell count and encoded size before copying any rows.
func materializedWire(ctx context.Context, b model.Batch) (*pb.Batch, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if batchCells(b) > joinCells || b.EncodedBytes() > 4*sizes.MiB {
		return nil, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted,
			errors.Join(errors.New("materialized relation exceeds compiler bounds"), errors.ErrPermanent))
	}
	return b.Wire(), nil
}

// emit binds a caller-owned copy after the caller has checked its cell count and encoded size, alone or with a peer.
// It never reads src.batch.
func (src rowSource) emit(ctx context.Context, sql *sqldb.Builder, b *pb.Batch) (engine.Binding, error) {
	var zero engine.Binding
	t := src.table
	schema := t.GetSchema()
	width := schema.NumFields()
	if b == nil || width == 0 || width != len(b.Schema.Columns) ||
		t.GetID().IsZero() || t.GetMetadata().Location == "" {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("incomplete materialized relation"))
	}
	s, err := schema.MaterializedWire(ctx)
	if err != nil {
		return zero, err
	}
	cols := make(map[int32]string, len(s.Fields))
	alias := "_if_t" + strconv.Itoa(src.ordinal)
	if src.ordinal == 0 {
		sql.Add("WITH ")
	} else {
		sql.Add(", ")
	}
	sql.Ident(alias).Add("(")
	for i, f := range s.Fields {
		col := b.Schema.Columns[i]
		if f.Name != col.Label || !proto.Equal(f.Type, col.Type) {
			return zero, errors.ErrInvalidArgument(ctx, errors.New("materialized column differs from selected schema"))
		}
		if !src.profile.permits(f.Type) {
			return zero, unsupported(ctx, "unsupported materialized field type")
		}
		cols[f.Id] = fieldName(f.Id)
		if i != 0 {
			sql.Add(", ")
		}
		sql.Ident(cols[f.Id])
	}
	if src.numbered {
		sql.Add(", ").Ident("_if_pos")
	}
	if src.deleted != nil {
		sql.Add(", ").Ident("_if_deleted")
	}
	sql.Add(") AS (")
	if len(b.Rows) == 0 {
		sql.Add("SELECT ")
		for i, f := range s.Fields {
			if i != 0 {
				sql.Add(", ")
			}
			if err := rowLiteral(ctx, sql, &pb.Scalar{Type: f.Type, Value: &pb.Scalar_Null{Null: &pb.Null{}}}); err != nil {
				return zero, err
			}
		}
		if src.numbered {
			sql.Add(", CAST(0 AS BIGINT)")
		}
		if src.deleted != nil {
			sql.Add(", FALSE")
		}
		sql.Add(" WHERE FALSE")
	} else {
		sql.Add("VALUES ")
		for i, row := range b.Rows {
			if err := ctx.Err(); err != nil {
				return zero, err
			}
			if i != 0 {
				sql.Add(", ")
			}
			sql.Add("(")
			for j, cell := range row.Values {
				if j != 0 {
					sql.Add(", ")
				}
				if cell.GetNull() != nil && s.Fields[j].Required && !src.inlineSource && !src.nulls[s.Fields[j].Id] {
					return zero, errors.ErrInvalidArgument(ctx, errors.New("materialized required field is NULL"))
				}
				if err := rowLiteral(ctx, sql, cell); err != nil {
					return zero, err
				}
			}
			if src.numbered {
				sql.Add(", CAST(").Value(int64(i)).Add(" AS BIGINT)")
			}
			if src.deleted != nil {
				sql.Add(", CAST(").Value(src.deleted[i]).Add(" AS BOOLEAN)")
			}
			sql.Add(")")
		}
	}
	sql.Add(") ")
	return engine.Binding{Table: t.GetID(), Name: t.GetName(), Schema: t.GetSchema(), Metadata: t.GetMetadata(),
		LogicalAlias: t.GetName().Name(), Alias: alias, FieldNames: immutable.NewMap(cols)}, nil
}

// CheckRows compiles a count of FALSE rows for the table's own stored CHECK selected by key. Its only input
// relation is the bounded parameterized batch, never a native table of the same name. The caller must supply the
// trusted table and its complete authorized overlay rows; zero violations over an incomplete batch proves nothing.
// A direct column null test can bind the same logical types as a direct materialized projection.
func (c *Compiler) CheckRows(ctx context.Context, key model.ConstraintKey, t model.ImTable, batch model.Batch) (engine.Statement, error) {
	return c.scan(ctx, key, t, batch, checkRule)
}

// NotNullRows compiles a count of NULL candidates for exactly one stored NOT NULL rule on t. Only its field
// may carry a NULL contrary to Iceberg requiredness. The input may include any direct projection type:
// this scan tests presence, not ordering or equality. Other [Compiler.Rows] bounds and checks still apply.
// The scan, IS NOT NULL and field reference need at least three nodes and depth three. It neither authenticates
// the table or batch nor establishes complete enforcement or permission to publish.
func (c *Compiler) NotNullRows(ctx context.Context, key model.ConstraintKey, t model.ImTable, batch model.Batch) (engine.Statement, error) {
	return c.scan(ctx, key, t, batch, notNullRule)
}

// LocalRuleRows compiles a violation count for the selected stored single-table rule. The definition, not
// a caller-supplied kind, determines the operation. CHECK and NOT NULL count rows; UNIQUE and PK count
// conflicting groups. Foreign keys require a separately bound parent and cannot be evaluated by this call.
func (c *Compiler) LocalRuleRows(ctx context.Context, key model.ConstraintKey, t model.ImTable, b model.Batch) (engine.Statement, error) {
	return c.scan(ctx, key, t, b, anyLocalRule)
}

// probe selects which stored definitions a rule-specific entry point accepts.
type probe uint8

const (
	anyLocalRule probe = iota
	checkRule
	notNullRule
	uniqueRule
	primaryRule
	primaryNullRule
	mergeSourceRule
)

// scan resolves one definition once and dispatches only its actual stored kind.
func (c *Compiler) scan(ctx context.Context, k model.ConstraintKey, t model.ImTable, b model.Batch, want probe) (engine.Statement, error) {
	rule, err := storedRule(ctx, k, t)
	if err != nil {
		return engine.Statement{}, err
	}
	if c == nil || c.limits.Depth <= 0 || c.limits.Nodes <= 0 {
		return engine.Statement{}, errors.ErrInvalidArgument(ctx, errors.New("uninitialized query compiler"))
	}
	w := rule.Wire()
	switch {
	case w.GetCheck() != nil && (want == anyLocalRule || want == checkRule):
		return c.countRows(ctx, t, b, w.GetCheck().Predicate, 0)
	case w.GetNotNull() != nil && (want == anyLocalRule || want == notNullRule):
		id := w.GetNotNull().FieldId
		field := &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: id}}
		call := &pb.Call{Function: pb.Function_FUNCTION_IS_NOT_NULL, Arguments: []*pb.Expression{{Node: &pb.Expression_Column{Column: field}}}}
		return c.countRows(ctx, t, b, &pb.Expression{Node: &pb.Expression_Call{Call: call}}, id)
	case w.GetUnique() != nil && (want == anyLocalRule || want == uniqueRule):
		return c.keyRows(ctx, t, b, w.GetUnique(), uniqueRule)
	case w.GetPrimaryKey() != nil && (want == anyLocalRule || want == primaryRule):
		return c.keyRows(ctx, t, b, w.GetPrimaryKey(), primaryRule)
	case w.GetPrimaryKey() != nil && want == primaryNullRule:
		return c.keyRows(ctx, t, b, w.GetPrimaryKey(), primaryNullRule)
	}
	return engine.Statement{}, unsupported(ctx, "stored constraint not supported by this local scan")
}

// storedRule resolves one exact constraint key against the supplied table before materializing any rows.
func storedRule(ctx context.Context, key model.ConstraintKey, t model.ImTable) (model.Constraint, error) {
	var zero model.Constraint
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if t.GetID().IsZero() || t.GetID() != key.Table() || key.Constraint() == "" {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("constraint key does not select the materialized table"))
	}
	var rule model.Constraint
	found := false
	for _, candidate := range t.GetConstraints().All() {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		if candidate.ID() == key.Constraint() {
			if found {
				return zero, errors.ErrInvalidArgument(ctx, errors.New("constraint key selects multiple definitions"))
			}
			rule, found = candidate, true
		}
	}
	if !found {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("constraint definition absent from materialized table"))
	}
	return rule, nil
}

// countRows counts rows failing e against the private relation. Direct column null tests do not compare values.
// Only a generated NOT NULL predicate (nonzero id) may accept a candidate NULL in its physically required target.
func (c *Compiler) countRows(ctx context.Context, t model.ImTable, b model.Batch, e *pb.Expression, id int32) (engine.Statement, error) {
	sel, err := c.selection(ctx)
	if err != nil {
		return engine.Statement{}, err
	}
	src := rowSource{table: t, batch: b}
	if id != 0 {
		src.nulls = map[int32]bool{id: true}
	}
	if nullTestOperand(e).GetColumn() != nil {
		src.profile, sel.profile = projectFields, projectFields
	}
	binding, err := src.bind(ctx, sel.builder)
	if err != nil {
		return engine.Statement{}, err
	}
	return sel.check(ctx, e, binding)
}
