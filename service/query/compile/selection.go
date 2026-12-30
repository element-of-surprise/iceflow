package compile

import (
	"math"
	"slices"
	"strconv"

	"github.com/element-of-surprise/iceflow/internal/decimalsum"
	"github.com/element-of-surprise/iceflow/internal/decimaltext"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/engine"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/gostdlib/base/values/immutable"
	"github.com/gostdlib/db/sqldb"
)

// selection is one bounded compilation over at most two bound relations. Its optional source is a relation that a
// future engine would have to register under the exact generated table and field names. It opens no metadata or
// data files.
type selection struct {
	builder *sqldb.Builder
	profile fieldProfile
	// boundedScan identifies a complete, size-checked materialized single-table input, not a cursor window.
	boundedScan      bool
	sumRows          int
	depth, remaining int
	relation
	// right is the second relation of a supported join. When set, every column reference must name exactly one
	// relation's logical alias; neither relation resolves a reference on the other's behalf.
	right *relation
	// Each relation binds its own field objects, shared by its name and ID lookups.
	projected    map[distinctOrderKey]bool
	grouped      map[*pb.Field]bool
	filterBounds []decimalsum.Bound
	// Ungrouped SELECT, HAVING and single-relation ORDER BY share these flags during bounded traversal.
	projectionAggregate, projectionField bool
}

// fieldProfile describes the operations a materialized field may undergo outside the ordinary flat-key profile.
type fieldProfile uint8

const (
	ordinaryFields fieldProfile = iota
	projectFields
	compareFields
	aggregateFields
	joinFields
)

// permits allows decimal coefficients and fixed byte strings for direct projection, ordering, DISTINCT and aggregates.
// Joins may bind both types, but not floats. Floats may be bound in direct projections and whole-table aggregates;
// aggregate separately rejects floating extrema.
func (p fieldProfile) permits(t *pb.DataType) bool {
	k := t.GetPrimitive()
	if p == joinFields {
		return flatKey(t) || t.GetFixedBytes() != 0 || t.GetDecimal() != nil
	}
	if t.GetDecimal() != nil || t.GetFixedBytes() != 0 {
		return p == projectFields || p == compareFields || p == aggregateFields
	}
	return flatKey(t) || (p == projectFields || p == aggregateFields) &&
		(k == pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT32 || k == pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64)
}

// relation is one bound input's generated alias, its exact logical alias and its complete field maps.
type relation struct {
	alias, logical    string
	sumPrecision      uint32 // Decimal SUM precision supported by this input's possible non-NULL contributions.
	distinctPrecision uint32 // As above, without counting repetitions of a source row.
	byName            map[string]*pb.Field
	byID              map[int32]*pb.Field
}

// step checks cancellation and consumes one plan node before expanding it. Exceeding the compiler's fixed
// limits is permanent for an unchanged request, not a temporary shortage of execution capacity.
func (s *selection) step(ctx context.Context, depth int) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if depth > s.depth || s.remaining <= 0 {
		return errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.Join(errors.New("query exceeds compiler limits"), errors.ErrPermanent))
	}
	s.remaining--
	return nil
}

// fieldName returns the generated engine identifier of a resolved positive Iceberg field ID.
func fieldName(id int32) string { return "_if_f" + strconv.FormatInt(int64(id), 10) }

// flatKey admits integer, Boolean, date, time, UUID, string and byte-string values for grouping or duplicate elimination.
func flatKey(t *pb.DataType) bool {
	switch t.GetPrimitive() {
	case pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN, pb.PrimitiveType_PRIMITIVE_TYPE_INT32,
		pb.PrimitiveType_PRIMITIVE_TYPE_INT64, pb.PrimitiveType_PRIMITIVE_TYPE_DATE, pb.PrimitiveType_PRIMITIVE_TYPE_TIME,
		pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP, pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ,
		pb.PrimitiveType_PRIMITIVE_TYPE_UUID, pb.PrimitiveType_PRIMITIVE_TYPE_STRING, pb.PrimitiveType_PRIMITIVE_TYPE_BINARY:
		return true
	}
	return false
}

// distinctOrderKey identifies a bound field or binary scalar operation, with its optional null test and negation.
// literalPos is one-based; zero denotes no literal. NULL and integer zero are different keys.
type distinctOrderKey struct {
	field       *pb.Field
	test        pb.Function
	negated     bool
	op          pb.Function
	next        *pb.Field
	literalPos  int
	literalType pb.PrimitiveType
	null        bool
	integer     int64
}

// orderKey resolves the exact scalar that DISTINCT must already have projected. Neither operand alone nor the
// reversed pair denotes the same ordered expression. For one field and one integer literal, retain the position,
// nullness, integer width and value. Different widths can produce different results on overflow. A joined null
// test and its negation are distinct keys.
func (s *selection) orderKey(expr *pb.Expression) distinctOrderKey {
	var key distinctOrderKey
	if c := expr.GetCall(); s.right != nil && c.GetFunction() == pb.Function_FUNCTION_NOT && joinedNullOperand(expr) != nil {
		key.negated, expr = true, c.Arguments[0]
	}
	if operand := nullTestOperand(expr); operand != nil {
		key.test, expr = expr.GetCall().GetFunction(), operand
	}
	c := expr.GetCall()
	switch c.GetFunction() {
	case pb.Function_FUNCTION_COALESCE:
	case pb.Function_FUNCTION_ADD, pb.Function_FUNCTION_SUBTRACT, pb.Function_FUNCTION_MULTIPLY, pb.Function_FUNCTION_DIVIDE:
		if s.right != nil {
			return distinctOrderKey{}
		}
	default:
		key.field = s.field(expr.GetColumn())
		return key
	}
	if len(c.Arguments) != 2 || c.Distinct {
		return distinctOrderKey{}
	}
	key.op = c.Function
	if c.Arguments[0].GetColumn() != nil && c.Arguments[1].GetColumn() != nil {
		key.field, key.next = s.field(c.Arguments[0].GetColumn()), s.field(c.Arguments[1].GetColumn())
	} else if s.right == nil {
		for i, arg := range c.Arguments {
			lit := arg.GetLiteral()
			kind := lit.GetType().GetPrimitive()
			if !signedInteger(kind) {
				continue
			}
			f := s.field(c.Arguments[1-i].GetColumn())
			if f != nil && signedInteger(f.Type.GetPrimitive()) && (c.Function != pb.Function_FUNCTION_COALESCE || f.Type.EqualVT(lit.Type)) {
				key.field, key.literalPos = f, i+1
				key.literalType = kind
				key.null, key.integer = lit.GetNull() != nil, lit.GetInteger()
				break
			}
		}
	}
	return key
}

// beginSelect starts the projection and, for DISTINCT, tracks its orderable output keys.
func (s *selection) beginSelect(distinct bool) {
	s.builder.Add("SELECT ")
	if distinct {
		s.builder.Add("DISTINCT ")
		s.projected = make(map[distinctOrderKey]bool)
	}
}

// distinctKey applies binary string equality and records an orderable result for subsequent ordering.
// The caller must first admit the expression's type for duplicate elimination.
func (s *selection) distinctKey(typ *pb.DataType, expr *pb.Expression) {
	s.collateKey(typ)
	if k := s.orderKey(expr); k.field != nil {
		s.projected[k] = true
	}
}

// collateKey fixes string key equality and ordering without changing the result type or NULL handling.
func (s *selection) collateKey(t *pb.DataType) {
	if t.GetPrimitive() == pb.PrimitiveType_PRIMITIVE_TYPE_STRING {
		s.builder.Add(` COLLATE "C"`)
	}
}

// groupKey identifies one resolved grouping field in its generated input relation.
type groupKey struct {
	field *pb.Field
	alias string
}

// groupKeys charges each GROUP BY expression once. Only distinct, directly bound keys in the query profile
// are accepted; name and ID spellings resolve identically. The returned order is the order emitted into SQL.
func (s *selection) groupKeys(ctx context.Context, keys []*pb.Expression) ([]groupKey, error) {
	var bound []groupKey
	if len(keys) != 0 {
		s.grouped = make(map[*pb.Field]bool)
	}
	for _, key := range keys {
		if err := s.step(ctx, 2); err != nil {
			return nil, err
		}
		f, alias := s.resolve(key.GetColumn())
		if f == nil || s.grouped[f] {
			return nil, unsupported(ctx, "group keys must be distinct direct fields of the bound table")
		}
		if !flatKey(f.Type) && !((s.profile == compareFields || s.profile == joinFields) && s.profile.permits(f.Type)) {
			return nil, unsupported(ctx, "unsupported grouping key type for this query")
		}
		s.grouped[f] = true
		bound = append(bound, groupKey{f, alias})
	}
	return bound, nil
}

// emitGroup emits the resolved grouping tuple in declaration order with binary string collation.
func (s *selection) emitGroup(keys []groupKey) {
	for i, k := range keys {
		if i == 0 {
			s.builder.Add(" GROUP BY ")
		} else {
			s.builder.Add(", ")
		}
		s.builder.Ident(k.alias).Add(".").Ident(fieldName(k.field.Id))
		s.collateKey(k.field.Type)
	}
}

// page emits resolved ordering expressions with explicit null placement, followed by bound row counts. An implicit
// group has no free ordering fields; only aggregate arguments can read input. DISTINCT requires a projected order key
// or an exact repeat of a supported projected aggregate. A bounded single-table scan may also repeat a projected
// signed arithmetic expression or comparison; matching a subexpression or a commuted copy is not sufficient.
// String ordering is binary regardless of session collation. An absent limit emits no LIMIT; zero is an empty page.
// Row counts never wrap into negative operands.
func (s *selection) page(ctx context.Context, q *pb.QueryPlan) error {
	b := s.builder
	for i, o := range q.OrderBy {
		if err := s.step(ctx, 2); err != nil {
			return err
		}
		if s.projected != nil && !s.projected[s.orderKey(o.Expression)] {
			mayRepeat := materializedAggregate(o.Expression.GetCall()) ||
				(s.boundedScan || s.right != nil) && materializedAggregate(nullTestOperand(o.Expression).GetCall()) ||
				s.boundedScan && s.right == nil && comparisonArgs(o.Expression) != nil ||
				s.right != nil && aggregateComparison(o.Expression, s.grouped != nil)
			switch o.Expression.GetCall().GetFunction() {
			case pb.Function_FUNCTION_ADD, pb.Function_FUNCTION_SUBTRACT, pb.Function_FUNCTION_MULTIPLY, pb.Function_FUNCTION_DIVIDE:
				mayRepeat = s.boundedScan && s.right == nil
			}
			if !mayRepeat || !slices.ContainsFunc(q.Select, func(p *pb.Projection) bool {
				return o.Expression.EqualVT(p.Expression)
			}) {
				return unsupported(ctx, "DISTINCT ordering requires a projected order key")
			}
		}
		scope := inputScope
		if s.grouped != nil || s.projectionAggregate || q.Having != nil {
			scope = groupScope
		} else if s.right == nil {
			scope = projectionScope
		}
		if i == 0 {
			b.Add(" ORDER BY ")
		} else {
			b.Add(", ")
		}
		typ, err := s.expression(ctx, o.Expression, 3, scope)
		if err != nil {
			return err
		}
		if s.projectionAggregate && s.projectionField {
			return unsupported(ctx, "aggregate ordering cannot accompany ungrouped fields")
		}
		s.collateKey(typ)
		switch o.Direction {
		case pb.Direction_DIRECTION_ASCENDING:
			b.Add(" ASC")
		case pb.Direction_DIRECTION_DESCENDING:
			b.Add(" DESC")
		default:
			return unsupported(ctx, "unknown sort direction")
		}
		switch o.Nulls {
		case pb.NullOrder_NULL_ORDER_FIRST:
			b.Add(" NULLS FIRST")
		case pb.NullOrder_NULL_ORDER_LAST:
			b.Add(" NULLS LAST")
		default:
			return unsupported(ctx, "unknown null ordering")
		}
	}
	if q.GetLimit() > math.MaxInt64 || q.Offset > math.MaxInt64 {
		return unsupported(ctx, "page count exceeds signed native range")
	}
	if q.Limit != nil {
		b.Add(" LIMIT ").Value(int64(*q.Limit))
	}
	if q.Offset != 0 {
		b.Add(" OFFSET ").Value(int64(q.Offset))
	}
	return nil
}

// bind requires either no source and no bindings, or a complete, exact, collision-free single-table mapping.
// It checks what the compiler was given, not that a native reader can register the claimed columns.
func (s *selection) bind(ctx context.Context, from *pb.Relation, bindings immutable.Slice[engine.Binding]) error {
	if from == nil {
		if bindings.Len() != 0 {
			return errors.ErrInvalidArgument(ctx, errors.New("source-free plan has bindings"))
		}
		return nil
	}
	if err := s.step(ctx, 2); err != nil {
		return err
	}
	scan := from.GetTable()
	if scan == nil {
		return unsupported(ctx, "only one prebound table is supported")
	}
	if bindings.Len() != 1 {
		return errors.ErrInvalidArgument(ctx, errors.New("scan requires exactly one binding"))
	}
	b := bindings.Get(0)
	name := scan.GetTable()
	logical := scan.Alias
	if logical == "" {
		logical = name.GetName()
	}
	if b.Name.Name() != name.GetName() || b.Name.Namespace() != name.GetNamespace() || b.LogicalAlias != logical {
		return errors.ErrInvalidArgument(ctx, errors.New("scan does not match its prebound relation"))
	}
	return s.bindFields(ctx, b)
}

// bindFields validates the stable-ID to physical-column mapping of a single registered input.
func (s *selection) bindFields(ctx context.Context, b engine.Binding) error {
	return s.relation.bind(ctx, b, "_if_t0")
}

// bind validates one registered input's complete stable-ID to physical-column mapping under its expected generated
// alias and records its logical alias. It checks the mapping it is given, not that a native reader registered it.
func (r *relation) bind(ctx context.Context, b engine.Binding, alias string) error {
	if b.Table.IsZero() || b.Metadata.Location == "" || b.Alias != alias {
		return errors.ErrInvalidArgument(ctx, errors.New("incomplete table binding"))
	}
	schema := b.Schema.Wire()
	if schema == nil || b.FieldNames.Len() != len(schema.Fields) {
		return errors.ErrInvalidArgument(ctx, errors.New("incomplete physical field mapping"))
	}
	r.byName, r.byID = make(map[string]*pb.Field, len(schema.Fields)), make(map[int32]*pb.Field, len(schema.Fields))
	for _, f := range schema.Fields {
		if err := ctx.Err(); err != nil {
			return err
		}
		physical, ok := b.FieldNames.Get(f.Id)
		if !ok || physical != fieldName(f.Id) || r.byName[f.Name] != nil {
			return errors.ErrInvalidArgument(ctx, errors.New("invalid physical field mapping or duplicate field name"))
		}
		r.byName[f.Name], r.byID[f.Id] = f, f
	}
	r.alias, r.logical = b.Alias, b.LogicalAlias
	return nil
}

// aggregateFunction reports whether the compiler implements the aggregate, globally or per group.
func aggregateFunction(f pb.Function) bool {
	switch f {
	case pb.Function_FUNCTION_COUNT, pb.Function_FUNCTION_SUM, pb.Function_FUNCTION_MIN, pb.Function_FUNCTION_MAX:
		return true
	}
	return false
}

// decimalSumPrecision returns the widest input precision whose sum over at most rows fits decimal(38,s).
// It reserves one digit per power of ten needed to cover the row count, none for an empty or singleton input.
func decimalSumPrecision(rows int) uint32 {
	p := uint32(38)
	for n := rows - 1; n > 0; n /= 10 {
		p--
	}
	return p
}

// bindSumFilter captures required WHERE conjuncts, never HAVING or an outer join's ON.
func (s *selection) bindSumFilter(filter *pb.Expression) {
	s.filterBounds = decimalsum.Where(filter)
}

// aggregate emits COUNT, signed integer SUM or MIN/MAX over ordered values. SUM widens INT32 to INT64;
// bounded materialized aggregates also sum INT64 and decimal fields or literals with sufficient headroom in HUGEINT.
// The wide result retains the input scale at precision 38. A repeated literal needs headroom only for its actual
// coefficient, whereas a field needs it for its declared precision. A DISTINCT literal, DISTINCT direct grouping
// field or typed NULL needs none: at most one non-NULL value contributes to that sum in a group.
// A WHERE that fixes the field to a decimal literal needs headroom only for that coefficient; NULL contributes nothing.
// For DISTINCT fields of a join, neither repeated matches nor NULL extension adds distinct non-NULL values
// beyond the originating relation's row count. Ordinary field sums likewise exclude rows supplied only by NULL extension.
// Extrema keep their input type. SUM and extrema yield typed NULL without a non-NULL argument. The frozen plan
// ensures arity and excludes COUNT(DISTINCT *); the caller charges the aggregate node and this method charges its argument.
func (s *selection) aggregate(ctx context.Context, call *pb.Call, depth int) (*pb.DataType, error) {
	var typ *pb.DataType
	switch call.Function {
	case pb.Function_FUNCTION_COUNT:
		s.builder.Add("COUNT(")
	case pb.Function_FUNCTION_SUM:
		s.builder.Add("CAST(SUM(")
	case pb.Function_FUNCTION_MIN:
		s.builder.Add("MIN(")
	case pb.Function_FUNCTION_MAX:
		s.builder.Add("MAX(")
	default:
		return nil, unsupported(ctx, "unsupported global aggregate")
	}
	if len(call.Arguments) == 0 {
		s.builder.Add("*")
	} else {
		if call.Distinct {
			s.builder.Add("DISTINCT ")
		}
		var err error
		typ, err = s.expression(ctx, call.Arguments[0], depth+1, inputScope)
		if err != nil {
			return nil, err
		}
		if call.Distinct || call.Function == pb.Function_FUNCTION_MIN || call.Function == pb.Function_FUNCTION_MAX {
			s.collateKey(typ)
		}
	}
	s.builder.Add(")")
	if call.Function == pb.Function_FUNCTION_SUM {
		d := typ.GetDecimal()
		lit := call.Arguments[0].GetLiteral()
		direct := call.Arguments[0].GetColumn() != nil || lit != nil
		fits := d.GetPrecision() <= decimalSumPrecision(s.sumRows)
		if !fits && lit != nil {
			fits = call.Distinct || lit.GetNull() != nil || decimaltext.RepeatedFits(lit.GetDecimal(), s.sumRows)
		} else if !fits && direct {
			field, alias := s.resolve(call.Arguments[0].GetColumn())
			fits = call.Distinct && s.grouped[field]
			for _, bound := range s.filterBounds {
				f, a := s.resolve(bound.Column)
				if field != nil && f == field && a == alias && bound.Fits(call.Distinct, s.sumRows) {
					fits = true
					break
				}
			}
			if !fits && field != nil && s.right != nil {
				r := &s.relation
				if alias == s.right.alias {
					r = s.right
				}
				precision := r.sumPrecision
				if call.Distinct {
					precision = r.distinctPrecision
				}
				fits = d.GetPrecision() <= precision
			}
		}
		if (s.boundedScan || s.profile == joinFields) && direct &&
			(typ.GetPrimitive() == pb.PrimitiveType_PRIMITIVE_TYPE_INT64 || d != nil && fits) {
			s.builder.Add(" AS HUGEINT)")
			return &pb.DataType{Kind: &pb.DataType_Decimal{Decimal: &pb.DecimalType{Precision: 38, Scale: d.GetScale()}}}, nil
		}
		if typ.GetPrimitive() != pb.PrimitiveType_PRIMITIVE_TYPE_INT32 {
			return nil, unsupported(ctx, "SUM requires INT32, a supported bounded INT64 argument or a decimal argument with room for its sum")
		}
		s.builder.Add(" AS BIGINT)")
		return &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}, nil
	}
	if call.Function == pb.Function_FUNCTION_COUNT {
		return &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}, nil
	}
	if !orderedValue(typ) && !((s.profile == aggregateFields || s.profile == compareFields || s.profile == joinFields) && (typ.GetDecimal() != nil || typ.GetFixedBytes() != 0)) {
		return nil, unsupported(ctx, "MIN/MAX input has no ordering in this query profile")
	}
	return typ, nil
}

// orderedValue admits the types with a defined order for MIN/MAX and ordered comparison predicates.
func orderedValue(t *pb.DataType) bool {
	switch t.GetPrimitive() {
	case pb.PrimitiveType_PRIMITIVE_TYPE_INT32, pb.PrimitiveType_PRIMITIVE_TYPE_INT64,
		pb.PrimitiveType_PRIMITIVE_TYPE_DATE, pb.PrimitiveType_PRIMITIVE_TYPE_TIME,
		pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP, pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ,
		pb.PrimitiveType_PRIMITIVE_TYPE_UUID, pb.PrimitiveType_PRIMITIVE_TYPE_STRING, pb.PrimitiveType_PRIMITIVE_TYPE_BINARY:
		return true
	}
	return false
}

// field resolves a column in the bound relations without falling back from a missing ID to a name.
func (s *selection) field(c *pb.ColumnReference) *pb.Field {
	f, _ := s.resolve(c)
	return f
}

// resolve returns a column's field and the generated alias of the relation that binds it. A single relation also
// accepts an unqualified reference; a join requires one relation's exact logical alias. A miss returns a nil field.
func (s *selection) resolve(c *pb.ColumnReference) (*pb.Field, string) {
	if c == nil || s.alias == "" {
		return nil, ""
	}
	r := &s.relation
	switch {
	case s.right != nil && c.Binding == s.right.logical:
		r = s.right
	case s.right != nil && c.Binding != s.logical, c.Binding != "" && c.Binding != s.logical:
		return nil, ""
	}
	if _, ok := c.Column.(*pb.ColumnReference_Name); ok {
		return r.byName[c.GetName()], r.alias
	}
	return r.byID[c.GetFieldId()], r.alias
}

// exprScope selects the rows an expression can reference. Grouped projections, HAVING and grouped ORDER BY
// may use complete aggregates. An ungrouped projection tracks aggregate and free field occurrences separately.
// Each aggregate's argument switches back to input rows, where nested aggregates fail.
type exprScope uint8

const (
	inputScope exprScope = iota
	groupScope
	projectionScope
)

// expression emits one supported subtree and returns its logical type without coercing operands. Ordinary field
// references in groupScope must be grouping keys. In projectionScope it records aggregates and
// fields outside their arguments, including references inside predicates and COALESCE, without a second tree walk.
// A literal admitted by the field profile uses the same physical representation as a materialized cell.
func (s *selection) expression(ctx context.Context, e *pb.Expression, depth int, scope exprScope) (*pb.DataType, error) {
	if err := s.step(ctx, depth); err != nil {
		return nil, err
	}
	switch v := e.GetNode().(type) {
	case *pb.Expression_Literal:
		bind := literal
		if s.profile.permits(v.Literal.Type) {
			bind = rowLiteral
		}
		if err := bind(ctx, s.builder, v.Literal); err != nil {
			return nil, err
		}
		return v.Literal.Type, nil
	case *pb.Expression_Column:
		if s.right != nil && v.Column.GetBinding() == "" {
			return nil, unsupported(ctx, "joined column references must name their relation")
		}
		f, alias := s.resolve(v.Column)
		if f == nil {
			return nil, errors.ErrInvalidArgument(ctx, errors.New("column is absent from the bound schema"))
		}
		if scope == groupScope && !s.grouped[f] {
			return nil, unsupported(ctx, "group expression references an ungrouped input field")
		}
		if scope == projectionScope {
			s.projectionField = true
		}
		if !s.profile.permits(f.Type) {
			return nil, unsupported(ctx, "unsupported bound column type")
		}
		s.builder.Ident(alias).Add(".").Ident(fieldName(f.Id))
		if scope == groupScope {
			s.collateKey(f.Type)
		}
		return f.Type, nil
	case *pb.Expression_Call:
		if (scope == groupScope || scope == projectionScope) && aggregateFunction(v.Call.Function) {
			if scope == projectionScope {
				s.projectionAggregate = true
			}
			return s.aggregate(ctx, v.Call, depth)
		}
		switch v.Call.Function {
		case pb.Function_FUNCTION_ADD, pb.Function_FUNCTION_SUBTRACT, pb.Function_FUNCTION_MULTIPLY, pb.Function_FUNCTION_DIVIDE:
			return s.integerArithmetic(ctx, v.Call, depth, scope)
		case pb.Function_FUNCTION_COALESCE:
			return s.coalesce(ctx, v.Call, depth, scope)
		}
		if err := s.predicate(ctx, v.Call, depth, scope); err != nil {
			return nil, err
		}
		return &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN}}, nil
	}
	return nil, unsupported(ctx, "unsupported expression")
}

// integerArithmetic emits a native signed integer operation at the wider operand width. NULL propagates;
// overflow at that width is a native evaluation error. Integer division truncates toward zero. For a divisor
// that can be zero, a singleton list binds both operands once so NULL wins over a divide-by-zero fault.
func (s *selection) integerArithmetic(ctx context.Context, call *pb.Call, depth int, scope exprScope) (*pb.DataType, error) {
	if len(call.Arguments) != 2 || call.Distinct {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("integer arithmetic requires two scalar operands"))
	}
	divisor := call.Arguments[1].GetLiteral()
	guard := call.Function == pb.Function_FUNCTION_DIVIDE && divisor.GetNull() == nil && divisor.GetInteger() == 0
	if guard {
		s.builder.Add("list_transform([struct_pack(n := ")
	} else {
		s.builder.Add("(")
	}
	left, err := s.expression(ctx, call.Arguments[0], depth+1, scope)
	if err != nil {
		return nil, err
	}
	if !signedInteger(left.GetPrimitive()) {
		return nil, unsupported(ctx, "arithmetic requires signed integer operands")
	}
	switch call.Function {
	case pb.Function_FUNCTION_ADD:
		s.builder.Add(" + ")
	case pb.Function_FUNCTION_SUBTRACT:
		s.builder.Add(" - ")
	case pb.Function_FUNCTION_MULTIPLY:
		s.builder.Add(" * ")
	case pb.Function_FUNCTION_DIVIDE:
		if guard {
			s.builder.Add(", d := ")
		} else {
			s.builder.Add(" // ")
		}
	default:
		return nil, unsupported(ctx, "unsupported integer arithmetic operator")
	}
	right, err := s.expression(ctx, call.Arguments[1], depth+1, scope)
	if err != nil {
		return nil, err
	}
	if !signedInteger(right.GetPrimitive()) {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("arithmetic requires signed integer operands"))
	}
	if guard {
		s.builder.Add(")], lambda _if_pair: CASE WHEN _if_pair.n IS NOT NULL AND _if_pair.d = 0 THEN error('integer division by zero') ELSE _if_pair.n // _if_pair.d END)[1]")
	} else {
		s.builder.Add(")")
	}
	if right.GetPrimitive() == pb.PrimitiveType_PRIMITIVE_TYPE_INT64 {
		return right, nil
	}
	return left, nil
}

// signedInteger reports whether kind has a supported exact arithmetic width.
func signedInteger(kind pb.PrimitiveType) bool {
	return kind == pb.PrimitiveType_PRIMITIVE_TYPE_INT32 || kind == pb.PrimitiveType_PRIMITIVE_TYPE_INT64
}

// coalesce returns the first non-NULL value without implicit coercions. Every argument is compiled and charged,
// even one that constant folding or short-circuit evaluation could avoid executing. FreezeQuery requires at least one.
func (s *selection) coalesce(ctx context.Context, call *pb.Call, depth int, scope exprScope) (*pb.DataType, error) {
	s.builder.Add("COALESCE(")
	var result *pb.DataType
	for i, arg := range call.Arguments {
		if i != 0 {
			s.builder.Add(", ")
		}
		t, err := s.expression(ctx, arg, depth+1, scope)
		if err != nil {
			return nil, err
		}
		if i == 0 {
			result = t
		} else if !result.EqualVT(t) {
			return nil, errors.ErrInvalidArgument(ctx, errors.New("COALESCE requires identical argument types"))
		}
	}
	s.builder.Add(")")
	return result, nil
}

// predicate emits a parenthesized Boolean expression. The frozen plan guarantees arity and excludes DISTINCT
// on scalar calls. String comparisons, including null-safe equality, are binary regardless of session collation.
// Comparison operands must have the same complete logical type, including any fixed binary width.
// Boolean comparisons order false before true, without admitting Boolean MIN/MAX. NULL remains an SQL value:
// no predicate or operand is evaluated during compilation.
func (s *selection) predicate(ctx context.Context, call *pb.Call, depth int, scope exprScope) error {
	b, op := s.builder, call.Function
	b.Add("(")
	switch op {
	case pb.Function_FUNCTION_NOT:
		b.Add("NOT ")
	case pb.Function_FUNCTION_AND, pb.Function_FUNCTION_OR, pb.Function_FUNCTION_IS_NULL, pb.Function_FUNCTION_IS_NOT_NULL,
		pb.Function_FUNCTION_EQUAL, pb.Function_FUNCTION_NOT_EQUAL, pb.Function_FUNCTION_IS_DISTINCT_FROM, pb.Function_FUNCTION_IS_NOT_DISTINCT_FROM,
		pb.Function_FUNCTION_LESS, pb.Function_FUNCTION_LESS_EQUAL, pb.Function_FUNCTION_GREATER, pb.Function_FUNCTION_GREATER_EQUAL:
	default:
		return unsupported(ctx, "unsupported expression function")
	}
	var first *pb.DataType
	for i, e := range call.Arguments {
		if i != 0 {
			switch op {
			case pb.Function_FUNCTION_AND:
				b.Add(" AND ")
			case pb.Function_FUNCTION_OR:
				b.Add(" OR ")
			case pb.Function_FUNCTION_EQUAL:
				b.Add(" = ")
			case pb.Function_FUNCTION_NOT_EQUAL:
				b.Add(" <> ")
			case pb.Function_FUNCTION_LESS:
				b.Add(" < ")
			case pb.Function_FUNCTION_LESS_EQUAL:
				b.Add(" <= ")
			case pb.Function_FUNCTION_GREATER:
				b.Add(" > ")
			case pb.Function_FUNCTION_GREATER_EQUAL:
				b.Add(" >= ")
			case pb.Function_FUNCTION_IS_DISTINCT_FROM:
				b.Add(" IS DISTINCT FROM ")
			case pb.Function_FUNCTION_IS_NOT_DISTINCT_FROM:
				b.Add(" IS NOT DISTINCT FROM ")
			}
		}
		typ, err := s.expression(ctx, e, depth+1, scope)
		if err != nil {
			return err
		}
		switch op {
		case pb.Function_FUNCTION_AND, pb.Function_FUNCTION_OR, pb.Function_FUNCTION_NOT:
			if typ.GetPrimitive() != pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN {
				return errors.ErrInvalidArgument(ctx, errors.New("logical operator requires boolean operands"))
			}
		case pb.Function_FUNCTION_LESS, pb.Function_FUNCTION_LESS_EQUAL, pb.Function_FUNCTION_GREATER, pb.Function_FUNCTION_GREATER_EQUAL:
			extended := (s.profile == joinFields || s.profile == compareFields || s.profile == aggregateFields) &&
				(typ.GetDecimal() != nil || typ.GetFixedBytes() != 0)
			if typ.GetPrimitive() != pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN && !orderedValue(typ) && !extended {
				return unsupported(ctx, "ordered comparison requires a supported ordered type")
			}
			fallthrough
		case pb.Function_FUNCTION_EQUAL, pb.Function_FUNCTION_NOT_EQUAL, pb.Function_FUNCTION_IS_DISTINCT_FROM, pb.Function_FUNCTION_IS_NOT_DISTINCT_FROM:
			s.collateKey(typ)
			fallthrough
		default:
			if i != 0 && !first.EqualVT(typ) {
				return errors.ErrInvalidArgument(ctx, errors.New("comparison requires matching logical types"))
			}
		}
		first = typ
	}
	switch op {
	case pb.Function_FUNCTION_IS_NULL:
		b.Add(" IS NULL")
	case pb.Function_FUNCTION_IS_NOT_NULL:
		b.Add(" IS NOT NULL")
	}
	b.Add(")")
	return nil
}
