package model

import (
	"cmp"
	"fmt"
	"math"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/element-of-surprise/iceflow/internal/catalogname"
	pb "github.com/element-of-surprise/iceflow/proto"
	admin "github.com/element-of-surprise/iceflow/proto/admin"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/fieldid"
	"github.com/gostdlib/base/values/sizes"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// Structural parser ceilings for direct Go callers. They supplement, never replace, lower configured admission limits.
const (
	maxDepth = 128
	// MaxMessageOccurrences is the inclusive number of protobuf messages a frozen value may contain. Shared
	// subtrees count at each occurrence. Result producers can stop before constructing an unfreezable value.
	MaxMessageOccurrences = 100_000
	// MaxExpandedPayloadBytes is the inclusive total for strings, byte fields and repeated scalar payloads
	// across all message occurrences in one frozen value, not a bound on encoded size or process memory.
	MaxExpandedPayloadBytes = 64 * sizes.MiB
	cancelEvery             = 4096
)

const microsPerDay = 86_400_000_000

// wireMessage is a generated protobuf message type M that vtprotobuf can deep-copy.
type wireMessage[M any] interface {
	// ProtoMessage exposes the reflective view that prewalk traverses.
	protoreflect.ProtoMessage
	// CloneVT returns an independent deep copy of the message, or nil for a nil message.
	CloneVT() M
}

// sizedMessage exposes structural traversal and the encoded size of a generated request.
type sizedMessage interface {
	protoreflect.ProtoMessage
	SizeVT() int
}

// freezeCursor checks the complete request before sizing it recursively or copying its contained plan.
func freezeCursor(ctx context.Context, wire sizedMessage, plan *pb.QueryPlan, bytes int64) (Query, error) {
	if bytes <= 0 {
		return Query{}, errors.ErrInvalidArgument(ctx, errors.New("cursor request needs a positive byte limit"))
	}
	if err := prewalk(ctx, wire.ProtoReflect()); err != nil {
		return Query{}, boundaryError(ctx, err)
	}
	if int64(wire.SizeVT()) > bytes {
		return Query{}, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted,
			errors.Join(errors.New("cursor request exceeds its encoded byte limit"), errors.ErrPermanent))
	}
	owned, err := ownValidated(ctx, plan, normalizeQuery)
	return Query{wire: owned}, err
}

// freeze prewalks caller-owned input, deep-copies it, then validates and normalizes only the owned copy.
func freeze[M wireMessage[M]](ctx context.Context, wire M, validate func(M) error) (M, error) {
	var zero M
	if err := prewalk(ctx, wire.ProtoReflect()); err != nil {
		return zero, boundaryError(ctx, err)
	}
	return ownValidated(ctx, wire, validate)
}

// ownValidated clones a structurally checked message and gives only the private copy to its validator. Cancellation
// observed before cloning or after successful validation returns no value; neither operation is preemptible.
func ownValidated[M wireMessage[M]](ctx context.Context, wire M, validate func(M) error) (M, error) {
	var zero M
	if err := ctx.Err(); err != nil {
		return zero, boundaryError(ctx, err)
	}
	owned := wire.CloneVT()
	if err := validate(owned); err != nil {
		return zero, errors.ErrInvalidArgument(ctx, err)
	}
	if err := ctx.Err(); err != nil {
		return zero, boundaryError(ctx, err)
	}
	return owned, nil
}

// boundaryError keeps cancellation retryable; every structural failure is a permanent invalid argument.
func boundaryError(ctx context.Context, err error) error {
	switch {
	case errors.Is(err, context.Canceled):
		return errors.E(ctx, errors.CatRequest, errors.TypeCanceled, err)
	case errors.Is(err, context.DeadlineExceeded):
		return errors.E(ctx, errors.CatRequest, errors.TypeDeadlineExceeded, err)
	}
	return errors.ErrInvalidArgument(ctx, err)
}

// walker bounds a generic traversal so CloneVT and recursive validators never see cyclic or amplified graphs.
type walker struct {
	// ctx is checked for cancellation every cancelEvery message occurrences.
	ctx context.Context
	// occurrences counts the message occurrences visited so far against MaxMessageOccurrences.
	occurrences int
	// payload charges every occurrence of strings, bytes and scalar lists against MaxExpandedPayloadBytes.
	payload int
	// path holds the messages on the current recursion path. Meeting one of them again is a cycle; a subtree shared
	// by another path is not, and is charged again there.
	path map[protoreflect.ProtoMessage]bool
}

func prewalk(ctx context.Context, m protoreflect.Message) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	w := walker{ctx: ctx, path: map[protoreflect.ProtoMessage]bool{}}
	return w.message(m, 1)
}

// message counts every occurrence, so a shared subtree is charged each time it is reachable.
func (w *walker) message(m protoreflect.Message, depth int) error {
	if !m.IsValid() {
		return errors.New("message is nil")
	}
	if depth > maxDepth {
		return fmt.Errorf("message nesting exceeds %d levels", maxDepth)
	}
	w.occurrences++
	if w.occurrences > MaxMessageOccurrences {
		return fmt.Errorf("message graph exceeds %d occurrences", MaxMessageOccurrences)
	}
	if w.occurrences%cancelEvery == 0 {
		if err := w.ctx.Err(); err != nil {
			return err
		}
	}
	key := m.Interface()
	if w.path[key] {
		return errors.New("message graph is cyclic")
	}
	w.path[key] = true
	defer delete(w.path, key)

	if len(m.GetUnknown()) > 0 {
		return fmt.Errorf("%s has unknown fields", m.Descriptor().FullName())
	}
	if err := checkOneof(m); err != nil {
		return err
	}
	var err error
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		err = w.field(fd, v, depth)
		return err == nil
	})
	return err
}

// field checks populated field fd, whose value is v, of a message at depth. A map field is unsupported. A list of
// fixed-size scalars is charged for all its elements at once, after which only an enum list's elements are checked
// one by one; every other list's elements, and a singular value, are checked as values.
func (w *walker) field(fd protoreflect.FieldDescriptor, v protoreflect.Value, depth int) error {
	switch {
	case fd.IsMap():
		return fmt.Errorf("%s is an unsupported map field", fd.FullName())
	case !fd.IsList():
		return w.value(fd, v, depth)
	}
	list := v.List()
	// Packed scalars are charged up front because a shared slice is copied at every occurrence.
	if size := scalarSize(fd.Kind()); size > 0 {
		if err := w.spend(list.Len(), size); err != nil {
			return err
		}
		if fd.Kind() != protoreflect.EnumKind {
			return nil
		}
	}
	for i := range list.Len() {
		if err := w.value(fd, list.Get(i), depth); err != nil {
			return err
		}
	}
	return nil
}

// value checks v, one value of field fd of a message at depth. A message is walked one level deeper, a string or
// bytes value is charged for its length and a string must be valid UTF-8, and an enum must be a declared number.
// Other scalars need no check here.
func (w *walker) value(fd protoreflect.FieldDescriptor, v protoreflect.Value, depth int) error {
	switch fd.Kind() {
	case protoreflect.MessageKind, protoreflect.GroupKind:
		return w.message(v.Message(), depth+1)
	case protoreflect.StringKind:
		s := v.String()
		if err := w.spend(len(s), 1); err != nil {
			return err
		}
		if !utf8.ValidString(s) {
			return fmt.Errorf("%s is not valid UTF-8", fd.FullName())
		}
	case protoreflect.BytesKind:
		return w.spend(len(v.Bytes()), 1)
	case protoreflect.EnumKind:
		if fd.Enum().Values().ByNumber(v.Enum()) == nil {
			return fmt.Errorf("%s has an unknown enum number", fd.FullName())
		}
	}
	return nil
}

// spend charges count units of size bytes against the expanded payload budget without overflow.
func (w *walker) spend(count, size int) error {
	if count > (MaxExpandedPayloadBytes-w.payload)/size {
		return fmt.Errorf("expanded string and byte payload exceeds %d bytes", MaxExpandedPayloadBytes)
	}
	w.payload += count * size
	return nil
}

func scalarSize(kind protoreflect.Kind) int {
	switch kind {
	case protoreflect.BoolKind:
		return 1
	case protoreflect.EnumKind, protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Uint32Kind,
		protoreflect.Sfixed32Kind, protoreflect.Fixed32Kind, protoreflect.FloatKind:
		return 4
	case protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Uint64Kind,
		protoreflect.Sfixed64Kind, protoreflect.Fixed64Kind, protoreflect.DoubleKind:
		return 8
	}
	return 0
}

// checkOneof rejects typed-nil variant wrappers, which protoreflect reports as unset and CloneVT would preserve.
func checkOneof(m protoreflect.Message) error {
	var variant protoreflect.OneofDescriptor
	oneofs := m.Descriptor().Oneofs()
	for i := range oneofs.Len() {
		od := oneofs.Get(i)
		if od.IsSynthetic() {
			continue
		}
		if variant != nil {
			return fmt.Errorf("%s has more than one oneof", m.Descriptor().FullName())
		}
		variant = od
	}
	if variant == nil {
		return nil
	}
	set, known := variantSet(m.Interface())
	switch {
	case !known:
		return fmt.Errorf("%s has an unsupported oneof", m.Descriptor().FullName())
	case set && m.WhichOneof(variant) == nil:
		return fmt.Errorf("%s has a nil variant", variant.FullName())
	}
	return nil
}

// variantSet reports whether a reachable oneof interface is non-nil, including a typed-nil wrapper.
func variantSet(m protoreflect.ProtoMessage) (set, known bool) {
	switch x := m.(type) {
	case *pb.DataType:
		return x.Kind != nil, true
	case *pb.Scalar:
		return x.Value != nil, true
	case *pb.ColumnReference:
		return x.Column != nil, true
	case *pb.Expression:
		return x.Node != nil, true
	case *pb.Relation:
		return x.Source != nil, true
	case *pb.SnapshotSelection:
		return x.Selection != nil, true
	case *pb.Constraint:
		return x.Definition != nil, true
	case *pb.DataSource:
		return x.Source != nil, true
	case *pb.MergeWhen:
		return x.Action != nil, true
	case *pb.SchemaChange:
		return x.Change != nil, true
	case *pb.Operation:
		return x.Operation != nil, true
	case *admin.GrantSet:
		return x.Grants != nil, true
	}
	return false, false
}

// fieldIDs tracks field identities across one schema or one standalone type, including nested fields.
type fieldIDs map[int32]bool

// validSchema checks the schema header and all stable field IDs without retaining them.
func validSchema(s *pb.Schema) error {
	return schemaIDs(s, fieldIDs{})
}

// schemaIDs validates s and records each declared field ID in ids, including IDs inside nested types.
func schemaIDs(s *pb.Schema, ids fieldIDs) error {
	if s == nil {
		return errors.New("schema is missing")
	}
	if s.GetId() < 0 {
		return errors.New("schema ID is negative")
	}
	return tableFields(s.GetFields(), ids)
}

// tableFields checks a table declaration, including nested IDs, without imposing Iceberg's reserved metadata
// column range on standalone result types. The caller supplies an empty set and may reuse it for constraint binding.
func tableFields(fields []*pb.Field, ids fieldIDs) error {
	if err := validFields(fields, ids); err != nil {
		return err
	}
	return checkTableIDs(ids)
}

// checkTableIDs checks a complete set of table declarations against the Iceberg user allocation range.
func checkTableIDs(ids fieldIDs) error {
	for id := range ids {
		if !fieldid.User(id) {
			return errors.New("table field ID is reserved for Iceberg metadata")
		}
	}
	return nil
}

func validFields(fields []*pb.Field, ids fieldIDs) error {
	names := make(map[string]bool, len(fields))
	for _, f := range fields {
		if err := validField(f, ids); err != nil {
			return err
		}
		if f.GetName() == "" || names[f.GetName()] {
			return fmt.Errorf("field %d needs a nonempty name unique among its exact siblings", f.GetId())
		}
		names[f.GetName()] = true
	}
	return nil
}

func validField(f *pb.Field, ids fieldIDs) error {
	if f == nil {
		return errors.New("field is missing")
	}
	if f.GetId() <= 0 || ids[f.GetId()] {
		return fmt.Errorf("field ID %d is not positive and unique", f.GetId())
	}
	ids[f.GetId()] = true
	if err := validType(f.GetType(), ids); err != nil {
		return fmt.Errorf("field %d: %w", f.GetId(), err)
	}
	return nil
}

func validType(t *pb.DataType, ids fieldIDs) error {
	switch k := t.GetKind().(type) {
	case *pb.DataType_Primitive:
		if k.Primitive == pb.PrimitiveType_PRIMITIVE_TYPE_UNSPECIFIED {
			return errors.New("primitive type is unspecified")
		}
	case *pb.DataType_Decimal:
		if p := k.Decimal.GetPrecision(); p < 1 || p > 38 || k.Decimal.GetScale() > p {
			return errors.New("decimal needs precision 1 through 38 and scale no greater than precision")
		}
	case *pb.DataType_FixedBytes:
		if k.FixedBytes == 0 {
			return errors.New("fixed binary width is zero")
		}
	case *pb.DataType_Structure:
		return validFields(k.Structure.GetFields(), ids)
	case *pb.DataType_List:
		return validChild(k.List.GetElement(), false, ids)
	case *pb.DataType_Map:
		if err := validChild(k.Map.GetKey(), true, ids); err != nil {
			return err
		}
		return validChild(k.Map.GetValue(), false, ids)
	default:
		return errors.New("data type is unset")
	}
	return nil
}

// validChild checks a list element or map entry field; its name is not a sibling name.
func validChild(f *pb.Field, key bool, ids fieldIDs) error {
	if key && !f.GetRequired() {
		return errors.New("map key is not a required field")
	}
	return validField(f, ids)
}

// validResultSchema keeps result labels opaque: they may be empty, case-distinct or duplicated.
func validResultSchema(s *pb.ResultSchema) error {
	if s == nil {
		return errors.New("result schema is missing")
	}
	for i, c := range s.GetColumns() {
		if err := validType(c.GetType(), fieldIDs{}); err != nil {
			return fmt.Errorf("result column %d: %w", i, err)
		}
	}
	return nil
}

func validBatch(b *pb.Batch) error {
	if b == nil {
		return errors.New("batch is missing")
	}
	if err := validResultSchema(b.GetSchema()); err != nil {
		return err
	}
	columns := b.GetSchema().GetColumns()
	for r, row := range b.GetRows() {
		if len(row.GetValues()) != len(columns) {
			return fmt.Errorf("row %d width differs from the result schema", r)
		}
		for c, value := range row.GetValues() {
			if !value.GetType().EqualVT(columns[c].GetType()) {
				return fmt.Errorf("row %d column %d type differs from the result schema", r, c)
			}
			if err := validValue(value, false); err != nil {
				return fmt.Errorf("row %d column %d: %w", r, c, err)
			}
		}
	}
	return nil
}

// validScalar checks a standalone literal. CHECK literals must also be finite.
func validScalar(s *pb.Scalar, check bool) error {
	if s == nil {
		return errors.New("scalar is missing")
	}
	if err := validType(s.GetType(), fieldIDs{}); err != nil {
		return err
	}
	return validValue(s, check)
}

// validValue checks the selected arm against an already validated logical type.
func validValue(s *pb.Scalar, check bool) error {
	switch s.GetValue().(type) {
	case nil:
		return errors.New("scalar value is unset")
	case *pb.Scalar_Null:
		return nil
	}
	ok := false
	switch k := s.GetType().GetKind().(type) {
	case *pb.DataType_Primitive:
		ok = primitiveValue(k.Primitive, s.GetValue(), check)
	case *pb.DataType_Decimal:
		v, decimal := s.GetValue().(*pb.Scalar_Decimal)
		ok = decimal && canonicalDecimal(v.Decimal, k.Decimal.GetPrecision())
	case *pb.DataType_FixedBytes:
		v, binary := s.GetValue().(*pb.Scalar_Binary)
		ok = binary && uint64(len(v.Binary)) == uint64(k.FixedBytes)
	default:
		return errors.New("v1 cannot represent a non-null compound scalar")
	}
	if !ok {
		return errors.New("scalar value does not match its logical type")
	}
	return nil
}

const (
	float32Exponent = 0x7f800000
	float64Exponent = 0x7ff0000000000000
)

// primitiveValue preserves exact arms: float bits are never converted, and integers are range-checked by width.
func primitiveValue(p pb.PrimitiveType, value any, check bool) bool {
	switch v := value.(type) {
	case *pb.Scalar_Boolean:
		return p == pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN
	case *pb.Scalar_Integer:
		return p == pb.PrimitiveType_PRIMITIVE_TYPE_INT64 ||
			p == pb.PrimitiveType_PRIMITIVE_TYPE_INT32 && v.Integer >= math.MinInt32 && v.Integer <= math.MaxInt32
	case *pb.Scalar_Float32Bits:
		return p == pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT32 && (!check || v.Float32Bits&float32Exponent != float32Exponent)
	case *pb.Scalar_Float64Bits:
		return p == pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64 && (!check || v.Float64Bits&float64Exponent != float64Exponent)
	case *pb.Scalar_Text:
		return p == pb.PrimitiveType_PRIMITIVE_TYPE_STRING
	case *pb.Scalar_Binary:
		return p == pb.PrimitiveType_PRIMITIVE_TYPE_BINARY
	case *pb.Scalar_Uuid:
		return p == pb.PrimitiveType_PRIMITIVE_TYPE_UUID && len(v.Uuid) == 16
	case *pb.Scalar_Temporal:
		switch p {
		case pb.PrimitiveType_PRIMITIVE_TYPE_DATE:
			return v.Temporal >= math.MinInt32 && v.Temporal <= math.MaxInt32
		case pb.PrimitiveType_PRIMITIVE_TYPE_TIME:
			return v.Temporal >= 0 && v.Temporal < microsPerDay
		case pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP, pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ:
			return true
		}
	}
	return false
}

// canonicalDecimal accepts unscaled integer text with no plus sign, leading zero or negative zero.
func canonicalDecimal(text string, precision uint32) bool {
	digits := strings.TrimPrefix(text, "-")
	return digits != "" && uint64(len(digits)) <= uint64(precision) && (digits == "0" || digits[0] != '0') &&
		text != "-0" && strings.Trim(digits, "0123456789") == ""
}

// normalizeQuery validates query shape and fills documented ordering defaults on the owned copy.
// Name binding, types, grouping and authorization belong to the compiler and admission gates.
func normalizeQuery(q *pb.QueryPlan) error {
	if q == nil {
		return errors.New("query plan is missing")
	}
	if len(q.GetSelect()) == 0 {
		return errors.New("query plan has no projections")
	}
	if q.GetFrom() != nil {
		if err := normalizeRelation(q.GetFrom(), map[string]bool{}); err != nil {
			return err
		}
	}
	for _, p := range q.GetSelect() {
		if err := validExpression(p.GetExpression(), false); err != nil {
			return fmt.Errorf("projection: %w", err)
		}
	}
	if err := cmp.Or(optionalExpression(q.GetFilter()), optionalExpression(q.GetHaving())); err != nil {
		return err
	}
	for _, e := range q.GetGroupBy() {
		if err := validExpression(e, false); err != nil {
			return fmt.Errorf("group by: %w", err)
		}
	}
	for _, o := range q.GetOrderBy() {
		if err := validExpression(o.GetExpression(), false); err != nil {
			return fmt.Errorf("order by: %w", err)
		}
		if o.Direction == pb.Direction_DIRECTION_UNSPECIFIED {
			o.Direction = pb.Direction_DIRECTION_ASCENDING
		}
		if o.Nulls == pb.NullOrder_NULL_ORDER_UNSPECIFIED {
			o.Nulls = pb.NullOrder_NULL_ORDER_LAST
			if o.Direction == pb.Direction_DIRECTION_DESCENDING {
				o.Nulls = pb.NullOrder_NULL_ORDER_FIRST
			}
		}
	}
	return nil
}

// normalizeRelation validates one relation scope. Explicit aliases are unique there by exact bytes.
func normalizeRelation(r *pb.Relation, aliases map[string]bool) error {
	alias := ""
	switch s := r.GetSource().(type) {
	case *pb.Relation_Table:
		if err := validTable(s.Table.GetTable()); err != nil {
			return err
		}
		alias = s.Table.GetAlias()
	case *pb.Relation_Join:
		return normalizeJoin(s.Join, aliases)
	case *pb.Relation_Derived:
		if err := normalizeQuery(s.Derived.GetQuery()); err != nil {
			return fmt.Errorf("derived relation: %w", err)
		}
		alias = s.Derived.GetAlias()
	default:
		return errors.New("relation is unset")
	}
	if alias != "" {
		if aliases[alias] {
			return errors.New("relation alias repeats within one scope")
		}
		aliases[alias] = true
	}
	return nil
}

func normalizeJoin(j *pb.Join, aliases map[string]bool) error {
	switch {
	case j.GetKind() == pb.JoinKind_JOIN_KIND_UNSPECIFIED:
		return errors.New("join kind is unspecified")
	case (j.GetKind() == pb.JoinKind_JOIN_KIND_CROSS) != (j.GetPredicate() == nil):
		return errors.New("cross joins omit a predicate and other joins require one")
	}
	if err := normalizeRelation(j.GetLeft(), aliases); err != nil {
		return err
	}
	if err := normalizeRelation(j.GetRight(), aliases); err != nil {
		return err
	}
	return optionalExpression(j.GetPredicate())
}

func optionalExpression(e *pb.Expression) error {
	if e == nil {
		return nil
	}
	return validExpression(e, false)
}

// validExpression checks a query expression, or a stored row-local CHECK expression when check is set.
func validExpression(e *pb.Expression, check bool) error {
	switch n := e.GetNode().(type) {
	case *pb.Expression_Column:
		return validColumn(n.Column, check)
	case *pb.Expression_Literal:
		return validScalar(n.Literal, check)
	case *pb.Expression_Call:
		return validCall(n.Call, check)
	}
	return errors.New("expression is unset")
}

// validColumn checks an expression reference, restricting stored checks to this table's user field IDs.
func validColumn(c *pb.ColumnReference, check bool) error {
	switch col := c.GetColumn().(type) {
	case *pb.ColumnReference_Name:
		if col.Name == "" || check {
			return errors.New("column name is empty or names a stored check column")
		}
	case *pb.ColumnReference_FieldId:
		if col.FieldId <= 0 {
			return errors.New("column field ID is not positive")
		}
		if check && !fieldid.User(col.FieldId) {
			return errors.New("stored check references an Iceberg metadata column")
		}
	default:
		return errors.New("column reference is unset")
	}
	if check && c.GetBinding() != "" {
		return errors.New("stored check column has a cross-table binding")
	}
	return nil
}

// validCall enforces the declared function allowlist and arity; type compatibility is a compiler gate.
func validCall(c *pb.Call, check bool) error {
	n := len(c.GetArguments())
	ok, aggregate := false, false
	switch c.GetFunction() {
	case pb.Function_FUNCTION_EQUAL, pb.Function_FUNCTION_NOT_EQUAL, pb.Function_FUNCTION_LESS,
		pb.Function_FUNCTION_LESS_EQUAL, pb.Function_FUNCTION_GREATER, pb.Function_FUNCTION_GREATER_EQUAL,
		pb.Function_FUNCTION_ADD, pb.Function_FUNCTION_SUBTRACT, pb.Function_FUNCTION_MULTIPLY,
		pb.Function_FUNCTION_DIVIDE, pb.Function_FUNCTION_IS_DISTINCT_FROM, pb.Function_FUNCTION_IS_NOT_DISTINCT_FROM:
		ok = n == 2
	case pb.Function_FUNCTION_NOT, pb.Function_FUNCTION_IS_NULL, pb.Function_FUNCTION_IS_NOT_NULL:
		ok = n == 1
	case pb.Function_FUNCTION_AND, pb.Function_FUNCTION_OR:
		ok = n >= 2
	case pb.Function_FUNCTION_COALESCE:
		// Stored CHECK expressions use the stricter persisted arity.
		ok = n >= 1 && (!check || n >= 2)
	case pb.Function_FUNCTION_COUNT:
		// Zero arguments means COUNT(*), which has no column to make distinct.
		ok, aggregate = n <= 1 && (!c.GetDistinct() || n == 1), true
	case pb.Function_FUNCTION_SUM, pb.Function_FUNCTION_MIN, pb.Function_FUNCTION_MAX, pb.Function_FUNCTION_AVERAGE:
		ok, aggregate = n == 1, true
	}
	switch {
	case !ok:
		return errors.New("call function is unspecified or has the wrong number of arguments")
	case c.GetDistinct() && !aggregate:
		return errors.New("DISTINCT applies only to aggregate calls")
	case check && aggregate:
		return errors.New("stored check uses an aggregate call")
	}
	for _, a := range c.GetArguments() {
		if err := validExpression(a, check); err != nil {
			return err
		}
	}
	return nil
}

// normalizeConstraint validates a stored definition, or a new definition whose ID only execution may allocate.
func normalizeConstraint(c *pb.Constraint, creating bool) error {
	switch {
	case c == nil:
		return errors.New("constraint is missing")
	case creating && c.GetId() != "":
		return errors.New("new constraint supplies an ID; execution allocates it")
	case !creating && !canonicalUUID(c.GetId()):
		return errors.New("constraint ID is not a canonical non-nil UUID")
	case c.GetName() == "":
		return errors.New("constraint name is empty")
	case c.GetInitiallyDeferred() && !c.GetDeferrable():
		return errors.New("initially deferred constraint is not deferrable")
	}
	switch d := c.GetDefinition().(type) {
	case *pb.Constraint_NotNull:
		if c.GetDeferrable() || !fieldid.User(d.NotNull.GetFieldId()) {
			return errors.New("not-null constraint is deferrable or lacks a user field ID")
		}
	case *pb.Constraint_Check:
		if c.GetDeferrable() {
			return errors.New("check constraint is deferrable")
		}
		if err := validExpression(d.Check.GetPredicate(), true); err != nil {
			return fmt.Errorf("check: %w", err)
		}
	case *pb.Constraint_Unique:
		return validFieldList(d.Unique.GetFieldIds())
	case *pb.Constraint_PrimaryKey:
		return validFieldList(d.PrimaryKey.GetFieldIds())
	case *pb.Constraint_ForeignKey:
		return normalizeForeignKey(d.ForeignKey, creating)
	default:
		return errors.New("constraint definition is unset")
	}
	return nil
}

// validFieldList requires nonempty, distinct user field IDs. A monotone prefix already has distinct IDs, so if only
// the last ID breaks order it needs just a membership check. Earlier reversals use a sorted copy to preserve order.
func validFieldList(ids []int32) error {
	if !userFields(ids) {
		return errors.New("expected a nonempty list of Iceberg user field IDs")
	}
	if len(ids) > 1 {
		descending := ids[1] < ids[0]
		for i, id := range ids[1:] {
			if id == ids[i] {
				return errors.New("field ID list repeats an ID")
			}
			if (id < ids[i]) != descending {
				if i == len(ids)-2 {
					if slices.Contains(ids[:i], id) {
						return errors.New("field ID list repeats an ID")
					}
					return nil
				}
				sorted := slices.Clone(ids)
				slices.Sort(sorted)
				if len(slices.Compact(sorted)) != len(ids) {
					return errors.New("field ID list repeats an ID")
				}
				break
			}
		}
	}
	return nil
}

// userFields requires at least one Iceberg user field ID and permits repeated mappings.
func userFields(ids []int32) bool {
	return len(ids) != 0 && !slices.ContainsFunc(ids, func(id int32) bool { return !fieldid.User(id) })
}

// normalizeForeignKey keeps child mappings as given; eligible parent keys and types are bound during integrity checks.
func normalizeForeignKey(fk *pb.ForeignKeyConstraint, creating bool) error {
	if !userFields(fk.GetChildFieldIds()) {
		return errors.New("expected a nonempty list of foreign key child user field IDs")
	}
	if !canonicalUUID(fk.GetParentTableUuid()) || !canonicalUUID(fk.GetParentConstraintId()) {
		return errors.New("foreign key parent identity is not a canonical non-nil UUID")
	}
	for _, action := range []*pb.ReferenceAction{&fk.OnDelete, &fk.OnUpdate} {
		if *action != pb.ReferenceAction_REFERENCE_ACTION_UNSPECIFIED {
			continue
		}
		if !creating {
			return errors.New("stored foreign key action is unspecified")
		}
		*action = pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION
	}
	return nil
}

// validIdentifier accepts exact namespace or table text; case and Unicode are preserved, never folded.
func validIdentifier(s string) bool {
	return catalogname.Valid(s)
}

func validTable(t *pb.TableIdentifier) error {
	if !validIdentifier(t.GetNamespace()) || !validIdentifier(t.GetName()) {
		return errors.New("table identifier is missing or malformed")
	}
	return nil
}

// validPrincipal checks representation only; the authenticating provider established the identity.
func validPrincipal(p Principal) error {
	for _, s := range []string{p.Provider, p.TenantID, p.SubjectID} {
		if s == "" || !utf8.ValidString(s) {
			return errors.New("principal fields are not nonempty valid UTF-8")
		}
	}
	if p.Provider == "entra" && (!canonicalUUID(p.TenantID) || !canonicalUUID(p.SubjectID)) {
		return errors.New("entra principal identities are not canonical non-nil UUIDs")
	}
	return nil
}

func wirePrincipal(p *pb.Principal) Principal {
	return Principal{Provider: p.GetProvider(), TenantID: p.GetTenantId(), SubjectID: p.GetSubjectId()}
}

// normalizeRequest checks request shape and canonicalizes declared sets on the owned copy. Freshness, schema
// binding, effective dependencies and authorization remain later gates; nothing here allocates identities.
func normalizeRequest(r *pb.ExecuteTransactionRequest) error {
	switch {
	case r == nil:
		return errors.New("request is missing")
	case r.GetVersion() != 1:
		return errors.New("request protocol version is unsupported")
	case r.GetIdempotencyKey() == "":
		return errors.New("idempotency key is empty")
	case len(r.GetOperations()) == 0:
		return errors.New("request has no operations")
	}
	// Only the representation is checked; admission compares the deadline with its clock and caps it.
	if r.GetDeadline() == nil || r.GetDeadline().CheckValid() != nil {
		return errors.New("deadline is missing or not a valid protobuf timestamp")
	}
	if err := cmp.Or(normalizeSet(r.GetReadSet()), normalizeSet(r.GetWriteSet())); err != nil {
		return err
	}
	writes := len(r.GetWriteSet()) > 0
	for i, op := range r.GetOperations() {
		if err := normalizeOperation(op, writes); err != nil {
			return fmt.Errorf("operation %d: %w", i, err)
		}
	}
	for i, result := range r.GetResults() {
		if uint64(result.GetOperation()) >= uint64(len(r.GetOperations())) {
			return fmt.Errorf("result %d operation index is out of range", i)
		}
		if err := normalizeQuery(result.GetQuery()); err != nil {
			return fmt.Errorf("result %d: %w", i, err)
		}
	}
	return nil
}

// normalizeSet sorts one declared set by exact namespace then name. The read and write sets may overlap.
func normalizeSet(set []*pb.TableIdentifier) error {
	for _, t := range set {
		if err := validTable(t); err != nil {
			return err
		}
	}
	slices.SortFunc(set, compareTables)
	for i := 1; i < len(set); i++ {
		if compareTables(set[i-1], set[i]) == 0 {
			return errors.New("declared table set repeats a member")
		}
	}
	return nil
}

func compareTables(a, b *pb.TableIdentifier) int {
	return cmp.Or(strings.Compare(a.GetNamespace(), b.GetNamespace()), strings.Compare(a.GetName(), b.GetName()))
}

func normalizeOperation(op *pb.Operation, writes bool) error {
	switch o := op.GetOperation().(type) {
	case nil:
		return errors.New("operation is unset")
	case *pb.Operation_Query:
		return normalizeQuery(o.Query)
	}
	if !writes {
		return errors.New("mutation requires a nonempty write set")
	}
	switch o := op.GetOperation().(type) {
	case *pb.Operation_Create:
		return normalizeCreate(o.Create)
	case *pb.Operation_Drop:
		return validTable(o.Drop.GetTable())
	case *pb.Operation_Append:
		return cmp.Or(validTable(o.Append.GetTable()), normalizeSource(o.Append.GetSource()))
	case *pb.Operation_Update:
		u := o.Update
		return cmp.Or(validTable(u.GetTable()), validAssignments(u.GetAssignments()), optionalExpression(u.GetPredicate()))
	case *pb.Operation_Delete:
		return cmp.Or(validTable(o.Delete.GetTable()), optionalExpression(o.Delete.GetPredicate()))
	case *pb.Operation_Merge:
		return normalizeMerge(o.Merge)
	case *pb.Operation_Evolve:
		return validEvolve(o.Evolve)
	case *pb.Operation_AddConstraint:
		return cmp.Or(validTable(o.AddConstraint.GetTable()), normalizeConstraint(o.AddConstraint.GetConstraint(), true))
	case *pb.Operation_DropConstraint:
		return validReference(o.DropConstraint.GetConstraint())
	case *pb.Operation_ConstraintMode:
		return validModes(o.ConstraintMode)
	case *pb.Operation_Restore:
		return validRestore(o.Restore)
	}
	return errors.New("operation is unsupported")
}

// normalizeCreate validates new constraint definitions in creation mode and checks local references against the
// supplied schema. No parent key or CHECK type is resolved here. Table and constraint IDs are allocated later.
// It validates the explicit initial ACL or, for a command recorded before it existed, the deprecated ACL, and rejects
// a table that sets both.
func normalizeCreate(c *pb.CreateTable) error {
	ids := fieldIDs{}
	if err := cmp.Or(validTable(c.GetTable()), schemaIDs(c.GetSchema(), ids)); err != nil {
		return err
	}
	names := make(map[string]bool, len(c.GetConstraints()))
	primary := false
	for i, constraint := range c.GetConstraints() {
		if err := normalizeConstraint(constraint, true); err != nil {
			return err
		}
		if !declaredConstraintFields(constraint, ids) {
			return fmt.Errorf("new constraint %d references an undeclared field ID", i)
		}
		if names[constraint.GetName()] || primary && constraint.GetPrimaryKey() != nil {
			return errors.New("new table repeats a constraint name or primary key")
		}
		names[constraint.GetName()] = true
		primary = primary || constraint.GetPrimaryKey() != nil
	}
	grants := c.GetAcl()
	if c.GetInitialAcl() != nil {
		if len(grants) != 0 {
			return errors.New("new table sets both the initial and the deprecated ACL")
		}
		grants = c.GetInitialAcl().GetGrants()
	}
	principals := make(map[Principal]bool, len(grants))
	for _, grant := range grants {
		p := wirePrincipal(grant.GetPrincipal())
		if err := validPrincipal(p); err != nil {
			return err
		}
		if grant.GetPermission() == pb.TablePermission_TABLE_PERMISSION_UNSPECIFIED || principals[p] {
			return errors.New("new table grant permission is unspecified or its principal repeats")
		}
		principals[p] = true
	}
	return nil
}

// declaredConstraintFields checks local field existence only, on a structurally validated constraint definition.
// Struct, list and map child IDs count as declared; binding determines whether a declared field is eligible.
// For a foreign key, only the child fields refer to this schema. Ordered mappings are never rewritten.
func declaredConstraintFields(c *pb.Constraint, ids fieldIDs) bool {
	var fields []int32
	switch d := c.GetDefinition().(type) {
	case *pb.Constraint_NotNull:
		return ids[d.NotNull.GetFieldId()]
	case *pb.Constraint_Check:
		return declaredCheckFields(d.Check.GetPredicate(), ids)
	case *pb.Constraint_Unique:
		fields = d.Unique.GetFieldIds()
	case *pb.Constraint_PrimaryKey:
		fields = d.PrimaryKey.GetFieldIds()
	case *pb.Constraint_ForeignKey:
		fields = d.ForeignKey.GetChildFieldIds()
	default:
		return false
	}
	for _, id := range fields {
		if !ids[id] {
			return false
		}
	}
	return true
}

// declaredCheckFields requires every column reference in an already validated CHECK expression to exist.
func declaredCheckFields(e *pb.Expression, ids fieldIDs) bool {
	switch n := e.GetNode().(type) {
	case *pb.Expression_Column:
		return ids[n.Column.GetFieldId()]
	case *pb.Expression_Literal:
		return true
	case *pb.Expression_Call:
		for _, arg := range n.Call.GetArguments() {
			if !declaredCheckFields(arg, ids) {
				return false
			}
		}
		return true
	}
	return false
}

func normalizeSource(s *pb.DataSource) error {
	switch src := s.GetSource().(type) {
	case *pb.DataSource_Rows:
		return validBatch(src.Rows)
	case *pb.DataSource_Query:
		return normalizeQuery(src.Query)
	}
	return errors.New("data source is unset")
}

// validAssignments requires distinct Iceberg user column targets; existence and type compatibility are binding checks.
func validAssignments(assignments []*pb.Assignment) error {
	if len(assignments) == 0 {
		return errors.New("assignments are empty")
	}
	ids := make(fieldIDs, len(assignments))
	for _, a := range assignments {
		if !fieldid.User(a.GetFieldId()) || ids[a.GetFieldId()] {
			return errors.New("assignment target is not a user field ID or repeats")
		}
		ids[a.GetFieldId()] = true
		if err := validExpression(a.GetValue(), false); err != nil {
			return err
		}
	}
	return nil
}

// normalizeMerge checks the shape of the clauses and any explicit key reference. A legacy request without
// a reference keeps its original encoding; freezing neither infers a key nor authorizes execution.
func normalizeMerge(m *pb.Merge) error {
	if err := cmp.Or(validTable(m.GetTable()), normalizeSource(m.GetSource()), optionalExpression(m.GetPredicate())); err != nil {
		return err
	}
	if len(m.GetWhen()) == 0 {
		return errors.New("merge has no clauses")
	}
	if m.TargetKey != nil {
		if err := validReference(m.TargetKey); err != nil {
			return err
		}
	}
	for _, w := range m.GetWhen() {
		_, inserts := w.GetAction().(*pb.MergeWhen_Insert)
		switch {
		case w.GetMatch() == pb.MatchKind_MATCH_KIND_UNSPECIFIED || w.GetAction() == nil:
			return errors.New("merge clause match kind or action is unset")
		case inserts != (w.GetMatch() == pb.MatchKind_MATCH_KIND_NOT_MATCHED_BY_TARGET):
			return errors.New("only clauses not matched by target insert")
		}
		var err error
		switch a := w.GetAction().(type) {
		case *pb.MergeWhen_Update:
			err = validAssignments(a.Update.GetAssignments())
		case *pb.MergeWhen_Insert:
			err = validAssignments(a.Insert.GetAssignments())
		}
		if err = cmp.Or(err, optionalExpression(w.GetCondition())); err != nil {
			return err
		}
	}
	return nil
}

// validEvolve checks one ordered change list without assuming knowledge of the current table or its allocator.
func validEvolve(e *pb.EvolveSchema) error {
	if err := validTable(e.GetTable()); err != nil {
		return err
	}
	if len(e.GetChanges()) == 0 {
		return errors.New("schema evolution has no changes")
	}
	added := fieldIDs{}
	for _, change := range e.GetChanges() {
		var err error
		switch c := change.GetChange().(type) {
		case *pb.SchemaChange_Add:
			err = validFields([]*pb.Field{c.Add}, added)
		case *pb.SchemaChange_DropFieldId:
			if !fieldid.User(c.DropFieldId) {
				err = errors.New("dropped field ID is outside the Iceberg user range")
			}
		case *pb.SchemaChange_Rename:
			if !fieldid.User(c.Rename.GetFieldId()) || c.Rename.GetName() == "" {
				err = errors.New("rename needs an Iceberg user field ID and a nonempty name")
			}
		case *pb.SchemaChange_Promote:
			err = validType(c.Promote.GetType(), fieldIDs{})
			switch c.Promote.GetType().GetKind().(type) {
			case *pb.DataType_Structure, *pb.DataType_List, *pb.DataType_Map:
				err = errors.New("promotion requires a primitive Iceberg target type")
			}
			if !fieldid.User(c.Promote.GetFieldId()) {
				err = errors.New("promoted field ID is outside the Iceberg user range")
			}
		case *pb.SchemaChange_Reorder:
			err = validFieldList(c.Reorder.GetFieldIds())
		default:
			err = errors.New("schema change is unset")
		}
		if err != nil {
			return fmt.Errorf("schema change: %w", err)
		}
	}
	return checkTableIDs(added)
}

func validReference(r *pb.ConstraintReference) error {
	if !canonicalUUID(r.GetTableUuid()) || !canonicalUUID(r.GetConstraintId()) {
		return errors.New("constraint reference is not a pair of canonical non-nil UUIDs")
	}
	return nil
}

func validModes(s *pb.SetConstraintMode) error {
	if s.GetMode() == pb.ConstraintMode_CONSTRAINT_MODE_UNSPECIFIED || len(s.GetConstraints()) == 0 {
		return errors.New("constraint mode or its explicit references are unset")
	}
	seen := make(map[[2]string]bool, len(s.GetConstraints()))
	for _, r := range s.GetConstraints() {
		if err := validReference(r); err != nil {
			return err
		}
		key := [2]string{r.GetTableUuid(), r.GetConstraintId()}
		if seen[key] {
			return errors.New("constraint mode repeats a reference")
		}
		seen[key] = true
	}
	return nil
}

func validRestore(r *pb.Restore) error {
	if err := validTable(r.GetTable()); err != nil {
		return err
	}
	if !canonicalUUID(r.GetSourceSnapshotId()) || !canonicalUUID(r.GetSourceTableUuid()) {
		return errors.New("restore source identities are not canonical non-nil UUIDs")
	}
	return nil
}
