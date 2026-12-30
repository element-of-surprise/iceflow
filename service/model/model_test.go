package model_test

import (
	"cmp"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/admin"
	"github.com/element-of-surprise/iceflow/proto/command"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
	"github.com/gostdlib/base/values/sizes"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	binaryType  = pb.PrimitiveType_PRIMITIVE_TYPE_BINARY
	dateType    = pb.PrimitiveType_PRIMITIVE_TYPE_DATE
	float64Type = pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64
	int32Type   = pb.PrimitiveType_PRIMITIVE_TYPE_INT32
	int64Type   = pb.PrimitiveType_PRIMITIVE_TYPE_INT64
	stringType  = pb.PrimitiveType_PRIMITIVE_TYPE_STRING
	timeType    = pb.PrimitiveType_PRIMITIVE_TYPE_TIME
	uuidType    = pb.PrimitiveType_PRIMITIVE_TYPE_UUID
)

// TestFixedWidthLiteral checks standalone integer, temporal, UUID and primitive NULL validation against type, range
// and unknown-field errors, including cancellation on otherwise valid inputs.
func TestFixedWidthLiteral(t *testing.T) {
	t.Parallel()
	null := func(kind pb.PrimitiveType) *pb.Scalar {
		return &pb.Scalar{Type: primitive(kind), Value: &pb.Scalar_Null{Null: &pb.Null{}}}
	}
	tests := []struct {
		name    string
		cell    *pb.Scalar
		unknown int
		wantErr bool
	}{
		{"Success: minimum INT32", integer(int32Type, math.MinInt32), 0, false},
		{"Success: maximum INT64", integer(int64Type, math.MaxInt64), 0, false},
		{"Error: INT32 overflow", integer(int32Type, math.MaxInt32+1), 0, true},
		{"Error: unknown scalar field", integer(int64Type, 1), 1, true},
		{"Error: unknown type field", integer(int64Type, 1), 2, true},
		{"Error: integer with a DATE declaration", integer(dateType, 1), 0, true},
		{"Success: last microsecond of day", temporal(timeType, 86_399_999_999), 0, false},
		{"Error: TIME outside day", temporal(timeType, 86_400_000_000), 0, true},
		{"Error: DATE outside signed day range", temporal(dateType, math.MinInt32-1), 0, true},
		{"Error: temporal arm with integer declaration", temporal(int64Type, 1), 0, true},
		{"Error: unknown temporal field", temporal(dateType, -1), 1, true},
		{"Error: unknown temporal type field", temporal(timeType, 0), 2, true},
		{"Success: all-zero UUID", uuidValue(16), 0, false},
		{"Error: truncated UUID", uuidValue(15), 0, true},
		{"Error: oversized UUID", uuidValue(17), 0, true},
		{"Error: unknown UUID type field", uuidValue(16), 2, true},
		{"Success: declared primitive NULL", null(float64Type), 0, false},
		{"Error: NULL with unknown primitive", null(pb.PrimitiveType(999)), 0, true},
		{"Error: NULL with unspecified primitive", null(pb.PrimitiveType_PRIMITIVE_TYPE_UNSPECIFIED), 0, true},
		{"Error: NULL with unknown scalar field", null(stringType), 1, true},
		{"Error: NULL with unknown type field", null(stringType), 2, true},
	}
	for _, test := range tests {
		v := test.cell
		switch test.unknown {
		case 1:
			v.ProtoReflect().SetUnknown([]byte{0x78, 1})
		case 2:
			v.Type.ProtoReflect().SetUnknown([]byte{0x78, 1})
		}
		if err := model.ValidateLiteral(t.Context(), v); (err != nil) != test.wantErr {
			t.Errorf("%s: %v", test.name, err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for _, v := range []*pb.Scalar{integer(int64Type, 0), temporal(timeType, 0), uuidValue(16), null(stringType)} {
		if err := model.ValidateLiteral(ctx, v); !errors.Is(err, context.Canceled) {
			t.Errorf("canceled validation of %v: %v", v, err)
		}
	}
}

// TestReplaceGrantsTarget checks that each replacement produces its own selector and that editing a returned
// table identifier cannot retarget the frozen command used by a later authorization check.
func TestReplaceGrantsTarget(t *testing.T) {
	t.Parallel()
	principal := model.Principal{Provider: "entra", TenantID: uuid(1), SubjectID: uuid(2)}
	table := &pb.TableIdentifier{Namespace: "sales", Name: "orders"}
	tests := []struct {
		name string
		set  *admin.GrantSet
		want *admin.GrantTarget
	}{
		{"Success: table ACL", &admin.GrantSet{Grants: &admin.GrantSet_TableAcl{TableAcl: &admin.TableACL{Table: table}}},
			&admin.GrantTarget{Target: &admin.GrantTarget_TableAcl{TableAcl: table}}},
		{"Success: namespace CREATE", &admin.GrantSet{Grants: &admin.GrantSet_NamespaceCreate{NamespaceCreate: &admin.NamespaceGrants{Namespace: "sales"}}},
			&admin.GrantTarget{Target: &admin.GrantTarget_NamespaceCreate{NamespaceCreate: "sales"}}},
		{"Success: table RESTORE", &admin.GrantSet{Grants: &admin.GrantSet_TableRestore{TableRestore: &admin.TableGrants{Table: table}}},
			&admin.GrantTarget{Target: &admin.GrantTarget_TableRestore{TableRestore: table}}},
		{"Success: table REFERENCES", &admin.GrantSet{Grants: &admin.GrantSet_TableReferences{TableReferences: &admin.TableGrants{Table: table}}},
			&admin.GrantTarget{Target: &admin.GrantTarget_TableReferences{TableReferences: table}}},
	}
	for _, test := range tests {
		id := &admin.ControlIdentity{IdempotencyKey: "replace", Deadline: &timestamppb.Timestamp{Seconds: 1_900_000_000}}
		f, err := model.FreezeReplaceGrants(t.Context(), principal, &admin.ReplaceGrantsRequest{Identity: id, Grants: test.set})
		if err != nil {
			t.Fatal(test.name, err)
		}
		cmd := f.Command()
		r := cmd.ReplaceGrants()
		got := r.Target()
		if !test.want.EqualVT(got) {
			t.Fatalf("%s: wrong selector %v", test.name, got)
		}
		for _, t := range []*pb.TableIdentifier{got.GetTableAcl(), got.GetTableRestore(), got.GetTableReferences()} {
			if t != nil {
				t.Name = "other"
			}
		}
		got.Reset()
		if !test.want.EqualVT(r.Target()) {
			t.Fatalf("%s: modifying the selector changed the frozen target", test.name)
		}
	}
}

func TestFreezeQuery(t *testing.T) {
	t.Parallel()
	stopped, cancel := context.WithCancel(t.Context())
	cancel()
	cyclic := plan(nil, field(1))
	cyclic.From = derived(cyclic, "loop")

	tests := []struct {
		name     string
		query    *pb.QueryPlan
		want     *pb.QueryPlan
		canceled bool
		wantErr  bool
	}{
		{name: "Success: literal query without a relation", query: literalQuery()},
		{name: "Success: case-distinct join aliases", query: joined(pb.JoinKind_JOIN_KIND_INNER, "t", "T", true)},
		{name: "Success: cross join without a predicate", query: joined(pb.JoinKind_JOIN_KIND_CROSS, "", "", false)},
		{name: "Success: derived query has its own alias scope", query: plan(derived(plan(scan("orders", "o"), field(1)), "o"), field(1))},
		{
			name:  "Success: COUNT(*) and COUNT(DISTINCT x)",
			query: plan(scan("orders", ""), call(pb.Function_FUNCTION_COUNT), distinct(pb.Function_FUNCTION_COUNT, field(1))),
		},
		{name: "Success: nesting reaches 128 levels", query: plan(nil, negate(62, field(1)))},
		{name: "Success: shared operands expand to 65,536 occurrences", query: plan(nil, conjunctions(14))},
		{name: "Success: ordering defaults fill the owned copy and keep a zero limit", query: orderings(false), want: orderings(true)},
		{name: "Error: missing plan", wantErr: true},
		{name: "Error: no projections", query: plan(nil), wantErr: true},
		{name: "Error: unset expression", query: plan(nil, &pb.Expression{}), wantErr: true},
		{name: "Error: typed-nil call variant", query: plan(nil, &pb.Expression{Node: (*pb.Expression_Call)(nil)}), wantErr: true},
		{name: "Error: call variant without payload", query: plan(nil, &pb.Expression{Node: &pb.Expression_Call{}}), wantErr: true},
		{name: "Error: cyclic derived relation", query: cyclic, wantErr: true},
		{name: "Error: unknown field", query: plan(nil, withUnknown(field(1))), wantErr: true},
		{name: "Error: invalid UTF-8 literal", query: plan(nil, literal(text("\xff"))), wantErr: true},
		{name: "Error: unknown function number", query: plan(nil, call(99, field(1))), wantErr: true},
		{name: "Error: cross join with a predicate", query: joined(pb.JoinKind_JOIN_KIND_CROSS, "", "", true), wantErr: true},
		{name: "Error: inner join without a predicate", query: joined(pb.JoinKind_JOIN_KIND_INNER, "", "", false), wantErr: true},
		{name: "Error: unspecified join kind", query: joined(pb.JoinKind_JOIN_KIND_UNSPECIFIED, "", "", true), wantErr: true},
		{name: "Error: alias repeats in one scope", query: joined(pb.JoinKind_JOIN_KIND_INNER, "o", "o", true), wantErr: true},
		{name: "Error: DISTINCT scalar call", query: plan(nil, distinct(pb.Function_FUNCTION_EQUAL, field(1), field(2))), wantErr: true},
		{name: "Error: COUNT DISTINCT without an argument", query: plan(nil, distinct(pb.Function_FUNCTION_COUNT)), wantErr: true},
		{name: "Error: AND with one argument", query: plan(nil, call(pb.Function_FUNCTION_AND, field(1))), wantErr: true},
		{name: "Error: unspecified function", query: plan(nil, call(pb.Function_FUNCTION_UNSPECIFIED, field(1))), wantErr: true},
		{name: "Error: nonpositive field ID", query: plan(nil, field(0)), wantErr: true},
		{name: "Error: table name contains a slash", query: plan(scan("bad/name", ""), field(1)), wantErr: true},
		{name: "Error: INT32 literal out of range", query: plan(nil, literal(integer(int32Type, math.MaxInt32+1))), wantErr: true},
		{name: "Error: nesting exceeds 128 levels", query: plan(nil, negate(62, literal(text("x")))), wantErr: true},
		{name: "Error: shared operands expand to 131,072 occurrences", query: plan(nil, conjunctions(15)), wantErr: true},
		{name: "Error: canceled context", query: literalQuery(), canceled: true, wantErr: true},
	}
	for _, test := range tests {
		ctx := t.Context()
		if test.canceled {
			ctx = stopped
		}
		var before *pb.QueryPlan
		if !test.wantErr {
			before = test.query.CloneVT() // Rejected inputs can be cyclic, so only accepted inputs are cloned.
		}
		query, err := model.FreezeQuery(ctx, test.query)
		switch {
		case (err != nil) != test.wantErr:
			t.Errorf("TestFreezeQuery(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		case err != nil:
			if !rejected(err, test.canceled) || query.Wire() != nil {
				t.Errorf("TestFreezeQuery(%s): got detail %v and wire %v after rejection", test.name, errors.Details(err), query.Wire())
			}
		case !proto.Equal(test.query, before):
			t.Errorf("TestFreezeQuery(%s): Freeze changed its input", test.name)
		default:
			checkOwned(t, "TestFreezeQuery("+test.name+")", test.query, cmp.Or(test.want, before), query.Wire)
		}
	}
}

// TestFreezeBatch checks borrowed and owned batch validation against the same typed fixtures.
func TestFreezeBatch(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		edit    func(*pb.Batch)
		wantErr bool
	}{
		{name: "Success: binary payload and typed null"},
		{name: "Success: empty batch keeps its schema", edit: func(b *pb.Batch) { b.Rows = nil }},
		{name: "Success: compound typed null", edit: cell(typedNull(compound()))},
		{name: "Success: minimum INT32", edit: cell(integer(int32Type, math.MinInt32))},
		{name: "Success: NaN payload bits are kept exactly", edit: cell(float64Bits(0x7ff8000000000001))},
		{name: "Success: canonical negative unscaled decimal", edit: cell(decimal(5, 2, "-12345"))},
		{name: "Success: sixteen-byte UUID", edit: cell(uuidValue(16))},
		{name: "Success: fixed binary of exact width", edit: cell(fixedValue(2, 2))},
		{name: "Success: last microsecond of a day", edit: cell(temporal(timeType, 86_399_999_999))},
		{name: "Success: minimum DATE", edit: cell(temporal(dateType, math.MinInt32))},
		{name: "Error: non-null compound scalar", edit: cell(&pb.Scalar{Type: compound(), Value: text("x").Value}), wantErr: true},
		{name: "Error: INT32 out of range", edit: cell(integer(int32Type, math.MaxInt32+1)), wantErr: true},
		{name: "Error: decimal leading zero", edit: cell(decimal(5, 2, "012")), wantErr: true},
		{name: "Error: decimal negative zero", edit: cell(decimal(5, 2, "-0")), wantErr: true},
		{name: "Error: decimal digits exceed precision", edit: cell(decimal(5, 2, "123456")), wantErr: true},
		{name: "Error: decimal plus sign", edit: cell(decimal(5, 2, "+1")), wantErr: true},
		{name: "Error: fifteen-byte UUID", edit: cell(uuidValue(15)), wantErr: true},
		{name: "Error: fixed binary shorter than its width", edit: cell(fixedValue(3, 2)), wantErr: true},
		{name: "Error: TIME reaches the next day", edit: cell(temporal(timeType, 86_400_000_000)), wantErr: true},
		{name: "Error: DATE beyond INT32 days", edit: cell(temporal(dateType, math.MaxInt32+1)), wantErr: true},
		{name: "Error: scalar type differs from its column", edit: func(b *pb.Batch) {
			b.Rows[0].Values[0].Type = primitive(stringType)
		}, wantErr: true},
		{name: "Error: row narrower than the schema", edit: func(b *pb.Batch) { b.Rows[0].Values = nil }, wantErr: true},
		{name: "Error: nil scalar", edit: func(b *pb.Batch) { b.Rows[0].Values[0] = nil }, wantErr: true},
		{name: "Error: typed-nil binary variant", edit: func(b *pb.Batch) {
			b.Rows[0].Values[0].Value = (*pb.Scalar_Binary)(nil)
		}, wantErr: true},
		{name: "Error: nil row", edit: func(b *pb.Batch) { b.Rows = append(b.Rows, nil) }, wantErr: true},
		{name: "Error: missing result schema", edit: func(b *pb.Batch) { b.Schema = nil }, wantErr: true},
	}
	for _, test := range tests {
		wire := binaryBatch()
		if test.edit != nil {
			test.edit(wire)
		}
		before := wire.CloneVT()
		if err := model.ValidateBatch(t.Context(), wire); (err != nil) != test.wantErr || err != nil && !rejected(err, false) {
			t.Errorf("%s: borrowed validation: %v", test.name, err)
		}
		batch, err := model.FreezeBatch(t.Context(), wire)
		switch {
		case (err != nil) != test.wantErr:
			t.Errorf("TestFreezeBatch(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		case err != nil:
			if !rejected(err, false) || batch.Wire() != nil {
				t.Errorf("TestFreezeBatch(%s): got detail %v and wire %v after rejection", test.name, errors.Details(err), batch.Wire())
			}
		case !proto.Equal(wire, before):
			t.Errorf("TestFreezeBatch(%s): Freeze changed its input", test.name)
		default:
			checkOwned(t, "TestFreezeBatch("+test.name+")", wire, before, batch.Wire)
		}
	}
}

// TestFreezeBatchPayloadBudget repeats one row pointer, so no expanded graph is allocated.
func TestFreezeBatchPayloadBudget(t *testing.T) {
	t.Parallel()
	mebibyte := strings.Repeat("x", sizes.MiB)
	tests := []struct {
		name    string
		label   string
		copies  int
		value   *pb.Scalar
		wantErr bool
	}{
		{name: "Success: shared text fills the 64 MiB budget exactly", copies: 64, value: text(mebibyte)},
		{name: "Error: one label byte exceeds the budget", label: "x", copies: 64, value: text(mebibyte), wantErr: true},
		{name: "Error: a shared buffer counts at every occurrence", copies: 65, value: binary(make([]byte, sizes.MiB)...), wantErr: true},
	}
	for _, test := range tests {
		_, err := model.FreezeBatch(t.Context(), sharedRows(test.label, test.copies, test.value))
		if (err != nil) != test.wantErr || (err != nil && !rejected(err, false)) {
			t.Errorf("TestFreezeBatchPayloadBudget(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		}
	}
}

func TestFreezeResultSchemaPreservesLabels(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		edit    func(*pb.ResultSchema)
		wantErr bool
	}{
		{name: "Success: duplicate, case-distinct and empty labels stay ordered"},
		{name: "Success: standalone result types need not use Iceberg user IDs", edit: func(s *pb.ResultSchema) {
			s.Columns[0].Type = structure(stringField(math.MaxInt32, "x"))
		}},
		{name: "Success: nested field IDs are scoped to each column", edit: func(s *pb.ResultSchema) {
			s.Columns = append(s.Columns, &pb.ResultColumn{Label: "a", Type: compound()}, &pb.ResultColumn{Label: "b", Type: compound()})
		}},
		{name: "Error: missing column type", edit: func(s *pb.ResultSchema) { s.Columns[1].Type = nil }, wantErr: true},
		{name: "Error: nested field ID repeats within a column", edit: func(s *pb.ResultSchema) {
			s.Columns[0].Type = structure(stringField(1, "a"), stringField(1, "b"))
		}, wantErr: true},
		{name: "Error: unknown primitive type", edit: func(s *pb.ResultSchema) { s.Columns[0].Type = primitive(99) }, wantErr: true},
	}
	for _, test := range tests {
		wire := labels()
		if test.edit != nil {
			test.edit(wire)
		}
		before := wire.CloneVT()
		schema, err := model.FreezeResultSchema(t.Context(), wire)
		switch {
		case (err != nil) != test.wantErr:
			t.Errorf("TestFreezeResultSchema(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		case err != nil:
			if !rejected(err, false) || schema.Wire() != nil {
				t.Errorf("TestFreezeResultSchema(%s): got detail %v and wire %v after rejection",
					test.name, errors.Details(err), schema.Wire())
			}
		case !proto.Equal(wire, before):
			t.Errorf("TestFreezeResultSchema(%s): Freeze changed its input", test.name)
		default:
			checkOwned(t, "TestFreezeResultSchema("+test.name+")", wire, before, schema.Wire)
		}
	}
}

// TestProjectFields checks request order, physical positions, independent nested copies and all-or-nothing selection.
func TestProjectFields(t *testing.T) {
	t.Parallel()
	schema, err := model.FreezeSchema(t.Context(), nestedSchema())
	if err != nil {
		t.Fatal(err)
	}
	got, ok := schema.ProjectFields([]int32{3, 1, 3})
	if !ok || len(got) != 3 || got[0].Position != 2 || got[1].Position != 0 || got[2].Position != 2 ||
		got[0].Field.Id != 3 || got[1].Field.Id != 1 || got[2].Field.Id != 3 {
		t.Fatalf("wrong selection or positions: %v", got)
	}
	got[0].Field.Type.GetList().Element.Name = "changed"
	if got[2].Field.Type.GetList().Element.Name != "element" || schema.Wire().Fields[2].Type.GetList().Element.Name != "element" {
		t.Fatal("selected field aliases another selection or the schema")
	}
	if got, ok := schema.ProjectFields([]int32{1, 4}); ok || got != nil {
		t.Fatalf("nested-only ID returned a partial projection: %v", got)
	}
}

func TestFreezeSchema(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		edit    func(*pb.Schema)
		wantErr bool
	}{
		{name: "Success: zero schema ID with nested identities and documentation"},
		{name: "Success: last Iceberg user field ID", edit: func(s *pb.Schema) { amount(s).Id = math.MaxInt32 - 200 }},
		{name: "Error: nested Iceberg metadata field ID", edit: func(s *pb.Schema) { amount(s).Id = math.MaxInt32 - 199 }, wantErr: true},
		{name: "Error: negative schema ID", edit: func(s *pb.Schema) { s.Id = -1 }, wantErr: true},
		{name: "Error: nonpositive field ID", edit: func(s *pb.Schema) { s.Fields[1].Id = 0 }, wantErr: true},
		{name: "Error: nested field repeats a top-level ID", edit: func(s *pb.Schema) { amount(s).Id = 1 }, wantErr: true},
		{name: "Error: exact sibling name repeats", edit: func(s *pb.Schema) { s.Fields[1].Name = "x" }, wantErr: true},
		{name: "Error: empty field name", edit: func(s *pb.Schema) { s.Fields[1].Name = "" }, wantErr: true},
		{name: "Error: missing list element", edit: func(s *pb.Schema) { s.Fields[2].Type.GetList().Element = nil }, wantErr: true},
		{name: "Error: optional map key", edit: func(s *pb.Schema) { s.Fields[3].Type.GetMap().Key.Required = false }, wantErr: true},
		{name: "Error: decimal precision above 38", edit: func(s *pb.Schema) { amount(s).Type = decimalType(39, 0) }, wantErr: true},
		{name: "Error: decimal scale above precision", edit: func(s *pb.Schema) { amount(s).Type = decimalType(5, 6) }, wantErr: true},
		{name: "Error: zero fixed binary width", edit: func(s *pb.Schema) { s.Fields[1].Type = fixedType(0) }, wantErr: true},
		{name: "Error: unspecified primitive type", edit: func(s *pb.Schema) {
			s.Fields[1].Type = primitive(pb.PrimitiveType_PRIMITIVE_TYPE_UNSPECIFIED)
		}, wantErr: true},
	}
	for _, test := range tests {
		wire := nestedSchema()
		if test.edit != nil {
			test.edit(wire)
		}
		before := wire.CloneVT()
		schema, err := model.FreezeSchema(t.Context(), wire)
		switch {
		case (err != nil) != test.wantErr:
			t.Errorf("TestFreezeSchema(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		case err != nil:
			if !rejected(err, false) || schema.Wire() != nil {
				t.Errorf("TestFreezeSchema(%s): got detail %v and wire %v after rejection", test.name, errors.Details(err), schema.Wire())
			}
		case !proto.Equal(wire, before):
			t.Errorf("TestFreezeSchema(%s): Freeze changed its input", test.name)
		default:
			checkOwned(t, "TestFreezeSchema("+test.name+")", wire, before, schema.Wire)
		}
	}
}

// TestCheckConstraintFields checks declaration, not type eligibility, in a hydrated schema with nested fields.
func TestCheckConstraintFields(t *testing.T) {
	t.Parallel()
	schema, err := model.FreezeSchema(t.Context(), nestedSchema())
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name    string
		edit    func(*pb.Constraint)
		wantErr bool
	}{
		{"Success: CHECK refers to a nested field", checks(call(pb.Function_FUNCTION_IS_NULL, field(8))), false},
		{"Success: foreign key needs only its child fields", func(c *pb.Constraint) {
			c.Definition = foreignKey(pb.ReferenceAction_REFERENCE_ACTION_CASCADE, pb.ReferenceAction_REFERENCE_ACTION_RESTRICT)
		}, false},
		{"Error: one missing component of a primary key", func(c *pb.Constraint) { c.Definition = primaryKey(1, 10) }, true},
		{"Error: missing column under a CHECK expression", checks(call(pb.Function_FUNCTION_IS_NULL, field(10))), true},
	} {
		wire := storedConstraint()
		test.edit(wire)
		c, err := model.FreezeConstraint(t.Context(), wire)
		if err != nil {
			t.Fatal(test.name, err)
		}
		err = schema.CheckConstraintFields(t.Context(), immutable.NewSlice([]model.Constraint{c}))
		if (err != nil) != test.wantErr {
			t.Errorf("%s: %v", test.name, err)
		}
	}
}

// TestFreezeConstraint checks stored definitions, ownership and the immediate non-null fields they declare.
func TestFreezeConstraint(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		edit    func(*pb.Constraint)
		wantErr bool
		nonNull []int32
	}{
		{name: "Success: stored immediate not-null", nonNull: []int32{1}},
		{name: "Success: immediate primary key declares non-null components in order", edit: func(c *pb.Constraint) {
			c.Definition = primaryKey(3, 1)
		}, nonNull: []int32{3, 1}},
		{name: "Success: deferrable primary key provides no unconditional non-null evidence", edit: func(c *pb.Constraint) {
			c.Definition, c.Deferrable = primaryKey(3, 1), true
		}},
		{name: "Success: unique references last user column", edit: func(c *pb.Constraint) { c.Definition = unique(math.MaxInt32 - 200) }},
		{name: "Error: unique references metadata column", edit: func(c *pb.Constraint) { c.Definition = unique(math.MaxInt32 - 199) }, wantErr: true},
		{name: "Error: not-null references metadata column", edit: func(c *pb.Constraint) { c.GetNotNull().FieldId = math.MaxInt32 }, wantErr: true},
		{name: "Error: stored check references metadata column", edit: checks(call(pb.Function_FUNCTION_IS_NULL, field(math.MaxInt32))), wantErr: true},
		{name: "Error: foreign key references metadata column", edit: func(c *pb.Constraint) {
			c.Definition = foreignKey(pb.ReferenceAction_REFERENCE_ACTION_CASCADE, pb.ReferenceAction_REFERENCE_ACTION_RESTRICT)
			c.GetForeignKey().ChildFieldIds[0] = math.MaxInt32
		}, wantErr: true},
		{name: "Success: deferred unique keeps its field order", edit: func(c *pb.Constraint) {
			c.Definition, c.Deferrable, c.InitiallyDeferred = unique(3, 1, 2), true, true
		}},
		{name: "Success: stored foreign key may repeat a child field", edit: func(c *pb.Constraint) {
			c.Definition = foreignKey(pb.ReferenceAction_REFERENCE_ACTION_CASCADE, pb.ReferenceAction_REFERENCE_ACTION_RESTRICT)
		}},
		{name: "Success: row-local check", edit: checks(greaterThanZero())},
		{name: "Error: deferrable not-null", edit: func(c *pb.Constraint) { c.Deferrable = true }, wantErr: true},
		{name: "Error: initially deferred without deferrable", edit: func(c *pb.Constraint) {
			c.Definition, c.InitiallyDeferred = unique(3, 1, 2), true
		}, wantErr: true},
		{name: "Error: deferrable check", edit: func(c *pb.Constraint) {
			c.Definition, c.Deferrable = check(greaterThanZero()), true
		}, wantErr: true},
		{name: "Error: uppercase UUID", edit: func(c *pb.Constraint) { c.Id = strings.ToUpper(uuid(10)) }, wantErr: true},
		{name: "Error: nil UUID", edit: func(c *pb.Constraint) { c.Id = "00000000-0000-0000-0000-000000000000" }, wantErr: true},
		{name: "Error: braced UUID", edit: func(c *pb.Constraint) { c.Id = "{" + uuid(10) + "}" }, wantErr: true},
		{name: "Error: stored definition without an ID", edit: func(c *pb.Constraint) { c.Id = "" }, wantErr: true},
		{name: "Error: empty name", edit: func(c *pb.Constraint) { c.Name = "" }, wantErr: true},
		{name: "Error: unset definition", edit: func(c *pb.Constraint) { c.Definition = nil }, wantErr: true},
		{name: "Error: not-null without payload", edit: func(c *pb.Constraint) { c.Definition = &pb.Constraint_NotNull{} }, wantErr: true},
		{name: "Error: unique field repeats", edit: func(c *pb.Constraint) { c.Definition = unique(1, 2, 1) }, wantErr: true},
		{name: "Error: empty primary key", edit: func(c *pb.Constraint) { c.Definition = primaryKey() }, wantErr: true},
		{name: "Error: stored foreign key action unspecified", edit: func(c *pb.Constraint) {
			c.Definition = foreignKey(pb.ReferenceAction_REFERENCE_ACTION_UNSPECIFIED, pb.ReferenceAction_REFERENCE_ACTION_RESTRICT)
		}, wantErr: true},
		{name: "Error: foreign key parent named rather than identified", edit: func(c *pb.Constraint) {
			fk := foreignKey(pb.ReferenceAction_REFERENCE_ACTION_CASCADE, pb.ReferenceAction_REFERENCE_ACTION_RESTRICT)
			fk.ForeignKey.ParentTableUuid = "orders"
			c.Definition = fk
		}, wantErr: true},
		{name: "Error: check aggregate", edit: checks(call(pb.Function_FUNCTION_SUM, field(1))), wantErr: true},
		{name: "Error: check names a column", edit: checks(named("x")), wantErr: true},
		{name: "Error: check binds another relation", edit: checks(call(pb.Function_FUNCTION_IS_NULL, column("t", 1))), wantErr: true},
		{name: "Error: check literal is infinite", edit: checks(literal(float64Bits(math.Float64bits(math.Inf(1))))), wantErr: true},
		{name: "Error: check COALESCE with one argument", edit: checks(call(pb.Function_FUNCTION_COALESCE, field(1))), wantErr: true},
	}
	for _, test := range tests {
		wire := storedConstraint()
		if test.edit != nil {
			test.edit(wire)
		}
		before := wire.CloneVT()
		constraint, err := model.FreezeConstraint(t.Context(), wire)
		if got := slices.Collect(constraint.ImmediateNonNullFields); !slices.Equal(got, test.nonNull) {
			t.Errorf("%s: immediate non-null fields %v, want %v", test.name, got, test.nonNull)
		}
		switch {
		case (err != nil) != test.wantErr:
			t.Errorf("TestFreezeConstraint(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		case err != nil:
			if !rejected(err, false) || constraint.Wire() != nil {
				t.Errorf("TestFreezeConstraint(%s): got detail %v and wire %v after rejection",
					test.name, errors.Details(err), constraint.Wire())
			}
		case !proto.Equal(wire, before):
			t.Errorf("TestFreezeConstraint(%s): Freeze changed its input", test.name)
		default:
			checkOwned(t, "TestFreezeConstraint("+test.name+")", wire, before, constraint.Wire)
		}
	}
}

// TestExpireRetainSet checks the native snapshot ID domain and inventory bound before a command can acquire an identity.
func TestExpireRetainSet(t *testing.T) {
	t.Parallel()
	ids := make([]int64, 4097)
	for i := range ids {
		ids[i] = int64(len(ids) - i)
	}
	tests := []struct {
		name    string
		ids     []int64
		wantErr bool
	}{
		{"Success: positive IDs in caller order", []int64{math.MaxInt64, 1}, false},
		{"Success: full snapshot inventory", ids[1:], false},
		{"Error: one more ID than the snapshot inventory", ids, true},
		{"Error: zero is not a retained snapshot", []int64{1, 0}, true},
		{"Error: negative is not a retained snapshot", []int64{1, -2}, true},
		{"Error: repeated retained snapshot", []int64{1, 1}, true},
	}
	for _, test := range tests {
		v, err := model.NewExpire(t.Context(), model.TableID{1}, test.ids)
		if (err != nil) != test.wantErr || test.wantErr && (!v.Table().IsZero() || v.Retained().Len() != 0) {
			t.Fatal(test.name, err)
		}
		if len(test.ids) > 4096 && (errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED || !errors.Is(err, errors.ErrPermanent)) {
			t.Fatal(test.name, "oversized commands must not be retried", err)
		}
		if !test.wantErr && (v.Retained().Len() != len(test.ids) || v.Retained().Get(0) != 1 ||
			v.Retained().Get(len(test.ids)-1) != test.ids[0] || test.ids[len(test.ids)-1] != 1) {
			t.Fatal(test.name, "retained IDs are not independently sorted")
		}
	}
}

// TestFreezeCursorPlan counts non-plan fields against the entry limit and checks the graph before recursive sizing.
func TestFreezeCursorPlan(t *testing.T) {
	t.Parallel()
	wire := &pb.OpenCursorRequest{Plan: literalQuery(), Limits: &pb.PageLimits{Rows: 10},
		Snapshot: &pb.SnapshotSelection{Selection: &pb.SnapshotSelection_SnapshotId{SnapshotId: uuid(1)}}}
	size := int64(wire.SizeVT())
	got, err := model.FreezeCursorPlan(t.Context(), wire, size)
	if err != nil || !proto.Equal(got.Wire(), wire.Plan) {
		t.Fatal("exact fit", err)
	}
	cycle := plan(nil, field(1))
	cycle.From = derived(cycle, "cycle")
	for _, test := range []struct {
		name string
		wire *pb.OpenCursorRequest
		size int64
		want errors.Type
	}{
		{"Error: plan fits but complete request does not", wire, size - 1, errors.TypeResourceExhausted},
		{"Error: cyclic input before sizing", &pb.OpenCursorRequest{Plan: cycle}, 1, errors.TypeInvalidArgument},
		{"Error: typed nil selector before sizing", &pb.OpenCursorRequest{Plan: wire.Plan,
			Snapshot: &pb.SnapshotSelection{Selection: (*pb.SnapshotSelection_SnapshotId)(nil)}}, 1, errors.TypeInvalidArgument},
		{"Error: missing query", &pb.OpenCursorRequest{}, size, errors.TypeInvalidArgument},
	} {
		got, err := model.FreezeCursorPlan(t.Context(), test.wire, test.size)
		e, ok := errors.AsType[errors.Error](err)
		if !ok || e.Type != test.want || !errors.Is(err, errors.ErrPermanent) || got.Wire() != nil {
			t.Error(test.name, err)
		}
	}
}

// TestFreezeStreamPlan checks the outer envelope as well as the query before a stream can use the copied plan.
func TestFreezeStreamPlan(t *testing.T) {
	t.Parallel()
	wire := &pb.ExecuteQueryRequest{Query: &pb.OpenCursorRequest{Plan: literalQuery()}}
	size := int64(wire.SizeVT())
	got, err := model.FreezeStreamPlan(t.Context(), wire, size)
	if err != nil || !proto.Equal(got.Wire(), wire.Query.Plan) {
		t.Fatal("exact fit", err)
	}
	unknown := wire.CloneVT()
	unknown.ProtoReflect().SetUnknown([]byte{0x10, 0x01})
	for _, test := range []struct {
		name string
		wire *pb.ExecuteQueryRequest
		size int64
		want errors.Type
	}{
		{"Error: opening fits but stream exceeds limit", wire, size - 1, errors.TypeResourceExhausted},
		{"Error: unknown outer field", unknown, int64(unknown.SizeVT()), errors.TypeInvalidArgument},
		{"Error: missing opening", &pb.ExecuteQueryRequest{}, size, errors.TypeInvalidArgument},
	} {
		got, err := model.FreezeStreamPlan(t.Context(), test.wire, test.size)
		e, ok := errors.AsType[errors.Error](err)
		if !ok || e.Type != test.want || !errors.Is(err, errors.ErrPermanent) || got.Wire() != nil {
			t.Error(test.name, err)
		}
	}
}

// TestRequestVisitRestores checks operation positions in a mixed command, frozen identities, and early termination.
func TestRequestVisitRestores(t *testing.T) {
	t.Parallel()
	w := mixedRequest()
	r := w.Operations[9].CloneVT()
	r.GetRestore().SourceSnapshotId = uuid(8)
	w.Operations = append(w.Operations, r)
	req, err := model.FreezeRequest(t.Context(), model.Principal{Provider: "entra", TenantID: uuid(1), SubjectID: uuid(2)}, w)
	if err != nil {
		t.Fatal(err)
	}
	r.GetRestore().SourceSnapshotId = uuid(7)
	refusal := errors.New("stop at first restore")
	for _, test := range []struct {
		name string
		stop error
		want []int
	}{
		{"Success: both requested sources in operation order", nil, []int{9, 12}},
		{"Error: visitor refusal stops before the next restore", refusal, []int{9}},
		{"Error: cancellation between visits stops the walk", context.Canceled, []int{9}},
	} {
		ctx, cancel := context.WithCancel(t.Context())
		var got []int
		err := req.VisitRestores(ctx, func(i int, s model.RestoreSelection) error {
			got = append(got, i)
			src := uuid(5)
			if i == 12 {
				src = uuid(8)
			}
			name := table("customers")
			if s.Source.String() != src || s.Table.String() != uuid(6) || s.Name != model.NewTableName(name.Namespace, name.Name) {
				t.Fatalf("%s: wrong selection at %d: %+v", test.name, i, s)
			}
			if test.stop == context.Canceled {
				cancel()
				return nil
			}
			return test.stop
		})
		cancel()
		if !slices.Equal(got, test.want) || err != test.stop {
			t.Errorf("%s: visited %v, err %v", test.name, got, err)
		}
	}
}

// TestFreezeBoundedRequest checks pre-copy size and count refusals and structural checks before recursive sizing.
func TestFreezeBoundedRequest(t *testing.T) {
	t.Parallel()
	owner := model.Principal{Provider: "entra", TenantID: uuid(1), SubjectID: uuid(2)}
	wire := mixedRequest()
	size, count := int64(wire.SizeVT()), len(wire.Operations)
	got, err := model.FreezeBoundedRequest(t.Context(), owner, wire, count, size)
	if err != nil || got.Principal() != owner {
		t.Fatal("exact fit", err)
	}
	cycle := plan(nil, field(1))
	cycle.From = derived(cycle, "cycle")
	cyclic := mixedRequest()
	cyclic.Operations[0] = &pb.Operation{Operation: &pb.Operation_Query{Query: cycle}}
	for _, test := range []struct {
		name string
		wire *pb.ExecuteTransactionRequest
		ops  int
		size int64
		want errors.Type
	}{
		{"Error: encoded size one byte over limit", wire, count, size - 1, errors.TypeResourceExhausted},
		{"Error: count checked before graph walk", cyclic, count - 1, size, errors.TypeResourceExhausted},
		{"Error: graph checked before encoded size", cyclic, count, 1, errors.TypeInvalidArgument},
	} {
		got, err := model.FreezeBoundedRequest(t.Context(), owner, test.wire, test.ops, test.size)
		kind, ok := errors.AsType[errors.Error](err)
		if !ok || kind.Type != test.want || got.Wire() != nil || !errors.Is(err, errors.ErrPermanent) {
			t.Error(test.name, err)
		}
	}
}

func TestFreezeRequest(t *testing.T) {
	t.Parallel()
	type request = pb.ExecuteTransactionRequest
	owner := model.Principal{Provider: "entra", TenantID: uuid(1), SubjectID: uuid(2)}
	tests := []struct {
		name      string
		principal model.Principal
		edit      func(*request)
		want      *request
		wantErr   bool
	}{
		{name: "Success: mixed operations keep their order and operands"},
		{name: "Success: eligibility of declared nested key fields is left to binding", edit: func(r *request) {
			create := r.Operations[0].GetCreate()
			create.Schema = nestedSchema()
			create.Constraints[0].Definition = primaryKey(4, 6, 8)
		}},
		{name: "Success: create CHECK references declared fields inside a nested call", edit: func(r *request) {
			r.Operations[0].GetCreate().Constraints[0].Definition = check(call(pb.Function_FUNCTION_AND, greaterThanZero(),
				call(pb.Function_FUNCTION_IS_NULL, field(2))))
		}},
		{name: "Success: read-only request without a write set", edit: func(r *request) {
			r.WriteSet, r.Operations, r.Results[0].Operation = nil, r.Operations[11:], 0
		}},
		{name: "Success: an elapsed deadline is left to admission", edit: func(r *request) {
			r.Deadline = &timestamppb.Timestamp{Seconds: 1}
		}},
		{name: "Success: sets sort and new foreign key actions default on the owned copy", edit: func(r *request) {
			slices.Reverse(r.ReadSet)
			slices.Reverse(r.WriteSet)
			fk := r.Operations[0].GetCreate().GetConstraints()[1].GetForeignKey()
			fk.OnDelete, fk.OnUpdate = pb.ReferenceAction_REFERENCE_ACTION_UNSPECIFIED, pb.ReferenceAction_REFERENCE_ACTION_UNSPECIFIED
		}, want: mixedRequest()},
		{name: "Success: explicit initial ACL", edit: func(r *request) {
			create := r.Operations[0].GetCreate()
			create.Acl, create.InitialAcl = nil, &pb.InitialACL{Grants: create.Acl}
		}},
		{name: "Success: explicitly empty initial ACL", edit: func(r *request) {
			create := r.Operations[0].GetCreate()
			create.Acl, create.InitialAcl = nil, &pb.InitialACL{}
		}},
		{name: "Error: empty idempotency key", edit: func(r *request) { r.IdempotencyKey = "" }, wantErr: true},
		{name: "Error: unknown protocol version", edit: func(r *request) { r.Version = 2 }, wantErr: true},
		{name: "Error: missing deadline", edit: func(r *request) { r.Deadline = nil }, wantErr: true},
		{name: "Error: deadline nanoseconds out of range", edit: func(r *request) { r.Deadline.Nanos = 1_000_000_000 }, wantErr: true},
		{name: "Error: no operations", edit: func(r *request) { r.Operations, r.Results = nil, nil }, wantErr: true},
		{name: "Error: mutations without a write set", edit: func(r *request) { r.WriteSet = nil }, wantErr: true},
		{name: "Error: read set repeats a table", edit: func(r *request) { r.ReadSet[0] = table("orders") }, wantErr: true},
		{name: "Error: table name contains a slash", edit: func(r *request) { r.WriteSet[2].Name = "stag/ing" }, wantErr: true},
		{name: "Error: namespace has a control character", edit: func(r *request) { r.ReadSet[0].Namespace = "sales\n" }, wantErr: true},
		{name: "Error: new table constraint supplies an ID", edit: func(r *request) {
			r.Operations[0].GetCreate().Constraints[0].Id = uuid(9)
		}, wantErr: true},
		{name: "Error: later component of a create primary key is undeclared", edit: func(r *request) {
			r.Operations[0].GetCreate().Constraints[0].Definition = primaryKey(2, 99)
		}, wantErr: true},
		{name: "Error: create unique references a missing field", edit: func(r *request) {
			r.Operations[0].GetCreate().Constraints[0].Definition = unique(99)
		}, wantErr: true},
		{name: "Error: create not-null references a missing field", edit: func(r *request) {
			r.Operations[0].GetCreate().Constraints[0].Definition = notNull(99)
		}, wantErr: true},
		{name: "Error: later child of a create foreign key is undeclared", edit: func(r *request) {
			r.Operations[0].GetCreate().Constraints[1].GetForeignKey().ChildFieldIds = []int32{1, 99}
		}, wantErr: true},
		{name: "Error: nested operand of a create CHECK references a missing field", edit: func(r *request) {
			r.Operations[0].GetCreate().Constraints[0].Definition = check(call(pb.Function_FUNCTION_AND, greaterThanZero(),
				call(pb.Function_FUNCTION_IS_NULL, field(99))))
		}, wantErr: true},
		{name: "Error: added constraint supplies an ID", edit: func(r *request) {
			r.Operations[6].GetAddConstraint().Constraint.Id = uuid(9)
		}, wantErr: true},
		{name: "Error: new table repeats a grant principal", edit: func(r *request) {
			create := r.Operations[0].GetCreate()
			create.Acl = append(create.Acl, create.Acl[0].CloneVT())
		}, wantErr: true},
		{name: "Error: new table sets both the initial and deprecated ACL", edit: func(r *request) {
			create := r.Operations[0].GetCreate()
			create.InitialAcl = &pb.InitialACL{Grants: []*pb.Grant{create.Acl[0].CloneVT()}}
		}, wantErr: true},
		{name: "Error: new table sets an empty initial ACL beside the deprecated ACL", edit: func(r *request) {
			r.Operations[0].GetCreate().InitialAcl = &pb.InitialACL{}
		}, wantErr: true},
		{name: "Error: initial ACL repeats a grant principal", edit: func(r *request) {
			create := r.Operations[0].GetCreate()
			create.Acl, create.InitialAcl = nil, &pb.InitialACL{Grants: []*pb.Grant{create.Acl[0], create.Acl[0].CloneVT()}}
		}, wantErr: true},
		{name: "Error: initial ACL grant has an invalid principal", edit: func(r *request) {
			create := r.Operations[0].GetCreate()
			create.Acl[0].Principal.SubjectId = "subject"
			create.Acl, create.InitialAcl = nil, &pb.InitialACL{Grants: create.Acl}
		}, wantErr: true},
		{name: "Error: initial ACL grant has an unspecified permission", edit: func(r *request) {
			create := r.Operations[0].GetCreate()
			create.Acl[0].Permission = pb.TablePermission_TABLE_PERMISSION_UNSPECIFIED
			create.Acl, create.InitialAcl = nil, &pb.InitialACL{Grants: create.Acl}
		}, wantErr: true},
		{name: "Error: new table has a second primary key", edit: func(r *request) {
			r.Operations[0].GetCreate().Constraints[1].Definition = primaryKey(2)
		}, wantErr: true},
		{name: "Error: update repeats an assignment", edit: func(r *request) {
			r.Operations[2].GetUpdate().Assignments = assign(2, 2)
		}, wantErr: true},
		{name: "Success: update targets last user field pending binding", edit: func(r *request) {
			r.Operations[2].GetUpdate().Assignments[0].FieldId = math.MaxInt32 - 200
		}},
		{name: "Error: update targets first metadata column", edit: func(r *request) {
			r.Operations[2].GetUpdate().Assignments[0].FieldId = math.MaxInt32 - 199
		}, wantErr: true},
		{name: "Error: merge insert targets metadata column", edit: func(r *request) {
			r.Operations[4].GetMerge().When[1].GetInsert().Assignments[0].FieldId = math.MaxInt32
		}, wantErr: true},
		{name: "Error: matched merge clause inserts", edit: func(r *request) {
			r.Operations[4].GetMerge().When[1].Match = pb.MatchKind_MATCH_KIND_MATCHED
		}, wantErr: true},
		{name: "Error: explicit merge key lacks its owning table UUID", edit: func(r *request) {
			r.Operations[4].GetMerge().TargetKey = &pb.ConstraintReference{ConstraintId: uuid(4)}
		}, wantErr: true},
		{name: "Error: reorder repeats a field", edit: func(r *request) {
			r.Operations[5].GetEvolve().Changes[3].GetReorder().FieldIds = []int32{1, 1}
		}, wantErr: true},
		{name: "Error: CREATE declares a reserved field unrelated to any constraint", edit: func(r *request) {
			s := r.Operations[0].GetCreate().Schema
			s.Fields = append(s.Fields, stringField(math.MaxInt32, "reserved"))
		}, wantErr: true},
		{name: "Error: ADD declares a reserved map key", edit: func(r *request) {
			field := nestedSchema().Fields[3]
			field.Type.GetMap().Key.Id = math.MaxInt32 - 199
			r.Operations[5].GetEvolve().Changes[0].Change = &pb.SchemaChange_Add{Add: field}
		}, wantErr: true},
		{name: "Error: DROP selects an Iceberg metadata column", edit: func(r *request) {
			r.Operations[5].GetEvolve().Changes[4].Change = &pb.SchemaChange_DropFieldId{DropFieldId: math.MaxInt32 - 199}
		}, wantErr: true},
		{name: "Error: RENAME selects an Iceberg metadata column", edit: func(r *request) {
			r.Operations[5].GetEvolve().Changes[1].GetRename().FieldId = math.MaxInt32 - 199
		}, wantErr: true},
		{name: "Error: PROMOTE selects an Iceberg metadata column", edit: func(r *request) {
			r.Operations[5].GetEvolve().Changes[2].GetPromote().FieldId = math.MaxInt32 - 199
		}, wantErr: true},
		{name: "Error: REORDER includes an Iceberg metadata column", edit: func(r *request) {
			r.Operations[5].GetEvolve().Changes[3].GetReorder().FieldIds[1] = math.MaxInt32 - 199
		}, wantErr: true},
		{name: "Error: later ADD reuses an ID after DROP", edit: func(r *request) {
			e := r.Operations[5].GetEvolve()
			e.Changes = append(e.Changes, &pb.SchemaChange{Change: &pb.SchemaChange_Add{Add: stringField(3, "different")}})
		}, wantErr: true},
		{name: "Error: PROMOTE cannot introduce nested fields", edit: func(r *request) {
			r.Operations[5].GetEvolve().Changes[2].GetPromote().Type = structure(stringField(1, "x"))
		}, wantErr: true},
		{name: "Error: PROMOTE cannot introduce a map", edit: func(r *request) {
			r.Operations[5].GetEvolve().Changes[2].GetPromote().Type = nestedSchema().Fields[3].Type
		}, wantErr: true},
		{name: "Error: PROMOTE cannot introduce a list", edit: func(r *request) {
			r.Operations[5].GetEvolve().Changes[2].GetPromote().Type = nestedSchema().Fields[2].Type
		}, wantErr: true},
		{name: "Error: unspecified constraint mode", edit: func(r *request) {
			r.Operations[7].GetConstraintMode().Mode = pb.ConstraintMode_CONSTRAINT_MODE_UNSPECIFIED
		}, wantErr: true},
		{name: "Error: restore source snapshot is not a UUID", edit: func(r *request) {
			r.Operations[9].GetRestore().SourceSnapshotId = "latest"
		}, wantErr: true},
		{name: "Error: result names a missing operation", edit: func(r *request) { r.Results[0].Operation = 12 }, wantErr: true},
		{name: "Error: result query has no projections", edit: func(r *request) { r.Results[0].Query.Select = nil }, wantErr: true},
		{name: "Error: typed-nil operation variant", edit: func(r *request) {
			r.Operations[10].Operation = (*pb.Operation_Drop)(nil)
		}, wantErr: true},
		{name: "Error: operation variant without payload", edit: func(r *request) {
			r.Operations[10].Operation = &pb.Operation_Drop{}
		}, wantErr: true},
		{
			name:      "Error: Entra tenant is not a canonical UUID",
			principal: model.Principal{Provider: "entra", TenantID: "tenant", SubjectID: uuid(2)},
			wantErr:   true,
		},
	}
	for _, test := range tests {
		wire := mixedRequest()
		if test.edit != nil {
			test.edit(wire)
		}
		before := wire.CloneVT()
		principal := cmp.Or(test.principal, owner)
		frozen, err := model.FreezeRequest(t.Context(), principal, wire)
		switch {
		case (err != nil) != test.wantErr:
			t.Errorf("TestFreezeRequest(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		case err != nil:
			if !rejected(err, false) || frozen.Wire() != nil || frozen.Principal() != (model.Principal{}) {
				t.Errorf("TestFreezeRequest(%s): got detail %v and a nonzero request after rejection", test.name, errors.Details(err))
			}
		case !proto.Equal(wire, before):
			t.Errorf("TestFreezeRequest(%s): Freeze changed its input", test.name)
		case frozen.Principal() != principal:
			t.Errorf("TestFreezeRequest(%s): got principal %v, want %v", test.name, frozen.Principal(), principal)
		default:
			checkOwned(t, "TestFreezeRequest("+test.name+")", wire, cmp.Or(test.want, before), frozen.Wire)
		}
	}
}

// TestRequestDeleteAt distinguishes a standalone DELETE from a MERGE action and checks ownership after dispatch.
func TestRequestDeleteAt(t *testing.T) {
	t.Parallel()
	wire := mixedRequest()
	remove := wire.Operations[3].GetDelete()
	want := remove.CloneVT()
	frozen, err := model.FreezeRequest(t.Context(), model.Principal{Provider: "entra", TenantID: uuid(1), SubjectID: uuid(2)}, wire)
	if err != nil {
		t.Fatal(err)
	}
	wire.Operations[3] = wire.Operations[2]
	tests := []struct {
		name  string
		req   model.Request
		index int
		want  bool
	}{
		{"Success: frozen DELETE despite caller replacement", frozen, 3, true},
		{"Success: MERGE delete clause is not a DELETE", frozen, 4, false},
		{"Success: out of range", frozen, len(wire.Operations), false},
		{"Success: negative position", frozen, -1, false},
		{"Success: zero request", model.Request{}, 0, false},
	}
	for _, test := range tests {
		if test.req.IsDeleteAt(test.index) != test.want || (test.req.DeleteAt(test.index) != nil) != test.want {
			t.Error(test.name, "incorrect DELETE selection")
		}
	}
	checkOwned(t, "selected DELETE", remove, want, func() *pb.Delete { return frozen.DeleteAt(3) })
}

// TestRequestUpdateAt checks independent ownership of the selected UPDATE and its ordered target IDs.
func TestRequestUpdateAt(t *testing.T) {
	t.Parallel()
	wire := mixedRequest()
	want := wire.Operations[2].GetUpdate().CloneVT()
	frozen, err := model.FreezeRequest(t.Context(), model.Principal{Provider: "entra", TenantID: uuid(1), SubjectID: uuid(2)}, wire)
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name    string
		request model.Request
		index   int
	}{
		{"Error: DELETE is not an UPDATE", frozen, 3},
		{"Error: MERGE update clause is not an UPDATE", frozen, 4},
		{"Error: negative index", frozen, -1},
		{"Error: index past the last operation", frozen, len(wire.Operations)},
		{"Error: zero request", model.Request{}, 2},
	}
	for _, test := range tests {
		if got := test.request.UpdateAt(test.index); got != nil {
			t.Errorf("TestRequestUpdateAt(%s): got %v, want nil", test.name, got)
		}
		if got := test.request.UpdateTargetIDs(test.index); got != nil {
			t.Errorf("%s: unexpected target IDs %v", test.name, got)
		}
	}
	ids := frozen.UpdateTargetIDs(2)
	var expected []int32
	for _, a := range want.Assignments {
		expected = append(expected, a.FieldId)
	}
	if !slices.Equal(ids, expected) {
		t.Fatalf("assignment order: got %v, want %v", ids, expected)
	}
	ids[0] = 0
	if !slices.Equal(frozen.UpdateTargetIDs(2), expected) {
		t.Fatal("changing returned target IDs changed the frozen request")
	}
	checkOwned(t, "TestRequestUpdateAt(Success: selected UPDATE)", wire.Operations[2].GetUpdate(), want, func() *pb.Update { return frozen.UpdateAt(2) })
}

func TestValidate(t *testing.T) {
	t.Parallel()
	valid := model.Principal{Provider: "entra", TenantID: uuid(1), SubjectID: uuid(2)}
	// other is valid by the generic checks alone, so its rows isolate them from Entra's UUID checks.
	other := model.Principal{Provider: "other", TenantID: "tenant", SubjectID: "subject"}
	tests := []struct {
		name    string
		edit    func(*model.Principal)
		wantErr bool
	}{
		{name: "Success: Entra tenant and object UUIDs"},
		{name: "Success: another provider's opaque identities", edit: func(p *model.Principal) { *p = other }},
		{name: "Error: zero principal", edit: func(p *model.Principal) { *p = model.Principal{} }, wantErr: true},
		{name: "Error: empty provider", edit: func(p *model.Principal) { p.Provider = "" }, wantErr: true},
		{name: "Error: another provider's empty tenant", edit: func(p *model.Principal) { *p = other; p.TenantID = "" }, wantErr: true},
		{name: "Error: another provider's invalid UTF-8 subject", edit: func(p *model.Principal) {
			*p = other
			p.SubjectID = "\xff"
		}, wantErr: true},
		{name: "Error: Entra subject is not a UUID", edit: func(p *model.Principal) { p.SubjectID = "subject" }, wantErr: true},
		{name: "Error: Entra tenant is uppercase", edit: func(p *model.Principal) {
			p.TenantID = strings.ToUpper("0000000a-0000-4000-8000-00000000000b")
		}, wantErr: true},
		{name: "Error: Entra subject is the nil UUID", edit: func(p *model.Principal) {
			p.SubjectID = "00000000-0000-0000-0000-000000000000"
		}, wantErr: true},
	}
	for _, test := range tests {
		p := valid
		if test.edit != nil {
			test.edit(&p)
		}
		err := p.Validate(t.Context())
		switch {
		case (err != nil) != test.wantErr:
			t.Errorf("TestValidate(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		case err != nil && !rejected(err, false):
			t.Errorf("TestValidate(%s): got detail %v", test.name, errors.Details(err))
		}
	}
}

// TestSelectedSnapshotID distinguishes an implicit current selection from an invalid explicit choice.
func TestSelectedSnapshotID(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name    string
		sel     *pb.SnapshotSelection
		want    string
		wantErr bool
	}{
		{"Success: implicit head", nil, "", false},
		{"Success: explicit head", &pb.SnapshotSelection{Selection: &pb.SnapshotSelection_Current{Current: true}}, "", false},
		{"Success: historical ID", &pb.SnapshotSelection{Selection: &pb.SnapshotSelection_SnapshotId{SnapshotId: uuid(1)}}, uuid(1), false},
		{"Error: empty explicit selection", &pb.SnapshotSelection{}, "", true},
		{"Error: typed nil explicit current", &pb.SnapshotSelection{Selection: (*pb.SnapshotSelection_Current)(nil)}, "", true},
		{"Error: typed nil historical ID", &pb.SnapshotSelection{Selection: (*pb.SnapshotSelection_SnapshotId)(nil)}, "", true},
	} {
		got, err := model.SelectedSnapshotID(t.Context(), test.sel)
		if got.String() != test.want || (err != nil) != test.wantErr {
			t.Error(test.name, got, err)
		}
	}
}

func TestParseIDs(t *testing.T) {
	t.Parallel()
	stopped, cancel := context.WithCancel(t.Context())
	cancel()
	type id interface {
		String() string
		IsZero() bool
	}
	parsers := []struct {
		name  string
		parse func(context.Context, string) (id, error)
	}{
		{name: "ParseTableID", parse: func(ctx context.Context, s string) (id, error) { return model.ParseTableID(ctx, s) }},
		{name: "ParseSnapshotID", parse: func(ctx context.Context, s string) (id, error) { return model.ParseSnapshotID(ctx, s) }},
		{name: "ParseRegistrationID", parse: func(ctx context.Context, s string) (id, error) { return model.ParseRegistrationID(ctx, s) }},
		{name: "ParseGenerationID", parse: func(ctx context.Context, s string) (id, error) { return model.ParseGenerationID(ctx, s) }},
	}
	const v1 = "f81d4fae-7dec-11d0-a765-00a0c91e6bf6"
	tests := []struct {
		name     string
		ctx      context.Context
		text     string
		wantErr  bool
		canceled bool
	}{
		{name: "Success: version 4", text: "6ba7b810-9dad-41d1-80b4-00c04fd430c8"},
		{name: "Success: version 1", text: v1},
		{name: "Success: version 7", text: "01890a5d-ac96-774b-bcce-b302099a8057"},
		{name: "Success: the max UUID", text: "ffffffff-ffff-ffff-ffff-ffffffffffff"},
		{name: "Success: a non-nil UUID with no version", text: "00000000-0000-0000-0000-000000000001"},
		{name: "Error: empty text", text: "", wantErr: true},
		{name: "Error: the nil UUID", text: "00000000-0000-0000-0000-000000000000", wantErr: true},
		{name: "Error: uppercase hex", text: strings.ToUpper(v1), wantErr: true},
		{name: "Error: braced", text: "{" + v1 + "}", wantErr: true},
		{name: "Error: URN", text: "urn:uuid:" + v1, wantErr: true},
		{name: "Error: unhyphenated", text: strings.ReplaceAll(v1, "-", ""), wantErr: true},
		{name: "Error: surrounding space", text: " " + v1, wantErr: true},
		{name: "Error: canceled context", ctx: stopped, text: v1, wantErr: true, canceled: true},
	}
	for _, test := range tests {
		ctx := cmp.Or(test.ctx, t.Context())
		for _, p := range parsers {
			got, err := p.parse(ctx, test.text)
			switch {
			case (err != nil) != test.wantErr:
				t.Errorf("TestParseIDs(%s): %s got err == %v, wantErr == %t", test.name, p.name, err, test.wantErr)
			case err != nil:
				if !rejected(err, test.canceled) || !got.IsZero() || got.String() != "" {
					t.Errorf("TestParseIDs(%s): %s got detail %v and ID %q after rejection",
						test.name, p.name, errors.Details(err), got.String())
				}
			case got.IsZero() || got.String() != test.text:
				t.Errorf("TestParseIDs(%s): %s got ID %q (zero %t), want %q", test.name, p.name, got.String(), got.IsZero(), test.text)
			}
		}
	}
}

// lowID, midID and highID order the same way by their bytes and by their canonical text: a digit precedes a letter in
// each.
const (
	lowID  = "0fffffff-ffff-4fff-bfff-ffffffffffff"
	midID  = "9a000000-0000-4000-8000-000000000000"
	highID = "a0000000-0000-1000-8000-000000000000"
)

// BenchmarkParseTableID measures validation of a canonical inventory ID without formatting the result.
func BenchmarkParseTableID(b *testing.B) {
	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		if _, err := model.ParseTableID(ctx, "f81d4fae-7dec-11d0-a765-00a0c91e6bf6"); err != nil {
			b.Fatal(err)
		}
	}
}

func TestSnapshotIDCompare(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		ids  []string
		want []string
	}{
		{
			name: "Success: snapshot IDs order as their canonical text orders",
			ids:  []string{highID, lowID, midID}, want: []string{lowID, midID, highID},
		},
		{name: "Success: equal snapshot IDs compare equal", ids: []string{midID, lowID, midID}, want: []string{lowID, midID, midID}},
	}
	for _, test := range tests {
		ids := make([]model.SnapshotID, 0, len(test.ids))
		for _, s := range test.ids {
			id, err := model.ParseSnapshotID(t.Context(), s)
			if err != nil {
				t.Fatalf("TestSnapshotIDCompare(%s): ParseSnapshotID(%q): %v", test.name, s, err)
			}
			ids = append(ids, id)
		}
		slices.SortFunc(ids, model.SnapshotID.Compare)
		got := make([]string, 0, len(ids))
		for _, id := range ids {
			got = append(got, id.String())
		}
		if !slices.Equal(got, test.want) {
			t.Errorf("TestSnapshotIDCompare(%s): got order %q, want %q", test.name, got, test.want)
		}
	}
}

func TestInternalTableCommands(t *testing.T) {
	t.Parallel()
	principal := model.Principal{Provider: "entra", TenantID: uuid(1), SubjectID: uuid(2)}
	tests := []struct {
		name    string
		kind    model.CommandType
		tables  []model.TableID
		want    []string
		wantErr bool
	}{
		{
			name: "Success: ReassignOwners orders tables as their canonical text orders", kind: model.CommandTypeReassignOwners,
			tables: []model.TableID{tableID(t, highID), tableID(t, lowID), tableID(t, midID)}, want: []string{lowID, midID, highID},
		},
		{name: "Success: Compact", kind: model.CommandTypeCompact, tables: []model.TableID{tableID(t, midID)}, want: []string{midID}},
		{name: "Success: Expire", kind: model.CommandTypeExpire, tables: []model.TableID{tableID(t, highID)}, want: []string{highID}},
		{
			name: "Error: ReassignOwners names the nil table", kind: model.CommandTypeReassignOwners,
			tables: []model.TableID{tableID(t, lowID), {}}, wantErr: true,
		},
		{
			name: "Error: ReassignOwners repeats a table", kind: model.CommandTypeReassignOwners,
			tables: []model.TableID{tableID(t, lowID), tableID(t, midID), tableID(t, lowID)}, wantErr: true,
		},
		{name: "Error: Compact names the nil table", kind: model.CommandTypeCompact, tables: []model.TableID{{}}, wantErr: true},
		{name: "Error: Expire names the nil table", kind: model.CommandTypeExpire, tables: []model.TableID{{}}, wantErr: true},
	}
	for _, test := range tests {
		var c model.Command
		var err error
		switch test.kind {
		case model.CommandTypeReassignOwners:
			var v model.ReassignOwners
			v, err = model.NewReassignOwners(t.Context(), test.tables)
			c.SetReassignOwners(v)
		case model.CommandTypeCompact:
			var v model.Compact
			v, err = model.NewCompact(t.Context(), test.tables[0])
			c.SetCompact(v)
		case model.CommandTypeExpire:
			var v model.Expire
			v, err = model.NewExpire(t.Context(), test.tables[0], []int64{1})
			c.SetExpire(v)
		}
		if (err != nil) != test.wantErr {
			t.Errorf("TestInternalTableCommands(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
			continue
		}
		if err != nil {
			if !rejected(err, false) {
				t.Errorf("TestInternalTableCommands(%s): got detail %v after rejection", test.name, errors.Details(err))
			}
			continue
		}
		frozen, err := model.FreezeInternal(t.Context(), model.InternalArgs{
			Principal: principal, Key: "key", Deadline: time.Unix(1, 0), Command: c,
		})
		if err != nil {
			t.Errorf("TestInternalTableCommands(%s): FreezeInternal: %v", test.name, err)
			continue
		}
		normalized, ok := frozen.Normalized().(*command.InternalCommand)
		if !ok {
			t.Errorf("TestInternalTableCommands(%s): got normalized %T, want *command.InternalCommand", test.name, frozen.Normalized())
			continue
		}
		var got []string
		switch op := normalized.GetOperation().(type) {
		case *command.InternalCommand_ReassignOwners:
			got = op.ReassignOwners.GetTableUuids()
		case *command.InternalCommand_Compact:
			got = []string{op.Compact.GetTableUuid()}
		case *command.InternalCommand_Expire:
			got = []string{op.Expire.GetTableUuid()}
		}
		if !slices.Equal(got, test.want) {
			t.Errorf("TestInternalTableCommands(%s): got normalized table UUIDs %q, want %q", test.name, got, test.want)
		}
	}
}

func literalQuery() *pb.QueryPlan {
	return &pb.QueryPlan{Select: []*pb.Projection{{
		Label: "original",
		Expression: &pb.Expression{Node: &pb.Expression_Literal{Literal: &pb.Scalar{
			Type:  &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_STRING}},
			Value: &pb.Scalar_Text{Text: "value"},
		}}},
	}}}
}

func primitive(p pb.PrimitiveType) *pb.DataType {
	return &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: p}}
}

func decimalType(precision, scale uint32) *pb.DataType {
	return &pb.DataType{Kind: &pb.DataType_Decimal{Decimal: &pb.DecimalType{Precision: precision, Scale: scale}}}
}

func fixedType(width uint32) *pb.DataType {
	return &pb.DataType{Kind: &pb.DataType_FixedBytes{FixedBytes: width}}
}

func structure(fields ...*pb.Field) *pb.DataType {
	return &pb.DataType{Kind: &pb.DataType_Structure{Structure: &pb.StructType{Fields: fields}}}
}

func listOf(element *pb.Field) *pb.DataType {
	return &pb.DataType{Kind: &pb.DataType_List{List: &pb.ListType{Element: element}}}
}

func mapOf(key, value *pb.Field) *pb.DataType {
	return &pb.DataType{Kind: &pb.DataType_Map{Map: &pb.MapType{Key: key, Value: value}}}
}

func stringField(id int32, name string) *pb.Field {
	return &pb.Field{Id: id, Name: name, Type: primitive(stringType)}
}

// compound is a one-field struct type; v1 represents its values only as typed nulls.
func compound() *pb.DataType { return structure(stringField(1, "x")) }

func text(s string) *pb.Scalar {
	return &pb.Scalar{Type: primitive(stringType), Value: &pb.Scalar_Text{Text: s}}
}

func binary(b ...byte) *pb.Scalar {
	return &pb.Scalar{Type: primitive(binaryType), Value: &pb.Scalar_Binary{Binary: b}}
}

func integer(p pb.PrimitiveType, v int64) *pb.Scalar {
	return &pb.Scalar{Type: primitive(p), Value: &pb.Scalar_Integer{Integer: v}}
}

func temporal(p pb.PrimitiveType, v int64) *pb.Scalar {
	return &pb.Scalar{Type: primitive(p), Value: &pb.Scalar_Temporal{Temporal: v}}
}

func decimal(precision, scale uint32, unscaled string) *pb.Scalar {
	return &pb.Scalar{Type: decimalType(precision, scale), Value: &pb.Scalar_Decimal{Decimal: unscaled}}
}

func float64Bits(v uint64) *pb.Scalar {
	return &pb.Scalar{Type: primitive(float64Type), Value: &pb.Scalar_Float64Bits{Float64Bits: v}}
}

func typedNull(t *pb.DataType) *pb.Scalar {
	return &pb.Scalar{Type: t, Value: &pb.Scalar_Null{Null: &pb.Null{}}}
}

func uuidValue(n int) *pb.Scalar {
	return &pb.Scalar{Type: primitive(uuidType), Value: &pb.Scalar_Uuid{Uuid: make([]byte, n)}}
}

func fixedValue(width uint32, n int) *pb.Scalar {
	return &pb.Scalar{Type: fixedType(width), Value: &pb.Scalar_Binary{Binary: make([]byte, n)}}
}

func literal(s *pb.Scalar) *pb.Expression {
	return &pb.Expression{Node: &pb.Expression_Literal{Literal: s}}
}

func column(binding string, id int32) *pb.Expression {
	c := &pb.ColumnReference{Binding: binding, Column: &pb.ColumnReference_FieldId{FieldId: id}}
	return &pb.Expression{Node: &pb.Expression_Column{Column: c}}
}

func field(id int32) *pb.Expression { return column("", id) }

func named(name string) *pb.Expression {
	c := &pb.ColumnReference{Column: &pb.ColumnReference_Name{Name: name}}
	return &pb.Expression{Node: &pb.Expression_Column{Column: c}}
}

func call(f pb.Function, args ...*pb.Expression) *pb.Expression {
	return &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: f, Arguments: args}}}
}

func distinct(f pb.Function, args ...*pb.Expression) *pb.Expression {
	e := call(f, args...)
	e.GetCall().Distinct = true
	return e
}

func table(name string) *pb.TableIdentifier {
	return &pb.TableIdentifier{Namespace: "sales", Name: name}
}

func scan(name, alias string) *pb.Relation {
	return &pb.Relation{Source: &pb.Relation_Table{Table: &pb.Scan{Table: table(name), Alias: alias}}}
}

func derived(q *pb.QueryPlan, alias string) *pb.Relation {
	return &pb.Relation{Source: &pb.Relation_Derived{Derived: &pb.DerivedRelation{Query: q, Alias: alias}}}
}

func plan(from *pb.Relation, projections ...*pb.Expression) *pb.QueryPlan {
	q := &pb.QueryPlan{From: from}
	for _, e := range projections {
		q.Select = append(q.Select, &pb.Projection{Expression: e, Label: "value"})
	}
	return q
}

// joined joins orders to lines under the given aliases; on adds an equality predicate.
func joined(kind pb.JoinKind, left, right string, on bool) *pb.QueryPlan {
	join := &pb.Join{Kind: kind, Left: scan("orders", left), Right: scan("lines", right)}
	if on {
		join.Predicate = call(pb.Function_FUNCTION_EQUAL, field(1), field(2))
	}
	return plan(&pb.Relation{Source: &pb.Relation_Join{Join: join}}, field(1))
}

// negate wraps e in n NOT calls; each call adds two message levels.
func negate(n int, e *pb.Expression) *pb.Expression {
	for range n {
		e = call(pb.Function_FUNCTION_NOT, e)
	}
	return e
}

// conjunctions passes each operand twice, so 2k+2 distinct messages expand to 2^(k+2)-2 occurrences.
func conjunctions(k int) *pb.Expression {
	e := field(1)
	for range k {
		e = call(pb.Function_FUNCTION_AND, e, e)
	}
	return e
}

// orderings keeps a selected zero limit; normalized orderings carry the documented direction and null defaults.
func orderings(normalized bool) *pb.QueryPlan {
	asc, desc := pb.Direction_DIRECTION_ASCENDING, pb.Direction_DIRECTION_DESCENDING
	first, last := pb.NullOrder_NULL_ORDER_FIRST, pb.NullOrder_NULL_ORDER_LAST
	q := plan(nil, field(1))
	q.Limit = proto.Uint64(0)
	q.OrderBy = []*pb.Ordering{order(0, 0), order(desc, 0), order(desc, last)}
	if normalized {
		q.OrderBy = []*pb.Ordering{order(asc, last), order(desc, first), order(desc, last)}
	}
	return q
}

func order(direction pb.Direction, nulls pb.NullOrder) *pb.Ordering {
	return &pb.Ordering{Expression: field(1), Direction: direction, Nulls: nulls}
}

// withUnknown appends unknown varint field 99 to e.
func withUnknown(e *pb.Expression) *pb.Expression {
	e.ProtoReflect().SetUnknown(protowire.AppendVarint(protowire.AppendTag(nil, 99, protowire.VarintType), 1))
	return e
}

func uuid(n int) string { return fmt.Sprintf("00000000-0000-4000-8000-%012x", n) }

// tableID parses canonical table UUID text, failing the test when the setup is invalid.
func tableID(t *testing.T, s string) model.TableID {
	t.Helper()
	id, err := model.ParseTableID(t.Context(), s)
	if err != nil {
		t.Fatalf("tableID(%q): %v", s, err)
	}
	return id
}

func notNull(id int32) *pb.Constraint_NotNull {
	return &pb.Constraint_NotNull{NotNull: &pb.NotNullConstraint{FieldId: id}}
}

func unique(ids ...int32) *pb.Constraint_Unique {
	return &pb.Constraint_Unique{Unique: &pb.KeyConstraint{FieldIds: ids}}
}

func primaryKey(ids ...int32) *pb.Constraint_PrimaryKey {
	return &pb.Constraint_PrimaryKey{PrimaryKey: &pb.KeyConstraint{FieldIds: ids}}
}

func check(e *pb.Expression) *pb.Constraint_Check {
	return &pb.Constraint_Check{Check: &pb.CheckConstraint{Predicate: e}}
}

// foreignKey maps child field 1 twice, which the persisted contract deliberately permits.
func foreignKey(onDelete, onUpdate pb.ReferenceAction) *pb.Constraint_ForeignKey {
	fk := &pb.ForeignKeyConstraint{ChildFieldIds: []int32{1, 1}, ParentTableUuid: uuid(3), ParentConstraintId: uuid(4)}
	fk.OnDelete, fk.OnUpdate = onDelete, onUpdate
	return &pb.Constraint_ForeignKey{ForeignKey: fk}
}

func greaterThanZero() *pb.Expression {
	return call(pb.Function_FUNCTION_GREATER, field(1), literal(integer(int64Type, 0)))
}

func checks(e *pb.Expression) func(*pb.Constraint) {
	return func(c *pb.Constraint) { c.Definition = check(e) }
}

func reference() *pb.ConstraintReference {
	return &pb.ConstraintReference{TableUuid: uuid(7), ConstraintId: uuid(8)}
}

func assign(ids ...int32) []*pb.Assignment {
	var out []*pb.Assignment
	for _, id := range ids {
		out = append(out, &pb.Assignment{FieldId: id, Value: literal(text("closed"))})
	}
	return out
}

func storedConstraint() *pb.Constraint {
	return &pb.Constraint{Id: uuid(1), Name: "required", Definition: notNull(1)}
}

func binaryBatch() *pb.Batch {
	return &pb.Batch{
		Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "payload", Type: primitive(binaryType)}}},
		Rows:   []*pb.Row{{Values: []*pb.Scalar{binary(1, 2)}}, {Values: []*pb.Scalar{typedNull(primitive(binaryType))}}},
	}
}

// TestBatchPartition checks stable position-based separation, including duplicate values and true typed empties,
// and verifies that the mask and mutable wire copies cannot alter any frozen result.
func TestBatchPartition(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	wire := binaryBatch()
	wire.Rows = append(wire.Rows, &pb.Row{Values: []*pb.Scalar{binary(3)}})
	wire.Schema.Columns = append(wire.Schema.Columns, wire.Schema.Columns[0].CloneVT())
	for _, row := range wire.Rows {
		row.Values = append(row.Values, binary(9))
	}
	wire.Rows = append(wire.Rows, wire.Rows[0])
	input, err := model.FreezeBatch(ctx, wire)
	if err != nil {
		t.Fatal(err)
	}
	empty, err := model.FreezeBatch(ctx, &pb.Batch{Schema: wire.Schema})
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name    string
		input   model.Batch
		mask    []bool
		yes, no []int
		wantErr bool
	}{
		{"Success: retain repeated unmarked values", input, []bool{false, true, true, false}, []int{1, 2}, []int{0, 3}, false},
		{"Success: split equal values by position in order", input, []bool{true, false, true, false}, []int{0, 2}, []int{1, 3}, false},
		{"Success: all unmarked", input, make([]bool, 4), nil, []int{0, 1, 2, 3}, false},
		{"Success: all marked", input, []bool{true, true, true, true}, []int{0, 1, 2, 3}, nil, false},
		{"Success: typed empty", empty, []bool{}, nil, nil, false},
		{"Error: zero batch", model.Batch{}, []bool{}, nil, nil, true},
		{"Error: missing empty selection", empty, nil, nil, nil, true},
		{"Error: short mask", input, []bool{true}, nil, nil, true},
		{"Error: long nonempty mask", input, make([]bool, 5), nil, nil, true},
		{"Error: surplus mark", empty, []bool{false}, nil, nil, true},
	}
	for _, test := range tests {
		yes, no, err := test.input.Partition(ctx, test.mask)
		for i, want := range []model.Batch{yes, no} {
			got, cause := test.input.SelectMarked(ctx, test.mask, i == 0)
			if (cause != nil) != test.wantErr || !proto.Equal(got.Wire(), want.Wire()) {
				t.Fatalf("%s: selected side %d differs from partition: %v", test.name, i, cause)
			}
		}
		if test.wantErr {
			if yes.Wire() != nil || no.Wire() != nil || !rejected(err, false) {
				t.Errorf("%s: partial partition or wrong refusal: %v", test.name, err)
			}
			continue
		}
		if err != nil {
			t.Fatalf("%s: %v", test.name, err)
		}
		clear(test.mask)
		for i, batch := range []model.Batch{yes, no} {
			want := &pb.Batch{Schema: wire.Schema}
			for _, pos := range [][]int{test.yes, test.no}[i] {
				want.Rows = append(want.Rows, wire.Rows[pos])
			}
			mutable := batch.Wire()
			if !proto.Equal(want, mutable) {
				t.Fatalf("%s: side %d: got %v, want %v", test.name, i, mutable, want)
			}
			mutable.Schema.Columns[0].Label = "changed"
			if len(mutable.Rows) > 0 {
				mutable.Rows[0].Values[0].Reset()
			}
			if !proto.Equal(want, batch.Wire()) || !proto.Equal(wire, input.Wire()) {
				t.Fatalf("%s: wire mutation changed frozen side %d", test.name, i)
			}
		}
	}
	ended, cancel := context.WithCancel(ctx)
	cancel()
	if yes, no, err := input.Partition(ended, nil); yes.Wire() != nil || no.Wire() != nil || !errors.Is(err, ended.Err()) {
		t.Fatalf("canceled partition: %v", err)
	}
	for at := 1; at <= 2*input.NumRows()+3; at++ {
		child, cancel := context.WithCancel(ctx)
		cut := &partitionCut{Context: child, cancel: cancel, remaining: at}
		yes, no, err := input.Partition(cut, []bool{true, false, false, true})
		cancel()
		if yes.Wire() != nil || no.Wire() != nil || !errors.Is(err, context.Canceled) || !rejected(err, true) {
			t.Errorf("cancellation at observation %d returned rows or wrong error: %v", at, err)
		}
	}
}

// BenchmarkBatchPartition measures row selection without wire conversion for uniform and mixed DELETE matches.
func BenchmarkBatchPartition(b *testing.B) {
	wire := binaryBatch()
	wire.Rows = slices.Repeat(wire.Rows, 512)
	input, err := model.FreezeBatch(b.Context(), wire)
	if err != nil {
		b.Fatal(err)
	}
	for _, every := range []int{0, 1, 2} {
		b.Run(fmt.Sprintf("mark-every-%d", every), func(b *testing.B) {
			mask := make([]bool, input.NumRows())
			for i := range mask {
				mask[i] = every != 0 && i%every == 0
			}
			b.ReportAllocs()
			for b.Loop() {
				if _, _, err := input.Partition(b.Context(), mask); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// TestVariableLiteral checks the standalone payload ceiling, fixed width, UTF-8 requirement and unknown-field refusals.
func TestVariableLiteral(t *testing.T) {
	t.Parallel()
	b := make([]byte, model.MaxExpandedPayloadBytes+1)
	fixed := func(width uint32, payload []byte) *pb.Scalar {
		return &pb.Scalar{Type: &pb.DataType{Kind: &pb.DataType_FixedBytes{FixedBytes: width}}, Value: &pb.Scalar_Binary{Binary: payload}}
	}
	unknownFixed := fixed(1, b[:1])
	unknownFixed.ProtoReflect().SetUnknown([]byte{0x78, 1})
	unknown := text("valid")
	unknown.Type.ProtoReflect().SetUnknown([]byte{0x78, 1})
	for _, test := range []struct {
		name    string
		cell    *pb.Scalar
		wantErr bool
	}{
		{"Success: binary at the byte ceiling", binary(b[:len(b)-1]...), false},
		{"Error: binary one byte beyond ceiling", binary(b...), true},
		{"Success: fixed binary at the byte ceiling", fixed(uint32(len(b)-1), b[:len(b)-1]), false},
		{"Error: matching fixed width beyond ceiling", fixed(uint32(len(b)), b), true},
		{"Error: fixed binary shorter than declared", fixed(2, b[:1]), true},
		{"Error: zero width with empty payload", fixed(0, nil), true},
		{"Error: fixed binary has unknown fields", unknownFixed, true},
		{"Success: valid multibyte text", text("雪"), false},
		{"Error: malformed UTF-8", text("\xff"), true},
		{"Success: arbitrary binary need not be UTF-8", binary(0xff), false},
		{"Error: text type has unknown fields", unknown, true},
	} {
		err := model.ValidateLiteral(t.Context(), test.cell)
		if (err != nil) != test.wantErr || err != nil && !rejected(err, false) {
			t.Errorf("%s: %v", test.name, err)
		}
	}
}

// TestLiteralHandoffCancellation cancels a valid binary literal between admission and delivery.
// A caller must not see a successful validation when cancellation is observable at handoff.
func TestLiteralHandoffCancellation(t *testing.T) {
	t.Parallel()
	child, cancel := context.WithCancel(t.Context())
	defer cancel()
	ctx := &partitionCut{Context: child, cancel: cancel, remaining: 2}
	err := model.ValidateLiteral(ctx, binaryBatch().Rows[0].Values[0])
	if !errors.Is(err, context.Canceled) || !rejected(err, true) {
		t.Fatalf("literal handoff: got %v, want classified cancellation", err)
	}
}

// partitionCut cancels a real child context at a selected observation, including just before result delivery.
type partitionCut struct {
	context.Context
	cancel    context.CancelFunc
	remaining int
}

// Err trips the selected observation during a synchronous model operation.
func (c *partitionCut) Err() error {
	c.remaining--
	if c.remaining == 0 {
		c.cancel()
	}
	return c.Context.Err()
}

// cell makes s the only row of a batch whose single column has s's type.
func cell(s *pb.Scalar) func(*pb.Batch) {
	return func(b *pb.Batch) {
		b.Schema.Columns[0].Type = s.GetType().CloneVT()
		b.Rows = []*pb.Row{{Values: []*pb.Scalar{s}}}
	}
}

func sharedRows(label string, copies int, value *pb.Scalar) *pb.Batch {
	schema := &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: label, Type: value.GetType().CloneVT()}}}
	row := &pb.Row{Values: []*pb.Scalar{value}}
	return &pb.Batch{Schema: schema, Rows: slices.Repeat([]*pb.Row{row}, copies)}
}

// labels repeats, case-folds and empties result labels, which are presentation text rather than field identities.
func labels() *pb.ResultSchema {
	return &pb.ResultSchema{Columns: []*pb.ResultColumn{
		{Label: "x", Type: primitive(stringType)},
		{Label: "X", Type: primitive(int64Type)},
		{Label: "x", Type: primitive(binaryType)},
		{Label: "", Type: primitive(uuidType)},
	}}
}

// nestedSchema starts at Iceberg's initial schema ID and gives list, map and struct children their own field IDs.
func nestedSchema() *pb.Schema {
	key := &pb.Field{Id: 6, Name: "key", Required: true, Type: primitive(stringType)}
	value := &pb.Field{Id: 7, Name: "value", Type: structure(
		&pb.Field{Id: 8, Name: "amount", Type: decimalType(38, 38)},
		&pb.Field{Id: 9, Name: "digest", Type: fixedType(32)},
	)}
	return &pb.Schema{Id: 0, Fields: []*pb.Field{
		{Id: 1, Name: "x", Required: true, Type: primitive(int64Type), Documentation: "row key"},
		stringField(2, "X"),
		{Id: 3, Name: "tags", Type: listOf(stringField(4, "element"))},
		{Id: 5, Name: "attributes", Type: mapOf(key, value)},
	}}
}

// amount returns the struct field nested in nestedSchema's map value.
func amount(s *pb.Schema) *pb.Field {
	return s.GetFields()[3].GetType().GetMap().GetValue().GetType().GetStructure().GetFields()[0]
}

// mixedRequest is valid and already normalized: its sets are sorted and new foreign key actions are explicit.
func mixedRequest() *pb.ExecuteTransactionRequest {
	noAction := pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION
	id := &pb.Field{Id: 1, Name: "id", Required: true, Type: primitive(int64Type)}
	create := &pb.CreateTable{
		Table:  table("orders"),
		Schema: &pb.Schema{Fields: []*pb.Field{id, stringField(2, "state")}},
		Constraints: []*pb.Constraint{
			{Name: "orders_pk", Definition: primaryKey(1)},
			{Name: "orders_customer", Definition: foreignKey(noAction, noAction)},
		},
		Acl: []*pb.Grant{{
			Principal:  &pb.Principal{Provider: "entra", TenantId: uuid(1), SubjectId: uuid(2)},
			Permission: pb.TablePermission_TABLE_PERMISSION_READ_WRITE,
		}},
	}
	appended := &pb.Append{Table: table("staging"), Source: &pb.DataSource{Source: &pb.DataSource_Rows{Rows: binaryBatch()}}}
	update := &pb.Update{Table: table("orders"), Assignments: assign(2), Predicate: call(pb.Function_FUNCTION_IS_NULL, field(2))}
	remove := &pb.Delete{Table: table("orders"), Predicate: call(pb.Function_FUNCTION_EQUAL, field(2), literal(text("void")))}
	merge := &pb.Merge{
		Table:     table("customers"),
		Source:    &pb.DataSource{Source: &pb.DataSource_Query{Query: plan(scan("staging", ""), field(1), field(2))}},
		Predicate: call(pb.Function_FUNCTION_IS_NOT_NULL, field(1)),
		When: []*pb.MergeWhen{
			{Match: pb.MatchKind_MATCH_KIND_MATCHED, Action: &pb.MergeWhen_Update{Update: &pb.MergeUpdate{Assignments: assign(2)}}},
			{
				Match:  pb.MatchKind_MATCH_KIND_NOT_MATCHED_BY_TARGET,
				Action: &pb.MergeWhen_Insert{Insert: &pb.MergeInsert{Assignments: assign(1, 2)}},
			},
			{Match: pb.MatchKind_MATCH_KIND_NOT_MATCHED_BY_SOURCE, Action: &pb.MergeWhen_Delete{Delete: &pb.Null{}}},
		},
	}
	evolve := &pb.EvolveSchema{Table: table("customers"), Changes: []*pb.SchemaChange{
		{Change: &pb.SchemaChange_Add{Add: stringField(3, "note")}},
		{Change: &pb.SchemaChange_Rename{Rename: &pb.RenameColumn{FieldId: 2, Name: "status"}}},
		{Change: &pb.SchemaChange_Promote{Promote: &pb.PromoteColumn{FieldId: 1, Type: primitive(int64Type)}}},
		{Change: &pb.SchemaChange_Reorder{Reorder: &pb.ReorderColumns{FieldIds: []int32{2, 1, 3}}}},
		{Change: &pb.SchemaChange_DropFieldId{DropFieldId: 3}},
	}}
	added := &pb.AddConstraint{Table: table("orders"), Constraint: &pb.Constraint{Name: "state_required", Definition: notNull(2)}}
	modes := &pb.SetConstraintMode{Constraints: []*pb.ConstraintReference{reference()}, Mode: pb.ConstraintMode_CONSTRAINT_MODE_DEFERRED}
	restore := &pb.Restore{Table: table("customers"), SourceSnapshotId: uuid(5), SourceTableUuid: uuid(6)}
	return &pb.ExecuteTransactionRequest{
		Version:        1,
		IdempotencyKey: "request-1",
		ReadSet:        []*pb.TableIdentifier{table("customers"), table("orders")},
		WriteSet:       []*pb.TableIdentifier{table("customers"), table("orders"), table("staging")},
		Operations: []*pb.Operation{
			{Operation: &pb.Operation_Create{Create: create}},
			{Operation: &pb.Operation_Append{Append: appended}},
			{Operation: &pb.Operation_Update{Update: update}},
			{Operation: &pb.Operation_Delete{Delete: remove}},
			{Operation: &pb.Operation_Merge{Merge: merge}},
			{Operation: &pb.Operation_Evolve{Evolve: evolve}},
			{Operation: &pb.Operation_AddConstraint{AddConstraint: added}},
			{Operation: &pb.Operation_ConstraintMode{ConstraintMode: modes}},
			{Operation: &pb.Operation_DropConstraint{DropConstraint: &pb.DropConstraint{Constraint: reference()}}},
			{Operation: &pb.Operation_Restore{Restore: restore}},
			{Operation: &pb.Operation_Drop{Drop: &pb.DropTable{Table: table("staging")}}},
			{Operation: &pb.Operation_Query{Query: plan(scan("orders", ""), field(1))}},
		},
		Results:  []*pb.ResultProjection{{Operation: 11, Query: plan(scan("orders", ""), call(pb.Function_FUNCTION_COUNT))}},
		Deadline: &timestamppb.Timestamp{Seconds: 1_900_000_000, Nanos: 5},
	}
}

// TestSelectMerge distinguishes inline rows, a source-free query and an explicitly declared direct scan.
// Refused shapes must expose neither catalog coordinates nor a usable mutable operation.
func TestSelectMerge(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name, source, read string
		inline, wantErr    bool
	}{
		{"Success: inline rows", "", "", true, false},
		{"Success: source-free query", "", "", false, false},
		{"Success: distinct scan", "staging", "staging", false, false},
		{"Success: self scan", "customers", "customers", false, false},
		{"Error: undeclared scan", "staging", "", false, true},
		{"Error: target declaration cannot stand in for scanned peer", "staging", "customers", false, true},
		{"Error: source-free query declares a read", "", "staging", false, true},
		{"Error: spurious read on inline input", "", "staging", true, true},
	} {
		w := mixedRequest()
		w.Operations, w.Results = w.Operations[4:5], nil
		m := w.Operations[0].GetMerge()
		m.TargetKey = &pb.ConstraintReference{TableUuid: uuid(4), ConstraintId: uuid(5)}
		w.ReadSet, w.WriteSet = nil, []*pb.TableIdentifier{m.Table}
		want := model.MergeSelection{Target: model.NewTableName("sales", "customers"), TableUUID: uuid(4), ConstraintID: uuid(5), Inline: test.inline}
		if test.read != "" {
			w.ReadSet = []*pb.TableIdentifier{table(test.read)}
		}
		if test.inline {
			m.Source = &pb.DataSource{Source: &pb.DataSource_Rows{Rows: binaryBatch()}}
		} else if test.source == "" {
			m.Source.GetQuery().From = nil
		} else {
			m.Source.GetQuery().From = scan(test.source, "")
			want.Source = model.NewTableName("sales", test.source)
		}
		req, err := model.FreezeRequest(t.Context(), model.Principal{Provider: "local", TenantID: "test", SubjectID: "writer"}, w)
		if err != nil {
			t.Fatal(test.name, err)
		}
		got, ok := req.SelectMerge()
		if test.wantErr {
			if ok || got != (model.MergeSelection{}) || req.SingleInlineMerge() != nil || req.SingleQueryMerge() != nil {
				t.Fatal(test.name, "partial selection")
			}
		} else if !ok || got != want || (req.SingleInlineMerge() != nil) != test.inline || (req.SingleQueryMerge() != nil) == test.inline {
			t.Fatal(test.name, "incorrect selection", got)
		}
	}
}

// checkOwned clobbers the caller's input and one returned copy, then requires a fresh copy to still equal want.
func checkOwned[M proto.Message](t *testing.T, name string, input, want M, wire func() M) {
	t.Helper()
	got := wire()
	if !proto.Equal(got, want) {
		t.Errorf("%s: got %v, want %v", name, got, want)
		return
	}
	clobber(input.ProtoReflect(), map[proto.Message]bool{})
	clobber(got.ProtoReflect(), map[proto.Message]bool{})
	switch {
	case proto.Equal(got, want):
		t.Errorf("%s: clobbering did not change the returned copy", name)
	case !proto.Equal(wire(), want):
		t.Errorf("%s: the frozen value shares memory with its input or a returned copy", name)
	}
}

// clobber changes every populated scalar in place, visiting each shared message once.
func clobber(m protoreflect.Message, seen map[proto.Message]bool) {
	if !m.IsValid() || seen[m.Interface()] {
		return
	}
	seen[m.Interface()] = true
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		switch {
		case fd.IsList() && fd.Message() != nil:
			for i := range v.List().Len() {
				clobber(v.List().Get(i).Message(), seen)
			}
		case fd.IsList():
			for i := range v.List().Len() {
				v.List().Set(i, changed(fd, v.List().Get(i)))
			}
		case fd.Message() != nil:
			clobber(v.Message(), seen)
		default:
			// Set writes through existing oneof wrappers and optional pointers, exposing any that are shared.
			m.Set(fd, changed(fd, v))
		}
		return true
	})
}

// changed returns a different value of fd's kind. Bytes are inverted in place to expose shared buffers.
func changed(fd protoreflect.FieldDescriptor, v protoreflect.Value) protoreflect.Value {
	switch fd.Kind() {
	case protoreflect.BoolKind:
		return protoreflect.ValueOfBool(!v.Bool())
	case protoreflect.EnumKind:
		return protoreflect.ValueOfEnum(^v.Enum())
	case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind:
		return protoreflect.ValueOfInt32(^int32(v.Int()))
	case protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
		return protoreflect.ValueOfInt64(^v.Int())
	case protoreflect.Uint32Kind, protoreflect.Fixed32Kind:
		return protoreflect.ValueOfUint32(^uint32(v.Uint()))
	case protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		return protoreflect.ValueOfUint64(^v.Uint())
	case protoreflect.StringKind:
		return protoreflect.ValueOfString(v.String() + "!")
	case protoreflect.BytesKind:
		b := v.Bytes()
		for i := range b {
			b[i] = ^b[i]
		}
	}
	return v
}

// rejected checks the detail errors.ToStatus sends; clients resend a request only when permanent is false.
func rejected(err error, canceled bool) bool {
	d := errors.Details(err)
	if canceled {
		return d.GetKind() == pb.ErrorKind_ERROR_KIND_CANCELED && !d.GetPermanent()
	}
	return d.GetKind() == pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT && d.GetPermanent()
}
