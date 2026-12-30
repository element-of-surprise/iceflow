package integrity_test

import (
	"slices"
	"strconv"
	"strings"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/integrity"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/sizes"
)

// TestBindForeignKey compares actual ordered mappings, including repeated child IDs. Every refusal must return
// no mapping, including an oversized schema on either side or a mismatch after the first component bound successfully.
func TestBindForeignKey(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	const (
		fid  = "00000000-0000-4000-8000-000000000007"
		pid  = "00000000-0000-4000-8000-000000000008"
		i32  = pb.PrimitiveType_PRIMITIVE_TYPE_INT32
		i64  = pb.PrimitiveType_PRIMITIVE_TYPE_INT64
		date = pb.PrimitiveType_PRIMITIVE_TYPE_DATE
		bad  = pb.ErrorKind_ERROR_KIND_INVALID_CONSTRAINT
	)
	freeze := func(c *pb.Constraint) model.Constraint {
		t.Helper()
		r, err := model.FreezeConstraint(ctx, c)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	field := func(id int32, name string, typ pb.PrimitiveType) *pb.Field {
		return &pb.Field{Id: id, Name: name, Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: typ}}}
	}
	sc := func(fields ...*pb.Field) model.Schema {
		t.Helper()
		s, err := model.FreezeSchema(ctx, &pb.Schema{Fields: fields})
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	list := func(id, elem int32, name string) *pb.Field {
		f := field(id, name, i32)
		f.Type = &pb.DataType{Kind: &pb.DataType_List{List: &pb.ListType{Element: field(elem, name, i32)}}}
		return f
	}
	fixed := func(id int32, name string, width uint32) *pb.Field {
		return &pb.Field{Id: id, Name: name, Type: &pb.DataType{Kind: &pb.DataType_FixedBytes{FixedBytes: width}}}
	}
	decimal := func(id int32, name string, precision, scale uint32) *pb.Field {
		d := &pb.DecimalType{Precision: precision, Scale: scale}
		return &pb.Field{Id: id, Name: name, Type: &pb.DataType{Kind: &pb.DataType_Decimal{Decimal: d}}}
	}
	tests := []struct {
		name string
		edit func(*model.Table, *model.Table, *pb.ForeignKeyConstraint, *pb.Constraint)
		want pb.ErrorKind
	}{
		{"Success: repeated child and reordered parent UNIQUE", nil, 0},
		{"Success: parent PRIMARY KEY", func(_, _ *model.Table, _ *pb.ForeignKeyConstraint, p *pb.Constraint) {
			p.Definition = &pb.Constraint_PrimaryKey{PrimaryKey: p.GetUnique()}
		}, 0},
		{"Error: wrong parent UUID", func(_, p *model.Table, _ *pb.ForeignKeyConstraint, _ *pb.Constraint) { p.ID = model.TableID{3} }, bad},
		{"Error: different requested parent key", func(_, _ *model.Table, f *pb.ForeignKeyConstraint, _ *pb.Constraint) { f.ParentConstraintId = fid }, bad},
		{"Error: deferrable parent", func(_, _ *model.Table, _ *pb.ForeignKeyConstraint, p *pb.Constraint) { p.Deferrable = true }, bad},
		{"Error: non-key parent", func(_, _ *model.Table, _ *pb.ForeignKeyConstraint, p *pb.Constraint) {
			p.Definition = &pb.Constraint_NotNull{NotNull: &pb.NotNullConstraint{FieldId: 2}}
		}, bad},
		{"Error: unequal arity", func(_, _ *model.Table, f *pb.ForeignKeyConstraint, _ *pb.Constraint) { f.ChildFieldIds = []int32{5} }, bad},
		{"Error: longer child key must not return partial mapping", func(_, _ *model.Table, f *pb.ForeignKeyConstraint, _ *pb.Constraint) {
			f.ChildFieldIds = []int32{5, 5, 5}
		}, bad},
		{"Error: missing hydration is a caller failure", func(c, _ *model.Table, _ *pb.ForeignKeyConstraint, _ *pb.Constraint) { c.Schema = model.Schema{} }, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: valid child key in a schema wider than the scan limit", func(c, _ *model.Table, _ *pb.ForeignKeyConstraint, _ *pb.Constraint) {
			fields := c.Schema.Wire().Fields
			for i := 0; i < 64; i++ {
				fields = append(fields, field(int32(10+i), "extra"+strconv.Itoa(i), i32))
			}
			c.Schema = sc(fields...)
		}, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{"Error: valid parent key in a schema larger than the scan limit", func(_, p *model.Table, _ *pb.ForeignKeyConstraint, _ *pb.Constraint) {
			fields := p.Schema.Wire().Fields
			fields[0].Documentation = strings.Repeat("x", 4*sizes.MiB)
			p.Schema = sc(fields...)
		}, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{"Error: selected child key belongs to a different table", func(c, _ *model.Table, _ *pb.ForeignKeyConstraint, _ *pb.Constraint) { c.ID = model.TableID{4} }, bad},
		{"Error: duplicate target ID is ambiguous", func(_, p *model.Table, _ *pb.ForeignKeyConstraint, def *pb.Constraint) {
			p.Constraints = []model.Constraint{freeze(def)}
		}, bad},
		{"Error: later parent component missing", func(_, _ *model.Table, _ *pb.ForeignKeyConstraint, p *pb.Constraint) { p.GetUnique().FieldIds[1] = 77 }, bad},
		{"Error: later parent component has different integer width", func(_, p *model.Table, _ *pb.ForeignKeyConstraint, _ *pb.Constraint) {
			p.Schema = sc(field(2, "lo", i64), field(9, "hi", i32))
		}, bad},
		{"Error: bigint child cannot bind an integer parent by numeric coercion", func(c, _ *model.Table, _ *pb.ForeignKeyConstraint, _ *pb.Constraint) {
			c.Schema = sc(field(5, "k", i64))
		}, bad},
		{"Error: equal scale does not imply equal precision", func(c, p *model.Table, _ *pb.ForeignKeyConstraint, _ *pb.Constraint) {
			c.Schema = sc(decimal(5, "k", 38, 4))
			p.Schema = sc(decimal(2, "lo", 37, 4), decimal(9, "hi", 38, 4))
		}, bad},
		{"Error: equal precision does not imply equal scale", func(c, p *model.Table, _ *pb.ForeignKeyConstraint, _ *pb.Constraint) {
			c.Schema = sc(decimal(5, "k", 38, 4))
			p.Schema = sc(decimal(2, "lo", 38, 0), decimal(9, "hi", 38, 4))
		}, bad},
		{"Error: scale zero decimal cannot coerce to integer", func(c, _ *model.Table, _ *pb.ForeignKeyConstraint, _ *pb.Constraint) {
			c.Schema = sc(decimal(5, "k", 9, 0))
		}, bad},
		{"Error: DATE is not its physical int32 carrier", func(_, p *model.Table, _ *pb.ForeignKeyConstraint, _ *pb.Constraint) {
			p.Schema = sc(field(2, "lo", date), field(9, "hi", i32))
		}, bad},
		{"Error: later fixed component differs in width", func(c, p *model.Table, _ *pb.ForeignKeyConstraint, _ *pb.Constraint) {
			c.Schema = sc(fixed(5, "k", 16))
			p.Schema = sc(fixed(2, "lo", 15), fixed(9, "hi", 16))
		}, bad},
		{"Error: fixed binary does not coerce to variable binary", func(c, p *model.Table, _ *pb.ForeignKeyConstraint, _ *pb.Constraint) {
			c.Schema = sc(fixed(5, "k", 16))
			p.Schema = sc(field(2, "lo", pb.PrimitiveType_PRIMITIVE_TYPE_BINARY), fixed(9, "hi", 16))
		}, bad},
		{"Error: UUID does not coerce to fixed binary of the same width", func(c, p *model.Table, _ *pb.ForeignKeyConstraint, _ *pb.Constraint) {
			c.Schema = sc(field(5, "k", pb.PrimitiveType_PRIMITIVE_TYPE_UUID))
			p.Schema = sc(field(2, "lo", pb.PrimitiveType_PRIMITIVE_TYPE_UUID), fixed(9, "hi", 16))
		}, bad},
		{"Error: a matching first wall component cannot mask an instant mismatch", func(c, p *model.Table, _ *pb.ForeignKeyConstraint, _ *pb.Constraint) {
			const wall = pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP
			c.Schema = sc(field(5, "x", wall))
			p.Schema = sc(field(2, "lo", pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ), field(9, "hi", wall))
		}, bad},
		{"Error: matching floating types unsupported", func(c, p *model.Table, _ *pb.ForeignKeyConstraint, _ *pb.Constraint) {
			const f = pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT32
			c.Schema = sc(field(5, "x", f))
			p.Schema = sc(field(2, "lo", f), field(9, "hi", f))
		}, pb.ErrorKind_ERROR_KIND_UNSUPPORTED_SCHEMA},
		{"Error: list keys are unsupported regardless of element IDs", func(c, p *model.Table, _ *pb.ForeignKeyConstraint, _ *pb.Constraint) {
			c.Schema = sc(list(5, 8, "c"))
			p.Schema = sc(list(2, 7, "lo"), list(9, 6, "hi"))
		}, pb.ErrorKind_ERROR_KIND_UNSUPPORTED_SCHEMA},
		{"Error: list against primitive is not a supported key comparison", func(c, _ *model.Table, _ *pb.ForeignKeyConstraint, _ *pb.Constraint) {
			c.Schema = sc(list(5, 8, "c"))
		}, pb.ErrorKind_ERROR_KIND_UNSUPPORTED_SCHEMA},
		{"Error: missing later field precedes unsupported floating type", func(c, p *model.Table, f *pb.ForeignKeyConstraint, _ *pb.Constraint) {
			const d = pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64
			c.Schema = sc(field(5, "k", d))
			p.Schema = sc(field(2, "lo", d), field(9, "hi", d))
			f.ChildFieldIds[1] = 77
		}, bad},
		{"Error: self reference cannot bind different schema or rules under same UUID", func(c, p *model.Table, f *pb.ForeignKeyConstraint, _ *pb.Constraint) {
			p.ID = c.ID
			f.ParentTableUuid = c.ID.String()
			c.Schema = sc(field(5, "child", i32), field(2, "lo", i32), field(9, "hi", i32))
		}, bad},
		{"Success: self reference uses its own rule and columns", func(c, p *model.Table, f *pb.ForeignKeyConstraint, def *pb.Constraint) {
			p.ID = c.ID
			f.ParentTableUuid = c.ID.String()
			c.Schema = sc(field(5, "child", i32), field(2, "lo", i32), field(9, "hi", i32))
			c.Constraints = []model.Constraint{freeze(def)}
			def.Deferrable = true
		}, 0},
	}
	for _, col := range []*pb.Field{field(1, "child", pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN), field(1, "child", i64),
		field(1, "child", date), field(1, "child", pb.PrimitiveType_PRIMITIVE_TYPE_STRING), fixed(1, "child", 16), decimal(1, "child", 38, 4)} {
		typ := col.Type
		child := model.Table{ID: model.TableID{1}, Schema: sc(col)}
		parent := model.Table{ID: model.TableID{2}, Schema: sc(&pb.Field{Id: 3, Name: "parent", Type: typ})}
		f := &pb.ForeignKeyConstraint{ParentTableUuid: parent.ID.String(), ParentConstraintId: pid, ChildFieldIds: []int32{1},
			OnDelete: pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION, OnUpdate: pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION}
		child.Constraints = []model.Constraint{freeze(&pb.Constraint{Id: fid, Name: "fk", Definition: &pb.Constraint_ForeignKey{ForeignKey: f}})}
		parent.Constraints = []model.Constraint{freeze(&pb.Constraint{Id: pid, Name: "key", Definition: &pb.Constraint_Unique{Unique: &pb.KeyConstraint{FieldIds: []int32{3}}}})}
		got, err := integrity.BindForeignKey(ctx, model.NewConstraintKey(child.ID, fid), child.Immutable(), parent.Immutable())
		want := integrity.ForeignKeyPair{Child: 1, Parent: 3, Type: typ.GetPrimitive(), FixedBytes: typ.GetFixedBytes(),
			Precision: typ.GetDecimal().GetPrecision(), Scale: typ.GetDecimal().GetScale()}
		if err != nil || !slices.Equal(got.Copy(), []integrity.ForeignKeyPair{want}) {
			t.Errorf("Success: %v component: %v, %v", typ, got.Copy(), err)
		}
	}
	for _, test := range tests {
		child := model.Table{ID: model.TableID{1}, Schema: sc(field(5, "k", i32))}
		parent := model.Table{ID: model.TableID{2}, Schema: sc(field(2, "k", i32), field(9, "K", i32))}
		fk := &pb.ForeignKeyConstraint{ParentTableUuid: parent.ID.String(), ParentConstraintId: pid, ChildFieldIds: []int32{5, 5},
			OnDelete: pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION, OnUpdate: pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION}
		p := &pb.Constraint{Id: pid, Name: "parent", Definition: &pb.Constraint_Unique{Unique: &pb.KeyConstraint{FieldIds: []int32{9, 2}}}}
		if test.edit != nil {
			test.edit(&child, &parent, fk, p)
		}
		child.Constraints = append(child.Constraints, freeze(&pb.Constraint{Id: fid, Name: "child", Definition: &pb.Constraint_ForeignKey{ForeignKey: fk}}))
		parent.Constraints = append(parent.Constraints, freeze(p))
		childKey := model.NewConstraintKey(model.TableID{1}, fid)
		got, err := integrity.BindForeignKey(ctx, childKey, child.Immutable(), parent.Immutable())
		if test.want != 0 {
			d := errors.Details(err)
			cat := pb.ErrorCategory_ERROR_CATEGORY_TABLE
			if test.want == pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
				cat = pb.ErrorCategory_ERROR_CATEGORY_REQUEST
			} else if test.want == pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED {
				cat = pb.ErrorCategory_ERROR_CATEGORY_RESOURCE
			}
			if got.Len() != 0 || d.GetKind() != test.want || d.GetCategory() != cat || !d.GetPermanent() {
				t.Errorf("%s: mapping %v, error %v", test.name, got.Copy(), err)
			}
			continue
		}
		want := []integrity.ForeignKeyPair{{Child: 5, Parent: 9, Type: i32}, {Child: 5, Parent: 2, Type: i32}}
		if err != nil || !slices.Equal(got.Copy(), want) {
			t.Errorf("%s: got %v, want %v: %v", test.name, got.Copy(), want, err)
		}
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		got, err = integrity.BindForeignKey(canceled, childKey, child.Immutable(), parent.Immutable())
		if got.Len() != 0 || !errors.Is(err, context.Canceled) {
			t.Errorf("%s: canceled binding returned %v, %v", test.name, got.Copy(), err)
		}
	}
}
