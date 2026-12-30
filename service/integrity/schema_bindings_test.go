package integrity

import (
	"math"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/model"
)

// promotionImage freezes an independently valid one-cell image on either side of a proposed widening.
func promotionImage(t *testing.T, cell *pb.Scalar) (model.Schema, model.Batch) {
	t.Helper()
	s, err := model.FreezeSchema(t.Context(), &pb.Schema{Fields: []*pb.Field{{Id: 1, Name: "x", Type: cell.Type}}})
	if err != nil {
		t.Fatal(err)
	}
	b, err := model.FreezeBatch(t.Context(), &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "x", Type: cell.Type}}},
		Rows: []*pb.Row{{Values: []*pb.Scalar{cell}}}})
	if err != nil {
		t.Fatal(err)
	}
	return s, b
}

// TestReverseDecimalPromotion checks that a change in precision alone never justifies rounding or rescaling.
func TestReverseDecimalPromotion(t *testing.T) {
	t.Parallel()
	cell := func(p, s uint32, unscaled string) *pb.Scalar {
		return &pb.Scalar{Type: &pb.DataType{Kind: &pb.DataType_Decimal{Decimal: &pb.DecimalType{Precision: p, Scale: s}}},
			Value: &pb.Scalar_Decimal{Decimal: unscaled}}
	}
	old, before := promotionImage(t, cell(9, 4, "-999999999"))
	tests := []struct {
		name    string
		cell    *pb.Scalar
		wantErr bool
	}{
		{"Success: minimum source value at higher precision", cell(38, 4, "-999999999"), false},
		{"Error: same unscaled integer at a different scale", cell(38, 5, "-999999999"), true},
		{"Error: changed least significant digit", cell(38, 4, "-999999998"), true},
		{"Error: greater precision needed for child value", cell(38, 4, "-1000000000"), true},
	}
	for _, test := range tests {
		next, after := promotionImage(t, test.cell)
		if err := reverseSchemaRows(t.Context(), old, next, before, after); (err != nil) != test.wantErr {
			t.Errorf("%s: %v", test.name, err)
		}
	}
}

// TestReorderedBindings checks two distinct permutations and independently rejects a bad intermediate order
// even when the final schema and projected rows agree. A changed value must not pass with matching field IDs.
func TestReorderedBindings(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT32}}
	image := func(ids []int32, values []int64) (model.Schema, model.Batch) {
		t.Helper()
		names := []string{"a", "b", "c"}
		schema := &pb.Schema{}
		row := &pb.Row{}
		batch := &pb.Batch{Schema: &pb.ResultSchema{}, Rows: []*pb.Row{row}}
		for i, id := range ids {
			name := names[id-1]
			schema.Fields = append(schema.Fields, &pb.Field{Id: id, Name: name, Type: typ})
			batch.Schema.Columns = append(batch.Schema.Columns, &pb.ResultColumn{Label: name, Type: typ})
			row.Values = append(row.Values, &pb.Scalar{Type: typ, Value: &pb.Scalar_Integer{Integer: values[i]}})
		}
		s, err := model.FreezeSchema(ctx, schema)
		if err != nil {
			t.Fatal(err)
		}
		b, err := model.FreezeBatch(ctx, batch)
		if err != nil {
			t.Fatal(err)
		}
		return s, b
	}
	reorder := func(ids []int32) *pb.SchemaChange {
		return &pb.SchemaChange{Change: &pb.SchemaChange_Reorder{Reorder: &pb.ReorderColumns{FieldIds: ids}}}
	}
	old, before := image([]int32{1, 2, 3}, []int64{10, 20, 30})
	last := []int32{2, 3, 1}
	tests := []struct {
		name    string
		first   []int32
		values  []int64
		wantErr bool
	}{
		{"Success: values follow the last complete order", []int32{3, 1, 2}, []int64{20, 30, 10}, false},
		{"Error: duplicate intermediate ID", []int32{3, 1, 1}, []int64{20, 30, 10}, true},
		{"Error: unknown intermediate ID", []int32{3, 1, 4}, []int64{20, 30, 10}, true},
		{"Error: second reorder does not move a field", last, []int64{20, 30, 10}, true},
		{"Error: child values still follow first order", []int32{3, 1, 2}, []int64{30, 10, 20}, true},
	}
	for _, test := range tests {
		next, after := image(last, test.values)
		changes := []*pb.SchemaChange{reorder(test.first), reorder(last)}
		if err := checkReorderedRows(ctx, changes, old, next, before, after); (err != nil) != test.wantErr {
			t.Errorf("%s: %v", test.name, err)
		}
	}
}

// TestReverseFloatPromotion checks the lossless reverse comparison, including changes hidden by rounding or by
// numeric equality of the two zero encodings. Native compute supports only finite non-NULL values on this path.
func TestReverseFloatPromotion(t *testing.T) {
	t.Parallel()
	f32 := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT32}}
	f64 := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64}}
	for _, test := range []struct {
		name    string
		narrow  uint32
		wide    float64
		wantErr bool
	}{
		{"Success: negative zero", 1 << 31, math.Copysign(0, -1), false},
		{"Error: positive zero substituted for negative zero", 1 << 31, 0, true},
		{"Error: value rounds back to the original but is not its widening", math.Float32bits(1), math.Nextafter(1, 2), true},
		{"Error: infinity cannot pass finite materialization", math.Float32bits(float32(math.Inf(1))), math.Inf(1), true},
	} {
		old, before := promotionImage(t, &pb.Scalar{Type: f32, Value: &pb.Scalar_Float32Bits{Float32Bits: test.narrow}})
		next, after := promotionImage(t, &pb.Scalar{Type: f64, Value: &pb.Scalar_Float64Bits{Float64Bits: math.Float64bits(test.wide)}})
		if err := reverseSchemaRows(t.Context(), old, next, before, after); (err != nil) != test.wantErr {
			t.Fatalf("%s: %v", test.name, err)
		}
	}
}

// TestReverseSchemaRows refuses to discard new non-NULL data, narrow out of range, substitute a field ID,
// or lose multiplicities when comparing decoded rows. DROP must project away only the requested ID.
// A different row order alone is not a loss.
func TestReverseSchemaRows(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	i32 := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT32}}
	i64 := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	rows := func(s *pb.Schema, values []int64, nonNull bool) (model.Schema, model.Batch) {
		t.Helper()
		wire := &pb.Batch{Schema: &pb.ResultSchema{}}
		for _, f := range s.Fields {
			wire.Schema.Columns = append(wire.Schema.Columns, &pb.ResultColumn{Label: f.Name, Type: f.Type})
		}
		for _, v := range values {
			row := &pb.Row{Values: []*pb.Scalar{{Type: s.Fields[0].Type, Value: &pb.Scalar_Integer{Integer: v}}}}
			if len(s.Fields) == 2 {
				c := &pb.Scalar{Type: i32, Value: &pb.Scalar_Null{Null: &pb.Null{}}}
				if nonNull {
					c.Value = &pb.Scalar_Integer{Integer: 0}
				}
				row.Values = append(row.Values, c)
			}
			wire.Rows = append(wire.Rows, row)
		}
		sc, err := model.FreezeSchema(ctx, s)
		if err != nil {
			t.Fatal(err)
		}
		batch, err := model.FreezeBatch(ctx, wire)
		if err != nil {
			t.Fatal(err)
		}
		return sc, batch
	}
	base := &pb.Schema{Fields: []*pb.Field{{Id: 7, Name: "old", Type: i32}}}
	old, before := rows(base, []int64{0, 0, 1}, false)
	for _, test := range []struct {
		name    string
		change  string
		values  []int64
		wantErr bool
	}{
		{"Success: widened rows retain multiplicities in different order", "widen", []int64{1, 0, 0}, false},
		{"Error: equal count but different multiplicities", "widen", []int64{1, 1, 0}, true},
		{"Error: integer cannot narrow back to signed int32", "widen", []int64{0, 0, math.MaxInt32 + 1}, true},
		{"Error: zero is not NULL in the new field", "add", []int64{0, 0, 1}, true},
		{"Error: same name and values under a replacement ID", "replace", []int64{0, 0, 1}, true},
	} {
		s := base.CloneVT()
		switch test.change {
		case "widen":
			s.Fields[0].Type = i64
		case "add":
			s.Fields = append(s.Fields, &pb.Field{Id: 8, Name: "new", Type: i32})
		case "replace":
			s.Fields[0].Id = 8
		}
		next, after := rows(s, test.values, test.change == "add")
		if err := reverseSchemaRows(ctx, old, next, before, after); (err != nil) != test.wantErr {
			t.Errorf("%s: %v", test.name, err)
		}
	}
	two := base.CloneVT()
	two.Fields = append(two.Fields, &pb.Field{Id: 8, Name: "removed", Type: i32})
	withField, withRows := rows(two, []int64{0, 0, 1}, true)
	for _, test := range []struct {
		name    string
		id      int32
		values  []int64
		wantErr bool
	}{
		{"Success: only the requested non-NULL field is removed", 8, []int64{1, 0, 0}, false},
		{"Error: a different ID was removed", 7, []int64{1, 0, 0}, true},
		{"Error: projected counts agree but row multiplicities changed", 8, []int64{1, 1, 0}, true},
	} {
		next, after := rows(base, test.values, false)
		if err := checkDroppedRows(ctx, test.id, withField, next, withRows, after); (err != nil) != test.wantErr {
			t.Errorf("%s: %v", test.name, err)
		}
	}
}
