package index

import (
	"bytes"
	"strconv"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/model"
)

// encode uses fresh scratch so fixture comparisons may retain the encoded row independently of later calls.
func (p *keyProjection) encode(ctx context.Context, row *pb.Row) ([]byte, bool, error) {
	var scratch rowScratch
	return scratch.encode(ctx, p, row)
}

// TestIndexFixedKeySchemaAllocations runs serially because AllocsPerRun measures process-wide allocations.
// Selecting the final column must not require a separate copy or allocation for every preceding non-key field.
func TestIndexFixedKeySchemaAllocations(t *testing.T) {
	ctx := t.Context()
	i32 := keyType(pb.PrimitiveType_PRIMITIVE_TYPE_INT32)
	measure := func(width int) float64 {
		wire := &pb.Schema{}
		for i := range width {
			wire.Fields = append(wire.Fields, &pb.Field{Id: int32(i + 1), Name: "n" + strconv.Itoa(i), Type: i32})
		}
		table, err := model.FreezeSchema(ctx, wire)
		if err != nil {
			t.Fatal(err)
		}
		target := &storage.KeySchema{Fields: []*storage.KeyField{{FieldId: int32(width), Type: i32}}, SemanticsVersion: 1,
			Collation: storage.KeyCollation_KEY_COLLATION_BINARY, NullPolicy: storage.KeyNullPolicy_KEY_NULL_POLICY_OMIT}
		return testing.AllocsPerRun(5, func() {
			p, err := bindIndexKey(ctx, table, target, 6)
			if err != nil || len(p.positions) != 1 || p.positions[0] != width-1 {
				t.Fatalf("width %d: unexpected projection %v, %v", width, p, err)
			}
		})
	}
	narrow, wide := measure(1), measure(129)
	if wide > narrow+8 {
		t.Errorf("one selected field: %.0f allocations alone, %.0f with 128 unrelated fields", narrow, wide)
	}
}

// TestIndexFixedKeyBinding checks ID-based rebinding across physical reorder and rename, but not promotion,
// changed requiredness, or ID reuse under the old name. No row or index lookup is needed to detect drift.
func TestIndexFixedKeyBinding(t *testing.T) {
	t.Parallel()
	i32 := keyType(pb.PrimitiveType_PRIMITIVE_TYPE_INT32)
	i64 := keyType(pb.PrimitiveType_PRIMITIVE_TYPE_INT64)
	target := &storage.KeySchema{Fields: []*storage.KeyField{{FieldId: 5, Type: i32}}, SemanticsVersion: 1,
		Collation: storage.KeyCollation_KEY_COLLATION_BINARY, NullPolicy: storage.KeyNullPolicy_KEY_NULL_POLICY_OMIT}
	tests := []struct {
		name    string
		id      int32
		label   string
		typ     *pb.DataType
		req     bool
		wantErr bool
	}{
		{"Success: renamed key in the second physical column", 5, "renamed", i32, false, false},
		{"Error: same name and ID but promoted", 5, "original", i64, false, true},
		{"Error: same type and ID but required", 5, "original", i32, true, true},
		{"Error: new ID using original name", 7, "original", i32, false, true},
	}
	for _, test := range tests {
		table, err := model.FreezeSchema(t.Context(), &pb.Schema{Fields: []*pb.Field{
			{Id: 2, Type: i32, Name: "other"}, {Id: test.id, Name: test.label, Type: test.typ, Required: test.req},
		}})
		if err != nil {
			t.Fatal(err)
		}
		binding := target.CloneVT()
		p, err := bindIndexKey(t.Context(), table, binding, 6)
		if (err != nil) != test.wantErr || (p == nil) != test.wantErr {
			t.Fatalf("%s: binding %v, %v", test.name, p, err)
		}
		if err != nil {
			continue
		}
		binding.Fields[0].Type = i64
		cell := func(n int64) *pb.Scalar { return &pb.Scalar{Type: i32, Value: &pb.Scalar_Integer{Integer: n}} }
		key, present, err := p.encode(t.Context(), &pb.Row{Values: []*pb.Scalar{cell(8), cell(3)}})
		if err != nil || !present || !bytes.Equal(key, []byte{1, 2, 0, 0, 0, 3}) {
			t.Fatalf("%s: wrong bound column or borrowed schema: %x %v", test.name, key, err)
		}
		if key, present, err := p.encode(t.Context(), &pb.Row{Values: []*pb.Scalar{cell(3)}}); err == nil || present || key != nil {
			t.Fatal("short row accepted under a two-column binding")
		}
	}
}
