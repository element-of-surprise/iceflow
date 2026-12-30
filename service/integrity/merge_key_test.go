package integrity_test

import (
	"slices"
	"strconv"
	"strings"
	"testing"
	"uuid"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/integrity"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/sizes"
)

// TestBindMergeKey checks explicit target identity, materialized schema bounds, ordered components,
// nullability and key immutability. Fields outside the key still count against both schema limits.
func TestBindMergeKey(t *testing.T) {
	t.Parallel()
	const id = "00000000-0000-4000-8000-000000000008"
	width := func(n int) func(*pb.Merge, *pb.Constraint, *pb.Schema) {
		return func(_ *pb.Merge, _ *pb.Constraint, s *pb.Schema) {
			for len(s.Fields) < n {
				i := len(s.Fields) + 10
				s.Fields = append(s.Fields, &pb.Field{Id: int32(i), Name: "nonkey" + strconv.Itoa(i), Type: s.Fields[0].Type})
			}
		}
	}
	tests := []struct {
		name    string
		edit    func(*pb.Merge, *pb.Constraint, *pb.Schema)
		wantErr bool
	}{
		{"Success: reversed composite key", nil, false},
		{"Success: two key fields within a full width target", width(64), false},
		{"Error: otherwise eligible key on a 65-field target", width(65), true},
		{"Error: narrow target with oversized declaration", func(_ *pb.Merge, _ *pb.Constraint, s *pb.Schema) {
			s.Fields[0].Documentation = strings.Repeat("x", 4*sizes.MiB)
		}, true},
		{"Success: composite key with DATE component", func(_ *pb.Merge, _ *pb.Constraint, s *pb.Schema) {
			s.Fields[1].Type = &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_DATE}}
		}, false},
		{"Success: primary key establishes non-null", func(_ *pb.Merge, c *pb.Constraint, s *pb.Schema) {
			c.Definition = &pb.Constraint_PrimaryKey{PrimaryKey: c.GetUnique()}
			s.Fields[1].Required = false
		}, false},
		{"Error: legacy request names no key", func(m *pb.Merge, _ *pb.Constraint, _ *pb.Schema) { m.TargetKey = nil }, true},
		{"Error: other table", func(m *pb.Merge, _ *pb.Constraint, _ *pb.Schema) { m.TargetKey.TableUuid = id }, true},
		{"Error: other name", func(m *pb.Merge, _ *pb.Constraint, _ *pb.Schema) { m.Table.Name = "other" }, true},
		{"Error: absent definition", func(m *pb.Merge, _ *pb.Constraint, _ *pb.Schema) { m.TargetKey.ConstraintId = m.TargetKey.TableUuid }, true},
		{"Error: deferrable key", func(_ *pb.Merge, c *pb.Constraint, _ *pb.Schema) { c.Deferrable = true }, true},
		{"Error: nullable unique component", func(_ *pb.Merge, _ *pb.Constraint, s *pb.Schema) { s.Fields[1].Required = false }, true},
		{"Error: update assigns second component", func(m *pb.Merge, _ *pb.Constraint, _ *pb.Schema) {
			m.When = []*pb.MergeWhen{{Match: pb.MatchKind_MATCH_KIND_MATCHED, Action: &pb.MergeWhen_Update{
				Update: &pb.MergeUpdate{Assignments: []*pb.Assignment{{FieldId: 2}}}}}}
		}, true},
	}
	for _, test := range tests {
		table := model.Table{ID: model.TableID{1}, Name: model.NewTableName("n", "t")}
		m := &pb.Merge{TargetKey: &pb.ConstraintReference{TableUuid: table.ID.String(), ConstraintId: id},
			Table: &pb.TableIdentifier{Namespace: "n", Name: "t"}}
		c := &pb.Constraint{Id: id, Name: "k", Definition: &pb.Constraint_Unique{Unique: &pb.KeyConstraint{FieldIds: []int32{9, 2}}}}
		typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT32}}
		s := &pb.Schema{Fields: []*pb.Field{{Id: 2, Name: "a", Type: typ, Required: true}, {Id: 9, Name: "b", Type: typ, Required: true}}}
		if test.edit != nil {
			test.edit(m, c, s)
		}
		rule, err := model.FreezeConstraint(t.Context(), c)
		if err != nil {
			t.Fatalf("%s: fixture constraint: %v", test.name, err)
		}
		table.Constraints = []model.Constraint{rule}
		table.Schema, err = model.FreezeSchema(t.Context(), s)
		if err != nil {
			t.Fatalf("%s: fixture schema: %v", test.name, err)
		}
		got, err := integrity.BindMergeKey(t.Context(), m, table.Immutable())
		if (err != nil) != test.wantErr || test.wantErr && got.Len() != 0 || !test.wantErr && !slices.Equal(got.Copy(), []int32{9, 2}) {
			t.Errorf("%s: binding %v, error %v", test.name, got.Copy(), err)
		}
	}
}

// TestBindMergeKeyAllocations is serial because AllocsPerRun measures process-wide allocations. Unrelated
// columns and definitions must not add wire copies, even when a separate nullability proof comes after them.
func TestBindMergeKeyAllocations(t *testing.T) {
	ctx := t.Context()
	tests := []struct {
		name              string
		primary, required bool
	}{
		{"Success: primary key proves its own components", true, false},
		{"Success: required unique component", false, true},
		{"Success: separate immediate not-null proves the unique component", false, false},
	}
	for _, test := range tests {
		table := model.Table{ID: model.TableID{1}, Name: model.NewTableName("n", "t")}
		typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT32}}
		s, err := model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{{Id: 1, Name: "id", Type: typ, Required: test.required}}})
		if err != nil {
			t.Fatal(err)
		}
		table.Schema = s
		key := &pb.KeyConstraint{FieldIds: []int32{1}}
		c := &pb.Constraint{Id: uuid.New().String(), Name: "selected", Definition: &pb.Constraint_Unique{Unique: key}}
		if test.primary {
			c.Definition = &pb.Constraint_PrimaryKey{PrimaryKey: key}
		}
		add := func(c *pb.Constraint) {
			t.Helper()
			r, err := model.FreezeConstraint(ctx, c)
			if err != nil {
				t.Fatal(err)
			}
			table.Constraints = append(table.Constraints, r)
		}
		add(c)
		if !test.primary && !test.required {
			add(&pb.Constraint{Id: uuid.New().String(), Name: "nn", Definition: &pb.Constraint_NotNull{NotNull: &pb.NotNullConstraint{FieldId: 1}}})
		}
		m := &pb.Merge{TargetKey: &pb.ConstraintReference{TableUuid: table.ID.String(), ConstraintId: c.Id},
			Table: &pb.TableIdentifier{Namespace: "n", Name: "t"}}
		measure := func() float64 {
			frozen := table.Immutable()
			return testing.AllocsPerRun(5, func() {
				ids, err := integrity.BindMergeKey(ctx, m, frozen)
				if err != nil || ids.Len() != 1 || ids.Get(0) != 1 {
					t.Fatal("merge key changed", err)
				}
			})
		}
		single := measure()
		wire := s.Wire()
		for i := range 63 {
			wire.Fields = append(wire.Fields, &pb.Field{Id: int32(i + 2), Name: "col" + strconv.Itoa(i), Type: typ})
		}
		table.Schema, err = model.FreezeSchema(ctx, wire)
		if err != nil {
			t.Fatal(err)
		}
		if wide := measure(); wide > single+8 {
			t.Errorf("%s: with 63 unrelated columns allocated %.0f times, without them %.0f", test.name, wide, single)
		}
		table.Schema = s
		for i := range 128 {
			add(&pb.Constraint{Id: uuid.New().String(), Name: "other" + strconv.Itoa(i), Definition: &pb.Constraint_Unique{Unique: key}})
		}
		slices.Reverse(table.Constraints)
		if many := measure(); many > single+8 {
			t.Errorf("%s: with 128 unrelated definitions allocated %.0f times, without them %.0f", test.name, many, single)
		}
	}
}
