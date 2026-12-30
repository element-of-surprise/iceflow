package duckdb_test

import (
	"fmt"
	"slices"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/integrity"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
)

// TestMaterializedCascadeRules joins several real edge scans over one staged image before expanding any root.
// Reaching the grandchild needs a path that alternates rules. A shared edge costs work twice but selects one row.
func TestMaterializedCascadeRules(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := openMemory(t)
	c, err := compile.New(ctx, compile.Limits{Nodes: 3, Depth: 2})
	if err != nil {
		t.Fatal(err)
	}
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	table := model.Table{ID: model.TableID{1}, Metadata: model.ObjectRef{Location: "fixture"}}
	schema := &pb.Schema{}
	wire := &pb.Batch{Schema: &pb.ResultSchema{}}
	keyID := "00000000-0000-4000-8000-000000000001"
	var keys []model.ConstraintKey
	for i, label := range []string{"id", "a", "b", "absent", "single"} {
		field := int32(i + 1)
		schema.Fields = append(schema.Fields, &pb.Field{Id: field, Name: label, Type: typ})
		wire.Schema.Columns = append(wire.Schema.Columns, &pb.ResultColumn{Label: label, Type: typ})
		r := &pb.Constraint{Id: fmt.Sprintf("00000000-0000-4000-8000-%012d", field), Name: label}
		if i == 0 {
			r.Definition = &pb.Constraint_Unique{Unique: &pb.KeyConstraint{FieldIds: []int32{1}}}
		} else {
			r.Definition = &pb.Constraint_ForeignKey{ForeignKey: &pb.ForeignKeyConstraint{ChildFieldIds: []int32{field}, ParentTableUuid: table.ID.String(), ParentConstraintId: keyID,
				OnDelete: pb.ReferenceAction_REFERENCE_ACTION_CASCADE, OnUpdate: pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION}}
			keys = append(keys, model.NewConstraintKey(table.ID, r.Id))
		}
		frozen, err := model.FreezeConstraint(ctx, r)
		if err != nil {
			t.Fatal(err)
		}
		table.Constraints = append(table.Constraints, frozen)
	}
	table.Schema, err = model.FreezeSchema(ctx, schema)
	if err != nil {
		t.Fatal(err)
	}
	for _, values := range [][5]int64{{0, -1, -1, -1, -1}, {1, 0, -1, -1, -1}, {2, -1, 1, -1, -1}, {3, 3, 3, -1, 3}, {4, 0, 0, -1, -1}} {
		row := &pb.Row{}
		for _, v := range values {
			s := &pb.Scalar{Type: typ, Value: &pb.Scalar_Integer{Integer: v}}
			if v < 0 {
				s.Value = &pb.Scalar_Null{Null: &pb.Null{}}
			}
			row.Values = append(row.Values, s)
		}
		wire.Rows = append(wire.Rows, row)
	}
	before, err := model.FreezeBatch(ctx, wire)
	if err != nil {
		t.Fatal(err)
	}
	a, b, empty, single := keys[0], keys[1], keys[2], keys[3]
	whole := []bool{true, true, true, false, true}
	const full = pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED
	tests := []struct {
		name        string
		rules       []model.ConstraintKey
		edges, work int
		want        []bool
		kind        pb.ErrorKind
	}{
		{"Success: forward rule alone", []model.ConstraintKey{a}, 3, 3, []bool{true, true, false, false, true}, 0},
		{"Success: other rule alone", []model.ConstraintKey{b}, 3, 2, []bool{true, false, false, false, true}, 0},
		{"Success: alternating-rule path and empty last scan", []model.ConstraintKey{a, b, empty}, 6, 5, whole, 0},
		{"Success: reversed scan order same mask", []model.ConstraintKey{b, a, empty}, 6, 5, whole, 0},
		{"Success: final unreachable one-pair rule at exact aggregate bound", []model.ConstraintKey{a, b, empty, single}, 7, 5, whole, 0},
		{"Error: one unreachable pair after exhausted budget", []model.ConstraintKey{a, b, empty, single}, 6, 5, nil, full},
		{"Error: overlap counts per rule not distinct pair", []model.ConstraintKey{single, a, b}, 6, 5, nil, full},
		{"Error: later nonempty rule gets no extra grant", []model.ConstraintKey{a, b}, 3, 5, nil, full},
		{"Error: overlapping reachable edge charges work twice", []model.ConstraintKey{a, b}, 6, 4, nil, full},
		{"Error: unfound last rule still checked after budget spent", []model.ConstraintKey{a, b, model.NewConstraintKey(table.ID, "missing")}, 6, 5, nil, pb.ErrorKind_ERROR_KIND_INVALID_CONSTRAINT},
		{"Error: repeated rule is not duplicate work", []model.ConstraintKey{a, b, a}, 6, 5, nil, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: additional list duplicates a non-primary rule", []model.ConstraintKey{a, b, b}, 6, 5, nil, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
	}
	for _, test := range tests {
		input := integrity.SelfCascadeInput{Database: db, Compiler: c, Table: table.Immutable(), Before: before, Direct: []bool{true, false, false, false, false}, Key: test.rules[0], Additional: test.rules[1:], Edges: test.edges, Rows: 4, Work: test.work, Depth: 2}
		got, err := integrity.SelfCascadeDeletes(ctx, input)
		if test.kind == 0 && (err != nil || !slices.Equal(got, test.want)) || test.kind != 0 && (got != nil || errors.Details(err).GetKind() != test.kind) {
			t.Errorf("%s: selected %v want %v: %v", test.name, got, test.want, err)
		}
	}
}
