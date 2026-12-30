package integrity

import (
	"slices"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/gostdlib/db/sqldb"
)

// TestSnapshotDeleteWithoutCascade verifies that a check-only reference requires its image and leaves an obligation
// without turning the table into a write target. With no cascade the traversal must not query the native database.
func TestSnapshotDeleteWithoutCascade(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	const restrict = pb.ReferenceAction_REFERENCE_ACTION_RESTRICT
	const invalid = pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT
	const full = pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED
	base := discoverySnapshot(t, 2, []discoveryEdge{{2, 1, restrict}})
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	schema, err := model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{{Id: 1, Name: "id", Type: typ}, {Id: 2, Name: "ref", Type: typ}}})
	if err != nil {
		t.Fatal(err)
	}
	s := &pb.Scalar{Type: typ, Value: &pb.Scalar_Integer{Integer: 7}}
	row := &pb.Row{Values: []*pb.Scalar{s, s}}
	b, err := model.FreezeBatch(ctx, &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "id", Type: typ}, {Label: "ref", Type: typ}}}, Rows: []*pb.Row{row, row}})
	if err != nil {
		t.Fatal(err)
	}
	target, other := model.TableID{1}, model.TableID{2}
	empty, err := model.FreezeBatch(ctx, &pb.Batch{Schema: b.Wire().Schema})
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name string
		kind pb.ErrorKind
	}{
		{"Success: check-only obligation returned, not executed", 0}, {"Error: wrong check-only table", invalid},
		{"Error: untyped empty relation", invalid}, {"Error: missing hydration", invalid},
		{"Error: no target marks", invalid}, {"Error: direct selection consumes work", full},
		{"Success: explicit empty target", 0}, {"Error: missing empty target marks", invalid},
		{"Error: extra relation", invalid}, {"Success: equivalent existing hydration", 0},
		{"Error: contradictory hydration on check-only table", invalid},
		{"Error: 64 cascades reach compiler", invalid}, {"Error: 65 cascades exceed rule bound", full},
	}
	for _, test := range tests {
		a := SnapshotDeleteInput{Snapshot: base.Immutable(), Target: target, Direct: []bool{false, true}, Compiler: new(compile.Compiler), Database: new(sqldb.DB),
			Relations: map[model.TableID]DeleteRelation{target: {schema, b}, other: {schema, b}}, Limits: DeleteSelectionLimits{2, 3, 2, 0, 4, 2, 1, 1, 0}}
		switch test.name {
		case "Error: wrong check-only table":
			delete(a.Relations, other)
			a.Relations[model.TableID{3}] = DeleteRelation{schema, b}
		case "Error: untyped empty relation":
			a.Relations[other] = DeleteRelation{Schema: schema}
		case "Error: missing hydration":
			a.Relations[other] = DeleteRelation{Before: b}
		case "Error: no target marks":
			a.Direct = nil
		case "Success: explicit empty target", "Error: missing empty target marks":
			a.Relations[target] = DeleteRelation{schema, empty}
			a.Direct = []bool{}
			if test.kind != 0 {
				a.Direct = nil
			}
		case "Error: extra relation":
			a.Relations[model.TableID{3}] = DeleteRelation{schema, b}
		case "Success: equivalent existing hydration", "Error: contradictory hydration on check-only table":
			s := a.Snapshot.Mutable()
			name := model.NewTableName("test", "2")
			tb := s.Tables[name]
			wire := schema.Wire()
			if test.kind != 0 {
				wire.Fields[1].Name = "old_ref"
			}
			before, err := model.FreezeSchema(ctx, wire)
			if err != nil {
				t.Fatal(err)
			}
			s.Tables[name] = tb.SetSchema(before)
			a.Snapshot = s.Immutable()
		case "Error: 64 cascades reach compiler", "Error: 65 cascades exceed rule bound":
			count := 64
			if test.kind == full {
				count++
			}
			s := discoverySnapshot(t, 1, slices.Repeat([]discoveryEdge{{1, 1, pb.ReferenceAction_REFERENCE_ACTION_CASCADE}}, count))
			a.Snapshot = s.Immutable()
			a.Limits.Definitions = 66
			delete(a.Relations, other)
		case "Error: direct selection consumes work":
			a.Direct[0] = true
		}
		got, err := SelectSnapshotDeletes(ctx, a)
		if test.kind != 0 {
			if got != nil || errors.Details(err).GetKind() != test.kind {
				t.Errorf("%s: partial selection or wrong refusal: %v %v", test.name, got, err)
			}
			continue
		}
		want := DeleteRule{model.NewConstraintKey(other, discoveryID(100)), target, restrict}
		if err != nil || len(got.Masks) != 2 || !slices.Equal(got.Masks[target], a.Direct) || !slices.Equal(got.Masks[other], []bool{false, false}) || !slices.Equal(got.Rules, []DeleteRule{want}) {
			t.Fatalf("%s: wrong inventory: %v %v", test.name, got, err)
		}
		if got.Masks[target] == nil {
			t.Fatal("missing explicit result mask")
		}
		if len(a.Direct) != 0 {
			got.Masks[target][1] = false
			if !a.Direct[1] {
				t.Fatal("returned mask aliases target selection")
			}
		}
	}
}
