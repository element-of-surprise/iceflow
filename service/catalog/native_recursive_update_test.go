//go:build iceflow_duckdb_interop && iceflow_iceberg_interop

package catalog_test

import (
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/integrity"
	"github.com/element-of-surprise/iceflow/service/model"
)

// TestProtectedRecursiveUpdate follows a change from row one's id to row two's next key, from there back
// to the seed and on to a third field on both original rows. Revisiting the seed consumes no extra change.
func TestProtectedRecursiveUpdate(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, profile           string
		depth, work, components int
		retain, null            bool
		wantErr                 errors.Type
	}{
		{"Success: grounded cycle and second-hop references at exact limits", "recursive", 2, 4, 6, false, false, 0},
		{"Success: SQL NULL follows original edges even though final keys no longer match", "recursive", 2, 4, 6, false, true, 0},
		{"Error: second hop unavailable", "recursive", 1, 4, 6, false, false, errors.TypeResourceExhausted},
		{"Error: fourth cell unavailable", "recursive", 2, 3, 6, false, false, errors.TypeResourceExhausted},
		{"Error: component charge includes unchanged original matches", "recursive", 2, 4, 5, false, false, errors.TypeResourceExhausted},
		{"Error: explicitly retained field conflicts on second hop", "recursive", 2, 4, 6, true, false, errors.TypeCascadeConflict},
		{"Error: same-wave explicit conflict precedes exhausted capacity", "recursive", 2, 2, 6, true, false, errors.TypeCascadeConflict},
		{"Error: second-hop NULL in required column precedes exhausted capacity", "recursive-required", 2, 2, 6, false, true, errors.TypeInvalidArgument},
		{"Error: non-CASCADE self rule", "self-no-action", 2, 4, 6, false, false, errors.TypeUnsupportedOperation},
		{"Error: cross-table rule", "scalar", 2, 4, 6, false, false, errors.TypeUnsupportedOperation},
		{"Error: no incident rule", "no-links", 2, 4, 6, false, false, errors.TypeUnsupportedOperation},
		{"Error: wrong child", "wrong-child", 2, 4, 6, false, false, errors.TypeInvalidArgument},
	}
	for _, test := range tests {
		profile := test.profile
		if profile == "wrong-child" {
			profile = "recursive"
		}
		ctx, args, w := cascadeFixture(t, profile)
		u := w.Operations[0].GetUpdate()
		field := &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 1}}}}
		u.Predicate = &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_EQUAL, Arguments: []*pb.Expression{field, cascadeLiteral(1)}}}}
		value := cascadeLiteral(4)
		if test.null {
			value.GetLiteral().Value = &pb.Scalar_Null{Null: &pb.Null{}}
		}
		u.Assignments = []*pb.Assignment{{FieldId: 1, Value: value}}
		if test.retain {
			u.Assignments = append(u.Assignments, &pb.Assignment{FieldId: 2, Value: cascadeLiteral(1)})
		}
		principal, err := auth.Principal(ctx)
		if err != nil {
			t.Fatal(err)
		}
		args.Source.Request, err = model.FreezeRequest(ctx, principal, w)
		if err != nil {
			t.Fatal(err)
		}
		args.Edges, args.Inventory.Definitions = 6, 5
		if test.profile != "wrong-child" {
			args.Child = model.NewTableName(u.Table.Namespace, u.Table.Name)
		}
		got, err := integrity.PreviewRecursiveSelfUpdate(ctx, integrity.RecursiveCascadeArgs{Step: args, Depth: test.depth, Changes: test.work, Components: test.components})
		if test.wantErr != 0 {
			if got != nil || fakeTypeOf(err) != test.wantErr {
				t.Fatalf("%s: wrong refusal or partial image: %v", test.name, err)
			}
			continue
		}
		if err != nil || got == nil || got.After.NumRows() != 2 {
			t.Fatalf("%s: incomplete result: %v", test.name, err)
		}
		_, d, m := got.Parent.Rows()
		after, direct := got.After.Wire(), d.Wire()
		for i, r := range got.Before.Wire().Rows {
			first := r.Values[0].GetInteger() == 1
			want := r.CloneVT()
			if first {
				want.Values[0].Value = value.GetLiteral().Value
			}
			if m.Get(i) != first || !want.EqualVT(direct.Rows[i]) {
				t.Fatal("cascade mutated direct observation")
			}
			want.Values[1].Value = value.GetLiteral().Value
			if !first {
				want.Values[2].Value = value.GetLiteral().Value
			}
			if !got.Changed.Get(i) || !want.EqualVT(after.Rows[i]) {
				t.Fatalf("%s: incorrect final row %d", test.name, i)
			}
		}
	}
}
