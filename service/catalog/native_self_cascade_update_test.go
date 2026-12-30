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

// TestProtectedSelfCascade checks overlapping explicit and cascading assignments on the same row, cascading
// to an unmatched row, and structural refusal when the cascade itself could change a parent key.
func TestProtectedSelfCascade(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, profile string
		child, edges  int
		wantErr       errors.Type
	}{
		{"Success: both references follow the original first row", "self-step", 0, 2, 0},
		{"Success: explicit assignment agrees only on the directly matched row", "self-step", 4, 2, 0},
		{"Error: explicitly retaining the old child value conflicts", "self-step", 1, 2, errors.TypeCascadeConflict},
		{"Error: every original match counts even on an unmatched child", "self-step", 0, 1, errors.TypeResourceExhausted},
		{"Error: a cascade could rewrite its own parent key", "self-overlap", 0, 2, errors.TypeUnsupportedOperation},
		{"Error: a second self cascade could change the same row", "self-extra", 0, 2, errors.TypeUnsupportedOperation},
		{"Error: a NO ACTION self reference assigns nothing", "self-no-action", 0, 2, errors.TypeUnsupportedOperation},
		{"Error: named child differs from the direct target", "self-step", 0, 2, errors.TypeInvalidArgument},
	}
	for _, test := range tests {
		ctx, args, w := cascadeFixture(t, test.profile)
		u := w.Operations[0].GetUpdate()
		field := &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 1}}}}
		u.Predicate = &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_EQUAL, Arguments: []*pb.Expression{field, cascadeLiteral(1)}}}}
		u.Assignments = []*pb.Assignment{{FieldId: 1, Value: cascadeLiteral(4)}}
		if test.child != 0 {
			u.Assignments = append(u.Assignments, &pb.Assignment{FieldId: 2, Value: cascadeLiteral(int64(test.child))})
		}
		principal, err := auth.Principal(ctx)
		if err != nil {
			t.Fatal(err)
		}
		args.Source.Request, err = model.FreezeRequest(ctx, principal, w)
		if err != nil {
			t.Fatal(err)
		}
		args.Edges = test.edges
		if test.wantErr != errors.TypeInvalidArgument {
			args.Child = model.NewTableName(u.Table.Namespace, u.Table.Name)
		}
		got, err := integrity.PreviewSelfCascadeStep(ctx, args)
		if test.wantErr != 0 {
			if got != nil || fakeTypeOf(err) != test.wantErr {
				t.Fatalf("%s: wrong refusal or partial result: %v", test.name, err)
			}
			continue
		}
		if err != nil || got == nil || got.After.NumRows() != 2 {
			t.Fatalf("%s: incomplete result: %v", test.name, err)
		}
		_, direct, matched := got.Parent.Rows()
		d, after := direct.Wire(), got.After.Wire()
		for i, r := range got.Before.Wire().Rows {
			selected := r.Values[0].GetInteger() == 1
			want := r.CloneVT()
			if selected {
				want.Values[0].Value = &pb.Scalar_Integer{Integer: 4}
			}
			if selected && test.child != 0 {
				want.Values[1].Value = &pb.Scalar_Integer{Integer: 4}
			}
			if matched.Get(i) != selected || !want.EqualVT(d.Rows[i]) {
				t.Fatalf("%s: direct result changed by cascade", test.name)
			}
			want.Values[1].Value = &pb.Scalar_Integer{Integer: 4}
			if got.Changed.Get(i) != (!selected || test.child == 0) || !want.EqualVT(after.Rows[i]) {
				t.Fatalf("%s: incorrect combined result", test.name)
			}
		}
	}
}
