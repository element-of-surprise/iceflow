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

// TestProtectedSiblingCascade checks two FKs whose assignments overlap on the child but follow different
// original parent rows. An unchanged component of a changed composite key still assigns its original value.
func TestProtectedSiblingCascade(t *testing.T) {
	t.Parallel()
	column := func(id int32) *pb.Expression {
		return &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: id}}}}
	}
	tests := []struct {
		name, profile string
		id, next      bool
		limit         int
		wantErr       errors.Type
	}{
		{"Success: both keys swap and agree on overlapping assignments", "siblings", true, true, 4, 0},
		{"Success: unchanged scalar key makes no competing assignment", "siblings", false, true, 4, 0},
		{"Error: unchanged component of fired sibling conflicts with swap", "siblings", true, false, 4, errors.TypeCascadeConflict},
		{"Error: last rule cannot reuse first rule's edge budget", "siblings", true, true, 3, errors.TypeResourceExhausted},
		{"Error: single remaining match exceeds exhausted shared budget", "one-sibling", true, true, 2, errors.TypeResourceExhausted},
		{"Error: child assigned a key absent from the unchanged parent PK", "siblings", false, false, 4, errors.TypeConstraintViolation},
	}
	for _, test := range tests {
		ctx, args, w := cascadeFixture(t, test.profile)
		u := w.Operations[0].GetUpdate()
		if test.id {
			u.Assignments = []*pb.Assignment{{FieldId: 1, Value: column(3)}}
		}
		if test.next {
			u.Assignments = append(u.Assignments, &pb.Assignment{FieldId: 3, Value: column(1)})
		}
		if !test.id && !test.next {
			u.Predicate = &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_EQUAL, Arguments: []*pb.Expression{column(1), cascadeLiteral(1)}}}}
			u.Assignments = []*pb.Assignment{{FieldId: 3, Value: cascadeLiteral(4)}}
		}
		principal, err := auth.Principal(ctx)
		if err != nil {
			t.Fatal(err)
		}
		args.Source.Request, err = model.FreezeRequest(ctx, principal, w)
		if err != nil {
			t.Fatal(err)
		}
		args.Edges = test.limit
		got, err := integrity.PreviewCheckedCascadeStep(ctx, args)
		if test.wantErr != 0 {
			if got != nil || fakeTypeOf(err) != test.wantErr ||
				test.wantErr == errors.TypeConstraintViolation && errors.Details(err).GetConstraintId() != "00000000-0000-4000-8000-000000000058" {
				t.Fatalf("%s: wrong refusal or partial result: %v", test.name, err)
			}
			continue
		}
		if err != nil || got == nil || got.After.NumRows() != 2 {
			t.Fatalf("%s: incomplete result: %v", test.name, err)
		}
		after := got.After.Wire()
		for i, r := range got.Before.Wire().Rows {
			want := r.CloneVT()
			want.Values[0] = r.Values[2]
			if test.id {
				want.Values[2] = r.Values[0]
			}
			if !got.Changed.Get(i) || !want.EqualVT(after.Rows[i]) {
				t.Fatalf("%s: wrong merged assignment at position %d", test.name, i)
			}
		}
	}
}
