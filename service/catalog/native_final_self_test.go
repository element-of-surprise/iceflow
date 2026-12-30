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

// TestProtectedFinalSelfUpdate distinguishes a complete cascading repair from a physically representable
// but semantically invalid PK or an explicit orphan rejected by the initially deferred self FK.
func TestProtectedFinalSelfUpdate(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, profile string
		field         int32
		null          bool
		wantID        string
	}{
		{"Success: original references all follow the changed key through two hops", "recursive", 1, false, ""},
		{"Error: physically nullable final PK still violates its stored rule", "recursive", 1, true, "00000000-0000-4000-8000-000000000057"},
		{"Error: unchanged parent keys cannot discharge an explicitly orphaned child", "self-step", 2, false, "00000000-0000-4000-8000-000000000058"},
	}
	for _, test := range tests {
		ctx, args, w := cascadeFixture(t, test.profile)
		u := w.Operations[0].GetUpdate()
		field := &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 1}}}}
		u.Predicate = &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_EQUAL, Arguments: []*pb.Expression{field, cascadeLiteral(1)}}}}
		value := cascadeLiteral(4)
		if test.null {
			value.GetLiteral().Value = &pb.Scalar_Null{Null: &pb.Null{}}
		}
		u.Assignments = []*pb.Assignment{{FieldId: test.field, Value: value}}
		principal, err := auth.Principal(ctx)
		if err != nil {
			t.Fatal(err)
		}
		args.Source.Request, err = model.FreezeRequest(ctx, principal, w)
		if err != nil {
			t.Fatal(err)
		}
		args.Edges, args.Inventory.Definitions, args.Child = 6, 5, model.NewTableName(u.Table.Namespace, u.Table.Name)
		got, err := integrity.PreviewFinalSelfUpdate(ctx, integrity.RecursiveCascadeArgs{Step: args, Depth: 2, Changes: 4, Components: 6})
		if test.wantID != "" {
			if got != nil || fakeTypeOf(err) != errors.TypeConstraintViolation || errors.Details(err).GetConstraintId() != test.wantID {
				t.Fatalf("%s: wrong final rule or partial result: %v", test.name, err)
			}
		} else if err != nil || got == nil || got.After.NumRows() != 2 || !got.Changed.Get(0) || !got.Changed.Get(1) {
			t.Fatalf("%s: incomplete combined result: %v", test.name, err)
		}
	}
}
