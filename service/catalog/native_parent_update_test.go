//go:build iceflow_duckdb_interop && iceflow_iceberg_interop

package catalog_test

import (
	"testing"
	"time"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/integrity"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
)

// TestProtectedParentUpdate checks old-to-new parent identity against unchanged duplicate and NULL child references.
func TestProtectedParentUpdate(t *testing.T) {
	t.Parallel()
	e := newGGEnv(t, ggOptions{epoch: time.Now().UTC()})
	_, base := writeNamedFlatRoots(t, e, flatWriter{binding: e.tables.Items, dir: t.TempDir(), profile: "self-update"})
	_, peer := writeNamedFlatRoots(t, e, flatWriter{binding: e.tables.OrdersV2, dir: t.TempDir(), profile: "right"})
	pin := e.cursor(2, base.TableID, peer.TableID)
	ctx := auth.WithPrincipal(t.Context(), pin.Principal)
	parent, child := ggTable(e, base), ggTable(e, peer)
	grants := []*pb.Grant{{Principal: testPBPrincipal(pin.Principal), Permission: pb.TablePermission_TABLE_PERMISSION_READ}}
	parent.Acl, child.Acl = grants, grants
	pk := ckPK("00000000-0000-4000-8000-000000000057", "row_pk", 1)
	unique := ckUnique("00000000-0000-4000-8000-000000000056", "next_key", true, 3)
	unique.InitiallyDeferred = true
	fk := ckFK("00000000-0000-4000-8000-000000000058", "parent_fk", base.TableID, pk.Id, pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION)
	fk.Deferrable, fk.InitiallyDeferred = true, true
	parent.Constraints, child.Constraints = []*pb.Constraint{unique, pk}, []*pb.Constraint{fk}
	e.access.use(ckAccess(t, e.access))
	native := nativePreviewArgs(t, e, pin, crClient)
	compiler, err := compile.New(ctx, compile.Limits{Nodes: 64, Depth: 12})
	if err != nil {
		t.Fatal(err)
	}
	cmd := rtQuery(t, pin.Principal, pin.Deadline).Command()
	w := cmd.Request().Wire()
	name := &pb.TableIdentifier{Namespace: base.Namespace, Name: base.Table}
	col := func(id int32) *pb.Expression {
		return &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: id}}}}
	}
	lit := func(n int64) *pb.Expression {
		s := &pb.Scalar{Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}, Value: &pb.Scalar_Integer{Integer: n}}
		return &pb.Expression{Node: &pb.Expression_Literal{Literal: s}}
	}
	u := &pb.Update{Table: name}
	w.ReadSet, w.Results = nil, nil
	w.WriteSet, w.Operations = []*pb.TableIdentifier{name}, []*pb.Operation{{Operation: &pb.Operation_Update{Update: u}}}
	const no = pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION
	const restrict = pb.ReferenceAction_REFERENCE_ACTION_RESTRICT
	const violation = errors.TypeConstraintViolation
	tests := []struct {
		name    string
		action  pb.ReferenceAction
		where   int64
		value   *pb.Expression
		double  bool
		wantErr errors.Type
		wantID  string
	}{
		{"Success: both old key values still exist after swap", no, 0, col(3), false, 0, ""},
		{"Error: referenced row changed identity despite key-set equality", restrict, 0, col(3), false, violation, fk.Id},
		{"Success: change only the unreferenced parent", restrict, 1, lit(3), false, 0, ""},
		{"Success: no selected parent", restrict, 9, lit(3), false, 0, ""},
		{"Error: final parent image no longer contains two", no, 2, lit(3), false, violation, fk.Id},
		{"Error: child immediate existence precedes parent deferred uniqueness", no, 2, lit(3), true, violation, fk.Id},
		{"Error: immediate duplicate primary key precedes immediate child existence", no, 2, lit(1), true, violation, pk.Id},
		{"Error: immediate duplicate primary key precedes RESTRICT", restrict, 2, lit(1), false, violation, pk.Id},
		{"Error: immediate duplicate primary key with surviving references", no, 1, lit(2), false, violation, pk.Id},
		{"Error: refuse incoming CASCADE without matching rows", pb.ReferenceAction_REFERENCE_ACTION_CASCADE, 9, lit(3), false, errors.TypeUnsupportedOperation, ""},
	}
	for _, test := range tests {
		p := attachTableResolver(t, e)
		fk.GetForeignKey().OnUpdate = test.action
		fk.InitiallyDeferred = !test.double
		head := e.publish(e.fb.clock.Now(), parent, child)
		e.fb.seed(head.Rel, head.Raw)
		pin.Snapshot = modelID(t, model.ParseSnapshotID, e.ids[len(e.ids)-1])
		root := ptProtect(t, p, pin, 64, 1)
		view, err := p.s.Current(ctx)
		if err != nil {
			t.Fatal(err)
		}
		u.Predicate = nil
		if test.where != 0 {
			u.Predicate = &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_EQUAL, Arguments: []*pb.Expression{col(1), lit(test.where)}}}}
		}
		u.Assignments = []*pb.Assignment{{FieldId: 1, Value: test.value}}
		if test.double {
			u.Assignments = append(u.Assignments, &pb.Assignment{FieldId: 3, Value: lit(2)})
		}
		req, err := model.FreezeRequest(ctx, pin.Principal, w)
		if err != nil {
			t.Fatal(err)
		}
		ref := view.Pointer.Snapshot
		a := integrity.UpdatePreviewArgs{Store: p.s, Tables: native.Tables, Compiler: compiler, Database: native.Database, Request: req,
			Snapshot: pin.Snapshot, Record: model.NewObjectKey(ref.Location, ref.Digest), Credential: pin.Credential,
			Deadline: pin.Deadline, CloseTimeout: time.Second}
		got, err := integrity.PreviewParentUpdate(ctx, a, model.NewTableName(peer.Namespace, peer.Table), integrity.UpdateRuleLimits{Tables: 2, Definitions: 3})
		if closeErr := root.Close(ctx); closeErr != nil {
			t.Fatal(closeErr)
		}
		if (got == nil) != (test.wantErr != 0) || (err != nil) != (test.wantErr != 0) || err != nil && fakeTypeOf(err) != test.wantErr ||
			test.wantErr == violation && errors.Details(err).GetConstraintId() != test.wantID {
			t.Fatalf("%s: wrong UPDATE observation or stored rule verdict: %v", test.name, err)
		}
		if got != nil {
			b, out, mask := got.Rows()
			if b.NumRows() != 2 || out.NumRows() != 2 || mask.Len() != 2 {
				t.Fatal("returned child rows or incomplete parent observation")
			}
			after := out.Wire()
			for i, r := range b.Wire().Rows {
				n := r.Values[0].GetInteger()
				selected := test.where == 0 || test.where == n
				want := n
				if test.where == 0 {
					want = 3 - n
				} else if selected {
					want = 3
				}
				if mask.Get(i) != selected || after.Rows[i].Values[0].GetInteger() != want {
					t.Fatalf("%s: incorrect parent pairing", test.name)
				}
			}
		}
	}
}
