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

// TestProtectedChildUpdate distinguishes the selected parent's keys from the current head and the child's own keys.
func TestProtectedChildUpdate(t *testing.T) {
	t.Parallel()
	e := newGGEnv(t, ggOptions{epoch: time.Now().UTC()})
	_, child := writeNamedFlatRoots(t, e, flatWriter{binding: e.tables.Items, dir: t.TempDir(), profile: "self-update"})
	old, current := writeNamedFlatRoots(t, e, flatWriter{binding: e.tables.OrdersV2, dir: t.TempDir(), profile: "self-update"})
	pin := e.cursor(2, child.TableID, old.TableID)
	ctx := auth.WithPrincipal(t.Context(), pin.Principal)
	c, parent := ggTable(e, child), ggTable(e, old)
	grants := []*pb.Grant{{Principal: testPBPrincipal(pin.Principal), Permission: pb.TablePermission_TABLE_PERMISSION_READ}}
	c.Acl, parent.Acl = grants, grants
	pk := ckPK("00000000-0000-4000-8000-000000000057", "row_pk", 1)
	fk := ckFK("00000000-0000-4000-8000-000000000058", "parent_fk", old.TableID, pk.Id, pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION)
	fk.Deferrable, fk.InitiallyDeferred = true, true
	fk.GetForeignKey().ChildFieldIds, fk.GetForeignKey().OnUpdate = []int32{2}, pb.ReferenceAction_REFERENCE_ACTION_CASCADE
	parent.Constraints, c.Constraints = []*pb.Constraint{pk}, []*pb.Constraint{fk}
	head := e.publish(e.fb.clock.Now(), c, parent)
	e.fb.seed(head.Rel, head.Raw)
	pin.Snapshot = modelID(t, model.ParseSnapshotID, e.ids[len(e.ids)-1])
	e.access.use(ckAccess(t, e.access))
	p := attachTableResolver(t, e)
	root := ptProtect(t, p, pin, 64, 1)
	defer func() {
		if err := root.Close(ctx); err != nil {
			t.Error(err)
		}
	}()
	selected, err := p.s.Current(ctx)
	if err != nil {
		t.Fatal(err)
	}
	now := ggTable(e, current)
	now.Acl, now.Constraints = grants, parent.Constraints
	next := e.publish(e.fb.clock.Now(), c, now)
	e.fb.seed(next.Rel, next.Raw)
	native := nativePreviewArgs(t, e, pin, crClient)
	compiler, err := compile.New(ctx, compile.Limits{Nodes: 64, Depth: 12})
	if err != nil {
		t.Fatal(err)
	}
	cmd := rtQuery(t, pin.Principal, pin.Deadline).Command()
	w := cmd.Request().Wire()
	name := &pb.TableIdentifier{Namespace: child.Namespace, Name: child.Table}
	u := &pb.Update{Table: name}
	w.ReadSet, w.Results = nil, nil
	w.WriteSet, w.Operations = []*pb.TableIdentifier{name}, []*pb.Operation{{Operation: &pb.Operation_Update{Update: u}}}
	ref := selected.Pointer.Snapshot
	a := integrity.UpdatePreviewArgs{Store: p.s, Tables: native.Tables, Compiler: compiler, Database: native.Database,
		Snapshot: pin.Snapshot, Record: model.NewObjectKey(ref.Location, ref.Digest), Credential: pin.Credential,
		Deadline: pin.Deadline, CloseTimeout: time.Second}
	tests := []struct {
		name    string
		value   int64
		null    bool
		revoke  bool
		wantErr errors.Type
	}{
		{"Success: selected parent contains one", 1, false, false, 0},
		{"Success: MATCH SIMPLE clears both child keys", 0, true, false, 0},
		{"Error: two exists only on the newer parent and on the child", 2, false, false, errors.TypeConstraintViolation},
		{"Error: parent READ withdrawn before a repeated scan", 1, false, true, errors.TypeUnauthorized},
	}
	for _, test := range tests {
		if test.revoke {
			now.Acl = nil
			next := e.publish(e.fb.clock.Now(), c, now)
			e.fb.seed(next.Rel, next.Raw)
		}
		s := &pb.Scalar{Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}, Value: &pb.Scalar_Integer{Integer: test.value}}
		if test.null {
			s.Value = &pb.Scalar_Null{Null: &pb.Null{}}
		}
		u.Assignments = []*pb.Assignment{{FieldId: 2, Value: &pb.Expression{Node: &pb.Expression_Literal{Literal: s}}}}
		a.Request, err = model.FreezeRequest(ctx, pin.Principal, w)
		if err != nil {
			t.Fatal(err)
		}
		got, err := integrity.PreviewChildUpdate(ctx, a, model.NewTableName(old.Namespace, old.Table), integrity.UpdateRuleLimits{Tables: 2, Definitions: 2})
		if (got == nil) != (test.wantErr != 0) || (err != nil) != (test.wantErr != 0) || err != nil && fakeTypeOf(err) != test.wantErr ||
			test.wantErr == errors.TypeConstraintViolation && errors.Details(err).GetConstraintId() != fk.Id {
			t.Fatalf("%s: wrong protected parent observation: %v", test.name, err)
		}
		if got != nil {
			_, after, matched := got.Rows()
			if after.NumRows() != 2 || matched.Len() != 2 || !matched.Get(0) || !matched.Get(1) {
				t.Fatal("returned parent rows or an incomplete child observation")
			}
			for _, row := range after.Wire().Rows {
				if key := row.Values[1]; (key.GetNull() != nil) != test.null || !test.null && key.GetInteger() != test.value {
					t.Fatal("child preview did not apply the proposed foreign key")
				}
			}
		}
	}
}
