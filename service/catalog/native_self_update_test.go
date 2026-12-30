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
	"github.com/gostdlib/base/values/sizes"
)

// TestProtectedSelfUpdate distinguishes identity-based RESTRICT from after-image existence on one protected table.
func TestProtectedSelfUpdate(t *testing.T) {
	t.Parallel()
	e := newGGEnv(t, ggOptions{epoch: time.Now().UTC()})
	_, base := writeNamedFlatRoots(t, e, flatWriter{binding: e.tables.Items, dir: t.TempDir(), profile: "self-update"})
	pin := e.cursor(2, base.TableID)
	ctx := auth.WithPrincipal(t.Context(), pin.Principal)
	table := ggTable(e, base)
	table.Acl = []*pb.Grant{{Principal: testPBPrincipal(pin.Principal), Permission: pb.TablePermission_TABLE_PERMISSION_READ}}
	key := ckPK("00000000-0000-4000-8000-000000000057", "row_pk", 1)
	fk := ckFK("00000000-0000-4000-8000-000000000056", "parent_fk", base.TableID, key.Id, pb.ReferenceAction_REFERENCE_ACTION_CASCADE)
	fk.Deferrable, fk.InitiallyDeferred = true, true
	fk.GetForeignKey().ChildFieldIds = []int32{2}
	table.Constraints = []*pb.Constraint{fk, key}
	e.access.use(ckAccess(t, e.access))
	p := attachTableResolver(t, e)
	c := nativePreviewArgs(t, e, pin, crClient)
	build := integrity.UpdateBuildArgs{Tables: c.Tables, Credential: pin.Credential, Deadline: pin.Deadline, CloseTimeout: time.Second,
		Attempt: model.NewAttemptKey(model.TransactionID(sha([]byte("self UPDATE"))), 1), SnapshotID: 76543,
		TimestampMS: time.Now().Add(time.Minute).UnixMilli(), Staging: nativeMutationStage(t, 1), FileBytes: 32 * sizes.KiB}
	compiler, err := compile.New(ctx, compile.Limits{Nodes: 64, Depth: 12})
	if err != nil {
		t.Fatal(err)
	}
	cmd := rtQuery(t, pin.Principal, pin.Deadline).Command()
	w := cmd.Request().Wire()
	name := &pb.TableIdentifier{Namespace: base.Namespace, Name: base.Table}
	col := &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 1}}}}
	parent := &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 2}}}}
	three := &pb.Expression{Node: &pb.Expression_Literal{Literal: &pb.Scalar{Type: &pb.DataType{Kind: &pb.DataType_Primitive{
		Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}, Value: &pb.Scalar_Integer{Integer: 3}}}}
	swap := &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 3}}}}
	u := &pb.Update{Table: name}
	w.ReadSet, w.Results = nil, nil
	w.WriteSet, w.Operations = []*pb.TableIdentifier{name}, []*pb.Operation{{Operation: &pb.Operation_Update{Update: u}}}
	const no = pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION
	const violation = errors.TypeConstraintViolation
	tests := []struct {
		name    string
		action  pb.ReferenceAction
		field   int32
		value   *pb.Expression
		child   *pb.Expression
		wantErr errors.Type
	}{
		{"Success: key swap retains referenced values", no, 1, swap, nil, 0},
		{"Error: deferred RESTRICT still observes changed parent identities", pb.ReferenceAction_REFERENCE_ACTION_RESTRICT, 1, swap, nil, violation},
		{"Error: immediate duplicate primary key precedes RESTRICT", pb.ReferenceAction_REFERENCE_ACTION_RESTRICT, 1, parent, swap, violation},
		{"Error: immediate duplicate primary key precedes lower-ID immediate orphan", no, 1, parent, swap, violation},
		{"Error: deferred child existence on final image", no, 2, three, nil, violation},
		{"Error: refuse CASCADE even on unchanged keys", pb.ReferenceAction_REFERENCE_ACTION_CASCADE, 1, col, nil, errors.TypeUnsupportedOperation},
	}
	for _, test := range tests {
		fk.GetForeignKey().OnUpdate = test.action
		fk.InitiallyDeferred = test.child == nil || test.action != no
		head := e.publish(e.fb.clock.Now(), table)
		e.fb.seed(head.Rel, head.Raw)
		pin.Snapshot = modelID(t, model.ParseSnapshotID, e.ids[len(e.ids)-1])
		root := ptProtect(t, p, pin, 64, 1)
		view, err := p.s.Current(ctx)
		if err != nil {
			t.Fatal(err)
		}
		ref := view.Pointer.Snapshot
		u.Assignments = []*pb.Assignment{{FieldId: test.field, Value: test.value}}
		if test.child != nil {
			u.Assignments = append(u.Assignments, &pb.Assignment{FieldId: 2, Value: test.child})
		}
		req, err := model.FreezeRequest(ctx, pin.Principal, w)
		if err != nil {
			t.Fatal(err)
		}
		a := integrity.UpdatePreviewArgs{Store: p.s, Tables: c.Tables, Compiler: compiler, Database: c.Database, Request: req,
			Snapshot: pin.Snapshot, Record: model.NewObjectKey(ref.Location, ref.Digest), Credential: pin.Credential,
			Deadline: pin.Deadline, CloseTimeout: time.Second}
		got, err := integrity.PreviewSelfUpdate(ctx, a, integrity.UpdateRuleLimits{Tables: 1, Definitions: 2})
		if got != nil {
			before, after, matched := got.Rows()
			newRows := after.Wire().Rows
			if before.NumRows() != 2 || len(newRows) != 2 || matched.Len() != 2 {
				t.Fatal("self-FK observation lost a row")
			}
			for i, old := range before.Wire().Rows {
				if !matched.Get(i) || newRows[i].Values[0].GetInteger() != 3-old.Values[0].GetInteger() || newRows[i].Values[1].GetInteger() != 1 {
					t.Fatal("NO ACTION admitted something other than the paired swap")
				}
			}
			if image, buildErr := got.BuildReplacement(ctx, build); image != nil || fakeTypeOf(buildErr) != errors.TypeInvalidArgument {
				t.Fatalf("%s: observation became eligible to build a replacement: %v", test.name, buildErr)
			}
		}
		if closeErr := root.Close(ctx); closeErr != nil {
			t.Fatal(closeErr)
		}
		wantID := fk.Id
		if test.child != nil {
			wantID = key.Id
		}
		if (got == nil) != (test.wantErr != 0) || (err != nil) != (test.wantErr != 0) ||
			err != nil && fakeTypeOf(err) != test.wantErr || test.wantErr == violation && errors.Details(err).GetConstraintId() != wantID {
			t.Fatalf("%s: wrong UPDATE observation or stored rule verdict: %v", test.name, err)
		}
	}
}
