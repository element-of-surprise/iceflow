//go:build iceflow_duckdb_interop && iceflow_iceberg_interop

package catalog_test

import (
	"testing"
	"time"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/integrity"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
)

// cascadeFixture selects one signed graph and returns an independently funded, read-only native scan of it.
func cascadeFixture(t *testing.T, profile string) (context.Context, integrity.CascadeStepArgs, *pb.ExecuteTransactionRequest) {
	t.Helper()
	ctx, f, wire, _ := cascadeFixtureOn(t, newGGEnv(t, ggOptions{epoch: time.Now().UTC()}), profile)
	return ctx, f, wire
}

// cascadeFixtureOn installs the selected graph in a fresh fixture whose Blob backend the caller retains.
func cascadeFixtureOn(t *testing.T, e *ggEnv, profile string) (context.Context, integrity.CascadeStepArgs, *pb.ExecuteTransactionRequest, cascadeSeed) {
	t.Helper()
	if profile == "registered-index-pair" {
		e.control.policy.Acquisitions = 256 // Includes both protected index baseline builds and later registered replay.
	} else if profile == "ordered" || profile == "registered-ordered" {
		e.control.policy.Acquisitions = 128
	}
	baseProfile := "self-update"
	if profile == "recursive-required" {
		baseProfile = "required-tail"
	} else if profile == "pair-bytes" {
		baseProfile = profile
	}
	var history []model.ObjectRef
	var capture *[]model.ObjectRef
	if profile == "registered-index-pair" {
		capture = &history
	}
	_, base := writeNamedFlatRoots(t, e, flatWriter{binding: e.tables.Items, dir: t.TempDir(), profile: baseProfile, history: capture})
	childProfile := "left"
	if profile == "composite" {
		childProfile = "composite-child"
	} else if profile == "one-sibling" || profile == "pair-bytes" {
		childProfile = profile
	} else if profile == "repeated" || profile == "siblings" || profile == "registered-index-pair" {
		childProfile = "self-update"
	}
	_, peer := writeNamedFlatRoots(t, e, flatWriter{binding: e.tables.OrdersV2, dir: t.TempDir(), profile: childProfile, history: capture})
	pin := e.cursor(2, base.TableID, peer.TableID)
	ctx := auth.WithPrincipal(t.Context(), pin.Principal)
	parent, child := ggTable(e, base), ggTable(e, peer)
	grants := []*pb.Grant{{Principal: testPBPrincipal(pin.Principal), Permission: pb.TablePermission_TABLE_PERMISSION_READ}}
	if profile == "registered-ordered" || profile == "registered-index-pair" {
		grants[0].Permission = pb.TablePermission_TABLE_PERMISSION_READ_WRITE
	}
	parent.Acl, child.Acl = grants, grants
	pk := ckPK("00000000-0000-4000-8000-000000000057", "row_pk", 1)
	fk := ckFK("00000000-0000-4000-8000-000000000058", "parent_fk", base.TableID, pk.Id, pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION)
	fk.Deferrable, fk.InitiallyDeferred, fk.GetForeignKey().OnUpdate = true, true, pb.ReferenceAction_REFERENCE_ACTION_CASCADE
	parent.Constraints, child.Constraints = []*pb.Constraint{pk}, []*pb.Constraint{fk}
	switch profile {
	case "scalar":
	case "registered-index-pair":
		child.Constraints = []*pb.Constraint{ckPK("00000000-0000-4000-8000-000000000060", "child_pk", 1)}
	case "pair-bytes":
		parent.Constraints, child.Constraints = nil, nil
	case "no-links", "ordered", "registered-ordered", "pair-deferred":
		child.Constraints = nil
		if profile == "ordered" || profile == "pair-deferred" {
			pk.Deferrable = true
			pk.InitiallyDeferred = profile == "pair-deferred"
		}
	case "recursive", "recursive-required":
		second := ckUnique("00000000-0000-4000-8000-000000000059", "next_key", false, 3)
		fk.GetForeignKey().ChildFieldIds = []int32{3}
		back := ckFK("00000000-0000-4000-8000-000000000060", "back", base.TableID, second.Id, pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION)
		back.GetForeignKey().OnUpdate = pb.ReferenceAction_REFERENCE_ACTION_CASCADE
		tail := back.CloneVT()
		tail.Id, tail.Name, tail.GetForeignKey().ChildFieldIds = "00000000-0000-4000-8000-000000000061", "tail", []int32{2}
		parent.Constraints, child.Constraints = []*pb.Constraint{pk, fk, second, back, tail}, nil
	case "self-step", "self-overlap", "self-extra", "self-no-action":
		fk.GetForeignKey().ChildFieldIds = []int32{2}
		if profile == "self-overlap" {
			fk.GetForeignKey().ChildFieldIds = []int32{1}
		}
		parent.Constraints, child.Constraints = []*pb.Constraint{pk, fk}, nil
		if profile == "self-no-action" {
			fk.GetForeignKey().OnUpdate = pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION
		}
		if profile == "self-extra" {
			other := fk.CloneVT()
			other.Id, other.Name = "00000000-0000-4000-8000-000000000060", "second_self"
			other.GetForeignKey().ChildFieldIds = []int32{3}
			parent.Constraints = append(parent.Constraints, other)
		}
	case "siblings", "one-sibling":
		key := ckUnique("00000000-0000-4000-8000-000000000059", "ordered_pair", false, 3, 1)
		other := ckFK("00000000-0000-4000-8000-000000000060", "also_references", base.TableID, key.Id, pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION)
		other.GetForeignKey().ChildFieldIds = []int32{1, 3}
		other.GetForeignKey().OnUpdate = pb.ReferenceAction_REFERENCE_ACTION_CASCADE
		parent.Constraints = append(parent.Constraints, key)
		child.Constraints = append(child.Constraints, other)
	case "checked":
		deferred := ckUnique("00000000-0000-4000-8000-000000000056", "different_next", true, 3)
		deferred.InitiallyDeferred = true
		parent.Constraints = []*pb.Constraint{deferred, pk}
		column := &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 1}}}}
		check := &pb.Constraint{Id: "00000000-0000-4000-8000-000000000059", Name: "small_key",
			Definition: &pb.Constraint_Check{Check: &pb.CheckConstraint{Predicate: &pb.Expression{Node: &pb.Expression_Call{
				Call: &pb.Call{Function: pb.Function_FUNCTION_LESS, Arguments: []*pb.Expression{column, cascadeLiteral(7)}}}}}}}
		child.Constraints = append(child.Constraints, check)
	case "composite":
		pk.GetPrimaryKey().FieldIds = []int32{1, 3}
		fk.GetForeignKey().ChildFieldIds = []int32{3, 1}
	case "repeated":
		pk.GetPrimaryKey().FieldIds = []int32{1, 2}
		fk.GetForeignKey().ChildFieldIds = []int32{2, 2}
	case "restrict":
		fk.GetForeignKey().OnUpdate = pb.ReferenceAction_REFERENCE_ACTION_RESTRICT
	case "parent-self", "child-self":
		self := ckFK("00000000-0000-4000-8000-000000000060", "also_references", base.TableID, pk.Id, pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION)
		if profile == "parent-self" {
			parent.Constraints = append(parent.Constraints, self)
		} else {
			key := ckUnique("00000000-0000-4000-8000-000000000059", "child_key", false, 1)
			self.GetForeignKey().ParentTableUuid, self.GetForeignKey().ParentConstraintId = peer.TableID.String(), key.Id
			child.Constraints = append(child.Constraints, key, self)
		}
	default:
		t.Fatal("unknown cascade fixture profile", profile)
	}
	head := e.publish(e.fb.clock.Now(), parent, child)
	e.fb.seed(head.Rel, head.Raw)
	pin.Snapshot = modelID(t, model.ParseSnapshotID, e.ids[len(e.ids)-1])
	e.access.use(ckAccess(t, e.access))
	p := attachTableResolver(t, e)
	seed := cascadeSeed{process: p, history: history}
	if profile == "registered-index-pair" {
		c := ccCase{t: t, e: e.rcEnv, p: p, principal: pin.Principal}
		seed.indexes = make(map[model.TableID][]model.ObjectRef)
		for _, tb := range []*storage.CatalogTable{parent, child} {
			seed.indexes[modelID(t, model.ParseTableID, tb.TableUuid)] = seedRewriteIndex(t, e, &c, tb)
		}
		head = e.publish(e.fb.clock.Now(), parent, child)
		e.fb.seed(head.Rel, head.Raw)
		pin.Snapshot = modelID(t, model.ParseSnapshotID, e.ids[len(e.ids)-1])
	}
	root := ptProtect(t, p, pin, 64, 1)
	t.Cleanup(func() {
		if err := root.Close(context.WithoutCancel(ctx)); err != nil {
			t.Error(err)
		}
	})
	view, err := p.s.Current(ctx)
	if err != nil {
		t.Fatal(err)
	}
	native := nativePreviewArgs(t, e, pin, crClient)
	compiler, err := compile.New(ctx, compile.Limits{Nodes: 64, Depth: 12})
	if err != nil {
		t.Fatal(err)
	}
	cmd := rtQuery(t, pin.Principal, pin.Deadline).Command()
	w := cmd.Request().Wire()
	name := &pb.TableIdentifier{Namespace: base.Namespace, Name: base.Table}
	u := &pb.Update{Table: name}
	w.ReadSet, w.Results = nil, nil
	w.WriteSet, w.Operations = []*pb.TableIdentifier{name}, []*pb.Operation{{Operation: &pb.Operation_Update{Update: u}}}
	ref := view.Pointer.Snapshot
	a := integrity.CascadeStepArgs{Source: integrity.UpdatePreviewArgs{Store: p.s, Tables: native.Tables, Compiler: compiler, Database: native.Database,
		Snapshot: pin.Snapshot, Record: model.NewObjectKey(ref.Location, ref.Digest), Credential: pin.Credential, Deadline: pin.Deadline,
		CloseTimeout: time.Second}, Inventory: integrity.UpdateRuleLimits{Tables: 2, Definitions: 4}, Child: model.NewTableName(peer.Namespace, peer.Table)}
	return ctx, a, w, seed
}

// cascadeSeed retains the fixture process, native index uploads and, for the indexed pair, both writers' original
// Avro and Parquet files. Replacing a table's metadata does not expire its retained native snapshots.
type cascadeSeed struct {
	process rcProcess
	indexes map[model.TableID][]model.ObjectRef
	history []model.ObjectRef
}

// TestProtectedUpdateSequence distinguishes statement, mode-switch and final failures against a private overlay.
// The two original rows have (id,next_id) pairs (1,2) and (2,1); the repair needs the previous UPDATE's rows.
func TestProtectedUpdateSequence(t *testing.T) {
	t.Parallel()
	ctx, fixture, w := cascadeFixture(t, "ordered")
	a := fixture.Source
	view, _, err := a.Store.AtRecord(ctx, a.Snapshot)
	if err != nil {
		t.Fatal(err)
	}
	name := w.WriteSet[0]
	parent, ok := view.GetTables().Get(model.NewTableName(name.Namespace, name.Name))
	if !ok {
		t.Fatal("missing parent")
	}
	principal, err := auth.Principal(ctx)
	if err != nil {
		t.Fatal(err)
	}
	pk := parent.GetConstraints().Get(0).ID()
	mode := func(m pb.ConstraintMode) *pb.Operation {
		return &pb.Operation{Operation: &pb.Operation_ConstraintMode{ConstraintMode: &pb.SetConstraintMode{Mode: m,
			Constraints: []*pb.ConstraintReference{{TableUuid: parent.GetID().String(), ConstraintId: pk}}}}}
	}
	update := func(key int64, value *pb.Expression) *pb.Operation {
		return &pb.Operation{Operation: &pb.Operation_Update{Update: &pb.Update{Table: name,
			Predicate:   codecCall(pb.Function_FUNCTION_EQUAL, codecColumn(1), cascadeLiteral(key)),
			Assignments: []*pb.Assignment{{FieldId: 1, Value: value}}}}}
	}
	deferPK, immediate := mode(pb.ConstraintMode_CONSTRAINT_MODE_DEFERRED), mode(pb.ConstraintMode_CONSTRAINT_MODE_IMMEDIATE)
	duplicate, repair := update(1, cascadeLiteral(2)), update(2, codecColumn(3))
	repairAll := repair.CloneVT()
	repairAll.GetUpdate().Predicate = nil
	null := cascadeLiteral(0)
	null.GetLiteral().Value = &pb.Scalar_Null{Null: &pb.Null{}}
	foreign := immediate.CloneVT()
	foreign.GetConstraintMode().Constraints[0].TableUuid = "00000000-0000-4000-8000-000000000098"
	tests := []struct {
		name    string
		ops     []*pb.Operation
		wantErr errors.Type
	}{
		{"Success: repaired rows pass IMMEDIATE and final checks", []*pb.Operation{deferPK, duplicate, repair, immediate}, 0},
		{"Success: final check uses repaired current rows, not first debt image", []*pb.Operation{deferPK, duplicate, repair}, 0},
		{"Error: default mode refuses duplicate before repair", []*pb.Operation{duplicate, repair}, errors.TypeConstraintViolation},
		{"Error: IMMEDIATE refuses outstanding debt before repair", []*pb.Operation{deferPK, duplicate, immediate, repair}, errors.TypeConstraintViolation},
		{"Error: final check refuses outstanding debt", []*pb.Operation{deferPK, duplicate}, errors.TypeConstraintViolation},
		{"Error: IMMEDIATE remains effective for the following UPDATE", []*pb.Operation{deferPK, immediate, duplicate, repair}, errors.TypeConstraintViolation},
		{"Error: deferred PK cannot even temporarily become NULL", []*pb.Operation{deferPK, update(1, null), repairAll}, errors.TypeConstraintViolation},
		{"Error: unrelated UUID cannot change a local mode", []*pb.Operation{foreign, duplicate}, errors.TypeInvalidArgument},
	}
	for _, test := range tests {
		w.Operations = test.ops
		a.Request, err = model.FreezeRequest(ctx, principal, w)
		if err != nil {
			t.Fatal(err)
		}
		batch, err := integrity.PreviewUpdateSequence(ctx, a, fixture.Inventory)
		if test.wantErr != 0 {
			if batch.Wire() != nil || fakeTypeOf(err) != test.wantErr ||
				test.wantErr == errors.TypeConstraintViolation && errors.Details(err).GetConstraintId() != pk {
				t.Fatalf("%s: wrong error or partial result: %v", test.name, err)
			}
			continue
		}
		if err != nil || batch.NumRows() != 2 {
			t.Fatalf("%s: %v", test.name, err)
		}
		keys := map[int64]int{}
		for _, row := range batch.Wire().Rows {
			id := row.Values[0].GetInteger()
			keys[id]++
			if id != row.Values[2].GetInteger() || row.Values[1].GetInteger() != 1 {
				t.Fatal(test.name, "wrong final overlay")
			}
		}
		if keys[1] != 1 || keys[2] != 1 {
			t.Fatal(test.name, "wrong final key multiplicity")
		}
	}
}

// cascadeLiteral builds a typed key value for a protected test statement or catalog CHECK.
func cascadeLiteral(n int64) *pb.Expression {
	s := &pb.Scalar{Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}, Value: &pb.Scalar_Integer{Integer: n}}
	return &pb.Expression{Node: &pb.Expression_Literal{Literal: s}}
}

// TestProtectedCheckedCascade checks both complete after-images and distinguishes child statement failures from
// parent commit-time failures. Its single changed parent has key one and its original next key is two.
func TestProtectedCheckedCascade(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name          string
		key           int64
		duplicateNext bool
		edges         int
		wantID        string
	}{
		{"Success: child follows parent to a previously absent key", 4, false, 3, ""},
		{"Error: immediate parent PK precedes edge overflow", 2, false, 1, "00000000-0000-4000-8000-000000000057"},
		{"Error: child CHECK precedes deferred parent uniqueness", 7, true, 3, "00000000-0000-4000-8000-000000000059"},
		{"Error: valid child cannot discharge deferred parent uniqueness", 4, true, 3, "00000000-0000-4000-8000-000000000056"},
	}
	for _, test := range tests {
		ctx, args, w := cascadeFixture(t, "checked")
		u := w.Operations[0].GetUpdate()
		field := &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 1}}}}
		u.Predicate = &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_EQUAL, Arguments: []*pb.Expression{field, cascadeLiteral(1)}}}}
		u.Assignments = []*pb.Assignment{{FieldId: 1, Value: cascadeLiteral(test.key)}}
		if test.duplicateNext {
			u.Assignments = append(u.Assignments, &pb.Assignment{FieldId: 3, Value: cascadeLiteral(1)})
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
		got, err := integrity.PreviewCheckedCascadeStep(ctx, args)
		if test.wantID != "" {
			if got != nil || fakeTypeOf(err) != errors.TypeConstraintViolation || errors.Details(err).GetConstraintId() != test.wantID {
				t.Fatalf("%s: wrong rule or partial images: %v", test.name, err)
			}
			continue
		}
		if err != nil || got == nil || got.After.NumRows() != 4 {
			t.Fatalf("%s: missing checked images: %v", test.name, err)
		}
		count := 0
		for i, r := range got.After.Wire().Rows {
			if got.Changed.Get(i) {
				count++
				if r.Values[0].GetInteger() != test.key {
					t.Fatal("wrong referencing value")
				}
			}
		}
		if count != 1 {
			t.Fatal("wrong changed child count", count)
		}
	}
}

// TestProtectedCascadeStep makes one parent key swap against duplicate and NULL child references. A step
// must use original edges rather than following either replacement key a second time, and refuse other graphs.
func TestProtectedCascadeStep(t *testing.T) {
	t.Parallel()
	ctx, a, w := cascadeFixture(t, "scalar")
	u := w.Operations[0].GetUpdate()
	tests := []struct {
		name    string
		source  int32
		edges   int
		wantErr errors.Type
	}{
		{"Success: swap without rematching changed keys", 3, 3, 0},
		{"Success: matched parents with unchanged key values", 1, 3, 0},
		{"Error: overflow returns neither candidate even for unchanged keys", 1, 2, errors.TypeResourceExhausted},
	}
	for _, test := range tests {
		u.Assignments = []*pb.Assignment{{FieldId: 1, Value: &pb.Expression{Node: &pb.Expression_Column{
			Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: test.source}}}}}}
		principal, err := auth.Principal(ctx)
		if err != nil {
			t.Fatal(err)
		}
		request, err := model.FreezeRequest(ctx, principal, w)
		if err != nil {
			t.Fatal(err)
		}
		a.Source.Request, a.Edges = request, test.edges
		got, err := integrity.PreviewCascadeStep(ctx, a)
		if test.wantErr != 0 {
			if got != nil || fakeTypeOf(err) != test.wantErr {
				t.Fatalf("%s: partial candidate or wrong refusal: %v", test.name, err)
			}
			continue
		}
		if err != nil || got == nil || got.Parent == nil || got.Child.GetName() != a.Child ||
			got.Before.NumRows() != 4 || got.After.NumRows() != 4 || got.Changed.Len() != 4 {
			t.Fatalf("%s: incomplete cascade observation: %v", test.name, err)
		}
		next := got.After.Wire()
		count := map[int64]int{}
		for i, r := range got.Before.Wire().Rows {
			v, after := r.Values[0], next.Rows[i].Values[0]
			change := test.source == 3 && v.GetNull() == nil
			count[v.GetInteger()]++
			if got.Changed.Get(i) != change || !change && !v.EqualVT(after) || change && after.GetInteger() != 3-v.GetInteger() {
				t.Fatalf("%s: assignment does not follow original row identity", test.name)
			}
		}
		if count[0] != 1 || count[1] != 1 || count[2] != 2 {
			t.Fatalf("%s: incorrect original child multiplicities: %v", test.name, count)
		}
	}
	for _, profile := range []string{"parent-self", "child-self", "restrict"} {
		ctx, args, w := cascadeFixture(t, profile)
		w.Operations[0].GetUpdate().Assignments = []*pb.Assignment{{FieldId: 1, Value: cascadeLiteral(3)}}
		principal, err := auth.Principal(ctx)
		if err != nil {
			t.Fatal(err)
		}
		request, err := model.FreezeRequest(ctx, principal, w)
		if err != nil {
			t.Fatal(err)
		}
		args.Source.Request, args.Edges = request, 4
		if got, err := integrity.PreviewCascadeStep(ctx, args); got != nil || fakeTypeOf(err) != errors.TypeUnsupportedOperation {
			t.Errorf("Error: %s: got candidate %v, error %v", profile, got != nil, err)
		}
	}
}

// TestProtectedCompositeCascade checks ordered composite swaps and repeated destination fields against the
// protected native preimages. A conflicting component cannot return either candidate even if the other
// component would leave the original child value unchanged.
func TestProtectedCompositeCascade(t *testing.T) {
	t.Parallel()
	column := func(id int32) *pb.Expression {
		return &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: id}}}}
	}
	tests := []struct {
		name, profile string
		both, wantErr bool
		repeatedField int32
	}{
		{"Success: reversed child mapping follows original parent tuple", "composite", true, false, 0},
		{"Success: only the second child field of the mapping changes", "composite", false, false, 0},
		{"Success: equal assignments to one child component", "repeated", true, false, 1},
		{"Error: first new component conflicts with unchanged second", "repeated", false, true, 1},
		{"Error: second new component conflicts with unchanged first", "repeated", false, true, 2},
	}
	for _, test := range tests {
		ctx, args, w := cascadeFixture(t, test.profile)
		u := w.Operations[0].GetUpdate()
		if test.profile == "composite" {
			if test.both {
				u.Assignments = []*pb.Assignment{{FieldId: 1, Value: column(3)}, {FieldId: 3, Value: column(1)}}
			} else {
				u.Predicate = &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_EQUAL, Arguments: []*pb.Expression{column(1), cascadeLiteral(1)}}}}
				u.Assignments = []*pb.Assignment{{FieldId: 3, Value: cascadeLiteral(4)}}
			}
		} else {
			u.Predicate = &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_EQUAL, Arguments: []*pb.Expression{column(1), cascadeLiteral(1)}}}}
			u.Assignments = []*pb.Assignment{{FieldId: test.repeatedField, Value: cascadeLiteral(4)}}
			if test.both {
				u.Assignments = append(u.Assignments, &pb.Assignment{FieldId: 2, Value: cascadeLiteral(4)})
			}
		}
		principal, err := auth.Principal(ctx)
		if err != nil {
			t.Fatal(err)
		}
		args.Source.Request, err = model.FreezeRequest(ctx, principal, w)
		if err != nil {
			t.Fatal(err)
		}
		args.Edges = 3
		got, err := integrity.PreviewCheckedCascadeStep(ctx, args)
		if test.wantErr {
			if got != nil || fakeTypeOf(err) != errors.TypeCascadeConflict {
				t.Fatalf("%s: partial candidate or wrong conflict: %v", test.name, err)
			}
			continue
		}
		rows := 2
		if test.profile == "composite" {
			rows = 4
		}
		if err != nil || got == nil || got.After.NumRows() != rows {
			t.Fatalf("%s: missing child rows: %v", test.name, err)
		}
		after := got.After.Wire()
		for i, r := range got.Before.Wire().Rows {
			b := r.Values
			expect := r.CloneVT()
			changed := false
			switch {
			case test.profile == "repeated":
				expect.Values[1].Value, changed = &pb.Scalar_Integer{Integer: 4}, true
			case b[2].GetNull() != nil:
			case test.both:
				expect.Values[0], expect.Values[2], changed = b[2], b[0], true
			case b[2].GetInteger() == 1:
				expect.Values[0].Value, changed = &pb.Scalar_Integer{Integer: 4}, true
			}
			if got.Changed.Get(i) != changed || !expect.EqualVT(after.Rows[i]) {
				t.Fatalf("%s: wrong child assignment at original position %d", test.name, i)
			}
		}
	}
}
