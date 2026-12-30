package duckdb_test

import (
	"fmt"
	"slices"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/integrity"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// TestSnapshotDeleteChecks observes a parent's delete through a CASCADE, two initially deferred RESTRICT FKs
// (one self-referencing) and NO ACTION. The cascaded child must disappear before the RESTRICT checks.
func TestSnapshotDeleteChecks(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := openMemory(t)
	c, err := compile.New(ctx, compile.Limits{Nodes: 3, Depth: 2})
	if err != nil {
		t.Fatal(err)
	}
	id := func(n int) string { return fmt.Sprintf("00000000-0000-4000-8000-%012d", n) }
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	var fields []*pb.Field
	var cols []*pb.ResultColumn
	for i, name := range []string{"id", "cascade_ref", "restrict_ref", "other_ref"} {
		fields = append(fields, &pb.Field{Id: int32(i + 1), Name: name, Type: typ})
		cols = append(cols, &pb.ResultColumn{Label: name, Type: typ})
	}
	schema, err := model.FreezeSchema(ctx, &pb.Schema{Fields: fields})
	if err != nil {
		t.Fatal(err)
	}
	parent := model.Table{Name: model.NewTableName("test", "parent"), ID: model.TableID{1}, Metadata: model.ObjectRef{Location: "parent"}}
	child := model.Table{Name: model.NewTableName("test", "child"), ID: model.TableID{2}, Metadata: model.ObjectRef{Location: "child"}}
	add := func(tb *model.Table, w *pb.Constraint) {
		t.Helper()
		c, err := model.FreezeConstraint(ctx, w)
		if err != nil {
			t.Fatal(err)
		}
		tb.Constraints = append(tb.Constraints, c)
	}
	add(&parent, &pb.Constraint{Id: id(20), Name: "key", Definition: &pb.Constraint_Unique{Unique: &pb.KeyConstraint{FieldIds: []int32{1}}}})
	const cascade = pb.ReferenceAction_REFERENCE_ACTION_CASCADE
	const restrict = pb.ReferenceAction_REFERENCE_ACTION_RESTRICT
	const noAction = pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION
	for _, spec := range []struct {
		tb     *model.Table
		rule   int
		field  int32
		action pb.ReferenceAction
	}{{&parent, 2, 3, restrict}, {&child, 3, 2, cascade}, {&child, 4, 3, restrict}, {&child, 1, 4, noAction}} {
		fk := &pb.ForeignKeyConstraint{ChildFieldIds: []int32{spec.field}, ParentTableUuid: parent.ID.String(), ParentConstraintId: id(20), OnDelete: spec.action, OnUpdate: noAction}
		add(spec.tb, &pb.Constraint{Id: id(spec.rule), Name: fmt.Sprintf("fk%d", spec.rule), Deferrable: spec.action != cascade, InitiallyDeferred: spec.action != cascade, Definition: &pb.Constraint_ForeignKey{ForeignKey: fk}})
	}
	base := model.CatalogSnapshot{Tables: map[model.TableName]model.ImTable{parent.Name: parent.Immutable(), child.Name: child.Immutable()}}
	relation := func(rows ...[4]int64) integrity.DeleteRelation {
		t.Helper()
		wire := &pb.Batch{Schema: &pb.ResultSchema{Columns: cols}}
		for _, values := range rows {
			row := &pb.Row{}
			for _, value := range values {
				scalar := &pb.Scalar{Type: typ, Value: &pb.Scalar_Integer{Integer: value}}
				if value == 0 {
					scalar.Value = &pb.Scalar_Null{Null: &pb.Null{}}
				}
				row.Values = append(row.Values, scalar)
			}
			wire.Rows = append(wire.Rows, row)
		}
		batch, err := model.FreezeBatch(ctx, wire)
		if err != nil {
			t.Fatal(err)
		}
		return integrity.DeleteRelation{Schema: schema, Before: batch}
	}
	tests := []struct {
		name               string
		self, cross, other int64
		immediate          bool
		violation          int
	}{
		{"Success: orphan remains pending, removed children do not restrict", 11, 11, 10, false, 0},
		{"Success: earlier self and cross RESTRICT orphans remain pending", 99, 99, 11, false, 0},
		{"Success: immediate surviving reference finds retained parent", 11, 11, 11, true, 0},
		{"Error: deferred cross-table RESTRICT still blocks at delete", 11, 10, 11, false, 4},
		{"Error: deferred self RESTRICT still blocks at delete", 10, 11, 11, false, 2},
		{"Error: immediate NO ACTION cannot use deleted parent", 11, 11, 10, true, 1},
		{"Error: RESTRICT precedes lower-ID immediate orphan", 11, 10, 10, true, 4},
		{"Error: invalid mode before a RESTRICT violation", 11, 10, 10, false, 0},
		{"Error: cannot defer non-deferrable CASCADE before scanning", 11, 10, 10, false, 0},
		{"Error: deferred foreign key lacks parent key", 11, 11, 10, false, 0},
		{"Error: check-only child restricts cascaded parent", 11, 11, 10, false, 7},
		{"Error: self RESTRICT uses cascaded child mask", 11, 20, 10, false, 7},
	}
	for _, test := range tests {
		req := integrity.SnapshotDeleteInput{Snapshot: base.Immutable(), Target: parent.ID, Direct: []bool{true, false}, Database: db, Compiler: c,
			Relations: map[model.TableID]integrity.DeleteRelation{
				parent.ID: relation([4]int64{10, 0, 10, 0}, [4]int64{11, 0, test.self, 0}),
				child.ID:  relation([4]int64{20, 10, 10, 10}, [4]int64{21, 11, test.cross, test.other}),
			}, Limits: integrity.DeleteSelectionLimits{Tables: 2, Definitions: 5, Participants: 2, TableDepth: 1, InputRows: 4, Rows: 2, Edges: 2, Work: 2, RowDepth: 1}}
		want := []model.ConstraintKey{model.NewConstraintKey(parent.ID, id(2)), model.NewConstraintKey(child.ID, id(4))}
		first := model.NewConstraintKey(child.ID, id(1))
		var modes integrity.ModeOverrides
		if test.immediate {
			modes = integrity.ModeOverrides{first: pb.ConstraintMode_CONSTRAINT_MODE_IMMEDIATE}
		} else {
			want = append([]model.ConstraintKey{first}, want...)
		}
		var kind pb.ErrorKind
		switch test.name {
		case "Error: check-only child restricts cascaded parent", "Error: self RESTRICT uses cascaded child mask":
			s := req.Snapshot.Mutable()
			tb := s.Tables[child.Name]
			m := tb.Mutable()
			add(&m, &pb.Constraint{Id: id(6), Name: "child_key", Definition: &pb.Constraint_Unique{Unique: &pb.KeyConstraint{FieldIds: []int32{1}}}})
			s.Tables[m.Name] = m.Immutable()
			if test.name == "Error: check-only child restricts cascaded parent" {
				m = model.Table{Name: model.NewTableName("test", "third"), ID: model.TableID{3}, Metadata: model.ObjectRef{Location: "third"}}
				req.Relations[m.ID] = relation([4]int64{31, 0, 20, 0})
				req.Limits.Tables++
				req.Limits.Participants++
				req.Limits.InputRows++
			} else {
				req.Relations[child.ID] = relation([4]int64{21, 11, 20, 10}, [4]int64{20, 10, 10, 10})
			}
			fk := &pb.ForeignKeyConstraint{ChildFieldIds: []int32{3}, ParentTableUuid: child.ID.String(), ParentConstraintId: id(6), OnDelete: restrict, OnUpdate: noAction}
			add(&m, &pb.Constraint{Id: id(7), Name: "restrict_cascaded", Deferrable: true, InitiallyDeferred: true, Definition: &pb.Constraint_ForeignKey{ForeignKey: fk}})
			s.Tables[m.Name] = m.Immutable()
			req.Limits.Definitions += 2
			req.Snapshot = s.Immutable()
		case "Error: invalid mode before a RESTRICT violation":
			modes = integrity.ModeOverrides{first: pb.ConstraintMode_CONSTRAINT_MODE_UNSPECIFIED}
			kind = pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT
		case "Error: cannot defer non-deferrable CASCADE before scanning":
			modes = integrity.ModeOverrides{model.NewConstraintKey(child.ID, id(3)): pb.ConstraintMode_CONSTRAINT_MODE_DEFERRED}
			req.Limits.Edges = 1
			kind = pb.ErrorKind_ERROR_KIND_INVALID_CONSTRAINT
		case "Error: deferred foreign key lacks parent key":
			changed := child.Immutable()
			m := changed.Mutable()
			w := m.Constraints[2].Wire()
			w.GetForeignKey().ParentConstraintId = id(999)
			m.Constraints = m.Constraints[:2]
			add(&m, w)
			s := req.Snapshot.Mutable()
			s.Tables[m.Name] = m.Immutable()
			req.Snapshot = s.Immutable()
			kind = pb.ErrorKind_ERROR_KIND_INVALID_CONSTRAINT
		}
		got, err := integrity.CheckSnapshotDelete(ctx, req, modes)
		if kind != 0 {
			if got != nil || errors.Details(err).GetKind() != kind {
				t.Errorf("%s: wrong refusal or partial result: %v %v", test.name, got, err)
			}
			continue
		}
		if test.violation != 0 {
			d := errors.Details(err)
			if got != nil || d.GetKind() != pb.ErrorKind_ERROR_KIND_CONSTRAINT_VIOLATION || !d.GetPermanent() || d.GetConstraintId() != id(test.violation) {
				t.Errorf("%s: wrong violation or partial answer: %v %v", test.name, got, err)
			}
			continue
		}
		if err != nil || len(got.Masks) != 2 || !slices.Equal(got.Masks[parent.ID], req.Direct) || !slices.Equal(got.Masks[child.ID], []bool{true, false}) || !slices.Equal(got.Deferred, want) {
			t.Fatalf("%s: wrong selected rows or pending checks: %v %v", test.name, got, err)
		}
		if test.name != "Success: orphan remains pending, removed children do not restrict" {
			continue
		}
		request := checkRequestDelete(t, req, parent, child.ID, want)
		unmatched := req
		unmatched.Direct = nil
		unmatched.Compiler, err = compile.New(ctx, compile.Limits{Nodes: 4, Depth: 3})
		if err != nil {
			t.Fatal(err)
		}
		third := model.Table{Name: model.NewTableName("test", "check_only"), ID: model.TableID{3}, Metadata: model.ObjectRef{Location: "check_only"}}
		fk := child.Constraints[2].Wire()
		fk.Id = id(7)
		add(&third, fk)
		s := req.Snapshot.Mutable()
		s.Tables[third.Name] = third.Immutable()
		unmatched.Snapshot = s.Immutable()
		firstRow, lastRow := [4]int64{13, 61, 0, 72}, [4]int64{11, 0, 13, 17}
		unmatched.Relations = map[model.TableID]integrity.DeleteRelation{
			parent.ID: relation(firstRow, [4]int64{10, 23, 10, 0}, lastRow),
			child.ID:  relation([4]int64{20, 11, 13, 11}),
			third.ID:  relation([4]int64{30, 0, 0, 13}),
		}
		unmatched.Limits.Tables, unmatched.Limits.Participants, unmatched.Limits.Definitions, unmatched.Limits.InputRows = 3, 3, 6, 5
		lookup := integrity.DeleteSourceArgs{Snapshot: unmatched.Snapshot, Request: request, Limits: unmatched.Limits}
		participants, err := integrity.RequestDeleteTables(ctx, lookup)
		if err != nil || !slices.Equal(participants.Reads, []model.TableID{parent.ID, child.ID, third.ID}) ||
			!slices.Equal(participants.Writes, []model.TableID{parent.ID, child.ID}) {
			t.Fatalf("only the target and its cascade child should need WRITE: %v, %v", participants, err)
		}
		lookup.Limits.Participants--
		if got, err := integrity.RequestDeleteSources(ctx, lookup); got != nil ||
			errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED {
			t.Fatalf("omitted check-only table or partial source inventory: %v, %v", got, err)
		}
		p, err := integrity.PreviewRequestDelete(ctx, unmatched, request, 0)
		if err != nil {
			t.Fatal(err)
		}
		clear(p.Observation.Masks[parent.ID])
		unmatched.Relations[third.ID] = relation([4]int64{30, 0, 0, 10})
		orphan, err := integrity.PreviewRequestDelete(ctx, unmatched, request, 0)
		if err != nil || orphan.Changed().Len() != 1 {
			t.Fatalf("check-only orphan must not fail the statement or add a replacement: %v", err)
		}
		unmatched.Relations[parent.ID] = relation(firstRow, lastRow)
		noMatch, err := integrity.PreviewRequestDelete(ctx, unmatched, request, 0)
		if err != nil || noMatch.Changed().Len() != 0 {
			t.Fatalf("no matching parent should produce no replacements: %v", err)
		}
		// Substituting mutable public diagnostics must not switch which rows or rules the preview checks.
		orphan.Observation, p.Observation = p.Observation, nil
		clear(unmatched.Relations)
		check := integrity.PreviewCheckArgs{Database: db, Compiler: unmatched.Compiler, InputRows: 4}
		if err := p.CheckDeferredSurvivors(ctx, check); err != nil {
			t.Fatalf("valid fixed survivors and unchanged participants refused: %v", err)
		}
		for _, bad := range []*integrity.DeletePreview{orphan, noMatch} {
			err := bad.CheckDeferredSurvivors(ctx, check)
			d := errors.Details(err)
			if d.GetConstraintId() != id(7) || d.GetKind() != pb.ErrorKind_ERROR_KIND_CONSTRAINT_VIOLATION || !d.GetPermanent() {
				t.Fatalf("missing original check-only FK violation: %v", err)
			}
		}
		check.InputRows--
		if err := p.CheckDeferredSurvivors(ctx, check); errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED {
			t.Fatalf("unchanged participant not counted against aggregate row limit: %v", err)
		}
		rows, ok := p.Changed().Get(parent.ID)
		if !ok || p.Changed().Len() != 1 || !rows.Schema.Equal(schema) || !proto.Equal(rows.Survivors.Wire(), relation(firstRow, lastRow).Before.Wire()) {
			t.Fatal("wanted only the changed parent, with both complete survivor rows in pre-operation order")
		}
		for _, test := range []struct {
			name    string
			id      model.TableID
			rows    integrity.DeleteRows
			wantErr bool
		}{
			{"Success: regrouped files return survivors in reverse order", parent.ID, integrity.DeleteRows{Schema: schema, Survivors: relation(lastRow, firstRow).Before}, false},
			{"Error: replacing a survivor with a duplicate", parent.ID, integrity.DeleteRows{Schema: schema, Survivors: relation(lastRow, lastRow).Before}, true},
			{"Error: matching rows are not an image for a check-only table", third.ID, rows, true},
			{"Error: missing stable field schema", parent.ID, integrity.DeleteRows{Survivors: rows.Survivors}, true},
			{"Error: missing typed batch", parent.ID, integrity.DeleteRows{Schema: schema}, true},
		} {
			err := p.CheckSurvivors(ctx, test.id, test.rows)
			if (err != nil) != test.wantErr || err != nil && errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
				t.Fatalf("%s: %v", test.name, err)
			}
			ended, cancel := context.WithCancel(ctx)
			cancel()
			if err := p.CheckSurvivors(ended, parent.ID, rows); !errors.Is(err, context.Canceled) || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_CANCELED {
				t.Fatalf("canceled survivor comparison: %v", err)
			}
		}
		clear(got.Deferred)
		got.Deferred = nil
		clear(got.Masks)
		for _, stage := range []struct {
			name               string
			self, cross, other int64
			violation          int
		}{
			{"Error: unrepaired NO ACTION orphan", 11, 11, 10, 1},
			{"Success: current image repaired", 11, 11, 11, 0},
			{"Error: success did not consume self FK obligation", 99, 11, 11, 2},
			{"Error: late cross-table orphan on another FK", 11, 99, 11, 4},
			{"Success: repair again on the same observation", 11, 11, 11, 0},
		} {
			input := integrity.DeferredDeleteInput{Compiler: c, Database: db, InputRows: 2, After: map[model.TableID]model.Batch{
				parent.ID: relation([4]int64{11, 0, stage.self, 0}).Before, child.ID: relation([4]int64{21, 11, stage.cross, stage.other}).Before,
			}}
			err := got.RecheckDeferred(ctx, input)
			if stage.violation == 0 {
				if err != nil {
					t.Errorf("%s: %v", stage.name, err)
				}

			} else if d := errors.Details(err); d.GetKind() != pb.ErrorKind_ERROR_KIND_CONSTRAINT_VIOLATION || !d.GetPermanent() || d.GetConstraintId() != id(stage.violation) {
				t.Errorf("%s: wrong deferred refusal: %v", stage.name, err)
			}
		}
		for _, bad := range []string{"missing", "extra", "wrong table", "untyped", "row limit"} {
			now := map[model.TableID]model.Batch{parent.ID: relation([4]int64{11, 0, 11, 0}).Before, child.ID: relation([4]int64{21, 11, 11, 11}).Before}
			input := integrity.DeferredDeleteInput{Compiler: c, Database: db, InputRows: 2, After: now}
			kind := pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT
			switch bad {
			case "missing":
				delete(now, parent.ID)
			case "extra":
				now[model.TableID{3}] = now[parent.ID]
			case "wrong table":
				now[model.TableID{3}] = now[parent.ID]
				delete(now, parent.ID)
			case "untyped":
				now[parent.ID] = model.Batch{}
			case "row limit":
				input.InputRows--
				kind = pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED
			}
			if err := got.RecheckDeferred(ctx, input); errors.Details(err).GetKind() != kind {
				t.Errorf("deferred recheck %s: %v", bad, err)
			}
		}
		allNow := integrity.ModeOverrides{}
		for _, key := range want {
			allNow[key] = pb.ConstraintMode_CONSTRAINT_MODE_IMMEDIATE
		}
		req.Relations[child.ID] = relation([4]int64{20, 10, 10, 10}, [4]int64{21, 11, 11, 11})
		noDebt, err := integrity.CheckSnapshotDelete(ctx, req, allNow)
		if err != nil {
			t.Fatal(err)
		}
		resources := integrity.DeferredDeleteInput{Compiler: c, Database: db, InputRows: 1}
		if err := noDebt.RecheckDeferred(ctx, resources); err != nil {
			t.Fatalf("genuine observation with no pending rows: %v", err)
		}
		for _, empty := range []*integrity.DeleteObservation{nil, {}} {
			if err := empty.RecheckDeferred(ctx, resources); errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
				t.Errorf("uninitialized observation: %v", err)
			}
		}
	}
}

// checkRequestDelete selects different parents in two first-mutation DELETEs and verifies the reversed child
// positions, initial modes and refusals of stale-prefix and caller-mask inputs. It returns the first request
// for the unchanged-participant fixture and applies neither delete.
func checkRequestDelete(t *testing.T, in integrity.SnapshotDeleteInput, tb model.Table, child model.TableID, pending []model.ConstraintKey) model.Request {
	t.Helper()
	ctx := t.Context()
	input, name, parent := in, tb.Name, tb.ID
	c, err := compile.New(ctx, compile.Limits{Nodes: 4, Depth: 3})
	if err != nil {
		t.Fatal(err)
	}
	input.Compiler, input.Direct = c, nil
	rel := input.Relations[child]
	reversed := rel.Before.Wire()
	slices.Reverse(reversed.Rows)
	rel.Before, err = model.FreezeBatch(ctx, reversed)
	if err != nil {
		t.Fatal(err)
	}
	input.Relations = map[model.TableID]integrity.DeleteRelation{parent: input.Relations[parent], child: rel}
	table := &pb.TableIdentifier{Namespace: name.Namespace(), Name: name.Name()}
	wire := &pb.ExecuteTransactionRequest{Version: 1, IdempotencyKey: "typed-delete", WriteSet: []*pb.TableIdentifier{table}, Deadline: &timestamppb.Timestamp{Seconds: 1_900_000_000}}
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	for _, v := range []int64{10, 11} {
		field := &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 1}}}}
		lit := &pb.Expression{Node: &pb.Expression_Literal{Literal: &pb.Scalar{Type: typ, Value: &pb.Scalar_Integer{Integer: v}}}}
		e := &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_EQUAL, Arguments: []*pb.Expression{field, lit}}}}
		wire.Operations = append(wire.Operations, &pb.Operation{Operation: &pb.Operation_Delete{Delete: &pb.Delete{Table: table, Predicate: e}}})
	}
	freeze := func(w *pb.ExecuteTransactionRequest) model.Request {
		t.Helper()
		r, err := model.FreezeRequest(ctx, model.Principal{Provider: "local", TenantID: "tenant", SubjectID: "subject"}, w)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	r := freeze(wire)
	checkCascadeReplacements(t, input, r, child)
	refuse := func(in integrity.SnapshotDeleteInput, request model.Request, op int, kind pb.ErrorKind) {
		t.Helper()
		got, err := integrity.CheckRequestDelete(ctx, in, request, op)
		if got != nil || errors.Details(err).GetKind() != kind {
			t.Fatalf("operation %d: want %v, got %v %v", op, kind, got, err)
		}
	}
	const invalid = pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT
	refuse(input, r, 1, invalid)
	for _, other := range []*pb.TableIdentifier{{Namespace: name.Namespace(), Name: name.Name() + "_other"}, {Namespace: "elsewhere", Name: name.Name()}, {Namespace: name.Namespace(), Name: "Parent"}} {
		undeclared := wire.CloneVT()
		undeclared.ReadSet = []*pb.TableIdentifier{table}
		undeclared.WriteSet = []*pb.TableIdentifier{other}
		// Exhaustion would win if the request reached dependency discovery.
		limited := input
		limited.Limits.Tables = 1
		refuse(limited, freeze(undeclared), 0, invalid)
	}
	mode := &pb.SetConstraintMode{Constraints: []*pb.ConstraintReference{{TableUuid: child.String(), ConstraintId: pending[0].Constraint()}}, Mode: pb.ConstraintMode_CONSTRAINT_MODE_IMMEDIATE}
	prior := wire.CloneVT()
	prior.WriteSet = append(prior.WriteSet, &pb.TableIdentifier{Namespace: "aaa", Name: "zzz"})
	prior.Operations[0] = &pb.Operation{Operation: &pb.Operation_ConstraintMode{ConstraintMode: mode}}
	refuse(input, freeze(prior), 1, invalid)
	// The same initial row state is still eligible after a read-only query, not after a mode change.
	q := &pb.QueryPlan{Select: []*pb.Projection{{Label: "one", Expression: wire.Operations[0].GetDelete().Predicate.GetCall().Arguments[1]}}}
	prior.Operations[0] = &pb.Operation{Operation: &pb.Operation_Query{Query: q}}
	for i := range 2 {
		request := r
		if i == 1 {
			request = freeze(prior)
		}
		got, err := integrity.CheckRequestDelete(ctx, input, request, i)
		want := []bool{i == 0, i == 1}
		if err != nil || len(got.Masks) != 2 || !slices.Equal(got.Masks[parent], want) || !slices.Equal(got.Masks[child], []bool{i == 1, i == 0}) || !slices.Equal(got.Deferred, pending) {
			t.Fatalf("typed delete %d: masks or pending checks differ: %v %v", i, got, err)
		}
		preview, err := integrity.PreviewRequestDelete(ctx, input, request, i)
		if err != nil || preview.Changed().Len() != 2 || !slices.Equal(preview.Observation.Deferred, pending) {
			t.Fatalf("typed delete %d: incomplete preview: %v %v", i, preview, err)
		}
		for id, expected := range map[model.TableID]int64{parent: int64(11 - i), child: int64(21 - i)} {
			clear(preview.Observation.Masks[id])
			rows, ok := preview.Changed().Get(id)
			if !ok || !rows.Schema.Equal(input.Relations[id].Schema) || rows.Survivors.NumRows() != 1 ||
				rows.Survivors.Wire().Rows[0].Values[0].GetInteger() != expected {
				t.Fatalf("typed delete %d: wrong survivor image for %s", i, id)
			}
		}
	}
	immediate := input
	s := input.Snapshot.Mutable()
	for n, tb := range s.Tables {
		if tb.GetID() != child {
			continue
		}
		m := tb.Mutable()
		for i, constraint := range m.Constraints {
			w := constraint.Wire()
			if w.Id == pending[0].Constraint() {
				w.InitiallyDeferred = false
				m.Constraints[i], err = model.FreezeConstraint(ctx, w)
				if err != nil {
					t.Fatal(err)
				}
			}
		}
		s.Tables[n] = m.Immutable()
	}
	immediate.Snapshot = s.Immutable()
	if p, err := integrity.PreviewRequestDelete(ctx, immediate, r, 0); p != nil || errors.Details(err).GetConstraintId() != pending[0].Constraint() {
		t.Fatalf("preview escaped a failed statement check: %v %v", p, err)
	}
	if got, err := integrity.CheckRequestDelete(ctx, immediate, r, 0); got != nil || errors.Details(err).GetConstraintId() != pending[0].Constraint() {
		t.Fatalf("request-derived immediate orphan not refused: %v %v", got, err)
	}
	wrong := input
	wrong.Target, wrong.Limits.Tables = child, 1
	refuse(wrong, r, 0, invalid)
	mismatch := input.Snapshot.Mutable()
	mismatched := mismatch.Tables[name]
	mismatch.Tables[name] = mismatched.SetName(model.NewTableName(name.Namespace(), "different"))
	wrong.Snapshot, wrong.Target = mismatch.Immutable(), parent
	refuse(wrong, r, 0, invalid)
	all := wire.CloneVT()
	all.Operations[0].GetDelete().Predicate = nil
	entire := input
	entire.Limits.Rows, entire.Limits.Work = 4, 4
	preview, err := integrity.PreviewRequestDelete(ctx, entire, freeze(all), 0)
	if err != nil || preview.Changed().Len() != 2 {
		t.Fatalf("all selected: missing changed tables: %v %v", preview, err)
	}
	for id, rows := range preview.Changed().All() {
		if err := preview.CheckSurvivors(ctx, id, rows); err != nil {
			t.Fatalf("changed empty table %s was refused: %v", id, err)
		}
		if b := rows.Survivors.Wire(); b.GetSchema() == nil || len(b.Schema.Columns) != 4 || len(b.Rows) != 0 {
			t.Fatalf("all selected: table %s lost its typed empty batch", id)
		}
	}
	over := input
	over.Limits.Rows = 1
	over.Relations = map[model.TableID]integrity.DeleteRelation{parent: input.Relations[parent], child: input.Relations[child]}
	changed := rel.Schema.Wire()
	changed.Fields[1].Type = &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_STRING}}
	rel.Schema, err = model.FreezeSchema(ctx, changed)
	if err != nil {
		t.Fatal(err)
	}
	over.Relations[child] = rel
	refuse(over, freeze(all), 0, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED)
	input.Direct = []bool{false, true}
	if got, err := integrity.CheckRequestDelete(ctx, input, r, 0); got != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
		t.Fatalf("caller selection must not override typed DELETE: %v %v", got, err)
	}
	return r
}
