package compile_test

import (
	"strings"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/engine"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
)

// TestForeignRows checks the orphan and RESTRICT scans, including action selection and refusal of missing
// inputs even with no child rows. A self-delete mask must explicitly cover every input position.
// Both images of a paired self-update must match the schema even when empty. No failed compilation may
// expose executable SQL or arguments.
func TestForeignRows(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	const fid, pid = "00000000-0000-4000-8000-000000000007", "00000000-0000-4000-8000-000000000008"
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	s, err := model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{{Id: 7, Name: "k", Type: typ, Required: true}}})
	if err != nil {
		t.Fatal(err)
	}
	parent := model.Table{ID: model.TableID{2}, Schema: s, Metadata: model.ObjectRef{Location: "parent"}}
	child := model.Table{ID: model.TableID{1}, Schema: s, Metadata: model.ObjectRef{Location: "child"}}
	fk := &pb.ForeignKeyConstraint{ChildFieldIds: []int32{7}, ParentTableUuid: parent.ID.String(), ParentConstraintId: pid, OnUpdate: pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION, OnDelete: pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION}
	freeze := func(w *pb.Constraint) model.Constraint {
		t.Helper()
		v, err := model.FreezeConstraint(ctx, w)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	child.Constraints = []model.Constraint{freeze(&pb.Constraint{Id: fid, Name: "fk", Definition: &pb.Constraint_ForeignKey{ForeignKey: fk}})}
	parent.Constraints = []model.Constraint{freeze(&pb.Constraint{Id: pid, Name: "pk", Definition: &pb.Constraint_PrimaryKey{PrimaryKey: &pb.KeyConstraint{FieldIds: []int32{7}}}})}
	batch := func(null bool, label string) model.Batch {
		t.Helper()
		w := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: label, Type: typ}}}}
		if null {
			w.Rows = []*pb.Row{{Values: []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Null{Null: &pb.Null{}}}}}}
		}
		b, err := model.FreezeBatch(ctx, w)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	c, err := compile.New(ctx, compile.Limits{Depth: 2, Nodes: 5})
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name                              string
		childNull, parentNull, wrongLabel bool
		mode                              string
		restrict, paired                  bool
		marked                            bool
		selfUpdate                        bool
		edgeScan                          bool
		mask                              []bool
		want                              pb.ErrorKind
	}{
		{name: "Success: typed empty child and parent"},
		{name: "Success: typed empty cascade edges", edgeScan: true},
		{name: "Error: cascade comparison charges depth two", edgeScan: true, mode: "depth", want: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{name: "Error: nil compiler cannot emit edges", edgeScan: true, mode: "nil", want: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{name: "Error: zero compiler cannot emit edges", edgeScan: true, mode: "zero", want: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{name: "Error: zero edge bound is not unlimited", edgeScan: true, mode: "no-bound", want: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{name: "Error: cascade does not excuse a required child NULL", edgeScan: true, childNull: true, want: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{name: "Error: cascade does not excuse a required parent NULL", edgeScan: true, parentNull: true, want: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{name: "Error: different parent schema is not an empty edge set", edgeScan: true, wrongLabel: true, want: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{name: "Error: FK cannot excuse required child NULL", childNull: true, want: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{name: "Error: FK cannot excuse required parent NULL", parentNull: true, want: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{name: "Error: parent schema mismatch even with empty child", wrongLabel: true, want: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{name: "Error: missing parent batch", mode: "missing", want: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{name: "Error: uninitialized compiler", mode: "zero", want: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{name: "Error: nil compiler", mode: "nil", want: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{name: "Error: component exceeds traversal depth", mode: "depth", want: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{name: "Success: restrict counts references rather than orphans", restrict: true},
		{name: "Error: restrict requires deleted rows", restrict: true, mode: "missing", want: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{name: "Error: update action alone cannot restrict deletion", restrict: true, mode: "update", want: pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{name: "Error: restrict refuses self reference", restrict: true, mode: "self", want: pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{name: "Success: marked self delete on empty input", restrict: true, mode: "self", marked: true, mask: []bool{}},
		{name: "Error: absent mask on typed empty input", restrict: true, mode: "self", marked: true, want: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{name: "Error: mask has an extra row", restrict: true, mode: "self", marked: true, mask: []bool{false}, want: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{name: "Success: restrict update with empty paired images", paired: true},
		{name: "Success: paired self update binds both typed empty images", mode: "self", paired: true, selfUpdate: true},
		{name: "Error: paired self update checks old image label before execution", mode: "self", paired: true, selfUpdate: true, wrongLabel: true, want: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{name: "Error: update requires an actual after batch", paired: true, mode: "after", want: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{name: "Error: empty new images must still use the parent schema", paired: true, mode: "after-label", want: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{name: "Error: delete action alone cannot restrict update", paired: true, mode: "delete", want: pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
	}
	for _, test := range tests {
		label := "k"
		if test.wrongLabel {
			label = "other"
		}
		probe := c
		a := compile.ForeignRowsArgs{Key: model.NewConstraintKey(child.ID, fid), Child: child.Immutable(), Parent: parent.Immutable(), Children: batch(test.childNull, "k"), Parents: batch(test.parentNull, label)}
		switch test.mode {
		case "missing":
			a.Parents = model.Batch{}
		case "nil":
			probe = nil
		case "zero":
			probe = &compile.Compiler{}
		case "depth":
			probe, err = compile.New(ctx, compile.Limits{Depth: 1, Nodes: 3})
			if err != nil {
				t.Fatal(err)
			}
		}
		var stmt engine.Statement
		resultLabel := "orphan_rows"
		if test.edgeScan {
			rel := child
			rule := child.Constraints[0].Wire()
			rule.GetForeignKey().OnDelete = pb.ReferenceAction_REFERENCE_ACTION_CASCADE
			rel.Constraints = []model.Constraint{freeze(rule)}
			a.Child = rel.Immutable()
			limit := 1
			if test.mode == "no-bound" {
				limit = 0
			}
			stmt, err = probe.CascadeDeleteEdges(ctx, a, limit)
		} else if test.restrict || test.paired {
			rel := child
			rule := child.Constraints[0].Wire()
			action := rule.GetForeignKey()
			action.OnDelete = pb.ReferenceAction_REFERENCE_ACTION_RESTRICT
			if test.mode == "update" || test.paired && test.mode != "delete" {
				action.OnDelete, action.OnUpdate = pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION, pb.ReferenceAction_REFERENCE_ACTION_RESTRICT
			}
			if test.mode == "self" {
				action.ParentTableUuid = child.ID.String()
			}
			rel.Constraints = []model.Constraint{freeze(rule)}
			if test.mode == "self" {
				rel.Constraints = append(rel.Constraints, parent.Constraints[0])
				a.Parent = rel.Immutable()
			}
			if test.selfUpdate {
				stmt, err = probe.SelfRestrictUpdateRows(ctx, compile.SelfUpdateArgs{Key: a.Key, Table: rel.Immutable(), Before: a.Parents, After: a.Children})
			} else if test.marked {
				stmt, err = probe.SelfRestrictDeleteRows(ctx, compile.SelfDeleteArgs{Key: a.Key, Table: rel.Immutable(), Before: a.Children, Deleted: test.mask})
			} else if test.paired {
				after := a.Parents
				switch test.mode {
				case "after":
					after = model.Batch{}
				case "after-label":
					after = batch(false, "not-a-parent-column")
				}
				stmt, err = probe.RestrictUpdateRows(ctx, compile.RestrictUpdateArgs{Key: a.Key, Child: rel.Immutable(), Parent: a.Parent, References: a.Children, Before: a.Parents, After: after})
			} else {
				stmt, err = probe.RestrictDeleteRows(ctx, compile.RestrictDeleteArgs{Key: a.Key, Child: rel.Immutable(), Parent: a.Parent, References: a.Children, Deleted: a.Parents})
			}
			resultLabel = "referencing_rows"
		} else {
			stmt, err = probe.ForeignKeyRows(ctx, a)
		}
		if test.want != 0 {
			if errors.Details(err).GetKind() != test.want || stmt.Query.IsSafe() || stmt.Args.Len() != 0 || stmt.Result.Wire() != nil {
				t.Errorf("%s: statement or wrong refusal %v", test.name, err)
			}
			continue
		}
		cols := stmt.Result.Wire().GetColumns()
		if test.edgeScan {
			if err != nil || !stmt.Query.IsSafe() || len(cols) != 2 || cols[0].Label != "parent_pos" || cols[1].Label != "child_pos" {
				t.Errorf("%s: edge schema %v: %v", test.name, cols, err)
			}
			continue
		}
		if err != nil || !stmt.Query.IsSafe() || strings.Contains(stmt.Query.String(), "COLLATE") || len(cols) != 1 || cols[0].Label != resultLabel || cols[0].Type.GetPrimitive() != pb.PrimitiveType_PRIMITIVE_TYPE_INT64 {
			t.Errorf("%s: SQL %q result %v: %v", test.name, stmt.Query.String(), cols, err)
		}
	}
}
