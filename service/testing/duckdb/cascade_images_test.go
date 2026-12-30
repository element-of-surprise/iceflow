package duckdb_test

import (
	"slices"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/integrity"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
)

// TestMaterializedCascadeImages checks an alternating four-row cycle across two tables. Two opposite direct roots
// reduce the required depth but still charge both roots and every reached edge. With no roots, all matching
// pairs still count against the scan limit even though traversal selects no rows. With all rows selected directly,
// every matching edge costs work but none requires a hop. Adjacent roots at the same row offset in different
// tables both count and leave two hops to the farthest row. Distinct foreign keys matching the same pairs consume
// separate scan and traversal budgets without selecting extra rows. Success and refusal preserve the direct masks;
// neither returned mask shares writable rows with the other result or an input. No native mutation runs.
func TestMaterializedCascadeImages(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := openMemory(t)
	c, err := compile.New(ctx, compile.Limits{Nodes: 3, Depth: 2})
	if err != nil {
		t.Fatal(err)
	}
	a, b := model.TableID{1}, model.TableID{2}
	keys := map[model.TableID]string{a: "00000000-0000-4000-8000-000000000001", b: "00000000-0000-4000-8000-000000000003"}
	fks := map[model.TableID]string{a: "00000000-0000-4000-8000-000000000002", b: "00000000-0000-4000-8000-000000000004"}
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	schema, err := model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{{Id: 1, Name: "id", Type: typ}, {Id: 2, Name: "parent", Type: typ}}})
	if err != nil {
		t.Fatal(err)
	}
	image := func(id, parent model.TableID, values [][2]int64) integrity.DeleteImage {
		t.Helper()
		table := model.Table{ID: id, Metadata: model.ObjectRef{Location: "fixture/" + id.String()}, Schema: schema}
		for _, rule := range []*pb.Constraint{
			{Id: keys[id], Name: "key", Definition: &pb.Constraint_Unique{Unique: &pb.KeyConstraint{FieldIds: []int32{1}}}},
			{Id: fks[id], Name: "fk", Definition: &pb.Constraint_ForeignKey{ForeignKey: &pb.ForeignKeyConstraint{ChildFieldIds: []int32{2}, ParentTableUuid: parent.String(), ParentConstraintId: keys[parent], OnDelete: pb.ReferenceAction_REFERENCE_ACTION_CASCADE, OnUpdate: pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION}}},
		} {
			f, err := model.FreezeConstraint(ctx, rule)
			if err != nil {
				t.Fatal(err)
			}
			table.Constraints = append(table.Constraints, f)
		}
		wire := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "id", Type: typ}, {Label: "parent", Type: typ}}}}
		for _, pair := range values {
			row := &pb.Row{}
			for _, v := range pair {
				s := &pb.Scalar{Type: typ, Value: &pb.Scalar_Integer{Integer: v}}
				if v < 0 {
					s.Value = &pb.Scalar_Null{Null: &pb.Null{}}
				}
				row.Values = append(row.Values, s)
			}
			wire.Rows = append(wire.Rows, row)
		}
		before, err := model.FreezeBatch(ctx, wire)
		if err != nil {
			t.Fatal(err)
		}
		return integrity.DeleteImage{Table: table.Immutable(), Before: before, Direct: make([]bool, len(values))}
	}
	left := image(a, b, [][2]int64{{10, 21}, {11, -1}, {12, 20}})
	right := image(b, a, [][2]int64{{20, 10}, {21, 12}, {22, 11}})
	left.Direct[0] = true
	l := integrity.DeleteLink{Key: model.NewConstraintKey(a, fks[a]), Parent: b}
	r := integrity.DeleteLink{Key: model.NewConstraintKey(b, fks[b]), Parent: a}
	const invalid = pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT
	const full = pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED
	tests := []struct {
		name, mode string
		kind       pb.ErrorKind
	}{
		{"Success: alternating cycle with exact bounds", "", 0}, {"Success: opposite rule order", "reverse", 0},
		{"Success: disconnected parent reaches its child only", "branch", 0},
		{"Success: root in the right table reaches an entirely indirect left mask", "right-root", 0},
		{"Success: no direct roots returns an all-false mask for each table", "no-roots", 0},
		{"Error: no roots does not waive the scan bound", "no-roots-edges", full},
		{"Success: every row is a root and no hop is needed", "all-roots", 0},
		{"Error: edges between direct roots still consume work", "all-roots-work", full},
		{"Success: two opposite roots reach the cycle in one hop", "opposite", 0},
		{"Error: both root selections count even when reached by back edges", "opposite-work", full},
		{"Error: two opposite roots still need one hop", "opposite-depth", full},
		{"Success: adjacent roots at offset zero in different tables", "adjacent", 0},
		{"Error: one hop from adjacent roots misses the farthest row", "adjacent-depth", full},
		{"Error: adjacent roots count separately across tables", "adjacent-work", full},
		{"Success: two distinct rules match the same child positions", "parallel", 0},
		{"Error: parallel rule matches each cost scan edges", "parallel-edges", full},
		{"Error: reached parallel edges each cost work", "parallel-work", full},
		{"Error: the same rule cannot be supplied twice", "duplicate-rule", invalid},
		{"Error: total image row bound", "inputs", full}, {"Error: globally tight edge bound", "edges", full},
		{"Error: global selected row bound", "rows", full}, {"Error: global work includes closing cycle", "work", full},
		{"Error: third hop exceeds depth", "depth", full}, {"Error: role image missing", "missing", invalid},
		{"Error: different table returned under same ID", "swap", invalid}, {"Error: unreferenced extra image", "extra", invalid},
		{"Error: declared self parent disagrees with stored cross-table rule", "parent", pb.ErrorKind_ERROR_KIND_INVALID_CONSTRAINT},
	}
	for _, test := range tests {
		in := integrity.DeleteImagesInput{Database: db, Compiler: c, Images: map[model.TableID]integrity.DeleteImage{a: left, b: right}, Rules: []integrity.DeleteLink{l, r}, InputRows: 6, Edges: 5, Rows: 4, Work: 5, Depth: 3}
		wantA, wantB := []bool{true, false, true}, []bool{true, true, false}
		switch test.mode {
		case "right-root":
			x, y := left, right
			x.Direct, y.Direct = []bool{false, false, false}, []bool{true, false, false}
			in.Images[a], in.Images[b] = x, y
		case "parallel", "parallel-edges", "parallel-work":
			child := right
			table := child.Table.Mutable()
			wire := table.Constraints[1].Wire()
			wire.Id, wire.Name = "00000000-0000-4000-8000-000000000007", "also_fk"
			fk, err := model.FreezeConstraint(ctx, wire)
			if err != nil {
				t.Fatal(err)
			}
			table.Constraints = append(table.Constraints, fk)
			child.Table = table.Immutable()
			in.Images[b] = child
			in.Rules = append(in.Rules, integrity.DeleteLink{Key: model.NewConstraintKey(b, fk.ID()), Parent: a})
			in.Edges, in.Work = 8, 7
			if test.mode == "parallel-edges" {
				in.Edges--
			}
			if test.mode == "parallel-work" {
				in.Work--
			}
		case "duplicate-rule":
			in.Rules = append(in.Rules, r)
		case "all-roots", "all-roots-work":
			for id, im := range in.Images {
				im.Direct = []bool{true, true, true}
				in.Images[id] = im
			}
			wantA, wantB = []bool{true, true, true}, []bool{true, true, true}
			in.Rows, in.Work, in.Depth = 6, 11, 0
			if test.mode == "all-roots-work" {
				in.Work--
			}
		case "no-roots", "no-roots-edges":
			root := left
			root.Direct = []bool{false, false, false}
			in.Images[a] = root
			in.Rows, in.Work, in.Depth = 1, 1, 0
			wantA, wantB = []bool{false, false, false}, []bool{false, false, false}
			if test.mode == "no-roots-edges" {
				in.Edges--
			}
		case "opposite", "opposite-work", "opposite-depth":
			root := left
			root.Direct = []bool{true, false, true}
			in.Images[a] = root
			in.Work, in.Depth = 6, 1
			if test.mode == "opposite-work" {
				in.Work--
			}
			if test.mode == "opposite-depth" {
				in.Depth--
			}
		case "adjacent", "adjacent-depth", "adjacent-work":
			root := right
			root.Direct = []bool{true, false, false}
			in.Images[b] = root
			in.Work, in.Depth = 6, 2
			if test.mode == "adjacent-depth" {
				in.Depth--
			}
			if test.mode == "adjacent-work" {
				in.Work--
			}
		case "branch":
			root := left
			root.Direct = []bool{false, true, false}
			in.Images[a] = root
			wantA, wantB = []bool{false, true, false}, []bool{false, false, true}
		case "reverse":
			slices.Reverse(in.Rules)
		case "inputs":
			in.InputRows--
		case "edges":
			in.Edges--
		case "rows":
			in.Rows--
		case "work":
			in.Work--
		case "depth":
			in.Depth--
		case "missing":
			delete(in.Images, b)
		case "swap":
			in.Images[a] = right
		case "extra":
			in.Images[model.TableID{3}] = left
		case "parent":
			in.Rules[0].Parent = a
		}
		direct := make(map[model.TableID][]bool, len(in.Images))
		for id, im := range in.Images {
			direct[id] = slices.Clone(im.Direct)
		}
		got, err := integrity.CascadeDeleteMasks(ctx, in)
		checkDirect := func() {
			t.Helper()
			for id, mask := range direct {
				if !slices.Equal(in.Images[id].Direct, mask) {
					t.Fatalf("%s: changed direct mask for %v: got %v, want %v", test.name, id, in.Images[id].Direct, mask)
				}
			}
		}
		checkDirect()
		if test.kind != 0 {
			if got != nil || errors.Details(err).GetKind() != test.kind {
				t.Errorf("%s: partial masks or wrong refusal: %v %v", test.name, got, err)
			}
			continue
		}
		if err != nil || len(got) != 2 || !slices.Equal(got[a], wantA) || !slices.Equal(got[b], wantB) {
			t.Fatalf("%s: masks %v: %v", test.name, got, err)
		}
		for i := range got[a] {
			got[a][i] = !got[a][i]
		}
		if !slices.Equal(got[b], wantB) {
			t.Fatalf("%s: changing the left result changed the right mask", test.name)
		}
		checkDirect()
		for i := range got[b] {
			got[b][i] = !got[b][i]
		}
		checkDirect()
	}
	third := model.TableID{3}
	checks := model.Table{ID: third, Name: model.NewTableName("test", "checks")}
	for i, action := range []pb.ReferenceAction{pb.ReferenceAction_REFERENCE_ACTION_RESTRICT, pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION} {
		id := []string{"00000000-0000-4000-8000-000000000005", "00000000-0000-4000-8000-000000000006"}[i]
		parent := []model.TableID{b, a}[i]
		fk := &pb.ForeignKeyConstraint{ChildFieldIds: []int32{2}, ParentTableUuid: parent.String(), ParentConstraintId: keys[parent], OnDelete: action, OnUpdate: action}
		f, err := model.FreezeConstraint(ctx, &pb.Constraint{Id: id, Name: []string{"restrict", "later"}[i], Definition: &pb.Constraint_ForeignKey{ForeignKey: fk}})
		if err != nil {
			t.Fatal(err)
		}
		checks.Constraints = append(checks.Constraints, f)
	}
	base := model.CatalogSnapshot{Tables: map[model.TableName]model.ImTable{checks.Name: checks.Immutable()}}
	unrelated := model.Table{Name: model.NewTableName("test", "unrelated"), ID: model.TableID{4}}
	base.Tables[unrelated.Name] = unrelated.Immutable()
	for _, tb := range []model.ImTable{left.Table, right.Table} {
		name := model.NewTableName("test", tb.GetID().String())
		tb = tb.SetName(name)
		base.Tables[name] = tb.SetSchema(model.Schema{})
	}
	request := integrity.SnapshotDeleteInput{Snapshot: base.Immutable(), Target: a, Direct: left.Direct, Compiler: c, Database: db,
		Relations: map[model.TableID]integrity.DeleteRelation{a: {Schema: schema, Before: left.Before}, b: {Schema: schema, Before: right.Before}, third: {Schema: schema, Before: left.Before}},
		Limits:    integrity.DeleteSelectionLimits{Tables: 4, Definitions: 6, Participants: 3, TableDepth: 1, InputRows: 9, Rows: 4, Edges: 5, Work: 5, RowDepth: 3}}
	selected, err := integrity.SelectSnapshotDeletes(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	if len(selected.Masks) != 3 || !slices.Equal(selected.Masks[a], []bool{true, false, true}) || !slices.Equal(selected.Masks[b], []bool{true, true, false}) || !slices.Equal(selected.Masks[third], []bool{false, false, false}) {
		t.Fatalf("discovered cascade masks: %v", selected.Masks)
	}
	wantRules := []integrity.DeleteRule{
		{Key: l.Key, Parent: b, Action: pb.ReferenceAction_REFERENCE_ACTION_CASCADE}, {Key: r.Key, Parent: a, Action: pb.ReferenceAction_REFERENCE_ACTION_CASCADE},
		{Key: model.NewConstraintKey(third, checks.Constraints[0].ID()), Parent: b, Action: pb.ReferenceAction_REFERENCE_ACTION_RESTRICT},
		{Key: model.NewConstraintKey(third, checks.Constraints[1].ID()), Parent: a, Action: pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION},
	}
	if !slices.Equal(selected.Rules, wantRules) {
		t.Fatalf("remaining inbound obligations: got %v want %v", selected.Rules, wantRules)
	}
	request.Direct = []bool{false, true, false}
	request.Limits.Rows, request.Limits.Work, request.Limits.RowDepth = 2, 2, 1
	for _, limit := range []string{"exact", "tables", "definitions", "participants", "table depth", "input rows", "rows", "edges", "work", "row depth"} {
		probe := request
		switch limit {
		case "tables":
			probe.Limits.Tables--
		case "definitions":
			probe.Limits.Definitions--
		case "participants":
			probe.Limits.Participants--
		case "table depth":
			probe.Limits.TableDepth--
		case "input rows":
			probe.Limits.InputRows--
		case "rows":
			probe.Limits.Rows--
		case "edges":
			probe.Limits.Edges--
		case "work":
			probe.Limits.Work--
		case "row depth":
			probe.Limits.RowDepth--
		}
		got, err := integrity.SelectSnapshotDeletes(ctx, probe)
		if limit == "exact" {
			if err != nil || !slices.Equal(got.Masks[a], probe.Direct) || !slices.Equal(got.Masks[b], []bool{false, false, true}) || !slices.Equal(got.Rules, wantRules) {
				t.Fatalf("exact asymmetric limits: %v %v", got, err)
			}
		} else if d := errors.Details(err); got != nil || d.GetKind() != full || !d.GetPermanent() {
			t.Errorf("short %s: %v %v", limit, got, err)
		}
	}
	delete(request.Relations, third)
	if got, err := integrity.SelectSnapshotDeletes(ctx, request); got != nil || errors.Details(err).GetKind() != invalid {
		t.Fatalf("missing check-only image: %v %v", got, err)
	}
}
