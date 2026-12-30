package integrity

import (
	"fmt"
	"maps"
	"slices"
	"testing"
	"time"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/tableio"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// discoveryEdge identifies one inbound fixture FK; each participating table also owns one distinct UNIQUE key.
type discoveryEdge struct {
	child, parent byte
	action        pb.ReferenceAction
}

// TestValidatorPlan contrasts DELETE's transitive writers with UPDATE's outgoing parent and inbound check-only child.
func TestValidatorPlan(t *testing.T) {
	t.Parallel()
	a := captureSource(t)
	wire := a.Request.Wire()
	wire.Operations = wire.Operations[:1]
	single, err := model.FreezeRequest(t.Context(), a.Request.Principal(), wire)
	if err != nil {
		t.Fatal(err)
	}
	child := &pb.TableIdentifier{Namespace: "test", Name: "1"}
	value := &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 1}}}}
	up := &pb.Update{Table: child, Assignments: []*pb.Assignment{{FieldId: 1, Value: value}}}
	wire.WriteSet, wire.Operations = []*pb.TableIdentifier{child}, []*pb.Operation{{Operation: &pb.Operation_Update{Update: up}}}
	update, err := model.FreezeRequest(t.Context(), a.Request.Principal(), wire)
	if err != nil {
		t.Fatal(err)
	}
	wire.Operations = append(wire.Operations, wire.Operations[0])
	repeated, err := model.FreezeRequest(t.Context(), a.Request.Principal(), wire)
	if err != nil {
		t.Fatal(err)
	}
	mode := &pb.SetConstraintMode{Mode: pb.ConstraintMode_CONSTRAINT_MODE_DEFERRED,
		Constraints: []*pb.ConstraintReference{{TableUuid: model.TableID{4}.String(), ConstraintId: discoveryID(4)}}}
	wire.Operations = append(wire.Operations, &pb.Operation{Operation: &pb.Operation_ConstraintMode{ConstraintMode: mode}})
	withMode, err := model.FreezeRequest(t.Context(), a.Request.Principal(), wire)
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name        string
		req         model.Request
		constraints int
		writes      []model.TableID
		want        errors.Type
	}{
		{"Success: delete cascades from parent to child", single, 7, []model.TableID{{1}, {3}}, errors.TypeUnknown},
		{"Success: update reads parent without writing it", update, 7, []model.TableID{{1}}, errors.TypeUnknown},
		{"Success: two deletes of the same target", a.Request, 7, []model.TableID{{1}, {3}}, errors.TypeUnknown},
		{"Success: two updates of the same target", repeated, 7, []model.TableID{{1}}, errors.TypeUnknown},
		{"Error: cannot omit a trailing mode change", withMode, 7, nil, errors.TypeUnsupportedOperation},
		{"Error: catalog definition bound exceeded", single, 6, nil, errors.TypeResourceExhausted},
	} {
		v := Validator{args: NewArgs{Limits: Limits{Dependencies: 4, Constraints: test.constraints, CascadeDepth: 1}}}
		sets, err := v.Plan(t.Context(), PlanArgs{Base: a.Snapshot, Request: test.req})
		if test.want != errors.TypeUnknown {
			if errors.Type(errors.Details(err).GetKind()) != test.want || sets.Reads.Len()+sets.Writes.Len()+sets.Definitions.Len() != 0 {
				t.Fatalf("%s: wrong refusal or partial plan: %v", test.name, err)
			}
			continue
		}
		if err != nil || !slices.Equal(sets.Reads.Copy(), []model.TableID{{1}, {2}, {3}}) {
			t.Fatalf("%s: unexpected reads or error: %v", test.name, err)
		}
		if !slices.Equal(sets.Writes.Copy(), test.writes) || sets.Definitions.Len() != 3 {
			t.Fatalf("%s: wrong writers or definition inventory", test.name)
		}
		for _, id := range sets.Reads.All() {
			if _, ok := sets.Definitions.Get(id); !ok {
				t.Fatalf("%s: missing definition digest for %s", test.name, id)
			}
		}
	}
}

// discoveryID formats a constraint UUID from a fixture-local ordinal.
func discoveryID(n int) string { return fmt.Sprintf("00000000-0000-4000-8000-%012d", n) }

// TestValidatorPlanModes binds explicit UPDATE mode references without applying a mode or checking rows.
func TestValidatorPlanModes(t *testing.T) {
	t.Parallel()
	a := captureSource(t)
	wire := a.Request.Wire()
	base := discoverySnapshot(t, 3, nil)
	base.ID = a.Snapshot.GetID()
	table := wire.WriteSet[0]
	name := model.NewTableName(table.Namespace, table.Name)
	stored := base.Tables[name]
	mutable := stored.Mutable()
	rule := mutable.Constraints[0].Wire()
	rule.Id, rule.Name, rule.Deferrable = discoveryID(4), "defer_key", true
	deferrable, err := model.FreezeConstraint(t.Context(), rule)
	if err != nil {
		t.Fatal(err)
	}
	mutable.Constraints = append(mutable.Constraints, deferrable)
	base.Tables[name] = mutable.Immutable()
	id := model.TableID{3}
	col := &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 1}}
	value := &pb.Expression{Node: &pb.Expression_Column{Column: col}}
	up := &pb.Update{Table: table, Assignments: []*pb.Assignment{{FieldId: 1, Value: value}}}
	v := Validator{args: NewArgs{Limits: Limits{Dependencies: 3, Constraints: 4, CascadeDepth: 1}}}
	tests := []struct {
		name  string
		table model.TableID
		rule  string
		mode  pb.ConstraintMode
		want  errors.Type
	}{
		{"Success: explicit immediate rule on the sole writer", id, discoveryID(3), pb.ConstraintMode_CONSTRAINT_MODE_IMMEDIATE, errors.TypeUnknown},
		{"Success: defer an eligible local rule", id, discoveryID(4), pb.ConstraintMode_CONSTRAINT_MODE_DEFERRED, errors.TypeUnknown},
		{"Error: rule belongs to another table", model.TableID{2}, discoveryID(2), pb.ConstraintMode_CONSTRAINT_MODE_IMMEDIATE, errors.TypeInvalidArgument},
		{"Error: absent local rule", id, discoveryID(5), pb.ConstraintMode_CONSTRAINT_MODE_IMMEDIATE, errors.TypeInvalidConstraint},
		{"Error: non-deferrable local rule", id, discoveryID(3), pb.ConstraintMode_CONSTRAINT_MODE_DEFERRED, errors.TypeInvalidConstraint},
	}
	for _, test := range tests {
		mode := &pb.SetConstraintMode{Mode: test.mode, Constraints: []*pb.ConstraintReference{{TableUuid: test.table.String(), ConstraintId: test.rule}}}
		wire.Operations = []*pb.Operation{{Operation: &pb.Operation_Update{Update: up}}, {Operation: &pb.Operation_ConstraintMode{ConstraintMode: mode}}}
		req, err := model.FreezeRequest(t.Context(), a.Request.Principal(), wire)
		if err != nil {
			t.Fatal(err)
		}
		sets, err := v.Plan(t.Context(), PlanArgs{Base: base.Immutable(), Request: req})
		if test.want != errors.TypeUnknown {
			if err == nil || errors.Type(errors.Details(err).GetKind()) != test.want || sets.Reads.Len()+sets.Writes.Len()+sets.Definitions.Len() != 0 {
				t.Errorf("%s: wrong refusal or partial plan: %v", test.name, err)
			}
			continue
		}
		_, found := sets.Definitions.Get(id)
		if err != nil || !slices.Equal(sets.Reads.Copy(), []model.TableID{id}) || !slices.Equal(sets.Writes.Copy(), []model.TableID{id}) || !found {
			t.Errorf("%s: wrong participants or missing rule digest: %v", test.name, err)
		}
	}
}

// TestValidatorPlanModeSequences checks the existing ordered writers' mode-bearing shapes and read declarations.
func TestValidatorPlanModeSequences(t *testing.T) {
	t.Parallel()
	a := captureSource(t)
	wire := a.Request.Wire()
	base := discoverySnapshot(t, 3, nil)
	base.ID = a.Snapshot.GetID()
	table := wire.WriteSet[0]
	id := model.TableID{3}
	mode := &pb.SetConstraintMode{Mode: pb.ConstraintMode_CONSTRAINT_MODE_IMMEDIATE,
		Constraints: []*pb.ConstraintReference{{TableUuid: id.String(), ConstraintId: discoveryID(3)}}}
	change := &pb.Operation{Operation: &pb.Operation_ConstraintMode{ConstraintMode: mode}}
	del := wire.Operations[0]
	col := &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 1}}}}
	up := &pb.Operation{Operation: &pb.Operation_Update{Update: &pb.Update{Table: table, Assignments: []*pb.Assignment{{FieldId: 1, Value: col}}}}}
	appendOp := func(src *pb.DataSource) *pb.Operation {
		return &pb.Operation{Operation: &pb.Operation_Append{Append: &pb.Append{Table: table, Source: src}}}
	}
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_STRING}}
	rows := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "value", Type: typ}}}}
	inline := appendOp(&pb.DataSource{Source: &pb.DataSource_Rows{Rows: rows}})
	scan := &pb.Relation{Source: &pb.Relation_Table{Table: &pb.Scan{Table: table}}}
	query := &pb.QueryPlan{From: scan, Select: []*pb.Projection{{Expression: col}}}
	copyRows := appendOp(&pb.DataSource{Source: &pb.DataSource_Query{Query: query}})
	v := Validator{args: NewArgs{Limits: Limits{Dependencies: 3, Constraints: 3, CascadeDepth: 1}}}
	tests := []struct {
		name    string
		ops     []*pb.Operation
		read    bool
		wantErr bool
	}{
		{"Success: switch between deletes", []*pb.Operation{del, change, del}, false, false},
		{"Success: switch between delete and update", []*pb.Operation{del, change, up}, false, false},
		{"Success: switch after inline append", []*pb.Operation{inline, change}, false, false},
		{"Success: append from declared overlay reader", []*pb.Operation{copyRows, change}, true, false},
		{"Error: mode cannot hide undeclared query read", []*pb.Operation{copyRows, change}, false, true},
		{"Success: switch after the only delete", []*pb.Operation{del, change}, false, false},
	}
	for _, test := range tests {
		wire.ReadSet = nil
		if test.read {
			wire.ReadSet = []*pb.TableIdentifier{table}
		}
		wire.Operations = test.ops
		req, err := model.FreezeRequest(t.Context(), a.Request.Principal(), wire)
		if err != nil {
			t.Fatalf("%s: %v", test.name, err)
		}
		sets, err := v.Plan(t.Context(), PlanArgs{Base: base.Immutable(), Request: req})
		if test.wantErr {
			if err == nil || sets.Reads.Len()+sets.Writes.Len()+sets.Definitions.Len() != 0 {
				t.Errorf("%s: returned partial or successful plan", test.name)
			}
			continue
		}
		_, found := sets.Definitions.Get(id)
		if err != nil || !slices.Equal(sets.Reads.Copy(), []model.TableID{id}) || !slices.Equal(sets.Writes.Copy(), []model.TableID{id}) || !found {
			t.Errorf("%s: wrong participants or missing rule digest: %v", test.name, err)
		}
	}
}

// TestUnionTables compares every pair of subsets of four ordered UUIDs against set union, including unequal tails,
// and checks that an already complete nonempty set supplies the union's storage.
func TestUnionTables(t *testing.T) {
	t.Parallel()
	ids := []model.TableID{{1}, {1, 1}, {1, 1, 1}, {2}}
	subset := func(mask int) []model.TableID {
		var out []model.TableID
		for i, id := range ids {
			if mask&(1<<i) != 0 {
				out = append(out, id)
			}
		}
		return out
	}
	for x := range 1 << len(ids) {
		for y := range 1 << len(ids) {
			left, right := subset(x), subset(y)
			got, want := unionTables(left, right), subset(x|y)
			if !slices.Equal(got, want) {
				t.Fatalf("masks %04b and %04b: got %v, want %v", x, y, got, want)
			}
			if x != y && len(got) > 0 && ((x|y == x && &got[0] != &left[0]) || (x|y == y && &got[0] != &right[0])) {
				t.Fatalf("masks %04b and %04b: copied an already complete set", x, y)
			}
		}
	}
}

// TestUnionSparseTables checks insertion gaps at either boundary and after a matched prefix in both argument orders.
func TestUnionSparseTables(t *testing.T) {
	t.Parallel()
	var large []model.TableID
	for i := 2; i <= 128; i += 2 {
		large = append(large, model.TableID{byte(i)})
	}
	for _, test := range []struct {
		name string
		keys []model.TableID
	}{
		{"Success: existing scattered keys", []model.TableID{{2}, {64}, {128}}},
		{"Success: missing on both sides", []model.TableID{{1}, {64}, {129}}},
		{"Success: missing between two matches", []model.TableID{{4}, {65}, {126}}},
		{"Success: missing after matching final key", []model.TableID{{126}, {128}, {129}}},
	} {
		all := slices.Concat(large, test.keys)
		slices.SortFunc(all, model.TableID.Compare)
		want := slices.Compact(all)
		for _, got := range [][]model.TableID{unionTables(large, test.keys), unionTables(test.keys, large)} {
			if !slices.Equal(got, want) || len(want) == len(large) && &got[0] != &large[0] {
				t.Fatalf("%s: wrong union or subset storage: %v", test.name, got)
			}
		}
	}
}

// BenchmarkUnionTables measures combining independently sorted writer dependencies with overlapping or disjoint ranges.
func BenchmarkUnionTables(b *testing.B) {
	for _, test := range []struct {
		name        string
		step, shift int
		alternates  bool
		want        int
	}{
		{"identical", 1, 0, false, 4096}, {"interleaved", 2, 1, false, 8192}, {"nonprefix-subset", 1, 0, true, 4096},
		{"separate-ranges", 1, 4096, false, 8192},
	} {
		b.Run(test.name, func(b *testing.B) {
			x := make([]model.TableID, 4096)
			var y []model.TableID
			for i := range x {
				n := test.step * i
				x[i] = model.TableID{byte(n >> 8), byte(n)}
				if !test.alternates || i%2 == 1 {
					n += test.shift
					y = append(y, model.TableID{byte(n >> 8), byte(n)})
				}
			}
			b.ReportAllocs()
			for b.Loop() {
				if got := unionTables(x, y); len(got) != test.want {
					b.Fatal("incorrect union length", len(got))
				}
			}
		})
	}
}

// BenchmarkUnionSingleTable combines a large dependency inventory with one late writer, already included or not.
func BenchmarkUnionSingleTable(b *testing.B) {
	x := make([]model.TableID, 4096)
	for i := range x {
		n := 2 * i
		x[i] = model.TableID{byte(n >> 8), byte(n)}
	}
	present := x[len(x)-2]
	absent := present
	absent[1]++
	for _, test := range []struct {
		name string
		id   model.TableID
		want int
	}{
		{"present", present, len(x)},
		{"absent", absent, len(x) + 1},
	} {
		b.Run(test.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if got := unionTables(x, []model.TableID{test.id}); len(got) != test.want {
					b.Fatal("incorrect union length", len(got))
				}
			}
		})
	}
}

// BenchmarkUnionSparseTables combines a large dependency inventory with four widely separated participant IDs.
func BenchmarkUnionSparseTables(b *testing.B) {
	x := make([]model.TableID, 4096)
	for i := range x {
		n := 2 * i
		x[i] = model.TableID{byte(n >> 8), byte(n)}
	}
	for _, missing := range []bool{false, true} {
		b.Run(fmt.Sprintf("missing=%t", missing), func(b *testing.B) {
			y := []model.TableID{x[511], x[1535], x[2559], x[4094]}
			want := x
			if missing {
				y[2][1]++
				want = slices.Concat(x[:2560], y[2:3], x[2560:])
			}
			b.ReportAllocs()
			var got []model.TableID
			for b.Loop() {
				got = unionTables(x, y)
			}
			if !slices.Equal(got, want) || !missing && &got[0] != &x[0] {
				b.Fatal("incorrect sparse union or subset storage")
			}
		})
	}
}

// TestValidatorPlanPair checks UPDATE and DELETE sets with overlapping cascades and independent depth limits.
// Only UPDATE needs an outgoing parent that is not itself reachable through inbound actions.
func TestValidatorPlanPair(t *testing.T) {
	t.Parallel()
	const cascade = pb.ReferenceAction_REFERENCE_ACTION_CASCADE
	const restrict = pb.ReferenceAction_REFERENCE_ACTION_RESTRICT
	a := captureSource(t)
	edges := []discoveryEdge{{2, 1, cascade}, {3, 2, cascade}, {4, 3, restrict}, {2, 5, restrict}}
	tests := []struct {
		name, other string
		depth       int
		writes      []model.TableID
		wantErr     bool
		update      bool
	}{
		{"Success: both updates fit", "2", 2, []model.TableID{{1}, {2}, {3}}, false, true},
		{"Success: other update promotes a check-only child to writer", "4", 2, []model.TableID{{1}, {2}, {3}, {4}}, false, true},
		{"Error: other update cannot shorten the deeper cascade", "2", 1, nil, true, true},
		{"Success: overlapping deletes omit the outgoing parent", "2", 2, []model.TableID{{1}, {2}, {3}}, false, false},
		{"Success: other delete promotes a check-only child to writer", "4", 2, []model.TableID{{1}, {2}, {3}, {4}}, false, false},
		{"Error: other delete cannot shorten the deeper cascade", "2", 1, nil, true, false},
	}
	for _, test := range tests {
		base := discoveryActions(t, 5, edges, test.update)
		base.ID = a.Snapshot.GetID()
		wire := a.Request.Wire()
		wire.WriteSet, wire.Operations = nil, nil
		for _, name := range []string{test.other, "1"} {
			target := &pb.TableIdentifier{Namespace: "test", Name: name}
			op := &pb.Operation{Operation: &pb.Operation_Delete{Delete: &pb.Delete{Table: target}}}
			if test.update {
				column := &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 1}}}}
				update := &pb.Update{Table: target, Assignments: []*pb.Assignment{{FieldId: 1, Value: column}}}
				op.Operation = &pb.Operation_Update{Update: update}
			}
			wire.WriteSet = append(wire.WriteSet, target)
			wire.Operations = append(wire.Operations, op)
		}
		req, err := model.FreezeRequest(t.Context(), a.Request.Principal(), wire)
		if err != nil {
			t.Fatal(test.name, err)
		}
		v := Validator{args: NewArgs{Limits: Limits{Dependencies: 5, Constraints: 9, CascadeDepth: test.depth}}}
		got, err := v.Plan(t.Context(), PlanArgs{Base: base.Immutable(), Request: req})
		if test.wantErr {
			if errors.Type(errors.Details(err).GetKind()) != errors.TypeResourceExhausted ||
				got.Reads.Len()+got.Writes.Len()+got.Definitions.Len() != 0 {
				t.Fatal(test.name, "partial plan or wrong refusal", err)
			}
			continue
		}
		reads := []model.TableID{{1}, {2}, {3}, {4}}
		if test.update {
			reads = append(reads, model.TableID{5})
		}
		if err != nil || !slices.Equal(got.Writes.Copy(), test.writes) ||
			!slices.Equal(got.Reads.Copy(), reads) || got.Definitions.Len() != len(reads) {
			t.Fatal(test.name, "wrong combined sets", err)
		}
	}
}

// TestValidatorPlanMixed checks that each writer contributes only its own operation kinds, even at the statement bound.
func TestValidatorPlanMixed(t *testing.T) {
	t.Parallel()
	const cascade = pb.ReferenceAction_REFERENCE_ACTION_CASCADE
	a := captureSource(t)
	base := discoverySnapshot(t, 5, []discoveryEdge{{2, 1, cascade}, {4, 3, cascade}, {1, 5, cascade}})
	base.ID = a.Snapshot.GetID()
	wire := a.Request.Wire()
	one, three := &pb.TableIdentifier{Namespace: "test", Name: "1"}, wire.WriteSet[0]
	wire.WriteSet = []*pb.TableIdentifier{one, three}
	column := &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 1}}}}
	up := &pb.Operation{Operation: &pb.Operation_Update{Update: &pb.Update{Table: one, Assignments: []*pb.Assignment{{FieldId: 1, Value: column}}}}}
	del := wire.Operations[0]
	both := &pb.Operation{Operation: &pb.Operation_Delete{Delete: &pb.Delete{Table: one}}}
	tests := []struct {
		name    string
		last    *pb.Operation
		repeats int
		writes  []model.TableID
		wantErr bool
	}{
		{"Success: 64 edits do not turn an UPDATE child into a DELETE writer", up, 62, []model.TableID{{1}, {3}, {4}}, false},
		{"Success: DELETE on the UPDATE target adds its own cascade", both, 1, []model.TableID{{1}, {2}, {3}, {4}}, false},
		{"Error: no partial result at 65 edits", up, 63, nil, true},
	}
	for _, test := range tests {
		wire.Operations = slices.Repeat([]*pb.Operation{up}, test.repeats)
		wire.Operations = append(wire.Operations, del, test.last)
		req, err := model.FreezeRequest(t.Context(), a.Request.Principal(), wire)
		if err != nil {
			t.Fatal(test.name, err)
		}
		v := Validator{args: NewArgs{Limits: Limits{Dependencies: 5, Constraints: 8, CascadeDepth: 1}}}
		got, err := v.Plan(t.Context(), PlanArgs{Base: base.Immutable(), Request: req})
		if test.wantErr {
			if errors.Type(errors.Details(err).GetKind()) != errors.TypeUnsupportedOperation ||
				got.Reads.Len()+got.Writes.Len()+got.Definitions.Len() != 0 {
				t.Fatal(test.name, "wrong refusal or partial plan", err)
			}
			continue
		}
		if err != nil || !slices.Equal(got.Writes.Copy(), test.writes) || got.Definitions.Len() != 5 ||
			!slices.Equal(got.Reads.Copy(), []model.TableID{{1}, {2}, {3}, {4}, {5}}) {
			t.Fatal(test.name, "wrong combined sets", err)
		}
	}
}

// TestValidatorPlanAppend checks that inserts need only their writers and direct parents, even when inbound
// foreign keys would induce writes for another operation. Adding a DELETE introduces only its own cascades.
func TestValidatorPlanAppend(t *testing.T) {
	t.Parallel()
	a := captureSource(t)
	tests := []struct {
		name        string
		names       []string
		del         bool
		constraints int
		reads       []model.TableID
		writes      []model.TableID
		kind        errors.Type
	}{
		{"Success: direct parent but neither grandparent nor child", []string{"2"}, false, 7,
			[]model.TableID{{1}, {2}}, []model.TableID{{2}}, errors.TypeUnknown},
		{"Success: parent is also an explicit writer", []string{"4", "2"}, false, 7,
			[]model.TableID{{1}, {2}, {4}}, []model.TableID{{2}, {4}}, errors.TypeUnknown},
		{"Error: whole inventory exceeds definition bound", []string{"2"}, false, 6, nil, nil, errors.TypeResourceExhausted},
		{"Success: later delete adds its cascade child", []string{"2"}, true, 7,
			[]model.TableID{{1}, {2}, {4}}, []model.TableID{{2}, {4}}, errors.TypeUnknown},
		{"Success: delete on one writer does not cascade from the other", []string{"4", "3"}, true, 7,
			[]model.TableID{{2}, {3}, {4}}, []model.TableID{{3}, {4}}, errors.TypeUnknown},
	}
	for _, test := range tests {
		wire := a.Request.Wire()
		wire.WriteSet, wire.Operations = nil, nil
		for _, name := range test.names {
			tbl := &pb.TableIdentifier{Namespace: "test", Name: name}
			typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_STRING}}
			b := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "value", Type: typ}}}}
			ins := &pb.Append{Table: tbl, Source: &pb.DataSource{Source: &pb.DataSource_Rows{Rows: b}}}
			wire.WriteSet = append(wire.WriteSet, tbl)
			wire.Operations = append(wire.Operations, &pb.Operation{Operation: &pb.Operation_Append{Append: ins}})
		}
		if test.del {
			wire.Operations = append(wire.Operations, &pb.Operation{Operation: &pb.Operation_Delete{Delete: &pb.Delete{Table: wire.WriteSet[0]}}})
		}
		req, err := model.FreezeRequest(t.Context(), a.Request.Principal(), wire)
		if err != nil {
			t.Fatal(test.name, err)
		}
		v := Validator{args: NewArgs{Limits: Limits{Dependencies: 4, Constraints: test.constraints, CascadeDepth: 1}}}
		got, err := v.Plan(t.Context(), PlanArgs{Base: a.Snapshot, Request: req})
		if test.kind != errors.TypeUnknown {
			if errors.Type(errors.Details(err).GetKind()) != test.kind || got.Reads.Len()+got.Writes.Len()+got.Definitions.Len() != 0 {
				t.Fatal(test.name, "wrong refusal or partial plan", err)
			}
			continue
		}
		if err != nil || !slices.Equal(got.Writes.Copy(), test.writes) || !slices.Equal(got.Reads.Copy(), test.reads) ||
			got.Definitions.Len() != len(test.reads) {
			t.Fatal(test.name, "incorrect append participants", err)
		}
	}
}

// planLiteral projects one scalar without a source; callers may attach a scan or join before freezing.
func planLiteral() *pb.QueryPlan {
	v := &pb.Scalar{Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_STRING}},
		Value: &pb.Scalar_Text{Text: "x"}}
	return &pb.QueryPlan{Select: []*pb.Projection{{Label: "value", Expression: &pb.Expression{Node: &pb.Expression_Literal{Literal: v}}}}}
}

// TestValidatorPlanSchema checks isolated schema-edit dependencies against the selected catalog, without hydrating fields.
func TestValidatorPlanSchema(t *testing.T) {
	t.Parallel()
	a := captureSource(t)
	base := discoverySnapshot(t, 2, nil)
	base.ID = a.Snapshot.GetID()
	name := model.NewTableName("test", "1")
	target := model.Table{Name: name, ID: model.TableID{1}}
	base.Tables[name] = target.Immutable()
	for _, test := range []struct {
		name, table string
		limit       int
		kind        errors.Type
	}{
		{"Success: unconstrained writer with an unrelated constrained table", "1", 2, errors.TypeUnknown},
		{"Error: target owns a constraint", "2", 2, errors.TypeUnsupportedOperation},
		{"Error: absent target", "3", 2, errors.TypeNotFound},
		{"Error: catalog inventory exceeds the bound", "1", 1, errors.TypeResourceExhausted},
	} {
		wire := a.Request.Wire()
		tbl := &pb.TableIdentifier{Namespace: "test", Name: test.table}
		wire.WriteSet = []*pb.TableIdentifier{tbl}
		change := &pb.SchemaChange{Change: &pb.SchemaChange_Rename{Rename: &pb.RenameColumn{FieldId: 1, Name: "next"}}}
		evolve := &pb.EvolveSchema{Table: tbl, Changes: []*pb.SchemaChange{change}}
		wire.Operations = []*pb.Operation{{Operation: &pb.Operation_Evolve{Evolve: evolve}}}
		req, err := model.FreezeRequest(t.Context(), a.Request.Principal(), wire)
		if err != nil {
			t.Fatal(test.name, err)
		}
		v := Validator{args: NewArgs{Limits: Limits{Dependencies: test.limit, Constraints: 2, CascadeDepth: 1}}}
		got, err := v.Plan(t.Context(), PlanArgs{Base: base.Immutable(), Request: req})
		if test.kind != errors.TypeUnknown {
			if errors.Type(errors.Details(err).GetKind()) != test.kind || got.Reads.Len()+got.Writes.Len()+got.Definitions.Len() != 0 {
				t.Fatal(test.name, "wrong refusal or partial plan", err)
			}
			continue
		}
		want := []model.TableID{{1}}
		digest, ok := got.Definitions.Get(want[0])
		if err != nil || !slices.Equal(got.Writes.Copy(), want) || !slices.Equal(got.Reads.Copy(), want) ||
			!ok || digest == (model.Digest{}) || got.Definitions.Len() != 1 {
			t.Fatal(test.name, "wrong schema-edit participants", err)
		}
	}
}

// TestValidatorPlanMerge checks that a distinct scan is read-only and that key or FK refusals expose no partial plan.
func TestValidatorPlanMerge(t *testing.T) {
	t.Parallel()
	a := captureSource(t)
	tests := []struct {
		name, source, key string
		fk                bool
		reads             []model.TableID
		kind              errors.Type
	}{
		{"Success: source-free MERGE", "", discoveryID(2), false, []model.TableID{{2}}, errors.TypeUnknown},
		{"Success: self scan appears only once", "2", discoveryID(2), false, []model.TableID{{2}}, errors.TypeUnknown},
		{"Success: distinct peer is only read", "1", discoveryID(2), false, []model.TableID{{1}, {2}}, errors.TypeUnknown},
		{"Error: key belongs to another table", "1", discoveryID(1), false, nil, errors.TypeInvalidConstraint},
		{"Error: inbound FK cannot be ignored", "", discoveryID(2), true, nil, errors.TypeUnsupportedOperation},
	}
	for _, test := range tests {
		wire := a.Request.Wire()
		tbl := &pb.TableIdentifier{Namespace: "test", Name: "2"}
		wire.WriteSet = []*pb.TableIdentifier{tbl}
		q := planLiteral()
		if test.source != "" {
			peer := &pb.TableIdentifier{Namespace: "test", Name: test.source}
			wire.ReadSet = []*pb.TableIdentifier{peer}
			q.From = &pb.Relation{Source: &pb.Relation_Table{Table: &pb.Scan{Table: peer}}}
		}
		m := &pb.Merge{Table: tbl, Source: &pb.DataSource{Source: &pb.DataSource_Query{Query: q}},
			TargetKey: &pb.ConstraintReference{ConstraintId: test.key, TableUuid: model.TableID{2}.String()},
			When:      []*pb.MergeWhen{{Match: pb.MatchKind_MATCH_KIND_MATCHED, Action: &pb.MergeWhen_Delete{Delete: &pb.Null{}}}}}
		wire.Operations = []*pb.Operation{{Operation: &pb.Operation_Merge{Merge: m}}}
		req, err := model.FreezeRequest(t.Context(), a.Request.Principal(), wire)
		if err != nil {
			t.Fatal(test.name, err)
		}
		var edges []discoveryEdge
		if test.fk {
			edges = []discoveryEdge{{1, 2, pb.ReferenceAction_REFERENCE_ACTION_CASCADE}}
		}
		base := discoverySnapshot(t, 2, edges)
		base.ID = a.Snapshot.GetID()
		v := Validator{args: NewArgs{Limits: Limits{Dependencies: 2, Constraints: 3, CascadeDepth: 1}}}
		got, err := v.Plan(t.Context(), PlanArgs{Base: base.Immutable(), Request: req})
		if test.kind != errors.TypeUnknown {
			if errors.Type(errors.Details(err).GetKind()) != test.kind || got.Reads.Len()+got.Writes.Len()+got.Definitions.Len() != 0 {
				t.Fatal(test.name, "wrong refusal or partial plan", err)
			}
			continue
		}
		if err != nil || !slices.Equal(got.Writes.Copy(), []model.TableID{{2}}) || !slices.Equal(got.Reads.Copy(), test.reads) ||
			got.Definitions.Len() != len(test.reads) {
			t.Fatal(test.name, "wrong MERGE participants", err)
		}
	}
}

// TestValidatorPlanQueryAppend checks declared scans, direct FK parents and dependencies of edits to a scanned writer.
func TestValidatorPlanQueryAppend(t *testing.T) {
	t.Parallel()
	a := captureSource(t)
	tests := []struct {
		name       string
		targets    []string
		sources    []string
		reads      []string
		wantReads  []model.TableID
		wantWrites []model.TableID
		wantErr    bool
	}{
		{"Success: source-free append still needs its FK parent", []string{"2"}, []string{""}, nil,
			[]model.TableID{{1}, {2}}, []model.TableID{{2}}, false},
		{"Success: scan the target", []string{"2"}, []string{"2"}, []string{"2"},
			[]model.TableID{{1}, {2}}, []model.TableID{{2}}, false},
		{"Success: reciprocal copies include each target's direct parent", []string{"3", "2"}, []string{"2", "3"}, []string{"3", "2"},
			[]model.TableID{{1}, {2}, {3}}, []model.TableID{{2}, {3}}, false},
		{"Success: delete from copy source includes its cascade child", []string{"3", "2"}, []string{"2", "DELETE"}, []string{"2"},
			[]model.TableID{{2}, {3}, {4}}, []model.TableID{{2}, {3}, {4}}, false},
		{"Success: update of copy source only reads the child", []string{"3", "2"}, []string{"2", "UPDATE"}, []string{"2"},
			[]model.TableID{{1}, {2}, {3}, {4}}, []model.TableID{{2}, {3}}, false},
		{"Success: append adds its own outgoing parent outside UPDATE discovery", []string{"4", "1"}, []string{"UPDATE", "4"}, []string{"4"},
			[]model.TableID{{1}, {2}, {3}, {4}}, []model.TableID{{1}, {4}}, false},
		{"Success: append does not expand its inbound child on the shared graph", []string{"3", "2"}, []string{"UPDATE", "3"}, []string{"3"},
			[]model.TableID{{1}, {2}, {3}}, []model.TableID{{2}, {3}}, false},
		{"Error: undeclared second scan", []string{"3", "2"}, []string{"2", "3"}, []string{"2"}, nil, nil, true},
		{"Error: unrelated declared reader", []string{"2"}, []string{"4"}, []string{"4"}, nil, nil, true},
	}
	for _, test := range tests {
		wire := a.Request.Wire()
		wire.WriteSet, wire.Operations = nil, nil
		for i, name := range test.targets {
			tbl := &pb.TableIdentifier{Namespace: "test", Name: name}
			wire.WriteSet = append(wire.WriteSet, tbl)
			q := planLiteral()
			switch test.sources[i] {
			case "DELETE":
				wire.Operations = append(wire.Operations, &pb.Operation{Operation: &pb.Operation_Delete{Delete: &pb.Delete{Table: tbl}}})
				continue
			case "UPDATE":
				up := &pb.Update{Table: tbl, Assignments: []*pb.Assignment{{FieldId: 1, Value: q.Select[0].Expression}}}
				wire.Operations = append(wire.Operations, &pb.Operation{Operation: &pb.Operation_Update{Update: up}})
				continue
			}
			if src := test.sources[i]; src != "" {
				q.From = &pb.Relation{Source: &pb.Relation_Table{Table: &pb.Scan{Table: &pb.TableIdentifier{Namespace: "test", Name: src}}}}
			}
			ins := &pb.Append{Table: tbl, Source: &pb.DataSource{Source: &pb.DataSource_Query{Query: q}}}
			wire.Operations = append(wire.Operations, &pb.Operation{Operation: &pb.Operation_Append{Append: ins}})
		}
		for _, name := range test.reads {
			wire.ReadSet = append(wire.ReadSet, &pb.TableIdentifier{Namespace: "test", Name: name})
		}
		req, err := model.FreezeRequest(t.Context(), a.Request.Principal(), wire)
		if err != nil {
			t.Fatal(test.name, err)
		}
		v := Validator{args: NewArgs{Limits: Limits{Dependencies: 4, Constraints: 7, CascadeDepth: 1}}}
		got, err := v.Plan(t.Context(), PlanArgs{Base: a.Snapshot, Request: req})
		if test.wantErr {
			if errors.Type(errors.Details(err).GetKind()) != errors.TypeUnsupportedOperation || got.Reads.Len()+got.Writes.Len()+got.Definitions.Len() != 0 {
				t.Fatal(test.name, "wrong refusal or partial plan", err)
			}
			continue
		}
		if err != nil || !slices.Equal(got.Writes.Copy(), test.wantWrites) || !slices.Equal(got.Reads.Copy(), test.wantReads) ||
			got.Definitions.Len() != len(test.wantReads) {
			t.Fatal(test.name, "wrong query append dependencies", err)
		}
	}
}

// TestValidatorPlanRead checks UUID ordering, self-join deduplication and source-only definition bounds.
func TestValidatorPlanRead(t *testing.T) {
	t.Parallel()
	a := captureSource(t)
	tests := []struct {
		name        string
		names       []string
		tables      int
		constraints int
		want        []model.TableID
		kind        errors.Type
	}{
		{"Success: literal needs no catalog tables", nil, 1, 1, nil, errors.TypeUnknown},
		{"Success: scan ignores outbound and inbound FK tables", []string{"1"}, 1, 2, []model.TableID{{1}}, errors.TypeUnknown},
		{"Success: self-join charges each definition once", []string{"2", "2"}, 1, 2, []model.TableID{{2}}, errors.TypeUnknown},
		{"Success: join source order does not determine UUID order", []string{"3", "1"}, 2, 3, []model.TableID{{1}, {3}}, errors.TypeUnknown},
		{"Error: second join source exceeds table bound", []string{"3", "1"}, 1, 3, nil, errors.TypeResourceExhausted},
		{"Error: combined definitions exceed bound", []string{"3", "1"}, 2, 2, nil, errors.TypeResourceExhausted},
		{"Error: second source absent", []string{"3", "9"}, 2, 3, nil, errors.TypeInvalidArgument},
	}
	for _, test := range tests {
		wire := a.Request.Wire()
		wire.ReadSet, wire.WriteSet = nil, nil
		q := planLiteral()
		for i, name := range test.names {
			tbl := &pb.TableIdentifier{Namespace: "test", Name: name}
			if i == 0 || name != test.names[0] {
				wire.ReadSet = append(wire.ReadSet, tbl)
			}
			scan := &pb.Relation{Source: &pb.Relation_Table{Table: &pb.Scan{Table: tbl, Alias: fmt.Sprintf("t%d", i)}}}
			if i == 0 {
				q.From = scan
			} else {
				q.From = &pb.Relation{Source: &pb.Relation_Join{Join: &pb.Join{Kind: pb.JoinKind_JOIN_KIND_CROSS, Left: q.From, Right: scan}}}
			}
		}
		wire.Operations = []*pb.Operation{{Operation: &pb.Operation_Query{Query: q}}}
		wire.Results = []*pb.ResultProjection{{Query: q.CloneVT()}}
		req, err := model.FreezeRequest(t.Context(), a.Request.Principal(), wire)
		if err != nil {
			t.Fatal(test.name, err)
		}
		v := Validator{args: NewArgs{Limits: Limits{Dependencies: test.tables, Constraints: test.constraints}}}
		got, err := v.Plan(t.Context(), PlanArgs{Base: a.Snapshot, Request: req})
		if test.kind != errors.TypeUnknown {
			if errors.Type(errors.Details(err).GetKind()) != test.kind || got.Reads.Len()+got.Writes.Len()+got.Definitions.Len() != 0 {
				t.Fatal(test.name, "wrong refusal or partial plan", err)
			}
			continue
		}
		if err != nil || !slices.Equal(got.Reads.Copy(), test.want) || got.Writes.Len() != 0 || got.Definitions.Len() != len(test.want) {
			t.Fatal(test.name, "unexpected effective sets", err)
		}
	}
}

// discoverySnapshot constructs catalog-shaped definitions without loading data, validating a snapshot or taking a pin.
func discoverySnapshot(t *testing.T, n int, edges []discoveryEdge) model.CatalogSnapshot {
	t.Helper()
	return discoveryActions(t, n, edges, false)
}

// discoveryActions varies only the selected operation's actions, assigning RESTRICT to the other operation.
func discoveryActions(t testing.TB, n int, edges []discoveryEdge, update bool) model.CatalogSnapshot {
	t.Helper()
	base := model.CatalogSnapshot{Tables: make(map[model.TableName]model.ImTable)}
	for i := 1; i <= n; i++ {
		tb := model.Table{Name: model.NewTableName("test", fmt.Sprint(i)), ID: model.TableID{byte(i)}}
		add := func(rule *pb.Constraint) {
			t.Helper()
			c, err := model.FreezeConstraint(t.Context(), rule)
			if err != nil {
				t.Fatal(err)
			}
			tb.Constraints = append(tb.Constraints, c)
		}
		add(&pb.Constraint{Id: discoveryID(i), Name: "key", Definition: &pb.Constraint_Unique{Unique: &pb.KeyConstraint{FieldIds: []int32{1}}}})
		for pos, e := range edges {
			if e.child != byte(i) {
				continue
			}
			fk := &pb.ForeignKeyConstraint{ChildFieldIds: []int32{2}, ParentTableUuid: model.TableID{e.parent}.String(),
				ParentConstraintId: discoveryID(int(e.parent)), OnDelete: e.action, OnUpdate: pb.ReferenceAction_REFERENCE_ACTION_RESTRICT}
			if update {
				fk.OnDelete, fk.OnUpdate = fk.OnUpdate, fk.OnDelete
			}
			add(&pb.Constraint{Id: discoveryID(100 + pos), Name: fmt.Sprintf("fk%d", pos), Definition: &pb.Constraint_ForeignKey{ForeignKey: fk}})
		}
		base.Tables[tb.Name] = tb.Immutable()
	}
	return base
}

// BenchmarkDeleteInventory measures building the inbound FK graph for a single DELETE in a 96-table catalog.
// The target's own discovery needs one edge, but the complete chain and every constraint identity must be checked.
func BenchmarkDeleteInventory(b *testing.B) {
	const n = 96
	var edges []discoveryEdge
	for i := 2; i <= n; i++ {
		edges = append(edges, discoveryEdge{byte(i), byte(i - 1), pb.ReferenceAction_REFERENCE_ACTION_RESTRICT})
	}
	fixture := discoveryActions(b, n, edges, false)
	base := fixture.Immutable()
	lim := discoveryLimits{tables: n, definitions: n + len(edges), participants: 2}
	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		g, err := lim.inbound(ctx, base, model.TableID{1})
		if err != nil || len(g) != n-1 || len(g[model.TableID{1}]) != 1 {
			b.Fatal("incomplete DELETE inventory", err)
		}
	}
}

// TestDiscoverDelete checks the complete table and action inventory, not just reachability of potential writes.
func TestDiscoverDelete(t *testing.T) {
	t.Parallel()
	const cascade = pb.ReferenceAction_REFERENCE_ACTION_CASCADE
	const restrict = pb.ReferenceAction_REFERENCE_ACTION_RESTRICT
	const check = pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION
	const full = pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED
	cycle := []discoveryEdge{{2, 1, cascade}, {3, 2, cascade}, {1, 3, cascade}, {4, 1, restrict}, {2, 3, check}, {5, 4, cascade}}
	tests := []struct {
		name               string
		n                  int
		edges              []discoveryEdge
		lim                discoveryLimits
		reads, writes, fks []byte
		wantErr            bool
	}{
		{"Success: alternating cycle and check-only branch", 5, cycle, discoveryLimits{5, 11, 4, 2}, []byte{1, 2, 3, 4}, []byte{1, 2, 3}, []byte{0, 1, 2, 3, 4}, false},
		{"Success: promote a check-only child on a later hop", 3, []discoveryEdge{{2, 1, restrict}, {3, 1, cascade}, {2, 3, cascade}},
			discoveryLimits{3, 6, 3, 2}, []byte{1, 2, 3}, []byte{1, 2, 3}, []byte{0, 1, 2}, false},
		{"Success: self check and NO ACTION stop at depth zero", 3, []discoveryEdge{{1, 1, restrict}, {2, 1, check}, {3, 2, cascade}},
			discoveryLimits{3, 6, 2, 0}, []byte{1, 2}, []byte{1}, []byte{0, 1}, false},
		{"Success: shorter path governs cascade depth", 3, []discoveryEdge{{2, 1, cascade}, {3, 2, cascade}, {3, 1, cascade}},
			discoveryLimits{3, 6, 3, 1}, []byte{1, 2, 3}, []byte{1, 2, 3}, []byte{0, 1, 2}, false},
		{"Error: unrelated table still counted", 5, cycle, discoveryLimits{4, 11, 4, 2}, nil, nil, nil, true},
		{"Error: unrelated definition still counted", 5, cycle, discoveryLimits{5, 10, 4, 2}, nil, nil, nil, true},
		{"Error: second cascade hop", 5, cycle, discoveryLimits{5, 11, 4, 1}, nil, nil, nil, true},
		{"Error: last check-only participant over limit", 3, []discoveryEdge{{2, 1, cascade}, {3, 2, restrict}},
			discoveryLimits{3, 5, 2, 1}, nil, nil, nil, true},
	}
	set := func(ids []byte) map[model.TableID]bool {
		out := make(map[model.TableID]bool)
		for _, id := range ids {
			out[model.TableID{id}] = true
		}
		return out
	}
	for _, test := range tests {
		base := discoverySnapshot(t, test.n, test.edges)
		got, err := discoverDelete(t.Context(), base.Immutable(), model.TableID{1}, test.lim)
		if test.wantErr {
			if d := errors.Details(err); got != nil || d.GetKind() != full || !d.GetPermanent() {
				t.Errorf("%s: partial inventory or wrong error: %v %v", test.name, got, err)
			}
			continue
		}
		var want []DeleteRule
		for _, pos := range test.fks {
			e := test.edges[pos]
			key := model.NewConstraintKey(model.TableID{e.child}, discoveryID(100+int(pos)))
			want = append(want, DeleteRule{key, model.TableID{e.parent}, e.action})
		}
		if err != nil || !maps.Equal(set(test.reads), got.reads) || !maps.Equal(set(test.writes), got.writes) || !slices.Equal(want, got.rules) {
			t.Fatalf("%s: %v %v", test.name, got, err)
		}
	}
}

// TestRequestDeleteSources binds a frozen operation to its named target before discovering its read participants.
// Check-only edges stop recursion, even when the check-only table has its own inbound cascades.
func TestRequestDeleteSources(t *testing.T) {
	t.Parallel()
	a := captureSource(t)
	got, err := RequestDeleteSources(t.Context(), a)
	if err != nil || !slices.Equal(got, []model.TableID{{1}, {2}, {3}}) {
		t.Fatalf("wrong source order or traversal through a check-only child: %v, %v", got, err)
	}
	a.Operation, a.Limits.Tables = 1, 1
	if got, err := RequestDeleteSources(t.Context(), a); got != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
		t.Fatalf("second mutation reached discovery or returned sources: %v, %v", got, err)
	}
}

// TestRequestDeleteTables checks expansion through an undeclared transitive writer but not beyond a check-only child.
func TestRequestDeleteTables(t *testing.T) {
	t.Parallel()
	const cascade = pb.ReferenceAction_REFERENCE_ACTION_CASCADE
	a := captureSource(t)
	base := discoverySnapshot(t, 5, []discoveryEdge{
		{1, 3, cascade}, {2, 1, pb.ReferenceAction_REFERENCE_ACTION_RESTRICT}, {4, 2, cascade}, {5, 1, cascade},
	})
	a.Snapshot = base.Immutable()
	a.Limits.Tables, a.Limits.Definitions, a.Limits.TableDepth = 5, 9, 2
	tests := []struct {
		name         string
		participants int
		wantErr      bool
	}{
		{"Success: explicit target plus first and second cascade hops", 4, false},
		{"Error: participant limit excludes a required table", 3, true},
	}
	for _, test := range tests {
		a.Limits.Participants = test.participants
		got, err := RequestDeleteTables(t.Context(), a)
		if test.wantErr {
			d := errors.Details(err)
			if got.Reads != nil || got.Writes != nil || d.GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED || !d.GetPermanent() {
				t.Fatalf("%s: partial sets or wrong error: %v, %v", test.name, got, err)
			}
			continue
		}
		if err != nil || !slices.Equal(got.Reads, []model.TableID{{1}, {2}, {3}, {5}}) ||
			!slices.Equal(got.Writes, []model.TableID{{1}, {3}, {5}}) {
			t.Fatalf("%s: unexpected operation sets: %v, %v", test.name, got, err)
		}
		got.Writes[0] = model.TableID{}
		if got.Reads[0] != (model.TableID{1}) {
			t.Fatal("returned read and write slices share storage")
		}
	}
}

// captureSource supplies a target, a cascade child, a check-only descendant and an unrelated fourth table.
func captureSource(t *testing.T) DeleteSourceArgs {
	t.Helper()
	const cascade = pb.ReferenceAction_REFERENCE_ACTION_CASCADE
	base := discoverySnapshot(t, 4, []discoveryEdge{{1, 3, cascade}, {2, 1, pb.ReferenceAction_REFERENCE_ACTION_RESTRICT}, {4, 2, cascade}})
	base.ID = model.SnapshotID{7}
	name := &pb.TableIdentifier{Namespace: "test", Name: "3"}
	del := &pb.Operation{Operation: &pb.Operation_Delete{Delete: &pb.Delete{Table: name}}}
	request, err := model.FreezeRequest(t.Context(), model.Principal{Provider: "local", TenantID: "tenant", SubjectID: "reader"},
		&pb.ExecuteTransactionRequest{Version: 1, IdempotencyKey: "sources", WriteSet: []*pb.TableIdentifier{name},
			Deadline: &timestamppb.Timestamp{Seconds: 1_900_000_000}, Operations: []*pb.Operation{del, del}})
	if err != nil {
		t.Fatal(err)
	}
	return DeleteSourceArgs{Snapshot: base.Immutable(), Request: request, Limits: DeleteSelectionLimits{Tables: 4, Definitions: 7, Participants: 3, TableDepth: 1, InputRows: 3}}
}

// TestCaptureRequestDelete checks traversal and all-or-nothing limits with a scripted reader, not real admissions.
func TestCaptureRequestDelete(t *testing.T) {
	t.Parallel()
	source := captureBase{captureSource(t), model.NewObjectKey("fixture/catalog/snapshot.pb", model.Digest{7})}
	a := DeleteCaptureArgs{Bytes: 3, Credential: auth.Credential{Scheme: "Bearer", Token: "fixture"},
		Deadline: time.Unix(1_900_000_000, 0), CloseTimeout: time.Second}
	const full = pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED
	tests := []struct {
		name                string
		participants, bytes int
		fail                byte
		calls               []byte
		want                pb.ErrorKind
	}{
		{"Success: every read at exact byte bound", 3, 3, 0, []byte{1, 2, 3}, 0},
		{"Error: discovery bound before any read", 2, 3, 0, nil, full},
		{"Error: check-only read fails after first capture", 3, 3, 2, []byte{1, 2}, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: aggregate bytes over budget on second read", 3, 1, 0, []byte{1, 2}, full},
		{"Error: canceled during last read", 3, 3, 3, []byte{1, 2, 3}, pb.ErrorKind_ERROR_KIND_CANCELED},
	}
	for _, test := range tests {
		source.Limits.Participants, a.Bytes = test.participants, int64(test.bytes)
		var calls []byte
		ctx, cancel := context.WithCancel(t.Context())
		got, err := a.capture(ctx, source, func(ctx context.Context, _ *catalog.Store, r tableio.MetadataRead) (tableio.FlatCapture, error) {
			id := r.Table.GetID()[0]
			calls = append(calls, id)
			if r.Snapshot != source.Snapshot.GetID() || r.Record != source.record || r.Table.GetName().Name() != fmt.Sprint(id) ||
				r.Credential != a.Credential || r.Deadline != a.Deadline || r.CloseTimeout != a.CloseTimeout {
				t.Fatal("reader did not receive exact selection")
			}
			if id == test.fail && test.want == pb.ErrorKind_ERROR_KIND_CANCELED {
				cancel()
			} else if id == test.fail {
				return tableio.FlatCapture{}, errors.ErrInvalidArgument(ctx, errors.New("fixture read refusal"))
			}
			return tableio.FlatCapture{Image: tableio.FlatImageArgs{Objects: []tableio.FlatImageObject{{Bytes: []byte{id}}}}}, nil
		})
		cancel()
		if !slices.Equal(calls, test.calls) || (got == nil) != (test.want != 0) || errors.Details(err).GetKind() != test.want {
			t.Fatalf("%s: calls %v, result length %d, error %v", test.name, calls, len(got), err)
		}
		if got != nil && len(got) != len(test.calls) {
			t.Fatalf("%s: extra capture", test.name)
		}
		for _, id := range test.calls {
			if got != nil && !slices.Equal(got[model.TableID{id}].Image.Objects[0].Bytes, []byte{id}) {
				t.Fatalf("%s: substituted capture for %d", test.name, id)
			}
		}
	}
}

// TestDiscoveryRefusals checks structural failures, including unrelated or ambiguous definitions and table identity
// precedence over the definition budget. Neither invalid input nor cancellation may yield any partial inventory.
func TestDiscoveryRefusals(t *testing.T) {
	t.Parallel()
	normal := discoveryLimits{3, 4, 3, 1}
	root := model.TableID{1}
	tests := []struct {
		name string
		root model.TableID
		lim  discoveryLimits
	}{
		{"Error: absent target", model.TableID{4}, normal}, {"Error: zero target", model.TableID{}, normal},
		{"Error: zero participants", root, discoveryLimits{3, 4, 0, 1}}, {"Error: negative depth", root, discoveryLimits{3, 4, 3, -1}},
		{"Error: unrelated missing parent", root, normal}, {"Error: duplicate definition", root, normal},
		{"Error: duplicate table ID", root, normal}, {"Error: wrong table name before definition budget", root, discoveryLimits{3, 0, 3, 1}},
	}
	for _, test := range tests {
		parent := byte(1)
		if test.name == "Error: unrelated missing parent" {
			parent = 4
		}
		base := discoverySnapshot(t, 2, []discoveryEdge{{2, parent, pb.ReferenceAction_REFERENCE_ACTION_CASCADE}})
		name := model.NewTableName("test", "2")
		tb := base.Tables[name]
		switch test.name {
		case "Error: duplicate table ID":
			base.Tables[name] = tb.SetID(root)
		case "Error: wrong table name before definition budget":
			base.Tables[name] = tb.SetName(model.NewTableName("test", "other"))
		case "Error: duplicate definition":
			m := tb.Mutable()
			m.Constraints = append(m.Constraints, m.Constraints[1])
			base.Tables[name] = m.Immutable()
		}
		got, err := discoverDelete(t.Context(), base.Immutable(), test.root, test.lim)
		if got != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
			t.Errorf("%s: partial inventory or wrong refusal: %v %v", test.name, got, err)
		}
	}
	base := discoverySnapshot(t, 2, []discoveryEdge{{2, 1, pb.ReferenceAction_REFERENCE_ACTION_CASCADE}})
	for at := 1; ; at++ {
		ctx, cancel := context.WithCancel(t.Context())
		cut := &discoveryCut{Context: ctx, cancel: cancel, remaining: at}
		got, err := discoverDelete(cut, base.Immutable(), root, normal)
		cancel()
		if cut.remaining > 0 {
			if err != nil || got == nil || at <= 2 {
				t.Fatalf("discovery did not finish after multiple cancellation observations: %v %v", got, err)
			}
			break
		}
		if got != nil || !errors.Is(err, context.Canceled) {
			t.Errorf("cancellation at observation %d returned inventory or wrong error: %v %v", at, got, err)
		}
	}
}

// discoveryCut cancels a real child context during the chosen synchronous catalog or traversal observation.
type discoveryCut struct {
	context.Context
	cancel    context.CancelFunc
	remaining int
}

// Err delivers cancellation when the observation counter reaches zero.
func (c *discoveryCut) Err() error {
	c.remaining--
	if c.remaining == 0 {
		c.cancel()
	}
	return c.Context.Err()
}
