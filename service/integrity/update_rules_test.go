package integrity

import (
	"encoding/binary"
	"maps"
	"slices"
	"strconv"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// TestUpdatePairProfiles refuses extra obligations even when the caller supplied one genuine peer.
func TestUpdatePairProfiles(t *testing.T) {
	t.Parallel()
	const action = pb.ReferenceAction_REFERENCE_ACTION_CASCADE
	tests := []struct {
		name    string
		edges   []discoveryEdge
		inbound bool
		wantErr bool
	}{
		{"Success: two keys reference the same parent; unrelated incoming edge to parent", []discoveryEdge{{1, 2, action}, {1, 2, action}, {3, 2, action}}, false, false},
		{"Error: no incident FK", nil, false, true},
		{"Error: second outgoing parent", []discoveryEdge{{1, 2, action}, {1, 3, action}}, false, true},
		{"Error: inbound child", []discoveryEdge{{1, 2, action}, {3, 1, action}}, false, true},
		{"Error: self-reference on child", []discoveryEdge{{1, 2, action}, {1, 1, action}}, false, true},
		{"Success: check-only child with unrelated parent", []discoveryEdge{{2, 1, pb.ReferenceAction_REFERENCE_ACTION_RESTRICT}, {2, 3, action}}, true, false},
		{"Error: second unchanged child", []discoveryEdge{{2, 1, pb.ReferenceAction_REFERENCE_ACTION_RESTRICT}, {3, 1, pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION}}, true, true},
		{"Error: parent also references its child", []discoveryEdge{{2, 1, pb.ReferenceAction_REFERENCE_ACTION_RESTRICT}, {1, 2, action}}, true, true},
	}
	for _, test := range tests {
		base := discoveryActions(t, 3, test.edges, true)
		err := (UpdateRuleLimits{3, 6}).pairProfile(t.Context(), base.Immutable(), model.TableID{1}, model.TableID{2}, test.inbound)
		if (err != nil) != test.wantErr || err != nil && errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION {
			t.Errorf("%s: wrong child-only profile result: %v", test.name, err)
		}
	}
}

// TestIsolatedPair checks both target identities and both FK roles without accepting a partial inventory.
func TestIsolatedPair(t *testing.T) {
	t.Parallel()
	const restrict = pb.ReferenceAction_REFERENCE_ACTION_RESTRICT
	tests := []struct {
		name   string
		second byte
		edges  []discoveryEdge
		want   pb.ErrorKind
	}{
		{"Success: unrelated FK does not affect the writers", 2, []discoveryEdge{{3, 4, restrict}}, 0},
		{"Success: neither writer has any constraint definitions", 2, nil, 0},
		{"Error: second writer referenced by unrelated child", 2, []discoveryEdge{{3, 2, restrict}}, pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{"Error: second writer references unrelated parent", 2, []discoveryEdge{{2, 4, restrict}}, pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{"Error: absent second writer", 5, nil, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: duplicated writer", 1, nil, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: blocked writer cannot hide invalid inventory", 2, []discoveryEdge{{1, 2, restrict}, {3, 5, restrict}}, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
	}
	for _, test := range tests {
		s := discoveryActions(t, 4, test.edges, true)
		if test.edges == nil {
			for name, t := range s.Tables {
				bare := model.Table{Name: name, ID: t.GetID()}
				s.Tables[name] = bare.Immutable()
			}
		}
		err := (UpdateRuleLimits{4, 6}).isolatedPair(t.Context(), s.Immutable(), [2]model.TableID{{1}, {test.second}})
		if (err != nil) != (test.want != 0) || err != nil && errors.Details(err).GetKind() != test.want {
			t.Errorf("%s: wrong inventory verdict: %v", test.name, err)
		}
	}
}

// TestRequestUpdateTables checks both roles of each writer, promotion, cycles, non-recursion on read-only tables,
// and refusal of a misnamed table even outside the participant sets.
func TestRequestUpdateTables(t *testing.T) {
	t.Parallel()
	const cascade = pb.ReferenceAction_REFERENCE_ACTION_CASCADE
	const restrict = pb.ReferenceAction_REFERENCE_ACTION_RESTRICT
	const no = pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION
	edges := []discoveryEdge{{1, 5, cascade}, {2, 1, cascade}, {3, 1, restrict}, {3, 2, cascade},
		{1, 3, cascade}, {3, 3, cascade}, {4, 3, no}, {6, 4, cascade}, {5, 6, cascade}}
	base := discoveryActions(t, 6, edges, true)
	src := captureSource(t)
	wire := src.Request.Wire()
	name := &pb.TableIdentifier{Namespace: "test", Name: "1"}
	value := &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 1}}}}
	up := &pb.Update{Table: name, Assignments: []*pb.Assignment{{FieldId: 1, Value: value}}}
	wire.WriteSet, wire.Operations = []*pb.TableIdentifier{name}, []*pb.Operation{{Operation: &pb.Operation_Update{Update: up}}}
	req, err := model.FreezeRequest(t.Context(), src.Request.Principal(), wire)
	if err != nil {
		t.Fatal(err)
	}
	a := UpdateSourceArgs{Snapshot: base.Immutable(), Request: req, Limits: UpdateRuleLimits{6, 15}, Participants: 5, TableDepth: 2}
	tests := []struct {
		name                string
		participants, depth int
		wantErr             bool
	}{
		{"Success: only potential writers expand", 5, 2, false},
		{"Error: second cascade hop", 5, 1, true},
		{"Error: check-only participant at the bound", 4, 2, true},
	}
	for _, test := range tests {
		a.Participants, a.TableDepth = test.participants, test.depth
		got, err := RequestUpdateTables(t.Context(), a)
		if test.wantErr {
			d := errors.Details(err)
			if got.Reads != nil || got.Writes != nil || !d.GetPermanent() || d.GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED {
				t.Fatalf("%s: partial sets or wrong refusal: %+v, %v", test.name, got, err)
			}
		} else if err != nil || !slices.Equal(got.Reads, []model.TableID{{1}, {2}, {3}, {4}, {5}}) ||
			!slices.Equal(got.Writes, []model.TableID{{1}, {2}, {3}}) {
			t.Fatalf("%s: unexpected operation sets: %+v, %v", test.name, got, err)
		}
	}
	other := model.NewTableName("test", "6")
	unrelated := base.Tables[other]
	base.Tables[other] = unrelated.SetName(model.NewTableName("test", "7"))
	a.Snapshot, a.Participants, a.TableDepth = base.Immutable(), 6, 2
	got, err := RequestUpdateTables(t.Context(), a)
	if got.Reads != nil || got.Writes != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
		t.Fatalf("mismatched nonparticipant table name yielded sets or wrong error: %+v, %v", got, err)
	}
}

// BenchmarkUpdateParticipants discovers a star with equal numbers of CASCADE writers and check-only readers.
func BenchmarkUpdateParticipants(b *testing.B) {
	const n = 1024
	root := model.TableID{1}
	graph := updateGraph{}
	for i := 1; i <= n; i++ {
		var child model.TableID
		binary.BigEndian.PutUint64(child[8:], uint64(i))
		action := pb.ReferenceAction_REFERENCE_ACTION_CASCADE
		if i%2 == 0 {
			action = pb.ReferenceAction_REFERENCE_ACTION_RESTRICT
		}
		link := updateLink{model.NewConstraintKey(child, "child"), model.NewConstraintKey(root, "parent"), action}
		graph[root] = append(graph[root], link)
		graph[child] = []updateLink{link}
	}
	b.ReportAllocs()
	for b.Loop() {
		tables, err := graph.participants(b.Context(), root, n+1, 1)
		if err != nil || len(tables.Reads) != n+1 || len(tables.Writes) != n/2+1 {
			b.Fatalf("readers=%d writers=%d: %v", len(tables.Reads), len(tables.Writes), err)
		}
	}
}

// BenchmarkIsolatedWriters inventories two writers among 1,024 tables without constraint definitions.
func BenchmarkIsolatedWriters(b *testing.B) {
	const n = 1024
	base := model.CatalogSnapshot{Tables: make(map[model.TableName]model.ImTable, n)}
	var writers [2]model.TableID
	for i := range n {
		name := model.NewTableName("inventory", strconv.Itoa(i))
		table := model.Table{Name: name}
		binary.BigEndian.PutUint64(table.ID[8:], uint64(i+1))
		base.Tables[name] = table.Immutable()
		if i < len(writers) {
			writers[i] = table.ID
		}
	}
	snap := base.Immutable()
	limits := UpdateRuleLimits{n, 1}
	b.ReportAllocs()
	for b.Loop() {
		if err := limits.isolatedPair(b.Context(), snap, writers); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkUpdateDirectLinks inventories one target FK among 1,024 unrelated FKs on a frozen fixture.
func BenchmarkUpdateDirectLinks(b *testing.B) {
	const others = 1024
	edges := []discoveryEdge{{1, 2, pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION}}
	for range others {
		edges = append(edges, discoveryEdge{2, 3, pb.ReferenceAction_REFERENCE_ACTION_CASCADE})
	}
	snapshot := discoveryActions(b, 3, edges, true)
	base := snapshot.Immutable()
	limits := UpdateRuleLimits{3, 3 + len(edges)}
	b.ReportAllocs()
	for b.Loop() {
		links, err := limits.direct(b.Context(), base, model.TableID{1})
		if err != nil || len(links) != 1 || links[0].child.Table() != (model.TableID{1}) {
			b.Fatalf("direct links %v, err %v", links, err)
		}
	}
}

// BenchmarkUpdateSelfProfile checks all 1,024 self-references without needing their individual key identities.
func BenchmarkUpdateSelfProfile(b *testing.B) {
	edges := make([]discoveryEdge, 1024)
	for i := range edges {
		edges[i] = discoveryEdge{1, 1, pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION}
	}
	snapshot := discoveryActions(b, 1, edges, true)
	base := snapshot.Immutable()
	limits := UpdateRuleLimits{1, len(edges) + 1}
	b.ReportAllocs()
	for b.Loop() {
		if err := limits.profile(b.Context(), base, model.TableID{1}, true); err != nil {
			b.Fatal(err)
		}
	}
}

// TestUpdateDirectLinks distinguishes the two table roles, the referenced key and ON UPDATE from ON DELETE.
func TestUpdateDirectLinks(t *testing.T) {
	t.Parallel()
	const cascade = pb.ReferenceAction_REFERENCE_ACTION_CASCADE
	const restrict = pb.ReferenceAction_REFERENCE_ACTION_RESTRICT
	edges := []discoveryEdge{{1, 2, cascade}, {3, 1, cascade}, {1, 1, cascade}, {2, 3, cascade}}
	base := discoverySnapshot(t, 3, edges)
	links, err := (UpdateRuleLimits{3, 7}).direct(t.Context(), base.Immutable(), model.TableID{1})
	if err != nil {
		t.Fatal(err)
	}
	want := map[updateLink]bool{}
	for n, edge := range edges[:3] {
		want[updateLink{model.NewConstraintKey(model.TableID{edge.child}, discoveryID(100+n)),
			model.NewConstraintKey(model.TableID{edge.parent}, discoveryID(int(edge.parent))), restrict}] = true
	}
	got := map[updateLink]bool{}
	for _, link := range links {
		got[link] = true
	}
	if len(links) != len(want) || !maps.Equal(got, want) {
		t.Fatalf("direct UPDATE links: got %v, want %v", links, want)
	}
}

// TestUpdateRuleIsolation distinguishes all FK roles from unrelated definitions and enforces whole-catalog bounds.
func TestUpdateRuleIsolation(t *testing.T) {
	t.Parallel()
	const unsupported = pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION
	const full = pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED
	tests := []struct {
		name          string
		child, parent byte
		limits        UpdateRuleLimits
		wantErr       pb.ErrorKind
	}{
		{"Success: unrelated FK at exact bounds", 2, 3, UpdateRuleLimits{3, 4}, 0},
		{"Error: target references another table", 1, 2, UpdateRuleLimits{3, 4}, unsupported},
		{"Error: another table references target", 2, 1, UpdateRuleLimits{3, 4}, unsupported},
		{"Error: target references itself", 1, 1, UpdateRuleLimits{3, 4}, unsupported},
		{"Error: unrelated table exceeds bound", 2, 3, UpdateRuleLimits{2, 4}, full},
		{"Error: unrelated definition exceeds bound", 2, 3, UpdateRuleLimits{3, 3}, full},
		{"Error: unrelated FK names a missing parent", 2, 4, UpdateRuleLimits{3, 4}, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
	}
	for _, test := range tests {
		s := discoverySnapshot(t, 3, []discoveryEdge{{test.child, test.parent, pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION}})
		err := test.limits.profile(t.Context(), s.Immutable(), model.TableID{1}, false)
		if (err != nil) != (test.wantErr != 0) || err != nil && errors.Details(err).GetKind() != test.wantErr {
			t.Errorf("%s: wrong isolation branch: %v", test.name, err)
		}
		wantSelf := test.wantErr
		if test.child == 1 && test.parent == 1 {
			wantSelf = 0
		}
		err = test.limits.profile(t.Context(), s.Immutable(), model.TableID{1}, true)
		if (err != nil) != (wantSelf != 0) || err != nil && errors.Details(err).GetKind() != wantSelf {
			t.Errorf("%s: wrong self-reference profile branch: %v", test.name, err)
		}
	}
}
