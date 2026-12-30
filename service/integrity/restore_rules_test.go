package integrity

import (
	"slices"
	"strconv"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// TestRestoreIdentifierSchema requires a bounded, hydrated schema before evaluating a constrained restore's keys.
func TestRestoreIdentifierSchema(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	rule, err := model.FreezeConstraint(ctx, &pb.Constraint{Id: discoveryID(1), Name: "u", Definition: &pb.Constraint_Unique{
		Unique: &pb.KeyConstraint{FieldIds: []int32{1}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	table := model.Table{Constraints: []model.Constraint{rule}}
	wide := &pb.Schema{}
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	for i := range 65 {
		wide.Fields = append(wide.Fields, &pb.Field{Id: int32(i + 1), Name: "col" + strconv.Itoa(i), Type: typ})
	}
	frozen, err := model.FreezeSchema(ctx, wide)
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name   string
		schema model.Schema
		kind   pb.ErrorKind
	}{
		{"Error: key on oversized flat restore", frozen, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{"Error: key without restored schema", model.Schema{}, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
	} {
		if err := restoreIdentifiers(ctx, table.Immutable(), test.schema); err == nil || errors.Details(err).GetKind() != test.kind {
			t.Errorf("%s: wrong restore refusal: %v", test.name, err)
		}
	}
}

// TestRestoreIdentifiers checks native identifier eligibility on the restored physical field IDs. A nullable
// component disqualifies a composite key; a key containing only required fields cannot be silently omitted.
func TestRestoreIdentifiers(t *testing.T) {
	t.Parallel()
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	schema, err := model.FreezeSchema(t.Context(), &pb.Schema{Fields: []*pb.Field{
		{Id: 7, Name: "id", Type: typ, Required: true}, {Id: 2, Name: "other", Type: typ},
	}})
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name    string
		fields  []int32
		primary bool
		wantErr pb.ErrorKind
	}{
		{"Success: nullable component in the current key", []int32{7, 2}, true, 0},
		{"Error: required PK component needs an identifier mapping", []int32{7}, true, pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{"Error: required UNIQUE component needs an identifier mapping", []int32{7}, false, pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{"Error: missing key component is not a nullable field", []int32{3}, true, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
	} {
		key := &pb.KeyConstraint{FieldIds: test.fields}
		w := &pb.Constraint{Id: discoveryID(1), Name: "key", Definition: &pb.Constraint_Unique{Unique: key}}
		if test.primary {
			w.Definition = &pb.Constraint_PrimaryKey{PrimaryKey: key}
		}
		c, err := model.FreezeConstraint(t.Context(), w)
		if err != nil {
			t.Fatal(err)
		}
		table := model.Table{Constraints: []model.Constraint{c}}
		err = restoreIdentifiers(t.Context(), table.Immutable(), schema)
		if (err != nil) != (test.wantErr != 0) || err != nil && errors.Details(err).GetKind() != test.wantErr {
			t.Fatalf("%s: wrong identifier decision: %v", test.name, err)
		}
	}
}

// TestDiscoverRestoreRules checks direction, self-reference and shared incident endpoints without interpreting
// CASCADE as an additional writer. The unchanged peer's other definitions still count against discovery limits.
func TestDiscoverRestoreRules(t *testing.T) {
	t.Parallel()
	const cascade = pb.ReferenceAction_REFERENCE_ACTION_CASCADE
	edges := []discoveryEdge{{1, 1, cascade}, {2, 1, cascade}, {1, 2, cascade}, {3, 2, cascade}, {4, 3, cascade}}
	base := discoveryActions(t, 4, edges, true)
	v := base.Immutable()
	key := func(table byte, id int) model.ConstraintKey {
		return model.NewConstraintKey(model.TableID{table}, discoveryID(id))
	}

	for _, test := range []struct {
		name        string
		targets     []model.TableID
		peers, defs int
		wantErr     pb.ErrorKind
	}{
		{"Success: reversed explicit targets do not double count an incident FK", []model.TableID{{2}, {1}}, 3, 9, 0},
		{"Success: only target one does not expand its unchanged peer", []model.TableID{{1}}, 2, 9, 0},
		{"Error: unchanged peer exceeds declared participant bound", []model.TableID{{2}, {1}}, 2, 9, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{"Error: unrelated definition exceeds whole catalog budget", []model.TableID{{1}}, 2, 8, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{"Error: second explicit target missing", []model.TableID{{1}, {5}}, 3, 9, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: duplicate target", []model.TableID{{1}, {1}}, 3, 9, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
	} {
		got, err := DiscoverRestoreRules(t.Context(), RestoreRuleArgs{Snapshot: v, Targets: test.targets, Limits: UpdateRuleLimits{4, test.defs}, Participants: test.peers})
		if test.wantErr != 0 {
			if err == nil || errors.Details(err).GetKind() != test.wantErr || got.Reads != nil || got.Local != nil || got.Foreign != nil {
				t.Fatalf("%s: partial inventory or wrong error: %+v %v", test.name, got, err)
			}
			continue
		}
		reads := []model.TableID{{1}, {2}}
		local := []model.ConstraintKey{key(1, 1)}
		foreign := []RestoreForeignRule{{key(1, 100), key(1, 1)}, {key(1, 102), key(2, 2)}, {key(2, 101), key(1, 1)}}
		if len(test.targets) == 2 {
			reads = append(reads, model.TableID{3})
			local = append(local, key(2, 2))
			foreign = append(foreign, RestoreForeignRule{key(3, 103), key(2, 2)})
		}
		if err != nil || !slices.Equal(got.Reads, reads) || !slices.Equal(got.Local, local) || !slices.Equal(got.Foreign, foreign) {
			t.Fatalf("%s: wrong inventory: %+v %v", test.name, got, err)
		}
	}
}

// BenchmarkRestoreInventory measures a one-table restore while most foreign keys connect unchanged tables.
func BenchmarkRestoreInventory(b *testing.B) {
	const n = 96
	var edges []discoveryEdge
	for i := 2; i <= n; i++ {
		edges = append(edges, discoveryEdge{byte(i), byte(i - 1), pb.ReferenceAction_REFERENCE_ACTION_RESTRICT})
	}
	base := discoveryActions(b, n, edges, true)
	a := RestoreRuleArgs{Snapshot: base.Immutable(), Targets: []model.TableID{{1}},
		Limits: UpdateRuleLimits{n, n + len(edges)}, Participants: 2}
	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		out, err := DiscoverRestoreRules(ctx, a)
		if err != nil || len(out.Reads) != 2 || len(out.Local) != 1 || len(out.Foreign) != 1 {
			b.Fatalf("wrong restore inventory: %+v, %v", out, err)
		}
	}
}
