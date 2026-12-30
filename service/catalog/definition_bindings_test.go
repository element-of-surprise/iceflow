package catalog_test

import (
	"testing"
	"uuid"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// TestBindDefinitions compares the authenticated record with its pointer and the semantic hashes with independent preimages.
// Changing only an unselected table must affect the graph, never the selected empty set or a historical read.
func TestBindDefinitions(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	e := newGGEnv(t, ggOptions{})
	s := attachTableResolver(t, e).s
	item, order := ggTable(e, e.tables.Items), ggTable(e, e.tables.OrdersV1)
	id := e.tables.Items.TableID
	type expected struct {
		snapshot           model.SnapshotID
		graph, set, record model.Digest
	}
	var versions []expected
	for _, constraints := range [][]*pb.Constraint{nil, {ckPK(uuid.New().String(), "pk", 1)}} {
		order.Constraints = constraints
		ptr := e.publish(e.fb.clock.Now(), item, order)
		e.fb.seed(ptr.Rel, ptr.Raw)
		v, err := s.Current(ctx)
		if err != nil {
			t.Fatal(err)
		}
		oracle := ckStates(t, v.Snapshot.GetTables())
		for _, tb := range v.Snapshot.GetTables().All() {
			got, err := catalog.ConstraintSetDigest(ctx, tb)
			if err != nil || got != oracle.sets[tb.GetID()] {
				t.Fatalf("local definition digest disagrees with publication preimage for %s: %v", tb.GetID(), err)
			}
		}
		versions = append(versions, expected{v.Snapshot.GetID(), ckDigest(t, oracle.graph), oracle.sets[id], v.Pointer.Snapshot.Digest})
	}
	if versions[0].graph == versions[1].graph || versions[0].set != versions[1].set {
		t.Fatal("fixture did not isolate an unselected constraint change")
	}
	for _, want := range versions {
		got, err := s.BindDefinitions(ctx, want.snapshot, []model.TableID{id})
		set, ok := got.Sets.Get(id)
		if err != nil || got.Record != want.record || got.Graph != want.graph || got.Sets.Len() != 1 || !ok || set != want.set {
			t.Fatalf("snapshot %s: incorrect record, graph or selected definition digest: %v", want.snapshot, err)
		}
	}
	tests := []struct {
		name      string
		ids       []model.TableID
		preflight bool
	}{
		{"Error: empty selection", nil, true},
		{"Error: nil table UUID", []model.TableID{{}}, true},
		{"Error: duplicate UUID", []model.TableID{id, id}, true},
		{"Error: descending UUIDs", []model.TableID{{2}, {1}}, true},
		{"Error: missing table after valid participant", []model.TableID{id, {255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255}}, false},
	}
	for _, test := range tests {
		before := len(e.fb.events())
		got, err := s.BindDefinitions(ctx, versions[0].snapshot, test.ids)
		if errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT || got.Sets.Len() != 0 || got.Graph != (model.Digest{}) ||
			got.Record != (model.Digest{}) || test.preflight != (len(e.fb.events()) == before) {
			t.Fatalf("%s: wrong refusal, partial result or unexpected I/O: %v", test.name, err)
		}
	}
	stopped, cancel := context.WithCancel(ctx)
	cancel()
	mark := len(e.fb.events())
	got, err := s.BindDefinitions(stopped, versions[0].snapshot, nil)
	if !errors.Is(err, context.Canceled) || got.Sets.Len() != 0 || got.Graph != (model.Digest{}) ||
		got.Record != (model.Digest{}) || len(e.fb.events()) != mark {
		t.Fatalf("canceled caller should stop before selection validation: %v", err)
	}
	if err := s.Close(ctx); err != nil {
		t.Fatal(err)
	}
	mark = len(e.fb.events())
	got, err = s.BindDefinitions(stopped, versions[0].snapshot, []model.TableID{id})
	if rcCheckErr(err, true, errors.TypeTemporaryUnavailable, rcRetryable) != "" || errors.Is(err, context.Canceled) ||
		got.Sets.Len() != 0 || got.Graph != (model.Digest{}) || got.Record != (model.Digest{}) || len(e.fb.events()) != mark {
		t.Fatalf("closed catalog should report service unavailability, not caller cancellation: %v", err)
	}
}
