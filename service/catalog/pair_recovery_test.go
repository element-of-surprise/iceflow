package catalog_test

import (
	"fmt"
	"testing"

	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// pairInventoryStore observes ordering for one candidate in one synchronous grant check. It optionally changes the
// candidate's size or digest in the actual ordered listing, without changing any stored bytes or provider cells.
type pairInventoryStore struct {
	blob.Store
	watch, change string
	early         bool
	lists, reads  int
}

// Get records whether a candidate read preceded the final listing response.
func (s *pairInventoryStore) Get(ctx context.Context, loc string) (blob.Object, error) {
	if loc == s.watch {
		s.reads++
		s.early = s.early || s.lists != 4
	}
	return s.Store.Get(ctx, loc)
}

// List forwards the inventory with the configured fault and records the last successful prefix completion.
func (s *pairInventoryStore) List(ctx context.Context, prefix string, visit func(blob.ObjectInfo) error) error {
	err := s.Store.List(ctx, prefix, func(item blob.ObjectInfo) error {
		if item.Ref.Location == s.watch {
			switch s.change {
			case "size":
				item.Ref.Size++
			case "digest":
				item.Ref.Digest[0] ^= 1
			}
		}
		return visit(item)
	})
	if err == nil {
		s.lists++
	}
	return err
}

// checkListedPair distinguishes unavoidable exhaustion from double counting one or both visible creates. A visible
// target is never GET-checked; both parts of its listed reference must agree with the durable enrollment.
func checkListedPair(t *testing.T, fb *fakeBlob, sc catalog.Scope, cap, n int64, ids [3]model.TransactionID) {
	t.Helper()
	tests := []struct {
		name, change string
		extra        int64
		want         errors.Type
	}{
		{"Error: listed bytes alone prevent the grant", "", 0, errors.TypeTemporaryUnavailable},
		{"Error: grant still too large after removing all double counting", "", 1, errors.TypeResourceExhausted},
		{"Error: listed size disagrees with enrollment", "size", 0, errors.TypeCorruptMetadata},
		{"Error: listed digest disagrees with enrollment", "digest", 0, errors.TypeCorruptMetadata},
	}
	for _, test := range tests {
		rel := chTxRel(ids[1], "identity.pb")
		_, listed := fb.object(rel)
		other := &pairInventoryStore{Store: fb.client(fmt.Sprintf("%s-peer-listed-%t", test.name, listed), 1), watch: fb.location(rel)}
		s := &pairInventoryStore{Store: other, watch: fb.location(chTxRel(ids[0], "identity.pb")), change: test.change}
		p, err := catalog.ProbeCanonicalPool(t.Context(), func() blob.Store { return s }, sc, cap)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := catalog.ProbeOpenCell(p, t.Context(), ids[2], n+test.extra); fakeTypeOf(err) != test.want || s.reads != 0 {
			t.Fatalf("%s: grant error %v, listed target GETs %d", test.name, err, s.reads)
		}
		wantReads := 0
		if !listed && test.change == "" {
			wantReads = 1
		}
		if other.early || other.reads != wantReads {
			t.Fatalf("%s: peer GETs %d, want %d after complete listing", test.name, other.reads, wantReads)
		}
	}
}

// checkOmittedReadFaults tries the otherwise exact-fit grant against both omitted identities in turn. Neither
// post-list GET may hide a response cleanup failure, publish the allocation, or create the new provider cell.
func checkOmittedReadFaults(t *testing.T, fb *fakeBlob, sc catalog.Scope, cap, n int64, ids [3]model.TransactionID) {
	t.Helper()
	root := catalog.ProbeCanonicalRoot
	original, ok := fb.object(root)
	if !ok {
		t.Fatal("missing allocation root")
	}
	tx := ids[2]
	for _, id := range ids[:2] {
		fault := errors.New("omitted identity GET cleanup failed")
		trace := &pairInventoryStore{Store: fb.client("pair-fault-"+string(id), 1), watch: fb.location(chTxRel(id, "identity.pb"))}
		reader := &cellReadFault{Store: trace, location: trace.watch, nth: 1, fault: fault}
		p, err := catalog.ProbeCanonicalPool(t.Context(), func() blob.Store { return reader }, sc, cap)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := catalog.ProbeOpenCell(p, t.Context(), tx, n); !errors.Is(err, fault) || reader.calls != 1 {
			t.Fatalf("grant ignored omitted-target failure for %s: %v, calls %d", id, err, reader.calls)
		}
		if trace.early || trace.reads != 1 {
			t.Fatalf("missing-target GET for %s did not follow the last List return", id)
		}
		if now, ok := fb.object(root); !ok || now.ETag != original.ETag {
			t.Fatal("post-list GET failure changed the allocation root")
		}
		if _, ok := fb.object(root + ".cells/" + string(tx) + ".pb"); ok {
			t.Fatal("post-list GET failure provisioned a cell")
		}
	}
}
