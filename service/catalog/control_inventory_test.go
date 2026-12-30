package catalog_test

import (
	"strings"
	"testing"
	"uuid"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// inventoryReply corrupts the reported version in the last counted tree and can suppress the visitor's error.
type inventoryReply struct {
	blob.Store
	tag      blob.ETag
	suppress bool
}

// List forwards the real listing with the configured version substitution on maintenance entries.
func (s inventoryReply) List(ctx context.Context, prefix string, visit func(blob.ObjectInfo) error) error {
	return s.Store.List(ctx, prefix, func(i blob.ObjectInfo) error {
		if prefix == "maintenance/" {
			i.ETag = s.tag
		}
		err := visit(i)
		if s.suppress {
			return nil
		}
		return err
	})
}

// TestGrantListingEvidence requires every counted entry to pass the inventory visitor before allocating.
// In particular, swallowing a rejected entry must not make its bytes available for a new grant.
func TestGrantListingEvidence(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		tag      blob.ETag
		suppress bool
		grant    int64
		wantErr  bool
	}{
		{"Success: exact fit with confirmed version", `"v"`, false, 7, false},
		{"Error: weak version cannot support an exact-fit grant", `W/"v"`, false, 7, true},
		{"Error: missed entry cannot fund an oversized grant", "", true, 10, true},
	}
	for _, test := range tests {
		rec, sc := slotIdentity(t)
		cells, target := newFakeBlob(t, "provider", "p"), newFakeBlob(t, sc.Container, sc.Prefix)
		tag := cells.seed("pool.pb", canonicalRoot(t, sc, 10))
		target.seed("maintenance/occupied", []byte("abc"))
		p := catalog.ProbeScopePool(cells.client("p", 1), inventoryReply{target.client("t", 1), test.tag, test.suppress}, cells.location("pool.pb"), sc, 10)
		_, err := catalog.ProbeOpenCell(p, t.Context(), model.TransactionID(rec.TransactionId), test.grant)
		o, _ := cells.object("pool.pb")
		if (err != nil) != test.wantErr || test.wantErr && (fakeTypeOf(err) != errors.TypeCorruptMetadata || tag != o.ETag || len(cells.journal(fakeSent, func(r fakeRequest) bool { return r.Op == fakePut })) != 0) {
			t.Errorf("%s: grant %v, root changed %v", test.name, err, tag != o.ETag)
		}
	}
}

// TestIdleInventory holds a listing across enrollment, then observes the same pool before and after the new
// effect is reconciled. Only the final idle pass may return totals, including the pre-existing control object.
func TestIdleInventory(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	rec, scope := slotIdentity(t)
	tx := model.TransactionID(rec.TransactionId)
	data, status := chMarshal(t, rec), chMarshal(t, chStatusRecord(rec, 0, 0))
	grant := int64(len(data) + len(status))
	const root = "pool.pb"
	fb, targets := newFakeBlob(t, "provider", "p"), newFakeBlob(t, scope.Container, scope.Prefix)
	fb.seed(root, chMarshal(t, &dispatch.ScopeCells{FormatVersion: 1, Account: scope.Account, Container: scope.Container, Prefix: scope.Prefix, Capacity: grant + 3}))
	targets.seed("control/existing", []byte("abc"))
	p := catalog.ProbeScopePool(fb.client("p", 1), targets.client("t", 1), fb.location(root), scope, grant+3)
	s, err := catalog.ProbeOpenCell(p, ctx, tx, grant)
	if err != nil {
		t.Fatal(err)
	}
	h := targets.arm(fakeFault{Match: func(r fakeRequest) bool { return r.Op == fakeList }, Hold: true})
	var count, n int64
	var scanErr error
	g := context.Pool(ctx).Group()
	g.Go(ctx, func(ctx context.Context) error {
		count, n, scanErr = catalog.ProbeIdleInventory(ctx, p)
		return nil
	})
	h.InFlight()
	_, beginErr := catalog.ProbeBegin(s, ctx, uuid.New(), data, int64(len(status)))
	h.Apply()
	h.Respond(fakeAnswered)
	if err := g.Wait(ctx); err != nil || beginErr != nil || fakeTypeOf(scanErr) != errors.TypeTemporaryUnavailable || count != 0 || n != 0 {
		t.Fatalf("overlapped scan: %d, %d, %v; begin %v, join %v", count, n, scanErr, beginErr, err)
	}
	before := len(targets.events())
	count, n, scanErr = catalog.ProbeIdleInventory(ctx, p)
	if fakeTypeOf(scanErr) != errors.TypeTemporaryUnavailable || count != 0 || n != 0 || len(targets.events()) != before {
		t.Fatalf("pending scan was not refused before target I/O: %d, %d, %v", count, n, scanErr)
	}
	if err := catalog.ProbeReconcile(s, ctx); err != nil {
		t.Fatal(err)
	}
	count, n, scanErr = catalog.ProbeIdleInventory(ctx, p)
	if scanErr != nil || count != 2 || n != int64(3+len(data)) {
		t.Fatalf("idle scan: %d, %d, %v", count, n, scanErr)
	}
}

// TestCountedGrowth admits a new grant against existing catalog bytes and an unfinished grant. Materializing
// identity bytes moves them from the grant to the inventory without increasing or decreasing total headroom.
func TestCountedGrowth(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		observed bool
	}{
		{"Success: unused grant fully held", false},
		{"Success: observed identity counted once and status reservation retained", true},
	}
	for _, test := range tests {
		ctx := t.Context()
		rec, scope := slotIdentity(t)
		tx := model.TransactionID(rec.TransactionId)
		data, status := chMarshal(t, rec), chMarshal(t, chStatusRecord(rec, 0, 0))
		grant := int64(len(data) + len(status))
		const root = "pool.pb"
		capacity := grant + 5
		fb, targets := newFakeBlob(t, "provider", "p"), newFakeBlob(t, scope.Container, scope.Prefix)
		fb.seed(root, chMarshal(t, &dispatch.ScopeCells{FormatVersion: 1, Account: scope.Account, Container: scope.Container, Prefix: scope.Prefix, Capacity: capacity}))
		targets.seed("maintenance/existing", []byte("abc"))
		p := catalog.ProbeScopePool(fb.client("p", 1), targets.client("t", 1), fb.location(root), scope, capacity)
		s, err := catalog.ProbeOpenCell(p, ctx, tx, grant)
		if err != nil {
			t.Fatal(err)
		}
		if test.observed {
			if _, err := catalog.ProbeBegin(s, ctx, uuid.New(), data, int64(len(status))); err != nil {
				t.Fatal(err)
			}
			if err := catalog.ProbeReconcile(s, ctx); err != nil {
				t.Fatal(err)
			}
		}
		other := model.TransactionID(strings.Repeat("f", 64))
		before, _ := fb.object(root)
		_, err = catalog.ProbeOpenCell(p, ctx, other, 3)
		after, _ := fb.object(root)
		if fakeTypeOf(err) != errors.TypeResourceExhausted || before.ETag != after.ETag {
			t.Fatalf("%s: over-capacity grant changed root or was not refused: %v", test.name, err)
		}
		if _, err := catalog.ProbeOpenCell(p, ctx, other, 2); err != nil {
			t.Fatalf("%s: exact fit: %v", test.name, err)
		}
	}
}

// TestControlInventory streams paged counted prefixes including an empty object and names whose escaped
// location order differs from raw blob-name order. A failure in the last prefix cannot return partial totals.
func TestControlInventory(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		wantErr bool
	}{
		{"Success: complete paginated inventory", false},
		{"Error: bad metadata in last counted prefix", true},
	}
	for _, test := range tests {
		fb := newFakeBlob(t, chScope.Container, chScope.Prefix)
		fb.setPageSize(1)
		for _, obj := range []struct {
			name string
			n    int
		}{
			{"catalog/current.pb", 3}, {"transactions/first", 7}, {"transactions/é", 9},
			{"control/registry.pb", 0}, {"maintenance/final", 11}, {"tables/large", 100},
			{"catalogue/not-counted", 50}, {"transactions-old/status", 23},
		} {
			fb.seed(obj.name, make([]byte, obj.n))
		}
		if test.wantErr {
			fb.dropDigest("maintenance/final")
		}
		provider := newFakeBlob(t, "provider", "p")
		p := catalog.ProbeScopePool(provider.client("provider", 1), fb.client("target", 1), provider.location("pool.pb"), chScope, 100)
		count, n, err := catalog.ProbeInventory(t.Context(), p)
		if (err != nil) != test.wantErr || (test.wantErr && (count != 0 || n != 0)) || (!test.wantErr && (count != 5 || n != 30)) {
			t.Fatalf("%s: count %d, bytes %d, err %v", test.name, count, n, err)
		}
		if len(provider.events()) != 0 || len(fb.journal(fakeSent, func(r fakeRequest) bool { return r.Op != fakeList })) != 0 {
			t.Fatalf("%s: inventory performed non-list I/O", test.name)
		}
	}
}
