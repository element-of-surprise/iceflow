//go:build iceflow_iceberg_interop

package catalog_test

import (
	"testing"
	"time"

	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/tableio"
	"github.com/gostdlib/base/values/sizes"
)

// TestProtectedCompactionInputs selects exactly two confirmed live files from the later fixture version, not
// the single earlier file. The inclusive size threshold and fresh READ checks apply even to warmed objects.
func TestProtectedCompactionInputs(t *testing.T) {
	t.Parallel()
	e := newGGEnv(t, ggOptions{})
	old, current := writeNamedFlatRoots(t, e, flatWriter{binding: e.tables.Items, dir: t.TempDir(), profile: "self-update"})
	for _, b := range []testBinding{old, current} {
		ptr := e.publish(e.fb.clock.Now(), ggTable(e, b))
		e.fb.seed(ptr.Rel, ptr.Raw)
	}
	p := attachTableResolver(t, e)
	store := e.fb.client(crClient, 1)
	m, err := tableio.New(t.Context(), tableio.NewArgs{Store: store, Cache: crCache(t, store, crDir(t), 8), UploadLimit: 1})
	if err != nil {
		t.Fatal(err)
	}
	pin := e.cursor(4, current.TableID)
	ctx := auth.WithPrincipal(t.Context(), pin.Principal)
	selection := func(n int) tableio.MetadataRead {
		t.Helper()
		id := modelID(t, model.ParseSnapshotID, e.ids[n])
		view, key, err := p.s.AtRecord(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		tb, ok := view.GetTables().Get(model.NewTableName(current.Namespace, current.Table))
		if !ok {
			t.Fatal("missing compaction fixture table")
		}
		return tableio.MetadataRead{Table: tb, Snapshot: id, Record: key, Credential: pin.Credential, Deadline: pin.Deadline, CloseTimeout: time.Second}
	}
	head, first := selection(4), selection(3)
	c, err := m.CaptureCompaction(ctx, p.s, head, sizes.MiB)
	if err != nil || c == nil || c.Rows.Batch.NumRows() != 2 || c.Image.Table.GetMetadata().Location != current.Metadata.Location {
		t.Fatalf("wrong compaction input: %v", err)
	}
	var largest int64
	files := 0
	for _, o := range c.Image.Objects {
		if o.Object.Role == catalog.RoleData {
			files++
			largest = max(largest, int64(len(o.Bytes)))
		}
	}
	if files != 2 || largest < 2 {
		t.Fatal("expected two real nonempty Parquet files")
	}
	tests := []struct {
		name string
		r    tableio.MetadataRead
		size int64
		want bool
	}{
		{"Success: both files fit exact threshold", head, largest, true},
		{"Success: no candidate when one file exceeds threshold", head, largest - 1, false},
		{"Success: the older single file is not a merge", first, sizes.MiB, false},
	}
	for _, test := range tests {
		got, err := m.CaptureCompaction(ctx, p.s, test.r, test.size)
		if err != nil || (got != nil) != test.want {
			t.Fatalf("%s: candidate %v, error %v", test.name, got != nil, err)
		}
	}
	e.access.policy.revoke(pin.Principal)
	if got, err := m.CaptureCompaction(ctx, p.s, head, largest); got != nil || fakeTypeOf(err) != errors.TypeUnauthorized {
		t.Fatalf("revoked READ could inspect warmed compaction inputs: %v", err)
	}
	if _, live := ptRegistrations(t, e); live != 0 {
		t.Fatalf("leaked %d registrations", live)
	}
}
