//go:build iceflow_iceberg_interop

package iceberg_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
)

// TestEvolvedRestore reopens five private PyIceberg metadata files with iceberg-go, checking that a single
// replacement restores data and schema together without rewinding sequence numbers or subsequent field IDs.
// After append, filtering the reused name distinguishes the new text from NULL on the restored rows. Selecting
// either earlier head by snapshot ID through the final metadata must return that head's column names and rows.
// The only transaction runs inside the local reference library; this is not Iceflow transaction evidence.
func TestEvolvedRestore(t *testing.T) {
	t.Parallel()
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	python := os.Getenv("ICEFLOW_ICEBERG_PYTHON")
	if python == "" {
		python = "python3"
	}
	cmd := exec.CommandContext(t.Context(), python, "-B", "evolved_restore.py", dir)
	var diagnostics bytes.Buffer
	cmd.Stderr = &diagnostics
	data, err := cmd.Output()
	if err != nil {
		t.Fatalf("evolved restore: %v: %s", err, &diagnostics)
	}
	var paths []string
	if err := json.Unmarshal(data, &paths); err != nil || len(paths) != 5 {
		t.Fatalf("expected five exact versions: %v", err)
	}
	var versions []table.Metadata
	for _, path := range paths {
		u, err := url.Parse(path)
		if err != nil || u.Scheme != "file" || u.Host != "" {
			t.Fatalf("not a local metadata URI: %s", path)
		}
		rel, err := filepath.Rel(dir, u.Path)
		if err != nil || !filepath.IsLocal(rel) {
			t.Fatalf("outside private fixture: %s", path)
		}
		raw, err := os.ReadFile(u.Path)
		if err != nil {
			t.Fatal(err)
		}
		m, err := table.ParseMetadataBytes(raw)
		if err != nil {
			t.Fatal(err)
		}
		versions = append(versions, m)
	}
	old, base, child, later := versions[0], versions[1], versions[2], versions[3]
	for _, v := range versions {
		if v.TableUUID() != old.TableUUID() || v.FormatVersion() != 2 || v.CurrentSnapshot() == nil {
			t.Fatal("wrong table identity or missing snapshot")
		}
	}
	head, newHead := base.CurrentSnapshot(), child.CurrentSnapshot()
	if newHead.ParentSnapshotID == nil || *newHead.ParentSnapshotID != head.SnapshotID || base.SnapshotByID(newHead.SnapshotID) != nil ||
		newHead.SequenceNumber != base.LastSequenceNumber()+1 || child.LastSequenceNumber() != newHead.SequenceNumber ||
		newHead.ManifestList == head.ManifestList || newHead.ManifestList == old.CurrentSnapshot().ManifestList {
		t.Fatal("expected a fresh replacement list and snapshot descending from current")
	}
	if old.CurrentSchema().ID == base.CurrentSchema().ID || child.CurrentSchema().ID != old.CurrentSchema().ID ||
		child.LastColumnID() != base.LastColumnID() || later.LastColumnID() != child.LastColumnID()+1 ||
		later.CurrentSnapshot().SnapshotID != newHead.SnapshotID {
		t.Fatal("wrong restored schema, allocator or subsequent head")
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := root.Close(); err != nil {
			t.Error(err)
		}
	}()
	prefix := (&url.URL{Scheme: "file", Path: dir + "/"}).String()
	fs := iceio.FS(root.FS(), iceio.WithNamePreprocessor(func(name string) string {
		if rel, ok := strings.CutPrefix(name, prefix); ok && filepath.IsLocal(rel) {
			return rel
		}
		return ".."
	}))
	for _, test := range []struct {
		name    string
		version int
		names   []string
		values  [][]string
		option  table.ScanOption
	}{
		{"Success: current has intervening data and field", 1, []string{"renamed", "marker"}, [][]string{{"2"}, {"91"}}, nil},
		{"Success: restored duplicates under original field name", 2, []string{"id"}, [][]string{{"1", "1"}}, nil},
		{"Success: new field named marker has not reused its former value", 3, []string{"id", "marker"}, [][]string{{"1", "1"}, {"NULL", "NULL"}}, nil},
		{"Success: historical files still readable", 0, []string{"id"}, [][]string{{"1", "1"}}, nil},
		{"Success: reused text field matches only the appended row", 4, []string{"id", "marker"}, [][]string{{"3"}, {"91"}},
			table.WithRowFilter(iceberg.EqualTo(iceberg.Reference("marker"), "91"))},
		{"Success: both restored rows lack the appended field", 4, []string{"id", "marker"}, [][]string{{"1", "1"}, {"NULL", "NULL"}},
			table.WithRowFilter(iceberg.IsNull(iceberg.Reference("marker")))},
		{"Success: pre-restore snapshot through final metadata", 4, []string{"renamed", "marker"}, [][]string{{"2"}, {"91"}},
			table.WithSnapshotID(head.SnapshotID)},
		{"Success: restored snapshot through final metadata", 4, []string{"id"}, [][]string{{"1", "1"}},
			table.WithSnapshotID(newHead.SnapshotID)},
	} {
		tbl := table.New([]string{"test", "items"}, versions[test.version], paths[test.version], func(context.Context) (iceio.IO, error) { return fs, nil }, nil)
		var opts []table.ScanOption
		if test.option != nil {
			opts = append(opts, test.option)
		}
		rows, err := tbl.Scan(opts...).ToArrowTable(t.Context())
		if err != nil {
			t.Fatalf("%s: %v", test.name, err)
		}
		defer rows.Release()
		if rows.NumCols() != int64(len(test.names)) || rows.NumRows() != int64(len(test.values[0])) {
			t.Fatalf("%s: wrong batch shape", test.name)
		}
		for i, name := range test.names {
			col := rows.Column(i)
			var got []string
			for _, chunk := range col.Data().Chunks() {
				for n := 0; n < chunk.Len(); n++ {
					if chunk.IsNull(n) {
						got = append(got, "NULL")
					} else {
						got = append(got, chunk.ValueStr(n))
					}
				}
			}
			if col.Name() != name || !slices.Equal(got, test.values[i]) {
				t.Fatalf("%s: column %s returned %v", test.name, col.Name(), got)
			}
		}
	}
}
