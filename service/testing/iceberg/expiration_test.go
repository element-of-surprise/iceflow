//go:build iceflow_iceberg_interop

package iceberg_test

import (
	"crypto/sha256"
	"encoding/json"
	"io/fs"
	"maps"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/apache/iceberg-go/table"
)

// TestMetadataOnlyExpiration removes one preselected non-current snapshot using a metadata builder that
// receives no I/O client. The child retains just its predecessor in the metadata log without deleting older files.
// It neither computes eligibility nor calls a catalog, transaction or cleaner.
func TestMetadataOnlyExpiration(t *testing.T) {
	t.Parallel()
	python := os.Getenv("ICEFLOW_ICEBERG_PYTHON")
	if python == "" {
		python = "python3"
	}
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	data, err := exec.CommandContext(t.Context(), python, "manifest_fixture.py", dir, "one-previous-version").Output()
	if err != nil {
		if exit, ok := err.(*exec.ExitError); ok {
			t.Fatalf("create expiration fixture: %v: %s", exit, exit.Stderr)
		}
		t.Fatalf("create expiration fixture: %v", err)
	}
	var fixture struct {
		Metadata  string `json:"metadata"`
		Old       string `json:"old_metadata"`
		Snapshots []struct {
			ID int64 `json:"id"`
		} `json:"snapshots"`
	}
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatal(err)
	}
	if len(fixture.Snapshots) != 2 {
		t.Fatalf("need two native snapshots, got %d", len(fixture.Snapshots))
	}
	u, err := url.Parse(fixture.Metadata)
	if err != nil || u.Scheme != "file" || u.Host != "" {
		t.Fatalf("unexpected local fixture metadata %q", fixture.Metadata)
	}
	rel, err := filepath.Rel(dir, u.Path)
	if err != nil || !filepath.IsLocal(rel) {
		t.Fatalf("fixture returned path outside its directory: %q", u.Path)
	}
	parent, err := os.ReadFile(u.Path)
	if err != nil {
		t.Fatal(err)
	}
	inventory := func() map[string][32]byte {
		t.Helper()
		out := map[string][32]byte{}
		root := os.DirFS(dir)
		if err := fs.WalkDir(root, ".", func(path string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() {
				return err
			}
			b, err := fs.ReadFile(root, path)
			if err != nil {
				return err
			}
			out[path] = sha256.Sum256(b)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		return out
	}
	before := inventory()
	expired, current := fixture.Snapshots[0].ID, fixture.Snapshots[1].ID
	for _, test := range []struct {
		name    string
		remove  int64
		wantErr bool
	}{
		{"Error: current snapshot cannot be removed", current, true},
		{"Success: metadata-only removal of history", expired, false},
	} {
		meta, err := table.ParseMetadataBytes(parent)
		if err != nil {
			t.Fatal(err)
		}
		b, err := table.MetadataBuilderFromBase(meta, fixture.Metadata)
		if err != nil {
			t.Fatal(err)
		}
		err = b.RemoveSnapshots([]int64{test.remove}, false)
		if (err != nil) != test.wantErr {
			t.Fatalf("%s: removal decision: %v", test.name, err)
		}
		if err != nil {
			continue
		}
		next, err := b.Build()
		if err != nil {
			t.Fatal(err)
		}
		encoded, err := json.Marshal(next)
		if err != nil {
			t.Fatal(err)
		}
		child := filepath.Join(t.TempDir(), "expired.metadata.json")
		if err := os.WriteFile(child, encoded, 0600); err != nil {
			t.Fatal(err)
		}
		out, err := exec.CommandContext(t.Context(), python, "expiration_readback.py", fixture.Old, fixture.Metadata, child).CombinedOutput()
		if err != nil {
			t.Fatalf("%s: PyIceberg readback: %v: %s", test.name, err, out)
		}
	}
	if !maps.Equal(before, inventory()) {
		t.Fatal("metadata-only operation changed the source warehouse")
	}
}
