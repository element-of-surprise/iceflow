//go:build iceflow_iceberg_interop

package duckdb_test

import (
	"bytes"
	"encoding/json"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"

	duck "github.com/duckdb/duckdb-go/v2"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/gostdlib/db/safe"
	"github.com/gostdlib/db/sqldb"
)

// metadataRoots identifies the exact metadata files, manifest lists and live data paths from the independent fixture.
type metadataRoots struct {
	Old       string `json:"old_metadata"`
	New       string `json:"metadata"`
	Snapshots []struct {
		List      string   `json:"list"`
		Manifests []string `json:"manifests"`
		Data      []string `json:"data"`
	} `json:"snapshots"`
}

// writeFixture runs a repository-owned PyIceberg writer that checks its own data before returning metadata locations.
func writeFixture(t *testing.T, script, dir string) metadataRoots {
	t.Helper()
	python := os.Getenv("ICEFLOW_ICEBERG_PYTHON")
	if python == "" {
		python = "python3"
	}
	cmd := exec.CommandContext(t.Context(), python, script, dir)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	raw, err := cmd.Output()
	if err != nil {
		t.Fatalf("independent PyIceberg fixture: %v: %s", err, &stderr)
	}
	var roots metadataRoots
	if err := json.Unmarshal(raw, &roots); err != nil || roots.New == "" || roots.New == roots.Old || roots.Old == "" {
		t.Fatalf("expected two different metadata roots: %v, %v", roots, err)
	}
	return roots
}

// openIceberg opens a disposable database with the official matching extensions; it never installs extensions.
func openIceberg(t *testing.T) *sqldb.DB {
	t.Helper()
	extensions := os.Getenv("ICEFLOW_DUCKDB_EXTENSIONS")
	if !filepath.IsAbs(extensions) {
		t.Fatal("set ICEFLOW_DUCKDB_EXTENSIONS to an absolute directory of official matching signed extensions")
	}
	options := url.Values{"extension_directory": {extensions}, "autoinstall_known_extensions": {"false"}, "threads": {"1"}}
	db, err := sqldb.Open("duckdb", "?"+options.Encode(), sqldb.NewDialect(sqldb.QuestionMark, sqldb.DoubleQuoteIdent))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(t.Context(), safe.NewSafe("LOAD iceberg")); err != nil {
		t.Fatal(err)
	}
	return db
}

// TestExactMetadataScan binds exact metadata files on one statement. It checks a missing manifest on a cold scan
// and missing historical-only data, manifest list or metadata after successful reads.
func TestExactMetadataScan(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := openIceberg(t)
	dir := t.TempDir()
	roots := writeFixture(t, "../iceberg/manifest_fixture.py", dir)
	query, err := db.Prepare(ctx, safe.NewSafe("SELECT id FROM iceberg_scan(?) ORDER BY id"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := query.Close(); err != nil {
			t.Error(err)
		}
	}()
	// Copy the old metadata unchanged under a quoted name. Its absolute manifest references are still the originals.
	u, err := url.Parse(roots.Old)
	if err != nil || u.Scheme != "file" || u.Host != "" {
		t.Fatalf("expected a local metadata file: %s, %v", roots.Old, err)
	}
	old, err := os.ReadFile(u.Path)
	if err != nil {
		t.Fatal(err)
	}
	quoted := filepath.Join(dir, "old'--.metadata.json")
	if err := os.WriteFile(quoted, old, 0600); err != nil {
		t.Fatal(err)
	}
	if len(roots.Snapshots) != 2 || roots.Snapshots[0].List == roots.Snapshots[1].List {
		t.Fatal("expected two distinct fixture manifest lists")
	}
	path, err := url.Parse(roots.Snapshots[0].List)
	if err != nil || path.Scheme != "file" || path.Host != "" || filepath.Dir(path.Path) != filepath.Dir(u.Path) {
		t.Fatal("expected historical manifest list in the fixture metadata directory")
	}
	list := path.Path
	var manifest string
	for _, m := range roots.Snapshots[0].Manifests {
		if slices.Contains(roots.Snapshots[1].Manifests, m) {
			continue
		}
		v, err := url.Parse(m)
		if err != nil || v.Scheme != "file" || v.Host != "" || filepath.Dir(v.Path) != filepath.Dir(list) ||
			v.Path == list || filepath.Ext(v.Path) != ".avro" {
			t.Fatal("expected a distinct historical manifest in the fixture metadata directory")
		}
		manifest = v.Path
		break
	}
	if manifest == "" || len(roots.Snapshots[1].Manifests) == 0 {
		t.Fatal("expected a historical-only manifest and a nonempty current manifest list")
	}
	prior, current := roots.Snapshots[0].Data, roots.Snapshots[1].Data
	if len(prior) != 2 || len(current) != 1 || prior[0] == prior[1] || !slices.Contains(prior, current[0]) {
		t.Fatal("expected the current snapshot to retain exactly one of two historical data paths")
	}
	removed := prior[0]
	if removed == current[0] {
		removed = prior[1]
	}
	data, err := url.Parse(removed)
	if err != nil || data.Scheme != "file" || data.Host != "" {
		t.Fatal("expected a local historical data file")
	}
	root, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	dataPath, err := filepath.EvalSymlinks(data.Path)
	if err != nil {
		t.Fatal(err)
	}
	relative, err := filepath.Rel(root, dataPath)
	if err != nil || !filepath.IsLocal(relative) || filepath.Ext(relative) != ".parquet" {
		t.Fatal("historical data file is not a Parquet file inside the fixture")
	}
	tests := []struct {
		name, path string
		want       []int64
		change     string
		wantErr    bool
	}{
		// A warmed DuckDB can reuse manifest contents; check absence before the first scan of either root.
		{"Error: old manifest list exists but its manifest is missing", roots.Old, nil, "hide-manifest", true},
		{"Success: current scan does not need the historical manifest", roots.New, []int64{2}, "", false},
		{"Success: restored manifest returns both original rows", roots.Old, []int64{1, 2}, "restore-manifest", false},
		{"Success: independently verified new rows", roots.New, []int64{2}, "", false},
		{"Error: old metadata and manifests still exist but historical data is missing", roots.Old, nil, "hide-data", true},
		{"Success: current scan does not open the deleted data path", roots.New, []int64{2}, "", false},
		{"Success: restored data returns both original rows", roots.Old, []int64{1, 2}, "restore-data", false},
		{"Error: historical metadata still present but its list is missing", roots.Old, nil, "hide-list", true},
		{"Success: current snapshot does not need the historical list", roots.New, []int64{2}, "", false},
		{"Success: restored historical list returns the original rows", roots.Old, []int64{1, 2}, "restore-list", false},
		{"Error: old metadata removed after a successful scan", roots.Old, nil, "remove-metadata", true},
		{"Success: current metadata still readable", roots.New, []int64{2}, "", false},
		{"Success: quoted path is one parameter", quoted, []int64{1, 2}, "", false},
	}
	for _, test := range tests {
		switch test.change {
		case "hide-manifest":
			if err := os.Rename(manifest, manifest+".held"); err != nil {
				t.Fatal(err)
			}
		case "restore-manifest":
			if err := os.Rename(manifest+".held", manifest); err != nil {
				t.Fatal(err)
			}
		case "hide-data":
			if err := os.Rename(dataPath, dataPath+".held"); err != nil {
				t.Fatal(err)
			}
		case "restore-data":
			if err := os.Rename(dataPath+".held", dataPath); err != nil {
				t.Fatal(err)
			}
		case "hide-list":
			if err := os.Rename(list, list+".held"); err != nil {
				t.Fatal(err)
			}
		case "restore-list":
			if err := os.Rename(list+".held", list); err != nil {
				t.Fatal(err)
			}
		case "remove-metadata":
			if err := os.Remove(u.Path); err != nil {
				t.Fatal(err)
			}
		}
		rows, err := query.Query(ctx, test.path)
		var got []int64
		if err == nil {
			for rows.Next() {
				var v int64
				if err := rows.Scan(&v); err != nil {
					t.Fatal(err, rows.Close())
				}
				got = append(got, v)
			}
			err = rows.Err()
			if closeErr := rows.Close(); closeErr != nil {
				t.Fatalf("%s: close: %v", test.name, closeErr)
			}
		}
		if test.wantErr {
			if d, ok := errors.AsType[*duck.Error](err); !ok || d.Type != duck.ErrorTypeIO || len(got) != 0 {
				t.Fatalf("%s: expected an I/O error without rows, got %v, %v", test.name, got, err)
			}
		} else if err != nil || !slices.Equal(got, test.want) {
			t.Fatalf("%s: got %v, want %v; read %v", test.name, got, test.want, err)
		}
	}
}
