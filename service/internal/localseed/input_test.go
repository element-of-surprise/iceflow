//go:build iceflow_local_seed

package localseed

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/gostdlib/base/values/sizes"
)

// BenchmarkReadSeedFile measures one local read at the CSV ceiling, excluding CSV parsing and Arrow encoding.
func BenchmarkReadSeedFile(b *testing.B) {
	path := filepath.Join(b.TempDir(), "rows")
	const n = 256 * sizes.KiB
	if err := os.WriteFile(path, make([]byte, n), 0600); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if got, err := read(b.Context(), path, n); err != nil || len(got) != n {
			b.Fatal("bounded regular input:", err)
		}
	}
}

// TestReadSeedFile checks the inclusive size bound and cancellation before filesystem access.
func TestReadSeedFile(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "rows")
	if err := os.WriteFile(path, []byte("id\n"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name    string
		limit   int64
		wantErr bool
	}{
		{"Success: size equals bound", 3, false},
		{"Error: size exceeds bound", 2, true},
	} {
		got, err := read(t.Context(), path, test.limit)
		if (err != nil) != test.wantErr || test.wantErr && got != nil || !test.wantErr && string(got) != "id\n" {
			t.Fatalf("%s: got %q, %v", test.name, got, err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if got, err := read(ctx, path+".missing", 3); got != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled read: %q, %v", got, err)
	}
}

// TestInput distinguishes the built-in sample from an explicitly empty table and refuses invalid imports without
// returning partial data or echoing a CSV value in diagnostics.
func TestInput(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	write := func(name, data string) string {
		t.Helper()
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	const badCell = "undisclosed-cell-content"
	schema := write("schema", `fields: { id: 1 name: "id" type: { primitive: PRIMITIVE_TYPE_INT64 } }`)
	empty := write("empty", "id\n")
	bad := write("bad", "id\n"+badCell+"\n")
	link := filepath.Join(dir, "link")
	if err := os.Symlink(empty, link); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name, csv, schema string
		wantErr, stream   bool
	}{
		{"Success: built-in sample", "", "", false, false},
		{"Success: explicitly empty table", empty, schema, false, true},
		{"Error: missing CSV", "", schema, true, false},
		{"Error: missing schema", empty, "", true, false},
		{"Error: invalid integer", bad, schema, true, false},
		{"Error: linked CSV", link, schema, true, false},
	}
	for _, test := range tests {
		out, err := Input(t.Context(), test.csv, test.schema)
		if (err != nil) != test.wantErr || (out != nil) != test.stream {
			t.Errorf("%s: stream present %t, error present %t", test.name, out != nil, err != nil)
		}
		if err != nil && bytes.Contains([]byte(err.Error()), []byte(badCell)) {
			t.Errorf("%s: error exposed a cell", test.name)
		}
	}
}
