//go:build iceflow_duckdb_interop && iceflow_iceberg_interop && iceflow_local_demo

package catalog_test

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/prototext"
)

// TestLocalFlatQuery runs one developer-selected plan through the standalone TLS client and prints its response.
// It uses only the disposable fixture and checks completion and cleanup, not the user's expected query semantics.
func TestLocalFlatQuery(t *testing.T) {
	t.Parallel()
	path := os.Getenv("ICEFLOW_DEMO_PLAN")
	if path == "" {
		path = "examples/flat-read.textproto"
	}
	if !filepath.IsAbs(path) {
		path = filepath.Join("../..", path)
	}
	f := newFlatEndpoint(t, "")
	got := f.query(t, path, "local-demo", f.env.fb.clock.Now().Add(50*time.Second))
	r := got.GetResult()
	if r.GetReadComplete().GetSnapshotId() != f.env.ids[len(f.env.ids)-1] || len(r.GetResults()) != 1 ||
		len(ggRegistry(t, f.env).Registrations) != 0 {
		t.Fatal("read did not complete at the selected snapshot or release its registrations")
	}
	if err := f.observe(); err != nil {
		t.Fatal(err)
	}
	t.Logf("standalone client response:\n%s", prototext.Format(got))
}
