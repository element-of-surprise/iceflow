//go:build iceflow_local_demo

package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	pb "github.com/element-of-surprise/iceflow/proto"
	"google.golang.org/protobuf/encoding/prototext"
)

// TestStandaloneDemo runs a user-selected plan through three independently built standalone Go binaries.
func TestStandaloneDemo(t *testing.T) {
	t.Parallel()
	root, err := filepath.Abs("../../../../..")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	bin, cli, prepare := buildLocalTools(t, dir)
	seed := filepath.Join(dir, "seed")
	cmd := exec.CommandContext(t.Context(), prepare, seed)
	cmd.Env = append(os.Environ(), "PATH=", "ICEFLOW_ICEBERG_PYTHON=/nonexistent")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("prepare: %v: %s", err, out)
	}
	p := startLocal(t, bin, cli, seed, filepath.Join(dir, "session"))
	path := os.Getenv("ICEFLOW_DEMO_PLAN")
	if path == "" {
		path = "examples/flat-read.textproto"
	}
	if !filepath.IsAbs(path) {
		path = filepath.Join(root, path)
	}
	out := p.call(t, p.token, false, "query", "local-demo", time.Now().UTC().Add(50*time.Second).Format(time.RFC3339Nano), path)
	var response pb.ExecuteTransactionResponse
	if err := prototext.Unmarshal(out, &response); err != nil || response.GetResult().GetReadComplete() == nil || len(response.GetResult().GetResults()) != 1 {
		t.Fatalf("expected a completed local query with one result: %v", err)
	}
	scan := filepath.Join(root, "examples", "flat-read.textproto")
	line := p.call(t, p.token, false, "stream", time.Now().UTC().Add(50*time.Second).Format(time.RFC3339Nano), scan)
	var streamed pb.ExecuteQueryResponse
	if err := prototext.Unmarshal(line, &streamed); err != nil || !streamed.GetPage().GetEof() ||
		streamed.SnapshotId != response.Result.GetReadComplete().SnapshotId || len(streamed.Page.Batch.GetRows()) != 1 ||
		streamed.Page.Batch.Rows[0].Values[0].GetInteger() != 2 {
		t.Fatal("standalone stream did not return the seed's surviving row", err)
	}
	p.stop(t)
	t.Logf("standalone client response:\n%s", out)
}
