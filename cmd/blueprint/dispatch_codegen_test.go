//go:build iceflow_dispatch_codegen

package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/service/context"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
)

// TestDispatchCodegen compares an explicitly selected trusted bufme -offline candidate with the checkout's
// dispatch outputs. Only the schema is copied to the empty input directory. There is no PATH fallback for bufme.
// The executable and its local plugins must be trusted not to access the network or modify the checkout.
// Parity does not install or approve the tool or demonstrate reproducibility for any other schema.
func TestDispatchCodegen(t *testing.T) {
	t.Parallel()
	dir := filepath.Join("..", "..", "proto", "dispatch")
	want, err := dispatchBaseline(dir)
	if err != nil {
		t.Fatal(err)
	}
	input := generateDispatchTrial(t, os.Getenv("ICEFLOW_OFFLINE_BUFME"), want, dir, want["dispatch.proto"])
	if err := checkDispatchParity(want, input); err != nil {
		t.Fatalf("candidate output: %v", err)
	}
}

// TestDispatchWriterTrial compiles the proposed history and policy only in a test overlay. The checkout's v1
// schema, generated outputs and loader stay unchanged. It checks the existing descriptor, the policy and history
// codecs, the size projection, the v1 loader's refusals, and on a volatile backend the difference between
// format rejection and refusing a write. Two clean generations must match the pinned candidate bytes.
// It approves no format.
func TestDispatchWriterTrial(t *testing.T) {
	t.Parallel()
	checkWriterTrial(t, os.Getenv("ICEFLOW_OFFLINE_BUFME"))
}

// checkWriterTrial compares two fresh generations with the candidate pins and exercises the first codec in isolation.
func checkWriterTrial(t *testing.T, tool string) {
	t.Helper()
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(root, "proto", "dispatch")
	want, err := dispatchBaseline(dir)
	if err != nil {
		t.Fatal(err)
	}
	fragment, err := os.ReadFile(filepath.Join("testdata", "writer-history.proto.inc"))
	if err != nil {
		t.Fatal(err)
	}
	anchor := []byte("  ReadAdmission read_admission = 10;\n}")
	if bytes.Count(want["dispatch.proto"], anchor) != 1 {
		t.Fatal("expected one v1 first-attempt insertion point")
	}
	schema := bytes.Replace(want["dispatch.proto"], anchor, []byte("  ReadAdmission read_admission = 10;\n  WriterHistory writer_history = 11;\n}"), 1)
	scope := []byte("  repeated CursorLease cursors = 10;\n}")
	if bytes.Count(schema, scope) != 1 {
		t.Fatal("expected one v1 scope insertion point")
	}
	schema = bytes.Replace(schema, scope, []byte("  repeated CursorLease cursors = 10;\n  bytes policy_sha256 = 11;\n}"), 1)
	schema = append(schema, fragment...)
	input := generateDispatchTrial(t, tool, want, dir, schema)
	got, err := dispatchBaseline(input)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got["dispatch.proto"], schema) || !bytes.Equal(got["dispatch.swagger.json"], want["dispatch.swagger.json"]) {
		t.Fatal("writer trial changed the input schema or service-free Swagger output")
	}
	// Pin the expanded input as well as both generated codecs: two identical runs alone cannot detect
	// deterministic generator drift between checkouts.
	for name, pin := range map[string]string{
		"dispatch.proto":         "fb100871d2ae5ff8b441d5e9c9836c23789fe5e889096ed5798e52acc7b0f7d3",
		"dispatch.pb.go":         "c89afe20f55c055a847c74b75f2e4be189a2f20a1df958fe1ef88a4fe7f7a19d",
		"dispatch_vtproto.pb.go": "53a249bfbfcaa0a461f1baa5cca395b8a40ee4ace32f730c96b277fe668c6615",
	} {
		if digest := fmt.Sprintf("%x", sha256.Sum256(got[name])); digest != pin {
			t.Fatalf("%s: SHA-256 %s, expected %s", name, digest, pin)
		}
	}
	second := generateDispatchTrial(t, tool, want, dir, schema)
	if err := checkDispatchParity(got, second); err != nil {
		t.Fatalf("independent generation of writer codec: %v", err)
	}
	repl := map[string]string{
		filepath.Join(root, "service", "catalog", "writer_codec_trial_test.go"):   filepath.Join(root, "cmd", "blueprint", "testdata", "writer_codec_trial_test.go"),
		filepath.Join(root, "service", "catalog", "writer_genesis_trial_test.go"): filepath.Join(root, "cmd", "blueprint", "testdata", "writer_genesis_trial_test.go"),
	}
	for _, name := range []string{"dispatch.pb.go", "dispatch_vtproto.pb.go"} {
		repl[filepath.Join(dir, name)] = filepath.Join(input, name)
	}
	raw, err := json.Marshal(struct{ Replace map[string]string }{repl})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "overlay.json")
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	// This process imports the checkout descriptor; only the child compiles the candidate.
	base := (&dispatch.ScopeCells{}).ProtoReflect().Descriptor().ParentFile()
	desc, err := proto.Marshal(protodesc.ToFileDescriptorProto(base))
	if err != nil {
		t.Fatal(err)
	}
	basePath := filepath.Join(t.TempDir(), "checkout-descriptor.pb")
	if err := os.WriteFile(basePath, desc, 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "go", "test", "-json", "-vet=all", "-timeout=90s", "-mod=readonly", "-count=1", "-overlay", path,
		"-tags", "iceflow_local_demo", "-run", "^TestWriterHistory(CodecTrial|PolicyTrial|GenesisTrial|V1Load)$", "./service/catalog")
	cmd.Dir = root
	cmd.WaitDelay = time.Second
	cmd.Env = append(cmd.Environ(), "GOFLAGS=", "GOPROXY=off", "GOTOOLCHAIN=local", "GOWORK=off", "ICEFLOW_TRIAL_V1_DESCRIPTOR="+basePath)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("generated history codec: %v\n%s%s", err, stderr.Bytes(), out)
	}
	for _, name := range []string{"TestWriterHistoryCodecTrial", "TestWriterHistoryPolicyTrial", "TestWriterHistoryGenesisTrial", "TestWriterHistoryV1Load"} {
		if err := requireTrialPass(out, name); err != nil {
			t.Fatal(err)
		}
		t.Logf("catalog: %s passed under the generated descriptor", name)
	}
}

// requireTrialPass requires a unique successful completion from the named catalog test. Package success or
// a skipped, filtered or differently named test is not evidence that the trial ran.
func requireTrialPass(out []byte, name string) error {
	events := json.NewDecoder(bytes.NewReader(out))
	passes := 0
	for {
		var event struct{ Package, Action, Test string }
		err := events.Decode(&event)
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		if event.Package != "github.com/element-of-surprise/iceflow/service/catalog" || event.Test != name {
			continue
		}
		switch event.Action {
		case "pass":
			passes++
		case "skip", "fail":
			return fmt.Errorf("%s: %s", name, event.Action)
		}
	}
	if passes != 1 {
		return fmt.Errorf("expected one pass for %s, got %d", name, passes)
	}
	return nil
}

// TestDispatchTrialEvidence refuses a successful package with no matching test or only a skipped test.
func TestDispatchTrialEvidence(t *testing.T) {
	t.Parallel()
	const pkg = `"Package":"github.com/element-of-surprise/iceflow/service/catalog"`
	tests := []struct {
		name, events string
		wantErr      bool
	}{
		{"Success: named test passed", `{` + pkg + `,"Test":"TestTrial","Action":"pass"}`, false},
		{"Error: no tests ran", `{` + pkg + `,"Action":"pass"}`, true},
		{"Error: trial was renamed", `{` + pkg + `,"Test":"TestRenamed","Action":"pass"}`, true},
		{"Error: trial was skipped", `{` + pkg + `,"Test":"TestTrial","Action":"skip"}`, true},
		{"Error: trial failed", `{` + pkg + `,"Test":"TestTrial","Action":"fail"}`, true},
		{"Error: duplicate pass", strings.Repeat(`{`+pkg+`,"Test":"TestTrial","Action":"pass"}`, 2), true},
		{"Error: different package", `{"Package":"other","Test":"TestTrial","Action":"pass"}`, true},
		{"Error: truncated stream after pass", `{` + pkg + `,"Test":"TestTrial","Action":"pass"}{`, true},
	}
	for _, test := range tests {
		if err := requireTrialPass([]byte(test.events), "TestTrial"); (err != nil) != test.wantErr {
			t.Errorf("%s: %v", test.name, err)
		}
	}
}

// generateDispatchTrial generates one isolated schema using the explicitly selected trusted candidate.
// The original directory must remain byte-identical even when the candidate exits unsuccessfully.
func generateDispatchTrial(t *testing.T, tool string, want map[string][]byte, dir string, schema []byte) string {
	t.Helper()
	if !filepath.IsAbs(tool) {
		t.Fatal("ICEFLOW_OFFLINE_BUFME must name the absolute path to a trusted offline bufme candidate")
	}
	logExecutable(t, tool)
	root := t.TempDir()
	input := filepath.Join(root, "github.com", "element-of-surprise", "iceflow", "proto", "dispatch")
	if err := os.MkdirAll(input, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(input, "dispatch.proto"), schema, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "bufme.conf"), []byte(`{"Root":"."}`), 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, tool, "-offline")
	cmd.WaitDelay = time.Second
	cmd.Dir = input
	cmd.Env = append(cmd.Environ(), "GOPROXY=off", "GOTOOLCHAIN=local", "BUF_CACHE_DIR="+t.TempDir())
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	runErr := cmd.Run()
	if err := checkDispatchParity(want, dir); err != nil {
		t.Errorf("checkout after invocation: %v", err)
	}
	if runErr != nil {
		t.Fatalf("offline generation: %v", runErr)
	}
	return input
}

// logExecutable records the resolved tool path and exact bytes for diagnostics; it does not authenticate either.
func logExecutable(t *testing.T, path string) {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	h := sha256.New()
	_, readErr := io.Copy(h, f)
	if closeErr := f.Close(); readErr != nil || closeErr != nil {
		t.Fatalf("hash %s: read %v, close %v", path, readErr, closeErr)
	}
	t.Logf("%s, SHA-256 %x", path, h.Sum(nil))
}

// dispatchBaseline freezes the current schema and its three checked-in outputs before invoking the candidate.
func dispatchBaseline(dir string) (map[string][]byte, error) {
	names := [...]string{"dispatch.proto", "dispatch.pb.go", "dispatch_vtproto.pb.go", "dispatch.swagger.json"}
	files, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	if len(files) != len(names) {
		return nil, fmt.Errorf("baseline directory contains %d entries, want %d", len(files), len(names))
	}
	want := make(map[string][]byte, len(names))
	for _, name := range names {
		path := filepath.Join(dir, name)
		info, err := os.Lstat(path)
		if err != nil {
			return nil, err
		}
		if !info.Mode().IsRegular() {
			return nil, fmt.Errorf("baseline %s is not a regular file", name)
		}
		b, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		want[name] = b
	}
	return want, nil
}

// checkDispatchParity checks the complete output-directory inventory and exact contents, including the input
// schema. Missing, additional and nonregular entries are refused rather than ignored.
func checkDispatchParity(baseline map[string][]byte, gotDir string) error {
	files, err := os.ReadDir(gotDir)
	if err != nil {
		return err
	}
	if len(files) != len(baseline) {
		return fmt.Errorf("dispatch directory contains %d entries, want %d", len(files), len(baseline))
	}
	for name, want := range baseline {
		path := filepath.Join(gotDir, name)
		info, err := os.Lstat(path)
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("generated %s is not a regular file", name)
		}
		if info.Size() != int64(len(want)) {
			return fmt.Errorf("generated %s has %d bytes, want %d", name, info.Size(), len(want))
		}
		got, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if !bytes.Equal(got, want) {
			return fmt.Errorf("generated %s differs from the checkout", name)
		}
	}
	return nil
}

// TestDispatchParity requires byte equality and the entire inventory, not merely a candidate's success status
// or files of the expected sizes. The equal-cardinality substitution catches checks based only on entry count.
func TestDispatchParity(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		edit    func(string) error
		wantErr bool
	}{
		{"Success: identical output", nil, false},
		{"Error: equal length but different bytes", func(dir string) error { return os.WriteFile(filepath.Join(dir, "dispatch.pb.go"), []byte("xyz"), 0600) }, true},
		{"Error: stale extra companion", func(dir string) error { return os.WriteFile(filepath.Join(dir, "dispatch_grpc.pb.go"), nil, 0600) }, true},
		{"Error: missing output with an unexpected replacement", func(dir string) error {
			return os.Rename(filepath.Join(dir, "dispatch.pb.go"), filepath.Join(dir, "other.pb.go"))
		}, true},
	}
	for _, test := range tests {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "dispatch.pb.go"), []byte("abc"), 0600); err != nil {
			t.Fatal(err)
		}
		if test.edit != nil {
			if err := test.edit(dir); err != nil {
				t.Fatal(err)
			}
		}
		err := checkDispatchParity(map[string][]byte{"dispatch.pb.go": []byte("abc")}, dir)
		if (err != nil) != test.wantErr {
			t.Errorf("%s: %v", test.name, err)
		}
	}
}
