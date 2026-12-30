//go:build iceflow_dispatch_codegen

package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/element-of-surprise/iceflow/service/context"
	"golang.org/x/mod/module"
	"golang.org/x/mod/sumdb/dirhash"
	modzip "golang.org/x/mod/zip"
)

// TestOfflineWriterCodec builds the candidate from pinned, cached upstream source and the checkout's patch.
// It verifies v1 parity before the writer trial. It neither installs tools nor changes the checkout's schema.
func TestOfflineWriterCodec(t *testing.T) {
	t.Parallel()
	const path = "github.com/element-of-surprise/bufme"
	const version = "v0.0.0-20241219124440-d638a6e1e2c5"
	const sum = "h1:/z8sdux/RQLlcQrSepp66znAzquPrNFzhaEUjTKUKgs="
	const patched = "h1:jsfkVk7u1prPBoHwlMd8JEMfbTLkeh9xzcxN2t6mpdU="
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	goTool, err := exec.LookPath("go")
	if err != nil {
		t.Fatal(err)
	}
	out, err := exec.CommandContext(ctx, goTool, "env", "GOMODCACHE").Output()
	if err != nil {
		t.Fatal(err)
	}
	archive := filepath.Join(strings.TrimSpace(string(out)), "cache", "download", path, "@v", version+".zip")
	// A CI worker can put TMPDIR under its checkout. Without an explicit work tree, git apply can
	// silently skip every path in such a subdirectory and build an unpatched generator.
	parent := t.TempDir()
	init := exec.CommandContext(ctx, "git", "--git-dir="+filepath.Join(parent, ".git"), "--work-tree="+parent, "init", "-q", "--template=")
	init.Env = append(init.Environ(), "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL="+os.DevNull, "GIT_CONFIG_COUNT=0")
	if out, err := init.CombinedOutput(); err != nil {
		t.Fatalf("create enclosing test repository: %v\n%s", err, out)
	}
	src := filepath.Join(parent, "src")
	if err := modzip.Unzip(src, module.Version{Path: path, Version: version}, archive); err != nil {
		t.Fatalf("unpack cached %s@%s: %v", path, version, err)
	}
	got, err := dirhash.HashDir(src, path+"@"+version, dirhash.Hash1)
	if err != nil || got != sum {
		t.Fatalf("extracted %s: checksum %s, want %s (error: %v)", path, got, sum, err)
	}
	patch, err := filepath.Abs(filepath.Join("testdata", "bufme-offline.patch"))
	if err != nil {
		t.Fatal(err)
	}
	tool := filepath.Join(t.TempDir(), "bufme")
	if runtime.GOOS == "windows" {
		tool += ".exe"
	}
	run := func(args ...string) {
		t.Helper()
		cmd := exec.CommandContext(ctx, args[0], args[1:]...)
		cmd.Dir = src
		cmd.Env = append(cmd.Environ(), "GOFLAGS=", "GOWORK=off", "GOPROXY=off", "GONOPROXY=none", "GOVCS=*:off", "GOSUMDB=off", "GOTOOLCHAIN=local",
			"GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL="+os.DevNull, "GIT_CONFIG_COUNT=0")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%s: %v\n%s", args, err, out)
		}
	}
	run("git", "--git-dir="+filepath.Join(src, ".git"), "--work-tree="+src, "apply", "--no-index", patch)
	got, err = dirhash.HashDir(src, path+"@"+version, dirhash.Hash1)
	if err != nil || got != patched {
		t.Fatalf("patched %s: checksum %s, want %s (error: %v)", path, got, patched, err)
	}
	run(goTool, "build", "-mod=readonly", "-trimpath", "-buildvcs=false", "-o", tool, ".")
	for _, name := range []string{"buf", "protoc-gen-go", "protoc-gen-go-vtproto", "protoc-gen-grpc-gateway", "protoc-gen-openapiv2"} {
		path, err := exec.LookPath(name)
		if err != nil {
			t.Fatal(err)
		}
		logExecutable(t, path)
	}
	dir := filepath.Join("..", "..", "proto", "dispatch")
	v1, err := dispatchBaseline(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := checkDispatchParity(v1, generateDispatchTrial(t, tool, v1, dir, v1["dispatch.proto"])); err != nil {
		t.Fatalf("v1 parity: %v", err)
	}
	checkWriterTrial(t, tool)
}
