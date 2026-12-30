package staging

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"

	"github.com/element-of-surprise/iceflow/service/errors"
)

// TestScopeProcessExit reuses a one-file scope after closing a sealed file, then abandons its charged replacement
// by exiting the child. The parent fills its fresh ledger while the child's full file still exists: neither ledger
// bounds their combined logical size. Closing the new scope refunds its own file and leaves the abandoned file alone.
func TestScopeProcessExit(t *testing.T) {
	t.Parallel()
	const child = "iceflow-abandon-scope"
	payload := data(capacity, 'a')
	ctx := t.Context()
	l := ledger(t)
	if slices.Contains(os.Args, child) {
		parent, err := os.Getwd()
		if err != nil {
			t.Fatal(err)
		}
		s, err := NewScope(ctx, ScopeArgs{Parent: parent, Ledger: l, MaxFiles: 1})
		if err != nil {
			t.Fatal(err)
		}
		f, err := s.NewFile(ctx, capacity)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.Write(ctx, []byte("closed before exit")); err != nil {
			t.Fatal(err)
		}
		if _, err := f.Seal(ctx); err != nil {
			t.Fatal(err)
		}
		if err := charged(ctx, l, capacity); err != nil {
			t.Fatalf("sealing released the first file's reservation: %v", err)
		}
		if err := f.Close(ctx); err != nil {
			t.Fatal(err)
		}
		f, err = s.NewFile(ctx, capacity)
		if err != nil {
			t.Fatalf("could not reuse the closed file's slot and reservation: %v", err)
		}
		if n, err := f.Write(ctx, payload); n != len(payload) || err != nil {
			t.Fatalf("child append: %d, %v", n, err)
		}
		if err := charged(ctx, l, capacity); err != nil {
			t.Fatal(err)
		}
		os.Exit(23)
	}
	parent := t.TempDir()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(ctx, exe, "-test.run=^TestScopeProcessExit$", "-test.timeout=30s", "--", child)
	cmd.Dir = parent
	out, err := cmd.CombinedOutput()
	if exit, ok := errors.AsType[*exec.ExitError](err); !ok || exit.ExitCode() != 23 {
		t.Fatalf("staging child did not reach its scheduled exit: %v\n%s", err, out)
	}
	dirs, err := os.ReadDir(parent)
	if err != nil || len(dirs) != 1 || !dirs[0].IsDir() {
		t.Fatalf("abandoned scope: %v, %v", dirs, err)
	}
	dir := filepath.Join(parent, dirs[0].Name())
	files, err := os.ReadDir(dir)
	if err != nil || len(files) != 1 || !files[0].Type().IsRegular() {
		t.Fatalf("abandoned file: %v, %v", files, err)
	}
	path := filepath.Join(dir, files[0].Name())
	fresh, err := NewScope(ctx, ScopeArgs{Parent: parent, Ledger: l, MaxFiles: 1})
	if err != nil {
		t.Fatal(err)
	}
	ownScope(t, fresh, nil)
	f, err := fresh.NewFile(ctx, capacity)
	if err != nil {
		t.Fatal(err)
	}
	live := data(capacity, 'b')
	if n, err := f.Write(ctx, live); n != len(live) || err != nil {
		t.Fatalf("fresh scope append: %d, %v", n, err)
	}
	if got, err := f.Seal(ctx); err != nil || got != contentOf(live) {
		t.Fatalf("fresh file at capacity: %+v, %v", got, err)
	}
	if err := charged(ctx, l, capacity); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(path); err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("abandoned payload while fresh scope is full: %d bytes, %v", len(got), err)
	}
	if err := fresh.Close(ctx); err != nil || !reservable(ctx, l, capacity) {
		t.Fatalf("fresh scope failed to release its own reservation: %v", err)
	}
	if names, err := os.ReadDir(parent); err != nil || len(names) != 1 || names[0].Name() != dirs[0].Name() {
		t.Fatalf("expected only the abandoned scope after close: %v, %v", names, err)
	}
	if got, err := os.ReadFile(path); err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("fresh scope changed the abandoned file: %d bytes, %v", len(got), err)
	}
}
