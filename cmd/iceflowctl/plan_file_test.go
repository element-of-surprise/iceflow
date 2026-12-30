//go:build darwin || linux

package main

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

// TestTLSFileInputs refuses a named FIFO at each endpoint TLS input before consuming a bearer or issuing an RPC.
func TestTLSFileInputs(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path, fifo := filepath.Join(dir, "regular"), filepath.Join(dir, "fifo")
	if err := os.WriteFile(path, []byte("fixture"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Mkfifo(fifo, 0600); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{{"-ca", fifo}, {"-cert", fifo, "-key", path}, {"-cert", path, "-key", fifo}} {
		in := bytes.NewBufferString("unused")
		args = append(append([]string{"-endpoint", "127.0.0.1:1"}, args...), "snapshot")
		if err := run(t.Context(), args, in, io.Discard, io.Discard); err == nil || in.String() != "unused" {
			t.Fatalf("expected refusal before reading the bearer: %v", err)
		}
	}
}

// TestPlanFile follows a link to a regular plan but refuses a FIFO with no writer rather than waiting for EOF.
func TestPlanFile(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := filepath.Join(dir, "plan")
	if err := os.WriteFile(path, []byte("plan text"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(path, filepath.Join(dir, "linked")); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Mkfifo(filepath.Join(dir, "fifo"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name, file string
		wantErr    bool
	}{
		{"Success: linked regular plan", "linked", false},
		{"Error: FIFO has no writer", "fifo", true},
	} {
		got, err := readPlan(t.Context(), filepath.Join(dir, test.file), nil)
		if (err != nil) != test.wantErr || test.wantErr && got != nil || !test.wantErr && string(got) != "plan text" {
			t.Fatalf("%s: got %q, %v", test.name, got, err)
		}
	}
}
