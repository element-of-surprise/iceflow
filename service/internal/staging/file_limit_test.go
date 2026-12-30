//go:build (linux && !android) || (darwin && !ios)

package staging

import (
	"bytes"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// TestDescriptorLimit exhausts a disposable child's descriptors, then frees one at a time. Refusal at the directory
// open or at file creation must refund the reservation, leak no descriptor and leave the sole file slot usable.
// One free descriptor suffices to create a sibling scope but not a file in it; closing the empty sibling must
// return that descriptor. A space observation also needs one free descriptor and must return it before the next attempt.
// Once a retry consumes both free descriptors, the open file must still support writing, sealing and reading.
// Closing just that file must allow a full-capacity replacement without relieving descriptor pressure elsewhere.
// The closed copy cannot read or seal the replacement between two appends through the replacement's own handle.
func TestDescriptorLimit(t *testing.T) {
	t.Parallel()
	const child = "iceflow-staging-descriptor-limit"
	if !slices.Contains(os.Args, child) {
		exe, err := os.Executable()
		if err != nil {
			t.Fatal(err)
		}
		cmd := exec.CommandContext(t.Context(), exe, "-test.run=^TestDescriptorLimit$", "-test.timeout=30s", "--", child)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("descriptor-limit child: %v\n%s", err, out)
		}
		return
	}
	ctx := t.Context()
	parent := t.TempDir()
	l := ledger(t)
	args := ScopeArgs{Parent: parent, Ledger: l, MaxFiles: 1}
	s, err := NewScope(ctx, args)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	var limit syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &limit); err != nil {
		t.Fatal(err)
	}
	limit.Cur = min(limit.Cur, 32)
	if err := syscall.Setrlimit(syscall.RLIMIT_NOFILE, &limit); err != nil {
		t.Fatal(err)
	}
	var held []*os.File
	defer func() {
		for _, f := range held {
			if err := f.Close(); err != nil {
				t.Error(err)
			}
		}
	}()
	for {
		f, err := os.Open(os.DevNull)
		if errors.Is(err, syscall.EMFILE) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		held = append(held, f)
	}
	if len(held) < 2 {
		t.Fatal("descriptor-limit fixture requires two available descriptors")
	}
	freeLast := func() {
		last := len(held) - 1
		err := held[last].Close()
		held = held[:last]
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, test := range []struct {
		name string
		free bool
	}{
		{"Error: no descriptor for the scope directory", false},
		{"Error: one descriptor for the directory but none for the staging file", true},
	} {
		if test.free {
			freeLast()
		}
		sibling, err := NewScope(ctx, args)
		if test.free {
			if err != nil {
				t.Fatalf("%s: create sibling with one free descriptor: %v", test.name, err)
			}
			f, err := sibling.NewFile(ctx, capacity)
			if f != (File{}) || !errors.Is(err, syscall.EMFILE) {
				t.Fatalf("%s: expected sibling file refusal while its parent descriptor is held: %v", test.name, err)
			}
			if err := sibling.Close(ctx); err != nil {
				t.Fatalf("%s: close sibling under descriptor pressure: %v", test.name, err)
			}
		} else if sibling != (Scope{}) || !errors.Is(err, syscall.EMFILE) ||
			errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE || errors.Is(err, errors.ErrPermanent) {
			t.Fatalf("%s: expected retryable refusal to open sibling parent: %v", test.name, err)
		}
		space, err := ObserveSpace(ctx, parent)
		if test.free {
			if err != nil || space.AvailableBytes < 0 || space.AvailableBytes > space.FreeBytes || space.FreeBytes > space.TotalBytes {
				t.Fatalf("%s: space observation with one free descriptor: %+v, %v", test.name, space, err)
			}
		} else if space != (Space{}) || !errors.Is(err, syscall.EMFILE) ||
			errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE || errors.Is(err, errors.ErrPermanent) {
			t.Fatalf("%s: descriptor exhaustion must be retryable, not a space report: %+v, %v", test.name, space, err)
		}
		f, err := s.NewFile(ctx, capacity)
		pathErr, ok := errors.AsType[*os.PathError](err)
		if f != (File{}) || !ok || !errors.Is(pathErr.Err, syscall.EMFILE) ||
			errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE || errors.Is(err, errors.ErrPermanent) {
			t.Fatalf("%s: got file=%t, err=%v", test.name, f != (File{}), err)
		}
		name := filepath.Base(pathErr.Path)
		if !test.free && name != s.s.name || test.free && !strings.HasPrefix(name, "stage-") {
			t.Fatalf("%s: unexpected refused path %q", test.name, pathErr.Path)
		}
	}
	// Two free descriptors must suffice now: a leaked directory handle, charge or file slot prevents this retry.
	freeLast()
	f, err := s.NewFile(ctx, capacity)
	if err != nil {
		t.Fatal(err)
	}
	probe, err := os.Open(os.DevNull)
	if probe != nil {
		t.Fatal("expected the staging file to exhaust the remaining descriptors", probe.Close())
	}
	if !errors.Is(err, syscall.EMFILE) {
		t.Fatalf("descriptor pressure before file I/O: %v", err)
	}
	payload := []byte("held")
	if n, err := f.Write(ctx, payload); n != len(payload) || err != nil {
		t.Fatalf("write after descriptor exhaustion: %d, %v", n, err)
	}
	if got, err := f.SealWith(ctx, make([]byte, 1)); err != nil || got != contentOf(payload) {
		t.Fatalf("seal under descriptor exhaustion: %+v, %v", got, err)
	}
	got := make([]byte, len(payload))
	if n, err := f.ReadAt(ctx, got, 0); n != len(payload) || err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("sealed read under descriptor exhaustion: %q, %d, %v", got, n, err)
	}
	old := f
	if err := f.Close(ctx); err != nil {
		t.Fatal(err)
	}
	replacement, err := s.NewFile(ctx, capacity)
	if err != nil {
		t.Fatal("closed file did not free both descriptors, its slot and reservation:", err)
	}
	if err := old.Close(ctx); err != nil {
		t.Fatal("repeated close of replaced file:", err)
	}
	if err := charged(ctx, l, capacity); err != nil {
		t.Fatal("replacement reservation after repeated close:", err)
	}
	next := []byte("replacement")
	if n, err := replacement.Write(ctx, next[:1]); n != 1 || err != nil {
		t.Fatalf("replacement append: %d, %v", n, err)
	}
	dst := []byte{'?'}
	if n, err := old.ReadAt(ctx, dst, 0); n != 0 || dst[0] != '?' || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
		t.Fatalf("stale read after replacement append: %d, %q, %v", n, dst, err)
	}
	if got, err := old.SealWith(ctx, dst); got != (Content{}) || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
		t.Fatalf("stale seal after replacement append: %+v, %v", got, err)
	}
	if n, err := replacement.Write(ctx, next[1:]); n != len(next)-1 || err != nil {
		t.Fatalf("replacement append after stale seal: %d, %v", n, err)
	}
	if got, err := replacement.Seal(ctx); err != nil || got != contentOf(next) {
		t.Fatalf("replacement content after repeated close: %+v, %v", got, err)
	}
	if err := s.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if entries, err := os.ReadDir(parent); err != nil || len(entries) != 0 || !reservable(ctx, l, capacity) {
		t.Fatalf("cleanup after descriptor exhaustion: %v, %v", entries, err)
	}
}

// TestFileSizeLimit sets a real process file-size limit below the staging ceiling in a disposable child.
// The parent never changes its own limits or signal handling. A crossing append must report the retained prefix;
// the following refusal cannot change that prefix, its sealed content or the file's charge. A sibling can still fill
// its own file to the same kernel limit using only the remaining ledger capacity. Lowering the limit below that
// file's length must refuse another append without truncating the prefix or refunding the reservation. Restoring
// the original limit then permits just the unwritten suffix to fill the sibling's reservation exactly.
func TestFileSizeLimit(t *testing.T) {
	t.Parallel()
	const child = "iceflow-staging-file-limit"
	if !slices.Contains(os.Args, child) {
		exe, err := os.Executable()
		if err != nil {
			t.Fatal(err)
		}
		cmd := exec.CommandContext(t.Context(), exe, "-test.run=^TestFileSizeLimit$", "-test.timeout=30s", "--", child)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("file-limit child: %v\n%s", err, out)
		}
		return
	}
	_, dir := fixture(t)
	l := ledger(t)
	f := mustNew(t, dir, l)
	ctx := t.Context()
	prefix := []byte("within limit")
	var limit syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_FSIZE, &limit); err != nil {
		t.Fatal(err)
	}
	original := limit
	limit.Cur = uint64(len(prefix))
	signal.Ignore(syscall.SIGXFSZ)
	if err := syscall.Setrlimit(syscall.RLIMIT_FSIZE, &limit); err != nil {
		t.Fatal(err)
	}
	const tail = 2
	start := len(prefix) - tail
	if n, err := f.Write(ctx, prefix[:start]); n != start || err != nil {
		t.Fatalf("initial append: %d, %v", n, err)
	}
	other := f
	if n, err := other.Write(ctx, append(bytes.Clone(prefix[start:]), '!')); n != tail ||
		!errors.Is(err, syscall.EFBIG) && !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("write across kernel limit: %d, %v", n, err)
	}
	n, err := f.Write(ctx, []byte{1})
	d := errors.Details(err)
	if n != 0 || !errors.Is(err, syscall.EFBIG) || d.GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED || !d.GetPermanent() {
		t.Fatalf("write beyond kernel limit must not be retried as disk contention: %d, %v", n, err)
	}
	got := make([]byte, len(prefix))
	if n, err := f.ReadAt(ctx, got, 0); n != len(prefix) || err != nil || !bytes.Equal(got, prefix) {
		t.Fatalf("retained prefix: %q, %d, %v", got, n, err)
	}
	if got, err := f.Seal(ctx); err != nil || got != contentOf(prefix) {
		t.Fatalf("sealed prefix after refused append: %+v, %v", got, err)
	}
	if err := charged(ctx, l, ceiling); err != nil {
		t.Fatal(err)
	}
	sibling, err := New(ctx, Args{Directory: dir, Ledger: l, Bytes: capacity - ceiling})
	if err != nil {
		t.Fatal(err)
	}
	own(t, sibling)
	payload := data(capacity-ceiling, 's')
	written, err := sibling.Write(ctx, payload)
	if written != len(prefix) || !errors.Is(err, syscall.EFBIG) && !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("sibling append across the same kernel limit: %d, %v", written, err)
	}
	if err := charged(ctx, l, capacity); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(ctx); err != nil {
		t.Fatal(err)
	}
	limit.Cur = uint64(written - 1)
	if err := syscall.Setrlimit(syscall.RLIMIT_FSIZE, &limit); err != nil {
		t.Fatal(err)
	}
	if n, err := sibling.Write(ctx, payload[written:written+1]); n != 0 || !errors.Is(err, syscall.EFBIG) {
		t.Fatalf("append above reduced kernel limit: %d, %v", n, err)
	}
	buf := make([]byte, written+1)
	if n, err := sibling.ReadAt(ctx, buf, 0); n != written || err != io.EOF || !bytes.Equal(buf[:n], payload[:written]) {
		t.Fatalf("prefix across reduced kernel limit: %d, %v, bytes %x", n, err, buf)
	}
	if err := unreserved(ctx, l, ceiling); err != nil {
		t.Fatal("reduced kernel limit changed the sibling's reservation:", err)
	}
	if err := syscall.Setrlimit(syscall.RLIMIT_FSIZE, &original); err != nil {
		t.Fatal(err)
	}
	if n, err := sibling.Write(ctx, payload[written:]); n != len(payload)-written || err != nil {
		t.Fatalf("append of unwritten suffix after restoring kernel limit: %d, %v", n, err)
	}
	if n, err := sibling.Write(ctx, []byte{1}); n != 0 || errors.Details(err).GetCategory() != pb.ErrorCategory_ERROR_CATEGORY_REQUEST ||
		errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED {
		t.Fatalf("append after filling logical ceiling: %d, %v", n, err)
	}
	if got, err := sibling.Seal(ctx); err != nil || got != contentOf(payload) {
		t.Fatalf("closing the limited file disturbed its sibling: %+v, %v", got, err)
	}
	refund, err := l.Reserve(ctx, ceiling)
	if err != nil {
		t.Fatal("first file's charge was not refunded:", err)
	}
	if err := charged(ctx, l, capacity); err != nil {
		t.Fatal("first close also released its sibling's charge:", err)
	}
	if err := refund.Release(ctx); err != nil {
		t.Fatal(err)
	}
	if err := sibling.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if remaining, err := stages(dir); err != nil || len(remaining) != 0 || !reservable(ctx, l, capacity) {
		t.Fatalf("cleanup after refused write: %v, %v", remaining, err)
	}
}
