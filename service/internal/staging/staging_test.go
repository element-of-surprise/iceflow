package staging

import (
	"bytes"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"syscall"
	"testing"
	"time"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/disk"
	"github.com/gostdlib/base/values/chans"
	"github.com/gostdlib/base/values/sizes"
)

const (
	// capacity is the count of reservable bytes of every test's Ledger.
	capacity = 3 * sizes.KiB
	// ceiling is the byte ceiling of every File that mustNew creates.
	ceiling = sizes.KiB
	// sentinel is the name of the unrelated file that every test directory holds beside its staging files.
	sentinel = "sentinel"
	// sentinelData is the content of the sentinel file, which no File may change or remove.
	sentinelData = "not a staging file"
)

var (
	// eio is an injected input/output failure.
	eio error = &fs.PathError{Op: "fault", Path: "fault", Err: syscall.EIO}
	// enospc is an injected failure of a write for lack of space.
	enospc error = &fs.PathError{Op: "write", Path: "fault", Err: syscall.ENOSPC}
	// busy is the injected failure of every removal that a fakeRoot refuses.
	busy error = &fs.PathError{Op: "remove", Path: "fault", Err: syscall.EBUSY}
)

// ledger returns a fresh Ledger with exactly capacity reservable bytes, failing the test if disk.New fails.
func ledger(t *testing.T) disk.Ledger {
	t.Helper()
	l, err := disk.New(t.Context(), disk.Args{QuotaBytes: capacity + sizes.KiB, HeadroomBytes: sizes.KiB})
	if err != nil {
		t.Fatalf("disk.New: %v", err)
	}
	return l
}

// populate creates dir and its missing parents, with permission 0700, and writes the sentinel file in it, failing the
// test if it cannot.
func populate(t *testing.T, dir string) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatalf("creating %s: %v", dir, err)
	}
	if err := os.WriteFile(filepath.Join(dir, sentinel), []byte(sentinelData), 0o600); err != nil {
		t.Fatalf("writing the sentinel in %s: %v", dir, err)
	}
}

// fixture returns a fresh temporary base directory and dir, its populated subdirectory a/dir, in which a test stages.
func fixture(t *testing.T) (base, dir string) {
	t.Helper()
	base = t.TempDir()
	dir = filepath.Join(base, "a", "dir")
	populate(t, dir)
	return base, dir
}

// stages returns the content of every file in dir but the sentinel, by name. It fails if dir cannot be read or its
// sentinel is missing or changed.
func stages(dir string) (map[string]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	got := map[string]string{}
	found := false
	for _, e := range entries {
		b, err := os.ReadFile(filepath.Join(dir, e.Name()))
		switch {
		case err != nil:
			return nil, err
		case e.Name() != sentinel:
			got[e.Name()] = string(b)
		case string(b) != sentinelData:
			return nil, fmt.Errorf("sentinel in %s changed to %q", dir, b)
		default:
			found = true
		}
	}
	if !found {
		return nil, fmt.Errorf("sentinel in %s is missing", dir)
	}
	return got, nil
}

// staged returns the name and content of the only staging file in dir. It fails as stages does, or if dir does not
// hold exactly one file beside its sentinel.
func staged(dir string) (name, content string, err error) {
	got, err := stages(dir)
	if err != nil {
		return "", "", err
	}
	if len(got) != 1 {
		return "", "", fmt.Errorf("%s holds %d staging files, want 1", dir, len(got))
	}
	name = slices.Collect(maps.Keys(got))[0]
	return name, got[name], nil
}

// mustNew returns a File with a ceiling of ceiling bytes in dir, charged to l, failing the test if New fails. It
// passes the File to own, so that a test that stops early does not leave it open.
func mustNew(t *testing.T, dir string, l disk.Ledger) File {
	t.Helper()
	f, err := New(t.Context(), Args{Directory: dir, Ledger: l, Bytes: ceiling})
	if err != nil {
		t.Fatalf("New(%s): %v", dir, err)
	}
	own(t, f)
	return f
}

// own registers a cleanup that, if the test ends while f still holds its descriptor or its directory, as a test that
// stops early can leave it, closes f and reports that Close's failure; it does nothing for the zero File. Registered
// after fixture, the cleanup runs before the test's temporary directories are removed, and Close ignores the
// cancellation of t.Context() by then. It never repeats a close: Close attempts each descriptor's close at most once
// and then drops it, so a File whose closes were both attempted holds neither and is left alone, and a fake that
// injects a close failure has already closed its real descriptor.
func own(t *testing.T, f File) {
	t.Helper()
	if f == (File{}) {
		return
	}
	t.Cleanup(func() {
		f.s.mu.Lock()
		open := f.s.file != nil || f.s.dir != nil
		f.s.mu.Unlock()
		if !open {
			return
		}
		if err := f.Close(t.Context()); err != nil {
			t.Errorf("closing a staging File that the test left open: %v", err)
		}
	})
}

// reservable reports whether exactly free bytes of l are unreserved: a grant of free bytes succeeds when free is
// positive, and one more byte is then refused. It leaves the bytes it probes reserved, so it is a test's last use of l
// before any release that it checks.
func reservable(ctx context.Context, l disk.Ledger, free int64) bool {
	if free > 0 {
		if _, err := l.Reserve(ctx, free); err != nil {
			return false
		}
	}
	_, err := l.Reserve(ctx, 1)
	return err != nil
}

// charged returns nil if at least bytes, which must be positive and at most capacity, of l are reserved: a grant of
// one more byte than the rest of capacity is then refused. Otherwise it releases that grant at once and returns an
// error.
func charged(ctx context.Context, l disk.Ledger, bytes int64) error {
	r, err := l.Reserve(ctx, capacity-bytes+1)
	if err != nil {
		return nil
	}
	return errors.Join(fmt.Errorf("fewer than %d bytes are reserved", bytes), r.Release(ctx))
}

// appendable returns nil if exactly room bytes are left of f's ceiling: a write of room bytes succeeds and a write of
// one more byte is then refused. It consumes the room it probes, so it is a test's last write through f.
func appendable(ctx context.Context, f File, room int) error {
	if n, err := f.Write(ctx, data(room, 'r')); n != room || err != nil {
		return fmt.Errorf("writing the %d bytes left wrote %d: %v", room, n, err)
	}
	if n, err := f.Write(ctx, []byte{'r'}); n != 0 || err == nil {
		return fmt.Errorf("writing one byte beyond the ceiling wrote %d: %v", n, err)
	}
	return nil
}

// data returns n lowercase letters that cycle through the alphabet from the letter seed selects, so that writes made
// with different seeds differ.
func data(n int, seed byte) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = 'a' + (seed+byte(i))%26
	}
	return b
}

// run performs op through f: "write" writes 512 bytes, and any other op closes f.
func run(ctx context.Context, f File, op string) error {
	if op == "write" {
		_, err := f.Write(ctx, data(512, 'w'))
		return err
	}
	return f.Close(ctx)
}

// writeFault schedules the result of one write through a fakeFile.
type writeFault struct {
	// n is the reported count. For an impossible count the fixture writes nothing; otherwise it writes n bytes.
	n int
	// err is the error that the write reports, or nil for a short write without one.
	err error
}

// readFault schedules the result of one read through a fakeFile.
type readFault struct {
	// at is the read's position, from zero, among every read that reaches the fakeFile.
	at int
	// n is the count of bytes that the read reports, whatever it really read.
	n int
	// err is the error that the read reports instead of its own.
	err error
	// cancel, unless nil, is called once the read has completed, before it returns.
	cancel context.CancelFunc
}

// fakeFile wraps the real descriptor of a staging file to schedule failures, record the calls that reach it and hold
// one call at a gate. Every call reaches it with the state's lock held, and a test sets its fields only while no
// operation of the File is running.
type fakeFile struct {
	// descriptor is the real descriptor that every call passes through to.
	descriptor
	// fault, unless nil, schedules the next write, which clears it.
	fault *writeFault
	// readErr, unless nil, replaces the error of every read.
	readErr error
	// misread, unless nil, schedules the read at its position, which clears it.
	misread *readFault
	// closeErr, unless nil, is joined to the error of the close.
	closeErr error
	// calls records the name of each call that reached the fakeFile, in order.
	calls []string
	// reads records the offset and length of each read that reached the fakeFile, in order.
	reads [][2]int64
	// gate, unless empty, names the next call to hold. That call clears it, sends on entered and waits until proceed
	// is closed.
	gate string
	// entered receives one value when the gated call is held. It must be buffered, so that the send never blocks.
	entered chan<- struct{}
	// proceed is closed to release the gated call.
	proceed <-chan struct{}
}

// pause holds the call named op if it is the gated call, until proceed is closed.
func (ff *fakeFile) pause(op string) {
	if ff.gate != op {
		return
	}
	ff.gate = ""
	ff.entered <- struct{}{}
	<-ff.proceed
}

// Write records the write and holds it if it is gated. Then it writes p through the real descriptor, unless fault
// schedules it, in which case it writes only the specified prefix or reports an impossible count without writing.
func (ff *fakeFile) Write(p []byte) (int, error) {
	ff.calls = append(ff.calls, "write")
	ff.pause("write")
	fault := ff.fault
	if fault == nil {
		return ff.descriptor.Write(p)
	}
	ff.fault = nil
	if fault.n < 0 || fault.n > len(p) {
		return fault.n, fault.err
	}
	n, err := ff.descriptor.Write(p[:fault.n])
	if err != nil {
		return n, err
	}
	return n, fault.err
}

// ReadAt records the read and its offset and length and holds it if it is gated. Then it reads through the real
// descriptor, reporting readErr, unless nil, instead of that read's error, and then, if misread schedules this read,
// misread's count and error instead of both, calling misread's cancel, unless nil, before it returns.
func (ff *fakeFile) ReadAt(p []byte, off int64) (int, error) {
	ff.calls = append(ff.calls, "read")
	ff.reads = append(ff.reads, [2]int64{off, int64(len(p))})
	ff.pause("read")
	n, err := ff.descriptor.ReadAt(p, off)
	if ff.readErr != nil {
		err = ff.readErr
	}
	if m := ff.misread; m != nil && m.at == len(ff.reads)-1 {
		ff.misread = nil
		n, err = m.n, m.err
		if m.cancel != nil {
			m.cancel()
		}
	}
	return n, err
}

// Close records the close and holds it if it is gated. Then it closes the real descriptor and returns that close's
// error joined with closeErr.
func (ff *fakeFile) Close() error {
	ff.calls = append(ff.calls, "close")
	ff.pause("close")
	return errors.Join(ff.descriptor.Close(), ff.closeErr)
}

// fakeRoot wraps the real opened staging directory to schedule failures and record the calls that reach it. Calls
// reach it either from create, before any File exists, or with the state's lock held, and a test sets its fields only
// while no operation of the File is running.
type fakeRoot struct {
	// directory is the real opened directory that every call passes through to.
	directory
	// collide makes creation use the sentinel's name, so that it collides with an existing file.
	collide bool
	// removeFails is the count of removals still to refuse with busy, without trying them.
	removeFails int
	// removeExtra is joined with busy on an injected removal failure.
	removeExtra error
	// closeErr, unless nil, is joined to the error of the close.
	closeErr error
	// calls records the name of each call that reached the fakeRoot, in order.
	calls []string
}

// open records an open and opens dir as openRoot does, returning the fakeRoot that wraps the result, or a nil
// directory with any error.
func (fr *fakeRoot) open(dir string) (directory, error) {
	fr.calls = append(fr.calls, "open")
	d, err := openRoot(dir)
	if err != nil {
		return nil, err
	}
	fr.directory = d
	return fr, nil
}

// OpenFile records a creation and opens name, or the sentinel's name if collide is set, in the real directory.
func (fr *fakeRoot) OpenFile(name string, flag int, perm os.FileMode) (*os.File, error) {
	fr.calls = append(fr.calls, "create")
	if fr.collide {
		name = sentinel
	}
	return fr.directory.OpenFile(name, flag, perm)
}

// Remove records the removal and refuses it with busy while removeFails is positive, decrementing it. Otherwise it
// removes name from the real directory.
func (fr *fakeRoot) Remove(name string) error {
	fr.calls = append(fr.calls, "remove")
	if fr.removeFails > 0 {
		fr.removeFails--
		return errors.Join(busy, fr.removeExtra)
	}
	return fr.directory.Remove(name)
}

// Close records the close, closes the real directory and returns that close's error joined with closeErr.
func (fr *fakeRoot) Close() error {
	fr.calls = append(fr.calls, "close")
	return errors.Join(fr.directory.Close(), fr.closeErr)
}

// install wraps the descriptor and directory of f, which must be open, in a fakeFile and a fakeRoot that pass every
// call through, and returns them.
func install(f File) (*fakeFile, *fakeRoot) {
	f.s.mu.Lock()
	defer f.s.mu.Unlock()
	ff := &fakeFile{descriptor: f.s.file}
	fr := &fakeRoot{directory: f.s.dir}
	f.s.file, f.s.dir = ff, fr
	return ff, fr
}

// ended returns a child of ctx that has already ended: past its deadline if expired, and otherwise canceled.
func ended(ctx context.Context, expired bool) context.Context {
	if expired {
		c, cancel := context.WithDeadline(ctx, time.Unix(0, 0))
		cancel()
		return c
	}
	c, cancel := context.WithCancel(ctx)
	cancel()
	return c
}

// TestNew checks that New creates exactly one empty private file in its directory and charges its whole ceiling,
// which Close credits back; that it refuses invalid Args and refused reservations without touching the filesystem;
// and that a failure to open the directory or create the file leaves no file, closes any directory it opened, reports
// that close's failure and credits the reservation back. No case changes the sentinel beside the file.
func TestNew(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name        string
		dir         string
		raw         bool
		zero        bool
		bytes       int64
		held        int64
		canceled    bool
		collide     bool
		closeErr    error
		wantRoot    []string
		wantInvalid bool
		wantErr     bool
	}{
		{name: "Success: whole capacity", dir: "/a/dir", bytes: capacity, wantRoot: []string{"open", "create"}},
		{name: "Success: one byte", dir: "/a/dir", bytes: 1, wantRoot: []string{"open", "create"}},
		{name: "Success: unclean path used as written", dir: "/a/./dir/", bytes: ceiling, wantRoot: []string{"open", "create"}},
		{
			name:     "Success: free bytes beside a held grant",
			dir:      "/a/dir",
			bytes:    capacity - 2*sizes.KiB,
			held:     2 * sizes.KiB,
			wantRoot: []string{"open", "create"},
		},
		{name: "Error: empty directory", raw: true, bytes: ceiling, wantInvalid: true, wantErr: true},
		{name: "Error: relative directory", dir: "a/dir", raw: true, bytes: ceiling, wantInvalid: true, wantErr: true},
		{name: "Error: invalid UTF-8", dir: "/a/dir/\xff", bytes: ceiling, wantInvalid: true, wantErr: true},
		{name: "Error: NUL byte", dir: "/a/\x00dir", bytes: ceiling, wantInvalid: true, wantErr: true},
		{name: "Error: zero Ledger", dir: "/a/dir", zero: true, bytes: ceiling, wantInvalid: true, wantErr: true},
		{name: "Error: zero bytes", dir: "/a/dir", wantInvalid: true, wantErr: true},
		{name: "Error: negative bytes", dir: "/a/dir", bytes: -1, wantInvalid: true, wantErr: true},
		{name: "Error: larger than capacity", dir: "/a/dir", bytes: capacity + 1, wantErr: true},
		{name: "Error: larger than the free bytes", dir: "/a/dir", bytes: ceiling + 1, held: 2 * sizes.KiB, wantErr: true},
		{name: "Error: canceled context", dir: "/a/dir", bytes: ceiling, canceled: true, wantErr: true},
		{name: "Error: missing directory", dir: "/missing", bytes: ceiling, wantRoot: []string{"open"}, wantErr: true},
		{name: "Error: file as directory", dir: "/a/dir/" + sentinel, bytes: ceiling, wantRoot: []string{"open"}, wantErr: true},
		{
			name:     "Error: name collision",
			dir:      "/a/dir",
			bytes:    ceiling,
			collide:  true,
			wantRoot: []string{"open", "create", "close"},
			wantErr:  true,
		},
		{
			name:     "Error: name collision and directory close failure",
			dir:      "/a/dir",
			bytes:    ceiling,
			collide:  true,
			closeErr: eio,
			wantRoot: []string{"open", "create", "close"},
			wantErr:  true,
		},
	}
	for _, test := range tests {
		base, dir := fixture(t)
		l := ledger(t)
		if test.held > 0 {
			if _, err := l.Reserve(t.Context(), test.held); err != nil {
				t.Fatalf("TestNew(%s): holding %d bytes: %v", test.name, test.held, err)
			}
		}
		a := Args{Directory: base + test.dir, Ledger: l, Bytes: test.bytes}
		if test.raw {
			a.Directory = test.dir
		}
		if test.zero {
			a.Ledger = disk.Ledger{}
		}
		ctx := t.Context()
		if test.canceled {
			ctx = ended(ctx, false)
		}
		root := &fakeRoot{collide: test.collide, closeErr: test.closeErr}

		f, err := create(ctx, a, root.open)
		own(t, f)
		if (err != nil) != test.wantErr {
			t.Errorf("TestNew(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		}
		if test.wantInvalid {
			// New documents a permanent InvalidArgument error for invalid Args. No caller branches on it: the
			// assertion protects New's documented contract.
			if d := errors.Details(err); d.GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT || !d.GetPermanent() {
				t.Errorf("TestNew(%s): got kind %v permanent %t", test.name, d.GetKind(), d.GetPermanent())
			}
		}
		// New documents that a failure to close the directory is joined to its error; this protects that report, not
		// a classification.
		if test.closeErr != nil && !errors.Is(err, test.closeErr) {
			t.Errorf("TestNew(%s): got err == %v, want it to report %v", test.name, err, test.closeErr)
		}
		if !slices.Equal(root.calls, test.wantRoot) {
			t.Errorf("TestNew(%s): got directory calls %v, want %v", test.name, root.calls, test.wantRoot)
		}
		if err != nil {
			if got, err := stages(dir); err != nil || len(got) != 0 {
				t.Errorf("TestNew(%s): got staging files %v (%v), want none", test.name, got, err)
			}
			if f != (File{}) {
				t.Errorf("TestNew(%s): got a nonzero File with an error", test.name)
			}
			if !reservable(t.Context(), l, capacity-test.held) {
				t.Errorf("TestNew(%s): ledger does not have exactly %d free bytes", test.name, capacity-test.held)
			}
			continue
		}
		if name, content, err := staged(dir); err != nil || content != "" {
			t.Errorf("TestNew(%s): got staging file content %q (%v), want an empty file", test.name, content, err)
		} else if info, err := os.Lstat(filepath.Join(dir, name)); err != nil {
			t.Errorf("TestNew(%s): %v", test.name, err)
		} else if mode := info.Mode(); !mode.IsRegular() || mode.Perm()&^0o600 != 0 {
			t.Errorf("TestNew(%s): got staging file mode %v, want a private regular file", test.name, mode)
		}
		if !reservable(t.Context(), l, capacity-test.held-test.bytes) {
			t.Errorf("TestNew(%s): ledger does not have exactly %d free bytes", test.name, capacity-test.held-test.bytes)
		}
		if err := f.Close(t.Context()); err != nil {
			t.Errorf("TestNew(%s): Close: %v", test.name, err)
		}
		if got, err := stages(dir); err != nil || len(got) != 0 {
			t.Errorf("TestNew(%s): after Close got staging files %v (%v), want none", test.name, got, err)
		}
		if !reservable(t.Context(), l, test.bytes) {
			t.Errorf("TestNew(%s): Close did not credit back exactly %d bytes", test.name, test.bytes)
		}
	}
}

// TestWrite checks that writes through copies of a File share its ceiling and append exactly what they report: a
// request that fits is written whole, one that does not fit the room left writes nothing, a done context writes
// nothing, and a write that fails or ends short keeps the bytes it really wrote counted against the ceiling. It reads
// the file's actual content and probes the room left and the Ledger's free bytes afterward. Even a full-count
// descriptor failure is returned; filling the remaining room after a valid fault seals exactly the accounted bytes.
func TestWrite(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		zero      bool
		prior     []int
		size      int
		fault     *writeFault
		canceled  bool
		expired   bool
		wantN     int
		wantKind  pb.ErrorKind
		permanent bool
		wantErr   bool
	}{
		{name: "Success: within the ceiling", size: 512, wantN: 512},
		{name: "Success: exact fit after writes through copies", prior: []int{512, 256}, size: 256, wantN: 256},
		{name: "Success: empty write at the ceiling", prior: []int{ceiling}, wantN: 0},
		{name: "Error: larger than the ceiling", size: ceiling + 1, wantErr: true},
		{name: "Error: larger than the room left by copies", prior: []int{1000}, size: 25, wantErr: true},
		{name: "Error: canceled context", size: 512, canceled: true, wantErr: true},
		{name: "Error: expired context", size: 512, expired: true, wantErr: true},
		{name: "Error: zero File", size: 1, zero: true, wantErr: true},
		{
			name:    "Error: full disk after a partial write",
			prior:   []int{100},
			size:    512,
			fault:   &writeFault{n: 200, err: enospc},
			wantN:   200,
			wantErr: true,
		},
		{name: "Error: full disk before any byte", size: 512, fault: &writeFault{err: enospc}, wantErr: true},
		{name: "Error: quota after half an append", size: 512, fault: &writeFault{n: 256, err: syscall.EDQUOT},
			wantN: 256, wantKind: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED, wantErr: true},
		{name: "Error: file-size limit after half an append", size: 512, fault: &writeFault{n: 256, err: syscall.EFBIG},
			wantN: 256, wantKind: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED, permanent: true, wantErr: true},
		{name: "Error: input/output failure reports every requested byte written", size: 512, fault: &writeFault{n: 512, err: eio},
			wantN: 512, wantKind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, wantErr: true},
		{name: "Error: short write without an error", size: 100, fault: &writeFault{n: 40}, wantN: 40, wantErr: true},
		{name: "Error: impossible positive write count", size: 8, fault: &writeFault{n: 9}, wantErr: true},
		{name: "Error: impossible negative write count with a disk error", size: 8, fault: &writeFault{n: -1, err: enospc}, wantErr: true},
	}
	for _, test := range tests {
		_, dir := fixture(t)
		l := ledger(t)
		f := mustNew(t, dir, l)
		ff, _ := install(f)
		var want []byte
		for i, size := range test.prior {
			p, other := data(size, byte(i)), f
			if n, err := other.Write(t.Context(), p); n != size || err != nil {
				t.Fatalf("TestWrite(%s): prior write of %d bytes wrote %d: %v", test.name, size, n, err)
			}
			want = append(want, p...)
		}
		ff.fault = test.fault
		ctx := t.Context()
		if test.canceled || test.expired {
			ctx = ended(ctx, test.expired)
		}
		target := f
		if test.zero {
			target = File{}
		}
		p := data(test.size, 'x')

		n, err := target.Write(ctx, p)
		if (err != nil) != test.wantErr {
			t.Errorf("TestWrite(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		}
		if n != test.wantN {
			t.Errorf("TestWrite(%s): got n == %d, want %d", test.name, n, test.wantN)
		}
		// Retryability distinguishes quota pressure from a kernel size limit; neither permits replay of reported bytes.
		if test.wantKind != 0 {
			d := errors.Details(err)
			if d.GetKind() != test.wantKind || d.GetPermanent() != test.permanent || !errors.Is(err, test.fault.err) {
				t.Errorf("%s: unexpected write classification %v, cause %v", test.name, d, err)
			}
		}
		want = append(want, p[:test.wantN]...)
		if _, content, err := staged(dir); err != nil || content != string(want) {
			t.Errorf("TestWrite(%s): got %d bytes of content (%v), want the %d bytes written", test.name, len(content), err, len(want))
		}
		if test.fault != nil && (test.fault.n < 0 || test.fault.n > len(p)) {
			calls := len(ff.calls)
			copy := f
			_, writeErr := copy.Write(t.Context(), p)
			_, readErr := copy.ReadAt(t.Context(), p, 0)
			_, sealErr := f.Seal(t.Context())
			if writeErr == nil || readErr == nil || sealErr == nil || len(ff.calls) != calls ||
				test.fault.err != nil && !errors.Is(err, test.fault.err) {
				t.Errorf("%s: unusable file allowed I/O or lost the original failure", test.name)
			}
		} else if err := appendable(t.Context(), f, ceiling-len(want)); err != nil {
			t.Errorf("TestWrite(%s): %v", test.name, err)
		} else if test.fault != nil {
			want = append(want, data(ceiling-len(want), 'r')...)
			if got, err := f.Seal(t.Context()); err != nil || got != contentOf(want) {
				t.Errorf("%s: seal after filling only the remaining room: %+v, %v", test.name, got, err)
			}
		}
		if !reservable(t.Context(), l, capacity-ceiling) {
			t.Errorf("TestWrite(%s): ledger does not have exactly %d free bytes", test.name, capacity-ceiling)
		}
		if err := f.Close(t.Context()); err != nil {
			t.Errorf("TestWrite(%s): Close: %v", test.name, err)
		}
	}
}

// TestReadAt checks that ReadAt returns the file's actual bytes at nonnegative offsets, reports a read that reaches the
// end of the data with the bytes before it and exactly io.EOF, and treats an error that wraps or joins io.EOF as a
// failure. An EIO with a valid count is retryable; an impossible count with the same cause is an internal error.
// Neither read fault consumes append capacity or makes the file unusable. A negative offset, a done context
// and the zero File fail before a read reaches the file.
func TestReadAt(t *testing.T) {
	t.Parallel()
	content := data(600, 'a')
	tests := []struct {
		name     string
		zero     bool
		off      int64
		size     int
		readErr  error
		misread  *readFault
		canceled bool
		expired  bool
		wantN    int
		wantKind pb.ErrorKind
		wantRead bool
		wantEOF  bool
		wantErr  bool
	}{
		{name: "Success: whole data", size: 600, wantN: 600, wantRead: true},
		{name: "Success: interior", off: 100, size: 200, wantN: 200, wantRead: true},
		{name: "Error: full read with input/output failure", off: 100, size: 8, readErr: eio, wantN: 8,
			wantRead: true, wantErr: true, wantKind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE},
		{name: "Error: impossible read count with input/output failure", off: 100, size: 8, misread: &readFault{n: 9, err: eio},
			wantRead: true, wantErr: true, wantKind: pb.ErrorKind_ERROR_KIND_INTERNAL},
		{name: "Error: oversize read is not an end-of-input observation", size: 8, misread: &readFault{n: 9, err: io.EOF}, wantRead: true, wantErr: true},
		{name: "Error: negative read count", size: 8, misread: &readFault{n: -1}, wantRead: true, wantErr: true},
		{name: "Error: short read without a terminal error", size: 8, misread: &readFault{n: 3}, wantN: 3, wantRead: true, wantErr: true},
		{name: "Success: empty buffer at the end", off: 600, wantRead: true},
		{name: "Error: across the end", off: 500, size: 200, wantN: 100, wantRead: true, wantEOF: true, wantErr: true},
		{name: "Error: beyond the end", off: 700, size: 10, wantRead: true, wantEOF: true, wantErr: true},
		{name: "Error: negative offset", off: -1, size: 10, wantErr: true},
		{name: "Error: canceled context", size: 10, canceled: true, wantErr: true},
		{name: "Error: expired context", size: 10, expired: true, wantErr: true},
		{name: "Error: zero File", size: 10, zero: true, wantErr: true},
		{
			name:     "Error: end of data joined with a failure",
			off:      500,
			size:     200,
			readErr:  errors.Join(io.EOF, eio),
			wantN:    100,
			wantRead: true,
			wantErr:  true,
		},
		{
			name:     "Error: wrapped end of data",
			off:      500,
			size:     200,
			readErr:  fmt.Errorf("partial read: %w", io.EOF),
			wantN:    100,
			wantRead: true,
			wantErr:  true,
		},
	}
	for _, test := range tests {
		_, dir := fixture(t)
		l := ledger(t)
		f := mustNew(t, dir, l)
		if n, err := f.Write(t.Context(), content); n != len(content) || err != nil {
			t.Fatalf("TestReadAt(%s): writing %d bytes wrote %d: %v", test.name, len(content), n, err)
		}
		ff, _ := install(f)
		ff.readErr = test.readErr
		ff.misread = test.misread
		ctx := t.Context()
		if test.canceled || test.expired {
			ctx = ended(ctx, test.expired)
		}
		target := f
		if test.zero {
			target = File{}
		}
		p := make([]byte, test.size)

		n, err := target.ReadAt(ctx, p, test.off)
		switch {
		case (err != nil) != test.wantErr:
			t.Errorf("TestReadAt(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		// An io.ReaderAt caller's end-of-input branch compares with io.EOF exactly, as service/blob's verifier does.
		case (err == io.EOF) != test.wantEOF:
			t.Errorf("TestReadAt(%s): got err == %v, want exactly io.EOF == %t", test.name, err, test.wantEOF)
		case n != test.wantN:
			t.Errorf("TestReadAt(%s): got n == %d, want %d", test.name, n, test.wantN)
		case test.wantN > 0 && !bytes.Equal(p[:n], content[test.off:test.off+int64(n)]):
			t.Errorf("TestReadAt(%s): got bytes %q, want the file's bytes at offset %d", test.name, p[:n], test.off)
		}
		if got := slices.Contains(ff.calls, "read"); got != test.wantRead {
			t.Errorf("TestReadAt(%s): got a read reaching the file == %t, want %t", test.name, got, test.wantRead)
		}
		if test.wantKind != 0 {
			d := errors.Details(err)
			if d.GetKind() != test.wantKind || !errors.Is(err, eio) ||
				test.wantKind == pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE && d.GetPermanent() {
				t.Errorf("%s: read classification %v, cause %v", test.name, d, err)
			}
			ff.readErr = nil
			suffix := data(ceiling-len(content), 'r')
			if n, err := f.Write(ctx, suffix); n != len(suffix) || err != nil {
				t.Fatalf("%s: append after read fault: %d, %v", test.name, n, err)
			}
			if got, err := f.Seal(ctx); err != nil || got != contentOf(bytes.Join([][]byte{content, suffix}, nil)) {
				t.Errorf("%s: sealed content after read fault: %+v, %v", test.name, got, err)
			}
		}
		if err := f.Close(t.Context()); err != nil {
			t.Errorf("TestReadAt(%s): Close: %v", test.name, err)
		}
	}
}

// TestClose checks that Close through any copy closes the descriptor exactly once, removes only the file's private
// name, even after its directory's ancestor is renamed or once the name is already gone, closes the directory once,
// and credits the reservation back exactly once and only after all three succeed. A refused removal keeps the file
// and its charge until a later Close retries only the removal; a failed close is reported again by every later Close
// and keeps the charge for good. After Close starts, a Write or ReadAt through a copy reaches no descriptor. Once
// every observation is made, one more Close, with no refusal left to inject, must finish a kept file's cleanup.
func TestClose(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name        string
		closes      int
		zero        bool
		canceled    bool
		moved       bool
		gone        bool
		fileErr     error
		removeFails int
		removeExtra error
		rootErr     error
		wantErr     bool
		wantLastErr bool
		wantCauses  []error
		wantKept    bool
		wantRoot    []string
		wantFree    int64
	}{
		{name: "Success: clean close", closes: 1, wantRoot: []string{"remove", "close"}, wantFree: capacity},
		{name: "Success: repeated through copies", closes: 3, wantRoot: []string{"remove", "close"}, wantFree: capacity},
		{name: "Success: canceled context", closes: 1, canceled: true, wantRoot: []string{"remove", "close"}, wantFree: capacity},
		{name: "Success: ancestor renamed", closes: 1, moved: true, wantRoot: []string{"remove", "close"}, wantFree: capacity},
		{name: "Success: name already gone", closes: 1, gone: true, wantRoot: []string{"remove", "close"}, wantFree: capacity},
		{
			name: "Error: compound removal failure retains file and charge", closes: 1, removeFails: 1, removeExtra: fs.ErrNotExist,
			wantErr: true, wantLastErr: true, wantCauses: []error{busy, fs.ErrNotExist}, wantKept: true,
			wantRoot: []string{"remove"}, wantFree: capacity - ceiling,
		},
		{
			name:        "Error: removal refused, then retried",
			closes:      2,
			removeFails: 1,
			wantErr:     true,
			wantCauses:  []error{busy},
			wantRoot:    []string{"remove", "remove", "close"},
			wantFree:    capacity,
		},
		{
			name:        "Error: removal refused twice",
			closes:      2,
			removeFails: 2,
			wantErr:     true,
			wantLastErr: true,
			wantCauses:  []error{busy},
			wantKept:    true,
			wantRoot:    []string{"remove", "remove"},
			wantFree:    capacity - ceiling,
		},
		{
			name:        "Error: file close failure",
			closes:      2,
			fileErr:     eio,
			wantErr:     true,
			wantLastErr: true,
			wantCauses:  []error{eio},
			wantRoot:    []string{"remove", "close"},
			wantFree:    capacity - ceiling,
		},
		{
			name:        "Error: directory close failure",
			closes:      2,
			rootErr:     eio,
			wantErr:     true,
			wantLastErr: true,
			wantCauses:  []error{eio},
			wantRoot:    []string{"remove", "close"},
			wantFree:    capacity - ceiling,
		},
		{
			name:        "Error: file close failure and refused removal",
			closes:      2,
			fileErr:     eio,
			removeFails: 1,
			wantErr:     true,
			wantLastErr: true,
			wantCauses:  []error{eio, busy},
			wantRoot:    []string{"remove", "remove", "close"},
			wantFree:    capacity - ceiling,
		},
		{
			name:        "Error: zero File",
			closes:      1,
			zero:        true,
			wantErr:     true,
			wantLastErr: true,
			wantKept:    true,
			wantFree:    capacity - ceiling,
		},
	}
	for _, test := range tests {
		base, dir := fixture(t)
		l := ledger(t)
		f := mustNew(t, dir, l)
		if n, err := f.Write(t.Context(), data(100, 'c')); n != 100 || err != nil {
			t.Fatalf("TestClose(%s): writing 100 bytes wrote %d: %v", test.name, n, err)
		}
		name, _, err := staged(dir)
		if err != nil {
			t.Fatalf("TestClose(%s): %v", test.name, err)
		}
		if test.moved {
			if err := os.Rename(filepath.Join(base, "a"), filepath.Join(base, "b")); err != nil {
				t.Fatalf("TestClose(%s): %v", test.name, err)
			}
			populate(t, dir)
			dir = filepath.Join(base, "b", "dir")
		}
		if test.gone {
			if err := os.Remove(filepath.Join(dir, name)); err != nil {
				t.Fatalf("TestClose(%s): %v", test.name, err)
			}
		}
		ff, fr := install(f)
		ff.closeErr, fr.removeFails, fr.closeErr = test.fileErr, test.removeFails, test.rootErr
		fr.removeExtra = test.removeExtra
		ctx := t.Context()
		if test.canceled {
			ctx = ended(ctx, false)
		}
		target := f
		if test.zero {
			target = File{}
		}

		var first, last error
		for i := range test.closes {
			other := target
			last = other.Close(ctx)
			if i == 0 {
				first = last
			}
		}
		if (first != nil) != test.wantErr {
			t.Errorf("TestClose(%s): got first err == %v, wantErr == %t", test.name, first, test.wantErr)
		}
		if (last != nil) != test.wantLastErr {
			t.Errorf("TestClose(%s): got last err == %v, wantLastErr == %t", test.name, last, test.wantLastErr)
		}
		// Close documents that it returns every independent failure; this protects that report, not a classification.
		for _, cause := range test.wantCauses {
			if !errors.Is(first, cause) {
				t.Errorf("TestClose(%s): got first err == %v, want it to report %v", test.name, first, cause)
			}
		}
		if !test.zero {
			other := f
			if n, err := other.Write(t.Context(), []byte{'x'}); n != 0 || err == nil {
				t.Errorf("TestClose(%s): Write after Close wrote %d: %v", test.name, n, err)
			}
			if n, err := other.ReadAt(t.Context(), make([]byte, 1), 0); n != 0 || err == nil {
				t.Errorf("TestClose(%s): ReadAt after Close read %d: %v", test.name, n, err)
			}
		}
		wantFile := []string{"close"}
		if test.zero {
			wantFile = nil
		}
		if !slices.Equal(ff.calls, wantFile) {
			t.Errorf("TestClose(%s): got descriptor calls %v, want %v", test.name, ff.calls, wantFile)
		}
		if !slices.Equal(fr.calls, test.wantRoot) {
			t.Errorf("TestClose(%s): got directory calls %v, want %v", test.name, fr.calls, test.wantRoot)
		}
		want := map[string]string{}
		if test.wantKept {
			want[name] = string(data(100, 'c'))
		}
		if got, err := stages(dir); err != nil || !maps.Equal(got, want) {
			t.Errorf("TestClose(%s): got %d staging files (%v), want %d with the kept file's content", test.name, len(got), err, len(want))
		}
		if test.moved {
			if got, err := stages(filepath.Join(base, "a", "dir")); err != nil || len(got) != 0 {
				t.Errorf("TestClose(%s): got staging files %v (%v) at the old path, want none", test.name, got, err)
			}
		}
		if !reservable(t.Context(), l, test.wantFree) {
			t.Errorf("TestClose(%s): ledger does not have exactly %d free bytes", test.name, test.wantFree)
		}
		// A kept file's name, its open directory and, in the zero File's row, its open descriptor remain. With every
		// observation made and no refusal left to inject, one more Close must finish that cleanup.
		if test.wantKept {
			if err := f.Close(t.Context()); err != nil {
				t.Errorf("TestClose(%s): final Close: %v", test.name, err)
			}
		}
	}
}

// TestCloseConcurrent checks Close against operations through copies of the same File while the first operation is
// held inside the file's own I/O. While it is held, the file is still present and its whole ceiling still charged.
// Afterward a Close started behind a held write lets that write finish first, a write started behind a held Close is
// refused without reaching the descriptor, and concurrent Closes all succeed; the descriptor is closed and the name
// removed once, and the ceiling is credited back. It does not show that the later operations reached the file's lock
// before the first was released, only that their outcomes are those of running after it.
func TestCloseConcurrent(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		ops      []string
		wantErrs []bool
		wantFile []string
	}{
		{
			name:     "Success: close behind a held write",
			ops:      []string{"write", "close"},
			wantErrs: []bool{false, false},
			wantFile: []string{"write", "close"},
		},
		{
			name:     "Success: closes behind a held close",
			ops:      []string{"close", "close", "close", "close", "close"},
			wantErrs: []bool{false, false, false, false, false},
			wantFile: []string{"close"},
		},
		{
			name:     "Error: write behind a held close",
			ops:      []string{"close", "write"},
			wantErrs: []bool{false, true},
			wantFile: []string{"close"},
		},
	}
	for _, test := range tests {
		_, dir := fixture(t)
		l := ledger(t)
		f := mustNew(t, dir, l)
		ff, fr := install(f)
		entered, proceed := make(chan struct{}, 1), make(chan struct{})
		ff.gate, ff.entered, ff.proceed = test.ops[0], entered, proceed
		errs := make([]error, len(test.ops))

		// From the first launch until proceed is closed and Wait returns, nothing may stop the test: a held operation
		// would never finish.
		g := context.Pool(t.Context()).Group()
		for i, op := range test.ops {
			other := f
			g.Go(t.Context(), func(ctx context.Context) error {
				errs[i] = run(ctx, other, op)
				return nil
			})
			if i > 0 {
				continue
			}
			wait, cancel := context.WithTimeout(t.Context(), time.Minute)
			_, r := chans.Get(wait, entered)
			cancel()
			if !r.OK() {
				t.Errorf("TestCloseConcurrent(%s): the %s never reached the descriptor: %v", test.name, op, r)
				continue
			}
			if err := charged(t.Context(), l, ceiling); err != nil {
				t.Errorf("TestCloseConcurrent(%s): during the held %s: %v", test.name, op, err)
			}
			if _, _, err := staged(dir); err != nil {
				t.Errorf("TestCloseConcurrent(%s): during the held %s: %v", test.name, op, err)
			}
		}
		close(proceed)
		if err := g.Wait(t.Context()); err != nil {
			t.Errorf("TestCloseConcurrent(%s): %v", test.name, err)
		}

		for i, err := range errs {
			if (err != nil) != test.wantErrs[i] {
				t.Errorf("TestCloseConcurrent(%s): %s %d got err == %v, wantErr == %t", test.name, test.ops[i], i, err, test.wantErrs[i])
			}
		}
		if !slices.Equal(ff.calls, test.wantFile) {
			t.Errorf("TestCloseConcurrent(%s): got descriptor calls %v, want %v", test.name, ff.calls, test.wantFile)
		}
		if want := []string{"remove", "close"}; !slices.Equal(fr.calls, want) {
			t.Errorf("TestCloseConcurrent(%s): got directory calls %v, want %v", test.name, fr.calls, want)
		}
		if got, err := stages(dir); err != nil || len(got) != 0 {
			t.Errorf("TestCloseConcurrent(%s): got staging files %v (%v), want none", test.name, got, err)
		}
		if !reservable(t.Context(), l, capacity) {
			t.Errorf("TestCloseConcurrent(%s): ledger does not have exactly %d free bytes", test.name, capacity)
		}
	}
}
