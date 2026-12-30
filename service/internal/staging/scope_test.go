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
	"testing"
	"time"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/disk"
	"github.com/gostdlib/base/values/chans"
)

// fakeParent wraps the real opened parent of a scope to schedule failures and record the calls that reach it. Calls
// reach it either from newScope, before any Scope exists, or with the scope's lock held, and a test sets its fields
// only while no operation of the Scope is running.
type fakeParent struct {
	// parentDir is the real opened parent that every call passes through to.
	parentDir
	// collide makes directory creation use the sentinel's name, so that it collides with an existing file.
	collide bool
	// perm records the permission that the last directory creation requested.
	perm os.FileMode
	// openErr, unless nil, refuses every directory open with it, without trying the open.
	openErr error
	// createErr, unless nil, refuses every file creation in a directory that OpenDir opens with it, without trying it.
	createErr error
	// dirs records the fakeRoot that wraps each directory that OpenDir opened, in order.
	dirs []*fakeRoot
	// removeFails is the count of removals still to refuse with busy, without trying them.
	removeFails int
	// removeExtra is joined with busy on an injected removal failure.
	removeExtra error
	// closeErr, unless nil, is joined to the error of the close.
	closeErr error
	// calls records the name of each call that reached the fakeParent, in order.
	calls []string
}

// open records an open and opens path as openParent does, returning the fakeParent that wraps the result, or a nil
// parentDir with any error.
func (fp *fakeParent) open(path string) (parentDir, error) {
	fp.calls = append(fp.calls, "open")
	p, err := openParent(path)
	if err != nil {
		return nil, err
	}
	fp.parentDir = p
	return fp, nil
}

// Mkdir records the creation and its permission, and creates name, or the sentinel's name if collide is set, in the
// real parent.
func (fp *fakeParent) Mkdir(name string, perm os.FileMode) error {
	fp.calls = append(fp.calls, "mkdir")
	fp.perm = perm
	if fp.collide {
		name = sentinel
	}
	return fp.parentDir.Mkdir(name, perm)
}

// OpenDir records the open and refuses it with openErr, unless that is nil, without trying it. Otherwise it opens name
// in the real parent and returns a fakeRoot, which it records in dirs, that wraps the result and passes every call
// through, except that a refusing directory refuses every creation with createErr unless that is nil. It returns a nil
// directory with any error.
func (fp *fakeParent) OpenDir(name string) (directory, error) {
	fp.calls = append(fp.calls, "openDir")
	if fp.openErr != nil {
		return nil, fp.openErr
	}
	d, err := fp.parentDir.OpenDir(name)
	if err != nil {
		return nil, err
	}
	if fp.createErr != nil {
		d = refusing{directory: d, err: fp.createErr}
	}
	fr := &fakeRoot{directory: d}
	fp.dirs = append(fp.dirs, fr)
	return fr, nil
}

// Remove records the removal and refuses it with busy while removeFails is positive, decrementing it. Otherwise it
// removes name from the real parent.
func (fp *fakeParent) Remove(name string) error {
	fp.calls = append(fp.calls, "remove")
	if fp.removeFails > 0 {
		fp.removeFails--
		return errors.Join(busy, fp.removeExtra)
	}
	return fp.parentDir.Remove(name)
}

// Close records the close, closes the real parent and returns that close's error joined with closeErr.
func (fp *fakeParent) Close() error {
	fp.calls = append(fp.calls, "close")
	return errors.Join(fp.parentDir.Close(), fp.closeErr)
}

// refusing wraps a real opened staging directory and refuses every file creation in it, without trying it.
type refusing struct {
	// directory is the real opened directory that every other call passes through to.
	directory
	// err is the error that every creation fails with.
	err error
}

// OpenFile refuses the creation of name with r's err, without trying it.
func (r refusing) OpenFile(name string, flag int, perm os.FileMode) (*os.File, error) {
	return nil, r.err
}

// ordered wraps the descriptor of one File of a scope and, when the descriptor's close reaches it, appends the File's
// creation index to a log that the scope's Files share. TestCloseScope, which wraps descriptors in it, makes every
// Close of their Files synchronously, so the log is never accessed concurrently, and it reads the log only after the
// Closes that it judges have returned.
type ordered struct {
	// descriptor is the descriptor that every call passes through to.
	descriptor
	// index is the position, in creation order, of the File whose descriptor is wrapped.
	index int
	// log is the shared log of creation indexes, in the order in which the closes of their descriptors reached it.
	log *[]int
}

// Close appends o's index to its log and then closes the descriptor that o wraps, returning that close's error.
func (o ordered) Close() error {
	*o.log = append(*o.log, o.index)
	return o.descriptor.Close()
}

// mustScope returns a Scope whose directory newScope creates in parent, holding at most limit Files charged to l, and
// the fakeParent that wraps its parent and passes every call through, failing the test if newScope fails. It passes the
// Scope and terminal, which is nil or the injected close failure that the test expects every later Close of the Scope
// to report again, to ownScope before it checks the error, and it cancels the context that it creates the Scope with as
// soon as newScope returns, so that every later operation shows that the Scope needs nothing of that context.
func mustScope(t *testing.T, parent string, l disk.Ledger, limit int, terminal error) (Scope, *fakeParent) {
	t.Helper()
	fp := &fakeParent{}
	ctx, cancel := context.WithCancel(t.Context())
	s, err := newScope(ctx, ScopeArgs{Parent: parent, Ledger: l, MaxFiles: limit}, fp.open)
	cancel()
	ownScope(t, s, terminal)
	if err != nil {
		t.Fatalf("newScope(%s): %v", parent, err)
	}
	return s, fp
}

// ownScope registers a cleanup that closes s, as a test that stops early can leave it open and some tests leave the
// only Close of a Scope to it; it does nothing for the zero Scope. Registered after fixture, the cleanup runs before
// the test's temporary directories are removed, and Close ignores the cancellation of t.Context() by then. The cleanup
// reports a failure of that Close unless terminal is not nil and the failure wraps it: terminal is an injected failure
// to close a File's descriptor or the parent, which Close never retries, so the test expects every later Close, this
// one included, to report it again. Whether or not it reports the failure, the cleanup then closes the real parent that
// s still holds, if any, unwrapping a fakeParent so that nothing is injected again, and reports that close's failure.
// It neither changes the result of s's Close nor credits the Ledger, and a parent that s's Close already attempted to
// close, as a fake that injects a close failure closes it first, is gone.
func ownScope(t *testing.T, s Scope, terminal error) {
	t.Helper()
	if s == (Scope{}) {
		return
	}
	t.Cleanup(func() {
		err := s.Close(t.Context())
		if err == nil {
			return
		}
		if terminal == nil || !errors.Is(err, terminal) {
			t.Errorf("closing a staging Scope at the end of the test: %v", err)
		}
		s.s.mu.Lock()
		p := s.s.parent
		s.s.mu.Unlock()
		if fp, ok := p.(*fakeParent); ok {
			p = fp.parentDir
		}
		if p == nil {
			return
		}
		if err := p.Close(); err != nil {
			t.Errorf("closing the parent of a staging Scope that the test left open: %v", err)
		}
	})
}

// unreserved returns nil if exactly free bytes of l are unreserved: a grant of free bytes succeeds when free is
// positive, and one more byte is then refused. Unlike reservable, it releases every grant that it makes, so a test may
// keep using l afterward.
func unreserved(ctx context.Context, l disk.Ledger, free int64) error {
	var probe disk.Reservation
	if free > 0 {
		r, err := l.Reserve(ctx, free)
		if err != nil {
			return fmt.Errorf("fewer than %d bytes are unreserved: %w", free, err)
		}
		probe = r
	}
	var errs []error
	if r, err := l.Reserve(ctx, 1); err == nil {
		errs = append(errs, fmt.Errorf("more than %d bytes are unreserved", free), r.Release(ctx))
	}
	if free > 0 {
		errs = append(errs, probe.Release(ctx))
	}
	return errors.Join(errs...)
}

// others returns the names, in order, of every entry in dir but the sentinel, which it checks as stages does. It fails
// if dir cannot be read or its sentinel is missing or changed.
func others(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var names []string
	found := false
	for _, e := range entries {
		if e.Name() != sentinel {
			names = append(names, e.Name())
			continue
		}
		b, err := os.ReadFile(filepath.Join(dir, sentinel))
		if err != nil {
			return nil, err
		}
		if string(b) != sentinelData {
			return nil, fmt.Errorf("sentinel in %s changed to %q", dir, b)
		}
		found = true
	}
	if !found {
		return nil, fmt.Errorf("sentinel in %s is missing", dir)
	}
	return names, nil
}

// contents returns the content of every entry in dir, a scope's directory, which holds no sentinel, by name. It fails
// if dir cannot be read or holds anything but regular files.
func contents(dir string) (map[string]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	got := map[string]string{}
	for _, e := range entries {
		if !e.Type().IsRegular() {
			return nil, fmt.Errorf("%s holds %s, which is not a regular file", dir, e.Name())
		}
		b, err := os.ReadFile(filepath.Join(dir, e.Name()))
		if err != nil {
			return nil, err
		}
		got[e.Name()] = string(b)
	}
	return got, nil
}

// lifecycle runs one whole Scope in parent, charged to l, through the production path: NewScope with a limit of one
// File, a NewFile of 256 bytes, a Write of all of them and Close. A failed step after NewScope does not skip the
// Close. It returns the Scope, or the zero Scope if NewScope fails, and every failure, joined.
func lifecycle(ctx context.Context, parent string, l disk.Ledger) (Scope, error) {
	s, err := NewScope(ctx, ScopeArgs{Parent: parent, Ledger: l, MaxFiles: 1})
	if err != nil {
		return Scope{}, err
	}
	var errs []error
	f, err := s.NewFile(ctx, 256)
	if err != nil {
		errs = append(errs, err)
	} else if n, err := f.Write(ctx, data(256, 'o')); n != 256 || err != nil {
		errs = append(errs, fmt.Errorf("writing 256 bytes wrote %d: %v", n, err))
	}
	errs = append(errs, s.Close(ctx))
	return s, errors.Join(errs...)
}

// TestNewScope checks that NewScope creates exactly one empty private directory with a fresh name in its parent and
// charges nothing for it, and that Close removes it; that invalid ScopeArgs and a done context are refused without
// touching the filesystem; and that a failure to open the parent or a name collision, which is neither retried nor
// adopted, leaves no directory, closes any parent that it opened and reports that close's failure. No case changes the
// sentinel beside the directory.
func TestNewScope(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name        string
		parent      string
		raw         bool
		zero        bool
		limit       int
		canceled    bool
		collide     bool
		closeErr    error
		wantParent  []string
		wantCauses  []error
		wantInvalid bool
		wantErr     bool
	}{
		{name: "Success: one file", parent: "/a/dir", limit: 1, wantParent: []string{"open", "mkdir"}},
		{name: "Success: unclean path used as written", parent: "/a/./dir/", limit: 4, wantParent: []string{"open", "mkdir"}},
		{name: "Error: empty parent", raw: true, limit: 1, wantInvalid: true, wantErr: true},
		{name: "Error: relative parent", parent: "a/dir", raw: true, limit: 1, wantInvalid: true, wantErr: true},
		{name: "Error: invalid UTF-8", parent: "/a/dir/\xff", limit: 1, wantInvalid: true, wantErr: true},
		{name: "Error: NUL byte", parent: "/a/\x00dir", limit: 1, wantInvalid: true, wantErr: true},
		{name: "Error: zero Ledger", parent: "/a/dir", zero: true, limit: 1, wantInvalid: true, wantErr: true},
		{name: "Error: zero files", parent: "/a/dir", wantInvalid: true, wantErr: true},
		{name: "Error: negative files", parent: "/a/dir", limit: -1, wantInvalid: true, wantErr: true},
		{name: "Error: canceled context", parent: "/a/dir", limit: 1, canceled: true, wantCauses: []error{context.Canceled}, wantErr: true},
		{name: "Error: missing parent", parent: "/missing", limit: 1, wantParent: []string{"open"}, wantErr: true},
		{name: "Error: file as parent", parent: "/a/dir/" + sentinel, limit: 1, wantParent: []string{"open"}, wantErr: true},
		{
			name:       "Error: name collision",
			parent:     "/a/dir",
			limit:      1,
			collide:    true,
			wantParent: []string{"open", "mkdir", "close"},
			wantCauses: []error{fs.ErrExist},
			wantErr:    true,
		},
		{
			name:       "Error: name collision and parent close failure",
			parent:     "/a/dir",
			limit:      1,
			collide:    true,
			closeErr:   eio,
			wantParent: []string{"open", "mkdir", "close"},
			wantCauses: []error{fs.ErrExist, eio},
			wantErr:    true,
		},
	}
	for _, test := range tests {
		base, dir := fixture(t)
		l := ledger(t)
		a := ScopeArgs{Parent: base + test.parent, Ledger: l, MaxFiles: test.limit}
		if test.raw {
			a.Parent = test.parent
		}
		if test.zero {
			a.Ledger = disk.Ledger{}
		}
		ctx := t.Context()
		if test.canceled {
			ctx = ended(ctx, false)
		}
		fp := &fakeParent{collide: test.collide, closeErr: test.closeErr}

		s, err := newScope(ctx, a, fp.open)
		ownScope(t, s, nil)
		if (err != nil) != test.wantErr {
			t.Errorf("TestNewScope(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		}
		if test.wantInvalid {
			// NewScope documents a permanent InvalidArgument error for invalid ScopeArgs. No caller branches on it: the
			// assertion protects NewScope's documented constructor contract.
			if d := errors.Details(err); d.GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT || !d.GetPermanent() {
				t.Errorf("TestNewScope(%s): got kind %v permanent %t", test.name, d.GetKind(), d.GetPermanent())
			}
		}
		// NewScope documents that it keeps a done context's error, the failure of its creation and any failure to close
		// the parent; this protects those reports, not a classification.
		for _, cause := range test.wantCauses {
			if !errors.Is(err, cause) {
				t.Errorf("TestNewScope(%s): got err == %v, want it to report %v", test.name, err, cause)
			}
		}
		if !slices.Equal(fp.calls, test.wantParent) {
			t.Errorf("TestNewScope(%s): got parent calls %v, want %v", test.name, fp.calls, test.wantParent)
		}
		if slices.Contains(fp.calls, "mkdir") && fp.perm != 0o700 {
			t.Errorf("TestNewScope(%s): got directory permission %v, want 0700", test.name, fp.perm)
		}
		if err != nil {
			if got, err := others(dir); err != nil || len(got) != 0 {
				t.Errorf("TestNewScope(%s): got entries %v (%v) in the parent, want none", test.name, got, err)
			}
			if s != (Scope{}) {
				t.Errorf("TestNewScope(%s): got a nonzero Scope with an error", test.name)
			}
			if err := unreserved(t.Context(), l, capacity); err != nil {
				t.Errorf("TestNewScope(%s): %v", test.name, err)
			}
			continue
		}
		scopeDir := filepath.Join(dir, s.s.name)
		if got, err := others(dir); err != nil || !slices.Equal(got, []string{s.s.name}) {
			t.Errorf("TestNewScope(%s): got entries %v (%v) in the parent, want only the scope's directory", test.name, got, err)
		}
		if info, err := os.Lstat(scopeDir); err != nil {
			t.Errorf("TestNewScope(%s): %v", test.name, err)
		} else if mode := info.Mode(); !mode.IsDir() || mode.Perm()&^0o700 != 0 {
			t.Errorf("TestNewScope(%s): got scope directory mode %v, want a private directory", test.name, mode)
		}
		if got, err := contents(scopeDir); err != nil || len(got) != 0 {
			t.Errorf("TestNewScope(%s): got files %v (%v) in the scope's directory, want none", test.name, got, err)
		}
		if err := unreserved(t.Context(), l, capacity); err != nil {
			t.Errorf("TestNewScope(%s): %v", test.name, err)
		}
		fp.calls = nil
		if err := s.Close(t.Context()); err != nil {
			t.Errorf("TestNewScope(%s): Close: %v", test.name, err)
		}
		if want := []string{"remove", "close"}; !slices.Equal(fp.calls, want) {
			t.Errorf("TestNewScope(%s): got parent calls %v from Close, want %v", test.name, fp.calls, want)
		}
		if got, err := others(dir); err != nil || len(got) != 0 {
			t.Errorf("TestNewScope(%s): after Close got entries %v (%v) in the parent, want none", test.name, got, err)
		}
	}
}

// TestNewFile checks that NewFile creates a File with New's semantics in its scope's private directory, which it opens
// through the scope's parent rather than its path, and charges the File's ceiling to a Ledger that another scope
// shares. Copies share one count of registered Files: a full count is refused before any I/O, and only a successful
// Close of a File frees its slot. Reusing a released slot neither retries a neighbor's failed cleanup nor frees its
// slot. Closing an old File copy after replacement neither refunds the replacement nor reopens its slot.
// Invalid ceilings, a done context and a closed or zero Scope touch neither the Ledger
// nor the filesystem, a refused reservation creates nothing, and a failure to open the directory or create the file is
// undone, reported and holds no slot. Afterward the scope's Close cleans up every File and its directory, including
// one created after an ancestor of its parent was renamed and replaced. It leaves both another scope's File and a
// same-name directory and file under the replacement path alone.
func TestNewFile(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name       string
		limit      int
		prior      []int64
		closed     int
		refused    bool
		held       int64
		moved      bool
		shut       bool
		zero       bool
		canceled   bool
		openErr    error
		createErr  error
		bytes      int64
		wantParent []string
		wantDir    []string
		wantCauses []error
		wantErr    bool
	}{
		{name: "Success: readable file", limit: 1, bytes: ceiling, wantParent: []string{"openDir"}, wantDir: []string{"create"}},
		{
			name:       "Success: beside the open files of copies",
			limit:      3,
			prior:      []int64{256, 256},
			bytes:      ceiling,
			wantParent: []string{"openDir"},
			wantDir:    []string{"create"},
		},
		{
			name:       "Success: slot reused after a successful Close",
			limit:      1,
			prior:      []int64{256},
			closed:     1,
			bytes:      ceiling,
			wantParent: []string{"openDir"},
			wantDir:    []string{"create"},
		},
		{
			name:       "Success: reuse only the closed slot beside a refused removal",
			limit:      2,
			prior:      []int64{256, 512},
			closed:     1,
			refused:    true,
			bytes:      ceiling,
			wantParent: []string{"openDir"},
			wantDir:    []string{"create"},
		},
		{
			name:       "Success: beside another scope's file",
			limit:      1,
			held:       ceiling,
			bytes:      ceiling,
			wantParent: []string{"openDir"},
			wantDir:    []string{"create"},
		},
		{
			name:       "Success: ancestor renamed and replaced",
			limit:      1,
			moved:      true,
			bytes:      ceiling,
			wantParent: []string{"openDir"},
			wantDir:    []string{"create"},
		},
		{name: "Error: count full", limit: 2, prior: []int64{256, 256}, bytes: ceiling, wantErr: true},
		{name: "Error: slot kept after a refused Close", limit: 1, prior: []int64{256}, refused: true, bytes: ceiling, wantErr: true},
		{name: "Error: zero bytes", limit: 1, wantErr: true},
		{name: "Error: negative bytes", limit: 1, bytes: -1, wantErr: true},
		{name: "Error: larger than another scope left free", limit: 1, held: capacity - 512, bytes: ceiling, wantErr: true},
		{
			name:       "Error: canceled context",
			limit:      1,
			canceled:   true,
			bytes:      ceiling,
			wantCauses: []error{context.Canceled},
			wantErr:    true,
		},
		{
			name:       "Error: directory open failure",
			limit:      1,
			openErr:    eio,
			bytes:      ceiling,
			wantParent: []string{"openDir"},
			wantCauses: []error{eio},
			wantErr:    true,
		},
		{
			name:       "Error: file creation failure",
			limit:      1,
			createErr:  eio,
			bytes:      ceiling,
			wantParent: []string{"openDir"},
			wantDir:    []string{"create", "close"},
			wantCauses: []error{eio},
			wantErr:    true,
		},
		{name: "Error: closed Scope", limit: 1, shut: true, bytes: ceiling, wantErr: true},
		{name: "Error: zero Scope", limit: 1, zero: true, bytes: ceiling, wantErr: true},
	}
	for _, test := range tests {
		base, dir := fixture(t)
		l := ledger(t)
		s, fp := mustScope(t, dir, l, test.limit, nil)
		var files []File
		for _, b := range test.prior {
			other := s
			f, err := other.NewFile(t.Context(), b)
			own(t, f)
			if err != nil {
				t.Fatalf("TestNewFile(%s): NewFile(%d) before the probe: %v", test.name, b, err)
			}
			files = append(files, f)
		}
		for _, f := range files[:test.closed] {
			if err := f.Close(t.Context()); err != nil {
				t.Fatalf("TestNewFile(%s): closing a File before the probe: %v", test.name, err)
			}
		}
		var pending *fakeRoot
		if test.refused {
			_, pending = install(files[test.closed])
			pending.removeFails = 1
			if err := files[test.closed].Close(t.Context()); err == nil {
				t.Fatalf("TestNewFile(%s): Close succeeded despite a refused removal", test.name)
			}
		}
		var held File
		if test.held > 0 {
			_, odir := fixture(t)
			o, _ := mustScope(t, odir, l, 1, nil)
			var err error
			held, err = o.NewFile(t.Context(), test.held)
			own(t, held)
			if err != nil {
				t.Fatalf("TestNewFile(%s): another scope's NewFile(%d): %v", test.name, test.held, err)
			}
		}
		parent := dir
		decoy := filepath.Join(dir, s.s.name)
		if test.moved {
			if err := os.Rename(filepath.Join(base, "a"), filepath.Join(base, "b")); err != nil {
				t.Fatalf("TestNewFile(%s): %v", test.name, err)
			}
			populate(t, dir)
			if err := os.Mkdir(decoy, 0o700); err != nil {
				t.Fatal(test.name, err)
			}
			parent = filepath.Join(base, "b", "dir")
		}
		if test.shut {
			if err := s.Close(t.Context()); err != nil {
				t.Fatalf("TestNewFile(%s): closing the Scope before the probe: %v", test.name, err)
			}
		}
		fp.calls, fp.dirs, fp.openErr, fp.createErr = nil, nil, test.openErr, test.createErr
		ctx := t.Context()
		if test.canceled {
			ctx = ended(ctx, false)
		}
		target := s
		if test.zero {
			target = Scope{}
		}

		f, err := target.NewFile(ctx, test.bytes)
		own(t, f)
		if (err != nil) != test.wantErr {
			t.Errorf("TestNewFile(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		}
		// NewFile documents that it keeps a done context's error and reports the failure that it undoes; this protects
		// those reports, not a classification.
		for _, cause := range test.wantCauses {
			if !errors.Is(err, cause) {
				t.Errorf("TestNewFile(%s): got err == %v, want it to report %v", test.name, err, cause)
			}
		}
		if err != nil && f != (File{}) {
			t.Errorf("TestNewFile(%s): got a nonzero File with an error", test.name)
		}
		if !slices.Equal(fp.calls, test.wantParent) {
			t.Errorf("TestNewFile(%s): got parent calls %v, want %v", test.name, fp.calls, test.wantParent)
		}
		var dirCalls []string
		if len(fp.dirs) > 0 {
			dirCalls = fp.dirs[0].calls
		}
		if !slices.Equal(dirCalls, test.wantDir) {
			t.Errorf("TestNewFile(%s): got directory calls %v, want %v", test.name, dirCalls, test.wantDir)
		}
		charge := test.held
		for _, b := range test.prior[test.closed:] {
			charge += b
		}
		if err == nil {
			charge += test.bytes
			for _, stale := range files[:test.closed] {
				if err := stale.Close(ctx); err != nil {
					t.Fatalf("%s: closing a previously released file after slot reuse: %v", test.name, err)
				}
			}
		}
		if err := unreserved(t.Context(), l, capacity-charge); err != nil {
			t.Errorf("TestNewFile(%s): %v", test.name, err)
		}
		if err == nil && test.closed > 0 && len(files)-test.closed+1 == test.limit {
			extra, cause := target.NewFile(ctx, 1)
			own(t, extra)
			e, ok := errors.AsType[errors.Error](cause)
			if !ok || e.Type != errors.TypeResourceExhausted || extra != (File{}) || !slices.Equal(fp.calls, test.wantParent) {
				t.Fatalf("%s: expected slot exhaustion before any open after closing the stale copy: %v", test.name, cause)
			}
		}
		if pending != nil {
			if !slices.Equal(pending.calls, []string{"remove"}) {
				t.Fatalf("%s: NewFile retried the pending cleanup: %v", test.name, pending.calls)
			}
		}
		scopeDir := filepath.Join(parent, s.s.name)
		if !test.shut {
			want := len(test.prior) - test.closed
			if err == nil {
				want++
			}
			if got, err := contents(scopeDir); err != nil || len(got) != want {
				t.Errorf("TestNewFile(%s): got %d files (%v) in the scope's directory, want %d", test.name, len(got), err, want)
			}
		}
		if test.moved {
			if got, err := contents(decoy); err != nil || len(got) != 0 || f == (File{}) {
				t.Fatalf("%s: creation must succeed without using the replacement directory: %v, %v", test.name, got, err)
			}
			if err := os.WriteFile(filepath.Join(decoy, f.s.name), []byte(sentinelData), 0o600); err != nil {
				t.Fatal(test.name, err)
			}
		}
		if err == nil {
			other := f
			if n, err := other.Write(t.Context(), data(512, 'n')); n != 512 || err != nil {
				t.Errorf("TestNewFile(%s): writing 512 bytes wrote %d: %v", test.name, n, err)
			}
			got := make([]byte, 513)
			if n, err := f.ReadAt(t.Context(), got, 0); n != 512 || err != io.EOF || !bytes.Equal(got[:n], data(512, 'n')) {
				t.Errorf("TestNewFile(%s): reading back got %d bytes %q: %v", test.name, n, got[:n], err)
			}
			if err := appendable(t.Context(), f, int(test.bytes)-512); err != nil {
				t.Errorf("TestNewFile(%s): %v", test.name, err)
			}
			want := string(data(512, 'n')) + string(data(int(test.bytes)-512, 'r'))
			if got, err := contents(scopeDir); err != nil || got[f.s.name] != want {
				t.Errorf("TestNewFile(%s): got native content %q (%v), want the File's writes", test.name, got[f.s.name], err)
			}
			if info, err := os.Lstat(filepath.Join(scopeDir, f.s.name)); err != nil {
				t.Errorf("TestNewFile(%s): %v", test.name, err)
			} else if mode := info.Mode(); !mode.IsRegular() || mode.Perm()&^0o600 != 0 {
				t.Errorf("TestNewFile(%s): got staging file mode %v, want a private regular file", test.name, mode)
			}
		}

		if err := s.Close(t.Context()); err != nil {
			t.Errorf("TestNewFile(%s): Close: %v", test.name, err)
		}
		for i, sf := range append(files, f) {
			if sf == (File{}) {
				continue
			}
			if n, err := sf.Write(t.Context(), []byte{'x'}); n != 0 || err == nil {
				t.Errorf("TestNewFile(%s): Write through File %d after the scope's Close wrote %d: %v", test.name, i, n, err)
			}
		}
		if got, err := others(parent); err != nil || len(got) != 0 {
			t.Errorf("TestNewFile(%s): after Close got entries %v (%v) in %s, want none", test.name, got, err, parent)
		}
		if test.moved {
			if got, err := others(dir); err != nil || !slices.Equal(got, []string{s.s.name}) {
				t.Errorf("%s: replacement parent changed: %v, %v", test.name, got, err)
			}
			if got, err := contents(decoy); err != nil || !maps.Equal(got, map[string]string{f.s.name: sentinelData}) {
				t.Errorf("%s: replacement file changed: %v, %v", test.name, got, err)
			}
		}
		if held != (File{}) {
			if n, err := held.Write(t.Context(), []byte{'h'}); n != 1 || err != nil {
				t.Errorf("TestNewFile(%s): another scope's File wrote %d after this scope's Close: %v", test.name, n, err)
			}
		}
		if err := unreserved(t.Context(), l, capacity-test.held); err != nil {
			t.Errorf("TestNewFile(%s): after Close: %v", test.name, err)
		}
	}
}

// TestCloseScope checks that Close, through any copy, closes every File of its scope in creation order, attempting each
// even after one fails, and that each File whose Close succeeds is credited back whatever happens to the rest. A log
// that the Files' descriptors share records the order in which their closes are reached, so that it tells creation
// order from any other, also when the first File fails and the next is still closed. Only once every File has closed
// does Close remove the scope's directory, without recursion, so an entry that the scope did not create is kept and
// refused until its owner removes it, and then close the parent once. A later Close retries a refused removal, of a
// File or of the directory, while a failed close is reported again by the table's repeated Close; ownScope's cleanup
// does not require it. After Close starts, NewFile through a copy and Write through every File fail. Once every
// observation is made, one more Close, with no refusal left to inject, must finish the cleanup that a refusal left.
// A parent close failure after a successful file removal retry supersedes the earlier refusal on subsequent closes.
func TestCloseScope(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name        string
		files       int
		closes      int
		zero        bool
		canceled    bool
		gone        bool
		intruder    bool
		fileErr     error
		fileFails   int
		removeFails int
		removeExtra error
		parentErr   error
		terminal    error
		wantErr     bool
		wantLastErr bool
		lastCause   error
		wantCauses  []error
		wantParent  []string
		wantOrder   []int
		wantKept    int
		wantFree    int64
		wantDir     bool
		wantRetry   bool
	}{
		{
			name:       "Success: two files",
			files:      2,
			closes:     1,
			wantParent: []string{"remove", "close"},
			wantOrder:  []int{0, 1},
			wantFree:   capacity,
		},
		{
			name:       "Success: repeated through copies",
			files:      2,
			closes:     3,
			wantParent: []string{"remove", "close"},
			wantOrder:  []int{0, 1},
			wantFree:   capacity,
		},
		{
			name:       "Success: canceled context",
			files:      2,
			closes:     1,
			canceled:   true,
			wantParent: []string{"remove", "close"},
			wantOrder:  []int{0, 1},
			wantFree:   capacity,
		},
		{name: "Success: no files", closes: 1, wantParent: []string{"remove", "close"}, wantFree: capacity},
		{name: "Success: directory already gone", closes: 1, gone: true, wantParent: []string{"remove", "close"}, wantFree: capacity},
		{
			name: "Error: compound removal failure retains directory for retry", closes: 1, removeFails: 1, removeExtra: fs.ErrNotExist,
			wantErr: true, wantLastErr: true, wantCauses: []error{busy, fs.ErrNotExist}, wantDir: true,
			wantParent: []string{"remove"}, wantFree: capacity, wantRetry: true,
		},
		{
			name:       "Error: file removal refused, then retried",
			files:      2,
			closes:     2,
			fileFails:  1,
			wantErr:    true,
			wantCauses: []error{busy},
			wantParent: []string{"remove", "close"},
			wantOrder:  []int{0, 1},
			wantFree:   capacity,
		},
		{
			name:        "Error: file removal retry succeeds before terminal parent close failure",
			files:       2,
			closes:      3,
			fileFails:   1,
			parentErr:   eio,
			terminal:    eio,
			wantErr:     true,
			wantLastErr: true,
			wantCauses:  []error{busy},
			lastCause:   eio,
			wantParent:  []string{"remove", "close"},
			wantOrder:   []int{0, 1},
			wantFree:    capacity,
		},
		{
			name:        "Error: file removal refused twice",
			files:       2,
			closes:      2,
			fileFails:   2,
			wantErr:     true,
			wantLastErr: true,
			wantCauses:  []error{busy},
			wantOrder:   []int{0, 1},
			wantKept:    1,
			wantFree:    capacity - 512,
			wantDir:     true,
			wantRetry:   true,
		},
		{
			name:        "Error: file close failure",
			files:       2,
			closes:      2,
			fileErr:     eio,
			terminal:    eio,
			wantErr:     true,
			wantLastErr: true,
			wantCauses:  []error{eio},
			wantOrder:   []int{0, 1},
			wantFree:    capacity - 512,
			wantDir:     true,
		},
		{
			name:        "Error: directory removal refused twice",
			files:       2,
			closes:      2,
			removeFails: 2,
			wantErr:     true,
			wantLastErr: true,
			wantCauses:  []error{busy},
			wantParent:  []string{"remove", "remove"},
			wantOrder:   []int{0, 1},
			wantFree:    capacity,
			wantDir:     true,
			wantRetry:   true,
		},
		{
			name:        "Error: unknown entry kept",
			files:       2,
			closes:      2,
			intruder:    true,
			wantErr:     true,
			wantLastErr: true,
			wantCauses:  []error{fs.ErrExist},
			wantParent:  []string{"remove", "remove"},
			wantOrder:   []int{0, 1},
			wantFree:    capacity,
			wantDir:     true,
			wantRetry:   true,
		},
		{
			name:        "Error: parent close failure",
			files:       2,
			closes:      2,
			parentErr:   eio,
			terminal:    eio,
			wantErr:     true,
			wantLastErr: true,
			wantCauses:  []error{eio},
			wantParent:  []string{"remove", "close"},
			wantOrder:   []int{0, 1},
			wantFree:    capacity,
		},
		{
			name:        "Error: zero Scope",
			files:       2,
			closes:      1,
			zero:        true,
			wantErr:     true,
			wantLastErr: true,
			wantKept:    2,
			wantFree:    capacity - 1024,
			wantDir:     true,
			wantRetry:   true,
		},
	}
	for _, test := range tests {
		_, dir := fixture(t)
		l := ledger(t)
		s, fp := mustScope(t, dir, l, 2, test.terminal)
		scopeDir := filepath.Join(dir, s.s.name)
		var files []File
		var order []int
		for i := range test.files {
			other := s
			f, err := other.NewFile(t.Context(), 512)
			own(t, f)
			if err != nil {
				t.Fatalf("TestCloseScope(%s): NewFile: %v", test.name, err)
			}
			if n, err := f.Write(t.Context(), data(100, byte(i))); n != 100 || err != nil {
				t.Fatalf("TestCloseScope(%s): writing 100 bytes wrote %d: %v", test.name, n, err)
			}
			f.s.mu.Lock()
			f.s.file = ordered{descriptor: f.s.file, index: i, log: &order}
			f.s.mu.Unlock()
			files = append(files, f)
		}
		var ff *fakeFile
		if test.files > 0 {
			var fr *fakeRoot
			ff, fr = install(files[0])
			ff.closeErr, fr.removeFails = test.fileErr, test.fileFails
		}
		if test.intruder {
			if err := os.WriteFile(filepath.Join(scopeDir, "intruder"), []byte(sentinelData), 0o600); err != nil {
				t.Fatalf("TestCloseScope(%s): %v", test.name, err)
			}
		}
		if test.gone {
			if err := os.Remove(scopeDir); err != nil {
				t.Fatalf("TestCloseScope(%s): %v", test.name, err)
			}
		}
		fp.calls, fp.removeFails, fp.closeErr = nil, test.removeFails, test.parentErr
		fp.removeExtra = test.removeExtra
		ctx := t.Context()
		if test.canceled {
			ctx = ended(ctx, false)
		}
		target := s
		if test.zero {
			target = Scope{}
		}

		var first, last error
		for i := range test.closes {
			other := target
			last = other.Close(ctx)
			if i == 0 {
				first = last
			} else if test.lastCause != nil && (!errors.Is(last, test.lastCause) || errors.Is(last, busy)) {
				t.Errorf("TestCloseScope(%s): Close %d: got %v, want %v without the resolved removal refusal",
					test.name, i+1, last, test.lastCause)
			}
		}
		if (first != nil) != test.wantErr {
			t.Errorf("TestCloseScope(%s): got first err == %v, wantErr == %t", test.name, first, test.wantErr)
		}
		if (last != nil) != test.wantLastErr {
			t.Errorf("TestCloseScope(%s): got last err == %v, wantLastErr == %t", test.name, last, test.wantLastErr)
		}
		// Close documents that it returns every independent failure; this protects that report, not a classification.
		for _, cause := range test.wantCauses {
			if !errors.Is(first, cause) {
				t.Errorf("TestCloseScope(%s): got first err == %v, want it to report %v", test.name, first, cause)
			}
		}
		if !test.zero {
			other := s
			f, err := other.NewFile(t.Context(), 1)
			own(t, f)
			if err == nil {
				t.Errorf("TestCloseScope(%s): NewFile after Close succeeded", test.name)
			}
			for i, f := range files {
				if n, err := f.Write(t.Context(), []byte{'x'}); n != 0 || err == nil {
					t.Errorf("TestCloseScope(%s): Write through File %d after Close wrote %d: %v", test.name, i, n, err)
				}
			}
		}
		if ff != nil {
			wantFile := []string{"close"}
			if test.zero {
				wantFile = nil
			}
			if !slices.Equal(ff.calls, wantFile) {
				t.Errorf("TestCloseScope(%s): got descriptor calls %v, want %v", test.name, ff.calls, wantFile)
			}
		}
		if !slices.Equal(order, test.wantOrder) {
			t.Errorf("TestCloseScope(%s): got descriptor closes of Files %v, want %v", test.name, order, test.wantOrder)
		}
		if !slices.Equal(fp.calls, test.wantParent) {
			t.Errorf("TestCloseScope(%s): got parent calls %v, want %v", test.name, fp.calls, test.wantParent)
		}
		want := map[string]string{}
		for i := range test.wantKept {
			want[files[i].s.name] = string(data(100, byte(i)))
		}
		if test.intruder {
			want["intruder"] = sentinelData
		}
		if test.wantDir {
			if got, err := others(dir); err != nil || !slices.Equal(got, []string{s.s.name}) {
				t.Errorf("TestCloseScope(%s): got entries %v (%v) in the parent, want only the scope's directory", test.name, got, err)
			}
			if got, err := contents(scopeDir); err != nil || !maps.Equal(got, want) {
				t.Errorf("TestCloseScope(%s): got %d entries (%v) in the scope's directory, want %d kept",
					test.name, len(got), err, len(want))
			}
		} else if got, err := others(dir); err != nil || len(got) != 0 {
			t.Errorf("TestCloseScope(%s): got entries %v (%v) in the parent, want none", test.name, got, err)
		}
		if err := unreserved(t.Context(), l, test.wantFree); err != nil {
			t.Errorf("TestCloseScope(%s): %v", test.name, err)
		}
		// A refused removal keeps a File or the directory, and the unknown entry's row also keeps an entry that the
		// scope did not create. Once that entry's owner, the test, has removed it and no refusal is left to inject,
		// one more Close must finish the scope's cleanup and credit every byte back.
		if test.wantRetry {
			if test.intruder {
				if err := os.Remove(filepath.Join(scopeDir, "intruder")); err != nil {
					t.Errorf("TestCloseScope(%s): %v", test.name, err)
				}
			}
			if err := s.Close(t.Context()); err != nil {
				t.Errorf("TestCloseScope(%s): final Close: %v", test.name, err)
			}
			if got, err := others(dir); err != nil || len(got) != 0 {
				t.Errorf("TestCloseScope(%s): after the final Close got entries %v (%v) in the parent, want none", test.name, got, err)
			}
			if err := unreserved(t.Context(), l, capacity); err != nil {
				t.Errorf("TestCloseScope(%s): after the final Close: %v", test.name, err)
			}
		}
	}
}

// TestCloseScopePartialRefund checks which names, removal failures and reservations survive each Close when the
// first and last files cannot be removed on the first attempt and only the last is refused on the second.
// A sibling scope takes all available bytes after each attempt and keeps its files through the original scope's retries.
func TestCloseScopePartialRefund(t *testing.T) {
	t.Parallel()
	ctx, l := t.Context(), ledger(t)
	_, dir := fixture(t)
	s, _ := mustScope(t, dir, l, 3, nil)
	sibling, _ := mustScope(t, dir, l, 3, nil)
	left, right := errors.New("first removal"), errors.New("last removal")
	var names [3]string
	for i, size := range [...]int64{256, 512, 1024} {
		f, err := s.NewFile(ctx, size)
		if err != nil {
			t.Fatal(err)
		}
		own(t, f)
		names[i] = f.s.name
		_, root := install(f)
		switch i {
		case 0:
			root.removeFails, root.removeExtra = 1, left
		case 2:
			root.removeFails, root.removeExtra = 2, right
		}
	}
	var borrowed int64
	var siblings []File
	for _, test := range []struct {
		name                string
		kept                []string
		held                int64
		wantLeft, wantRight bool
	}{
		{"Error: both outer files remain", []string{names[0], names[2]}, 1280, true, true},
		{"Error: only the last file remains", []string{names[2]}, 1024, false, true},
		{"Success: final file and scope are removed", nil, 0, false, false},
	} {
		err := s.Close(ctx)
		if (err != nil) != (len(test.kept) != 0) || errors.Is(err, left) != test.wantLeft || errors.Is(err, right) != test.wantRight {
			t.Fatalf("%s: unexpected removal result: %v", test.name, err)
		}
		free := capacity - test.held - borrowed
		if err := unreserved(ctx, l, free); err != nil {
			t.Fatal(test.name, err)
		}
		f, err := sibling.NewFile(ctx, free)
		if err != nil {
			t.Fatal(test.name, "allocating released capacity:", err)
		}
		payload := []byte{byte(len(siblings) + 1)}
		if n, err := f.Write(ctx, payload); n != len(payload) || err != nil {
			t.Fatalf("%s: sibling write: %d, %v", test.name, n, err)
		}
		borrowed += free
		siblings = append(siblings, f)
		if err := unreserved(ctx, l, 0); err != nil {
			t.Fatal(test.name, err)
		}
		entries, err := os.ReadDir(filepath.Join(dir, s.s.name))
		if len(test.kept) == 0 {
			if !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("%s: scope directory still present or unreadable: %v", test.name, err)
			}
			continue
		}
		slices.Sort(test.kept)
		if err != nil || len(entries) != len(test.kept) {
			t.Fatalf("%s: directory entries %v: %v", test.name, entries, err)
		}
		for i, entry := range entries {
			if entry.Name() != test.kept[i] {
				t.Fatalf("%s: found %q, want %q", test.name, entry.Name(), test.kept[i])
			}
		}
	}
	for i, f := range siblings {
		if got, err := f.Seal(ctx); err != nil || got != contentOf([]byte{byte(i + 1)}) {
			t.Fatalf("sibling file %d after original scope cleanup: %+v, %v", i, got, err)
		}
	}
	if err := sibling.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err := unreserved(ctx, l, capacity); err != nil {
		t.Fatal(err)
	}
}

// TestCloseScopeConcurrent checks a scope's Close and NewFile through copies of the Scope, and operations through
// copies of one of its Files, while the first operation is held inside that File's own I/O. While it is held, the
// file is still present and its whole ceiling still charged, and another scope that shares the Ledger completes its
// whole lifecycle, so that scope never waits for this one. Afterward every operation but a NewFile succeeds, each
// NewFile either created a File that the scope's Close cleaned up or was refused, the held File's descriptor is closed
// and its name removed once, both directories are gone and every byte is credited back. It does not show that the
// later operations reached the File's or the scope's lock before the first was released, only that their outcomes are
// those of running after it.
func TestCloseScopeConcurrent(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		ops      []string
		wantFile []string
	}{
		{
			name:     "Success: scope close behind a held write",
			ops:      []string{"write", "scope", "create", "create", "other"},
			wantFile: []string{"write", "close"},
		},
		{
			name:     "Success: scope close behind a held file close",
			ops:      []string{"close", "scope", "close", "create", "other"},
			wantFile: []string{"close"},
		},
	}
	for _, test := range tests {
		_, dir := fixture(t)
		_, odir := fixture(t)
		l := ledger(t)
		s, fp := mustScope(t, dir, l, 3, nil)
		f, err := s.NewFile(t.Context(), ceiling)
		own(t, f)
		if err != nil {
			t.Fatalf("TestCloseScopeConcurrent(%s): NewFile: %v", test.name, err)
		}
		ff, fr := install(f)
		fp.calls = nil
		scopeDir := filepath.Join(dir, s.s.name)
		entered, proceed, finished := make(chan struct{}, 1), make(chan struct{}), make(chan struct{}, 1)
		ff.gate, ff.entered, ff.proceed = test.ops[0], entered, proceed
		errs := make([]error, len(test.ops))
		files := make([]File, len(test.ops))
		scopes := make([]Scope, len(test.ops))

		// From the first launch until proceed is closed and Wait returns, nothing may stop the test: a held operation
		// would never finish.
		g := context.Pool(t.Context()).Default().Group()
		for i, op := range test.ops {
			other, file := s, f
			g.Go(t.Context(), func(ctx context.Context) error {
				switch op {
				case "scope":
					errs[i] = other.Close(ctx)
				case "create":
					files[i], errs[i] = other.NewFile(ctx, 256)
				case "other":
					scopes[i], errs[i] = lifecycle(ctx, odir, l)
					finished <- struct{}{}
				default:
					errs[i] = run(ctx, file, op)
				}
				return nil
			})
			if i > 0 {
				continue
			}
			wait, cancel := context.WithTimeout(t.Context(), time.Minute)
			_, r := chans.Get(wait, entered)
			cancel()
			if !r.OK() {
				t.Errorf("TestCloseScopeConcurrent(%s): the %s never reached the descriptor: %v", test.name, op, r)
				continue
			}
			if err := unreserved(t.Context(), l, capacity-ceiling); err != nil {
				t.Errorf("TestCloseScopeConcurrent(%s): during the held %s: %v", test.name, op, err)
			}
			if got, err := contents(scopeDir); err != nil || len(got) != 1 {
				t.Errorf("TestCloseScopeConcurrent(%s): during the held %s got %d files (%v), want 1", test.name, op, len(got), err)
			}
		}
		wait, cancel := context.WithTimeout(t.Context(), time.Minute)
		if _, r := chans.Get(wait, finished); !r.OK() {
			t.Errorf("TestCloseScopeConcurrent(%s): another scope's lifecycle did not finish during the held %s: %v",
				test.name, test.ops[0], r)
		}
		cancel()
		close(proceed)
		if err := g.Wait(t.Context()); err != nil {
			t.Errorf("TestCloseScopeConcurrent(%s): %v", test.name, err)
		}
		for i := range test.ops {
			own(t, files[i])
			ownScope(t, scopes[i], nil)
		}

		created := 0
		for i, op := range test.ops {
			switch {
			case op != "create":
				if errs[i] != nil {
					t.Errorf("TestCloseScopeConcurrent(%s): %s %d: %v", test.name, op, i, errs[i])
				}
			case errs[i] != nil:
				if files[i] != (File{}) {
					t.Errorf("TestCloseScopeConcurrent(%s): create %d got a nonzero File with an error", test.name, i)
				}
			default:
				created++
				if n, err := files[i].Write(t.Context(), []byte{'x'}); n != 0 || err == nil {
					t.Errorf("TestCloseScopeConcurrent(%s): Write through create %d's File after Close wrote %d: %v", test.name, i, n, err)
				}
			}
		}
		if want := append(slices.Repeat([]string{"openDir"}, created), "remove", "close"); !slices.Equal(fp.calls, want) {
			t.Errorf("TestCloseScopeConcurrent(%s): got parent calls %v, want %v", test.name, fp.calls, want)
		}
		if !slices.Equal(ff.calls, test.wantFile) {
			t.Errorf("TestCloseScopeConcurrent(%s): got descriptor calls %v, want %v", test.name, ff.calls, test.wantFile)
		}
		if want := []string{"remove", "close"}; !slices.Equal(fr.calls, want) {
			t.Errorf("TestCloseScopeConcurrent(%s): got directory calls %v, want %v", test.name, fr.calls, want)
		}
		for _, d := range []string{dir, odir} {
			if got, err := others(d); err != nil || len(got) != 0 {
				t.Errorf("TestCloseScopeConcurrent(%s): got entries %v (%v) in %s, want none", test.name, got, err, d)
			}
		}
		if err := unreserved(t.Context(), l, capacity); err != nil {
			t.Errorf("TestCloseScopeConcurrent(%s): %v", test.name, err)
		}
	}
}
