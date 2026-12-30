package cache

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/disk"
	"github.com/element-of-surprise/iceflow/service/internal/staging"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/chans"
	"github.com/gostdlib/base/values/sizes"
)

const (
	// capacity is the count of reservable bytes of every test's Ledger.
	capacity = 3 * sizes.KiB
	// ceiling is the logical-byte ceiling of every staging File that staged creates, which stays wholly reserved
	// whatever the verified size of the object that the File holds.
	ceiling = sizes.KiB
	// sentinel is the name of the unrelated file that every test directory holds beside its staging file.
	sentinel = "sentinel"
	// sentinelData is the content of the sentinel file, which no entry may change or remove.
	sentinelData = "not a staging file"
	// location is the location of every test object. It is deliberately not in clean form, so that a test shows that
	// an entry keeps it exactly as given.
	location = "az://account/container/data/./part-0.parquet"
)

var (
	// eio is the cause of the read failure that a faultBacking injects.
	eio = errors.New("injected read failure")
	// busy is the cause of every cleanup that a faultBacking refuses.
	busy = errors.New("injected cleanup refusal")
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

// scratch returns a fresh private temporary directory that holds only the sentinel file, failing the test if it
// cannot write the sentinel.
func scratch(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, sentinel), []byte(sentinelData), 0o600); err != nil {
		t.Fatalf("writing the sentinel in %s: %v", dir, err)
	}
	return dir
}

// staged returns a staging File with a ceiling of ceiling bytes in dir, charged to l, that holds content, failing the
// test if it cannot. It registers a cleanup that closes the File through the returned copy after the test's own
// checks and reports that Close's failure, so that a test that stops early leaves no File open; a File that an entry
// or the test has already cleaned up returns nil there and is left as it is. Registered after scratch, the cleanup
// runs before the temporary directory is removed, and Close ignores the cancellation of t.Context() by then.
func staged(t *testing.T, dir string, l disk.Ledger, content []byte) staging.File {
	t.Helper()
	f, err := staging.New(t.Context(), staging.Args{Directory: dir, Ledger: l, Bytes: ceiling})
	if err != nil {
		t.Fatalf("staging.New(%s): %v", dir, err)
	}
	t.Cleanup(func() {
		if err := f.Close(t.Context()); err != nil {
			t.Errorf("closing a staging File that the test left open: %v", err)
		}
	})
	if n, err := f.Write(t.Context(), content); n != len(content) || err != nil {
		t.Fatalf("writing %d bytes to a staging File wrote %d: %v", len(content), n, err)
	}
	return f
}

// mustEntry returns an entry of at most handles open handles over a fresh staging File in dir, charged to l, that
// holds content, failing the test if staged or newEntry fails.
func mustEntry(t *testing.T, dir string, l disk.Ledger, content []byte, handles int) *entry {
	t.Helper()
	f := staged(t, dir, l, content)
	e, err := newEntry(t.Context(), entryArgs{File: f, Object: refTo(content), Handles: handles, Buffer: make([]byte, fetchChunk)})
	if err != nil {
		t.Fatalf("newEntry: %v", err)
	}
	return e
}

// stages returns the content of every file in dir but the sentinel, in name order. It fails if dir cannot be read or
// its sentinel is missing or changed.
func stages(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var got []string
	found := false
	for _, e := range entries {
		b, err := os.ReadFile(filepath.Join(dir, e.Name()))
		switch {
		case err != nil:
			return nil, err
		case e.Name() != sentinel:
			got = append(got, string(b))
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

// unreserved returns nil if exactly free bytes of l are unreserved: a grant of free bytes succeeds when free is
// positive, and one more byte is then refused. It releases every grant that it makes, so a test may keep using l
// afterward.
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

// data returns n bytes that cycle through the lowercase letters, starting seed letters after 'a'.
func data(n int, seed byte) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = 'a' + (seed+byte(i))%26
	}
	return b
}

// refTo returns the reference to an object at location that holds exactly content.
func refTo(content []byte) model.ObjectRef {
	return model.ObjectRef{Location: location, Digest: sha256.Sum256(content), Size: int64(len(content))}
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

// readable returns nil if one ReadAt through h's Reader of one byte more than want, from offset 0, reads exactly want
// and reports exactly io.EOF, and otherwise an error that describes the read.
func readable(h Handle, want []byte) error {
	p := make([]byte, len(want)+1)
	n, err := h.Reader().ReadAt(p, 0)
	if n != len(want) || err != io.EOF {
		return fmt.Errorf("a read of %d bytes read %d: %v, want %d and exactly io.EOF", len(p), n, err, len(want))
	}
	if !bytes.Equal(p[:n], want) {
		return fmt.Errorf("read %q, want %q", p[:n], want)
	}
	return nil
}

// lifecycle runs one whole other entry in dir, charged to l: a staging File of 256 bytes, an entry of one handle over
// it, a read through that handle, eviction and the handle's Close, which cleans the File up. A failed step does not
// skip the cleanup that remains. It returns every failure, joined.
func lifecycle(ctx context.Context, dir string, l disk.Ledger) error {
	content := data(256, 'o')
	f, err := staging.New(ctx, staging.Args{Directory: dir, Ledger: l, Bytes: ceiling})
	if err != nil {
		return err
	}
	if n, err := f.Write(ctx, content); n != len(content) || err != nil {
		return errors.Join(fmt.Errorf("writing %d bytes wrote %d: %v", len(content), n, err), f.Close(ctx))
	}
	e, err := newEntry(ctx, entryArgs{File: f, Object: refTo(content), Handles: 1, Buffer: make([]byte, fetchChunk)})
	if err != nil {
		return errors.Join(err, f.Close(ctx))
	}
	h, err := e.acquire(ctx)
	if err != nil {
		return errors.Join(err, e.evict(ctx))
	}
	return errors.Join(readable(h, content), e.evict(ctx), h.Close())
}

// faultBacking wraps an entry's real backing to inject a read failure, refuse cleanups, count the cleanups that reach
// it and hold one call at a gate. A test installs it before any concurrent use of the entry and reads or sets its
// fields only while no operation of the entry runs. Every call reaches it with a handle's lock or the entry's lock
// held, so its calls run one at a time while at most one handle of the entry is in use.
type faultBacking struct {
	// backing is the real backing that every call that the faultBacking neither fails nor refuses passes through to.
	backing
	// readErr, unless nil, is returned by every read instead of reading.
	readErr error
	// refusals is the count of cleanups still to refuse.
	refusals int
	// attempts counts the cleanups that reached the faultBacking.
	attempts int
	// closes counts the cleanups that passed through to the real backing.
	closes int
	// gate, unless empty, names the next call to hold, "read" or "close". That call clears it, sends on entered and
	// waits until proceed is closed.
	gate string
	// entered receives one value when the gated call is held. It must be buffered, so that the send never blocks.
	entered chan<- struct{}
	// proceed is closed to release the gated call.
	proceed <-chan struct{}
}

// install wraps e's backing in a fresh faultBacking and returns it. It must run before any concurrent use of e.
func install(e *entry) *faultBacking {
	fb := &faultBacking{backing: e.backing}
	e.backing = fb
	return fb
}

// pause holds the call named op if it is the gated call, until proceed is closed.
func (fb *faultBacking) pause(op string) {
	if fb.gate != op {
		return
	}
	fb.gate = ""
	fb.entered <- struct{}{}
	<-fb.proceed
}

// ReadAt holds the read if it is gated. Then it returns readErr, unless nil, without reading, and otherwise reads
// through the real backing.
func (fb *faultBacking) ReadAt(ctx context.Context, p []byte, off int64) (int, error) {
	fb.pause("read")
	if fb.readErr != nil {
		return 0, fb.readErr
	}
	return fb.backing.ReadAt(ctx, p, off)
}

// Close counts the cleanup and holds it if it is gated. Then, while refusals remain, it refuses the cleanup with a
// retryable storage TemporaryUnavailable error caused by busy, closing nothing; otherwise it counts the cleanup and
// passes it through to the real backing.
func (fb *faultBacking) Close(ctx context.Context) error {
	fb.attempts++
	fb.pause("close")
	if fb.refusals > 0 {
		fb.refusals--
		return errors.E(ctx, errors.CatStorage, errors.TypeTemporaryUnavailable, busy, errors.WithLogLevel(errors.LevelWarn))
	}
	fb.closes++
	return fb.backing.Close(ctx)
}

// TestNewEntry checks that newEntry seals a real staging File, reading it only into the caller's seal buffer, and, when
// the sealed bytes have the object's size and digest, returns an entry with the object's complete key and verified size
// that keeps the File's whole ceiling reserved, after which a Write through the caller's earlier copy is refused, and
// the entry's eviction removes only its file and credits the charge back. Invalid arguments, an empty seal buffer
// among them, are refused before the seal, a closed File and a done context are refused as the seal classified them,
// and a size or digest that differs is refused after the seal; every error returns no entry and leaves the File's
// cleanup with the caller, which then removes only its file.
func TestNewEntry(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// content is the content of the staging File and of the expected object.
		content []byte
		// buffer, unless zero, is the length of the seal buffer, which is otherwise fetchChunk bytes.
		buffer int
		// change, unless nil, changes one argument of newEntry.
		change func(a *entryArgs)
		// closed closes the File before newEntry.
		closed bool
		// done passes a context that has ended: past its deadline if expired, and otherwise canceled.
		done    bool
		expired bool
		wantErr bool
		// wantKind and wantPermanent are the error's kind and permanence.
		wantKind      pb.ErrorKind
		wantPermanent bool
		// wantRefused reports that a later Write through the caller's copy of the File is refused, as a sealed or
		// closed File refuses it.
		wantRefused bool
	}{
		{
			name:        "Success: an empty object",
			content:     data(0, 'e'),
			wantRefused: true,
		},
		{
			name:        "Success: a nonempty object",
			content:     data(300, 'n'),
			wantRefused: true,
		},
		{
			// The seal reads 300 bytes in reads of at most seven into this buffer and allocates none of its own.
			name:        "Success: a seal buffer of seven bytes",
			content:     data(300, 'n'),
			buffer:      7,
			wantRefused: true,
		},
		{
			name:        "Success: a seal buffer of one byte",
			content:     data(300, 'n'),
			buffer:      1,
			wantRefused: true,
		},
		{
			// An empty buffer is refused before the seal, so the caller's copy of the File still appends.
			name:          "Error: an empty seal buffer",
			content:       data(300, 'n'),
			change:        func(a *entryArgs) { a.Buffer = a.Buffer[:0] },
			wantErr:       true,
			wantKind:      pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT,
			wantPermanent: true,
		},
		{
			name:          "Error: a nil seal buffer",
			content:       data(300, 'n'),
			change:        func(a *entryArgs) { a.Buffer = nil },
			wantErr:       true,
			wantKind:      pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT,
			wantPermanent: true,
		},
		{
			name:          "Error: the zero File",
			content:       data(300, 'n'),
			change:        func(a *entryArgs) { a.File = staging.File{} },
			wantErr:       true,
			wantKind:      pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT,
			wantPermanent: true,
		},
		{
			name:          "Error: an empty location",
			content:       data(300, 'n'),
			change:        func(a *entryArgs) { a.Object.Location = "" },
			wantErr:       true,
			wantKind:      pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT,
			wantPermanent: true,
		},
		{
			name:          "Error: a negative size",
			content:       data(300, 'n'),
			change:        func(a *entryArgs) { a.Object.Size = -1 },
			wantErr:       true,
			wantKind:      pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT,
			wantPermanent: true,
		},
		{
			name:          "Error: a handle bound of zero",
			content:       data(300, 'n'),
			change:        func(a *entryArgs) { a.Handles = 0 },
			wantErr:       true,
			wantKind:      pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT,
			wantPermanent: true,
		},
		{
			name:          "Error: a size one byte more than the file's",
			content:       data(300, 'n'),
			change:        func(a *entryArgs) { a.Object.Size++ },
			wantErr:       true,
			wantKind:      pb.ErrorKind_ERROR_KIND_OBJECT_UNAVAILABLE,
			wantPermanent: true,
			wantRefused:   true,
		},
		{
			// The all-zero digest is compared as a digest, not refused as a missing one.
			name:          "Error: the all-zero digest of a nonempty file",
			content:       data(300, 'n'),
			change:        func(a *entryArgs) { a.Object.Digest = model.Digest{} },
			wantErr:       true,
			wantKind:      pb.ErrorKind_ERROR_KIND_OBJECT_UNAVAILABLE,
			wantPermanent: true,
			wantRefused:   true,
		},
		{
			name:          "Error: a closed File",
			content:       data(300, 'n'),
			closed:        true,
			wantErr:       true,
			wantKind:      pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT,
			wantPermanent: true,
			wantRefused:   true,
		},
		{
			name:     "Error: a canceled context",
			content:  data(300, 'n'),
			done:     true,
			wantErr:  true,
			wantKind: pb.ErrorKind_ERROR_KIND_CANCELED,
		},
		{
			name:     "Error: an expired context",
			content:  data(300, 'n'),
			done:     true,
			expired:  true,
			wantErr:  true,
			wantKind: pb.ErrorKind_ERROR_KIND_DEADLINE_EXCEEDED,
		},
	}
	for _, test := range tests {
		dir := scratch(t)
		l := ledger(t)
		f := staged(t, dir, l, test.content)
		if test.closed {
			if err := f.Close(t.Context()); err != nil {
				t.Fatalf("TestNewEntry(%s): closing the File first: %v", test.name, err)
			}
		}
		buf := make([]byte, fetchChunk)
		if test.buffer != 0 {
			buf = make([]byte, test.buffer)
		}
		a := entryArgs{File: f, Object: refTo(test.content), Handles: 1, Buffer: buf}
		if test.change != nil {
			test.change(&a)
		}
		ctx := t.Context()
		if test.done {
			ctx = ended(ctx, test.expired)
		}

		e, err := newEntry(ctx, a)
		if (err != nil) != test.wantErr || (e == nil) != test.wantErr {
			t.Errorf("TestNewEntry(%s): got an entry == %t, err == %v, wantErr == %t", test.name, e != nil, err, test.wantErr)
		}
		// errors.ToStatus chooses the gRPC code by this kind, so that differing bytes cross as DataLoss rather than as
		// a request error, and a retry loop stops on a permanent error, which a done context's is not.
		kind, permanent := errors.Details(err).GetKind(), errors.Is(err, errors.ErrPermanent)
		if kind != test.wantKind || permanent != test.wantPermanent {
			t.Errorf("TestNewEntry(%s): got kind %v permanent %t, want %v permanent %t",
				test.name, kind, permanent, test.wantKind, test.wantPermanent)
		}

		// The caller's copy only observes the seal here: a sealed or closed File refuses a Write before the file with
		// a permanent InvalidArgument, so the refusal changes nothing that an entry owns, and an unsealed File, which
		// the caller still owns, appends as before.
		n, err := f.Write(t.Context(), []byte{'z'})
		kind, permanent = errors.Details(err).GetKind(), errors.Is(err, errors.ErrPermanent)
		switch {
		case test.wantRefused && (n != 0 || kind != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT || !permanent):
			t.Errorf("TestNewEntry(%s): a later Write through the caller's copy wrote %d: %v, want permanent InvalidArgument",
				test.name, n, err)
		case !test.wantRefused && (n != 1 || err != nil):
			t.Errorf("TestNewEntry(%s): a later Write through the caller's copy wrote %d: %v", test.name, n, err)
		}

		if e != nil {
			if want := model.NewObjectKey(location, sha256.Sum256(test.content)); e.key != want {
				t.Errorf("TestNewEntry(%s): got key %v, want %v", test.name, e.key, want)
			}
			if e.size != int64(len(test.content)) {
				t.Errorf("TestNewEntry(%s): got size %d, want %d", test.name, e.size, len(test.content))
			}
			// The seal's last read of the content filled the start of the caller's buffer, and its final one-byte read
			// at the end of the file read no byte, so the buffer starts with the content's last bytes: the seal read
			// into this buffer rather than into one of its own.
			if n := len(test.content); n > 0 {
				tail := n % len(buf)
				if tail == 0 {
					tail = min(n, len(buf))
				}
				if !bytes.Equal(buf[:tail], test.content[n-tail:]) {
					t.Errorf("TestNewEntry(%s): the seal buffer starts with %q, want the content's last %d bytes %q",
						test.name, buf[:tail], tail, test.content[n-tail:])
				}
			}
			// The entry keeps the File's whole ceiling reserved, not only its verified size.
			if err := unreserved(t.Context(), l, capacity-ceiling); err != nil {
				t.Errorf("TestNewEntry(%s): before eviction: %v", test.name, err)
			}
			if got, err := stages(dir); err != nil || !slices.Equal(got, []string{string(test.content)}) {
				t.Errorf("TestNewEntry(%s): before eviction got staging files %q (%v), want one of %q", test.name, got, err, test.content)
			}
			if err := e.evict(t.Context()); err != nil {
				t.Errorf("TestNewEntry(%s): evict: %v", test.name, err)
			}
		} else if err := f.Close(t.Context()); err != nil {
			t.Errorf("TestNewEntry(%s): the caller's Close: %v", test.name, err)
		}
		if got, err := stages(dir); err != nil || len(got) != 0 {
			t.Errorf("TestNewEntry(%s): got staging files %q (%v), want none", test.name, got, err)
		}
		if err := unreserved(t.Context(), l, capacity); err != nil {
			t.Errorf("TestNewEntry(%s): after cleanup: %v", test.name, err)
		}
	}
}

// TestEntryAcquire checks that acquire takes exactly one pin of an entry of two handles for each handle that it
// returns, which still reads after its acquiring context is canceled; that a Close frees its slot only once, so that a
// later acquire may take it; and that a full or evicted entry and a done context are refused with the nil Handle and
// without taking a pin or affecting the handles already open. The last Close after eviction then removes the file and
// credits the charge back.
func TestEntryAcquire(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// open is the count of handles that the test acquires first.
		open int
		// reopen closes the first of those handles twice before the tested acquire.
		reopen bool
		// evict evicts the entry before the tested acquire.
		evict bool
		// done passes a context that has ended: past its deadline if expired, and otherwise canceled.
		done    bool
		expired bool
		wantErr bool
		// wantKind and wantPermanent are the error's kind and permanence.
		wantKind      pb.ErrorKind
		wantPermanent bool
		// wantFree is the count of further handles that the entry then grants.
		wantFree int
	}{
		{
			name:     "Success: the first handle",
			wantFree: 1,
		},
		{
			name:     "Success: a handle below the bound",
			open:     1,
			wantFree: 0,
		},
		{
			name:     "Success: the slot that a closed handle freed",
			open:     2,
			reopen:   true,
			wantFree: 0,
		},
		{
			name:     "Error: a full entry",
			open:     2,
			wantErr:  true,
			wantKind: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED,
			wantFree: 0,
		},
		{
			name:          "Error: an evicted entry",
			open:          1,
			evict:         true,
			wantErr:       true,
			wantKind:      pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT,
			wantPermanent: true,
			wantFree:      0,
		},
		{
			name:     "Error: a canceled context",
			open:     1,
			done:     true,
			wantErr:  true,
			wantKind: pb.ErrorKind_ERROR_KIND_CANCELED,
			wantFree: 1,
		},
		{
			name:     "Error: an expired context",
			done:     true,
			expired:  true,
			wantErr:  true,
			wantKind: pb.ErrorKind_ERROR_KIND_DEADLINE_EXCEEDED,
			wantFree: 2,
		},
	}
	for _, test := range tests {
		dir := scratch(t)
		l := ledger(t)
		content := data(300, 'a')
		e := mustEntry(t, dir, l, content, 2)
		var hs []Handle
		for range test.open {
			h, err := e.acquire(t.Context())
			if err != nil {
				t.Fatalf("TestEntryAcquire(%s): acquiring an earlier handle: %v", test.name, err)
			}
			hs = append(hs, h)
		}
		if test.reopen {
			// Only the first Close releases the pin, so the second must not free another slot.
			for range 2 {
				if err := hs[0].Close(); err != nil {
					t.Errorf("TestEntryAcquire(%s): closing the first handle: %v", test.name, err)
				}
			}
			hs = hs[1:]
		}
		if test.evict {
			if err := e.evict(t.Context()); err != nil {
				t.Errorf("TestEntryAcquire(%s): evict: %v", test.name, err)
			}
		}
		ctx, cancel := context.WithCancel(t.Context())
		if test.done {
			ctx = ended(ctx, test.expired)
		}

		h, err := e.acquire(ctx)
		cancel()
		if (err != nil) != test.wantErr || (h == nil) != test.wantErr {
			t.Errorf("TestEntryAcquire(%s): got a handle == %t, err == %v, wantErr == %t", test.name, h != nil, err, test.wantErr)
		}
		// errors.ToStatus chooses the gRPC code by this kind, and a retry loop stops on a permanent error: a full
		// entry may grant a handle after a Close, while an evicted one never grants one again.
		kind, permanent := errors.Details(err).GetKind(), errors.Is(err, errors.ErrPermanent)
		if kind != test.wantKind || permanent != test.wantPermanent {
			t.Errorf("TestEntryAcquire(%s): got kind %v permanent %t, want %v permanent %t",
				test.name, kind, permanent, test.wantKind, test.wantPermanent)
		}
		if h != nil {
			// The acquiring context is canceled by now, which neither closes the handle nor releases its pin.
			if err := readable(h, content); err != nil {
				t.Errorf("TestEntryAcquire(%s): the acquired handle after its context's cancellation: %v", test.name, err)
			}
			if h.Size() != int64(len(content)) {
				t.Errorf("TestEntryAcquire(%s): got size %d, want %d", test.name, h.Size(), len(content))
			}
			hs = append(hs, h)
		}
		for i, o := range hs {
			if err := readable(o, content); err != nil {
				t.Errorf("TestEntryAcquire(%s): open handle %d: %v", test.name, i, err)
			}
		}
		free := 0
		for range 3 {
			p, err := e.acquire(t.Context())
			if err != nil {
				break
			}
			free++
			hs = append(hs, p)
		}
		if free != test.wantFree {
			t.Errorf("TestEntryAcquire(%s): the entry then granted %d more handles, want %d", test.name, free, test.wantFree)
		}

		if err := e.evict(t.Context()); err != nil {
			t.Errorf("TestEntryAcquire(%s): evict: %v", test.name, err)
		}
		for i, o := range hs {
			if err := o.Close(); err != nil {
				t.Errorf("TestEntryAcquire(%s): closing handle %d: %v", test.name, i, err)
			}
		}
		if got, err := stages(dir); err != nil || len(got) != 0 {
			t.Errorf("TestEntryAcquire(%s): got staging files %q (%v), want none", test.name, got, err)
		}
		if err := unreserved(t.Context(), l, capacity); err != nil {
			t.Errorf("TestEntryAcquire(%s): after the last Close: %v", test.name, err)
		}
	}
}

// TestEntryRead checks reads through the Reader of one of two open handles of one real file: spans at offsets, a read
// across the end that reports exactly io.EOF, a negative offset and an injected read failure that are returned as the
// file classified them, and a retained reader whose own handle has closed, which fails while the other handle keeps the
// file and still reads all of it. The reader exposes no Close or Write, and Size stays available after Close.
func TestEntryRead(t *testing.T) {
	t.Parallel()
	content := data(300, 'r')
	tests := []struct {
		name string
		// off and n are the offset and length of the read.
		off int64
		n   int
		// fail injects a classified read failure caused by eio.
		fail bool
		// closed closes the reader's handle before the read.
		closed bool
		// want is the bytes that the read must report.
		want []byte
		// wantEOF reports that the read must return exactly io.EOF.
		wantEOF bool
		wantErr bool
		// wantKind and wantPermanent are the error's kind and permanence.
		wantKind      pb.ErrorKind
		wantPermanent bool
	}{
		{
			name: "Success: the whole object",
			n:    300,
			want: content,
		},
		{
			name: "Success: a span at an offset",
			off:  100,
			n:    50,
			want: content[100:150],
		},
		{
			name:    "Success: a read across the end reports exactly io.EOF",
			off:     250,
			n:       100,
			want:    content[250:],
			wantEOF: true,
		},
		{
			name:          "Error: a negative offset",
			off:           -1,
			n:             10,
			wantErr:       true,
			wantKind:      pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT,
			wantPermanent: true,
		},
		{
			name:     "Error: a read failure of the file",
			n:        10,
			fail:     true,
			wantErr:  true,
			wantKind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE,
		},
		{
			name:          "Error: a retained reader after its own handle's Close",
			n:             10,
			closed:        true,
			wantErr:       true,
			wantKind:      pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT,
			wantPermanent: true,
		},
	}
	for _, test := range tests {
		dir := scratch(t)
		l := ledger(t)
		e := mustEntry(t, dir, l, content, 2)
		fb := install(e)
		if test.fail {
			fb.readErr = errors.E(t.Context(), errors.CatStorage, errors.TypeTemporaryUnavailable, eio,
				errors.WithLogLevel(errors.LevelWarn))
		}
		h, err := e.acquire(t.Context())
		if err != nil {
			t.Fatalf("TestEntryRead(%s): acquiring the read handle: %v", test.name, err)
		}
		o, err := e.acquire(t.Context())
		if err != nil {
			t.Fatalf("TestEntryRead(%s): acquiring the other handle: %v", test.name, err)
		}
		r := h.Reader()
		// The reader exposes only ReadAt: nothing in it can write, close or clean up the file.
		if _, ok := r.(io.Closer); ok {
			t.Errorf("TestEntryRead(%s): the reader is an io.Closer", test.name)
		}
		if _, ok := r.(io.Writer); ok {
			t.Errorf("TestEntryRead(%s): the reader is an io.Writer", test.name)
		}
		if test.closed {
			if err := h.Close(); err != nil {
				t.Errorf("TestEntryRead(%s): closing the read handle: %v", test.name, err)
			}
		}

		p := make([]byte, test.n)
		n, err := r.ReadAt(p, test.off)
		switch {
		case test.wantEOF && err != io.EOF:
			// An io.ReaderAt caller's end-of-input branch compares with io.EOF exactly.
			t.Errorf("TestEntryRead(%s): got err == %v, want exactly io.EOF", test.name, err)
		case !test.wantEOF && (err != nil) != test.wantErr:
			t.Errorf("TestEntryRead(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		}
		if n != len(test.want) || !bytes.Equal(p[:len(test.want)], test.want) {
			t.Errorf("TestEntryRead(%s): read %d bytes %q, want %q", test.name, n, p[:min(max(n, 0), len(p))], test.want)
		}
		if test.wantErr {
			// The handle returns a failure of the file as the file classified it, and its own closed-handle refusal as
			// a permanent InvalidArgument: errors.ToStatus chooses the gRPC code by this kind, and a retry loop stops
			// only on a permanent error.
			kind, permanent := errors.Details(err).GetKind(), errors.Is(err, errors.ErrPermanent)
			if kind != test.wantKind || permanent != test.wantPermanent {
				t.Errorf("TestEntryRead(%s): got kind %v permanent %t, want %v permanent %t",
					test.name, kind, permanent, test.wantKind, test.wantPermanent)
			}
		}
		if test.fail && !errors.Is(err, eio) {
			t.Errorf("TestEntryRead(%s): got err == %v, want it to keep its cause %v", test.name, err, eio)
		}

		// The other handle reads all of the file whatever the read handle did.
		fb.readErr = nil
		if err := readable(o, content); err != nil {
			t.Errorf("TestEntryRead(%s): the other handle: %v", test.name, err)
		}
		if h.Size() != int64(len(content)) {
			t.Errorf("TestEntryRead(%s): got size %d, want %d", test.name, h.Size(), len(content))
		}
		if err := e.evict(t.Context()); err != nil {
			t.Errorf("TestEntryRead(%s): evict: %v", test.name, err)
		}
		for i, c := range []Handle{h, h, o} {
			if err := c.Close(); err != nil {
				t.Errorf("TestEntryRead(%s): Close %d: %v", test.name, i, err)
			}
		}
		if got, err := stages(dir); err != nil || len(got) != 0 {
			t.Errorf("TestEntryRead(%s): got staging files %q (%v), want none", test.name, got, err)
		}
		if err := unreserved(t.Context(), l, capacity); err != nil {
			t.Errorf("TestEntryRead(%s): after the last Close: %v", test.name, err)
		}
	}
}

// TestEntryEvict checks that eviction refuses every later acquire while open handles keep reading and the file and the
// File's whole ceiling stay, and that the file is cleaned up only by eviction without a pin or by the last Close after
// eviction. A cleanup that a wrapper refuses before the real File is returned as the failure that it is and keeps the
// file and its charge, and a retry by a repeated eviction or Close cleans it up exactly once without releasing a pin
// twice. Later evictions and Closes then return nil without another cleanup.
func TestEntryEvict(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// open is the count of handles open at eviction.
		open int
		// refusals is the count of cleanups to refuse.
		refusals int
		// retry names the operation that retries a refused cleanup: "evict", or "close" of the last handle.
		retry string
	}{
		{
			name: "Success: an entry without a handle",
		},
		{
			name: "Success: the last Close of two handles",
			open: 2,
		},
		{
			name:     "Error: a refused cleanup of eviction, retried by eviction",
			refusals: 1,
			retry:    "evict",
		},
		{
			name:     "Error: a refused cleanup of the last Close, retried by a repeated Close",
			open:     2,
			refusals: 1,
			retry:    "close",
		},
		{
			name:     "Error: a refused cleanup of the last Close, retried by eviction",
			open:     1,
			refusals: 1,
			retry:    "evict",
		},
	}
	for _, test := range tests {
		dir := scratch(t)
		l := ledger(t)
		content := data(300, 'v')
		e := mustEntry(t, dir, l, content, 2)
		fb := install(e)
		fb.refusals = test.refusals
		var hs []Handle
		for range test.open {
			h, err := e.acquire(t.Context())
			if err != nil {
				t.Fatalf("TestEntryEvict(%s): acquire: %v", test.name, err)
			}
			hs = append(hs, h)
		}

		// Only an entry without a pin tries its cleanup at eviction.
		refused := test.open == 0 && test.refusals > 0
		failed := e.evict(t.Context())
		if (failed != nil) != refused {
			t.Errorf("TestEntryEvict(%s): evict got err == %v, wantErr == %t", test.name, failed, refused)
		}
		// A retry loop stops on this permanent error: an evicted entry never grants a handle again.
		h, err := e.acquire(t.Context())
		if h != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT || !errors.Is(err, errors.ErrPermanent) {
			t.Errorf("TestEntryEvict(%s): acquire after eviction got a handle == %t, err == %v, want permanent InvalidArgument",
				test.name, h != nil, err)
		}
		if test.open > 0 {
			// Eviction alone keeps the pinned file and the File's whole ceiling, and its handles keep reading.
			if got, err := stages(dir); err != nil || !slices.Equal(got, []string{string(content)}) {
				t.Errorf("TestEntryEvict(%s): after eviction got staging files %q (%v), want one of %q", test.name, got, err, content)
			}
			if err := unreserved(t.Context(), l, capacity-ceiling); err != nil {
				t.Errorf("TestEntryEvict(%s): after eviction: %v", test.name, err)
			}
			for i, o := range hs {
				if err := readable(o, content); err != nil {
					t.Errorf("TestEntryEvict(%s): handle %d after eviction: %v", test.name, i, err)
				}
			}
			for i, o := range hs {
				last := i == len(hs)-1
				err := o.Close()
				if wantErr := last && test.refusals > 0; (err != nil) != wantErr {
					t.Errorf("TestEntryEvict(%s): Close of handle %d got err == %v, wantErr == %t", test.name, i, err, wantErr)
				}
				if last {
					failed = err
					continue
				}
				if got, err := stages(dir); err != nil || len(got) != 1 {
					t.Errorf("TestEntryEvict(%s): after a Close that is not the last got staging files %q (%v), want one",
						test.name, got, err)
				}
			}
		}

		if test.refusals > 0 {
			// The refusal is returned as the failure that it is, never as success: errors.ToStatus chooses the gRPC
			// code by its kind, and a caller may retry it because it is not permanent.
			kind, permanent := errors.Details(failed).GetKind(), errors.Is(failed, errors.ErrPermanent)
			if !errors.Is(failed, busy) || kind != pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE || permanent {
				t.Errorf("TestEntryEvict(%s): got cleanup err == %v (kind %v permanent %t), want the retryable refusal",
					test.name, failed, kind, permanent)
			}
			// A refused cleanup keeps the file and the File's whole ceiling.
			if got, err := stages(dir); err != nil || !slices.Equal(got, []string{string(content)}) {
				t.Errorf("TestEntryEvict(%s): after the refused cleanup got staging files %q (%v), want one of %q",
					test.name, got, err, content)
			}
			if err := unreserved(t.Context(), l, capacity-ceiling); err != nil {
				t.Errorf("TestEntryEvict(%s): after the refused cleanup: %v", test.name, err)
			}
			retry := e.evict
			if test.retry == "close" {
				retry = func(context.Context) error { return hs[len(hs)-1].Close() }
			}
			if err := retry(t.Context()); err != nil {
				t.Errorf("TestEntryEvict(%s): the retry by %s: %v", test.name, test.retry, err)
			}
		}

		if got, err := stages(dir); err != nil || len(got) != 0 {
			t.Errorf("TestEntryEvict(%s): got staging files %q (%v), want none", test.name, got, err)
		}
		if err := unreserved(t.Context(), l, capacity); err != nil {
			t.Errorf("TestEntryEvict(%s): after cleanup: %v", test.name, err)
		}
		if err := e.evict(t.Context()); err != nil {
			t.Errorf("TestEntryEvict(%s): a later evict: %v", test.name, err)
		}
		for i, o := range hs {
			if err := o.Close(); err != nil {
				t.Errorf("TestEntryEvict(%s): a later Close of handle %d: %v", test.name, i, err)
			}
		}
		if fb.closes != 1 || fb.attempts != 1+test.refusals {
			t.Errorf("TestEntryEvict(%s): got %d cleanups through to the File of %d attempts, want 1 of %d",
				test.name, fb.closes, fb.attempts, 1+test.refusals)
		}
		e.mu.Lock()
		pins := e.pins
		e.mu.Unlock()
		if pins != 0 {
			t.Errorf("TestEntryEvict(%s): got %d pins after every Close, want 0", test.name, pins)
		}
	}
}

// TestEntryConcurrent checks two schedules over an evicted entry's only handle, joined through a base Group. While a
// read through the handle is held in the file, the file and its whole charge remain; a Close launched then succeeds
// and cleans the file up once the read is released, and the read reports every byte. While the cleanup of the handle's
// last Close is held, the file and its charge remain; a read launched then through the handle's retained reader is
// refused as a closed handle's read. While either is held, another entry charged to the same Ledger completes its
// whole lifecycle. It does not show that the later operation reached the handle's lock before the held one was
// released, only that its outcome is that of running after it.
func TestEntryConcurrent(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// ops are the operations to launch, the first held at its gate: "read" through the retained reader, "close"
		// of the handle, or "other" for another entry's lifecycle.
		ops      []string
		wantErrs []bool
	}{
		{
			name:     "Success: a Close behind a held read",
			ops:      []string{"read", "close", "other"},
			wantErrs: []bool{false, false, false},
		},
		{
			name:     "Error: a read behind a held cleanup of the last Close",
			ops:      []string{"close", "read", "other"},
			wantErrs: []bool{false, true, false},
		},
	}
	for _, test := range tests {
		dir, odir := scratch(t), scratch(t)
		l := ledger(t)
		content := data(300, 'c')
		e := mustEntry(t, dir, l, content, 1)
		fb := install(e)
		h, err := e.acquire(t.Context())
		if err != nil {
			t.Fatalf("TestEntryConcurrent(%s): acquire: %v", test.name, err)
		}
		r := h.Reader()
		// The handle holds the entry's only pin, so its Close is the last and cleans the file up.
		if err := e.evict(t.Context()); err != nil {
			t.Fatalf("TestEntryConcurrent(%s): evict: %v", test.name, err)
		}
		entered, proceed, finished := make(chan struct{}, 1), make(chan struct{}), make(chan struct{}, 1)
		fb.gate, fb.entered, fb.proceed = test.ops[0], entered, proceed
		errs := make([]error, len(test.ops))
		p := make([]byte, len(content))
		n := 0

		// From the first launch until proceed is closed and Wait returns, nothing may stop the test: a held operation
		// would never finish.
		g := context.Pool(t.Context()).Default().Group()
		for i, op := range test.ops {
			g.Go(t.Context(), func(ctx context.Context) error {
				switch op {
				case "read":
					n, errs[i] = r.ReadAt(p, 0)
				case "close":
					errs[i] = h.Close()
				case "other":
					errs[i] = lifecycle(ctx, odir, l)
					finished <- struct{}{}
				}
				return nil
			})
			if i > 0 {
				continue
			}
			wait, cancel := context.WithTimeout(t.Context(), time.Minute)
			_, res := chans.Get(wait, entered)
			cancel()
			if !res.OK() {
				t.Errorf("TestEntryConcurrent(%s): the %s never reached the file: %v", test.name, op, res)
				continue
			}
			// While the operation is held, the evicted entry keeps its file and the File's whole ceiling.
			if got, err := stages(dir); err != nil || !slices.Equal(got, []string{string(content)}) {
				t.Errorf("TestEntryConcurrent(%s): during the held %s got staging files %q (%v), want one", test.name, op, got, err)
			}
			if err := unreserved(t.Context(), l, capacity-ceiling); err != nil {
				t.Errorf("TestEntryConcurrent(%s): during the held %s: %v", test.name, op, err)
			}
		}
		wait, cancel := context.WithTimeout(t.Context(), time.Minute)
		if _, res := chans.Get(wait, finished); !res.OK() {
			t.Errorf("TestEntryConcurrent(%s): another entry's lifecycle did not finish during the held %s: %v",
				test.name, test.ops[0], res)
		}
		cancel()
		close(proceed)
		if err := g.Wait(t.Context()); err != nil {
			t.Errorf("TestEntryConcurrent(%s): %v", test.name, err)
		}

		for i, op := range test.ops {
			if (errs[i] != nil) != test.wantErrs[i] {
				t.Errorf("TestEntryConcurrent(%s): %s got err == %v, wantErr == %t", test.name, op, errs[i], test.wantErrs[i])
			}
		}
		read := slices.Index(test.ops, "read")
		if test.wantErrs[read] {
			// A read after its handle's Close is refused with a permanent InvalidArgument, which errors.ToStatus sends
			// as a request error and which stops a retry loop.
			err := errs[read]
			if errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT || !errors.Is(err, errors.ErrPermanent) {
				t.Errorf("TestEntryConcurrent(%s): got read err == %v, want permanent InvalidArgument", test.name, err)
			}
		} else if n != len(content) || !bytes.Equal(p, content) {
			t.Errorf("TestEntryConcurrent(%s): the held read got %d bytes %q, want %q", test.name, n, p, content)
		}
		if fb.closes != 1 {
			t.Errorf("TestEntryConcurrent(%s): got %d cleanups through to the File, want 1", test.name, fb.closes)
		}
		for _, d := range []string{dir, odir} {
			if got, err := stages(d); err != nil || len(got) != 0 {
				t.Errorf("TestEntryConcurrent(%s): got staging files %q (%v) in %s, want none", test.name, got, err, d)
			}
		}
		if err := unreserved(t.Context(), l, capacity); err != nil {
			t.Errorf("TestEntryConcurrent(%s): %v", test.name, err)
		}
	}
}
