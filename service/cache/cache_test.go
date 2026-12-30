package cache_test

import (
	"crypto/sha256"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/cache"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/disk"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/sizes"
)

// ctSentinel is the name of the file that ctDir places in each test directory, so that a test can show that the cache
// neither removed nor replaced what it did not create.
const ctSentinel = "sentinel"

// ctStore is a Blob store that no test of this file reaches: these tests never admit a read, so a call to any of its
// methods, which its nil embedded Store would turn into a panic, is itself a failure.
type ctStore struct {
	// Store is nil; it only completes the interface.
	blob.Store
}

// ctSource is a [blob.Reader] that must never be read: the calls of this file fail validation first.
type ctSource struct{}

// ReadContext fails, since no validated Publish of this file reads a source.
func (ctSource) ReadContext(context.Context, []byte) (int, error) {
	return 0, errors.New("validation-only source was read")
}

// ctObject is a valid object reference of eight bytes.
var ctObject = model.ObjectRef{Location: "az://account/container/data/part-0.parquet", Digest: sha256.Sum256([]byte("contents")), Size: 8}

// ctKey is the key of ctObject.
var ctKey = model.NewObjectKey(ctObject.Location, ctObject.Digest)

// ctDir returns a fresh directory that holds only the ctSentinel file.
func ctDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, ctSentinel), []byte(ctSentinel), 0o600); err != nil {
		t.Fatal(err)
	}
	return dir
}

// ctNames returns the sorted names of dir's entries, or a description of the failure to list them.
func ctNames(dir string) []string {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return []string{err.Error()}
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	slices.Sort(names)
	return names
}

// ctLedger returns a disposable-disk Ledger of one MiB of usable capacity.
func ctLedger(t *testing.T) disk.Ledger {
	t.Helper()
	l, err := disk.New(t.Context(), disk.Args{QuotaBytes: int64(sizes.MiB) + 1, HeadroomBytes: 1})
	if err != nil {
		t.Fatal(err)
	}
	return l
}

// ctArgs returns valid memory-only Args of small bounds, whose Directory is dir.
func ctArgs(dir string) cache.Args {
	return cache.Args{
		Store: ctStore{}, Directory: dir, MemoryBytes: int64(sizes.KiB), Entries: 2, Handles: 2, Flights: 1, Waiters: 2,
		FetchTimeout: time.Second,
	}
}

// ctKind returns nil if err has kind and carries [errors.ErrPermanent] exactly when permanent is set, and otherwise an
// error that describes err.
func ctKind(err error, kind pb.ErrorKind, permanent bool) error {
	got, gotPermanent := errors.Details(err).GetKind(), errors.Is(err, errors.ErrPermanent)
	if got != kind || gotPermanent != permanent {
		return fmt.Errorf("got err == %v of kind %v permanent %t, want kind %v permanent %t", err, got, gotPermanent, kind, permanent)
	}
	return nil
}

// TestNew checks that New accepts exactly valid bounds, refuses every invalid bound and a done context before it
// creates anything, creates one private staging directory only when the disk tier is enabled and touches no file
// system at all when it is not, and that Close removes what New created and nothing else.
//
// The test runs in parallel with the package's other tests because each row makes its own directory, Ledger and cache.
func TestNew(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// args edits valid memory-only Args whose Directory is the row's directory.
		args func(t *testing.T, a cache.Args) cache.Args
		// done cancels the context that New receives.
		done bool
		// wantDirs is how many entries besides the sentinel the directory holds after New.
		wantDirs int
		wantErr  bool
		// kind and permanent are the classification of the error.
		kind      pb.ErrorKind
		permanent bool
	}{
		{
			name: "Success: memory only",
			args: func(t *testing.T, a cache.Args) cache.Args { return a },
		},
		{
			name: "Success: one-byte memory",
			args: func(t *testing.T, a cache.Args) cache.Args { a.MemoryBytes = 1; return a },
		},
		{
			name: "Success: disk tier",
			args: func(t *testing.T, a cache.Args) cache.Args {
				a.DiskBytes, a.Ledger = int64(sizes.KiB), ctLedger(t)
				return a
			},
			wantDirs: 1,
		},
		{
			name: "Success: memory only ignores an unusable directory",
			args: func(t *testing.T, a cache.Args) cache.Args { a.Directory = "relative"; return a },
		},
		// Every row below protects the caller branch that treats an invalid configuration as a permanent
		// InvalidArgument error that a retry cannot fix.
		{
			name:    "Error: nil store",
			args:    func(t *testing.T, a cache.Args) cache.Args { a.Store = nil; return a },
			wantErr: true, kind: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, permanent: true,
		},
		{
			name: "Error: typed nil store before disk tier creation",
			args: func(t *testing.T, a cache.Args) cache.Args {
				a.Store, a.DiskBytes, a.Ledger = (*blob.Azure)(nil), int64(sizes.KiB), ctLedger(t)
				return a
			},
			wantErr: true, kind: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, permanent: true,
		},
		{
			name:    "Error: zero memory",
			args:    func(t *testing.T, a cache.Args) cache.Args { a.MemoryBytes = 0; return a },
			wantErr: true, kind: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, permanent: true,
		},
		{
			name:    "Error: negative disk",
			args:    func(t *testing.T, a cache.Args) cache.Args { a.DiskBytes = -1; return a },
			wantErr: true, kind: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, permanent: true,
		},
		{
			name:    "Error: zero entries",
			args:    func(t *testing.T, a cache.Args) cache.Args { a.Entries = 0; return a },
			wantErr: true, kind: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, permanent: true,
		},
		{
			name:    "Error: zero handles",
			args:    func(t *testing.T, a cache.Args) cache.Args { a.Handles = 0; return a },
			wantErr: true, kind: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, permanent: true,
		},
		{
			name:    "Error: zero flights",
			args:    func(t *testing.T, a cache.Args) cache.Args { a.Flights = 0; return a },
			wantErr: true, kind: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, permanent: true,
		},
		{
			name:    "Error: zero waiters",
			args:    func(t *testing.T, a cache.Args) cache.Args { a.Waiters = 0; return a },
			wantErr: true, kind: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, permanent: true,
		},
		{
			name:    "Error: handles and waiters overflow",
			args:    func(t *testing.T, a cache.Args) cache.Args { a.Handles = math.MaxInt; return a },
			wantErr: true, kind: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, permanent: true,
		},
		{
			name:    "Error: zero fetch timeout",
			args:    func(t *testing.T, a cache.Args) cache.Args { a.FetchTimeout = 0; return a },
			wantErr: true, kind: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, permanent: true,
		},
		{
			name:    "Error: disk tier without a ledger",
			args:    func(t *testing.T, a cache.Args) cache.Args { a.DiskBytes = int64(sizes.KiB); return a },
			wantErr: true, kind: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, permanent: true,
		},
		{
			name: "Error: disk tier in a relative directory",
			args: func(t *testing.T, a cache.Args) cache.Args {
				a.Directory, a.DiskBytes, a.Ledger = "relative", int64(sizes.KiB), ctLedger(t)
				return a
			},
			wantErr: true, kind: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, permanent: true,
		},
		// Protects the caller branch that stops, without retrying, once its own context has ended.
		{
			name: "Error: done context",
			args: func(t *testing.T, a cache.Args) cache.Args {
				a.DiskBytes, a.Ledger = int64(sizes.KiB), ctLedger(t)
				return a
			},
			done:    true,
			wantErr: true, kind: pb.ErrorKind_ERROR_KIND_CANCELED,
		},
	}

	for _, test := range tests {
		dir := ctDir(t)
		ctx := t.Context()
		if test.done {
			var cancel context.CancelFunc
			ctx, cancel = context.WithCancel(ctx)
			cancel()
		}
		c, err := cache.New(ctx, test.args(t, ctArgs(dir)))
		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestNew(%s): got err == nil, want error", test.name)
			continue
		case err != nil && !test.wantErr:
			t.Errorf("TestNew(%s): got err == %v, want err == nil", test.name, err)
			continue
		case err != nil:
			if err := ctKind(err, test.kind, test.permanent); err != nil {
				t.Errorf("TestNew(%s): %v", test.name, err)
			}
			if c != nil {
				t.Errorf("TestNew(%s): got a non-nil cache with its error", test.name)
			}
			if got := ctNames(dir); !slices.Equal(got, []string{ctSentinel}) {
				t.Errorf("TestNew(%s): got directory entries %v after a refusal, want only the sentinel", test.name, got)
			}
			continue
		}
		if got := len(ctNames(dir)) - 1; got != test.wantDirs {
			t.Errorf("TestNew(%s): got %d new directory entries, want %d", test.name, got, test.wantDirs)
		}
		for i := 0; i < 2; i++ {
			if err := c.Close(t.Context()); err != nil {
				t.Errorf("TestNew(%s): Close %d: got err == %v, want err == nil", test.name, i, err)
			}
		}
		if got := ctNames(dir); !slices.Equal(got, []string{ctSentinel}) {
			t.Errorf("TestNew(%s): got directory entries %v after Close, want only the sentinel", test.name, got)
		}
	}
}

// TestCacheCalls checks the refusals of every public call that need no admitted read: a nil or zero cache, invalid
// arguments, a zero read root, a closed cache and a done context, each refused before the cache reads, writes or
// charges anything; and the calls that succeed without a read: an eviction of an absent key and a repeated Close.
//
// The test runs in parallel with the package's other tests because each row makes its own cache.
func TestCacheCalls(t *testing.T) {
	t.Parallel()

	get := func(args cache.GetArgs) func(context.Context, *cache.Cache) error {
		return func(ctx context.Context, c *cache.Cache) error {
			h, err := c.Get(ctx, args)
			if h != nil {
				return errors.Join(fmt.Errorf("got a handle with err == %v", err), h.Close())
			}
			return err
		}
	}
	publish := func(args cache.PublishArgs) func(context.Context, *cache.Cache) error {
		return func(ctx context.Context, c *cache.Cache) error { return c.Publish(ctx, args) }
	}
	evict := func(key model.ObjectKey) func(context.Context, *cache.Cache) error {
		return func(ctx context.Context, c *cache.Cache) error { return c.Evict(ctx, key) }
	}
	closer := func(ctx context.Context, c *cache.Cache) error { return c.Close(ctx) }
	zeroRoot := cache.GetArgs{Key: ctKey, Root: &catalog.ReadRoot{}}

	tests := []struct {
		name string
		// state is the cache that the call receives: "nil", "zero", "open" or "closed".
		state string
		// done cancels the call's context.
		done    bool
		call    func(context.Context, *cache.Cache) error
		wantErr bool
		// kind and permanent are the classification of the error.
		kind      pb.ErrorKind
		permanent bool
	}{
		{name: "Success: evict an absent key", state: "open", call: evict(ctKey)},
		{name: "Success: close a closed cache", state: "closed", call: closer},
		// The rows below up to the closed-cache rows protect the caller branch that treats a misuse as a permanent
		// InvalidArgument error that a retry cannot fix.
		{
			name: "Error: get from a nil cache", state: "nil", call: get(zeroRoot),
			wantErr: true, kind: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, permanent: true,
		},
		{
			name: "Error: get from a zero cache", state: "zero", call: get(zeroRoot),
			wantErr: true, kind: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, permanent: true,
		},
		{
			name: "Error: publish to a nil cache", state: "nil", call: publish(cache.PublishArgs{Object: ctObject, Source: ctSource{}}),
			wantErr: true, kind: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, permanent: true,
		},
		{
			name: "Error: evict from a zero cache", state: "zero", call: evict(ctKey),
			wantErr: true, kind: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, permanent: true,
		},
		{
			name: "Error: close a nil cache", state: "nil", call: closer,
			wantErr: true, kind: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, permanent: true,
		},
		{
			name: "Error: close a zero cache", state: "zero", call: closer,
			wantErr: true, kind: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, permanent: true,
		},
		{
			name: "Error: get without a location", state: "open", call: get(cache.GetArgs{Root: &catalog.ReadRoot{}}),
			wantErr: true, kind: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, permanent: true,
		},
		{
			name: "Error: get without a root", state: "open", call: get(cache.GetArgs{Key: ctKey}),
			wantErr: true, kind: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, permanent: true,
		},
		{
			name: "Error: get through a zero root", state: "open", call: get(zeroRoot),
			wantErr: true, kind: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, permanent: true,
		},
		{
			name: "Error: publish without a location", state: "open", call: publish(cache.PublishArgs{Source: ctSource{}}),
			wantErr: true, kind: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, permanent: true,
		},
		{
			name: "Error: publish of a negative size", state: "open",
			call:    publish(cache.PublishArgs{Object: model.ObjectRef{Location: ctObject.Location, Size: -1}, Source: ctSource{}}),
			wantErr: true, kind: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, permanent: true,
		},
		{
			name: "Error: publish without a source", state: "open", call: publish(cache.PublishArgs{Object: ctObject}),
			wantErr: true, kind: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, permanent: true,
		},
		{
			name: "Error: evict without a location", state: "open", call: evict(model.ObjectKey{}),
			wantErr: true, kind: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, permanent: true,
		},
		// The closed-cache rows protect the caller branch that stops using a cache whose Close has started, rather
		// than retrying against it.
		{
			name: "Error: get from a closed cache", state: "closed", call: get(zeroRoot),
			wantErr: true, kind: pb.ErrorKind_ERROR_KIND_PRECONDITION_FAILED, permanent: true,
		},
		{
			name: "Error: publish to a closed cache", state: "closed",
			call:    publish(cache.PublishArgs{Object: ctObject, Source: ctSource{}}),
			wantErr: true, kind: pb.ErrorKind_ERROR_KIND_PRECONDITION_FAILED, permanent: true,
		},
		{
			name: "Error: evict from a closed cache", state: "closed", call: evict(ctKey),
			wantErr: true, kind: pb.ErrorKind_ERROR_KIND_PRECONDITION_FAILED, permanent: true,
		},
		// The done-context rows protect the caller branch that stops, without retrying, once its own context has
		// ended.
		{
			name: "Error: get with a done context", state: "open", done: true, call: get(zeroRoot),
			wantErr: true, kind: pb.ErrorKind_ERROR_KIND_CANCELED,
		},
		{
			name: "Error: publish with a done context", state: "open", done: true,
			call:    publish(cache.PublishArgs{Object: ctObject, Source: ctSource{}}),
			wantErr: true, kind: pb.ErrorKind_ERROR_KIND_CANCELED,
		},
	}

	for _, test := range tests {
		var c *cache.Cache
		switch test.state {
		case "zero":
			c = &cache.Cache{}
		case "open", "closed":
			var err error
			if c, err = cache.New(t.Context(), ctArgs(t.TempDir())); err != nil {
				t.Fatalf("TestCacheCalls(%s): New: %v", test.name, err)
			}
			if test.state == "closed" {
				if err := c.Close(t.Context()); err != nil {
					t.Fatalf("TestCacheCalls(%s): Close: %v", test.name, err)
				}
			}
		}
		ctx := t.Context()
		if test.done {
			var cancel context.CancelFunc
			ctx, cancel = context.WithCancel(ctx)
			cancel()
		}
		err := test.call(ctx, c)
		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestCacheCalls(%s): got err == nil, want error", test.name)
		case err != nil && !test.wantErr:
			t.Errorf("TestCacheCalls(%s): got err == %v, want err == nil", test.name, err)
		case err != nil:
			if err := ctKind(err, test.kind, test.permanent); err != nil {
				t.Errorf("TestCacheCalls(%s): %v", test.name, err)
			}
		}
		if test.state == "open" {
			if err := c.Close(t.Context()); err != nil {
				t.Errorf("TestCacheCalls(%s): Close: got err == %v, want err == nil", test.name, err)
			}
		}
	}
}
