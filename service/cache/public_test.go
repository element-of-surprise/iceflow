package cache

import (
	"bytes"
	"fmt"
	"math"
	"slices"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/disk"
	"github.com/element-of-surprise/iceflow/service/internal/staging"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/sizes"
)

// TestCachePublish checks that Publish warms the cache with a confirmed object's bytes, memory first and on disk when
// they do not fit memory, only after it has verified their exact length, exact end and SHA-256, so that a later read
// hits without a Blob Get, and that it never closes its source. A resident object is left alone without a read, and
// the two largest valid entry limits, math.MaxInt and math.MaxInt-1, admit a first publication. Each refused source,
// a source that fails and an object that fits no tier leave nothing visible and release every charge, and an eviction
// of a published entry releases its charges and file.
//
// The test runs in parallel with the package's other tests because each row makes its own directory, Ledger, store
// and cache.
func TestCachePublish(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// size is the length of the confirmed object.
		size int
		// entries, unless zero, replaces the cache's entry limit.
		entries int
		// source, unless nil, changes the bytes that the source yields from the object's own.
		source func(content []byte) []byte
		// readErr, unless nil, fails every read of the source.
		readErr  error
		typedNil bool
		// disk enables the disk tier and leaves too little memory for a 300-byte object.
		disk bool
		// twice publishes the object a second time, from a fresh source.
		twice bool
		// wantUnread requires that Publish never reads the source.
		wantUnread bool
		// wantMem and wantDisk are the bytes that memory and disk charge once Publish has returned.
		wantMem  int64
		wantDisk int64
		// wantScopes and wantFiles are the staging scopes and files that the directory holds meanwhile.
		wantScopes int
		wantFiles  int
		wantErr    bool
		// kind, permanent and warn are the classification of the wanted error, and cause, unless nil, its wanted cause.
		kind      pb.ErrorKind
		permanent bool
		warn      bool
		cause     error
	}{
		{
			name: "Success: a published object is served as a hit without a Blob Get",
			size: 300, wantMem: 300,
		},
		{
			name: "Success: a second Publish of a resident object reads nothing",
			size: 300, twice: true, wantMem: 300,
		},
		{
			name: "Success: an empty object takes an entry",
			size: 0,
		},
		{
			// The largest valid entry limit must admit a first publication without any pressure: a round count that
			// wrapped negative would refuse it with ResourceExhausted before checking for room.
			name: "Success: an entry limit of math.MaxInt admits a first publication",
			size: 300, entries: math.MaxInt, wantMem: 300,
		},
		{
			// As above, for the other entry limit whose round count would wrap.
			name: "Success: an entry limit of math.MaxInt-1 admits a first publication",
			size: 300, entries: math.MaxInt - 1, wantMem: 300,
		},
		{
			name: "Success: an object too large for memory spills to disk",
			size: 300, disk: true, wantDisk: 300, wantScopes: 1, wantFiles: 1,
		},
		{
			name: "Error: typed nil source before placement", size: 300, typedNil: true, wantUnread: true,
			wantErr: true, kind: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, permanent: true,
		},
		{
			// A publisher's retry loop may retry a source that ended early, as a later read of the confirmed upload may
			// complete.
			name:    "Error: a source that ends before the object's length",
			size:    300,
			source:  func(c []byte) []byte { return c[:len(c)-1] },
			wantErr: true,
			kind:    pb.ErrorKind_ERROR_KIND_OBJECT_UNAVAILABLE, warn: true,
		},
		{
			// A publisher stops on a permanent ObjectUnavailable error, since its source is not the confirmed object.
			name:    "Error: a source longer than the object",
			size:    300,
			source:  func(c []byte) []byte { return append(slices.Clone(c), 'z') },
			wantErr: true,
			kind:    pb.ErrorKind_ERROR_KIND_OBJECT_UNAVAILABLE, permanent: true,
		},
		{
			// A publisher stops on a permanent ObjectUnavailable error, since its source is not the confirmed object.
			name:    "Error: a source of other bytes held in memory",
			size:    300,
			source:  func(c []byte) []byte { return data(len(c), 'q') },
			wantErr: true,
			kind:    pb.ErrorKind_ERROR_KIND_OBJECT_UNAVAILABLE, permanent: true,
		},
		{
			// A publisher stops on a permanent ObjectUnavailable error, and the refused file is removed at once.
			name:   "Error: a source of other bytes spilled to disk",
			size:   300,
			source: func(c []byte) []byte { return data(len(c), 'q') },
			disk:   true, wantScopes: 1, wantErr: true,
			kind: pb.ErrorKind_ERROR_KIND_OBJECT_UNAVAILABLE, permanent: true,
		},
		{
			// A publisher's retry loop retries a transient source failure.
			name:    "Error: a failed source read",
			size:    300,
			readErr: eio, wantErr: true,
			kind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, warn: true, cause: eio,
		},
		{
			// A publisher stops on a permanent request ResourceExhausted error, which no retry can relieve.
			name: "Error: an object that fits neither memory nor disk",
			size: 800, wantUnread: true, wantErr: true,
			kind: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED, permanent: true,
		},
	}

	for _, test := range tests {
		obj := rtObjAt(clean, data(test.size, 'p'))
		// The store holds no object, so a read can only hit a published entry.
		s := newRtStore()
		dir := scratch(t)
		args := rtArgs(s, dir)
		if test.entries != 0 {
			args.Entries = test.entries
		}
		var l disk.Ledger
		if test.disk {
			l = ledger(t)
			args.MemoryBytes, args.DiskBytes, args.Ledger = 256, sizes.KiB, l
		}
		c := rtNew(t, args)
		key := rtKey(obj.ref)
		yield := obj.content
		if test.source != nil {
			yield = test.source(obj.content)
		}
		src := newRtSource(yield)
		src.err = test.readErr

		publish := PublishArgs{Object: obj.ref, Source: src}
		if test.typedNil {
			publish.Source = (*rtSource)(nil)
		}
		err := c.Publish(t.Context(), publish)
		switch {
		case test.wantErr != (err != nil):
			t.Errorf("TestCachePublish(%s): got err == %v, want error %t", test.name, err, test.wantErr)
		case err != nil:
			if cerr := classified(err, test.kind, test.permanent, test.warn); cerr != nil {
				t.Errorf("TestCachePublish(%s): %v", test.name, cerr)
			}
			if test.cause != nil && !errors.Is(err, test.cause) {
				t.Errorf("TestCachePublish(%s): got err == %v, want it to keep its cause %v", test.name, err, test.cause)
			}
		}
		if (test.wantUnread && src.reads != 0) || src.closes != 0 {
			t.Errorf("TestCachePublish(%s): Publish read its source %d times and closed it %d times, want unread %t and no Close",
				test.name, src.reads, src.closes, test.wantUnread)
		}
		if mem, spilled := rtUsed(c); mem != test.wantMem || spilled != test.wantDisk {
			t.Errorf("TestCachePublish(%s): %d memory and %d disk bytes are charged, want %d and %d",
				test.name, mem, spilled, test.wantMem, test.wantDisk)
		}
		if err := rtStaged(dir, test.wantScopes, test.wantFiles); err != nil {
			t.Errorf("TestCachePublish(%s): %v", test.name, err)
		}
		if test.disk {
			if err := unreserved(t.Context(), l, capacity-test.wantDisk); err != nil {
				t.Errorf("TestCachePublish(%s): %v", test.name, err)
			}
		}
		if test.twice {
			again := newRtSource(obj.content)
			if err := c.Publish(t.Context(), PublishArgs{Object: obj.ref, Source: again}); err != nil || again.reads != 0 {
				t.Errorf("TestCachePublish(%s): the second Publish read its source %d times: %v, want none and nil",
					test.name, again.reads, err)
			}
		}
		wantLive := 0
		if !test.wantErr {
			wantLive = 1
		}
		if live, pending := census(c.idx); live != wantLive || pending != 0 {
			t.Errorf("TestCachePublish(%s): got %d resident and %d retired entries, want %d and 0", test.name, live, pending, wantLive)
		}

		if !test.wantErr {
			la := newRtLease(t, s, obj.ref)
			if h, err := c.serve(t.Context(), key, rtLent(la)); err != nil {
				t.Errorf("TestCachePublish(%s): the hit: %v", test.name, err)
			} else {
				if err := readable(h, obj.content); err != nil {
					t.Errorf("TestCachePublish(%s): the hit: %v", test.name, err)
				}
				if err := h.Close(); err != nil {
					t.Errorf("TestCachePublish(%s): the hit: Close: %v", test.name, err)
				}
			}
			if err := rtClosed(la); err != nil {
				t.Errorf("TestCachePublish(%s): %v", test.name, err)
			}
			if err := c.Evict(t.Context(), key); err != nil {
				t.Errorf("TestCachePublish(%s): Evict: %v", test.name, err)
			}
			if live, pending := census(c.idx); live != 0 || pending != 0 {
				t.Errorf("TestCachePublish(%s): after Evict, got %d resident and %d retired entries, want none", test.name, live, pending)
			}
			if mem, spilled := rtUsed(c); mem != 0 || spilled != 0 {
				t.Errorf("TestCachePublish(%s): after Evict, %d memory and %d disk bytes stay charged", test.name, mem, spilled)
			}
		}
		if err := c.Close(t.Context()); err != nil {
			t.Errorf("TestCachePublish(%s): Close: %v", test.name, err)
		}
		if err := rtStaged(dir, 0, 0); err != nil {
			t.Errorf("TestCachePublish(%s): after Close: %v", test.name, err)
		}
		if test.disk {
			if err := unreserved(t.Context(), l, capacity); err != nil {
				t.Errorf("TestCachePublish(%s): after Close: %v", test.name, err)
			}
		}
		if gets, _, _, _ := s.counts(); gets != 0 {
			t.Errorf("TestCachePublish(%s): got %d Blob Gets, want 0", test.name, gets)
		}
	}
}

// TestCacheEvict checks the cache's eviction policy: memory pressure and the entry limit each retire the entry that
// became resident earliest, first in first out, and an entry that a held handle pins keeps its place, its bytes and
// its memory charge, and its handle keeps reading, until that handle closes and a later Evict observes its cleanup.
//
// The test runs in parallel with the package's other tests because each row makes its own store and cache.
func TestCacheEvict(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// memory and entries are the cache's memory and entry limits.
		memory  int64
		entries int
		// hold serves the first object as a hit and holds its handle while the later two are published.
		hold bool
		// wantResident is, for each of the three objects in publication order, whether it stays resident.
		wantResident []bool
		// wantLive and wantPending are the index's resident and retired entries after the third Publish.
		wantLive    int
		wantPending int
		// wantMem is the memory that stays charged after the third Publish.
		wantMem int64
	}{
		{
			// Each 100-byte load charges a 75-byte scratch beside its payload, so the third needs room.
			name:   "Success: memory pressure retires the oldest entry",
			memory: 300, entries: 4,
			wantResident: []bool{false, true, true}, wantLive: 2, wantMem: 200,
		},
		{
			name:   "Success: the entry limit retires the oldest entry",
			memory: sizes.KiB, entries: 2,
			wantResident: []bool{false, true, true}, wantLive: 2, wantMem: 200,
		},
		{
			// The pinned first entry still counts against the limit, so the second is retired too.
			name:   "Success: a held entry keeps its bytes and place until its handle closes",
			memory: sizes.KiB, entries: 2, hold: true,
			wantResident: []bool{false, false, true}, wantLive: 1, wantPending: 1, wantMem: 200,
		},
	}

	for _, test := range tests {
		s := newRtStore()
		args := rtArgs(s, scratch(t))
		args.MemoryBytes, args.Entries = test.memory, test.entries
		c := rtNew(t, args)
		var objs []*rtObject
		var keys []model.ObjectKey
		var held Handle
		var lease *rtLease
		for i := range 3 {
			obj := rtObjAt(rtLoc(fmt.Sprintf("evict-%d", i)), data(100, byte('a'+i)))
			objs, keys = append(objs, obj), append(keys, rtKey(obj.ref))
			if err := c.Publish(t.Context(), PublishArgs{Object: obj.ref, Source: newRtSource(obj.content)}); err != nil {
				t.Errorf("TestCacheEvict(%s): Publish %d: %v", test.name, i, err)
			}
			if i > 0 || !test.hold {
				continue
			}
			lease = newRtLease(t, s, obj.ref)
			h, err := c.serve(t.Context(), keys[0], rtLent(lease))
			if err != nil {
				t.Errorf("TestCacheEvict(%s): the held hit: %v", test.name, err)
				continue
			}
			held = h
		}

		if got := rtResident(c, keys...); !slices.Equal(got, test.wantResident) {
			t.Errorf("TestCacheEvict(%s): resident %v, want %v", test.name, got, test.wantResident)
		}
		if live, pending := census(c.idx); live != test.wantLive || pending != test.wantPending {
			t.Errorf("TestCacheEvict(%s): got %d resident and %d retired entries, want %d and %d",
				test.name, live, pending, test.wantLive, test.wantPending)
		}
		if mem, _ := rtUsed(c); mem != test.wantMem {
			t.Errorf("TestCacheEvict(%s): %d memory bytes are charged, want %d", test.name, mem, test.wantMem)
		}
		if held != nil {
			if err := readable(held, objs[0].content); err != nil {
				t.Errorf("TestCacheEvict(%s): the held handle after its entry's retirement: %v", test.name, err)
			}
			if err := held.Close(); err != nil {
				t.Errorf("TestCacheEvict(%s): the held handle's Close: %v", test.name, err)
			}
			if err := rtClosed(lease); err != nil {
				t.Errorf("TestCacheEvict(%s): %v", test.name, err)
			}
			if mem, _ := rtUsed(c); mem != test.wantMem-100 {
				t.Errorf("TestCacheEvict(%s): after the held handle's Close, %d memory bytes are charged, want %d",
					test.name, mem, test.wantMem-100)
			}
			if err := c.Evict(t.Context(), keys[0]); err != nil {
				t.Errorf("TestCacheEvict(%s): Evict of the retired entry: %v", test.name, err)
			}
			if live, pending := census(c.idx); live != test.wantLive || pending != 0 {
				t.Errorf("TestCacheEvict(%s): after Evict, got %d resident and %d retired entries, want %d and 0",
					test.name, live, pending, test.wantLive)
			}
		}
		if err := c.Close(t.Context()); err != nil {
			t.Errorf("TestCacheEvict(%s): Close: %v", test.name, err)
		}
		if mem, _ := rtUsed(c); mem != 0 {
			t.Errorf("TestCacheEvict(%s): after Close, %d memory bytes stay charged", test.name, mem)
		}
		if gets, _, _, _ := s.counts(); gets != 0 {
			t.Errorf("TestCacheEvict(%s): got %d Blob Gets, want 0", test.name, gets)
		}
	}
}

// TestCacheReliefCancellation checks that a canceled capacity request leaves an unrelated entry resident.
func TestCacheReliefCancellation(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name      string
		before    bool
		wantTries int
	}{
		{"Error: canceled before the charge", true, 0},
		{"Error: canceled by the pressured attempt", false, 1},
	} {
		c := rtNew(t, rtArgs(newRtStore(), scratch(t)))
		obj := rtObjAt(rtLoc("keep"), data(100, 'a'))
		if err := c.Publish(t.Context(), PublishArgs{Object: obj.ref, Source: newRtSource(obj.content)}); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		if test.before {
			cancel()
		}
		tries := 0
		err := c.relieve(ctx, func() error {
			tries++
			charge, err := c.mem.take(ctx, c.mem.limit)
			charge.release()
			cancel()
			return err
		})
		cancel()
		if tries != test.wantTries || !errors.Is(err, context.Canceled) ||
			errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_CANCELED || rtEntry(c, rtKey(obj.ref)) == nil {
			t.Errorf("%s: tries=%d err=%v resident=%t", test.name, tries, err, rtEntry(c, rtKey(obj.ref)) != nil)
		}
		if err := c.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
}

// cancelOnClose cancels the capacity request when retirement reaches the backing, before delegating the cleanup.
type cancelOnClose struct {
	backing
	cancel context.CancelFunc
}

// Close signals cancellation and returns the underlying cleanup result unchanged.
func (b cancelOnClose) Close(ctx context.Context) error {
	b.cancel()
	return b.backing.Close(ctx)
}

// TestCacheClaimCleanupCancellation checks that a canceled entry claim reports the cleanup fault it encountered
// and leaves the failed retirement owned and charged until a later Close succeeds.
func TestCacheClaimCleanupCancellation(t *testing.T) {
	t.Parallel()
	args := rtArgs(newRtStore(), scratch(t))
	args.Entries = 1
	c := rtNew(t, args)
	obj := rtObjAt(clean, data(100, 'a'))
	if err := c.Publish(t.Context(), PublishArgs{Object: obj.ref, Source: newRtSource(obj.content)}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	e := rtEntry(c, rtKey(obj.ref))
	fb := install(e)
	fb.refusals = 1
	e.backing = cancelOnClose{fb, cancel}
	err := c.idx.claim(ctx)
	if !errors.Is(err, context.Canceled) || !errors.Is(err, busy) || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_CANCELED {
		t.Errorf("claim returned %v, want request cancellation with the cleanup refusal", err)
	}
	if live, pending := census(c.idx); live != 0 || pending != 1 {
		t.Errorf("after claim: %d resident, %d retired, want 0 and 1", live, pending)
	}
	if mem, _ := rtUsed(c); mem != obj.ref.Size {
		t.Errorf("after claim: %d bytes charged, want %d", mem, obj.ref.Size)
	}
	if err := c.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	if mem, _ := rtUsed(c); mem != 0 || fb.attempts != 2 || fb.closes != 1 {
		t.Errorf("after close: %d bytes charged, %d attempts, %d closes, want 0, 2, 1", mem, fb.attempts, fb.closes)
	}
}

// TestCacheCleanupRetry checks that a cleanup that fails keeps everything that the entry charged, its memory or its
// file, spill charge and Ledger reservation, owned by the cache and visible to the caller, and that a later Evict or
// Close retries it until it succeeds; a Close whose cleanup fails also keeps the disk tier's Scope until a later Close
// cleans up. No cleanup is attempted again once one has succeeded.
//
// The test runs in parallel with the package's other tests because each row makes its own directory, Ledger, store
// and cache.
func TestCacheCleanupRetry(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// disk spills the entry to disk.
		disk bool
		// refusals is the count of the entry's cleanups that are refused.
		refusals int
		// atClose makes each retirement by a Close of the cache rather than by an Evict.
		atClose bool
		// wantAttempts and wantCloses are the cleanups that reached the entry and that passed through to its backing.
		wantAttempts int
		wantCloses   int
	}{
		{
			name:         "Success: an Evict cleans its entry up at once",
			wantAttempts: 1, wantCloses: 1,
		},
		{
			// A caller's retry loop retries the refused cleanup with a later Evict, as it stays pending.
			name:     "Error: a refused cleanup of a memory entry keeps its charge until a later Evict",
			refusals: 2, wantAttempts: 3, wantCloses: 1,
		},
		{
			// A caller's retry loop retries the refused cleanup with a later Evict, as it stays pending.
			name: "Error: a refused cleanup of a spilled entry keeps its file and charges until a later Evict",
			disk: true, refusals: 2, wantAttempts: 3, wantCloses: 1,
		},
		{
			// A caller's retry loop retries the refused cleanup with a later Close, as it stays pending.
			name: "Error: a refused cleanup at Close keeps the Scope until a later Close",
			disk: true, refusals: 1, atClose: true, wantAttempts: 2, wantCloses: 1,
		},
	}

	for _, test := range tests {
		obj := rtObjAt(clean, data(300, 'r'))
		s := newRtStore()
		dir := scratch(t)
		args := rtArgs(s, dir)
		var l disk.Ledger
		wantMem, wantSpilled, wantScopes := int64(300), int64(0), 0
		if test.disk {
			l = ledger(t)
			args.MemoryBytes, args.DiskBytes, args.Ledger = 256, sizes.KiB, l
			wantMem, wantSpilled, wantScopes = 0, 300, 1
		}
		c := rtNew(t, args)
		key := rtKey(obj.ref)
		if err := c.Publish(t.Context(), PublishArgs{Object: obj.ref, Source: newRtSource(obj.content)}); err != nil {
			t.Errorf("TestCacheCleanupRetry(%s): Publish: %v", test.name, err)
			if cerr := c.Close(t.Context()); cerr != nil {
				t.Errorf("TestCacheCleanupRetry(%s): Close after the failed Publish: %v", test.name, cerr)
			}
			continue
		}
		fb := install(rtEntry(c, key))
		fb.refusals = test.refusals
		retire := func() error {
			if test.atClose {
				return c.Close(t.Context())
			}
			return c.Evict(t.Context(), key)
		}

		err := retire()
		switch {
		case test.refusals == 0 && err != nil:
			t.Errorf("TestCacheCleanupRetry(%s): got err == %v, want nil", test.name, err)
		case test.refusals > 0:
			if rerr := cleanupRefused(err); rerr != nil {
				t.Errorf("TestCacheCleanupRetry(%s): %v", test.name, rerr)
			}
			if live, pending := census(c.idx); live != 0 || pending != 1 {
				t.Errorf("TestCacheCleanupRetry(%s): got %d resident and %d retired entries, want 0 and 1", test.name, live, pending)
			}
			if mem, spilled := rtUsed(c); mem != wantMem || spilled != wantSpilled {
				t.Errorf("TestCacheCleanupRetry(%s): with the cleanup pending, %d memory and %d disk bytes are charged, want %d and %d",
					test.name, mem, spilled, wantMem, wantSpilled)
			}
			if err := rtStaged(dir, wantScopes, wantScopes); err != nil {
				t.Errorf("TestCacheCleanupRetry(%s): with the cleanup pending: %v", test.name, err)
			}
			if test.disk {
				if err := unreserved(t.Context(), l, capacity-300); err != nil {
					t.Errorf("TestCacheCleanupRetry(%s): with the cleanup pending: %v", test.name, err)
				}
			}
			if err := retire(); err != nil {
				t.Errorf("TestCacheCleanupRetry(%s): the retry: %v", test.name, err)
			}
		}

		if live, pending := census(c.idx); live != 0 || pending != 0 {
			t.Errorf("TestCacheCleanupRetry(%s): got %d resident and %d retired entries, want none", test.name, live, pending)
		}
		if mem, spilled := rtUsed(c); mem != 0 || spilled != 0 {
			t.Errorf("TestCacheCleanupRetry(%s): %d memory and %d disk bytes stay charged", test.name, mem, spilled)
		}
		if test.disk {
			if err := unreserved(t.Context(), l, capacity); err != nil {
				t.Errorf("TestCacheCleanupRetry(%s): %v", test.name, err)
			}
		}
		if !test.atClose {
			if err := rtStaged(dir, wantScopes, 0); err != nil {
				t.Errorf("TestCacheCleanupRetry(%s): before Close: %v", test.name, err)
			}
			if err := c.Close(t.Context()); err != nil {
				t.Errorf("TestCacheCleanupRetry(%s): Close: %v", test.name, err)
			}
		}
		if err := rtStaged(dir, 0, 0); err != nil {
			t.Errorf("TestCacheCleanupRetry(%s): after Close: %v", test.name, err)
		}
		if fb.attempts != test.wantAttempts || fb.closes != test.wantCloses {
			t.Errorf("TestCacheCleanupRetry(%s): %d cleanups reached the entry and %d passed through, want %d and %d",
				test.name, fb.attempts, fb.closes, test.wantAttempts, test.wantCloses)
		}
	}
}

// TestCacheSpill checks the disk tier: an object too large for memory spills to a staging File charged to the cache's
// disk limit and the shared Ledger, the disk limit's pressure retires the oldest entry, an object larger than the disk
// limit is refused permanently without a read, and a Ledger that another owner has exhausted refuses a spill
// retryably, charging nothing, until that owner releases its bytes.
//
// The test runs in parallel with the package's other tests because each row makes its own directory, Ledger, store
// and cache.
func TestCacheSpill(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// diskBytes is the cache's disk limit. Its memory limit leaves too little room for any 300-byte object.
		diskBytes int64
		// objects is the count of 300-byte objects published in order.
		objects int
		// foreign, unless zero, is the bytes of the shared Ledger that another owner holds during the last Publish,
		// which is then retried once that owner releases them.
		foreign int64
		// wantResident is, for each object in order, whether it stays resident.
		wantResident []bool
		// wantSpilled and wantFiles are the disk bytes that stay charged and the files that stay staged.
		wantSpilled int64
		wantFiles   int
		wantErr     bool
		// kind, permanent and warn are the classification of the last Publish's wanted error.
		kind      pb.ErrorKind
		permanent bool
		warn      bool
	}{
		{
			name:      "Success: the disk limit's pressure retires the oldest spilled entry",
			diskBytes: 500, objects: 2,
			wantResident: []bool{false, true}, wantSpilled: 300, wantFiles: 1,
		},
		{
			// A publisher stops on a permanent request ResourceExhausted error, which no retry can relieve.
			name:      "Error: an object larger than the disk limit",
			diskBytes: 200, objects: 1,
			wantResident: []bool{false}, wantErr: true,
			kind: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED, permanent: true,
		},
		{
			// A publisher's retry loop retries a retryable ResourceExhausted error once other owners release bytes.
			name:      "Error: a Ledger that another owner exhausted",
			diskBytes: sizes.KiB, objects: 1, foreign: capacity - 100,
			wantResident: []bool{true}, wantSpilled: 300, wantFiles: 1, wantErr: true,
			kind: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED, warn: true,
		},
	}

	for _, test := range tests {
		s := newRtStore()
		dir := scratch(t)
		l := ledger(t)
		args := rtArgs(s, dir)
		args.MemoryBytes, args.DiskBytes, args.Ledger = 256, test.diskBytes, l
		c := rtNew(t, args)
		var keys []model.ObjectKey
		for i := range test.objects {
			obj := rtObjAt(rtLoc(fmt.Sprintf("spill-%d", i)), data(300, byte('a'+i)))
			keys = append(keys, rtKey(obj.ref))
			last := i == test.objects-1
			var held disk.Reservation
			if last && test.foreign > 0 {
				r, err := l.Reserve(t.Context(), test.foreign)
				if err != nil {
					t.Fatalf("TestCacheSpill(%s): the other owner's Reserve: %v", test.name, err)
				}
				held = r
			}
			src := newRtSource(obj.content)
			err := c.Publish(t.Context(), PublishArgs{Object: obj.ref, Source: src})
			switch {
			case !last || !test.wantErr:
				if err != nil {
					t.Errorf("TestCacheSpill(%s): Publish %d: %v", test.name, i, err)
				}
				continue
			case err == nil:
				t.Errorf("TestCacheSpill(%s): Publish %d: got err == nil, want an error", test.name, i)
			default:
				if cerr := classified(err, test.kind, test.permanent, test.warn); cerr != nil {
					t.Errorf("TestCacheSpill(%s): %v", test.name, cerr)
				}
			}
			if src.reads != 0 {
				t.Errorf("TestCacheSpill(%s): the refused Publish read its source %d times, want none", test.name, src.reads)
			}
			if mem, spilled := rtUsed(c); mem != 0 || spilled != 0 {
				t.Errorf("TestCacheSpill(%s): the refused Publish left %d memory and %d disk bytes charged", test.name, mem, spilled)
			}
			if err := rtStaged(dir, 1, 0); err != nil {
				t.Errorf("TestCacheSpill(%s): after the refused Publish: %v", test.name, err)
			}
			if test.foreign == 0 {
				continue
			}
			if err := held.Release(t.Context()); err != nil {
				t.Errorf("TestCacheSpill(%s): the other owner's Release: %v", test.name, err)
			}
			if err := c.Publish(t.Context(), PublishArgs{Object: obj.ref, Source: newRtSource(obj.content)}); err != nil {
				t.Errorf("TestCacheSpill(%s): the retried Publish: %v", test.name, err)
			}
		}

		if got := rtResident(c, keys...); !slices.Equal(got, test.wantResident) {
			t.Errorf("TestCacheSpill(%s): resident %v, want %v", test.name, got, test.wantResident)
		}
		if mem, spilled := rtUsed(c); mem != 0 || spilled != test.wantSpilled {
			t.Errorf("TestCacheSpill(%s): %d memory and %d disk bytes are charged, want 0 and %d",
				test.name, mem, spilled, test.wantSpilled)
		}
		if err := rtStaged(dir, 1, test.wantFiles); err != nil {
			t.Errorf("TestCacheSpill(%s): %v", test.name, err)
		}
		if err := unreserved(t.Context(), l, capacity-test.wantSpilled); err != nil {
			t.Errorf("TestCacheSpill(%s): %v", test.name, err)
		}
		if err := c.Close(t.Context()); err != nil {
			t.Errorf("TestCacheSpill(%s): Close: %v", test.name, err)
		}
		if err := rtStaged(dir, 0, 0); err != nil {
			t.Errorf("TestCacheSpill(%s): after Close: %v", test.name, err)
		}
		if err := unreserved(t.Context(), l, capacity); err != nil {
			t.Errorf("TestCacheSpill(%s): after Close: %v", test.name, err)
		}
	}
}

// scratchProbe is the context of a load's completion in [TestCacheSealScratch]. The staging seal checks its context
// before it seals and after each of its reads, and nothing else in the completion calls Err, so each call of Err
// records whether the load's scratch charge was then still held and, if it was, the memory bytes that the cache had
// charged. From its end-th call on, unless end is zero, Err reports [context.Canceled]. Only Err is overridden: the
// completion never waits on the context's Done channel, which stays its parent's. It is used by one goroutine.
type scratchProbe struct {
	context.Context
	// c is the cache whose memory account Err reads under the account's lock.
	c *Cache
	// sc is the load's scratch charge.
	sc *charge
	// end, unless zero, is the call of Err from which it reports context.Canceled.
	end int
	// calls counts the calls of Err, and held those that found sc unreleased.
	calls, held int
	// peak is the most memory bytes charged at a call of Err that found sc unreleased.
	peak int64
}

// Err records the call as scratchProbe describes and then reports context.Canceled from the end-th call on and
// otherwise the parent's Err.
func (p *scratchProbe) Err() error {
	p.calls++
	p.c.mem.mu.Lock()
	if !p.sc.released {
		p.held++
		p.peak = max(p.peak, p.c.mem.used)
	}
	p.c.mem.mu.Unlock()
	if p.end > 0 && p.calls >= p.end {
		return context.Canceled
	}
	return p.Context.Err()
}

// TestCacheSealScratch checks that a load whose object spills to disk keeps its scratch buffer charged to the cache's
// memory until the disk seal, which reads the file back into that same buffer, has returned, and releases it only
// then, whether the seal succeeds, reads bytes other than the key's or ends with its context. A 256-byte memory limit
// makes the scratch buffer 64 bytes, so a 300-byte object spills, and its seal reads the file in five reads and makes
// a final one-byte read, each into the start of the scratch buffer, with the scratch the only memory charged. The
// buffer is overwritten before the completion, so its bytes afterward show what the seal last read into it, which a
// seal into an uncharged buffer of its own would leave unchanged. The load is driven through begin, place and pour
// as Publish drives it, so that the completion's context can be probed.
//
// The test runs in parallel with the package's other tests because each row makes its own directory, Ledger, store
// and cache.
func TestCacheSealScratch(t *testing.T) {
	t.Parallel()

	content, other := data(300, 's'), data(300, 't')
	tests := []struct {
		name string
		// poured is the bytes that the load's source holds, the key's object being content.
		poured []byte
		// end, unless zero, is the check of the completion's context from which it has ended.
		end int
		// wantHeld is the fewest checks of the completion's context, all of which must find the scratch charge held.
		wantHeld int
		// wantTail is the bytes that the scratch buffer must start with after the completion.
		wantTail []byte
		wantErr  bool
		// kind and permanent are the classification of the wanted error.
		kind      pb.ErrorKind
		permanent bool
	}{
		{
			// The seal checks its context before it seals, after each of its five reads and after its final read.
			name:     "Success: the seal reads into the charged scratch buffer",
			poured:   content,
			wantHeld: 7,
			wantTail: content[256:],
		},
		{
			// A publisher stops on a permanent ObjectUnavailable error, since its source holds other bytes than the
			// object's, which no retry changes.
			name:      "Error: the seal reads other bytes than the key's into the charged scratch buffer",
			poured:    other,
			wantHeld:  7,
			wantTail:  other[256:],
			wantErr:   true,
			kind:      pb.ErrorKind_ERROR_KIND_OBJECT_UNAVAILABLE,
			permanent: true,
		},
		{
			// A publisher whose context ended stops without a retry. The seal has sealed the file and read twice into
			// the scratch buffer when its context ends.
			name:     "Error: the completion's context ends after the seal's second read",
			poured:   content,
			end:      3,
			wantHeld: 3,
			wantTail: content[64:128],
			wantErr:  true,
			kind:     pb.ErrorKind_ERROR_KIND_CANCELED,
		},
		{
			// As above, but the seal refuses before it reads, so the scratch buffer keeps the bytes written to it.
			name:     "Error: the completion's context has ended before the seal",
			poured:   content,
			end:      1,
			wantHeld: 1,
			wantTail: bytes.Repeat([]byte{0xff}, 64),
			wantErr:  true,
			kind:     pb.ErrorKind_ERROR_KIND_CANCELED,
		},
	}

	for _, test := range tests {
		obj := rtObjAt(rtLoc("sealed"), content)
		key := rtKey(obj.ref)
		dir := scratch(t)
		l := ledger(t)
		args := rtArgs(newRtStore(), dir)
		args.MemoryBytes, args.DiskBytes, args.Ledger = 256, sizes.KiB, l
		c := rtNew(t, args)
		if c.scratch != 64 {
			t.Fatalf("TestCacheSealScratch(%s): got a scratch buffer of %d bytes, want 64", test.name, c.scratch)
		}
		ld, err := c.begin(t.Context(), key)
		if err != nil {
			t.Fatalf("TestCacheSealScratch(%s): begin: %v", test.name, err)
		}
		if err := ld.place(t.Context(), obj.ref.Size); err != nil || ld.file == (staging.File{}) {
			t.Fatalf("TestCacheSealScratch(%s): place spilled %t: %v", test.name, ld.file != (staging.File{}), err)
		}
		src := newRtSource(test.poured)
		read := func(p []byte) (int, error) { return src.ReadContext(t.Context(), p) }
		if size, err := ld.pour(t.Context(), "test source", obj.ref.Size, read); size != obj.ref.Size || err != nil {
			t.Fatalf("TestCacheSealScratch(%s): pour got %d bytes: %v", test.name, size, err)
		}
		buf, sc := ld.buf, ld.scratch
		for i := range buf {
			buf[i] = 0xff
		}

		p := &scratchProbe{Context: t.Context(), c: c, sc: sc, end: test.end}
		e, err := ld.complete(p, obj.ref.Size, false)
		switch {
		case (err != nil) != test.wantErr || (e == nil) != test.wantErr:
			t.Errorf("TestCacheSealScratch(%s): got an entry == %t, err == %v, wantErr == %t", test.name, e != nil, err, test.wantErr)
		case err != nil:
			if cerr := classified(err, test.kind, test.permanent, false); cerr != nil {
				t.Errorf("TestCacheSealScratch(%s): %v", test.name, cerr)
			}
		}
		if p.held < test.wantHeld || p.held != p.calls {
			t.Errorf("TestCacheSealScratch(%s): %d of %d checks of the completion's context found the scratch charged, "+
				"want all of at least %d", test.name, p.held, p.calls, test.wantHeld)
		}
		if p.peak != c.scratch {
			t.Errorf("TestCacheSealScratch(%s): %d memory bytes were charged during the seal, want the %d of the scratch",
				test.name, p.peak, c.scratch)
		}
		if !bytes.Equal(buf[:len(test.wantTail)], test.wantTail) {
			t.Errorf("TestCacheSealScratch(%s): the scratch buffer starts with %q, want %q",
				test.name, buf[:len(test.wantTail)], test.wantTail)
		}
		if err := releasedCharge(c, sc); err != nil {
			t.Errorf("TestCacheSealScratch(%s): after the completion: %v", test.name, err)
		}

		var spilled int64
		files := 0
		if !test.wantErr {
			spilled, files = obj.ref.Size, 1
		}
		if mem, got := rtUsed(c); mem != 0 || got != spilled {
			t.Errorf("TestCacheSealScratch(%s): %d memory and %d disk bytes are charged, want 0 and %d", test.name, mem, got, spilled)
		}
		if got := rtResident(c, key); !slices.Equal(got, []bool{!test.wantErr}) {
			t.Errorf("TestCacheSealScratch(%s): resident %v, want %t", test.name, got, !test.wantErr)
		}
		if err := rtStaged(dir, 1, files); err != nil {
			t.Errorf("TestCacheSealScratch(%s): %v", test.name, err)
		}
		if err := unreserved(t.Context(), l, capacity-spilled); err != nil {
			t.Errorf("TestCacheSealScratch(%s): %v", test.name, err)
		}
		if err := c.Close(t.Context()); err != nil {
			t.Errorf("TestCacheSealScratch(%s): Close: %v", test.name, err)
		}
		if err := rtStaged(dir, 0, 0); err != nil {
			t.Errorf("TestCacheSealScratch(%s): after Close: %v", test.name, err)
		}
		if err := unreserved(t.Context(), l, capacity); err != nil {
			t.Errorf("TestCacheSealScratch(%s): after Close: %v", test.name, err)
		}
	}
}

// releasedCharge returns nil if sc, a charge of c's memory, has been released, read under the account's lock, and
// otherwise an error that says it is still held.
func releasedCharge(c *Cache, sc *charge) error {
	c.mem.mu.Lock()
	defer c.mem.mu.Unlock()
	if !sc.released {
		return fmt.Errorf("the scratch charge of %d bytes is still held", sc.bytes)
	}
	return nil
}
