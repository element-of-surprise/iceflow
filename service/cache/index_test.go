package cache

import (
	"fmt"
	"slices"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// clean is location without its "./" segment. A store that normalizes paths may name one object by both, but an index
// never normalizes a location, so the two are different keys to it.
const clean = "az://account/container/data/part-0.parquet"

// tenantAt returns a tenant like the one that [newTenant] returns, except that its entry's object is at loc rather than
// at location, failing the test if it cannot.
func tenantAt(t *testing.T, seed byte, handles int, loc string) tenant {
	t.Helper()
	dir, l, content := scratch(t), ledger(t), data(300, seed)
	at := refTo(content)
	at.Location = loc
	a := entryArgs{File: staged(t, dir, l, content), Object: at, Handles: handles, Buffer: make([]byte, fetchChunk)}
	e, err := newEntry(t.Context(), a)
	if err != nil {
		t.Fatalf("newEntry at %s: %v", loc, err)
	}
	return tenant{dir: dir, l: l, content: content, e: e}
}

// lookups looks key up in x until a lookup misses or is refused or n handles are held, and returns those handles, which
// the caller must close. When key's entry has room for n handles and x's budget has fewer than n free slots, their
// count is that of the free slots.
func lookups(ctx context.Context, x *index, key model.ObjectKey, n int) []Handle {
	var hs []Handle
	for range n {
		h, err := x.lookup(ctx, key)
		if h != nil {
			hs = append(hs, h)
		}
		if h == nil || err != nil {
			break
		}
	}
	return hs
}

// served returns nil if a lookup of tn's key in x grants a handle that takes one more pin of tn's own entry, rather
// than of another entry of the same key, and that reads tn's bytes, and otherwise an error that describes the lookup.
// It closes any handle that it is granted. No other operation may pin or unpin tn's entry meanwhile.
func served(ctx context.Context, x *index, tn tenant) error {
	before, _ := pinned(tn.e)
	h, err := x.lookup(ctx, tn.e.key)
	if h == nil {
		return fmt.Errorf("a lookup got no handle: %v", err)
	}
	after, _ := pinned(tn.e)
	errs := []error{err, readable(h, tn.content)}
	if after != before+1 {
		errs = append(errs, fmt.Errorf("a lookup took %d pins of the entry, want 1", after-before))
	}
	return errors.Join(append(errs, h.Close())...)
}

// missed returns nil if a lookup of key in x reports a local miss, the nil Handle and a nil error, and otherwise an
// error that describes the lookup. It closes any handle that it is granted.
func missed(ctx context.Context, x *index, key model.ObjectKey) error {
	h, err := x.lookup(ctx, key)
	if h != nil {
		return errors.Join(fmt.Errorf("a lookup got a handle, want a miss: %v", err), h.Close())
	}
	if err != nil {
		return fmt.Errorf("a lookup got err == %v, want a miss", err)
	}
	return nil
}

// census returns the counts of x's resident entries and of its retired entries whose cleanup it has not observed, read
// under its lock.
func census(x *index) (live, pending int) {
	x.mu.Lock()
	defer x.mu.Unlock()
	return len(x.resident), len(x.retired)
}

// classified returns nil if err has kind, is permanent exactly if permanent, and carries warning-level log metadata if
// warn and the default error level otherwise, and otherwise an error that describes err. errors.ToStatus chooses the
// gRPC code by the kind, a retry loop stops on a permanent error, and Error.Log logs an error at its LogLevel.
func classified(err error, kind pb.ErrorKind, permanent, warn bool) error {
	want := errors.LevelError
	if warn {
		want = errors.LevelWarn
	}
	gotKind, gotPermanent := errors.Details(err).GetKind(), errors.Is(err, errors.ErrPermanent)
	first, ok := errors.AsType[errors.Error](err)
	if gotKind != kind || gotPermanent != permanent || !ok || first.LogLevel != want {
		return fmt.Errorf("got err == %v of kind %v permanent %t, classified == %t at log level %v, want kind %v permanent %t at %v",
			err, gotKind, gotPermanent, ok, first.LogLevel, kind, permanent, want)
	}
	return nil
}

// cleanupRefused returns nil if err keeps a [faultBacking]'s refused cleanup unchanged, both its cause, busy, and its
// classification as a retryable, warning-level TemporaryUnavailable error, on which a caller's retry loop retries the
// cleanup with a later reap or close rather than stopping, and otherwise an error that describes err.
func cleanupRefused(err error) error {
	if !errors.Is(err, busy) {
		return fmt.Errorf("got err == %v, want one caused by %v", err, busy)
	}
	return classified(err, pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, false, true)
}

// TestIndexNew checks that newIndex returns an open, empty index of exactly its positive bounds. It accepts entries,
// each with room for four handles, up to its entry bound and refuses one more with a retryable, warning-level
// exhaustion that leaves that candidate with its caller, and its one budget, not the entry's own bound, limits the
// handles that lookups of one entry grant, each of which reads the entry's bytes. Closing the index then removes every
// accepted entry's file and credits its charge back. newIndex refuses a bound that is not positive and a done context
// with no index.
func TestIndexNew(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		entries int
		handles int
		// done passes a context that has ended: past its deadline if expired, and otherwise canceled.
		done    bool
		expired bool
		wantErr bool
		// wantKind and wantPermanent are the error's kind and permanence.
		wantKind      pb.ErrorKind
		wantPermanent bool
	}{
		{
			name:    "Success: one entry and one handle",
			entries: 1,
			handles: 1,
		},
		{
			name:    "Success: two entries and three handles",
			entries: 2,
			handles: 3,
		},
		{
			name:          "Error: an entry bound of zero",
			entries:       0,
			handles:       1,
			wantErr:       true,
			wantKind:      pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT,
			wantPermanent: true,
		},
		{
			name:          "Error: a negative entry bound",
			entries:       -1,
			handles:       1,
			wantErr:       true,
			wantKind:      pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT,
			wantPermanent: true,
		},
		{
			name:          "Error: a handle bound of zero",
			entries:       1,
			handles:       0,
			wantErr:       true,
			wantKind:      pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT,
			wantPermanent: true,
		},
		{
			name:          "Error: a negative handle bound",
			entries:       1,
			handles:       -1,
			wantErr:       true,
			wantKind:      pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT,
			wantPermanent: true,
		},
		{
			name:     "Error: a canceled context",
			entries:  1,
			handles:  1,
			done:     true,
			wantErr:  true,
			wantKind: pb.ErrorKind_ERROR_KIND_CANCELED,
		},
		{
			name:     "Error: an expired context",
			entries:  1,
			handles:  1,
			done:     true,
			expired:  true,
			wantErr:  true,
			wantKind: pb.ErrorKind_ERROR_KIND_DEADLINE_EXCEEDED,
		},
	}
	for _, test := range tests {
		ctx := t.Context()
		if test.done {
			ctx = ended(ctx, test.expired)
		}

		x, err := newIndex(ctx, indexArgs{Entries: test.entries, Handles: test.handles})
		if (err != nil) != test.wantErr || (x == nil) != test.wantErr {
			t.Errorf("TestIndexNew(%s): got an index == %t, err == %v, wantErr == %t", test.name, x != nil, err, test.wantErr)
		}
		// A bound that is not positive never becomes valid, so a retry loop must stop on it, while a call with a live
		// context may succeed.
		if test.wantErr {
			if err := classified(err, test.wantKind, test.wantPermanent, false); err != nil {
				t.Errorf("TestIndexNew(%s): %v", test.name, err)
			}
		}
		if x == nil {
			continue
		}

		var accepted []tenant
		for i := range test.entries + 1 {
			tn := newTenant(t, 'a'+byte(i), 4)
			ok, err := x.offer(t.Context(), tn.e)
			switch {
			case i < test.entries && (!ok || err != nil):
				t.Errorf("TestIndexNew(%s): offer %d got %t, %v, want true and no error", test.name, i, ok, err)
			case i == test.entries && ok:
				t.Errorf("TestIndexNew(%s): offer %d beyond the bound of %d was accepted", test.name, i, test.entries)
			case i == test.entries:
				// A caller's retry loop retries a full index's refusal once an eviction has freed a place.
				if err := classified(err, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED, false, true); err != nil {
					t.Errorf("TestIndexNew(%s): offer beyond the bound: %v", test.name, err)
				}
			}
			if ok {
				accepted = append(accepted, tn)
				continue
			}
			// A refused candidate stays with the test, unchanged, and the test still owes its eviction.
			if err := tn.holds(t.Context(), true); err != nil {
				t.Errorf("TestIndexNew(%s): refused candidate %d: %v", test.name, i, err)
			}
			if err := tn.retire(t.Context()); err != nil {
				t.Errorf("TestIndexNew(%s): retiring refused candidate %d: %v", test.name, i, err)
			}
		}
		if len(accepted) > 0 {
			first := accepted[0]
			hs := lookups(t.Context(), x, first.e.key, 4)
			if len(hs) != test.handles {
				t.Errorf("TestIndexNew(%s): lookups granted %d handles, want %d", test.name, len(hs), test.handles)
			}
			for i, h := range hs {
				if err := readable(h, first.content); err != nil {
					t.Errorf("TestIndexNew(%s): handle %d: %v", test.name, i, err)
				}
			}
			if err := closeHandles(hs); err != nil {
				t.Errorf("TestIndexNew(%s): closing the handles: %v", test.name, err)
			}
		}

		// The index alone evicts the entries that it accepted, so the test only observes their cleanup.
		if err := x.close(t.Context()); err != nil {
			t.Errorf("TestIndexNew(%s): close: %v", test.name, err)
		}
		for i, tn := range accepted {
			if err := tn.holds(t.Context(), false); err != nil {
				t.Errorf("TestIndexNew(%s): accepted entry %d after close: %v", test.name, i, err)
			}
		}
	}
}

// TestIndexOffer checks offers to an index of one or two places whose resident entry R has room for two handles. An
// accepted candidate is transferred: a lookup of its exact key then serves its own bytes beside R, and closing the
// index removes its file. Other bytes at R's location, and R's bytes at a literal location that only normalization
// would equate with R's, are keys of their own. A distinct candidate of R's exact key is an ordinary duplicate, even
// at the bound, that neither replaces R nor is touched. A new key at the bound, a done context, and a nil, zero,
// pinned or evicted candidate are refused, each with its own classification, as is R itself, which the index keeps
// owning and cleans up at its close. No refusal or duplicate transfers ownership: the index then still holds only R,
// which stays resident and readable throughout, and every distinct, nonzero candidate that the test owns and the index
// does not accept stays the test's, readable, charged and unpinned unless the test pinned or evicted it.
func TestIndexOffer(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// entries is the index's bound of entries, of which R takes one.
		entries int
		// target names the offered entry: "digest", other bytes at R's location; "location", R's bytes at clean;
		// "duplicate", a distinct entry of R's bytes at R's location; "resident", R itself; "pinned", other bytes with
		// a handle that the test holds; "evicted", other bytes that the test evicted first; "zero"; or "nil".
		target string
		// done passes a context that has ended: past its deadline if expired, and otherwise canceled.
		done    bool
		expired bool
		wantOK  bool
		wantErr bool
		// wantKind and wantPermanent are the error's kind and permanence, and wantWarn reports that it carries
		// warning-level log metadata rather than the default error level.
		wantKind      pb.ErrorKind
		wantPermanent bool
		wantWarn      bool
	}{
		{
			name:    "Success: other bytes at the resident's location",
			entries: 2,
			target:  "digest",
			wantOK:  true,
		},
		{
			name:    "Success: the resident's bytes at another literal location",
			entries: 2,
			target:  "location",
			wantOK:  true,
		},
		{
			name:    "Success: a duplicate of the resident's exact key",
			entries: 2,
			target:  "duplicate",
		},
		{
			name:    "Success: a duplicate at the entry bound",
			entries: 1,
			target:  "duplicate",
		},
		{
			name:     "Error: a new key at the entry bound",
			entries:  1,
			target:   "digest",
			wantErr:  true,
			wantKind: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED,
			wantWarn: true,
		},
		{
			name:     "Error: a canceled context",
			entries:  2,
			target:   "digest",
			done:     true,
			wantErr:  true,
			wantKind: pb.ErrorKind_ERROR_KIND_CANCELED,
		},
		{
			name:     "Error: an expired context",
			entries:  2,
			target:   "digest",
			done:     true,
			expired:  true,
			wantErr:  true,
			wantKind: pb.ErrorKind_ERROR_KIND_DEADLINE_EXCEEDED,
		},
		{
			name:          "Error: the resident entry itself",
			entries:       2,
			target:        "resident",
			wantErr:       true,
			wantKind:      pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT,
			wantPermanent: true,
		},
		{
			name:          "Error: an entry with an open handle",
			entries:       2,
			target:        "pinned",
			wantErr:       true,
			wantKind:      pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT,
			wantPermanent: true,
		},
		{
			name:          "Error: an evicted entry",
			entries:       2,
			target:        "evicted",
			wantErr:       true,
			wantKind:      pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT,
			wantPermanent: true,
		},
		{
			name:          "Error: a zero entry",
			entries:       2,
			target:        "zero",
			wantErr:       true,
			wantKind:      pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT,
			wantPermanent: true,
		},
		{
			name:          "Error: a nil entry",
			entries:       2,
			target:        "nil",
			wantErr:       true,
			wantKind:      pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT,
			wantPermanent: true,
		},
	}
	for _, test := range tests {
		x, err := newIndex(t.Context(), indexArgs{Entries: test.entries, Handles: 4})
		if err != nil {
			t.Fatalf("TestIndexOffer(%s): newIndex: %v", test.name, err)
		}
		r := newTenant(t, 'r', 2)
		if ok, err := x.offer(t.Context(), r.e); !ok || err != nil {
			t.Fatalf("TestIndexOffer(%s): offering R got %t, %v", test.name, ok, err)
		}
		var (
			// c is the candidate's tenant when the candidate is a distinct entry that the test owns.
			c tenant
			// e is the offered entry.
			e *entry
			// h is the test's own handle of a pinned candidate.
			h Handle
		)
		switch test.target {
		case "digest":
			c = newTenant(t, 'd', 2)
		case "location":
			c = tenantAt(t, 'r', 2, clean)
		case "duplicate":
			c = newTenant(t, 'r', 2)
		case "pinned":
			c = newTenant(t, 'p', 2)
			if h, err = c.e.acquire(t.Context()); err != nil {
				t.Fatalf("TestIndexOffer(%s): pinning the candidate: %v", test.name, err)
			}
		case "evicted":
			c = newTenant(t, 'v', 2)
			if err := c.e.evict(t.Context()); err != nil {
				t.Fatalf("TestIndexOffer(%s): evicting the candidate: %v", test.name, err)
			}
		case "resident":
			e = r.e
		case "zero":
			e = &entry{}
		}
		if c.e != nil {
			e = c.e
		}
		ctx := t.Context()
		if test.done {
			ctx = ended(ctx, test.expired)
		}

		ok, err := x.offer(ctx, e)
		if ok != test.wantOK || (err != nil) != test.wantErr {
			t.Errorf("TestIndexOffer(%s): got %t, err == %v, want %t, wantErr == %t", test.name, ok, err, test.wantOK, test.wantErr)
		}
		// A caller's retry loop retries a full index and a call whose context ended, but stops on a candidate that no
		// retry makes offerable. No refusal or duplicate transfers ownership: R stays the index's, which the caller
		// must not evict, and a nonzero candidate that the test owns stays the test's to evict.
		if test.wantErr {
			if err := classified(err, test.wantKind, test.wantPermanent, test.wantWarn); err != nil {
				t.Errorf("TestIndexOffer(%s): %v", test.name, err)
			}
		}

		// R stays resident and readable whatever the offer: a duplicate never replaces it.
		if err := served(t.Context(), x, r); err != nil {
			t.Errorf("TestIndexOffer(%s): R: %v", test.name, err)
		}
		wantLive := 1
		if ok {
			wantLive = 2
		}
		if live, pending := census(x); live != wantLive || pending != 0 {
			t.Errorf("TestIndexOffer(%s): the index holds %d resident and %d retired entries, want %d and 0",
				test.name, live, pending, wantLive)
		}
		switch {
		case c.e != nil && ok:
			if err := served(t.Context(), x, c); err != nil {
				t.Errorf("TestIndexOffer(%s): the accepted candidate: %v", test.name, err)
			}
		case c.e != nil:
			wantPins := 0
			if h != nil {
				wantPins = 1
			}
			if pins, evicted := pinned(c.e); pins != wantPins || evicted != (test.target == "evicted") {
				t.Errorf("TestIndexOffer(%s): the candidate holds %d pins and evicted == %t, want %d and %t",
					test.name, pins, evicted, wantPins, test.target == "evicted")
			}
			if err := c.holds(t.Context(), test.target != "evicted"); err != nil {
				t.Errorf("TestIndexOffer(%s): the candidate: %v", test.name, err)
			}
		}
		if h != nil {
			if err := errors.Join(readable(h, c.content), h.Close()); err != nil {
				t.Errorf("TestIndexOffer(%s): the candidate's handle: %v", test.name, err)
			}
		}
		if c.e != nil && !ok {
			if err := c.retire(t.Context()); err != nil {
				t.Errorf("TestIndexOffer(%s): retiring the candidate: %v", test.name, err)
			}
		}

		if err := x.close(t.Context()); err != nil {
			t.Errorf("TestIndexOffer(%s): close: %v", test.name, err)
		}
		if err := r.holds(t.Context(), false); err != nil {
			t.Errorf("TestIndexOffer(%s): R after close: %v", test.name, err)
		}
		if c.e != nil && ok {
			if err := c.holds(t.Context(), false); err != nil {
				t.Errorf("TestIndexOffer(%s): the accepted candidate after close: %v", test.name, err)
			}
		}
	}
}

// TestIndexLookup checks lookups in an index of three handles whose resident entries are A, with room for one handle,
// and B, with room for four. A hit of A's exact key grants a handle that pins A and reads A's bytes, through the
// index's budget, whose slots handles of both entries share. Other bytes at A's location, the all-zero digest and A's
// bytes at a literal location that only normalization would equate with A's are local misses, even against a full
// budget, and take no slot. A's own bound and a full budget each refuse with a retryable, warning-level exhaustion,
// and a key without a location and a done context, even for a missing key, are refused rather than missed. Every
// refusal returns no handle and leaves exactly the free slots that lookups of B then take, and once every handle is
// closed the budget grants all three slots again.
func TestIndexLookup(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// heldA and heldB are the counts of handles of A and B that the test holds before the tested lookup.
		heldA int
		heldB int
		// target names the looked-up key: "a", A's; "absent", A's location with another digest; "zero", A's location
		// with the all-zero digest; "clean", A's digest at clean; or "empty", A's digest without a location.
		target string
		// done passes a context that has ended: past its deadline if expired, and otherwise canceled.
		done    bool
		expired bool
		wantHit bool
		wantErr bool
		// wantKind and wantPermanent are the error's kind and permanence, and wantWarn reports that it carries
		// warning-level log metadata rather than the default error level.
		wantKind      pb.ErrorKind
		wantPermanent bool
		wantWarn      bool
		// wantFree is the count of handles that lookups of B then grant.
		wantFree int
	}{
		{
			name:     "Success: a hit with free slots",
			target:   "a",
			wantHit:  true,
			wantFree: 2,
		},
		{
			name:     "Success: a hit in the last free slot, beside handles of another entry",
			heldB:    2,
			target:   "a",
			wantHit:  true,
			wantFree: 0,
		},
		{
			name:     "Success: a miss of other bytes at the same location",
			target:   "absent",
			wantFree: 3,
		},
		{
			name:     "Success: a miss of the all-zero digest",
			target:   "zero",
			wantFree: 3,
		},
		{
			name:     "Success: a miss of the same bytes at another literal location",
			target:   "clean",
			wantFree: 3,
		},
		{
			name:     "Success: a miss against a full budget",
			heldB:    3,
			target:   "absent",
			wantFree: 0,
		},
		{
			name:     "Error: an entry that holds its own bound of handles",
			heldA:    1,
			target:   "a",
			wantErr:  true,
			wantKind: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED,
			wantWarn: true,
			wantFree: 2,
		},
		{
			name:     "Error: a full budget",
			heldB:    3,
			target:   "a",
			wantErr:  true,
			wantKind: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED,
			wantWarn: true,
			wantFree: 0,
		},
		{
			name:          "Error: a key without a location",
			target:        "empty",
			wantErr:       true,
			wantKind:      pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT,
			wantPermanent: true,
			wantFree:      3,
		},
		{
			name:     "Error: a canceled context",
			target:   "a",
			done:     true,
			wantErr:  true,
			wantKind: pb.ErrorKind_ERROR_KIND_CANCELED,
			wantFree: 3,
		},
		{
			name:     "Error: an expired context",
			target:   "a",
			done:     true,
			expired:  true,
			wantErr:  true,
			wantKind: pb.ErrorKind_ERROR_KIND_DEADLINE_EXCEEDED,
			wantFree: 3,
		},
		{
			name:     "Error: a canceled context for a missing key",
			target:   "absent",
			done:     true,
			wantErr:  true,
			wantKind: pb.ErrorKind_ERROR_KIND_CANCELED,
			wantFree: 3,
		},
	}
	for _, test := range tests {
		x, err := newIndex(t.Context(), indexArgs{Entries: 3, Handles: 3})
		if err != nil {
			t.Fatalf("TestIndexLookup(%s): newIndex: %v", test.name, err)
		}
		a, b := newTenant(t, 'a', 1), newTenant(t, 'b', 4)
		for _, tn := range []tenant{a, b} {
			if ok, err := x.offer(t.Context(), tn.e); !ok || err != nil {
				t.Fatalf("TestIndexLookup(%s): offering an entry got %t, %v", test.name, ok, err)
			}
		}
		held := slices.Concat(lookups(t.Context(), x, a.e.key, test.heldA), lookups(t.Context(), x, b.e.key, test.heldB))
		if len(held) != test.heldA+test.heldB {
			t.Fatalf("TestIndexLookup(%s): holding handles got %d, want %d", test.name, len(held), test.heldA+test.heldB)
		}
		wants := slices.Concat(slices.Repeat([][]byte{a.content}, test.heldA), slices.Repeat([][]byte{b.content}, test.heldB))
		digest := a.e.key.Digest()
		other := digest
		other[0] ^= 1
		var key model.ObjectKey
		switch test.target {
		case "a":
			key = a.e.key
		case "absent":
			key = model.NewObjectKey(location, other)
		case "zero":
			key = model.NewObjectKey(location, model.Digest{})
		case "clean":
			key = model.NewObjectKey(clean, digest)
		case "empty":
			key = model.NewObjectKey("", digest)
		}
		ctx := t.Context()
		if test.done {
			ctx = ended(ctx, test.expired)
		}

		h, err := x.lookup(ctx, key)
		if (h != nil) != test.wantHit || (err != nil) != test.wantErr {
			t.Errorf("TestIndexLookup(%s): got a handle == %t, err == %v, want a handle == %t, wantErr == %t",
				test.name, h != nil, err, test.wantHit, test.wantErr)
		}
		// Only a nil error with the nil Handle is a miss, on which a caller fetches the object; a caller's retry loop
		// retries either exhaustion and a call whose context ended, but stops on a key that is never valid.
		if test.wantErr {
			if err := classified(err, test.wantKind, test.wantPermanent, test.wantWarn); err != nil {
				t.Errorf("TestIndexLookup(%s): %v", test.name, err)
			}
		}
		if h != nil {
			held, wants = append(held, h), append(wants, a.content)
		}
		wantPins := test.heldA
		if test.wantHit {
			wantPins++
		}
		if pins, _ := pinned(a.e); pins != wantPins {
			t.Errorf("TestIndexLookup(%s): A holds %d pins, want %d", test.name, pins, wantPins)
		}

		// A miss and a refusal hold no slot, so exactly the free slots remain for B.
		free := lookups(t.Context(), x, b.e.key, 4)
		if len(free) != test.wantFree {
			t.Errorf("TestIndexLookup(%s): lookups of B then granted %d handles, want %d", test.name, len(free), test.wantFree)
		}
		held = append(held, free...)
		for range free {
			wants = append(wants, b.content)
		}
		for i, o := range held {
			if err := readable(o, wants[i]); err != nil {
				t.Errorf("TestIndexLookup(%s): handle %d: %v", test.name, i, err)
			}
		}
		if err := closeHandles(held); err != nil {
			t.Errorf("TestIndexLookup(%s): closing the handles: %v", test.name, err)
		}
		// Each first Close released its slot, so the budget grants all of its slots again.
		again := lookups(t.Context(), x, b.e.key, 4)
		if len(again) != 3 {
			t.Errorf("TestIndexLookup(%s): after every Close, lookups of B granted %d handles, want 3", test.name, len(again))
		}
		if err := closeHandles(again); err != nil {
			t.Errorf("TestIndexLookup(%s): closing the later handles: %v", test.name, err)
		}

		if err := x.close(t.Context()); err != nil {
			t.Errorf("TestIndexLookup(%s): close: %v", test.name, err)
		}
		for _, tn := range []tenant{a, b} {
			if err := tn.holds(t.Context(), false); err != nil {
				t.Errorf("TestIndexLookup(%s): after close: %v", test.name, err)
			}
		}
	}
}

// TestIndexUnusable checks that every method of a nil or zero index fails with a permanent InvalidArgument error rather
// than reporting an acceptance, a miss or a cleanup, and that an eviction by a key without a location is refused in
// the same way, each without effect on a live index's resident entry R or on a candidate C that the test owns. On the
// same fixture, the live index serves R, finds nothing to evict under C's key and reaps nothing.
func TestIndexUnusable(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// receiver names the index called: "nil", "zero" or "live", the index whose resident entry is R.
		receiver string
		// op names the method called: "offer" of C, "lookup" or "evict" of key, "reap" or "close".
		op string
		// key names the key of a lookup or eviction: "resident", R's; "absent", C's; or "empty", R's digest without a
		// location.
		key     string
		wantHit bool
		wantErr bool
	}{
		{
			name:     "Success: a lookup of the resident entry",
			receiver: "live",
			op:       "lookup",
			key:      "resident",
			wantHit:  true,
		},
		{
			name:     "Success: an eviction of an absent key",
			receiver: "live",
			op:       "evict",
			key:      "absent",
		},
		{
			name:     "Success: a reap with nothing retired",
			receiver: "live",
			op:       "reap",
		},
		{
			name:     "Error: an eviction by a key without a location",
			receiver: "live",
			op:       "evict",
			key:      "empty",
			wantErr:  true,
		},
		{
			name:     "Error: an offer to a nil index",
			receiver: "nil",
			op:       "offer",
			wantErr:  true,
		},
		{
			name:     "Error: a lookup in a nil index",
			receiver: "nil",
			op:       "lookup",
			key:      "resident",
			wantErr:  true,
		},
		{
			name:     "Error: an eviction from a nil index",
			receiver: "nil",
			op:       "evict",
			key:      "resident",
			wantErr:  true,
		},
		{
			name:     "Error: a reap of a nil index",
			receiver: "nil",
			op:       "reap",
			wantErr:  true,
		},
		{
			name:     "Error: a close of a nil index",
			receiver: "nil",
			op:       "close",
			wantErr:  true,
		},
		{
			name:     "Error: an offer to a zero index",
			receiver: "zero",
			op:       "offer",
			wantErr:  true,
		},
		{
			name:     "Error: a lookup in a zero index",
			receiver: "zero",
			op:       "lookup",
			key:      "resident",
			wantErr:  true,
		},
		{
			name:     "Error: an eviction from a zero index",
			receiver: "zero",
			op:       "evict",
			key:      "resident",
			wantErr:  true,
		},
		{
			name:     "Error: a reap of a zero index",
			receiver: "zero",
			op:       "reap",
			wantErr:  true,
		},
		{
			name:     "Error: a close of a zero index",
			receiver: "zero",
			op:       "close",
			wantErr:  true,
		},
	}
	for _, test := range tests {
		x, err := newIndex(t.Context(), indexArgs{Entries: 2, Handles: 2})
		if err != nil {
			t.Fatalf("TestIndexUnusable(%s): newIndex: %v", test.name, err)
		}
		r, c := newTenant(t, 'r', 2), newTenant(t, 'c', 2)
		if ok, err := x.offer(t.Context(), r.e); !ok || err != nil {
			t.Fatalf("TestIndexUnusable(%s): offering R got %t, %v", test.name, ok, err)
		}
		var recv *index
		switch test.receiver {
		case "zero":
			recv = &index{}
		case "live":
			recv = x
		}
		var key model.ObjectKey
		switch test.key {
		case "resident":
			key = r.e.key
		case "absent":
			key = c.e.key
		case "empty":
			key = model.NewObjectKey("", r.e.key.Digest())
		}

		var (
			ok bool
			h  Handle
		)
		switch test.op {
		case "offer":
			ok, err = recv.offer(t.Context(), c.e)
		case "lookup":
			h, err = recv.lookup(t.Context(), key)
		case "evict":
			err = recv.evict(t.Context(), key)
		case "reap":
			err = recv.reap(t.Context())
		case "close":
			err = recv.close(t.Context())
		}
		if ok || (h != nil) != test.wantHit || (err != nil) != test.wantErr {
			t.Errorf("TestIndexUnusable(%s): got %t, a handle == %t, err == %v, want false, a handle == %t, wantErr == %t",
				test.name, ok, h != nil, err, test.wantHit, test.wantErr)
		}
		// No retry makes an index that newIndex did not return, or a key without a location, usable, so a retry loop
		// stops; neither is a miss, on which a caller would fetch, nor a cleanup, on which it would release a Scope.
		if test.wantErr {
			if err := classified(err, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, true, false); err != nil {
				t.Errorf("TestIndexUnusable(%s): %v", test.name, err)
			}
		}
		if h != nil {
			if err := errors.Join(readable(h, r.content), h.Close()); err != nil {
				t.Errorf("TestIndexUnusable(%s): the handle: %v", test.name, err)
			}
		}

		// Nothing changed: R is still resident and readable, and C is still the test's, unpinned and charged.
		if err := served(t.Context(), x, r); err != nil {
			t.Errorf("TestIndexUnusable(%s): R: %v", test.name, err)
		}
		if live, pending := census(x); live != 1 || pending != 0 {
			t.Errorf("TestIndexUnusable(%s): the index holds %d resident and %d retired entries, want 1 and 0", test.name, live, pending)
		}
		if pins, evicted := pinned(c.e); pins != 0 || evicted {
			t.Errorf("TestIndexUnusable(%s): C holds %d pins and evicted == %t, want 0 and false", test.name, pins, evicted)
		}
		if err := c.holds(t.Context(), true); err != nil {
			t.Errorf("TestIndexUnusable(%s): C: %v", test.name, err)
		}
		if !ok {
			if err := c.retire(t.Context()); err != nil {
				t.Errorf("TestIndexUnusable(%s): retiring C: %v", test.name, err)
			}
		}
		if err := x.close(t.Context()); err != nil {
			t.Errorf("TestIndexUnusable(%s): close: %v", test.name, err)
		}
		if err := r.holds(t.Context(), false); err != nil {
			t.Errorf("TestIndexUnusable(%s): R after close: %v", test.name, err)
		}
	}
}

// TestIndexEvict checks the eviction, from an index of two places, of a resident entry A with room for two handles,
// possibly while the test holds a handle h of A that the index granted and while A's backing refuses a given count of
// cleanups. The eviction detaches A at once: a lookup of A's key then misses, a repeated eviction neither finds nor
// retries A, and a new entry A2 of A's exact key is accepted and served, while h keeps reading A's bytes. The index
// keeps owning A, and A keeps its place, until the index observes that A's cleanup has succeeded: while h pins A, while
// its cleanup is refused and even once h's Close has cleaned A's file up, an offer of another entry B is refused as the
// index is full. The eviction, h's Close and a reap each return a refused cleanup unchanged, and a reap that retries it
// until it succeeds removes A's file, credits its charge back and frees A's place for B, while A2, with its own file
// and charge, stays resident through all of A's retirement and is cleaned up only by the index's close.
func TestIndexEvict(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// pinned holds h, a handle of A that the index granted, through the eviction.
		pinned bool
		// refusals is the count of A's cleanups that A's backing refuses.
		refusals int
		// wantEvictErr and wantCloseErr report that the eviction and h's first Close return a refused cleanup.
		wantEvictErr bool
		wantCloseErr bool
		// wantReapErrs is the count of reaps that return a refused cleanup before one returns nil.
		wantReapErrs int
	}{
		{
			name: "Success: an entry without a handle",
		},
		{
			name:   "Success: an entry with a handle",
			pinned: true,
		},
		{
			name:         "Error: a refused cleanup of an entry without a handle",
			refusals:     1,
			wantEvictErr: true,
		},
		{
			name:         "Error: refused cleanups of an entry with a handle",
			pinned:       true,
			refusals:     2,
			wantCloseErr: true,
			wantReapErrs: 1,
		},
	}
	for _, test := range tests {
		x, err := newIndex(t.Context(), indexArgs{Entries: 2, Handles: 4})
		if err != nil {
			t.Fatalf("TestIndexEvict(%s): newIndex: %v", test.name, err)
		}
		a, a2, b := newTenant(t, 'a', 2), newTenant(t, 'a', 2), newTenant(t, 'b', 2)
		fb := install(a.e)
		fb.refusals = test.refusals
		if ok, err := x.offer(t.Context(), a.e); !ok || err != nil {
			t.Fatalf("TestIndexEvict(%s): offering A got %t, %v", test.name, ok, err)
		}
		var h Handle
		if test.pinned {
			if h, err = x.lookup(t.Context(), a.e.key); h == nil || err != nil {
				t.Fatalf("TestIndexEvict(%s): looking A up got a handle == %t, %v", test.name, h != nil, err)
			}
		}
		// retained reports that A keeps its place once evicted, because h pins it or its cleanup is refused.
		retained, pending := test.pinned || test.refusals > 0, 0
		if retained {
			pending = 1
		}
		// accepted reports that the index has accepted B, which the index alone may then evict.
		accepted := false
		// offerB offers B unless the index has already accepted it and checks that the offer is accepted exactly if
		// wantOK, and otherwise refused as a full index.
		offerB := func(when string, wantOK bool) {
			if accepted {
				return
			}
			ok, err := x.offer(t.Context(), b.e)
			accepted = ok
			if ok != wantOK || (ok && err != nil) {
				t.Errorf("TestIndexEvict(%s): %s, offering B got %t, %v, want %t", test.name, when, ok, err, wantOK)
				return
			}
			// A caller's retry loop retries a full index's refusal once a reap has freed a place.
			if !ok {
				if err := classified(err, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED, false, true); err != nil {
					t.Errorf("TestIndexEvict(%s): %s, offering B: %v", test.name, when, err)
				}
			}
		}

		err = x.evict(t.Context(), a.e.key)
		if (err != nil) != test.wantEvictErr {
			t.Errorf("TestIndexEvict(%s): evict got err == %v, wantErr == %t", test.name, err, test.wantEvictErr)
		}
		if test.wantEvictErr {
			if err := cleanupRefused(err); err != nil {
				t.Errorf("TestIndexEvict(%s): evict: %v", test.name, err)
			}
		}
		attempts := fb.attempts
		if err := missed(t.Context(), x, a.e.key); err != nil {
			t.Errorf("TestIndexEvict(%s): after the eviction: %v", test.name, err)
		}
		// A is no longer resident, so a repeated eviction finds nothing and does not retry A's cleanup.
		if err := x.evict(t.Context(), a.e.key); err != nil || fb.attempts != attempts {
			t.Errorf("TestIndexEvict(%s): a repeated eviction got err == %v after %d more cleanups of A, want nil after none",
				test.name, err, fb.attempts-attempts)
		}
		if ok, err := x.offer(t.Context(), a2.e); !ok || err != nil {
			t.Errorf("TestIndexEvict(%s): offering A2 got %t, %v, want true and no error", test.name, ok, err)
		}
		if err := served(t.Context(), x, a2); err != nil {
			t.Errorf("TestIndexEvict(%s): A2: %v", test.name, err)
		}
		if h != nil {
			if err := readable(h, a.content); err != nil {
				t.Errorf("TestIndexEvict(%s): h after the eviction: %v", test.name, err)
			}
		}
		if err := a.holds(t.Context(), retained); err != nil {
			t.Errorf("TestIndexEvict(%s): A after the eviction: %v", test.name, err)
		}
		offerB("beside A2 and the evicted A", !retained)

		if h != nil {
			err := h.Close()
			if (err != nil) != test.wantCloseErr {
				t.Errorf("TestIndexEvict(%s): h's Close got err == %v, wantErr == %t", test.name, err, test.wantCloseErr)
			}
			if test.wantCloseErr {
				if err := cleanupRefused(err); err != nil {
					t.Errorf("TestIndexEvict(%s): h's Close: %v", test.name, err)
				}
			}
		}
		// h's Close may clean A's file up, but only the index's own observation of that frees A's place.
		if err := a.holds(t.Context(), test.refusals > 0); err != nil {
			t.Errorf("TestIndexEvict(%s): A after h's Close: %v", test.name, err)
		}
		if _, got := census(x); got != pending {
			t.Errorf("TestIndexEvict(%s): after h's Close, the index holds %d retired entries, want %d", test.name, got, pending)
		}
		offerB("after h's Close", !retained)

		for i := range test.wantReapErrs {
			if err := cleanupRefused(x.reap(t.Context())); err != nil {
				t.Errorf("TestIndexEvict(%s): reap %d: %v", test.name, i, err)
			}
		}
		if err := x.reap(t.Context()); err != nil {
			t.Errorf("TestIndexEvict(%s): the last reap: %v", test.name, err)
		}
		if err := a.holds(t.Context(), false); err != nil {
			t.Errorf("TestIndexEvict(%s): A after the reaps: %v", test.name, err)
		}
		if _, got := census(x); got != 0 {
			t.Errorf("TestIndexEvict(%s): after the reaps, the index holds %d retired entries, want 0", test.name, got)
		}
		offerB("after the reaps", true)
		// A2 survived A's whole retirement under A's key, with its own file and charge.
		if err := served(t.Context(), x, a2); err != nil {
			t.Errorf("TestIndexEvict(%s): A2 after the reaps: %v", test.name, err)
		}
		if err := a2.holds(t.Context(), true); err != nil {
			t.Errorf("TestIndexEvict(%s): A2 after the reaps: %v", test.name, err)
		}
		if accepted {
			if err := served(t.Context(), x, b); err != nil {
				t.Errorf("TestIndexEvict(%s): B: %v", test.name, err)
			}
		}

		if err := x.close(t.Context()); err != nil {
			t.Errorf("TestIndexEvict(%s): close: %v", test.name, err)
		}
		if err := a2.holds(t.Context(), false); err != nil {
			t.Errorf("TestIndexEvict(%s): A2 after close: %v", test.name, err)
		}
		if accepted {
			if err := b.holds(t.Context(), false); err != nil {
				t.Errorf("TestIndexEvict(%s): B after close: %v", test.name, err)
			}
		} else if err := b.retire(t.Context()); err != nil {
			t.Errorf("TestIndexEvict(%s): retiring B: %v", test.name, err)
		}
		// Every refused cleanup and the one that succeeded reached A's backing, which only that one closed.
		if fb.attempts != 1+test.refusals || fb.closes != 1 {
			t.Errorf("TestIndexEvict(%s): got %d cleanups through to A's File of %d attempts, want 1 of %d",
				test.name, fb.closes, fb.attempts, 1+test.refusals)
		}
	}
}

// TestIndexClose checks the close of an index of three places whose resident entries are A and B, each with room for
// two handles, possibly while the test holds a handle h of A, while B's backing refuses a cleanup, or under a canceled
// context. The first close refuses every later offer, even of a fresh candidate C, which stays the test's, and every
// lookup, rather than missing, and leaves nothing to evict, while h keeps reading. It cleans up, despite the canceled
// context, every entry that no handle pins and whose cleanup is not refused, and it returns a refused cleanup
// unchanged, which takes precedence, and otherwise a retryable, warning-level TemporaryUnavailable error while h pins
// A. Once h is closed, a repeated close retries and observes every pending cleanup, removing every file and crediting
// every charge back, and a further close returns nil, cleaning nothing again and never reopening the index.
func TestIndexClose(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// pinned holds h, a handle of A that the index granted, through the first close.
		pinned bool
		// refusals is the count of B's cleanups that B's backing refuses.
		refusals int
		// done passes the first close a canceled context.
		done bool
		// want names the first close's result: "nil"; "pending", the error of an entry that h pins; or "refused", B's
		// refused cleanup.
		want string
	}{
		{
			name: "Success: entries without handles",
			want: "nil",
		},
		{
			name: "Success: entries without handles under a canceled context",
			done: true,
			want: "nil",
		},
		{
			name:   "Error: an entry with a handle",
			pinned: true,
			want:   "pending",
		},
		{
			name:     "Error: a refused cleanup",
			refusals: 1,
			want:     "refused",
		},
		{
			name:     "Error: a refused cleanup beside an entry with a handle",
			pinned:   true,
			refusals: 1,
			want:     "refused",
		},
	}
	for _, test := range tests {
		x, err := newIndex(t.Context(), indexArgs{Entries: 3, Handles: 4})
		if err != nil {
			t.Fatalf("TestIndexClose(%s): newIndex: %v", test.name, err)
		}
		a, b, c := newTenant(t, 'a', 2), newTenant(t, 'b', 2), newTenant(t, 'c', 2)
		fb := install(b.e)
		fb.refusals = test.refusals
		for _, tn := range []tenant{a, b} {
			if ok, err := x.offer(t.Context(), tn.e); !ok || err != nil {
				t.Fatalf("TestIndexClose(%s): offering an entry got %t, %v", test.name, ok, err)
			}
		}
		var h Handle
		if test.pinned {
			if h, err = x.lookup(t.Context(), a.e.key); h == nil || err != nil {
				t.Fatalf("TestIndexClose(%s): looking A up got a handle == %t, %v", test.name, h != nil, err)
			}
		}
		ctx := t.Context()
		if test.done {
			ctx = ended(ctx, false)
		}

		err = x.close(ctx)
		switch test.want {
		case "nil":
			if err != nil {
				t.Errorf("TestIndexClose(%s): close got err == %v, want nil", test.name, err)
			}
		case "pending":
			// A caller retries close once it has closed its handles: this is no cleanup failure, so it must not carry
			// one's cause.
			if errors.Is(err, busy) {
				t.Errorf("TestIndexClose(%s): close got err == %v, want no refused cleanup", test.name, err)
			}
			if err := classified(err, pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, false, true); err != nil {
				t.Errorf("TestIndexClose(%s): close: %v", test.name, err)
			}
		case "refused":
			if err := cleanupRefused(err); err != nil {
				t.Errorf("TestIndexClose(%s): close: %v", test.name, err)
			}
		}
		// A closed index refuses C and a lookup permanently, so a caller neither retries them nor fetches on a false
		// miss, and the test still owns C.
		ok, err := x.offer(t.Context(), c.e)
		if ok {
			t.Errorf("TestIndexClose(%s): a closed index accepted C", test.name)
		}
		if err := classified(err, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, true, false); err != nil {
			t.Errorf("TestIndexClose(%s): offering C after close: %v", test.name, err)
		}
		got, err := x.lookup(t.Context(), a.e.key)
		if got != nil {
			t.Errorf("TestIndexClose(%s): a closed index granted a handle: %v", test.name, got.Close())
		}
		if err := classified(err, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, true, false); err != nil {
			t.Errorf("TestIndexClose(%s): a lookup after close: %v", test.name, err)
		}
		if err := x.evict(t.Context(), a.e.key); err != nil {
			t.Errorf("TestIndexClose(%s): an eviction after close: %v", test.name, err)
		}
		if h != nil {
			if err := readable(h, a.content); err != nil {
				t.Errorf("TestIndexClose(%s): h after close: %v", test.name, err)
			}
		}
		if err := a.holds(t.Context(), test.pinned); err != nil {
			t.Errorf("TestIndexClose(%s): A after close: %v", test.name, err)
		}
		if err := b.holds(t.Context(), test.refusals > 0); err != nil {
			t.Errorf("TestIndexClose(%s): B after close: %v", test.name, err)
		}

		if h != nil {
			if err := h.Close(); err != nil {
				t.Errorf("TestIndexClose(%s): h's Close: %v", test.name, err)
			}
		}
		if err := x.close(t.Context()); err != nil {
			t.Errorf("TestIndexClose(%s): a repeated close: %v", test.name, err)
		}
		for _, tn := range []tenant{a, b} {
			if err := tn.holds(t.Context(), false); err != nil {
				t.Errorf("TestIndexClose(%s): after a repeated close: %v", test.name, err)
			}
		}
		if live, pending := census(x); live != 0 || pending != 0 {
			t.Errorf("TestIndexClose(%s): the index holds %d resident and %d retired entries, want none", test.name, live, pending)
		}
		attempts := fb.attempts
		if err := x.close(t.Context()); err != nil || fb.attempts != attempts {
			t.Errorf("TestIndexClose(%s): a further close got err == %v after %d more cleanups of B, want nil after none",
				test.name, err, fb.attempts-attempts)
		}
		if fb.attempts != 1+test.refusals || fb.closes != 1 {
			t.Errorf("TestIndexClose(%s): got %d cleanups through to B's File of %d attempts, want 1 of %d",
				test.name, fb.closes, fb.attempts, 1+test.refusals)
		}
		taken, err := x.offer(t.Context(), c.e)
		if taken {
			t.Errorf("TestIndexClose(%s): an index closed again accepted C", test.name)
		}
		if err := classified(err, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, true, false); err != nil {
			t.Errorf("TestIndexClose(%s): offering C after a repeated close: %v", test.name, err)
		}
		if !ok && !taken {
			if err := c.retire(t.Context()); err != nil {
				t.Errorf("TestIndexClose(%s): retiring C: %v", test.name, err)
			}
		}
	}
}

// TestIndexConcurrent checks that a cleanup of an evicted entry A, actually entered at A's backing and held there while
// the eviction of A's key runs it, blocks no other operation of the index. Beside it, the index accepts a new entry N,
// of A's key or of another, a lookup of N's key serves N's bytes, a lookup of a resident entry D serves D's bytes, an
// earlier handle of D still reads, and A keeps its file, its charge and its place. Once the cleanup is released, the
// eviction returns nil, A's backing has been closed exactly once and the index has observed it and freed A's place,
// A's key serves N exactly when N has A's key and otherwise misses, and closing the index removes every remaining file.
func TestIndexConcurrent(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// same gives N A's exact key rather than another.
		same bool
	}{
		{
			name: "Success: a new entry of the held entry's key",
			same: true,
		},
		{
			name: "Success: a new entry of another key",
		},
	}
	for _, test := range tests {
		x, err := newIndex(t.Context(), indexArgs{Entries: 3, Handles: 4})
		if err != nil {
			t.Fatalf("TestIndexConcurrent(%s): newIndex: %v", test.name, err)
		}
		seed := byte('n')
		if test.same {
			seed = 'a'
		}
		d, a, n := newTenant(t, 'd', 2), newTenant(t, 'a', 2), newTenant(t, seed, 2)
		fb := install(a.e)
		entered, proceed, finished := make(chan struct{}, 1), make(chan struct{}), make(chan struct{}, 1)
		fb.gate, fb.entered, fb.proceed = "close", entered, proceed
		for _, tn := range []tenant{d, a} {
			if ok, err := x.offer(t.Context(), tn.e); !ok || err != nil {
				t.Fatalf("TestIndexConcurrent(%s): offering an entry got %t, %v", test.name, ok, err)
			}
		}
		hd, err := x.lookup(t.Context(), d.e.key)
		if hd == nil || err != nil {
			t.Fatalf("TestIndexConcurrent(%s): looking D up got a handle == %t, %v", test.name, hd != nil, err)
		}
		var (
			evictErr, besideErr error
			// accepted reports that the index accepted N, which the index alone may then evict.
			accepted bool
		)

		// From the first launch until proceed is closed and Wait returns, nothing may stop the test: the held cleanup
		// would never finish.
		g := context.Pool(t.Context()).Default().Group()
		g.Go(t.Context(), func(ctx context.Context) error {
			evictErr = x.evict(ctx, a.e.key)
			return nil
		})
		if err := signaled(t.Context(), entered); err != nil {
			t.Errorf("TestIndexConcurrent(%s): the eviction's cleanup never reached A's backing: %v", test.name, err)
		} else {
			// The held cleanup holds A's lock, so nothing beside it touches A's entry.
			g.Go(t.Context(), func(ctx context.Context) error {
				var errs []error
				ok, err := x.offer(ctx, n.e)
				accepted = ok
				if !ok || err != nil {
					errs = append(errs, fmt.Errorf("offering N got %t, %v, want true and no error", ok, err))
				} else {
					errs = append(errs, served(ctx, x, n))
				}
				errs = append(errs, readable(hd, d.content), served(ctx, x, d), a.holds(ctx, true))
				if live, pending := census(x); live != 2 || pending != 1 {
					errs = append(errs, fmt.Errorf("the index holds %d resident and %d retired entries, want 2 and 1", live, pending))
				}
				besideErr = errors.Join(errs...)
				finished <- struct{}{}
				return nil
			})
			if err := signaled(t.Context(), finished); err != nil {
				t.Errorf("TestIndexConcurrent(%s): the operations beside the held cleanup did not finish: %v", test.name, err)
			}
		}
		close(proceed)
		if err := g.Wait(t.Context()); err != nil {
			t.Errorf("TestIndexConcurrent(%s): %v", test.name, err)
		}

		if evictErr != nil {
			t.Errorf("TestIndexConcurrent(%s): evict: %v", test.name, evictErr)
		}
		if besideErr != nil {
			t.Errorf("TestIndexConcurrent(%s): beside the held cleanup: %v", test.name, besideErr)
		}
		if fb.attempts != 1 || fb.closes != 1 {
			t.Errorf("TestIndexConcurrent(%s): got %d cleanups through to A's File of %d attempts, want 1 of 1",
				test.name, fb.closes, fb.attempts)
		}
		if err := a.holds(t.Context(), false); err != nil {
			t.Errorf("TestIndexConcurrent(%s): A after the join: %v", test.name, err)
		}
		if _, pending := census(x); pending != 0 {
			t.Errorf("TestIndexConcurrent(%s): after the join, the index holds %d retired entries, want 0", test.name, pending)
		}
		// A's retirement removed no newer entry of its key: a lookup of A's key serves N exactly when N has that key.
		if test.same && accepted {
			err = served(t.Context(), x, n)
		} else {
			err = missed(t.Context(), x, a.e.key)
		}
		if err != nil {
			t.Errorf("TestIndexConcurrent(%s): A's key after the join: %v", test.name, err)
		}

		if err := hd.Close(); err != nil {
			t.Errorf("TestIndexConcurrent(%s): closing D's handle: %v", test.name, err)
		}
		if err := x.close(t.Context()); err != nil {
			t.Errorf("TestIndexConcurrent(%s): close: %v", test.name, err)
		}
		if !accepted {
			if err := n.retire(t.Context()); err != nil {
				t.Errorf("TestIndexConcurrent(%s): retiring N: %v", test.name, err)
			}
		}
		for _, tn := range []tenant{d, n} {
			if err := tn.holds(t.Context(), false); err != nil {
				t.Errorf("TestIndexConcurrent(%s): after close: %v", test.name, err)
			}
		}
	}
}
