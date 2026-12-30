package catalog_test

import (
	"fmt"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/blobname"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/concurrency/sync"
)

// clientFactory hands out distinct named clients of one fake backend, prefix-1, prefix-2 and so on, and counts them.
type clientFactory struct {
	fb           *fakeBlob
	prefix       string
	acquisitions int
	mu           sync.Mutex
	calls        int
}

// client returns the next fresh client.
func (f *clientFactory) client() blob.Store {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	return f.fb.client(fmt.Sprintf("%s-%d", f.prefix, f.calls), f.acquisitions)
}

// count returns how many clients the factory has handed out.
func (f *clientFactory) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

// fakeClients returns a canonical pool's client factory over fb whose clients are named prefix-1, prefix-2 and so on.
func fakeClients(fb *fakeBlob, prefix string, acquisitions int) func() blob.Store {
	return (&clientFactory{fb: fb, prefix: prefix, acquisitions: acquisitions}).client
}

// canonicalRoot returns the funding record of an empty pool of capacity for scope.
func canonicalRoot(t *testing.T, scope catalog.Scope, capacity int64) []byte {
	return chMarshal(t, &dispatch.ScopeCells{FormatVersion: 1, Account: scope.Account, Container: scope.Container,
		Prefix: scope.Prefix, Capacity: capacity})
}

// TestCanonicalPoolTopology checks that the constructor derives a root whose longest cell and longest target are
// addressable, refuses a scope inside provider, counted or managed table trees, and refuses invalid input before calling its
// factory or touching storage. Its prefix limits come from the first read's actual upload declaration name, the
// longest target, checked with the blob name rules; a prefix one rune or segment longer still fits the longest cell.
func TestCanonicalPoolTopology(t *testing.T) {
	t.Parallel()
	segments := func(n int) string { return strings.TrimSuffix(strings.Repeat("a/", n), "/") }
	tx := model.TransactionID(strings.Repeat("f", 64))
	upload := catalog.ProbeReadUploadName(chScope, tx)
	cell := catalog.ProbeCanonicalRoot + ".cells/" + string(tx) + ".pb"
	runes := blobname.MaxRunes - 1 - utf8.RuneCountInString(upload)
	segs := blobname.MaxSegments - strings.Count(upload, "/") - 1
	// The upload name digests the scope's result location, so each scope's own name is checked; all have one shape.
	fits := func(prefix string) (uploadFits, cellFits bool) {
		scope := catalog.Scope{Account: chScope.Account, Container: chScope.Container, Prefix: prefix}
		name := catalog.ProbeReadUploadName(scope, tx)
		if utf8.RuneCountInString(name) != utf8.RuneCountInString(upload) || strings.Count(name, "/") != strings.Count(upload, "/") {
			t.Fatalf("upload name %q has another shape than %q", name, upload)
		}
		return blobname.Name(prefix+"/"+name) == nil, blobname.Name(prefix+"/"+cell) == nil
	}
	for _, prefix := range []string{strings.Repeat("a", runes), segments(segs)} {
		if uploadFits, cellFits := fits(prefix); !uploadFits || !cellFits {
			t.Fatalf("the names do not fit the derived limit at a prefix of %d runes", len(prefix))
		}
	}
	for _, prefix := range []string{strings.Repeat("a", runes+1), segments(segs + 1)} {
		if uploadFits, cellFits := fits(prefix); uploadFits || !cellFits {
			t.Fatalf("a prefix of %d runes past the derived limit must fit only the provider cell", len(prefix))
		}
	}
	t.Logf("prefix limits from upload name %q: %d runes, %d segments", upload, runes, segs)
	tests := []struct {
		name    string
		prefix  string
		account string
		// delta adjusts the default capacity of 100.
		delta     int64
		noFactory bool
		noClient  bool
		canceled  bool
		wantErr   errors.Type
	}{
		{name: "Success: an empty prefix", prefix: ""},
		{name: "Success: a segment that only begins with the reserved name", prefix: "a/dispatcher"},
		{name: "Success: the reserved name is case-sensitive", prefix: "Dispatch"},
		{name: "Success: neighboring and differently cased segments are distinct", prefix: "catalogs/Transactions/controller/maintenance-v2/Tables/tables2"},
		{name: "Success: the longest prefix whose first read upload name fits", prefix: strings.Repeat("a", runes)},
		{name: "Success: the most prefix segments whose first read upload name fits", prefix: segments(segs)},
		{name: "Error: a prefix that is the reserved namespace", prefix: "dispatch", wantErr: errors.TypeInvalidArgument},
		{name: "Error: a scope inside another scope's provider namespace", prefix: "cat/dispatch", wantErr: errors.TypeInvalidArgument},
		{name: "Error: a reserved interior segment", prefix: "a/dispatch/b", wantErr: errors.TypeInvalidArgument},
		{name: "Error: container root counts this catalog tree", prefix: "catalog", wantErr: errors.TypeInvalidArgument},
		{name: "Error: ancestor counts every nested transaction", prefix: "a/transactions/b/c", wantErr: errors.TypeInvalidArgument},
		{name: "Error: counted control tree starts at the final segment", prefix: "a/b/control", wantErr: errors.TypeInvalidArgument},
		{name: "Error: counted maintenance tree starts at the first segment", prefix: "maintenance/b", wantErr: errors.TypeInvalidArgument},
		{name: "Error: nested catalog pointer would be a managed index manifest", prefix: "a/tables/ns/name/attempts/" + string(tx) + "/1/indexes",
			wantErr: errors.TypeInvalidArgument},
		{name: "Error: one rune too long for the upload name though the cell fits", prefix: strings.Repeat("a", runes+1),
			wantErr: errors.TypeInvalidArgument},
		{name: "Error: one segment too many for the upload name though the cell fits", prefix: segments(segs + 1),
			wantErr: errors.TypeInvalidArgument},
		{name: "Error: zero capacity", prefix: "cat", delta: -100, wantErr: errors.TypeInvalidArgument},
		{name: "Error: negative capacity", prefix: "cat", delta: -101, wantErr: errors.TypeInvalidArgument},
		{name: "Error: no client factory", prefix: "cat", noFactory: true, wantErr: errors.TypeInvalidArgument},
		{name: "Error: a factory that returns no client", prefix: "cat", noClient: true, wantErr: errors.TypeInvalidArgument},
		{name: "Error: an invalid scope", prefix: "cat", account: "Not-An-Account", wantErr: errors.TypeInvalidArgument},
		{name: "Error: a canceled context", prefix: "cat", canceled: true, wantErr: errors.TypeUnknown},
	}
	for _, test := range tests {
		ctx, cancel := context.WithCancel(t.Context())
		if test.canceled {
			cancel()
		}
		scope := catalog.Scope{Account: chScope.Account, Container: chScope.Container, Prefix: test.prefix}
		if test.account != "" {
			scope.Account = test.account
		}
		capacity := 100 + test.delta
		fb := newFakeBlob(t, scope.Container, scope.Prefix)
		f := &clientFactory{fb: fb, prefix: "pool", acquisitions: 1}
		clients := f.client
		switch {
		case test.noFactory:
			clients = nil
		case test.noClient:
			clients = func() blob.Store { f.client(); return (*fakeStore)(nil) }
		}
		p, err := catalog.ProbeCanonicalPool(ctx, clients, scope, capacity)
		if test.wantErr != 0 || test.canceled {
			if err == nil || fakeTypeOf(err) != test.wantErr || test.canceled && err != ctx.Err() {
				t.Errorf("%s: got %v, want refusal of type %v", test.name, err, test.wantErr)
			}
			if n := len(fb.events()); n != 0 {
				t.Errorf("%s: refused construction made %d storage events", test.name, n)
			}
			if want := map[bool]int{false: 0, true: 1}[test.noClient]; f.count() != want {
				t.Errorf("%s: refused construction made %d clients, want %d", test.name, f.count(), want)
			}
			cancel()
			continue
		}
		if err != nil {
			t.Errorf("%s: %v", test.name, err)
			cancel()
			continue
		}
		if f.count() != 1 {
			t.Errorf("%s: construction made %d clients, want 1", test.name, f.count())
		}
		fb.name(catalog.ProbeReadUploadName(scope, tx))
		fb.seed(catalog.ProbeCanonicalRoot, canonicalRoot(t, scope, capacity))
		if err := catalog.ProbeRecoverPool(p, ctx); err != nil {
			t.Errorf("%s: recovery: %v", test.name, err)
		} else if _, err := catalog.ProbeOpenCell(p, ctx, tx, 10); err != nil {
			t.Errorf("%s: longest cell: %v", test.name, err)
		} else if _, ok := fb.object(cell); !ok {
			t.Errorf("%s: cell not created beneath the canonical root", test.name)
		}
		cancel()
	}
}

// TestCanonicalPoolBinding checks funding visibility, not names: a second domain on the same backend must see the
// first domain's grant, while a pool at a caller-chosen root or on another backend demonstrably double-funds. No
// reopen provisions, repairs or resets a root, and a root that funds another scope or capacity is refused.
func TestCanonicalPoolBinding(t *testing.T) {
	t.Parallel()
	const capacity = 100
	other := catalog.Scope{Account: "otheracct", Container: chScope.Container, Prefix: chScope.Prefix}
	tests := []struct {
		name string
		// legacy names a caller-chosen root on the same backend instead of the canonical root.
		legacy string
		// elsewhere selects another backend for the second pool, seeded with funding unless empty.
		elsewhere bool
		funding   []byte
		capacity  int64
		shared    bool
		wantErr   errors.Type
	}{
		{name: "Success: a cooperating canonical domain sees the first domain's grant", capacity: capacity, shared: true},
		{name: "Success: hazard control, a caller-chosen root on the same backend double-funds", legacy: "pool.pb", capacity: capacity},
		{name: "Success: hazard control, a canonical pool on another funded backend double-funds", elsewhere: true,
			funding: canonicalRoot(t, chScope, capacity), capacity: capacity},
		{name: "Error: a canonical pool on another backend neither finds nor provisions a root", elsewhere: true,
			capacity: capacity, wantErr: errors.TypeNotFound},
		{name: "Error: the canonical root funding another capacity", capacity: capacity - 1, wantErr: errors.TypeCorruptMetadata},
		{name: "Error: a canonical root funding another account", elsewhere: true, funding: canonicalRoot(t, other, capacity),
			capacity: capacity, wantErr: errors.TypeCorruptMetadata},
	}
	first, second, third := model.TransactionID(strings.Repeat("a", 64)), model.TransactionID(strings.Repeat("b", 64)),
		model.TransactionID(strings.Repeat("c", 64))
	for _, test := range tests {
		ctx := t.Context()
		fb := newFakeBlob(t, chScope.Container, chScope.Prefix)
		fb.seed(catalog.ProbeCanonicalRoot, canonicalRoot(t, chScope, capacity))
		a, err := catalog.ProbeCanonicalPool(ctx, fakeClients(fb, "first", 1), chScope, capacity)
		if err != nil {
			t.Fatalf("%s: %v", test.name, err)
		}
		if err := catalog.ProbeStartIdentity(catalog.ProbeIdentityDomain(a), ctx); err != nil {
			t.Fatalf("%s: first domain: %v", test.name, err)
		}
		if _, err := catalog.ProbeOpenCell(a, ctx, first, 60); err != nil {
			t.Fatalf("%s: first grant: %v", test.name, err)
		}
		backend := fb
		if test.elsewhere {
			backend = newFakeBlob(t, chScope.Container, chScope.Prefix)
			if test.funding != nil {
				backend.seed(catalog.ProbeCanonicalRoot, test.funding)
			}
		}
		store := backend.client("second", 1)
		b, err := catalog.ProbeCanonicalPool(ctx, func() blob.Store { return store }, chScope, test.capacity)
		if err != nil {
			t.Fatalf("%s: %v", test.name, err)
		}
		if test.legacy != "" {
			backend.seed(test.legacy, canonicalRoot(t, chScope, capacity))
			b = catalog.ProbeScopePool(store, store, backend.location(test.legacy), chScope, capacity)
		}
		root, _ := fb.object(catalog.ProbeCanonicalRoot)
		err = catalog.ProbeStartIdentity(catalog.ProbeIdentityDomain(b), ctx)
		puts := backend.journal(fakeSent, func(r fakeRequest) bool { return r.Client == "second" && r.Op != fakeGet && r.Op != fakeList })
		if len(puts) != 0 {
			t.Errorf("%s: second domain's reopen sent %d writes", test.name, len(puts))
		}
		if after, _ := fb.object(catalog.ProbeCanonicalRoot); after.ETag != root.ETag {
			t.Errorf("%s: second domain's reopen changed the first domain's root", test.name)
		}
		if test.wantErr != 0 {
			if fakeTypeOf(err) != test.wantErr {
				t.Errorf("%s: got %v, want %v", test.name, err, test.wantErr)
			}
			if test.elsewhere && test.funding == nil {
				if _, ok := backend.object(catalog.ProbeCanonicalRoot); ok {
					t.Errorf("%s: reopen provisioned a root", test.name)
				}
			}
			continue
		}
		if err != nil {
			t.Fatalf("%s: second domain: %v", test.name, err)
		}
		// 41 bytes exceed only the first domain's unspent funding; an independent root accepts them.
		_, err = catalog.ProbeOpenCell(b, ctx, second, 41)
		if test.shared {
			if fakeTypeOf(err) != errors.TypeResourceExhausted {
				t.Errorf("%s: overcommit beyond the shared root: %v", test.name, err)
			}
			if after, _ := fb.object(catalog.ProbeCanonicalRoot); after.ETag != root.ETag {
				t.Errorf("%s: refused grant changed the shared root", test.name)
			}
			if _, err := catalog.ProbeOpenCell(b, ctx, second, 40); err != nil {
				t.Errorf("%s: exact fit: %v", test.name, err)
			}
		} else if err != nil {
			t.Errorf("%s: control did not double-fund: %v", test.name, err)
		}
		// The first domain observes the second's grant only through the shared root.
		_, err = catalog.ProbeOpenCell(a, ctx, third, 1)
		if test.shared != (fakeTypeOf(err) == errors.TypeResourceExhausted) || !test.shared && err != nil {
			t.Errorf("%s: first domain's view of the second grant: %v", test.name, err)
		}
	}
}
