package catalog_test

import (
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// forgingStore is a client of a fake backend whose List and Get answers a test replaces, as a faulty or hostile
// adapter could. A nil listed or an empty from forwards the call unchanged.
type forgingStore struct {
	*fakeStore
	// listed replaces every listing's entries.
	listed []blob.ObjectInfo
	// ignoreStop keeps visiting and reports listErr instead of the visitor's refusal.
	ignoreStop bool
	listErr    error
	// from names the object whose answer replaces every Get's.
	from string
	// answer overrides Get, including partial answers that cannot come from fakeStore.
	answer func() (blob.Object, error)
}

// List visits the forged entries in order and applies the scripted completion, or forwards the listing.
func (f *forgingStore) List(ctx context.Context, prefix string, visit func(blob.ObjectInfo) error) error {
	if f.listed == nil {
		return f.fakeStore.List(ctx, prefix, visit)
	}
	for _, info := range f.listed {
		if err := visit(info); err != nil && !f.ignoreStop {
			return err
		}
	}
	return f.listErr
}

// Get returns the scripted answer, redirects to from, or forwards the read when neither is set.
func (f *forgingStore) Get(ctx context.Context, location string) (blob.Object, error) {
	if f.answer != nil {
		return f.answer()
	}
	if f.from == "" {
		return f.fakeStore.Get(ctx, location)
	}
	return f.fakeStore.Get(ctx, f.from)
}

// scriptedListing supplies only List; its script can keep returning entries after the context ends.
type scriptedListing struct {
	blob.Store
	list func(func(blob.ObjectInfo) error) error
}

// List runs the synchronous script without checking the context on the adapter's behalf.
func (s scriptedListing) List(_ context.Context, _ string, visit func(blob.ObjectInfo) error) error {
	return s.list(visit)
}

// TestCanonicalListingCancellation checks cancellation before dispatch, between deliveries and at completion.
// A caller that has already seen a prefix may not treat it as a complete listing.
func TestCanonicalListingCancellation(t *testing.T) {
	t.Parallel()
	fb := newFakeBlob(t, chScope.Container, chScope.Prefix)
	failure := errors.New("fixture listing failed")
	for _, test := range []struct {
		name, stop    string
		calls, visits int
		listErr, want error
	}{
		{"Success: both entries delivered", "", 1, 2, nil, nil},
		{"Error: canceled before dispatch", "before", 0, 0, nil, context.Canceled},
		{"Error: canceled after first delivery", "between", 1, 1, nil, context.Canceled},
		{"Error: canceled before success returned", "after", 1, 2, nil, context.Canceled},
		{"Error: backend failure not hidden by cancellation", "after", 1, 2, failure, failure},
	} {
		ctx, cancel := context.WithCancel(t.Context())
		var calls, visits int
		source := scriptedListing{list: func(visit func(blob.ObjectInfo) error) error {
			calls++
			for i, path := range []string{"catalog/a", "catalog/b"} {
				if i == 1 && test.stop == "between" {
					cancel()
				}
				if err := visit(blob.ObjectInfo{Ref: model.ObjectRef{Location: fb.location(path)}, ETag: `"v"`}); err != nil {
					return err
				}
			}
			if test.stop == "after" {
				cancel()
			}
			return test.listErr
		}}
		if test.stop == "before" {
			cancel()
		}
		err := catalog.ProbeCanonicalView(source, chScope).List(ctx, "catalog/", func(blob.ObjectInfo) error {
			visits++
			return nil
		})
		cancel()
		if !errors.Is(err, test.want) || calls != test.calls || visits != test.visits {
			t.Errorf("%s: calls %d, visits %d, error %v", test.name, calls, visits, err)
		}
	}
}

// TestCanonicalListingPrefix requires malformed prefixes to fail before dispatch even when the backend would
// return a successful empty inventory. Valid partial names and empty scope selections still reach the backend.
func TestCanonicalListingPrefix(t *testing.T) {
	t.Parallel()
	fb := newFakeBlob(t, chScope.Container, chScope.Prefix)
	tests := []struct {
		name, prefix string
		wantErr      bool
	}{
		{"Success: whole scope", "", false},
		{"Success: partial last segment", fb.location("catalog/part") + ".", false},
		{"Error: relative slash at scope boundary", "/catalog", true},
		{"Error: canonical slash at scope boundary", strings.TrimSuffix(fb.location("catalog"), "catalog") + "/catalog", true},
		{"Error: relative control character", "catalog/\n", true},
		{"Error: canonical invalid UTF-8", fb.location("catalog/x") + "%FF", true},
		{"Error: relative prefix exceeds rune bound", strings.Repeat("x", 1025), true},
		{"Error: escaped prefix exceeds byte bound", fb.location("catalog/x") + strings.Repeat("%F0%90%80%80", 1024), true},
	}
	for _, test := range tests {
		calls := 0
		source := scriptedListing{list: func(func(blob.ObjectInfo) error) error { calls++; return nil }}
		err := catalog.ProbeCanonicalView(source, chScope).List(t.Context(), test.prefix, func(blob.ObjectInfo) error { return nil })
		if test.wantErr {
			if fakeTypeOf(err) != errors.TypeInvalidArgument || calls != 0 {
				t.Errorf("%s: calls %d, error %v", test.name, calls, err)
			}
		} else if err != nil || calls != 1 {
			t.Errorf("%s: calls %d, error %v", test.name, calls, err)
		}
	}
}

// refusedBody tracks ownership of a malformed Get response and injects a Close failure without exposing any bytes.
type refusedBody struct {
	io.Reader
	closes int
	err    error
}

// Close records one attempt and returns the configured error.
func (b *refusedBody) Close() error {
	b.closes++
	return b.err
}

// TestCanonicalReadCleanup distinguishes a genuine missing object from a rejection with a body or version. A malformed answer
// never transfers data or a reference, and every cleanup fault remains discoverable independently of the read error.
func TestCanonicalReadCleanup(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	fb := newFakeBlob(t, chScope.Container, chScope.Prefix)
	loc := fb.location("catalog/current.pb")
	cause := errors.New("missing")
	missing := errors.E(ctx, errors.CatStorage, errors.TypeNotFound, cause)
	fault := errors.New("close fault")
	tests := []struct {
		name      string
		other     bool
		tag       blob.ETag
		size      int64
		digest    model.Digest
		body      bool
		readErr   error
		closeErr  error
		wantClass errors.Type
	}{
		{name: "Error: clean absence remains the original rejection", readErr: missing, wantClass: errors.TypeNotFound},
		{name: "Error: absence accompanied by a version", tag: `"v"`, readErr: missing, wantClass: errors.TypeCorruptMetadata},
		{name: "Error: absence accompanied by stored bytes", size: 1, readErr: missing, wantClass: errors.TypeCorruptMetadata},
		{name: "Error: absence accompanied by a digest", digest: model.Digest{1}, readErr: missing, wantClass: errors.TypeCorruptMetadata},
		{name: "Error: absence reported for another name", other: true, readErr: missing, wantClass: errors.TypeCorruptMetadata},
		{name: "Error: absence with a body is not clean", body: true, readErr: missing, wantClass: errors.TypeCorruptMetadata},
		{name: "Error: absence and failed cleanup", body: true, readErr: missing, closeErr: fault, wantClass: errors.TypeCorruptMetadata},
		{name: "Error: another location and failed cleanup", other: true, body: true, closeErr: fault, wantClass: errors.TypeCorruptMetadata},
		{name: "Error: successful Get with no body", wantClass: errors.TypeCorruptMetadata},
	}
	for _, test := range tests {
		body := &refusedBody{err: test.closeErr} // A Read would panic.
		reply := blob.Object{Ref: model.ObjectRef{Location: loc, Size: test.size, Digest: test.digest}, ETag: test.tag}
		if test.other {
			reply.Ref.Location = fb.location(catalog.ProbeCanonicalRoot)
		}
		if test.body {
			reply.Body = body
		}
		view := catalog.ProbeCanonicalView(&forgingStore{answer: func() (blob.Object, error) { return reply, test.readErr }}, chScope)
		got, err := view.Get(ctx, loc)
		_, direct := err.(errors.Error)
		if fakeTypeOf(err) != test.wantClass || got.Body != nil || got.Ref.Location != "" ||
			(test.readErr != nil && !errors.Is(err, cause)) || (test.closeErr != nil && !errors.Is(err, test.closeErr)) ||
			(test.wantClass == errors.TypeNotFound && !direct) || (test.body && body.closes != 1) {
			t.Errorf("%s: object %+v, error %v, closes %d", test.name, got, err, body.closes)
		}
	}
}

// TestCanonicalView checks the view over a fake backend client. Provider names of its scope and of a nested scope are
// absent to reads and refused to every write, delete and lease before any request, leaving them unleased; malformed
// locations are refused before any request; catalog names reach the store in both name forms.
func TestCanonicalView(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	hex := strings.Repeat("e", 64)
	cell := catalog.ProbeCanonicalRoot + ".cells/" + hex + ".pb"
	nested := "tables/ns/name/attempts/" + hex + "/1/data/"
	fb := newFakeBlob(t, chScope.Container, chScope.Prefix)
	tests := []struct {
		name     string
		location string
		// wantGet and wantChange are the refusals of a read and of every write, delete and lease.
		wantGet, wantChange errors.Type
	}{
		{name: "Success: a catalog object by relative name", location: "catalog/current.pb"},
		{name: "Success: a catalog object by canonical location", location: fb.location("catalog/current.pb")},
		{name: "Success: a name that only begins with the reserved name", location: fb.location("dispatcher")},
		{name: "Success: a nested reserved segment that is not a pool name", location: fb.location(nested + "dispatch/other")},
		{name: "Error: the pool root by relative name", location: catalog.ProbeCanonicalRoot, wantGet: errors.TypeNotFound,
			wantChange: errors.TypeUnsupportedOperation},
		{name: "Error: the pool root", location: fb.location(catalog.ProbeCanonicalRoot), wantGet: errors.TypeNotFound,
			wantChange: errors.TypeUnsupportedOperation},
		{name: "Error: a pool cell", location: fb.location(cell), wantGet: errors.TypeNotFound, wantChange: errors.TypeUnsupportedOperation},
		{name: "Error: another name in the reserved namespace", location: fb.location("dispatch/other"), wantGet: errors.TypeNotFound,
			wantChange: errors.TypeUnsupportedOperation},
		{name: "Error: a nested scope's pool root", location: fb.location(nested + catalog.ProbeCanonicalRoot), wantGet: errors.TypeNotFound,
			wantChange: errors.TypeUnsupportedOperation},
		{name: "Error: a nested scope's pool cell", location: fb.location(nested + cell), wantGet: errors.TypeNotFound,
			wantChange: errors.TypeUnsupportedOperation},
		{name: "Error: a noncanonical location of the pool root", location: "az://iceflow/cat/dispatch%2Fpool",
			wantGet: errors.TypeInvalidArgument, wantChange: errors.TypeInvalidArgument},
		{name: "Error: a location outside the prefix", location: "az://iceflow/other/dispatch/pool", wantGet: errors.TypeInvalidArgument,
			wantChange: errors.TypeInvalidArgument},
		{name: "Error: a location in another container", location: "az://other/cat/catalog/current.pb", wantGet: errors.TypeInvalidArgument,
			wantChange: errors.TypeInvalidArgument},
		{name: "Error: an empty name", location: "", wantGet: errors.TypeInvalidArgument, wantChange: errors.TypeInvalidArgument},
	}
	provider := []string{catalog.ProbeCanonicalRoot, cell, "dispatch/other", nested + catalog.ProbeCanonicalRoot, nested + cell}
	for _, rel := range append([]string{"catalog/current.pb", "dispatcher", nested + "dispatch/other"}, provider...) {
		fb.seed(rel, []byte(rel))
	}
	view := catalog.ProbeCanonicalView(fb.client("view", 2), chScope)
	for _, test := range tests {
		before := len(fb.events())
		obj, err := view.Get(ctx, test.location)
		switch {
		case test.wantGet != 0:
			if fakeTypeOf(err) != test.wantGet {
				t.Errorf("%s: read got %v, want %v", test.name, err, test.wantGet)
			}
		case err != nil:
			t.Errorf("%s: read: %v", test.name, err)
		default:
			data, err := io.ReadAll(obj.Body)
			if err := errors.Join(err, obj.Body.Close()); err != nil || !strings.HasSuffix(test.location, string(data)) {
				t.Errorf("%s: read %q: %v", test.name, data, err)
			}
		}
		if test.wantChange == 0 {
			continue
		}
		id := fakeNewLease()
		changes := []error{
			func() error { _, err := view.Put(ctx, fakePutArgs(test.location, nil)); return err }(),
			view.Delete(ctx, test.location, "\"0x1\""),
			func() error {
				_, err := view.AcquireLease(ctx, blob.LeaseArgs{Location: test.location, ID: id, Duration: 15 * time.Second})
				return err
			}(),
			func() error { _, err := view.RenewLease(ctx, test.location, id); return err }(),
			view.ReleaseLease(ctx, test.location, id),
		}
		for i, err := range changes {
			if fakeTypeOf(err) != test.wantChange {
				t.Errorf("%s: change %d got %v, want %v", test.name, i, err, test.wantChange)
			}
		}
		if n := len(fb.events()) - before; n != 0 {
			t.Errorf("%s: refusals made %d storage events", test.name, n)
		}
	}
	// The refused names are unchanged and unleased: a raw client of the same backend can still take each lease.
	raw := fb.client("raw", len(provider))
	for _, rel := range provider {
		if o, _ := fb.object(rel); string(o.Data) != rel {
			t.Errorf("provider %s changed", rel)
		}
		if _, err := raw.AcquireLease(ctx, blob.LeaseArgs{Location: rel, ID: fakeNewLease(), Duration: 15 * time.Second}); err != nil {
			t.Errorf("provider %s was leased: %v", rel, err)
		}
	}
	// Catalog names reach the store through every operation, in both name forms.
	id := fakeNewLease()
	put := fakePutArgs("catalog/new.pb", []byte("new"))
	put.IfNoneMatch = true
	if _, err := view.Put(ctx, put); err != nil {
		t.Fatal(err)
	}
	if _, err := view.AcquireLease(ctx, blob.LeaseArgs{Location: "catalog/new.pb", ID: id, Duration: 15 * time.Second}); err != nil {
		t.Fatal(err)
	}
	if _, err := view.RenewLease(ctx, fb.location("catalog/new.pb"), id); err != nil {
		t.Fatal(err)
	}
	if err := view.ReleaseLease(ctx, fb.location("catalog/new.pb"), id); err != nil {
		t.Fatal(err)
	}
	for _, prefix := range []string{"", "az://iceflow/cat/"} {
		var listed []string
		if err := view.List(ctx, prefix, func(info blob.ObjectInfo) error { listed = append(listed, info.Ref.Location); return nil }); err != nil {
			t.Fatal(err)
		}
		want := []string{fb.location("catalog/current.pb"), fb.location("catalog/new.pb"), fb.location("dispatcher"),
			fb.location(nested + "dispatch/other")}
		if !slices.Equal(listed, want) {
			t.Errorf("listing %q: %v, want only %v", prefix, listed, want)
		}
	}
	for _, prefix := range []string{"az://iceflow/other/", "az://other/cat/", "az://iceflow/cat%2F", "az://iceflow/ca"} {
		if err := view.List(ctx, prefix, func(blob.ObjectInfo) error { return nil }); fakeTypeOf(err) != errors.TypeInvalidArgument {
			t.Errorf("listing prefix %q: %v", prefix, err)
		}
	}
}

// TestCanonicalViewForgery checks that the view fails closed, rather than skipping or passing on, when its client
// answers a listing with a malformed, out-of-scope or unordered entry, or a read with another object; entries before
// the fault reach the visitor, and a visitor's own error returns unchanged.
func TestCanonicalViewForgery(t *testing.T) {
	t.Parallel()
	fb := newFakeBlob(t, chScope.Container, chScope.Prefix)
	info := func(rel string) blob.ObjectInfo {
		return blob.ObjectInfo{Ref: model.ObjectRef{Location: fb.location(rel), Size: 1}, ETag: "\"0x1\""}
	}
	good := info("catalog/a.pb")
	stop := errors.New("stop")
	listFault := errors.New("list stream lost")
	tests := []struct {
		name   string
		prefix string
		listed []blob.ObjectInfo
		// visitErr is the visitor's error on its first entry.
		visitErr   error
		want       []string
		wantErr    errors.Type
		ignoreStop bool
		listErr    error
	}{
		{name: "Success: provider entries are omitted", listed: []blob.ObjectInfo{good, info(catalog.ProbeCanonicalRoot), info("tables/x")},
			want: []string{good.Ref.Location, fb.location("tables/x")}},
		{name: "Success: a visitor's error returns unchanged", listed: []blob.ObjectInfo{good, info("catalog/b.pb")}, visitErr: stop,
			want: []string{good.Ref.Location}},
		{name: "Error: an entry in another container", listed: []blob.ObjectInfo{good, {Ref: model.ObjectRef{
			Location: "az://other/cat/catalog/b.pb"}, ETag: "\"0x1\""}}, want: []string{good.Ref.Location}, wantErr: errors.TypeCorruptMetadata},
		{name: "Error: an entry outside the scope prefix", listed: []blob.ObjectInfo{good, {Ref: model.ObjectRef{
			Location: "az://iceflow/other/catalog/b.pb"}, ETag: "\"0x1\""}}, want: []string{good.Ref.Location}, wantErr: errors.TypeCorruptMetadata},
		{name: "Error: a noncanonical entry location", listed: []blob.ObjectInfo{good, {Ref: model.ObjectRef{
			Location: "az://iceflow/cat/catalog%2Fb.pb"}, ETag: "\"0x1\""}}, want: []string{good.Ref.Location}, wantErr: errors.TypeCorruptMetadata},
		{name: "Error: an entry outside the listing prefix", prefix: "catalog/", listed: []blob.ObjectInfo{good, info("tables/x")},
			want: []string{good.Ref.Location}, wantErr: errors.TypeCorruptMetadata},
		{name: "Error: a repeated entry", listed: []blob.ObjectInfo{good, good}, want: []string{good.Ref.Location},
			wantErr: errors.TypeCorruptMetadata},
		{name: "Error: an unordered entry hidden as a provider name", listed: []blob.ObjectInfo{info("tables/x"), info(catalog.ProbeCanonicalRoot)},
			want: []string{fb.location("tables/x")}, wantErr: errors.TypeCorruptMetadata},
		{name: "Error: an entry without an ETag", listed: []blob.ObjectInfo{{Ref: good.Ref}}, wantErr: errors.TypeCorruptMetadata},
		{name: "Error: a weak entry version", listed: []blob.ObjectInfo{{Ref: good.Ref, ETag: `W/"v"`}}, wantErr: errors.TypeCorruptMetadata},
		{name: "Error: suppressed refusal never delivers later entries", listed: []blob.ObjectInfo{good, good, info("catalog/b")}, want: []string{good.Ref.Location}, ignoreStop: true, wantErr: errors.TypeCorruptMetadata},
		{name: "Error: independent list failure after visitor stop", listed: []blob.ObjectInfo{good}, want: []string{good.Ref.Location}, visitErr: stop, ignoreStop: true, listErr: listFault},
		{name: "Error: suppressed ordinary visitor stop", listed: []blob.ObjectInfo{good}, want: []string{good.Ref.Location}, visitErr: stop, ignoreStop: true, wantErr: errors.TypeCorruptMetadata},
		{name: "Error: an entry of negative size", listed: []blob.ObjectInfo{{Ref: model.ObjectRef{Location: good.Ref.Location, Size: -1},
			ETag: "\"0x1\""}}, wantErr: errors.TypeCorruptMetadata},
	}
	for i, test := range tests {
		store := &forgingStore{fakeStore: fb.client(test.name, 1), listed: test.listed, ignoreStop: test.ignoreStop, listErr: test.listErr}
		var got []string
		err := catalog.ProbeCanonicalView(store, chScope).List(t.Context(), test.prefix, func(info blob.ObjectInfo) error {
			got = append(got, info.Ref.Location)
			return test.visitErr
		})
		switch {
		case test.listErr != nil:
			if err == test.visitErr || !errors.Is(err, test.listErr) || !errors.Is(err, test.visitErr) {
				t.Errorf("%s: lost visitor or list failure: %v", test.name, err)
			}
		case test.visitErr != nil && test.ignoreStop:
			if err == test.visitErr || !errors.Is(err, test.visitErr) || fakeTypeOf(err) != test.wantErr {
				t.Errorf("%s: expected contract violation retaining original stop: %v", test.name, err)
			}
		case test.visitErr != nil:
			if err != test.visitErr {
				t.Errorf("%s: got %v, want the visitor's error", test.name, err)
			}
		case fakeTypeOf(err) != test.wantErr || test.wantErr == 0 && err != nil:
			t.Errorf("%s: got %v, want %v", test.name, err, test.wantErr)
		}
		if !slices.Equal(got, test.want) {
			t.Errorf("%s (%d): visited %v, want %v", test.name, i, got, test.want)
		}
	}
	fb.seed("catalog/current.pb", []byte("current"))
	fb.seed("catalog/other.pb", []byte("other"))
	store := &forgingStore{fakeStore: fb.client("get", 1), from: fb.location("catalog/other.pb")}
	if _, err := catalog.ProbeCanonicalView(store, chScope).Get(t.Context(), "catalog/current.pb"); fakeTypeOf(err) != errors.TypeCorruptMetadata {
		t.Errorf("a read answered by another object: %v", err)
	}
	bodies := fb.bodyStates()
	if len(bodies) != 1 || !bodies[0].Closed {
		t.Errorf("the refused read's body was not closed: %+v", bodies)
	}
}
