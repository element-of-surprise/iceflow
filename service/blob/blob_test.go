package blob_test

import (
	"bytes"
	"encoding/hex"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	azpolicy "github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/values/chans"
	"github.com/gostdlib/base/values/isset"
	"github.com/gostdlib/base/values/sizes"
	"google.golang.org/grpc/test/bufconn"

	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

const (
	// leaseAText is leaseA as Azure must receive it: canonical lowercase text.
	leaseAText = "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"
	chunk      = 4 * sizes.MiB
)

var (
	// leaseA is parsed from uppercase text with alphabetic hex digits, so requests show it is sent canonically.
	leaseA = blob.LeaseID(uuid.MustParse(strings.ToUpper(leaseAText)))
	leaseB = blob.LeaseID(uuid.MustParse("00000000-0000-4000-8000-000000000002"))
	leaseC = blob.LeaseID(uuid.MustParse("00000000-0000-4000-8000-000000000003"))
	leaseD = blob.LeaseID(uuid.MustParse("00000000-0000-4000-8000-000000000004"))
	// nilLease is the nil UUID: no lease for a Put, and an invalid ID for acquiring, renewing or releasing.
	nilLease = blob.LeaseID(uuid.Nil())
)

type roundTripper func(*http.Request) (*http.Response, error)

func (f roundTripper) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

type tokenFunc func(context.Context, string) (blob.Token, error)

func (f tokenFunc) Token(ctx context.Context, scope string) (blob.Token, error) { return f(ctx, scope) }

// class is how the central error taxonomy classifies an error; the zero class is no classified error. Tests compare
// exact classes because callers branch on them: the category and type decide outcome resolution (IndeterminateCommit,
// AmbiguousAcquisition), retry (TemporaryUnavailable, permanence), not-found and precondition handling, and the
// status errors.ToStatus reports.
type class struct {
	cat       errors.Category
	typ       errors.Type
	permanent bool
}

func classOf(err error) class {
	e, ok := errors.AsType[errors.Error](err)
	if !ok {
		return class{}
	}
	cat, _ := e.Category.(errors.Category)
	typ, _ := e.Type.(errors.Type)
	return class{cat: cat, typ: typ, permanent: errors.Is(err, errors.ErrPermanent)}
}

// selected is the class errors.Details selects for err, which errors.ToStatus sends and a client restores with
// errors.FromStatus, including whether it may retry. Unlike classOf, it does not count ErrPermanent held only by a
// separate cause, such as a cleanup failure joined beside the classified failure.
func selected(err error) class {
	d := errors.Details(err)
	return class{cat: errors.Category(d.GetCategory()), typ: errors.Type(d.GetKind()), permanent: d.GetPermanent()}
}

var (
	invalid         = class{errors.CatRequest, errors.TypeInvalidArgument, true}
	canceled        = class{errors.CatRequest, errors.TypeCanceled, false}
	deadline        = class{errors.CatRequest, errors.TypeDeadlineExceeded, false}
	notFound        = class{errors.CatStorage, errors.TypeNotFound, false}
	precondition    = class{errors.CatStorage, errors.TypePreconditionFailed, false}
	corrupt         = class{errors.CatStorage, errors.TypeCorruptMetadata, true}
	unavailable     = class{errors.CatStorage, errors.TypeObjectUnavailable, false}
	mismatch        = class{errors.CatStorage, errors.TypeObjectUnavailable, true}
	unauthenticated = class{errors.CatAuthentication, errors.TypeUnauthenticated, true}
	unauthorized    = class{errors.CatAuthentication, errors.TypeUnauthorized, true}
	temporary       = class{errors.CatResource, errors.TypeTemporaryUnavailable, false}
	exhausted       = class{errors.CatResource, errors.TypeResourceExhausted, true}
	indeterminate   = class{errors.CatConflict, errors.TypeIndeterminateCommit, false}
	ambiguous       = class{errors.CatConflict, errors.TypeAmbiguousAcquisition, false}
	internal        = class{errors.CatInternal, errors.TypeInternal, false}
)

// newStore returns a store for the warehouse container and iceflow prefix that sends every request through rt.
func newStore(t *testing.T, rt http.RoundTripper, leases int) *blob.Azure {
	t.Helper()
	store, err := blob.New(t.Context(), blob.NewArgs{
		AccountURL: account, Container: container, Prefix: prefix, CredentialMode: blob.CredentialManagedIdentity,
		UploadTimeout: time.Minute, LeaseAcquisitions: leases,
	}, blob.WithTransport(rt), blob.WithCredentials(credentials{}))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return store
}

// pattern returns n deterministic bytes that differ from block to block.
func pattern(n int) []byte {
	data := make([]byte, n)
	for i := range data {
		data[i] = byte(i*7 + i/chunk)
	}
	return data
}

// reader is a caller's Put body: it cannot seek, fails with err after its data when err is set, and records whether
// anyone closed it. Its data is always ready, so it never waits on a context.
type reader struct {
	data *bytes.Reader
	err  error
	// count, when nonzero, is the count every read reports instead of the bytes it copied, as a broken body might.
	count int
	// cancel, when set, is called during every read, as a caller canceling concurrently might.
	cancel func()
	closed bool
}

func newReader(data []byte, err error) *reader {
	return &reader{data: bytes.NewReader(data), err: err}
}

// Read reads the fixture data and applies its configured count and terminal error.
func (r *reader) Read(p []byte) (int, error) {
	n, err := r.data.Read(p)
	if r.count != 0 {
		n = r.count
	}
	if err == io.EOF && r.err != nil {
		return n, r.err
	}
	return n, err
}

// ReadContext triggers the fixture's cancellation, if configured, before reading.
func (r *reader) ReadContext(_ context.Context, p []byte) (int, error) {
	if r.cancel != nil {
		r.cancel()
	}
	return r.Read(p)
}

func (r *reader) Close() error {
	r.closed = true
	return nil
}

func TestNew(t *testing.T) {
	t.Parallel()
	const id = "0f8fad5b-d9cb-469f-a165-70867728950e"
	valid := blob.NewArgs{
		AccountURL: account, Container: container, Prefix: prefix, CredentialMode: blob.CredentialManagedIdentity,
		UploadTimeout: time.Minute, LeaseAcquisitions: 1,
	}

	tests := []struct {
		name   string
		change func(*blob.NewArgs)
		// options follow a transport that fails the test if New sends a request.
		options []blob.Option
		wantErr bool
	}{
		{name: "Success: system-assigned managed identity"},
		{name: "Success: user-assigned managed identity", change: func(a *blob.NewArgs) { a.ManagedIdentityClientID = id }},
		{name: "Success: the explicitly selected default credential chain", change: func(a *blob.NewArgs) { a.CredentialMode = blob.CredentialDefaultChain }},
		{name: "Success: an injected token source", options: []blob.Option{blob.WithCredentials(credentials{})}},
		{name: "Error: a nil option", options: []blob.Option{nil}, wantErr: true},
		{name: "Error: a nil transport", options: []blob.Option{blob.WithTransport(nil)}, wantErr: true},
		{name: "Error: a typed nil transport", options: []blob.Option{blob.WithTransport(roundTripper(nil))}, wantErr: true},
		{name: "Error: a nil token source", options: []blob.Option{blob.WithCredentials(nil)}, wantErr: true},
		{name: "Error: a typed nil token source", options: []blob.Option{blob.WithCredentials((*credentials)(nil))}, wantErr: true},
		{name: "Success: the whole container without a prefix", change: func(a *blob.NewArgs) { a.Prefix = "" }},
		{name: "Success: the root container", change: func(a *blob.NewArgs) { a.Container = "$root" }},
		{name: "Success: a prefix of several segments", change: func(a *blob.NewArgs) { a.Prefix = "tenants/a/iceflow" }},
		{name: "Success: an account URL with a root path", change: func(a *blob.NewArgs) { a.AccountURL = account + "/" }},
		{name: "Success: an account URL with a port", change: func(a *blob.NewArgs) { a.AccountURL = "https://127.0.0.1:10000" }},
		{name: "Error: an http account URL", change: func(a *blob.NewArgs) { a.AccountURL = "http://example.blob.core.windows.net" }, wantErr: true},
		{name: "Error: an account URL with a SAS query", change: func(a *blob.NewArgs) { a.AccountURL = account + "?sv=2025&sig=secret" }, wantErr: true},
		{name: "Error: an account URL with a path", change: func(a *blob.NewArgs) { a.AccountURL = account + "/warehouse" }, wantErr: true},
		{name: "Error: an account URL with user information", change: func(a *blob.NewArgs) { a.AccountURL = "https://user:secret@example.blob.core.windows.net" }, wantErr: true},
		{name: "Error: an account URL with a fragment", change: func(a *blob.NewArgs) { a.AccountURL = account + "#secret" }, wantErr: true},
		{name: "Error: an empty account URL", change: func(a *blob.NewArgs) { a.AccountURL = "" }, wantErr: true},
		{name: "Error: an uppercase container", change: func(a *blob.NewArgs) { a.Container = "Warehouse" }, wantErr: true},
		{name: "Error: a container shorter than three characters", change: func(a *blob.NewArgs) { a.Container = "wh" }, wantErr: true},
		{name: "Error: a container with consecutive hyphens", change: func(a *blob.NewArgs) { a.Container = "ware--house" }, wantErr: true},
		{name: "Error: a prefix with a trailing slash", change: func(a *blob.NewArgs) { a.Prefix = "iceflow/" }, wantErr: true},
		{name: "Error: a prefix with a leading slash", change: func(a *blob.NewArgs) { a.Prefix = "/iceflow" }, wantErr: true},
		{name: "Error: a prefix with a dot-dot segment", change: func(a *blob.NewArgs) { a.Prefix = "iceflow/../other" }, wantErr: true},
		{name: "Error: a prefix with a backslash", change: func(a *blob.NewArgs) { a.Prefix = `ice\flow` }, wantErr: true},
		{name: "Error: a prefix with a control character", change: func(a *blob.NewArgs) { a.Prefix = "ice\x7fflow" }, wantErr: true},
		{name: "Error: a prefix that is not valid UTF-8", change: func(a *blob.NewArgs) { a.Prefix = "ice\xffflow" }, wantErr: true},
		{name: "Error: a prefix segment ending with a dot", change: func(a *blob.NewArgs) { a.Prefix = "iceflow./prod" }, wantErr: true},
		{name: "Error: an opaque account URL", change: func(a *blob.NewArgs) { a.AccountURL = "https:example.blob.core.windows.net" }, wantErr: true},
		{name: "Success: a prefix of 1022 two-byte characters", change: func(a *blob.NewArgs) { a.Prefix = strings.Repeat("é", 1022) }},
		{name: "Success: a prefix of 253 segments", change: func(a *blob.NewArgs) { a.Prefix = strings.Repeat("a/", 252) + "a" }},
		{
			name:    "Error: a prefix of 1023 characters leaves no room for a blob name",
			change:  func(a *blob.NewArgs) { a.Prefix = strings.Repeat("é", 1023) },
			wantErr: true,
		},
		{
			name:    "Error: a prefix of 1024 characters leaves no room for its boundary",
			change:  func(a *blob.NewArgs) { a.Prefix = strings.Repeat("a", 1024) },
			wantErr: true,
		},
		{
			name:    "Error: a prefix of 254 segments leaves no room for a blob name",
			change:  func(a *blob.NewArgs) { a.Prefix = strings.Repeat("a/", 253) + "a" },
			wantErr: true,
		},
		{name: "Error: an unspecified credential mode", change: func(a *blob.NewArgs) { a.CredentialMode = 0 }, wantErr: true},
		{name: "Error: an unknown credential mode", change: func(a *blob.NewArgs) { a.CredentialMode = 3 }, wantErr: true},
		{
			name:    "Error: the default chain with a client ID",
			change:  func(a *blob.NewArgs) { a.CredentialMode, a.ManagedIdentityClientID = blob.CredentialDefaultChain, id },
			wantErr: true,
		},
		{name: "Error: an uppercase client ID", change: func(a *blob.NewArgs) { a.ManagedIdentityClientID = strings.ToUpper(id) }, wantErr: true},
		{name: "Error: the nil UUID as a client ID", change: func(a *blob.NewArgs) { a.ManagedIdentityClientID = "00000000-0000-0000-0000-000000000000" }, wantErr: true},
		{
			name:    "Error: an injected token source does not excuse an unspecified credential mode",
			change:  func(a *blob.NewArgs) { a.CredentialMode = 0 },
			options: []blob.Option{blob.WithCredentials(credentials{})},
			wantErr: true,
		},
		{
			name:    "Error: an injected token source does not excuse a client ID with the default chain",
			change:  func(a *blob.NewArgs) { a.CredentialMode, a.ManagedIdentityClientID = blob.CredentialDefaultChain, id },
			options: []blob.Option{blob.WithCredentials(credentials{})},
			wantErr: true,
		},
		{name: "Error: a zero upload timeout", change: func(a *blob.NewArgs) { a.UploadTimeout = 0 }, wantErr: true},
		{name: "Error: a zero lease-acquisition limit, which has no default", change: func(a *blob.NewArgs) { a.LeaseAcquisitions = 0 }, wantErr: true},
		{name: "Error: a negative lease-acquisition limit", change: func(a *blob.NewArgs) { a.LeaseAcquisitions = -1 }, wantErr: true},
	}
	for _, test := range tests {
		args := valid
		if test.change != nil {
			test.change(&args)
		}
		refuse := roundTripper(func(*http.Request) (*http.Response, error) {
			t.Errorf("TestNew(%s): New sent a request", test.name)
			return nil, io.ErrUnexpectedEOF
		})
		store, err := blob.New(t.Context(), args, append([]blob.Option{blob.WithTransport(refuse)}, test.options...)...)
		switch {
		case !test.wantErr && (err != nil || store == nil):
			t.Errorf("TestNew(%s): got err == %v, want a store", test.name, err)
		case test.wantErr && classOf(err) != invalid:
			t.Errorf("TestNew(%s): got err == %v, want a permanent invalid argument", test.name, err)
		case test.wantErr && strings.Contains(err.Error(), "secret"):
			t.Errorf("TestNew(%s): error %q reveals the account URL's secret", test.name, err)
		}
	}
}

// TestNewLastOptionWins checks that a later option replaces an earlier option's transport or token source.
func TestNewLastOptionWins(t *testing.T) {
	t.Parallel()
	svc := newService()
	svc.seed("iceflow/catalog/current.pb", []byte("current snapshot"))
	w := newWire(svc, nil)
	refuse := roundTripper(func(*http.Request) (*http.Response, error) {
		t.Errorf("TestNewLastOptionWins: the replaced transport sent a request")
		return nil, io.ErrUnexpectedEOF
	})
	fail := tokenFunc(func(context.Context, string) (blob.Token, error) {
		t.Errorf("TestNewLastOptionWins: the replaced token source was asked for a token")
		return blob.Token{}, errors.New("replaced token source")
	})
	store, err := blob.New(t.Context(), blob.NewArgs{
		AccountURL: account, Container: container, Prefix: prefix, CredentialMode: blob.CredentialManagedIdentity,
		UploadTimeout: time.Minute, LeaseAcquisitions: 1,
	}, blob.WithTransport(refuse), blob.WithCredentials(fail), blob.WithTransport(w), blob.WithCredentials(credentials{}))
	if err != nil {
		t.Fatalf("TestNewLastOptionWins: New: %v", err)
	}

	obj, err := store.Get(t.Context(), "catalog/current.pb")
	if err != nil {
		t.Fatalf("TestNewLastOptionWins: Get: %v", err)
	}
	obj.Body.Close()
	if got := ops(w.requests()); len(got) != 1 {
		t.Errorf("TestNewLastOptionWins: the last transport got requests %q, want one Get", got)
	}
}

func TestLastUsablePrefix(t *testing.T) {
	t.Parallel()
	data := []byte("x")

	tests := []struct {
		name   string
		prefix string
		object string
	}{
		{name: "Success: a prefix of 1022 two-byte characters holds a one-character blob name", prefix: strings.Repeat("é", 1022), object: "é"},
		{name: "Success: a prefix of 253 segments holds a one-segment blob name", prefix: strings.Repeat("a/", 252) + "a", object: "é"},
		{name: "Success: a whole-container scope holds a maximally escaped name", object: strings.Repeat("\U00010000", 1024)},
	}
	for _, test := range tests {
		w := newWire(newService(), nil)
		store, err := blob.New(t.Context(), blob.NewArgs{
			AccountURL: account, Container: container, Prefix: test.prefix, CredentialMode: blob.CredentialManagedIdentity,
			UploadTimeout: time.Minute, LeaseAcquisitions: 1,
		}, blob.WithTransport(w), blob.WithCredentials(credentials{}))
		if err != nil {
			t.Errorf("TestLastUsablePrefix(%s): New got err == %v", test.name, err)
			continue
		}
		if _, err := store.Put(t.Context(), blob.PutArgs{Location: test.object, Body: newReader(data, nil), Size: 1, SHA256: digest(data), IfNoneMatch: true}); err != nil {
			t.Errorf("TestLastUsablePrefix(%s): Put got err == %v", test.name, err)
			continue
		}
		obj, err := store.Get(t.Context(), test.object)
		if err != nil {
			t.Errorf("TestLastUsablePrefix(%s): Get got err == %v", test.name, err)
			continue
		}
		got, err := io.ReadAll(obj.Body)
		obj.Body.Close()
		if err != nil || !bytes.Equal(got, data) {
			t.Errorf("TestLastUsablePrefix(%s): read %q with err == %v, want %q", test.name, got, err, data)
		}
		var listed []string
		err = store.List(t.Context(), obj.Ref.Location, func(info blob.ObjectInfo) error {
			listed = append(listed, info.Ref.Location)
			return nil
		})
		if err != nil || len(listed) != 1 || listed[0] != obj.Ref.Location {
			t.Errorf("TestLastUsablePrefix(%s): List visited %q with err == %v, want only %s", test.name, listed, err, obj.Ref.Location)
		}
	}
}

func TestGet(t *testing.T) {
	t.Parallel()
	other := []byte("other bytes")
	otherDigest := digest(other)
	seed := func(s *service) {
		s.seed("iceflow/catalog/current.pb", []byte("current snapshot"))
		s.seed("iceflow/data/100%25 naïve.parquet", []byte("escaped"))
		s.seed("iceflow/data/x?comp=list#f", []byte("query"))
		s.seed("iceflow/a//b", []byte("empty segment"))
		s.seed("iceflow/empty", nil)
		s.seedMetadata("iceflow/corrupt/missing", []byte("x"), map[string]string{}, false)
		s.seedMetadata("iceflow/corrupt/upper", []byte("x"), map[string]string{"iceflow_sha256": strings.ToUpper(hex.EncodeToString(otherDigest[:]))}, false)
		s.seedMetadata("iceflow/corrupt/short", []byte("x"), map[string]string{"iceflow_sha256": "abc"}, false)
		s.seedMetadata("iceflow/corrupt/mismatch", []byte("x"), map[string]string{"iceflow_sha256": hex.EncodeToString(otherDigest[:])}, false)
	}

	tests := []struct {
		name     string
		location string
		// wantName is the full blob name the one request addressed; empty means no request may be sent.
		wantName     string
		wantLocation string
		wantData     []byte
		wantErr      class
		// readErr is the class of the error from reading the opened body to its end.
		readErr class
	}{
		{
			name: "Success: a name relative to the prefix", location: "catalog/current.pb", wantName: "iceflow/catalog/current.pb",
			wantLocation: "az://warehouse/iceflow/catalog/current.pb", wantData: []byte("current snapshot"),
		},
		{
			name: "Success: a canonical az:// location", location: "az://warehouse/iceflow/catalog/current.pb",
			wantName: "iceflow/catalog/current.pb", wantLocation: "az://warehouse/iceflow/catalog/current.pb",
			wantData: []byte("current snapshot"),
		},
		{
			name: "Success: a relative name keeps percent signs and Unicode literally", location: "data/100%25 naïve.parquet",
			wantName: "iceflow/data/100%25 naïve.parquet", wantLocation: "az://warehouse/iceflow/data/100%2525%20na%C3%AFve.parquet",
			wantData: []byte("escaped"),
		},
		{
			name: "Success: a canonical az:// location decodes each escape once", location: "az://warehouse/iceflow/data/100%2525%20na%C3%AFve.parquet",
			wantName: "iceflow/data/100%25 naïve.parquet", wantLocation: "az://warehouse/iceflow/data/100%2525%20na%C3%AFve.parquet",
			wantData: []byte("escaped"),
		},
		{
			name: "Success: query and fragment characters in a relative name stay in the blob name", location: "data/x?comp=list#f",
			wantName: "iceflow/data/x?comp=list#f", wantLocation: "az://warehouse/iceflow/data/x%3Fcomp%3Dlist%23f", wantData: []byte("query"),
		},
		{
			name: "Success: an internal empty segment is kept", location: "a//b", wantName: "iceflow/a//b",
			wantLocation: "az://warehouse/iceflow/a//b", wantData: []byte("empty segment"),
		},
		{name: "Success: an empty blob", location: "empty", wantName: "iceflow/empty", wantLocation: "az://warehouse/iceflow/empty", wantData: []byte{}},
		{name: "Error: a missing blob", location: "catalog/missing.pb", wantName: "iceflow/catalog/missing.pb", wantErr: notFound},
		{name: "Error: a blob without digest metadata", location: "corrupt/missing", wantName: "iceflow/corrupt/missing", wantErr: corrupt},
		{name: "Error: uppercase digest metadata", location: "corrupt/upper", wantName: "iceflow/corrupt/upper", wantErr: corrupt},
		{name: "Error: digest metadata that is not a SHA-256", location: "corrupt/short", wantName: "iceflow/corrupt/short", wantErr: corrupt},
		{
			name: "Error: bytes that do not match the recorded digest", location: "corrupt/mismatch", wantName: "iceflow/corrupt/mismatch",
			wantLocation: "az://warehouse/iceflow/corrupt/mismatch", readErr: mismatch,
		},
		{name: "Error: a dot-dot segment", location: "../catalog/current.pb", wantErr: invalid},
		{name: "Error: a dot segment", location: "catalog/./current.pb", wantErr: invalid},
		{name: "Error: an encoded dot-dot segment", location: "az://warehouse/iceflow/%2E%2E/catalog/current.pb", wantErr: invalid},
		{name: "Error: a leading slash", location: "/catalog/current.pb", wantErr: invalid},
		{name: "Error: an empty location", location: "", wantErr: invalid},
		{name: "Error: a backslash", location: `catalog\current.pb`, wantErr: invalid},
		{name: "Error: a control character", location: "catalog/\x00", wantErr: invalid},
		{name: "Error: an az:// location in another container", location: "az://other/iceflow/catalog/current.pb", wantErr: invalid},
		{name: "Error: an az:// location outside the prefix", location: "az://warehouse/other/catalog/current.pb", wantErr: invalid},
		{name: "Error: relative name exceeds even the maximum UTF-8 byte length", location: strings.Repeat("\U00010000", 1025), wantErr: invalid},
		{name: "Error: an az:// location past the prefix boundary", location: "az://warehouse/iceflow2/catalog/current.pb", wantErr: invalid},
		{name: "Error: an az:// location of the prefix itself", location: "az://warehouse/iceflow/", wantErr: invalid},
		{name: "Error: an az:// location with lowercase escapes", location: "az://warehouse/iceflow/data/100%2525%20na%c3%afve.parquet", wantErr: invalid},
		{name: "Error: an az:// location with an escaped slash", location: "az://warehouse/iceflow/catalog%2Fcurrent.pb", wantErr: invalid},
		{name: "Error: an az:// location with a query", location: "az://warehouse/iceflow/catalog/current.pb?comp=list", wantErr: invalid},
		{name: "Error: an az:// location with a fragment", location: "az://warehouse/iceflow/catalog/current.pb#f", wantErr: invalid},
		{name: "Error: an az:// location with an unescaped space", location: "az://warehouse/iceflow/data/100%2525 na%C3%AFve.parquet", wantErr: invalid},
	}
	for _, test := range tests {
		svc := newService()
		seed(svc)
		w := newWire(svc, nil)
		store := newStore(t, w, 1)

		obj, err := store.Get(t.Context(), test.location)
		sends := w.requests()
		switch {
		case test.wantName == "" && len(sends) != 0:
			t.Errorf("TestGet(%s): sent %d requests, want none", test.name, len(sends))
		case test.wantName != "" && (len(sends) != 1 || sends[0].method != http.MethodGet || sends[0].name != test.wantName):
			t.Errorf("TestGet(%s): got requests %+v, want one Get Blob of %q", test.name, sends, test.wantName)
		}
		if got := classOf(err); got != test.wantErr {
			t.Errorf("TestGet(%s): got err == %v (%+v), want %+v", test.name, err, got, test.wantErr)
		}
		if err != nil {
			if w.open() != 0 {
				t.Errorf("TestGet(%s): a failed Get left a response body open", test.name)
			}
			continue
		}
		b, _ := svc.get(test.wantName)
		recorded, _ := hex.DecodeString(b.metadata["iceflow_sha256"])
		want := model.ObjectRef{Location: test.wantLocation, Digest: model.Digest(recorded), Size: int64(len(b.data))}
		if obj.Ref != want || obj.ETag != blob.ETag(b.etag) {
			t.Errorf("TestGet(%s): got ref %+v and ETag %s, want %+v and %s", test.name, obj.Ref, obj.ETag, want, b.etag)
		}
		if tm := obj.Timing; !tm.Dispatched || tm.Sent.IsZero() || tm.Received.Before(tm.Sent) || tm.Server.IsZero() {
			t.Errorf("TestGet(%s): got timing %+v, want a dispatched request with a server time", test.name, tm)
		}
		data, err := io.ReadAll(obj.Body)
		if got := classOf(err); got != test.readErr {
			t.Errorf("TestGet(%s): reading got err == %v, want %+v", test.name, err, test.readErr)
		}
		if test.readErr == (class{}) && !bytes.Equal(data, test.wantData) {
			t.Errorf("TestGet(%s): read %q, want %q", test.name, data, test.wantData)
		}
		if err := obj.Body.Close(); err != nil || w.open() != 0 {
			t.Errorf("TestGet(%s): Close got err == %v with %d bodies open", test.name, err, w.open())
		}
	}
}

// stalling is a response body that returns its data and then waits for its request's context to end.
type stalling struct {
	ctx  context.Context
	data *bytes.Reader
}

func (s *stalling) Read(p []byte) (int, error) {
	if s.data.Len() > 0 {
		return s.data.Read(p[:min(len(p), 16)])
	}
	<-s.ctx.Done()
	return 0, s.ctx.Err()
}

func (s *stalling) Close() error { return nil }

// ending is a body that returns data and then, together with its last bytes, err. reads counts its reads.
type ending struct {
	data  []byte
	err   error
	reads int
}

func (e *ending) Read(p []byte) (int, error) {
	e.reads++
	n := copy(p, e.data)
	e.data = e.data[n:]
	if len(e.data) == 0 {
		return n, e.err
	}
	return n, nil
}

func (e *ending) ReadContext(_ context.Context, p []byte) (int, error) {
	return e.Read(p)
}

// unclosable is a response body whose Close fails with err after closing the body it wraps.
type unclosable struct {
	io.ReadCloser
	err error
}

func (u unclosable) Close() error {
	u.ReadCloser.Close()
	return u.err
}

// canceling is a response body that calls cancel before each read of the body it wraps, as a caller canceling
// concurrently might.
type canceling struct {
	io.ReadCloser
	cancel func()
}

// Read calls cancel and then reads the wrapped body.
func (c canceling) Read(p []byte) (int, error) {
	c.cancel()
	return c.ReadCloser.Read(p)
}

// TestGetResponses checks the SDK read boundary, including cancellation before body handoff, cleanup errors and integrity.
func TestGetResponses(t *testing.T) {
	t.Parallel()
	data := pattern(64 * sizes.KiB)
	corrupted := slices.Clone(data)
	corrupted[0] ^= 1
	readFailure := errors.New("connection reset")
	closeFailure := errors.New("connection close failed")

	tests := []struct {
		name string
		// change alters the fake service's answer to the one Get Blob request.
		change func(resp *http.Response)
		// cancelFirst cancels the Get's context before the body is read; cancelAfter cancels it after this many bytes
		// were read, and zero never cancels.
		cancelFirst bool
		cancelAfter int
		// closeAfter closes the body after this many bytes were read; zero reads to the end.
		closeAfter int
		// cancelInRead cancels the Get's context inside every body read, as a caller canceling concurrently might.
		cancelInRead bool
		// cancelOnReply ends the caller's context as the transport returns valid headers.
		cancelOnReply bool
		// noBytes requires the body to fail without transferring a byte.
		noBytes bool
		wantErr class
		readErr class
		// causes must each remain in the failed Get's or read's error chain.
		causes []error
	}{
		{name: "Success: a body read to its end"},
		{name: "Error: cancellation before response handoff", cancelOnReply: true, wantErr: canceled, causes: []error{context.Canceled}},
		{
			name: "Error: canceled response handoff preserves its cleanup fault", cancelOnReply: true, wantErr: canceled,
			causes: []error{context.Canceled, closeFailure},
			change: func(resp *http.Response) { resp.Body = unclosable{ReadCloser: resp.Body, err: closeFailure} },
		},
		{
			name: "Success: body progress resets the empty-read count before EOF",
			change: func(resp *http.Response) {
				resp.Body = io.NopCloser(&pausingBody{data: data, before: 99, after: 99})
			},
		},
		{
			name: "Error: transport makes no progress before EOF confirmation", readErr: temporary, causes: []error{io.ErrNoProgress},
			change: func(resp *http.Response) { resp.Body = io.NopCloser(&pausingBody{data: data, after: 100}) },
		},
		{
			name:    "Error: transport returns a negative count with EOF, which stays a secondary cause rather than the end",
			readErr: internal, noBytes: true, causes: []error{io.EOF},
			change: func(resp *http.Response) { r := newReader(nil, nil); r.count = -1; resp.Body = io.NopCloser(r) },
		},
		{
			name:    "Error: transport exceeds the read buffer's length within its capacity and returns an independent fault",
			readErr: internal, noBytes: true, causes: []error{readFailure},
			change: func(resp *http.Response) { r := newReader(nil, readFailure); r.count = 9; resp.Body = io.NopCloser(r) },
		},
		{
			name: "Error: transport exceeds both the read buffer and the blob's length", readErr: internal, noBytes: true,
			change: func(resp *http.Response) {
				r := newReader(nil, nil)
				r.count = len(data) + 1
				resp.Body = io.NopCloser(r)
			},
		},
		{
			name:    "Error: transport exceeds the read buffer as the caller cancels, keeping the read's permanent error and the cancellation",
			readErr: class{errors.CatInternal, errors.TypeInternal, true}, noBytes: true, cancelInRead: true,
			causes: []error{readFailure, errors.ErrPermanent, context.Canceled},
			change: func(resp *http.Response) {
				r := newReader(nil, errors.Join(readFailure, errors.ErrPermanent))
				r.count = 9
				resp.Body = io.NopCloser(r)
			},
		},
		{name: "Success: a body closed early is not read to its end", closeAfter: 10},
		{name: "Error: a buffered body read after the caller canceled", cancelFirst: true, readErr: canceled},
		{name: "Error: a body whose end is read after the caller canceled", cancelAfter: len(data), readErr: canceled},
		{
			name: "Error: a body that ends early keeps its wrapped unexpected EOF", readErr: unavailable, causes: []error{io.ErrUnexpectedEOF},
			change: func(resp *http.Response) {
				resp.Body = io.NopCloser(&ending{data: data[:len(data)/2], err: fmt.Errorf("connection closed: %w", io.ErrUnexpectedEOF)})
			},
		},
		{
			name: "Error: a body cut short by a canceled read keeps both causes", readErr: canceled,
			causes: []error{io.ErrUnexpectedEOF, context.Canceled},
			change: func(resp *http.Response) {
				resp.Body = io.NopCloser(&ending{data: data[:len(data)/2], err: errors.Join(io.ErrUnexpectedEOF, context.Canceled)})
			},
		},
		{
			name: "Error: a body longer than its length keeps the read error that came with the excess", readErr: mismatch,
			causes: []error{readFailure},
			change: func(resp *http.Response) {
				resp.Body = io.NopCloser(&ending{data: append(slices.Clone(data), "extra"...), err: readFailure})
			},
		},
		{
			name: "Error: a body that does not match its digest keeps the read error that came with its last bytes", readErr: mismatch,
			causes: []error{readFailure},
			change: func(resp *http.Response) { resp.Body = io.NopCloser(&ending{data: corrupted, err: readFailure}) },
		},
		{
			name: "Error: a complete body whose end comes with a cancellation of a live Get", readErr: canceled,
			causes: []error{io.EOF, context.Canceled},
			change: func(resp *http.Response) {
				resp.Body = io.NopCloser(&ending{data: data, err: errors.Join(io.EOF, context.Canceled)})
			},
		},
		{
			name: "Error: a complete body whose end comes with a transport failure", readErr: temporary, causes: []error{io.EOF, net.ErrClosed},
			change: func(resp *http.Response) {
				resp.Body = io.NopCloser(&ending{data: data, err: errors.Join(io.EOF, net.ErrClosed)})
			},
		},
		{
			name: "Error: a complete body whose end is an unexpected EOF is a transport failure, not a short body", readErr: temporary,
			causes: []error{io.ErrUnexpectedEOF},
			change: func(resp *http.Response) { resp.Body = io.NopCloser(&ending{data: data, err: io.ErrUnexpectedEOF}) },
		},
		{
			name: "Error: a complete body whose end joins io.EOF and an unexpected EOF is a transport failure keeping both", readErr: temporary,
			causes: []error{io.EOF, io.ErrUnexpectedEOF},
			change: func(resp *http.Response) {
				resp.Body = io.NopCloser(&ending{data: data, err: errors.Join(io.EOF, io.ErrUnexpectedEOF)})
			},
		},
		{
			name: "Error: a complete body whose wrapped end is permanent", causes: []error{io.EOF, errors.ErrPermanent},
			readErr: class{errors.CatResource, errors.TypeTemporaryUnavailable, true},
			change: func(resp *http.Response) {
				resp.Body = io.NopCloser(&ending{data: data, err: fmt.Errorf("stream reset: %w", errors.Join(io.EOF, errors.ErrPermanent))})
			},
		},
		{
			name: "Error: a body that ends before its length with a read failure keeps it", readErr: unavailable,
			causes: []error{io.EOF, readFailure},
			change: func(resp *http.Response) {
				resp.Body = io.NopCloser(&ending{data: data[:len(data)/2], err: errors.Join(io.EOF, readFailure)})
			},
		},
		{
			name: "Error: a body that ends before its length", readErr: unavailable,
			change: func(resp *http.Response) { resp.Body = io.NopCloser(bytes.NewReader(data[:len(data)/2])) },
		},
		{
			name: "Error: a body longer than its length", readErr: mismatch,
			change: func(resp *http.Response) {
				resp.Body = io.NopCloser(io.MultiReader(bytes.NewReader(data), strings.NewReader("extra")))
			},
		},
		{
			name: "Error: a body whose request is canceled while it is read", cancelAfter: 32, readErr: canceled,
			change: func(resp *http.Response) {
				resp.Body = &stalling{ctx: resp.Request.Context(), data: bytes.NewReader(data[:32])}
			},
		},
		{name: "Error: a response without a Date", wantErr: internal, change: func(resp *http.Response) { resp.Header.Del("Date") }},
		{name: "Error: ambiguous server time", wantErr: internal, change: func(resp *http.Response) { resp.Header.Add("Date", resp.Header.Get("Date")) }},
		{name: "Error: a response without an ETag", wantErr: internal, change: func(resp *http.Response) { resp.Header.Del("ETag") }},
		{name: "Error: response has two different ETags", wantErr: internal, change: func(resp *http.Response) { resp.Header.Add("ETag", `"other"`) }},
		{name: "Error: response repeats its ETag", wantErr: internal, change: func(resp *http.Response) { resp.Header.Add("ETag", resp.Header.Get("ETag")) }},
		{name: "Error: custom transport repeats its ETag under another spelling", wantErr: internal, change: func(resp *http.Response) { resp.Header["etag"] = []string{`"other"`} }},
		{name: "Error: a response with a weak ETag", wantErr: internal, change: func(resp *http.Response) { resp.Header.Set("ETag", `W/"0x1"`) }},
		{name: "Error: conflicting content lengths", wantErr: internal, change: func(resp *http.Response) { resp.Header.Add("Content-Length", "0") }},
		{name: "Error: signed content length", wantErr: internal, change: func(resp *http.Response) { resp.Header.Set("Content-Length", "+"+resp.Header.Get("Content-Length")) }},
		{name: "Error: partial response under a noncanonical header spelling", wantErr: internal, change: func(resp *http.Response) { resp.Header["content-range"] = []string{"bytes 0-9/65536"} }},
		{name: "Error: empty structured encoding header", wantErr: internal, change: func(resp *http.Response) { resp.Header.Set("x-ms-structured-body", "") }},
		{
			name: "Error: a partial response", wantErr: internal,
			change: func(resp *http.Response) { resp.Header.Set("Content-Range", "bytes 0-9/65536") },
		},
		{
			name: "Error: a 206 response", wantErr: internal,
			change: func(resp *http.Response) {
				resp.StatusCode, resp.Status = http.StatusPartialContent, "206 Partial Content"
			},
		},
		{
			name: "Error: a response repeats the digest header with conflicting data", wantErr: corrupt,
			change: func(resp *http.Response) {
				resp.Header.Add("x-ms-meta-iceflow_sha256", strings.Repeat("0", 64))
			},
		},
		{
			name: "Error: a response repeats the same digest header", wantErr: corrupt,
			change: func(resp *http.Response) {
				resp.Header.Add("x-ms-meta-iceflow_sha256", resp.Header.Get("x-ms-meta-iceflow_sha256"))
			},
		},
		{
			name: "Error: a response with two digest metadata values", wantErr: corrupt,
			change: func(resp *http.Response) {
				resp.Header["x-ms-meta-ICEFLOW_SHA256"] = []string{resp.Header.Get("x-ms-meta-iceflow_sha256")}
			},
		},
		{
			name: "Error: a response without an ETag whose body fails to close keeps both failures", wantErr: internal,
			causes: []error{closeFailure},
			change: func(resp *http.Response) {
				resp.Header.Del("ETag")
				resp.Body = unclosable{ReadCloser: resp.Body, err: closeFailure}
			},
		},
		{
			name:    "Error: a response without an ETag whose body fails to close with a permanent error stays retryable and keeps both failures",
			wantErr: internal, causes: []error{closeFailure, errors.ErrPermanent},
			change: func(resp *http.Response) {
				resp.Header.Del("ETag")
				resp.Body = unclosable{ReadCloser: resp.Body, err: errors.ErrInvalidArgument(t.Context(), closeFailure)}
			},
		},
		{
			name:    "Error: a response without an ETag whose body fails to close with the bare permanent marker stays retryable and keeps it",
			wantErr: internal, causes: []error{errors.ErrPermanent},
			change: func(resp *http.Response) {
				resp.Header.Del("ETag")
				resp.Body = unclosable{ReadCloser: resp.Body, err: errors.ErrPermanent}
			},
		},
		{
			name: "Error: a corrupt response whose body fails to close stays permanent and keeps both failures", wantErr: corrupt,
			causes: []error{closeFailure},
			change: func(resp *http.Response) {
				resp.Header["x-ms-meta-ICEFLOW_SHA256"] = []string{resp.Header.Get("x-ms-meta-iceflow_sha256")}
				resp.Body = unclosable{ReadCloser: resp.Body, err: closeFailure}
			},
		},
	}
	for _, test := range tests {
		svc := newService()
		svc.seed("iceflow/data/part.parquet", data)
		ctx, cancel := context.WithCancel(t.Context())
		w := newWire(svc, func(req *http.Request, serve func() *http.Response) (*http.Response, error) {
			resp := serve()
			resp.Request = req
			if test.change != nil {
				test.change(resp)
			}
			if test.cancelInRead {
				resp.Body = canceling{ReadCloser: resp.Body, cancel: cancel}
			}
			if test.cancelOnReply {
				cancel()
			}
			return resp, nil
		})
		store := newStore(t, w, 1)

		obj, err := store.Get(ctx, "data/part.parquet")
		if test.cancelOnReply && (len(w.requests()) != 1 || obj != (blob.Object{})) {
			t.Errorf("TestGetResponses(%s): expected one request and no object on canceled handoff", test.name)
		}
		if got := selected(err); got != test.wantErr {
			t.Errorf("TestGetResponses(%s): got err == %v (%+v), want %+v", test.name, err, got, test.wantErr)
		}
		if err != nil {
			if w.open() != 0 || obj.Body != nil {
				t.Errorf("TestGetResponses(%s): a failed Get retained or returned a response body", test.name)
			}
			if _, ok := errors.AsType[errors.Error](err); !ok {
				t.Errorf("TestGetResponses(%s): got a %T, want it to carry its classification as an errors.Error", test.name, err)
			}
			for _, cause := range test.causes {
				if !errors.Is(err, cause) {
					t.Errorf("TestGetResponses(%s): got err == %v, want it to keep %v", test.name, err, cause)
				}
			}
			cancel()
			continue
		}
		if test.cancelFirst {
			cancel()
		}
		var read []byte
		// buf's spare capacity shows that a read count is checked against its length, not its capacity.
		buf := make([]byte, 8, 16)
		for err == nil && (test.closeAfter == 0 || len(read) < test.closeAfter) {
			var n int
			n, err = obj.Body.Read(buf)
			if n < 0 || n > len(buf) {
				t.Errorf("TestGetResponses(%s): Read returned count %d for a buffer of %d bytes", test.name, n, len(buf))
				break
			}
			read = append(read, buf[:n]...)
			if test.cancelAfter != 0 && len(read) == test.cancelAfter {
				cancel()
			}
		}
		clean := err == io.EOF
		if clean {
			err = nil
		}
		if test.readErr != (class{}) && clean {
			t.Errorf("TestGetResponses(%s): the body ended with a bare io.EOF, want a failure", test.name)
		}
		if got := classOf(err); got != test.readErr {
			t.Errorf("TestGetResponses(%s): reading got err == %v, want %+v", test.name, err, test.readErr)
		}
		if test.readErr == canceled && !errors.Is(err, context.Canceled) {
			t.Errorf("TestGetResponses(%s): got err == %v, want it to wrap context.Canceled", test.name, err)
		}
		for _, cause := range test.causes {
			if !errors.Is(err, cause) {
				t.Errorf("TestGetResponses(%s): got err == %v, want it to keep %v", test.name, err, cause)
			}
		}
		if test.readErr == (class{}) && test.closeAfter == 0 && !bytes.Equal(read, data) {
			t.Errorf("TestGetResponses(%s): read %d bytes that differ from the blob", test.name, len(read))
		}
		if test.noBytes && len(read) != 0 {
			t.Errorf("TestGetResponses(%s): transferred %d bytes before failing, want none", test.name, len(read))
		}
		// A failure is sticky: the next Read returns no bytes and the same failure without reading the body again. The
		// wire's tally sums reported counts, so it shows a repeated read whenever that read reports a nonzero count.
		if test.readErr != (class{}) {
			before := w.bodies[0].read
			n, again := obj.Body.Read(buf)
			if n != 0 || classOf(again) != test.readErr || w.bodies[0].read != before {
				t.Errorf("TestGetResponses(%s): a Read after the failure got %d bytes and err == %v, reading %d body bytes, want the same failure without reading the body", test.name, n, again, w.bodies[0].read-before)
			}
		}
		if err := obj.Body.Close(); err != nil {
			t.Errorf("TestGetResponses(%s): Close got err == %v", test.name, err)
		}
		if test.closeAfter != 0 && (w.bodies[0].read >= len(data) || w.open() != 0) {
			t.Errorf("TestGetResponses(%s): read %d of %d bytes with %d bodies open, want an early close", test.name, w.bodies[0].read, len(data), w.open())
		}
		cancel()
	}
}

// ops names each request by its comp query parameter, or by its method when it has none.
func ops(sends []sent) []string {
	names := make([]string, 0, len(sends))
	for _, s := range sends {
		if comp := s.query.Get("comp"); comp != "" {
			names = append(names, comp)
			continue
		}
		names = append(names, s.method)
	}
	return names
}

func TestPut(t *testing.T) {
	t.Parallel()
	small := []byte("current snapshot")
	large := pattern(2*chunk + 1)
	stale := blob.ETag(`"0x9"`)
	readFailure := errors.New("disk read failed")

	tests := []struct {
		name     string
		location string
		data     []byte
		// size, when set, replaces len(data) as the declared Size.
		size isset.Int64
		// sum, when set, replaces the SHA-256 of data; noSum leaves SHA256 zero.
		sum         model.Digest
		noSum       bool
		nilReader   bool
		ifMatch     blob.ETag
		ifNoneMatch bool
		// current makes IfMatch the ETag of the seeded blob.
		current bool
		readErr error
		// count is the body's reported read count as in reader.
		count int
		// cancel cancels the Put's context during each body read.
		cancel bool
		// wantName is the full blob name; empty means no request may be sent.
		wantName string
		wantOps  []string
		wantErr  class
		// causes must each remain in the error's chain.
		causes []error
	}{
		{
			name: "Success: an immutable create of a small blob is one Put Blob", location: "catalog/new.pb", data: small,
			ifNoneMatch: true, wantName: "iceflow/catalog/new.pb", wantOps: []string{http.MethodPut},
		},
		{
			name: "Success: an empty blob", location: "catalog/empty", data: []byte{}, ifNoneMatch: true,
			wantName: "iceflow/catalog/empty", wantOps: []string{http.MethodPut},
		},
		{
			name: "Success: a replacement of the version with the matching ETag", location: "catalog/current.pb", data: small,
			current: true, wantName: "iceflow/catalog/current.pb", wantOps: []string{http.MethodPut},
		},
		{
			name: "Success: a canonical az:// location", location: "az://warehouse/iceflow/data/100%2525%20na%C3%AFve.parquet",
			data: small, ifNoneMatch: true, wantName: "iceflow/data/100%25 naïve.parquet", wantOps: []string{http.MethodPut},
		},
		{
			name: "Success: a blob of exactly one chunk is one Put Blob", location: "data/one", data: pattern(chunk),
			ifNoneMatch: true, wantName: "iceflow/data/one", wantOps: []string{http.MethodPut},
		},
		{
			name: "Success: a larger blob is staged in chunks and committed once", location: "data/large", data: large,
			ifNoneMatch: true, wantName: "iceflow/data/large", wantOps: []string{"block", "block", "block", "blocklist"},
		},
		{
			name: "Success: a larger replacement commits under the matching ETag", location: "catalog/current.pb", data: large,
			current: true, wantName: "iceflow/catalog/current.pb", wantOps: []string{"block", "block", "block", "blocklist"},
		},
		{
			name: "Error: an immutable create of a blob that exists", location: "catalog/current.pb", data: small,
			ifNoneMatch: true, wantName: "iceflow/catalog/current.pb", wantOps: []string{http.MethodPut}, wantErr: precondition,
		},
		{
			name: "Error: a replacement of a version that changed", location: "catalog/current.pb", data: small, ifMatch: stale,
			wantName: "iceflow/catalog/current.pb", wantOps: []string{http.MethodPut}, wantErr: precondition,
		},
		{
			name:     "Error: a larger replacement of a version that changed stages blocks but its commit is refused",
			location: "catalog/current.pb", data: large, ifMatch: stale, wantName: "iceflow/catalog/current.pb",
			wantOps: []string{"block", "block", "block", "blocklist"}, wantErr: precondition,
		},
		{
			name: "Error: a body shorter than Size", location: "catalog/new.pb", data: small, size: isset.Int64{}.Set(int64(len(small)) + 1),
			ifNoneMatch: true, wantName: "iceflow/catalog/new.pb", wantErr: invalid,
		},
		{
			name: "Error: a body longer than Size", location: "catalog/new.pb", data: small, size: isset.Int64{}.Set(int64(len(small)) - 1),
			sum: digest(small[:len(small)-1]), ifNoneMatch: true, wantName: "iceflow/catalog/new.pb", wantErr: invalid,
		},
		{
			name: "Error: a declared empty body that is not empty", location: "catalog/new.pb", data: small,
			size: isset.Int64{}.Set(0), sum: digest(nil), ifNoneMatch: true, wantName: "iceflow/catalog/new.pb", wantErr: invalid,
		},
		{
			name: "Error: a body that does not match SHA256", location: "catalog/new.pb", data: small, sum: digest([]byte("other")),
			ifNoneMatch: true, wantName: "iceflow/catalog/new.pb", wantErr: invalid,
		},
		{
			name: "Error: a larger body that does not match SHA256 is staged but never committed", location: "data/large",
			data: large, sum: digest(small), ifNoneMatch: true, wantName: "iceflow/data/large",
			wantOps: []string{"block", "block"}, wantErr: invalid,
		},
		{
			name: "Error: a larger body shorter than Size is staged but never committed", location: "data/large",
			data: large[:2*chunk], size: isset.Int64{}.Set(int64(len(large))), ifNoneMatch: true, wantName: "iceflow/data/large",
			wantOps: []string{"block", "block"}, wantErr: invalid,
		},
		{
			name: "Error: a larger body longer than Size is staged but never committed", location: "data/large",
			data: large, size: isset.Int64{}.Set(2 * chunk), sum: digest(large[:2*chunk]), ifNoneMatch: true, wantName: "iceflow/data/large",
			wantOps: []string{"block"}, wantErr: invalid,
		},
		{
			name: "Error: a body that fails to read", location: "catalog/new.pb", data: small, readErr: readFailure,
			ifNoneMatch: true, wantName: "iceflow/catalog/new.pb", wantErr: internal,
		},
		{
			name: "Error: a body that reports a negative read count", location: "catalog/new.pb", data: small, count: -1,
			ifNoneMatch: true, wantName: "iceflow/catalog/new.pb", wantErr: internal,
		},
		{
			name: "Error: a body that reports reading more than it was given", location: "catalog/new.pb", data: small,
			count: 2*chunk + 1, ifNoneMatch: true, wantName: "iceflow/catalog/new.pb", wantErr: internal,
		},
		{
			name:     "Error: a body's impossible read count keeps the read's permanent error and the caller's cancellation",
			location: "catalog/new.pb", data: []byte{}, count: 2, readErr: errors.Join(readFailure, errors.ErrPermanent), cancel: true,
			ifNoneMatch: true, wantName: "iceflow/catalog/new.pb", wantErr: class{errors.CatInternal, errors.TypeInternal, true},
			causes: []error{readFailure, errors.ErrPermanent, context.Canceled},
		},
		{
			name:     "Error: a body's negative read count keeps the read's permanent error and the caller's cancellation",
			location: "catalog/new.pb", data: []byte{}, count: -1, readErr: errors.Join(readFailure, errors.ErrPermanent), cancel: true,
			ifNoneMatch: true, wantName: "iceflow/catalog/new.pb", wantErr: class{errors.CatInternal, errors.TypeInternal, true},
			causes: []error{readFailure, errors.ErrPermanent, context.Canceled},
		},
		{name: "Error: a negative Size", location: "catalog/new.pb", data: small, size: isset.Int64{}.Set(-1), ifNoneMatch: true, wantErr: invalid},
		{
			name: "Error: a Size above the block-list ceiling", location: "catalog/new.pb", data: small,
			size: isset.Int64{}.Set(50_000*chunk + 1), ifNoneMatch: true, wantErr: invalid,
		},
		{name: "Error: no SHA256", location: "catalog/new.pb", data: small, noSum: true, ifNoneMatch: true, wantErr: invalid},
		{name: "Error: typed-nil body cannot supply even an empty blob", location: "catalog/new.pb", nilReader: true, ifNoneMatch: true, wantErr: invalid},
		{name: "Error: a location outside the prefix", location: "../other/new.pb", data: small, ifNoneMatch: true, wantErr: invalid},
		{name: "Error: an az:// location in another container", location: "az://other/iceflow/new.pb", data: small, ifNoneMatch: true, wantErr: invalid},
	}
	for _, test := range tests {
		svc := newService()
		etag := blob.ETag(svc.seed("iceflow/catalog/current.pb", []byte("previous snapshot")))
		w := newWire(svc, nil)
		store := newStore(t, w, 1)
		args := blob.PutArgs{
			Location: test.location, Size: int64(len(test.data)), SHA256: digest(test.data), IfMatch: test.ifMatch,
			IfNoneMatch: test.ifNoneMatch,
		}
		if test.size.IsSet() {
			args.Size = test.size.V()
		}
		if test.sum != (model.Digest{}) {
			args.SHA256 = test.sum
		}
		if test.noSum {
			args.SHA256 = model.Digest{}
		}
		if test.current {
			args.IfMatch = etag
		}
		ctx, cancel := context.WithCancel(t.Context())
		src := newReader(test.data, test.readErr)
		src.count = test.count
		if test.cancel {
			src.cancel = cancel
		}
		args.Body = src
		if test.nilReader {
			args.Body = (*reader)(nil)
		}
		before, existed := svc.get(test.wantName)

		result, err := store.Put(ctx, args)
		cancel()
		if got := classOf(err); got != test.wantErr {
			t.Errorf("TestPut(%s): got err == %v (%+v), want %+v", test.name, err, got, test.wantErr)
		}
		for _, cause := range test.causes {
			if !errors.Is(err, cause) {
				t.Errorf("TestPut(%s): got err == %v, want it to keep %v", test.name, err, cause)
			}
		}
		if got := ops(w.requests()); !slices.Equal(got, test.wantOps) {
			t.Errorf("TestPut(%s): sent %v, want %v", test.name, got, test.wantOps)
		}
		if src.closed || w.open() != 0 {
			t.Errorf("TestPut(%s): closed the caller's body (%v) or left %d response bodies open", test.name, src.closed, w.open())
		}
		ids := map[string]bool{}
		for _, s := range w.requests() {
			id := s.query.Get("blockid")
			if s.query.Get("comp") != "block" {
				continue
			}
			for other := range ids {
				if len(other) != len(id) {
					t.Errorf("TestPut(%s): block IDs %q and %q differ in length", test.name, other, id)
				}
			}
			if len(s.body) > chunk || ids[id] {
				t.Errorf("TestPut(%s): staged a block of %d bytes with the reused ID %v", test.name, len(s.body), ids[id])
			}
			ids[id] = true
		}
		after, exists := svc.get(test.wantName)
		if err != nil {
			if exists != existed || after.etag != before.etag {
				t.Errorf("TestPut(%s): a failed Put changed the blob", test.name)
			}
			continue
		}
		want := hex.EncodeToString(args.SHA256[:])
		if !exists || !bytes.Equal(after.data, test.data) || after.metadata["iceflow_sha256"] != want {
			t.Errorf("TestPut(%s): stored %d bytes with digest %q, want %d bytes with digest %q", test.name, len(after.data), after.metadata["iceflow_sha256"], len(test.data), want)
		}
		if tm := result.Timing; result.ETag != blob.ETag(after.etag) || !tm.Dispatched || tm.Server.IsZero() || tm.Received.Before(tm.Sent) {
			t.Errorf("TestPut(%s): got %+v, want the stored ETag %s with dispatched timing", test.name, result, after.etag)
		}
	}
}

// TestPutRejectsConflictingConditions shows that a Put whose conditions conflict, are missing or are malformed is
// refused before anything is read, sent or changed, while the current IfMatch alone replaces the blob. The nil lease
// ID, LeaseID's zero value, means no lease and sends no lease ID.
func TestPutRejectsConflictingConditions(t *testing.T) {
	t.Parallel()
	data := []byte("current snapshot")

	tests := []struct {
		name        string
		ifMatch     blob.ETag
		ifNoneMatch bool
		// current makes IfMatch the ETag of the seeded blob.
		current bool
		leaseID blob.LeaseID
		wantErr class
	}{
		{name: "Success: the current IfMatch alone, under the nil lease ID that means no lease", current: true, leaseID: nilLease},
		{name: "Error: both IfMatch and IfNoneMatch", current: true, ifNoneMatch: true, wantErr: invalid},
		{name: "Error: both conditions with a stale IfMatch", ifMatch: `"0x9"`, ifNoneMatch: true, wantErr: invalid},
		{name: "Error: neither condition, which would overwrite unguarded", wantErr: invalid},
		{name: "Error: a lease without a condition", leaseID: leaseA, wantErr: invalid},
		{name: "Error: a weak IfMatch", ifMatch: `W/"0x1"`, wantErr: invalid},
		{name: "Error: an unquoted IfMatch", ifMatch: "0x1", wantErr: invalid},
		{name: "Error: the IfMatch wildcard", ifMatch: "*", wantErr: invalid},
		{name: "Error: a lease that this client never acquired", current: true, leaseID: leaseA, wantErr: invalid},
	}
	for _, test := range tests {
		svc := newService()
		etag := blob.ETag(svc.seed(leased, []byte("previous snapshot")))
		w := newWire(svc, nil)
		store := newStore(t, w, 1)
		src := newReader(data, nil)
		args := blob.PutArgs{
			Location: "catalog/current.pb", Body: src, Size: int64(len(data)), SHA256: digest(data),
			IfMatch: test.ifMatch, IfNoneMatch: test.ifNoneMatch, LeaseID: test.leaseID,
		}
		if test.current {
			args.IfMatch = etag
		}

		result, err := store.Put(t.Context(), args)
		if got := classOf(err); got != test.wantErr || (err == nil) != (test.wantErr == class{}) {
			t.Errorf("TestPutRejectsConflictingConditions(%s): got err == %v (%+v), want %+v", test.name, err, got, test.wantErr)
		}
		after, _ := svc.get(leased)
		if err != nil {
			if n := len(w.requests()); n != 0 {
				t.Errorf("TestPutRejectsConflictingConditions(%s): sent %d requests, want none", test.name, n)
			}
			if src.data.Len() != len(data) || src.closed {
				t.Errorf("TestPutRejectsConflictingConditions(%s): read the body (%d unread) or closed it (%v)", test.name, src.data.Len(), src.closed)
			}
			if blob.ETag(after.etag) != etag || string(after.data) != "previous snapshot" {
				t.Errorf("TestPutRejectsConflictingConditions(%s): changed the blob", test.name)
			}
			continue
		}
		sends := w.requests()
		if got := ops(sends); !slices.Equal(got, []string{http.MethodPut}) || sends[0].header.Get("x-ms-lease-id") != "" || src.data.Len() != 0 || src.closed || w.open() != 0 {
			t.Errorf("TestPutRejectsConflictingConditions(%s): sent %v, left %d bytes unread, closed the body %v, left %d bodies open, want one Put Blob of the whole body without a lease ID", test.name, got, src.data.Len(), src.closed, w.open())
		}
		if !bytes.Equal(after.data, data) || result.ETag != blob.ETag(after.etag) || result.ETag == etag {
			t.Errorf("TestPutRejectsConflictingConditions(%s): the blob holds %q with ETag %s and the result %s, want the new bytes under a new ETag", test.name, after.data, after.etag, result.ETag)
		}
	}
}

// TestPutEOFWithLastBytes checks bodies that report io.EOF together with their last bytes, as io.Reader permits. A
// body that ends with a full chunk while Size is not yet reached is refused at once, before that chunk is staged.
func TestPutEOFWithLastBytes(t *testing.T) {
	t.Parallel()
	data := pattern(2 * chunk)

	tests := []struct {
		name      string
		data      []byte
		size      int64
		wantOps   []string
		wantReads int
		wantErr   class
	}{
		{name: "Success: one chunk that ends the body", data: data[:chunk], size: chunk, wantOps: []string{http.MethodPut}, wantReads: 1},
		{
			name: "Success: two chunks, the second ending the body", data: data, size: 2 * chunk,
			wantOps: []string{"block", "block", "blocklist"}, wantReads: 2,
		},
		{name: "Error: a whole chunk that ends the body one byte before Size", data: data[:chunk], size: chunk + 1, wantReads: 1, wantErr: invalid},
	}
	for _, test := range tests {
		svc := newService()
		w := newWire(svc, nil)
		store := newStore(t, w, 1)
		src := &ending{data: test.data, err: io.EOF}

		_, err := store.Put(t.Context(), blob.PutArgs{Location: "data/new", Body: src, Size: test.size, SHA256: digest(test.data), IfNoneMatch: true})
		if got := classOf(err); got != test.wantErr {
			t.Errorf("TestPutEOFWithLastBytes(%s): got err == %v (%+v), want %+v", test.name, err, got, test.wantErr)
		}
		if got := ops(w.requests()); !slices.Equal(got, test.wantOps) || src.reads != test.wantReads {
			t.Errorf("TestPutEOFWithLastBytes(%s): sent %v after %d reads, want %v after %d", test.name, got, src.reads, test.wantOps, test.wantReads)
		}
		stored, exists := svc.get("iceflow/data/new")
		if exists != (err == nil) || err == nil && !bytes.Equal(stored.data, test.data) {
			t.Errorf("TestPutEOFWithLastBytes(%s): stored %d bytes (exists %v), want the body only on success", test.name, len(stored.data), exists)
		}
	}
}

// pausingBody emits a finite run of empty reads before the data and another before EOF.
type pausingBody struct {
	data          []byte
	before, after int
	reads         int
}

// ReadContext reads the same finite schedule as Read without requiring a transport.
func (b *pausingBody) ReadContext(_ context.Context, p []byte) (int, error) {
	return b.Read(p)
}

// Read returns each pause without waiting, then supplies the declared bytes or EOF.
func (b *pausingBody) Read(p []byte) (int, error) {
	b.reads++
	switch {
	case b.before > 0:
		b.before--
	case len(b.data) > 0:
		n := copy(p, b.data)
		b.data = b.data[n:]
		return n, nil
	case b.after > 0:
		b.after--
	default:
		return 0, io.EOF
	}
	return 0, nil
}

// TestPutBodyProgress checks the payload and final EOF probe independently, including after a staged block.
func TestPutBodyProgress(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name                string
		size, before, after int
		reads               int
		wantOps             []string
		wantErr             bool
	}{
		{"Success: a byte resets the empty-read count before EOF", 1, 99, 99, 200, []string{http.MethodPut}, false},
		{"Error: no payload progress", 1, 100, 0, 100, nil, true},
		{"Error: no EOF confirmation for an empty create", 0, 0, 100, 100, nil, true},
		{"Error: no EOF confirmation after staging", chunk + 1, 0, 100, 102, []string{"block"}, true},
	}
	for _, test := range tests {
		w := newWire(newService(), nil)
		store := newStore(t, w, 1)
		data := pattern(test.size)
		body := &pausingBody{data: data, before: test.before, after: test.after}
		result, err := store.Put(t.Context(), blob.PutArgs{Location: "data/progress", Body: body, Size: int64(len(data)), SHA256: digest(data), IfNoneMatch: true})
		if (err != nil) != test.wantErr || test.wantErr && (!errors.Is(err, io.ErrNoProgress) || result.ETag != "") {
			t.Errorf("%s: unexpected result %+v, error %v", test.name, result, err)
		}
		if got := ops(w.requests()); body.reads != test.reads || !slices.Equal(got, test.wantOps) {
			t.Errorf("%s: got %d reads and %v requests, want %d and %v", test.name, body.reads, got, test.reads, test.wantOps)
		}
	}
}

// stall makes the wire hold matching requests until their context ends, as an unresponsive service would.
func stall(match func(*http.Request) bool) hook {
	return func(req *http.Request, serve func() *http.Response) (*http.Response, error) {
		if match(req) {
			<-req.Context().Done()
			return nil, req.Context().Err()
		}
		return serve(), nil
	}
}

// expire makes the wire answer matching requests as a transport whose request deadline passed after sending them
// would, while the caller's context stays live. A matching request without a deadline gets an error that is not a
// deadline, so a test also learns whether the request was bounded at all.
func expire(match func(*http.Request) bool) hook {
	return func(req *http.Request, serve func() *http.Response) (*http.Response, error) {
		if !match(req) {
			return serve(), nil
		}
		if _, ok := req.Context().Deadline(); !ok {
			return nil, errors.New("expire: the request has no deadline")
		}
		return nil, fmt.Errorf("expire: awaiting the answer: %w", context.DeadlineExceeded)
	}
}

func comp(name string) func(*http.Request) bool {
	return func(req *http.Request) bool { return req.URL.Query().Get("comp") == name }
}

// stalled is a Put body that delivers data and then reports its end, unless stall makes it wait for its context
// first, as a body fed by an unresponsive peer would. It records its reads and whether anyone closed it.
type stalled struct {
	data []byte
	// stall is where the body waits: "first" before any data or "end" when its end is confirmed.
	stall string
	// late makes the body return a byte, not an error, once its context ends.
	late bool
	// cancel, when set, cancels the caller's context as the body starts to wait.
	cancel context.CancelFunc
	reads  int
	closed bool
}

func (s *stalled) ReadContext(ctx context.Context, p []byte) (int, error) {
	s.reads++
	switch {
	case s.stall != "first" && len(s.data) > 0:
		n := copy(p, s.data)
		s.data = s.data[n:]
		return n, nil
	case s.stall == "":
		return 0, io.EOF
	}
	if s.cancel != nil {
		s.cancel()
	}
	// The guard only bounds a broken test; an ended context wins even when the guard fires at the same time.
	if _, r := chans.Get(ctx, time.After(10*time.Second)); r == chans.ResultOK {
		return 0, errors.New("stalled body: its context never ended")
	}
	if s.late {
		return copy(p, "x"), nil
	}
	return 0, fmt.Errorf("stalled body: %w", ctx.Err())
}

func (s *stalled) Close() error {
	s.closed = true
	return nil
}

func TestPutTimeout(t *testing.T) {
	t.Parallel()
	small := []byte("current snapshot")
	large := pattern(2*chunk + 1)

	tests := []struct {
		name          string
		hook          hook
		uploadTimeout time.Duration
		// callerTimeout, when set, is the deadline of the caller's context.
		callerTimeout time.Duration
		// canceled cancels the caller's context before Put; cancel makes the body cancel it while it waits.
		canceled, cancel bool
		// cancelOn, when set, makes the wire cancel the caller's context once it has received a matching request,
		// and then hold that request until its context ends.
		cancelOn func(*http.Request) bool
		data     []byte
		// stall and late configure the body as in stalled.
		stall   string
		late    bool
		wantErr class
		// cause is the context error the result must wrap; nil means context.DeadlineExceeded.
		cause error
		// wantDispatched is whether the final request was sent.
		wantDispatched bool
	}{
		{
			name: "Error: the upload timeout ends a stalled block and nothing is committed", hook: stall(comp("block")),
			uploadTimeout: 100 * time.Millisecond, data: large, wantErr: deadline,
		},
		{
			name: "Error: the upload timeout spans all of a Put's requests",
			hook: func(req *http.Request, serve func() *http.Response) (*http.Response, error) {
				if _, r := chans.Get(req.Context(), time.After(150*time.Millisecond)); r != chans.ResultOK {
					return nil, req.Context().Err()
				}
				return serve(), nil
			},
			uploadTimeout: 400 * time.Millisecond, data: large, wantErr: deadline,
		},
		{
			name: "Error: an earlier caller deadline wins over the upload timeout", hook: stall(comp("block")),
			uploadTimeout: time.Hour, callerTimeout: 100 * time.Millisecond, data: large, wantErr: deadline,
		},
		{
			name: "Error: a final Put Blob that meets its upload deadline once sent may have committed",
			hook: expire(comp("")), uploadTimeout: time.Hour, data: small, wantErr: indeterminate, wantDispatched: true,
		},
		{
			name: "Error: a final Put Block List that meets its upload deadline once sent may have committed",
			hook: expire(comp("blocklist")), uploadTimeout: time.Hour, data: large, wantErr: indeterminate,
			wantDispatched: true,
		},
		{
			name: "Error: a final Put Blob whose caller canceled once it was sent may have committed", cancelOn: comp(""),
			uploadTimeout: time.Hour, data: small, wantErr: indeterminate, cause: context.Canceled, wantDispatched: true,
		},
		{
			name: "Error: the upload timeout ends a body waiting for its first bytes", stall: "first",
			uploadTimeout: 100 * time.Millisecond, data: small, wantErr: deadline,
		},
		{
			name: "Error: the upload timeout ends a body waiting to confirm its end", stall: "end",
			uploadTimeout: 100 * time.Millisecond, data: small, wantErr: deadline,
		},
		{
			name:  "Error: the upload timeout ends a staged body waiting to confirm its end and nothing is committed",
			stall: "end", uploadTimeout: 500 * time.Millisecond, data: pattern(chunk + 1), wantErr: deadline,
		},
		{
			name: "Error: a byte the body returns after the upload timeout is discarded", stall: "end", late: true,
			uploadTimeout: 100 * time.Millisecond, data: small, wantErr: deadline,
		},
		{
			name: "Error: an earlier caller deadline ends a waiting body", stall: "first", uploadTimeout: time.Hour,
			callerTimeout: 100 * time.Millisecond, data: small, wantErr: deadline,
		},
		{
			name: "Error: the caller's cancellation ends a waiting body", stall: "first", cancel: true,
			uploadTimeout: time.Hour, data: small, wantErr: canceled, cause: context.Canceled,
		},
		{
			name: "Error: a caller context that already ended reads nothing", canceled: true, uploadTimeout: time.Hour,
			data: small, wantErr: canceled, cause: context.Canceled,
		},
	}
	for _, test := range tests {
		var ctx context.Context
		var cancel context.CancelFunc
		if test.callerTimeout != 0 {
			ctx, cancel = context.WithTimeout(t.Context(), test.callerTimeout)
		} else {
			ctx, cancel = context.WithCancel(t.Context())
		}
		hook := test.hook
		if test.cancelOn != nil {
			hook = func(req *http.Request, serve func() *http.Response) (*http.Response, error) {
				if test.cancelOn(req) {
					cancel()
				}
				return stall(test.cancelOn)(req, serve)
			}
		}
		svc := newService()
		w := newWire(svc, hook)
		store, err := blob.New(t.Context(), blob.NewArgs{
			AccountURL: account, Container: container, Prefix: prefix, CredentialMode: blob.CredentialManagedIdentity,
			UploadTimeout: test.uploadTimeout, LeaseAcquisitions: 1,
		}, blob.WithTransport(w), blob.WithCredentials(credentials{}))
		if err != nil {
			cancel()
			t.Fatalf("TestPutTimeout(%s): New: %v", test.name, err)
		}
		if test.canceled {
			cancel()
		}
		src := &stalled{data: test.data, stall: test.stall, late: test.late}
		if test.cancel {
			src.cancel = cancel
		}
		args := blob.PutArgs{Location: "data/new", Body: src, Size: int64(len(test.data)), SHA256: digest(test.data), IfNoneMatch: true}
		cause := test.cause
		if cause == nil {
			cause = context.DeadlineExceeded
		}

		start := time.Now()
		result, err := store.Put(ctx, args)
		elapsed := time.Since(start)
		cancel()
		if got := classOf(err); got != test.wantErr || !errors.Is(err, cause) {
			t.Errorf("TestPutTimeout(%s): got err == %v, want %+v wrapping %v", test.name, err, test.wantErr, cause)
		}
		if test.canceled && src.reads != 0 {
			t.Errorf("TestPutTimeout(%s): read the body %d times after the caller's context ended", test.name, src.reads)
		}
		if result.Timing.Dispatched != test.wantDispatched || result.ETag != "" {
			t.Errorf("TestPutTimeout(%s): got %+v, want Dispatched %v and no ETag", test.name, result, test.wantDispatched)
		}
		if got := ops(w.requests()); slices.Contains(got, "blocklist") != (test.wantDispatched && len(test.data) > chunk) {
			t.Errorf("TestPutTimeout(%s): sent %v", test.name, got)
		}
		if _, ok := svc.get("iceflow/data/new"); ok || src.closed || w.open() != 0 || elapsed > 5*time.Second {
			t.Errorf("TestPutTimeout(%s): committed %v, closed the body %v, left %d bodies open, took %v", test.name, ok, src.closed, w.open(), elapsed)
		}
	}
}

func TestDelete(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		location string
		// current makes the condition the seeded blob's ETag; otherwise ifMatch is used.
		current bool
		ifMatch blob.ETag
		leased  bool
		// wantName is the full blob name of the one request; empty means no request may be sent.
		wantName string
		wantErr  class
	}{
		{name: "Success: the version with the matching ETag", location: "catalog/old.pb", current: true, wantName: "iceflow/catalog/old.pb"},
		{name: "Success: a canonical az:// location", location: "az://warehouse/iceflow/catalog/old.pb", current: true, wantName: "iceflow/catalog/old.pb"},
		{name: "Error: a version that changed", location: "catalog/old.pb", ifMatch: `"0x9"`, wantName: "iceflow/catalog/old.pb", wantErr: precondition},
		{name: "Error: a leased blob", location: "catalog/old.pb", current: true, leased: true, wantName: "iceflow/catalog/old.pb", wantErr: precondition},
		{name: "Error: a missing blob", location: "catalog/missing.pb", ifMatch: `"0x1"`, wantName: "iceflow/catalog/missing.pb", wantErr: notFound},
		{name: "Error: no ETag", location: "catalog/old.pb", wantErr: invalid},
		{name: "Error: the wildcard ETag", location: "catalog/old.pb", ifMatch: "*", wantErr: invalid},
		{name: "Error: a weak ETag", location: "catalog/old.pb", ifMatch: `W/"0x1"`, wantErr: invalid},
		{name: "Error: a location outside the prefix", location: "az://warehouse/other/old.pb", ifMatch: `"0x1"`, wantErr: invalid},
	}
	for _, test := range tests {
		svc := newService()
		etag := blob.ETag(svc.seed("iceflow/catalog/old.pb", []byte("old")))
		if test.leased {
			svc.steal("iceflow/catalog/old.pb", leaseAText)
		}
		w := newWire(svc, nil)
		store := newStore(t, w, 1)
		ifMatch := test.ifMatch
		if test.current {
			ifMatch = etag
		}

		err := store.Delete(t.Context(), test.location, ifMatch)
		if got := classOf(err); got != test.wantErr {
			t.Errorf("TestDelete(%s): got err == %v, want %+v", test.name, err, test.wantErr)
		}
		sends := w.requests()
		switch {
		case test.wantName == "" && len(sends) != 0:
			t.Errorf("TestDelete(%s): sent %d requests, want none", test.name, len(sends))
		case test.wantName != "" && (len(sends) != 1 || sends[0].method != http.MethodDelete || sends[0].name != test.wantName):
			t.Errorf("TestDelete(%s): got requests %+v, want one Delete Blob of %q", test.name, sends, test.wantName)
		case test.wantName != "" && sends[0].header.Get("If-Match") != string(ifMatch):
			t.Errorf("TestDelete(%s): sent If-Match %q, want %q", test.name, sends[0].header.Get("If-Match"), ifMatch)
		}
		if _, exists := svc.get("iceflow/catalog/old.pb"); exists != (err != nil) || w.open() != 0 {
			t.Errorf("TestDelete(%s): blob exists == %v after err == %v, %d bodies open", test.name, exists, err, w.open())
		}
	}
}

// seedListing stores blobs around the iceflow prefix: three pages of blobs within it, hierarchical-namespace
// directory entries, which List skips, and blobs past the prefix boundary or outside it.
func seedListing(svc *service) {
	svc.seed("iceflow/a", []byte("a"))
	svc.seed("iceflow/b/1", []byte("b1"))
	svc.seed("iceflow/b/2", []byte("b2"))
	svc.seed("iceflow/b/3 naïve", []byte("b3"))
	svc.directory("iceflow/b")
	svc.seedMetadata("iceflow/c", nil, map[string]string{"hdi_isfolder": "true"}, false)
	svc.seed("iceflow/d", []byte{})
	svc.seed("iceflow2/x", []byte("past the boundary"))
	svc.seed("other/y", []byte("outside"))
	svc.seed("iceflow", []byte("the prefix itself"))
}

func TestList(t *testing.T) {
	t.Parallel()
	all := []string{"a", "b/1", "b/2", "b/3%20na%C3%AFve", "d"}

	tests := []struct {
		name   string
		prefix string
		// whole configures the store without a prefix, so its scope is the whole container.
		whole bool
		// wantPrefix is the prefix sent to Azure; empty means no prefix parameter may be sent.
		wantPrefix string
		// want are the listed locations relative to the scope's root: az://warehouse/iceflow/, or az://warehouse/
		// when whole is set.
		want []string
		// wantPages is the number of List Blobs requests; zero means none may be sent.
		wantPages int
		wantErr   class
	}{
		{name: "Success: an empty prefix lists the configured scope only", wantPrefix: "iceflow/", want: all, wantPages: 4},
		{
			name: "Success: an empty prefix without a configured prefix lists the whole container", whole: true,
			want: []string{
				"iceflow", "iceflow/a", "iceflow/b/1", "iceflow/b/2", "iceflow/b/3%20na%C3%AFve", "iceflow/d", "iceflow2/x",
				"other/y",
			},
			wantPages: 5,
		},
		{name: "Success: a relative prefix", prefix: "b/", wantPrefix: "iceflow/b/", want: all[1:4], wantPages: 2},
		{name: "Success: a relative prefix ending inside a segment", prefix: "b", wantPrefix: "iceflow/b", want: all[1:4], wantPages: 2},
		{
			name: "Success: a canonical az:// prefix", prefix: "az://warehouse/iceflow/b/3%20na", wantPrefix: "iceflow/b/3 na",
			want: all[3:4], wantPages: 1,
		},
		{name: "Success: the canonical az:// scope", prefix: "az://warehouse/iceflow/", wantPrefix: "iceflow/", want: all, wantPages: 4},
		{name: "Success: a prefix nothing matches", prefix: "z", wantPrefix: "iceflow/z", wantPages: 1},
		{name: "Error: an az:// prefix in another container", prefix: "az://other/iceflow/", wantErr: invalid},
		{name: "Error: an az:// prefix outside the prefix", prefix: "az://warehouse/other/", wantErr: invalid},
		{name: "Error: absolute prefix exceeds the maximum escaped byte length", prefix: "az://warehouse/iceflow/" + strings.Repeat("%F0%90%80%80", 1024), wantErr: invalid},
		{name: "Error: an az:// prefix without the boundary slash", prefix: "az://warehouse/iceflow", wantErr: invalid},
		{name: "Error: a prefix with a leading slash", prefix: "/b", wantErr: invalid},
		{name: "Error: a non-canonical az:// prefix", prefix: "az://warehouse/iceflow/b/3 na", wantErr: invalid},
		{name: "Error: a prefix with a control character", prefix: "b\x7f", wantErr: invalid},
	}
	for _, test := range tests {
		svc := newService()
		seedListing(svc)
		w := newWire(svc, nil)
		store, root := newStore(t, w, 1), "az://warehouse/iceflow/"
		if test.whole {
			var err error
			store, err = blob.New(t.Context(), blob.NewArgs{
				AccountURL: account, Container: container, CredentialMode: blob.CredentialManagedIdentity,
				UploadTimeout: time.Minute, LeaseAcquisitions: 1,
			}, blob.WithTransport(w), blob.WithCredentials(credentials{}))
			if err != nil {
				t.Errorf("TestList(%s): New got err == %v", test.name, err)
				continue
			}
			root = "az://warehouse/"
		}

		var got []string
		err := store.List(t.Context(), test.prefix, func(info blob.ObjectInfo) error {
			name, _ := url.PathUnescape(strings.TrimPrefix(info.Ref.Location, "az://warehouse/"))
			b, _ := svc.get(name)
			want := hex.EncodeToString(info.Ref.Digest[:])
			if rel, ok := strings.CutPrefix(info.Ref.Location, root); ok {
				got = append(got, rel)
			}
			if info.ETag == "" || info.ModifiedAt.IsZero() || info.Ref.Size != int64(len(b.data)) || b.metadata["iceflow_sha256"] != want {
				t.Errorf("TestList(%s): got %+v, want the listed blob's ETag, time, size and digest", test.name, info)
			}
			return nil
		})
		if c := classOf(err); c != test.wantErr {
			t.Errorf("TestList(%s): got err == %v, want %+v", test.name, err, test.wantErr)
		}
		if !slices.Equal(got, test.want) {
			t.Errorf("TestList(%s): listed %q, want %q", test.name, got, test.want)
		}
		sends := w.requests()
		if len(sends) != test.wantPages || w.open() != 0 {
			t.Errorf("TestList(%s): sent %d pages with %d bodies open, want %d", test.name, len(sends), w.open(), test.wantPages)
		}
		for _, s := range sends {
			if s.query.Get("prefix") != test.wantPrefix || s.query.Has("prefix") != (test.wantPrefix != "") || s.query.Get("include") != "metadata" {
				t.Errorf("TestList(%s): sent prefix %q (present %t) include %q, want prefix %q, absent when empty, with metadata", test.name, s.query.Get("prefix"), s.query.Has("prefix"), s.query.Get("include"), test.wantPrefix)
			}
			if got := s.header.Values("Accept"); !slices.Equal(got, []string{"application/xml"}) {
				t.Errorf("TestList(%s): sent Accept %q, want only application/xml", test.name, got)
			}
		}
	}
}

// laterPage substitutes the supplied bodies in order for requests with a continuation marker.
// After the final substitution the fake service supplies its ordinary pages.
func laterPage(payloads ...string) hook {
	return func(req *http.Request, serve func() *http.Response) (*http.Response, error) {
		resp := serve()
		if len(payloads) == 0 || req.URL.Query().Get("marker") == "" {
			return resp, nil
		}
		payload := payloads[0]
		payloads = payloads[1:]
		resp.Body.Close()
		resp.Body = io.NopCloser(strings.NewReader(payload))
		resp.ContentLength = int64(len(payload))
		return resp, nil
	}
}

// firstPage makes the wire answer every List Blobs request without a marker with status 200 and payload in place of
// the fake service's first page.
func firstPage(payload string) hook {
	return func(req *http.Request, serve func() *http.Response) (*http.Response, error) {
		resp := serve()
		if req.URL.Query().Has("marker") {
			return resp, nil
		}
		resp.Body.Close()
		resp.Body = io.NopCloser(strings.NewReader(payload))
		resp.ContentLength = int64(len(payload))
		return resp, nil
	}
}

// TestListReopen checks that paging and reopening preserve distinct object identities when literal percent sequences
// look like the escaping of another object's name. Each fake continuation is the next object's exact raw name.
func TestListReopen(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	svc := newService()
	svc.pageSize = 1
	objects := []struct{ name, location string }{
		{"iceflow/a b", "az://warehouse/iceflow/a%20b"},
		{"iceflow/a%20b", "az://warehouse/iceflow/a%2520b"},
		{"iceflow/a%2Bb", "az://warehouse/iceflow/a%252Bb"},
		{"iceflow/a+b", "az://warehouse/iceflow/a%2Bb"},
	}
	for _, obj := range objects {
		svc.seed(obj.name, []byte(obj.name))
	}
	w := newWire(svc, nil)
	store := newStore(t, w, 1)
	var listed []blob.ObjectInfo
	if err := store.List(ctx, "a", func(info blob.ObjectInfo) error {
		listed = append(listed, info)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	pages := w.requests()
	if len(pages) != len(objects) || len(listed) != len(objects) {
		t.Fatalf("got %d pages and %d objects, want %d each", len(pages), len(listed), len(objects))
	}
	for i, want := range objects {
		info := listed[i]
		if info.Ref.Location != want.location || i > 0 && pages[i].query.Get("marker") != want.name {
			t.Fatalf("page %d: marker %q, location %q", i, pages[i].query.Get("marker"), info.Ref.Location)
		}
		obj, err := store.Get(ctx, info.Ref.Location)
		if err != nil {
			t.Fatal(err)
		}
		raw, readErr := io.ReadAll(obj.Body)
		if err := errors.Join(readErr, obj.Body.Close()); err != nil || obj.Ref != info.Ref || string(raw) != want.name {
			t.Fatalf("page %d: reopened %v, payload %q, error %v", i, obj.Ref, raw, err)
		}
	}
	if w.open() != 0 {
		t.Fatal("listing or reopening left a response body open")
	}
}

// TestListFailures checks page identity, raw name order, entry evidence, cancellation, visitor stops and partial
// listings through the SDK, including cycling fileless continuations and recovery after genuine file progress.
func TestListFailures(t *testing.T) {
	t.Parallel()
	stop := errors.New("visitor stopped")
	const stalledPage = `<EnumerationResults ContainerName="warehouse"><Prefix>iceflow/</Prefix><Marker>iceflow/b/1</Marker><Blobs/><NextMarker>iceflow/b/1</NextMarker></EnumerationResults>`
	// cancelVisit cancels the listing from within a visit.
	cancelVisit := func(_ blob.ObjectInfo, cancel context.CancelFunc) error {
		cancel()
		return nil
	}
	// Each row supplies only literal XML-safe names. The page has a valid listing identity and complete file metadata.
	page := func(marker, directory string, names ...string) string {
		var b strings.Builder
		b.WriteString(`<EnumerationResults ContainerName="warehouse"><Prefix>iceflow/</Prefix><Marker>` + marker + `</Marker><Blobs>`)
		for _, name := range names {
			resource := ""
			if name == directory {
				resource = "<ResourceType>directory</ResourceType>"
			}
			b.WriteString(`<Blob><Name>iceflow/` + name + `</Name><Properties><Last-Modified>Mon, 02 Jan 2006 15:04:05 GMT</Last-Modified>` +
				`<Etag>"1"</Etag><Content-Length>0</Content-Length>` + resource + `</Properties><Metadata><iceflow_sha256>` +
				strings.Repeat("0", 64) + `</iceflow_sha256></Metadata></Blob>`)
		}
		return b.String() + `</Blobs></EnumerationResults>`
	}
	continued := func(from, next string, files ...string) string {
		return strings.Replace(page(from, "", files...), "</EnumerationResults>", "<NextMarker>"+next+"</NextMarker></EnumerationResults>", 1)
	}
	itemState := func(state string) hook {
		return firstPage(strings.Replace(page("", "", "a"), "</Blob>", state+"</Blob>", 1))
	}

	tests := []struct {
		name  string
		seed  func(*service)
		fault func(*http.Request) (int, string)
		hook  hook
		// visit is the visitor; cancel ends the List's context.
		visit func(info blob.ObjectInfo, cancel context.CancelFunc) error
		// wantVisits and wantPages count visited blobs and List Blobs requests.
		wantVisits int
		wantPages  int
		wantErr    class
		// wantStop requires the visitor's own error back unchanged.
		wantStop bool
		// noVisitor passes a nil visitor.
		noVisitor bool
	}{
		{name: "Success: a complete listing visits every blob", seed: seedListing, wantVisits: 5, wantPages: 4},
		{name: "Success: explicitly current live version", seed: seedListing, wantVisits: 1, wantPages: 1,
			hook: itemState("<VersionId>v</VersionId><IsCurrentVersion>true</IsCurrentVersion><Deleted>false</Deleted>")},
		{name: "Success: split boolean text and numeric version flags", seed: seedListing, wantVisits: 1, wantPages: 1,
			hook: itemState("<Deleted> \tfa<!--split-->lse\n</Deleted><IsCurrentVersion>1</IsCurrentVersion><HasVersionsOnly>0</HasVersionsOnly>")},
		{name: "Error: deleted blob has no live name", seed: seedListing, hook: itemState("<Deleted>true</Deleted>"), wantPages: 1, wantErr: internal},
		{name: "Error: snapshot is not the base blob", seed: seedListing, hook: itemState("<Snapshot>s</Snapshot>"), wantPages: 1, wantErr: internal},
		{name: "Error: versions only", seed: seedListing, hook: itemState("<HasVersionsOnly>true</HasVersionsOnly>"), wantPages: 1, wantErr: internal},
		{name: "Error: explicitly historical version", seed: seedListing, hook: itemState("<IsCurrentVersion>false</IsCurrentVersion>"), wantPages: 1, wantErr: internal},
		{name: "Error: version without current indication", seed: seedListing, hook: itemState("<VersionId>v</VersionId>"), wantPages: 1, wantErr: internal},
		{name: "Error: current indication cannot supply an empty version identity", seed: seedListing,
			hook: itemState("<VersionId/><IsCurrentVersion>true</IsCurrentVersion>"), wantPages: 1, wantErr: corrupt},
		{name: "Error: blank version identity on the second item withholds the whole page", seed: seedListing,
			hook: firstPage(strings.Replace(page("", "", "a", "b"), "<Name>iceflow/b",
				"<VersionId> \t<!--id--></VersionId><IsCurrentVersion>true</IsCurrentVersion><Name>iceflow/b", 1)), wantPages: 1, wantErr: corrupt},
		{name: "Error: repeated deletion flags", seed: seedListing, hook: itemState("<Deleted>true</Deleted><Deleted>false</Deleted>"), wantPages: 1, wantErr: corrupt},
		{name: "Success: explicitly typed file", seed: seedListing,
			hook:      firstPage(strings.Replace(page("", "", "a"), "</Properties>", "<ResourceType>file</ResourceType></Properties>", 1)),
			wantPages: 1, wantVisits: 1},
		{name: "Error: an explicit zero last-modified time is not a version timestamp", seed: seedListing,
			hook:      firstPage(strings.Replace(page("", "", "a"), "Mon, 02 Jan 2006 15:04:05 GMT", "Mon, 01 Jan 0001 00:00:00 GMT", 1)),
			wantPages: 1, wantErr: internal},
		{name: "Error: an empty listed length does not confirm a zero-byte file", seed: seedListing,
			hook:      firstPage(strings.Replace(page("", "", "a"), "<Content-Length>0</Content-Length>", "<Content-Length/>", 1)),
			wantPages: 1, wantErr: corrupt},
		{name: "Success: listed zero length after XML whitespace and a comment", seed: seedListing,
			hook:      firstPage(strings.Replace(page("", "", "a"), "<Content-Length>0", "<Content-Length> \t<!--size-->0", 1)),
			wantPages: 1, wantVisits: 1},
		{name: "Error: nonbreaking space after a listed length is not XML whitespace", seed: seedListing,
			hook:      firstPage(strings.Replace(page("", "", "a"), "<Content-Length>0", "<Content-Length>0<!--size-->&#xA0;", 1)),
			wantPages: 1, wantErr: corrupt},
		{name: "Error: a comment alone cannot confirm a directory length", seed: seedListing,
			hook:      firstPage(strings.Replace(page("", "a", "a"), "<Content-Length>0", "<Content-Length><!--size-->", 1)),
			wantPages: 1, wantErr: corrupt},
		{name: "Error: empty deletion flag is not false", seed: seedListing, hook: itemState("<Deleted/>"), wantPages: 1, wantErr: corrupt},
		{name: "Error: shorthand false cannot identify a live base blob", seed: seedListing, hook: itemState("<Deleted>f</Deleted>"), wantPages: 1, wantErr: corrupt},
		{name: "Error: uppercase false cannot identify a base version", seed: seedListing, hook: itemState("<HasVersionsOnly>FALSE</HasVersionsOnly>"), wantPages: 1, wantErr: corrupt},
		{name: "Error: shorthand true cannot identify a current version", seed: seedListing, hook: itemState("<IsCurrentVersion>T</IsCurrentVersion>"), wantPages: 1, wantErr: corrupt},
		{name: "Error: empty versions-only flag is not false", seed: seedListing, hook: itemState("<HasVersionsOnly/>"), wantPages: 1, wantErr: corrupt},
		{name: "Error: empty current-version flag on the second item withholds the whole page", seed: seedListing,
			hook:      firstPage(strings.Replace(page("", "", "a", "b"), "<Name>iceflow/b", "<IsCurrentVersion/><Name>iceflow/b", 1)),
			wantPages: 1, wantErr: corrupt},
		{name: "Error: directory marker cannot suppress an explicitly typed empty file", seed: seedListing,
			hook: firstPage(strings.NewReplacer("</Properties>", "<ResourceType>file</ResourceType></Properties>",
				"<Metadata>", "<Metadata><HDI_ISFOLDER>true</HDI_ISFOLDER>").Replace(page("", "", "a"))),
			wantPages: 1, wantErr: corrupt},
		{name: "Error: nonempty folder marker is not an ordinary blob", seed: seedListing,
			hook: firstPage(strings.NewReplacer("<Content-Length>0", "<Content-Length>1",
				"<Metadata>", "<Metadata><hdi_isfolder>true</hdi_isfolder>").Replace(page("", "", "a"))),
			wantPages: 1, wantErr: corrupt},
		{name: "Error: explicit nonfolder marker contradicts directory resource type", seed: seedListing,
			hook: firstPage(strings.NewReplacer("</Properties>", "<ResourceType>directory</ResourceType></Properties>",
				"<Metadata>", "<Metadata><HDI_ISFOLDER>false</HDI_ISFOLDER>").Replace(page("", "", "a"))),
			wantPages: 1, wantErr: corrupt},
		{name: "Success: explicit nonfolder marker permits a zero-length file", seed: seedListing,
			hook:      firstPage(strings.Replace(page("", "", "a"), "<Metadata>", "<Metadata><hdi_isfolder>false</hdi_isfolder>", 1)),
			wantPages: 1, wantVisits: 1},
		{name: "Error: unknown folder marker cannot classify a zero-length file", seed: seedListing,
			hook:      firstPage(strings.Replace(page("", "", "a"), "<Metadata>", "<Metadata><hdi_isfolder>unknown</hdi_isfolder>", 1)),
			wantPages: 1, wantErr: corrupt},
		{name: "Error: an empty marker cannot confirm an explicit directory", seed: seedListing,
			hook: firstPage(strings.NewReplacer("</Properties>", "<ResourceType>directory</ResourceType></Properties>",
				"<Metadata>", "<Metadata><hdi_isfolder/>").Replace(page("", "", "a"))),
			wantPages: 1, wantErr: corrupt},
		{name: "Error: unknown resource type is not a file", seed: seedListing,
			hook:      firstPage(strings.Replace(page("", "", "a"), "</Properties>", "<ResourceType>other</ResourceType></Properties>", 1)),
			wantPages: 1, wantErr: internal},
		{name: "Success: whitespace between elements and text inside a metadata value", seed: seedListing,
			hook: firstPage(strings.NewReplacer("<Blobs>", "<Blobs>\r\n", "<Properties>", "<Properties>\t",
				"<Metadata>", "<Metadata> \n<note>arbitrary text</note>").Replace(page("", "", "a"))),
			wantPages: 1, wantVisits: 1},
		{name: "Error: second continuation cannot truncate the first", seed: seedListing,
			hook:      firstPage(strings.Replace(page("", "", "a"), "</Blobs>", "</Blobs><NextMarker>more</NextMarker><NextMarker/>", 1)),
			wantPages: 1, wantErr: corrupt},
		{name: "Error: a second Blobs segment is not one inventory", seed: seedListing,
			hook:      firstPage(strings.Replace(page("", "", "a"), "<Blobs>", "<Blobs/><Blobs>", 1)),
			wantPages: 1, wantErr: corrupt},
		{name: "Error: hierarchical prefix cannot disappear from a flat inventory", seed: seedListing,
			hook:      firstPage(strings.Replace(page("", "", "a"), "</Blobs>", "<BlobPrefix><Name>iceflow/sub/</Name></BlobPrefix></Blobs>", 1)),
			wantPages: 1, wantErr: corrupt},
		{name: "Error: unknown inventory entry is not an empty page", seed: seedListing,
			hook:      firstPage(strings.Replace(page("", ""), "<Blobs>", "<Blobs><Other/>", 1)),
			wantPages: 1, wantErr: corrupt},
		{name: "Error: misplaced blob beside the inventory cannot be omitted", seed: seedListing,
			hook:      firstPage(strings.Replace(page("", "", "a"), "</Blobs>", "</Blobs><Blob><Name>iceflow/b</Name></Blob>", 1)),
			wantPages: 1, wantErr: corrupt},
		{name: "Error: nested blob cannot disappear behind its parent", seed: seedListing,
			hook:      firstPage(strings.Replace(page("", "", "a"), "</Blob>", "<Blob><Name>iceflow/b</Name></Blob></Blob>", 1)),
			wantPages: 1, wantErr: corrupt},
		{name: "Error: literal inventory content is not an empty page", seed: seedListing,
			hook:      firstPage(strings.Replace(page("", ""), "<Blobs>", "<Blobs><![CDATA[<Blob/>]]>", 1)),
			wantPages: 1, wantErr: corrupt},
		{name: "Error: literal item beside an empty inventory", seed: seedListing,
			hook:      firstPage(strings.Replace(page("", ""), "</Blobs>", "</Blobs><![CDATA[<Blob/>]]>", 1)),
			wantPages: 1, wantErr: corrupt},
		{name: "Error: literal name beside a decoded item name", seed: seedListing,
			hook:      firstPage(strings.Replace(page("", "", "a", "b"), "<Name>iceflow/b", "<![CDATA[<Name>other</Name>]]><Name>iceflow/b", 1)),
			wantPages: 1, wantErr: corrupt},
		{name: "Error: mixed content inside item properties", seed: seedListing,
			hook:      firstPage(strings.Replace(page("", "", "a"), "<Properties>", "<Properties>unexpected", 1)),
			wantPages: 1, wantErr: corrupt},
		{name: "Error: mixed content inside item metadata", seed: seedListing,
			hook:      firstPage(strings.Replace(page("", "", "a"), "<Metadata>", "<Metadata>unexpected", 1)),
			wantPages: 1, wantErr: corrupt},
		{name: "Error: nested markup cannot disappear from a blob name", seed: seedListing,
			hook:      firstPage(strings.Replace(page("", "", "a", "b"), "<Name>iceflow/b", "<Name>iceflow/<part>old/</part>b", 1)),
			wantPages: 1, wantErr: corrupt},
		{name: "Error: trailing listing is not part of the decoded page", seed: seedListing,
			hook: firstPage(page("", "", "a") + page("", "", "b")), wantPages: 1, wantErr: corrupt},
		{name: "Error: conflicting folder markers cannot silently exclude a zero-byte file", seed: seedListing,
			hook:      firstPage(strings.Replace(page("", "", "a"), "<Metadata>", "<Metadata><hdi_isfolder>false</hdi_isfolder><HDI_ISFOLDER>true</HDI_ISFOLDER>", 1)),
			wantPages: 1, wantErr: corrupt},
		{name: "Error: second item has two names; even the first item is withheld", seed: seedListing,
			hook:      firstPage(strings.Replace(page("", "", "a", "b"), "<Name>iceflow/b", "<Name>iceflow/old</Name><Name>iceflow/b", 1)),
			wantPages: 1, wantErr: corrupt},
		{name: "Error: conflicting encodings cannot select an object identity", seed: seedListing,
			hook:      firstPage(strings.Replace(page("", "", "a", "b%20c"), "<Name>iceflow/b", `<Name Encoded="true" Encoded="false">iceflow/b`, 1)),
			wantPages: 1, wantErr: corrupt},
		{name: "Success: a literal percent name with explicit false encoding", seed: seedListing,
			hook: firstPage(strings.Replace(page("", "", "b%01+c"), "<Name>", `<Name Encoded="false">`, 1)),
			visit: func(info blob.ObjectInfo, _ context.CancelFunc) error {
				if info.Ref.Location != "az://warehouse/iceflow/b%2501%2Bc" {
					return errors.New("literal percent changed object identity")
				}
				return nil
			},
			wantPages: 1, wantVisits: 1},
		{name: "Error: Go boolean shorthand is not an XML name encoding flag", seed: seedListing,
			hook:      firstPage(strings.Replace(page("", "", "a", "b%20c"), "<Name>iceflow/b", `<Name Encoded="t">iceflow/b`, 1)),
			wantPages: 1, wantErr: corrupt},
		{name: "Success: a single encoded name yields the decoded object", seed: seedListing,
			hook: firstPage(strings.Replace(page("", "", "b%20c%2Bd"), "<Name>", `<Name Encoded="true">`, 1)),
			visit: func(info blob.ObjectInfo, _ context.CancelFunc) error {
				if info.Ref.Location != "az://warehouse/iceflow/b%20c%2Bd" {
					return errors.New("encoded space or plus changed object identity")
				}
				return nil
			},
			wantPages: 1, wantVisits: 1},
		{name: "Error: a bare plus in an encoded name must not identify a space", seed: seedListing,
			hook:      firstPage(strings.Replace(page("", "", "a", "b+c"), "<Name>iceflow/b", `<Name Encoded="1">iceflow/b`, 1)),
			wantPages: 1, wantErr: corrupt},
		{name: "Error: two properties blocks cannot be merged", seed: seedListing,
			hook:      firstPage(strings.Replace(page("", "", "a"), "<Properties>", "<Properties/><Properties>", 1)),
			wantPages: 1, wantErr: corrupt},
		{name: "Error: conflicting sizes are not one observation", seed: seedListing,
			hook:      firstPage(strings.Replace(page("", "", "a"), "<Content-Length>", "<Content-Length>7</Content-Length><Content-Length>", 1)),
			wantPages: 1, wantErr: corrupt},
		{name: "Error: nested markup cannot disappear from an observed size", seed: seedListing,
			hook:      firstPage(strings.Replace(page("", "", "a", "b"), "</Content-Length>", "<digit>7</digit></Content-Length>", 1)),
			wantPages: 1, wantErr: corrupt},
		{name: "Error: a repeated digest cannot overwrite its predecessor", seed: seedListing,
			hook:      firstPage(strings.Replace(page("", "", "a"), "<Metadata>", "<Metadata><ICEFLOW_SHA256>bad</ICEFLOW_SHA256>", 1)),
			wantPages: 1, wantErr: corrupt},
		{name: "Error: a nested folder marker is not a scalar metadata value", seed: seedListing,
			hook:      firstPage(strings.Replace(page("", "", "a"), "<Metadata>", "<Metadata><other><hdi_isfolder>true</hdi_isfolder></other>", 1)),
			wantPages: 1, wantErr: corrupt},
		{name: "Success: raw order differs from escaped location order", seed: seedListing,
			hook: firstPage(page("", "", "z", "é")), wantVisits: 2, wantPages: 1},
		{name: "Error: decreasing file names on one page", seed: seedListing,
			hook: firstPage(page("", "", "z", "a")), wantVisits: 1, wantPages: 1, wantErr: internal},
		{name: "Error: same file repeated across two pages", seed: seedListing,
			hook: laterPage(page("iceflow/b/1", "", "a")), wantVisits: 1, wantPages: 2, wantErr: internal},
		{name: "Success: increasing file on a matching later page", seed: seedListing,
			hook: laterPage(page("iceflow/b/1", "", "b/1")), wantVisits: 2, wantPages: 2},
		{name: "Error: cancellation before a decreasing valid file", seed: seedListing,
			hook: firstPage(page("", "", "z", "a")), visit: cancelVisit, wantVisits: 1, wantPages: 1, wantErr: canceled},
		{name: "Error: visitor cancellation precedes inspection of the next object's name", seed: seedListing,
			hook: firstPage(page("", "", "a", "b./c")), visit: cancelVisit, wantVisits: 1, wantPages: 1, wantErr: canceled},
		{name: "Error: unaddressable name before file order", seed: seedListing,
			hook: firstPage(page("", "", "z", "a./b")), wantVisits: 1, wantPages: 1, wantErr: corrupt},
		{name: "Success: an out-of-order directory is not a visited file", seed: seedListing,
			hook: firstPage(page("", "b", "a", "z", "b", "zz")), wantVisits: 3, wantPages: 1},
		{name: "Error: a skipped directory cannot reset file order", seed: seedListing,
			hook: firstPage(page("", "b", "a", "z", "b", "c")), wantVisits: 2, wantPages: 1, wantErr: internal},
		{
			name: "Error: second page failed to close after decoding", seed: seedListing,
			hook: func(req *http.Request, serve func() *http.Response) (*http.Response, error) {
				resp := serve()
				if req.URL.Query().Has("marker") {
					resp.Body = unclosable{ReadCloser: resp.Body, err: errors.New("second page close failed")}
				}
				return resp, nil
			}, wantPages: 2, wantVisits: 1, wantErr: temporary,
		},
		{
			name: "Error: empty final page for another container is not completion", seed: seedListing,
			hook:       laterPage(`<EnumerationResults ContainerName="other"><Prefix>iceflow/</Prefix><Marker>iceflow/b/1</Marker><Blobs/><NextMarker/></EnumerationResults>`),
			wantVisits: 1, wantPages: 2, wantErr: internal,
		},
		{
			name: "Error: empty final page for another prefix is not completion", seed: seedListing,
			hook:       laterPage(`<EnumerationResults ContainerName="warehouse"><Prefix>other/</Prefix><Marker>iceflow/b/1</Marker><Blobs/><NextMarker/></EnumerationResults>`),
			wantVisits: 1, wantPages: 2, wantErr: internal,
		},
		{
			name: "Error: empty final page for another continuation is not completion", seed: seedListing,
			hook:       laterPage(`<EnumerationResults ContainerName="warehouse"><Prefix>iceflow/</Prefix><Marker>other</Marker><Blobs/><NextMarker/></EnumerationResults>`),
			wantVisits: 1, wantPages: 2, wantErr: internal,
		},
		{
			name: "Error: empty final later page that omits the marker it continues is not completion", seed: seedListing,
			hook:       laterPage(`<EnumerationResults ContainerName="warehouse"><Prefix>iceflow/</Prefix><Blobs/><NextMarker/></EnumerationResults>`),
			wantVisits: 1, wantPages: 2, wantErr: internal,
		},
		{
			name: "Error: empty final first page that echoes a marker never sent is not completion", seed: seedListing,
			hook:      firstPage(`<EnumerationResults ContainerName="warehouse"><Prefix>iceflow/</Prefix><Marker>iceflow/b/1</Marker><Blobs/><NextMarker/></EnumerationResults>`),
			wantPages: 1, wantErr: internal,
		},
		{
			name: "Success: an empty later page that continues the listing", seed: seedListing,
			hook:       laterPage(stalledPage),
			wantVisits: 5, wantPages: 5,
		},
		{
			name: "Error: consecutive empty pages repeat their requested marker", seed: seedListing,
			hook: laterPage(stalledPage, stalledPage), wantVisits: 1, wantPages: 3, wantErr: temporary,
		},
		{
			name: "Error: three distinct fileless continuations cycle", seed: seedListing,
			hook: laterPage(continued("iceflow/b/1", "B"), continued("B", "C"), continued("C", "iceflow/b/1"),
				continued("iceflow/b/1", "B"), continued("B", "C"), continued("C", "iceflow/b/1")),
			wantVisits: 1, wantPages: 7, wantErr: temporary,
		},
		{
			name: "Success: a visited file resets the marker checkpoint", seed: seedListing,
			hook:       laterPage(continued("iceflow/b/1", "B"), continued("B", "C", "y"), continued("C", "B"), page("B", "", "z")),
			wantVisits: 3, wantPages: 5,
		},
		{
			name: "Success: a changed marker resets a stall even without files", seed: seedListing,
			hook: laterPage(stalledPage, strings.Replace(stalledPage, "<NextMarker>iceflow/b/1", "<NextMarker>next", 1),
				strings.ReplaceAll(stalledPage, "iceflow/b/1", "next"), page("next", "", "z")),
			wantVisits: 2, wantPages: 5,
		},
		{
			name: "Error: an empty answer to a later page is not the end of the listing", seed: seedListing,
			hook: laterPage(""), wantVisits: 1, wantPages: 2, wantErr: internal,
		},
		{
			name: "Error: a later page without its Blobs element is not the end of the listing", seed: seedListing,
			hook: laterPage(`<?xml version="1.0" encoding="utf-8"?><EnumerationResults ContainerName="warehouse">` +
				`<Prefix>iceflow/</Prefix><Marker>iceflow/b/1</Marker><NextMarker/></EnumerationResults>`),
			wantVisits: 1, wantPages: 2, wantErr: internal,
		},
		{
			name: "Error: the visitor's error is returned unchanged and ends the listing", seed: seedListing,
			visit:      func(blob.ObjectInfo, context.CancelFunc) error { return stop },
			wantVisits: 1, wantPages: 1, wantStop: true,
		},
		{
			name: "Error: cancellation stops the listing before its next page", seed: seedListing, visit: cancelVisit,
			wantVisits: 1, wantPages: 1, wantErr: canceled,
		},
		{
			name: "Error: cancellation stops the listing between two blobs of its final page",
			seed: func(s *service) {
				s.seed("iceflow/a", []byte("a"))
				s.seed("iceflow/b", []byte("b"))
			},
			visit: cancelVisit, wantVisits: 1, wantPages: 1, wantErr: canceled,
		},
		{
			name:  "Error: cancellation during the last visit is not reported as a complete listing",
			seed:  func(s *service) { s.seed("iceflow/a", []byte("a")) },
			visit: cancelVisit, wantVisits: 1, wantPages: 1, wantErr: canceled,
		},
		{
			name:      "Error: a listed name with an empty segment after the scope",
			seed:      func(s *service) { s.seed("iceflow//x", []byte("x")) },
			wantPages: 1, wantErr: corrupt,
		},
		{
			name: "Error: a directory with reported bytes cannot be skipped",
			seed: func(s *service) {
				s.seed("iceflow/a", []byte("a"))
				s.directory("iceflow/b")
				s.blobs["iceflow/b"].data = []byte("b")
			},
			wantVisits: 1, wantPages: 1, wantErr: internal,
		},
		{
			name: "Error: a blob without digest metadata is reported, not skipped",
			seed: func(s *service) {
				s.seed("iceflow/a", []byte("a"))
				s.seedMetadata("iceflow/b", []byte("b"), map[string]string{}, false)
			},
			wantVisits: 1, wantPages: 1, wantErr: corrupt,
		},
		{
			name: "Error: a blob with malformed digest metadata",
			seed: func(s *service) {
				s.seedMetadata("iceflow/a", []byte("a"), map[string]string{"iceflow_sha256": "not hex"}, false)
			},
			wantPages: 1, wantErr: corrupt,
		},
		{
			name:      "Error: a blob this adapter cannot address",
			seed:      func(s *service) { s.seed("iceflow/a./b", []byte("a")) },
			wantPages: 1, wantErr: corrupt,
		},
		{
			name: "Error: a refused listing", seed: seedListing,
			fault:     func(*http.Request) (int, string) { return http.StatusForbidden, "AuthorizationPermissionMismatch" },
			wantPages: 1, wantErr: unauthorized,
		},
		{
			name: "Error: a failed later page", seed: seedListing,
			fault: func(r *http.Request) (int, string) {
				if r.URL.Query().Get("marker") != "" {
					return http.StatusInternalServerError, "InternalError"
				}
				return 0, ""
			},
			wantVisits: 1, wantPages: 2, wantErr: temporary,
		},
		{name: "Error: no visitor", seed: seedListing, noVisitor: true, wantErr: invalid},
	}
	for _, test := range tests {
		svc := newService()
		test.seed(svc)
		svc.setFault(test.fault)
		w := newWire(svc, test.hook)
		store := newStore(t, w, 1)
		ctx, cancel := context.WithCancel(t.Context())

		visits := 0
		var visit func(blob.ObjectInfo) error
		if !test.noVisitor {
			visit = func(info blob.ObjectInfo) error {
				visits++
				if test.visit == nil {
					return nil
				}
				return test.visit(info, cancel)
			}
		}
		err := store.List(ctx, "", visit)
		cancel()
		switch {
		case test.wantStop && err != stop:
			t.Errorf("TestListFailures(%s): got err == %v, want the visitor's error unchanged", test.name, err)
		case !test.wantStop && test.wantErr == (class{}) && err != nil:
			t.Errorf("TestListFailures(%s): got err == %v, want nil", test.name, err)
		case !test.wantStop && classOf(err) != test.wantErr:
			t.Errorf("TestListFailures(%s): got err == %v, want %+v", test.name, err, test.wantErr)
		}
		if visits != test.wantVisits || len(w.requests()) != test.wantPages || w.open() != 0 {
			t.Errorf("TestListFailures(%s): visited %d in %d pages with %d bodies open, want %d in %d", test.name, visits, len(w.requests()), w.open(), test.wantVisits, test.wantPages)
		}
	}
}

// answer makes the wire answer every request with an Azure error, or lose the connection when status is zero.
func answer(status int, code string) hook {
	return func(req *http.Request, _ func() *http.Response) (*http.Response, error) {
		if status == 0 {
			return nil, io.ErrUnexpectedEOF
		}
		return reply(req, status, code), nil
	}
}

func TestStatusMapping(t *testing.T) {
	t.Parallel()
	small := []byte("current snapshot")
	get := func(ctx context.Context, s *blob.Azure) error {
		_, err := s.Get(ctx, "catalog/current.pb")
		return err
	}
	put := func(ctx context.Context, s *blob.Azure) error {
		_, err := s.Put(ctx, blob.PutArgs{Location: "catalog/next.pb", Body: newReader(small, nil), Size: int64(len(small)), SHA256: digest(small), IfNoneMatch: true})
		return err
	}
	stage := func(ctx context.Context, s *blob.Azure) error {
		data := pattern(chunk + 1)
		_, err := s.Put(ctx, blob.PutArgs{Location: "data/large", Body: newReader(data, nil), Size: int64(len(data)), SHA256: digest(data), IfNoneMatch: true})
		return err
	}
	remove := func(ctx context.Context, s *blob.Azure) error {
		return s.Delete(ctx, "catalog/current.pb", `"0x1"`)
	}
	list := func(ctx context.Context, s *blob.Azure) error {
		return s.List(ctx, "", func(blob.ObjectInfo) error { return nil })
	}

	tests := []struct {
		name   string
		op     func(context.Context, *blob.Azure) error
		status int
		code   string
		want   class
	}{
		{name: "Error: Get Blob of a missing blob", op: get, status: http.StatusNotFound, code: "BlobNotFound", want: notFound},
		{name: "Error: Get Blob throttled", op: get, status: http.StatusTooManyRequests, code: "TooManyRequests", want: temporary},
		{name: "Error: Get Blob with a server error", op: get, status: http.StatusInternalServerError, code: "InternalError", want: temporary},
		{name: "Error: Get Blob with a busy server", op: get, status: http.StatusServiceUnavailable, code: "ServerBusy", want: temporary},
		{name: "Error: Get Blob timed out by the server", op: get, status: http.StatusRequestTimeout, code: "OperationTimedOut", want: temporary},
		{name: "Error: Get Blob without authentication", op: get, status: http.StatusUnauthorized, code: "InvalidAuthenticationInfo", want: unauthenticated},
		{name: "Error: Get Blob with a rejected token", op: get, status: http.StatusForbidden, code: "AuthenticationFailed", want: unauthenticated},
		{name: "Error: Get Blob without permission", op: get, status: http.StatusForbidden, code: "AuthorizationPermissionMismatch", want: unauthorized},
		{name: "Error: Get Blob with an invalid request", op: get, status: http.StatusBadRequest, code: "InvalidHeaderValue", want: invalid},
		{name: "Error: Get Blob with a lost connection", op: get, want: temporary},
		{name: "Error: Get Blob redirected elsewhere is not followed", op: get, status: http.StatusTemporaryRedirect, code: "Redirect", want: temporary},
		{name: "Error: Put Blob redirected elsewhere is not followed and may have committed", op: put, status: http.StatusTemporaryRedirect, code: "Redirect", want: indeterminate},
		{name: "Error: Put Blob refused by a condition", op: put, status: http.StatusConflict, code: "BlobAlreadyExists", want: precondition},
		{name: "Error: Put Blob throttled", op: put, status: http.StatusTooManyRequests, code: "TooManyRequests", want: temporary},
		{name: "Error: Put Blob without permission", op: put, status: http.StatusForbidden, code: "AuthorizationPermissionMismatch", want: unauthorized},
		{name: "Error: Put Blob with a server error may have committed", op: put, status: http.StatusInternalServerError, code: "InternalError", want: indeterminate},
		{name: "Error: Put Blob with a busy server may have committed", op: put, status: http.StatusServiceUnavailable, code: "ServerBusy", want: indeterminate},
		{name: "Error: Put Blob timed out by the server may have committed", op: put, status: http.StatusRequestTimeout, code: "OperationTimedOut", want: indeterminate},
		{name: "Error: Put Blob with a lost connection may have committed", op: put, want: indeterminate},
		{name: "Error: Put Block with a server error commits nothing", op: stage, status: http.StatusInternalServerError, code: "InternalError", want: temporary},
		{name: "Error: Put Block with a lost connection commits nothing", op: stage, want: temporary},
		{name: "Error: Delete Blob refused by a condition", op: remove, status: http.StatusPreconditionFailed, code: "ConditionNotMet", want: precondition},
		{name: "Error: Delete Blob refused by a lease", op: remove, status: http.StatusPreconditionFailed, code: "LeaseIdMissing", want: precondition},
		{name: "Error: Delete Blob refused because snapshots remain", op: remove, status: http.StatusConflict, code: "SnapshotsPresent", want: precondition},
		{name: "Error: Delete Blob with a server error may have deleted", op: remove, status: http.StatusInternalServerError, code: "InternalError", want: indeterminate},
		{name: "Error: Delete Blob with a lost connection may have deleted", op: remove, want: indeterminate},
		{name: "Error: List Blobs with a server error", op: list, status: http.StatusInternalServerError, code: "InternalError", want: temporary},
		{name: "Error: List Blobs with a lost connection", op: list, want: temporary},
	}
	for _, test := range tests {
		svc := newService()
		svc.seed("iceflow/catalog/current.pb", small)
		w := newWire(svc, answer(test.status, test.code))
		store := newStore(t, w, 1)

		err := test.op(t.Context(), store)
		if got := classOf(err); got != test.want {
			t.Errorf("TestStatusMapping(%s): got err == %v (%+v), want %+v", test.name, err, got, test.want)
		}
		if got := blob.ConditionNotMet(err); got != (test.code == "ConditionNotMet") {
			t.Errorf("%s: condition rejection = %t for %v", test.name, got, err)
		}
		re, ok := errors.AsType[*blob.ResponseError](err)
		switch {
		case test.status == 0 && ok:
			t.Errorf("TestStatusMapping(%s): got a ResponseError %v without a response", test.name, re)
		case test.status != 0 && (!ok || *re != blob.ResponseError{StatusCode: test.status, Code: test.code, RequestID: "fault-request"}):
			t.Errorf("TestStatusMapping(%s): got ResponseError %v in %v, want status %d and code %s", test.name, re, err, test.status, test.code)
		}
		if n := len(w.requests()); n != 1 || svc.count() != 0 || w.open() != 0 {
			t.Errorf("TestStatusMapping(%s): sent %d requests with %d bodies open, want exactly one", test.name, n, w.open())
		}
	}
}

// fragile is an answer body that counts its closes. Every read fails with readErr when it is set. Its first Close
// returns closeErr; a later Close panics when panics is set, as a body whose Close is not safe to repeat may, and
// otherwise fails with closedTwice.
type fragile struct {
	r        io.Reader
	readErr  error
	closeErr error
	panics   bool
	closes   int
	onClose  func()
}

var closedTwice = errors.New("answer body closed twice")

func (f *fragile) Read(p []byte) (int, error) {
	if f.readErr != nil {
		return 0, f.readErr
	}
	return f.r.Read(p)
}

// Close records one cleanup, running the optional callback on the first attempt only.
func (f *fragile) Close() error {
	f.closes++
	switch {
	case f.closes == 1:
		if f.onClose != nil {
			f.onClose()
		}
		return f.closeErr
	case f.panics:
		panic(closedTwice)
	}
	return closedTwice
}

// TestAnswerBodies checks that each answer body is closed exactly once, whoever reads it, and that a failure to read
// or close an answer is kept beside the classification of a failed operation, including a failure the adapter finds
// in an answer Azure accepted. A confirmed Put still succeeds; a page whose Close fails must not be delivered.
// The caller's Put source stays open.
func TestAnswerBodies(t *testing.T) {
	t.Parallel()
	small := []byte("next snapshot")
	readFailure := errors.New("connection reset while reading the answer")
	closeFailure := errors.New("connection close failed")
	put := func(ctx context.Context, s *blob.Azure, source *reader) (blob.Time, error) {
		result, err := s.Put(ctx, blob.PutArgs{Location: "catalog/next.pb", Body: source, Size: int64(len(small)), SHA256: digest(small), IfNoneMatch: true})
		return result.Timing, err
	}
	get := func(ctx context.Context, s *blob.Azure, _ *reader) (blob.Time, error) {
		obj, err := s.Get(ctx, "catalog/current.pb")
		if err == nil {
			obj.Body.Close()
		}
		return obj.Timing, err
	}
	list := func(ctx context.Context, s *blob.Azure, _ *reader) (blob.Time, error) {
		return blob.Time{}, s.List(ctx, "", func(blob.ObjectInfo) error { return nil })
	}
	listUnclosed := func(ctx context.Context, s *blob.Azure, _ *reader) (blob.Time, error) {
		return blob.Time{}, s.List(ctx, "", func(blob.ObjectInfo) error {
			t.Error("visitor received an entry from a page whose body failed to close")
			return nil
		})
	}
	noETag := func(resp *http.Response) { resp.Header.Del("ETag") }
	noBlobs := func(resp *http.Response) {
		payload := `<?xml version="1.0" encoding="utf-8"?><EnumerationResults ContainerName="warehouse">` +
			`<Prefix>iceflow/</Prefix><NextMarker/></EnumerationResults>`
		resp.Body.Close()
		resp.Body = io.NopCloser(strings.NewReader(payload))
		resp.ContentLength = int64(len(payload))
	}

	tests := []struct {
		name string
		op   func(context.Context, *blob.Azure, *reader) (blob.Time, error)
		// busy answers with 503 ServerBusy; otherwise the fake service answers.
		busy bool
		// change, when set, alters the fake service's answer.
		change   func(*http.Response)
		readErr  error
		closeErr error
		panics   bool
		stop     bool
		want     class
		// causes must each remain in the failed operation's error chain.
		causes []error
	}{
		{name: "Error: canceled decoded page is not classified as an incomplete inventory", op: listUnclosed, change: noBlobs, stop: true,
			want: canceled, causes: []error{context.Canceled}},
		{name: "Error: canceled decoded page preserves its failed cleanup", op: listUnclosed, change: noBlobs, stop: true, closeErr: closeFailure,
			want: canceled, causes: []error{context.Canceled, closeFailure}},
		{name: "Success: an accepted Put Blob's answer is closed once", op: put, panics: true},
		{name: "Success: an accepted Put Blob whose answer fails to close still succeeds", op: put, closeErr: closeFailure, panics: true},
		{name: "Error: a decoded list page whose original body fails to close", op: listUnclosed, closeErr: closeFailure, panics: true,
			want: temporary, causes: []error{closeFailure}},
		{name: "Error: permanent cleanup marker does not make an incomplete listing permanent", op: listUnclosed, closeErr: errors.ErrPermanent, panics: true,
			want: temporary, causes: []error{errors.ErrPermanent}},
		{
			name: "Error: an accepted Put Blob's answer without an ETag whose close fails may have committed and keeps the close failure",
			op:   put, change: noETag, closeErr: closeFailure, panics: true,
			want: indeterminate, causes: []error{closeFailure},
		},
		{
			name: "Error: a List Blobs answer without its Blobs element whose close fails is not the end of the listing and keeps the close failure",
			op:   list, change: noBlobs, closeErr: closeFailure, panics: true,
			want: internal, causes: []error{closeFailure},
		},
		{
			name: "Error: a busy server's readable answer to a Put Blob is closed once", op: put, busy: true, panics: true,
			want: indeterminate,
		},
		{
			name: "Error: a busy server's readable answer to a Put Blob whose close fails is closed once and keeps the close failure",
			op:   put, busy: true, closeErr: closeFailure, panics: true,
			want: indeterminate, causes: []error{closeFailure},
		},
		{
			name: "Error: a busy server's unreadable answer to a Put Blob is closed once and keeps its read and close failures",
			op:   put, busy: true, readErr: readFailure, closeErr: closeFailure,
			want: indeterminate, causes: []error{readFailure, closeFailure},
		},
		{
			name: "Error: a busy server's unreadable answer to a Put Blob whose second close would panic is closed once",
			op:   put, busy: true, readErr: readFailure, closeErr: closeFailure, panics: true,
			want: indeterminate, causes: []error{readFailure, closeFailure},
		},
		{
			name: "Error: a busy server's unreadable answer to a Get Blob whose second close would panic is closed once",
			op:   get, busy: true, readErr: readFailure, closeErr: closeFailure, panics: true,
			want: temporary, causes: []error{readFailure, closeFailure},
		},
	}
	for _, test := range tests {
		svc := newService()
		svc.seed("iceflow/catalog/current.pb", small)
		answers := 0
		body := &fragile{readErr: test.readErr, closeErr: test.closeErr, panics: test.panics}
		ctx, cancel := context.WithCancel(t.Context())
		if test.stop {
			body.onClose = cancel
		}
		w := newWire(svc, func(req *http.Request, serve func() *http.Response) (*http.Response, error) {
			answers++
			var resp *http.Response
			if test.busy {
				resp = reply(req, http.StatusServiceUnavailable, "ServerBusy")
			} else {
				resp = serve()
			}
			if test.change != nil {
				test.change(resp)
			}
			body.r = resp.Body
			resp.Body = body
			return resp, nil
		})
		store := newStore(t, w, 1)
		source := newReader(small, nil)

		var (
			timing   blob.Time
			err      error
			panicked any
		)
		func() {
			defer func() { panicked = recover() }()
			timing, err = test.op(ctx, store, source)
		}()
		cancel()
		if panicked != nil {
			t.Errorf("TestAnswerBodies(%s): panicked with %v after %d closes of the answer body, want it closed once", test.name, panicked, body.closes)
			continue
		}
		if got := selected(err); got != test.want || (test.want == class{}) != (err == nil) || (test.want == indeterminate && !timing.Dispatched) {
			t.Errorf("TestAnswerBodies(%s): got err == %v (%+v) with timing %+v, want %+v", test.name, err, got, timing, test.want)
		}
		for _, cause := range test.causes {
			if !errors.Is(err, cause) {
				t.Errorf("TestAnswerBodies(%s): got err == %v, want it to keep %v", test.name, err, cause)
			}
		}
		if answers != 1 || body.closes != 1 || w.open() != 0 || source.closed {
			t.Errorf("TestAnswerBodies(%s): closed the answer body %d times after %d answers with %d bodies open and the caller's source closed %t, want one close and the source open",
				test.name, body.closes, answers, w.open(), source.closed)
		}
	}
}

const leased = "iceflow/catalog/current.pb"

// TestMissingObjectResponse requires an actual service rejection, not an SDK error supplied by the transport.
func TestMissingObjectResponse(t *testing.T) {
	t.Parallel()
	fault := errors.New("transport failed")
	tests := []struct {
		name                                    string
		response, sdkErr, compound, wantMissing bool
	}{
		{name: "Success: service reports BlobNotFound", response: true, wantMissing: true},
		{name: "Error: transport returns only an SDK rejection", sdkErr: true},
		{name: "Error: transport joins an SDK rejection to its failure", sdkErr: true, compound: true},
		{name: "Error: transport returns both the response and its own SDK error", response: true, sdkErr: true},
	}
	for _, test := range tests {
		var supplied *azcore.ResponseError
		rt := roundTripper(func(req *http.Request) (*http.Response, error) {
			var resp *http.Response
			if test.response {
				resp = &http.Response{Request: req, StatusCode: http.StatusNotFound, Header: http.Header{}, Body: http.NoBody}
				resp.Header.Set("x-ms-error-code", "BlobNotFound")
			}
			if !test.sdkErr {
				return resp, nil
			}
			supplied = &azcore.ResponseError{ErrorCode: "BlobNotFound", StatusCode: http.StatusNotFound, RawResponse: resp}
			if test.compound {
				return resp, errors.Join(fault, supplied)
			}
			return resp, supplied
		})
		_, err := newStore(t, rt, 1).Get(t.Context(), "missing")
		wantClass := temporary
		if test.response {
			wantClass = notFound
		}
		if classOf(err) != wantClass || blob.MissingObject(err) != test.wantMissing || test.sdkErr && !errors.Is(err, supplied) || test.compound && !errors.Is(err, fault) {
			t.Errorf("%s: missing %t, retained SDK rejection %t, retained transport fault %t", test.name, blob.MissingObject(err), errors.Is(err, supplied), errors.Is(err, fault))
		}

	}
}

// TestMissingObjectCause checks that only a direct response can establish absence, not a wrapper around it.
func TestMissingObjectCause(t *testing.T) {
	t.Parallel()
	response := &blob.ResponseError{StatusCode: http.StatusNotFound, Code: "BlobNotFound"}
	tests := []struct {
		name  string
		cause error
		want  bool
	}{
		{"Success: direct service rejection", response, true},
		{"Error: singleton join is not a direct service rejection", errors.Join(response), false},
	}
	for _, test := range tests {
		err := errors.E(t.Context(), errors.CatStorage, errors.TypeNotFound, test.cause)
		if got := blob.MissingObject(err); got != test.want {
			t.Errorf("%s: missing %t, want %t", test.name, got, test.want)
		}
	}
}

// dropped is a transport's own error for a request whose answer it lost after the service applied it.
type dropped struct{}

func (dropped) Error() string { return "answer dropped after the request was applied" }

// applyThenDrop makes the wire let the service apply every request that match accepts and then lose its answer with
// an error the transport already classified as a temporary failure.
func applyThenDrop(match func(*http.Request) bool) hook {
	return func(req *http.Request, serve func() *http.Response) (*http.Response, error) {
		resp := serve()
		if !match(req) {
			return resp, nil
		}
		resp.Body.Close()
		return nil, errors.E(req.Context(), errors.CatResource, errors.TypeTemporaryUnavailable, dropped{})
	}
}

func TestClassifiedTransportErrors(t *testing.T) {
	t.Parallel()
	small := []byte("next snapshot")
	large := pattern(chunk + 1)
	putTo := func(location string, data []byte) func(context.Context, *blob.Azure) (blob.Time, error) {
		return func(ctx context.Context, s *blob.Azure) (blob.Time, error) {
			result, err := s.Put(ctx, blob.PutArgs{Location: location, Body: newReader(data, nil), Size: int64(len(data)), SHA256: digest(data), IfNoneMatch: true})
			return result.Timing, err
		}
	}

	tests := []struct {
		name  string
		match func(*http.Request) bool
		op    func(context.Context, *blob.Azure) (blob.Time, error)
		// applied reports whether the service shows the request's effect.
		applied func(*service) bool
		// cancel ends the caller's context as the answer is lost, as a caller canceling concurrently might.
		cancel bool
		want   class
	}{
		{
			name:  "Error: a Put Blob whose answer is lost after it was applied may have committed",
			match: func(r *http.Request) bool { return r.Method == http.MethodPut && r.URL.Query().Get("comp") == "" },
			op:    putTo("catalog/next.pb", small),
			applied: func(s *service) bool {
				_, ok := s.get("iceflow/catalog/next.pb")
				return ok
			},
			want: indeterminate,
		},
		{
			name:  "Error: a Put Blob whose answer is lost as the caller cancels may have committed and keeps both causes",
			match: func(r *http.Request) bool { return r.Method == http.MethodPut && r.URL.Query().Get("comp") == "" },
			op:    putTo("catalog/next.pb", small),
			applied: func(s *service) bool {
				_, ok := s.get("iceflow/catalog/next.pb")
				return ok
			},
			cancel: true, want: indeterminate,
		},
		{
			name:  "Error: a Put Block List whose answer is lost after it was applied may have committed",
			match: func(r *http.Request) bool { return r.URL.Query().Get("comp") == "blocklist" },
			op:    putTo("data/large", large),
			applied: func(s *service) bool {
				_, ok := s.get("iceflow/data/large")
				return ok
			},
			want: indeterminate,
		},
		{
			name:  "Error: a Delete Blob whose answer is lost after it was applied may have deleted",
			match: func(r *http.Request) bool { return r.Method == http.MethodDelete },
			op: func(ctx context.Context, s *blob.Azure) (blob.Time, error) {
				return blob.Time{Dispatched: true}, s.Delete(ctx, "catalog/current.pb", `"0x1"`)
			},
			applied: func(s *service) bool {
				_, ok := s.get(leased)
				return !ok
			},
			want: indeterminate,
		},
		{
			name:  "Error: a Lease Blob acquisition whose answer is lost after it was granted is ambiguous",
			match: func(r *http.Request) bool { return r.Header.Get("x-ms-lease-action") == "acquire" },
			op: func(ctx context.Context, s *blob.Azure) (blob.Time, error) {
				return s.AcquireLease(ctx, blob.LeaseArgs{Location: "catalog/current.pb", ID: leaseA, Duration: 15 * time.Second})
			},
			applied: func(s *service) bool {
				b, _ := s.get(leased)
				return b.lease == leaseAText
			},
			want: ambiguous,
		},
		{
			name:  "Error: a Lease Blob acquisition whose answer is lost as the caller cancels is ambiguous and keeps both causes",
			match: func(r *http.Request) bool { return r.Header.Get("x-ms-lease-action") == "acquire" },
			op: func(ctx context.Context, s *blob.Azure) (blob.Time, error) {
				return s.AcquireLease(ctx, blob.LeaseArgs{Location: "catalog/current.pb", ID: leaseA, Duration: 15 * time.Second})
			},
			applied: func(s *service) bool {
				b, _ := s.get(leased)
				return b.lease == leaseAText
			},
			cancel: true, want: ambiguous,
		},
	}
	for _, test := range tests {
		svc := newService()
		svc.seed(leased, []byte("current snapshot"))
		ctx, cancel := context.WithCancel(t.Context())
		drop := applyThenDrop(test.match)
		w := newWire(svc, func(req *http.Request, serve func() *http.Response) (*http.Response, error) {
			resp, err := drop(req, serve)
			if err != nil && test.cancel {
				cancel()
			}
			return resp, err
		})
		store := newStore(t, w, 1)

		timing, err := test.op(ctx, store)
		cancel()
		if blob.ConditionNotMet(err) {
			t.Errorf("%s: compound failure established a version condition rejection: %v", test.name, err)
		}
		if got := classOf(err); got != test.want || !timing.Dispatched {
			t.Errorf("TestClassifiedTransportErrors(%s): got err == %v (%+v) with timing %+v, want dispatched %+v", test.name, err, got, timing, test.want)
		}
		if _, ok := errors.AsType[dropped](err); !ok || !errors.Is(err, dropped{}) {
			t.Errorf("TestClassifiedTransportErrors(%s): got err == %v, want it to keep the transport's error", test.name, err)
		}
		if test.cancel && !errors.Is(err, context.Canceled) {
			t.Errorf("TestClassifiedTransportErrors(%s): got err == %v, want it to keep context.Canceled", test.name, err)
		}
		if !test.applied(svc) {
			t.Errorf("TestClassifiedTransportErrors(%s): the service did not apply the request", test.name)
		}
	}
}

// TestMissingHTTPBody checks that a malformed transport answer cannot prove an object's absence or settle a
// conditional delete. A genuine 404 still establishes absence, and a transport error remains available to callers.
func TestMissingHTTPBody(t *testing.T) {
	t.Parallel()
	fault := errors.New("incomplete response")
	tests := []struct {
		name       string
		body       io.ReadCloser
		noResponse bool
		fault      error
		wantRead   class
		wantDelete class
	}{
		{name: "Success: a genuine missing-object response", body: http.NoBody, wantRead: notFound, wantDelete: notFound},
		{name: "Error: no response and no transport error", noResponse: true, wantRead: temporary, wantDelete: indeterminate},
		{name: "Error: no body on a purported rejection", wantRead: temporary, wantDelete: indeterminate},
		{name: "Error: typed nil response body", body: (*fragile)(nil), wantRead: temporary, wantDelete: indeterminate},
		{name: "Error: transport failure beside typed nil body", body: (*fragile)(nil), fault: fault, wantRead: temporary, wantDelete: indeterminate},
	}
	for _, test := range tests {
		sends := 0
		store := newStore(t, roundTripper(func(req *http.Request) (*http.Response, error) {
			sends++
			if test.noResponse {
				return nil, test.fault
			}
			return &http.Response{Request: req, StatusCode: http.StatusNotFound, Body: test.body,
				Header: http.Header{"X-Ms-Error-Code": {"BlobNotFound"}}}, test.fault
		}), 1)
		obj, readErr := store.Get(t.Context(), "catalog/current.pb")
		deleteErr := store.Delete(t.Context(), "catalog/current.pb", `"version"`)
		if sends != 2 || obj.Body != nil || classOf(readErr) != test.wantRead || classOf(deleteErr) != test.wantDelete ||
			blob.MissingObject(readErr) != (test.wantRead == notFound) ||
			test.fault != nil && (!errors.Is(readErr, test.fault) || !errors.Is(deleteErr, test.fault)) {
			t.Errorf("%s: sends %d, get %v, delete %v", test.name, sends, readErr, deleteErr)
		}
	}
}

// contradicting is an injected transport that lets the wire serve every request, so the fake service applies it, and
// answers only the first request that match accepts with both an Azure error answer of status and code, which the
// service never gave, and the transport's own dropped error. The http.RoundTripper contract forbids returning both,
// and the SDK discards such an answer. When genuine is set, that request instead gets the service's own answer without
// an error. Every later request gets the service's answer unchanged. The first matched answer's body fails its first
// Close with closeErr and counts its closes. cancel, when set, is called just before a contradictory result is
// returned.
type contradicting struct {
	w        *wire
	match    func(*http.Request) bool
	status   int
	code     string
	genuine  bool
	closeErr error
	cancel   func()

	mu     sync.Mutex
	answer *fragile
}

// RoundTrip serves req through the wire and replaces the first matched request's answer as contradicting describes.
// match sees req's headers under canonical keys, as the service receives them; the SDK sets some under lowercase keys.
func (c *contradicting) RoundTrip(req *http.Request) (*http.Response, error) {
	header := http.Header{}
	for key, values := range req.Header {
		header[http.CanonicalHeaderKey(key)] = values
	}
	matched := c.match(&http.Request{Method: req.Method, URL: req.URL, Header: header})
	resp, err := c.w.RoundTrip(req)
	c.mu.Lock()
	defer c.mu.Unlock()
	if err != nil || !matched || c.answer != nil {
		return resp, err
	}
	data, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		return nil, err
	}
	answer := resp
	if !c.genuine {
		answer = reply(req, c.status, c.code)
		data, _ = io.ReadAll(answer.Body)
	}
	c.answer = &fragile{r: bytes.NewReader(data), closeErr: c.closeErr}
	answer.Body = c.answer
	if c.genuine {
		return answer, nil
	}
	if c.cancel != nil {
		c.cancel()
	}
	return answer, dropped{}
}

// closes reports whether the first matched request was answered and how many times that answer's body was closed.
func (c *contradicting) closes() (answered bool, closes int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.answer == nil {
		return false, 0
	}
	return true, c.answer.closes
}

// TestContradictoryWriteAnswers checks that a Put Blob, Put Block List or Delete Blob that the service applied, whose
// injected transport then returns a 4xx answer together with its own error, is IndeterminateCommit rather than a
// definite refusal: the SDK discards a response returned with an error, so it is no evidence that Azure refused the
// request. The service's own refusal, returned without an error, stays definite even when its answer fails to close.
// The transport's error, a context error and the answer body's Close failure all stay in the chain, the body is closed
// exactly once and nothing is resent.
func TestContradictoryWriteAnswers(t *testing.T) {
	t.Parallel()
	closeFailure := errors.New("connection close failed")
	current := []byte("current snapshot")
	next := []byte("next snapshot")
	large := pattern(chunk + 1)
	replace := func(etag blob.ETag, data []byte) func(context.Context, *blob.Azure) (*blob.Time, error) {
		return func(ctx context.Context, s *blob.Azure) (*blob.Time, error) {
			args := blob.PutArgs{Location: "catalog/current.pb", Body: newReader(data, nil), Size: int64(len(data)), SHA256: digest(data), IfMatch: etag}
			result, err := s.Put(ctx, args)
			return &result.Timing, err
		}
	}
	remove := func(etag blob.ETag) func(context.Context, *blob.Azure) (*blob.Time, error) {
		return func(ctx context.Context, s *blob.Azure) (*blob.Time, error) {
			return nil, s.Delete(ctx, "catalog/current.pb", etag)
		}
	}
	holds := func(data []byte) func(*service) bool {
		return func(s *service) bool {
			b, ok := s.get(leased)
			return ok && bytes.Equal(b.data, data)
		}
	}
	gone := func(s *service) bool {
		_, ok := s.get(leased)
		return !ok
	}
	putBlob := func(r *http.Request) bool { return r.Method == http.MethodPut && r.URL.Query().Get("comp") == "" }
	deleteBlob := func(r *http.Request) bool { return r.Method == http.MethodDelete }

	tests := []struct {
		name string
		// genuine gives the matched request the service's own answer without an error instead of a contradictory one.
		genuine bool
		match   func(*http.Request) bool
		// status and code are the 4xx answer the matched request receives: injected when contradictory, and the
		// service's own when genuine.
		status int
		code   string
		// op returns its Time, or nil when the call reports none and only its requests show that it was sent.
		op func(context.Context, *blob.Azure) (*blob.Time, error)
		// cancel ends the caller's context as the contradictory answer returns.
		cancel bool
		// The catalog's replace returns a PreconditionFailed write unchanged as a refusal without reading the object
		// back, and its erase distinguishes a rejected sealed ETag from other preconditions.
		want class
		// sends is the number of requests op sends, of which match accepts exactly one.
		sends int
		// state reports whether the service shows the state expected after op.
		state func(*service) bool
	}{
		{
			name:  "Error: a Put Blob applied and answered with a contradictory 412 may have committed",
			match: putBlob, status: http.StatusPreconditionFailed, code: "ConditionNotMet", op: replace(`"0x1"`, next),
			want: indeterminate, sends: 1, state: holds(next),
		},
		{
			name:  "Error: a Put Blob applied and answered with a contradictory 412 as the caller cancels may have committed and keeps both causes",
			match: putBlob, status: http.StatusPreconditionFailed, code: "ConditionNotMet", op: replace(`"0x1"`, next), cancel: true,
			want: indeterminate, sends: 1, state: holds(next),
		},
		{
			name:  "Error: a Put Blob applied and answered with a contradictory 400 may have committed",
			match: putBlob, status: http.StatusBadRequest, code: "InvalidHeaderValue", op: replace(`"0x1"`, next),
			want: indeterminate, sends: 1, state: holds(next),
		},
		{
			name:  "Error: a Put Block List applied and answered with a contradictory 412 may have committed",
			match: comp("blocklist"), status: http.StatusPreconditionFailed, code: "ConditionNotMet", op: replace(`"0x1"`, large),
			want: indeterminate, sends: 3, state: holds(large),
		},
		{
			name:  "Error: a Delete Blob applied and answered with a contradictory 412 may have deleted",
			match: deleteBlob, status: http.StatusPreconditionFailed, code: "ConditionNotMet", op: remove(`"0x1"`),
			want: indeterminate, sends: 1, state: gone,
		},
		{
			name:    "Error: a Put Blob the service refuses for a stale ETag, whose answer fails to close, is still refused",
			genuine: true, match: putBlob, status: http.StatusPreconditionFailed, code: "ConditionNotMet", op: replace(`"0x9"`, next),
			want: precondition, sends: 1, state: holds(current),
		},
		{
			name:    "Error: a Delete Blob the service refuses for a stale ETag, whose answer fails to close, is still refused",
			genuine: true, match: deleteBlob, status: http.StatusPreconditionFailed, code: "ConditionNotMet", op: remove(`"0x9"`),
			want: precondition, sends: 1, state: holds(current),
		},
	}
	for _, test := range tests {
		svc := newService()
		svc.seed(leased, current)
		ctx, cancel := context.WithCancel(t.Context())
		rt := &contradicting{w: newWire(svc, nil), match: test.match, status: test.status, code: test.code, genuine: test.genuine, closeErr: closeFailure}
		if test.cancel {
			rt.cancel = cancel
		}
		store := newStore(t, rt, 1)

		timing, err := test.op(ctx, store)
		cancel()
		if got := classOf(err); got != test.want || timing != nil && !timing.Dispatched {
			t.Errorf("TestContradictoryWriteAnswers(%s): got err == %v (%+v) with timing %+v, want dispatched %+v", test.name, err, got, timing, test.want)
		}
		switch re, ok := errors.AsType[*blob.ResponseError](err); {
		case test.genuine && (!ok || re.StatusCode != test.status || re.Code != test.code):
			t.Errorf("TestContradictoryWriteAnswers(%s): got ResponseError %v in %v, want status %d and code %s", test.name, re, err, test.status, test.code)
		case !test.genuine && ok:
			t.Errorf("TestContradictoryWriteAnswers(%s): got ResponseError %v from an answer the SDK discarded", test.name, re)
		}
		if errors.Is(err, dropped{}) == test.genuine || !errors.Is(err, closeFailure) || errors.Is(err, context.Canceled) != test.cancel {
			t.Errorf("TestContradictoryWriteAnswers(%s): got err == %v, want the Close failure, the transport's error only from a contradictory answer and cancellation only when canceled", test.name, err)
		}
		if answered, closes := rt.closes(); !answered || closes != 1 || rt.w.open() != 0 {
			t.Errorf("TestContradictoryWriteAnswers(%s): answered %t and closed the answer %d times with %d bodies open, want one close", test.name, answered, closes, rt.w.open())
		}
		if n := len(rt.w.requests()); n != test.sends {
			t.Errorf("TestContradictoryWriteAnswers(%s): sent %d requests, want %d", test.name, n, test.sends)
		}
		if !test.state(svc) {
			t.Errorf("TestContradictoryWriteAnswers(%s): the service does not show the state expected after the request", test.name)
		}
	}
}

// TestContradictoryLeaseAnswers checks that a lease request the service applied, whose injected transport then returns
// a 4xx answer together with its own error, leaves the lease's outcome uncertain, even as the caller cancels: the SDK
// discards such an answer, so it shows neither that Azure refused an acquisition, nor that a renewal found the lease
// lost, nor that a release left it held or lost. A later call, which no fault touches, shows the lease's local state:
// an ambiguous acquisition can still be released, a failed renewal keeps the lease until its earlier expiry, and an
// uncertain release leaves the lease unusable but still permits a real release. The service's own refusal, returned
// without an error, stays definite even when its answer fails to close.
func TestContradictoryLeaseAnswers(t *testing.T) {
	t.Parallel()
	const (
		location = "catalog/current.pb"
		other    = "ffffffff-ffff-4fff-bfff-ffffffffffff"
	)
	closeFailure := errors.New("connection close failed")
	current := []byte("current snapshot")
	next := []byte("next snapshot")
	action := func(a string) func(*http.Request) bool {
		return func(r *http.Request) bool { return r.Header.Get("x-ms-lease-action") == a }
	}
	acquire := func(ctx context.Context, s *blob.Azure) (*blob.Time, error) {
		timing, err := s.AcquireLease(ctx, blob.LeaseArgs{Location: location, ID: leaseA, Duration: 15 * time.Second})
		return &timing, err
	}
	renew := func(ctx context.Context, s *blob.Azure) (*blob.Time, error) {
		timing, err := s.RenewLease(ctx, location, leaseA)
		return &timing, err
	}
	release := func(ctx context.Context, s *blob.Azure) error { return s.ReleaseLease(ctx, location, leaseA) }
	releaseOp := func(ctx context.Context, s *blob.Azure) (*blob.Time, error) { return nil, release(ctx, s) }
	put := func(ctx context.Context, s *blob.Azure) error {
		args := blob.PutArgs{Location: location, Body: newReader(next, nil), Size: int64(len(next)), SHA256: digest(next), IfMatch: `"0x1"`, LeaseID: leaseA}
		_, err := s.Put(ctx, args)
		return err
	}
	leasedBy := func(id string) func(*service) bool {
		return func(s *service) bool {
			b, _ := s.get(leased)
			return b.lease == id
		}
	}
	holds := func(data []byte) func(*service) bool {
		return func(s *service) bool {
			b, ok := s.get(leased)
			return ok && bytes.Equal(b.data, data)
		}
	}

	tests := []struct {
		name string
		// acquired acquires leaseA, answered genuinely, before op; stolen then gives the lease to another holder.
		acquired, stolen bool
		// genuine gives the matched request the service's own answer without an error instead of a contradictory one.
		genuine bool
		match   func(*http.Request) bool
		// status and code are the 4xx answer the matched request receives: injected when contradictory, and the
		// service's own when genuine.
		status int
		code   string
		// op returns its Time, or nil when the call reports none and only its request shows that it was sent.
		op func(context.Context, *blob.Azure) (*blob.Time, error)
		// cancel ends the caller's context as the contradictory answer returns.
		cancel bool
		want   class
		// state reports whether the service shows the state expected after op.
		state func(*service) bool
		// then is a later call under a live context whose class and number of requests show the lease's local state
		// after op; after reports whether the service shows the state expected then.
		then      func(context.Context, *blob.Azure) error
		thenWant  class
		thenSends int
		after     func(*service) bool
	}{
		{
			// The catalog's acquireID releases only an AmbiguousAcquisition at once; a PreconditionFailed one would
			// leave a lease Azure granted held, blocking every later acquisition, until it expires.
			name:  "Error: an acquisition Azure granted and answered with a contradictory 409 is ambiguous and can be released",
			match: action("acquire"), status: http.StatusConflict, code: "LeaseAlreadyPresent", op: acquire,
			want: ambiguous, state: leasedBy(leaseAText),
			then: release, thenSends: 1, after: leasedBy(""),
		},
		{
			name:  "Error: an acquisition Azure granted and answered with a contradictory 409 as the caller cancels is ambiguous and can be released",
			match: action("acquire"), status: http.StatusConflict, code: "LeaseAlreadyPresent", op: acquire, cancel: true,
			want: ambiguous, state: leasedBy(leaseAText),
			then: release, thenSends: 1, after: leasedBy(""),
		},
		{
			// The catalog's renewReservation drops its publication ticket as lost after a PreconditionFailed or
			// NotFound renewal.
			name:     "Error: a renewal Azure applied and answered with a contradictory 409 keeps the lease until its earlier expiry",
			acquired: true, match: action("renew"), status: http.StatusConflict, code: "LeaseIdMismatchWithLeaseOperation", op: renew,
			want: temporary, state: leasedBy(leaseAText),
			then: put, thenSends: 1, after: holds(next),
		},
		{
			// The catalog's renewReservation returns a Canceled renewal unchanged and keeps its ticket.
			name:     "Error: a renewal Azure applied and answered with a contradictory 412 as the caller cancels is canceled and keeps the lease until its earlier expiry",
			acquired: true, match: action("renew"), status: http.StatusPreconditionFailed, code: "LeaseIdMismatchWithBlobOperation", op: renew, cancel: true,
			want: canceled, state: leasedBy(leaseAText),
			then: put, thenSends: 1, after: holds(next),
		},
		{
			// The catalog's release ignores the result, so only the lease's local state stops a later write under it.
			name:     "Error: a release Azure applied and answered with a contradictory 400 leaves the lease unusable",
			acquired: true, match: action("release"), status: http.StatusBadRequest, code: "InvalidHeaderValue", op: releaseOp,
			want: temporary, state: leasedBy(""),
			then: put, thenWant: precondition, after: holds(current),
		},
		{
			// A lost lease refuses a release without a request; only an uncertain one sends the later release, which
			// the service refuses because the first release applied.
			name:     "Error: a release Azure applied and answered with a contradictory 409 is uncertain and still permits a real release",
			acquired: true, match: action("release"), status: http.StatusConflict, code: "LeaseIdMismatchWithLeaseOperation", op: releaseOp,
			want: temporary, state: leasedBy(""),
			then: release, thenWant: precondition, thenSends: 1, after: leasedBy(""),
		},
		{
			name:     "Error: a release Azure applied and answered with a contradictory 412 as the caller cancels is canceled and still permits a real release",
			acquired: true, match: action("release"), status: http.StatusPreconditionFailed, code: "LeaseNotPresentWithLeaseOperation", op: releaseOp, cancel: true,
			want: canceled, state: leasedBy(""),
			then: release, thenWant: precondition, thenSends: 1, after: leasedBy(""),
		},
		{
			// The catalog's waitLane retries a PreconditionFailed acquisition as a busy lane, and acquireID releases
			// nothing for it.
			name:   "Error: an acquisition the service refuses, whose answer fails to close, is still refused and leaves nothing to release",
			stolen: true, genuine: true, match: action("acquire"), status: http.StatusConflict, code: "LeaseAlreadyPresent", op: acquire,
			want: precondition, state: leasedBy(other),
			then: release, thenWant: precondition, after: leasedBy(other),
		},
		{
			name:     "Error: a renewal the service refuses for another holder, whose answer fails to close, still loses the lease",
			acquired: true, stolen: true, genuine: true, match: action("renew"), status: http.StatusConflict, code: "LeaseIdMismatchWithLeaseOperation", op: renew,
			want: precondition, state: leasedBy(other),
			then: put, thenWant: precondition, after: holds(current),
		},
		{
			name:     "Error: a release the service refuses for another holder, whose answer fails to close, still loses the lease",
			acquired: true, stolen: true, genuine: true, match: action("release"), status: http.StatusConflict, code: "LeaseIdMismatchWithLeaseOperation", op: releaseOp,
			want: precondition, state: leasedBy(other),
			then: release, thenWant: precondition, after: leasedBy(other),
		},
	}
	for _, test := range tests {
		svc := newService()
		svc.seed(leased, current)
		ctx, cancel := context.WithCancel(t.Context())
		rt := &contradicting{w: newWire(svc, nil), match: test.match, status: test.status, code: test.code, genuine: test.genuine, closeErr: closeFailure}
		if test.cancel {
			rt.cancel = cancel
		}
		store := newStore(t, rt, 1)
		if test.acquired {
			if _, err := acquire(t.Context(), store); err != nil {
				t.Fatalf("TestContradictoryLeaseAnswers(%s): acquiring: %v", test.name, err)
			}
		}
		if test.stolen {
			svc.steal(leased, other)
		}

		before := len(rt.w.requests())
		timing, err := test.op(ctx, store)
		cancel()
		if got := classOf(err); got != test.want || timing != nil && !timing.Dispatched {
			t.Errorf("TestContradictoryLeaseAnswers(%s): got err == %v (%+v) with timing %+v, want dispatched %+v", test.name, err, got, timing, test.want)
		}
		switch re, ok := errors.AsType[*blob.ResponseError](err); {
		case test.genuine && (!ok || re.StatusCode != test.status || re.Code != test.code):
			t.Errorf("TestContradictoryLeaseAnswers(%s): got ResponseError %v in %v, want status %d and code %s", test.name, re, err, test.status, test.code)
		case !test.genuine && ok:
			t.Errorf("TestContradictoryLeaseAnswers(%s): got ResponseError %v from an answer the SDK discarded", test.name, re)
		}
		if errors.Is(err, dropped{}) == test.genuine || !errors.Is(err, closeFailure) || errors.Is(err, context.Canceled) != test.cancel {
			t.Errorf("TestContradictoryLeaseAnswers(%s): got err == %v, want the Close failure, the transport's error only from a contradictory answer and cancellation only when canceled", test.name, err)
		}
		if answered, closes := rt.closes(); !answered || closes != 1 || rt.w.open() != 0 {
			t.Errorf("TestContradictoryLeaseAnswers(%s): answered %t and closed the answer %d times with %d bodies open, want one close", test.name, answered, closes, rt.w.open())
		}
		if n := len(rt.w.requests()) - before; n != 1 {
			t.Errorf("TestContradictoryLeaseAnswers(%s): sent %d requests, want 1", test.name, n)
		}
		if !test.state(svc) {
			t.Errorf("TestContradictoryLeaseAnswers(%s): the service does not show the state expected after the request", test.name)
		}

		before = len(rt.w.requests())
		err = test.then(t.Context(), store)
		if got, n := classOf(err), len(rt.w.requests())-before; got != test.thenWant || n != test.thenSends {
			t.Errorf("TestContradictoryLeaseAnswers(%s): the later call got err == %v (%+v) with %d requests, want %+v with %d", test.name, err, got, n, test.thenWant, test.thenSends)
		}
		if !test.after(svc) || rt.w.open() != 0 {
			t.Errorf("TestContradictoryLeaseAnswers(%s): the service does not show the later call's expected state or %d bodies are open", test.name, rt.w.open())
		}
	}
}

// TestAcquireLeaseDuration shows that only finite whole-second durations from 15 to 60 seconds are requested; any
// other duration is refused before anything is sent.
func TestAcquireLeaseDuration(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		duration time.Duration
		// wantHeader is the x-ms-lease-duration sent; empty means no request may be sent.
		wantHeader string
		wantErr    class
	}{
		{name: "Success: the shortest lease", duration: 15 * time.Second, wantHeader: "15"},
		{name: "Success: the longest lease", duration: time.Minute, wantHeader: "60"},
		{name: "Error: no duration", wantErr: invalid},
		{name: "Error: Azure's infinite duration", duration: -time.Second, wantErr: invalid},
		{name: "Error: a second shorter than the shortest", duration: 14 * time.Second, wantErr: invalid},
		{name: "Error: a second longer than the longest", duration: 61 * time.Second, wantErr: invalid},
		{name: "Error: a fraction of a second", duration: 15*time.Second + 500*time.Millisecond, wantErr: invalid},
	}
	for _, test := range tests {
		svc := newService()
		svc.seed(leased, []byte("current snapshot"))
		w := newWire(svc, nil)
		store := newStore(t, w, 1)

		timing, err := store.AcquireLease(t.Context(), blob.LeaseArgs{Location: "catalog/current.pb", ID: leaseA, Duration: test.duration})
		if got := classOf(err); got != test.wantErr || (err == nil) != (test.wantErr == class{}) {
			t.Errorf("TestAcquireLeaseDuration(%s): got err == %v (%+v), want %+v", test.name, err, got, test.wantErr)
		}
		var headers []string
		for _, s := range w.requests() {
			headers = append(headers, s.header.Get("x-ms-lease-duration"))
		}
		wantHeaders := []string{test.wantHeader}
		wantLease := leaseAText
		if test.wantHeader == "" {
			wantHeaders, wantLease = nil, ""
		}
		if b, _ := svc.get(leased); !slices.Equal(headers, wantHeaders) || timing.Dispatched != (err == nil) || b.lease != wantLease {
			t.Errorf("TestAcquireLeaseDuration(%s): sent durations %q (dispatched %v) leaving lease %q, want %q", test.name, headers, timing.Dispatched, b.lease, wantHeaders)
		}
	}
}

// leaseFault makes the wire answer Lease Blob acquisitions with an Azure error, or lose the connection when status is
// zero; serve first lets the service grant the lease before the answer is lost. Other requests are served.
func leaseFault(status int, code string, serveFirst bool) hook {
	return func(req *http.Request, serve func() *http.Response) (*http.Response, error) {
		if req.Header.Get("x-ms-lease-action") != "acquire" {
			return serve(), nil
		}
		if serveFirst {
			serve().Body.Close()
		}
		if status == 0 {
			return nil, io.ErrUnexpectedEOF
		}
		return reply(req, status, code), nil
	}
}

func TestAcquireLeaseSingleDispatch(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		hook hook
		want class
		// releaseErr is the class of ReleaseLease afterwards; refused releases send nothing.
		releaseErr  class
		releaseSent bool
	}{
		{name: "Error: throttled", hook: leaseFault(http.StatusTooManyRequests, "TooManyRequests", false), want: temporary, releaseErr: precondition},
		{name: "Error: without authentication", hook: leaseFault(http.StatusUnauthorized, "InvalidAuthenticationInfo", false), want: unauthenticated, releaseErr: precondition},
		{name: "Error: without permission", hook: leaseFault(http.StatusForbidden, "AuthorizationPermissionMismatch", false), want: unauthorized, releaseErr: precondition},
		{name: "Error: leased by another holder", hook: leaseFault(http.StatusConflict, "LeaseAlreadyPresent", false), want: precondition, releaseErr: precondition},
		{name: "Error: a missing blob", hook: leaseFault(http.StatusNotFound, "BlobNotFound", false), want: notFound, releaseErr: precondition},
		{
			name: "Error: a server error is ambiguous", hook: leaseFault(http.StatusInternalServerError, "InternalError", false),
			want: ambiguous, releaseErr: precondition, releaseSent: true,
		},
		{
			name: "Error: a busy server is ambiguous", hook: leaseFault(http.StatusServiceUnavailable, "ServerBusy", false),
			want: ambiguous, releaseErr: precondition, releaseSent: true,
		},
		{
			name: "Error: a lost answer to a granted lease is ambiguous and can be released", hook: leaseFault(0, "", true),
			want: ambiguous, releaseSent: true,
		},
	}
	for _, test := range tests {
		svc := newService()
		svc.seed(leased, []byte("current snapshot"))
		svc.seed("iceflow/catalog/other.pb", []byte("other"))
		w := newWire(svc, test.hook)
		store := newStore(t, w, 10)
		args := blob.LeaseArgs{Location: "catalog/current.pb", ID: leaseA, Duration: 15 * time.Second}

		timing, err := store.AcquireLease(t.Context(), args)
		if got := classOf(err); got != test.want || !timing.Dispatched {
			t.Errorf("TestAcquireLeaseSingleDispatch(%s): got err == %v (%+v) with timing %+v, want dispatched %+v", test.name, err, got, timing, test.want)
		}
		if sends := w.requests(); len(sends) != 1 || sends[0].header.Get("x-ms-proposed-lease-id") != leaseAText || sends[0].header.Get("x-ms-lease-duration") != "15" {
			t.Errorf("TestAcquireLeaseSingleDispatch(%s): sent %+v, want one acquisition of %s for 15 seconds", test.name, sends, leaseAText)
		}
		if _, err := store.AcquireLease(t.Context(), args); classOf(err) != invalid {
			t.Errorf("TestAcquireLeaseSingleDispatch(%s): reusing the ID got err == %v, want an invalid argument", test.name, err)
		}
		args.Location = "catalog/other.pb"
		if _, err := store.AcquireLease(t.Context(), args); classOf(err) != invalid {
			t.Errorf("TestAcquireLeaseSingleDispatch(%s): reusing the ID elsewhere got err == %v, want an invalid argument", test.name, err)
		}
		if _, err := store.RenewLease(t.Context(), "catalog/current.pb", leaseA); classOf(err) != precondition {
			t.Errorf("TestAcquireLeaseSingleDispatch(%s): renewing got err == %v, want a refusal", test.name, err)
		}
		small := []byte("next")
		put := blob.PutArgs{Location: "catalog/current.pb", Body: newReader(small, nil), Size: 4, SHA256: digest(small), IfMatch: `"0x1"`, LeaseID: leaseA}
		if _, err := store.Put(t.Context(), put); classOf(err) != precondition {
			t.Errorf("TestAcquireLeaseSingleDispatch(%s): a leased Put got err == %v, want a refusal", test.name, err)
		}
		if n := len(w.requests()); n != 1 {
			t.Errorf("TestAcquireLeaseSingleDispatch(%s): sent %d requests before the release, want 1", test.name, n)
		}
		err = store.ReleaseLease(t.Context(), "catalog/current.pb", leaseA)
		if got := classOf(err); got != test.releaseErr || (len(w.requests()) == 2) != test.releaseSent {
			t.Errorf("TestAcquireLeaseSingleDispatch(%s): releasing got err == %v with %d requests, want %+v and sent %v", test.name, err, len(w.requests()), test.releaseErr, test.releaseSent)
		}
		if b, _ := svc.get(leased); test.releaseSent && b.lease != "" || w.open() != 0 {
			t.Errorf("TestAcquireLeaseSingleDispatch(%s): the blob is still leased by %q or %d bodies are open", test.name, b.lease, w.open())
		}
	}
}

func TestAcquireLeaseConcurrentDuplicates(t *testing.T) {
	t.Parallel()
	const callers = 16
	svc := newService()
	svc.seed(leased, []byte("current snapshot"))
	w := newWire(svc, nil)
	store := newStore(t, w, 1)
	ctx := t.Context()

	// Callers give the same ID parsed from different text, which must still be one ID sent once in canonical form.
	forms := []string{leaseAText, "{" + strings.ToUpper(leaseAText) + "}", "urn:uuid:" + leaseAText}
	errs := make([]error, callers)
	g := context.Pool(ctx).Group()
	for i := range callers {
		id := blob.LeaseID(uuid.MustParse(forms[i%len(forms)]))
		g.Go(ctx, func(ctx context.Context) error {
			_, errs[i] = store.AcquireLease(ctx, blob.LeaseArgs{Location: "catalog/current.pb", ID: id, Duration: time.Minute})
			return nil
		})
	}
	if err := g.Wait(ctx); err != nil {
		t.Fatalf("TestAcquireLeaseConcurrentDuplicates: %v", err)
	}
	granted := 0
	for i, err := range errs {
		switch c := classOf(err); {
		case err == nil:
			granted++
		case c != invalid:
			t.Errorf("TestAcquireLeaseConcurrentDuplicates: caller %d got err == %v, want an invalid argument", i, err)
		}
	}
	if sends := w.requests(); granted != 1 || len(sends) != 1 || sends[0].header.Get("x-ms-proposed-lease-id") != leaseAText {
		t.Errorf("TestAcquireLeaseConcurrentDuplicates: %d callers acquired with requests %+v, want exactly one of each proposing %s", granted, sends, leaseAText)
	}
}

// step is one call in a sequence against one store.
type step struct {
	name string
	do   func(context.Context) error
	want class
	// sends is the number of requests the call may send.
	sends int
}

// runSteps runs steps in order, checking each one's error class, the requests that sent counts and that no response
// body it reports open is left open after the step.
func runSteps(t *testing.T, test string, sent func() (requests, open int), steps []step) {
	t.Helper()
	for _, s := range steps {
		before, _ := sent()
		err := s.do(t.Context())
		if got := classOf(err); got != s.want {
			t.Errorf("%s(%s): got err == %v (%+v), want %+v", test, s.name, err, got, s.want)
		}
		after, open := sent()
		if n := after - before; n != s.sends || open != 0 {
			t.Errorf("%s(%s): sent %d requests leaving %d response bodies open, want %d and none open", test, s.name, n, open, s.sends)
		}
	}
}

// sent counts the wire's requests and the response bodies still open.
func (w *wire) sent() (requests, open int) {
	return len(w.requests()), w.open()
}

func TestLeaseCapacity(t *testing.T) {
	t.Parallel()
	svc := newService()
	svc.seed(leased, []byte("current snapshot"))
	w := newWire(svc, nil)
	store := newStore(t, w, 2)
	acquire := func(id blob.LeaseID) func(context.Context) error {
		return func(ctx context.Context) error {
			_, err := store.AcquireLease(ctx, blob.LeaseArgs{Location: "catalog/current.pb", ID: id, Duration: time.Minute})
			return err
		}
	}
	release := func(id blob.LeaseID) func(context.Context) error {
		return func(ctx context.Context) error { return store.ReleaseLease(ctx, "catalog/current.pb", id) }
	}
	steal := func(context.Context) error {
		svc.steal(leased, "ffffffff-ffff-4fff-bfff-ffffffffffff")
		return nil
	}

	runSteps(t, "TestLeaseCapacity", w.sent, []step{
		{name: "Error: the nil UUID is refused without a request or using the limit", do: acquire(nilLease), want: invalid},
		{name: "Success: the first ID", do: acquire(leaseA), sends: 1},
		{name: "Success: releasing it", do: release(leaseA), sends: 1},
		{name: "Success: another holder takes the lease", do: steal},
		{name: "Error: the second ID is refused by Azure but still used", do: acquire(leaseB), want: precondition, sends: 1},
		{name: "Error: a third ID exceeds the limit without a request", do: acquire(leaseC), want: exhausted},
		{name: "Error: the limit is never reset by a later call", do: acquire(leaseD), want: exhausted},
		{name: "Error: a used ID is still retired", do: acquire(leaseA), want: invalid},
		{name: "Error: a refused ID is still retired", do: acquire(leaseB), want: invalid},
	})
}

func TestLeaseLifecycle(t *testing.T) {
	t.Parallel()
	svc := newService()
	etag := blob.ETag(svc.seed(leased, []byte("current snapshot")))
	svc.seed("iceflow/catalog/other.pb", []byte("other"))
	failRenew := false
	w := newWire(svc, func(req *http.Request, serve func() *http.Response) (*http.Response, error) {
		if failRenew && req.Header.Get("x-ms-lease-action") == "renew" {
			return reply(req, http.StatusInternalServerError, "InternalError"), nil
		}
		return serve(), nil
	})
	store := newStore(t, w, 3)
	const location = "catalog/current.pb"
	acquire := func(id blob.LeaseID) func(context.Context) error {
		return func(ctx context.Context) error {
			_, err := store.AcquireLease(ctx, blob.LeaseArgs{Location: location, ID: id, Duration: 15 * time.Second})
			return err
		}
	}
	renew := func(location string, id blob.LeaseID) func(context.Context) error {
		return func(ctx context.Context) error {
			_, err := store.RenewLease(ctx, location, id)
			return err
		}
	}
	release := func(location string, id blob.LeaseID) func(context.Context) error {
		return func(ctx context.Context) error { return store.ReleaseLease(ctx, location, id) }
	}
	put := func(location string, id blob.LeaseID) func(context.Context) error {
		return func(ctx context.Context) error {
			b, _ := svc.get(leased)
			data := []byte("next snapshot")
			args := blob.PutArgs{
				Location: location, Body: newReader(data, nil), Size: int64(len(data)), SHA256: digest(data),
				IfMatch: blob.ETag(b.etag), LeaseID: id,
			}
			_, err := store.Put(ctx, args)
			return err
		}
	}
	// unguarded puts under the held lease with neither ETag condition, which must be refused before the body is
	// read or anything is sent or changed.
	unguarded := func(ctx context.Context) error {
		before, _ := svc.get(leased)
		data := []byte("unguarded snapshot")
		src := newReader(data, nil)
		_, err := store.Put(ctx, blob.PutArgs{Location: location, Body: src, Size: int64(len(data)), SHA256: digest(data), LeaseID: leaseA})
		after, _ := svc.get(leased)
		if src.data.Len() != len(data) || src.closed || after.etag != before.etag || !bytes.Equal(after.data, before.data) {
			t.Errorf("TestLeaseLifecycle(Error: a Put under the held lease with neither ETag condition): %d of %d bytes unread, closed %v, ETag %s -> %s, want the body and blob untouched", src.data.Len(), len(data), src.closed, before.etag, after.etag)
		}
		return err
	}
	set := func(fail bool) func(context.Context) error {
		return func(context.Context) error {
			failRenew = fail
			return nil
		}
	}
	steal := func(context.Context) error {
		svc.steal(leased, "ffffffff-ffff-4fff-bfff-ffffffffffff")
		return nil
	}

	runSteps(t, "TestLeaseLifecycle", w.sent, []step{
		{name: "Success: acquiring", do: acquire(leaseA), sends: 1},
		{name: "Success: a Put under the lease", do: put(location, leaseA), sends: 1},
		{name: "Error: a Put under the held lease with neither ETag condition", do: unguarded, want: invalid},
		{name: "Error: a Put under the nil lease ID, which means none, is refused by Azure", do: put(location, nilLease), want: precondition, sends: 1},
		{name: "Error: a Put under a lease this client never acquired", do: put(location, leaseB), want: invalid},
		{name: "Error: a Put under the lease at another location", do: put("catalog/other.pb", leaseA), want: invalid},
		{name: "Success: renewing through the canonical az:// location", do: renew("az://warehouse/iceflow/catalog/current.pb", leaseA), sends: 1},
		{name: "Error: renewing at another location", do: renew("catalog/other.pb", leaseA), want: invalid},
		{name: "Error: renewing a lease this client never acquired", do: renew(location, leaseB), want: invalid},
		{name: "Error: renewing the nil UUID", do: renew(location, nilLease), want: invalid},
		{name: "Error: releasing the nil UUID", do: release(location, nilLease), want: invalid},
		{name: "Success: releasing", do: release(location, leaseA), sends: 1},
		{name: "Error: renewing a released lease", do: renew(location, leaseA), want: precondition},
		{name: "Error: a Put under a released lease", do: put(location, leaseA), want: precondition},
		{name: "Error: releasing a released lease", do: release(location, leaseA), want: precondition},
		{name: "Success: acquiring a second lease", do: acquire(leaseB), sends: 1},
		{name: "Success: a server error renewing it", do: set(true)},
		{name: "Error: the failed renewal", do: renew(location, leaseB), want: temporary, sends: 1},
		{name: "Success: the lease is still held until its earlier expiry", do: put(location, leaseB), sends: 1},
		{name: "Success: no more server errors", do: set(false)},
		{name: "Success: another holder takes the lease", do: steal},
		{name: "Error: Azure reports the lease held under another ID", do: renew(location, leaseB), want: precondition, sends: 1},
		{name: "Error: renewing a lost lease", do: renew(location, leaseB), want: precondition},
		{name: "Error: a Put under a lost lease", do: put(location, leaseB), want: precondition},
		{name: "Error: releasing a lost lease", do: release(location, leaseB), want: precondition},
	})
	if b, _ := svc.get(leased); string(b.data) != "next snapshot" || b.etag == string(etag) {
		t.Errorf("TestLeaseLifecycle: the blob holds %q, want the leased Put's bytes", b.data)
	}
	// Every lease ID reaches Azure in canonical lowercase form, and the Put under the nil lease ID sends none.
	var ids []string
	for _, s := range w.requests() {
		ids = append(ids, s.header.Get("x-ms-proposed-lease-id")+s.header.Get("x-ms-lease-id"))
	}
	b := uuid.UUID(leaseB).String()
	if want := []string{leaseAText, leaseAText, "", leaseAText, leaseAText, b, b, b, b}; !slices.Equal(ids, want) {
		t.Errorf("TestLeaseLifecycle: sent lease IDs %q, want %q", ids, want)
	}
}

func TestAcquireLeaseLateAnswer(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// answer alters the answer to the granted acquisition or, by returning an error, replaces it as a lost
		// answer; cancel ends the caller's context.
		answer func(resp *http.Response, cancel context.CancelFunc) error
		// cause is the error the result must wrap, if any.
		cause error
	}{
		{
			name: "Error: a grant answered after the caller canceled", cause: context.Canceled,
			answer: func(_ *http.Response, cancel context.CancelFunc) error {
				cancel()
				return nil
			},
		},
		{
			name: "Error: a grant whose answer is lost to a deadline", cause: context.DeadlineExceeded,
			answer: func(*http.Response, context.CancelFunc) error {
				return fmt.Errorf("awaiting the answer: %w", context.DeadlineExceeded)
			},
		},
		{
			name: "Error: a grant without a Date",
			answer: func(resp *http.Response, _ context.CancelFunc) error {
				resp.Header.Del("Date")
				return nil
			},
		},
		{
			name: "Error: a grant with a malformed Date",
			answer: func(resp *http.Response, _ context.CancelFunc) error {
				resp.Header.Set("Date", "yesterday")
				return nil
			},
		},
		{
			name: "Error: a grant of another lease ID",
			answer: func(resp *http.Response, _ context.CancelFunc) error {
				resp.Header.Set("x-ms-lease-id", uuid.UUID(leaseB).String())
				return nil
			},
		},
		{
			name: "Error: a grant of the lease ID in braces rather than canonical form",
			answer: func(resp *http.Response, _ context.CancelFunc) error {
				resp.Header.Set("x-ms-lease-id", "{"+leaseAText+"}")
				return nil
			},
		},
		{
			name: "Error: a grant with status 200 instead of 201",
			answer: func(resp *http.Response, _ context.CancelFunc) error {
				resp.StatusCode, resp.Status = http.StatusOK, "200 OK"
				return nil
			},
		},
	}
	for _, test := range tests {
		svc := newService()
		svc.seed(leased, []byte("current snapshot"))
		ctx, cancel := context.WithCancel(t.Context())
		w := newWire(svc, func(req *http.Request, serve func() *http.Response) (*http.Response, error) {
			resp := serve()
			if req.Header.Get("x-ms-lease-action") != "acquire" {
				return resp, nil
			}
			if err := test.answer(resp, cancel); err != nil {
				resp.Body.Close()
				return nil, err
			}
			return resp, nil
		})
		store := newStore(t, w, 1)

		timing, err := store.AcquireLease(ctx, blob.LeaseArgs{Location: "catalog/current.pb", ID: leaseA, Duration: 15 * time.Second})
		cancel()
		if got := classOf(err); got != ambiguous || !timing.Dispatched || (test.cause != nil && !errors.Is(err, test.cause)) {
			t.Errorf("TestAcquireLeaseLateAnswer(%s): got err == %v (%+v) with timing %+v, want a dispatched ambiguous acquisition caused by %v", test.name, err, got, timing, test.cause)
		}
		if _, err := store.RenewLease(t.Context(), "catalog/current.pb", leaseA); classOf(err) != precondition {
			t.Errorf("TestAcquireLeaseLateAnswer(%s): renewing got err == %v, want a refusal", test.name, err)
		}
		if err := store.ReleaseLease(t.Context(), "catalog/current.pb", leaseA); err != nil {
			t.Errorf("TestAcquireLeaseLateAnswer(%s): releasing got err == %v", test.name, err)
		}
		if b, _ := svc.get(leased); len(w.requests()) != 2 || b.lease != "" || w.open() != 0 {
			t.Errorf("TestAcquireLeaseLateAnswer(%s): sent %d requests leaving lease %q and %d bodies open, want an acquisition and a release", test.name, len(w.requests()), b.lease, w.open())
		}
	}
}

// clock is a store's clock. It starts at the real time, keeping its monotonic reading, and moves only when advanced.
type clock struct {
	mu sync.Mutex
	at time.Time
}

func (c *clock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.at
}

func (c *clock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.at = c.at.Add(d)
}

// lapse is a store whose clock moves only when a step, the wire or the token source advances it.
type lapse struct {
	// test names the test and scenario in failures.
	test  string
	clk   *clock
	svc   *service
	w     *wire
	store *blob.Azure
	// answerDelay advances the clock while the next renewal is answered.
	answerDelay time.Duration
	// tokenDelay advances the clock while a token is issued, once tokenSkip more tokens were issued without delay.
	tokenDelay time.Duration
	tokenSkip  int
}

func newLapse(t *testing.T, test string) *lapse {
	l := &lapse{test: test, clk: &clock{at: time.Now()}, svc: newService()}
	l.svc.seed(leased, []byte("current snapshot"))
	l.w = newWire(l.svc, func(req *http.Request, serve func() *http.Response) (*http.Response, error) {
		resp := serve()
		if req.Header.Get("x-ms-lease-action") == "renew" {
			l.clk.advance(l.answerDelay)
			l.answerDelay = 0
		}
		return resp, nil
	})
	source := tokenFunc(func(context.Context, string) (blob.Token, error) {
		if l.tokenSkip > 0 {
			l.tokenSkip--
		} else {
			l.clk.advance(l.tokenDelay)
			l.tokenDelay = 0
		}
		return blob.Token{Value: token, ExpiresAt: l.clk.now().Add(time.Hour)}, nil
	})
	store, err := blob.NewAt(t.Context(), blob.NewArgs{
		AccountURL: account, Container: container, Prefix: prefix, CredentialMode: blob.CredentialManagedIdentity,
		UploadTimeout: time.Minute, LeaseAcquisitions: 1,
	}, l.clk.now, blob.WithTransport(l.w), blob.WithCredentials(source))
	if err != nil {
		t.Fatalf("%s: NewAt: %v", test, err)
	}
	l.store = store
	return l
}

func TestLeaseExpiry(t *testing.T) {
	t.Parallel()
	const location = "catalog/current.pb"
	acquire := func(l *lapse) step {
		return step{name: "Success: acquiring a 15-second lease", sends: 1, do: func(ctx context.Context) error {
			_, err := l.store.AcquireLease(ctx, blob.LeaseArgs{Location: location, ID: leaseA, Duration: 15 * time.Second})
			return err
		}}
	}
	advance := func(l *lapse, d time.Duration) step {
		return step{name: "Success: time passes", do: func(context.Context) error {
			l.clk.advance(d)
			return nil
		}}
	}
	renew := func(l *lapse, name string, want class, sends int) step {
		return step{name: name, want: want, sends: sends, do: func(ctx context.Context) error {
			_, err := l.store.RenewLease(ctx, location, leaseA)
			return err
		}}
	}
	release := func(l *lapse) step {
		return step{name: "Success: releasing is still permitted", sends: 1, do: func(ctx context.Context) error {
			return l.store.ReleaseLease(ctx, location, leaseA)
		}}
	}
	// put writes size bytes under the lease. A Put that fails must not have dispatched its final request, and a
	// refused Put leaves the blob unchanged.
	put := func(l *lapse, name string, size int, want class, sends int) step {
		return step{name: name, want: want, sends: sends, do: func(ctx context.Context) error {
			b, _ := l.svc.get(leased)
			data := pattern(size)
			result, err := l.store.Put(ctx, blob.PutArgs{
				Location: location, Body: newReader(data, nil), Size: int64(size), SHA256: digest(data), IfMatch: blob.ETag(b.etag),
				LeaseID: leaseA,
			})
			if after, _ := l.svc.get(leased); err != nil && (result.Timing.Dispatched || after.etag != b.etag) {
				t.Errorf("%s(%s): a refused Put dispatched its final request with timing %+v or changed the blob", l.test, name, result.Timing)
			}
			return err
		}}
	}
	slowToken := func(l *lapse, skip int) step {
		return step{name: "Success: the next token is slow", do: func(context.Context) error {
			l.tokenSkip, l.tokenDelay = skip, 2*time.Second
			return nil
		}}
	}

	tests := []struct {
		name  string
		steps func(*lapse) []step
	}{
		{
			name: "Error: a renewal answered after the old expiry does not revive the lease",
			steps: func(l *lapse) []step {
				return []step{
					acquire(l), advance(l, 14*time.Second),
					{name: "Success: the renewal is answered 1.5 seconds later", do: func(context.Context) error {
						l.answerDelay = 1500 * time.Millisecond
						return nil
					}},
					renew(l, "Error: the late renewal", deadline, 1),
					renew(l, "Error: renewing the expired lease", precondition, 0),
					put(l, "Error: a Put under the expired lease", 1, precondition, 0),
					release(l),
				}
			},
		},
		{
			name: "Success: a renewal answered before the old expiry extends the lease from its send",
			steps: func(l *lapse) []step {
				return []step{
					acquire(l), advance(l, 14*time.Second),
					{name: "Success: the renewal is answered half a second later", do: func(context.Context) error {
						l.answerDelay = 500 * time.Millisecond
						return nil
					}},
					renew(l, "Success: the timely renewal", class{}, 1),
					advance(l, 6*time.Second),
					put(l, "Success: a Put after the old expiry", 1, class{}, 1),
					advance(l, 9*time.Second),
					put(l, "Error: a Put after the renewed expiry", 1, precondition, 0),
					release(l),
				}
			},
		},
		{
			name: "Error: a slow token does not let a renewal dispatch after the expiry",
			steps: func(l *lapse) []step {
				return []step{
					acquire(l), advance(l, 14*time.Second), slowToken(l, 0),
					renew(l, "Error: the renewal whose token arrives after the expiry", precondition, 0),
					renew(l, "Error: renewing the expired lease", precondition, 0),
					put(l, "Error: a Put under the expired lease", 1, precondition, 0),
					release(l),
				}
			},
		},
		{
			name: "Error: a slow token does not let a Put Blob dispatch after the expiry",
			steps: func(l *lapse) []step {
				return []step{
					acquire(l), advance(l, 14*time.Second), slowToken(l, 0),
					put(l, "Error: the Put whose token arrives after the expiry", 1, precondition, 0),
					renew(l, "Error: renewing the expired lease", precondition, 0),
					release(l),
				}
			},
		},
		{
			name: "Error: a slow token does not let a Put Block List dispatch after the expiry",
			steps: func(l *lapse) []step {
				return []step{
					acquire(l), advance(l, 14*time.Second), slowToken(l, 2),
					put(l, "Error: the Put whose commit token arrives after the expiry", chunk+1, precondition, 2),
					renew(l, "Error: renewing the expired lease", precondition, 0),
					release(l),
				}
			},
		},
	}
	for _, test := range tests {
		l := newLapse(t, "TestLeaseExpiry("+test.name+")")
		runSteps(t, l.test, l.w.sent, test.steps(l))
	}
}

// identity is an Azure SDK credential that always fails with err.
type identity struct {
	err error
}

func (i identity) GetToken(context.Context, azpolicy.TokenRequestOptions) (azcore.AccessToken, error) {
	return azcore.AccessToken{}, i.err
}

// authFailure is the error an Azure SDK credential returns when its identity endpoint answers with status.
func authFailure(status int) *azidentity.AuthenticationFailedError {
	resp := &http.Response{StatusCode: status, Status: http.StatusText(status), Header: http.Header{}, Body: http.NoBody}
	return &azidentity.AuthenticationFailedError{RawResponse: resp}
}

// TestTokens checks how token failures are classified. Every failure retires the acquisition's lease ID without a
// request, even when the credential recovers.
func TestTokens(t *testing.T) {
	t.Parallel()
	const secret = "secret-token-value"
	canceledCtx, cancel := context.WithCancel(t.Context())
	cancel()
	cancelingCtx, cancelDuring := context.WithCancel(t.Context())
	defer cancelDuring()
	malformedCtx, cancelMalformed := context.WithCancel(t.Context())
	defer cancelMalformed()
	// canceledForGood is a cancellation that also keeps a permanent failure of the same request.
	canceledForGood := class{errors.CatRequest, errors.TypeCanceled, true}
	// rejected matches any Unauthenticated classification in a chain, such as the token check's own.
	rejected := errors.Error{Category: errors.CatAuthentication, Type: errors.TypeUnauthenticated, Msg: errors.New("an Unauthenticated classification")}
	interrupted := errors.New("identity request interrupted")
	timeout, throttled, failed, down, gateway := authFailure(408), authFailure(429), authFailure(500), authFailure(503), authFailure(504)
	refused, malformed := authFailure(401), authFailure(400)
	unanswered := &azidentity.AuthenticationFailedError{}
	endpointDown := errors.New("identity endpoint unavailable")
	sdk := func(err error) tokenFunc { return blob.SDKCredential(identity{err: err}).Token }

	tests := []struct {
		name   string
		ctx    context.Context
		source tokenFunc
		want   class
		causes []error
	}{
		{
			name: "Error: the credential fails",
			source: func(context.Context, string) (blob.Token, error) {
				return blob.Token{}, errors.New("managed identity endpoint unavailable")
			},
			want: unauthenticated,
		},
		{name: "Error: the identity endpoint times out", source: sdk(timeout), want: temporary, causes: []error{timeout}},
		{name: "Error: the identity endpoint throttles", source: sdk(throttled), want: temporary, causes: []error{throttled}},
		{name: "Error: the identity endpoint fails", source: sdk(failed), want: temporary, causes: []error{failed}},
		{name: "Error: the identity endpoint is unavailable", source: sdk(down), want: temporary, causes: []error{down}},
		{name: "Error: the identity endpoint's gateway times out", source: sdk(gateway), want: temporary, causes: []error{gateway}},
		{name: "Error: the identity endpoint never answers", source: sdk(unanswered), want: temporary, causes: []error{unanswered}},
		{name: "Error: the identity endpoint refuses the credential", source: sdk(refused), want: unauthenticated, causes: []error{refused}},
		{name: "Error: the identity endpoint rejects the request", source: sdk(malformed), want: unauthenticated, causes: []error{malformed}},
		{
			name: "Error: a token source reports a temporary failure",
			source: func(ctx context.Context, _ string) (blob.Token, error) {
				return blob.Token{}, errors.E(ctx, errors.CatResource, errors.TypeTemporaryUnavailable, endpointDown)
			},
			want:   temporary,
			causes: []error{endpointDown},
		},
		{
			name: "Error: a wrapped temporary token-source pointer stays retryable",
			source: func(ctx context.Context, _ string) (blob.Token, error) {
				outage := errors.E(ctx, errors.CatResource, errors.TypeTemporaryUnavailable, endpointDown)
				return blob.Token{}, errors.Join(&outage)
			},
			want: temporary, causes: []error{endpointDown},
		},
		{
			name: "Error: a secondary temporary cause cannot make an unclassified token rejection retryable",
			source: func(ctx context.Context, _ string) (blob.Token, error) {
				outage := errors.E(ctx, errors.CatResource, errors.TypeTemporaryUnavailable, endpointDown)
				return blob.Token{}, errors.Join(interrupted, outage)
			},
			want: unauthenticated, causes: []error{interrupted, endpointDown},
		},
		{
			name: "Error: an expired token",
			source: func(context.Context, string) (blob.Token, error) {
				return blob.Token{Value: secret, ExpiresAt: time.Now().Add(-time.Second)}, nil
			},
			want: unauthenticated,
		},
		{
			name: "Error: a token that would inject a header",
			source: func(context.Context, string) (blob.Token, error) {
				return blob.Token{Value: secret + "\r\nX-Ms-Version: 1999-01-01", ExpiresAt: time.Now().Add(time.Hour)}, nil
			},
			want: unauthenticated,
		},
		{
			name: "Error: an empty token",
			source: func(context.Context, string) (blob.Token, error) {
				return blob.Token{ExpiresAt: time.Now().Add(time.Hour)}, nil
			},
			want: unauthenticated,
		},
		{
			name: "Error: the caller cancels while the token is obtained", ctx: canceledCtx,
			source: func(ctx context.Context, _ string) (blob.Token, error) { return blob.Token{}, ctx.Err() },
			want:   canceled, causes: []error{context.Canceled},
		},
		{
			name: "Error: a token source that fails as the caller cancels keeps its own failure", ctx: cancelingCtx,
			source: func(context.Context, string) (blob.Token, error) {
				cancelDuring()
				return blob.Token{}, errors.Join(interrupted, context.Canceled)
			},
			want: canceled, causes: []error{context.Canceled, interrupted},
		},
		{
			name: "Error: a malformed token returned as the caller cancels is a permanent cancellation keeping the token's rejection", ctx: malformedCtx,
			source: func(context.Context, string) (blob.Token, error) {
				cancelMalformed()
				return blob.Token{Value: secret + "\r\nX-Ms-Version: 1999-01-01", ExpiresAt: time.Now().Add(time.Hour)}, nil
			},
			want: canceledForGood, causes: []error{context.Canceled, errors.ErrPermanent, rejected},
		},
	}
	for _, test := range tests {
		ctx := test.ctx
		if ctx == nil {
			ctx = t.Context()
		}
		var scopes []string
		recovered := false
		source := tokenFunc(func(ctx context.Context, scope string) (blob.Token, error) {
			scopes = append(scopes, scope)
			if recovered {
				return blob.Token{Value: token, ExpiresAt: time.Now().Add(time.Hour)}, nil
			}
			return test.source(ctx, scope)
		})
		svc := newService()
		svc.seed("iceflow/catalog/current.pb", []byte("current snapshot"))
		w := newWire(svc, nil)
		store, err := blob.New(t.Context(), blob.NewArgs{
			AccountURL: account, Container: container, Prefix: prefix, CredentialMode: blob.CredentialManagedIdentity,
			UploadTimeout: time.Minute, LeaseAcquisitions: 2,
		}, blob.WithTransport(w), blob.WithCredentials(source))
		if err != nil {
			t.Fatalf("TestTokens(%s): New: %v", test.name, err)
		}

		_, getErr := store.Get(ctx, "catalog/current.pb")
		timing, acquireErr := store.AcquireLease(ctx, blob.LeaseArgs{Location: "catalog/current.pb", ID: leaseA, Duration: time.Minute})
		for _, err := range []error{getErr, acquireErr} {
			if got, sel := classOf(err), selected(err); got != test.want || sel != test.want || strings.Contains(err.Error(), secret) {
				t.Errorf("TestTokens(%s): got err == %v (%+v, selected %+v), want %+v without the token", test.name, err, got, sel, test.want)
			}
			for _, cause := range test.causes {
				if !errors.Is(err, cause) {
					t.Errorf("TestTokens(%s): got err == %v, want it to keep the cause %v", test.name, err, cause)
				}
			}
		}
		recovered = true
		_, reuseErr := store.AcquireLease(t.Context(), blob.LeaseArgs{Location: "catalog/current.pb", ID: leaseA, Duration: time.Minute})
		if classOf(reuseErr) != invalid || timing.Dispatched || len(w.requests()) != 0 {
			t.Errorf("TestTokens(%s): reuse got %v and timing %+v with %d requests, want a retired ID and nothing sent", test.name, reuseErr, timing, len(w.requests()))
		}
		if len(scopes) != 2 || scopes[0] != "https://storage.azure.com/.default" {
			t.Errorf("TestTokens(%s): requested token scopes %q, want two for the storage scope", test.name, scopes)
		}
		obj, err := store.Get(t.Context(), "catalog/current.pb")
		if err != nil {
			t.Errorf("TestTokens(%s): Get after the credential recovered got err == %v", test.name, err)
			continue
		}
		obj.Body.Close()
		if got := ops(w.requests()); len(got) != 1 || len(scopes) != 3 {
			t.Errorf("TestTokens(%s): after the credential recovered got requests %q and %d token requests, want one Get and three", test.name, got, len(scopes))
		}
	}
}

// serveTLS serves svc over TLS on an in-memory listener. It returns the server and a transport that trusts the
// server's certificate, which is valid for example.com, and dials the server in memory whatever the address.
func serveTLS(svc http.Handler) (*httptest.Server, *http.Transport) {
	lis := bufconn.Listen(sizes.MiB)
	srv := &httptest.Server{Listener: lis, Config: &http.Server{Handler: svc, ErrorLog: log.New(io.Discard, "", 0)}}
	srv.StartTLS()
	tr := srv.Client().Transport.(*http.Transport)
	tr.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) { return lis.DialContext(ctx) }
	// The server cannot keep a TLS connection over bufconn alive: bufconn's deadline errors are not temporary, so
	// the read the server aborts after each response breaks the connection. Reusing one would race with its close.
	tr.DisableKeepAlives = true
	return srv, tr
}

// TestDefaultTransport checks that requests the default transport never wrote are certain failures, not
// indeterminate writes or ambiguous acquisitions.
func TestDefaultTransport(t *testing.T) {
	t.Parallel()
	store, err := blob.New(t.Context(), blob.NewArgs{
		AccountURL: "https://127.0.0.1:1", Container: container, Prefix: prefix, CredentialMode: blob.CredentialManagedIdentity,
		UploadTimeout: time.Minute, LeaseAcquisitions: 1,
	}, blob.WithCredentials(credentials{}))
	if err != nil {
		t.Fatalf("TestDefaultTransport: New: %v", err)
	}
	data := []byte("current snapshot")

	result, putErr := store.Put(t.Context(), blob.PutArgs{Location: "catalog/current.pb", Body: newReader(data, nil), Size: int64(len(data)), SHA256: digest(data), IfNoneMatch: true})
	timing, acquireErr := store.AcquireLease(t.Context(), blob.LeaseArgs{Location: "catalog/current.pb", ID: leaseA, Duration: time.Minute})
	deleteErr := store.Delete(t.Context(), "catalog/current.pb", `"0x1"`)
	for _, err := range []error{putErr, acquireErr, deleteErr} {
		if got := classOf(err); got != temporary {
			t.Errorf("TestDefaultTransport: got err == %v (%+v), want an unsent request's temporary failure", err, got)
		}
	}
	if result.Timing.Dispatched || timing.Dispatched {
		t.Errorf("TestDefaultTransport: got Put timing %+v and lease timing %+v, want neither dispatched", result.Timing, timing)
	}
	if err := store.ReleaseLease(t.Context(), "catalog/current.pb", leaseA); classOf(err) != precondition {
		t.Errorf("TestDefaultTransport: releasing an unsent acquisition got err == %v, want a refusal", err)
	}
}

// TestTLSWire runs the adapter over real TLS connections, in memory, to the fake service with an injected transport
// that trusts the test server's certificate.
func TestTLSWire(t *testing.T) {
	t.Parallel()
	svc := newService()
	srv, tr := serveTLS(svc)
	defer srv.Close()
	store := tlsStore(t, tr)
	small := []byte("current snapshot")
	large := pattern(2*chunk + 1)
	var etag blob.ETag
	put := func(location string, data []byte, ifMatch *blob.ETag, id blob.LeaseID) func(context.Context) error {
		return func(ctx context.Context) error {
			args := blob.PutArgs{Location: location, Body: newReader(data, nil), Size: int64(len(data)), SHA256: digest(data), LeaseID: id}
			if ifMatch == nil {
				args.IfNoneMatch = true
			} else {
				args.IfMatch = *ifMatch
			}
			result, err := store.Put(ctx, args)
			if err == nil && location == "catalog/current.pb" {
				etag = result.ETag
			}
			return err
		}
	}
	get := func(location string, want []byte) func(context.Context) error {
		return func(ctx context.Context) error {
			obj, err := store.Get(ctx, location)
			if err != nil {
				return err
			}
			defer obj.Body.Close()
			data, err := io.ReadAll(obj.Body)
			if err == nil && !bytes.Equal(data, want) {
				t.Errorf("TestTLSWire: Get(%s) read %d bytes that differ from the %d written", location, len(data), len(want))
			}
			return err
		}
	}
	interrupted := func(ctx context.Context) error {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		obj, err := store.Get(ctx, "data/large")
		if err != nil {
			return err
		}
		defer obj.Body.Close()
		if _, err := io.ReadFull(obj.Body, make([]byte, sizes.KiB)); err != nil {
			return err
		}
		cancel()
		_, err = io.Copy(io.Discard, obj.Body)
		return err
	}
	list := func(ctx context.Context) error {
		var got []string
		err := store.List(ctx, "", func(info blob.ObjectInfo) error {
			got = append(got, info.Ref.Location)
			return nil
		})
		if want := []string{"az://warehouse/iceflow/catalog/current.pb", "az://warehouse/iceflow/data/large"}; err == nil && !slices.Equal(got, want) {
			t.Errorf("TestTLSWire: listed %q, want %q", got, want)
		}
		return err
	}
	acquire := func(id blob.LeaseID) func(context.Context) error {
		return func(ctx context.Context) error {
			_, err := store.AcquireLease(ctx, blob.LeaseArgs{Location: "catalog/current.pb", ID: id, Duration: 15 * time.Second})
			return err
		}
	}
	throttle := func(status int, code string) func(context.Context) error {
		return func(context.Context) error {
			svc.setFault(func(r *http.Request) (int, string) {
				if r.URL.Query().Get("comp") == "lease" {
					return status, code
				}
				return 0, ""
			})
			return nil
		}
	}

	// Response bodies on the real TLS wire are not tracked, so only requests are counted.
	sent := func() (int, int) { return svc.count(), 0 }
	runSteps(t, "TestTLSWire", sent, []step{
		{name: "Success: creating a small blob", do: put("catalog/current.pb", small, nil, nilLease), sends: 1},
		{name: "Success: reading it", do: get("catalog/current.pb", small), sends: 1},
		{name: "Success: creating a staged blob", do: put("data/large", large, nil, nilLease), sends: 4},
		{name: "Success: reading the staged blob", do: get("az://warehouse/iceflow/data/large", large), sends: 1},
		{name: "Error: a read canceled part way", do: interrupted, want: canceled, sends: 1},
		{name: "Success: listing", do: list, sends: 1},
		{name: "Success: acquiring a lease", do: acquire(leaseA), sends: 1},
		{name: "Success: replacing the blob under the lease", do: put("catalog/current.pb", large, &etag, leaseA), sends: 4},
		{name: "Success: renewing", do: func(ctx context.Context) error {
			_, err := store.RenewLease(ctx, "catalog/current.pb", leaseA)
			return err
		}, sends: 1},
		{name: "Success: releasing", do: func(ctx context.Context) error { return store.ReleaseLease(ctx, "catalog/current.pb", leaseA) }, sends: 1},
		{name: "Success: deleting", do: func(ctx context.Context) error { return store.Delete(ctx, "catalog/current.pb", etag) }, sends: 1},
		{name: "Error: deleting it again", do: func(ctx context.Context) error { return store.Delete(ctx, "catalog/current.pb", etag) }, want: notFound, sends: 1},
		{name: "Success: Azure starts throttling leases", do: throttle(http.StatusTooManyRequests, "TooManyRequests")},
		{name: "Error: a throttled acquisition is sent once", do: acquire(leaseB), want: temporary, sends: 1},
		{name: "Error: its ID is retired", do: acquire(leaseB), want: invalid},
		{name: "Error: the client has no IDs left", do: acquire(leaseC), want: exhausted},
	})
}
