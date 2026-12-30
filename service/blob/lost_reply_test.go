package blob_test

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// tlsStore constructs an independent SDK adapter and lease history over the fixture's trusted TLS transport.
func tlsStore(t *testing.T, tr *http.Transport) *blob.Azure {
	t.Helper()
	store, err := blob.New(t.Context(), blob.NewArgs{
		AccountURL: "https://example.com", Container: container, Prefix: prefix, CredentialMode: blob.CredentialManagedIdentity,
		UploadTimeout: time.Minute, LeaseAcquisitions: 2,
	}, blob.WithTransport(tr), blob.WithCredentials(credentials{}))
	if err != nil {
		t.Fatalf("construct TLS fixture adapter: %v", err)
	}
	return store
}

// TestTLSLateAcquisition holds an actual SDK acquisition at the fixture after receipt and drops its connection.
// A release refused before that acquisition takes effect cannot cancel it. A different held lease on the same
// target does exclude it. Even if the fixture later grants its request, the original client sends neither a
// dependent write nor a second release. This exercises request ordering, not finite lease expiry or live Azure.
func TestTLSLateAcquisition(t *testing.T) {
	t.Parallel()
	const location = "catalog/current.pb"
	tests := []struct {
		name      string
		peerFirst bool
		wantApply int
	}{
		{"Success: late acquisition can take effect after unsuccessful cleanup", false, http.StatusCreated},
		{"Success: a peer holding the target first excludes the late acquisition", true, http.StatusConflict},
		{"Success: discarding the captured request leaves the target available", false, 0},
	}
	for _, test := range tests {
		ctx := t.Context()
		svc := newService()
		tag := blob.ETag(svc.seed(leased, []byte("before")))
		var captured atomic.Pointer[http.Request]
		var calls atomic.Int32
		srv, tr := serveTLS(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := calls.Add(1)
			action, id := r.Header.Get("x-ms-lease-action"), r.Header.Get("x-ms-proposed-lease-id")
			if r.Method != http.MethodPut || r.URL.Path != "/"+container+"/"+leased || r.URL.Query().Get("comp") != "lease" ||
				!(n == 1 && action == "acquire" && id == leaseAText || n == 2 && action == "release" &&
					r.Header.Get("x-ms-lease-id") == leaseAText || n == 3 && action == "acquire" && id == uuid.UUID(leaseB).String()) {
				t.Errorf("%s: unexpected physical request %d: %s %s %s", test.name, n, r.Method, r.URL, action)
			}
			if r.Header.Get("x-ms-proposed-lease-id") == leaseAText {
				copy := r.Clone(context.WithoutCancel(r.Context()))
				copy.Body = nil
				if !captured.CompareAndSwap(nil, copy) {
					t.Errorf("%s: original acquisition sent twice", test.name)
				}
				panic(http.ErrAbortHandler)
			}
			svc.ServeHTTP(w, r)
		}))
		t.Cleanup(srv.Close)
		owner, peer := tlsStore(t, tr), tlsStore(t, tr)
		a := blob.LeaseArgs{Location: location, ID: leaseA, Duration: 15 * time.Second}
		timing, err := owner.AcquireLease(ctx, a)
		req := captured.Load()
		if classOf(err) != ambiguous || !timing.Dispatched || !timing.Server.IsZero() || req == nil ||
			req.URL.Path != "/"+container+"/"+leased || req.URL.Query().Get("comp") != "lease" || req.Method != http.MethodPut ||
			req.Header.Get("x-ms-lease-action") != "acquire" || req.Header.Get("x-ms-lease-duration") != "15" {
			t.Fatalf("%s: acquisition was not captured as a dispatched, unanswered finite request: %+v, %v", test.name, timing, err)
		}
		err = owner.ReleaseLease(ctx, location, a.ID)
		re, ok := errors.AsType[*blob.ResponseError](err)
		if classOf(err) != precondition || !ok || re.Code != "LeaseNotPresentWithLeaseOperation" || calls.Load() != 2 {
			t.Fatalf("%s: release before application: %v", test.name, err)
		}
		b := a
		b.ID = leaseB
		if test.peerFirst {
			if _, err := peer.AcquireLease(ctx, b); err != nil {
				t.Fatalf("%s: peer acquisition before late application: %v", test.name, err)
			}
		}
		if test.wantApply != 0 {
			response := httptest.NewRecorder()
			svc.handle(response, req, nil)
			if response.Code != test.wantApply || test.peerFirst && response.Header().Get("x-ms-error-code") != "LeaseAlreadyPresent" {
				t.Fatalf("%s: applying captured request: status %d, want %d", test.name, response.Code, test.wantApply)
			}
		}
		if !test.peerFirst {
			_, err := peer.AcquireLease(ctx, b)
			re, ok := errors.AsType[*blob.ResponseError](err)
			if test.wantApply == 0 && err != nil || test.wantApply != 0 && (classOf(err) != precondition || !ok || re.Code != "LeaseAlreadyPresent") {
				t.Fatalf("%s: peer acquisition after late application: %v", test.name, err)
			}
		}
		wantHolder := uuid.UUID(leaseB).String()
		if test.wantApply == http.StatusCreated {
			wantHolder = leaseAText
		}
		if state, ok := svc.get(leased); !ok || state.lease != wantHolder {
			t.Fatalf("%s: fixture lease %q, want %q", test.name, state.lease, wantHolder)
		}
		if err := owner.ReleaseLease(ctx, location, a.ID); classOf(err) != precondition || calls.Load() != 3 {
			t.Fatalf("%s: second release of locally lost lease: %v, %d requests", test.name, err, calls.Load())
		}
		if _, err := owner.AcquireLease(ctx, a); classOf(err) != invalid {
			t.Fatalf("%s: replay of original acquisition: %v", test.name, err)
		}
		data := []byte("after")
		_, err = owner.Put(ctx, blob.PutArgs{Location: location, LeaseID: a.ID, IfMatch: tag, Size: int64(len(data)),
			Body: newReader(data, nil), SHA256: digest(data)})
		if classOf(err) != precondition || calls.Load() != 3 {
			t.Fatalf("%s: dependent write: %v; physical requests %d, want only acquire, cleanup and peer acquire", test.name, err, calls.Load())
		}
	}
}

// TestTLSLostReply drops the connection on receipt of a conditional create or lease acquisition, before or after its
// effect. Neither client can distinguish the cuts by the missing reply. A second adapter observes the actual state.
func TestTLSLostReply(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		lease bool
		apply bool
	}{
		{name: "Error: immutable create applied without a reply", apply: true},
		{name: "Error: immutable create discarded without a reply"},
		{name: "Error: lease granted without a reply", lease: true, apply: true},
		{name: "Error: lease request discarded without a reply", lease: true},
	}
	for _, test := range tests {
		svc := newService()
		const loc = "catalog/current.pb"
		data := []byte("snapshot")
		if test.lease {
			svc.seed(leased, data)
		}
		var sends atomic.Int32
		srv, tr := serveTLS(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPut && r.Header.Get("x-ms-proposed-lease-id") != uuid.UUID(leaseB).String() {
				sends.Add(1)
				if r.URL.Path != "/"+container+"/"+leased || (test.lease && (r.Header.Get("x-ms-lease-action") != "acquire" ||
					r.Header.Get("x-ms-proposed-lease-id") != leaseAText)) || (!test.lease && r.Header.Get("If-None-Match") != "*") {
					t.Errorf("%s: unexpected physical PUT %s", test.name, r.URL.Path)
				}
				if test.apply {
					svc.ServeHTTP(httptest.NewRecorder(), r)
				}
				panic(http.ErrAbortHandler) // Close the TLS connection without writing any response.
			}
			svc.ServeHTTP(w, r)
		}))
		t.Cleanup(srv.Close)
		writer := tlsStore(t, tr)
		ctx := t.Context()
		args := blob.LeaseArgs{Location: loc, ID: leaseA, Duration: 15 * time.Second}
		if test.lease {
			timing, err := writer.AcquireLease(ctx, args)
			_, response := errors.AsType[*blob.ResponseError](err)
			if classOf(err) != ambiguous || !timing.Dispatched || response || !timing.Server.IsZero() {
				t.Fatalf("%s: acquire timing %+v, error %v", test.name, timing, err)
			}
			if _, err := writer.AcquireLease(ctx, args); classOf(err) != invalid {
				t.Fatalf("%s: reused acquisition ID: %v", test.name, err)
			}
		} else {
			result, err := writer.Put(ctx, blob.PutArgs{Location: loc, Body: newReader(data, nil), Size: int64(len(data)),
				SHA256: digest(data), IfNoneMatch: true})
			_, response := errors.AsType[*blob.ResponseError](err)
			if classOf(err) != indeterminate || !result.Timing.Dispatched || response || !result.Timing.Server.IsZero() {
				t.Fatalf("%s: put result %+v, error %v", test.name, result, err)
			}
		}
		peer := tlsStore(t, tr)
		if test.lease {
			args.ID = leaseB
			_, err := peer.AcquireLease(ctx, args)
			if test.apply && classOf(err) != precondition || !test.apply && err != nil {
				t.Fatalf("%s: rival acquisition: %v", test.name, err)
			}
		} else {
			obj, err := peer.Get(ctx, loc)
			if test.apply && err != nil || !test.apply && classOf(err) != notFound {
				t.Fatalf("%s: readback: %v", test.name, err)
			}
			if test.apply {
				got, err := io.ReadAll(obj.Body)
				if err := errors.Join(err, obj.Body.Close()); err != nil || !bytes.Equal(got, data) || obj.Ref.Digest != digest(data) {
					t.Fatalf("%s: readback %q, reference %+v, error %v", test.name, got, obj.Ref, err)
				}
			}
		}
		if n := sends.Load(); n != 1 {
			t.Fatalf("%s: server received %d original sends, want exactly one", test.name, n)
		}
	}
}
