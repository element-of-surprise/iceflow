package blob_test

import (
	"bytes"
	"io"
	"net/http"
	"testing"
	"time"
	"uuid"

	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// TestTLSClearPair checks the target conditions of two distinct SDK requests for the same deterministic removal.
// Each caller loses its reply before the fixture evaluates either request. A read of the target can establish
// the resulting bytes and version, not which request applied. The fixture's individual delivery replies distinguish them.
// The fresh-client reuse of the first lease ID is a negative control. Lease changes here are explicit, not expiry;
// this tests neither registry contents nor a funded or authorized recovery operation.
func TestTLSClearPair(t *testing.T) {
	t.Parallel()
	const loc = "control/lifetimes.pb"
	tests := []struct {
		name        string
		first       int
		releasePeer bool
		reuseOld    bool
		restoreOld  bool // after the peer applies, reacquire the old lease before delivering the old request
		// winner is the capture the backend accepts, or -1 if neither may apply.
		winner int
	}{
		{name: "Success: peer lease excludes the old request before the peer clears", winner: 1},
		{name: "Success: peer clears first and changes the predecessor version", first: 1, winner: 1},
		{name: "Error: both leases released before either request arrives", releasePeer: true, winner: -1},
		{name: "Success: deliberate old ID reuse lets the old request produce the same removal", releasePeer: true, reuseOld: true, winner: 0},
		{name: "Error: peer clear fences the old request even after its lease ID is restored", first: 1, restoreOld: true, winner: 1},
	}
	for _, test := range tests {
		ctx := t.Context()
		base, cleared := []byte("registry with reservation"), []byte("registry without reservation")
		backend := newService()
		tag := blob.ETag(backend.seed(prefix+"/"+loc, base))
		path := "/" + container + "/" + prefix + "/" + loc
		q := [2]*queuedPut{{backend: backend, path: path}, {backend: backend, path: path}}
		ids := [2]blob.LeaseID{leaseA, leaseB}
		handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			for i, id := range ids {
				if r.Header.Get("x-ms-lease-id") == uuid.UUID(id).String() {
					q[i].ServeHTTP(w, r)
					return
				}
			}
			backend.ServeHTTP(w, r)
		})
		srv, tr := serveTLS(handler)
		t.Cleanup(srv.Close)
		t.Cleanup(tr.CloseIdleConnections)
		clients := [2]*blob.Azure{tlsStore(t, tr), tlsStore(t, tr)}
		acquire := func(c *blob.Azure, id blob.LeaseID) {
			t.Helper()
			if _, err := c.AcquireLease(ctx, blob.LeaseArgs{Location: loc, ID: id, Duration: time.Minute}); err != nil {
				t.Fatal(err)
			}
		}
		for i, c := range clients {
			acquire(c, ids[i])
			res, err := c.Put(ctx, blob.PutArgs{Location: loc, Body: newReader(cleared, nil), Size: int64(len(cleared)),
				SHA256: digest(cleared), IfMatch: tag, LeaseID: ids[i]})
			if !lostPut(res, err) || !q[i].received(cleared) {
				t.Fatalf("TestTLSClearPair(%s): request %d was not captured exactly once with its reply lost: %+v, %v", test.name, i, res, err)
			}
			if i == 0 || test.releasePeer {
				if err := c.ReleaseLease(ctx, loc, ids[i]); err != nil {
					t.Fatal(err)
				}
			}
		}
		if test.reuseOld {
			clients[0] = tlsStore(t, tr)
			acquire(clients[0], ids[0])
		}
		reader := tlsStore(t, tr)
		check := func(want []byte, version blob.ETag) {
			t.Helper()
			obj, err := reader.Get(ctx, loc)
			if err != nil {
				t.Fatal(err)
			}
			body, readErr := io.ReadAll(obj.Body)
			if err := errors.Join(readErr, obj.Body.Close()); err != nil || obj.ETag != version || !bytes.Equal(body, want) || obj.Ref.Digest != digest(want) {
				t.Fatalf("TestTLSClearPair(%s): target %q at %s, want %q at %s: %v", test.name, body, obj.ETag, want, version, err)
			}
		}
		want, version := base, tag
		holder := 1
		if test.releasePeer {
			holder = -1
		}
		if test.reuseOld {
			holder = 0
		}
		check(want, version)
		for _, i := range [...]int{test.first, 1 - test.first} {
			reply := q[i].apply(t, 1, cleared, tag, ids[i])
			if i == test.winner {
				next := blob.ETag(reply.Header().Get("ETag"))
				if reply.Code != http.StatusCreated || !next.Valid() || next == tag {
					t.Fatalf("TestTLSClearPair(%s): winner %d: status %d, ETag %s", test.name, i, reply.Code, next)
				}
				want, version = cleared, next
			} else {
				var code string
				switch {
				case holder == i:
					code = "ConditionNotMet"
				case version == tag && holder < 0:
					code = "LeaseNotPresentWithBlobOperation"
				case version == tag:
					code = "LeaseIdMismatchWithBlobOperation"
				}
				if got := reply.Header().Get("x-ms-error-code"); reply.Code != http.StatusPreconditionFailed || code != "" && got != code {
					t.Fatalf("TestTLSClearPair(%s): request %d: status %d, code %q, want conditional refusal %q", test.name, i, reply.Code, got, code)
				}
			}
			check(want, version)
			if i == 1 && test.restoreOld {
				if err := clients[1].ReleaseLease(ctx, loc, ids[1]); err != nil {
					t.Fatal(err)
				}
				clients[0] = tlsStore(t, tr)
				acquire(clients[0], ids[0])
				holder = 0
			}
		}
		if holder >= 0 {
			if err := clients[holder].ReleaseLease(ctx, loc, ids[holder]); err != nil {
				t.Fatal(err)
			}
		}
	}
}
