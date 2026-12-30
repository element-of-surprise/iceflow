package blob_test

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"flag"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"
	"uuid"

	"github.com/gostdlib/base/concurrency/sync"

	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// queuedPut captures the first Put Blob of a particular target at the HTTP server, including its body. It drops
// the connection before applying the request; later requests go through normally. apply consumes the capture.
type queuedPut struct {
	backend  *service
	path     string
	mu       sync.Mutex
	puts     int
	request  *http.Request
	body     []byte
	err      error
	captured chan struct{}
	release  chan struct{}
}

// ServeHTTP detaches the received headers and bytes before the connection is aborted. In the abrupt-exit cases
// it holds the reply until the parent joins the killed sender. It never recreates a send.
func (q *queuedPut) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodPut && r.URL.Path == q.path && r.URL.RawQuery == "" {
		q.mu.Lock()
		q.puts++
		if q.puts == 1 {
			q.request = r.Clone(context.WithoutCancel(r.Context()))
			q.request.Body = nil
			q.body, q.err = io.ReadAll(r.Body)
			q.mu.Unlock()
			if q.captured != nil {
				close(q.captured)
				<-q.release
			}
			panic(http.ErrAbortHandler)
		}
		q.mu.Unlock()
	}
	q.backend.ServeHTTP(w, r)
}

// received reports whether the server captured exactly one target PUT and all of its expected bytes.
func (q *queuedPut) received(data []byte) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.puts == 1 && q.request != nil && q.err == nil && bytes.Equal(q.body, data)
}

// apply checks the target PUT count, bytes and conditions, consumes the captured request and returns its
// backend response. An empty tag requires If-None-Match: *; nilLease requires no lease header.
func (q *queuedPut) apply(t *testing.T, wantPuts int, data []byte, tag blob.ETag, lease blob.LeaseID) *httptest.ResponseRecorder {
	t.Helper()
	q.mu.Lock()
	defer q.mu.Unlock()
	none, id := "", ""
	if tag == "" {
		none = "*"
	}
	if lease != nilLease {
		id = uuid.UUID(lease).String()
	}
	if q.err != nil || q.request == nil || q.puts != wantPuts || !bytes.Equal(q.body, data) ||
		q.request.Header.Get("If-None-Match") != none || q.request.Header.Get("If-Match") != string(tag) || q.request.Header.Get("x-ms-lease-id") != id {
		t.Fatalf("invalid queued Put Blob: %d target PUTs, %v", q.puts, q.err)
	}
	rec := httptest.NewRecorder()
	q.backend.handle(rec, q.request, q.body)
	q.request, q.body = nil, nil
	return rec
}

// TestTLSLateCreate checks that a peer leasing and replacing a provider root cannot revoke a create already sent
// to another blob. The control rows change the actual target first, so the identical queued condition must fail.
// The process cases join the original loopback TLS sender's exit before the peer takes over the fixture root.
// The killed-sender cases hold the reply until that process has been forcibly terminated and joined.
func TestTLSLateCreate(t *testing.T) {
	if args := flag.Args(); len(args) != 0 {
		if len(args) != 2 || args[0] != lateSenderMarker {
			t.Fatal("unexpected late sender arguments")
		}
		runLateSender(t, args[1])
		return
	}
	t.Parallel()
	type lateCase struct {
		name    string
		occupy  bool
		status  int
		process bool
		kill    bool
	}
	tests := []lateCase{
		{name: "Success: earlier create lands after root takeover and absent readback", status: http.StatusCreated},
		{name: "Error: target's own create condition prevents overwriting a peer", occupy: true, status: http.StatusConflict},
		{name: "Success: already exited sender's original create lands after takeover", process: true, status: http.StatusCreated},
		{name: "Error: a peer wins the target before the exited sender's create lands", process: true, occupy: true, status: http.StatusConflict},
	}
	if runtime.GOOS == "linux" || runtime.GOOS == "darwin" {
		tests = append(tests, lateCase{name: "Success: sender killed with reply held before takeover", kill: true, status: http.StatusCreated},
			lateCase{name: "Error: peer occupies target before killed sender's create lands", kill: true, occupy: true, status: http.StatusConflict})
	}
	for _, test := range tests {
		ctx := t.Context()
		const root = "dispatch/pool"
		loc := "transactions/" + strings.Repeat("a", 64) + "/identity.pb"
		q := &queuedPut{backend: newService(), path: "/" + container + "/" + prefix + "/" + loc}
		if test.kill {
			q.captured, q.release = make(chan struct{}), make(chan struct{})
		}
		tag := blob.ETag(q.backend.seed(prefix+"/"+root, []byte("old root")))
		var srv *httptest.Server
		var tr *http.Transport
		if test.process || test.kill {
			srv = httptest.NewTLSServer(q)
			tr = lateTransport(t, srv.Listener.Addr().String(), srv.Certificate().Raw)
		} else {
			srv, tr = serveTLS(q)
		}
		t.Cleanup(srv.Close)
		t.Cleanup(tr.CloseIdleConnections)
		put := func(s *blob.Azure, loc string, data []byte, tag blob.ETag, lease blob.LeaseID) (blob.WriteResult, error) {
			return s.Put(ctx, blob.PutArgs{Location: loc, Body: newReader(data, nil), Size: int64(len(data)), SHA256: digest(data),
				IfNoneMatch: tag == "", IfMatch: tag, LeaseID: lease})
		}
		old := []byte("original identity")
		if test.process || test.kill {
			waitLateSender(t, srv, q)
		} else {
			result, err := put(tlsStore(t, tr), loc, old, "", nilLease)
			if !lostPut(result, err) {
				t.Fatalf("%s: old create %+v, %v", test.name, result, err)
			}
		}

		if !q.received(old) {
			t.Fatalf("%s: original create not captured before takeover", test.name)
		}
		peer := tlsStore(t, tr)
		absent := func() {
			t.Helper()
			if obj, err := peer.Get(ctx, loc); err == nil {
				t.Fatalf("%s: expected absent identity, got %+v, close %v", test.name, obj.Ref, obj.Body.Close())
			} else if !blob.MissingObject(err) {
				t.Fatalf("%s: missing readback: %v", test.name, err)
			}
		}
		absent()
		if _, err := peer.AcquireLease(ctx, blob.LeaseArgs{Location: root, ID: leaseB, Duration: 15 * time.Second}); err != nil {
			t.Fatal(err)
		}
		next, err := put(peer, root, []byte("new root"), tag, leaseB)
		if err != nil || !next.ETag.Valid() || next.ETag == tag {
			t.Fatalf("%s: root replacement %+v, %v", test.name, next, err)
		}
		absent()
		want, puts := old, 1
		if test.occupy {
			want, puts = []byte("peer identity"), 2
			if _, err := put(peer, loc, want, "", nilLease); err != nil {
				t.Fatal(err)
			}
		}
		// Verify the takeover in the fixture, independently of the successful SDK replies, at delivery.
		held, ok := q.backend.get(prefix + "/" + root)
		if !ok || held.lease != uuid.UUID(leaseB).String() || held.etag == string(tag) || string(held.data) != "new root" {
			t.Fatalf("%s: the peer did not hold the replaced root when the original request arrived for application", test.name)
		}
		if status := q.apply(t, puts, old, "", nilLease).Code; status != test.status {
			t.Fatalf("%s: delayed request status %d, want %d", test.name, status, test.status)
		}
		obj, err := peer.Get(ctx, loc)
		if err != nil {
			t.Fatal(err)
		}
		got, err := io.ReadAll(obj.Body)
		if err := errors.Join(err, obj.Body.Close()); err != nil || !bytes.Equal(got, want) || obj.Ref.Digest != digest(want) {
			t.Fatalf("%s: final identity %q, %v", test.name, got, err)
		}
		if err := peer.ReleaseLease(ctx, root, leaseB); err != nil {
			t.Fatal(err)
		}
	}
}

// TestTLSLateReplacement captures an actual lease- and ETag-conditioned SDK replacement. Its original lease permits
// delivery only at the original version; a same-bytes rewrite changes the ETag. With the version unchanged, a peer
// lease rejects the old request both before and after the peer releases. A negative control deliberately reuses
// the original ID from a fresh client: even though the original client retired the ID, the fixture accepts the
// queued request again. These backend delivery results are not returned to the original caller. The fixture models
// neither automatic expiry nor takeover by an untrusted process: each holder explicitly releases before the next.
func TestTLSLateReplacement(t *testing.T) {
	t.Parallel()
	const loc = "catalog/current.pb"
	tests := []struct {
		name        string
		changeLease bool
		releasePeer bool
		reuseOld    bool
		rewrite     bool
		status      int
		code        string
	}{
		{name: "Success: unchanged target lease admits the held replacement", status: http.StatusCreated},
		{name: "Error: successor target lease rejects the original replacement", changeLease: true, status: http.StatusPreconditionFailed, code: "LeaseIdMismatchWithBlobOperation"},
		{name: "Error: released successor lease does not restore the old lease", changeLease: true, releasePeer: true, status: http.StatusPreconditionFailed, code: "LeaseNotPresentWithBlobOperation"},
		{name: "Success: deliberate old ID reuse by a fresh client admits the queued request", changeLease: true, releasePeer: true, reuseOld: true, status: http.StatusCreated},
		{name: "Error: same bytes at a new ETag reject the old request even under its original lease", rewrite: true, status: http.StatusPreconditionFailed, code: "ConditionNotMet"},
	}
	for _, test := range tests {
		ctx := t.Context()
		base, next := []byte("existing pointer"), []byte("proposed pointer")
		q := &queuedPut{backend: newService(), path: "/" + container + "/" + prefix + "/" + loc}
		tag := blob.ETag(q.backend.seed(prefix+"/"+loc, base))
		srv, tr := serveTLS(q)
		t.Cleanup(srv.Close)
		t.Cleanup(tr.CloseIdleConnections)
		writer, peer := tlsStore(t, tr), tlsStore(t, tr)
		acquire := func(s *blob.Azure, id blob.LeaseID) {
			t.Helper()
			if _, err := s.AcquireLease(ctx, blob.LeaseArgs{Location: loc, ID: id, Duration: time.Minute}); err != nil {
				t.Fatal(err)
			}
		}
		acquire(writer, leaseA)
		res, err := writer.Put(ctx, blob.PutArgs{Location: loc, Body: newReader(next, nil), Size: int64(len(next)), SHA256: digest(next), IfMatch: tag, LeaseID: leaseA})
		if !lostPut(res, err) || !q.received(next) {
			t.Fatalf("%s: replacement not ambiguous: %+v, %v", test.name, res, err)
		}
		holder, id := writer, leaseA
		current, puts := tag, 1
		if test.rewrite {
			replaced, err := writer.Put(ctx, blob.PutArgs{Location: loc, Body: newReader(base, nil), Size: int64(len(base)), SHA256: digest(base), IfMatch: tag, LeaseID: leaseA})
			if err != nil || !replaced.ETag.Valid() || replaced.ETag == tag {
				t.Fatalf("%s: same-bytes rewrite returned %+v, %v", test.name, replaced, err)
			}
			current, puts = replaced.ETag, 2
		}
		if test.changeLease {
			if err := writer.ReleaseLease(ctx, loc, leaseA); err != nil {
				t.Fatal(err)
			}
			acquire(peer, leaseB)
			holder, id = peer, leaseB
		}
		lease := uuid.UUID(id).String()
		if test.releasePeer {
			if err := peer.ReleaseLease(ctx, loc, leaseB); err != nil {
				t.Fatal(err)
			}
			lease = ""
		}
		if test.reuseOld {
			// A fresh client has no history of leaseA. This deliberately violates the deployment's non-reuse rule.
			holder, id = tlsStore(t, tr), leaseA
			acquire(holder, id)
			lease = uuid.UUID(id).String()
		}
		held, ok := q.backend.get(prefix + "/" + loc)
		if !ok || held.etag != string(current) || !bytes.Equal(held.data, base) || held.lease != lease {
			t.Fatalf("%s: wrong pre-delivery target state", test.name)
		}
		reply := q.apply(t, puts, next, tag, leaseA)
		if reply.Code != test.status || reply.Header().Get("x-ms-error-code") != test.code {
			t.Fatalf("%s: late HTTP %d, code %q", test.name, reply.Code, reply.Header().Get("x-ms-error-code"))
		}
		obj, err := peer.Get(ctx, loc)
		if err != nil {
			t.Fatal(err)
		}
		data, readErr := io.ReadAll(obj.Body)
		want := next
		if test.status != http.StatusCreated {
			want = base
		}
		if err := errors.Join(readErr, obj.Body.Close()); err != nil || !bytes.Equal(data, want) || obj.Ref.Digest != digest(want) || !obj.ETag.Valid() || (obj.ETag == current) != (test.status != http.StatusCreated) {
			t.Fatalf("%s: target version %q, bytes %q, err %v", test.name, obj.ETag, data, err)
		}
		if lease != "" {
			if err := holder.ReleaseLease(ctx, loc, id); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// lateTransport connects exclusively to the fixture's numeric loopback listener, using the supplied test certificate.
func lateTransport(t *testing.T, address string, der []byte) *http.Transport {
	t.Helper()
	addr, err := netip.ParseAddrPort(address)
	if err != nil || !addr.Addr().IsLoopback() || addr.Port() == 0 {
		t.Fatalf("invalid loopback test endpoint %q", address)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(cert)
	return &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12},
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "tcp", addr.String())
		}}
}

// lateSenderMarker distinguishes the one-shot SDK sender from its parent test.
const lateSenderMarker = "iceflow-late-create-child"

// waitLateSender joins a separate test process after its original create reply was lost, or kills and joins it
// after the server received the request but before it can return a reply. Any takeover starts only after the join.
// Only the fixture address and public test certificate cross into it; its adapter uses the fake token source.
func waitLateSender(t *testing.T, srv *httptest.Server, q *queuedPut) {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, exe, "-test.run=^TestTLSLateCreate$", "-test.count=1", "-test.timeout=45s",
		lateSenderMarker, srv.Listener.Addr().String())
	cmd.Env = []string{}
	cmd.Stdin = bytes.NewReader(srv.Certificate().Raw)
	if q.captured != nil {
		defer close(q.release)
		var diag bytes.Buffer
		cmd.Stdout, cmd.Stderr = &diag, &diag
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		joined := context.WithoutCancel(ctx)
		g := context.Pool(joined).Group()
		done := make(chan error, 1)
		g.Go(joined, func(context.Context) error { done <- cmd.Wait(); return nil })
		defer func() {
			if err := g.Wait(joined); err != nil {
				t.Errorf("join sender waiter: %v", err)
			}
		}()
		select {
		case <-q.captured:
		case err := <-done:
			t.Fatalf("sender exited before capture: %v: %s", err, diag.Bytes())
		case <-ctx.Done():
			t.Fatalf("child request not captured: %v; child exit: %v: %s", ctx.Err(), <-done, diag.Bytes())
		}
		killErr := cmd.Process.Kill()
		waitErr := <-done
		var exited *exec.ExitError
		if killErr != nil || !errors.As(waitErr, &exited) || ctx.Err() != nil {
			t.Fatalf("child not killed and joined after capture: kill %v, wait %v, context %v", killErr, waitErr, ctx.Err())
		}
		if status, ok := exited.Sys().(interface {
			Signaled() bool
			Signal() syscall.Signal
		}); !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
			t.Fatalf("expected SIGKILL after capture, got %v", exited.ProcessState)
		}
		return
	}
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("sender failed before takeover: %v: %s", err, out)
	}
}

// lostPut distinguishes a dispatched write with no service response from a service failure. Only the former
// tests the catalog's inability to infer the write's outcome from losing the reply.
func lostPut(r blob.WriteResult, err error) bool {
	_, response := errors.AsType[*blob.ResponseError](err)
	return classOf(err) == indeterminate && r.Timing.Dispatched && r.Timing.Server.IsZero() && r.ETag == "" && !response
}

// runLateSender sends one conditional PUT from a fresh process and requires a dispatched indeterminate result.
func runLateSender(t *testing.T, address string) {
	t.Helper()
	const limit = 8192
	der, err := io.ReadAll(io.LimitReader(os.Stdin, limit+1))
	if err != nil || len(der) > limit {
		t.Fatalf("cannot read bounded test certificate: %v", err)
	}
	tr := lateTransport(t, address, der)
	defer tr.CloseIdleConnections()
	old := []byte("original identity")
	loc := "transactions/" + strings.Repeat("a", 64) + "/identity.pb"
	result, err := tlsStore(t, tr).Put(t.Context(), blob.PutArgs{Location: loc, Body: newReader(old, nil), Size: int64(len(old)), SHA256: digest(old), IfNoneMatch: true})
	if !lostPut(result, err) {
		t.Fatalf("lost create: %+v, %v", result, err)
	}
}
