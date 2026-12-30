package blob

import (
	"crypto/x509"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gostdlib/base/values/sizes"
	"google.golang.org/grpc/test/bufconn"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// TestTransport sends requests through the default transport, dialing an in-memory TLS server that offers HTTP/2 and
// presents a certificate for example.com.
func TestTransport(t *testing.T) {
	t.Parallel()
	var http1, http2 atomic.Int32
	lis := bufconn.Listen(sizes.MiB)
	srv := &httptest.Server{Listener: lis, EnableHTTP2: true, Config: &http.Server{
		ErrorLog: log.New(io.Discard, "", 0),
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.ProtoMajor == 1 {
				http1.Add(1)
				return
			}
			http2.Add(1)
		}),
	}}
	srv.StartTLS()
	defer srv.Close()
	trusted := x509.NewCertPool()
	trusted.AddCert(srv.Certificate())
	dial := func(ctx context.Context, _, _ string) (net.Conn, error) { return lis.DialContext(ctx) }
	refuse := func(context.Context, string, string) (net.Conn, error) { return nil, errors.New("connection refused") }
	const url = "https://example.com/warehouse/a"

	tests := []struct {
		name  string
		url   string
		roots *x509.CertPool
		dial  func(context.Context, string, string) (net.Conn, error)
		// noExchange sends a request without an exchange; twice sends the same exchange a second time.
		noExchange     bool
		twice          bool
		wantErr        bool
		wantDispatched bool
		wantServed     int32
	}{
		{name: "Success: HTTP/1.1 to a server that offers HTTP/2", url: url, roots: trusted, dial: dial, wantDispatched: true, wantServed: 1},
		{name: "Error: a certificate the transport does not trust is never dispatched", url: url, dial: dial, wantErr: true},
		{name: "Error: a refused connection is never dispatched", url: url, roots: trusted, dial: refuse, wantErr: true},
		{name: "Error: a request without an exchange is never sent", url: url, roots: trusted, dial: dial, noExchange: true, wantErr: true},
		{
			name: "Error: an exchange is never sent twice", url: url, roots: trusted, dial: dial, twice: true, wantErr: true,
			wantDispatched: true, wantServed: 1,
		},
		{name: "Error: another host", url: "https://other.example.com/warehouse/a", roots: trusted, dial: dial, wantErr: true},
		{name: "Error: plain HTTP", url: "http://example.com/warehouse/a", roots: trusted, dial: dial, wantErr: true},
		{name: "Error: user information", url: "https://user@example.com/warehouse/a", roots: trusted, dial: dial, wantErr: true},
	}
	for _, test := range tests {
		next := newDefaultTransport()
		next.TLSClientConfig.RootCAs = test.roots
		next.DialContext = test.dial
		tp := transport{next: next, host: "example.com", traced: true, now: time.Now}
		ctx, ex := attach(t.Context())
		if test.noExchange {
			ctx = t.Context()
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, test.url, nil)
		if err != nil {
			t.Fatalf("TestTransport(%s): %v", test.name, err)
		}
		before := http1.Load()

		resp, err := tp.Do(req)
		if err == nil {
			if resp.ProtoMajor != 1 {
				t.Errorf("TestTransport(%s): got protocol %s, want HTTP/1.1", test.name, resp.Proto)
			}
			resp.Body.Close()
			if test.twice {
				resp, err = tp.Do(req)
			}
		}
		if (err != nil) != test.wantErr {
			t.Errorf("TestTransport(%s): got err == %v, want error %v", test.name, err, test.wantErr)
		}
		if err == nil && test.twice {
			resp.Body.Close()
		}
		if tm := ex.timing; tm.Dispatched != test.wantDispatched || test.wantDispatched && tm.Server.IsZero() {
			t.Errorf("TestTransport(%s): got timing %+v, want Dispatched %v with a server time", test.name, tm, test.wantDispatched)
		}
		if n := http1.Load() - before; n != test.wantServed {
			t.Errorf("TestTransport(%s): the server handled %d requests, want %d", test.name, n, test.wantServed)
		}
		next.CloseIdleConnections()
	}
	if n := http2.Load(); n != 0 {
		t.Errorf("TestTransport: the server handled %d HTTP/2 requests, want none", n)
	}
}
