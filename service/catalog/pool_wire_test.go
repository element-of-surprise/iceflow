//go:build iceflow_azure_probe

package catalog

import (
	"crypto/tls"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// probeSink records calls without network I/O and acknowledges each write with a known version.
type probeSink struct {
	calls  int
	status int
	body   io.ReadCloser
}

// RoundTrip closes the supplied body and returns the fixture response, defaulting to an empty 201.
func (s *probeSink) RoundTrip(r *http.Request) (*http.Response, error) {
	s.calls++
	if r.Body != nil {
		if err := r.Body.Close(); err != nil {
			return nil, err
		}
	}
	status, body := s.status, s.body
	if status == 0 {
		status = http.StatusCreated
	}
	if body == nil {
		body = http.NoBody
	}
	return &http.Response{StatusCode: status, Header: http.Header{"Etag": {`"ack"`}}, Body: body}, nil
}

// TestPoolProbeWire checks that only permitted requests reach the inner transport, independent of Azure.
func TestPoolProbeWire(t *testing.T) {
	t.Parallel()
	const host = "factory.blob.core.windows.net"
	const base = "https://" + host
	const root = "/container/new/dispatch/pool"
	const cell = root + ".cells/id.pb"
	const list = "/container?comp=list&restype=container&include=metadata&prefix=new/"
	tests := []struct {
		name, method, url string
		step              int
		h                 http.Header
		size              int64
		host              string
		wantErr           bool
	}{
		{"Success: root create", "PUT", base + root, 0, http.Header{"if-none-match": {"*"}}, 1, "", false},
		{"Success: SDK object path", "PUT", base + "/container/new%2Fdispatch%2Fpool", 0, http.Header{"If-None-Match": {"*"}}, 1, "", false},
		{"Error: encoded container separator", "PUT", base + "/container%2Fnew%2Fdispatch%2Fpool", 0, http.Header{"If-None-Match": {"*"}}, 1, "", true},
		{"Success: root replace", "PUT", base + root, 1, http.Header{"If-Match": {`"prior"`}}, 1024, "", false},
		{"Success: cell create", "PUT", base + cell, 2, http.Header{"If-None-Match": {"*"}}, 1, "", false},
		{"Success: inventory", "GET", base + list + "control/", 1, nil, 0, "", false},
		{"Error: inventory before seed", "GET", base + list + "control/", 0, nil, 0, "", true},
		{"Error: inventory after funding", "GET", base + list + "control/", 2, nil, 0, "", true},
		{"Success: read cell", "GET", base + cell, 3, nil, 0, "", false},
		{"Error: alternate host", "GET", "https://elsewhere.invalid" + root, 1, nil, 0, "", true},
		{"Error: explicit port", "GET", base + ":443" + root, 1, nil, 0, "", true},
		{"Error: userinfo", "GET", "https://operator@" + host + root, 1, nil, 0, "", true},
		{"Error: insecure", "GET", "http://" + host + root, 1, nil, 0, "", true},
		{"Error: virtual host", "GET", base + root, 1, nil, 0, "elsewhere.invalid", true},
		{"Error: read before create", "GET", base + root, 0, nil, 0, "", true},
		{"Error: head", "HEAD", base + root, 1, nil, 0, "", true},
		{"Error: removal", "DELETE", base + cell, 2, nil, 0, "", true},
		{"Error: other operation", "POST", base + root, 1, nil, 0, "", true},
		{"Error: lease query", "PUT", base + root + "?comp=lease", 0, http.Header{"If-None-Match": {"*"}}, 1, "", true},
		{"Error: replay", "PUT", base + root, 1, http.Header{"If-None-Match": {"*"}}, 1, "", true},
		{"Error: unfunded cell", "PUT", base + cell, 1, http.Header{"If-None-Match": {"*"}}, 1, "", true},
		{"Error: unconditional", "PUT", base + root, 1, nil, 1, "", true},
		{"Error: wrong predecessor", "PUT", base + root, 1, http.Header{"If-Match": {`"another"`}}, 1, "", true},
		{"Error: doubled header", "PUT", base + root, 1, http.Header{"If-Match": {`"prior"`}, "if-match": {`"prior"`}}, 1, "", true},
		{"Error: doubled values", "PUT", base + root, 0, http.Header{"If-None-Match": {"*", "*"}}, 1, "", true},
		{"Error: both conditions", "PUT", base + root, 1, http.Header{"If-Match": {`"prior"`}, "If-None-Match": {"*"}}, 1, "", true},
		{"Error: lease header", "PUT", base + root, 0, http.Header{"If-None-Match": {"*"}, "x-ms-lease-id": {"other"}}, 1, "", true},
		{"Error: wrong type", "PUT", base + root, 0, http.Header{"If-None-Match": {"*"}, "x-ms-blob-type": {"AppendBlob"}}, 1, "", true},
		{"Error: empty", "PUT", base + root, 0, http.Header{"If-None-Match": {"*"}}, 0, "", true},
		{"Error: unbounded", "PUT", base + root, 0, http.Header{"If-None-Match": {"*"}}, -1, "", true},
		{"Error: too large", "PUT", base + root, 0, http.Header{"If-None-Match": {"*"}}, 1025, "", true},
		{"Error: parent list", "GET", base + list, 1, nil, 0, "", true},
		{"Error: second list prefix", "GET", base + list + "catalog/&prefix=other/", 1, nil, 0, "", true},
		{"Error: fourth write", "PUT", base + cell, 3, http.Header{"If-None-Match": {"*"}}, 1, "", true},
	}

	for _, test := range tests {
		sink := &probeSink{}
		w := &poolProbeWire{scope: Scope{Account: "factory", Container: "container", Prefix: "new"}, root: root, cell: cell, writes: test.step, prior: `"prior"`, next: sink}
		r, err := http.NewRequestWithContext(t.Context(), test.method, test.url, strings.NewReader("a"))
		if err != nil {
			t.Fatal(err)
		}
		r.ContentLength = test.size
		if test.host != "" {
			r.Host = test.host
		}
		r.Header["x-ms-blob-type"] = []string{"BlockBlob"}
		for k, v := range test.h {
			r.Header[k] = v
		}
		resp, err := w.RoundTrip(r)
		if (err != nil) != test.wantErr || (sink.calls == 0) != test.wantErr || (w.refused == 1) != test.wantErr {
			t.Errorf("%s: calls %d, refusals %d: %v", test.name, sink.calls, w.refused, err)
		}
		if resp != nil {
			resp.Body.Close()
		}
		if !test.wantErr && test.method == "PUT" && (w.writes != test.step+1 || w.acks[test.step] != `"ack"`) {
			t.Errorf("%s: writes %d, acknowledgments %v", test.name, w.writes, w.acks)
		}
	}
}

// probeReplyBody counts response closes and optionally refuses the cleanup.
type probeReplyBody struct {
	io.Reader
	closes int
	fault  error
}

// Close records every call, including calls after a reported failure.
func (b *probeReplyBody) Close() error { b.closes++; return b.fault }

// TestPoolProbeWithhold verifies response ownership at the injected reply cut independent of live Azure.
func TestPoolProbeWithhold(t *testing.T) {
	t.Parallel()
	fault := errors.New("response cleanup failed")
	tests := []struct {
		name              string
		status, closes    int
		fault             error
		wantErr, withheld bool
		ack               blob.ETag
	}{
		{"Error: acknowledged replacement hidden after close", 201, 1, nil, true, true, `"ack"`},
		{"Success: actual precondition rejection delivered", 412, 0, nil, false, false, ""},
		{"Error: failed cleanup is not a simulated loss", 201, 1, fault, true, false, `"ack"`},
	}
	for _, test := range tests {
		body := &probeReplyBody{Reader: strings.NewReader(""), fault: test.fault}
		sink := &probeSink{status: test.status, body: body}
		w := &poolProbeWire{scope: Scope{Account: "factory", Container: "container", Prefix: "new"}, root: "/container/new/dispatch/pool", writes: 1, prior: `"prior"`, withhold: 2, next: sink}
		r, err := http.NewRequestWithContext(t.Context(), "PUT", "https://factory.blob.core.windows.net"+w.root, strings.NewReader("a"))
		if err != nil {
			t.Fatal(err)
		}
		r.Header.Set("If-Match", string(w.prior))
		r.Header.Set("x-ms-blob-type", "BlockBlob")
		resp, err := w.RoundTrip(r)
		if (err != nil) != test.wantErr || (resp == nil) != test.wantErr || test.fault != nil && !errors.Is(err, test.fault) ||
			w.withheld != test.withheld || w.acks[1] != test.ack || w.writes != 2 || w.refused != 0 || sink.calls != 1 || body.closes != test.closes {
			t.Errorf("%s: withheld %t ack %s closes %d calls %d: %v", test.name, w.withheld, w.acks[1], body.closes, sink.calls, err)
		}
		if resp != nil {
			if resp.Body != body || resp.StatusCode != test.status {
				t.Errorf("%s: substituted response", test.name)
			}
			resp.Body.Close()
		}
	}
}

// TestPoolProbeRefusedPut distinguishes a local filter refusal from a storage-confirmed conflict.
func TestPoolProbeRefusedPut(t *testing.T) {
	t.Parallel()
	const endpoint = "https://factory.blob.core.windows.net"
	ctx := t.Context()
	sink := &probeSink{}
	wire := &poolProbeWire{scope: Scope{Account: "factory", Container: "container", Prefix: "new"}, next: sink}
	client, err := blob.New(ctx, blob.NewArgs{AccountURL: endpoint, Container: "container", Prefix: "new", CredentialMode: blob.CredentialDefaultChain, UploadTimeout: time.Minute, LeaseAcquisitions: 1},
		blob.WithCredentials(poolProbeToken{blob.Token{Value: "fixture", ExpiresAt: time.Now().Add(time.Hour)}}), blob.WithTransport(wire))
	if err != nil {
		t.Fatal(err)
	}
	err = writeProviderRecord(ctx, client, "dispatch/pool", "", &dispatch.ScopeCells{FormatVersion: 1})
	if errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INDETERMINATE_COMMIT || sink.calls != 0 || wire.refused != 1 {
		t.Fatalf("refused PUT: calls %d refusals %d: %v", sink.calls, wire.refused, err)
	}

}

// TestPoolProbeTransport checks that the operator's requests cannot inherit proxy or protocol negotiation defaults.
func TestPoolProbeTransport(t *testing.T) {
	t.Parallel()
	tr := poolProbeTransport()
	defer tr.CloseIdleConnections()
	if tr.Proxy != nil || !tr.DisableCompression || tr.Protocols == nil || !tr.Protocols.HTTP1() ||
		tr.Protocols.HTTP2() || tr.Protocols.UnencryptedHTTP2() || tr.TLSClientConfig.MinVersion < tls.VersionTLS12 {
		t.Fatal("probe transport must use direct HTTP/1.1 over TLS without decompression")
	}
}
