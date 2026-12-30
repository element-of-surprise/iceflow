package entra

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"io"
	"log"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/golang-jwt/jwt/v5"
	"github.com/gostdlib/base/concurrency/sync"
	baselog "github.com/gostdlib/base/telemetry/log"
	"github.com/gostdlib/base/values/chans"
	"github.com/gostdlib/base/values/immutable"
	"github.com/gostdlib/base/values/sizes"
	"google.golang.org/grpc/test/bufconn"
)

const (
	tenant    = "72f988bf-86f1-41af-91ab-2d7cd011db47"
	tenant2   = "9b2c1d3e-4f5a-4b6c-8d7e-0f1a2b3c4d5e"
	object    = "0f1e2d3c-4b5a-4968-8776-a5b4c3d2e1f0"
	audience  = "api://iceflow"
	audience2 = "6d1c2b3a-1f0e-4d9c-8b7a-695847362514"
	// attacker is a host no configuration names; the server counts every request it receives.
	attacker = "attacker.example.com"
)

var (
	issuerV2    = "https://login.example.com/" + tenant + "/v2.0"
	discoveryV2 = issuerV2 + "/.well-known/openid-configuration"
	keysV2      = "https://login.example.com/" + tenant + "/discovery/v2.0/keys"
	// The v1 layout: tokens name the sts host, while its metadata and keys are served by the login host.
	issuerV1    = "https://sts.example.com/" + tenant + "/"
	discoveryV1 = "https://login.example.com/" + tenant + "/.well-known/openid-configuration"
	keysV1      = "https://login.example.com/" + tenant + "/discovery/keys"

	v2 = Issuer{TenantID: tenant, URL: issuerV2, Audience: audience}
	v1 = Issuer{TenantID: tenant, URL: issuerV1, Audience: audience, DiscoveryURL: discoveryV1}

	epoch = time.Date(2026, 10, 26, 12, 0, 0, 0, time.UTC)

	keyA, keyB, keyC = newKey(), newKey(), newKey()
)

func newKey() *rsa.PrivateKey {
	k, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		panic(err)
	}
	return k
}

// kind returns the error kind and permanence a client sees for a provider error. Router.Authenticate returns a
// classified provider error unchanged, as the transport's Server.authenticate does to the unary and stream
// interceptors, which send it through errors.ToStatus: its codeFor chooses the gRPC code from the kind, and the
// client's errors.FromStatus restores a permanent detail as an error wrapping ErrPermanent.
func kind(err error) (pb.ErrorKind, bool) {
	d := errors.Details(err)
	return d.GetKind(), d.GetPermanent()
}

// response is what the server returns for one URL. abort drops the connection before any response.
type response struct {
	status   int
	body     string
	location string
	abort    bool
}

// server is an in-memory HTTPS server for discovery and key documents. Its certificate is valid for example.com and
// its subdomains, and its transport dials it whatever the address, so a request reaches it for any such host. The
// transport counts every request it is asked to send, whatever its scheme and whether or not it reaches the server, and
// every one that carries a Cookie header. A URL the server has no response for is 404.
type server struct {
	transport http.RoundTripper

	mu        sync.Mutex
	responses map[string]response
	hits      map[request]int
	cookies   int
	holds     map[string]chan struct{}
	arrived   chan string
}

func newServer(t *testing.T) *server {
	t.Helper()
	s := &server{responses: map[string]response{}, hits: map[request]int{}, holds: map[string]chan struct{}{}, arrived: make(chan string, 64)}
	lis := bufconn.Listen(sizes.MiB)
	srv := &httptest.Server{Listener: lis, Config: &http.Server{Handler: s, ErrorLog: log.New(io.Discard, "", 0)}}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	tr := srv.Client().Transport.(*http.Transport)
	tr.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) { return lis.DialContext(ctx) }
	tr.DisableKeepAlives = true
	s.transport = recorder{s: s, next: tr}
	return s
}

// request identifies a sent request by its scheme, authority and path, compared exactly.
type request struct{ scheme, authority, path string }

func requestTo(u *url.URL) request { return request{scheme: u.Scheme, authority: u.Host, path: u.Path} }

// failingCloseTransport substitutes a failing close for one successfully opened fixture response.
type failingCloseTransport struct {
	http.RoundTripper
	url string
}

// RoundTrip retains the original response bytes and changes only the selected body's close outcome.
func (f failingCloseTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := f.RoundTripper.RoundTrip(req)
	if err == nil && req.URL.String() == f.url {
		resp.Body = failingCloseBody{resp.Body}
	}
	return resp, err
}

// failingCloseBody releases the real transport body but reports a cleanup failure.
type failingCloseBody struct{ io.ReadCloser }

// Close returns a synthetic refusal after closing the fixture reader.
func (f failingCloseBody) Close() error { return errors.Join(f.ReadCloser.Close(), io.ErrClosedPipe) }

// sizedDocument serves a single observable response with an independently declared length.
type sizedDocument struct {
	*strings.Reader
	length  int64
	closes  int
	read    func([]byte) (int, error)
	onClose func()
}

// Read calls the scheduled read when present, otherwise reads the fixture's document bytes.
func (d *sizedDocument) Read(p []byte) (int, error) {
	if d.read != nil {
		return d.read(p)
	}
	return d.Reader.Read(p)
}

// RoundTrip supplies the fixture body without any network I/O.
func (d *sizedDocument) RoundTrip(*http.Request) (*http.Response, error) {
	return &http.Response{StatusCode: http.StatusOK, ContentLength: d.length, Body: d}, nil
}

// Close records the release of the document and runs its optional cleanup hook.
func (d *sizedDocument) Close() error {
	d.closes++
	if d.onClose != nil {
		d.onClose()
	}
	return nil
}

// TestDiscoveryCloseCancellation checks that a stopped refresh never dispatches the next HTTP request,
// including when the transport cancels the context while closing a valid discovery document.
func TestDiscoveryCloseCancellation(t *testing.T) {
	t.Parallel()
	body, err := json.Marshal(discoveryDocument{Issuer: issuerV2, KeysURI: keysV2})
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name   string
		closes int
	}{
		{"Error: canceled before discovery", 0},
		{"Error: canceled while closing discovery", 1},
	} {
		ctx, cancel := context.WithCancel(t.Context())
		if test.closes == 0 {
			cancel()
		}
		doc := &sizedDocument{Reader: strings.NewReader(string(body)), length: int64(len(body)), onClose: cancel}
		p := &Provider{client: &http.Client{Transport: doc}}
		keys, err := p.download(ctx, &trust{issuer: issuerV2, discovery: discoveryV2})
		cancel()
		if !errors.Is(err, context.Canceled) || keys.Len() != 0 || doc.closes != test.closes {
			t.Errorf("%s: download returned %d keys and error %v after closing %d responses", test.name, keys.Len(), err, doc.closes)
		}
	}
}

// TestDocumentBudget checks declared and streamed length limits, including a complete JSON value with invalid framing.
func TestDocumentBudget(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name, body       string
		length           int64
		limit, remaining int
		wantErr          bool
	}{
		{"Success: exact length at the limit", "true", 4, 4, 0, false},
		{"Success: unknown length at the limit", "true", -1, 4, 0, false},
		{"Error: complete JSON outside its declared frame", "true", 3, 4, 0, true},
		{"Error: complete JSON ends before its declared length", "true", 5, 5, 0, true},
		{"Error: zero length does not admit a payload", "true", 0, 4, 3, true},
		{"Error: invalid negative declaration is not unknown", "true", -2, 4, 4, true},
		{"Error: excessive declaration leaves the body unread", "true", 5, 4, 4, true},
		{"Error: unknown length stops after one excess byte", "true  ", -1, 4, 1, true},
		{"Error: small declaration does not relax the body bound", "true  ", 4, 4, 1, true},
	} {
		d := &sizedDocument{Reader: strings.NewReader(test.body), length: test.length}
		p := &Provider{client: &http.Client{Transport: d}}
		var got bool
		err := p.get(t.Context(), discoveryV2, test.limit, &got)
		if (err != nil) != test.wantErr || got == test.wantErr || d.Len() != test.remaining || d.closes != 1 {
			t.Fatalf("%s: decoded %t, %d unread, closed %d times, error %v", test.name, got, d.Len(), d.closes, err)
		}
	}
}

// TestRefreshHandoff checks that a fetch whose own context ends after decoding cannot advance the key cache's age.
func TestRefreshHandoff(t *testing.T) {
	t.Parallel()
	s, clock := newServer(t), newClock()
	p := newProvider(t, s, clock, v2)
	trusted, _ := p.trusts.Get(trustKey{issuer: issuerV2, tenant: tenant})
	s.publish(discoveryV2, issuerV2, keysV2, pubKey("a", keyA))
	prior := p.fetch(t.Context(), trusted, trusted.keys.Load())
	if _, ok := prior.keys.Get("a"); !ok || prior.failed {
		t.Fatal("no prior signing key")
	}
	s.publish(discoveryV2, issuerV2, keysV2, pubKey("b", keyB))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	now := prior.fetched.Add(time.Minute)
	p.now = func() time.Time { cancel(); return now }
	next := p.fetch(ctx, trusted, prior)
	_, old := next.keys.Get("a")
	_, rotated := next.keys.Get("b")
	if !next.failed || !old || rotated || next.fetched != prior.fetched || next.attempted != now {
		t.Fatal("canceled refresh installed new keys or renewed the previous keys")
	}
}

// TestDocumentProgress requires a valid transport count before decoding discovery or key-set JSON.
// It distinguishes intermittent empty reads from a stalled body and discards a complete document on canceled EOF.
func TestDocumentProgress(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name      string
		empty     int
		badCount  bool
		cancelEOF bool
		wantReads int
		wantErr   bool
	}{
		{"Success: progress resets the empty-read bound", 99, false, false, 500, false},
		{"Error: stalled transport with valid JSON still unread", 100, false, false, 100, true},
		{"Error: oversized read count", 0, true, false, 1, true},
		{"Error: cancellation with valid JSON and EOF", 0, false, true, 1, true},
	} {
		ctx, cancel := context.WithCancel(t.Context())
		d := &sizedDocument{Reader: strings.NewReader("true"), length: 4}
		reads := 0
		d.read = func(p []byte) (int, error) {
			reads++
			if test.badCount {
				return len(p) + 1, nil
			}
			if test.cancelEOF {
				cancel()
				return copy(p, "true"), io.EOF
			}
			if reads%(test.empty+1) != 0 {
				return 0, nil
			}
			return d.Reader.Read(p[:1])
		}
		p := &Provider{client: &http.Client{Transport: d}}
		var got bool
		err := p.get(ctx, discoveryV2, 4, &got)
		cancel()
		if (err != nil) != test.wantErr || got == test.wantErr || reads != test.wantReads || d.closes != 1 {
			t.Errorf("%s: decoded %t after %d reads and %d closes, error %v", test.name, got, reads, d.closes, err)
		}
	}
}

// recorder counts each request it sends by its scheme, authority and path, and counts those with a Cookie header.
type recorder struct {
	s    *server
	next http.RoundTripper
}

func (r recorder) RoundTrip(req *http.Request) (*http.Response, error) {
	r.s.mu.Lock()
	r.s.hits[requestTo(req.URL)]++
	if len(req.Header.Values("Cookie")) != 0 {
		r.s.cookies++
	}
	r.s.mu.Unlock()
	return r.next.RoundTrip(req)
}

// at returns the key of rawURL's host and path.
func at(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil {
		panic(err)
	}
	return u.Host + u.Path
}

func (s *server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	key := r.Host + r.URL.Path
	s.mu.Lock()
	resp, ok := s.responses[key]
	hold := s.holds[key]
	s.mu.Unlock()
	if hold != nil {
		s.arrived <- key
		if _, res := chans.Get(r.Context(), hold); res == chans.ResultCtxDone {
			return
		}
	}
	if !ok {
		http.NotFound(w, r)
		return
	}
	if resp.abort {
		panic(http.ErrAbortHandler)
	}
	if resp.location != "" {
		w.Header().Set("Location", resp.location)
	}
	if resp.status == 0 {
		resp.status = http.StatusOK
	}
	w.WriteHeader(resp.status)
	_, _ = io.WriteString(w, resp.body)
}

func (s *server) set(rawURL string, r response) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.responses[at(rawURL)] = r
}

// count returns how many requests were sent for exactly rawURL's scheme, authority and path, so an explicit default
// port is another authority.
func (s *server) count(rawURL string) int {
	u, err := url.Parse(rawURL)
	if err != nil {
		panic(err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.hits[requestTo(u)]
}

// hostHits returns how many requests were sent to the hostname host by any scheme, on any port and on any path,
// including an empty one. Hostnames compare case-insensitively.
func (s *server) hostHits(host string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for k, v := range s.hits {
		if strings.EqualFold((&url.URL{Host: k.authority}).Hostname(), host) {
			n += v
		}
	}
	return n
}

// total returns how many requests were sent.
func (s *server) total() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, v := range s.hits {
		n += v
	}
	return n
}

// hold makes requests for rawURL wait, sending its key on s.arrived as each arrives, until release is called.
func (s *server) hold(t *testing.T, rawURL string) (release func()) {
	ch := make(chan struct{})
	s.mu.Lock()
	s.holds[at(rawURL)] = ch
	s.mu.Unlock()
	var once sync.Once
	release = func() { once.Do(func() { close(ch) }) }
	t.Cleanup(release)
	return release
}

// publish serves the metadata of issuer at discovery, naming keysURL, and the key set of keys there.
func (s *server) publish(discovery, issuer, keysURL string, keys ...map[string]any) {
	s.set(discovery, response{body: metadata(issuer, keysURL)})
	s.set(keysURL, response{body: keysDoc(keys...)})
}

func metadata(issuer, keysURL string) string {
	b, err := json.Marshal(map[string]any{
		"issuer": issuer, "jwks_uri": keysURL, "token_endpoint": issuer + "/oauth2/token", "id_token_signing_alg_values_supported": []string{"RS256"},
	})
	if err != nil {
		panic(err)
	}
	return string(b)
}

func keysDoc(keys ...map[string]any) string {
	if keys == nil {
		keys = []map[string]any{}
	}
	b, err := json.Marshal(map[string]any{"keys": keys})
	if err != nil {
		panic(err)
	}
	return string(b)
}

func b64(b []byte) string { return base64.RawURLEncoding.EncodeToString(b) }

// pubKey returns the published RSA signing key kid of k, with Entra's x5t and x5c members.
func pubKey(kid string, k *rsa.PrivateKey) map[string]any {
	return map[string]any{
		"kty": "RSA", "use": "sig", "kid": kid, "x5t": kid, "n": b64(k.N.Bytes()), "e": b64(big.NewInt(int64(k.E)).Bytes()),
		"x5c": []string{"MIIC"},
	}
}

// with returns a copy of m with each member of kv set, or removed when its value is nil.
func with(m map[string]any, kv ...any) map[string]any {
	c := make(map[string]any, len(m))
	for k, v := range m {
		c[k] = v
	}
	for i := 0; i < len(kv); i += 2 {
		if kv[i+1] == nil {
			delete(c, kv[i].(string))
			continue
		}
		c[kv[i].(string)] = kv[i+1]
	}
	return c
}

// jsonObject returns the JSON object text of m followed by raw members, which may repeat a member of m or hold invalid
// UTF-8, as encoding/json never writes.
func jsonObject(m map[string]any, members ...string) string {
	b, err := json.Marshal(m)
	if err != nil {
		panic(err)
	}
	if len(members) == 0 {
		return string(b)
	}
	return string(b[:len(b)-1]) + "," + strings.Join(members, ",") + "}"
}

// modulus returns the base64url text of an odd modulus of exactly bits bits.
func modulus(bits int) string {
	b := make([]byte, (bits+7)/8)
	for i := range b {
		b[i] = 0xa5
	}
	b[0] = 0x80 >> ((8 - bits%8) % 8)
	b[len(b)-1] |= 1
	return b64(b)
}

// clock is the time a provider sees.
type clock struct{ t sync.AtomicValue[time.Time] }

func newClock() *clock {
	c := &clock{}
	c.t.Store(epoch)
	return c
}

func (c *clock) now() time.Time       { return c.t.Load() }
func (c *clock) set(d time.Duration)  { c.t.Store(epoch.Add(d)) }
func (c *clock) since() time.Duration { return c.now().Sub(epoch) }

// newProvider returns a provider of issuers that fetches from s and sees c's time.
func newProvider(t *testing.T, s *server, c *clock, issuers ...Issuer) *Provider {
	t.Helper()
	p, err := New(t.Context(), NewArgs{Issuers: immutable.NewSlice(issuers)}, WithClient(&http.Client{Transport: s.transport}))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	p.now = c.now
	return p
}

// claims returns valid app-only v2 claims of issuer at now.
func claims(now time.Time, issuer string) jwt.MapClaims {
	return jwt.MapClaims{
		"iss": issuer, "tid": tenant, "oid": object, "aud": audience, "ver": "2.0", "idtyp": "app",
		"sub": object, "azp": "11112222-3333-4444-8555-666677778888", "azpacr": "2",
		"iat": now.Add(-time.Minute).Unix(), "nbf": now.Add(-time.Minute).Unix(), "exp": now.Add(time.Hour).Unix(),
	}
}

// sign returns the compact JWS of c with method and key, after header edits: a nil value removes the member.
func sign(t *testing.T, method jwt.SigningMethod, key any, header map[string]any, c jwt.MapClaims) string {
	t.Helper()
	tok := jwt.NewWithClaims(method, c)
	for k, v := range header {
		if v == nil {
			delete(tok.Header, k)
			continue
		}
		tok.Header[k] = v
	}
	s, err := tok.SignedString(key)
	if err != nil {
		t.Fatalf("sign: %v", err)
	}
	return s
}

func bearer(token string) auth.Credential { return auth.Credential{Scheme: "Bearer", Token: token} }

var principal = model.Principal{Provider: "entra", TenantID: tenant, SubjectID: object}

// TestHostHits checks the request accounting the hostile-host checks rely on: hostHits counts every request to a
// hostname, whatever its path or port, and count tells exact URLs apart.
func TestHostHits(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		send     string
		wantHits int
		counts   map[string]int
	}{
		{
			name: "Success: a request with an empty path", send: "https://" + attacker, wantHits: 1,
			counts: map[string]int{"https://" + attacker: 1, "https://" + attacker + "/": 0},
		},
		{
			name: "Success: a request with an explicit default port", send: "https://" + attacker + ":443/keys", wantHits: 1,
			counts: map[string]int{"https://" + attacker + ":443/keys": 1, "https://" + attacker + "/keys": 0},
		},
		{
			name: "Success: a request with another port", send: "https://" + attacker + ":8443/keys", wantHits: 1,
			counts: map[string]int{"https://" + attacker + ":8443/keys": 1, "https://" + attacker + "/keys": 0},
		},
		{
			name: "Success: a request with an uppercase hostname", send: "https://" + strings.ToUpper(attacker) + "/keys", wantHits: 1,
			counts: map[string]int{"https://" + attacker + "/keys": 0},
		},
		{
			name: "Success: a request to a subdomain", send: "https://evil." + attacker + "/keys",
			counts: map[string]int{"https://evil." + attacker + "/keys": 1, "https://" + attacker + "/keys": 0},
		},
	}
	for _, test := range tests {
		s := newServer(t)
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, test.send, nil)
		if err != nil {
			t.Fatalf("TestHostHits(%s): %v", test.name, err)
		}
		if resp, err := s.transport.RoundTrip(req); err == nil {
			_ = resp.Body.Close()
		}
		if n := s.hostHits(attacker); n != test.wantHits {
			t.Errorf("TestHostHits(%s): got %d requests to %s, want %d", test.name, n, attacker, test.wantHits)
		}
		for u, want := range test.counts {
			if n := s.count(u); n != want {
				t.Errorf("TestHostHits(%s): got %d requests for %s, want %d", test.name, n, u, want)
			}
		}
	}
}

// TestNew checks the configured trust entries and options without contacting any discovery endpoint.
func TestNew(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		issuers []Issuer
		// defaultClient omits WithClient; options follow it.
		defaultClient bool
		options       []Option
		wantErr       bool
	}{
		{name: "Success: v2 issuer with the standard discovery layout", issuers: []Issuer{v2}},
		{name: "Success: v1 issuer with an explicit discovery URL", issuers: []Issuer{v1}},
		{name: "Success: discovery at a bracketed IPv6 host and port", issuers: []Issuer{{TenantID: tenant, URL: issuerV2, Audience: audience, DiscoveryURL: "https://[::1]:8443/metadata"}}},
		{name: "Success: several audiences of one issuer", issuers: []Issuer{v2, {TenantID: tenant, URL: issuerV2, Audience: audience2}}},
		{name: "Success: issuers of several tenants", issuers: []Issuer{v2, {TenantID: tenant2, URL: "https://login.example.com/" + tenant2 + "/v2.0", Audience: audience}}},
		{name: "Success: default client", issuers: []Issuer{v2}, defaultClient: true},
		{name: "Success: client selects the default transport", issuers: []Issuer{v2}, options: []Option{WithClient(&http.Client{})}},
		{name: "Error: no issuers", wantErr: true},
		{name: "Error: nil client", issuers: []Issuer{v2}, options: []Option{WithClient(nil)}, wantErr: true},
		{name: "Error: supplied transport is a nil pointer", issuers: []Issuer{v2}, options: []Option{WithClient(&http.Client{Transport: (*http.Transport)(nil)})}, wantErr: true},
		{name: "Error: nil option", issuers: []Issuer{v2}, options: []Option{nil}, wantErr: true},
		{name: "Error: uppercase tenant", issuers: []Issuer{{TenantID: strings.ToUpper(tenant), URL: issuerV2, Audience: audience}}, wantErr: true},
		{name: "Error: nil tenant", issuers: []Issuer{{TenantID: "00000000-0000-0000-0000-000000000000", URL: issuerV2, Audience: audience}}, wantErr: true},
		{name: "Error: braced tenant", issuers: []Issuer{{TenantID: "{" + tenant + "}", URL: issuerV2, Audience: audience}}, wantErr: true},
		{name: "Error: empty issuer URL", issuers: []Issuer{{TenantID: tenant, Audience: audience}}, wantErr: true},
		{name: "Error: HTTP issuer URL", issuers: []Issuer{{TenantID: tenant, URL: "http://login.example.com/" + tenant + "/v2.0", Audience: audience}}, wantErr: true},
		{name: "Error: relative issuer URL", issuers: []Issuer{{TenantID: tenant, URL: "/" + tenant + "/v2.0", Audience: audience}}, wantErr: true},
		{name: "Error: issuer URL without host", issuers: []Issuer{{TenantID: tenant, URL: "https:///" + tenant, Audience: audience}}, wantErr: true},
		{name: "Error: issuer port without hostname", issuers: []Issuer{{TenantID: tenant, URL: "https://:443/" + tenant, Audience: audience}}, wantErr: true},
		{name: "Error: empty explicit issuer port", issuers: []Issuer{{TenantID: tenant, URL: "https://login.example:/" + tenant, Audience: audience}}, wantErr: true},
		{name: "Error: discovery port above TCP range", issuers: []Issuer{{TenantID: tenant, URL: issuerV2, Audience: audience, DiscoveryURL: "https://[::1]:65536/meta"}}, wantErr: true},
		{name: "Error: zero destination port", issuers: []Issuer{{TenantID: tenant, URL: issuerV2, Audience: audience, DiscoveryURL: "https://login.example:0/meta"}}, wantErr: true},
		{name: "Success: largest explicit discovery port", issuers: []Issuer{{TenantID: tenant, URL: issuerV2, Audience: audience, DiscoveryURL: "https://[::1]:65535/meta"}}},
		{name: "Error: issuer URL with credentials", issuers: []Issuer{{TenantID: tenant, URL: "https://user:pw@login.example.com/" + tenant + "/v2.0", Audience: audience}}, wantErr: true},
		{name: "Error: issuer URL with query", issuers: []Issuer{{TenantID: tenant, URL: issuerV2 + "?x=1", Audience: audience}}, wantErr: true},
		{name: "Error: issuer URL with fragment", issuers: []Issuer{{TenantID: tenant, URL: issuerV2 + "#x", Audience: audience}}, wantErr: true},
		{name: "Error: invalid UTF-8 issuer URL", issuers: []Issuer{{TenantID: tenant, URL: issuerV2 + "\xff", Audience: audience}}, wantErr: true},
		{name: "Error: empty audience", issuers: []Issuer{{TenantID: tenant, URL: issuerV2}}, wantErr: true},
		{name: "Error: invalid UTF-8 audience", issuers: []Issuer{{TenantID: tenant, URL: issuerV2, Audience: "\xff"}}, wantErr: true},
		{name: "Error: HTTP discovery URL", issuers: []Issuer{{TenantID: tenant, URL: issuerV1, Audience: audience, DiscoveryURL: "http://login.example.com/" + tenant + "/.well-known/openid-configuration"}}, wantErr: true},
		{name: "Error: discovery port without hostname", issuers: []Issuer{{TenantID: tenant, URL: issuerV2, Audience: audience, DiscoveryURL: "https://:8443/metadata"}}, wantErr: true},
		{name: "Error: discovery URL with query", issuers: []Issuer{{TenantID: tenant, URL: issuerV1, Audience: audience, DiscoveryURL: discoveryV1 + "?appid=x"}}, wantErr: true},
		{name: "Error: discovery URL with credentials", issuers: []Issuer{{TenantID: tenant, URL: issuerV1, Audience: audience, DiscoveryURL: "https://u@login.example.com/x"}}, wantErr: true},
		{name: "Error: duplicate issuer, tenant and audience", issuers: []Issuer{v2, v2}, wantErr: true},
		{name: "Error: conflicting discovery URLs of one issuer", issuers: []Issuer{v1, {TenantID: tenant, URL: issuerV1, Audience: audience2, DiscoveryURL: "https://login.example.com/other/.well-known/openid-configuration"}}, wantErr: true},
		{name: "Error: explicit and standard discovery of one issuer", issuers: []Issuer{v2, {TenantID: tenant, URL: issuerV2, Audience: audience2, DiscoveryURL: discoveryV2}}, wantErr: true},
	}
	s := newServer(t)
	for _, test := range tests {
		var options []Option
		if !test.defaultClient {
			options = append(options, WithClient(&http.Client{Transport: s.transport}))
		}
		p, err := New(t.Context(), NewArgs{Issuers: immutable.NewSlice(test.issuers)}, append(options, test.options...)...)
		switch {
		case (err != nil) != test.wantErr:
			t.Errorf("TestNew(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		case err != nil:
			// New documents a permanent InvalidArgument error. No caller branches on it: the assertion protects New's
			// documented contract.
			if k, permanent := kind(err); k != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT || !permanent || p != nil {
				t.Errorf("TestNew(%s): got kind %v permanent %t provider %v", test.name, k, permanent, p)
			}
		case p.Name() != "entra":
			t.Errorf("TestNew(%s): got name %q, want entra", test.name, p.Name())
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.hits) != 0 {
		t.Errorf("TestNew: construction made requests %v, want none", s.hits)
	}
}

// TestNewOwnsClient changes the caller's client after construction: the provider keeps its own copy, which never
// follows redirects or sends cookies, not even those of the jar the caller's client has when New copies it.
func TestNewOwnsClient(t *testing.T) {
	t.Parallel()
	s, c := newServer(t), newClock()
	s.publish(discoveryV2, issuerV2, keysV2, pubKey("a", keyA))
	jar, err := cookiejar.New(nil)
	if err != nil {
		t.Fatalf("TestNewOwnsClient: cookiejar.New: %v", err)
	}
	jar.SetCookies(&url.URL{Scheme: "https", Host: "login.example.com", Path: "/"}, []*http.Cookie{{Name: "session", Value: "caller", Path: "/"}})
	for _, rawURL := range []string{discoveryV2, keysV2} {
		u, err := url.Parse(rawURL)
		if err != nil || len(jar.Cookies(u)) == 0 {
			t.Fatalf("TestNewOwnsClient: the caller's jar has no cookie for %s: %v", rawURL, err)
		}
	}
	client := &http.Client{Transport: s.transport, Jar: jar}
	p := newProvider(t, s, c, v2)
	p2, err := New(t.Context(), NewArgs{Issuers: immutable.NewSlice([]Issuer{v2})}, WithClient(client))
	if err != nil {
		t.Fatalf("TestNewOwnsClient: New: %v", err)
	}
	p2.now = c.now
	client.Transport = nil
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return nil }
	for _, p := range []*Provider{p, p2} {
		if _, err := p.Authenticate(t.Context(), bearer(sign(t, jwt.SigningMethodRS256, keyA, map[string]any{"kid": "a"}, claims(c.now(), issuerV2)))); err != nil {
			t.Errorf("TestNewOwnsClient: got err == %v, want nil", err)
		}
	}
	s.mu.Lock()
	cookies := s.cookies
	s.mu.Unlock()
	if d, k := s.count(discoveryV2), s.count(keysV2); cookies != 0 || d != 2 || k != 2 {
		t.Errorf("TestNewOwnsClient: %d of %d discovery and %d key set requests carried a cookie, want none of 2 and 2", cookies, d, k)
	}
}

// TestNewCanceled checks that a canceled setup does not run later options or return a partial provider.
func TestNewCanceled(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name   string
		before bool
		calls  int
	}{
		{"Error: already canceled before any option", true, 0},
		{"Error: cancellation during the first option", false, 1},
	} {
		ctx, cancel := context.WithCancel(t.Context())
		if test.before {
			cancel()
		}
		calls := 0
		opt := func(o options) (options, error) {
			calls++
			cancel()
			return o, nil
		}
		p, err := New(ctx, NewArgs{Issuers: immutable.NewSlice([]Issuer{v2})}, opt, opt)
		cancel()
		if k, permanent := kind(err); p != nil || calls != test.calls || k != pb.ErrorKind_ERROR_KIND_CANCELED ||
			permanent || !errors.Is(err, context.Canceled) {
			t.Errorf("%s: provider=%v, option calls=%d, error=%v", test.name, p != nil, calls, err)
		}
	}
}

// TestNewLastOptionWins gives New two clients of different servers: the provider fetches only with the last.
func TestNewLastOptionWins(t *testing.T) {
	t.Parallel()
	first, last, c := newServer(t), newServer(t), newClock()
	last.publish(discoveryV2, issuerV2, keysV2, pubKey("a", keyA))
	p, err := New(t.Context(), NewArgs{Issuers: immutable.NewSlice([]Issuer{v2})},
		WithClient(&http.Client{Transport: first.transport}), WithClient(&http.Client{Transport: last.transport}))
	if err != nil {
		t.Fatalf("TestNewLastOptionWins: New: %v", err)
	}
	p.now = c.now
	if _, err := p.Authenticate(t.Context(), bearer(sign(t, jwt.SigningMethodRS256, keyA, map[string]any{"kid": "a"}, claims(c.now(), issuerV2)))); err != nil {
		t.Errorf("TestNewLastOptionWins: got err == %v, want nil", err)
	}
	if n, m := first.total(), last.count(keysV2); n != 0 || m != 1 {
		t.Errorf("TestNewLastOptionWins: the first client sent %d requests and the last %d key set requests, want 0 and 1", n, m)
	}
}

func TestCanHandle(t *testing.T) {
	t.Parallel()
	s, c := newServer(t), newClock()
	p := newProvider(t, s, c, v2)
	valid := sign(t, jwt.SigningMethodRS256, keyA, map[string]any{"kid": "a"}, claims(epoch, issuerV2))
	parts := strings.Split(valid, ".")
	tests := []struct {
		name       string
		credential auth.Credential
		want       bool
	}{
		{name: "Success: bearer JWS", credential: bearer(valid), want: true},
		{name: "Success: lowercase scheme", credential: auth.Credential{Scheme: "bearer", Token: valid}, want: true},
		{name: "Success: token at the size bound", credential: bearer(parts[0] + "." + parts[1] + "." + strings.Repeat("A", maxToken-len(parts[0])-len(parts[1])-2)), want: true},
		{name: "Error: other scheme", credential: auth.Credential{Scheme: "Basic", Token: valid}},
		{name: "Error: empty scheme", credential: auth.Credential{Token: valid}},
		{name: "Error: empty token", credential: bearer("")},
		{name: "Error: two segments", credential: bearer(parts[0] + "." + parts[1])},
		{name: "Error: four segments", credential: bearer(valid + ".x")},
		{name: "Error: empty signature segment", credential: bearer(parts[0] + "." + parts[1] + ".")},
		{name: "Error: padded segment", credential: bearer(parts[0] + "=." + parts[1] + "." + parts[2])},
		{name: "Error: standard base64 alphabet", credential: bearer(parts[0] + "." + parts[1] + "." + parts[2] + "+/")},
		{name: "Error: token beyond the size bound", credential: bearer(parts[0] + "." + parts[1] + "." + strings.Repeat("A", maxToken-len(parts[0])-len(parts[1])-1))},
	}
	for _, test := range tests {
		if got := p.CanHandle(test.credential); got != test.want {
			t.Errorf("TestCanHandle(%s): got %t, want %t", test.name, got, test.want)
		}
	}
	if n := s.hostHits("login.example.com"); n != 0 {
		t.Errorf("TestCanHandle: made %d requests, want none", n)
	}
}

func TestAuthenticate(t *testing.T) {
	t.Parallel()
	hs256, err := x509.MarshalPKIXPublicKey(&keyA.PublicKey)
	if err != nil {
		t.Fatalf("TestAuthenticate: %v", err)
	}
	ec, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("TestAuthenticate: %v", err)
	}
	kidA := map[string]any{"kid": "a"}
	tests := []struct {
		name    string
		issuers []Issuer
		method  jwt.SigningMethod
		key     any
		header  map[string]any
		claims  func(jwt.MapClaims)
		// token, when set, rewrites the signed token.
		token  func(string) string
		scheme string
		cancel bool
		// deadline calls with a caller deadline that has already passed.
		deadline bool
		// cancelDuring cancels the call once its keys are cached, when it first reads the clock.
		cancelDuring bool
		// offline is a token rejected before any request is sent.
		offline bool

		want      model.Principal
		wantKind  pb.ErrorKind
		wantRetry bool
		wantErr   bool
	}{
		{name: "Success: v2 token", want: principal},
		{
			name: "Success: v1 token of an explicitly discovered issuer", issuers: []Issuer{v1},
			claims: func(c jwt.MapClaims) { c["iss"], c["ver"] = issuerV1, "1.0" }, want: principal,
		},
		{
			name: "Success: second audience of the issuer", issuers: []Issuer{v2, {TenantID: tenant, URL: issuerV2, Audience: audience2}},
			claims: func(c jwt.MapClaims) { c["aud"] = audience2 }, want: principal,
		},
		{name: "Success: audience as a one-element array", claims: func(c jwt.MapClaims) { c["aud"] = []string{audience} }, want: principal},
		{name: "Success: lowercase scheme", scheme: "bearer", want: principal},
		{
			name: "Success: subject, application, roles and groups confer nothing",
			claims: func(c jwt.MapClaims) {
				c["sub"], c["appid"], c["roles"], c["groups"] = tenant2, tenant2, []string{"Administrator"}, []string{tenant2}
			},
			want: principal,
		},
		{name: "Success: not before is now", claims: func(c jwt.MapClaims) { c["nbf"] = epoch.Unix() }, want: principal},
		{
			name: "Success: token-supplied key URLs are ignored", header: map[string]any{"kid": "a", "jku": "https://" + attacker + "/keys", "x5u": "https://" + attacker + "/cert"},
			want: principal,
		},
		{offline: true, name: "Error: other scheme", scheme: "Basic", wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true},
		{offline: true, name: "Error: malformed token", token: func(s string) string { return s[:strings.LastIndex(s, ".")] }, wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true},
		{offline: true, name: "Error: claims are not JSON", token: func(s string) string { return replacePart(s, 1, b64([]byte("not json"))) }, wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true},
		{offline: true, name: "Error: token beyond the size bound", claims: func(c jwt.MapClaims) { c["pad"] = strings.Repeat("x", maxToken) }, wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true},
		{
			offline: true, name: "Error: issuer of an unconfigured host", claims: func(c jwt.MapClaims) { c["iss"] = "https://" + attacker + "/" + tenant + "/v2.0" },
			wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true,
		},
		{offline: true, name: "Error: issuer with trailing slash", claims: func(c jwt.MapClaims) { c["iss"] = issuerV2 + "/" }, wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true},
		{offline: true, name: "Error: missing issuer", claims: func(c jwt.MapClaims) { delete(c, "iss") }, wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true},
		{offline: true, name: "Error: tenant of no trust entry", claims: func(c jwt.MapClaims) { c["tid"] = tenant2 }, wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true},
		{offline: true, name: "Error: uppercase tenant", claims: func(c jwt.MapClaims) { c["tid"] = strings.ToUpper(tenant) }, wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true},
		{offline: true, name: "Error: missing tenant", claims: func(c jwt.MapClaims) { delete(c, "tid") }, wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true},
		{
			offline: true, name: "Error: v1 issuer with v2 configuration", claims: func(c jwt.MapClaims) { c["iss"], c["ver"] = issuerV1, "1.0" },
			wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true,
		},
		{name: "Error: audience not accepted", claims: func(c jwt.MapClaims) { c["aud"] = audience2 }, wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true},
		{name: "Error: missing audience", claims: func(c jwt.MapClaims) { delete(c, "aud") }, wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true},
		{
			name: "Error: several audiences", claims: func(c jwt.MapClaims) { c["aud"] = []string{audience, "api://other"} },
			wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true,
		},
		{name: "Error: missing object ID", claims: func(c jwt.MapClaims) { delete(c, "oid") }, wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true},
		{name: "Error: uppercase object ID", claims: func(c jwt.MapClaims) { c["oid"] = strings.ToUpper(object) }, wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true},
		{
			name: "Error: nil object ID", claims: func(c jwt.MapClaims) { c["oid"] = "00000000-0000-0000-0000-000000000000" },
			wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true,
		},
		{name: "Error: object ID is not a UUID", claims: func(c jwt.MapClaims) { c["oid"] = "iceflow-app" }, wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true},
		{name: "Error: object ID is not a string", claims: func(c jwt.MapClaims) { c["oid"] = 7 }, wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true},
		{name: "Error: missing version", claims: func(c jwt.MapClaims) { delete(c, "ver") }, wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true},
		{name: "Error: unsupported version", claims: func(c jwt.MapClaims) { c["ver"] = "3.0" }, wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true},
		{name: "Error: missing expiry", claims: func(c jwt.MapClaims) { delete(c, "exp") }, wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true},
		{name: "Error: expires now", claims: func(c jwt.MapClaims) { c["exp"] = epoch.Unix() }, wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true},
		{name: "Error: missing not before", claims: func(c jwt.MapClaims) { delete(c, "nbf") }, wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true},
		{
			name: "Error: not yet valid", claims: func(c jwt.MapClaims) { c["nbf"] = epoch.Add(time.Second).Unix() },
			wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true,
		},
		{name: "Error: missing app-only marker", claims: func(c jwt.MapClaims) { delete(c, "idtyp") }, wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true},
		{name: "Error: user token", claims: func(c jwt.MapClaims) { c["idtyp"] = "user" }, wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true},
		{
			name: "Error: delegated scopes", claims: func(c jwt.MapClaims) { c["scp"] = "user_impersonation" },
			wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true,
		},
		{name: "Error: null delegated scopes", claims: func(c jwt.MapClaims) { c["scp"] = nil }, wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true},
		{offline: true, name: "Error: missing key ID", header: map[string]any{"kid": nil}, wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true},
		{offline: true, name: "Error: key ID is not a string", header: map[string]any{"kid": 1}, wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true},
		{
			name: "Error: key ID beyond its bound", header: map[string]any{"kid": strings.Repeat("k", maxKeyID+1)}, offline: true,
			wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true,
		},
		{name: "Error: unknown key ID", header: map[string]any{"kid": "z"}, wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true},
		{name: "Error: signed by another key", key: keyB, wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true},
		{
			name: "Error: claims changed after signing",
			token: func(s string) string {
				var c map[string]any
				seg, _ := base64.RawURLEncoding.DecodeString(strings.Split(s, ".")[1])
				_ = json.Unmarshal(seg, &c)
				c["oid"] = "1f1e2d3c-4b5a-4968-8776-a5b4c3d2e1f0"
				b, _ := json.Marshal(c)
				return replacePart(s, 1, b64(b))
			},
			wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true,
		},
		{offline: true, name: "Error: RS384", method: jwt.SigningMethodRS384, wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true},
		{offline: true, name: "Error: PS256", method: jwt.SigningMethodPS256, wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true},
		{offline: true, name: "Error: ES256", method: jwt.SigningMethodES256, key: ec, wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true},
		{
			offline: true, name: "Error: HS256 keyed by the public key", method: jwt.SigningMethodHS256, key: hs256,
			wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true,
		},
		{
			offline: true, name: "Error: unsigned", method: jwt.SigningMethodNone, key: jwt.UnsafeAllowNoneSignatureType,
			wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true,
		},
		{
			name: "Error: RS256 header over another algorithm's signature", method: jwt.SigningMethodPS256, header: map[string]any{"kid": "a"},
			token: func(s string) string {
				h, _ := json.Marshal(map[string]any{"alg": "RS256", "kid": "a", "typ": "JWT"})
				return replacePart(s, 0, b64(h))
			},
			wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true,
		},
		{offline: true, name: "Error: critical header", header: map[string]any{"kid": "a", "crit": []string{"exp"}}, wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true},
		{name: "Error: canceled", cancel: true, offline: true, wantKind: pb.ErrorKind_ERROR_KIND_CANCELED, wantRetry: true, wantErr: true},
		{name: "Error: caller deadline expired", deadline: true, offline: true, wantKind: pb.ErrorKind_ERROR_KIND_DEADLINE_EXCEEDED, wantRetry: true, wantErr: true},
		{name: "Error: canceled during verification", cancelDuring: true, wantKind: pb.ErrorKind_ERROR_KIND_CANCELED, wantRetry: true, wantErr: true},
	}
	for _, test := range tests {
		s, c := newServer(t), newClock()
		s.publish(discoveryV2, issuerV2, keysV2, pubKey("a", keyA), pubKey("b", keyB))
		s.publish(discoveryV1, issuerV1, keysV1, pubKey("a", keyA))
		issuers := test.issuers
		if issuers == nil {
			issuers = []Issuer{v2}
		}
		p := newProvider(t, s, c, issuers...)
		method, key, header := test.method, test.key, test.header
		if method == nil {
			method = jwt.SigningMethodRS256
		}
		if key == nil {
			key = keyA
		}
		if header == nil {
			header = kidA
		}
		cl := claims(epoch, issuerV2)
		if test.claims != nil {
			test.claims(cl)
		}
		token := sign(t, method, key, header, cl)
		if test.token != nil {
			token = test.token(token)
		}
		credential := bearer(token)
		if test.scheme != "" {
			credential.Scheme = test.scheme
		}
		ctx, cancel := context.WithCancel(t.Context())
		if test.cancel {
			cancel()
		}
		if test.deadline {
			cancel()
			ctx, cancel = context.WithTimeout(t.Context(), 0)
		}
		if test.cancelDuring {
			if _, err := p.Authenticate(t.Context(), credential); err != nil {
				t.Fatalf("TestAuthenticate(%s): caching keys: %v", test.name, err)
			}
			p.now = func() time.Time { cancel(); return c.now() }
		}

		got, err := p.Authenticate(ctx, credential)
		cancel()
		switch {
		case (err != nil) != test.wantErr:
			t.Errorf("TestAuthenticate(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		case err != nil:
			if k, permanent := kind(err); k != test.wantKind || permanent == test.wantRetry || got != (model.Principal{}) {
				t.Errorf("TestAuthenticate(%s): got kind %v permanent %t principal %v, want kind %v permanent %t", test.name, k, permanent, got, test.wantKind, !test.wantRetry)
			}
		case got != test.want:
			t.Errorf("TestAuthenticate(%s): got %v, want %v", test.name, got, test.want)
		}
		if n := s.hostHits(attacker); n != 0 {
			t.Errorf("TestAuthenticate(%s): the token directed %d requests to %s", test.name, n, attacker)
		}
		if n := s.total(); test.offline && n != 0 {
			t.Errorf("TestAuthenticate(%s): sent %d requests, want none", test.name, n)
		}
	}
}

// replacePart returns token with its i'th segment replaced by seg.
func replacePart(token string, i int, seg string) string {
	parts := strings.Split(token, ".")
	parts[i] = seg
	return strings.Join(parts, ".")
}

// TestDiscovery checks the trust placed in discovery and key documents: what is accepted, and that every document
// that fails the policy leaves the provider without keys, a retryable failure, and requests nothing it names.
func TestDiscovery(t *testing.T) {
	t.Parallel()
	small, err := rsa.GenerateKey(rand.Reader, 1024)
	if err != nil {
		t.Fatalf("TestDiscovery: %v", err)
	}
	ok := func(s *server) { s.publish(discoveryV2, issuerV2, keysV2, pubKey("a", keyA)) }
	closeFailure := func(u string) func(*server) {
		return func(s *server) {
			ok(s)
			s.transport = failingCloseTransport{s.transport, u}
		}
	}
	keys := func(keys ...map[string]any) func(*server) {
		return func(s *server) { s.publish(discoveryV2, issuerV2, keysV2, keys...) }
	}
	body := func(rawURL, b string) func(*server) {
		return func(s *server) { ok(s); s.set(rawURL, response{body: b}) }
	}
	// objects publishes a key set of raw key objects.
	objects := func(objects ...string) func(*server) {
		return body(keysV2, `{"keys":[`+strings.Join(objects, ",")+`]}`)
	}
	null := json.RawMessage("null")
	elsewhere := "https://" + attacker + "/" + tenant + "/discovery/v2.0/keys"
	otherPort := "https://login.example.com:8443/" + tenant + "/discovery/v2.0/keys"
	plainKeys := "http://login.example.com/" + tenant + "/discovery/v2.0/keys"
	tests := []struct {
		name    string
		issuers []Issuer
		serve   func(*server)
		// never are URLs that must receive no request.
		never []string

		wantKind  pb.ErrorKind
		wantRetry bool
		wantErr   bool
	}{
		{name: "Success: standard v2 layout", serve: ok},
		{name: "Error: discovery close fails before fetching keys", serve: closeFailure(discoveryV2), never: []string{keysV2},
			wantKind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, wantRetry: true, wantErr: true},
		{name: "Error: key set close fails before accepting keys", serve: closeFailure(keysV2),
			wantKind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, wantRetry: true, wantErr: true},
		{
			name: "Success: v1 layout at its explicit discovery URL", issuers: []Issuer{{TenantID: tenant, URL: issuerV2, Audience: audience, DiscoveryURL: discoveryV1}},
			serve: func(s *server) { s.publish(discoveryV1, issuerV2, keysV1, pubKey("a", keyA)) }, never: []string{discoveryV2},
		},
		{name: "Success: tenant placeholder in a key's issuer", serve: keys(with(pubKey("a", keyA), "issuer", "https://login.example.com/{tenantid}/v2.0"))},
		{name: "Success: key's issuer names the configured tenant", serve: keys(with(pubKey("a", keyA), "issuer", issuerV2))},
		{name: "Success: key without use or alg", serve: keys(with(pubKey("a", keyA), "use", nil))},
		{name: "Success: key operations permit verification", serve: keys(with(pubKey("a", keyA), "key_ops", []string{"verify"}))},
		{name: "Success: key operations of a signing key without use", serve: keys(with(pubKey("a", keyA), "use", nil, "key_ops", []string{"sign", "verify"}))},
		{name: "Success: key with null use and alg", serve: keys(with(pubKey("a", keyA), "use", null, "alg", null))},
		{name: "Success: null use and alg after supported ones", serve: objects(jsonObject(with(pubKey("a", keyA), "alg", "RS256"), `"use":null`, `"alg":null`))},
		{name: "Success: supported use and alg after null ones", serve: objects(jsonObject(with(pubKey("a", keyA), "use", null, "alg", null), `"use":"sig"`, `"alg":"RS256"`))},
		{
			name: "Success: unusable keys are skipped",
			serve: keys(
				with(pubKey("e", keyB), "use", "enc"), with(pubKey("r", keyB), "alg", "RS384"), map[string]any{"kty": "EC", "kid": "ec", "crv": "P-256", "x": "AA", "y": "AA"},
				with(pubKey("o", keyB), "issuer", "https://login.example.com/"+tenant2+"/v2.0"), with(pubKey("a", keyA), "alg", "RS256"),
			),
		},
		{name: "Success: key set at its size bound", serve: body(keysV2, keysDoc(pubKey("a", keyA))+strings.Repeat(" ", maxKeySet-len(keysDoc(pubKey("a", keyA)))))},
		{name: "Success: key set with the most keys", serve: keys(append(manyKeys(maxKeys-1), pubKey("a", keyA))...)},
		{
			name: "Error: key scoped to another tenant's issuer", serve: keys(with(pubKey("a", keyA), "issuer", "https://login.example.com/"+tenant2+"/v2.0"), pubKey("b", keyB)),
			wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true,
		},
		{
			name: "Error: key scoped to another issuer of the tenant", serve: keys(with(pubKey("a", keyA), "issuer", issuerV1), pubKey("b", keyB)),
			wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true,
		},
		{
			name: "Error: key with an empty use", serve: keys(with(pubKey("a", keyA), "use", ""), pubKey("b", keyB)),
			wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true,
		},
		{
			name: "Error: key with an empty alg", serve: keys(with(pubKey("a", keyA), "alg", ""), pubKey("b", keyB)),
			wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true,
		},
		{
			name: "Error: null use after an unsupported one", serve: objects(jsonObject(with(pubKey("a", keyA), "use", "enc"), `"use":null`), jsonObject(pubKey("b", keyB))),
			wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true,
		},
		{
			name: "Error: null use after an empty one", serve: objects(jsonObject(with(pubKey("a", keyA), "use", ""), `"use":null`), jsonObject(pubKey("b", keyB))),
			wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true,
		},
		{
			name: "Error: null alg after an unsupported one", serve: objects(jsonObject(with(pubKey("a", keyA), "alg", "RS384"), `"alg":null`), jsonObject(pubKey("b", keyB))),
			wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true,
		},
		{
			name: "Error: null alg after an empty one", serve: objects(jsonObject(with(pubKey("a", keyA), "alg", ""), `"alg":null`), jsonObject(pubKey("b", keyB))),
			wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true,
		},
		{
			name:     "Error: key whose use is invalid UTF-8 is skipped, not the key set",
			serve:    objects(jsonObject(with(pubKey("a", keyA), "use", nil), "\"use\":\"\xff\""), jsonObject(pubKey("b", keyB))),
			wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true,
		},
		{
			name:     "Error: key whose alg is invalid UTF-8 is skipped, not the key set",
			serve:    objects(jsonObject(pubKey("a", keyA), "\"alg\":\"RS256\xff\""), jsonObject(pubKey("b", keyB))),
			wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true,
		},
		{
			name: "Error: key operations without verification", serve: keys(with(pubKey("a", keyA), "use", nil, "key_ops", []string{"encrypt"}), pubKey("b", keyB)),
			wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true,
		},
		{
			name: "Error: empty key operations", serve: keys(with(pubKey("a", keyA), "key_ops", []string{}), pubKey("b", keyB)),
			wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true,
		},
		{
			name: "Error: key operations inconsistent with a signing use", serve: keys(with(pubKey("a", keyA), "key_ops", []string{"verify", "encrypt"}), pubKey("b", keyB)),
			wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true,
		},
		{
			name: "Error: metadata status 203", serve: func(s *server) {
				ok(s)
				s.set(discoveryV2, response{status: http.StatusNonAuthoritativeInfo, body: metadata(issuerV2, keysV2)})
			},
			wantKind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, wantRetry: true, wantErr: true,
		},
		{
			name: "Error: key set status 203", serve: func(s *server) {
				ok(s)
				s.set(keysV2, response{status: http.StatusNonAuthoritativeInfo, body: keysDoc(pubKey("a", keyA))})
			},
			wantKind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, wantRetry: true, wantErr: true,
		},
		{name: "Error: metadata status 500", serve: func(s *server) { ok(s); s.set(discoveryV2, response{status: 500}) }, wantKind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, wantRetry: true, wantErr: true},
		{name: "Error: metadata not found", serve: func(s *server) { s.set(keysV2, response{body: keysDoc(pubKey("a", keyA))}) }, wantKind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, wantRetry: true, wantErr: true},
		{
			name: "Error: metadata redirect", serve: func(s *server) {
				ok(s)
				s.set(discoveryV2, response{status: http.StatusFound, location: "https://" + attacker + "/meta"})
				s.set("https://"+attacker+"/meta", response{body: metadata(issuerV2, keysV2)})
			},
			never: []string{"https://" + attacker + "/meta"}, wantKind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, wantRetry: true, wantErr: true,
		},
		{
			name: "Error: key set redirect", serve: func(s *server) {
				ok(s)
				s.set(keysV2, response{status: http.StatusTemporaryRedirect, location: "https://login.example.com/moved"})
				s.set("https://login.example.com/moved", response{body: keysDoc(pubKey("a", keyA))})
			},
			never: []string{"https://login.example.com/moved"}, wantKind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, wantRetry: true, wantErr: true,
		},
		{name: "Error: key set status 503", serve: func(s *server) { ok(s); s.set(keysV2, response{status: 503}) }, wantKind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, wantRetry: true, wantErr: true},
		{
			name: "Error: metadata of another issuer", serve: func(s *server) { ok(s); s.set(discoveryV2, response{body: metadata(issuerV2+"/", keysV2)}) },
			wantKind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, wantRetry: true, wantErr: true,
		},
		{
			name: "Error: metadata with a tenant placeholder issuer", serve: func(s *server) {
				ok(s)
				s.set(discoveryV2, response{body: metadata("https://login.example.com/{tenantid}/v2.0", keysV2)})
			},
			wantKind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, wantRetry: true, wantErr: true,
		},
		{
			name: "Error: key set on another host", serve: func(s *server) { ok(s); s.publish(discoveryV2, issuerV2, elsewhere, pubKey("a", keyA)) },
			never: []string{elsewhere}, wantKind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, wantRetry: true, wantErr: true,
		},
		{
			name: "Error: key set on another port", serve: func(s *server) { ok(s); s.publish(discoveryV2, issuerV2, otherPort, pubKey("a", keyA)) },
			never: []string{otherPort}, wantKind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, wantRetry: true, wantErr: true,
		},
		{
			name: "Error: key set over HTTP", serve: func(s *server) { ok(s); s.set(discoveryV2, response{body: metadata(issuerV2, plainKeys)}) },
			never: []string{plainKeys}, wantKind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, wantRetry: true, wantErr: true,
		},
		{
			name: "Error: key set URL with credentials", serve: func(s *server) {
				ok(s)
				s.set(discoveryV2, response{body: metadata(issuerV2, "https://u:p@login.example.com/"+tenant+"/discovery/v2.0/keys")})
			},
			wantKind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, wantRetry: true, wantErr: true,
		},
		{
			name: "Error: relative key set URL", serve: func(s *server) {
				ok(s)
				s.set(discoveryV2, response{body: metadata(issuerV2, "/"+tenant+"/discovery/v2.0/keys")})
			},
			wantKind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, wantRetry: true, wantErr: true,
		},
		{
			name: "Error: metadata without a key set", serve: func(s *server) { ok(s); s.set(discoveryV2, response{body: `{"issuer":"` + issuerV2 + `"}`}) },
			wantKind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, wantRetry: true, wantErr: true,
		},
		{name: "Error: malformed metadata", serve: body(discoveryV2, `{"issuer":`), wantKind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, wantRetry: true, wantErr: true},
		{
			name:  "Error: repeated discovery URI cannot select the last value",
			serve: body(discoveryV2, `{"jwks_uri":"`+elsewhere+`",`+metadata(issuerV2, keysV2)[1:]),
			never: []string{elsewhere, keysV2}, wantKind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, wantRetry: true, wantErr: true,
		},
		{
			name:  "Error: uppercase extension does not supply the required discovery issuer",
			serve: body(discoveryV2, strings.Replace(metadata(issuerV2, keysV2), `"issuer"`, `"ISSUER"`, 1)),
			never: []string{keysV2}, wantKind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, wantRetry: true, wantErr: true,
		},
		{name: "Error: metadata is not an object", serve: body(discoveryV2, `[]`), wantKind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, wantRetry: true, wantErr: true},
		{
			name:  "Error: invalid Unicode in a discovery extension",
			serve: body(discoveryV2, "{\"extension\":\"\xff\","+metadata(issuerV2, keysV2)[1:]),
			never: []string{keysV2}, wantKind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, wantRetry: true, wantErr: true,
		},
		{name: "Error: trailing metadata", serve: body(discoveryV2, metadata(issuerV2, keysV2)+`{}`), wantKind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, wantRetry: true, wantErr: true},
		{
			name: "Error: metadata beyond its size bound", serve: body(discoveryV2, metadata(issuerV2, keysV2)+strings.Repeat(" ", maxMetadata)),
			wantKind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, wantRetry: true, wantErr: true,
		},
		{name: "Error: malformed key set", serve: body(keysV2, `{"keys":[`), wantKind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, wantRetry: true, wantErr: true},
		{name: "Error: trailing key set", serve: body(keysV2, keysDoc(pubKey("a", keyA))+` x`), wantKind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, wantRetry: true, wantErr: true},
		{
			name: "Error: key set beyond its size bound", serve: body(keysV2, keysDoc(pubKey("a", keyA))+strings.Repeat(" ", maxKeySet+1-len(keysDoc(pubKey("a", keyA))))),
			wantKind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, wantRetry: true, wantErr: true,
		},
		{name: "Error: too many keys", serve: keys(append(manyKeys(maxKeys), pubKey("a", keyA))...), wantKind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, wantRetry: true, wantErr: true},
		{name: "Error: no usable keys", serve: keys(with(pubKey("a", keyA), "use", "enc")), wantKind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, wantRetry: true, wantErr: true},
		{name: "Error: empty key set", serve: keys(), wantKind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, wantRetry: true, wantErr: true},
		{name: "Error: duplicate key ID", serve: keys(pubKey("a", keyA), pubKey("a", keyB)), wantKind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, wantRetry: true, wantErr: true},
		{name: "Error: empty key ID", serve: keys(pubKey("", keyB), pubKey("a", keyA)), wantKind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, wantRetry: true, wantErr: true},
		{
			name: "Error: key ID beyond its bound", serve: keys(pubKey(strings.Repeat("k", maxKeyID+1), keyB), pubKey("a", keyA)),
			wantKind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, wantRetry: true, wantErr: true,
		},
		{name: "Error: 1024-bit key", serve: keys(pubKey("s", small), pubKey("a", keyA)), wantKind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, wantRetry: true, wantErr: true},
		{
			name: "Error: key beyond the modulus bound", serve: keys(with(pubKey("l", keyB), "n", modulus(maxKeyBits+1)), pubKey("a", keyA)),
			wantKind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, wantRetry: true, wantErr: true,
		},
		{
			name: "Error: modulus with a leading zero", serve: keys(with(pubKey("l", keyB), "n", b64(append([]byte{0}, keyB.N.Bytes()...))), pubKey("a", keyA)),
			wantKind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, wantRetry: true, wantErr: true,
		},
		{
			name: "Error: modulus is not base64url", serve: keys(with(pubKey("l", keyB), "n", "+/=="), pubKey("a", keyA)),
			wantKind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, wantRetry: true, wantErr: true,
		},
		{name: "Error: even exponent", serve: keys(with(pubKey("l", keyB), "e", b64([]byte{1, 0, 0})), pubKey("a", keyA)), wantKind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, wantRetry: true, wantErr: true},
		{name: "Error: exponent one", serve: keys(with(pubKey("l", keyB), "e", b64([]byte{1})), pubKey("a", keyA)), wantKind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, wantRetry: true, wantErr: true},
		{
			name: "Error: exponent beyond 32 bits", serve: keys(with(pubKey("l", keyB), "e", b64([]byte{1, 0, 0, 0, 1})), pubKey("a", keyA)),
			wantKind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, wantRetry: true, wantErr: true,
		},
		{name: "Error: key type is not a string", serve: keys(with(pubKey("l", keyB), "kty", 1), pubKey("a", keyA)), wantKind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, wantRetry: true, wantErr: true},
		{name: "Error: use is not a string", serve: keys(with(pubKey("l", keyB), "use", 1), pubKey("a", keyA)), wantKind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, wantRetry: true, wantErr: true},
		{
			name: "Error: alg is not a string", serve: keys(with(pubKey("l", keyB), "alg", []string{"RS256"}), pubKey("a", keyA)),
			wantKind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, wantRetry: true, wantErr: true,
		},
		{
			name: "Error: repeated key operation", serve: keys(with(pubKey("l", keyB), "key_ops", []string{"verify", "verify"}), pubKey("a", keyA)),
			wantKind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, wantRetry: true, wantErr: true,
		},
		{
			name: "Error: key operations are not strings", serve: keys(with(pubKey("l", keyB), "key_ops", []any{1}), pubKey("a", keyA)),
			wantKind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, wantRetry: true, wantErr: true,
		},
		{
			name: "Error: null key operations", serve: keys(with(pubKey("a", keyA), "key_ops", json.RawMessage("null")), pubKey("b", keyB)),
			wantKind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, wantRetry: true, wantErr: true,
		},
		{
			name: "Error: null key operations of another key", serve: keys(with(pubKey("l", keyB), "key_ops", json.RawMessage("null")), pubKey("a", keyA)),
			wantKind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, wantRetry: true, wantErr: true,
		},
		{
			name: "Error: null key operation", serve: keys(with(pubKey("a", keyA), "key_ops", []any{nil, "verify"}), pubKey("b", keyB)),
			wantKind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, wantRetry: true, wantErr: true,
		},
		{
			name: "Error: null key operation of another key", serve: keys(with(pubKey("l", keyB), "key_ops", []any{"verify", nil}), pubKey("a", keyA)),
			wantKind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, wantRetry: true, wantErr: true,
		},
	}
	for _, test := range tests {
		s, c := newServer(t), newClock()
		test.serve(s)
		issuers := test.issuers
		if issuers == nil {
			issuers = []Issuer{v2}
		}
		p := newProvider(t, s, c, issuers...)
		got, err := p.Authenticate(t.Context(), bearer(sign(t, jwt.SigningMethodRS256, keyA, map[string]any{"kid": "a"}, claims(epoch, issuerV2))))
		switch {
		case (err != nil) != test.wantErr:
			t.Errorf("TestDiscovery(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		case err != nil:
			if k, permanent := kind(err); k != test.wantKind || permanent == test.wantRetry {
				t.Errorf("TestDiscovery(%s): got kind %v permanent %t, want kind %v permanent %t", test.name, k, permanent, test.wantKind, !test.wantRetry)
			}
		case got != principal:
			t.Errorf("TestDiscovery(%s): got %v, want %v", test.name, got, principal)
		}
		for _, u := range test.never {
			if n := s.count(u); n != 0 {
				t.Errorf("TestDiscovery(%s): %s received %d requests, want none", test.name, u, n)
			}
		}
		if n := s.hostHits(attacker); n != 0 {
			t.Errorf("TestDiscovery(%s): %s received %d requests, want none", test.name, attacker, n)
		}
	}
}

// manyKeys returns n distinct published keys.
func manyKeys(n int) []map[string]any {
	keys := make([]map[string]any, n)
	for i := range keys {
		keys[i] = pubKey("k"+big.NewInt(int64(i)).String(), keyC)
	}
	return keys
}

// TestKeyCache steps a provider through time, checking which keys it accepts and when it fetches: hourly refresh,
// replacement on rotation, the cooldown after each attempt whatever key ID a token names, last-known-good keys only
// within their hard validity, unknown key IDs undecided while the last refresh failed, and the cooldown after
// failures.
func TestKeyCache(t *testing.T) {
	t.Parallel()
	type step struct {
		at time.Duration
		// serve, when set, changes what the server publishes before the step.
		serve func(*server)
		kid   string
		key   *rsa.PrivateKey

		wantFetches int
		wantKind    pb.ErrorKind
		wantRetry   bool
		wantErr     bool
	}
	publish := func(keys ...map[string]any) func(*server) {
		return func(s *server) { s.publish(discoveryV2, issuerV2, keysV2, keys...) }
	}
	fail := func(s *server) { s.set(keysV2, response{status: http.StatusInternalServerError}) }
	a, b := publish(pubKey("a", keyA)), publish(pubKey("b", keyB))
	unauthenticated, unavailable := pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE
	tests := []struct {
		name  string
		steps []step
	}{
		{
			name: "Success: keys refresh hourly",
			steps: []step{
				{at: 0, serve: a, kid: "a", key: keyA, wantFetches: 1},
				{at: 59 * time.Minute, kid: "a", key: keyA, wantFetches: 1},
				{at: time.Hour, kid: "a", key: keyA, wantFetches: 2},
				{at: time.Hour + 59*time.Minute, kid: "a", key: keyA, wantFetches: 2},
			},
		},
		{
			name: "Success: rotation replaces the key set after the cooldown",
			steps: []step{
				{at: 0, serve: a, kid: "a", key: keyA, wantFetches: 1},
				{at: time.Minute, serve: b, kid: "b", key: keyB, wantFetches: 1, wantKind: unauthenticated, wantErr: true},
				{at: 5 * time.Minute, kid: "b", key: keyB, wantFetches: 2},
				{at: 5*time.Minute + time.Second, kid: "a", key: keyA, wantFetches: 2, wantKind: unauthenticated, wantErr: true},
				{at: 10 * time.Minute, kid: "a", key: keyA, wantFetches: 3, wantKind: unauthenticated, wantErr: true},
				{at: 10 * time.Minute, kid: "b", key: keyB, wantFetches: 3},
			},
		},
		{
			name: "Success: unknown key IDs share one cooldown",
			steps: []step{
				{at: 0, serve: a, kid: "x", key: keyA, wantFetches: 1, wantKind: unauthenticated, wantErr: true},
				{at: time.Minute, kid: "y", key: keyA, wantFetches: 1, wantKind: unauthenticated, wantErr: true},
				{at: 2 * time.Minute, kid: "z", key: keyA, wantFetches: 1, wantKind: unauthenticated, wantErr: true},
				{at: 3 * time.Minute, kid: "a", key: keyA, wantFetches: 1},
				{at: 5 * time.Minute, kid: "x", key: keyA, wantFetches: 2, wantKind: unauthenticated, wantErr: true},
			},
		},
		{
			name: "Success: last-known-good keys until their hard validity ends",
			steps: []step{
				{at: 0, serve: a, kid: "a", key: keyA, wantFetches: 1},
				{at: time.Hour, serve: fail, kid: "a", key: keyA, wantFetches: 2},
				{at: time.Hour + 4*time.Minute, kid: "a", key: keyA, wantFetches: 2},
				{at: time.Hour + 5*time.Minute, kid: "a", key: keyA, wantFetches: 3},
				{at: time.Hour + 6*time.Minute, kid: "b", key: keyB, wantFetches: 3, wantKind: unavailable, wantRetry: true, wantErr: true},
				{at: 23*time.Hour + 50*time.Minute, kid: "a", key: keyA, wantFetches: 4},
				{at: 24 * time.Hour, kid: "a", key: keyA, wantFetches: 5, wantKind: unavailable, wantRetry: true, wantErr: true},
				{at: 24*time.Hour + time.Minute, kid: "a", key: keyA, wantFetches: 5, wantKind: unavailable, wantRetry: true, wantErr: true},
				{at: 24*time.Hour + 5*time.Minute, serve: a, kid: "a", key: keyA, wantFetches: 6},
			},
		},
		{
			name: "Success: a recovered refresh replaces last-known-good keys",
			steps: []step{
				{at: 0, serve: a, kid: "a", key: keyA, wantFetches: 1},
				{at: time.Hour, serve: fail, kid: "a", key: keyA, wantFetches: 2},
				{at: time.Hour + 5*time.Minute, serve: b, kid: "a", key: keyA, wantFetches: 3, wantKind: unauthenticated, wantErr: true},
				{at: time.Hour + 6*time.Minute, kid: "b", key: keyB, wantFetches: 3},
			},
		},
		{
			name: "Error: a failed refresh cannot decide an unknown key ID until a refresh succeeds",
			steps: []step{
				{at: 0, serve: a, kid: "a", key: keyA, wantFetches: 1},
				{at: 6 * time.Minute, serve: fail, kid: "b", key: keyB, wantFetches: 2, wantKind: unavailable, wantRetry: true, wantErr: true},
				{at: 6 * time.Minute, kid: "a", key: keyA, wantFetches: 2},
				{at: 7 * time.Minute, kid: "b", key: keyB, wantFetches: 2, wantKind: unavailable, wantRetry: true, wantErr: true},
				{at: 11 * time.Minute, serve: publish(pubKey("a", keyA), pubKey("b", keyB)), kid: "b", key: keyB, wantFetches: 3},
				{at: 12 * time.Minute, kid: "c", key: keyC, wantFetches: 3, wantKind: unauthenticated, wantErr: true},
			},
		},
		{
			name: "Error: failed fetches cool down",
			steps: []step{
				{at: 0, serve: fail, kid: "a", key: keyA, wantFetches: 1, wantKind: unavailable, wantRetry: true, wantErr: true},
				{at: 5*time.Minute - time.Second, kid: "a", key: keyA, wantFetches: 1, wantKind: unavailable, wantRetry: true, wantErr: true},
				{at: 5 * time.Minute, kid: "a", key: keyA, wantFetches: 2, wantKind: unavailable, wantRetry: true, wantErr: true},
				{at: 6 * time.Minute, serve: a, kid: "a", key: keyA, wantFetches: 2, wantKind: unavailable, wantRetry: true, wantErr: true},
				{at: 10 * time.Minute, kid: "a", key: keyA, wantFetches: 3},
			},
		},
	}
	for _, test := range tests {
		s, c := newServer(t), newClock()
		p := newProvider(t, s, c, v2)
		for i, st := range test.steps {
			if st.serve != nil {
				st.serve(s)
			}
			c.set(st.at)
			token := sign(t, jwt.SigningMethodRS256, st.key, map[string]any{"kid": st.kid}, claims(c.now(), issuerV2))
			got, err := p.Authenticate(t.Context(), bearer(token))
			switch {
			case (err != nil) != st.wantErr:
				t.Errorf("TestKeyCache(%s) step %d at %v: got err == %v, wantErr == %t", test.name, i, c.since(), err, st.wantErr)
			case err != nil:
				if k, permanent := kind(err); k != st.wantKind || permanent == st.wantRetry {
					t.Errorf("TestKeyCache(%s) step %d at %v: got kind %v permanent %t, want kind %v permanent %t", test.name, i, c.since(), k, permanent, st.wantKind, !st.wantRetry)
				}
			case got != principal:
				t.Errorf("TestKeyCache(%s) step %d at %v: got %v, want %v", test.name, i, c.since(), got, principal)
			}
			if n := s.count(discoveryV2); n != st.wantFetches {
				t.Errorf("TestKeyCache(%s) step %d at %v: got %d fetches, want %d", test.name, i, c.since(), n, st.wantFetches)
			}
		}
	}
}

// TestTrustIsolation steps one provider of two trusts whose key sets name different keys by the same key ID: each trust
// fetches only its own documents and verifies only with its own keys, and one trust's failed refresh and cooldown
// leave the other's keys and refreshes unaffected.
func TestTrustIsolation(t *testing.T) {
	t.Parallel()
	s, c := newServer(t), newClock()
	s.publish(discoveryV2, issuerV2, keysV2, pubKey("a", keyA))
	s.publish(discoveryV1, issuerV1, keysV1, pubKey("a", keyB))
	p := newProvider(t, s, c, v2, v1)
	fail := func(s *server) { s.set(keysV1, response{status: http.StatusInternalServerError}) }
	steps := []struct {
		name string
		at   time.Duration
		// serve, when set, changes what the server publishes before the step.
		serve func(*server)
		// v1 authenticates a token of the v1 trust rather than of the v2 trust.
		v1  bool
		key *rsa.PrivateKey

		// wantV2 and wantV1 are how many times each trust's discovery document and key set have been requested.
		wantV2, wantV1 int
		// wantErr is a permanent Unauthenticated rejection.
		wantErr bool
	}{
		{name: "Success: the v2 trust fetches its keys", key: keyA, wantV2: 1},
		{name: "Success: the v1 trust fetches its own key of the same key ID", v1: true, key: keyB, wantV2: 1, wantV1: 1},
		{name: "Error: the v2 trust rejects the v1 trust's key", key: keyB, wantV2: 1, wantV1: 1, wantErr: true},
		{name: "Error: the v1 trust rejects the v2 trust's key", v1: true, key: keyA, wantV2: 1, wantV1: 1, wantErr: true},
		{name: "Success: the v2 trust keeps its keys", key: keyA, wantV2: 1, wantV1: 1},
		{name: "Success: the v1 trust keeps its keys when its refresh fails", at: time.Hour, serve: fail, v1: true, key: keyB, wantV2: 1, wantV1: 2},
		{name: "Success: the v2 trust refreshes during the v1 trust's cooldown", at: time.Hour, key: keyA, wantV2: 2, wantV1: 2},
		{name: "Success: the v1 trust keeps its keys after the v2 trust refreshes", at: time.Hour + time.Minute, v1: true, key: keyB, wantV2: 2, wantV1: 2},
	}
	for _, st := range steps {
		if st.serve != nil {
			st.serve(s)
		}
		c.set(st.at)
		cl := claims(c.now(), issuerV2)
		if st.v1 {
			cl["iss"], cl["ver"] = issuerV1, "1.0"
		}
		got, err := p.Authenticate(t.Context(), bearer(sign(t, jwt.SigningMethodRS256, st.key, map[string]any{"kid": "a"}, cl)))
		switch {
		case (err != nil) != st.wantErr:
			t.Errorf("TestTrustIsolation(%s): got err == %v, wantErr == %t", st.name, err, st.wantErr)
		case err != nil:
			if k, permanent := kind(err); k != pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED || !permanent {
				t.Errorf("TestTrustIsolation(%s): got kind %v permanent %t, want a permanent rejection", st.name, k, permanent)
			}
		case got != principal:
			t.Errorf("TestTrustIsolation(%s): got %v, want %v", st.name, got, principal)
		}
		if d, k := s.count(discoveryV2), s.count(keysV2); d != st.wantV2 || k != st.wantV2 {
			t.Errorf("TestTrustIsolation(%s): the v2 trust made %d discovery and %d key set requests, want %d each", st.name, d, k, st.wantV2)
		}
		if d, k := s.count(discoveryV1), s.count(keysV1); d != st.wantV1 || k != st.wantV1 {
			t.Errorf("TestTrustIsolation(%s): the v1 trust made %d discovery and %d key set requests, want %d each", st.name, d, k, st.wantV1)
		}
	}
}

// TestSharedRefresh holds one refresh open while other callers wait on it. A waiter whose context ends returns its
// own cancellation at once, even the caller that started the refresh, and the refresh still completes for the rest;
// all of them, and a later refresh by a caller that saw only the initial state, cause one fetch. Callers are canceled
// or released only once each waits on the refresh in flight, and every wait is bounded.
func TestSharedRefresh(t *testing.T) {
	t.Parallel()
	const waiters = 8
	s, c := newServer(t), newClock()
	s.publish(discoveryV2, issuerV2, keysV2, pubKey("a", keyA))
	release := s.hold(t, keysV2)
	p := newProvider(t, s, c, v2)
	trusted, _ := p.trusts.Get(trustKey{issuer: issuerV2, tenant: tenant})
	initial := trusted.keys.Load()
	credential := bearer(sign(t, jwt.SigningMethodRS256, keyA, map[string]any{"kid": "a"}, claims(epoch, issuerV2)))

	// However the test ends, every caller is canceled and the refresh released, and the group is joined only once
	// every caller has returned: Group.Wait cannot be bounded.
	g := context.Pool(t.Context()).Group()
	var callers []*caller
	defer func() {
		for _, cl := range callers {
			cl.cancel()
		}
		release()
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		for _, cl := range callers {
			if _, r := chans.Get(ctx, cl.returned); r != chans.ResultClosed {
				t.Errorf("TestSharedRefresh: a caller did not return once canceled and released; not joining the callers")
				return
			}
		}
		if err := g.Wait(t.Context()); err != nil {
			t.Errorf("TestSharedRefresh: %v", err)
		}
	}()
	authenticate := func() *caller {
		cl := newCaller(t.Context())
		callers = append(callers, cl)
		g.Go(t.Context(), func(context.Context) error {
			defer close(cl.returned)
			cl.got, cl.err = p.Authenticate(cl, credential)
			return nil
		})
		return cl
	}

	first := authenticate()
	await(t, s.arrived, "TestSharedRefresh: the refresh did not request the key set")
	await(t, first.waiting, "TestSharedRefresh: the refreshing caller did not wait on its refresh")
	late := authenticate()
	await(t, late.waiting, "TestSharedRefresh: the waiting caller did not join the refresh")
	survivors := make([]*caller, waiters)
	for i := range survivors {
		survivors[i] = authenticate()
		await(t, survivors[i].waiting, "TestSharedRefresh: a waiter did not join the refresh")
	}

	first.cancel()
	late.cancel()
	for name, cl := range map[string]*caller{"refreshing caller": first, "waiting caller": late} {
		await(t, cl.returned, "TestSharedRefresh: canceled "+name+" did not return while the refresh was held")
		if k, permanent := kind(cl.err); cl.err == nil || k != pb.ErrorKind_ERROR_KIND_CANCELED || permanent {
			t.Errorf("TestSharedRefresh: canceled %s got err == %v kind %v permanent %t, want a retryable cancellation", name, cl.err, k, permanent)
		}
	}
	release()
	for _, cl := range survivors {
		await(t, cl.returned, "TestSharedRefresh: a waiter did not return once the refresh was released")
		if cl.err != nil || cl.got != principal {
			t.Errorf("TestSharedRefresh: a waiter got (%v, %v), want (%v, nil)", cl.got, cl.err, principal)
		}
	}

	// A caller that saw the initial state but asks for a refresh only now takes the refreshed state without a fetch.
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if got, err := p.refresh(ctx, trusted, initial); err != nil || got != trusted.keys.Load() {
		t.Errorf("TestSharedRefresh: a late refresh of the initial state got (%p, %v), want the current state %p", got, err, trusted.keys.Load())
	}
	if m, k := s.count(discoveryV2), s.count(keysV2); m != 1 || k != 1 {
		t.Errorf("TestSharedRefresh: got %d metadata and %d key set fetches, want one each", m, k)
	}
}

// caller is the context of one Authenticate call, which records when the call first waits on it. Authenticate first
// does so in Provider.refresh's chans.Get, which follows the DoChan that adds the call to the refresh in flight, so a
// closed waiting shows that the call is one of that refresh's waiters.
type caller struct {
	context.Context
	cancel context.CancelFunc
	once   sync.Once
	// waiting is closed by the first call of Done.
	waiting chan struct{}
	// returned is closed once Authenticate has returned got and err.
	returned chan struct{}
	got      model.Principal
	err      error
}

func newCaller(parent context.Context) *caller {
	c := &caller{waiting: make(chan struct{}), returned: make(chan struct{})}
	c.Context, c.cancel = context.WithCancel(parent)
	return c
}

func (c *caller) Done() <-chan struct{} {
	c.once.Do(func() { close(c.waiting) })
	return c.Context.Done()
}

// await waits up to 10 seconds for a value from ch or its close, failing the test with msg if neither comes.
func await[T any](t *testing.T, ch <-chan T, msg string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if _, r := chans.Get(ctx, ch); r == chans.ResultCtxDone {
		t.Fatal(msg)
	}
}

// authenticateLater starts p.Authenticate of credential in a group, under the new caller it returns. The test defers
// join, which cancels the caller and calls release, so no gate holds the call, and joins the group only once the call
// has returned within 10 seconds: Group.Wait cannot be bounded.
func authenticateLater(t *testing.T, p *Provider, credential auth.Credential, release func()) (*caller, func()) {
	t.Helper()
	cl := newCaller(t.Context())
	g := context.Pool(t.Context()).Group()
	g.Go(t.Context(), func(context.Context) error {
		defer close(cl.returned)
		cl.got, cl.err = p.Authenticate(cl, credential)
		return nil
	})
	return cl, func() {
		cl.cancel()
		release()
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		if _, r := chans.Get(ctx, cl.returned); r != chans.ResultClosed {
			t.Errorf("%s: a caller did not return once canceled and released; not joining it", t.Name())
			return
		}
		if err := g.Wait(t.Context()); err != nil {
			t.Errorf("%s: %v", t.Name(), err)
		}
	}
}

// rotate has a caller of key a store trusted's keys, fetched at epoch, then advances c past their cooldown and
// publishes key b beside key a. It returns the stored state, which is then due for a token of key b and may be
// refreshed.
func rotate(t *testing.T, s *server, c *clock, p *Provider, trusted *trust) *keySet {
	t.Helper()
	prior := trusted.keys.Load()
	credential := bearer(sign(t, jwt.SigningMethodRS256, keyA, map[string]any{"kid": "a"}, claims(epoch, issuerV2)))
	got, err := p.Authenticate(t.Context(), credential)
	stored := trusted.keys.Load()
	if d, k := s.count(discoveryV2), s.count(keysV2); err != nil || got != principal || stored == prior || d != 1 || k != 1 {
		t.Fatalf("%s: setup: a caller of key a got (%v, %v) with %d discovery and %d key set fetches, "+
			"want (%v, nil) and a new state of one fetch each", t.Name(), got, err, d, k, principal)
	}
	c.set(cooldown + time.Minute)
	s.publish(discoveryV2, issuerV2, keysV2, pubKey("a", keyA), pubKey("b", keyB))
	return stored
}

// rotated returns a credential of key b, the key rotate publishes, valid from before epoch until an hour after it.
func rotated(t *testing.T) auth.Credential {
	t.Helper()
	return bearer(sign(t, jwt.SigningMethodRS256, keyB, map[string]any{"kid": "b"}, claims(epoch, issuerV2)))
}

// TestDelayedRefresh delays a caller from its load of the initial cache state until another caller has stored keys,
// their cooldown has passed and a rotated key is published. The delayed caller's refresh returns that intervening
// state without a fetch; the caller must decide again on it, so it fetches the rotated key set and authenticates. The
// delay is the first clock reading, which waits holding no lock, so the other caller reads the clock meanwhile. Every
// wait is bounded.
func TestDelayedRefresh(t *testing.T) {
	t.Parallel()
	s, c := newServer(t), newClock()
	s.publish(discoveryV2, issuerV2, keysV2, pubKey("a", keyA))
	p := newProvider(t, s, c, v2)
	trusted, _ := p.trusts.Get(trustKey{issuer: issuerV2, tenant: tenant})

	// Provider.key first reads the clock right after it loads the cache state. That first reading takes the gate's only
	// token, closes loaded and waits for resume.
	gate, loaded, resume := make(chan struct{}, 1), make(chan struct{}), make(chan struct{})
	gate <- struct{}{}
	release := sync.OnceFunc(func() { close(resume) })
	bound, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	p.now = func() time.Time {
		if _, ok, _ := chans.TryGet(gate); ok {
			close(loaded)
			chans.Get(bound, resume)
		}
		return c.now()
	}
	delayed, join := authenticateLater(t, p, rotated(t), release)
	defer join()
	await(t, loaded, "TestDelayedRefresh: setup: the delayed caller did not load the cache state")
	rotate(t, s, c, p, trusted)

	release()
	await(t, delayed.returned, "TestDelayedRefresh: the delayed caller did not return once released")
	if delayed.err != nil || delayed.got != principal {
		k, permanent := kind(delayed.err)
		t.Errorf("TestDelayedRefresh: the delayed caller got (%v, %v) kind %v permanent %t, want (%v, nil)",
			delayed.got, delayed.err, k, permanent, principal)
	}
	if d, k := s.count(discoveryV2), s.count(keysV2); d != 2 || k != 2 {
		t.Errorf("TestDelayedRefresh: got %d discovery and %d key set fetches, want 2 each", d, k)
	}
}

// TestSharedStaleRefresh has a caller whose cache state is due for a rotated key, after its cooldown, join a held
// refresh that returns that same state without a fetch. The caller must decide again on the unchanged state it
// receives, so it fetches the rotated key set and authenticates. Every wait is bounded.
func TestSharedStaleRefresh(t *testing.T) {
	t.Parallel()
	s, c := newServer(t), newClock()
	s.publish(discoveryV2, issuerV2, keysV2, pubKey("a", keyA))
	p := newProvider(t, s, c, v2)
	trusted, _ := p.trusts.Get(trustKey{issuer: issuerV2, tenant: tenant})
	stored := rotate(t, s, c, p, trusted)

	// The held call stands for the refresh of a caller that loaded the initial state and was delayed until stored was
	// current, as in TestDelayedRefresh: refresh's call then finds the state changed and returns the current state
	// without a fetch. It is registered through the provider's own Flight, so a caller that refreshes now joins it.
	hold := make(chan struct{})
	release := sync.OnceFunc(func() { close(hold) })
	bound, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	held := p.flight.DoChan(bound, trusted, func() (*keySet, error) {
		chans.Get(bound, hold)
		return trusted.keys.Load(), nil
	})
	waiter, join := authenticateLater(t, p, rotated(t), release)
	defer join()
	await(t, waiter.waiting, "TestSharedStaleRefresh: setup: the caller did not join the held refresh")

	release()
	if r, res := chans.Get(bound, held); res != chans.ResultOK || r.Err != nil || r.Val != stored || !r.Shared {
		t.Fatalf("TestSharedStaleRefresh: setup: the held refresh returned (%p, %v) shared %t, want the caller's own state %p, shared",
			r.Val, r.Err, r.Shared, stored)
	}
	await(t, waiter.returned, "TestSharedStaleRefresh: the caller did not return once the held refresh was released")
	if waiter.err != nil || waiter.got != principal {
		k, permanent := kind(waiter.err)
		t.Errorf("TestSharedStaleRefresh: the caller got (%v, %v) kind %v permanent %t, want (%v, nil)",
			waiter.got, waiter.err, k, permanent, principal)
	}
	if d, k := s.count(discoveryV2), s.count(keysV2); d != 2 || k != 2 {
		t.Errorf("TestSharedStaleRefresh: got %d discovery and %d key set fetches, want 2 each", d, k)
	}
}

// TestRefreshDeadline holds a key set request open: the refresh ends at its own deadline, well before the caller's, and
// is a retryable unavailability. A refresh bounded only by the caller would instead end the call at the caller's
// deadline, a different error.
func TestRefreshDeadline(t *testing.T) {
	t.Parallel()
	s, c := newServer(t), newClock()
	s.publish(discoveryV2, issuerV2, keysV2, pubKey("a", keyA))
	s.hold(t, keysV2)
	p := newProvider(t, s, c, v2)
	p.timeout = 100 * time.Millisecond

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	_, err := p.Authenticate(ctx, bearer(sign(t, jwt.SigningMethodRS256, keyA, map[string]any{"kid": "a"}, claims(epoch, issuerV2))))
	if k, permanent := kind(err); err == nil || k != pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE || permanent {
		t.Errorf("TestRefreshDeadline: got err == %v kind %v permanent %t, want a retryable unavailability", err, k, permanent)
	}
}

// TestNoSecrets runs alone, with the process logger captured: neither logs nor errors of accepted, rejected and
// last-known-good authentications include the token or a claim value, and a failed request for a key set URL whose
// query carries a secret logs neither the URL nor the transport's error text.
func TestNoSecrets(t *testing.T) {
	var logs bytes.Buffer
	prior := baselog.Default()
	baselog.Set(slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { baselog.Set(prior) })

	const marker = "c1a1m5ecre7"
	s, c := newServer(t), newClock()
	s.publish(discoveryV2, issuerV2, keysV2, pubKey("a", keyA))
	p := newProvider(t, s, c, v2)
	token := func(edit func(jwt.MapClaims)) string {
		cl := claims(c.now(), issuerV2)
		cl["xms_"+marker] = marker
		if edit != nil {
			edit(cl)
		}
		return sign(t, jwt.SigningMethodRS256, keyA, map[string]any{"kid": "a"}, cl)
	}
	var tokens []string
	var errs []error
	try := func(tok string) {
		tokens = append(tokens, tok)
		if _, err := p.Authenticate(t.Context(), bearer(tok)); err != nil {
			errs = append(errs, err)
		}
	}
	try(token(nil))
	try(token(func(cl jwt.MapClaims) { cl["scp"] = marker }))
	try(token(func(cl jwt.MapClaims) { cl["aud"] = marker }))
	try(token(func(cl jwt.MapClaims) { cl["oid"] = marker }))
	try(token(func(cl jwt.MapClaims) { cl["iss"] = "https://" + marker + ".example.com/" }))
	c.set(time.Hour)
	s.set(keysV2, response{status: http.StatusInternalServerError})
	try(token(nil))
	c.set(25 * time.Hour)
	try(token(nil))
	c.set(26 * time.Hour)
	s.set(discoveryV2, response{body: metadata(issuerV2, keysV2+"?sig="+marker)})
	s.set(keysV2, response{abort: true})
	try(token(nil))

	if len(errs) != 6 {
		t.Errorf("TestNoSecrets: got %d errors, want 6", len(errs))
	}
	if !strings.Contains(logs.String(), `"level":"WARN"`) {
		t.Errorf("TestNoSecrets: the failed refreshes were not logged as warnings: %s", logs.String())
	}
	texts := []string{logs.String()}
	for _, err := range errs {
		texts = append(texts, err.Error())
	}
	for _, text := range texts {
		if strings.Contains(text, marker) {
			t.Errorf("TestNoSecrets: %q includes a claim value", text)
		}
		for _, tok := range tokens {
			for _, part := range strings.Split(tok, ".") {
				if strings.Contains(text, part) {
					t.Errorf("TestNoSecrets: %q includes a token segment", text)
				}
			}
		}
	}
}
