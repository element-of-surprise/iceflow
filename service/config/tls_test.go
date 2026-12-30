package config

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/gostdlib/base/values/sizes"
	"google.golang.org/grpc/test/bufconn"
)

// TestLoadTLS covers the certificate, private key and client CA files that LoadTLS accepts, including files that the
// native standard-library PEM parsers accept without validating every block, and those it refuses with no
// configuration. For the invalid paths, which the operating system would also reject, the refusal must come from
// LoadTLS's own path checks, so it carries no failed open's native *os.PathError; for the missing files, the refusal
// must keep that failed-open cause.
func TestLoadTLS(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	server, other := newIdentity(t, tlsHost, nil, x509.ExtKeyUsageServerAuth), newIdentity(t, tlsHost, nil, x509.ExtKeyUsageServerAuth)
	ca, ca2 := newIdentity(t, "ca.iceflow.test", nil), newIdentity(t, "ca2.iceflow.test", nil)
	certPEM, keyPEM, caPEM := server.certPEM(), server.keyPEM(t), ca.certPEM()
	// skipped holds only what x509.CertPool.AppendCertsFromPEM skips: text outside any block, a block of another type,
	// a CERTIFICATE block with a header and a CERTIFICATE block that does not parse.
	skipped := slices.Concat([]byte("text outside any block\n"), keyPEM,
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Headers: map[string]string{"Comment": "skipped"}, Bytes: ca2.cert.Raw}),
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: []byte("not DER")}),
	)
	// p256 is the named-curve OID that an EC PARAMETERS block holds for P-256.
	p256 := []byte{0x06, 0x08, 0x2a, 0x86, 0x48, 0xce, 0x3d, 0x03, 0x01, 0x07}
	note := pem.EncodeToMemory(&pem.Block{Type: "NOTE", Bytes: []byte("skipped")})
	files := map[string][]byte{
		"cert.pem":        certPEM,
		"key.pem":         keyPEM,
		"bundle.pem":      slices.Concat(caPEM, ca2.certPEM()),
		"native-cert.pem": slices.Concat([]byte("preamble\n"), note, certPEM),
		"native-key.pem":  slices.Concat(pem.EncodeToMemory(&pem.Block{Type: "EC PARAMETERS", Bytes: p256}), keyPEM),
		"native-ca.pem":   slices.Concat(skipped, caPEM),
		"skipped-ca.pem":  skipped,
		"exact-cert.pem":  pad(certPEM, materialLimit),
		"exact-key.pem":   pad(keyPEM, materialLimit),
		"exact-ca.pem":    pad(caPEM, materialLimit),
		"over-cert.pem":   pad(certPEM, materialLimit+1),
		"over-key.pem":    pad(keyPEM, materialLimit+1),
		"over-ca.pem":     pad(caPEM, materialLimit+1),
		"plain.pem":       []byte("not PEM\n"),
		"bad-cert.pem":    pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: []byte("not DER")}),
		"bad-key.pem":     pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: []byte("not DER")}),
		"other-key.pem":   other.keyPEM(t),
	}
	var err error
	for name, data := range files {
		err = errors.Join(err, os.WriteFile(filepath.Join(dir, name), data, 0o600))
	}
	if err = errors.Join(err, os.Symlink("cert.pem", filepath.Join(dir, "link.pem"))); err != nil {
		t.Fatalf("TestLoadTLS: creating fixtures: %v", err)
	}
	path := func(name string) string { return filepath.Join(dir, name) }
	cert, key := path("cert.pem"), path("key.pem")

	tests := []struct {
		name          string
		cert, key, ca string
		canceled      bool
		wantCAs       []*x509.Certificate
		wantPathErr   bool
		wantErr       bool
	}{
		{name: "Success: server authentication without a client CA file", cert: cert, key: key},
		{
			name: "Success: a client CA bundle", cert: cert, key: key, ca: path("bundle.pem"),
			wantCAs: []*x509.Certificate{ca.cert, ca2.cert},
		},
		{
			name: "Success: blocks the native parser skips around the certificate and private key",
			cert: path("native-cert.pem"), key: path("native-key.pem"),
		},
		{
			name: "Success: a client CA file the native parser accepts for one certificate, skipping the other blocks",
			cert: cert, key: key, ca: path("native-ca.pem"), wantCAs: []*x509.Certificate{ca.cert},
		},
		{
			name: "Success: files of exactly the limit", cert: path("exact-cert.pem"), key: path("exact-key.pem"), ca: path("exact-ca.pem"),
			wantCAs: []*x509.Certificate{ca.cert},
		},
		{name: "Success: a symbolic link to the certificate file", cert: path("link.pem"), key: key},
		{name: "Error: an empty certificate path", key: key, wantErr: true},
		{name: "Error: an empty private key path", cert: cert, wantErr: true},
		{name: "Error: a certificate path with a NUL byte", cert: path("cert\x00.pem"), key: key, wantErr: true},
		{name: "Error: a client CA path that is not UTF-8", cert: cert, key: key, ca: path("ca\xff.pem"), wantErr: true},
		{name: "Error: a missing certificate file", cert: path("missing.pem"), key: key, wantPathErr: true, wantErr: true},
		{name: "Error: a private key path that names a directory", cert: cert, key: dir, wantErr: true},
		{name: "Error: a missing client CA file", cert: cert, key: key, ca: path("missing.pem"), wantPathErr: true, wantErr: true},
		{name: "Error: a certificate file without PEM", cert: path("plain.pem"), key: key, wantErr: true},
		{name: "Error: a certificate that does not parse", cert: path("bad-cert.pem"), key: key, wantErr: true},
		{name: "Error: a private key that does not parse", cert: cert, key: path("bad-key.pem"), wantErr: true},
		{name: "Error: a private key that does not match the certificate", cert: cert, key: path("other-key.pem"), wantErr: true},
		{name: "Error: a client CA file whose every block is skipped", cert: cert, key: key, ca: path("skipped-ca.pem"), wantErr: true},
		{name: "Error: a certificate file one byte over the limit", cert: path("over-cert.pem"), key: key, wantErr: true},
		{name: "Error: a private key file one byte over the limit", cert: cert, key: path("over-key.pem"), wantErr: true},
		{name: "Error: a client CA file one byte over the limit", cert: cert, key: key, ca: path("over-ca.pem"), wantErr: true},
		{name: "Error: a canceled context", cert: cert, key: key, canceled: true, wantErr: true},
	}
	for _, test := range tests {
		ctx := t.Context()
		if test.canceled {
			canceled, cancel := context.WithCancel(ctx)
			cancel()
			ctx = canceled
		}
		c := Config{CertificateFile: test.cert, PrivateKeyFile: test.key, ClientCAFile: test.ca}
		got, err := LoadTLS(ctx, c.Immutable())
		switch {
		case (err != nil) != test.wantErr:
			t.Errorf("TestLoadTLS(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		case err != nil:
			if got != nil {
				t.Errorf("TestLoadTLS(%s): got a configuration with err == %v, want nil", test.name, err)
			}
			// This guards the fixture, as TestLoadTLSHandshake's alert checks do; no caller branches on it. wantPathErr
			// is whether the error carries the native *os.PathError of an attempted open, which shows that LoadTLS
			// tried to open a file. Each invalid path in the table would also fail to open, so its error has none only
			// if LoadTLS's own path checks refused it first, while a missing file keeps the failed open's cause.
			pathErr, ok := errors.AsType[*os.PathError](err)
			if opened := ok && pathErr.Op == "open"; opened != test.wantPathErr {
				t.Errorf("TestLoadTLS(%s): got err == %v, want an attempted open's *os.PathError == %t",
					test.name, err, test.wantPathErr)
			}
		default:
			if err := checkLoaded(got, server, test.wantCAs); err != nil {
				t.Errorf("TestLoadTLS(%s): %v", test.name, err)
			}
		}
	}
}

// TestLoadTLSOwnership shows that each call returns a configuration whose certificate, private key and pool no other
// call shares, and that LoadTLS reads the files again on each call rather than caching or watching them: a process
// that restarts after its files change loads the new material, while what an earlier call returned keeps the old.
func TestLoadTLSOwnership(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	first, firstCA := newIdentity(t, tlsHost, nil, x509.ExtKeyUsageServerAuth), newIdentity(t, "ca.iceflow.test", nil)
	cfg := writeMaterial(t, dir, first, firstCA)
	changed, errChanged := LoadTLS(t.Context(), cfg)
	kept, errKept := LoadTLS(t.Context(), cfg)
	if err := errors.Join(errChanged, errKept); err != nil {
		t.Fatalf("TestLoadTLSOwnership: %v", err)
	}
	if changed.Certificates[0].PrivateKey == kept.Certificates[0].PrivateKey {
		t.Errorf("TestLoadTLSOwnership: two calls returned the same private key")
	}
	changed.MinVersion = tls.VersionTLS13
	changed.Certificates[0].Certificate[0][0] ^= 0xff
	changed.ClientCAs.AddCert(newIdentity(t, "stranger.iceflow.test", nil).cert)
	if err := checkLoaded(kept, first, []*x509.Certificate{firstCA.cert}); err != nil {
		t.Errorf("TestLoadTLSOwnership: after another call's result changed: %v", err)
	}

	second, secondCA := newIdentity(t, tlsHost, nil, x509.ExtKeyUsageServerAuth), newIdentity(t, "ca.iceflow.test", nil)
	writeMaterial(t, dir, second, secondCA)
	reloaded, err := LoadTLS(t.Context(), cfg)
	if err != nil {
		t.Fatalf("TestLoadTLSOwnership: after the files changed: %v", err)
	}
	if err := checkLoaded(reloaded, second, []*x509.Certificate{secondCA.cert}); err != nil {
		t.Errorf("TestLoadTLSOwnership: loading after the files changed: %v", err)
	}
	if err := checkLoaded(kept, first, []*x509.Certificate{firstCA.cert}); err != nil {
		t.Errorf("TestLoadTLSOwnership: an earlier result after the files changed: %v", err)
	}
}

// TestLoadTLSHandshake runs TLS handshakes over in-memory connections against configurations that LoadTLS loaded.
// Without a client CA file the server authenticates only itself; with one it requires a client certificate that
// verifies against the file's certificates, under both TLS 1.2 and TLS 1.3. A leaf signed by an intermediate needs
// the intermediate in the presented chain. Either configuration refuses a client that offers only versions below TLS 1.2.
func TestLoadTLSHandshake(t *testing.T) {
	t.Parallel()
	server, ca := newIdentity(t, tlsHost, nil, x509.ExtKeyUsageServerAuth), newIdentity(t, "ca.iceflow.test", nil)
	// rogue has ca's name but its own key. A client therefore offers the certificate that rogue issues, as one that
	// ca issued, and the server must refuse it when verifying it.
	rogue := newIdentity(t, "ca.iceflow.test", nil)
	trusted := newIdentity(t, "client.iceflow.test", ca, x509.ExtKeyUsageClientAuth)
	untrusted := newIdentity(t, "client.iceflow.test", rogue, x509.ExtKeyUsageClientAuth)
	issuer := newIdentity(t, "issuer.iceflow.test", ca)
	delegated := newIdentity(t, "client.iceflow.test", issuer, x509.ExtKeyUsageClientAuth)
	plain, errPlain := LoadTLS(t.Context(), writeMaterial(t, t.TempDir(), server, nil))
	mutual, errMutual := LoadTLS(t.Context(), writeMaterial(t, t.TempDir(), server, ca))
	if err := errors.Join(errPlain, errMutual); err != nil {
		t.Fatalf("TestLoadTLSHandshake: %v", err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(server.cert)

	tests := []struct {
		name       string
		mutual     bool
		client     *identity
		sendIssuer bool
		min, max   uint16
		refused    bool
		wantErr    bool
	}{
		{name: "Success: server authentication over TLS 1.2", min: tls.VersionTLS12, max: tls.VersionTLS12},
		{name: "Success: server authentication over TLS 1.3", min: tls.VersionTLS13, max: tls.VersionTLS13},
		{name: "Success: a client that also offers TLS 1.0 and 1.1 negotiates TLS 1.2", min: tls.VersionTLS10, max: tls.VersionTLS12},
		{
			name: "Success: a trusted client certificate over TLS 1.2", mutual: true, client: trusted, min: tls.VersionTLS12,
			max: tls.VersionTLS12,
		},
		{
			name: "Success: a trusted client certificate over TLS 1.3", mutual: true, client: trusted, min: tls.VersionTLS13,
			max: tls.VersionTLS13,
		},
		{name: "Success: client supplies its intermediate over TLS 1.2", mutual: true, client: delegated,
			sendIssuer: true, min: tls.VersionTLS12, max: tls.VersionTLS12},
		{name: "Error: client omits its intermediate over TLS 1.2", mutual: true, client: delegated,
			min: tls.VersionTLS12, max: tls.VersionTLS12, refused: true, wantErr: true},
		{name: "Success: client supplies its intermediate over TLS 1.3", mutual: true, client: delegated,
			sendIssuer: true, min: tls.VersionTLS13, max: tls.VersionTLS13},
		{name: "Error: client omits its intermediate over TLS 1.3", mutual: true, client: delegated,
			min: tls.VersionTLS13, max: tls.VersionTLS13, refused: true, wantErr: true},
		{name: "Error: no client certificate over TLS 1.2", mutual: true, min: tls.VersionTLS12, max: tls.VersionTLS12, wantErr: true},
		{name: "Error: no client certificate over TLS 1.3", mutual: true, min: tls.VersionTLS13, max: tls.VersionTLS13, wantErr: true},
		{
			name: "Error: an untrusted client certificate over TLS 1.2", mutual: true, client: untrusted, min: tls.VersionTLS12,
			max: tls.VersionTLS12, refused: true, wantErr: true,
		},
		{
			name: "Error: an untrusted client certificate over TLS 1.3", mutual: true, client: untrusted, min: tls.VersionTLS13,
			max: tls.VersionTLS13, refused: true, wantErr: true,
		},
		{name: "Error: a client that offers only TLS 1.0 and 1.1", min: tls.VersionTLS10, max: tls.VersionTLS11, wantErr: true},
		{
			name: "Error: a client that offers only TLS 1.0 and 1.1 to a server requiring client certificates", mutual: true,
			client: trusted, min: tls.VersionTLS10, max: tls.VersionTLS11, wantErr: true,
		},
	}
	for _, test := range tests {
		security := plain
		if test.mutual {
			security = mutual
		}
		client := &tls.Config{RootCAs: roots, ServerName: tlsHost, MinVersion: test.min, MaxVersion: test.max}
		if test.client == delegated {
			// Present the same leaf even when its incomplete chain would make automatic client selection skip it.
			pair := delegated.pair()
			if test.sendIssuer {
				pair.Certificate = append(pair.Certificate, issuer.cert.Raw)
			}
			client.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return &pair, nil }
		} else if test.client != nil {
			client.Certificates = []tls.Certificate{test.client.pair()}
		}
		srv, cli := handshake(t, security, client)
		if (srv.err != nil || cli.err != nil) != test.wantErr {
			t.Errorf("TestLoadTLSHandshake(%s): got server err == %v, client err == %v, wantErr == %t",
				test.name, srv.err, cli.err, test.wantErr)
			continue
		}
		if test.wantErr {
			// A remote error is the alert that the server sent as it refused. It shows that the server, having read
			// what the client sent, refused the connection, rather than that the client gave up by itself.
			if op, ok := errors.AsType[*net.OpError](cli.err); srv.err == nil || !ok || op.Op != "remote error" {
				t.Errorf("TestLoadTLSHandshake(%s): got server err == %v, client err == %v, want the server to refuse with an alert",
					test.name, srv.err, cli.err)
			}
			// This guards the fixture: the server received the client's certificate and refused it when verifying it,
			// which a client that sent no certificate would not show.
			if test.refused {
				refusal, ok := errors.AsType[*tls.CertificateVerificationError](srv.err)
				if !ok || len(refusal.UnverifiedCertificates) == 0 || !refusal.UnverifiedCertificates[0].Equal(test.client.cert) {
					t.Errorf("TestLoadTLSHandshake(%s): got server err == %v, want it to refuse the client's certificate",
						test.name, srv.err)
				}
				if test.client == delegated {
					if _, ok := errors.AsType[x509.UnknownAuthorityError](srv.err); !ok {
						t.Errorf("%s: missing intermediate did not cause an unknown authority error: %v", test.name, srv.err)
					}
				}
			}
			continue
		}
		if srv.state.Version != test.max {
			t.Errorf("TestLoadTLSHandshake(%s): got version %#x, want %#x", test.name, srv.state.Version, test.max)
		}
		if test.client != nil {
			chains := srv.state.VerifiedChains
			if len(chains) == 0 || !chains[0][0].Equal(test.client.cert) || !chains[0][len(chains[0])-1].Equal(ca.cert) {
				t.Errorf("TestLoadTLSHandshake(%s): got verified chains %v, want the client's certificate verified by the CA",
					test.name, chains)
			} else if test.sendIssuer && (len(chains[0]) != 3 || !chains[0][1].Equal(issuer.cert)) {
				t.Errorf("%s: verified chain does not contain exactly the leaf, intermediate and configured root", test.name)
			}
		}
	}
}

// tlsHost is the server name of the test servers' certificates.
const tlsHost = "iceflow.test"

// identity is a certificate and its private key, made by newIdentity.
type identity struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
}

// newIdentity returns a new P-256 identity whose certificate is named name and is valid from an hour before now until
// an hour after. With usages it is a leaf certificate for name with those extended key usages; without, it is a CA
// certificate. parent issues it, or it issues itself if parent is nil.
func newIdentity(t *testing.T, name string, parent *identity, usages ...x509.ExtKeyUsage) *identity {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("newIdentity(%s): %v", name, err)
	}
	template := &x509.Certificate{
		Subject: pkix.Name{CommonName: name}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: usages,
	}
	if len(usages) == 0 {
		template.IsCA, template.BasicConstraintsValid = true, true
		template.KeyUsage |= x509.KeyUsageCertSign
	} else {
		template.DNSNames = []string{name}
	}
	issuer, signer := template, key
	if parent != nil {
		issuer, signer = parent.cert, parent.key
	}
	der, err := x509.CreateCertificate(rand.Reader, template, issuer, &key.PublicKey, signer)
	if err != nil {
		t.Fatalf("newIdentity(%s): %v", name, err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("newIdentity(%s): %v", name, err)
	}
	return &identity{cert: cert, key: key}
}

// certPEM returns id's certificate as a PEM CERTIFICATE block.
func (id *identity) certPEM() []byte {
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: id.cert.Raw})
}

// keyPEM returns id's private key as a PEM PKCS #8 PRIVATE KEY block.
func (id *identity) keyPEM(t *testing.T) []byte {
	t.Helper()
	der, err := x509.MarshalPKCS8PrivateKey(id.key)
	if err != nil {
		t.Fatalf("keyPEM: %v", err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})
}

// pair returns id as a TLS certificate whose chain is id's certificate alone.
func (id *identity) pair() tls.Certificate {
	return tls.Certificate{Certificate: [][]byte{id.cert.Raw}, PrivateKey: id.key, Leaf: id.cert}
}

// pad returns a copy of data followed by newlines, which the PEM parsers ignore, to make it size bytes long. size must
// not be less than len(data).
func pad(data []byte, size int) []byte {
	return append(bytes.Clone(data), bytes.Repeat([]byte{'\n'}, size-len(data))...)
}

// writeMaterial writes leaf's certificate and private key to cert.pem and key.pem in dir and, unless ca is nil, ca's
// certificate to ca.pem, replacing earlier files, and returns a configuration that names them.
func writeMaterial(t *testing.T, dir string, leaf, ca *identity) ImConfig {
	t.Helper()
	c := Config{CertificateFile: filepath.Join(dir, "cert.pem"), PrivateKeyFile: filepath.Join(dir, "key.pem")}
	err := errors.Join(os.WriteFile(c.CertificateFile, leaf.certPEM(), 0o600), os.WriteFile(c.PrivateKeyFile, leaf.keyPEM(t), 0o600))
	if ca != nil {
		c.ClientCAFile = filepath.Join(dir, "ca.pem")
		err = errors.Join(err, os.WriteFile(c.ClientCAFile, ca.certPEM(), 0o600))
	}
	if err != nil {
		t.Fatalf("writeMaterial: %v", err)
	}
	return c.Immutable()
}

// checkLoaded returns an error unless got is the configuration that LoadTLS returns for leaf's certificate and private
// key: TLS 1.2 or later and, if cas is empty, no client certificates, or else client certificates that must verify
// against exactly cas.
func checkLoaded(got *tls.Config, leaf *identity, cas []*x509.Certificate) error {
	if got == nil {
		return errors.New("no configuration")
	}
	if got.MinVersion != tls.VersionTLS12 {
		return fmt.Errorf("got MinVersion %#x, want TLS 1.2", got.MinVersion)
	}
	if len(got.Certificates) != 1 {
		return fmt.Errorf("got %d certificates, want 1", len(got.Certificates))
	}
	pair := got.Certificates[0]
	key, _ := pair.PrivateKey.(*ecdsa.PrivateKey)
	sameKey := key != nil && key.Equal(leaf.key)
	if len(pair.Certificate) != 1 || !bytes.Equal(pair.Certificate[0], leaf.cert.Raw) || !pair.Leaf.Equal(leaf.cert) || !sameKey {
		return errors.New("got a certificate or private key other than the leaf's")
	}
	if len(cas) == 0 {
		if got.ClientAuth != tls.NoClientCert || got.ClientCAs != nil {
			return fmt.Errorf("got client authentication %v, want none", got.ClientAuth)
		}
		return nil
	}
	want := x509.NewCertPool()
	for _, ca := range cas {
		want.AddCert(ca)
	}
	if got.ClientAuth != tls.RequireAndVerifyClientCert || !got.ClientCAs.Equal(want) {
		return fmt.Errorf("got client authentication %v, want client certificates verified against exactly the CAs", got.ClientAuth)
	}
	return nil
}

// side is what one end of a handshake observed: the connection state once its handshake completed, and the first
// error it met.
type side struct {
	state tls.ConnectionState
	err   error
}

// handshake runs a TLS handshake between a server using server and a client using client over an in-memory
// connection, within 10 seconds, and returns what each end observed. An end whose handshake completes then exchanges
// one byte, which the server writes and the client reads, so a TLS 1.3 client, whose handshake can complete before
// the server has verified its certificate, observes the server's refusal too. Only the underlying connections are
// closed, never the TLS connections, so neither end writes a close_notify that the other must read. The server runs
// on a group of the default pool, which handshake joins before it returns.
func handshake(t *testing.T, server, client *tls.Config) (srv, cli side) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	lis := bufconn.Listen(64 * sizes.KiB)
	g := context.Pool(ctx).Default().Group()
	// The group runs a function only if the context passed with it is live. The server's is never canceled, so the
	// server always runs, and closes its end, even after ctx expires: the listener and ctx's deadline bound it.
	g.Go(context.WithoutCancel(ctx), func(context.Context) error {
		srv = serve(ctx, lis, server)
		return nil
	})
	cli = dial(ctx, lis, client)
	// This ends an Accept that no dial will satisfy, as when the client could not dial.
	lis.Close()
	if err := g.Wait(context.Background()); err != nil {
		t.Errorf("handshake: joining the server: %v", err)
	}
	return srv, cli
}

// serve accepts one connection from lis and runs the server end of a handshake on it with config until ctx's
// deadline, then writes one byte if the handshake completed. It closes the connection before it returns.
func serve(ctx context.Context, lis *bufconn.Listener, config *tls.Config) side {
	raw, err := lis.Accept()
	if err != nil {
		return side{err: err}
	}
	defer raw.Close()
	deadline, _ := ctx.Deadline()
	if err := raw.SetDeadline(deadline); err != nil {
		return side{err: err}
	}
	conn := tls.Server(raw, config)
	if err := conn.HandshakeContext(ctx); err != nil {
		return side{err: err}
	}
	_, err = conn.Write([]byte{1})
	return side{state: conn.ConnectionState(), err: err}
}

// dial connects to lis and runs the client end of a handshake on it with config until ctx's deadline, then reads the
// byte the server writes if the handshake completed. It closes the connection before it returns.
func dial(ctx context.Context, lis *bufconn.Listener, config *tls.Config) side {
	raw, err := lis.DialContext(ctx)
	if err != nil {
		return side{err: err}
	}
	defer raw.Close()
	deadline, _ := ctx.Deadline()
	if err := raw.SetDeadline(deadline); err != nil {
		return side{err: err}
	}
	conn := tls.Client(raw, config)
	if err := conn.HandshakeContext(ctx); err != nil {
		return side{err: err}
	}
	_, err = io.ReadFull(conn, make([]byte, 1))
	return side{state: conn.ConnectionState(), err: err}
}
