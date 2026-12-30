package config

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/catalog/signature"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/gostdlib/base/values/immutable"
)

// newTrustRoot returns a fresh Ed25519 key pair and its public key as the PUBLIC KEY PEM block LoadSignatures reads.
func newTrustRoot(t *testing.T) (ed25519.PublicKey, ed25519.PrivateKey, []byte) {
	t.Helper()
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("newTrustRoot: %v", err)
	}
	return public, private, publicPEM(t, public)
}

// publicPEM returns key's PKIX encoding as a PUBLIC KEY PEM block.
func publicPEM(t *testing.T, key any) []byte {
	t.Helper()
	der, err := x509.MarshalPKIXPublicKey(key)
	if err != nil {
		t.Fatalf("publicPEM: %v", err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der})
}

// writeFiles writes each of files to its name in dir, failing the test on any error.
func writeFiles(t *testing.T, dir string, files map[string][]byte) {
	t.Helper()
	var err error
	for name, data := range files {
		err = errors.Join(err, os.WriteFile(filepath.Join(dir, name), data, 0o600))
	}
	if err != nil {
		t.Fatalf("writeFiles: %v", err)
	}
}

// TestLoadSignatures covers the trust root files LoadSignatures accepts and refuses. goinit.start returns its error
// through service.New unchanged, so a refused file must be a permanent invalid argument while a missing file and a
// done context keep their own retryable types. For the invalid paths, which the operating system would also reject,
// the refusal must come from the path checks of every trust root before any file is opened, so it carries no failed
// open's native *os.PathError.
func TestLoadSignatures(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	first, firstPrivate, firstPEM := newTrustRoot(t)
	second, _, secondPEM := newTrustRoot(t)
	firstDER, err := x509.MarshalPKIXPublicKey(first)
	if err != nil {
		t.Fatalf("TestLoadSignatures: %v", err)
	}
	ecKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("TestLoadSignatures: %v", err)
	}
	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("TestLoadSignatures: %v", err)
	}
	privateDER, err := x509.MarshalPKCS8PrivateKey(firstPrivate)
	if err != nil {
		t.Fatalf("TestLoadSignatures: %v", err)
	}
	cert := newIdentity(t, "root.iceflow.test", nil)
	writeFiles(t, dir, map[string][]byte{
		"first.pem":         firstPEM,
		"second.pem":        secondPEM,
		"spaced.pem":        bytes.Join([][]byte{[]byte(" \t\r\n"), bytes.ReplaceAll(firstPEM, []byte("\n"), []byte("\r\n")), []byte("\r\n\t ")}, nil),
		"no-newline.pem":    bytes.TrimRight(firstPEM, "\n"),
		"exact.pem":         pad(firstPEM, materialLimit),
		"over.pem":          pad(firstPEM, materialLimit+1),
		"empty.pem":         nil,
		"blank.pem":         []byte(" \n\t\r\n"),
		"plain.pem":         []byte("not PEM\n"),
		"preamble.pem":      append([]byte("trust root\n"), firstPEM...),
		"bom.pem":           append([]byte("\xef\xbb\xbf"), firstPEM...),
		"form-feed.pem":     append([]byte("\f"), firstPEM...),
		"trailer.pem":       append(bytes.Clone(firstPEM), "end\n"...),
		"two.pem":           append(bytes.Clone(firstPEM), secondPEM...),
		"repeated.pem":      append(bytes.Clone(firstPEM), firstPEM...),
		"key-then-cert.pem": append(bytes.Clone(firstPEM), cert.certPEM()...),
		"cert-then-key.pem": append(cert.certPEM(), firstPEM...),
		"certificate.pem":   cert.certPEM(),
		"private.pem":       pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: privateDER}),
		"private-typed.pem": pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: privateDER}),
		"cert-typed.pem":    pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: cert.cert.Raw}),
		"ed25519-typed.pem": pem.EncodeToMemory(&pem.Block{Type: "ED25519 PUBLIC KEY", Bytes: firstDER}),
		"headers.pem":       pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Headers: map[string]string{"Comment": "root"}, Bytes: firstDER}),
		"raw.pem":           pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: first}),
		"no-bytes.pem":      pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY"}),
		"ecdsa.pem":         publicPEM(t, &ecKey.PublicKey),
		"rsa.pem":           publicPEM(t, &rsaKey.PublicKey),
	})
	if err := os.Symlink("first.pem", filepath.Join(dir, "link.pem")); err != nil {
		t.Fatalf("TestLoadSignatures: %v", err)
	}
	path := func(name string) string { return filepath.Join(dir, name) }

	tests := []struct {
		name        string
		roots       []string
		canceled    bool
		want        []ed25519.PublicKey
		errType     errors.Type // the type of a wanted error that is not a permanent invalid argument
		wantPathErr bool
		wantErr     bool
	}{
		{name: "Success: no trust roots"},
		{name: "Success: keys in trust root order", roots: []string{path("second.pem"), path("first.pem")}, want: []ed25519.PublicKey{second, first}},
		{name: "Success: ASCII whitespace and CRLF line endings around the block", roots: []string{path("spaced.pem")}, want: []ed25519.PublicKey{first}},
		{name: "Success: a block without a final newline", roots: []string{path("no-newline.pem")}, want: []ed25519.PublicKey{first}},
		{name: "Success: a file of exactly the limit", roots: []string{path("exact.pem")}, want: []ed25519.PublicKey{first}},
		{name: "Success: a symbolic link to a trust root", roots: []string{path("link.pem")}, want: []ed25519.PublicKey{first}},
		{
			// signature.New, not LoadSignatures, refuses the repeated key.
			name: "Success: two files that hold the same key", roots: []string{path("first.pem"), path("link.pem")},
			want: []ed25519.PublicKey{first, first},
		},
		{name: "Error: an empty path", roots: []string{path("first.pem"), ""}, wantErr: true},
		{name: "Error: a path with a NUL byte", roots: []string{path("first\x00.pem")}, wantErr: true},
		{name: "Error: a path that is not UTF-8", roots: []string{path("first\xff.pem")}, wantErr: true},
		{
			// Opening the missing first file would fail with NotFound, so only checking every path first refuses the
			// second before any open.
			name:  "Error: an invalid later path is refused before an earlier missing file is opened",
			roots: []string{path("missing.pem"), path("first\x00.pem")}, wantErr: true,
		},
		{name: "Error: a missing file", roots: []string{path("first.pem"), path("missing.pem")}, errType: errors.TypeNotFound, wantPathErr: true, wantErr: true},
		{name: "Error: a path that names a directory", roots: []string{dir}, wantErr: true},
		{name: "Error: a file one byte over the limit", roots: []string{path("over.pem")}, wantErr: true},
		{name: "Error: an empty file", roots: []string{path("empty.pem")}, wantErr: true},
		{name: "Error: a file of whitespace", roots: []string{path("blank.pem")}, wantErr: true},
		{name: "Error: a file without PEM", roots: []string{path("plain.pem")}, wantErr: true},
		{name: "Error: text before the block", roots: []string{path("preamble.pem")}, wantErr: true},
		{name: "Error: a byte order mark before the block", roots: []string{path("bom.pem")}, wantErr: true},
		{name: "Error: a form feed, which is not one of the accepted spaces, before the block", roots: []string{path("form-feed.pem")}, wantErr: true},
		{name: "Error: text after the block", roots: []string{path("trailer.pem")}, wantErr: true},
		{name: "Error: two keys in one file", roots: []string{path("two.pem")}, wantErr: true},
		{name: "Error: one key written twice in one file", roots: []string{path("repeated.pem")}, wantErr: true},
		{name: "Error: a key followed by a certificate", roots: []string{path("key-then-cert.pem")}, wantErr: true},
		{name: "Error: a certificate followed by a key", roots: []string{path("cert-then-key.pem")}, wantErr: true},
		{name: "Error: a certificate", roots: []string{path("certificate.pem")}, wantErr: true},
		{name: "Error: the trust root's own private key", roots: []string{path("private.pem")}, wantErr: true},
		{name: "Error: a private key in a PUBLIC KEY block", roots: []string{path("private-typed.pem")}, wantErr: true},
		{name: "Error: a certificate in a PUBLIC KEY block", roots: []string{path("cert-typed.pem")}, wantErr: true},
		{name: "Error: an Ed25519 key in a block of another type", roots: []string{path("ed25519-typed.pem")}, wantErr: true},
		{name: "Error: a block with a header", roots: []string{path("headers.pem")}, wantErr: true},
		{name: "Error: raw key bytes rather than a SubjectPublicKeyInfo", roots: []string{path("raw.pem")}, wantErr: true},
		{name: "Error: an empty block", roots: []string{path("no-bytes.pem")}, wantErr: true},
		{name: "Error: an ECDSA key", roots: []string{path("first.pem"), path("ecdsa.pem")}, wantErr: true},
		{name: "Error: an RSA key", roots: []string{path("rsa.pem")}, wantErr: true},
		{name: "Error: a canceled context", roots: []string{path("first.pem")}, canceled: true, errType: errors.TypeCanceled, wantErr: true},
		{name: "Error: a canceled context without trust roots", canceled: true, errType: errors.TypeCanceled, wantErr: true},
	}
	for _, test := range tests {
		ctx := t.Context()
		if test.canceled {
			canceled, cancel := context.WithCancel(ctx)
			cancel()
			ctx = canceled
		}
		c := Config{TrustRoots: immutable.NewSlice(test.roots)}
		got, err := LoadSignatures(ctx, c.Immutable())
		if (err != nil) != test.wantErr {
			t.Errorf("TestLoadSignatures(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
			continue
		}
		if err != nil {
			if got.Len() != 0 {
				t.Errorf("TestLoadSignatures(%s): got %d keys with err == %v, want none", test.name, got.Len(), err)
			}
			classified, ok := errors.AsType[errors.Error](err)
			permanent := errors.Is(err, errors.ErrPermanent)
			switch {
			case !ok:
				t.Errorf("TestLoadSignatures(%s): got unclassified error %v", test.name, err)
			case test.errType == errors.TypeUnknown && (classified.Category != errors.CatRequest || classified.Type != errors.TypeInvalidArgument || !permanent):
				t.Errorf("TestLoadSignatures(%s): got %v, want a permanent Request/InvalidArgument error", test.name, err)
			case test.errType != errors.TypeUnknown && (classified.Type != test.errType || permanent):
				t.Errorf("TestLoadSignatures(%s): got %v, want a %v error that is not permanent", test.name, err, test.errType)
			}
			// This guards the fixture, as TestLoadTLS's does; no caller branches on it. It shows whether
			// LoadSignatures tried to open a file before refusing.
			pathErr, ok := errors.AsType[*os.PathError](err)
			if opened := ok && pathErr.Op == "open"; opened != test.wantPathErr {
				t.Errorf("TestLoadSignatures(%s): got err == %v, want an attempted open's *os.PathError == %t", test.name, err, test.wantPathErr)
			}
			continue
		}
		if got.Len() != len(test.want) {
			t.Errorf("TestLoadSignatures(%s): got %d keys, want %d", test.name, got.Len(), len(test.want))
			continue
		}
		for i, key := range got.All() {
			if !bytes.Equal(key, test.want[i]) {
				t.Errorf("TestLoadSignatures(%s): got key %d %x, want %x", test.name, i, key, test.want[i])
			}
		}
	}
}

// TestLoadSignaturesSkippedBlock covers files whose first block encoding/pem.Decode skips before returning a later,
// valid trust root. Each fixture is checked to be one that pem.Decode alone accepts as exactly the valid block, with
// nothing but whitespace after it, so LoadSignatures can refuse it only because the file holds a second BEGIN line.
func TestLoadSignaturesSkippedBlock(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	key, _, valid := newTrustRoot(t)
	der, err := x509.MarshalPKIXPublicKey(key)
	if err != nil {
		t.Fatalf("TestLoadSignaturesSkippedBlock: %v", err)
	}

	tests := []struct {
		name    string
		data    []byte
		wantErr bool
	}{
		{name: "Success: the valid block alone", data: valid},
		{
			name:    "Error: a first block whose base64 does not decode",
			data:    append([]byte("-----BEGIN PUBLIC KEY-----\n!!!!\n-----END PUBLIC KEY-----\n"), valid...),
			wantErr: true,
		},
		{
			name:    "Error: a first block whose END line names another type",
			data:    append([]byte("-----BEGIN PUBLIC KEY-----\nAAAA\n-----END PRIVATE KEY-----\n"), valid...),
			wantErr: true,
		},
		{
			name:    "Error: a first BEGIN line without an END line",
			data:    append([]byte("-----BEGIN PUBLIC KEY-----\nAAAA\n"), valid...),
			wantErr: true,
		},
	}
	for i, test := range tests {
		block, rest := pem.Decode(test.data)
		if block == nil || block.Type != "PUBLIC KEY" || len(block.Headers) != 0 || !bytes.Equal(block.Bytes, der) ||
			len(bytes.TrimLeft(rest, pemSpace)) != 0 {
			t.Fatalf("TestLoadSignaturesSkippedBlock(%s): pem.Decode does not return exactly the valid block", test.name)
		}
		root := filepath.Join(dir, fmt.Sprintf("%d.pem", i))
		if err := os.WriteFile(root, test.data, 0o600); err != nil {
			t.Fatalf("TestLoadSignaturesSkippedBlock(%s): %v", test.name, err)
		}

		c := Config{TrustRoots: immutable.NewSlice([]string{root})}
		got, err := LoadSignatures(t.Context(), c.Immutable())
		switch {
		case (err != nil) != test.wantErr:
			t.Errorf("TestLoadSignaturesSkippedBlock(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		case err != nil:
			// goinit.start returns the refusal through service.New as invalid startup input.
			classified, ok := errors.AsType[errors.Error](err)
			if !ok || classified.Type != errors.TypeInvalidArgument || !errors.Is(err, errors.ErrPermanent) || got.Len() != 0 {
				t.Errorf("TestLoadSignaturesSkippedBlock(%s): got (%d keys, %v), want no keys and a permanent InvalidArgument error",
					test.name, got.Len(), err)
			}
		case got.Len() != 1 || !bytes.Equal(got.Get(0), key):
			t.Errorf("TestLoadSignaturesSkippedBlock(%s): got %d keys, want exactly the valid key", test.name, got.Len())
		}
	}
}

// TestLoadSignaturesOwnership shows that each call reads the trust roots again and returns keys that the files and
// later calls do not change, and that the keys it loads verify their own genuine signatures through signature.New, as
// service.New combines them.
func TestLoadSignaturesOwnership(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	first, firstPrivate, firstPEM := newTrustRoot(t)
	second, _, secondPEM := newTrustRoot(t)
	writeFiles(t, dir, map[string][]byte{"root.pem": firstPEM})
	c := Config{TrustRoots: immutable.NewSlice([]string{filepath.Join(dir, "root.pem")})}

	before, err := LoadSignatures(t.Context(), c.Immutable())
	if err != nil {
		t.Fatalf("TestLoadSignaturesOwnership: %v", err)
	}
	writeFiles(t, dir, map[string][]byte{"root.pem": secondPEM})
	after, err := LoadSignatures(t.Context(), c.Immutable())
	if err != nil {
		t.Fatalf("TestLoadSignaturesOwnership: %v", err)
	}
	if before.Len() != 1 || !bytes.Equal(before.Get(0), first) {
		t.Errorf("TestLoadSignaturesOwnership: the first call's keys changed after the file did")
	}
	if after.Len() != 1 || !bytes.Equal(after.Get(0), second) {
		t.Errorf("TestLoadSignaturesOwnership: the second call did not read the changed file")
	}

	v, err := signature.New(t.Context(), before)
	if err != nil {
		t.Fatalf("TestLoadSignaturesOwnership: %v", err)
	}
	der, err := x509.MarshalPKIXPublicKey(first)
	if err != nil {
		t.Fatalf("TestLoadSignaturesOwnership: %v", err)
	}
	// The key ID is the lowercase hexadecimal SHA-256 of the key's DER SubjectPublicKeyInfo.
	sum := sha256.Sum256(der)
	input := []byte("eyJhbGciOiJFZERTQSJ9.cGF5bG9hZA")
	check := catalog.SignatureCheck{
		Algorithm: signature.Algorithm, KeyID: hex.EncodeToString(sum[:]), SigningInput: input, Signature: ed25519.Sign(firstPrivate, input),
	}
	if err := v.VerifySignature(t.Context(), check); err != nil {
		t.Errorf("TestLoadSignaturesOwnership: got err == %v verifying a loaded key's signature, want nil", err)
	}
}
