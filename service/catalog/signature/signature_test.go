package signature

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"strings"
	"testing"

	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/gostdlib/base/values/immutable"
)

// signer is an Ed25519 key pair and the key ID that this test derives for its public key independently of keyID.
type signer struct {
	public  ed25519.PublicKey
	private ed25519.PrivateKey
	kid     string
}

// newSigner returns a fresh signer. Its kid is the lowercase hexadecimal SHA-256 of the key's PKIX DER encoding.
func newSigner(t *testing.T) signer {
	t.Helper()
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("newSigner: %v", err)
	}
	der, err := x509.MarshalPKIXPublicKey(public)
	if err != nil {
		t.Fatalf("newSigner: %v", err)
	}
	sum := sha256.Sum256(der)
	return signer{public: public, private: private, kid: hex.EncodeToString(sum[:])}
}

// check returns the catalog's check of s's genuine Ed25519 signature over a detached compact JWS signing input whose
// protected header names EdDSA and s's key ID.
func (s signer) check() catalog.SignatureCheck {
	enc := base64.RawURLEncoding
	header := enc.EncodeToString([]byte(`{"alg":"EdDSA","kid":"` + s.kid + `"}`))
	input := []byte(header + "." + enc.EncodeToString([]byte("authorization body")))
	return catalog.SignatureCheck{Algorithm: "EdDSA", KeyID: s.kid, SigningInput: input, Signature: ed25519.Sign(s.private, input)}
}

// TestVerifySignature covers which signatures a Verifier accepts. The catalog's verifySignature returns a canceled or
// expired verification unchanged, so the caller may retry it, and reports any other refusal as an authorization
// that does not verify; the rows check that a done context is not reported as a refusal and every refusal is a
// permanent Unauthorized error.
func TestVerifySignature(t *testing.T) {
	t.Parallel()
	first, second, untrusted := newSigner(t), newSigner(t), newSigner(t)
	both, err := New(t.Context(), immutable.NewSlice([]ed25519.PublicKey{first.public, second.public}))
	if err != nil {
		t.Fatalf("TestVerifySignature: %v", err)
	}
	onlySecond, err := New(t.Context(), immutable.NewSlice([]ed25519.PublicKey{second.public}))
	if err != nil {
		t.Fatalf("TestVerifySignature: %v", err)
	}
	empty, err := New(t.Context(), immutable.Slice[ed25519.PublicKey]{})
	if err != nil {
		t.Fatalf("TestVerifySignature: %v", err)
	}
	// upper differs from first's key ID only in case, which needs a letter among its hexadecimal digits.
	upper := strings.ToUpper(first.kid)
	if upper == first.kid {
		t.Fatalf("TestVerifySignature: key ID %s has no letter to change the case of", first.kid)
	}
	// flip returns a copy of b with the bits of its byte at i inverted.
	flip := func(b []byte, i int) []byte {
		b = bytes.Clone(b)
		b[i] ^= 0xff
		return b
	}

	tests := []struct {
		name     string
		verifier *Verifier
		check    func(catalog.SignatureCheck) catalog.SignatureCheck // changes first's valid check
		done     error                                               // ends the context with this error
		wantType errors.Type
		wantErr  bool
	}{
		{name: "Success: a signature by a trusted key under its key ID", verifier: both},
		{
			name: "Success: a signature by another trusted key under its own key ID", verifier: both,
			check: func(catalog.SignatureCheck) catalog.SignatureCheck { return second.check() },
		},
		{
			name: "Error: the none algorithm", verifier: both,
			check: func(c catalog.SignatureCheck) catalog.SignatureCheck { c.Algorithm = "none"; return c }, wantType: errors.TypeUnauthorized, wantErr: true,
		},
		{
			name: "Error: an algorithm that differs only in case", verifier: both,
			check: func(c catalog.SignatureCheck) catalog.SignatureCheck { c.Algorithm = "eddsa"; return c }, wantType: errors.TypeUnauthorized, wantErr: true,
		},
		{
			name: "Error: the Ed25519 curve name instead of the JWS algorithm", verifier: both,
			check: func(c catalog.SignatureCheck) catalog.SignatureCheck { c.Algorithm = "Ed25519"; return c }, wantType: errors.TypeUnauthorized, wantErr: true,
		},
		{
			name: "Error: an empty algorithm", verifier: both,
			check: func(c catalog.SignatureCheck) catalog.SignatureCheck { c.Algorithm = ""; return c }, wantType: errors.TypeUnauthorized, wantErr: true,
		},
		{
			name: "Error: a key this verifier does not trust", verifier: onlySecond,
			wantType: errors.TypeUnauthorized, wantErr: true,
		},
		{
			name: "Error: a genuine signature by an untrusted key under its own key ID", verifier: both,
			check: func(catalog.SignatureCheck) catalog.SignatureCheck { return untrusted.check() }, wantType: errors.TypeUnauthorized, wantErr: true,
		},
		{
			name: "Error: another trusted key's ID", verifier: both,
			check: func(c catalog.SignatureCheck) catalog.SignatureCheck { c.KeyID = second.kid; return c }, wantType: errors.TypeUnauthorized, wantErr: true,
		},
		{
			name: "Error: an uppercase key ID", verifier: both,
			check: func(c catalog.SignatureCheck) catalog.SignatureCheck { c.KeyID = upper; return c }, wantType: errors.TypeUnauthorized, wantErr: true,
		},
		{
			// A key ID that hashes the raw key rather than its SubjectPublicKeyInfo names nothing.
			name: "Error: the SHA-256 of the raw key bytes as the key ID", verifier: both,
			check: func(c catalog.SignatureCheck) catalog.SignatureCheck {
				sum := sha256.Sum256(first.public)
				c.KeyID = hex.EncodeToString(sum[:])
				return c
			},
			wantType: errors.TypeUnauthorized, wantErr: true,
		},
		{
			name: "Error: the hexadecimal raw key as the key ID", verifier: both,
			check: func(c catalog.SignatureCheck) catalog.SignatureCheck {
				c.KeyID = hex.EncodeToString(first.public)
				return c
			},
			wantType: errors.TypeUnauthorized, wantErr: true,
		},
		{
			name: "Error: a changed signing input", verifier: both,
			check: func(c catalog.SignatureCheck) catalog.SignatureCheck {
				c.SigningInput = flip(c.SigningInput, 0)
				return c
			},
			wantType: errors.TypeUnauthorized, wantErr: true,
		},
		{
			name: "Error: a signing input with an extra byte", verifier: both,
			check: func(c catalog.SignatureCheck) catalog.SignatureCheck {
				c.SigningInput = append(bytes.Clone(c.SigningInput), '.')
				return c
			},
			wantType: errors.TypeUnauthorized, wantErr: true,
		},
		{
			name: "Error: a changed signature", verifier: both,
			check: func(c catalog.SignatureCheck) catalog.SignatureCheck {
				c.Signature = flip(c.Signature, len(c.Signature)-1)
				return c
			},
			wantType: errors.TypeUnauthorized, wantErr: true,
		},
		{
			name: "Error: a truncated signature", verifier: both,
			check: func(c catalog.SignatureCheck) catalog.SignatureCheck {
				c.Signature = c.Signature[:len(c.Signature)-1]
				return c
			},
			wantType: errors.TypeUnauthorized, wantErr: true,
		},
		{
			name: "Error: an empty signature", verifier: both,
			check: func(c catalog.SignatureCheck) catalog.SignatureCheck { c.Signature = nil; return c }, wantType: errors.TypeUnauthorized, wantErr: true,
		},
		{name: "Error: a verifier of no keys", verifier: empty, wantType: errors.TypeUnauthorized, wantErr: true},
		{name: "Error: a zero Verifier", verifier: &Verifier{}, wantType: errors.TypeUnauthorized, wantErr: true},
		{name: "Error: a nil Verifier", wantType: errors.TypeUnauthorized, wantErr: true},
		{name: "Error: a canceled context", verifier: both, done: context.Canceled, wantType: errors.TypeCanceled, wantErr: true},
		{name: "Error: an expired deadline", verifier: both, done: context.DeadlineExceeded, wantType: errors.TypeDeadlineExceeded, wantErr: true},
	}
	for _, test := range tests {
		check := first.check()
		if test.check != nil {
			check = test.check(check)
		}
		ctx := t.Context()
		switch test.done {
		case context.Canceled:
			canceled, cancel := context.WithCancel(ctx)
			cancel()
			ctx = canceled
		case context.DeadlineExceeded:
			// The deadline has passed, so cancel cannot replace its error.
			expired, cancel := context.WithTimeout(ctx, 0)
			cancel()
			ctx = expired
		}
		err := test.verifier.VerifySignature(ctx, check)
		switch {
		case (err != nil) != test.wantErr:
			t.Errorf("TestVerifySignature(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		case err != nil:
			classified, ok := errors.AsType[errors.Error](err)
			permanent := errors.Is(err, errors.ErrPermanent)
			switch {
			case !ok || classified.Type != test.wantType:
				t.Errorf("TestVerifySignature(%s): got %v, want a %v error", test.name, err, test.wantType)
			case test.wantType == errors.TypeUnauthorized && (classified.Category != errors.CatAuthentication || !permanent):
				t.Errorf("TestVerifySignature(%s): got %v, want a permanent Authentication/Unauthorized error", test.name, err)
			case test.wantType != errors.TypeUnauthorized && permanent:
				t.Errorf("TestVerifySignature(%s): got %v, want a %v error that is not permanent", test.name, err, test.wantType)
			}
		}
	}
}

// TestNew covers the key sets New accepts and refuses. service.catalogDependencies returns New's error unchanged, so
// startup fails with a permanent invalid argument for a trust root set New refuses.
func TestNew(t *testing.T) {
	t.Parallel()
	first, second := newSigner(t), newSigner(t)

	tests := []struct {
		name    string
		keys    []ed25519.PublicKey
		wantErr bool
	}{
		{name: "Success: no keys"},
		{name: "Success: distinct keys", keys: []ed25519.PublicKey{first.public, second.public}},
		{name: "Error: a nil key", keys: []ed25519.PublicKey{first.public, nil}, wantErr: true},
		{name: "Error: a key one byte short", keys: []ed25519.PublicKey{first.public[:ed25519.PublicKeySize-1]}, wantErr: true},
		{name: "Error: a key one byte long", keys: []ed25519.PublicKey{append(bytes.Clone(first.public), 0)}, wantErr: true},
		{name: "Error: an Ed25519 private key", keys: []ed25519.PublicKey{ed25519.PublicKey(first.private)}, wantErr: true},
		{
			// The repeated key is a separate copy, so only its bytes, not its memory, repeat.
			name:    "Error: a repeated key",
			keys:    []ed25519.PublicKey{first.public, second.public, bytes.Clone(first.public)},
			wantErr: true,
		},
	}
	for _, test := range tests {
		got, err := New(t.Context(), immutable.NewSlice(test.keys))
		switch {
		case (err != nil) != test.wantErr:
			t.Errorf("TestNew(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		case err != nil:
			if got != nil {
				t.Errorf("TestNew(%s): got a Verifier with err == %v, want nil", test.name, err)
			}
			classified, ok := errors.AsType[errors.Error](err)
			if !ok || classified.Category != errors.CatRequest || classified.Type != errors.TypeInvalidArgument || !errors.Is(err, errors.ErrPermanent) {
				t.Errorf("TestNew(%s): got %v, want a permanent Request/InvalidArgument error", test.name, err)
			}
		case got.keys.Len() != len(test.keys):
			t.Errorf("TestNew(%s): got %d trusted keys, want %d", test.name, got.keys.Len(), len(test.keys))
		}
	}
}

// TestNewOwnsKeys shows that a Verifier keeps trusting the key it was given after the caller changes the key bytes
// and the slice it passed to New: a Verifier that kept the caller's bytes would verify against the changed key and
// refuse the original key's signature.
func TestNewOwnsKeys(t *testing.T) {
	t.Parallel()
	s := newSigner(t)
	keys := []ed25519.PublicKey{bytes.Clone(s.public)}
	v, err := New(t.Context(), immutable.NewSlice(keys))
	if err != nil {
		t.Fatalf("TestNewOwnsKeys: %v", err)
	}
	keys[0][0] ^= 0xff
	keys[0] = nil

	if err := v.VerifySignature(t.Context(), s.check()); err != nil {
		t.Errorf("TestNewOwnsKeys: got err == %v verifying the original key's signature, want nil", err)
	}
}
