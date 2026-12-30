// Package signature verifies the catalog's authorization signatures against a fixed set of trusted Ed25519 public
// keys.
//
// The policy is deliberately narrow and has no settings. A signature is accepted only when its JWS protected header
// names the algorithm EdDSA (RFC 8037) and a key ID that identifies one configured key, and that key's Ed25519
// verification of the exact JWS signing input succeeds. A key's ID is the lowercase hexadecimal SHA-256 of its
// canonical DER SubjectPublicKeyInfo, as x509.MarshalPKIXPublicKey encodes it. A signer must therefore produce a
// detached compact JWS whose protected header holds exactly the members alg, with the value EdDSA, and kid, with that
// ID, and sign the base64url header, a period and the base64url payload that the catalog builds from the
// authorization's own body.
//
// There is no unsigned, "none" or symmetric fallback, no algorithm negotiation, and no remote, system or implicit key:
// a Verifier trusts exactly the keys given to New, and an empty set trusts none. Parsing and restricting the header
// and building the payload remain the catalog's responsibility.
package signature

import (
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"fmt"

	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/gostdlib/base/values/immutable"
)

// Algorithm is the only JWS alg value a Verifier accepts: EdDSA with an Ed25519 key, compared exactly.
const Algorithm = "EdDSA"

// Verifier is a catalog.SignatureVerifier that trusts a fixed set of Ed25519 public keys, indexed by key ID. It owns
// copies of its keys, never changes after New and is safe for concurrent use. A nil or zero Verifier trusts no key, so
// it refuses every signature rather than accepting any.
type Verifier struct {
	// keys maps each trusted key's ID to its owned bytes. New wraps a map that only it ever referenced, so nothing can
	// change keys after New returns.
	keys immutable.Map[string, [ed25519.PublicKeySize]byte]
}

var _ catalog.SignatureVerifier = (*Verifier)(nil)

// New returns a Verifier that trusts exactly keys. Each key must be an Ed25519 public key of ed25519.PublicKeySize
// bytes, and no key may repeat. New copies every key, so later changes to the caller's slices or bytes do not change
// what the Verifier trusts. An empty keys is valid and yields a Verifier that refuses every signature. New performs no
// I/O; ctx is used only to classify errors.
//
// A key of the wrong size or a repeated key is a permanent CatRequest TypeInvalidArgument error that names the key's
// position but not its bytes.
func New(ctx context.Context, keys immutable.Slice[ed25519.PublicKey]) (*Verifier, error) {
	owned := make(map[string][ed25519.PublicKeySize]byte, keys.Len())
	position := make(map[string]int, keys.Len())
	for i, key := range keys.All() {
		if len(key) != ed25519.PublicKeySize {
			return nil, errors.ErrInvalidArgument(ctx, fmt.Errorf("keys[%d] holds %d bytes, not the %d of an Ed25519 public key",
				i, len(key), ed25519.PublicKeySize))
		}
		var copied [ed25519.PublicKeySize]byte
		copy(copied[:], key)
		id, err := keyID(copied)
		if err != nil {
			return nil, errors.ErrInvalidArgument(ctx, fmt.Errorf("keys[%d]: %w", i, err))
		}
		if j, ok := position[id]; ok {
			return nil, errors.ErrInvalidArgument(ctx, fmt.Errorf("keys[%d] repeats keys[%d]", i, j))
		}
		owned[id], position[id] = copied, i
	}
	return &Verifier{keys: immutable.NewMap(owned)}, nil
}

// VerifySignature returns nil only if check.Algorithm is exactly Algorithm, check.KeyID is the ID of a key v trusts,
// and check.Signature is that key's valid Ed25519 signature of exactly check.SigningInput. It neither retains nor
// changes check's slices.
//
// A done ctx, checked before verification and again before reporting success, is a CatRequest TypeCanceled or
// TypeDeadlineExceeded error; verification itself is not interrupted. Every refusal, including any by a nil or zero
// Verifier, is a permanent CatAuthentication TypeUnauthorized error whose text includes none of check's values.
func (v *Verifier) VerifySignature(ctx context.Context, check catalog.SignatureCheck) error {
	if err := ctx.Err(); err != nil {
		return contextError(ctx, err)
	}
	if check.Algorithm != Algorithm {
		return errors.ErrUnauthorized(ctx, errors.New("the signature's algorithm is not EdDSA"))
	}
	var key [ed25519.PublicKeySize]byte
	ok := false
	if v != nil {
		key, ok = v.keys.Get(check.KeyID)
	}
	if !ok {
		return errors.ErrUnauthorized(ctx, errors.New("the signature's key ID names no trusted key"))
	}
	if !ed25519.Verify(key[:], check.SigningInput, check.Signature) {
		return errors.ErrUnauthorized(ctx, errors.New("the signature does not verify under its trusted key"))
	}
	if err := ctx.Err(); err != nil {
		return contextError(ctx, err)
	}
	return nil
}

// keyID returns the key ID of key: the lowercase hexadecimal SHA-256 of its canonical DER SubjectPublicKeyInfo.
func keyID(key [ed25519.PublicKeySize]byte) (string, error) {
	der, err := x509.MarshalPKIXPublicKey(ed25519.PublicKey(key[:]))
	if err != nil {
		return "", fmt.Errorf("encoding the public key: %w", err)
	}
	sum := sha256.Sum256(der)
	return hex.EncodeToString(sum[:]), nil
}

// contextError classifies err, the error of a done context, keeping it as the cause: a CatRequest TypeDeadlineExceeded
// error for a deadline and a CatRequest TypeCanceled error otherwise.
func contextError(ctx context.Context, err error) error {
	if errors.Is(err, context.DeadlineExceeded) {
		return errors.E(ctx, errors.CatRequest, errors.TypeDeadlineExceeded, err)
	}
	return errors.E(ctx, errors.CatRequest, errors.TypeCanceled, err)
}
