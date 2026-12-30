package config

import (
	"bytes"
	"crypto/ed25519"
	"crypto/x509"
	"encoding/pem"
	"fmt"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/gostdlib/base/values/immutable"
)

// pemSpace is the whitespace a trust root file may hold before and after its PEM block: ASCII space, tab, carriage
// return and line feed.
const pemSpace = " \t\r\n"

// LoadSignatures reads the trust roots that cfg names and returns their Ed25519 public keys, in TrustRoots order, for
// signature.New. It uses only cfg's TrustRoots and checks every path as [Load] does before opening any file, so a
// configuration built directly rather than by Load is checked too: each path must be valid UTF-8 without a NUL byte.
// Each path is then opened as given, following symbolic links, and read exactly as [LoadTLS] reads its files:
// read-only, without waiting for a FIFO writer, as a regular file of at most 4 MiB counting the bytes actually read,
// and closed before the next file is opened. An empty TrustRoots yields an empty result, with which signature.New
// trusts no key.
//
// Each file must hold exactly one PEM block of type PUBLIC KEY without headers, surrounded by nothing but ASCII space,
// tab, carriage return and line feed. The block must hold the canonical DER SubjectPublicKeyInfo of an Ed25519 key,
// as x509.MarshalPKIXPublicKey encodes it. Certificates, private keys, other key types, further blocks, including a
// malformed or unterminated block before a well-formed one, and any other content are refused rather than skipped.
// LoadSignatures does not compare keys across files; signature.New rejects a repeated key.
//
// Each call reads the files again, one after another rather than as an atomic snapshot, and returns keys that share
// nothing with the files' buffers or other calls; nothing caches, watches or reloads them. ctx is checked before each
// file is opened, before each read and before LoadSignatures returns keys; it does not interrupt a file system call or
// parse already in progress. LoadSignatures starts no work and writes nothing, and loading a key grants no recovery
// authority by itself.
//
// LoadSignatures returns keys only if everything succeeds, and an empty slice with every error. An invalid path, a
// file that opens but is then refused as not regular or too large, and malformed or unsupported material are permanent
// CatRequest TypeInvalidArgument errors. A canceled ctx or expired deadline and every failure to open, stat, read or
// close a file are classified as Load classifies them. Errors name the trust root's position in TrustRoots, and file
// errors keep the file system cause. No error includes a file's contents, including its PEM block type, or the
// standard library's parse error.
func LoadSignatures(ctx context.Context, cfg ImConfig) (immutable.Slice[ed25519.PublicKey], error) {
	roots := cfg.GetTrustRoots()
	errs := make([]error, 0, roots.Len())
	for i, path := range roots.All() {
		errs = append(errs, named(trustRootField(i), checkPath(path)))
	}
	if err := errors.Join(errs...); err != nil {
		return immutable.Slice[ed25519.PublicKey]{}, errors.ErrInvalidArgument(ctx, err)
	}
	keys := make([]ed25519.PublicKey, 0, roots.Len())
	for i, path := range roots.All() {
		data, err := readMaterial(ctx, trustRootField(i), path)
		if err != nil {
			return immutable.Slice[ed25519.PublicKey]{}, err
		}
		key, err := parseTrustRoot(data)
		if err != nil {
			return immutable.Slice[ed25519.PublicKey]{}, errors.ErrInvalidArgument(ctx, named(trustRootField(i), err))
		}
		keys = append(keys, key)
	}
	if err := ctx.Err(); err != nil {
		return immutable.Slice[ed25519.PublicKey]{}, fileError(ctx, err)
	}
	return immutable.NewSlice(keys), nil
}

// trustRootField names the trust root at position i of Config.TrustRoots as the security component names it.
func trustRootField(i int) string {
	return fmt.Sprintf("recovery_trust_roots[%d]", i)
}

// parseTrustRoot returns the Ed25519 public key that data, a trust root file's bytes, holds as LoadSignatures
// requires. The key does not share memory with data. Its errors are fixed text that repeats nothing from data.
func parseTrustRoot(data []byte) (ed25519.PublicKey, error) {
	// pem.Decode skips content before a block, BEGIN lines without a matching END and blocks it fails to parse, and
	// then returns a later block. So the file must start with a BEGIN line after whitespace, and the bytes Decode
	// consumed must hold no other BEGIN line: a malformed or unterminated first block before a well-formed one is
	// refused rather than skipped. Whatever follows the block must be whitespace.
	lead := bytes.TrimLeft(data, pemSpace)
	if !bytes.HasPrefix(lead, []byte("-----BEGIN ")) {
		return nil, errors.New("does not start with a PEM block")
	}
	block, rest := pem.Decode(lead)
	if block == nil {
		return nil, errors.New("does not hold a well-formed PEM block")
	}
	if bytes.Count(lead[:len(lead)-len(rest)], []byte("-----BEGIN")) != 1 {
		return nil, errors.New("does not hold exactly one well-formed PEM block")
	}
	if len(bytes.TrimLeft(rest, pemSpace)) != 0 {
		return nil, errors.New("holds content after its PEM block")
	}
	if block.Type != "PUBLIC KEY" || len(block.Headers) != 0 {
		return nil, errors.New("does not hold a PUBLIC KEY PEM block without headers")
	}
	parsed, err := x509.ParsePKIXPublicKey(block.Bytes)
	if err != nil {
		// The native error is dropped so that nothing derived from the file reaches the error text.
		return nil, errors.New("does not hold a PKIX public key")
	}
	key, ok := parsed.(ed25519.PublicKey)
	if !ok {
		return nil, errors.New("holds a public key that is not Ed25519")
	}
	if der, err := x509.MarshalPKIXPublicKey(key); err != nil || !bytes.Equal(der, block.Bytes) {
		return nil, errors.New("does not hold the canonical DER encoding of its Ed25519 public key")
	}
	return ed25519.PublicKey(bytes.Clone(key)), nil
}
