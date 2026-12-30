package config

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"
	"syscall"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/gostdlib/base/values/sizes"
)

// materialLimit bounds the bytes LoadTLS reads from each certificate, private-key and client CA file, and that
// LoadSignatures reads from each trust root file. It is a parser bound, not a deployment option or part of any
// resource budget.
const materialLimit = 4 * sizes.MiB

// LoadTLS reads the TLS material that cfg names and returns a server TLS configuration for the transport's NewArgs.TLS.
// It uses only cfg's CertificateFile, PrivateKeyFile and optional ClientCAFile, and checks those paths as [Load] does,
// so a configuration built directly rather than by Load is checked too: each required path, and the client CA path
// when it is nonempty, must be valid UTF-8 without a NUL byte. Each path is opened as given. Load has already resolved
// relative paths against the security component's directory; a relative path in a configuration built otherwise
// resolves against the process working directory. Absolute paths and symbolic links are allowed, and LoadTLS confines
// no path to a directory and imposes no file permission policy. Each file is opened read-only without waiting for a
// FIFO writer and must be a regular file of at most 4 MiB, counting the bytes actually read.
//
// The certificate and private key are parsed by [tls.X509KeyPair] with its native PEM semantics: it skips blocks of
// other types, makes every CERTIFICATE block of the certificate file part of the chain but parses only the first,
// takes the first block of the key file whose type ends in PRIVATE KEY, and requires that key to match the first
// certificate. Nothing checks host names, validity periods, revocation or the rest of the chain. An empty ClientCAFile
// selects server-authenticated TLS. Otherwise the file is parsed into a new pool by [x509.CertPool.AppendCertsFromPEM],
// which skips blocks that are not CERTIFICATE blocks, that have headers or that do not parse, and does not require CA
// certificates. It must accept at least one certificate, but its acceptance does not show that every block or byte
// was valid. Clients must then present a certificate that verifies against that pool alone, never the system roots,
// in addition to bearer authentication, never instead of it. The configuration requires TLS 1.2 or later and leaves
// the maximum version, cipher suites, curves and application protocols to [crypto/tls] and gRPC's credentials, which
// add h2.
//
// Each call reads the files again and returns a new configuration, certificate, private key and pool that share
// nothing with other calls; nothing caches, watches or reloads them. The files are read one after another, not as an
// atomic snapshot. The caller owns the result and must not modify it, or anything it refers to, once it has handed it
// to the transport. ctx is checked before each file is opened, before each read and before LoadTLS returns a
// configuration; it does not interrupt a file system call or parse already in progress. LoadTLS starts no work and
// writes nothing.
//
// LoadTLS returns a configuration only if everything succeeds, and nil with every error. An invalid path, a file that
// opens but is then refused as not regular or too large, and malformed, mismatched or unusable material are permanent
// CatRequest TypeInvalidArgument errors. A canceled ctx or expired deadline and every failure to open, stat, read or
// close a file, including a file that is not regular and fails to open, are classified as Load classifies them.
// File errors name the file's role and keep the file system cause. No error includes the files' contents: a key-pair
// or client CA parse failure is reported without the standard library's own error, whose text can repeat PEM block
// types read from the files.
func LoadTLS(ctx context.Context, cfg ImConfig) (*tls.Config, error) {
	certPath, keyPath, caPath := cfg.GetCertificateFile(), cfg.GetPrivateKeyFile(), cfg.GetClientCAFile()
	err := errors.Join(named("certificate_file", checkPath(certPath)), named("private_key_file", checkPath(keyPath)))
	if caPath != "" {
		err = errors.Join(err, named("client_ca_file", checkPath(caPath)))
	}
	if err != nil {
		return nil, errors.ErrInvalidArgument(ctx, err)
	}
	certPEM, err := readMaterial(ctx, "certificate", certPath)
	if err != nil {
		return nil, err
	}
	keyPEM, err := readMaterial(ctx, "private key", keyPath)
	if err != nil {
		return nil, err
	}
	pair, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		// The native error is dropped: its text can repeat PEM block types, of any length, read from either file.
		return nil, errors.ErrInvalidArgument(ctx, errors.New("certificate and private key files hold no usable key pair"))
	}
	security := &tls.Config{Certificates: []tls.Certificate{pair}, MinVersion: tls.VersionTLS12}
	if caPath != "" {
		var caPEM []byte
		if caPEM, err = readMaterial(ctx, "client CA", caPath); err != nil {
			return nil, err
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(caPEM) {
			return nil, errors.ErrInvalidArgument(ctx, errors.New("client CA file holds no usable certificate"))
		}
		security.ClientAuth, security.ClientCAs = tls.RequireAndVerifyClientCert, pool
	}
	if err = ctx.Err(); err != nil {
		return nil, fileError(ctx, err)
	}
	return security, nil
}

// readMaterial reads the regular file at path, which holds the TLS or trust root material of role, and fails if it
// holds more than materialLimit bytes. path is opened as given, following symbolic links, without waiting for a FIFO
// writer, and [readFile] owns and closes the opened file and rejects anything but a regular file before reading it.
// ctx is checked before the open. Every error is classified by [fileError] and names role. LoadTLS and LoadSignatures
// share it, so their files obey the same bounds.
func readMaterial(ctx context.Context, role, path string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, fileError(ctx, fmt.Errorf("reading the %s file: %w", role, err))
	}
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, fileError(ctx, fmt.Errorf("opening the %s file: %w", role, err))
	}
	data, err := readFile(ctx, f, materialLimit)
	if err != nil {
		return nil, fileError(ctx, fmt.Errorf("reading the %s file: %w", role, err))
	}
	return data, nil
}
