//go:build darwin || linux

package config

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/gostdlib/base/values/immutable"
)

// TestReadInRootFIFO guards the nonblocking open: a FIFO without a writer is rejected rather than waited on until the
// test times out. syscall.Mkfifo limits it to darwin and linux.
func TestReadInRootFIFO(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	if err := syscall.Mkfifo(filepath.Join(dir, "component.pb"), 0o600); err != nil {
		t.Fatalf("TestReadInRootFIFO: %v", err)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatalf("TestReadInRootFIFO: %v", err)
	}
	t.Cleanup(func() { root.Close() })

	got, err := readInRoot(t.Context(), root, "component.pb", 64)
	if err == nil || got != nil {
		t.Errorf("TestReadInRootFIFO: got (%q, %v), want an error and no data", got, err)
	}
}

// TestLoadTLSFIFO guards LoadTLS's nonblocking open: a certificate path that names a FIFO without a writer is refused,
// with no configuration, rather than waited on until the test times out. syscall.Mkfifo limits it to darwin and
// linux.
func TestLoadTLSFIFO(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	c := Config{CertificateFile: filepath.Join(dir, "cert.pem"), PrivateKeyFile: filepath.Join(dir, "key.pem")}
	key := newIdentity(t, tlsHost, nil).keyPEM(t)
	if err := errors.Join(syscall.Mkfifo(c.CertificateFile, 0o600), os.WriteFile(c.PrivateKeyFile, key, 0o600)); err != nil {
		t.Fatalf("TestLoadTLSFIFO: %v", err)
	}

	got, err := LoadTLS(t.Context(), c.Immutable())
	if err == nil || got != nil {
		t.Errorf("TestLoadTLSFIFO: got (%v, %v), want an error and no configuration", got, err)
	}
}

// TestLoadSignaturesFIFO guards LoadSignatures's nonblocking open: a trust root path that names a FIFO without a
// writer is refused, with no keys, rather than waited on until the test times out, even though a valid trust root
// precedes it. syscall.Mkfifo limits it to darwin and linux.
func TestLoadSignaturesFIFO(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	_, _, valid := newTrustRoot(t)
	c := Config{TrustRoots: immutable.NewSlice([]string{filepath.Join(dir, "valid.pem"), filepath.Join(dir, "fifo.pem")})}
	if err := errors.Join(os.WriteFile(c.TrustRoots.Get(0), valid, 0o600), syscall.Mkfifo(c.TrustRoots.Get(1), 0o600)); err != nil {
		t.Fatalf("TestLoadSignaturesFIFO: %v", err)
	}

	got, err := LoadSignatures(t.Context(), c.Immutable())
	if err == nil || got.Len() != 0 {
		t.Errorf("TestLoadSignaturesFIFO: got (%d keys, %v), want an error and no keys", got.Len(), err)
	}
}
