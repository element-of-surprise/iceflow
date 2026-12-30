//go:build iceflow_daemon_smoke

package config

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"net"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/admin"
	"github.com/element-of-surprise/iceflow/service/context"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
)

// TestCatalogDaemon starts both catalog-only profiles on loopback with a temporary deployment bundle.
// The observation switch alone must refuse startup. Public and administrative TLS RPCs to either selected profile
// must reach authentication and be refused without a credential. SIGTERM must exit successfully.
// It uses no Azure credentials, makes no data request and leaves no running daemon or key material.
func TestCatalogDaemon(t *testing.T) {
	dir := t.TempDir()
	bin := filepath.Join(dir, "iceflowd")
	if out, err := exec.CommandContext(t.Context(), "go", "build", "-o", bin, "../../cmd/iceflowd").CombinedOutput(); err != nil {
		t.Fatalf("building daemon: %v: %s", err, out)
	}
	for _, args := range [][]string{{"-observe-head-commit"}, {"manifest.pb", "-catalog-only"}, {"-catalog-only", "--", "-observe-head-commit"}} {
		cmd := exec.CommandContext(t.Context(), bin, args...)
		if err := cmd.Run(); err == nil || cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != 2 {
			t.Fatalf("ambiguous profile arguments %v did not refuse usage: %v", args, err)
		}
	}
	tests := []struct {
		args   []string
		policy string
	}{
		{[]string{"-catalog-only"}, "terminal-only"},
		{[]string{"-catalog-only", "-observe-head-commit"}, "terminal-or-exact-head"},
	}
	for _, test := range tests {
		runCatalogDaemon(t, bin, test.args, test.policy)
	}
}

// runCatalogDaemon joins one daemon using its own deployment and checks both TLS endpoints without accessing Azure.
func runCatalogDaemon(t *testing.T, bin string, args []string, policy string) {
	t.Helper()
	dir := t.TempDir()
	b, _ := newBundle(dir)
	node, security := b.node.GetNode(), b.security.GetSecurity()
	var reserved []net.Listener
	for _, endpoint := range []*string{&node.PublicListener, &node.AdminListener} {
		l, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		reserved = append(reserved, l)
		*endpoint = l.Addr().String()
	}
	ca := newIdentity(t, "fixture", nil)
	leaf := newIdentity(t, "localhost", ca, x509.ExtKeyUsageServerAuth)
	_, _, trust := newTrustRoot(t)
	security.CertificateFile, security.PrivateKeyFile, security.ClientCaFile = "server.pem", "server.key", ""
	security.RecoveryTrustRoots = []string{"trust.pem"}
	if err := b.write(func(b *bundle) {
		b.put("security/server.pem", leaf.certPEM())
		b.put("security/server.key", leaf.keyPEM(t))
		b.put("security/trust.pem", trust)
	}); err != nil {
		t.Fatal(err)
	}
	for _, l := range reserved {
		if err := l.Close(); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin, append(args, "-config", filepath.Join(b.dir, "manifest.pb"))...)
	var log bytes.Buffer
	cmd.Stdout, cmd.Stderr = &log, &log
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if cmd.ProcessState == nil {
			cancel()
			_ = cmd.Wait()
		}
		if t.Failed() {
			t.Log(log.String())
		}
	}()
	pool := x509.NewCertPool()
	pool.AddCert(ca.cert)
	for _, endpoint := range []struct {
		address string
		call    func(*grpc.ClientConn) error
	}{
		{node.PublicListener, func(conn *grpc.ClientConn) error {
			_, err := pb.NewCatalogServiceClient(conn).InspectSnapshot(ctx, &pb.InspectSnapshotRequest{}, grpc.WaitForReady(true))
			return err
		}},
		{node.AdminListener, func(conn *grpc.ClientConn) error {
			_, err := admin.NewAccessAdminServiceClient(conn).GetGrants(ctx, &admin.GetGrantsRequest{}, grpc.WaitForReady(true))
			return err
		}},
	} {
		conn, err := grpc.NewClient(endpoint.address, grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{
			RootCAs: pool, ServerName: "localhost", MinVersion: tls.VersionTLS12,
		})))
		if err != nil {
			t.Fatal(err)
		}
		callErr := endpoint.call(conn)
		if err := conn.Close(); err != nil {
			t.Fatal(err)
		}
		if status.Code(callErr) != codes.Unauthenticated {
			t.Fatalf("expected live TLS endpoint %s to require a credential, got %v", endpoint.address, callErr)
		}
	}
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Wait(); err != nil {
		t.Fatalf("daemon shutdown: %v", err)
	}
	if !bytes.Contains(log.Bytes(), []byte(policy)) {
		t.Errorf("daemon did not report configured publication outcome policy %q", policy)
	}
}
