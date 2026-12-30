//go:build iceflow_daemon_smoke || iceflow_duckdb_interop

package catalog_test

import (
	"encoding/pem"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

// buildReadCLI builds the standalone client before any short-lived service or RPC context is opened.
func buildReadCLI(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "iceflowctl")
	if out, err := exec.CommandContext(t.Context(), "go", "build", "-o", bin, "../../cmd/iceflowctl").CombinedOutput(); err != nil {
		t.Fatalf("build client: %v: %s", err, out)
	}
	return bin
}

// cliTrust writes the endpoint's ephemeral trust certificate for the standalone process.
func cliTrust(t *testing.T, der []byte) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}
