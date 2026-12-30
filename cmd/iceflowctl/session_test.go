package main

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// TestLocalSession requires all discovery files to be private, regular files within the named session. Invalid
// discoveries return no partial connection settings, and credentials do not appear in errors.
func TestLocalSession(t *testing.T) {
	t.Parallel()
	const secret = "private-token-for-test"
	tests := []struct {
		name, address, link string
		mode                os.FileMode
		wantErr             bool
	}{
		{"Success: exact loopback", "127.0.0.1:37221\n", "", 0600, false},
		{"Error: remote endpoint", "192.0.2.1:37221", "", 0600, true},
		{"Error: resolution not permitted", "localhost:37221", "", 0600, true},
		{"Error: zero port", "127.0.0.1:0", "", 0600, true},
		{"Error: token symlink", "127.0.0.1:37221", "token", 0600, true},
		{"Error: public token", "127.0.0.1:37221", "", 0644, true},
	}
	for _, test := range tests {
		dir := filepath.Join(t.TempDir(), "session")
		if err := os.Mkdir(dir, 0700); err != nil {
			t.Fatal(err)
		}
		for name, value := range map[string]string{"endpoint": test.address, "ca.pem": "CA", "token": secret} {
			path := filepath.Join(dir, name)
			if name == test.link {
				if err := os.Symlink("ca.pem", path); err != nil {
					t.Fatal(err)
				}
				continue
			}
			if err := os.WriteFile(path, []byte(value), 0600); err != nil {
				t.Fatal(err)
			}
			if name == "token" {
				if err := os.Chmod(path, test.mode); err != nil {
					t.Fatal(err)
				}
			}
		}
		s, err := localSession(t.Context(), dir)
		if (err != nil) != test.wantErr || err != nil && strings.Contains(err.Error(), secret) {
			t.Errorf("%s: unexpected error outcome", test.name)
		}
		if test.wantErr && (s.endpoint != "" || s.ca != nil || s.token != nil) {
			t.Errorf("%s: partial session escaped a discovery failure", test.name)
		}
		if !test.wantErr && (string(s.token) != secret || s.endpoint != "127.0.0.1:37221" || string(s.ca) != "CA") {
			t.Errorf("%s: incorrect discovery", test.name)
		}
	}
}

// TestLocalSessionCanceled requires a stopped CLI call to return cancellation without discovering any settings.
func TestLocalSessionCanceled(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	in := strings.NewReader("unread")
	err := run(ctx, []string{"-local-session", filepath.Join(t.TempDir(), "absent"), "snapshot"}, in, io.Discard, io.Discard)
	if !errors.Is(err, context.Canceled) || in.Len() != len("unread") {
		t.Fatal("canceled discovery consulted a file or consumed input", err)
	}
}

// TestLocalQueryKey refuses a malformed idempotency key before consuming a query plan from stdin.
func TestLocalQueryKey(t *testing.T) {
	t.Parallel()
	in := strings.NewReader("unread")
	args := []string{"-local-session", "/unused", "query", "\xff", "2030-01-01T00:00:00Z", "-"}
	if err := run(t.Context(), args, in, io.Discard, io.Discard); err == nil || in.Len() != len("unread") {
		t.Fatal("invalid query key was not refused before plan input", err)
	}
}

// TestLocalSessionFlags checks even explicitly empty connection overrides are refused before filesystem discovery
// or a credential read, rather than being silently combined with session credentials.
func TestLocalSessionFlags(t *testing.T) {
	t.Parallel()
	for _, flag := range []string{"-endpoint=", "-ca=", "-cert=", "-key="} {
		in := bytes.NewBufferString("untouched")
		err := run(t.Context(), []string{"-local-session", "/unused", flag, "snapshot"}, in, io.Discard, io.Discard)
		if err == nil || !strings.Contains(err.Error(), "cannot be combined") || in.String() != "untouched" {
			t.Errorf("%s: mixed connection sources not refused before discovery", flag)
		}
	}
}
