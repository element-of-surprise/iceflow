package main

import (
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/element-of-surprise/iceflow/internal/input"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/gostdlib/base/values/sizes"
)

// sessionFiles contains one anchored read of the foreground local server's discovery directory.
type sessionFiles struct {
	endpoint  string
	ca, token []byte
}

// localSession accepts only the local server's exact IPv4 loopback endpoint and private file modes. The operator
// must trust the directory's parent. Keeping an os.Root open avoids mixing credentials across a directory rename.
// Cancellation is checked before discovery, between reads and after closing the directory; it cannot interrupt a
// blocked filesystem call. Any discovery or close failure returns no endpoint, trust material or token.
func localSession(ctx context.Context, path string) (s sessionFiles, err error) {
	if err := ctx.Err(); err != nil {
		return s, err
	}
	if !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return s, errors.New("local session requires a clean absolute directory path")
	}
	st, err := os.Lstat(path)
	if err != nil {
		return s, err
	}
	if !st.IsDir() || st.Mode().Perm() != 0700 {
		return s, errors.New("expected a private 0700 local session directory")
	}
	root, err := os.OpenRoot(path)
	if err != nil {
		return s, err
	}
	defer func() {
		err = errors.Join(err, root.Close())
		if err == nil {
			err = ctx.Err()
		}
		if err != nil {
			s = sessionFiles{}
		}
	}()
	actual, err := root.Stat(".")
	if err != nil {
		return s, err
	}
	if !os.SameFile(st, actual) || actual.Mode().Perm() != 0700 {
		return s, errors.New("session directory changed during discovery")
	}
	endpoint, err := sessionFile(ctx, root, "endpoint", 64)
	if err != nil {
		return s, err
	}
	s.endpoint = strings.TrimSuffix(string(endpoint), "\n")
	addr, err := netip.ParseAddrPort(s.endpoint)
	if err != nil || addr.Port() == 0 || addr.Addr().String() != "127.0.0.1" || addr.String() != s.endpoint {
		return sessionFiles{}, errors.New("local session endpoint must be a canonical 127.0.0.1:port")
	}
	s.ca, err = sessionFile(ctx, root, "ca.pem", 32*sizes.KiB)
	if err == nil {
		s.token, err = sessionFile(ctx, root, "token", 16*sizes.KiB+2)
	}
	return s, err
}

// sessionFile bounds a private regular file read through the already-open directory. On Unix its open does
// not wait for a FIFO writer if the name changes after Lstat. Cancellation stops further reads. Errors omit the contents.
func sessionFile(ctx context.Context, root *os.Root, name string, limit int64) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	st, err := root.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !st.Mode().IsRegular() || st.Mode().Perm() != 0600 || st.Size() == 0 || st.Size() > limit {
		return nil, errors.New("expected a bounded private 0600 session file")
	}
	f, err := root.OpenFile(name, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	actual, err := f.Stat()
	if err == nil && (!os.SameFile(st, actual) || actual.Mode().Perm() != 0600) {
		err = errors.New("session file changed during discovery")
	}
	var b []byte
	if err == nil {
		b, err = input.ReadLimited(ctx, f, limit+1)
	}
	if err := errors.Join(err, f.Close()); err != nil {
		return nil, err
	}
	if int64(len(b)) != st.Size() {
		return nil, errors.New("session file size changed during discovery")
	}
	return b, nil
}
