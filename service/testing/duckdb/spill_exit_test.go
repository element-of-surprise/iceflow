package duckdb_test

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"flag"
	"io"
	"maps"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"syscall"
	"testing"
	"time"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/gostdlib/db/safe"
	"github.com/gostdlib/db/sqldb"
)

// TestDisposableSpillExit checks that a killed child's spill files survive its exit and a fresh child's normal
// shutdown unchanged in name, identity, size and content. The fresh child must remove its own native-created
// directory, not merely empty it. Neither child opens the other's directory.
func TestDisposableSpillExit(t *testing.T) {
	if args := flag.Args(); len(args) == 1 && args[0] == "iceflow-spill-child" {
		runSpillChild(t)
		return
	}
	t.Parallel()
	first, second := t.TempDir(), t.TempDir()
	before := checkSpillExit(t, first, true)
	orphan := filepath.Join(first, "spill")
	checkSpillExit(t, second, false)
	if !maps.EqualFunc(before, spillImages(t, orphan), sameSpillImage) {
		t.Fatal("fresh child changed the orphaned native file inventory")
	}
}

// spillImage identifies a regular scratch file and hashes its bytes at a fixture barrier.
type spillImage struct {
	info   os.FileInfo
	digest [sha256.Size]byte
}

// spillImages streams every regular file in the fixture-owned directory, including empty files.
func spillImages(t *testing.T, dir string) map[string]spillImage {
	t.Helper()
	out := make(map[string]spillImage)
	for name, info := range spillInventory(t, dir) {
		f, err := os.Open(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		h := sha256.New()
		n, readErr := io.Copy(h, f)
		if err := errors.Join(readErr, f.Close()); err != nil || n != info.Size() {
			t.Fatalf("read scratch %q: %d bytes, want %d: %v", name, n, info.Size(), err)
		}
		out[name] = spillImage{info, [sha256.Size]byte(h.Sum(nil))}
	}
	return out
}

// sameSpillImage compares filesystem identity as well as length and exact-byte digest.
func sameSpillImage(a, b spillImage) bool {
	return os.SameFile(a.info, b.info) && a.info.Size() == b.info.Size() && a.digest == b.digest
}

// checkSpillExit observes populated scratch before allowing a clean close or killing its own child. It joins
// the process before checking that the killed child's files are unchanged or the clean child's directory is absent.
func checkSpillExit(t *testing.T, work string, kill bool) map[string]spillImage {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, exe, "-test.run=^TestDisposableSpillExit$", "--", "iceflow-spill-child")
	cmd.Dir = work
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if cmd.ProcessState == nil {
			cancel()
			_ = cmd.Wait()
		}
	}()
	signal, err := bufio.NewReader(out).ReadString('\n')
	if err != nil || signal != "populated\n" {
		t.Fatalf("child did not reach spill barrier: %q, %v", signal, err)
	}
	dir := filepath.Join(cmd.Dir, "spill")
	if got, err := populatedScratch(dir); !got || err != nil {
		t.Fatalf("no scratch in held child: %t, %v", got, err)
	}
	var before map[string]spillImage
	if kill {
		before = spillImages(t, dir)
		if len(before) == 0 {
			t.Fatal("child lost scratch before kill")
		}
		if err := cmd.Process.Kill(); err != nil {
			t.Fatal(err)
		}
	} else if _, err := in.Write([]byte{1}); err != nil {
		t.Fatal(err)
	}
	err = cmd.Wait()
	var exit *exec.ExitError
	if ctx.Err() != nil || (kill && !errors.As(err, &exit)) || (!kill && err != nil) {
		t.Fatalf("kill=%t: wrong process exit: %v, %v: %s", kill, err, ctx.Err(), stderr.Bytes())
	}
	if kill && (runtime.GOOS == "darwin" || runtime.GOOS == "linux") {
		status, ok := exit.Sys().(syscall.WaitStatus)
		if !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
			t.Fatalf("expected SIGKILL after the spill barrier, got %v", exit.ProcessState)
		}
	}
	if !kill {
		if _, err := os.Lstat(dir); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("normal exit did not remove the native-created spill directory: %v", err)
		}
		return nil
	}
	if !maps.EqualFunc(before, spillImages(t, dir), sameSpillImage) {
		t.Fatal("scratch inventory changed after process kill")
	}
	return before
}

// runSpillChild opens an in-memory engine in the parent's private working directory and keeps its table live
// across the readiness handshake. Only a one-byte release requests normal cleanup.
func runSpillChild(t *testing.T) {
	t.Helper()
	settings := url.Values{"threads": {"1"}, "memory_limit": {"16MiB"}, "temp_directory": {"spill"}, "max_temp_directory_size": {"96MiB"}}
	db, err := sqldb.Open("duckdb", "?"+settings.Encode(), sqldb.NewDialect(sqldb.QuestionMark, sqldb.DoubleQuoteIdent))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	}()
	if _, err := db.Exec(t.Context(), safe.NewSafe("SET enable_external_access = false")); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(t.Context(), safe.NewSafe("CREATE TABLE probe AS SELECT i, md5(i::VARCHAR) AS k FROM range(1048576) r(i)")); err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(os.Stdout, "populated\n"); err != nil {
		t.Fatal(err)
	}
	var release [1]byte
	if _, err := io.ReadFull(os.Stdin, release[:]); err != nil || release[0] != 1 {
		t.Fatal("invalid fixture release", release, err)
	}
}
