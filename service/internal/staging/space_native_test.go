//go:build (linux && !android) || (darwin && !ios)

package staging

import (
	"io/fs"
	"os"
	"slices"
	"syscall"
	"testing"

	"github.com/element-of-surprise/iceflow/service/errors"
)

// recorder opens a real directory as openSource does, optionally renames it once it is open, and passes the query and
// the close through to the opened source, recording each call. Each test row uses its own recorder.
type recorder struct {
	// source is the real opened directory that the query and the close pass through to.
	source
	// moveTo, unless empty, is the path to which open renames the directory once it is open.
	moveTo string
	// closeErr, unless nil, is joined to the error of the close, after the real source has been closed.
	closeErr error
	// calls records the name of each call that reached the recorder, in order.
	calls []string
}

// open records an open of directory and opens it with openSource. Once it is open, open renames it to moveTo, unless
// that is empty; a failed rename closes the opened source and returns both failures. It returns the recorder, wrapping
// the opened source, or a nil source with any error.
func (r *recorder) open(directory string) (source, error) {
	r.calls = append(r.calls, "open")
	src, err := openSource(directory)
	if err != nil {
		return nil, err
	}
	if r.moveTo != "" {
		if err := os.Rename(directory, r.moveTo); err != nil {
			return nil, errors.Join(err, src.Close())
		}
	}
	r.source = src
	return r, nil
}

// statfs records the query and passes it through to the real source.
func (r *recorder) statfs() (report, error) {
	r.calls = append(r.calls, "statfs")
	return r.source.statfs()
}

// Close records the close, closes the real source and returns that close's error joined with closeErr.
func (r *recorder) Close() error {
	r.calls = append(r.calls, "close")
	return errors.Join(r.source.Close(), r.closeErr)
}

// TestObserveSpaceDirectory checks ObserveSpace and its native opener against small real temporary directories: that
// a directory's filesystem reports nonnegative counts, any of which may be zero, in which its total bounds its free
// count, which bounds its available count, also when the directory is renamed after its open, so that only its
// descriptor still reaches it; that a missing directory and a regular file are refused at the open; that a failed close
// after a successful query returns the zero Space and keeps the close's failure; and that no case changes or adds
// anything beside the directory's sentinel. A trusted relative symlink followed by ".." must resolve at open time,
// not by lexical path cleaning that would reverse the success and failure of the two linked paths.
func TestObserveSpaceDirectory(t *testing.T) {
	t.Parallel()
	queried := []string{"open", "statfs", "close"}
	tests := []struct {
		name       string
		dir        string
		public     bool
		moveTo     string
		link       bool
		closeErr   error
		wantCalls  []string
		wantCauses []error
		wantErr    bool
	}{
		{name: "Success: directory through ObserveSpace", dir: "/a/dir", public: true},
		{name: "Success: dot-dot after directory link reaches its target parent", dir: "/link/../dir", public: true, link: true},
		{name: "Error: lexically valid path is absent after directory link", dir: "/link/../a/dir", public: true, link: true,
			wantCauses: []error{fs.ErrNotExist}, wantErr: true},
		{name: "Success: directory", dir: "/a/dir", wantCalls: queried},
		{name: "Success: directory renamed after its open", dir: "/a/dir", moveTo: "/a/moved", wantCalls: queried},
		{
			name:       "Error: missing directory",
			dir:        "/a/missing",
			wantCalls:  []string{"open"},
			wantCauses: []error{fs.ErrNotExist},
			wantErr:    true,
		},
		{
			name:       "Error: regular file",
			dir:        "/a/dir/" + sentinel,
			wantCalls:  []string{"open"},
			wantCauses: []error{syscall.ENOTDIR},
			wantErr:    true,
		},
		{name: "Error: close failure", dir: "/a/dir", closeErr: busy, wantCalls: queried, wantCauses: []error{busy}, wantErr: true},
	}
	for _, test := range tests {
		base, dir := fixture(t)
		if test.link {
			if err := os.Symlink("a/dir", base+"/link"); err != nil {
				t.Fatal(err)
			}
		}
		r := &recorder{closeErr: test.closeErr}
		kept := dir
		if test.moveTo != "" {
			r.moveTo, kept = base+test.moveTo, base+test.moveTo
		}

		var got Space
		var err error
		if test.public {
			got, err = ObserveSpace(t.Context(), base+test.dir)
		} else {
			got, err = observe(t.Context(), base+test.dir, r.open)
		}
		if (err != nil) != test.wantErr {
			t.Errorf("TestObserveSpaceDirectory(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		}
		// ObserveSpace documents that it keeps the failure of its open and of its close; this protects those reports,
		// not a classification.
		for _, cause := range test.wantCauses {
			if !errors.Is(err, cause) {
				t.Errorf("TestObserveSpaceDirectory(%s): got err == %v, want it to report %v", test.name, err, cause)
			}
		}
		if err != nil && got != (Space{}) {
			t.Errorf("TestObserveSpaceDirectory(%s): got %+v with an error, want the zero Space", test.name, got)
		}
		ordered := 0 <= got.AvailableBytes && got.AvailableBytes <= got.FreeBytes && got.FreeBytes <= got.TotalBytes
		if err == nil && !ordered {
			t.Errorf("TestObserveSpaceDirectory(%s): got %+v, want 0 <= available <= free <= total", test.name, got)
		}
		if !slices.Equal(r.calls, test.wantCalls) {
			t.Errorf("TestObserveSpaceDirectory(%s): got calls %v, want %v", test.name, r.calls, test.wantCalls)
		}
		if names, err := others(kept); err != nil || len(names) != 0 {
			t.Errorf("TestObserveSpaceDirectory(%s): got entries %v (%v) beside the sentinel, want none", test.name, names, err)
		}
		if test.moveTo != "" {
			if _, err := os.Lstat(dir); !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("TestObserveSpaceDirectory(%s): got %v from the original path, want it gone", test.name, err)
			}
		}
	}
}
