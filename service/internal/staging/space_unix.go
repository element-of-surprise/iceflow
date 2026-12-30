//go:build (linux && !android) || (darwin && !ios)

package staging

import (
	"fmt"
	"os"
	"syscall"

	"github.com/element-of-surprise/iceflow/service/context"
)

// observeSpace is [ObserveSpace] on Linux and Darwin, excluding Android and iOS, which Go's linux and darwin build
// constraints also match: it observes directory through the fileSource that openSource opens.
func observeSpace(ctx context.Context, directory string) (Space, error) {
	return observe(ctx, directory, openSource)
}

// openSource opens directory with one [os.OpenFile] call, read-only with O_DIRECTORY and mode zero, so that the open
// fails rather than open anything that is not a directory, and returns the fileSource that owns the opened file. It
// returns a nil source, never a typed nil, with any error.
func openSource(directory string) (source, error) {
	f, err := os.OpenFile(directory, os.O_RDONLY|syscall.O_DIRECTORY, 0)
	if err != nil {
		return nil, err
	}
	return fileSource{file: f}, nil
}

// fileSource is the [source] of one directory that openSource opened, which it owns exclusively until its Close.
type fileSource struct {
	// file is the opened directory. Its descriptor is used only within [syscall.RawConn.Control], which keeps file
	// alive and the descriptor open for the query, and it is released only by file's Close, never separately.
	file *os.File
}

// statfs makes one [syscall.Fstatfs] call on s's descriptor within [syscall.RawConn.Control], so that the query
// reaches the directory that s opened even if its path has since changed, and returns the platform's report of it.
func (s fileSource) statfs() (report, error) {
	conn, err := s.file.SyscallConn()
	if err != nil {
		return report{}, err
	}
	var st syscall.Statfs_t
	var serr error
	if err := conn.Control(func(fd uintptr) { serr = syscall.Fstatfs(int(fd), &st) }); err != nil {
		return report{}, err
	}
	if serr != nil {
		return report{}, fmt.Errorf("fstatfs: %w", serr)
	}
	return statfsReport(&st), nil
}

// Close closes s's file, and with it the descriptor, as [os.File.Close] does.
func (s fileSource) Close() error {
	return s.file.Close()
}
