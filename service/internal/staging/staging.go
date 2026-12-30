// Package staging owns private, reservation-backed local staging files. [New] charges a file's whole declared
// logical-byte ceiling to a shared [disk.Ledger] before it touches the filesystem, [File.Write] appends within that
// ceiling, [File.Seal] irreversibly ends appending and reports the [Content] of the appended bytes, and [File.Close]
// removes the file and credits the charge back only after every cleanup step has verifiably succeeded. [NewScope]
// creates a [Scope], which owns one fresh private directory in a trusted parent and a bounded count of Files that
// [Scope.NewFile] creates in it; [Scope.Close] cleans up those Files and then that directory. [ObserveSpace] reports
// the [Space] that the operating system counts for the filesystem that contains a directory.
//
// It bounds logical bytes, and a Scope's count of Files, only. Block allocation, filesystem metadata and other
// overhead, usable quotas, and the disk use of native engines such as DuckDB and Raft are neither measured nor
// enforced here. ObserveSpace reports the operating system's space counters for a filesystem, but nothing enforces
// them, and they establish no quota and reserve nothing. The package does not prove that the caller owns a Directory
// or a Parent, discover, adopt or reuse an existing directory, create or clean an instance directory, clean the files
// of other or dead process incarnations, defend against another actor in a directory, or grant admission, a snapshot
// lifetime or any authority.
//
// The public cache's optional disk tier is the only production consumer. A cache whose disk limit is positive creates
// one Scope, whose Parent is the configured temporary root itself rather than a per-instance directory, and creates
// each spill File through [Scope.NewFile], charged to the one Ledger that the application's composition constructs
// and passes to the cache alone; a memory-only cache creates nothing here. That Ledger therefore bounds only the
// cache's staging Files, not a combined or physical disk use of every owner. No production code calls [New] directly
// or ObserveSpace yet. The public cache's Close is the only production caller of [Scope.Close]: once the cache owns no
// entry, Close closes the cache's Scope and with it the Scope's directory. No production code closes the cache yet,
// because the application's Shutdown and its cleanup after a failed composition are still placeholders, so a running
// service never closes that Scope or removes its directory.
//
// Operating-system failures keep their causes and are classified by the errno that they wrap: ENOENT is NotFound,
// EACCES and EPERM are a permanent Unauthorized, ENOTDIR, ELOOP and ENAMETOOLONG are a permanent InvalidArgument,
// ENOSPC and EDQUOT are a retryable resource ResourceExhausted, and a known transient errno is TemporaryUnavailable.
// A Write refused with EFBIG is permanent ResourceExhausted. Any other unexpected errno is Internal,
// as is a failure without one, such as a short write or [os.OpenRoot]'s
// refusal of a Directory or Parent that exists but is not a directory. A retryable full-disk or transient failure
// carries warning-level log metadata; a failure to close a descriptor is permanent whatever its errno and keeps the
// default error level. [Scope.Close] alone treats a refusal to remove its own directory because it is not empty as a
// retryable TemporaryUnavailable; [ObserveSpace] alone treats a query refused with ENOSYS, EOPNOTSUPP or EOVERFLOW, an
// unusable report and an unsupported platform as a permanent storage UnsupportedOperation; and [File.Seal] treats
// file bytes that end before, or continue past, the appended length as a permanent storage ObjectUnavailable, and an
// impossible read count, or a final read that reports neither a byte nor an error, as Internal. The package itself logs
// nothing.
package staging

import (
	"crypto/rand"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"unicode/utf8"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/disk"
	"github.com/gostdlib/base/concurrency/sync"
)

// Args holds the required inputs of [New].
type Args struct {
	// Directory is the absolute path of an existing directory that the caller has already established as its own
	// exclusive, private, disposable storage. It must be nonempty, valid UTF-8 and free of NUL bytes, and it is used as
	// written: New neither cleans, resolves nor creates it. No other actor may rename, link, open, write or remove the
	// files that New creates there, and the filesystem must honor ordinary local-file operations; these are
	// preconditions that New neither checks nor defends.
	Directory string
	// Ledger is the shared disposable-disk account that the file's ceiling is charged to. The zero Ledger is invalid.
	Ledger disk.Ledger
	// Bytes is the file's whole logical-byte ceiling, which New reserves before it touches the filesystem and which
	// bounds the sum of every append. It must be positive.
	Bytes int64
}

// validate returns a plain error unless a's directory is a nonempty absolute UTF-8 path without NUL bytes, its Ledger
// is not the zero Ledger and its byte ceiling is positive.
func (a Args) validate() error {
	if err := checkPath("staging directory", a.Directory); err != nil {
		return err
	}
	switch {
	case a.Ledger == (disk.Ledger{}):
		return errors.New("staging file charged to the zero disk Ledger")
	case a.Bytes <= 0:
		return fmt.Errorf("staging file ceiling of %d bytes is not positive", a.Bytes)
	}
	return nil
}

// checkPath returns a plain error that names path as what unless path is a nonempty absolute UTF-8 path without NUL
// bytes. It neither cleans nor resolves path.
func checkPath(what, path string) error {
	switch {
	case path == "":
		return fmt.Errorf("%s is empty", what)
	case !utf8.ValidString(path):
		return fmt.Errorf("%s %q is not valid UTF-8", what, path)
	case strings.IndexByte(path, 0) >= 0:
		return fmt.Errorf("%s %q contains a NUL byte", what, path)
	case !filepath.IsAbs(path):
		return fmt.Errorf("%s %q is not absolute", what, path)
	}
	return nil
}

// descriptor is the private I/O seam of an open staging file. [*os.File] implements it; tests wrap one to schedule
// failures.
type descriptor interface {
	// Write writes p at the file's current offset and returns the count of bytes written, as [os.File.Write] does.
	Write(p []byte) (int, error)
	// ReadAt reads into p from byte offset off, as [os.File.ReadAt] does.
	ReadAt(p []byte, off int64) (int, error)
	// Close closes the descriptor, as [os.File.Close] does. It is called at most once.
	Close() error
}

// directory is the private seam of an opened staging directory. [*os.Root] implements it; tests wrap one to schedule
// failures.
type directory interface {
	// OpenFile opens name in the directory, as [os.Root.OpenFile] does.
	OpenFile(name string, flag int, perm os.FileMode) (*os.File, error)
	// Remove removes name from the directory, as [os.Root.Remove] does.
	Remove(name string) error
	// Close closes the directory, as [os.Root.Close] does. It is called at most once.
	Close() error
}

// state is the shared state of every copy of one [File].
type state struct {
	// mu serializes the file's I/O and cleanup and guards every field below it. It is held across this file's own I/O
	// and is never held while the Ledger's lock is taken. A [Scope]'s lock may be held while mu is taken, never the
	// reverse: nothing takes a Scope's lock while holding mu.
	mu sync.Mutex
	// grant holds the file's whole ceiling charged until Close verifies cleanup. It never changes.
	grant disk.Reservation
	// name is the private single-component name of the file in dir. It never changes.
	name string
	// limit is the file's positive logical-byte ceiling. It never changes.
	limit int64

	// file is the open descriptor, or nil once Close has made its only attempt to close it.
	file descriptor
	// dir is the opened staging directory, or nil once Close has made its only attempt to close it, which follows the
	// removal of name.
	dir directory
	// written is the count of bytes appended so far, never more than limit. It no longer changes once sealed is set.
	written int64
	// sealed records that a Seal has started, after which no write reaches file. It is never cleared.
	sealed bool
	// closing records that only cleanup is allowed after Close starts or the descriptor loses append accounting.
	closing bool
	// removed records that name has been removed from dir or was found absent there.
	removed bool
	// fileErr is the error, if any, of the only attempt to close file. Every later Close returns it again.
	fileErr error
	// dirErr is the error, if any, of the only attempt to close dir. Every later Close returns it again.
	dirErr error
	// done records that a Close has released grant, after every cleanup step succeeded. A [Scope] observes it through
	// completed to drop the file and free its slot.
	done bool
}

// outcome reports how far a [File] or [Scope] operation got under its state's lock, so that its error can be built
// after the lock is released.
type outcome uint8

const (
	// outcomeRan reports that the operation reached its I/O, so its I/O result stands.
	outcomeRan outcome = iota
	// outcomeClosed reports that only cleanup is allowed, so the operation did nothing.
	outcomeClosed
	// outcomeFull reports that a write did not fit the room left of the ceiling, or that a scope already held its
	// whole count of Files, so the operation did nothing.
	outcomeFull
	// outcomeDone reports that the operation's context was done. A [File.Write], a [File.ReadAt] or a [Scope.NewFile]
	// reports it only before any I/O, so the operation did nothing. A [File.Seal] reports it either before setting the
	// file's seal, so it did nothing, or after reads that did not fail, so the seal that it set stays set and the bytes
	// of those reads are discarded.
	outcomeDone
	// outcomeSealed reports that a Seal had started, so a write did nothing.
	outcomeSealed
	// outcomeInvalidCount reports that a descriptor returned an impossible write count; only cleanup remains safe.
	outcomeInvalidCount
)

// File is a copyable, opaque handle to one private staging file that [New] or [Scope.NewFile] created. Copies share the
// file, its reservation, its appended-byte count, its seal and its cleanup, so a Write through any copy consumes the
// ceiling for all of them, a Seal through any copy ends appending for all of them and a Close through any copy closes
// the file for all of them. Its methods are safe for concurrent use: operations on one file are serialized, and none
// waits for another file's I/O. The zero File is invalid.
//
// File exposes neither the file's path nor its descriptor. Its methods take an explicit context and therefore do not
// implement [io.Writer], [io.ReaderAt] or [io.Closer]; an integration adapts them with its own operation's context.
type File struct {
	// s is the shared state, or nil for the zero File.
	s *state
}

// New reserves a.Bytes against a.Ledger, opens a.Directory and, in it, exclusively creates one empty file with
// permission 0600 and a fresh random single-component name, and returns the [File] that owns the file, the opened
// directory and the reservation. Creation is attempted once: a name collision is not retried.
//
// Invalid [Args] fail with a permanent InvalidArgument error before anything is reserved. A refused reservation is
// returned as the Ledger classified it, and nothing on the filesystem is touched. If the directory cannot be opened or
// the file cannot be created, New closes the directory if it opened it and releases the reservation, since no file
// holds its bytes, and returns the failure classified as the package documentation describes, joined with any failure
// to close the directory. Every error returns the zero File.
//
// Only the reservation observes ctx's cancellation: once it is granted, New completes its filesystem steps, and ctx
// otherwise supplies diagnostics. New retains no context. The caller owns the returned File and must [File.Close] it;
// until a Close succeeds, its bytes stay charged.
func New(ctx context.Context, a Args) (File, error) {
	return create(ctx, a, openRoot)
}

// create is [New] with open opening the directory, so that tests can wrap the directory it returns.
func create(ctx context.Context, a Args, open func(dir string) (directory, error)) (File, error) {
	if err := a.validate(); err != nil {
		return File{}, errors.ErrInvalidArgument(ctx, err)
	}
	return stage(ctx, a.Ledger, a.Bytes, func() (directory, error) { return open(a.Directory) })
}

// stage reserves bytes against l, opens a staging directory with open and, in it, exclusively creates one empty file
// with permission 0600 and a fresh random single-component name, once, and returns the [File] that owns the file, the
// opened directory and the reservation. Its callers have checked that bytes is positive and l is not the zero Ledger,
// and open returns a nil directory, never a typed nil, with any error. A refused reservation is returned as the
// Ledger classified it before open is called, and a later failure is undone by [abandon]. Only the reservation
// observes ctx's cancellation, and stage retains no context.
func stage(ctx context.Context, l disk.Ledger, bytes int64, open func() (directory, error)) (File, error) {
	grant, err := l.Reserve(ctx, bytes)
	if err != nil {
		return File{}, err
	}
	dir, err := open()
	if err != nil {
		return File{}, abandon(ctx, fmt.Errorf("opening staging directory: %w", err), grant, nil)
	}
	name := "stage-" + rand.Text()
	file, err := dir.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
	if err != nil {
		return File{}, abandon(ctx, fmt.Errorf("creating staging file: %w", err), grant, dir)
	}
	return File{s: &state{grant: grant, name: name, limit: bytes, file: file, dir: dir}}, nil
}

// openRoot opens dir as an [os.Root]. It returns a nil directory, never a typed nil, with any error.
func openRoot(dir string) (directory, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	return root, nil
}

// abandon undoes a [stage] that created no file: it closes dir unless it is nil, releases grant, which no file holds
// bytes for, and returns cause classified by osError, joined with any failure of that cleanup.
func abandon(ctx context.Context, cause error, grant disk.Reservation, dir directory) error {
	var cleanup []error
	if dir != nil {
		if err := dir.Close(); err != nil {
			cleanup = append(cleanup, closeError(ctx, "staging directory", err))
		}
	}
	if err := grant.Release(ctx); err != nil {
		cleanup = append(cleanup, err)
	}
	return joined(osError(ctx, cause), errors.Join(cleanup...))
}

// Write appends all of p to the file, or none of it if p does not fit: a p longer than the bytes that earlier writes
// through every copy of f left of the file's ceiling fails with a permanent request ResourceExhausted error, returns 0
// and changes nothing. Otherwise ctx is checked immediately before the write, once f's earlier operations have
// finished: a done ctx fails with a Canceled or DeadlineExceeded request error that keeps ctx's error as its cause, and
// writes nothing. Cancellation interrupts neither a wait for f nor a write already started, and a write that completes
// stands even if ctx ends meanwhile.
//
// Write returns the count of bytes actually written, which a failure can leave short of len(p); those bytes remain in
// the file and count against its ceiling. A write that ends short without an error reports [io.ErrShortWrite], and a
// write refused with EFBIG returns permanent ResourceExhausted: freeing other files cannot raise a single-file
// size limit. Other write failures are classified as the package documentation describes. A Write through the zero
// File, or once a [File.Seal] or Close through any copy has started, fails with a permanent InvalidArgument error
// before any other check and without reaching the file. An impossible descriptor count returns zero and Internal,
// retaining any descriptor error. With the appended length then unknown, every copy permits only cleanup.
// No failure releases the reservation.
func (f File) Write(ctx context.Context, p []byte) (int, error) {
	if f.s == nil {
		return 0, errors.ErrInvalidArgument(ctx, errors.New("staging write through the zero File"))
	}
	n, room, at, err := f.s.write(ctx, p)
	switch at {
	case outcomeInvalidCount:
		return 0, errors.E(ctx, errors.CatInternal, errors.TypeInternal, err)
	case outcomeClosed:
		return 0, errors.ErrInvalidArgument(ctx, errors.New("staging write through a closed File"))
	case outcomeSealed:
		return 0, errors.ErrInvalidArgument(ctx, errors.New("staging write through a sealed File"))
	case outcomeFull:
		cause := fmt.Errorf("staging write of %d bytes exceeds the %d bytes left of a %d-byte ceiling", len(p), room, f.s.limit)
		return 0, errors.E(ctx, errors.CatRequest, errors.TypeResourceExhausted, errors.Join(cause, errors.ErrPermanent))
	case outcomeDone:
		return 0, contextError(ctx, err)
	}
	if err != nil {
		if errors.Is(err, syscall.EFBIG) {
			return n, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted,
				errors.Join(fmt.Errorf("staging file exceeds system file-size limit: %w", err), errors.ErrPermanent))
		}
		return n, osError(ctx, fmt.Errorf("writing staging file: %w", err))
	}
	return n, nil
}

// write appends p to s's file under s.mu, unless s is closing or sealed, p does not fit the room left of s's ceiling or
// ctx is done; at reports which, along with that room and ctx's error. Otherwise at is outcomeRan, n is the write's
// count that written grows by, and err is its error, or io.ErrShortWrite for a short write without one. An
// impossible count instead returns outcomeInvalidCount, disables further I/O and leaves the entire ceiling charged.
func (s *state) write(ctx context.Context, p []byte) (n int, room int64, at outcome, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		return 0, 0, outcomeClosed, nil
	}
	if s.sealed {
		return 0, 0, outcomeSealed, nil
	}
	room = s.limit - s.written
	if int64(len(p)) > room {
		return 0, room, outcomeFull, nil
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return 0, room, outcomeDone, ctxErr
	}
	n, err = s.file.Write(p)
	if n < 0 || n > len(p) {
		s.closing = true
		return 0, room, outcomeInvalidCount, errors.Join(fmt.Errorf("staging write of %d bytes reported %d", len(p), n), err)
	}
	s.written += int64(n)
	if n < len(p) && err == nil {
		err = io.ErrShortWrite
	}
	return n, room, outcomeRan, err
}

// ReadAt reads len(p) bytes of the file's data, starting at byte offset off, which must not be negative, into p. It
// returns the count of bytes read and an error whenever that count is short of len(p). A read that reaches the end of
// the data returns exactly [io.EOF], unwrapped and unclassified, as the end-of-input signal, with the bytes read before
// it. Any other failure, including one that wraps or joins io.EOF, is classified as the package documentation
// describes. An impossible descriptor count returns zero and an Internal error retaining the descriptor error;
// a short count without an error returns the reported prefix with an Internal error rather than indicating completion.
//
// ctx is checked immediately before the read, once f's earlier operations have finished: a done ctx fails with a
// Canceled or DeadlineExceeded request error that keeps ctx's error as its cause, and reads nothing. Cancellation
// interrupts neither a wait for f nor a read already started. A ReadAt through the zero File, at a negative offset or
// once Close has started fails with a permanent InvalidArgument error.
func (f File) ReadAt(ctx context.Context, p []byte, off int64) (int, error) {
	switch {
	case f.s == nil:
		return 0, errors.ErrInvalidArgument(ctx, errors.New("staging read through the zero File"))
	case off < 0:
		return 0, errors.ErrInvalidArgument(ctx, fmt.Errorf("staging read at negative offset %d", off))
	}
	n, at, err := f.s.readAt(ctx, p, off)
	switch {
	case at == outcomeClosed:
		return 0, errors.ErrInvalidArgument(ctx, errors.New("staging read through a closed File"))
	case at == outcomeDone:
		return 0, contextError(ctx, err)
	case n < 0 || n > len(p):
		cause := fmt.Errorf("staging read at offset %d reported %d bytes for a %d-byte buffer", off, n, len(p))
		return 0, errors.E(ctx, errors.CatInternal, errors.TypeInternal, errors.Join(cause, err))
	case n < len(p) && err == nil:
		return n, errors.E(ctx, errors.CatInternal, errors.TypeInternal, io.ErrUnexpectedEOF)
	case err == io.EOF:
		// Only the exact io.EOF is the end of the data; an error that merely wraps or joins it is a failure.
		return n, io.EOF
	case err != nil:
		return n, osError(ctx, fmt.Errorf("reading staging file: %w", err))
	}
	return n, nil
}

// readAt reads into p from byte offset off of s's file under s.mu, unless s is closing or ctx is done; at reports
// which, along with ctx's error. Otherwise at is outcomeRan, and n and err are the read's own results.
func (s *state) readAt(ctx context.Context, p []byte, off int64) (n int, at outcome, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		return 0, outcomeClosed, nil
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return 0, outcomeDone, ctxErr
	}
	n, err = s.file.ReadAt(p, off)
	return n, outcomeRan, err
}

// Close ends the file for every copy of f and cleans it up. Once f's earlier operations have finished, Close starts
// closing, after which every Write, ReadAt and Seal through any copy fails. It then closes the file's descriptor,
// removes the file's private name from the directory that New or [Scope.NewFile] opened, even if an ancestor of that
// directory's path has since been renamed, and closes that directory, in that order. Close ignores ctx's deadline and
// cancellation; ctx supplies only diagnostics. It is synchronous local I/O without a time bound.
//
// Close releases the reservation only after the descriptor and the directory have each been closed without error and
// the name has been removed or found already absent. Absence joined with a separate failure does not release
// the reservation. A Close that returns nil does so only after that release, which
// it then records under the file's lock so that the [Scope] that created the file, if any, may drop it and free its
// slot; later and concurrent Closes through any copy then also return nil without releasing it again.
//
// Each descriptor is closed at most once, even when closing it fails, because retrying a close is unsafe. A failure to
// close the file or the directory is therefore permanent: every later Close returns it again, and the reservation
// stays charged for the Ledger's lifetime, though Close still removes the name if it can. After a failure to remove
// the name, the directory stays open, and a later Close retries only the removal, never a close or a write. Close
// returns every independent failure, joined, each classified as the package documentation describes; the first of
// them decides the classification. A Close of the zero File fails with a permanent InvalidArgument error.
func (f File) Close(ctx context.Context) error {
	if f.s == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("staging close of the zero File"))
	}
	fileErr, removeErr, dirErr := f.s.close()
	var errs []error
	if fileErr != nil {
		errs = append(errs, closeError(ctx, "staging file", fileErr))
	}
	if removeErr != nil {
		errs = append(errs, osError(ctx, fmt.Errorf("removing staging file: %w", removeErr)))
	}
	if dirErr != nil {
		errs = append(errs, closeError(ctx, "staging directory", dirErr))
	}
	if len(errs) > 0 {
		return joined(errs[0], errors.Join(errs[1:]...))
	}
	if err := f.s.grant.Release(ctx); err != nil {
		return err
	}
	f.s.mu.Lock()
	f.s.done = true
	f.s.mu.Unlock()
	return nil
}

// close starts s's closing under s.mu and makes each cleanup step that remains: the only attempt to close the
// descriptor, an attempt to remove the name unless it is already gone, and, once the name is gone, the only attempt to
// close the directory. It returns the kept errors of the two closes and the error, if any, of this call's removal; a
// removal that reports only absence succeeds. An independent removal fault keeps the name owned for retry.
func (s *state) close() (fileErr, removeErr, dirErr error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closing = true
	if s.file != nil {
		s.fileErr = s.file.Close()
		s.file = nil
	}
	if !s.removed {
		if err := s.dir.Remove(s.name); err != nil && !onlyAbsent(err) {
			removeErr = err
		} else {
			s.removed = true
		}
	}
	if s.removed && s.dir != nil {
		s.dirErr = s.dir.Close()
		s.dir = nil
	}
	return s.fileErr, removeErr, s.dirErr
}

// onlyAbsent reports whether every cause of a removal error indicates absence. One ENOENT in a joined failure
// does not establish that cleanup succeeded.
func onlyAbsent(err error) bool {
	for err != nil {
		switch e := err.(type) {
		case interface{ Unwrap() []error }:
			causes := e.Unwrap()
			for _, cause := range causes {
				if !onlyAbsent(cause) {
					return false
				}
			}
			return len(causes) != 0
		case interface{ Unwrap() error }:
			err = e.Unwrap()
		default:
			return errors.Is(err, fs.ErrNotExist)
		}
	}
	return false
}

// completed reports whether a Close of s's file has released its grant after every cleanup step succeeded. It takes
// s.mu, so it waits for any operation in progress on the file.
func (s *state) completed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.done
}

// joined returns err, an already classified error, alone when cleanup is nil, and otherwise joined with cleanup, the
// failure of the cleanup that followed it. err is the first error that a search of the result finds, so
// [errors.Details] reports err's classification and permanence. An [errors.Is] search of the result for
// [errors.ErrPermanent] traverses every joined error, however, so it also finds a permanent cleanup failure, such as a
// failed close, when err itself is retryable.
func joined(err, cleanup error) error {
	if cleanup == nil {
		return err
	}
	return errors.Join(err, cleanup)
}

// closeError classifies err, the failure of the only attempt to close what, as osError does, but always as permanent:
// a close is never retried, so whether the descriptor was released stays uncertain. Being permanent, it keeps the
// error log level even when its errno is otherwise transient.
func closeError(ctx context.Context, what string, err error) error {
	return osError(ctx, errors.Join(fmt.Errorf("closing %s: %w", what, err), errors.ErrPermanent))
}

// osError classifies err, the failure of an operating-system step, keeping it as the cause, by the errno that it
// wraps, as the package documentation describes. An [errors.ErrPermanent] that err wraps makes the classification
// permanent, and a full-disk or transient failure takes its log level from [severity].
func osError(ctx context.Context, err error) error {
	errno, ok := errors.AsType[syscall.Errno](err)
	if !ok {
		return errors.E(ctx, errors.CatInternal, errors.TypeInternal, err)
	}
	switch errno {
	case syscall.ENOENT:
		return errors.E(ctx, errors.CatStorage, errors.TypeNotFound, err)
	case syscall.EACCES, syscall.EPERM:
		return errors.E(ctx, errors.CatStorage, errors.TypeUnauthorized, errors.Join(err, errors.ErrPermanent))
	case syscall.ENOTDIR, syscall.ELOOP, syscall.ENAMETOOLONG:
		return errors.ErrInvalidArgument(ctx, err)
	case syscall.ENOSPC, syscall.EDQUOT:
		return errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, err, errors.WithLogLevel(severity(err)))
	case syscall.EINTR, syscall.EAGAIN, syscall.EIO, syscall.EBUSY, syscall.EMFILE, syscall.ENFILE, syscall.ENOMEM,
		syscall.ETIMEDOUT:
		return errors.E(ctx, errors.CatStorage, errors.TypeTemporaryUnavailable, err, errors.WithLogLevel(severity(err)))
	}
	return errors.E(ctx, errors.CatInternal, errors.TypeInternal, err)
}

// severity returns the log level for err, a full-disk or transient failure: [errors.LevelWarn], since a caller may
// retry it, unless err wraps [errors.ErrPermanent], as a failed close does, in which case it keeps the default
// [errors.LevelError], since it must not be retried.
func severity(err error) errors.Level {
	if errors.Is(err, errors.ErrPermanent) {
		return errors.LevelError
	}
	return errors.LevelWarn
}

// contextError classifies err, the error of a done context, keeping it as the cause.
func contextError(ctx context.Context, err error) error {
	if errors.Is(err, context.DeadlineExceeded) {
		return errors.E(ctx, errors.CatRequest, errors.TypeDeadlineExceeded, err)
	}
	return errors.E(ctx, errors.CatRequest, errors.TypeCanceled, err)
}
