package staging

import (
	"crypto/rand"
	"fmt"
	"os"
	"slices"
	"syscall"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/disk"
	"github.com/gostdlib/base/concurrency/sync"
)

// ScopeArgs holds the required inputs of [NewScope].
type ScopeArgs struct {
	// Parent is the absolute path of an existing directory that the caller trusts to hold its scopes' directories. It
	// must be nonempty, valid UTF-8 and free of NUL bytes, and it is used as written: NewScope neither cleans, resolves
	// nor creates it. Other scopes may create their own directories beside a scope's, but no other actor may rename,
	// link, open, write or remove the directory that a scope creates or anything in it, and the filesystem must honor
	// ordinary local-file operations; these are preconditions that NewScope neither checks nor defends.
	Parent string
	// Ledger is the shared disposable-disk account that the ceiling of every File of the scope is charged to. The
	// scope shares it and never constructs one. The zero Ledger is invalid.
	Ledger disk.Ledger
	// MaxFiles bounds the count of Files that the scope holds registered at once: those that it created and whose
	// successful Close it has not yet observed. It counts files, not bytes, and must be positive. Nothing is allocated
	// for it in advance.
	MaxFiles int
}

// validate returns a plain error unless a's Parent is a nonempty absolute UTF-8 path without NUL bytes, its Ledger is
// not the zero Ledger and its MaxFiles is positive.
func (a ScopeArgs) validate() error {
	if err := checkPath("staging parent directory", a.Parent); err != nil {
		return err
	}
	switch {
	case a.Ledger == (disk.Ledger{}):
		return errors.New("staging scope charged to the zero disk Ledger")
	case a.MaxFiles <= 0:
		return fmt.Errorf("staging scope limit of %d files is not positive", a.MaxFiles)
	}
	return nil
}

// parentDir is the private seam of a scope's opened parent directory. [rootParent] implements it over an [os.Root];
// tests wrap one to schedule failures.
type parentDir interface {
	// Mkdir creates the directory name in the parent with permission perm before the umask, as [os.Root.Mkdir] does.
	Mkdir(name string, perm os.FileMode) error
	// OpenDir opens the directory name in the parent as a staging directory, as [os.Root.OpenRoot] does. It returns a
	// nil directory, never a typed nil, with any error.
	OpenDir(name string) (directory, error)
	// Remove removes name from the parent without recursion, as [os.Root.Remove] does, so it refuses a directory that
	// is not empty.
	Remove(name string) error
	// Close closes the parent, as [os.Root.Close] does. It is called at most once.
	Close() error
}

// rootParent is the [parentDir] of an opened [os.Root].
type rootParent struct {
	// Root is the opened parent directory, whose Mkdir, Remove and Close rootParent uses as they are.
	*os.Root
}

// OpenDir opens the directory name in p through [os.Root.OpenRoot], so that name is resolved in the directory that p
// opened rather than through p's original path. It returns a nil directory, never a typed nil, with any error.
func (p rootParent) OpenDir(name string) (directory, error) {
	root, err := p.OpenRoot(name)
	if err != nil {
		return nil, err
	}
	return root, nil
}

// openParent opens path as an [os.Root] and returns it as a [parentDir]. It returns a nil parentDir, never a typed
// nil, with any error.
func openParent(path string) (parentDir, error) {
	root, err := os.OpenRoot(path)
	if err != nil {
		return nil, err
	}
	return rootParent{Root: root}, nil
}

// scopeState is the shared state of every copy of one [Scope].
type scopeState struct {
	// mu serializes the scope's file creation, registration and cleanup and guards every field below it. It is held
	// across that I/O, including the reservations, creations and Closes of the scope's Files. A File's lock and the
	// Ledger's lock may be taken while mu is held, but neither a File's operations nor the Ledger ever take mu, so no
	// two locks are ever waited for in the reverse order.
	mu sync.Mutex
	// ledger is the shared account that every File of the scope charges. It never changes.
	ledger disk.Ledger
	// name is the private single-component name of the scope's directory in parent. It never changes.
	name string
	// limit is the positive count of Files that the scope may hold registered at once. It never changes.
	limit int

	// parent is the opened parent directory, or nil once Close has made its only attempt to close it, which follows the
	// removal of name.
	parent parentDir
	// files holds the registered Files in creation order: each File that NewFile created whose successful Close the
	// scope has not yet observed and dropped.
	files []File
	// closing records that Close has started, after which NewFile creates nothing.
	closing bool
	// removed records that name has been removed from parent or was found absent there.
	removed bool
	// parentErr is the error, if any, of the only attempt to close parent. Every later Close returns it again.
	parentErr error
}

// Scope is a copyable, opaque handle to one private staging directory that [NewScope] created and to the Files that
// [Scope.NewFile] created in it. Copies share the directory, the registered Files and their count, and the cleanup,
// so a Close through any copy closes every File created through any copy. Its methods are safe for concurrent use:
// one scope's creation, registration and cleanup are serialized, and the operations of its Files never wait for the
// scope. The zero Scope is invalid.
//
// Scope exposes neither its directory's path or name nor any descriptor or root. It owns only what it created: it
// never discovers, adopts, lists or recursively removes entries, cleans no other scope's or process's files, and
// proves neither a process incarnation nor safety against a hostile filesystem. The public cache constructs one, and
// only one, when its disk tier is enabled.
type Scope struct {
	// s is the shared state, or nil for the zero Scope.
	s *scopeState
}

// NewScope opens a.Parent and, in it, creates one directory with permission 0700, before the umask, and a fresh random
// single-component name, and returns the [Scope] that owns the directory and the opened parent. Creation is attempted
// once: a name collision is neither retried nor adopted, and nothing fallible follows a successful creation. The
// directory charges nothing to a.Ledger, so its own filesystem overhead is outside the Ledger's logical accounting.
//
// Invalid [ScopeArgs] fail with a permanent InvalidArgument error, and a done ctx with a Canceled or DeadlineExceeded
// request error that keeps ctx's error as its cause, both before the filesystem is touched. If the parent cannot be
// opened or the directory cannot be created, NewScope closes the parent if it opened it and returns the failure
// classified as the package documentation describes, joined with any failure to close the parent; an existing name is
// therefore an Internal error. Every error returns the zero Scope.
//
// Once ctx has been checked, NewScope completes its filesystem steps; it retains no context. The caller owns the
// returned Scope and must clean it up with [Scope.Close], which describes what a failed Close leaves behind and which
// of its failures a later Close retries.
func NewScope(ctx context.Context, a ScopeArgs) (Scope, error) {
	return newScope(ctx, a, openParent)
}

// newScope is [NewScope] with open opening the parent, so that tests can wrap the parent it returns.
func newScope(ctx context.Context, a ScopeArgs, open func(path string) (parentDir, error)) (Scope, error) {
	if err := a.validate(); err != nil {
		return Scope{}, errors.ErrInvalidArgument(ctx, err)
	}
	if err := ctx.Err(); err != nil {
		return Scope{}, contextError(ctx, err)
	}
	parent, err := open(a.Parent)
	if err != nil {
		return Scope{}, osError(ctx, fmt.Errorf("opening staging parent directory: %w", err))
	}
	name := "scope-" + rand.Text()
	if err := parent.Mkdir(name, 0o700); err != nil {
		var cleanup error
		if cerr := parent.Close(); cerr != nil {
			cleanup = closeError(ctx, "staging parent directory", cerr)
		}
		return Scope{}, joined(osError(ctx, fmt.Errorf("creating staging scope directory: %w", err)), cleanup)
	}
	return Scope{s: &scopeState{ledger: a.Ledger, name: name, limit: a.MaxFiles, parent: parent}}, nil
}

// NewFile creates one [File] in s's directory and registers it with s. It reserves bytes, the File's whole positive
// logical-byte ceiling, against s's Ledger, opens s's directory through the parent that NewScope opened, never through
// the parent's path, and there exclusively creates one empty file with permission 0600 and a fresh random name, once,
// exactly as [New] does in its Directory. The File has New's semantics: its methods and copies behave exactly as those
// of a File that New created, and a successful [File.Close] releases its own reservation whether or not s is closed.
//
// When s already holds its MaxFiles registered Files, NewFile first drops each one whose successful Close it observes,
// waiting for any operation in progress on it; it never closes a File to make room. If none can be dropped, NewFile
// fails with a retryable resource ResourceExhausted error that carries warning-level log metadata. A NewFile through
// the zero Scope, once Close has started or with a ceiling that is not positive fails with a permanent InvalidArgument
// error, and a done ctx with a Canceled or DeadlineExceeded request error that keeps ctx's error as its cause; none of
// these refusals touches the Ledger or the filesystem. A refused reservation, and a failure to open the directory or
// to create the file, which NewFile undoes as New does, fail as New describes. No failure registers a File or holds a
// slot, and every error returns the zero File.
//
// NewFile waits for s's other creation and cleanup, and then checks ctx before any I/O, as the reservation also does;
// once the reservation is granted, NewFile completes its filesystem steps. It retains no context. Either a Close of
// the returned File or s's Close cleans it up; until a Close of it succeeds, its bytes stay charged.
func (s Scope) NewFile(ctx context.Context, bytes int64) (File, error) {
	switch {
	case s.s == nil:
		return File{}, errors.ErrInvalidArgument(ctx, errors.New("staging file of the zero Scope"))
	case bytes <= 0:
		return File{}, errors.ErrInvalidArgument(ctx, fmt.Errorf("staging file ceiling of %d bytes is not positive", bytes))
	}
	f, at, err := s.s.newFile(ctx, bytes)
	switch at {
	case outcomeClosed:
		return File{}, errors.ErrInvalidArgument(ctx, errors.New("staging file of a closed Scope"))
	case outcomeDone:
		return File{}, contextError(ctx, err)
	case outcomeFull:
		cause := fmt.Errorf("staging scope already holds its limit of %d files", s.s.limit)
		return File{}, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, cause, errors.WithLogLevel(errors.LevelWarn))
	}
	return f, err
}

// newFile creates and registers one File of bytes in s's directory under s.mu, unless s is closing, ctx is done or s
// holds its limit of Files whose successful Close it cannot observe; at reports which, along with ctx's error. Only a
// full s inspects its Files, and it then drops, clearing their entries, those whose Close has released their grant.
// Otherwise at is outcomeRan, and f and err are the results of stage, whose File s registers only on success.
func (s *scopeState) newFile(ctx context.Context, bytes int64) (f File, at outcome, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		return File{}, outcomeClosed, nil
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return File{}, outcomeDone, ctxErr
	}
	if len(s.files) >= s.limit {
		s.files = slices.DeleteFunc(s.files, func(c File) bool { return c.s.completed() })
		if len(s.files) >= s.limit {
			return File{}, outcomeFull, nil
		}
	}
	f, err = stage(ctx, s.ledger, bytes, func() (directory, error) { return s.parent.OpenDir(s.name) })
	if err == nil {
		s.files = append(s.files, f)
	}
	return f, outcomeRan, err
}

// Close ends s for every copy of s and cleans up its Files and its directory. Once s's other creation and cleanup
// have finished, Close starts closing, after which every NewFile through any copy fails. It then calls [File.Close]
// on every registered File, in creation order, attempting each even if an earlier one fails. A File stops its own
// operations only when its Close takes its lock, not when s's Close starts, so an operation in progress on a File
// delays Close. Each File whose Close succeeds has released its own reservation, whatever happens to the rest; s holds
// no reservation of its own. A File whose Close fails stays registered, and a later Close retries it as File.Close
// describes; a File whose descriptor close failed therefore keeps s from ever finishing.
//
// Only once every registered File has closed does Close remove s's directory, without recursion and by its private
// name in the opened parent, even if an ancestor of the parent's path has since been renamed; a directory already
// absent counts as removed unless removal also reported a separate failure. Close never lists, adopts or removes
// anything else. A directory that still holds an entry
// that s did not create is refused, not emptied: that refusal is a retryable storage TemporaryUnavailable error with
// warning-level log metadata that keeps its errno, and a retry can succeed only once the entry's actual owner has
// removed it. Any other failure to remove the directory is classified as the package documentation describes. After
// such a failure the parent stays open, and a later Close retries only the removal. Once the directory is gone, Close
// makes its only attempt to close the parent; a failure to close it is permanent, and every later Close returns it
// again.
//
// Close ignores ctx's deadline and cancellation; ctx supplies only diagnostics. It is synchronous local I/O without a
// time bound, and it starts no background work. A Close that returns nil does so only after every File's reservation
// has been released and the directory and the parent have been cleaned up; later and concurrent Closes through any
// copy then also return nil. Close returns every independent failure, joined: each File's, as File.Close classified
// it, then the removal's or the parent close's. The first of them decides the classification, though an [errors.Is]
// search for [errors.ErrPermanent] finds a permanent failure anywhere among them. A Close of the zero Scope fails with
// a permanent InvalidArgument error.
func (s Scope) Close(ctx context.Context) error {
	if s.s == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("staging close of the zero Scope"))
	}
	errs, removeErr, parentErr := s.s.close(ctx)
	if removeErr != nil {
		errs = append(errs, removeError(ctx, removeErr))
	}
	if parentErr != nil {
		errs = append(errs, closeError(ctx, "staging parent directory", parentErr))
	}
	if len(errs) > 0 {
		return joined(errs[0], errors.Join(errs[1:]...))
	}
	return nil
}

// close starts s's closing under s.mu and makes each cleanup step that remains: a Close, with ctx, of every
// registered File in creation order, keeping only those that fail and clearing the entries of the rest; once none is
// kept, an attempt to remove name unless it is already gone; and, once name is gone, the only attempt to close parent.
// It returns the kept Files' errors, already classified, in creation order, the error, if any, of this call's removal
// and the kept error of the parent's close; only unambiguous absence counts as successful removal.
func (s *scopeState) close(ctx context.Context) (fileErrs []error, removeErr, parentErr error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closing = true
	kept := s.files[:0]
	for _, f := range s.files {
		if err := f.Close(ctx); err != nil {
			kept = append(kept, f)
			fileErrs = append(fileErrs, err)
		}
	}
	clear(s.files[len(kept):])
	s.files = kept
	if len(s.files) > 0 {
		return fileErrs, nil, nil
	}
	if !s.removed {
		if err := s.parent.Remove(s.name); err != nil && !onlyAbsent(err) {
			return nil, err, nil
		}
		s.removed = true
	}
	if s.parent != nil {
		s.parentErr = s.parent.Close()
		s.parent = nil
	}
	return nil, nil, s.parentErr
}

// removeError classifies err, the failure of an attempt to remove a scope's own directory, keeping it as the cause. A
// refusal because the directory is not empty, which wraps ENOTEMPTY or, on some platforms, EEXIST, is a retryable
// storage TemporaryUnavailable with warning-level log metadata: a scope never removes an entry that it did not create,
// so a retry can succeed only once that entry's actual owner has removed it. Any other failure is classified by
// osError.
func removeError(ctx context.Context, err error) error {
	err = fmt.Errorf("removing staging scope directory: %w", err)
	if errno, ok := errors.AsType[syscall.Errno](err); ok && (errno == syscall.ENOTEMPTY || errno == syscall.EEXIST) {
		return errors.E(ctx, errors.CatStorage, errors.TypeTemporaryUnavailable, err, errors.WithLogLevel(errors.LevelWarn))
	}
	return osError(ctx, err)
}
