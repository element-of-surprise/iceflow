package staging

import (
	"fmt"
	"math"
	"syscall"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// Space is one report of the operating system's space counters, in bytes, for the filesystem that contains a
// directory, as [ObserveSpace] returns it. The three counts come from a single query, not an atomic snapshot, and
// promise nothing about later allocations: concurrent users, capacity shared with other volumes, filesystem, project
// or user quotas, reserved metadata, read-only mounts and native engines can all make a later write fail. A Space is
// a plain value that the caller owns; ObserveSpace retains no copy of it.
type Space struct {
	// TotalBytes is the filesystem's total data capacity, in bytes. It is never negative.
	TotalBytes int64
	// FreeBytes is the filesystem's free space, in bytes, including any that it reserves for privileged use. It is
	// never negative or more than TotalBytes.
	FreeBytes int64
	// AvailableBytes is the free space, in bytes, that the operating system reports as available to an unprivileged
	// process. It is never negative or more than FreeBytes, and it is not a quota that this process may spend alone:
	// other users and limits share it.
	AvailableBytes int64
}

// ObserveSpace reports the [Space] that the operating system counts for the filesystem that contains directory. It
// only observes: it creates, changes and removes nothing, charges no disk Ledger and establishes no usable quota,
// limit, reservation or admission, so a successful observation enables no workload.
//
// directory must be a nonempty absolute UTF-8 path without NUL bytes that names an existing directory that the caller
// trusts. It is used as written: ObserveSpace neither cleans nor resolves it in advance, and the open may follow
// symbolic links in it. ObserveSpace does not prove that trust or defend against another actor in the path.
//
// ObserveSpace is supported on Linux and Darwin only. There, an invalid directory fails with a permanent
// InvalidArgument error, and a done ctx with a Canceled or DeadlineExceeded request error that keeps ctx's error as
// its cause, both before the filesystem is touched. ObserveSpace then opens directory once, read-only with
// O_DIRECTORY, so that anything but a directory is refused; queries its filesystem once with fstatfs on the opened
// descriptor, never through the path again, so that a rename of directory after the open does not change what is
// reported; and closes the descriptor exactly once, even when the query fails or its report cannot be used. Linux's
// counts are in its fragment size, Frsize, and Darwin's in its block size, Bsize; neither platform's optimal transfer
// size is used. A report is used only if its unit is positive, no count is all ones, which is treated as unknown, its
// available count is at most its free count and that at most its total, and every byte count fits an int64. Zero
// counts are valid, and nothing is clamped, rounded or substituted.
//
// A failed open or query is classified as the package documentation describes, except that a query refused with
// ENOSYS, EOPNOTSUPP or EOVERFLOW, and a report that cannot be used, are a permanent storage UnsupportedOperation error
// that wraps [errors.ErrUnsupported]. A failed close is permanent and never retried: it is returned alone after a
// successful query and otherwise joined after the query's failure, which decides the classification. Every error
// returns the zero Space. On every other platform, including Android and iOS, ObserveSpace returns a permanent storage
// UnsupportedOperation error that wraps [errors.ErrUnsupported] before it checks its arguments or touches the
// filesystem.
//
// Once ctx has been checked, ObserveSpace completes its open, query and close synchronously, without a time bound,
// even if ctx ends. It retains no context, starts no goroutine, retries nothing and keeps no state between calls.
func ObserveSpace(ctx context.Context, directory string) (Space, error) {
	return observeSpace(ctx, directory)
}

// source is the one opened directory of an observation, which [ObserveSpace] queries at most once and then closes
// exactly once. On Linux and Darwin it is a fileSource, which owns an [os.File]; tests replace it to schedule
// failures.
type source interface {
	// statfs queries the filesystem that contains the opened directory through the opened descriptor, never through a
	// path, and returns the platform's report. It is called at most once, before Close.
	statfs() (report, error)
	// Close closes the opened directory, as [os.File.Close] does. It is called exactly once, and its failure leaves
	// uncertain whether the descriptor was released.
	Close() error
}

// report is the raw platform report of a filesystem's space that one query returns. Its counts stay unsigned, as the
// platform reports them, until [report.space] validates them.
type report struct {
	// unit is the size in bytes of the blocks that total, free and available count, converted exactly to an int64 from
	// the platform's field. It is used only if it is positive.
	unit int64
	// total is the count of the filesystem's data blocks.
	total uint64
	// free is the count of free blocks, including any reserved for privileged use.
	free uint64
	// available is the count of free blocks available to an unprivileged process.
	available uint64
}

// space converts r into byte counts. It returns a plain error, and the zero Space, if r's unit is not positive, any
// count is all ones, which it treats as unknown, free exceeds total or available exceeds free, or the total's product
// with the unit cannot be represented in an int64. Once the counts are ordered, that bound on the total also bounds
// the free and available products, so every multiplication is exact; nothing is clamped, rounded, wrapped or
// substituted.
func (r report) space() (Space, error) {
	switch {
	case r.unit <= 0:
		return Space{}, fmt.Errorf("filesystem space unit of %d bytes is not positive", r.unit)
	case r.total == math.MaxUint64 || r.free == math.MaxUint64 || r.available == math.MaxUint64:
		return Space{}, errors.New("filesystem space report has an unknown block count")
	case r.free > r.total:
		return Space{}, fmt.Errorf("filesystem space report has %d free blocks of %d in total", r.free, r.total)
	case r.available > r.free:
		return Space{}, fmt.Errorf("filesystem space report has %d available blocks of %d free", r.available, r.free)
	case r.total > uint64(math.MaxInt64/r.unit):
		return Space{}, fmt.Errorf("filesystem space of %d blocks of %d bytes exceeds an int64", r.total, r.unit)
	}
	return Space{
		TotalBytes:     int64(r.total) * r.unit,
		FreeBytes:      int64(r.free) * r.unit,
		AvailableBytes: int64(r.available) * r.unit,
	}, nil
}

// observe is [ObserveSpace] on a supported platform, with open as its opener, so that tests can replace the opened
// directory. open must open directory exactly as written and return a nil source, never a typed nil, with any error.
// observe closes every source that open returns exactly once, and it returns the zero Space with any error.
func observe(ctx context.Context, directory string, open func(directory string) (source, error)) (Space, error) {
	if err := checkPath("filesystem space directory", directory); err != nil {
		return Space{}, errors.ErrInvalidArgument(ctx, err)
	}
	if err := ctx.Err(); err != nil {
		return Space{}, contextError(ctx, err)
	}
	src, err := open(directory)
	if err != nil {
		return Space{}, osError(ctx, fmt.Errorf("opening filesystem space directory: %w", err))
	}
	space, err := measure(ctx, src)
	var cleanup error
	if cerr := src.Close(); cerr != nil {
		cleanup = closeError(ctx, "filesystem space directory", cerr)
	}
	switch {
	case err != nil:
		return Space{}, joined(err, cleanup)
	case cleanup != nil:
		return Space{}, cleanup
	}
	return space, nil
}

// measure queries src once and converts its report. It classifies a failed query with queryError and an unusable
// report as a permanent UnsupportedOperation, returning the zero Space with either. It does not close src.
func measure(ctx context.Context, src source) (Space, error) {
	r, err := src.statfs()
	if err != nil {
		return Space{}, queryError(ctx, fmt.Errorf("querying filesystem space: %w", err))
	}
	space, err := r.space()
	if err != nil {
		return Space{}, unsupported(ctx, err)
	}
	return space, nil
}

// queryError classifies err, the failure of a filesystem space query, keeping it as the cause. ENOSYS, EOPNOTSUPP and
// EOVERFLOW, with which a platform or filesystem refuses to report its space through the query, are a permanent
// UnsupportedOperation, as unsupported makes it; any other failure is classified by osError. Only [ObserveSpace] uses
// it, so the classification of File and Scope failures is unchanged.
func queryError(ctx context.Context, err error) error {
	if errno, ok := errors.AsType[syscall.Errno](err); ok {
		switch errno {
		case syscall.ENOSYS, syscall.EOPNOTSUPP, syscall.EOVERFLOW:
			return unsupported(ctx, err)
		}
	}
	return osError(ctx, err)
}

// unsupported returns cause, which says why a filesystem space observation cannot be made or used, as a permanent
// storage UnsupportedOperation error that also wraps [errors.ErrUnsupported].
func unsupported(ctx context.Context, cause error) error {
	return errors.E(ctx, errors.CatStorage, errors.TypeUnsupportedOperation,
		errors.Join(cause, errors.ErrUnsupported, errors.ErrPermanent))
}
