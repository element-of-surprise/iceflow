package cache

import (
	"fmt"
	"io"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/staging"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/concurrency/sync"
)

// backing is the local bytes that an [entry] serves and whose cleanup it owns. Its production bindings are the sealed
// [staging.File] that [newEntry] verified, the [diskBacking] that wraps such a File for the cache's local disk charge
// and the [memoryBacking] of a memory entry; each has that File's semantics. A test may wrap an entry's backing before
// any concurrent use of the entry to schedule faults.
type backing interface {
	// ReadAt reads len(p) bytes of the file from byte offset off into p as [staging.File.ReadAt] does: it returns
	// exactly [io.EOF] at the end of the bytes and every other failure classified.
	ReadAt(ctx context.Context, p []byte, off int64) (int, error)
	// Close closes and removes the file and then releases its reservation as [staging.File.Close] does, ignoring ctx's
	// cancellation; once a Close has succeeded, every later Close returns nil.
	Close(ctx context.Context) error
}

// entryArgs holds the required inputs of [newEntry].
type entryArgs struct {
	// File is the already-owned staging file that holds the object's bytes. Its caller must have finished appending to
	// it and every other use of it. The zero File is invalid.
	File staging.File
	// Object is the trusted, confirmed reference to the immutable object that File must hold: its complete Location,
	// which must not be empty, the expected SHA-256 Digest of its exact bytes and its Size in bytes, which must not be
	// negative. Here a zero Size is the confirmed length of an empty object, not an unknown size. The location and the
	// digest are kept exactly as given: the location is not normalized, and the all-zero digest is a digest, not a
	// marker of absence.
	Object model.ObjectRef
	// Handles is the most handles of the entry that may be open at once. It must be positive. It bounds this entry
	// only and is not an instance-wide handle budget.
	Handles int
	// Buffer is the scratch buffer that the seal reads File into through [staging.File.SealWith], and so the only
	// memory that the seal reads into: each of its reads fills at most len(Buffer) bytes. It must not be empty. It is
	// lent to newEntry only until newEntry returns, which then keeps no reference to it: the caller must neither read
	// nor write it meanwhile and must keep any charge that accounts for it until then. Its bytes afterward are
	// unspecified.
	Buffer []byte
}

// validate returns an error that describes the first invalid field of a, or nil. It checks neither the form of
// Object.Location nor Object.Digest.
func (a entryArgs) validate() error {
	switch {
	case a.File == (staging.File{}):
		return errors.New("cache entry of the zero staging File")
	case a.Object.Location == "":
		return errors.New("cache entry of an object without a location")
	case a.Object.Size < 0:
		return fmt.Errorf("cache entry of an object of %d bytes", a.Object.Size)
	case a.Handles <= 0:
		return fmt.Errorf("cache entry handle bound of %d is not positive", a.Handles)
	case len(a.Buffer) == 0:
		return errors.New("cache entry seal buffer is empty")
	}
	return nil
}

// newEntry seals a.File through [staging.File.SealWith], reading it into a.Buffer, and, if the size and SHA-256 of the
// bytes that the seal read equal a.Object's, returns an entry that owns the file and serves those bytes through at
// most a.Handles open handles at once. Its key is the [model.ObjectKey] of a.Object's location and digest, exactly as
// given. The seal allocates no read buffer of its own, so a.Buffer is all the memory that it reads into.
//
// Invalid [entryArgs] fail with a permanent InvalidArgument error before the seal. A failed seal is returned as
// SealWith classified it, and bytes whose size or digest differs from a.Object's fail with a permanent storage
// ObjectUnavailable error. A seal that refuses before it seals the file, as it does for a ctx that is already done
// when it first checks it, leaves the file sealed or unsealed as it was. Once the seal has sealed the file, the file
// stays sealed for good, so no copy of it can be appended to again, even if the seal then fails, including with a
// Canceled or DeadlineExceeded request error for a ctx that ends after one of its reads, or the bytes differ. Every
// error returns no entry, and newEntry then keeps no reference to a.File or a.Buffer: the caller still owns the file,
// sealed or not, and owes its [staging.File.Close].
//
// On success the entry owns the file's cleanup, and the caller must make no further use of any copy of a.File. The
// file keeps its whole reservation, its declared ceiling rather than its verified size, until the entry's cleanup
// succeeds. If a [staging.Scope] created the file, the caller must keep that Scope open until that cleanup has
// succeeded, since closing the Scope closes the file. newEntry proves neither that the caller owns the file
// exclusively nor that the object is confirmed in Blob storage; both are the caller's preconditions. The seal is
// synchronous local I/O without a time bound, and every one of its reads into a.Buffer has finished when newEntry
// returns. It checks ctx before it seals and after each read that does not fail, but cancellation interrupts neither
// its wait for the file's lock nor a read already started, so a read's failure, or a success after its last check,
// stands even if ctx has ended meanwhile; [staging.File.Seal] defines those checks. newEntry retains no context.
func newEntry(ctx context.Context, a entryArgs) (*entry, error) {
	if err := a.validate(); err != nil {
		return nil, errors.ErrInvalidArgument(ctx, err)
	}
	c, err := a.File.SealWith(ctx, a.Buffer)
	if err != nil {
		return nil, err
	}
	var cause error
	switch {
	case c.Size != a.Object.Size:
		cause = fmt.Errorf("cache entry file holds %d bytes, want %d", c.Size, a.Object.Size)
	case c.SHA256 != a.Object.Digest:
		cause = errors.New("cache entry file's SHA-256 differs from its object's")
	}
	if cause != nil {
		return nil, errors.E(ctx, errors.CatStorage, errors.TypeObjectUnavailable, errors.Join(cause, errors.ErrPermanent))
	}
	e := &entry{
		key:     model.NewObjectKey(a.Object.Location, a.Object.Digest),
		size:    c.Size,
		limit:   a.Handles,
		backing: a.File,
	}
	return e, nil
}

// entry is one verified immutable object, held in local bytes whose cleanup it owns, together with the pins of its open
// handles and of any delivery that [entry.hold] made. Each handle that [entry.acquire] or [entry.share] returns holds
// one pin until its first Close. The entry cleans its bytes up only once [entry.evict] has retired it and it holds no
// pin. Its methods are safe for concurrent use, and it must not be copied.
//
// Locks are always taken in one order: a handle's mu, then its entry's mu, then the staging file's own lock, which the
// backing's methods take. A read holds its handle's mu but not the entry's, which is safe because that open handle's
// pin keeps the entry from cleaning its file up until both the read and the handle's Close have finished.
type entry struct {
	// key is the object's complete identity: its location and expected SHA-256, exactly as newEntry was given them.
	key model.ObjectKey
	// size is the verified length, in bytes, of the object's bytes.
	size int64
	// limit is the most pins that the entry may hold at once.
	limit int
	// backing is the bytes that the entry serves and whose cleanup it owns. It and the fields above never change once
	// the entry is shared, except that its creator, such as the cache's disk spill or a test, may wrap backing before
	// any concurrent use of the entry.
	backing backing

	// mu guards the fields below.
	mu sync.Mutex
	// pins is the count of the entry's open handles and held deliveries.
	pins int
	// evicted reports that evict has retired the entry, which then grants no handle.
	evicted bool
	// cleaned reports that a Close of backing has succeeded, after which the entry never calls it again.
	cleaned bool
}

// acquire returns a new open [Handle] to e's bytes, which holds one pin of e until its first Close. The handle does
// not keep the caller's context. Its cancellation neither closes the handle nor releases its pin.
//
// Under e's lock, acquire refuses an evicted e with a permanent InvalidArgument error, then a done ctx with a Canceled
// or DeadlineExceeded request error that keeps ctx's error as its cause, and then an e that already holds its limit of
// pins with a retryable resource ResourceExhausted error that carries warning-level log metadata. A refusal takes no
// pin and returns the nil Handle. Cancellation does not interrupt the wait for e's lock. The limit is e's own, not an
// instance-wide handle budget, and acquire checks no authorization, registration or other eligibility of its caller;
// those are its caller's preconditions.
func (e *entry) acquire(ctx context.Context) (Handle, error) {
	return e.take(ctx, false)
}

// share returns a new open [Handle] to e's bytes exactly as [entry.acquire] does, except that it also serves an evicted
// e while e holds a pin, which must be one that its caller made with [entry.hold] and still holds: such a delivery
// pin keeps e's bytes from cleanup, so an eviction that raced with the delivery cannot strand its waiters. It refuses
// an evicted e that holds no pin, or whose cleanup has succeeded, with a permanent InvalidArgument error.
func (e *entry) share(ctx context.Context) (Handle, error) {
	return e.take(ctx, true)
}

// take is the body of [entry.acquire] and, with held true, of [entry.share].
func (e *entry) take(ctx context.Context, held bool) (Handle, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.cleaned || (e.evicted && (!held || e.pins == 0)) {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("cache entry acquisition after eviction"))
	}
	if err := ctx.Err(); err != nil {
		return nil, contextError(ctx, err)
	}
	if e.pins >= e.limit {
		cause := fmt.Errorf("cache entry already holds its limit of %d handles", e.limit)
		return nil, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, cause, errors.WithLogLevel(errors.LevelWarn))
	}
	e.pins++
	return &handle{entry: e}, nil
}

// hold takes one delivery pin of e without a handle, so that e's bytes outlive an eviction until the caller has handed
// them to its waiters through [entry.share]; the caller must drop the pin exactly once with [entry.release] and pinned
// true. hold refuses an evicted e with a permanent InvalidArgument error and an e that already holds its limit of pins
// with a retryable resource ResourceExhausted error that carries warning-level log metadata, each taking no pin. It
// performs no I/O.
func (e *entry) hold(ctx context.Context) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.evicted {
		return errors.ErrInvalidArgument(ctx, errors.New("cache entry delivery after eviction"))
	}
	if e.pins >= e.limit {
		cause := fmt.Errorf("cache entry already holds its limit of %d pins", e.limit)
		return errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, cause, errors.WithLogLevel(errors.LevelWarn))
	}
	e.pins++
	return nil
}

// evict retires e for good: every later acquire fails, while e's open handles keep reading. If e then holds no pin,
// evict cleans e's file up; otherwise the Close that releases e's last pin does, so eviction alone proves no removal.
// The cleanup is the file's own Close, which closes and removes it and then releases its whole reservation, only once
// every step has succeeded; it is synchronous local I/O without a time bound, it ignores ctx's cancellation, and ctx
// supplies only diagnostics. The entry itself removes, releases and reserves nothing.
//
// evict returns the cleanup's failure unchanged and leaves the cleanup pending, with the file's whole reservation still
// charged. The failed Close may already have closed the file's descriptor or removed its name, so the file's bytes
// need not remain. A later evict, or a later Close of any of e's handles, retries the cleanup, which, as
// [staging.File.Close] describes, makes only the steps that the file still lacks and closes no descriptor twice. A
// failure that the file reports as permanent, such as a failed descriptor or directory close, is returned again by
// every retry, and the reservation then stays charged. Once a cleanup has succeeded, every later evict returns nil
// without closing the file again.
func (e *entry) evict(ctx context.Context) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.evicted = true
	return e.cleanup(ctx)
}

// release drops one pin of e if pinned reports that the caller still holds one, and then cleans e's file up if e is
// evicted and holds no pin, as [entry.evict] describes, returning that cleanup's failure unchanged. A caller whose pin
// is already released passes pinned as false, so that it can retry a failed cleanup without releasing a pin twice.
func (e *entry) release(ctx context.Context, pinned bool) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if pinned {
		e.pins--
	}
	return e.cleanup(ctx)
}

// cleanup closes e's backing file once e is evicted and holds no pin, unless an earlier Close of it has succeeded, and
// records a success so that the file is never closed again. It returns the close's failure unchanged and leaves the
// cleanup pending for a retry. The caller holds e.mu.
func (e *entry) cleanup(ctx context.Context) error {
	if !e.evicted || e.pins > 0 || e.cleaned {
		return nil
	}
	if err := e.backing.Close(ctx); err != nil {
		return err
	}
	e.cleaned = true
	return nil
}

// handle is one open, read-only [Handle] to an entry's bytes. It holds one pin of the entry from [entry.acquire] until
// its first Close. Its methods are safe for concurrent use, and it must not be copied.
type handle struct {
	// entry is the entry whose pin the handle holds.
	entry *entry

	// mu guards closed and holds the handle's reads and Close one at a time, so that a Close waits for a read in
	// progress and every later read observes that Close. It precedes the entry's lock in the lock order.
	mu sync.Mutex
	// closed reports that a Close has released the handle's pin.
	closed bool
}

// Reader returns an [io.ReaderAt] of h's bytes that h's Close ends: every ReadAt after that Close fails with a
// permanent InvalidArgument error, even while another handle keeps the bytes. The reader exposes only ReadAt, so it can
// neither write nor close nor clean up the file, nor affect another handle. Each ReadAt reads len(p) bytes from byte
// offset off, which must not be negative, into p. A read that reaches the end of the bytes returns exactly [io.EOF]
// with the bytes read before it, and every other failure is returned as the staging file classified it. ReadAt is
// safe for concurrent use, but the ReadAts of one handle run one at a time; each is synchronous local I/O without a
// time bound that no cancellation interrupts.
func (h *handle) Reader() io.ReaderAt {
	return reader{h: h}
}

// Size returns the verified length, in bytes, of h's bytes. It is immutable metadata that stays available after Close
// and grants no permission to read.
func (h *handle) Size() int64 {
	return h.entry.size
}

// Close releases h's pin of its entry the first time: later Closes release nothing. If the entry is evicted and holds
// no other pin, Close then cleans its file up, as [entry.evict] describes, and returns the cleanup's failure unchanged;
// a later Close of h or of any other handle of the entry, or a later evict, retries that cleanup, and once it has
// succeeded every Close returns nil. Close takes no other handle's lock and leaves every other handle open, but it
// waits for a read of h in progress, which may itself wait for the staging file's lock behind another handle's read,
// since the reads of all of the entry's handles share that lock. It ignores the cancellation of the context that
// acquired h.
func (h *handle) Close() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	pinned := !h.closed
	h.closed = true
	return h.entry.release(context.Background(), pinned)
}

// reader is the [io.ReaderAt] that [handle.Reader] returns. It holds only its handle, so every read takes that
// handle's lock and observes its Close.
type reader struct {
	// h is the handle whose bytes the reader reads.
	h *handle
}

// ReadAt reads len(p) bytes of r's handle's bytes from byte offset off into p, as [handle.Reader] describes. It
// returns the count of bytes read and an error whenever that count is short of len(p).
func (r reader) ReadAt(p []byte, off int64) (int, error) {
	r.h.mu.Lock()
	defer r.h.mu.Unlock()
	ctx := context.Background()
	if r.h.closed {
		return 0, errors.ErrInvalidArgument(ctx, errors.New("cache read through a closed handle"))
	}
	return r.h.entry.backing.ReadAt(ctx, p, off)
}

// contextError classifies err, the error of a done context, keeping it as the cause: a passed deadline is a
// DeadlineExceeded request error, and any other cancellation a Canceled one.
func contextError(ctx context.Context, err error) error {
	if errors.Is(err, context.DeadlineExceeded) {
		return errors.E(ctx, errors.CatRequest, errors.TypeDeadlineExceeded, err)
	}
	return errors.E(ctx, errors.CatRequest, errors.TypeCanceled, err)
}
