package cache

import (
	"fmt"
	"io"

	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/required"
	"github.com/element-of-surprise/iceflow/service/internal/staging"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/sizes"
)

const (
	// fetchChunk is the length, in bytes, of the one scratch buffer that each [fetch] reads its object's body into and
	// then lends [newEntry]'s seal to read the file back into, and so the most bytes that one of its body reads
	// delivers, one of its [staging.File.Write] calls appends and one of its seal's reads fills. It bounds a fetch's
	// memory whatever size its object claims.
	fetchChunk = 32 * sizes.KiB
	// fetchEmptyReads is the most consecutive body reads, each reporting neither a byte nor an error, that a [fetch]
	// makes before it refuses the body as making no progress. A read that delivers a byte resets the count. It bounds
	// a count of reads, not of bytes or time.
	fetchEmptyReads = 100
)

// fetchArgs holds the required inputs of [fetch].
type fetchArgs struct {
	// Store is the object store that holds the object. It must not be nil. fetch calls only its Get, once.
	Store blob.Store
	// Key is the trusted, complete identity of the immutable object to fetch: its canonical az:// location, in exactly
	// the form that Store reports it, which must not be empty, and the expected SHA-256 of its exact bytes. Both are
	// used exactly as given: the location is not normalized, and the all-zero digest is a digest, not a marker of
	// absence.
	Key model.ObjectKey
	// File is the staging file to append the object's bytes to. It must be fresh, empty and unsealed, its caller must
	// own it exclusively, and its ceiling must be no smaller than the object. The zero File is invalid.
	File staging.File
	// Handles is the most handles of the resulting entry that may be open at once. It must be positive. It bounds that
	// entry only and is not an instance-wide handle budget.
	Handles int
}

// validate returns an error that describes the first invalid field of a, or nil. It checks neither the form of
// Key.Location nor that File is fresh, empty, unsealed or owned exclusively; those are its caller's preconditions.
func (a fetchArgs) validate() error {
	switch {
	case required.Missing(a.Store):
		return errors.New("cache fetch without a blob Store")
	case a.Key.Location() == "":
		return errors.New("cache fetch of a key without a location")
	case a.File == (staging.File{}):
		return errors.New("cache fetch into the zero staging File")
	case a.Handles <= 0:
		return fmt.Errorf("cache fetch handle bound of %d is not positive", a.Handles)
	}
	return nil
}

// fetch reads the immutable object of a.Key from a.Store into a.File and returns an entry that owns that file and
// serves its bytes through at most a.Handles open handles at once. It calls a.Store's Get exactly once, with ctx itself
// and a.Key's location exactly as given, and never retries it. The reference of the Object that Get returns must have
// that exact location, a.Key's digest and a size that is not negative. fetch then reads the body into one scratch
// buffer of fetchChunk bytes, appends what each read delivers through [staging.File.Write], requires the body to end,
// with exactly [io.EOF], after exactly that size, closes the body and only then passes [newEntry] the reference of
// a.Key's location and digest and that verified size, lending it the same buffer for its seal. newEntry seals the file
// and verifies the size and SHA-256 of its bytes independently, so a successful fetch's entry holds exactly the bytes
// of a.Key's digest. The reported size sizes no allocation; the file's ceiling bounds the appends.
//
// Invalid [fetchArgs] fail with a permanent InvalidArgument error, and a ctx that is already done with a Canceled or
// DeadlineExceeded request error that keeps ctx's error as its cause, both before Get. A failure of Get, of a body
// read or of the body's Close that already holds a classified error is kept as it is, and any other is a retryable
// resource TemporaryUnavailable error with warning-level log metadata that keeps it as its cause; fetch inspects no
// error text, so a raw context error that a Store returns is such a cause too. A Get that returns neither an error nor
// a body fails with an Internal error. A returned location or digest other than a.Key's or a negative size fails
// before any read, and a body longer than its size fails before its extra bytes are appended, each with a permanent
// storage ObjectUnavailable error; a body that ends before its size fails with a retryable storage ObjectUnavailable
// error, as the Blob store's own verification classifies a short stream; fetch gives that error warning-level log
// metadata. Only the exact io.EOF ends the body: an io.EOF that a read wraps or joins is a read failure, even beside
// the body's last or extra bytes. A read that reports a count outside its buffer fails with an Internal error, and
// fetchEmptyReads consecutive reads that report neither a byte nor an error fail with a retryable TemporaryUnavailable
// error that keeps [io.ErrNoProgress] as its cause. A failed Write is returned as staging classified it, such as the
// permanent request ResourceExhausted error of an object larger than the file's ceiling, and a failed newEntry as
// newEntry classified it.
//
// A read's count outside its buffer is checked first and keeps the read's error, if any, as a cause. Then a read's
// failure wins over the bytes that come with it, which are not appended, over a size mismatch and over a cancellation
// that happened meanwhile. A failure before the body's Close is joined first and that Close's failure second, so both
// stay in the chain for errors.Is and errors.As, and the first precedes the second in the pre-order that
// [errors.Details] classifies by.
//
// Every non-nil body that Get returns, even beside an error, gets exactly one Close attempt, even once ctx has ended.
// A failed Close is returned, never retried, and does not show that the body's resources were released; it also keeps
// newEntry from being called, so it leaves the file unsealed. fetch creates, closes and removes no file and releases
// no reservation. Every error returns no entry and leaves a.File, the bytes appended to it and its whole reservation
// with the caller, who still owes its [staging.File.Close]: the file is sealed for good once newEntry's seal has
// started, as newEntry describes, and otherwise unsealed. On success the entry alone owns the file's cleanup, and the
// caller must make no further use of any copy of a.File. The file keeps its whole reservation, its ceiling rather than
// its verified size, until the entry's cleanup succeeds, and a [staging.Scope] that created the file must stay open
// until then, since closing the Scope closes the file.
//
// ctx is checked before Get, before each body read and after each body read that does not fail, and a done ctx then
// fails as above without appending that read's bytes. The body's Close follows even then. After the Close, newEntry's
// seal makes the last checks, and a success after its last check stands. fetch is synchronous and has no time bound:
// it interrupts nothing that has started, so whether a Get, a body read or the body's Close returns once ctx ends is
// the Store's own behavior, and cancellation interrupts neither a Write or newEntry's seal nor their waits for the
// file's lock. fetch starts no goroutine, retains no context, retries nothing and keeps no state between calls.
//
// fetch writes only to a.File: it never writes, deletes, lists or leases anything in a.Store. It proves neither that
// its caller may read the object nor that the object stays protected from deletion: the caller must have authorized
// the access and must keep a valid durable root protecting the object from before Get until fetch returns. It takes
// no registration, admits, coalesces and indexes nothing, and bounds no instance-wide handle count, disk use or
// concurrency, all of which remain its caller's. A successful Get and io.EOF prove no catalog reachability or current
// authorization, and an entry shows only that the file held the object's bytes when newEntry's seal read them.
func fetch(ctx context.Context, a fetchArgs) (*entry, error) {
	if err := a.validate(); err != nil {
		return nil, errors.ErrInvalidArgument(ctx, err)
	}
	if err := ctx.Err(); err != nil {
		return nil, contextError(ctx, err)
	}
	obj, err := open(ctx, a.Store, a.Key)
	var size int64
	var buf []byte
	if err == nil {
		buf = make([]byte, fetchChunk)
		size, err = stream(ctx, a.File, obj, buf)
	}
	if err := closeBody(ctx, a.Key.Location(), obj, err); err != nil {
		return nil, err
	}
	object := model.ObjectRef{Location: a.Key.Location(), Digest: a.Key.Digest(), Size: size}
	return newEntry(ctx, entryArgs{File: a.File, Object: object, Handles: a.Handles, Buffer: buf})
}

// open makes the one Get of key's location, exactly as given, from store with ctx and checks the reference of the
// returned Object with [checkRef]. A failed Get is classified as [failure] describes, and a Get that returns neither an
// error nor a body fails with an Internal error. open returns the Object even beside an error: the caller owes every
// non-nil body that it holds exactly one [closeBody]. A typed-nil body is returned as nil, including on Get failure.
func open(ctx context.Context, store blob.Store, key model.ObjectKey) (blob.Object, error) {
	loc := key.Location()
	obj, err := store.Get(ctx, loc)
	if required.Missing(obj.Body) {
		obj.Body = nil
	}
	switch {
	case err != nil:
		return obj, failure(ctx, "fetch getting", loc, err)
	case obj.Body == nil:
		cause := fmt.Errorf("blob Get of %s returned neither a body nor an error", loc)
		return obj, errors.E(ctx, errors.CatInternal, errors.TypeInternal, cause)
	}
	return obj, checkRef(ctx, key, obj.Ref)
}

// checkRef returns a permanent storage ObjectUnavailable error unless ref has exactly key's location and digest and a
// size that is not negative, and otherwise nil.
func checkRef(ctx context.Context, key model.ObjectKey, ref model.ObjectRef) error {
	switch {
	case ref.Location != key.Location():
		return unavailable(ctx, fmt.Errorf("blob Get of %s returned %s", key.Location(), ref.Location), true)
	case ref.Digest != key.Digest():
		return unavailable(ctx, fmt.Errorf("blob %s records a SHA-256 other than its key's", ref.Location), true)
	case ref.Size < 0:
		return unavailable(ctx, fmt.Errorf("blob %s reports %d bytes", ref.Location, ref.Size), true)
	}
	return nil
}

// closeBody makes the one Close attempt of obj's body, if it is not nil, even once ctx has ended, and returns err, the
// failure that preceded it, joined first with that Close's failure, classified as [failure] describes, second. loc
// names the requested object in the error.
func closeBody(ctx context.Context, loc string, obj blob.Object, err error) error {
	if obj.Body != nil {
		if cerr := obj.Body.Close(); cerr != nil {
			err = errors.Join(err, failure(ctx, "fetch closing the body of", loc, cerr))
		}
	}
	return err
}

// stream appends obj's body, whose reference [checkRef] accepted, to f through [drain], reading it into buf, the one
// nonempty scratch buffer that the caller owns, and returns its verified size. It neither closes obj's body nor seals
// f.
func stream(ctx context.Context, f staging.File, obj blob.Object, buf []byte) (int64, error) {
	da := drainArgs{What: "blob body", Location: obj.Ref.Location, Size: obj.Ref.Size, Read: obj.Body.Read, Write: appender(f)}
	da.Buffer = buf
	return drain(ctx, da)
}

// appender returns the [drainArgs.Write] that appends to f through [staging.File.Write]. A failed Write is returned as
// staging classified it, and a Write that reports fewer bytes than it was given without an error fails with an Internal
// error.
func appender(f staging.File) func(ctx context.Context, p []byte) error {
	return func(ctx context.Context, p []byte) error {
		w, err := f.Write(ctx, p)
		switch {
		case err != nil:
			return err
		case w != len(p):
			cause := fmt.Errorf("staging write of %d bytes wrote %d without an error", len(p), w)
			return errors.E(ctx, errors.CatInternal, errors.TypeInternal, cause)
		}
		return nil
	}
}

// drainArgs holds the required inputs of [drain].
type drainArgs struct {
	// What names the source in errors, such as "blob body".
	What string
	// Location is the location of the object whose bytes the source holds, for errors.
	Location string
	// Size is the verified, nonnegative length, in bytes, that the source must hold exactly.
	Size int64
	// Read makes one read of the source with the contract of [io.Reader.Read].
	Read func(p []byte) (int, error)
	// Write appends p, which the call must not retain, to the sink. It returns a classified error.
	Write func(ctx context.Context, p []byte) error
	// Buffer is the one nonempty scratch buffer that every read fills and every Write is given a prefix of.
	Buffer []byte
}

// drain reads a's source into a.Buffer and passes what each read delivers to a.Write, until the source ends, with
// exactly [io.EOF], after exactly a.Size bytes, and returns that size. It returns the first failure instead, classified
// and ordered as [fetch] describes for a body: a count outside the buffer, then a read's failure, then a ctx that
// ended, then bytes beyond a.Size, then a failed Write, then fetchEmptyReads consecutive empty reads, then a source
// that ends short. ctx is checked before each read and after each read that does not fail. drain neither closes the
// source nor finishes the sink, and its bytes bound no allocation: a.Write receives at most len(a.Buffer) bytes at a
// time and at most a.Size bytes in all.
func drain(ctx context.Context, a drainArgs) (int64, error) {
	var total int64
	empty := 0
	for {
		if err := ctx.Err(); err != nil {
			return 0, contextError(ctx, err)
		}
		n, err := a.Read(a.Buffer)
		switch {
		case n < 0 || n > len(a.Buffer):
			cause := fmt.Errorf("%s of %s reported reading %d bytes into %d", a.What, a.Location, n, len(a.Buffer))
			return 0, errors.E(ctx, errors.CatInternal, errors.TypeInternal, errors.Join(cause, err))
		case err != nil && err != io.EOF:
			return 0, failure(ctx, "reading the "+a.What+" of", a.Location, err)
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return 0, contextError(ctx, ctxErr)
		}
		if int64(n) > a.Size-total {
			cause := fmt.Errorf("%s of %s is longer than its %d bytes", a.What, a.Location, a.Size)
			return 0, unavailable(ctx, cause, true)
		}
		if n > 0 {
			if werr := a.Write(ctx, a.Buffer[:n]); werr != nil {
				return 0, werr
			}
			total += int64(n)
			empty = 0
		} else if err == nil {
			if empty++; empty >= fetchEmptyReads {
				return 0, failure(ctx, "reading the "+a.What+" of", a.Location, io.ErrNoProgress)
			}
		}
		if err == io.EOF {
			if total < a.Size {
				cause := fmt.Errorf("%s of %s ended after %d of its %d bytes", a.What, a.Location, total, a.Size)
				return 0, unavailable(ctx, cause, false)
			}
			return total, nil
		}
	}
}

// failure returns err, a failure of the operation that op names on the object at loc, as it is if its tree holds a
// classified error, and otherwise as a retryable resource TemporaryUnavailable error with warning-level log metadata
// that keeps err as its cause. It inspects no error text.
func failure(ctx context.Context, op, loc string, err error) error {
	if _, ok := errors.AsType[errors.Error](err); ok {
		return err
	}
	cause := fmt.Errorf("cache %s %s: %w", op, loc, err)
	return errors.E(ctx, errors.CatResource, errors.TypeTemporaryUnavailable, cause, errors.WithLogLevel(errors.LevelWarn))
}

// unavailable returns a storage ObjectUnavailable error that keeps cause, an object whose reference or body is not,
// or not wholly, the keyed object, as its cause. The error is permanent, at the default error log level, if permanent
// is set, and otherwise retryable, with warning-level log metadata.
func unavailable(ctx context.Context, cause error, permanent bool) error {
	if permanent {
		return errors.E(ctx, errors.CatStorage, errors.TypeObjectUnavailable, errors.Join(cause, errors.ErrPermanent))
	}
	return errors.E(ctx, errors.CatStorage, errors.TypeObjectUnavailable, cause, errors.WithLogLevel(errors.LevelWarn))
}
