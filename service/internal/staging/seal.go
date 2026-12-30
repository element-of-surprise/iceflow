package staging

import (
	"crypto/sha256"
	"fmt"
	"io"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/sizes"
)

// sealChunk bounds the scratch buffer and the largest read of [File.Seal]. [File.SealWith] uses its caller's buffer.
const sealChunk = 32 * sizes.KiB

// Content is the size and SHA-256 digest of the exact bytes appended to a staging file, as one [File.Seal] or
// [File.SealWith] read them. It is a plain value that the caller owns: Seal neither keeps nor caches it, and it refers
// to no file and grants no permission.
type Content struct {
	// Size is the count of appended bytes, which may be zero.
	Size int64
	// SHA256 is the SHA-256 digest of exactly those Size bytes, so for an empty file the digest of no bytes. As for
	// every [model.Digest], the all-zero value is a digest, not a marker of absence.
	SHA256 model.Digest
}

// sealFault reports what kind of read failure stopped a [File.Seal], so that its error can be classified after the
// file's lock is released. It is meaningful only with a read's error.
type sealFault uint8

const (
	// faultRead reports a read failure that neither shows the file's bytes to differ from their appended count nor
	// breaks the read's contract, which osError classifies.
	faultRead sealFault = iota
	// faultContent reports that the file's bytes ended before their appended count or continued past it.
	faultContent
	// faultContract reports a read that broke the [io.ReaderAt] contract: a count outside the bytes that it asked for,
	// or a final one-byte read that reported neither a byte nor an error.
	faultContract
)

// Seal irreversibly ends appending to the file and reports the [Content] of the bytes appended to it through every copy
// of f. A Seal through the zero File, or once Close through any copy has started, fails with a permanent
// InvalidArgument error, and a ctx that is done once f's earlier operations have finished fails with a Canceled or
// DeadlineExceeded request error that keeps ctx's error as its cause; none of these refusals reads or seals the file.
// Otherwise Seal seals the file before its first read, for good: every later [File.Write] through any copy, even of no
// bytes, fails with a permanent InvalidArgument error without reaching the file, whether or not this Seal succeeds.
// [File.ReadAt] and Close behave as before.
//
// Every Seal, a repeat included, reads the appended bytes afresh under the file's lock, in order, in reads of at most
// 32 KiB into one scratch buffer sized to the smaller of that bound and the appended size (one byte for an empty
// file), and then makes one one-byte read at their end, which must report no byte and exactly
// [io.EOF]. It keeps, caches and retries nothing, and it opens, seeks, truncates, syncs and reserves nothing. ctx is
// checked again after each read that does not fail, the last time just before success; a done ctx then fails as above,
// and the file stays sealed. Cancellation interrupts neither a wait for f nor a read already started: a read's failure
// is reported even if ctx has ended meanwhile, and a success stands even if ctx ends after the last check. Seal is
// synchronous local I/O without a time bound.
//
// Only the exact io.EOF ends the bytes, and a read that ends exactly at their count may report it along with its bytes.
// Bytes that end before their appended count, by an early io.EOF, an [io.ErrUnexpectedEOF] or a short read without an
// error, or that continue past it fail with a permanent storage ObjectUnavailable error. A read count outside the bytes
// asked for, or a final read that reports neither a byte nor an error, breaks the [io.ReaderAt] contract and fails with
// an Internal error. Any other read failure, including one that wraps or joins io.EOF, is classified as the package
// documentation describes. Each of these keeps the read's error as its cause, and every error returns the zero Content.
//
// Seal never closes or removes the file, releases or adds to its reservation, frees its [Scope] slot or starts
// background work: the caller still owes a [File.Close] or [Scope.Close]. A Content shows only that the file held those
// bytes when Seal read them. Seal syncs nothing, so it proves no durability, and it protects the bytes from no other
// actor and no operating-system change; it checks no expected digest and grants no authority. [Args.Directory]'s
// preconditions still apply.
func (f File) Seal(ctx context.Context) (Content, error) {
	return f.sealInto(ctx, nil)
}

// SealWith is [File.Seal] with a scratch buffer that its caller owns: it seals the file and reads the appended bytes
// afresh exactly as Seal does, with the same refusals, checks of ctx, errors, lock and lifetime, except that each read
// asks for at most len(buf) bytes rather than 32 KiB and fills buf from its start rather than a buffer of its own, so
// SealWith allocates no scratch buffer: every read of the file, the final one-byte read included, goes into buf. A
// SealWith through the zero File fails as Seal does, and one with an empty or nil buf fails with a permanent
// InvalidArgument error; neither refusal reads or seals the file. Everything that this package documents of a Seal
// holds for a SealWith too: it ends appending through every copy of f, and a later Seal or SealWith reads afresh.
//
// buf is lent to SealWith only for the call. SealWith reads and writes buf until it returns, after every read of the
// file has finished, whatever it returns, and keeps no reference to it: the caller must neither read nor write buf
// meanwhile, and once SealWith has returned buf is the caller's again, holding unspecified bytes, which may be the
// file's. A len(buf) of a few bytes is valid and makes correspondingly more reads.
func (f File) SealWith(ctx context.Context, buf []byte) (Content, error) {
	switch {
	case f.s == nil:
		return Content{}, errors.ErrInvalidArgument(ctx, errors.New("staging seal of the zero File"))
	case len(buf) == 0:
		return Content{}, errors.ErrInvalidArgument(ctx, errors.New("staging seal with an empty scratch buffer"))
	}
	return f.sealInto(ctx, buf)
}

// sealInto is the body of [File.Seal] and [File.SealWith]: it seals f's file and reads its appended bytes into buf, or,
// if buf is nil, into one buffer of at most sealChunk bytes allocated after the file and ctx pass their checks under
// the file's lock. It classifies the outcome as Seal documents. A non-nil buf must not be empty.
func (f File) sealInto(ctx context.Context, buf []byte) (Content, error) {
	if f.s == nil {
		return Content{}, errors.ErrInvalidArgument(ctx, errors.New("staging seal of the zero File"))
	}
	c, at, fault, err := f.s.seal(ctx, buf)
	switch {
	case at == outcomeClosed:
		return Content{}, errors.ErrInvalidArgument(ctx, errors.New("staging seal of a closed File"))
	case at == outcomeDone:
		return Content{}, contextError(ctx, err)
	case err == nil:
		return c, nil
	case fault == faultContent:
		return Content{}, errors.E(ctx, errors.CatStorage, errors.TypeObjectUnavailable, errors.Join(err, errors.ErrPermanent))
	case fault == faultContract:
		return Content{}, errors.E(ctx, errors.CatInternal, errors.TypeInternal, err)
	}
	return Content{}, osError(ctx, err)
}

// seal seals s's file under s.mu and returns the results of [digest] for its appended bytes, read into buf as digest
// describes. If s is already closing, or ctx is done before the seal is set, at is outcomeClosed or outcomeDone with
// ctx's error, and only then is s left as it was. Once set, the seal stays set whatever digest returns, including
// outcomeDone with ctx's error when ctx ends after a read that did not fail. fault is meaningful only when at is
// outcomeRan and err is not nil.
func (s *state) seal(ctx context.Context, buf []byte) (c Content, at outcome, fault sealFault, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		return Content{}, outcomeClosed, 0, nil
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return Content{}, outcomeDone, 0, ctxErr
	}
	s.sealed = true
	return digest(ctx, s.file, s.written, buf)
}

// digest hashes the first size bytes of d, which must not be negative, in order in reads of at most len(buf) bytes into
// the start of buf, and then makes one one-byte read at size into buf, which must report no byte and exactly io.EOF. A
// nil buf is sized for the largest required read, including the final byte, up to sealChunk; a lent buf must not be empty.
// digest retains neither buffer and finalizes SHA-256 into fixed-size digest storage independent of its read buffer.
// Its caller holds the lock of d's file and has checked ctx, which digest checks again
// after each read that does not fail. It returns the [Content] of those bytes with outcomeRan, or the zero Content with
// either outcomeDone and ctx's error or, for a failed read, outcomeRan, the [sealFault] that classifies it and an error
// that keeps the read's own.
func digest(ctx context.Context, d descriptor, size int64, buf []byte) (Content, outcome, sealFault, error) {
	h := sha256.New()
	if buf == nil {
		buf = make([]byte, max(1, min(size, sealChunk)))
	}
	chunk := int64(len(buf))
	for off := int64(0); off < size; {
		p := buf[:min(size-off, chunk)]
		n, err := d.ReadAt(p, off)
		// A count is checked before any use of it, and only the exact io.EOF ends the bytes: an error that wraps or
		// joins it is a failure.
		switch {
		case n < 0 || n > len(p):
			cause := fmt.Errorf("staging seal read of %d bytes at offset %d broke io.ReaderAt by reporting %d", len(p), off, n)
			return Content{}, outcomeRan, faultContract, errors.Join(cause, err)
		case n < len(p) && (err == nil || err == io.EOF || err == io.ErrUnexpectedEOF), err == io.EOF && off+int64(n) < size:
			cause := fmt.Errorf("staging file ends before its %d appended bytes: read %d of %d at offset %d", size, n, len(p), off)
			return Content{}, outcomeRan, faultContent, errors.Join(cause, err)
		case err != nil && err != io.EOF:
			return Content{}, outcomeRan, faultRead, fmt.Errorf("reading staging file to seal at offset %d: %w", off, err)
		}
		// Here n is len(p), and err is nil or an io.EOF at size. A hash.Hash's Write never fails.
		h.Write(p)
		off += int64(n)
		if ctxErr := ctx.Err(); ctxErr != nil {
			return Content{}, outcomeDone, 0, ctxErr
		}
	}
	n, err := d.ReadAt(buf[:1], size)
	switch {
	case n < 0 || n > 1:
		cause := fmt.Errorf("staging seal read of 1 byte at offset %d broke io.ReaderAt by reporting %d", size, n)
		return Content{}, outcomeRan, faultContract, errors.Join(cause, err)
	case n == 0 && err == nil:
		cause := fmt.Errorf("staging seal read of 1 byte at offset %d broke io.ReaderAt by reporting neither a byte nor an error", size)
		return Content{}, outcomeRan, faultContract, cause
	case n == 1 && (err == nil || err == io.EOF || err == io.ErrUnexpectedEOF):
		cause := fmt.Errorf("staging file continues past its %d appended bytes", size)
		return Content{}, outcomeRan, faultContent, errors.Join(cause, err)
	case err != io.EOF:
		return Content{}, outcomeRan, faultRead, fmt.Errorf("reading staging file to seal at offset %d: %w", size, err)
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return Content{}, outcomeDone, 0, ctxErr
	}
	var sum model.Digest
	return Content{Size: size, SHA256: model.Digest(h.Sum(sum[:0]))}, outcomeRan, 0, nil
}
