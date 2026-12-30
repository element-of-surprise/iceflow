package catalog

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"io"
	"time"
	"uuid"

	"github.com/gostdlib/base/values/sizes"
	"google.golang.org/protobuf/proto"

	"github.com/element-of-surprise/iceflow/internal/uuidtext"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	dependency "github.com/element-of-surprise/iceflow/service/internal/required"
	"github.com/element-of-surprise/iceflow/service/model"
)

const (
	// gateLease is the nonrenewed lifetime-gate lease of every gate section.
	gateLease = 15 * time.Second
	// pointerLease is the fresh current-pointer lease of a paired section.
	pointerLease = 60 * time.Second
	// laneLease is the renewable publication-lane lease.
	laneLease = 60 * time.Second
	// registrationTerm is the renewable expiry of a registration or reservation, before its hard deadline.
	registrationTerm = 60 * time.Second
	// laneRetry is how long a request waiting for the publication lane sleeps between acquisitions.
	laneRetry = 250 * time.Millisecond
	// cleanupTimeout bounds the lease releases that follow a section, even when its caller was canceled.
	cleanupTimeout = 5 * time.Second
)

// clock is the Store's time source. Tests replace it with a manual clock; production uses the system clock.
type clock struct {
	now   func() time.Time
	sleep func(context.Context, time.Duration) error
}

func systemClock() clock { return clock{now: time.Now, sleep: sleep} }

func sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func canonicalUUID(s string) bool {
	_, ok := parseID[uuid.UUID](s)
	return ok
}

// parseID returns the ID that s spells canonically: lowercase hex-and-dash text of a non-nil UUID. uuid.Parse alone
// also accepts uppercase, braced, URN and unhyphenated spellings.
func parseID[ID ~[16]byte](s string) (ID, bool) {
	id, ok := uuidtext.ParseID(s)
	return ID(id), ok
}

// storedID converts the canonical UUID text a stored record holds as what into a model ID. Any other text, including
// the empty text of an absent ID, is corrupt metadata.
func storedID[ID ~[16]byte](ctx context.Context, what, s string) (ID, error) {
	id, ok := parseID[ID](s)
	if !ok {
		return ID{}, corrupt(ctx, "%s %q is not a canonical non-nil UUID", what, s)
	}
	return id, nil
}

func newID() string { return uuid.New().String() }

// kindOf returns the transport classification of err.
func kindOf(err error) errors.Type { return errors.Type(errors.Details(err).GetKind()) }

func corrupt(ctx context.Context, format string, args ...any) error {
	return errors.E(ctx, errors.CatStorage, errors.TypeCorruptMetadata, errors.Join(fmt.Errorf(format, args...), errors.ErrPermanent))
}

func unavailable(ctx context.Context, format string, args ...any) error {
	return errors.E(ctx, errors.CatResource, errors.TypeTemporaryUnavailable, fmt.Errorf(format, args...))
}

// unconfirmed reports unavailability when err does not establish a requested storage fact. Preserve the selected
// refusal's wire permanence, not a secondary cleanup's; keep the original tree as a sibling for errors.Is and errors.As.
func unconfirmed(ctx context.Context, err error, format string, args ...any) error {
	return storageFailure(ctx, errors.CatResource, errors.TypeTemporaryUnavailable, fmt.Errorf(format, args...), err)
}

// storageFailure reclassifies a storage refusal while keeping its selected permanence and original causes separate.
func storageFailure(ctx context.Context, cat errors.Category, typ errors.Type, cause, err error) error {
	if errors.Details(err).GetPermanent() {
		cause = errors.Join(cause, errors.ErrPermanent)
	}
	return errors.Join(errors.E(ctx, cat, typ, cause), err)
}

func indeterminate(ctx context.Context, cause error) error {
	return errors.E(ctx, errors.CatConflict, errors.TypeIndeterminateCommit, cause)
}

func unsupported(ctx context.Context, format string, args ...any) error {
	return errors.E(ctx, errors.CatCatalog, errors.TypeUnsupportedOperation,
		errors.Join(fmt.Errorf(format, args...), errors.ErrPermanent))
}

// stored is the exact bytes of an object read whole, with the ETag and reference of the version read.
type stored struct {
	data   []byte
	etag   blob.ETag
	ref    model.ObjectRef
	timing blob.Time
}

// get reads the object at rel whole, refusing one longer than limit before reading it, and verifies that its bytes
// have the SHA-256 the Store reported for the canonical location of rel. After validating the reference, an
// already-ended context refuses the payload allocation and read. No failed read transfers bytes. It closes
// every supplied body, keeping a concurrent cleanup failure alongside the primary error. Only an unambiguous
// missing-object response observed under a live context returns NotFound; inconclusive NotFound failures return
// TemporaryUnavailable. An error accompanied by a body, or a NotFound accompanied by version metadata, returns
// CorruptMetadata. Reclassifying
// an inconclusive NotFound does not promote an independent cleanup's permanence.
func (s *chainVerifier) get(ctx context.Context, rel string, limit int64) (stored, error) {
	return s.getBody(ctx, rel, func(obj blob.Object, location string) ([]byte, error) {
		return readBody(ctx, obj, location, limit)
	})
}

// getBody opens the exact location once, passes a successful response with a usable body to read, and closes it. Only a
// successful read and close under a still-live context transfer the reader's result and the response metadata.
func (s *chainVerifier) getBody(ctx context.Context, rel string, read func(blob.Object, string) ([]byte, error)) (stored, error) {
	location := s.layout.location(rel)
	obj, err := s.getBlob(ctx, location)
	if err != nil {
		err = failedGet(ctx, location, obj, err)
		if kindOf(err) == errors.TypeNotFound {
			if !blob.MissingObject(err) {
				return stored{}, unconfirmed(ctx, err, "cannot establish absence of %s", location)
			}
			if ended := ctx.Err(); ended != nil {
				return stored{}, errors.Join(contextError(ctx, ended), err)
			}
		}
		return stored{}, err
	}
	if err := checkResponseBody(ctx, obj, location); err != nil {
		return stored{}, err
	}
	data, err := read(obj, location)
	if cerr := obj.Body.Close(); cerr != nil {
		cleanup := unavailable(ctx, "closing %s: %w", location, cerr)
		if err != nil {
			return stored{}, errors.Join(err, cleanup)
		}
		return stored{}, cleanup
	}
	if err != nil {
		return stored{}, err
	}
	if err := ctx.Err(); err != nil {
		return stored{}, contextError(ctx, err)
	}
	return stored{data: data, etag: obj.ETag, ref: obj.Ref, timing: obj.Timing}, nil
}

// maxEmptyReads bounds the consecutive reads of a body that return neither bytes nor an error.
const maxEmptyReads = 100

// checkResponseBody refuses a missing or typed-nil reader without invoking its Read or Close methods.
func checkResponseBody(ctx context.Context, obj blob.Object, loc string) error {
	if dependency.Missing(obj.Body) {
		return corrupt(ctx, "missing response body for %s", loc)
	}
	return nil
}

// failedGet closes a body returned with a failed read without draining it. A body, or a NotFound accompanied by
// version metadata or another location, is not evidence of absence. Timing and the requested name alone describe
// no version. A typed-nil body contradicts an absent body but has nothing to close. The original error and any
// cleanup failure remain available through errors.Is.
func failedGet(ctx context.Context, location string, obj blob.Object, err error) error {
	if obj.Body != nil {
		if missing := checkResponseBody(ctx, obj, location); missing != nil {
			return errors.Join(missing, err)
		}
		return errors.Join(corrupt(ctx, "Blob client returned a body with a read error"), err, obj.Body.Close())
	}
	if kindOf(err) == errors.TypeNotFound && (obj.ETag != "" || obj.Ref.Digest != (model.Digest{}) ||
		obj.Ref.Size != 0 || (obj.Ref.Location != "" && obj.Ref.Location != location)) {
		return errors.Join(corrupt(ctx, "Blob client returned version metadata or another location with NotFound"), err)
	}
	return err
}

// readBody reads the object obj's reference reports into one buffer of exactly its size, then requires the body to
// end there and the bytes to have the referenced SHA-256. An error a read returns wins over a size or digest mismatch,
// even when it comes with the last or an extra byte. A classified error other than NotFound is returned as is;
// a body fault never establishes object absence. A body that stops making progress is unavailability; a count
// outside the supplied buffer is an internal reader failure, not evidence about the stored bytes. After validating
// the reference it checks cancellation before allocating the payload or asking the body for bytes.
func readBody(ctx context.Context, obj blob.Object, location string, limit int64) ([]byte, error) {
	if err := bodySize(ctx, obj.Ref, location, limit); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, contextError(ctx, err)
	}
	data := make([]byte, obj.Ref.Size)
	if err := scanBody(ctx, obj, location, func(at int) []byte { return data[at:] }, nil); err != nil {
		return nil, err
	}
	if model.Digest(sha256.Sum256(data)) != obj.Ref.Digest {
		return nil, corrupt(ctx, "%s does not have its SHA-256", location)
	}
	return data, nil
}

// compareBody verifies the entire response at a matching size, even after a byte mismatch. It borrows want
// without modifying it and reads into at most one 32 KiB scratch buffer plus the final EOF probe. Only an
// otherwise valid body can return false with no error. A different valid size is inconclusive without reading.
func compareBody(ctx context.Context, obj blob.Object, location string, limit int64, want []byte) (bool, error) {
	if err := bodySize(ctx, obj.Ref, location, limit); err != nil {
		return false, err
	}
	if obj.Ref.Size != int64(len(want)) {
		return false, unavailable(ctx, "%s does not have the expected encoded length", location)
	}
	return compareSizedBody(ctx, obj, location, want)
}

// compareSizedBody drains a response whose location and size have passed bodySize. Even for a different length,
// it verifies exact EOF and the digest with at most 32 KiB of scratch; a false match never suppresses a read fault.
// An already-ended context takes no scratch and performs no body read.
func compareSizedBody(ctx context.Context, obj blob.Object, location string, want []byte) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, contextError(ctx, err)
	}
	size := int(obj.Ref.Size)
	buf := make([]byte, min(size, 32*sizes.KiB))
	h := sha256.New()
	equal := len(want) == size
	err := scanBody(ctx, obj, location, func(at int) []byte { return buf[:min(len(buf), size-at)] }, func(at int, b []byte) {
		h.Write(b)
		equal = equal && bytes.Equal(want[at:at+len(b)], b)
	})
	if err != nil {
		return false, err
	}
	var sum model.Digest
	if !bytes.Equal(h.Sum(sum[:0]), obj.Ref.Digest[:]) {
		return false, corrupt(ctx, "%s does not have its SHA-256", location)
	}
	return equal, nil
}

// bodySize checks a successful response's exact location and its reported size before any read or allocation.
func bodySize(ctx context.Context, ref model.ObjectRef, location string, limit int64) error {
	switch {
	case ref.Location != location:
		return corrupt(ctx, "store returned %s for %s", ref.Location, location)
	case ref.Size < 0:
		return corrupt(ctx, "%s has a negative reference size %d", location, ref.Size)
	case ref.Size > limit:
		return corrupt(ctx, "%s has %d bytes, more than the %d this read allows", location, ref.Size, limit)
	}
	return nil
}

// scanBody drains exactly the validated size and requires EOF. dst supplies a nonempty buffer bounded by
// the remaining bytes at each offset. consume, when non-nil, borrows a successful read before buffer reuse.
func scanBody(ctx context.Context, obj blob.Object, location string, dst func(int) []byte, consume func(int, []byte)) error {
	n, ended, empty := 0, false, 0
	for int64(n) < obj.Ref.Size && !ended {
		b := dst(n)
		m, err := checkedRead(ctx, obj.Body, b, location)
		if err != nil && err != io.EOF {
			return err
		}
		if consume != nil && m != 0 {
			consume(n, b[:m])
		}
		n += m
		switch {
		case err == io.EOF:
			ended = true
		case m == 0:
			if empty++; empty >= maxEmptyReads {
				return unavailable(ctx, "reading %s: %w", location, io.ErrNoProgress)
			}
		default:
			empty = 0
		}
	}
	if int64(n) < obj.Ref.Size {
		return corrupt(ctx, "%s has %d bytes, not the %d the store reported", location, n, obj.Ref.Size)
	}
	// A body that did not report its end with its last bytes is read one byte further, which must be its end.
	var extra [1]byte
	for empty = 0; !ended; {
		m, err := checkedRead(ctx, obj.Body, extra[:], location)
		switch {
		case err != nil && err != io.EOF:
			return err
		case m > 0:
			return corrupt(ctx, "%s has more than the %d bytes the store reported", location, obj.Ref.Size)
		case err == io.EOF:
			ended = true
		default:
			if empty++; empty >= maxEmptyReads {
				return unavailable(ctx, "reading %s: %w", location, io.ErrNoProgress)
			}
		}
	}
	return nil
}

// checkedRead returns a count within dst, preserving exact io.EOF, or a classified failure.
// An ended context prevents another read and withholds otherwise valid bytes or EOF if it ends during the read.
// The reader's own non-EOF error and invalid counts retain their precedence.
func checkedRead(ctx context.Context, r io.Reader, dst []byte, location string) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, contextError(ctx, err)
	}
	n, err := r.Read(dst)
	if err != nil && err != io.EOF {
		return 0, bodyError(ctx, location, err)
	}
	if n < 0 || n > len(dst) {
		return 0, errors.E(ctx, errors.CatInternal, errors.TypeInternal, fmt.Errorf("reading %s: count %d outside buffer of %d bytes", location, n, len(dst)))
	}
	if err := ctx.Err(); err != nil {
		return 0, contextError(ctx, err)
	}
	return n, err
}

// bodyError preserves the selected explicit classification except NotFound: a body read cannot prove absence.
// An unclassified cancellation or deadline remains a request failure rather than a storage availability failure.
// Reclassification preserves the selected failure's permanence independently of cleanup.
func bodyError(ctx context.Context, location string, err error) error {
	detail, explicit := errors.ClassifiedDetails(err)
	if explicit && errors.Type(detail.GetKind()) != errors.TypeNotFound {
		return err
	}
	cause := fmt.Errorf("reading %s", location)
	if errors.Is(err, context.Canceled) {
		return storageFailure(ctx, errors.CatRequest, errors.TypeCanceled, cause, err)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return storageFailure(ctx, errors.CatRequest, errors.TypeDeadlineExceeded, cause, err)
	}
	return storageFailure(ctx, errors.CatResource, errors.TypeTemporaryUnavailable, cause, err)
}

// readRecord reads and strictly decodes the control record at rel into m.
func (s *chainVerifier) readRecord(ctx context.Context, rel string, m proto.Message) (stored, error) {
	obj, err := s.get(ctx, rel, maxRecordBytes)
	if err != nil {
		return stored{}, err
	}
	if err := decodeRecord(ctx, obj.data, m); err != nil {
		return stored{}, codecError(ctx, errors.CatStorage, errors.TypeCorruptMetadata, fmt.Errorf("%s: %w", rel, err))
	}
	return obj, nil
}

// resolveRef returns the layout-relative name of a referenced object, which must be canonical and in scope.
func (s *chainVerifier) resolveRef(ctx context.Context, what string, ref model.ObjectRef) (string, error) {
	rel, ok := s.layout.relative(ref.Location)
	if !ok {
		return "", corrupt(ctx, "%s %s is not a canonical location in the catalog's scope", what, ref.Location)
	}
	return rel, nil
}

// readRef reads the exact object ref names, which must lie at want, and verifies its SHA-256.
func (s *chainVerifier) readRef(ctx context.Context, what string, ref model.ObjectRef, want string, limit int64) (stored, error) {
	rel, err := s.resolveRef(ctx, what, ref)
	if err != nil {
		return stored{}, err
	}
	if want != "" && rel != want {
		return stored{}, corrupt(ctx, "%s %s is not at %s", what, ref.Location, s.layout.location(want))
	}
	obj, err := s.get(ctx, rel, limit)
	if err != nil {
		if kindOf(err) == errors.TypeNotFound {
			return stored{}, corrupt(ctx, "%s %s %w", what, ref.Location, errMissing)
		}
		return stored{}, err
	}
	if obj.ref.Digest != ref.Digest {
		return stored{}, corrupt(ctx, "%s %s does not have the referenced SHA-256", what, ref.Location)
	}
	return obj, nil
}

// errMissing marks a referenced object that is absent, as distinct from one that is present with other bytes.
var errMissing = errors.New("is missing")

// readRefRecord reads and strictly decodes the control record ref names.
func (s *chainVerifier) readRefRecord(ctx context.Context, what string, ref model.ObjectRef, want string, m proto.Message) (stored, error) {
	obj, err := s.readRef(ctx, what, ref, want, maxRecordBytes)
	if err != nil {
		return stored{}, err
	}
	if err := decodeRecord(ctx, obj.data, m); err != nil {
		return stored{}, codecError(ctx, errors.CatStorage, errors.TypeCorruptMetadata, fmt.Errorf("%s: %w", what, err))
	}
	return obj, nil
}

// put sends one conditional write of data through the control dispatcher, under a fresh operation ID.
// A malformed success receipt is indeterminate, not proof this request created an object or replaced its version.
func (s *Store) put(ctx context.Context, rel string, data []byte, ifMatch blob.ETag, lease blob.LeaseID, cls writeClass) (blob.WriteResult, error) {
	result, err := s.control.Write(ctx, ControlWrite{
		ID: uuid.New(), Work: cls.work, Use: cls.use, Begin: cls.begin, RenewReader: cls.renew, RegisterRead: cls.register,
		Put: blob.PutArgs{
			Location: s.layout.location(rel), Body: &bodyReader{data: data}, Size: int64(len(data)),
			SHA256: sha256.Sum256(data), IfMatch: ifMatch, IfNoneMatch: ifMatch == "", LeaseID: lease,
		},
	})
	return result, writeOutcome(ctx, result, ifMatch, err)
}

// writeOutcome preserves a failed write's classification only when the adapter returns no created-version evidence.
// A version beside an error contradicts [blob.WriteResult]'s contract and cannot establish refusal or success.
// Only a dispatched success with a strong ETag different from its predecessor (empty for create) is an
// acknowledgement. This check neither reconciles nor resends.
func writeOutcome(ctx context.Context, result blob.WriteResult, prior blob.ETag, err error) error {
	if err != nil && result.ETag != "" {
		return errors.Join(indeterminate(ctx, errors.New("write returned a version alongside a failure")), err)
	}
	if err == nil && (!result.Timing.Dispatched || !result.ETag.Valid() || result.ETag == prior) {
		return indeterminate(ctx, errors.New("write lacks a dispatched acknowledgement of a new strong version"))
	}
	return err
}

// errExists reports that an immutable object already holds other bytes.
var errExists = errors.New("an immutable object already holds other bytes")

// create writes data at rel only if no object is there. An existing object is accepted only when it holds exactly
// data; otherwise create fails wrapping errExists. An ambiguous write is resolved by a fresh read, and is resent once
// with the identical bytes, condition and class, under a fresh operation ID, only when the object is still absent.
// A read that fails after a create that certainly did not apply is that read's failure; any other exit that leaves an
// ambiguous send unresolved, including one after the resend, fails with IndeterminateCommit. Cancellation seen
// after readback prevents accepting content or resending after absence; it does not settle an outstanding send.
func (s *Store) create(ctx context.Context, rel string, data []byte, cls writeClass) (model.ObjectRef, error) {
	ref, _, err := s.createNew(ctx, rel, data, cls)
	return ref, err
}

// createNew is create that also reports whether the object is provably new: one of its own conditional creates was
// answered as applied. An object accepted because a read-back found exactly data is not, even when an unanswered send
// of this call wrote it. Readback uses bounded scratch and never treats cancellation seen after a read returns
// as a match or as authority to retry a missing object.
func (s *Store) createNew(ctx context.Context, rel string, data []byte, cls writeClass) (model.ObjectRef, bool, error) {
	return s.createConditional(ctx, rel, data, cls, true)
}

// createConditional verifies an ambiguous immutable create by readback. Only resend permits a second dispatcher
// write after a missing readback; with it disabled, a missing readback never settles the first request.
func (s *Store) createConditional(ctx context.Context, rel string, data []byte, cls writeClass, resend bool) (model.ObjectRef, bool, error) {
	ref := model.ObjectRef{Location: s.layout.location(rel), Digest: sha256.Sum256(data), Size: int64(len(data))}
	// pending is the ambiguous send after which a read found no object, so the create was resent. It may still apply,
	// so an exit that reads back neither data nor other bytes leaves the create unresolved.
	var pending error
	unresolved := func(err error) error {
		if pending == nil {
			return err
		}
		return errors.Join(indeterminate(ctx, fmt.Errorf("create of %s is unresolved: %w", ref.Location, pending)), err)
	}
	for {
		_, err := s.put(ctx, rel, data, "", blob.LeaseID{}, cls)
		if err == nil {
			return ref, true, nil
		}
		switch kindOf(err) {
		case errors.TypePreconditionFailed, errors.TypeAlreadyExists, errors.TypeIndeterminateCommit:
		default:
			return model.ObjectRef{}, false, unresolved(err)
		}
		_, same, rerr := s.readback(ctx, rel, data)
		if ended := ctx.Err(); ended != nil {
			rerr = errors.Join(contextError(ctx, ended), rerr)
			if kindOf(err) == errors.TypeIndeterminateCommit || pending != nil {
				return model.ObjectRef{}, false, unresolved(errors.Join(err, rerr))
			}
			return model.ObjectRef{}, false, rerr
		}
		switch {
		case rerr == nil && same:
			return ref, false, nil
		case rerr == nil:
			return model.ObjectRef{}, false, corrupt(ctx, "%s: %w", ref.Location, errExists)
		case resend && kindOf(rerr) == errors.TypeNotFound && kindOf(err) == errors.TypeIndeterminateCommit && pending == nil:
			pending = err
		case kindOf(rerr) == errors.TypeNotFound:
			// A rejected create of an absent object, or a second ambiguous send, stays unresolved.
			return model.ObjectRef{}, false, indeterminate(ctx, fmt.Errorf("create of %s is unresolved: %w", ref.Location, err))
		case kindOf(err) == errors.TypeIndeterminateCommit:
			return model.ObjectRef{}, false, errors.Join(err, rerr)
		case pending != nil:
			return model.ObjectRef{}, false, unresolved(errors.Join(err, rerr))
		case kindOf(rerr) == errors.TypeCorruptMetadata:
			return model.ObjectRef{}, false, corrupt(ctx, "%s: %w", ref.Location, errExists)
		default:
			// The create certainly did not apply, so the read's failure is the outcome.
			return model.ObjectRef{}, false, rerr
		}
	}
}

// replace sends one compare-and-swap of data at rel, refusing an invalid predecessor as corrupt metadata before I/O.
// A definite rejection returns unchanged. A nil-error reply without dispatched timing and a distinct strong ETag
// is ambiguous. One fresh read can confirm the requested state only by returning exactly data at a distinct strong
// version; callers must bind those bytes to their attempt. A failed read does not settle the outcome or make its
// uncertainty permanent. Readback verifies even a different-sized bounded body without allocating a second
// record-sized buffer. A context ended by the time the body closes cannot resolve the ambiguous send. No resend.
func (s *Store) replace(ctx context.Context, rel string, data []byte, etag blob.ETag, lease blob.LeaseID, cls writeClass) (blob.ETag, error) {
	if !etag.Valid() {
		return "", corrupt(ctx, "cannot replace %s without a strong predecessor ETag", rel)
	}
	res, err := s.put(ctx, rel, data, etag, lease, cls)
	if err == nil {
		return res.ETag, nil
	}
	if kindOf(err) != errors.TypeIndeterminateCommit {
		return "", err
	}
	tag, same, rerr := s.readback(ctx, rel, data)
	if ended := ctx.Err(); ended != nil {
		rerr = errors.Join(rerr, contextError(ctx, ended))
	}
	if rerr == nil && tag.Valid() && tag != etag && same {
		return tag, nil
	}
	return "", errors.Join(fmt.Errorf("compare-and-swap of %s is unresolved: %w", rel, err), rerr)
}

// readback verifies and compares the entire bounded object, even at a different size. Only a successful close
// transfers the comparison and version. The caller interprets absence and cancellation in light of its own send.
func (s *Store) readback(ctx context.Context, rel string, data []byte) (blob.ETag, bool, error) {
	var same bool
	obj, rerr := s.getBody(ctx, rel, func(obj blob.Object, loc string) ([]byte, error) {
		if err := bodySize(ctx, obj.Ref, loc, maxRecordBytes); err != nil {
			return nil, err
		}
		var err error
		same, err = compareSizedBody(ctx, obj, loc, data)
		return nil, err
	})
	if rerr != nil {
		return "", false, rerr
	}
	return obj.etag, same, nil
}

// bodyReader is a blob.Reader over bytes.
type bodyReader struct {
	data []byte
	off  int
}

func (r *bodyReader) ReadContext(ctx context.Context, p []byte) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if r.off >= len(r.data) {
		return 0, io.EOF
	}
	n := copy(p, r.data[r.off:])
	r.off += n
	return n, nil
}

// held is a lease this Store acquired, with the local monotonic instant before which the Blob service certainly
// still holds it and the timing of its acquisition.
type held struct {
	rel     string
	id      blob.LeaseID
	expires time.Time
	timing  blob.Time
}

// acquire sends one acquisition of a new lease ID on rel. An ambiguous acquisition is released at once on a best
// effort basis; it authorizes nothing. The lease is held before its send instant plus the duration's certain local
// span.
func (s *Store) acquire(ctx context.Context, rel string, d time.Duration) (held, error) {
	return s.acquireID(ctx, rel, blob.LeaseID(uuid.New()), d)
}

// acquireID is acquire with the lease ID chosen by the caller. A malformed acknowledgement supplies no lease;
// as with an ambiguous acquisition, it triggers best-effort release of just the attempted ID.
func (s *Store) acquireID(ctx context.Context, rel string, id blob.LeaseID, d time.Duration) (held, error) {
	location := s.layout.location(rel)
	before := s.clock.now()
	t, err := s.control.AcquireLease(ctx, blob.LeaseArgs{Location: location, ID: id, Duration: d})
	if err != nil {
		if kindOf(err) == errors.TypeAmbiguousAcquisition || errors.Is(err, errLeaseReceipt) {
			s.release(ctx, held{rel: rel, id: id})
		}
		return held{}, err
	}
	h := held{rel: rel, id: id, timing: t}
	if h.expires, err = s.observedLeaseStop(before, t, d); err != nil {
		s.release(ctx, h)
		return held{}, leaseReceiptError(ctx, fmt.Errorf("lease of %s: %w", location, err))
	}
	return h, nil
}

// release attempts cleanup even after ctx ends. It does not fence an acquisition still in flight: cleanup can reach
// the target first, in which case a subsequently granted lease may remain until its finite term ends.
func (s *Store) release(ctx context.Context, h held) {
	if h.rel == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
	defer cancel()
	_ = s.control.ReleaseLease(ctx, s.layout.location(h.rel), h.id)
}

// section is a critical section holding the nonrenewed lifetime gate and, when paired, a fresh current-pointer lease.
// It stops before the gate certainly expires, so every registry write it sends is fenced by that lease. Its server
// time proof is calibrated from the gate's fresh acquisition.
type section struct {
	s       *Store
	ctx     context.Context
	cancel  context.CancelFunc
	gate    held
	pointer held
	proof   serverProof
	// stop is the local monotonic instant at which the section's budget is spent.
	stop time.Time
	// outstanding records that a write under the gate may still complete: neither lease is then released, so a
	// successor's paired section starts only after the gate expires on the server.
	outstanding bool
	// settled are works whose terminal status the section confirmed saved; close asks the dispatcher to reconcile them.
	settled []ControlWork
}

// enter acquires the lifetime gate and, when paired, then a fresh pointer lease. Neither lease is renewed. A busy
// gate is retried until one nonrenewed gate lease certainly could have expired; a busy pointer lease fails at once.
// A pointer acquisition the section's spent budget ended fails as end classifies it.
func (s *Store) enter(ctx context.Context, paired bool) (*section, error) {
	sec, err := s.open(ctx, paired)
	if err != nil || !paired {
		return sec, err
	}
	if err := sec.lockPointer(blob.LeaseID(uuid.New())); err != nil {
		err = sec.end(ctx, err)
		sec.close(ctx)
		return nil, err
	}
	return sec, nil
}

// waitLeaseRetry pauses only if another probe would fit, then rechecks the context and local cutoff after waking.
// It cannot bound the duration of a request already sent or establish when a target-side lease expires.
func (s *Store) waitLeaseRetry(ctx context.Context, cutoff time.Time) (bool, error) {
	if !s.clock.now().Add(laneRetry).Before(cutoff) {
		return false, nil
	}
	if err := s.clock.sleep(ctx, laneRetry); err != nil {
		return false, contextError(ctx, err)
	}
	if err := ctx.Err(); err != nil {
		return false, contextError(ctx, err)
	}
	return s.clock.now().Before(cutoff), nil
}

// open acquires the lifetime gate, retrying a busy gate as enter does. A paired section's budget also ends
// PairedSection after the gate's send, but it holds no pointer lease until lockPointer.
func (s *Store) open(ctx context.Context, paired bool) (*section, error) {
	beyond, err := localBeyond(gateLease, s.args.ClockPolicy.MaxRateErrorPPM)
	if err != nil {
		return nil, errors.E(ctx, errors.CatInternal, errors.TypeInternal, err)
	}
	wait := s.clock.now().Add(beyond + laneRetry)
	start := time.Now()
	gate, err := s.waitGate(ctx, wait)
	s.gateWait.Record(ctx, time.Since(start).Seconds())
	if err != nil {
		return nil, err
	}
	proof, err := calibrate(gate.timing, s.args.ClockPolicy)
	if err != nil {
		s.release(ctx, gate)
		return nil, unavailable(ctx, "calibrating server time from the lifetime gate: %w", err)
	}
	sec := &section{s: s, gate: gate, proof: proof, stop: gate.expires}
	if paired {
		end, err := addTime(gate.timing.Sent, s.args.PairedSection)
		if err != nil {
			s.release(ctx, gate)
			return nil, errors.E(ctx, errors.CatInternal, errors.TypeInternal, err)
		}
		sec.stop = earliest(sec.stop, end)
	}
	sec.ctx, sec.cancel = context.WithDeadlineCause(ctx, s.deadline(sec.stop), errSectionSpent)
	return sec, nil
}

// waitGate acquires the lifetime gate with a fresh ID per probe and returns no lease on an unconfirmed outcome.
// The cutoff bounds retries, not a probe already sent.
func (s *Store) waitGate(ctx context.Context, cutoff time.Time) (held, error) {
	for {
		gate, err := s.acquire(ctx, lifetimesName, gateLease)
		if err == nil {
			return gate, nil
		}
		switch kindOf(err) {
		case errors.TypePreconditionFailed, errors.TypeAmbiguousAcquisition:
			retry, serr := s.waitLeaseRetry(ctx, cutoff)
			if serr != nil {
				return held{}, serr
			}
			if retry {
				continue
			}
		}
		return held{}, gateError(ctx, err)
	}
}

// lockPointer acquires the current-pointer lease with id in the section. A busy or ambiguous acquisition fails at once
// as busy; the caller closes the section.
func (sec *section) lockPointer(id blob.LeaseID) error {
	if err := sec.live(); err != nil {
		return err
	}
	pointer, err := sec.s.acquireID(sec.ctx, currentName, id, pointerLease)
	if err != nil {
		return gateError(sec.ctx, err)
	}
	sec.pointer = pointer
	return nil
}

// deadline converts a local clock instant into a context deadline on the system clock.
func (s *Store) deadline(at time.Time) time.Time {
	return time.Now().Add(at.Sub(s.clock.now()))
}

// busyCause is the cause a lock-admission busy error keeps. An ambiguous acquisition's ID is retired permanently: no
// catalog authority or write is ever sent under it, and acquire's release of it is best effort and not confirmed, so
// the lease may still be granted to it and then expires. A retry acquires a fresh ID. A section that could not be
// entered fenced nothing, so an attempt it would have resolved stays unresolved. Only the text is kept, because the
// classification would otherwise win the error tree and report the lock's ambiguity as the caller's outcome.
func busyCause(err error) error {
	if kindOf(err) == errors.TypeAmbiguousAcquisition {
		return errors.New(err.Error())
	}
	return err
}

// gateError classifies a refused control lease. Only a direct missing-object observation supports the missing
// bootstrap anchor diagnosis; an unqualified NotFound leaves availability unknown and permits no initialization.
// Its selected failure, not a joined cleanup, determines the wire permanence.
func gateError(ctx context.Context, err error) error {
	switch kindOf(err) {
	case errors.TypePreconditionFailed, errors.TypeAmbiguousAcquisition:
		return errors.E(ctx, errors.CatResource, errors.TypeTemporaryUnavailable,
			fmt.Errorf("catalog control lease is busy: %w", busyCause(err)))
	case errors.TypeNotFound:
		if !blob.MissingObject(err) {
			return unconfirmed(ctx, err, "cannot establish absence of the catalog control lease target")
		}
		return errors.E(ctx, errors.CatCatalog, errors.TypeUnsupportedOperation,
			fmt.Errorf("catalog bootstrap anchor is absent: %w", err))
	}
	return err
}

// errSectionSpent is the cause of a section context that ended because its conservative budget was spent.
var errSectionSpent = errors.New("catalog control section expired")

// errCleanupSpent is the cause of a detached cleanup context that ended because its cleanupTimeout budget was spent.
var errCleanupSpent = errors.New("catalog cleanup budget expired")

// budgetEnded reports that err is a retryable cancellation or deadline after budget ended with cause, which its work
// then took as its end. A nil error, a permanent deadline the work itself judged and every other error are not.
func budgetEnded(budget context.Context, cause, err error) bool {
	if err == nil || !errors.Is(context.Cause(budget), cause) {
		return false
	}
	d := errors.Details(err)
	if d.GetPermanent() {
		return false
	}
	switch errors.Type(d.GetKind()) {
	case errors.TypeCanceled, errors.TypeDeadlineExceeded:
		return true
	}
	return false
}

// cleanupEnd classifies err, returned by cleanup work under the detached cleanup context, for the caller of ctx. A
// cancellation or deadline caused by the cleanup's spent budget is retryable unavailability while ctx is live, and the
// caller's own cancellation or deadline once ctx ended. A nil error, a permanent deadline and every other error are
// returned unchanged, so an ambiguous write stays IndeterminateCommit.
func cleanupEnd(ctx, cleanup context.Context, err error) error {
	if !budgetEnded(cleanup, errCleanupSpent, err) {
		return err
	}
	// Only the text is kept, so the cleanup context's classification does not win the error tree.
	if ctx.Err() != nil {
		return contextError(ctx, fmt.Errorf("%w: %s", ctx.Err(), err))
	}
	return errors.E(ctx, errors.CatResource, errors.TypeTemporaryUnavailable, fmt.Errorf("%w: %s", errCleanupSpent, err),
		errors.WithLogLevel(errors.LevelWarn))
}

// live reports an error once the section's budget is spent on the injected clock or its context ended. A budget spent
// while the caller's context is still live is the section's own retryable unavailability.
func (sec *section) live() error {
	if sec.ctx.Err() != nil {
		return sectionEnd(sec.ctx)
	}
	if !sec.s.clock.now().Before(sec.stop) {
		return errors.E(sec.ctx, errors.CatResource, errors.TypeTemporaryUnavailable, errSectionSpent)
	}
	return nil
}

// timeError classifies a server time proof that supplies no authority now.
func (sec *section) timeError(err error) error {
	return unavailable(sec.ctx, "catalog server time is uncertain: %w", err)
}

// usable reports that the server certainly has not reached expiry.
func (sec *section) usable(expiry time.Time) (bool, error) {
	ok, err := sec.proof.usable(sec.s.clock.now(), expiry)
	if err != nil {
		return false, sec.timeError(err)
	}
	return ok, nil
}

// expired reports that the server has certainly passed expiry.
func (sec *section) expired(expiry time.Time) (bool, error) {
	ok, err := sec.proof.expired(sec.s.clock.now(), expiry)
	if err != nil {
		return false, sec.timeError(err)
	}
	return ok, nil
}

// bounds is the server time interval the section's proof gives now.
func (sec *section) bounds() (serverInterval, error) {
	b, err := sec.proof.bounds(sec.s.clock.now())
	if err != nil {
		return serverInterval{}, sec.timeError(err)
	}
	return b, nil
}

// now is the server time's upper bound: the server certainly has not passed it yet.
func (sec *section) now() (time.Time, error) {
	b, err := sec.proof.bounds(sec.s.clock.now())
	if err != nil {
		return time.Time{}, sec.timeError(err)
	}
	return b.Hi, nil
}

// localStop is the holder-local monotonic instant before which the server certainly has not reached expiry.
func (sec *section) localStop(expiry time.Time) (time.Time, error) {
	stop, err := sec.proof.localStop(sec.s.clock.now(), expiry)
	if err != nil {
		return time.Time{}, sec.timeError(err)
	}
	return stop, nil
}

// settle records that the section confirmed work's terminal status saved.
func (sec *section) settle(work ControlWork) { sec.settled = append(sec.settled, work) }

// sectionEnd classifies the end of a section context: a spent section budget is retryable unavailability, and the
// caller's own end keeps its cancellation or deadline.
func sectionEnd(ctx context.Context) error {
	if cause := context.Cause(ctx); errors.Is(cause, errSectionSpent) {
		return errors.E(ctx, errors.CatResource, errors.TypeTemporaryUnavailable, fmt.Errorf("%w: %w", cause, ctx.Err()))
	}
	return contextError(ctx, ctx.Err())
}

// note records an error from a write in the section: an ambiguous one keeps the leases until they expire.
func (sec *section) note(err error) error {
	if kindOf(err) == errors.TypeIndeterminateCommit {
		sec.outstanding = true
	}
	return err
}

// end classifies err, returned by work in the section, before the section closes. A cancellation or deadline caused
// by the section's spent budget while the caller's ctx is still live is the section's own retryable unavailability,
// whichever request it ended. A nil error, the caller's own end, a permanent deadline the work itself judged and every
// other error are returned unchanged, so an ambiguous write stays IndeterminateCommit.
func (sec *section) end(ctx context.Context, err error) error {
	if ctx.Err() != nil || !budgetEnded(sec.ctx, errSectionSpent, err) {
		return err
	}
	// Only the text is kept, so the context's classification does not win the error tree.
	return errors.E(ctx, errors.CatResource, errors.TypeTemporaryUnavailable, fmt.Errorf("%w: %s", errSectionSpent, err))
}

// finish classifies the error *err of work in the section as end does, then closes the section. It is deferred by
// the caller that entered the section, with that caller's ctx.
func (sec *section) finish(ctx context.Context, err *error) {
	*err = sec.end(ctx, *err)
	sec.close(ctx)
}

// close ends the section. Without an outstanding write it releases the pointer lease, then the gate. It then asks the
// dispatcher to reconcile the works the section settled.
func (sec *section) close(ctx context.Context) {
	sec.cancel()
	if !sec.outstanding {
		sec.s.release(ctx, sec.pointer)
		sec.s.release(ctx, sec.gate)
	}
	for _, work := range sec.settled {
		sec.s.reconcile(ctx, work)
	}
}
