package catalog

import (
	"slices"

	"google.golang.org/protobuf/proto"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// writerVersions holds the status versions consumed in order by ADMITTING, NEW and the terminal replacement.
type writerVersions [3]blob.ETag

// writerTerminalInput borrows the already-observed NEW and enrolled replacement bytes and their version history.
// The caller must independently verify that newBody is exactly the status read at versions[2], not just a
// matching decoded predecessor. Neither slice may change until the observation returns.
type writerTerminalInput struct {
	tx       model.TransactionID
	versions writerVersions
	newBody  []byte
	body     []byte
}

// observeWriterTerminal compares one status GET with borrowed replacement bytes and their three predecessor versions.
// The caller must already have bound these inputs to the same authorized enrollment and NEW predecessor. The
// terminal must also preserve the supplied NEW record except for the first termination edits, including a
// single revision increment and the fence time as the update time. That comparison is semantic; the subsequent
// GET must match the enrolled terminal bytes exactly. Neither verifies a fence or attributes a write to its sender.
// Malformed or revision-exhausted stored NEW is corrupt metadata; malformed proposed terminal bytes are invalid
// input. A closed Store, invalid inputs and unsupported terminal shapes fail before I/O. A missing admitted status is
// corruption; an inconclusive 404 is unavailability. A different valid size leaves the request unconfirmed
// without inspecting the bytes or ETag. Different bytes or a predecessor version also leave it unconfirmed;
// this does not establish that it never landed or that another read will confirm it. A completed GET does
// not suppress caller cancellation. No retry, settlement or v1 provider read occurs.
func (s *Store) observeWriterTerminal(ctx context.Context, in writerTerminalInput) (blob.ETag, error) {
	if err := s.begin(ctx); err != nil {
		return "", err
	}
	defer s.end()
	tx, prior, body := in.tx, in.versions, in.body
	for i, tag := range prior {
		if !tag.Valid() || slices.Contains(prior[:i], tag) {
			return "", errors.ErrInvalidArgument(ctx, errors.New("terminal observation requires three distinct strong predecessor versions"))
		}
	}
	var r storage.StatusRecord
	if err := decodeRecord(ctx, body, &r); err != nil {
		return "", codecError(ctx, errors.CatRequest, errors.TypeInvalidArgument, err)
	}
	if r.TransactionId != string(tx) {
		return "", errors.ErrInvalidArgument(ctx, errors.New("terminal body does not name the enrolled transaction"))
	}
	if len(r.Attempts) != 1 ||
		r.Attempts[0].AttemptId != 1 || r.Attempts[0].Outcome != storage.AttemptOutcome_ATTEMPT_OUTCOME_DEFINITIVELY_UNCOMMITTED ||
		r.Attempts[0].Capability != nil {
		return "", unsupported(ctx, "terminal observation requires this transaction's first fenced writer without a capability")
	}
	a := r.Attempts[0]
	want, err := terminalRecord(ctx, in.newBody, a.FenceEvidence, a.Reason)
	if err != nil {
		return "", err
	}
	if !proto.Equal(want, &r) {
		return "", errors.ErrInvalidArgument(ctx, errors.New("enrolled terminal is not a termination of the observed NEW"))
	}
	return s.exactWriterStatus(ctx, tx, prior[:], body)
}

// exactWriterStatus reads one verified status at the expected length and requires the exact supplied bytes at
// a strong version outside the validated predecessor history. The caller holds the Store open and has already
// bound the bytes to the named transaction. Missing status, invalid strong version or corrupt data is CorruptMetadata;
// a different valid length, content or predecessor version is TemporaryUnavailable. Read and close errors propagate.
// No error returns a version, even if a body arrived during cancellation.
func (s *Store) exactWriterStatus(ctx context.Context, tx model.TransactionID, prior []blob.ETag, body []byte) (blob.ETag, error) {
	return s.exactWriterTarget(ctx, statusName(tx), prior, body)
}

// exactWriterTarget compares one admitted target with the borrowed bytes. Only exact content under a strong
// version different from all supplied conditions confirms it. Definite absence, a malformed response or a weak
// version on matching-size content is corruption. A different valid size, content, or a replaced version is
// inconclusive (TemporaryUnavailable). Read and close errors propagate. Neither absence nor mismatch is a refund.
// The caller holds the Store open and has validated the target, conditions and expected replacement.
func (s *Store) exactWriterTarget(ctx context.Context, rel string, prior []blob.ETag, body []byte) (blob.ETag, error) {
	var matches bool
	target, err := s.getBody(ctx, rel, func(obj blob.Object, location string) ([]byte, error) {
		var err error
		matches, err = compareBody(ctx, obj, location, maxRecordBytes, body)
		return nil, err
	})
	if ended := ctx.Err(); ended != nil {
		return "", errors.Join(contextError(ctx, ended), err)
	}
	if err != nil {
		if kindOf(err) == errors.TypeNotFound {
			return "", corrupt(ctx, "admitted target %s %w", rel, errMissing)
		}
		return "", err
	}
	if !target.etag.Valid() {
		return "", corrupt(ctx, "observation of %s has no strong target version", rel)
	}
	if slices.Contains(prior, target.etag) || !matches {
		return "", unavailable(ctx, "exact replacement of %s not observed under a new target version", rel)
	}
	if err := ctx.Err(); err != nil {
		return "", contextError(ctx, err)
	}
	return target.etag, nil
}
