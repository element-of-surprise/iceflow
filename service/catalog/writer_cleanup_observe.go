package catalog

import (
	"slices"

	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// writerCleanupTrace borrows stationary first-writer evidence. installed is the exact observed registry with the
// inserted writer. removed, when non-nil, is the exact observed writer-only removal immediately preceding the
// proposed ticket-only clear. The caller authenticates these observations, the ticket and writer, all enrollment
// identities, versions and leases, and the terminal decision. The trace alone authenticates none of them.
type writerCleanupTrace struct {
	history   writerCleanupHistory
	installed []byte
	removed   []byte
	body      []byte
	// ticket lists the conditions of installation and every pre-insertion renewal, in order.
	ticket []blob.ETag
	// insert and remove are the conditions of writer insertion and writer-only or combined removal.
	insert, remove blob.ETag
	// clear is the ticket-only clear's condition, absent unless removed is supplied.
	clear blob.ETag
}

// observeWriterCleanup compares a single GET of the registry with the proposed cleanup's exact bytes. It
// requires a writer in the insertion evidence and one allowed edit from it, or exactly two edits (writer-only
// followed by ticket-only). A pre-insertion registry without the writer cannot start either path. Every supplied
// condition must be strong, distinct and present exactly for its step. Invalid histories fail before I/O;
// structural/body refusals follow classify and target errors follow exactWriterTarget. No refusal returns a kind
// or version. A mismatch does not show the cleanup never landed: a later legitimate edit can replace its bytes.
// The observer cannot detect an omitted or reordered renewal; the caller must supply the complete history.
// Success shows target content, not authorship, an atomic provider settlement, a refund, authority
// for a second clear, or any of the caller's prerequisite observations.
func (s *Store) observeWriterCleanup(ctx context.Context, c writerCleanupTrace) (cleanupEdit, blob.ETag, error) {
	if err := s.begin(ctx); err != nil {
		return 0, "", err
	}
	defer s.end()
	if len(c.ticket) == 0 || len(c.ticket) > 1+maxTicketRenewals || (c.removed != nil) != (c.clear != "") {
		return 0, "", errors.ErrInvalidArgument(ctx, errors.New("incomplete stationary cleanup conditions"))
	}
	versions := make([]blob.ETag, 0, len(c.ticket)+3)
	versions = append(versions, c.ticket...)
	versions = append(versions, c.insert, c.remove)
	if c.removed != nil {
		versions = append(versions, c.clear)
	}
	for i, tag := range versions {
		if !tag.Valid() || slices.Contains(versions[:i], tag) {
			return 0, "", errors.ErrInvalidArgument(ctx, errors.New("cleanup requires distinct strong registry conditions"))
		}
	}
	prior := c.installed
	if c.removed != nil {
		kind, err := c.history.classify(ctx, prior, c.removed)
		if err != nil {
			return 0, "", err
		}
		if kind != removeWriter {
			return 0, "", unsupported(ctx, "ticket-only cleanup needs the writer-only predecessor edit")
		}
		prior = c.removed
	}
	kind, err := c.history.classify(ctx, prior, c.body)
	if err != nil {
		return 0, "", err
	}
	if (kind == clearWriterTicket) != (c.removed != nil) {
		return 0, "", unsupported(ctx, "cleanup does not start at the installed writer")
	}
	tag, err := s.exactWriterTarget(ctx, lifetimesName, versions, c.body)
	if err != nil {
		return 0, "", err
	}
	return kind, tag, nil
}
