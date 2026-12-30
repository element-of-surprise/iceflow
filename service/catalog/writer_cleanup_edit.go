package catalog

import (
	"bytes"
	"math"
	"slices"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"google.golang.org/protobuf/proto"
)

// cleanupEdit identifies the exact logical effect of one proposed registry replacement. Zero is not an edit.
type cleanupEdit uint8

const (
	// removeWriter keeps the installed ticket.
	removeWriter cleanupEdit = iota + 1
	// clearWriterTicket clears only the ticket. An absent row is not evidence that a writer was ever installed.
	clearWriterTicket
	// removeWriterAndTicket removes both in the same replacement.
	removeWriterAndTicket
)

// writerCleanupHistory borrows the exact writer and reservation from their independently verified installation.
// The caller must establish the predecessor version and, for ticket-only clearance, confirmed writer removal.
type writerCleanupHistory struct {
	writer *storage.Registration
	ticket *storage.Reservation
}

// classify compares a proposed cleanup to its registry predecessor. It permits only a single revision increment,
// removing this writer, clearing this ticket, or both. Unrelated rows and other fields must be unchanged. It
// refuses closed rows the Store would prune and aliases of the writer ID or transaction attempt. The check is
// exact for the proposed body: it must equal this build's Store encoding of the allowed edit. Inconsistent input
// identities, non-live or non-writer installation evidence, or a wrong replacement are InvalidArgument.
// Malformed stored bytes are CorruptMetadata. Unsupported attempts or predecessors, including one that differs from
// installation evidence, are UnsupportedOperation. The caller must still retain the exact conditional send.
// It verifies no terminal, authority, lease, version or funding; clearWriterTicket alone grants no recovery right.
func (h writerCleanupHistory) classify(ctx context.Context, prior, body []byte) (cleanupEdit, error) {
	w, t := h.writer, h.ticket
	if w.GetKind() != storage.RegistrationKind_REGISTRATION_KIND_WRITER || w.GetState() != storage.RegistrationState_REGISTRATION_STATE_LIVE ||
		t.GetAttemptId() == 0 || w.GetAttempt().GetAttemptId() != t.AttemptId || w.Attempt.TransactionId != t.TransactionId || w.Incarnation != t.HolderIncarnation {
		return 0, errors.ErrInvalidArgument(ctx, errors.New("cleanup needs the installed first writer and its ticket"))
	}
	if t.AttemptId != 1 {
		return 0, unsupported(ctx, "cleanup supports only the first writer attempt")
	}
	var before, next storage.LifetimesRecord
	if err := decodeRecord(ctx, prior, &before); err != nil {
		return 0, codecError(ctx, errors.CatStorage, errors.TypeCorruptMetadata, err)
	}
	if err := decodeRecord(ctx, body, &next); err != nil {
		return 0, codecError(ctx, errors.CatRequest, errors.TypeInvalidArgument, err)
	}
	if before.Revision == math.MaxUint64 || !proto.Equal(before.Reservation, t) {
		return 0, unsupported(ctx, "cleanup needs the unchanged installed ticket and an available revision")
	}
	index := -1
	for i, g := range before.Registrations {
		if g.State == storage.RegistrationState_REGISTRATION_STATE_CLOSED {
			return 0, unsupported(ctx, "writer cleanup cannot also prune a closed registration")
		}
		if g.Id == w.Id || g.GetAttempt().GetTransactionId() == t.TransactionId && g.GetAttempt().GetAttemptId() == 1 {
			if index != -1 || !proto.Equal(g, w) {
				return 0, unsupported(ctx, "cleanup predecessor aliases or changes the enrolled writer")
			}
			index = i
		}
	}
	kind := removeWriter
	if index >= 0 {
		before.Registrations = slices.Delete(before.Registrations, index, index+1)
	}
	if index < 0 || next.Reservation == nil {
		before.Reservation = nil
		kind = clearWriterTicket
		if index >= 0 {
			kind = removeWriterAndTicket
		}
	}
	before.Revision++
	want, err := encode(ctx, &before)
	if err != nil {
		return 0, err
	}
	if !bytes.Equal(want, body) {
		return 0, errors.ErrInvalidArgument(ctx, errors.New("registry replacement differs from the enrolled writer cleanup"))
	}
	return kind, nil
}
