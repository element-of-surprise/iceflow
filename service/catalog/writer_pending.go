package catalog

import (
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// writerPending measures logical pending operations and full-body envelopes, not retained growth or receipt space.
type writerPending struct {
	operations uint32
	bytes      int64
}

// pendingWriter sizes a conservative one-writer schedule before registry insertion from the measured local admission
// writes and the original ticket body's length, which v1 already charges for clearance.
// Insertion, NEW and writer-only removal get distinct slots; the first ticket clear keeps its slot with its body
// allowance topped up to the catalog ceiling. A combined removal uses that first-clear slot instead; the caller
// must exclude competing cleanup alternatives and separately fund any renewal after insertion. A stranded combined
// removal has no second-clear recovery in this schedule, which funds recovery of ticket-only clearance alone.
// The existing attempt envelope can transfer to the admitted terminal only after any competing admission failure
// is durably fenced. The caller must enforce that condition and fit this grant in room net of the standing
// scope reserve. Neither this calculation nor the v1 dispatcher withholds that reserve.
func pendingWriter(ctx context.Context, w writerFootprint) (writerPending, error) {
	if err := ctx.Err(); err != nil {
		return writerPending{}, err
	}
	if min(w.registryBytes, w.statusBytes, w.ticketCredit) <= 0 || max(w.registryBytes, w.statusBytes, w.ticketCredit) > maxRecordBytes {
		return writerPending{}, errors.ErrInvalidArgument(ctx, errors.New("pending writer sizing requires bounded nonempty target bodies"))
	}
	return writerPending{
		operations: 3, // insertion, NEW, writer-only removal
		bytes:      w.registryBytes + w.statusBytes + maxRecordBytes + (maxRecordBytes - w.ticketCredit),
	}, nil
}

// scopeRecoveryPending sizes the standing second-clear envelope for a fresh scope with unrestricted encodable
// registry bodies. Provision it before the first ticket; no writer acquires or releases it. It grants no recovery
// authority and does not include the provider encoding of either clear's permanent history.
func scopeRecoveryPending() writerPending {
	return writerPending{operations: 1, bytes: maxRecordBytes}
}
