package catalog

import (
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// writerRetained separates additional registry bytes needed from status credit already held for the attempt.
// Neither field is a pending body length or a grant. Status credit is not available for registry or other work.
type writerRetained struct {
	registryNeed, statusCreditAfterNEW int64
}

// retainedWriter measures the stationary cleanup alternatives of a validated writer footprint. It assumes no
// unrelated edits or renewal after insertion. A later registry change requires a fresh growth check, not reuse
// of this estimate. Keep registry backing even after writer-only removal; settle only on verified clearance
// (separate or combined) against its actual remaining charge. Keep status backing through verified termination,
// even if NEW loses. Neither a measurement nor a lost response releases anything.
func retainedWriter(ctx context.Context, w writerFootprint) (writerRetained, error) {
	if err := ctx.Err(); err != nil {
		return writerRetained{}, err
	}
	if min(w.cleanup.remove, w.cleanup.clear, w.cleanup.combined) <= 0 ||
		max(w.registryBytes, w.statusBytes, w.cleanup.remove, w.cleanup.clear, w.cleanup.combined) > maxRecordBytes ||
		w.registryGrowth <= 0 || w.registryGrowth >= w.registryBytes || w.statusGrowth <= 0 || w.statusGrowth >= w.statusBytes ||
		w.registryBytes-w.registryGrowth != w.ticketCredit {
		return writerRetained{}, errors.ErrInvalidArgument(ctx, errors.New("retained writer sizing requires bounded targets and their admission growth"))
	}
	peak := max(w.registryBytes, w.cleanup.remove, w.cleanup.clear, w.cleanup.combined)
	return writerRetained{registryNeed: peak - w.ticketCredit, statusCreditAfterNEW: attemptBudget - w.statusGrowth}, nil
}
