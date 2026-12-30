package catalog

import (
	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/service/context"
)

// writerFootprint measures two prospective admission writes and their stationary cleanup alternatives,
// not the size of their provider receipts.
// Each full body needs its own envelope if both are outstanding. Growth is the signed target delta relative
// to its own predecessor, not a new charge against an attempt budget or a credit before settlement.
// rootRoom is the signed number of bytes left by the existing v1 completion projection. Its allowance for a
// bounded v1 terminal is not an allowance for terminating a writer from NEW.
// ticketCredit is the original installation's pending envelope, not the size of the latest renewal.
type writerFootprint struct {
	registryBytes, statusBytes   int64
	registryGrowth, statusGrowth int64
	rootRoom                     int64
	ticketCredit                 int64
	cleanup                      writerCleanupSize
}

// measureWriter derives both mutable target sizes from a single validated provider view and the local registry
// candidate and reports the space left by that root's v1 completion projection. The caller must separately
// bind the intent to the settled DrainMember identity. It reads no targets and promises no capacity: the writer's
// own receipts, grants and termination are not included. Its cleanup sizes cover only the stationary registry
// alternatives of writerCleanup, not an entitlement to either. It neither enrolls nor sends.
func (p scopeCells) measureWriter(ctx context.Context, root *dispatch.ScopeCells, proposal writerProposal) (writerFootprint, error) {
	w, err := p.writerEvidence(ctx, root, proposal)
	if err != nil {
		return writerFootprint{}, err
	}
	status, err := w.statusBody(ctx)
	if err != nil {
		return writerFootprint{}, err
	}
	cleanup, err := writerCleanup(ctx, w.registryPrior)
	if err != nil {
		return writerFootprint{}, err
	}
	i, _ := allocationIndex(root, proposal.tx) // writerEvidence found this allocation and its observed ticket.
	return writerFootprint{
		registryBytes: int64(len(proposal.body)), registryGrowth: int64(len(proposal.body) - len(w.registryPrior)),
		ticketCredit: int64(len(root.Allocations[i].FirstAttempt.Reservation.Body)),
		statusBytes:  int64(len(status)), statusGrowth: int64(len(status) - len(w.prior)),
		rootRoom: int64(slotLimit - completionSize(root)),
		cleanup:  cleanup,
	}, nil
}
