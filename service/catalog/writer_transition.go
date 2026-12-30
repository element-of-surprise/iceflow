package catalog

import (
	"slices"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// checkWriterInsertion compares a proposed registry body with the latest observed installation or renewal in a
// caller-validated provider root. The first attempt's manifest and intent must both be observed. It checks bytes
// and revision headroom, not the current ETag, lease, clock, incarnation authority, funding or status transition.
// Checking the separately held identity's DrainMember kind is the caller's responsibility. A recorded terminal
// or incompatible admission permanently excludes this attempt; an unobserved prerequisite may still settle.
// It performs no I/O, changes no state and grants no right to enroll, dispatch or recover a write.
func (p scopeCells) checkWriterInsertion(ctx context.Context, root *dispatch.ScopeCells, tx model.TransactionID, body []byte) error {
	_, err := p.writerEvidence(ctx, root, writerProposal{tx: tx, body: body})
	return err
}

// writerEvidence returns the admitting predecessor, intent and row for a proposal passing the insertion comparison.
// Both predecessors borrow root's immutable bytes; the decoded intent and registration are owned by the result.
// A supplied gate must not reuse a lease named by this ticket. Neither the provider nor a target is read,
// and a match says nothing about whether the proposer holds a lease or the proposal will land.
func (p scopeCells) writerEvidence(ctx context.Context, root *dispatch.ScopeCells, proposal writerProposal) (writerAdmission, error) {
	var zero writerAdmission
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	tx := proposal.tx
	i, ok := allocationIndex(root, tx)
	if !ok {
		return zero, unavailable(ctx, "writer insertion needs allocated work")
	}
	f := root.Allocations[i].FirstAttempt
	r := f.GetReservation()
	if f.GetTerminal() != nil || f.GetReadAdmission() != nil || r.GetClear() != nil {
		return zero, unsupported(ctx, "attempt already ended or selected a different admission")
	}
	if !f.GetObserved() || !r.GetObserved() {
		return zero, unavailable(ctx, "writer insertion needs an admitting ticket")
	}
	_, prior, observed := ticketTarget(r)
	if !*observed {
		return zero, unavailable(ctx, "writer insertion needs an observed current ticket")
	}
	for _, m := range root.CursorRoots {
		if m.Transaction != string(tx) {
			continue
		}
		if m.TicketId == "" || !m.Observed || !m.Intent.GetObserved() {
			return zero, unavailable(ctx, "writer insertion needs an observed writer intent")
		}
		var v storage.IntentRecord
		if err := decodeRecord(ctx, m.Intent.Body, &v); err != nil {
			return zero, err
		}
		next, g, err := addedLive(ctx, prior, proposal.body, v.RegistrationIncarnation, storage.RegistrationKind_REGISTRATION_KIND_WRITER)
		if err != nil {
			return zero, err
		}
		if v.ExecutionMode != storage.ExecutionMode_EXECUTION_MODE_PUBLICATION || !issuedBy(next.Reservation, &v) || !p.matchesRegistration(g, m, &v) {
			return zero, unsupported(ctx, "proposed writer differs from the ticket or intent")
		}
		if gate := proposal.gate; gate != "" && (gate == next.Reservation.LaneLeaseId || gate == r.GateLeaseId ||
			slices.ContainsFunc(r.Renewals, func(n *dispatch.TicketRenewal) bool { return n.GateLeaseId == gate })) {
			return zero, errors.ErrInvalidArgument(ctx, errors.New("writer insertion gate reuses a lease named by its ticket"))
		}
		if _, exists := cursorIndex(root, g.Id); exists {
			return zero, unsupported(ctx, "writer ID already enrolled for a cursor")
		}
		if err := checkRegistrationNames(ctx, root, next, g); err != nil {
			return zero, err
		}
		if err := checkReleaseRevisions(ctx, next.Revision, next); err != nil {
			return zero, err
		}
		return writerAdmission{intent: &v, row: g, prior: f.Body, registryPrior: prior}, nil
	}
	return zero, unavailable(ctx, "writer insertion needs a ticket-bound manifest")
}
