package catalog

import (
	"bytes"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// checkReadWork requires a funded first attempt, the read-only identity that owns it and the exact
// admitting status still installed. The caller conditions its enrollment on this allocation root.
func (p scopeCells) checkReadWork(ctx context.Context, root *dispatch.ScopeCells, tx model.TransactionID) error {
	return p.checkAdmittingWork(ctx, root, tx, false)
}

// checkAdmittingWork checks the immutable identity and exact admitting predecessor. A control writer must also
// prove the installed ticket and local lease receipts through its attachment before enrolling any work.
func (p scopeCells) checkAdmittingWork(ctx context.Context, root *dispatch.ScopeCells, tx model.TransactionID, writer bool) error {
	i, ok := allocationIndex(root, tx)
	if !ok {
		return unavailable(ctx, "first read attempt has no allocation")
	}
	a := root.Allocations[i]
	f := a.FirstAttempt
	if f == nil || !f.Observed || f.Terminal != nil || (f.Reservation != nil) != writer || f.ReadAdmission != nil || f.GetReservation().GetClear() != nil {
		return unavailable(ctx, "first read attempt is not admitting")
	}
	slot, _, err := p.slot(tx).load(ctx)
	if err != nil {
		return err
	}
	if err := checkAllocation(ctx, a, slot); err != nil {
		return err
	}
	var identity storage.IdentityRecord
	if err := decodeRecord(ctx, slot.Create.Body, &identity); err != nil {
		return codecError(ctx, errors.CatStorage, errors.TypeCorruptMetadata, err)
	}
	if writer {
		if identity.ExecutionMode != storage.ExecutionMode_EXECUTION_MODE_PUBLICATION || identity.RequestKind != model.KindDrainMember {
			return unsupported(ctx, "ticket-bound work requires a DrainMember identity")
		}
	} else if identity.ExecutionMode != storage.ExecutionMode_EXECUTION_MODE_READ_ONLY {
		return unsupported(ctx, "attempt manifest requires a durable read identity")
	}

	data, tag, err := readSlotBlob(ctx, p.targets, newLayout(p.scope).location(statusName(tx)))
	if err != nil {
		return err
	}
	if string(tag) == f.IfMatch || !bytes.Equal(data, f.Body) {
		return unavailable(ctx, "admitting status is no longer current")
	}
	return nil
}

// workTicket checks a first attempt's current admitting status and, for a control writer, reads the latest exact
// installed registry under the attachment's gate and lane receipts. It is not a publication or execution fence.
func (c *dispatchClient) workTicket(ctx context.Context, root *dispatch.ScopeCells, tx model.TransactionID) (string, error) {
	i, ok := allocationIndex(root, tx)
	if !ok {
		return "", unavailable(ctx, "first attempt has no allocation")
	}
	r := root.Allocations[i].FirstAttempt.GetReservation()
	if err := c.pool.checkAdmittingWork(ctx, root, tx, r != nil); err != nil {
		return "", err
	}
	if r == nil {
		return "", nil
	}
	if _, _, err := c.heldRegistry(ctx, r); err != nil {
		return "", err
	}
	_, body, observed := ticketTarget(r)
	var held storage.LifetimesRecord
	if err := decodeRecord(ctx, body, &held); err != nil {
		return "", err
	}
	*observed = true
	return held.Reservation.TicketId, nil
}
