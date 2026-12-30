// This test-only probe models the proposed enrollment CAS. It deliberately omits successor authorization and
// target dispatch to expose the recovery gap. It must not be used as a catalog implementation.
package catalog

import (
	"bytes"
	"crypto/sha256"
	"uuid"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/proto"
)

// handoffEnrollArgs names the transactions and the operation of one successor clear enrollment. It carries no
// predecessor bytes, versions or lease IDs: enrollHandoffClear observes and derives all of them itself.
type handoffEnrollArgs struct {
	// Predecessor is the old first attempt's transaction, whose installed reservation the clear removes.
	Predecessor model.TransactionID
	// Successor is the distinct transaction on whose behalf this attachment enrolls the clear. It must already have
	// a settled identity allocation in the same pool.
	Successor model.TransactionID
	// ID is the fresh operation ID of the one future target request. It must belong to no enrollment in the pool.
	ID uuid.UUID
}

// validate refuses, without I/O, a transaction that is not a 64-character identity digest, a successor that is the
// predecessor, or a nil operation ID.
func (a handoffEnrollArgs) validate(ctx context.Context) error {
	for _, tx := range [...]model.TransactionID{a.Predecessor, a.Successor} {
		if len(tx) != 64 {
			return errors.ErrInvalidArgument(ctx, errors.New("handoff transaction is not an identity digest"))
		}
		if _, err := digestOf(ctx, string(tx)); err != nil {
			return errors.ErrInvalidArgument(ctx, errors.New("handoff transaction is not an identity digest"))
		}
	}
	switch {
	case a.Predecessor == a.Successor:
		return errors.ErrInvalidArgument(ctx, errors.New("handoff successor is the predecessor"))
	case a.ID == uuid.Nil():
		return errors.ErrInvalidArgument(ctx, errors.New("handoff clear requires a non-nil operation ID"))
	}
	return nil
}

// handoffEnrollment is one acknowledged enrollment of a successor's clear of a terminal predecessor's reservation:
// the provider root now holds, under the predecessor's reservation, an unobserved clear of exactly body against
// registry under gate. Only enrollHandoffClear returns one, and only after the conditional root CAS that enrolled it
// was acknowledged with a new strong version; neither a readback nor an ambiguous reply ever yields one.
//
// It is enrollment, not target confirmation. The target registry still holds the reservation, nothing has been
// sent, and the reservation's whole pending operation, full-body envelope and retained delta stay charged until a
// later exact readback confirms the cleared bytes at a version other than registry. The value only describes the
// request; it grants no right to send it, and no function sends it, whether the value is kept or lost. It is in memory
// only, and the durable clear records no successor, so no later process can tell whose clear it is. It is not a
// lease, a fence, authority over the predecessor's transaction, or deployment, generation or publication authority.
type handoffEnrollment struct {
	// predecessor is the transaction whose reservation the clear removes.
	predecessor model.TransactionID
	// successor is the transaction the clear was enrolled for. The durable clear does not record it.
	successor model.TransactionID
	// id is the enrolled operation ID of the one target request.
	id uuid.UUID
	// registry is the registry version the target request must be conditioned on, as enrolled.
	registry blob.ETag
	// gate, lane and pointer are this attachment's local receipts at enrollment; the request must use gate. They show
	// only local acknowledgements, never that any lease is still held.
	gate, lane, pointer blob.LeaseID
	// body is the exact enrolled removal; it is a fresh, caller-owned slice.
	body []byte
}

// handoffLeases returns this attachment's local lifetime-gate, publication-lane and current-pointer receipts when all
// three are recorded, pairwise distinct and have no acquisition in flight. Like sawReservationLeases, it does not
// account for expiry, process replacement or external activity and is never a fence.
func (c *dispatchClient) handoffLeases() (gate, lane, pointer blob.LeaseID, ok bool) {
	c.leasesMu.Lock()
	defer c.leasesMu.Unlock()
	gate, lane, pointer = c.leases[0].id, c.leases[1].id, c.leases[2].id
	var none blob.LeaseID
	ok = gate != none && lane != none && pointer != none && gate != lane && gate != pointer && lane != pointer &&
		c.leases[0].inflight == 0 && c.leases[1].inflight == 0 && c.leases[2].inflight == 0
	return gate, lane, pointer, ok
}

// enrollHandoffClear models, through one conditional provider-root CAS and with target reads but no target write, a
// successor's single clear of a terminal predecessor's installed first DrainMember reservation against which no
// clear is enrolled: proposed no-prior-clear enrollment. This test-only probe does not meet DESIGN.md's first-writer
// handoff gate: fixture receipts can survive the section that acquired them, and no admitted Store call presents its
// own section, lane, principal or deadline. Nothing here sends, confirms or installs anything on a target.
//
// Under this attachment's admission, it requires the attachment's three local lease receipts before any I/O, then
// takes observePredecessor's bracketed observation of args.Predecessor, rereads the provider root and requires the
// observed version, and derives the removal itself from that root's latest observed ticket. It refuses a holder
// incarnation or receipt of the old reservation, requires args.Successor to have a settled, uninitiated publication
// DrainMember identity in the same pool, scans every pool enrollment for args.ID, validates the complete enrolled
// record, rereads the registry and the receipts, and only then conditions its root CAS on the observed root version.
// That CAS fills the reservation's one-shot clear slot: the clear names the observed registry version and this
// attachment's gate receipt. Charges do not change: the clear's pending operation and envelope were funded when the
// reservation was enrolled, and nothing is refunded before verified clearance.
//
// The operation ID scan of the very root the CAS replaces, and its cells, precedes the CAS, so a reused ID found
// there never spends the slot. After the acknowledgement, the pool's own scan runs again, as for every pooled send,
// and its refusal returns no enrollment; the clear then stays enrolled, unsent and charged.
//
// Refusals:
//   - An invalid argument is a permanent InvalidArgument before any I/O.
//   - A missing, shared or in-flight receipt is a retryable TemporaryUnavailable before any I/O, as is a closed or
//     unrecovered attachment.
//   - Every refusal of observePredecessor is returned unchanged, including TemporaryUnavailable while any allocation
//     in the pool, the successor's included, is unsettled, and UnsupportedOperation once any clear is enrolled.
//   - A provider root other than the observed version, a registry other than the observed version and ticket bytes,
//     or a receipt changed since the first check is a retryable TemporaryUnavailable without a root write.
//   - A successor without an allocation is a PreconditionFailed conflict.
//   - A permanent UnsupportedOperation reports this attachment's incarnation as the old holder, a receipt equal to any
//     lease ID of the old reservation, or a successor that is not a publication DrainMember or has begun an attempt.
//   - A reused operation ID is a permanent IdempotencyMismatch, without a root write when the scan before the CAS
//     finds it.
//   - The CAS's own outcome is returned unchanged: PreconditionFailed when another enrollment or write replaced the
//     root, which leaves that enrollment in place, IndeterminateCommit when the reply is ambiguous, whether or not
//     the CAS applied, or ResourceExhausted when the root lacks encoding room for completion. None of them returns
//     an enrollment; after an ambiguous reply, a fresh call either enrolls anew or is refused because a clear is
//     enrolled, and the clear it may have enrolled is never sent.
//
// Recovery is unchanged: pool recovery confirms an enrolled clear only by reading exactly its removal at a registry
// version other than its If-Match, and refuses readiness with TemporaryUnavailable until then. An enrolled clear that
// is never sent therefore blocks pool recovery indefinitely and stays charged; nothing replays it.
//
// What the caller must establish: everything observePredecessor requires, including exclusive scope binding, and that
// the successor passed its own admission, holds a fresh publication lane and the paired lifetime-gate and
// current-pointer section on the exact anchors, and is still within its admitted deadline. Receipts show local
// acknowledgements only, and this function consults no clock, generation or incarnation authority. The old holder
// may still be live; only the root CAS decides between enrollments, never liveness.
func (c *dispatchClient) enrollHandoffClear(ctx context.Context, args handoffEnrollArgs) (handoffEnrollment, error) {
	var zero handoffEnrollment
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if err := args.validate(ctx); err != nil {
		return zero, err
	}
	if err := c.enter(ctx); err != nil {
		return zero, err
	}
	defer c.leave()
	p := c.pool
	if !p.bound {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("handoff enrollment requires a canonically bound pool"))
	}
	gate, lane, pointer, ok := c.handoffLeases()
	if !ok {
		return zero, unavailable(ctx, "handoff requires this attachment's gate, lane and pointer receipts")
	}
	obs, err := p.observePredecessor(ctx, args.Predecessor)
	if err != nil {
		return zero, err
	}
	root, tag, _, err := p.load(ctx)
	if err != nil {
		return zero, err
	}
	i, found := allocationIndex(root, args.Predecessor)
	if tag != obs.root || !found {
		return zero, unavailable(ctx, "provider root changed after handoff observation")
	}
	r := root.Allocations[i].FirstAttempt.GetReservation()
	if r == nil || r.Clear != nil {
		return zero, unavailable(ctx, "provider root changed after handoff observation")
	}
	_, installed, _ := ticketTarget(r)
	body, err := clearedRegistry(ctx, installed)
	if err != nil {
		return zero, err
	}
	if !bytes.Equal(body, obs.cleared) {
		return zero, unavailable(ctx, "provider root changed after handoff observation")
	}
	if err := c.checkHandoffHolder(ctx, r, gate, lane, pointer); err != nil {
		return zero, err
	}
	if err := p.checkHandoffSuccessor(ctx, root, args.Successor); err != nil {
		return zero, err
	}
	if err := p.slot(args.Predecessor).scanSendID(ctx, root, args.ID, clearSend); err != nil {
		return zero, err
	}
	slot, _, err := p.slot(args.Predecessor).load(ctx)
	if err != nil {
		return zero, err
	}
	h := sha256.Sum256(body)
	end := &dispatch.RegistryClear{
		OperationId: args.ID.String(), IfMatch: string(obs.registry), GateLeaseId: uuid.UUID(gate).String(),
		Size: int64(len(body)), Sha256: h[:], Observed: true,
	}
	if proto.Size(end) > clearLimit {
		return zero, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.New("clear evidence exceeds reserved provider encoding"))
	}
	end.Observed = false
	r.Clear = end
	if err := checkAllocation(ctx, root.Allocations[i], slot); err != nil {
		return zero, err
	}
	data, now, err := readSlotBlob(ctx, p.targets, newLayout(p.scope).location(lifetimesName))
	if err != nil {
		return zero, err
	}
	if now != obs.registry || !bytes.Equal(data, installed) {
		return zero, unavailable(ctx, "registry changed after handoff observation")
	}
	if g, l, ptr, ok := c.handoffLeases(); !ok || g != gate || l != lane || ptr != pointer {
		return zero, unavailable(ctx, "handoff receipts changed before enrollment")
	}
	if err := p.saveRoot(ctx, tag, root); err != nil {
		return zero, err
	}
	if err := p.slot(args.Predecessor).checkSendID(ctx, args.ID, clearSend); err != nil {
		return zero, err
	}
	return handoffEnrollment{
		predecessor: args.Predecessor, successor: args.Successor, id: args.ID, registry: obs.registry,
		gate: gate, lane: lane, pointer: pointer, body: body,
	}, nil
}

// checkHandoffHolder refuses, as permanently unsupported, an attachment of the incarnation that the latest installed
// ticket of r names, which must clear through its own route, and any receipt equal to that ticket's lane lease or to
// a gate lease its installation or renewals were enrolled under. Distinct IDs show only that no old lease ID is
// reused; they do not show that the old holder is gone or that its leases have lapsed.
func (c *dispatchClient) checkHandoffHolder(ctx context.Context, r *dispatch.RegistryReservation, receipts ...blob.LeaseID) error {
	_, installed, _ := ticketTarget(r)
	var rec storage.LifetimesRecord
	if err := decodeRecord(ctx, installed, &rec); err != nil {
		return codecError(ctx, errors.CatStorage, errors.TypeCorruptMetadata, err)
	}
	if rec.Reservation.GetHolderIncarnation() == c.incarnation {
		return unsupported(ctx, "the reservation's own holder cannot enroll a successor clear")
	}
	old := []string{rec.Reservation.GetLaneLeaseId(), r.GateLeaseId}
	for _, n := range r.Renewals {
		old = append(old, n.GateLeaseId)
	}
	for _, id := range receipts {
		for _, o := range old {
			if uuid.UUID(id).String() == o {
				return unsupported(ctx, "successor receipt reuses a lease ID of the old reservation")
			}
		}
	}
	return nil
}

// checkHandoffSuccessor requires tx to have an allocation in the validated root with no first attempt, and a verified
// cell whose identity is a publication DrainMember. The caller's root must already be quiescent, so the allocation is
// settled. It reads only tx's cell and authorizes nothing: an identity record is not an admission, a deadline check or
// evidence that its holder is live.
func (p scopeCells) checkHandoffSuccessor(ctx context.Context, root *dispatch.ScopeCells, tx model.TransactionID) error {
	i, ok := allocationIndex(root, tx)
	if !ok {
		return errors.E(ctx, errors.CatConflict, errors.TypePreconditionFailed, errors.New("handoff successor has no allocation"))
	}
	a := root.Allocations[i]
	if a.FirstAttempt != nil {
		return unsupported(ctx, "handoff successor has already begun an attempt")
	}
	slot, _, err := p.slot(tx).load(ctx)
	if err != nil {
		return err
	}
	if err := checkAllocation(ctx, a, slot); err != nil {
		return err
	}
	var id storage.IdentityRecord
	if err := decodeRecord(ctx, slot.Create.Body, &id); err != nil {
		return codecError(ctx, errors.CatStorage, errors.TypeCorruptMetadata, err)
	}
	if id.RequestKind != model.KindDrainMember || id.ExecutionMode != storage.ExecutionMode_EXECUTION_MODE_PUBLICATION {
		return unsupported(ctx, "handoff successor is not a publication DrainMember")
	}
	return nil
}
