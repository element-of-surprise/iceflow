package catalog

import (
	"bytes"
	"crypto/sha256"
	"math"
	"uuid"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// reservationWrite is a checked proposal to install a first reservation on an unreserved lifetime registry.
// It owns its proposed bytes; neither its predecessor read nor the local lease receipts authorize a send.
type reservationWrite struct {
	id         uuid.UUID
	tx         model.TransactionID
	gate, lane blob.LeaseID
	record     *dispatch.RegistryReservation
}

// inspectReservation checks a trusted catalog caller's first reservation, including the exact registry
// predecessor and current admitting status. It performs no mutation. Its caller owns attachment admission.
// A request that does not bind this attachment, its first attempt and two distinct gate and lane leases is a
// permanent refusal. A well-formed request whose leases this attachment's receipts cannot both show, such as while
// another acquisition of either is in flight, is refused with a retryable TemporaryUnavailable before any read.
// An installation must leave a revision for the ticket's clear, each open registration and each pending sweep;
// otherwise it is a permanent UnsupportedOperation. See [checkReleaseRevisions].
func (c *dispatchClient) inspectReservation(ctx context.Context, w ControlWrite) (reservationWrite, error) {
	var zero reservationWrite
	tx := w.Work.Transaction
	l := newLayout(c.pool.scope)
	if len(tx) != 64 || w.Work.Attempt != 1 || w.Use != ControlNewGrowth || w.Begin != nil || w.Put.Location != l.location(lifetimesName) {
		return zero, unsupported(ctx, "only a first attempt's registry reservation can be inspected")
	}
	if _, err := digestOf(ctx, string(tx)); err != nil {
		return zero, errors.ErrInvalidArgument(ctx, err)
	}
	if w.ID == uuid.Nil() || !w.Put.IfMatch.Valid() || w.Put.IfNoneMatch || w.Put.LeaseID == (blob.LeaseID{}) {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("reservation requires an original registry ETag and gate lease"))
	}
	body, err := controlBytes(ctx, w.Put)
	if err != nil {
		return zero, err
	}
	var next storage.LifetimesRecord
	if err := decodeRecord(ctx, body, &next); err != nil {
		return zero, codecError(ctx, errors.CatRequest, errors.TypeInvalidArgument, err)
	}
	res := next.Reservation
	lane, ok := parseID[blob.LeaseID](res.GetLaneLeaseId())
	if !ok || lane == w.Put.LeaseID || res.GetHolderIncarnation() != c.incarnation || res.GetTransactionId() != string(tx) || res.GetAttemptId() != 1 ||
		!canonicalUUID(res.GetTicketId()) {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("reservation does not bind this attachment, attempt and distinct gate and lane leases"))
	}
	if !c.sawReservationLeases(w.Put.LeaseID, lane) {
		return zero, unavailable(ctx, "reservation leases are not held through this attachment")
	}
	root, _, _, err := c.pool.load(ctx)
	if err != nil {
		return zero, err
	}
	i, ok := allocationIndex(root, tx)
	if !ok || root.Allocations[i].FirstAttempt == nil || root.Allocations[i].FirstAttempt.Terminal != nil || root.Allocations[i].FirstAttempt.Reservation != nil {
		return zero, unavailable(ctx, "reservation needs unused nonterminal attempt")
	}
	a := root.Allocations[i]
	slot, _, err := c.pool.slot(tx).load(ctx)
	if err != nil {
		return zero, err
	}
	if err := checkAllocation(ctx, a, slot); err != nil {
		return zero, err
	}
	op := w.ID.String()
	if op == slot.Create.OperationId || op == slot.Status.OperationId || op == a.FirstAttempt.OperationId {
		return zero, duplicateSendID(ctx)
	}
	var identity storage.IdentityRecord
	if err := decodeRecord(ctx, slot.Create.Body, &identity); err != nil {
		return zero, codecError(ctx, errors.CatStorage, errors.TypeCorruptMetadata, err)
	}
	if identity.ExecutionMode != storage.ExecutionMode_EXECUTION_MODE_PUBLICATION || res.GetHardDeadline().AsTime().After(identity.GetAdmittedDeadline().AsTime()) ||
		res.GetExpiresAt().AsTime().After(res.GetHardDeadline().AsTime()) {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("reservation exceeds admitted publication identity"))
	}
	st, tag, err := readSlotBlob(ctx, c.pool.targets, l.location(statusName(tx)))
	if err != nil {
		return zero, err
	}
	if string(tag) == a.FirstAttempt.IfMatch || !bytes.Equal(st, a.FirstAttempt.Body) {
		return zero, unavailable(ctx, "reservation did not observe the admitting status")
	}
	old, tag, err := readSlotBlob(ctx, c.pool.targets, w.Put.Location)
	if err != nil {
		return zero, err
	}
	if tag != w.Put.IfMatch {
		return zero, errors.E(ctx, errors.CatConflict, errors.TypePreconditionFailed, errors.New("registry predecessor changed"))
	}
	if err := checkRegistryInsert(ctx, old, body, res); err != nil {
		return zero, err
	}
	if err := checkReleaseRevisions(ctx, next.Revision, &next); err != nil {
		return zero, err
	}
	rec := &dispatch.RegistryReservation{OperationId: w.ID.String(), IfMatch: string(tag), GateLeaseId: uuid.UUID(w.Put.LeaseID).String(), PriorBody: old, Body: body, Sha256: w.Put.SHA256[:]}
	return reservationWrite{id: w.ID, tx: tx, gate: w.Put.LeaseID, lane: lane, record: rec}, nil
}

// checkRegistryInsert permits only revision advancement and insertion of the supplied reservation. Even a
// valid normalized registry with closed registrations pruned is refused by this narrow path.
func checkRegistryInsert(ctx context.Context, old, body []byte, res *storage.Reservation) error {
	var prior storage.LifetimesRecord
	if err := decodeRecord(ctx, old, &prior); err != nil {
		return codecError(ctx, errors.CatStorage, errors.TypeCorruptMetadata, err)
	}
	if prior.Reservation != nil || prior.Revision == math.MaxUint64 {
		return unsupported(ctx, "cannot install over a reservation or exhausted registry revision")
	}
	prior.Revision++
	prior.Reservation = res
	want, err := encode(ctx, &prior)
	if err != nil {
		return err
	}
	if !bytes.Equal(body, want) {
		return errors.ErrInvalidArgument(ctx, errors.New("reservation alters other registry state"))
	}
	return nil
}

// installReservation takes a separate new-growth grant for the registry delta and a pending envelope for the
// full replacement. An existing physical operation ID is refused before spending that grant. Only the acknowledged
// root CAS winner uses its own target client and original gate lease after checking again for concurrent duplicates.
// It rechecks both lease receipts immediately before the enrolling root CAS and refuses a missing receipt there with
// a retryable TemporaryUnavailable, leaving the attempt unreserved. Once enrolled, the reservation is sent without a
// further receipt check: a receipt is not a fence, and only the original gate lease on the conditional Put fences it.
func (c *dispatchClient) installReservation(ctx context.Context, w ControlWrite) (blob.WriteResult, error) {
	var zero blob.WriteResult
	a, err := c.inspectReservation(ctx, w)
	if err != nil {
		return zero, err
	}
	p := c.pool
	if err := p.reconcileFirst(ctx, a.tx); err != nil {
		return zero, err
	}
	root, tag, room, err := p.loadRoom(ctx)
	if err != nil {
		return zero, err
	}
	i, ok := allocationIndex(root, a.tx)
	if !ok {
		return zero, corrupt(ctx, "initialized allocation disappeared")
	}
	f := root.Allocations[i].FirstAttempt
	if f == nil || !f.Observed || f.Terminal != nil || f.Reservation != nil {
		return zero, unavailable(ctx, "first attempt changed during reservation admission")
	}
	r := a.record
	cost := int64(len(r.Body) - len(r.PriorBody))
	n := int64(len(r.Body))
	for _, cursor := range root.Cursors {
		if !cursor.Release.GetObserved() {
			return zero, unavailable(ctx, "ticket requires a registry that no outstanding cursor can replace")
		}
	}
	if cost <= 0 {
		return zero, corrupt(ctx, "registry insertion did not grow")
	}
	if cost > room.free || room.operations == 0 || n > room.bytes {
		return zero, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.New("registry reservation exceeds funding"))
	}
	if err := p.checkGrowth(ctx, tag, cost); err != nil {
		return zero, err
	}
	if err := p.slot(a.tx).scanSendID(ctx, root, a.id, unusedSend); err != nil {
		return zero, err
	}
	if !c.sawReservationLeases(a.gate, a.lane) {
		return zero, unavailable(ctx, "reservation leases are not held through this attachment")
	}
	f.Reservation = r
	if err := p.saveRoot(ctx, tag, root); err != nil {
		return zero, err
	}
	if err := p.slot(a.tx).checkSendID(ctx, a.id, registrySend); err != nil {
		return zero, err
	}
	return p.targets.Put(ctx, blob.PutArgs{Location: w.Put.Location, IfMatch: blob.ETag(r.IfMatch), LeaseID: a.gate, Body: &bodyReader{data: r.Body}, Size: n, SHA256: w.Put.SHA256})
}

// validReservation checks the durable registry request's structural conditions before charging its growth.
func validReservation(f *dispatch.FirstAttemptBegin) bool {
	r := f.Reservation
	h := sha256.Sum256(r.Body)
	_, _, observed := ticketTarget(r)
	return f.Observed && (f.Terminal == nil || (*observed && r.OperationId != f.Terminal.OperationId)) && canonicalUUID(r.OperationId) && r.OperationId != f.OperationId && blob.ETag(r.IfMatch).Valid() &&
		canonicalUUID(r.GateLeaseId) && len(r.PriorBody) > 0 && len(r.Body) > len(r.PriorBody) && bytes.Equal(h[:], r.Sha256)
}

// checkStoredRegistry rechecks the exact replacement and publication identity on recovery; it never reuses
// either persisted lease as a capability. Every registry gate receipt must be distinct from the installed lane
// lease, including those of already observed maintenance. Provenance of the trusted attachment remains a prerequisite.
func checkStoredRegistry(ctx context.Context, tx string, slot *dispatch.IdentitySlot, r *dispatch.RegistryReservation) error {
	var next storage.LifetimesRecord
	var identity storage.IdentityRecord
	if err := decodeRecord(ctx, r.Body, &next); err != nil {
		return codecError(ctx, errors.CatStorage, errors.TypeCorruptMetadata, err)
	}
	if err := decodeRecord(ctx, slot.Create.Body, &identity); err != nil {
		return codecError(ctx, errors.CatStorage, errors.TypeCorruptMetadata, err)
	}
	s := next.Reservation
	if s == nil || s.TransactionId != tx || s.AttemptId != 1 || !canonicalUUID(s.TicketId) || !canonicalUUID(s.HolderIncarnation) ||
		!canonicalUUID(s.LaneLeaseId) || s.LaneLeaseId == r.GateLeaseId || identity.ExecutionMode != storage.ExecutionMode_EXECUTION_MODE_PUBLICATION ||
		s.GetHardDeadline().AsTime().After(identity.GetAdmittedDeadline().AsTime()) || s.GetExpiresAt().AsTime().After(s.GetHardDeadline().AsTime()) ||
		r.OperationId == slot.Create.OperationId || r.OperationId == slot.Status.OperationId {
		return corrupt(ctx, "registry enrollment does not match publication identity")
	}
	if err := checkRegistryInsert(ctx, r.PriorBody, r.Body, s); err != nil {
		return codecError(ctx, errors.CatStorage, errors.TypeCorruptMetadata, err)
	}
	if r.Clear.GetGateLeaseId() == s.LaneLeaseId {
		return corrupt(ctx, "registry clear names the publication lane as its gate")
	}
	for _, n := range r.Renewals {
		if n.GateLeaseId == s.LaneLeaseId {
			return corrupt(ctx, "registry renewal names the publication lane as its gate")
		}
	}
	return checkTicketHistory(ctx, r, slot)
}
