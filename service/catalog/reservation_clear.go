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
	"github.com/gostdlib/base/values/sizes"
	"google.golang.org/protobuf/proto"
)

// clearLimit bounds the original clear condition and compact evidence independently of the registry body.
const clearLimit = sizes.KiB

// clearedRegistry derives the only supported removal from the verified, originally installed registry.
// No registration, deletion fence, sweep reference or other anchor field may be changed alongside it.
func clearedRegistry(ctx context.Context, installed []byte) ([]byte, error) {
	var rec storage.LifetimesRecord
	if err := decodeRecord(ctx, installed, &rec); err != nil {
		return nil, codecError(ctx, errors.CatStorage, errors.TypeCorruptMetadata, err)
	}
	if rec.Reservation == nil || rec.Revision == math.MaxUint64 {
		return nil, unsupported(ctx, "cannot clear missing reservation or exhausted registry revision")
	}
	rec.Reservation = nil
	rec.Revision++
	return encode(ctx, &rec)
}

// heldRegistry checks the exact installed registry at a version not replaced by this ticket, and this
// attachment's local lane and gate receipts.
// These inputs constrain a trusted caller; they do not prove either lease remains live at the target.
func (c *dispatchClient) heldRegistry(ctx context.Context, r *dispatch.RegistryReservation) (blob.ETag, blob.LeaseID, error) {
	data, tag, err := readSlotBlob(ctx, c.pool.targets, newLayout(c.pool.scope).location(lifetimesName))
	if err != nil {
		return "", blob.LeaseID{}, err
	}
	_, installed, _ := ticketTarget(r)
	if ticketReplacedVersion(r, tag) || !bytes.Equal(data, installed) {
		return "", blob.LeaseID{}, unavailable(ctx, "installed reservation is not the current registry")
	}
	var rec storage.LifetimesRecord
	if err := decodeRecord(ctx, data, &rec); err != nil {
		return "", blob.LeaseID{}, codecError(ctx, errors.CatStorage, errors.TypeCorruptMetadata, err)
	}
	s := rec.Reservation
	lane, ok := parseID[blob.LeaseID](s.GetLaneLeaseId())
	c.leasesMu.Lock()
	gate := c.leases[0].id
	c.leasesMu.Unlock()
	if !ok || s.GetHolderIncarnation() != c.incarnation || !c.sawReservationLeases(gate, lane) {
		return "", blob.LeaseID{}, unavailable(ctx, "reservation not held through this attachment")
	}
	return tag, gate, nil
}

// maintainRegistry routes only backed cursor or ticket transitions under the original gate and registry ETag.
// Clearing a ticket additionally requires terminal admission-failure readback. No refund follows a send alone.
// An already-enrolled duplicate ID is refused before spending the one clear slot. The post-enrollment check
// still fences a concurrent duplicate from sending twice; it does not undo an enrollment.
// A clearance whose gate and lane this attachment's receipts cannot both show is refused with a retryable
// TemporaryUnavailable after its registry read and before any reconciliation or write.
func (c *dispatchClient) maintainRegistry(ctx context.Context, w ControlWrite) (blob.WriteResult, error) {
	var zero blob.WriteResult
	if w.Work != (ControlWork{}) || w.Use != ControlRequired || w.Begin != nil || w.Put.Location != newLayout(c.pool.scope).location(lifetimesName) || w.ID == uuid.Nil() ||
		!w.Put.IfMatch.Valid() || w.Put.IfNoneMatch || w.Put.LeaseID == (blob.LeaseID{}) {
		return zero, unsupported(ctx, "only exact backed registry clearance is supported")
	}
	body, err := controlBytes(ctx, w.Put)
	if err != nil {
		return zero, err
	}
	current, tag, err := readSlotBlob(ctx, c.pool.targets, w.Put.Location)
	if err != nil {
		return zero, err
	}
	if tag != w.Put.IfMatch {
		return zero, unavailable(ctx, "registry version changed before clearance")
	}
	var rec storage.LifetimesRecord
	if err := decodeRecord(ctx, current, &rec); err != nil {
		return zero, codecError(ctx, errors.CatStorage, errors.TypeCorruptMetadata, err)
	}
	var next storage.LifetimesRecord
	if err := decodeRecord(ctx, body, &next); err != nil {
		return zero, codecError(ctx, errors.CatRequest, errors.TypeInvalidArgument, err)
	}
	if !w.RenewReader.IsZero() {
		return c.renewCursor(ctx, w, &rec, current, body)
	}
	if len(rec.Registrations) == len(next.Registrations)+1 {
		i := 0
		for i < len(next.Registrations) && proto.Equal(next.Registrations[i], rec.Registrations[i]) {
			i++
		}
		return c.releaseCursor(ctx, w, rec.Registrations[i], current, body)
	}
	s := rec.Reservation
	if s == nil || s.AttemptId != 1 {
		return zero, unsupported(ctx, "only an installed first reservation may be cleared")
	}
	tx := model.TransactionID(s.TransactionId)
	if next.Reservation != nil {
		return c.renewTicket(ctx, w, tx, current, body)
	}
	want, err := clearedRegistry(ctx, current)
	if err != nil {
		return zero, err
	}
	if !bytes.Equal(want, body) {
		return zero, unsupported(ctx, "registry update is not an exact reservation removal")
	}
	if lane, ok := parseID[blob.LeaseID](s.GetLaneLeaseId()); !ok || s.GetHolderIncarnation() != c.incarnation || !c.sawReservationLeases(w.Put.LeaseID, lane) {
		return zero, unavailable(ctx, "reservation not held through this attachment")
	}
	p := c.pool
	if err := p.reconcileFirst(ctx, tx); err != nil {
		return zero, err
	}
	root, version, _, err := p.load(ctx)
	if err != nil {
		return zero, err
	}
	if err := confirmRegistry(ctx, root, tag, current); err != nil {
		return zero, err
	}
	i, ok := allocationIndex(root, tx)
	if !ok {
		return zero, unavailable(ctx, "reservation has no allocated work")
	}
	f := root.Allocations[i].FirstAttempt
	r := f.GetReservation()
	if !f.GetTerminal().GetObserved() || !r.GetObserved() || r.Clear != nil {
		return zero, unavailable(ctx, "clear requires verified terminal work and an uncleared reservation")
	}
	if err := p.slot(tx).scanSendID(ctx, root, w.ID, unusedSend); err != nil {
		return zero, err
	}
	actual, gate, err := c.heldRegistry(ctx, r)
	if err != nil {
		return zero, err
	}
	if actual != tag || gate != w.Put.LeaseID {
		return zero, unavailable(ctx, "clear condition changed before enrollment")
	}
	end := &dispatch.RegistryClear{OperationId: w.ID.String(), IfMatch: string(tag), GateLeaseId: uuid.UUID(gate).String(), Size: int64(len(body)), Sha256: w.Put.SHA256[:], Observed: true}
	if proto.Size(end) > clearLimit {
		return zero, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.New("clear evidence exceeds reserved provider encoding"))
	}
	end.Observed = false
	r.Clear = end
	if err := p.saveRoot(ctx, version, root); err != nil {
		return zero, err
	}
	if err := p.slot(tx).checkSendID(ctx, w.ID, clearSend); err != nil {
		return zero, err
	}
	return p.targets.Put(ctx, blob.PutArgs{Location: w.Put.Location, IfMatch: tag, LeaseID: gate, Body: &bodyReader{data: body}, Size: end.Size, SHA256: w.Put.SHA256})
}

// checkClearHistory refuses a clear conditioned on a registry version its own ticket replaced or reusing an
// installation or renewal operation ID. The pool loader checks pending and observed clears before accounting.
// It neither establishes pool-wide uniqueness nor compares ETags from different objects.
func checkClearHistory(ctx context.Context, r *dispatch.RegistryReservation) error {
	end := r.Clear
	if end.IfMatch == r.IfMatch || end.OperationId == r.OperationId {
		return corrupt(ctx, "clear repeats the installation's predecessor or operation ID")
	}
	for _, n := range r.Renewals {
		if end.IfMatch == n.IfMatch || end.OperationId == n.OperationId {
			return corrupt(ctx, "clear repeats a ticket renewal's predecessor or operation ID")
		}
	}
	return nil
}

// checkClear binds reconstructed removal bytes and the original clear condition to the installed record.
// Even unobserved evidence must fit its envelope once confirmed, as required at enrollment.
func checkClear(ctx context.Context, f *dispatch.FirstAttemptBegin, slot *dispatch.IdentitySlot) error {
	r, end := f.Reservation, f.Reservation.Clear
	match, installed, observed := ticketTarget(r)
	body, err := clearedRegistry(ctx, installed)
	if err != nil {
		return err
	}
	h := sha256.Sum256(body)
	size := confirmedSize(end, &dispatch.RegistryClear{Observed: true})
	if !f.Terminal.GetObserved() || !r.Observed || !canonicalUUID(end.OperationId) || !canonicalUUID(end.GateLeaseId) ||
		!blob.ETag(end.IfMatch).Valid() || !*observed || end.IfMatch == match || end.OperationId == slot.Create.OperationId || end.OperationId == slot.Status.OperationId ||
		end.OperationId == f.OperationId || end.OperationId == f.Terminal.OperationId || end.OperationId == r.OperationId ||
		end.Size != int64(len(body)) || !bytes.Equal(end.Sha256, h[:]) || size > clearLimit {
		return corrupt(ctx, "invalid registry clearance evidence")
	}
	return nil
}
