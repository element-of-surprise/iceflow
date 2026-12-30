package catalog

import (
	"bytes"
	"crypto/sha256"
	"slices"
	"strings"
	"uuid"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// cursorIndex locates a permanent cursor ID in the ordered, validated enrollment inventory.
func cursorIndex(root *dispatch.ScopeCells, id string) (int, bool) {
	return slices.BinarySearchFunc(root.Cursors, id, func(r *dispatch.CursorLease, id string) int { return strings.Compare(r.RegistrationId, id) })
}

// checkCursorLease verifies an enrolled insertion, its predecessor, original condition, holder and manifest.
func (p scopeCells) checkCursorLease(ctx context.Context, root *dispatch.ScopeCells, r *dispatch.CursorLease) error {
	sum := sha256.Sum256(r.Body)
	if (r.RenewalGrant != 0 && r.RenewalGrant != cursorRenewalGrant) || !canonicalUUID(r.OperationId) || !canonicalUUID(r.Incarnation) || !canonicalUUID(r.GateLeaseId) ||
		!blob.ETag(r.IfMatch).Valid() || !bytes.Equal(sum[:], r.Sha256) || len(r.Body) <= len(r.PriorBody) {
		return corrupt(ctx, "invalid cursor insertion evidence")
	}
	g, err := cursorRegistration(ctx, r)
	if err != nil {
		return codecError(ctx, errors.CatStorage, errors.TypeCorruptMetadata, err)
	}
	if g.Id != r.RegistrationId {
		return corrupt(ctx, "cursor registration ID mismatch")
	}
	if err := p.checkCursorManifest(ctx, root, g); err != nil {
		return codecError(ctx, errors.CatStorage, errors.TypeCorruptMetadata, err)
	}
	if r.Release != nil {
		return checkCursorRelease(ctx, r, g)
	}
	return nil
}

// sawGate checks the local acquire receipt for the registry gate. Only the original lease on the conditional
// target request fences the mutation; a local receipt establishes neither liveness nor continued ownership.
// It reports false for a zero id, a receipt for another lease, and while any acquisition of the gate is in flight
// in this attachment, since an overlapping acquisition blinds or replaces the receipt. Callers refuse a false
// result as retryable and before any I/O: the lease may still be held, but this attachment cannot show it now.
func (c *dispatchClient) sawGate(id blob.LeaseID) bool {
	c.leasesMu.Lock()
	defer c.leasesMu.Unlock()
	return id != (blob.LeaseID{}) && c.leases[0].id == id && c.leases[0].inflight == 0
}

// insertCursor enrolls one exact reader insertion after observing its manifest and, for a first durable
// read, its intent. The acknowledged enrollment winner may send once under its original ETag and gate lease.
// A malformed request is a permanent UnsupportedOperation. A well-formed request whose gate lease this
// attachment's receipt cannot show, such as while another acquisition of the gate is in flight, is refused with a
// retryable TemporaryUnavailable before any read or write. An already recorded operation ID cannot consume
// the insertion; the post-enrollment check is still required for concurrent enrollments. A candidate cannot reuse
// another live row's registration ID or attempt, or the ID another enrolled intent selected before insertion.
func (c *dispatchClient) insertCursor(ctx context.Context, w ControlWrite) (blob.WriteResult, error) {
	var zero blob.WriteResult
	p := c.pool
	durable := !w.RegisterRead.IsZero()
	if w.ID == uuid.Nil() || (!durable && w.Work != (ControlWork{})) || w.Use != ControlNewGrowth || w.Begin != nil || w.Put.IfNoneMatch || !w.Put.IfMatch.Valid() ||
		w.Put.Location != newLayout(p.scope).location(lifetimesName) || w.Put.LeaseID == (blob.LeaseID{}) {
		return zero, unsupported(ctx, "cursor insertion requires the exact leased registry")
	}
	if !c.sawGate(w.Put.LeaseID) {
		return zero, unavailable(ctx, "cursor insertion gate is not held through this attachment")
	}
	body, err := controlBytes(ctx, w.Put)
	if err != nil {
		return zero, err
	}
	old, etag, err := readSlotBlob(ctx, p.targets, w.Put.Location)
	if err != nil {
		return zero, err
	}
	if etag != w.Put.IfMatch {
		return zero, errors.E(ctx, errors.CatConflict, errors.TypePreconditionFailed, errors.New("cursor registry predecessor changed"))
	}
	next, g, err := addedCursor(ctx, old, body, c.incarnation)
	if err != nil {
		return zero, err
	}
	if err := checkReleaseRevisions(ctx, next.Revision, next); err != nil {
		return zero, err
	}
	if (g.Attempt != nil) != durable || (durable && (g.Id != w.RegisterRead.String() || g.Attempt.TransactionId != string(w.Work.Transaction) || g.Attempt.AttemptId != 1)) {
		return zero, unsupported(ctx, "registered reader does not match its requested work")
	}
	d, err := digestOf(ctx, g.GetRootManifest().GetSha256())
	if err != nil {
		return zero, err
	}
	part := readManifest
	if durable {
		part = readIntent
	}
	if err := p.observeReadCreate(ctx, d[:], part); err != nil {
		return zero, err
	}
	root, tag, room, err := p.loadRoom(ctx)
	if err != nil {
		return zero, err
	}
	if err := p.checkCursorManifest(ctx, root, g); err != nil {
		return zero, err
	}
	if durable {
		if err := p.checkReadWork(ctx, root, w.Work.Transaction); err != nil {
			return zero, err
		}
	}
	for _, a := range root.Allocations {
		if ticket := a.FirstAttempt.GetReservation(); ticket != nil && !ticket.Clear.GetObserved() {
			return zero, unavailable(ctx, "cursor insertion would invalidate ticket completion evidence")
		}
	}
	i, ok := cursorIndex(root, g.Id)
	if ok {
		return zero, errors.E(ctx, errors.CatConflict, errors.TypePreconditionFailed, errors.New("cursor ID already enrolled"))
	}
	if err := checkRegistrationNames(ctx, root, next, g); err != nil {
		return zero, err
	}
	n, cost := int64(len(body)), int64(len(body)-len(old))
	if cost <= 0 {
		return zero, unsupported(ctx, "cursor insertion did not grow registry")
	}
	if poolEntries(root) >= maxCellAllocations || room.operations == 0 || max(n, cursorReleaseLimit) > room.bytes ||
		n > cursorReleaseLimit-clearLimit || cost+cursorRenewalGrant > room.free {
		return zero, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.New("cursor insertion exceeds pool envelopes"))
	}
	if err := (identitySlot{pool: &p}).scanSendID(ctx, root, w.ID, unusedCursorSend); err != nil {
		return zero, err
	}
	if err := p.checkGrowth(ctx, tag, cost+cursorRenewalGrant); err != nil {
		return zero, err
	}
	r := &dispatch.CursorLease{RegistrationId: g.Id, Incarnation: c.incarnation, OperationId: w.ID.String(), IfMatch: string(etag), GateLeaseId: uuid.UUID(w.Put.LeaseID).String(),
		PriorBody: old, Body: body, Sha256: w.Put.SHA256[:], RenewalGrant: cursorRenewalGrant}
	root.Cursors = slices.Insert(root.Cursors, i, r)
	if err := p.saveRoot(ctx, tag, root); err != nil {
		return zero, err
	}
	if err := (identitySlot{pool: &p}).checkSendID(ctx, w.ID, cursorSend); err != nil {
		return zero, err
	}
	return p.targets.Put(ctx, blob.PutArgs{Location: w.Put.Location, IfMatch: etag, LeaseID: w.Put.LeaseID, Size: n, SHA256: w.Put.SHA256, Body: &bodyReader{data: body}})
}

// cursorTarget returns the last enrolled replacement's condition, recoverable bytes and observation field.
func cursorTarget(r *dispatch.CursorLease) (string, []byte, *bool) {
	if end := r.Release; end != nil {
		return end.IfMatch, end.Body, &end.Observed
	}
	if n := len(r.Renewals); n != 0 {
		v := r.Renewals[n-1]
		return v.IfMatch, v.Body, &v.Observed
	}
	return r.IfMatch, r.Body, &r.Observed
}

// confirmCursor marks a pending cursor transition observed only at its exact registry bytes and a version
// not replaced by this cursor's insertion, renewals or release. A historical observation is left alone.
func confirmCursor(ctx context.Context, r *dispatch.CursorLease, tag blob.ETag, data []byte) error {
	match, want, observed := cursorTarget(r)
	if *observed {
		return nil
	}
	if string(tag) == match || string(tag) == r.IfMatch || !bytes.Equal(data, want) {
		return unavailable(ctx, "cannot confirm cursor registry replacement")
	}
	for _, n := range r.Renewals {
		if string(tag) == n.IfMatch {
			return unavailable(ctx, "cannot confirm cursor at a replaced registry version")
		}
	}
	*observed = true
	return nil
}

// observeCursor confirms exact registry bytes at a version not replaced by this cursor. An altered or missing registry cannot
// establish the replacement, authorize replay or free its charge.
func (p scopeCells) observeCursor(ctx context.Context, id string) error {
	root, tag, _, err := p.load(ctx)
	if err != nil {
		return err
	}
	i, ok := cursorIndex(root, id)
	if !ok {
		return corrupt(ctx, "cursor enrollment not found")
	}
	r := root.Cursors[i]
	_, _, observed := cursorTarget(r)
	if *observed {
		return nil
	}
	data, actual, err := readSlotBlob(ctx, p.targets, newLayout(p.scope).location(lifetimesName))
	if err != nil {
		return err
	}
	if err := confirmCursor(ctx, r, actual, data); err != nil {
		return err
	}
	return p.saveRoot(ctx, tag, root)
}
