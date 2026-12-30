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

// maxTicketRenewals bounds the number of permanent registry renewal receipts for one publication ticket.
const maxTicketRenewals = 16

// ticketTarget returns the latest enrolled installation or renewal. Clearance is a separate terminal effect.
func ticketTarget(r *dispatch.RegistryReservation) (string, []byte, *bool) {
	if n := len(r.Renewals); n > 0 {
		v := r.Renewals[n-1]
		return v.IfMatch, v.Body, &v.Observed
	}
	return r.IfMatch, r.Body, &r.Observed
}

// checkTicketRenewal verifies a size-preserving transition without changing the caller's bytes. Only the
// revision and the installed ticket's expiry can advance; the original hard deadline cannot move.
func checkTicketRenewal(ctx context.Context, prior []byte, n *dispatch.TicketRenewal) error {
	h := sha256.Sum256(n.Body)
	if !canonicalUUID(n.OperationId) || !canonicalUUID(n.GateLeaseId) || !blob.ETag(n.IfMatch).Valid() || !bytes.Equal(h[:], n.Sha256) {
		return corrupt(ctx, "invalid ticket renewal evidence")
	}
	var old, next storage.LifetimesRecord
	if err := decodeRecord(ctx, prior, &old); err != nil {
		return err
	}
	if err := decodeRecord(ctx, n.Body, &next); err != nil {
		return err
	}
	if old.Reservation == nil || next.Reservation == nil || old.Revision == math.MaxUint64 || len(n.Body) != len(prior) {
		return unsupported(ctx, "ticket renewal requires a size-preserving reservation replacement")
	}
	expires := next.Reservation.ExpiresAt
	if expires.AsTime().Before(old.Reservation.ExpiresAt.AsTime()) || expires.AsTime().After(old.Reservation.HardDeadline.AsTime()) {
		return unsupported(ctx, "ticket renewal expiry outside enrolled interval")
	}
	old.Reservation.ExpiresAt = expires
	old.Revision++
	want, err := encode(ctx, &old)
	if err != nil {
		return err
	}
	if !bytes.Equal(want, n.Body) {
		return unsupported(ctx, "ticket renewal changes other registry state")
	}
	return nil
}

// ticketReplacedVersion reports whether this ticket's installation or a renewal was conditioned on tag.
// Such a version of the same registry cannot also be the later clear's result under strong, non-reused ETags.
func ticketReplacedVersion(r *dispatch.RegistryReservation, tag blob.ETag) bool {
	if r.IfMatch == string(tag) {
		return true
	}
	for _, n := range r.Renewals {
		if n.IfMatch == string(tag) {
			return true
		}
	}
	return false
}

// checkRenewalLineage rejects a renewal that repeats an earlier registry condition or any installation, renewal,
// first allocation or terminal operation ID of this attempt. Only the registry's own conditions share a version
// namespace. The pool wire reader bounds the history to maxTicketRenewals before this check. It performs no I/O.
func checkRenewalLineage(ctx context.Context, f *dispatch.FirstAttemptBegin) error {
	r := f.Reservation
	if len(r.Renewals) == 0 {
		return nil
	}
	ops := map[string]bool{r.OperationId: true, f.OperationId: true}
	if f.Terminal != nil {
		ops[f.Terminal.OperationId] = true
	}
	versions := map[string]bool{r.IfMatch: true}
	for _, n := range r.Renewals {
		if ops[n.OperationId] || versions[n.IfMatch] {
			return corrupt(ctx, "contradictory ticket renewal operation or registry predecessor")
		}
		ops[n.OperationId], versions[n.IfMatch] = true, true
	}
	return nil
}

// checkTicketHistory checks the chain used to reconstruct the held registry and final clearance, including
// renewal operation IDs against the two creates in the separately loaded initialization cell.
func checkTicketHistory(ctx context.Context, r *dispatch.RegistryReservation, slot *dispatch.IdentitySlot) error {
	match, body, observed := r.IfMatch, r.Body, r.Observed
	for _, n := range r.Renewals {
		if n.OperationId == slot.Create.OperationId || n.OperationId == slot.Status.OperationId {
			return corrupt(ctx, "ticket renewal repeats an initialization operation")
		}
		if !observed || match == n.IfMatch {
			return corrupt(ctx, "ticket renewal lacks a confirmed predecessor")
		}
		if err := checkTicketRenewal(ctx, body, n); err != nil {
			return codecError(ctx, errors.CatStorage, errors.TypeCorruptMetadata, err)
		}
		match, body, observed = n.IfMatch, n.Body, n.Observed
	}
	return nil
}

// renewTicket enrolls one exact registry replacement before its sole send. The catalog must already
// have renewed its lane lease and verified its clocks; target registry I/O uses the original gate lease.
// An already-enrolled operation ID is refused before consuming a renewal. The post-CAS scan still checks
// for a concurrent duplicate enrolled by a different cell.
// It refuses a renewal that would spend a revision needed by a pending sweep, ticket clear or registration release
// with permanent UnsupportedOperation before enrollment; see [checkReleaseRevisions].
func (c *dispatchClient) renewTicket(ctx context.Context, w ControlWrite, tx model.TransactionID, prior, body []byte) (blob.WriteResult, error) {
	var zero blob.WriteResult
	p := c.pool
	root, tag, _, err := p.load(ctx)
	if err != nil {
		return zero, err
	}
	i, ok := allocationIndex(root, tx)
	if !ok {
		return zero, unsupported(ctx, "ticket has no enrolled transaction")
	}
	f := root.Allocations[i].FirstAttempt
	r := f.GetReservation()
	if r == nil || f.Terminal != nil || r.Clear != nil {
		return zero, unavailable(ctx, "ticket does not belong to a nonterminal reserved attempt")
	}
	if len(r.Renewals) >= maxTicketRenewals {
		return zero, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.New("ticket renewal history is full"))
	}
	slot, _, err := p.slot(tx).load(ctx)
	if err != nil {
		return zero, err
	}
	if err := checkAllocation(ctx, root.Allocations[i], slot); err != nil {
		return zero, err
	}
	actual, gate, err := c.heldRegistry(ctx, r)
	if err != nil {
		return zero, err
	}
	match, installed, observed := ticketTarget(r)
	if actual != w.Put.IfMatch || gate != w.Put.LeaseID || match == string(actual) || !bytes.Equal(prior, installed) {
		return zero, unavailable(ctx, "ticket renewal predecessor or gate changed")
	}
	id := w.ID.String()
	if err := p.slot(tx).scanSendID(ctx, root, w.ID, unusedSend); err != nil {
		return zero, err
	}
	n := &dispatch.TicketRenewal{OperationId: id, IfMatch: string(actual), GateLeaseId: uuid.UUID(gate).String(), Body: body, Sha256: w.Put.SHA256[:]}
	if err := checkTicketRenewal(ctx, installed, n); err != nil {
		return zero, err
	}
	var next storage.LifetimesRecord
	if err := decodeRecord(ctx, body, &next); err != nil {
		return zero, codecError(ctx, errors.CatRequest, errors.TypeInvalidArgument, err)
	}
	if err := checkReleaseRevisions(ctx, next.Revision, &next); err != nil {
		return zero, err
	}
	*observed = true
	r.Renewals = append(r.Renewals, n)
	if err := p.saveRoot(ctx, tag, root); err != nil {
		return zero, err
	}
	if err := p.slot(tx).checkSendID(ctx, w.ID, ticketRenewSend); err != nil {
		return zero, err
	}
	return p.targets.Put(ctx, blob.PutArgs{Location: w.Put.Location, IfMatch: actual, LeaseID: gate, Size: int64(len(body)), SHA256: w.Put.SHA256, Body: &bodyReader{data: body}})
}
