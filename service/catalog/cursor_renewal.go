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

// maxCursorRenewals bounds the permanent operation history scanned for a single registration.
const maxCursorRenewals = 16

// cursorRenewalGrant is the retained-byte allowance for changes in timestamp, revision and nested
// length-prefix widths over this cursor's bounded history; it is not space for another registration.
const cursorRenewalGrant = 64

// renewalDelta returns the signed change in registry size. Earlier records omit PriorSize for equal lengths.
func renewalDelta(n *dispatch.CursorRenewal) int64 {
	if n.PriorSize == 0 {
		return 0
	}
	return int64(len(n.Body)) - n.PriorSize
}

// cursorRegistration validates the insertion and renewal chain and returns its latest reader.
// All but the last transition must already have been observed before a successor can be enrolled.
func cursorRegistration(ctx context.Context, r *dispatch.CursorLease) (*storage.Registration, error) {
	_, g, err := addedCursor(ctx, r.PriorBody, r.Body, r.Incarnation)
	if err != nil {
		return nil, err
	}
	observed, match := r.Observed, r.IfMatch
	var growth int64
	for _, renew := range r.Renewals {
		if !observed || renew.IfMatch == match {
			return nil, corrupt(ctx, "cursor renewal lacks an observed predecessor at a distinct ETag")
		}
		g, err = renewedCursor(ctx, g, renew)
		if err != nil {
			return nil, err
		}
		growth += renewalDelta(renew)
		if growth > r.RenewalGrant || (r.RenewalGrant == 0 && renewalDelta(renew) != 0) {
			return nil, corrupt(ctx, "cursor renewal growth exceeds its original funding")
		}
		match, observed = renew.IfMatch, renew.Observed
	}
	if end := r.Release; end != nil && (!observed || end.IfMatch == match) {
		return nil, corrupt(ctx, "cursor release lacks an observed predecessor at a distinct ETag")
	}
	return g, nil
}

// renewedCursor restores the previous reader and revision into the proposed successor. The encoded
// predecessor size and digest exclude unrelated edits. The caller enforces cumulative growth funding.
func renewedCursor(ctx context.Context, old *storage.Registration, renew *dispatch.CursorRenewal) (*storage.Registration, error) {
	h := sha256.Sum256(renew.Body)
	if !canonicalUUID(renew.OperationId) || !canonicalUUID(renew.GateLeaseId) || !blob.ETag(renew.IfMatch).Valid() ||
		!bytes.Equal(h[:], renew.Sha256) || len(renew.Body) > cursorReleaseLimit-clearLimit || renew.PriorSize < 0 || renew.PriorSize > slotLimit {
		return nil, corrupt(ctx, "invalid cursor renewal evidence")
	}
	var next storage.LifetimesRecord
	if err := decodeRecord(ctx, renew.Body, &next); err != nil {
		return nil, err
	}
	if next.Revision == 0 || next.Reservation != nil {
		return nil, unsupported(ctx, "renewal requires an unreserved registry and a successor revision")
	}
	for i, g := range next.Registrations {
		if g.Id != old.Id || g.Incarnation != old.Incarnation {
			continue
		}
		want := proto.CloneOf(old)
		want.ExpiresAt = g.ExpiresAt
		if !proto.Equal(want, g) || g.ExpiresAt.AsTime().Before(old.ExpiresAt.AsTime()) || g.ExpiresAt.AsTime().After(old.AbsoluteDeadline.AsTime()) {
			return nil, unsupported(ctx, "renewal changes more than the cursor expiry or exceeds its deadline")
		}
		next.Registrations[i], next.Revision = old, next.Revision-1
		data, err := encode(ctx, &next)
		if err != nil {
			return nil, err
		}
		h := sha256.Sum256(data)
		if int64(len(data)) != int64(len(renew.Body))-renewalDelta(renew) || !bytes.Equal(h[:], renew.PriorSha256) {
			return nil, unsupported(ctx, "cursor renewal predecessor size or digest mismatch")
		}
		return g, nil
	}
	return nil, unsupported(ctx, "renewed cursor not found")
}

// renewCursor admits a funded renewal through the outstanding cursor's pending slot. The
// catalog checks liveness and time; the dispatcher binds the mutation but cannot authorize a read.
// A renewal that names no single reader of this attachment is a permanent UnsupportedOperation. One whose gate
// lease this attachment's receipt cannot show is refused with a retryable TemporaryUnavailable before it reconciles,
// reads or writes anything beyond its caller's registry read. A valid renewal must leave room for every pending
// registry cleanup; insufficient revisions or an already enrolled ID are refused before enrollment.
func (c *dispatchClient) renewCursor(ctx context.Context, w ControlWrite, rec *storage.LifetimesRecord, prior, body []byte) (blob.WriteResult, error) {
	var zero blob.WriteResult
	g := (registry{record: rec}).find(w.RenewReader, c.incarnation)
	if g == nil || w.Put.LeaseID == (blob.LeaseID{}) {
		return zero, unsupported(ctx, "renewal must identify a single reader of this attachment under its gate")
	}
	if !c.sawGate(w.Put.LeaseID) {
		return zero, unavailable(ctx, "renewal gate is not held through this attachment")
	}
	p := c.pool
	if a := g.Attempt; a != nil {
		if err := p.reconcileFirst(ctx, model.TransactionID(a.TransactionId)); err != nil {
			return zero, err
		}
	}
	root, tag, _, err := p.load(ctx)
	if err != nil {
		return zero, err
	}
	i, ok := cursorIndex(root, g.Id)
	if !ok {
		return zero, unsupported(ctx, "cursor not enrolled")
	}
	if a := g.Attempt; a != nil {
		tx := model.TransactionID(a.TransactionId)
		j, ok := allocationIndex(root, tx)
		if !ok {
			return zero, unavailable(ctx, "reader has no funded transaction")
		}
		f := root.Allocations[j].FirstAttempt
		if !f.GetReadAdmission().GetObserved() || f.Terminal != nil {
			return zero, unavailable(ctx, "durable reader is not in an admitted nonterminal attempt")
		}
	}
	r := root.Cursors[i]
	if r.Release != nil {
		return zero, unavailable(ctx, "cursor is closing")
	}
	if len(r.Renewals) >= maxCursorRenewals {
		return zero, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.New("cursor renewal history is full"))
	}
	if err := confirmRegistry(ctx, root, w.Put.IfMatch, prior); err != nil {
		return zero, err
	}
	original, err := cursorRegistration(ctx, r)
	if err != nil {
		return zero, err
	}
	if !proto.Equal(g, original) {
		return zero, unsupported(ctx, "renewal predecessor does not match the enrolled reader")
	}
	h := sha256.Sum256(prior)
	n := &dispatch.CursorRenewal{OperationId: w.ID.String(), IfMatch: string(w.Put.IfMatch), GateLeaseId: uuid.UUID(w.Put.LeaseID).String(),
		Body: body, Sha256: w.Put.SHA256[:], PriorSha256: h[:]}
	if len(prior) != len(body) {
		n.PriorSize = int64(len(prior))
	}
	if _, err := renewedCursor(ctx, original, n); err != nil {
		return zero, err
	}
	// renewedCursor verified the successor advances one revision without adding or removing a registration.
	if err := checkReleaseRevisions(ctx, rec.Revision+1, rec); err != nil {
		return zero, err
	}
	if err := (identitySlot{pool: &p}).scanSendID(ctx, root, w.ID, unusedCursorSend); err != nil {
		return zero, err
	}
	r.Renewals = append(r.Renewals, n)
	if _, err := cursorRegistration(ctx, r); err != nil {
		return zero, errors.ErrInvalidArgument(ctx, err)
	}
	if err := p.saveRoot(ctx, tag, root); err != nil {
		return zero, err
	}
	if err := (identitySlot{pool: &p}).checkSendID(ctx, w.ID, cursorRenewSend); err != nil {
		return zero, err
	}
	return p.targets.Put(ctx, blob.PutArgs{Location: w.Put.Location, Body: &bodyReader{data: body}, Size: int64(len(body)), SHA256: w.Put.SHA256, IfMatch: w.Put.IfMatch, LeaseID: w.Put.LeaseID})
}
