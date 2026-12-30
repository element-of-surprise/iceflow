package catalog

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"slices"
	"strings"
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

// cursorReleaseLimit bounds the encoded release reserved before a cursor installation may be sent.
const cursorReleaseLimit = 32 * sizes.KiB

// confirmRegistry consumes a verified predecessor read in the same root CAS as a backed registry update.
// Otherwise this update could overwrite the only exact readback evidence for another pending registration. As in
// [scopeCells.reconcileFirst], a version replaced by the ticket cannot confirm its pending renewal or clear.
func confirmRegistry(ctx context.Context, root *dispatch.ScopeCells, tag blob.ETag, prior []byte) error {
	confirm := func(match string, want []byte, observed *bool) error {
		if *observed {
			return nil
		}
		if string(tag) == match || !bytes.Equal(want, prior) {
			return unavailable(ctx, "registry has another unresolved replacement")
		}
		*observed = true
		return nil
	}
	for _, r := range root.Cursors {
		if err := confirmCursor(ctx, r, tag, prior); err != nil {
			return err
		}
	}
	for _, a := range root.Allocations {
		r := a.GetFirstAttempt().GetReservation()
		if r == nil {
			continue
		}
		if end := r.Clear; end != nil {
			if end.Observed {
				continue
			}
			_, installed, _ := ticketTarget(r)
			want, err := clearedRegistry(ctx, installed)
			if err != nil {
				return err
			}
			if ticketReplacedVersion(r, tag) {
				return unavailable(ctx, "cannot confirm clear at a replaced registry version")
			}
			if err := confirm(end.IfMatch, want, &end.Observed); err != nil {
				return err
			}
		} else {
			match, body, observed := ticketTarget(r)
			if !*observed && ticketReplacedVersion(r, tag) {
				return unavailable(ctx, "cannot confirm ticket at a replaced registry version")
			}
			if err := confirm(match, body, observed); err != nil {
				return err
			}
		}
	}
	return nil
}

// cursorCharge partitions this cursor's original grant, including its dedicated renewal reserve. Only
// observed shrinkage changes the retained balance; a pending increase consumes its own funding.
func cursorCharge(r *dispatch.CursorLease) slotCharge {
	n := int64(len(r.Body) - len(r.PriorBody))
	if !r.Observed {
		return slotCharge{pending: n, reserved: r.RenewalGrant}
	}
	c := slotCharge{retained: n, reserved: r.RenewalGrant}
	for _, renewal := range r.Renewals {
		d := renewalDelta(renewal)
		if renewal.Observed {
			c.retained += d
			c.reserved -= d
		} else if d > 0 {
			c.pending += d
			c.reserved -= d
		}
	}
	if end := r.Release; end.GetObserved() {
		return slotCharge{retained: max(0, c.retained-(end.PriorSize-int64(len(end.Body))))}
	}
	return c
}

// checkCursorRelease reconstructs the predecessor from the confirmed installation's registration and the
// proposed successor, bounding the release evidence in confirmed form. All other registrations and control state
// must be byte-for-byte preserved by the codec.
func checkCursorRelease(ctx context.Context, r *dispatch.CursorLease, g *storage.Registration) error {
	end := r.Release
	hash := sha256.Sum256(end.Body)
	if !r.Observed || !canonicalUUID(end.OperationId) || end.OperationId == r.OperationId || !canonicalUUID(end.GateLeaseId) || !blob.ETag(end.IfMatch).Valid() ||
		end.IfMatch == r.IfMatch || end.PriorSize <= int64(len(end.Body)) || end.PriorSize > slotLimit || !bytes.Equal(hash[:], end.Sha256) ||
		confirmedSize(end, &dispatch.CursorRelease{Observed: true}) > cursorReleaseLimit {
		return corrupt(ctx, "invalid cursor release condition or payload")
	}
	var prior storage.LifetimesRecord
	if err := decodeRecord(ctx, end.Body, &prior); err != nil {
		return codecError(ctx, errors.CatStorage, errors.TypeCorruptMetadata, err)
	}
	if prior.Revision == 0 {
		return corrupt(ctx, "release registry revision is zero")
	}
	i, found := slices.BinarySearchFunc(prior.Registrations, g, func(a, b *storage.Registration) int {
		return cmp.Or(strings.Compare(a.Id, b.Id), strings.Compare(a.Incarnation, b.Incarnation))
	})
	if found {
		return corrupt(ctx, "released registration still present")
	}
	prior.Registrations = slices.Insert(prior.Registrations, i, g)
	prior.Revision--
	data, err := encode(ctx, &prior)
	if err != nil {
		return err
	}
	h := sha256.Sum256(data)
	if int64(len(data)) != end.PriorSize || !bytes.Equal(h[:], end.PriorSha256) {
		return corrupt(ctx, "cursor release changes unrelated registry state")
	}
	return nil
}

// releaseCursor uses the one matching admission's reserved capacity. A locally held gate and fresh original
// ETag are required, but a concurrent unrelated registration may have changed the registry since insertion.
// A release of another attachment's registration, or without a gate lease, is a permanent UnsupportedOperation.
// One whose gate lease this attachment's receipt cannot show is refused with a retryable TemporaryUnavailable
// before it reconciles, reads or writes anything beyond its caller's registry read. A known duplicate operation
// ID must not spend the one release; the acknowledged winner scans again before sending.
func (c *dispatchClient) releaseCursor(ctx context.Context, w ControlWrite, g *storage.Registration, prior, body []byte) (blob.WriteResult, error) {
	var zero blob.WriteResult
	if g.Incarnation != c.incarnation || w.Put.LeaseID == (blob.LeaseID{}) {
		return zero, unsupported(ctx, "cursor release requires its holder and gate")
	}
	if !c.sawGate(w.Put.LeaseID) {
		return zero, unavailable(ctx, "cursor release gate is not held through this attachment")
	}
	p := c.pool
	if g.Attempt != nil {
		if err := p.reconcileFirst(ctx, model.TransactionID(g.Attempt.TransactionId)); err != nil {
			return zero, err
		}
	}
	root, tag, _, err := p.load(ctx)
	if err != nil {
		return zero, err
	}
	i, ok := cursorIndex(root, g.Id)
	if !ok {
		return zero, unsupported(ctx, "cursor was not enrolled through this pool")
	}
	r := root.Cursors[i]
	if a := g.Attempt; a != nil {
		j, ok := allocationIndex(root, model.TransactionID(a.TransactionId))
		if !ok || !root.Allocations[j].FirstAttempt.GetTerminal().GetObserved() {
			return zero, unavailable(ctx, "durable registration removal requires observed terminal status")
		}
	}
	if err := confirmRegistry(ctx, root, w.Put.IfMatch, prior); err != nil {
		return zero, err
	}
	if r.Release != nil {
		return zero, unavailable(ctx, "cursor release already enrolled")
	}
	original, err := cursorRegistration(ctx, r)
	if err != nil {
		return zero, err
	}
	if !proto.Equal(g, original) {
		return zero, unsupported(ctx, "cursor registration differs from enrollment")
	}
	if w.ID.String() == r.OperationId {
		return zero, duplicateSendID(ctx)
	}
	h := sha256.Sum256(prior)
	end := &dispatch.CursorRelease{OperationId: w.ID.String(), GateLeaseId: uuid.UUID(w.Put.LeaseID).String(), IfMatch: string(w.Put.IfMatch),
		Body: body, Sha256: w.Put.SHA256[:], PriorSha256: h[:], PriorSize: int64(len(prior)), Observed: true}
	if proto.Size(end) > cursorReleaseLimit {
		return zero, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.New("cursor release exceeds reserved encoding"))
	}
	end.Observed = false
	if err := (identitySlot{pool: &p}).scanSendID(ctx, root, w.ID, unusedCursorSend); err != nil {
		return zero, err
	}
	r.Observed, r.Release = true, end
	if err := checkCursorRelease(ctx, r, g); err != nil {
		return zero, err
	}
	if err := p.saveRoot(ctx, tag, root); err != nil {
		return zero, err
	}
	if err := (identitySlot{pool: &p}).checkSendID(ctx, w.ID, cursorReleaseSend); err != nil {
		return zero, err
	}
	return p.targets.Put(ctx, blob.PutArgs{Location: w.Put.Location, Body: &bodyReader{data: body}, Size: int64(len(body)), SHA256: w.Put.SHA256, IfMatch: w.Put.IfMatch, LeaseID: w.Put.LeaseID})
}
