package catalog

import (
	"math"
	"uuid"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// writerWireLimits are caller-supplied ceilings for a prospective fresh format, not a backend capability
// declaration. No current ETag or successfully encoded fixture establishes the future bounds.
type writerWireLimits struct {
	rootBytes              int64
	registryTag, statusTag uint32
}

// validate checks whether the declared root and version limits can represent a writer funding comparison.
// It verifies no producer capability or available space.
func (l writerWireLimits) validate(ctx context.Context) error {
	if l.rootBytes < 1 || l.rootBytes > math.MaxInt32 || min(l.registryTag, l.statusTag) < 2 {
		return errors.ErrInvalidArgument(ctx, errors.New("writer funding requires a representable root ceiling and bounded strong versions"))
	}
	return nil
}

// writerFunding compares target costs and the complete hypothetical encoding of a v1-shaped baseline plus
// its first stationary writer subtree. It is not a measure of an arbitrary v2 root or a reservation.
type writerFunding struct {
	targets writerTargetCosts
	encoded int64
	tags    writerConditions
}

// writerProposal borrows a candidate registry body for the comparison. A request carries its canonical
// physical operation and gate lease IDs; a body-only sizing probe has neither ID to compare.
type writerProposal struct {
	tx   model.TransactionID
	body []byte
	op   string
	gate string
}

// compareWriterRequest consumes one proposed registry insertion for pricing, without dispatching it. It checks
// the request shape, its own exact bytes, and that its If-Match is the registry condition of the funded cut.
// Invalid wire limits are refused without consuming the caller's reader or reading storage. A request condition
// wider than the declared registry bound is unsupported before either read, regardless of the current version.
// If the declared insertion and a minimal NEW cannot fit even their history in the proposed root, the
// comparison refuses before reading the body or any store: permanent UnsupportedOperation if the framed
// history cannot be represented, otherwise permanent ResourceExhausted if it exceeds the supplied root limit.
// The latter may precede discovery that the full root is unrepresentable. Passing this check does not establish room.
// A stale condition within the registry version bound on an otherwise fundable request is PreconditionFailed;
// an ID retained in the priced root or its cells is IdempotencyMismatch. Reusing the ticket's lane, installation
// gate or any renewal gate as the insertion gate is InvalidArgument. Absence at that cut establishes neither
// global ID freshness nor lease ownership, and the comparison makes no reservation or promise of later admission.
func (p scopeCells) compareWriterRequest(ctx context.Context, w ControlWrite, limits writerWireLimits) (writerFunding, error) {
	var zero writerFunding
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if !w.Work.Transaction.Valid() || w.Work.Attempt != 1 || w.ID == uuid.Nil() ||
		w.Use != ControlNewGrowth || w.Begin != nil || !w.RenewReader.IsZero() || !w.RegisterRead.IsZero() ||
		w.Put.Location != newLayout(p.scope).location(lifetimesName) || w.Put.IfNoneMatch ||
		!w.Put.IfMatch.Valid() || w.Put.LeaseID == (blob.LeaseID{}) {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("expected a conditional first-writer registry insertion under a gate lease"))
	}
	if err := limits.validate(ctx); err != nil {
		return zero, err
	}
	if int64(len(w.Put.IfMatch)) > int64(limits.registryTag) {
		return zero, unsupported(ctx, "writer request condition exceeds the registry version bound")
	}
	if err := checkControlBody(ctx, w.Put, maxRecordBytes); err != nil {
		return zero, err
	}
	s := writerHistorySizes{insert: uint32(w.Put.Size), newStatus: 1, laterStatus: maxRecordBytes,
		laterReg: maxRecordBytes, registryTag: limits.registryTag, statusTag: limits.statusTag}
	floor, err := s.historyBytes(ctx)
	if err != nil {
		return zero, err
	}
	floor = wireChild(11, floor)
	if floor > math.MaxInt32 {
		return zero, unsupported(ctx, "enclosing writer funding projection exceeds the protobuf message limit")
	}
	if floor > limits.rootBytes {
		cause := errors.Join(errors.New("writer history alone exceeds the proposed root ceiling"), errors.ErrPermanent)
		return zero, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, cause)
	}
	body, err := boundedControlBytes(ctx, w.Put, maxRecordBytes)
	if err != nil {
		return zero, err
	}
	proposal := writerProposal{tx: w.Work.Transaction, body: body, op: w.ID.String(), gate: uuid.UUID(w.Put.LeaseID).String()}
	f, err := p.priceWriter(ctx, proposal, limits)
	if err != nil {
		return zero, err
	}
	if f.tags.registry.ETag != w.Put.IfMatch {
		return zero, errors.E(ctx, errors.CatConflict, errors.TypePreconditionFailed, errors.New("writer request did not name the priced registry version"))
	}
	return f, nil
}

// priceWriter checks the ordinary and standing target envelopes and prices one proposed first-writer
// history on the very same root used for the inventory comparison. Other v1 encoding promises remain charged,
// even allowances that overlap the new history. No other v2 history or added provisioning metadata is modeled.
// Missing or invalid input limits are InvalidArgument. A representable projection over the supplied root limit
// is ResourceExhausted; one beyond protobuf's ceiling or a target condition beyond its own width is unsupported.
// A changed or spent target version is TemporaryUnavailable. No refusal returns partial funding.
// It verifies no producer contract, exclusive binding, staged capacity or recovery authority and permits no send.
func (p scopeCells) priceWriter(ctx context.Context, proposal writerProposal, l writerWireLimits) (writerFunding, error) {
	var zero writerFunding
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if err := l.validate(ctx); err != nil {
		return zero, err
	}
	v, err := p.writerTargetView(ctx, proposal, &l)
	if err != nil {
		return zero, err
	}
	// writerTargetsFit already checked both exact lengths are positive and at most maxRecordBytes.
	s := writerHistorySizes{insert: uint32(v.work.registryBytes), newStatus: uint32(v.work.statusBytes),
		laterStatus: maxRecordBytes, laterReg: maxRecordBytes, statusTag: l.statusTag, registryTag: l.registryTag}
	history, err := s.historyBytes(ctx)
	if err != nil {
		return zero, err
	}
	n := projectedRoot(v.root, attemptSizing{tx: proposal.tx, history: history})
	if n > math.MaxInt32 {
		return zero, unsupported(ctx, "enclosing writer funding projection exceeds the protobuf message limit")
	}
	if n > l.rootBytes {
		return zero, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.New("enclosing writer history exceeds the proposed root ceiling"))
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	return writerFunding{v.cost, n, v.tags}, nil
}

// writerConditions identifies the exact targets and versions that insertion and NEW would consume. The size
// and digest come from the verified GETs, so both versions can also be checked against the counted listing.
type writerConditions struct {
	registry, status blob.ObjectInfo
}

// writerConditions verifies the exact observed registry predecessor and ADMITTING body, each at a strong
// version within its own proposed width and outside that target's replaced versions. Two such reads do not
// themselves establish a common instant; the caller brackets the inventory and compares both pairs.
func (p scopeCells) writerConditions(ctx context.Context, a *dispatch.CellAllocation, l writerWireLimits) (writerConditions, error) {
	var zero writerConditions
	if p.targets == nil {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("checking writer versions requires a Blob store"))
	}
	reader := chainVerifier{layout: newLayout(p.scope), getBlob: p.targets.Get}
	read := func(rel string, want []byte, width uint32) (blob.ObjectInfo, error) {
		var same bool
		target, err := reader.getBody(ctx, rel, func(obj blob.Object, loc string) ([]byte, error) {
			var err error
			same, err = compareBody(ctx, obj, loc, maxRecordBytes, want)
			return nil, err
		})
		if err != nil {
			return blob.ObjectInfo{}, err
		}
		if !target.etag.Valid() {
			return blob.ObjectInfo{}, corrupt(ctx, "writer predecessor %s has no strong version", rel)
		}
		if !same {
			return blob.ObjectInfo{}, unavailable(ctx, "writer predecessor %s differs from enrolled bytes", rel)
		}
		if int64(len(target.etag)) > int64(width) {
			return blob.ObjectInfo{}, unsupported(ctx, "writer predecessor %s exceeds its declared version bound", rel)
		}
		return blob.ObjectInfo{Ref: target.ref, ETag: target.etag}, nil
	}
	f := a.FirstAttempt
	r := f.Reservation
	_, prior, _ := ticketTarget(r)
	reg, err := read(lifetimesName, prior, l.registryTag)
	if err != nil {
		return zero, err
	}
	status, err := read(statusName(model.TransactionID(a.Transaction)), f.Body, l.statusTag)
	if err != nil {
		return zero, err
	}
	if ticketReplacedVersion(r, reg.ETag) || statusPredecessor(f, status.ETag) {
		return zero, unavailable(ctx, "writer predecessor was read at an already replaced version")
	}
	return writerConditions{reg, status}, nil
}
