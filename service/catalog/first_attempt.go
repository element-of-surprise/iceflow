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
)

// firstAttempt is an observation of a proposed first status replacement, not an enrollment or permission to send.
// It owns its proposed bytes. The original exact ETag must still condition any eventual physical replacement.
type firstAttempt struct {
	id                uuid.UUID
	tx                model.TransactionID
	location          string
	match             blob.ETag
	body              []byte
	digest            model.Digest
	priorDigest       model.Digest
	prior, completion int64
}

// inspectFirst checks the narrow allocation shape written by status.allocate followed by section.saveStatus.
// It requires the fixed first-attempt completion budget before reading the body, an initialized identity cell
// and a fresh read of the exact original status version. No read proves the section or publication lane is held,
// reserves bytes, or authorizes an attempt or catalog mutation.
func (p scopeCells) inspectFirst(ctx context.Context, w ControlWrite) (firstAttempt, error) {
	var zero firstAttempt
	tx := w.Work.Transaction
	if len(tx) != 64 || w.Work.Attempt != 1 || w.Use != ControlNewGrowth || w.Begin == nil || w.Begin.RetainedBytes != attemptBudget {
		return zero, unsupported(ctx, "only a fully budgeted first attempt allocation can be inspected")
	}
	if _, err := digestOf(ctx, string(tx)); err != nil {
		return zero, errors.ErrInvalidArgument(ctx, err)
	}
	if w.ID == uuid.Nil() || w.Put.Location != newLayout(p.scope).location(statusName(tx)) || !w.Put.IfMatch.Valid() || w.Put.IfNoneMatch || w.Put.LeaseID != (blob.LeaseID{}) {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("first attempt requires exact status destination and original ETag without lease"))
	}
	body, err := controlBytes(ctx, w.Put)
	if err != nil {
		return zero, err
	}
	r, err := p.existing(ctx, p.slot(tx))
	if err != nil {
		return zero, err
	}
	if !r.StatusObserved {
		return zero, unavailable(ctx, "first attempt requires observed initial status")
	}
	if w.ID.String() == r.Create.OperationId || w.ID.String() == r.Status.OperationId {
		return zero, errors.E(ctx, errors.CatRequest, errors.TypeIdempotencyMismatch, errors.Join(errors.New("attempt reuses an initialization operation ID"), errors.ErrPermanent))
	}
	old, tag, err := readSlotBlob(ctx, p.targets, w.Put.Location)
	if err != nil {
		return zero, err
	}
	if tag != w.Put.IfMatch || !bytes.Equal(old, r.Status.Body) {
		return zero, errors.E(ctx, errors.CatConflict, errors.TypePreconditionFailed, errors.New("first attempt predecessor changed"))
	}
	if err := checkFirstTransition(ctx, tx, old, body); err != nil {
		return zero, err
	}
	return firstAttempt{id: w.ID, tx: tx, location: w.Put.Location, match: tag, body: body, digest: w.Put.SHA256,
		prior: int64(len(old)), priorDigest: sha256.Sum256(old), completion: attemptBudget}, nil
}

// enrollFirst reserves the replacement's retained delta and the full completion envelope in the same root CAS
// that enrolls its original condition and recoverable bytes. It refuses a known duplicate before committing
// the grant; the winning caller must check again before dispatch. No failed or ambiguous CAS authorizes a send.
func (p scopeCells) enrollFirst(ctx context.Context, a firstAttempt) error {
	root, tag, room, err := p.loadRoom(ctx)
	if err != nil {
		return err
	}
	i, ok := allocationIndex(root, a.tx)
	if !ok || root.Allocations[i].FinalCharge == 0 {
		return unavailable(ctx, "first attempt requires settled initialization")
	}
	if root.Allocations[i].FirstAttempt != nil {
		return errors.E(ctx, errors.CatConflict, errors.TypePreconditionFailed, errors.New("first attempt already enrolled"))
	}
	record := &dispatch.FirstAttemptBegin{OperationId: a.id.String(), IfMatch: string(a.match), Body: a.body, Sha256: a.digest[:], PriorSize: a.prior, PriorSha256: a.priorDigest[:]}
	n := int64(len(a.body))
	cost := n - a.prior + attemptBudget
	if cost > room.free || room.operations == 0 || n+attemptBudget > room.bytes {
		return errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.New("first attempt exceeds retained or pending capacity"))
	}
	if err := p.checkGrowth(ctx, tag, cost); err != nil {
		return err
	}
	if err := p.slot(a.tx).scanSendID(ctx, root, a.id, unusedSend); err != nil {
		return err
	}
	root.Allocations[i].FirstAttempt = record
	return p.saveRoot(ctx, tag, root)
}

// statusPredecessor reports whether this attempt used tag as a condition on its status object.
// Registry conditions name a different object and are deliberately excluded.
func statusPredecessor(f *dispatch.FirstAttemptBegin, tag blob.ETag) bool {
	return f.IfMatch == string(tag) || f.ReadAdmission.GetIfMatch() == string(tag) || f.Terminal.GetIfMatch() == string(tag)
}

// reconcileFirst confirms the latest enrolled attempt status only at a version not replaced by this attempt. A
// different successor disproves future success against that ETag but does not establish past application or
// the attempt's outcome. A registry observation also requires a version not replaced by the ticket installation
// or any renewal. Target comparison drains and verifies the bounded response without collecting another copy.
// Exact terminal observation retires remaining funding; no observation permits replay.
func (p scopeCells) reconcileFirst(ctx context.Context, tx model.TransactionID) error {
	root, tag, _, err := p.load(ctx)
	if err != nil {
		return err
	}
	i, ok := allocationIndex(root, tx)
	if !ok || root.Allocations[i].FirstAttempt == nil {
		return errors.E(ctx, errors.CatConflict, errors.TypePreconditionFailed, errors.New("no enrolled first attempt"))
	}
	a := root.Allocations[i]
	r, _, err := p.slot(tx).load(ctx)
	if err != nil {
		return err
	}
	if err := checkAllocation(ctx, a, r); err != nil {
		return err
	}
	f := a.FirstAttempt
	end := f.Terminal
	reg := f.Reservation
	// A completed clear has a deterministic target even after later registry writes. Completion is historical:
	// do not turn a later read into permission to reinstall this reservation.
	name := statusName(tx)
	match, want, observed := f.IfMatch, f.Body, &f.Observed
	switch {
	case reg.GetClear() != nil:
		if reg.Clear.Observed {
			return nil
		}
		name, match, observed = lifetimesName, reg.Clear.IfMatch, &reg.Clear.Observed
		_, installed, _ := ticketTarget(reg)
		want, err = clearedRegistry(ctx, installed)
		if err != nil {
			return err
		}
	case end != nil:
		match, want, observed = end.IfMatch, end.Body, &end.Observed
	case f.ReadAdmission != nil:
		match, want, observed = f.ReadAdmission.IfMatch, f.ReadAdmission.Body, &f.ReadAdmission.Observed
	case reg != nil:
		name = lifetimesName
		match, want, observed = ticketTarget(reg)
	}
	if *observed {
		return nil
	}
	loc := newLayout(p.scope).location(name)
	obj, err := p.targets.Get(ctx, loc)
	if err != nil {
		return failedGet(ctx, loc, obj, err)
	}
	same, err := matchSlotObject(ctx, obj, loc, want)
	if err != nil {
		return err
	}
	if !same || (name == lifetimesName && (string(obj.ETag) == match || ticketReplacedVersion(reg, obj.ETag))) ||
		(name != lifetimesName && statusPredecessor(f, obj.ETag)) {
		return unavailable(ctx, "cannot confirm enrolled first attempt")
	}
	*observed = true
	return p.saveRoot(ctx, tag, root)
}

// checkAllocation binds an optional attempt enrollment to the permanent initialization cell and rechecks its
// proposed transition. It requires records individually validated by their root and cell readers.
func checkAllocation(ctx context.Context, a *dispatch.CellAllocation, r *dispatch.IdentitySlot) error {
	if r.Capacity != a.Capacity || (a.FinalCharge != 0 && a.FinalCharge != finalCharge(r)) {
		return corrupt(ctx, "cell does not match its funding")
	}
	f := a.FirstAttempt
	if f == nil {
		return nil
	}
	if !r.StatusObserved || f.OperationId == r.Create.OperationId || f.OperationId == r.Status.OperationId ||
		f.PriorSize != int64(len(r.Status.Body)) || !bytes.Equal(f.PriorSha256, r.Status.Sha256) {
		return corrupt(ctx, "first attempt does not match initialized status")
	}
	if err := checkFirstTransition(ctx, model.TransactionID(a.Transaction), r.Status.Body, f.Body); err != nil {
		return codecError(ctx, errors.CatStorage, errors.TypeCorruptMetadata, err)
	}
	if end := f.Terminal; end != nil {
		if end.OperationId == r.Create.OperationId || end.OperationId == r.Status.OperationId {
			return corrupt(ctx, "terminal enrollment reuses initialization ID")
		}
		prior := f.Body
		if n := f.ReadAdmission; n != nil {
			prior = n.Body
		}
		if err := checkFailureTransition(ctx, model.TransactionID(a.Transaction), prior, end.Body); err != nil {
			return codecError(ctx, errors.CatStorage, errors.TypeCorruptMetadata, err)
		}
	}
	if reg := f.Reservation; reg != nil {
		if err := checkStoredRegistry(ctx, a.Transaction, r, reg); err != nil {
			return err
		}
		if reg.Clear != nil {
			return checkClear(ctx, f, r)
		}
	}
	return nil
}

// checkFirstTransition reconstructs the proposed first allocation from the trusted initial status and the
// proposed timestamp. It checks that exact encoding, not that the timestamp came from a trusted server clock.
func checkFirstTransition(ctx context.Context, tx model.TransactionID, old, body []byte) error {
	var initial, proposed storage.StatusRecord
	if err := decodeRecord(ctx, old, &initial); err != nil {
		return codecError(ctx, errors.CatStorage, errors.TypeCorruptMetadata, err)
	}
	if err := decodeRecord(ctx, body, &proposed); err != nil {
		return codecError(ctx, errors.CatRequest, errors.TypeInvalidArgument, err)
	}
	if len(proposed.Attempts) != 1 || proposed.Attempts[0].GetUpdatedAt() == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("first allocation requires one timestamped attempt"))
	}
	st := status{tx: tx, record: &initial}
	if _, err := st.allocate(ctx, proposed.Attempts[0].UpdatedAt.AsTime()); err != nil {
		return err
	}
	st.record.Revision++
	want, err := encode(ctx, st.record)
	if err != nil {
		return err
	}
	if !bytes.Equal(body, want) {
		return errors.ErrInvalidArgument(ctx, errors.New("first attempt differs from catalog allocation"))
	}
	return nil
}
