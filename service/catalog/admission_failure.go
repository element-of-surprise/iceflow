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
	"github.com/gostdlib/base/values/sizes"
	"google.golang.org/protobuf/proto"
)

// failureLimit is the per-attempt root encoding headroom for the complete terminal enrollment, including
// its original strong ETag, exact body, digest, operation ID and eventual observation.
const failureLimit = 8 * sizes.KiB

// failAdmission spends the existing attempt reservation on admission failure, an evidenced durable read
// admission or that reader's stopped failure. No ambiguous enrollment or send refunds funding or permits replay.
// Before a terminal enrollment, a preflight refuses an already-used operation ID without consuming the terminal
// slot. The post-enrollment scan remains necessary for concurrent cell writes.
// Fresh predecessor evidence must not use a version replaced by the attempt's earlier status writes.
// The work key must name a canonical transaction before the body is read or any provider is consulted.
func (p scopeCells) failAdmission(ctx context.Context, w ControlWrite, holder *dispatchClient) (blob.WriteResult, error) {
	var zero blob.WriteResult
	tx := w.Work.Transaction
	if w.Use != ControlRequired || w.Begin != nil || w.Work.Attempt != 1 || !tx.Valid() || w.Put.Location != newLayout(p.scope).location(statusName(tx)) {
		return zero, unsupported(ctx, "only the first attempt's backed admission failure is supported")
	}
	if w.ID == uuid.Nil() || !w.Put.IfMatch.Valid() || w.Put.IfNoneMatch || w.Put.LeaseID != (blob.LeaseID{}) || w.Put.Size > failureLimit {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("invalid admission failure condition or size"))
	}
	body, err := controlBytes(ctx, w.Put)
	if err != nil {
		return zero, err
	}
	root, tag, _, err := p.load(ctx)
	if err != nil {
		return zero, err
	}
	i, ok := allocationIndex(root, tx)
	if !ok || root.Allocations[i].FirstAttempt == nil {
		return zero, unavailable(ctx, "admission failure has no enrolled first attempt")
	}
	a := root.Allocations[i]
	f := a.FirstAttempt
	if f.Terminal != nil {
		return zero, errors.E(ctx, errors.CatConflict, errors.TypePreconditionFailed, errors.New("admission failure requires an unreserved nonterminal attempt"))
	}
	r, _, err := p.slot(tx).load(ctx)
	if err != nil {
		return zero, err
	}
	if err := checkAllocation(ctx, a, r); err != nil {
		return zero, err
	}
	if reg := f.Reservation; reg != nil {
		if holder == nil {
			return zero, unavailable(ctx, "reserved attempt requires original holder")
		}
		if _, _, err := holder.heldRegistry(ctx, reg); err != nil {
			return zero, err
		}
		if w.ID.String() == reg.OperationId {
			return zero, duplicateSendID(ctx)
		}
		_, _, observed := ticketTarget(reg)
		*observed = true
	}
	id := w.ID.String()
	if id == r.Create.OperationId || id == r.Status.OperationId || id == f.OperationId {
		return zero, duplicateSendID(ctx)
	}
	old, actual, err := readSlotBlob(ctx, p.targets, w.Put.Location)
	if err != nil {
		return zero, err
	}
	prior := f.Body
	if n := f.ReadAdmission; n != nil {
		prior = n.Body
		if n.OperationId == id {
			return zero, duplicateSendID(ctx)
		}
	}
	if actual != w.Put.IfMatch || statusPredecessor(f, actual) || !bytes.Equal(old, prior) {
		return zero, errors.E(ctx, errors.CatConflict, errors.TypePreconditionFailed, errors.New("backed status requires the exact enrolled predecessor"))
	}
	var next storage.StatusRecord
	if err := decodeRecord(ctx, body, &next); err != nil {
		return zero, codecError(ctx, errors.CatRequest, errors.TypeInvalidArgument, err)
	}
	admit := len(next.Attempts) == 1 && next.Attempts[0].Phase == storage.AttemptPhase_ATTEMPT_PHASE_NEW
	if admit || f.ReadAdmission != nil {
		if holder == nil || f.Reservation != nil || (admit && f.ReadAdmission != nil) {
			return zero, unsupported(ctx, "unsupported read status sender or phase")
		}
		if err := holder.confirmReadStatus(ctx, root, tx, &next); err != nil {
			return zero, err
		}
		if admit {
			return p.admitReadStatus(ctx, root, tag, w, body)
		}
		f.ReadAdmission.Observed = true
	}
	if err := checkFailureTransition(ctx, tx, prior, body); err != nil {
		return zero, err
	}
	end := &dispatch.AttemptTerminal{OperationId: id, IfMatch: string(actual), Body: body, Sha256: w.Put.SHA256[:], Observed: true}
	if proto.Size(end) > failureLimit {
		return zero, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.New("admission failure exceeds reserved provider encoding"))
	}
	if err := p.slot(tx).scanSendID(ctx, root, w.ID, unusedSend); err != nil {
		return zero, err
	}
	end.Observed = false
	f.Observed, f.Terminal = true, end
	if err := p.saveRoot(ctx, tag, root); err != nil {
		return zero, err
	}
	if err := p.slot(tx).checkSendID(ctx, w.ID, failureSend); err != nil {
		return zero, err
	}
	return p.targets.Put(ctx, blob.PutArgs{Location: w.Put.Location, Body: &bodyReader{data: body}, Size: int64(len(body)), SHA256: w.Put.SHA256, IfMatch: actual})
}

// checkFailureTransition reconstructs admission failure or the first admitted read's stopped failure. No
// publication past admission can take this path. The timestamp, reason and stop are trusted caller assertions.
func checkFailureTransition(ctx context.Context, tx model.TransactionID, old, body []byte) error {
	var prior, next storage.StatusRecord
	if err := decodeRecord(ctx, old, &prior); err != nil {
		return codecError(ctx, errors.CatStorage, errors.TypeCorruptMetadata, err)
	}
	if err := decodeRecord(ctx, body, &next); err != nil {
		return codecError(ctx, errors.CatRequest, errors.TypeInvalidArgument, err)
	}
	st := status{tx: tx, record: &prior}
	a := st.active()
	if a == nil || a.AttemptId != 1 || len(next.Attempts) != 1 {
		return errors.ErrInvalidArgument(ctx, errors.New("not an active first attempt"))
	}
	b := next.Attempts[0]
	if b.UpdatedAt == nil || (b.Outcome != storage.AttemptOutcome_ATTEMPT_OUTCOME_READ_COMPLETE && b.Reason == nil) {
		return errors.ErrInvalidArgument(ctx, errors.New("terminal status requires a timestamp and failures require a reason"))
	}
	switch {
	case a.Phase == storage.AttemptPhase_ATTEMPT_PHASE_ADMITTING:
		st.finish(a, storage.AttemptOutcome_ATTEMPT_OUTCOME_ADMISSION_FAILED, b.UpdatedAt.AsTime())
	case a.Phase == storage.AttemptPhase_ATTEMPT_PHASE_NEW && prior.ExecutionMode == storage.ExecutionMode_EXECUTION_MODE_READ_ONLY:
		if b.Outcome == storage.AttemptOutcome_ATTEMPT_OUTCOME_READ_COMPLETE {
			if b.ReadCompletion == nil || b.Result == nil || b.Reason != nil {
				return unsupported(ctx, "read completion requires a result and completion evidence, without a failure")
			}
			st.finish(a, b.Outcome, b.UpdatedAt.AsTime())
			a.ReadCompletion, a.Result = b.ReadCompletion, b.Result
		} else {
			if b.ReadStop == nil || b.ReadStop.RegistrationId != a.GetExecution().GetRegistrationId() || !proto.Equal(b.ReadStop.StoppedAt, b.UpdatedAt) {
				return unsupported(ctx, "read failure requires stop evidence for its registered reader")
			}
			st.finish(a, storage.AttemptOutcome_ATTEMPT_OUTCOME_READ_FAILED, b.UpdatedAt.AsTime())
			a.ReadStop = b.ReadStop
		}
	default:
		return unsupported(ctx, "unsupported backed terminal status")
	}
	a.Reason = b.Reason
	st.record.Revision++
	want, err := encode(ctx, st.record)
	if err != nil {
		return err
	}
	if !bytes.Equal(want, body) {
		return errors.ErrInvalidArgument(ctx, errors.New("admission failure differs from catalog transition"))
	}
	return nil
}

// validFailure checks the terminal enrollment's local binding and final encoded size before pool arithmetic.
func validFailure(f *dispatch.FirstAttemptBegin) bool {
	end := f.Terminal
	hash := sha256.Sum256(end.Body)
	if n := f.ReadAdmission; n != nil && (!n.Observed || end.OperationId == n.OperationId || end.IfMatch == n.IfMatch) {
		return false
	}
	return f.Observed && canonicalUUID(end.OperationId) && end.OperationId != f.OperationId && blob.ETag(end.IfMatch).Valid() && end.IfMatch != f.IfMatch &&
		int64(len(end.Body)) >= f.PriorSize && confirmedSize(end, &dispatch.AttemptTerminal{Observed: true}) <= failureLimit && bytes.Equal(hash[:], end.Sha256)
}
