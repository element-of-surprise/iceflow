package catalog

import (
	"math"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// writerTerminalBody projects this build's local replacement of a first NEW publication status for sizing.
// The caller supplies the observed predecessor and the retained fence and reason of an independently decided
// negative outcome. Encoding checks their record shape, not pointer or lease provenance, the immutable intent,
// current target version or budget. Inputs are borrowed and must not be mutated during the call. The result is
// caller-owned; the operation makes no I/O and enrolls nothing.
func writerTerminalBody(ctx context.Context, prior []byte, fence *storage.FenceEvidence, reason *pb.ErrorDetail) ([]byte, error) {
	r, err := terminalRecord(ctx, prior, fence, reason)
	if err != nil {
		return nil, err
	}
	body, err := encodeRecord(ctx, r)
	if err != nil {
		return nil, codecError(ctx, errors.CatRequest, errors.TypeInvalidArgument, err)
	}
	return body, nil
}

// terminalRecord applies only the first NEW termination edits to a freshly decoded predecessor. The
// result borrows the supplied fence and reason; their record validation is the caller's responsibility.
func terminalRecord(ctx context.Context, prior []byte, f *storage.FenceEvidence, reason *pb.ErrorDetail) (*storage.StatusRecord, error) {
	var r storage.StatusRecord
	if err := decodeRecord(ctx, prior, &r); err != nil {
		return nil, codecError(ctx, errors.CatStorage, errors.TypeCorruptMetadata, err)
	}
	if r.ExecutionMode != storage.ExecutionMode_EXECUTION_MODE_PUBLICATION || r.GetActiveAttempt() != 1 || len(r.Attempts) != 1 ||
		r.Attempts[0].Phase != storage.AttemptPhase_ATTEMPT_PHASE_NEW {
		return nil, unsupported(ctx, "terminal projection requires the first NEW publication")
	}
	if r.Revision == math.MaxUint64 {
		return nil, corrupt(ctx, "transaction %s's status revision is exhausted", r.TransactionId)
	}
	if f.GetObservedAt() == nil || reason == nil {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("terminal projection requires a dated fence and stop reason"))
	}
	st := status{tx: model.TransactionID(r.TransactionId), record: &r}
	a := r.Attempts[0]
	st.finish(a, storage.AttemptOutcome_ATTEMPT_OUTCOME_DEFINITIVELY_UNCOMMITTED, f.ObservedAt.AsTime())
	a.FenceEvidence, a.Reason = f, reason
	r.Revision++
	return &r, nil
}
