package transport

import (
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// commandReceipt requires a terminal receipt to match the dispatched mode. An unexpired read or commit must carry
// exactly one batch per projection, including a typed empty batch for a zero-row result. Other outcomes carry none.
// Pending is valid in either mode, and an application error takes precedence over its receipt.
func commandReceipt(ctx context.Context, mode model.ExecutionMode, projections int, v model.Receipt, err error) (*pb.ExecutionResult, error) {
	if err != nil {
		return nil, err
	}
	available := false
	switch v.State.Type() {
	case model.ExecutionResultTypeReadComplete:
		if mode != model.ModeReadOnly {
			return nil, errors.E(ctx, errors.CatInternal, errors.TypeInternal, errors.New("publication command returned a read completion"))
		}
		available = !v.Expired
	case model.ExecutionResultTypePublicationComplete:
		if mode != model.ModePublication {
			return nil, errors.E(ctx, errors.CatInternal, errors.TypeInternal, errors.New("read command returned a publication outcome"))
		}
		outcome := v.State.PublicationComplete().Outcome
		available = !v.Expired && outcome.Type() == model.TransactionResultTypeCommitted
	}
	if available && v.Results.Len() != projections {
		return nil, errors.E(ctx, errors.CatInternal, errors.TypeInternal, errors.New("result batch count differs from requested projections"))
	}
	return receipt(ctx, v, nil)
}

// checkedReceipt refuses batches on a row-free call before copying any result to the wire.
// An application error takes precedence over inspecting its accompanying receipt.
func checkedReceipt(ctx context.Context, rowFree bool, v model.Receipt, err error) (*pb.ExecutionResult, error) {
	if err == nil && rowFree && v.Results.Len() != 0 {
		return nil, errors.E(ctx, errors.CatInternal, errors.TypeInternal, errors.New("row-free call returned result batches"))
	}
	return receipt(ctx, v, err)
}

// receipt projects a successful application receipt onto the public wire shape. Failed calls never return a partial
// receipt. Every transaction ID must be canonical. A commit must identify a non-genesis sequence.
// Only a completed read or commit can report an expired result.
// Internal object references, principals and read sets are not public, and batches are fresh copies. Cancellation
// observed before a batch copy or at row handoff withholds all batches; it does not reclassify a row-free outcome.
func receipt(ctx context.Context, v model.Receipt, err error) (*pb.ExecutionResult, error) {
	if err != nil {
		return nil, err
	}
	invalid := func(reason string) (*pb.ExecutionResult, error) {
		return nil, errors.E(ctx, errors.CatInternal, errors.TypeInternal, errors.New(reason))
	}
	if !v.Transaction.Valid() || (v.Attempt == 0 && v.State.Type() != model.ExecutionResultTypePending) {
		return invalid("transaction receipt has an invalid identity or missing terminal attempt")
	}
	out := &pb.ExecutionResult{TransactionId: string(v.Transaction), AttemptId: uint64(v.Attempt), ResultExpired: v.Expired}
	withResult := false
	switch v.State.Type() {
	case model.ExecutionResultTypePending:
		out.State = &pb.ExecutionResult_Pending{Pending: &pb.Pending{}}
	case model.ExecutionResultTypeReadComplete:
		r := v.State.ReadComplete()
		if r.Snapshot.IsZero() {
			return invalid("read completion has no snapshot")
		}
		out.State = &pb.ExecutionResult_ReadComplete{ReadComplete: &pb.ReadComplete{SnapshotId: r.Snapshot.String()}}
		withResult = true
	case model.ExecutionResultTypePublicationComplete:
		result := v.State.PublicationComplete().Outcome
		p := &pb.PublicationOutcome{}
		switch result.Type() {
		case model.TransactionResultTypeCommitted:
			c := result.Committed()
			if c.Snapshot.IsZero() {
				return invalid("committed publication has no snapshot")
			}
			if c.Sequence == 0 {
				return invalid("committed publication cannot have the genesis sequence")
			}
			p.Outcome = &pb.PublicationOutcome_Committed{Committed: &pb.Committed{SnapshotId: c.Snapshot.String(), Sequence: c.Sequence}}
			withResult = true
		case model.TransactionResultTypeUncommitted:
			reason := result.Uncommitted().Reason
			if _, ok := pb.ErrorKind_name[int32(reason)]; !ok || reason == 0 {
				return invalid("uncommitted publication has no known reason")
			}
			p.Outcome = &pb.PublicationOutcome_DefinitivelyUncommitted{DefinitivelyUncommitted: &pb.Uncommitted{Reason: &pb.ErrorDetail{Kind: reason}}}
		case model.TransactionResultTypeConflicted:
			current := result.Conflicted().Current
			if current.IsZero() {
				return invalid("conflicted publication has no current snapshot")
			}
			p.Outcome = &pb.PublicationOutcome_Conflicted{Conflicted: &pb.Conflicted{CurrentSnapshotId: current.String()}}
		default:
			return invalid("publication completion has no decided outcome")
		}
		out.State = &pb.ExecutionResult_Publication{Publication: p}
	default:
		return invalid("transaction receipt has no execution state")
	}
	if v.Expired && !withResult {
		return invalid("receipt reports an expired result for a state without a payload")
	}
	if v.Results.Len() != 0 && (!withResult || v.Expired) {
		return invalid("receipt carries rows without an available result")
	}
	for _, b := range v.Results.All() {
		if err := ctx.Err(); err != nil {
			return nil, contextError(ctx, err)
		}
		wire := b.Wire()
		if wire == nil {
			return invalid("receipt contains an unset batch")
		}
		out.Results = append(out.Results, wire)
	}
	if len(out.Results) != 0 {
		if err := ctx.Err(); err != nil {
			return nil, contextError(ctx, err)
		}
	}
	return out, nil
}
