// Package readreceipt checks the envelope of a single retained unary query result.
package readreceipt

import (
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// Snapshot reads the snapshot ID from a known, identified read completion with exactly one unexpired result slot.
// It does not inspect the batch, confirm an idempotency key or authorize a read. Callers must keep reply unchanged
// and validate the batch before using it.
func Snapshot(ctx context.Context, reply *pb.ExecuteTransactionResponse) (model.SnapshotID, error) {
	r := reply.GetResult()
	completion, ok := r.GetState().(*pb.ExecutionResult_ReadComplete)
	if !ok || completion == nil || completion.ReadComplete == nil || r.ResultExpired || len(r.Results) != 1 {
		return model.SnapshotID{}, errors.ErrInvalidArgument(ctx, errors.New("expected a completed read with one retained batch"))
	}
	if len(reply.ProtoReflect().GetUnknown()) != 0 || len(r.ProtoReflect().GetUnknown()) != 0 ||
		len(completion.ReadComplete.ProtoReflect().GetUnknown()) != 0 {
		return model.SnapshotID{}, errors.ErrInvalidArgument(ctx, errors.New("unknown fields in completed read receipt"))
	}
	if !model.TransactionID(r.TransactionId).Valid() || r.AttemptId == 0 {
		return model.SnapshotID{}, errors.ErrInvalidArgument(ctx, errors.New("completed read lacks a valid transaction or attempt"))
	}
	return model.ParseSnapshotID(ctx, completion.ReadComplete.SnapshotId)
}
