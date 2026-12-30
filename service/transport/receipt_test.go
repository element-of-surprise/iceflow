package transport

import (
	"testing"
	"time"
	"uuid"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
	"google.golang.org/protobuf/proto"
)

// TestReceipt checks every decided wire outcome, pending before attempt allocation, privately owned row copies
// and fail-closed handling when an application error, a batch count mismatch or an inconsistent state would expose rows.
func TestReceipt(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	const tx = "0000000000000000000000000000000000000000000000000000000000000000"
	id := model.SnapshotID(uuid.New())
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	raw := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "item", Type: typ}}}}
	batch, err := model.FreezeBatch(ctx, raw)
	if err != nil {
		t.Fatal(err)
	}
	batches := immutable.NewSlice([]model.Batch{batch})
	var pending, read model.ExecutionResult
	pending.SetPending(model.Pending{})
	read.SetReadComplete(model.ReadComplete{Snapshot: id, Result: model.ObjectRef{Location: "private"}})
	pub := func(v model.TransactionResult) model.ExecutionResult {
		var state model.ExecutionResult
		state.SetPublicationComplete(model.PublicationComplete{Outcome: v})
		return state
	}
	var committed, genesis, rejected, conflicted, unknown model.TransactionResult
	committed.SetCommitted(model.Committed{Snapshot: id, Sequence: 19})
	genesis.SetCommitted(model.Committed{Snapshot: id})
	rejected.SetUncommitted(model.Uncommitted{Reason: pb.ErrorKind_ERROR_KIND_CANCELED})
	conflicted.SetConflicted(model.Conflicted{Current: id})
	unknown.SetIndeterminate(model.Indeterminate{})
	tests := []struct {
		name          string
		state         model.ExecutionResult
		attempt       model.AttemptID
		rows, expired bool
		want          *pb.ExecutionResult
	}{
		{"Success: pending without an attempt", pending, 0, false, false, &pb.ExecutionResult{State: &pb.ExecutionResult_Pending{Pending: &pb.Pending{}}}},
		{"Success: read with rows", read, 1, true, false, &pb.ExecutionResult{State: &pb.ExecutionResult_ReadComplete{ReadComplete: &pb.ReadComplete{SnapshotId: id.String()}}}},
		{"Success: expired commit", pub(committed), 3, false, true, &pb.ExecutionResult{State: &pb.ExecutionResult_Publication{Publication: &pb.PublicationOutcome{Outcome: &pb.PublicationOutcome_Committed{Committed: &pb.Committed{SnapshotId: id.String(), Sequence: 19}}}}}},
		{"Success: refused publication preserves its reason", pub(rejected), 2, false, false, &pb.ExecutionResult{State: &pb.ExecutionResult_Publication{Publication: &pb.PublicationOutcome{Outcome: &pb.PublicationOutcome_DefinitivelyUncommitted{DefinitivelyUncommitted: &pb.Uncommitted{Reason: &pb.ErrorDetail{Kind: pb.ErrorKind_ERROR_KIND_CANCELED}}}}}}},
		{"Success: conflict names observed snapshot", pub(conflicted), 1, false, false, &pb.ExecutionResult{State: &pb.ExecutionResult_Publication{Publication: &pb.PublicationOutcome{Outcome: &pb.PublicationOutcome_Conflicted{Conflicted: &pb.Conflicted{CurrentSnapshotId: id.String()}}}}}},
		{"Error: unset state", model.ExecutionResult{}, 1, false, false, nil},
		{"Error: transaction cannot have published genesis", pub(genesis), 1, true, false, nil},
		{"Error: indeterminate is not a completed publication", pub(unknown), 1, false, false, nil},
		{"Error: pending cannot carry rows", pending, 1, true, false, nil},
		{"Error: pending cannot have expired rows", pending, 0, false, true, nil},
		{"Error: rejected publication cannot have expired rows", pub(rejected), 1, false, true, nil},
		{"Error: conflict cannot have expired rows", pub(conflicted), 1, false, true, nil},
		{"Error: expired result cannot carry rows", read, 1, true, true, nil},
	}
	for _, test := range tests {
		input := model.Receipt{Transaction: tx, Attempt: test.attempt, State: test.state, Expired: test.expired}
		if test.rows {
			input.Results = batches
		}
		got, err := receipt(ctx, input, nil)
		if test.want == nil {
			if got != nil || err == nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INTERNAL {
				t.Errorf("%s: got %v, %v", test.name, got, err)
			}
			continue
		}
		test.want.TransactionId, test.want.AttemptId, test.want.ResultExpired = tx, uint64(test.attempt), test.expired
		if test.rows {
			test.want.Results = []*pb.Batch{raw}
		}
		if err != nil || !proto.Equal(got, test.want) {
			t.Fatalf("%s: got %v, %v; want %v", test.name, got, err, test.want)
		}
		if test.rows {
			got.Results[0].Schema.Columns[0].Label = "changed"
			if !proto.Equal(input.Results.Get(0).Wire(), raw) {
				t.Fatalf("%s: wire result changed the frozen batch", test.name)
			}
		}
	}
	before := errors.New("lookup refused")
	for _, test := range []struct {
		name    string
		mode    model.ExecutionMode
		state   model.ExecutionResult
		wantErr bool
	}{
		{"Success: read command completed", model.ModeReadOnly, read, false},
		{"Success: publication command committed", model.ModePublication, pub(committed), false},
		{"Success: pending read", model.ModeReadOnly, pending, false},
		{"Success: pending write", model.ModePublication, pending, false},
		{"Error: read command returned committed write", model.ModeReadOnly, pub(committed), true},
		{"Error: publication command returned completed read", model.ModePublication, read, true},
	} {
		input := model.Receipt{Transaction: tx, Attempt: 1, State: test.state}
		got, err := commandReceipt(ctx, test.mode, 0, input, nil)
		if (err != nil) != test.wantErr || (got == nil) != test.wantErr {
			t.Errorf("%s: got %v, %v", test.name, got, err)
		}
	}
	if got, err := commandReceipt(ctx, model.ModePublication, 0, model.Receipt{State: read}, before); got != nil || err != before {
		t.Fatal("command mismatch replaced the application failure", got, err)
	}
	withRows := model.Receipt{Transaction: tx, Attempt: 1, State: read, Results: batches}
	for _, test := range []struct {
		name               string
		mode               model.ExecutionMode
		state              model.ExecutionResult
		projections, count int
		expired, wantErr   bool
	}{
		{"Success: requested read batches", model.ModeReadOnly, read, 2, 2, false, false},
		{"Success: requested publication batch", model.ModePublication, pub(committed), 1, 1, false, false},
		{"Success: expired projection has no batch", model.ModeReadOnly, read, 1, 0, true, false},
		{"Success: pending read has no batch yet", model.ModeReadOnly, pending, 1, 0, false, false},
		{"Success: conflicted publication has no projected results", model.ModePublication, pub(conflicted), 2, 0, false, false},
		{"Error: read without projections returned a batch", model.ModeReadOnly, read, 0, 1, false, true},
		{"Error: row-free publication returned a batch", model.ModePublication, pub(committed), 0, 1, false, true},
		{"Error: second batch was not requested", model.ModeReadOnly, read, 1, 2, false, true},
		{"Error: commit omitted second requested batch", model.ModePublication, pub(committed), 2, 1, false, true},
	} {
		input := withRows
		input.State, input.Expired = test.state, test.expired
		var results []model.Batch
		for range test.count {
			results = append(results, batch)
		}
		input.Results = immutable.NewSlice(results)
		got, err := commandReceipt(ctx, test.mode, test.projections, input, nil)
		if test.wantErr {
			if got != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INTERNAL {
				t.Errorf("%s: got %v, %v", test.name, got, err)
			}
		} else if err != nil || len(got.GetResults()) != test.count || test.count != 0 && !proto.Equal(got.Results[0], raw) {
			t.Errorf("%s: got %v, %v", test.name, got, err)
		}
	}
	if got, err := checkedReceipt(ctx, true, withRows, before); got != nil || err != before {
		t.Fatalf("failed lookup returned %v, %v", got, err)
	}
	if got, err := checkedReceipt(ctx, true, withRows, nil); got != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INTERNAL {
		t.Fatal("outcome-only lookup must withhold the entire response if it contains batches", got, err)
	}
	if got, err := checkedReceipt(ctx, false, withRows, nil); err != nil || len(got.GetResults()) != 1 {
		t.Fatal("ordinary lookup lost its authorized batch", got, err)
	}
	stopped, stop := context.WithCancel(ctx)
	stop()
	expired, cancel := context.WithDeadline(ctx, time.Now().Add(-time.Second))
	defer cancel()
	for _, test := range []struct {
		name string
		ctx  context.Context
		kind pb.ErrorKind
	}{
		{"Error: canceled row delivery", stopped, pb.ErrorKind_ERROR_KIND_CANCELED},
		{"Error: expired row delivery", expired, pb.ErrorKind_ERROR_KIND_DEADLINE_EXCEEDED},
	} {
		got, err := checkedReceipt(test.ctx, false, withRows, nil)
		if got != nil || errors.Details(err).GetKind() != test.kind || !errors.Is(err, test.ctx.Err()) {
			t.Errorf("%s: got %v, %v", test.name, got, err)
		}
	}
	if got, err := receipt(stopped, model.Receipt{Transaction: tx, Attempt: 1, State: pub(committed)}, nil); err != nil || got.GetPublication().GetCommitted() == nil {
		t.Fatal("delivery cancellation discarded a row-free decided outcome", got, err)
	}
	withRows.Transaction = "not-a-digest"
	if got, err := checkedReceipt(ctx, false, withRows, nil); got != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INTERNAL {
		t.Fatal("ordinary lookup returned rows under an invalid transaction identity", got, err)
	}
}
