package catalog

import (
	"testing"
	"time"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// inspectedRoot exposes a real provider record and notifies the fixture whenever the encoder inspects it.
type inspectedRoot struct {
	root    dispatch.ScopeCells
	inspect func()
}

// ProtoReflect returns the underlying message after notifying the fixture that encoding work has begun.
func (r *inspectedRoot) ProtoReflect() protoreflect.Message {
	r.inspect()
	return r.root.ProtoReflect()
}

// providerReply runs a fixture action after the backend has decided the write but before Put returns.
type providerReply struct {
	blob.Store
	after func()
}

// Put preserves the backend's own result, even if the caller's context ends before receiving it.
func (s providerReply) Put(ctx context.Context, args blob.PutArgs) (blob.WriteResult, error) {
	out, err := s.Store.Put(ctx, args)
	s.after()
	return out, err
}

// TestProviderWriteCancellation distinguishes cancellation before encoding, before Put, and after dispatch.
// Once Put starts, the caller must use the write's outcome, not infer an abort from its context.
func TestProviderWriteCancellation(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name            string
		phase           string
		reply           heOutcome
		wantErr         errors.Type
		inspected, sent bool
	}{
		{"Error: ended before encoding", "entry", heApplied, errors.TypeCanceled, false, false},
		{"Error: deadline before encoding", "deadline", heApplied, errors.TypeDeadlineExceeded, false, false},
		{"Error: ended during marshal after sizing", "encode", heApplied, errors.TypeCanceled, true, false},
		{"Success: cancellation inside acknowledged replacement", "put", heApplied, 0, true, true},
		{"Error: lost acknowledgement despite cancellation", "put", heLostReply, errors.TypeIndeterminateCommit, true, true},
	}
	for _, test := range tests {
		var ctx context.Context
		var cancel context.CancelFunc
		if test.phase == "deadline" {
			ctx, cancel = context.WithDeadline(t.Context(), time.Unix(1, 0))
		} else {
			ctx, cancel = context.WithCancel(t.Context())
		}
		s := &heStore{hpStore: &hpStore{objects: map[string]hpObject{}}, root: "provider", outcome: test.reply}
		s.set(s.root, []byte("prior"))
		prior := s.objects[s.root].tag
		calls := 0
		r := &inspectedRoot{inspect: func() {
			calls++
			if test.phase == "encode" && calls == 2 {
				cancel()
			}
		}}
		r.root.FormatVersion = 1
		if test.phase == "entry" {
			cancel()
		}
		var store blob.Store = s
		if test.phase == "put" {
			store = providerReply{s, cancel}
		}
		err := writeProviderRecord(ctx, store, s.root, prior, r)
		ended := ctx.Err()
		cancel()
		if (err != nil) != (test.wantErr != 0) || err != nil && kindOf(err) != test.wantErr ||
			errors.Is(err, errors.ErrPermanent) || !test.sent && (ended == nil || !errors.Is(err, ended)) ||
			(calls != 0) != test.inspected || test.phase == "encode" && calls != 2 || (s.rootPuts == 1) != test.sent || s.rootPuts > 1 || (s.objects[s.root].tag != prior) != test.sent {
			t.Errorf("%s: inspections %d (want inspected %t), puts %d (want sent %t), version %s, want type %v: %v",
				test.name, calls, test.inspected, s.rootPuts, test.sent, s.objects[s.root].tag, test.wantErr, err)
		}
	}
}
