package cluster

import (
	"bytes"
	"io"
	"slices"
	"testing"
	"time"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/raft"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
	"github.com/lni/dragonboat/v3"
	"github.com/lni/dragonboat/v3/client"
	sm "github.com/lni/dragonboat/v3/statemachine"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// The classifications of the client's context and transport failures.
var (
	canceledDetail    = detail(errors.CatRequest, errors.TypeCanceled, false)
	deadlineDetail    = detail(errors.CatRequest, errors.TypeDeadlineExceeded, false)
	unavailableDetail = detail(errors.CatResource, errors.TypeTemporaryUnavailable, false)
)

const (
	// hostShard is the shard the fake host serves.
	hostShard = 5
	// callBound is the deadline of a test's call that should complete.
	callBound = 10 * time.Second
	// lapse is the deadline of a call whose host waits it out; the client checks it long before it passes.
	lapse = 200 * time.Millisecond
)

// TestNewRaftClient checks host and route presence without making a host call.
func TestNewRaftClient(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		noHost     bool
		nilPointer bool
		shard      uint64
		generation model.GenerationID
		wantErr    bool
	}{
		{name: "Success: a host, shard and generation", shard: hostShard, generation: generation1},
		{name: "Error: no host", noHost: true, shard: hostShard, generation: generation1, wantErr: true},
		{name: "Error: typed nil host", nilPointer: true, shard: hostShard, generation: generation1, wantErr: true},
		{name: "Error: shard zero", generation: generation1, wantErr: true},
		{name: "Error: the nil generation", shard: hostShard, wantErr: true},
	}
	for _, test := range tests {
		h := &fakeHost{adapter: newAdapter(t)}
		var rh raftHost = h
		if test.noHost {
			rh = nil
		} else if test.nilPointer {
			rh = (*fakeHost)(nil)
		}
		c, err := newRaftClient(t.Context(), rh, test.shard, test.generation)
		switch {
		case (err != nil) != test.wantErr:
			t.Errorf("TestNewRaftClient(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		case (c == nil) != test.wantErr:
			t.Errorf("TestNewRaftClient(%s): got client %+v with err %v", test.name, c, err)
		}
		if h.sessions != 0 || h.proposals != 0 || h.reads != 0 {
			t.Errorf("TestNewRaftClient(%s): called the host %d, %d and %d times, want never", test.name, h.sessions, h.proposals, h.reads)
		}
	}
}

func TestRaftClientPropose(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// at is the stage the host's adapter holds.
		at  func(*testing.T) *machine
		cmd func(*testing.T) []byte
		// call is how the test calls the client.
		call call
		// respond is the host's answer; the adapter's Update when nil.
		respond func(*stateMachine, []byte) (sm.Result, error)
		// want is the stage the adapter reaches, which a read after the proposal must return.
		want func(*testing.T) *machine
		// proposals is how many proposals the client must make: one, or none for a call it refuses itself.
		proposals int
		// detail is the classification of the error when wantErr is set, and cause, when set, an error it must wrap.
		detail  *pb.ErrorDetail
		cause   error
		wantErr bool
	}{
		{name: "Success: proposing", at: active, cmd: encode(proposing(planned)), want: pending, proposals: 1},
		{
			name:      "Success: a command of as many bytes as the codec bounds",
			at:        active,
			cmd:       padded(proposing(planned), maxRaftBytes),
			want:      pending,
			proposals: 1,
		},
		{
			// The adapter's result is the outcome although the caller cancels before the call returns.
			name:      "Success: canceled after the result",
			at:        active,
			cmd:       encode(proposing(planned)),
			call:      canceling,
			want:      pending,
			proposals: 1,
		},
		{
			name:      "Error: the adapter's typed rejection",
			at:        rejected,
			cmd:       encode(proposing(planned)),
			want:      rejected,
			proposals: 1,
			detail:    refusedDetail,
			wantErr:   true,
		},
		{
			name:      "Error: a result of an unknown status",
			at:        active,
			cmd:       encode(proposing(planned)),
			respond:   reporting(sm.Result{Value: 7}),
			want:      active,
			proposals: 1,
			detail:    internalDetail,
			wantErr:   true,
		},
		{
			// The adapter applied the command, but the call reports a timeout alongside its applied result; only the
			// read after it shows what happened.
			name:      "Error: a timeout with an applied result",
			at:        active,
			cmd:       encode(proposing(planned)),
			respond:   appliedWith(dragonboat.ErrTimeout),
			want:      pending,
			proposals: 1,
			detail:    unavailableDetail,
			cause:     dragonboat.ErrTimeout,
			wantErr:   true,
		},
		{
			name:      "Error: the deadline passes after the command applied",
			at:        active,
			cmd:       encode(proposing(planned)),
			call:      lapsing,
			respond:   appliedWith(dragonboat.ErrTimeout),
			want:      pending,
			proposals: 1,
			detail:    deadlineDetail,
			cause:     dragonboat.ErrTimeout,
			wantErr:   true,
		},
		{
			name:      "Error: canceled during the call",
			at:        active,
			cmd:       encode(proposing(planned)),
			call:      canceling,
			respond:   failing(dragonboat.ErrCanceled),
			want:      active,
			proposals: 1,
			detail:    canceledDetail,
			cause:     dragonboat.ErrCanceled,
			wantErr:   true,
		},
		{
			name:      "Error: a shard not ready",
			at:        active,
			cmd:       encode(proposing(planned)),
			respond:   failing(dragonboat.ErrClusterNotReady),
			want:      active,
			proposals: 1,
			detail:    unavailableDetail,
			cause:     dragonboat.ErrClusterNotReady,
			wantErr:   true,
		},
		{
			name:      "Error: a shard the host does not run",
			at:        active,
			cmd:       encode(proposing(planned)),
			respond:   failing(dragonboat.ErrClusterNotFound),
			want:      active,
			proposals: 1,
			detail:    unavailableDetail,
			cause:     dragonboat.ErrClusterNotFound,
			wantErr:   true,
		},
		{
			name:      "Error: a deadline too near to wait on",
			at:        active,
			cmd:       encode(proposing(planned)),
			respond:   failing(dragonboat.ErrTimeoutTooSmall),
			want:      active,
			proposals: 1,
			detail:    deadlineDetail,
			cause:     dragonboat.ErrTimeoutTooSmall,
			wantErr:   true,
		},
		{
			name:      "Error: an unknown error",
			at:        active,
			cmd:       encode(proposing(planned)),
			respond:   failing(dragonboat.ErrInvalidOperation),
			want:      active,
			proposals: 1,
			detail:    internalDetail,
			cause:     dragonboat.ErrInvalidOperation,
			wantErr:   true,
		},
		{name: "Error: not protobuf", at: active, cmd: bytesOf([]byte{0xff}), want: active, detail: invalidDetail, wantErr: true},
		{
			name:    "Error: another generation",
			at:      active,
			cmd:     changed(proposing(planned), func(c *raft.Command) { c.GenerationUuid = generation2.String() }),
			want:    active,
			detail:  refusedDetail,
			wantErr: true,
		},
		{
			name:    "Error: more bytes than the codec bounds",
			at:      active,
			cmd:     padded(proposing(planned), maxRaftBytes+1),
			want:    active,
			detail:  invalidDetail,
			wantErr: true,
		},
		{name: "Error: no deadline", at: active, cmd: encode(proposing(planned)), call: undated, want: active, detail: invalidDetail, wantErr: true},
		{
			name:    "Error: canceled before the call",
			at:      active,
			cmd:     encode(proposing(planned)),
			call:    canceled,
			want:    active,
			detail:  canceledDetail,
			cause:   context.Canceled,
			wantErr: true,
		},
		{
			name:    "Error: a deadline already passed",
			at:      active,
			cmd:     encode(proposing(planned)),
			call:    expired,
			want:    active,
			detail:  deadlineDetail,
			cause:   context.DeadlineExceeded,
			wantErr: true,
		},
	}
	for _, test := range tests {
		h := &fakeHost{adapter: adapterOf(t, test.at(t)), respond: test.respond}
		c := clientOf(t, h)
		cmd := test.cmd(t)
		ctx, cancel := contextOf(t, test.call)
		h.prepare(test.call, cancel)
		// The caller changes its command during the call, so the host applies only the client's own copy.
		h.during = func() { clear(cmd) }
		err := c.propose(ctx, cmd)
		cancel()
		switch {
		case (err != nil) != test.wantErr:
			t.Errorf("TestRaftClientPropose(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		// errors.ToStatus sends this classification to callers, retry loops stop on errors.ErrPermanent, and
		// TestRaftOwnership's noQuorum finds Dragonboat's sentinel in the cause.
		case err != nil && (!proto.Equal(errors.Details(err), test.detail) || test.cause != nil && !errors.Is(err, test.cause)):
			t.Errorf("TestRaftClientPropose(%s): got %v (%v), want %v wrapping %v", test.name, errors.Details(err), err, test.detail, test.cause)
		}
		// One proposal with the caller's own context, or none, never retried nor followed by a read.
		if h.sessions != test.proposals || h.proposals != test.proposals || h.reads != 0 || h.misrouted || h.proposals != 0 && h.ctx != ctx {
			t.Errorf("TestRaftClientPropose(%s): got %d sessions, %d proposals and %d reads, misrouted %t, want %d proposals with the "+
				"caller's context", test.name, h.sessions, h.proposals, h.reads, h.misrouted, test.proposals)
		}

		// A read after the proposal returns what the adapter actually applied, whatever the proposal's outcome.
		h.during = nil
		ctx, cancel = contextOf(t, dated)
		h.prepare(dated, cancel)
		m, err := c.read(ctx)
		cancel()
		if err != nil {
			t.Errorf("TestRaftClientPropose(%s): read: %v", test.name, err)
			continue
		}
		if got, want := stateOf(m), stateOf(test.want(t)); got != want {
			t.Errorf("TestRaftClientPropose(%s): got %s, want %s", test.name, got, want)
		}
		if h.proposals != test.proposals || h.reads != 1 {
			t.Errorf("TestRaftClientPropose(%s): read: got %d proposals and %d reads, want %d and 1", test.name, h.proposals, h.reads,
				test.proposals)
		}
	}
}

func TestRaftClientRead(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// at is the stage the host's adapter holds; inactive when nil.
		at func(*testing.T) *machine
		// call is how the test calls the client.
		call call
		// serve is the host's answer; the adapter's Lookup when nil.
		serve func(*testing.T) (any, error)
		// want is the stage the read returns.
		want func(*testing.T) *machine
		// reads is how many reads the client must make: one, or none for a call it refuses itself.
		reads int
		// detail is the classification of the error when wantErr is set, and cause, when set, an error it must wrap.
		detail  *pb.ErrorDetail
		cause   error
		wantErr bool
	}{
		{name: "Success: an inactive state", at: inactive, want: inactive, reads: 1},
		{name: "Success: an active state", at: active, want: active, reads: 1},
		{name: "Success: a pending proposal", at: pending, want: pending, reads: 1},
		{name: "Success: an activated proposal", at: activated, want: activated, reads: 1},
		{name: "Success: an activated proposal with the next one pending", at: repending, want: repending, reads: 1},
		{name: "Success: a retired revision", at: rejected, want: rejected, reads: 1},
		{name: "Success: a state of as many bytes as the codec bounds", serve: paddedState(pending, maxRaftBytes), want: pending, reads: 1},
		{
			name:    "Error: more bytes than the codec bounds",
			serve:   paddedState(pending, maxRaftBytes+1),
			reads:   1,
			detail:  internalDetail,
			wantErr: true,
		},
		{
			name:    "Error: a byte slice, not an immutable one",
			serve:   func(t *testing.T) (any, error) { return encoded(t, pending(t)), nil },
			reads:   1,
			detail:  internalDetail,
			wantErr: true,
		},
		{name: "Error: no answer", serve: served(nil, nil), reads: 1, detail: internalDetail, wantErr: true},
		{name: "Error: not protobuf", serve: served(immutable.NewSlice([]byte{0xff}), nil), reads: 1, detail: internalDetail, wantErr: true},
		{
			name:    "Error: another generation",
			serve:   imageOf(snapshotOf(func(t *testing.T) []byte { return encoded(t, &machine{generation: generation2}) })),
			reads:   1,
			detail:  internalDetail,
			wantErr: true,
		},
		{
			name:    "Error: a state the core does not reach",
			serve:   imageOf(altered(activated, func(s *raft.Snapshot) { s.GetState().Revision = 0 })),
			reads:   1,
			detail:  internalDetail,
			wantErr: true,
		},
		{
			name: "Error: a valid state with an error",
			serve: func(t *testing.T) (any, error) {
				return immutable.NewSlice(encoded(t, pending(t))), dragonboat.ErrClusterNotReady
			},
			reads:   1,
			detail:  unavailableDetail,
			cause:   dragonboat.ErrClusterNotReady,
			wantErr: true,
		},
		{
			name:    "Error: the deadline passes",
			call:    lapsing,
			serve:   served(nil, dragonboat.ErrTimeout),
			reads:   1,
			detail:  deadlineDetail,
			cause:   dragonboat.ErrTimeout,
			wantErr: true,
		},
		{
			name:    "Error: an unknown error",
			serve:   served(nil, dragonboat.ErrInvalidOperation),
			reads:   1,
			detail:  internalDetail,
			cause:   dragonboat.ErrInvalidOperation,
			wantErr: true,
		},
		{name: "Error: no deadline", at: pending, call: undated, detail: invalidDetail, wantErr: true},
		{name: "Error: canceled before the call", at: pending, call: canceled, detail: canceledDetail, cause: context.Canceled, wantErr: true},
	}
	for _, test := range tests {
		at := inactive
		if test.at != nil {
			at = test.at
		}
		h := &fakeHost{adapter: adapterOf(t, at(t))}
		if test.serve != nil {
			v, err := test.serve(t)
			h.serve = func() (any, error) { return v, err }
		}
		c := clientOf(t, h)
		before, snapshot := stateOf(h.adapter.machine), slices.Clone(h.adapter.snapshot)
		ctx, cancel := contextOf(t, test.call)
		h.prepare(test.call, cancel)
		m, err := c.read(ctx)
		cancel()
		switch {
		case (err != nil) != test.wantErr:
			t.Errorf("TestRaftClientRead(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		// errors.ToStatus sends this classification to callers, retry loops stop on errors.ErrPermanent, and
		// TestRaftOwnership's noQuorum finds Dragonboat's sentinel in the cause.
		case err != nil && (!proto.Equal(errors.Details(err), test.detail) || test.cause != nil && !errors.Is(err, test.cause)):
			t.Errorf("TestRaftClientRead(%s): got %v (%v), want %v wrapping %v", test.name, errors.Details(err), err, test.detail, test.cause)
		case err != nil && m != nil:
			t.Errorf("TestRaftClientRead(%s): got state %s with err %v", test.name, stateOf(m), err)
		case err == nil && stateOf(m) != stateOf(test.want(t)):
			t.Errorf("TestRaftClientRead(%s): got %s, want %s", test.name, stateOf(m), stateOf(test.want(t)))
		}
		// One read with the caller's own context, or none, never retried nor answered locally.
		if h.reads != test.reads || h.sessions != 0 || h.proposals != 0 || h.misrouted || h.reads != 0 && h.ctx != ctx {
			t.Errorf("TestRaftClientRead(%s): got %d reads, %d sessions and %d proposals, misrouted %t, want %d reads with the caller's "+
				"context", test.name, h.reads, h.sessions, h.proposals, h.misrouted, test.reads)
		}
		if stateOf(h.adapter.machine) != before || !bytes.Equal(h.adapter.snapshot, snapshot) {
			t.Errorf("TestRaftClientRead(%s): the read changed the adapter to %s", test.name, stateOf(h.adapter.machine))
		}
	}
}

// TestRaftClientOwnership reads a pending adapter's state and applies the pending proposal's publication to it, which
// changes neither the adapter nor a later read. It then reads the state while the adapter applies that publication
// after serving the read and before the client copies it, which leaves the served state intact, and reads a state
// from bytes the host changes once the read returns, which the state keeps.
func TestRaftClientOwnership(t *testing.T) {
	t.Parallel()

	h := &fakeHost{adapter: adapterOf(t, pending(t))}
	c := clientOf(t, h)
	snapshot := slices.Clone(h.adapter.snapshot)
	ctx, cancel := contextOf(t, dated)
	defer cancel()

	first, err := c.read(ctx)
	if err != nil {
		t.Fatalf("TestRaftClientOwnership: read: %v", err)
	}
	if err := first.activatePending(ctx, *first.pending, pub); err != nil {
		t.Fatalf("TestRaftClientOwnership: activatePending on the first state: %v", err)
	}
	second, err := c.read(ctx)
	if err != nil {
		t.Fatalf("TestRaftClientOwnership: read: %v", err)
	}
	if got, want := stateOf(first), stateOf(activated(t)); got != want {
		t.Errorf("TestRaftClientOwnership: the first state: got %s, want %s", got, want)
	}
	if got, want := stateOf(second), stateOf(pending(t)); got != want {
		t.Errorf("TestRaftClientOwnership: the second state: got %s, want %s", got, want)
	}
	if stateOf(h.adapter.machine) != stateOf(pending(t)) || !bytes.Equal(h.adapter.snapshot, snapshot) {
		t.Errorf("TestRaftClientOwnership: the adapter changed to %s", stateOf(h.adapter.machine))
	}

	cmd := encode(publishing(planned, pub))(t)
	var r sm.Result
	var halt error
	h.during = func() { r, halt = h.adapter.Update(cmd) }
	third, err := c.read(ctx)
	h.during = nil
	switch {
	case err != nil:
		t.Fatalf("TestRaftClientOwnership: read: %v", err)
	case halt != nil || resultError(ctx, r) != nil:
		t.Fatalf("TestRaftClientOwnership: Update: got %+v, %v", r, halt)
	}
	if got, want := stateOf(third), stateOf(pending(t)); got != want {
		t.Errorf("TestRaftClientOwnership: the state served before the adapter applied the publication: got %s, want %s", got, want)
	}
	if got, want := stateOf(h.adapter.machine), stateOf(activated(t)); got != want {
		t.Errorf("TestRaftClientOwnership: the adapter after the publication: got %s, want %s", got, want)
	}

	data := encoded(t, repending(t))
	h.serve = func() (any, error) { return immutable.NewSlice(data), nil }
	fourth, err := c.read(ctx)
	clear(data)
	if err != nil {
		t.Fatalf("TestRaftClientOwnership: read: %v", err)
	}
	if got, want := stateOf(fourth), stateOf(repending(t)); got != want {
		t.Errorf("TestRaftClientOwnership: the state read from changed bytes: got %s, want %s", got, want)
	}
}

// call is how a test calls the client.
type call int

const (
	// dated calls with a deadline of callBound.
	dated call = iota
	// undated calls without a deadline.
	undated
	// canceled calls with a context canceled before the call.
	canceled
	// expired calls with a deadline already passed.
	expired
	// lapsing calls with a deadline of lapse, which the host waits out before it returns.
	lapsing
	// canceling calls with a deadline of callBound and has the host cancel the context just before it returns.
	canceling
)

// callerKey keys the value the context of every test call carries.
type callerKey struct{}

// contextOf returns the context of a test call made as c, carrying a value, and the function that cancels it.
func contextOf(t *testing.T, c call) (context.Context, context.CancelFunc) {
	ctx := context.WithValue(t.Context(), callerKey{}, t.Name())
	switch c {
	case undated:
		return context.WithCancel(ctx)
	case expired:
		return context.WithTimeout(ctx, -time.Second)
	case lapsing:
		return context.WithTimeout(ctx, lapse)
	}
	ctx, cancel := context.WithTimeout(ctx, callBound)
	if c == canceled {
		cancel()
	}
	return ctx, cancel
}

// clientOf returns a client of h for hostShard in generation 1.
func clientOf(t *testing.T, h *fakeHost) *raftClient {
	c, err := newRaftClient(t.Context(), h, hostShard, generation1)
	if err != nil {
		t.Fatalf("newRaftClient: %v", err)
	}
	return c
}

// fakeHost is a raftHost over a real adapter that records the calls made to it. GetNoOPSession hands out a new
// session. SyncPropose runs during and then answers with respond, or the adapter's Update when respond is nil;
// SyncRead answers with serve, or the adapter's Lookup when serve is nil, and then runs during. After answering, either
// waits for the call's context to be done when wait is set, as Dragonboat waits out a request no quorum completes, and
// then calls cancel when it is set, as a caller canceling just after the answer arrives. A call naming another shard
// or query, or a proposal with a session other than the one just handed out, sets misrouted. It starts no goroutines.
type fakeHost struct {
	adapter *stateMachine
	respond func(*stateMachine, []byte) (sm.Result, error)
	serve   func() (any, error)
	during  func()
	wait    bool
	cancel  context.CancelFunc

	sessions, proposals, reads int
	// ctx is the context of the latest SyncPropose or SyncRead.
	ctx context.Context
	// session is the latest session handed out.
	session   *client.Session
	misrouted bool
}

// prepare has h wait out or cancel a call made as c, whose context cancel cancels, and neither for any other call.
func (h *fakeHost) prepare(c call, cancel context.CancelFunc) {
	h.wait, h.cancel = c == lapsing, nil
	if c == canceling {
		h.cancel = cancel
	}
}

// GetNoOPSession implements raftHost.
func (h *fakeHost) GetNoOPSession(shard uint64) *client.Session {
	h.sessions++
	h.misrouted = h.misrouted || shard != hostShard
	h.session = &client.Session{ClusterID: shard, SeriesID: client.NoOPSeriesID}
	return h.session
}

// SyncPropose implements raftHost.
func (h *fakeHost) SyncPropose(ctx context.Context, session *client.Session, cmd []byte) (sm.Result, error) {
	h.proposals++
	h.ctx = ctx
	h.misrouted = h.misrouted || session != h.session
	if h.during != nil {
		h.during()
	}
	respond := h.respond
	if respond == nil {
		respond = (*stateMachine).Update
	}
	r, err := respond(h.adapter, cmd)
	h.end(ctx)
	return r, err
}

// SyncRead implements raftHost.
func (h *fakeHost) SyncRead(ctx context.Context, shard uint64, query any) (any, error) {
	h.reads++
	h.ctx = ctx
	h.misrouted = h.misrouted || shard != hostShard || query != any(stateQuery{})
	serve := h.serve
	if serve == nil {
		serve = func() (any, error) { return h.adapter.Lookup(query) }
	}
	v, err := serve()
	if h.during != nil {
		h.during()
	}
	h.end(ctx)
	return v, err
}

// end waits for ctx to be done when h.wait is set and then calls h.cancel when it is set.
func (h *fakeHost) end(ctx context.Context) {
	if h.wait {
		<-ctx.Done()
	}
	if h.cancel != nil {
		h.cancel()
	}
}

// appliedWith returns a host answer that applies the command to the adapter and reports err alongside its result.
func appliedWith(err error) func(*stateMachine, []byte) (sm.Result, error) {
	return func(s *stateMachine, cmd []byte) (sm.Result, error) {
		r, halt := s.Update(cmd)
		if halt != nil {
			return r, halt
		}
		return r, err
	}
}

// failing returns a host answer that applies nothing and reports err with an empty result, as Dragonboat does.
func failing(err error) func(*stateMachine, []byte) (sm.Result, error) {
	return func(*stateMachine, []byte) (sm.Result, error) { return sm.Result{}, err }
}

// reporting returns a host answer that applies nothing and reports r.
func reporting(r sm.Result) func(*stateMachine, []byte) (sm.Result, error) {
	return func(*stateMachine, []byte) (sm.Result, error) { return r, nil }
}

// served returns a host answer of v and err.
func served(v any, err error) func(*testing.T) (any, error) {
	return func(*testing.T) (any, error) { return v, err }
}

// imageOf returns a host answer of what r reads, as a stateQuery's result.
func imageOf(r func(*testing.T) io.Reader) func(*testing.T) (any, error) {
	return func(t *testing.T) (any, error) {
		data, err := io.ReadAll(r(t))
		if err != nil {
			t.Fatalf("io.ReadAll: %v", err)
		}
		return immutable.NewSlice(data), nil
	}
}

// paddedState returns a host answer of stage's snapshot as a stateQuery's result of size bytes: the snapshot is
// preceded by a State whose generation is as many 'a's as make it so. The two States merge and the stage's own
// generation comes later and replaces the 'a's, so only the size and the string payload change.
func paddedState(stage func(*testing.T) *machine, size int) func(*testing.T) (any, error) {
	return func(t *testing.T) (any, error) {
		snapshot := encoded(t, stage(t))
		// Both length prefixes take as many bytes as size does.
		n := size - len(snapshot) - protowire.SizeTag(2) - protowire.SizeTag(1) - 2*protowire.SizeVarint(uint64(size))
		state := uint64(protowire.SizeTag(1) + protowire.SizeVarint(uint64(n)) + n)
		data := protowire.AppendVarint(protowire.AppendTag(make([]byte, 0, size), 2, protowire.BytesType), state)
		data = protowire.AppendVarint(protowire.AppendTag(data, 1, protowire.BytesType), uint64(n))
		data = append(append(data, bytes.Repeat([]byte{'a'}, n)...), snapshot...)
		if len(data) != size {
			t.Fatalf("paddedState: got %d bytes, want %d", len(data), size)
		}
		return immutable.NewSlice(data), nil
	}
}
