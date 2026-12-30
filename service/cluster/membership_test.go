package cluster

import (
	"fmt"
	"maps"
	"reflect"
	"slices"
	"testing"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/lni/dragonboat/v3"
)

// TestNewMembershipReader constructs readers from valid and invalid routing, none of which calls the host.
func TestNewMembershipReader(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		noHost     bool
		nilPointer bool
		shard      uint64
		wantErr    bool
	}{
		{name: "Success: a host and shard", shard: hostShard},
		{name: "Error: no host", noHost: true, shard: hostShard, wantErr: true},
		{name: "Error: typed nil host", nilPointer: true, shard: hostShard, wantErr: true},
		{name: "Error: shard zero", wantErr: true},
	}
	for _, test := range tests {
		h := &fakeMembershipHost{reply: fullMembership()}
		var mh membershipHost = h
		if test.noHost {
			mh = nil
		} else if test.nilPointer {
			mh = (*fakeMembershipHost)(nil)
		}
		r, err := newMembershipReader(t.Context(), mh, test.shard)
		switch {
		case (err != nil) != test.wantErr:
			t.Errorf("TestNewMembershipReader(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		case (r == nil) != test.wantErr:
			t.Errorf("TestNewMembershipReader(%s): got reader %+v with err %v", test.name, r, err)
		}
		if h.calls != 0 {
			t.Errorf("TestNewMembershipReader(%s): called the host %d times, want never", test.name, h.calls)
		}
	}
}

// TestReadMembership reads the host's answers and failures, each from one call with the caller's context and the
// reader's shard, and the reader's own refusals, which make no call, and then changes every successful answer, which
// must reach nothing the host holds.
func TestReadMembership(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// call is how the test calls the reader.
		call call
		// reply returns the host's membership, which is nil when reply is, and err is the host's error.
		reply func() *dragonboat.Membership
		err   error
		// calls is how many calls the reader must make: one, or none for a call it refuses itself.
		calls   int
		wantErr bool
	}{
		{name: "Success: voters, observers, witnesses, removals and an index", reply: fullMembership, calls: 1},
		{name: "Success: nil maps and a zero index", reply: func() *dragonboat.Membership { return &dragonboat.Membership{} }, calls: 1},
		{name: "Success: empty maps and a zero index", reply: emptyMembership, calls: 1},
		{name: "Success: the caller cancels as the host answers", call: canceling, reply: fullMembership, calls: 1},
		{name: "Error: no answer", calls: 1, wantErr: true},
		{
			name:    "Error: a membership with a temporary error",
			reply:   fullMembership,
			err:     dragonboat.ErrClusterNotReady,
			calls:   1,
			wantErr: true,
		},
		{name: "Error: a membership with a timeout", reply: fullMembership, err: dragonboat.ErrTimeout, calls: 1, wantErr: true},
		{
			name:    "Error: a membership with the host not running the shard",
			reply:   fullMembership,
			err:     dragonboat.ErrClusterNotFound,
			calls:   1,
			wantErr: true,
		},
		{
			name:    "Error: a membership with an unknown error",
			reply:   fullMembership,
			err:     dragonboat.ErrInvalidOperation,
			calls:   1,
			wantErr: true,
		},
		{
			name:    "Error: a membership with Dragonboat's cancellation as the caller cancels",
			call:    canceling,
			reply:   fullMembership,
			err:     dragonboat.ErrCanceled,
			calls:   1,
			wantErr: true,
		},
		{name: "Error: no deadline", call: undated, reply: fullMembership, wantErr: true},
		{name: "Error: canceled before the call", call: canceled, reply: fullMembership, wantErr: true},
		{name: "Error: the deadline passed before the call", call: expired, reply: fullMembership, wantErr: true},
	}
	for _, test := range tests {
		h := &fakeMembershipHost{err: test.err}
		var want *dragonboat.Membership
		if test.reply != nil {
			h.reply, want = test.reply(), test.reply()
		}
		r := membershipReaderOf(t, h)
		ctx, cancel := contextOf(t, test.call)
		if test.call == canceling {
			h.cancel = cancel
		}
		m, err := r.read(ctx)
		cancel()
		// reflect.DeepEqual tells a nil map from an empty one.
		switch {
		case (err != nil) != test.wantErr:
			t.Errorf("TestReadMembership(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		case err != nil && m != nil:
			t.Errorf("TestReadMembership(%s): got membership %#v with err %v", test.name, m, err)
		case err == nil && !reflect.DeepEqual(m, want):
			t.Errorf("TestReadMembership(%s): got %#v, want %#v", test.name, m, want)
		}
		// One call with the caller's own context and the reader's shard, or none, never retried.
		if h.calls != test.calls || h.calls != 0 && (h.ctx != ctx || h.shard != hostShard) {
			t.Errorf("TestReadMembership(%s): got %d calls, the latest of shard %d, want %d with the caller's context and shard %d",
				test.name, h.calls, h.shard, test.calls, hostShard)
		}
		if m != nil {
			rewriteMembership(m, 1000)
		}
		if !reflect.DeepEqual(h.reply, want) {
			t.Errorf("TestReadMembership(%s): the read or a change to its answer changed the host's membership to %#v, want %#v",
				test.name, h.reply, want)
		}
	}
}

// TestReadMembershipOwnership reads the one membership a host keeps answering with twice, rewrites the index and every
// map of the first answer and then of the host's membership. A host failure alongside the changed membership returns
// neither an old answer nor the new one. Neither rewrite changes the second answer, and the next successful read
// observes the host's rewrite.
func TestReadMembershipOwnership(t *testing.T) {
	t.Parallel()

	rewritten := func(tag uint64) *dragonboat.Membership {
		m := fullMembership()
		rewriteMembership(m, tag)
		return m
	}
	h := &fakeMembershipHost{reply: fullMembership()}
	r := membershipReaderOf(t, h)
	ctx, cancel := contextOf(t, dated)
	defer cancel()

	first, err := r.read(ctx)
	if err != nil {
		t.Fatalf("TestReadMembershipOwnership: first read: %v", err)
	}
	second, err := r.read(ctx)
	if err != nil {
		t.Fatalf("TestReadMembershipOwnership: second read: %v", err)
	}
	rewriteMembership(first, 100)
	if want := fullMembership(); !reflect.DeepEqual(h.reply, want) || !reflect.DeepEqual(second, want) {
		t.Errorf("TestReadMembershipOwnership: after the first answer's rewrite: got host %#v and second answer %#v, want %#v",
			h.reply, second, want)
	}

	rewriteMembership(h.reply, 200)
	h.err = dragonboat.ErrClusterNotReady
	if m, err := r.read(ctx); m != nil || err == nil {
		t.Fatalf("TestReadMembershipOwnership: failed read returned %#v, %v", m, err)
	}
	if h.calls != 3 || !reflect.DeepEqual(h.reply, rewritten(200)) {
		t.Fatal("TestReadMembershipOwnership: failed read retried, skipped the host or changed its reply")
	}
	h.reply = rewritten(300)
	h.err = nil
	if want := rewritten(100); !reflect.DeepEqual(first, want) {
		t.Errorf("TestReadMembershipOwnership: after the host's rewrite: got first answer %#v, want %#v", first, want)
	}
	if want := fullMembership(); !reflect.DeepEqual(second, want) {
		t.Errorf("TestReadMembershipOwnership: after the host's rewrite: got second answer %#v, want %#v", second, want)
	}
	latest, err := r.read(ctx)
	if err != nil {
		t.Fatalf("TestReadMembershipOwnership: read after host recovery: %v", err)
	}
	if want := rewritten(300); !reflect.DeepEqual(latest, want) {
		t.Errorf("TestReadMembershipOwnership: got %#v after host recovery, want %#v", latest, want)
	}
	if h.calls != 4 {
		t.Errorf("TestReadMembershipOwnership: got %d calls, want 4", h.calls)
	}
}

// fullMembership returns a new membership with an index, two or more entries in each role and two removals.
func fullMembership() *dragonboat.Membership {
	return &dragonboat.Membership{
		ConfigChangeID: 42,
		Nodes:          map[uint64]string{1: "node-1:63001", 2: "node-2:63001", 3: "node-3:63001"},
		Observers:      map[uint64]string{4: "node-4:63001", 5: "node-5:63001"},
		Witnesses:      map[uint64]string{6: "node-6:63001", 7: "node-7:63001"},
		Removed:        map[uint64]struct{}{8: {}, 9: {}},
	}
}

// emptyMembership returns a new membership with a zero index and an empty, allocated map for each role and removals.
func emptyMembership() *dragonboat.Membership {
	return &dragonboat.Membership{
		Nodes:     map[uint64]string{},
		Observers: map[uint64]string{},
		Witnesses: map[uint64]string{},
		Removed:   map[uint64]struct{}{},
	}
}

// rewriteMembership changes m as its owner may: it advances the index by tag and, in each map that is not nil,
// overwrites the role entry with the least replica ID, deletes the entry with the greatest and adds one with ID tag.
func rewriteMembership(m *dragonboat.Membership, tag uint64) {
	m.ConfigChangeID += tag
	for _, roles := range []map[uint64]string{m.Nodes, m.Observers, m.Witnesses} {
		if len(roles) > 0 {
			ids := slices.Sorted(maps.Keys(roles))
			roles[ids[0]] = fmt.Sprintf("rewritten-%d", tag)
			delete(roles, ids[len(ids)-1])
		}
		if roles != nil {
			roles[tag] = fmt.Sprintf("added-%d", tag)
		}
	}
	if len(m.Removed) > 0 {
		delete(m.Removed, slices.Max(slices.Collect(maps.Keys(m.Removed))))
	}
	if m.Removed != nil {
		m.Removed[tag] = struct{}{}
	}
}

// membershipReaderOf returns a reader of h for hostShard.
func membershipReaderOf(t *testing.T, h *fakeMembershipHost) *membershipReader {
	t.Helper()
	r, err := newMembershipReader(t.Context(), h, hostShard)
	if err != nil {
		t.Fatalf("newMembershipReader: %v", err)
	}
	return r
}

// fakeMembershipHost is a membershipHost that records the calls made to it and answers every one with the same reply
// object and err, as a host that keeps handing out one membership would. Just before answering it calls cancel when
// that is set, as a caller canceling just as the answer arrives. It starts no goroutines and is not safe for
// concurrent use.
type fakeMembershipHost struct {
	// reply and err are the host's answer to every call.
	reply *dragonboat.Membership
	err   error
	// cancel, when set, is called just before a call returns.
	cancel context.CancelFunc

	// calls is how many calls the host received.
	calls int
	// ctx and shard are the context and shard of the latest call.
	ctx   context.Context
	shard uint64
}

// SyncGetClusterMembership implements membershipHost.
func (h *fakeMembershipHost) SyncGetClusterMembership(ctx context.Context, shard uint64) (*dragonboat.Membership, error) {
	h.calls++
	h.ctx, h.shard = ctx, shard
	if h.cancel != nil {
		h.cancel()
	}
	return h.reply, h.err
}
