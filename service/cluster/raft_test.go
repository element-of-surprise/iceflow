package cluster

import (
	"bytes"
	"fmt"
	"io"
	"math"
	"slices"
	"strings"
	"testing"
	"testing/iotest"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/raft"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
	"github.com/gostdlib/base/values/sizes"
	sm "github.com/lni/dragonboat/v3/statemachine"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// The classifications of the adapter's rejections and protocol failures.
var (
	invalidDetail   = detail(errors.CatRequest, errors.TypeInvalidArgument, true)
	refusedDetail   = detail(errors.CatConflict, errors.TypePreconditionFailed, true)
	unreadyDetail   = detail(errors.CatConflict, errors.TypePreconditionFailed, false)
	exhaustedDetail = detail(errors.CatResource, errors.TypeResourceExhausted, true)
	internalDetail  = detail(errors.CatInternal, errors.TypeInternal, true)

	// genesis is an empty catalog's first snapshot, whose activation is an active ownership without tables.
	genesis = snap(catalogAt(0, owned{}))
)

func TestStateMachineUpdate(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		at   func(*testing.T) *machine
		cmd  func(*testing.T) []byte
		// want is the stage the command reaches.
		want func(*testing.T) *machine
		// detail is the classification of the rejection when wantErr is set.
		detail  *pb.ErrorDetail
		wantErr bool
	}{
		{name: "Success: activating the generation", at: inactive, cmd: encode(activating(s0)), want: active},
		{name: "Success: activating an empty catalog", at: inactive, cmd: encode(activating(genesis)), want: activeFrom(genesis)},
		{name: "Success: proposing", at: active, cmd: encode(proposing(planned)), want: pending},
		{name: "Success: proposing the pending proposal again does nothing", at: pending, cmd: encode(proposing(planned)), want: pending},
		{name: "Success: activating the pending proposal", at: pending, cmd: encode(publishing(planned, pub)), want: activated},
		{
			name: "Success: replaying the latest activation keeps a newer proposal pending",
			at:   repending,
			cmd:  encode(publishing(planned, pub)),
			want: repending,
		},
		{name: "Success: an uncommitted publication rejects", at: pending, cmd: encode(rejecting(planned, uncommitted)), want: rejected},
		{
			name: "Success: a conflicted publication rejects",
			at:   pending,
			cmd: encode(rejecting(planned, outcome(func(r *model.TransactionResult) {
				r.SetConflicted(model.Conflicted{Current: snapshotID(9)})
			}))),
			want: rejected,
		},
		{name: "Success: the next revision after a rejection", at: rejected, cmd: encode(proposing(retried)), want: retrying},
		{
			name: "Success: fields in another order",
			at:   active,
			cmd: func(t *testing.T) []byte {
				c := proposing(planned)(t)
				c.Version = 0
				return protowire.AppendVarint(protowire.AppendTag(wire(t, c), 1, protowire.VarintType), raftFormat)
			},
			want: pending,
		},
		{name: "Success: a command of as many bytes as the codec bounds", at: active, cmd: padded(proposing(planned), maxRaftBytes), want: pending},
		{
			name: "Success: activating a wide catalog",
			at:   inactive,
			cmd:  encode(activating(wideAt(5, wideTables, grant(memberA, 0)))),
			want: wideActive,
		},
		{
			name:    "Error: a rejected proposal's revision is retired",
			at:      rejected,
			cmd:     encode(proposing(planned)),
			detail:  refusedDetail,
			wantErr: true,
		},
		{
			name:    "Error: another proposal while one is pending",
			at:      pending,
			cmd:     encode(proposing(func(t *testing.T) proposal { return withRevision(planned(t), 2) })),
			detail:  unreadyDetail,
			wantErr: true,
		},
		{name: "Error: proposing while inactive", at: inactive, cmd: encode(proposing(planned)), detail: unreadyDetail, wantErr: true},
		{name: "Error: activating no pending proposal", at: active, cmd: encode(publishing(planned, pub)), detail: refusedDetail, wantErr: true},
		{
			name:    "Error: another generation",
			at:      active,
			cmd:     changed(proposing(planned), func(c *raft.Command) { c.GenerationUuid = generation2.String() }),
			detail:  refusedDetail,
			wantErr: true,
		},
		{name: "Error: not protobuf", at: active, cmd: bytesOf([]byte{0xff}), detail: invalidDetail, wantErr: true},
		{
			name: "Error: an unknown field",
			at:   active,
			cmd: func(t *testing.T) []byte {
				return protowire.AppendVarint(protowire.AppendTag(encode(proposing(planned))(t), 99, protowire.VarintType), 1)
			},
			detail:  invalidDetail,
			wantErr: true,
		},
		{
			name: "Error: an unknown field in an owner",
			at:   active,
			cmd: changed(proposing(planned), func(c *raft.Command) {
				o := c.GetPropose().GetProposal().GetNext()[0].GetOwner()
				o.ProtoReflect().SetUnknown(protowire.AppendVarint(protowire.AppendTag(nil, 99, protowire.VarintType), 1))
			}),
			detail:  invalidDetail,
			wantErr: true,
		},
		{
			name: "Error: a field with the wrong wire type",
			at:   active,
			cmd: func(t *testing.T) []byte {
				return protowire.AppendString(protowire.AppendTag(encode(proposing(planned))(t), 1, protowire.BytesType), "1")
			},
			detail:  invalidDetail,
			wantErr: true,
		},
		{
			name:    "Error: another version",
			at:      active,
			cmd:     changed(proposing(planned), func(c *raft.Command) { c.Version = 2 }),
			detail:  invalidDetail,
			wantErr: true,
		},
		{
			name:    "Error: no operation",
			at:      active,
			cmd:     changed(proposing(planned), func(c *raft.Command) { c.Operation = nil }),
			detail:  invalidDetail,
			wantErr: true,
		},
		{
			name:    "Error: a generation that is not canonical text",
			at:      active,
			cmd:     changed(proposing(planned), func(c *raft.Command) { c.GenerationUuid = "{" + generation1.String() + "}" }),
			detail:  invalidDetail,
			wantErr: true,
		},
		{
			name:    "Error: owners out of table order",
			at:      active,
			cmd:     changed(proposing(planned), func(c *raft.Command) { slices.Reverse(c.GetPropose().GetProposal().GetNext()) }),
			detail:  invalidDetail,
			wantErr: true,
		},
		{
			name: "Error: an uppercase digest",
			at:   active,
			cmd: changed(proposing(planned), func(c *raft.Command) {
				r := c.GetPropose().GetProposal().GetBasisRecord()
				r.Sha256 = strings.ToUpper(r.GetSha256())
			}),
			detail:  invalidDetail,
			wantErr: true,
		},
		{
			name:    "Error: a rejection without an outcome",
			at:      pending,
			cmd:     changed(rejecting(planned, uncommitted), func(c *raft.Command) { c.GetRejectPending().Outcome = nil }),
			detail:  invalidDetail,
			wantErr: true,
		},
		{
			// Valid, ordered owners, each a TableOwner and its Owner, take the command past the ceiling with its other
			// messages; wideTables owners stay within it.
			name:    "Error: more messages than the codec bounds",
			at:      inactive,
			cmd:     encode(activating(wideAt(5, maxRaftMessages/2, grant(memberA, 0)))),
			detail:  invalidDetail,
			wantErr: true,
		},
		{name: "Error: more bytes than the codec bounds", at: active, cmd: padded(proposing(planned), maxRaftBytes+1), detail: invalidDetail, wantErr: true},
		{
			// The proposal's command fits, but the state after it holds the active and basis owners of every table.
			name: "Error: a state that cannot be snapshotted",
			at:   wideActive,
			cmd: encode(proposing(func(t *testing.T) proposal {
				return planOn(t, wideActive(t), wideAt(6, wideTables, grant(memberA, 0)), toB)
			})),
			detail:  exhaustedDetail,
			wantErr: true,
		},
	}
	for _, test := range tests {
		s := adapterOf(t, test.at(t))
		before, snapshot := stateOf(s.machine), s.snapshot
		cmd := test.cmd(t)
		r, err := s.Update(cmd)
		// The adapter must not retain the command.
		clear(cmd)
		if err != nil {
			t.Errorf("TestStateMachineUpdate(%s): Update halted the replica: %v", test.name, err)
			continue
		}
		err = resultError(t.Context(), r)
		switch {
		case (err != nil) != test.wantErr:
			t.Errorf("TestStateMachineUpdate(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		case err != nil:
			if got := errors.Details(err); !proto.Equal(got, test.detail) {
				t.Errorf("TestStateMachineUpdate(%s): got rejection %v, want %v", test.name, got, test.detail)
			}
			if stateOf(s.machine) != before || !bytes.Equal(s.snapshot, snapshot) {
				t.Errorf("TestStateMachineUpdate(%s): rejection changed the state to %s", test.name, stateOf(s.machine))
			}
		default:
			want := test.want(t)
			if got := stateOf(s.machine); got != stateOf(want) || !bytes.Equal(s.snapshot, encoded(t, want)) {
				t.Errorf("TestStateMachineUpdate(%s): got %s, want %s", test.name, got, stateOf(want))
			}
		}
	}
}

// TestStateMachineHistory applies a history with rejections and repetitions, then the same ownership history alone,
// to two adapters: each rejection leaves the replica applying later commands, and the histories end in equal
// snapshots and give equal results.
func TestStateMachineHistory(t *testing.T) {
	t.Parallel()

	long, short := newAdapter(t), newAdapter(t)
	steps := []struct {
		cmd []byte
		// want is the stage after cmd.
		want    func(*testing.T) *machine
		wantErr bool
		// both applies cmd to the short history too.
		both bool
	}{
		{cmd: encode(activating(s0))(t), want: active, both: true},
		{cmd: []byte{0xff}, want: active, wantErr: true},
		{cmd: encode(activating(s0))(t), want: active},
		{cmd: encode(proposing(planned))(t), want: pending, both: true},
		{cmd: changed(proposing(planned), func(c *raft.Command) { c.GenerationUuid = generation2.String() })(t), want: pending, wantErr: true},
		{cmd: encode(proposing(planned))(t), want: pending},
		{cmd: encode(publishing(planned, pub))(t), want: activated, both: true},
		{cmd: encode(activating(s0))(t), want: activated, wantErr: true},
		{cmd: encode(proposing(replanned))(t), want: repending, both: true},
		{cmd: encode(publishing(planned, pub))(t), want: repending},
	}
	for i, step := range steps {
		installed := long.snapshot
		r, err := long.Update(step.cmd)
		if err != nil {
			t.Fatalf("TestStateMachineHistory(step %d): Update halted the replica: %v", i, err)
		}
		if err := resultError(t.Context(), r); (err != nil) != step.wantErr {
			t.Errorf("TestStateMachineHistory(step %d): got err == %v, wantErr == %t", i, err, step.wantErr)
		}
		if got, want := stateOf(long.machine), stateOf(step.want(t)); got != want {
			t.Errorf("TestStateMachineHistory(step %d): got %s, want %s", i, got, want)
		}
		if !step.both {
			if &installed[0] != &long.snapshot[0] {
				t.Errorf("step %d replaced the installed image without changing ownership state", i)
			}
			continue
		}
		if r, err := short.Update(step.cmd); err != nil || resultError(t.Context(), r) != nil {
			t.Fatalf("TestStateMachineHistory(step %d): the short history: got %+v, %v", i, r, err)
		}
	}
	if !bytes.Equal(long.snapshot, short.snapshot) || !bytes.Equal(long.snapshot, encoded(t, repending(t))) {
		t.Errorf("TestStateMachineHistory: the histories' snapshots differ")
	}
	retired := encode(proposing(planned))(t)
	got, err := long.Update(retired)
	if err != nil {
		t.Fatalf("TestStateMachineHistory: Update halted the replica: %v", err)
	}
	want, err := short.Update(retired)
	if err != nil {
		t.Fatalf("TestStateMachineHistory: Update halted the replica: %v", err)
	}
	if got.Value != uint64(raft.Status_STATUS_REJECTED) || got.Value != want.Value || !bytes.Equal(got.Data, want.Data) {
		t.Errorf("TestStateMachineHistory: the histories' rejections differ: got %+v, want %+v", got, want)
	}
}

func TestStateMachineLookup(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		at    func(*testing.T) *machine
		query any
		// want is the owner an ownerQuery returns; a stateQuery returns the Snapshot of the stage at.
		want    model.Owner
		wantErr bool
	}{
		{name: "Success: an active owner", at: active, query: ownerQuery{table: table(2)}, want: grant(memberA, 7)},
		{name: "Success: the active owner, not the pending one", at: pending, query: ownerQuery{table: table(1)}, want: grant(memberA, 0)},
		{name: "Success: an activated owner", at: activated, query: ownerQuery{table: table(1)}, want: grant(memberB, 1)},
		{name: "Success: an inactive state", at: inactive, query: stateQuery{}},
		{name: "Success: a pending proposal's state", at: pending, query: stateQuery{}},
		{name: "Success: the state of an activated proposal with the next one pending", at: repending, query: stateQuery{}},
		{name: "Error: inactive ownership", at: inactive, query: ownerQuery{table: table(1)}, wantErr: true},
		{name: "Error: an activated empty catalog", at: activeFrom(genesis), query: ownerQuery{table: table(1)}, wantErr: true},
		{name: "Error: another query", at: active, query: table(1), wantErr: true},
	}
	for _, test := range tests {
		s := adapterOf(t, test.at(t))
		before := stateOf(s.machine)
		want := any(test.want)
		if _, ok := test.query.(stateQuery); ok {
			want = string(encoded(t, test.at(t)))
		}
		got, err := s.Lookup(test.query)
		switch {
		case (err != nil) != test.wantErr:
			t.Errorf("TestStateMachineLookup(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		case err == nil && lookedUp(got) != want:
			t.Errorf("TestStateMachineLookup(%s): got %+v, want %+v", test.name, got, want)
		}
		// Close changes nothing that Lookup reads.
		if err := s.Close(); err != nil {
			t.Errorf("TestStateMachineLookup(%s): Close: %v", test.name, err)
		}
		again, err2 := s.Lookup(test.query)
		if lookedUp(again) != lookedUp(got) || (err2 != nil) != (err != nil) || stateOf(s.machine) != before {
			t.Errorf("TestStateMachineLookup(%s): after Close got %+v, %v", test.name, again, err2)
		}
	}
}

// lookedUp returns v, a Lookup's result, in a comparable form: the bytes of a stateQuery's image as a string.
func lookedUp(v any) any {
	if image, ok := v.(immutable.Slice[byte]); ok {
		return string(image.Copy())
	}
	return v
}

// TestStateMachineSaveSnapshot checks chunk boundaries, write failures coinciding with a stop, and retained state.
// Even a writer accepting the complete image can fail the save. A fresh save after a writer error starts at byte zero.
func TestStateMachineSaveSnapshot(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		at   func(*testing.T) *machine
		// noDone passes a nil stop channel, stopped closes it before the call and stopOnWrite on the first write.
		noDone      bool
		stopped     bool
		stopOnWrite bool
		w           *writer
		// failAtEnd sets the writer's fault boundary to the length of the canonical image.
		failAtEnd bool
		// writes is how many writes the snapshot is offered in.
		writes int
		// is is the error the failure must be, not merely wrap.
		is      error
		cause   error
		wantErr bool
	}{
		{name: "Success: without a stop channel", at: repending, noDone: true, w: &writer{}, writes: 1},
		{name: "Success: in bounded chunks", at: wideActive, w: &writer{}, writes: 5},
		{name: "Error: typed nil writer", at: repending, wantErr: true},
		{name: "Error: stopped before writing", at: repending, stopped: true, w: &writer{}, is: sm.ErrSnapshotStopped, wantErr: true},
		{name: "Error: stopped between chunks", at: wideActive, stopOnWrite: true, w: &writer{}, writes: 1, is: sm.ErrSnapshotStopped, wantErr: true},
		{name: "Error: stopped after the last chunk", at: repending, stopOnWrite: true, w: &writer{}, writes: 1, is: sm.ErrSnapshotStopped, wantErr: true},
		{name: "Error: a failed write", at: repending, w: &writer{err: errors.New("disk failure")}, writes: 1, wantErr: true},
		{name: "Error: a short write", at: repending, w: &writer{short: true}, writes: 1, cause: io.ErrShortWrite, wantErr: true},
		{name: "Error: stop during a short write does not mask the short write", at: repending,
			stopOnWrite: true, w: &writer{short: true}, writes: 1, cause: io.ErrShortWrite, wantErr: true},
		{name: "Error: stop during an accepted chunk does not mask its streaming failure", at: wideActive,
			stopOnWrite: true, w: &writer{failAfter: raftChunk, err: fmt.Errorf("sending: %w", sm.ErrSnapshotStreaming)},
			writes: 1, is: sm.ErrSnapshotStreaming, wantErr: true},
		{name: "Error: aborted after part of the second chunk", at: wideActive,
			w: &writer{failAfter: raftChunk + 17, err: sm.ErrSnapshotAborted}, writes: 2, is: sm.ErrSnapshotAborted, wantErr: true},
		{name: "Error: aborted with the entire second chunk accepted", at: wideActive,
			w: &writer{failAfter: 2 * raftChunk, err: sm.ErrSnapshotAborted}, writes: 2, is: sm.ErrSnapshotAborted, wantErr: true},
		{name: "Error: streaming failure with the entire final chunk accepted", at: wideActive, failAtEnd: true,
			w: &writer{err: fmt.Errorf("final chunk: %w", sm.ErrSnapshotStreaming)}, writes: 5, is: sm.ErrSnapshotStreaming, wantErr: true},
		{
			name:    "Error: the library aborted the stream",
			at:      repending,
			w:       &writer{err: fmt.Errorf("sending: %w", sm.ErrSnapshotStreaming)},
			writes:  1,
			is:      sm.ErrSnapshotStreaming,
			wantErr: true,
		},
	}
	for _, test := range tests {
		s := adapterOf(t, test.at(t))
		before := stateOf(s.machine)
		image := bytes.Clone(s.snapshot)
		if test.failAtEnd {
			test.w.failAfter = len(image)
		}
		done := make(chan struct{})
		if test.stopped {
			close(done)
		}
		if test.stopOnWrite {
			test.w.stop = done
		}
		var d <-chan struct{} = done
		if test.noDone {
			d = nil
		}
		err := s.SaveSnapshot(test.w, nil, d)
		switch {
		case (err != nil) != test.wantErr:
			t.Errorf("TestStateMachineSaveSnapshot(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		case test.is != nil && err != test.is:
			t.Errorf("TestStateMachineSaveSnapshot(%s): got err %v, want exactly %v", test.name, err, test.is)
		case test.cause != nil && !errors.Is(err, test.cause):
			t.Errorf("TestStateMachineSaveSnapshot(%s): got err %v, want cause %v", test.name, err, test.cause)
		case !bytes.Equal(s.snapshot, image):
			t.Errorf("TestStateMachineSaveSnapshot(%s): save changed the installed snapshot bytes", test.name)
		case test.w != nil && test.w.extra != 0:
			t.Errorf("TestStateMachineSaveSnapshot(%s): write exposed %d bytes beyond a chunk", test.name, test.w.extra)
		case test.w != nil && test.w.err != nil && test.w.Len() != test.w.failAfter:
			t.Errorf("TestStateMachineSaveSnapshot(%s): writer accepted %d bytes, want %d", test.name, test.w.Len(), test.w.failAfter)
		case test.w != nil && (test.w.writes != test.writes || !bytes.HasPrefix(s.snapshot, test.w.Bytes())):
			t.Errorf("TestStateMachineSaveSnapshot(%s): got %d writes of %d bytes, want %d writes of the snapshot's %d", test.name,
				test.w.writes, test.w.Len(), test.writes, len(s.snapshot))
		case err == nil && !bytes.Equal(test.w.Bytes(), s.snapshot):
			t.Errorf("TestStateMachineSaveSnapshot(%s): wrote %d bytes, want the snapshot's %d", test.name, test.w.Len(), len(s.snapshot))
		case stateOf(s.machine) != before:
			t.Errorf("TestStateMachineSaveSnapshot(%s): changed the state to %s", test.name, stateOf(s.machine))
		}
		if test.w != nil && test.w.err != nil {
			var fresh bytes.Buffer
			if err := s.SaveSnapshot(&fresh, nil, nil); err != nil || !bytes.Equal(fresh.Bytes(), image) {
				t.Errorf("%s: new writer received %d of %d expected bytes: %v", test.name, fresh.Len(), len(image), err)
			}
		}
	}
}

// TestStateMachineRecoverFromSnapshot restores each stage's saved snapshot into a new adapter and checks its next
// decision and canonical image. The maximum revision can retire or publish; after publication, replay accepts its
// original revision but not the same publication at an earlier revision or a new assignment at a reused revision.
// An unchanged table at the last epoch does not prevent recovery, retirement or publication of another table's
// pending move. A publication that wraps the unchanged table's epoch instead must leave the proposal pending.
func TestStateMachineRecoverFromSnapshot(t *testing.T) {
	t.Parallel()

	mixed := snap(catalogAt(5, owned{table(1): grant(memberB, math.MaxUint64), table(2): grant(memberA, 0)}))
	mixedActive := activeFrom(mixed)
	mixedChild := snap(catalogAt(6, owned{table(1): grant(memberB, math.MaxUint64), table(2): grant(memberB, 1)}))
	wrappedChild := snap(catalogAt(6, owned{table(1): grant(memberB, 0), table(2): grant(memberB, 1)}))
	mixedPublished := func(t *testing.T) *machine {
		m := activeFrom(mixedChild)(t)
		m.revision, m.activated = 1, 1
		return m
	}
	moveSecond := func(t *testing.T) proposal { return planOn(t, mixedActive(t), mixed, toB) }
	mixedPending := func(t *testing.T) *machine {
		m := mixedActive(t)
		if err := m.propose(t.Context(), moveSecond(t)); err != nil {
			t.Fatal("propose move beside exhausted epoch:", err)
		}
		return m
	}
	tests := []struct {
		name string
		at   func(*testing.T) *machine
		// cmd, when set, is applied after the restore.
		cmd func(*testing.T) []byte
		// want is the stage after cmd.
		want    func(*testing.T) *machine
		wantErr bool
	}{
		{name: "Success: inactive", at: inactive, want: inactive},
		{name: "Success: an activated empty catalog", at: activeFrom(genesis), want: activeFrom(genesis)},
		{name: "Success: a retired revision while every owner is at epoch zero", at: retired(5, 0), want: retired(5, 0)},
		{name: "Success: an activation at the last sequence and epoch", at: movedTo(math.MaxUint64, math.MaxUint64), want: movedTo(math.MaxUint64, math.MaxUint64)},
		{name: "Success: the pending proposal activates", at: pending, cmd: encode(publishing(planned, pub)), want: activated},
		{name: "Success: retire a restored move beside an unchanged exhausted epoch", at: mixedPending,
			cmd: encode(rejecting(moveSecond, uncommitted)), want: atRevision(mixedActive, 1)},
		{name: "Success: publish a restored move beside an unchanged exhausted epoch", at: mixedPending,
			cmd: encode(publishing(moveSecond, mixedChild)), want: mixedPublished},
		{name: "Error: wrapping the unchanged epoch does not publish the restored move", at: mixedPending,
			cmd: encode(publishing(moveSecond, wrappedChild)), want: mixedPending, wantErr: true},
		{name: "Success: the latest activation replays", at: repending, cmd: encode(publishing(planned, pub)), want: repending},
		{name: "Success: the next revision after a retired one", at: rejected, cmd: encode(proposing(retried)), want: retrying},
		{name: "Success: the last revision replays while pending", at: lastPending, cmd: encode(proposing(lastPlanned)), want: lastPending},
		{name: "Success: the last pending revision can retire", at: lastPending, cmd: encode(rejecting(lastPlanned, uncommitted)),
			want: atRevision(active, math.MaxUint64)},
		{name: "Success: the last pending revision can publish", at: lastPending,
			cmd: encode(publishing(lastPlanned, pub)), want: lastActivated},
		{name: "Success: the last publication replays at its activated revision", at: lastActivated,
			cmd: encode(publishing(lastPlanned, pub)), want: lastActivated},
		{name: "Error: an earlier revision cannot replay the same publication", at: lastActivated,
			cmd: encode(publishing(planned, pub)), want: lastActivated, wantErr: true},
		{name: "Error: a valid successor basis cannot reopen exhausted revisions", at: lastActivated,
			cmd: encode(proposing(replanned)), want: lastActivated, wantErr: true},
		{name: "Error: the last retired revision cannot replay", at: atRevision(active, math.MaxUint64),
			cmd: encode(proposing(lastPlanned)), want: atRevision(active, math.MaxUint64), wantErr: true},
		{name: "Error: an exhausted revision space cannot restart at one", at: atRevision(active, math.MaxUint64),
			cmd: encode(proposing(planned)), want: atRevision(active, math.MaxUint64), wantErr: true},
		{name: "Error: a retired revision stays retired", at: rejected, cmd: encode(proposing(planned)), want: rejected, wantErr: true},
		{name: "Error: an earlier revision stays retired", at: retrying, cmd: encode(proposing(planned)), want: retrying, wantErr: true},
		{name: "Error: activated ownership is not activated again", at: activated, cmd: encode(activating(s0)), want: activated, wantErr: true},
	}
	for _, test := range tests {
		var saved bytes.Buffer
		if err := adapterOf(t, test.at(t)).SaveSnapshot(&saved, nil, nil); err != nil {
			t.Fatalf("TestStateMachineRecoverFromSnapshot(%s): SaveSnapshot: %v", test.name, err)
		}
		s := newAdapter(t)
		data := saved.Bytes()
		if err := s.RecoverFromSnapshot(bytes.NewReader(data), nil, make(chan struct{})); err != nil {
			t.Errorf("TestStateMachineRecoverFromSnapshot(%s): RecoverFromSnapshot: %v", test.name, err)
			continue
		}
		// The adapter must not retain the stream's bytes.
		clear(data)
		if got, want := stateOf(s.machine), stateOf(test.at(t)); got != want || !bytes.Equal(s.snapshot, encoded(t, test.at(t))) {
			t.Errorf("TestStateMachineRecoverFromSnapshot(%s): restored %s, want %s", test.name, got, want)
			continue
		}
		if test.cmd == nil {
			continue
		}
		r, err := s.Update(test.cmd(t))
		if err != nil {
			t.Errorf("TestStateMachineRecoverFromSnapshot(%s): Update halted the replica: %v", test.name, err)
			continue
		}
		if err := resultError(t.Context(), r); (err != nil) != test.wantErr {
			t.Errorf("TestStateMachineRecoverFromSnapshot(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		}
		want := test.want(t)
		if got := stateOf(s.machine); got != stateOf(want) || !bytes.Equal(s.snapshot, encoded(t, want)) {
			t.Errorf("TestStateMachineRecoverFromSnapshot(%s): unexpected state or canonical image: got %s, want %s", test.name, got, stateOf(want))
		}
	}
}

// BenchmarkSnapshotRecovery compares repeated recovery of the installed image with recovery alternating between
// two same-generation, equal-width images. Both schedules consume the complete input on every callback.
func BenchmarkSnapshotRecovery(b *testing.B) {
	var images [2][]byte
	for i := range images {
		m, err := newMachine(b.Context(), generation1)
		if err != nil {
			b.Fatal(err)
		}
		if err := m.activateGeneration(b.Context(), wideAt(uint64(5+i), 256, grant(memberA, 0))); err != nil {
			b.Fatal(err)
		}
		images[i], err = encodeRaftSnapshot(b.Context(), m)
		if err != nil {
			b.Fatal(err)
		}
	}
	for _, test := range []struct {
		name string
		step int
	}{{"installed", 0}, {"alternating", 1}} {
		b.Run(test.name, func(b *testing.B) {
			s, err := newStateMachine(b.Context(), generation1)
			if err != nil {
				b.Fatal(err)
			}
			var r bytes.Reader
			i := 0
			b.ReportAllocs()
			for b.Loop() {
				r.Reset(images[i])
				if err := s.RecoverFromSnapshot(&r, nil, nil); err != nil {
					b.Fatal(err)
				}
				i ^= test.step
			}
		})
	}
}

// BenchmarkActivationReplay applies a previously accepted activation of 256 table owners, including command decoding.
func BenchmarkActivationReplay(b *testing.B) {
	ctx := b.Context()
	s, err := newStateMachine(ctx, generation1)
	if err != nil {
		b.Fatal(err)
	}
	ev, err := evidenceOf(ctx, wideAt(5, 256, grant(memberA, 0)))
	if err != nil {
		b.Fatal(err)
	}
	cmd, err := marshalRaft(ctx, command(&raft.Command{Operation: &raft.Command_ActivateGeneration{
		ActivateGeneration: &raft.ActivateGeneration{Snapshot: wireEvidence(ev)},
	}}))
	if err != nil {
		b.Fatal(err)
	}
	apply := func() {
		r, err := s.Update(cmd)
		if err != nil || r.Value != uint64(raft.Status_STATUS_APPLIED) {
			b.Fatal("activation refused", r, err)
		}
	}
	apply()
	b.ReportAllocs()
	for b.Loop() {
		apply()
	}
}

// TestSnapshotStreamRead checks image bytes across scratch growth with immediate, lookahead and deferred EOF.
func TestSnapshotStreamRead(t *testing.T) {
	t.Parallel()

	s := newAdapter(t)
	tests := []struct {
		name string
		size int
		step int
	}{
		{"Success: EOF with a full initial read", 4 * sizes.KiB, 4 * sizes.KiB},
		{"Success: EOF after a full initial read", 4 * sizes.KiB, 0},
		{"Success: one more byte and EOF at the first lookahead", 4*sizes.KiB + 1, 4 * sizes.KiB},
		{"Success: final short read after growth", raftChunk + 4*sizes.KiB + 1, 0},
		{"Success: repeated short reads", raftChunk + 1, 997},
	}
	for _, test := range tests {
		want := make([]byte, test.size)
		for i := range want {
			want[i] = byte(i % 251)
		}
		var r io.Reader = bytes.NewReader(want)
		if test.step != 0 {
			r = &stream{data: want, n: test.step}
		}
		got, err := s.read(r, nil)
		if err != nil || !bytes.Equal(got, want) {
			t.Errorf("TestSnapshotStreamRead(%s): got %d bytes, err %v; want %d matching bytes", test.name, len(got), err, len(want))
		}
	}
}

// TestSnapshotStreamLimit checks the inclusive byte ceiling for borrowed and independently assembled images.
// Only clean EOF at or below the ceiling completes the image. A longer stream must refuse even a data-bearing EOF
// on the first excess byte and leave everything after that byte unread.
// A wrapped Dragonboat streaming failure accompanying the final in-budget bytes returns the bare sentinel, not an image.
// If the installed image lacks only the last byte, a successful read must return an independent full image.
func TestSnapshotStreamLimit(t *testing.T) {
	t.Parallel()
	image := make([]byte, maxRaftBytes+2)
	for i := range image {
		image[i] = byte(i % 251)
	}
	s := stateMachine{ctx: t.Context(), snapshot: image[:maxRaftBytes:maxRaftBytes]}
	tests := []struct {
		name      string
		size      int
		withEOF   bool
		different bool
		prefix    bool
		terminal  error
		wantErr   bool
	}{
		{name: "Success: final byte arrives with EOF", size: maxRaftBytes, withEOF: true},
		{name: "Success: EOF follows exact limit", size: maxRaftBytes},
		{name: "Success: grow a different image to the exact limit", size: maxRaftBytes, different: true},
		{name: "Success: grown image ends with data and EOF at the limit", size: maxRaftBytes, different: true, withEOF: true},
		{name: "Success: one-byte extension of installed prefix at the ceiling", size: maxRaftBytes, prefix: true},
		{name: "Error: extension exceeds the ceiling after the installed prefix", size: maxRaftBytes + 2, prefix: true, wantErr: true},
		{name: "Error: EOF accompanies the excess byte after a match", size: maxRaftBytes + 1, withEOF: true, wantErr: true},
		{name: "Error: EOF accompanies the excess byte after growth", size: maxRaftBytes + 1, withEOF: true, different: true, wantErr: true},
		{name: "Error: excess after matching installed image", size: maxRaftBytes + 2, wantErr: true},
		{name: "Error: excess after growing the entire image", size: maxRaftBytes + 2, different: true, wantErr: true},
		{name: "Error: terminal read fault after a complete matching image", size: maxRaftBytes, terminal: io.ErrUnexpectedEOF, wantErr: true},
		{name: "Error: streaming failure with final bytes of grown image", size: maxRaftBytes, different: true,
			withEOF: true, terminal: fmt.Errorf("snapshot trailer: %w", sm.ErrSnapshotStreaming), wantErr: true},
	}
	for _, test := range tests {
		replica := s
		if test.different {
			replica.snapshot = []byte{9}
		} else if test.prefix {
			replica.snapshot = image[: maxRaftBytes-1 : maxRaftBytes-1]
		}
		deferred := bytes.NewReader(image[:test.size])
		unread := deferred.Len
		var r io.Reader = deferred
		if test.withEOF {
			immediate := &stream{data: image[:test.size], n: test.size}
			r = immediate
			unread = func() int { return len(immediate.data) }
		}
		if test.terminal != nil {
			r = faultAtEOF{r, test.terminal}
		}
		got, err := replica.read(r, nil)
		if test.wantErr {
			if test.terminal != nil {
				correct := errors.Is(err, test.terminal)
				if errors.Is(test.terminal, sm.ErrSnapshotStreaming) {
					correct = err == sm.ErrSnapshotStreaming
				}
				if got != nil || !correct || unread() != 0 {
					t.Errorf("%s: got %d bytes, %d unread, err=%v", test.name, len(got), unread(), err)
				}
			} else if got != nil || !proto.Equal(errors.Details(err), invalidDetail) || unread() != test.size-maxRaftBytes-1 {
				t.Errorf("%s: got %d bytes, %d unread, err=%v", test.name, len(got), unread(), err)
			}
			continue
		}
		if err != nil || !bytes.Equal(got, image[:maxRaftBytes]) {
			t.Errorf("%s: incorrect exact-limit image: len=%d cap=%d err=%v", test.name, len(got), cap(got), err)
			continue
		}
		if !test.different && !test.prefix && (cap(got) != len(got) || &got[0] != &s.snapshot[0]) {
			t.Errorf("%s: exact match did not borrow the bounded installed image", test.name)
		}
		if test.prefix {
			got[0] ^= 1
			if replica.snapshot[0] == got[0] {
				t.Fatalf("%s: extended image aliases the installed prefix", test.name)
			}
		}
	}
}

// TestSnapshotStreamMatch checks that only matching bytes can be borrowed, with no capacity beyond the received image.
// A reader filling each requested buffer need not supply one-byte lookaheads between matching chunks.
func TestSnapshotStreamMatch(t *testing.T) {
	t.Parallel()
	s := adapterOf(t, wideActive(t))
	before := bytes.Clone(s.snapshot)
	for _, test := range []struct {
		name string
		at   int
		size int
	}{
		{"Success: identical image", -1, len(before)},
		{"Success: changed first byte of second chunk", 4 * sizes.KiB, len(before)},
		{"Success: changed final byte", len(before) - 1, len(before)},
		{"Success: matching prefix ends on a full chunk", -1, 8 * sizes.KiB},
		{"Success: matching prefix ends within a later chunk", -1, 8*sizes.KiB + 11},
		{"Success: stream continues beyond the installed image", -1, len(before) + 1},
	} {
		incoming := make([]byte, test.size)
		copy(incoming, before)
		if test.at >= 0 {
			incoming[test.at] ^= 1
		}
		r := &stream{data: incoming, n: len(incoming)}
		for _, reader := range []io.Reader{r, bytes.NewReader(incoming)} {
			got, err := s.read(reader, nil)
			if err != nil || !bytes.Equal(got, incoming) || !bytes.Equal(s.snapshot, before) {
				t.Fatalf("%s (%T): incorrect stream bytes or changed installed image: %v", test.name, reader, err)
			}
			if reused := &got[0] == &s.snapshot[0]; reused != (test.at < 0 && test.size <= len(before)) || reused && cap(got) != len(got) {
				t.Errorf("%s (%T): installed image reused = %t", test.name, reader, reused)
			}
		}
		if test.at < 0 && test.size == len(before) && r.reads > (len(before)+4*sizes.KiB-1)/(4*sizes.KiB) {
			t.Errorf("%s: %d reads for %d matching bytes", test.name, r.reads, len(before))
		}
		if test.at < 0 && test.size < len(before) {
			installed := s.machine
			err := s.RecoverFromSnapshot(bytes.NewReader(incoming), nil, nil)
			if err == nil || s.machine != installed || !bytes.Equal(s.snapshot, before) {
				t.Fatalf("%s: truncated matching snapshot must be refused without installation: %v", test.name, err)
			}
		}
	}
}

// FuzzSnapshotStreamPrefix checks stream assembly against the supplied bytes across different installed and incoming
// lengths, first differences and read sizes. A terminal fault must never yield an image, even when it wraps EOF.
// A nonempty matching prefix borrows only the received length; a different image must be independent of the installed
// bytes. Neither image exceeds 65535 bytes; this tests buffering, not decoding.
func FuzzSnapshotStreamPrefix(f *testing.F) {
	f.Add(uint16(0), uint16(0), uint16(0), uint16(0))
	f.Add(uint16(8193), uint16(8193), uint16(8193), uint16(997))
	f.Add(uint16(8193), uint16(8193), uint16(4096), uint16(0))
	f.Add(uint16(16384), uint16(8192), uint16(8192), uint16(4096))
	f.Add(uint16(4096), uint16(4097), uint16(4096), uint16(4096))
	f.Add(uint16(65535), uint16(65535), uint16(65534), uint16(257))
	f.Fuzz(func(t *testing.T, installed, incoming, difference, step uint16) {
		image := make([]byte, max(installed, incoming))
		for i := range image {
			image[i] = byte(i % 251)
		}
		s := stateMachine{ctx: t.Context(), snapshot: bytes.Clone(image[:installed])}
		want := bytes.Clone(image[:incoming])
		for i := int(difference); i < len(want); i++ {
			want[i] ^= 0xff
		}
		source := func() io.Reader {
			if step == 0 {
				return bytes.NewReader(want)
			}
			return &stream{data: want, n: int(step), empty: 1}
		}
		for _, terminal := range []error{io.ErrUnexpectedEOF, fmt.Errorf("snapshot trailer: %w", io.EOF)} {
			partial, fault := s.read(faultAtEOF{source(), terminal}, nil)
			if partial != nil || !errors.Is(fault, terminal) || !bytes.Equal(s.snapshot, image[:installed]) {
				t.Fatalf("terminal %v after %d bytes: returned %d bytes, installed image unchanged = %t, err = %v",
					terminal, len(want), len(partial), bytes.Equal(s.snapshot, image[:installed]), fault)
			}
		}
		got, err := s.read(source(), nil)
		if err != nil || !bytes.Equal(got, want) || !bytes.Equal(s.snapshot, image[:installed]) {
			t.Fatalf("assembled %d bytes for %d incoming bytes, installed image unchanged = %t, err = %v",
				len(got), len(want), bytes.Equal(s.snapshot, image[:installed]), err)
		}
		if len(got) == 0 {
			return
		}
		if bytes.HasPrefix(image[:installed], want) {
			if &got[0] != &s.snapshot[0] || cap(got) != len(got) {
				t.Fatalf("matching prefix of %d bytes was not borrowed with capacity limited to its length", len(got))
			}
			return
		}
		// Mutate each byte to detect overlap anywhere, not just slices with identical starting addresses.
		for i := range got {
			got[i] ^= 1
		}
		if !bytes.Equal(s.snapshot, image[:installed]) {
			t.Fatal("different stream image aliases installed bytes")
		}
	})
}

// BenchmarkSnapshotStreamRead measures stream buffering, including a proper prefix, without decoding or installation.
func BenchmarkSnapshotStreamRead(b *testing.B) {
	s, err := newStateMachine(b.Context(), generation1)
	if err != nil {
		b.Fatal(err)
	}
	for _, test := range []struct {
		name      string
		data      []byte
		installed []byte
	}{
		{"inactive", s.snapshot, s.snapshot},
		{"initial-boundary", make([]byte, 4*sizes.KiB), s.snapshot},
		{"small-active", make([]byte, 9*sizes.KiB), s.snapshot},
		{"four-chunks", make([]byte, 4*raftChunk), s.snapshot},
		{"matching-prefix", make([]byte, raftChunk-1), make([]byte, raftChunk)},
	} {
		b.Run(test.name, func(b *testing.B) {
			replica := *s
			replica.snapshot = test.installed
			r := bytes.NewReader(test.data)
			b.ReportAllocs()
			for b.Loop() {
				r.Reset(test.data)
				got, err := replica.read(r, nil)
				if err != nil || len(got) != len(test.data) {
					b.Fatalf("read %d bytes: %v", len(got), err)
				}
			}
		})
	}
}

// TestRecoverySuffixReplay restores each command boundary onto both a fresh adapter and one with a divergent pending
// retry. A terminal fault accompanying the last bytes must leave the prior state intact before a clean restore.
// Each suffix must reproduce the uninterrupted replies, ownership state and canonical image without changing the prior lookup.
// Delayed rejections and publications for retired revisions must leave retries available for resolution. Even after
// the retry's publication is installed, only its revision may replay that publication successfully; the previous
// publication loses its replay privilege, and a delayed rejection cannot undo the newly activated revision.
// At the same revision, a proposal on another parent record can neither retire the pending proposal nor publish its
// own otherwise valid child. That pair also cannot replay the installed anchor after the actual proposal publishes.
// A conflict naming the installed anchor cannot retire its pending successor; a conflict naming a later snapshot can.
func TestRecoverySuffixReplay(t *testing.T) {
	t.Parallel()
	retry := func(t *testing.T) proposal {
		p := replanned(t)
		return withRevision(p, p.revision+1)
	}
	nextRetry := func(t *testing.T) proposal {
		p := retry(t)
		return withRevision(p, p.revision+1)
	}
	moved := snap(catalogAt(9, owned{table(1): grant(movedB, 2), table(2): grant(movedB, 9), table(3): grant(movedB, 4)}))
	anchorConflict := outcome(func(r *model.TransactionResult) { r.SetConflicted(model.Conflicted{Current: pub.GetID()}) })
	otherParent := pub.GetParent()
	otherParent.Digest[0] ^= 1
	otherChild := pub.SetParent(otherParent)
	otherPlan := func(t *testing.T) proposal {
		p := planned(t)
		p.basis.record = otherParent
		return p
	}
	// This pair can publish in its own history. Its replay below differs from the installed anchor, not its own basis.
	control := active(t)
	if err := control.propose(t.Context(), otherPlan(t)); err != nil {
		t.Fatal("alternative basis", err)
	}
	if err := control.activatePending(t.Context(), otherPlan(t), otherChild); err != nil {
		t.Fatal("alternative publication", err)
	}
	steps := []struct {
		name    string
		cmd     func(*testing.T) []byte
		wantErr bool
	}{
		{"Success: activate generation", encode(activating(s0)), false},
		{"Success: propose assignment", encode(proposing(planned)), false},
		{"Error: rejection on another parent record cannot retire the pending revision", encode(rejecting(otherPlan, uncommitted)), true},
		{"Error: publication on another parent record cannot resolve the pending revision", encode(publishing(otherPlan, otherChild)), true},
		{"Success: repeat pending assignment", encode(proposing(planned)), false},
		{"Success: publish assignment", encode(publishing(planned, pub)), false},
		{"Success: propose successor", encode(proposing(replanned)), false},
		{"Error: consistent publication on another parent record cannot replay the anchor", encode(publishing(otherPlan, otherChild)), true},
		{"Success: replay publication with successor pending", encode(publishing(planned, pub)), false},
		{"Error: conflict naming installed anchor cannot retire successor", encode(rejecting(replanned, anchorConflict)), true},
		{"Success: conflict naming later snapshot retires successor", encode(rejecting(replanned, conflicted)), false},
		{"Error: propose retired successor again", encode(proposing(replanned)), true},
		{"Success: retry successor at a fresh revision", encode(proposing(retry)), false},
		{"Error: delayed rejection for retired revision cannot retire retry", encode(rejecting(replanned, uncommitted)), true},
		{"Success: resolve still-pending retry", encode(rejecting(retry, uncommitted)), false},
		{"Success: propose the same move at the next revision", encode(proposing(nextRetry)), false},
		{"Error: retired retry cannot activate the pending move", encode(publishing(retry, moved)), true},
		{"Success: current retry activates the same publication", encode(publishing(nextRetry, moved)), false},
		{"Error: installed publication does not prove the retired retry", encode(publishing(retry, moved)), true},
		{"Error: superseded publication cannot replay after successor activation", encode(publishing(planned, pub)), true},
		{"Error: delayed rejection cannot retire an activated successor", encode(rejecting(nextRetry, uncommitted)), true},
		{"Success: exact activated revision can replay the publication", encode(publishing(nextRetry, moved)), false},
	}
	live := newAdapter(t)
	type restored struct {
		replica  *stateMachine
		boundary int
		start    string
		prior    immutable.Slice[byte]
		want     []byte
	}
	var recovered []restored
	for boundary := 0; boundary <= len(steps); boundary++ {
		var saved bytes.Buffer
		if err := live.SaveSnapshot(&saved, nil, nil); err != nil {
			t.Fatalf("save at boundary %d: %v", boundary, err)
		}
		for _, start := range []struct {
			name    string
			replica *stateMachine
		}{{"inactive", newAdapter(t)}, {"divergent retry", adapterOf(t, retrying(t))}} {
			replica := start.replica
			value, err := replica.Lookup(stateQuery{})
			if err != nil {
				t.Fatal(err)
			}
			prior := value.(immutable.Slice[byte])
			want := prior.Copy()
			before := stateOf(replica.machine)
			faulty := faultAtEOF{&stream{data: saved.Bytes(), n: 19}, io.ErrUnexpectedEOF}
			if err := replica.RecoverFromSnapshot(faulty, nil, nil); !errors.Is(err, io.ErrUnexpectedEOF) ||
				stateOf(replica.machine) != before || !bytes.Equal(replica.snapshot, want) || !bytes.Equal(prior.Copy(), want) {
				t.Fatalf("terminal fault restoring %s at boundary %d: expected read failure and unchanged ownership: %v", start.name, boundary, err)
			}
			if err := replica.RecoverFromSnapshot(bytes.NewReader(saved.Bytes()), nil, nil); err != nil {
				t.Fatalf("restore %s at boundary %d: %v", start.name, boundary, err)
			}
			if !bytes.Equal(replica.snapshot, live.snapshot) || stateOf(replica.machine) != stateOf(live.machine) ||
				!bytes.Equal(prior.Copy(), want) {
				t.Fatalf("restore %s at boundary %d: installed state or prior lookup differs", start.name, boundary)
			}
			recovered = append(recovered, restored{replica, boundary, start.name, prior, want})
		}
		if boundary == len(steps) {
			break
		}
		test := steps[boundary]
		cmd := test.cmd(t)
		want, err := live.Update(cmd)
		if err != nil {
			t.Fatalf("%s: uninterrupted adapter halted: %v", test.name, err)
		}
		outcome := resultError(t.Context(), want)
		if (outcome != nil) != test.wantErr || test.wantErr && !proto.Equal(errors.Details(outcome), refusedDetail) {
			t.Fatalf("%s: unexpected uninterrupted outcome: %v", test.name, outcome)
		}
		if test.wantErr && !bytes.Equal(live.snapshot, saved.Bytes()) {
			t.Fatalf("%s: refused command changed the saved ownership image", test.name)
		}
		for _, cut := range recovered {
			replica := cut.replica
			got, err := replica.Update(cmd)
			if err != nil || got.Value != want.Value || !bytes.Equal(got.Data, want.Data) ||
				!bytes.Equal(replica.snapshot, live.snapshot) || stateOf(replica.machine) != stateOf(live.machine) ||
				!bytes.Equal(cut.prior.Copy(), cut.want) {
				t.Fatalf("%s after restoring %s at boundary %d: got %+v, want %+v, err=%v", test.name, cut.start, cut.boundary, got, want, err)
			}
		}
	}
}

// TestRecoveryPrefixes checks every truncation of a rejection, pending retry or publication at the maximum revision.
// Only the complete image may retire the installed proposal, restore its retry or change the active owners.
func TestRecoveryPrefixes(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name       string
		from, into func(*testing.T) *machine
	}{
		{"Success: only a complete rejection retires the proposal", pending, rejected},
		{"Success: only a complete retry restores a new pending revision", rejected, retrying},
		{"Success: only a complete publication changes owners at the last revision", lastPending, lastActivated},
	}
	for _, test := range tests {
		s := adapterOf(t, test.from(t))
		before, image := stateOf(s.machine), bytes.Clone(s.snapshot)
		target := test.into(t)
		data := encoded(t, target)
		for cut := range len(data) {
			err := s.RecoverFromSnapshot(bytes.NewReader(data[:cut]), nil, nil)
			if err == nil || stateOf(s.machine) != before || !bytes.Equal(s.snapshot, image) {
				t.Fatalf("%s: prefix %d/%d did not refuse without changing state: %v", test.name, cut, len(data), err)
			}
		}
		if err := s.RecoverFromSnapshot(bytes.NewReader(data), nil, nil); err != nil ||
			stateOf(s.machine) != stateOf(target) || !bytes.Equal(s.snapshot, data) {
			t.Fatalf("%s: complete image did not restore the target state: %v", test.name, err)
		}
	}
}

// TestStateMachineRecoverFailure checks refusals against a pending adapter and valid replacements. A read failure
// accompanying a complete image takes precedence over a concurrent stop and leaves the installed state and bytes
// unchanged. A Dragonboat failure must retain its exact sentinel. Each encoded table-owner set must be strictly ordered
// even when sorting or deduplicating its entries would recover the intended map. An EOF joined with a storage
// fault cannot complete a replacement, even when every byte of the next revision was delivered.
func TestStateMachineRecoverFailure(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		r       func(*testing.T) io.Reader
		files   []sm.SnapshotFile
		stopped bool
		// finalFault replaces EOF after the reader has delivered its last bytes.
		finalFault error
		// want is the state a successful restore must leave.
		want func(*testing.T) *machine
		// is is the error the failure must be, not merely wrap.
		is error
		// cause, when set, must be preserved through the classified stream error.
		cause error
		// detail, when set, is the classification the failure must have.
		detail *pb.ErrorDetail
		// reads, for a stream, is how many reads the restore must make.
		reads   int
		wantErr bool
	}{
		{name: "Success: a valid snapshot", r: snapshotOf(func(t *testing.T) []byte { return encoded(t, activated(t)) }), want: activated},
		{name: "Success: identical pending image delivered across reads", r: streamOf(pending, 2, false), want: pending, reads: 2},
		{name: "Success: retry replaces the installed pending revision", r: streamOf(retrying, 2, false), want: retrying, reads: 2},
		{name: "Error: EOF joined with a storage fault on the last bytes of the retry", r: streamOf(retrying, 2, false),
			finalFault: errors.Join(io.EOF, io.ErrUnexpectedEOF), cause: io.ErrUnexpectedEOF, reads: 2, wantErr: true},
		{name: "Error: retry with reversed active owners", r: altered(retrying, func(s *raft.Snapshot) {
			slices.Reverse(s.GetState().GetActive().GetOwners())
		}), detail: invalidDetail, wantErr: true},
		{name: "Error: retry repeats the last basis owner", r: altered(retrying, func(s *raft.Snapshot) {
			basis := s.GetState().GetPending().GetBasis()
			basis.Owners = append(basis.Owners, basis.Owners[len(basis.Owners)-1])
		}), detail: invalidDetail, wantErr: true},
		{name: "Error: retry with reversed changed owners", r: altered(retrying, func(s *raft.Snapshot) {
			slices.Reverse(s.GetState().GetPending().GetNext())
		}), detail: invalidDetail, wantErr: true},
		{name: "Error: installed bytes followed by a read failure", r: func(t *testing.T) io.Reader {
			return io.MultiReader(bytes.NewReader(encoded(t, pending(t))), iotest.ErrReader(io.ErrUnexpectedEOF))
		}, cause: io.ErrUnexpectedEOF, wantErr: true},
		{name: "Error: abort accompanies the last bytes of a valid replacement", r: func(t *testing.T) io.Reader {
			return faultAtEOF{streamOf(activated, 2, false)(t), fmt.Errorf("replacement: %w", sm.ErrSnapshotAborted)}
		}, is: sm.ErrSnapshotAborted, wantErr: true},
		{name: "Error: streaming failure follows the complete installed image", r: func(t *testing.T) io.Reader {
			return faultAtEOF{bytes.NewReader(encoded(t, pending(t))), fmt.Errorf("trailer: %w", sm.ErrSnapshotStreaming)}
		}, is: sm.ErrSnapshotStreaming, wantErr: true},
		{name: "Success: complete replacement then EOF after 99 empty reads", r: func(t *testing.T) io.Reader {
			return io.MultiReader(bytes.NewReader(encoded(t, activated(t))), &stream{empty: 99})
		}, want: activated},
		{name: "Error: complete replacement then 100 empty reads before EOF", r: func(t *testing.T) io.Reader {
			return io.MultiReader(bytes.NewReader(encoded(t, activated(t))), &stream{empty: 100})
		}, cause: io.ErrNoProgress, wantErr: true},
		{name: "Success: repeated version is normalized on recovery", r: snapshotOf(func(t *testing.T) []byte {
			return protowire.AppendVarint(protowire.AppendTag(encoded(t, activated(t)), 1, protowire.VarintType), raftFormat)
		}), want: activated},
		{name: "Error: missing reader", r: func(*testing.T) io.Reader { return nil }, detail: invalidDetail, wantErr: true},
		{name: "Error: typed nil reader", r: func(*testing.T) io.Reader { return (*bytes.Reader)(nil) }, detail: invalidDetail, wantErr: true},
		{name: "Success: a snapshot over several reads", r: streamOf(activated, 2, false), want: activated, reads: 2},
		{name: "Success: a delivered byte resets the consecutive empty read bound", r: func(t *testing.T) io.Reader {
			data := encoded(t, activated(t))
			return &stream{data: data, n: len(data) - 1, empty: 99}
		}, want: activated, reads: 200},
		{name: "Error: no progress before a valid snapshot", r: func(t *testing.T) io.Reader {
			data := encoded(t, activated(t))
			return &stream{data: data, n: len(data), empty: 100}
		}, cause: io.ErrNoProgress, reads: 100, wantErr: true},
		{name: "Error: negative stream count", r: func(*testing.T) io.Reader { return reportedCount(-1) }, wantErr: true},
		{name: "Error: count exceeds the offered chunk", r: func(*testing.T) io.Reader { return reportedCount(raftChunk + 1) }, wantErr: true},
		{name: "Error: empty", r: snapshotOf(func(*testing.T) []byte { return nil }), wantErr: true},
		{
			// A flat encoding that lost the field to truncation would restore revision zero and so accept the
			// rejected proposal's revision again.
			name: "Error: a retired revision truncated on its field boundary",
			r: snapshotOf(func(t *testing.T) []byte {
				data := encoded(t, rejected(t))
				cut := len(data) - 2
				if n, typ, _ := protowire.ConsumeTag(data[cut:]); n != 4 || typ != protowire.VarintType {
					t.Fatalf("the rejected state does not end with its revision field")
				}
				return data[:cut]
			}),
			wantErr: true,
		},
		{name: "Error: no state", r: altered(pending, func(s *raft.Snapshot) { s.State = nil }), wantErr: true},
		{name: "Error: another version", r: altered(pending, func(s *raft.Snapshot) { s.Version = 2 }), wantErr: true},
		{name: "Error: another generation", r: snapshotOf(func(t *testing.T) []byte { return encoded(t, &machine{generation: generation2}) }), wantErr: true},
		{
			name: "Error: an unknown field in the state",
			r: altered(pending, func(s *raft.Snapshot) {
				s.GetState().ProtoReflect().SetUnknown(protowire.AppendVarint(protowire.AppendTag(nil, 99, protowire.VarintType), 1))
			}),
			wantErr: true,
		},
		{name: "Error: an inactive state with a revision", r: altered(inactive, func(s *raft.Snapshot) { s.GetState().Revision = 1 }), wantErr: true},
		{name: "Error: activated after the revision", r: altered(activated, func(s *raft.Snapshot) { s.GetState().Revision = 0 }), wantErr: true},
		{
			// Only the anchor at sequence zero, which no publication has, makes the activation unreachable.
			name:    "Error: an activated revision from genesis",
			r:       altered(retired(0, 1), func(s *raft.Snapshot) { s.GetState().Activated = 1 }),
			detail:  invalidDetail,
			wantErr: true,
		},
		{
			name:    "Error: an activated revision that advanced no epoch",
			r:       altered(retired(5, 0), func(s *raft.Snapshot) { s.GetState().Activated = 1 }),
			detail:  invalidDetail,
			wantErr: true,
		},
		{
			name:    "Error: a proposal history on an empty catalog",
			r:       altered(activeFrom(genesis), func(s *raft.Snapshot) { s.GetState().Revision = 1 }),
			detail:  invalidDetail,
			wantErr: true,
		},
		{
			name:    "Error: a retired revision after the last sequence",
			r:       altered(movedTo(math.MaxUint64, 1), func(s *raft.Snapshot) { s.GetState().Revision = 2 }),
			detail:  invalidDetail,
			wantErr: true,
		},
		{
			name:    "Error: a retired revision after every owner's last epoch",
			r:       altered(movedTo(6, math.MaxUint64), func(s *raft.Snapshot) { s.GetState().Revision = 2 }),
			detail:  invalidDetail,
			wantErr: true,
		},
		{name: "Error: a pending proposal after the revision", r: altered(pending, func(s *raft.Snapshot) { s.GetState().Revision = 0 }), wantErr: true},
		{name: "Error: a pending proposal already activated", r: altered(repending, func(s *raft.Snapshot) { s.GetState().Activated = 2 }), wantErr: true},
		{
			name: "Error: a pending proposal on another basis",
			r: altered(activated, func(s *raft.Snapshot) {
				s.GetState().Revision, s.GetState().Pending = 2, wireProposal(withRevision(planned(t), 2))
			}),
			wantErr: true,
		},
		{name: "Error: external files", r: snapshotOf(func(t *testing.T) []byte { return encoded(t, pending(t)) }), files: []sm.SnapshotFile{{}}, wantErr: true},
		{name: "Error: a failed read", r: func(*testing.T) io.Reader { return iotest.ErrReader(errors.New("disk failure")) }, wantErr: true},
		{
			name:    "Error: the library stopped the read",
			r:       func(*testing.T) io.Reader { return iotest.ErrReader(fmt.Errorf("reading: %w", sm.ErrSnapshotStopped)) },
			is:      sm.ErrSnapshotStopped,
			wantErr: true,
		},
		{
			name:    "Error: stopped",
			r:       snapshotOf(func(t *testing.T) []byte { return encoded(t, pending(t)) }),
			stopped: true,
			is:      sm.ErrSnapshotStopped,
			wantErr: true,
		},
		{
			name:    "Error: stopped during the last read",
			r:       streamOf(activated, 1, true),
			is:      sm.ErrSnapshotStopped,
			reads:   1,
			wantErr: true,
		},
		{name: "Error: stop with final malformed bytes before decoding", r: func(*testing.T) io.Reader {
			return &stream{data: []byte{0xff}, n: 1, stops: true}
		}, is: sm.ErrSnapshotStopped, reads: 1, wantErr: true},
		{name: "Error: stop with abort on complete replacement", r: streamOf(activated, 1, true),
			finalFault: fmt.Errorf("replacement: %w", sm.ErrSnapshotAborted), is: sm.ErrSnapshotAborted, reads: 1, wantErr: true},
		{name: "Error: stop with unexpected EOF on installed image", r: streamOf(pending, 1, true),
			finalFault: io.ErrUnexpectedEOF, cause: io.ErrUnexpectedEOF, reads: 1, wantErr: true},
		{name: "Error: stopped during an earlier read", r: streamOf(activated, 2, true), is: sm.ErrSnapshotStopped, reads: 1, wantErr: true},
		{name: "Error: more bytes than the codec bounds", r: func(*testing.T) io.Reader { return &zeros{} }, wantErr: true},
	}
	for _, test := range tests {
		s := adapterOf(t, pending(t))
		want, snapshot := stateOf(s.machine), bytes.Clone(s.snapshot)
		if !test.wantErr {
			m := test.want(t)
			want, snapshot = stateOf(m), encoded(t, m)
		}
		done := make(chan struct{})
		if test.stopped {
			close(done)
		}
		r := test.r(t)
		st, isStream := r.(*stream)
		if isStream {
			st.done = done
		}
		if test.finalFault != nil {
			r = faultAtEOF{r, test.finalFault}
		}
		err := s.RecoverFromSnapshot(r, test.files, done)
		switch {
		case (err != nil) != test.wantErr:
			t.Errorf("TestStateMachineRecoverFailure(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		case test.is != nil && err != test.is:
			t.Errorf("TestStateMachineRecoverFailure(%s): got err %v, want exactly %v", test.name, err, test.is)
		case test.cause != nil && !errors.Is(err, test.cause):
			t.Errorf("TestStateMachineRecoverFailure(%s): got err %v, want cause %v", test.name, err, test.cause)
		case test.detail != nil && !proto.Equal(errors.Details(err), test.detail):
			t.Errorf("TestStateMachineRecoverFailure(%s): got %v, want %v", test.name, errors.Details(err), test.detail)
		case stateOf(s.machine) != want || !bytes.Equal(s.snapshot, snapshot):
			t.Errorf("TestStateMachineRecoverFailure(%s): got state %s, want %s", test.name, stateOf(s.machine), want)
		}
		if z, ok := r.(*zeros); ok && z.n != maxRaftBytes+1 {
			t.Errorf("TestStateMachineRecoverFailure(%s): read %d bytes, want %d", test.name, z.n, maxRaftBytes+1)
		}
		if isStream && st.reads != test.reads {
			t.Errorf("TestStateMachineRecoverFailure(%s): read %d times, want %d", test.name, st.reads, test.reads)
		}
	}

	// No proper prefix of a saved snapshot restores, wherever it is cut.
	for _, stage := range []func(*testing.T) *machine{inactive, rejected, repending} {
		data := encoded(t, stage(t))
		s := newAdapter(t)
		for n := range len(data) {
			if err := s.RecoverFromSnapshot(bytes.NewReader(data[:n]), nil, nil); err == nil {
				t.Errorf("TestStateMachineRecoverFailure: %d of the %d bytes of %s restored", n, len(data), stateOf(stage(t)))
				break
			}
		}
	}
}

func TestResultError(t *testing.T) {
	t.Parallel()

	refusal := wire(t, refusedDetail)
	tests := []struct {
		name    string
		r       sm.Result
		want    *pb.ErrorDetail
		wantErr bool
	}{
		{name: "Success: applied", r: sm.Result{Value: uint64(raft.Status_STATUS_APPLIED)}},
		{
			name:    "Error: a rejection keeps its classification",
			r:       sm.Result{Value: uint64(raft.Status_STATUS_REJECTED), Data: refusal},
			want:    refusedDetail,
			wantErr: true,
		},
		{
			name:    "Error: a nonpermanent rejection stays nonpermanent",
			r:       sm.Result{Value: uint64(raft.Status_STATUS_REJECTED), Data: wire(t, unreadyDetail)},
			want:    unreadyDetail,
			wantErr: true,
		},
		{name: "Error: applied with data", r: sm.Result{Value: uint64(raft.Status_STATUS_APPLIED), Data: refusal}, want: internalDetail, wantErr: true},
		{name: "Error: an unspecified status", r: sm.Result{}, want: internalDetail, wantErr: true},
		{name: "Error: an unknown status", r: sm.Result{Value: 3, Data: refusal}, want: internalDetail, wantErr: true},
		{name: "Error: applied in the low bits only", r: sm.Result{Value: 1<<32 | uint64(raft.Status_STATUS_APPLIED)}, want: internalDetail, wantErr: true},
		{
			name:    "Error: rejected in the low bits only",
			r:       sm.Result{Value: 1<<63 | uint64(raft.Status_STATUS_REJECTED), Data: refusal},
			want:    internalDetail,
			wantErr: true,
		},
		{name: "Error: rejected without detail", r: sm.Result{Value: uint64(raft.Status_STATUS_REJECTED)}, want: internalDetail, wantErr: true},
		{
			name:    "Error: rejected with a malformed detail",
			r:       sm.Result{Value: uint64(raft.Status_STATUS_REJECTED), Data: []byte{0xff}},
			want:    internalDetail,
			wantErr: true,
		},
		{
			name:    "Error: rejected with an unknown field",
			r:       sm.Result{Value: uint64(raft.Status_STATUS_REJECTED), Data: protowire.AppendVarint(protowire.AppendTag(slices.Clone(refusal), 99, protowire.VarintType), 1)},
			want:    internalDetail,
			wantErr: true,
		},
		{
			name: "Error: rejected with a constraint",
			r: sm.Result{Value: uint64(raft.Status_STATUS_REJECTED), Data: wire(t, &pb.ErrorDetail{
				Category: pb.ErrorCategory(errors.CatTable), Kind: pb.ErrorKind(errors.TypeConstraintViolation), Permanent: true, ConstraintId: "pk",
			})},
			want:    internalDetail,
			wantErr: true,
		},
		{
			name:    "Error: rejected with a redirect",
			r:       sm.Result{Value: uint64(raft.Status_STATUS_REJECTED), Data: wire(t, &pb.ErrorDetail{Category: refusedDetail.GetCategory(), Kind: refusedDetail.GetKind(), Redirect: &pb.WriteRedirect{}})},
			want:    internalDetail,
			wantErr: true,
		},
		{
			name:    "Error: rejected with an unknown category",
			r:       sm.Result{Value: uint64(raft.Status_STATUS_REJECTED), Data: wire(t, &pb.ErrorDetail{Category: 99, Kind: refusedDetail.GetKind()})},
			want:    internalDetail,
			wantErr: true,
		},
	}
	for _, test := range tests {
		err := resultError(t.Context(), test.r)
		switch {
		case (err != nil) != test.wantErr:
			t.Errorf("TestResultError(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		case err != nil && !proto.Equal(errors.Details(err), test.want):
			t.Errorf("TestResultError(%s): got %v, want %v", test.name, errors.Details(err), test.want)
		}
	}
}

// wideTables is how many tables wideActive's catalog holds: its state and a proposal's command each fit the codec's
// ceilings, but the state with that proposal pending does not.
const wideTables = 30_000

// wideActive returns a machine activated from wideAt's snapshot at sequence 5.
func wideActive(t *testing.T) *machine {
	return activeFrom(wideAt(5, wideTables, grant(memberA, 0)))(t)
}

// wideAt returns the snapshot at seq in generation 1 holding tables 1 to n, each named for its number: table 1 is
// owned by first and every other table by node-b at epoch zero.
func wideAt(seq uint64, n int, first model.Owner) model.ImCatalogSnapshot {
	s := catalogAt(seq, owned{})
	for i := 1; i <= n; i++ {
		o := grant(memberB, 0)
		if i == 1 {
			o = first
		}
		name := model.NewTableName("ns", fmt.Sprintf("w%d", i))
		s.Tables[name] = (&model.Table{Name: name, ID: table(i), Owner: o}).Immutable()
	}
	return snap(s)
}

// oneTable returns a machine activated from wideAt's one-table snapshot at seq, owned by node-a at epoch, with the
// proposal on that snapshot that moves the table to node-b pending.
func oneTable(seq, epoch uint64) func(*testing.T) *machine {
	return func(t *testing.T) *machine {
		s := wideAt(seq, 1, grant(memberA, epoch))
		m := activeFrom(s)(t)
		if err := m.propose(t.Context(), planOn(t, m, s, toB)); err != nil {
			t.Fatalf("propose: %v", err)
		}
		return m
	}
}

// movedTo returns oneTable(seq-1, epoch-1) after its proposal's publication at seq activated it: the anchor is at seq
// and the table's only owner is node-b at epoch.
func movedTo(seq, epoch uint64) func(*testing.T) *machine {
	return func(t *testing.T) *machine {
		m := oneTable(seq-1, epoch-1)(t)
		if err := m.activatePending(t.Context(), *m.pending, wideAt(seq, 1, grant(memberB, epoch))); err != nil {
			t.Fatalf("activatePending: %v", err)
		}
		return m
	}
}

// retired returns oneTable(seq, epoch) after its proposal's publication did not commit: revision 1 is retired while
// the only owner is still at epoch.
func retired(seq, epoch uint64) func(*testing.T) *machine {
	return func(t *testing.T) *machine {
		m := oneTable(seq, epoch)(t)
		if err := m.rejectPending(t.Context(), *m.pending, uncommitted); err != nil {
			t.Fatalf("rejectPending: %v", err)
		}
		return m
	}
}

// newAdapter returns a new adapter in generation 1.
func newAdapter(t *testing.T) *stateMachine {
	s, err := newStateMachine(t.Context(), generation1)
	if err != nil {
		t.Fatalf("newStateMachine: %v", err)
	}
	return s
}

// adapterOf returns an adapter whose state is m, as if it had applied m's history.
func adapterOf(t *testing.T, m *machine) *stateMachine {
	return &stateMachine{ctx: context.WithoutCancel(t.Context()), machine: m, snapshot: encoded(t, m)}
}

// encoded returns the snapshot of m.
func encoded(t *testing.T, m *machine) []byte {
	data, err := encodeRaftSnapshot(t.Context(), m)
	if err != nil {
		t.Fatalf("encodeRaftSnapshot: %v", err)
	}
	return data
}

// activating returns the Command that activates ownership from s.
func activating(s model.ImCatalogSnapshot) func(*testing.T) *raft.Command {
	return func(t *testing.T) *raft.Command {
		return command(&raft.Command{
			Operation: &raft.Command_ActivateGeneration{ActivateGeneration: &raft.ActivateGeneration{Snapshot: wireEvidence(evidenceFor(t, s))}},
		})
	}
}

// proposing returns the Command that proposes p.
func proposing(p func(*testing.T) proposal) func(*testing.T) *raft.Command {
	return func(t *testing.T) *raft.Command {
		return command(&raft.Command{Operation: &raft.Command_Propose{Propose: &raft.Propose{Proposal: wireProposal(p(t))}}})
	}
}

// publishing returns the Command that activates p from its publication s.
func publishing(p func(*testing.T) proposal, s model.ImCatalogSnapshot) func(*testing.T) *raft.Command {
	return func(t *testing.T) *raft.Command {
		return command(&raft.Command{Operation: &raft.Command_ActivatePending{
			ActivatePending: &raft.ActivatePending{Proposal: wireProposal(p(t)), Publication: wireEvidence(evidenceFor(t, s))},
		}})
	}
}

// rejecting returns the Command that rejects p after outcome, which is Uncommitted or Conflicted.
func rejecting(p func(*testing.T) proposal, outcome model.TransactionResult) func(*testing.T) *raft.Command {
	return func(t *testing.T) *raft.Command {
		r := &raft.RejectPending{Proposal: wireProposal(p(t))}
		switch outcome.Type() {
		case model.TransactionResultTypeUncommitted:
			r.Outcome = &raft.RejectPending_Uncommitted{Uncommitted: &raft.Uncommitted{}}
		case model.TransactionResultTypeConflicted:
			r.Outcome = &raft.RejectPending_Conflicted{Conflicted: &raft.Conflicted{CurrentSnapshotUuid: outcome.Conflicted().Current.String()}}
		default:
			t.Fatalf("rejecting: outcome %s has no encoding", outcome.Type())
		}
		return command(&raft.Command{Operation: &raft.Command_RejectPending{RejectPending: r}})
	}
}

// command returns c as a version-one Command in generation 1.
func command(c *raft.Command) *raft.Command {
	c.Version, c.GenerationUuid = raftFormat, generation1.String()
	return c
}

// evidenceFor returns s's projection.
func evidenceFor(t *testing.T, s model.ImCatalogSnapshot) evidence {
	ev, err := evidenceOf(t.Context(), s)
	if err != nil {
		t.Fatalf("evidenceOf: %v", err)
	}
	return ev
}

// encode returns the encoding of the Command that c returns.
func encode(c func(*testing.T) *raft.Command) func(*testing.T) []byte {
	return changed(c, func(*raft.Command) {})
}

// changed returns the encoding of the Command that c returns after f changes it.
func changed(c func(*testing.T) *raft.Command, f func(*raft.Command)) func(*testing.T) []byte {
	return func(t *testing.T) []byte {
		cmd := c(t)
		f(cmd)
		return wire(t, cmd)
	}
}

// bytesOf returns a copy of data.
func bytesOf(data []byte) func(*testing.T) []byte {
	return func(*testing.T) []byte { return slices.Clone(data) }
}

// padded returns the encoding of the Command that c returns, preceded by a generation of as many 'a's as make it size
// bytes. The Command's own generation comes later and replaces it, so only the size and the string payload change.
func padded(c func(*testing.T) *raft.Command, size int) func(*testing.T) []byte {
	return func(t *testing.T) []byte {
		cmd := wire(t, c(t))
		n := size - len(cmd) - protowire.SizeTag(2) - protowire.SizeVarint(uint64(size))
		data := protowire.AppendVarint(protowire.AppendTag(make([]byte, 0, size), 2, protowire.BytesType), uint64(n))
		data = append(append(data, bytes.Repeat([]byte{'a'}, n)...), cmd...)
		if len(data) != size {
			t.Fatalf("padded: got %d bytes, want %d", len(data), size)
		}
		return data
	}
}

// snapshotOf returns a reader of what data returns.
func snapshotOf(data func(*testing.T) []byte) func(*testing.T) io.Reader {
	return func(t *testing.T) io.Reader { return bytes.NewReader(data(t)) }
}

// altered returns a reader of stage's snapshot after f changes it.
func altered(stage func(*testing.T) *machine, f func(*raft.Snapshot)) func(*testing.T) io.Reader {
	return func(t *testing.T) io.Reader {
		var s raft.Snapshot
		if err := proto.Unmarshal(encoded(t, stage(t)), &s); err != nil {
			t.Fatalf("proto.Unmarshal: %v", err)
		}
		f(&s)
		return bytes.NewReader(wire(t, &s))
	}
}

// wire returns the deterministic encoding of m.
func wire(t *testing.T, m proto.Message) []byte {
	data, err := proto.MarshalOptions{Deterministic: true}.Marshal(m)
	if err != nil {
		t.Fatalf("proto.Marshal: %v", err)
	}
	return data
}

// detail returns the ErrorDetail of a classification.
func detail(c errors.Category, typ errors.Type, permanent bool) *pb.ErrorDetail {
	return &pb.ErrorDetail{Category: pb.ErrorCategory(c), Kind: pb.ErrorKind(typ), Permanent: permanent}
}

// writer records the snapshot SaveSnapshot writes. It closes stop at its first write, returns err on reaching
// failAfter accepted bytes, or writes one byte fewer than offered when short is set.
type writer struct {
	bytes.Buffer
	stop      chan struct{}
	err       error
	failAfter int
	short     bool
	writes    int
	extra     int
}

// Write records the offered bytes and any capacity beyond them, then applies the configured stream behavior.
func (w *writer) Write(p []byte) (int, error) {
	w.writes++
	w.extra = max(w.extra, cap(p)-len(p))
	if w.stop != nil {
		close(w.stop)
		w.stop = nil
	}
	if remaining := w.failAfter - w.Len(); w.err != nil && remaining <= len(p) {
		n, _ := w.Buffer.Write(p[:remaining])
		return n, w.err
	}
	if w.short {
		p = p[:len(p)-1]
	}
	return w.Buffer.Write(p)
}

// zeros is an endless stream of zero bytes that counts how many it has given.
type zeros struct {
	n int
}

func (z *zeros) Read(p []byte) (int, error) {
	clear(p)
	z.n += len(p)
	return len(p), nil
}

// stream gives data at most n bytes a read, with io.EOF alongside its last bytes, and counts its reads. If stops is
// set, its first read closes done.
type stream struct {
	data  []byte
	n     int
	empty int
	stops bool
	done  chan struct{}
	reads int
}

// Read emits empty successful reads between chunks when configured, and EOF with the last data.
func (s *stream) Read(p []byte) (int, error) {
	s.reads++
	if s.reads%(s.empty+1) != 0 {
		return 0, nil
	}
	if s.stops && s.reads == 1 {
		close(s.done)
	}
	n := copy(p, s.data[:min(s.n, len(s.data))])
	s.data = s.data[n:]
	if len(s.data) == 0 {
		return n, io.EOF
	}
	return n, nil
}

// faultAtEOF replaces a clean end of stream with a failure without changing any counts or bytes.
type faultAtEOF struct {
	io.Reader
	fault error
}

// Read preserves a final data-bearing read's byte count when substituting the fault.
func (r faultAtEOF) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	if err == io.EOF {
		err = r.fault
	}
	return n, err
}

// reportedCount is a reader that violates the io.Reader byte-count contract.
type reportedCount int

// Read reports the deliberately invalid byte count without supplying any data.
func (n reportedCount) Read([]byte) (int, error) { return int(n), nil }

// streamOf returns a stream of stage's snapshot in parts reads.
func streamOf(stage func(*testing.T) *machine, parts int, stops bool) func(*testing.T) io.Reader {
	return func(t *testing.T) io.Reader {
		data := encoded(t, stage(t))
		return &stream{data: data, n: (len(data) + parts - 1) / parts, stops: stops}
	}
}
