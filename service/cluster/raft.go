package cluster

import (
	"bytes"
	"fmt"
	"io"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/raft"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/required"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/chans"
	"github.com/gostdlib/base/values/immutable"
	"github.com/gostdlib/base/values/sizes"
	sm "github.com/lni/dragonboat/v3/statemachine"
)

// raftChunk is the most bytes SaveSnapshot writes, or RecoverFromSnapshot reads, between checks of the stop channel.
const raftChunk = sizes.MiB

// maxEmptySnapshotReads bounds consecutive reads that deliver neither bytes nor an error.
const maxEmptySnapshotReads = 100

// stateMachine applies one generation's Raft log of ownership Commands to the deterministic ownership core, as
// Dragonboat's regular IStateMachine. It is the adapter's mechanics only: it trusts the provenance of what is
// proposed, as the core does, and it neither proposes, publishes, admits writes nor recovers a generation.
//
// Dragonboat serializes Update, RecoverFromSnapshot and Close against Lookup and SaveSnapshot, which may run
// concurrently with each other, so the adapter needs no lock: only Update and RecoverFromSnapshot replace its state.
// Every callback is deterministic over its input and state: none consults a clock, randomness, a local budget or a
// context's cancellation.
type stateMachine struct {
	// ctx only annotates errors, since Dragonboat's callbacks take no context. It is never canceled.
	ctx     context.Context
	machine *machine
	// snapshot is the canonical encoding of machine, which SaveSnapshot writes and Lookup returns for a stateQuery.
	// It is never modified: Update and RecoverFromSnapshot replace it, together with machine, by a new encoding.
	snapshot []byte
}

var _ sm.IStateMachine = (*stateMachine)(nil)

// ownerQuery asks Lookup for the active owner of table.
type ownerQuery struct {
	table model.TableID
}

// stateQuery asks Lookup for the complete ownership state: the canonical Snapshot that SaveSnapshot writes.
type stateQuery struct{}

// newStateMachine returns the adapter of a new, inactive ownership machine for generation, which must not be zero.
func newStateMachine(ctx context.Context, generation model.GenerationID) (*stateMachine, error) {
	ctx = context.WithoutCancel(ctx)
	m, err := newMachine(ctx, generation)
	if err != nil {
		return nil, err
	}
	snapshot, err := encodeRaftSnapshot(ctx, m)
	if err != nil {
		return nil, err
	}
	return &stateMachine{ctx: ctx, machine: m, snapshot: snapshot}, nil
}

// Update implements sm.IStateMachine by applying cmd, a Command. Dragonboat halts the replica on an error, so Update
// returns one only for a failure no replica can apply past; any other refusal is the result. The result's Value is a
// raft.Status: APPLIED with no Data, or REJECTED with Data that is the deterministic encoding of the rejection's
// iceflow.ErrorDetail, which carries its classification but no diagnostics. A rejected Command changes nothing.
//
// cmd is decoded and applied to a detached copy of the state. An accepted replay that changes nothing retains
// the installed Snapshot. A changed state must encode within the codec's ceilings before replacing the old one;
// otherwise the Command is rejected as a permanent Resource/ResourceExhausted error. Update does not retain cmd.
func (s *stateMachine) Update(cmd []byte) (sm.Result, error) {
	next, snapshot, err := s.apply(cmd)
	if err == nil {
		s.machine, s.snapshot = next, snapshot
		return sm.Result{Value: uint64(raft.Status_STATUS_APPLIED)}, nil
	}
	data, err := marshalRaft(s.ctx, errors.Details(err))
	if err != nil {
		return sm.Result{}, err
	}
	return sm.Result{Value: uint64(raft.Status_STATUS_REJECTED), Data: data}, nil
}

// apply returns the state after cmd and its encoding, leaving s unchanged. The core's transitions replace rather than
// modify the owner maps and pending proposal, so a shallow copy of the machine is detached from it.
func (s *stateMachine) apply(cmd []byte) (*machine, []byte, error) {
	t, err := decodeCommand(s.ctx, cmd, s.machine.generation)
	if err != nil {
		return nil, nil, err
	}
	next := *s.machine
	if err := t(s.ctx, &next); err != nil {
		return nil, nil, err
	}
	old := s.machine
	if next.generation == old.generation && next.anchor == old.anchor && next.revision == old.revision &&
		next.activated == old.activated && next.pending == old.pending && sameOwners(next.active, old.active) {
		return old, s.snapshot, nil
	}
	snapshot, err := encodeRaftSnapshot(s.ctx, &next)
	if err != nil {
		return nil, nil, err
	}
	return &next, snapshot, nil
}

// Lookup implements sm.IStateMachine. For an ownerQuery it returns the table's active owner as a model.Owner; it
// fails while ownership is inactive and for a table without an active owner, and never returns a pending owner. For a
// stateQuery it returns the complete state, including any pending proposal and the revisions, as an
// immutable.Slice[byte] around the adapter's own canonical Snapshot. Lookup neither copies nor encodes it and never
// fails; as the Snapshot is never modified, the result stays valid and unchanged after Lookup returns, even once a
// later Update replaces the state. An inactive state is a valid Snapshot, not an active ownership, and the Snapshot is
// neither a permit nor a change of state. Any other query is a permanent InvalidArgument error. Lookup reads local
// state: only a read through NodeHost.SyncRead is linearizable, and even that is not a write permit.
func (s *stateMachine) Lookup(query any) (any, error) {
	switch q := query.(type) {
	case ownerQuery:
		o, err := s.machine.owner(s.ctx, q.table)
		if err != nil {
			return nil, err
		}
		return o, nil
	case stateQuery:
		return immutable.NewSlice(s.snapshot), nil
	}
	return nil, errors.ErrInvalidArgument(s.ctx, fmt.Errorf("ownership lookup of %T is unsupported", query))
}

// SaveSnapshot implements sm.IStateMachine by writing the canonical Snapshot of the state, in chunks of at most
// raftChunk bytes, without external files. Each borrowed slice's capacity is limited to its length; the writer must
// neither change its bytes nor retain it. SaveSnapshot checks done before writing and after each successful chunk.
// A failed or short write takes precedence over a stop during that write. An observed stop returns sm.ErrSnapshotStopped
// itself, as Dragonboat compares it by identity; a nil done never stops it. It
// returns Dragonboat's own stop, abort and streaming errors that w reports unwrapped too, and any other write
// failure, including a short write, as an error. A missing writer is invalid even if the interface holds a typed nil.
func (s *stateMachine) SaveSnapshot(w io.Writer, _ sm.ISnapshotFileCollection, done <-chan struct{}) error {
	if stopped(done) {
		return sm.ErrSnapshotStopped
	}
	if required.Missing(w) {
		return invalid(s.ctx, "missing ownership snapshot writer")
	}
	for data := s.snapshot; len(data) != 0; {
		size := min(len(data), raftChunk)
		chunk := data[:size:size]
		n, err := w.Write(chunk)
		switch {
		case err != nil:
			return snapshotError(s.ctx, "writing", err)
		case n != len(chunk):
			return snapshotError(s.ctx, "writing", io.ErrShortWrite)
		}
		data = data[n:]
		if stopped(done) {
			return sm.ErrSnapshotStopped
		}
	}
	return nil
}

// RecoverFromSnapshot implements sm.IStateMachine by replacing the state with the Snapshot r holds, which must be a
// complete, valid Snapshot of the adapter's generation, as decodeRaftSnapshot requires, of at most maxRaftBytes. It
// reads at most one byte more, in chunks of at most raftChunk bytes. A stop observed before a read, after a valid
// read (including EOF), or before replacing the state returns sm.ErrSnapshotStopped itself; a nil done never stops it.
// Missing readers (including typed nils), external files, invalid stream counts and 100 consecutive empty reads are refused.
// After a complete read, bytes identical to the installed canonical image need no decoding or state replacement.
// Other inputs are decoded and canonicalized before replacement. On failure the state is unchanged.
// The read-count bound cannot interrupt a blocked Read.
func (s *stateMachine) RecoverFromSnapshot(r io.Reader, files []sm.SnapshotFile, done <-chan struct{}) error {
	if stopped(done) {
		return sm.ErrSnapshotStopped
	}
	if len(files) != 0 {
		return invalid(s.ctx, "ownership snapshot has %d external files, not none", len(files))
	}
	if required.Missing(r) {
		return invalid(s.ctx, "missing ownership snapshot reader")
	}
	data, err := s.read(r, done)
	if err != nil {
		return err
	}
	if bytes.Equal(data, s.snapshot) {
		if stopped(done) {
			return sm.ErrSnapshotStopped
		}
		return nil
	}
	m, err := decodeRaftSnapshot(s.ctx, data, s.machine.generation)
	if err != nil {
		return err
	}
	snapshot, err := checkedSnapshot(s.ctx, m, data)
	if err != nil {
		return err
	}
	if stopped(done) {
		return sm.ErrSnapshotStopped
	}
	s.machine, s.snapshot = m, snapshot
	return nil
}

// read reads all of r, but at most maxRaftBytes+1 bytes, failing if it holds more than maxRaftBytes. It checks done
// before each read and before retaining returned bytes, and refuses a stalled stream without treating an empty read
// as EOF. While full chunks match the installed immutable prefix, read reuses its scratch buffer without a
// lookahead read between chunks. At EOF a matching prefix may borrow the installed bytes with length and
// capacity limited to the received length; a proper prefix still requires decoding. The caller must not
// modify the result. When a full chunk cannot reuse the installed prefix,
// a one-byte lookahead distinguishes a final chunk from a stream that needs more room. Capacity grows
// at most fourfold per expansion, in chunks of at most raftChunk. An overflow byte never enters the image.
func (s *stateMachine) read(r io.Reader, done <-chan struct{}) ([]byte, error) {
	var full [][]byte
	var probe []byte
	buf := make([]byte, 4*sizes.KiB)
	used, total, empty := 0, 0, 0
	matched := 0
	for {
		if stopped(done) {
			return nil, sm.ErrSnapshotStopped
		}
		if used == len(buf) && full == nil && total < maxRaftBytes && bytes.HasPrefix(s.snapshot[matched:], buf) {
			matched = total
			buf = buf[:min(len(buf), maxRaftBytes-total)]
			used = 0
		}
		chunk := buf[used:]
		if len(chunk) == 0 {
			if probe == nil {
				probe = make([]byte, 1)
			}
			chunk = probe
		}
		n, err := r.Read(chunk)
		if err != nil && err != io.EOF {
			return nil, snapshotError(s.ctx, "reading", err)
		}
		if n < 0 || n > len(chunk) {
			return nil, snapshotError(s.ctx, "reading", fmt.Errorf("invalid count %d for %d bytes", n, len(chunk)))
		}
		if stopped(done) {
			return nil, sm.ErrSnapshotStopped
		}
		if n > maxRaftBytes-total {
			return nil, invalid(s.ctx, "ownership snapshot is more than %d bytes", maxRaftBytes)
		}
		if used == len(buf) && n > 0 {
			if full == nil && matched != 0 {
				full = append(full, s.snapshot[:matched])
			}
			full = append(full, buf)
			room := min(3*total, raftChunk, maxRaftBytes-total)
			if err == io.EOF {
				room = n
			}
			buf = make([]byte, room)
			copy(buf, chunk[:n])
			used = 0
		}
		used += n
		total += n
		switch {
		case err == io.EOF:
			if full == nil {
				if bytes.HasPrefix(s.snapshot[matched:], buf[:used]) {
					return s.snapshot[:total:total], nil
				}
				if matched == 0 {
					return buf[:used:used], nil
				}
				full = append(full, s.snapshot[:matched])
			}
			return bytes.Join(append(full, buf[:used]), nil), nil
		case n == 0:
			empty++
			if empty >= maxEmptySnapshotReads {
				return nil, snapshotError(s.ctx, "reading", io.ErrNoProgress)
			}
		default:
			empty = 0
		}
	}
}

// Close implements sm.IStateMachine. The adapter holds no external resources, so Close changes nothing, and Lookup
// still reads the same state after it.
func (s *stateMachine) Close() error {
	return nil
}

// stopped reports whether done is closed or signaled. A nil done is never stopped.
func stopped(done <-chan struct{}) bool {
	if done == nil {
		return false
	}
	_, ok, closed := chans.TryGet(done)
	return ok || closed
}

// snapshotError is a failure of the snapshot stream, which is not the adapter's to retry. Dragonboat's own stop,
// abort and streaming errors are returned unwrapped, as it compares them by identity.
func snapshotError(ctx context.Context, op string, err error) error {
	for _, sentinel := range []error{sm.ErrSnapshotStopped, sm.ErrSnapshotAborted, sm.ErrSnapshotStreaming} {
		if errors.Is(err, sentinel) {
			return sentinel
		}
	}
	return errors.E(ctx, errors.CatInternal, errors.TypeInternal, fmt.Errorf("%s the ownership snapshot: %w", op, err))
}

// resultError is the outcome of an Update that reported r: nil for an applied Command, or the rejection that r
// carries, restored by errors.FromDetail with its classification and permanence but not its diagnostics. Anything
// else is a protocol failure and a permanent Internal error, never success: a Value that is not exactly APPLIED or
// REJECTED, including one that only its low bits make so; an APPLIED result with Data; and a REJECTED one whose Data
// is missing, is not a strictly valid ErrorDetail encoding, or names a constraint or redirect, which no ownership
// rejection has. A detail whose classification is not valid is a permanent Internal error too.
func resultError(ctx context.Context, r sm.Result) error {
	switch r.Value {
	case uint64(raft.Status_STATUS_APPLIED):
		if len(r.Data) != 0 {
			return protocolError(ctx, "applied ownership command has %d bytes of result data", len(r.Data))
		}
		return nil
	case uint64(raft.Status_STATUS_REJECTED):
		var d pb.ErrorDetail
		if len(r.Data) == 0 {
			return protocolError(ctx, "rejected ownership command has no error detail")
		}
		if err := unmarshalRaft(r.Data, &d); err != nil {
			return protocolError(ctx, "rejected ownership command's error detail: %w", err)
		}
		if d.GetConstraintId() != "" || d.GetRedirect() != nil {
			return protocolError(ctx, "rejected ownership command's error detail names a constraint or redirect")
		}
		return errors.FromDetail(ctx, &d, errors.New("ownership command rejected"))
	}
	return protocolError(ctx, "ownership command result status %d is unknown", r.Value)
}

// protocolError is a response the ownership protocol does not have: a permanent Internal error, never success.
func protocolError(ctx context.Context, format string, a ...any) error {
	return errors.E(ctx, errors.CatInternal, errors.TypeInternal, errors.Join(fmt.Errorf(format, a...), errors.ErrPermanent))
}
