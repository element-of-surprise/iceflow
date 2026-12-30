package cluster

import (
	"bytes"
	"encoding/binary"
	"io"
	"math/rand/v2"
	"net"
	"runtime"
	"strconv"
	"syscall"
	"testing"
	"testing/iotest"
	"time"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/values/chans"
	"github.com/gostdlib/base/values/sizes"
	"github.com/lni/dragonboat/v3"
	"github.com/lni/dragonboat/v3/config"
	"github.com/lni/dragonboat/v3/raftio"
	sm "github.com/lni/dragonboat/v3/statemachine"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

const (
	// clusterID and nodeID identify the probe's only replica.
	clusterID = 1
	nodeID    = 1
	// loopback keeps the probe's listener off every external interface.
	loopback = "127.0.0.1"
	// firstPort and lastPort bound the IANA dynamic port range the probe draws its listen port from.
	firstPort = 49152
	lastPort  = 65535
	// bindAttempts bounds the random ports the probe tries; only a port already in use is retried.
	bindAttempts = 4
	// bound limits each startup, call and shutdown step.
	bound = 10 * time.Second
	// maxSnapshot covers the one-byte field tag and the longest encoded uint64.
	maxSnapshot = 1 + binary.MaxVarintLen64
)

// TestNodeHost exercises released Dragonboat on this toolchain and root dependency graph: one NodeHost on real Pebble
// elects its only replica, commits a proposal, serves a linearizable read, saves a snapshot that the replica recovers
// instead of replaying the proposal when it is restarted inside the same NodeHost, and shuts down. It runs only on
// Linux; see newNodeHost.
func TestNodeHost(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Fatalf("TestNodeHost: runs only on linux, got %s: the fixture's random loopback port policy is established "+
			"only for Linux bind semantics; this restricts the fixture, not Dragonboat", runtime.GOOS)
	}
	t.Parallel()

	const proposed = 42
	l := &leader{updated: make(chan struct{}, 1)}
	nh := newNodeHost(t, l)
	// NodeHost.Stop panics if called twice, so the cleanup only stops a NodeHost the test has not.
	stopped := false
	t.Cleanup(func() {
		if !stopped {
			within(t, "NodeHost.Stop", nh.Stop)
		}
	})

	first := start(t, nh, map[uint64]dragonboat.Target{nodeID: nh.RaftAddress()})
	term := l.await(t, 0)

	cmd, err := proto.Marshal(wrapperspb.UInt64(proposed))
	if err != nil {
		t.Fatalf("TestNodeHost: marshaling the proposal: %v", err)
	}
	// The proposal sets an absolute value, so it is idempotent; it is still made once and never retried.
	ctx, cancel := context.WithTimeout(t.Context(), bound)
	res, err := nh.SyncPropose(ctx, nh.GetNoOPSession(clusterID), cmd)
	cancel()
	if err != nil {
		t.Fatalf("TestNodeHost: SyncPropose: %v", err)
	}
	if res.Value != proposed {
		t.Fatalf("TestNodeHost: SyncPropose: got result %d, want %d", res.Value, proposed)
	}
	if got, want := read(t, nh, clusterID), (state{value: proposed, updates: 1}); got != want {
		t.Fatalf("TestNodeHost: read after the proposal: got %+v, want %+v", got, want)
	}

	ctx, cancel = context.WithTimeout(t.Context(), bound)
	_, err = nh.SyncRequestSnapshot(ctx, clusterID, dragonboat.DefaultSnapshotOption)
	cancel()
	if err != nil {
		t.Fatalf("TestNodeHost: SyncRequestSnapshot: %v", err)
	}

	// Restarting the replica inside the same live NodeHost and process exercises Dragonboat's snapshot recovery. It
	// is not a new process incarnation and does not show that a process may restart from old files.
	within(t, "StopCluster", func() { err = nh.StopCluster(clusterID) })
	if err != nil {
		t.Fatalf("TestNodeHost: StopCluster: %v", err)
	}
	// Dragonboat closes a stopped replica's state machine only once every engine worker has unloaded the replica;
	// restarting it before then returns ErrClusterAlreadyExist.
	awaitClosed(t, first, "the stopped replica's state machine")

	second := start(t, nh, nil)
	l.await(t, term)
	if got, want := read(t, nh, clusterID), (state{value: proposed, recovered: true}); got != want {
		t.Fatalf("TestNodeHost: read after the restart: got %+v, want %+v", got, want)
	}

	stopped = true
	within(t, "NodeHost.Stop", nh.Stop)
	awaitClosed(t, second, "the restarted replica's state machine")
	ctx, cancel = context.WithTimeout(t.Context(), bound)
	defer cancel()
	if _, err := nh.SyncRead(ctx, clusterID, nil); !errors.Is(err, dragonboat.ErrClosed) {
		t.Errorf("TestNodeHost: SyncRead after Stop: got err %v, want %v", err, dragonboat.ErrClosed)
	}
}

// newNodeHost creates a NodeHost that reports leader updates to l and listens on a random loopback port from the
// dynamic range. Dragonboat 3.3.8 rejects port 0 and cannot report a kernel-chosen port, so its own listener binds
// the chosen port directly; no reservation is released beforehand. A port in use is logged and retried with another
// port in a fresh directory, because a NodeHostDir is bound to its address, up to bindAttempts times; any other
// error fails the test. Retrying is safe because NewNodeHost stops its partial NodeHost, closing its LogDB and engine
// and unlocking its directory, before returning the listener's error.
func newNodeHost(t *testing.T, l raftio.IRaftEventListener) *dragonboat.NodeHost {
	t.Helper()
	inUse := make([]string, 0, bindAttempts)
	for attempt := 1; attempt <= bindAttempts; attempt++ {
		addr := net.JoinHostPort(loopback, strconv.Itoa(firstPort+rand.IntN(lastPort-firstPort+1)))
		cfg := nodeHostConfig(t.TempDir(), addr, l)
		var nh *dragonboat.NodeHost
		var err error
		within(t, "NewNodeHost", func() { nh, err = dragonboat.NewNodeHost(cfg) })
		switch {
		case err == nil:
			t.Logf("NewNodeHost: listening on %s at attempt %d of %d", addr, attempt, bindAttempts)
			return nh
		case errors.Is(err, syscall.EADDRINUSE):
			t.Logf("NewNodeHost: attempt %d of %d: %s is in use: %v", attempt, bindAttempts, addr, err)
			inUse = append(inUse, addr)
		default:
			t.Fatalf("NewNodeHost(RaftAddress %q): %v", addr, err)
		}
	}
	t.Fatalf("NewNodeHost: all %d random loopback addresses were in use: %v", bindAttempts, inUse)
	return nil
}

// nodeHostConfig configures one NodeHost rooted at dir and listening on addr that reports leader updates to l. It
// sets the public LogDB, engine shard and queue size controls small: the default LogDB may use up to 8 GiB, and even
// the tiny profile sizes 16 shards. These bound only what the public configuration exposes; internal buffers and
// queues keep their library defaults, so this is not a hard limit on the process's memory.
func nodeHostConfig(dir, addr string, l raftio.IRaftEventListener) config.NodeHostConfig {
	// One shard of the tiny profile holds at most 4 memtables of 4 MiB.
	logDB := config.GetTinyMemLogDBConfig()
	logDB.Shards = 1
	logDB.MaxSaveBufferSize = sizes.MiB
	return config.NodeHostConfig{
		DeploymentID:        1,
		NodeHostDir:         dir,
		RTTMillisecond:      10,
		RaftAddress:         addr,
		RaftEventListener:   l,
		MaxSendQueueSize:    sizes.MiB,
		MaxReceiveQueueSize: sizes.MiB,
		Expert: config.ExpertConfig{
			Engine: config.EngineConfig{ExecShards: 1, CommitShards: 1, ApplyShards: 1, SnapshotShards: 1, CloseShards: 1},
			LogDB:  logDB,
		},
	}
}

// replicaConfig configures the probe replica. It elects itself after 10 to 20 ticks of 10ms, takes snapshots only
// when requested because SnapshotEntries is zero, and bounds its in-memory log.
func replicaConfig() config.Config {
	return config.Config{
		ClusterID:       clusterID,
		NodeID:          nodeID,
		ElectionRTT:     10,
		HeartbeatRTT:    1,
		MaxInMemLogSize: sizes.MiB,
	}
}

// start starts the probe replica on nh, bootstrapping it with members or restarting it when members is nil, and
// returns the state machine the library created for it.
func start(t *testing.T, nh *dragonboat.NodeHost, members map[uint64]dragonboat.Target) *probe {
	t.Helper()
	return startReplica(t, nh, members, false, replicaConfig())
}

// startReplica starts the replica cfg configures on nh and returns the state machine the library created for it. The
// replica bootstraps with members, joins a running shard without members when join is set, or otherwise restarts from
// nh's local state when members is nil.
func startReplica(t *testing.T, nh *dragonboat.NodeHost, members map[uint64]dragonboat.Target, join bool, cfg config.Config) *probe {
	t.Helper()
	var p *probe
	create := func(uint64, uint64) sm.IStateMachine {
		p = &probe{closed: make(chan struct{})}
		return p
	}
	var err error
	within(t, "StartCluster", func() { err = nh.StartCluster(members, join, create, cfg) })
	if err != nil {
		t.Fatalf("StartCluster(shard %d, replica %d): %v", cfg.ClusterID, cfg.NodeID, err)
	}
	return p
}

// read linearizably reads the state of nh's replica of shard.
func read(t *testing.T, nh *dragonboat.NodeHost, shard uint64) state {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), bound)
	defer cancel()
	v, err := nh.SyncRead(ctx, shard, nil)
	if err != nil {
		t.Fatalf("SyncRead(shard %d) through %s: %v", shard, nh.RaftAddress(), err)
	}
	s, ok := v.(state)
	if !ok {
		t.Fatalf("SyncRead: got %T, want state", v)
	}
	return s
}

// awaitClosed waits up to bound for the library to close p, failing the test as what if it does not.
func awaitClosed(t *testing.T, p *probe, what string) {
	t.Helper()
	// A cleanup waits after the test's context is canceled, so the wait does not depend on it.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), bound)
	defer cancel()
	if _, r := chans.Get(ctx, p.closed); r != chans.ResultClosed {
		t.Fatalf("%s was not closed within %v", what, bound)
	}
}

// within runs f on the pool and waits up to bound for it to return. NewNodeHost, StartCluster, StopCluster and
// NodeHost.Stop take no context, so one that overruns fails the test and is left running rather than joined:
// Group.Wait cannot be bounded.
func within(t *testing.T, what string, f func()) {
	t.Helper()
	// The cleanup's NodeHost.Stop runs after the test's context is canceled, so neither f nor the wait depends on it.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), bound)
	defer cancel()
	g := context.Pool(ctx).Group()
	done := make(chan struct{})
	g.Go(ctx, func(context.Context) error {
		defer close(done)
		f()
		return nil
	})
	if _, r := chans.Get(ctx, done); r != chans.ResultClosed {
		t.Fatalf("%s did not return within %v; not joining it", what, bound)
	}
	if err := g.Wait(ctx); err != nil {
		t.Fatalf("%s: %v", what, err)
	}
}

// leader records the probe replica's latest leader update. Dragonboat calls LeaderUpdated on its single event
// goroutine, which must not block, so an update replaces the last one and signals a waiter without blocking.
type leader struct {
	mu     sync.Mutex
	latest raftio.LeaderInfo
	// updated holds one pending signal; a full channel already tells the waiter to look at latest.
	updated chan struct{}
}

// LeaderUpdated implements raftio.IRaftEventListener.
func (l *leader) LeaderUpdated(info raftio.LeaderInfo) {
	l.mu.Lock()
	l.latest = info
	l.mu.Unlock()
	chans.TryPut(l.updated, struct{}{})
}

// await waits up to bound for the probe replica to lead a term after term and returns the term it leads.
func (l *leader) await(t *testing.T, term uint64) uint64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), bound)
	defer cancel()
	for {
		l.mu.Lock()
		info := l.latest
		l.mu.Unlock()
		if info.ClusterID == clusterID && info.LeaderID == nodeID && info.Term > term {
			return info.Term
		}
		if _, r := chans.Get(ctx, l.updated); !r.OK() {
			t.Fatalf("replica %d did not lead a term after %d within %v; latest update %+v", nodeID, term, bound, info)
		}
	}
}

// probe is a one-register state machine that shows Dragonboat driving an IStateMachine; it is not the ownership
// model. The library serializes Update and RecoverFromSnapshot against Lookup and SaveSnapshot, so probe needs no
// lock of its own.
type probe struct {
	// value is the last value proposed.
	value uint64
	// updates counts the proposals this instance applied.
	updates uint64
	// recovered reports that this instance recovered value from a snapshot.
	recovered bool
	// closed is closed when the library closes this instance.
	closed chan struct{}
}

// state is a read of a probe.
type state struct {
	value     uint64
	updates   uint64
	recovered bool
}

// Update implements sm.IStateMachine by setting the proposed value. It does not retain cmd.
func (p *probe) Update(cmd []byte) (sm.Result, error) {
	var v wrapperspb.UInt64Value
	if err := proto.Unmarshal(cmd, &v); err != nil {
		return sm.Result{}, err
	}
	p.value = v.GetValue()
	p.updates++
	return sm.Result{Value: p.value}, nil
}

// Lookup implements sm.IStateMachine by returning the probe's state.
func (p *probe) Lookup(any) (any, error) {
	return state{value: p.value, updates: p.updates, recovered: p.recovered}, nil
}

// snapshotStopped reports a closed Dragonboat stop channel; a nil channel never signals a stop.
func snapshotStopped(done <-chan struct{}) bool {
	if done == nil {
		return false
	}
	_, _, closed := chans.TryGet(done)
	return closed
}

// SaveSnapshot writes the UInt64Value value field even for zero, so no valid snapshot has an empty encoding.
// A stop observed after a successful write is reported to Dragonboat by identity; the bytes may have been written.
func (p *probe) SaveSnapshot(w io.Writer, _ sm.ISnapshotFileCollection, done <-chan struct{}) error {
	if snapshotStopped(done) {
		return sm.ErrSnapshotStopped
	}
	b := protowire.AppendVarint(protowire.AppendTag(nil, 1, protowire.VarintType), p.value)
	n, err := w.Write(b)
	if err != nil {
		return err
	}
	if n != len(b) {
		return io.ErrShortWrite
	}
	if snapshotStopped(done) {
		return sm.ErrSnapshotStopped
	}
	return nil
}

// RecoverFromSnapshot installs only a complete snapshot consisting of one minimally encoded UInt64Value value
// field and no external files. It checks for stop before inspecting files, between reads and before installation,
// returning Dragonboat's stop sentinel unwrapped. It cannot interrupt a blocked read.
func (p *probe) RecoverFromSnapshot(r io.Reader, files []sm.SnapshotFile, done <-chan struct{}) error {
	if snapshotStopped(done) {
		return sm.ErrSnapshotStopped
	}
	if len(files) != 0 {
		return errors.New("probe register snapshot cannot contain external files")
	}
	var buf [maxSnapshot + 1]byte
	var used, empty int
	for {
		if snapshotStopped(done) {
			return sm.ErrSnapshotStopped
		}
		n, err := r.Read(buf[used:])
		if err != nil && err != io.EOF {
			return err
		}
		if n < 0 || n > len(buf)-used {
			return errors.New("invalid probe snapshot read count")
		}
		if snapshotStopped(done) {
			return sm.ErrSnapshotStopped
		}
		used += n
		if used > maxSnapshot {
			return errors.New("probe snapshot exceeds the encoded register size")
		}
		if err == io.EOF {
			break
		}
		if n == 0 {
			empty++
			if empty == 100 {
				return io.ErrNoProgress
			}
		} else {
			empty = 0
		}
	}
	field, typ, tag := protowire.ConsumeTag(buf[:used])
	if tag != 1 || field != 1 || typ != protowire.VarintType {
		return errors.New("probe snapshot has no explicit register value")
	}
	v, n := protowire.ConsumeVarint(buf[tag:used])
	if n != used-tag || n != protowire.SizeVarint(v) {
		return errors.New("probe snapshot is not one complete register value")
	}
	if snapshotStopped(done) {
		return sm.ErrSnapshotStopped
	}
	p.value = v
	p.recovered = true
	return nil
}

// probeWrite injects one synchronous stream outcome without starting a NodeHost.
type probeWrite func([]byte) (int, error)

// Write invokes the stream callback with the bytes supplied by the probe.
func (w probeWrite) Write(b []byte) (int, error) { return w(b) }

// probeRead supplies a scripted stream observation to the register fixture.
type probeRead func([]byte) (int, error)

// Read delegates one request to the scripted reader.
func (r probeRead) Read(p []byte) (int, error) { return r(p) }

// TestProbeSnapshot checks short writes, stops during stream I/O and refusal of external files without a live Raft group.
// A writer failure survives a simultaneous stop, even when the writer reports consuming every byte.
// A reader reporting a negative count at EOF cannot retract a previously delivered trailing byte.
func TestProbeSnapshot(t *testing.T) {
	t.Parallel()
	src := probe{value: 42}
	var saved bytes.Buffer
	if err := src.SaveSnapshot(&saved, nil, nil); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name    string
		trailer bool
		count   int
		wantErr bool
	}{
		{"Success: clean EOF after register", false, 0, false},
		{"Error: clean EOF after trailing byte", true, 0, true},
		{"Error: negative EOF count after trailing byte", true, -1, true},
	} {
		wire := bytes.Clone(saved.Bytes())
		if test.trailer {
			wire = append(wire, 0)
		}
		calls := 0
		r := probeRead(func(p []byte) (int, error) {
			calls++
			if calls == 1 {
				return copy(p, wire), nil
			}
			if calls != 2 {
				t.Fatalf("%s: unexpected read %d", test.name, calls)
			}
			return test.count, io.EOF
		})
		dst := probe{value: 9, updates: 3}
		want := dst
		if !test.wantErr {
			want.value, want.recovered = src.value, true
		}
		if err := dst.RecoverFromSnapshot(r, nil, nil); (err != nil) != test.wantErr || calls != 2 || dst != want {
			t.Fatalf("%s: %d reads, state %+v, error %v; want %+v", test.name, calls, dst, err, want)
		}
	}
	closed := make(chan struct{})
	close(closed)
	for _, stop := range []<-chan struct{}{nil, closed} {
		dst := probe{value: 9}
		r := bytes.NewReader(saved.Bytes())
		err := dst.RecoverFromSnapshot(r, []sm.SnapshotFile{{FileID: 1}}, stop)
		if err == nil || (err == sm.ErrSnapshotStopped) != (stop != nil) || dst.recovered || dst.value != 9 || r.Len() != saved.Len() {
			t.Fatalf("unexpected recovery with external file: stopped %t, remaining %d, value %d, error %v", stop != nil, r.Len(), dst.value, err)
		}
	}
	for _, test := range []struct {
		name           string
		short, stop    bool
		fault, wantErr error
	}{
		{"Success: complete write", false, false, nil, nil},
		{"Error: short write without a writer error", true, false, nil, io.ErrShortWrite},
		{"Error: stop during complete write", false, true, nil, sm.ErrSnapshotStopped},
		{"Error: short write fails as stop arrives", true, true, io.ErrClosedPipe, io.ErrClosedPipe},
		{"Error: complete count with writer failure as stop arrives", false, true, io.ErrClosedPipe, io.ErrClosedPipe},
	} {
		done := make(chan struct{})
		calls := 0
		before := src
		w := probeWrite(func(b []byte) (int, error) {
			calls++
			if calls != 1 || !bytes.Equal(b, saved.Bytes()) {
				t.Fatalf("%s: unexpected write %d of %x", test.name, calls, b)
			}
			if test.stop {
				close(done)
			}
			if test.short {
				return len(b) - 1, test.fault
			}
			return len(b), test.fault
		})
		if err := src.SaveSnapshot(w, nil, done); err != test.wantErr || calls != 1 || src != before {
			t.Fatalf("%s: %d writes, state %+v, error %v", test.name, calls, src, err)
		}
	}
	stopOnWrite := func(done chan struct{}) probeWrite {
		return func(b []byte) (int, error) {
			close(done)
			return len(b), nil
		}
	}
	done := make(chan struct{})
	dst := probe{value: 9}
	// Once the first read closes done, recovery must not ask for even the terminal read.
	reader := io.MultiReader(io.TeeReader(&saved, stopOnWrite(done)), iotest.ErrReader(io.ErrClosedPipe))
	if err := dst.RecoverFromSnapshot(reader, nil, done); err != sm.ErrSnapshotStopped ||
		dst.recovered || dst.value != 9 {
		t.Fatalf("stop during recovery: value %d, recovered %t, error %v", dst.value, dst.recovered, err)
	}
	empty := 0
	stalled := probeRead(func([]byte) (int, error) {
		empty++
		if empty > 100 {
			t.Fatal("recovery continued reading a stalled stream")
		}
		return 0, nil
	})
	if err := dst.RecoverFromSnapshot(stalled, nil, nil); err != io.ErrNoProgress || dst.recovered || dst.value != 9 {
		t.Fatalf("stalled recovery: value %d, recovered %t, error %v", dst.value, dst.recovered, err)
	}
	saved.Reset()
	if err := src.SaveSnapshot(&saved, nil, nil); err != nil {
		t.Fatal(err)
	}
	if err := dst.RecoverFromSnapshot(iotest.DataErrReader(&saved), nil, nil); err != nil || !dst.recovered || dst.value != 42 {
		t.Fatalf("final bytes with EOF: value %d, recovered %t, error %v", dst.value, dst.recovered, err)
	}
}

// TestProbeSnapshotProgress delivers the largest register one byte at a time, each after 99 empty reads. Only an exact
// EOF permits installation. If the final byte arrives without EOF, one byte of lookahead distinguishes the exact
// maximum from overflow, even when the extra byte arrives with EOF. A stop during that last read prevents installation
// on clean EOF but does not mask a read failure. Lookahead accepts EOF after 99 empty reads but refuses the hundredth
// empty read before requesting EOF. Each refusal preserves the complete prior state.
func TestProbeSnapshotProgress(t *testing.T) {
	t.Parallel()
	const value = ^uint64(0)
	wire := binary.AppendUvarint([]byte{8}, value)
	tests := []struct {
		name    string
		final   error
		wantErr bool
		trailer bool
		empty   int
		extra   bool
		stop    bool
	}{
		{name: "Success: final byte with EOF", final: io.EOF},
		{name: "Success: separate EOF after maximum frame", trailer: true, final: io.EOF},
		{name: "Success: lookahead EOF after 99 empty reads", trailer: true, empty: 99, final: io.EOF},
		{name: "Error: lookahead stalls before EOF", trailer: true, empty: 100, final: io.EOF, wantErr: true},
		{name: "Error: extra byte after maximum frame", trailer: true, extra: true, wantErr: true},
		{name: "Error: extra byte with EOF after maximum frame", trailer: true, extra: true, final: io.EOF, wantErr: true},
		{name: "Error: lookahead fault after maximum frame", trailer: true, final: io.ErrClosedPipe, wantErr: true},
		{name: "Error: stop during clean EOF after maximum frame", trailer: true, final: io.EOF, stop: true, wantErr: true},
		{name: "Error: stop during failed lookahead after maximum frame", trailer: true, final: io.ErrClosedPipe, stop: true, wantErr: true},
		{name: "Error: final byte with stream fault", final: io.ErrUnexpectedEOF, wantErr: true},
		{name: "Error: final byte with EOF joined to stream fault", final: errors.Join(io.EOF, io.ErrClosedPipe), wantErr: true},
	}
	for _, test := range tests {
		dst := probe{value: 17, updates: 3, recovered: true}
		want := dst
		if !test.wantErr {
			want.value = value
		}
		reads, sent, empty := 0, 0, 0
		probed := false
		var done chan struct{}
		if test.stop {
			done = make(chan struct{})
		}
		r := probeRead(func(p []byte) (int, error) {
			if sent == len(wire) {
				if !test.trailer || probed || len(p) != 1 {
					t.Fatalf("%s: unexpected trailing read of %d bytes", test.name, len(p))
				}
				if empty < test.empty {
					empty++
					return 0, nil
				}
				probed = true
				if test.stop {
					close(done)
				}
				if test.extra {
					p[0] = 0
					return 1, test.final
				}
				return 0, test.final
			}
			reads++
			if reads%100 != 0 {
				return 0, nil
			}
			p[0] = wire[sent]
			sent++
			if sent == len(wire) && !test.trailer {
				return 1, test.final
			}
			return 1, nil
		})
		err := dst.RecoverFromSnapshot(r, nil, done)
		wantCause := test.final
		stalled := test.empty == 100
		if stalled {
			wantCause = io.ErrNoProgress
		} else if test.stop && test.final == io.EOF {
			wantCause = sm.ErrSnapshotStopped
		}
		if (err != nil) != test.wantErr || test.wantErr && !test.extra && err != wantCause ||
			dst != want || sent != len(wire) || empty != test.empty || probed != (test.trailer && !stalled) {
			t.Fatalf("%s: delivered %d/%d bytes, empty lookaheads %d, terminal read %t, state %+v, error %v",
				test.name, sent, len(wire), empty, probed, dst, err)
		}
	}
}

// TestProbeSnapshotEncoding distinguishes an explicitly saved zero from loss of the entire stream and checks
// every shorter prefix for the longest possible register value. Failed recovery must not change the register.
func TestProbeSnapshotEncoding(t *testing.T) {
	t.Parallel()
	for _, value := range []uint64{0, ^uint64(0)} {
		src := probe{value: value}
		var saved bytes.Buffer
		if err := src.SaveSnapshot(&saved, nil, nil); err != nil {
			t.Fatal(err)
		}
		wire := saved.Bytes()
		var decoded wrapperspb.UInt64Value
		if err := proto.Unmarshal(wire, &decoded); err != nil || decoded.Value != value {
			t.Fatalf("value %d: not a UInt64Value encoding: %v", value, err)
		}
		for cut := 0; cut <= len(wire); cut++ {
			dst := probe{value: 9}
			err := dst.RecoverFromSnapshot(bytes.NewReader(wire[:cut]), nil, nil)
			if cut == len(wire) {
				if cut == 0 || err != nil || !dst.recovered || dst.value != value {
					t.Fatalf("value %d: complete snapshot of %d bytes did not restore: %v", value, cut, err)
				}
			} else if err == nil || dst.recovered || dst.value != 9 {
				t.Fatalf("value %d: prefix of %d bytes changed the register or was accepted", value, cut)
			}
		}
		for _, test := range []struct {
			name string
			wire []byte
		}{
			{"Error: repeated register field", []byte{8, 1, 8, 2}},
			{"Error: nonminimal zero", []byte{8, 128, 0}},
			{"Error: unknown field instead of the register", []byte{16, 1}},
			{"Error: input beyond the maximum snapshot size", bytes.Repeat([]byte{8}, maxSnapshot+1)},
		} {
			dst := probe{value: 9}
			if err := dst.RecoverFromSnapshot(bytes.NewReader(test.wire), nil, nil); err == nil || dst.recovered || dst.value != 9 {
				t.Fatal(test.name, "invalid snapshot accepted or state changed")
			}
		}
	}
}

// FuzzProbeSnapshot checks recovery against an independent canonical register encoder and verifies that a refusal
// preserves the entire prior state. Every accepted image must save back to the exact input bytes without changing
// the recovered state. It runs without a NodeHost and makes no claim about Dragonboat's snapshot files.
func FuzzProbeSnapshot(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte{8, 128, 0})
	f.Add([]byte{8, 1, 8, 2})
	f.Add(binary.AppendUvarint([]byte{8}, ^uint64(0)))
	for shift := uint(0); shift < 64; shift += 7 {
		value := uint64(1) << shift
		for _, v := range []uint64{value - 1, value} {
			f.Add(binary.AppendUvarint([]byte{8}, v))
		}
	}
	f.Fuzz(func(t *testing.T, wire []byte) {
		var value uint64
		valid := false
		if len(wire) >= 2 && len(wire) <= maxSnapshot && wire[0] == 8 {
			v, n := binary.Uvarint(wire[1:])
			value, valid = v, n > 0 && bytes.Equal(wire, binary.AppendUvarint([]byte{8}, v))
		}
		before := probe{value: 17, updates: 3}
		dst := before
		err := dst.RecoverFromSnapshot(bytes.NewReader(wire), nil, nil)
		want := before
		if valid {
			want.value, want.recovered = value, true
		}
		if (err == nil) != valid || dst != want {
			t.Fatalf("input length %d: state %+v, error %v; want %+v, valid %t", len(wire), dst, err, want, valid)
		}
		if valid {
			var saved bytes.Buffer
			if err := dst.SaveSnapshot(&saved, nil, nil); err != nil || !bytes.Equal(saved.Bytes(), wire) || dst != want {
				t.Fatalf("saving recovered %d: bytes %x, state %+v, error %v; want %x, %+v", value, saved.Bytes(), dst, err, wire, want)
			}
		}
	})
}

// Close implements sm.IStateMachine.
func (p *probe) Close() error {
	close(p.closed)
	return nil
}
