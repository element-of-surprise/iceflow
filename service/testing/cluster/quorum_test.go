package cluster

import (
	"maps"
	"runtime"
	"slices"
	"strconv"
	"testing"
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
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

const (
	// quorumShard identifies the three-voter shard. It differs from clusterID, so should TestNodeHost's NodeHost bind a
	// loopback port this fixture released, the messages still sent there name a shard that NodeHost does not run.
	quorumShard = 2
	// freshID identifies the replica that replaces the stopped one; Dragonboat never readmits a removed ID.
	freshID = 4
)

// TestQuorum exercises released Dragonboat's majority quorum on one shard whose voters run on separate NodeHosts in
// this process, each with real Pebble in its own directory and its own loopback listener. Three voters elect a leader
// and commit a proposal. The NodeHost of the replica last reported as leader is stopped, and the survivors are seen to
// agree on a leader in a later term and commit another. The stopped replica is removed, a fresh replica joins as an
// observer, catches up from the log and is promoted, and the restored three voters commit a third proposal. With one
// original survivor stopped, the replacement and the other survivor are the only majority and commit a fourth. With
// one more voter stopped, the replica that took the fourth proposal is the only live voter of three and refuses
// linearizable reads and proposals. Stopping a NodeHost is a graceful shutdown inside one process, not a process
// crash, a network partition or a production failover. It runs only on Linux; see newNodeHost.
func TestQuorum(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Fatalf("TestQuorum: runs only on linux, got %s: the fixture's random loopback port policy is established "+
			"only for Linux bind semantics; this restricts the fixture, not Dragonboat", runtime.GOOS)
	}
	t.Parallel()

	l := &leaders{latest: make(map[uint64]raftio.LeaderInfo), updated: make(chan struct{}, 1)}
	// The replacement's NodeHost is created while the original three listen, so its address cannot be that of the
	// replica it replaces, to which the survivors keep sending until they apply its removal.
	rs := make(map[uint64]*replica, freshID)
	for id := uint64(1); id <= freshID; id++ {
		rs[id] = newReplica(t, id, l)
	}
	founders := []uint64{1, 2, 3}
	initial := addrs(rs, founders)
	for _, id := range founders {
		rs[id].p = startReplica(t, rs[id].nh, initial, false, quorumConfig(id))
	}

	// Leader updates are readiness hints only; the commits, linearizable reads and membership reads are the evidence.
	first := l.await(t, founders, 1)
	commit(t, rs[first.LeaderID], 1)
	expect(t, "after the first proposal", state{value: 1, updates: 1}, rs, founders)
	bootstrapped := dragonboat.Membership{Nodes: addrs(rs, founders)}
	rs[first.LeaderID].members(t, "after bootstrap", bootstrapped)

	// Another replica may have won a later term during the calls above, so the hint is refreshed just before the stop.
	// It stays a local report: the stopped replica is the one last reported as leader, and the survivors' agreement
	// on a later term is observed, not shown to follow from the stop alone.
	first = l.await(t, founders, first.Term)
	rs[first.LeaderID].stop(t)
	survivors := without(founders, first.LeaderID)
	second := l.await(t, survivors, first.Term+1)
	commit(t, rs[second.LeaderID], 2)
	// Two updates show that each survivor kept its application of the first proposal and applied the second once.
	expect(t, "after the reported leader stopped", state{value: 2, updates: 2}, rs, survivors)

	lead := rs[second.LeaderID]
	removed := map[uint64]struct{}{first.LeaderID: {}}
	shrunk := dragonboat.Membership{Nodes: addrs(rs, survivors), Removed: removed}
	lead.reconfigure(t, "removing the stopped replica", bootstrapped, shrunk, func(ctx context.Context, ccid uint64) error {
		return lead.nh.SyncRequestDeleteNode(ctx, quorumShard, first.LeaderID, ccid)
	})

	fresh := rs[freshID]
	observed := dragonboat.Membership{Nodes: addrs(rs, survivors), Observers: addrs(rs, []uint64{freshID}), Removed: removed}
	admitted := lead.reconfigure(t, "adding the observer", shrunk, observed, func(ctx context.Context, ccid uint64) error {
		return lead.nh.SyncRequestAddObserver(ctx, quorumShard, freshID, fresh.nh.RaftAddress(), ccid)
	})
	// The joining replica has no initial members and learns the membership from the log. Dragonboat 3.3.8 documents
	// observer support as experimental.
	cfg := quorumConfig(freshID)
	cfg.IsObserver = true
	fresh.p = startReplica(t, fresh.nh, nil, true, cfg)
	current := append(slices.Clone(survivors), freshID)
	// The observer forwards a read to the leader it last heard from, so it must report one first.
	lead = rs[l.await(t, current, second.Term).LeaderID]
	// It may report that leader on its first heartbeat, before it has applied the membership from the log, and until
	// then Dragonboat 3.3.8 drops the leader's read response as coming from no known member, so a read made then waits
	// out its deadline. Its local admission is only a startup hint; the linearizable read below is the catch-up evidence.
	fresh.awaitObserver(t, admitted, addrs(rs, survivors))
	// With automatic snapshots disabled, the observer applies both proposals from the log instead of a snapshot.
	expect(t, "after the observer caught up", state{value: 2, updates: 2}, rs, []uint64{freshID})

	restored := dragonboat.Membership{Nodes: addrs(rs, current), Removed: removed}
	lead.reconfigure(t, "promoting the observer", observed, restored, func(ctx context.Context, ccid uint64) error {
		return lead.nh.SyncRequestAddNode(ctx, quorumShard, freshID, fresh.nh.RaftAddress(), ccid)
	})
	third := l.await(t, current, second.Term)
	commit(t, rs[third.LeaderID], 3)
	expect(t, "after the promotion", state{value: 3, updates: 3}, rs, current)

	// Stopping an original survivor other than the leader leaves the replacement and one original survivor, two of
	// the three configured voters, so a commit now needs the replacement to count as a voter.
	gone := without(survivors, third.LeaderID)[0]
	rs[gone].stop(t)
	pair := without(current, gone)
	fourth := l.await(t, pair, third.Term)
	commit(t, rs[fourth.LeaderID], 4)
	expect(t, "with the replacement in the only majority", state{value: 4, updates: 4}, rs, pair)

	// The last membership read names three voters and no change follows, so stopping the other non-leader leaves one
	// live voter of three, not the only voter of a smaller shard.
	rs[without(pair, fourth.LeaderID)[0]].stop(t)
	last := rs[fourth.LeaderID]
	// Both calls take the shape that just succeeded on last: a fresh deadline of bound, the shard's NoOP session and a
	// marshaled value. Each is made once and never retried, and a refused proposal is not shown never to commit.
	ctx, cancel := context.WithTimeout(t.Context(), bound)
	_, err := last.nh.SyncRead(ctx, quorumShard, nil)
	cancel()
	if !noQuorum(err) {
		t.Fatalf("TestQuorum: SyncRead on the only live voter: got err %v, want %v or %v", err, dragonboat.ErrTimeout,
			dragonboat.ErrClusterNotReady)
	}
	t.Logf("TestQuorum: SyncRead on the only live voter, replica %d, refused: %v", last.id, err)
	_, err = propose(t, last.nh, 5)
	if !noQuorum(err) {
		t.Fatalf("TestQuorum: SyncPropose on the only live voter: got err %v, want %v or %v", err, dragonboat.ErrTimeout,
			dragonboat.ErrClusterNotReady)
	}
	t.Logf("TestQuorum: SyncPropose on the only live voter, replica %d, refused: %v", last.id, err)
	// Diagnostic, not authority: a local StaleRead shows that last still runs an initialized replica of the shard that
	// holds the fourth proposal, and its state machine is still open, so neither refusal came from a fixture fault.
	var v any
	within(t, "StaleRead", func() { v, err = last.nh.StaleRead(quorumShard, nil) })
	if err != nil {
		t.Fatalf("TestQuorum: StaleRead on the only live voter: %v", err)
	}
	if got, want := v, any(state{value: 4, updates: 4}); got != want {
		t.Fatalf("TestQuorum: StaleRead on the only live voter: got %+v, want %+v", got, want)
	}
	if _, _, closed := chans.TryGet(last.p.closed); closed {
		t.Fatalf("TestQuorum: the only live voter's state machine was closed before its NodeHost was stopped")
	}
	last.stop(t)
}

// quorumConfig configures replica id of the quorum shard. Its election timeout of 50 to 100 ticks of 10ms is longer
// than the probe's, so a short scheduling stall of several NodeHosts in one process under the race detector does not
// depose a healthy leader. CheckQuorum makes a leader step down when an election timeout passes without hearing from a
// quorum.
// OrderedConfigChange rejects a membership change that names a stale ConfigChangeID. Zero SnapshotEntries disables
// automatic snapshots, so the log is never compacted and a joining replica catches up by replaying it.
func quorumConfig(id uint64) config.Config {
	return config.Config{
		ClusterID:           quorumShard,
		NodeID:              id,
		CheckQuorum:         true,
		ElectionRTT:         50,
		HeartbeatRTT:        1,
		OrderedConfigChange: true,
		MaxInMemLogSize:     sizes.MiB,
	}
}

// noQuorum reports whether err is how Dragonboat refuses a valid request that only a quorum can serve: ErrTimeout when
// the request waits out its fresh deadline for acknowledgements no quorum sends, or ErrClusterNotReady when the
// replica drops it for want of a leader, because CheckQuorum deposed the leader that lost its majority and one live
// voter of three cannot elect another. The live voter committed and read before, so it is initialized and
// ErrClusterNotReady does not mean that it is still starting. Faults the fixture could cause report other errors:
// ErrClosed for a stopped NodeHost, ErrClusterNotFound for an absent shard, ErrClusterClosed for a stopping replica,
// ErrInvalidSession for another shard's session, ErrInvalidDeadline or ErrDeadlineNotSet for an expired or missing
// deadline and ErrCanceled for a canceled context.
func noQuorum(err error) bool {
	return errors.Is(err, dragonboat.ErrTimeout) || errors.Is(err, dragonboat.ErrClusterNotReady)
}

// replica is one NodeHost of the quorum fixture and the state machine of the quorum shard's replica on it.
type replica struct {
	id uint64
	nh *dragonboat.NodeHost
	// p is nil until the replica starts.
	p *probe
	// stopped reports that nh was stopped; NodeHost.Stop panics if called twice.
	stopped bool
}

// newReplica creates the NodeHost for replica id, reporting leader updates to l, and registers a cleanup that stops
// it unless the test already has.
func newReplica(t *testing.T, id uint64, l *leaders) *replica {
	t.Helper()
	r := &replica{id: id, nh: newNodeHost(t, l)}
	t.Cleanup(func() {
		if !r.stopped {
			r.stop(t)
		}
	})
	return r
}

// stop stops r's NodeHost and, if r's replica started, waits for the library to close its state machine.
func (r *replica) stop(t *testing.T) {
	t.Helper()
	r.stopped = true
	within(t, "NodeHost.Stop", r.nh.Stop)
	if r.p != nil {
		awaitClosed(t, r.p, "the state machine of replica "+strconv.FormatUint(r.id, 10))
	}
}

// members linearizably reads the quorum shard's membership through r, fails the test at stage unless its voters,
// observers, witnesses and removed IDs are exactly want's, and returns the ConfigChangeID that the next ordered
// change must name. want.ConfigChangeID is ignored.
func (r *replica) members(t *testing.T, stage string, want dragonboat.Membership) uint64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), bound)
	defer cancel()
	got, err := r.nh.SyncGetClusterMembership(ctx, quorumShard)
	if err != nil {
		t.Fatalf("TestQuorum: %s: SyncGetClusterMembership: %v", stage, err)
	}
	if !maps.Equal(got.Nodes, want.Nodes) || !maps.Equal(got.Observers, want.Observers) ||
		!maps.Equal(got.Witnesses, want.Witnesses) || !maps.Equal(got.Removed, want.Removed) {
		t.Fatalf("TestQuorum: %s: got membership %+v, want %+v", stage, *got, want)
	}
	return got.ConfigChangeID
}

// reconfigure makes one ordered membership change through r. It reads the membership, which must be exactly before,
// passes its ConfigChangeID to f, fails the test unless the membership is then exactly after under a later ID, and
// returns that ID.
func (r *replica) reconfigure(t *testing.T, op string, before, after dragonboat.Membership, f func(context.Context, uint64) error) uint64 {
	t.Helper()
	ccid := r.members(t, "before "+op, before)
	ctx, cancel := context.WithTimeout(t.Context(), bound)
	err := f(ctx, ccid)
	cancel()
	if err != nil {
		t.Fatalf("TestQuorum: %s: %v", op, err)
	}
	next := r.members(t, "after "+op, after)
	if next <= ccid {
		t.Fatalf("TestQuorum: %s: ConfigChangeID went from %d to %d, want a later one", op, ccid, next)
	}
	return next
}

// awaitObserver waits up to bound for r's NodeHost to report, from the membership r's replica has applied, that the
// replica is an observer under ConfigChangeID ccid with exactly voters as voters. The report is local: it shows
// neither catch-up nor a quorum, only that the replica's Raft state now lists the voters the read path replies from.
func (r *replica) awaitObserver(t *testing.T, ccid uint64, voters map[uint64]string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), bound)
	defer cancel()
	// A 10ms Raft tick paces the polls, which skip the LogDB listing.
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		info := r.nh.GetNodeHostInfo(dragonboat.NodeHostInfoOption{SkipLogInfo: true})
		if info == nil {
			t.Fatalf("TestQuorum: replica %d's NodeHost was closed while it joined as an observer", r.id)
		}
		var got dragonboat.ClusterInfo
		for _, c := range info.ClusterInfoList {
			if c.ClusterID == quorumShard && c.NodeID == r.id {
				got = c
			}
		}
		if got.IsObserver && got.ConfigChangeIndex == ccid && maps.Equal(got.Nodes, voters) {
			return
		}
		// A tick taken after the deadline must not start another poll, so every result but ResultOK ends the wait.
		if _, res := chans.Get(ctx, tick.C); res != chans.ResultOK {
			t.Fatalf("TestQuorum: replica %d did not apply its admission as an observer under ConfigChangeID %d with "+
				"voters %v within %v; latest local report %+v", r.id, ccid, voters, bound, got)
		}
	}
}

// commit proposes value once through r and fails the test unless it commits with value as its result.
func commit(t *testing.T, r *replica, value uint64) {
	t.Helper()
	res, err := propose(t, r.nh, value)
	if err != nil {
		t.Fatalf("TestQuorum: SyncPropose(%d) through replica %d: %v", value, r.id, err)
	}
	if res.Value != value {
		t.Fatalf("TestQuorum: SyncPropose(%d) through replica %d: got result %d", value, r.id, res.Value)
	}
}

// propose makes one proposal of value to the quorum shard through nh with a fresh deadline of bound.
func propose(t *testing.T, nh *dragonboat.NodeHost, value uint64) (sm.Result, error) {
	t.Helper()
	cmd, err := proto.Marshal(wrapperspb.UInt64(value))
	if err != nil {
		t.Fatalf("TestQuorum: marshaling proposal %d: %v", value, err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), bound)
	defer cancel()
	return nh.SyncPropose(ctx, nh.GetNoOPSession(quorumShard), cmd)
}

// expect fails the test at stage unless a linearizable read through each replica in ids returns want.
func expect(t *testing.T, stage string, want state, rs map[uint64]*replica, ids []uint64) {
	t.Helper()
	for _, id := range ids {
		if got := read(t, rs[id].nh, quorumShard); got != want {
			t.Fatalf("TestQuorum: %s: replica %d read %+v, want %+v", stage, id, got, want)
		}
	}
}

// addrs returns the Raft addresses of the replicas in ids, keyed by ID.
func addrs(rs map[uint64]*replica, ids []uint64) map[uint64]string {
	m := make(map[uint64]string, len(ids))
	for _, id := range ids {
		m[id] = rs[id].nh.RaftAddress()
	}
	return m
}

// without returns a copy of ids without id.
func without(ids []uint64, id uint64) []uint64 {
	return slices.DeleteFunc(slices.Clone(ids), func(v uint64) bool { return v == id })
}

// leaders records the latest leader update each replica of the quorum shard reports. Each NodeHost calls
// LeaderUpdated on its own event goroutine, which must not block, so an update replaces the replica's last one under
// the lock and signals the waiter without blocking.
type leaders struct {
	mu     sync.Mutex
	latest map[uint64]raftio.LeaderInfo
	// updated holds one pending signal; a full channel already tells the waiter to look at latest.
	updated chan struct{}
}

// LeaderUpdated implements raftio.IRaftEventListener.
func (l *leaders) LeaderUpdated(info raftio.LeaderInfo) {
	l.mu.Lock()
	l.latest[info.NodeID] = info
	l.mu.Unlock()
	chans.TryPut(l.updated, struct{}{})
}

// await waits up to bound for every replica in ids to report the same leader, itself one of ids, in the same term of
// at least term, and returns that report. Reports are local readiness hints that may be stale; they show no quorum.
func (l *leaders) await(t *testing.T, ids []uint64, term uint64) raftio.LeaderInfo {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), bound)
	defer cancel()
	for {
		agreed, reports, ok := l.agreement(ids, term)
		if ok {
			return agreed
		}
		// A notification taken after the deadline is only a hint, so every result but ResultOK ends the wait.
		if _, r := chans.Get(ctx, l.updated); r != chans.ResultOK {
			t.Fatalf("TestQuorum: replicas %v did not agree on a leader in a term of at least %d within %v; latest "+
				"reports %+v", ids, term, bound, reports)
		}
	}
}

// agreement returns the latest reports of the replicas in ids and, when they agree as await requires, the agreed one.
func (l *leaders) agreement(ids []uint64, term uint64) (raftio.LeaderInfo, []raftio.LeaderInfo, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	reports := make([]raftio.LeaderInfo, 0, len(ids))
	for _, id := range ids {
		reports = append(reports, l.latest[id])
	}
	agreed := reports[0]
	if agreed.ClusterID != quorumShard || agreed.Term < term || !slices.Contains(ids, agreed.LeaderID) {
		return agreed, reports, false
	}
	for _, r := range reports[1:] {
		if r.ClusterID != agreed.ClusterID || r.LeaderID != agreed.LeaderID || r.Term != agreed.Term {
			return agreed, reports, false
		}
	}
	return agreed, reports, true
}
