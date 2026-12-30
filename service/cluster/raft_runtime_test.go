//go:build iceflow_cluster_runtime

package cluster

import (
	"io"
	"maps"
	"math/rand/v2"
	"net"
	"runtime"
	"slices"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/values/chans"
	"github.com/gostdlib/base/values/immutable"
	"github.com/gostdlib/base/values/sizes"
	"github.com/lni/dragonboat/v3"
	"github.com/lni/dragonboat/v3/config"
	"github.com/lni/dragonboat/v3/raftio"
	sm "github.com/lni/dragonboat/v3/statemachine"
	"google.golang.org/protobuf/proto"
)

const (
	// ownershipShard identifies [TestRaftOwnership]'s shard. It differs from [admissionShard] and from the shards of the
	// fixtures in service/testing/cluster, so should a NodeHost of another test bind a loopback port this test
	// released, the messages still sent there name a shard that NodeHost does not run.
	ownershipShard = 3
	// loopback keeps the test's listeners off every external interface.
	loopback = "127.0.0.1"
	// firstPort and lastPort bound the IANA dynamic port range the test draws its listen ports from.
	firstPort = 49152
	lastPort  = 65535
	// bindAttempts bounds the random ports tried for each NodeHost; only a port already in use is retried.
	bindAttempts = 4
	// bound limits each startup, call, wait and shutdown step.
	bound = 10 * time.Second
)

// TestRaftOwnership runs the ownership adapter as the state machine of a three-voter Dragonboat shard whose voters run
// on separate NodeHosts in this process, each with real Pebble in its own directory and its own loopback listener.
// Every proposal but one goes through the proposing replica's [raftClient], and the complete state is read through a
// replica's [raftClient], with a linearizable read. Through the leader, the shard activates [generation1] from [s0] and
// takes the [planned] proposal pending; a follower's linearizable reads return the active owners, not the pending ones,
// and the complete pending state. The follower saves a Raft snapshot and its replica is stopped and started again
// inside the same live NodeHost with a new adapter, which recovers the pending state, read again in full, from the
// snapshot rather than the log: through it, a rival proposal of the used revision is refused, the planned proposal is
// accepted again as already pending, and these are the only commands it applies. The NodeHost of the replica last
// reported as leader is stopped, the survivors agree on a leader in a later term, the planned proposal's publication
// activates it, and linearizable reads through both survivors return the published owners and the activated state. A
// malformed command, which the client would refuse before proposing it, is proposed directly and rejected as invalid
// without halting the shard, which then takes the next proposal pending, with the revisions of both proposals. With
// one more voter stopped, the only live voter of three refuses the client's state read and then its membership read
// while its adapter stays open.
//
// Each replica's [membershipReader] stays bound to its NodeHost and the shard for the whole test, and each membership
// read is one linearizable read through it. No membership change is made, so every answer must name exactly the three
// voters the shard was bootstrapped with, at their Raft addresses, a stopped one included, with no observer, witness
// or removal, and repeat the ConfigChangeID of the first answer: a Raft log index compared only for consistency, its
// value neither checked nor read as an Iceflow epoch or lease. With the proposal pending, the first answer, read
// through the replica last reported as leader, is rewritten as its caller may, and reads through all three voters
// still return the shard's membership; so do reads through the restarted follower and through both survivors, after
// the publication and with the next proposal pending. The schedule has no observer, witness or removed replica.
//
// The results of proposals and linearizable reads are the evidence; leader reports are readiness hints, and every
// proposal and read is made once and never retried. Restarting a replica inside one NodeHost exercises Dragonboat's
// snapshot recovery; it is not a new process incarnation and does not show that a process may restart from old files.
// Stopping a NodeHost is a graceful shutdown inside one process, not a process crash, a network partition or a
// production failover. A membership answer shows no leader, liveness, generation, process incarnation or authority,
// and the only live voter's refusals show neither their cause nor that a majority is lost. The commands are the
// ownership fixture's history, proposed as given: they are not authenticated catalog evidence, and nothing here
// publishes, admits writes, reads membership for a caller or recovers a generation. It runs only on Linux; see
// [newNodeHost].
func TestRaftOwnership(t *testing.T) {
	t.Parallel()
	if runtime.GOOS != "linux" {
		t.Fatalf("TestRaftOwnership: runs only on linux, got %s: the fixture's random loopback port policy is established "+
			"only for Linux bind semantics; this restricts the fixture, not Dragonboat", runtime.GOOS)
	}

	l := newLeaders(ownershipShard)
	voters := []uint64{1, 2, 3}
	rs := make(map[uint64]*replica, len(voters))
	// readers holds each replica's reader of the shard's membership through its NodeHost; none is ever rebound.
	readers := make(map[uint64]*membershipReader, len(voters))
	for _, id := range voters {
		rs[id] = newReplica(t, id, l)
		r, err := newMembershipReader(t.Context(), rs[id].nh, ownershipShard)
		if err != nil {
			t.Fatalf("TestRaftOwnership: newMembershipReader(replica %d): %v", id, err)
		}
		readers[id] = r
	}
	initial := addrs(rs, voters)
	for _, id := range voters {
		rs[id].join(t, ownershipShard, generation1, initial)
	}

	first := l.await(t, voters, 1)
	rs[first.LeaderID].applied(t, "activating the generation", wire(t, activating(s0)(t)))
	rs[first.LeaderID].applied(t, "proposing", wire(t, proposing(planned)(t)))
	// The follower's linearizable reads return only once it has applied the proposal.
	x := rs[without(voters, first.LeaderID)[0]]
	expect(t, "with the proposal pending", before, pending, rs, []uint64{x.id})
	// Membership reads apply no command, so they leave the state and the adapters' call counts as they were. The first
	// answer's ConfigChangeID is the index every later answer repeats; its value is not checked.
	configured := dragonboat.Membership{Nodes: initial}
	answer := readMembers(t, "with the proposal pending", first.LeaderID, readers[first.LeaderID], configured)
	configured.ConfigChangeID = answer.ConfigChangeID
	// The answer is its caller's to change: rewriting its index and every map leaves the shard's membership as it was.
	rewriteMembership(answer, 100)
	expectMembers(t, "with the proposal pending and an answer rewritten", readers, voters, configured)

	x.snapshot(t)
	x.restart(t, l)
	first = l.await(t, voters, first.Term)
	expect(t, "after the restart", before, pending, rs, []uint64{x.id})
	expectMembers(t, "after the restart", readers, []uint64{x.id}, configured)
	// A proposal's result is its proposer's own Update result, so these come from the new adapter. A rival of the
	// pending proposal's revision is refused only by state that holds that revision; the planned proposal itself is
	// accepted only as the pending proposal already there.
	rival := wire(t, proposing(func(t *testing.T) proposal {
		return planOn(t, active(t), d1, immutable.NewSlice([]Member{drainedA, movedB}))
	})(t))
	if err := x.propose(t, rival); !proto.Equal(errors.Details(err), refusedDetail) {
		t.Fatalf("TestRaftOwnership: a rival proposal through replica %d: got rejection %v (%v), want %v", x.id, errors.Details(err),
			err, refusedDetail)
	}
	x.applied(t, "proposing again after the restart", wire(t, proposing(planned)(t)))
	if recovered, updates := x.adapter.calls(); !slices.Equal(recovered, []string{stateOf(pending(t))}) || updates != 2 {
		t.Fatalf("TestRaftOwnership: replica %d's new adapter recovered %q and applied %d commands, want only the pending "+
			"state and the 2 proposed after the restart", x.id, recovered, updates)
	}

	// Another replica may have won a later term during the calls above, so the hint is refreshed just before the stop.
	// The survivors' agreement on a later term is observed, not shown to follow from the stop alone.
	first = l.await(t, voters, first.Term)
	rs[first.LeaderID].stop(t)
	survivors := without(voters, first.LeaderID)
	second := l.await(t, survivors, first.Term+1)
	lead := rs[second.LeaderID]
	lead.applied(t, "activating the publication", wire(t, publishing(planned, pub)(t)))
	expect(t, "after the publication", after, activated, rs, survivors)
	// A stopped NodeHost's replica stays a member of the shard, so the survivors' answers name all three voters.
	expectMembers(t, "after the publication", readers, survivors, configured)

	// The client refuses a malformed command before proposing it, so only a direct proposal reaches the adapter.
	if err := lead.proposeDirectly(t, "a malformed command", []byte{0xff, 0xff}); !proto.Equal(errors.Details(err), invalidDetail) {
		t.Fatalf("TestRaftOwnership: a malformed command through replica %d: got rejection %v, want %v", lead.id,
			errors.Details(err), invalidDetail)
	}
	other := rs[without(survivors, lead.id)[0]]
	other.applied(t, "proposing after the rejection", wire(t, proposing(replanned)(t)))
	expect(t, "with the next proposal pending", after, repending, rs, survivors)
	expectMembers(t, "with the next proposal pending", readers, survivors, configured)

	// The shard has three voters and no change follows, so stopping the other survivor leaves one live voter of three.
	other.stop(t)
	// The read takes the shape that just succeeded on lead: the client's state read with a fresh deadline of bound. It
	// is made once and never retried.
	ctx, cancel := context.WithTimeout(t.Context(), bound)
	m, err := lead.client.read(ctx)
	cancel()
	// errors.ToStatus sends this classification to callers and retry loops stop on errors.ErrPermanent: the refusal is
	// retryable and does not claim that the request was invalid or that a majority is lost.
	if d := errors.Details(err); m != nil || !noQuorum(err) || !proto.Equal(d, unavailableDetail) && !proto.Equal(d, deadlineDetail) {
		t.Fatalf("TestRaftOwnership: the state read on the only live voter: got %v, %v (%v), want no state and %v or %v as %v or %v",
			m != nil, d, err, dragonboat.ErrTimeout, dragonboat.ErrClusterNotReady, unavailableDetail, deadlineDetail)
	}
	t.Logf("TestRaftOwnership: the state read on the only live voter, replica %d, refused: %v", lead.id, err)
	// The membership read repeats, once, the read that just succeeded through lead's reader, with a fresh deadline
	// of bound. noQuorum accepts only how Dragonboat refuses a valid request without a quorum, never a stopped
	// NodeHost, an absent shard, a missing or passed deadline or a canceled context. This is the runtime gate's
	// acceptance of the refusal, not a production caller's: it shows neither why the replica refused nor that a
	// majority is lost.
	ctx, cancel = context.WithTimeout(t.Context(), bound)
	got, err := readers[lead.id].read(ctx)
	cancel()
	if got != nil || !noQuorum(err) {
		t.Fatalf("TestRaftOwnership: the membership read on the only live voter: got %v, %v, want no membership and %v or %v",
			got != nil, err, dragonboat.ErrTimeout, dragonboat.ErrClusterNotReady)
	}
	t.Logf("TestRaftOwnership: the membership read on the only live voter, replica %d, refused: %v", lead.id, err)
	if _, _, closed := chans.TryGet(lead.adapter.closed); closed {
		t.Fatalf("TestRaftOwnership: the only live voter's adapter was closed before its NodeHost was stopped")
	}
	lead.stop(t)
}

// replica is one NodeHost of a runtime test and, once it joins a shard with [replica.join], its client of that shard
// and the adapter of its replica of the shard on the NodeHost.
type replica struct {
	id uint64
	nh *dragonboat.NodeHost
	// shard is the shard the replica joined, and generation the generation of its adapters and client; both are zero
	// until it joins.
	shard      uint64
	generation model.GenerationID
	// client proposes to and reads [replica.shard] through [replica.nh] for [replica.generation], nil until the replica
	// joins; it outlives the replica's restarts inside [replica.nh].
	client *raftClient
	// adapter is that of the replica's latest start, nil until it starts.
	adapter *observed
	// stopped reports that nh was stopped; NodeHost.Stop panics if called twice.
	stopped bool
}

// newReplica creates the NodeHost for replica id, reporting leader updates to l, and registers a cleanup that stops the
// NodeHost unless the test already has. The replica joins no shard, so a shard's membership may name the NodeHost's
// actual Raft address before [replica.join] starts the replica.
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

// join creates r's [raftClient] of shard for generation through r's NodeHost and starts r's replica of shard with
// [replica.start], bootstrapping it with members, the Raft address of each voter's replica ID. It is called once, after
// [newReplica], and fails the test if either step fails.
func (r *replica) join(t *testing.T, shard uint64, generation model.GenerationID, members map[uint64]dragonboat.Target) {
	t.Helper()
	c, err := newRaftClient(t.Context(), r.nh, shard, generation)
	if err != nil {
		t.Fatalf("newRaftClient(replica %d): %v", r.id, err)
	}
	r.shard, r.generation, r.client = shard, generation, c
	r.start(t, members)
}

// start starts r's replica of its shard with a new adapter for its generation, bootstrapping it with members or
// restarting it from r's local state when members is nil. [replica.join] makes the first start.
func (r *replica) start(t *testing.T, members map[uint64]dragonboat.Target) {
	t.Helper()
	s, err := newStateMachine(t.Context(), r.generation)
	if err != nil {
		t.Fatalf("newStateMachine: %v", err)
	}
	o := &observed{stateMachine: s, closed: make(chan struct{})}
	create := func(uint64, uint64) sm.IStateMachine { return o }
	within(t, "StartCluster", func() { err = r.nh.StartCluster(members, false, create, ownershipConfig(r.shard, r.id)) })
	if err != nil {
		t.Fatalf("StartCluster(shard %d, replica %d): %v", r.shard, r.id, err)
	}
	r.adapter = o
}

// snapshot has r's replica save a snapshot of the state it has applied, failing the test if it does not.
func (r *replica) snapshot(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), bound)
	defer cancel()
	if _, err := r.nh.SyncRequestSnapshot(ctx, r.shard, dragonboat.DefaultSnapshotOption); err != nil {
		t.Fatalf("%s: SyncRequestSnapshot through replica %d: %v", t.Name(), r.id, err)
	}
}

// barrier has r's NodeHost register one client session of r's shard with [dragonboat.NodeHost.SyncGetSession] and
// then unregister it with [dragonboat.NodeHost.SyncCloseSession], each once with its own fresh deadline of [bound].
// Each is a replicated Dragonboat session entry, not an Iceflow command: Dragonboat applies it to its session registry
// without calling the adapter's [observed.Update]. Its commitment also commits every entry before it in the log, the
// leader's entry of its term included, so the shard can then serve linearizable reads in that term; a leader update
// alone does not show that. It changes the replicas' disposable Raft log and session registry. It leaves the
// application state and the adapter's call counts as they were only when no Iceflow command precedes it in the log, as
// when [TestOwnershipRuntime] calls it on freshly joined replicas before any proposal; for an earlier proposal, which
// its commitment would also commit, it promises nothing. The session belongs to this call only and is never given to a
// [raftClient]; a successful return has closed it. Either call's failure stops the test with [testing.T.Fatalf],
// leaving any registered session and the replicas' disposable state to the cleanups the test already has: the NodeHost
// stop that [newReplica] registered and the removal of each NodeHost's temporary directory. A later election can still
// refuse a request until the new leader commits an entry of its own term.
func (r *replica) barrier(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), bound)
	cs, err := r.nh.SyncGetSession(ctx, r.shard)
	cancel()
	if err != nil {
		t.Fatalf("%s: SyncGetSession through replica %d: %v", t.Name(), r.id, err)
	}
	ctx, cancel = context.WithTimeout(t.Context(), bound)
	defer cancel()
	if err := r.nh.SyncCloseSession(ctx, cs); err != nil {
		t.Fatalf("%s: SyncCloseSession through replica %d: %v", t.Name(), r.id, err)
	}
}

// restart stops r's replica, waits for the library to close its adapter and starts the replica again inside the same
// NodeHost from its local state, with a new adapter. It first forgets r's leader reports in l, so a later
// [leaders.await] waits for one from the restarted replica.
func (r *replica) restart(t *testing.T, l *leaders) {
	t.Helper()
	var err error
	within(t, "StopCluster", func() { err = r.nh.StopCluster(r.shard) })
	if err != nil {
		t.Fatalf("%s: StopCluster(replica %d): %v", t.Name(), r.id, err)
	}
	// Dragonboat closes a stopped replica's state machine only once every engine worker has unloaded the replica;
	// restarting it before then returns ErrClusterAlreadyExist.
	awaitClosed(t, r.adapter, "the stopped adapter of replica "+strconv.FormatUint(r.id, 10))
	l.forget(r.id)
	r.start(t, nil)
}

// stop stops r's NodeHost and, if r's replica started, waits for the library to close its adapter.
func (r *replica) stop(t *testing.T) {
	t.Helper()
	r.stopped = true
	within(t, "NodeHost.Stop", r.nh.Stop)
	if r.adapter != nil {
		awaitClosed(t, r.adapter, "the adapter of replica "+strconv.FormatUint(r.id, 10))
	}
}

// propose proposes cmd once through r's client with a fresh deadline of bound. It returns nil when r's adapter applied
// cmd and otherwise the client's error: the adapter's rejection, or the client's refusal or a failure of the
// proposal, which the caller's check of the classification it expects reports.
func (r *replica) propose(t *testing.T, cmd []byte) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), bound)
	defer cancel()
	return r.client.propose(ctx, cmd)
}

// proposeDirectly proposes cmd once through r's NodeHost itself, without the [raftClient]'s checks, with a fresh
// deadline of [bound] and returns the outcome r's adapter reported: nil when it applied cmd, or the rejection. It fails
// the test at stage if the proposal does not complete.
func (r *replica) proposeDirectly(t *testing.T, stage string, cmd []byte) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), bound)
	defer cancel()
	res, err := r.nh.SyncPropose(ctx, r.nh.GetNoOPSession(r.shard), cmd)
	if err != nil {
		t.Fatalf("%s: %s: SyncPropose through replica %d: %v", t.Name(), stage, r.id, err)
	}
	return resultError(t.Context(), res)
}

// applied proposes cmd once through r's client with [replica.propose] and fails the test at stage unless r's adapter
// applied it.
func (r *replica) applied(t *testing.T, stage string, cmd []byte) {
	t.Helper()
	if err := r.propose(t, cmd); err != nil {
		t.Fatalf("%s: %s through replica %d: %v", t.Name(), stage, r.id, err)
	}
}

// expect fails the test at stage unless linearizable reads through each replica in ids return owners' owner of each
// of its tables, by an [ownerQuery] of the replica's shard, and, through the replica's client, the complete state,
// pending proposal and revisions included, of the stage state, as [stateOf] renders it. Each read has a fresh deadline
// of [bound].
func expect(t *testing.T, stage string, owners owned, state func(*testing.T) *machine, rs map[uint64]*replica, ids []uint64) {
	t.Helper()
	for _, id := range ids {
		for tid, want := range owners {
			ctx, cancel := context.WithTimeout(t.Context(), bound)
			got, err := rs[id].nh.SyncRead(ctx, rs[id].shard, ownerQuery{table: tid})
			cancel()
			if err != nil {
				t.Fatalf("%s: %s: SyncRead(table %v) through replica %d: %v", t.Name(), stage, tid, id, err)
			}
			if got != any(want) {
				t.Fatalf("%s: %s: SyncRead(table %v) through replica %d: got %+v, want %+v", t.Name(), stage, tid, id, got,
					want)
			}
		}
		ctx, cancel := context.WithTimeout(t.Context(), bound)
		m, err := rs[id].client.read(ctx)
		cancel()
		if err != nil {
			t.Fatalf("%s: %s: the state read through replica %d: %v", t.Name(), stage, id, err)
		}
		if got, want := stateOf(m), stateOf(state(t)); got != want {
			t.Fatalf("%s: %s: the state read through replica %d: got %s, want %s", t.Name(), stage, id, got, want)
		}
	}
}

// expectMembers fails the test at stage unless [readMembers] through each replica in ids, by its reader in readers,
// answers with want's entries and want's ConfigChangeID, a Raft log index it compares as given and does not read as an
// epoch or lease.
func expectMembers(t *testing.T, stage string, readers map[uint64]*membershipReader, ids []uint64, want dragonboat.Membership) {
	t.Helper()
	for _, id := range ids {
		if got := readMembers(t, stage, id, readers[id], want); got.ConfigChangeID != want.ConfigChangeID {
			t.Fatalf("%s: %s: the membership read through replica %d: got ConfigChangeID %d, want %d", t.Name(), stage, id,
				got.ConfigChangeID, want.ConfigChangeID)
		}
	}
}

// readMembers reads the membership of r's shard once through r, the [membershipReader] of replica id, with a fresh
// deadline of [bound], and returns the answer, which is the caller's to change. It fails the test at stage unless the
// read succeeds with exactly want's Nodes, Observers, Witnesses and Removed entries, where a nil map and an empty one
// both have none; it does not compare ConfigChangeID.
func readMembers(t *testing.T, stage string, id uint64, r *membershipReader, want dragonboat.Membership) *dragonboat.Membership {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), bound)
	got, err := r.read(ctx)
	cancel()
	if err != nil {
		t.Fatalf("%s: %s: the membership read through replica %d: %v", t.Name(), stage, id, err)
	}
	if !maps.Equal(got.Nodes, want.Nodes) || !maps.Equal(got.Observers, want.Observers) ||
		!maps.Equal(got.Witnesses, want.Witnesses) || !maps.Equal(got.Removed, want.Removed) {
		t.Fatalf("%s: %s: the membership read through replica %d: got %+v, want the entries of %+v", t.Name(), stage, id,
			*got, want)
	}
	return got
}

// ownershipConfig configures replica id of shard. Its election timeout of 50 to 100 ticks of 10ms is long enough that
// a short scheduling stall of several NodeHosts in one process under the race detector does not depose a healthy
// leader. [config.Config.CheckQuorum] makes a leader step down when an election timeout passes without hearing from a
// quorum. A zero [config.Config.SnapshotEntries] disables automatic snapshots, so the only snapshots are those a test
// requests.
func ownershipConfig(shard, id uint64) config.Config {
	return config.Config{
		ClusterID:       shard,
		NodeID:          id,
		CheckQuorum:     true,
		ElectionRTT:     50,
		HeartbeatRTT:    1,
		MaxInMemLogSize: sizes.MiB,
	}
}

// noQuorum reports whether err is how Dragonboat refuses a valid request that only a quorum can serve: ErrTimeout when
// the request waits out its fresh deadline for acknowledgements no quorum sends, or ErrClusterNotReady when the
// replica drops it for want of a leader, because CheckQuorum deposed the leader that lost its majority and one live
// voter of three cannot elect another. Faults the test could cause report other errors: ErrClosed for a stopped
// NodeHost, ErrClusterNotFound for an absent shard, ErrClusterClosed for a stopping replica, ErrInvalidDeadline or
// ErrDeadlineNotSet for an expired or missing deadline and ErrCanceled for a canceled context.
func noQuorum(err error) bool {
	return errors.Is(err, dragonboat.ErrTimeout) || errors.Is(err, dragonboat.ErrClusterNotReady)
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

// awaitClosed waits up to bound for the library to close o, failing the test as what if it does not.
func awaitClosed(t *testing.T, o *observed, what string) {
	t.Helper()
	// A cleanup waits after the test's context is canceled, so the wait does not depend on it.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), bound)
	defer cancel()
	if _, r := chans.Get(ctx, o.closed); r != chans.ResultClosed {
		t.Fatalf("%s was not closed within %v", what, bound)
	}
}

// addrs returns the Raft addresses of the replicas in ids, keyed by ID.
func addrs(rs map[uint64]*replica, ids []uint64) map[uint64]dragonboat.Target {
	m := make(map[uint64]dragonboat.Target, len(ids))
	for _, id := range ids {
		m[id] = rs[id].nh.RaftAddress()
	}
	return m
}

// without returns a copy of ids without id.
func without(ids []uint64, id uint64) []uint64 {
	return slices.DeleteFunc(slices.Clone(ids), func(v uint64) bool { return v == id })
}

// observed is the adapter of one start of a replica, recording the calls Dragonboat makes that the test checks. Every
// callback is the adapter's own; Lookup and SaveSnapshot are not wrapped at all.
type observed struct {
	*stateMachine
	// mu guards updates and recovered, which the test reads while the library calls the adapter.
	mu sync.Mutex
	// updates counts the commands the adapter applied or rejected.
	updates int
	// recovered holds the state of each snapshot the adapter recovered.
	recovered []string
	// closed is closed when the library closes the adapter.
	closed chan struct{}
}

// Update implements sm.IStateMachine.
func (o *observed) Update(cmd []byte) (sm.Result, error) {
	r, err := o.stateMachine.Update(cmd)
	o.mu.Lock()
	o.updates++
	o.mu.Unlock()
	return r, err
}

// RecoverFromSnapshot implements sm.IStateMachine.
func (o *observed) RecoverFromSnapshot(r io.Reader, files []sm.SnapshotFile, done <-chan struct{}) error {
	if err := o.stateMachine.RecoverFromSnapshot(r, files, done); err != nil {
		return err
	}
	o.mu.Lock()
	o.recovered = append(o.recovered, stateOf(o.machine))
	o.mu.Unlock()
	return nil
}

// Close implements sm.IStateMachine.
func (o *observed) Close() error {
	err := o.stateMachine.Close()
	close(o.closed)
	return err
}

// calls returns the states o recovered and how many commands it applied or rejected.
func (o *observed) calls() ([]string, int) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return slices.Clone(o.recovered), o.updates
}

// leaders records the latest leader update each replica of one shard reports. Each NodeHost calls
// [leaders.LeaderUpdated] on its own event goroutine, which must not block, so an update replaces the replica's last
// one under the lock and signals the waiter without blocking. [newLeaders] makes one.
type leaders struct {
	// shard is the shard whose leader [leaders.await] waits for.
	shard  uint64
	mu     sync.Mutex
	latest map[uint64]raftio.LeaderInfo
	// updated holds one pending signal; a full channel already tells the waiter to look at latest.
	updated chan struct{}
}

// newLeaders returns [leaders] of shard without reports, for every NodeHost of one test to report to as its
// [raftio.IRaftEventListener]. Its signal channel is never closed, as a NodeHost may report until it stops.
func newLeaders(shard uint64) *leaders {
	return &leaders{shard: shard, latest: make(map[uint64]raftio.LeaderInfo), updated: make(chan struct{}, 1)}
}

// LeaderUpdated implements raftio.IRaftEventListener.
func (l *leaders) LeaderUpdated(info raftio.LeaderInfo) {
	l.mu.Lock()
	l.latest[info.NodeID] = info
	l.mu.Unlock()
	chans.TryPut(l.updated, struct{}{})
}

// forget drops replica id's latest report.
func (l *leaders) forget(id uint64) {
	l.mu.Lock()
	delete(l.latest, id)
	l.mu.Unlock()
}

// await waits up to [bound] for every replica in ids to report the same leader of l's shard, itself one of ids, in the
// same term of at least term, and returns that report, failing the test if they do not. Reports are local readiness
// hints that may be stale; they show no quorum.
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
			t.Fatalf("%s: replicas %v did not agree on a leader of shard %d in a term of at least %d within %v; latest "+
				"reports %+v", t.Name(), ids, l.shard, term, bound, reports)
		}
	}
}

// agreement returns the latest reports of the replicas in ids and, when they agree as [leaders.await] requires, the
// agreed one.
func (l *leaders) agreement(ids []uint64, term uint64) (raftio.LeaderInfo, []raftio.LeaderInfo, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	reports := make([]raftio.LeaderInfo, 0, len(ids))
	for _, id := range ids {
		reports = append(reports, l.latest[id])
	}
	agreed := reports[0]
	if agreed.ClusterID != l.shard || agreed.Term < term || !slices.Contains(ids, agreed.LeaderID) {
		return agreed, reports, false
	}
	for _, r := range reports[1:] {
		if r.ClusterID != agreed.ClusterID || r.LeaderID != agreed.LeaderID || r.Term != agreed.Term {
			return agreed, reports, false
		}
	}
	return agreed, reports, true
}
