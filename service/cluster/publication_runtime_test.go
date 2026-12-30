//go:build iceflow_cluster_runtime

package cluster

import (
	"fmt"
	"runtime"
	"slices"
	"testing"
	"time"
	"uuid"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/raft"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/chans"
	"github.com/gostdlib/base/values/immutable"
	"github.com/lni/dragonboat/v3"
	"google.golang.org/protobuf/proto"
)

// admissionShard identifies [TestOwnershipRuntime]'s shard. It differs from [ownershipShard], from [hostShard], which
// no NodeHost runs, and from the shards of the fixtures in service/testing/cluster, so should a NodeHost of another
// test bind a loopback port this test released, the messages still sent there name a shard that NodeHost does not run.
const admissionShard = 4

// TestOwnershipRuntime composes the [activator], the [admitter], the [publisher] and the [bootstrapChecker] with real
// NodeHosts and the real [catalog.Store] over the strict fixture of publication_store_fixture_test.go. [newReplica]
// first creates three NodeHosts in this process, each with real Pebble in its own directory and its own loopback
// listener, for node-a, node-b and node-c, replicas 1 to 3. The fixture's [psEnv.recover] then recovers the catalog
// into a fresh generation of those three members, each with its NodeHost's actual Raft address, and node-a owning both
// tables; each replica joins [admissionShard] for that generation with [replica.join]. Once the replicas agree on a
// leader, [replica.barrier] commits the registration and unregistration of a Dragonboat session through the agreed
// leader's NodeHost, which no adapter applies, and [expect]'s full-state linearizable reads through every replica find
// the shard inactive, with no adapter having applied a command or recovered a snapshot.
//
// [bootstrapChecker.check] is then made once for each of three configured local voters, each copied with all six of
// its fields from the member the fixture signed, not from the Store's answer. Each check expects the recovered
// snapshot's activation and goes through a [tracedBootstrap] of the Store and of the NodeHost of its local voter's
// replica, whose membership a new [membershipReader] reads at [admissionShard]. node-a's exact voter, which owns both
// tables, and node-c's, which owns none, each pass with an observation, one membership read and a second observation,
// while a copy of node-a's with only another incarnation is refused at its first observation, before any membership
// read. After each check, reads through every replica find the shard still inactive, no adapter has applied a command
// or recovered a snapshot, and the current pointer and catalog are unchanged: the checker is not an activator. The
// fixture's trusted signer and signed members are fixture inputs, not a deployment's quorum, membership or process
// authority.
//
// Each [activator.step] is then made once, through a [tracedHost] of one replica's NodeHost and a [tracedStore] of the
// Store. node-a's step expecting the recovered snapshot's parent is refused at its first catalog check, before any
// shard request. node-a's step of the recovered snapshot checks, reads, proposes the snapshot's exact evidence, which
// activates the generation, and checks again; node-c's repeat checks, reads the exact activation and checks again
// without a proposal. After each, reads through every replica return its owners and state, every adapter has applied
// exactly the step's proposals, and the current pointer and catalog are unchanged. node-c's voter then passes its
// check again and leaves the activated state, every adapter, the current pointer and the catalog unchanged.
//
// Admitters of node-a and node-b each read the shard through their own NodeHost's [raftClient]. node-a's
// [admitter.admit] of both tables on the recovered catalog records their owners and passes its [admitter.recheck],
// while node-b's admission is redirected to node-a. One [publisher.step] through node-b's client, given node-b as the
// only [stateActive] member and the others as [stateDraining], proposes, publishes and activates a move of both tables
// to node-b, each at its next epoch. The Store's [catalog.Store.Lookup] of the publication's key answers the
// controller's one committed attempt, whose identity record holds that key and principal and whose snapshot, read by
// ID, is the recovered snapshot's direct child with only the owners replaced; one write of the current pointer made it
// the current catalog. Reads through every replica return the moved owners and the activated state. A further step of
// node-a's activator of the recovered snapshot is then refused at its first catalog check, before any shard request,
// and leaves the state, the current pointer and the catalog unchanged. A further check of node-c's voter, which
// expects the same activation, is likewise refused at its first observation, before any membership read, and leaves
// them unchanged. With node-a's NodeHost still running, its old record fails its recheck and its admission is
// redirected to node-b, while node-b admits and rechecks both tables on the new current catalog and cannot admit on
// the recovered one.
//
// Once node-a's NodeHost is stopped and the survivors agree on a leader, node-b's client proposes the activation of
// node-b's step once more, as [TestRaftOwnership] proposes after its survivors' agreement before reading: agreement
// does not show that the leader has committed an entry of its term, and until it has, it drops linearizable reads as
// not ready. [machine.activatePublication] accepts this replay of the activated revision without a change. Its applied
// response is required and is the commit barrier; reads through both survivors return the same owners and state, the
// current pointer is not written, and the current catalog is unchanged. Then node-b's admission, its recheck and its
// step, which finds nothing to change, succeed with two live voters. Once node-c's NodeHost is stopped too, those same
// requests, each made once with a fresh deadline of [bound] through node-b's NodeHost, which keeps running with its
// replica open, fail as temporarily unavailable or past their deadline and return no admission or step result; the
// current pointer is not written, and the current catalog and the publisher's catalog calls that [psCatalog.counts]
// counts are unchanged. The failures are consistent with the lost quorum but do not prove it: neither classification
// names a cause, and a request that waits out its deadline is no [errors.TypeNoRaftQuorum] evidence.
//
// The results of requests and linearizable reads are the evidence; leader reports are readiness hints. The replay is a
// deliberate second proposal of an applied command, made once; it retries no failed request, and every activation
// step, bootstrap check, admission, recheck, step and read is made once and never retried. The barrier's session is
// the fixture's alone: it is no Iceflow command, no [raftClient] uses it, and it is no production readiness protocol.
// Stopping a NodeHost is a graceful shutdown inside one process, not a crash, a network partition or a production
// failover. The recovery and the members' states are trusted fixture inputs, and the Store's providers, Blob backend
// and control dispatcher are the fixture's strict fakes, not production or Azure ones. The activator and the bootstrap
// checker run only with all three voters live: no activation step or bootstrap check is made without quorum, with a
// lost reply or across a stop or restart, and the survivor and one-voter requests are the admitter's and the
// publisher's. No bootstrap check is made across a membership change, with an ambiguous result, after the generation's
// authorization expires or after its signer's key is withdrawn. Only tests call the activator, the admitter, the
// publisher and the bootstrap checker: no [Manager] or server composes them. The activator's and the bootstrap
// checker's results are observations, not production quorum, incumbency or recovery authorization; a passing bootstrap
// check is no instruction to start, join or reconstruct a group and no permission to activate, and an admission is not
// a write permit; the catalog's lease and ETag-conditional publication remain the final fence. It runs only on Linux;
// see [newNodeHost].
func TestOwnershipRuntime(t *testing.T) {
	t.Parallel()
	if runtime.GOOS != "linux" {
		t.Fatalf("TestOwnershipRuntime: runs only on linux, got %s: the fixture's random loopback port policy is "+
			"established only for Linux bind semantics; this restricts the fixture, not Dragonboat", runtime.GOOS)
	}

	// The NodeHosts come first, so the recovered generation's members name their actual Raft addresses.
	l := newLeaders(admissionShard)
	rs := make(map[uint64]*replica, 3)
	voters := make([]uint64, 0, 3)
	members := make([]*storage.Member, 0, 3)
	for i, node := range []string{"node-a", "node-b", "node-c"} {
		id := uint64(i + 1)
		rs[id] = newReplica(t, id, l)
		m := psMember(node, id)
		m.RaftEndpoint = rs[id].nh.RaftAddress()
		voters, members = append(voters, id), append(members, m)
	}
	e := newPSEnv(t)
	s := e.open()
	if _, err := e.tryBootstrap(s, e.signer); err != nil {
		t.Fatalf("TestOwnershipRuntime: Bootstrap: %v", err)
	}
	if err := e.tryCreate(s, e.creator, e.access.mint(e.creator), true, false); err != nil {
		t.Fatalf("TestOwnershipRuntime: create: %v", err)
	}
	// The fixture keeps members as the generation's, so they are not changed after the recovery.
	recovered := e.recover(s, members)
	generation := recovered.Snapshot.GetGeneration()
	initial := addrs(rs, voters)
	for _, id := range voters {
		rs[id].join(t, admissionShard, generation, initial)
	}

	// The agreed leader is only a readiness hint: it may report itself before an entry of its term commits, and until
	// one does, it drops linearizable reads as not ready. The barrier commits two Dragonboat session entries, which no
	// adapter applies, so the full-state reads find the shard as its join left it, inactive, with no ownership or
	// application state seeded.
	first := l.await(t, voters, 1)
	rs[first.LeaderID].barrier(t)
	inactive := func(*testing.T) *machine { return &machine{generation: generation} }
	expect(t, "after the barrier", owned{}, inactive, rs, voters)
	for _, id := range voters {
		if images, updates := rs[id].adapter.calls(); len(images) != 0 || updates != 0 {
			t.Fatalf("TestOwnershipRuntime: after the barrier replica %d's adapter recovered %q and applied %d commands, want none",
				id, images, updates)
		}
	}

	// unchanged fails the test unless, since puts and prior were taken, the current pointer has not been written and the
	// current catalog is still prior's snapshot with prior's ETag; when names what happened in between.
	unchanged := func(when string, puts int, prior catalog.View) {
		t.Helper()
		if n := e.backend.puts("catalog/current.pb") - puts; n != 0 {
			t.Errorf("TestOwnershipRuntime: the current pointer was written %d times %s, want none", n, when)
		}
		if last := e.current(s); last.Snapshot.GetID() != prior.Snapshot.GetID() || last.ETag != prior.ETag {
			t.Errorf("TestOwnershipRuntime: the current catalog changed from snapshot %s (ETag %s) to %s (ETag %s) %s",
				prior.Snapshot.GetID(), prior.ETag, last.Snapshot.GetID(), last.ETag, when)
		}
	}
	// activateAll makes each of tests' steps once, in order, each through a new [activator] of the case's expected
	// activation over a [tracedStore] of the Store and a client of the case's replica's NodeHost traced by a
	// [tracedHost], with a fresh deadline of [bound]. Besides the step's error presence, its traced calls and decoded
	// proposals, it requires [expect]'s reads through every voter to return the case's owners and state, every voter's
	// adapter to have applied exactly the step's proposals since the case began and to have recovered nothing, and the
	// current pointer and catalog to be unchanged. A step is never retried, so the order of tests is the schedule.
	activateAll := func(tests []runtimeActivation) {
		t.Helper()
		for _, test := range tests {
			applied := make(map[uint64]int, len(voters))
			for _, id := range voters {
				_, applied[id] = rs[id].adapter.calls()
			}
			puts, prior := e.backend.puts("catalog/current.pb"), e.current(s)
			var calls []string
			h := &tracedHost{t: t, host: rs[test.via].nh, calls: &calls}
			r, err := newRaftClient(t.Context(), h, admissionShard, generation)
			if err != nil {
				t.Fatalf("TestOwnershipRuntime(%s): newRaftClient: %v", test.name, err)
			}
			a := activatorOf(t, test.expected, &tracedStore{store: s, calls: &calls}, r)
			ctx, cancel := context.WithTimeout(t.Context(), bound)
			err = a.step(ctx)
			cancel()
			if (err != nil) != test.wantErr {
				t.Errorf("TestOwnershipRuntime(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
			}
			if !slices.Equal(calls, test.calls) {
				t.Errorf("TestOwnershipRuntime(%s): got calls %v, want %v", test.name, calls, test.calls)
			}
			if !slices.EqualFunc(h.proposed, test.proposed, func(got, want *raft.Command) bool { return proto.Equal(got, want) }) {
				t.Errorf("TestOwnershipRuntime(%s): got proposals %v, want %v", test.name, h.proposed, test.proposed)
			}
			expect(t, test.name, test.owners, test.state, rs, voters)
			for _, id := range voters {
				if images, n := rs[id].adapter.calls(); len(images) != 0 || n != applied[id]+len(test.proposed) {
					t.Errorf("TestOwnershipRuntime(%s): replica %d's adapter recovered %q and applied %d commands in all, want none "+
						"and %d", test.name, id, images, n, applied[id]+len(test.proposed))
				}
			}
			unchanged(fmt.Sprintf("by the step of %q", test.name), puts, prior)
		}
	}

	ev := evidenceFor(t, recovered.Snapshot)
	activation := expecting(recovered.Snapshot)
	misnamed := activation
	if misnamed.Snapshot = recovered.Snapshot.GetParentID(); misnamed.Snapshot.IsZero() {
		t.Fatalf("TestOwnershipRuntime: the recovered snapshot %s has no parent", recovered.Snapshot.GetID())
	}
	activated := func(*testing.T) *machine {
		return &machine{generation: generation, anchor: ev.snapshot, active: ev.owners}
	}

	// configured is the configured local voter m binds, with each of its six fields copied from m as the fixture signed
	// it rather than from the Store's answer, so that a check compares the Store's projection with independent input.
	configured := func(m *storage.Member) catalog.BootstrapMember {
		return catalog.BootstrapMember{
			Node: model.NodeID(m.GetNodeId()), Incarnation: m.GetProcessIncarnation(), ReplicaID: m.GetReplicaId(),
			Endpoint: m.GetEndpoint(), RaftEndpoint: m.GetRaftEndpoint(), Weight: m.GetWeight(),
		}
	}
	localA, localC := configured(members[0]), configured(members[2])
	// checkAll makes each of tests' checks once, in order, each through a new [bootstrapChecker] of the recovered
	// snapshot's activation and the case's configured local voter, with a fresh deadline of [bound]. Its catalog is a
	// [tracedBootstrap] of the Store and of the NodeHost of the local voter's replica, through which a new
	// [membershipReader] reads [admissionShard]. Before the check it requires the local voter's node to own a table of
	// the current catalog exactly when the case says so. After it, besides the check's error presence and traced calls,
	// it requires [expect]'s reads through every voter to return the case's owners and state, no voter's adapter to have
	// applied a command or recovered a snapshot since the case began, and the current pointer and catalog to be
	// unchanged. A check is never retried, so the order of tests is the schedule.
	checkAll := func(tests []runtimeBootstrap) {
		t.Helper()
		for _, test := range tests {
			counts := make(map[uint64][2]int, len(voters))
			for _, id := range voters {
				images, updates := rs[id].adapter.calls()
				counts[id] = [2]int{len(images), updates}
			}
			puts, prior := e.backend.puts("catalog/current.pb"), e.current(s)
			owns := false
			for _, tb := range prior.Snapshot.GetTables().All() {
				owns = owns || tb.GetOwner().Node == test.local.Node
			}
			if owns != test.owns {
				t.Fatalf("TestOwnershipRuntime(%s): %s owns a table of the current catalog: got %t, want %t", test.name,
					test.local.Node, owns, test.owns)
			}
			tr := &tracedBootstrap{store: s, host: rs[test.local.ReplicaID].nh}
			reader, err := newMembershipReader(t.Context(), tr, admissionShard)
			if err != nil {
				t.Fatalf("TestOwnershipRuntime(%s): newMembershipReader: %v", test.name, err)
			}
			b := bootstrapCheckerOf(t, bootstrapArgs{Expected: activation, Local: test.local, Catalog: tr, Membership: reader})
			ctx, cancel := context.WithTimeout(t.Context(), bound)
			err = b.check(ctx)
			cancel()
			if (err != nil) != test.wantErr {
				t.Errorf("TestOwnershipRuntime(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
			}
			if !slices.Equal(tr.calls, test.calls) {
				t.Errorf("TestOwnershipRuntime(%s): got calls %v, want %v", test.name, tr.calls, test.calls)
			}
			expect(t, test.name, test.owners, test.state, rs, voters)
			for _, id := range voters {
				if images, updates := rs[id].adapter.calls(); [2]int{len(images), updates} != counts[id] {
					t.Errorf("TestOwnershipRuntime(%s): replica %d's adapter recovered %d snapshots and applied %d commands in all, "+
						"want %d and %d", test.name, id, len(images), updates, counts[id][0], counts[id][1])
				}
			}
			unchanged(fmt.Sprintf("by the check of %q", test.name), puts, prior)
		}
	}
	// A check only observes, so the shard stays inactive. node-a's exact voter is the success control of the refusal of
	// node-a's voter with only another incarnation, on the same Store and NodeHost.
	checkAll([]runtimeBootstrap{
		{
			name:  "Success: node-a's signed voter, which owns both tables, is checked and the shard stays inactive",
			local: localA, owns: true, calls: []string{"check", "membership", "check"}, owners: owned{}, state: inactive,
		},
		{
			name:  "Error: node-a's signed voter with only another incarnation is refused before any membership read",
			local: edit(localA, func(m *catalog.BootstrapMember) { m.Incarnation = uuid.New().String() }), owns: true,
			calls: []string{"check"}, owners: owned{}, state: inactive, wantErr: true,
		},
		{
			name:  "Success: node-c's signed voter, which owns no table, is checked and the shard stays inactive",
			local: localC, owns: false, calls: []string{"check", "membership", "check"}, owners: owned{}, state: inactive,
		},
	})

	activateAll([]runtimeActivation{
		{
			name:     "Error: an activation expected of the recovered snapshot's parent is refused before any shard request",
			expected: misnamed, via: 1, calls: []string{"check"}, owners: owned{}, state: inactive, wantErr: true,
		},
		{
			name: "Success: node-a's step proposes the recovered snapshot's evidence and activates the generation", expected: activation,
			via: 1, calls: []string{"check", "read", "propose", "check"}, owners: ev.owners.Copy(), state: activated,
			proposed: []*raft.Command{{
				Version: raftFormat, GenerationUuid: generation.String(),
				Operation: &raft.Command_ActivateGeneration{ActivateGeneration: &raft.ActivateGeneration{Snapshot: wireEvidence(ev)}},
			}},
		},
		{
			name: "Success: node-c's step reads the exact activation afresh and proposes nothing", expected: activation, via: 3,
			calls: []string{"check", "read", "check"}, owners: ev.owners.Copy(), state: activated,
		},
	})
	// The activation applied, and a check of node-c's voter still only observes and leaves it as it is.
	checkAll([]runtimeBootstrap{{
		name:  "Success: node-c's signed voter is checked again once the generation is activated, which stays unchanged",
		local: localC, owns: false, calls: []string{"check", "membership", "check"}, owners: ev.owners.Copy(), state: activated,
	}})

	tables := recovered.Snapshot.GetTables()
	orders, ok := tables.Get(psOrders)
	if !ok {
		t.Fatalf("TestOwnershipRuntime: the recovered catalog has no table %s", psOrders)
	}
	var ids []model.TableID
	next := map[model.TableID]model.Owner{}
	for _, tb := range tables.All() {
		ids = append(ids, tb.GetID())
		next[tb.GetID()] = psOwner(members[1], generation, tb.GetOwner().Epoch+1)
	}
	writes, one, moves := immutable.NewSlice(ids), immutable.NewSlice([]model.TableID{orders.GetID()}), immutable.NewMap(next)

	// Each admitter reads the catalog from the Store itself, so the publisher's catalog counts only the publisher's calls.
	admitterFor := func(i int) *admitter {
		a, err := newAdmitter(t.Context(), admitterArgs{
			Generation: generation, Local: psOwner(members[i], model.GenerationID{}, 0), Catalog: s, Raft: rs[voters[i]].client,
		})
		if err != nil {
			t.Fatalf("TestOwnershipRuntime: newAdmitter(%s): %v", members[i].GetNodeId(), err)
		}
		return a
	}
	nodeA, nodeB := admitterFor(0), admitterFor(1)
	placed := make([]Member, 0, len(members))
	for i, m := range members {
		state := stateDraining
		if i == 1 {
			state = stateActive
		}
		placed = append(placed, Member{
			Owner: psOwner(m, generation, 0), RaftEndpoint: m.GetRaftEndpoint(), Weight: m.GetWeight(), State: state,
		})
	}
	cat := &psCatalog{e: e, store: s}
	p, err := newPublisher(t.Context(), publisherArgs{Generation: generation, Principal: controller, Catalog: cat, Raft: rs[2].client})
	if err != nil {
		t.Fatalf("TestOwnershipRuntime: newPublisher: %v", err)
	}
	args := stepArgs{Credential: e.access.mint(controller), Deadline: time.Now().Add(8 * time.Minute), Members: immutable.NewSlice(placed)}

	// admit, recheck and step make one request each time they are called, rendering its result for a runtimeCall.
	admit := func(a *admitter, base catalog.View, set immutable.Slice[model.TableID]) func(context.Context) (string, error) {
		return func(ctx context.Context) (string, error) {
			r, err := a.admit(ctx, base, set)
			return admitted(r), err
		}
	}
	recheck := func(a *admitter, r admission) func(context.Context) (string, error) {
		return func(ctx context.Context) (string, error) { return "", a.recheck(ctx, r) }
	}
	step := func(ctx context.Context) (string, error) {
		r, err := p.step(ctx, args)
		return fmt.Sprint(r), err
	}
	// hold makes a's admission of writes on base once, with a fresh deadline of bound, and fails the test unless it
	// returns the record of owners on base.
	hold := func(who string, a *admitter, base catalog.View, owners owned) admission {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), bound)
		defer cancel()
		r, err := a.admit(ctx, base, writes)
		if want := recorded(t, base, owners); err != nil || admitted(r) != want {
			t.Fatalf("TestOwnershipRuntime: %s's admission: got record %s, %v, want %s", who, admitted(r), err, want)
		}
		return r
	}

	held := hold("node-a", nodeA, recovered, ev.owners.Copy())
	// errors.ToStatus sends the redirect's errors.Details, whose Redirect names the owner at its table's epoch as a
	// routing hint, not authority.
	askAll(t, []runtimeCall{
		{name: "Success: node-a rechecks its admission", call: recheck(nodeA, held)},
		{
			name: "Error: node-b's admission of orders is redirected to node-a", call: admit(nodeB, recovered, one),
			want: admitted(admission{}), wantErr: true,
			details: []*pb.ErrorDetail{redirected(psIdent(psOrders), ev.owners.Copy()[orders.GetID()])},
		},
	})

	puts := e.backend.puts("catalog/current.pb")
	ctx, cancel := context.WithTimeout(t.Context(), bound)
	result, err := p.step(ctx, args)
	cancel()
	if err != nil || result != stepActivated {
		t.Fatalf("TestOwnershipRuntime: node-b's step: got result %d, %v, want %d, an activation", result, err, stepActivated)
	}
	if got := cat.counts(); got != [3]int{1, 1, 2} {
		t.Errorf("TestOwnershipRuntime: node-b's step made %v Lookup, PublishOwnership and At calls, want [1 1 2]", got)
	}

	// A Lookup of the publication's key answers its one committed attempt, whose snapshot, read by ID, is the recovered
	// snapshot's direct child with only the owners moved, and is current after one write of the pointer.
	cat.mu.Lock()
	key := cat.last.Key
	cat.mu.Unlock()
	receipt, err := s.Lookup(t.Context(), catalog.LookupArgs{Credential: args.Credential, Principal: controller, Key: key, OutcomeOnly: true})
	// psCommitted checks the receipt's state and outcome types before PublicationComplete and Committed read them.
	if err != nil || !psCommitted(receipt) || receipt.Principal != controller {
		t.Fatalf("TestOwnershipRuntime: Lookup(%q): got attempt %d of %v, state %v, %v, want the controller's committed attempt 1", key,
			receipt.Attempt, receipt.Principal, receipt.State.Type(), err)
	}
	verdict := receipt.State.PublicationComplete().Outcome
	committed := verdict.Committed()
	own, err := s.At(t.Context(), committed.Snapshot)
	if err != nil {
		t.Fatalf("TestOwnershipRuntime: At(%s): %v", committed.Snapshot, err)
	}
	parent := recovered.Snapshot
	switch {
	case own.GetID() != committed.Snapshot || own.GetSequence() != committed.Sequence:
		t.Errorf("TestOwnershipRuntime: At(%s) is snapshot %s at %d, want sequence %d", committed.Snapshot, own.GetID(), own.GetSequence(),
			committed.Sequence)
	case own.GetParentID() != parent.GetID() || own.GetSequence() != parent.GetSequence()+1:
		t.Errorf("TestOwnershipRuntime: snapshot %s is the child of %s at %d, want %s's direct child", own.GetID(), own.GetParentID(),
			own.GetSequence(), parent.GetID())
	case own.GetGeneration() != generation || own.GetGenerationProof() != parent.GetGenerationProof():
		t.Errorf("TestOwnershipRuntime: snapshot %s is of generation %s, want %s and its generation record", own.GetID(), own.GetGeneration(),
			generation)
	case own.GetTransaction() != receipt.Transaction || own.GetAttempt() != soleAttempt:
		t.Errorf("TestOwnershipRuntime: snapshot %s is attempt %d of %s, want attempt 1 of %s", own.GetID(), own.GetAttempt(),
			own.GetTransaction(), receipt.Transaction)
	}
	replaced := map[model.TableName]model.ImTable{}
	for name, tb := range tables.All() {
		owner, ok := moves.Get(tb.GetID())
		if !ok || owner == tb.GetOwner() {
			t.Fatalf("TestOwnershipRuntime: the move takes table %s to %v from %v", name, owner, tb.GetOwner())
		}
		replaced[name] = tb.SetOwner(owner)
	}
	if !psSameRecord(t, own, own.SetTables(immutable.NewMap(replaced))) {
		t.Errorf("TestOwnershipRuntime: snapshot %s's tables %v are not the recovered ones with only the owners replaced by %v", own.GetID(),
			own.GetTables(), moves)
	}
	identity := &storage.IdentityRecord{}
	e.decode("transactions/"+string(receipt.Transaction)+"/identity.pb", identity)
	if identity.GetIdempotencyKey() != key || !proto.Equal(identity.GetPrincipal(), psPB(controller)) {
		t.Errorf("TestOwnershipRuntime: identity is %v's key %q, want the controller's %q", identity.GetPrincipal(),
			identity.GetIdempotencyKey(), key)
	}
	pointer := e.pointer()
	if n := e.backend.puts("catalog/current.pb") - puts; n != 1 || pointer.GetSnapshotId() != own.GetID().String() ||
		pointer.GetTransactionId() != string(receipt.Transaction) || pointer.GetAttemptId() != uint64(soleAttempt) ||
		pointer.GetSequence() != own.GetSequence() {
		t.Errorf("TestOwnershipRuntime: the current pointer was written %d times and is %v, want one write naming snapshot %s", n,
			pointer, own.GetID())
	}
	current := e.current(s)
	if current.Snapshot.GetID() != own.GetID() {
		t.Fatalf("TestOwnershipRuntime: the current catalog is snapshot %s, want the publication %s", current.Snapshot.GetID(), own.GetID())
	}
	// handoff is the state once node-b's step has activated its proposal, revision 1, from the publication.
	handoff := func(t *testing.T) *machine {
		return &machine{generation: generation, anchor: evidenceFor(t, own).snapshot, active: moves, revision: 1, activated: 1}
	}
	expect(t, "after the move", moves.Copy(), handoff, rs, voters)
	// The publication moved the activation's owners, so the catalog no longer observes the initial activation. The
	// success controls above took the same path through the same Store and NodeHosts, so the refusal follows from the
	// publication, not from the path.
	activateAll([]runtimeActivation{{
		name: "Error: node-a's step of the recovered activation is refused once the move is published", expected: activation,
		via: 1, calls: []string{"check"}, owners: moves.Copy(), state: handoff, wantErr: true,
	}})
	// The checker observes the same initial activation, so the publication refuses it at its first observation as well;
	// node-c's check after the activation, through the same Store and NodeHost, is its success control.
	checkAll([]runtimeBootstrap{{
		name:  "Error: node-c's check of the recovered activation is refused once the move is published, before any membership read",
		local: localC, owns: false, calls: []string{"check"}, owners: moves.Copy(), state: handoff, wantErr: true,
	}})

	moved := hold("node-b", nodeB, current, moves.Copy())
	// The refusals are permanent, as errors.Details shows: an old record or base is never refreshed onto the publication.
	askAll(t, []runtimeCall{
		{name: "Success: node-b rechecks its admission on the current catalog", call: recheck(nodeB, moved)},
		{
			name: "Error: node-a's recheck of its old admission is refused while node-a runs", call: recheck(nodeA, held),
			wantErr: true, details: []*pb.ErrorDetail{refusedDetail},
		},
		{
			name: "Error: node-a's admission of orders is redirected to node-b", call: admit(nodeA, current, one),
			want: admitted(admission{}), wantErr: true,
			details: []*pb.ErrorDetail{redirected(psIdent(psOrders), moves.Copy()[orders.GetID()])},
		},
		{
			name: "Error: node-b's admission on the recovered catalog is refused", call: admit(nodeB, recovered, writes),
			want: admitted(admission{}), wantErr: true, details: []*pb.ErrorDetail{refusedDetail},
		},
	})

	// Another replica may have won a later term during the calls above, so the hint is refreshed just before the stop.
	// The survivors' agreement is observed, not shown to follow from the stop alone.
	hint := l.await(t, voters, first.Term)
	rs[1].stop(t)
	l.await(t, without(voters, 1), hint.Term)
	// Agreement does not show that the leader has committed an entry of its term, without which it drops linearizable
	// reads as not ready. So node-b's client replays its step's activation once, revision 1 on the recovered basis, which
	// the machine accepts without a change; its applied response is the commit barrier, not a retry of an observation.
	origin, err := basisOf(t.Context(), recovered)
	if err != nil {
		t.Fatalf("TestOwnershipRuntime: basisOf(the recovered catalog): %v", err)
	}
	puts, prior := e.backend.puts("catalog/current.pb"), e.current(s)
	rs[2].applied(t, "replaying the activation with two live voters", wire(t, &raft.Command{
		Version: raftFormat, GenerationUuid: generation.String(),
		Operation: &raft.Command_ActivatePending{ActivatePending: &raft.ActivatePending{
			Proposal: wireProposal(proposal{revision: 1, basis: origin, next: moves}), Publication: wireEvidence(evidenceFor(t, own)),
		}},
	}))
	expect(t, "after the replay", moves.Copy(), handoff, rs, without(voters, 1))
	unchanged("by the replay", puts, prior)
	admitB, recheckB := admit(nodeB, current, writes), recheck(nodeB, moved)
	controls := []runtimeCall{
		{name: "Success: node-b admits both tables with two live voters", call: admitB, want: recorded(t, current, moves.Copy())},
		{name: "Success: node-b rechecks its admission with two live voters", call: recheckB},
		{name: "Success: node-b's step finds nothing to change with two live voters", call: step, want: fmt.Sprint(stepUnchanged)},
	}
	if !askAll(t, controls) {
		t.Fatalf("TestOwnershipRuntime: a request failed with two live voters, so its failure with one would show nothing")
	}

	// The shard has three voters and no change follows, so stopping node-c leaves node-b the only live voter of three.
	puts, calls, prior := e.backend.puts("catalog/current.pb"), cat.counts(), e.current(s)
	rs[3].stop(t)
	// Each request is a success control's, made the same way through node-b's open replica with a fresh deadline of
	// bound. Either classification is nonpermanent, and neither claims that the request was invalid or names its cause.
	quorumless := []*pb.ErrorDetail{unavailableDetail, deadlineDetail}
	askAll(t, []runtimeCall{
		{
			name: "Error: node-b's admission fails with one live voter", call: admitB, want: admitted(admission{}), wantErr: true,
			details: quorumless,
		},
		{name: "Error: node-b's recheck fails with one live voter", call: recheckB, wantErr: true, details: quorumless},
		{
			name: "Error: node-b's step fails with one live voter", call: step, want: fmt.Sprint(stepUnknown), wantErr: true,
			details: quorumless,
		},
	})
	unchanged("with one live voter", puts, prior)
	if got := cat.counts(); got != calls {
		t.Errorf("TestOwnershipRuntime: the publisher's Lookup, PublishOwnership and At calls changed from %v to %v with one live voter",
			calls, got)
	}
	if _, _, closed := chans.TryGet(rs[2].adapter.closed); closed {
		t.Errorf("TestOwnershipRuntime: node-b's adapter was closed before its NodeHost was stopped")
	}
	if refusals, broken := e.log.refusals(), e.log.broken(); len(refusals) != 0 || len(broken) != 0 {
		t.Errorf("TestOwnershipRuntime: the fixture refused %q and recorded violations %q", refusals, broken)
	}
}

// runtimeCall is one case of [askAll]: a request to an [admitter] or a [publisher] and the result it must return.
type runtimeCall struct {
	// name is the case's sentence, starting with Success: or Error:.
	name string
	// call makes the request once with ctx and renders its result: an [admission] by [admitted], a [stepResult] by
	// [fmt.Sprint], or nothing for an [admitter.recheck].
	call func(ctx context.Context) (string, error)
	// want is the rendered result, which for a failed admission or step is the zero result's.
	want string
	// wantErr reports that the request must fail with one of [runtimeCall.details].
	wantErr bool
	// details are the classifications, by [errors.Details], of which the error must have one.
	details []*pb.ErrorDetail
}

// runtimeActivation is one case of [TestOwnershipRuntime]'s activation steps: one [activator.step] through one
// replica's NodeHost and what it must do and leave behind.
type runtimeActivation struct {
	// name is the case's sentence, starting with Success: or Error:.
	name string
	// expected is the activation the case's [activator] expects, and so the args of each of its catalog checks.
	expected catalog.ActivationArgs
	// via is the ID of the replica through whose NodeHost the step reads and proposes.
	via uint64
	// calls is the order of the step's catalog checks and shard requests, as [tracedStore] and [tracedHost] record
	// them.
	calls []string
	// proposed are the [raft.Command] values the step proposed, in order, as [tracedHost] decodes them.
	proposed []*raft.Command
	// owners and [runtimeActivation.state] are what [expect]'s linearizable reads through every live replica must
	// return after the step.
	owners owned
	state  func(*testing.T) *machine
	// wantErr reports that the step must fail. No caller branches on its classification, so none is asserted.
	wantErr bool
}

// runtimeBootstrap is one case of [TestOwnershipRuntime]'s bootstrap checks: one [bootstrapChecker.check] of the
// recovered snapshot's activation with one configured local voter, made through that voter's replica's NodeHost, and
// what it must do and leave behind.
type runtimeBootstrap struct {
	// name is the case's sentence, starting with Success: or Error:.
	name string
	// local is the checker's configured local voter. Its [catalog.BootstrapMember.ReplicaID] names the replica through
	// whose NodeHost the checker reads the shard's membership.
	local catalog.BootstrapMember
	// owns reports whether local's node owns a table of the current catalog when the check is made.
	owns bool
	// calls is the order of the check's catalog observations and membership reads, as [tracedBootstrap] records them.
	calls []string
	// owners and [runtimeBootstrap.state] are what [expect]'s linearizable reads through every live replica must return
	// after the check.
	owners owned
	state  func(*testing.T) *machine
	// wantErr reports that the check must fail. No caller branches on its classification, so none is asserted.
	wantErr bool
}

// askAll makes each of tests' requests once, in order, each with a fresh deadline of [bound] from the test's context,
// and reports each case whose error presence, classification by [errors.Details] or rendered result is not the case's.
// It returns whether every case passed. A request is never retried, so the order of tests is the schedule.
func askAll(t *testing.T, tests []runtimeCall) bool {
	t.Helper()
	ok := true
	for _, test := range tests {
		ctx, cancel := context.WithTimeout(t.Context(), bound)
		got, err := test.call(ctx)
		cancel()
		// errors.Details returns the ErrorDetail, with its Category, Type, permanence and redirect, that errors.ToStatus
		// sends for err. Only tests call the admitter and the publisher; no Manager or server does.
		d := errors.Details(err)
		switch {
		case err == nil && test.wantErr:
			t.Errorf("%s(%s): got err == nil, want err != nil", t.Name(), test.name)
		case err != nil && !test.wantErr:
			t.Errorf("%s(%s): got err == %v, want err == nil", t.Name(), test.name, err)
		case err != nil && !slices.ContainsFunc(test.details, func(want *pb.ErrorDetail) bool { return proto.Equal(d, want) }):
			t.Errorf("%s(%s): got error %v (%v), want one of %v", t.Name(), test.name, d, err, test.details)
		case got != test.want:
			t.Errorf("%s(%s): got %s, want %s", t.Name(), test.name, got, test.want)
		default:
			continue
		}
		ok = false
	}
	return ok
}

// tracedBootstrap is a [catalog.Store] as a [bootstrapCatalog] and a real NodeHost as a [membershipHost]. Before it
// forwards each request made through it to [tracedBootstrap.store] or [tracedBootstrap.host], with its context and
// arguments unchanged, it appends "check" for an observation or "membership" for a membership read to
// [tracedBootstrap.calls]; it returns each answer unchanged. It is not safe for concurrent use.
type tracedBootstrap struct {
	// store answers observations, and host membership reads.
	store *catalog.Store
	host  *dragonboat.NodeHost
	// calls is the order of the requests made through the tracer.
	calls []string
}

// CheckActivationMembers implements [bootstrapCatalog] with the store's [catalog.Store.CheckActivationMembers].
func (c *tracedBootstrap) CheckActivationMembers(ctx context.Context, args catalog.ActivationArgs) (signedSet, error) {
	c.calls = append(c.calls, "check")
	return c.store.CheckActivationMembers(ctx, args)
}

// SyncGetClusterMembership implements [membershipHost] with the host's [dragonboat.NodeHost.SyncGetClusterMembership].
func (c *tracedBootstrap) SyncGetClusterMembership(ctx context.Context, shard uint64) (*dragonboat.Membership, error) {
	c.calls = append(c.calls, "membership")
	return c.host.SyncGetClusterMembership(ctx, shard)
}
