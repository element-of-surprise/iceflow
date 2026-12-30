package cluster

import (
	"slices"
	"testing"
	"uuid"

	"github.com/element-of-surprise/iceflow/proto/raft"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/lni/dragonboat/v3/client"
	sm "github.com/lni/dragonboat/v3/statemachine"
	"google.golang.org/protobuf/proto"
)

// TestActivationStore composes the [activator] with the real [raftClient] and an inactive real [stateMachine] through
// [psHost], and the real [catalog.Store] over the strict fixture of publication_store_fixture_test.go. Each schedule
// bootstraps a genesis of node-a and, for a recovered generation, creates both tables and recovers the genesis into a
// generation of node-a and node-b in which node-a owns both; the expected activation is the snapshot that Bootstrap or
// the recovery returned. The fixture's trusted signer, its member lists and the one adapter that stands for the shard
// are fixture provenance, not a deployment's quorum, membership or process authority, which the activator neither has
// nor checks.
//
// The schedules activate each generation, lose the reply of the applied activation, recover the catalog past the
// generation or withdraw the fixture's trust of the signer's key between the proposal and the second check, and expect
// another activation snapshot. Each checks the order of the activator's catalog checks and shard requests, the exact
// evidence every proposal carried, the complete state the adapter ends with, the current pointer's writes, and the
// fixture's refusals and violations.
func TestActivationStore(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// recovered expects the activation of a recovered generation rather than of the genesis.
		recovered bool
		// expect changes the expected activation.
		expect func(*catalog.ActivationArgs)
		// lose loses the reply of the applied activation, after which a later step must succeed.
		lose bool
		// between changes the catalog just before the second check.
		between func(*psEnv, *catalog.Store)
		// calls is the order of the catalog checks and shard requests of the step and of any later step.
		calls []string
		// active is set when the adapter must end active from the expected activation, and otherwise it stays inactive.
		active bool
		// refusals are the fixture's expected refusals during the steps.
		refusals []string
		wantErr  bool
	}{
		{
			name:   "Success: a genesis's empty initial ownership activates",
			calls:  []string{"check", "read", "propose", "check"},
			active: true,
		},
		{
			name:      "Success: a recovered generation's initial ownership activates",
			recovered: true,
			calls:     []string{"check", "read", "propose", "check"},
			active:    true,
		},
		{
			name:      "Error: the lost reply of the applied activation fails the step, and a later step reconciles without a proposal",
			recovered: true,
			lose:      true,
			calls:     []string{"check", "read", "propose", "check", "read", "check"},
			active:    true,
			wantErr:   true,
		},
		{
			name:      "Error: a successor recovery before the second check fails the step and leaves the shard active",
			recovered: true,
			between: func(e *psEnv, s *catalog.Store) {
				e.recover(s, []*storage.Member{psMember("node-a", 1), psMember("node-b", 2)})
			},
			calls:   []string{"check", "read", "propose", "check"},
			active:  true,
			wantErr: true,
		},
		{
			name:      "Error: the signer's key withdrawn from trust before the second check fails the step and leaves the shard active",
			recovered: true,
			between:   func(e *psEnv, _ *catalog.Store) { delete(e.trust.keys, e.signer.kid) },
			calls:     []string{"check", "read", "propose", "check"},
			active:    true,
			refusals:  []string{"trust: untrusted algorithm or key"},
			wantErr:   true,
		},
		{
			name:      "Error: an expected activation by another snapshot is refused before any shard request",
			recovered: true,
			expect:    func(a *catalog.ActivationArgs) { a.Snapshot = model.SnapshotID(uuid.New()) },
			calls:     []string{"check"},
			wantErr:   true,
		},
	}
	for _, test := range tests {
		e := newPSEnv(t)
		s := e.open()
		view, err := e.tryBootstrap(s, e.signer)
		if err != nil {
			t.Fatalf("TestActivationStore(%s): Bootstrap: %v", test.name, err)
		}
		if test.recovered {
			if err := e.tryCreate(s, e.creator, e.access.mint(e.creator), true, false); err != nil {
				t.Fatalf("TestActivationStore(%s): create: %v", test.name, err)
			}
			view = e.recover(s, []*storage.Member{psMember("node-a", 1), psMember("node-b", 2)})
		}
		generation := view.Snapshot.GetGeneration()
		adapter, err := newStateMachine(t.Context(), generation)
		if err != nil {
			t.Fatalf("TestActivationStore(%s): newStateMachine: %v", test.name, err)
		}
		var calls []string
		ps := &psHost{locked: &lockedHost{adapter: adapter}}
		h := &tracedHost{t: t, host: ps, calls: &calls}
		if test.lose {
			ps.loseNext(func(c *raft.Command) bool { return c.GetActivateGeneration() != nil })
		}
		r, err := newRaftClient(t.Context(), h, hostShard, generation)
		if err != nil {
			t.Fatalf("TestActivationStore(%s): newRaftClient: %v", test.name, err)
		}
		expected := expecting(view.Snapshot)
		if test.expect != nil {
			test.expect(&expected)
		}
		// hookPuts are the current pointer's writes the schedule's own change makes; the activator makes none.
		hookPuts, puts := 0, e.backend.puts("catalog/current.pb")
		c := &tracedStore{store: s, calls: &calls}
		if test.between != nil {
			c.between = func() {
				n := e.backend.puts("catalog/current.pb")
				test.between(e, s)
				hookPuts += e.backend.puts("catalog/current.pb") - n
			}
		}
		a := activatorOf(t, expected, c, r)
		step := func() error {
			ctx, cancel := contextOf(t, dated)
			defer cancel()
			return a.step(ctx)
		}

		if err := step(); (err != nil) != test.wantErr {
			t.Errorf("TestActivationStore(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		}
		if test.lose {
			if err := step(); err != nil {
				t.Errorf("TestActivationStore(%s): the later step: %v", test.name, err)
			}
		}

		if !slices.Equal(calls, test.calls) {
			t.Errorf("TestActivationStore(%s): got calls %v, want %v", test.name, calls, test.calls)
		}
		activation := &raft.Command{
			Version: raftFormat, GenerationUuid: generation.String(),
			Operation: &raft.Command_ActivateGeneration{
				ActivateGeneration: &raft.ActivateGeneration{Snapshot: wireEvidence(evidenceFor(t, view.Snapshot))},
			},
		}
		for i, cmd := range h.proposed {
			if !proto.Equal(cmd, activation) {
				t.Errorf("TestActivationStore(%s): proposal %d is %v, want %v", test.name, i+1, cmd, activation)
			}
		}
		m, err := newMachine(t.Context(), generation)
		if err != nil {
			t.Fatalf("TestActivationStore(%s): newMachine: %v", test.name, err)
		}
		if test.active {
			if err := m.activateGeneration(t.Context(), view.Snapshot); err != nil {
				t.Fatalf("TestActivationStore(%s): activateGeneration: %v", test.name, err)
			}
		}
		if got, want := ps.state(), stateOf(m); got != want {
			t.Errorf("TestActivationStore(%s): the adapter holds %s, want %s", test.name, got, want)
		}
		if lost := ps.losses(); test.lose != (lost == 1) || lost > 1 {
			t.Errorf("TestActivationStore(%s): the host lost %d replies, want lose == %t", test.name, lost, test.lose)
		}
		if got := e.backend.puts("catalog/current.pb") - puts; got != hookPuts {
			t.Errorf("TestActivationStore(%s): the current pointer was written %d times, want the schedule's %d", test.name, got, hookPuts)
		}
		if got := e.log.refusals(); !slices.Equal(got, test.refusals) {
			t.Errorf("TestActivationStore(%s): got refusals %v, want %v", test.name, got, test.refusals)
		}
		if broken := e.log.broken(); len(broken) != 0 {
			t.Errorf("TestActivationStore(%s): fixture violations: %v", test.name, broken)
		}
	}
}

// tracedHost is a [raftHost] that forwards every request to [tracedHost.host], either the fixture's [psHost] or an
// actual [github.com/lni/dragonboat/v3.NodeHost], and changes neither the request nor its answer. Before forwarding,
// it appends "read" or "propose" to [tracedHost.calls] for each shard read and proposal made through it, and keeps the
// decoded [raft.Command] of each proposal in [tracedHost.proposed], reporting through [tracedHost.t] any that does not
// decode. It is not safe for concurrent use.
type tracedHost struct {
	t        *testing.T
	host     raftHost
	calls    *[]string
	proposed []*raft.Command
}

// GetNoOPSession implements [raftHost] with the no-op session of [tracedHost.host], which it neither traces nor
// changes.
func (h *tracedHost) GetNoOPSession(shard uint64) *client.Session {
	return h.host.GetNoOPSession(shard)
}

// SyncRead implements [raftHost].
func (h *tracedHost) SyncRead(ctx context.Context, shard uint64, query any) (any, error) {
	*h.calls = append(*h.calls, "read")
	return h.host.SyncRead(ctx, shard, query)
}

// SyncPropose implements [raftHost].
func (h *tracedHost) SyncPropose(ctx context.Context, s *client.Session, cmd []byte) (sm.Result, error) {
	*h.calls = append(*h.calls, "propose")
	c := &raft.Command{}
	if err := proto.Unmarshal(cmd, c); err != nil {
		h.t.Errorf("tracedHost: a proposal that does not decode: %v", err)
	}
	h.proposed = append(h.proposed, c)
	return h.host.SyncPropose(ctx, s, cmd)
}

// tracedStore is a [catalog.Store] as an [activationCatalog] that appends "check" to calls for each check made through
// it and, when between is set, runs between just before the second check reaches the Store. It is not safe for
// concurrent use.
type tracedStore struct {
	store   *catalog.Store
	calls   *[]string
	between func()
	checks  int
}

// CheckActivation implements [activationCatalog] with the store's [catalog.Store.CheckActivation].
func (c *tracedStore) CheckActivation(ctx context.Context, args catalog.ActivationArgs) (model.ImCatalogSnapshot, error) {
	*c.calls = append(*c.calls, "check")
	if c.checks++; c.checks == 2 && c.between != nil {
		c.between()
	}
	return c.store.CheckActivation(ctx, args)
}
