package cluster

import (
	"slices"
	"testing"
	"uuid"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/lni/dragonboat/v3"
)

// TestBootstrapStore composes the [bootstrapChecker] with the real [membershipReader] through a [fakeMembershipHost],
// and the real [catalog.Store] over the strict fixture of publication_store_fixture_test.go. Each schedule bootstraps
// a genesis of node-a and, for a recovered generation, creates both tables and recovers the genesis into a generation
// of node-a, node-b and node-c in which node-a owns both tables; the expected activation is the snapshot that
// Bootstrap or the recovery returned. The configured local voter is the generation's last signed member, node-c in a
// recovered generation, which owns no table, and the host's voters are the signed members' replica IDs and Raft
// endpoints. Both are built from the members the fixture signed, not from the Store's answer. The fixture's trusted
// signer, its member lists and the host that stands for the shard are fixture provenance, not a deployment's quorum,
// membership or process authority, which the checker neither has nor checks.
//
// The schedules check each generation, sign a shared Raft address, change the configured local voter or host, or
// advance the catalog within or beyond the generation, withdraw trust of the signer's key or remove the recovery
// authorization from fixture storage between observations.
// A swap of two remote voters' Raft endpoints preserves both sets and the local voter's exact mapping but not the
// signed replica-to-address pairs. Each schedule checks request order, current pointer writes and fixture refusals.
func TestBootstrapStore(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// recovered checks a recovered generation rather than the genesis.
		recovered  bool
		sharedRaft bool
		// local changes the configured local voter, and shard the host's voters.
		local func(*catalog.BootstrapMember)
		shard func(map[uint64]string)
		// between changes the catalog just before the second observation.
		between func(*psEnv, *catalog.Store)
		// calls is how many of the check's requests are made, in this order: the first observation, the membership read
		// and the second observation.
		calls int
		// refusals are the fixture's expected refusals during the check.
		refusals []string
		wantErr  bool
	}{
		{name: "Success: a genesis's one signed voter is the shard's one voter and the local voter", calls: 3},
		{
			name:      "Success: a recovered generation's three signed voters are the shard's voters, and the local voter owns no table",
			recovered: true,
			calls:     3,
		},
		{
			name:       "Error: a signed recovery naming one Raft endpoint twice makes no membership read",
			recovered:  true,
			sharedRaft: true,
			calls:      1,
			wantErr:    true,
		},
		{
			name:      "Error: a configured local voter with another incarnation makes no membership read",
			recovered: true,
			local:     func(m *catalog.BootstrapMember) { m.Incarnation = uuid.New().String() },
			calls:     1,
			wantErr:   true,
		},
		{
			name:      "Error: a shard voter at another Raft address fails before the second observation",
			recovered: true,
			shard:     func(nodes map[uint64]string) { nodes[3] = "node-c:26001" },
			calls:     2,
			wantErr:   true,
		},
		{
			name:      "Error: two remote voters at each other's signed Raft addresses",
			recovered: true,
			shard:     func(nodes map[uint64]string) { nodes[1], nodes[2] = nodes[2], nodes[1] },
			calls:     2,
			wantErr:   true,
		},
		{
			name: "Error: same-generation table creation after the membership read supersedes the activation snapshot",
			between: func(e *psEnv, s *catalog.Store) {
				if err := e.tryCreate(s, e.creator, e.access.mint(e.creator), true, false); err != nil {
					e.t.Fatal("publishing tables between bootstrap observations:", err)
				}
			},
			calls:   3,
			wantErr: true,
		},
		{
			name:      "Error: a successor recovery before the second observation fails the check",
			recovered: true,
			between: func(e *psEnv, s *catalog.Store) {
				e.recover(s, []*storage.Member{psMember("node-a", 1), psMember("node-b", 2)})
			},
			calls:   3,
			wantErr: true,
		},
		{
			name:      "Error: matching membership cannot substitute for a missing recovery authorization on the second observation",
			recovered: true,
			between: func(e *psEnv, _ *catalog.Store) {
				generation, err := psRel(e.pointer().GetGenerationRecord().GetLocation())
				if err != nil {
					e.t.Fatal(err)
				}
				var record storage.GenerationRecord
				e.decode(generation, &record)
				auth, err := psRel(record.GetAuthorization().GetLocation())
				if err != nil {
					e.t.Fatal(err)
				}
				e.backend.mu.Lock()
				defer e.backend.mu.Unlock()
				if e.backend.objects[auth] == nil {
					e.t.Fatal("missing fixture authorization before removal:", auth)
				}
				delete(e.backend.objects, auth)
			},
			calls:   3,
			wantErr: true,
		},
		{
			name:      "Error: the signer's key withdrawn from trust before the second observation fails the check",
			recovered: true,
			between:   func(e *psEnv, _ *catalog.Store) { delete(e.trust.keys, e.signer.kid) },
			calls:     3,
			refusals:  []string{"trust: untrusted algorithm or key"},
			wantErr:   true,
		},
	}
	for _, test := range tests {
		e := newPSEnv(t)
		s := e.open()
		view, err := e.tryBootstrap(s, e.signer)
		if err != nil {
			t.Fatalf("TestBootstrapStore(%s): Bootstrap: %v", test.name, err)
		}
		if test.recovered {
			if err := e.tryCreate(s, e.creator, e.access.mint(e.creator), true, false); err != nil {
				t.Fatalf("TestBootstrapStore(%s): create: %v", test.name, err)
			}
			members := []*storage.Member{psMember("node-a", 1), psMember("node-b", 2), psMember("node-c", 3)}
			if test.sharedRaft {
				members[2].RaftEndpoint = members[1].RaftEndpoint
			}
			view = e.recover(s, members)
			if test.sharedRaft {
				signed, err := s.CheckActivationMembers(t.Context(), expecting(view.Snapshot))
				if err != nil {
					t.Fatalf("TestBootstrapStore(%s): observing signed recovery: %v", test.name, err)
				}
				matches := 0
				for _, member := range signed.All() {
					if member.RaftEndpoint == members[1].RaftEndpoint {
						matches++
					}
				}
				if matches != 2 {
					t.Fatalf("TestBootstrapStore(%s): %d signed voters share the address, want 2", test.name, matches)
				}
			}
		}
		members := e.members[view.Snapshot.GetGeneration()]
		nodes := make(map[uint64]string, len(members))
		for _, m := range members {
			nodes[m.GetReplicaId()] = m.GetRaftEndpoint()
		}
		last := members[len(members)-1]
		local := catalog.BootstrapMember{
			Node: model.NodeID(last.GetNodeId()), Incarnation: last.GetProcessIncarnation(), ReplicaID: last.GetReplicaId(),
			Endpoint: last.GetEndpoint(), RaftEndpoint: last.GetRaftEndpoint(), Weight: last.GetWeight(),
		}
		if test.recovered {
			tables := view.Snapshot.GetTables()
			for _, table := range tables.All() {
				if table.GetOwner().Node == local.Node {
					t.Fatalf("TestBootstrapStore(%s): the local voter %s owns a table", test.name, local.Node)
				}
			}
			if tables.Len() == 0 {
				t.Fatalf("TestBootstrapStore(%s): the recovered generation has no table", test.name)
			}
		}
		if test.local != nil {
			test.local(&local)
		}
		if test.shard != nil {
			test.shard(nodes)
		}

		h := &fakeMembershipHost{reply: &dragonboat.Membership{Nodes: nodes}}
		// hookPuts are the current pointer's writes the schedule's own change makes; the checker makes none.
		hookPuts, puts := 0, e.backend.puts("catalog/current.pb")
		c := &tracedMembers{store: s, host: h}
		if test.between != nil {
			c.between = func() {
				n := e.backend.puts("catalog/current.pb")
				test.between(e, s)
				hookPuts += e.backend.puts("catalog/current.pb") - n
			}
		}
		b := bootstrapCheckerOf(t, bootstrapArgs{Expected: expecting(view.Snapshot), Local: local, Catalog: c, Membership: membershipReaderOf(t, h)})
		ctx, cancel := contextOf(t, dated)
		err = b.check(ctx)
		cancel()

		if (err != nil) != test.wantErr {
			t.Errorf("TestBootstrapStore(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		}
		// Of calls requests, (calls+1)/2 are observations and calls/2 the read, which follows the first observation and
		// precedes the second.
		if want := []int{0, 1}[:(test.calls+1)/2]; !slices.Equal(c.reads, want) || h.calls != test.calls/2 {
			t.Errorf("TestBootstrapStore(%s): made observations after %v reads and %d reads in all, want after %v and %d", test.name,
				c.reads, h.calls, want, test.calls/2)
		}
		if got := e.backend.puts("catalog/current.pb") - puts; got != hookPuts {
			t.Errorf("TestBootstrapStore(%s): the current pointer was written %d times, want the schedule's %d", test.name, got, hookPuts)
		}
		if got := e.log.refusals(); !slices.Equal(got, test.refusals) {
			t.Errorf("TestBootstrapStore(%s): got refusals %v, want %v", test.name, got, test.refusals)
		}
		if broken := e.log.broken(); len(broken) != 0 {
			t.Errorf("TestBootstrapStore(%s): fixture violations: %v", test.name, broken)
		}
	}
}

// tracedMembers is a [catalog.Store] as a [bootstrapCatalog] that records, for each observation made through it, how
// many reads host had then received and, when between is set, runs between just before the second observation reaches
// the Store. It changes neither the request nor its answer. It is not safe for concurrent use.
type tracedMembers struct {
	store   *catalog.Store
	host    *fakeMembershipHost
	between func()

	// reads is how many reads host had received at each observation.
	reads []int
}

// CheckActivationMembers implements [bootstrapCatalog] with the store's [catalog.Store.CheckActivationMembers].
func (c *tracedMembers) CheckActivationMembers(ctx context.Context, args catalog.ActivationArgs) (signedSet, error) {
	if c.reads = append(c.reads, c.host.calls); len(c.reads) == 2 && c.between != nil {
		c.between()
	}
	return c.store.CheckActivationMembers(ctx, args)
}
