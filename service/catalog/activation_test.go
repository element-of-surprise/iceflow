package catalog_test

// Activation-observation rows over the [ccCase] of command_contracts_test.go. Every activation, and every later commit
// a row makes, is published by the actual Store's [catalog.Store.Bootstrap], [catalog.Store.Prepare] and
// [catalog.Store.Commit] or [catalog.Store.PublishOwnership] against the fake Blob, control, access and publisher
// fixture, and the signed records are the fixture's. No row seeds an object the Store writes itself.

import (
	"fmt"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"google.golang.org/protobuf/proto"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/admin"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// acActivation is a generation's activation as a row expects [catalog.Store.CheckActivation] and
// [catalog.Store.CheckActivationMembers] to observe it.
type acActivation struct {
	// args are the exact expectations of the generation, its record and the snapshot that activated it.
	args catalog.ActivationArgs
	// snapshot is the activation snapshot as the publishing process read it.
	snapshot model.ImCatalogSnapshot
	// record and auth are the generation's record and its signed authorization.
	record, auth genesisObject
	// members are the voters that record binds.
	members []catalog.BootstrapMember
}

// acGenesis is the bootstrapped genesis generation's activation by the genesis snapshot.
func (c *ccCase) acGenesis() acActivation {
	c.t.Helper()
	return acActivation{
		args: catalog.ActivationArgs{
			Generation: c.genesis.Snapshot.GetGeneration(), Proof: rcRef(c.t, c.e.genesis.GenObject), Snapshot: c.genesis.Snapshot.GetID(),
		},
		snapshot: c.genesis.Snapshot, record: c.e.genesis.GenObject, auth: c.e.genesis.AuthObject, members: acMembers(c.e.genesis.GenObject),
	}
}

// acRecover publishes a recovery of the base's generation, whose authorization's window ends window after now, and
// returns its activation by the published snapshot. The recovery's record binds its one member or, when voters are
// given, exactly voters, which must be in replica order and of which only the first owns the base's tables.
func (c *ccCase) acRecover(window time.Duration, voters ...*storage.Member) acActivation {
	c.t.Helper()
	var body func(*storage.AuthorizationBody)
	var record func(*storage.GenerationRecord)
	if len(voters) != 0 {
		digest := fixtureHash(c.t, "member_set", &storage.MemberSetPreimage{FormatVersion: 1, Members: voters})
		body = func(b *storage.AuthorizationBody) { b.MemberSetSha256 = digest }
		record = func(rec *storage.GenerationRecord) {
			rec.MemberSetSha256, rec.Members = digest, nil
			for _, m := range voters {
				rec.Members = append(rec.Members, proto.Clone(m).(*storage.Member))
			}
			v := voters[0]
			for _, a := range rec.GetAssignments() {
				o := a.GetOwner()
				o.NodeId, o.ProcessIncarnation, o.ReplicaId, o.Endpoint = v.GetNodeId(), v.GetProcessIncarnation(), v.GetReplicaId(), v.GetEndpoint()
			}
		}
	}
	r := c.recovery(-5*time.Minute, window, body, record)
	c.publish(ccRun{cmd: c.recover(r.auth), cand: c.recovered(r)})
	return acActivation{
		args:     catalog.ActivationArgs{Generation: r.generation, Proof: rcRef(c.t, r.record), Snapshot: c.base.Snapshot.GetID()},
		snapshot: c.base.Snapshot, record: r.record, auth: r.auth, members: acMembers(r.record),
	}
}

// acVoters returns three recovery voters in replica order whose node IDs, incarnations, replica IDs, endpoints, Raft
// endpoints and weights all differ.
func acVoters() []*storage.Member {
	return []*storage.Member{
		{NodeId: "node-a", ProcessIncarnation: uuid.New().String(), ReplicaId: 2, Endpoint: "dns:///node-a.iceflow:443", RaftEndpoint: "node-a:26000", Weight: 3},
		{NodeId: "node-d", ProcessIncarnation: uuid.New().String(), ReplicaId: 5, Endpoint: "dns:///node-d.west.iceflow:8443", RaftEndpoint: "10.0.0.4:26100", Weight: 1},
		{NodeId: "node-e", ProcessIncarnation: uuid.New().String(), ReplicaId: 9, Endpoint: "dns:///node-e.east.iceflow:9443", RaftEndpoint: "node-e.raft:27000", Weight: 2},
	}
}

// acMembers returns the voters that record, a generation record the fixture signed, binds, with each field as
// [catalog.BootstrapMember] names it.
func acMembers(record genesisObject) []catalog.BootstrapMember {
	var out []catalog.BootstrapMember
	for _, m := range record.Msg.(*storage.GenerationRecord).GetMembers() {
		out = append(out, catalog.BootstrapMember{
			Node: model.NodeID(m.GetNodeId()), Incarnation: m.GetProcessIncarnation(), ReplicaID: m.GetReplicaId(),
			Endpoint: m.GetEndpoint(), RaftEndpoint: m.GetRaftEndpoint(), Weight: m.GetWeight(),
		})
	}
	return out
}

// newACGenesis is a [ccCase] over an empty genesis whose record binds members voters, built as newCCCase builds its
// ccGenesis case with one.
func newACGenesis(t *testing.T, members int) *ccCase {
	t.Helper()
	e := newRCEnv(t, rcOptions{genesis: genesisOptions{Members: members}})
	c := &ccCase{t: t, e: e, p: e.open(), principal: newTestPrincipal(), other: newTestPrincipal()}
	c.genesis = e.bootstrap(c.p)
	c.base = c.genesis
	return c
}

// acRewrite publishes a data-only Execute [model.Request] that rewrites sales.orders.
func (c *ccCase) acRewrite() {
	c.t.Helper()
	c.publish(ccRun{cmd: c.execute([]model.TableName{ccOrders}, ccDelete(ccOrders)), writes: []model.TableName{ccOrders}, cand: c.rewritten(c.cand(), ccOrders)})
}

// acGrantTable publishes a [model.ReplaceGrants] that gives the other principal sales.orders' only ACL grant.
func (c *ccCase) acGrantTable() {
	c.t.Helper()
	write := pb.TablePermission_TABLE_PERMISSION_READ_WRITE
	k := c.cand().edit(c.t, ccOrders, func(t *model.Table) { t.ACL = []model.Grant{c.grant(c.other, write)} })
	c.publish(ccRun{cmd: c.replace(&admin.GrantSet{Grants: &admin.GrantSet_TableAcl{TableAcl: &admin.TableACL{
		Table: ccIdent(ccOrders), Grants: []*pb.Grant{{Principal: testPBPrincipal(c.other), Permission: write}},
	}}}), cand: k})
}

// acReads requires ordinary [catalog.Store.Current] to still authenticate the catalog, which the process's warm caches
// allow.
func (c *ccCase) acReads() {
	c.t.Helper()
	if _, err := c.p.s.Current(c.t.Context()); err != nil {
		c.t.Fatalf("ccCase.acReads: Current: %v", err)
	}
}

// acSent returns the requests that client sent from journal position mark on.
func acSent(c *ccCase, mark int, client string) []fakeRequest {
	var out []fakeRequest
	for _, ev := range c.e.fb.events()[mark:] {
		if ev.Kind == fakeSent && ev.Request.Client == client {
			out = append(out, ev.Request)
		}
	}
	return out
}

// acOutcome reports how a [catalog.Store.CheckActivation] result differs from exactly want, or from an error with the
// zero snapshot when wantErr is set, and any request in sent other than a Get.
func acOutcome(got model.ImCatalogSnapshot, err error, want model.ImCatalogSnapshot, wantErr bool, sent []fakeRequest) string {
	for _, r := range sent {
		if r.Op != fakeGet {
			return "sent a " + r.Op.String() + " of " + r.Name + ", not only Gets"
		}
	}
	switch {
	case wantErr && err == nil:
		return "got no error, want one"
	case !wantErr && err != nil:
		return "got error " + err.Error() + ", want none"
	case wantErr:
		if diff := cmp.Diff(model.CatalogSnapshot{}, got.Mutable(), snapshotCmp); diff != "" {
			return "returned a snapshot with its error (-zero +got):\n" + diff
		}
	default:
		if diff := cmp.Diff(want.Mutable(), got.Mutable(), snapshotCmp); diff != "" {
			return "snapshot is not the activation (-want +got):\n" + diff
		}
	}
	return ""
}

// acMembersOutcome reports how got, a copy of a [catalog.Store.CheckActivationMembers] result, differs from exactly
// want in any order, or from an error with no voters when wantErr is set, and any request in sent other than a Get.
func acMembersOutcome(got []catalog.BootstrapMember, err error, want []catalog.BootstrapMember, wantErr bool, sent []fakeRequest) string {
	for _, r := range sent {
		if r.Op != fakeGet {
			return "sent a " + r.Op.String() + " of " + r.Name + ", not only Gets"
		}
	}
	switch {
	case wantErr && err == nil:
		return "got no error, want one"
	case !wantErr && err != nil:
		return "got error " + err.Error() + ", want none"
	case wantErr:
		if len(got) != 0 {
			return fmt.Sprintf("returned %d voters with its error", len(got))
		}
	default:
		byReplica := cmpopts.SortSlices(func(x, y catalog.BootstrapMember) bool { return x.ReplicaID < y.ReplicaID })
		if diff := cmp.Diff(want, got, byReplica); diff != "" {
			return "voters are not the record's (-want +got):\n" + diff
		}
	}
	return ""
}

// TestCheckActivation checks that [catalog.Store.CheckActivation] returns exactly the activation snapshot of a genesis
// or published recovery generation that later data, ACL and namespace grant commits kept, and the zero snapshot when
// the expectations, tables, owners, fresh authorization or its window, evidence, context or Store fail, sending only
// Gets and, for malformed expectations or a closed Store, nothing.
func TestCheckActivation(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// recover checks a published recovery of sales.orders and sales.items; otherwise the empty genesis.
		recover bool
		// later publishes commits after the activation.
		later func(c *ccCase)
		// edit changes the expectations the call is made with.
		edit func(c *ccCase, a *catalog.ActivationArgs)
		// before runs just before the call, after edit, with the activation the row checks.
		before func(c *ccCase, act acActivation)
		// cancel makes the call with a canceled context.
		cancel bool
		// offline requires the call to send no request and check no signature.
		offline bool
		wantErr bool
	}{
		{
			name: "Success: the genesis snapshot activates the genesis generation",
		},
		{
			name:    "Success: a recovery's published snapshot activates its generation",
			recover: true,
		},
		{
			name:  "Success: a namespace grant committed after the genesis keeps the genesis snapshot its activation",
			later: func(c *ccCase) { c.owGrantOps() },
		},
		{
			name:    "Success: data and ACL commits after a recovery keep the recovery's snapshot its activation",
			recover: true,
			later:   func(c *ccCase) { c.acRewrite(); c.acGrantTable() },
		},
		{
			name:    "Success: a restarted process with cold caches observes the activation",
			recover: true,
			later:   func(c *ccCase) { c.acRewrite() },
			before:  func(c *ccCase, _ acActivation) { c.p = c.e.open() },
		},
		{
			name: "Success: a proof's size is not part of its identity",
			edit: func(c *ccCase, a *catalog.ActivationArgs) { a.Proof.Size = 0 },
		},
		{
			name:   "Success: an authorization whose end lies beyond the server-time uncertainty",
			before: func(c *ccCase, _ acActivation) { c.e.fb.clock.Advance(time.Hour - 1750*time.Millisecond) },
		},

		// Malformed expectations and a closed Store are refused before any I/O.
		{
			name:    "Error: the nil generation",
			edit:    func(c *ccCase, a *catalog.ActivationArgs) { a.Generation = model.GenerationID{} },
			offline: true, wantErr: true,
		},
		{
			name:    "Error: the nil activation snapshot",
			edit:    func(c *ccCase, a *catalog.ActivationArgs) { a.Snapshot = model.SnapshotID{} },
			offline: true, wantErr: true,
		},
		{
			name:    "Error: a generation whose record the proof's location does not name",
			edit:    func(c *ccCase, a *catalog.ActivationArgs) { a.Generation = model.GenerationID(uuid.New()) },
			offline: true, wantErr: true,
		},
		{
			name:    "Error: a proof whose digest its location does not name",
			edit:    func(c *ccCase, a *catalog.ActivationArgs) { a.Proof.Digest[0] ^= 0xff },
			offline: true, wantErr: true,
		},
		{
			name: "Error: a closed Store",
			before: func(c *ccCase, _ acActivation) {
				if err := c.p.s.Close(c.t.Context()); err != nil {
					c.t.Fatalf("TestCheckActivation: Close: %v", err)
				}
			},
			offline: true, wantErr: true,
		},

		// The current generation, its record and activation must be exactly the expected ones.
		{
			name: "Error: the generation's canonical proof of the all-zero digest",
			edit: func(c *ccCase, a *catalog.ActivationArgs) {
				a.Proof = model.ObjectRef{Location: genesisLocation(c.e.genesis.Scope, "control/generations/"+a.Generation.String()+"/"+strings.Repeat("0", 64)+".pb")}
			},
			wantErr: true,
		},
		{
			name: "Error: the snapshot ID of a bootstrap that lost to the genesis",
			edit: func(c *ccCase, a *catalog.ActivationArgs) {
				lost := model.SnapshotID(uuid.New())
				if _, err := c.e.open().s.Bootstrap(c.t.Context(), catalog.GenesisArgs{
					Authorization: rcRef(c.t, c.e.genesis.AuthObject), Generation: rcRef(c.t, c.e.genesis.GenObject), Snapshot: lost,
				}); err == nil {
					c.t.Fatalf("TestCheckActivation: a second Bootstrap with another snapshot ID succeeded")
				}
				a.Snapshot = lost
			},
			wantErr: true,
		},
		{
			name:    "Error: a later snapshot of the generation is not its activation",
			recover: true,
			later:   func(c *ccCase) { c.acRewrite() },
			edit:    func(c *ccCase, a *catalog.ActivationArgs) { a.Snapshot = c.base.Snapshot.GetID() },
			wantErr: true,
		},
		{
			name:    "Error: the genesis activation after a recovery superseded its generation",
			recover: true,
			edit:    func(c *ccCase, a *catalog.ActivationArgs) { *a = c.acGenesis().args },
			wantErr: true,
		},

		// Later commits may not change the activation's tables or any owner.
		{
			name:    "Error: a table created after the genesis activation",
			later:   func(c *ccCase) { c.publish(c.create()) },
			wantErr: true,
		},
		{
			name:    "Error: a table dropped after a recovery",
			recover: true,
			later: func(c *ccCase) {
				k := c.cand()
				delete(k.tables, ccItems)
				c.publish(ccRun{cmd: c.execute([]model.TableName{ccItems}, ccDrop(ccItems)), writes: []model.TableName{ccItems}, cand: k})
			},
			wantErr: true,
		},
		{
			name:    "Error: an owner's epoch raised after a recovery",
			recover: true,
			later: func(c *ccCase) {
				c.publish(ccRun{cmd: c.reassign(c.id(ccOrders)), cand: c.cand().edit(c.t, ccOrders, func(t *model.Table) { t.Owner.Epoch++ })})
			},
			wantErr: true,
		},
		{
			name:    "Error: a table moved to another process after a recovery",
			recover: true,
			later: func(c *ccCase) {
				if _, err := c.p.s.PublishOwnership(c.t.Context(), c.owArgs(ccOrders)); err != nil {
					c.t.Fatalf("TestCheckActivation: PublishOwnership: %v", err)
				}
			},
			wantErr: true,
		},

		// The authorization must be fresh: warm caches that let ordinary reads authenticate do not decide.
		{
			name: "Error: an expired authorization ordinary reads still authenticate",
			before: func(c *ccCase, _ acActivation) {
				c.e.fb.clock.Advance(2 * time.Hour)
				c.acReads()
			},
			wantErr: true,
		},
		{
			name:    "Error: an authorization whose end lies within the server-time uncertainty",
			before:  func(c *ccCase, _ acActivation) { c.e.fb.clock.Advance(time.Hour - 750*time.Millisecond) },
			wantErr: true,
		},
		{
			name:    "Error: a server time before the authorization's window",
			before:  func(c *ccCase, _ acActivation) { c.e.fb.setSkew(-10 * time.Minute) },
			wantErr: true,
		},
		{
			name: "Error: a verifier that refuses the warm-cached authorization's signature",
			before: func(c *ccCase, _ acActivation) {
				c.e.sigs.setFail(errors.ErrUnauthorized(c.t.Context(), errors.New("activation test: key revoked")))
				c.acReads()
			},
			wantErr: true,
		},
		{
			name: "Error: a transiently unavailable signature verifier",
			before: func(c *ccCase, _ acActivation) {
				c.e.sigs.setFail(errors.E(c.t.Context(), errors.CatResource, errors.TypeTemporaryUnavailable, errors.New("activation test: verifier down")))
				c.acReads()
			},
			wantErr: true,
		},
		{
			name:    "Error: a missing authorization the warm chain cache does not read",
			recover: true,
			before: func(c *ccCase, act acActivation) {
				c.e.fb.remove(act.auth.Rel)
				c.acReads()
			},
			wantErr: true,
		},
		{
			name:    "Error: a missing activation snapshot the warm chain cache does not read",
			recover: true,
			later:   func(c *ccCase) { c.acRewrite() },
			before: func(c *ccCase, act acActivation) {
				c.e.fb.remove("catalog/snapshots/" + act.snapshot.GetID().String() + ".pb")
				c.acReads()
			},
			wantErr: true,
		},
		{
			name:    "Error: a canceled context",
			cancel:  true,
			wantErr: true,
		},
	}

	for _, test := range tests {
		var c *ccCase
		var act acActivation
		if test.recover {
			c = newCCCase(t, ccTables)
			act = c.acRecover(time.Hour)
		} else {
			c = newCCCase(t, ccGenesis)
			act = c.acGenesis()
		}
		if test.later != nil {
			test.later(c)
		}
		args := act.args
		if test.edit != nil {
			test.edit(c, &args)
		}
		if test.before != nil {
			test.before(c, act)
		}
		ctx := t.Context()
		if test.cancel {
			var cancel context.CancelFunc
			ctx, cancel = context.WithCancel(ctx)
			cancel()
		}
		mark, checks := len(c.e.fb.events()), len(c.e.sigs.calls())
		got, err := c.p.s.CheckActivation(ctx, args)
		sent := acSent(c, mark, c.p.client)
		t.Logf("TestCheckActivation(%s): err = %v", test.name, err)
		if msg := acOutcome(got, err, act.snapshot, test.wantErr, sent); msg != "" {
			t.Errorf("TestCheckActivation(%s): %s", test.name, msg)
			continue
		}
		verified := len(c.e.sigs.calls()) - checks
		if test.offline && (len(sent) != 0 || verified != 0) {
			t.Errorf("TestCheckActivation(%s): sent %d requests and checked %d signatures, want none", test.name, len(sent), verified)
		}
		if test.wantErr {
			continue
		}
		// Each success reads the generation's record and authorization and verifies its signature afresh.
		if verified == 0 {
			t.Errorf("TestCheckActivation(%s): checked no signature", test.name)
		}
		for _, o := range []genesisObject{act.record, act.auth} {
			if n := len(rcpSent(c.e, mark, fakeGet, o.Rel)); n == 0 {
				t.Errorf("TestCheckActivation(%s): did not read %s", test.name, o.Rel)
			}
		}
	}
}

// TestCheckActivationSchedules parks the second current pointer read of a [catalog.Store.CheckActivation] made through
// another Store instance over the same fixture, in this test process, while a row publishes through the case's own
// Store or advances the clock. It checks that a moved pointer, an authorization window that ended or a server time
// sample that went stale during the call fails it with the zero snapshot, without a third read, and that the moved
// pointer's and the stale sample's errors carry the [errors.LevelWarn] log level.
func TestCheckActivationSchedules(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// window is the authorization window of a recovery the call checks; zero checks the genesis.
		window time.Duration
		// during runs while the call's second read of the current pointer is parked before it is sent.
		during  func(c *ccCase)
		wantErr bool
		// wantWarn requires the error to be an [errors.Error] whose [errors.Error.LogLevel] is [errors.LevelWarn].
		wantWarn bool
	}{
		{
			name: "Success: a re-read of the pointer released without delay",
		},
		{
			name:   "Success: a recovery's authorization outlasts a delayed re-read",
			window: 30 * time.Second,
			during: func(c *ccCase) { c.e.fb.clock.Advance(20 * time.Second) },
		},
		{
			name:    "Error: a publication that keeps the activation moves the pointer before the re-read",
			during:  func(c *ccCase) { c.owGrantOps() },
			wantErr: true, wantWarn: true,
		},
		{
			name:    "Error: a recovery's authorization expires before the re-read",
			window:  30 * time.Second,
			during:  func(c *ccCase) { c.e.fb.clock.Advance(40 * time.Second) },
			wantErr: true,
		},
		{
			name:    "Error: a re-read delayed past the authorization read's maximum sample age",
			during:  func(c *ccCase) { c.e.fb.clock.Advance(61 * time.Second) },
			wantErr: true, wantWarn: true,
		},
	}

	for _, test := range tests {
		var c *ccCase
		var act acActivation
		if test.window != 0 {
			c = newCCCase(t, ccTables)
			act = c.acRecover(test.window)
		} else {
			c = newCCCase(t, ccGenesis)
			act = c.acGenesis()
		}
		// The call runs through another Store instance in this test process, with its own fixture client, so the
		// requests of a publication through the case's Store during it are not its own.
		q := c.e.open()
		pointer, reads := c.e.fb.name(currentRel), 0
		held := c.e.fb.arm(fakeFault{Stall: true, Match: func(r fakeRequest) bool {
			if r.Client != q.client || r.Op != fakeGet || r.Name != pointer {
				return false
			}
			reads++
			return reads == 2
		}})
		mark := len(c.e.fb.events())
		var got model.ImCatalogSnapshot
		call := chGo(t.Context(), func() error {
			var err error
			got, err = q.s.CheckActivation(t.Context(), act.args)
			return err
		})
		held.Stalled()
		if test.during != nil {
			test.during(c)
		}
		held.Send()
		err := call.wait(t)
		t.Logf("TestCheckActivationSchedules(%s): err = %v", test.name, err)
		sent := acSent(c, mark, q.client)
		if msg := acOutcome(got, err, act.snapshot, test.wantErr, sent); msg != "" {
			t.Errorf("TestCheckActivationSchedules(%s): %s", test.name, msg)
			continue
		}
		var pointers int
		for _, r := range sent {
			if r.Name == pointer {
				pointers++
			}
		}
		if pointers != 2 {
			t.Errorf("TestCheckActivationSchedules(%s): read the current pointer %d times, want 2", test.name, pointers)
		}
		// [errors.Error.Log] logs at the error's level: a routine, retryable pointer move or stale server time sample
		// must warn, not log an error. Of the uncertain server time failures, only a bounds failure such as the stale
		// sample's promises that level; a calibration failure keeps its own.
		if e, ok := errors.AsType[errors.Error](err); test.wantWarn && (!ok || e.LogLevel != errors.LevelWarn) {
			t.Errorf("TestCheckActivationSchedules(%s): got an errors.Error %t logged at %v, want one logged at %v", test.name, ok, e.LogLevel, errors.LevelWarn)
		}
	}
}

// TestCheckActivationMembers checks that [catalog.Store.CheckActivationMembers] returns exactly every voter, in any
// order, that the signed record of a genesis or published recovery generation binds, whether or not it owns a table,
// including after data, ACL and namespace grant commits that keep the activation, and no voters when the expectations,
// tables, fresh authorization or its window, evidence, context or Store fail, sending only Gets and, for malformed
// expectations, a closed Store or a canceled context, nothing.
func TestCheckActivationMembers(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// recover checks a published recovery of sales.orders and sales.items whose record binds acVoters, of which only
		// the first owns a table; otherwise an empty genesis whose record binds three voters.
		recover bool
		// later publishes commits after the activation.
		later func(c *ccCase)
		// edit changes the expectations the call is made with.
		edit func(c *ccCase, a *catalog.ActivationArgs)
		// before runs just before the call, after edit, with the activation the row checks.
		before func(c *ccCase, act acActivation)
		// cancel makes the call with a canceled context.
		cancel bool
		// offline requires the call to send no request and check no signature.
		offline bool
		wantErr bool
	}{
		{
			name: "Success: an empty genesis's three voters, none of which owns a table",
		},
		{
			name:    "Success: a recovery's three voters with every signed field, of which only one owns the tables",
			recover: true,
		},
		{
			name:  "Success: a namespace grant committed after the genesis keeps its voters",
			later: func(c *ccCase) { c.owGrantOps() },
		},
		{
			name:    "Success: data and ACL commits after a recovery keep its voters",
			recover: true,
			later:   func(c *ccCase) { c.acRewrite(); c.acGrantTable() },
		},
		{
			name:    "Success: a restarted process with cold caches observes a recovery's voters",
			recover: true,
			later:   func(c *ccCase) { c.acRewrite() },
			before:  func(c *ccCase, _ acActivation) { c.p = c.e.open() },
		},

		// Malformed expectations, a closed Store and a canceled context are refused before any I/O.
		{
			name:    "Error: the nil generation",
			edit:    func(c *ccCase, a *catalog.ActivationArgs) { a.Generation = model.GenerationID{} },
			offline: true, wantErr: true,
		},
		{
			name:    "Error: the nil activation snapshot",
			edit:    func(c *ccCase, a *catalog.ActivationArgs) { a.Snapshot = model.SnapshotID{} },
			offline: true, wantErr: true,
		},
		{
			name:    "Error: a proof whose digest its location does not name",
			edit:    func(c *ccCase, a *catalog.ActivationArgs) { a.Proof.Digest[0] ^= 0xff },
			offline: true, wantErr: true,
		},
		{
			name: "Error: a closed Store",
			before: func(c *ccCase, _ acActivation) {
				if err := c.p.s.Close(c.t.Context()); err != nil {
					c.t.Fatalf("TestCheckActivationMembers: Close: %v", err)
				}
			},
			offline: true, wantErr: true,
		},
		{
			name:    "Error: a canceled context",
			cancel:  true,
			offline: true, wantErr: true,
		},

		// The current generation and its activation must be exactly the expected ones, with the activation's tables.
		{
			name:    "Error: a later snapshot of the recovery's generation is not its activation",
			recover: true,
			later:   func(c *ccCase) { c.acRewrite() },
			edit:    func(c *ccCase, a *catalog.ActivationArgs) { a.Snapshot = c.base.Snapshot.GetID() },
			wantErr: true,
		},
		{
			name:    "Error: the genesis activation after a recovery superseded its generation",
			recover: true,
			edit:    func(c *ccCase, a *catalog.ActivationArgs) { *a = c.acGenesis().args },
			wantErr: true,
		},
		{
			name:    "Error: a table created after the genesis activation",
			later:   func(c *ccCase) { c.publish(c.create()) },
			wantErr: true,
		},

		// Warm caches that let ordinary reads authenticate do not replace the fresh authorization or its window.
		{
			name: "Error: an expired authorization ordinary reads still authenticate",
			before: func(c *ccCase, _ acActivation) {
				c.e.fb.clock.Advance(2 * time.Hour)
				c.acReads()
			},
			wantErr: true,
		},
		{
			name: "Error: a verifier that refuses the warm-cached authorization's signature",
			before: func(c *ccCase, _ acActivation) {
				c.e.sigs.setFail(errors.ErrUnauthorized(c.t.Context(), errors.New("activation members test: key revoked")))
				c.acReads()
			},
			wantErr: true,
		},
		{
			name:    "Error: a missing recovery authorization the warm chain cache does not read",
			recover: true,
			before: func(c *ccCase, act acActivation) {
				c.e.fb.remove(act.auth.Rel)
				c.acReads()
			},
			wantErr: true,
		},
	}

	for _, test := range tests {
		var c *ccCase
		var act acActivation
		if test.recover {
			c = newCCCase(t, ccTables)
			act = c.acRecover(time.Hour, acVoters()...)
		} else {
			c = newACGenesis(t, 3)
			act = c.acGenesis()
		}
		if len(act.members) != 3 {
			t.Fatalf("TestCheckActivationMembers(%s): the fixture's record binds %d voters, want 3", test.name, len(act.members))
		}
		if test.later != nil {
			test.later(c)
		}
		args := act.args
		if test.edit != nil {
			test.edit(c, &args)
		}
		if test.before != nil {
			test.before(c, act)
		}
		ctx := t.Context()
		if test.cancel {
			var cancel context.CancelFunc
			ctx, cancel = context.WithCancel(ctx)
			cancel()
		}
		mark, checks := len(c.e.fb.events()), len(c.e.sigs.calls())
		got, err := c.p.s.CheckActivationMembers(ctx, args)
		sent := acSent(c, mark, c.p.client)
		t.Logf("TestCheckActivationMembers(%s): err = %v", test.name, err)
		if msg := acMembersOutcome(got.Copy(), err, act.members, test.wantErr, sent); msg != "" {
			t.Errorf("TestCheckActivationMembers(%s): %s", test.name, msg)
			continue
		}
		verified := len(c.e.sigs.calls()) - checks
		if test.offline && (len(sent) != 0 || verified != 0) {
			t.Errorf("TestCheckActivationMembers(%s): sent %d requests and checked %d signatures, want none", test.name, len(sent), verified)
		}
		if test.wantErr {
			continue
		}
		// Each success reads the generation's record and authorization and verifies its signature afresh.
		if verified == 0 {
			t.Errorf("TestCheckActivationMembers(%s): checked no signature", test.name)
		}
		for _, o := range []genesisObject{act.record, act.auth} {
			if n := len(rcpSent(c.e, mark, fakeGet, o.Rel)); n == 0 {
				t.Errorf("TestCheckActivationMembers(%s): did not read %s", test.name, o.Rel)
			}
		}
	}
}

// TestCheckActivationMembersSchedules parks the second current pointer read of a
// [catalog.Store.CheckActivationMembers] made through another Store instance over the same fixture, in this test
// process, while a row publishes through the case's own Store, advances the clock or cancels the call's context. It
// checks that a call released in time returns the record's voters, and that a moved pointer, an authorization window
// that ended, a server time sample that went stale or a context that ended during the call fails it with no voters,
// without a third pointer read and, for the ended context, without sending the parked one.
func TestCheckActivationMembersSchedules(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// window is the authorization window of a recovery the call checks; zero checks the genesis.
		window time.Duration
		// during runs while the call's second read of the current pointer is parked before it is sent.
		during func(c *ccCase)
		// cancel ends the call's context while that read is parked.
		cancel  bool
		wantErr bool
	}{
		{
			name: "Success: a re-read of the pointer released without delay",
		},
		{
			name:   "Success: a recovery's authorization outlasts a delayed re-read",
			window: 30 * time.Second,
			during: func(c *ccCase) { c.e.fb.clock.Advance(20 * time.Second) },
		},
		{
			name:    "Error: a publication that keeps the activation moves the pointer before the re-read",
			during:  func(c *ccCase) { c.owGrantOps() },
			wantErr: true,
		},
		{
			name:    "Error: a recovery's authorization expires before the re-read",
			window:  30 * time.Second,
			during:  func(c *ccCase) { c.e.fb.clock.Advance(40 * time.Second) },
			wantErr: true,
		},
		{
			name:    "Error: a re-read delayed past the authorization read's maximum sample age",
			during:  func(c *ccCase) { c.e.fb.clock.Advance(61 * time.Second) },
			wantErr: true,
		},
		{
			name:    "Error: the call's context ends before the re-read",
			cancel:  true,
			wantErr: true,
		},
	}

	for _, test := range tests {
		var c *ccCase
		var act acActivation
		if test.window != 0 {
			c = newCCCase(t, ccTables)
			act = c.acRecover(test.window)
		} else {
			c = newCCCase(t, ccGenesis)
			act = c.acGenesis()
		}
		// The call runs through another Store instance in this test process, with its own fixture client, so the
		// requests of a publication through the case's Store during it are not its own.
		q := c.e.open()
		pointer, reads := c.e.fb.name(currentRel), 0
		held := c.e.fb.arm(fakeFault{Stall: true, Match: func(r fakeRequest) bool {
			if r.Client != q.client || r.Op != fakeGet || r.Name != pointer {
				return false
			}
			reads++
			return reads == 2
		}})
		ctx, cancel := context.WithCancel(t.Context())
		mark := len(c.e.fb.events())
		var got []catalog.BootstrapMember
		call := chGo(t.Context(), func() error {
			members, err := q.s.CheckActivationMembers(ctx, act.args)
			got = members.Copy()
			return err
		})
		held.Stalled()
		if test.during != nil {
			test.during(c)
		}
		if test.cancel {
			cancel()
		}
		// A canceled call's parked read is never sent, and Send returns at once once the call has returned.
		held.Send()
		err := call.wait(t)
		cancel()
		t.Logf("TestCheckActivationMembersSchedules(%s): err = %v", test.name, err)
		sent := acSent(c, mark, q.client)
		if msg := acMembersOutcome(got, err, act.members, test.wantErr, sent); msg != "" {
			t.Errorf("TestCheckActivationMembersSchedules(%s): %s", test.name, msg)
			continue
		}
		// A canceled call never sends its parked re-read; no call reads the pointer a third time.
		var pointers int
		for _, r := range sent {
			if r.Name == pointer {
				pointers++
			}
		}
		want := 2
		if test.cancel {
			want = 1
		}
		if pointers != want {
			t.Errorf("TestCheckActivationMembersSchedules(%s): read the current pointer %d times, want %d", test.name, pointers, want)
		}
	}
}
