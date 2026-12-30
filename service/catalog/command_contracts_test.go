package catalog_test

// Command-contract rows for Prepare and Commit over the rcEnv of runtime_c_env_test.go. Each row bootstraps a catalog
// and, unless it starts from genesis, publishes sales.orders and sales.items through one committed Execute create. Every
// attempt is admitted through the catalog's own Identify, Reserve and Pin and published through its own Prepare and
// Commit. Only objects another party uploads are seeded, exactly as that party stores them: each attempt's validation
// receipt and inventory, which its worker writes beneath the attempt's control directory, and a recovery's signed
// authorization and generation record, which a recovery administrator uploads as a genesis's are, signed by the env's
// trusted key. Each receipt binds the attempt's intent and the exact table states of its base and candidate.

import (
	"cmp"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
	"uuid"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/admin"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
)

var (
	ccOrders = model.NewTableName("sales", "orders")
	ccItems  = model.NewTableName("sales", "items")
)

// ccSetup is what a row's catalog holds before the command under test.
type ccSetup uint8

const (
	// ccTables is sales.orders and sales.items, published by a committed Execute create.
	ccTables ccSetup = iota
	// ccGenesis is the bootstrapped empty catalog.
	ccGenesis
	// ccGranted is ccTables and then the ops namespace's create grant to the other principal.
	ccGranted
)

// ccCase is one row's catalog and callers.
type ccCase struct {
	t *testing.T
	e *rcEnv
	p rcProcess
	// principal issues every command; other is a principal the row's grants name.
	principal, other model.Principal
	// genesis is the bootstrapped view and base the current view the command under test is admitted on.
	genesis, base catalog.View
}

// ccRun is the command under test, the names its plan writes and the candidate its Prepare proposes. between, when
// set, runs after a successful Prepare and before Commit; after, when set, runs after a Success row commits and before
// its published catalog is checked.
type ccRun struct {
	cmd     model.FrozenCommand
	writes  []model.TableName
	cand    *ccCand
	between func(c *ccCase)
	after   func(c *ccCase)
}

// ccCand is a candidate catalog state under construction.
type ccCand struct {
	tables     map[model.TableName]model.ImTable
	grants     []model.NamespaceGrant
	generation model.GenerationID
	proof      model.ObjectRef
}

func (k *ccCand) state() catalog.CatalogState {
	return catalog.CatalogState{
		Tables: immutable.NewMap(k.tables), CreateGrants: immutable.NewSlice(k.grants), Generation: k.generation, GenerationProof: k.proof,
	}
}

// edit changes the candidate's table name, which must exist.
func (k *ccCand) edit(t *testing.T, name model.TableName, f func(*model.Table)) *ccCand {
	t.Helper()
	im, ok := k.tables[name]
	if !ok {
		t.Fatalf("ccCand.edit: no table %v", name)
	}
	m := im.Mutable()
	f(&m)
	k.tables[name] = m.Immutable()
	return k
}

func newCCCase(t *testing.T, setup ccSetup) *ccCase {
	t.Helper()
	e := newRCEnv(t, rcOptions{})
	c := &ccCase{t: t, e: e, p: e.open(), principal: newTestPrincipal(), other: newTestPrincipal()}
	c.genesis = e.bootstrap(c.p)
	c.base = c.genesis
	if setup == ccGenesis {
		return c
	}
	c.publish(c.create())
	if setup == ccGranted {
		k := c.cand()
		k.grants = append(k.grants, model.NamespaceGrant{Namespace: "ops", Principal: c.other})
		c.publish(ccRun{cmd: c.replace(&admin.GrantSet{Grants: &admin.GrantSet_NamespaceCreate{NamespaceCreate: &admin.NamespaceGrants{
			Namespace: "ops", Principals: []*pb.Principal{testPBPrincipal(c.other)},
		}}}), cand: k})
	}
	return c
}

// cand is the base's state.
func (c *ccCase) cand() *ccCand {
	s := c.base.Snapshot
	k := &ccCand{
		tables: map[model.TableName]model.ImTable{}, grants: s.GetCreateGrants().Copy(), generation: s.GetGeneration(), proof: s.GetGenerationProof(),
	}
	for name, t := range s.GetTables().All() {
		k.tables[name] = t
	}
	return k
}

// owner is the bootstrap member's ownership in the base's generation at epoch.
func (c *ccCase) owner(epoch uint64) model.Owner {
	m := c.e.genesis.Members.Members[0]
	return model.Owner{
		Node: model.NodeID(m.GetNodeId()), Incarnation: m.GetProcessIncarnation(), ReplicaID: m.GetReplicaId(), Endpoint: m.GetEndpoint(),
		Generation: c.base.Snapshot.GetGeneration(), Epoch: epoch,
	}
}

func (c *ccCase) grant(p model.Principal, perm pb.TablePermission) model.Grant {
	return model.Grant{Principal: p, Permission: perm}
}

// create is an Execute that creates sales.orders and sales.items, each with the ACL acl, and the candidate it publishes
// with them owned by the bootstrap member at epoch 1.
func (c *ccCase) create() ccRun {
	acl := []model.Grant{c.grant(c.principal, pb.TablePermission_TABLE_PERMISSION_READ_WRITE)}
	var ops []*pb.Operation
	k := c.cand()
	for _, b := range []testBinding{c.e.tables.OrdersV1, c.e.tables.Items} {
		name := model.NewTableName(b.Namespace, b.Table)
		ops = append(ops, ccCreate(name, acl...))
		t := model.Table{Name: name, ID: b.TableID, Metadata: b.Metadata, Owner: c.owner(1), ACL: acl}
		k.tables[name] = t.Immutable()
	}
	writes := []model.TableName{ccOrders, ccItems}
	return ccRun{cmd: c.execute(writes, ops...), writes: writes, cand: k}
}

func ccIdent(name model.TableName) *pb.TableIdentifier {
	return &pb.TableIdentifier{Namespace: name.Namespace(), Name: name.Name()}
}

func ccCreate(name model.TableName, acl ...model.Grant) *pb.Operation {
	create := &pb.CreateTable{Table: ccIdent(name), Schema: &pb.Schema{Fields: []*pb.Field{{
		Id: 1, Name: "id", Required: true, Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}},
	}}}}
	create.Acl = []*pb.Grant{}
	for _, g := range acl {
		create.Acl = append(create.Acl, &pb.Grant{Principal: testPBPrincipal(g.Principal), Permission: g.Permission})
	}
	return &pb.Operation{Operation: &pb.Operation_Create{Create: create}}
}

// explicit is r with each CreateTable's deprecated ACL moved to its explicit initial ACL.
func (c *ccCase) explicit(r ccRun) ccRun {
	c.t.Helper()
	cmd := r.cmd.Command()
	if cmd.Type() != model.CommandTypeRequest {
		c.t.Fatalf("ccCase.explicit: got a %v command, want a Request", cmd.Type())
	}
	ops := cmd.Request().Wire().GetOperations()
	for _, op := range ops {
		if create := op.GetCreate(); create != nil {
			create.Acl, create.InitialAcl = nil, &pb.InitialACL{Grants: create.GetAcl()}
		}
	}
	r.cmd = c.execute(r.writes, ops...)
	return r
}

func ccDelete(name model.TableName) *pb.Operation {
	return &pb.Operation{Operation: &pb.Operation_Delete{Delete: &pb.Delete{Table: ccIdent(name)}}}
}

func ccDrop(name model.TableName) *pb.Operation {
	return &pb.Operation{Operation: &pb.Operation_Drop{Drop: &pb.DropTable{Table: ccIdent(name)}}}
}

func (c *ccCase) deadline() time.Time { return c.e.fb.clock.Now().Add(9 * time.Minute) }

func (c *ccCase) key() string { return "cc-" + uuid.New().String() }

// execute freezes an Execute request of ops that declares writes.
func (c *ccCase) execute(writes []model.TableName, ops ...*pb.Operation) model.FrozenCommand {
	c.t.Helper()
	return c.executeSets(nil, writes, ops...)
}

// executeSets freezes the original operations with explicit, independently declared read and write sets.
func (c *ccCase) executeSets(reads, writes []model.TableName, ops ...*pb.Operation) model.FrozenCommand {
	c.t.Helper()
	req := &pb.ExecuteTransactionRequest{Version: 1, IdempotencyKey: c.key(), Deadline: timestamppb.New(c.deadline()), Operations: ops}
	for _, read := range reads {
		req.ReadSet = append(req.ReadSet, ccIdent(read))
	}
	for _, w := range writes {
		req.WriteSet = append(req.WriteSet, ccIdent(w))
	}
	r, err := model.FreezeRequest(c.t.Context(), c.principal, req)
	if err != nil {
		c.t.Fatalf("ccCase.execute: FreezeRequest: %v", err)
	}
	cmd, err := model.FreezeExecute(c.t.Context(), r)
	if err != nil {
		c.t.Fatalf("ccCase.execute: FreezeExecute: %v", err)
	}
	return cmd
}

// replace freezes a ReplaceGrants of set.
func (c *ccCase) replace(set *admin.GrantSet) model.FrozenCommand {
	c.t.Helper()
	cmd, err := model.FreezeReplaceGrants(c.t.Context(), c.principal, &admin.ReplaceGrantsRequest{
		Identity: &admin.ControlIdentity{IdempotencyKey: c.key(), Deadline: timestamppb.New(c.deadline())}, Grants: set,
	})
	if err != nil {
		c.t.Fatalf("ccCase.replace: %v", err)
	}
	return cmd
}

// internal freezes the internal command cmd.
func (c *ccCase) internal(cmd model.Command) model.FrozenCommand {
	c.t.Helper()
	f, err := model.FreezeInternal(c.t.Context(), model.InternalArgs{Principal: c.principal, Key: c.key(), Deadline: c.deadline(), Command: cmd})
	if err != nil {
		c.t.Fatalf("ccCase.internal: %v", err)
	}
	return f
}

func (c *ccCase) reassign(ids ...model.TableID) model.FrozenCommand {
	c.t.Helper()
	v, err := model.NewReassignOwners(c.t.Context(), ids)
	if err != nil {
		c.t.Fatalf("ccCase.reassign: %v", err)
	}
	var cmd model.Command
	cmd.SetReassignOwners(v)
	return c.internal(cmd)
}

func (c *ccCase) compact(id model.TableID) model.FrozenCommand {
	c.t.Helper()
	v, err := model.NewCompact(c.t.Context(), id)
	if err != nil {
		c.t.Fatalf("ccCase.compact: %v", err)
	}
	var cmd model.Command
	cmd.SetCompact(v)
	return c.internal(cmd)
}

func (c *ccCase) expire(id model.TableID) model.FrozenCommand {
	c.t.Helper()
	v, err := model.NewExpire(c.t.Context(), id, []int64{1})
	if err != nil {
		c.t.Fatalf("ccCase.expire: %v", err)
	}
	var cmd model.Command
	cmd.SetExpire(v)
	return c.internal(cmd)
}

func (c *ccCase) recover(auth genesisObject) model.FrozenCommand {
	c.t.Helper()
	v, err := model.NewRecoverGeneration(c.t.Context(), rcRef(c.t, auth))
	if err != nil {
		c.t.Fatalf("ccCase.recover: %v", err)
	}
	var cmd model.Command
	cmd.SetRecoverGeneration(v)
	return c.internal(cmd)
}

func (c *ccCase) id(name model.TableName) model.TableID {
	t, ok := c.base.Snapshot.GetTables().Get(name)
	if !ok {
		c.t.Fatalf("ccCase.id: base has no table %v", name)
	}
	return t.GetID()
}

// ccConstraints is the constraint-set digest of a table with no constraints.
func ccConstraints(t *testing.T, id model.TableID) model.Digest {
	return pcDigest(t, "constraint_set", &storage.ConstraintSetPreimage{FormatVersion: 1, TableUuid: id.String()})
}

// ccStates returns the table states of tables, none of which has constraints or indexes, and their table-state and
// constraint-graph digests.
func ccStates(t *testing.T, tables immutable.Map[model.TableName, model.ImTable]) (map[model.TableID]*storage.TableState, string, string) {
	t.Helper()
	states := map[model.TableID]*storage.TableState{}
	pre := &storage.TableStatePreimage{FormatVersion: 1}
	graph := &storage.ConstraintGraphPreimage{FormatVersion: 1}
	for _, tb := range tables.All() {
		id := tb.GetID()
		cs := ccConstraints(t, id)
		md := tb.GetMetadata()
		st := &storage.TableState{
			TableUuid: id.String(), Metadata: &storage.Ref{Location: md.Location, Sha256: hex.EncodeToString(md.Digest[:])},
			ConstraintsSha256:      hex.EncodeToString(cs[:]),
			IndexDescriptorsSha256: fixtureHash(t, "index_descriptors", &storage.IndexDescriptorsPreimage{FormatVersion: 1, TableUuid: id.String()}),
		}
		states[id] = st
		pre.Tables = append(pre.Tables, st)
		graph.Tables = append(graph.Tables, &storage.TableConstraintSet{TableUuid: id.String(), ConstraintSetSha256: hex.EncodeToString(cs[:])})
	}
	slices.SortFunc(pre.Tables, func(a, b *storage.TableState) int { return strings.Compare(a.GetTableUuid(), b.GetTableUuid()) })
	slices.SortFunc(graph.Tables, func(a, b *storage.TableConstraintSet) int { return strings.Compare(a.GetTableUuid(), b.GetTableUuid()) })
	return states, fixtureHash(t, "table_state", pre), fixtureHash(t, "constraint_graph", graph)
}

// plan is the plan of a command on the base that writes the names writes and publishes cand. Each written name is bound
// to its candidate UUID, else its base UUID.
func (c *ccCase) plan(writes []model.TableName, cand catalog.CatalogState) catalog.ExecutionPlan {
	c.t.Helper()
	bindings := map[model.TableName]model.TableID{}
	defs := map[model.TableID]model.Digest{}
	var ids []model.TableID
	for _, name := range writes {
		t, ok := cand.Tables.Get(name)
		if !ok {
			t, ok = c.base.Snapshot.GetTables().Get(name)
		}
		if !ok {
			c.t.Fatalf("ccCase.plan: neither base nor candidate has %v", name)
		}
		bindings[name] = t.GetID()
		defs[t.GetID()] = ccConstraints(c.t, t.GetID())
		ids = append(ids, t.GetID())
	}
	_, _, graph := ccStates(c.t, cand.Tables)
	d, err := hex.DecodeString(graph)
	if err != nil {
		c.t.Fatal(err)
	}
	return catalog.ExecutionPlan{
		Sets: model.EffectiveSets{Writes: immutable.NewSlice(ids), Definitions: immutable.NewMap(defs)}, Bindings: immutable.NewMap(bindings),
		ConstraintGraph: model.Digest(d),
	}
}

// admit identifies, reserves and pins r's command as a writer of its plan on the current catalog, then seeds its
// worker uploads: a VALID receipt of exactly the change from the pinned base's table states to the candidate's, CONTROL
// when no table state changes and DATA naming each changed table otherwise, and an empty inventory.
func (c *ccCase) admit(r ccRun) (*pcTx, catalog.PreparedArgs) {
	c.t.Helper()
	cand := r.cand.state()
	x := &pcTx{t: c.t, e: c.e, p: c.p, principal: c.principal, cmd: r.cmd, plan: c.plan(r.writes, cand)}
	c.e.access.policy.allow(c.principal, "read", "administer", r.cmd.Kind())
	now := c.e.fb.clock.Now()
	x.identify(now)
	ticket, err := c.p.s.Reserve(c.t.Context(), catalog.ReserveArgs{
		Identity: x.id, Command: x.cmd, Credential: c.e.access.credential(c.principal), Deadline: now.Add(4 * time.Minute),
	})
	if err != nil {
		c.t.Fatalf("ccCase.admit: Reserve: %v", err)
	}
	x.ticket = ticket
	x.pin(catalog.PinArgs{Kind: catalog.PinWriter, Deadline: now.Add(3 * time.Minute), Reservation: &x.ticket})

	before, bs, _ := ccStates(c.t, x.pinned.View.Snapshot.GetTables())
	after, as, _ := ccStates(c.t, cand.Tables)
	v := &storage.ValidationRecord{
		FormatVersion: 1, ValidatorVersion: 1, State: storage.ValidationState_VALIDATION_STATE_VALID,
		Mode: storage.ValidationMode_VALIDATION_MODE_CONTROL, TransactionId: string(x.id.Transaction), AttemptId: uint64(x.n()),
		RequestDigest: x.intent.GetRequestDigest(), Base: x.intent.GetBase(), BaseTableStateSha256: bs, FinalTableStateSha256: as,
		ConstraintGraphSha256: x.intent.GetConstraintGraphSha256(), EffectiveReads: x.intent.GetEffectiveReads(),
		EffectiveWrites: x.intent.GetEffectiveWrites(), ValidatedAt: timestamppb.New(now),
	}
	var ids []model.TableID
	for id := range before {
		ids = append(ids, id)
	}
	for id := range after {
		if before[id] == nil {
			ids = append(ids, id)
		}
	}
	slices.SortFunc(ids, model.TableID.Compare)
	for _, id := range ids {
		if !proto.Equal(before[id], after[id]) {
			v.ValidatedTables = append(v.ValidatedTables, &storage.ValidatedTable{TableUuid: id.String(), Before: before[id], After: after[id]})
		}
	}
	if len(v.ValidatedTables) != 0 {
		v.Mode = storage.ValidationMode_VALIDATION_MODE_DATA
	}
	x.validation = x.seed("validation.pb", v)
	x.inventory = x.seed("objects.pb", &storage.InventoryRecord{FormatVersion: 1, TransactionId: string(x.id.Transaction), AttemptId: uint64(x.n())})
	return x, catalog.PreparedArgs{
		Identity: x.id, Command: x.cmd, Pin: x.pinned, Reservation: x.ticket, Plan: x.plan, Candidate: cand,
		Inventory: x.inventory, Validation: x.validation, Result: pcResult(c.t),
	}
}

// publish admits, prepares and commits r, which must commit, releases its ticket and makes the published catalog the
// base.
func (c *ccCase) publish(r ccRun) {
	c.t.Helper()
	x, args := c.admit(r)
	pp, err := c.p.s.Prepare(c.t.Context(), args)
	if err != nil {
		c.t.Fatalf("ccCase.publish(%s): Prepare: %v", r.cmd.Kind(), err)
	}
	if got, err := x.commit(pp); err != nil || got.Type() != model.TransactionResultTypeCommitted {
		c.t.Fatalf("ccCase.publish(%s): Commit = (%v, %v), want Committed", r.cmd.Kind(), got.Type(), err)
	}
	if err := c.p.s.ReleaseReservation(c.t.Context(), x.ticket); err != nil {
		c.t.Fatalf("ccCase.publish(%s): ReleaseReservation: %v", r.cmd.Kind(), err)
	}
	v, err := c.p.s.Current(c.t.Context())
	if err != nil {
		c.t.Fatalf("ccCase.publish: Current: %v", err)
	}
	c.base = v
}

// snapshotRef is the stored reference of the published snapshot of view.
func (c *ccCase) snapshotRef(v catalog.View) *storage.SnapshotRef {
	c.t.Helper()
	rel := "catalog/snapshots/" + v.Snapshot.GetID().String() + ".pb"
	o, ok := c.e.fb.object(rel)
	if !ok {
		c.t.Fatalf("ccCase.snapshotRef: no %s", rel)
	}
	return &storage.SnapshotRef{
		SnapshotId: v.Snapshot.GetID().String(), Location: genesisLocation(c.e.genesis.Scope, rel), Sha256: sha(o.Data),
		Sequence: v.Snapshot.GetSequence(),
	}
}

// ccRecovery is a recovery administrator's signed authorization and the generation record it authorizes.
type ccRecovery struct {
	generation   model.GenerationID
	auth, record genesisObject
	// owners are the record's assignments by table.
	owners map[model.TableID]model.Owner
}

// recovery seeds a recovery of the base's generation into a fresh generation whose one member, node-a under a new
// incarnation, owns every base table at its base epoch plus one. Its predecessor activation is the genesis snapshot,
// which activated the base's generation, and its window is [now+notBefore, now+expires). body may change the
// authorization before it is signed and record the generation record before it is encoded.
func (c *ccCase) recovery(notBefore, expires time.Duration, body func(*storage.AuthorizationBody), record func(*storage.GenerationRecord)) ccRecovery {
	c.t.Helper()
	g := c.e.genesis
	now := c.e.fb.clock.Now().UTC().Truncate(time.Second)
	m := proto.Clone(g.Members.Members[0]).(*storage.Member)
	m.ProcessIncarnation = uuid.New().String()
	members := &storage.MemberSetPreimage{FormatVersion: 1, Members: []*storage.Member{m}}
	digest := fixtureHash(c.t, "member_set", members)
	generation := model.GenerationID(uuid.New())
	gen := generation.String()
	base := c.base.Snapshot.GetGeneration()
	activation := c.snapshotRef(c.genesis)
	b := &storage.AuthorizationBody{
		FormatVersion: 1, AuthorizationId: uuid.New().String(),
		Origin: &storage.AuthorizationBody_Recovery{Recovery: &storage.AuthorizationPredecessor{
			Generation: base.String(), ActivationSnapshot: proto.Clone(activation).(*storage.SnapshotRef),
		}},
		Catalog: proto.Clone(g.Scope).(*storage.Scope), TargetGeneration: gen, MemberSetSha256: digest, IssuedBy: testPBPrincipal(g.Issuer),
		IssuedAt: timestamppb.New(now.Add(notBefore)), NotBefore: timestamppb.New(now.Add(notBefore)), ExpiresAt: timestamppb.New(now.Add(expires)),
		Reason: "catalog command contract test recovery",
	}
	if body != nil {
		body(b)
	}
	auth := g.encode(c.t, "control/recovery/"+b.GetAuthorizationId()+".pb",
		&storage.AuthorizationRecord{FormatVersion: 1, Body: b, Signature: proto.String(g.Signer.sign(c.t, b))}, false)
	rec := &storage.GenerationRecord{
		FormatVersion: 1, Generation: gen,
		Origin: &storage.GenerationRecord_Recovery{Recovery: &storage.GenerationPredecessor{
			Generation: base.String(), ActivationSnapshot: proto.Clone(activation).(*storage.SnapshotRef),
			GenerationRecord: ccStoredRef(c.base.Snapshot.GetGenerationProof()),
		}},
		Authorization: auth.ref(), MemberSetSha256: digest, Members: []*storage.Member{proto.Clone(m).(*storage.Member)}, CreatedAt: timestamppb.New(now),
	}
	var tables []model.ImTable
	for _, t := range c.base.Snapshot.GetTables().All() {
		tables = append(tables, t)
	}
	slices.SortFunc(tables, func(x, y model.ImTable) int {
		return cmp.Or(strings.Compare(x.GetName().Namespace(), y.GetName().Namespace()), strings.Compare(x.GetName().Name(), y.GetName().Name()))
	})
	for _, t := range tables {
		rec.Assignments = append(rec.Assignments, &storage.TableAssignment{
			Table: &storage.TableID{Table: ccIdent(t.GetName()), TableUuid: t.GetID().String()},
			Owner: &pb.Owner{
				NodeId: m.GetNodeId(), ProcessIncarnation: m.GetProcessIncarnation(), ReplicaId: m.GetReplicaId(), Endpoint: m.GetEndpoint(),
				Generation: gen, Epoch: t.GetOwner().Epoch + 1,
			},
		})
	}
	if record != nil {
		record(rec)
	}
	r := ccRecovery{
		generation: generation, auth: auth,
		record: g.encode(c.t, "control/generations/"+gen+"/<sha256>.pb", rec, false), owners: map[model.TableID]model.Owner{},
	}
	for _, a := range rec.GetAssignments() {
		o := a.GetOwner()
		r.owners[modelID(c.t, model.ParseTableID, a.GetTable().GetTableUuid())] = model.Owner{
			Node: model.NodeID(o.GetNodeId()), Incarnation: o.GetProcessIncarnation(), ReplicaID: o.GetReplicaId(), Endpoint: o.GetEndpoint(),
			Generation: modelID(c.t, model.ParseGenerationID, o.GetGeneration()), Epoch: o.GetEpoch(),
		}
	}
	c.e.fb.seed(r.auth.Rel, r.auth.Raw)
	c.e.fb.seed(r.record.Rel, r.record.Raw)
	return r
}

func ccStoredRef(r model.ObjectRef) *storage.Ref {
	return &storage.Ref{Location: r.Location, Sha256: hex.EncodeToString(r.Digest[:])}
}

// recovered is the base under r's generation, each table owned as r assigns it.
func (c *ccCase) recovered(r ccRecovery) *ccCand {
	k := c.cand()
	k.generation, k.proof = r.generation, rcRef(c.t, r.record)
	for name, t := range k.tables {
		if o, ok := r.owners[t.GetID()]; ok {
			k.tables[name] = t.SetOwner(o)
		}
	}
	return k
}

// rewritten points table name at the closure's second orders metadata, as a data write does.
func (c *ccCase) rewritten(k *ccCand, name model.TableName) *ccCand {
	return k.edit(c.t, name, func(t *model.Table) { t.Metadata = c.e.tables.OrdersV2.Metadata })
}

// published reports what an error row's wrongly successful Prepare publishes: Commit's result and whether the pointer
// moved.
func (c *ccCase) published(x *pcTx, pp model.PreparedProposal, before []byte) string {
	got, err := x.commit(pp)
	after, _ := c.e.fb.object("catalog/current.pb")
	return fmt.Sprintf("; Commit then returned (%v, %v) and moved the current pointer: %v", got.Type(), err, string(after.Data) != string(before))
}

// matches opens a fresh process, whose Current must authenticate the published chain, and reports how its catalog
// differs from cand.
func (c *ccCase) matches(cand catalog.CatalogState) string {
	v, err := c.e.open().s.Current(c.t.Context())
	if err != nil {
		return fmt.Sprintf("fresh Current: %v", err)
	}
	s := v.Snapshot
	switch {
	case s.GetGeneration() != cand.Generation || s.GetGenerationProof().Location != cand.GenerationProof.Location ||
		s.GetGenerationProof().Digest != cand.GenerationProof.Digest:
		return fmt.Sprintf("published generation %s, want %s", s.GetGeneration(), cand.Generation)
	case !slices.Equal(ccSorted(s.GetCreateGrants().Copy()), ccSorted(cand.CreateGrants.Copy())):
		return fmt.Sprintf("published create grants %v, want %v", s.GetCreateGrants().Copy(), cand.CreateGrants.Copy())
	case s.GetTables().Len() != cand.Tables.Len():
		return fmt.Sprintf("published %d tables, want %d", s.GetTables().Len(), cand.Tables.Len())
	}
	for name, want := range cand.Tables.All() {
		got, ok := s.GetTables().Get(name)
		if !ok {
			return fmt.Sprintf("published no table %v", name)
		}
		if got.GetID() != want.GetID() || got.GetMetadata().Location != want.GetMetadata().Location || got.GetMetadata().Digest != want.GetMetadata().Digest ||
			got.GetOwner() != want.GetOwner() || !slices.Equal(ccSorted(got.GetACL().Copy()), ccSorted(want.GetACL().Copy())) ||
			!slices.Equal(ccSorted(got.GetRestoreGrants().Copy()), ccSorted(want.GetRestoreGrants().Copy())) ||
			!slices.Equal(ccSorted(got.GetReferenceGrants().Copy()), ccSorted(want.GetReferenceGrants().Copy())) {
			return fmt.Sprintf("published table %v differs from the candidate's", name)
		}
	}
	return ""
}

func ccSorted[T any](s []T) []T {
	slices.SortFunc(s, func(a, b T) int { return strings.Compare(fmt.Sprint(a), fmt.Sprint(b)) })
	return s
}

func TestCommandContracts(t *testing.T) {
	t.Parallel()
	read := pb.TablePermission_TABLE_PERMISSION_READ
	write := pb.TablePermission_TABLE_PERMISSION_WRITE
	tests := []struct {
		name  string
		setup ccSetup
		run   func(c *ccCase) ccRun
		// atCommit is whether the error is Commit's after a successful Prepare, which must leave the attempt prepared.
		atCommit bool
		wantErr  bool
		wantType errors.Type
		perm     rcPermanence
	}{
		{
			name: "Success: an Execute create publishes its new tables with the CreateTable ACLs", setup: ccGenesis,
			run: func(c *ccCase) ccRun { return c.create() },
		},
		{
			name: "Success: an Execute create publishes its new tables with their explicit initial ACLs", setup: ccGenesis,
			run: func(c *ccCase) ccRun { return c.explicit(c.create()) },
		},
		{
			name: "Success: an Execute delete rewrites the data of the table it writes",
			run: func(c *ccCase) ccRun {
				return ccRun{cmd: c.execute([]model.TableName{ccOrders}, ccDelete(ccOrders)), writes: []model.TableName{ccOrders}, cand: c.rewritten(c.cand(), ccOrders)}
			},
		},
		{
			name: "Success: an Execute drop removes the table its DropTable names",
			run: func(c *ccCase) ccRun {
				k := c.cand()
				delete(k.tables, ccItems)
				return ccRun{cmd: c.execute([]model.TableName{ccItems}, ccDrop(ccItems)), writes: []model.TableName{ccItems}, cand: k}
			},
		},
		{
			name: "Success: ReplaceGrants replaces exactly the requested ACL of a table its plan does not write",
			run: func(c *ccCase) ccRun {
				acl := []model.Grant{c.grant(c.other, write)}
				k := c.cand().edit(c.t, ccOrders, func(t *model.Table) { t.ACL = acl })
				return ccRun{cmd: c.replace(&admin.GrantSet{Grants: &admin.GrantSet_TableAcl{TableAcl: &admin.TableACL{
					Table: ccIdent(ccOrders), Grants: []*pb.Grant{{Principal: testPBPrincipal(c.other), Permission: write}},
				}}}), cand: k}
			},
		},
		{
			name: "Success: ReplaceGrants replaces exactly the requested restore grants of a table its plan writes",
			run: func(c *ccCase) ccRun {
				k := c.cand().edit(c.t, ccItems, func(t *model.Table) { t.RestoreGrants = []model.Principal{c.other} })
				return ccRun{cmd: c.replace(&admin.GrantSet{Grants: &admin.GrantSet_TableRestore{TableRestore: &admin.TableGrants{
					Table: ccIdent(ccItems), Principals: []*pb.Principal{testPBPrincipal(c.other)},
				}}}), writes: []model.TableName{ccItems}, cand: k}
			},
		},
		{
			name: "Success: ReplaceGrants replaces exactly the requested reference grants",
			run: func(c *ccCase) ccRun {
				k := c.cand().edit(c.t, ccOrders, func(t *model.Table) { t.ReferenceGrants = []model.Principal{c.other, c.principal} })
				return ccRun{cmd: c.replace(&admin.GrantSet{Grants: &admin.GrantSet_TableReferences{TableReferences: &admin.TableGrants{
					Table: ccIdent(ccOrders), Principals: []*pb.Principal{testPBPrincipal(c.principal), testPBPrincipal(c.other)},
				}}}), cand: k}
			},
		},
		{
			name: "Success: ReplaceGrants replaces one namespace's create grants and keeps another's", setup: ccGranted,
			run: func(c *ccCase) ccRun {
				k := c.cand()
				k.grants = append(k.grants, model.NamespaceGrant{Namespace: "sales", Principal: c.principal})
				return ccRun{cmd: c.replace(&admin.GrantSet{Grants: &admin.GrantSet_NamespaceCreate{NamespaceCreate: &admin.NamespaceGrants{
					Namespace: "sales", Principals: []*pb.Principal{testPBPrincipal(c.principal)},
				}}}), cand: k}
			},
		},
		{
			name: "Success: ReassignOwners moves a listed table to a non-bootstrap owner at a higher epoch",
			run: func(c *ccCase) ccRun {
				k := c.cand().edit(c.t, ccOrders, func(t *model.Table) {
					t.Owner = model.Owner{
						Node: "node-z", Incarnation: uuid.New().String(), ReplicaID: 7, Endpoint: "dns:///node-z.iceflow:443",
						Generation: t.Owner.Generation, Epoch: t.Owner.Epoch + 1,
					}
				})
				return ccRun{cmd: c.reassign(c.id(ccOrders)), cand: k}
			},
		},
		{
			name: "Success: ReassignOwners moves every listed table, which its plan writes",
			run: func(c *ccCase) ccRun {
				k := c.cand().edit(c.t, ccOrders, func(t *model.Table) { t.Owner.Epoch += 2 }).edit(c.t, ccItems, func(t *model.Table) { t.Owner.Epoch++ })
				return ccRun{cmd: c.reassign(c.id(ccItems), c.id(ccOrders)), writes: []model.TableName{ccOrders, ccItems}, cand: k}
			},
		},
		{
			name: "Success: Compact rewrites its target's data",
			run: func(c *ccCase) ccRun {
				return ccRun{cmd: c.compact(c.id(ccOrders)), writes: []model.TableName{ccOrders}, cand: c.rewritten(c.cand(), ccOrders)}
			},
		},
		{
			name: "Success: Expire rewrites its target's metadata",
			run: func(c *ccCase) ccRun {
				return ccRun{cmd: c.expire(c.id(ccOrders)), writes: []model.TableName{ccOrders}, cand: c.rewritten(c.cand(), ccOrders)}
			},
		},
		{
			name: "Success: DrainMember publishes its base unchanged",
			run: func(c *ccCase) ccRun {
				return ccRun{cmd: rcDrain(c.t, c.principal, "node-a", c.deadline()), cand: c.cand()}
			},
		},
		{
			name: "Success: RecoverGeneration publishes its authorized successor generation, which stays current after its authorization expires",
			run: func(c *ccCase) ccRun {
				r := c.recovery(-5*time.Minute, time.Hour, nil, nil)
				return ccRun{cmd: c.recover(r.auth), cand: c.recovered(r), after: func(c *ccCase) { c.e.fb.clock.Advance(2 * time.Hour) }}
			},
		},
		{
			name: "Success: RecoverGeneration recovers the empty genesis catalog", setup: ccGenesis,
			run: func(c *ccCase) ccRun {
				r := c.recovery(-5*time.Minute, time.Hour, nil, nil)
				return ccRun{cmd: c.recover(r.auth), cand: c.recovered(r)}
			},
		},

		// An ordinary data write may change only its written tables' data and constraint state.
		{
			name: "Error: an Execute delete also adds a namespace create grant",
			run: func(c *ccCase) ccRun {
				k := c.rewritten(c.cand(), ccOrders)
				k.grants = append(k.grants, model.NamespaceGrant{Namespace: "sales", Principal: c.other})
				return ccRun{cmd: c.execute([]model.TableName{ccOrders}, ccDelete(ccOrders)), writes: []model.TableName{ccOrders}, cand: k}
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: an Execute delete also drops a namespace create grant", setup: ccGranted,
			run: func(c *ccCase) ccRun {
				k := c.rewritten(c.cand(), ccOrders)
				k.grants = nil
				return ccRun{cmd: c.execute([]model.TableName{ccOrders}, ccDelete(ccOrders)), writes: []model.TableName{ccOrders}, cand: k}
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: an Execute delete also changes its written table's ACL",
			run: func(c *ccCase) ccRun {
				k := c.rewritten(c.cand(), ccOrders).edit(c.t, ccOrders, func(t *model.Table) { t.ACL = append(t.ACL, c.grant(c.other, read)) })
				return ccRun{cmd: c.execute([]model.TableName{ccOrders}, ccDelete(ccOrders)), writes: []model.TableName{ccOrders}, cand: k}
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: an Execute delete also adds a restore grant to its written table",
			run: func(c *ccCase) ccRun {
				k := c.rewritten(c.cand(), ccOrders).edit(c.t, ccOrders, func(t *model.Table) { t.RestoreGrants = []model.Principal{c.other} })
				return ccRun{cmd: c.execute([]model.TableName{ccOrders}, ccDelete(ccOrders)), writes: []model.TableName{ccOrders}, cand: k}
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: an Execute delete also adds a reference grant to its written table",
			run: func(c *ccCase) ccRun {
				k := c.rewritten(c.cand(), ccOrders).edit(c.t, ccOrders, func(t *model.Table) { t.ReferenceGrants = []model.Principal{c.other} })
				return ccRun{cmd: c.execute([]model.TableName{ccOrders}, ccDelete(ccOrders)), writes: []model.TableName{ccOrders}, cand: k}
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: an Execute delete also reassigns its written table's owner",
			run: func(c *ccCase) ccRun {
				k := c.rewritten(c.cand(), ccOrders).edit(c.t, ccOrders, func(t *model.Table) {
					t.Owner = model.Owner{
						Node: "node-z", Incarnation: uuid.New().String(), ReplicaID: 7, Endpoint: "dns:///node-z.iceflow:443",
						Generation: t.Owner.Generation, Epoch: t.Owner.Epoch + 1,
					}
				})
				return ccRun{cmd: c.execute([]model.TableName{ccOrders}, ccDelete(ccOrders)), writes: []model.TableName{ccOrders}, cand: k}
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: an Execute delete drops its written table without a DropTable",
			run: func(c *ccCase) ccRun {
				k := c.cand()
				delete(k.tables, ccOrders)
				return ccRun{cmd: c.execute([]model.TableName{ccOrders}, ccDelete(ccOrders)), writes: []model.TableName{ccOrders}, cand: k}
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: an Execute delete also rewrites a table it does not write",
			run: func(c *ccCase) ccRun {
				k := c.rewritten(c.cand(), ccOrders).edit(c.t, ccItems, func(t *model.Table) { t.Metadata = c.e.tables.OrdersV1.Metadata })
				return ccRun{cmd: c.execute([]model.TableName{ccOrders}, ccDelete(ccOrders)), writes: []model.TableName{ccOrders}, cand: k}
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: an Execute create publishes an ACL its CreateTable did not supply", setup: ccGenesis,
			run: func(c *ccCase) ccRun {
				r := c.create()
				r.cand.edit(c.t, ccOrders, func(t *model.Table) { t.ACL = append(t.ACL, c.grant(c.other, write)) })
				return r
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: an Execute create publishes empty ACLs in place of its explicit initial ACLs", setup: ccGenesis,
			run: func(c *ccCase) ccRun {
				r := c.explicit(c.create())
				for _, name := range r.writes {
					r.cand.edit(c.t, name, func(t *model.Table) { t.ACL = nil })
				}
				return r
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: an Execute create publishes restore grants on its new table", setup: ccGenesis,
			run: func(c *ccCase) ccRun {
				r := c.create()
				r.cand.edit(c.t, ccItems, func(t *model.Table) { t.RestoreGrants = []model.Principal{c.other} })
				return r
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: an Execute create assigns its new table an owner outside the current generation", setup: ccGenesis,
			run: func(c *ccCase) ccRun {
				r := c.create()
				r.cand.edit(c.t, ccItems, func(t *model.Table) { t.Owner.Generation = model.GenerationID(uuid.New()) })
				return r
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: an Execute publishes a written table its operations do not create", setup: ccGenesis,
			run: func(c *ccCase) ccRun {
				r := c.create()
				acl := []model.Grant{c.grant(c.principal, pb.TablePermission_TABLE_PERMISSION_READ_WRITE)}
				r.cmd = c.execute(r.writes, ccCreate(ccOrders, acl...))
				return r
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: an Execute changes the cluster generation",
			run: func(c *ccCase) ccRun {
				k := c.cand()
				k.generation = model.GenerationID(uuid.New())
				return ccRun{cmd: c.execute([]model.TableName{ccOrders}, ccDelete(ccOrders)), writes: []model.TableName{ccOrders}, cand: k}
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: an Execute publishes an authorized recovery generation",
			run: func(c *ccCase) ccRun {
				r := c.recovery(-5*time.Minute, time.Hour, nil, nil)
				return ccRun{cmd: c.execute([]model.TableName{ccOrders}, ccDelete(ccOrders)), writes: []model.TableName{ccOrders}, cand: c.recovered(r)}
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},

		// An administrative or internal command may make exactly its requested change.
		{
			name: "Error: ReplaceGrants publishes another ACL than the requested one",
			run: func(c *ccCase) ccRun {
				k := c.cand().edit(c.t, ccOrders, func(t *model.Table) { t.ACL = []model.Grant{c.grant(c.other, read)} })
				return ccRun{cmd: c.replace(&admin.GrantSet{Grants: &admin.GrantSet_TableAcl{TableAcl: &admin.TableACL{
					Table: ccIdent(ccOrders), Grants: []*pb.Grant{{Principal: testPBPrincipal(c.other), Permission: write}},
				}}}), writes: []model.TableName{ccOrders}, cand: k}
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: ReplaceGrants of a table ACL also changes another table's ACL",
			run: func(c *ccCase) ccRun {
				acl := []model.Grant{c.grant(c.other, write)}
				k := c.cand().edit(c.t, ccOrders, func(t *model.Table) { t.ACL = acl }).edit(c.t, ccItems, func(t *model.Table) { t.ACL = acl })
				return ccRun{cmd: c.replace(&admin.GrantSet{Grants: &admin.GrantSet_TableAcl{TableAcl: &admin.TableACL{
					Table: ccIdent(ccOrders), Grants: []*pb.Grant{{Principal: testPBPrincipal(c.other), Permission: write}},
				}}}), writes: []model.TableName{ccOrders, ccItems}, cand: k}
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: ReplaceGrants of a table ACL also adds a namespace create grant",
			run: func(c *ccCase) ccRun {
				k := c.cand().edit(c.t, ccOrders, func(t *model.Table) { t.ACL = []model.Grant{c.grant(c.other, write)} })
				k.grants = append(k.grants, model.NamespaceGrant{Namespace: "sales", Principal: c.other})
				return ccRun{cmd: c.replace(&admin.GrantSet{Grants: &admin.GrantSet_TableAcl{TableAcl: &admin.TableACL{
					Table: ccIdent(ccOrders), Grants: []*pb.Grant{{Principal: testPBPrincipal(c.other), Permission: write}},
				}}}), writes: []model.TableName{ccOrders}, cand: k}
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: ReplaceGrants of restore grants also changes the table's owner",
			run: func(c *ccCase) ccRun {
				k := c.cand().edit(c.t, ccItems, func(t *model.Table) {
					t.RestoreGrants = []model.Principal{c.other}
					t.Owner.Epoch++
				})
				return ccRun{cmd: c.replace(&admin.GrantSet{Grants: &admin.GrantSet_TableRestore{TableRestore: &admin.TableGrants{
					Table: ccIdent(ccItems), Principals: []*pb.Principal{testPBPrincipal(c.other)},
				}}}), writes: []model.TableName{ccItems}, cand: k}
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: ReplaceGrants of one namespace's create grants also drops another's", setup: ccGranted,
			run: func(c *ccCase) ccRun {
				k := c.cand()
				k.grants = []model.NamespaceGrant{{Namespace: "sales", Principal: c.principal}}
				return ccRun{cmd: c.replace(&admin.GrantSet{Grants: &admin.GrantSet_NamespaceCreate{NamespaceCreate: &admin.NamespaceGrants{
					Namespace: "sales", Principals: []*pb.Principal{testPBPrincipal(c.principal)},
				}}}), cand: k}
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: ReassignOwners does not increase the listed table's epoch",
			run: func(c *ccCase) ccRun {
				k := c.cand().edit(c.t, ccOrders, func(t *model.Table) { t.Owner.Incarnation = uuid.New().String() })
				return ccRun{cmd: c.reassign(c.id(ccOrders)), writes: []model.TableName{ccOrders}, cand: k}
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: ReassignOwners of one table also moves another",
			run: func(c *ccCase) ccRun {
				k := c.cand().edit(c.t, ccOrders, func(t *model.Table) { t.Owner.Epoch++ }).edit(c.t, ccItems, func(t *model.Table) { t.Owner.Epoch++ })
				return ccRun{cmd: c.reassign(c.id(ccOrders)), writes: []model.TableName{ccOrders, ccItems}, cand: k}
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: ReassignOwners also changes the listed table's ACL",
			run: func(c *ccCase) ccRun {
				k := c.cand().edit(c.t, ccOrders, func(t *model.Table) {
					t.Owner.Epoch++
					t.ACL = append(t.ACL, c.grant(c.other, read))
				})
				return ccRun{cmd: c.reassign(c.id(ccOrders)), writes: []model.TableName{ccOrders}, cand: k}
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: DrainMember changes a table's ACL",
			run: func(c *ccCase) ccRun {
				k := c.cand().edit(c.t, ccOrders, func(t *model.Table) { t.ACL = nil })
				return ccRun{cmd: rcDrain(c.t, c.principal, "node-a", c.deadline()), writes: []model.TableName{ccOrders}, cand: k}
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: Compact of one table also changes another written table's ACL",
			run: func(c *ccCase) ccRun {
				k := c.rewritten(c.cand(), ccOrders).edit(c.t, ccItems, func(t *model.Table) { t.ACL = nil })
				return ccRun{cmd: c.compact(c.id(ccOrders)), writes: []model.TableName{ccOrders, ccItems}, cand: k}
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: Compact also changes its target's ACL",
			run: func(c *ccCase) ccRun {
				k := c.rewritten(c.cand(), ccOrders).edit(c.t, ccOrders, func(t *model.Table) { t.ACL = nil })
				return ccRun{cmd: c.compact(c.id(ccOrders)), writes: []model.TableName{ccOrders}, cand: k}
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: Compact of one table rewrites another written table's data",
			run: func(c *ccCase) ccRun {
				return ccRun{cmd: c.compact(c.id(ccItems)), writes: []model.TableName{ccOrders, ccItems}, cand: c.rewritten(c.cand(), ccOrders)}
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: Compact rewrites a target its plan does not write",
			run: func(c *ccCase) ccRun {
				return ccRun{cmd: c.compact(c.id(ccOrders)), writes: []model.TableName{ccItems}, cand: c.rewritten(c.cand(), ccOrders)}
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: Expire also changes its target's owner",
			run: func(c *ccCase) ccRun {
				k := c.rewritten(c.cand(), ccOrders).edit(c.t, ccOrders, func(t *model.Table) { t.Owner.Epoch++ })
				return ccRun{cmd: c.expire(c.id(ccOrders)), writes: []model.TableName{ccOrders}, cand: k}
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},

		// A recovery publishes exactly the generation its command's signed authorization authorizes.
		{
			name: "Error: RecoverGeneration publishes a generation another authorization authorizes",
			run: func(c *ccCase) ccRun {
				r := c.recovery(-5*time.Minute, time.Hour, nil, nil)
				other := c.recovery(-5*time.Minute, time.Hour, nil, nil)
				return ccRun{cmd: c.recover(other.auth), cand: c.recovered(r)}
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: RecoverGeneration keeps the base generation",
			run: func(c *ccCase) ccRun {
				r := c.recovery(-5*time.Minute, time.Hour, nil, nil)
				return ccRun{cmd: c.recover(r.auth), cand: c.cand()}
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: RecoverGeneration names a predecessor activation that is not its base generation's",
			run: func(c *ccCase) ccRun {
				at := c.snapshotRef(c.base)
				r := c.recovery(-5*time.Minute, time.Hour,
					func(b *storage.AuthorizationBody) {
						b.GetRecovery().ActivationSnapshot = proto.Clone(at).(*storage.SnapshotRef)
					},
					func(g *storage.GenerationRecord) {
						g.GetRecovery().ActivationSnapshot = proto.Clone(at).(*storage.SnapshotRef)
					})
				return ccRun{cmd: c.recover(r.auth), cand: c.recovered(r)}
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: RecoverGeneration does not increase an assigned epoch",
			run: func(c *ccCase) ccRun {
				r := c.recovery(-5*time.Minute, time.Hour, nil, func(g *storage.GenerationRecord) { g.GetAssignments()[0].GetOwner().Epoch-- })
				return ccRun{cmd: c.recover(r.auth), cand: c.recovered(r)}
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: RecoverGeneration's record omits a table's assignment",
			run: func(c *ccCase) ccRun {
				r := c.recovery(-5*time.Minute, time.Hour, nil, func(g *storage.GenerationRecord) { g.Assignments = g.GetAssignments()[1:] })
				return ccRun{cmd: c.recover(r.auth), cand: c.recovered(r)}
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: RecoverGeneration also changes a table's ACL",
			run: func(c *ccCase) ccRun {
				r := c.recovery(-5*time.Minute, time.Hour, nil, nil)
				k := c.recovered(r).edit(c.t, ccOrders, func(t *model.Table) { t.ACL = append(t.ACL, c.grant(c.other, read)) })
				return ccRun{cmd: c.recover(r.auth), writes: []model.TableName{ccOrders}, cand: k}
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: RecoverGeneration also rewrites a table's data",
			run: func(c *ccCase) ccRun {
				r := c.recovery(-5*time.Minute, time.Hour, nil, nil)
				return ccRun{cmd: c.recover(r.auth), writes: []model.TableName{ccOrders}, cand: c.rewritten(c.recovered(r), ccOrders)}
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: RecoverGeneration also adds a namespace create grant",
			run: func(c *ccCase) ccRun {
				r := c.recovery(-5*time.Minute, time.Hour, nil, nil)
				k := c.recovered(r)
				k.grants = append(k.grants, model.NamespaceGrant{Namespace: "sales", Principal: c.other})
				return ccRun{cmd: c.recover(r.auth), cand: k}
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: RecoverGeneration owns a table other than as its record assigns it",
			run: func(c *ccCase) ccRun {
				r := c.recovery(-5*time.Minute, time.Hour, nil, nil)
				k := c.recovered(r).edit(c.t, ccOrders, func(t *model.Table) { t.Owner.Epoch++ })
				return ccRun{cmd: c.recover(r.auth), cand: k}
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: RecoverGeneration after its authorization expired",
			run: func(c *ccCase) ccRun {
				r := c.recovery(-10*time.Minute, -time.Minute, nil, nil)
				return ccRun{cmd: c.recover(r.auth), cand: c.recovered(r)}
			},
			wantErr: true, wantType: errors.TypePreconditionFailed, perm: rcPermanent,
		},
		{
			name: "Error: RecoverGeneration before its authorization is in force",
			run: func(c *ccCase) ccRun {
				r := c.recovery(time.Minute, time.Hour, nil, nil)
				return ccRun{cmd: c.recover(r.auth), cand: c.recovered(r)}
			},
			wantErr: true, wantType: errors.TypePreconditionFailed, perm: rcPermanent,
		},
		{
			name: "Error: RecoverGeneration commits only while its authorization is in force",
			run: func(c *ccCase) ccRun {
				r := c.recovery(-5*time.Minute, 20*time.Second, nil, nil)
				return ccRun{cmd: c.recover(r.auth), cand: c.recovered(r), between: func(c *ccCase) { c.e.fb.clock.Advance(30 * time.Second) }}
			},
			atCommit: true, wantErr: true, wantType: errors.TypePreconditionFailed, perm: rcPermanent,
		},
	}

	for _, test := range tests {
		c := newCCCase(t, test.setup)
		r := test.run(c)
		x, args := c.admit(r)
		before, _ := c.e.fb.object("catalog/current.pb")
		pp, err := c.p.s.Prepare(t.Context(), args)
		if test.atCommit {
			if err != nil {
				t.Errorf("TestCommandContracts(%s): Prepare: %v", test.name, err)
				continue
			}
			if r.between != nil {
				r.between(c)
			}
			_, err = x.commit(pp)
		}
		t.Logf("TestCommandContracts(%s): err = %v", test.name, err)
		if msg := rcCheckErr(err, test.wantErr, test.wantType, test.perm); msg != "" {
			if err == nil && !test.atCommit {
				msg += c.published(x, pp, before.Data)
			}
			t.Errorf("TestCommandContracts(%s): %s", test.name, msg)
			continue
		}
		if err != nil {
			if after, _ := c.e.fb.object("catalog/current.pb"); string(after.Data) != string(before.Data) {
				t.Errorf("TestCommandContracts(%s): a rejected publication moved the current pointer", test.name)
			}
			switch phase := x.attempt().GetPhase(); {
			case test.atCommit && phase != storage.AttemptPhase_ATTEMPT_PHASE_PREPARED:
				t.Errorf("TestCommandContracts(%s): a refused Commit left the attempt %v, want PREPARED", test.name, phase)
			case !test.atCommit && phase == storage.AttemptPhase_ATTEMPT_PHASE_PREPARED:
				t.Errorf("TestCommandContracts(%s): a refused Prepare left the attempt PREPARED", test.name)
			}
			continue
		}
		if got, err := x.commit(pp); err != nil || got.Type() != model.TransactionResultTypeCommitted {
			t.Errorf("TestCommandContracts(%s): Commit = (%v, %v), want Committed", test.name, got.Type(), err)
			continue
		}
		if r.after != nil {
			r.after(c)
		}
		if msg := c.matches(args.Candidate); msg != "" {
			t.Errorf("TestCommandContracts(%s): %s", test.name, msg)
		}
	}
}

// TestRecoveryWindowAtPointer holds a RecoverGeneration's Commit on its capability's pointer lease acquisition, after
// the window check before the committing status and that status's save, while the clock advances. The authorization's
// window ends 5s after the second the attempt is admitted in, and the section's server time interval is 1.5s wide. A
// recovery publishes only while its window certainly holds by the section's server time when the pointer is replaced.
// So a window that has certainly ended, or whose end the interval spans, publishes nothing:
//   - no pointer write is sent and the pointer keeps its base;
//   - the capability's lease is acquired only that once, also by a repeated Commit;
//   - once the lease has lapsed, resolution concludes Uncommitted.
//
// The control advances less and commits.
func TestRecoveryWindowAtPointer(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// advance is how far the clock moves while the pointer lease acquisition is held.
		advance time.Duration
		wantErr bool
	}{
		{
			name:    "Success: a recovery whose authorization certainly holds when its pointer is written commits",
			advance: 3 * time.Second,
		},
		{
			name:    "Error: a recovery whose authorization may have expired when its pointer would be written publishes nothing",
			advance: 4 * time.Second, wantErr: true,
		},
		{
			name:    "Error: a recovery whose authorization certainly expired when its pointer would be written publishes nothing",
			advance: 8 * time.Second, wantErr: true,
		},
	}
	for _, test := range tests {
		c := newCCCase(t, ccTables)
		admitted := c.e.fb.clock.Now()
		r := c.recovery(-5*time.Minute, 5*time.Second, nil, nil)
		x, args := c.admit(ccRun{cmd: c.recover(r.auth), cand: c.recovered(r)})
		pp, err := c.p.s.Prepare(t.Context(), args)
		if err != nil {
			t.Fatalf("TestRecoveryWindowAtPointer(%s): Prepare: %v", test.name, err)
		}
		// The section's server time is the second Commit starts in, which must be the window's.
		if now := c.e.fb.clock.Now(); !now.Truncate(time.Second).Equal(admitted.Truncate(time.Second)) {
			t.Fatalf("TestRecoveryWindowAtPointer(%s): the clock moved from %v to %v before Commit", test.name, admitted, now)
		}
		lease := rcpLease(x)
		base, ok := c.e.fb.object(currentRel)
		if !ok {
			t.Fatalf("TestRecoveryWindowAtPointer(%s): no current pointer", test.name)
		}
		held := c.e.fb.arm(fakeFault{
			Match: func(q fakeRequest) bool { return q.Client == c.p.client && q.Op == fakeAcquire && q.Lease == lease }, Hold: true,
		})
		start, mark := c.e.fb.clock.Now(), len(c.e.fb.events())

		var got model.TransactionResult
		returned := make(chan struct{})
		g := context.Pool(t.Context()).Group()
		g.Go(t.Context(), func(context.Context) error {
			defer close(returned)
			got, err = x.commit(pp)
			return nil
		})
		held.InFlight()
		if phase := x.attempt().GetPhase(); phase != storage.AttemptPhase_ATTEMPT_PHASE_COMMITTING {
			t.Errorf("TestRecoveryWindowAtPointer(%s): the attempt is %v while its pointer lease acquisition is held, want COMMITTING", test.name, phase)
		}
		c.e.fb.clock.Advance(test.advance)
		held.Apply()
		held.Respond(fakeAnswered)
		<-returned
		if werr := g.Wait(t.Context()); werr != nil {
			t.Fatalf("TestRecoveryWindowAtPointer(%s): %v", test.name, werr)
		}
		t.Logf("TestRecoveryWindowAtPointer(%s): Commit started at %v, window ends %v, pointer lease acquired at %v: Commit = (%v, %v)",
			test.name, start, admitted.UTC().Truncate(time.Second).Add(5*time.Second), start.Add(test.advance), got.Type(), err)

		uses := func() int {
			n := 0
			for _, ev := range rcpSent(c.e, mark, fakeAcquire, currentRel) {
				if ev.Request.Lease == lease {
					n++
				}
			}
			return n
		}
		puts := rcpSent(c.e, mark, fakePut, currentRel)
		if !test.wantErr {
			if err != nil || got.Type() != model.TransactionResultTypeCommitted || len(puts) != 1 || uses() != 1 {
				t.Errorf("TestRecoveryWindowAtPointer(%s): Commit = (%v, %v) with %d pointer writes and %d lease uses, want one commit", test.name, got.Type(), err, len(puts), uses())
				continue
			}
			if msg := c.matches(args.Candidate); msg != "" {
				t.Errorf("TestRecoveryWindowAtPointer(%s): %s", test.name, msg)
			}
			continue
		}
		if current, _ := c.e.fb.object(currentRel); len(puts) != 0 || string(current.Data) != string(base.Data) {
			t.Errorf("TestRecoveryWindowAtPointer(%s): sent %d pointer writes (Commit = %v, %v), want none", test.name, len(puts), got.Type(), err)
			continue
		}
		if err == nil || got.Type() == model.TransactionResultTypeCommitted {
			t.Errorf("TestRecoveryWindowAtPointer(%s): Commit = (%v, %v), want a failure for the authorization's window", test.name, got.Type(), err)
		}
		if again, err := x.commit(pp); err == nil || again.Type() == model.TransactionResultTypeCommitted {
			t.Errorf("TestRecoveryWindowAtPointer(%s): a repeated Commit = (%v, %v), want no commit of the used capability", test.name, again.Type(), err)
		}
		c.e.fb.clock.Advance(2 * time.Minute)
		if resolved, err := c.p.s.ResolveTransaction(t.Context(), x.id.Transaction); err != nil || resolved.Type() != model.TransactionResultTypeUncommitted {
			t.Errorf("TestRecoveryWindowAtPointer(%s): ResolveTransaction after the lease lapsed = (%v, %v), want Uncommitted", test.name, resolved.Type(), err)
		}
		if n := len(rcpSent(c.e, mark, fakePut, currentRel)); n != 0 || uses() != 1 {
			t.Errorf("TestRecoveryWindowAtPointer(%s): %d pointer writes and %d acquisitions of the capability's lease in all, want none and one", test.name, n, uses())
		}
		for _, b := range rcBodies(c.e) {
			t.Errorf("TestRecoveryWindowAtPointer(%s): %s", test.name, b)
		}
	}
}
