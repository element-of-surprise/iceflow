package catalog_test

// Constraint binding rows over the ccCase fixture of command_contracts_test.go. The catalog binds a candidate's
// constraints to its admitted plan's definition digests and constraint graph. It does not recompile the command's
// ordered DDL: what that DDL defines, and the constraint IDs it allocates, is the trusted planner's prediction. So
// every row's plan but the last Error row's is the honest one, whose definition digests and graph are the catalog
// state the planner predicts from the command. Success rows publish exactly that prediction. The other nine Error rows
// propose a candidate whose constraints differ from it. The last Error row's plan is deliberately inconsistent, not
// honest: its constraint graph is its candidate's, but its definition digest is of the table's constraints before the
// drop. It checks that the definition digests bind a candidate independently of the graph.
//
// Every attempt is admitted through the catalog's own Identify, Reserve and Pin and published through its own Prepare
// and Commit. Only an attempt's worker uploads are seeded, exactly as its worker stores them beneath the attempt's
// control directory:
//   - A VALID validation receipt. It binds the attempt's intent and the exact table states, constraint-set digests and
//     constraint graph of its base and candidate, which ckStates derives independently of the runtime.
//   - An empty inventory.
//
// Allocated constraint IDs are fresh UUIDs.

import (
	"encoding/hex"
	"fmt"
	"maps"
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
	"github.com/element-of-surprise/iceflow/service/authorize"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
)

// ckSetup is what a row's catalog holds before the command under test.
type ckSetup uint8

const (
	// ckKeyed is ccTables, then one Execute that deletes from sales.orders, which moves it to the closure's second
	// orders metadata, and adds sales.orders' primary key and sales.items' deferrable unique key.
	ckKeyed ckSetup = iota
	// ckGenesis is the bootstrapped empty catalog.
	ckGenesis
)

// ckCase is a ccCase with the constraints of its keyed base.
type ckCase struct {
	*ccCase
	// historical is the snapshot before the keyed base, whose sales.orders has the closure's first orders metadata and
	// no constraints.
	historical model.SnapshotID
	// pk is sales.orders' non-deferrable primary key and key sales.items' deferrable unique key, as the keyed base
	// stores them.
	pk, key *pb.Constraint
}

func newCKCase(t *testing.T, setup ckSetup) *ckCase {
	t.Helper()
	c := &ckCase{ccCase: newCCCase(t, ccGenesis)}
	if setup == ckGenesis {
		return c
	}
	c.publish(c.ccCase.create())
	c.historical = c.base.Snapshot.GetID()
	c.pk, c.key = ckPK(uuid.New().String(), "orders_pk", 1), ckUnique(uuid.New().String(), "items_key", true, 1)
	k := c.rewritten(c.cand(), ccOrders)
	c.constrain(k, ccOrders, c.pk)
	c.constrain(k, ccItems, c.key)
	writes := []model.TableName{ccOrders, ccItems}
	c.publishCK(ckRun{ccRun: ccRun{
		cmd: c.execute(writes, ccDelete(ccOrders), ckAdd(ccOrders, ckRequested(c.pk)), ckAdd(ccItems, ckRequested(c.key))), writes: writes, cand: k,
	}})
	return c
}

// ckRun is the command under test with its plan's restore roots and the catalog state the planner predicts from the
// command. predicted, when nil, is the candidate. definitions, when set, replaces predicted as the source of only the
// plan's definition digests.
type ckRun struct {
	ccRun
	roots                  []model.SnapshotID
	predicted, definitions *ccCand
}

// ckClone returns a copy of k that edits of either do not change in the other.
func ckClone(k *ccCand) *ccCand {
	return &ccCand{tables: maps.Clone(k.tables), grants: slices.Clone(k.grants), generation: k.generation, proof: k.proof}
}

// create is an Execute that creates sales.orders and sales.items with the requested constraints orders and items, and
// the candidate that stores exactly them under allocated IDs.
func (c *ckCase) create(orders, items []*pb.Constraint) ccRun {
	r := c.ccCase.create()
	acl := []model.Grant{c.grant(c.principal, pb.TablePermission_TABLE_PERMISSION_READ_WRITE)}
	var ops []*pb.Operation
	for _, x := range []struct {
		name model.TableName
		cs   []*pb.Constraint
	}{{ccOrders, orders}, {ccItems, items}} {
		op := ccCreate(x.name, acl...)
		var stored []*pb.Constraint
		for _, req := range x.cs {
			op.GetCreate().Constraints = append(op.GetCreate().Constraints, ckRequested(req))
			s := proto.Clone(req).(*pb.Constraint)
			s.Id = uuid.New().String()
			stored = append(stored, s)
		}
		ops = append(ops, op)
		c.constrain(r.cand, x.name, stored...)
	}
	r.cmd = c.execute(r.writes, ops...)
	return r
}

// constrain sets the constraints of k's table name to cs, sorted by ID as a snapshot stores them.
func (c *ckCase) constrain(k *ccCand, name model.TableName, cs ...*pb.Constraint) *ccCand {
	c.t.Helper()
	sorted := slices.Clone(cs)
	slices.SortFunc(sorted, func(x, y *pb.Constraint) int { return strings.Compare(x.GetId(), y.GetId()) })
	var frozen []model.Constraint
	for _, x := range sorted {
		f, err := model.FreezeConstraint(c.t.Context(), x)
		if err != nil {
			c.t.Fatalf("ckCase.constrain: %v", err)
		}
		frozen = append(frozen, f)
	}
	return k.edit(c.t, name, func(t *model.Table) { t.Constraints = frozen })
}

// constraints returns the constraints of k's table name.
func (c *ckCase) constraints(k *ccCand, name model.TableName) []*pb.Constraint {
	var cs []*pb.Constraint
	t := k.tables[name]
	for _, x := range t.GetConstraints().All() {
		cs = append(cs, x.Wire())
	}
	return cs
}

// redata points sales.orders at the closure's first orders metadata, which the keyed base does not use, as a data write
// does.
func (c *ckCase) redata(k *ccCand) *ccCand {
	return k.edit(c.t, ccOrders, func(t *model.Table) { t.Metadata = c.e.tables.OrdersV1.Metadata })
}

func ckPK(id, name string, fields ...int32) *pb.Constraint {
	return &pb.Constraint{Id: id, Name: name, Definition: &pb.Constraint_PrimaryKey{PrimaryKey: &pb.KeyConstraint{FieldIds: fields}}}
}

func ckUnique(id, name string, deferrable bool, fields ...int32) *pb.Constraint {
	return &pb.Constraint{Id: id, Name: name, Deferrable: deferrable, Definition: &pb.Constraint_Unique{Unique: &pb.KeyConstraint{FieldIds: fields}}}
}

func ckNotNull(id, name string, field int32) *pb.Constraint {
	return &pb.Constraint{Id: id, Name: name, Definition: &pb.Constraint_NotNull{NotNull: &pb.NotNullConstraint{FieldId: field}}}
}

// ckFK is a foreign key of child field 1 to the key constraint key of table parent.
func ckFK(id, name string, parent model.TableID, key string, onDelete pb.ReferenceAction) *pb.Constraint {
	return &pb.Constraint{Id: id, Name: name, Definition: &pb.Constraint_ForeignKey{ForeignKey: &pb.ForeignKeyConstraint{
		ChildFieldIds: []int32{1}, ParentTableUuid: parent.String(), ParentConstraintId: key,
		OnDelete: onDelete, OnUpdate: pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION,
	}}}
}

// ckRequested is c as a request defines it, without an ID.
func ckRequested(c *pb.Constraint) *pb.Constraint {
	r := proto.Clone(c).(*pb.Constraint)
	r.Id = ""
	return r
}

func ckAdd(name model.TableName, c *pb.Constraint) *pb.Operation {
	return &pb.Operation{Operation: &pb.Operation_AddConstraint{AddConstraint: &pb.AddConstraint{Table: ccIdent(name), Constraint: c}}}
}

func ckDropConstraint(table model.TableID, id string) *pb.Operation {
	return &pb.Operation{Operation: &pb.Operation_DropConstraint{DropConstraint: &pb.DropConstraint{
		Constraint: &pb.ConstraintReference{TableUuid: table.String(), ConstraintId: id},
	}}}
}

func ckMode(mode pb.ConstraintMode, table model.TableID, id string) *pb.Operation {
	return &pb.Operation{Operation: &pb.Operation_ConstraintMode{ConstraintMode: &pb.SetConstraintMode{
		Constraints: []*pb.ConstraintReference{{TableUuid: table.String(), ConstraintId: id}}, Mode: mode,
	}}}
}

// ckUpdate sets field 1 of every row of name to zero.
func ckUpdate(name model.TableName) *pb.Operation {
	return &pb.Operation{Operation: &pb.Operation_Update{Update: &pb.Update{
		Table: ccIdent(name), Assignments: []*pb.Assignment{{FieldId: 1, Value: codecZero()}},
	}}}
}

func ckRestore(name model.TableName, snapshot model.SnapshotID, table model.TableID) *pb.Operation {
	return &pb.Operation{Operation: &pb.Operation_Restore{Restore: &pb.Restore{
		Table: ccIdent(name), SourceSnapshotId: snapshot.String(), SourceTableUuid: table.String(),
	}}}
}

// ckState is the table states of a catalog, with each table's constraint-set digest, and the catalog's table-state
// and constraint-graph digests.
type ckState struct {
	tables       map[model.TableID]*storage.TableState
	sets         map[model.TableID]model.Digest
	state, graph string
}

// ckStates derives the table states from their constraint definitions and stored index descriptors.
func ckStates(t *testing.T, tables immutable.Map[model.TableName, model.ImTable]) ckState {
	t.Helper()
	s := ckState{tables: map[model.TableID]*storage.TableState{}, sets: map[model.TableID]model.Digest{}}
	pre := &storage.TableStatePreimage{FormatVersion: 1}
	graph := &storage.ConstraintGraphPreimage{FormatVersion: 1}
	for _, tb := range tables.All() {
		id := tb.GetID().String()
		idx := &storage.IndexDescriptorsPreimage{FormatVersion: 1, TableUuid: id}
		for _, ref := range tb.GetIndexes().All() {
			idx.Indexes = append(idx.Indexes, &storage.IndexDescriptor{ConstraintId: ref.ConstraintID, ManifestLocation: ref.Manifest.Location,
				ManifestSha256: hex.EncodeToString(ref.Manifest.Digest[:])})
		}
		set := &storage.ConstraintSetPreimage{FormatVersion: 1, TableUuid: id}
		for _, c := range tb.GetConstraints().All() {
			w := c.Wire()
			def := &storage.ConstraintDefinitionPreimage{
				FormatVersion: 1, TableUuid: id, ConstraintId: w.GetId(), Deferrable: w.GetDeferrable(), InitiallyDeferred: w.GetInitiallyDeferred(),
			}
			switch d := w.GetDefinition().(type) {
			case *pb.Constraint_NotNull:
				def.Definition = &storage.ConstraintDefinitionPreimage_NotNull{NotNull: d.NotNull}
			case *pb.Constraint_Check:
				def.Definition = &storage.ConstraintDefinitionPreimage_Check{Check: d.Check}
			case *pb.Constraint_Unique:
				def.Definition = &storage.ConstraintDefinitionPreimage_Unique{Unique: d.Unique}
			case *pb.Constraint_PrimaryKey:
				def.Definition = &storage.ConstraintDefinitionPreimage_PrimaryKey{PrimaryKey: d.PrimaryKey}
			case *pb.Constraint_ForeignKey:
				def.Definition = &storage.ConstraintDefinitionPreimage_ForeignKey{ForeignKey: d.ForeignKey}
			}
			set.Constraints = append(set.Constraints, &storage.ConstraintDigest{ConstraintId: w.GetId(), DefinitionSha256: fixtureHash(t, "constraint_definition", def)})
		}
		cs := pcDigest(t, "constraint_set", set)
		md := tb.GetMetadata()
		st := &storage.TableState{
			TableUuid: id, Metadata: ccStoredRef(md), ConstraintsSha256: fmt.Sprintf("%x", cs[:]),
			IndexDescriptorsSha256: fixtureHash(t, "index_descriptors", idx),
		}
		s.tables[tb.GetID()], s.sets[tb.GetID()] = st, cs
		pre.Tables = append(pre.Tables, st)
		graph.Tables = append(graph.Tables, &storage.TableConstraintSet{TableUuid: id, ConstraintSetSha256: st.GetConstraintsSha256()})
	}
	slices.SortFunc(pre.Tables, func(a, b *storage.TableState) int { return strings.Compare(a.GetTableUuid(), b.GetTableUuid()) })
	slices.SortFunc(graph.Tables, func(a, b *storage.TableConstraintSet) int { return strings.Compare(a.GetTableUuid(), b.GetTableUuid()) })
	s.state, s.graph = fixtureHash(t, "table_state", pre), fixtureHash(t, "constraint_graph", graph)
	return s
}

// ckDigest decodes the hex digest text.
func ckDigest(t *testing.T, text string) model.Digest {
	t.Helper()
	var d model.Digest
	if b, err := hex.DecodeString(text); err != nil || copy(d[:], b) != len(d) {
		t.Fatalf("ckDigest(%q): %v", text, err)
	}
	return d
}

// plan is ccCase.plan for r: its definition digests are the predicted constraint sets of its written tables, or a
// dropped table's base set, its constraint graph is the predicted catalog's, and its restore roots are r's.
func (c *ckCase) plan(r ckRun) catalog.ExecutionPlan {
	c.t.Helper()
	predicted, definitions := r.cand, r.cand
	if r.predicted != nil {
		predicted, definitions = r.predicted, r.predicted
	}
	if r.definitions != nil {
		definitions = r.definitions
	}
	graph, after, before := ckStates(c.t, predicted.state().Tables), ckStates(c.t, definitions.state().Tables), ckStates(c.t, c.base.Snapshot.GetTables())
	bindings := map[model.TableName]model.TableID{}
	defs := map[model.TableID]model.Digest{}
	var ids []model.TableID
	for _, name := range r.writes {
		t, ok := definitions.tables[name]
		if !ok {
			t, ok = c.base.Snapshot.GetTables().Get(name)
		}
		if !ok {
			c.t.Fatalf("ckCase.plan: neither base nor prediction has %v", name)
		}
		d, ok := after.sets[t.GetID()]
		if !ok {
			d = before.sets[t.GetID()]
		}
		bindings[name], defs[t.GetID()] = t.GetID(), d
		ids = append(ids, t.GetID())
	}
	return catalog.ExecutionPlan{
		Sets: model.EffectiveSets{Writes: immutable.NewSlice(ids), Definitions: immutable.NewMap(defs)}, Bindings: immutable.NewMap(bindings),
		ConstraintGraph: ckDigest(c.t, graph.graph), RestoreRoots: immutable.NewSlice(r.roots),
	}
}

// admit is ccCase.admit with ckStates and r's plan.
func (c *ckCase) admit(r ckRun) (*pcTx, catalog.PreparedArgs) {
	c.t.Helper()
	x, args, err := c.tryAdmit(r)
	if err != nil {
		c.t.Fatalf("ckCase.admit: Pin: %v", err)
	}
	return x, args
}

// tryAdmit is admit that returns Pin's error.
func (c *ckCase) tryAdmit(r ckRun) (*pcTx, catalog.PreparedArgs, error) {
	c.t.Helper()
	cand := r.cand.state()
	x := &pcTx{t: c.t, e: c.e, p: c.p, principal: c.principal, cmd: r.cmd, plan: c.plan(r)}
	c.e.access.policy.allow(c.principal, "read", "administer", r.cmd.Kind())
	now := c.e.fb.clock.Now()
	x.identify(now)
	ticket, err := c.p.s.Reserve(c.t.Context(), catalog.ReserveArgs{
		Identity: x.id, Command: x.cmd, Credential: c.e.access.credential(c.principal), Deadline: now.Add(4 * time.Minute),
	})
	if err != nil {
		c.t.Fatalf("ckCase.admit: Reserve: %v", err)
	}
	x.ticket = ticket
	if err := x.tryPin(catalog.PinArgs{Kind: catalog.PinWriter, Deadline: now.Add(3 * time.Minute), Reservation: &x.ticket}); err != nil {
		return x, catalog.PreparedArgs{}, err
	}

	before, after := ckStates(c.t, x.pinned.View.Snapshot.GetTables()), ckStates(c.t, cand.Tables)
	v := &storage.ValidationRecord{
		FormatVersion: 1, ValidatorVersion: 1, State: storage.ValidationState_VALIDATION_STATE_VALID,
		Mode: storage.ValidationMode_VALIDATION_MODE_CONTROL, TransactionId: string(x.id.Transaction), AttemptId: uint64(x.n()),
		RequestDigest: x.intent.GetRequestDigest(), Base: x.intent.GetBase(), BaseTableStateSha256: before.state, FinalTableStateSha256: after.state,
		ConstraintGraphSha256: x.intent.GetConstraintGraphSha256(), EffectiveReads: x.intent.GetEffectiveReads(),
		EffectiveWrites: x.intent.GetEffectiveWrites(), ValidatedAt: timestamppb.New(now),
	}
	var ids []model.TableID
	for id := range before.tables {
		ids = append(ids, id)
	}
	for id := range after.tables {
		if before.tables[id] == nil {
			ids = append(ids, id)
		}
	}
	slices.SortFunc(ids, model.TableID.Compare)
	for _, id := range ids {
		if !proto.Equal(before.tables[id], after.tables[id]) {
			v.ValidatedTables = append(v.ValidatedTables, &storage.ValidatedTable{
				TableUuid: id.String(), Before: before.tables[id], After: after.tables[id],
			})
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
	}, nil
}

// publishCK is ccCase.publish through admit.
func (c *ckCase) publishCK(r ckRun) {
	c.t.Helper()
	x, args := c.admit(r)
	pp, err := c.p.s.Prepare(c.t.Context(), args)
	if err != nil {
		c.t.Fatalf("ckCase.publishCK(%s): Prepare: %v", r.cmd.Kind(), err)
	}
	if got, err := x.commit(pp); err != nil || got.Type() != model.TransactionResultTypeCommitted {
		c.t.Fatalf("ckCase.publishCK(%s): Commit = (%v, %v), want Committed", r.cmd.Kind(), got.Type(), err)
	}
	if err := c.p.s.ReleaseReservation(c.t.Context(), x.ticket); err != nil {
		c.t.Fatalf("ckCase.publishCK(%s): ReleaseReservation: %v", r.cmd.Kind(), err)
	}
	v, err := c.p.s.Current(c.t.Context())
	if err != nil {
		c.t.Fatalf("ckCase.publishCK: Current: %v", err)
	}
	c.base = v
}

// matchesCK is ccCase.matches that also requires each published table's constraints to be exactly the candidate's.
func (c *ckCase) matchesCK(cand catalog.CatalogState) string {
	if msg := c.matches(cand); msg != "" {
		return msg
	}
	v, err := c.e.open().s.Current(c.t.Context())
	if err != nil {
		return fmt.Sprintf("fresh Current: %v", err)
	}
	for name, want := range cand.Tables.All() {
		got, _ := v.Snapshot.GetTables().Get(name)
		if !slices.EqualFunc(got.GetConstraints().Copy(), want.GetConstraints().Copy(), func(x, y model.Constraint) bool { return proto.Equal(x.Wire(), y.Wire()) }) {
			return fmt.Sprintf("published table %v has constraints %v, want %v", name, got.GetConstraints().Copy(), want.GetConstraints().Copy())
		}
	}
	return ""
}

func TestConstraintBinding(t *testing.T) {
	t.Parallel()
	deferred := pb.ConstraintMode_CONSTRAINT_MODE_DEFERRED
	noAction, cascade := pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION, pb.ReferenceAction_REFERENCE_ACTION_CASCADE
	orders, items := []model.TableName{ccOrders}, []model.TableName{ccItems}
	tests := []struct {
		name    string
		setup   ckSetup
		run     func(c *ckCase) ckRun
		wantErr bool
	}{
		{
			name: "Success: an Execute create publishes exactly its requested constraints under allocated IDs", setup: ckGenesis,
			run: func(c *ckCase) ckRun {
				return ckRun{ccRun: c.create(
					[]*pb.Constraint{ckPK("", "orders_pk", 1), ckNotNull("", "orders_id", 1)},
					[]*pb.Constraint{ckUnique("", "items_key", true, 1)},
				)}
			},
		},
		{
			name: "Success: an Execute delete rewrites its table's data and keeps its constraints",
			run: func(c *ckCase) ckRun {
				return ckRun{ccRun: ccRun{cmd: c.execute(orders, ccDelete(ccOrders)), writes: orders, cand: c.redata(c.cand())}}
			},
		},
		{
			name: "Success: an AddConstraint adds exactly its requested foreign key under an allocated ID",
			run: func(c *ckCase) ckRun {
				fk := ckFK("", "items_orders", c.id(ccOrders), c.pk.GetId(), noAction)
				stored := proto.Clone(fk).(*pb.Constraint)
				stored.Id = uuid.New().String()
				k := c.constrain(c.cand(), ccItems, c.key, stored)
				return ckRun{ccRun: ccRun{cmd: c.execute(items, ckAdd(ccItems, fk)), writes: items, cand: k}}
			},
		},
		{
			name: "Success: a DropConstraint drops exactly the constraint it names",
			run: func(c *ckCase) ckRun {
				cmd := c.execute(orders, ckDropConstraint(c.id(ccOrders), c.pk.GetId()))
				return ckRun{ccRun: ccRun{cmd: cmd, writes: orders, cand: c.constrain(c.cand(), ccOrders)}}
			},
		},
		{
			name: "Success: a Restore restores historical data under the current constraint definitions",
			run: func(c *ckCase) ckRun {
				cmd := c.execute(orders, ckRestore(ccOrders, c.historical, c.id(ccOrders)))
				return ckRun{ccRun: ccRun{cmd: cmd, writes: orders, cand: c.redata(c.cand())}, roots: []model.SnapshotID{c.historical}}
			},
		},
		{
			name: "Success: a SetConstraintMode publishes its written table's definitions unchanged",
			run: func(c *ckCase) ckRun {
				return ckRun{ccRun: ccRun{cmd: c.execute(items, ckMode(deferred, c.id(ccItems), c.key.GetId())), writes: items, cand: c.cand()}}
			},
		},

		// Each of the next nine plans is the honest one, the catalog state the planner predicts from the command. The
		// last row's plan is deliberately inconsistent: its graph is its candidate's but its definition digest is not.
		{
			name: "Error: an Execute delete drops a base constraint its plan keeps",
			run: func(c *ckCase) ckRun {
				p := c.redata(c.cand())
				k := c.constrain(ckClone(p), ccOrders)
				return ckRun{ccRun: ccRun{cmd: c.execute(orders, ccDelete(ccOrders)), writes: orders, cand: k}, predicted: p}
			},
			wantErr: true,
		},
		{
			name: "Error: an Execute update makes deferrable a base primary key its plan keeps immediate",
			run: func(c *ckCase) ckRun {
				p := c.redata(c.cand())
				pk := proto.Clone(c.pk).(*pb.Constraint)
				pk.Deferrable = true
				k := c.constrain(ckClone(p), ccOrders, pk)
				return ckRun{ccRun: ccRun{cmd: c.execute(orders, ckUpdate(ccOrders)), writes: orders, cand: k}, predicted: p}
			},
			wantErr: true,
		},
		{
			name: "Error: an Execute delete adds a foreign key its plan does not define",
			run: func(c *ckCase) ckRun {
				p := c.cand()
				fk := ckFK(uuid.New().String(), "items_orders", c.id(ccOrders), c.pk.GetId(), noAction)
				k := c.constrain(ckClone(p), ccItems, c.key, fk)
				return ckRun{ccRun: ccRun{cmd: c.execute(items, ccDelete(ccItems)), writes: items, cand: k}, predicted: p}
			},
			wantErr: true,
		},
		{
			name: "Error: a Restore drops a current constraint its plan keeps",
			run: func(c *ckCase) ckRun {
				p := c.redata(c.cand())
				k := c.constrain(ckClone(p), ccOrders)
				cmd := c.execute(orders, ckRestore(ccOrders, c.historical, c.id(ccOrders)))
				return ckRun{ccRun: ccRun{cmd: cmd, writes: orders, cand: k}, roots: []model.SnapshotID{c.historical}, predicted: p}
			},
			wantErr: true,
		},
		{
			name: "Error: a SetConstraintMode stores its request-local mode in a definition its plan keeps",
			run: func(c *ckCase) ckRun {
				p := c.cand()
				key := proto.Clone(c.key).(*pb.Constraint)
				key.InitiallyDeferred = true
				k := c.constrain(ckClone(p), ccItems, key)
				cmd := c.execute(items, ckMode(deferred, c.id(ccItems), c.key.GetId()))
				return ckRun{ccRun: ccRun{cmd: cmd, writes: items, cand: k}, predicted: p}
			},
			wantErr: true,
		},
		{
			name: "Error: an AddConstraint stores a cascading foreign key where its plan defines no action",
			run: func(c *ckCase) ckRun {
				id := uuid.New().String()
				p := c.constrain(c.cand(), ccItems, c.key, ckFK(id, "items_orders", c.id(ccOrders), c.pk.GetId(), noAction))
				k := c.constrain(ckClone(p), ccItems, c.key, ckFK(id, "items_orders", c.id(ccOrders), c.pk.GetId(), cascade))
				cmd := c.execute(items, ckAdd(ccItems, ckFK("", "items_orders", c.id(ccOrders), c.pk.GetId(), noAction)))
				return ckRun{ccRun: ccRun{cmd: cmd, writes: items, cand: k}, predicted: p}
			},
			wantErr: true,
		},
		{
			name: "Error: an AddConstraint stores its foreign key under an ID its plan did not allocate",
			run: func(c *ckCase) ckRun {
				fk := ckFK("", "items_orders", c.id(ccOrders), c.pk.GetId(), noAction)
				planned, stored := proto.Clone(fk).(*pb.Constraint), proto.Clone(fk).(*pb.Constraint)
				planned.Id, stored.Id = uuid.New().String(), uuid.New().String()
				p := c.constrain(c.cand(), ccItems, c.key, planned)
				k := c.constrain(ckClone(p), ccItems, c.key, stored)
				return ckRun{ccRun: ccRun{cmd: c.execute(items, ckAdd(ccItems, fk)), writes: items, cand: k}, predicted: p}
			},
			wantErr: true,
		},
		{
			name: "Error: an Execute create omits a constraint its plan defines", setup: ckGenesis,
			run: func(c *ckCase) ckRun {
				r := c.create([]*pb.Constraint{ckPK("", "orders_pk", 1)}, nil)
				p := ckClone(r.cand)
				c.constrain(r.cand, ccOrders)
				return ckRun{ccRun: r, predicted: p}
			},
			wantErr: true,
		},
		{
			name: "Error: an Execute create adds a foreign key its plan does not define", setup: ckGenesis,
			run: func(c *ckCase) ckRun {
				r := c.create([]*pb.Constraint{ckPK("", "orders_pk", 1)}, nil)
				p := ckClone(r.cand)
				pk := c.constraints(r.cand, ccOrders)[0]
				c.constrain(r.cand, ccItems, ckFK(uuid.New().String(), "items_orders", c.e.tables.OrdersV1.TableID, pk.GetId(), noAction))
				return ckRun{ccRun: r, predicted: p}
			},
			wantErr: true,
		},
		{
			name: "Error: a DropConstraint candidate has its plan's graph but not its plan's definition digest",
			run: func(c *ckCase) ckRun {
				cmd := c.execute(orders, ckDropConstraint(c.id(ccOrders), c.pk.GetId()))
				return ckRun{ccRun: ccRun{cmd: cmd, writes: orders, cand: c.constrain(c.cand(), ccOrders)}, definitions: c.cand()}
			},
			wantErr: true,
		},
	}
	for _, test := range tests {
		c := newCKCase(t, test.setup)
		r := test.run(c)
		x, args := c.admit(r)
		before, _ := c.e.fb.object("catalog/current.pb")
		pp, err := c.p.s.Prepare(t.Context(), args)
		t.Logf("TestConstraintBinding(%s): err = %v", test.name, err)
		if msg := rcCheckErr(err, test.wantErr, errors.TypeInvalidArgument, rcPermanent); msg != "" {
			if err == nil {
				msg += c.published(x, pp, before.Data)
			}
			t.Errorf("TestConstraintBinding(%s): %s", test.name, msg)
			continue
		}
		if err != nil {
			if after, _ := c.e.fb.object("catalog/current.pb"); string(after.Data) != string(before.Data) {
				t.Errorf("TestConstraintBinding(%s): a rejected publication moved the current pointer", test.name)
			}
			if phase := x.attempt().GetPhase(); phase == storage.AttemptPhase_ATTEMPT_PHASE_PREPARED {
				t.Errorf("TestConstraintBinding(%s): a refused Prepare left the attempt PREPARED", test.name)
			}
			continue
		}
		if got, err := x.commit(pp); err != nil || got.Type() != model.TransactionResultTypeCommitted {
			t.Errorf("TestConstraintBinding(%s): Commit = (%v, %v), want Committed", test.name, got.Type(), err)
			continue
		}
		if msg := c.matchesCK(args.Candidate); msg != "" {
			t.Errorf("TestConstraintBinding(%s): %s", test.name, msg)
		}
	}
}

// ckAccess is the real authorize.Access of administrators that authenticates a's minted tokens.
func ckAccess(t *testing.T, a *rcAccess, administrators ...model.Principal) *authorize.Access {
	t.Helper()
	access, err := authorize.NewAccess(t.Context(), authorize.AccessArgs{
		Authenticator: rcTokens{a}, Administrators: immutable.NewSlice(administrators),
	})
	if err != nil {
		t.Fatalf("ckAccess: %v", err)
	}
	return access
}

// TestRestoreAuthorization admits and publishes Restores of sales.orders through the catalog's own Pin, Prepare and
// Commit while the real authorize.Access decides every access check against the current catalog. ckKeyed grants the
// writer READ_WRITE on sales.orders, and setup then grants it RESTORE there unless a row withholds it. The deployment
// administrator is another principal unless a row makes it the writer. checks is how many execute checks the row
// makes.
func TestRestoreAuthorization(t *testing.T) {
	t.Parallel()
	orders := []model.TableName{ccOrders}
	restore := func(c *ckCase, snapshot model.SnapshotID, roots ...model.SnapshotID) ckRun {
		cmd := c.execute(orders, ckRestore(ccOrders, snapshot, c.id(ccOrders)))
		return ckRun{ccRun: ccRun{cmd: cmd, writes: orders, cand: c.redata(c.cand())}, roots: roots}
	}
	historical := func(c *ckCase) ckRun { return restore(c, c.historical, c.historical) }
	tests := []struct {
		name string
		// unrestorable withholds the writer's RESTORE grant, and administrator makes the writer the deployment
		// administrator. permissive keeps the test policy, which allows every check, instead of the real
		// authorize.Access.
		unrestorable, administrator, permissive bool
		// before runs after setup and before the access checker is chosen.
		before func(c *ckCase)
		run    func(c *ckCase) ckRun
		// between runs after a successful Prepare and before Commit.
		between func(c *ckCase)
		checks  int
		// pinErr is whether Pin, rather than Commit, must fail, and prepared whether a failed Commit must leave the
		// attempt PREPARED.
		pinErr, prepared, wantErr bool
		wantType                  errors.Type
		perm                      rcPermanence
	}{
		{
			name: "Success: a Restore of a retained snapshot is authorized at admission and publication",
			run:  historical, checks: 2,
		},
		{
			name: "Success: a Restore keeps the current constraints, so a foreign key dropped since its source needs no REFERENCES",
			before: func(c *ckCase) {
				fk := ckFK("", "orders_orders", c.id(ccOrders), c.pk.GetId(), pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION)
				stored := proto.Clone(fk).(*pb.Constraint)
				stored.Id = uuid.New().String()
				k := c.constrain(c.cand(), ccOrders, c.pk, stored)
				c.publishCK(ckRun{ccRun: ccRun{cmd: c.execute(orders, ckAdd(ccOrders, fk)), writes: orders, cand: k}})
				c.historical = c.base.Snapshot.GetID()
				cmd := c.execute(orders, ckDropConstraint(c.id(ccOrders), stored.GetId()))
				c.publishCK(ckRun{ccRun: ccRun{cmd: cmd, writes: orders, cand: c.constrain(c.cand(), ccOrders, c.pk)}})
			},
			run: func(c *ckCase) ckRun {
				r := historical(c)
				r.cand = c.cand()
				return r
			},
			checks: 2,
		},
		{
			name: "Success: a Restore of the current base is authorized against the current catalog without a restore root",
			run: func(c *ckCase) ckRun {
				r := restore(c, c.base.Snapshot.GetID())
				r.cand = c.cand()
				return r
			},
			checks: 2,
		},
		{
			name: "Error: a Restore without a current RESTORE grant is refused at admission before its restore roots are read", unrestorable: true,
			before: func(c *ckCase) {
				c.e.fb.seed("catalog/snapshots/"+c.historical.String()+".pb", []byte("not the protected snapshot"))
			},
			run: historical, checks: 1,
			pinErr: true, wantErr: true, wantType: errors.TypeUnauthorized, perm: rcPermanent,
		},
		{
			name: "Error: an authorized Restore from a retained snapshot without its table is refused at admission",
			run:  func(c *ckCase) ckRun { g := c.genesis.Snapshot.GetID(); return restore(c, g, g) }, checks: 1,
			pinErr: true, wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: a Restore whose source is another table is refused at admission whatever its access checker allows", permissive: true,
			run: func(c *ckCase) ckRun {
				r := historical(c)
				r.cmd = c.execute(orders, ckRestore(ccOrders, c.historical, c.id(ccItems)))
				return r
			},
			checks: 1,
			pinErr: true, wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: a Restore of a snapshot that is not a restore root of its plan is refused at admission",
			run:  func(c *ckCase) ckRun { return restore(c, c.historical) }, checks: 1,
			pinErr: true, wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: a restore root outside the current ancestry fails its ancestry walk after the execution check",
			run: func(c *ckCase) ckRun {
				id := model.SnapshotID(uuid.New())
				return restore(c, id, id)
			},
			checks: 1,
			pinErr: true, wantErr: true, wantType: errors.TypeNotFound, perm: rcPermanent,
		},
		{
			name: "Error: publication refuses a Restore once the authority that admitted it is gone", unrestorable: true, administrator: true,
			run: historical, checks: 2,
			between: func(c *ckCase) { c.e.access.use(ckAccess(c.t, c.e.access, c.other)) },
			wantErr: true, wantType: errors.TypeIndeterminateCommit, perm: rcRetryable,
		},
		{
			name: "Error: a replaced restore root snapshot stops Commit before its paired section",
			run:  historical, checks: 1,
			between: func(c *ckCase) {
				c.e.fb.seed("catalog/snapshots/"+c.historical.String()+".pb", []byte("not the protected snapshot"))
			},
			prepared: true, wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
		},
	}
	for _, test := range tests {
		c := newCKCase(t, ckKeyed)
		if !test.unrestorable {
			k := c.cand().edit(t, ccOrders, func(tb *model.Table) { tb.RestoreGrants = []model.Principal{c.principal} })
			c.publishCK(ckRun{ccRun: ccRun{cmd: c.replace(&admin.GrantSet{Grants: &admin.GrantSet_TableRestore{TableRestore: &admin.TableGrants{
				Table: ccIdent(ccOrders), Principals: []*pb.Principal{testPBPrincipal(c.principal)},
			}}}), writes: orders, cand: k}})
		}
		if test.before != nil {
			test.before(c)
		}
		if !test.permissive {
			administrator := c.other
			if test.administrator {
				administrator = c.principal
			}
			c.e.access.use(ckAccess(t, c.e.access, administrator))
		}
		mark := len(c.e.access.calls())
		before, _ := c.e.fb.object("catalog/current.pb")

		x, args, err := c.tryAdmit(test.run(c))
		if err == nil && !test.pinErr {
			var pp model.PreparedProposal
			if pp, err = c.p.s.Prepare(t.Context(), args); err != nil {
				t.Errorf("TestRestoreAuthorization(%s): Prepare: %v", test.name, err)
				continue
			}
			if test.between != nil {
				test.between(c)
			}
			var got model.TransactionResult
			got, err = x.commit(pp)
			if err == nil && got.Type() != model.TransactionResultTypeCommitted {
				t.Errorf("TestRestoreAuthorization(%s): Commit = %v, want Committed", test.name, got.Type())
			}
		}
		t.Logf("TestRestoreAuthorization(%s): err = %v", test.name, err)
		if msg := rcCheckErr(err, test.wantErr, test.wantType, test.perm); msg != "" {
			t.Errorf("TestRestoreAuthorization(%s): %s", test.name, msg)
			continue
		}
		if after, _ := c.e.fb.object("catalog/current.pb"); test.wantErr && string(after.Data) != string(before.Data) {
			t.Errorf("TestRestoreAuthorization(%s): a refused Restore moved the current pointer", test.name)
		}
		if phase := x.attempt().GetPhase(); test.prepared && phase != storage.AttemptPhase_ATTEMPT_PHASE_PREPARED {
			t.Errorf("TestRestoreAuthorization(%s): a refused Commit left the attempt %v, want PREPARED", test.name, phase)
		}

		checks := 0
		for _, call := range c.e.access.calls()[mark:] {
			if call.Op == "execute" {
				checks++
			}
		}
		if checks != test.checks {
			t.Errorf("TestRestoreAuthorization(%s): got %d execute checks, want %d", test.name, checks, test.checks)
		}
	}
}

// TestVerifiedRestores checks the restore-binding check Commit's committable makes, through catalog.VerifiedRestores,
// with the ckKeyed catalog's own commands and snapshots. Commit reaches it only after its last record read, and every
// read observes its context, so a Commit with a done context stops before it: the check is called directly. A done
// context keeps its retryable cancellation or deadline and its cause, and a stored restore that no longer verifies is
// permanent CorruptMetadata, as admission verified it before storing the intent.
func TestVerifiedRestores(t *testing.T) {
	t.Parallel()
	c := newCKCase(t, ckKeyed)
	historical, err := c.p.s.At(t.Context(), c.historical)
	if err != nil {
		t.Fatalf("TestVerifiedRestores: At(%s): %v", c.historical, err)
	}
	orders := []model.TableName{ccOrders}
	restore := func(snapshot model.SnapshotID, table model.TableID) model.FrozenCommand {
		return c.execute(orders, ckRestore(ccOrders, snapshot, table))
	}
	sources := []model.ImCatalogSnapshot{historical}
	tests := []struct {
		name    string
		ctx     context.Context
		cmd     model.FrozenCommand
		sources []model.ImCatalogSnapshot
		// cause is what the error must still wrap.
		cause    error
		wantErr  bool
		wantType errors.Type
		perm     rcPermanence
	}{
		{
			name: "Success: a Restore from a verified source that holds the table under its current name verifies",
			ctx:  t.Context(), cmd: restore(c.historical, c.id(ccOrders)), sources: sources,
		},
		{
			name: "Success: a Restore of the base verifies without a restore root",
			ctx:  t.Context(), cmd: restore(c.base.Snapshot.GetID(), c.id(ccOrders)),
		},
		{
			name: "Error: a canceled context keeps its retryable cancellation and cause",
			ctx:  codecCanceled(t), cmd: restore(c.historical, c.id(ccOrders)), sources: sources,
			cause: context.Canceled, wantErr: true, wantType: errors.TypeCanceled, perm: rcRetryable,
		},
		{
			name: "Error: an expired context keeps its retryable deadline and cause",
			ctx:  codecExpired(t), cmd: restore(c.historical, c.id(ccOrders)), sources: sources,
			cause: context.DeadlineExceeded, wantErr: true, wantType: errors.TypeDeadlineExceeded, perm: rcRetryable,
		},
		{
			name: "Error: a stored Restore from a snapshot that is not a verified source is permanent CorruptMetadata",
			ctx:  t.Context(), cmd: restore(c.historical, c.id(ccOrders)),
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
		},
		{
			name: "Error: a stored Restore whose source is another table is permanent CorruptMetadata",
			ctx:  t.Context(), cmd: restore(c.historical, c.id(ccItems)), sources: sources,
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
		},
	}
	for _, test := range tests {
		err := catalog.VerifiedRestores(test.ctx, "tx", 1, test.cmd, c.base.Snapshot, test.sources)
		if msg := rcCheckErr(err, test.wantErr, test.wantType, test.perm); msg != "" {
			t.Errorf("TestVerifiedRestores(%s): %s", test.name, msg)
			continue
		}
		if test.cause != nil && !errors.Is(err, test.cause) {
			t.Errorf("TestVerifiedRestores(%s): got err == %v, want it to wrap %v", test.name, err, test.cause)
		}
	}
}
