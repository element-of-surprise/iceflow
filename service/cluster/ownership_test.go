package cluster

import (
	"crypto/sha256"
	"fmt"
	"maps"
	"math"
	"testing"

	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
)

type owned = map[model.TableID]model.Owner

// The fixture's history in generation 1: s0 at sequence 5 activates ownership, d1 commits data, the publication pub
// on d1 moves node-a's tables to node-b, and d2 commits data after it. Each table has its own epoch.
var (
	memberA  = member("node-a", 1, 1, stateActive)
	memberB  = member("node-b", 2, 1, stateActive)
	drainedA = edit(memberA, func(m *Member) { m.State = stateDraining })
	movedB   = edit(memberB, func(m *Member) { m.Owner.Endpoint = "node-b:9000" })
	// restartedB is a new process on node-b that kept its replica ID; renumberedB kept its incarnation.
	restartedB  = edit(memberB, func(m *Member) { m.Owner.Incarnation = "0000000b-0000-4000-8000-000000000000" })
	renumberedB = edit(memberB, func(m *Member) { m.Owner.ReplicaID = 11 })
	// toB leaves node-b the only ACTIVE member, so every table is placed on it.
	toB = immutable.NewSlice([]Member{drainedA, memberB})

	proof1 = model.ObjectRef{Location: "az://account/container/generations/1.pb", Digest: sha256.Sum256([]byte("generation 1"))}
	before = owned{table(1): grant(memberA, 0), table(2): grant(memberA, 7), table(3): grant(memberB, 3)}
	after  = owned{table(1): grant(memberB, 1), table(2): grant(memberB, 8), table(3): grant(memberB, 3)}
	s0     = snap(catalogAt(5, before))
	d1     = snap(catalogAt(6, before))
	pub    = snap(catalogAt(7, after))
	d2     = snap(catalogAt(8, after))

	uncommitted = outcome(func(r *model.TransactionResult) { r.SetUncommitted(model.Uncommitted{}) })
)

// BenchmarkOwnershipPublication compares a single-table reassignment against a complete 4,096-table publication.
func BenchmarkOwnershipPublication(b *testing.B) {
	basis, err := basisOf(b.Context(), viewOf(wideAt(5, 4096, grant(memberA, 0))))
	if err != nil {
		b.Fatal(err)
	}

	next := grant(memberB, 1)
	p := proposal{revision: 1, basis: basis, next: immutable.NewMap(owned{table(1): next})}
	ev, err := evidenceOf(b.Context(), wideAt(6, 4096, next))
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if !publishes(p, ev) {
			b.Fatal("matching publication refused")
		}
	}
}

// BenchmarkMismatchedBasis measures rejecting a pointer to a different snapshot in a 4,096-table catalog view.
func BenchmarkMismatchedBasis(b *testing.B) {
	v := viewOf(wideAt(5, 4096, grant(memberA, 0)))
	v.Pointer.Sequence++
	b.ReportAllocs()
	for b.Loop() {
		if _, err := basisOf(b.Context(), v); err == nil {
			b.Fatal("accepted a different pointer sequence")
		}
	}
}

func TestActivateGeneration(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		at       func(*testing.T) *machine
		snapshot model.ImCatalogSnapshot
		want     owned
		wantErr  bool
	}{
		{name: "Success: empty genesis", at: inactive, snapshot: snap(catalogAt(0, owned{})), want: owned{}},
		{name: "Success: a recovery snapshot's owners and epochs", at: inactive, snapshot: s0, want: before},
		{name: "Success: repeating the anchor's activation does nothing", at: active, snapshot: s0, want: before},
		{
			name: "Error: snapshot in another generation",
			at:   inactive,
			snapshot: snap(edit(catalogAt(5, owned{table(1): edit(grant(memberA, 0), func(o *model.Owner) { o.Generation = generation2 })}),
				func(s *model.CatalogSnapshot) { s.Generation = generation2 })),
			wantErr: true,
		},
		{name: "Error: a later snapshot cannot replace active ownership", at: active, snapshot: d1, wantErr: true},
		{name: "Error: replaying the generation's activation cannot roll ownership back", at: activated, snapshot: s0, wantErr: true},
		{name: "Error: a proposal's publication is not the generation's activation", at: activated, snapshot: pub, wantErr: true},
		{name: "Error: the anchor's identity with other owners", at: active, snapshot: snap(catalogAt(5, after)), wantErr: true},
		{
			name:     "Error: snapshot without an ID",
			at:       inactive,
			snapshot: snap(edit(catalogAt(5, before), func(s *model.CatalogSnapshot) { s.ID = model.SnapshotID{} })),
			wantErr:  true,
		},
		{
			name:     "Error: snapshot without a generation record",
			at:       inactive,
			snapshot: snap(edit(catalogAt(5, before), func(s *model.CatalogSnapshot) { s.GenerationProof = model.ObjectRef{} })),
			wantErr:  true,
		},
		{
			name:     "Error: genesis with a parent",
			at:       inactive,
			snapshot: snap(edit(catalogAt(0, owned{}), func(s *model.CatalogSnapshot) { s.ParentID = snapshotID(9) })),
			wantErr:  true,
		},
		{
			name:     "Error: snapshot after genesis without a parent record",
			at:       inactive,
			snapshot: snap(edit(catalogAt(5, before), func(s *model.CatalogSnapshot) { s.Parent = model.ObjectRef{} })),
			wantErr:  true,
		},
		{
			name: "Error: two tables with one ID",
			at:   inactive,
			snapshot: snap(edit(catalogAt(5, before), func(s *model.CatalogSnapshot) {
				name := model.NewTableName("ns", "copy")
				s.Tables[name] = (&model.Table{Name: name, ID: table(1), Owner: grant(memberA, 0)}).Immutable()
			})),
			wantErr: true,
		},
		{
			name:     "Error: owner outside its snapshot's generation",
			at:       inactive,
			snapshot: snap(catalogAt(5, owned{table(1): edit(grant(memberA, 0), func(o *model.Owner) { o.Generation = generation2 })})),
			wantErr:  true,
		},
		{
			name:     "Error: owner without a replica ID",
			at:       inactive,
			snapshot: snap(catalogAt(5, owned{table(1): edit(grant(memberA, 0), func(o *model.Owner) { o.ReplicaID = 0 })})),
			wantErr:  true,
		},
	}
	for _, test := range tests {
		m, unchanged := test.at(t), stateOf(test.at(t))
		err := m.activateGeneration(t.Context(), test.snapshot)
		switch {
		case (err != nil) != test.wantErr:
			t.Errorf("TestActivateGeneration(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		case err != nil:
			if got := stateOf(m); got != unchanged {
				t.Errorf("TestActivateGeneration(%s): failure changed the machine to %s", test.name, got)
			}
		case !maps.Equal(m.active.Copy(), test.want) || m.anchor.id != test.snapshot.GetID() || m.pending != nil:
			t.Errorf("TestActivateGeneration(%s): got %s, want owners %v from %s", test.name, stateOf(m), test.want, test.snapshot.GetID())
		}
	}
}

// TestPlan checks caller-side placement, including visible contradictions between a basis and the anchor.
func TestPlan(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		at      func(*testing.T) *machine
		view    catalog.View
		members immutable.Slice[Member]
		// want is the proposal's next owners, nil when nothing changes.
		want owned
		// revision is the proposal's revision when something changes.
		revision uint64
		wantErr  bool
	}{
		{
			name:     "Success: a draining node's tables move at their own next epochs after a data commit",
			at:       active,
			view:     viewOf(d1),
			members:  toB,
			want:     owned{table(1): grant(memberB, 1), table(2): grant(memberB, 8)},
			revision: 1,
		},
		{
			name:     "Success: the anchor is a basis",
			at:       active,
			view:     viewOf(s0),
			members:  toB,
			want:     owned{table(1): grant(memberB, 1), table(2): grant(memberB, 8)},
			revision: 1,
		},
		{
			name:     "Success: re-planning rejected changes takes a new revision",
			at:       rejected,
			view:     viewOf(d1),
			members:  toB,
			want:     owned{table(1): grant(memberB, 1), table(2): grant(memberB, 8)},
			revision: 2,
		},
		{name: "Success: unchanged placement changes nothing", at: activated, view: viewOf(d2), members: toB},
		{name: "Success: unchanged placement needs no revision", at: atRevision(activated, math.MaxUint64), view: viewOf(d2), members: toB},
		{
			name:     "Success: an endpoint-only move advances the published epochs",
			at:       activated,
			view:     viewOf(d2),
			members:  immutable.NewSlice([]Member{drainedA, movedB}),
			want:     owned{table(1): grant(movedB, 2), table(2): grant(movedB, 9), table(3): grant(movedB, 4)},
			revision: 2,
		},
		{
			name:     "Success: a new incarnation on the same node advances the epochs",
			at:       activated,
			view:     viewOf(d2),
			members:  immutable.NewSlice([]Member{drainedA, restartedB}),
			want:     owned{table(1): grant(restartedB, 2), table(2): grant(restartedB, 9), table(3): grant(restartedB, 4)},
			revision: 2,
		},
		{
			name:     "Success: a new replica ID on the same node advances the epochs",
			at:       activated,
			view:     viewOf(d2),
			members:  immutable.NewSlice([]Member{drainedA, renumberedB}),
			want:     owned{table(1): grant(renumberedB, 2), table(2): grant(renumberedB, 9), table(3): grant(renumberedB, 4)},
			revision: 2,
		},
		{name: "Error: proposal revisions are exhausted", at: atRevision(active, math.MaxUint64), view: viewOf(d1), members: toB, wantErr: true},
		{name: "Error: inactive ownership", at: inactive, view: viewOf(d1), members: toB, wantErr: true},
		{name: "Error: a proposal is pending", at: pending, view: viewOf(d1), members: toB, wantErr: true},
		{name: "Error: a historical snapshot with the current pointer", at: active, view: catalog.View{Pointer: viewOf(d1).Pointer, Snapshot: s0}, members: toB, wantErr: true},
		{
			name:    "Error: a pointer without the snapshot's record",
			at:      active,
			view:    edit(viewOf(d1), func(v *catalog.View) { v.Pointer.Snapshot = model.ObjectRef{} }),
			members: toB,
			wantErr: true,
		},
		{name: "Error: a basis before the anchor", at: activated, view: viewOf(d1), members: toB, wantErr: true},
		{name: "Error: next sequence on a different parent", at: active, members: toB, wantErr: true,
			view: viewOf(snap(edit(catalogAt(6, before), func(s *model.CatalogSnapshot) {
				s.ParentID, s.Parent = snapshotID(99), record(snapshotID(99))
			})))},
		{name: "Error: direct parent cannot be two sequences behind", at: active, members: toB, wantErr: true,
			view: viewOf(snap(edit(catalogAt(7, before), func(s *model.CatalogSnapshot) {
				s.ParentID, s.Parent = s0.GetID(), record(s0.GetID())
			})))},
		{name: "Error: direct child reuses the anchor's parent ID", at: active, members: toB, wantErr: true,
			view: viewOf(snap(edit(catalogAt(6, before), func(s *model.CatalogSnapshot) { s.ID = s0.GetParentID() })))},
		{name: "Error: later head and anchor share a parent", at: active, members: toB, wantErr: true,
			view: viewOf(snap(edit(catalogAt(7, before), func(s *model.CatalogSnapshot) {
				s.ParentID, s.Parent = s0.GetParentID(), s0.GetParent()
			})))},
		{name: "Success: nonadjacent basis still requires external ancestry evidence", at: active, members: toB,
			view: viewOf(snap(catalogAt(7, before))), revision: 1, want: owned{table(1): grant(memberB, 1), table(2): grant(memberB, 8)}},
		{name: "Error: distinct parent ID at the anchor predecessor's immutable location", at: active, members: toB, wantErr: true,
			view: viewOf(snap(edit(catalogAt(7, before), func(s *model.CatalogSnapshot) {
				s.Parent.Location = s0.GetParent().Location
			})))},
		{
			name:    "Error: a fork at the anchor's sequence",
			at:      active,
			view:    viewOf(snap(edit(catalogAt(5, before), func(s *model.CatalogSnapshot) { s.ID = snapshotID(0x105) }))),
			members: toB,
			wantErr: true,
		},
		{
			name: "Error: a basis under another generation record",
			at:   active,
			view: viewOf(snap(edit(catalogAt(6, before), func(s *model.CatalogSnapshot) {
				s.GenerationProof.Digest = sha256.Sum256([]byte("generation 2"))
			}))),
			members: toB,
			wantErr: true,
		},
		{
			name: "Error: a table recreated under its name",
			at:   active,
			view: viewOf(snap(edit(catalogAt(6, before), func(s *model.CatalogSnapshot) {
				name := model.NewTableName("ns", "t1")
				s.Tables[name] = (&model.Table{Name: name, ID: table(9), Owner: grant(memberA, 0)}).Immutable()
			}))),
			members: toB,
			wantErr: true,
		},
		{
			name:    "Error: a created table",
			at:      active,
			view:    viewOf(snap(catalogAt(6, set(before, table(4), grant(memberB, 0))))),
			members: toB,
			wantErr: true,
		},
		{name: "Error: a basis without a successor sequence", at: active, view: viewOf(snap(catalogAt(math.MaxUint64, before))), members: toB, wantErr: true},
		{
			name:    "Error: a moved table's epoch cannot advance",
			at:      activeFrom(snap(catalogAt(5, owned{table(1): grant(memberA, math.MaxUint64)}))),
			view:    viewOf(snap(catalogAt(6, owned{table(1): grant(memberA, math.MaxUint64)}))),
			members: toB,
			wantErr: true,
		},
		{name: "Error: no ACTIVE member", at: active, view: viewOf(d1), members: immutable.NewSlice([]Member{drainedA}), wantErr: true},
		{name: "Error: repeated member", at: active, view: viewOf(d1), members: immutable.NewSlice([]Member{memberB, memberB}), wantErr: true},
	}
	for _, test := range tests {
		m, unchanged := test.at(t), stateOf(test.at(t))
		p, changed, err := m.plan(t.Context(), test.view, test.members)
		switch {
		case (err != nil) != test.wantErr:
			t.Errorf("TestPlan(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		case stateOf(m) != unchanged:
			t.Errorf("TestPlan(%s): plan changed the machine to %s", test.name, stateOf(m))
		case err != nil:
		case changed != (test.want != nil) || !maps.Equal(p.next.Copy(), test.want):
			t.Errorf("TestPlan(%s): got changed %t and next owners %v, want %v", test.name, changed, p.next.Copy(), test.want)
		case changed && p.basis.snapshot.id != test.view.Snapshot.GetID():
			t.Errorf("TestPlan(%s): got basis %s, want %s", test.name, p.basis.snapshot.id, test.view.Snapshot.GetID())
		case changed && p.revision != test.revision:
			t.Errorf("TestPlan(%s): got revision %d, want %d", test.name, p.revision, test.revision)
		}
	}
}

// TestPlanCancellation distinguishes a genuine unchanged placement from an observation abandoned by its caller.
func TestPlanCancellation(t *testing.T) {
	t.Parallel()
	m := activated(t)
	before := stateOf(m)
	for _, test := range []struct {
		name    string
		mode    call
		wantErr bool
	}{
		{"Success: unchanged active placement", dated, false},
		{"Error: canceled unchanged placement", canceled, true},
		{"Error: expired unchanged placement", expired, true},
	} {
		ctx, cancel := contextOf(t, test.mode)
		p, changed, err := m.plan(ctx, viewOf(d2), toB)
		cause := ctx.Err()
		cancel()
		if changed || p.revision != 0 || p.next.Len() != 0 || stateOf(m) != before || (err != nil) != test.wantErr || !errors.Is(err, cause) {
			t.Fatalf("%s: changed %t, revision %d, err %v", test.name, changed, p.revision, err)
		}
	}
}

// projectionCut cancels a synchronous inventory operation at one chosen context check.
type projectionCut struct {
	context.Context
	cancel context.CancelFunc
	left   int
}

// Err ends the underlying context once the chosen check is reached.
func (c *projectionCut) Err() error {
	c.left--
	if c.left == 0 {
		c.cancel()
	}
	return c.Context.Err()
}

// TestPlacementRosterCancellation checks that even an empty or fully traversed roster is withheld at cancellation.
func TestPlacementRosterCancellation(t *testing.T) {
	t.Parallel()
	members := []Member{member("node-a", 1, 2, stateActive), member("node-b", 2, 1, stateActive)}
	for _, test := range []struct {
		name    string
		n, at   int
		wantErr bool
	}{
		{"Success: empty roster", 0, 0, false},
		{"Success: both active members", 2, 0, false},
		{"Error: canceled empty roster", 0, 1, true},
		{"Error: canceled before second member", 2, 2, true},
		{"Error: canceled after last member", 2, 3, true},
	} {
		child, cancel := context.WithCancel(t.Context())
		ctx := &projectionCut{Context: child, cancel: cancel, left: test.at}
		p, err := newPlacement(ctx, generation1, immutable.NewSlice(members[:test.n]))
		cancel()
		if test.wantErr {
			if !errors.Is(err, context.Canceled) || !p.generation.IsZero() || p.eligible.Len() != 0 {
				t.Errorf("%s: returned generation %v, %d eligible members, err %v", test.name, p.generation, p.eligible.Len(), err)
			}
		} else if err != nil || p.generation != generation1 || p.eligible.Len() != test.n {
			t.Errorf("%s: returned generation %v, %d eligible members, err %v", test.name, p.generation, p.eligible.Len(), err)
		}
	}
}

// TestPlacementOwnerCancellation checks that cancellation at selection handoff discards the winning process.
func TestPlacementOwnerCancellation(t *testing.T) {
	t.Parallel()
	members := []Member{member("node-a", 1, 1, stateActive), member("node-b", 2, 2, stateActive)}
	for _, test := range []struct {
		name  string
		n, at int
		want  model.Owner
	}{
		{"Success: sole candidate", 1, 0, grant(members[0], 0)},
		{"Success: weighted winner", 2, 0, grant(members[1], 0)},
		{"Error: canceled before returning sole candidate", 1, 2, model.Owner{}},
		{"Error: canceled after scoring last candidate", 2, 4, model.Owner{}},
	} {
		p, err := newPlacement(t.Context(), generation1, immutable.NewSlice(members[:test.n]))
		if err != nil {
			t.Fatal(err)
		}
		child, cancel := context.WithCancel(t.Context())
		ctx := &projectionCut{Context: child, cancel: cancel, left: test.at}
		got, err := p.owner(ctx, table(1))
		cancel()
		if got != test.want || test.at == 0 && err != nil || test.at != 0 && !errors.Is(err, context.Canceled) {
			t.Errorf("%s: got owner %+v, err %v", test.name, got, err)
		}
	}
}

// TestProjectionCancellation checks that an interrupted catalog projection never hands off a partial owner map.
func TestProjectionCancellation(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name       string
		tables, at int
	}{
		{"Error: canceled before projecting owners", 4, 1},
		{"Error: canceled while projecting owners", 4, 3},
		{"Error: canceled at empty snapshot handoff", 0, 2},
		{"Error: canceled at populated snapshot handoff", 4, 6},
	} {
		child, cancel := context.WithCancel(t.Context())
		ctx := &projectionCut{Context: child, cancel: cancel, left: test.at}
		ev, err := evidenceOf(ctx, wideAt(5, test.tables, grant(memberA, 0)))
		cancel()
		if !errors.Is(err, context.Canceled) || ev.snapshot != (published{}) || ev.owners.Len() != 0 {
			t.Errorf("%s: got snapshot %v, %d owners, err %v", test.name, ev.snapshot.id, ev.owners.Len(), err)
		}
	}
}

func TestPropose(t *testing.T) {
	t.Parallel()

	p := planned(t)
	next := p.next.Copy()
	maxed := owned{table(1): grant(memberA, math.MaxUint64)}

	tests := []struct {
		name     string
		at       func(*testing.T) *machine
		proposal proposal
		// want is the proposal pending after success.
		want    proposal
		wantErr bool
	}{
		{name: "Success: a proposal on a data commit after the anchor", at: active, proposal: p, want: p},
		{name: "Success: an equal proposal while it is pending does nothing", at: pending, proposal: withNext(p, next), want: p},
		{name: "Success: a proposal on a data commit after the activated publication", at: activated, proposal: replanned(t), want: replanned(t)},
		{name: "Success: runtime sizes are not kept", at: active, proposal: enriched(p), want: p},
		{name: "Success: the pending proposal with runtime sizes does nothing", at: pending, proposal: enriched(p), want: p},
		{name: "Success: re-planned rejected changes at a new revision", at: rejected, proposal: retried(t), want: retried(t)},
		{name: "Success: the pending proposal at the last revision does nothing", at: lastPending, proposal: lastPlanned(t), want: lastPlanned(t)},
		{name: "Error: inactive ownership", at: inactive, proposal: p, wantErr: true},
		{name: "Error: a different change while a proposal is pending", at: pending, proposal: withNext(p, set(next, table(1), grant(movedB, 1))), wantErr: true},
		{name: "Error: the same changes on another basis while a proposal is pending", at: pending, proposal: planOn(t, active(t), s0, toB), wantErr: true},
		{
			name:     "Error: a proposal at the next revision cannot replace the pending one",
			at:       pending,
			proposal: withRevision(planOn(t, active(t), s0, toB), 2),
			wantErr:  true,
		},
		{name: "Error: no revision", at: active, proposal: withRevision(p, 0), wantErr: true},
		{name: "Error: a revision after the next one", at: active, proposal: withRevision(p, 2), wantErr: true},
		{name: "Error: replaying a rejected proposal", at: rejected, proposal: p, wantErr: true},
		{name: "Error: replaying a rejected proposal while its re-plan is pending", at: retrying, proposal: p, wantErr: true},
		{name: "Error: the last revision after it was used", at: atRevision(active, math.MaxUint64), proposal: withRevision(p, math.MaxUint64), wantErr: true},
		{name: "Error: no changes", at: active, proposal: withNext(p, owned{}), wantErr: true},
		{name: "Error: a table outside the basis", at: active, proposal: withNext(p, set(next, table(9), grant(memberB, 1))), wantErr: true},
		{
			name:     "Error: an owner in another generation",
			at:       active,
			proposal: withNext(p, set(next, table(1), edit(grant(memberB, 1), func(o *model.Owner) { o.Generation = generation2 }))),
			wantErr:  true,
		},
		{name: "Error: an unchanged owner at the next epoch", at: active, proposal: withNext(p, set(next, table(1), grant(memberA, 1))), wantErr: true},
		{name: "Error: an epoch that skips ahead", at: active, proposal: withNext(p, set(next, table(1), grant(memberB, 2))), wantErr: true},
		{name: "Error: another table's next epoch", at: active, proposal: withNext(p, set(next, table(1), grant(memberB, 8))), wantErr: true},
		{
			name:     "Error: a malformed owner",
			at:       active,
			proposal: withNext(p, set(next, table(1), edit(grant(memberB, 1), func(o *model.Owner) { o.Endpoint = "" }))),
			wantErr:  true,
		},
		{
			name:     "Error: an epoch that wraps to zero",
			at:       activeFrom(snap(catalogAt(5, maxed))),
			proposal: withBasis(withNext(p, owned{table(1): grant(memberB, 0)}), maxed),
			wantErr:  true,
		},
		{name: "Error: replaying a proposal after its activation", at: activated, proposal: p, wantErr: true},
		{name: "Error: a basis whose owners are not the active ones", at: active, proposal: withBasis(p, set(before, table(3), grant(memberB, 4))), wantErr: true},
		{
			name:     "Error: a basis that forks the anchor's sequence",
			at:       active,
			proposal: edit(p, func(p *proposal) { p.basis.snapshot.id, p.basis.snapshot.sequence = snapshotID(0x105), 5 }),
			wantErr:  true,
		},
		{
			name: "Error: a basis reusing the anchor's ID at a later sequence",
			at:   active,
			proposal: edit(p, func(p *proposal) {
				p.basis.snapshot.id, p.basis.snapshot.parentID, p.basis.snapshot.parent = snapshotID(5), snapshotID(4), record(snapshotID(4))
			}),
			wantErr: true,
		},
		{
			name:     "Error: a basis under another generation record",
			at:       active,
			proposal: edit(p, func(p *proposal) { p.basis.snapshot.proof.Digest = sha256.Sum256([]byte("generation 2")) }),
			wantErr:  true,
		},
		{name: "Error: a basis without an ID", at: active, proposal: edit(p, func(p *proposal) { p.basis.snapshot.id = model.SnapshotID{} }), wantErr: true},
		{name: "Error: a basis without its record", at: active, proposal: edit(p, func(p *proposal) { p.basis.record = model.ObjectRef{} }), wantErr: true},
		{name: "Error: a basis without a parent ID", at: active, proposal: edit(p, func(p *proposal) { p.basis.snapshot.parentID = model.SnapshotID{} }), wantErr: true},
		{name: "Error: a basis without its parent's record", at: active, proposal: edit(p, func(p *proposal) { p.basis.snapshot.parent = model.ObjectRef{} }), wantErr: true},
		{
			name:     "Error: a basis that is its own parent",
			at:       active,
			proposal: edit(p, func(p *proposal) { p.basis.snapshot.parentID = p.basis.snapshot.id }),
			wantErr:  true,
		},
	}
	for _, test := range tests {
		m, unchanged := test.at(t), stateOf(test.at(t))
		input, overwrite := owning(test.proposal)
		err := m.propose(t.Context(), input)
		overwrite()
		switch {
		case (err != nil) != test.wantErr:
			t.Errorf("TestPropose(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		case err != nil:
			if got := stateOf(m); got != unchanged {
				t.Errorf("TestPropose(%s): failure changed the machine to %s", test.name, got)
			}
		case m.pending == nil || render(*m.pending) != render(test.want) || m.revision != test.want.revision:
			t.Errorf("TestPropose(%s): got %s, want pending %s", test.name, stateOf(m), render(test.want))
		}
	}
}

func TestActivatePending(t *testing.T) {
	t.Parallel()

	p := planned(t)
	publication := func(f func(*model.CatalogSnapshot)) model.ImCatalogSnapshot {
		return snap(edit(catalogAt(7, after), f))
	}

	tests := []struct {
		name     string
		at       func(*testing.T) *machine
		proposal proposal
		snapshot model.ImCatalogSnapshot
		want     owned
		// pending is whether a proposal remains pending.
		pending bool
		wantErr bool
	}{
		{name: "Success: the publication activates the pending proposal", at: pending, proposal: p, snapshot: pub, want: after},
		{name: "Success: the expected proposal with runtime sizes", at: pending, proposal: enriched(p), snapshot: pub, want: after},
		{name: "Success: a re-planned proposal activates from its publication", at: retrying, proposal: retried(t), snapshot: pub, want: after},
		{name: "Success: repeating the activation does nothing", at: activated, proposal: p, snapshot: pub, want: after},
		{name: "Success: repeating the activation leaves a newer proposal pending", at: repending, proposal: p, snapshot: pub, want: after, pending: true},
		{name: "Error: inactive ownership", at: inactive, proposal: p, snapshot: pub, wantErr: true},
		{name: "Error: no proposal is pending", at: active, proposal: p, snapshot: pub, wantErr: true},
		{name: "Error: the expected proposal at another revision", at: pending, proposal: withRevision(p, 2), snapshot: pub, wantErr: true},
		{name: "Error: a rejected proposal cannot activate its re-plan's publication", at: retrying, proposal: p, snapshot: pub, wantErr: true},
		{name: "Error: the generation's activation is not the proposal's publication", at: pending, proposal: p, snapshot: s0, wantErr: true},
		{name: "Error: replaying the generation's activation cannot roll ownership back", at: activated, proposal: p, snapshot: s0, wantErr: true},
		{name: "Error: repeating the activation at another revision", at: repending, proposal: withRevision(p, 2), snapshot: pub, wantErr: true},
		{
			name:     "Error: repeating the activation with a proposal it did not publish",
			at:       activated,
			proposal: withNext(p, set(p.next.Copy(), table(1), grant(movedB, 1))),
			snapshot: pub,
			wantErr:  true,
		},
		{name: "Error: a later data commit is not the publication", at: pending, proposal: p, snapshot: d2, wantErr: true},
		{name: "Error: the basis is not the publication", at: pending, proposal: p, snapshot: d1, wantErr: true},
		{
			name:     "Error: a publication with another parent ID",
			at:       pending,
			proposal: p,
			snapshot: publication(func(s *model.CatalogSnapshot) { s.ParentID = snapshotID(5) }),
			wantErr:  true,
		},
		{
			name:     "Error: a publication with another parent record",
			at:       pending,
			proposal: p,
			snapshot: publication(func(s *model.CatalogSnapshot) { s.Parent.Digest = sha256.Sum256([]byte("other")) }),
			wantErr:  true,
		},
		{
			name:     "Error: a publication that skips a sequence",
			at:       pending,
			proposal: p,
			snapshot: publication(func(s *model.CatalogSnapshot) { s.Sequence = 8 }),
			wantErr:  true,
		},
		{
			name:     "Error: a publication under another generation record",
			at:       pending,
			proposal: p,
			snapshot: publication(func(s *model.CatalogSnapshot) {
				s.GenerationProof.Digest = sha256.Sum256([]byte("generation 2"))
			}),
			wantErr: true,
		},
		{
			name:     "Error: a publication without one of the changes",
			at:       pending,
			proposal: p,
			snapshot: snap(catalogAt(7, set(after, table(2), grant(memberA, 7)))),
			wantErr:  true,
		},
		{name: "Error: a publication at another epoch", at: pending, proposal: p, snapshot: snap(catalogAt(7, set(after, table(1), grant(memberB, 2)))), wantErr: true},
		{
			name:     "Error: a publication naming another process",
			at:       pending,
			proposal: p,
			snapshot: snap(catalogAt(7, set(after, table(1), grant(restartedB, 1)))),
			wantErr:  true,
		},
		{
			name:     "Error: a publication with a created table",
			at:       pending,
			proposal: p,
			snapshot: snap(catalogAt(7, set(after, table(4), grant(memberB, 0)))),
			wantErr:  true,
		},
		{name: "Error: the anchor's identity with other owners", at: activated, proposal: p, snapshot: snap(catalogAt(7, before)), wantErr: true},
	}
	for _, test := range tests {
		m, unchanged := test.at(t), stateOf(test.at(t))
		revision := m.revision
		input, overwrite := owning(test.proposal)
		err := m.activatePending(t.Context(), input, test.snapshot)
		overwrite()
		switch {
		case (err != nil) != test.wantErr:
			t.Errorf("TestActivatePending(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		case err != nil:
			if got := stateOf(m); got != unchanged {
				t.Errorf("TestActivatePending(%s): failure changed the machine to %s", test.name, got)
			}
		case !maps.Equal(m.active.Copy(), test.want) || (m.pending != nil) != test.pending || m.activated != test.proposal.revision ||
			m.revision != revision:
			t.Errorf("TestActivatePending(%s): got %s, want owners %v activated by revision %d and pending %t", test.name, stateOf(m),
				test.want, test.proposal.revision, test.pending)
		}
	}
}

func TestRejectPending(t *testing.T) {
	t.Parallel()

	p := planned(t)
	conflicted := func(current model.SnapshotID) model.TransactionResult {
		return outcome(func(r *model.TransactionResult) { r.SetConflicted(model.Conflicted{Current: current}) })
	}

	tests := []struct {
		name     string
		at       func(*testing.T) *machine
		proposal proposal
		outcome  model.TransactionResult
		wantErr  bool
	}{
		{name: "Success: an uncommitted publication", at: pending, proposal: p, outcome: uncommitted},
		{name: "Success: a publication that conflicted with a later snapshot", at: pending, proposal: p, outcome: conflicted(snapshotID(7))},
		{name: "Success: the proposal with runtime sizes", at: pending, proposal: enriched(p), outcome: uncommitted},
		{name: "Success: a re-planned proposal", at: retrying, proposal: retried(t), outcome: uncommitted},
		{name: "Error: a conflict naming the basis", at: pending, proposal: p, outcome: conflicted(snapshotID(6)), wantErr: true},
		{name: "Error: a conflict naming the anchor", at: pending, proposal: p, outcome: conflicted(snapshotID(5)), wantErr: true},
		{name: "Error: a conflict without a current snapshot", at: pending, proposal: p, outcome: conflicted(model.SnapshotID{}), wantErr: true},
		{
			name:     "Error: a committed publication",
			at:       pending,
			proposal: p,
			outcome: outcome(func(r *model.TransactionResult) {
				r.SetCommitted(model.Committed{Snapshot: snapshotID(7), Sequence: 7})
			}),
			wantErr: true,
		},
		{
			name:     "Error: an indeterminate publication",
			at:       pending,
			proposal: p,
			outcome:  outcome(func(r *model.TransactionResult) { r.SetIndeterminate(model.Indeterminate{}) }),
			wantErr:  true,
		},
		{name: "Error: no outcome", at: pending, proposal: p, wantErr: true},
		{name: "Error: another proposal", at: pending, proposal: planOn(t, active(t), s0, toB), outcome: uncommitted, wantErr: true},
		{name: "Error: the proposal at another revision", at: pending, proposal: withRevision(p, 2), outcome: uncommitted, wantErr: true},
		{name: "Error: a delayed rejection cannot discard the re-planned proposal", at: retrying, proposal: p, outcome: uncommitted, wantErr: true},
		{name: "Error: no proposal is pending", at: active, proposal: p, outcome: uncommitted, wantErr: true},
		{name: "Error: the proposal was activated", at: activated, proposal: p, outcome: uncommitted, wantErr: true},
	}
	for _, test := range tests {
		m, unchanged := test.at(t), stateOf(test.at(t))
		want := *m
		want.pending = nil
		err := m.rejectPending(t.Context(), test.proposal, test.outcome)
		switch {
		case (err != nil) != test.wantErr:
			t.Errorf("TestRejectPending(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		case err != nil:
			if got := stateOf(m); got != unchanged {
				t.Errorf("TestRejectPending(%s): failure changed the machine to %s", test.name, got)
			}
		case stateOf(m) != stateOf(&want):
			t.Errorf("TestRejectPending(%s): got %s, want %s", test.name, stateOf(m), stateOf(&want))
		}
	}
}

func TestCheck(t *testing.T) {
	t.Parallel()

	a0 := grant(memberA, 0)
	tests := []struct {
		name    string
		at      func(*testing.T) *machine
		table   model.TableID
		claimed model.Owner
		wantErr bool
	}{
		{name: "Success: epoch zero", at: active, table: table(1), claimed: a0},
		{name: "Success: each table's own epoch", at: active, table: table(2), claimed: grant(memberA, 7)},
		{name: "Success: the endpoint only routes", at: active, table: table(2), claimed: edit(grant(memberA, 7), func(o *model.Owner) { o.Endpoint = "elsewhere:7000" })},
		{name: "Success: the activated owner", at: activated, table: table(1), claimed: grant(memberB, 1)},
		{name: "Error: inactive ownership", at: inactive, table: table(1), claimed: a0, wantErr: true},
		{name: "Error: a pending owner is not active", at: pending, table: table(1), claimed: grant(memberB, 1), wantErr: true},
		{name: "Error: the previous owner after activation", at: activated, table: table(1), claimed: a0, wantErr: true},
		{name: "Error: another table's epoch", at: active, table: table(1), claimed: grant(memberA, 7), wantErr: true},
		{name: "Error: another generation", at: active, table: table(1), claimed: edit(a0, func(o *model.Owner) { o.Generation = generation2 }), wantErr: true},
		{
			name:    "Error: a replaced process on the same node",
			at:      active,
			table:   table(1),
			claimed: edit(a0, func(o *model.Owner) { o.Incarnation = "0000000a-0000-4000-8000-000000000000" }),
			wantErr: true,
		},
		{name: "Error: another replica", at: active, table: table(1), claimed: edit(a0, func(o *model.Owner) { o.ReplicaID = 9 }), wantErr: true},
		{name: "Error: a table without an owner is not at epoch zero", at: active, table: table(9), claimed: a0, wantErr: true},
		{name: "Error: nil table", at: active, claimed: a0, wantErr: true},
	}
	for _, test := range tests {
		err := test.at(t).check(t.Context(), test.table, test.claimed)
		if (err != nil) != test.wantErr {
			t.Errorf("TestCheck(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		}
	}
}

// inactive returns a new machine in generation 1.
func inactive(t *testing.T) *machine {
	m, err := newMachine(t.Context(), generation1)
	if err != nil {
		t.Fatalf("newMachine: %v", err)
	}
	return m
}

// activeFrom returns a stage whose machine is activated from s.
func activeFrom(s model.ImCatalogSnapshot) func(*testing.T) *machine {
	return func(t *testing.T) *machine {
		m := inactive(t)
		if err := m.activateGeneration(t.Context(), s); err != nil {
			t.Fatalf("activateGeneration: %v", err)
		}
		return m
	}
}

// active returns a machine activated from s0.
func active(t *testing.T) *machine {
	return activeFrom(s0)(t)
}

// pending returns an active machine with the planned proposal pending.
func pending(t *testing.T) *machine {
	m := active(t)
	if err := m.propose(t.Context(), planned(t)); err != nil {
		t.Fatalf("propose: %v", err)
	}
	return m
}

// activated returns a machine whose planned proposal pub activated.
func activated(t *testing.T) *machine {
	m := pending(t)
	if err := m.activatePending(t.Context(), planned(t), pub); err != nil {
		t.Fatalf("activatePending: %v", err)
	}
	return m
}

// repending returns an activated machine with the replanned proposal pending.
func repending(t *testing.T) *machine {
	m := activated(t)
	if err := m.propose(t.Context(), replanned(t)); err != nil {
		t.Fatalf("propose: %v", err)
	}
	return m
}

// rejected returns an active machine whose planned proposal was rejected because its publication did not commit.
func rejected(t *testing.T) *machine {
	m := pending(t)
	if err := m.rejectPending(t.Context(), planned(t), uncommitted); err != nil {
		t.Fatalf("rejectPending: %v", err)
	}
	return m
}

// retrying returns a rejected machine with the retried proposal pending.
func retrying(t *testing.T) *machine {
	m := rejected(t)
	if err := m.propose(t.Context(), retried(t)); err != nil {
		t.Fatalf("propose: %v", err)
	}
	return m
}

// atRevision returns a stage whose machine last accepted proposal revision, as if it had accepted and retired
// proposals up to it.
func atRevision(stage func(*testing.T) *machine, revision uint64) func(*testing.T) *machine {
	return func(t *testing.T) *machine {
		m := stage(t)
		m.revision = revision
		return m
	}
}

// lastPending returns an active machine with lastPlanned pending.
func lastPending(t *testing.T) *machine {
	m := atRevision(active, math.MaxUint64-1)(t)
	if err := m.propose(t.Context(), lastPlanned(t)); err != nil {
		t.Fatalf("propose: %v", err)
	}
	return m
}

// lastActivated returns the machine after its last possible proposal revision activates from pub.
func lastActivated(t *testing.T) *machine {
	t.Helper()
	m := lastPending(t)
	if err := m.activatePending(t.Context(), lastPlanned(t), pub); err != nil {
		t.Fatalf("activatePending at the last revision: %v", err)
	}
	return m
}

// planned is the proposal on d1 that moves node-a's tables to node-b.
func planned(t *testing.T) proposal {
	return planOn(t, active(t), d1, toB)
}

// retried is planned's changes on the same basis, planned again after planned was rejected.
func retried(t *testing.T) proposal {
	return planOn(t, rejected(t), d1, toB)
}

// lastPlanned is planned's changes at the last representable revision.
func lastPlanned(t *testing.T) proposal {
	return planOn(t, atRevision(active, math.MaxUint64-1)(t), d1, toB)
}

// replanned is the proposal on d2, after pub activated, that moves node-b's endpoint.
func replanned(t *testing.T) proposal {
	return planOn(t, activated(t), d2, immutable.NewSlice([]Member{drainedA, movedB}))
}

// planOn plans members on the current snapshot s and requires a change.
func planOn(t *testing.T, m *machine, s model.ImCatalogSnapshot, members immutable.Slice[Member]) proposal {
	p, changed, err := m.plan(t.Context(), viewOf(s), members)
	if err != nil || !changed {
		t.Fatalf("plan: got changed %t, err %v", changed, err)
	}
	return p
}

// withNext returns p with next owners next.
func withNext(p proposal, next owned) proposal {
	p.next = immutable.NewMap(next)
	return p
}

// withRevision returns p at revision.
func withRevision(p proposal, revision uint64) proposal {
	p.revision = revision
	return p
}

// enriched returns p with runtime sizes on its references, which persisted references do not carry.
func enriched(p proposal) proposal {
	p.basis.snapshot.parent.Size, p.basis.snapshot.proof.Size, p.basis.record.Size = 10, 20, 30
	return p
}

// withBasis returns p with basis owners owners.
func withBasis(p proposal, owners owned) proposal {
	p.basis.owners = immutable.NewMap(owners)
	return p
}

// set returns a copy of m that maps id to o.
func set(m owned, id model.TableID, o model.Owner) owned {
	m = maps.Clone(m)
	m[id] = o
	return m
}

// owning returns p over maps the caller owns and a function that overwrites them.
func owning(p proposal) (proposal, func()) {
	owners, next := p.basis.owners.Copy(), p.next.Copy()
	p.basis.owners, p.next = immutable.NewMap(owners), immutable.NewMap(next)
	return p, func() {
		for id := range owners {
			owners[id] = model.Owner{}
		}
		clear(next)
	}
}

// stateOf renders all of m's state; fmt prints maps in key order.
func stateOf(m *machine) string {
	s := fmt.Sprintf("generation %v anchor %+v active %+v revision %d activated %d", m.generation, m.anchor, m.active.Copy(),
		m.revision, m.activated)
	if m.pending != nil {
		s += " pending " + render(*m.pending)
	}
	return s
}

// render renders all of p.
func render(p proposal) string {
	return fmt.Sprintf("revision %d basis %+v record %+v owners %+v next %+v", p.revision, p.basis.snapshot, p.basis.record,
		p.basis.owners.Copy(), p.next.Copy())
}

// grant returns m's process as an owner in generation 1 at epoch.
func grant(m Member, epoch uint64) model.Owner {
	o := m.Owner
	o.Generation, o.Epoch = generation1, epoch
	return o
}

// catalogAt returns the snapshot at seq in generation 1 with the given table owners, the snapshot at seq-1 as its
// parent and each table named for its ID's last byte.
func catalogAt(seq uint64, owners owned) model.CatalogSnapshot {
	tables := map[model.TableName]model.ImTable{}
	for id, o := range owners {
		name := model.NewTableName("ns", fmt.Sprintf("t%d", id[15]))
		tables[name] = (&model.Table{Name: name, ID: id, Owner: o}).Immutable()
	}
	s := model.CatalogSnapshot{Version: 1, ID: snapshotID(seq), Sequence: seq, Generation: generation1, GenerationProof: proof1, Tables: tables}
	if seq != 0 {
		s.ParentID, s.Parent = snapshotID(seq-1), record(snapshotID(seq-1))
	}
	return s
}

// snap returns s's immutable form.
func snap(s model.CatalogSnapshot) model.ImCatalogSnapshot {
	return s.Immutable()
}

// viewOf returns a current view of s.
func viewOf(s model.ImCatalogSnapshot) catalog.View {
	id := s.GetID()
	pointer := model.CurrentPointer{Version: 1, SnapshotID: id, Snapshot: record(id), Sequence: s.GetSequence(), GenerationProof: s.GetGenerationProof()}
	return catalog.View{Pointer: pointer, Snapshot: s}
}

// record returns the reference to snapshot id's record.
func record(id model.SnapshotID) model.ObjectRef {
	return model.ObjectRef{Location: "az://account/container/catalog/snapshots/" + id.String() + ".pb", Digest: sha256.Sum256(id[:])}
}

// snapshotID returns the nth test snapshot ID.
func snapshotID(n uint64) model.SnapshotID {
	return id[model.SnapshotID](fmt.Sprintf("0000%04x-0000-4000-9000-%012x", n>>48, n&(1<<48-1)))
}

// outcome returns the transaction result that f sets.
func outcome(f func(*model.TransactionResult)) model.TransactionResult {
	var r model.TransactionResult
	f(&r)
	return r
}

// BenchmarkSparseProposal measures accepting a single changed owner against a basis of 256 active tables.
// Each iteration starts with the same immutable ownership, no pending proposal and revision zero.
func BenchmarkSparseProposal(b *testing.B) {
	ctx := b.Context()
	m, err := newMachine(ctx, generation1)
	if err != nil {
		b.Fatal(err)
	}
	s := wideAt(5, 256, grant(memberA, 0))
	if err := m.activateGeneration(ctx, s); err != nil {
		b.Fatal(err)
	}
	p, changed, err := m.plan(ctx, viewOf(s), toB)
	if err != nil || !changed || p.next.Len() != 1 {
		b.Fatal("expected one changed owner", err)
	}
	b.ReportAllocs()
	for b.Loop() {
		next := *m
		if err := next.propose(ctx, p); err != nil {
			b.Fatal(err)
		}
	}
}
