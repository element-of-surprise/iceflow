package cluster

import (
	"fmt"
	"slices"
	"sync/atomic"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
	"github.com/lni/dragonboat/v3"
	"google.golang.org/protobuf/proto"
)

// The admission tests' other processes, snapshot and classifications. node-c owns no table; [movedA] is node-a's
// process at another endpoint, and [restartedA] a new process on node-a that kept its replica ID.
var (
	memberC    = member("node-c", 3, 1, stateActive)
	movedA     = edit(memberA, func(m *Member) { m.Owner.Endpoint = "node-a:9000" })
	restartedA = edit(memberA, func(m *Member) { m.Owner.Incarnation = "0000000a-0000-4000-8000-000000000000" })

	// created is [d1]'s child in generation 1 that adds node-a's table 4 at epoch 0. A shard active from [s0] has no
	// active owner of table 4, though created is otherwise a valid current snapshot of its generation.
	created = snap(catalogAt(7, set(before, table(4), grant(memberA, 0))))

	staleOwnerDetail  = detail(errors.CatTable, errors.TypeStaleOwner, false)
	unsupportedDetail = detail(errors.CatRequest, errors.TypeUnsupportedWriteSet, true)
	// unownedDetail is [machine.owner]'s classification of a table without an active owner, which [admitter.admit]
	// keeps.
	unownedDetail = detail(errors.CatTable, errors.TypeNotFound, false)
	// movingDetail is [lineage]'s classification of a current pointer that changed while it read the anchor.
	movingDetail = detail(errors.CatConflict, errors.TypeTemporaryUnavailable, false)
	// missingDetail is [fakeCatalog]'s classification of a snapshot that is not an ancestor, which [lineage] keeps.
	missingDetail = detail(errors.CatCatalog, errors.TypeNotFound, false)
)

// TestWriteSetOrder checks that ordering a write set neither reorders the caller's IDs nor lends them to the result.
func TestWriteSetOrder(t *testing.T) {
	t.Parallel()
	a, b, c := table(1), table(2), table(3)
	writes := immutable.NewSlice([]model.TableID{c, a, b})
	got, err := writeSet(t.Context(), writes)
	if err != nil || !slices.Equal(got, []model.TableID{a, b, c}) {
		t.Fatal("incorrect canonical write set", got, err)
	}
	got[1] = model.TableID{}
	if !slices.Equal(writes.Copy(), []model.TableID{c, a, b}) {
		t.Fatal("write set changed the caller's inventory")
	}
}

// TestWriteSetCancellation verifies that interrupted admission preparation returns no IDs and leaves its input intact.
func TestWriteSetCancellation(t *testing.T) {
	t.Parallel()
	ids := make([]model.TableID, 256)
	for i := range ids {
		ids[i] = table(len(ids) - i)
	}
	original := slices.Clone(ids)
	writes := immutable.NewSlice(ids)
	tests := []struct {
		name    string
		at      int
		wantErr bool
	}{
		{"Success: uninterrupted write set", 0, false},
		{"Error: canceled before copying", 1, true},
		{"Error: canceled before sorting", 2, true},
		{"Error: canceled while validating the ordered IDs", 4, true},
		{"Error: canceled before handoff", 7, true},
	}
	for _, test := range tests {
		child, cancel := context.WithCancel(t.Context())
		ctx := &projectionCut{Context: child, cancel: cancel, left: test.at}
		got, err := writeSet(ctx, writes)
		cancel()
		if (err != nil) != test.wantErr || (got == nil) != test.wantErr || test.wantErr && !errors.Is(err, context.Canceled) ||
			!slices.Equal(ids, original) || !test.wantErr && len(got) != len(ids) {
			t.Errorf("%s: got %d IDs, err %v", test.name, len(got), err)
		}
	}
}

// BenchmarkWriteSet measures validation and canonical ordering of an interleaved table inventory without a shard read.
func BenchmarkWriteSet(b *testing.B) {
	const n = 1024
	ids := make([]model.TableID, n)
	for i := range ids {
		ids[i] = table((i * 509) % n)
	}
	writes := immutable.NewSlice(ids)
	b.ReportAllocs()
	for b.Loop() {
		got, err := writeSet(b.Context(), writes)
		if err != nil || len(got) != n {
			b.Fatal(len(got), err)
		}
	}
}

// BenchmarkWeakAdmissionBase measures local refusal of a weak pointer ETag on an otherwise matching wide base.
func BenchmarkWeakAdmissionBase(b *testing.B) {
	base := viewOf(wideAt(5, 4096, grant(memberA, 0)))
	base.ETag = `W/"1"`
	writes := immutable.NewSlice([]model.TableID{table(1)})
	var a admitter
	b.ReportAllocs()
	for b.Loop() {
		if _, err := a.admit(b.Context(), base, writes); err == nil {
			b.Fatal("accepted a weak base ETag")
		}
	}
}

// TestNewAdmitter constructs admitters from node-a's configured identity and its dependencies, none of which a
// constructor calls.
func TestNewAdmitter(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		edit    func(*admitterArgs)
		wantErr bool
	}{
		{name: "Success: every dependency and node-a's configured identity"},
		{name: "Error: the nil generation", edit: func(a *admitterArgs) { a.Generation = model.GenerationID{} }, wantErr: true},
		{name: "Error: no catalog", edit: func(a *admitterArgs) { a.Catalog = nil }, wantErr: true},
		{name: "Error: typed nil catalog", edit: func(a *admitterArgs) { a.Catalog = (*catalog.Store)(nil) }, wantErr: true},
		{name: "Error: no raft client", edit: func(a *admitterArgs) { a.Raft = nil }, wantErr: true},
		{name: "Error: routed client with typed nil host", edit: func(a *admitterArgs) { a.Raft.host = (*fakeHost)(nil) }, wantErr: true},
		{name: "Error: a raft client of another generation", edit: func(a *admitterArgs) { a.Generation = generation2 }, wantErr: true},
		{name: "Error: no local node", edit: func(a *admitterArgs) { a.Local.Node = "" }, wantErr: true},
		{name: "Error: a local node that is not UTF-8", edit: func(a *admitterArgs) { a.Local.Node = "node-\xff" }, wantErr: true},
		{name: "Error: a local endpoint that is not UTF-8", edit: func(a *admitterArgs) { a.Local.Endpoint = "node-a:\xff" }, wantErr: true},
		{
			name:    "Error: a local identity with a generation, as a table's owner has",
			edit:    func(a *admitterArgs) { a.Local.Generation = generation1 },
			wantErr: true,
		},
		{
			name:    "Error: a local identity with an epoch, as a table's owner has",
			edit:    func(a *admitterArgs) { a.Local.Epoch = 7 },
			wantErr: true,
		},
	}
	for _, test := range tests {
		h := &fakeHost{adapter: adapterOf(t, active(t))}
		f := catalogOf(s0, d1)
		args := admitterArgs{Generation: generation1, Local: localOf(memberA), Catalog: f, Raft: clientOf(t, h)}
		if test.edit != nil {
			test.edit(&args)
		}
		a, err := newAdmitter(t.Context(), args)
		if (err != nil) != test.wantErr || (a == nil) != test.wantErr {
			t.Errorf("TestNewAdmitter(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		}
		if h.reads != 0 || h.sessions != 0 || h.proposals != 0 || f.calls != 0 {
			t.Errorf("TestNewAdmitter(%s): called a dependency", test.name)
		}
	}
}

// TestAdmit admits write sets on a base the caller read from the catalog of [s0] and [d1], with the host's adapter at a
// stage of the fixture's history: node-a owns tables 1 and 2 at epochs 0 and 7 and node-b table 3 at epoch 3 until
// [pub] moves node-a's tables to node-b.
func TestAdmit(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// at is the stage the host's adapter holds; active when nil.
		at func(*testing.T) *machine
		// prior changes the catalog and host before the caller reads its base, and arrange after.
		prior, arrange func(*fakeCatalog, *fakeHost)
		// base edits the base the caller read.
		base func(*catalog.View)
		// by is the admitting process; memberA when nil.
		by     *Member
		writes []model.TableID
		call   call
		// serve is the host's answer; the adapter's Lookup when nil.
		serve func(*testing.T) (any, error)
		// cancelAfter is the lineage read after whose answer the caller cancels, or zero.
		cancelAfter int
		// want are the owners the record of a successful admission keeps.
		want owned
		// reads and calls are the admission's raft reads and catalog calls.
		reads, calls int
		// detail is the classification of the error when wantErr is set.
		detail  *pb.ErrorDetail
		wantErr bool
	}{
		{
			name:   "Success: node-a's tables at epochs 0 and 7, listed out of order, while node-b owns table 3",
			writes: []model.TableID{table(2), table(1)},
			want:   owned{table(1): grant(memberA, 0), table(2): grant(memberA, 7)},
			reads:  1,
			calls:  3,
		},
		{
			name:   "Success: one table at epoch zero",
			writes: []model.TableID{table(1)},
			want:   owned{table(1): grant(memberA, 0)},
			reads:  1,
			calls:  3,
		},
		{
			name:   "Success: a pending proposal, which leaves the active owners",
			at:     pending,
			writes: []model.TableID{table(1), table(2)},
			want:   owned{table(1): grant(memberA, 0), table(2): grant(memberA, 7)},
			reads:  1,
			calls:  3,
		},
		{
			name:   "Success: node-b's table",
			by:     &memberB,
			writes: []model.TableID{table(3)},
			want:   owned{table(3): grant(memberB, 3)},
			reads:  1,
			calls:  3,
		},
		{
			name:   "Success: node-b's tables once the publication moving node-a's to it activated",
			at:     activated,
			prior:  committed(pub),
			by:     &memberB,
			writes: []model.TableID{table(3), table(1), table(2)},
			want:   after,
			reads:  1,
			calls:  3,
		},
		{
			name:   "Success: node-a's process at another endpoint, which only routes, keeping the catalog's owners",
			by:     &movedA,
			writes: []model.TableID{table(2), table(1)},
			want:   owned{table(1): grant(memberA, 0), table(2): grant(memberA, 7)},
			reads:  1,
			calls:  3,
		},
		{
			name:   "Success: node-a's table 1 on a later snapshot of the generation that adds table 4",
			prior:  committed(created),
			writes: []model.TableID{table(1)},
			want:   owned{table(1): grant(memberA, 0)},
			reads:  1,
			calls:  3,
		},
		{name: "Error: no writes", detail: invalidDetail, wantErr: true},
		{name: "Error: the nil table", writes: []model.TableID{table(1), {}}, detail: invalidDetail, wantErr: true},
		{name: "Error: a repeated table", writes: []model.TableID{table(1), table(2), table(1)}, detail: invalidDetail, wantErr: true},
		{
			name:    "Error: a table the base does not have, as a create's",
			writes:  []model.TableID{table(1), table(9)},
			detail:  invalidDetail,
			wantErr: true,
		},
		{
			name:    "Error: a base without an ETag",
			base:    func(v *catalog.View) { v.ETag = "" },
			writes:  []model.TableID{table(1)},
			detail:  invalidDetail,
			wantErr: true,
		},
		{
			name:    "Error: a weak validator cannot identify the base pointer version",
			base:    func(v *catalog.View) { v.ETag = `W/"1"` },
			writes:  []model.TableID{table(1)},
			detail:  invalidDetail,
			wantErr: true,
		},
		{
			name:    "Error: a wildcard catalog reply cannot bracket the ancestry read",
			arrange: func(f *fakeCatalog, _ *fakeHost) { f.badTag = "*" },
			writes:  []model.TableID{table(1)},
			reads:   1, calls: 1, detail: internalDetail, wantErr: true,
		},
		{
			name:    "Error: a weak reply after the ancestry read is not a retryable pointer change",
			arrange: func(f *fakeCatalog, _ *fakeHost) { f.during = func() { f.badTag = `W/"2"` } },
			writes:  []model.TableID{table(1)},
			reads:   1, calls: 3, detail: internalDetail, wantErr: true,
		},
		{
			name:    "Error: a historical snapshot under the current pointer",
			base:    func(v *catalog.View) { v.Snapshot = s0 },
			writes:  []model.TableID{table(1)},
			detail:  invalidDetail,
			wantErr: true,
		},
		{name: "Error: no deadline", writes: []model.TableID{table(1)}, call: undated, detail: invalidDetail, wantErr: true},
		{
			name:    "Error: canceled before the call",
			writes:  []model.TableID{table(1)},
			call:    canceled,
			detail:  canceledDetail,
			wantErr: true,
		},
		{
			name:    "Error: the read times out before the deadline, which does not show a lost quorum",
			writes:  []model.TableID{table(1)},
			serve:   served(nil, dragonboat.ErrTimeout),
			reads:   1,
			detail:  unavailableDetail,
			wantErr: true,
		},
		{
			name:    "Error: the deadline passes during the read",
			writes:  []model.TableID{table(1)},
			call:    lapsing,
			serve:   served(nil, dragonboat.ErrTimeout),
			reads:   1,
			detail:  deadlineDetail,
			wantErr: true,
		},
		{
			name:   "Error: a valid state with an error",
			writes: []model.TableID{table(1)},
			serve: func(t *testing.T) (any, error) {
				return immutable.NewSlice(encoded(t, active(t))), dragonboat.ErrClusterNotReady
			},
			reads:   1,
			detail:  unavailableDetail,
			wantErr: true,
		},
		{
			name:    "Error: a state of another generation",
			writes:  []model.TableID{table(1)},
			serve:   imageOf(snapshotOf(func(t *testing.T) []byte { return encoded(t, &machine{generation: generation2}) })),
			reads:   1,
			detail:  internalDetail,
			wantErr: true,
		},
		{name: "Error: inactive ownership", at: inactive, writes: []model.TableID{table(1)}, reads: 1, detail: unreadyDetail, wantErr: true},
		{
			name: "Error: cancellation wins over an inactive shard observation", at: inactive, call: canceling,
			writes: []model.TableID{table(1)}, reads: 1, detail: canceledDetail, wantErr: true,
		},
		{
			name:    "Error: a current catalog of a successor generation",
			prior:   regenerated(generation2, proof2),
			writes:  []model.TableID{table(1)},
			reads:   1,
			calls:   3,
			detail:  refusedDetail,
			wantErr: true,
		},
		{
			name:  "Error: a bracketed head cannot precede the observed anchor",
			prior: committed(snap(catalogAt(4, before))), writes: []model.TableID{table(1)},
			reads: 1, calls: 3, detail: refusedDetail, wantErr: true,
		},
		{
			name: "Error: a bracketed next sequence names an unrelated parent",
			prior: committed(snap(edit(catalogAt(6, before), func(s *model.CatalogSnapshot) {
				s.ParentID, s.Parent = snapshotID(99), record(snapshotID(99))
			}))), writes: []model.TableID{table(1)},
			reads: 1, calls: 3, detail: refusedDetail, wantErr: true,
		},
		{
			name:  "Error: even a remote owner cannot redirect from a head that skips a direct-parent sequence",
			prior: committed(d1.SetSequence(7)), writes: []model.TableID{table(3)},
			reads: 1, calls: 3, detail: refusedDetail, wantErr: true,
		},
		{
			name: "Error: a later head sharing the anchor's parent cannot redirect a remote write",
			prior: committed(snap(edit(catalogAt(7, before), func(s *model.CatalogSnapshot) {
				s.ParentID, s.Parent = s0.GetParentID(), s0.GetParent()
			}))), writes: []model.TableID{table(3)},
			reads: 1, calls: 3, detail: refusedDetail, wantErr: true,
		},
		{
			name: "Error: different parent IDs at the same immutable location cannot support a redirect",
			prior: committed(snap(edit(catalogAt(7, before), func(s *model.CatalogSnapshot) {
				s.Parent.Location = s0.GetParent().Location
			}))), writes: []model.TableID{table(3)},
			reads: 1, calls: 3, detail: refusedDetail, wantErr: true,
		},
		{
			name:    "Error: a current catalog with another generation record",
			prior:   regenerated(generation1, proof2),
			writes:  []model.TableID{table(1)},
			reads:   1,
			calls:   3,
			detail:  refusedDetail,
			wantErr: true,
		},
		{
			name:    "Error: a base the catalog has since replaced, which is not rebased",
			arrange: committed(later),
			writes:  []model.TableID{table(1)},
			reads:   1,
			calls:   3,
			detail:  refusedDetail,
			wantErr: true,
		},
		{
			name:    "Error: the anchor is not in the catalog's ancestry",
			arrange: func(f *fakeCatalog, _ *fakeHost) { delete(f.chain, s0.GetID()) },
			writes:  []model.TableID{table(1)},
			reads:   1,
			calls:   2,
			detail:  missingDetail,
			wantErr: true,
		},
		{
			name:    "Success: a repeated pointer read lacks optional object lengths",
			arrange: func(f *fakeCatalog, _ *fakeHost) { f.during = func() { f.omitSizes = true } },
			writes:  []model.TableID{table(1)}, want: owned{table(1): grant(memberA, 0)}, reads: 1, calls: 3,
		},
		{
			name:    "Error: one strong ETag identifies different catalog heads across the ancestry read",
			arrange: func(f *fakeCatalog, _ *fakeHost) { f.during = func() { f.current = s0.GetID() } },
			writes:  []model.TableID{table(1)}, reads: 1, calls: 3, detail: internalDetail, wantErr: true,
		},
		{
			name:    "Error: the current pointer moves while the lineage is read",
			arrange: func(f *fakeCatalog, _ *fakeHost) { f.during = func() { f.add(later) } },
			writes:  []model.TableID{table(1)},
			reads:   1,
			calls:   3,
			detail:  movingDetail,
			wantErr: true,
		},
		{
			name:    "Error: cancellation after the Raft read prevents any catalog lookup",
			writes:  []model.TableID{table(1)},
			call:    canceling,
			reads:   1,
			calls:   0,
			detail:  canceledDetail,
			wantErr: true,
		},
		{
			name: "Error: cancellation discards a weak head ETag before the ancestor lookup", writes: []model.TableID{table(1)},
			arrange:     func(f *fakeCatalog, _ *fakeHost) { f.badTag = `W/"1"` },
			cancelAfter: 1, reads: 1, calls: 1, detail: canceledDetail, wantErr: true,
		},
		{
			name: "Error: cancellation discards a mismatched anchor before the second head read", writes: []model.TableID{table(1)},
			arrange:     func(f *fakeCatalog, _ *fakeHost) { f.chain[s0.GetID()] = d1 },
			cancelAfter: 2, reads: 1, calls: 2, detail: canceledDetail, wantErr: true,
		},
		{
			name:        "Error: the caller cancels as a moved pointer arrives on the final read",
			arrange:     func(f *fakeCatalog, _ *fakeHost) { f.during = func() { f.etag++ } },
			writes:      []model.TableID{table(1)},
			cancelAfter: 3,
			reads:       1,
			calls:       3,
			detail:      canceledDetail,
			wantErr:     true,
		},
		{
			name:    "Error: a published owner the machine has not activated",
			at:      pending,
			prior:   committed(pub),
			by:      &memberB,
			writes:  []model.TableID{table(1)},
			reads:   1,
			calls:   3,
			detail:  staleOwnerDetail,
			wantErr: true,
		},
		{
			name:    "Error: table 4, created in the generation after the anchor, which has no active owner",
			prior:   committed(created),
			writes:  []model.TableID{table(4)},
			reads:   1,
			calls:   3,
			detail:  unownedDetail,
			wantErr: true,
		},
		{
			name:    "Error: writes of node-a's and node-b's tables",
			writes:  []model.TableID{table(1), table(3)},
			reads:   1,
			calls:   3,
			detail:  unsupportedDetail,
			wantErr: true,
		},
		{
			name:    "Error: a cross-owner write set from a process owning none of it, which is not redirected",
			by:      &memberC,
			writes:  []model.TableID{table(3), table(1)},
			reads:   1,
			calls:   3,
			detail:  unsupportedDetail,
			wantErr: true,
		},
		{
			name:    "Error: node-b's writes of node-a's tables, redirected naming the first",
			by:      &memberB,
			writes:  []model.TableID{table(2), table(1)},
			reads:   1,
			calls:   3,
			detail:  redirected(psIdent(model.NewTableName("ns", "t1")), grant(memberA, 0)),
			wantErr: true,
		},
		{
			name:    "Error: node-a's write of node-b's table",
			writes:  []model.TableID{table(3)},
			reads:   1,
			calls:   3,
			detail:  redirected(psIdent(model.NewTableName("ns", "t3")), grant(memberB, 3)),
			wantErr: true,
		},
		{
			name:    "Error: node-a's writes once its tables moved",
			at:      activated,
			prior:   committed(pub),
			writes:  []model.TableID{table(2), table(1)},
			reads:   1,
			calls:   3,
			detail:  redirected(psIdent(model.NewTableName("ns", "t1")), grant(memberB, 1)),
			wantErr: true,
		},
		{
			name:    "Error: a new process on node-a",
			by:      &restartedA,
			writes:  []model.TableID{table(1)},
			reads:   1,
			calls:   3,
			detail:  redirected(psIdent(model.NewTableName("ns", "t1")), grant(memberA, 0)),
			wantErr: true,
		},
	}
	for _, test := range tests {
		at := active
		if test.at != nil {
			at = test.at
		}
		h := &fakeHost{adapter: adapterOf(t, at(t))}
		if test.serve != nil {
			v, err := test.serve(t)
			h.serve = func() (any, error) { return v, err }
		}
		f := catalogOf(s0, d1)
		if test.prior != nil {
			test.prior(f, h)
		}
		base, err := f.Current(t.Context())
		if err != nil {
			t.Fatalf("TestAdmit(%s): Current: %v", test.name, err)
		}
		if test.base != nil {
			test.base(&base)
		}
		if test.arrange != nil {
			test.arrange(f, h)
		}
		by := memberA
		if test.by != nil {
			by = *test.by
		}
		ctx, cancel := contextOf(t, test.call)
		h.prepare(test.call, cancel)
		var c ownershipReader = f
		if test.cancelAfter != 0 {
			c = &hookedCatalog{fakeCatalog: f, n: test.cancelAfter, hook: cancel}
		}
		a, calls := admitterOf(t, by, c, clientOf(t, h)), f.calls
		got, err := a.admit(ctx, base, immutable.NewSlice(test.writes))
		cancel()
		want := admitted(admission{})
		if !test.wantErr {
			want = recorded(t, base, test.want)
		}
		switch {
		case (err != nil) != test.wantErr:
			t.Errorf("TestAdmit(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		// errors.Details gives the Category, Type, permanence and redirect that errors.ToStatus would send for err; no
		// server or Manager calls the admitter.
		case err != nil && !proto.Equal(errors.Details(err), test.detail):
			t.Errorf("TestAdmit(%s): got %v (%v), want %v", test.name, errors.Details(err), err, test.detail)
		case admitted(got) != want:
			t.Errorf("TestAdmit(%s): got record %s, want %s", test.name, admitted(got), want)
		}
		// One read with the caller's own context, or none, and never a proposal.
		if h.reads != test.reads || h.sessions != 0 || h.proposals != 0 || h.misrouted || h.reads != 0 && h.ctx != ctx {
			t.Errorf("TestAdmit(%s): got %d reads, %d sessions and %d proposals, misrouted %t, want %d reads with the caller's context",
				test.name, h.reads, h.sessions, h.proposals, h.misrouted, test.reads)
		}
		if n := f.calls - calls; n != test.calls {
			t.Errorf("TestAdmit(%s): got %d catalog calls, want %d", test.name, n, test.calls)
		}
	}
}

// TestRecheck admits node-a's writes of tables 2 and 1 on [d1] with the host's adapter active from [s0], then changes
// the catalog and the shard as schedules of the fixture's published history do and rechecks the record with a fresh
// [admitter] and context. The two rows "under the admitted pointer" are deliberately not such history: as [handedOver]
// says, the shard alone activates moves that the catalog never published and only [fakeCatalog.At] finds, as no
// [catalog.Store]'s would, so that they isolate [admitter.recheck]'s per-table active-owner check. With an actual
// [catalog.Store] each move is published first, and [admitter.recheck] refuses it at the base, as the rows of the
// published moves show. The admission's context is canceled and its write slice cleared before the recheck, neither of
// which may change the record. A recheck refreshes nothing: where a schedule leaves a new admission possible, it must
// be made. Two fixture schedules change only the pointer ETag, before or during the recheck's lineage read,
// to distinguish a stale admission from an unstable observation even when every owner and epoch still matches.
func TestRecheck(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// arrange changes the catalog and host after the admission.
		arrange func(*fakeCatalog, *fakeHost)
		// record edits the record the recheck is given.
		record func(*admission)
		// by is the rechecking process; memberA when nil.
		by          *Member
		call        call
		cancelAfter int
		// again, when set, are the owners of a new admission of tables 1 and 2 on the then current catalog by
		// againBy, or memberA when nil.
		again   owned
		againBy *Member
		// reads and calls are the recheck's raft reads and catalog calls.
		reads, calls int
		detail       *pb.ErrorDetail
		wantErr      bool
	}{
		{name: "Success: an unchanged catalog and shard", reads: 1, calls: 3},
		{name: "Success: node-a's record rechecked by its process at another endpoint, which only routes", by: &movedA, reads: 1, calls: 3},
		{name: "Success: a pending proposal, which leaves the active owners", arrange: holding(t, pending), reads: 1, calls: 3},
		{
			name:    "Error: a stable replacement ETag invalidates the admitted base despite identical owners and snapshot",
			arrange: func(f *fakeCatalog, _ *fakeHost) { f.etag++ },
			again:   owned{table(1): grant(memberA, 0), table(2): grant(memberA, 7)},
			reads:   1, calls: 3, detail: refusedDetail, wantErr: true,
		},
		{
			name: "Error: a replacement ETag between head reads makes this observation unstable",
			arrange: func(f *fakeCatalog, _ *fakeHost) {
				f.during = func() {
					f.etag++
					f.during = nil
				}
			},
			again: owned{table(1): grant(memberA, 0), table(2): grant(memberA, 7)},
			reads: 1, calls: 3, detail: movingDetail, wantErr: true,
		},
		{
			name: "Error: owners still match but the admitted head now precedes the shard anchor",
			arrange: func(f *fakeCatalog, h *fakeHost) {
				f.chain[later.GetID()] = later
				h.adapter = adapterOf(t, activeFrom(later)(t))
			},
			reads: 1, calls: 3, detail: refusedDetail, wantErr: true,
		},
		{
			name:    "Error: a data commit after the base, which is not rebased, though a new admission on it succeeds",
			arrange: committed(later),
			again:   owned{table(1): grant(memberA, 0), table(2): grant(memberA, 7)},
			reads:   1,
			calls:   3,
			detail:  refusedDetail,
			wantErr: true,
		},
		{
			name:    "Error: the publication moving node-a's tables, before the machine activates it",
			arrange: holding(t, pending, pub),
			reads:   1,
			calls:   3,
			detail:  refusedDetail,
			wantErr: true,
		},
		{
			name:    "Error: the activated publication moving node-a's tables, on which node-b's new admission succeeds",
			arrange: holding(t, activated, pub),
			again:   owned{table(1): grant(memberB, 1), table(2): grant(memberB, 8)},
			againBy: &memberB,
			reads:   1,
			calls:   3,
			detail:  refusedDetail,
			wantErr: true,
		},
		{
			name:    "Error: a current catalog of a successor generation",
			arrange: regenerated(generation2, proof2),
			reads:   1,
			calls:   3,
			detail:  refusedDetail,
			wantErr: true,
		},
		{
			name:    "Error: a current catalog with another generation record",
			arrange: regenerated(generation1, proof2),
			reads:   1,
			calls:   3,
			detail:  refusedDetail,
			wantErr: true,
		},
		{
			name:    "Error: the current pointer moves while the lineage is read",
			arrange: func(f *fakeCatalog, _ *fakeHost) { f.during = func() { f.add(later) } },
			reads:   1,
			calls:   3,
			detail:  movingDetail,
			wantErr: true,
		},
		{
			name:    "Error: table 2 alone moved to node-a's process at another endpoint, under the admitted pointer",
			arrange: handedOver(t, false, grant(movedA, 8)),
			reads:   1,
			calls:   3,
			detail:  staleOwnerDetail,
			wantErr: true,
		},
		{
			name:    "Error: table 2 alone moved to node-b and back to node-a, under the admitted pointer",
			arrange: handedOver(t, false, grant(memberB, 8), grant(memberA, 9)),
			reads:   1,
			calls:   3,
			detail:  staleOwnerDetail,
			wantErr: true,
		},
		{
			name:    "Error: the published move of table 2 alone to another endpoint, on which a new admission succeeds",
			arrange: handedOver(t, true, grant(movedA, 8)),
			again:   owned{table(1): grant(memberA, 0), table(2): grant(movedA, 8)},
			reads:   1,
			calls:   3,
			detail:  refusedDetail,
			wantErr: true,
		},
		{
			name:    "Error: the published moves of table 2 alone to node-b and back to node-a, on which a new admission succeeds",
			arrange: handedOver(t, true, grant(memberB, 8), grant(memberA, 9)),
			again:   owned{table(1): grant(memberA, 0), table(2): grant(memberA, 9)},
			reads:   1,
			calls:   3,
			detail:  refusedDetail,
			wantErr: true,
		},
		{
			name:    "Error: the read times out before the deadline, which does not show a lost quorum",
			arrange: func(_ *fakeCatalog, h *fakeHost) { h.serve = func() (any, error) { return nil, dragonboat.ErrTimeout } },
			reads:   1,
			detail:  unavailableDetail,
			wantErr: true,
		},
		{name: "Error: no deadline", call: undated, detail: invalidDetail, wantErr: true},
		{name: "Error: canceled before the call", call: canceled, detail: canceledDetail, wantErr: true},
		{
			name:        "Error: the caller cancels once the catalog's final answer arrives",
			cancelAfter: 3,
			reads:       1,
			calls:       3,
			detail:      canceledDetail,
			wantErr:     true,
		},
		{name: "Error: the zero record", record: func(r *admission) { *r = admission{} }, detail: invalidDetail, wantErr: true},
		{
			name:    "Error: a record of another generation",
			record:  func(r *admission) { r.base.generation = generation2 },
			detail:  invalidDetail,
			wantErr: true,
		},
		{
			name:    "Error: a record whose base snapshot is its own parent",
			record:  func(r *admission) { r.base.parentID = r.base.id },
			detail:  invalidDetail,
			wantErr: true,
		},
		{
			name:    "Error: a record without its base pointer's reference to the base's record",
			record:  func(r *admission) { r.record.Location = "" },
			detail:  invalidDetail,
			wantErr: true,
		},
		{name: "Error: a record without an ETag", record: func(r *admission) { r.etag = "" }, detail: invalidDetail, wantErr: true},
		{name: "Error: wildcard cannot identify the recorded pointer version", record: func(r *admission) { r.etag = "*" }, detail: invalidDetail, wantErr: true},
		{
			name:    "Error: a record without owners",
			record:  func(r *admission) { r.owners = immutable.Map[model.TableID, model.Owner]{} },
			detail:  invalidDetail,
			wantErr: true,
		},
		{
			name: "Error: a record whose owner of table 2 alone is of another generation, though node-a's process",
			record: func(r *admission) {
				o := grant(memberA, 7)
				o.Generation = generation2
				r.owners = immutable.NewMap(owned{table(1): grant(memberA, 0), table(2): o})
			},
			detail:  invalidDetail,
			wantErr: true,
		},
		{name: "Error: node-a's record rechecked by node-b", by: &memberB, detail: invalidDetail, wantErr: true},
		{
			name:    "Error: node-a's record rechecked by a new process on node-a, only its incarnation differing",
			by:      &restartedA,
			detail:  invalidDetail,
			wantErr: true,
		},
		{
			name: "Error: a record with another epoch of table 2",
			record: func(r *admission) {
				r.owners = immutable.NewMap(owned{table(1): grant(memberA, 0), table(2): grant(memberA, 8)})
			},
			reads:   1,
			calls:   3,
			detail:  refusedDetail,
			wantErr: true,
		},
	}
	for _, test := range tests {
		h := &fakeHost{adapter: adapterOf(t, active(t))}
		f := catalogOf(s0, d1)
		base, err := f.Current(t.Context())
		if err != nil {
			t.Fatalf("TestRecheck(%s): Current: %v", test.name, err)
		}
		writes := []model.TableID{table(2), table(1)}
		want := recorded(t, base, owned{table(1): grant(memberA, 0), table(2): grant(memberA, 7)})
		ctx, cancel := contextOf(t, dated)
		r, err := admitterOf(t, memberA, f, clientOf(t, h)).admit(ctx, base, immutable.NewSlice(writes))
		cancel()
		clear(writes)
		if err != nil || admitted(r) != want {
			t.Errorf("TestRecheck(%s): admit: got record %s, %v, want %s", test.name, admitted(r), err, want)
			continue
		}

		if test.arrange != nil {
			test.arrange(f, h)
		}
		checked := r
		if test.record != nil {
			test.record(&checked)
		}
		by := memberA
		if test.by != nil {
			by = *test.by
		}
		ctx, cancel = contextOf(t, test.call)
		h.prepare(test.call, cancel)
		var c ownershipReader = f
		if test.cancelAfter != 0 {
			c = &hookedCatalog{fakeCatalog: f, n: test.cancelAfter, hook: cancel}
		}
		a, reads, calls := admitterOf(t, by, c, clientOf(t, h)), h.reads, f.calls
		err = a.recheck(ctx, checked)
		cancel()
		switch {
		case (err != nil) != test.wantErr:
			t.Errorf("TestRecheck(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		// errors.Details gives the classification that errors.ToStatus would send for err; no server or Manager calls
		// the admitter.
		case err != nil && !proto.Equal(errors.Details(err), test.detail):
			t.Errorf("TestRecheck(%s): got %v (%v), want %v", test.name, errors.Details(err), err, test.detail)
		}
		if admitted(r) != want {
			t.Errorf("TestRecheck(%s): the record changed to %s", test.name, admitted(r))
		}
		// One read with the recheck's own context, or none, and never a proposal.
		if n := h.reads - reads; n != test.reads || h.sessions != 0 || h.proposals != 0 || h.misrouted || n != 0 && h.ctx != ctx {
			t.Errorf("TestRecheck(%s): got %d reads, %d sessions and %d proposals, misrouted %t, want %d reads with the recheck's context",
				test.name, n, h.sessions, h.proposals, h.misrouted, test.reads)
		}
		if n := f.calls - calls; n != test.calls {
			t.Errorf("TestRecheck(%s): got %d catalog calls, want %d", test.name, n, test.calls)
		}

		if test.again == nil {
			continue
		}
		by = memberA
		if test.againBy != nil {
			by = *test.againBy
		}
		current, err := f.Current(t.Context())
		if err != nil {
			t.Fatalf("TestRecheck(%s): Current: %v", test.name, err)
		}
		ctx, cancel = contextOf(t, dated)
		h.prepare(dated, cancel)
		got, err := admitterOf(t, by, f, clientOf(t, h)).admit(ctx, current, immutable.NewSlice([]model.TableID{table(1), table(2)}))
		cancel()
		if want := recorded(t, current, test.again); err != nil || admitted(got) != want {
			t.Errorf("TestRecheck(%s): the new admission: got record %s, %v, want %s", test.name, admitted(got), err, want)
		}
	}
}

// TestAdmitConcurrent admits and rechecks node-a's writes from concurrent callers of one [admitter], which share it,
// the catalog and the shard but no per-call state. Each caller's record is the same, and the host and the catalog count
// one shard read and three catalog calls for each admission and recheck, so none reused another call's read. The
// callers are not made to overlap, so it does not show that overlapping calls are never coalesced.
func TestAdmitConcurrent(t *testing.T) {
	t.Parallel()

	const callers = 8
	h := &countedHost{lockedHost: &lockedHost{adapter: adapterOf(t, active(t))}}
	f := catalogOf(s0, d1)
	base, err := f.Current(t.Context())
	if err != nil {
		t.Fatalf("TestAdmitConcurrent: Current: %v", err)
	}
	r, err := newRaftClient(t.Context(), h, hostShard, generation1)
	if err != nil {
		t.Fatalf("TestAdmitConcurrent: newRaftClient: %v", err)
	}
	a := admitterOf(t, memberA, f, r)
	writes := immutable.NewSlice([]model.TableID{table(2), table(1)})
	records := make([]string, callers)
	errs := make([]error, callers)
	g := context.Pool(t.Context()).Group()
	for i := range callers {
		g.Go(t.Context(), func(context.Context) error {
			ctx, cancel := contextOf(t, dated)
			defer cancel()
			r, err := a.admit(ctx, base, writes)
			if err == nil {
				err = a.recheck(ctx, r)
			}
			records[i], errs[i] = admitted(r), err
			return nil
		})
	}
	if err := g.Wait(t.Context()); err != nil {
		t.Fatalf("TestAdmitConcurrent: %v", err)
	}
	want := recorded(t, base, owned{table(1): grant(memberA, 0), table(2): grant(memberA, 7)})
	for i := range callers {
		if errs[i] != nil || records[i] != want {
			t.Errorf("TestAdmitConcurrent: caller %d: got record %s, %v, want %s", i, records[i], errs[i], want)
		}
	}
	// The caller's base read, then three lineage calls for each admission and each recheck.
	if want := 1 + 2*3*callers; f.calls != want {
		t.Errorf("TestAdmitConcurrent: got %d catalog calls, want %d", f.calls, want)
	}
	// One shard read for each admission and each recheck.
	if want := int64(2 * callers); h.reads.Load() != want {
		t.Errorf("TestAdmitConcurrent: got %d shard reads, want %d", h.reads.Load(), want)
	}
}

// TestAdmissionStore composes the [admitter] with the real [raftClient] and [stateMachine] through [lockedHost] and the
// real [catalog.Store] over the strict fixture of publication_store_fixture_test.go. node-a, which owns both tables of
// the recovered generation, admits and rechecks writes of both while node-b is redirected to it. Once a [publisher]
// moves both tables to node-b and activates the move, node-a's record fails its recheck, node-b admits and rechecks on
// the new current catalog, node-a is redirected to node-b, and node-b cannot admit on the old base.
func TestAdmissionStore(t *testing.T) {
	t.Parallel()

	r := newPSRun(t)
	members := r.e.members[r.generation]
	nodeA, nodeB := psOwner(members[0], model.GenerationID{}, 0), psOwner(members[1], model.GenerationID{}, 0)
	by := func(local model.Owner) *admitter {
		a, err := newAdmitter(t.Context(), admitterArgs{Generation: r.generation, Local: local, Catalog: r.catalog, Raft: r.client()})
		if err != nil {
			t.Fatalf("TestAdmissionStore: newAdmitter: %v", err)
		}
		return a
	}
	ctx, cancel := contextOf(t, dated)
	defer cancel()

	base, err := r.catalog.Current(ctx)
	if err != nil {
		t.Fatalf("TestAdmissionStore: Current: %v", err)
	}
	orders, ok := base.Snapshot.GetTables().Get(psOrders)
	if !ok {
		t.Fatalf("TestAdmissionStore: the base has no table %s", psOrders)
	}
	var ids []model.TableID
	for _, tb := range base.Snapshot.GetTables().All() {
		ids = append(ids, tb.GetID())
	}
	writes, one := immutable.NewSlice(ids), immutable.NewSlice([]model.TableID{orders.GetID()})

	owners := evidenceFor(t, base.Snapshot).owners.Copy()
	held, err := by(nodeA).admit(ctx, base, writes)
	if want := recorded(t, base, owners); err != nil || admitted(held) != want {
		t.Fatalf("TestAdmissionStore: node-a's admission: got record %s, %v, want %s", admitted(held), err, want)
	}
	// A client re-sends node-b's write to the owner that errors.Details(err).GetRedirect() names, at its epoch.
	_, err = by(nodeB).admit(ctx, base, one)
	if want := redirected(psIdent(psOrders), owners[orders.GetID()]); !proto.Equal(errors.Details(err), want) {
		t.Errorf("TestAdmissionStore: node-b's admission: got %v (%v), want %v", errors.Details(err), err, want)
	}
	if err := by(nodeA).recheck(ctx, held); err != nil {
		t.Errorf("TestAdmissionStore: node-a's recheck: %v", err)
	}

	if got, err := r.step(r.publisher()); err != nil || got != stepActivated {
		t.Fatalf("TestAdmissionStore: step: got %d, %v, want an activation", got, err)
	}
	// errors.ToStatus sends the permanent refusal; the old record is not refreshed onto the publication.
	if err := by(nodeA).recheck(ctx, held); !proto.Equal(errors.Details(err), refusedDetail) {
		t.Errorf("TestAdmissionStore: node-a's recheck after the move: got %v (%v), want %v", errors.Details(err), err, refusedDetail)
	}
	current, err := r.catalog.Current(ctx)
	if err != nil {
		t.Fatalf("TestAdmissionStore: Current: %v", err)
	}
	moved, err := by(nodeB).admit(ctx, current, writes)
	if want := recorded(t, current, r.next.Copy()); err != nil || admitted(moved) != want {
		t.Errorf("TestAdmissionStore: node-b's admission after the move: got record %s, %v, want %s", admitted(moved), err, want)
	}
	if err := by(nodeB).recheck(ctx, moved); err != nil {
		t.Errorf("TestAdmissionStore: node-b's recheck: %v", err)
	}
	_, err = by(nodeA).admit(ctx, current, one)
	if want := redirected(psIdent(psOrders), r.next.Copy()[orders.GetID()]); !proto.Equal(errors.Details(err), want) {
		t.Errorf("TestAdmissionStore: node-a's admission after the move: got %v (%v), want %v", errors.Details(err), err, want)
	}
	if _, err := by(nodeB).admit(ctx, base, writes); !proto.Equal(errors.Details(err), refusedDetail) {
		t.Errorf("TestAdmissionStore: node-b's admission on the old base: got %v (%v), want %v", errors.Details(err), err, refusedDetail)
	}
}

// localOf returns m's process as its configured identity, whose generation and epoch are zero.
func localOf(m Member) model.Owner {
	o := m.Owner
	o.Generation, o.Epoch = model.GenerationID{}, 0
	return o
}

// admitterOf returns an [admitter] of generation 1 for m's process over c and r.
func admitterOf(t *testing.T, m Member, c ownershipReader, r *raftClient) *admitter {
	a, err := newAdmitter(t.Context(), admitterArgs{Generation: generation1, Local: localOf(m), Catalog: c, Raft: r})
	if err != nil {
		t.Fatalf("newAdmitter: %v", err)
	}
	return a
}

// admitted renders all of r; [fmt] prints maps in key order.
func admitted(r admission) string {
	return fmt.Sprintf("base %+v record %+v etag %s owners %+v", r.base, r.record, r.etag, r.owners.Copy())
}

// recorded renders the record of an admission on base that keeps owners: base's snapshot, the
// [model.ObjectRef.Location] and [model.ObjectRef.Digest] of its pointer's reference to the snapshot's record, and its
// ETag.
func recorded(t *testing.T, base catalog.View, owners owned) string {
	ref := model.ObjectRef{Location: base.Pointer.Snapshot.Location, Digest: base.Pointer.Snapshot.Digest}
	return admitted(admission{base: evidenceFor(t, base.Snapshot).snapshot, record: ref, etag: base.ETag, owners: immutable.NewMap(owners)})
}

// redirected returns the classification of a write redirect to o as the owner of table, whose [pb.ErrorDetail.Redirect]
// a client routes by.
func redirected(table *pb.TableIdentifier, o model.Owner) *pb.ErrorDetail {
	d := detail(errors.CatTable, errors.TypeWriteRedirect, true)
	d.Redirect = &pb.WriteRedirect{Table: table, Owner: &pb.Owner{
		NodeId: string(o.Node), ProcessIncarnation: o.Incarnation, ReplicaId: o.ReplicaID, Endpoint: o.Endpoint,
		Generation: o.Generation.String(), Epoch: o.Epoch,
	}}
	return d
}

// holding returns an arrangement whose host holds stage's machine and whose catalog then commits snapshots in turn.
func holding(t *testing.T, stage func(*testing.T) *machine, snapshots ...model.ImCatalogSnapshot) func(*fakeCatalog, *fakeHost) {
	return func(f *fakeCatalog, h *fakeHost) {
		h.adapter = adapterOf(t, stage(t))
		for _, s := range snapshots {
			f.add(s)
		}
	}
}

// handedOver returns an arrangement whose host holds a machine active from [s0] that then moved table 2 alone, from
// [d1], to each of owners in turn, activating each move's publication. With publish the last publication becomes the
// catalog's current snapshot. Without it the catalog keeps its current pointer, and only its [fakeCatalog.At] finds the
// publications, as no [catalog.Store]'s would, so that the shard alone records the moves.
func handedOver(t *testing.T, publish bool, owners ...model.Owner) func(*fakeCatalog, *fakeHost) {
	return func(f *fakeCatalog, h *fakeHost) {
		m, s := active(t), d1
		for _, o := range owners {
			ev := evidenceFor(t, s)
			p := proposal{revision: m.revision + 1, basis: basis{evidence: ev, record: record(s.GetID())}, next: immutable.NewMap(owned{table(2): o})}
			if err := m.propose(t.Context(), p); err != nil {
				t.Fatalf("propose: %v", err)
			}
			s = snap(catalogAt(s.GetSequence()+1, set(ev.owners.Copy(), table(2), o)))
			if err := m.activatePending(t.Context(), p, s); err != nil {
				t.Fatalf("activatePending: %v", err)
			}
			f.chain[s.GetID()] = s
		}
		if publish {
			f.add(s)
		}
		h.adapter = adapterOf(t, m)
	}
}

// hookedCatalog runs hook after its nth lineage read, as a caller canceling just as that answer arrives.
type hookedCatalog struct {
	*fakeCatalog
	n    int
	hook func()
}

// Current implements [ownershipReader].
func (c *hookedCatalog) Current(ctx context.Context) (catalog.View, error) {
	v, err := c.fakeCatalog.Current(ctx)
	c.answered()
	return v, err
}

// At implements [ownershipReader] and counts the anchor lookup as one read.
func (c *hookedCatalog) At(ctx context.Context, id model.SnapshotID) (model.ImCatalogSnapshot, error) {
	v, err := c.fakeCatalog.At(ctx, id)
	c.answered()
	return v, err
}

// answered triggers the scheduled cancellation once, before the answer is returned.
func (c *hookedCatalog) answered() {
	if c.n--; c.n == 0 {
		c.hook()
	}
}

// countedHost is a [lockedHost] that counts the reads concurrent clients make through it.
type countedHost struct {
	*lockedHost
	reads atomic.Int64
}

// SyncRead implements [raftHost], counting the read before [lockedHost.SyncRead] answers it.
func (h *countedHost) SyncRead(ctx context.Context, shard uint64, query any) (any, error) {
	h.reads.Add(1)
	return h.lockedHost.SyncRead(ctx, shard, query)
}
