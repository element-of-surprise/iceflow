package catalog_test

// Native public-Pin regressions for the history retention window (S/history-frontier-opus). They run unchanged
// against the pinned pin-api runtime (history.go b134dd2b) and the two-frontier prototype. Rows marked RED fail on the
// pinned runtime; every other row is a control that passes on both. They assert only expiries that the process's own
// verified observations make certain and retentions of roots still inside their window; rows in between are
// implementation latitude and are not asserted. None of them is conformance or runtime acceptance.

import (
	"testing"
	"time"
	"uuid"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// hfHistory is the history retention window of every process these tests open.
const hfHistory = 5 * time.Minute

// hfSnapshot is a published snapshot of a test chain.
type hfSnapshot struct {
	id  model.SnapshotID
	obj genesisObject
}

// hfChain is a chain of published snapshots from e's genesis; chain[i] is at sequence i.
type hfChain []hfSnapshot

func newHFChain(e *rtEnv, g genesisGraph) hfChain {
	return hfChain{{id: modelID(e.t, model.ParseSnapshotID, g.SnapshotID), obj: g.Snapshot}}
}

// append stores a published child of the chain's last snapshot, committed logically now, and moves the current
// pointer to it. Like rtEnv.child, its transaction, request and proposal digests are fresh values no preimage hashes to.
func (c *hfChain) append(e *rtEnv) {
	e.t.Helper()
	parent := (*c)[len(*c)-1]
	sequence := uint64(len(*c))
	sid := model.SnapshotID(uuid.New())
	id := sid.String()
	tx, request, proposal := sha([]byte(uuid.New().String())), sha([]byte(uuid.New().String())), sha([]byte(uuid.New().String()))
	generation := e.genesis.GenObject.ref()
	snapshot := e.genesis.encode(e.t, "catalog/snapshots/"+id+".pb", &storage.SnapshotRecord{
		FormatVersion: 1, Snapshot: &storage.SnapshotRecord_Published{Published: &storage.PublishedSnapshot{
			Body: &storage.SnapshotBody{
				SnapshotId: id, ParentSnapshotId: parent.id.String(), ParentSnapshotLocation: parent.obj.Location,
				ParentSnapshotSha256: parent.obj.Sha256, Sequence: sequence,
				CommittedAt: timestamppb.New(e.fb.clock.Now().Truncate(time.Second)), TransactionId: tx, AttemptId: 1,
				RequestDigest: request, ClusterGeneration: e.genesis.Gen.Generation, GenerationRecord: generation,
			},
			ProposalDigest: proposal,
		}},
	}, false)
	pointer := e.genesis.encode(e.t, rtPointer, &storage.CurrentRecord{
		FormatVersion: 1, Pointer: &storage.CurrentRecord_Published{Published: &storage.PublishedPointer{
			Body: &storage.PointerBody{
				SnapshotId: id, SnapshotLocation: snapshot.Location, Sequence: sequence, TransactionId: tx, AttemptId: 1,
				RequestDigest: request, GenerationRecord: generation,
			},
			SnapshotSha256: snapshot.Sha256, ProposalDigest: proposal,
		}},
	}, true)
	e.fb.seed(snapshot.Rel, snapshot.Raw)
	e.fb.seed(pointer.Rel, pointer.Raw)
	*c = append(*c, hfSnapshot{id: sid, obj: snapshot})
}

// observe has p read the current catalog, which must be the chain's last snapshot.
func (c hfChain) observe(t *testing.T, p rtProcess) {
	t.Helper()
	v, err := p.s.Current(t.Context())
	if want := c[len(c)-1].id; err != nil || v.Snapshot.GetID() != want {
		t.Fatalf("Current: got %s, %v, want %s", v.Snapshot.GetID(), err, want)
	}
}

// hfPin pins a cursor of root through p and checks it is expired or registered at root.
func hfPin(t *testing.T, e *rtEnv, p rtProcess, name string, root model.SnapshotID, args catalog.PinArgs, wantErr bool) {
	t.Helper()
	pinned, err := p.s.Pin(t.Context(), args)
	hfCheckPin(t, e, name, root, pinned, err, wantErr)
}

func hfCheckPin(t *testing.T, e *rtEnv, name string, root model.SnapshotID, pinned catalog.Pinned, err error, wantErr bool) {
	t.Helper()
	if msg := rtCheckErr(err, wantErr, errors.TypeSnapshotExpired, rtPermanent); msg != "" {
		t.Errorf("%s: %s", name, msg)
		return
	}
	if err == nil {
		if g := rtRegistration(e, pinned.Registration.ID); !rtLive(g) || g.GetRootSnapshot().GetSnapshotId() != root.String() {
			t.Errorf("%s: got stored registration %v, want it live and rooted at %s", name, g, root)
		}
	}
}

// TestHistoryFrontierPin has a process observe every minute a head two snapshots past the last one it observed, so
// every odd snapshot is superseded without ever being observed current, then pins roots at 840s. Each observed head
// is a verified descendant of the snapshots it supersedes, so its observation bounds when they were superseded. The
// RED rows' successors were never observed themselves: the pinned runtime ignores the descendant's observation and
// manufactures a fresh bound at the lookup, retaining a root whose window ended long before.
func TestHistoryFrontierPin(t *testing.T) {
	t.Parallel()

	e := newRTEnv(t, rtOptions{})
	g := e.graph()
	e.seed(g.Objects)
	e.fb.clock.Advance(10 * time.Minute)
	p := e.process(64, func(args *catalog.NewArgs) { args.Retention.History = hfHistory })
	chain := newHFChain(e, g)
	// Minute k publishes snapshots 2k-1 and 2k and observes 2k, so snapshot j's successor j+1 was published at minute
	// ceil((j+1)/2). At 840s a root whose successor was published by minute 9 (540s) is certainly expired, one whose
	// successor was published from minute 10 (600s) is certainly inside its window.
	for range 14 {
		e.fb.clock.Advance(time.Minute)
		chain.append(e)
		chain.append(e)
		chain.observe(t, p)
	}

	tests := []struct {
		name    string
		root    int
		wantErr bool
	}{
		{name: "RED: genesis, superseded at 60s by a never-observed child", root: 0, wantErr: true},
		{name: "RED: successor published at 120s, never observed", root: 2, wantErr: true},
		{name: "RED: successor published at 420s, never observed", root: 12, wantErr: true},
		{name: "successor observed at 60s", root: 1, wantErr: true},
		{name: "successor observed at 420s", root: 13, wantErr: true},
		{name: "successor published at 600s, never observed", root: 18},
		{name: "successor observed at 600s", root: 19},
		{name: "successor observed at 780s", root: 25},
		{name: "successor published at 840s, never observed", root: 26},
		{name: "the head's parent", root: 27},
	}
	for _, test := range tests {
		root := chain[test.root].id
		hfPin(t, e, p, "TestHistoryFrontierPin("+test.name+")", root, e.cursorArgs(root), test.wantErr)
	}
	for _, v := range rtAudit(e) {
		t.Errorf("TestHistoryFrontierPin: %s", v)
	}
}

// TestHistoryFrontierRoot steps one process through a head that stays current past its own window: a snapshot's
// window starts only when its successor supersedes it, so the head observed longest ago is retained until its
// successor is certainly older than the window, and an expired bound is never replaced by a later one. Every step is a
// control that passes on the pinned runtime.
func TestHistoryFrontierRoot(t *testing.T) {
	t.Parallel()

	e := newRTEnv(t, rtOptions{})
	g := e.graph()
	e.seed(g.Objects)
	e.fb.clock.Advance(10 * time.Minute)
	p := e.process(64, func(args *catalog.NewArgs) { args.Retention.History = hfHistory })
	chain := newHFChain(e, g)

	e.fb.clock.Advance(time.Minute)
	chain.append(e)
	chain.observe(t, p)
	// Snapshot 1 stays current for 400s, past its own observation plus the window.
	e.fb.clock.Advance(340 * time.Second)
	chain.observe(t, p)
	chain.append(e)
	chain.observe(t, p)

	steps := []struct {
		name    string
		advance time.Duration
		root    int
		wantErr bool
	}{
		{name: "genesis, superseded at 60s", root: 0, wantErr: true},
		{name: "snapshot 1, superseded just now after 340s current", root: 1},
		{name: "snapshot 1, 320s after it was superseded", advance: 320 * time.Second, root: 1, wantErr: true},
	}
	for _, step := range steps {
		e.fb.clock.Advance(step.advance)
		chain.observe(t, p)
		root := chain[step.root].id
		hfPin(t, e, p, "TestHistoryFrontierRoot("+step.name+")", root, e.cursorArgs(root), step.wantErr)
	}
	for _, v := range rtAudit(e) {
		t.Errorf("TestHistoryFrontierRoot: %s", v)
	}
}

// TestHistoryFrontierGate holds a cursor's Pin before its gate while the process's later observations prove its
// root's window ended. Admission found the root inside its window; the gate must decide on what the process knows
// when it registers. On the pinned runtime the admission's own read bounds the root, so the row is a control; it
// guards a runtime whose admission leaves the root unbounded.
func TestHistoryFrontierGate(t *testing.T) {
	t.Parallel()

	e := newRTEnv(t, rtOptions{})
	g := e.graph()
	e.seed(g.Objects)
	e.fb.clock.Advance(10 * time.Minute)
	p := e.process(64, func(args *catalog.NewArgs) { args.Retention.History = hfHistory })
	chain := newHFChain(e, g)

	e.fb.clock.Advance(time.Minute)
	chain.append(e)
	chain.append(e)
	chain.observe(t, p)
	// Snapshot 2 is superseded at 300s; the Pin's own read observes snapshot 4 then.
	e.fb.clock.Advance(4 * time.Minute)
	chain.append(e)
	chain.append(e)

	root := chain[2].id
	args := e.cursorArgs(root)
	args.Deadline = e.fb.clock.Now().Add(9 * time.Minute)
	held := e.fb.arm(fakeFault{Match: e.fb.on(fakeGet, rtGate), Hold: true})
	ctx := t.Context()
	var pinned catalog.Pinned
	var err error
	g2 := context.Pool(ctx).Group()
	g2.Go(ctx, func(ctx context.Context) error {
		pinned, err = p.s.Pin(ctx, args)
		return nil
	})
	held.InFlight()
	e.fb.clock.Advance(62 * time.Second)
	chain.observe(t, p)
	e.fb.clock.Advance(308 * time.Second)
	chain.observe(t, p)
	held.Apply()
	held.Respond(fakeAnswered)
	if werr := g2.Wait(ctx); werr != nil {
		t.Fatalf("TestHistoryFrontierGate: %v", werr)
	}
	hfCheckPin(t, e, "TestHistoryFrontierGate", root, pinned, err, true)
	for _, v := range rtAudit(e) {
		t.Errorf("TestHistoryFrontierGate: %s", v)
	}
}
