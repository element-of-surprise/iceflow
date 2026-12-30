package catalog_test

// Runtime tests of catalog.Pin and Renew against the fake Blob backend of fakeblob_test.go and the signed genesis
// fixture. TestRuntimePinCapacity, TestRuntimePinAbandon, TestRuntimePinHistory and TestRuntimePinSkew are
// regression-first REDs for protocol bugs reported against the frozen StageB runtime: their bug rows fail until the
// runtime is fixed, and their control rows pass before and after. TestRuntimePinPointerChange and
// TestRuntimePinQuotaAbandon are behavior gates written after the implementation. None of them is runtime acceptance.

import (
	"cmp"
	"testing"
	"time"
	"uuid"

	"github.com/gostdlib/base/values/sizes"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// rtSkewed is a client on a host whose clock reads skew ahead of true time: it shifts the local Sent and Received
// readings of every answer, while the server's Date and every lease and expiry the backend keeps stay on true time.
type rtSkewed struct {
	blob.Store
	skew time.Duration
}

func (c rtSkewed) shift(t blob.Time) blob.Time {
	if !t.Sent.IsZero() {
		t.Sent = t.Sent.Add(c.skew)
	}
	if !t.Received.IsZero() {
		t.Received = t.Received.Add(c.skew)
	}
	return t
}

func (c rtSkewed) Get(ctx context.Context, location string) (blob.Object, error) {
	o, err := c.Store.Get(ctx, location)
	o.Timing = c.shift(o.Timing)
	return o, err
}

func (c rtSkewed) Put(ctx context.Context, args blob.PutArgs) (blob.WriteResult, error) {
	r, err := c.Store.Put(ctx, args)
	r.Timing = c.shift(r.Timing)
	return r, err
}

func (c rtSkewed) AcquireLease(ctx context.Context, args blob.LeaseArgs) (blob.Time, error) {
	t, err := c.Store.AcquireLease(ctx, args)
	return c.shift(t), err
}

func (c rtSkewed) RenewLease(ctx context.Context, location string, id blob.LeaseID) (blob.Time, error) {
	t, err := c.Store.RenewLease(ctx, location, id)
	return c.shift(t), err
}

// skewed opens a catalog process as process does, on a host whose clock reads skew ahead of the manual clock, which
// is true time. Its sleeps advance the manual clock.
func (e *rtEnv) skewed(skew time.Duration) rtProcess {
	e.t.Helper()
	e.transport = func(fs *fakeStore) blob.Store { return rtSkewed{Store: fs, skew: skew} }
	p := e.process(64, nil)
	e.transport = nil
	p.s.SetTestClock(func() time.Time { return e.fb.clock.Now().Add(skew) }, func(ctx context.Context, d time.Duration) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		e.fb.clock.Advance(d)
		return nil
	})
	return p
}

// cursorArgs returns the PinArgs of a cursor of snapshot, or of the current snapshot when it is empty, for a fresh
// principal allowed to read, with a deadline five minutes from now.
func (e *rtEnv) cursorArgs(snapshot model.SnapshotID) catalog.PinArgs {
	p := newTestPrincipal()
	e.access.policy.allow(p, "read")
	return catalog.PinArgs{
		Kind: catalog.PinCursor, Snapshot: snapshot, Deadline: e.fb.clock.Now().Add(5 * time.Minute),
		Credential: e.access.credential(p), Principal: p,
	}
}

// rtRead is a durably identified read-only Execute of one constant query.
type rtRead struct {
	principal model.Principal
	cmd       model.FrozenCommand
	id        catalog.Identity
}

// read identifies a fresh durable read through s, requested nine and admitted five minutes from now.
func (e *rtEnv) read(s *catalog.Store) rtRead {
	e.t.Helper()
	p := newTestPrincipal()
	e.access.policy.allow(p, "read", model.KindExecute)
	now := e.fb.clock.Now()
	cmd := rtQuery(e.t, p, now.Add(9*time.Minute))
	id, err := s.Identify(e.t.Context(), catalog.IdentityArgs{
		Command: cmd, Credential: e.access.credential(p), Deadline: now.Add(5 * time.Minute),
	})
	if err != nil {
		e.t.Fatalf("rtEnv.read: Identify: %v", err)
	}
	return rtRead{principal: p, cmd: cmd, id: id}
}

// readArgs returns the PinArgs of r's durable read with a fresh credential.
func (e *rtEnv) readArgs(r *rtRead) catalog.PinArgs {
	return catalog.PinArgs{
		Kind: catalog.PinDurableRead, Deadline: r.id.Deadline, Credential: e.access.credential(r.principal),
		Identity: &r.id, Command: r.cmd, Plan: &catalog.ExecutionPlan{},
	}
}

// rtQuery freezes a read-only Execute request of one constant query.
func rtQuery(t *testing.T, principal model.Principal, requested time.Time) model.FrozenCommand {
	t.Helper()
	query := &pb.QueryPlan{Select: []*pb.Projection{{
		Label: "one", Expression: &pb.Expression{Node: &pb.Expression_Literal{Literal: &pb.Scalar{
			Type:  &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN}},
			Value: &pb.Scalar_Boolean{Boolean: true},
		}}},
	}}}
	request, err := model.FreezeRequest(t.Context(), principal, &pb.ExecuteTransactionRequest{
		Version: 1, IdempotencyKey: "rt-" + uuid.New().String(), Deadline: timestamppb.New(requested),
		Operations: []*pb.Operation{{Operation: &pb.Operation_Query{Query: query}}},
		Results:    []*pb.ResultProjection{{Operation: 0, Query: query}},
	})
	if err != nil {
		t.Fatalf("rtQuery: FreezeRequest: %v", err)
	}
	cmd, err := model.FreezeExecute(t.Context(), request)
	if err != nil {
		t.Fatalf("rtQuery: FreezeExecute: %v", err)
	}
	if cmd.Mode() != model.ModeReadOnly {
		t.Fatalf("rtQuery: got mode %v, want read-only", cmd.Mode())
	}
	return cmd
}

// rtRetained returns the total size of the objects under the retained control prefixes, as a fresh listing finds them.
func rtRetained(e *rtEnv) int64 {
	e.t.Helper()
	c := e.fb.client("lister-"+uuid.New().String(), 1)
	var total int64
	for _, prefix := range []string{"catalog/", "transactions/", "control/", "maintenance/"} {
		err := c.List(e.t.Context(), prefix, func(info blob.ObjectInfo) error {
			total += info.Ref.Size
			return nil
		})
		if err != nil {
			e.t.Fatalf("rtRetained: List(%s): %v", prefix, err)
		}
	}
	return total
}

// rtNth numbers the requests match selects, in the order the backend first sees them, so that faults armed together
// can each select one ordinal. Its Match funcs run under the backend's lock. A request is numbered only while a fault
// of this rtNth is unmatched, and only if no fault armed before it matched the request first.
type rtNth struct {
	match func(fakeRequest) bool
	seen  map[int]int
}

func newRTNth(match func(fakeRequest) bool) *rtNth {
	return &rtNth{match: match, seen: map[int]int{}}
}

// at matches the kth request selected, counting from 1.
func (n *rtNth) at(k int) func(fakeRequest) bool {
	return func(r fakeRequest) bool {
		if !n.match(r) {
			return false
		}
		o, ok := n.seen[r.Seq]
		if !ok {
			o = len(n.seen) + 1
			n.seen[r.Seq] = o
		}
		return o == k
	}
}

// rtRegistration returns the stored registration id, or nil.
func rtRegistration(e *rtEnv, id model.RegistrationID) *storage.Registration {
	for _, g := range rtRegistryOf(e).GetRegistrations() {
		if g.GetId() == id.String() {
			return g
		}
	}
	return nil
}

// rtAttemptRegistration returns the stored registration of attempt n of tx, or nil.
func rtAttemptRegistration(e *rtEnv, tx model.TransactionID, n model.AttemptID) *storage.Registration {
	for _, g := range rtRegistryOf(e).GetRegistrations() {
		if a := g.GetAttempt(); a.GetTransactionId() == string(tx) && a.GetAttemptId() == uint64(n) {
			return g
		}
	}
	return nil
}

func rtLive(g *storage.Registration) bool {
	return g != nil && g.GetState() == storage.RegistrationState_REGISTRATION_STATE_LIVE
}

// child returns the ID of a published snapshot whose parent is g's genesis snapshot, committed logically at
// committed, its stored object and the current pointer to it. StageB authenticates no publication evidence, so its
// transaction, request and proposal digests are fresh canonical SHA-256 values that no preimage hashes to.
func (e *rtEnv) child(g genesisGraph, committed time.Time) (model.SnapshotID, genesisObject, genesisObject) {
	e.t.Helper()
	sid := model.SnapshotID(uuid.New())
	id := sid.String()
	tx, request, proposal := sha([]byte(uuid.New().String())), sha([]byte(uuid.New().String())), sha([]byte(uuid.New().String()))
	generation := e.genesis.GenObject.ref()
	snapshot := e.genesis.encode(e.t, "catalog/snapshots/"+id+".pb", &storage.SnapshotRecord{
		FormatVersion: 1, Snapshot: &storage.SnapshotRecord_Published{Published: &storage.PublishedSnapshot{
			Body: &storage.SnapshotBody{
				SnapshotId: id, ParentSnapshotId: g.SnapshotID, ParentSnapshotLocation: g.Snapshot.Location,
				ParentSnapshotSha256: g.Snapshot.Sha256, Sequence: 1, CommittedAt: timestamppb.New(committed),
				TransactionId: tx, AttemptId: 1, RequestDigest: request, ClusterGeneration: e.genesis.Gen.Generation,
				GenerationRecord: generation,
			},
			ProposalDigest: proposal,
		}},
	}, false)
	pointer := e.genesis.encode(e.t, rtPointer, &storage.CurrentRecord{
		FormatVersion: 1, Pointer: &storage.CurrentRecord_Published{Published: &storage.PublishedPointer{
			Body: &storage.PointerBody{
				SnapshotId: id, SnapshotLocation: snapshot.Location, Sequence: 1, TransactionId: tx, AttemptId: 1,
				RequestDigest: request, GenerationRecord: generation,
			},
			SnapshotSha256: snapshot.Sha256, ProposalDigest: proposal,
		}},
	}, true)
	return sid, snapshot, pointer
}

// TestRuntimePinCapacity refuses a durable read whose admission would exceed the retained control ceiling. A refused
// admission must persist nothing: a durable read's attempt is retained control evidence, so it may be allocated only
// once its growth was admitted. The refused rows are REDs against StageB, which allocates and saves the attempt before
// it admits the growth and then fails the attempt, so every refused retry adds an attempt no admission covered.
func TestRuntimePinCapacity(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// spare is the room the ceiling leaves above the retained bytes and the terminal headroom.
		spare int64
		// tries is how many times the tight process pins the read.
		tries int
		// earlier first has a roomy process pin the read and stop renewing until its attempt certainly expired, so the
		// tight process's admission must resolve it.
		earlier bool
		wantErr bool
		// wantAttempts is how many attempts the transaction's status holds afterwards.
		wantAttempts int
	}{
		{name: "refused", tries: 1, wantErr: true},
		{name: "refused three times", tries: 3, wantErr: true},
		{name: "refused after resolving an expired attempt", tries: 1, earlier: true, wantErr: true, wantAttempts: 1},
		{name: "admitted", spare: sizes.MiB, tries: 1, wantAttempts: 1},
	}

	for _, test := range tests {
		e := newRTEnv(t, rtOptions{})
		e.seed(e.graph().Objects)
		roomy := e.process(64, nil)
		read := e.read(roomy.s)
		tx := read.id.Transaction
		if test.earlier {
			if _, err := roomy.s.Pin(t.Context(), e.readArgs(&read)); err != nil {
				t.Fatalf("TestRuntimePinCapacity(%s): roomy Pin: %v", test.name, err)
			}
			e.fb.clock.Advance(2 * rtTerm)
		}
		before, _ := e.fb.object(rtTxRel(tx, "status.pb"))
		// The scope's capacity shrinks to what is retained and reserved, one attempt's completion budget and spare.
		cs := e.control.state()
		ceiling := rtRetained(e) + cs.Debt + cs.Reserved + rcEnvelope + test.spare
		tight := e.process(64, func(args *catalog.NewArgs) { args.RetainedControlBytes = ceiling })

		var err error
		for range test.tries {
			if _, err = tight.s.Pin(t.Context(), e.readArgs(&read)); err == nil {
				break
			}
		}
		if msg := rtCheckErr(err, test.wantErr, errors.TypeResourceExhausted, rtRetryable); msg != "" {
			t.Errorf("TestRuntimePinCapacity(%s): %s", test.name, msg)
		}
		st := rtStatusOf(e, tx)
		if n := len(st.GetAttempts()); n != test.wantAttempts {
			t.Errorf("TestRuntimePinCapacity(%s): got %d attempts, want %d: a refused admission persisted an attempt", test.name, n, test.wantAttempts)
		}
		if after, _ := e.fb.object(rtTxRel(tx, "status.pb")); test.wantErr && !test.earlier && after.ETag != before.ETag {
			t.Errorf("TestRuntimePinCapacity(%s): a refused admission replaced the transaction's status", test.name)
		}
		if !test.wantErr {
			if a := rtAttemptOf(st, 1); a == nil || a.GetPhase() != storage.AttemptPhase_ATTEMPT_PHASE_NEW || st.GetActiveAttempt() != 1 {
				t.Errorf("TestRuntimePinCapacity(%s): got attempt 1 %v, want it new and active", test.name, a)
			}
		}
		for _, v := range rtAudit(e) {
			t.Errorf("TestRuntimePinCapacity(%s): %s", test.name, v)
		}
	}
}

// TestRuntimePinAbandon fails the write that moves a durable read's attempt to NEW after its registration was saved,
// so Pin abandons the attempt, and then fails or drops that abandonment's write too. A registration naming an attempt
// may leave the registry only once the attempt is durably terminal: until then a later resolution still treats the
// attempt as admitting, and its registration is what protects its roots and output prefix from a sweep. The rows
// whose abandonment is not applied are REDs against StageB, which closes the registration on the strength of its
// in-memory status after the abandoning write failed.
func TestRuntimePinAbandon(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// abandon faults the abandoning status write; the zero fault lets it apply.
		abandon      fakeFault
		faulted      bool
		wantTerminal bool
		// wantType is Pin's error type; the zero type is TemporaryUnavailable.
		wantType errors.Type
	}{
		{name: "abandonment unsent", abandon: fakeFault{Unsent: fakeNoConnection}, faulted: true},
		// The joined abandonment's IndeterminateCommit wins under errors.Details' global precedence, as recorded with
		// the approved abandon-surfacing correction.
		{name: "abandonment dropped", abandon: fakeFault{Reply: fakeDropped}, faulted: true, wantType: errors.TypeIndeterminateCommit},
		{name: "abandonment applied", wantTerminal: true},
	}

	for _, test := range tests {
		e := newRTEnv(t, rtOptions{})
		e.seed(e.graph().Objects)
		read := e.read(e.process(64, nil).s)
		tx := read.id.Transaction
		p := e.process(64, nil)
		status := e.fb.name(rtTxRel(tx, "status.pb"))
		nth := newRTNth(func(r fakeRequest) bool { return r.Client == p.client && r.Op == fakePut && r.Name == status })
		// The first status write allocates the attempt, the second moves it to NEW and the third abandons it.
		e.fb.arm(fakeFault{Match: nth.at(2), Unsent: fakeNoConnection})
		if test.faulted {
			f := test.abandon
			f.Match = nth.at(3)
			e.fb.arm(f)
		}

		_, err := p.s.Pin(t.Context(), e.readArgs(&read))
		if msg := rtCheckErr(err, true, cmp.Or(test.wantType, errors.TypeTemporaryUnavailable), rtRetryable); msg != "" {
			t.Errorf("TestRuntimePinAbandon(%s): %s", test.name, msg)
		}
		a := rtAttemptOf(rtStatusOf(e, tx), 1)
		g := rtAttemptRegistration(e, tx, 1)
		terminal := a.GetPhase() == storage.AttemptPhase_ATTEMPT_PHASE_TERMINAL
		switch {
		case a == nil:
			t.Errorf("TestRuntimePinAbandon(%s): got no attempt 1", test.name)
		case terminal != test.wantTerminal:
			t.Errorf("TestRuntimePinAbandon(%s): got attempt 1 %v/%v, want terminal == %t", test.name, a.GetPhase(), a.GetOutcome(), test.wantTerminal)
		case !terminal && !rtLive(g):
			t.Errorf("TestRuntimePinAbandon(%s): attempt 1 is still %v, but its registration left the registry", test.name, a.GetPhase())
		case terminal && g != nil:
			t.Errorf("TestRuntimePinAbandon(%s): terminal attempt 1 kept its registration", test.name)
		}
		if test.wantTerminal {
			if msg := rtFailed(e, tx, 1, errors.TypeTemporaryUnavailable); msg != "" {
				t.Errorf("TestRuntimePinAbandon(%s): %s", test.name, msg)
			}
		}
		for _, v := range rtAudit(e) {
			t.Errorf("TestRuntimePinAbandon(%s): %s", test.name, v)
		}
	}
}

// TestRuntimePinHistory pins a cursor of the genesis snapshot once a published child superseded it. A child's
// committed_at is its publisher's logical candidate time, only a lower bound of the pointer swap that superseded the
// parent, so it cannot expire the parent's history retention early; only an observation of the child as current
// bounds the swap from above. The row whose logical commit is older than the window is a RED against StageB, which
// expires the parent at the child's committed_at plus History.
func TestRuntimePinHistory(t *testing.T) {
	t.Parallel()

	const history = 5 * time.Minute
	tests := []struct {
		name string
		// committed is the child's logical commit time less the true time its pointer is installed.
		committed time.Duration
		// observe has the process observe the child as current as soon as it is installed.
		observe bool
		// wait is how long true time moves on before the parent is pinned. It clears the window by more than any Date
		// granularity and expiry uncertainty, so the row does not pin one implementation's boundary arithmetic.
		wait    time.Duration
		wantErr bool
	}{
		{name: "logical commit older than the window", committed: -history - time.Minute},
		{name: "logical commit at installation"},
		{name: "child observed current for longer than the window", observe: true, wait: history + time.Minute, wantErr: true},
	}

	for _, test := range tests {
		e := newRTEnv(t, rtOptions{})
		g := e.graph()
		e.seed(g.Objects)
		e.fb.clock.Advance(10 * time.Minute)
		installed := e.fb.clock.Now()
		child, snapshot, pointer := e.child(g, installed.Add(test.committed).Truncate(time.Second))
		e.fb.seed(snapshot.Rel, snapshot.Raw)
		e.fb.seed(pointer.Rel, pointer.Raw)
		p := e.process(64, func(args *catalog.NewArgs) { args.Retention.History = history })
		if test.observe {
			v, err := p.s.Current(t.Context())
			if err != nil || v.Snapshot.GetID() != child {
				t.Fatalf("TestRuntimePinHistory(%s): Current: got %s, %v, want the child %s", test.name, v.Snapshot.GetID(), err, child)
			}
		}
		e.fb.clock.Advance(test.wait)

		parent := modelID(t, model.ParseSnapshotID, g.SnapshotID)
		pinned, err := p.s.Pin(t.Context(), e.cursorArgs(parent))
		if msg := rtCheckErr(err, test.wantErr, errors.TypeSnapshotExpired, rtPermanent); msg != "" {
			t.Errorf("TestRuntimePinHistory(%s): %s", test.name, msg)
		}
		if err == nil {
			stored := rtRegistration(e, pinned.Registration.ID)
			switch {
			case pinned.View.Snapshot.GetID() != parent || pinned.Registration.Snapshot != parent:
				t.Errorf("TestRuntimePinHistory(%s): got snapshot %s registered for %s, want the parent %s", test.name,
					pinned.View.Snapshot.GetID(), pinned.Registration.Snapshot, parent)
			case !rtLive(stored) || stored.GetRootSnapshot().GetSnapshotId() != parent.String():
				t.Errorf("TestRuntimePinHistory(%s): got stored registration %v, want it live and rooted at the parent", test.name, stored)
			}
		}
		for _, v := range rtAudit(e) {
			t.Errorf("TestRuntimePinHistory(%s): %s", test.name, v)
		}
	}
}

// TestRuntimePinSkew has two processes whose hosts' clocks disagree with true time pin one after the other. A process
// may close or fence another's registration only once it certainly expired by the Blob service's time; a local clock
// reading alone is no fence. The skewed rows are REDs against StageB, which records and judges expiries by each
// process's local clock: a host two minutes ahead closes or fences another's live registration, and one two minutes
// behind records an expiry that has already passed. Each skewed host's local Sent and Received readings move with its
// clock; the server's Date and the backend's leases stay on true time.
func TestRuntimePinSkew(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// first and second are the clock skews of the hosts of the process that pins first and the one that pins second.
		first, second time.Duration
		// durable has both processes pin one durable read instead of a cursor each.
		durable bool
		// wait is how long true time moves on between the pins.
		wait time.Duration
		// wantLive wants the first registration live and renewable after the second pin.
		wantLive bool
	}{
		{name: "second host ahead", second: 2 * time.Minute, wantLive: true},
		{name: "first host behind", first: -2 * time.Minute, wantLive: true},
		{name: "second host ahead admits a live read again", second: 2 * time.Minute, durable: true, wantLive: true},
		{name: "first registration certainly expired", wait: 2 * rtTerm},
	}

	for _, test := range tests {
		e := newRTEnv(t, rtOptions{})
		e.seed(e.graph().Objects)
		first, second := e.skewed(test.first), e.skewed(test.second)
		var read rtRead
		var pinned catalog.Pinned
		var err error
		if test.durable {
			read = e.read(first.s)
			pinned, err = first.s.Pin(t.Context(), e.readArgs(&read))
		} else {
			pinned, err = first.s.Pin(t.Context(), e.cursorArgs(model.SnapshotID{}))
		}
		if err != nil {
			t.Fatalf("TestRuntimePinSkew(%s): first Pin: %v", test.name, err)
		}
		registered := rtRegistration(e, pinned.Registration.ID)
		if !pinned.Registration.StoredExpiry.Equal(registered.GetExpiresAt().AsTime()) ||
			(test.first != 0 && pinned.Registration.StoredExpiry.Equal(pinned.Registration.ExpiresAt)) {
			t.Fatalf("TestRuntimePinSkew(%s): server expiry is missing or confused with the skewed local stop", test.name)
		}
		e.fb.clock.Advance(test.wait)

		if test.durable {
			// A second admission of a durable read whose first attempt is still live waits for that attempt to stop.
			_, err = second.s.Pin(t.Context(), e.readArgs(&read))
			if msg := rtCheckErr(err, true, errors.TypeTemporaryUnavailable, rtRetryable); msg != "" {
				t.Errorf("TestRuntimePinSkew(%s): second Pin: %s", test.name, msg)
			}
			st := rtStatusOf(e, read.id.Transaction)
			if a := rtAttemptOf(st, 1); a.GetPhase() != storage.AttemptPhase_ATTEMPT_PHASE_NEW || st.GetActiveAttempt() != 1 || len(st.GetAttempts()) != 1 {
				t.Errorf("TestRuntimePinSkew(%s): got attempt 1 %v of %d attempts, want the live attempt new and active", test.name, a, len(st.GetAttempts()))
			}
		} else if _, err = second.s.Pin(t.Context(), e.cursorArgs(model.SnapshotID{})); err != nil {
			t.Errorf("TestRuntimePinSkew(%s): second Pin: got err == %v, want err == nil", test.name, err)
		}
		stored := rtRegistration(e, pinned.Registration.ID)
		switch {
		case test.wantLive && !rtLive(stored):
			t.Errorf("TestRuntimePinSkew(%s): the second process ended the first's live registration, renewable until %s true time",
				test.name, pinned.Registration.ExpiresAt.Add(-test.first))
		case !test.wantLive && stored != nil:
			t.Errorf("TestRuntimePinSkew(%s): got the certainly expired registration %v, want it closed", test.name, stored)
		}
		// Expiry metadata is descriptive; a successful renewal must replace it with what was actually saved.
		reg := pinned.Registration
		reg.StoredExpiry = time.Time{}
		renewed, err := first.s.Renew(t.Context(), reg)
		if err == nil && !renewed.StoredExpiry.Equal(rtRegistration(e, reg.ID).GetExpiresAt().AsTime()) {
			t.Fatalf("TestRuntimePinSkew(%s): renewal returned an expiry different from the registry", test.name)
		}
		wantType := errors.TypeCursorExpired
		if test.wantLive {
			wantType = errors.TypeUnknown
		}
		if msg := rtCheckErr(err, !test.wantLive, wantType, rtPermanent); msg != "" {
			t.Errorf("TestRuntimePinSkew(%s): Renew of the first registration: %s", test.name, msg)
		}
		for _, v := range rtAudit(e) {
			t.Errorf("TestRuntimePinSkew(%s): %s", test.name, v)
		}
	}
}

// TestRuntimePinPointerChange replaces the current pointer with identical bytes under a new ETag while Pin acquires
// its gate, after admission read the pointer. A changed pointer restarts admission; a pointer that changed during each
// of three admissions is TemporaryUnavailable. This is a gate written after the implementation.
func TestRuntimePinPointerChange(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		changes int
		wantErr bool
	}{
		{name: "changed once", changes: 1},
		{name: "changed during every admission", changes: 3, wantErr: true},
	}

	for _, test := range tests {
		e := newRTEnv(t, rtOptions{})
		e.seed(e.graph().Objects)
		p := e.process(64, nil)
		gate := e.fb.on(fakeAcquire, rtGate)
		var held []*fakeArmed
		for range test.changes {
			held = append(held, e.fb.arm(fakeFault{Match: func(r fakeRequest) bool { return r.Client == p.client && gate(r) }, Hold: true}))
		}
		registry, _ := e.fb.object(rtGate)
		args := e.cursorArgs(model.SnapshotID{})
		ctx := t.Context()

		var pinned catalog.Pinned
		var err error
		g := context.Pool(ctx).Group()
		g.Go(ctx, func(ctx context.Context) error {
			pinned, err = p.s.Pin(ctx, args)
			return nil
		})
		var etag blob.ETag
		for _, h := range held {
			h.InFlight()
			o, _ := e.fb.object(rtPointer)
			etag = e.fb.seed(rtPointer, o.Data)
			h.Apply()
			h.Respond(fakeAnswered)
		}
		if werr := g.Wait(ctx); werr != nil {
			t.Fatalf("TestRuntimePinPointerChange(%s): %v", test.name, werr)
		}

		if msg := rtCheckErr(err, test.wantErr, errors.TypeTemporaryUnavailable, rtRetryable); msg != "" {
			t.Errorf("TestRuntimePinPointerChange(%s): %s", test.name, msg)
		}
		sent := rtSentBy(e, p.client, 0)
		if n, want := rtCount(e, sent, fakeAcquire, rtGate), min(test.changes+1, 3); n != want {
			t.Errorf("TestRuntimePinPointerChange(%s): got %d gate acquisitions, want %d", test.name, n, want)
		}
		if err != nil {
			if n := rtOps(sent)[fakePut]; n != 0 {
				t.Errorf("TestRuntimePinPointerChange(%s): an unavailable Pin sent %d writes", test.name, n)
			}
			if o, _ := e.fb.object(rtGate); o.ETag != registry.ETag {
				t.Errorf("TestRuntimePinPointerChange(%s): an unavailable Pin changed the registry", test.name)
			}
		} else {
			if pinned.View.ETag != etag {
				t.Errorf("TestRuntimePinPointerChange(%s): got view ETag %s, want the changed pointer's %s", test.name, pinned.View.ETag, etag)
			}
			if !rtLive(rtRegistration(e, pinned.Registration.ID)) {
				t.Errorf("TestRuntimePinPointerChange(%s): the registration is not live in the registry", test.name)
			}
		}
		for _, v := range rtAudit(e) {
			t.Errorf("TestRuntimePinPointerChange(%s): %s", test.name, v)
		}
	}
}

// TestRuntimePinQuotaAbandon fills the reader quota with a cursor and pins a durable read, whose attempt Pin has
// already allocated and whose intent it has written when the quota refuses its registration. The refusal must leave
// the registry unchanged and no attempt admitting or active, so a retry is not blocked by an attempt that never ran.
// This is a gate written after the implementation.
func TestRuntimePinQuotaAbandon(t *testing.T) {
	t.Parallel()

	e := newRTEnv(t, rtOptions{})
	e.seed(e.graph().Objects)
	read := e.read(e.process(64, nil).s)
	tx := read.id.Transaction
	p := e.process(64, func(args *catalog.NewArgs) { args.Readers = 1 })
	cursor, err := p.s.Pin(t.Context(), e.cursorArgs(model.SnapshotID{}))
	if err != nil {
		t.Fatalf("TestRuntimePinQuotaAbandon: cursor Pin: %v", err)
	}
	registry, _ := e.fb.object(rtGate)

	_, err = p.s.Pin(t.Context(), e.readArgs(&read))
	if msg := rtCheckErr(err, true, errors.TypeResourceExhausted, rtRetryable); msg != "" {
		t.Errorf("TestRuntimePinQuotaAbandon: %s", msg)
	}
	if o, _ := e.fb.object(rtGate); o.ETag != registry.ETag {
		t.Errorf("TestRuntimePinQuotaAbandon: a refused registration changed the registry")
	}
	if !rtLive(rtRegistration(e, cursor.Registration.ID)) {
		t.Errorf("TestRuntimePinQuotaAbandon: the cursor's registration is not live")
	}
	st := rtStatusOf(e, tx)
	if st.ActiveAttempt != nil {
		t.Errorf("TestRuntimePinQuotaAbandon: got active attempt %d, want none", st.GetActiveAttempt())
	}
	for _, a := range st.GetAttempts() {
		if a.GetPhase() != storage.AttemptPhase_ATTEMPT_PHASE_TERMINAL {
			t.Errorf("TestRuntimePinQuotaAbandon: got attempt %d %v, want every attempt terminal", a.GetAttemptId(), a.GetPhase())
		}
	}
	for _, v := range rtAudit(e) {
		t.Errorf("TestRuntimePinQuotaAbandon: %s", v)
	}
}
