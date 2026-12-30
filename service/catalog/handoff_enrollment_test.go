package catalog

import (
	"bytes"
	"crypto/sha256"
	"io"
	"slices"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"go.opentelemetry.io/otel/metric/noop"
	"google.golang.org/protobuf/proto"
)

// heOutcome scripts how heStore answers the next provider root CAS whose condition holds.
type heOutcome uint8

const (
	// heApplied applies the CAS and acknowledges it with the new version.
	heApplied heOutcome = iota
	// heLostReply applies the CAS but answers with an IndeterminateCommit and no version, as a lost reply would.
	heLostReply
	// heDropped does not apply the CAS and answers with an IndeterminateCommit and no version.
	heDropped
)

// heTiming returns the timing of a dispatched request answered after it was sent.
func heTiming() blob.Time {
	now := time.Now()
	return blob.Time{Sent: now, Received: now.Add(time.Millisecond), Dispatched: true}
}

// heStore extends hpStore with what an enrolling attachment needs: conditional writes of the provider root, with
// scripted outcomes, and lease acquisitions and releases on any target. It models no lease state: it grants every
// acquisition, even overlapping ones on one name, and never expires one, so a receipt here is only a local
// acknowledgement, never exclusion, and nothing here shows how Azure or the Store treats a lease. It refuses and
// counts every target write.
type heStore struct {
	*hpStore
	// root is the provider root location, the only location Put accepts.
	root string
	// rootPuts counts provider root writes, and targetPuts refused writes of any other location.
	rootPuts, targetPuts int
	// leases counts lease acquisitions, and releases lease releases.
	leases, releases int
	// now, when set, is the injected clock that stamps each acquisition's send, receipt and server Date; otherwise
	// acquisitions carry heTiming's wall-clock timing without a Date.
	now func() time.Time
	// outcome answers the next root CAS whose condition holds, then resets to heApplied.
	outcome heOutcome
	// beforeRoot, when set, runs once before the next root CAS's condition is evaluated.
	beforeRoot func()
}

// Put conditionally writes the provider root, after running and clearing beforeRoot, and refuses any other location.
func (s *heStore) Put(ctx context.Context, args blob.PutArgs) (blob.WriteResult, error) {
	if args.Location != s.root {
		s.targetPuts++
		return blob.WriteResult{}, errors.New("unexpected target write")
	}
	s.rootPuts++
	if h := s.beforeRoot; h != nil {
		s.beforeRoot = nil
		h()
	}
	var body bytes.Buffer
	for buf := make([]byte, 4096); ; {
		n, err := args.Body.ReadContext(ctx, buf)
		body.Write(buf[:n])
		if err == io.EOF {
			break
		}
		if err != nil {
			return blob.WriteResult{}, err
		}
	}
	data := body.Bytes()
	if args.IfNoneMatch || args.IfMatch != s.objects[s.root].tag {
		return blob.WriteResult{}, errors.E(ctx, errors.CatStorage, errors.TypePreconditionFailed, errors.New("condition not met"))
	}
	outcome := s.outcome
	s.outcome = heApplied
	switch outcome {
	case heLostReply:
		s.set(s.root, data)
		return blob.WriteResult{}, errors.E(ctx, errors.CatConflict, errors.TypeIndeterminateCommit, errors.New("reply lost"))
	case heDropped:
		return blob.WriteResult{}, errors.E(ctx, errors.CatConflict, errors.TypeIndeterminateCommit, errors.New("request lost"))
	}
	return blob.WriteResult{ETag: s.set(s.root, data), Timing: heTiming()}, nil
}

// AcquireLease grants every acquisition with valid timing: at the injected clock's instant, with a whole-second Date,
// when now is set.
func (s *heStore) AcquireLease(context.Context, blob.LeaseArgs) (blob.Time, error) {
	s.leases++
	if s.now != nil {
		t := s.now()
		return blob.Time{Sent: t, Received: t, Server: t.Truncate(time.Second), Dispatched: true}, nil
	}
	return heTiming(), nil
}

// ReleaseLease counts a release and accepts it.
func (s *heStore) ReleaseLease(context.Context, string, blob.LeaseID) error {
	s.releases++
	return nil
}

// heSucc selects the shape of a fixture successor.
type heSucc struct {
	// kind and mode are the successor identity's request kind and execution mode.
	kind string
	mode storage.ExecutionMode
	// begun gives the successor an observed, unterminated first attempt.
	begun bool
}

// heFixture is a handoff predecessor fixture with two settled successor identities in the same pool: succ, which
// rows enroll for, and rival, which a competing attachment enrolls for.
type heFixture struct {
	*hpFixture
	// succ is the successor rows enroll for, and rival the competing attachment's successor.
	succ, rival model.TransactionID
	// succAlloc is succ's allocation in the fixture's root.
	succAlloc *dispatch.CellAllocation
	// cells holds each successor's verified cell.
	cells map[model.TransactionID]*dispatch.IdentitySlot
	// holder and oldLane are the installed ticket's holder incarnation and lane lease ID.
	holder, oldLane string
}

// newHEFixture builds an hpFixture of an installed, terminal publication DrainMember, adds the successors' settled
// allocations in transaction order, and records the installed ticket's holder incarnation and lane lease.
func newHEFixture(t *testing.T, ctx context.Context, c hpConfig, succ heSucc) *heFixture {
	t.Helper()
	f := &heFixture{hpFixture: newHPFixture(t, ctx, c), cells: map[model.TransactionID]*dispatch.IdentitySlot{}}
	drain := heSucc{kind: model.KindDrainMember, mode: storage.ExecutionMode_EXECUTION_MODE_PUBLICATION}
	var a *dispatch.CellAllocation
	f.succ, a = f.successor(t, ctx, "drain-2", succ)
	f.succAlloc = a
	f.rival, _ = f.successor(t, ctx, "drain-3", drain)
	slices.SortFunc(f.root.Allocations, func(a, b *dispatch.CellAllocation) int { return strings.Compare(a.Transaction, b.Transaction) })
	var rec storage.LifetimesRecord
	if err := decodeRecord(ctx, f.latest, &rec); err != nil {
		t.Fatal(err)
	}
	f.holder, f.oldLane = rec.Reservation.HolderIncarnation, rec.Reservation.LaneLeaseId
	return f
}

// successor adds a settled allocation, and its verified cell, of a fresh identity for key in the given shape.
func (f *heFixture) successor(t *testing.T, ctx context.Context, key string, c heSucc) (model.TransactionID, *dispatch.CellAllocation) {
	t.Helper()
	must := func(data []byte, err error) []byte {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	sum := func(b []byte) []byte { h := sha256.Sum256(b); return h[:] }
	id := func() string { return uuid.New().String() }
	at := time.Date(2026, 10, 25, 12, 0, 0, 0, time.UTC)
	scope := &storage.Scope{Account: hpScope.Account, Container: hpScope.Container, Prefix: hpScope.Prefix}
	principal := principalRecord(model.Principal{Provider: "github", TenantID: "acme", SubjectID: "octocat"})
	tx, err := identityDigest(ctx, scope, principal, key)
	if err != nil {
		t.Fatal(err)
	}
	digest := model.Digest(sha256.Sum256([]byte(key)))
	identity := must(encode(ctx, &storage.IdentityRecord{
		FormatVersion: recordFormat, TransactionId: string(tx), Catalog: scope, Principal: principal, IdempotencyKey: key,
		RequestKind: c.kind, RequestDigest: digestText(digest), ExecutionMode: c.mode, RequestedDeadline: storedTime(at.Add(2 * time.Hour)),
		AdmittedDeadline: storedTime(at.Add(time.Hour)), CreatedAt: storedTime(at),
	}))
	initial := must(initialStatus(ctx, tx, digest, c.mode))
	slot := &dispatch.IdentitySlot{
		FormatVersion: 1, Destination: newLayout(hpScope).location(identityName(tx)), Capacity: 64 * 1024, Account: hpScope.Account,
		Create:   &dispatch.IdentityCreate{OperationId: id(), Body: identity, Sha256: sum(identity), CompletionBytes: 4096},
		Observed: true, Status: &dispatch.InitialStatusCreate{OperationId: id(), Body: initial, Sha256: sum(initial)}, StatusObserved: true,
	}
	a := &dispatch.CellAllocation{Transaction: string(tx), Capacity: slot.Capacity, FinalCharge: int64(len(identity) + len(initial))}
	if c.begun {
		var rec storage.StatusRecord
		if err := decodeRecord(ctx, initial, &rec); err != nil {
			t.Fatal(err)
		}
		st := status{tx: tx, record: &rec}
		if _, err := st.allocate(ctx, at.Add(time.Minute)); err != nil {
			t.Fatal(err)
		}
		st.record.Revision++
		admitting := must(encode(ctx, st.record))
		a.FirstAttempt = &dispatch.FirstAttemptBegin{
			OperationId: id(), IfMatch: `"s1"`, Body: admitting, Sha256: sum(admitting), PriorSize: int64(len(initial)), PriorSha256: sum(initial), Observed: true,
		}
	}
	f.root.Allocations = append(f.root.Allocations, a)
	f.cells[tx] = slot
	return tx, a
}

// install stores the predecessor fixture and every successor cell.
func (f *heFixture) install(t *testing.T, s *heStore, p scopeCells) {
	t.Helper()
	f.hpFixture.install(t, s.hpStore, p)
	for tx, slot := range f.cells {
		data, err := proto.Marshal(slot)
		if err != nil {
			t.Fatal(err)
		}
		s.set(p.slot(tx).cell, data)
	}
}

// enrolled returns an unobserved clear of the fixture's latest ticket against registry version match, as another
// enrollment would make it.
func (f *heFixture) enrolled(match blob.ETag) *dispatch.RegistryClear {
	h := sha256.Sum256(f.cleared)
	return &dispatch.RegistryClear{
		OperationId: uuid.New().String(), IfMatch: string(match), GateLeaseId: uuid.New().String(), Size: int64(len(f.cleared)), Sha256: h[:],
	}
}

// save stores the fixture's current provider root at a fresh version, as an enrollment outside the row's call would.
func (f *heFixture) save(t *testing.T, s *heStore, p scopeCells) {
	t.Helper()
	data, err := proto.Marshal(f.root)
	if err != nil {
		t.Fatal(err)
	}
	s.set(p.root, data)
}

// newHEPool returns a canonical pool over a fresh heStore holding f, and the store.
func newHEPool(t *testing.T, ctx context.Context, f *heFixture) (*heStore, scopeCells) {
	t.Helper()
	s := &heStore{hpStore: &hpStore{objects: map[string]hpObject{}}}
	p, err := canonicalPool(ctx, func() blob.Store { return s }, hpScope, hpCapacity)
	if err != nil {
		t.Fatal(err)
	}
	s.root = p.root
	f.install(t, s, p)
	return s, p
}

// heAttach binds a canonical attachment of incarnation inc to d and acquires its gate, lane and pointer receipts,
// under ids where they are nonzero and fresh IDs otherwise.
func heAttach(t *testing.T, ctx context.Context, d *identityDomain, inc string, ids [3]blob.LeaseID) *dispatchClient {
	t.Helper()
	c, err := d.bindCanonical(ctx, ControlAttachArgs{Scope: hpScope, Incarnation: inc, RetainedControlBytes: hpCapacity})
	if err != nil {
		t.Fatal(err)
	}
	l := newLayout(hpScope)
	for i, name := range [...]string{lifetimesName, publicationName, currentName} {
		id := ids[i]
		if id == (blob.LeaseID{}) {
			id = blob.LeaseID(uuid.New())
		}
		if _, err := c.AcquireLease(ctx, blob.LeaseArgs{Location: l.location(name), ID: id, Duration: 15 * time.Second}); err != nil {
			t.Fatal(err)
		}
	}
	return c
}

// heRecovered returns a domain over p after one successful recovery pass.
func heRecovered(t *testing.T, ctx context.Context, p scopeCells) *identityDomain {
	t.Helper()
	d := &identityDomain{pool: p}
	if err := d.recover(ctx); err != nil {
		t.Fatal(err)
	}
	return d
}

// heLease parses a fixture's canonical lease ID text.
func heLease(t *testing.T, s string) blob.LeaseID {
	t.Helper()
	id, ok := parseID[blob.LeaseID](s)
	if !ok {
		t.Fatalf("fixture lease ID %q is not canonical", s)
	}
	return id
}

// heClear returns the clear enrolled against tx's reservation in the stored provider root, or nil.
func heClear(t *testing.T, s *heStore, tx model.TransactionID) *dispatch.RegistryClear {
	t.Helper()
	var root dispatch.ScopeCells
	if err := proto.Unmarshal(s.objects[s.root].data, &root); err != nil {
		t.Fatal(err)
	}
	i, ok := allocationIndex(&root, tx)
	if !ok {
		t.Fatalf("allocation %s missing", tx)
	}
	return root.Allocations[i].GetFirstAttempt().GetReservation().GetClear()
}

// heBalance returns a loaded pool's free capacity and pending room.
func heBalance(t *testing.T, ctx context.Context, p scopeCells) (int64, uint32, int64) {
	t.Helper()
	_, _, room, err := p.loadRoom(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return room.free, room.operations, room.bytes
}

// TestEnrollHandoffClear checks that the enrollHandoffClear probe enrolls, by one acknowledged root CAS, with target
// reads but no target write or lease request, exactly the removal it derives from the observed terminal predecessor,
// against the observed registry version and the enrolling attachment's own gate receipt, without changing any charge,
// and refuses every other request without a root write. Its receipts come from direct attachment acquisitions over
// heStore, which models no lease state; TestEnrollHandoffClearReceiptGap shows why they authorize nothing.
func TestEnrollHandoffClear(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	drain := hpConfig{kind: model.KindDrainMember, mode: storage.ExecutionMode_EXECUTION_MODE_PUBLICATION}
	succ := heSucc{kind: model.KindDrainMember, mode: storage.ExecutionMode_EXECUTION_MODE_PUBLICATION}
	registryLoc := newLayout(hpScope).location(lifetimesName)

	tests := []struct {
		name   string
		config hpConfig
		succ   heSucc
		// holder attaches with the installed ticket's holder incarnation.
		holder bool
		// leases selects receipt IDs; zero entries are fresh.
		leases func(t *testing.T, f *heFixture) [3]blob.LeaseID
		// prepare changes stored or local state after recovery and attachment, before the call.
		prepare func(t *testing.T, s *heStore, p scopeCells, f *heFixture, c *dispatchClient)
		args    func(t *testing.T, f *heFixture, a *handoffEnrollArgs)
		// noIO requires the call to make no request at all.
		noIO      bool
		wantErr   bool
		kind      errors.Type
		permanent bool
	}{
		{name: "Success: installed terminal predecessor", config: drain, succ: succ},
		{name: "Success: latest renewal is the predecessor", config: hpConfig{kind: drain.kind, mode: drain.mode, renew: true}, succ: succ},
		{
			// The clear is conditioned on the version observed, not on the ticket write's own result.
			name: "Success: identical registry bytes at a later version", config: drain, succ: succ,
			prepare: func(t *testing.T, s *heStore, p scopeCells, f *heFixture, c *dispatchClient) {
				s.set(registryLoc, f.registry)
			},
		},
		{
			name: "Error: successor is the predecessor", config: drain, succ: succ,
			args:    func(t *testing.T, f *heFixture, a *handoffEnrollArgs) { a.Successor = f.tx },
			noIO:    true,
			wantErr: true, kind: errors.TypeInvalidArgument, permanent: true,
		},
		{
			name: "Error: nil operation ID", config: drain, succ: succ,
			args:    func(t *testing.T, f *heFixture, a *handoffEnrollArgs) { a.ID = uuid.Nil() },
			noIO:    true,
			wantErr: true, kind: errors.TypeInvalidArgument, permanent: true,
		},
		{
			name: "Error: malformed successor transaction", config: drain, succ: succ,
			args: func(t *testing.T, f *heFixture, a *handoffEnrollArgs) {
				a.Successor = model.TransactionID(strings.Repeat("z", 64))
			},
			noIO:    true,
			wantErr: true, kind: errors.TypeInvalidArgument, permanent: true,
		},
		{
			name: "Error: attachment without recovery", config: drain, succ: succ,
			prepare: func(t *testing.T, s *heStore, p scopeCells, f *heFixture, c *dispatchClient) { c.domain.ready = false },
			noIO:    true,
			wantErr: true, kind: errors.TypeTemporaryUnavailable,
		},
		{
			name: "Error: no lane receipt", config: drain, succ: succ,
			prepare: func(t *testing.T, s *heStore, p scopeCells, f *heFixture, c *dispatchClient) {
				c.leases[1] = leaseReceipt{}
			},
			noIO:    true,
			wantErr: true, kind: errors.TypeTemporaryUnavailable,
		},
		{
			name: "Error: pointer acquisition in flight", config: drain, succ: succ,
			prepare: func(t *testing.T, s *heStore, p scopeCells, f *heFixture, c *dispatchClient) {
				c.leases[2].inflight = 1
			},
			noIO:    true,
			wantErr: true, kind: errors.TypeTemporaryUnavailable,
		},
		{
			name: "Error: successor without an allocation", config: drain, succ: succ,
			args: func(t *testing.T, f *heFixture, a *handoffEnrollArgs) {
				a.Successor = model.TransactionID(strings.Repeat("1", 64))
			},
			wantErr: true, kind: errors.TypePreconditionFailed,
		},
		{
			// Pending funding: the successor's cell might still change until its allocation settles.
			name: "Error: successor allocation unsettled", config: drain, succ: succ,
			prepare: func(t *testing.T, s *heStore, p scopeCells, f *heFixture, c *dispatchClient) {
				f.succAlloc.FinalCharge = 0
				f.save(t, s, p)
			},
			wantErr: true, kind: errors.TypeTemporaryUnavailable,
		},
		{
			name: "Error: successor has begun its first attempt", config: drain, succ: heSucc{kind: succ.kind, mode: succ.mode, begun: true},
			wantErr: true, kind: errors.TypeUnsupportedOperation, permanent: true,
		},
		{
			name: "Error: successor of another publication kind", config: drain, succ: heSucc{kind: model.KindAddMember, mode: succ.mode},
			wantErr: true, kind: errors.TypeUnsupportedOperation, permanent: true,
		},
		{
			name: "Error: read-only successor", config: drain, succ: heSucc{kind: succ.kind, mode: storage.ExecutionMode_EXECUTION_MODE_READ_ONLY},
			wantErr: true, kind: errors.TypeUnsupportedOperation, permanent: true,
		},
		{
			name: "Error: attachment presents the old holder's incarnation string", config: drain, succ: succ, holder: true,
			wantErr: true, kind: errors.TypeUnsupportedOperation, permanent: true,
		},
		{
			name: "Error: gate receipt reuses the old gate lease", config: drain, succ: succ,
			leases: func(t *testing.T, f *heFixture) [3]blob.LeaseID {
				return [3]blob.LeaseID{heLease(t, f.attempt.Reservation.GateLeaseId)}
			},
			wantErr: true, kind: errors.TypeUnsupportedOperation, permanent: true,
		},
		{
			name: "Error: pointer receipt reuses the old lane lease", config: drain, succ: succ,
			leases:  func(t *testing.T, f *heFixture) [3]blob.LeaseID { return [3]blob.LeaseID{2: heLease(t, f.oldLane)} },
			wantErr: true, kind: errors.TypeUnsupportedOperation, permanent: true,
		},
		{
			name: "Error: gate receipt reuses a renewal's gate lease", config: hpConfig{kind: drain.kind, mode: drain.mode, renew: true}, succ: succ,
			leases: func(t *testing.T, f *heFixture) [3]blob.LeaseID {
				return [3]blob.LeaseID{heLease(t, f.attempt.Reservation.Renewals[0].GateLeaseId)}
			},
			wantErr: true, kind: errors.TypeUnsupportedOperation, permanent: true,
		},
		{
			name: "Error: operation ID of the predecessor's terminal status", config: drain, succ: succ,
			args: func(t *testing.T, f *heFixture, a *handoffEnrollArgs) {
				a.ID = uuid.UUID(heLease(t, f.attempt.Terminal.OperationId))
			},
			wantErr: true, kind: errors.TypeIdempotencyMismatch, permanent: true,
		},
		{
			name: "Error: operation ID of the successor's identity create", config: drain, succ: succ,
			args: func(t *testing.T, f *heFixture, a *handoffEnrollArgs) {
				a.ID = uuid.UUID(heLease(t, f.cells[f.succ].Create.OperationId))
			},
			wantErr: true, kind: errors.TypeIdempotencyMismatch, permanent: true,
		},
		{
			// A prior clear, observed or not, is out of scope and never replaced.
			name: "Error: clear already enrolled", config: drain, succ: succ,
			prepare: func(t *testing.T, s *heStore, p scopeCells, f *heFixture, c *dispatchClient) {
				f.attempt.Reservation.Clear = f.enrolled(s.objects[registryLoc].tag)
				f.save(t, s, p)
			},
			wantErr: true, kind: errors.TypeUnsupportedOperation, permanent: true,
		},
	}
	for _, test := range tests {
		f := newHEFixture(t, ctx, test.config, test.succ)
		s, p := newHEPool(t, ctx, f)
		d := heRecovered(t, ctx, p)
		inc := uuid.New().String()
		if test.holder {
			inc = f.holder
		}
		var ids [3]blob.LeaseID
		if test.leases != nil {
			ids = test.leases(t, f)
		}
		c := heAttach(t, ctx, d, inc, ids)
		if test.prepare != nil {
			test.prepare(t, s, p, f, c)
		}
		args := handoffEnrollArgs{Predecessor: f.tx, Successor: f.succ, ID: uuid.New()}
		if test.args != nil {
			test.args(t, f, &args)
		}
		before := s.objects[p.root]
		registry, statusObj := s.objects[registryLoc], s.objects[newLayout(hpScope).location(statusName(f.tx))]
		reads, acquired := s.reads, s.leases
		var free int64
		var ops uint32
		var pending int64
		if !test.wantErr {
			free, ops, pending = heBalance(t, ctx, p)
			reads = s.reads
		}

		got, err := c.enrollHandoffClear(ctx, args)
		if s.targetPuts != 0 || s.other != 0 || s.leases != acquired {
			t.Errorf("%s: made %d target writes, %d other requests and %d acquisitions, want none", test.name, s.targetPuts, s.other, s.leases-acquired)
		}
		if test.noIO && s.reads != reads {
			t.Errorf("%s: made %d reads, want none", test.name, s.reads-reads)
		}
		if r, st := s.objects[registryLoc], s.objects[newLayout(hpScope).location(statusName(f.tx))]; r.tag != registry.tag || st.tag != statusObj.tag {
			t.Errorf("%s: target registry or status changed", test.name)
		}
		switch {
		case err == nil && test.wantErr:
			t.Errorf("%s: got err == nil, want err != nil", test.name)
			continue
		case err != nil && !test.wantErr:
			t.Errorf("%s: got err == %v, want err == nil", test.name, err)
			continue
		case err != nil:
			// The kind selects the caller's branch: TemporaryUnavailable retries a fresh observation,
			// PreconditionFailed abandons this successor, IdempotencyMismatch needs a fresh operation ID and the other
			// permanent kinds stop this handoff path.
			if d := errors.Details(err); errors.Type(d.GetKind()) != test.kind || d.GetPermanent() != test.permanent {
				t.Errorf("%s: got %v (permanent %t), want %v (permanent %t)", test.name, err, d.GetPermanent(), test.kind, test.permanent)
			}
			if after := s.objects[p.root]; after.tag != before.tag || s.rootPuts != 0 {
				t.Errorf("%s: refusal wrote the provider root", test.name)
			}
			continue
		}

		gate, lane, pointer, _ := c.handoffLeases()
		if got.predecessor != f.tx || got.successor != f.succ || got.id != args.ID || got.registry != registry.tag ||
			got.gate != gate || got.lane != lane || got.pointer != pointer || !bytes.Equal(got.body, f.cleared) {
			t.Errorf("%s: got enrollment %+v, want the derived removal at the observed registry under this attachment's receipts", test.name, got)
		}
		h := sha256.Sum256(f.cleared)
		want := &dispatch.RegistryClear{
			OperationId: args.ID.String(), IfMatch: string(registry.tag), GateLeaseId: uuid.UUID(gate).String(), Size: int64(len(f.cleared)), Sha256: h[:],
		}
		if end := heClear(t, s, f.tx); !proto.Equal(end, want) {
			t.Errorf("%s: enrolled clear %v, want %v", test.name, end, want)
		}
		// Apart from the clear, the root is unchanged, and the enrollment neither charges nor refunds anything.
		var old, now dispatch.ScopeCells
		if err := proto.Unmarshal(before.data, &old); err != nil {
			t.Fatal(err)
		}
		if err := proto.Unmarshal(s.objects[p.root].data, &now); err != nil {
			t.Fatal(err)
		}
		i, _ := allocationIndex(&now, f.tx)
		now.Allocations[i].FirstAttempt.Reservation.Clear = nil
		if !proto.Equal(&old, &now) || s.rootPuts != 1 {
			t.Errorf("%s: enrollment changed more than the predecessor's clear slot, or wrote %d times", test.name, s.rootPuts)
		}
		if f2, o2, p2 := heBalance(t, ctx, p); f2 != free || o2 != ops || p2 != pending {
			t.Errorf("%s: balance (%d, %d, %d) after enrollment, want unchanged (%d, %d, %d)", test.name, f2, o2, p2, free, ops, pending)
		}
		if err := p.slot(f.tx).checkSendID(ctx, args.ID, clearSend); err != nil {
			t.Errorf("%s: enrolled clear fails the pool's send ID scan: %v", test.name, err)
		}
		slot, _, err := p.slot(f.tx).load(ctx)
		if err != nil {
			t.Fatal(err)
		}
		root, _, _, err := p.load(ctx)
		if err != nil {
			t.Fatal(err)
		}
		j, _ := allocationIndex(root, f.tx)
		if err := checkAllocation(ctx, root.Allocations[j], slot); err != nil {
			t.Errorf("%s: enrolled clear fails recovery validation: %v", test.name, err)
		}
	}
}

// heHolder names whose clear the provider root holds after a contended call.
type heHolder uint8

const (
	// heNone is no clear.
	heNone heHolder = iota
	// heOurs is the clear the call under test enrolled.
	heOurs
	// heRival is the clear the competing successor's attachment enrolled.
	heRival
	// heSaved is the clear the row saved directly to the root, as no route of this package does.
	heSaved
)

// TestEnrollHandoffClearContention checks that only the acknowledged root CAS decides between competing enrollments:
// a competing successor's enrollment, a clear saved directly to the root in the shape a holder enrollment has, or any
// root or registry change since the observation makes the call fail without overwriting another clear, an ambiguous
// reply returns no enrollment whether or not the CAS applied, and a later call enrolls only if no clear is in the
// root. Every party reads targets; none writes one.
//
// Control: both attachments hold receipts for all three anchors at once, which the fixture's backend grants as an
// expired or misbound lease could allow. Receipts are not fences and decide nothing.
func TestEnrollHandoffClearContention(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	drain := hpConfig{kind: model.KindDrainMember, mode: storage.ExecutionMode_EXECUTION_MODE_PUBLICATION}
	succ := heSucc{kind: model.KindDrainMember, mode: storage.ExecutionMode_EXECUTION_MODE_PUBLICATION}
	registryLoc := newLayout(hpScope).location(lifetimesName)
	savedOp := uuid.New()

	tests := []struct {
		name string
		// arm installs the interference before the call; rival is a second attachment of the same domain.
		arm     func(t *testing.T, s *heStore, p scopeCells, f *heFixture, rival *dispatchClient)
		outcome heOutcome
		kind    errors.Type
		// holds is whose clear the root holds after the call.
		holds heHolder
		// retryErr reports that a fresh call with a fresh operation ID is refused, with retryKind.
		retryErr  bool
		retryKind errors.Type
	}{
		{
			name: "Error: a competing successor enrolls first",
			arm: func(t *testing.T, s *heStore, p scopeCells, f *heFixture, rival *dispatchClient) {
				s.beforeRoot = func() {
					if _, err := rival.enrollHandoffClear(ctx, handoffEnrollArgs{Predecessor: f.tx, Successor: f.rival, ID: uuid.New()}); err != nil {
						t.Errorf("competing enrollment: %v", err)
					}
				}
			},
			kind: errors.TypePreconditionFailed, holds: heRival, retryErr: true, retryKind: errors.TypeUnsupportedOperation,
		},
		{
			// The hook saves the root itself; it runs no holder route, attachment or incarnation.
			name: "Error: a holder-shaped clear is saved to the root first",
			arm: func(t *testing.T, s *heStore, p scopeCells, f *heFixture, rival *dispatchClient) {
				s.beforeRoot = func() {
					f.attempt.Reservation.Clear = f.enrolled(s.objects[registryLoc].tag)
					f.attempt.Reservation.Clear.OperationId = savedOp.String()
					f.save(t, s, p)
				}
			},
			kind: errors.TypePreconditionFailed, holds: heSaved, retryErr: true, retryKind: errors.TypeUnsupportedOperation,
		},
		{
			// The CAS compares versions, not bytes.
			name: "Error: provider root rewritten with identical bytes before the CAS",
			arm: func(t *testing.T, s *heStore, p scopeCells, f *heFixture, rival *dispatchClient) {
				s.beforeRoot = func() { s.set(p.root, s.objects[p.root].data) }
			},
			kind: errors.TypePreconditionFailed, holds: heNone,
		},
		{
			name: "Error: provider root rewritten after the observation",
			arm: func(t *testing.T, s *heStore, p scopeCells, f *heFixture, rival *dispatchClient) {
				n := 0
				s.onGet = func(s *hpStore, location string) {
					if location == p.root {
						if n++; n == 2 {
							s.onGet = nil
							s.set(p.root, s.objects[p.root].data)
						}
					}
				}
			},
			kind: errors.TypeTemporaryUnavailable, holds: heNone,
		},
		{
			// Outside the exclusive binding a registry write needs no enrollment; the reread before the CAS refuses it.
			name: "Error: registry rewritten with identical bytes after the observation",
			arm: func(t *testing.T, s *heStore, p scopeCells, f *heFixture, rival *dispatchClient) {
				s.onGet = func(s *hpStore, location string) {
					if location == registryLoc {
						s.onGet = nil
						s.set(registryLoc, s.objects[registryLoc].data)
					}
				}
			},
			kind: errors.TypeTemporaryUnavailable, holds: heNone,
		},
		{
			name: "Error: CAS applied but its reply was lost", outcome: heLostReply,
			kind: errors.TypeIndeterminateCommit, holds: heOurs, retryErr: true, retryKind: errors.TypeUnsupportedOperation,
		},
		{
			name: "Error: CAS reply ambiguous and not applied", outcome: heDropped,
			kind: errors.TypeIndeterminateCommit, holds: heNone,
		},
	}
	for _, test := range tests {
		f := newHEFixture(t, ctx, drain, succ)
		s, p := newHEPool(t, ctx, f)
		d := heRecovered(t, ctx, p)
		c := heAttach(t, ctx, d, uuid.New().String(), [3]blob.LeaseID{})
		rival := heAttach(t, ctx, d, uuid.New().String(), [3]blob.LeaseID{})
		if test.arm != nil {
			test.arm(t, s, p, f, rival)
		}
		s.outcome = test.outcome
		id := uuid.New()

		_, err := c.enrollHandoffClear(ctx, handoffEnrollArgs{Predecessor: f.tx, Successor: f.succ, ID: id})
		if err == nil {
			t.Errorf("%s: got err == nil, want err != nil", test.name)
			continue
		}
		// TemporaryUnavailable and an unapplied PreconditionFailed retry a fresh observation; IndeterminateCommit
		// grants no right to send, and the fresh call below decides whether the slot was spent.
		if k := errors.Type(errors.Details(err).GetKind()); k != test.kind {
			t.Errorf("%s: got %v, want %v", test.name, err, test.kind)
		}
		rivalGate, _, _, _ := rival.handoffLeases()
		var wantOp, wantGate string
		switch test.holds {
		case heOurs:
			gate, _, _, _ := c.handoffLeases()
			wantOp, wantGate = id.String(), uuid.UUID(gate).String()
		case heRival:
			wantGate = uuid.UUID(rivalGate).String()
		case heSaved:
			wantOp = savedOp.String()
		}
		end := heClear(t, s, f.tx)
		switch {
		case test.holds == heNone && end != nil:
			t.Errorf("%s: root holds a clear %v, want none", test.name, end)
		case test.holds != heNone && end == nil:
			t.Errorf("%s: root holds no clear, want one", test.name)
		case end != nil && (end.Observed || end.OperationId == id.String() != (test.holds == heOurs) ||
			(wantOp != "" && end.OperationId != wantOp) || (wantGate != "" && end.GateLeaseId != wantGate)):
			t.Errorf("%s: root holds clear %v, not the expected one", test.name, end)
		}
		// Recovery cannot confirm an unsent clear: it stays enrolled, charged and unready until exact readback.
		rerr := (&identityDomain{pool: p}).recover(ctx)
		if (end != nil) != (errors.Type(errors.Details(rerr).GetKind()) == errors.TypeTemporaryUnavailable) || (end == nil && rerr != nil) {
			t.Errorf("%s: recovery got %v with clear %v", test.name, rerr, end)
		}

		_, err = c.enrollHandoffClear(ctx, handoffEnrollArgs{Predecessor: f.tx, Successor: f.succ, ID: uuid.New()})
		switch {
		case err == nil && test.retryErr:
			t.Errorf("%s: fresh call got err == nil, want err != nil", test.name)
		case err != nil && !test.retryErr:
			t.Errorf("%s: fresh call got err == %v, want err == nil", test.name, err)
		case err != nil && errors.Type(errors.Details(err).GetKind()) != test.retryKind:
			t.Errorf("%s: fresh call got %v, want %v", test.name, err, test.retryKind)
		}
		if err != nil {
			if again := heClear(t, s, f.tx); !proto.Equal(again, end) {
				t.Errorf("%s: refused fresh call replaced clear %v with %v", test.name, end, again)
			}
		}
		if s.targetPuts != 0 {
			t.Errorf("%s: made %d target writes, want 0", test.name, s.targetPuts)
		}
	}
}

// TestEnrollHandoffClearRecovery checks that an enrollment is not target confirmation: after an acknowledged
// enrollment, pool recovery stays retryably unready, with every charge in place, until the registry holds exactly the
// enrolled removal at a version other than its If-Match, and only then retires the clear's pending envelope and the
// reservation's retained delta. No state, confirmed or not, makes the clear slot available again.
//
// Preimplementation control: nothing sends the enrolled request, and the returned value grants no right to send it,
// so every enrollment leaves the pool unready, as the "nothing sent" row shows; the durable clear records no
// successor, so no later process can tell whose clear it is. The other rows store registry states directly, as no
// route of this package does.
func TestEnrollHandoffClearRecovery(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	drain := hpConfig{kind: model.KindDrainMember, mode: storage.ExecutionMode_EXECUTION_MODE_PUBLICATION}
	succ := heSucc{kind: model.KindDrainMember, mode: storage.ExecutionMode_EXECUTION_MODE_PUBLICATION}
	registryLoc := newLayout(hpScope).location(lifetimesName)

	tests := []struct {
		name string
		// target stores a registry state after the enrollment, as a send or outside write would; nil sends nothing.
		target  func(s *heStore, f *heFixture)
		wantErr bool
	}{
		{name: "Error: nothing sent", wantErr: true},
		{name: "Error: the installed ticket at a later version", target: func(s *heStore, f *heFixture) { s.set(registryLoc, f.latest) }, wantErr: true},
		{name: "Error: other bytes at a later version", target: func(s *heStore, f *heFixture) { s.set(registryLoc, f.prior) }, wantErr: true},
		{name: "Success: the exact removal at a later version", target: func(s *heStore, f *heFixture) { s.set(registryLoc, f.cleared) }},
	}
	for _, test := range tests {
		f := newHEFixture(t, ctx, drain, succ)
		s, p := newHEPool(t, ctx, f)
		c := heAttach(t, ctx, heRecovered(t, ctx, p), uuid.New().String(), [3]blob.LeaseID{})
		got, err := c.enrollHandoffClear(ctx, handoffEnrollArgs{Predecessor: f.tx, Successor: f.succ, ID: uuid.New()})
		if err != nil {
			t.Fatalf("%s: enrollment: %v", test.name, err)
		}
		free, ops, pending := heBalance(t, ctx, p)
		if test.target != nil {
			test.target(s, f)
		}
		before := s.objects[p.root].tag

		err = (&identityDomain{pool: p}).recover(ctx)
		end := heClear(t, s, f.tx)
		switch {
		case err == nil && test.wantErr:
			t.Errorf("%s: got err == nil, want err != nil", test.name)
		case err != nil && !test.wantErr:
			t.Errorf("%s: got err == %v, want err == nil", test.name, err)
		case err != nil:
			// TemporaryUnavailable keeps the pool unready and tells the caller to retry recovery later.
			if d := errors.Details(err); errors.Type(d.GetKind()) != errors.TypeTemporaryUnavailable || d.GetPermanent() {
				t.Errorf("%s: got %v, want retryable TemporaryUnavailable", test.name, err)
			}
			f2, o2, p2 := heBalance(t, ctx, p)
			if end.GetObserved() || s.objects[p.root].tag != before || f2 != free || o2 != ops || p2 != pending {
				t.Errorf("%s: unconfirmed clear was observed, written or refunded", test.name)
			}
		default:
			r := f.attempt.Reservation
			delta := int64(len(r.Body)-len(r.PriorBody)) - max(0, int64(len(f.cleared)-len(r.PriorBody)))
			f2, o2, p2 := heBalance(t, ctx, p)
			if !end.GetObserved() || end.OperationId != got.id.String() || f2 != free+delta || o2 != ops+1 || p2 != pending+int64(len(r.Body)) {
				t.Errorf("%s: confirmation left clear %v and balance (%d, %d, %d), want observed with (%d, %d, %d)",
					test.name, end, f2, o2, p2, free+delta, ops+1, pending+int64(len(r.Body)))
			}
		}
		_, err = c.enrollHandoffClear(ctx, handoffEnrollArgs{Predecessor: f.tx, Successor: f.succ, ID: uuid.New()})
		if k := errors.Type(errors.Details(err).GetKind()); k != errors.TypeUnsupportedOperation {
			t.Errorf("%s: later enrollment got %v, want UnsupportedOperation", test.name, err)
		}
		if s.targetPuts != 0 {
			t.Errorf("%s: made %d target writes, want 0", test.name, s.targetPuts)
		}
	}
}

// heClock is a manual clock that a row's Store and heStore's acquisition timing share. Only the row advances it.
// heStore grants every acquisition, so no Store path under test retries a busy lease, and a sleep fails the test.
type heClock struct {
	t *testing.T
	// at is the clock's current instant.
	at time.Time
}

// now returns the clock's current instant.
func (c *heClock) now() time.Time { return c.at }

// sleep fails the test and refuses: nothing under test may wait.
func (c *heClock) sleep(context.Context, time.Duration) error {
	c.t.Errorf("unexpected Store sleep at %v", c.at)
	return errors.New("unexpected Store sleep")
}

// heStoreCheck runs, at the injected clock's instant, the actual Store checks a successor's handoff work in
// Reserve's paired section must pass: the section's liveness, Reserve's admitted-deadline check of the successor's
// admitted deadline under the section's server-time proof, and the section's own reservation-deadline check. It
// returns the first refusal, or nil.
func heStoreCheck(ctx context.Context, st *Store, sec *section, admitted time.Time) error {
	if err := sec.live(); err != nil {
		return err
	}
	if err := st.admittedDeadline(ctx, admitted, admitted, sec.proof); err != nil {
		return err
	}
	return sec.checkReserveDeadline(admitted)
}

// TestEnrollHandoffClearReceiptGap is a preimplementation negative control: the probe's local receipts and the
// successor's settled identity are insufficient authority for an enrollment. Each row acquires the receipts through
// the actual Store's own lane and paired section, waitLane and enter, on an attachment of the pool, with the Store's
// clock and heStore's acquisition timing on one injected manual clock. It then puts the section or the clock in a state
// in which heStoreCheck, the actual Store's checks, refuses, and calls the probe, under the test's context because the
// probe takes no section, with the receipts that state left behind.
//
// A Success row whose Store check refuses records the gap rather than desired behavior: the probe enrolls a clear
// naming the Store section's gate although the Store would refuse to act, and a conforming implementation must refuse
// it. Every such enrollment writes no target and makes no lease request, leaves the predecessor's reservation installed
// and every charge in place, leaves fresh pool recovery retryably unready without a root write, and makes a later
// enrollment UnsupportedOperation, so nothing can then send, replace or retract the unsent clear. Only releasing the
// receipts, as a section close without an outstanding write does, makes the probe refuse.
//
// Provenance: heStore grants and never expires leases, so these rows show nothing about Azure lease expiry, exclusion
// or the server's view of a lease. They rely only on the Store's local certain-hold bounds, its section budget, close
// and outstanding-write rule, and its server-time proof calibrated from the gate's Date. Reserve's identity reload,
// credential proof and handoff are not run: no admitted successor call exists for the probe to take part in.
func TestEnrollHandoffClearReceiptGap(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	drain := hpConfig{kind: model.KindDrainMember, mode: storage.ExecutionMode_EXECUTION_MODE_PUBLICATION}
	succ := heSucc{kind: model.KindDrainMember, mode: storage.ExecutionMode_EXECUTION_MODE_PUBLICATION}
	registryLoc := newLayout(hpScope).location(lifetimesName)
	statusLoc := func(f *heFixture) string { return newLayout(hpScope).location(statusName(f.tx)) }
	ambiguous := errors.E(ctx, errors.CatConflict, errors.TypeIndeterminateCommit, errors.New("reply lost"))

	tests := []struct {
		name string
		// offset places the clock relative to the successor's admitted deadline when the lane and section are acquired.
		offset time.Duration
		// after advances the clock or ends the section after acquisition, before the checks and the call.
		after func(clk *heClock, sec *section)
		// storeKind and storePermanent are heStoreCheck's first refusal; a zero storeKind means every check passes.
		storeKind      errors.Type
		storePermanent bool
		// lapsed is how many of the gate, pointer and lane leases are past the Store's certain local hold.
		lapsed int
		// released is the number of lease releases the row's section close makes before the call.
		released int
		wantErr  bool
		kind     errors.Type
	}{
		{name: "Success: live section and lane before the successor's admitted deadline", offset: -time.Hour},
		{
			// The section's budget ends before any lease's certain hold, so every lease may still be held.
			name: "Success: probe enrolls after the Store's section budget is spent", offset: -time.Hour,
			after:     func(clk *heClock, sec *section) { clk.at = clk.at.Add(11 * time.Second) },
			storeKind: errors.TypeTemporaryUnavailable,
		},
		{
			name: "Success: probe enrolls after every lease's certain local hold has passed", offset: -time.Hour,
			after:     func(clk *heClock, sec *section) { clk.at = clk.at.Add(61 * time.Second) },
			storeKind: errors.TypeTemporaryUnavailable, lapsed: 3,
		},
		{
			// An outstanding write keeps both leases until they expire on the server, so close releases nothing.
			name: "Success: probe enrolls after its section closed with a write outstanding", offset: -time.Hour,
			after: func(clk *heClock, sec *section) {
				_ = sec.note(ambiguous)
				sec.close(ctx)
			},
			storeKind: errors.TypeCanceled,
		},
		{
			name: "Success: probe enrolls for a successor past its admitted deadline", offset: time.Minute,
			storeKind: errors.TypeDeadlineExceeded, storePermanent: true,
		},
		{
			name: "Error: section closed and released its leases", offset: -time.Hour,
			after:     func(clk *heClock, sec *section) { sec.close(ctx) },
			storeKind: errors.TypeCanceled, released: 2,
			wantErr: true, kind: errors.TypeTemporaryUnavailable,
		},
	}
	for _, test := range tests {
		f := newHEFixture(t, ctx, drain, succ)
		s, p := newHEPool(t, ctx, f)
		var identity storage.IdentityRecord
		if err := decodeRecord(ctx, f.cells[f.succ].Create.Body, &identity); err != nil {
			t.Fatal(err)
		}
		admitted := identity.GetAdmittedDeadline().AsTime()
		clk := &heClock{t: t, at: admitted.Add(test.offset)}
		s.now = clk.now
		c, err := heRecovered(t, ctx, p).bindCanonical(ctx, ControlAttachArgs{Scope: hpScope, Incarnation: uuid.New().String(), RetainedControlBytes: hpCapacity})
		if err != nil {
			t.Fatal(err)
		}
		st := &Store{control: c, gateWait: noop.Float64Histogram{}, clock: clock{now: clk.now, sleep: clk.sleep}, args: NewArgs{
			ClockPolicy: bcPolicy(0, 0, time.Minute, 10*time.Minute), PairedSection: 10 * time.Second, MaximumLifetime: 24 * time.Hour,
			PublicationWait: time.Second,
		}}
		st.layout = newLayout(hpScope)
		lane, err := st.waitLane(ctx)
		if err != nil {
			t.Fatalf("%s: lane: %v", test.name, err)
		}
		sec, err := st.enter(ctx, true)
		if err != nil {
			t.Fatalf("%s: section: %v", test.name, err)
		}
		if test.after != nil {
			test.after(clk, sec)
		}
		lapsed := 0
		for _, h := range [...]held{sec.gate, sec.pointer, lane} {
			if !clk.now().Before(h.expires) {
				lapsed++
			}
		}
		if lapsed != test.lapsed || s.releases != test.released || s.leases != 3 {
			t.Errorf("%s: %d leases lapsed, %d releases and %d acquisitions, want %d, %d and 3",
				test.name, lapsed, s.releases, s.leases, test.lapsed, test.released)
		}
		// The kind is what the Store's caller branches on: TemporaryUnavailable and Canceled end this section's work,
		// and a permanent DeadlineExceeded ends the successor's reservation.
		serr := heStoreCheck(ctx, st, sec, admitted)
		if d := errors.Details(serr); (serr == nil) != (test.storeKind == 0) || serr != nil &&
			(errors.Type(d.GetKind()) != test.storeKind || d.GetPermanent() != test.storePermanent) {
			t.Errorf("%s: Store check got %v, want %v (permanent %t)", test.name, serr, test.storeKind, test.storePermanent)
		}

		registry, status := s.objects[registryLoc], s.objects[statusLoc(f)]
		free, ops, pending := heBalance(t, ctx, p)
		reads := s.reads
		id := uuid.New()
		got, err := c.enrollHandoffClear(ctx, handoffEnrollArgs{Predecessor: f.tx, Successor: f.succ, ID: id})
		if r := s.objects[registryLoc]; s.targetPuts != 0 || s.leases != 3 || r.tag != registry.tag || !bytes.Equal(r.data, f.registry) ||
			s.objects[statusLoc(f)].tag != status.tag {
			t.Errorf("%s: call made %d target writes or %d acquisitions, or changed the installed registry or status",
				test.name, s.targetPuts, s.leases-3)
		}
		end := heClear(t, s, f.tx)
		switch {
		case err == nil && test.wantErr:
			t.Errorf("%s: got err == nil, want err != nil", test.name)
		case err != nil && !test.wantErr:
			t.Errorf("%s: got err == %v, want err == nil", test.name, err)
		case err != nil:
			// TemporaryUnavailable sends the caller back for fresh receipts; it refused before any I/O.
			if k := errors.Type(errors.Details(err).GetKind()); k != test.kind || s.reads != reads || s.rootPuts != 0 || end != nil {
				t.Errorf("%s: got %v after %d reads and %d root writes with clear %v, want %v before I/O",
					test.name, err, s.reads-reads, s.rootPuts, end, test.kind)
			}
			if rerr := (&identityDomain{pool: p}).recover(ctx); rerr != nil {
				t.Errorf("%s: recovery without a clear got %v, want nil", test.name, rerr)
			}
		default:
			want := uuid.UUID(sec.gate.id).String()
			if got.gate != sec.gate.id || got.lane != lane.id || got.pointer != sec.pointer.id || end == nil || end.Observed ||
				end.OperationId != id.String() || end.GateLeaseId != want || s.rootPuts != 1 {
				t.Errorf("%s: got enrollment %+v and clear %v, want an unobserved clear under the Store section's gate %s",
					test.name, got, end, want)
			}
			if f2, o2, p2 := heBalance(t, ctx, p); f2 != free || o2 != ops || p2 != pending {
				t.Errorf("%s: balance (%d, %d, %d) after enrollment, want unchanged (%d, %d, %d)", test.name, f2, o2, p2, free, ops, pending)
			}
			// Recovery stays retryably unready: nothing sends the clear, and nothing else may.
			enrolled := s.objects[p.root]
			rerr := (&identityDomain{pool: p}).recover(ctx)
			if d := errors.Details(rerr); rerr == nil || errors.Type(d.GetKind()) != errors.TypeTemporaryUnavailable || d.GetPermanent() ||
				s.objects[p.root].tag != enrolled.tag {
				t.Errorf("%s: recovery got %v or wrote the root, want retryable TemporaryUnavailable without a write", test.name, rerr)
			}
			_, err = c.enrollHandoffClear(ctx, handoffEnrollArgs{Predecessor: f.tx, Successor: f.succ, ID: uuid.New()})
			if k := errors.Type(errors.Details(err).GetKind()); k != errors.TypeUnsupportedOperation || !proto.Equal(heClear(t, s, f.tx), end) {
				t.Errorf("%s: later enrollment got %v, want UnsupportedOperation with the clear unchanged", test.name, err)
			}
		}
		if s.targetPuts != 0 || s.objects[registryLoc].tag != registry.tag {
			t.Errorf("%s: target registry written", test.name)
		}
		if sec.ctx.Err() == nil {
			sec.close(ctx)
		}
		st.release(ctx, lane)
	}
}
