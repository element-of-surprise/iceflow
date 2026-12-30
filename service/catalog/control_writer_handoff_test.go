package catalog_test

import (
	"bytes"
	"fmt"
	"maps"
	"testing"
	"time"
	"uuid"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"google.golang.org/protobuf/proto"
)

// cwPool is the provider pool root's name in a cwHandoff's own fake Blob backend.
const cwPool = "pool.pb"

// TestControlWriterHandoff is a preimplementation gate for cross-incarnation handoff of the reservation that the first
// limited-dispatch DrainMember writer leaves after its Pin is refused at registry insertion. It is not a takeover route
// and admits no production writer. It extends TestControlWriterRestart's evidence to the clear itself: after the
// refused Pin, an unrelated DrainMember successor's identification and a recovery that leaves no pending, reserved or
// held funding, the original holder releases its ticket. Its attachment enrolls the exact registry clearance in the
// provider root and sends that clearance once, under its gate lease and the installed registry's ETag, and the fake
// backend loses the clearance's reply or the clearance itself. The original Store then stops, by Close rather than a
// crash, and a fresh Store attaches to a fresh recovery domain over the same pool, attempts its recovery and, after the
// original ticket's hard deadline, makes one Reserve of the successor. Rows observe only the physical journals of both
// fake backends, the durable target and provider objects and the pool's balance.
//
// A clear the backend applied before its reply was lost is confirmed by the original's own readback, which finds the
// registry's exact cleared bytes at a new ETag, so its release succeeds and releases its lane, pointer and gate leases.
// That readback does not inform the provider: the enrollment stays unobserved until the first fresh recovery confirms
// it from the same bytes, with one provider write and no target write, and the successor then installs its own
// reservation over the cleared registry. In every other row the readback finds the installed ETag, the release returns
// IndeterminateCommit and the original keeps those leases unreleased. A dropped clear, which the backend never
// evaluates, leaves the registry's bytes and ETag and an unobserved enrollment, so every fresh recovery is refused,
// retryably and without a write, and the fresh attachment's successor Reserve is refused before any I/O; nothing
// replays the clear. Two held rows have the backend evaluate the same in-flight request only after the original stopped
// and the first fresh recovery was refused, and nothing else is journaled from the start of that interval through the
// evaluation. While the original's unreleased gate lease is live, the backend evaluates and applies it, and a second
// recovery confirms it, then admits the successor. Once that lease has expired, with no other lease or write on the
// registry, the backend evaluates it and answers 412 LeaseNotPresentWithBlobOperation without applying it: the
// registry keeps its bytes and ETag, and recovery and the successor stay refused. Every row also requires that the
// original's stop and the fresh attachment journal nothing on either backend, that every recovery sends the target
// only reads, that the original's terminal status and intent are unchanged, and that the clear was sent once, evaluated
// at most once and applied only in the success rows. After that send the original sends only its one readback of the
// registry and, when that readback confirmed the clear, its three lease releases, the only later operation carrying its
// gate lease.
//
// The live condition that must fence a delayed original clear from a successor is the target's: the clear is
// conditioned on the installed registry ETag and on the original's gate lease on control/lifetimes.pb, which an
// ambiguous write deliberately leaves unreleased. A successor's section can acquire the gate only after that lease
// expired at the server, and its registry installation changes the ETag. The clear must therefore be refused once the
// registry's active lease is no longer the original's, and also once its ETag has changed. These rows exercise only the
// lease half, in the fake's form, with the installed ETag still in place. The ETag half is required but not exercised
// here: no row lets a successor acquire the gate or install over the registry before a delayed clear is evaluated.
// The rows also rely on a provider-local condition: a fresh attachment cannot become ready, and so cannot reserve,
// while the enrolled clear is unconfirmed. They do not establish Azure's precedence and timing for a write carrying an
// expired or superseded lease, the server's clock or lease expiry, that no delayed renewal carrying the original lease
// is in flight (Azure renews an expired lease whose blob was neither modified nor leased again), exclusive possession
// of the provider root or deployment control, process crash, partition or real network delay behavior, generation
// authority or process incarnation, or any route that resolves a dropped clear.
func TestControlWriterHandoff(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// reply is the fate of the original's one clear send when it is not held.
		reply fakeReply
		// hold keeps the clear in flight, loses its reply to the original, and has the backend evaluate it only after the
		// fresh attachment's first recovery was refused.
		hold bool
		// expire lets the gate lease the held clear carries expire before the backend evaluates it.
		expire  bool
		wantErr bool
	}{
		{name: "Success: a clear applied with its reply lost is confirmed by fresh recovery, which admits the successor", reply: fakeLost},
		{name: "Success: a clear applied in flight under its live gate lease after the original stopped is confirmed by a later recovery", hold: true},
		{name: "Error: a dropped clear stays enrolled and unresolved, refusing fresh recovery and the successor without replay", reply: fakeDropped, wantErr: true},
		{name: "Error: a clear arriving after its gate lease expired is refused by the target and stays unresolved", hold: true, expire: true, wantErr: true},
	}
	for _, test := range tests {
		ctx := t.Context()
		e := newGGEnv(t, ggOptions{})
		h := handoffProvider(t, e, 12)
		s := h.s
		registry := e.fb.name(crRegistry)
		start := e.fb.clock.Now()
		genesis, _ := e.fb.object(crRegistry)
		x := pcTx{t: t, e: e.rcEnv, p: rcProcess{s: s}, principal: newTestPrincipal()}
		x.cmd = rcDrain(t, x.principal, "node-a", start.Add(9*time.Minute))
		e.access.policy.allow(x.principal, "read", x.cmd.Kind())
		x.identify(start)
		ticket, err := s.Reserve(ctx, catalog.ReserveArgs{Identity: x.id, Command: x.cmd,
			Credential: e.access.credential(x.principal), Deadline: start.Add(4 * time.Minute)})
		if err != nil {
			t.Fatalf("TestControlWriterHandoff(%s): Reserve: %v", test.name, err)
		}
		x.plan = catalog.ExecutionPlan{ConstraintGraph: pcGraph(t)}
		holder := ggRegistry(t, e).GetReservation().GetHolderIncarnation()
		e.pubs.policy.allow(e.pubs.process(holder), rcStage(catalog.StageAdmission))
		if err := x.tryPin(catalog.PinArgs{Kind: catalog.PinWriter, Deadline: start.Add(3 * time.Minute), Reservation: &ticket}); err == nil {
			t.Fatalf("TestControlWriterHandoff(%s): unexpected writer pin", test.name)
		}
		statusRel := "transactions/" + string(x.id.Transaction) + "/status.pb"
		intentRel := "transactions/" + string(x.id.Transaction) + "/attempts/1/intent.pb"
		failed, _ := e.fb.object(statusRel)
		intentObj, _ := e.fb.object(intentRel)

		// The successor is identified while the original attachment is ready, so the fresh attachment's only work is
		// its one Reserve. Its admitted deadline outlasts the original ticket's.
		y := pcTx{t: t, e: e.rcEnv, p: rcProcess{s: s}, principal: newTestPrincipal()}
		y.cmd = rcDrain(t, y.principal, "node-b", start.Add(9*time.Minute))
		e.access.policy.allow(y.principal, "read", y.cmd.Kind())
		if y.id, err = s.Identify(ctx, catalog.IdentityArgs{Command: y.cmd, Credential: e.access.credential(y.principal),
			Deadline: start.Add(9 * time.Minute)}); err != nil {
			t.Fatalf("TestControlWriterHandoff(%s): successor Identify: %v", test.name, err)
		}
		yStatusRel := "transactions/" + string(y.id.Transaction) + "/status.pb"
		identified, _ := e.fb.object(yStatusRel)
		if err := h.recoverPool(); err != nil {
			t.Fatalf("TestControlWriterHandoff(%s): recovery before the clear: %v", test.name, err)
		}
		funded := h.balance()
		if funded[1] != 0 || funded[2] != 0 || funded[3] != 0 {
			t.Fatalf("TestControlWriterHandoff(%s): the refused Pin left pending, reserved or held funding: %v", test.name, funded)
		}
		held, _ := e.fb.object(crRegistry)
		if r := ggRegistry(t, e).GetReservation(); r.GetTicketId() != ticket.ID || r.GetHolderIncarnation() != ticket.Holder {
			t.Fatalf("TestControlWriterHandoff(%s): registry before the clear is not the original reservation: %v", test.name, r)
		}
		want := &storage.LifetimesRecord{}
		if err := proto.Unmarshal(held.Data, want); err != nil {
			t.Fatal(err)
		}
		want.Reservation = nil
		want.Revision++

		// The original holder's one clear.
		isClear := func(r fakeRequest) bool { return r.Client == "borrow" && r.Op == fakePut && r.Name == registry }
		var armed *fakeArmed
		if test.hold {
			armed = e.fb.arm(fakeFault{Match: isClear, Hold: true})
		} else {
			e.fb.arm(fakeFault{Match: isClear, Reply: test.reply})
		}
		mark, cellsMark := len(e.fb.events()), len(h.cells.events())
		if test.hold {
			call := chGo(ctx, func() error { return s.ReleaseReservation(ctx, ticket) })
			armed.InFlight()
			armed.Respond(fakeLost)
			err = call.wait(t)
		} else {
			err = s.ReleaseReservation(ctx, ticket)
		}
		// Only a clear the backend applied before the reply was lost is confirmed by the original's own readback.
		appliedNow := !test.hold && test.reply == fakeLost
		if appliedNow && err != nil || !appliedNow && fakeTypeOf(err) != errors.TypeIndeterminateCommit {
			t.Fatalf("TestControlWriterHandoff(%s): release: %v", test.name, err)
		}
		writes := cwWrites(e.fb.events()[mark:], func(fakeRequest) bool { return true })
		if len(writes) != 1 || !isClear(writes[0].Request) || writes[0].Request.IfMatch != held.ETag || writes[0].Request.Lease == (blob.LeaseID{}) {
			t.Fatalf("TestControlWriterHandoff(%s): release sent %v, want one leased clear of %s", test.name, writes, held.ETag)
		}
		clear := writes[0]
		gate := clear.Request.Lease
		acquired := false
		for _, ev := range e.fb.events()[mark:clear.Seq] {
			acquired = acquired || ev.Kind == fakeApplied && ev.Request.Client == "borrow" && ev.Request.Op == fakeAcquire &&
				ev.Request.Name == registry && ev.Request.Lease == gate && ev.Status/100 == 2
		}
		if !acquired {
			t.Fatalf("TestControlWriterHandoff(%s): the clear's lease %v is not the gate the release acquired", test.name, gate)
		}
		enrolled := cwWrites(h.cells.events()[cellsMark:], func(fakeRequest) bool { return true })
		if len(enrolled) != 1 || enrolled[0].Request.Client != "p" {
			t.Fatalf("TestControlWriterHandoff(%s): release wrote the provider %v, want one enrollment", test.name, enrolled)
		}
		f := cwFirst(t, h.cells, string(x.id.Transaction))
		if c := f.GetReservation().GetClear(); c == nil || c.Observed || c.IfMatch != string(held.ETag) || c.GateLeaseId != uuid.UUID(gate).String() ||
			c.Size != clear.Request.Size || !bytes.Equal(c.Sha256, clear.Request.Digest[:]) {
			t.Fatalf("TestControlWriterHandoff(%s): enrolled clear %v does not match the sent clear %v", test.name, c, clear)
		}
		if !bytes.Equal(f.GetReservation().GetPriorBody(), genesis.Data) || !bytes.Equal(f.GetReservation().GetBody(), held.Data) {
			t.Fatalf("TestControlWriterHandoff(%s): the enrollment's reservation does not install over the genesis registry", test.name)
		}
		if err := cwRegistry(e, held, want, appliedNow); err != nil {
			t.Fatalf("TestControlWriterHandoff(%s): after release: %v", test.name, err)
		}
		if b := h.balance(); b != funded {
			t.Fatalf("TestControlWriterHandoff(%s): the unobserved clear moved funding from %v to %v", test.name, funded, b)
		}

		// The original stops and a fresh attachment attempts recovery. Neither Close nor the new attachment does I/O.
		mark, cellsMark = len(e.fb.events()), len(h.cells.events())
		fresh, recoverFresh, err := h.reattach()
		if err != nil {
			t.Fatalf("TestControlWriterHandoff(%s): reattach: %v", test.name, err)
		}
		if got, gotCells := e.fb.events()[mark:], h.cells.events()[cellsMark:]; len(got) != 0 || len(gotCells) != 0 {
			t.Fatalf("TestControlWriterHandoff(%s): reattach journaled %v on the target and %v on the provider", test.name, got, gotCells)
		}
		attempts := []bool{appliedNow}
		if test.hold {
			attempts = append(attempts, !test.expire)
		}
		for i, confirms := range attempts {
			if i == 1 {
				// Only the backend's one evaluation of the held clear may be journaled from here through Apply.
				mark, cellsMark = len(e.fb.events()), len(h.cells.events())
				o, _ := e.fb.object(crRegistry)
				if test.expire {
					e.fb.clock.Advance(16 * time.Second)
					o, _ = e.fb.object(crRegistry)
				}
				if o.Lease != gate || o.Leased == test.expire || o.ETag != held.ETag {
					t.Fatalf("TestControlWriterHandoff(%s): before the late clear the registry %s holds lease %v (active %t)",
						test.name, o.ETag, o.Lease, o.Leased)
				}
				late := armed.Apply()
				got := e.fb.events()[mark:]
				if len(got) != 1 || got[0].Seq != late.Seq || late.Kind != fakeApplied || late.Request.Call != clear.Request.Call ||
					late.Request.Client != clear.Request.Client || late.Request.Seq != clear.Request.Seq || len(h.cells.events()) != cellsMark {
					t.Fatalf("TestControlWriterHandoff(%s): around the late clear the target journaled %v and the provider %v",
						test.name, got, h.cells.events()[cellsMark:])
				}
				// The backend evaluates the late clear either way; it applies it only while the original's lease is live.
				if code := "LeaseNotPresentWithBlobOperation"; test.expire && (late.Status != 412 || late.Code != code) || !test.expire && late.Status/100 != 2 {
					t.Fatalf("TestControlWriterHandoff(%s): the backend evaluated the late clear as %d %s", test.name, late.Status, late.Code)
				}
				if err := cwRegistry(e, held, want, !test.expire); err != nil {
					t.Fatalf("TestControlWriterHandoff(%s): after the late clear's evaluation: %v", test.name, err)
				}
			}
			mark, cellsMark = len(e.fb.events()), len(h.cells.events())
			err := recoverFresh()
			if (err == nil) != confirms || err != nil && (fakeTypeOf(err) != errors.TypeTemporaryUnavailable || errors.Is(err, errors.ErrPermanent)) {
				t.Fatalf("TestControlWriterHandoff(%s): fresh recovery %d: %v", test.name, i+1, err)
			}
			if err := cwReadsOnly(e.fb.events()[mark:]); err != nil {
				t.Fatalf("TestControlWriterHandoff(%s): fresh recovery %d: %v", test.name, i+1, err)
			}
			saved := cwWrites(h.cells.events()[cellsMark:], func(fakeRequest) bool { return true })
			if confirms && (len(saved) != 1 || saved[0].Request.Client != "restart") || !confirms && len(saved) != 0 {
				t.Fatalf("TestControlWriterHandoff(%s): fresh recovery %d wrote the provider %v", test.name, i+1, saved)
			}
		}
		observed := cwFirst(t, h.cells, string(x.id.Transaction)).GetReservation().GetClear().GetObserved()
		if observed == test.wantErr {
			t.Fatalf("TestControlWriterHandoff(%s): the enrolled clear is observed %t after fresh recovery", test.name, observed)
		}
		cleared := h.balance()
		wantBalance := funded
		if !test.wantErr {
			reg, _ := e.fb.object(crRegistry)
			freed := int64(len(held.Data)-len(genesis.Data)) - max(0, int64(len(reg.Data)-len(genesis.Data)))
			wantBalance[0] -= freed
			wantBalance[4] += freed
		}
		if cleared != wantBalance {
			t.Fatalf("TestControlWriterHandoff(%s): fresh recovery left funding %v, want %v from %v", test.name, cleared, wantBalance, funded)
		}

		// One Reserve of the unrelated successor through the fresh attachment, after the original ticket's expiry.
		e.fb.clock.Advance(5 * time.Minute)
		if now := e.fb.clock.Now(); !now.After(ticket.Deadline) || !now.After(ticket.ExpiresAt) || !now.Before(y.id.Deadline) {
			t.Fatalf("TestControlWriterHandoff(%s): the successor would not follow the original ticket's expiry", test.name)
		}
		prior, _ := e.fb.object(crRegistry)
		mark, cellsMark = len(e.fb.events()), len(h.cells.events())
		next, err := fresh.Reserve(ctx, catalog.ReserveArgs{Identity: y.id, Command: y.cmd,
			Credential: e.access.credential(y.principal), Deadline: y.id.Deadline})
		if (err != nil) != test.wantErr {
			t.Fatalf("TestControlWriterHandoff(%s): successor Reserve: %v", test.name, err)
		}
		if test.wantErr {
			if fakeTypeOf(err) != errors.TypeTemporaryUnavailable || errors.Is(err, errors.ErrPermanent) || len(e.fb.events()) != mark ||
				len(h.cells.events()) != cellsMark {
				t.Fatalf("TestControlWriterHandoff(%s): successor Reserve: %v after %d target and %d provider events, want a retryable refusal before any I/O",
					test.name, err, len(e.fb.events())-mark, len(h.cells.events())-cellsMark)
			}
			if o, _ := e.fb.object(yStatusRel); o.ETag != identified.ETag {
				t.Fatalf("TestControlWriterHandoff(%s): the refused successor's status changed", test.name)
			}
			if err := cwRegistry(e, held, want, false); err != nil {
				t.Fatalf("TestControlWriterHandoff(%s): after the refused successor: %v", test.name, err)
			}
			if b := h.balance(); b != funded {
				t.Fatalf("TestControlWriterHandoff(%s): the refused successor moved funding from %v to %v", test.name, funded, b)
			}
		} else {
			r := cwReserved{tx: y.id.Transaction, identified: identified, ticket: next, events: e.fb.events()[mark:]}
			if err := checkSuccessor(e, "cold-store", prior, r, true); err != nil {
				t.Fatalf("TestControlWriterHandoff(%s): successor: %v", test.name, err)
			}
			if checkSuccessor(e, "cold-store", prior, r, false) == nil {
				t.Fatalf("TestControlWriterHandoff(%s): the successor also satisfies the opposite expectation", test.name)
			}
			mark, cellsMark = len(e.fb.events()), len(h.cells.events())
			if err := h.recoverPool(); err != nil {
				t.Fatalf("TestControlWriterHandoff(%s): recovery after the successor: %v", test.name, err)
			}
			if err := cwReadsOnly(e.fb.events()[mark:]); err != nil {
				t.Fatalf("TestControlWriterHandoff(%s): recovery after the successor: %v", test.name, err)
			}
			for _, w := range cwWrites(h.cells.events()[cellsMark:], func(fakeRequest) bool { return true }) {
				if w.Request.Client != "restart" {
					t.Fatalf("TestControlWriterHandoff(%s): recovery after the successor left %v on the provider", test.name, w)
				}
			}
			if after := h.balance(); cwTotal(after) != cwTotal(cleared) || after[1] != 0 || after[2] == 0 || after[3] != 0 {
				t.Fatalf("TestControlWriterHandoff(%s): the successor moved funding from %v to %v", test.name, cleared, after)
			}
		}

		// The original's terminal records, its one clear and its silence after it.
		if o, _ := e.fb.object(statusRel); o.ETag != failed.ETag {
			t.Fatalf("TestControlWriterHandoff(%s): the original terminal status changed", test.name)
		}
		if o, _ := e.fb.object(intentRel); o.ETag != intentObj.ETag {
			t.Fatalf("TestControlWriterHandoff(%s): the original intent changed", test.name)
		}
		events := e.fb.events()
		sends := e.fb.journal(fakeSent, func(r fakeRequest) bool { return r.Op == fakePut && r.Name == registry && r.IfMatch == held.ETag })
		// The backend evaluates a clear it did not drop exactly once; only an evaluation under the live gate applies it.
		var evaluated, applied int
		for _, ev := range events {
			if ev.Kind == fakeApplied && ev.Request.Client == clear.Request.Client && ev.Request.Seq == clear.Request.Seq {
				evaluated++
				if ev.Status/100 == 2 {
					applied++
				}
			}
		}
		wantEvaluated, wantApplied := 1, 1
		if test.reply == fakeDropped {
			wantEvaluated = 0
		}
		if test.wantErr {
			wantApplied = 0
		}
		if len(sends) != 1 || sends[0].Seq != clear.Seq || evaluated != wantEvaluated || applied != wantApplied {
			t.Fatalf("TestControlWriterHandoff(%s): the clear was sent %d times, evaluated %d times and applied %d times, want 1, %d and %d",
				test.name, len(sends), evaluated, applied, wantEvaluated, wantApplied)
		}
		// Journal Seq is one more than the entry's index, so events[clear.Seq:] follows the clear's send.
		var readbacks int
		released := map[string]bool{}
		for _, ev := range events[clear.Seq:] {
			r := ev.Request
			switch {
			case ev.Kind != fakeSent || r.Client != "borrow" && r.Lease != gate:
			case r.Client == "borrow" && r.Op == fakeGet && r.Name == registry:
				readbacks++
			case r.Client == "borrow" && r.Op == fakeRelease && appliedNow && !released[r.Name] && (r.Name != registry || r.Lease == gate):
				released[r.Name] = true
			default:
				t.Fatalf("TestControlWriterHandoff(%s): %v followed the original's clear", test.name, ev)
			}
		}
		wantReleased := map[string]bool{}
		if appliedNow {
			for _, rel := range []string{"control/publication", "catalog/current.pb", crRegistry} {
				wantReleased[e.fb.name(rel)] = true
			}
		}
		if readbacks != 1 || !maps.Equal(released, wantReleased) {
			t.Fatalf("TestControlWriterHandoff(%s): after its clear the original read the registry %d times and released %v, want once and %v",
				test.name, readbacks, released, wantReleased)
		}
	}
}

// cwHandoff is an original Store attached through a private limited dispatcher over a ggEnv's catalog, with read-only
// views of its provider pool and constructors for fresh attachments.
type cwHandoff struct {
	// s is the original Store, attached through the target fake Blob client "borrow".
	s *catalog.Store
	// cells is the provider's own fake Blob backend, holding the pool root at cwPool.
	cells *fakeBlob
	// recoverPool runs one recovery pass of the pool through the clients named "restart", apart from any attachment.
	recoverPool func() error
	// balance reads the pool's retained, pending, reserved, held and free bytes through the same clients.
	balance func() [5]int64
	// reattach closes s, then opens a fresh Store attached through the target client "cold-store" to a fresh recovery
	// domain over the pool, without I/O. It returns that Store and the domain's recovery, which the caller runs and may
	// repeat; until a run succeeds, the domain refuses every operation of the Store's attachment before any I/O. It may
	// be called once.
	reattach func() (*catalog.Store, func() error, error)
	// peer opens a separate Store and recovery domain over the restart pool, using a previously unused target client
	// name. It does not close any Store or run recovery.
	peer func(string) (*catalog.Store, func() error, error)
}

// handoffProvider is providerWithDeps with e's own dependencies, except that its fresh attachment is opened before its
// recovery and whatever that recovery's result, and the provider's backend is returned for its journal and root.
func handoffProvider(t *testing.T, e *ggEnv, leases int) cwHandoff {
	t.Helper()
	return wrappedHandoffProvider(t, e, leases, nil)
}

// wrappedHandoffProvider optionally wraps the original Store's attachment. Recovery and the fresh Store always use
// the unwrapped limited implementation.
func wrappedHandoffProvider(t *testing.T, e *ggEnv, leases int, wrap func(catalog.ControlClient) catalog.ControlClient) cwHandoff {
	t.Helper()
	ctx := t.Context()
	cells := newFakeBlob(t, "provider", "p")
	cells.seed(cwPool, chMarshal(t, &dispatch.ScopeCells{FormatVersion: 1, Account: e.scope.Account, Container: e.scope.Container, Prefix: e.scope.Prefix, Capacity: e.capacity}))
	p := catalog.ProbeScopePool(cells.client("p", 1), e.fb.client("recover", 1), cells.location(cwPool), e.scope, e.capacity)
	d := catalog.ProbeIdentityDomain(p)
	if err := catalog.ProbeStartIdentity(d, ctx); err != nil {
		t.Fatal(err)
	}
	open := func(dispatcher storeIdentityDispatch) (*catalog.Store, error) {
		args := e.args(uuid.New().String())
		args.Dependencies.Control = dispatcher
		s, err := catalog.New(ctx, args)
		if err != nil {
			return nil, err
		}
		t.Cleanup(func() {
			if err := s.Close(context.Background()); err != nil {
				t.Error(err)
			}
		})
		s.SetTestClock(e.fb.clock.Now, func(ctx context.Context, d time.Duration) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			e.fb.clock.Advance(d)
			return nil
		})
		return s, nil
	}
	s, err := open(func(a catalog.ControlAttachArgs) (catalog.ControlClient, error) {
		c, err := catalog.ProbeBindDispatch(d, ctx, a, e.fb.client("borrow", leases))
		if err != nil || wrap == nil {
			return c, err
		}
		return wrap(c), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	p2 := catalog.ProbeScopePool(cells.client("restart", 1), e.fb.client("restart", 1), cells.location(cwPool), e.scope, e.capacity)
	peer := func(client string) (*catalog.Store, func() error, error) {
		fresh := catalog.ProbeIdentityDomain(p2)
		store, err := open(func(a catalog.ControlAttachArgs) (catalog.ControlClient, error) {
			return catalog.ProbeBindDispatch(fresh, ctx, a, e.fb.client(client, leases))
		})
		if err != nil {
			return nil, nil, err
		}
		return store, func() error { return catalog.ProbeStartIdentity(fresh, ctx) }, nil
	}
	return cwHandoff{
		s:           s,
		cells:       cells,
		recoverPool: func() error { return catalog.ProbeRecoverPool(p2, ctx) },
		balance: func() [5]int64 {
			b, err := catalog.ProbeScopeBalance(ctx, p2)
			if err != nil {
				t.Fatal(err)
			}
			return b
		},
		reattach: func() (*catalog.Store, func() error, error) {
			if err := s.Close(ctx); err != nil {
				return nil, nil, err
			}
			return peer("cold-store")
		},
		peer: peer,
	}
}

// cwFirst decodes the provider pool root in cells and returns the first attempt enrolled for transaction tx.
func cwFirst(t *testing.T, cells *fakeBlob, tx string) *dispatch.FirstAttemptBegin {
	t.Helper()
	for _, a := range cwPoolRecord(t, cells).Allocations {
		if a.Transaction == tx && a.FirstAttempt != nil {
			return a.FirstAttempt
		}
	}
	t.Fatalf("cwFirst: no first attempt enrolled for %s", tx)
	return nil
}

// cwPoolRecord decodes a private copy of the current provider root without making a provider request.
func cwPoolRecord(t *testing.T, cells *fakeBlob) *dispatch.ScopeCells {
	t.Helper()
	o, ok := cells.object(cwPool)
	if !ok {
		t.Fatal("cwPoolRecord: no provider pool root")
	}
	var root dispatch.ScopeCells
	if err := proto.Unmarshal(o.Data, &root); err != nil {
		t.Fatalf("cwPoolRecord: %v", err)
	}
	return &root
}

// cwRegistry checks e's registry against held, the installed original reservation. When cleared, it must be the one
// applied replacement of held, by the client that sent it, whose record equals want; otherwise it must keep held's
// bytes, digest and ETag. It returns the first violation it finds.
func cwRegistry(e *ggEnv, held fakeObjectState, want *storage.LifetimesRecord, cleared bool) error {
	o, _ := e.fb.object(crRegistry)
	if !cleared {
		if o.ETag != held.ETag || o.Digest != held.Digest || !bytes.Equal(o.Data, held.Data) {
			return fmt.Errorf("registry %s replaced the installed %s", o.ETag, held.ETag)
		}
		return nil
	}
	var answer fakeEvent
	n := 0
	for _, ev := range e.fb.events() {
		if ev.Kind == fakeApplied && ev.Request.Op == fakePut && ev.Request.Name == e.fb.name(crRegistry) && ev.Request.IfMatch == held.ETag && ev.Status/100 == 2 {
			answer, n = ev, n+1
		}
	}
	var got storage.LifetimesRecord
	if err := proto.Unmarshal(o.Data, &got); err != nil {
		return err
	}
	if n != 1 || answer.Request.Client != "borrow" || o.ETag != answer.ETag || o.Digest != answer.Request.Digest || !proto.Equal(&got, want) {
		return fmt.Errorf("registry %s is not the one applied clear of %s: %v", o.ETag, held.ETag, &got)
	}
	return nil
}

// cwReadsOnly returns an error naming the first request in events, a target journal suffix, that a client sent and that
// is neither a Get nor a List, so a nil result means that suffix sent no write and no lease operation.
func cwReadsOnly(events []fakeEvent) error {
	for _, ev := range events {
		if ev.Kind == fakeSent && ev.Request.Op != fakeGet && ev.Request.Op != fakeList {
			return fmt.Errorf("sent %v to the target", ev)
		}
	}
	return nil
}
