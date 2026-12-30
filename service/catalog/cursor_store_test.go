package catalog_test

import (
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/proto"
)

// TestCursorStore drives standalone registration from Store.Pin. An applied but unacknowledged registry
// change can be confirmed; an absent insertion returns no handle, keeps its charge and cannot be replayed.
func TestCursorStore(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name                 string
		reply                fakeReply
		wantErr              bool
		overlap, dropRelease bool
	}{
		{"Success: acknowledged cursor", fakeAnswered, false, false, false},
		{"Success: lost cursor acknowledgement read back", fakeLost, false, false, false},
		{"Success: remove older cursor while newer insertion awaits observation", fakeAnswered, false, true, false},
		{"Error: cursor removal dropped", fakeAnswered, false, false, true},
		{"Error: cursor insertion dropped", fakeDropped, true, false, false},
	}
	for _, test := range tests {
		ctx := t.Context()
		e := newRCEnv(t, rcOptions{})
		e.bootstrap(e.open())
		const root, registry = "pool.pb", "control/lifetimes.pb"
		cells := newFakeBlob(t, "provider", "p")
		cells.seed(root, chMarshal(t, &dispatch.ScopeCells{FormatVersion: 1, Account: e.scope.Account, Container: e.scope.Container, Prefix: e.scope.Prefix, Capacity: e.capacity}))
		p := catalog.ProbeScopePool(cells.client("p", 1), e.fb.client("recover", 1), cells.location(root), e.scope, e.capacity)
		d := catalog.ProbeIdentityDomain(p)
		if err := catalog.ProbeStartIdentity(d, ctx); err != nil {
			t.Fatal(err)
		}
		args := e.args(uuid.New().String())
		args.Dependencies.Control = storeIdentityDispatch(func(a catalog.ControlAttachArgs) (catalog.ControlClient, error) {
			return catalog.ProbeBindDispatch(d, ctx, a, e.fb.client("cursor", 4))
		})
		s, err := catalog.New(ctx, args)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := s.Close(context.Background()); err != nil {
				t.Error(err)
			}
		})
		s.SetTestClock(e.fb.clock.Now, func(context.Context, time.Duration) error { t.Fatal("unexpected sleep"); return nil })
		principal := newTestPrincipal()
		e.access.policy.allow(principal, "read")
		before, _ := e.fb.object(registry)
		e.fb.arm(fakeFault{Match: e.fb.on(fakePut, registry), Reply: test.reply})
		call := catalog.PinArgs{Kind: catalog.PinCursor, Deadline: e.fb.clock.Now().Add(5 * time.Minute), Principal: principal, Credential: e.access.credential(principal)}
		pin, err := s.Pin(ctx, call)
		if (err != nil) != test.wantErr || pin.Registration.ID.IsZero() != test.wantErr {
			t.Fatalf("%s: Pin %v, %v", test.name, pin.Registration, err)
		}
		if err := catalog.ProbeStartIdentity(catalog.ProbeIdentityDomain(p), ctx); (err != nil) != test.wantErr {
			t.Fatalf("%s: fresh recovery %v", test.name, err)
		}
		after, _ := e.fb.object(registry)
		var rec storage.LifetimesRecord
		if err := proto.Unmarshal(after.Data, &rec); err != nil {
			t.Fatal(err)
		}
		if test.wantErr {
			if after.ETag != before.ETag {
				t.Fatal("dropped insertion changed registry")
			}
		} else if len(rec.Registrations) != 1 || rec.Registrations[0].Id != pin.Registration.ID.String() {
			t.Fatal("pin does not name the installed cursor")
		}
		puts := e.fb.journal(fakeSent, func(r fakeRequest) bool { return r.Client == "cursor" && e.fb.on(fakePut, registry)(r) })
		if len(puts) != 1 || puts[0].Request.IfMatch != before.ETag || len(e.fb.journal(fakeSent, func(r fakeRequest) bool { return r.Client == "recover" && r.Op == fakePut })) != 0 {
			t.Fatalf("%s: registry replay or changed condition", test.name)
		}
		manifests := e.fb.journal(fakeSent, func(r fakeRequest) bool { return r.Client == "cursor" && r.Op == fakePut && r.IfNoneMatch })
		if len(manifests) != 1 {
			t.Fatalf("%s: expected one immutable manifest create, got %d", test.name, len(manifests))
		}
		manifest := manifests[0].Request.Size
		growth := puts[0].Request.Size - int64(len(before.Data))
		retained, pending := manifest+growth, int64(0)
		if test.wantErr {
			retained, pending = manifest, growth
		}
		b, err := catalog.ProbeScopeBalance(ctx, p)
		const renewalReserve = 64
		if err != nil || b != [5]int64{retained, pending, renewalReserve, 0, e.capacity - retained - pending - renewalReserve} {
			t.Fatalf("%s: after insertion: balance %v, %v", test.name, b, err)
		}
		if !test.wantErr {
			var newer catalog.Pinned
			if test.overlap {
				newer, err = s.Pin(ctx, call)
				if err != nil {
					t.Fatal(err)
				}
				after, _ = e.fb.object(registry)
			}
			reply := test.reply
			if test.dropRelease {
				reply = fakeDropped
			}
			e.fb.arm(fakeFault{Match: e.fb.on(fakePut, registry), Reply: reply})
			if err := s.Release(ctx, catalog.ReleaseArgs{Registration: pin.Registration}); (err != nil) != test.dropRelease {
				t.Fatalf("%s: Release %v", test.name, err)
			}
			if err := catalog.ProbeRecoverPool(p, ctx); (err != nil) != test.dropRelease {
				t.Fatalf("%s: release recovery %v", test.name, err)
			}
			closed, _ := e.fb.object(registry)
			if err := proto.Unmarshal(closed.Data, &rec); err != nil {
				t.Fatal(err)
			}
			switch {
			case test.dropRelease:
				if closed.ETag != after.ETag {
					t.Fatal("dropped release changed registry")
				}
			case test.overlap:
				if len(rec.Registrations) != 1 || rec.Registrations[0].Id != newer.Registration.ID.String() {
					t.Fatal("release disturbed other cursor")
				}
			default:
				if len(rec.Registrations) != 0 {
					t.Fatal("cursor retained after release")
				}
			}
			puts = e.fb.journal(fakeSent, func(r fakeRequest) bool { return r.Client == "cursor" && e.fb.on(fakePut, registry)(r) })
			want := 2
			if test.overlap {
				want++
			}
			if len(puts) != want || puts[want-1].Request.IfMatch != after.ETag || puts[want-1].Request.Lease == puts[0].Request.Lease {
				t.Fatalf("%s: wrong release condition", test.name)
			}
			if test.overlap {
				if err := s.Release(ctx, catalog.ReleaseArgs{Registration: newer.Registration}); err != nil {
					t.Fatal(err)
				}
			}
			if !test.dropRelease {
				if err := catalog.ProbeRecoverPool(p, ctx); err != nil {
					t.Fatal(err)
				}
			}
			final, _ := e.fb.object(registry)
			retained = manifest + int64(len(final.Data)-len(before.Data))
			b, err = catalog.ProbeScopeBalance(ctx, p)
			var reserved int64
			if test.dropRelease {
				reserved = renewalReserve
			}
			if err != nil || b != [5]int64{retained, 0, reserved, 0, e.capacity - retained - reserved} {
				t.Fatalf("%s: after release: balance %v, %v", test.name, b, err)
			}
		}
	}
}

// TestCursorTicketOrder refuses a second kind of registry owner without changing the registry or
// preventing the original cursor or ticket from completing through its own backed release.
func TestCursorTicketOrder(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name        string
		cursorFirst bool
	}{
		{"Error: ticket cannot strand cursor release", true},
		{"Error: cursor cannot strand ticket clearance", false},
	}
	for _, test := range tests {
		ctx := t.Context()
		e := newRCEnv(t, rcOptions{})
		e.bootstrap(e.open())
		const root, registry = "pool.pb", "control/lifetimes.pb"
		cells := newFakeBlob(t, "provider", "p")
		cells.seed(root, chMarshal(t, &dispatch.ScopeCells{FormatVersion: 1, Account: e.scope.Account, Container: e.scope.Container, Prefix: e.scope.Prefix, Capacity: e.capacity}))
		p := catalog.ProbeScopePool(cells.client("p", 1), e.fb.client("recover", 1), cells.location(root), e.scope, e.capacity)
		d := catalog.ProbeIdentityDomain(p)
		if err := catalog.ProbeStartIdentity(d, ctx); err != nil {
			t.Fatal(err)
		}
		args := e.args(uuid.New().String())
		args.Dependencies.Control = storeIdentityDispatch(func(a catalog.ControlAttachArgs) (catalog.ControlClient, error) {
			return catalog.ProbeBindDispatch(d, ctx, a, e.fb.client("mixed", 12))
		})
		s, err := catalog.New(ctx, args)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := s.Close(context.Background()); err != nil {
				t.Error(err)
			}
		})
		s.SetTestClock(e.fb.clock.Now, func(context.Context, time.Duration) error { t.Fatal("unexpected sleep"); return nil })
		principal := newTestPrincipal()
		now := e.fb.clock.Now()
		cmd := rcDrain(t, principal, "node-a", now.Add(9*time.Minute))
		e.access.policy.allow(principal, cmd.Kind(), "read")
		call := catalog.IdentityArgs{Command: cmd, Credential: e.access.credential(principal), Deadline: now.Add(5 * time.Minute)}
		id, err := s.Identify(ctx, call)
		if err != nil {
			t.Fatal(err)
		}
		cursor := catalog.PinArgs{Kind: catalog.PinCursor, Deadline: call.Deadline, Principal: principal, Credential: call.Credential}
		reserve := catalog.ReserveArgs{Identity: id, Command: cmd, Credential: call.Credential, Deadline: call.Deadline}
		if test.cursorFirst {
			pin, err := s.Pin(ctx, cursor)
			if err != nil {
				t.Fatalf("%s: first pin: %v", test.name, err)
			}
			if err := catalog.ProbeRecoverPool(p, ctx); err != nil {
				t.Fatal(err)
			}
			if ticket, err := s.Reserve(ctx, reserve); err == nil || ticket.ID != "" {
				t.Fatalf("%s: overlapping ticket %v, %v", test.name, ticket, err)
			}
			if err := s.Release(ctx, catalog.ReleaseArgs{Registration: pin.Registration}); err != nil {
				t.Fatalf("%s: release cursor: %v", test.name, err)
			}
		} else {
			ticket, err := s.Reserve(ctx, reserve)
			if err != nil {
				t.Fatalf("%s: first ticket: %v", test.name, err)
			}
			if err := catalog.ProbeRecoverPool(p, ctx); err != nil {
				t.Fatal(err)
			}
			if pin, err := s.Pin(ctx, cursor); err == nil || !pin.Registration.ID.IsZero() {
				t.Fatalf("%s: overlapping pin %v, %v", test.name, pin.Registration, err)
			}
			if err := s.ReleaseReservation(ctx, ticket); err != nil {
				t.Fatalf("%s: release ticket: %v", test.name, err)
			}
		}
		if err := catalog.ProbeRecoverPool(p, ctx); err != nil {
			t.Fatal(err)
		}
		puts := e.fb.journal(fakeSent, func(r fakeRequest) bool { return r.Client == "mixed" && e.fb.on(fakePut, registry)(r) })
		if len(puts) != 2 {
			t.Fatalf("%s: expected only the original installation and its release, got %d", test.name, len(puts))
		}
	}
}

// rcvStore opens a Store whose control dispatcher is the private limited attachment over a fresh provider pool. Its
// target client, named client, may use leases acquisition IDs. Its sleep returns an ended ctx's error and otherwise
// fails the test, so no busy lease is retried. It also returns the pool's recovery pass, balance and root readers.
func rcvStore(t *testing.T, e *rcEnv, client string, leases int) (*catalog.Store, func() error, func() [5]int64, func() *dispatch.ScopeCells) {
	t.Helper()
	ctx := t.Context()
	const root = "pool.pb"
	cells := newFakeBlob(t, "provider", "p")
	cells.seed(root, chMarshal(t, &dispatch.ScopeCells{FormatVersion: 1, Account: e.scope.Account, Container: e.scope.Container, Prefix: e.scope.Prefix, Capacity: e.capacity}))
	p := catalog.ProbeScopePool(cells.client("p", 1), e.fb.client("recover", 1), cells.location(root), e.scope, e.capacity)
	d := catalog.ProbeIdentityDomain(p)
	if err := catalog.ProbeStartIdentity(d, ctx); err != nil {
		t.Fatal(err)
	}
	args := e.args(uuid.New().String())
	args.Dependencies.Control = storeIdentityDispatch(func(a catalog.ControlAttachArgs) (catalog.ControlClient, error) {
		return catalog.ProbeBindDispatch(d, ctx, a, e.fb.client(client, leases))
	})
	s, err := catalog.New(ctx, args)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	s.SetTestClock(e.fb.clock.Now, func(ctx context.Context, _ time.Duration) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		t.Error("unexpected sleep")
		return errors.New("unexpected sleep")
	})
	recoverPool := func() error { return catalog.ProbeRecoverPool(p, ctx) }
	balance := func() [5]int64 {
		b, err := catalog.ProbeScopeBalance(ctx, p)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	pool := func() *dispatch.ScopeCells {
		o, _ := cells.object(root)
		var c dispatch.ScopeCells
		if err := proto.Unmarshal(o.Data, &c); err != nil {
			t.Fatal(err)
		}
		return &c
	}
	return s, recoverPool, balance, pool
}

// rcvFirst returns the first-attempt enrollment of tx in root, or nil.
func rcvFirst(root *dispatch.ScopeCells, tx model.TransactionID) *dispatch.FirstAttemptBegin {
	for _, a := range root.GetAllocations() {
		if a.GetTransaction() == string(tx) {
			return a.GetFirstAttempt()
		}
	}
	return nil
}

// rcvOp is the cursor call a TestCursorReceiptContention row makes under contention.
type rcvOp uint8

const (
	rcvPin rcvOp = iota
	rcvRenew
	rcvRelease
)

// TestCursorReceiptContention overlaps a cursor's gate-only section with another Pin's acquisition of the same gate in
// one Store. While that acquisition is in flight, or once it was abandoned with an ambiguous outcome, the holder has no
// local gate receipt: its Pin, Renew or Release must refuse with a retryable TemporaryUnavailable before enrolling or
// sending a registry change, and the same call retried after the overlap must succeed.
func TestCursorReceiptContention(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		op      rcvOp
		abandon bool
	}{
		{"Error: pin while a gate acquisition is in flight", rcvPin, false},
		{"Error: pin after a gate acquisition was abandoned", rcvPin, true},
		{"Error: renewal while a gate acquisition is in flight", rcvRenew, false},
		{"Error: renewal after a gate acquisition was abandoned", rcvRenew, true},
		{"Error: release while a gate acquisition is in flight", rcvRelease, false},
		{"Error: release after a gate acquisition was abandoned", rcvRelease, true},
	}
	for _, test := range tests {
		ctx := t.Context()
		e := newRCEnv(t, rcOptions{})
		e.bootstrap(e.open())
		const client, registry = "cursor", "control/lifetimes.pb"
		s, recoverPool, balance, pool := rcvStore(t, e, client, 16)
		principal := newTestPrincipal()
		e.access.policy.allow(principal, "read")
		args := catalog.PinArgs{Kind: catalog.PinCursor, Deadline: e.fb.clock.Now().Add(45 * time.Second), Principal: principal, Credential: e.access.credential(principal)}
		var live []catalog.Pinned
		var prior catalog.Pinned
		if test.op != rcvPin {
			var err error
			if prior, err = s.Pin(ctx, args); err != nil {
				t.Fatalf("%s: prior pin: %v", test.name, err)
			}
			if err := recoverPool(); err != nil {
				t.Fatalf("%s: prior pin recovery: %v", test.name, err)
			}
			if test.op == rcvRenew {
				live = append(live, prior)
			}
		}
		run := func(ctx context.Context) (catalog.Pinned, error) {
			switch test.op {
			case rcvRenew:
				_, err := s.Renew(ctx, prior.Registration)
				return catalog.Pinned{}, err
			case rcvRelease:
				return catalog.Pinned{}, s.Release(ctx, catalog.ReleaseArgs{Registration: prior.Registration})
			}
			return s.Pin(ctx, args)
		}
		gate := e.fb.on(fakeAcquire, registry)
		put := e.fb.on(fakePut, registry)
		writes := func() int {
			return len(e.fb.journal(fakeSent, func(r fakeRequest) bool { return r.Client == client && put(r) }))
		}
		// The holder parks at its first request after acquiring the gate, before any registry write is formed.
		acquired := false
		stall := e.fb.arm(fakeFault{Stall: true, Match: func(r fakeRequest) bool {
			switch {
			case r.Client != client:
				return false
			case !acquired:
				acquired = gate(r)
				return false
			}
			return true
		}})
		puts, cursors := writes(), pool().Cursors
		before, _ := e.fb.object(registry)

		var err error
		holder := context.Pool(ctx).Group()
		holder.Go(ctx, func(ctx context.Context) error {
			_, err = run(ctx)
			return nil
		})
		stall.Stalled()
		overlap := e.fb.arm(fakeFault{Hold: true, Match: func(r fakeRequest) bool { return r.Client == client && gate(r) }})
		wctx, cancel := context.WithCancel(ctx)
		t.Cleanup(cancel)
		var waiter catalog.Pinned
		var werr error
		waiters := context.Pool(ctx).Group()
		waiters.Go(wctx, func(ctx context.Context) error {
			waiter, werr = s.Pin(ctx, args)
			return nil
		})
		overlap.InFlight()
		if test.abandon {
			cancel()
			if gerr := waiters.Wait(ctx); gerr != nil {
				t.Fatal(gerr)
			}
			if msg := rcCheckErr(werr, true, errors.TypeCanceled, rcAnyPermanence); msg != "" {
				t.Fatalf("%s: abandoned waiter: %s", test.name, msg)
			}
		}
		stall.Send()
		if gerr := holder.Wait(ctx); gerr != nil {
			t.Fatal(gerr)
		}
		if msg := rcCheckErr(err, true, errors.TypeTemporaryUnavailable, rcRetryable); msg != "" {
			t.Errorf("%s: holder: %s", test.name, msg)
		}
		after, _ := e.fb.object(registry)
		if n := writes(); n != puts || after.ETag != before.ETag {
			t.Errorf("%s: refused holder sent %d registry writes", test.name, n-puts)
		}
		if got := pool().Cursors; !proto.Equal(&dispatch.ScopeCells{Cursors: cursors}, &dispatch.ScopeCells{Cursors: got}) {
			t.Errorf("%s: refused holder changed cursor enrollments from %v to %v", test.name, cursors, got)
		}

		if !test.abandon {
			overlap.Apply()
			overlap.Respond(fakeAnswered)
			if gerr := waiters.Wait(ctx); gerr != nil {
				t.Fatal(gerr)
			}
			if werr != nil {
				t.Fatalf("%s: waiter after the holder's refusal: %v", test.name, werr)
			}
			live = append(live, waiter)
		}
		retried, err := run(ctx)
		if err != nil {
			t.Fatalf("%s: retry: %v", test.name, err)
		}
		if test.op == rcvPin {
			live = append(live, retried)
		}
		for _, pin := range live {
			if err := s.Release(ctx, catalog.ReleaseArgs{Registration: pin.Registration}); err != nil {
				t.Fatalf("%s: release: %v", test.name, err)
			}
		}
		if err := recoverPool(); err != nil {
			t.Fatalf("%s: recovery: %v", test.name, err)
		}
		final, _ := e.fb.object(registry)
		var rec storage.LifetimesRecord
		if err := proto.Unmarshal(final.Data, &rec); err != nil {
			t.Fatal(err)
		}
		if b := balance(); len(rec.Registrations) != 0 || b[1] != 0 || b[2] != 0 || b[3] != 0 {
			t.Errorf("%s: after release: %d registrations, balance %v", test.name, len(rec.Registrations), b)
		}
	}
}

// TestReservationReceiptContention overlaps a holder's Reserve with another transaction's Reserve in one Store, whose
// publication-lane acquisition is in flight or was abandoned with an ambiguous outcome. The holder then has no local
// lane receipt, whether the overlap began before its registry insertion was inspected or after inspection but before
// enrollment. It must refuse with a retryable TemporaryUnavailable without enrolling or sending its reservation, which
// leaves its attempt failed rather than stranded, and the other transaction's reservation must then succeed.
func TestReservationReceiptContention(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		inspected bool
		abandon   bool
	}{
		{"Error: insertion inspected while a lane acquisition is in flight", false, false},
		{"Error: insertion inspected after a lane acquisition was abandoned", false, true},
		{"Error: lane acquisition starts between inspection and enrollment", true, false},
	}
	for _, test := range tests {
		ctx := t.Context()
		e := newRCEnv(t, rcOptions{})
		e.bootstrap(e.open())
		const client, registry, lane = "mixed", "control/lifetimes.pb", "control/publication"
		s, recoverPool, balance, pool := rcvStore(t, e, client, 32)
		principal := newTestPrincipal()
		credential := e.access.credential(principal)
		now := e.fb.clock.Now()
		var calls [2]catalog.ReserveArgs
		for i, node := range []string{"node-a", "node-b"} {
			cmd := rcDrain(t, principal, node, now.Add(9*time.Minute))
			e.access.policy.allow(principal, cmd.Kind(), "read")
			call := catalog.IdentityArgs{Command: cmd, Credential: credential, Deadline: now.Add(5 * time.Minute)}
			id, err := s.Identify(ctx, call)
			if err != nil {
				t.Fatalf("%s: identify %s: %v", test.name, node, err)
			}
			calls[i] = catalog.ReserveArgs{Identity: id, Command: cmd, Credential: credential, Deadline: call.Deadline}
		}
		status := func(r fakeRequest) bool {
			return r.Client == client && r.Op == fakePut && strings.HasSuffix(r.Name, "/status.pb")
		}
		read, put, acquire := e.fb.on(fakeGet, registry), e.fb.on(fakePut, registry), e.fb.on(fakeAcquire, lane)
		writes := func() int {
			return len(e.fb.journal(fakeSent, func(r fakeRequest) bool { return r.Client == client && put(r) }))
		}
		// The holder parks at its admitting status write, before its registry insertion is inspected, or at the
		// inspection's registry read, after its receipts were checked and before its reservation is enrolled.
		begun := false
		stall := e.fb.arm(fakeFault{Stall: true, Match: func(r fakeRequest) bool {
			switch {
			case !test.inspected:
				return status(r)
			case !begun:
				begun = status(r)
				return false
			}
			return r.Client == client && read(r)
		}})
		puts := writes()

		var herr error
		holder := context.Pool(ctx).Group()
		holder.Go(ctx, func(ctx context.Context) error {
			_, herr = s.Reserve(ctx, calls[0])
			return nil
		})
		stall.Stalled()
		overlap := e.fb.arm(fakeFault{Hold: true, Match: func(r fakeRequest) bool { return r.Client == client && acquire(r) }})
		wctx, cancel := context.WithCancel(ctx)
		t.Cleanup(cancel)
		var ticket model.PublicationTicket
		var werr error
		waiters := context.Pool(ctx).Group()
		waiters.Go(wctx, func(ctx context.Context) error {
			ticket, werr = s.Reserve(ctx, calls[1])
			return nil
		})
		overlap.InFlight()
		if test.abandon {
			cancel()
			if gerr := waiters.Wait(ctx); gerr != nil {
				t.Fatal(gerr)
			}
			if msg := rcCheckErr(werr, true, errors.TypeCanceled, rcAnyPermanence); msg != "" {
				t.Fatalf("%s: abandoned waiter: %s", test.name, msg)
			}
		}
		stall.Send()
		if gerr := holder.Wait(ctx); gerr != nil {
			t.Fatal(gerr)
		}
		if msg := rcCheckErr(herr, true, errors.TypeTemporaryUnavailable, rcRetryable); msg != "" {
			t.Errorf("%s: holder: %s", test.name, msg)
		}
		if n := writes(); n != puts {
			t.Errorf("%s: refused holder sent %d registry writes", test.name, n-puts)
		}
		if f := rcvFirst(pool(), calls[0].Identity.Transaction); f == nil || f.Reservation != nil || f.Terminal == nil {
			t.Errorf("%s: refused reservation left first attempt %v", test.name, f)
		}

		if test.abandon {
			ticket, werr = s.Reserve(ctx, calls[1])
		} else {
			overlap.Apply()
			overlap.Respond(fakeAnswered)
			if gerr := waiters.Wait(ctx); gerr != nil {
				t.Fatal(gerr)
			}
		}
		if werr != nil {
			t.Fatalf("%s: other reservation after the holder's refusal: %v", test.name, werr)
		}
		if err := s.ReleaseReservation(ctx, ticket); err != nil {
			t.Fatalf("%s: release ticket: %v", test.name, err)
		}
		if err := recoverPool(); err != nil {
			t.Fatalf("%s: recovery: %v", test.name, err)
		}
		if f := rcvFirst(pool(), calls[0].Identity.Transaction); f.GetReservation() != nil {
			t.Errorf("%s: recovery enrolled the refused reservation", test.name)
		}
		if b := balance(); b[1] != 0 || b[3] != 0 {
			t.Errorf("%s: after release: balance %v", test.name, b)
		}
	}
}
