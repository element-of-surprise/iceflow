package catalog_test

import (
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// errClearBudgetSpent is the cause with which TestClearBudget ends one clearance's dispatcher context.
var errClearBudgetSpent = errors.New("test: clearance budget spent")

// clearBudgetClient forwards the sequential fixture's control writes. While budget is set, each backed registry
// write uses a context that also ends when budget does, so the test, not elapsed time, chooses the provider
// request at which the dispatcher's context ends. It records the operation ID of the latest such write.
type clearBudgetClient struct {
	catalog.ControlClient
	budget context.Context
	clear  uuid.UUID
}

// Write ends a backed registry write's context with budget's cause, if budget is set, and forwards every write.
func (c *clearBudgetClient) Write(ctx context.Context, w catalog.ControlWrite) (blob.WriteResult, error) {
	if c.budget == nil || w.Use != catalog.ControlRequired || !strings.HasSuffix(w.Put.Location, "/control/lifetimes.pb") {
		return c.ControlClient.Write(ctx, w)
	}
	c.clear = w.ID
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	budget := c.budget
	stop := context.AfterFunc(budget, func() { cancel(context.Cause(budget)) })
	defer stop()
	return c.ControlClient.Write(ctx, w)
}

// TestClearBudget records where the holder's one reservation clear stands when its dispatcher context ends while a
// provider cell read is parked: during the duplicate-ID scan before the root enrollment, or during the scan after it.
// The holder's release section opens and runs on the fake clock, but no row moves the clock or waits for a timer: the
// test parks the chosen cell read before it is sent and only then ends the context of that one dispatched write. That
// cancellation stands in for what the dispatcher alone observes of a spent section, its context ending; the Store
// classifies a real section expiry through section.end as a retryable TemporaryUnavailable, which this control does
// not reach, so the returned error is the dispatcher's own Canceled. The test makes no claim about how long a scan
// takes, that a latency repeats, whether one scan or two fit in the gate lease or a paired section, real deadlines,
// Azure behavior or any service-time guarantee, and it adds no time heuristic.
//
// Before the enrollment the root keeps no clear, nothing reaches the target, and the holder's next release clears
// the ticket. After the enrollment the root keeps a clear that was never sent; recovery cannot confirm it, the holder's
// next release is refused before any write, and the reservation keeps its funding even after the ticket's expiry.
func TestClearBudget(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// enrolled parks the other transaction's cell read in the scan after the clear's root enrollment, not before it.
		enrolled bool
		wantErr  bool
	}{
		{name: "Success: a budget ending during the scan before enrollment leaves the one clear for a retry"},
		{name: "Error: a budget ending during the scan after enrollment strands an unsent clear", enrolled: true, wantErr: true},
	}
	for _, test := range tests {
		ctx := t.Context()
		e := newGGEnv(t, ggOptions{})
		c := new(clearBudgetClient)
		h := wrappedHandoffProvider(t, e, 12, func(inner catalog.ControlClient) catalog.ControlClient {
			c.ControlClient = inner
			return c
		})
		start := e.fb.clock.Now()
		x := pcTx{t: t, e: e.rcEnv, p: rcProcess{s: h.s}, principal: newTestPrincipal()}
		x.cmd = rcDrain(t, x.principal, "node-a", start.Add(9*time.Minute))
		e.access.policy.allow(x.principal, "read", x.cmd.Kind())
		x.identify(start)
		ticket, err := h.s.Reserve(ctx, catalog.ReserveArgs{Identity: x.id, Command: x.cmd,
			Credential: e.access.credential(x.principal), Deadline: start.Add(4 * time.Minute)})
		if err != nil {
			t.Fatalf("TestClearBudget(%s): Reserve: %v", test.name, err)
		}
		x.plan = catalog.ExecutionPlan{ConstraintGraph: pcGraph(t)}
		e.pubs.policy.allow(e.pubs.process(ticket.Holder), rcStage(catalog.StageAdmission))
		if err := x.tryPin(catalog.PinArgs{Kind: catalog.PinWriter, Deadline: start.Add(3 * time.Minute), Reservation: &ticket}); err == nil {
			t.Fatalf("TestClearBudget(%s): unexpected writer pin", test.name)
		}
		// A second transaction's cell is read by both duplicate-ID scans and by nothing else in the clear before its
		// enrollment, so its read places the parked request on one side of the root write.
		x.cmd = rcDrain(t, x.principal, "node-b", start.Add(9*time.Minute))
		x.identify(start)
		other := x.id.Transaction
		if other == ticket.Transaction {
			t.Fatalf("TestClearBudget(%s): missing distinct second transaction", test.name)
		}
		if err := h.recoverPool(); err != nil {
			t.Fatalf("TestClearBudget(%s): recovery before clearance: %v", test.name, err)
		}
		root, _ := h.cells.object(cwPool)
		held, _ := e.fb.object(crRegistry)
		funded := h.balance()

		isRoot := h.cells.on(fakePut, cwPool)
		isOther := h.cells.on(fakeGet, cwPool+".cells/"+string(other)+".pb")
		enrolled := false // Read and written only by Match, under the backend's lock.
		armed := h.cells.arm(fakeFault{Stall: true, Match: func(r fakeRequest) bool {
			if r.Client != "p" {
				return false
			}
			enrolled = enrolled || isRoot(r)
			return isOther(r) && enrolled == test.enrolled
		}})
		mark, cellsMark := len(e.fb.events()), len(h.cells.events())
		budget, spend := context.WithCancelCause(ctx)
		c.budget = budget
		call := chGo(ctx, func() error { return h.s.ReleaseReservation(ctx, ticket) })
		parked := armed.Stalled()
		spend(errClearBudgetSpent)
		err = call.wait(t)
		c.budget = nil
		// The Store returns the dispatcher's cancellation unchanged: its own section and the caller are still live.
		if fakeTypeOf(err) != errors.TypeCanceled || errors.Is(err, errors.ErrPermanent) {
			t.Fatalf("TestClearBudget(%s): spent release: %v, want the dispatcher's nonpermanent cancellation", test.name, err)
		}

		// The parked read was never sent. Only the enrolled row writes the root, once and before the parked read.
		cellEvents := h.cells.events()[cellsMark:]
		var rootWrites []fakeEvent
		for _, ev := range cellEvents {
			if ev.Request.Call == parked.Call && ev.Kind != fakeReturned {
				t.Fatalf("TestClearBudget(%s): the parked read journaled %v", test.name, ev)
			}
			if ev.Kind == fakeApplied && ev.Request.Client == "p" && isRoot(ev.Request) {
				rootWrites = append(rootWrites, ev)
			}
		}
		wantWrites := 0
		if test.enrolled {
			wantWrites = 1
		}
		if len(rootWrites) != wantWrites || wantWrites == 1 && (rootWrites[0].Status/100 != 2 || rootWrites[0].Request.Seq > parked.Seq) {
			t.Fatalf("TestClearBudget(%s): the spent release applied root writes %v around the parked read %d, want %d before it",
				test.name, rootWrites, parked.Seq, wantWrites)
		}
		if writes := cwWrites(h.cells.events()[cellsMark:], func(fakeRequest) bool { return true }); len(writes) != wantWrites {
			t.Fatalf("TestClearBudget(%s): the spent release sent provider writes %v, want %d", test.name, writes, wantWrites)
		}
		// The Store's section read the registry once and the dispatcher once before its first scan; only on the enrolled
		// side did the dispatcher read it again, to check the held registry before enrolling.
		reads := e.fb.journal(fakeSent, func(r fakeRequest) bool { return r.Client == "borrow" && e.fb.on(fakeGet, crRegistry)(r) })
		wantReads := 2 + wantWrites
		var spentReads int
		for _, ev := range reads {
			if ev.Seq > mark {
				spentReads++
			}
		}
		if spentReads != wantReads || len(cwWrites(e.fb.events()[mark:], e.fb.on(fakePut, crRegistry))) != 0 {
			t.Fatalf("TestClearBudget(%s): the spent release read the registry %d times, want %d, and must not write it", test.name, spentReads, wantReads)
		}
		if o, _ := e.fb.object(crRegistry); o.ETag != held.ETag {
			t.Fatalf("TestClearBudget(%s): the spent release changed the registry %s -> %s", test.name, held.ETag, o.ETag)
		}
		spentRoot, _ := h.cells.object(cwPool)
		end := cwFirst(t, h.cells, string(ticket.Transaction)).GetReservation().GetClear()
		if (spentRoot.ETag != root.ETag) != test.enrolled || (end != nil) != test.enrolled ||
			end != nil && (end.Observed || end.OperationId != c.clear.String() || end.IfMatch != string(held.ETag)) {
			t.Fatalf("TestClearBudget(%s): the spent release left root %s -> %s with clear %v of write %s",
				test.name, root.ETag, spentRoot.ETag, end, c.clear)
		}
		if b := h.balance(); b != funded {
			t.Fatalf("TestClearBudget(%s): the spent release moved funding from %v to %v", test.name, funded, b)
		}

		// The holder's next release and fresh recovery either clear the ticket or are both refused before any write.
		mark, cellsMark = len(e.fb.events()), len(h.cells.events())
		retry := h.s.ReleaseReservation(ctx, ticket)
		if test.enrolled {
			// A busy gate could also report TemporaryUnavailable. Require the registry reads through reconciliation.
			n := 0
			for _, ev := range e.fb.events()[mark:] {
				if ev.Kind == fakeSent && ev.Request.Client == "borrow" && e.fb.on(fakeGet, crRegistry)(ev.Request) {
					n++
				}
			}
			if n != 3 {
				t.Fatalf("TestClearBudget(%s): retry sent %d registry reads, want 3", test.name, n)
			}
		}
		recovered := h.recoverPool()
		for _, err := range []error{retry, recovered} {
			if (err != nil) != test.wantErr || err != nil && (fakeTypeOf(err) != errors.TypeTemporaryUnavailable || errors.Is(err, errors.ErrPermanent)) {
				t.Fatalf("TestClearBudget(%s): release %v and recovery %v after the spent release", test.name, retry, recovered)
			}
		}
		clears := len(cwWrites(e.fb.events()[mark:], e.fb.on(fakePut, crRegistry)))
		observed := cwFirst(t, h.cells, string(ticket.Transaction)).GetReservation().GetClear().GetObserved()
		if !test.wantErr {
			if clears != 1 || !observed || ggRegistry(t, e).Reservation != nil {
				t.Fatalf("TestClearBudget(%s): the retry sent %d clears (observed %t), want exactly one observed clear", test.name, clears, observed)
			}
			continue
		}
		if clears != 0 || observed || len(cwWrites(h.cells.events()[cellsMark:], func(fakeRequest) bool { return true })) != 0 {
			t.Fatalf("TestClearBudget(%s): the refused retry and recovery sent %d clears and wrote the provider (observed %t)", test.name, clears, observed)
		}
		if o, _ := h.cells.object(cwPool); o.ETag != spentRoot.ETag {
			t.Fatalf("TestClearBudget(%s): the refused retry and recovery changed the root %s -> %s", test.name, spentRoot.ETag, o.ETag)
		}
		// Neither the ticket's expiry nor a later recovery sends or confirms the stranded clear.
		e.fb.clock.Advance(5 * time.Minute)
		if now := e.fb.clock.Now(); !now.After(ticket.ExpiresAt) || !now.After(ticket.Deadline) {
			t.Fatalf("TestClearBudget(%s): the clock is not past the ticket's expiry", test.name)
		}
		mark, cellsMark = len(e.fb.events()), len(h.cells.events())
		if err := h.recoverPool(); fakeTypeOf(err) != errors.TypeTemporaryUnavailable || errors.Is(err, errors.ErrPermanent) {
			t.Fatalf("TestClearBudget(%s): recovery after the ticket's expiry: %v", test.name, err)
		}
		if writes := cwWrites(e.fb.events()[mark:], func(fakeRequest) bool { return true }); len(writes) != 0 ||
			len(cwWrites(h.cells.events()[cellsMark:], func(fakeRequest) bool { return true })) != 0 {
			t.Fatalf("TestClearBudget(%s): recovery after the ticket's expiry wrote the target %v or the provider", test.name, writes)
		}
		if o, _ := e.fb.object(crRegistry); o.ETag != held.ETag || ggRegistry(t, e).Reservation == nil {
			t.Fatalf("TestClearBudget(%s): the registry changed %s -> %s without a clear", test.name, held.ETag, o.ETag)
		}
		if b := h.balance(); b != funded {
			t.Fatalf("TestClearBudget(%s): the stranded clear moved funding from %v to %v", test.name, funded, b)
		}
	}
}
