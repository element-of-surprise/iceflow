package catalog_test

// Actual-method runs of the required control schedules of runtime-boundary-v1: real catalog methods (New, Identify,
// Reserve, Pin, Release) of the pinned catalog over the TEST-ONLY dispatcher of controlfake_test.go in rcEnv. The
// TestCHFake schedule tests check the same schedules on the provider alone. A client that admits growth without its
// own listing, as schedule 4's stale-cut admission needs, is not reachable through catalog methods, which always
// refresh first; TestCHFakeBlockedRefresh covers that part, and TestCHCatalogBlockedRefresh covers the rest.

import (
	"bytes"
	"fmt"
	"strings"
	"testing"
	"time"
	"uuid"

	"google.golang.org/protobuf/proto"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// chCatalogTx is one identified command with the principal that issued it.
type chCatalogTx struct {
	principal model.Principal
	cmd       model.FrozenCommand
	id        catalog.Identity
}

// chCatalogCommand freezes a fresh command for a new principal allowed to run it: a read-only Execute when read is
// set, else a publication drain. It is requested nine minutes from now.
func chCatalogCommand(t *testing.T, e *rcEnv, read bool) (model.Principal, model.FrozenCommand) {
	t.Helper()
	principal := newTestPrincipal()
	requested := e.fb.clock.Now().Add(9 * time.Minute)
	if read {
		e.access.policy.allow(principal, "read", model.KindExecute)
		return principal, rtQuery(t, principal, requested)
	}
	cmd := rcDrain(t, principal, "node-a", requested)
	e.access.policy.allow(principal, cmd.Kind())
	return principal, cmd
}

// chCatalogIdentityArgs returns IdentityArgs of cmd with a fresh credential, admitted five minutes after admitted.
func chCatalogIdentityArgs(e *rcEnv, principal model.Principal, cmd model.FrozenCommand, admitted time.Time) catalog.IdentityArgs {
	return catalog.IdentityArgs{Command: cmd, Credential: e.access.credential(principal), Deadline: admitted.Add(5 * time.Minute)}
}

// chCatalogIdentify identifies a fresh command through p, failing the test unless it succeeds.
func chCatalogIdentify(t *testing.T, e *rcEnv, p rcProcess, read bool) chCatalogTx {
	t.Helper()
	principal, cmd := chCatalogCommand(t, e, read)
	id, err := p.s.Identify(t.Context(), chCatalogIdentityArgs(e, principal, cmd, e.fb.clock.Now()))
	if err != nil {
		t.Fatalf("chCatalogIdentify: %v", err)
	}
	return chCatalogTx{principal: principal, cmd: cmd, id: id}
}

// rel is the layout-relative name of name in x's transaction directory.
func (x chCatalogTx) rel(name string) string {
	return "transactions/" + string(x.id.Transaction) + "/" + name
}

// work is attempt n's work of x's transaction; zero is its identity initialization.
func (x chCatalogTx) work(n model.AttemptID) catalog.ControlWork {
	return catalog.ControlWork{Transaction: x.id.Transaction, Attempt: n}
}

// read returns PinArgs of x's durable read with a fresh credential.
func (x chCatalogTx) read(e *rcEnv) catalog.PinArgs {
	return catalog.PinArgs{
		Kind: catalog.PinDurableRead, Deadline: x.id.Deadline, Credential: e.access.credential(x.principal),
		Identity: &x.id, Command: x.cmd, Plan: &catalog.ExecutionPlan{},
	}
}

// reserve returns ReserveArgs of x's publication with a fresh credential.
func (x chCatalogTx) reserve(e *rcEnv) catalog.ReserveArgs {
	return catalog.ReserveArgs{Identity: x.id, Command: x.cmd, Credential: e.access.credential(x.principal), Deadline: x.id.Deadline}
}

// chCatalogStatus decodes the status record stored at rel.
func chCatalogStatus(fb *fakeBlob, rel string) (*storage.StatusRecord, error) {
	obj, ok := fb.object(rel)
	if !ok {
		return nil, fmt.Errorf("no status record at %s", rel)
	}
	st := &storage.StatusRecord{}
	if err := proto.Unmarshal(obj.Data, st); err != nil {
		return nil, fmt.Errorf("status record at %s: %w", rel, err)
	}
	return st, nil
}

// chCatalogPhase reports attempt n's phase and outcome in the status record at rel, and whether it is the active one.
func chCatalogPhase(fb *fakeBlob, rel string, n uint64) (string, error) {
	st, err := chCatalogStatus(fb, rel)
	if err != nil {
		return "", err
	}
	for _, a := range st.GetAttempts() {
		if a.GetAttemptId() == n {
			return fmt.Sprintf("%v/%v active=%t", a.GetPhase(), a.GetOutcome(), st.ActiveAttempt != nil && st.GetActiveAttempt() == n), nil
		}
	}
	return "absent", nil
}

// chCatalogClient attaches a test-side client of d's scope, as another process of the scope would.
func chCatalogClient(t *testing.T, d *chDispatcher) *chClient {
	t.Helper()
	c, err := d.Attach(catalog.ControlAttachArgs{
		Scope: d.policy.Scope, Incarnation: uuid.New().String(), RetainedControlBytes: d.policy.Capacity,
	})
	if err != nil {
		t.Fatalf("chCatalogClient: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), fakeGuard)
		defer cancel()
		if err := c.Close(ctx); err != nil {
			t.Errorf("chCatalogClient: Close: %v", err)
		}
	})
	return c.(*chClient)
}

// chCatalogPuts counts the physical Puts sent to rel.
func chCatalogPuts(fb *fakeBlob, rel string) int {
	return len(fb.journal(fakeSent, fb.on(fakePut, rel)))
}

// TestCHCatalogAmbiguousIdentity is required schedule 1 through catalog methods. A process's identity create is left
// ambiguous: its answer is lost and its one resend dropped, or its caller abandons it in flight. The process closes
// and a new one attaches and lists: the identity is absent, yet each ambiguous create stays pending with its debt and
// is never sent again. The backend then applies the first create late; the debt still covers it, the restarted process
// identifies the same command, and a Reconcile charges the late create on its own read.
func TestCHCatalogAmbiguousIdentity(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// abandon ends the first Identify's context while its identity create is held in flight; otherwise the
		// create's answer is lost and its one resend is dropped.
		abandon bool
		// wantErr is the first Identify's error type; TypeUnknown accepts any.
		wantErr errors.Type
		// wantPending is the number of the first process's identity creates left pending.
		wantPending int
	}{
		{
			name:    "Error: a lost identity create and its dropped resend stay charged across a restart until reconciled",
			wantErr: errors.TypeIndeterminateCommit, wantPending: 2,
		},
		{
			name:    "Error: an identity create its caller abandoned stays charged across a restart until reconciled",
			abandon: true, wantPending: 1,
		},
	}

	for _, test := range tests {
		e := newRCEnv(t, rcOptions{})
		p1 := e.open()
		e.bootstrap(p1)
		principal, cmd := chCatalogCommand(t, e, false)
		admitted := e.fb.clock.Now()
		prefix := e.fb.name("transactions") + "/"
		identityPut := func(r fakeRequest) bool {
			return r.Op == fakePut && strings.HasPrefix(r.Name, prefix) && strings.HasSuffix(r.Name, "/identity.pb")
		}
		held := e.fb.arm(fakeFault{Match: identityPut, Hold: true})
		if !test.abandon {
			e.fb.arm(fakeFault{Match: identityPut, Reply: fakeDropped})
		}
		ctx, cancel := context.WithCancel(t.Context())
		args := chCatalogIdentityArgs(e, principal, cmd, admitted)
		call := chGo(t.Context(), func() error {
			_, err := p1.s.Identify(ctx, args)
			return err
		})
		req := held.InFlight()
		if test.abandon {
			cancel()
		} else {
			held.Respond(fakeLost)
		}
		err := call.wait(t)
		cancel()
		if msg := rcCheckErr(err, true, test.wantErr, rcAnyPermanence); msg != "" {
			t.Errorf("TestCHCatalogAmbiguousIdentity(%s): first Identify: %s", test.name, msg)
			continue
		}

		rel := strings.TrimPrefix(req.Name, e.fb.base)
		work := catalog.ControlWork{Transaction: model.TransactionID(strings.Split(rel, "/")[1])}
		first := chCatalogOps(e.control, rel)
		if len(first) != test.wantPending {
			t.Errorf("TestCHCatalogAmbiguousIdentity(%s): the dispatcher recorded %d identity creates, want %d", test.name, len(first), test.wantPending)
			continue
		}
		var debt int64
		for _, op := range first {
			if op.State != chPending || op.Forwarding || op.Sends != 1 {
				t.Errorf("TestCHCatalogAmbiguousIdentity(%s): identity create %s is %v (forwarding %t, %d sends), want pending after its one send",
					test.name, op.ID, op.State, op.Forwarding, op.Sends)
			}
			debt += op.Envelope
		}
		if got := chCatalogPendingDebt(e.control); got != debt || debt == 0 {
			t.Errorf("TestCHCatalogAmbiguousIdentity(%s): pending debt is %d, want the identity creates' %d", test.name, got, debt)
		}

		// The process stops: its Store and dispatcher client close. A new process attaches and lists the scope.
		if err := p1.s.Close(t.Context()); err != nil {
			t.Errorf("TestCHCatalogAmbiguousIdentity(%s): closing the first process: %v", test.name, err)
			continue
		}
		before := e.control.state()
		p2 := e.open()
		otherPrincipal, other := chCatalogCommand(t, e, false)
		if _, err := p2.s.Identify(t.Context(), chCatalogIdentityArgs(e, otherPrincipal, other, admitted)); err != nil {
			t.Errorf("TestCHCatalogAmbiguousIdentity(%s): another command's Identify through the new process: %v", test.name, err)
			continue
		}
		listed := e.control.state()
		if _, ok := e.fb.object(rel); ok {
			t.Errorf("TestCHCatalogAmbiguousIdentity(%s): the identity is stored before any application", test.name)
		}
		if listed.Cut.Seq <= before.Cut.Seq {
			t.Errorf("TestCHCatalogAmbiguousIdentity(%s): the new process installed no new cut: %+v, before %+v", test.name, listed.Cut, before.Cut)
		}
		for _, op := range chCatalogOps(e.control, rel) {
			if op.State != chPending || op.Sends != 1 {
				t.Errorf("TestCHCatalogAmbiguousIdentity(%s): after the listing that found it absent, identity create %s is %v with %d sends, want pending with one",
					test.name, op.ID, op.State, op.Sends)
			}
		}
		if got := chCatalogPendingDebt(e.control); got != debt {
			t.Errorf("TestCHCatalogAmbiguousIdentity(%s): after the listing that found it absent, pending debt is %d, want %d", test.name, got, debt)
		}
		if got := chCatalogPuts(e.fb, rel); got != test.wantPending {
			t.Errorf("TestCHCatalogAmbiguousIdentity(%s): after the restart %d identity Puts were sent, want only the first process's %d", test.name, got, test.wantPending)
		}

		// The backend applies the first create now, long after its caller gave up.
		held.Apply()
		if msg := chCheckBound(e.control); msg != "" {
			t.Errorf("TestCHCatalogAmbiguousIdentity(%s): after the late application: %s", test.name, msg)
		}
		id, err := p2.s.Identify(t.Context(), chCatalogIdentityArgs(e, principal, cmd, admitted))
		if err != nil {
			t.Errorf("TestCHCatalogAmbiguousIdentity(%s): the same command's Identify through the new process: %v", test.name, err)
			continue
		}
		stored, _ := e.fb.object(rel)
		if id.Transaction != work.Transaction || id.Record.Digest != stored.Digest {
			t.Errorf("TestCHCatalogAmbiguousIdentity(%s): got identity %s with record digest %x, want the late-applied %s with %x",
				test.name, id.Transaction, id.Record.Digest, work.Transaction, stored.Digest)
		}
		for _, op := range first {
			if got, _ := e.control.op(op.ID); got.State != chPending {
				t.Errorf("TestCHCatalogAmbiguousIdentity(%s): identity create %s is %v before any Reconcile, want pending", test.name, op.ID, got.State)
			}
		}
		if msg := chCheckBound(e.control); msg != "" {
			t.Errorf("TestCHCatalogAmbiguousIdentity(%s): after the repeated Identify: %s", test.name, msg)
		}

		puts := chCatalogPuts(e.fb, rel)
		pre := e.control.state()
		if err := chCatalogReconcile(t, e.control, work); err != nil {
			t.Errorf("TestCHCatalogAmbiguousIdentity(%s): Reconcile(%+v): %v", test.name, work, err)
			continue
		}
		post := e.control.state()
		for _, op := range first {
			if got, _ := e.control.op(op.ID); got.State != chCharged || got.Sends != 1 {
				t.Errorf("TestCHCatalogAmbiguousIdentity(%s): after Reconcile identity create %s is %v with %d sends, want charged with one",
					test.name, op.ID, got.State, got.Sends)
			}
		}
		if post.Debt != pre.Debt-debt || post.Settled != pre.Settled+debt || chCatalogPendingDebt(e.control) != 0 {
			t.Errorf("TestCHCatalogAmbiguousIdentity(%s): Reconcile moved debt %d -> %d and settled %d -> %d, want %d moved from debt to settled",
				test.name, pre.Debt, post.Debt, pre.Settled, post.Settled, debt)
		}
		if w, _ := e.control.work(work); !w.Retired {
			t.Errorf("TestCHCatalogAmbiguousIdentity(%s): Reconcile left the identity initialization unretired: %+v", test.name, w)
		}
		if got := chCatalogPuts(e.fb, rel); got != puts {
			t.Errorf("TestCHCatalogAmbiguousIdentity(%s): Reconcile sent %d identity Puts", test.name, got-puts)
		}
		if msg := chCheckBound(e.control); msg != "" {
			t.Errorf("TestCHCatalogAmbiguousIdentity(%s): after Reconcile: %s", test.name, msg)
		}
	}
}

// TestCHCatalogExhaustedAttempt is required schedule 2 through catalog methods. The scope funds one attempt envelope,
// which a durable read holds. Repeated reservations, or durable reads, of another transaction are refused at their
// status Begin, through the same process and through a new one: the status record is unchanged, no attempt number is
// consumed, no work is enrolled and the model's accounting is unchanged. Once the read is released, which retires its
// reserve, the next try allocates attempt 1.
func TestCHCatalogExhaustedAttempt(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// reserve tries publication reservations; otherwise durable reads.
		reserve bool
	}{
		{name: "Error: repeated publication reservations beyond the funded attempts leave the status unchanged", reserve: true},
		{name: "Error: repeated durable reads beyond the funded attempts leave the status unchanged"},
	}

	for _, test := range tests {
		e := newRCEnv(t, rcOptions{attempts: 1})
		p := e.open()
		e.bootstrap(p)
		x := chCatalogIdentify(t, e, p, true)
		pinned, err := p.s.Pin(t.Context(), x.read(e))
		if err != nil {
			t.Errorf("TestCHCatalogExhaustedAttempt(%s): the durable read that takes the funded attempt: %v", test.name, err)
			continue
		}
		y := chCatalogIdentify(t, e, p, !test.reserve)
		try := func(p rcProcess) (model.AttemptID, error) {
			if test.reserve {
				ticket, err := p.s.Reserve(t.Context(), y.reserve(e))
				return ticket.Attempt, err
			}
			pinned, err := p.s.Pin(t.Context(), y.read(e))
			return pinned.Registration.Attempt, err
		}

		rel := y.rel("status.pb")
		stored, _ := e.fb.object(rel)
		puts := chCatalogPuts(e.fb, rel)
		model0 := e.control.state()
		p2 := e.open()
		for i, proc := range []rcProcess{p, p, p2} {
			_, err := try(proc)
			if msg := rcCheckErr(err, true, errors.TypeResourceExhausted, rcAnyPermanence); msg != "" {
				t.Errorf("TestCHCatalogExhaustedAttempt(%s): try %d: %s", test.name, i, msg)
			}
		}
		after, _ := e.fb.object(rel)
		if !bytes.Equal(after.Data, stored.Data) || after.ETag != stored.ETag {
			t.Errorf("TestCHCatalogExhaustedAttempt(%s): the refused tries changed the status record", test.name)
		}
		if got := chCatalogPuts(e.fb, rel); got != puts {
			t.Errorf("TestCHCatalogExhaustedAttempt(%s): the refused tries sent %d status Puts, want none", test.name, got-puts)
		}
		if w, ok := e.control.work(y.work(1)); ok {
			t.Errorf("TestCHCatalogExhaustedAttempt(%s): the refused tries enrolled attempt 1's work: %+v", test.name, w)
		}
		model1 := e.control.state()
		if model1.Settled != model0.Settled || model1.Debt != model0.Debt || model1.Reserved != model0.Reserved ||
			model1.PendingOps != model0.PendingOps || model1.PendingBytes != model0.PendingBytes {
			t.Errorf("TestCHCatalogExhaustedAttempt(%s): the refused tries changed the accounting from %+v to %+v", test.name, model0, model1)
		}
		if msg := chCheckBound(e.control); msg != "" {
			t.Errorf("TestCHCatalogExhaustedAttempt(%s): after the refused tries: %s", test.name, msg)
		}

		// The read stops; its release resolves its attempt and reconciles the attempt's work, retiring its reserve.
		cause := errors.E(t.Context(), errors.CatRequest, errors.TypeCanceled, errors.New("the read stopped"))
		if err := p.s.Release(t.Context(), catalog.ReleaseArgs{Registration: pinned.Registration, Cause: cause}); err != nil {
			t.Errorf("TestCHCatalogExhaustedAttempt(%s): Release of the read: %v", test.name, err)
			continue
		}
		if w, _ := e.control.work(x.work(1)); !w.Retired {
			t.Errorf("TestCHCatalogExhaustedAttempt(%s): the released read's work is not retired: %+v", test.name, w)
		}
		n, err := try(p2)
		if err != nil {
			t.Errorf("TestCHCatalogExhaustedAttempt(%s): the try after the release: %v", test.name, err)
			continue
		}
		if n != 1 {
			t.Errorf("TestCHCatalogExhaustedAttempt(%s): the try after the release got attempt %d, want 1", test.name, n)
		}
		if msg := chCheckBound(e.control); msg != "" {
			t.Errorf("TestCHCatalogExhaustedAttempt(%s): at the end: %s", test.name, msg)
		}
	}
}

// chCatalogExhaust has c take what the scope has left. capacity begins a fresh work whose budget takes every retained
// byte the scope has left. pending fills the new-growth share of pending operations with dropped zero-byte creates,
// then adds one dropped zero-byte required write per catalog write in flight, settling, so the share stays full once
// those settle; the required writes fit only the share reserved beyond new growth. It returns a failure message, or "".
func chCatalogExhaust(t *testing.T, e *rcEnv, c *chClient, capacity, pending bool, settling int) string {
	t.Helper()
	env := chEnv{fb: e.fb, d: e.control}
	p := e.control.policy
	work := catalog.ControlWork{Transaction: chNewTx()}
	var budget int64
	if capacity {
		s := e.control.state()
		budget = p.Capacity - (s.Cut.Observed + (s.Settled - s.Cut.Mark) + s.Debt + s.Reserved) - 1
	}
	if _, err := c.Write(t.Context(), chW(work, catalog.ControlNewGrowth, chBegin(budget), env.create(chTxRel(work.Transaction, "fill.pb"), []byte{1}))); err != nil {
		return fmt.Sprintf("beginning the filling work: %v", err)
	}
	if !pending {
		return ""
	}
	writes := []catalog.ControlWrite{}
	for i := range p.MaxPendingOps - p.ReservedOps - e.control.state().PendingOps {
		writes = append(writes, chW(catalog.ControlWork{}, catalog.ControlNewGrowth, nil, env.create(fmt.Sprintf("control/roots/fill-%d.pb", i), nil)))
	}
	for i := range settling {
		writes = append(writes, chW(work, catalog.ControlRequired, nil, env.create(chTxRel(work.Transaction, fmt.Sprintf("required-%d.pb", i)), nil)))
	}
	for _, w := range writes {
		name, _, err := e.fb.resolve(w.Put.Location)
		if err != nil {
			return err.Error()
		}
		e.fb.arm(fakeFault{Match: func(r fakeRequest) bool { return r.Op == fakePut && r.Name == name }, Reply: fakeDropped})
		_, err = c.Write(t.Context(), w)
		if msg := rcCheckErr(err, true, errors.TypeIndeterminateCommit, rcAnyPermanence); msg != "" {
			return fmt.Sprintf("filling write %s: %s", w.Put.Location, msg)
		}
	}
	return ""
}

// TestCHCatalogBackedTerminal is required schedule 3 through catalog methods. While Reserve's status Begin of attempt
// 1 is in flight, another client exhausts the scope's capacity, the new-growth share of pending operations, or both.
// The reservation's registry growth is refused, and Reserve fails the attempt's admission with its terminal status, a
// required write backed by the attempt's own completion budget, which must succeed; the attempt's reconciliation then
// retires its reserve.
func TestCHCatalogBackedTerminal(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// capacity and pending exhaust the scope's capacity and the new-growth share of pending operations.
		capacity, pending bool
		wantErr           bool
	}{
		{name: "Success: with room left the reservation is admitted"},
		{
			name:     "Error: exhausted capacity refuses the registry growth, and the backed terminal status succeeds",
			capacity: true, wantErr: true,
		},
		{
			name:    "Error: exhausted pending operations refuse the registry growth, and the backed terminal status succeeds",
			pending: true, wantErr: true,
		},
		{
			name:     "Error: exhausted capacity and pending operations refuse the registry growth, and the backed terminal status succeeds",
			capacity: true, pending: true, wantErr: true,
		},
	}

	for _, test := range tests {
		e := newRCEnv(t, rcOptions{})
		p := e.open()
		e.bootstrap(p)
		a := chCatalogIdentify(t, e, p, false)
		work := a.work(1)
		rel := a.rel("status.pb")
		const lifetimes = "control/lifetimes.pb"
		statusPuts, lifetimePuts := chCatalogPuts(e.fb, rel), chCatalogPuts(e.fb, lifetimes)

		begin := e.fb.arm(fakeFault{Match: e.fb.on(fakePut, rel), Stall: true})
		var ticket model.PublicationTicket
		call := chGo(t.Context(), func() error {
			var err error
			ticket, err = p.s.Reserve(t.Context(), a.reserve(e))
			return err
		})
		begin.Stalled()
		if w, _ := e.control.work(work); w.Begins != 1 || w.Remaining != rcEnvelope {
			t.Errorf("TestCHCatalogBackedTerminal(%s): the stalled status Begin enrolled %+v, want one Begin of %d", test.name, w, rcEnvelope)
		}
		if test.capacity || test.pending {
			if msg := chCatalogExhaust(t, e, chCatalogClient(t, e.control), test.capacity, test.pending, 1); msg != "" {
				t.Errorf("TestCHCatalogBackedTerminal(%s): setup: %s", test.name, msg)
				begin.Send()
				call.wait(t)
				continue
			}
		}
		filled := e.control.state()
		begin.Send()
		err := call.wait(t)
		if msg := rcCheckErr(err, test.wantErr, errors.TypeResourceExhausted, rcAnyPermanence); msg != "" {
			t.Errorf("TestCHCatalogBackedTerminal(%s): Reserve: %s", test.name, msg)
			continue
		}

		phase, perr := chCatalogPhase(e.fb, rel, 1)
		w, _ := e.control.work(work)
		ops := chCatalogOps(e.control, rel)
		last := ops[len(ops)-1]
		if !test.wantErr {
			want := fmt.Sprintf("%v/%v active=true", storage.AttemptPhase_ATTEMPT_PHASE_ADMITTING, storage.AttemptOutcome_ATTEMPT_OUTCOME_PENDING)
			switch {
			case ticket.Attempt != 1:
				t.Errorf("TestCHCatalogBackedTerminal(%s): got attempt %d, want 1", test.name, ticket.Attempt)
			case perr != nil || phase != want:
				t.Errorf("TestCHCatalogBackedTerminal(%s): attempt 1 is %s (%v), want %s", test.name, phase, perr, want)
			case chCatalogPuts(e.fb, lifetimes) != lifetimePuts+1:
				t.Errorf("TestCHCatalogBackedTerminal(%s): %d registry Puts, want the reservation's one", test.name, chCatalogPuts(e.fb, lifetimes)-lifetimePuts)
			case w.Retired || w.Remaining != rcEnvelope:
				t.Errorf("TestCHCatalogBackedTerminal(%s): the admitted attempt's work is %+v, want its whole budget unretired", test.name, w)
			}
			continue
		}

		want := fmt.Sprintf("%v/%v active=false", storage.AttemptPhase_ATTEMPT_PHASE_TERMINAL, storage.AttemptOutcome_ATTEMPT_OUTCOME_ADMISSION_FAILED)
		if perr != nil || phase != want {
			t.Errorf("TestCHCatalogBackedTerminal(%s): attempt 1 is %s (%v), want %s", test.name, phase, perr, want)
		}
		if got := chCatalogPuts(e.fb, rel); got != statusPuts+2 {
			t.Errorf("TestCHCatalogBackedTerminal(%s): %d status Puts, want the Begin and the terminal status", test.name, got-statusPuts)
		}
		if last.Work != work || last.Use != catalog.ControlRequired || last.State != chApplied {
			t.Errorf("TestCHCatalogBackedTerminal(%s): the last status write is %+v, want attempt 1's applied required write", test.name, last)
		}
		if got := chCatalogPuts(e.fb, lifetimes); got != lifetimePuts {
			t.Errorf("TestCHCatalogBackedTerminal(%s): %d registry Puts were sent, want the refused growth unsent", test.name, got-lifetimePuts)
		}
		if !w.Retired || w.Remaining != 0 {
			t.Errorf("TestCHCatalogBackedTerminal(%s): the failed attempt's work is %+v, want it retired", test.name, w)
		}
		end := e.control.state()
		if test.pending && end.PendingOps != filled.PendingOps-1 {
			t.Errorf("TestCHCatalogBackedTerminal(%s): %d operations are pending, want the %d filling writes", test.name, end.PendingOps, filled.PendingOps-1)
		}
		if msg := chCheckBound(e.control); msg != "" {
			t.Errorf("TestCHCatalogBackedTerminal(%s): %s", test.name, msg)
		}
	}
}

// TestCHCatalogBackedRelease is required schedule 3 through Release. A durable read holds its admitted attempt while
// another client exhausts the scope's capacity, the new-growth share of pending operations, or both, so that a probe
// of new growth is refused. Releasing the stopped read must still make progress: its terminal status is a required
// write backed by the attempt's own completion budget, its registry close is required anchor maintenance, and the
// release's reconciliation retires the attempt's reserve.
func TestCHCatalogBackedRelease(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// capacity and pending exhaust the scope's capacity and the new-growth share of pending operations.
		capacity, pending bool
	}{
		{name: "Success: a release with room left"},
		{name: "Success: a release with the scope's capacity exhausted", capacity: true},
		{name: "Success: a release with the new-growth share of pending operations exhausted", pending: true},
		{name: "Success: a release with capacity and pending operations exhausted", capacity: true, pending: true},
	}

	for _, test := range tests {
		e := newRCEnv(t, rcOptions{})
		p := e.open()
		e.bootstrap(p)
		x := chCatalogIdentify(t, e, p, true)
		work := x.work(1)
		pinned, err := p.s.Pin(t.Context(), x.read(e))
		if err != nil {
			t.Errorf("TestCHCatalogBackedRelease(%s): Pin: %v", test.name, err)
			continue
		}
		rel := x.rel("status.pb")
		const lifetimes = "control/lifetimes.pb"
		statusPuts, lifetimePuts := chCatalogPuts(e.fb, rel), chCatalogPuts(e.fb, lifetimes)

		c := chCatalogClient(t, e.control)
		if test.capacity || test.pending {
			if msg := chCatalogExhaust(t, e, c, test.capacity, test.pending, 0); msg != "" {
				t.Errorf("TestCHCatalogBackedRelease(%s): setup: %s", test.name, msg)
				continue
			}
			const probe = "control/roots/probe.pb"
			_, err := c.Write(t.Context(), chW(catalog.ControlWork{}, catalog.ControlNewGrowth, nil, chEnv{fb: e.fb, d: e.control}.create(probe, []byte{1})))
			if msg := rcCheckErr(err, true, errors.TypeResourceExhausted, rcAnyPermanence); msg != "" {
				t.Errorf("TestCHCatalogBackedRelease(%s): a probe of new growth: %s", test.name, msg)
			}
			if len(chCatalogOps(e.control, probe)) != 0 || chCatalogPuts(e.fb, probe) != 0 {
				t.Errorf("TestCHCatalogBackedRelease(%s): the refused probe was recorded or sent", test.name)
			}
		}
		filled := e.control.state()

		cause := errors.E(t.Context(), errors.CatRequest, errors.TypeCanceled, errors.New("the read stopped"))
		if err := p.s.Release(t.Context(), catalog.ReleaseArgs{Registration: pinned.Registration, Cause: cause}); err != nil {
			t.Errorf("TestCHCatalogBackedRelease(%s): Release: %v", test.name, err)
			continue
		}
		want := fmt.Sprintf("%v/%v active=false", storage.AttemptPhase_ATTEMPT_PHASE_TERMINAL, storage.AttemptOutcome_ATTEMPT_OUTCOME_READ_FAILED)
		if phase, err := chCatalogPhase(e.fb, rel, 1); err != nil || phase != want {
			t.Errorf("TestCHCatalogBackedRelease(%s): attempt 1 is %s (%v), want %s", test.name, phase, err, want)
		}
		if got := chCatalogPuts(e.fb, rel); got != statusPuts+1 {
			t.Errorf("TestCHCatalogBackedRelease(%s): %d status Puts, want the terminal status", test.name, got-statusPuts)
		}
		if ops := chCatalogOps(e.control, rel); ops[len(ops)-1].Work != work || ops[len(ops)-1].Use != catalog.ControlRequired || ops[len(ops)-1].State != chApplied {
			t.Errorf("TestCHCatalogBackedRelease(%s): the terminal status write is %+v, want attempt 1's applied required write", test.name, ops[len(ops)-1])
		}
		if got := chCatalogPuts(e.fb, lifetimes); got != lifetimePuts+1 {
			t.Errorf("TestCHCatalogBackedRelease(%s): %d registry Puts, want the registration's close", test.name, got-lifetimePuts)
		}
		if ops := chCatalogOps(e.control, lifetimes); ops[len(ops)-1].Work != (catalog.ControlWork{}) || ops[len(ops)-1].Use != catalog.ControlRequired || ops[len(ops)-1].State != chApplied {
			t.Errorf("TestCHCatalogBackedRelease(%s): the registry close is %+v, want applied required anchor maintenance", test.name, ops[len(ops)-1])
		}
		if w, _ := e.control.work(work); !w.Retired || w.Remaining != 0 {
			t.Errorf("TestCHCatalogBackedRelease(%s): the released attempt's work is %+v, want it retired", test.name, w)
		}
		if end := e.control.state(); end.PendingOps != filled.PendingOps {
			t.Errorf("TestCHCatalogBackedRelease(%s): %d operations are pending after the release, want %d", test.name, end.PendingOps, filled.PendingOps)
		}
		if msg := chCheckBound(e.control); msg != "" {
			t.Errorf("TestCHCatalogBackedRelease(%s): %s", test.name, msg)
		}
	}
}
