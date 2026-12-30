package catalog_test

// TEST-ONLY. 544's commit reauthentication schedule (Astra 6903566c's source finding) against main's frozen c8
// (stageC/c8, SHA256SUMS 36b0fb1e), and the shared rcp helpers of 544's real-method schedules. Every transaction is
// admitted through the catalog's own Identify, Reserve, Pin and Prepare over rcEnv; only the caller-uploaded validation
// receipt and inventory are seeded, as main's pcWriter does. These rows are adversarial schedules, not C, runtime or
// Gemini acceptance.

import (
	"fmt"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/gostdlib/base/concurrency/sync"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// rcpAttach starts a catalog process of e as rcEnv.attach does, with the arguments edit leaves.
func rcpAttach(e *rcEnv, edit func(*catalog.NewArgs)) rcProcess {
	t := e.t
	t.Helper()
	incarnation := uuid.New().String()
	e.pubs.policy.allow(e.pubs.process(incarnation), rcStages...)
	args := e.args(incarnation)
	edit(&args)
	s, err := catalog.New(t.Context(), args)
	if err != nil {
		t.Fatalf("rcpAttach: %v", err)
	}
	e.control.mu.Lock()
	client := fmt.Sprintf("catalog-ch%d", e.control.clients)
	e.control.mu.Unlock()
	s.SetTestClock(e.fb.clock.Now, func(ctx context.Context, d time.Duration) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		e.fb.clock.Advance(d)
		return nil
	})
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), fakeGuard)
		defer cancel()
		if err := s.Close(ctx); err != nil {
			t.Errorf("rcpAttach: closing catalog process %s: %v", client, err)
		}
	})
	return rcProcess{s: s, incarnation: incarnation, client: client}
}

// rcpWriter admits a drain on p of e as main's pcWriter does on a fresh env: Bootstrap, Identify, Reserve with a four
// minute deadline, a writer Pin with a three minute one, and the seeded validation receipt and inventory.
func rcpWriter(t *testing.T, e *rcEnv, p rcProcess) *pcTx {
	t.Helper()
	e.bootstrap(p)
	x := &pcTx{t: t, e: e, p: p, principal: newTestPrincipal()}
	now := e.fb.clock.Now()
	x.cmd = rcDrain(t, x.principal, "node-a", now.Add(9*time.Minute))
	e.access.policy.allow(x.principal, "read", x.cmd.Kind())
	x.identify(now)
	ticket, err := p.s.Reserve(t.Context(), catalog.ReserveArgs{
		Identity: x.id, Command: x.cmd, Credential: e.access.credential(x.principal), Deadline: now.Add(4 * time.Minute),
	})
	if err != nil {
		t.Fatalf("rcpWriter: Reserve: %v", err)
	}
	x.ticket = ticket
	x.plan = catalog.ExecutionPlan{ConstraintGraph: pcGraph(t)}
	x.pin(catalog.PinArgs{Kind: catalog.PinWriter, Deadline: now.Add(3 * time.Minute), Reservation: &x.ticket})
	state := pcState(t)
	x.validation = x.seed("validation.pb", &storage.ValidationRecord{
		FormatVersion: 1, ValidatorVersion: 1, State: storage.ValidationState_VALIDATION_STATE_VALID,
		Mode: storage.ValidationMode_VALIDATION_MODE_CONTROL, TransactionId: string(x.id.Transaction), AttemptId: uint64(x.n()),
		RequestDigest: x.intent.GetRequestDigest(), Base: x.intent.GetBase(), BaseTableStateSha256: state, FinalTableStateSha256: state,
		ConstraintGraphSha256: x.intent.GetConstraintGraphSha256(), ValidatedAt: timestamppb.New(now),
	})
	x.inventory = x.seed("objects.pb", &storage.InventoryRecord{FormatVersion: 1, TransactionId: string(x.id.Transaction), AttemptId: uint64(x.n())})
	return x
}

// rcpAuth is one authentication an rcpAccess answered: the manual time, the fake's journal length when it was asked,
// whether the credential was one given a validity, and the answer.
type rcpAuth struct {
	At       time.Time
	Mark     int
	Expiring bool
	Err      error
}

// rcpAccess answers as its env's rcAccess, except that a credential given a validity stops authenticating once the
// manual clock reaches the validity's end, as a bearer token's lifetime ends; the rcAccess itself mints only tokens
// that never expire. It records each authentication's time and journal position, never tokens.
type rcpAccess struct {
	*rcAccess
	fb *fakeBlob

	mu    sync.Mutex
	until map[string]time.Time
	auths []rcpAuth
}

func newRCPAccess(e *rcEnv) *rcpAccess {
	return &rcpAccess{rcAccess: e.access, fb: e.fb, until: map[string]time.Time{}}
}

// expiring mints a credential proving p that authenticates only before end.
func (a *rcpAccess) expiring(p model.Principal, end time.Time) auth.Credential {
	c := a.rcAccess.credential(p)
	a.mu.Lock()
	defer a.mu.Unlock()
	a.until[c.Token] = end
	return c
}

func (a *rcpAccess) Authenticate(ctx context.Context, c auth.Credential) (model.Principal, error) {
	now, mark := a.fb.clock.Now(), len(a.fb.events())
	a.mu.Lock()
	end, expiring := a.until[c.Token]
	a.mu.Unlock()
	var p model.Principal
	var err error
	if expiring && !now.Before(end) {
		err = errors.ErrUnauthenticated(ctx, errors.New("rcp access: the credential's validity ended"))
	} else {
		p, err = a.rcAccess.Authenticate(ctx, c)
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.auths = append(a.auths, rcpAuth{At: now, Mark: mark, Expiring: expiring, Err: err})
	return p, err
}

func (a *rcpAccess) log() []rcpAuth {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]rcpAuth(nil), a.auths...)
}

// rcpSent returns the requests of op on rel that catalog processes sent from journal position mark on.
func rcpSent(e *rcEnv, mark int, op fakeOp, rel string) []fakeEvent {
	name := e.fb.name(rel)
	var out []fakeEvent
	for _, ev := range e.fb.events()[mark:] {
		if ev.Kind == fakeSent && strings.HasPrefix(ev.Request.Client, "catalog-") && ev.Request.Op == op && ev.Request.Name == name {
			out = append(out, ev)
		}
	}
	return out
}

// rcpLease returns the publication lease ID the attempt's capability persisted.
func rcpLease(x *pcTx) blob.LeaseID {
	return blob.LeaseID(uuid.MustParse(x.attempt().GetCapability().GetPublicationLeaseId()))
}

// TestRCPAuthExpiry commits with a credential whose validity ends while Commit waits on the catalog: on a held
// pre-gate read of the transaction's identity, or on the held acquisition of the capability's pointer lease. Every
// lifetime the commit depends on, the reservation, registration, pin, lifetime gate and pointer lease, stays valid
// throughout; only the credential lapses. DESIGN's pointer fence (DESIGN.md 2246-2253) reauthenticates under the
// pointer lease before the pointer bytes are sent, so an expired credential must publish nothing: no pointer write is
// sent, the pointer keeps its base, and the capability is used at most once. A capability the refusal used is retired:
// a retry does not commit it, and once its lease and the reservation have lapsed resolution concludes Uncommitted. One
// refused before its COMMITTING save and lease acquisition is unused, and a valid retry may still commit it, with
// resolution agreeing; only the pointer lease row then pins DESIGN's placement. The controls hold the same requests
// for the same time with a credential that outlives them and commit. Each row logs the credential's authentications
// against the pointer lease acquisition and the pointer write. Astra's source schedule on c8; the validity is the test
// access checker's, measured on the manual clock.
func TestRCPAuthExpiry(t *testing.T) {
	t.Parallel()

	const (
		identity = iota + 1
		pointerLease
	)
	tests := []struct {
		name string
		// hold is the request Commit is parked on while the clock advances 3s.
		hold int
		// validity is how long the commit's credential authenticates from Commit's start.
		validity time.Duration
		expired  bool
	}{
		{
			name: "Error: a credential that expires during a held pre-gate identity read publishes no pointer",
			hold: identity, validity: 2 * time.Second, expired: true,
		},
		{
			name: "Error: a credential that expires while the pointer lease acquisition is in flight publishes no pointer",
			hold: pointerLease, validity: 2 * time.Second, expired: true,
		},
		{
			name: "Success: a credential valid through a held pre-gate identity read commits",
			hold: identity, validity: 10 * time.Second,
		},
		{
			name: "Success: a credential valid through a held pointer lease acquisition commits",
			hold: pointerLease, validity: 10 * time.Second,
		},
	}

	for _, test := range tests {
		e := newRCEnv(t, rcOptions{})
		access := newRCPAccess(e)
		p := rcpAttach(e, func(a *catalog.NewArgs) { a.Dependencies.Access = access })
		x := rcpWriter(t, e, p)
		pp, err := p.s.Prepare(t.Context(), x.prepareArgs(pcResult(t, 3)))
		if err != nil {
			t.Fatalf("TestRCPAuthExpiry(%s): Prepare: %v", test.name, err)
		}
		lease := rcpLease(x)
		base, ok := e.fb.object(currentRel)
		if !ok {
			t.Fatalf("TestRCPAuthExpiry(%s): no current pointer", test.name)
		}
		match := func(r fakeRequest) bool {
			return r.Client == p.client && r.Op == fakeGet && r.Name == e.fb.name(rtTxRel(x.id.Transaction, "identity.pb"))
		}
		if test.hold == pointerLease {
			match = func(r fakeRequest) bool { return r.Client == p.client && r.Op == fakeAcquire && r.Lease == lease }
		}
		held := e.fb.arm(fakeFault{Match: match, Hold: true})
		start := e.fb.clock.Now()
		cred := access.expiring(x.principal, start.Add(test.validity))
		mark, auths := len(e.fb.events()), len(access.log())

		var got model.TransactionResult
		returned := make(chan struct{})
		g := context.Pool(t.Context()).Group()
		g.Go(t.Context(), func(context.Context) error {
			defer close(returned)
			got, err = p.s.Commit(t.Context(), catalog.CommitArgs{Proposal: pp, Command: x.cmd, Credential: cred})
			return nil
		})
		held.InFlight()
		e.fb.clock.Advance(3 * time.Second)
		held.Apply()
		held.Respond(fakeAnswered)
		<-returned
		if werr := g.Wait(t.Context()); werr != nil {
			t.Fatalf("TestRCPAuthExpiry(%s): %v", test.name, werr)
		}

		acquired := rcpSent(e, mark, fakeAcquire, currentRel)
		puts := rcpSent(e, mark, fakePut, currentRel)
		for _, a := range access.log()[auths:] {
			if a.Expiring {
				t.Logf("TestRCPAuthExpiry(%s): commit credential authenticated at +%v (journal %d): %v", test.name, a.At.Sub(start), a.Mark, a.Err)
			}
		}
		for _, ev := range acquired {
			t.Logf("TestRCPAuthExpiry(%s): pointer lease acquisition sent at +%v: %v", test.name, ev.At.Sub(start), ev)
		}
		for _, ev := range puts {
			t.Logf("TestRCPAuthExpiry(%s): pointer write sent at +%v: %v", test.name, ev.At.Sub(start), ev)
		}
		t.Logf("TestRCPAuthExpiry(%s): Commit = (%v, %v)", test.name, got.Type(), err)
		uses := 0
		for _, ev := range acquired {
			if ev.Request.Lease == lease {
				uses++
			}
		}
		if uses > 1 {
			t.Errorf("TestRCPAuthExpiry(%s): the capability's pointer lease was acquired %d times", test.name, uses)
		}
		current, _ := e.fb.object(currentRel)

		if !test.expired {
			if err != nil || got.Type() != model.TransactionResultTypeCommitted || len(puts) != 1 || uses != 1 {
				t.Errorf("TestRCPAuthExpiry(%s): Commit = (%v, %v) with %d pointer writes and %d lease uses, want one commit", test.name, got.Type(), err, len(puts), uses)
			}
			continue
		}
		if len(puts) != 0 || string(current.Data) != string(base.Data) {
			t.Errorf("TestRCPAuthExpiry(%s): a credential whose validity ended at +%v sent %d pointer writes (Commit = %v, %v); the pointer fence must reauthenticate before sending", test.name, test.validity, len(puts), got.Type(), err)
			continue
		}
		if err == nil || got.Type() == model.TransactionResultTypeCommitted {
			t.Errorf("TestRCPAuthExpiry(%s): Commit = (%v, %v) published nothing yet did not fail", test.name, got.Type(), err)
		}
		// A capability is used once its COMMITTING save or its pointer lease acquisition was sent. A refusal before
		// either leaves it unused, and a retry with a valid credential may then still commit it; only a used
		// capability is retired.
		phase := x.attempt().GetPhase()
		used := uses > 0 || phase != storage.AttemptPhase_ATTEMPT_PHASE_PREPARED
		t.Logf("TestRCPAuthExpiry(%s): after the refusal the attempt is %v with %d capability lease acquisitions (used = %v)", test.name, phase, uses, used)
		retry := len(e.fb.events())
		again, err := x.commit(pp)
		if used && (err == nil || again.Type() == model.TransactionResultTypeCommitted) {
			t.Errorf("TestRCPAuthExpiry(%s): a repeated Commit with a valid credential = (%v, %v), want no commit of the used capability", test.name, again.Type(), err)
		}
		e.fb.clock.Advance(2 * time.Minute)
		resolved, err := p.s.ResolveTransaction(t.Context(), x.id.Transaction)
		want := model.TransactionResultTypeUncommitted
		if !used && again.Type() == model.TransactionResultTypeCommitted {
			want = model.TransactionResultTypeCommitted
		}
		if err != nil || resolved.Type() != want {
			t.Errorf("TestRCPAuthExpiry(%s): ResolveTransaction after the capability lapsed = (%v, %v), want %v", test.name, resolved.Type(), err, want)
		}
		if n := len(rcpSent(e, mark, fakePut, currentRel)) - len(rcpSent(e, retry, fakePut, currentRel)); n != 0 {
			t.Errorf("TestRCPAuthExpiry(%s): %d pointer writes after the credential expired", test.name, n)
		}
		if n := len(rcpSent(e, retry, fakePut, currentRel)); (used && n != 0) || n > 1 {
			t.Errorf("TestRCPAuthExpiry(%s): %d pointer writes after the retry of a capability with used = %v", test.name, n, used)
		}
		uses = 0
		for _, ev := range rcpSent(e, mark, fakeAcquire, currentRel) {
			if ev.Request.Lease == lease {
				uses++
			}
		}
		if uses > 1 {
			t.Errorf("TestRCPAuthExpiry(%s): the capability's pointer lease was acquired %d times in all", test.name, uses)
		}
		for _, b := range rcBodies(e) {
			t.Errorf("TestRCPAuthExpiry(%s): %s", test.name, b)
		}
	}
}

const currentRel = "catalog/current.pb"
