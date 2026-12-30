package catalog_test

// Self-checks of runtime-boundary-v1's completion_budget unused_reserve_retirement: Reconcile retires an enrolled
// work's unused completion reserve only on this client's own complete, verified reads of the catalog's real records,
// and never retires actual growth or pending debt. They drive the TEST-ONLY fake directly, playing the catalog's part
// with real storage records, so they are not evidence about the catalog runtime.

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"testing"
	"uuid"

	"github.com/gostdlib/base/values/sizes"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

const (
	chTerminal  = storage.AttemptPhase_ATTEMPT_PHASE_TERMINAL
	chAdmitting = storage.AttemptPhase_ATTEMPT_PHASE_ADMITTING
	chResolving = storage.AttemptPhase_ATTEMPT_PHASE_RESOLVING
	chPendingO  = storage.AttemptOutcome_ATTEMPT_OUTCOME_PENDING
	chUncommit  = storage.AttemptOutcome_ATTEMPT_OUTCOME_DEFINITIVELY_UNCOMMITTED
)

// chMarshal returns m's deterministic encoding.
func chMarshal(t *testing.T, m proto.Message) []byte {
	t.Helper()
	b, err := proto.MarshalOptions{Deterministic: true}.Marshal(m)
	if err != nil {
		t.Fatalf("chMarshal(%T): %v", m, err)
	}
	return b
}

// chIdentityRecord is an identity record of tx. The fields the fake does not read are filled only to look real.
func chIdentityRecord(tx model.TransactionID) *storage.IdentityRecord {
	sum := sha256.Sum256([]byte(tx))
	return &storage.IdentityRecord{
		FormatVersion: 1, TransactionId: string(tx), IdempotencyKey: "key-" + string(tx),
		RequestKind: "iceflow.v1.Iceflow/Commit", RequestDigest: hex.EncodeToString(sum[:]),
		ExecutionMode: storage.ExecutionMode_EXECUTION_MODE_PUBLICATION,
	}
}

// chStatusRecord is id's status record at revision rev with attempts, naming active when it is nonzero.
func chStatusRecord(id *storage.IdentityRecord, rev, active uint64, attempts ...*storage.AttemptStatus) *storage.StatusRecord {
	s := &storage.StatusRecord{
		FormatVersion: 1, TransactionId: id.GetTransactionId(), RequestDigest: id.GetRequestDigest(),
		ExecutionMode: id.GetExecutionMode(), Revision: rev, Attempts: attempts,
	}
	if active != 0 {
		s.ActiveAttempt = proto.Uint64(active)
	}
	return s
}

func chAttemptStatus(n uint64, phase storage.AttemptPhase, outcome storage.AttemptOutcome) *storage.AttemptStatus {
	return &storage.AttemptStatus{AttemptId: n, Phase: phase, Outcome: outcome}
}

// chLedger is st without the cut and the listing count, which a new client's Refresh changes.
func chLedger(st chState) chState {
	st.Cut, st.Refreshes = chCut{}, 0
	return st
}

// chUnverifiedReads reports each body a dispatcher client read without a body error that it did not read to its
// verified end and close, as the runtime suites' audit does for every catalog- client.
func chUnverifiedReads(fb *fakeBlob) []string {
	var out []string
	for _, b := range fb.bodyStates() {
		if strings.HasPrefix(b.Client, "catalog-ch") && b.Err == nil && !(b.Verified && b.EOF && b.Closed) {
			out = append(out, fmt.Sprintf("%s read %d of %d bytes of %s (verified %v, EOF %v, closed %v)",
				b.Client, b.Read, b.Size, b.Name, b.Verified, b.EOF, b.Closed))
		}
	}
	return out
}

// chRetireVary is the one input a TestCHFakeRetireAttempt row changes in the retirement schedule.
type chRetireVary uint8

const (
	chRetireAsIs chRetireVary = iota
	chRetireOneShort
	chRetireRestartReconcile
	chRetireRestartOnly
	chRetireResolving
	chRetireStillActive
	chRetireUnallocated
	chRetireOtherTx
	chRetireOtherRequest
	chRetireUnknownField
	chRetireLiveRegistration
	chRetireHeldReservation
	chRetireUnresolved
	chRetireStatusUnavailable
	chRetireStatusShort
	chRetireCanceled
)

// chRetirePlan is the byte-exact record sequence of attempt 2 of tx, retried after its terminal attempt 1, and of
// attempt 1 of next, the attempt whose admission shows whether the reserve was retired.
type chRetirePlan struct {
	tx, next model.TransactionID

	// Seeded before the first listing.
	identity, status, lifetimes, nextIdentity, nextStatus []byte
	// Written in order: the status CAS that admits and begins attempt 2, the registry add of its registration and
	// reservation, an unresolved create when the row needs one, its required terminal status and the zero-Work
	// required registry cleanup; then the next attempt's admission.
	admit, register, unresolved, resolve, cleanup, nextAdmit []byte
}

func chPlanRetire(t *testing.T, vary chRetireVary) chRetirePlan {
	t.Helper()
	p := chRetirePlan{tx: chNewTx(), next: chNewTx()}
	id := chIdentityRecord(p.tx)
	first := chAttemptStatus(1, chTerminal, chUncommit)
	incarnation := uuid.New().String()
	reg := &storage.Registration{
		Id: uuid.New().String(), Incarnation: incarnation, Kind: storage.RegistrationKind_REGISTRATION_KIND_WRITER,
		State: storage.RegistrationState_REGISTRATION_STATE_LIVE, OutputPrefixes: []string{chTxRel(p.tx, "attempts/2/")},
		Attempt: &storage.RegistrationAttempt{TransactionId: string(p.tx), AttemptId: 2},
	}
	res := &storage.Reservation{
		TicketId: uuid.New().String(), HolderIncarnation: incarnation, LaneLeaseId: uuid.New().String(),
		TransactionId: string(p.tx), AttemptId: 2,
	}
	resolve := chStatusRecord(id, 4, 0, first, chAttemptStatus(2, chTerminal, chUncommit))
	cleanup := &storage.LifetimesRecord{FormatVersion: 1, Revision: 3}
	switch vary {
	case chRetireResolving:
		resolve = chStatusRecord(id, 4, 2, first, chAttemptStatus(2, chResolving, chPendingO))
	case chRetireStillActive:
		resolve.ActiveAttempt = proto.Uint64(2)
	case chRetireUnallocated:
		resolve = chStatusRecord(id, 4, 0, first)
	case chRetireOtherTx:
		resolve.TransactionId = string(chNewTx())
	case chRetireOtherRequest:
		resolve.RequestDigest = strings.Repeat("0", len(resolve.RequestDigest))
	case chRetireLiveRegistration:
		cleanup.Registrations = []*storage.Registration{reg}
	case chRetireHeldReservation:
		cleanup.Reservation = res
	case chRetireUnresolved:
		p.unresolved = chBytes(100, 'p')
	}
	p.identity = chMarshal(t, id)
	p.status = chMarshal(t, chStatusRecord(id, 2, 0, first))
	p.lifetimes = chMarshal(t, &storage.LifetimesRecord{FormatVersion: 1, Revision: 1})
	p.admit = chMarshal(t, chStatusRecord(id, 3, 2, first, chAttemptStatus(2, chAdmitting, chPendingO)))
	p.register = chMarshal(t, &storage.LifetimesRecord{
		FormatVersion: 1, Revision: 2, Registrations: []*storage.Registration{reg}, Reservation: res,
	})
	p.resolve = chMarshal(t, resolve)
	if vary == chRetireUnknownField {
		p.resolve = protowire.AppendVarint(protowire.AppendTag(p.resolve, 99, protowire.VarintType), 1)
	}
	p.cleanup = chMarshal(t, cleanup)
	nid := chIdentityRecord(p.next)
	p.nextIdentity = chMarshal(t, nid)
	p.nextStatus = chMarshal(t, chStatusRecord(nid, 1, 0))
	p.nextAdmit = chMarshal(t, chStatusRecord(nid, 2, 1, chAttemptStatus(1, chAdmitting, chPendingO)))
	return p
}

// capacity is the least Capacity that funds the next attempt once attempt 2's unused reserve is retired: the anchor
// pools, the listed bytes, every write's retained growth over the version it replaces, the unresolved create's debt,
// the next admission's growth and its envelope. Required writes move growth from a reserve to settled growth, which
// changes nothing here.
func (p chRetirePlan) capacity() int64 {
	grow := func(old, new []byte) int64 { return max(0, int64(len(new)-len(old))) }
	var pools int64
	for _, pool := range chDefaultPolicy(chScope, 1).Anchors {
		pools += pool
	}
	listed := int64(len(p.identity) + len(p.status) + len(p.lifetimes) + len(p.nextIdentity) + len(p.nextStatus))
	return pools + listed + grow(p.status, p.admit) + grow(p.lifetimes, p.register) + int64(len(p.unresolved)) +
		grow(p.admit, p.resolve) + grow(p.nextStatus, p.nextAdmit) + rcEnvelope
}

// chRetireRun is a retirement schedule run up to the Reconcile that may retire attempt 2's reserve.
type chRetireRun struct {
	p    chRetirePlan
	e    chEnv
	c    *chClient
	work catalog.ControlWork
	// resolved is the terminal status write, resolvedTag the ETag it wrote.
	resolved    catalog.ControlWrite
	resolvedTag blob.ETag
	nextTag     blob.ETag
}

// chStartRetire seeds p's records, attaches and lists, then admits attempt 2, registers it, leaves p's unresolved
// create in flight, writes its terminal status and cleans up its registration and reservation.
func chStartRetire(t *testing.T, p chRetirePlan, capacity int64) chRetireRun {
	t.Helper()
	r := chRetireRun{p: p, e: newCHEnv(t, func(pol *chPolicy) { pol.Capacity = capacity })}
	r.work = catalog.ControlWork{Transaction: p.tx, Attempt: 2}
	e, status := r.e, chTxRel(p.tx, "status.pb")
	e.fb.seed(chTxRel(p.tx, "identity.pb"), p.identity)
	tag := e.fb.seed(status, p.status)
	lifeTag := e.fb.seed(chLifetimes, p.lifetimes)
	e.fb.seed(chTxRel(p.next, "identity.pb"), p.nextIdentity)
	r.nextTag = e.fb.seed(chTxRel(p.next, "status.pb"), p.nextStatus)
	r.c = e.attach(t)
	e.refresh(t, r.c)
	tag = e.write(t, r.c, chW(r.work, catalog.ControlNewGrowth, chBegin(rcEnvelope), e.replace(status, p.admit, tag))).ETag
	lifeTag = e.write(t, r.c, chW(r.work, catalog.ControlNewGrowth, nil, e.replace(chLifetimes, p.register, lifeTag))).ETag
	if p.unresolved != nil {
		rel := chTxRel(p.tx, "attempts/2/proposal.pb")
		e.held(t, r.c, rel, chW(r.work, catalog.ControlNewGrowth, nil, e.create(rel, p.unresolved)))
	}
	r.resolved = chW(r.work, catalog.ControlRequired, nil, e.replace(status, p.resolve, tag))
	r.resolvedTag = e.write(t, r.c, r.resolved).ETag
	e.write(t, r.c, chW(catalog.ControlWork{}, catalog.ControlRequired, nil, e.replace(chLifetimes, p.cleanup, lifeTag)))
	return r
}

// admitNext writes the next attempt's admission with its envelope through c.
func (r chRetireRun) admitNext(t *testing.T, c *chClient) error {
	t.Helper()
	next := catalog.ControlWork{Transaction: r.p.next, Attempt: 1}
	_, err := c.Write(t.Context(), chW(next, catalog.ControlNewGrowth, chBegin(rcEnvelope),
		r.e.replace(chTxRel(r.p.next, "status.pb"), r.p.nextAdmit, r.nextTag)))
	return err
}

func TestCHFakeRetireAttempt(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		vary chRetireVary
		// wantRetire is whether Reconcile retires the attempt's unused reserve; wantFunded whether the next
		// attempt's envelope then fits.
		wantRetire bool
		wantFunded bool
		wantErr    bool
		wantType   errors.Type
	}{
		{
			name: "Success: terminal status, registry cleanup and Reconcile retire the unused reserve and fund the next attempt at exact capacity",
			vary: chRetireAsIs, wantRetire: true, wantFunded: true,
		},
		{
			name: "Success: one byte less capacity still refuses the next attempt after retirement, so only the unused reserve was retired",
			vary: chRetireOneShort, wantRetire: true,
		},
		{
			name: "Success: a new client's Reconcile after Close and a new listing retires the reserve the closed client left",
			vary: chRetireRestartReconcile, wantRetire: true, wantFunded: true,
		},
		{name: "Success: Close, a new client and a new listing without Reconcile retire nothing", vary: chRetireRestartOnly},
		{name: "Success: a required RESOLVING mark is not terminal status", vary: chRetireResolving},
		{name: "Success: a terminal attempt the status still names active is not proven terminal", vary: chRetireStillActive},
		{name: "Success: a status without the attempt, whose predecessor is terminal, proves nothing of it", vary: chRetireUnallocated},
		{name: "Success: a status at the transaction's path naming another transaction proves nothing", vary: chRetireOtherTx},
		{name: "Success: a status bound to another request than the identity proves nothing", vary: chRetireOtherRequest},
		{name: "Success: a status with an unknown top-level field is not a verified record", vary: chRetireUnknownField},
		{name: "Success: the attempt's registration is still live", vary: chRetireLiveRegistration},
		{name: "Success: the attempt still holds the publication reservation", vary: chRetireHeldReservation},
		{name: "Success: an unresolved create of the attempt keeps both its debt and the reserve", vary: chRetireUnresolved},
		{
			name: "Error: a status read that fails before an answer retires nothing and returns its error",
			vary: chRetireStatusUnavailable, wantErr: true, wantType: errors.TypeTemporaryUnavailable,
		},
		{
			name: "Error: a status body that ends short retires nothing and returns its error",
			vary: chRetireStatusShort, wantErr: true, wantType: errors.TypeObjectUnavailable,
		},
		{
			name: "Error: a context that ends during the status read retires nothing and returns context.Canceled",
			vary: chRetireCanceled, wantErr: true,
		},
	}

	for _, test := range tests {
		p := chPlanRetire(t, test.vary)
		capacity := p.capacity()
		if test.vary == chRetireOneShort {
			capacity--
		}
		r := chStartRetire(t, p, capacity)
		e, c, status := r.e, r.c, chTxRel(p.tx, "status.pb")
		before := chLedger(e.d.state())
		held, _ := e.d.work(r.work)

		if test.vary == chRetireRestartReconcile || test.vary == chRetireRestartOnly {
			if err := c.Close(t.Context()); err != nil {
				t.Fatalf("TestCHFakeRetireAttempt(%s): Close: %v", test.name, err)
			}
			c = e.attach(t)
			e.refresh(t, c)
		}
		ctx, cancel := context.WithCancel(t.Context())
		switch test.vary {
		case chRetireStatusUnavailable:
			e.fb.arm(fakeFault{Match: e.fb.on(fakeGet, status), Unsent: fakeNoConnection})
		case chRetireStatusShort:
			e.fb.arm(fakeFault{Match: e.fb.on(fakeGet, status), Body: fakeBodyShort, BodyAt: 3})
		case chRetireCanceled:
			match := e.fb.on(fakeGet, status)
			e.fb.arm(fakeFault{Match: func(req fakeRequest) bool {
				if match(req) {
					cancel()
					return true
				}
				return false
			}})
		}
		var err error
		if test.vary != chRetireRestartOnly {
			err = c.Reconcile(ctx, r.work)
		}
		cancel()
		if test.vary == chRetireCanceled {
			if !errors.Is(err, context.Canceled) {
				t.Errorf("TestCHFakeRetireAttempt(%s): Reconcile got %v, want context.Canceled", test.name, err)
			}
		} else if msg := chCheckErr(err, test.wantErr, test.wantType, chAnyPerm); msg != "" {
			t.Errorf("TestCHFakeRetireAttempt(%s): Reconcile %s", test.name, msg)
		}

		want, wantLeft := before, held.Remaining
		if test.wantRetire {
			want.Reserved -= held.Remaining
			wantLeft = 0
		}
		if after := chLedger(e.d.state()); !chSameLedger(after, want) {
			t.Errorf("TestCHFakeRetireAttempt(%s): got accounting %+v, want %+v", test.name, after, want)
		}
		if got, _ := e.d.work(r.work); got.Remaining != wantLeft {
			t.Errorf("TestCHFakeRetireAttempt(%s): the attempt has %d of its reserve left, want %d", test.name, got.Remaining, wantLeft)
		}
		if msg := chCheckBound(e.d); msg != "" {
			t.Errorf("TestCHFakeRetireAttempt(%s): %s", test.name, msg)
		}
		for _, v := range chUnverifiedReads(e.fb) {
			t.Errorf("TestCHFakeRetireAttempt(%s): %s", test.name, v)
		}

		ledger, puts := chLedger(e.d.state()), e.puts(chTxRel(p.next, "status.pb"))
		err = r.admitNext(t, c)
		if msg := chCheckErr(err, !test.wantFunded, errors.TypeResourceExhausted, chRetryable); msg != "" {
			t.Errorf("TestCHFakeRetireAttempt(%s): the next attempt's admission %s", test.name, msg)
			continue
		}
		if test.wantFunded {
			continue
		}
		if n := e.puts(chTxRel(p.next, "status.pb")) - puts; n != 0 {
			t.Errorf("TestCHFakeRetireAttempt(%s): the refused admission sent %d Puts, want none", test.name, n)
		}
		if after := chLedger(e.d.state()); !chSameLedger(after, ledger) {
			t.Errorf("TestCHFakeRetireAttempt(%s): the refused admission changed the accounting from %+v to %+v", test.name, ledger, after)
		}
	}
}

func chSameLedger(a, b chState) bool {
	if a.Settled != b.Settled || a.Debt != b.Debt || a.Reserved != b.Reserved || a.PendingOps != b.PendingOps ||
		a.PendingBytes != b.PendingBytes || len(a.Anchors) != len(b.Anchors) {
		return false
	}
	for k, v := range a.Anchors {
		if b.Anchors[k] != v {
			return false
		}
	}
	return true
}

// TestCHFakeRetireTombstone checks that a retired work admits no later write, that a repeated ID of one of its
// recorded writes still returns the recorded outcome unsent, and that a second Reconcile retires nothing more.
func TestCHFakeRetireTombstone(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// write returns the later write; nil reconciles again instead.
		write    func(r chRetireRun) catalog.ControlWrite
		wantErr  bool
		wantType errors.Type
	}{
		{
			name: "Error: a required same-bytes rewrite of the retired attempt's status is refused unsent",
			write: func(r chRetireRun) catalog.ControlWrite {
				return chW(r.work, catalog.ControlRequired, nil, r.e.replace(chTxRel(r.p.tx, "status.pb"), r.p.resolve, r.resolvedTag))
			},
			wantErr: true, wantType: errors.TypeInvalidArgument,
		},
		{
			name: "Error: new growth of the retired attempt is refused unsent",
			write: func(r chRetireRun) catalog.ControlWrite {
				return chW(r.work, catalog.ControlNewGrowth, nil, r.e.create(chTxRel(r.p.tx, "attempts/2/late.pb"), chBytes(10, 'l')))
			},
			wantErr: true, wantType: errors.TypeInvalidArgument,
		},
		{
			name: "Error: a Begin topping up the retired attempt is refused unsent",
			write: func(r chRetireRun) catalog.ControlWrite {
				return chW(r.work, catalog.ControlNewGrowth, chBegin(rcEnvelope), r.e.create(chTxRel(r.p.tx, "attempts/2/late.pb"), chBytes(10, 'l')))
			},
			wantErr: true, wantType: errors.TypeInvalidArgument,
		},
		{
			name: "Success: repeating the terminal status write's ID returns its recorded result unsent",
			write: func(r chRetireRun) catalog.ControlWrite {
				w := r.resolved
				w.Put.Body = &chBody{data: r.p.resolve}
				return w
			},
		},
		{name: "Success: a second Reconcile retires nothing more"},
	}

	for _, test := range tests {
		r := chStartRetire(t, chPlanRetire(t, chRetireAsIs), 256*sizes.MiB)
		e := r.e
		if err := r.c.Reconcile(t.Context(), r.work); err != nil {
			t.Errorf("TestCHFakeRetireTombstone(%s): the first Reconcile: %v", test.name, err)
		}
		if got, _ := e.d.work(r.work); got.Remaining != 0 {
			t.Errorf("TestCHFakeRetireTombstone(%s): the first Reconcile left %d of the reserve, want it retired", test.name, got.Remaining)
		}
		before, puts := chLedger(e.d.state()), e.puts("")
		if test.write == nil {
			if err := r.c.Reconcile(t.Context(), r.work); err != nil {
				t.Errorf("TestCHFakeRetireTombstone(%s): %v", test.name, err)
			}
		} else {
			w := test.write(r)
			res, err := r.c.Write(t.Context(), w)
			if msg := chCheckErr(err, test.wantErr, test.wantType, chPermanent); msg != "" {
				t.Errorf("TestCHFakeRetireTombstone(%s): %s", test.name, msg)
			}
			if _, recorded := e.d.op(w.ID); test.wantErr && recorded {
				t.Errorf("TestCHFakeRetireTombstone(%s): the refused write was recorded", test.name)
			}
			if !test.wantErr && res.ETag != r.resolvedTag {
				t.Errorf("TestCHFakeRetireTombstone(%s): the repeat returned ETag %s, want the recorded %s", test.name, res.ETag, r.resolvedTag)
			}
		}
		if n := e.puts("") - puts; n != 0 {
			t.Errorf("TestCHFakeRetireTombstone(%s): sent %d Puts, want none", test.name, n)
		}
		if after := chLedger(e.d.state()); !chSameLedger(after, before) {
			t.Errorf("TestCHFakeRetireTombstone(%s): changed the accounting from %+v to %+v", test.name, before, after)
		}
	}
}

// TestCHFakeRetireInit checks identity initialization: Work{T,0}'s unused reserve is retired once Reconcile reads a
// matching identity and status and no write of the work is unresolved.
func TestCHFakeRetireInit(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// status is how the required status create ends: written, held unresolved, or never sent.
		status     string
		other      bool
		wantRetire bool
	}{
		{name: "Success: a matching identity and status retire what the status create left of the budget", status: "written", wantRetire: true},
		{name: "Error: no status yet retires nothing", status: "none"},
		{name: "Error: an unresolved status create retires nothing", status: "held"},
		{name: "Error: a status bound to another request than the identity retires nothing", status: "written", other: true},
	}

	for _, test := range tests {
		e := newCHEnv(t, nil)
		c := e.attach(t)
		e.refresh(t, c)
		tx := chNewTx()
		work := catalog.ControlWork{Transaction: tx}
		id := chIdentityRecord(tx)
		st := chStatusRecord(id, 1, 0)
		if test.other {
			st.RequestDigest = strings.Repeat("0", len(st.RequestDigest))
		}
		identity, status := chMarshal(t, id), chMarshal(t, st)
		// The budget is twice the status create's, so a part is left to retire.
		e.write(t, c, chW(work, catalog.ControlNewGrowth, chBegin(2*int64(len(status))), e.create(chTxRel(tx, "identity.pb"), identity)))
		create := chW(work, catalog.ControlRequired, nil, e.create(chTxRel(tx, "status.pb"), status))
		switch test.status {
		case "written":
			e.write(t, c, create)
		case "held":
			e.held(t, c, chTxRel(tx, "status.pb"), create)
		}
		before := chLedger(e.d.state())
		held, _ := e.d.work(work)
		if err := c.Reconcile(t.Context(), work); err != nil {
			t.Errorf("TestCHFakeRetireInit(%s): Reconcile: %v", test.name, err)
		}
		want, wantLeft := before, held.Remaining
		if test.wantRetire {
			want.Reserved -= held.Remaining
			wantLeft = 0
		}
		if after := chLedger(e.d.state()); !chSameLedger(after, want) {
			t.Errorf("TestCHFakeRetireInit(%s): got accounting %+v, want %+v", test.name, after, want)
		}
		if got, _ := e.d.work(work); got.Remaining != wantLeft || held.Remaining == 0 {
			t.Errorf("TestCHFakeRetireInit(%s): the work has %d of %d left, want %d", test.name, got.Remaining, held.Remaining, wantLeft)
		}
		for _, v := range chUnverifiedReads(e.fb) {
			t.Errorf("TestCHFakeRetireInit(%s): %s", test.name, v)
		}
	}
}

// TestCHFakeRetireReuse checks that a 256 MiB scope, which funds three attempt envelopes at once, funds three more
// once the first three are terminal and reconciled, and still refuses a fourth while they are not reconciled.
func TestCHFakeRetireReuse(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		reconcile bool
		wantErr   bool
	}{
		{name: "Success: three terminal, reconciled attempts fund three more", reconcile: true},
		{name: "Error: three terminal attempts never reconciled leave no room for a fourth", wantErr: true},
	}

	for _, test := range tests {
		e := newCHEnv(t, func(p *chPolicy) { p.Capacity = 256 * sizes.MiB })
		type attempt struct {
			work                   catalog.ControlWork
			admit, resolve, status []byte
			tag                    blob.ETag
		}
		as := make([]attempt, 6)
		for i := range as {
			tx := chNewTx()
			id := chIdentityRecord(tx)
			as[i] = attempt{
				work:    catalog.ControlWork{Transaction: tx, Attempt: 1},
				status:  chMarshal(t, chStatusRecord(id, 1, 0)),
				admit:   chMarshal(t, chStatusRecord(id, 2, 1, chAttemptStatus(1, chAdmitting, chPendingO))),
				resolve: chMarshal(t, chStatusRecord(id, 3, 0, chAttemptStatus(1, chTerminal, chUncommit))),
			}
			e.fb.seed(chTxRel(tx, "identity.pb"), chMarshal(t, id))
			as[i].tag = e.fb.seed(chTxRel(tx, "status.pb"), as[i].status)
		}
		e.fb.seed(chLifetimes, chMarshal(t, &storage.LifetimesRecord{FormatVersion: 1, Revision: 1}))
		c := e.attach(t)
		e.refresh(t, c)
		status := func(a attempt) string { return chTxRel(a.work.Transaction, "status.pb") }
		for i := range as[:3] {
			a := &as[i]
			a.tag = e.write(t, c, chW(a.work, catalog.ControlNewGrowth, chBegin(rcEnvelope), e.replace(status(*a), a.admit, a.tag))).ETag
		}
		for _, a := range as[:3] {
			e.write(t, c, chW(a.work, catalog.ControlRequired, nil, e.replace(status(a), a.resolve, a.tag)))
			if !test.reconcile {
				continue
			}
			if err := c.Reconcile(t.Context(), a.work); err != nil {
				t.Errorf("TestCHFakeRetireReuse(%s): Reconcile: %v", test.name, err)
			}
		}
		for i, a := range as[3:] {
			_, err := c.Write(t.Context(), chW(a.work, catalog.ControlNewGrowth, chBegin(rcEnvelope), e.replace(status(a), a.admit, a.tag)))
			if msg := chCheckErr(err, test.wantErr, errors.TypeResourceExhausted, chRetryable); msg != "" {
				t.Errorf("TestCHFakeRetireReuse(%s): attempt %d: %s", test.name, i+4, msg)
			}
			if test.wantErr {
				break
			}
		}
		if msg := chCheckBound(e.d); msg != "" {
			t.Errorf("TestCHFakeRetireReuse(%s): %s", test.name, msg)
		}
	}
}

// TestCHFakeReconcileReads checks that Reconcile reads every body it opens to its verified end and closes it, as the
// runtime suites' audit requires of a catalog- client, and that a body that fails verification settles nothing.
func TestCHFakeReconcileReads(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// body faults Reconcile's read of the replaced version.
		body      fakeBodyFault
		wantErr   bool
		wantType  errors.Type
		wantState chOpState
	}{
		{name: "Success: the replaced version's body is read to its verified end and closed before it is charged", wantState: chCharged},
		{
			name: "Error: a body that ends short is an error and settles nothing",
			body: fakeBodyShort, wantErr: true, wantType: errors.TypeObjectUnavailable, wantState: chPending,
		},
	}

	for _, test := range tests {
		e := newCHEnv(t, nil)
		c := e.attach(t)
		e.refresh(t, c)
		tx := chNewTx()
		work, rel := catalog.ControlWork{Transaction: tx}, chTxRel(tx, "identity.pb")
		etag := e.write(t, c, chW(work, catalog.ControlNewGrowth, chBegin(1000), e.create(rel, chBytes(40, 'i')))).ETag
		w := chW(work, catalog.ControlNewGrowth, nil, e.replace(rel, chBytes(60, 'j'), etag))
		e.fb.arm(fakeFault{Match: e.fb.on(fakePut, rel), Reply: fakeDropped})
		if _, err := c.Write(t.Context(), w); e.opState(w.ID) != chPending {
			t.Fatalf("TestCHFakeReconcileReads(%s): the dropped write is %v (%v), want pending", test.name, e.opState(w.ID), err)
		}
		e.fb.seed(rel, chBytes(50, 'x'))
		if test.body != fakeBodyIntact {
			e.fb.arm(fakeFault{Match: e.fb.on(fakeGet, rel), Body: test.body, BodyAt: 7})
		}
		err := c.Reconcile(t.Context(), work)
		if msg := chCheckErr(err, test.wantErr, test.wantType, chAnyPerm); msg != "" {
			t.Errorf("TestCHFakeReconcileReads(%s): %s", test.name, msg)
		}
		if got := e.opState(w.ID); got != test.wantState {
			t.Errorf("TestCHFakeReconcileReads(%s): got operation %v, want %v", test.name, got, test.wantState)
		}
		for _, v := range chUnverifiedReads(e.fb) {
			t.Errorf("TestCHFakeReconcileReads(%s): %s", test.name, v)
		}
	}
}

// TestCHFakeRetireRecheck checks that retirement is decided under the model's lock after the proof reads: a write of
// the work admitted while Reconcile was reading its proof keeps the reserve, and a later Reconcile retires it.
func TestCHFakeRetireRecheck(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// during writes new growth of the attempt while Reconcile's registry read is parked.
		during     bool
		wantRetire bool
	}{
		{name: "Success: a parked proof read with no write of the work meanwhile retires the reserve", wantRetire: true},
		{name: "Error: a write of the work admitted and answered while the proof was read retires nothing", during: true},
	}

	for _, test := range tests {
		r := chStartRetire(t, chPlanRetire(t, chRetireAsIs), 256*sizes.MiB)
		e := r.e
		held, _ := e.d.work(r.work)
		h := e.fb.arm(fakeFault{Match: e.fb.on(fakeGet, chLifetimes), Stall: true})
		call := chGo(t.Context(), func() error { return r.c.Reconcile(t.Context(), r.work) })
		h.Stalled()
		if test.during {
			e.write(t, r.c, chW(r.work, catalog.ControlNewGrowth, nil, e.create(chTxRel(r.p.tx, "attempts/2/late.pb"), chBytes(10, 'l'))))
		}
		before := chLedger(e.d.state())
		h.Send()
		if err := call.wait(t); err != nil {
			t.Errorf("TestCHFakeRetireRecheck(%s): Reconcile: %v", test.name, err)
		}

		want, wantLeft := before, held.Remaining
		if test.wantRetire {
			want.Reserved -= held.Remaining
			wantLeft = 0
		}
		if after := chLedger(e.d.state()); !chSameLedger(after, want) {
			t.Errorf("TestCHFakeRetireRecheck(%s): got accounting %+v, want %+v", test.name, after, want)
		}
		if got, _ := e.d.work(r.work); got.Remaining != wantLeft || got.Retired != test.wantRetire {
			t.Errorf("TestCHFakeRetireRecheck(%s): the attempt has %d left and retired %v, want %d and %v",
				test.name, got.Remaining, got.Retired, wantLeft, test.wantRetire)
		}

		// With nothing of the work in flight, a new Reconcile proves it complete and retires what is left.
		if err := r.c.Reconcile(t.Context(), r.work); err != nil {
			t.Errorf("TestCHFakeRetireRecheck(%s): the second Reconcile: %v", test.name, err)
		}
		if got, _ := e.d.work(r.work); got.Remaining != 0 || !got.Retired {
			t.Errorf("TestCHFakeRetireRecheck(%s): after the second Reconcile the attempt has %d left and retired %v, want 0 and true",
				test.name, got.Remaining, got.Retired)
		}
	}
}
