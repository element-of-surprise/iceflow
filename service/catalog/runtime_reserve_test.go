package catalog_test

// Runtime tests of catalog.Reserve, RenewReservation and ReleaseReservation against the fake Blob backend of
// fakeblob_test.go and the signed genesis fixture. They drive the publication lane, the nonrenewed lifetime gate and
// the fresh current-pointer lease of paired sections through lost, rejected, dropped and late-applied writes, ambiguous
// acquisitions, crashed lease holders and handoff, and audit every catalog process's lease discipline from the fake's
// journal. They are behavior gates written after the implementation, not runtime acceptance.

import (
	"fmt"
	"strings"
	"testing"
	"time"
	"uuid"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	sdk "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

const (
	// rtGate is the lifetime registry, whose lease is the nonrenewed 15 second lifetime gate.
	rtGate = "control/lifetimes.pb"
	// rtPointer is the current pointer, whose fresh 60 second lease pairs a section with the gate.
	rtPointer = "catalog/current.pb"
	// rtLane is the publication lane's lease anchor.
	rtLane = "control/publication"
	// rtTerm is the term of a lane lease, a reservation and a registration.
	rtTerm = time.Minute
)

// rtLeaseTerms is the duration a catalog process must request for each lease it acquires.
var rtLeaseTerms = map[string]time.Duration{rtGate: 15 * time.Second, rtPointer: rtTerm, rtLane: rtTerm}

// rtProcess is one catalog process: a Store over its own fake client.
type rtProcess struct {
	s           *catalog.Store
	client      string
	incarnation string
}

// process opens a catalog process as open does, with at most acquisitions lease IDs and its args changed by mod. Its
// cleanup waits at most fakeGuard for the process's calls, so a test that failed with a call parked in the fake ends.
func (e *rtEnv) process(acquisitions int, mod func(*catalog.NewArgs)) rtProcess {
	e.t.Helper()
	return e.processContext(e.t.Context(), acquisitions, mod)
}

// processContext opens the same process under the supplied constructor context and its telemetry providers.
func (e *rtEnv) processContext(ctx context.Context, acquisitions int, mod func(*catalog.NewArgs)) rtProcess {
	e.t.Helper()
	e.stores++
	args := e.args()
	if mod != nil {
		mod(&args)
	}
	// The shared dispatcher names and builds the client the process attaches; acquisitions and transport shape only
	// this attachment.
	d := e.control
	d.mu.Lock()
	d.policy.Acquisitions, d.policy.Transport, d.policy.Capacity = acquisitions, e.transport, args.RetainedControlBytes
	d.mu.Unlock()
	s, err := catalog.New(ctx, args)
	client := e.lastClient()
	d.mu.Lock()
	d.policy.Acquisitions, d.policy.Transport = 64, nil
	d.mu.Unlock()
	if err != nil {
		e.t.Fatalf("rtEnv.process: catalog.New: %v", err)
	}
	s.SetTestClock(e.fb.clock.Now, func(ctx context.Context, d time.Duration) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		e.fb.clock.Advance(d)
		return nil
	})
	e.t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), fakeGuard)
		defer cancel()
		if err := s.Close(ctx); err != nil {
			e.t.Errorf("rtEnv: closing catalog process %s: %v", client, err)
		}
	})
	return rtProcess{s: s, client: client, incarnation: args.Incarnation}
}

// crash has a process that then crashed acquire rel's lease for d from now; nothing renews or releases it.
func (e *rtEnv) crash(rel string, d time.Duration) {
	e.t.Helper()
	c := e.fb.client("crashed-"+uuid.New().String(), 1)
	args := blob.LeaseArgs{Location: e.fb.location(rel), ID: blob.LeaseID(uuid.New()), Duration: d}
	if _, err := c.AcquireLease(e.t.Context(), args); err != nil {
		e.t.Fatalf("rtEnv.crash(%s): %v", rel, err)
	}
}

// rtPublication is a durably identified DrainMember publication.
type rtPublication struct {
	principal model.Principal
	cmd       model.FrozenCommand
	id        catalog.Identity
}

// publication identifies a fresh DrainMember publication through s, requested nine and admitted five minutes from now.
func (e *rtEnv) publication(s *catalog.Store) rtPublication {
	e.t.Helper()
	p := newTestPrincipal()
	now := e.fb.clock.Now()
	cmd := rtDrain(e.t, p, "rt-"+uuid.New().String(), "node-a", now.Add(9*time.Minute))
	id, err := s.Identify(e.t.Context(), catalog.IdentityArgs{
		Command: cmd, Credential: e.access.credential(p), Deadline: now.Add(5 * time.Minute),
	})
	if err != nil {
		e.t.Fatalf("rtEnv.publication: Identify: %v", err)
	}
	return rtPublication{principal: p, cmd: cmd, id: id}
}

// reserveArgs returns pub's ReserveArgs with a fresh credential and deadline.
func (e *rtEnv) reserveArgs(pub rtPublication, deadline time.Time) catalog.ReserveArgs {
	return catalog.ReserveArgs{Identity: pub.id, Command: pub.cmd, Credential: e.access.credential(pub.principal), Deadline: deadline}
}

func rtTxRel(tx model.TransactionID, name string) string {
	return "transactions/" + string(tx) + "/" + name
}

func rtEarliest(a, b time.Time) time.Time {
	if b.Before(a) {
		return b
	}
	return a
}

// rtLocalSpan is the holder-local time certainly within server span d under rtClock's rate bound: d*(P-p)/P, rounded
// down, for P a million and p the bound in parts per million.
func rtLocalSpan(d time.Duration) time.Duration {
	if d <= 0 {
		return 0
	}
	const scale = 1_000_000
	return d/scale*(scale-time.Duration(rtClock.MaxRateErrorPPM)) + d%scale*(scale-time.Duration(rtClock.MaxRateErrorPPM))/scale
}

// rtSlack is how far past true time a server-time upper bound reaches in these tests: the Date quantum plus drift.
const rtSlack = time.Second + 10*time.Millisecond

// rtExpiry checks a server-time expiry stored by a registry write sent at write, never past deadline, and the holder's
// local stop for it, with the lane lease whose send at laneSent gives its authority. Each process's clock is the true
// manual clock, so: the stored expiry is a term past the write, or the deadline, never short of it and at most rtSlack
// beyond; the stop is never after the stored expiry or the lane's rate-adjusted end, and is short of the earlier of
// them by no more than rtSlack and the rate error over the term.
func rtExpiry(stop, stored, laneSent, write, deadline time.Time) string {
	lo, hi := rtEarliest(write.Add(rtTerm), deadline), rtEarliest(write.Add(rtTerm+rtSlack), deadline)
	if stored.Before(lo) || stored.After(hi) {
		return fmt.Sprintf("got stored expiry %s, want within [%s, %s]: a term of server time past the write, or the deadline", stored, lo, hi)
	}
	lane := laneSent.Add(rtLocalSpan(rtTerm))
	limit := rtEarliest(lane, stored)
	floor := rtEarliest(lane, stored.Add(-rtSlack-rtTerm/100))
	if stop.After(limit) || stop.Before(floor) {
		return fmt.Sprintf("got ticket expiry %s, want within [%s, %s]: the earlier of the stored expiry %s and the lane's %s",
			stop, floor, limit, stored, lane)
	}
	return ""
}

// rtSentBy returns the requests client sent after the first from journal entries.
func rtSentBy(e *rtEnv, client string, from int) []fakeRequest {
	var out []fakeRequest
	for _, ev := range e.fb.events()[from:] {
		if ev.Kind == fakeSent && ev.Request.Client == client {
			out = append(out, ev.Request)
		}
	}
	return out
}

// rtCount counts the op requests of rel in reqs.
func rtCount(e *rtEnv, reqs []fakeRequest, op fakeOp, rel string) int {
	name := e.fb.name(rel)
	n := 0
	for _, r := range reqs {
		if r.Op == op && r.Name == name {
			n++
		}
	}
	return n
}

func rtRegistryOf(e *rtEnv) *storage.LifetimesRecord {
	e.t.Helper()
	o, ok := e.fb.object(rtGate)
	r := &storage.LifetimesRecord{}
	if !ok || proto.Unmarshal(o.Data, r) != nil {
		e.t.Fatalf("rtRegistryOf: no decodable lifetime registry")
	}
	return r
}

func rtStatusOf(e *rtEnv, tx model.TransactionID) *storage.StatusRecord {
	e.t.Helper()
	o, ok := e.fb.object(rtTxRel(tx, "status.pb"))
	st := &storage.StatusRecord{}
	if !ok || proto.Unmarshal(o.Data, st) != nil {
		e.t.Fatalf("rtStatusOf: no decodable status of %s", tx)
	}
	return st
}

func rtAttemptOf(st *storage.StatusRecord, n model.AttemptID) *storage.AttemptStatus {
	for _, a := range st.GetAttempts() {
		if a.GetAttemptId() == uint64(n) {
			return a
		}
	}
	return nil
}

// rtHolder returns the client whose proposed ID holds rel's active server lease and that ID, or "" when rel is not
// leased.
func rtHolder(e *rtEnv, rel string) (client, id string) {
	o, ok := e.fb.object(rel)
	if !ok || !o.Leased {
		return "", ""
	}
	for _, ev := range e.fb.journal(fakeSent, e.fb.on(fakeAcquire, rel)) {
		if ev.Request.Lease == o.Lease {
			return ev.Request.Client, uuid.UUID(o.Lease).String()
		}
	}
	return "an unknown client", uuid.UUID(o.Lease).String()
}

// rtKept reports that client holds rel's active server lease under an ID it never sent a release of. A lease whose
// release was lost stays active on the server, but its holder gave it up.
func rtKept(e *rtEnv, client, rel string) bool {
	holder, id := rtHolder(e, rel)
	if holder != client {
		return false
	}
	for _, ev := range e.fb.journal(fakeSent, e.fb.on(fakeRelease, rel)) {
		if ev.Request.Client == client && uuid.UUID(ev.Request.Lease).String() == id {
			return false
		}
	}
	return true
}

// rtFailed reports how attempt n of tx differs from a terminal admission failure whose reason has kind want.
func rtFailed(e *rtEnv, tx model.TransactionID, n model.AttemptID, want errors.Type) string {
	st := rtStatusOf(e, tx)
	a := rtAttemptOf(st, n)
	switch {
	case a == nil:
		return fmt.Sprintf("transaction has no attempt %d", n)
	case a.GetPhase() != storage.AttemptPhase_ATTEMPT_PHASE_TERMINAL || a.GetOutcome() != storage.AttemptOutcome_ATTEMPT_OUTCOME_ADMISSION_FAILED:
		return fmt.Sprintf("attempt %d is %v/%v, want a terminal admission failure", n, a.GetPhase(), a.GetOutcome())
	case errors.Type(a.GetReason().GetKind()) != want:
		return fmt.Sprintf("attempt %d failed for %v, want %v", n, errors.Type(a.GetReason().GetKind()), want)
	case st.ActiveAttempt != nil && st.GetActiveAttempt() == uint64(n):
		return fmt.Sprintf("failed attempt %d is still active", n)
	}
	return ""
}

// rtReserved checks a ticket p's Reserve of pub just returned against the stored registry and status and the leases
// held: the reservation binds p's last granted lane lease and expires a term after the registry write or at deadline,
// the attempt is admitting and active, and the ticket's local expiry is bounded by both the reservation and the lane.
func rtReserved(e *rtEnv, p rtProcess, pub rtPublication, deadline time.Time, ticket model.PublicationTicket, attempt model.AttemptID) string {
	var lane, write fakeEvent
	var granted, wrote bool
	for _, ev := range e.fb.events() {
		r := ev.Request
		switch {
		case r.Client != p.client:
		case ev.Kind == fakeReturned && r.Op == fakeAcquire && r.Name == e.fb.name(rtLane) && ev.Err == nil:
			lane, granted = ev, true
		case ev.Kind == fakeSent && r.Op == fakePut && r.Name == e.fb.name(rtGate):
			write, wrote = ev, true
		}
	}
	if !granted || !wrote {
		return "got no granted lane lease or no registry write"
	}
	laneID := uuid.UUID(lane.Request.Lease).String()
	res := rtRegistryOf(e).GetReservation()
	id, err := uuid.Parse(ticket.ID)
	switch {
	case err != nil || id == uuid.Nil() || id.String() != ticket.ID:
		return fmt.Sprintf("got ticket ID %q, want a canonical UUID", ticket.ID)
	case ticket.Transaction != pub.id.Transaction || ticket.Attempt != attempt || ticket.Holder != p.incarnation:
		return fmt.Sprintf("got a ticket of %s attempt %d held by %s, want %s attempt %d held by %s",
			ticket.Transaction, ticket.Attempt, ticket.Holder, pub.id.Transaction, attempt, p.incarnation)
	case !ticket.Deadline.Equal(deadline) || ticket.Generation.String() != e.genesis.Gen.Generation:
		return fmt.Sprintf("got ticket deadline %s generation %s, want %s %s", ticket.Deadline, ticket.Generation, deadline, e.genesis.Gen.Generation)
	case ticket.Identity.Location != pub.id.Record.Location || ticket.Identity.Digest != pub.id.Record.Digest:
		return fmt.Sprintf("got ticket identity %s, want the stored identity %s", ticket.Identity.Location, pub.id.Record.Location)
	case res == nil:
		return "got no reservation in the registry"
	case res.GetTicketId() != ticket.ID || res.GetHolderIncarnation() != p.incarnation || res.GetLaneLeaseId() != laneID:
		return fmt.Sprintf("got reservation %s of %s under lane lease %s, want %s of %s under %s",
			res.GetTicketId(), res.GetHolderIncarnation(), res.GetLaneLeaseId(), ticket.ID, p.incarnation, laneID)
	case res.GetTransactionId() != string(pub.id.Transaction) || res.GetAttemptId() != uint64(attempt):
		return fmt.Sprintf("got a reservation of %s attempt %d, want %s attempt %d", res.GetTransactionId(), res.GetAttemptId(), pub.id.Transaction, attempt)
	case !res.GetHardDeadline().AsTime().Equal(deadline):
		return fmt.Sprintf("got reservation deadline %s, want %s", res.GetHardDeadline().AsTime(), deadline)
	}
	if msg := rtExpiry(ticket.ExpiresAt, res.GetExpiresAt().AsTime(), lane.Timing.Sent, write.At, deadline); msg != "" {
		return msg
	}
	st := rtStatusOf(e, pub.id.Transaction)
	a := rtAttemptOf(st, attempt)
	switch {
	case a == nil || a.GetPhase() != storage.AttemptPhase_ATTEMPT_PHASE_ADMITTING || a.GetOutcome() != storage.AttemptOutcome_ATTEMPT_OUTCOME_PENDING:
		return fmt.Sprintf("got attempt %d %v, want it admitting and pending", attempt, a)
	case st.ActiveAttempt == nil || st.GetActiveAttempt() != uint64(attempt) || st.GetAttempts()[len(st.GetAttempts())-1] != a:
		return fmt.Sprintf("got active attempt %v of %d attempts, want the last attempt %d", st.ActiveAttempt, len(st.GetAttempts()), attempt)
	case a.GetUpdatedAt().AsTime().Before(write.At) || a.GetUpdatedAt().AsTime().After(write.At.Add(rtSlack)):
		return fmt.Sprintf("got attempt %d updated at %s, want the server time's upper bound at the reservation's %s", attempt, a.GetUpdatedAt().AsTime(), write.At)
	}
	if client, held := rtHolder(e, rtLane); client != p.client || held != laneID {
		return fmt.Sprintf("got the lane held by %s under %s, want %s under %s", client, held, p.client, laneID)
	}
	for _, rel := range []string{rtGate, rtPointer} {
		if rtKept(e, p.client, rel) {
			return fmt.Sprintf("the reserving process still holds %s", rel)
		}
	}
	return ""
}

// rtAudit returns each violation of the lease discipline in the journal: no client proposes a lease ID twice; a catalog
// process acquires the gate for 15 seconds and the pointer and lane for 60, never renews the gate or the pointer,
// acquires the pointer only within a gate lease it holds, sends a leased write only within that lease of that blob,
// conditions every registry write on an ETag and its gate lease, and replaces a status record only within a gate lease;
// and every body a catalog process read without a body error was read to its verified end and closed. A lease is held
// from its granted acquisition until the conservative expiry of its last confirmed acquisition or renewal, or until its
// holder sends its release.
func rtAudit(e *rtEnv) []string {
	type grant struct {
		client, name string
		term         time.Duration
		until        time.Time
	}
	var out []string
	gate, pointer := e.fb.name(rtGate), e.fb.name(rtPointer)
	terms := map[string]time.Duration{}
	for rel, d := range rtLeaseTerms {
		terms[e.fb.name(rel)] = d
	}
	proposed := map[blob.LeaseID]bool{}
	grants := map[blob.LeaseID]grant{}
	holdsGate := func(client string, at time.Time) bool {
		for _, g := range grants {
			if g.client == client && g.name == gate && at.Before(g.until) {
				return true
			}
		}
		return false
	}
	for _, ev := range e.fb.events() {
		r := ev.Request
		mine := strings.HasPrefix(r.Client, "catalog-")
		switch {
		case ev.Kind == fakeSent && r.Op == fakeAcquire:
			if proposed[r.Lease] {
				out = append(out, fmt.Sprintf("%s proposed lease ID %s again: %s", r.Client, uuid.UUID(r.Lease), ev))
			}
			proposed[r.Lease] = true
			switch {
			case !mine:
			case r.Duration != terms[r.Name]:
				out = append(out, fmt.Sprintf("%s acquired %s for %s, want %s", r.Client, r.Name, r.Duration, terms[r.Name]))
			case r.Name == pointer && !holdsGate(r.Client, ev.At):
				out = append(out, fmt.Sprintf("%s acquired the pointer outside a gate lease: %s", r.Client, ev))
			}
		case ev.Kind == fakeReturned && r.Op == fakeAcquire && ev.Err == nil:
			grants[r.Lease] = grant{client: r.Client, name: r.Name, term: r.Duration, until: ev.Timing.Sent.Add(r.Duration)}
		case ev.Kind == fakeReturned && r.Op == fakeRenew && ev.Err == nil:
			if g, ok := grants[r.Lease]; ok {
				g.until = ev.Timing.Sent.Add(g.term)
				grants[r.Lease] = g
			}
		case ev.Kind == fakeSent && r.Op == fakeRenew && mine && (r.Name == gate || r.Name == pointer):
			out = append(out, fmt.Sprintf("%s renewed a nonrenewed lease: %s", r.Client, ev))
		case ev.Kind == fakeSent && r.Op == fakeRelease:
			delete(grants, r.Lease)
		case ev.Kind == fakeSent && r.Op == fakePut && mine:
			if r.Lease != blob.LeaseID(uuid.Nil()) {
				if g, ok := grants[r.Lease]; !ok || g.client != r.Client || g.name != r.Name || !ev.At.Before(g.until) {
					out = append(out, fmt.Sprintf("%s wrote outside its lease: %s", r.Client, ev))
				}
			}
			switch {
			case r.Name == gate && (r.IfMatch == "" || r.Lease == blob.LeaseID(uuid.Nil())):
				out = append(out, fmt.Sprintf("%s wrote the registry without its ETag and gate lease: %s", r.Client, ev))
			case strings.HasSuffix(r.Name, "/status.pb") && r.IfMatch != "" && !holdsGate(r.Client, ev.At):
				out = append(out, fmt.Sprintf("%s replaced a status outside a gate lease: %s", r.Client, ev))
			}
		}
	}
	for _, b := range e.fb.bodyStates() {
		if strings.HasPrefix(b.Client, "catalog-") && b.Err == nil && (!b.EOF || !b.Verified || !b.Closed) {
			out = append(out, fmt.Sprintf("%s read %d of %d bytes of %s without verifying its end and closing it", b.Client, b.Read, b.Size, b.Name))
		}
	}
	return out
}

// TestRuntimeReserve checks lane and paired-section acquisition, status and registry writes, their recovery and
// the refusal of an unusable successor deadline before resolving an admitting attempt with no installed ticket.
func TestRuntimeReserve(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// acquisitions bounds the reserving process's lease IDs; zero is 64.
		acquisitions int
		mod          func(*catalog.NewArgs)
		oversleep    time.Duration
		// setup changes the catalog, arms faults or changes the args before Reserve.
		setup func(e *rtEnv, pub rtPublication, args *catalog.ReserveArgs)
		// lanes, gates and pointers count the reserving process's acquisitions of each lease; puts counts its writes.
		lanes, gates, pointers, puts int
		wantErr                      bool
		wantType                     errors.Type
		perm                         rtPermanence
		// outstanding is set when the failed call left a write that may still apply: it keeps its gate and pointer.
		outstanding bool
		// left is the last attempt the failed call left, with its outcome; zero leaves no attempt.
		left        model.AttemptID
		leftOutcome storage.AttemptOutcome
		// retry, when set, is when from the start a retry of the call must reserve retryAttempt; a left attempt then has
		// failed admission for a reason of kind leftReason.
		retry        time.Duration
		retryAttempt model.AttemptID
		leftReason   errors.Type
	}{
		{name: "Success: reserves a first attempt", lanes: 1, gates: 1, pointers: 1, puts: 2},
		{
			name: "Success: a registry write applied with its answer lost is read back",
			setup: func(e *rtEnv, _ rtPublication, _ *catalog.ReserveArgs) {
				e.fb.arm(fakeFault{Match: e.fb.on(fakePut, rtGate), Reply: fakeLost})
			},
			lanes: 1, gates: 1, pointers: 1, puts: 2,
		},
		{
			name: "Success: a status write applied with its answer lost is read back",
			setup: func(e *rtEnv, pub rtPublication, _ *catalog.ReserveArgs) {
				e.fb.arm(fakeFault{Match: e.fb.on(fakePut, rtTxRel(pub.id.Transaction, "status.pb")), Reply: fakeLost})
			},
			lanes: 1, gates: 1, pointers: 1, puts: 2,
		},
		{
			name: "Success: an ambiguous lane acquisition is released and a fresh ID proposed",
			setup: func(e *rtEnv, _ rtPublication, _ *catalog.ReserveArgs) {
				e.fb.arm(fakeFault{Match: e.fb.on(fakeAcquire, rtLane), Reply: fakeLost})
			},
			lanes: 2, gates: 1, pointers: 1, puts: 2,
		},
		{
			name: "Success: an ambiguous gate acquisition is released and a fresh ID proposed",
			setup: func(e *rtEnv, _ rtPublication, _ *catalog.ReserveArgs) {
				e.fb.arm(fakeFault{Match: e.fb.on(fakeAcquire, rtGate), Reply: fakeLost})
			},
			lanes: 1, gates: 2, pointers: 1, puts: 2,
		},
		{
			name:         "Success: waits out a crashed process's gate lease",
			acquisitions: 128,
			setup: func(e *rtEnv, _ rtPublication, _ *catalog.ReserveArgs) {
				e.crash(rtGate, 15*time.Second)
			},
			lanes: 1, gates: 61, pointers: 1, puts: 2,
		},
		{
			name: "Error: a lane held by a crashed process stays busy for PublicationWait",
			setup: func(e *rtEnv, _ rtPublication, _ *catalog.ReserveArgs) {
				e.crash(rtLane, rtTerm)
			},
			lanes: 20, wantErr: true, wantType: errors.TypeTemporaryUnavailable, perm: rtRetryable,
			retry: rtTerm, retryAttempt: 1,
		},
		{
			name: "Error: a lane retry waking at the wait deadline sends no acquisition",
			setup: func(e *rtEnv, _ rtPublication, _ *catalog.ReserveArgs) {
				e.crash(rtLane, rtTerm)
			},
			oversleep: 5 * time.Second, lanes: 1, wantErr: true, wantType: errors.TypeTemporaryUnavailable, perm: rtRetryable,
		},
		{
			name: "Error: a gate retry waking after the wait deadline does not acquire the now-free gate",
			setup: func(e *rtEnv, _ rtPublication, _ *catalog.ReserveArgs) {
				e.crash(rtGate, 15*time.Second)
			},
			oversleep: 20 * time.Second, lanes: 1, gates: 1, wantErr: true, wantType: errors.TypeTemporaryUnavailable, perm: rtRetryable,
		},
		{
			name: "Error: an ambiguous lane acquisition whose release is lost keeps the lane busy without reusing its ID",
			setup: func(e *rtEnv, _ rtPublication, _ *catalog.ReserveArgs) {
				e.fb.arm(fakeFault{Match: e.fb.on(fakeAcquire, rtLane), Reply: fakeLost})
				e.fb.arm(fakeFault{Match: e.fb.on(fakeRelease, rtLane), Reply: fakeDropped})
			},
			lanes: 20, wantErr: true, wantType: errors.TypeTemporaryUnavailable, perm: rtRetryable,
			retry: rtTerm, retryAttempt: 1,
		},
		{
			name: "Error: a lane whose last acquisition within PublicationWait is ambiguous is only busy",
			setup: func(e *rtEnv, _ rtPublication, _ *catalog.ReserveArgs) {
				e.crash(rtLane, rtTerm)
				lanes, lane := 0, e.fb.on(fakeAcquire, rtLane)
				e.fb.arm(fakeFault{Match: func(r fakeRequest) bool {
					if !lane(r) {
						return false
					}
					lanes++
					return lanes == 20
				}, Reply: fakeLost})
			},
			lanes: 20, wantErr: true, wantType: errors.TypeTemporaryUnavailable, perm: rtRetryable,
			retry: rtTerm, retryAttempt: 1,
		},
		{
			name: "Error: a current pointer held by a crashed process fails at once",
			setup: func(e *rtEnv, _ rtPublication, _ *catalog.ReserveArgs) {
				e.crash(rtPointer, rtTerm)
			},
			lanes: 1, gates: 1, pointers: 1, wantErr: true, wantType: errors.TypeTemporaryUnavailable, perm: rtRetryable,
			retry: rtTerm, retryAttempt: 1,
		},
		{
			name: "Error: an ambiguous pointer acquisition is released and fails at once",
			setup: func(e *rtEnv, _ rtPublication, _ *catalog.ReserveArgs) {
				e.fb.arm(fakeFault{Match: e.fb.on(fakeAcquire, rtPointer), Reply: fakeLost})
			},
			lanes: 1, gates: 1, pointers: 1, wantErr: true, wantType: errors.TypeTemporaryUnavailable, perm: rtRetryable,
			retry: time.Second, retryAttempt: 1,
		},
		{
			name: "Error: a registry write lost before it applied leaves the attempt admitting and both section leases held",
			setup: func(e *rtEnv, _ rtPublication, _ *catalog.ReserveArgs) {
				e.fb.arm(fakeFault{Match: e.fb.on(fakePut, rtGate), Reply: fakeDropped})
			},
			lanes: 1, gates: 1, pointers: 1, puts: 2, wantErr: true, wantType: errors.TypeIndeterminateCommit, perm: rtRetryable,
			outstanding: true, left: 1, leftOutcome: storage.AttemptOutcome_ATTEMPT_OUTCOME_PENDING,
			retry: rtTerm + time.Second, retryAttempt: 2, leftReason: errors.TypeTemporaryUnavailable,
		},
		{
			name: "Error: a registry write applied but answered 412 fails the attempt's admission",
			setup: func(e *rtEnv, _ rtPublication, _ *catalog.ReserveArgs) {
				e.fb.arm(fakeFault{Match: e.fb.on(fakePut, rtGate), Reply: fakeRejected})
			},
			lanes: 1, gates: 1, pointers: 1, puts: 3, wantErr: true, wantType: errors.TypePreconditionFailed, perm: rtRetryable,
			left: 1, leftOutcome: storage.AttemptOutcome_ATTEMPT_OUTCOME_ADMISSION_FAILED,
			retry: time.Second, retryAttempt: 2, leftReason: errors.TypePreconditionFailed,
		},
		{
			name: "Error: a status write lost before it applied leaves no attempt and both section leases held",
			setup: func(e *rtEnv, pub rtPublication, _ *catalog.ReserveArgs) {
				e.fb.arm(fakeFault{Match: e.fb.on(fakePut, rtTxRel(pub.id.Transaction, "status.pb")), Reply: fakeDropped})
			},
			lanes: 1, gates: 1, pointers: 1, puts: 1, wantErr: true, wantType: errors.TypeIndeterminateCommit, perm: rtRetryable,
			outstanding: true, retry: rtTerm + time.Second, retryAttempt: 1,
		},
		{
			name: "Error: a status write applied but answered 412 leaves an admitting attempt the retry fails",
			setup: func(e *rtEnv, pub rtPublication, _ *catalog.ReserveArgs) {
				e.fb.arm(fakeFault{Match: e.fb.on(fakePut, rtTxRel(pub.id.Transaction, "status.pb")), Reply: fakeRejected})
			},
			lanes: 1, gates: 1, pointers: 1, puts: 1, wantErr: true, wantType: errors.TypePreconditionFailed, perm: rtRetryable,
			left: 1, leftOutcome: storage.AttemptOutcome_ATTEMPT_OUTCOME_PENDING,
			retry: time.Second, retryAttempt: 2, leftReason: errors.TypeTemporaryUnavailable,
		},
		{
			name:         "Error: a deadline that passes while waiting out a crashed gate holder",
			acquisitions: 128,
			setup: func(e *rtEnv, _ rtPublication, args *catalog.ReserveArgs) {
				e.crash(rtGate, 15*time.Second)
				args.Deadline = e.fb.clock.Now().Add(10 * time.Second)
			},
			lanes: 1, gates: 61, pointers: 1, wantErr: true, wantType: errors.TypeDeadlineExceeded, perm: rtPermanent,
		},
		{
			name:         "Error: deadline lapses before resolving an admitting attempt without a reservation",
			acquisitions: 128,
			setup: func(e *rtEnv, pub rtPublication, args *catalog.ReserveArgs) {
				q := e.process(64, nil)
				e.fb.arm(fakeFault{Match: e.fb.on(fakePut, rtGate), Reply: fakeDropped})
				_, err := q.s.Reserve(e.t.Context(), e.reserveArgs(pub, e.fb.clock.Now().Add(4*time.Minute)))
				if msg := rtCheckErr(err, true, errors.TypeIndeterminateCommit, rtRetryable); msg != "" {
					e.t.Fatalf("TestRuntimeReserve: creating an orphan admitting attempt: %s", msg)
				}
				e.fb.clock.Advance(rtTerm + time.Second)
				e.crash(rtGate, 15*time.Second)
				args.Deadline = e.fb.clock.Now().Add(10 * time.Second)
			},
			lanes: 1, gates: 61, pointers: 1, wantErr: true, wantType: errors.TypeDeadlineExceeded, perm: rtPermanent,
			left: 1, leftOutcome: storage.AttemptOutcome_ATTEMPT_OUTCOME_PENDING,
		},
		{
			name: "Error: an undecodable registry",
			setup: func(e *rtEnv, _ rtPublication, _ *catalog.ReserveArgs) {
				e.fb.seed(rtGate, []byte("not a lifetime registry"))
			},
			lanes: 1, gates: 1, pointers: 1, wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rtPermanent,
		},
		{
			name: "Error: retained control capacity is exhausted",
			// The dispatcher refuses the attempt's allocation, the first write that grows the scope, before sending it.
			mod:   func(args *catalog.NewArgs) { args.RetainedControlBytes = rcEnvelope },
			lanes: 1, gates: 1, pointers: 1, wantErr: true, wantType: errors.TypeResourceExhausted,
		},
		{
			name: "Error: an identity handle in read-only mode",
			setup: func(_ *rtEnv, _ rtPublication, args *catalog.ReserveArgs) {
				args.Identity.Mode = model.ModeReadOnly
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rtPermanent,
		},
		{
			name: "Error: another command under the identity's key",
			setup: func(e *rtEnv, pub rtPublication, args *catalog.ReserveArgs) {
				args.Command = rtDrain(e.t, pub.principal, pub.cmd.Key(), "node-b", pub.cmd.Deadline())
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rtPermanent,
		},
		{
			name: "Error: an identity handle of another transaction",
			setup: func(_ *rtEnv, _ rtPublication, args *catalog.ReserveArgs) {
				args.Identity.Transaction = model.TransactionID(strings.Repeat("0", 64))
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rtPermanent,
		},
		{
			name: "Error: an identity whose record was removed",
			setup: func(e *rtEnv, pub rtPublication, _ *catalog.ReserveArgs) {
				e.fb.remove(rtTxRel(pub.id.Transaction, "identity.pb"))
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rtPermanent,
		},
		{
			name: "Error: an identity handle that references other bytes",
			setup: func(_ *rtEnv, _ rtPublication, args *catalog.ReserveArgs) {
				args.Identity.Record.Digest[0] ^= 0xff
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rtPermanent,
		},
		{
			name: "Error: a credential of another principal",
			setup: func(e *rtEnv, _ rtPublication, args *catalog.ReserveArgs) {
				args.Credential = e.access.credential(newTestPrincipal())
			},
			wantErr: true, wantType: errors.TypeUnauthorized, perm: rtPermanent,
		},
		{
			name: "Error: a forgotten credential",
			setup: func(e *rtEnv, _ rtPublication, args *catalog.ReserveArgs) {
				e.access.forget(args.Credential)
			},
			wantErr: true, wantType: errors.TypeUnauthenticated, perm: rtPermanent,
		},
		{
			name: "Error: a deadline after the admitted deadline",
			setup: func(_ *rtEnv, pub rtPublication, args *catalog.ReserveArgs) {
				args.Deadline = pub.id.Deadline.Add(time.Second)
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rtPermanent,
		},
		{
			name: "Error: a deadline within the expiry uncertainty",
			setup: func(e *rtEnv, _ rtPublication, args *catalog.ReserveArgs) {
				args.Deadline = e.fb.clock.Now().Add(500 * time.Millisecond)
			},
			wantErr: true, wantType: errors.TypeDeadlineExceeded, perm: rtPermanent,
		},
		{
			name:    "Error: a deadline beyond the maximum lifetime",
			mod:     func(args *catalog.NewArgs) { args.MaximumLifetime = time.Minute },
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rtPermanent,
		},
		{
			name:    "Error: no deadline",
			setup:   func(_ *rtEnv, _ rtPublication, args *catalog.ReserveArgs) { args.Deadline = time.Time{} },
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rtPermanent,
		},
	}

	for _, test := range tests {
		e := newRTEnv(t, rtOptions{})
		e.seed(e.graph().Objects)
		pub := e.publication(e.process(64, nil).s)
		acquisitions := test.acquisitions
		if acquisitions == 0 {
			acquisitions = 64
		}
		p := e.process(acquisitions, test.mod)
		if test.oversleep != 0 {
			p.s.SetTestClock(e.fb.clock.Now, func(ctx context.Context, _ time.Duration) error {
				e.fb.clock.Advance(test.oversleep)
				return ctx.Err()
			})
		}
		start := e.fb.clock.Now()
		args := e.reserveArgs(pub, start.Add(4*time.Minute))
		if test.setup != nil {
			test.setup(e, pub, &args)
		}
		before := len(e.fb.events())

		ticket, err := p.s.Reserve(t.Context(), args)
		if msg := rtCheckErr(err, test.wantErr, test.wantType, test.perm); msg != "" {
			t.Errorf("TestRuntimeReserve(%s): %s", test.name, msg)
			continue
		}
		sent := rtSentBy(e, p.client, before)
		lanes, gates, pointers := rtCount(e, sent, fakeAcquire, rtLane), rtCount(e, sent, fakeAcquire, rtGate), rtCount(e, sent, fakeAcquire, rtPointer)
		if lanes != test.lanes || gates != test.gates || pointers != test.pointers || rtOps(sent)[fakePut] != test.puts {
			t.Errorf("TestRuntimeReserve(%s): got %d lane, %d gate and %d pointer acquisitions and %d writes, want %d, %d, %d and %d",
				test.name, lanes, gates, pointers, rtOps(sent)[fakePut], test.lanes, test.gates, test.pointers, test.puts)
		}

		if !test.wantErr {
			if msg := rtReserved(e, p, pub, args.Deadline, ticket, 1); msg != "" {
				t.Errorf("TestRuntimeReserve(%s): %s", test.name, msg)
			}
		} else {
			gate, pointer := rtKept(e, p.client, rtGate), rtKept(e, p.client, rtPointer)
			if rtKept(e, p.client, rtLane) {
				t.Errorf("TestRuntimeReserve(%s): a failed Reserve kept the lane", test.name)
			}
			if gate != test.outstanding || pointer != test.outstanding {
				t.Errorf("TestRuntimeReserve(%s): got gate kept %t and pointer kept %t after the failure, want both %t",
					test.name, gate, pointer, test.outstanding)
			}
			if test.wantType != errors.TypeCorruptMetadata {
				if res := rtRegistryOf(e).GetReservation(); res != nil && test.leftOutcome != storage.AttemptOutcome_ATTEMPT_OUTCOME_ADMISSION_FAILED {
					t.Errorf("TestRuntimeReserve(%s): a failed Reserve installed reservation %s", test.name, res.GetTicketId())
				}
			}
			st := rtStatusOf(e, pub.id.Transaction)
			switch a := rtAttemptOf(st, test.left); {
			case test.left == 0 && len(st.GetAttempts()) != 0:
				t.Errorf("TestRuntimeReserve(%s): a failed Reserve left attempts %v, want none", test.name, st.GetAttempts())
			case test.left != 0 && (a == nil || a.GetOutcome() != test.leftOutcome || len(st.GetAttempts()) != int(test.left)):
				t.Errorf("TestRuntimeReserve(%s): a failed Reserve left attempts %v, want attempt %d last and %v", test.name, st.GetAttempts(), test.left, test.leftOutcome)
			}

			if test.retry != 0 {
				e.fb.clock.Advance(start.Add(test.retry).Sub(e.fb.clock.Now()))
				args.Credential = e.access.credential(pub.principal)
				ticket, err := p.s.Reserve(t.Context(), args)
				switch {
				case err != nil:
					t.Errorf("TestRuntimeReserve(%s): retry: got err == %v, want err == nil", test.name, err)
				default:
					if msg := rtReserved(e, p, pub, args.Deadline, ticket, test.retryAttempt); msg != "" {
						t.Errorf("TestRuntimeReserve(%s): retry: %s", test.name, msg)
					}
					if test.left != 0 {
						if msg := rtFailed(e, pub.id.Transaction, test.left, test.leftReason); msg != "" {
							t.Errorf("TestRuntimeReserve(%s): retry: %s", test.name, msg)
						}
					}
				}
			}
		}
		for _, v := range rtAudit(e) {
			t.Errorf("TestRuntimeReserve(%s): %s", test.name, v)
		}
	}
}

// TestRuntimeReserveQueue checks that a process's publication queue bounds the Reserve calls waiting for or holding the
// lane, refusing one more before any acquisition, and that the slot frees once the lane is acquired.
func TestRuntimeReserveQueue(t *testing.T) {
	t.Parallel()

	e := newRTEnv(t, rtOptions{})
	e.seed(e.graph().Objects)
	idp := e.process(64, nil)
	first, second := e.publication(idp.s), e.publication(idp.s)
	reader := sdk.NewManualReader()
	provider := sdk.NewMeterProvider(sdk.WithReader(reader))
	ctx := context.SetMeterProvider(t.Context(), provider)
	t.Cleanup(func() {
		if err := provider.Shutdown(context.WithoutCancel(ctx)); err != nil {
			t.Error(err)
		}
	})
	p := e.processContext(ctx, 64, func(args *catalog.NewArgs) { args.PublicationQueue = 1 })
	deadline := e.fb.clock.Now().Add(4 * time.Minute)
	firstArgs := e.reserveArgs(first, deadline)

	h := e.fb.arm(fakeFault{Match: e.fb.on(fakeAcquire, rtLane), Hold: true})
	var ticket model.PublicationTicket
	var err error
	g := context.Pool(ctx).Group()
	g.Go(ctx, func(ctx context.Context) error {
		ticket, err = p.s.Reserve(ctx, firstArgs)
		return nil
	})
	h.InFlight()
	before := len(e.fb.events())
	_, qerr := p.s.Reserve(ctx, e.reserveArgs(second, deadline))
	if msg := rtCheckErr(qerr, true, errors.TypeResourceExhausted, rtRetryable); msg != "" {
		t.Errorf("TestRuntimeReserveQueue: Reserve beyond the queue: %s", msg)
	}
	if n := rtOps(rtSentBy(e, p.client, before))[fakeAcquire]; n != 0 {
		t.Errorf("TestRuntimeReserveQueue: Reserve beyond the queue sent %d acquisitions, want none", n)
	}
	h.Apply()
	h.Respond(fakeAnswered)
	if werr := g.Wait(ctx); werr != nil {
		t.Fatalf("TestRuntimeReserveQueue: %v", werr)
	}
	if err != nil {
		t.Fatalf("TestRuntimeReserveQueue: queued Reserve: got err == %v, want err == nil", err)
	}
	if msg := rtReserved(e, p, first, deadline, ticket, 1); msg != "" {
		t.Errorf("TestRuntimeReserveQueue: queued Reserve: %s", msg)
	}
	// The waiter slot is free again, but the first ticket still holds the lane.
	_, busy := p.s.Reserve(ctx, e.reserveArgs(second, deadline))
	if msg := rtCheckErr(busy, true, errors.TypeTemporaryUnavailable, rtRetryable); msg != "" {
		t.Fatal("expected a failed lane wait rather than queue exhaustion:", msg)
	}
	if err := p.s.ReleaseReservation(ctx, ticket); err != nil {
		t.Fatalf("TestRuntimeReserveQueue: ReleaseReservation: %v", err)
	}
	e.fb.arm(fakeFault{Match: e.fb.on(fakeAcquire, rtGate), Reply: fakeLost})
	before = len(e.fb.events())
	next, err := p.s.Reserve(ctx, e.reserveArgs(second, deadline))
	if err != nil {
		t.Fatalf("TestRuntimeReserveQueue: Reserve after the release: got err == %v, want err == nil", err)
	}
	if msg := rtReserved(e, p, second, deadline, next, 1); msg != "" {
		t.Errorf("TestRuntimeReserveQueue: Reserve after the release: %s", msg)
	}
	if got := rtCount(e, rtSentBy(e, p.client, before), fakeAcquire, rtGate); got != 2 {
		t.Errorf("lost gate acquisition reply: got %d probes, want 2 in one wait", got)
	}
	var data metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &data); err != nil {
		t.Fatal(err)
	}
	var refusals int64
	var waits, gates uint64
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			switch m.Name {
			case "iceflow.catalog.publication.queue_refusals":
				for _, pt := range m.Data.(metricdata.Sum[int64]).DataPoints {
					if pt.Attributes.Len() != 0 || m.Unit != "{request}" {
						t.Fatal("unexpected refusal metric", m)
					}
					refusals += pt.Value
				}
			case "iceflow.catalog.publication.lane_wait", "iceflow.catalog.lifetime.gate_wait":
				for _, pt := range m.Data.(metricdata.Histogram[float64]).DataPoints {
					if pt.Attributes.Len() != 0 || m.Unit != "s" {
						t.Fatal("unexpected lease wait metric", m)
					}
					if m.Name == "iceflow.catalog.publication.lane_wait" {
						waits += pt.Count
					} else {
						gates += pt.Count
					}
				}
			}
		}
	}
	if refusals != 1 || waits != 3 {
		t.Errorf("got %d full-queue refusals and %d observed waits, want 1 and 3", refusals, waits)
	}
	if gates != 3 {
		t.Errorf("got %d lifetime gate waits, want two reservation sections and one release", gates)
	}
	if msg := rtFailed(e, first.id.Transaction, 1, errors.TypeCanceled); msg != "" {
		t.Errorf("TestRuntimeReserveQueue: released attempt: %s", msg)
	}
	for _, v := range rtAudit(e) {
		t.Errorf("TestRuntimeReserveQueue: %s", v)
	}
}

// TestRuntimeReserveLateWrite holds one of Reserve's section writes in flight, loses its answer and has the backend
// apply it later: before or after its gate lease expired, and before or after a retry. A late registry write must be
// fenced by its gate lease or ETag, a late status write by its ETag, and the retry must resolve whatever applied.
func TestRuntimeReserveLateWrite(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// registry holds the registry write; otherwise the status write.
		registry bool
		// apply is when from the start the backend applies the held write; afterRetry applies it after the retry instead.
		apply      time.Duration
		afterRetry bool
		wantStatus int
		// wantAttempt is the retry's attempt; a first attempt then failed admission for a reason of kind failed.
		wantAttempt model.AttemptID
		failed      errors.Type
	}{
		{
			name:     "a registry write applied after its gate lease expired is fenced",
			registry: true, apply: 20 * time.Second, wantStatus: 412, wantAttempt: 2, failed: errors.TypeTemporaryUnavailable,
		},
		{
			name:     "a registry write applied within its gate lease installs a reservation the retry hands off",
			registry: true, apply: 14 * time.Second, wantStatus: 201, wantAttempt: 2, failed: errors.TypeTemporaryUnavailable,
		},
		{
			name:  "a status write applied late allocates an attempt the retry fails",
			apply: 20 * time.Second, wantStatus: 201, wantAttempt: 2, failed: errors.TypeTemporaryUnavailable,
		},
		{
			name:       "a status write applied after the retry is refused by its ETag",
			afterRetry: true, wantStatus: 412, wantAttempt: 1,
		},
		{
			name:     "a registry write applied after the retry is refused",
			registry: true, afterRetry: true, wantStatus: 412, wantAttempt: 2, failed: errors.TypeTemporaryUnavailable,
		},
	}

	for _, test := range tests {
		e := newRTEnv(t, rtOptions{})
		e.seed(e.graph().Objects)
		pub := e.publication(e.process(64, nil).s)
		p := e.process(64, nil)
		ctx := t.Context()
		start := e.fb.clock.Now()
		deadline := start.Add(4 * time.Minute)
		args := e.reserveArgs(pub, deadline)
		rel := rtTxRel(pub.id.Transaction, "status.pb")
		if test.registry {
			rel = rtGate
		}

		h := e.fb.arm(fakeFault{Match: e.fb.on(fakePut, rel), Hold: true})
		var err error
		g := context.Pool(ctx).Group()
		g.Go(ctx, func(ctx context.Context) error {
			_, err = p.s.Reserve(ctx, args)
			return nil
		})
		h.InFlight()
		h.Respond(fakeLost)
		if werr := g.Wait(ctx); werr != nil {
			t.Fatalf("TestRuntimeReserveLateWrite(%s): %v", test.name, werr)
		}
		if msg := rtCheckErr(err, true, errors.TypeIndeterminateCommit, rtRetryable); msg != "" {
			t.Errorf("TestRuntimeReserveLateWrite(%s): %s", test.name, msg)
			continue
		}
		late := func() {
			if ev := h.Apply(); ev.Status != test.wantStatus {
				t.Errorf("TestRuntimeReserveLateWrite(%s): the late write got status %d, want %d", test.name, ev.Status, test.wantStatus)
			}
		}
		if !test.afterRetry {
			e.fb.clock.Advance(test.apply)
			late()
		}

		e.fb.clock.Advance(start.Add(rtTerm + time.Second).Sub(e.fb.clock.Now()))
		args.Credential = e.access.credential(pub.principal)
		ticket, err := p.s.Reserve(ctx, args)
		if err != nil {
			t.Errorf("TestRuntimeReserveLateWrite(%s): retry: got err == %v, want err == nil", test.name, err)
			continue
		}
		if test.afterRetry {
			late()
		}
		if msg := rtReserved(e, p, pub, deadline, ticket, test.wantAttempt); msg != "" {
			t.Errorf("TestRuntimeReserveLateWrite(%s): %s", test.name, msg)
		}
		if test.failed != errors.TypeUnknown {
			if msg := rtFailed(e, pub.id.Transaction, 1, test.failed); msg != "" {
				t.Errorf("TestRuntimeReserveLateWrite(%s): %s", test.name, msg)
			}
		}
		for _, v := range rtAudit(e) {
			t.Errorf("TestRuntimeReserveLateWrite(%s): %s", test.name, v)
		}
	}
}

// rtClosing matches client's first gate release sent after one of its registry writes: the release with which the
// section that wrote the registry closes. It runs under the fake's lock, so the blob name is resolved beforehand.
func rtClosing(e *rtEnv, client string) func(fakeRequest) bool {
	gate, wrote := e.fb.name(rtGate), false
	return func(r fakeRequest) bool {
		switch {
		case r.Client != client || r.Name != gate:
			return false
		case r.Op == fakePut:
			wrote = true
			return false
		}
		return wrote && r.Op == fakeRelease
	}
}

// TestRuntimeReserveClosingExpiry holds the gate release with which Reserve's section closes once it applied the
// registry write that installs the reservation, and answers the applied release after the fixture clock advanced. A
// ticket whose local expiry passed before Reserve could return it is refused as retryable: the process forgets it
// and gives up its lane lease, and the next Reserve hands its reservation off and fails its admitting attempt.
func TestRuntimeReserveClosingExpiry(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// delay is how far the fixture clock advances while the applied gate release's answer is held.
		delay    time.Duration
		wantErr  bool
		wantType errors.Type
		perm     rtPermanence
	}{
		{name: "Success: a closing gate release answered before the ticket's expiry", delay: time.Second},
		{
			// The lane lease is granted at the start, so the ticket expires by its 59.94 second local span.
			name: "Error: a closing gate release answered after the ticket's expiry", delay: 61 * time.Second,
			wantErr: true, wantType: errors.TypeTemporaryUnavailable, perm: rtRetryable,
		},
	}

	for _, test := range tests {
		e := newRTEnv(t, rtOptions{})
		e.seed(e.graph().Objects)
		pub := e.publication(e.process(64, nil).s)
		p := e.process(64, nil)
		ctx := t.Context()
		deadline := e.fb.clock.Now().Add(4 * time.Minute)
		args := e.reserveArgs(pub, deadline)

		h := e.fb.arm(fakeFault{Match: rtClosing(e, p.client), Hold: true})
		var ticket model.PublicationTicket
		var err error
		g := context.Pool(ctx).Group()
		g.Go(ctx, func(ctx context.Context) error {
			ticket, err = p.s.Reserve(ctx, args)
			return nil
		})
		h.InFlight()
		h.Apply()
		e.fb.clock.Advance(test.delay)
		h.Respond(fakeAnswered)
		if werr := g.Wait(ctx); werr != nil {
			t.Fatalf("TestRuntimeReserveClosingExpiry(%s): %v", test.name, werr)
		}
		if msg := rtCheckErr(err, test.wantErr, test.wantType, test.perm); msg != "" {
			t.Errorf("TestRuntimeReserveClosingExpiry(%s): %s", test.name, msg)
			continue
		}
		if !test.wantErr {
			if msg := rtReserved(e, p, pub, deadline, ticket, 1); msg != "" {
				t.Errorf("TestRuntimeReserveClosingExpiry(%s): %s", test.name, msg)
			}
			for _, v := range rtAudit(e) {
				t.Errorf("TestRuntimeReserveClosingExpiry(%s): %s", test.name, v)
			}
			continue
		}

		res := rtRegistryOf(e).GetReservation()
		before := len(e.fb.events())
		_, rerr := p.s.RenewReservation(ctx, model.PublicationTicket{ID: res.GetTicketId(), Holder: p.incarnation})
		switch {
		case res.GetTransactionId() != string(pub.id.Transaction) || res.GetAttemptId() != 1:
			t.Errorf("TestRuntimeReserveClosingExpiry(%s): got reservation %v, want the refused attempt 1's", test.name, res)
		case rtKept(e, p.client, rtLane):
			t.Errorf("TestRuntimeReserveClosingExpiry(%s): a refused reservation kept its lane lease", test.name)
		case rtCheckErr(rerr, true, errors.TypePreconditionFailed, rtPermanent) != "":
			t.Errorf("TestRuntimeReserveClosingExpiry(%s): renewal of the refused ticket: %s", test.name,
				rtCheckErr(rerr, true, errors.TypePreconditionFailed, rtPermanent))
		case len(rtSentBy(e, p.client, before)) != 0:
			t.Errorf("TestRuntimeReserveClosingExpiry(%s): renewal of the refused ticket sent %v", test.name, rtSentBy(e, p.client, before))
		}
		args.Credential = e.access.credential(pub.principal)
		retried, err := p.s.Reserve(ctx, args)
		if err != nil {
			t.Errorf("TestRuntimeReserveClosingExpiry(%s): retry: got err == %v, want err == nil", test.name, err)
			continue
		}
		if msg := rtReserved(e, p, pub, deadline, retried, 2); msg != "" {
			t.Errorf("TestRuntimeReserveClosingExpiry(%s): retry: %s", test.name, msg)
		}
		if msg := rtFailed(e, pub.id.Transaction, 1, errors.TypeTemporaryUnavailable); msg != "" {
			t.Errorf("TestRuntimeReserveClosingExpiry(%s): %s", test.name, msg)
		}
		for _, v := range rtAudit(e) {
			t.Errorf("TestRuntimeReserveClosingExpiry(%s): %s", test.name, v)
		}
	}
}

// TestRuntimeRenewReservation checks lane continuity, timing, registry updates, loss of a held ticket, a section whose
// closing release outlives the renewed ticket, and refusal of a ticket presenting other facts than it was issued with,
// while a stale copy whose local expiry is earlier still renews the issued ticket.
func TestRuntimeRenewReservation(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		acquisitions int
		// hard is the reservation's hard deadline from the start; zero is four minutes.
		hard time.Duration
		// at is when from the start the renewal is called.
		at time.Duration
		// delay holds an applied lane renewal's answer while the fixture clock advances this far.
		delay time.Duration
		// write has delay hold the applied registry write's answer instead, and closing the answer of the gate release
		// with which the section that wrote the registry closes.
		write, closing bool
		// setup changes the catalog, arms faults or changes the presented ticket.
		setup func(e *rtEnv, ticket *model.PublicationTicket)
		// renews counts lane renewals sent, gates gate acquisitions and puts writes.
		renews, gates, puts int
		wantErr             bool
		wantType            errors.Type
		perm                rtPermanence
		// dropped is set when the failed renewal gave up the ticket and its lane lease; otherwise a renewal of the true
		// ticket then succeeds.
		dropped bool
		// wantExpires is the renewed reservation's nominal expiry from the start, before the server time's upper bound
		// adds the Date quantum, and wantLane is the lane renewal's from the start that bounds the ticket's.
		wantExpires, wantLane time.Duration
	}{
		{
			name: "Success: renews the lane and then the reservation",
			at:   30 * time.Second, renews: 1, gates: 1, puts: 1, wantExpires: 90 * time.Second, wantLane: 30 * time.Second,
		},
		{
			name: "Success: never past the hard deadline",
			hard: 70 * time.Second, at: 30 * time.Second, renews: 1, gates: 1, puts: 1,
			wantExpires: 70 * time.Second, wantLane: 30 * time.Second,
		},
		{
			name:         "Success: waits out a crashed gate holder with the ticket bounded by the lane renewal",
			acquisitions: 128, at: 30 * time.Second,
			setup:  func(e *rtEnv, _ *model.PublicationTicket) { e.crash(rtGate, 15*time.Second) },
			renews: 1, gates: 61, puts: 1, wantExpires: 105 * time.Second, wantLane: 30 * time.Second,
		},
		{
			name:    "Error: a ticket of another holder",
			at:      30 * time.Second,
			setup:   func(_ *rtEnv, ticket *model.PublicationTicket) { ticket.Holder = uuid.New().String() },
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rtPermanent,
		},
		{
			name:    "Error: an unknown ticket",
			at:      30 * time.Second,
			setup:   func(_ *rtEnv, ticket *model.PublicationTicket) { ticket.ID = uuid.New().String() },
			wantErr: true, wantType: errors.TypePreconditionFailed, perm: rtPermanent,
		},
		{
			name:    "Error: a ticket naming another attempt than its reservation",
			at:      30 * time.Second,
			setup:   func(_ *rtEnv, ticket *model.PublicationTicket) { ticket.Attempt++ },
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rtPermanent,
		},
		{
			name: "Error: a ticket naming another transaction than its reservation",
			at:   30 * time.Second,
			setup: func(_ *rtEnv, ticket *model.PublicationTicket) {
				ticket.Transaction = model.TransactionID(uuid.New().String())
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rtPermanent,
		},
		{
			name:    "Error: a ticket presenting another generation than it was issued with",
			at:      30 * time.Second,
			setup:   func(_ *rtEnv, ticket *model.PublicationTicket) { ticket.Generation = model.GenerationID(uuid.New()) },
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rtPermanent,
		},
		{
			name:    "Error: a ticket presenting a later hard deadline than it was issued with",
			at:      30 * time.Second,
			setup:   func(_ *rtEnv, ticket *model.PublicationTicket) { ticket.Deadline = ticket.Deadline.Add(time.Minute) },
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rtPermanent,
		},
		{
			name:    "Error: a ticket presenting another identity digest than it was issued with",
			at:      30 * time.Second,
			setup:   func(_ *rtEnv, ticket *model.PublicationTicket) { ticket.Identity.Digest[0] ^= 1 },
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rtPermanent,
		},
		{
			name:    "Error: a ticket presenting another identity size than it was issued with",
			at:      30 * time.Second,
			setup:   func(_ *rtEnv, ticket *model.PublicationTicket) { ticket.Identity.Size++ },
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rtPermanent,
		},
		{
			name:   "Success: a stale copy whose local expiry is earlier is still the issued ticket",
			at:     30 * time.Second,
			setup:  func(_ *rtEnv, ticket *model.PublicationTicket) { ticket.ExpiresAt = ticket.ExpiresAt.Add(-time.Minute) },
			renews: 1, gates: 1, puts: 1, wantExpires: 90 * time.Second, wantLane: 30 * time.Second,
		},
		{
			name: "Success: the issued hard deadline presented in another zone renews the ticket as issued, in UTC",
			at:   30 * time.Second,
			setup: func(_ *rtEnv, ticket *model.PublicationTicket) {
				ticket.Deadline = ticket.Deadline.In(time.FixedZone("UTC+2", 2*60*60))
			},
			renews: 1, gates: 1, puts: 1, wantExpires: 90 * time.Second, wantLane: 30 * time.Second,
		},
		{
			// The hard deadline is 50ms away in true time but within the renewal's Date quantum: the server time's upper
			// bound reaches it. Proving that needs the renewal's own server time, so one renewal is sent.
			name: "Error: a hard deadline the server time's upper bound reaches",
			hard: 30 * time.Second, at: 30*time.Second - 50*time.Millisecond,
			renews: 1, wantErr: true, wantType: errors.TypeDeadlineExceeded, perm: rtPermanent, dropped: true,
		},
		{
			name: "Error: catalog's rate-adjusted lane span has ended before Blob's nominal expiry",
			at:   rtLocalSpan(rtTerm), wantErr: true, wantType: errors.TypePreconditionFailed, perm: rtPermanent, dropped: true,
		},
		{
			name: "Error: applied renewal answered exactly at the earlier certain stop",
			at:   rtLocalSpan(rtTerm) - time.Millisecond, delay: time.Millisecond, renews: 1,
			wantErr: true, wantType: errors.TypePreconditionFailed, perm: rtPermanent, dropped: true,
		},
		{
			// The registry write applies at 30 seconds but is answered after the lane renewal's 59.94 second span.
			name: "Error: a registry write answered after the renewed ticket's expiry",
			at:   30 * time.Second, delay: 61 * time.Second, write: true, renews: 1, gates: 1, puts: 1,
			wantErr: true, wantType: errors.TypePreconditionFailed, perm: rtPermanent, dropped: true,
		},
		{
			name: "Success: a closing gate release answered before the renewed ticket's expiry",
			at:   30 * time.Second, delay: time.Second, closing: true, renews: 1, gates: 1, puts: 1,
			wantExpires: 90 * time.Second, wantLane: 30 * time.Second,
		},
		{
			// The registry write and the gate release apply at 30 seconds, but the release is answered after the lane
			// renewal's 59.94 second span: the section's cleanup outlived the renewed ticket.
			name: "Error: a closing gate release answered after the renewed ticket's expiry",
			at:   30 * time.Second, delay: 61 * time.Second, closing: true, renews: 1, gates: 1, puts: 1,
			wantErr: true, wantType: errors.TypePreconditionFailed, perm: rtPermanent, dropped: true,
		},
		{
			name:    "Error: a lane lease past its conservative expiry is not renewed",
			at:      rtTerm + time.Second,
			wantErr: true, wantType: errors.TypePreconditionFailed, perm: rtPermanent, dropped: true,
		},
		{
			name: "Error: a lost renewal answer keeps the ticket",
			at:   30 * time.Second,
			setup: func(e *rtEnv, _ *model.PublicationTicket) {
				e.fb.arm(fakeFault{Match: e.fb.on(fakeRenew, rtLane), Reply: fakeLost})
			},
			renews: 1, wantErr: true, wantType: errors.TypeTemporaryUnavailable, perm: rtRetryable,
		},
		{
			name: "Error: a lane lease the backend no longer has",
			at:   30 * time.Second,
			setup: func(e *rtEnv, _ *model.PublicationTicket) {
				e.fb.remove(rtLane)
				e.fb.seed(rtLane, nil)
			},
			renews: 1, wantErr: true, wantType: errors.TypePreconditionFailed, perm: rtPermanent, dropped: true,
		},
		{
			// The stored reservation expires 500ms from now in server time, within the gate's Date quantum. A conforming
			// holder never stores so short an expiry, so the registry is rewritten to reach it.
			name: "Error: a reservation the server time's upper bound reaches",
			at:   30 * time.Second,
			setup: func(e *rtEnv, _ *model.PublicationTicket) {
				reg := rtRegistryOf(e)
				reg.GetReservation().ExpiresAt = timestamppb.New(e.fb.clock.Now().Add(500 * time.Millisecond))
				raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(reg)
				if err != nil {
					e.t.Fatal(err)
				}
				e.fb.seed(rtGate, raw)
			},
			renews: 1, gates: 1, wantErr: true, wantType: errors.TypePreconditionFailed, perm: rtPermanent, dropped: true,
		},
		{
			name: "Error: a registry without the reservation",
			at:   30 * time.Second,
			setup: func(e *rtEnv, _ *model.PublicationTicket) {
				e.seed([]genesisObject{e.graph().Lifetimes})
			},
			renews: 1, gates: 1, wantErr: true, wantType: errors.TypePreconditionFailed, perm: rtPermanent, dropped: true,
		},
	}

	for _, test := range tests {
		e := newRTEnv(t, rtOptions{})
		e.seed(e.graph().Objects)
		pub := e.publication(e.process(64, nil).s)
		acquisitions := test.acquisitions
		if acquisitions == 0 {
			acquisitions = 64
		}
		p := e.process(acquisitions, nil)
		ctx := t.Context()
		start := e.fb.clock.Now()
		hard := start.Add(cmpDuration(test.hard, 4*time.Minute))
		ticket, err := p.s.Reserve(ctx, e.reserveArgs(pub, hard))
		if err != nil {
			t.Errorf("TestRuntimeRenewReservation(%s): Reserve: %v", test.name, err)
			continue
		}
		e.fb.clock.Advance(test.at)
		call := ticket
		if test.setup != nil {
			test.setup(e, &call)
		}
		before := len(e.fb.events())

		var renewed model.PublicationTicket
		if test.delay == 0 {
			renewed, err = p.s.RenewReservation(ctx, call)
		} else {
			held := e.fb.on(fakeRenew, rtLane)
			switch {
			case test.write:
				held = e.fb.on(fakePut, rtGate)
			case test.closing:
				held = rtClosing(e, p.client)
			}
			h := e.fb.arm(fakeFault{Match: held, Hold: true})
			g := context.Pool(ctx).Group()
			g.Go(ctx, func(ctx context.Context) error { renewed, err = p.s.RenewReservation(ctx, call); return nil })
			h.InFlight()
			h.Apply()
			e.fb.clock.Advance(test.delay)
			h.Respond(fakeAnswered)
			if join := g.Wait(ctx); join != nil {
				t.Fatal(join)
			}
		}
		if msg := rtCheckErr(err, test.wantErr, test.wantType, test.perm); msg != "" {
			t.Errorf("TestRuntimeRenewReservation(%s): %s", test.name, msg)
			continue
		}
		sent := rtSentBy(e, p.client, before)
		renews, gates, pointers := rtCount(e, sent, fakeRenew, rtLane), rtCount(e, sent, fakeAcquire, rtGate), rtCount(e, sent, fakeAcquire, rtPointer)
		if renews != test.renews || gates != test.gates || pointers != 0 || rtOps(sent)[fakePut] != test.puts {
			t.Errorf("TestRuntimeRenewReservation(%s): got %d renewals, %d gate and %d pointer acquisitions and %d writes, want %d, %d, 0 and %d",
				test.name, renews, gates, pointers, rtOps(sent)[fakePut], test.renews, test.gates, test.puts)
		}

		switch {
		case !test.wantErr:
			if msg := rtRenewed(e, p, ticket, renewed, hard); msg != "" {
				t.Errorf("TestRuntimeRenewReservation(%s): %s", test.name, msg)
			}
			res := rtRegistryOf(e).GetReservation()
			lo, hi := start.Add(test.wantExpires), rtEarliest(start.Add(test.wantExpires+rtSlack), hard)
			stored := res.GetExpiresAt().AsTime()
			if stored.Before(lo) || stored.After(hi) || renewed.ExpiresAt.After(start.Add(test.wantLane+rtLocalSpan(rtTerm))) {
				t.Errorf("TestRuntimeRenewReservation(%s): got reservation expiry %s and ticket expiry %s, want within [%s, %s] and by the lane's %s", test.name,
					stored, renewed.ExpiresAt, lo, hi, start.Add(test.wantLane+rtLocalSpan(rtTerm)))
			}
		case test.dropped:
			if rtKept(e, p.client, rtLane) {
				t.Errorf("TestRuntimeRenewReservation(%s): a lost ticket kept its lane lease", test.name)
			}
			before := len(e.fb.events())
			_, err := p.s.RenewReservation(ctx, ticket)
			if msg := rtCheckErr(err, true, errors.TypePreconditionFailed, rtPermanent); msg != "" {
				t.Errorf("TestRuntimeRenewReservation(%s): renewal of the lost ticket: %s", test.name, msg)
			}
			if sent := rtSentBy(e, p.client, before); len(sent) != 0 {
				t.Errorf("TestRuntimeRenewReservation(%s): renewal of the lost ticket sent %v", test.name, sent)
			}
		default:
			renewed, err := p.s.RenewReservation(ctx, ticket)
			if err != nil {
				t.Errorf("TestRuntimeRenewReservation(%s): renewal of the true ticket: got err == %v, want err == nil", test.name, err)
				break
			}
			if msg := rtRenewed(e, p, ticket, renewed, hard); msg != "" {
				t.Errorf("TestRuntimeRenewReservation(%s): renewal of the true ticket: %s", test.name, msg)
			}
		}
		for _, v := range rtAudit(e) {
			t.Errorf("TestRuntimeRenewReservation(%s): %s", test.name, v)
		}
	}
}

// rtRenewed checks a ticket p's renewal of ticket just returned: it differs only in its expiry and carries its hard
// deadline in UTC, the reservation expires a term after the registry write or at the hard deadline, the ticket by then
// or by a term after the confirmed lane renewal, less the uncertainty, and p still holds the reserved lane lease.
func rtRenewed(e *rtEnv, p rtProcess, ticket, renewed model.PublicationTicket, hard time.Time) string {
	var renewal, write fakeEvent
	var confirmed, wrote bool
	for _, ev := range e.fb.events() {
		r := ev.Request
		switch {
		case r.Client != p.client:
		case ev.Kind == fakeReturned && r.Op == fakeRenew && r.Name == e.fb.name(rtLane) && ev.Err == nil:
			renewal, confirmed = ev, true
		case ev.Kind == fakeSent && r.Op == fakePut && r.Name == e.fb.name(rtGate):
			write, wrote = ev, true
		}
	}
	if !confirmed || !wrote {
		return "got no confirmed lane renewal or no registry write"
	}
	res := rtRegistryOf(e).GetReservation()
	client, held := rtHolder(e, rtLane)
	switch {
	case renewed.ID != ticket.ID || renewed.Transaction != ticket.Transaction || renewed.Attempt != ticket.Attempt ||
		!renewed.Deadline.Equal(ticket.Deadline) || renewed.Deadline.Location() != time.UTC || renewed.Generation != ticket.Generation ||
		renewed.Holder != ticket.Holder || renewed.Identity != ticket.Identity:
		return fmt.Sprintf("got renewed ticket %+v, want %+v with a new expiry", renewed, ticket)
	case res.GetTicketId() != ticket.ID || res.GetAttemptId() != uint64(ticket.Attempt) || !res.GetHardDeadline().AsTime().Equal(hard):
		return fmt.Sprintf("got reservation %v, want ticket %s's", res, ticket.ID)
	case client != p.client || held != res.GetLaneLeaseId():
		return fmt.Sprintf("got the lane held by %s under %s, want %s under %s", client, held, p.client, res.GetLaneLeaseId())
	}
	return rtExpiry(renewed.ExpiresAt, res.GetExpiresAt().AsTime(), renewal.Timing.Sent, write.At, hard)
}

func TestRuntimeReleaseReservation(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		setup func(e *rtEnv, ticket *model.PublicationTicket)
		// wantErr fails the release; a release of the true ticket retry after it then succeeds.
		wantErr  bool
		wantType errors.Type
		perm     rtPermanence
		retry    time.Duration
		// outstanding is set when the failed release left a write that may still apply: it keeps its gate and pointer.
		outstanding bool
	}{
		{name: "Success: fails the admitting attempt, removes the reservation and then releases the lane"},
		{
			name: "Success: a registry write applied with its answer lost is read back",
			setup: func(e *rtEnv, _ *model.PublicationTicket) {
				e.fb.arm(fakeFault{Match: e.fb.on(fakePut, rtGate), Reply: fakeLost})
			},
		},
		{
			name:    "Error: a ticket of another holder",
			setup:   func(_ *rtEnv, ticket *model.PublicationTicket) { ticket.Holder = uuid.New().String() },
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rtPermanent,
		},
		{
			name:    "Error: a ticket naming another attempt than its reservation",
			setup:   func(_ *rtEnv, ticket *model.PublicationTicket) { ticket.Attempt++ },
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rtPermanent,
		},
		{
			name: "Error: a ticket naming another transaction than its reservation",
			setup: func(_ *rtEnv, ticket *model.PublicationTicket) {
				ticket.Transaction = model.TransactionID(uuid.New().String())
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rtPermanent,
		},
		{
			name:    "Error: a ticket presenting another generation than it was issued with",
			setup:   func(_ *rtEnv, ticket *model.PublicationTicket) { ticket.Generation = model.GenerationID(uuid.New()) },
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rtPermanent,
		},
		{
			name:    "Error: a ticket presenting an earlier hard deadline than it was issued with",
			setup:   func(_ *rtEnv, ticket *model.PublicationTicket) { ticket.Deadline = ticket.Deadline.Add(-time.Minute) },
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rtPermanent,
		},
		{
			name:    "Error: a ticket presenting another identity than it was issued with",
			setup:   func(_ *rtEnv, ticket *model.PublicationTicket) { ticket.Identity.Size++ },
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rtPermanent,
		},
		{
			name:  "Success: a stale copy whose local expiry is earlier releases the issued ticket",
			setup: func(_ *rtEnv, ticket *model.PublicationTicket) { ticket.ExpiresAt = ticket.ExpiresAt.Add(-time.Minute) },
		},
		{
			name:    "Error: a current pointer held elsewhere keeps the ticket",
			setup:   func(e *rtEnv, _ *model.PublicationTicket) { e.crash(rtPointer, 15*time.Second) },
			wantErr: true, wantType: errors.TypeTemporaryUnavailable, perm: rtRetryable, retry: 15 * time.Second,
		},
		{
			name: "Error: a registry write lost before it applied keeps the ticket and both section leases",
			setup: func(e *rtEnv, _ *model.PublicationTicket) {
				e.fb.arm(fakeFault{Match: e.fb.on(fakePut, rtGate), Reply: fakeDropped})
			},
			wantErr: true, wantType: errors.TypeIndeterminateCommit, perm: rtRetryable, retry: rtTerm + time.Second, outstanding: true,
		},
	}

	for _, test := range tests {
		e := newRTEnv(t, rtOptions{})
		e.seed(e.graph().Objects)
		pub := e.publication(e.process(64, nil).s)
		p := e.process(64, nil)
		ctx := t.Context()
		ticket, err := p.s.Reserve(ctx, e.reserveArgs(pub, e.fb.clock.Now().Add(4*time.Minute)))
		if err != nil {
			t.Errorf("TestRuntimeReleaseReservation(%s): Reserve: %v", test.name, err)
			continue
		}
		call := ticket
		if test.setup != nil {
			test.setup(e, &call)
		}
		before := len(e.fb.events())

		err = p.s.ReleaseReservation(ctx, call)
		if msg := rtCheckErr(err, test.wantErr, test.wantType, test.perm); msg != "" {
			t.Errorf("TestRuntimeReleaseReservation(%s): %s", test.name, msg)
			continue
		}
		if test.wantErr {
			gate, pointer := rtKept(e, p.client, rtGate), rtKept(e, p.client, rtPointer)
			switch {
			case !rtKept(e, p.client, rtLane):
				t.Errorf("TestRuntimeReleaseReservation(%s): a failed release gave up the lane", test.name)
			case rtRegistryOf(e).GetReservation().GetTicketId() != ticket.ID:
				t.Errorf("TestRuntimeReleaseReservation(%s): a failed release removed the reservation", test.name)
			case gate != test.outstanding || pointer != test.outstanding:
				t.Errorf("TestRuntimeReleaseReservation(%s): got gate kept %t and pointer kept %t, want both %t",
					test.name, gate, pointer, test.outstanding)
			case test.wantType == errors.TypeInvalidArgument && len(rtSentBy(e, p.client, before)) != 0:
				t.Errorf("TestRuntimeReleaseReservation(%s): a refused release sent %v", test.name, rtSentBy(e, p.client, before))
			}
			e.fb.clock.Advance(test.retry)
			if err := p.s.ReleaseReservation(ctx, ticket); err != nil {
				t.Errorf("TestRuntimeReleaseReservation(%s): retry: got err == %v, want err == nil", test.name, err)
				continue
			}
		}
		if msg := rtReleased(e, p, ticket); msg != "" {
			t.Errorf("TestRuntimeReleaseReservation(%s): %s", test.name, msg)
		}
		before = len(e.fb.events())
		if err := p.s.ReleaseReservation(ctx, ticket); err != nil {
			t.Errorf("TestRuntimeReleaseReservation(%s): second release: got err == %v, want err == nil", test.name, err)
		}
		if _, err := p.s.RenewReservation(ctx, ticket); rtCheckErr(err, true, errors.TypePreconditionFailed, rtPermanent) != "" {
			t.Errorf("TestRuntimeReleaseReservation(%s): renewal after the release: %s", test.name, rtCheckErr(err, true, errors.TypePreconditionFailed, rtPermanent))
		}
		if sent := rtSentBy(e, p.client, before); len(sent) != 0 {
			t.Errorf("TestRuntimeReleaseReservation(%s): a released ticket's calls sent %v", test.name, sent)
		}
		for _, v := range rtAudit(e) {
			t.Errorf("TestRuntimeReleaseReservation(%s): %s", test.name, v)
		}
	}
}

// rtReleased checks the state a successful release of ticket by p left: its attempt failed admission as canceled, the
// reservation is gone, p holds no lease, and p released the lane only after the registry write that removed the
// reservation applied.
func rtReleased(e *rtEnv, p rtProcess, ticket model.PublicationTicket) string {
	if msg := rtFailed(e, ticket.Transaction, ticket.Attempt, errors.TypeCanceled); msg != "" {
		return msg
	}
	if res := rtRegistryOf(e).GetReservation(); res != nil {
		return fmt.Sprintf("the registry still holds reservation %s", res.GetTicketId())
	}
	for _, rel := range []string{rtLane, rtGate, rtPointer} {
		if rtKept(e, p.client, rel) {
			return fmt.Sprintf("the releasing process still holds %s", rel)
		}
	}
	write, release := -1, -1
	for i, ev := range e.fb.events() {
		r := ev.Request
		switch {
		case r.Client != p.client:
		case ev.Kind == fakeApplied && r.Op == fakePut && r.Name == e.fb.name(rtGate) && ev.Status == 201:
			write = i
		case ev.Kind == fakeSent && r.Op == fakeRelease && r.Name == e.fb.name(rtLane):
			release = i
		}
	}
	if write < 0 || release < write {
		return "the lane was released before the registry write that removed the reservation applied"
	}
	return ""
}

// TestRuntimeReservationClaim checks that one RenewReservation or ReleaseReservation call at a time manages a ticket:
// while a first call of a ticket is in flight, a second call of the same ticket is refused as retryable before it sends
// anything, the first call's outcome stands, and the ticket can then be released with no lane lease left behind.
func TestRuntimeReservationClaim(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// release makes the first call a release, held at its gate acquisition and then answered; otherwise it is a
		// renewal, held after its lane renewal is sent and answered with reply once the renewal applied.
		release bool
		reply   fakeReply
		// parked instead parks a first renewal at its first clock read, before it sends anything, while the clock
		// passes the ticket's lane stop.
		parked bool
		// secondRelease makes the refused second call a release; otherwise it is a renewal.
		secondRelease bool
		// wantErr, wantType and perm are the first call's outcome.
		wantErr  bool
		wantType errors.Type
		perm     rtPermanence
		// dropped is set when the first call gave up the ticket and its lane lease.
		dropped bool
	}{
		{name: "Success: a renewal in flight refuses a renewal of its ticket", reply: fakeAnswered},
		{name: "Success: a renewal in flight refuses a release of its ticket", reply: fakeAnswered, secondRelease: true},
		{name: "Success: a release in flight refuses a renewal of its ticket", release: true},
		{name: "Success: a release in flight refuses a release of its ticket", release: true, secondRelease: true},
		{
			name:  "Error: a renewal whose applied answer is lost refuses a release of its ticket and keeps it",
			reply: fakeLost, secondRelease: true, wantErr: true, wantType: errors.TypeTemporaryUnavailable, perm: rtRetryable,
		},
		{
			name:  "Error: a renewal whose applied answer has no Date refuses a release of its ticket and keeps it",
			reply: fakeNoDate, secondRelease: true, wantErr: true, wantType: errors.TypeInternal,
		},
		{
			name:   "Error: a renewal resumed past its lane stop refuses a renewal of its ticket and then drops it",
			parked: true, wantErr: true, wantType: errors.TypePreconditionFailed, perm: rtPermanent, dropped: true,
		},
	}

	for _, test := range tests {
		e := newRTEnv(t, rtOptions{})
		e.seed(e.graph().Objects)
		pub := e.publication(e.process(64, nil).s)
		p := e.process(64, nil)
		// The first catalog clock read after armed is sent parks until resume closes.
		armed, park, resume := make(chan struct{}, 1), make(chan struct{}), make(chan struct{})
		p.s.SetTestClock(func() time.Time {
			select {
			case <-armed:
				close(park)
				<-resume
			default:
			}
			return e.fb.clock.Now()
		}, func(ctx context.Context, d time.Duration) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			e.fb.clock.Advance(d)
			return nil
		})
		ctx := t.Context()
		hard := e.fb.clock.Now().Add(4 * time.Minute)
		ticket, err := p.s.Reserve(ctx, e.reserveArgs(pub, hard))
		if err != nil {
			t.Errorf("TestRuntimeReservationClaim(%s): Reserve: %v", test.name, err)
			continue
		}
		e.fb.clock.Advance(30 * time.Second)

		var h *fakeArmed
		switch {
		case test.parked:
			armed <- struct{}{}
		case test.release:
			h = e.fb.arm(fakeFault{Match: e.fb.on(fakeAcquire, rtGate), Hold: true})
		default:
			h = e.fb.arm(fakeFault{Match: e.fb.on(fakeRenew, rtLane), Hold: true})
		}
		var renewed model.PublicationTicket
		var firstErr error
		g := context.Pool(ctx).Group()
		g.Go(ctx, func(ctx context.Context) error {
			if test.release {
				firstErr = p.s.ReleaseReservation(ctx, ticket)
			} else {
				renewed, firstErr = p.s.RenewReservation(ctx, ticket)
			}
			return nil
		})
		if test.parked {
			<-park
		} else {
			h.InFlight()
		}

		before := len(e.fb.events())
		if test.secondRelease {
			err = p.s.ReleaseReservation(ctx, ticket)
		} else {
			_, err = p.s.RenewReservation(ctx, ticket)
		}
		if msg := rtCheckErr(err, true, errors.TypeTemporaryUnavailable, rtRetryable); msg != "" {
			t.Errorf("TestRuntimeReservationClaim(%s): second call: %s", test.name, msg)
		}
		if sent := rtSentBy(e, p.client, before); len(sent) != 0 {
			t.Errorf("TestRuntimeReservationClaim(%s): the refused second call sent %v", test.name, sent)
		}

		if test.parked {
			e.fb.clock.Advance(40 * time.Second)
			close(resume)
		} else {
			h.Apply()
			reply := test.reply
			if test.release {
				reply = fakeAnswered
			}
			h.Respond(reply)
		}
		if join := g.Wait(ctx); join != nil {
			t.Fatal(join)
		}
		if msg := rtCheckErr(firstErr, test.wantErr, test.wantType, test.perm); msg != "" {
			t.Errorf("TestRuntimeReservationClaim(%s): first call: %s", test.name, msg)
			continue
		}
		switch {
		case test.release:
			if msg := rtReleased(e, p, ticket); msg != "" {
				t.Errorf("TestRuntimeReservationClaim(%s): first release: %s", test.name, msg)
			}
		case test.dropped:
			if rtKept(e, p.client, rtLane) {
				t.Errorf("TestRuntimeReservationClaim(%s): a dropped ticket kept its lane lease", test.name)
			}
		case !test.wantErr:
			if msg := rtRenewed(e, p, ticket, renewed, hard); msg != "" {
				t.Errorf("TestRuntimeReservationClaim(%s): first renewal: %s", test.name, msg)
			}
		case !rtKept(e, p.client, rtLane):
			t.Errorf("TestRuntimeReservationClaim(%s): a kept ticket lost its lane lease", test.name)
		}

		// A ticket the first call kept is now released; one it released or dropped is no longer held.
		before = len(e.fb.events())
		if err := p.s.ReleaseReservation(ctx, ticket); err != nil {
			t.Errorf("TestRuntimeReservationClaim(%s): later release: got err == %v, want err == nil", test.name, err)
			continue
		}
		if test.release || test.dropped {
			if sent := rtSentBy(e, p.client, before); len(sent) != 0 {
				t.Errorf("TestRuntimeReservationClaim(%s): a later release of a ticket no longer held sent %v", test.name, sent)
			}
			if rtKept(e, p.client, rtLane) {
				t.Errorf("TestRuntimeReservationClaim(%s): a ticket no longer held kept its lane lease", test.name)
			}
		} else if msg := rtReleased(e, p, ticket); msg != "" {
			t.Errorf("TestRuntimeReservationClaim(%s): later release: %s", test.name, msg)
		}
		before = len(e.fb.events())
		_, err = p.s.RenewReservation(ctx, ticket)
		if msg := rtCheckErr(err, true, errors.TypePreconditionFailed, rtPermanent); msg != "" {
			t.Errorf("TestRuntimeReservationClaim(%s): renewal after the release: %s", test.name, msg)
		}
		if sent := rtSentBy(e, p.client, before); len(sent) != 0 {
			t.Errorf("TestRuntimeReservationClaim(%s): renewal after the release sent %v", test.name, sent)
		}
		for _, v := range rtAudit(e) {
			t.Errorf("TestRuntimeReservationClaim(%s): %s", test.name, v)
		}
	}
}

// rtRenewalTiming is a client whose answered lane renewals report a round trip moved outside the catalog's own
// observation of the call: sent moves the reported Sent and received the reported Received. The backend still applies
// each renewal on true time.
type rtRenewalTiming struct {
	blob.Store
	sent, received time.Duration
}

func (c rtRenewalTiming) RenewLease(ctx context.Context, location string, id blob.LeaseID) (blob.Time, error) {
	t, err := c.Store.RenewLease(ctx, location, id)
	if err == nil {
		t.Sent, t.Received = t.Sent.Add(c.sent), t.Received.Add(c.received)
	}
	return t, err
}

// TestRuntimeRenewReservationBracket checks that a lane renewal whose reported round trip lies outside the catalog's
// own observation of the call extends nothing: the call fails before the gate and keeps the ticket at its earlier lane
// stop, at which a later renewal drops the ticket without sending another lane renewal.
func TestRuntimeRenewReservationBracket(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// sent and received move the reported round trip of the first renewal's lane renewal.
		sent, received time.Duration
		wantErr        bool
		wantType       errors.Type
		perm           rtPermanence
	}{
		{name: "Success: a round trip within the call extends the lane stop"},
		{
			name: "Error: a renewal reported sent before the call began",
			sent: -time.Nanosecond, wantErr: true, wantType: errors.TypeInternal, perm: rtRetryable,
		},
		{
			name:     "Error: a renewal reported received after the call's own reading",
			received: time.Nanosecond, wantErr: true, wantType: errors.TypeInternal, perm: rtRetryable,
		},
	}

	for _, test := range tests {
		e := newRTEnv(t, rtOptions{})
		e.seed(e.graph().Objects)
		pub := e.publication(e.process(64, nil).s)
		e.transport = func(fs *fakeStore) blob.Store {
			return rtRenewalTiming{Store: fs, sent: test.sent, received: test.received}
		}
		p := e.process(64, nil)
		e.transport = nil
		ctx := t.Context()
		start := e.fb.clock.Now()
		hard := start.Add(4 * time.Minute)
		ticket, err := p.s.Reserve(ctx, e.reserveArgs(pub, hard))
		if err != nil {
			t.Errorf("TestRuntimeRenewReservationBracket(%s): Reserve: %v", test.name, err)
			continue
		}
		e.fb.clock.Advance(30 * time.Second)
		before := len(e.fb.events())
		renewed, err := p.s.RenewReservation(ctx, ticket)
		if msg := rtCheckErr(err, test.wantErr, test.wantType, test.perm); msg != "" {
			t.Errorf("TestRuntimeRenewReservationBracket(%s): %s", test.name, msg)
			continue
		}
		sent := rtSentBy(e, p.client, before)
		want := 1
		if test.wantErr {
			want = 0
		}
		renews, gates, puts := rtCount(e, sent, fakeRenew, rtLane), rtCount(e, sent, fakeAcquire, rtGate), rtOps(sent)[fakePut]
		if renews != 1 || gates != want || puts != want {
			t.Errorf("TestRuntimeRenewReservationBracket(%s): got %d renewals, %d gate acquisitions and %d writes, want 1, %d and %d",
				test.name, renews, gates, puts, want, want)
		}
		if !test.wantErr {
			if msg := rtRenewed(e, p, ticket, renewed, hard); msg != "" {
				t.Errorf("TestRuntimeRenewReservationBracket(%s): %s", test.name, msg)
			}
		} else if !rtKept(e, p.client, rtLane) {
			t.Errorf("TestRuntimeRenewReservationBracket(%s): the failed renewal gave up the lane", test.name)
		}

		// The reservation's lane acquisition was sent at the start, so its certain stop is a term's local span later.
		e.fb.clock.Advance(start.Add(rtLocalSpan(rtTerm)).Sub(e.fb.clock.Now()))
		before = len(e.fb.events())
		renewed, err = p.s.RenewReservation(ctx, ticket)
		sent = rtSentBy(e, p.client, before)
		if !test.wantErr {
			if err != nil {
				t.Errorf("TestRuntimeRenewReservationBracket(%s): renewal at the earlier stop: got err == %v, want err == nil", test.name, err)
			} else if msg := rtRenewed(e, p, ticket, renewed, hard); msg != "" {
				t.Errorf("TestRuntimeRenewReservationBracket(%s): renewal at the earlier stop: %s", test.name, msg)
			}
		} else {
			if msg := rtCheckErr(err, true, errors.TypePreconditionFailed, rtPermanent); msg != "" {
				t.Errorf("TestRuntimeRenewReservationBracket(%s): renewal at the earlier stop: %s", test.name, msg)
			}
			if len(sent) != 1 || rtCount(e, sent, fakeRelease, rtLane) != 1 {
				t.Errorf("TestRuntimeRenewReservationBracket(%s): renewal at the earlier stop sent %v, want one lane release", test.name, rtOps(sent))
			}
		}
		for _, v := range rtAudit(e) {
			t.Errorf("TestRuntimeRenewReservationBracket(%s): %s", test.name, v)
		}
	}
}

// TestRuntimeReservationHandoff has a reserving process stop without releasing: a restart cannot use its ticket, a
// successor waits out the lane lease, then hands the reservation off and fails its attempt, and the stale holder can
// neither renew nor disturb the successor's lane or reservation. If the successor's deadline is no longer certainly
// in the future after waiting for the lane, it must send no Put or change the old admitting attempt or reservation.
func TestRuntimeReservationHandoff(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// same reserves the successor for the stale holder's transaction; otherwise for another.
		same bool
		// release has the stale holder release its ticket; otherwise it renews and then releases it.
		release     bool
		wantAttempt model.AttemptID
		// expires lets the successor's deadline become unusable during the final wait for the lane.
		expires bool
	}{
		{name: "the same transaction, then the stale holder renews", same: true, wantAttempt: 2},
		{name: "another transaction, then the stale holder releases", release: true, wantAttempt: 1},
		{name: "Error: successor deadline lapses while waiting for the old lane", expires: true},
	}

	for _, test := range tests {
		e := newRTEnv(t, rtOptions{})
		e.seed(e.graph().Objects)
		idp := e.process(64, nil)
		stalePub := e.publication(idp.s)
		pub := stalePub
		if !test.same {
			pub = e.publication(idp.s)
		}
		ctx := t.Context()
		start := e.fb.clock.Now()
		deadline := start.Add(4 * time.Minute)
		stale := e.process(64, nil)
		staleTicket, err := stale.s.Reserve(ctx, e.reserveArgs(stalePub, deadline))
		if err != nil {
			t.Errorf("TestRuntimeReservationHandoff(%s): Reserve: %v", test.name, err)
			continue
		}

		restarted := e.process(64, nil)
		before := len(e.fb.events())
		_, err = restarted.s.RenewReservation(ctx, staleTicket)
		if msg := rtCheckErr(err, true, errors.TypeInvalidArgument, rtPermanent); msg != "" {
			t.Errorf("TestRuntimeReservationHandoff(%s): restarted renewal: %s", test.name, msg)
		}
		if msg := rtCheckErr(restarted.s.ReleaseReservation(ctx, staleTicket), true, errors.TypeInvalidArgument, rtPermanent); msg != "" {
			t.Errorf("TestRuntimeReservationHandoff(%s): restarted release: %s", test.name, msg)
		}
		if sent := rtSentBy(e, restarted.client, before); len(sent) != 0 {
			t.Errorf("TestRuntimeReservationHandoff(%s): the restarted process sent %v", test.name, sent)
		}

		successor := e.process(128, nil)
		before = len(e.fb.events())
		_, err = successor.s.Reserve(ctx, e.reserveArgs(pub, deadline))
		if msg := rtCheckErr(err, true, errors.TypeTemporaryUnavailable, rtRetryable); msg != "" {
			t.Errorf("TestRuntimeReservationHandoff(%s): Reserve while the lane is held: %s", test.name, msg)
			continue
		}
		if sent := rtSentBy(e, successor.client, before); rtCount(e, sent, fakeAcquire, rtLane) != 20 || rtOps(sent)[fakePut] != 0 {
			t.Errorf("TestRuntimeReservationHandoff(%s): Reserve while the lane is held sent %v, want 20 lane acquisitions and no writes", test.name, rtOps(sent))
		}

		if test.expires {
			e.fb.clock.Advance(start.Add(rtTerm - 2*time.Second).Sub(e.fb.clock.Now()))
			before := len(e.fb.events())
			_, err := successor.s.Reserve(ctx, e.reserveArgs(pub, start.Add(rtTerm+500*time.Millisecond)))
			sent := rtSentBy(e, successor.client, before)
			if msg := rtCheckErr(err, true, errors.TypeDeadlineExceeded, rtPermanent); msg != "" {
				t.Errorf("TestRuntimeReservationHandoff(%s): deadline refusal: %s", test.name, msg)
			}
			if rtCount(e, sent, fakeAcquire, rtLane) != 9 || rtCount(e, sent, fakeAcquire, rtGate) != 1 ||
				rtCount(e, sent, fakeAcquire, rtPointer) != 1 || rtOps(sent)[fakePut] != 0 {
				t.Errorf("TestRuntimeReservationHandoff(%s): deadline refusal sent %v", test.name, rtOps(sent))
			}
			if rtRegistryOf(e).GetReservation().GetTicketId() != staleTicket.ID ||
				rtAttemptOf(rtStatusOf(e, stalePub.id.Transaction), 1).GetPhase() != storage.AttemptPhase_ATTEMPT_PHASE_ADMITTING {
				t.Errorf("TestRuntimeReservationHandoff(%s): predecessor changed after deadline refusal", test.name)
			}
			for _, rel := range []string{rtLane, rtGate, rtPointer} {
				if rtKept(e, successor.client, rel) {
					t.Errorf("TestRuntimeReservationHandoff(%s): kept lease on %s", test.name, rel)
				}
			}
			for _, v := range rtAudit(e) {
				t.Errorf("TestRuntimeReservationHandoff(%s): %s", test.name, v)
			}
			continue
		}
		e.fb.clock.Advance(start.Add(rtTerm).Sub(e.fb.clock.Now()))
		ticket, err := successor.s.Reserve(ctx, e.reserveArgs(pub, deadline))
		if err != nil {
			t.Errorf("TestRuntimeReservationHandoff(%s): Reserve after the lane lease: got err == %v, want err == nil", test.name, err)
			continue
		}
		if msg := rtReserved(e, successor, pub, deadline, ticket, test.wantAttempt); msg != "" {
			t.Errorf("TestRuntimeReservationHandoff(%s): %s", test.name, msg)
		}
		if msg := rtFailed(e, stalePub.id.Transaction, 1, errors.TypeTemporaryUnavailable); msg != "" {
			t.Errorf("TestRuntimeReservationHandoff(%s): handed-off attempt: %s", test.name, msg)
		}

		before = len(e.fb.events())
		if !test.release {
			_, err := stale.s.RenewReservation(ctx, staleTicket)
			if msg := rtCheckErr(err, true, errors.TypePreconditionFailed, rtPermanent); msg != "" {
				t.Errorf("TestRuntimeReservationHandoff(%s): stale renewal: %s", test.name, msg)
			}
		}
		if err := stale.s.ReleaseReservation(ctx, staleTicket); err != nil {
			t.Errorf("TestRuntimeReservationHandoff(%s): stale release: got err == %v, want err == nil", test.name, err)
		}
		if sent := rtSentBy(e, stale.client, before); rtOps(sent)[fakePut] != 0 || rtOps(sent)[fakeRenew] != 0 {
			t.Errorf("TestRuntimeReservationHandoff(%s): the stale holder sent %v, want no renewal or write", test.name, rtOps(sent))
		}
		if msg := rtReserved(e, successor, pub, deadline, ticket, test.wantAttempt); msg != "" {
			t.Errorf("TestRuntimeReservationHandoff(%s): after the stale holder: %s", test.name, msg)
		}

		e.fb.clock.Advance(30 * time.Second)
		renewed, err := successor.s.RenewReservation(ctx, ticket)
		if err != nil {
			t.Errorf("TestRuntimeReservationHandoff(%s): successor renewal: got err == %v, want err == nil", test.name, err)
		} else if msg := rtRenewed(e, successor, ticket, renewed, deadline); msg != "" {
			t.Errorf("TestRuntimeReservationHandoff(%s): successor renewal: %s", test.name, msg)
		}
		for _, v := range rtAudit(e) {
			t.Errorf("TestRuntimeReservationHandoff(%s): %s", test.name, v)
		}
	}
}

// TestRuntimeReserveUnconfirmedRelease has one process reserve and then release several tickets in turn, each release's
// registry clear losing its answer, and its holder walk away without retrying; a later Reserve of the same process then
// installs a fresh ticket. Whether the clear applied after its answer was lost, so the registry no longer names the
// ticket and no handoff can forget it, or was dropped unapplied, so the next Reserve hands it off, the later Reserve
// leaves the process holding none of the earlier tickets: renewing or releasing one sends nothing. The incumbent's
// ticket stays reserved, renewable and releasable.
func TestRuntimeReserveUnconfirmedRelease(t *testing.T) {
	t.Parallel()

	// releases is how many tickets are reserved and released without confirmation before the incumbent's Reserve.
	const releases = 3
	tests := []struct {
		name string
		// applied has the backend apply each held clear after its answer was lost; otherwise it is dropped unapplied.
		applied bool
	}{
		{name: "Success: clears applied after their answers were lost leave no ticket held", applied: true},
		{name: "Success: clears dropped unapplied leave no ticket held"},
	}

	for _, test := range tests {
		e := newRTEnv(t, rtOptions{})
		e.seed(e.graph().Objects)
		idp := e.process(64, nil)
		p := e.process(64, nil)
		ctx := t.Context()

		var stale []model.PublicationTicket
		for range releases {
			pub := e.publication(idp.s)
			ticket, err := p.s.Reserve(ctx, e.reserveArgs(pub, e.fb.clock.Now().Add(4*time.Minute)))
			if err != nil {
				t.Errorf("TestRuntimeReserveUnconfirmedRelease(%s): Reserve: %v", test.name, err)
				break
			}
			if test.applied {
				h := e.fb.arm(fakeFault{Match: e.fb.on(fakePut, rtGate), Hold: true})
				g := context.Pool(ctx).Group()
				g.Go(ctx, func(ctx context.Context) error {
					err = p.s.ReleaseReservation(ctx, ticket)
					return nil
				})
				h.InFlight()
				h.Respond(fakeLost)
				if werr := g.Wait(ctx); werr != nil {
					t.Fatalf("TestRuntimeReserveUnconfirmedRelease(%s): %v", test.name, werr)
				}
				if ev := h.Apply(); ev.Status != 201 {
					t.Errorf("TestRuntimeReserveUnconfirmedRelease(%s): the late clear got status %d, want 201", test.name, ev.Status)
				}
			} else {
				e.fb.arm(fakeFault{Match: e.fb.on(fakePut, rtGate), Reply: fakeDropped})
				err = p.s.ReleaseReservation(ctx, ticket)
			}
			// The holder's retry decision depends on this retryable IndeterminateCommit; this holder walks away instead.
			if msg := rtCheckErr(err, true, errors.TypeIndeterminateCommit, rtRetryable); msg != "" {
				t.Errorf("TestRuntimeReserveUnconfirmedRelease(%s): unconfirmed release: %s", test.name, msg)
			}
			if got := rtRegistryOf(e).GetReservation().GetTicketId(); test.applied == (got == ticket.ID) {
				t.Errorf("TestRuntimeReserveUnconfirmedRelease(%s): got registry reservation %q after the clear, want it applied %t",
					test.name, got, test.applied)
			}
			stale = append(stale, ticket)
			e.fb.clock.Advance(rtTerm + time.Second)
		}
		if len(stale) != releases {
			continue
		}

		pub := e.publication(idp.s)
		deadline := e.fb.clock.Now().Add(4 * time.Minute)
		ticket, err := p.s.Reserve(ctx, e.reserveArgs(pub, deadline))
		if err != nil {
			t.Errorf("TestRuntimeReserveUnconfirmedRelease(%s): incumbent Reserve: %v", test.name, err)
			continue
		}
		before := len(e.fb.events())
		for _, old := range stale {
			// A permanent PreconditionFailed ends the holder's renewal of a ticket it no longer holds.
			_, err := p.s.RenewReservation(ctx, old)
			if msg := rtCheckErr(err, true, errors.TypePreconditionFailed, rtPermanent); msg != "" {
				t.Errorf("TestRuntimeReserveUnconfirmedRelease(%s): renewal of stale ticket %s: %s", test.name, old.ID, msg)
			}
			if err := p.s.ReleaseReservation(ctx, old); err != nil {
				t.Errorf("TestRuntimeReserveUnconfirmedRelease(%s): release of stale ticket %s: got err == %v, want err == nil", test.name, old.ID, err)
			}
		}
		if sent := rtSentBy(e, p.client, before); len(sent) != 0 {
			t.Errorf("TestRuntimeReserveUnconfirmedRelease(%s): the process still held a stale ticket: its calls sent %v", test.name, sent)
		}
		if msg := rtReserved(e, p, pub, deadline, ticket, 1); msg != "" {
			t.Errorf("TestRuntimeReserveUnconfirmedRelease(%s): incumbent: %s", test.name, msg)
		}

		e.fb.clock.Advance(30 * time.Second)
		renewed, err := p.s.RenewReservation(ctx, ticket)
		if err != nil {
			t.Errorf("TestRuntimeReserveUnconfirmedRelease(%s): incumbent renewal: got err == %v, want err == nil", test.name, err)
			continue
		}
		if msg := rtRenewed(e, p, ticket, renewed, deadline); msg != "" {
			t.Errorf("TestRuntimeReserveUnconfirmedRelease(%s): incumbent renewal: %s", test.name, msg)
		}
		if err := p.s.ReleaseReservation(ctx, renewed); err != nil {
			t.Errorf("TestRuntimeReserveUnconfirmedRelease(%s): incumbent release: got err == %v, want err == nil", test.name, err)
		} else if msg := rtReleased(e, p, ticket); msg != "" {
			t.Errorf("TestRuntimeReserveUnconfirmedRelease(%s): incumbent release: %s", test.name, msg)
		}
		for _, v := range rtAudit(e) {
			t.Errorf("TestRuntimeReserveUnconfirmedRelease(%s): %s", test.name, v)
		}
	}
}

// TestRuntimeReserveLateReturn holds the gate release with which one Reserve's section closes, after it installed its
// reservation and recorded its ticket, until the lane lease it reserved under has expired. Meanwhile a second Reserve
// of the same process hands that reservation off and installs its own. The first Reserve's late return refuses its
// lapsed ticket as retryable and must not forget the second's: the newer incumbent ticket stays held, renewable and
// releasable.
func TestRuntimeReserveLateReturn(t *testing.T) {
	t.Parallel()

	e := newRTEnv(t, rtOptions{})
	e.seed(e.graph().Objects)
	idp := e.process(64, nil)
	first, second := e.publication(idp.s), e.publication(idp.s)
	p := e.process(64, nil)
	ctx := t.Context()
	deadline := e.fb.clock.Now().Add(4 * time.Minute)
	firstArgs := e.reserveArgs(first, deadline)

	h := e.fb.arm(fakeFault{Match: rtClosing(e, p.client), Hold: true})
	var err error
	g := context.Pool(ctx).Group()
	g.Go(ctx, func(ctx context.Context) error {
		_, err = p.s.Reserve(ctx, firstArgs)
		return nil
	})
	h.InFlight()
	h.Apply()
	e.fb.clock.Advance(rtTerm + time.Second)

	ticket, nerr := p.s.Reserve(ctx, e.reserveArgs(second, deadline))
	if nerr != nil {
		h.Respond(fakeAnswered)
		_ = g.Wait(ctx)
		t.Fatalf("TestRuntimeReserveLateReturn: newer Reserve: got err == %v, want err == nil", nerr)
	}
	h.Respond(fakeAnswered)
	if werr := g.Wait(ctx); werr != nil {
		t.Fatalf("TestRuntimeReserveLateReturn: %v", werr)
	}
	// Reserve's caller retries a lapsed ticket's TemporaryUnavailable; the newer ticket already holds the lane.
	if msg := rtCheckErr(err, true, errors.TypeTemporaryUnavailable, rtRetryable); msg != "" {
		t.Errorf("TestRuntimeReserveLateReturn: late Reserve: %s", msg)
	}
	if msg := rtFailed(e, first.id.Transaction, 1, errors.TypeTemporaryUnavailable); msg != "" {
		t.Errorf("TestRuntimeReserveLateReturn: handed-off attempt: %s", msg)
	}
	if msg := rtReserved(e, p, second, deadline, ticket, 1); msg != "" {
		t.Errorf("TestRuntimeReserveLateReturn: incumbent: %s", msg)
	}

	e.fb.clock.Advance(30 * time.Second)
	renewed, err := p.s.RenewReservation(ctx, ticket)
	if err != nil {
		t.Fatalf("TestRuntimeReserveLateReturn: incumbent renewal: got err == %v, want err == nil", err)
	}
	if msg := rtRenewed(e, p, ticket, renewed, deadline); msg != "" {
		t.Errorf("TestRuntimeReserveLateReturn: incumbent renewal: %s", msg)
	}
	if err := p.s.ReleaseReservation(ctx, renewed); err != nil {
		t.Errorf("TestRuntimeReserveLateReturn: incumbent release: got err == %v, want err == nil", err)
	} else if msg := rtReleased(e, p, ticket); msg != "" {
		t.Errorf("TestRuntimeReserveLateReturn: incumbent release: %s", msg)
	}
	for _, v := range rtAudit(e) {
		t.Errorf("TestRuntimeReserveLateReturn: %s", v)
	}
}
