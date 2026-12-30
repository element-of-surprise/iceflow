package catalog_test

import (
	"bytes"
	"crypto/sha256"
	"maps"
	"slices"
	"testing"
	"time"
	"uuid"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/proto"
)

// pendingStatusPair matches the two held requests to distinct logical writes in the test dispatcher's journal.
// Under the dispatcher lock it fails the test unless the pending journal entries and aggregate counters agree.
// It returns copies of the enrolled payloads, not the physical request bodies. Neither Blob request carries an
// operation ID; the association requires a unique journal match for its client, name, condition and digest.
// Callers supply the returned-indeterminate request first and the still-forwarding competitor second.
func (e *rcEnv) pendingStatusPair(tx model.TransactionID, first, second fakeRequest) (catalog.ProbeStatusCAS, catalog.ProbeStatusCAS) {
	t, d := e.t, e.control
	t.Helper()
	status := rtTxRel(tx, "status.pb")
	location, name := e.fb.location(status), e.fb.name(status)
	d.mu.Lock()
	defer d.mu.Unlock()
	var count int
	var pendingBytes int64
	for _, op := range d.ops {
		if op.State == chPending {
			count++
			pendingBytes += op.Size
		}
	}
	if d.pendingOps != 2 || d.pendingBytes != first.Size+second.Size || count != d.pendingOps || pendingBytes != d.pendingBytes {
		t.Fatalf("held status writes: counters %d/%d, journal %d/%d operations/bytes, want 2/%d",
			d.pendingOps, d.pendingBytes, count, pendingBytes, first.Size+second.Size)
	}
	match := func(req fakeRequest, forwarding bool) (uuid.UUID, catalog.ProbeStatusCAS) {
		t.Helper()
		if req.Op != fakePut || req.Name != name || req.Lease != (blob.LeaseID{}) || req.IfNoneMatch || !req.IfMatch.Valid() ||
			req.Size != int64(len(req.body)) || req.Digest != sha256.Sum256(req.body) {
			t.Fatal("expected an unleased status replacement with its complete payload")
		}
		var id uuid.UUID
		var send catalog.ProbeStatusCAS
		for key, op := range d.ops {
			if op.Client != req.Client || op.Name != req.Name || op.IfMatch != req.IfMatch || op.Digest != req.Digest {
				continue
			}
			if id != uuid.Nil() || key == uuid.Nil() || op.ID != key || op.State != chPending || op.Forwarding != forwarding ||
				op.Sends != 1 || op.Use != catalog.ControlRequired || op.Work != (catalog.ControlWork{Transaction: tx, Attempt: 1}) ||
				op.Begins || op.Lease != req.Lease || op.IfNoneMatch || op.Size != req.Size || !bytes.Equal(op.data, req.body) {
				t.Fatal("ambiguous or incompatible journal entry for held status request")
			}
			id, send = key, catalog.ProbeStatusCAS{Location: location, Match: op.IfMatch, Body: bytes.Clone(op.data)}
		}
		if id == uuid.Nil() {
			t.Fatal("no pending journal entry for held status request")
		}
		return id, send
	}
	firstID, one := match(first, false)
	secondID, two := match(second, true)
	if firstID == secondID {
		t.Fatal("competing status writes reused one operation")
	}
	return one, two
}

// acquiredWriterFence reports whether client acquired lease id on name in the supplied journal interval.
func acquiredWriterFence(e *rcEnv, events []fakeEvent, name, client string, id blob.LeaseID) bool {
	match := e.fb.on(fakeAcquire, name)
	return slices.ContainsFunc(events, func(ev fakeEvent) bool {
		return ev.Kind == fakeApplied && ev.Status/100 == 2 && match(ev.Request) && ev.Request.Client == client && ev.Request.Lease == id
	})
}

// TestWriterStatusFence delivers a lost status PUT after the original Pin has returned indeterminate and its
// ticket and leases have expired. The fake control provider lets an independent Store resolve the attempt.
// Only a replacement at the status object's own ETag, not elapsed time, bars the late transition to NEW.
// With both status CAS requests held, the contest observer must distinguish exact NEW from the failure in either order.
// The fake dispatcher must count two distinct pending writes and both complete payloads. An observation does not
// change its pending charges, retained debt, settled growth or reserves.
func TestWriterStatusFence(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name        string
		beforeFence bool
		inFence     bool
		atGate      bool
	}{
		{"Success: late NEW wins before any resolver starts", true, false, false},
		{"Success: admission failure spends the old status ETag before late NEW", false, false, false},
		{"Success: late NEW wins under the resolver's gate and pointer leases", true, true, false},
		{"Success: held failure wins while NEW remains in flight", false, true, false},
		{"Success: resolver sees ADMITTING then rereads NEW inside its section", true, false, true},
	}
	for _, test := range tests {
		ctx := t.Context()
		e := newRCEnv(t, rcOptions{})
		x := pcReserve(t, e, e.open())
		status := rtTxRel(x.id.Transaction, "status.pb")
		prior, ok := e.fb.object(status)
		if !ok {
			t.Fatal("reserved attempt has no status")
		}
		held := e.fb.arm(fakeFault{Match: e.fb.on(fakePut, status), Hold: true})
		deadline := e.fb.clock.Now().Add(3 * time.Minute)
		mark := len(e.fb.events())
		call := chGo(ctx, func() error {
			return x.tryPin(catalog.PinArgs{Kind: catalog.PinWriter, Reservation: &x.ticket, Deadline: deadline})
		})
		req := held.InFlight()
		held.Respond(fakeLost)
		if err := call.wait(t); rcCheckErr(err, true, errors.TypeIndeterminateCommit, rcRetryable) != "" {
			t.Fatalf("%s: original Pin: %v", test.name, err)
		}
		admitting, _ := e.fb.object(status)
		if first := e.control.state(); first.PendingOps != 1 || first.PendingBytes != req.Size {
			t.Fatalf("%s: original pending charge %d/%d, want one operation of %d bytes", test.name, first.PendingOps, first.PendingBytes, req.Size)
		}
		var reg storage.LifetimesRecord
		ocDecode(t, e, crRegistry, &reg)
		if req.IfMatch != prior.ETag || req.Lease != (blob.LeaseID{}) || admitting.ETag != prior.ETag ||
			!bytes.Equal(admitting.Data, prior.Data) || len(reg.Registrations) != 1 || reg.Reservation.GetTicketId() != x.ticket.ID ||
			len(cwWrites(e.fb.events()[mark:], e.fb.on(fakePut, status))) != 1 {
			t.Fatalf("%s: missing unresolved writer or wrong status predecessor", test.name)
		}
		checkedWriterRow(t, x, reg.Registrations[0], deadline)
		e.fb.clock.Advance(10 * time.Minute)
		if expires := reg.Reservation.ExpiresAt; expires == nil || expires.CheckValid() != nil || !expires.AsTime().Before(e.fb.clock.Now()) {
			t.Fatalf("%s: expected a ticket past its recorded expiry", test.name)
		}
		for _, name := range []string{crRegistry, "catalog/current.pb", "control/publication"} {
			obj, ok := e.fb.object(name)
			if !ok || obj.Leased {
				t.Fatalf("%s: expected no live lease at %s", test.name, name)
			}
		}
		wantTag := prior.ETag
		var loser *fakeArmed
		var racing model.TransactionResult
		var join func(*testing.T) error
		var observe func(catalog.ProbeContestBranch)
		raceStart := len(e.fb.events())
		if test.inFence || test.atGate {
			peer := e.open().s
			match := e.fb.on(fakePut, status)
			if test.atGate {
				match = e.fb.on(fakeAcquire, crRegistry)
			}
			loser = e.fb.arm(fakeFault{Match: match, Hold: true})
			pending := chGo(ctx, func() error {
				var err error
				racing, err = peer.ResolveTransaction(ctx, x.id.Transaction)
				return err
			})
			join = pending.wait
			cas := loser.InFlight()
			gate, _ := e.fb.object(crRegistry)
			pointer, _ := e.fb.object("catalog/current.pb")
			events := e.fb.events()[raceStart:]
			if test.inFence && (cas.IfMatch != wantTag || cas.Lease != (blob.LeaseID{}) || !gate.Leased || !pointer.Leased ||
				!acquiredWriterFence(e, events, crRegistry, cas.Client, gate.Lease) ||
				!acquiredWriterFence(e, events, "catalog/current.pb", cas.Client, pointer.Lease)) {
				t.Fatalf("%s: resolver did not contest status under the paired leases", test.name)
			}
			if test.inFence {
				if req.Name != cas.Name {
					t.Fatal("competing sends address different targets")
				}
				initial := cwWrites(e.fb.events()[:mark], e.fb.on(fakePut, status))[1].Request.IfMatch
				var intent storage.IntentRecord
				ocDecode(t, e, rtTxRel(x.id.Transaction, "attempts/1/intent.pb"), &intent)
				admit, fail := e.pendingStatusPair(x.id.Transaction, req, cas)
				observer := e.open().s
				work := catalog.ControlWork{Transaction: x.id.Transaction, Attempt: 1}
				probe := func(branch catalog.ProbeContestBranch, a, f catalog.ProbeStatusCAS, first, want blob.ETag, kind errors.Type, gets int) {
					t.Helper()
					cut := len(e.fb.events())
					c := catalog.ProbeWriterContest(&intent, reg.Registrations[0], prior.Data, first, a, f)
					before := e.control.state()
					enrolled, ok := e.control.work(work)
					if !ok {
						t.Fatalf("%s: missing first attempt's completion budget", test.name)
					}
					tag, err := catalog.ProbeObserveContest(observer, ctx, c, branch)
					after := e.control.state()
					remaining, ok := e.control.work(work)
					if !ok || remaining != enrolled || before.Cut != after.Cut || before.Refreshes != after.Refreshes ||
						before.PendingOps != after.PendingOps || before.PendingBytes != after.PendingBytes || before.Debt != after.Debt ||
						before.Reserved != after.Reserved || before.Settled != after.Settled || !maps.Equal(before.Anchors, after.Anchors) {
						t.Fatalf("%s: observing branch %d changed dispatcher funding: %+v -> %+v", test.name, branch, before, after)
					}
					perm := rcPermanent
					if kind == errors.TypeTemporaryUnavailable {
						perm = rcRetryable
					}
					if diff := rcCheckErr(err, kind != 0, kind, perm); diff != "" || tag != want || cwReadsOnly(e.fb.events()[cut:]) != nil ||
						ocSince(e, cut).count(fakeList, func(fakeRequest) bool { return true }) != 0 ||
						ocSince(e, cut).count(fakeGet, e.fb.on(fakeGet, status)) != gets ||
						ocSince(e, cut).count(fakeGet, func(fakeRequest) bool { return true }) != gets {
						t.Fatalf("%s: contested branch %d: %q, want %q (%d reads): %s", test.name, branch, tag, want, gets, diff)
					}
				}
				observe = func(winner catalog.ProbeContestBranch) {
					head, _ := e.fb.object(status)
					if winner == catalog.ProbeContestFailure {
						var rival storage.StatusRecord
						if err := proto.Unmarshal(fail.Body, &rival); err != nil {
							t.Fatal(err)
						}
						rival.Attempts[0].UpdatedAt.Seconds++
						other := fail
						other.Body = chMarshal(t, &rival)
						if len(other.Body) != len(fail.Body) || bytes.Equal(other.Body, fail.Body) {
							t.Fatal("expected a different admission failure with identical encoded length")
						}
						probe(winner, admit, other, initial, "", errors.TypeTemporaryUnavailable, 1)
					}
					for _, branch := range []catalog.ProbeContestBranch{catalog.ProbeContestNEW, catalog.ProbeContestFailure} {
						if branch != winner {
							probe(branch, admit, fail, initial, "", errors.TypeTemporaryUnavailable, 1)
							continue
						}
						probe(branch, admit, fail, initial, head.ETag, 0, 1)
						probe(branch, admit, fail, head.ETag, "", errors.TypeTemporaryUnavailable, 1)
						a, f := admit, fail
						a.Match, f.Match = head.ETag, head.ETag
						probe(branch, a, f, initial, "", errors.TypeTemporaryUnavailable, 1)
					}
				}
				probe(0, admit, fail, initial, "", errors.TypeInvalidArgument, 0)
				for _, branch := range []catalog.ProbeContestBranch{catalog.ProbeContestNEW, catalog.ProbeContestFailure} {
					probe(branch, fail, fail, initial, "", errors.TypeUnsupportedOperation, 0)
					probe(branch, fail, admit, initial, "", errors.TypeUnsupportedOperation, 0)
					bad := fail
					bad.Location = e.fb.location(crRegistry)
					probe(branch, admit, bad, initial, "", errors.TypeInvalidArgument, 0)
					other := admit
					other.Location = bad.Location
					probe(branch, other, bad, initial, "", errors.TypeInvalidArgument, 0)
					bad = fail
					bad.Match = gate.ETag
					probe(branch, admit, bad, initial, "", errors.TypeInvalidArgument, 0)
					bad = fail
					bad.Body = admit.Body
					probe(branch, admit, bad, initial, "", errors.TypeInvalidArgument, 0)
					probe(branch, admit, fail, admit.Match, "", errors.TypeInvalidArgument, 0)
					probe(branch, admit, fail, `W/"initial"`, "", errors.TypeInvalidArgument, 0)
				}
				observe(0)
			}
			if test.atGate && !slices.ContainsFunc(events, func(ev fakeEvent) bool {
				return ev.Kind == fakeApplied && e.fb.on(fakeGet, status)(ev.Request) && ev.Request.Client == cas.Client && ev.ETag == prior.ETag
			}) {
				t.Fatalf("%s: missing pre-section observation of ADMITTING", test.name)
			}
		}
		if test.beforeFence {
			ev := held.Apply()
			newStatus, _ := e.fb.object(status)
			if ev.Status/100 != 2 || ev.ETag == prior.ETag || ev.ETag != newStatus.ETag || req.Digest != sha256.Sum256(newStatus.Data) {
				t.Fatalf("%s: status not applied after expiry: %v", test.name, ev)
			}
			wantTag = newStatus.ETag
		}
		if test.inFence {
			if !test.beforeFence {
				win := loser.Apply()
				loser.Respond(fakeAnswered)
				err := join(t)
				if win.Status/100 != 2 || !win.ETag.Valid() || win.ETag == prior.ETag || err != nil ||
					racing.Type() != model.TransactionResultTypeUncommitted {
					t.Fatalf("%s: admission failure did not win: %v, %v", test.name, win, err)
				}
				observe(catalog.ProbeContestFailure)
				late := held.Apply()
				head, _ := e.fb.object(status)
				var terminal storage.StatusRecord
				ocDecode(t, e, status, &terminal)
				if late.Status != 412 || head.ETag != win.ETag || len(cwWrites(e.fb.events()[raceStart:], e.fb.on(fakePut, status))) != 1 ||
					ocAttempt(&terminal, 1).GetOutcome() != storage.AttemptOutcome_ATTEMPT_OUTCOME_ADMISSION_FAILED {
					t.Fatalf("%s: stale NEW bypassed the admission failure: %v", test.name, late)
				}
				observe(catalog.ProbeContestFailure)
				continue
			}
			observe(catalog.ProbeContestNEW)
			ev := loser.Apply()
			loser.Respond(fakeAnswered)
			err := join(t)
			preserved, _ := e.fb.object(status)
			if ev.Status != 412 || preserved.ETag != wantTag || racing.Type() != model.TransactionResultTypeIndeterminate ||
				rcCheckErr(err, true, errors.TypeIndeterminateCommit, rcRetryable) != "" ||
				len(cwWrites(e.fb.events()[raceStart:], e.fb.on(fakePut, status))) != 1 ||
				len(cwWrites(e.fb.events()[raceStart:], e.fb.on(fakePut, crRegistry))) != 0 {
				t.Fatalf("%s: losing resolver: %v, %v %v", test.name, ev, racing.Type(), err)
			}
			observe(catalog.ProbeContestNEW)
		}
		mark = len(e.fb.events())
		var res model.TransactionResult
		var err error
		if test.atGate {
			mark = raceStart
			loser.Apply()
			loser.Respond(fakeAnswered)
			err = join(t)
			res = racing
		} else {
			res, err = e.open().s.ResolveTransaction(ctx, x.id.Transaction)
		}
		if err != nil || res.Type() != model.TransactionResultTypeUncommitted {
			t.Fatalf("%s: resolution: %v %v", test.name, res.Type(), err)
		}
		if observe != nil {
			observe(0)
		}
		writes := cwWrites(e.fb.events()[mark:], e.fb.on(fakePut, status))
		last, _ := e.fb.object(status)
		if len(writes) != 1 || writes[0].Request.IfMatch != wantTag || writes[0].Request.Lease != (blob.LeaseID{}) ||
			last.ETag == wantTag || writes[0].Request.Digest != sha256.Sum256(last.Data) {
			t.Fatalf("%s: wrong terminal CAS: %v", test.name, writes)
		}
		var terminal storage.StatusRecord
		ocDecode(t, e, status, &terminal)
		a := ocAttempt(&terminal, 1)
		want := storage.AttemptOutcome_ATTEMPT_OUTCOME_ADMISSION_FAILED
		if test.beforeFence {
			want = storage.AttemptOutcome_ATTEMPT_OUTCOME_DEFINITIVELY_UNCOMMITTED
			lease, err := uuid.Parse(a.GetFenceEvidence().GetLeaseId())
			pointer, _ := e.fb.object("catalog/current.pb")
			if err != nil || !acquiredWriterFence(e, e.fb.events()[mark:], "catalog/current.pb", writes[0].Request.Client, blob.LeaseID(lease)) ||
				a.GetFenceEvidence().GetPointerEtag() != string(pointer.ETag) || !bytes.Equal(a.GetFenceEvidence().GetPointerBytes(), pointer.Data) {
				t.Fatalf("%s: fence proof differs from resolver's pointer lease or observed pointer", test.name)
			}
		} else {
			ev := held.Apply()
			current, _ := e.fb.object(status)
			if ev.Status != 412 || current.ETag != last.ETag || !bytes.Equal(current.Data, last.Data) {
				t.Fatalf("%s: late stale status changed terminal evidence: %v", test.name, ev)
			}
		}
		if a.GetPhase() != storage.AttemptPhase_ATTEMPT_PHASE_TERMINAL || a.GetOutcome() != want || (a.GetFenceEvidence() != nil) != test.beforeFence {
			t.Fatalf("%s: wrong durable outcome: %v", test.name, a)
		}
		var final storage.LifetimesRecord
		ocDecode(t, e, crRegistry, &final)
		if len(final.Registrations) != 0 || final.Reservation.GetTicketId() != x.ticket.ID {
			t.Fatalf("%s: resolver did not remove just the writer", test.name)
		}
		mark = len(e.fb.events())
		again, err := e.open().s.ResolveTransaction(ctx, x.id.Transaction)
		if err != nil || again.Type() != model.TransactionResultTypeUncommitted || cwReadsOnly(e.fb.events()[mark:]) != nil {
			t.Fatalf("%s: fresh verification of terminal evidence: %v %v", test.name, again.Type(), err)
		}
	}
}
