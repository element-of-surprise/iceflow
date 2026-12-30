package catalog_test

import (
	"bytes"
	"crypto/sha256"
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

// TestWriterTerminalCuts observes the exact conditional terminal replacement sent by Release, including after
// a lost reply. The observation uses a retained request, not a durable enrollment. A fresh Store over the same fake
// backend and dispatcher compares it without replay; only the separate resolving call may send a competing CAS.
// In the two delayed-terminal races the fake dispatcher charges two pending operations and both full bodies.
// These charges alone do not show that a stationary writer's single terminal envelope can fund both sends.
func TestWriterTerminalCuts(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name                 string
		applied, late, race  bool
		delayedWins, wantErr bool
	}{
		{"Success: original release verifies its applied status after losing the reply", true, false, false, false, false},
		{"Error: dropped terminal leaves the writer registered until resolution", false, false, false, false, true},
		{"Error: fresh reader cannot confirm until delayed terminal lands", false, true, false, false, true},
		{"Error: independently resolved terminal fences the delayed replacement", false, true, true, false, true},
		{"Error: delayed terminal fences the resolver inside its paired section", false, true, true, true, true},
	}
	for _, test := range tests {
		ctx := t.Context()
		x := pcWriter(t)
		e := x.e
		name := rtTxRel(x.id.Transaction, "status.pb")
		prior, ok := e.fb.object(name)
		reg, found := e.fb.object(crRegistry)
		if !ok || !found {
			t.Fatal("writer requires both status and registry")
		}
		mark := len(e.fb.events())
		held := e.fb.arm(fakeFault{Match: e.fb.on(fakePut, name), Hold: true})
		cause := errors.E(ctx, errors.CatRequest, errors.TypeCanceled, errors.New("stop"))
		call := chGo(ctx, func() error {
			return x.p.s.Release(ctx, catalog.ReleaseArgs{Registration: x.pinned.Registration, Cause: cause})
		})
		req := held.InFlight()
		body := bytes.Clone(req.body)
		checkFence := func(req fakeRequest, since int) blob.LeaseID {
			t.Helper()
			var r storage.StatusRecord
			if err := proto.Unmarshal(req.body, &r); err != nil || len(r.Attempts) != 1 {
				t.Fatalf("%s: wrong terminal request: %v", test.name, err)
			}
			fence := r.Attempts[0].GetFenceEvidence()
			lease, err := uuid.Parse(fence.GetLeaseId())
			gate, _ := e.fb.object(crRegistry)
			head, _ := e.fb.object("catalog/current.pb")
			if err != nil || r.Attempts[0].Outcome != storage.AttemptOutcome_ATTEMPT_OUTCOME_DEFINITIVELY_UNCOMMITTED ||
				!gate.Leased || !head.Leased || head.Lease != blob.LeaseID(lease) || head.ETag != blob.ETag(fence.GetPointerEtag()) ||
				!bytes.Equal(head.Data, fence.GetPointerBytes()) || !acquiredWriterFence(e, e.fb.events()[since:], crRegistry, req.Client, gate.Lease) ||
				!acquiredWriterFence(e, e.fb.events()[since:], "catalog/current.pb", req.Client, head.Lease) {
				t.Fatalf("%s: terminal does not carry its sender's fresh pointer fence", test.name)
			}
			return head.Lease
		}
		firstLease := checkFence(req, mark)
		if req.IfMatch != prior.ETag || req.Lease != (blob.LeaseID{}) || req.Digest != sha256.Sum256(body) || req.Size != int64(len(body)) {
			t.Fatalf("%s: wrong terminal request binding", test.name)
		}
		if test.applied {
			if ev := held.Apply(); ev.Status/100 != 2 || ev.ETag == prior.ETag {
				t.Fatalf("%s: terminal not applied", test.name)
			}
		}
		if test.applied || test.late {
			held.Respond(fakeLost)
		} else {
			held.Respond(fakeDropped)
		}
		if diff := rcCheckErr(call.wait(t), test.wantErr, errors.TypeIndeterminateCommit, rcRetryable); diff != "" {
			t.Fatalf("%s: original release: %s", test.name, diff)
		}
		events := e.fb.events()[mark:]
		removals := len(cwWrites(events, e.fb.on(fakePut, crRegistry)))
		if len(cwWrites(events, e.fb.on(fakePut, name))) != 1 || test.applied && removals != 1 || !test.applied && removals != 0 {
			t.Fatalf("%s: unexpected status resend or registry removal", test.name)
		}
		for _, n := range []string{crRegistry, "catalog/current.pb"} {
			if o, _ := e.fb.object(n); o.Leased == test.applied {
				t.Fatalf("%s: wrong lease retention after Release at %s", test.name, n)
			}
		}
		versions := terminalVersions(t, e, name)
		observe := func(want bool) {
			t.Helper()
			current, _ := e.fb.object(name)
			before := len(e.fb.events())
			tag, err := e.open().s.ProbeWriterObservation(ctx, x.id.Transaction, versions, prior.Data, body)
			reads := ocSince(e, before)
			if diff := rcCheckErr(err, !want, errors.TypeTemporaryUnavailable, rcRetryable); diff != "" ||
				want && (tag != current.ETag || !bytes.Equal(current.Data, body)) || !want && tag != "" ||
				cwReadsOnly(e.fb.events()[before:]) != nil || reads.count(fakeGet, e.fb.on(fakeGet, name)) != 1 ||
				reads.count(fakeGet, func(fakeRequest) bool { return true }) != 1 {
				t.Fatalf("%s: observed %q at %q: %s", test.name, tag, current.ETag, diff)
			}
		}
		observe(test.applied)
		if !test.applied {
			after, _ := e.fb.object(crRegistry)
			if after.ETag != reg.ETag || !bytes.Equal(after.Data, reg.Data) {
				t.Fatalf("%s: unresolved terminal changed registry", test.name)
			}
		}
		if test.applied {
			continue
		}
		active := len(e.fb.events())
		res, err := e.open().s.ResolveTransaction(ctx, x.id.Transaction)
		if diff := rcCheckErr(err, true, errors.TypeIndeterminateCommit, rcRetryable); diff != "" ||
			res.Type() != model.TransactionResultTypeIndeterminate || cwReadsOnly(e.fb.events()[active:]) != nil {
			t.Fatalf("%s: premature resolution of a live ticket: %v", test.name, err)
		}
		e.fb.clock.Advance(10 * time.Minute)
		for _, n := range []string{crRegistry, "catalog/current.pb"} {
			if o, _ := e.fb.object(n); o.Leased {
				t.Fatalf("%s: old lease remains on %s", test.name, n)
			}
		}
		applyLate := func(win bool) {
			t.Helper()
			before, _ := e.fb.object(name)
			ev := held.Apply()
			after, _ := e.fb.object(name)
			if !win && (ev.Status != 412 || after.ETag != before.ETag || !bytes.Equal(after.Data, before.Data)) ||
				win && (ev.Status/100 != 2 || after.ETag == before.ETag || ev.ETag != after.ETag || !bytes.Equal(after.Data, body)) {
				t.Fatalf("%s: wrong result of delayed status CAS: %d", test.name, ev.Status)
			}
		}
		competes := !test.late || test.race
		if !competes {
			applyLate(true)
		}
		before := len(e.fb.events())
		peer := e.open().s
		if competes {
			other := e.fb.arm(fakeFault{Match: e.fb.on(fakePut, name), Hold: true})
			join := chGo(ctx, func() error {
				var err error
				res, err = peer.ResolveTransaction(ctx, x.id.Transaction)
				return err
			})
			r := other.InFlight()
			if r.IfMatch != req.IfMatch || r.Digest == req.Digest || r.Lease != (blob.LeaseID{}) || checkFence(r, before) == firstLease {
				t.Fatalf("%s: resolver did not contest NEW with its own fence", test.name)
			}
			if test.race {
				release, resolve := e.pendingStatusPair(x.id.Transaction, req, r)
				if release.Match != prior.ETag || resolve.Match != prior.ETag || !bytes.Equal(release.Body, body) || bytes.Equal(release.Body, resolve.Body) {
					t.Fatalf("%s: pending receipts differ from the expected contest at NEW", test.name)
				}
			}
			if test.delayedWins {
				applyLate(true)
			}
			ev := other.Apply()
			other.Respond(fakeAnswered)
			err = join.wait(t)
			if test.delayedWins && ev.Status != 412 || !test.delayedWins && ev.Status/100 != 2 {
				t.Fatalf("%s: resolver CAS: %d", test.name, ev.Status)
			}
			if test.late && !test.delayedWins {
				applyLate(false)
			}
		} else {
			res, err = peer.ResolveTransaction(ctx, x.id.Transaction)
		}
		if err != nil || res.Type() != model.TransactionResultTypeUncommitted ||
			!competes && cwReadsOnly(e.fb.events()[before:]) != nil {
			t.Fatalf("%s: fresh resolution: %v, %v", test.name, res.Type(), err)
		}
		observe(test.late && (!test.race || test.delayedWins))
		all := cwWrites(e.fb.events()[mark:], e.fb.on(fakePut, name))
		if competes && len(all) != 2 || !competes && len(all) != 1 || all[0].Request.Digest != req.Digest {
			t.Fatalf("%s: unexpected status resend: %d sends", test.name, len(all))
		}
		var registry storage.LifetimesRecord
		ocDecode(t, e, crRegistry, &registry)
		cleanup := cwWrites(e.fb.events()[mark:], e.fb.on(fakePut, crRegistry))
		removed := competes && !test.delayedWins
		if registry.Reservation.GetTicketId() != x.ticket.ID ||
			removed && (len(registry.Registrations) != 0 || len(cleanup) != 1 || cleanup[0].Request.IfMatch != reg.ETag) ||
			!removed && (len(cleanup) != 0 || len(registry.Registrations) != 1 || registry.Registrations[0].Id != x.pinned.Registration.ID.String()) {
			t.Fatalf("%s: terminal observation incorrectly settled the writer or ticket: registry PUTs %d", test.name, len(cleanup))
		}
	}
}
