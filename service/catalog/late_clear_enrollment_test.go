package catalog_test

import (
	"testing"
	"time"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/service/errors"
	"google.golang.org/protobuf/proto"
)

// TestLateClearEnrollment loses a provider reply before the fixture evaluates the old holder's root CAS.
// Cold readiness at the unchanged version is not a fence. In the control, another allocation changes
// the root version before the delayed CAS is evaluated. Neither schedule sends a registry write.
func TestLateClearEnrollment(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		advance bool
		wantErr bool
	}{
		{"Error: old CAS applies after read-only cold recovery", false, true},
		{"Success: another transaction's allocation fences the old CAS", true, false},
	}
	for _, test := range tests {
		ctx := t.Context()
		e := newGGEnv(t, ggOptions{})
		h := handoffProvider(t, e, 12)
		ticket := pendingHolder(t, e, h)
		before, _ := h.cells.object(cwPool)
		installed, _ := e.fb.object(crRegistry)
		mark := len(e.fb.events())
		held := h.cells.arm(fakeFault{Match: h.cells.on(fakePut, cwPool), Hold: true})
		release := chGo(ctx, func() error { return h.s.ReleaseReservation(ctx, ticket) })
		req := held.InFlight()
		held.Respond(fakeLost)
		if err := release.wait(t); fakeTypeOf(err) != errors.TypeIndeterminateCommit || req.IfMatch != before.ETag || req.Client != "p" {
			t.Fatalf("%s: wrong ambiguous enrollment: client %s, condition %s, error %v", test.name, req.Client, req.IfMatch, err)
		}
		var submitted dispatch.ScopeCells
		if err := proto.Unmarshal(req.body, &submitted); err != nil || len(submitted.Allocations) != 1 || submitted.Allocations[0].Transaction != string(ticket.Transaction) {
			t.Fatalf("%s: wrong submitted allocation: %v", test.name, err)
		}
		proposal := submitted.Allocations[0].GetFirstAttempt().GetReservation().GetClear()
		if proposal.GetIfMatch() != string(installed.ETag) || proposal.GetObserved() || proposal.GetOperationId() == "" {
			t.Fatalf("%s: delayed request is not the pending clearance", test.name)
		}
		s, cold, err := h.reattach()
		if err != nil {
			t.Fatalf("%s: reattach: %v", test.name, err)
		}
		cellsMark, targetMark := len(h.cells.events()), len(e.fb.events())
		all := func(fakeRequest) bool { return true }
		if err := cold(); err != nil {
			t.Fatalf("%s: recovery while the old CAS is still outstanding: %v", test.name, err)
		}
		asRead, _ := h.cells.object(cwPool)
		if len(cwWrites(h.cells.events()[cellsMark:], all)) != 0 || len(cwWrites(e.fb.events()[targetMark:], all)) != 0 ||
			asRead.ETag != before.ETag || cwFirst(t, h.cells, string(ticket.Transaction)).GetReservation().GetClear() != nil {
			t.Fatalf("%s: cold recovery changed the root", test.name)
		}
		if test.advance {
			now := e.fb.clock.Now()
			x := pcTx{t: t, e: e.rcEnv, p: rcProcess{s: s}, principal: newTestPrincipal()}
			x.cmd = rcDrain(t, x.principal, "node-b", now.Add(9*time.Minute))
			e.access.policy.allow(x.principal, x.cmd.Kind())
			x.identify(now)
			identified, _ := h.cells.object(cwPool)
			allocs := cwPoolRecord(t, h.cells).Allocations
			if identified.ETag == before.ETag || x.id.Transaction == ticket.Transaction || len(allocs) != 2 ||
				(allocs[0].Transaction != string(x.id.Transaction) && allocs[1].Transaction != string(x.id.Transaction)) {
				t.Fatalf("%s: identification did not persist its distinct allocation", test.name)
			}
			if err := h.recoverPool(); err != nil {
				t.Fatal(err)
			}
		}
		atCut, _ := h.cells.object(cwPool)
		if (atCut.ETag != before.ETag) != test.advance {
			t.Fatalf("%s: wrong root at late evaluation", test.name)
		}
		ev := held.Apply()
		after, _ := h.cells.object(cwPool)
		end := cwFirst(t, h.cells, string(ticket.Transaction)).GetReservation().GetClear()
		if test.advance {
			if ev.Status != 412 || after.ETag != atCut.ETag || end != nil {
				t.Errorf("%s: stale CAS changed root", test.name)
			}
		} else if ev.Status/100 != 2 || ev.ETag != after.ETag || !proto.Equal(end, proposal) {
			t.Errorf("%s: late CAS did not leave the intended pending clear", test.name)
		}
		funded := h.balance()
		targetMark = len(e.fb.events())
		if err := h.recoverPool(); rcCheckErr(err, test.wantErr, errors.TypeTemporaryUnavailable, rcRetryable) != "" {
			t.Errorf("%s: new recovery: %v", test.name, err)
		}
		if test.wantErr {
			sawInstalled := false
			for _, ev := range e.fb.events()[targetMark:] {
				if ev.Kind == fakeApplied && ev.Request.Client == "restart" && e.fb.on(fakeGet, crRegistry)(ev.Request) && ev.ETag == installed.ETag {
					sawInstalled = true
				}
			}
			if !sawInstalled {
				t.Errorf("%s: recovery never observed the installed registry", test.name)
			}
		}
		last, _ := e.fb.object(crRegistry)
		provider, _ := h.cells.object(cwPool)
		if last.ETag != installed.ETag || provider.ETag != after.ETag || h.balance() != funded || len(cwWrites(e.fb.events()[mark:], e.fb.on(fakePut, crRegistry))) != 0 {
			t.Errorf("%s: recovery changed funding or sent a registry write", test.name)
		}
	}
}
