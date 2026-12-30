package catalog_test

import (
	"math"
	"testing"
	"time"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// TestHandoffRevisionRoom uses an original holder's ordinary release and a fresh Store over the resulting
// empty registry. Clearance alone does not establish that the successor can both install and clear its ticket.
func TestHandoffRevisionRoom(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// left is the number of registry revisions available after the original holder's confirmed clear.
		left    uint64
		wantErr bool
	}{
		{"Success: room for the successor to install and clear", 2, false},
		{"Error: room for installation only", 1, true},
		{"Error: the old holder cleared at the last revision", 0, true},
	}
	for _, test := range tests {
		ctx := t.Context()
		e := newGGEnv(t, ggOptions{})
		seed := e.genesis.encode(t, crRegistry, &storage.LifetimesRecord{FormatVersion: 1, Revision: math.MaxUint64 - test.left - 2}, true)
		e.fb.seed(seed.Rel, seed.Raw)
		s, recoverPool, _, restart := restartableProvider(t, e, 16)
		start := e.fb.clock.Now()
		identify := func(member string) catalog.ReserveArgs {
			x := pcTx{t: t, e: e.rcEnv, p: rcProcess{s: s}, principal: newTestPrincipal()}
			x.cmd = rcDrain(t, x.principal, member, start.Add(9*time.Minute))
			e.access.policy.allow(x.principal, "read", x.cmd.Kind())
			x.identify(start)
			return catalog.ReserveArgs{Identity: x.id, Command: x.cmd, Credential: e.access.credential(x.principal), Deadline: start.Add(4 * time.Minute)}
		}
		old, err := s.Reserve(ctx, identify("node-a"))
		if err != nil {
			t.Fatal(err)
		}
		if err := s.ReleaseReservation(ctx, old); err != nil {
			t.Fatal(err)
		}
		s, err = restart()
		if err != nil {
			t.Fatal(err)
		}
		if r := ggRegistry(t, e); r.Reservation != nil || r.Revision != math.MaxUint64-test.left {
			t.Fatalf("%s: wrong predecessor after restart: %v", test.name, r)
		}
		prior, _ := e.fb.object(crRegistry)
		next := identify("node-b")
		mark := len(e.fb.events())
		fresh, err := s.Reserve(ctx, next)
		if msg := rcCheckErr(err, test.wantErr, errors.TypeUnsupportedOperation, rcPermanent); msg != "" {
			t.Errorf("%s: successor Reserve: %s", test.name, msg)
			continue
		}
		if test.wantErr {
			rel := chTxRel(next.Identity.Transaction, "status.pb")
			st, err := chCatalogStatus(e.fb, rel)
			if err != nil {
				t.Fatal(err)
			}
			if len(st.Attempts) != 1 || st.Attempts[0].Outcome != storage.AttemptOutcome_ATTEMPT_OUTCOME_ADMISSION_FAILED ||
				errors.Type(st.Attempts[0].GetReason().GetKind()) != errors.TypeUnsupportedOperation ||
				st.Attempts[0].Phase != storage.AttemptPhase_ATTEMPT_PHASE_TERMINAL || st.ActiveAttempt != nil || len(cwWrites(e.fb.events()[mark:], e.fb.on(fakePut, rel))) != 2 {
				t.Fatalf("%s: refusal did not record and terminate the new attempt: %v", test.name, st)
			}
			after, _ := e.fb.object(crRegistry)
			if fresh.ID != "" || after.ETag != prior.ETag || len(cwWrites(e.fb.events()[mark:], e.fb.on(fakePut, crRegistry))) != 0 {
				t.Errorf("%s: refusal installed a ticket or changed the registry", test.name)
			}
		} else {
			if fresh.ID == old.ID || fresh.Holder == old.Holder {
				t.Fatalf("%s: not a fresh ticket and holder", test.name)
			}
			installed, _ := e.fb.object(crRegistry)
			if err := s.ReleaseReservation(ctx, fresh); err != nil {
				t.Fatal(err)
			}
			writes := cwWrites(e.fb.events()[mark:], e.fb.on(fakePut, crRegistry))
			if r := ggRegistry(t, e); r.Reservation != nil || r.Revision != math.MaxUint64 || len(writes) != 2 ||
				writes[0].Request.Client != "cold-store" || writes[1].Request.Client != "cold-store" ||
				writes[0].Request.IfMatch != prior.ETag || writes[1].Request.IfMatch != installed.ETag {
				t.Errorf("%s: expected exactly the successor's installation and release: %v", test.name, r)
			}
		}
		if err := recoverPool(); err != nil {
			t.Errorf("%s: final recovery: %v", test.name, err)
		}
	}
}
