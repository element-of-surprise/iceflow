package catalog_test

import (
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// TestTicketRenewalStore drives an actual lane renewal, gated registry update and clearance through the
// limited attachment. Restart can observe an applied renewal, but never resends one or credits a dropped write.
func TestTicketRenewalStore(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		reply   fakeReply
		wantErr bool
	}{
		{"Success: terminal clearance after acknowledged renewal", fakeAnswered, false},
		{"Success: terminal clearance after lost renewal acknowledgement", fakeLost, false},
		{"Error: dropped renewal cannot authorize terminal clearance", fakeDropped, true},
	}
	for _, test := range tests {
		ctx := t.Context()
		e := newGGEnv(t, ggOptions{})
		s, recoverPool, balance := cursorProvider(t, e, 8)
		now := e.fb.clock.Now()
		p := newTestPrincipal()
		cmd := rcDrain(t, p, "node-a", now.Add(9*time.Minute))
		e.access.policy.allow(p, cmd.Kind())
		call := catalog.IdentityArgs{Command: cmd, Credential: e.access.credential(p), Deadline: now.Add(5 * time.Minute)}
		id, err := s.Identify(ctx, call)
		if err != nil {
			t.Fatal(err)
		}
		ticket, err := s.Reserve(ctx, catalog.ReserveArgs{Identity: id, Command: cmd, Credential: call.Credential, Deadline: call.Deadline})
		if err != nil {
			t.Fatal(err)
		}
		if err := recoverPool(); err != nil {
			t.Fatal(err)
		}
		base := balance()
		before, _ := e.fb.object(crRegistry)
		e.fb.clock.Advance(5 * time.Second)
		e.fb.arm(fakeFault{Match: e.fb.on(fakePut, crRegistry), Reply: test.reply})
		fresh, err := s.RenewReservation(ctx, ticket)
		if (err != nil) != test.wantErr || (fresh.ID == "") != test.wantErr {
			t.Fatalf("%s: RenewReservation: %v, %v", test.name, fresh, err)
		}
		if !test.wantErr && (fresh.ID != ticket.ID || !fresh.ExpiresAt.After(ticket.ExpiresAt)) {
			t.Fatalf("%s: expected later stop for same ticket: %v -> %v", test.name, ticket, fresh)
		}
		if err := recoverPool(); (err != nil) != test.wantErr {
			t.Fatalf("%s: recovery: %v", test.name, err)
		}
		if got := balance(); got != base {
			t.Fatalf("%s: size-preserving renewal changed funding: %v -> %v", test.name, base, got)
		}
		if err := s.ReleaseReservation(ctx, ticket); (err != nil) != test.wantErr {
			t.Fatalf("%s: release: %v", test.name, err)
		}
		if err := recoverPool(); (err != nil) != test.wantErr {
			t.Fatalf("%s: final recovery: %v", test.name, err)
		}
		want := 3
		if test.wantErr {
			want = 2
		}
		puts := e.fb.journal(fakeSent, func(r fakeRequest) bool { return r.Client == "borrow" && e.fb.on(fakePut, crRegistry)(r) })
		if len(puts) != want || puts[1].Request.IfMatch != before.ETag || puts[1].Request.Lease == puts[0].Request.Lease ||
			len(e.fb.journal(fakeSent, func(r fakeRequest) bool { return r.Client == "restart" && r.Op == fakePut })) != 0 {
			t.Fatalf("%s: unexpected physical registry writes: %v", test.name, puts)
		}
	}
}

// TestTicketFinalRevision drives a first DrainMember ticket's installation, renewals and clear through the limited
// attachment toward the lifetime registry's final revision, which only the holder's clear may take. An installation or
// renewal that would take it is a permanent UnsupportedOperation that sends no registry Put and enrolls nothing, so the
// holder's clear still takes it. The controls install or renew one revision below it.
func TestTicketFinalRevision(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// revision is the registry's stored revision before the installation.
		revision uint64
		// renewals is the number of renewals that follow an admitted installation.
		renewals int
		// wantErr is the installation's refusal when renewals is zero, and otherwise the last renewal's.
		wantErr bool
	}{
		{name: "Success: an installation one revision below the final one", revision: math.MaxUint64 - 2},
		{name: "Error: an installation that would take the final revision", revision: math.MaxUint64 - 1, wantErr: true},
		{name: "Success: a renewal one revision below the final one", revision: math.MaxUint64 - 3, renewals: 1},
		{name: "Error: a renewal that would take the final revision", revision: math.MaxUint64 - 3, renewals: 2, wantErr: true},
	}
	for _, test := range tests {
		ctx := t.Context()
		e := newGGEnv(t, ggOptions{})
		seeded := e.genesis.encode(t, crRegistry, &storage.LifetimesRecord{FormatVersion: 1, Revision: test.revision}, true)
		e.fb.seed(seeded.Rel, seeded.Raw)
		s, recoverPool, balance := cursorProvider(t, e, 8)
		puts := func() int {
			return len(e.fb.journal(fakeSent, func(r fakeRequest) bool { return r.Client == "borrow" && e.fb.on(fakePut, crRegistry)(r) }))
		}
		now := e.fb.clock.Now()
		p := newTestPrincipal()
		cmd := rcDrain(t, p, "node-a", now.Add(9*time.Minute))
		e.access.policy.allow(p, cmd.Kind())
		call := catalog.IdentityArgs{Command: cmd, Credential: e.access.credential(p), Deadline: now.Add(5 * time.Minute)}
		id, err := s.Identify(ctx, call)
		if err != nil {
			t.Fatal(err)
		}
		before, _ := e.fb.object(crRegistry)
		refuseInstall := test.wantErr && test.renewals == 0
		ticket, err := s.Reserve(ctx, catalog.ReserveArgs{Identity: id, Command: cmd, Credential: call.Credential, Deadline: call.Deadline})
		// A caller that a final-revision installation refuses must not retry it.
		if msg := rcCheckErr(err, refuseInstall, errors.TypeUnsupportedOperation, rcPermanent); msg != "" {
			t.Errorf("TestTicketFinalRevision(%s): Reserve: %s", test.name, msg)
			continue
		}
		if err := recoverPool(); err != nil {
			t.Errorf("TestTicketFinalRevision(%s): recovery after Reserve: %v", test.name, err)
			continue
		}
		if refuseInstall {
			after, _ := e.fb.object(crRegistry)
			phase, perr := chCatalogPhase(e.fb, chTxRel(id.Transaction, "status.pb"), 1)
			want := fmt.Sprintf("%v/%v active=false", storage.AttemptPhase_ATTEMPT_PHASE_TERMINAL, storage.AttemptOutcome_ATTEMPT_OUTCOME_ADMISSION_FAILED)
			switch {
			case puts() != 0 || after.ETag != before.ETag:
				t.Errorf("TestTicketFinalRevision(%s): the refused installation sent %d registry Puts, want none", test.name, puts())
			case perr != nil || phase != want:
				t.Errorf("TestTicketFinalRevision(%s): attempt 1 is %s (%v), want %s", test.name, phase, perr, want)
			}
			continue
		}
		base := balance()
		for i := range test.renewals {
			refuse := test.wantErr && i == test.renewals-1
			sent := puts()
			e.fb.clock.Advance(5 * time.Second)
			fresh, err := s.RenewReservation(ctx, ticket)
			// A holder that a final-revision renewal refuses must stop renewing and clear its ticket instead.
			if msg := rcCheckErr(err, refuse, errors.TypeUnsupportedOperation, rcPermanent); msg != "" {
				t.Errorf("TestTicketFinalRevision(%s): renewal %d: %s", test.name, i+1, msg)
				break
			}
			if refuse && puts() != sent {
				t.Errorf("TestTicketFinalRevision(%s): the refused renewal sent %d registry Puts, want none", test.name, puts()-sent)
			}
			if !refuse {
				ticket = fresh
			}
			if err := recoverPool(); err != nil {
				t.Errorf("TestTicketFinalRevision(%s): recovery after renewal %d: %v", test.name, i+1, err)
			}
			if got := balance(); got != base {
				t.Errorf("TestTicketFinalRevision(%s): renewal %d changed funding: %v -> %v", test.name, i+1, base, got)
			}
		}
		if err := s.ReleaseReservation(ctx, ticket); err != nil {
			t.Errorf("TestTicketFinalRevision(%s): release: %v", test.name, err)
			continue
		}
		if err := recoverPool(); err != nil {
			t.Errorf("TestTicketFinalRevision(%s): recovery after release: %v", test.name, err)
		}
		applied := test.renewals
		if test.wantErr {
			applied--
		}
		if got := ggRegistry(t, e); got.GetRevision() != math.MaxUint64 || got.GetReservation() != nil || puts() != applied+2 {
			t.Errorf("TestTicketFinalRevision(%s): cleared registry %v after %d Puts, want the clear at the final revision after %d",
				test.name, got, puts(), applied+2)
		}
	}
}
