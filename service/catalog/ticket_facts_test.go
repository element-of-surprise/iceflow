package catalog_test

import (
	"testing"
	"time"
	"uuid"

	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// TestPinTicketFacts checks that a writer pin is admitted only under the facts its publication ticket was issued with,
// and that its admission's generation check reads the issued generation: a copy presenting another generation, hard
// deadline or identity is a permanent InvalidArgument that leaves the issued ticket admissible, a stale copy whose
// local expiry is earlier is still the issued ticket, and a caller changing its ticket while the admission's
// current-pointer read is in flight cannot replace the issued generation.
func TestPinTicketFacts(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// edit changes the presented ticket before Pin is called.
		edit func(ticket *model.PublicationTicket)
		// inFlight changes the presented ticket while the admission's current-pointer read is held in flight.
		inFlight func(ticket *model.PublicationTicket)
		wantErr  bool
		wantType errors.Type
		perm     rcPermanence
	}{
		{name: "Success: the issued ticket"},
		{
			name: "Success: a stale copy whose local expiry is earlier is still the issued ticket",
			edit: func(ticket *model.PublicationTicket) { ticket.ExpiresAt = ticket.ExpiresAt.Add(-time.Minute) },
		},
		{
			name: "Success: the issued hard deadline presented in another zone",
			edit: func(ticket *model.PublicationTicket) {
				ticket.Deadline = ticket.Deadline.In(time.FixedZone("UTC+2", 2*60*60))
			},
		},
		{
			name:     "Success: a generation the caller changes during the admission's pointer read is not the one checked",
			inFlight: func(ticket *model.PublicationTicket) { ticket.Generation = model.GenerationID(uuid.New()) },
		},
		{
			name:    "Error: a ticket presenting another generation than it was issued with",
			edit:    func(ticket *model.PublicationTicket) { ticket.Generation = model.GenerationID(uuid.New()) },
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name:    "Error: a ticket presenting a later hard deadline than it was issued with",
			edit:    func(ticket *model.PublicationTicket) { ticket.Deadline = ticket.Deadline.Add(time.Minute) },
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name:    "Error: a ticket presenting another identity size than it was issued with",
			edit:    func(ticket *model.PublicationTicket) { ticket.Identity.Size++ },
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
	}

	for _, test := range tests {
		e := newRCEnv(t, rcOptions{})
		p := e.open()
		e.bootstrap(p)
		ctx := t.Context()
		principal := newTestPrincipal()
		now := e.fb.clock.Now()
		cmd := rcDrain(t, principal, "node-a", now.Add(9*time.Minute))
		e.access.policy.allow(principal, "read")
		e.access.policy.allow(principal, cmd.Kind())
		id, err := p.s.Identify(ctx, catalog.IdentityArgs{
			Command: cmd, Credential: e.access.credential(principal), Deadline: now.Add(5 * time.Minute),
		})
		if err != nil {
			t.Fatalf("TestPinTicketFacts(%s): Identify: %v", test.name, err)
		}
		issued, err := p.s.Reserve(ctx, catalog.ReserveArgs{
			Identity: id, Command: cmd, Credential: e.access.credential(principal), Deadline: now.Add(4 * time.Minute),
		})
		if err != nil {
			t.Fatalf("TestPinTicketFacts(%s): Reserve: %v", test.name, err)
		}
		args := func(ticket *model.PublicationTicket) catalog.PinArgs {
			return catalog.PinArgs{
				Kind: catalog.PinWriter, Deadline: now.Add(3 * time.Minute), Credential: e.access.credential(principal),
				Identity: &id, Command: cmd, Plan: &catalog.ExecutionPlan{}, Reservation: ticket,
			}
		}
		presented := issued
		if test.edit != nil {
			test.edit(&presented)
		}

		var pinned catalog.Pinned
		if test.inFlight == nil {
			pinned, err = p.s.Pin(ctx, args(&presented))
		} else {
			pointer := e.fb.on(fakeGet, "catalog/current.pb")
			h := e.fb.arm(fakeFault{Match: func(r fakeRequest) bool { return r.Client == p.client && pointer(r) }, Hold: true})
			call := args(&presented)
			g := context.Pool(ctx).Group()
			g.Go(ctx, func(ctx context.Context) error { pinned, err = p.s.Pin(ctx, call); return nil })
			h.InFlight()
			test.inFlight(&presented)
			h.Apply()
			h.Respond(fakeAnswered)
			if werr := g.Wait(ctx); werr != nil {
				t.Fatalf("TestPinTicketFacts(%s): %v", test.name, werr)
			}
		}
		if msg := rcCheckErr(err, test.wantErr, test.wantType, test.perm); msg != "" {
			t.Errorf("TestPinTicketFacts(%s): %s", test.name, msg)
			continue
		}
		if test.wantErr {
			// A refused copy changes nothing: the issued ticket is still admitted.
			if pinned, err = p.s.Pin(ctx, args(&issued)); err != nil {
				t.Errorf("TestPinTicketFacts(%s): Pin of the issued ticket: got err == %v, want err == nil", test.name, err)
				continue
			}
		}
		if pinned.Registration.Transaction != issued.Transaction || pinned.Registration.Attempt != issued.Attempt {
			t.Errorf("TestPinTicketFacts(%s): got a registration of %s attempt %d, want the issued %s attempt %d", test.name,
				pinned.Registration.Transaction, pinned.Registration.Attempt, issued.Transaction, issued.Attempt)
		}
		if msg := chCheckBound(e.control); msg != "" {
			t.Errorf("TestPinTicketFacts(%s): %s", test.name, msg)
		}
	}
}
