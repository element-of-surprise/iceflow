package catalog_test

import (
	"math"
	"testing"
	"time"

	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/gostdlib/base/values/immutable"
	"google.golang.org/protobuf/proto"
)

// TestTicketReaderReleaseRoom provisions the limited dispatcher over a registry already containing a reader
// of a different incarnation. Even a reader not enrolled in this pool needs its own revision after ticket clearance.
// With a sealed sweep, both obligations survive installation, renewal and clearance. The general fixture creates
// the seed records; it makes no writes after the limited provider attaches.
func TestTicketReaderReleaseRoom(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name           string
		room           uint64
		renew, wantErr bool
		sweep          bool
	}{
		{"Success: installation leaves room for both removals", 3, false, false, false},
		{"Error: installation would spend the reader's release", 2, false, true, false},
		{"Success: renewal leaves room for both removals", 4, true, false, false},
		{"Error: renewal would spend the reader's release", 3, true, true, false},
		{"Success: install with room for ticket, reader and sweep", 4, false, false, true},
		{"Error: installation would spend the pending sweep revision", 3, false, true, true},
		{"Success: renew with room for ticket, reader and sweep", 5, true, false, true},
		{"Error: renewal would spend the pending sweep revision", 4, true, true, true},
	}
	for _, test := range tests {
		ctx := t.Context()
		e, p, refs := ggOrphans(t, 1)
		if test.sweep {
			if _, err := p.s.FenceDeletion(ctx, immutable.NewSlice(refs)); err != nil {
				t.Fatal(test.name, err)
			}
		}
		if _, err := p.s.Pin(ctx, ptCursor(e)); err != nil {
			t.Fatal(err)
		}
		r := ggRegistry(t, e)
		if len(r.Registrations) != 1 {
			t.Fatal("missing seed reader")
		}
		r.Revision = math.MaxUint64 - test.room
		seed := e.genesis.encode(t, crRegistry, r, true)
		e.fb.seed(seed.Rel, seed.Raw)
		h := handoffProvider(t, e, 12)
		now := e.fb.clock.Now()
		x := pcTx{t: t, e: e.rcEnv, p: rcProcess{s: h.s}, principal: newTestPrincipal()}
		x.cmd = rcDrain(t, x.principal, "node-a", now.Add(9*time.Minute))
		e.access.policy.allow(x.principal, x.cmd.Kind())
		x.identify(now)
		mark := len(e.fb.events())
		prior, _ := e.fb.object(crRegistry)
		var beforeRenew string
		ticket, err := h.s.Reserve(ctx, catalog.ReserveArgs{Identity: x.id, Command: x.cmd, Credential: e.access.credential(x.principal), Deadline: now.Add(4 * time.Minute)})
		if test.renew {
			if err != nil {
				t.Fatal(err)
			}
			if err := h.recoverPool(); err != nil {
				t.Fatal(err)
			}
			root, _ := h.cells.object(cwPool)
			beforeRenew = string(root.ETag)
			mark = len(e.fb.events())
			prior, _ = e.fb.object(crRegistry)
			e.fb.clock.Advance(5 * time.Second)
			_, err = h.s.RenewReservation(ctx, ticket)
		}
		if msg := rcCheckErr(err, test.wantErr, errors.TypeUnsupportedOperation, rcPermanent); msg != "" {
			t.Errorf("%s: %s", test.name, msg)
			continue
		}
		if test.wantErr {
			after, _ := e.fb.object(crRegistry)
			if test.renew {
				root, _ := h.cells.object(cwPool)
				if string(root.ETag) != beforeRenew || len(cwFirst(t, h.cells, string(x.id.Transaction)).GetReservation().GetRenewals()) != 0 {
					t.Errorf("%s: refusal spent renewal history", test.name)
				}
			}
			if after.ETag != prior.ETag || len(cwWrites(e.fb.events()[mark:], e.fb.on(fakePut, crRegistry))) != 0 {
				t.Errorf("%s: refused transition changed the registry", test.name)
			}
		}
		if ticket.ID != "" {
			if err := h.s.ReleaseReservation(ctx, ticket); err != nil {
				t.Fatal(err)
			}
		}
		if err := h.recoverPool(); err != nil {
			t.Fatal(err)
		}
		got := ggRegistry(t, e)
		wantRevision := uint64(math.MaxUint64 - 1)
		if test.sweep {
			wantRevision--
			if len(got.Sweeps) != 1 || !proto.Equal(got.Sweeps[0], r.Sweeps[0]) || !e.exists(refs[0]) {
				t.Fatal(test.name, "ticket transition changed the sealed sweep or its candidate")
			}
		}
		if test.wantErr && !test.renew {
			wantRevision--
		}
		if got.Reservation != nil || len(got.Registrations) != 1 || !proto.Equal(got.Registrations[0], r.Registrations[0]) ||
			got.Revision != wantRevision {
			t.Errorf("%s: lost reader, release room, or exact-fit boundary: %v", test.name, got)
		}
	}
}
