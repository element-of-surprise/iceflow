package catalog_test

import (
	"testing"
	"time"
	"uuid"

	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// TestTicketRenewalIDRace pauses a funded foreign identity's cell CAS while a ticket renewal preflights the
// still-empty cell. It then applies both provider writes before either sender checks the enrolled ID. Distinct IDs can
// both send; the shared ID must leave both enrollments pending without either target write.
func TestTicketRenewalIDRace(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name string
		same bool
	}{
		{"Success: distinct IDs after overlapping enrollments", false},
		{"Error: shared ID after overlapping enrollments", true},
	} {
		ctx := t.Context()
		e := newGGEnv(t, ggOptions{})
		c := new(clearIDClient)
		h := wrappedHandoffProvider(t, e, 16, func(inner catalog.ControlClient) catalog.ControlClient {
			c.ControlClient = inner
			return c
		})
		start := e.fb.clock.Now()
		x := pcTx{t: t, e: e.rcEnv, p: rcProcess{s: h.s}, principal: newTestPrincipal()}
		x.cmd = rcDrain(t, x.principal, "node-a", start.Add(9*time.Minute))
		e.access.policy.allow(x.principal, "read", x.cmd.Kind())
		x.identify(start)
		ticket, err := h.s.Reserve(ctx, catalog.ReserveArgs{Identity: x.id, Command: x.cmd, Credential: e.access.credential(x.principal), Deadline: start.Add(4 * time.Minute)})
		if err != nil {
			t.Fatal(err)
		}
		if err := h.recoverPool(); err != nil {
			t.Fatal(err)
		}
		rec, _ := slotIdentity(t)
		scope := e.scope
		rec.Catalog.Account, rec.Catalog.Container, rec.Catalog.Prefix = scope.Account, scope.Container, scope.Prefix
		tx, err := catalog.ProbeIdentityDigest(ctx, rec.Catalog, rec.Principal, rec.IdempotencyKey)
		if err != nil {
			t.Fatal(err)
		}
		rec.TransactionId = string(tx)
		body, status := chMarshal(t, rec), chMarshal(t, chStatusRecord(rec, 0, 0))
		p := catalog.ProbeScopePool(h.cells.client("contender", 1), e.fb.client("contender", 1), h.cells.location(cwPool), scope, e.capacity)
		cell, err := catalog.ProbeOpenCell(p, ctx, tx, int64(len(body)+len(status)))
		if err != nil {
			t.Fatal(err)
		}
		funded := h.balance()
		foreign := uuid.New()
		c.identity, c.reuse = uuid.New(), true
		if test.same {
			c.identity = foreign
		}
		cellName := cwPool + ".cells/" + string(tx) + ".pb"
		heldCell := h.cells.arm(fakeFault{Match: h.cells.on(fakePut, cellName), Hold: true})
		peer := chGo(ctx, func() error {
			_, err := catalog.ProbeBegin(cell, ctx, foreign, body, int64(len(status)))
			return err
		})
		heldCell.InFlight()
		heldRoot := h.cells.arm(fakeFault{Match: h.cells.on(fakePut, cwPool), Hold: true})
		e.fb.clock.Advance(5 * time.Second)
		prior, _ := e.fb.object(crRegistry)
		mark := len(e.fb.events())
		holder := chGo(ctx, func() error { _, err := h.s.RenewReservation(ctx, ticket); return err })
		heldRoot.InFlight()
		first, second := heldRoot.Apply(), heldCell.Apply()
		heldCell.Respond(fakeAnswered)
		errPeer := peer.wait(t)
		heldRoot.Respond(fakeAnswered)
		errHolder := holder.wait(t)
		if first.Status/100 != 2 || second.Status/100 != 2 || first.Request.Client != "p" || second.Request.Client != "contender" ||
			heldRoot.Returned() != nil || heldCell.Returned() != nil {
			t.Fatalf("%s: provider CAS outcomes %d/%d", test.name, first.Status, second.Status)
		}
		for _, err := range []error{errPeer, errHolder} {
			if msg := rcCheckErr(err, test.same, errors.TypeIdempotencyMismatch, rcPermanent); msg != "" {
				t.Errorf("%s: %s", test.name, msg)
			}
		}
		want := 1
		if test.same {
			want = 0
		}
		events := e.fb.events()[mark:]
		all := func(fakeRequest) bool { return true }
		if n := len(cwWrites(events, all)); n != 2*want {
			t.Errorf("%s: sent %d total writes, want %d", test.name, n, 2*want)
		}
		if a, b := len(cwWrites(events, e.fb.on(fakePut, chTxRel(tx, "identity.pb")))), len(cwWrites(events, e.fb.on(fakePut, crRegistry))); a != want || b != want {
			t.Errorf("%s: identity/registry sends %d/%d, want %d each", test.name, a, b, want)
		}
		if test.same {
			renewals := cwFirst(t, h.cells, string(ticket.Transaction)).GetReservation().GetRenewals()
			current, _ := e.fb.object(crRegistry)
			if len(renewals) != 1 || renewals[0].Observed || renewals[0].OperationId != foreign.String() ||
				renewals[0].IfMatch != string(prior.ETag) || prior.ETag != current.ETag {
				t.Fatalf("%s: unsent enrollment %v, registry %s -> %s", test.name, renewals, prior.ETag, current.ETag)
			}
			wantBalance := funded
			wantBalance[1] += int64(len(body))
			wantBalance[2] += int64(len(status))
			wantBalance[3] -= int64(len(body) + len(status))
			if got := h.balance(); got != wantBalance {
				t.Fatalf("pending foreign identity balance %v, want %v", got, wantBalance)
			}
			providerMark := len(h.cells.events())
			if err := catalog.ProbeReconcileFirst(p, ctx, ticket.Transaction); rcCheckErr(err, true, errors.TypeTemporaryUnavailable, rcRetryable) != "" {
				t.Fatalf("unsent renewal reconciliation: %v", err)
			}
			if err := catalog.ProbeReconcile(cell, ctx); !blob.MissingObject(err) {
				t.Fatalf("unsent identity reconciliation: %v", err)
			}
			err := h.recoverPool()
			root, _ := h.cells.object(cwPool)
			identity, _ := h.cells.object(cellName)
			if (!blob.MissingObject(err) && rcCheckErr(err, true, errors.TypeTemporaryUnavailable, rcRetryable) != "") ||
				root.ETag != first.ETag || identity.ETag != second.ETag || h.balance() != wantBalance ||
				len(cwWrites(e.fb.events()[mark:], all)) != 0 || len(cwWrites(h.cells.events()[providerMark:], all)) != 0 {
				t.Fatal("cold recovery accepted, refunded or replayed overlapping pending sends")
			}
		}
	}
}
