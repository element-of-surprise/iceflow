package catalog_test

import (
	"testing"
	"time"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/integrity"
)

// TestMaintenanceWriter checks real exact-base registrations for two distinct internal operations and
// refuses grant loss, an advanced base and command substitution even when the target UUID is unchanged.
func TestMaintenanceWriter(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name, change     string
		planErr, wantErr bool
	}{
		{"Success: compaction registers only its target", "", false, false},
		{"Success: expiration registers only its target", "expire", false, false},
		{"Error: target with a constraint", "constraint", true, true},
		{"Error: advanced record with unchanged table", "advance", false, true},
		{"Error: reserved expiration substituted for compaction", "substitute", false, true},
		{"Error: revoked maintenance grant", "revoke", false, true},
	} {
		e := newGGEnv(t, ggOptions{})
		now := e.fb.clock.Now()
		base := ggTable(e, e.tables.Items)
		if test.change == "constraint" {
			base.Constraints = []*pb.Constraint{ckPK("00000000-0000-4000-8000-000000000057", "key", 1)}
		}
		ptr := e.publish(now, base)
		e.fb.seed(ptr.Rel, ptr.Raw)
		c := ccCase{t: t, e: e.rcEnv, p: e.open(), principal: newTestPrincipal()}
		ctx := auth.WithPrincipal(t.Context(), c.principal)
		cred := e.access.credential(c.principal)
		target := e.tables.Items.TableID
		cmd := c.compact(target)
		if test.change == "expire" {
			cmd = c.expire(target)
		}
		plan, err := integrity.PlanMaintenance(ctx, integrity.MaintenancePlanArgs{Store: c.p.s, Command: cmd,
			Credential: cred, Limits: integrity.UpdateRuleLimits{Tables: 1, Definitions: 1}})
		if (err != nil) != test.planErr || (plan == nil) != test.planErr {
			t.Fatalf("%s: plan: %v", test.name, err)
		}
		if test.planErr {
			continue
		}
		if test.change == "advance" {
			next := e.publish(now, base)
			e.fb.seed(next.Rel, next.Raw)
		}
		if test.change == "substitute" {
			cmd = c.expire(target)
		}
		e.access.policy.allow(c.principal, "read", "administer", cmd.Kind())
		x := pcTx{t: t, e: c.e, p: c.p, principal: c.principal, cmd: cmd}
		x.identify(now)
		ticket, err := c.p.s.Reserve(ctx, catalog.ReserveArgs{Identity: x.id, Command: cmd, Credential: cred, Deadline: now.Add(4 * time.Minute)})
		if err != nil {
			t.Fatalf("%s: reserve: %v", test.name, err)
		}
		if test.change == "revoke" {
			e.access.policy.revoke(c.principal)
		}
		w, err := plan.AdmitWriter(ctx, integrity.WriterPinArgs{Identity: x.id, Reservation: ticket, Credential: cred, Deadline: now.Add(3 * time.Minute)})
		if (err != nil) != test.wantErr || (w == nil) != test.wantErr || test.change == "revoke" && fakeTypeOf(err) != errors.TypeUnauthorized {
			t.Fatalf("%s: admit: %v", test.name, err)
		}
		if w != nil {
			reg := w.Pinned().Registration
			d := reg.Dependencies
			if reg.Transaction != x.id.Transaction || reg.Attempt != ticket.Attempt || d.Reads.Len() != 1 || d.Writes.Len() != 1 ||
				d.Reads.Get(0) != target || d.Writes.Get(0) != target {
				t.Fatal("wrong registered attempt or participants")
			}
			if err := c.p.s.Release(ctx, catalog.ReleaseArgs{Registration: reg, Cause: errors.New("fixture ends before maintenance")}); err != nil {
				t.Fatal(err)
			}
		}
		if err := c.p.s.ReleaseReservation(ctx, ticket); err != nil {
			t.Fatal(err)
		}
	}
}
