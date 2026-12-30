package catalog_test

import (
	"testing"
	"time"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/integrity"
	"github.com/element-of-surprise/iceflow/service/model"
)

// TestSchemaWriter checks exact admission and refuses an unhandled edit, dependency, grant or changed command.
func TestSchemaWriter(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name    string
		change  string
		planErr bool
		wantErr bool
	}{
		{"Success: admitted exact schema writer", "", false, false},
		{"Error: mixed rename and DROP overlay", "multiple", true, true},
		{"Success: reorder before a rename", "early-order", false, false},
		{"Success: renaming between two reorders", "two-orders", false, false},
		{"Error: target has a stored rule", "constraint", true, true},
		{"Error: READ without WRITE", "read-only", false, true},
		{"Error: identity for different rename", "substitute", false, true},
		{"Error: head advanced after planning", "advance", false, true},
	} {
		e := newGGEnv(t, ggOptions{})
		caller := newTestPrincipal()
		base := ggTable(e, e.tables.Items)
		grant := pb.TablePermission_TABLE_PERMISSION_READ_WRITE
		if test.change == "read-only" {
			grant = pb.TablePermission_TABLE_PERMISSION_READ
		}
		base.Acl = []*pb.Grant{{Principal: testPBPrincipal(caller), Permission: grant}}
		if test.change == "constraint" {
			base.Constraints = []*pb.Constraint{ckPK("00000000-0000-4000-8000-000000000057", "key", 1)}
		}
		now := e.fb.clock.Now()
		ptr := e.publish(now, base)
		e.fb.seed(ptr.Rel, ptr.Raw)
		e.access.use(ckAccess(t, e.access))
		c := ccCase{t: t, e: e.rcEnv, p: e.open(), principal: caller}
		ctx := auth.WithPrincipal(t.Context(), caller)
		cred := e.access.credential(caller)
		name := model.NewTableName(base.Table.Namespace, base.Table.Name)
		change := &pb.SchemaChange{Change: &pb.SchemaChange_Rename{Rename: &pb.RenameColumn{FieldId: 1, Name: "next"}}}
		op := &pb.Operation{Operation: &pb.Operation_Evolve{Evolve: &pb.EvolveSchema{Table: ccIdent(name), Changes: []*pb.SchemaChange{change}}}}
		if test.change == "multiple" {
			op.GetEvolve().Changes = append(op.GetEvolve().Changes, &pb.SchemaChange{Change: &pb.SchemaChange_DropFieldId{DropFieldId: 1}})
		}
		if test.change == "early-order" || test.change == "two-orders" {
			order := &pb.SchemaChange{Change: &pb.SchemaChange_Reorder{Reorder: &pb.ReorderColumns{FieldIds: []int32{2, 1}}}}
			op.GetEvolve().Changes = []*pb.SchemaChange{order, change}
			if test.change == "two-orders" {
				back := &pb.SchemaChange{Change: &pb.SchemaChange_Reorder{Reorder: &pb.ReorderColumns{FieldIds: []int32{1, 2}}}}
				op.GetEvolve().Changes = append(op.GetEvolve().Changes, back)
			}
		}
		cmd := c.execute([]model.TableName{name}, op)
		command := cmd.Command()
		args := integrity.SchemaPlanArgs{Store: c.p.s, Request: command.Request(), Credential: cred, Limits: integrity.UpdateRuleLimits{Tables: 1, Definitions: 1}}
		plan, err := integrity.PlanSchemaEdit(ctx, args)
		if (err != nil) != test.planErr || (plan == nil) != test.planErr {
			t.Fatalf("%s: planning: %v", test.name, err)
		}
		if test.planErr {
			continue
		}
		if test.change == "advance" {
			ptr := e.publish(now, base)
			e.fb.seed(ptr.Rel, ptr.Raw)
		}
		if test.change == "substitute" {
			// Keep the idempotency key and target. Change only the requested name.
			wire := command.Request().Wire()
			wire.Operations[0].GetEvolve().Changes[0].GetRename().Name = "other"
			r, err := model.FreezeRequest(ctx, caller, wire)
			if err != nil {
				t.Fatal(err)
			}
			cmd, err = model.FreezeExecute(ctx, r)
			if err != nil {
				t.Fatal(err)
			}
		}
		x := pcTx{t: t, e: c.e, p: c.p, principal: caller, cmd: cmd}
		x.identify(now)
		ticket, err := c.p.s.Reserve(ctx, catalog.ReserveArgs{Identity: x.id, Command: cmd, Credential: cred, Deadline: now.Add(4 * time.Minute)})
		if err != nil {
			t.Fatalf("%s: reserve: %v", test.name, err)
		}
		w, err := plan.AdmitWriter(ctx, integrity.WriterPinArgs{Identity: x.id, Reservation: ticket, Credential: cred, Deadline: now.Add(3 * time.Minute)})
		if (err != nil) != test.wantErr || (w == nil) != test.wantErr || test.change == "read-only" && fakeTypeOf(err) != errors.TypeUnauthorized {
			t.Fatalf("%s: register: %v", test.name, err)
		}
		if w != nil {
			reg := w.Pinned().Registration
			d := reg.Dependencies
			if reg.Transaction != x.id.Transaction || reg.Attempt != ticket.Attempt || d.Reads.Len() != 1 || d.Writes.Len() != 1 || d.Reads.Get(0) != e.tables.Items.TableID || d.Writes.Get(0) != e.tables.Items.TableID {
				t.Fatal("schema admission lost its exact read/write dependencies")
			}
			if err := c.p.s.Release(ctx, catalog.ReleaseArgs{Registration: reg, Cause: errors.New("schema admission fixture ends")}); err != nil {
				t.Fatal(err)
			}
		}
		if err := c.p.s.ReleaseReservation(ctx, ticket); err != nil {
			t.Fatal(err)
		}
	}
}
