package catalog_test

import (
	"slices"
	"testing"
	"time"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/integrity"
	"github.com/element-of-surprise/iceflow/service/model"
)

// TestCascadePairAdmission distinguishes a declared parent write from an induced child write at exact-base admission.
// Successful admission leaves one matching stored registration; refused admission leaves none.
func TestCascadePairAdmission(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		change  string
		wantErr errors.Type
	}{
		{"Success: both writers registered for a parent-only command", "", 0},
		{"Error: child READ cannot authorize an induced write", "grant", errors.TypeUnauthorized},
		{"Error: an FK without CASCADE is not an induced writer", "action", errors.TypeUnsupportedOperation},
		{"Error: a later current record cannot substitute for the planned base", "advance", errors.TypePreconditionFailed},
	}
	for _, test := range tests {
		e := newGGEnv(t, ggOptions{})
		caller := newTestPrincipal()
		base, peer := e.tables.Items, e.tables.OrdersV2
		parent, child := ggTable(e, base), ggTable(e, peer)
		pk := ckPK("00000000-0000-4000-8000-000000000057", "row_pk", 1)
		fk := ckFK("00000000-0000-4000-8000-000000000058", "parent_fk", base.TableID, pk.Id, pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION)
		if test.change != "action" {
			fk.GetForeignKey().OnUpdate = pb.ReferenceAction_REFERENCE_ACTION_CASCADE
		}
		parent.Constraints, child.Constraints = []*pb.Constraint{pk}, []*pb.Constraint{fk}
		permission := pb.TablePermission_TABLE_PERMISSION_READ_WRITE
		parent.Acl = []*pb.Grant{{Principal: testPBPrincipal(caller), Permission: permission}}
		if test.change == "grant" {
			permission = pb.TablePermission_TABLE_PERMISSION_READ
		}
		child.Acl = []*pb.Grant{{Principal: testPBPrincipal(caller), Permission: permission}}
		now := e.fb.clock.Now()
		head := e.publish(now, parent, child)
		e.fb.seed(head.Rel, head.Raw)
		e.access.use(ckAccess(t, e.access))
		c := ccCase{t: t, e: e.rcEnv, p: e.open(), principal: caller}
		ctx, cred := auth.WithPrincipal(t.Context(), caller), e.access.credential(caller)
		name := model.NewTableName(base.Namespace, base.Table)
		u := &pb.Update{Table: ccIdent(name), Assignments: []*pb.Assignment{{FieldId: 1, Value: codecZero()}}}
		cmd := c.execute([]model.TableName{name}, &pb.Operation{Operation: &pb.Operation_Update{Update: u}})
		command := cmd.Command()
		plan, err := integrity.PlanCascadePair(ctx, integrity.UpdatePlanArgs{Store: c.p.s, Request: command.Request(),
			Credential: cred, Limits: integrity.UpdateRuleLimits{Tables: 2, Definitions: 2}}, model.NewTableName(peer.Namespace, peer.Table))
		if test.change == "action" {
			if plan != nil || fakeTypeOf(err) != test.wantErr {
				t.Fatalf("%s: wrong planning result: %v", test.name, err)
			}
			continue
		}
		if err != nil {
			t.Fatalf("%s: %v", test.name, err)
		}
		if test.change == "advance" {
			head = e.publish(now, parent, child)
			e.fb.seed(head.Rel, head.Raw)
		}
		x := pcTx{t: t, e: c.e, p: c.p, principal: caller, cmd: cmd}
		x.identify(now)
		ticket, err := c.p.s.Reserve(ctx, catalog.ReserveArgs{Identity: x.id, Command: cmd, Credential: cred, Deadline: now.Add(4 * time.Minute)})
		if err != nil {
			t.Fatal(err)
		}
		w, err := plan.AdmitWriter(ctx, integrity.WriterPinArgs{Identity: x.id, Reservation: ticket, Credential: cred, Deadline: now.Add(3 * time.Minute)})
		regs := ggRegistry(t, e).GetRegistrations()
		if test.wantErr != 0 {
			if w != nil || fakeTypeOf(err) != test.wantErr || len(regs) != 0 {
				t.Fatalf("%s: refused admission left %d registrations, error %v", test.name, len(regs), err)
			}
		} else {
			if err != nil || w == nil {
				t.Fatalf("%s: %v", test.name, err)
			}
			got := w.Pinned()
			if len(regs) != 1 || regs[0].GetId() != got.Registration.ID.String() {
				t.Fatalf("%s: stored registrations do not identify the admitted writer: %v", test.name, regs)
			}
			want := []model.TableID{base.TableID, peer.TableID}
			slices.SortFunc(want, model.TableID.Compare)
			deps := got.Registration.Dependencies
			if !slices.Equal(deps.Reads.Copy(), want) || !slices.Equal(deps.Writes.Copy(), want) || deps.Definitions.Len() != 2 {
				t.Fatalf("%s: missing two-table commitments", test.name)
			}
			if err := c.p.s.Release(ctx, catalog.ReleaseArgs{Registration: got.Registration, Cause: errors.New("fixture ends before upload")}); err != nil {
				t.Fatal(err)
			}
		}
		if err := c.p.s.ReleaseReservation(ctx, ticket); err != nil {
			t.Fatal(err)
		}
	}
}

// TestUpdateWriterRefusal distinguishes an UPDATE previewable with READ from a writer admissible at the
// original base with the exact reserved command. Refusing admission must yield no writer.
func TestUpdateWriterRefusal(t *testing.T) {
	t.Parallel()
	tests := []struct{ name, change string }{
		{"Error: READ cannot register an UPDATE", "grant"},
		{"Error: newer base cannot replace the planned record", "base"},
		{"Error: substituted assignment cannot spend the original plan", "assignment"},
	}
	for _, test := range tests {
		e := newGGEnv(t, ggOptions{})
		caller := newTestPrincipal()
		base := ggTable(e, e.tables.Items)
		permission := pb.TablePermission_TABLE_PERMISSION_READ_WRITE
		if test.change == "grant" {
			permission = pb.TablePermission_TABLE_PERMISSION_READ
		}
		base.Acl = []*pb.Grant{{Principal: testPBPrincipal(caller), Permission: permission}}
		now := e.fb.clock.Now()
		ptr := e.publish(now, base)
		e.fb.seed(ptr.Rel, ptr.Raw)
		e.access.use(ckAccess(t, e.access))
		c := ccCase{t: t, e: e.rcEnv, p: e.open(), principal: caller}
		ctx := auth.WithPrincipal(t.Context(), caller)
		cred := e.access.credential(caller)
		name := model.NewTableName(base.Table.Namespace, base.Table.Name)
		u := &pb.Update{Table: ccIdent(name), Assignments: []*pb.Assignment{{FieldId: 1, Value: codecZero()}}}
		cmd := c.execute([]model.TableName{name}, &pb.Operation{Operation: &pb.Operation_Update{Update: u}})
		command := cmd.Command()
		plan, err := integrity.PlanIsolatedUpdate(ctx, integrity.UpdatePlanArgs{Store: c.p.s, Request: command.Request(),
			Credential: cred, Limits: integrity.UpdateRuleLimits{Tables: 1}})
		if err != nil {
			t.Fatal(err)
		}
		if test.change == "base" {
			ptr = e.publish(now, base)
			e.fb.seed(ptr.Rel, ptr.Raw)
		}
		if test.change == "assignment" {
			wire := command.Request().Wire()
			wire.Operations[0].GetUpdate().Assignments[0].Value = codecColumn(1)
			req, err := model.FreezeRequest(ctx, caller, wire)
			if err != nil {
				t.Fatal(err)
			}
			cmd, err = model.FreezeExecute(ctx, req)
			if err != nil {
				t.Fatal(err)
			}
		}
		x := pcTx{t: t, e: c.e, p: c.p, principal: caller, cmd: cmd}
		x.identify(now)
		ticket, err := c.p.s.Reserve(ctx, catalog.ReserveArgs{Identity: x.id, Command: cmd, Credential: cred, Deadline: now.Add(4 * time.Minute)})
		if err != nil {
			t.Fatal(err)
		}
		w, err := plan.AdmitWriter(ctx, integrity.WriterPinArgs{Identity: x.id, Reservation: ticket, Credential: cred, Deadline: now.Add(3 * time.Minute)})
		if w != nil || err == nil || test.change == "grant" && fakeTypeOf(err) != errors.TypeUnauthorized {
			t.Fatalf("%s: wrong writer admission: %v", test.name, err)
		}
		if err := c.p.s.ReleaseReservation(ctx, ticket); err != nil {
			t.Fatal(err)
		}
	}
}
