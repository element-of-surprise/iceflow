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

// TestPairUpdateAdmission checks the exact two-target plan against ordinary catalog registration. Partial
// grants and a later head cannot yield a writer, even with a reservation for the correct frozen command.
func TestPairUpdateAdmission(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, change string
		wantErr      errors.Type
	}{
		{"Success: both direct UPDATE targets registered", "", 0},
		{"Error: READ on the second target cannot admit its UPDATE", "grant", errors.TypeUnauthorized},
		{"Error: changed head with identical target definitions", "advance", errors.TypePreconditionFailed},
	}
	for _, test := range tests {
		e := newGGEnv(t, ggOptions{})
		principal := newTestPrincipal()
		ctx := auth.WithPrincipal(t.Context(), principal)
		cred := e.access.credential(principal)
		items, orders := ggTable(e, e.tables.Items), ggTable(e, e.tables.OrdersV2)
		grant := &pb.Grant{Principal: testPBPrincipal(principal), Permission: pb.TablePermission_TABLE_PERMISSION_READ_WRITE}
		items.Acl, orders.Acl = []*pb.Grant{grant}, []*pb.Grant{grant.CloneVT()}
		if test.change == "grant" {
			orders.Acl[0].Permission = pb.TablePermission_TABLE_PERMISSION_READ
		}
		now := e.fb.clock.Now()
		head := e.publish(now, items, orders)
		e.fb.seed(head.Rel, head.Raw)
		e.access.use(ckAccess(t, e.access))
		c := ccCase{t: t, e: e.rcEnv, p: e.open(), principal: principal}
		names := []model.TableName{model.NewTableName(items.Table.Namespace, items.Table.Name), model.NewTableName(orders.Table.Namespace, orders.Table.Name)}
		op := func(i int) *pb.Operation {
			return &pb.Operation{Operation: &pb.Operation_Update{Update: &pb.Update{
				Table: ccIdent(names[i]), Assignments: []*pb.Assignment{{FieldId: 1, Value: codecZero()}},
			}}}
		}
		cmd := c.execute(names, op(1), op(0), op(1))
		command := cmd.Command()
		args := integrity.UpdatePlanArgs{Store: c.p.s, Request: command.Request(), Credential: cred,
			Limits: integrity.UpdateRuleLimits{Tables: 2, Definitions: 2}}
		if scan, err := integrity.PlanScanPairUpdates(ctx, args); scan != nil || fakeTypeOf(err) != errors.TypeUnsupportedOperation {
			t.Fatal(test.name, "unindexed pair entered index downgrade profile", err)
		}
		plan, err := integrity.PlanPairUpdates(ctx, args)
		if err != nil {
			t.Fatal(test.name, err)
		}
		if test.change == "advance" {
			head = e.publish(now, items, orders)
			e.fb.seed(head.Rel, head.Raw)
		}
		x := pcTx{t: t, e: c.e, p: c.p, principal: principal, cmd: cmd}
		x.identify(now)
		ticket, err := c.p.s.Reserve(ctx, catalog.ReserveArgs{Identity: x.id, Command: cmd, Credential: cred, Deadline: now.Add(4 * time.Minute)})
		if err != nil {
			t.Fatal(test.name, err)
		}
		w, err := plan.AdmitWriter(ctx, integrity.WriterPinArgs{Identity: x.id, Reservation: ticket, Credential: cred, Deadline: now.Add(3 * time.Minute)})
		if test.wantErr != 0 {
			if w != nil || fakeTypeOf(err) != test.wantErr {
				t.Fatal(test.name, "wrong admission result", err)
			}
		} else {
			if err != nil || w == nil {
				t.Fatal(test.name, err)
			}
			reg := w.Pinned().Registration
			ids := []model.TableID{e.tables.Items.TableID, e.tables.OrdersV2.TableID}
			slices.SortFunc(ids, model.TableID.Compare)
			deps := reg.Dependencies
			if !slices.Equal(deps.Reads.Copy(), ids) || !slices.Equal(deps.Writes.Copy(), ids) || deps.Definitions.Len() != 2 {
				t.Fatal(test.name, "partial registered dependencies")
			}
			if err := c.p.s.Release(ctx, catalog.ReleaseArgs{Registration: reg, Cause: errors.New("fixture ends after registration")}); err != nil {
				t.Fatal(test.name, err)
			}
		}
		if err := c.p.s.ReleaseReservation(ctx, ticket); err != nil {
			t.Fatal(test.name, err)
		}
	}
}
