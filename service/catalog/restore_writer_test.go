package catalog_test

import (
	"slices"
	"testing"
	"time"
	"uuid"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/admin"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/integrity"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
)

// TestRestoreWriterPin uses the ordinary access checker and exact-base catalog admission over private fixture
// storage. Neither a plan nor a reservation verifies historical sources or supplies missing current RESTORE.
func TestRestoreWriterPin(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name                    string
		grant, missing, wantErr bool
	}{
		{"Success: current grant and retained source admit the exact planned writer", true, false, false},
		{"Error: nonexistent source with current grant cannot be registered", true, true, true},
		{"Error: missing current RESTORE precedes missing source", false, true, true},
	} {
		c := newCKCase(t, ckKeyed)
		names := []model.TableName{ccOrders}
		if !test.wantErr {
			// A current referencing table is needed for validation, not as another restore target.
			fk := ckFK(uuid.New().String(), "items_orders", c.id(ccOrders), c.pk.GetId(), pb.ReferenceAction_REFERENCE_ACTION_CASCADE)
			items := []model.TableName{ccItems}
			k := c.constrain(c.cand(), ccItems, c.key, fk)
			c.publishCK(ckRun{ccRun: ccRun{cmd: c.execute(items, ckAdd(ccItems, ckRequested(fk))), writes: items, cand: k}})
		}
		if test.grant {
			k := c.cand().edit(t, ccOrders, func(tb *model.Table) { tb.RestoreGrants = []model.Principal{c.principal} })
			grants := &admin.GrantSet{Grants: &admin.GrantSet_TableRestore{TableRestore: &admin.TableGrants{Table: ccIdent(ccOrders), Principals: []*pb.Principal{testPBPrincipal(c.principal)}}}}
			c.publishCK(ckRun{ccRun: ccRun{cmd: c.replace(grants), writes: names, cand: k}})
		}
		c.e.access.use(ckAccess(t, c.e.access))
		ctx := auth.WithPrincipal(t.Context(), c.principal)
		source := c.historical
		if test.missing {
			source = model.SnapshotID{42}
		}
		cmd := c.execute(names, ckRestore(ccOrders, source, c.id(ccOrders)))
		command := cmd.Command()
		cred := c.e.access.credential(c.principal)
		p, err := integrity.PlanRestore(ctx, integrity.RestorePlanArgs{Store: c.p.s, Request: command.Request(), Credential: cred,
			Limits: integrity.UpdateRuleLimits{Tables: 2, Definitions: 3}, Participants: 2})
		if err != nil {
			t.Fatalf("%s: planning: %v", test.name, err)
		}
		now := c.e.fb.clock.Now()
		x := pcTx{t: t, e: c.e, p: c.p, principal: c.principal, cmd: cmd}
		x.identify(now)
		ticket, err := c.p.s.Reserve(ctx, catalog.ReserveArgs{Identity: x.id, Command: cmd, Credential: cred, Deadline: now.Add(4 * time.Minute)})
		if err != nil {
			t.Fatalf("%s: reserve: %v", test.name, err)
		}
		a := integrity.WriterPinArgs{Identity: x.id, Reservation: ticket, Credential: cred, Deadline: now.Add(3 * time.Minute)}
		if !test.wantErr {
			wire := command.Request().Wire()
			wire.Operations[0].GetRestore().SourceSnapshotId = p.Base().Pointer.SnapshotID.String()
			req, err := model.FreezeRequest(ctx, c.principal, wire)
			if err != nil {
				t.Fatal(err)
			}
			other, err := integrity.PlanRestore(ctx, integrity.RestorePlanArgs{Store: c.p.s, Request: req, Credential: cred,
				Limits: integrity.UpdateRuleLimits{Tables: 2, Definitions: 3}, Participants: 2})
			if err != nil {
				t.Fatal(err)
			}
			for _, refusal := range []struct {
				plan       *integrity.RestorePlan
				credential auth.Credential
				kind       pb.ErrorKind
			}{
				{other, cred, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
				{p, auth.Credential{}, pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED},
				{p, c.e.access.credential(newTestPrincipal()), pb.ErrorKind_ERROR_KIND_UNAUTHORIZED},
			} {
				attempt := a
				attempt.Credential = refusal.credential
				mark := len(c.e.fb.events())
				got, err := refusal.plan.PinWriter(ctx, attempt)
				if got.Registration.Attempt != 0 || errors.Details(err).GetKind() != refusal.kind || len(c.e.fb.events()) != mark {
					t.Fatalf("%s: expected %v before storage access, got %v", test.name, refusal.kind, err)
				}
			}
		}
		got, err := p.PinWriter(ctx, a)
		if (err != nil) != test.wantErr || test.wantErr && got.Registration.Attempt != 0 {
			t.Fatalf("%s: registration %v, error %v", test.name, got.Registration.Attempt, err)
		}
		if !test.grant && errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_UNAUTHORIZED {
			t.Fatalf("%s: source error disclosed: %v", test.name, err)
		}
		if test.grant && test.missing && errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_NOT_FOUND {
			t.Fatalf("%s: missing source did not reach ancestry verification: %v", test.name, err)
		}
		if !test.wantErr {
			if got.Registration.Transaction != x.id.Transaction || got.Registration.Attempt != ticket.Attempt {
				t.Fatalf("%s: wrong registration", test.name)
			}
			_, historical, err := c.p.s.AtRecord(ctx, c.historical)
			if err != nil {
				t.Fatal(err)
			}
			base := c.base.Pointer.Snapshot
			roots := got.Registration.Roots.Copy()
			keys := make([]model.ObjectKey, 0, len(roots))
			for _, r := range roots {
				keys = append(keys, model.NewObjectKey(r.Location, r.Digest))
			}
			reads := []model.TableID{c.id(ccOrders), c.id(ccItems)}
			slices.SortFunc(reads, model.TableID.Compare)
			sets := got.Registration.Dependencies
			if len(keys) != 2 || !slices.Contains(keys, historical) || !slices.Contains(keys, model.NewObjectKey(base.Location, base.Digest)) ||
				!slices.Equal(sets.Reads.Copy(), reads) || !slices.Equal(sets.Writes.Copy(), []model.TableID{c.id(ccOrders)}) {
				t.Fatalf("%s: registration lost a protected version or treated a constraint peer as a target", test.name)
			}
			basis := catalog.WriterPlanBasis{Base: c.snapshotRef(p.Base()), Plan: p.Execution()}
			w := catalog.WriterCommand{Command: cmd, Identity: x.id, Registration: got.Registration}
			noRoot, badGraph, badBase := basis, basis, basis
			noRoot.Plan.RestoreRoots = immutable.NewSlice([]model.SnapshotID{})
			badGraph.Plan.ConstraintGraph[0] ^= 1
			badBase.Base = c.snapshotRef(p.Base())
			badBase.Base.Sequence++
			for _, test := range []struct {
				name    string
				basis   catalog.WriterPlanBasis
				wantErr bool
			}{
				{"Success: original plan and retained root", basis, false},
				{"Error: recorded historical root omitted", noRoot, true},
				{"Error: substituted constraint graph", badGraph, true},
				{"Error: different expected snapshot sequence", badBase, true},
			} {
				mark := len(c.e.fb.events())
				digest, err := c.p.s.CheckWriterPlan(ctx, w, test.basis)
				if (err != nil) != test.wantErr || err == nil && digest != x.id.Digest || err != nil && digest != (model.Digest{}) || cwReadsOnly(c.e.fb.events()[mark:]) != nil {
					t.Fatalf("%s: wrong plan observation or mutation: %v", test.name, err)
				}
			}
			if err := c.p.s.Release(ctx, catalog.ReleaseArgs{Registration: got.Registration, Cause: errors.New("fixture ends before restore staging")}); err != nil {
				t.Fatal(err)
			}
		}
		if err := c.p.s.ReleaseReservation(ctx, ticket); err != nil {
			t.Fatal(err)
		}
	}
}
