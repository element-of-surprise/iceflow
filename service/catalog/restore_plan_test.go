package catalog_test

import (
	"slices"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/integrity"
	"github.com/element-of-surprise/iceflow/service/model"
)

// TestPlanRestore checks a prospective execution plan against the fixture's independent commitments. A
// nonexistent source can be proposed, not admitted by planning; a foreign credential cannot read the catalog.
func TestPlanRestore(t *testing.T) {
	t.Parallel()
	c := newCKCase(t, ckKeyed)
	ctx := auth.WithPrincipal(t.Context(), c.principal)
	writes := []model.TableName{ccItems, ccOrders}
	unknown := model.SnapshotID{42}
	command := c.execute(writes, ckRestore(ccOrders, unknown, c.id(ccOrders)), ckRestore(ccItems, c.base.Snapshot.GetID(), c.id(ccItems)))
	cmd := command.Command()
	a := integrity.RestorePlanArgs{Store: c.p.s, Request: cmd.Request(), Credential: c.e.access.credential(c.principal),
		Limits: integrity.UpdateRuleLimits{Tables: 2, Definitions: 2}, Participants: 2}
	bad := a
	bad.Credential = c.e.access.credential(newTestPrincipal())
	mark := len(c.e.fb.events())
	if got, err := integrity.PlanRestore(ctx, bad); got != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_UNAUTHORIZED || len(c.e.fb.events()) != mark {
		t.Fatalf("foreign credential reached catalog: %v", err)
	}
	plan, err := integrity.PlanRestore(ctx, a)
	if err != nil {
		t.Fatal(err)
	}
	got := plan.Execution()
	want := ckStates(t, c.base.Snapshot.GetTables())
	ids := []model.TableID{c.id(ccItems), c.id(ccOrders)}
	slices.SortFunc(ids, model.TableID.Compare)
	if plan.Base().Pointer.Snapshot != c.base.Pointer.Snapshot || got.ConstraintGraph != ckDigest(t, want.graph) ||
		!slices.Equal(got.Sets.Reads.Copy(), ids) || !slices.Equal(got.Sets.Writes.Copy(), ids) || !slices.Equal(got.RestoreRoots.Copy(), []model.SnapshotID{unknown}) {
		t.Fatal("wrong planning base, participants, historical roots or constraint graph")
	}
	for _, name := range writes {
		id, ok := got.Bindings.Get(name)
		def, found := got.Sets.Definitions.Get(id)
		if !ok || !found || id != c.id(name) || def != want.sets[id] {
			t.Fatalf("wrong definition commitment for %v", name)
		}
	}
	single := c.execute([]model.TableName{ccOrders}, ckRestore(ccOrders, unknown, c.id(ccOrders))).Command()
	for _, test := range []struct {
		name string
		req  model.Request
	}{
		{"Error: scan restore has two writers", a.Request},
		{"Error: sole writer has no index", single.Request()},
	} {
		args := a
		args.Request = test.req
		if p, err := integrity.PlanScanRestore(ctx, args); p != nil || fakeTypeOf(err) != errors.TypeInvalidArgument {
			t.Fatalf("%s: %v", test.name, err)
		}
	}
}
