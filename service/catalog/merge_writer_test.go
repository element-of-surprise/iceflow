package catalog_test

import (
	"testing"
	"time"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/integrity"
	"github.com/element-of-surprise/iceflow/service/model"
)

// TestMergeWriter requires the exact source, stable target key and independently granted read/write sets.
// Substituting either the source or the key must prevent using the reservation with the original plan.
func TestMergeWriter(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name, change     string
		planErr, wantErr bool
	}{
		{"Success: exact key, principal, target and base", "", false, false},
		{"Error: legacy request with no explicit key", "legacy", true, true},
		{"Error: undeclared scan cannot become a local MERGE source", "scan", true, true},
		{"Error: declared MERGE source absent from base", "foreign-scan", true, true},
		{"Error: declared source differs from scanned table", "wrong-read", true, true},
		{"Error: limited target scan cannot choose an arbitrary source subset", "limited-scan", true, true},
		{"Error: missing definition", "missing", true, true},
		{"Error: selected key is deferrable", "deferred", true, true},
		{"Error: READ without WRITE", "read-only", false, true},
		{"Error: changed only the target key ID", "substitute", false, true},
		{"Error: target WRITE cannot grant peer READ", "deny-peer", false, true},
		{"Error: substitute a target scan after planning a peer scan", "substitute-peer", false, true},
		{"Error: catalog head advanced", "advance", false, true},
	} {
		e := newGGEnv(t, ggOptions{})
		caller := newTestPrincipal()
		base := ggTable(e, e.tables.Items)
		grant := pb.TablePermission_TABLE_PERMISSION_READ_WRITE
		if test.change == "read-only" {
			grant = pb.TablePermission_TABLE_PERMISSION_READ
		}
		base.Acl = []*pb.Grant{{Principal: testPBPrincipal(caller), Permission: grant}}
		k := ckPK("00000000-0000-4000-8000-000000000057", "key", 1)
		u := ckUnique("00000000-0000-4000-8000-000000000058", "other", test.change == "deferred", 1)
		base.Constraints = []*pb.Constraint{k, u}
		now := e.fb.clock.Now()
		paired := test.change == "deny-peer" || test.change == "substitute-peer"
		peer := ggTable(e, e.tables.OrdersV2)
		tables := []*storage.CatalogTable{base}
		if paired {
			peer.Acl = nil
			if test.change == "substitute-peer" {
				peer.Acl = []*pb.Grant{{Principal: testPBPrincipal(caller), Permission: pb.TablePermission_TABLE_PERMISSION_READ}}
			}
			tables = append(tables, peer)
		}
		ptr := e.publish(now, tables...)
		e.fb.seed(ptr.Rel, ptr.Raw)
		e.access.use(ckAccess(t, e.access))
		c := ccCase{t: t, e: e.rcEnv, p: e.open(), principal: caller}
		ctx := auth.WithPrincipal(t.Context(), caller)
		cred := e.access.credential(caller)
		name := model.NewTableName(base.Table.Namespace, base.Table.Name)
		src, dst := codecColumn(1), codecColumn(1)
		src.GetColumn().Binding, dst.GetColumn().Binding = "source", "target"
		m := &pb.Merge{Table: ccIdent(name), TargetKey: &pb.ConstraintReference{ConstraintId: k.Id, TableUuid: e.tables.Items.TableID.String()},
			Predicate: codecCall(pb.Function_FUNCTION_EQUAL, src, dst),
			Source: &pb.DataSource{Source: &pb.DataSource_Rows{Rows: &pb.Batch{Schema: &pb.ResultSchema{
				Columns: []*pb.ResultColumn{{Label: "id", Type: codecZero().GetLiteral().Type}}}}}},
			When: []*pb.MergeWhen{{Match: pb.MatchKind_MATCH_KIND_MATCHED, Action: &pb.MergeWhen_Delete{Delete: &pb.Null{}}}}}
		var reads []model.TableName
		switch test.change {
		case "scan", "foreign-scan", "wrong-read", "limited-scan", "deny-peer", "substitute-peer":
			source := name
			if paired {
				source = model.NewTableName(peer.Table.Namespace, peer.Table.Name)
			}
			if test.change == "foreign-scan" {
				source = model.NewTableName(name.Namespace(), "other")
			}
			m.Source = &pb.DataSource{Source: &pb.DataSource_Query{Query: &pb.QueryPlan{
				Select: []*pb.Projection{{Label: "id", Expression: src}},
				From:   &pb.Relation{Source: &pb.Relation_Table{Table: &pb.Scan{Table: ccIdent(source)}}},
			}}}
			if test.change != "scan" {
				reads = []model.TableName{source}
			}
			if test.change == "wrong-read" {
				reads[0] = model.NewTableName(name.Namespace(), "other")
			}
			if test.change == "limited-scan" {
				n := uint64(1)
				m.Source.GetQuery().Limit = &n
			}
		case "legacy":
			m.TargetKey = nil
		case "missing":
			m.TargetKey.ConstraintId = fixtureUUID(999)
		case "deferred":
			m.TargetKey.ConstraintId = u.Id
		}
		cmd := c.executeSets(reads, []model.TableName{name}, &pb.Operation{Operation: &pb.Operation_Merge{Merge: m}})
		command := cmd.Command()
		plan, err := integrity.PlanMerge(ctx, integrity.MergePlanArgs{Store: c.p.s, Request: command.Request(),
			Credential: cred, Limits: integrity.UpdateRuleLimits{Tables: len(tables), Definitions: 2}})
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
		if test.change == "substitute" || test.change == "substitute-peer" {
			wire := command.Request().Wire()
			if paired {
				wire.ReadSet[0] = ccIdent(name)
				wire.Operations[0].GetMerge().Source.GetQuery().From.GetTable().Table = ccIdent(name)
			} else {
				wire.Operations[0].GetMerge().TargetKey.ConstraintId = u.Id
			}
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
			t.Fatal(err)
		}
		w, err := plan.AdmitWriter(ctx, integrity.WriterPinArgs{Identity: x.id, Reservation: ticket, Credential: cred, Deadline: now.Add(3 * time.Minute)})
		checkGrant := test.change == "read-only" || test.change == "deny-peer"
		if (err != nil) != test.wantErr || (w == nil) != test.wantErr || checkGrant && fakeTypeOf(err) != errors.TypeUnauthorized {
			t.Fatalf("%s: admission: %v", test.name, err)
		}
		if w != nil {
			reg := w.Pinned().Registration
			d := reg.Dependencies
			if reg.Transaction != x.id.Transaction || reg.Attempt != ticket.Attempt || d.Reads.Len() != 1 || d.Writes.Len() != 1 ||
				d.Reads.Get(0) != e.tables.Items.TableID || d.Writes.Get(0) != e.tables.Items.TableID {
				t.Fatal("MERGE writer registration has wrong dependencies")
			}
			if err := c.p.s.Release(ctx, catalog.ReleaseArgs{Registration: reg, Cause: errors.New("MERGE fixture ends")}); err != nil {
				t.Fatal(err)
			}
		}
		if err := c.p.s.ReleaseReservation(ctx, ticket); err != nil {
			t.Fatal(err)
		}
	}
}
