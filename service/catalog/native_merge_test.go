//go:build iceflow_duckdb_interop && iceflow_iceberg_interop

package catalog_test

import (
	"encoding/hex"
	"strings"
	"testing"
	"time"
	"uuid"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/integrity"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/element-of-surprise/iceflow/service/tableio"
	"github.com/gostdlib/base/values/immutable"
	"github.com/gostdlib/base/values/sizes"
)

// TestProtectedMerge uses a historical two-row Iceberg image after a head change. Source-key success alone
// must not bypass a different local constraint or current READ revocation.
func TestProtectedMerge(t *testing.T) {
	t.Parallel()
	e := newGGEnv(t, ggOptions{epoch: time.Now().UTC()})
	old, current := flatRoots(t, e, true)
	pin := e.cursor(2, old.TableID)
	ctx := auth.WithPrincipal(t.Context(), pin.Principal)
	grant := &pb.Grant{Principal: testPBPrincipal(pin.Principal), Permission: pb.TablePermission_TABLE_PERMISSION_READ}
	table := ggTable(e, old)
	key := ckPK("00000000-0000-4000-8000-000000000057", "row_pk", 1)
	check := codecCheck(86, "upper", codecCall(pb.Function_FUNCTION_LESS, codecColumn(1), cascadeLiteral(10)))
	table.Acl, table.Constraints = []*pb.Grant{grant}, []*pb.Constraint{check, key}
	head := e.publish(e.fb.clock.Now(), table)
	e.fb.seed(head.Rel, head.Raw)
	pin.Snapshot = modelID(t, model.ParseSnapshotID, e.ids[len(e.ids)-1])
	e.access.use(ckAccess(t, e.access))
	p := attachTableResolver(t, e)
	root := ptProtect(t, p, pin, 64, 1)
	defer func() {
		if err := root.Close(ctx); err != nil {
			t.Error(err)
		}
	}()
	view, err := p.s.Current(ctx)
	if err != nil {
		t.Fatal(err)
	}
	entry := ggTable(e, current)
	entry.Acl = []*pb.Grant{grant}
	h := e.publish(e.fb.clock.Now(), entry)
	e.fb.seed(h.Rel, h.Raw)
	n := nativePreviewArgs(t, e, pin, crClient)
	c, err := compile.New(ctx, compile.Limits{Nodes: 16, Depth: 6})
	if err != nil {
		t.Fatal(err)
	}
	cmd := rtQuery(t, pin.Principal, pin.Deadline).Command()
	w := cmd.Request().Wire()
	name := &pb.TableIdentifier{Namespace: old.Namespace, Name: old.Table}
	m := fixtureInlineMerge(old, key.Id)
	b := m.Source.GetRows()
	w.ReadSet, w.Results = nil, nil
	w.WriteSet, w.Operations = []*pb.TableIdentifier{name}, []*pb.Operation{{Operation: &pb.Operation_Merge{Merge: m}}}
	ref := view.Pointer.Snapshot
	a := integrity.MergePreviewArgs{Store: p.s, Tables: n.Tables, Compiler: c, Database: n.Database, Snapshot: pin.Snapshot,
		Record: model.NewObjectKey(ref.Location, ref.Digest), Credential: pin.Credential, Deadline: pin.Deadline, CloseTimeout: time.Second}
	registrations := len(ggRegistry(t, e).Registrations)
	build := integrity.UpdateBuildArgs{Tables: n.Tables, Credential: a.Credential, Deadline: a.Deadline, CloseTimeout: a.CloseTimeout,
		Attempt: model.NewAttemptKey(model.TransactionID(sha([]byte("fixture MERGE"))), 1), SnapshotID: 76543,
		TimestampMS: time.Now().Add(time.Minute).UnixMilli(), Staging: nativeMutationStage(t, 2), FileBytes: 32 * sizes.KiB}
	var checked *integrity.MergePreview
	for _, test := range []struct {
		name       string
		insert     int64
		revoke     bool
		wantErr    bool
		constraint string
	}{
		{"Success: matched delete and unmatched insert on the pinned base", 4, false, false, ""},
		{"Error: duplicate source would choose an arbitrary winner", 2, false, true, key.Id},
		{"Error: new row violates another stored constraint", 10, false, true, check.Id},
		{"Error: revoked current READ before returning historical data", 4, true, true, ""},
	} {
		b.Rows = []*pb.Row{{Values: []*pb.Scalar{cascadeLiteral(2).GetLiteral()}}, {Values: []*pb.Scalar{cascadeLiteral(test.insert).GetLiteral()}}}
		a.Request, err = model.FreezeRequest(ctx, pin.Principal, w)
		if err != nil {
			t.Fatal(err)
		}

		if test.revoke {
			entry.Acl = nil
			next := e.publish(e.fb.clock.Now(), entry)
			e.fb.seed(next.Rel, next.Raw)
		}
		ptr, _ := e.fb.object(currentRel)
		reads := crGets(e)
		got, err := integrity.PreviewIsolatedMerge(ctx, a, integrity.UpdateRuleLimits{Tables: 1, Definitions: 2})
		now, _ := e.fb.object(currentRel)
		if ptr.ETag != now.ETag || len(ggRegistry(t, e).Registrations) != registrations {
			t.Fatalf("%s: catalog changed or read registration leaked", test.name)
		}
		if (err != nil) != test.wantErr || (got == nil) != test.wantErr ||
			test.constraint != "" && (fakeTypeOf(err) != errors.TypeConstraintViolation || errors.Details(err).GetConstraintId() != test.constraint) ||
			test.revoke && (fakeTypeOf(err) != errors.TypeUnauthorized || crGets(e) != reads) {
			t.Errorf("%s: got preview %t, error %v", test.name, got != nil, err)
		} else if !test.wantErr {
			checked = got
			_, out := got.Rows()
			rows := out.Wire().Rows
			if len(rows) != 2 || rows[0].Values[0].GetInteger() != 1 || rows[1].Values[0].GetInteger() != 4 {
				t.Errorf("%s: wrong historical target or candidate %v", test.name, rows)
			}
			child, err := got.BuildReplacement(ctx, build)
			if err != nil || child == nil {
				t.Fatalf("local MERGE replacement: %v", err)
			}
			image, err := tableio.ReadFlatImage(ctx, *child)
			if err != nil {
				t.Fatal(err)
			}
			same, err := image.Batch.SameRowBag(ctx, out)
			now, _ := e.fb.object(currentRel)
			if err != nil || !same || now.ETag != ptr.ETag {
				t.Fatalf("local MERGE changed the pointer or failed row-bag readback: %v", err)
			}
		} else if test.revoke && checked != nil {
			if image, err := checked.BuildReplacement(ctx, build); image != nil || fakeTypeOf(err) != errors.TypeUnauthorized {
				t.Fatalf("revoked READ produced local replacement: %v", err)
			}
		}
	}
}

// TestProtectedMergePeer distinguishes a declared source's historical rows from its current rows and the target's
// own rows. Revoking just the source grant must prevent another preview of the same protected record.
func TestProtectedMergePeer(t *testing.T) {
	t.Parallel()
	e := newGGEnv(t, ggOptions{epoch: time.Now().UTC()})
	base, _ := flatRoots(t, e, true)
	old, current := writeNamedFlatRoots(t, e, flatWriter{binding: e.tables.OrdersV2, dir: t.TempDir(), profile: "restore-shift"})
	pin := e.cursor(2, base.TableID, old.TableID)
	ctx := auth.WithPrincipal(t.Context(), pin.Principal)
	target, peer := ggTable(e, base), ggTable(e, old)
	grant := []*pb.Grant{{Principal: testPBPrincipal(pin.Principal), Permission: pb.TablePermission_TABLE_PERMISSION_READ}}
	target.Acl, peer.Acl = grant, grant
	key := ckPK("00000000-0000-4000-8000-000000000057", "row_pk", 1)
	target.Constraints = []*pb.Constraint{key}
	head := e.publish(e.fb.clock.Now(), target, peer)
	e.fb.seed(head.Rel, head.Raw)
	pin.Snapshot = modelID(t, model.ParseSnapshotID, e.ids[len(e.ids)-1])
	e.access.use(ckAccess(t, e.access))
	p := attachTableResolver(t, e)
	root := ptProtect(t, p, pin, 64, 1)
	defer func() {
		if err := root.Close(ctx); err != nil {
			t.Error(err)
		}
	}()
	view, err := p.s.Current(ctx)
	if err != nil {
		t.Fatal(err)
	}
	n := nativePreviewArgs(t, e, pin, crClient)
	c, err := compile.New(ctx, compile.Limits{Nodes: 32, Depth: 6})
	if err != nil {
		t.Fatal(err)
	}
	source := &pb.TableIdentifier{Namespace: old.Namespace, Name: old.Table}
	m := fixtureInlineMerge(base, key.Id)
	m.Source = &pb.DataSource{Source: &pb.DataSource_Query{Query: &pb.QueryPlan{
		From:   &pb.Relation{Source: &pb.Relation_Table{Table: &pb.Scan{Table: source}}},
		Select: []*pb.Projection{{Expression: codecColumn(1), Label: "id"}},
	}}}
	cmd := rtQuery(t, pin.Principal, pin.Deadline).Command()
	w := cmd.Request().Wire()
	w.ReadSet, w.WriteSet, w.Results = []*pb.TableIdentifier{source}, []*pb.TableIdentifier{m.Table}, nil
	w.Operations = []*pb.Operation{{Operation: &pb.Operation_Merge{Merge: m}}}
	req, err := model.FreezeRequest(ctx, pin.Principal, w)
	if err != nil {
		t.Fatal(err)
	}
	ref := view.Pointer.Snapshot
	a := integrity.MergePreviewArgs{Store: p.s, Tables: n.Tables, Compiler: c, Database: n.Database, Snapshot: pin.Snapshot,
		Request: req, Record: model.NewObjectKey(ref.Location, ref.Digest), Credential: pin.Credential, Deadline: pin.Deadline, CloseTimeout: time.Second}
	peer = ggTable(e, current)
	peer.Acl = grant
	for _, revoked := range []bool{false, true} {
		if revoked {
			peer.Acl = nil
		}
		head = e.publish(e.fb.clock.Now(), target, peer)
		e.fb.seed(head.Rel, head.Raw)
		got, err := integrity.PreviewIsolatedMerge(ctx, a, integrity.UpdateRuleLimits{Tables: 2, Definitions: 1})
		if revoked {
			if got != nil || fakeTypeOf(err) != errors.TypeUnauthorized {
				t.Fatalf("revoked source yielded a preview or wrong refusal: %v", err)
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		_, rows := got.Rows()
		if !rows.Wire().EqualVT(fixtureInlineMerge(base, key.Id, 2).Source.GetRows()) {
			t.Fatal("MERGE did not delete just the historical source key")
		}
		if out, err := got.BuildReplacement(ctx, integrity.UpdateBuildArgs{}); out != nil || fakeTypeOf(err) != errors.TypeUnsupportedOperation {
			t.Fatalf("cross-table preview allowed replacement or returned wrong refusal: %v", err)
		}
	}
}

// fixtureInlineMerge selects one real fixture table by its stable key and replaces matched keys with no rows.
// Each unmatched input inserts its own key.
func fixtureInlineMerge(base testBinding, key string, values ...int64) *pb.Merge {
	col := func(alias string) *pb.Expression {
		v := codecColumn(1)
		v.GetColumn().Binding = alias
		return v
	}
	b := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "id", Type: cascadeLiteral(1).GetLiteral().Type}}}}
	for _, v := range values {
		b.Rows = append(b.Rows, &pb.Row{Values: []*pb.Scalar{cascadeLiteral(v).GetLiteral()}})
	}
	return &pb.Merge{TargetKey: &pb.ConstraintReference{ConstraintId: key, TableUuid: base.TableID.String()},
		Table:     &pb.TableIdentifier{Namespace: base.Namespace, Name: base.Table},
		Predicate: codecCall(pb.Function_FUNCTION_EQUAL, col("source"), col("target")), Source: &pb.DataSource{Source: &pb.DataSource_Rows{Rows: b}},
		When: []*pb.MergeWhen{{Match: pb.MatchKind_MATCH_KIND_MATCHED, Action: &pb.MergeWhen_Delete{Delete: &pb.Null{}}},
			{Match: pb.MatchKind_MATCH_KIND_NOT_MATCHED_BY_TARGET, Action: &pb.MergeWhen_Insert{Insert: &pb.MergeInsert{
				Assignments: []*pb.Assignment{{FieldId: 1, Value: col("source")}}}}}}}
}

// TestMergePointer reopens a cold native table after an installed, dropped or late-fenced MERGE pointer send.
// Cold reads check full typed rows, including a non-key insert assignment on an evolved schema.
// A LIMIT 0 peer scan still requires fresh source READ; when authorized it runs the unmatched-by-source action.
// The grouped self scan ranks by count, breaks ties by ID, and matches on the selected count rather than the ID.
// Another grouped scan orders by minimum presence, breaks ties by descending ID, and matches on the paged ID.
// An ungrouped self scan can project the original ID while ordering only by its integer fallback and nullness.
func TestMergePointer(t *testing.T) {
	t.Parallel()
	for _, mode := range []restoreFixtureMode{restoreInstalled, restoreDropped, restoreFenced} {
		runMergePointer(t, mode, "keys")
		runMergePointer(t, mode, "assigned")
		runMergePointer(t, mode, "projection")
		runMergePointer(t, mode, "self-query")
		runMergePointer(t, mode, "self-page")
		runMergePointer(t, mode, "self-group-page")
		runMergePointer(t, mode, "peer-query")
	}

	runMergePointer(t, restoreInstalled, "empty")
	runMergePointer(t, restoreInstalled, "filtered")
	runMergePointer(t, restoreInstalled, "self-fallback-page")
	runMergePointer(t, restoreInstalled, "peer-query-revoked")
	runMergePointer(t, restoreInstalled, "self-group-presence")
	runMergePointer(t, restoreInstalled, "peer-query-zero")
	runMergePointer(t, restoreInstalled, "peer-query-zero-revoked")
	runMergePointer(t, restoreInstalled, "peer-query-advanced")
}

// TestScanMergePointer checks that only the target's index follows the MERGE pointer outcome when the source
// also has an index. Both are built from protected native captures before the fixture installs their descriptors.
func TestScanMergePointer(t *testing.T) {
	t.Parallel()
	for _, mode := range []restoreFixtureMode{restoreInstalled, restoreDropped, restoreFenced} {
		runMergePointer(t, mode, "peer-query-indexed")
	}
	runMergePointer(t, restoreInstalled, "peer-query-indexed-unchanged")
	runMergePointer(t, restoreInstalled, "peer-query-indexed-revoked")
}

// TestIndexedMergePointer checks that the target's rebuilt key and native rows resolve together, including
// an empty snapshot with a zero-run manifest. A distinct indexed source stays read-only and needs fresh READ.
func TestIndexedMergePointer(t *testing.T) {
	t.Parallel()
	for _, mode := range []restoreFixtureMode{restoreInstalled, restoreDropped, restoreFenced} {
		runMergePointer(t, mode, "peer-query-indexed-rebuild")
		runMergePointer(t, mode, "inline-indexed-empty")
	}
	runMergePointer(t, restoreInstalled, "peer-query-indexed-rebuild-revoked")
}

// runMergePointer exercises the ordinary writer, stored payload confirmation, delayed receipt, Prepare and
// interrupted Commit path with an independently created historical native table.
func runMergePointer(t *testing.T, mode restoreFixtureMode, profile string) {
	t.Helper()
	e := newGGEnv(t, ggOptions{epoch: time.Now().UTC()})
	var base testBinding
	if profile == "assigned" {
		_, base = writeNamedFlatRoots(t, e, flatWriter{binding: e.tables.Items, dir: t.TempDir(), profile: "evolved-restore"})
	} else {
		base, _ = flatRoots(t, e, true)
	}
	caller := newTestPrincipal()
	table := ggTable(e, base)
	key := ckPK("00000000-0000-4000-8000-000000000057", "row_pk", 1)
	table.Acl = []*pb.Grant{{Principal: testPBPrincipal(caller), Permission: pb.TablePermission_TABLE_PERMISSION_READ_WRITE}}
	table.Constraints = []*pb.Constraint{key}
	now := e.fb.clock.Now()
	tables := []*storage.CatalogTable{table}
	paired := strings.HasPrefix(profile, "peer-query")
	emptyIndex := profile == "inline-indexed-empty"
	indexed := strings.HasPrefix(profile, "peer-query-indexed") || emptyIndex
	rebuild := strings.HasPrefix(profile, "peer-query-indexed-rebuild") || emptyIndex
	if emptyIndex {
		e.control.policy.Acquisitions = 128
	}
	var peer, nextPeer testBinding
	if paired {
		// Each protected source scan consumes additional single-use lease IDs during build and both validations.
		// Set the client registry size before attaching any process; do not recycle IDs or retry failed calls.
		e.control.policy.Acquisitions = 128
		peer, nextPeer = writeNamedFlatRoots(t, e, flatWriter{binding: e.tables.OrdersV2, dir: t.TempDir(), profile: "restore-shift"})
		source := ggTable(e, peer)
		source.Acl = []*pb.Grant{{Principal: testPBPrincipal(caller), Permission: pb.TablePermission_TABLE_PERMISSION_READ}}
		if indexed {
			source.Constraints = []*pb.Constraint{ckUnique("00000000-0000-4000-8000-000000000058", "source_key", false, 1)}
		}
		tables = append(tables, source)
	}
	h := e.publish(now, tables...)
	e.fb.seed(h.Rel, h.Raw)
	e.access.use(ckAccess(t, e.access))
	c := ccCase{t: t, e: e.rcEnv, p: attachTableResolver(t, e), principal: caller}
	var oldIndex []model.ObjectRef
	if indexed {
		for _, tb := range tables {
			refs := seedRewriteIndex(t, e, &c, tb)
			if tb == table {
				oldIndex = refs
			}
		}
		h = e.publish(now, tables...)
		e.fb.seed(h.Rel, h.Raw)
	}
	ctx := auth.WithPrincipal(t.Context(), caller)
	cred := e.access.credential(caller)
	name := model.NewTableName(base.Namespace, base.Table)
	m := fixtureInlineMerge(base, key.Id, 1, 3, 99)
	src := codecColumn(1)
	src.GetColumn().Binding = "source"
	m.When[1].Condition = codecCall(pb.Function_FUNCTION_LESS, src, cascadeLiteral(10))
	if profile == "assigned" {
		b := m.Source.GetRows()
		b.Schema = mergeAssignedBatch(0, 0).Schema
		for _, row := range b.Rows {
			row.Values = append(row.Values, cascadeLiteral(77).GetLiteral())
		}
		insert := m.When[1].GetInsert()
		insert.Assignments = append(insert.Assignments, &pb.Assignment{FieldId: 2, Value: src.CloneVT()})
		m.When = append(m.When, &pb.MergeWhen{Match: pb.MatchKind_MATCH_KIND_NOT_MATCHED_BY_SOURCE, Action: &pb.MergeWhen_Update{
			Update: &pb.MergeUpdate{Assignments: []*pb.Assignment{{FieldId: 2, Value: cascadeLiteral(-7)}}}}})
	}
	if profile == "empty" || emptyIndex {
		m.Source.GetRows().Rows = nil
		m.When = []*pb.MergeWhen{{Match: pb.MatchKind_MATCH_KIND_NOT_MATCHED_BY_SOURCE, Action: &pb.MergeWhen_Delete{Delete: &pb.Null{}}}}
	}
	if profile == "projection" || profile == "filtered" {
		q := &pb.QueryPlan{Select: []*pb.Projection{{Label: "id", Expression: cascadeLiteral(3)}}}
		if profile == "filtered" {
			q.Filter = codecCall(pb.Function_FUNCTION_EQUAL, cascadeLiteral(1), cascadeLiteral(2))
		}
		m.Source = &pb.DataSource{Source: &pb.DataSource_Query{Query: q}}
		m.When = append(m.When, &pb.MergeWhen{Match: pb.MatchKind_MATCH_KIND_NOT_MATCHED_BY_SOURCE, Action: &pb.MergeWhen_Delete{Delete: &pb.Null{}}})
	}
	var reads []model.TableName
	groupPresence := profile == "self-group-presence"
	groupPage := profile == "self-group-page" || groupPresence
	fallbackPage := profile == "self-fallback-page"
	selfPage := profile == "self-page" || fallbackPage
	if profile == "self-query" || selfPage || groupPage || paired {
		reads = []model.TableName{name}
		if paired {
			reads[0] = model.NewTableName(peer.Namespace, peer.Table)
		}
		q := &pb.QueryPlan{From: &pb.Relation{Source: &pb.Relation_Table{Table: &pb.Scan{Table: ccIdent(reads[0])}}},
			Select: []*pb.Projection{{Label: "id", Expression: codecColumn(1)}},
			Filter: codecCall(pb.Function_FUNCTION_EQUAL, codecColumn(1), cascadeLiteral(2))}
		if paired {
			q.Filter = nil
		}
		if selfPage || groupPage {
			q.Filter, q.Limit, q.Offset = nil, new(uint64(1)), 1
			q.OrderBy = []*pb.Ordering{{Expression: codecColumn(1), Direction: pb.Direction_DIRECTION_ASCENDING, Nulls: pb.NullOrder_NULL_ORDER_LAST}}
			if fallbackPage {
				q.OrderBy[0].Expression = codecCall(pb.Function_FUNCTION_COALESCE, codecColumn(1), cascadeLiteral(1))
				q.OrderBy = append(q.OrderBy, &pb.Ordering{Expression: codecCall(pb.Function_FUNCTION_IS_NOT_NULL, codecColumn(1)),
					Direction: pb.Direction_DIRECTION_DESCENDING, Nulls: pb.NullOrder_NULL_ORDER_LAST})
			}
			if groupPage {
				q.GroupBy = []*pb.Expression{codecColumn(1)}
				rank := codecCall(pb.Function_FUNCTION_COUNT)
				if groupPresence {
					rank = codecCall(pb.Function_FUNCTION_IS_NOT_NULL, codecCall(pb.Function_FUNCTION_MIN, codecColumn(1)))
					q.OrderBy[0].Direction = pb.Direction_DIRECTION_DESCENDING
				} else {
					q.Select[0].Expression = rank.CloneVT()
				}
				q.OrderBy = append([]*pb.Ordering{{Expression: rank, Direction: pb.Direction_DIRECTION_DESCENDING,
					Nulls: pb.NullOrder_NULL_ORDER_LAST}}, q.OrderBy...)
			}
		}
		if profile == "peer-query-indexed-unchanged" {
			q.Filter = codecCall(pb.Function_FUNCTION_EQUAL, cascadeLiteral(1), cascadeLiteral(2))
		}
		if strings.HasPrefix(profile, "peer-query-zero") {
			q.Limit, q.Offset = new(uint64), 1
			m.When = []*pb.MergeWhen{{Match: pb.MatchKind_MATCH_KIND_NOT_MATCHED_BY_SOURCE, Action: &pb.MergeWhen_Delete{Delete: &pb.Null{}}}}
		}
		m.Source = &pb.DataSource{Source: &pb.DataSource_Query{Query: q}}
	}
	cmd := c.executeSets(reads, []model.TableName{name}, &pb.Operation{Operation: &pb.Operation_Merge{Merge: m}})
	command := cmd.Command()
	args := integrity.MergePlanArgs{Store: c.p.s, Request: command.Request(), Credential: cred, Limits: integrity.UpdateRuleLimits{Tables: len(tables), Definitions: 1}}
	planner := integrity.PlanMerge
	if indexed {
		args.Limits.Definitions++
		if got, err := planner(ctx, args); got != nil || fakeTypeOf(err) != errors.TypeUnsupportedOperation {
			t.Fatal("ordinary MERGE writer accepted an indexed target", err)
		}
		planner = integrity.PlanScanMerge
	}
	plan, err := planner(ctx, args)
	if err != nil {
		t.Fatal(err)
	}
	x := pcTx{t: t, e: c.e, p: c.p, principal: caller, cmd: cmd}
	x.identify(now)
	ticket, err := c.p.s.Reserve(ctx, catalog.ReserveArgs{Identity: x.id, Command: cmd, Credential: cred, Deadline: now.Add(4 * time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	w, err := plan.AdmitWriter(ctx, integrity.WriterPinArgs{Identity: x.id, Reservation: ticket, Credential: cred, Deadline: now.Add(3 * time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	deadline := now.Add(time.Minute)
	n := nativePreviewArgs(t, e, catalog.PinArgs{Credential: cred, Deadline: deadline}, crClient)
	compiler, err := compile.New(ctx, compile.Limits{Nodes: 16, Depth: 6})
	if err != nil {
		t.Fatal(err)
	}
	a := integrity.MergeRead{MaintenanceRead: integrity.MaintenanceRead{Tables: n.Tables, Credential: cred, Deadline: deadline,
		CloseTimeout: time.Second}, Compiler: compiler, Database: n.Database}
	build, err := w.Build(ctx, a, integrity.MergeStaging{SnapshotID: 76543, TimestampMS: now.Add(time.Hour).UnixMilli(),
		Scope: nativeMutationStage(t, 2), FileBytes: 32 * sizes.KiB})
	if profile == "peer-query-indexed-unchanged" {
		if err != nil || build != nil {
			t.Fatal("unchanged MERGE produced an overwrite or failed", err)
		}
		view, err := c.p.s.Current(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if view.Pointer != w.Pinned().View.Pointer {
			t.Fatal("unchanged MERGE advanced the indexed head")
		}
		return
	}
	if err != nil || build == nil {
		t.Fatalf("registered MERGE build: %v", err)
	}
	validate := build.Validate
	var rebuilt model.IndexRef
	var indexFiles []catalog.IndexPayload
	if rebuild {
		validate = build.ValidateIndexed
		idx, err := build.DeclareIndexed(ctx, a, integrity.RewriteIndexArgs{Constraint: key.Id, ManifestID: uuid.New(), RunID: uuid.New(),
			Rows: 2, Keys: 2, KeyBytes: 16, ManifestBytes: sizes.KiB * 4, RunBuffer: make([]byte, sizes.KiB*8)}, sizes.MiB)
		if err != nil {
			t.Fatal("indexed MERGE declarations", err)
		}
		var m storage.IndexManifestRecord
		if m.UnmarshalVT(idx.Manifest) != nil || m.GetSnapshotId() != 76543 {
			t.Fatal("index did not bind the new MERGE snapshot")
		}
		if emptyIndex {
			if len(m.Runs) != 0 || len(idx.Files()) != 1 || idx.Run != (model.ObjectRef{}) {
				t.Fatal("delete-all MERGE retained an old run or emitted an empty SSTable")
			}
		} else if len(m.Runs) != 1 || m.Runs[0].Entries != 1 || hex.EncodeToString(m.Runs[0].MinimumKey) != "01030000000000000002" ||
			hex.EncodeToString(m.Runs[0].MaximumKey) != "01030000000000000002" {
			t.Fatal("rebuilt MERGE index still contains the deleted target key")
		} else {
			checkNativeIndexCount(t, idx.RunBytes, 2, 1)
		}
		rebuilt = idx.Index
		indexFiles = idx.Files()
		for _, f := range indexFiles {
			rel, err := genesisRel(e.genesis.Scope, f.Ref.Location)
			if err != nil {
				t.Fatal(err)
			}
			e.fb.seed(rel, f.Bytes)
		}
	} else if err := build.DeclareOutputs(ctx, cred, sizes.MiB); err != nil {
		t.Fatal(err)
	}
	if err := build.DeclareOutputs(ctx, cred, sizes.MiB); fakeTypeOf(err) != errors.TypePreconditionFailed {
		t.Fatalf("replayed declarations: %v", err)
	}
	if v, err := validate(ctx, a, sizes.MiB); v != nil || err == nil {
		t.Fatal("declared but absent MERGE files produced a receipt")
	}
	for _, f := range build.Files() {
		rel, err := genesisRel(e.genesis.Scope, f.Object.Ref.Location)
		if err != nil {
			t.Fatal(err)
		}
		e.fb.seed(rel, f.Bytes)
		f.Bytes[0] ^= 1
	}
	if strings.HasSuffix(profile, "-revoked") || profile == "peer-query-advanced" {
		wantErr := errors.TypePreconditionFailed
		source := ggTable(e, nextPeer)
		source.Acl = tables[1].Acl
		if strings.HasSuffix(profile, "-revoked") {
			source = tables[1].CloneVT()
			source.Acl = nil
			wantErr = errors.TypeUnauthorized
		}
		advanced := e.publish(e.fb.clock.Now(), table, source)
		e.fb.seed(advanced.Rel, advanced.Raw)
		if v, err := validate(ctx, a, sizes.MiB); v != nil || fakeTypeOf(err) != wantErr {
			t.Fatalf("%s: changed source yielded a receipt or wrong refusal: %v", profile, err)
		}
		return
	}
	v, err := validate(ctx, a, sizes.MiB)
	if err != nil {
		t.Fatal(err)
	}
	var receipt storage.ValidationRecord
	reg := w.Pinned().Registration
	if err := receipt.UnmarshalVT(v.Receipt); err != nil || receipt.Mode != storage.ValidationMode_VALIDATION_MODE_DATA ||
		receipt.TransactionId != string(reg.Transaction) || receipt.AttemptId != uint64(reg.Attempt) ||
		len(receipt.ValidatedTables) != 1 || receipt.ValidatedTables[0].TableUuid != base.TableID.String() ||
		receipt.ValidatedTables[0].Before.GetConstraintsSha256() == "" ||
		receipt.ValidatedTables[0].After.GetConstraintsSha256() != receipt.ValidatedTables[0].Before.GetConstraintsSha256() ||
		receipt.BaseTableStateSha256 == receipt.FinalTableStateSha256 {
		t.Fatalf("MERGE receipt lost its registered attempt, target key set or changed table state: %v", err)
	}
	x.pinned, x.ticket = w.Pinned(), ticket
	if paired {
		targetID := &storage.TableID{TableUuid: base.TableID.String(), Table: ccIdent(name)}
		sourceID := &storage.TableID{TableUuid: peer.TableID.String(), Table: ccIdent(reads[0])}
		want := []*storage.TableID{targetID, sourceID}
		if peer.TableID.Compare(base.TableID) < 0 {
			want[0], want[1] = want[1], want[0]
		}
		if len(receipt.EffectiveReads) != 2 || !receipt.EffectiveReads[0].EqualVT(want[0]) || !receipt.EffectiveReads[1].EqualVT(want[1]) ||
			len(receipt.EffectiveWrites) != 1 || !receipt.EffectiveWrites[0].EqualVT(targetID) {
			t.Fatal("paired-source receipt changed its read dependencies or granted an extra write")
		}
	}
	probe := prepareProbe{receiptProbe{v.InventoryRef, v.Inventory, v.Receipt, v.ConfirmStored}, v.PrepareStored,
		func() { v.Inventory[0] ^= 1; v.Receipt[0] ^= 1 }}
	pp := x.prepareDelayed(ctx, cred, probe)
	ptr := x.resolvePointerFault(ctx, pp, mode)
	cold := attachTableResolver(t, e)
	view, err := cold.s.Current(ctx)
	if err != nil || view.Pointer != ptr {
		t.Fatalf("unexpected cold MERGE pointer: %v", err)
	}
	tb, ok := view.Snapshot.GetTables().Get(name)
	if !ok || tb.GetConstraints().Len() != 1 || tb.GetConstraints().Get(0).ID() != key.Id {
		t.Fatal("target or stored key missing after MERGE pointer fault")
	}
	if indexed {
		old := table.ConstraintIndexes[0]
		indexes := tb.GetIndexes()
		if mode == restoreInstalled && rebuild {
			if indexes.Len() != 1 || indexes.Get(0).ConstraintID != key.Id ||
				indexes.Get(0).Manifest.Location != rebuilt.Manifest.Location || indexes.Get(0).Manifest.Digest != rebuilt.Manifest.Digest {
				t.Fatal("resolved MERGE did not install its rebuilt PK")
			}
		} else if mode == restoreInstalled && indexes.Len() != 0 || mode != restoreInstalled && (indexes.Len() != 1 ||
			indexes.Get(0).Manifest.Location != old.ManifestLocation || codecHex(indexes.Get(0).Manifest.Digest) != old.ManifestSha256) {
			t.Fatal("MERGE target descriptor does not match the resolved row head")
		}
		if receipt.ValidatedTables[0].Before.IndexDescriptorsSha256 == receipt.ValidatedTables[0].After.IndexDescriptorsSha256 {
			t.Fatal("MERGE validation did not bind target descriptor removal")
		}
	}
	deadline = e.fb.clock.Now().Add(time.Minute)
	reader := nativePreviewArgs(t, e, catalog.PinArgs{Credential: cred, Deadline: deadline}, "cold-merge")
	data, err := reader.Tables.ReadFlatTable(ctx, cold.s, tableio.MetadataRead{Table: tb, Snapshot: ptr.SnapshotID,
		Record: model.NewObjectKey(ptr.Snapshot.Location, ptr.Snapshot.Digest), Credential: cred, Deadline: deadline, CloseTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	first := int64(1)
	if mode == restoreInstalled {
		first = 3
	}
	final := fixtureInlineMerge(base, key.Id, first, 2).Source.GetRows()
	if paired {
		source, ok := view.Snapshot.GetTables().Get(reads[0])
		if !ok || source.GetID() != peer.TableID || source.GetMetadata().Location != peer.Metadata.Location ||
			source.GetMetadata().Digest != peer.Metadata.Digest {
			t.Fatal("MERGE changed its read-only source")
		}
		if indexed {
			idx, old := source.GetIndexes(), tables[1].ConstraintIndexes[0]
			if idx.Len() != 1 || idx.Get(0).Manifest.Location != old.ManifestLocation || codecHex(idx.Get(0).Manifest.Digest) != old.ManifestSha256 {
				t.Fatal("MERGE altered the read-only source's descriptor")
			}
		}
		if mode == restoreInstalled {
			final = fixtureInlineMerge(base, key.Id, 2).Source.GetRows()
		}
	}
	if (profile == "self-query" || selfPage) && mode == restoreInstalled {
		final = fixtureInlineMerge(base, key.Id, 1).Source.GetRows()
	}
	if groupPage && mode == restoreInstalled {
		final = fixtureInlineMerge(base, key.Id, 2).Source.GetRows()
	}
	if profile == "projection" && mode == restoreInstalled {
		final = fixtureInlineMerge(base, key.Id, 3).Source.GetRows()
	}
	if (profile == "empty" || profile == "filtered" || profile == "peer-query-zero" || emptyIndex) && mode == restoreInstalled {
		final.Rows = nil
	}
	if profile == "assigned" {
		final = mergeAssignedBatch(2, 91)
		if mode == restoreInstalled {
			final = mergeAssignedBatch(2, -7)
			final.Rows = append(final.Rows, mergeAssignedBatch(1, 1).Rows[0], mergeAssignedBatch(3, 3).Rows[0])
		}
	}
	want, err := model.FreezeBatch(ctx, final)
	if err != nil {
		t.Fatal(err)
	}

	if same, err := data.Batch.SameRowBag(ctx, want); err != nil || !same {
		t.Fatalf("MERGE fault %v: wrong cold data %v: %v", mode, data.Batch.Wire(), err)
	}
	if emptyIndex {
		pin := catalog.PinArgs{Kind: catalog.PinCursor, Snapshot: x.pinned.View.Pointer.SnapshotID, Principal: caller,
			Credential: cred, Sources: immutable.NewSlice([]model.TableID{base.TableID})}
		dir := catalog.OutputDirectory{Table: name, Attempt: model.NewAttemptKey(x.id.Transaction, ticket.Attempt)}
		checkUpdateCollection(t, e, cold, updateCollection{build: build, index: indexFiles, original: append(oldIndex, base.Metadata),
			mode: mode, pin: pin, dir: dir})
	}
}

// mergeAssignedBatch gives the expected two-column shape and a row in evolved stable-ID order.
func mergeAssignedBatch(id, marker int64) *pb.Batch {
	first, second := cascadeLiteral(id).GetLiteral(), cascadeLiteral(marker).GetLiteral()
	return &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "renamed", Type: first.Type}, {Label: "marker", Type: second.Type}}},
		Rows: []*pb.Row{{Values: []*pb.Scalar{first, second}}}}
}
