//go:build iceflow_duckdb_interop && iceflow_iceberg_interop

package catalog_test

import (
	"slices"
	"strings"
	"testing"
	"time"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/index"
	"github.com/element-of-surprise/iceflow/service/integrity"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/tableio"
	"github.com/gostdlib/base/values/immutable"
	"github.com/gostdlib/base/values/sizes"
)

// TestRegisteredPairUpdates checks replay of the exact interleaved command on two protected native images.
// It reopens each local overwrite, distinguishes an identity assignment from no match and checks no new head.
func TestRegisteredPairUpdates(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		from, to int64
		match    bool
	}{{2, 8, true}, {2, 2, true}, {17, 8, false}} {
		checkRegisteredPair(t, pairCase{1, test.from, test.to, [2]bool{true, test.match}, "update"}, restoreOne)
	}
}

// TestPairUpdatePointer recovers a two-writer command after an applied, dropped or late-fenced pointer send.
func TestPairUpdatePointer(t *testing.T) {
	t.Parallel()
	for _, mode := range []restoreFixtureMode{restoreInstalled, restoreDropped, restoreFenced} {
		checkRegisteredPair(t, pairCase{1, 2, 8, [2]bool{true, true}, "update"}, mode)
	}
	checkRegisteredPair(t, pairCase{1, 17, 8, [2]bool{true, false}, "update"}, restoreInstalled)
	checkRegisteredPair(t, pairCase{17, 17, 8, [2]bool{}, "update"}, restoreInstalled)
}

// TestPairDeletePointer checks registered DELETE-only pairs. Repeating the first predicate removes just one row;
// either writer with zero matches keeps its index, and a pair with no matches has nothing to seal.
// Two unconditional DELETEs must publish two empty heads or retain both original indexed heads across recovery.
func TestPairDeletePointer(t *testing.T) {
	t.Parallel()
	for _, mode := range []restoreFixtureMode{restoreInstalled, restoreDropped, restoreFenced} {
		checkRegisteredPair(t, pairCase{1, 17, 0, [2]bool{true, false}, "scan-delete"}, mode)
		checkRegisteredPair(t, pairCase{17, 2, 0, [2]bool{false, true}, "scan-delete"}, mode)
		checkRegisteredPair(t, pairCase{replaced: [2]bool{true, true}, profile: "scan-delete-all"}, mode)
	}
	checkRegisteredPair(t, pairCase{17, 17, 0, [2]bool{}, "scan-delete"}, restoreInstalled)
	checkRegisteredPair(t, pairCase{1, 2, 0, [2]bool{true, true}, "delete"}, restoreInstalled)
}

// TestPairMixedPointer reopens both tables after resolution and recovery of a two-table deletion seal,
// including explicit scan fallback on indexed writers with partial and full deletes.
// An installed pair discards the original metadata heads; an abandoned attempt discards all its native outputs.
func TestPairMixedPointer(t *testing.T) {
	t.Parallel()
	for _, mode := range []restoreFixtureMode{restoreInstalled, restoreDropped, restoreFenced} {
		checkRegisteredPair(t, pairCase{1, 2, 8, [2]bool{true, true}, "mixed"}, mode)
		checkRegisteredPair(t, pairCase{1, 2, 8, [2]bool{true, true}, "scan-mixed"}, mode)
	}
}

// TestScanPairUpdatePointer recovers two independently indexed writers after a scan-mode transaction. Each
// changed head loses its descriptors only on commit; an untouched indexed participant keeps its manifest,
// including when the only match is an identity assignment on the second writer. A recovered sweep must
// retain every winning output and unchanged index; when neither writer matches there is nothing to seal.
// A duplicate on the second writer must refuse the entire build, including the first writer's valid edit.
func TestScanPairUpdatePointer(t *testing.T) {
	t.Parallel()
	for _, mode := range []restoreFixtureMode{restoreInstalled, restoreDropped, restoreFenced} {
		checkRegisteredPair(t, pairCase{1, 2, 8, [2]bool{true, true}, "scan-update"}, mode)
		checkRegisteredPair(t, pairCase{17, 2, 2, [2]bool{false, true}, "scan-update"}, mode)
	}
	checkRegisteredPair(t, pairCase{1, 17, 8, [2]bool{true, false}, "scan-update"}, restoreInstalled)
	checkRegisteredPair(t, pairCase{17, 17, 8, [2]bool{}, "scan-update"}, restoreInstalled)
	checkRegisteredPair(t, pairCase{1, 2, 1, [2]bool{}, "scan-conflict"}, restoreOne)
}

// TestPairQueryAppendPointer recovers a query APPEND from an edited or unmatched writer, including when only
// the indexed destination's head changes and its new row takes the source's non-key fields in reverse order.
// In the reverse direction the first writer appends a row visible only in the second writer's edited image.
// With only reciprocal copies, the return copy must see the newly inserted row or leave neither table changed
// if its projected key violates the first writer's primary key.
// A self copy on the destination must read the key just projected there, which never existed on its peer;
// trying to append it under an existing destination key refuses both images and produces no files.
// Without a cross-table copy, a self scan sees a preceding inline APPEND on its destination, not the peer's UPDATE.
// Two source-free APPENDs can change both tables without claiming to scan either; an offset may suppress one result.
// Interleaved copies observe successive source keys, and a destination edit sees a preceding copy without
// changing the source of the next copy. A collision on the second copy rejects both edits.
// The same query before and after a deleted source key is reinserted must copy only the replacement payload.
// An unfiltered copy into a just-cleared destination takes both edited source rows. Projecting one new key for
// both instead violates the destination PK within that single APPEND, even though no old destination row remains.
// With both writers declared as readers, a reverse copy can read the first copy and append it under a new source key;
// reusing an existing key instead must surface the original source's PK violation, with no files for either table.
// Indexed scans distinguish a newly projected key, an empty projection, a destination PK collision and an
// immediate source PK collision that a later DELETE would otherwise hide. If both the UPDATE and the source
// query miss, both original indexes must survive even when the pointer send is dropped or fenced.
// An unordered one-row aggregate page must read the peer's updated maximum, count and minimum as one tuple.
// An ordered page computes the copied payload from both sort fields after the peer update.
func TestPairQueryAppendPointer(t *testing.T) {
	t.Parallel()
	for _, mode := range []restoreFixtureMode{restoreInstalled, restoreDropped, restoreFenced} {
		checkRegisteredPair(t, pairCase{1, 5, 0, [2]bool{true, true}, "append"}, mode)
		checkRegisteredPair(t, pairCase{1, 5, 0, [2]bool{true, true}, "edited-append"}, mode)
		checkRegisteredPair(t, pairCase{1, 5, 0, [2]bool{true, true}, "scan-append"}, mode)
		checkRegisteredPair(t, pairCase{1, 5, 0, [2]bool{true, true}, "scan-page-append"}, mode)
		checkRegisteredPair(t, pairCase{1, 5, 0, [2]bool{true, true}, "scan-aggregate-append"}, mode)
		checkRegisteredPair(t, pairCase{1, 5, 9, [2]bool{true, true}, "scan-interleaved-append"}, mode)
		checkRegisteredPair(t, pairCase{1, 5, 9, [2]bool{true, true}, "scan-copy-before-edit"}, mode)
		checkRegisteredPair(t, pairCase{1, 5, 9, [2]bool{true, true}, "scan-edit-copy"}, mode)
		checkRegisteredPair(t, pairCase{1, 1, 5, [2]bool{true, true}, "scan-reinsert-copy"}, mode)
		checkRegisteredPair(t, pairCase{1, 0, 0, [2]bool{true, true}, "scan-copy-all"}, mode)
		checkRegisteredPair(t, pairCase{1, 5, 9, [2]bool{true, true}, "scan-copy-back"}, mode)
		checkRegisteredPair(t, pairCase{1, 5, 9, [2]bool{true, true}, "scan-copy-only"}, mode)
		checkRegisteredPair(t, pairCase{1, 5, 9, [2]bool{true, true}, "scan-copy-self"}, mode)
		checkRegisteredPair(t, pairCase{1, 8, 9, [2]bool{true, true}, "scan-local-copy"}, mode)
		checkRegisteredPair(t, pairCase{1, 1, 0, [2]bool{true, false}, "scan-append"}, mode)
		checkRegisteredPair(t, pairCase{17, 17, 0, [2]bool{}, "scan-append"}, mode)
		checkRegisteredPair(t, pairCase{5, 5, 0, [2]bool{true, true}, "scan-insert-select"}, mode)
		checkRegisteredPair(t, pairCase{5, 5, 0, [2]bool{true, true}, "scan-constant-select"}, mode)
		checkRegisteredPair(t, pairCase{5, 5, 0, [2]bool{true, true}, "scan-constant-pair"}, mode)
		checkRegisteredPair(t, pairCase{8, 1, 5, [2]bool{false, true}, "scan-projected-append"}, mode)
		checkRegisteredPair(t, pairCase{1, 5, 0, [2]bool{true, true}, "scan-reverse-append"}, mode)
	}
	checkRegisteredPair(t, pairCase{5, 5, 0, [2]bool{}, "scan-constant-offset"}, restoreInstalled)
	checkRegisteredPair(t, pairCase{5, 5, 0, [2]bool{true, false}, "scan-constant-pair-offset"}, restoreInstalled)
	checkRegisteredPair(t, pairCase{1, 2, 0, [2]bool{}, "scan-append-conflict"}, restoreOne)
	checkRegisteredPair(t, pairCase{1, 0, 9, [2]bool{}, "scan-copy-all-conflict"}, restoreOne)
	checkRegisteredPair(t, pairCase{1, 5, 2, [2]bool{}, "scan-copy-back-conflict"}, restoreOne)
	checkRegisteredPair(t, pairCase{1, 5, 2, [2]bool{}, "scan-copy-only-conflict"}, restoreOne)
	checkRegisteredPair(t, pairCase{1, 5, 8, [2]bool{}, "scan-copy-self-conflict"}, restoreOne)
	checkRegisteredPair(t, pairCase{1, 8, 8, [2]bool{}, "scan-local-copy-conflict"}, restoreOne)
	checkRegisteredPair(t, pairCase{1, 5, 5, [2]bool{}, "scan-interleaved-append-conflict"}, restoreOne)
	checkRegisteredPair(t, pairCase{2, 2, 0, [2]bool{}, "scan-insert-delete-conflict"}, restoreOne)
	checkRegisteredPair(t, pairCase{1, 1, 0, [2]bool{true, false}, "append"}, restoreInstalled)
	checkRegisteredPair(t, pairCase{1, 2, 0, [2]bool{true, false}, "edited-append"}, restoreInstalled)
	checkRegisteredPair(t, pairCase{1, 2, 0, [2]bool{true, false}, "delete-append"}, restoreInstalled)
}

// TestPairInlineAppendPointer checks that interleaved local edits see appended rows, recover both heads or neither,
// retain the winning files across a recovered indexed-pair sweep, and return neither image after a peer PK violation.
func TestPairInlineAppendPointer(t *testing.T) {
	t.Parallel()
	for _, mode := range []restoreFixtureMode{restoreInstalled, restoreDropped, restoreFenced} {
		checkRegisteredPair(t, pairCase{5, 8, 9, [2]bool{true, true}, "scan-inline"}, mode)
	}
	checkRegisteredPair(t, pairCase{5, 8, 9, [2]bool{true, true}, "inline"}, restoreInstalled)
	checkRegisteredPair(t, pairCase{5, 1, 9, [2]bool{}, "scan-inline-conflict"}, restoreOne)
}

// pairInline makes a one-row APPEND with the supplied signed integer value in each named column.
func pairInline(table *pb.TableIdentifier, id int64, labels ...string) *pb.Operation {
	row := &pb.Row{}
	b := &pb.Batch{Schema: &pb.ResultSchema{}, Rows: []*pb.Row{row}}
	for _, label := range labels {
		s := cascadeLiteral(id).GetLiteral()
		b.Schema.Columns = append(b.Schema.Columns, &pb.ResultColumn{Label: label, Type: s.Type})
		row.Values = append(row.Values, s)
	}
	return &pb.Operation{Operation: &pb.Operation_Append{Append: &pb.Append{Table: table,
		Source: &pb.DataSource{Source: &pb.DataSource_Rows{Rows: b}}}}}
}

// pairCase describes the literal predicates and independently expected head changes for the two tables.
type pairCase struct {
	item, from, to int64
	replaced       [2]bool
	profile        string
}

// checkRegisteredPair registers one complete request and independently reopens the table-local build results.
func checkRegisteredPair(t *testing.T, test pairCase, mode restoreFixtureMode) {
	t.Helper()
	e := newGGEnv(t, ggOptions{epoch: time.Now().UTC()})
	fixture := "registered-ordered"
	profile, scan := strings.CutPrefix(test.profile, "scan-")
	if scan {
		fixture = "registered-index-pair"
	}
	ctx, f, wire, seed := cascadeFixtureOn(t, e, fixture)
	a := f.Source
	principal, err := auth.Principal(ctx)
	if err != nil {
		t.Fatal(err)
	}
	items := wire.WriteSet[0]
	orders := &pb.TableIdentifier{Namespace: f.Child.Namespace(), Name: f.Child.Name()}
	wire.WriteSet = []*pb.TableIdentifier{items, orders}
	update := func(table *pb.TableIdentifier, from, to int64) *pb.Operation {
		return &pb.Operation{Operation: &pb.Operation_Update{Update: &pb.Update{Table: table,
			Predicate:   codecCall(pb.Function_FUNCTION_EQUAL, codecColumn(1), cascadeLiteral(from)),
			Assignments: []*pb.Assignment{{FieldId: 1, Value: cascadeLiteral(to)}},
		}}}
	}
	wire.Operations = []*pb.Operation{update(items, test.item, 5), update(orders, test.from, test.to), update(items, 5, 9)}
	planner := integrity.PlanPairUpdates
	ordinary := integrity.PlanPairUpdates
	switch profile {
	case "delete", "delete-all":
		planner = integrity.PlanPairDeletes
		if scan {
			ordinary, planner = integrity.PlanPairDeletes, integrity.PlanScanPairDeletes
		}
		if profile == "delete-all" {
			wire.Operations = []*pb.Operation{
				{Operation: &pb.Operation_Delete{Delete: &pb.Delete{Table: items}}},
				{Operation: &pb.Operation_Delete{Delete: &pb.Delete{Table: orders}}},
			}
			break
		}
		del := func(table *pb.TableIdentifier, key int64) *pb.Operation {
			return &pb.Operation{Operation: &pb.Operation_Delete{Delete: &pb.Delete{Table: table,
				Predicate: codecCall(pb.Function_FUNCTION_EQUAL, codecColumn(1), cascadeLiteral(key))}}}
		}
		wire.Operations = []*pb.Operation{del(items, test.item), del(orders, test.from), del(items, test.item)}
	case "inline", "inline-conflict":
		planner = integrity.PlanPairInlineAppend
		if scan {
			ordinary, planner = integrity.PlanPairInlineAppend, integrity.PlanScanPairInlineAppend
		}
		labels := []string{"id", "parent", "next_id"}
		child := labels[:1]
		if scan {
			child = labels
		}
		wire.Operations = []*pb.Operation{pairInline(items, test.item, labels...), pairInline(orders, test.from, child...),
			update(items, test.item, test.to), {Operation: &pb.Operation_Delete{Delete: &pb.Delete{Table: orders,
				Predicate: codecCall(pb.Function_FUNCTION_EQUAL, codecColumn(1), cascadeLiteral(2))}}}}
	case "update", "conflict":
		if scan {
			planner = integrity.PlanScanPairUpdates
		}
	case "append", "page-append", "aggregate-append", "edited-append", "delete-append", "append-conflict", "insert-select", "constant-select", "constant-offset", "constant-pair", "constant-pair-offset", "insert-delete-conflict", "projected-append", "reverse-append", "interleaved-append", "interleaved-append-conflict", "copy-before-edit", "edit-copy", "reinsert-copy", "copy-all", "copy-all-conflict", "copy-back", "copy-back-conflict", "copy-only", "copy-only-conflict", "copy-self", "copy-self-conflict", "local-copy", "local-copy-conflict":
		planner = integrity.PlanPairQueryAppend
		source, dest := items, orders
		if profile == "reverse-append" {
			source, dest = orders, items
		}
		wire.ReadSet = []*pb.TableIdentifier{source}
		q := &pb.QueryPlan{From: &pb.Relation{Source: &pb.Relation_Table{Table: &pb.Scan{Table: source}}},
			Select: []*pb.Projection{{Label: "id", Expression: codecColumn(1)}},
			Filter: codecCall(pb.Function_FUNCTION_EQUAL, codecColumn(1), cascadeLiteral(test.from))}
		if scan {
			ordinary, planner = integrity.PlanPairQueryAppend, integrity.PlanScanPairQueryAppend
			q.Select = append(q.Select, &pb.Projection{Label: "parent", Expression: codecColumn(2)}, &pb.Projection{Label: "next_id", Expression: codecColumn(3)})
		}
		if profile == "projected-append" || profile == "reinsert-copy" {
			q.Select[0].Expression = cascadeLiteral(test.to)
		}
		if profile == "projected-append" || profile == "reverse-append" {
			q.Select[1].Expression, q.Select[2].Expression = codecColumn(3), codecColumn(2)
		}
		if profile == "aggregate-append" {
			q.Filter, q.Limit = nil, new(uint64(1))
			q.Select[0].Expression = codecCall(pb.Function_FUNCTION_MAX, codecColumn(1))
			q.Select[1].Expression = codecCall(pb.Function_FUNCTION_COUNT)
			q.Select[2].Expression = codecCall(pb.Function_FUNCTION_MIN, codecColumn(1))
		}
		if profile == "page-append" {
			q.Filter, q.Limit = nil, new(uint64(1))
			q.Select[1].Expression = codecCall(pb.Function_FUNCTION_COALESCE, codecColumn(2), codecColumn(1))
			q.Select[2].Expression = codecCall(pb.Function_FUNCTION_ADD, codecColumn(2),
				codecCall(pb.Function_FUNCTION_MULTIPLY, codecColumn(1), codecColumn(1)))
			for _, id := range []int32{2, 1} {
				q.OrderBy = append(q.OrderBy, &pb.Ordering{Expression: codecColumn(id), Direction: pb.Direction_DIRECTION_DESCENDING, Nulls: pb.NullOrder_NULL_ORDER_LAST})
			}
		}
		wire.Operations = []*pb.Operation{update(source, test.item, 5), {Operation: &pb.Operation_Append{Append: &pb.Append{
			Table: dest, Source: &pb.DataSource{Source: &pb.DataSource_Query{Query: q}},
		}}}}
		if strings.HasPrefix(profile, "local-copy") {
			wire.ReadSet = []*pb.TableIdentifier{dest}
			q.From.GetTable().Table = dest
			q.Select[0].Expression = cascadeLiteral(test.to)
			wire.Operations = slices.Insert(wire.Operations, 1, pairInline(dest, test.from, "id", "parent", "next_id"))
		}
		if profile == "copy-all" || profile == "copy-all-conflict" {
			q.Filter = nil
			if profile == "copy-all-conflict" {
				q.Select[0].Expression = cascadeLiteral(test.to)
			}
			clearDest := &pb.Operation{Operation: &pb.Operation_Delete{Delete: &pb.Delete{Table: dest}}}
			wire.Operations = slices.Insert(wire.Operations, 1, clearDest)
		}
		if strings.HasPrefix(profile, "copy-back") || strings.HasPrefix(profile, "copy-only") || strings.HasPrefix(profile, "copy-self") {
			wire.ReadSet = append(wire.ReadSet, dest)
			back := wire.Operations[1].CloneVT()
			back.GetAppend().Table = source
			read := back.GetAppend().GetSource().GetQuery()
			read.From.GetTable().Table = dest
			read.Select[0].Expression = cascadeLiteral(test.to)
			wire.Operations = append(wire.Operations, back)
			if strings.HasPrefix(profile, "copy-self") {
				q.Select[0].Expression = cascadeLiteral(8)
				back.GetAppend().Table = dest
				read.Filter = codecCall(pb.Function_FUNCTION_EQUAL, codecColumn(1), cascadeLiteral(8))
			}
			if strings.HasPrefix(profile, "copy-only") {
				wire.Operations = wire.Operations[1:]
				q.Filter = codecCall(pb.Function_FUNCTION_EQUAL, codecColumn(1), cascadeLiteral(test.item))
				q.Select[0].Expression = cascadeLiteral(test.from)
			}
		}
		if strings.HasPrefix(profile, "interleaved-append") {
			next := wire.Operations[1].CloneVT()
			next.GetAppend().GetSource().GetQuery().Filter = codecCall(pb.Function_FUNCTION_EQUAL, codecColumn(1), cascadeLiteral(test.to))
			wire.Operations = append(wire.Operations, update(source, test.from, test.to), next)
		}
		if profile == "copy-before-edit" {
			first := wire.Operations[1].CloneVT()
			before := first.GetAppend().GetSource().GetQuery()
			before.Filter = codecCall(pb.Function_FUNCTION_EQUAL, codecColumn(1), cascadeLiteral(test.item))
			before.Select[0].Expression = cascadeLiteral(8)
			wire.Operations = append([]*pb.Operation{first}, wire.Operations...)
			wire.Operations = append(wire.Operations, update(source, test.from, test.to))
		}
		if profile == "edit-copy" {
			wire.Operations = append(wire.Operations, update(dest, test.from, test.to), wire.Operations[1].CloneVT())
		}
		if profile == "reinsert-copy" {
			remove := &pb.Delete{Table: source, Predicate: codecCall(pb.Function_FUNCTION_EQUAL, codecColumn(1), cascadeLiteral(test.item))}
			copyRow := wire.Operations[1]
			wire.Operations = []*pb.Operation{{Operation: &pb.Operation_Delete{Delete: remove}}, copyRow,
				pairInline(source, test.item, "id", "parent", "next_id"), copyRow.CloneVT()}
		}
		if profile == "insert-select" || profile == "insert-delete-conflict" {
			wire.Operations[0] = pairInline(items, test.item, "id", "parent", "next_id")
		}
		if strings.HasPrefix(profile, "constant-") {
			seed := wire.Operations[1].CloneVT()
			seed.GetAppend().Table = source
			literals := seed.GetAppend().GetSource().GetQuery()
			literals.From, literals.Filter = nil, nil
			literals.Limit = new(uint64(1))
			if profile == "constant-offset" {
				literals.Offset = 1
			}
			for i, value := range []int64{test.item, 17, 23} {
				literals.Select[i].Expression = cascadeLiteral(value)
			}
			wire.Operations[0] = seed
			if strings.HasPrefix(profile, "constant-pair") {
				wire.ReadSet = nil
				second := seed.CloneVT()
				second.GetAppend().Table = dest
				if profile == "constant-pair-offset" {
					second.GetAppend().GetSource().GetQuery().Offset = 1
				}
				wire.Operations[1] = second
			}
		}
		if profile == "edited-append" || profile == "delete-append" || profile == "insert-delete-conflict" {
			del := &pb.Delete{Table: items, Predicate: codecCall(pb.Function_FUNCTION_EQUAL, codecColumn(1), cascadeLiteral(2))}
			op := &pb.Operation{Operation: &pb.Operation_Delete{Delete: del}}
			if profile == "delete-append" {
				wire.Operations[0] = op
			} else {
				wire.Operations = slices.Insert(wire.Operations, 1, op)
			}
		}
	case "mixed":
		planner = integrity.PlanPairMixed
		if scan {
			ordinary, planner = integrity.PlanPairMixed, integrity.PlanScanPairMixed
		}
		wire.Operations = append(wire.Operations,
			&pb.Operation{Operation: &pb.Operation_Delete{Delete: &pb.Delete{Table: items, Predicate: codecCall(pb.Function_FUNCTION_EQUAL, codecColumn(1), cascadeLiteral(9))}}},
			&pb.Operation{Operation: &pb.Operation_Delete{Delete: &pb.Delete{Table: orders}}})
	default:
		t.Fatal("unknown fixture profile", test.profile)
	}
	a.Request, err = model.FreezeRequest(ctx, principal, wire)
	if err != nil {
		t.Fatal(err)
	}
	cmd, err := model.FreezeExecute(ctx, a.Request)
	if err != nil {
		t.Fatal(err)
	}
	args := integrity.UpdatePlanArgs{Store: a.Store, Request: a.Request, Limits: f.Inventory, Credential: a.Credential}
	if scan {
		if p, err := ordinary(ctx, args); p != nil || fakeTypeOf(err) != errors.TypeUnsupportedOperation {
			t.Fatal("ordinary plan accepted indexed pair", err)
		}
	}
	plan, err := planner(ctx, args)
	if err != nil {
		t.Fatal(err)
	}
	id, err := a.Store.Identify(ctx, catalog.IdentityArgs{Credential: a.Credential, Command: cmd, Deadline: a.Deadline})
	if err != nil {
		t.Fatal(err)
	}
	ticket, err := a.Store.Reserve(ctx, catalog.ReserveArgs{Credential: a.Credential, Identity: id, Command: cmd, Deadline: a.Deadline})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if mode != restoreOne {
			return
		}
		if err := a.Store.ReleaseReservation(ctx, ticket); err != nil {
			t.Error(err)
		}
	}()
	w, err := plan.AdmitWriter(ctx, integrity.WriterPinArgs{Identity: id, Reservation: ticket, Credential: a.Credential, Deadline: a.Deadline})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if mode != restoreOne {
			return
		}
		if err := a.Store.Release(ctx, catalog.ReleaseArgs{Registration: w.Pinned().Registration, Cause: errors.New("fixture stops before staging")}); err != nil {
			t.Error(err)
		}
	}()
	read := integrity.RewriteRead{MaintenanceRead: integrity.MaintenanceRead{Tables: a.Tables, Credential: a.Credential,
		Deadline: a.Deadline, CloseTimeout: a.CloseTimeout}, Compiler: a.Compiler, Database: a.Database}
	got, err := w.Preview(ctx, read)
	stage := integrity.RewriteStaging{SnapshotID: 76543, TimestampMS: time.Now().Add(time.Hour).UnixMilli(),
		Scope: nativeMutationStage(t, 2), FileBytes: 32 * sizes.KiB}
	if strings.HasSuffix(profile, "conflict") {
		wantPK := "00000000-0000-4000-8000-000000000060"
		if profile == "insert-delete-conflict" || profile == "copy-back-conflict" || profile == "copy-only-conflict" {
			wantPK = "00000000-0000-4000-8000-000000000057"
		}
		if got != ([2]model.Batch{}) || fakeTypeOf(err) != errors.TypeConstraintViolation || errors.Details(err).GetConstraintId() != wantPK {
			t.Fatal("duplicate key yielded rows or the wrong constraint", err)
		}
		if files, err := w.BuildFiles(ctx, read, stage); files != nil || fakeTypeOf(err) != errors.TypeConstraintViolation ||
			errors.Details(err).GetConstraintId() != wantPK {
			t.Fatal("partial build or wrong constraint after key violation", err)
		}
		if current, err := a.Store.Current(ctx); err != nil || current.Pointer != w.Pinned().View.Pointer {
			t.Fatal("failed pair changed the catalog", err)
		}
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	second := int64(2)
	if test.replaced[1] {
		second = test.to
	}
	expect := [][]int64{{2, 9}, {1, second, second}}
	wantNull := [2]int{0, 1}
	if scan {
		expect[1], wantNull[1] = []int64{1, second}, 0
	}
	if !test.replaced[0] {
		expect[0] = []int64{1, 2}
	}
	if profile == "delete-all" {
		expect, wantNull = [][]int64{{}, {}}, [2]int{}
	} else if profile == "delete" {
		if test.replaced[0] {
			expect[0] = []int64{2}
		}
		if test.replaced[1] {
			expect[1] = []int64{1}
		}
	} else if profile == "inline" {
		expect = [][]int64{{1, 2, test.to}, {1, test.from}}
	} else if profile == "constant-pair-offset" {
		expect = [][]int64{{1, 2, test.item}, {1, 2}}
	} else if profile == "insert-select" || profile == "constant-select" || profile == "constant-pair" {
		expect = [][]int64{{1, 2, test.item}, {1, 2, test.item}}
		if profile != "insert-select" {
			want := &pb.Row{Values: []*pb.Scalar{cascadeLiteral(test.item).GetLiteral(), cascadeLiteral(17).GetLiteral(), cascadeLiteral(23).GetLiteral()}}
			for _, batch := range got {
				if !slices.ContainsFunc(batch.Wire().Rows, want.EqualVT) {
					t.Fatal("source-free append or subsequent copy lost a projected value")
				}
			}
		}
	} else if profile == "interleaved-append" {
		expect = [][]int64{{2, test.to}, {1, 2, test.from, test.to}}
	} else if profile == "copy-before-edit" {
		expect = [][]int64{{2, test.to}, {1, 2, test.from, 8}}
	} else if profile == "edit-copy" {
		expect = [][]int64{{2, test.from}, {1, 2, test.from, test.to}}
	} else if profile == "local-copy" {
		expect = [][]int64{{2, 5}, {1, 2, test.from, test.to}}
		want := &pb.Row{Values: []*pb.Scalar{cascadeLiteral(test.to).GetLiteral(), cascadeLiteral(test.from).GetLiteral(), cascadeLiteral(test.from).GetLiteral()}}
		if !slices.ContainsFunc(got[1].Wire().Rows, want.EqualVT) {
			t.Fatal("self scan did not copy the destination's inserted payload")
		}
	} else if profile == "copy-self" {
		expect = [][]int64{{2, test.from}, {1, 2, 8, test.to}}
	} else if profile == "copy-back" || profile == "copy-only" {
		expect = [][]int64{{2, test.from, test.to}, {1, 2, test.from}}
		if profile == "copy-only" {
			expect[0] = []int64{1, 2, test.to}
		}
		for i, key := range [2]int64{test.to, test.from} {
			want := &pb.Row{Values: []*pb.Scalar{cascadeLiteral(key).GetLiteral(), cascadeLiteral(1).GetLiteral(), cascadeLiteral(2).GetLiteral()}}
			if !slices.ContainsFunc(got[i].Wire().Rows, want.EqualVT) {
				t.Fatal("copy lost the source row payload", i)
			}
		}
	} else if profile == "copy-all" {
		expect = [][]int64{{2, 5}, {2, 5}}
		if equal, err := got[0].SameRowBag(ctx, got[1]); err != nil || !equal {
			t.Fatal("destination differs from the edited source row bag", err)
		}
	} else if profile == "reinsert-copy" {
		expect = [][]int64{{1, 2}, {1, 2, test.to}}
		for i, key := range [2]int64{test.item, test.to} {
			want := &pb.Row{Values: []*pb.Scalar{cascadeLiteral(key).GetLiteral(), cascadeLiteral(test.item).GetLiteral(), cascadeLiteral(test.item).GetLiteral()}}
			if !slices.ContainsFunc(got[i].Wire().Rows, want.EqualVT) {
				t.Fatal("missing replacement payload after delete and reinsert", i)
			}
		}
	} else if profile == "projected-append" || profile == "reverse-append" {
		expect = [][]int64{{1, 2}, {1, 2, test.to}}
		dest, key := 1, test.to
		if profile == "reverse-append" {
			dest, key = 0, test.from
			expect = [][]int64{{1, 2, key}, {2, key}}
		}
		want := &pb.Row{Values: []*pb.Scalar{cascadeLiteral(key).GetLiteral(), cascadeLiteral(2).GetLiteral(), cascadeLiteral(1).GetLiteral()}}
		if !slices.ContainsFunc(got[dest].Wire().Rows, want.EqualVT) {
			t.Fatal("indexed destination lacks the row with the remapped source payload")
		}
	} else if profile == "mixed" {
		expect, wantNull = [][]int64{{2}, {}}, [2]int{}
	} else if profile == "append" || profile == "page-append" || profile == "aggregate-append" || profile == "edited-append" || profile == "delete-append" {
		expect = [][]int64{{2, 5}, {1, 2, 2}}
		if scan {
			expect[1] = []int64{1, 2}
		}

		if profile == "append" && !test.replaced[0] {
			expect[0] = []int64{1, 2}
		} else if profile == "edited-append" {
			expect[0] = []int64{5}
		} else if profile == "delete-append" {
			expect[0] = []int64{1}
		}
		if test.replaced[1] {
			expect[1] = append(expect[1], 5)
		}
		if profile == "page-append" || profile == "aggregate-append" {
			parent, next := int64(1), int64(26)
			if profile == "aggregate-append" {
				parent, next = 2, 2
			}
			want := &pb.Row{Values: []*pb.Scalar{cascadeLiteral(5).GetLiteral(), cascadeLiteral(parent).GetLiteral(), cascadeLiteral(next).GetLiteral()}}
			if !slices.ContainsFunc(got[1].Wire().Rows, want.EqualVT) {
				t.Fatal(profile, "copied the wrong payload from the edited source")
			}
		}
	}
	for i, want := range expect {
		var values []int64
		nulls := 0
		for _, row := range got[i].Wire().Rows {
			if row.Values[0].GetNull() != nil {
				nulls++
			} else {
				values = append(values, row.Values[0].GetInteger())
			}
		}
		slices.Sort(values)
		if !slices.Equal(values, want) || nulls != wantNull[i] {
			t.Fatal("wrong registered image", i, values, nulls)
		}
	}
	files, err := w.BuildFiles(ctx, read, stage)
	if err != nil || files == nil || [2]bool{files.Images[0] != nil, files.Images[1] != nil} != test.replaced {
		t.Fatal("wrong local overwrites", test, err)
	}
	images := files.Images
	for i, img := range images {
		if img == nil {
			continue
		}
		target := wire.WriteSet[i]
		if img.Table.GetName() != model.NewTableName(target.Namespace, target.Name) {
			t.Fatal("overwrite at wrong position", i)
		}
		rows, err := tableio.ReadFlatImage(ctx, *img)
		if err != nil {
			t.Fatal(err)
		}
		if equal, err := rows.Batch.SameRowBag(ctx, got[i]); err != nil || !equal {
			t.Fatal("reopened image differs from checked rows", i, err)
		}
	}
	files.Images = [2]*tableio.FlatImageArgs{}
	other, err := w.BuildFiles(ctx, read, stage)
	if err != nil || other == nil {
		t.Fatal("independent local build", err)
	}
	if err := files.DeclareOutputs(ctx, a.Credential, 1); err == nil {
		t.Fatal("declared an oversized inventory")
	}
	if err := files.DeclareOutputs(ctx, a.Credential, sizes.MiB); err != nil {
		t.Fatal(err)
	}
	if err := other.DeclareOutputs(ctx, a.Credential, sizes.MiB); fakeTypeOf(err) != errors.TypePreconditionFailed {
		t.Fatal("second build acquired a new declaration pass", err)
	}
	if test.replaced != ([2]bool{}) {
		if ref, raw, err := files.ConfirmInventory(ctx, a.Credential, sizes.MiB); err == nil || ref != (model.ObjectRef{}) || raw != nil {
			t.Fatal("intents without payloads confirmed", err)
		}
	}
	var locations []string
	var outputs []model.ObjectRef
	for _, img := range images {
		if img == nil {
			continue
		}
		for _, file := range img.Objects {
			rel, err := genesisRel(e.genesis.Scope, file.Object.Ref.Location)
			if err != nil {
				t.Fatal(err)
			}
			e.fb.seed(rel, file.Bytes)
			locations = append(locations, file.Object.Ref.Location)
			outputs = append(outputs, file.Object.Ref)
		}
	}
	slices.Sort(locations)
	ref, raw, err := files.ConfirmInventory(ctx, a.Credential, sizes.MiB)
	var inventory storage.InventoryRecord
	if err != nil || inventory.UnmarshalVT(raw) != nil || ref.Size != int64(len(raw)) || len(inventory.Objects) != len(locations) ||
		inventory.TransactionId != string(id.Transaction) || inventory.AttemptId != uint64(w.Pinned().Registration.Attempt) {
		t.Fatal("wrong registered file inventory", err)
	}
	for i, loc := range locations {
		if inventory.Objects[i].Location != loc {
			t.Fatal("unexpected object or order in confirmed inventory", i)
		}
	}
	v, err := files.Validate(ctx, read, sizes.MiB)
	if err != nil || v == nil {
		t.Fatal("paired files failed fresh validation", err)
	}
	var receipt storage.ValidationRecord
	if err := receipt.UnmarshalVT(v.Receipt); err != nil || len(receipt.ValidatedTables) != 2 || len(receipt.EffectiveWrites) != 2 || len(receipt.EffectiveReads) != 2 {
		t.Fatal("partial two-target receipt", err)
	}
	pinned := w.Pinned()
	item, ok := pinned.View.Snapshot.GetTables().Get(model.NewTableName(items.Namespace, items.Name))
	if !ok {
		t.Fatal("first writer missing from registered snapshot")
	}
	for i, id := range pinned.Registration.Dependencies.Writes.All() {
		rec := receipt.ValidatedTables[i]
		changed := rec.Before.GetMetadata().GetLocation() != rec.After.GetMetadata().GetLocation()
		if scan && (rec.Before.IndexDescriptorsSha256 != rec.After.IndexDescriptorsSha256) != changed {
			t.Fatal("descriptor digest did not follow replacement", i)
		}
		if rec.TableUuid != id.String() || receipt.EffectiveWrites[i].TableUuid != id.String() || receipt.EffectiveReads[i].TableUuid != id.String() ||
			changed != (id == item.GetID() && test.replaced[0] || id != item.GetID() && test.replaced[1]) {
			t.Fatalf("receipt entry %d: registered=%s validated=%s changed=%t", i, id, rec.TableUuid, changed)
		}
	}
	if ref, raw, err := other.ConfirmInventory(ctx, a.Credential, sizes.MiB); fakeTypeOf(err) != errors.TypePreconditionFailed || ref != (model.ObjectRef{}) || raw != nil {
		t.Fatal("second build adopted another build's acknowledged inventory", err)
	}
	if result, err := other.Validate(ctx, read, sizes.MiB); result != nil || fakeTypeOf(err) != errors.TypePreconditionFailed {
		t.Fatal("second build adopted another build's validation", err)
	}
	view, err := a.Store.Current(ctx)
	if err != nil || view.Snapshot.GetID() != a.Snapshot {
		t.Fatal("local build changed catalog head", err)
	}
	read.Credential = auth.Credential{}
	if got, err := w.Preview(ctx, read); err == nil || got != ([2]model.Batch{}) {
		t.Fatal("registration alone yielded rows", err)
	}
	if invalid, err := files.Validate(ctx, read, sizes.MiB); invalid != nil || err == nil {
		t.Fatal("confirmed files substituted for fresh reads", err)
	}
	if mode != restoreOne {
		x := pcTx{t: t, e: e.rcEnv, p: seed.process, principal: principal, cmd: cmd, id: id, ticket: ticket, pinned: w.Pinned()}
		x.checkOrderedPair(e, v, pairRecovery{got, a, mode, test.replaced, outputs, seed.indexes, seed.history})
		return
	}
	var snapshot storage.SnapshotRecord
	if err := snapshot.UnmarshalVT(e.snaps[len(e.snaps)-1].Raw); err != nil {
		t.Fatal(err)
	}
	tables := snapshot.GetPublished().GetBody().GetTables()
	for _, table := range tables {
		if table.TableUuid != item.GetID().String() {
			table.Acl = nil
		}
	}
	head := e.publish(e.fb.clock.Now(), tables...)
	e.fb.seed(head.Rel, head.Raw)
	read.Credential = a.Credential
	if result, err := files.Validate(ctx, read, sizes.MiB); result != nil || fakeTypeOf(err) != errors.TypeUnauthorized {
		t.Fatal("original credential and confirmed files bypassed withdrawn READ on the second table", err)
	}
}

// pairRecovery records independent expected rows and which table heads should change after pointer resolution.
type pairRecovery struct {
	after    [2]model.Batch
	args     integrity.UpdatePreviewArgs
	mode     restoreFixtureMode
	replaced [2]bool
	outputs  []model.ObjectRef
	indexes  map[model.TableID][]model.ObjectRef
	history  []model.ObjectRef
}

// checkOrderedPair reads both recovered native tables under one cursor at the cold pointer. For a winning
// change to either head it holds a cursor on both original tables across publication and reopens both
// at the historical snapshot through a fresh cache before releasing that cursor. Each surviving index must match
// a baseline rebuilt from a protected scan of its table at the resolved record after collection.
func (x *pcTx) checkOrderedPair(e *ggEnv, v *integrity.ValidatedRewrite, want pairRecovery) {
	t := x.t
	t.Helper()
	a, mode := want.args, want.mode
	ctx := auth.WithPrincipal(t.Context(), x.principal)
	names, _, ok := a.Request.PairUpdates()
	if !ok {
		names, _, ok = a.Request.PairDeletes()
	}
	if !ok {
		names, _, ok = a.Request.PairMixed()
		if !ok {
			names, _, ok = a.Request.PairQueryAppend()
			if !ok {
				names, _, ok = a.Request.PairInlineAppend()
				if !ok {
					t.Fatal("unknown recovery profile")
				}
			}
		}
	}
	entries := [2]model.ImTable{}
	for i, name := range names {
		entries[i], _ = x.pinned.View.Snapshot.GetTables().Get(name)
	}
	read := tableio.MetadataRead{Table: entries[0], Snapshot: a.Snapshot, Record: a.Record, Deadline: a.Deadline, CloseTimeout: a.CloseTimeout, Credential: a.Credential}
	pin := catalog.PinArgs{Kind: catalog.PinCursor, Snapshot: read.Snapshot, Deadline: read.Deadline, Principal: x.principal,
		Credential: a.Credential, Sources: x.pinned.Registration.Dependencies.Reads}
	var oldReader *catalog.ReadRoot
	if mode == restoreInstalled && want.replaced != ([2]bool{}) {
		oldReader = ptProtect(t, x.p, pin, 128, 1)
	}
	base, err := a.Tables.ReadFlatPair(ctx, a.Store, read, entries[1])
	if err != nil {
		t.Fatal(err)
	}
	probe := prepareProbe{receiptProbe{v.InventoryRef, v.Inventory, v.Receipt, v.ConfirmStored}, v.PrepareStored,
		func() { v.Inventory[0] ^= 1; v.Receipt[0] ^= 1 }}
	pp := x.prepareDelayed(ctx, a.Credential, probe)
	ptr := x.resolvePointerFault(ctx, pp, mode)
	cold := attachTableResolver(t, e)
	view, err := cold.s.Current(ctx)
	if err != nil || ptr != view.Pointer {
		t.Fatal("unexpected recovered pointer", err)
	}
	read.Deadline = e.fb.clock.Now().Add(time.Minute)
	n := nativePreviewArgs(t, e, catalog.PinArgs{Credential: a.Credential, Deadline: read.Deadline}, "cold-ordered-pair")
	if oldReader != nil {
		history, err := n.Tables.ReadFlatPair(ctx, cold.s, read, entries[1])
		if err != nil {
			t.Fatal("historical pair unreadable across commit", err)
		}
		for i, table := range history {
			if same, err := table.Batch.SameRowBag(ctx, base[i].Batch); err != nil || !same {
				t.Fatal("original table changed under held snapshot", i, err)
			}
		}
		if err := oldReader.Close(ctx); err != nil {
			t.Fatal(err)
		}
	}
	var superseded, untouched []model.ObjectRef
	for i, name := range names {
		old := entries[i]
		current, ok := view.Snapshot.GetTables().Get(name)
		wantChange := mode == restoreInstalled && want.replaced[i]
		if !ok || current.GetID() != old.GetID() || (current.GetMetadata() != old.GetMetadata()) != wantChange {
			t.Fatal("split recovered heads", i)
		}
		if old.GetIndexes().Len() != 0 && (wantChange && current.GetIndexes().Len() != 0 ||
			!wantChange && !slices.Equal(current.GetIndexes().Copy(), old.GetIndexes().Copy())) {
			t.Fatal("wrong recovered descriptors", i)
		}
		original := append([]model.ObjectRef{old.GetMetadata()}, want.indexes[old.GetID()]...)
		if want.replaced[i] {
			superseded = append(superseded, original...)
		} else {
			untouched = append(untouched, original...)
		}
		entries[i] = current
	}
	_, _, mixed := a.Request.PairMixed()
	if mixed || len(want.indexes) != 0 {
		if len(want.indexes) != 0 {
			for _, name := range names {
				for _, role := range []catalog.ObjectRole{catalog.RoleIcebergManifestList, catalog.RoleIcebergManifest, catalog.RoleData} {
					if !slices.ContainsFunc(want.history, func(r model.ObjectRef) bool { return e.scope.MatchesTableObject(r.Location, name, role, "") }) {
						t.Fatalf("indexed pair fixture lacks retained role %v on %v", role, name)
					}
				}
			}
		}
		untouched = append(untouched, want.history...)
		cold = checkRewriteGC(t, e, cold, rewriteCollection{pin, superseded, untouched, want.outputs, mode})
		if after, err := cold.s.Current(ctx); err != nil || after.Pointer != ptr {
			t.Fatal("collector changed or lost the resolved catalog pointer", err)
		}
		read.Deadline = e.fb.clock.Now().Add(time.Minute)
		n = nativePreviewArgs(t, e, catalog.PinArgs{Credential: a.Credential, Deadline: read.Deadline}, "after-pair-sweep")
	}
	read.Table, read.Snapshot, read.Record = entries[0], ptr.SnapshotID, model.NewObjectKey(ptr.Snapshot.Location, ptr.Snapshot.Digest)
	pin.Snapshot, pin.Deadline = read.Snapshot, read.Deadline
	reader := ptProtect(t, cold, pin, 128, 1)
	rows, err := n.Tables.ReadFlatPair(ctx, cold.s, read, entries[1])
	if err != nil {
		t.Fatal(err)
	}
	for i, r := range rows {
		expected := base[i].Batch
		if mode == restoreInstalled {
			expected = want.after[i]
		}
		if same, err := r.Batch.SameRowBag(ctx, expected); err != nil || !same {
			t.Fatal("incorrect recovered rows", i, err)
		}
		for _, descriptor := range entries[i].GetIndexes().All() {
			selection := read
			selection.Table = entries[i]
			err := index.CheckStored(ctx, index.StoredCheck{Store: cold.s, Tables: n.Tables, Read: selection,
				Constraint: descriptor.ConstraintID, Rows: 2, Keys: 2, KeyBytes: 16, RunBuffer: make([]byte, 8*sizes.KiB)})
			if err != nil {
				t.Fatal("surviving index differs from its table after recovery", names[i], err)
			}
		}
	}
	if err := reader.Close(ctx); err != nil {
		t.Fatal(err)
	}
}

// rewriteCollection binds the historical reader and nominated files to the writer's observed outcome.
type rewriteCollection struct {
	pin        catalog.PinArgs
	superseded []model.ObjectRef
	untouched  []model.ObjectRef
	outputs    []model.ObjectRef
	mode       restoreFixtureMode
}

// checkRewriteGC nominates the original heads, the supplied index and history files, and every new native output.
// A fresh Store recovers the seal; each survivor must still match its original size and digest.
func checkRewriteGC(t *testing.T, e *ggEnv, p rcProcess, check rewriteCollection) rcProcess {
	t.Helper()
	ctx := t.Context()
	listed, err := p.s.DiscoverManagedOutputs(ctx, 128)
	if err != nil {
		t.Fatal(err)
	}
	byKey := make(map[model.ObjectKey]model.ObjectRef, listed.Len())
	for _, ref := range listed.All() {
		byKey[model.NewObjectKey(ref.Location, ref.Digest)] = ref
	}
	// Catalog heads bind location and digest, not length. Use storage's observed lengths.
	original := append(slices.Clone(check.superseded), check.untouched...)
	for i, head := range original {
		ref, ok := byKey[model.NewObjectKey(head.Location, head.Digest)]
		if !ok || ref.Size <= 0 || head.Size != 0 && ref.Size != head.Size {
			t.Fatal("original metadata or index file absent or different in storage listing", head.Location)
		}
		original[i] = ref
	}
	for _, ref := range check.outputs {
		if byKey[model.NewObjectKey(ref.Location, ref.Digest)] != ref {
			t.Fatal("writer output absent or different in storage listing", ref.Location)
		}
	}
	claims := immutable.NewSlice(append(slices.Clone(original), check.outputs...))
	discard, keep := check.outputs, original
	if check.mode == restoreInstalled {
		discard = original[:len(check.superseded)]
		keep = append(slices.Clone(check.outputs), original[len(check.superseded):]...)
		e.fb.clock.Advance(ggWait - 20*time.Second)
		check.pin.Deadline = e.fb.clock.Now().Add(time.Minute)
		root := ptProtect(t, p, check.pin, 128, 1)
		e.fb.clock.Advance(20 * time.Second)
		if fence, err := p.s.FenceDeletion(ctx, claims); fence.ID != "" || fakeTypeOf(err) != errors.TypePreconditionFailed {
			t.Fatal("historical reader or winning outputs not protected", err)
		}
		if err := root.Close(ctx); err != nil {
			t.Fatal(err)
		}
	} else {
		e.fb.clock.Advance(ggWait)
	}
	seal, err := p.s.FenceDeletion(ctx, claims)
	checkKeep := func() {
		t.Helper()
		for _, ref := range keep {
			obj, ok := e.fb.object(e.rel(ref.Location))
			if !ok || int64(len(obj.Data)) != ref.Size || obj.Digest != ref.Digest {
				t.Fatal("winning file missing or changed after sweep", ref.Location)
			}
		}
	}
	if len(discard) == 0 {
		if seal.ID != "" || fakeTypeOf(err) != errors.TypePreconditionFailed {
			t.Fatal("sweep found a losing file in an unchanged pair", err)
		}
		restart := attachTableResolver(t, e)
		if seals, err := restart.s.SealedDeletions(ctx); err != nil || seals.Len() != 0 {
			t.Fatal("unchanged pair left a recoverable deletion seal", err)
		}
		checkKeep()
		return restart
	}
	if err != nil {
		t.Fatal(err)
	}
	if msg := ggCheckSealed(t, e, seal, discard); msg != "" {
		t.Fatal(msg)
	}
	restart := attachTableResolver(t, e)
	seals, err := restart.s.SealedDeletions(ctx)
	if err != nil || seals.Len() != 1 || seals.Get(0).ID != seal.ID || seals.Get(0).Digest != seal.Digest {
		t.Fatal("recovered a different metadata seal", err)
	}
	if err := restart.s.CompleteDeletion(ctx, seals.Get(0)); err != nil {
		t.Fatal(err)
	}
	for _, ref := range discard {
		if e.exists(ref) {
			t.Fatal("losing file survived completed sweep", ref.Location)
		}
	}
	checkKeep()
	return restart
}
