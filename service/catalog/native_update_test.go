//go:build iceflow_duckdb_interop && iceflow_iceberg_interop

package catalog_test

import (
	"bytes"
	"encoding/hex"
	"slices"
	"strings"
	"testing"
	"time"
	"uuid"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/index"
	"github.com/element-of-surprise/iceflow/service/integrity"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/element-of-surprise/iceflow/service/tableio"
	"github.com/gostdlib/base/values/immutable"
	"github.com/gostdlib/base/values/sizes"
)

// TestRegisteredUpdateScan checks that an isolated full-scan UPDATE removes only the changed head's descriptor,
// atomically with the new rows. An unanswered publication that lost its race must retain the old rows and index.
func TestRegisteredUpdateScan(t *testing.T) {
	t.Parallel()
	for _, mode := range []restoreFixtureMode{restoreInstalled, restoreDropped, restoreFenced} {
		runUpdateWrite(t, mode, "indexed-swap")
	}
	runUpdateWrite(t, restoreInstalled, "indexed-miss")
	runUpdateWrite(t, restoreInstalled, "indexed-null")
}

// TestRegisteredUpdateScanPeer checks full-scan enforcement in both FK directions with indexed participants.
// The registered writer must not change its peer's index, infer a READ grant or treat a reference as absent.
func TestRegisteredUpdateScanPeer(t *testing.T) {
	t.Parallel()
	for _, mode := range []restoreFixtureMode{restoreInstalled, restoreDropped, restoreFenced} {
		runUpdateWrite(t, mode, "indexed-child-write")
		runUpdateWrite(t, mode, "indexed-parent-swap")
	}
	for _, profile := range []string{"indexed-child-orphan", "indexed-parent-restrict", "indexed-parent-cascade", "indexed-child-revoked"} {
		runUpdateWrite(t, restoreInstalled, profile)
	}
}

// TestRegisteredIndexBaseline confirms, replays and projects a baseline built from an admitted UPDATE's protected
// base and named for its actual attempt. The fixture seeds stored bytes; the writer never prepares or commits.
func TestRegisteredIndexBaseline(t *testing.T) {
	t.Parallel()
	runUpdateWrite(t, restoreInstalled, "confirm-baseline")
}

// TestRegisteredRewriteIndex builds an index for an unpublished UPDATE child and confirms the real native and
// index files declared in a single pass. The fixture supplies stored bytes, not publication authority.
func TestRegisteredRewriteIndex(t *testing.T) {
	t.Parallel()
	runUpdateWrite(t, restoreInstalled, "rewrite-baseline")
	runUpdateWrite(t, restoreInstalled, "indexed-rewrite-baseline")
	runUpdateWrite(t, restoreDropped, "indexed-rewrite-baseline")
	runUpdateWrite(t, restoreFenced, "indexed-rewrite-baseline")
	runUpdateWrite(t, restoreOne, "rewrite-baseline")
}

// seedRewriteIndex seeds the first key and any additional keys from one protected capture for the next fixture record.
func seedRewriteIndex(t *testing.T, e *ggEnv, c *ccCase, table *storage.CatalogTable, extra ...string) []model.ObjectRef {
	t.Helper()
	ctx := auth.WithPrincipal(t.Context(), c.principal)
	view, err := c.p.s.Current(ctx)
	if err != nil {
		t.Fatal(err)
	}
	name := model.NewTableName(table.Table.Namespace, table.Table.Name)
	head, ok := view.Snapshot.GetTables().Get(name)
	if !ok {
		t.Fatal("missing index fixture table")
	}
	cred := e.access.credential(c.principal)
	store := e.fb.client("build-index-"+head.GetID().String(), 1)
	m, err := tableio.New(ctx, tableio.NewArgs{Store: store, Cache: crCache(t, store, crDir(t), 16), UploadLimit: 1})
	if err != nil {
		t.Fatal(err)
	}
	ptr := view.Pointer
	capture, err := m.CaptureFlat(ctx, c.p.s, tableio.MetadataRead{Table: head, Snapshot: ptr.SnapshotID,
		Record: model.NewObjectKey(ptr.Snapshot.Location, ptr.Snapshot.Digest), Credential: cred, Deadline: e.fb.clock.Now().Add(time.Minute), CloseTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	table.ConstraintIndexes = nil
	var refs []model.ObjectRef
	for _, id := range append([]string{table.Constraints[0].Id}, extra...) {
		b, err := index.BuildLocalBaseline(ctx, index.BaselineArgs{Image: capture.Image, Constraint: id,
			Attempt: model.NewAttemptKey(model.TransactionID(sha([]byte("previous index build"))), 1), RunID: uuid.New(), ManifestID: uuid.New(),
			Rows: 3, Keys: 2, KeyBytes: 16, ManifestBytes: sizes.KiB * 4, RunBuffer: make([]byte, sizes.KiB*8)})
		if err != nil || b.Run.Location == "" {
			t.Fatal("expected a nonempty seed index", err)
		}
		for _, file := range b.Files() {
			rel, err := genesisRel(e.genesis.Scope, file.Ref.Location)
			if err != nil {
				t.Fatal(err)
			}
			e.fb.seed(rel, file.Bytes)
		}
		ref := b.Index.Manifest
		table.ConstraintIndexes = append(table.ConstraintIndexes, &storage.IndexDescriptor{ConstraintId: b.Index.ConstraintID, ManifestLocation: ref.Location, ManifestSha256: hex.EncodeToString(ref.Digest[:])})
		refs = append(refs, ref, b.Run)
	}
	return refs
}

// TestRegisteredUpdateBuild checks revoked validation, simultaneous assignment, historical protection and GC
// through three pointer outcomes. It also checks self and peer FK rules, independent READ grants and an
// unchanged peer across parent publication, abandonment and late-send fencing.
func TestRegisteredUpdateBuild(t *testing.T) {
	t.Parallel()
	for _, mode := range []restoreFixtureMode{restoreOne, restoreInstalled, restoreDropped, restoreFenced} {
		runUpdateWrite(t, mode, "swap")
	}
	runUpdateWrite(t, restoreOne, "miss")
	runUpdateWrite(t, restoreInstalled, "identity")
	for _, profile := range []string{"self-swap", "self-restrict", "self-orphan", "self-cascade"} {
		runUpdateWrite(t, restoreInstalled, profile)
	}
	for _, profile := range []string{"child-write", "child-orphan", "child-unreadable", "child-revoked"} {
		runUpdateWrite(t, restoreInstalled, profile)
	}
	for _, profile := range []string{"parent-swap", "parent-restrict", "parent-orphan", "parent-cascade", "parent-revoked"} {
		runUpdateWrite(t, restoreInstalled, profile)
	}
	for _, mode := range []restoreFixtureMode{restoreDropped, restoreFenced} {
		runUpdateWrite(t, mode, "parent-swap")
	}
}

// TestRegisteredUpdateCascade checks the one-hop self cascade's direct, action and final boundaries. It runs
// serially so its native databases and caches have been closed before the parallel pointer fixtures start.
func TestRegisteredUpdateCascade(t *testing.T) {
	for _, profile := range []string{"cascade-write", "cascade-limit", "cascade-conflict", "cascade-local", "cascade-final", "cascade-orphan", "cascade-overlap"} {
		runUpdateWrite(t, restoreInstalled, profile)
	}
	for _, mode := range []restoreFixtureMode{restoreDropped, restoreFenced} {
		runUpdateWrite(t, mode, "cascade-write")
	}
}

// TestIndexedUpdatePeer checks the rebuilt target and retained FK peer descriptor in both write directions.
func TestIndexedUpdatePeer(t *testing.T) {
	t.Parallel()
	for _, mode := range []restoreFixtureMode{restoreInstalled, restoreDropped, restoreFenced} {
		runUpdateWrite(t, mode, "rebuild-indexed-child-write")
		runUpdateWrite(t, mode, "rebuild-indexed-parent-swap")
	}
	runUpdateWrite(t, restoreInstalled, "rebuild-indexed-child-revoked")
	runUpdateWrite(t, restoreInstalled, "rebuild-indexed-parent-revoked")
}

// TestIndexedSelfUpdate checks the self-FK index over the final rows, including induced CASCADE changes.
func TestIndexedSelfUpdate(t *testing.T) {
	t.Parallel()
	for _, mode := range []restoreFixtureMode{restoreInstalled, restoreDropped, restoreFenced} {
		runUpdateWrite(t, mode, "rebuild-indexed-self-swap")
		runUpdateWrite(t, mode, "rebuild-indexed-cascade-write")
	}
	for _, profile := range []string{"self-restrict", "self-orphan", "cascade-limit", "cascade-final", "cascade-conflict"} {
		runUpdateWrite(t, restoreInstalled, "rebuild-indexed-"+profile)
	}
	runUpdateWrite(t, restoreInstalled, "indexed-cascade-write")
}

// TestRegisteredUpdatePair checks independent native overwrites for the direct and induced writers.
func TestRegisteredUpdatePair(t *testing.T) {
	t.Parallel()
	for _, profile := range []string{"parent-joint", "parent-joint-miss", "parent-joint-identity", "parent-joint-late"} {
		runUpdateWrite(t, restoreOne, profile)
	}
	for _, mode := range []restoreFixtureMode{restoreInstalled, restoreDropped, restoreFenced} {
		runUpdateWrite(t, mode, "parent-joint")
	}
}

// checkJointUpdate builds from the registered pair and proves that a held writer cannot replace current child READ.
func (c ccCase) checkJointUpdate(e *ggEnv, args integrity.UpdatePlanArgs, ts []*storage.CatalogTable, profile string, mode restoreFixtureMode) {
	t := c.t
	t.Helper()
	ctx, now := auth.WithPrincipal(t.Context(), c.principal), e.fb.clock.Now()
	child := model.NewTableName(ts[1].Table.Namespace, ts[1].Table.Name)
	plan, err := integrity.PlanCascadePair(ctx, args, child)
	if err != nil {
		t.Fatal(err)
	}
	cmd, err := model.FreezeExecute(ctx, args.Request)
	if err != nil {
		t.Fatal(err)
	}
	x := pcTx{t: t, e: c.e, p: c.p, principal: c.principal, cmd: cmd}
	x.identify(now)
	ticket, err := c.p.s.Reserve(ctx, catalog.ReserveArgs{Identity: x.id, Command: cmd, Credential: args.Credential, Deadline: now.Add(4 * time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	w, err := plan.AdmitWriter(ctx, integrity.WriterPinArgs{Identity: x.id, Reservation: ticket, Credential: args.Credential, Deadline: now.Add(3 * time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	deadline := now.Add(time.Minute)
	n := nativePreviewArgs(t, e, catalog.PinArgs{Credential: args.Credential, Deadline: deadline}, crClient)
	compiler, err := compile.New(ctx, compile.Limits{Nodes: 32, Depth: 6})
	if err != nil {
		t.Fatal(err)
	}
	read := integrity.RewriteRead{MaintenanceRead: integrity.MaintenanceRead{Tables: n.Tables, Credential: args.Credential, Deadline: deadline,
		CloseTimeout: time.Second}, Compiler: compiler, Database: n.Database}
	stage := integrity.RewriteStaging{SnapshotID: 76543, TimestampMS: now.Add(time.Hour).UnixMilli(), Scope: nativeMutationStage(t, 2), FileBytes: 32 * sizes.KiB}
	pair, err := w.Build(ctx, read, stage, 3)
	if err != nil {
		t.Fatalf("%s: %v", profile, err)
	}
	x.pinned, x.ticket = w.Pinned(), ticket
	switch profile {
	case "parent-joint-miss":
		if pair != nil {
			t.Fatal("unmatched UPDATE created an overwrite")
		}
	case "parent-joint-identity":
		if pair == nil || pair.Parent == nil || pair.Child != nil {
			t.Fatal("value-preserving match must only overwrite parent")
		}
		otherWriter := *w
		stage.SnapshotID++
		other, err := otherWriter.Build(ctx, read, stage, 3)
		if err != nil || other == nil {
			t.Fatal("missing alternative build from the same registration", err)
		}
		x.checkCascadeInventory(ctx, pair, args, false)
		if err := other.DeclareOutputs(ctx, args.Credential, sizes.MiB); fakeTypeOf(err) != errors.TypePreconditionFailed {
			t.Fatal("alternative build spent a second declaration pass", err)
		}
		if got, err := other.Validate(ctx, read, sizes.MiB); got != nil || fakeTypeOf(err) != errors.TypePreconditionFailed {
			t.Fatal("alternative build adopted the successful declaration", err)
		}
		if got, err := pair.Validate(ctx, read, sizes.MiB); err != nil || got == nil {
			t.Fatal("unchanged child did not validate alongside the parent", err)
		}
	default:
		if pair == nil || pair.Parent == nil || pair.Child == nil {
			t.Fatal("missing paired overwrite")
		}
		for i, img := range []*tableio.FlatImageArgs{pair.Parent, pair.Child} {
			rows, err := tableio.ReadFlatImage(ctx, *img)
			if err != nil || img.Table.GetID().String() != ts[i].TableUuid || rows.Batch.NumRows() != []int{2, 4}[i] {
				t.Fatal("wrong reopened table", i, err)
			}
			changed := 0
			for _, row := range rows.Batch.Wire().Rows {
				switch row.Values[0].GetInteger() {
				case 1:
					t.Fatal("old parent key or child reference survived", i)
				case 4:
					changed++
				}
			}
			if changed != 1 {
				t.Fatal("wrong changed key multiplicity", i, changed)
			}
		}
		x.checkCascadeInventory(ctx, pair, args, profile == "parent-joint-late")
		if mode != restoreOne {
			v, err := pair.Validate(ctx, read, sizes.MiB)
			if err != nil {
				t.Fatal(err)
			}
			x.checkCascadePointer(ctx, e, v, mode)
			return
		}
		ts[1].Acl[0].Permission = pb.TablePermission_TABLE_PERMISSION_WRITE
		head := e.publish(now, ts...)
		e.fb.seed(head.Rel, head.Raw)
		if pair, err := w.Build(ctx, read, stage, 3); pair != nil || fakeTypeOf(err) != errors.TypeUnauthorized {
			t.Fatal("registered writer supplied missing child READ", err)
		}
		if profile != "parent-joint-late" {
			if v, err := pair.Validate(ctx, read, sizes.MiB); v != nil || fakeTypeOf(err) != errors.TypeUnauthorized {
				t.Fatal("confirmed inventory supplied missing child READ", err)
			}
		}
	}
	if err := c.p.s.Release(ctx, catalog.ReleaseArgs{Registration: w.Pinned().Registration, Cause: errors.New("fixture ends before upload")}); err != nil {
		t.Fatal(err)
	}
	if err := c.p.s.ReleaseReservation(ctx, ticket); err != nil {
		t.Fatal(err)
	}
}

// checkCascadePointer compares a fresh Store's complete row images on both sides of one uncertain publication.
func (x *pcTx) checkCascadePointer(ctx context.Context, e *ggEnv, v *integrity.ValidatedRewrite, mode restoreFixtureMode) {
	t := x.t
	t.Helper()
	var receipt storage.ValidationRecord
	want := x.pinned.Registration.Dependencies.Writes
	if err := receipt.UnmarshalVT(v.Receipt); err != nil || len(receipt.EffectiveWrites) != 2 || len(receipt.EffectiveReads) != 2 ||
		len(receipt.ValidatedTables) != 2 || receipt.Mode != storage.ValidationMode_VALIDATION_MODE_DATA || want.Len() != 2 {
		t.Fatal("wrong joint receipt", err)
	}
	for i, id := range want.All() {
		table := receipt.ValidatedTables[i]
		if table.TableUuid != id.String() || receipt.EffectiveWrites[i].TableUuid != id.String() || receipt.EffectiveReads[i].TableUuid != id.String() ||
			table.Before.GetMetadata().GetLocation() == table.After.GetMetadata().GetLocation() {
			t.Fatal("receipt did not bind both changed heads")
		}
	}
	cred := e.access.credential(x.principal)
	probe := prepareProbe{receiptProbe{v.InventoryRef, v.Inventory, v.Receipt, v.ConfirmStored}, v.PrepareStored,
		func() { v.Inventory[0] ^= 1; v.Receipt[0] ^= 1 }}
	pp := x.prepareDelayed(ctx, cred, probe)
	ptr := x.resolvePointerFault(ctx, pp, mode)
	cold := attachTableResolver(t, e)
	view, err := cold.s.Current(ctx)
	if err != nil || view.Pointer != ptr {
		t.Fatal("cold joint pointer", err)
	}
	deadline := e.fb.clock.Now().Add(time.Minute)
	n := nativePreviewArgs(t, e, catalog.PinArgs{Credential: cred, Deadline: deadline}, "cold-cascade-pair")
	first := int64(1)
	if mode == restoreInstalled {
		first = 4
	}
	for i, id := range want.All() {
		key := receipt.EffectiveWrites[i].Table
		parent := key.Namespace == e.tables.Items.Namespace && key.Name == e.tables.Items.Table
		tb, ok := view.Snapshot.GetTables().Get(model.NewTableName(key.Namespace, key.Name))
		side := receipt.ValidatedTables[i].Before
		if mode == restoreInstalled {
			side = receipt.ValidatedTables[i].After
		}
		if !ok || tb.GetID() != id || tb.GetMetadata().Location != side.GetMetadata().GetLocation() ||
			codecHex(tb.GetMetadata().Digest) != side.GetMetadata().GetSha256() {
			t.Fatal("split recovered heads", i)
		}
		rows, err := n.Tables.ReadFlatTable(ctx, cold.s, tableio.MetadataRead{Table: tb, Snapshot: ptr.SnapshotID,
			Record: model.NewObjectKey(ptr.Snapshot.Location, ptr.Snapshot.Digest), Credential: cred, Deadline: deadline, CloseTimeout: time.Second})
		if err != nil {
			t.Fatal(err)
		}
		counts := map[int64]int{}
		for _, row := range rows.Batch.Wire().Rows {
			cell := row.Values[0]
			value := cell.GetInteger()
			if cell.GetNull() == nil && value != first && value != 2 {
				t.Fatal("unexpected recovered key", i, value)
			}
			counts[value]++
			if parent {
				if len(row.Values) != 3 || row.Values[1].GetInteger() != 1 || row.Values[2].GetInteger() != map[int64]int64{first: 2, 2: 1}[value] {
					t.Fatal("unexpected recovered parent payload")
				}
			} else if len(row.Values) != 1 {
				t.Fatal("unexpected recovered child schema")
			}
		}
		if counts[first] != 1 || parent && (counts[2] != 1 || rows.Batch.NumRows() != 2) ||
			!parent && (counts[2] != 2 || counts[0] != 1 || rows.Batch.NumRows() != 4) {
			t.Fatal("incomplete recovered cascade row bag", i, counts)
		}
	}
}

// checkCascadeInventory checks the combined inventory independent of public descriptor replacement. In the late
// schedule the last declaration can land after the caller received an uncertain result, without spending a new pass.
func (x *pcTx) checkCascadeInventory(ctx context.Context, b *integrity.CascadeImages, args integrity.UpdatePlanArgs, late bool) {
	t := x.t
	t.Helper()
	var files []tableio.FlatImageObject
	for _, img := range []*tableio.FlatImageArgs{b.Parent, b.Child} {
		if img != nil {
			files = append(files, img.Objects...)
		}
	}
	slices.SortFunc(files, func(a, b tableio.FlatImageObject) int {
		return strings.Compare(a.Object.Ref.Location, b.Object.Ref.Location)
	})
	b.Parent, b.Child = nil, nil
	if err := b.DeclareOutputs(ctx, args.Credential, 1); err == nil {
		t.Fatal("one byte inventory bound allowed declarations")
	}
	copyBuild := *b
	if late {
		on := x.e.fb.on(fakePut, ruIntent(x, files[len(files)-1].Object.Ref.Location))
		mark := len(x.e.fb.events())
		held := x.e.fb.arm(fakeFault{Match: on, Hold: true})
		call := chGo(ctx, func() error { return b.DeclareOutputs(ctx, args.Credential, sizes.MiB) })
		held.InFlight()
		held.Respond(fakeLost)
		if err := call.wait(t); fakeTypeOf(err) != errors.TypeIndeterminateCommit {
			t.Fatal("last cascade declaration should be uncertain", err)
		}
		if ev := held.Apply(); ev.Status != 201 {
			t.Fatal("late cascade intent not applied", ev)
		}
		if err := copyBuild.DeclareOutputs(ctx, args.Credential, sizes.MiB); fakeTypeOf(err) != errors.TypePreconditionFailed || ocSince(x.e, mark).count(fakePut, on) != 1 {
			t.Fatal("replayed cascade send", err)
		}
		if ref, raw, err := copyBuild.ConfirmInventory(ctx, args.Credential, sizes.MiB); fakeTypeOf(err) != errors.TypePreconditionFailed || ref != (model.ObjectRef{}) || raw != nil {
			t.Fatal("late intent substituted for acknowledged declaration", err)
		}
		return
	}
	if err := b.DeclareOutputs(ctx, args.Credential, sizes.MiB); err != nil {
		t.Fatal(err)
	}
	for i, f := range files {
		if i == len(files)-1 {
			if ref, raw, err := b.ConfirmInventory(ctx, args.Credential, sizes.MiB); err == nil || ref != (model.ObjectRef{}) || raw != nil {
				t.Fatal("partial upload returned an inventory")
			}
		}
		rel, err := genesisRel(x.e.genesis.Scope, f.Object.Ref.Location)
		if err != nil {
			t.Fatal(err)
		}
		x.e.fb.seed(rel, f.Bytes)
	}
	ref, raw, err := copyBuild.ConfirmInventory(ctx, args.Credential, sizes.MiB)
	var inv storage.InventoryRecord
	if err != nil || ref.Size != int64(len(raw)) || inv.UnmarshalVT(raw) != nil || len(inv.Objects) != len(files) ||
		inv.TransactionId != string(x.id.Transaction) || inv.AttemptId != uint64(x.n()) {
		t.Fatal("wrong joint inventory", err)
	}
	for i, f := range files {
		if inv.Objects[i].Location != f.Object.Ref.Location || inv.Objects[i].Sha256 != codecHex(f.Object.Ref.Digest) {
			t.Fatal("wrong joint inventory entry", i)
		}
	}
}

// TestRegisteredUpdateSequence checks that only a completely repaired sequence can produce a registered overwrite.
func TestRegisteredUpdateSequence(t *testing.T) {
	t.Parallel()
	for _, mode := range []restoreFixtureMode{restoreOne, restoreInstalled, restoreDropped, restoreFenced} {
		runUpdateWrite(t, mode, "sequence-repair")
	}
	for _, profile := range []string{"sequence-early", "sequence-miss"} {
		runUpdateWrite(t, restoreOne, profile)
	}
}

// TestRegisteredMixedSequence checks that DELETE evaluates on the transient duplicate and that later UPDATEs see
// only survivors. The registered command publishes at most one final head, including a valid empty overwrite.
func TestRegisteredMixedSequence(t *testing.T) {
	t.Parallel()
	for _, mode := range []restoreFixtureMode{restoreInstalled, restoreDropped, restoreFenced} {
		runUpdateWrite(t, mode, "sequence-mixed")
	}
	for _, profile := range []string{"sequence-mixed-first", "sequence-mixed-empty", "sequence-mixed-early"} {
		runUpdateWrite(t, restoreInstalled, profile)
	}
}

// TestRegisteredDeleteSequence repeats a matched DELETE across mode switches. The registered writer must restore
// the original rows on either uninstalled send or publish just the survivors, including a rebuilt index.
// One DELETE bracketed by mode switches also publishes only its survivors. Two misses yield no build;
// deleting the last survivor yields an empty typed table and a run-free index.
func TestRegisteredDeleteSequence(t *testing.T) {
	t.Parallel()
	for _, mode := range []restoreFixtureMode{restoreInstalled, restoreDropped, restoreFenced} {
		runUpdateWrite(t, mode, "rebuild-indexed-sequence-delete")
	}
	runUpdateWrite(t, restoreInstalled, "sequence-delete")
	runUpdateWrite(t, restoreInstalled, "sequence-delete-single")
	runUpdateWrite(t, restoreOne, "indexed-sequence-delete-miss")
	runUpdateWrite(t, restoreInstalled, "rebuild-indexed-sequence-delete-all")
}

// TestRegisteredAppendSequence checks that an UPDATE can repair a newly appended duplicate before IMMEDIATE,
// a subsequent DELETE sees the overlay, and a cold reader sees only the original or the entire final image.
// On an indexed target it also checks the stored PK baseline against that reader's full scan.
func TestRegisteredAppendSequence(t *testing.T) {
	t.Parallel()
	for _, mode := range []restoreFixtureMode{restoreInstalled, restoreDropped, restoreFenced} {
		runUpdateWrite(t, mode, "sequence-append")
		runUpdateWrite(t, mode, "rebuild-indexed-sequence-append")
	}
	for _, profile := range []string{"sequence-append-early", "sequence-append-empty", "sequence-append-columns"} {
		runUpdateWrite(t, restoreInstalled, profile)
	}
	runUpdateWrite(t, restoreInstalled, "indexed-sequence-append")
	runUpdateWrite(t, restoreInstalled, "rebuild-indexed-sequence-append-revoked")
}

// TestRegisteredQueryAppend verifies that a self scan sees a preceding UPDATE, not the base rows, and that
// a source-free query requires no declared read. A paginated count and maximum and a literal tuple use the updated scan.
// A grouped scan without a filter selects the edited parent's group by ordering the complete grouping key.
// With HAVING, an ascending page skips the earlier group rejected by its maximum. An ungrouped page can order by
// the same integer COALESCE it appends, or return the raw field ordered by COALESCE(typed NULL, field) or
// by COALESCE(field, 0) with a second sort on the field's nullness.
// A global page may sum an INT32 literal into its INT64 key and rank the aggregate row by a null test on its maximum.
// That edited source is replayed across installed, dropped and fenced pointer outcomes.
func TestRegisteredQueryAppend(t *testing.T) {
	t.Parallel()
	for _, mode := range []restoreFixtureMode{restoreInstalled, restoreDropped, restoreFenced} {
		runUpdateWrite(t, mode, "sequence-append-query-self")
		runUpdateWrite(t, mode, "rebuild-indexed-sequence-append-query-self")
		runUpdateWrite(t, mode, "sequence-append-query-aggregate-presence")
	}
	runUpdateWrite(t, restoreInstalled, "sequence-append-query-free")
	runUpdateWrite(t, restoreInstalled, "sequence-append-query-count")
	runUpdateWrite(t, restoreInstalled, "sequence-append-query-group")
	runUpdateWrite(t, restoreInstalled, "sequence-append-query-having")
	runUpdateWrite(t, restoreInstalled, "sequence-append-query-constant")
	runUpdateWrite(t, restoreInstalled, "sequence-append-query-group-constant")
	runUpdateWrite(t, restoreInstalled, "sequence-append-query-group-prefix")
	runUpdateWrite(t, restoreInstalled, "sequence-append-query-ranked-count")
	runUpdateWrite(t, restoreInstalled, "sequence-append-query-fallback")
	runUpdateWrite(t, restoreInstalled, "sequence-append-query-null-first")
	runUpdateWrite(t, restoreInstalled, "sequence-append-query-null-tiebreak")
	runUpdateWrite(t, restoreInstalled, "sequence-append-query-empty")
	runUpdateWrite(t, restoreInstalled, "sequence-append-query-zero")
	runUpdateWrite(t, restoreInstalled, "indexed-sequence-append-query-self")
	runUpdateWrite(t, restoreOne, "sequence-append-query-self")
}

// TestRegisteredIndexedSequence checks that only the final overlay is indexed or exposed after an interrupted send.
func TestRegisteredIndexedSequence(t *testing.T) {
	t.Parallel()
	for _, mode := range []restoreFixtureMode{restoreInstalled, restoreDropped, restoreFenced} {
		runUpdateWrite(t, mode, "rebuild-indexed-sequence-repair")
		runUpdateWrite(t, mode, "rebuild-indexed-sequence-mixed")
	}
	for _, profile := range []string{"indexed-sequence-mixed-empty", "indexed-sequence-miss", "rebuild-indexed-sequence-mixed-early",
		"rebuild-indexed-sequence-mixed-empty", "rebuild-indexed-sequence-mixed-revoked"} {
		runUpdateWrite(t, restoreInstalled, profile)
	}
}

// TestRegisteredIndexSet checks same-table PK and child-FK rebuilds on the final self-cascade image and recovery.
func TestRegisteredIndexSet(t *testing.T) {
	t.Parallel()
	for _, mode := range []restoreFixtureMode{restoreOne, restoreInstalled, restoreDropped, restoreFenced} {
		runUpdateWrite(t, mode, "multi-rebuild-indexed-cascade-write")
	}
}

// runUpdateWrite checks one planner, build refusal, grant withdrawal or interrupted publication on fresh fixtures.
func runUpdateWrite(t *testing.T, mode restoreFixtureMode, profile string) {
	t.Helper()
	e := newGGEnv(t, ggOptions{epoch: time.Now().UTC()})
	profile, multi := strings.CutPrefix(profile, "multi-")
	profile, rebuild := strings.CutPrefix(profile, "rebuild-")
	profile, indexed := strings.CutPrefix(profile, "indexed-")
	joint := strings.HasPrefix(profile, "parent-joint")
	sequence := strings.HasPrefix(profile, "sequence-")
	mixed := strings.HasPrefix(profile, "sequence-mixed")
	deleting := strings.HasPrefix(profile, "sequence-delete")
	appending := strings.HasPrefix(profile, "sequence-append")
	queryAppend := strings.HasPrefix(profile, "sequence-append-query")
	emptyQuery := profile == "sequence-append-query-empty" || profile == "sequence-append-query-zero"
	groupConstant := profile == "sequence-append-query-group-constant"
	groupPrefix := profile == "sequence-append-query-group-prefix"
	rankedCount := profile == "sequence-append-query-ranked-count"
	nullTiebreak := profile == "sequence-append-query-null-tiebreak"
	fallback := profile == "sequence-append-query-fallback" || profile == "sequence-append-query-null-first" || nullTiebreak
	constantPage := profile == "sequence-append-query-constant" || groupConstant || groupPrefix || rankedCount || fallback
	groupPage := profile == "sequence-append-query-group" || profile == "sequence-append-query-having"
	globalPage := profile == "sequence-append-query-count" || profile == "sequence-append-query-aggregate-presence"
	selfQuery := profile == "sequence-append-query-self" || globalPage || groupPage || constantPage || emptyQuery
	if profile == "rewrite-baseline" || rebuild {
		// Each independent child replay and preparation uses fresh single-use lease IDs.
		e.control.policy.Acquisitions = 128
	}
	cascade := strings.HasPrefix(profile, "cascade-")
	self := strings.HasPrefix(profile, "self-") || cascade
	inbound := strings.HasPrefix(profile, "parent-")
	source := "evolved-restore"
	if self || inbound || sequence {
		source = "self-update"
	}
	_, base := writeNamedFlatRoots(t, e, flatWriter{binding: e.tables.Items, dir: t.TempDir(), profile: source})
	caller := newTestPrincipal()
	table := ggTable(e, base)
	table.Acl = []*pb.Grant{{Principal: testPBPrincipal(caller), Permission: pb.TablePermission_TABLE_PERMISSION_READ_WRITE}}
	table.Constraints = []*pb.Constraint{ckPK("00000000-0000-4000-8000-000000000057", "row_pk", 1)}
	if sequence {
		table.Constraints[0].Deferrable = true
		e.control.policy.Acquisitions = 128
	}
	const fkID = "00000000-0000-4000-8000-000000000056"
	const checkID = "00000000-0000-4000-8000-000000000058"
	if self {
		fk := ckFK(fkID, "parent_fk", base.TableID, table.Constraints[0].Id, pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION)
		fk.GetForeignKey().ChildFieldIds = []int32{2}
		if cascade {
			fk.GetForeignKey().OnUpdate = pb.ReferenceAction_REFERENCE_ACTION_CASCADE
			if profile == "cascade-overlap" {
				fk.GetForeignKey().ChildFieldIds = []int32{1}
			}
		}
		fk.Deferrable, fk.InitiallyDeferred = true, true
		switch profile {
		case "self-restrict":
			fk.GetForeignKey().OnUpdate = pb.ReferenceAction_REFERENCE_ACTION_RESTRICT
		case "self-cascade":
			fk.GetForeignKey().OnUpdate = pb.ReferenceAction_REFERENCE_ACTION_CASCADE
		}
		table.Constraints = append([]*pb.Constraint{fk}, table.Constraints...)
		if profile == "cascade-final" {
			table.Constraints = append(table.Constraints, &pb.Constraint{Id: checkID, Name: "small_parent",
				Definition: &pb.Constraint_Check{Check: &pb.CheckConstraint{Predicate: codecCall(pb.Function_FUNCTION_LESS, codecColumn(2), cascadeLiteral(3))}}})
		}
	}
	paired := inbound || strings.HasPrefix(profile, "child-")
	tables := []*storage.CatalogTable{table}
	var peer testBinding
	if paired {
		e.control.policy.Acquisitions = 128
		source := "self-update"
		if inbound {
			source = "right"
		}
		if joint {
			source = "left"
		}
		_, peer = writeNamedFlatRoots(t, e, flatWriter{binding: e.tables.OrdersV2, dir: t.TempDir(), profile: source})
		other := ggTable(e, peer)
		other.Acl = []*pb.Grant{{Principal: testPBPrincipal(caller), Permission: pb.TablePermission_TABLE_PERMISSION_READ}}
		if joint {
			other.Acl[0].Permission = pb.TablePermission_TABLE_PERMISSION_READ_WRITE
		}
		if profile == "child-unreadable" {
			other.Acl = nil
		}
		parent, child, id := other, table, peer.TableID
		if inbound {
			parent, child, id = table, other, base.TableID
		} else {
			parent.Constraints = []*pb.Constraint{ckPK("00000000-0000-4000-8000-000000000059", "parent_pk", 1)}
		}
		fk := ckFK(fkID, "parent_fk", id, parent.Constraints[0].Id, pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION)
		fk.Deferrable, fk.InitiallyDeferred = true, true
		if !inbound || profile == "parent-cascade" || joint {
			fk.GetForeignKey().OnUpdate = pb.ReferenceAction_REFERENCE_ACTION_CASCADE
		} else if profile == "parent-restrict" {
			fk.GetForeignKey().OnUpdate = pb.ReferenceAction_REFERENCE_ACTION_RESTRICT
		}
		child.Constraints = append([]*pb.Constraint{fk}, child.Constraints...)
		tables = append(tables, other)
	}
	now := e.fb.clock.Now()
	head := e.publish(now, tables...)
	e.fb.seed(head.Rel, head.Raw)
	e.access.use(ckAccess(t, e.access))
	c := ccCase{t: t, e: e.rcEnv, p: attachTableResolver(t, e), principal: caller}
	var oldIndex []model.ObjectRef
	if indexed {
		for _, tb := range tables {
			var extra []string
			if multi {
				extra = append(extra, tb.Constraints[1].Id)
			}
			refs := seedRewriteIndex(t, e, &c, tb, extra...)
			if tb == table {
				oldIndex = refs
			}
		}
		head = e.publish(now, tables...)
		e.fb.seed(head.Rel, head.Raw)
	}
	ctx := auth.WithPrincipal(t.Context(), caller)
	cred := e.access.credential(caller)
	name := model.NewTableName(base.Namespace, base.Table)
	u := &pb.Update{Table: ccIdent(name), Assignments: []*pb.Assignment{{FieldId: 1, Value: codecColumn(2)}, {FieldId: 2, Value: codecColumn(1)}}}
	if profile == "miss" {
		u.Predicate = codecCall(pb.Function_FUNCTION_EQUAL, codecColumn(1), cascadeLiteral(999))
	}
	if profile == "null" {
		v := cascadeLiteral(1)
		v.GetLiteral().Value = &pb.Scalar_Null{Null: &pb.Null{}}
		u.Assignments[0].Value = v
	}
	if profile == "identity" {
		u.Assignments = []*pb.Assignment{{FieldId: 2, Value: codecColumn(2)}}
	}
	if self || inbound {
		u.Assignments = []*pb.Assignment{{FieldId: 1, Value: codecColumn(3)}}
		if profile == "self-orphan" {
			u.Assignments = []*pb.Assignment{{FieldId: 2, Value: cascadeLiteral(3)}}
		} else if profile == "parent-orphan" {
			u.Predicate = codecCall(pb.Function_FUNCTION_EQUAL, codecColumn(1), cascadeLiteral(2))
			u.Assignments = []*pb.Assignment{{FieldId: 1, Value: cascadeLiteral(3)}}
		}
	} else if paired {
		value := int64(1)
		if profile == "child-orphan" {
			value = 3
		}
		u.Assignments = []*pb.Assignment{{FieldId: 1, Value: cascadeLiteral(value)}}
	}
	if cascade {
		u.Predicate = codecCall(pb.Function_FUNCTION_EQUAL, codecColumn(1), cascadeLiteral(1))
		u.Assignments = []*pb.Assignment{{FieldId: 1, Value: cascadeLiteral(3)}}
		switch profile {
		case "cascade-local":
			u.Assignments[0].Value = cascadeLiteral(2)
		case "cascade-conflict":
			u.Assignments = append(u.Assignments, &pb.Assignment{FieldId: 2, Value: codecColumn(2)})
		case "cascade-orphan":
			u.Assignments[0].FieldId = 2
		}
	}
	if joint {
		key := int64(1)
		if profile == "parent-joint-miss" {
			key = 99
		}
		u.Predicate = codecCall(pb.Function_FUNCTION_EQUAL, codecColumn(1), cascadeLiteral(key))
		u.Assignments = []*pb.Assignment{{FieldId: 1, Value: cascadeLiteral(4)}}
		if profile == "parent-joint-identity" {
			u.Assignments[0].Value = codecColumn(1)
		}
	}
	ops := []*pb.Operation{{Operation: &pb.Operation_Update{Update: u}}}
	if sequence {
		mode := &pb.SetConstraintMode{Mode: pb.ConstraintMode_CONSTRAINT_MODE_DEFERRED,
			Constraints: []*pb.ConstraintReference{{TableUuid: base.TableID.String(), ConstraintId: table.Constraints[0].Id}}}
		later := mode.CloneVT()
		later.Mode = pb.ConstraintMode_CONSTRAINT_MODE_IMMEDIATE
		first, second := int64(1), int64(2)
		if profile == "sequence-miss" {
			first, second = 98, 99
		}
		u.Predicate = codecCall(pb.Function_FUNCTION_EQUAL, codecColumn(1), cascadeLiteral(first))
		u.Assignments = []*pb.Assignment{{FieldId: 1, Value: cascadeLiteral(2)}}
		repair := u.CloneVT()
		repair.Predicate = codecCall(pb.Function_FUNCTION_EQUAL, codecColumn(1), cascadeLiteral(second))
		repair.Assignments[0].Value = codecColumn(3)
		ops = []*pb.Operation{{Operation: &pb.Operation_ConstraintMode{ConstraintMode: mode}}, ops[0],
			{Operation: &pb.Operation_Update{Update: repair}}, {Operation: &pb.Operation_ConstraintMode{ConstraintMode: later}}}
		if profile == "sequence-early" {
			ops[2], ops[3] = ops[3], ops[2]
		}
		if deleting {
			key := int64(2)
			if profile == "sequence-delete-miss" {
				key = 99
			}
			remove := &pb.Operation{Operation: &pb.Operation_Delete{Delete: &pb.Delete{Table: ccIdent(name),
				Predicate: codecCall(pb.Function_FUNCTION_EQUAL, codecColumn(1), cascadeLiteral(key))}}}
			ops = []*pb.Operation{ops[0], remove, ops[3], remove.CloneVT()}
			if profile == "sequence-delete-all" {
				ops[3].GetDelete().Predicate = nil
			} else if profile == "sequence-delete-single" {
				ops = ops[:3]
			}
		} else if appending {
			one, parent, next := cascadeLiteral(1).GetLiteral(), cascadeLiteral(9).GetLiteral(), cascadeLiteral(3).GetLiteral()
			b := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "id", Type: one.Type},
				{Label: "parent", Type: parent.Type}, {Label: "next_id", Type: next.Type}}}, Rows: []*pb.Row{{Values: []*pb.Scalar{one, parent, next}}}}
			add := &pb.Operation{Operation: &pb.Operation_Append{Append: &pb.Append{Table: ccIdent(name), Source: &pb.DataSource{Source: &pb.DataSource_Rows{Rows: b}}}}}
			repair.Predicate = codecCall(pb.Function_FUNCTION_EQUAL, codecColumn(2), cascadeLiteral(9))
			d := &pb.Delete{Table: ccIdent(name), Predicate: codecCall(pb.Function_FUNCTION_EQUAL, codecColumn(1), cascadeLiteral(1))}
			ops = []*pb.Operation{ops[0], add, ops[2], ops[3], {Operation: &pb.Operation_Delete{Delete: d}}}
			if queryAppend {
				q := &pb.QueryPlan{Select: []*pb.Projection{{Label: "id", Expression: cascadeLiteral(1)},
					{Label: "parent", Expression: cascadeLiteral(9)}, {Label: "next_id", Expression: cascadeLiteral(3)}}}
				add.GetAppend().Source = &pb.DataSource{Source: &pb.DataSource_Query{Query: q}}
				if selfQuery {
					q.From = &pb.Relation{Source: &pb.Relation_Table{Table: &pb.Scan{Table: ccIdent(name)}}}
					if constantPage {
						q.Limit = new(uint64(1))
					} else {
						q.Select[0].Expression, q.Select[1].Expression = codecColumn(1), codecColumn(2)
					}
					q.Filter = codecCall(pb.Function_FUNCTION_EQUAL, codecColumn(2), cascadeLiteral(9))
					if fallback {
						q.Filter = nil
						q.Select[1].Expression = codecCall(pb.Function_FUNCTION_COALESCE, codecColumn(2), cascadeLiteral(0))
						q.OrderBy = []*pb.Ordering{{Expression: q.Select[1].Expression.CloneVT(), Direction: pb.Direction_DIRECTION_DESCENDING, Nulls: pb.NullOrder_NULL_ORDER_LAST}}
						if nullTiebreak {
							q.Select[1].Expression = codecColumn(2)
							q.OrderBy = append(q.OrderBy, &pb.Ordering{Expression: codecCall(pb.Function_FUNCTION_IS_NULL, codecColumn(2)),
								Direction: pb.Direction_DIRECTION_ASCENDING, Nulls: pb.NullOrder_NULL_ORDER_LAST})
						}
						if profile == "sequence-append-query-null-first" {
							absent := cascadeLiteral(0)
							absent.GetLiteral().Value = &pb.Scalar_Null{Null: &pb.Null{}}
							q.Select[1].Expression = codecColumn(2)
							q.OrderBy[0].Expression = codecCall(pb.Function_FUNCTION_COALESCE, absent, codecColumn(2))
						}
					}
					if groupConstant {
						q.Filter, q.GroupBy, q.Offset = nil, []*pb.Expression{codecColumn(2)}, 1
					}
					if groupPrefix {
						q.Filter, q.GroupBy = nil, []*pb.Expression{codecColumn(2), codecColumn(1)}
						q.Select[1].Expression = codecColumn(2)
						q.OrderBy = []*pb.Ordering{{Expression: codecColumn(2), Direction: pb.Direction_DIRECTION_DESCENDING, Nulls: pb.NullOrder_NULL_ORDER_LAST}}
					}
					if rankedCount {
						q.Filter, q.GroupBy = nil, []*pb.Expression{codecColumn(1)}
						q.Select[0].Expression = codecCall(pb.Function_FUNCTION_COUNT)
						q.OrderBy = []*pb.Ordering{{Expression: q.Select[0].Expression.CloneVT(), Direction: pb.Direction_DIRECTION_ASCENDING, Nulls: pb.NullOrder_NULL_ORDER_LAST}}
					}
					if globalPage || groupPage {
						q.Select[0].Expression = codecCall(pb.Function_FUNCTION_COUNT)
						q.Select[1].Expression = codecCall(pb.Function_FUNCTION_MAX, codecColumn(2))
						q.Limit = new(uint64(1))
						if profile == "sequence-append-query-aggregate-presence" {
							unit := cascadeLiteral(1)
							unit.GetLiteral().Type.Kind = &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT32}
							q.Select[0].Expression = codecCall(pb.Function_FUNCTION_SUM, unit)
							q.Select[2].Expression = codecCall(pb.Function_FUNCTION_MIN, cascadeLiteral(3))
							q.OrderBy = []*pb.Ordering{{Expression: codecCall(pb.Function_FUNCTION_IS_NOT_NULL, q.Select[1].Expression.CloneVT()),
								Direction: pb.Direction_DIRECTION_DESCENDING, Nulls: pb.NullOrder_NULL_ORDER_LAST}}
						}
						if groupPage {
							q.Filter, q.GroupBy = nil, []*pb.Expression{codecColumn(2)}
							q.OrderBy = []*pb.Ordering{{Expression: codecColumn(2), Direction: pb.Direction_DIRECTION_DESCENDING, Nulls: pb.NullOrder_NULL_ORDER_LAST}}
							if profile == "sequence-append-query-having" {
								q.Having = codecCall(pb.Function_FUNCTION_EQUAL, q.Select[1].Expression.CloneVT(), cascadeLiteral(9))
								q.OrderBy[0].Direction = pb.Direction_DIRECTION_ASCENDING
							}
						}
					}
					u.Assignments = []*pb.Assignment{{FieldId: 2, Value: cascadeLiteral(9)}}
					d.Predicate = codecCall(pb.Function_FUNCTION_EQUAL, codecColumn(3), cascadeLiteral(2))
					ops = []*pb.Operation{ops[0], {Operation: &pb.Operation_Update{Update: u}}, add, ops[4], ops[2], ops[3]}
					if emptyQuery {
						ops = []*pb.Operation{add}
						if profile == "sequence-append-query-zero" {
							q.Filter, q.Limit = nil, new(uint64)
						}
					}
				}
			}
			switch profile {
			case "sequence-append-early":
				ops[2], ops[3] = ops[3], ops[2]
			case "sequence-append-empty":
				b.Rows, ops = nil, []*pb.Operation{add}
			case "sequence-append-columns":
				b.Schema.Columns[1].Label = "other"
			}
		} else if mixed {
			eq := func(field int32) *pb.Expression {
				return codecCall(pb.Function_FUNCTION_EQUAL, codecColumn(field), cascadeLiteral(2))
			}
			d := &pb.Delete{Table: ccIdent(name), Predicate: codecCall(pb.Function_FUNCTION_AND, eq(1), eq(3))}
			remove := &pb.Operation{Operation: &pb.Operation_Delete{Delete: d}}
			switch profile {
			case "sequence-mixed-first":
				d.Predicate = eq(1)
				ops = []*pb.Operation{ops[0], remove, ops[1], ops[3]}
			case "sequence-mixed-early":
				ops = []*pb.Operation{ops[0], ops[1], ops[3], remove}
			default:
				if profile == "sequence-mixed-empty" {
					d.Predicate = nil
				}
				ops = []*pb.Operation{ops[0], ops[1], remove, ops[2], ops[3]}
			}
		}
	}
	var declaredReads []model.TableName
	if selfQuery {
		declaredReads = []model.TableName{name}
	}
	cmd := c.executeSets(declaredReads, []model.TableName{name}, ops...)
	command := cmd.Command()
	definitions := len(table.Constraints)
	if paired {
		definitions += len(tables[1].Constraints)
	}
	args := integrity.UpdatePlanArgs{Store: c.p.s, Request: command.Request(),
		Credential: cred, Limits: integrity.UpdateRuleLimits{Tables: len(tables), Definitions: definitions}}
	if joint {
		c.checkJointUpdate(e, args, tables, profile, mode)
		return
	}
	planner := integrity.PlanIsolatedUpdate
	if sequence {
		planner = integrity.PlanUpdateSequence
	}
	if mixed {
		if other, err := planner(ctx, args); other != nil || fakeTypeOf(err) != errors.TypeUnsupportedOperation {
			t.Fatal("UPDATE-only writer accepted a DELETE", err)
		}
		planner = integrity.PlanMixedSequence
	}
	if deleting {
		if p, err := integrity.PlanMixedSequence(ctx, args); p != nil || fakeTypeOf(err) != errors.TypeUnsupportedOperation {
			t.Fatal("mixed profile accepted DELETE-only sequence", err)
		}
		planner = integrity.PlanDeleteSequence
	}
	if appending {
		if got, err := integrity.PlanMixedSequence(ctx, args); got != nil || fakeTypeOf(err) != errors.TypeUnsupportedOperation {
			t.Fatal("mixed UPDATE/DELETE profile accepted APPEND", err)
		}
		planner = integrity.PlanAppendSequence
		if queryAppend {
			if got, err := planner(ctx, args); got != nil || fakeTypeOf(err) != errors.TypeUnsupportedOperation {
				t.Fatal("inline writer accepted a query", err)
			}
			planner = integrity.PlanQueryAppendSequence
		}
	}
	if indexed {
		if v, err := planner(ctx, args); v != nil || fakeTypeOf(err) != errors.TypeUnsupportedOperation {
			t.Fatal("ordinary writer accepted an indexed target", err)
		}
		planner = integrity.PlanScanUpdate
		if queryAppend {
			planner = integrity.PlanScanQueryAppendSequence
		} else if appending {
			planner = integrity.PlanScanAppendSequence
		} else if mixed {
			planner = integrity.PlanScanMixedSequence
		} else if deleting {
			planner = integrity.PlanScanDeleteSequence
		} else if sequence {
			planner = integrity.PlanScanUpdateSequence
		}
	}
	if self {
		if v, err := planner(ctx, args); v != nil || fakeTypeOf(err) != errors.TypeUnsupportedOperation {
			t.Fatalf("isolated writer accepted a self-FK: %v", err)
		}
		planner = integrity.PlanSelfUpdate
		if indexed && !cascade {
			if got, err := planner(ctx, args); got != nil || fakeTypeOf(err) != errors.TypeUnsupportedOperation {
				t.Fatal("ordinary self writer accepted indexed target", err)
			}
			planner = integrity.PlanScanSelfUpdate
		}
	}
	var plan *integrity.UpdatePlan
	var err error
	if paired {
		pairPlanner := integrity.PlanChildUpdate
		if inbound {
			pairPlanner = integrity.PlanParentUpdate
		}
		if indexed {
			if v, err := pairPlanner(ctx, args, model.NewTableName(peer.Namespace, peer.Table)); v != nil || fakeTypeOf(err) != errors.TypeUnsupportedOperation {
				t.Fatal("ordinary paired writer accepted an indexed target", err)
			}
			pairPlanner = integrity.PlanScanChildUpdate
			if inbound {
				pairPlanner = integrity.PlanScanParentUpdate
			}
		}
		if v, err := pairPlanner(ctx, args, name); v != nil || fakeTypeOf(err) != errors.TypeUnsupportedOperation {
			t.Fatalf("paired planner accepted the target as its own peer: %v", err)
		}
		plan, err = pairPlanner(ctx, args, model.NewTableName(peer.Namespace, peer.Table))
	} else if cascade {
		edges := 2
		if profile == "cascade-limit" || profile == "cascade-local" {
			edges = 1
		}
		cascadePlanner := integrity.PlanSelfCascadeUpdate
		if indexed {
			if got, err := cascadePlanner(ctx, args, edges); got != nil || fakeTypeOf(err) != errors.TypeUnsupportedOperation {
				t.Fatal("ordinary cascade writer accepted indexed target", err)
			}
			cascadePlanner = integrity.PlanScanSelfCascadeUpdate
		}
		plan, err = cascadePlanner(ctx, args, edges)
	} else {
		plan, err = planner(ctx, args)
	}
	if profile == "self-cascade" || profile == "parent-cascade" {
		if plan != nil || fakeTypeOf(err) != errors.TypeUnsupportedOperation {
			t.Fatalf("%s: direct writer accepted CASCADE: %v", profile, err)
		}
		return
	}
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
	reg := w.Pinned().Registration
	wantReads := []model.TableID{base.TableID}
	if paired {
		wantReads = append(wantReads, peer.TableID)
		slices.SortFunc(wantReads, model.TableID.Compare)
	}
	if !slices.Equal(reg.Dependencies.Reads.Copy(), wantReads) || reg.Dependencies.Writes.Len() != 1 || reg.Dependencies.Writes.Get(0) != base.TableID {
		t.Fatal("UPDATE registration did not bind the exact readers and sole writer")
	}
	deadline := now.Add(time.Minute)
	n := nativePreviewArgs(t, e, catalog.PinArgs{Credential: cred, Deadline: deadline}, crClient)
	compiler, err := compile.New(ctx, compile.Limits{Nodes: 32, Depth: 6})
	if err != nil {
		t.Fatal(err)
	}
	read := integrity.RewriteRead{MaintenanceRead: integrity.MaintenanceRead{Tables: n.Tables, Credential: cred, Deadline: deadline,
		CloseTimeout: time.Second}, Compiler: compiler, Database: n.Database}
	if profile == "confirm-baseline" {
		pin := w.Pinned()
		view := pin.View
		tb, ok := view.Snapshot.GetTables().Get(name)
		if !ok {
			t.Fatal("index base missing from registration")
		}
		ptr := view.Pointer
		img, err := n.Tables.CaptureFlat(ctx, c.p.s, tableio.MetadataRead{Table: tb, Snapshot: ptr.SnapshotID,
			Record: model.NewObjectKey(ptr.Snapshot.Location, ptr.Snapshot.Digest), Credential: cred, Deadline: deadline, CloseTimeout: time.Second})
		if err != nil {
			t.Fatal(err)
		}
		b, err := index.BuildLocalBaseline(ctx, index.BaselineArgs{Image: img.Image, Attempt: model.NewAttemptKey(reg.Transaction, reg.Attempt),
			Constraint: table.Constraints[0].Id, ManifestID: uuid.New(), RunID: uuid.New(), Rows: 2, Keys: 2, KeyBytes: 16,
			ManifestBytes: sizes.KiB * 4, RunBuffer: make([]byte, sizes.KiB*8)})
		if err != nil {
			t.Fatal(err)
		}
		files := b.Files()
		if len(files) != 2 {
			t.Fatal("missing index baseline files")
		}
		for _, f := range files {
			if err := c.p.s.RecordUploadOnce(ctx, catalog.UploadArgs{Registration: reg, Object: catalog.ClosureObject{Role: f.File.Role, Ref: f.Ref}}); err != nil {
				t.Fatal(err)
			}
			rel, err := genesisRel(e.genesis.Scope, f.Ref.Location)
			if err != nil {
				t.Fatal(err)
			}
			e.fb.seed(rel, f.Bytes)
		}
		b.Index.Manifest, b.Run, files[0].Ref = model.ObjectRef{}, model.ObjectRef{}, model.ObjectRef{}
		ref, raw, err := b.Confirm(ctx, c.p.s, reg, sizes.KiB*4)
		var inv storage.InventoryRecord
		if err != nil || inv.UnmarshalVT(raw) != nil || len(inv.Objects) != 2 || inv.TransactionId != string(reg.Transaction) ||
			inv.AttemptId != uint64(reg.Attempt) || ref.Size != int64(len(raw)) {
			t.Fatal("wrong prospective index inventory", err)
		}
		for i, f := range b.Files() {
			if inv.Objects[i].Location != f.Ref.Location || inv.Objects[i].Sha256 != codecHex(f.Ref.Digest) {
				t.Fatal("index confirmation used a caller-substituted descriptor")
			}
		}
		b.RunBytes[0] ^= 1
		if r, raw, err := b.Confirm(ctx, c.p.s, reg, sizes.KiB*4); err == nil || raw != nil || r != (model.ObjectRef{}) {
			t.Fatal("changed borrowed SSTable confirmed", err)
		}
		current, err := c.p.s.Current(ctx)
		if err != nil || current.Pointer != ptr {
			t.Fatal("index confirmation advanced the catalog pointer", err)
		}
		b.RunBytes[0] ^= 1
		replay := index.BaselineRead{Store: c.p.s, Tables: n.Tables, Credential: cred, Snapshot: ptr.SnapshotID,
			Record: model.NewObjectKey(ptr.Snapshot.Location, ptr.Snapshot.Digest), Deadline: deadline, CloseTimeout: time.Second}
		idx, err := b.Recheck(ctx, replay)
		if err != nil {
			t.Fatal(err)
		}
		tables := view.Snapshot.GetTables().Copy()
		tables[name] = tb.SetIndexes(immutable.NewSlice([]model.IndexRef{idx}))
		next := catalog.CatalogState{Tables: immutable.NewMap(tables), CreateGrants: view.Snapshot.GetCreateGrants(),
			Generation: view.Snapshot.GetGeneration(), GenerationProof: view.Snapshot.GetGenerationProof()}
		before, after, err := next.ProjectIndexEdit(ctx, catalog.IndexEdit{Base: view.Snapshot, Table: name, Index: idx})
		oldState, newState := ckStates(t, view.Snapshot.GetTables()), ckStates(t, next.Tables)
		if err != nil || before.State != ckDigest(t, oldState.state) || after.State != ckDigest(t, newState.state) ||
			before.State == after.State || before.Graph != after.Graph || before.Table.IndexDescriptorsSha256 == after.Table.IndexDescriptorsSha256 {
			t.Fatal("index-only candidate did not bind the exact before and after states", err)
		}
		table.Acl = nil
		revoked := e.publish(now, table)
		e.fb.seed(revoked.Rel, revoked.Raw)
		if idx, err := b.Recheck(ctx, replay); fakeTypeOf(err) != errors.TypeUnauthorized || idx != (model.IndexRef{}) {
			t.Fatal("held writer and confirmed bytes substituted for current READ", err)
		}
		return
	}
	stage := integrity.RewriteStaging{SnapshotID: 76543, TimestampMS: now.Add(time.Hour).UnixMilli(), Scope: nativeMutationStage(t, 2), FileBytes: 32 * sizes.KiB}
	build, err := w.Build(ctx, read, stage)
	if cascade && profile != "cascade-write" && profile != "cascade-orphan" {
		kind, id := errors.TypeConstraintViolation, ""
		switch profile {
		case "cascade-local":
			id = "00000000-0000-4000-8000-000000000057"
		case "cascade-final":
			id = checkID
		case "cascade-conflict":
			kind = errors.TypeCascadeConflict
		case "cascade-limit":
			kind = errors.TypeResourceExhausted
		case "cascade-overlap":
			kind = errors.TypeUnsupportedOperation
		}
		if build != nil || fakeTypeOf(err) != kind || id != "" && errors.Details(err).GetConstraintId() != id {
			t.Fatalf("%s: wrong cascade refusal: %v", profile, err)
		}
		return
	}
	if profile == "child-unreadable" {
		if build != nil || fakeTypeOf(err) != errors.TypeUnauthorized {
			t.Fatalf("dependency registration authorized a parent scan: %v", err)
		}
		return
	}
	if strings.HasSuffix(profile, "-restrict") || strings.HasSuffix(profile, "-orphan") {
		if build != nil || fakeTypeOf(err) != errors.TypeConstraintViolation || errors.Details(err).GetConstraintId() != fkID {
			t.Fatalf("%s: wrong registered UPDATE verdict: %v", profile, err)
		}
		return
	}
	if profile == "sequence-append-columns" {
		if build != nil || fakeTypeOf(err) != errors.TypeInvalidArgument {
			t.Fatal("inline APPEND accepted a substituted column", err)
		}
		return
	}
	if profile == "null" || profile == "sequence-early" || profile == "sequence-mixed-early" || profile == "sequence-append-early" {
		if build != nil || fakeTypeOf(err) != errors.TypeConstraintViolation || errors.Details(err).GetConstraintId() != table.Constraints[0].Id {
			t.Fatal("scan writer failed to enforce the indexed primary key", err)
		}
		return
	}
	if profile == "miss" || profile == "sequence-miss" || profile == "sequence-delete-miss" || profile == "sequence-append-empty" || emptyQuery {
		if err != nil || build != nil {
			t.Fatalf("%s: expected no build: %v", profile, err)
		}
		if current, err := c.p.s.Current(ctx); err != nil || current.Pointer != w.Pinned().View.Pointer {
			t.Fatalf("%s: no-op build did not preserve the registered head: %v", profile, err)
		}
		return
	}
	if err != nil || build == nil {
		t.Fatalf("registered UPDATE build: %v", err)
	}
	names, err := e.scope.IcebergAttempt(ctx, model.NewAttemptKey(x.id.Transaction, ticket.Attempt))
	if err != nil {
		t.Fatal(err)
	}
	var idx *index.Baseline
	var second *index.Baseline
	var spec integrity.RewriteIndexArgs
	validate := build.Validate
	if profile == "rewrite-baseline" || rebuild {
		spec = integrity.RewriteIndexArgs{Constraint: table.Constraints[0].Id, ManifestID: uuid.New(), RunID: uuid.New(),
			Rows: 2, Keys: 2, KeyBytes: 16, ManifestBytes: sizes.KiB * 4, RunBuffer: make([]byte, sizes.KiB*8)}
		var group integrity.RewriteIndexes
		last := spec
		if multi {
			last.Constraint = table.Constraints[1].Id
			last.ManifestID, last.RunID, last.RunBuffer = uuid.New(), uuid.New(), make([]byte, len(spec.RunBuffer))
			group = integrity.RewriteIndexes{Keys: []integrity.RewriteIndexArgs{spec, last}, Limit: sizes.MiB}
		}
		if !rebuild {
			if got, err := build.DeclareIndexed(ctx, read, spec, 1); err == nil || got != nil {
				t.Fatal("undersized combined inventory authorized declarations", err)
			}
		}
		if mode == restoreOne {
			x.pinned, x.ticket = w.Pinned(), ticket
			loc, err := names.IndexOutput(ctx, catalog.IndexFile{Table: name, Constraint: last.Constraint, ID: last.ManifestID, Role: catalog.RoleIndexManifest})
			if err != nil {
				t.Fatal(err)
			}
			on := e.fb.on(fakePut, ruIntent(&x, loc))
			mark := len(e.fb.events())
			held := e.fb.arm(fakeFault{Match: on, Hold: true})
			call := chGo(ctx, func() error {
				if multi {
					_, err := build.DeclareIndexes(ctx, read, group)
					return err
				}
				_, err := build.DeclareIndexed(ctx, read, spec, sizes.MiB)
				return err
			})
			held.InFlight()
			held.Respond(fakeLost)
			if err := call.wait(t); fakeTypeOf(err) != errors.TypeIndeterminateCommit {
				t.Fatal("lost indexed declaration returned a definite result", err)
			}
			copyBuild := *build
			if got, err := copyBuild.DeclareIndexed(ctx, read, spec, sizes.MiB); got != nil || fakeTypeOf(err) != errors.TypePreconditionFailed {
				t.Fatal("indexed declaration replayed after an uncertain send", err)
			}
			if err := copyBuild.DeclareOutputs(ctx, cred, sizes.MiB); fakeTypeOf(err) != errors.TypePreconditionFailed {
				t.Fatal("native declaration after uncertain index send", err)
			}
			if n := ocSince(x.e, mark).count(fakePut, on); n != 1 {
				t.Fatal("index manifest declaration sent", n, "times")
			}
			if ev := held.Apply(); ev.Status != 201 {
				t.Fatal("lost declaration could not land late", ev)
			}
			if v, err := copyBuild.ValidateIndexed(ctx, read, sizes.MiB); v != nil || fakeTypeOf(err) != errors.TypePreconditionFailed {
				t.Fatal("late upload intent substituted for a completed declaration pass", err)
			}
			return
		}
		if multi {
			if got, err := build.DeclareIndexed(ctx, read, spec, sizes.MiB); err == nil || got != nil {
				t.Fatal("declared an incomplete replacement set")
			}
			built, err := build.DeclareIndexes(ctx, read, group)
			if err != nil || len(built) != 2 {
				t.Fatal("combined cascade rebuild", err)
			}
			idx, second = &built[0], &built[1]
			var pk storage.IndexManifestRecord
			if pk.UnmarshalVT(second.Manifest) != nil || pk.ConstraintId != last.Constraint || pk.GetSnapshotId() != stage.SnapshotID ||
				len(pk.Runs) != 1 || pk.Runs[0].Entries != 2 || hex.EncodeToString(pk.Runs[0].MinimumKey) != "01030000000000000002" ||
				hex.EncodeToString(pk.Runs[0].MaximumKey) != "01030000000000000003" {
				t.Fatal("second manifest does not describe the new parent keys")
			}
		} else {
			idx, err = build.DeclareIndexed(ctx, read, spec, sizes.MiB)
		}
		if err != nil {
			t.Fatal("combined declaration pass", err)
		}
		if err := build.DeclareOutputs(ctx, cred, sizes.MiB); fakeTypeOf(err) != errors.TypePreconditionFailed {
			t.Fatal("native-only pass did not share the indexed declaration guard", err)
		}
		if !rebuild {
			if got, err := build.ValidateIndexed(ctx, read, sizes.MiB); got != nil || err == nil {
				t.Fatal("combined declarations alone produced a receipt before any payload was uploaded", err)
			}
		}
		if rebuild {
			validate = build.ValidateIndexed
			count, minimum, maximum := uint64(1), "01030000000000000001", "01030000000000000001"
			empty := profile == "sequence-mixed-empty" || profile == "sequence-delete-all"
			if empty {
				if len(idx.Files()) != 1 || len(idx.RunBytes) != 0 {
					t.Fatal("empty indexed overwrite produced a count run")
				}
			} else if appending {
				count, minimum, maximum = 2, "01030000000000000002", "01030000000000000003"
			} else if inbound || sequence && !mixed && !deleting {
				count, maximum = 2, "01030000000000000002"
			} else if cascade {
				minimum, maximum = "01030000000000000003", "01030000000000000003"
				checkNativeIndexCount(t, idx.RunBytes, 3, 2)
			} else if self {
				checkNativeIndexCount(t, idx.RunBytes, 1, 2)
			} else {
				checkNativeIndexCount(t, idx.RunBytes, 1, 1)
			}
			var manifest storage.IndexManifestRecord
			if manifest.UnmarshalVT(idx.Manifest) != nil || manifest.GetSnapshotId() != stage.SnapshotID ||
				manifest.ConstraintId != table.Constraints[0].Id {
				t.Fatal("rebuilt manifest is not bound to the target constraint and new snapshot")
			}
			if empty && len(manifest.Runs) != 0 || !empty && (len(manifest.Runs) != 1 || manifest.Runs[0].Entries != count ||
				hex.EncodeToString(manifest.Runs[0].MinimumKey) != minimum || hex.EncodeToString(manifest.Runs[0].MaximumKey) != maximum) {
				t.Fatal("rebuilt index does not describe the target's new keys")
			}
			files := idx.Files()
			if multi {
				files = append(files, second.Files()...)
			}
			for _, f := range files {
				rel, err := genesisRel(e.genesis.Scope, f.Ref.Location)
				if err != nil {
					t.Fatal(err)
				}
				e.fb.seed(rel, f.Bytes)
			}
		}
	} else if err := build.DeclareOutputs(ctx, cred, sizes.MiB); err != nil {
		t.Fatal(err)
	}
	if v, err := validate(ctx, read, sizes.MiB); err == nil || v != nil {
		t.Fatal("UPDATE receipt before upload")
	}
	for _, file := range build.Files() {
		if !names.Matches(file.Object.Ref.Location, name, file.Object.Role) {
			t.Fatal("UPDATE output outside admitting attempt")
		}
		rel, err := genesisRel(e.genesis.Scope, file.Object.Ref.Location)
		if err != nil {
			t.Fatal(err)
		}
		e.fb.seed(rel, file.Bytes)
	}
	if ptr, ok := e.fb.object(currentRel); !ok || !bytes.Equal(ptr.Data, head.Raw) {
		t.Fatal("local UPDATE build published a pointer")
	}
	if profile == "rewrite-baseline" {
		var manifest storage.IndexManifestRecord
		if manifest.UnmarshalVT(idx.Manifest) != nil || manifest.GetSnapshotId() != stage.SnapshotID ||
			manifest.GetMetadata().GetLocation() == base.Metadata.Location || len(manifest.Runs) != 1 ||
			manifest.Runs[0].Entries != 1 || hex.EncodeToString(manifest.Runs[0].MinimumKey) != "0103000000000000005b" ||
			!bytes.Equal(manifest.Runs[0].MaximumKey, manifest.Runs[0].MinimumKey) {
			t.Fatal("index did not bind the new native snapshot")
		}
		reg := w.Pinned().Registration
		files := idx.Files()
		for _, f := range files {
			rel, err := genesisRel(e.genesis.Scope, f.Ref.Location)
			if err != nil {
				t.Fatal(err)
			}
			e.fb.seed(rel, f.Bytes)
		}
		native := build.Files()
		_, raw, err := c.p.s.ConfirmIndexedRewrite(ctx, catalog.IndexConfirmArgs{Registration: reg, Files: files, Limit: sizes.MiB}, native)
		var inventory storage.InventoryRecord
		if err != nil || inventory.UnmarshalVT(raw) != nil || len(inventory.Objects) != len(native)+2 {
			t.Fatal("incomplete UPDATE and baseline inventory", err)
		}
		if v, err := build.Validate(ctx, read, sizes.MiB); v != nil || fakeTypeOf(err) != errors.TypePreconditionFailed {
			t.Fatal("native-only receipt omitted declared index outputs", err)
		}
		var metadata model.ObjectRef
		for _, file := range native {
			if file.Object.Role == catalog.RoleIcebergMetadata {
				metadata = file.Object.Ref
			}
		}
		if metadata.Location != manifest.GetMetadata().GetLocation() || codecHex(metadata.Digest) != manifest.GetMetadata().GetSha256() {
			t.Fatal("manifest is not bound to the confirmed native metadata")
		}
		original := w.Pinned().View.Snapshot
		beforeTables := original.GetTables()
		target, ok := beforeTables.Get(name)
		if !ok {
			t.Fatal("missing admitted target")
		}
		tables := beforeTables.Copy()
		target = target.SetMetadata(metadata)
		tables[name] = target.SetIndexes(immutable.NewSlice([]model.IndexRef{idx.Index}))
		nextState := catalog.CatalogState{Tables: immutable.NewMap(tables), CreateGrants: original.GetCreateGrants(),
			Generation: original.GetGeneration(), GenerationProof: original.GetGenerationProof()}
		edit := catalog.IndexEdit{Base: original, Table: name, Index: idx.Index}
		pre, post, err := nextState.ProjectIndexedHead(ctx, edit, metadata)
		before, after := ckStates(t, beforeTables), ckStates(t, nextState.Tables)
		if err != nil || pre.State != ckDigest(t, before.state) || post.State != ckDigest(t, after.state) || pre.Graph != post.Graph ||
			pre.Table.IndexDescriptorsSha256 == post.Table.IndexDescriptorsSha256 || post.Table.GetMetadata().GetSha256() != codecHex(metadata.Digest) {
			t.Fatal("catalog edit did not bind the new head and rebuilt descriptor together", err)
		}
		if _, _, err := nextState.ProjectIndexEdit(ctx, edit); err == nil {
			t.Fatal("index-only edit accepted a native rewrite")
		}
		idx.RunBytes[0] ^= 1
		if got, err := build.ValidateIndexed(ctx, read, sizes.MiB); got != nil || err == nil {
			t.Fatal("mixed receipt accepted damaged original SSTable", err)
		}
		idx.RunBytes[0] ^= 1
		idx.Index = model.IndexRef{}
		v, err := build.ValidateIndexed(ctx, read, sizes.MiB)
		var receipt storage.ValidationRecord
		if err != nil || !bytes.Equal(v.Inventory, raw) || receipt.UnmarshalVT(v.Receipt) != nil ||
			receipt.Mode != storage.ValidationMode_VALIDATION_MODE_DATA || len(receipt.ValidatedTables) != 1 ||
			receipt.BaseTableStateSha256 != before.state || receipt.FinalTableStateSha256 != after.state ||
			!receipt.ValidatedTables[0].Before.EqualVT(pre.Table) || !receipt.ValidatedTables[0].After.EqualVT(post.Table) {
			t.Fatal("mixed receipt did not bind the exact checked head and index", err)
		}
		if indexed {
			x.pinned, x.ticket = w.Pinned(), ticket
			probe := prepareProbe{receiptProbe{v.InventoryRef, v.Inventory, v.Receipt, v.ConfirmStored}, v.PrepareStored,
				func() { v.Inventory[0] ^= 1; v.Receipt[0] ^= 1 }}
			pp := x.prepareDelayed(ctx, cred, probe)
			ptr := x.resolvePointerFault(ctx, pp, mode)
			cold := attachTableResolver(t, e)
			current, err := cold.s.Current(ctx)
			if err != nil || current.Pointer != ptr {
				t.Fatal("cold indexed UPDATE pointer", err)
			}
			tb, ok := current.Snapshot.GetTables().Get(name)
			want := before
			wantRows := mergeAssignedBatch(2, 91)
			if mode == restoreInstalled {
				want, wantRows = after, mergeAssignedBatch(91, 2)
			}
			if !ok || ckStates(t, current.Snapshot.GetTables()).state != want.state || tb.GetIndexes().Len() != 1 {
				t.Fatal("cold indexed UPDATE split native and index catalog state")
			}
			deadline := e.fb.clock.Now().Add(time.Minute)
			reader := nativePreviewArgs(t, e, catalog.PinArgs{Credential: cred, Deadline: deadline}, "cold-indexed-update")
			rows, err := reader.Tables.ReadFlatTable(ctx, cold.s, tableio.MetadataRead{Table: tb, Snapshot: ptr.SnapshotID,
				Record: model.NewObjectKey(ptr.Snapshot.Location, ptr.Snapshot.Digest), Credential: cred, Deadline: deadline, CloseTimeout: time.Second})
			if err != nil || !rows.Batch.Wire().EqualVT(wantRows) {
				t.Fatal("cold UPDATE rows disagree with resolved index state", err)
			}
			pin := catalog.PinArgs{Kind: catalog.PinCursor, Snapshot: x.pinned.View.Pointer.SnapshotID, Principal: caller,
				Credential: cred, Sources: immutable.NewSlice([]model.TableID{base.TableID})}
			dir := catalog.OutputDirectory{Table: name, Attempt: model.NewAttemptKey(x.id.Transaction, ticket.Attempt)}
			checkUpdateCollection(t, e, cold, updateCollection{build: build, index: files, original: append(oldIndex, base.Metadata),
				mode: mode, pin: pin, dir: dir})
			return
		}
		table.Acl = nil
		next := e.publish(e.fb.clock.Now(), table)
		e.fb.seed(next.Rel, next.Raw)
		if got, err := build.ValidateIndexed(ctx, read, sizes.MiB); got != nil || fakeTypeOf(err) != errors.TypeUnauthorized {
			t.Fatal("an existing child or writer registration replaced fresh READ", err)
		}
		return
	}
	if mode == restoreOne || strings.HasSuffix(profile, "-revoked") {
		tables[len(tables)-1].Acl = nil
		head = e.publish(e.fb.clock.Now(), tables...)
		e.fb.seed(head.Rel, head.Raw)
		if got, err := validate(ctx, read, sizes.MiB); got != nil || fakeTypeOf(err) != errors.TypeUnauthorized {
			t.Fatalf("registered UPDATE validation ignored current grant: %v", err)
		}
		return
	}
	v, err := validate(ctx, read, sizes.MiB)
	if err != nil {
		t.Fatal(err)
	}
	if multi {
		second.RunBytes[0] ^= 1
		got, err := validate(ctx, read, sizes.MiB)
		second.RunBytes[0] ^= 1
		if got != nil || err == nil {
			t.Fatal("validation ignored damaged second run")
		}
	}
	var receipt storage.ValidationRecord
	if err := receipt.UnmarshalVT(v.Receipt); err != nil || len(receipt.ValidatedTables) != 1 || receipt.ValidatedTables[0].TableUuid != base.TableID.String() ||
		len(receipt.EffectiveWrites) != 1 || len(receipt.EffectiveReads) != len(wantReads) ||
		receipt.EffectiveWrites[0].TableUuid != base.TableID.String() || receipt.TransactionId != string(x.id.Transaction) ||
		receipt.AttemptId != uint64(ticket.Attempt) || receipt.BaseTableStateSha256 == receipt.FinalTableStateSha256 {
		t.Fatalf("wrong UPDATE validation receipt: %v", err)
	}
	for i, id := range wantReads {
		if receipt.EffectiveReads[i].GetTableUuid() != id.String() {
			t.Fatal("UPDATE receipt did not bind the exact registered read set")
		}
	}
	if indexed && receipt.ValidatedTables[0].Before.IndexDescriptorsSha256 == receipt.ValidatedTables[0].After.IndexDescriptorsSha256 {
		t.Fatal("receipt did not bind descriptor removal")
	}
	x.pinned, x.ticket = w.Pinned(), ticket
	probe := prepareProbe{receiptProbe{v.InventoryRef, v.Inventory, v.Receipt, v.ConfirmStored}, v.PrepareStored,
		func() { v.Inventory[0] ^= 1; v.Receipt[0] ^= 1 }}
	pp := x.prepareDelayed(ctx, cred, probe)
	ptr := x.resolvePointerFault(ctx, pp, mode)
	cold := attachTableResolver(t, e)
	view, err := cold.s.Current(ctx)
	if err != nil || view.Pointer != ptr {
		t.Fatalf("wrong cold UPDATE record: %v", err)
	}
	target, ok := view.Snapshot.GetTables().Get(name)
	if !ok || target.GetID() != base.TableID || target.GetConstraints().Len() != len(table.Constraints) {
		t.Fatal("UPDATE changed target identity or lost its primary key")
	}
	if indexed {
		refs := target.GetIndexes()
		if mode == restoreInstalled && rebuild {
			expected := []model.IndexRef{idx.Index}
			if multi {
				expected = append(expected, second.Index)
			}
			if refs.Len() != len(expected) {
				t.Fatal("cold indexed UPDATE lost a descriptor")
			}
			for i, ref := range expected {
				if refs.Get(i).ConstraintID != ref.ConstraintID || refs.Get(i).Manifest.Location != ref.Manifest.Location || refs.Get(i).Manifest.Digest != ref.Manifest.Digest {
					t.Fatal("cold FK-aware UPDATE did not install the rebuilt target descriptor")
				}
			}
		} else if mode != restoreInstalled {
			if refs.Len() != len(table.ConstraintIndexes) {
				t.Fatal("abandoned rewrite changed descriptor count")
			}
			for i, ref := range table.ConstraintIndexes {
				if refs.Get(i).ConstraintID != ref.ConstraintId || refs.Get(i).Manifest.Location != ref.ManifestLocation || codecHex(refs.Get(i).Manifest.Digest) != ref.ManifestSha256 {
					t.Fatal("abandoned rewrite changed a base descriptor")
				}
			}
		} else if refs.Len() != 0 {
			t.Fatal("cold row head and index descriptors did not change atomically")
		}
	}
	if paired {
		other, ok := view.Snapshot.GetTables().Get(model.NewTableName(peer.Namespace, peer.Table))
		if !ok || other.GetID() != peer.TableID || other.GetMetadata().Location != peer.Metadata.Location ||
			other.GetMetadata().Digest != peer.Metadata.Digest {
			t.Fatal("UPDATE replaced its read-only dependency")
		}
		if indexed {
			idx, old := other.GetIndexes(), tables[1].ConstraintIndexes[0]
			if idx.Len() != 1 || idx.Get(0).ConstraintID != old.ConstraintId || idx.Get(0).Manifest.Location != old.ManifestLocation ||
				codecHex(idx.Get(0).Manifest.Digest) != old.ManifestSha256 {
				t.Fatal("UPDATE altered its read-only FK peer's index")
			}
		}
	}
	if profile == "swap" && !indexed {
		pin := catalog.PinArgs{Kind: catalog.PinCursor, Snapshot: x.pinned.View.Pointer.SnapshotID, Principal: caller,
			Credential: cred, Sources: immutable.NewSlice([]model.TableID{base.TableID})}
		dir := catalog.OutputDirectory{Table: name, Attempt: model.NewAttemptKey(x.id.Transaction, ticket.Attempt)}
		checkUpdateCollection(t, e, cold, updateCollection{build: build, original: []model.ObjectRef{base.Metadata}, mode: mode, pin: pin, dir: dir})
		cold = attachTableResolver(t, e)
	}
	deadline = e.fb.clock.Now().Add(time.Minute)
	reader := nativePreviewArgs(t, e, catalog.PinArgs{Credential: cred, Deadline: deadline}, "cold-update")
	selection := tableio.MetadataRead{Table: target, Snapshot: ptr.SnapshotID, Record: model.NewObjectKey(ptr.Snapshot.Location, ptr.Snapshot.Digest),
		Credential: cred, Deadline: deadline, CloseTimeout: time.Second}
	if (appending || deleting) && rebuild {
		if err := index.CheckStored(ctx, index.StoredCheck{Store: cold.s, Tables: reader.Tables, Read: selection,
			Constraint: spec.Constraint, Rows: 2, Keys: 2, KeyBytes: 16, RunBuffer: make([]byte, sizes.KiB*8)}); err != nil {
			t.Fatalf("cold %s index differs from the resolved rows: %v", profile, err)
		}
	}
	rows, err := reader.Tables.ReadFlatTable(ctx, cold.s, selection)
	if deleting && mode == restoreInstalled {
		if profile == "sequence-delete-all" {
			if err != nil || rows.Batch.NumRows() != 0 || !rows.Batch.ResultSchema().MatchesTable(rows.Schema) {
				t.Fatal("wrong cold DELETE-all image", err)
			}
			return
		}
		if err != nil || rows.Batch.NumRows() != 1 {
			t.Fatal("wrong repeated DELETE survivor count", err)
		}
		v := rows.Batch.Wire().Rows[0].Values
		if len(v) != 3 || v[0].GetInteger() != 1 || v[1].GetInteger() != 1 || v[2].GetInteger() != 2 {
			t.Fatal("wrong repeated DELETE survivor")
		}
		return
	}
	if appending && mode == restoreInstalled {
		if err != nil || rows.Batch.NumRows() != 2 {
			t.Fatal("cold APPEND sequence has wrong row count", err)
		}
		want := map[[3]int64]bool{{2, 1, 1}: true, {3, 9, 3}: true}
		for _, row := range rows.Batch.Wire().Rows {
			k := [3]int64{row.Values[0].GetInteger(), row.Values[1].GetInteger(), row.Values[2].GetInteger()}
			if !want[k] {
				t.Fatal("unexpected cold APPEND sequence row", k)
			}
			delete(want, k)
		}
		return
	}
	if mixed && mode == restoreInstalled {
		if err != nil {
			t.Fatal(err)
		}
		if profile == "sequence-mixed-empty" {
			if rows.Batch.NumRows() != 0 || len(rows.Batch.Wire().Schema.Columns) != 3 {
				t.Fatal("delete-all lost the schema or retained rows")
			}
			return
		}
		if rows.Batch.NumRows() != 1 {
			t.Fatal("expected exactly one survivor", rows.Batch.NumRows())
		}
		id := int64(1)
		if profile == "sequence-mixed-first" {
			id = 2
		}
		vals := rows.Batch.Wire().Rows[0].Values
		if len(vals) != 3 || vals[0].GetInteger() != id || vals[1].GetInteger() != 1 || vals[2].GetInteger() != id {
			t.Fatal("cold survivor differs from the ordered overlay")
		}
		return
	}
	if self || inbound || sequence {
		if err != nil || rows.Batch.NumRows() != 2 {
			t.Fatalf("%s: cold UPDATE read: %v", profile, err)
		}
		seen := map[int64]bool{}
		for _, row := range rows.Batch.Wire().Rows {
			id := row.Values[0].GetInteger()
			if cascade {
				wantParent, next := int64(1), 3-id
				valid := id == 1 || id == 2
				if mode == restoreInstalled {
					wantParent, next, valid = 3, id-1, id == 2 || id == 3
				}
				if seen[id] || !valid || row.Values[1].GetInteger() != wantParent || row.Values[2].GetInteger() != next {
					t.Fatal("cold self cascade exposed an incorrect direct or induced update")
				}
				seen[id] = true
				continue
			}
			next := 3 - id
			if mode == restoreInstalled {
				next = id
			}
			if seen[id] || (id != 1 && id != 2) || row.Values[1].GetInteger() != 1 || row.Values[2].GetInteger() != next {
				t.Fatalf("%s: wrong cold UPDATE rows after pointer fault %v", profile, mode)
			}
			seen[id] = true
		}
		return
	}
	want := mergeAssignedBatch(2, 91)
	if paired && mode == restoreInstalled {
		want = mergeAssignedBatch(1, 91)
	}
	if mode == restoreInstalled && profile == "swap" {
		want = mergeAssignedBatch(91, 2)
	}
	if err != nil || !rows.Batch.Wire().EqualVT(want) {
		t.Fatalf("wrong committed UPDATE pair after pointer fault %v: %v", mode, err)
	}
}

// updateCollection carries the actual writer outputs, resolved schedule and original reader selection.
type updateCollection struct {
	build    *integrity.RewriteBuild
	index    []catalog.IndexPayload
	original []model.ObjectRef
	mode     restoreFixtureMode
	pin      catalog.PinArgs
	dir      catalog.OutputDirectory
}

// checkUpdateCollection nominates every new output and the original metadata and index files after grace and resolution.
// The winning child's parent metadata survives history expiry until the historical reader releases it, not
// because it is named in the child's audit log. A loser retains
// the original current metadata and none of its new outputs. A second Store must recover the seal before deletion.
func checkUpdateCollection(t *testing.T, e *ggEnv, p rcProcess, check updateCollection) {
	t.Helper()
	var outputs []model.ObjectRef
	for _, file := range check.build.Files() {
		outputs = append(outputs, file.Object.Ref)
	}
	for _, file := range check.index {
		outputs = append(outputs, file.Ref)
	}
	discovered, err := p.s.DiscoverOutputs(t.Context(), check.dir, len(outputs))
	if err != nil || !slices.Equal(discovered.Copy(), ggSorted(outputs)) {
		t.Fatalf("attempt listing differs from native outputs: got %v, want %v: %v", discovered.Copy(), outputs, err)
	}
	claims := append(slices.Clone(check.original), discovered.Copy()...)
	if check.mode == restoreInstalled {
		e.fb.clock.Advance(ggWait - 20*time.Second)
		check.pin.Deadline = e.fb.clock.Now().Add(time.Minute)
		root := ptProtect(t, p, check.pin, 64, 1)
		e.fb.clock.Advance(20 * time.Second)
		if got, err := p.s.FenceDeletion(t.Context(), immutable.NewSlice(claims)); got.ID != "" || fakeTypeOf(err) != errors.TypePreconditionFailed {
			t.Fatalf("GC sealed a live historical reader's parent or a current UPDATE output: %v", err)
		}
		if err := root.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
	} else {
		e.fb.clock.Advance(ggWait)
	}
	fence, err := p.s.FenceDeletion(t.Context(), immutable.NewSlice(claims))
	if err != nil {
		t.Fatal(err)
	}
	discard, keep := outputs, check.original
	if check.mode == restoreInstalled {
		discard, keep = keep, discard
	}
	if msg := ggCheckSealed(t, e, fence, discard); msg != "" {
		t.Fatal(msg)
	}
	restart := attachTableResolver(t, e)
	sealed, err := restart.s.SealedDeletions(t.Context())
	if err != nil || sealed.Len() != 1 || sealed.Get(0).ID != fence.ID || sealed.Get(0).Digest != fence.Digest {
		t.Fatalf("fresh store did not recover exact sealed UPDATE plan: %v", err)
	}
	if err := restart.s.CompleteDeletion(t.Context(), sealed.Get(0)); err != nil {
		t.Fatal(err)
	}
	for _, ref := range discard {
		if e.exists(ref) {
			t.Fatal("sealed UPDATE object still present after completion")
		}
	}
	for _, ref := range keep {
		if !e.exists(ref) {
			t.Fatal("sweep deleted an object required by the winning catalog")
		}
	}
}

// TestProtectedUpdatePreview holds an old catalog selection while the head drops the matching data row.
// Actual native compute must use that old image and the current ACL, never old access or a replacement head.
func TestProtectedUpdatePreview(t *testing.T) {
	t.Parallel()
	e := newGGEnv(t, ggOptions{epoch: time.Now().UTC()})
	old, current := flatRoots(t, e, true)
	pin := e.cursor(2, old.TableID)
	ctx := auth.WithPrincipal(t.Context(), pin.Principal)
	grant := &pb.Grant{Principal: testPBPrincipal(pin.Principal), Permission: pb.TablePermission_TABLE_PERMISSION_READ}
	table := ggTable(e, old)
	table.Acl = []*pb.Grant{grant}
	key := ckPK("00000000-0000-4000-8000-000000000057", "row_pk", 1)
	deferred := ckUnique("00000000-0000-4000-8000-000000000056", "deferred_row_key", true, 1)
	deferred.InitiallyDeferred = true
	table.Constraints = []*pb.Constraint{deferred, key}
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
	c := nativePreviewArgs(t, e, pin, crClient)
	compiler, err := compile.New(ctx, compile.Limits{Nodes: 32, Depth: 8})
	if err != nil {
		t.Fatal(err)
	}
	cmd := rtQuery(t, pin.Principal, pin.Deadline).Command()
	w := cmd.Request().Wire()
	name := &pb.TableIdentifier{Namespace: old.Namespace, Name: old.Table}
	value := func(n int64) *pb.Expression {
		s := &pb.Scalar{Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}},
			Value: &pb.Scalar_Integer{Integer: n}}
		return &pb.Expression{Node: &pb.Expression_Literal{Literal: s}}
	}
	col := &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 1}}}}
	eq := &pb.Call{Function: pb.Function_FUNCTION_EQUAL, Arguments: []*pb.Expression{col, value(1)}}
	add := func(n int64) *pb.Expression {
		return &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_ADD,
			Arguments: []*pb.Expression{col, value(n)}}}}
	}
	u := &pb.Update{Table: name, Predicate: &pb.Expression{Node: &pb.Expression_Call{Call: eq}},
		Assignments: []*pb.Assignment{{FieldId: 1, Value: add(6)}}}
	w.ReadSet, w.Results = nil, nil
	w.WriteSet, w.Operations = []*pb.TableIdentifier{name}, []*pb.Operation{{Operation: &pb.Operation_Update{Update: u}}}
	req, err := model.FreezeRequest(ctx, pin.Principal, w)
	if err != nil {
		t.Fatal(err)
	}
	ref := view.Pointer.Snapshot
	a := integrity.UpdatePreviewArgs{Store: p.s, Tables: c.Tables, Compiler: compiler, Database: c.Database, Request: req,
		Snapshot: pin.Snapshot, Record: model.NewObjectKey(ref.Location, ref.Digest), Credential: pin.Credential,
		Deadline: pin.Deadline, CloseTimeout: time.Second}
	beforeRegs := len(ggRegistry(t, e).Registrations)
	limits := integrity.UpdateRuleLimits{Tables: 1, Definitions: 2}
	got, err := integrity.PreviewIsolatedUpdate(ctx, a, limits)
	if err != nil {
		t.Fatal(err)
	}
	id, record, selected := got.Selection()
	b, out, mask := got.Rows()
	if id != a.Snapshot || record != a.Record || selected.GetID() != old.TableID || selected.GetMetadata().Digest != old.Metadata.Digest ||
		b.NumRows() != 2 || out.NumRows() != 2 || mask.Len() != 2 || len(ggRegistry(t, e).Registrations) != beforeRegs {
		t.Fatal("preview was rebound, lost its row pairing or leaked a registration")
	}
	seen := map[int64]int{}
	after := out.Wire()
	for i, row := range b.Wire().Rows {
		n := row.Values[0].GetInteger()
		seen[n]++
		want := n
		if n == 1 {
			want = 7
		}
		if mask.Get(i) != (n == 1) || after.Rows[i].Values[0].GetInteger() != want {
			t.Fatal("preview does not match the old row at the same position")
		}
	}
	if seen[1] != 1 || seen[2] != 1 {
		t.Fatal("missing historical row or duplicate input")
	}
	build := integrity.UpdateBuildArgs{Tables: c.Tables, Credential: a.Credential, Deadline: a.Deadline, CloseTimeout: a.CloseTimeout,
		Attempt: model.NewAttemptKey(model.TransactionID(sha([]byte("fixture UPDATE"))), 1), SnapshotID: 76543,
		TimestampMS: time.Now().Add(time.Minute).UnixMilli(), Staging: nativeMutationStage(t, 2), FileBytes: 32 * sizes.KiB}
	ptr, _ := e.fb.object(currentRel)
	child, err := got.BuildReplacement(ctx, build)
	if err != nil || child == nil {
		t.Fatalf("local replacement: %v", err)
	}
	decoded, err := tableio.ReadFlatImage(ctx, *child)
	if err != nil {
		t.Fatal(err)
	}
	same, err := decoded.Batch.SameRowBag(ctx, out)
	if err != nil || !same {
		t.Fatalf("local replacement omitted the moved partition or retained row: %v", err)
	}
	now, _ := e.fb.object(currentRel)
	if now.ETag != ptr.ETag {
		t.Fatal("local UPDATE replacement published the catalog pointer")
	}
	noMatch := a
	eq.Arguments[1] = value(7)
	noMatch.Request, err = model.FreezeRequest(ctx, pin.Principal, w)
	if err != nil {
		t.Fatal(err)
	}
	eq.Arguments[1] = value(1)
	unchanged, err := integrity.PreviewIsolatedUpdate(ctx, noMatch, limits)
	if err != nil {
		t.Fatal(err)
	}
	if image, err := unchanged.BuildReplacement(ctx, build); err != nil || image != nil {
		t.Fatalf("no matching row should produce no overwrite: %v", err)
	}
	ordinary, err := integrity.PreviewProtectedUpdate(ctx, a)
	if err != nil {
		t.Fatal(err)
	}
	if image, err := ordinary.BuildReplacement(ctx, build); image != nil || fakeTypeOf(err) != errors.TypeInvalidArgument {
		t.Fatalf("unchecked preview produced a replacement: %v", err)
	}
	u.Assignments[0].Value = add(1)
	bad := a
	bad.Request, err = model.FreezeRequest(ctx, pin.Principal, w)
	if err != nil {
		t.Fatal(err)
	}
	clash, err := integrity.PreviewIsolatedUpdate(ctx, bad, limits)
	if clash != nil || fakeTypeOf(err) != errors.TypeConstraintViolation || errors.Details(err).GetConstraintId() != key.Id {
		t.Fatalf("duplicate candidate ignored the historical PK or blamed another constraint: %v", err)
	}
	if short, err := integrity.PreviewIsolatedUpdate(ctx, bad, integrity.UpdateRuleLimits{Tables: 1}); short != nil ||
		fakeTypeOf(err) != errors.TypeResourceExhausted {
		t.Fatalf("incomplete inventory yielded a preview or a row verdict: %v", err)
	}
	for _, fault := range []string{"credential", "record", "grant"} {
		bad := a
		want := errors.TypeUnauthorized
		switch fault {
		case "credential":
			bad.Credential = e.access.credential(newTestPrincipal())
		case "record":
			bad.Record = model.NewObjectKey(ref.Location, model.Digest{})
			want = errors.TypePreconditionFailed
		case "grant":
			entry.Acl = nil
			next := e.publish(e.fb.clock.Now(), entry)
			e.fb.seed(next.Rel, next.Raw)
			if image, err := got.BuildReplacement(ctx, build); image != nil || fakeTypeOf(err) != errors.TypeUnauthorized {
				t.Fatalf("previously checked preview bypassed revoked read access: %v", err)
			}
		}
		mark, reads := len(e.fb.events()), crGets(e)
		got, err := integrity.PreviewProtectedUpdate(ctx, bad)
		if got != nil || fakeTypeOf(err) != want || crGets(e) != reads || fault == "credential" && len(e.fb.events()) != mark ||
			len(ggRegistry(t, e).Registrations) != beforeRegs {
			t.Fatalf("%s: wrong refusal, new data access or leaked registration: %v", fault, err)
		}
	}
}
