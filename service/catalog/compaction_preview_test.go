//go:build iceflow_iceberg_interop && iceflow_duckdb_interop

package catalog_test

import (
	"bytes"
	"crypto/sha256"
	"maps"
	"os"
	"os/exec"
	"slices"
	"testing"
	"time"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/integrity"
	"github.com/element-of-surprise/iceflow/service/maintenance"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/element-of-surprise/iceflow/service/tableio"
	"github.com/gostdlib/base/values/sizes"
	sdk "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// TestCompactionPreview verifies the sealed single-file result from two protected real inputs with DuckDB
// and independent PyArrow decoding. The format builder accepts reordered whole rows but refuses changes to their
// multiplicities or field pairings even at the same count.
func TestCompactionPreview(t *testing.T) {
	t.Parallel()
	runCompaction(t, restoreBuild)
}

// TestCompactionPointer reads the cold identity-partitioned table after each interrupted commit, comparing the file count as
// well as the unchanged row bag so that observing the old layout cannot masquerade as an installed rewrite.
// Recovery completes a deletion seal before the cold read; retained history must still have its original files.
func TestCompactionPointer(t *testing.T) {
	t.Parallel()
	for _, mode := range []restoreFixtureMode{restoreInstalled, restoreDropped, restoreFenced} {
		runCompaction(t, mode)
	}
}

// runCompaction builds and prepares a replacement on a fresh fixture before the selected pointer schedule.
// In preview mode it checks eligibility and slot reuse with a separate catalog client for the full-scope calls.
func runCompaction(t *testing.T, mode restoreFixtureMode) {
	t.Helper()
	e := newGGEnv(t, ggOptions{})
	dir := t.TempDir()
	profile, field := "compaction", 0
	if mode != restoreBuild {
		profile, field = "compaction-identity", 1000
	}
	old, current := writeNamedFlatRoots(t, e, flatWriter{binding: e.tables.Items, dir: dir, profile: profile})
	for _, b := range []testBinding{old, current} {
		ptr := e.publish(e.fb.clock.Now(), ggTable(e, b))
		e.fb.seed(ptr.Rel, ptr.Raw)
	}
	p := attachTableResolver(t, e)
	pin := e.cursor(4, current.TableID)
	ctx := auth.WithPrincipal(t.Context(), pin.Principal)
	reader := sdk.NewManualReader()
	provider := sdk.NewMeterProvider(sdk.WithReader(reader))
	ctx = context.SetMeterProvider(ctx, provider)
	t.Cleanup(func() {
		if err := provider.Shutdown(context.WithoutCancel(ctx)); err != nil {
			t.Error(err)
		}
	})
	view, err := p.s.Current(ctx)
	if err != nil {
		t.Fatal(err)
	}
	tb, ok := view.Snapshot.GetTables().Get(model.NewTableName(current.Namespace, current.Table))
	if !ok {
		t.Fatal("missing compaction input")
	}
	n := nativePreviewArgs(t, e, catalog.PinArgs{Credential: pin.Credential, Deadline: pin.Deadline}, crClient)
	ref := view.Pointer.Snapshot
	compiler, err := compile.New(ctx, compile.Limits{Nodes: 32, Depth: 4})
	if err != nil {
		t.Fatal(err)
	}
	a := maintenance.CompactionPreviewArgs{Tables: n.Tables, Catalog: p.s, Compiler: compiler, Database: n.Database,
		Read: tableio.MetadataRead{Table: tb, Snapshot: view.Snapshot.GetID(), Record: model.NewObjectKey(ref.Location, ref.Digest),
			Credential: pin.Credential, Deadline: pin.Deadline, CloseTimeout: time.Second},
		SmallBytes: sizes.MiB, BatchBytes: sizes.MiB, FileBytes: 64 * sizes.KiB, Staging: nativeMutationStage(t, 1)}
	previous := a.Read
	previous.Snapshot = modelID(t, model.ParseSnapshotID, e.ids[3])
	historical := attachTableResolver(t, e)
	prior, record, err := historical.s.AtRecord(ctx, previous.Snapshot)
	if err != nil {
		t.Fatal(err)
	}
	previous.Record = record
	previous.Table, ok = prior.GetTables().Get(tb.GetName())
	if !ok {
		t.Fatal("missing compaction predecessor")
	}
	if got, err := a.Tables.CaptureCompaction(ctx, historical.s, previous, a.SmallBytes); got != nil || fakeTypeOf(err) != errors.TypeUnsupportedOperation {
		t.Fatalf("active sort order admitted for unsorted compaction: %v", err)
	}
	for _, test := range []struct {
		name        string
		batch, file int64
	}{
		{"Error: complete projection exceeds batch budget", 1, a.FileBytes},
		{"Error: merged file exceeds staging ceiling", a.BatchBytes, 1},
	} {
		bad := a
		bad.BatchBytes, bad.FileBytes = test.batch, test.file
		if got, err := maintenance.PreviewCompaction(ctx, bad); got != nil || err == nil {
			t.Fatalf("%s: partial file or missing error: %v", test.name, err)
		}
	}
	if mode == restoreBuild {
		held, err := a.Staging.NewFile(ctx, 1)
		if err != nil {
			t.Fatal(err)
		}
		pressure := a
		pressure.Catalog = attachTableResolver(t, e).s
		small := pressure
		small.SmallBytes = 1
		if got, err := maintenance.PreviewCompaction(ctx, small); got != nil || err != nil {
			t.Fatalf("ineligible inputs needed a staging slot: file=%v, error=%v", got != nil, err)
		}
		if got, err := maintenance.PreviewCompaction(ctx, pressure); got != nil || fakeTypeOf(err) != errors.TypeResourceExhausted {
			t.Fatalf("eligible inputs with no staging slot: file=%v, error=%v", got != nil, err)
		}
		if err := held.Close(ctx); err != nil {
			t.Fatal(err)
		}
	}
	f, err := maintenance.PreviewCompaction(ctx, a)
	if err != nil || f == nil {
		t.Fatalf("no merged file: %v", err)
	}
	defer func() {
		if err := f.File.Close(t.Context()); err != nil {
			t.Error(err)
		}
	}()
	if f.Rows != 4 || f.Table != tb.GetID() || f.Metadata.Location != current.Metadata.Location || f.Metadata.Digest != current.Metadata.Digest ||
		f.PartitionField != field || f.Identity.IsSet() != (field != 0) || f.Identity.IsSet() && f.Identity.V() != 0 ||
		f.Content.Size <= 0 || f.Content.Size > a.FileBytes {
		t.Fatal("merged file not bound to the exact selected layout")
	}
	body := make([]byte, f.Content.Size)
	if count, err := f.File.ReadAt(ctx, body, 0); err != nil || count != len(body) || sha256.Sum256(body) != f.Content.SHA256 {
		t.Fatalf("sealed output mismatch: %v", err)
	}
	base, err := a.Tables.CaptureFlat(ctx, a.Catalog, a.Read)
	if err != nil {
		t.Fatal(err)
	}
	key := model.NewAttemptKey(model.TransactionID(sha([]byte("format-only compaction"))), 1)
	build := tableio.FlatCompactionArgs{Parent: base.Image, File: *f, Attempt: key, SnapshotID: 76543,
		TimestampMS: time.Now().Add(time.Hour).UnixMilli()}
	longer, err := nativeMutationStage(t, 1).NewFile(ctx, f.Content.Size+1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := longer.Write(ctx, append(body[:len(body):len(body)], 0)); err != nil {
		t.Fatal(err)
	}
	if _, err := longer.Seal(ctx); err != nil {
		t.Fatal(err)
	}
	prefix := build
	prefix.File.File = longer
	if image, err := tableio.BuildFlatCompaction(ctx, prefix); err == nil || len(image.Objects) != 0 {
		t.Fatal("compaction accepted a matching Parquet prefix instead of the complete staged file")
	}
	if err := longer.Close(ctx); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name string
		edit func([]*pb.Row)
	}{
		{"Error: swapped field values", func(rows []*pb.Row) {
			for _, row := range rows {
				row.Values[0], row.Values[1] = row.Values[1], row.Values[0]
			}
		}},
		{"Error: same values in each column but different pairings across rows", func(rows []*pb.Row) {
			a := slices.IndexFunc(rows, func(r *pb.Row) bool { return r.Values[0].GetNull() != nil })
			b := slices.IndexFunc(rows, func(r *pb.Row) bool { return r.Values[0].GetInteger() == -3 })
			if a < 0 || b < 0 || rows[a].Values[1].GetInteger() != -8 || rows[b].Values[1].GetNull() == nil {
				t.Fatal("expected the input pairs (NULL,-8) and (-3,NULL)")
			}
			rows[a].Values[1], rows[b].Values[1] = rows[b].Values[1], rows[a].Values[1]
		}},
		{"Error: same distinct rows and total count but different multiplicities", func(rows []*pb.Row) {
			from := slices.IndexFunc(rows, func(r *pb.Row) bool { return r.Values[0].GetInteger() == 1 })
			to := slices.IndexFunc(rows, func(r *pb.Row) bool { return r.Values[0].GetInteger() == -3 })
			if from < 0 || to < 0 || !slices.ContainsFunc(rows[from+1:], rows[from].EqualVT) {
				t.Fatal("expected two identical rows with ID 1 and a row with ID -3")
			}
			rows[from] = rows[to].CloneVT()
		}},
	} {
		wrong := base.Rows
		wire := wrong.Batch.Wire()
		test.edit(wire.Rows)
		wrong.Batch, err = model.FreezeBatch(ctx, wire)
		if err != nil {
			t.Fatal(test.name, err)
		}
		impostor, err := wrong.StagePartition(ctx, nativeMutationStage(t, 1), a.FileBytes)
		if err != nil {
			t.Fatal(test.name, err)
		}
		bad := build
		bad.File = impostor
		if image, err := tableio.BuildFlatCompaction(ctx, bad); len(image.Objects) != 0 || err == nil {
			t.Fatal(test.name, "compaction accepted a different row bag")
		}
		bad.File.File, bad.File.Content = f.File, f.Content
		if image, err := tableio.BuildFlatCompaction(ctx, bad); len(image.Objects) != 0 || err == nil {
			t.Fatal(test.name, "compaction accepted correct rows paired with another file's metrics")
		}
		if err := impostor.File.Close(ctx); err != nil {
			t.Fatal(test.name, err)
		}
	}
	child, err := tableio.BuildFlatCompaction(ctx, build)
	if err != nil {
		t.Fatal(err)
	}
	var data metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &data); err != nil {
		t.Fatal(err)
	}
	files, lengths := map[string]int64{}, map[string]int64{}
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			counts := files
			switch m.Name {
			case "iceflow.compaction.preview.bytes":
				counts = lengths
			case "iceflow.compaction.preview.files":
			default:
				continue
			}
			for _, p := range m.Data.(metricdata.Sum[int64]).DataPoints {
				role, ok := p.Attributes.Value("role")
				if !ok || p.Attributes.Len() != 1 {
					t.Fatal("unexpected compaction file labels", p.Attributes)
				}
				counts[role.AsString()] += p.Value
			}
		}
	}
	if !maps.Equal(files, map[string]int64{"input": 2, "output": 1}) {
		t.Fatal("unexpected verified compaction file counts", files)
	}
	var inputBytes int64
	for _, obj := range base.Image.Objects {
		if obj.Object.Role == catalog.RoleData {
			inputBytes += int64(len(obj.Bytes))
		}
	}
	if !maps.Equal(lengths, map[string]int64{"input": inputBytes, "output": int64(len(body))}) {
		t.Fatal("unexpected verified compaction byte counts", lengths)
	}
	if mode == restoreBuild {
		reordered := base.Rows
		wire := reordered.Batch.Wire()
		wire.Rows = append(wire.Rows[1:], wire.Rows[0])
		reordered.Batch, err = model.FreezeBatch(ctx, wire)
		if err != nil {
			t.Fatal(err)
		}
		permuted := build
		permuted.File, err = reordered.StagePartition(ctx, nativeMutationStage(t, 1), a.FileBytes)
		if err != nil {
			t.Fatal(err)
		}
		image, err := tableio.BuildFlatCompaction(ctx, permuted)
		if err := errors.Join(err, permuted.File.File.Close(ctx)); err != nil {
			t.Fatalf("whole-row rotation refused: %v", err)
		}
		read, err := tableio.ReadFlatCompaction(ctx, base.Image, image)
		if err != nil || !read.Batch.Wire().EqualVT(wire) {
			t.Fatalf("rotated single-file readback differs from staged rows: %v", err)
		}
	}
	if _, err := tableio.ReadFlatOverwrite(ctx, base.Image, child); err == nil {
		t.Fatal("ordinary overwrite verifier accepted compaction")
	}
	writeLocalFlatChild(t, e, dir, child)
	python := os.Getenv("ICEFLOW_ICEBERG_PYTHON")
	if python == "" {
		python = "python3"
	}
	verify := exec.CommandContext(ctx, python, "-B", "../testing/iceberg/compaction_readback.py", dir, current.Metadata.Location, child.Table.GetMetadata().Location)
	verify.Stdin = bytes.NewReader(body)
	if out, err := verify.CombinedOutput(); err != nil {
		t.Fatalf("independent compaction readback: %v: %s", err, out)
	}
	if err := a.Tables.RecheckCompaction(ctx, p.s, a.Read, a.SmallBytes, child); err != nil {
		t.Fatalf("protected replay of local child: %v", err)
	}
	if err := a.Tables.RecheckCompaction(ctx, p.s, a.Read, 1, child); fakeTypeOf(err) != errors.TypeInvalidArgument {
		t.Fatalf("replay ignored changed small-file cutoff: %v", err)
	}
	if err := a.Tables.RecheckCompaction(ctx, p.s, a.Read, a.SmallBytes, base.Image); err == nil {
		t.Fatal("replay accepted parent as candidate")
	}
	c := ccCase{t: t, e: e.rcEnv, p: attachTableResolver(t, e), principal: pin.Principal}
	cmd := c.compact(tb.GetID())
	e.access.policy.allow(c.principal, "read", "administer", cmd.Kind())
	plan, err := integrity.PlanMaintenance(ctx, integrity.MaintenancePlanArgs{Store: c.p.s, Command: cmd, Credential: pin.Credential,
		Limits: integrity.UpdateRuleLimits{Tables: 2, Definitions: 1}})
	if err != nil {
		t.Fatal(err)
	}
	now := e.fb.clock.Now()
	x := pcTx{t: t, e: c.e, p: c.p, principal: c.principal, cmd: cmd}
	x.identify(now)
	ticket, err := c.p.s.Reserve(ctx, catalog.ReserveArgs{Identity: x.id, Command: cmd, Credential: pin.Credential, Deadline: now.Add(4 * time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	w, err := plan.AdmitWriter(ctx, integrity.WriterPinArgs{Identity: x.id, Reservation: ticket, Credential: pin.Credential, Deadline: now.Add(3 * time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	check := integrity.MaintenanceRead{Tables: a.Tables, Credential: pin.Credential, Deadline: now.Add(time.Minute), CloseTimeout: time.Second}
	if err := w.RecheckCompaction(ctx, check, a.SmallBytes, child); fakeTypeOf(err) != errors.TypeInvalidArgument {
		t.Fatalf("registered replay accepted another attempt's otherwise valid graph: %v", err)
	}
	reg := w.Pinned().Registration
	build.Attempt = model.NewAttemptKey(reg.Transaction, reg.Attempt)
	own, err := tableio.BuildFlatCompaction(ctx, build)
	if err != nil {
		t.Fatal(err)
	}
	bound, err := w.BindCompaction(ctx, check, a.SmallBytes, own)
	if err != nil {
		t.Fatalf("registered replay rejected its own graph: %v", err)
	}
	if err := bound.DeclareOutputs(ctx, pin.Credential, sizes.MiB); err != nil {
		t.Fatal(err)
	}
	if err := bound.DeclareOutputs(ctx, pin.Credential, sizes.MiB); fakeTypeOf(err) != errors.TypePreconditionFailed {
		t.Fatalf("compaction declaration pass replayed: %v", err)
	}
	for _, file := range own.Objects {
		rel, err := genesisRel(e.genesis.Scope, file.Object.Ref.Location)
		if err != nil {
			t.Fatal(err)
		}
		if file.Object.Role != catalog.RoleData {
			e.fb.seed(rel, file.Bytes)
		}
	}
	if got, err := bound.Validate(ctx, check, sizes.MiB); err == nil || got != nil {
		t.Fatal("declared but absent compacted data file produced a receipt")
	}
	for _, file := range own.Objects {
		if file.Object.Role == catalog.RoleData {
			rel, err := genesisRel(e.genesis.Scope, file.Object.Ref.Location)
			if err != nil {
				t.Fatal(err)
			}
			e.fb.seed(rel, file.Bytes)
		}
	}
	validated, err := bound.Validate(ctx, check, sizes.MiB)
	if err != nil {
		t.Fatal(err)
	}
	var receipt storage.ValidationRecord
	if err := receipt.UnmarshalVT(validated.Receipt); err != nil || receipt.Mode != storage.ValidationMode_VALIDATION_MODE_DATA ||
		receipt.TransactionId != string(reg.Transaction) || receipt.AttemptId != uint64(reg.Attempt) ||
		receipt.Base.GetSnapshotId() != view.Pointer.SnapshotID.String() || len(receipt.ValidatedTables) != 1 ||
		receipt.ValidatedTables[0].TableUuid != tb.GetID().String() || receipt.FinalTableStateSha256 == receipt.BaseTableStateSha256 {
		t.Fatalf("receipt did not bind the maintenance attempt and changed target: %v", err)
	}
	x.pinned, x.ticket = w.Pinned(), ticket
	probe := prepareProbe{receiptProbe{validated.InventoryRef, validated.Inventory, validated.Receipt, validated.ConfirmStored},
		validated.PrepareStored, func() {
			validated.Inventory[0] ^= 1
			validated.Receipt[0] ^= 1
		}}
	pp := x.prepareDelayed(ctx, pin.Credential, probe)
	if mode != restoreBuild {
		pointer := x.resolvePointerFault(ctx, pp, mode)
		cold := attachTableResolver(t, e)
		v, err := cold.s.Current(ctx)
		if err != nil || v.Pointer != pointer {
			t.Fatalf("unexpected cold catalog pointer: %v", err)
		}
		head, ok := v.Snapshot.GetTables().Get(tb.GetName())
		want, files := tb.GetMetadata(), 2
		if mode == restoreInstalled {
			want, files = own.Table.GetMetadata(), 1
		}
		if !ok || head.GetMetadata().Location != want.Location || head.GetMetadata().Digest != want.Digest {
			t.Fatal("cold catalog points at the wrong compaction layout")
		}
		pin.Snapshot = view.Snapshot.GetID()
		sweep := rewriteCollection{pin: pin, mode: mode, superseded: []model.ObjectRef{tb.GetMetadata()}}
		for _, file := range base.Image.Objects {
			if file.Object.Role != catalog.RoleIcebergMetadata {
				sweep.untouched = append(sweep.untouched, file.Object.Ref)
			}
		}
		for _, file := range own.Objects {
			sweep.outputs = append(sweep.outputs, file.Object.Ref)
		}
		cold = checkRewriteGC(t, e, cold, sweep)
		if after, err := cold.s.Current(ctx); err != nil || after.Pointer != pointer {
			t.Fatal("compaction sweep changed the resolved pointer", err)
		}
		deadline := e.fb.clock.Now().Add(time.Minute)
		reader := nativePreviewArgs(t, e, catalog.PinArgs{Credential: pin.Credential, Deadline: deadline}, "cold-compact")
		ref := pointer.Snapshot
		current, err := reader.Tables.CaptureFlat(ctx, cold.s, tableio.MetadataRead{Table: head, Snapshot: pointer.SnapshotID,
			Record: model.NewObjectKey(ref.Location, ref.Digest), Credential: pin.Credential, Deadline: deadline, CloseTimeout: time.Second})
		if err != nil {
			t.Fatal(err)
		}
		for _, file := range current.Image.Objects {
			if file.Object.Role == catalog.RoleData {
				files--
			}
		}
		if same, err := current.Rows.Batch.SameRowBag(ctx, base.Rows.Batch); err != nil || !same || files != 0 {
			t.Fatalf("cold compaction scan differs in layout or rows: %v", err)
		}
		return
	}
	if err := c.p.s.Release(ctx, catalog.ReleaseArgs{Registration: reg, Cause: errors.New("compaction fixture stops after prepare")}); err != nil {
		t.Fatal(err)
	}
	if err := c.p.s.ReleaseReservation(ctx, ticket); err != nil {
		t.Fatal(err)
	}
	ptr := e.publish(e.fb.clock.Now(), ggTable(e, current))
	e.fb.seed(ptr.Rel, ptr.Raw)
	if err := a.Tables.RecheckCompaction(ctx, p.s, a.Read, a.SmallBytes, child); fakeTypeOf(err) != errors.TypePreconditionFailed {
		t.Fatalf("replay accepted same table on another catalog base: %v", err)
	}
	e.access.policy.revoke(pin.Principal)
	if err := a.Tables.RecheckCompaction(ctx, p.s, a.Read, a.SmallBytes, child); fakeTypeOf(err) != errors.TypeUnauthorized {
		t.Fatalf("warmed parent bypassed revoked read: %v", err)
	}
	if _, live := ptRegistrations(t, e); live != 0 {
		t.Fatalf("compaction replay retained %d registrations", live)
	}
}
