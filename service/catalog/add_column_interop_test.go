//go:build iceflow_iceberg_interop

package catalog_test

import (
	"bytes"
	"crypto/sha256"
	"os"
	"os/exec"
	"testing"
	"time"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/integrity"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/tableio"
	"github.com/gostdlib/base/values/sizes"
)

// TestProtectedSchemaEdit scans unchanged Parquet files after nullable scalar additions, renames or widening.
func TestProtectedSchemaEdit(t *testing.T) {
	t.Parallel()
	runSchemaEdit(t, "", nil, nil)
}

// schemaReplay selects either protected metadata replay or replay with a real native binding check.
type schemaReplay func(context.Context, *pcTx, *integrity.SchemaBuild, integrity.SchemaPreviewArgs, int) (*integrity.SchemaCandidate, error)

// schemaPointerCheck ends a dedicated fixture at its resolved schema publication rather than releasing an idle writer.
type schemaPointerCheck func(context.Context, *ggEnv, *pcTx, model.ObjectRef)

// TestProtectedDropMetadata checks the local preview against an independent reader of the same Parquet files.
// No writer registration is created, and no catalog or native file is modified by the preview.
func TestProtectedDropMetadata(t *testing.T) {
	t.Parallel()
	runProtectedProjection(t, "drop")
}

// TestProtectedReorderMetadata requires a complete permutation and independently scans the original and new
// column order from unchanged physical data, including the original snapshot's schema.
func TestProtectedReorderMetadata(t *testing.T) {
	t.Parallel()
	runProtectedProjection(t, "reorder")
}

// TestProtectedRenameOverlay swaps names via a temporary name and rejects the same edits in a conflicting order.
func TestProtectedRenameOverlay(t *testing.T) {
	t.Parallel()
	runProtectedProjection(t, "swap")
}

// runProtectedProjection reads a local schema preview from the exact selected two-field evolved table.
func runProtectedProjection(t *testing.T, edit string) {
	t.Helper()
	e := newGGEnv(t, ggOptions{})
	dir := t.TempDir()
	profile := "evolved-restore"
	if edit == "swap" {
		profile = "schema-swap"
	}
	_, current := writeNamedFlatRoots(t, e, flatWriter{binding: e.tables.Items, dir: dir, profile: profile})
	ptr := e.publish(e.fb.clock.Now(), ggTable(e, current))
	e.fb.seed(ptr.Rel, ptr.Raw)
	p := attachTableResolver(t, e)
	pin := e.cursor(3, current.TableID)
	ctx := auth.WithPrincipal(t.Context(), pin.Principal)
	view, err := p.s.Current(ctx)
	if err != nil {
		t.Fatal(err)
	}
	tb, ok := view.Snapshot.GetTables().Get(model.NewTableName(current.Namespace, current.Table))
	if !ok || tb.GetMetadata().Location != current.Metadata.Location {
		t.Fatal("wrong selected table")
	}
	store := e.fb.client(crClient, 1)
	m, err := tableio.New(ctx, tableio.NewArgs{Store: store, Cache: crCache(t, store, crDir(t), 4), UploadLimit: 1})
	if err != nil {
		t.Fatal(err)
	}
	ref := view.Pointer.Snapshot
	r := tableio.MetadataRead{Table: tb, Snapshot: view.Snapshot.GetID(), Record: model.NewObjectKey(ref.Location, ref.Digest),
		Credential: pin.Credential, Deadline: pin.Deadline, CloseTimeout: time.Second}
	at := time.Now().Add(time.Hour).UnixMilli()
	var raw []byte
	switch edit {
	case "reorder":
		for _, test := range []struct {
			name string
			ids  []int32
		}{
			{"Error: duplicate ID", []int32{2, 2}},
			{"Error: missing ID", []int32{2}},
			{"Error: extra ID", []int32{2, 1, 3}},
			{"Error: unknown ID", []int32{2, 3}},
			{"Error: unchanged order", []int32{1, 2}},
		} {
			if got, cause := m.PreviewReorderMetadata(ctx, p.s, r, tableio.ReorderColumnArgs{FieldIDs: test.ids, TimestampMS: at}); cause == nil || got != nil {
				t.Fatal(test.name, "unexpected preview")
			}
		}
		raw, err = m.PreviewReorderMetadata(ctx, p.s, r, tableio.ReorderColumnArgs{FieldIDs: []int32{2, 1}, TimestampMS: at})
	case "swap":
		steps := []*pb.RenameColumn{{FieldId: 1, Name: "scratch"}, {FieldId: 2, Name: "renamed"}, {FieldId: 1, Name: "marker"}}
		for _, invalid := range [][]*pb.RenameColumn{{steps[1], steps[0], steps[2]}, {steps[0], {FieldId: 1, Name: "renamed"}}} {
			if got, cause := m.PreviewRenameOverlay(ctx, p.s, r, tableio.RenameOverlayArgs{Steps: invalid, TimestampMS: at}); got != nil || cause == nil {
				t.Fatal("rename overlay accepted intermediate collision or net identity")
			}
		}
		for _, ids := range [][]int32{{}, {1, 2}, {2, 3}} {
			a := tableio.RenameOverlayArgs{Steps: steps[:1], FinalOrder: &pb.ReorderColumns{FieldIds: ids}, TimestampMS: at}
			if got, cause := m.PreviewRenameOverlay(ctx, p.s, r, a); got != nil || cause == nil {
				t.Fatal("rename followed by an invalid or unchanged order produced a child")
			}
		}
		// An invalid intermediate permutation cannot be repaired by a later complete one.
		for _, ids := range [][]int32{{1, 2}, {1, 3}, {2, 2}} {
			changes := []*pb.SchemaChange{
				{Change: &pb.SchemaChange_Reorder{Reorder: &pb.ReorderColumns{FieldIds: ids}}},
				{Change: &pb.SchemaChange_Rename{Rename: steps[0]}},
				{Change: &pb.SchemaChange_Reorder{Reorder: &pb.ReorderColumns{FieldIds: []int32{2, 1}}}},
			}
			a := tableio.RenameOverlayArgs{Changes: changes, TimestampMS: at}
			if got, cause := m.PreviewRenameOverlay(ctx, p.s, r, a); got != nil || cause == nil {
				t.Fatal("later reorder hid an invalid intermediate permutation")
			}
		}
		raw, err = m.PreviewRenameOverlay(ctx, p.s, r, tableio.RenameOverlayArgs{Steps: steps, TimestampMS: at})
	case "drop":
		raw, err = m.PreviewDropMetadata(ctx, p.s, r, tableio.DropColumnArgs{FieldID: 1, TimestampMS: at})
	default:
		t.Fatal("unknown fixture edit", edit)
	}
	if err != nil {
		t.Fatal(err)
	}
	python := os.Getenv("ICEFLOW_ICEBERG_PYTHON")
	if python == "" {
		python = "python3"
	}
	check := exec.CommandContext(ctx, python, "-B", "../testing/iceberg/add_column_readback.py", dir, current.Metadata.Location, edit)
	check.Stdin = bytes.NewReader(raw)
	if out, err := check.CombinedOutput(); err != nil {
		t.Fatalf("independent %s readback: %v: %s", edit, err, out)
	}
}

// runSchemaEdit checks a registered build with the selected replay and independent PyIceberg scans.
// A terminal schedule selects just one edit so each pointer fault starts from an independent base.
func runSchemaEdit(t *testing.T, projection string, replay schemaReplay, finish schemaPointerCheck) {
	t.Helper()
	profile := "schema-edit"
	if projection == "promote-float" {
		profile = "schema-float"
	} else if projection == "promote-infinity" {
		profile = "schema-infinity"
	} else if projection == "promote-decimal" {
		profile = "schema-decimal"
	} else if projection == "add-on-decimal" || projection == "reorder-decimal" {
		profile = "decimal-read"
	} else if projection == "rename-fixed" {
		profile = "fixed-read"
	} else if projection == "drop-fixed" || projection == "rename-order-fixed" {
		profile = projection
	} else if projection == "swap" {
		profile = "schema-swap"
	} else if projection != "" && projection != "add-decimal" && projection != "add-fixed" {
		profile = "evolved-restore"
	}
	add := func(typ *pb.DataType) *pb.SchemaChange {
		return &pb.SchemaChange{Change: &pb.SchemaChange_Add{Add: &pb.Field{Id: 20, Name: "note", Documentation: "added", Type: typ}}}
	}
	python := os.Getenv("ICEFLOW_ICEBERG_PYTHON")
	if python == "" {
		python = "python3"
	}
	for _, test := range []struct {
		edit   string
		change *pb.SchemaChange
	}{
		{"add", add(primitive(pb.PrimitiveType_PRIMITIVE_TYPE_STRING))},
		{"add-on-decimal", add(primitive(pb.PrimitiveType_PRIMITIVE_TYPE_STRING))},
		{"add-boolean", add(primitive(pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN))},
		{"add-int32", add(primitive(pb.PrimitiveType_PRIMITIVE_TYPE_INT32))},
		{"add-int64", add(primitive(pb.PrimitiveType_PRIMITIVE_TYPE_INT64))},
		{"add-binary", add(primitive(pb.PrimitiveType_PRIMITIVE_TYPE_BINARY))},
		{"add-date", add(primitive(pb.PrimitiveType_PRIMITIVE_TYPE_DATE))},
		{"add-time", add(primitive(pb.PrimitiveType_PRIMITIVE_TYPE_TIME))},
		{"add-timestamp", add(primitive(pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP))},
		{"add-float", add(primitive(pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT32))},
		{"add-double", add(primitive(pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64))},
		{"add-decimal", add(&pb.DataType{Kind: &pb.DataType_Decimal{Decimal: &pb.DecimalType{Precision: 38, Scale: 7}}})},
		{"add-fixed", add(&pb.DataType{Kind: &pb.DataType_FixedBytes{FixedBytes: 17}})},
		{"add-timestamptz", add(primitive(pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ))},
		{"add-uuid", add(primitive(pb.PrimitiveType_PRIMITIVE_TYPE_UUID))},
		{"rename", &pb.SchemaChange{Change: &pb.SchemaChange_Rename{Rename: &pb.RenameColumn{FieldId: 1, Name: "customer_id"}}}},
		{"rename-fixed", &pb.SchemaChange{Change: &pb.SchemaChange_Rename{Rename: &pb.RenameColumn{FieldId: 2, Name: "customer_key"}}}},
		{"promote", &pb.SchemaChange{Change: &pb.SchemaChange_Promote{Promote: &pb.PromoteColumn{FieldId: 1, Type: primitive(pb.PrimitiveType_PRIMITIVE_TYPE_INT64)}}}},
		{"promote-float", &pb.SchemaChange{Change: &pb.SchemaChange_Promote{Promote: &pb.PromoteColumn{FieldId: 1, Type: primitive(pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64)}}}},
		{"promote-infinity", &pb.SchemaChange{Change: &pb.SchemaChange_Promote{Promote: &pb.PromoteColumn{FieldId: 1, Type: primitive(pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64)}}}},
		{"promote-decimal", &pb.SchemaChange{Change: &pb.SchemaChange_Promote{Promote: &pb.PromoteColumn{FieldId: 1,
			Type: &pb.DataType{Kind: &pb.DataType_Decimal{Decimal: &pb.DecimalType{Precision: 38, Scale: 4}}}}}}},
		{"drop", &pb.SchemaChange{Change: &pb.SchemaChange_DropFieldId{DropFieldId: 1}}},
		{"drop-fixed", &pb.SchemaChange{Change: &pb.SchemaChange_DropFieldId{DropFieldId: 1}}},
		{"reorder", &pb.SchemaChange{Change: &pb.SchemaChange_Reorder{Reorder: &pb.ReorderColumns{FieldIds: []int32{2, 1}}}}},
		{"reorder-decimal", &pb.SchemaChange{Change: &pb.SchemaChange_Reorder{Reorder: &pb.ReorderColumns{FieldIds: []int32{2, 1}}}}},
		{"swap", &pb.SchemaChange{Change: &pb.SchemaChange_Rename{Rename: &pb.RenameColumn{FieldId: 1, Name: "scratch"}}}},
		{"rename-order", &pb.SchemaChange{Change: &pb.SchemaChange_Rename{Rename: &pb.RenameColumn{FieldId: 1, Name: "customer"}}}},
		{"rename-order-fixed", &pb.SchemaChange{Change: &pb.SchemaChange_Rename{Rename: &pb.RenameColumn{FieldId: 2, Name: "payload"}}}},
		{"around-order", &pb.SchemaChange{Change: &pb.SchemaChange_Rename{Rename: &pb.RenameColumn{FieldId: 1, Name: "customer"}}}},
		{"back-order", &pb.SchemaChange{Change: &pb.SchemaChange_Reorder{Reorder: &pb.ReorderColumns{FieldIds: []int32{2, 1}}}}},
	} {
		isProjection := test.edit == "drop" || test.edit == "drop-fixed" || test.edit == "reorder" || test.edit == "reorder-decimal" || test.edit == "swap" || test.edit == "rename-order" || test.edit == "around-order" || test.edit == "rename-order-fixed"
		isProjection = isProjection || test.edit == "back-order"
		specialParent := isProjection || test.edit == "promote-float" || test.edit == "promote-infinity" || test.edit == "promote-decimal" || test.edit == "add-on-decimal" || test.edit == "rename-fixed"
		if projection != "" && test.edit != projection || projection == "" && specialParent {
			continue
		}
		if finish != nil && projection == "" && test.edit != "promote" {
			continue
		}
		e := newGGEnv(t, ggOptions{})
		dir := t.TempDir()
		old, current := writeNamedFlatRoots(t, e, flatWriter{binding: e.tables.Items, dir: dir, profile: profile})
		caller := newTestPrincipal()
		grant := &pb.Grant{Principal: testPBPrincipal(caller), Permission: pb.TablePermission_TABLE_PERMISSION_READ_WRITE}
		for _, b := range []testBinding{old, current} {
			tab := ggTable(e, b)
			tab.Acl = []*pb.Grant{grant}
			ptr := e.publish(e.fb.clock.Now(), tab)
			e.fb.seed(ptr.Rel, ptr.Raw)
		}
		e.access.use(ckAccess(t, e.access))
		store := e.fb.client(crClient, 1)
		m, err := tableio.New(t.Context(), tableio.NewArgs{Store: store, Cache: crCache(t, store, crDir(t), 4), UploadLimit: 1})
		if err != nil {
			t.Fatal(err)
		}
		ctx := auth.WithPrincipal(t.Context(), caller)
		now := e.fb.clock.Now()
		read := integrity.SchemaPreviewArgs{Tables: m, Credential: e.access.credential(caller), Deadline: now.Add(3 * time.Minute),
			CloseTimeout: time.Second, TimestampMS: time.Now().Add(time.Hour).UnixMilli()}
		name := model.NewTableName(current.Namespace, current.Table)
		p := attachTableResolver(t, e)
		c := ccCase{t: t, e: e.rcEnv, p: p, principal: caller}
		op := &pb.Operation{Operation: &pb.Operation_Evolve{Evolve: &pb.EvolveSchema{Table: ccIdent(name), Changes: []*pb.SchemaChange{test.change}}}}
		if test.edit == "swap" {
			evolve := op.GetEvolve()
			for _, step := range []*pb.RenameColumn{{FieldId: 2, Name: "renamed"}, {FieldId: 1, Name: "marker"}} {
				evolve.Changes = append(evolve.Changes, &pb.SchemaChange{Change: &pb.SchemaChange_Rename{Rename: step}})
			}
		}
		if test.edit == "back-order" {
			evolve := op.GetEvolve()
			evolve.Changes = append(evolve.Changes,
				&pb.SchemaChange{Change: &pb.SchemaChange_Rename{Rename: &pb.RenameColumn{FieldId: 2, Name: "second"}}},
				&pb.SchemaChange{Change: &pb.SchemaChange_Reorder{Reorder: &pb.ReorderColumns{FieldIds: []int32{1, 2}}}})
		}
		if test.edit == "rename-order" || test.edit == "around-order" || test.edit == "rename-order-fixed" {
			evolve := op.GetEvolve()
			evolve.Changes = append(evolve.Changes, &pb.SchemaChange{Change: &pb.SchemaChange_Reorder{Reorder: &pb.ReorderColumns{FieldIds: []int32{2, 1}}}})
			if test.edit == "around-order" {
				evolve.Changes = append(evolve.Changes, &pb.SchemaChange{Change: &pb.SchemaChange_Rename{Rename: &pb.RenameColumn{FieldId: 2, Name: "renamed"}}})
			}
		}
		cmd := c.execute([]model.TableName{name}, op)
		command := cmd.Command()
		args := integrity.SchemaPlanArgs{Store: p.s, Request: command.Request(), Credential: read.Credential, Limits: integrity.UpdateRuleLimits{Tables: 1}}
		plan, err := integrity.PlanSchemaEdit(ctx, args)
		if err != nil {
			t.Fatal(err)
		}
		x := pcTx{t: t, e: c.e, p: p, principal: caller, cmd: cmd}
		x.identify(now)
		ticket, err := p.s.Reserve(ctx, catalog.ReserveArgs{Identity: x.id, Command: cmd, Credential: read.Credential, Deadline: now.Add(4 * time.Minute)})
		if err != nil {
			t.Fatal(err)
		}
		w, err := plan.AdmitWriter(ctx, integrity.WriterPinArgs{Identity: x.id, Reservation: ticket, Credential: read.Credential, Deadline: read.Deadline})
		if err != nil {
			t.Fatal(err)
		}
		test.change.Change = nil
		build, err := w.Build(ctx, read)
		if err != nil {
			t.Fatalf("%s: %v", test.edit, err)
		}
		file := build.File()
		child := file.Bytes
		attempt, err := e.scope.IcebergAttempt(ctx, model.NewAttemptKey(x.id.Transaction, ticket.Attempt))
		if err != nil {
			t.Fatal(err)
		}
		ref := file.Object.Ref
		if file.Table != name || file.Object.Role != catalog.RoleIcebergMetadata || !attempt.Matches(ref.Location, name, file.Object.Role) ||
			ref.Size != int64(len(child)) || ref.Digest != sha256.Sum256(child) {
			t.Fatalf("%s: metadata descriptor does not bind the exact child, table and writer attempt", test.edit)
		}
		check := exec.CommandContext(ctx, python, "-B", "../testing/iceberg/add_column_readback.py", dir, current.Metadata.Location, test.edit)
		check.Stdin = bytes.NewReader(child)
		if out, err := check.CombinedOutput(); err != nil {
			t.Fatalf("independent %s readback: %v: %s", test.edit, err, out)
		}
		want, encoded, err := attempt.Inventory(ctx, []catalog.ClosureObject{file.Object}, sizes.MiB)
		if err != nil {
			t.Fatal(err)
		}
		child[0] ^= 1
		got, raw, err := build.Inventory(ctx, len(encoded))
		if err != nil || got != want || !bytes.Equal(raw, encoded) {
			t.Fatalf("%s: caller mutation changed the local inventory: %v", test.edit, err)
		}
		if got, raw, err := build.Inventory(ctx, len(encoded)-1); got != (model.ObjectRef{}) || raw != nil || fakeTypeOf(err) != errors.TypeResourceExhausted {
			t.Fatalf("%s: inventory exceeded byte ceiling: %v", test.edit, err)
		}
		if err := build.DeclareOutput(ctx, e.access.credential(newTestPrincipal()), len(encoded)); fakeTypeOf(err) != errors.TypeUnauthorized {
			t.Fatalf("%s: foreign principal not refused at declaration: %v", test.edit, err)
		}
		if err := build.DeclareOutput(ctx, read.Credential, len(encoded)); err != nil {
			t.Fatalf("%s: record metadata intent: %v", test.edit, err)
		}
		again := *build
		if err := again.DeclareOutput(ctx, read.Credential, len(encoded)); fakeTypeOf(err) != errors.TypePreconditionFailed {
			t.Fatalf("%s: copied build could redeclare: %v", test.edit, err)
		}
		if ref, raw, err := build.ConfirmInventory(ctx, read.Credential, len(encoded)); err == nil || ref != (model.ObjectRef{}) || raw != nil {
			t.Fatalf("%s: absent metadata confirmed: %v", test.edit, err)
		}
		put := fakePutArgs(file.Object.Ref.Location, build.File().Bytes)
		put.IfNoneMatch = true
		if _, err := store.Put(ctx, put); err != nil {
			t.Fatal(err)
		}
		if ref, raw, err := build.ConfirmInventory(ctx, read.Credential, len(encoded)); err != nil || ref != want || !bytes.Equal(raw, encoded) {
			t.Fatalf("%s: confirm original declared metadata: %v", test.edit, err)
		}
		substitute := read
		substitute.TimestampMS++
		if c, err := build.RecheckCandidate(ctx, substitute, len(encoded)); c != nil || fakeTypeOf(err) != errors.TypeInvalidArgument {
			t.Fatalf("%s: accepted a substituted timestamp: %v", test.edit, err)
		}
		x.pinned, x.ticket = w.Pinned(), ticket
		if test.edit == "add-on-decimal" || test.edit == "rename-fixed" {
			view := x.pinned.View
			base, ok := view.Snapshot.GetTables().Get(name)
			if !ok {
				t.Fatal("selected table missing from writer snapshot")
			}
			ref := view.Pointer.Snapshot
			captured, err := m.CaptureFlat(ctx, p.s, tableio.MetadataRead{Table: base, Snapshot: view.Snapshot.GetID(),
				Record: model.NewObjectKey(ref.Location, ref.Digest), Credential: read.Credential, Deadline: read.Deadline, CloseTimeout: read.CloseTimeout})
			if fakeTypeOf(err) != errors.TypeUnsupportedOperation || captured.Image.Objects != nil || captured.Rows.Batch.Wire() != nil {
				t.Fatalf("%s: parent admitted to rewrite capture or returned partial results: %v", test.edit, err)
			}
		}
		recheck := build.RecheckCandidate
		if replay != nil {
			recheck = func(ctx context.Context, a integrity.SchemaPreviewArgs, limit int) (*integrity.SchemaCandidate, error) {
				return replay(ctx, &x, build, a, limit)
			}
		}
		release := func() {
			t.Helper()
			if err := p.s.Release(ctx, catalog.ReleaseArgs{Registration: w.Pinned().Registration, Cause: errors.New("schema fixture ends")}); err != nil {
				t.Fatal(err)
			}
			if err := p.s.ReleaseReservation(ctx, ticket); err != nil {
				t.Fatal(err)
			}
		}
		candidate, err := recheck(ctx, read, len(encoded))
		if test.edit == "promote-infinity" {
			if candidate != nil || fakeTypeOf(err) != errors.TypeUnsupportedOperation {
				t.Fatalf("nonfinite rows passed native promotion validation or returned the wrong failure: %v", err)
			}
			head, err := p.s.Current(ctx)
			if err != nil || head.Pointer != w.Pinned().View.Pointer {
				t.Fatalf("refused promotion changed the catalog pointer: %v", err)
			}
			release()
			return
		}
		if err != nil {
			t.Fatalf("%s: protected replay: %v", test.edit, err)
		}
		tab, ok := candidate.State.Tables.Get(name)
		if !ok || tab.GetMetadata() != ref || candidate.Base.GetSnapshotId() != w.Pinned().Registration.Snapshot.String() ||
			candidate.RequestDigest != x.id.Digest || candidate.Inventory != want || !bytes.Equal(candidate.InventoryBytes, encoded) ||
			candidate.Before.Table.GetMetadata().GetLocation() != current.Metadata.Location || candidate.After.Table.GetMetadata().GetLocation() != ref.Location ||
			candidate.Before.State == candidate.After.State || candidate.Before.Graph != candidate.After.Graph {
			t.Fatalf("%s: replay did not bind original basis and exact new metadata", test.edit)
		}
		if finish != nil {
			finish(ctx, e, &x, ref)
			return
		}
		if test.edit == "promote" || isProjection {
			tab := ggTable(e, current)
			tab.Acl = []*pb.Grant{{Principal: grant.Principal, Permission: pb.TablePermission_TABLE_PERMISSION_WRITE}}
			ptr := e.publish(now, tab)
			e.fb.seed(ptr.Rel, ptr.Raw)
			if c, err := recheck(ctx, read, len(encoded)); c != nil || fakeTypeOf(err) != errors.TypeUnauthorized {
				t.Fatalf("confirmed output substituted for current READ: %v", err)
			}
		}
		release()
	}
}
