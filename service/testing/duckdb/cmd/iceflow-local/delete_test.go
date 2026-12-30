//go:build iceflow_local_demo

package main

import (
	"bytes"
	"crypto/sha256"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/parquet/file"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/authorize"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/cache"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/catalog/signature"
	"github.com/element-of-surprise/iceflow/service/config"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/integrity"
	"github.com/element-of-surprise/iceflow/service/internal/disk"
	"github.com/element-of-surprise/iceflow/service/internal/staging"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/element-of-surprise/iceflow/service/tableio"
	"github.com/gostdlib/base/values/immutable"
	"github.com/gostdlib/base/values/sizes"
	"github.com/gostdlib/db/sqldb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// TestLocalSeedDeleteObservation evaluates a typed DELETE against two real Iceberg metadata versions from the
// standalone Go seed. Each analysis is bracketed by successful borrows on the same local cursor registration.
// A cached metadata object must remain unavailable as a data file, even to the same authenticated reader.
// Each version must preview at its exact captured native byte count but yield no preview one byte below it.
// Even a no-match inventory must fit its attempt header before it returns bytes; neither outcome reads an output.
// The historical survivor is staged only in a disposable local scope. Local control records are mutable, but the
// catalog pointer and the names and contents of seed files must not change.
func TestLocalSeedDeleteObservation(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	dir := t.TempDir()
	bin, seed := filepath.Join(dir, "prepare"), filepath.Join(dir, "seed")
	build := exec.CommandContext(ctx, "go", "build", "-mod=readonly", "-tags", "iceflow_local_seed", "-o", bin, "github.com/element-of-surprise/iceflow/service/testing/local-seed")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build Go seed: %v: %s", err, out)
	}
	cmd := exec.CommandContext(ctx, bin, seed)
	cmd.Dir, cmd.Env = dir, []string{"PATH="}
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("prepare seed: %v: %s", err, out)
	}
	digest := seedDigest(t, seed)
	root, err := os.OpenRoot(seed)
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd := func(f func() error) {
		t.Cleanup(func() {
			if err := f(); err != nil {
				t.Error(err)
			}
		})
	}
	closeAtEnd(root.Close)
	var identity pb.Principal
	if err := declaration(ctx, root, "reader.pb", &identity); err != nil {
		t.Fatal(err)
	}
	reader := model.Principal{Provider: identity.Provider, TenantID: identity.TenantId, SubjectID: identity.SubjectId}
	cfg := config.Config{TrustRoots: immutable.NewSlice([]string{filepath.Join(seed, "catalog-public.pem")})}
	keys, err := config.LoadSignatures(ctx, cfg.Immutable())
	if err != nil {
		t.Fatal(err)
	}
	verifier, err := signature.New(ctx, keys)
	if err != nil {
		t.Fatal(err)
	}
	warehouse, err := catalog.NewLocalReads(ctx, root)
	if err != nil {
		t.Fatal(err)
	}
	cred := auth.Credential{Scheme: "Bearer", Token: "test-only-reader"}
	access, err := authorize.NewAccess(ctx, authorize.AccessArgs{Authenticator: localAuth{reader: reader, digest: sha256.Sum256([]byte(cred.Token))}})
	if err != nil {
		t.Fatal(err)
	}
	scope := catalog.Scope{Account: "iceflowtest", Container: "warehouse", Prefix: "iceflow"}
	closure, err := tableio.NewClosureResolver(ctx, warehouse.Objects(), scope, tableio.WithClosureBudget(64, 4*sizes.MiB))
	if err != nil {
		t.Fatal(err)
	}
	store, err := warehouse.Open(ctx, verifier, access, closure)
	if err != nil {
		t.Fatal(err)
	}
	closeBounded := func(f func(context.Context) error) error {
		clean, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		return f(clean)
	}
	closeAtEnd(func() error { return closeBounded(store.Close) })
	mem, err := cache.New(ctx, cache.Args{Store: warehouse.Objects(), MemoryBytes: 4 * sizes.MiB, Entries: 64, Handles: 4, Flights: 2, Waiters: 3, FetchTimeout: 10 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(func() error { return closeBounded(mem.Close) })
	tables, err := tableio.New(ctx, tableio.NewArgs{Store: warehouse.Objects(), Cache: mem, UploadLimit: 1})
	if err != nil {
		t.Fatal(err)
	}
	db, err := sqldb.Open("duckdb", "?threads=1&enable_external_access=false&memory_limit=32MiB&max_temp_directory_size=0B", sqldb.NewDialect(sqldb.QuestionMark, sqldb.DoubleQuoteIdent))
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	closeAtEnd(db.Close)
	compiler, err := compile.New(ctx, compile.Limits{Nodes: 4, Depth: 3})
	if err != nil {
		t.Fatal(err)
	}
	ctx = auth.WithPrincipal(ctx, reader)
	head, err := store.Current(ctx)
	if err != nil {
		t.Fatal(err)
	}
	old, err := store.At(ctx, head.Snapshot.GetParentID())
	if err != nil {
		t.Fatal(err)
	}
	name := model.NewTableName("sales", "items")
	table := &pb.TableIdentifier{Namespace: name.Namespace(), Name: name.Name()}
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	column := &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 1}}}}
	lit := &pb.Expression{Node: &pb.Expression_Literal{Literal: &pb.Scalar{Type: typ, Value: &pb.Scalar_Integer{Integer: 1}}}}
	match := &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_EQUAL, Arguments: []*pb.Expression{column, lit}}}}
	deadline := time.Now().Add(45 * time.Second)
	request, err := model.FreezeRequest(ctx, reader, &pb.ExecuteTransactionRequest{Version: 1, IdempotencyKey: "observe", Deadline: timestamppb.New(deadline), WriteSet: []*pb.TableIdentifier{table},
		Operations: []*pb.Operation{{Operation: &pb.Operation_Delete{Delete: &pb.Delete{Table: table, Predicate: match}}}}})
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		snapshot model.ImCatalogSnapshot
		field    string
		rows     []int64
	}{{old, "id", []int64{1, 2}}, {head.Snapshot, "item_id", []int64{2}}} {
		tb, ok := test.snapshot.GetTables().Get(name)
		if !ok {
			t.Fatal("seed table missing")
		}
		tableID := tb.GetID()
		func() {
			limits := integrity.DeleteSelectionLimits{Tables: 1, Participants: 1, InputRows: 2, Edges: 1, Rows: 1, Work: 1}
			sources, err := integrity.RequestDeleteSources(ctx, integrity.DeleteSourceArgs{Snapshot: test.snapshot, Request: request, Limits: limits})
			if err != nil {
				t.Fatal(err)
			}
			cursor, err := store.Protect(ctx, catalog.ProtectArgs{Objects: 64, Borrows: 2, Pin: catalog.PinArgs{Kind: catalog.PinCursor,
				Snapshot: test.snapshot.GetID(), Principal: reader, Credential: cred, Sources: immutable.NewSlice(sources), Deadline: deadline}})
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := closeBounded(cursor.Close); err != nil {
					t.Error(err)
				}
			}()
			ref := tb.GetMetadata()
			key := model.NewObjectKey(ref.Location, ref.Digest)
			wrong := auth.Credential{Scheme: cred.Scheme, Token: "wrong"}
			denied, err := cursor.Borrow(ctx, key, wrong)
			if denied != nil {
				denied.Close()
				t.Fatal("metadata borrow accepted a wrong credential")
			}
			if typed, ok := errors.AsType[errors.Error](err); !ok || typed.Type != errors.TypeUnauthenticated {
				t.Fatalf("wrong credential: want unauthenticated, got %v", err)
			}
			lease, err := cursor.Borrow(ctx, key, cred)
			if err != nil {
				t.Fatal(err)
			}
			defer lease.Close()
			selected := tableio.MetadataRead{Table: tb, Snapshot: test.snapshot.GetID(), Credential: cred, Deadline: deadline, CloseTimeout: 5 * time.Second}
			deniedRead := selected
			deniedRead.Snapshot = old.GetID()
			if deniedRead.Snapshot == selected.Snapshot {
				deniedRead.Snapshot = head.Snapshot.GetID()
			}
			if captured, err := tables.CaptureFlat(ctx, store, deniedRead); captured.Rows.Batch.Wire() != nil || len(captured.Image.Objects) != 0 ||
				errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
				t.Fatalf("same table metadata from a different snapshot: %v", err)
			}
			deniedRead.Credential = wrong
			if captured, err := tables.CaptureFlat(ctx, store, deniedRead); captured.Rows.Batch.Wire() != nil || len(captured.Image.Objects) != 0 ||
				errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED {
				t.Fatalf("wrong credential returned a partial capture or unexpected error: %v", err)
			}
			capture := integrity.DeleteCaptureArgs{
				Snapshot: test.snapshot.GetID(), Request: request, Limits: limits, Tables: tables,
				Store: store, Credential: cred, Deadline: deadline, CloseTimeout: selected.CloseTimeout, Bytes: 4 * sizes.MiB}
			other := reader
			other.SubjectID += "-other"
			if got, err := integrity.CaptureRequestDelete(auth.WithPrincipal(ctx, other), capture); got != nil ||
				errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
				t.Fatalf("capture under another request principal: %v", err)
			}
			if len(test.rows) > 1 {
				limited := capture
				limited.Limits.InputRows = len(test.rows) - 1
				if got, err := integrity.CaptureRequestDelete(ctx, limited); got != nil ||
					errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED {
					t.Fatalf("capture retained more than its row budget: %v", err)
				}
			}
			all, err := integrity.CaptureRequestDelete(ctx, capture)
			if err != nil {
				t.Fatal(err)
			}
			captured := all[tableID]
			image := captured.Rows
			if captured.Image.Scope != scope || captured.Image.Table.GetMetadata().Size <= 0 {
				t.Fatal("captured parent lacks its store scope or observed metadata length")
			}
			size := captured.Image.Table.GetMetadata().Size
			for _, probe := range []struct {
				name string
				role catalog.ObjectRole
				want pb.ErrorKind
			}{
				{"Success: selected metadata", catalog.RoleIcebergMetadata, 0},
				{"Error: cached metadata is not a data file", catalog.RoleData, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
				{"Success: refusal leaves the metadata readable", catalog.RoleIcebergMetadata, 0},
			} {
				h, err := mem.GetLocation(ctx, cache.LocationArgs{Root: cursor, Credential: cred, Location: ref.Location, Role: probe.role, MaxBytes: size})
				if h != nil {
					if closeErr := h.Close(); closeErr != nil {
						t.Fatal(probe.name, closeErr)
					}
				}
				if (h == nil) != (probe.want != 0) || (err != nil) != (probe.want != 0) ||
					errors.Details(err).GetKind() != probe.want || h != nil && h.Size() != size {
					t.Fatalf("%s: metadata lookup: handle=%t, err=%v", probe.name, h != nil, err)
				}
			}
			reopened, err := tableio.ReadFlatImage(ctx, captured.Image)
			if err != nil || !reopened.Batch.Wire().EqualVT(image.Batch.Wire()) || !reopened.Schema.Equal(image.Schema) {
				t.Fatalf("captured graph does not reopen with the selected schema and rows: %v", err)
			}
			fields := image.Schema.Wire().GetFields()
			if len(fields) != 1 || fields[0].Id != 1 || fields[0].Name != test.field || fields[0].GetType().GetPrimitive() != typ.GetPrimitive() {
				t.Fatalf("wrong historical schema: %v", fields)
			}
			if err := lease.Check(ctx); err != nil {
				t.Fatal(err)
			}
			small, err := compile.New(ctx, compile.Limits{Nodes: 3, Depth: 3})
			if err != nil {
				t.Fatal(err)
			}
			if partial, err := integrity.PreviewProtectedDelete(ctx, capture, db, small); partial != nil ||
				errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED {
				t.Fatalf("predicate exceeding compiler node limit returned a partial preview or unexpected error: %v", err)
			}
			exact := capture
			exact.Bytes = 0
			for _, obj := range captured.Image.Objects {
				exact.Bytes += int64(len(obj.Bytes))
			}
			short := exact
			short.Bytes--
			if partial, err := integrity.PreviewProtectedDelete(ctx, short, db, compiler); partial != nil ||
				errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED {
				t.Fatalf("%s: preview at %d bytes for a %d-byte image: %v", test.field, short.Bytes, exact.Bytes, err)
			}
			result, err := integrity.PreviewProtectedDelete(ctx, exact, db, compiler)
			if err != nil {
				t.Fatal(err)
			}
			preview := result.Preview
			if err := lease.Check(ctx); err != nil {
				t.Fatal(err)
			}
			got := preview.Observation
			if err := preview.CheckDeferredSurvivors(ctx, integrity.PreviewCheckArgs{Compiler: compiler, Database: db, InputRows: 1}); err != nil {
				t.Fatalf("preview with no pending FKs: %v", err)
			}
			changed, present := preview.Changed().Get(tableID)
			if len(test.rows) == 1 {
				// The planning request matches the remaining row, unlike the independent no-match request above.
				wire := request.Wire()
				wire.Operations[0].GetDelete().Predicate.GetCall().Arguments[1].GetLiteral().Value = &pb.Scalar_Integer{Integer: 2}
				matching, err := model.FreezeRequest(ctx, reader, wire)
				if err != nil {
					t.Fatal(err)
				}
				plan, err := integrity.PlanSingleDelete(ctx, integrity.DeletePlanArgs{Store: store, Request: matching, Credential: cred, Limits: limits})
				if err != nil {
					t.Fatal(err)
				}
				args := integrity.DeletePreviewArgs{Tables: tables, Database: db, Compiler: compiler, Credential: wrong,
					Deadline: deadline, CloseTimeout: selected.CloseTimeout, Bytes: capture.Bytes}
				if out, err := plan.Preview(ctx, args); out != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED {
					t.Fatalf("planned preview did not require fresh authentication: %v", err)
				}
				args.Credential = cred
				out, err := plan.Preview(ctx, args)
				if err != nil {
					t.Fatal(err)
				}
				rows, ok := out.Preview.Changed().Get(tableID)
				parent := out.Parents[tableID]
				if !ok || rows.Survivors.NumRows() != 0 || parent.Table.GetMetadata() != captured.Image.Table.GetMetadata() {
					t.Fatal("planned preview did not remove the remaining row from its exact parent")
				}
				if present || preview.Changed().Len() != 0 || len(result.Parents) != 0 {
					t.Fatal("no-match DELETE offered a table to rewrite")
				}
				if err := preview.CheckReplacements(ctx, scope, nil); err != nil {
					t.Fatalf("actual no-match requires no replacements: %v", err)
				}
				a := integrity.DeleteOutputArgs{Scope: scope, Attempt: model.NewAttemptKey(model.TransactionID(strings.Repeat("a", 64)), 1), Objects: 1, Bytes: 1}
				if got, err := preview.ReplacementOutputs(ctx, a); err != nil || len(got) != 0 {
					t.Fatalf("no-match produced output descriptors: %v, %v", got, err)
				}
				get := func(context.Context, string) (blob.Object, error) {
					t.Fatal("no-match issued an output GET")
					return blob.Object{}, nil
				}
				if got, err := preview.ReadbackOutputs(ctx, integrity.DeleteReadbackArgs{Outputs: a, Get: get}); err != nil || len(got) != 0 {
					t.Fatalf("no-match readback: %v, %v", got, err)
				}
				readback := integrity.DeleteReadbackArgs{Outputs: a, Get: get}
				header := &storage.InventoryRecord{FormatVersion: 1, TransactionId: string(a.Attempt.Transaction()), AttemptId: uint64(a.Attempt.Attempt())}
				if ref, raw, err := preview.ReadbackInventory(ctx, readback, header.SizeVT()-1); ref != (model.ObjectRef{}) || raw != nil ||
					errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED {
					t.Fatalf("one byte short of the no-match inventory header: ref %v, bytes %d, error %v", ref, len(raw), err)
				}
				ref, raw, err := preview.ReadbackInventory(ctx, readback, header.SizeVT())
				var inv storage.InventoryRecord
				if err != nil || len(raw) != header.SizeVT() || ref.Size != int64(len(raw)) || ref.Digest != sha256.Sum256(raw) ||
					inv.UnmarshalVT(raw) != nil || !header.EqualVT(&inv) {
					t.Fatalf("no-match did not yield an attempt-bound empty inventory: %v", err)
				}
				if got, err := preview.ReadbackOutputs(ctx, integrity.DeleteReadbackArgs{Outputs: a}); got != nil ||
					errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
					t.Fatalf("no-match accepted a missing reader: %v, %v", got, err)
				}
				build, err := result.BuildReplacements(ctx, integrity.DeleteBuildArgs{Scope: scope, Attempt: a.Attempt, Objects: 1, Bytes: 1})
				if err != nil || build == nil || len(build.Pairs) != 0 || len(build.Outputs) != 0 {
					t.Fatalf("no-match build required staging or produced output: %v", err)
				}
			} else if !present || preview.Changed().Len() != 1 || !changed.Schema.Equal(image.Schema) ||
				changed.Survivors.NumRows() != 1 || changed.Survivors.Wire().Rows[0].Values[0].GetInteger() != 2 {
				t.Fatal("historical DELETE lost its surviving row or schema")
			} else {
				parent := result.Parents[tableID]
				if len(result.Parents) != 1 || parent.Table.GetMetadata() != captured.Image.Table.GetMetadata() {
					t.Fatal("protected preview did not return exactly the selected changed parent")
				}
				prior, err := tableio.ReadFlatImage(ctx, parent)
				if err != nil {
					t.Fatal(err)
				}
				if same, err := prior.Batch.SameRowBag(ctx, image.Batch); err != nil || !same || !prior.Schema.Equal(image.Schema) {
					t.Fatalf("preview parent differs from independent read: %v", err)
				}
				part, data := checkStagedSurvivor(t, image, changed, tb)
				probe := rewriteProbe{ctx: ctx, mem: mem, get: cache.GetArgs{Key: key, Root: cursor, Credential: cred}, scope: scope, tb: tb, captured: result}
				probe.checkSurvivorManifest(t, part, data)
			}
			// Check alone is local. A fresh borrow must renew the same stored registration and cannot revive an ended one.
			fresh, err := cursor.Borrow(ctx, key, cred)
			if err != nil {
				t.Fatalf("registration did not survive analysis and staging at %s: %v", test.snapshot.GetID(), err)
			}
			defer fresh.Close()
			mask := got.Masks[tableID]
			if len(got.Masks) != 1 || len(mask) != len(test.rows) || len(mask) != image.Batch.NumRows() || len(got.Deferred) != 0 {
				t.Fatalf("unexpected selection at %s: %v", test.snapshot.GetID(), got)
			}
			var values []int64
			for _, row := range image.Batch.Wire().Rows {
				values = append(values, row.Values[0].GetInteger())
			}
			marked := 0
			for _, selected := range mask {
				if selected {
					marked++
				}
			}
			if marked != len(test.rows)-1 {
				t.Fatalf("preview marked %d rows; expected one survivor", marked)
			}
			slices.Sort(values)
			if !slices.Equal(values, test.rows) {
				t.Fatalf("historical rows %v, want %v", values, test.rows)
			}
		}()
	}
	after, err := store.Current(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if after.ETag != head.ETag || after.Snapshot.GetID() != head.Snapshot.GetID() {
		t.Fatalf("pointer changed from %s/%s to %s/%s", head.ETag, head.Snapshot.GetID(), after.ETag, after.Snapshot.GetID())
	}
	if got := seedDigest(t, seed); got != digest {
		t.Fatalf("seed fingerprint changed from %x to %x", digest, got)
	}
}

// checkStagedSurvivor verifies the physical field ID, historical name and single surviving value in the sealed
// bytes, and reacquires the whole logical grant after closing the file. It returns the checked description, whose
// file is closed, and a copy of the exact sealed bytes. It installs no Iceberg data file.
func checkStagedSurvivor(t *testing.T, image tableio.FlatTable, rows integrity.DeleteRows, table model.ImTable) (tableio.FlatPartitionFile, []byte) {
	t.Helper()
	ctx := t.Context()
	const ceiling = 32 * sizes.KiB
	l, err := disk.New(ctx, disk.Args{QuotaBytes: ceiling + 1, HeadroomBytes: 1})
	if err != nil {
		t.Fatal(err)
	}
	scope, err := staging.NewScope(ctx, staging.ScopeArgs{Parent: t.TempDir(), Ledger: l, MaxFiles: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		clean, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if err := scope.Close(clean); err != nil {
			t.Error(err)
		}
	}()
	if mixed, err := image.StagePartition(ctx, scope, ceiling); mixed != (tableio.FlatPartitionFile{}) ||
		errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
		t.Fatalf("the original two partitions cannot be staged as one file: %v %v", mixed, err)
	}
	image.Schema, image.Batch = rows.Schema, rows.Survivors
	part, err := image.StagePartition(ctx, scope, ceiling)
	if err != nil {
		t.Fatal(err)
	}
	ref := table.GetMetadata()
	if part.Table != table.GetID() || part.Metadata.Location != ref.Location || part.Metadata.Digest != ref.Digest ||
		part.Metadata.Size <= 0 || (ref.Size != 0 && ref.Size != part.Metadata.Size) || part.Rows != 1 || part.SpecID != 0 ||
		part.PartitionField != 1000 || !part.Identity.IsSet() || part.Identity.V() != 2 {
		t.Fatalf("staged file lost its selected layout or partition: %v", part)
	}
	f, content := part.File, part.Content
	if content.Size <= 0 || content.Size > ceiling {
		t.Fatalf("staged output size %d", content.Size)
	}
	data := make([]byte, content.Size)
	if n, err := f.ReadAt(ctx, data, 0); err != nil || n != len(data) || sha256.Sum256(data) != content.SHA256 {
		t.Fatalf("sealed survivor file: %d bytes, %v", n, err)
	}
	pr, err := file.NewParquetReader(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := pr.Close(); err != nil {
			t.Error(err)
		}
	}()
	if pr.NumRowGroups() != 1 || pr.NumRows() != 1 || pr.MetaData().Schema.NumColumns() != 1 {
		t.Fatal("unexpected physical survivor file shape")
	}
	col := pr.MetaData().Schema.Column(0)
	if col.Name() != "id" || col.SchemaNode().FieldID() != 1 || (col.MaxDefinitionLevel() == 0) != rows.Schema.Wire().Fields[0].Required {
		t.Fatalf("unexpected staged field %s/%d or definition level %d", col.Name(), col.SchemaNode().FieldID(), col.MaxDefinitionLevel())
	}
	chunk, err := pr.RowGroup(0).MetaData().ColumnChunk(0)
	if err != nil {
		t.Fatal(err)
	}
	counts, ok := part.Columns().Get(1)
	if !ok || part.Columns().Len() != 1 || counts.Values != 1 || counts.Nulls != 0 || counts.Bytes != chunk.TotalCompressedSize() {
		t.Fatalf("staged field metrics disagree with physical chunk: %v", counts)
	}
	raw, err := pr.RowGroup(0).Column(0)
	longs, ok := raw.(*file.Int64ColumnChunkReader)
	if err != nil || !ok {
		t.Fatalf("opening survivor column: %T, %v", raw, err)
	}
	values := make([]int64, 1)
	if n, count, err := longs.ReadBatch(1, values, nil, nil); err != nil || n != 1 || count != 1 || values[0] != 2 {
		t.Fatalf("physical survivor: %v, %d/%d, %v", values, n, count, err)
	}
	if err := f.Close(ctx); err != nil {
		t.Fatal(err)
	}
	grant, err := l.Reserve(ctx, ceiling)
	if err != nil {
		t.Fatal(err)
	}
	if err := grant.Release(ctx); err != nil {
		t.Fatal(err)
	}
	return part, data
}
