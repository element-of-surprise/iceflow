//go:build iceflow_local_demo

package main

import (
	"bytes"
	"crypto/sha256"
	"strings"
	"testing"

	ice "github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/cache"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/integrity"
	"github.com/element-of-surprise/iceflow/service/internal/disk"
	"github.com/element-of-surprise/iceflow/service/internal/staging"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/tableio"
	"github.com/gostdlib/base/values/sizes"
)

// historical resolves one edge only within the original catalog cursor's captured closure and expected role.
func (r rewriteProbe) historical(t *testing.T, path string, role catalog.ObjectRole) []byte {
	t.Helper()
	h, err := r.mem.GetLocation(r.ctx, cache.LocationArgs{Root: r.get.Root, Credential: r.get.Credential,
		Location: path, Role: role, MaxBytes: 4 * sizes.MiB})
	if err != nil {
		t.Fatal(err)
	}
	return probeBytes(t, h)
}

// removed writes a tombstone for each live file of the historical two-row fixture. The file's original sequences
// and descriptor are retained; only its deletion snapshot and status change.
func (r rewriteProbe) removed(t *testing.T, meta table.Metadata, id int64, path string, base *tableio.FlatImageArgs) (ice.ManifestFile, []byte) {
	t.Helper()
	raw := r.historical(t, meta.CurrentSnapshot().ManifestList, catalog.RoleIcebergManifestList)
	base.Objects = append(base.Objects, imageObject(meta.CurrentSnapshot().ManifestList, catalog.RoleIcebergManifestList, raw))
	files, err := ice.ReadManifestList(bytes.NewReader(raw))
	if err != nil || len(files) != 1 {
		t.Fatalf("historical fixture manifest list: %v %v", files, err)
	}
	raw = r.historical(t, files[0].FilePath(), catalog.RoleIcebergManifest)
	base.Objects = append(base.Objects, imageObject(files[0].FilePath(), catalog.RoleIcebergManifest, raw))
	entries, err := ice.ReadManifest(files[0], bytes.NewReader(raw), false)
	if err != nil || len(entries) != 2 {
		t.Fatalf("historical fixture entries: %v %v", entries, err)
	}
	var tombs []ice.ManifestEntry
	originals := map[string]ice.ManifestEntry{}
	for _, e := range entries {
		df := e.DataFile()
		if e.Status() != ice.EntryStatusADDED || e.FileSequenceNumber() == nil || originals[df.FilePath()] != nil ||
			df.Count() != 1 || !r.scope.MatchesTableObject(df.FilePath(), r.tb.GetName(), catalog.RoleData, "") {
			t.Fatalf("unexpected historical file: %v", df)
		}
		originals[df.FilePath()] = e
		raw := r.historical(t, df.FilePath(), catalog.RoleData)
		base.Objects = append(base.Objects, imageObject(df.FilePath(), catalog.RoleData, raw))
		seq := e.DataSequenceNumber()
		tombs = append(tombs, ice.NewManifestEntry(ice.EntryStatusDELETED, &id, &seq, e.FileSequenceNumber(), df))
	}
	var buf bytes.Buffer
	m, err := ice.WriteManifest(path, &buf, 2, meta.PartitionSpec(), meta.CurrentSchema(), id, tombs)
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := ice.ReadManifest(m, bytes.NewReader(buf.Bytes()), false)
	if err != nil || len(reopened) != len(originals) {
		t.Fatalf("wrong number of tombstones: %v %v", reopened, err)
	}
	for _, e := range reopened {
		df := e.DataFile()
		before := originals[df.FilePath()]
		v, present := df.Partition()[1000].(int64)
		if before == nil || !present || df.Count() != 1 || e.Status() != ice.EntryStatusDELETED || e.SnapshotID() != id ||
			e.DataSequenceNumber() != before.DataSequenceNumber() || e.FileSequenceNumber() == nil ||
			*e.FileSequenceNumber() != *before.FileSequenceNumber() || df.FileSizeBytes() != before.DataFile().FileSizeBytes() ||
			v != before.DataFile().Partition()[1000] {
			t.Fatalf("tombstone does not describe the original file: %v", e)
		}
		delete(originals, df.FilePath())
	}
	return m, buf.Bytes()
}

// imageObject binds a fixture's exact bytes to the supplied canonical path and role.
func imageObject(path string, role catalog.ObjectRole, data []byte) tableio.FlatImageObject {
	ref := model.ObjectRef{Location: path, Digest: sha256.Sum256(data), Size: int64(len(data))}
	return tableio.FlatImageObject{Object: catalog.ClosureObject{Ref: ref, Role: role}, Bytes: data}
}

// checkReplacement serializes a child of the historical Iceberg snapshot and reopens its current live rows
// using only its in-memory objects. It distinguishes a corrupt list parent or deleting snapshot from faults visible only
// in the overwrite delta, including an altered tombstone descriptor, an incorrect manifest schema or survivor metrics.
// No catalog is modified.
func (r rewriteProbe) checkReplacement(t *testing.T, raw []byte, meta table.Metadata, added ice.ManifestFile, avro []byte, loc string, data []byte) {
	t.Helper()
	dir := strings.TrimSuffix(added.FilePath(), "added.avro")
	id, parent, seq := added.SnapshotID(), meta.CurrentSnapshot().SnapshotID, meta.LastSequenceNumber()+1
	root := imageObject(r.tb.GetMetadata().Location, catalog.RoleIcebergMetadata, raw)
	base := tableio.FlatImageArgs{Scope: r.scope, Table: r.tb.SetMetadata(root.Object.Ref), Objects: []tableio.FlatImageObject{root}}
	removed, tombs := r.removed(t, meta, id, dir+"removed.avro", &base)
	var list bytes.Buffer
	if err := ice.WriteManifestList(2, &list, id, &parent, &seq, 0, []ice.ManifestFile{added, removed}); err != nil {
		t.Fatal(err)
	}
	listPath := dir + "snap-preview.avro"
	encoded, err := tableio.BuildOverwriteMetadata(r.ctx, tableio.OverwriteMetadataArgs{Scope: r.scope, Table: r.tb, Parent: raw,
		SnapshotID: id, TimestampMS: meta.LastUpdatedMillis() + 1, ManifestList: listPath})
	if err != nil {
		t.Fatal(err)
	}
	head, err := table.ParseMetadataBytes(encoded)
	if err != nil || head.CurrentSnapshot() == nil || head.CurrentSnapshot().SnapshotID != id ||
		head.CurrentSnapshot().ParentSnapshotID == nil || *head.CurrentSnapshot().ParentSnapshotID != parent ||
		head.SnapshotByID(parent) == nil || head.SnapshotByID(parent).ManifestList != meta.CurrentSnapshot().ManifestList {
		t.Fatalf("serialized child lost the historical parent: %v", err)
	}
	objects := []tableio.FlatImageObject{
		imageObject(dir+"preview.metadata.json", catalog.RoleIcebergMetadata, encoded),
		imageObject(listPath, catalog.RoleIcebergManifestList, list.Bytes()),
		imageObject(added.FilePath(), catalog.RoleIcebergManifest, avro),
		imageObject(removed.FilePath(), catalog.RoleIcebergManifest, tombs),
		imageObject(loc, catalog.RoleData, data),
	}
	a := tableio.FlatImageArgs{Table: r.tb.SetMetadata(objects[0].Object.Ref), Scope: r.scope, Objects: objects}
	image, err := tableio.ReadFlatOverwrite(r.ctx, base, a)
	if err != nil {
		t.Fatalf("reopen replacement: %v", err)
	}
	if err := r.captured.Preview.CheckSurvivors(r.ctx, r.tb.GetID(), integrity.DeleteRows{Schema: image.Schema, Survivors: image.Batch}); err != nil {
		t.Fatalf("replacement rows differ from the actual typed DELETE: %v", err)
	}
	r.checkBuilder(t, r.captured.Parents[r.tb.GetID()], id, meta.LastUpdatedMillis()+1)
	source, err := tableio.ReadFlatImage(r.ctx, base)
	if err != nil {
		t.Fatal(err)
	}

	if err := r.captured.Preview.CheckSurvivors(r.ctx, r.tb.GetID(), integrity.DeleteRows{Schema: source.Schema, Survivors: source.Batch}); errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
		t.Fatalf("unchanged original must not satisfy the typed DELETE: %v", err)
	}
	f, b := image.Schema.Wire().GetFields(), image.Batch.Wire()
	if len(f) != 1 || f[0].Id != 1 || f[0].Name != "id" || f[0].Type.GetPrimitive() != pb.PrimitiveType_PRIMITIVE_TYPE_INT64 ||
		len(b.Rows) != 1 || len(b.Rows[0].Values) != 1 || b.Rows[0].Values[0].GetInteger() != 2 {
		t.Fatalf("wrong replacement schema or rows: %v %v", f, b)
	}
	for _, fault := range []string{"omitted", "data sequence", "file sequence", "duplicate", "wrong deleting snapshot",
		"list parent", "tombstone NULL count", "manifest schema ID", "manifest schema field", "survivor NULL count", "survivor low", "survivor high",
		"survivor malformed bound", "survivor inclusive bounds", "survivor split in footer"} {
		var changedList, changedManifest bytes.Buffer
		manifests := []ice.ManifestFile{added}
		changed := []tableio.FlatImageObject{objects[0], objects[2], objects[4]}
		if strings.HasPrefix(fault, "survivor ") {
			entries, err := ice.ReadManifest(added, bytes.NewReader(avro), false)
			if err != nil {
				t.Fatal(err)
			}
			file := entries[0].DataFile()
			spec := meta.PartitionSpec()
			df, err := ice.NewDataFileBuilder(spec, ice.EntryContentData, loc, ice.ParquetFile, file.Partition(), nil, nil, file.Count(), file.FileSizeBytes())
			if err != nil {
				t.Fatal(err)
			}
			df.ColumnSizes(file.ColumnSizes()).ValueCounts(file.ValueCounts()).NullValueCounts(file.NullValueCounts())
			switch fault {
			case "survivor NULL count":
				df.NullValueCounts(map[int]int64{1: 1})
			case "survivor low":
				df.LowerBoundValues(map[int][]byte{1: {3, 0, 0, 0}})
			case "survivor high":
				df.UpperBoundValues(map[int][]byte{1: {1, 0, 0, 0, 0, 0, 0, 0}})
			case "survivor malformed bound":
				df.UpperBoundValues(map[int][]byte{1: {2}})
			case "survivor inclusive bounds":
				df.LowerBoundValues(map[int][]byte{1: {2, 0, 0, 0}}).UpperBoundValues(map[int][]byte{1: {2, 0, 0, 0, 0, 0, 0, 0}})
			case "survivor split in footer":
				df.SplitOffsets([]int64{file.FileSizeBytes() - 1})
			}
			entry := ice.NewManifestEntry(ice.EntryStatusADDED, nil, nil, nil, df.Build())
			m, err := ice.WriteManifest(added.FilePath(), &changedManifest, 2, spec, meta.CurrentSchema(), id, []ice.ManifestEntry{entry})
			if err != nil {
				t.Fatal(err)
			}
			manifests = []ice.ManifestFile{m, removed}
			changed[1] = imageObject(m.FilePath(), catalog.RoleIcebergManifest, changedManifest.Bytes())
			changed = append(changed, objects[3])
		} else if fault != "omitted" {
			entries, err := ice.ReadManifest(removed, bytes.NewReader(tombs), false)
			if err != nil {
				t.Fatal(err)
			}
			e := entries[0]
			file := e.DataFile()
			d, fs, deleted := e.DataSequenceNumber(), *e.FileSequenceNumber(), id
			if d <= 0 || fs >= seq {
				t.Fatal("sequence substitution controls require valid alternative sequences")
			}
			switch fault {
			case "tombstone NULL count":
				copy, err := ice.NewDataFileBuilder(meta.PartitionSpec(), file.ContentType(), file.FilePath(), file.FileFormat(),
					file.Partition(), nil, nil, file.Count(), file.FileSizeBytes())
				if err != nil {
					t.Fatal(err)
				}
				if order := file.SortOrderID(); order != nil {
					copy.SortOrderID(*order)
				}
				copy.ColumnSizes(file.ColumnSizes()).ValueCounts(file.ValueCounts()).NaNValueCounts(file.NaNValueCounts())
				copy.LowerBoundValues(file.LowerBoundValues()).UpperBoundValues(file.UpperBoundValues()).SplitOffsets(file.SplitOffsets())
				if file.NullValueCounts()[1] != 0 {
					t.Fatal("tombstone control requires a non-NULL input")
				}
				file = copy.NullValueCounts(map[int]int64{1: 1}).Build()
			case "data sequence":
				d--
			case "file sequence":
				fs++
			case "duplicate":
				entries = append(entries, e)
			case "wrong deleting snapshot":
				deleted = parent
			}
			entries[0] = ice.NewManifestEntry(ice.EntryStatusDELETED, &deleted, &d, &fs, file)
			schema := meta.CurrentSchema()
			switch fault {
			case "manifest schema ID":
				schema = ice.NewSchema(schema.ID+1, schema.Fields()...)
			case "manifest schema field":
				fields := schema.Fields()
				fields[0].Name = "other"
				schema = ice.NewSchema(schema.ID, fields...)
			}
			m, err := ice.WriteManifest(removed.FilePath(), &changedManifest, 2, meta.PartitionSpec(), schema, id, entries)
			if err != nil {
				t.Fatal(err)
			}
			manifests = append(manifests, m)
			changed = append(changed, imageObject(m.FilePath(), catalog.RoleIcebergManifest, changedManifest.Bytes()))
		}
		p := parent
		if fault == "list parent" {
			p++
		}
		if err := ice.WriteManifestList(2, &changedList, id, &p, &seq, 0, manifests); err != nil {
			t.Fatal(err)
		}
		changed = append(changed, imageObject(listPath, catalog.RoleIcebergManifestList, changedList.Bytes()))
		broken := a
		broken.Objects = changed
		live, err := tableio.ReadFlatImage(r.ctx, broken)
		if fault == "list parent" || fault == "wrong deleting snapshot" {
			if live.Batch.Wire() != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA {
				t.Fatalf("%s: flat read returned rows or the wrong error: %v", fault, err)
			}
		} else if err != nil || !live.Batch.Wire().EqualVT(b) {
			t.Fatalf("%s control must decode the same live rows: %v", fault, err)
		}
		got, err := tableio.ReadFlatOverwrite(r.ctx, base, broken)
		if fault == "survivor inclusive bounds" {
			if err != nil || !got.Batch.Wire().EqualVT(b) {
				t.Fatalf("inclusive long bounds changed the survivor: %v", err)
			}
			continue
		}
		want := pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT
		if fault == "survivor split in footer" {
			want = pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION
		} else if fault == "manifest schema ID" || fault == "manifest schema field" || strings.HasPrefix(fault, "survivor ") {
			want = pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA
		}
		if got.Batch.Wire() != nil || errors.Details(err).GetKind() != want {
			t.Fatalf("%s control: wrong overwrite result: %v", fault, err)
		}
	}
	a.Objects = objects[:4]
	if _, err := tableio.ReadFlatImage(r.ctx, a); errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
		t.Fatalf("missing survivor must not fall back to another source: %v", err)
	}
}

// checkBuilder builds from the preview's original frozen survivors, independently of the hand-built native oracle.
// It also reopens a refill of a tombstone-only snapshot and checks that an empty-to-empty rewrite is refused.
// It verifies the returned graph, transaction namespace, comparison with the DELETE and complete staging refund.
func (r rewriteProbe) checkBuilder(t *testing.T, base tableio.FlatImageArgs, id, stamp int64) {
	t.Helper()
	const ceiling = 32 * sizes.KiB
	l, err := disk.New(r.ctx, disk.Args{QuotaBytes: 2*ceiling + 1, HeadroomBytes: 1})
	if err != nil {
		t.Fatal(err)
	}
	s, err := staging.NewScope(r.ctx, staging.ScopeArgs{Parent: t.TempDir(), Ledger: l, MaxFiles: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := s.Close(r.ctx); err != nil {
			t.Error(err)
		}
	}()
	preview := r.captured.Preview
	want, ok := preview.Changed().Get(r.tb.GetID())
	if !ok {
		t.Fatal("expected historical table rewrite")
	}
	tx := strings.Repeat("d", 64)
	a := tableio.FlatReplacementArgs{Parent: base, Schema: want.Schema, Rows: want.Survivors,
		Attempt: model.NewAttemptKey(model.TransactionID(tx), 11), SnapshotID: id, TimestampMS: stamp, Staging: s, FileBytes: 128}
	if failed, err := tableio.BuildFlatReplacement(r.ctx, a); len(failed.Objects) != 0 ||
		errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED {
		t.Fatalf("expected file ceiling refusal with no image: %v", err)
	}
	a.FileBytes = ceiling
	build, err := r.captured.BuildReplacements(r.ctx, integrity.DeleteBuildArgs{Scope: r.scope, Attempt: a.Attempt,
		Snapshots: map[model.TableID]int64{r.tb.GetID(): id}, TimestampMS: stamp, Staging: s, FileBytes: ceiling, Objects: 4, Bytes: 4 * sizes.MiB})
	if err != nil || build == nil || len(build.Outputs) != 4 {
		t.Fatalf("expected metadata, list, manifest and data: %v", err)
	}
	result := build.Pairs[r.tb.GetID()].Child
	for _, file := range result.Objects {
		if !strings.HasPrefix(file.Object.Ref.Location, "az://warehouse/iceflow/tables/sales/items/attempts/"+tx+"/11/") {
			t.Fatalf("wrong replacement attempt: %v", file.Object.Ref)
		}
	}
	got, err := tableio.ReadFlatOverwrite(r.ctx, base, result)
	if err != nil {
		t.Fatalf("native writer produced an invalid overwrite: %v", err)
	}
	if err := preview.CheckSurvivors(r.ctx, r.tb.GetID(), integrity.DeleteRows{Schema: got.Schema, Survivors: got.Batch}); err != nil {
		t.Fatalf("native writer changed the survivor set: %v", err)
	}
	idTable := r.tb.GetID()
	pair := integrity.DeleteReplacement{Parent: base, Child: result}
	if err := preview.CheckReplacements(r.ctx, r.scope, map[model.TableID]integrity.DeleteReplacement{idTable: pair}); err != nil {
		t.Fatalf("complete replacement refused: %v", err)
	}
	alias := base
	alias.Objects = append([]tableio.FlatImageObject(nil), base.Objects...)
	root := base.Table.GetMetadata()
	root.Location = root.Location[:strings.LastIndexByte(root.Location, '/')+1] + "alias.metadata.json"
	alias.Objects[0].Object.Ref = root
	alias.Table = alias.Table.SetMetadata(root)
	a.Parent = alias
	other, err := tableio.BuildFlatReplacement(r.ctx, a)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tableio.ReadFlatOverwrite(r.ctx, alias, other); err != nil {
		t.Fatalf("alias control is not independently a valid replacement: %v", err)
	}
	a.Parent = base
	for _, test := range []struct {
		name  string
		pairs map[model.TableID]integrity.DeleteReplacement
	}{
		{"Error: changed table missing", nil},
		{"Error: replacement supplied for another table", map[model.TableID]integrity.DeleteReplacement{{1}: pair}},
		{"Error: extra table submitted", map[model.TableID]integrity.DeleteReplacement{idTable: pair, {1}: pair}},
		{"Error: valid replacement based on identical parent bytes at an unselected location", map[model.TableID]integrity.DeleteReplacement{
			idTable: {Parent: alias, Child: other}}},
	} {
		if err := preview.CheckReplacements(r.ctx, r.scope, test.pairs); errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
			t.Fatalf("%s: %v", test.name, err)
		}
	}
	parent, err := tableio.ReadFlatImage(r.ctx, base)
	if err != nil {
		t.Fatal(err)
	}
	wire := parent.Batch.Wire()
	nullableWire := wire.CloneVT()
	nullableWire.Rows[0].Values[0].Value = &pb.Scalar_Null{Null: &pb.Null{}}
	nullableWire.Rows[1].Values[0].Value = &pb.Scalar_Integer{Integer: 0}
	nullable, err := model.FreezeBatch(r.ctx, nullableWire)
	if err != nil {
		t.Fatal(err)
	}
	wire.Rows = nil
	empty, err := model.FreezeBatch(r.ctx, wire)
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name  string
		rows  model.Batch
		files int
	}{
		{"Success: remove every live file without adding data", empty, 3},
		{"Success: write both historical partition groups", parent.Batch, 5},
		{"Success: write and retire distinct NULL and zero tuples", nullable, 5},
	} {
		a.Rows = test.rows
		result, err := tableio.BuildFlatReplacement(r.ctx, a)
		if err != nil || len(result.Objects) != test.files {
			t.Fatalf("%s: got %d objects: %v", test.name, len(result.Objects), err)
		}
		got, err := tableio.ReadFlatOverwrite(r.ctx, base, result)
		if err != nil {
			t.Fatalf("%s: reopen: %v", test.name, err)
		}
		if same, err := got.Batch.SameRowBag(r.ctx, test.rows); err != nil || !same || !got.Schema.Equal(parent.Schema) {
			t.Fatalf("%s: reopened schema or rows differ: %v", test.name, err)
		}
		if test.rows == nullable {
			remove := a
			remove.Rows, remove.Parent, remove.SnapshotID, remove.TimestampMS = empty, result, id+1, stamp+1
			remove.Attempt = model.NewAttemptKey(model.TransactionID(tx), 12)
			child, err := tableio.BuildFlatReplacement(r.ctx, remove)
			if err != nil {
				t.Fatal("tombstone nullable partitions", err)
			}
			cleared, err := tableio.ReadFlatOverwrite(r.ctx, result, child)
			if err != nil || cleared.Batch.NumRows() != 0 {
				t.Fatal("nullable partition tombstones did not reopen as an empty replacement", err)
			}
		}
		if test.rows.NumRows() == 0 {
			refill := a
			refill.Parent, refill.SnapshotID, refill.TimestampMS = result, id+1, stamp+1
			refill.Attempt = model.NewAttemptKey(model.TransactionID(tx), 12)
			if noChange, err := tableio.BuildFlatReplacement(r.ctx, refill); len(noChange.Objects) != 0 ||
				errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
				t.Fatalf("empty-to-empty rewrite created output or lost its refusal: %v", err)
			}
			refill.Rows = parent.Batch
			child, err := tableio.BuildFlatReplacement(r.ctx, refill)
			if err != nil {
				t.Fatalf("refill deleted table: %v", err)
			}
			full, err := tableio.ReadFlatOverwriteFrom(r.ctx, result, child, empty)
			if err != nil {
				t.Fatalf("refill is not a direct overwrite of the empty snapshot: %v", err)
			}
			if same, err := full.Batch.SameRowBag(r.ctx, parent.Batch); err != nil || !same {
				t.Fatalf("refilled partition rows differ: %v", err)
			}
		}
		pair.Child = result
		if err := preview.CheckReplacements(r.ctx, r.scope, map[model.TableID]integrity.DeleteReplacement{idTable: pair}); errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
			t.Fatalf("%s: valid overwrite with incorrect DELETE survivors was not refused: %v", test.name, err)
		}
	}
	grant, err := l.Reserve(r.ctx, 2*ceiling)
	if err != nil {
		t.Fatalf("builder retained staging charge: %v", err)
	}
	if err := grant.Release(r.ctx); err != nil {
		t.Fatal(err)
	}
}
