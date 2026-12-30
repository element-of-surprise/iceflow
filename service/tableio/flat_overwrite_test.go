package tableio

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"slices"
	"strings"
	"testing"

	ice "github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// TestOverwriteHistory changes retained metadata in otherwise readable child images. Both sides have identical
// empty live row sets; neither supplies the historical manifest list. Equal log timestamps do not erase entry order.
// Gaps above allocated field IDs are intentional.
func TestOverwriteHistory(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	files := map[string][]byte{}
	tb, objects := closureTable(t, files, "items", model.TableID{1})
	scope := catalog.Scope{Account: "fixture", Container: "warehouse"}
	dir := strings.TrimSuffix(tb.Metadata.Location, "table.metadata.json")
	root := bytes.Replace(files[tb.Metadata.Location], []byte(`"snapshots":[`), []byte(`"properties":{
			"history.expire.max-snapshot-age-ms":"86400000","example.empty":"","write.metadata.previous-versions-max":"3"},"refs":{
			"main":{"snapshot-id":7,"type":"branch","min-snapshots-to-keep":3},
			"backup":{"snapshot-id":7,"type":"tag","max-ref-age-ms":12000},
			"stable":{"snapshot-id":7,"type":"branch","min-snapshots-to-keep":2}},
			"snapshot-log":[{"snapshot-id":5,"timestamp-ms":10},{"snapshot-id":7,"timestamp-ms":10}],
			"metadata-log":[{"timestamp-ms":4,"metadata-file":"`+dir+`a.metadata.json"},
			{"timestamp-ms":6,"metadata-file":"`+dir+`b.metadata.json"},{"timestamp-ms":6,"metadata-file":"`+dir+`c.metadata.json"}],
			"snapshots":[{"snapshot-id":3,"timestamp-ms":7,"sequence-number":0,"manifest-list":"`+dir+`snap-3.avro"},
			{"snapshot-id":5,"timestamp-ms":8,"sequence-number":0,"manifest-list":"`+dir+`snap-5.avro"},`), 1)
	root = bytes.Replace(root, []byte(`"last-column-id":1`), []byte(`"last-column-id":10`), 1)
	root = bytes.Replace(root, []byte(`"schemas":[`), []byte(`"schemas":[{"type":"struct","schema-id":4,"fields":[
		{"id":2,"name":"old_list","required":false,"type":{"type":"list","element-id":3,"element-required":false,"element":"int"}}]},
		{"type":"struct","schema-id":2,"fields":[{"id":1,"name":"id","required":true,"type":"long"}]},`), 1)
	root = bytes.Replace(root, []byte(`"last-partition-id":999`), []byte(`"last-partition-id":1010`), 1)
	root = bytes.Replace(root, []byte(`"sort-orders":[`), []byte(`"sort-orders":[{"order-id":3,"fields":[
		{"source-id":1,"transform":"bucket[8]","direction":"desc","null-order":"nulls-last"},
		{"source-id":1,"transform":"identity","direction":"asc","null-order":"nulls-first"}]},`), 1)
	root = bytes.Replace(root, []byte(`"partition-specs":[`), []byte(`"partition-specs":[{"spec-id":4,"fields":[
		{"source-id":1,"field-id":1001,"name":"old_id","transform":"identity"},
		{"source-id":1,"field-id":1002,"name":"old_bucket","transform":"bucket[8]"}]},{"spec-id":2,"fields":[]},`), 1)
	imageFile := func(loc string, role catalog.ObjectRole, data []byte) FlatImageObject {
		return FlatImageObject{Object: catalog.ClosureObject{Role: role, Ref: model.ObjectRef{Location: loc,
			Digest: sha256.Sum256(data), Size: int64(len(data))}}, Bytes: data}
	}
	old := imageFile(tb.Metadata.Location, catalog.RoleIcebergMetadata, root)
	tb.Metadata = old.Object.Ref
	base := FlatImageArgs{Scope: scope, Table: tb.Immutable(), Objects: []FlatImageObject{old,
		{Object: objects[0], Bytes: files[objects[0].Ref.Location]}}}
	list := dir + "snap-9.avro"
	raw, err := BuildOverwriteMetadata(ctx, OverwriteMetadataArgs{Scope: scope, Table: base.Table, Parent: root, ManifestList: list, SnapshotID: 9, TimestampMS: 20})
	if err != nil {
		t.Fatal(err)
	}
	var avro bytes.Buffer
	p, seq := int64(7), int64(2)
	if err := ice.WriteManifestList(2, &avro, 9, &p, &seq, 0, nil); err != nil {
		t.Fatal(err)
	}
	type storedSpec struct {
		ID     int                  `json:"spec-id"`
		Fields []ice.PartitionField `json:"fields"`
	}
	type storedOrder struct {
		ID     int               `json:"order-id"`
		Fields []table.SortField `json:"fields"`
	}
	type history struct {
		root      string
		Refs      map[string]table.SnapshotRef `json:"refs"`
		Snapshots []table.Snapshot             `json:"snapshots"`
		Log       []table.SnapshotLogEntry     `json:"snapshot-log"`
		Files     []table.MetadataLogEntry     `json:"metadata-log"`
		Updated   int64                        `json:"last-updated-ms"`
		Location  string                       `json:"location"`
		Props     map[string]string            `json:"properties"`
		Column    int                          `json:"last-column-id"`
		Partition int                          `json:"last-partition-id"`
		Specs     []storedSpec                 `json:"partition-specs"`
		Default   int                          `json:"default-spec-id"`
		Schemas   []*ice.Schema                `json:"schemas"`
		Current   int                          `json:"current-schema-id"`
		Orders    []storedOrder                `json:"sort-orders"`
		SortID    int                          `json:"default-sort-order-id"`
	}
	stamp := func(h *history, ms int64) {
		h.Updated = ms
		h.Log[2].TimestampMs = ms
		h.Snapshots[3].TimestampMs = ms
	}
	tests := []struct {
		name    string
		edit    func(*history)
		wantErr bool
	}{
		{"Success: original gap watermarks retained", nil, false},
		{"Error: child root reuses a retained metadata file", func(h *history) { h.root = dir + "b.metadata.json" }, true},
		{"Error: child root reuses a metadata file trimmed by this update", func(h *history) { h.root = dir + "a.metadata.json" }, true},
		{"Error: retained previous file dropped", func(h *history) { h.Files = h.Files[1:] }, true},
		{"Error: wrong previous file retained", func(h *history) { h.Files[0].MetadataFile = dir + "a.metadata.json" }, true},
		{"Error: previous files with tied timestamps reordered", func(h *history) { slices.Reverse(h.Files[:2]) }, true},
		{"Error: retained previous file timestamp changed", func(h *history) { h.Files[0].TimestampMs-- }, true},
		{"Error: immediate predecessor timestamp changed", func(h *history) { h.Files[2].TimestampMs++ }, true},
		{"Error: previous file retained past limit", func(h *history) {
			h.Files = slices.Insert(h.Files, 0, table.MetadataLogEntry{MetadataFile: dir + "a.metadata.json", TimestampMs: 4})
		}, true},
		{"Success: overwrite at parent update time", func(h *history) { stamp(h, 10) }, false},
		{"Error: matching overwrite times before parent update", func(h *history) { stamp(h, 9) }, true},
		{"Error: only the overwrite snapshot time changed", func(h *history) { h.Snapshots[3].TimestampMs++ }, true},
		{"Error: snapshot log prefix truncated", func(h *history) { h.Log = h.Log[1:] }, true},
		{"Error: snapshot log prefix reordered at equal timestamps", func(h *history) { slices.Reverse(h.Log[:2]) }, true},
		{"Error: retained snapshot log time changed", func(h *history) { h.Log[0].TimestampMs-- }, true},
		{"Error: missing overwrite log entry", func(h *history) { h.Log = h.Log[:2] }, true},
		{"Error: duplicate overwrite log entry", func(h *history) { h.Log = append(h.Log, h.Log[2]) }, true},
		{"Error: log ends at parent", func(h *history) { h.Log[2].SnapshotID = 7 }, true},
		{"Error: overwrite log time differs from snapshot", func(h *history) { h.Log[2].TimestampMs-- }, true},
		{"Error: metadata time differs from overwrite", func(h *history) { h.Updated++ }, true},
		{"Success: sort order registry reordered", func(h *history) { slices.Reverse(h.Orders) }, false},
		{"Error: historical sort order removed", func(h *history) { h.Orders = h.Orders[1:] }, true},
		{"Error: default sort order changed", func(h *history) { h.SortID = 3 }, true},
		{"Error: sort order renumbered", func(h *history) { h.Orders[0].ID++ }, true},
		{"Error: new sort order added", func(h *history) {
			h.Orders = append(h.Orders, storedOrder{4, h.Orders[0].Fields[1:]})
		}, true},
		{"Error: historical sort transform changed", func(h *history) {
			h.Orders[0].Fields[0].Transform = ice.BucketTransform{NumBuckets: 16}
		}, true},
		{"Error: historical sort precedence changed", func(h *history) { slices.Reverse(h.Orders[0].Fields) }, true},
		{"Error: historical sort direction changed", func(h *history) { h.Orders[0].Fields[0].Direction = table.SortASC }, true},
		{"Error: historical sort source changed", func(h *history) { h.Orders[0].Fields[1].SourceIDs = []int{2} }, true},
		{"Error: historical null ordering changed", func(h *history) { h.Orders[0].Fields[0].NullOrder = table.NullsFirst }, true},
		{"Success: schema registry order is immaterial", func(h *history) { slices.Reverse(h.Schemas) }, false},
		{"Error: historical schema removed", func(h *history) { h.Schemas = h.Schemas[1:] }, true},
		{"Error: historical schema renumbered", func(h *history) { h.Schemas[0].ID++ }, true},
		{"Error: extra schema added", func(h *history) { h.Schemas = append(h.Schemas, ice.NewSchema(7, h.Schemas[0].Fields()...)) }, true},
		{"Error: current schema moved to identical fields at another ID", func(h *history) { h.Current = 2 }, true},
		{"Error: historical field requiredness changed", func(h *history) {
			f := h.Schemas[0].Field(0)
			f.Required = !f.Required
			h.Schemas[0] = ice.NewSchema(h.Schemas[0].ID, f)
		}, true},
		{"Error: nested element identity changed only in historical schema", func(h *history) {
			f := h.Schemas[0].Field(0)
			f.Type = &ice.ListType{ElementID: 6, Element: ice.Int32Type{}}
			h.Schemas[0] = ice.NewSchema(h.Schemas[0].ID, f)
		}, true},
		{"Success: retained snapshot order is immaterial", func(h *history) { slices.Reverse(h.Snapshots) }, false},
		{"Error: new snapshot omits the selected schema ID", func(h *history) { h.Snapshots[3].SchemaID = nil }, true},
		{"Error: new snapshot names a retained but noncurrent schema", func(h *history) {
			id := h.Schemas[1].ID
			h.Snapshots[3].SchemaID = &id
		}, true},
		{"Success: spec registry order is immaterial", func(h *history) { slices.Reverse(h.Specs) }, false},
		{"Error: default moved to another retained empty spec", func(h *history) { h.Default = 2 }, true},
		{"Error: historical spec removed", func(h *history) { h.Specs = h.Specs[1:] }, true},
		{"Error: historical spec renumbered", func(h *history) { h.Specs[0].ID++ }, true},
		{"Error: unrelated spec added", func(h *history) { h.Specs = append(h.Specs, storedSpec{8, []ice.PartitionField{}}) }, true},
		{"Error: historical fields reordered", func(h *history) { slices.Reverse(h.Specs[0].Fields) }, true},
		{"Error: historical bucket count changed", func(h *history) { h.Specs[0].Fields[1].Transform = ice.BucketTransform{NumBuckets: 16} }, true},
		{"Error: lower still-valid column allocation watermark", func(h *history) { h.Column-- }, true},
		{"Error: advance column allocation during DELETE", func(h *history) { h.Column++ }, true},
		{"Error: lower still-valid partition field allocation watermark", func(h *history) { h.Partition-- }, true},
		{"Error: advance partition field allocation during DELETE", func(h *history) { h.Partition++ }, true},
		{"Error: table root differs by one trailing slash", func(h *history) { h.Location += "/" }, true},
		{"Error: table retention policy changed", func(h *history) { h.Props["history.expire.max-snapshot-age-ms"] = "1" }, true},
		{"Error: empty-valued property removed", func(h *history) { delete(h.Props, "example.empty") }, true},
		{"Error: new empty-valued property", func(h *history) { h.Props["example.extra"] = "" }, true},
		{"Error: same number of properties but another empty-valued key", func(h *history) {
			delete(h.Props, "example.empty")
			h.Props["example.other"] = ""
		}, true},
		{"Error: main retention removed", func(h *history) {
			r := h.Refs["main"]
			r.MinSnapshotsToKeep = nil
			h.Refs["main"] = r
		}, true},
		{"Error: backup tag moved", func(h *history) {
			r := h.Refs["backup"]
			r.SnapshotID = 5
			h.Refs["backup"] = r
		}, true},
		{"Error: tag removed", func(h *history) { delete(h.Refs, "backup") }, true},
		{"Error: another branch advanced alongside main", func(h *history) {
			r := h.Refs["stable"]
			r.SnapshotID = 9
			h.Refs["stable"] = r
		}, true},
		{"Error: tag added", func(h *history) { h.Refs["extra"] = h.Refs["backup"] }, true},
		{"Error: older record changed", func(h *history) { h.Snapshots[0].ManifestList = dir + "snap-other.avro" }, true},
		{"Error: new snapshot reuses historical list location", func(h *history) { h.Snapshots[3].ManifestList = h.Snapshots[0].ManifestList }, true},
		{"Error: older unlogged record removed", func(h *history) { h.Snapshots = h.Snapshots[1:] }, true},
		{"Error: extra snapshot added", func(h *history) {
			extra := h.Snapshots[0]
			extra.SnapshotID = 4
			h.Snapshots = append(h.Snapshots, extra)
		}, true},
	}
	for _, test := range tests {
		h := history{root: dir + "next.metadata.json"}
		var doc map[string]json.RawMessage
		if err := json.Unmarshal(raw, &h); err != nil || len(h.Snapshots) != 4 || h.Snapshots[0].SnapshotID != 3 || h.Snapshots[3].SnapshotID != 9 {
			t.Fatalf("invalid history fixture: %v", err)
		}
		if !slices.Equal(h.Log, []table.SnapshotLogEntry{{SnapshotID: 5, TimestampMs: 10}, {SnapshotID: 7, TimestampMs: 10}, {SnapshotID: 9, TimestampMs: 20}}) {
			t.Fatal("builder did not preserve and extend the ordered snapshot log")
		}
		wantFiles := []table.MetadataLogEntry{{MetadataFile: dir + "b.metadata.json", TimestampMs: 6},
			{MetadataFile: dir + "c.metadata.json", TimestampMs: 6}, {MetadataFile: tb.Metadata.Location, TimestampMs: 10}}
		if !slices.Equal(h.Files, wantFiles) {
			t.Fatal("builder did not retain the expected metadata-log suffix")
		}
		slices.SortFunc(h.Specs, func(a, b storedSpec) int { return b.ID - a.ID })
		if len(h.Specs) != 3 || h.Specs[0].ID != 4 || len(h.Specs[0].Fields) != 2 || h.Default != 0 {
			t.Fatal("builder did not preserve the historical partition spec")
		}
		slices.SortFunc(h.Schemas, func(a, b *ice.Schema) int { return b.ID - a.ID })
		if len(h.Schemas) != 3 || h.Schemas[0].ID != 4 || h.Schemas[1].ID != 2 || h.Current != 0 {
			t.Fatal("builder did not preserve the historical schemas")
		}
		slices.SortFunc(h.Orders, func(a, b storedOrder) int { return b.ID - a.ID })
		if len(h.Orders) != 2 || h.Orders[0].ID != 3 || len(h.Orders[0].Fields) != 2 || h.SortID != 0 {
			t.Fatal("builder did not preserve the sort orders")
		}
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatal(err)
		}
		if test.edit != nil {
			test.edit(&h)
		}
		for key, value := range map[string]any{"refs": h.Refs, "snapshots": h.Snapshots, "location": h.Location,
			"properties": h.Props, "last-column-id": h.Column, "last-partition-id": h.Partition, "partition-specs": h.Specs,
			"default-spec-id": h.Default, "schemas": h.Schemas, "current-schema-id": h.Current,
			"sort-orders": h.Orders, "default-sort-order-id": h.SortID, "snapshot-log": h.Log, "last-updated-ms": h.Updated,
			"metadata-log": h.Files} {
			doc[key], err = json.Marshal(value)
			if err != nil {
				t.Fatal(err)
			}
		}
		body, err := json.Marshal(doc)
		if err != nil {
			t.Fatal(err)
		}
		newRoot := imageFile(h.root, catalog.RoleIcebergMetadata, body)
		currentList := list
		for _, snap := range h.Snapshots {
			if snap.SnapshotID == 9 {
				currentList = snap.ManifestList
			}
		}
		child := FlatImageArgs{Scope: scope, Table: base.Table.SetMetadata(newRoot.Object.Ref), Objects: []FlatImageObject{
			newRoot, imageFile(currentList, catalog.RoleIcebergManifestList, avro.Bytes())}}
		if rows, err := ReadFlatImage(ctx, child); err != nil || rows.Batch.Wire() == nil || rows.Batch.NumRows() != 0 {
			t.Fatalf("%s: child not independently readable: %v", test.name, err)
		}
		got, err := ReadFlatOverwrite(ctx, base, child)
		if (err != nil) != test.wantErr || (got.Batch.Wire() == nil) != test.wantErr ||
			test.wantErr && errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
			t.Fatalf("%s: wrong overwrite result: %v", test.name, err)
		}
	}
}

// TestReadFlatOverwrite checks metadata lineage, retention limits and the inclusive per-image entry bound with v2 records.
// The old entries in this empty image are historical deletions; they still count against the scan bound.
func TestReadFlatOverwrite(t *testing.T) {
	t.Parallel()
	raw := map[string][]byte{}
	tb, objects := closureTable(t, raw, "items", model.TableID{1})
	scope := catalog.Scope{Account: "fixture", Container: "warehouse"}
	obj := func(path string, role catalog.ObjectRole, data []byte) FlatImageObject {
		return FlatImageObject{Object: catalog.ClosureObject{Role: role, Ref: model.ObjectRef{Location: path,
			Digest: sha256.Sum256(data), Size: int64(len(data))}}, Bytes: data}
	}
	dir := strings.TrimSuffix(tb.Metadata.Location, "table.metadata.json")
	const invalid, bound = pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED
	tests := []struct {
		name                  string
		history               int
		previous              string
		newListBase           int64
		want                  pb.ErrorKind
		retention, deleteMode string
	}{
		{"Success: 128 historical entries still fit", 128, tb.Metadata.Location, 7, 0, "", ""},
		{"Success: zero retention keeps only immediate predecessor", 1, tb.Metadata.Location, 7, 0, "0", ""},
		{"Success: nonnumeric retention uses writer default", 1, tb.Metadata.Location, 7, 0, "invalid", ""},
		{"Error: matching external images enable automatic deletion", 1, tb.Metadata.Location, 7, pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION, "", "true"},
		{"Error: 129 historical entries exceed the bound", 129, tb.Metadata.Location, 7, bound, "", ""},
		{"Error: same parent snapshot under a different metadata location", 1, dir + "alias.metadata.json", 7, invalid, "", ""},
		{"Error: wrong parent in the manifest list header", 1, tb.Metadata.Location, 8, invalid, "", ""},
	}
	for _, test := range tests {
		root := raw[tb.Metadata.Location]
		if test.deleteMode != "" {
			root = bytes.Replace(root, []byte(`"snapshots":[`), []byte(`"properties":{"write.metadata.delete-after-commit.enabled":"false"},"snapshots":[`), 1)
		}
		if test.retention != "" {
			root = bytes.Replace(root, []byte(`"snapshots":[`), []byte(`"properties":{"write.metadata.previous-versions-max":"`+
				test.retention+`"},"metadata-log":[{"timestamp-ms":3,"metadata-file":"`+dir+`early.metadata.json"}],"snapshots":[`), 1)
		}
		oldRoot := obj(tb.Metadata.Location, catalog.RoleIcebergMetadata, root)
		schema := ice.NewSchema(0, ice.NestedField{ID: 1, Name: "id", Required: true, Type: ice.Int64Type{}})
		dataPath := strings.Replace(dir+"retired.parquet", "/metadata/", "/data/", 1)
		df, err := ice.NewDataFileBuilder(*ice.UnpartitionedSpec, ice.EntryContentData, dataPath, ice.ParquetFile, nil, nil, nil, 1, 200)
		if err != nil {
			t.Fatal(err)
		}
		id, seq := int64(7), int64(1)
		entry := ice.NewManifestEntry(ice.EntryStatusDELETED, &id, &seq, &seq, df.Build())
		entries := make([]ice.ManifestEntry, test.history)
		for i := range entries {
			entries[i] = entry
		}
		var manifest, list, nextList bytes.Buffer
		m, err := ice.WriteManifest(dir+"history.avro", &manifest, 2, *ice.UnpartitionedSpec, schema, id, entries)
		if err != nil {
			t.Fatal(err)
		}
		if err := ice.WriteManifestList(2, &list, id, nil, &seq, 0, []ice.ManifestFile{m}); err != nil {
			t.Fatal(err)
		}
		selected := tb
		selected.Metadata = oldRoot.Object.Ref
		base := FlatImageArgs{Scope: scope, Table: selected.Immutable(), Objects: []FlatImageObject{oldRoot,
			obj(objects[0].Ref.Location, catalog.RoleIcebergManifestList, list.Bytes()), obj(m.FilePath(), catalog.RoleIcebergManifest, manifest.Bytes())}}
		newList := dir + "snap-new.avro"
		ref := oldRoot.Object.Ref
		ref.Location = test.previous
		body, err := BuildOverwriteMetadata(t.Context(), OverwriteMetadataArgs{Scope: scope, Table: base.Table.SetMetadata(ref),
			Parent: oldRoot.Bytes, ManifestList: newList, SnapshotID: 9, TimestampMS: 20})
		if err != nil {
			t.Fatal(err)
		}
		nextSeq := seq + 1
		if err := ice.WriteManifestList(2, &nextList, 9, &test.newListBase, &nextSeq, 0, nil); err != nil {
			t.Fatal(err)
		}
		if test.deleteMode != "" {
			change := func(data []byte) []byte {
				old := []byte(`"write.metadata.delete-after-commit.enabled":"false"`)
				if !bytes.Contains(data, old) {
					t.Fatal("fixture is missing its deletion setting")
				}
				return bytes.Replace(data, old, []byte(`"write.metadata.delete-after-commit.enabled":"`+test.deleteMode+`"`), 1)
			}
			base.Objects[0] = obj(tb.Metadata.Location, catalog.RoleIcebergMetadata, change(root))
			base.Table = base.Table.SetMetadata(base.Objects[0].Object.Ref)
			body = change(body)
			if _, err := ReadFlatImage(t.Context(), base); err != nil {
				t.Fatal("rewrite policy prevented a read-only image scan", err)
			}
		}
		newRoot := obj(dir+"next.metadata.json", catalog.RoleIcebergMetadata, body)
		child := FlatImageArgs{Scope: scope, Table: base.Table.SetMetadata(newRoot.Object.Ref), Objects: []FlatImageObject{newRoot,
			obj(newList, catalog.RoleIcebergManifestList, nextList.Bytes())}}
		if test.history == 128 {
			broken := base
			broken.Objects = slices.Clone(base.Objects)
			broken.Objects[0].Object.Ref.Digest = model.Digest{}
			for _, preflight := range []struct {
				name    string
				objects []FlatImageObject
				want    pb.ErrorKind
			}{
				{"Error: child shares a non-root parent file", append(slices.Clone(child.Objects), base.Objects[2]), invalid},
				{"Error: child count exceeds the image bound", make([]FlatImageObject, 65), bound},
			} {
				next := child
				next.Objects = preflight.objects
				got, err := ReadFlatOverwrite(t.Context(), broken, next)
				if got.Batch.Wire() != nil || errors.Details(err).GetKind() != preflight.want {
					t.Fatalf("%s: decoded the damaged parent before checking child inventory: %v", preflight.name, err)
				}
			}
		}
		got, err := ReadFlatOverwrite(t.Context(), base, child)
		if test.want != 0 {
			if got.Batch.Wire() != nil || errors.Details(err).GetKind() != test.want {
				t.Fatalf("%s: wrong overwrite refusal: %v", test.name, err)
			}
		} else if err != nil || got.Batch.Wire() == nil || got.Batch.NumRows() != 0 {
			t.Fatalf("%s: wrong overwrite: %v", test.name, err)
		}
	}
}
