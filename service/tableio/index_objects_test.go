package tableio

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	iceberg "github.com/apache/iceberg-go"
	"github.com/cockroachdb/pebble/sstable"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
	"google.golang.org/protobuf/proto"
)

// checkIndexRootBudget checks the minimum GET and byte demand of a selected metadata and index manifest pair.
// Unknown manifest sizes still cost a GET; an exact full budget must verify the persisted bytes and all leaves.
// A later manifest on the same table keeps its reservation while the first manifest's runs are admitted.
func checkIndexRootBudget(t *testing.T, scope catalog.Scope, tbl model.Table, files map[string][]byte) {
	t.Helper()
	tbl.Indexes = slices.Clone(tbl.Indexes)
	tbl.Metadata.Size = int64(len(files[tbl.Metadata.Location]))
	indexBytes := int64(len(files[tbl.Indexes[0].Manifest.Location]))
	var total int64
	for _, file := range files {
		total += int64(len(file))
	}
	for _, test := range []struct {
		name              string
		size, bytes       int64
		reads, wantOpened int
		wantErr           bool
	}{
		{"Error: unknown-size manifest still requires a second GET", 0, total, 1, 0, true},
		{"Error: known manifest and metadata exceed remaining bytes", indexBytes, tbl.Metadata.Size + indexBytes - 1, 5, 0, true},
		{"Success: minimum demand is not charged twice", indexBytes, total, 5, 5, false},
	} {
		tbl.Indexes[0].Manifest.Size = test.size
		snap := model.CatalogSnapshot{ID: model.SnapshotID{1}, Tables: map[model.TableName]model.ImTable{tbl.Name: tbl.Immutable()}}
		var opened []string
		r, err := NewClosureResolver(t.Context(), indexStore{files: files, reads: &opened}, scope, WithClosureBudget(test.reads, test.bytes))
		if err != nil {
			t.Fatal(err)
		}
		got, err := r.Resolve(t.Context(), catalog.ClosureArgs{Snapshot: snap.Immutable(), Tables: immutable.NewSlice([]model.TableID{tbl.ID})})
		if (err != nil) != test.wantErr || len(opened) != test.wantOpened || got.Len() != test.wantOpened ||
			test.wantErr && errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INDEX_UNAVAILABLE {
			t.Fatalf("%s: opened %v, got %d objects, err %v", test.name, opened, got.Len(), err)
		}
	}
	// Four GETs cover metadata, the first manifest and both its runs, but not the next manifest.
	tbl.Indexes[0].Manifest.Size = indexBytes
	next := tbl.Indexes[0]
	next.ConstraintID = "another"
	next.Manifest.Location = strings.Replace(next.Manifest.Location, "/indexes/"+tbl.Indexes[0].ConstraintID+"/", "/indexes/another/", 1)
	tbl.Indexes = append(tbl.Indexes, next)
	snap := model.CatalogSnapshot{ID: model.SnapshotID{1}, Tables: map[model.TableName]model.ImTable{tbl.Name: tbl.Immutable()}}
	var throughRuns int64
	for loc, data := range files {
		if strings.HasSuffix(loc, ".sst") {
			throughRuns += int64(len(data))
		}
	}
	throughRuns += tbl.Metadata.Size + indexBytes
	for _, test := range []struct {
		name   string
		budget closureOptions
		limit  int
	}{
		{"Error: later index requires a reserved GET", closureOptions{4, total + indexBytes}, 6},
		{"Error: later index requires its declared bytes", closureOptions{6, throughRuns + indexBytes - 1}, 6},
		{"Error: later index requires a distinct-object slot", closureOptions{}, 4},
	} {
		var opened []string
		r := resolver{get: indexStore{files: files, reads: &opened}.Get, scope: scope, budget: test.budget, limit: test.limit}
		got, err := r.Resolve(t.Context(), catalog.ClosureArgs{Snapshot: snap.Immutable(), Tables: immutable.NewSlice([]model.TableID{tbl.ID})})
		if got.Len() != 0 || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INDEX_UNAVAILABLE ||
			!slices.Equal(opened, []string{tbl.Metadata.Location, tbl.Indexes[0].Manifest.Location}) {
			t.Fatalf("%s: opened %v, got %d objects, err %v", test.name, opened, got.Len(), err)
		}
	}
}

// indexStore lends immutable fixture bytes; embedding the unused methods leaves unexpected calls fatal.
type indexStore struct {
	blob.Store
	files map[string][]byte
	reads *[]string
}

// Get reports the actual fixture object's digest, even when it differs from the digest in a manifest.
func (s indexStore) Get(_ context.Context, loc string) (blob.Object, error) {
	*s.reads = append(*s.reads, loc)
	b, ok := s.files[loc]
	if !ok {
		return blob.Object{}, os.ErrNotExist
	}
	return blob.Object{Body: io.NopCloser(bytes.NewReader(b)), Ref: model.ObjectRef{
		Location: loc, Size: int64(len(b)), Digest: sha256.Sum256(b),
	}}, nil
}

// indexRunFile writes a real SSTable containing one absolute count. The retention walk never decodes that count.
func indexRunFile(t *testing.T, count uint64) []byte {
	t.Helper()
	f, err := os.CreateTemp(t.TempDir(), "run-*.sst")
	if err != nil {
		t.Fatal(err)
	}
	w := sstable.NewWriter(f, sstable.WriterOptions{})
	if err := w.Set([]byte("key"), binary.BigEndian.AppendUint64(nil, count)); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(f.Name())
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// TestIndexObjects binds a persisted golden manifest to an actual Iceberg metadata document and two real SSTables.
// The keys and counts are not used to answer any query. Each refusal must discard even previously verified objects.
func TestIndexObjects(t *testing.T) {
	t.Parallel()
	raw, err := os.ReadFile(filepath.Join("..", "catalog", "testdata", "persisted", "v1", "index-manifest.pb"))
	if err != nil {
		t.Fatal(err)
	}
	base := &storage.IndexManifestRecord{}
	if err := proto.Unmarshal(raw, base); err != nil {
		t.Fatal(err)
	}
	id, err := model.ParseTableID(t.Context(), base.TableUuid)
	if err != nil {
		t.Fatal(err)
	}
	constraint, err := model.FreezeConstraint(t.Context(), &pb.Constraint{Id: base.ConstraintId, Name: "pk",
		Definition: &pb.Constraint_PrimaryKey{PrimaryKey: &pb.KeyConstraint{FieldIds: []int32{1}}}})
	if err != nil {
		t.Fatal(err)
	}
	dir := strings.TrimSuffix(base.Metadata.Location, "metadata/example.metadata.json")
	list := dir + "metadata/snap-7.avro"
	indexDir := dir + "indexes/" + base.ConstraintId + "/"
	index, old, last := indexDir+"manifest.pb", indexDir+"old.sst", indexDir+"last.sst"
	old = strings.Replace(old, "/1/indexes/", "/2/indexes/", 1)
	seq := int64(1)
	var avro bytes.Buffer
	if err := iceberg.WriteManifestList(2, &avro, 7, nil, &seq, 0, nil); err != nil {
		t.Fatal(err)
	}
	meta := []byte(fmt.Sprintf(`{"format-version":2,"table-uuid":%q,"location":%q,"last-sequence-number":1,
		"last-updated-ms":10,"last-column-id":1,"schemas":[{"type":"struct","schema-id":0,"fields":[{"id":1,
		"name":"id","required":true,"type":"long"}]}],"current-schema-id":0,"partition-specs":[{"spec-id":0,"fields":[]}],
		"default-spec-id":0,"last-partition-id":999,"sort-orders":[{"order-id":0,"fields":[]}],"default-sort-order-id":0,
		"current-snapshot-id":7,"snapshots":[{"snapshot-id":7,"timestamp-ms":10,"sequence-number":1,"manifest-list":%q}]}`,
		base.TableUuid, dir, list))
	metaRef := model.ObjectRef{Location: base.Metadata.Location, Digest: sha256.Sum256(meta)}
	base.Metadata.Sha256 = hex.EncodeToString(metaRef.Digest[:])
	base.DataSnapshot = &storage.IndexManifestRecord_SnapshotId{SnapshotId: 7}
	files := map[string][]byte{old: indexRunFile(t, 1), last: indexRunFile(t, 0), list: avro.Bytes(), metaRef.Location: meta}
	for _, path := range []string{old, last} {
		base.Runs = append(base.Runs, &storage.IndexRun{Location: path, Sha256: fmt.Sprintf("%x", sha256.Sum256(files[path])),
			ByteLength: uint64(len(files[path])), Entries: 1, MinimumKey: []byte("key"), MaximumKey: []byte("key")})
	}
	exactKey := func(native string, declared *pb.DataType) func(*storage.IndexManifestRecord, map[string][]byte) {
		return func(m *storage.IndexManifestRecord, f map[string][]byte) {
			loc := m.Metadata.Location
			f[loc] = bytes.Replace(f[loc], []byte(`"type":"long"`), fmt.Appendf(nil, `"type":%q`, native), 1)
			m.Metadata.Sha256 = fmt.Sprintf("%x", sha256.Sum256(f[loc]))
			schema, err := model.FreezeSchema(t.Context(), &pb.Schema{Fields: []*pb.Field{{Id: 1, Name: "id", Required: true, Type: declared}}})
			if err != nil {
				t.Fatal(err)
			}
			table := model.Table{ID: id, Schema: schema, Constraints: []model.Constraint{constraint}}
			bound, err := catalog.DeriveIndexKey(t.Context(), table.Immutable(), constraint.ID())
			if err != nil {
				t.Fatal(err)
			}
			m.KeySchema, m.KeySchemaSha256 = bound.Schema, fmt.Sprintf("%x", bound.SchemaDigest[:])
		}
	}
	decimal := &pb.DataType{Kind: &pb.DataType_Decimal{Decimal: &pb.DecimalType{Precision: 38, Scale: 4}}}
	fixed := &pb.DataType{Kind: &pb.DataType_FixedBytes{FixedBytes: 16}}
	tests := []struct {
		name    string
		change  func(*storage.IndexManifestRecord, map[string][]byte)
		wantErr bool
	}{
		{"Success: both runs retained including the latest tombstone", nil, false},
		{"Success: decimal key bound to the stored precision and scale", exactKey("decimal(38, 4)", decimal), false},
		{"Success: fixed key bound to its declared width", exactKey("fixed[16]", fixed), false},
		{"Error: decimal manifest has stale scale", exactKey("decimal(38, 3)", decimal), true},
		{"Error: fixed manifest has stale width", exactKey("fixed[15]", fixed), true},
		{"Error: stale metadata", func(m *storage.IndexManifestRecord, _ map[string][]byte) { m.Metadata.Sha256 = strings.Repeat("0", 64) }, true},
		{"Error: empty marker on populated snapshot", func(m *storage.IndexManifestRecord, _ map[string][]byte) {
			m.DataSnapshot = &storage.IndexManifestRecord_Empty{Empty: &storage.EmptyDataSnapshot{}}
		}, true},
		{"Error: stale current snapshot", func(m *storage.IndexManifestRecord, _ map[string][]byte) {
			m.DataSnapshot = &storage.IndexManifestRecord_SnapshotId{SnapshotId: 8}
		}, true},
		{"Error: stale definition", func(m *storage.IndexManifestRecord, _ map[string][]byte) {
			m.DefinitionSha256 = strings.Repeat("0", 64)
		}, true},
		{"Error: matching metadata digest but stale key width", func(m *storage.IndexManifestRecord, f map[string][]byte) {
			loc := m.Metadata.Location
			f[loc] = bytes.Replace(f[loc], []byte(`"type":"long"`), []byte(`"type":"int"`), 1)
			m.Metadata.Sha256 = fmt.Sprintf("%x", sha256.Sum256(f[loc]))
		}, true},
		{"Error: forged key schema hash", func(m *storage.IndexManifestRecord, _ map[string][]byte) { m.KeySchemaSha256 = strings.Repeat("0", 64) }, true},
		{"Error: unknown codec", func(m *storage.IndexManifestRecord, _ map[string][]byte) { m.CodecVersion++ }, true},
		{"Error: duplicate run", func(m *storage.IndexManifestRecord, _ map[string][]byte) { m.Runs = append(m.Runs, m.Runs[0]) }, true},
		{"Error: a singleton cannot omit both key bounds", func(m *storage.IndexManifestRecord, _ map[string][]byte) {
			m.Runs[1].MinimumKey, m.Runs[1].MaximumKey = nil, nil
		}, true},
		{"Error: a multi-key run cannot omit its lower bound", func(m *storage.IndexManifestRecord, _ map[string][]byte) {
			m.Runs[1].Entries, m.Runs[1].MinimumKey = 2, nil
		}, true},
		{"Error: one entry cannot have distinct minimum and maximum keys", func(m *storage.IndexManifestRecord, _ map[string][]byte) {
			m.Runs[1].MaximumKey = []byte("later")
		}, true},
		{"Error: several distinct entries cannot share one endpoint", func(m *storage.IndexManifestRecord, _ map[string][]byte) {
			m.Runs[1].Entries = 2
		}, true},
		{"Error: valid second run under another constraint", func(m *storage.IndexManifestRecord, f map[string][]byte) {
			m.Runs[1].Location = dir + "indexes/another/last.sst"
			f[m.Runs[1].Location] = f[last]
		}, true},
		{"Error: valid second run under a noncanonical attempt", func(m *storage.IndexManifestRecord, f map[string][]byte) {
			m.Runs[1].Location = strings.Replace(last, "/1/indexes/", "/01/indexes/", 1)
			f[m.Runs[1].Location] = f[last]
		}, true},
		{"Error: escape alias for the second run", func(m *storage.IndexManifestRecord, f map[string][]byte) {
			m.Runs[1].Location = indexDir + "%6Cast.sst"
			f[m.Runs[1].Location] = f[last]
		}, true},
		{"Error: missing second run", func(_ *storage.IndexManifestRecord, f map[string][]byte) { delete(f, last) }, true},
		{"Error: length differs from manifest", func(m *storage.IndexManifestRecord, _ map[string][]byte) { m.Runs[1].ByteLength++ }, true},
		{"Error: same-length replacement with valid Blob digest", func(_ *storage.IndexManifestRecord, f map[string][]byte) {
			f[last] = bytes.Clone(f[last])
			f[last][0] ^= 1
		}, true},
	}
	for _, test := range tests {
		m, f := proto.CloneOf(base), maps.Clone(files)
		if test.change != nil {
			test.change(m, f)
		}
		f[index], err = proto.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		tbl := model.Table{Name: model.NewTableName("sales", "example"), ID: id, Metadata: metaRef, Constraints: []model.Constraint{constraint}, Indexes: []model.IndexRef{
			{ConstraintID: base.ConstraintId, Manifest: model.ObjectRef{Location: index, Digest: sha256.Sum256(f[index])}},
		}}
		tbl.Metadata.Digest = sha256.Sum256(f[metaRef.Location])
		scope := catalog.Scope{Account: "fixture", Container: "warehouse", Prefix: "iceflow"}
		if test.change == nil {
			checkIndexRootBudget(t, scope, tbl, f)
			bytesThroughRuns := int64(len(f[metaRef.Location]) + len(f[index]) + len(f[old]) + len(f[last]))
			for _, shortage := range []struct {
				name    string
				left    *closureOptions
				objects int
			}{
				{"Error: one byte short across runs", &closureOptions{reads: 4, bytes: bytesThroughRuns - 1}, 5},
				{"Error: one GET short across runs", &closureOptions{reads: 3, bytes: bytesThroughRuns}, 5},
				{"Error: one distinct object short across runs", nil, 3},
			} {
				var visits []string
				reader := closureReader{get: indexStore{files: f, reads: &visits}.Get, left: shortage.left}
				got, err := tableObjects(t.Context(), &reader, scope, tbl.Immutable(), shortage.objects)
				if got != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INDEX_UNAVAILABLE ||
					!slices.Equal(visits, []string{metaRef.Location, index}) {
					t.Fatalf("%s: opened %v, got %v, err %v", shortage.name, visits, got, err)
				}
			}
			// Only the list and manifest could fit after the index; its declared live file cannot.
			var bounded bytes.Buffer
			manifest := iceberg.NewManifestBuilder(2, dir+"metadata/part.avro", 100, 0, 7).
				SequenceNumber(seq, seq).AddedFiles(1).AddedRows(1).Build()
			if err := iceberg.WriteManifestList(2, &bounded, 7, nil, &seq, 0, []iceberg.ManifestFile{manifest}); err != nil {
				t.Fatal(err)
			}
			crowded := maps.Clone(f)
			crowded[list] = bounded.Bytes()
			var visits []string
			reader := closureReader{get: indexStore{files: crowded, reads: &visits}.Get}
			closure, boundErr := tableObjects(t.Context(), &reader, scope, tbl.Immutable(), 6)
			if closure != nil || errors.Details(boundErr).GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED ||
				!slices.Equal(visits, []string{metaRef.Location, index, old, last, list}) {
				t.Fatalf("indexed closure budget: got %d objects after opening %v: %v", len(closure), visits, boundErr)
			}
			// An otherwise valid index must not be consulted to compensate for a corrupt table schema.
			bad := maps.Clone(f)
			loc := metaRef.Location
			bad[loc] = bytes.Replace(meta, []byte(`"id":1,`), fmt.Appendf(nil, `"id":%d,`, iceberg.MaxStructFieldID+1), 1)
			bad[loc] = bytes.Replace(bad[loc], []byte(`"last-column-id":1`), fmt.Appendf(nil, `"last-column-id":%d`, iceberg.MaxStructFieldID+1), 1)
			badTable := tbl
			badTable.Metadata.Digest = sha256.Sum256(bad[loc])
			var opened []string
			reader = closureReader{get: indexStore{files: bad, reads: &opened}.Get}
			part, cause := tableObjects(t.Context(), &reader, scope, badTable.Immutable(), maxClosureObjects)
			if part != nil || errors.Details(cause).GetKind() != pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA || !slices.Equal(opened, []string{loc}) {
				t.Fatalf("reserved user field: returned %d objects after opening %v: %v", len(part), opened, cause)
			}
		}
		var reads []string
		reader := closureReader{get: indexStore{files: f, reads: &reads}.Get}
		got, err := tableObjects(t.Context(), &reader, scope, tbl.Immutable(), maxClosureObjects)
		if test.wantErr {
			if err == nil || got != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INDEX_UNAVAILABLE {
				t.Fatalf("%s: got %v, %v", test.name, got, err)
			}
			if loc := m.Runs[1].Location; loc != last && !slices.Equal(reads, []string{metaRef.Location, index}) {
				t.Fatalf("%s: read %v; expected a malformed run location to prevent all run GETs", test.name, reads)
			}
			continue
		}
		roles := map[string]catalog.ObjectRole{metaRef.Location: catalog.RoleIcebergMetadata, list: catalog.RoleIcebergManifestList,
			index: catalog.RoleIndexManifest, old: catalog.RoleIndexRun, last: catalog.RoleIndexRun}
		if err != nil || len(got) != len(roles) {
			t.Fatalf("%s: got %v, %v", test.name, got, err)
		}
		for i, path := range slices.Sorted(maps.Keys(roles)) {
			want := model.ObjectRef{Location: path, Digest: sha256.Sum256(f[path]), Size: int64(len(f[path]))}
			if got[i].Ref != want || got[i].Role != roles[path] {
				t.Errorf("%s: got %+v for %s", test.name, got[i], path)
			}
		}
	}
}
