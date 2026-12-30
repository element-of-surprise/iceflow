package tableio

import (
	"crypto/sha256"
	"maps"
	"strings"
	"testing"

	"github.com/apache/iceberg-go/table"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/model"
)

// TestBuildRestoreMetadata requires a forward snapshot of the current parent that selects exactly the
// retained historical schema, preserving both allocator gaps and intervening schema definitions. The last signed
// sequence may be allocated exactly once; an exhausted current watermark cannot be rewound to the historical one.
func TestBuildRestoreMetadata(t *testing.T) {
	t.Parallel()
	files := map[string][]byte{}
	tb, _ := closureTable(t, files, "items", model.TableID{1})
	old := string(files[tb.Metadata.Location])
	const registry = `{"type":"struct","schema-id":3,"fields":[{"id":1,"name":"renamed","required":true,"type":"long"},` +
		`{"id":5,"name":"marker","required":false,"type":"int"}]}`
	now := strings.NewReplacer(`"schemas":[`, `"schemas":[`+registry+`,`, `"current-schema-id":0`, `"current-schema-id":3`,
		`"last-column-id":1`, `"last-column-id":9`, `"last-partition-id":999`, `"last-partition-id":1002`,
		`"current-snapshot-id":7`, `"current-snapshot-id":8`, `"snapshot-id":7`, `"snapshot-id":8`,
		`"last-sequence-number":1`, `"last-sequence-number":4`, `"sequence-number":1`, `"sequence-number":4`, `snap-7.avro`, `snap-8.avro`).Replace(old)
	loc := strings.TrimSuffix(tb.Metadata.Location, "table.metadata.json")
	unchanged := strings.Replace(now, `"name":"renamed"`, `"name":"id"`, 1)
	override := func(raw, mode string) string {
		return strings.Replace(raw, `"schemas":`, `"properties":{"write.metadata.metrics.column.id":"`+mode+`"},"schemas":`, 1)
	}
	bind := func(name, data string) model.ImTable {
		tab := tb
		tab.Metadata = model.ObjectRef{Location: loc + name, Digest: sha256.Sum256([]byte(data)), Size: int64(len(data))}
		return tab.Immutable()
	}
	for _, test := range []struct {
		name, parent, historical, sourceName string
		snapshot                             int64
		wantErr                              bool
	}{
		{"Success: forward overwrite selects original schema without rewinding allocators", now, old, "old.metadata.json", 11, false},
		{"Success: historical schema at the last available sequence", strings.Replace(now, `"last-sequence-number":4`,
			`"last-sequence-number":9223372036854775806`, 1), old, "old.metadata.json", 11, false},
		{"Error: exhausted current sequence despite a lower historical watermark", strings.Replace(now, `"last-sequence-number":4`,
			`"last-sequence-number":9223372036854775807`, 1), old, "old.metadata.json", 11, true},
		{"Success: restore keeps current default metrics rather than the historical policy",
			strings.Replace(now, `"schemas":`, `"properties":{"write.metadata.metrics.default":" COUNTS "},"schemas":`, 1),
			strings.Replace(old, `"schemas":`, `"properties":{"write.metadata.metrics.default":"none"},"schemas":`, 1), "old.metadata.json", 11, false},
		{"Error: malformed historical default metrics", now, strings.Replace(old, `"schemas":`, `"properties":{"write.metadata.metrics.default":"unknown"},"schemas":`, 1), "old.metadata.json", 11, true},
		{"Success: current override still selects the same historic stable field", override(unchanged, "counts"), override(old, "full"), "old.metadata.json", 11, false},
		{"Error: exact field name now belongs to a different stable ID", override(strings.Replace(now, `"name":"marker"`, `"name":"id"`, 1), "counts"), old, "old.metadata.json", 11, true},
		{"Error: old override name no longer present in current schema", now, override(old, "counts"), "old.metadata.json", 11, true},
		{"Error: invalid current override even though the field survives", override(unchanged, "truncate(0)"), old, "old.metadata.json", 11, true},
		{"Error: proposed ID reused only in source", now, old, "old.metadata.json", 7, true},
		{"Error: expired ID still named by historical snapshot", now, strings.Replace(old, `"snapshots":[{`, `"snapshots":[{"parent-snapshot-id":11,`, 1), "old.metadata.json", 11, true},
		{"Error: next sequence already allocated by the restore source", now, strings.Replace(old, `"last-sequence-number":1`, `"last-sequence-number":5`, 1), "old.metadata.json", 11, true},
		{"Error: name-based property may bind another historical column", strings.Replace(now, `"schemas":`, `"properties":{"write.metadata.metrics.column.marker":"none"},"schemas":`, 1), old, "old.metadata.json", 11, true},
		{"Error: zero historical snapshot count", now, strings.Replace(old, `"schemas":`, `"properties":{"history.expire.min-snapshots-to-keep":"0"},"schemas":`, 1), "old.metadata.json", 11, true},
		{"Error: invalid current snapshot age", strings.Replace(now, `"schemas":`, `"properties":{"history.expire.max-snapshot-age-ms":"-1"},"schemas":`, 1), old, "old.metadata.json", 11, true},
		{"Error: ambiguous historical GC setting", now, strings.Replace(old, `"schemas":`, `"properties":{"gc.enabled":"False"},"schemas":`, 1), "old.metadata.json", 11, true},
		{"Error: zero current metadata-log limit", strings.Replace(now, `"schemas":`, `"properties":{"write.metadata.previous-versions-max":"0"},"schemas":`, 1), old, "old.metadata.json", 11, true},
		{"Error: historical automatic metadata deletion", now, strings.Replace(old, `"schemas":`, `"properties":{"write.metadata.delete-after-commit.enabled":"true"},"schemas":`, 1), "old.metadata.json", 11, true},
		{"Error: invalid source from the current immutable name", now, old, "current.metadata.json", 11, true},
		{"Error: absent default cannot be inferred as zero", strings.Replace(now, `,"default-sort-order-id":0`, "", 1), old, "old.metadata.json", 11, true},
	} {
		parent := bind("current.metadata.json", test.parent)
		a := OverwriteMetadataArgs{Scope: catalog.Scope{Account: "fixture", Container: "warehouse"}, Table: parent,
			Parent: []byte(test.parent), ManifestList: loc + "snap-next.avro", SnapshotID: test.snapshot, TimestampMS: 22}
		src := RestoreVersion{Table: bind(test.sourceName, test.historical), Metadata: []byte(test.historical)}
		raw, err := BuildRestoreMetadata(t.Context(), a, src)
		if (err != nil) != test.wantErr || (raw == nil) != test.wantErr {
			t.Fatalf("%s: %v", test.name, err)
		}
		if test.wantErr {
			continue
		}
		m, err := table.ParseMetadataBytes(raw)
		if err != nil {
			t.Fatal(err)
		}
		s := m.CurrentSnapshot()
		base, err := table.ParseMetadataBytes(a.Parent)
		if err != nil || !maps.Equal(m.Properties(), base.Properties()) {
			t.Fatal("restored metadata did not preserve current properties", err)
		}
		if s == nil || s.SnapshotID != 11 || s.ParentSnapshotID == nil || *s.ParentSnapshotID != 8 ||
			s.SequenceNumber != base.LastSequenceNumber()+1 || m.LastSequenceNumber() != s.SequenceNumber ||
			s.ManifestList != a.ManifestList || s.SchemaID == nil || *s.SchemaID != 0 || m.CurrentSchema().ID != 0 ||
			m.LastColumnID() != 9 || *m.LastPartitionSpecID() != 1002 || len(m.Schemas()) != 2 || m.SnapshotByID(8) == nil ||
			m.CurrentSchema().Fields()[0].Name != "id" {
			t.Fatal("restored metadata rewound history, changed the selected schema or reused an allocation")
		}
	}
}
