package tableio

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"

	ice "github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// BenchmarkRestoreDefinitions measures comparison with gaps in the historical IDs, in forward and reverse order.
// It excludes metadata parsing, layout binding and storage I/O.
func BenchmarkRestoreDefinitions(b *testing.B) {
	current := make([]*ice.Schema, 1024)
	var historical []*ice.Schema
	for i := range current {
		current[i] = ice.NewSchema(i)
		if i%2 == 0 {
			historical = append(historical, ice.NewSchema(i))
		}
	}
	for _, order := range []string{"ordered", "reversed"} {
		if order == "reversed" {
			slices.Reverse(historical)
		}
		b.Run(order, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if err := retainsDefinitions(b.Context(), current, historical, func(s *ice.Schema) int { return s.ID }); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// TestRestoreDefinitionOrder permits independent storage order and distinguishes duplicate IDs from missing imports.
func TestRestoreDefinitionOrder(t *testing.T) {
	t.Parallel()
	schemas := func(ids []int) []*ice.Schema {
		result := make([]*ice.Schema, len(ids))
		for i, id := range ids {
			result[i] = ice.NewSchema(id)
		}
		return result
	}
	for _, test := range []struct {
		name                string
		current, historical []int
		wantErr             pb.ErrorKind
	}{
		{"Success: registry order differs across files", []int{1, 2, 3}, []int{3, 1}, 0},
		{"Error: duplicate after last historical match", []int{1, 2, 2}, []int{1}, pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA},
		{"Error: historical ID reused after an ordered match", []int{1, 2, 3}, []int{1, 2, 1}, pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA},
		{"Error: historical ID absent from current", []int{1, 2}, []int{3, 1}, pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{"Error: missing historical ID repeated", []int{1, 2}, []int{3, 1, 3}, pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA},
	} {
		err := retainsDefinitions(t.Context(), schemas(test.current), schemas(test.historical), func(s *ice.Schema) int { return s.ID })
		if (err != nil) != (test.wantErr != 0) || err != nil && errors.Details(err).GetKind() != test.wantErr {
			t.Errorf("%s: %v", test.name, err)
		}
	}
}

// BenchmarkRestoreSnapshotOverlap compares individually validated inventories whose common snapshots keep
// their order across expiration or are stored in reverse order. It excludes parsing, byte verification and catalog reads.
func BenchmarkRestoreSnapshotOverlap(b *testing.B) {
	head := make([]table.Snapshot, 1024)
	var retained []table.Snapshot
	for i := range head {
		id := int64(i + 1)
		head[i] = table.Snapshot{SnapshotID: id, SequenceNumber: id, ManifestList: "snap.avro", TimestampMs: id}
		if i > 0 {
			head[i].ParentSnapshotID = new(id - 1)
		}
		if i%2 == 1 {
			retained = append(retained, head[i])
		}
	}
	for _, order := range []string{"ordered", "reversed"} {
		if order == "reversed" {
			slices.Reverse(retained)
		}
		b.Run(order, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if err := checkRestoreSnapshots(b.Context(), retained, head); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkRestoreLayout measures an empty layout and a single sort key at the end of two wide validated schemas.
// Parsing, byte confirmation, registry equality and the rest of restore planning are outside the timed loop.
func BenchmarkRestoreLayout(b *testing.B) {
	files := map[string][]byte{}
	tb, _ := closureTable(b, files, "layout", model.TableID{1})
	var fields strings.Builder
	const width = 1024
	for i := 1; i <= width; i++ {
		if i != 1 {
			fields.WriteByte(',')
		}
		fmt.Fprintf(&fields, `{"id":%d,"name":"col%d","required":false,"type":"long"}`, i, i)
	}
	var root map[string]json.RawMessage
	if err := json.Unmarshal(files[tb.Metadata.Location], &root); err != nil {
		b.Fatal(err)
	}
	root["last-column-id"] = json.RawMessage(fmt.Sprint(width))
	root["schemas"] = json.RawMessage(`[{"type":"struct","schema-id":0,"fields":[` + fields.String() + `]}]`)
	raw, err := json.Marshal(root)
	if err != nil {
		b.Fatal(err)
	}
	meta, err := expirationParent(b.Context(), raw, tb.ID, model.MaxExpirationSnapshots)
	if err != nil || meta.CurrentSchema().NumFields() != width {
		b.Fatal("invalid wide-schema fixture", err)
	}
	b.Run("empty", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if err := restoreLayout(b.Context(), meta, meta); err != nil {
				b.Fatal(err)
			}
		}
	})
	root["sort-orders"] = json.RawMessage(fmt.Sprintf(`[{"order-id":1,"fields":[{"source-id":%d,"transform":"identity","direction":"asc","null-order":"nulls-first"}]}]`, width))
	root["default-sort-order-id"] = json.RawMessage("1")
	raw, err = json.Marshal(root)
	if err != nil {
		b.Fatal(err)
	}
	active, err := expirationParent(b.Context(), raw, tb.ID, model.MaxExpirationSnapshots)
	if err != nil {
		b.Fatal(err)
	}
	b.Run("one-sort-key", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if err := restoreLayout(b.Context(), active, meta); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// BenchmarkRestoreSameMetadata compares two selections carrying the same native bytes in independent buffers.
// It includes reference checks, native parsing and registry comparison, but no catalog or Blob calls.
func BenchmarkRestoreSameMetadata(b *testing.B) {
	files := map[string][]byte{}
	tb, _ := closureTable(b, files, "restore", model.TableID{1})
	head := RestoreVersion{Table: tb.Immutable(), Metadata: files[tb.Metadata.Location]}
	source := RestoreVersion{Table: tb.Immutable(), Metadata: slices.Clone(head.Metadata)}
	b.ReportAllocs()
	for b.Loop() {
		if err := CheckRestoreRegistries(b.Context(), head, source); err != nil {
			b.Fatal(err)
		}
	}
}

// TestRestoreRegistries distinguishes an unsupported missing definition from a conflicting definition at the
// same historical ID. The combined retained ancestry must have consistent sequence order and no cycles,
// even when each selection alone ends at an absent parent. Predecessor files cannot form a cycle across selections.
func TestRestoreRegistries(t *testing.T) {
	t.Parallel()
	files := map[string][]byte{}
	tb, _ := closureTable(t, files, "registry", model.TableID{1})
	base := string(files[tb.Metadata.Location])
	version := func(name, raw string) RestoreVersion {
		ref := tb.Metadata
		ref.Location = strings.TrimSuffix(ref.Location, "table.metadata.json") + name + ".metadata.json"
		ref.Size, ref.Digest = int64(len(raw)), sha256.Sum256([]byte(raw))
		binding := tb
		binding.Metadata = ref
		return RestoreVersion{Table: binding.Immutable(), Metadata: []byte(raw)}
	}
	extra := strings.Replace(base, `"schemas":[`, `"schemas":[{"type":"struct","schema-id":1,"fields":[{"id":2,"name":"extra","required":false,"type":"long"}]},`, 1)
	extra = strings.Replace(extra, `"last-column-id":1`, `"last-column-id":2`, 1)
	extra = strings.Replace(extra, `"current-schema-id":0`, `"current-schema-id":1`, 1)
	corrupt := pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA
	const order = `{"order-id":1,"fields":[{"source-id":1,"transform":"identity","direction":"asc","null-order":"nulls-first"}]}`
	sorted := strings.Replace(base, `"sort-orders":[`, `"sort-orders":[`+order+`,`, 1)
	activeOrder := func(raw string, id string) string {
		return strings.NewReplacer(`"sort-orders":[`, `"sort-orders":[`+strings.Replace(order, `"source-id":1`, `"source-id":`+id, 1)+`,`,
			`"default-sort-order-id":0`, `"default-sort-order-id":1`).Replace(raw)
	}
	const spec = `{"spec-id":1,"fields":[{"source-id":2,"field-id":1000,"name":"by_extra","transform":"identity"}]}`
	partitioned := strings.NewReplacer(`"partition-specs":[`, `"partition-specs":[`+spec+`,`, `"default-spec-id":0`, `"default-spec-id":1`,
		`"last-partition-id":999`, `"last-partition-id":1000`).Replace(extra)
	renamed := strings.Replace(extra, `"id":2,"name":"extra"`, `"id":1,"name":"renamed"`, 1)
	unsupported := pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION
	oneSnapshot := func(id, seq, parent string) string {
		return strings.NewReplacer(`"current-snapshot-id":7`, `"current-snapshot-id":`+id, `"snapshot-id":7`, `"snapshot-id":`+id+
			`,"parent-snapshot-id":`+parent, `"sequence-number":1`, `"sequence-number":`+seq, "snap-7.avro", "snap-"+id+".avro").Replace(base)
	}
	previous := func(file string, ms int) string {
		entry := fmt.Sprintf(`"metadata-log":[{"metadata-file":%q,"timestamp-ms":%d}],`, file, ms)
		return strings.Replace(base, `"snapshots":[`, entry+`"snapshots":[`, 1)
	}
	source := version("source", base)
	sourceFile := source.Table.GetMetadata().Location
	head := version("current", base)
	headFile := head.Table.GetMetadata().Location
	twoSnapshots := strings.Replace(base, `"snapshots":[`, `"snapshots":[{"snapshot-id":6,"timestamp-ms":9,"sequence-number":0,"manifest-list":"snap-6.avro"},`, 1)
	var inventory struct {
		Snapshots []json.RawMessage `json:"snapshots"`
	}
	if err := json.Unmarshal([]byte(twoSnapshots), &inventory); err != nil || len(inventory.Snapshots) != 2 {
		t.Fatal("invalid two-snapshot restore fixture", err)
	}
	first, last := string(inventory.Snapshots[0]), string(inventory.Snapshots[1])
	reversed := strings.NewReplacer(first, last, last, first).Replace(twoSnapshots)
	withLog := func(last int) string {
		entry := fmt.Sprintf(`"snapshot-log":[{"snapshot-id":%d,"timestamp-ms":10}],`, last)
		return strings.Replace(twoSnapshots, `"snapshots":[`, entry+`"snapshots":[`, 1)
	}
	tests := []struct {
		name, current, historical string
		wantErr                   pb.ErrorKind
	}{
		{"Success: current selects a newer schema and keeps original", extra, base, 0},
		{"Success: retained history is a subsequence of current", twoSnapshots, base, 0},
		{"Success: current inventory omits an expired source snapshot", base, twoSnapshots, 0},
		{"Success: same snapshots in reverse storage order", reversed, twoSnapshots, 0},
		{"Error: reordered shared snapshot has a different manifest", reversed,
			strings.Replace(twoSnapshots, "snap-6.avro", "other.avro", 1), corrupt},
		{"Error: shared snapshot after an expired entry changed its timestamp", base,
			strings.Replace(twoSnapshots, `"timestamp-ms":10`, `"timestamp-ms":11`, 1), corrupt},
		{"Success: both snapshot logs end at their selected heads", withLog(7), withLog(7), 0},
		{"Error: current log ends at another retained snapshot", withLog(6), withLog(7), corrupt},
		{"Error: source log ends at another retained snapshot", withLog(7), withLog(6), corrupt},
		{"Success: two logs agree on one previous metadata file", previous("older", 3), previous("older", 3), 0},
		{"Success: logged predecessor agrees with the selected source", previous(sourceFile, 10), base, 0},
		{"Error: two logs disagree on one previous metadata file", previous("older", 3), previous("older", 4), corrupt},
		{"Error: predecessor timestamp conflicts with selected source", previous(sourceFile, 9), base, corrupt},
		{"Error: predecessor timestamp conflicts with selected current metadata", base, previous(headFile, 9), corrupt},
		{"Error: each selected file records the other as a predecessor", previous(sourceFile, 10), previous(headFile, 10), corrupt},
		{"Error: importing a missing historical schema is unsupported", strings.NewReplacer(`"schema-id":0`, `"schema-id":1`, `"current-schema-id":0`, `"current-schema-id":1`).Replace(base), base, pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{"Error: changed field definition under original schema ID", strings.Replace(extra, `"name":"id"`, `"name":"different"`, 1), base, corrupt},
		{"Success: current may retain an additional positive sort order", sorted, base, 0},
		{"Success: current default still binds by ID after rename", activeOrder(renamed, "1"), base, 0},
		{"Success: inactive spec may refer to a field absent in historical schema", strings.Replace(partitioned, `"default-spec-id":1`, `"default-spec-id":0`, 1), base, 0},
		{"Error: active sort depends on a field added later", activeOrder(extra, "2"), base, unsupported},
		{"Error: active partition depends on a field added later", partitioned, base, unsupported},
		{"Error: shadowed partition source array", strings.Replace(partitioned, `"source-id":2`, `"source-ids":[999],"source-ids":[1]`, 1), base, corrupt},
		{"Error: case-aliased partition source array", strings.Replace(partitioned, `"source-id":2`, `"SOURCE-IDS":[999],"source-ids":[1]`, 1), base, corrupt},
		{"Error: stable sort ID but different input type", activeOrder(strings.Replace(renamed, `"type":"long"`, `"type":"int"`, 1), "1"), base, unsupported},
		{"Error: missing default sort selector is not implied unsorted", strings.Replace(base, `,"default-sort-order-id":0`, "", 1), base, corrupt},
		{"Error: changed direction under same positive order ID", strings.Replace(sorted, `"asc"`, `"desc"`, 1), sorted, corrupt},
		{"Error: changed null placement under same positive order ID", strings.Replace(sorted, `"nulls-first"`, `"nulls-last"`, 1), sorted, corrupt},
		{"Error: changed transform under same positive order ID", strings.Replace(sorted, `"identity"`, `"bucket[2]"`, 1), sorted, corrupt},
		{"Error: historical descending direction shadowed by ascending", sorted, strings.Replace(sorted, `"direction":"asc"`, `"direction":"desc","direction":"asc"`, 1), corrupt},
		{"Error: current sort alias shadows its identity", strings.Replace(sorted, `"order-id":1`, `"ORDER-ID":2,"order-id":1`, 1), sorted, corrupt},
		{"Error: historical schema has no explicit ID", base, strings.Replace(base, `"schema-id":0,`, "", 1), corrupt},
		{"Error: current retained snapshot names missing schema", strings.Replace(extra, `"snapshot-id":7`, `"snapshot-id":7,"schema-id":77`, 1), base, corrupt},
		{"Error: source references schema found only in current registry", extra, strings.Replace(base, `"snapshot-id":7`, `"snapshot-id":7,"schema-id":1`, 1), corrupt},
		{"Error: current-only inactive sort ID exceeds signed integer", strings.Replace(sorted, `"order-id":1`, `"order-id":2147483648`, 1), base, corrupt},
		{"Error: current schema ID cannot be null", strings.Replace(base, `"schema-id":0`, `"schema-id":null`, 1), base, corrupt},
		{"Error: historical column allocation would be reused", base, strings.Replace(base, `"last-column-id":1`, `"last-column-id":9`, 1), corrupt},
		{"Error: historical partition allocation would be reused", base, strings.Replace(base, `"last-partition-id":999`, `"last-partition-id":1001`, 1), corrupt},
		{"Error: historical sequence ceiling exceeds current even after old snapshots expire", base, strings.Replace(base, `"last-sequence-number":1`, `"last-sequence-number":4`, 1), corrupt},
		{"Error: different snapshots claim the same historical positive sequence", strings.NewReplacer(`"current-snapshot-id":7`, `"current-snapshot-id":8`, `"snapshot-id":7`, `"snapshot-id":8`).Replace(base), base, corrupt},
		{"Error: same snapshot acquires a different sequence", strings.NewReplacer(`"last-sequence-number":1`, `"last-sequence-number":2`, `"sequence-number":1`, `"sequence-number":2`).Replace(base), base, corrupt},
		{"Error: retained snapshot redirects to another manifest list", strings.Replace(base, "snap-7.avro", "other.avro", 1), base, corrupt},
		{"Error: retained snapshot changes creation time", strings.Replace(base, `"timestamp-ms":10`, `"timestamp-ms":9`, 1), base, corrupt},
		{"Success: combined v1 ancestry ends at a still missing parent", oneSnapshot("8", "0", "7"), oneSnapshot("7", "0", "6"), 0},
		{"Error: v1 ancestry cycles only across the two selections", oneSnapshot("8", "0", "7"), oneSnapshot("7", "0", "8"), corrupt},
		{"Error: historical parent has a greater sequence than the current child", oneSnapshot("8", "0", "7"), oneSnapshot("7", "1", "6"), corrupt},
		{"Error: current parent has a greater sequence than the historical child", oneSnapshot("8", "1", "6"), oneSnapshot("7", "0", "8"), corrupt},
		{"Error: changed partition definition under original spec ID", strings.NewReplacer(`"spec-id":0,"fields":[]`, `"spec-id":0,"fields":[{"source-id":1,"field-id":1000,"name":"by_id","transform":"identity"}]`, `"last-partition-id":999`, `"last-partition-id":1000`).Replace(base), base, corrupt},
	}
	for _, test := range tests {
		err := CheckRestoreRegistries(t.Context(), version("current", test.current), version("source", test.historical))
		if (err != nil) != (test.wantErr != 0) || err != nil && errors.Details(err).GetKind() != test.wantErr {
			t.Fatalf("%s: %v", test.name, err)
		}
	}
	for _, test := range []struct {
		name, current string
		wantErr       bool
	}{
		{"Success: inactive sort order does not require sorted output", sorted, false},
		{"Error: flat writer cannot change the active schema", extra, true},
		{"Error: compatible current sort order still requires actual sorted output", activeOrder(base, "1"), true},
	} {
		_, err := checkRestoreRegistries(t.Context(), version("current", test.current), version("source", base), true)
		if (err != nil) != test.wantErr || err != nil && errors.Details(err).GetKind() != unsupported {
			t.Fatalf("%s: %v", test.name, err)
		}
	}
	if err := CheckRestoreRegistries(t.Context(), version("same", extra), version("same", base)); errors.Details(err).GetKind() != corrupt {
		t.Fatalf("one immutable location accepted two versions: %v", err)
	}
	same := version("source", base)
	if err := CheckRestoreRegistries(t.Context(), source, same); err != nil {
		t.Fatal("equal selections from independently supplied bytes", err)
	}
	same.Metadata[0] = '!'
	if err := CheckRestoreRegistries(t.Context(), source, same); errors.Details(err).GetKind() != corrupt {
		t.Fatal("matching reference hid a changed source byte", err)
	}
	wrong := version("source", base)
	wrong.Metadata = append(wrong.Metadata, ' ')
	if err := CheckRestoreRegistries(t.Context(), version("current", extra), wrong); errors.Details(err).GetKind() != corrupt {
		t.Fatalf("unconfirmed source bytes accepted: %v", err)
	}
}
