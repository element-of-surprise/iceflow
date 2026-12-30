package tableio

import (
	"bytes"
	"crypto/sha256"
	"maps"
	"testing"

	"github.com/apache/iceberg-go/table"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// TestDropMetadata requires a fresh schema without lowering the allocator or changing the snapshot's original
// schema. Inactive layouts still count as dependencies on the dropped stable ID. A removed column's overrides cannot
// affect a future column with the same name and type; the sibling's override stays unchanged. Neither the retired
// ID nor an unused ID below the retained watermark may identify that replacement. A subsequent reorder must use
// the replacement's ID even though the original snapshot still binds the same name and type to the retired ID.
func TestDropMetadata(t *testing.T) {
	t.Parallel()
	files := map[string][]byte{}
	tb, _ := closureTable(t, files, "dropped", model.TableID{1})
	raw := bytes.Replace(files[tb.Metadata.Location], []byte(`"last-column-id":1`), []byte(`"last-column-id":9`), 1)
	const second = `,{"id":7,"name":"old","type":"long","required":false}`
	raw = bytes.Replace(raw, []byte(`"type":"long"}]`), []byte(`"type":"long"}`+second+`]`), 1)
	raw = bytes.Replace(raw, []byte(`"timestamp-ms":10`), []byte(`"schema-id":0,"timestamp-ms":10`), 1)
	const spec = `"partition-specs":[{"spec-id":0,"fields":[]}`
	const order = `"sort-orders":[{"order-id":0,"fields":[]}`
	tests := []struct {
		name     string
		id       int32
		old, new string
		wantErr  bool
	}{
		{"Success: drop by ID retains allocator gap", 7, "", "", false},
		{"Error: missing stable field", 2, "", "", true},
		{"Error: last field", 1, second, "", true},
		{"Success: retain the default and remove only the dropped column's overrides", 7, `"last-column-id":9`, `"last-column-id":9,"properties":{"write.metadata.metrics.default":" Truncate(12) ","write.metadata.metrics.column.old":"full","write.metadata.metrics.column.id":"counts"}`, false},
		{"Error: malformed default even with a valid override", 7, `"last-column-id":9`, `"last-column-id":9,"properties":{"write.metadata.metrics.default":"truncate(0)","write.metadata.metrics.column.id":"full"}`, true},
		{"Error: retained field has an invalid metrics override", 7, `"last-column-id":9`, `"last-column-id":9,"properties":{"write.metadata.metrics.column.id":"truncate(0)"}`, true},
		{"Error: dropping the field cannot hide an invalid metrics override", 7, `"last-column-id":9`, `"last-column-id":9,"properties":{"write.metadata.metrics.column.old":"unknown"}`, true},
		{"Error: dropping the field cannot hide a misspelled bloom switch", 7, `"last-column-id":9`, `"last-column-id":9,"properties":{"write.parquet.bloom-filter-enabled.column.old":"treu"}`, true},
		{"Error: retained field has a numeric statistics switch", 7, `"last-column-id":9`, `"last-column-id":9,"properties":{"write.parquet.stats-enabled.column.id":"1"}`, true},
		{"Error: dropped field has a NaN bloom probability", 7, `"last-column-id":9`, `"last-column-id":9,"properties":{"write.parquet.bloom-filter-fpp.column.old":"NaN"}`, true},
		{"Error: retained field has an overflowing distinct count", 7, `"last-column-id":9`, `"last-column-id":9,"properties":{"write.parquet.bloom-filter-ndv.column.id":"4294967296"}`, true},
		{"Error: unknown property on dropped field", 7, `"last-column-id":9`, `"last-column-id":9,"properties":{"custom.old":"full"}`, true},
		{"Error: invalid data file target", 7, `"last-column-id":9`, `"last-column-id":9,"properties":{"write.target-file-size-bytes":"0"}`, true},
		{"Error: delete file target outside signed range", 7, `"last-column-id":9`, `"last-column-id":9,"properties":{"write.delete.target-file-size-bytes":"9223372036854775808"}`, true},
		{"Error: invalid table retention floor", 7, `"last-column-id":9`, `"last-column-id":9,"properties":{"history.expire.min-snapshots-to-keep":"0"}`, true},
		{"Error: no current column with exact override name", 7, `"last-column-id":9`, `"last-column-id":9,"properties":{"write.metadata.metrics.column.OLD":"full"}`, true},
		{"Error: snapshot with implicit schema", 7, `"schema-id":0,"timestamp-ms":10`, `"timestamp-ms":10`, true},
		{"Error: inactive partition source", 7, spec, spec + `,{"spec-id":1,"fields":[{"source-id":7,"field-id":999,"name":"p","transform":"identity"}]}`, true},
		{"Error: inactive sort source", 7, order, order + `,{"order-id":1,"fields":[{"source-id":7,"transform":"identity","direction":"asc","null-order":"nulls-first"}]}`, true},
	}
	for _, test := range tests {
		data := raw
		if test.old != "" {
			data = bytes.Replace(raw, []byte(test.old), []byte(test.new), 1)
			if bytes.Equal(data, raw) {
				t.Fatal(test.name, "fixture replacement missed")
			}
		}
		tb.Metadata.Size, tb.Metadata.Digest = int64(len(data)), sha256.Sum256(data)
		a := DropColumnArgs{FieldID: test.id, TimestampMS: 20}
		out, err := (schemaEdit{a.TimestampMS, a}).child(t.Context(), RestoreVersion{Table: tb.Immutable(), Metadata: data})
		if (err != nil) != test.wantErr || (out == nil) != test.wantErr {
			t.Fatalf("%s: %v", test.name, err)
		}
		if test.wantErr {
			continue
		}
		m, err := table.ParseMetadataBytes(out)
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(data, []byte(`"properties"`)) && (len(m.Properties()) != 2 || m.Properties()["write.metadata.metrics.column.id"] != "counts" ||
			m.Properties()[table.DefaultWriteMetricsModeKey] != " Truncate(12) ") {
			t.Fatal("DROP removed a sibling override or left a stale override:", m.Properties())
		}
		if m.CurrentSchema().ID != 1 || m.CurrentSchema().NumFields() != 1 || m.CurrentSchema().Field(0).ID != 1 ||
			m.LastColumnID() != 9 || len(m.Schemas()) != 2 || m.Schemas()[0].Field(1).ID != 7 ||
			m.CurrentSnapshot().SchemaID == nil || *m.CurrentSnapshot().SchemaID != 0 {
			t.Fatal("DROP changed a surviving identity, its allocation watermark or snapshot history")
		}
		if len(m.Properties()) == 0 {
			continue
		}
		ref := tb.Metadata
		ref.Location += ".dropped"
		ref.Size, ref.Digest = int64(len(out)), sha256.Sum256(out)
		base := RestoreVersion{Table: tb.Immutable(), Metadata: out}
		base.Table = base.Table.SetMetadata(ref)
		for _, add := range []struct {
			name    string
			id      int32
			wantErr bool
		}{
			{"Error: retired ID", 7, true},
			{"Error: unused ID below the watermark", 8, true},
			{"Success: same name and type above the watermark", 10, false},
		} {
			field := &pb.Field{Id: add.id, Name: "old", Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}}
			child, err := (schemaEdit{30, AddColumnArgs{Field: field, TimestampMS: 30}}).child(t.Context(), base)
			if (err != nil) != add.wantErr || (child == nil) != add.wantErr {
				t.Fatalf("%s: child present %t: %v", add.name, child != nil, err)
			}
			if add.wantErr {
				if errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
					t.Fatalf("%s: stale allocation should be a caller error: %v", add.name, err)
				}
				continue
			}
			next, err := table.ParseMetadataBytes(child)
			if err != nil {
				t.Fatal(add.name, err)
			}
			if next.LastColumnID() != 10 || next.CurrentSchema().ID != 2 || next.CurrentSchema().NumFields() != 2 ||
				next.CurrentSchema().Field(1).ID != 10 || next.CurrentSchema().Field(1).Name != "old" ||
				!maps.Equal(next.Properties(), m.Properties()) || len(next.Schemas()) != 3 ||
				!next.Schemas()[0].Equals(m.Schemas()[0]) || !next.Schemas()[1].Equals(m.CurrentSchema()) ||
				next.CurrentSnapshot().SchemaID == nil || *next.CurrentSnapshot().SchemaID != 0 {
				t.Fatal(add.name, "replacement changed schema history, allocation or column policies")
			}
			replaced := base
			ref.Location += ".replaced"
			ref.Size, ref.Digest = int64(len(child)), sha256.Sum256(child)
			replaced.Table, replaced.Metadata = base.Table.SetMetadata(ref), child
			checkReplacementOrder(t, replaced, next)
		}
	}
}

// checkReplacementOrder compares a permutation using the retired ID with one using the current replacement's ID.
func checkReplacementOrder(t *testing.T, replaced RestoreVersion, next table.Metadata) {
	t.Helper()
	for _, order := range []struct {
		name    string
		first   int32
		wantErr bool
	}{
		{"Error: reorder names the historical field instead of its replacement", 7, true},
		{"Success: reorder moves the replacement field by its current ID", 10, false},
	} {
		args := ReorderColumnArgs{FieldIDs: []int32{order.first, 1}, TimestampMS: 40}
		raw, err := (schemaEdit{40, args}).child(t.Context(), replaced)
		if (err != nil) != order.wantErr || (raw == nil) != order.wantErr {
			t.Fatalf("%s: metadata present %t: %v", order.name, raw != nil, err)
		}
		if order.wantErr {
			if errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
				t.Fatal(order.name, "expected a caller error for the obsolete field ID:", err)
			}
			continue
		}
		reordered, err := table.ParseMetadataBytes(raw)
		if err != nil {
			t.Fatal(order.name, err)
		}
		if reordered.LastColumnID() != 10 || reordered.CurrentSchema().ID != 3 || reordered.CurrentSchema().NumFields() != 2 ||
			reordered.CurrentSchema().Field(0).ID != 10 || reordered.CurrentSchema().Field(1).ID != 1 ||
			len(reordered.Schemas()) != 4 || reordered.CurrentSnapshot().SchemaID == nil || *reordered.CurrentSnapshot().SchemaID != 0 {
			t.Fatal(order.name, "unexpected field order, allocation watermark or snapshot binding")
		}
		for i, historical := range next.Schemas() {
			if !reordered.Schemas()[i].Equals(historical) {
				t.Fatal(order.name, "changed historical schema", historical.ID)
			}
		}
	}
}
