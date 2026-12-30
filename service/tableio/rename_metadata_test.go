package tableio

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"strings"
	"testing"

	"github.com/apache/iceberg-go/table"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/sizes"
)

// TestNativeFieldID checks that schema edits bind only an unambiguous top-level Iceberg ID, after JSON unescaping.
func TestNativeFieldID(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, raw string
		wantErr   bool
	}{
		{"Success: ignore differently cased extension", `{"id":7,"ID":3}`, false},
		{"Success: escaped field name with unrelated nested ID", `{"extension":{"id":3},"\u0069d":7}`, false},
		{"Error: escaped duplicate names disagree", `{"id":7,"i\u0064":3}`, true},
		{"Error: nested ID without a top-level ID", `{"extension":{"id":7}}`, true},
		{"Error: extension without required ID", `{"ID":7}`, true},
	}
	for _, test := range tests {
		id, err := nativeFieldID(t.Context(), json.RawMessage(test.raw))
		if (err != nil) != test.wantErr || test.wantErr && id != 0 || !test.wantErr && id != 7 {
			t.Errorf("%s: id %d, err %v", test.name, id, err)
		}
	}
}

// TestRenameOverlayUnset checks that incomplete caller-owned change lists fail before protected reads.
func TestRenameOverlayUnset(t *testing.T) {
	t.Parallel()
	first := &pb.SchemaChange{Change: &pb.SchemaChange_Rename{Rename: &pb.RenameColumn{FieldId: 1, Name: "next"}}}
	r := MetadataRead{Record: model.NewObjectKey("record", model.Digest{})}
	tests := []struct {
		name   string
		change *pb.SchemaChange
	}{
		{"Error: missing second change", nil},
		{"Error: absent rename wrapper", &pb.SchemaChange{Change: (*pb.SchemaChange_Rename)(nil)}},
		{"Error: absent reorder wrapper", &pb.SchemaChange{Change: (*pb.SchemaChange_Reorder)(nil)}},
	}
	for _, test := range tests {
		a := RenameOverlayArgs{TimestampMS: 20, Changes: []*pb.SchemaChange{first, test.change}}
		got, err := (*Manager)(nil).PreviewRenameOverlay(t.Context(), nil, r, a)
		if got != nil || err == nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
			t.Errorf("%s: returned metadata or wrong caller error: %v", test.name, err)
		}
	}
}

// TestRenameMetadata checks the allocator gap, native extensions, exact write override migration, and historical schema refusal.
func TestRenameMetadata(t *testing.T) {
	t.Parallel()
	files := map[string][]byte{}
	tb, _ := closureTable(t, files, "renamed", model.TableID{1})
	raw := bytes.Replace(files[tb.Metadata.Location], []byte(`"last-column-id":1`), []byte(`"last-column-id":12`), 1)
	const fieldNote = `"fixture-field":[9007199254740993,{"label":"x,y"}]`
	const historyNote = `"fixture-schema":9007199254740995`
	raw = bytes.Replace(raw, []byte(`"name":"id"`), []byte(`"name":"id",`+fieldNote), 1)
	raw = bytes.Replace(raw, []byte(`"last-updated-ms":10`), []byte(`"last-updated-ms":10,"properties":{
		"write.metadata.metrics.column.id":"none","write.metadata.metrics.column.blocked":"full","user.id":"unrelated",
		"write.parquet.bloom-filter-ndv.column.id":"+4294967295","write.parquet.bloom-filter-fpp.column.id":"1e-3"}`), 1)
	raw = bytes.Replace(raw, []byte(`],"current-schema-id":0`), []byte(`,{"type":"struct","schema-id":7,`+historyNote+`,
		"fields":[{"id":1,"name":"prior","required":true,"type":"long"}]}],"current-schema-id":0`), 1)
	tb.Metadata.Size, tb.Metadata.Digest = int64(len(raw)), sha256.Sum256(raw)
	base := RestoreVersion{Table: tb.Immutable(), Metadata: raw}
	edit := RenameColumnArgs{FieldID: 1, Name: "next", TimestampMS: 20}
	for _, override := range []string{
		`"write.metadata.metrics.column.id":"truncate(0)"`,
		`"write.parquet.bloom-filter-enabled.column.id":"on"`,
		`"write.parquet.dict-encoding-enabled.column.next":"false"`,
	} {
		invalid := bytes.Replace(raw, []byte(`"write.metadata.metrics.column.id":"none"`), []byte(override), 1)
		bad := base
		ref := tb.Metadata
		ref.Size, ref.Digest = int64(len(invalid)), sha256.Sum256(invalid)
		bad.Table, bad.Metadata = base.Table.SetMetadata(ref), invalid
		if out, err := (schemaEdit{edit.TimestampMS, edit}).child(t.Context(), bad); err == nil || out != nil {
			t.Fatalf("rename accepted unsupported override %s: %v", override, err)
		}
	}
	for _, test := range []struct {
		name    string
		id      int32
		label   string
		wantErr bool
	}{
		{"Success: change a field name without shrinking allocator", 1, "next", false},
		{"Error: retain current name", 1, "id", true},
		{"Error: missing stable field", 2, "next", true},
		{"Error: preexisting override at destination", 1, "blocked", true},
		{"Error: rename back to historical schema", 1, "prior", true},
	} {
		a := RenameColumnArgs{FieldID: test.id, Name: test.label, TimestampMS: 20}
		out, err := (schemaEdit{a.TimestampMS, a}).child(t.Context(), base)
		if (err != nil) != test.wantErr || test.wantErr && out != nil {
			t.Fatalf("%s: %v", test.name, err)
		}
		if test.wantErr {
			continue
		}
		var metadata struct {
			Last       int               `json:"last-column-id"`
			Selected   int               `json:"current-schema-id"`
			Properties map[string]string `json:"properties"`
		}
		if err := json.Unmarshal(out, &metadata); err != nil || metadata.Last != 12 || metadata.Selected != 8 {
			t.Fatalf("%s: %v, %v", test.name, metadata, err)
		}
		if bytes.Count(out, []byte(historyNote)) != 1 || bytes.Count(out, []byte(fieldNote)) != 2 {
			t.Fatalf("%s: lost or duplicated native schema extensions", test.name)
		}
		// A later field reusing the old name must not inherit the original field's write policy.
		newBase := base
		ref := tb.Metadata
		ref.Location += ".renamed"
		ref.Size, ref.Digest = int64(len(out)), sha256.Sum256(out)
		newBase.Table, newBase.Metadata = base.Table.SetMetadata(ref), out
		add := AddColumnArgs{Field: &pb.Field{Id: 13, Name: "id", Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}}, TimestampMS: 30}
		appended, err := (schemaEdit{add.TimestampMS, add}).child(t.Context(), newBase)
		if err != nil {
			t.Fatalf("new field with old name: %v", err)
		}
		metadata.Properties = nil
		if err := json.Unmarshal(appended, &metadata); err != nil || len(metadata.Properties) != 5 ||
			metadata.Properties["write.metadata.metrics.column.next"] != "none" || metadata.Properties["write.metadata.metrics.column.blocked"] != "full" ||
			metadata.Properties["write.parquet.bloom-filter-ndv.column.next"] != "+4294967295" ||
			metadata.Properties["write.parquet.bloom-filter-fpp.column.next"] != "1e-3" ||
			metadata.Properties["user.id"] != "unrelated" {
			t.Fatalf("column write override no longer follows its field: %+v, %v", metadata.Properties, err)
		}
		add.Field.Name = "blocked"
		if got, err := (schemaEdit{add.TimestampMS, add}).child(t.Context(), newBase); err == nil || got != nil {
			t.Fatalf("new field adopted a dangling column override: %v", err)
		}
	}
}

// BenchmarkSchemaPropertyLookup measures checking a new column against overrides with a large unrelated property.
func BenchmarkSchemaPropertyLookup(b *testing.B) {
	files := map[string][]byte{}
	tb, _ := closureTable(b, files, "property_lookup", model.TableID{1})
	value := strings.Repeat("x", 256*sizes.KiB)
	raw := bytes.Replace(files[tb.Metadata.Location], []byte(`"last-updated-ms":10`),
		[]byte(`"last-updated-ms":10,"properties":{"unrelated":"`+value+`"}`), 1)
	meta, err := table.ParseMetadataBytes(raw)
	if err != nil {
		b.Fatal(err)
	}
	if len(meta.Properties()["unrelated"]) != len(value) {
		b.Fatal("fixture is missing its unrelated property")
	}
	ctx := b.Context()
	root, err := metadataFields(ctx, raw)
	if err != nil {
		b.Fatal(err)
	}
	next := &pb.Schema{Fields: []*pb.Field{{Id: 1, Name: "id"}, {Id: 2, Name: "added"}}}
	b.ReportAllocs()
	for b.Loop() {
		if err := editColumnProperties(ctx, root, meta, next); err != nil {
			b.Fatal(err)
		}
	}
}
