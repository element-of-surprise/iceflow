package tableio

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"math"
	"testing"

	ice "github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// TestAddMetadataAllocation checks the independent schema and user-field ceilings when a restore selected schema zero
// but left a higher schema in the registry. Neither a retired schema nor a column allocator gap is reusable.
func TestAddMetadataAllocation(t *testing.T) {
	t.Parallel()
	files := map[string][]byte{}
	tb, _ := closureTable(t, files, "allocation", model.TableID{1})
	field := &pb.Field{Id: ice.MaxStructFieldID, Name: "last", Type: &pb.DataType{
		Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_STRING}}}
	for _, test := range []struct {
		name           string
		schema, column int
		wantKind       pb.ErrorKind
	}{
		{"Success: last schema and last user field", math.MaxInt32 - 1, ice.MaxStructFieldID - 1, 0},
		{"Error: exhausted schema registry with one column ID free", math.MaxInt32, ice.MaxStructFieldID - 1, pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{"Error: consumed column ID with one schema ID free", math.MaxInt32 - 1, ice.MaxStructFieldID, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
	} {
		registry := fmt.Sprintf(`"schemas":[{"type":"struct","schema-id":%d,"fields":[{"id":1,"name":"formerly","required":true,"type":"long"}]},`, test.schema)
		raw := bytes.Replace(files[tb.Metadata.Location], []byte(`"schemas":[`), []byte(registry), 1)
		raw = bytes.Replace(raw, []byte(`"last-column-id":1`), fmt.Appendf(nil, `"last-column-id":%d`, test.column), 1)
		tb.Metadata.Size, tb.Metadata.Digest = int64(len(raw)), sha256.Sum256(raw)
		out, err := (schemaEdit{20, AddColumnArgs{Field: field, TimestampMS: 20}}).child(t.Context(), RestoreVersion{Table: tb.Immutable(), Metadata: raw})
		// A stale caller-supplied field ID can be corrected; changing it cannot repair an exhausted schema registry.
		if (err != nil) != (test.wantKind != 0) || (out == nil) != (err != nil) || err != nil && errors.Details(err).GetKind() != test.wantKind {
			t.Fatalf("%s: metadata present %t, error %v", test.name, out != nil, err)
		}
		if err != nil {
			continue
		}
		m, err := table.ParseMetadataBytes(out)
		if err != nil {
			t.Fatal(test.name, err)
		}
		s := m.CurrentSchema()
		if len(m.Schemas()) != 3 || s.ID != math.MaxInt32 || m.LastColumnID() != ice.MaxStructFieldID || s.NumFields() != 2 ||
			s.Field(0).Name != "id" || s.Field(1).ID != ice.MaxStructFieldID || s.Field(1).Name != "last" {
			t.Fatal(test.name, "child did not extend the selected schema at both ceilings")
		}
	}
}

// TestAddMetadataTime checks the future parent's inclusive time floor and lossless retention of a log extension.
func TestAddMetadataTime(t *testing.T) {
	t.Parallel()
	files := map[string][]byte{}
	tb, _ := closureTable(t, files, "evolving", model.TableID{1})
	const future = 4102444800000
	raw := bytes.Replace(files[tb.Metadata.Location], []byte(`"last-updated-ms":10`), []byte(`"last-updated-ms":4102444800000,
		"properties":{"write.metadata.previous-versions-max":"2"},"metadata-log":[
		{"timestamp-ms":1,"metadata-file":"first"},{"timestamp-ms":2,"metadata-file":"second","extra":9007199254740993}]`), 1)
	tb.Metadata.Size, tb.Metadata.Digest = int64(len(raw)), sha256.Sum256(raw)
	base := RestoreVersion{Table: tb.Immutable(), Metadata: raw}
	field := &pb.Field{Id: 5, Name: "extra", Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_STRING}}}
	for _, test := range []struct {
		name    string
		at      int64
		wantErr bool
	}{
		{"Success: proposed time follows the future parent", future + 5, false},
		{"Success: child shares its parent's millisecond", future, false},
		{"Error: proposed time precedes the future parent", future - 1, true},
	} {
		out, err := (schemaEdit{test.at, AddColumnArgs{Field: field, TimestampMS: test.at}}).child(t.Context(), base)
		if (err != nil) != test.wantErr || test.wantErr && out != nil {
			t.Fatalf("%s: %v", test.name, err)
		}
		if test.wantErr {
			continue
		}
		var metadata struct {
			Time int64 `json:"last-updated-ms"`
			Log  []struct {
				Time  int64  `json:"timestamp-ms"`
				File  string `json:"metadata-file"`
				Extra int64  `json:"extra"`
			} `json:"metadata-log"`
		}
		if err := json.Unmarshal(out, &metadata); err != nil || metadata.Time != test.at || len(metadata.Log) != 2 ||
			metadata.Log[0].File != "second" || metadata.Log[0].Extra != 1<<53+1 || metadata.Log[1].Time != future ||
			metadata.Log[1].File != tb.Metadata.Location {
			t.Fatalf("%s: incorrect retained history or timestamp: %+v, %v", test.name, metadata, err)
		}
	}
}
