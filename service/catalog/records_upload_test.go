package catalog

import (
	"strings"
	"testing"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"google.golang.org/protobuf/proto"
)

// TestRecordUploadRecords checks the upload-intent and inventory record rules: each round-trips when valid, and
// encodeRecord and decodeRecord both reject each malformed variant.
func TestRecordUploadRecords(t *testing.T) {
	t.Parallel()

	tx := strings.Repeat("a", 64)
	object := func(name string, role storage.ObjectRole) *storage.Object {
		return &storage.Object{Location: "az://warehouse/iceflow/" + name, Sha256: strings.Repeat("b", 64), ByteLength: 7, Role: role}
	}
	intent := func(change func(*storage.UploadIntentRecord)) proto.Message {
		r := &storage.UploadIntentRecord{
			FormatVersion: 1, TransactionId: tx, AttemptId: 1, Object: object("d.parquet", storage.ObjectRole_OBJECT_ROLE_DATA),
		}
		if change != nil {
			change(r)
		}
		return r
	}
	inventory := func(objects ...*storage.Object) proto.Message {
		return &storage.InventoryRecord{FormatVersion: 1, TransactionId: tx, AttemptId: 1, Objects: objects}
	}
	data := object("a.parquet", storage.ObjectRole_OBJECT_ROLE_DATA)
	manifest := object("b.avro", storage.ObjectRole_OBJECT_ROLE_ICEBERG_MANIFEST)

	tests := []struct {
		name    string
		msg     proto.Message
		wantErr bool
	}{
		{name: "Success: upload intent", msg: intent(nil)},
		{name: "Success: inventory", msg: inventory(data, manifest)},
		{name: "Success: empty inventory", msg: inventory()},
		{name: "Error: upload intent without an object", msg: intent(func(r *storage.UploadIntentRecord) { r.Object = nil }), wantErr: true},
		{name: "Error: upload intent of attempt zero", msg: intent(func(r *storage.UploadIntentRecord) { r.AttemptId = 0 }), wantErr: true},
		{name: "Error: upload intent of a non-hex transaction", msg: intent(func(r *storage.UploadIntentRecord) { r.TransactionId = "tx" }), wantErr: true},
		{name: "Error: upload intent of another version", msg: intent(func(r *storage.UploadIntentRecord) { r.FormatVersion = 2 }), wantErr: true},
		{
			name: "Error: upload intent object without a role", wantErr: true,
			msg: intent(func(r *storage.UploadIntentRecord) { r.Object.Role = storage.ObjectRole_OBJECT_ROLE_UNSPECIFIED }),
		},
		{
			name: "Error: upload intent object with a non-canonical location", wantErr: true,
			msg: intent(func(r *storage.UploadIntentRecord) { r.Object.Location = "https://warehouse/d.parquet" }),
		},
		{name: "Error: inventory out of location order", msg: inventory(manifest, data), wantErr: true},
		{name: "Error: inventory with a repeated location", msg: inventory(data, data), wantErr: true},
		{name: "Error: inventory lists a result", msg: inventory(object("r.pb", storage.ObjectRole_OBJECT_ROLE_RESULT)), wantErr: true},
		{
			name: "Error: inventory lists a catalog snapshot", wantErr: true,
			msg: inventory(object("s.pb", storage.ObjectRole_OBJECT_ROLE_CATALOG_SNAPSHOT)),
		},
		{
			name: "Error: inventory of attempt zero", wantErr: true,
			msg: &storage.InventoryRecord{FormatVersion: 1, TransactionId: tx, Objects: []*storage.Object{data}},
		},
	}

	for _, test := range tests {
		encoded, err := encodeRecord(t.Context(), test.msg)
		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestRecordUploadRecords(%s): encodeRecord got err == nil, want err != nil", test.name)
		case err != nil && !test.wantErr:
			t.Errorf("TestRecordUploadRecords(%s): encodeRecord got err == %s, want err == nil", test.name, err)
		}

		raw, err := proto.Marshal(test.msg)
		if err != nil {
			t.Fatalf("TestRecordUploadRecords(%s): proto.Marshal: %s", test.name, err)
		}
		got := test.msg.ProtoReflect().New().Interface()
		err = decodeRecord(t.Context(), raw, got)
		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestRecordUploadRecords(%s): decodeRecord got err == nil, want err != nil", test.name)
		case err != nil && !test.wantErr:
			t.Errorf("TestRecordUploadRecords(%s): decodeRecord got err == %s, want err == nil", test.name, err)
		case err == nil && !proto.Equal(got, test.msg):
			t.Errorf("TestRecordUploadRecords(%s): decodeRecord got %v, want %v", test.name, got, test.msg)
		}
		if !test.wantErr && string(encoded) != string(raw) {
			t.Errorf("TestRecordUploadRecords(%s): encodeRecord's bytes differ from the record's own encoding", test.name)
		}
	}
}
