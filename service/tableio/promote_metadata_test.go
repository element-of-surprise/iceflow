package tableio

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// TestPromoteMetadata rejects incompatible types and retained layouts using the edited field, even when inactive.
// A partition or sort key on a different stable ID survives the edit unchanged. For the same retained bucket spec,
// changing only its source from the sibling to the promoted field must produce a permanent unsupported-operation refusal.
func TestPromoteMetadata(t *testing.T) {
	t.Parallel()
	files := map[string][]byte{}
	tb, _ := closureTable(t, files, "widened", model.TableID{1})
	raw := bytes.Replace(files[tb.Metadata.Location], []byte(`"type":"long"`), []byte(`"type":"int"`), 1)
	raw = bytes.Replace(raw, []byte(`"last-column-id":1`), []byte(`"last-column-id":7`), 1)
	raw = bytes.Replace(raw, []byte(`"type":"int"}]`), []byte(`"type":"int"},{"id":7,"name":"other","type":"long","required":false}]`), 1)
	raw = bytes.Replace(raw, []byte(`"last-partition-id":999`), []byte(`"last-partition-id":1000`), 1)
	const spec = `"partition-specs":[{"spec-id":0,"fields":[]}`
	const order = `"sort-orders":[{"order-id":0,"fields":[]}`
	const siblingBucket = spec + `,{"spec-id":1,"fields":[{"source-id":7,"field-id":1000,"name":"part","transform":"bucket[8]"}]}`
	const targetBucket = spec + `,{"spec-id":1,"fields":[{"source-id":1,"field-id":1000,"name":"part","transform":"bucket[8]"}]}`
	i32 := PromoteColumnArgs{Type: pb.PrimitiveType_PRIMITIVE_TYPE_INT32}
	i64 := PromoteColumnArgs{Type: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}
	f64 := PromoteColumnArgs{Type: pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64}
	decimal := func(p, s uint32) PromoteColumnArgs {
		return PromoteColumnArgs{Decimal: &pb.DecimalType{Precision: p, Scale: s}}
	}
	const oldDecimal = `"type":"decimal(9, 4)"`
	for _, test := range []struct {
		name     string
		id       int32
		target   PromoteColumnArgs
		old, new string
		wantErr  bool
	}{
		{"Success: flat signed int to long", 1, i64, "", "", false},
		{"Success: flat float to double", 1, f64, `"type":"int"`, `"type":"float"`, false},
		{"Success: wider decimal at the same scale", 1, decimal(38, 4), `"type":"int"`, oldDecimal, false},
		{"Error: identical decimal", 1, decimal(9, 4), `"type":"int"`, oldDecimal, true},
		{"Error: narrower decimal", 1, decimal(8, 4), `"type":"int"`, oldDecimal, true},
		{"Error: decimal scale changed", 1, decimal(38, 5), `"type":"int"`, oldDecimal, true},
		{"Error: int cannot become decimal", 1, decimal(38, 4), "", "", true},
		{"Error: two destination types", 1, PromoteColumnArgs{Type: i64.Type, Decimal: decimal(38, 4).Decimal}, "", "", true},
		{"Error: int cannot become double", 1, f64, "", "", true},
		{"Error: float cannot become long", 1, i64, `"type":"int"`, `"type":"float"`, true},
		{"Error: source already long", 1, i64, `"type":"int"`, `"type":"long"`, true},
		{"Error: destination is not long", 1, i32, "", "", true},
		{"Error: absent stable ID", 2, i64, "", "", true},
		{"Success: current identity partition on sibling", 1, i64, spec, `"partition-specs":[{"spec-id":0,"fields":[{"source-id":7,"field-id":1000,"name":"part","transform":"identity"}]}`, false},
		{"Success: retained descending sort on sibling", 1, i64, order, order + `,{"order-id":1,"fields":[{"source-id":7,"transform":"identity","direction":"desc","null-order":"nulls-last"}]}`, false},
		{"Error: nondefault identity partition history", 1, i64, spec, spec + `,{"spec-id":1,"fields":[{"source-id":1,"field-id":1000,"name":"part","transform":"identity"}]}`, true},
		{"Success: nondefault bucket history uses sibling", 1, i64, spec, siblingBucket, false},
		{"Error: nondefault bucket history uses promoted field", 1, i64, spec, targetBucket, true},
		{"Error: nondefault sort history", 1, i64, order, order + `,{"order-id":1,"fields":[{"source-id":1,"transform":"identity","direction":"asc","null-order":"nulls-first"}]}`, true},
	} {
		data := raw
		if test.old != "" {
			data = bytes.Replace(raw, []byte(test.old), []byte(test.new), 1)
			if bytes.Equal(data, raw) {
				t.Fatal("fixture replacement missed", test.name)
			}
		}
		tb.Metadata.Size, tb.Metadata.Digest = int64(len(data)), sha256.Sum256(data)
		a := test.target
		a.FieldID, a.TimestampMS = test.id, 20
		err := a.validate(t.Context(), MetadataRead{Record: model.NewObjectKey(tb.Metadata.Location, tb.Metadata.Digest)})
		var out []byte
		if err == nil {
			out, err = (schemaEdit{a.TimestampMS, a}).child(t.Context(), RestoreVersion{Table: tb.Immutable(), Metadata: data})
		}
		if (err != nil) != test.wantErr || (out == nil) != test.wantErr {
			t.Fatalf("%s: %v", test.name, err)
		}
		if test.wantErr && (test.old == spec || test.old == order) {
			d := errors.Details(err)
			if d.GetKind() != pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION || !d.GetPermanent() {
				t.Fatalf("%s: valid but dependent layout must not be retried as a transient failure: %v", test.name, d)
			}
		}
		if !test.wantErr {
			var before, after map[string]json.RawMessage
			if err := json.Unmarshal(data, &before); err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal(out, &after); err != nil {
				t.Fatal(err)
			}
			for _, key := range []string{"partition-specs", "default-spec-id", "last-partition-id", "sort-orders", "default-sort-order-id"} {
				if !bytes.Equal(before[key], after[key]) {
					t.Fatal(test.name, "promotion changed", key)
				}
			}
		}
	}
}
