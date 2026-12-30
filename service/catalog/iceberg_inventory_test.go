package catalog

import (
	"bytes"
	"crypto/sha256"
	"strings"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/proto"
)

// TestIcebergInventory checks exact wire limits, strict ordering and the control record's independent name limit.
func TestIcebergInventory(t *testing.T) {
	t.Parallel()
	s := Scope{Account: "fixture", Container: "warehouse", Prefix: "area one"}
	tx := strings.Repeat("a", 64)
	key := model.NewAttemptKey(model.TransactionID(tx), 255)
	a, err := s.IcebergAttempt(t.Context(), key)
	if err != nil {
		t.Fatal(err)
	}
	dir := "az://warehouse/area%20one/tables/ns/t/attempts/" + tx + "/255/data/"
	o := ClosureObject{Role: RoleData, Ref: model.ObjectRef{Location: dir + "a.parquet", Size: 128}}
	rec := &storage.InventoryRecord{FormatVersion: 1, TransactionId: tx, AttemptId: 255}
	header := proto.Size(rec)
	rec.Objects = []*storage.Object{{Location: o.Ref.Location, Sha256: strings.Repeat("0", 64), ByteLength: 128, Role: storage.ObjectRole_OBJECT_ROLE_DATA}}
	want, err := proto.Marshal(rec)
	if err != nil {
		t.Fatal(err)
	}
	invalid, bound := pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED
	other := o
	other.Ref.Location = dir + "b.parquet"
	unknown := o
	unknown.Ref.Size = 0
	foreign := o
	foreign.Ref.Location = strings.Replace(dir+"a.parquet", "/255/", "/256/", 1)
	for _, test := range []struct {
		name  string
		files []ClosureObject
		limit int
		kind  pb.ErrorKind
	}{
		{"Success: header only at exact limit", nil, header, 0},
		{"Success: nonempty inventory at exact native wire limit", []ClosureObject{o}, len(want), 0},
		{"Error: header alone is one byte too large", nil, header - 1, bound},
		{"Error: last object is one byte too large", []ClosureObject{o}, len(want) - 1, bound},
		{"Error: reversed locations", []ClosureObject{other, o}, 4096, invalid},
		{"Error: duplicate descriptor", []ClosureObject{o, o}, 4096, invalid},
		{"Error: unknown size in a supposed native graph", []ClosureObject{unknown}, 4096, invalid},
		{"Error: index role outside native graph profile", []ClosureObject{{Ref: o.Ref, Role: RoleIndexRun}}, 4096, invalid},
		{"Error: native data of another attempt", []ClosureObject{foreign}, 4096, invalid},
		{"Error: header and object messages exceed codec ceiling", make([]ClosureObject, maxMessages), maxRecordBytes, bound},
		{"Error: invalid encoded byte limit", nil, maxRecordBytes + 1, invalid},
		{"Error: no encoded byte budget", nil, 0, invalid},
	} {
		ref, data, err := a.Inventory(t.Context(), test.files, test.limit)
		if test.kind != 0 {
			if data != nil || ref != (model.ObjectRef{}) || errors.Details(err).GetKind() != test.kind {
				t.Fatalf("%s: wrong error or partial output: %v", test.name, err)
			}
		} else if err != nil || ref.Location != "az://warehouse/area%20one/transactions/"+tx+"/attempts/255/objects.pb" ||
			len(data) != test.limit || ref.Size != int64(test.limit) || ref.Digest != sha256.Sum256(data) ||
			len(test.files) != 0 && !bytes.Equal(data, want) {
			t.Fatalf("%s: wrong inventory: %v, %v", test.name, ref, err)
		}
	}
	s.Prefix = strings.Repeat("x", 1000)
	long, err := s.IcebergAttempt(t.Context(), key)
	if err != nil {
		t.Fatal(err)
	}
	if ref, data, err := long.Inventory(t.Context(), nil, 4096); data != nil || ref != (model.ObjectRef{}) || errors.Details(err).GetKind() != invalid {
		t.Fatalf("oversized control location for empty record was not refused: %v", err)
	}
}
