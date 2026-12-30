package catalog_test

import (
	"crypto/sha256"
	"encoding/hex"
	"testing"
	"uuid"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/disk"
	"github.com/element-of-surprise/iceflow/service/internal/staging"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/tableio"
	"github.com/gostdlib/base/values/sizes"
	"google.golang.org/protobuf/proto"
)

// TestStagedDataIntent records a sealed Parquet file's digest and size, not its bytes, under a real Store registration
// over fake providers. The admitted fixture plan writes sales.orders; these synthetic rows are not DML results.
func TestStagedDataIntent(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	x := ruWriter(t)
	const ceiling = 32 * sizes.KiB
	l, err := disk.New(ctx, disk.Args{QuotaBytes: ceiling + 1, HeadroomBytes: 1})
	if err != nil {
		t.Fatal(err)
	}
	scope, err := staging.NewScope(ctx, staging.ScopeArgs{Parent: t.TempDir(), Ledger: l, MaxFiles: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := scope.Close(ctx); err != nil {
			t.Error(err)
		}
	}()
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	schema, err := model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{{Id: 7, Name: "id", Type: typ}}})
	if err != nil {
		t.Fatal(err)
	}
	batch, err := model.FreezeBatch(ctx, &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "id", Type: typ}}},
		Rows: []*pb.Row{{Values: []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Integer{Integer: 2}}}}}})
	if err != nil {
		t.Fatal(err)
	}
	file, seal, err := tableio.StageFlatParquet(ctx, tableio.FlatTable{Schema: schema, Batch: batch}, scope, ceiling)
	if err != nil {
		t.Fatal(err)
	}
	body := make([]byte, seal.Size)
	if n, err := file.ReadAt(ctx, body, 0); err != nil || n != len(body) || sha256.Sum256(body) != seal.SHA256 {
		t.Fatalf("incorrect seal: %d bytes: %v", n, err)
	}
	id := uuid.New()
	reg := x.pinned.Registration
	for _, test := range []struct {
		name, table string
		attempt     model.AttemptID
		wantErr     bool
	}{
		{"Error: unadmitted target", "items", reg.Attempt, true},
		{"Error: next attempt's destination", "orders", reg.Attempt + 1, true},
		{"Success: admitted table and attempt", "orders", reg.Attempt, false},
	} {
		key := model.NewAttemptKey(reg.Transaction, test.attempt)
		loc, err := x.e.scope.DataOutput(ctx, model.NewTableName("sales", test.table), key, id)
		if err != nil {
			t.Fatal(err)
		}
		ref := model.ObjectRef{Location: loc, Digest: seal.SHA256, Size: seal.Size}
		args := catalog.UploadArgs{Registration: reg, Object: catalog.ClosureObject{Role: catalog.RoleData, Ref: ref}}
		mark := len(x.e.fb.events())
		err = x.p.s.RecordUpload(ctx, args)
		sent := ocSince(x.e, mark)
		o, recorded := x.e.fb.object(ruIntent(x, loc))
		if test.wantErr {
			if recorded || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT ||
				sent.count(fakePut, nil) != 0 || sent.count(fakeDelete, nil) != 0 {
				t.Fatalf("%s: wrong refusal or write: %v", test.name, err)
			}
			continue
		}
		if err != nil || !recorded || sent.count(fakePut, nil) != 1 || sent.count(fakeDelete, nil) != 0 {
			t.Fatalf("%s: expected exactly the intent write: %v", test.name, err)
		}
		want := &storage.UploadIntentRecord{FormatVersion: 1, TransactionId: string(reg.Transaction), AttemptId: uint64(reg.Attempt),
			Object: &storage.Object{Location: loc, Role: storage.ObjectRole_OBJECT_ROLE_DATA, Sha256: hex.EncodeToString(seal.SHA256[:]), ByteLength: uint64(len(body))}}
		got := &storage.UploadIntentRecord{}
		if err := proto.Unmarshal(o.Data, got); err != nil || !proto.Equal(want, got) {
			t.Fatalf("%s: incorrect intent: %v %v", test.name, got, err)
		}
	}
}
