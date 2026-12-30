package duckdb_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"maps"
	"slices"
	"strings"
	"testing"
	"uuid"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/integrity"
	"github.com/element-of-surprise/iceflow/service/model"
)

// checkCascadeInventory binds all new files of the native two-table fixture to one attempt. A metadata relocation
// alone leaves an independently valid graph, so its refusal cannot be explained by row or native-format checks.
func checkCascadeInventory(t *testing.T, p *integrity.DeletePreview, a integrity.DeleteOutputArgs, id model.TableID) {
	t.Helper()
	ctx := t.Context()
	want := map[string]catalog.ClosureObject{}
	files := map[string][]byte{}
	s, k, pairs := a.Scope, a.Attempt, a.Pairs
	for _, pair := range pairs {
		for _, file := range pair.Child.Objects {
			o := file.Object
			if o.Ref.Digest != sha256.Sum256(file.Bytes) || o.Ref.Size != int64(len(file.Bytes)) {
				t.Fatal("fixture descriptor differs from actual bytes")
			}
			want[o.Ref.Location] = o
			files[o.Ref.Location] = bytes.Clone(file.Bytes)
			a.Bytes += int64(len(file.Bytes))
			a.Objects++
		}
	}
	out, err := p.ReplacementOutputs(ctx, a)
	if err != nil || len(out) != a.Objects || len(out) != len(want) {
		t.Fatalf("wrong complete inventory: %d objects, %v", len(out), err)
	}
	for i, o := range out {
		if o != want[o.Ref.Location] || i != 0 && out[i-1].Ref.Location >= o.Ref.Location {
			t.Fatalf("wrong inventory descriptor or order at %d: %v", i, o)
		}
	}
	attempt, err := s.IcebergAttempt(ctx, k)
	if err != nil {
		t.Fatal(err)
	}
	ref, raw, err := attempt.Inventory(ctx, out, 32*1024)
	record := &storage.InventoryRecord{}
	if err != nil || ref.Digest != sha256.Sum256(raw) || ref.Size != int64(len(raw)) {
		t.Fatalf("wrong encoded inventory reference: %v", err)
	}
	if err := record.UnmarshalVT(raw); err != nil || record.TransactionId != string(k.Transaction()) ||
		record.AttemptId != uint64(k.Attempt()) || record.FormatVersion != 1 || len(record.Objects) != len(out) {
		t.Fatalf("wrong native inventory header: %v", err)
	}
	roles := map[catalog.ObjectRole]storage.ObjectRole{
		catalog.RoleData: storage.ObjectRole_OBJECT_ROLE_DATA, catalog.RoleIcebergMetadata: storage.ObjectRole_OBJECT_ROLE_ICEBERG_METADATA,
		catalog.RoleIcebergManifest: storage.ObjectRole_OBJECT_ROLE_ICEBERG_MANIFEST, catalog.RoleIcebergManifestList: storage.ObjectRole_OBJECT_ROLE_ICEBERG_MANIFEST_LIST,
	}
	for i, o := range out {
		got := record.Objects[i]
		if got.Location != o.Ref.Location || got.Role != roles[o.Role] || got.Sha256 != hex.EncodeToString(o.Ref.Digest[:]) || got.ByteLength != uint64(o.Ref.Size) {
			t.Fatalf("wrong native inventory object at %d: %v", i, got)
		}
	}
	for _, test := range []struct {
		name         string
		limit, calls int
		corrupt      bool
		kind         pb.ErrorKind
	}{
		{"Success: exact encoded size and every verified output", len(raw), len(out), false, 0},
		{"Error: encoded size one byte short", len(raw) - 1, 0, false, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{"Error: final payload corrupt", len(raw), len(out), true, pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA},
		{"Error: caller canceled during second GET", len(raw), 2, false, pb.ErrorKind_ERROR_KIND_CANCELED},
	} {
		calls := 0
		call, cancel := context.WithCancel(ctx)
		args := integrity.DeleteReadbackArgs{Outputs: a, Get: func(_ context.Context, loc string) (blob.Object, error) {
			if calls >= len(out) || out[calls].Ref.Location != loc {
				t.Fatalf("%s: unexpected GET %d at %s", test.name, calls, loc)
			}
			calls++
			b := bytes.Clone(files[loc])
			if test.kind == pb.ErrorKind_ERROR_KIND_CANCELED && calls == 2 {
				cancel()
			}
			if test.corrupt && calls == len(out) {
				b[0] ^= 1
			}
			return blob.Object{Body: io.NopCloser(bytes.NewReader(b)), Ref: want[loc].Ref, ETag: `"verified-fixture"`}, nil
		}}
		r, b, err := p.ReadbackInventory(call, args, test.limit)
		cancel()
		if calls != test.calls || (err != nil) != (test.kind != 0) || err != nil && (errors.Details(err).GetKind() != test.kind ||
			r != (model.ObjectRef{}) || b != nil) || err == nil && (r != ref || !bytes.Equal(b, raw)) {
			t.Fatalf("%s: wrong inventory or read count (%d): %v", test.name, calls, err)
		}
	}
	mixed := maps.Clone(pairs)
	pair := mixed[id]
	pair.Child.Objects = slices.Clone(pair.Child.Objects)
	other := model.NewAttemptKey(k.Transaction(), k.Attempt()+1)
	loc, err := s.IcebergOutput(ctx, pair.Child.Table.GetName(), other, uuid.New(), catalog.RoleIcebergMetadata)
	if err != nil {
		t.Fatal(err)
	}
	for i, o := range pair.Child.Objects {
		if o.Object.Role == catalog.RoleIcebergMetadata {
			ref := o.Object.Ref
			ref.Location = loc
			pair.Child.Objects[i].Object.Ref = ref
			pair.Child.Table = pair.Child.Table.SetMetadata(ref)
		}
	}
	mixed[id] = pair
	if err := p.CheckReplacements(ctx, s, mixed); err != nil {
		t.Fatalf("mixed-attempt control is not otherwise valid: %v", err)
	}
	wrong := a
	wrong.Pairs = mixed
	noRead := func(context.Context, string) (blob.Object, error) {
		t.Fatal("foreign-attempt output reached Blob")
		return blob.Object{}, nil
	}
	if r, b, err := p.ReadbackInventory(ctx, integrity.DeleteReadbackArgs{Outputs: wrong, Get: noRead}, len(raw)); r != (model.ObjectRef{}) ||
		b != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
		t.Fatalf("mixed-attempt graphs produced a verified inventory: %v", err)
	}
	for _, test := range []struct {
		name   string
		change func(*integrity.DeleteOutputArgs)
		kind   pb.ErrorKind
	}{
		{"Error: one of two tables mixes two attempts", func(a *integrity.DeleteOutputArgs) { a.Pairs = mixed }, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: wrong transaction attempt", func(a *integrity.DeleteOutputArgs) { a.Attempt = other }, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: another transaction with the same attempt number", func(a *integrity.DeleteOutputArgs) {
			a.Attempt = model.NewAttemptKey(model.TransactionID(strings.Repeat("b", 64)), k.Attempt())
		}, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: budget precedes a foreign attempt name in another table", func(a *integrity.DeleteOutputArgs) {
			a.Pairs, a.Bytes = mixed, a.Bytes-1
		}, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{"Error: aggregate object bound one short", func(a *integrity.DeleteOutputArgs) { a.Objects-- }, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{"Error: aggregate byte bound one short", func(a *integrity.DeleteOutputArgs) { a.Bytes-- }, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
	} {
		args := a
		test.change(&args)
		if got, err := p.ReplacementOutputs(ctx, args); got != nil || errors.Details(err).GetKind() != test.kind || !errors.Is(err, errors.ErrPermanent) {
			t.Fatalf("%s: partial inventory or wrong error: %v, %v", test.name, got, err)
		}
	}
}
