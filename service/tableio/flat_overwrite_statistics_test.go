package tableio

import (
	"bytes"
	"crypto/sha256"
	"strings"
	"testing"

	ice "github.com/apache/iceberg-go"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// TestOverwriteStatistics checks both sides of an otherwise readable overwrite without supplying any sidecar bytes.
func TestOverwriteStatistics(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	files := map[string][]byte{}
	tb, objects := closureTable(t, files, "items", model.TableID{1})
	dir := strings.TrimSuffix(tb.Metadata.Location, "table.metadata.json")
	args := OverwriteMetadataArgs{Scope: catalog.Scope{Account: "fixture", Container: "warehouse"}, Table: tb.Immutable(),
		Parent: files[tb.Metadata.Location], ManifestList: dir + "snap-new.avro", SnapshotID: 9, TimestampMS: 20}
	raw, err := BuildOverwriteMetadata(ctx, args)
	if err != nil {
		t.Fatal(err)
	}
	var list bytes.Buffer
	p, seq := int64(7), int64(2)
	if err := ice.WriteManifestList(2, &list, 9, &p, &seq, 0, nil); err != nil {
		t.Fatal(err)
	}
	object := func(loc string, role catalog.ObjectRole, data []byte) FlatImageObject {
		ref := model.ObjectRef{Location: loc, Size: int64(len(data)), Digest: sha256.Sum256(data)}
		return FlatImageObject{Object: catalog.ClosureObject{Role: role, Ref: ref}, Bytes: data}
	}
	image := func(loc string, data []byte, extra string, manifestList FlatImageObject) FlatImageArgs {
		if extra != "" {
			data = bytes.Replace(data, []byte(`"snapshots":`), []byte(extra+`,"snapshots":`), 1)
		}
		root := object(loc, catalog.RoleIcebergMetadata, data)
		return FlatImageArgs{Scope: args.Scope, Table: args.Table.SetMetadata(root.Object.Ref), Objects: []FlatImageObject{root, manifestList}}
	}
	const stats = `"statistics":[{"snapshot-id":7,"statistics-path":"old.puffin","file-size-in-bytes":100,"file-footer-size-in-bytes":20,"blob-metadata":[]}]`
	const parts = `"partition-statistics":[{"snapshot-id":7,"statistics-path":"old.parquet","file-size-in-bytes":100}]`
	const empty = `"statistics":[],"partition-statistics":[]`
	tests := []struct {
		name, parent, child string
		wantErr             bool
	}{
		{"Success: explicit empty registries", empty, empty, false},
		{"Error: child introduces table statistics", "", stats, true},
		{"Error: child introduces partition statistics", "", parts, true},
		{"Error: parent table statistics silently dropped", stats, "", true},
		{"Error: parent partition statistics carried unchanged", parts, parts, true},
	}
	for _, test := range tests {
		parent := image(tb.Metadata.Location, args.Parent, test.parent, FlatImageObject{Object: objects[0], Bytes: files[objects[0].Ref.Location]})
		child := image(dir+"child.metadata.json", raw, test.child, object(args.ManifestList, catalog.RoleIcebergManifestList, list.Bytes()))
		for _, in := range []FlatImageArgs{parent, child} {
			if rows, err := ReadFlatImage(ctx, in); err != nil || rows.Batch.Wire() == nil {
				t.Fatalf("%s: ordinary row read: %v", test.name, err)
			}
		}
		rows, err := ReadFlatOverwrite(ctx, parent, child)
		if (err != nil) != test.wantErr || (rows.Batch.Wire() == nil) != test.wantErr ||
			test.wantErr && errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION {
			t.Fatalf("%s: overwrite verification: %v", test.name, err)
		}
		a := args
		a.Table, a.Parent = parent.Table, parent.Objects[0].Bytes
		data, err := BuildOverwriteMetadata(ctx, a)
		wantErr := test.parent == stats || test.parent == parts
		if (err != nil) != wantErr || (len(data) == 0) != wantErr || wantErr && errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION {
			t.Fatalf("%s: metadata construction: %v", test.name, err)
		}
	}
}
