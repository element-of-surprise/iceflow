package tableio

import (
	"slices"
	"strings"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// TestReadFlatImage checks a real native empty table and rejects substitutions in its supplied scope, current
// graph, selected metadata and counted bytes. No Store or fallback source is supplied.
func TestReadFlatImage(t *testing.T) {
	t.Parallel()
	files := map[string][]byte{}
	tb, closure := closureTable(t, files, "items", model.TableID{1})
	var objects []FlatImageObject
	for _, obj := range closure {
		objects = append(objects, FlatImageObject{Object: obj, Bytes: files[obj.Ref.Location]})
	}
	const invalid, corrupt, bound = pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED
	tests := []struct {
		name string
		edit func(*FlatImageArgs)
		want pb.ErrorKind
	}{
		{"Success: exact current image", nil, 0},
		{"Error: wrong table name", func(a *FlatImageArgs) { a.Table = a.Table.SetName(model.NewTableName("ns", "other")) }, invalid},
		{"Error: wrong container", func(a *FlatImageArgs) { a.Scope.Container = "elsewhere" }, invalid},
		{"Error: repeated exact object", func(a *FlatImageArgs) { a.Objects = append(a.Objects, a.Objects[0]) }, invalid},
		{"Error: unknown metadata length", func(a *FlatImageArgs) {
			ref := a.Table.GetMetadata()
			ref.Size = 0
			a.Table = a.Table.SetMetadata(ref)
		}, invalid},
		{"Error: missing manifest list", func(a *FlatImageArgs) { a.Objects = a.Objects[1:] }, invalid},
		{"Error: list role substituted", func(a *FlatImageArgs) { a.Objects[0].Object.Role = catalog.RoleIcebergManifest }, invalid},
		{"Error: extra managed file", func(a *FlatImageArgs) {
			m := a.Objects[0]
			m.Object.Ref.Location = strings.Replace(m.Object.Ref.Location, "snap-7", "snap-8", 1)
			a.Objects = append(a.Objects, m)
		}, invalid},
		{"Error: corrupt object bytes", func(a *FlatImageArgs) {
			a.Objects[0].Bytes = slices.Clone(a.Objects[0].Bytes)
			a.Objects[0].Bytes[0] ^= 1
		}, corrupt},
		{"Error: selected metadata differs from consistent object", func(a *FlatImageArgs) {
			ref := a.Table.GetMetadata()
			ref.Digest[0] ^= 1
			a.Table = a.Table.SetMetadata(ref)
		}, corrupt},
		{"Error: incorrect declared object length", func(a *FlatImageArgs) { a.Objects[0].Object.Ref.Size++ }, invalid},
		{"Error: too many objects", func(a *FlatImageArgs) { a.Objects = make([]FlatImageObject, 65) }, bound},
		{"Error: aggregate bytes exceed ceiling", func(a *FlatImageArgs) {
			a.Objects[1].Bytes = make([]byte, flatLimit)
			a.Objects[1].Object.Ref.Size = flatLimit
		}, bound},
	}
	for _, test := range tests {
		a := FlatImageArgs{Table: tb.Immutable(), Scope: catalog.Scope{Account: "fixture", Container: "warehouse"}, Objects: slices.Clone(objects)}
		if test.edit != nil {
			test.edit(&a)
		}
		got, err := ReadFlatImage(t.Context(), a)
		if test.want != 0 {
			if got.Schema.Wire() != nil || got.Batch.Wire() != nil || errors.Details(err).GetKind() != test.want {
				t.Fatalf("%s: partial image or wrong error: %v", test.name, err)
			}
		} else if err != nil || got.Batch.NumRows() != 0 || len(got.Schema.Wire().GetFields()) != 1 {
			t.Fatalf("%s: wrong empty image: %v", test.name, err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := ReadFlatImage(ctx, FlatImageArgs{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation lost: %v", err)
	}
}
