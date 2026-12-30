package tableio

import (
	"bytes"
	"crypto/sha256"
	"math"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/proto"
)

// TestStagePartition checks the one-file partition rule, including zero and negative identities, and
// decodes each accepted sealed file. The first long field deliberately varies within one partition.
func TestStagePartition(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	a := stageFixture(t)
	typ := a.schema.Wire().Fields[4].Type
	s, err := model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{{Id: 7, Name: "payload", Type: typ}, {Id: 2, Name: "key", Type: typ}}})
	if err != nil {
		t.Fatal(err)
	}
	base := FlatLayout{table: model.TableID{1}, metadata: model.ObjectRef{Location: "selected"}, schema: s, column: 1, field: 1007, spec: 3}
	for _, test := range []struct {
		name string
		keys []int64
		want pb.ErrorKind
	}{
		{"Success: zero identity over distinct payloads", []int64{0, 0}, 0},
		{"Success: negative identity", []int64{-19, -19}, 0},
		{"Success: unpartitioned varying keys", []int64{3, 5}, 0},
		{"Error: second identity differs", []int64{0, 1}, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: third identity differs", []int64{7, 7, 8}, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: zero and NULL are distinct identities", []int64{0, 0}, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: empty image", nil, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: zero layout", []int64{0}, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: schema with different field ID", []int64{0}, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: void spec is not an empty tuple", []int64{0}, pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{"Error: footer exceeds file ceiling", []int64{0}, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{"Success: minimum identity after failed encode", []int64{math.MinInt64}, 0},
	} {
		l, schema, ceiling := base, s, a.bytes
		b := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "payload", Type: typ}, {Label: "key", Type: typ}}}}
		for i, k := range test.keys {
			b.Rows = append(b.Rows, &pb.Row{Values: []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Integer{Integer: int64(i + 8)}}, {Type: typ, Value: &pb.Scalar_Integer{Integer: k}}}})
		}

		switch test.name {
		case "Success: unpartitioned varying keys":
			l.column, l.field = -1, 0
		case "Error: zero and NULL are distinct identities":
			b.Rows[1].Values[1].Value = &pb.Scalar_Null{Null: &pb.Null{}}
		case "Error: zero layout":
			l = FlatLayout{}
		case "Error: schema with different field ID":
			w := s.Wire()
			w.Fields[1].Id++
			schema, err = model.FreezeSchema(ctx, w)
			if err != nil {
				t.Fatal(err)
			}
		case "Error: void spec is not an empty tuple":
			l.column, l.field, l.void = -1, 0, true
		case "Error: footer exceeds file ceiling":
			ceiling = 128
		}
		batch, err := model.FreezeBatch(ctx, b)
		if err != nil {
			t.Fatal(err)
		}
		out, err := (FlatTable{Schema: schema, Batch: batch, Layout: l}).StagePartition(ctx, a.scope, ceiling)
		if test.want != 0 {
			if out != (FlatPartitionFile{}) || errors.Details(err).GetKind() != test.want {
				t.Fatalf("%s: wrong refusal or partial file: %v %v", test.name, out, err)
			}
			continue
		}
		if err != nil || out.Table != base.table || out.Metadata != base.metadata || out.SpecID != base.spec ||
			out.Rows != int64(len(test.keys)) || out.PartitionField != l.field || out.Identity.IsSet() != (l.column >= 0) ||
			out.Identity.IsSet() && out.Identity.V() != test.keys[0] {
			t.Fatalf("%s: incorrect file description: %v %v", test.name, out, err)
		}
		got, err := readParquet(ctx, stagedBytes(t, parquetFile{out.File, out.Content}), s)
		if err := errors.Join(err, out.File.Close(ctx)); err != nil || !proto.Equal(b, got.Wire()) {
			t.Fatalf("%s: sealed file disagrees with image: %v %v", test.name, got.Wire(), err)
		}
	}
}

// TestCapturedPartitionLayout stages under the selected default rather than the last retained spec.
// A void default is never silently treated as an empty tuple, and a nondefault void spec does not prevent staging.
func TestCapturedPartitionLayout(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	a := stageFixture(t)
	tests := []struct {
		name, transform string
		defaultSpec     int
		unknown, refuse bool
	}{
		{"Success: exact size and nonzero default identity", "identity", 8, false, false},
		{"Success: observed size enriches zero-size reference", "identity", 8, true, false},
		{"Success: unpartitioned default with a nondefault void spec", "void", 0, false, false},
		{"Error: nonempty all-void spec", "void", 8, true, true},
	}
	for _, test := range tests {
		files := map[string][]byte{}
		tb, _ := closureTable(t, files, "layout", model.TableID{1})
		loc := tb.Metadata.Location
		data := bytes.Replace(files[loc], []byte(`"partition-specs":[{"spec-id":0,"fields":[]}]`),
			[]byte(`"partition-specs":[{"spec-id":0,"fields":[]},{"spec-id":8,"fields":[{"source-id":1,"field-id":1023,"name":"part","transform":"`+test.transform+`"}]}]`), 1)
		data = bytes.Replace(data, []byte(`"last-partition-id":999`), []byte(`"last-partition-id":1023`), 1)
		if test.defaultSpec == 8 {
			data = bytes.Replace(data, []byte(`"default-spec-id":0`), []byte(`"default-spec-id":8`), 1)
		}
		files[loc] = data
		ref := model.ObjectRef{Location: loc, Digest: sha256.Sum256(data), Size: int64(len(data))}
		input := ref
		if test.unknown {
			input.Size = 0
		}
		read := func(_ context.Context, loc string, _ catalog.ObjectRole, _ int64) ([]byte, error) {
			b, ok := files[loc]
			if !ok {
				t.Fatalf("unexpected object %s", loc)
			}
			return b, nil
		}
		image, err := readFlatSnapshot(ctx, flatSelection{tb.ID, input, read, rewriteFields})
		if err != nil {
			t.Fatalf("%s: %v", test.name, err)
		}
		b := image.Batch.Wire()
		b.Rows = []*pb.Row{{Values: []*pb.Scalar{{Type: b.Schema.Columns[0].Type, Value: &pb.Scalar_Integer{Integer: math.MaxInt64}}}}}
		image.Batch, err = model.FreezeBatch(ctx, b)
		if err != nil {
			t.Fatal(err)
		}
		f, err := image.StagePartition(ctx, a.scope, a.bytes)
		if test.refuse {
			if f != (FlatPartitionFile{}) || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION {
				t.Fatalf("%s: %v %v", test.name, f, err)
			}
			continue
		}
		field := 0
		if test.defaultSpec == 8 {
			field = 1023
		}
		if err != nil || f.Table != tb.ID || f.Metadata != ref || f.SpecID != test.defaultSpec || f.PartitionField != field ||
			f.Identity.IsSet() != (field != 0) || f.Identity.IsSet() && f.Identity.V() != math.MaxInt64 || f.Rows != 1 {
			t.Fatalf("%s: wrong captured layout: %v %v", test.name, f, err)
		}
		if err := f.File.Close(ctx); err != nil {
			t.Fatal(err)
		}
	}
}
