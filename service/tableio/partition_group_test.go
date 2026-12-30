package tableio

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/file"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/disk"
	"github.com/element-of-surprise/iceflow/service/internal/staging"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/sizes"
	"google.golang.org/protobuf/proto"
)

// TestStagePartitions checks stable grouping of contiguous and interleaved rows, whole-operation limits and rollback when
// the second file cannot reserve space. A pre-existing file survives both the failure and the successful retry.
func TestStagePartitions(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	const ceiling = 32 * sizes.KiB
	l, err := disk.New(ctx, disk.Args{QuotaBytes: 2*ceiling + 2, HeadroomBytes: 1})
	if err != nil {
		t.Fatal(err)
	}
	parent := t.TempDir()
	scope, err := staging.NewScope(ctx, staging.ScopeArgs{Parent: parent, Ledger: l, MaxFiles: 4})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := scope.Close(context.WithoutCancel(ctx)); err != nil {
			t.Error(err)
		}
	}()
	sentinel, err := scope.NewFile(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sentinel.Write(ctx, []byte{42}); err != nil {
		t.Fatal(err)
	}
	dirs, err := os.ReadDir(parent)
	if err != nil || len(dirs) != 1 || !dirs[0].IsDir() {
		t.Fatalf("unexpected private staging directory: %v %v", dirs, err)
	}
	dir := filepath.Join(parent, dirs[0].Name())
	i64 := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	str := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_STRING}}
	flag := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN}}
	i32 := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT32}}
	uuidType := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_UUID}}
	s, err := model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{{Id: 5, Name: "payload", Type: str}, {Id: 8, Name: "part", Type: i64},
		{Id: 12, Name: "flag", Type: flag}, {Id: 3, Name: "small", Type: i32}, {Id: 6, Name: "uuid", Type: uuidType}}})
	if err != nil {
		t.Fatal(err)
	}
	b := &pb.Batch{Schema: &pb.ResultSchema{}}
	for _, field := range s.Wire().Fields {
		b.Schema.Columns = append(b.Schema.Columns, &pb.ResultColumn{Label: field.Name, Type: field.Type})
	}
	for i, k := range []int64{9, -1, 9, -1} {
		cell := &pb.Scalar{Type: str, Value: &pb.Scalar_Text{Text: []string{"z", "first", "", "a"}[i]}}
		if i == 2 {
			cell.Value = &pb.Scalar_Null{Null: &pb.Null{}}
		}
		boolean := &pb.Scalar{Type: flag, Value: &pb.Scalar_Boolean{Boolean: i == 2}}
		small := &pb.Scalar{Type: i32, Value: &pb.Scalar_Integer{Integer: int64(i - 3)}}
		if i%2 == 1 {
			boolean.Value = &pb.Scalar_Null{Null: &pb.Null{}}
		} else {
			small.Value = &pb.Scalar_Null{Null: &pb.Null{}}
		}
		id := [16]byte{15: byte(i)}
		u := &pb.Scalar{Type: uuidType, Value: &pb.Scalar_Uuid{Uuid: id[:]}}
		if i == 2 {
			u.Value = &pb.Scalar_Null{Null: &pb.Null{}}
		}
		b.Rows = append(b.Rows, &pb.Row{Values: []*pb.Scalar{cell, {Type: i64, Value: &pb.Scalar_Integer{Integer: k}}, boolean, small, u}})
	}
	base := FlatLayout{table: model.TableID{1}, schema: s, column: 1, field: 1002, spec: 7}
	input := FlatTable{Schema: s, Layout: base}
	for _, test := range []struct {
		name string
		max  int
		want pb.ErrorKind
	}{
		{"Error: complete input exceeds group limit", 1, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{"Error: three distinct keys exceed two files", 2, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{"Error: second file lacks room", 2, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{"Success: NULL and zero are separate partitions", 2, 0},
		{"Error: canceled during second file", 2, pb.ErrorKind_ERROR_KIND_CANCELED},
		{"Error: empty image still needs a file limit", 0, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: empty image still needs a byte ceiling", 1, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: empty image with void spec", 1, pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{"Success: two interleaved partitions", 2, 0},
		{"Success: adjacent partition runs", 2, 0},
		{"Success: first partition resumes after a gap", 2, 0},
		{"Success: three partitions resume in reverse order", 3, 0},
		{"Success: NULL is the only identity", 1, 0},
		{"Success: one unpartitioned file", 1, 0},
		{"Success: typed empty image", 1, 0},
	} {
		w := b.CloneVT()
		input.Layout = base
		fileLimit := int64(ceiling)
		callCtx, cancel := context.WithCancel(ctx)
		switch test.name {
		case "Success: adjacent partition runs", "Success: first partition resumes after a gap":
			w.Rows[1].Values[1], w.Rows[2].Values[1] = w.Rows[2].Values[1], w.Rows[1].Values[1]
			if test.name == "Success: first partition resumes after a gap" {
				w.Rows[3].Values[1].Value = &pb.Scalar_Integer{Integer: 9}
			}
		case "Error: three distinct keys exceed two files":
			w.Rows[3].Values[1].Value = &pb.Scalar_Integer{Integer: 0}
		case "Success: three partitions resume in reverse order":
			fileLimit /= 2
			w.Rows[2].Values[1].Value = &pb.Scalar_Integer{Integer: 0}
			w.Rows = append(w.Rows[:3], w.Rows[2], w.Rows[1], w.Rows[0])
		case "Success: NULL is the only identity":
			for _, row := range w.Rows {
				row.Values[1].Value = &pb.Scalar_Null{Null: &pb.Null{}}
			}
		case "Error: second file lacks room":
			fileLimit++
		case "Success: NULL and zero are separate partitions":
			for i, row := range w.Rows {
				if i%2 == 0 {
					row.Values[1].Value = &pb.Scalar_Null{Null: &pb.Null{}}
				} else {
					row.Values[1].Value = &pb.Scalar_Integer{Integer: 0}
				}
			}
		case "Error: canceled during second file":
			callCtx = &groupCut{callCtx, dir, cancel}
		case "Error: empty image still needs a byte ceiling":
			w.Rows, fileLimit = nil, 0
		case "Error: empty image with void spec":
			w.Rows, input.Layout.void = nil, true
		case "Success: one unpartitioned file":
			input.Layout.column, input.Layout.field = -1, 0
		case "Success: typed empty image", "Error: empty image still needs a file limit":
			w.Rows = nil
		}
		input.Batch, err = model.FreezeBatch(ctx, w)
		if err != nil {
			t.Fatal(err)
		}
		files, err := input.StagePartitions(callCtx, scope, fileLimit, test.max)
		cancel()
		if test.want != 0 {
			if files != nil || errors.Details(err).GetKind() != test.want {
				t.Fatalf("%s: wrong error or partial files: %v %v", test.name, files, err)
			}
			names, err := os.ReadDir(dir)
			if err != nil || len(names) != 1 {
				t.Fatalf("%s: rollback left names beside the sentinel: %v %v", test.name, names, err)
			}
			grant, err := l.Reserve(ctx, 2*ceiling)
			if err != nil {
				t.Fatalf("%s: rollback did not refund capacity: %v", test.name, err)
			}
			if err := grant.Release(ctx); err != nil {
				t.Fatal(err)
			}
			continue
		}
		var positions [][]int
		switch test.name {
		case "Success: two interleaved partitions", "Success: NULL and zero are separate partitions":
			positions = [][]int{{0, 2}, {1, 3}}
		case "Success: adjacent partition runs":
			positions = [][]int{{0, 1}, {2, 3}}
		case "Success: first partition resumes after a gap":
			positions = [][]int{{0, 1, 3}, {2}}
		case "Success: three partitions resume in reverse order":
			positions = [][]int{{0, 5}, {1, 4}, {2, 3}}
		case "Success: one unpartitioned file", "Success: NULL is the only identity":
			positions = [][]int{{0, 1, 2, 3}}
		}

		if err != nil || len(files) != len(positions) {
			t.Fatalf("%s: unexpected files: %v %v", test.name, files, err)
		}
		for i, f := range files {
			want := &pb.Batch{Schema: w.Schema}
			for _, pos := range positions[i] {
				want.Rows = append(want.Rows, w.Rows[pos])
			}
			if f.Rows != int64(len(want.Rows)) || f.PartitionField != input.Layout.field ||
				f.Identity.IsSet() != (input.Layout.column >= 0 && want.Rows[0].Values[1].GetNull() == nil) ||
				f.Identity.IsSet() && f.Identity.V() != want.Rows[0].Values[1].GetInteger() {
				t.Fatalf("%s: wrong partition or count: %v", test.name, f)
			}
			data := stagedBytes(t, parquetFile{f.File, f.Content})
			checkFileMetrics(t, f, data, want)
			got, err := readParquet(ctx, data, s)
			if err := errors.Join(err, f.File.Close(ctx)); err != nil || !proto.Equal(want, got.Wire()) {
				t.Fatalf("%s: file %d has wrong rows: %v %v", test.name, i, got.Wire(), err)
			}
		}
	}
	var value [1]byte
	if n, err := sentinel.ReadAt(ctx, value[:], 0); err != nil || n != 1 || value[0] != 42 {
		t.Fatalf("group staging disposed of unrelated file: %v %v", value, err)
	}
}

// BenchmarkPartitionRuns measures grouping alone on two contiguous and two alternating identity partitions.
func BenchmarkPartitionRuns(b *testing.B) {
	for _, test := range []struct {
		name string
		run  int
	}{{"adjacent", 2048}, {"alternating", 1}} {
		b.Run(test.name, func(b *testing.B) {
			s := arrow.NewSchema([]arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int64}}, nil)
			builder := array.NewRecordBuilder(memory.DefaultAllocator, s)
			defer builder.Release()
			column := builder.Field(0).(*array.Int64Builder)
			for i := range 4096 {
				column.Append(int64(i / test.run % 2))
			}
			record := builder.NewRecordBatch()
			defer record.Release()
			layout := FlatLayout{column: 0}
			b.ReportAllocs()
			for b.Loop() {
				if groups, err := layout.groupRows(b.Context(), record, 2); err != nil || len(groups) != 2 {
					b.Fatal(len(groups), err)
				}
			}
		})
	}
}

// checkFileMetrics checks exact compressed sizes against a separate reader of the sealed bytes and counts against
// the expected logical rows. Footer order differs from both stable-ID order and the partition field ID.
func checkFileMetrics(t *testing.T, f FlatPartitionFile, data []byte, want *pb.Batch) {
	t.Helper()
	pr, err := file.NewParquetReader(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := pr.Close(); err != nil {
			t.Error(err)
		}
	}()
	m := f.Columns()
	if m.Len() != len(want.Schema.Columns) {
		t.Fatalf("unexpected metric inventory size %d", m.Len())
	}
	for j, column := range pr.MetaData().Schema.Columns() {
		var nulls, physicalNulls, compressed int64
		if column.Name() != want.Schema.Columns[j].Label {
			t.Fatalf("physical column %d: unexpected name %q", j, column.Name())
		}
		for _, row := range want.Rows {
			if row.Values[j].GetNull() != nil {
				nulls++
			}
		}
		for i := range pr.NumRowGroups() {
			chunk, err := pr.RowGroup(i).MetaData().ColumnChunk(j)
			if err != nil {
				t.Fatal(err)
			}
			compressed += chunk.TotalCompressedSize()
			stats, err := chunk.Statistics()
			if err != nil || stats == nil || !stats.HasNullCount() {
				t.Fatalf("missing physical null count for column %d: %v", j, err)
			}
			physicalNulls += stats.NullCount()
		}
		id := column.SchemaNode().FieldID()
		out, ok := m.Get(id)
		if !ok || compressed <= 0 || physicalNulls != nulls || out != (FlatColumnMetrics{Values: int64(len(want.Rows)), Nulls: nulls, Bytes: compressed}) {
			t.Fatalf("field %d: metric %v, want %d values, %d nulls and %d bytes", id, out, len(want.Rows), nulls, compressed)
		}
	}
}

// groupCut cancels when a second output exists beside the sentinel and the first completed file.
type groupCut struct {
	context.Context
	dir    string
	cancel context.CancelFunc
}

// Err observes only the test's exclusively owned staging directory; no sleeps or other tasks race the encode.
func (c *groupCut) Err() error {
	names, err := os.ReadDir(c.dir)
	if err != nil {
		panic(err)
	}
	if len(names) == 3 {
		c.cancel()
	}
	return c.Context.Err()
}
