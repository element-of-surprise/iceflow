//go:build iceflow_local_seed

package main

import (
	"bytes"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	ice "github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// TestSeedStream refuses a second batch or unread suffix, even when the first batch is empty, without creating files.
func TestSeedStream(t *testing.T) {
	t.Parallel()
	field := arrow.Field{Name: "id", Type: arrow.PrimitiveTypes.Int64, Metadata: arrow.MetadataFrom(map[string]string{"PARQUET:field_id": "1"})}
	schema := arrow.NewSchema([]arrow.Field{field}, nil)
	b := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer b.Release()
	first := b.NewRecordBatch()
	defer first.Release()
	b.Field(0).(*array.Int64Builder).Append(7)
	second := b.NewRecordBatch()
	defer second.Release()
	tests := []struct {
		name    string
		extra   bool
		suffix  string
		wantErr bool
	}{
		{name: "Success: one empty batch"},
		{name: "Error: second populated batch", extra: true, wantErr: true},
		{name: "Error: bytes after stream terminator", suffix: "x", wantErr: true},
	}
	for _, test := range tests {
		var data bytes.Buffer
		w := ipc.NewWriter(&data, ipc.WithSchema(schema))
		if err := w.Write(first); err != nil {
			t.Fatal(err)
		}
		if test.extra {
			if err := w.Write(second); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		data.WriteString(test.suffix)
		dir := t.TempDir()
		root, err := os.OpenRoot(dir)
		if err != nil {
			t.Fatal(err)
		}
		_, locations, err := writeTable(t.Context(), root, "items", data.Bytes())
		if closeErr := root.Close(); closeErr != nil {
			t.Fatal(closeErr)
		}
		if (err != nil) != test.wantErr {
			t.Fatalf("%s: %v", test.name, err)
		}
		files, err := os.ReadDir(dir)
		if err != nil || (len(files) == 0) != test.wantErr || (len(locations) == 0) != test.wantErr {
			t.Fatalf("%s: locations %v, files %v: %v", test.name, locations, files, err)
		}
	}
}

// TestSeedParquetFloatBits reads the file named by the seed's data-file descriptor and checks distinct NaN payloads.
func TestSeedParquetFloatBits(t *testing.T) {
	t.Parallel()
	root, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := root.Close(); err != nil {
			t.Error(err)
		}
	}()
	schema := arrow.NewSchema([]arrow.Field{{Name: "f", Type: arrow.PrimitiveTypes.Float32}, {Name: "d", Type: arrow.PrimitiveTypes.Float64}}, nil)
	b := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer b.Release()
	values := []struct {
		f uint32
		d uint64
	}{{0x7fc00042, 0x7ff8000000000042}, {0x7fc00043, 0x7ff8000000000043}}
	for _, v := range values {
		b.Field(0).(*array.Float32Builder).Append(math.Float32frombits(v.f))
		b.Field(1).(*array.Float64Builder).Append(math.Float64frombits(v.d))
	}
	rec := b.NewRecordBatch()
	defer rec.Release()
	fixture := fixtureTable{root: root, base: "az://warehouse/test"}
	df, err := fixture.parquet(rec, *ice.UnpartitionedSpec, nil)
	if err != nil {
		t.Fatal(err)
	}
	data, err := root.ReadFile("objects/" + strings.TrimPrefix(df.FilePath(), "az://warehouse/"))
	if err != nil {
		t.Fatal(err)
	}
	tab, err := pqarrow.ReadTable(t.Context(), bytes.NewReader(data), nil, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	if err != nil {
		t.Fatal(err)
	}
	defer tab.Release()
	if tab.NumRows() != int64(len(values)) {
		t.Fatalf("got %d rows, want %d", tab.NumRows(), len(values))
	}
	f := tab.Column(0).Data().Chunk(0).(*array.Float32)
	d := tab.Column(1).Data().Chunk(0).(*array.Float64)
	for i, v := range values {
		if n, w := math.Float32bits(f.Value(i)), math.Float64bits(d.Value(i)); n != v.f || w != v.d {
			t.Fatalf("row %d: got %08x/%016x, want %08x/%016x", i, n, w, v.f, v.d)
		}
	}
}

// TestSeedHistory opens both sample metadata roots and follows their manifests. A current-only seed cannot
// substitute for the old two-file table, and renaming the column must not assign it a new field ID.
func TestSeedHistory(t *testing.T) {
	t.Parallel()
	root, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := root.Close(); err != nil {
			t.Error(err)
		}
	}()
	id, locations, err := writeTable(t.Context(), root, "items", nil)
	if err != nil || len(locations) != 2 {
		t.Fatalf("expected historical and current metadata: %v", err)
	}
	read := func(loc string) []byte {
		t.Helper()
		b, err := root.ReadFile("objects/" + strings.TrimPrefix(loc, "az://warehouse/"))
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	tests := []struct {
		name, loc, column string
		want              []int64
	}{
		{"Success: original partitions", locations[0], "id", []int64{1, 2}},
		{"Success: renamed surviving partition", locations[1], "item_id", []int64{2}},
	}
	for _, test := range tests {
		m, err := table.ParseMetadataBytes(read(test.loc))
		if err != nil {
			t.Fatal(err)
		}
		f := m.CurrentSchema().Field(0)
		if m.TableUUID().String() != id.String() || f.ID != 1 || f.Name != test.column {
			t.Fatalf("%s: wrong table or column", test.name)
		}
		files, err := ice.ReadManifestList(bytes.NewReader(read(m.CurrentSnapshot().ManifestList)))
		if err != nil {
			t.Fatal(err)
		}
		var values []int64
		for _, manifest := range files {
			r, err := ice.NewManifestReader(manifest, bytes.NewReader(read(manifest.FilePath())))
			if err != nil {
				t.Fatal(err)
			}
			for {
				e, err := r.ReadEntry()
				if err == io.EOF {
					break
				}
				if err != nil {
					t.Fatal(errors.Join(err, r.Close()))
				}
				if e.Status() != ice.EntryStatusDELETED {
					v, ok := e.DataFile().Partition()[1000].(int64)
					if !ok {
						t.Fatalf("%s: missing identity partition", test.name)
					}
					values = append(values, v)
				}
			}
			if err := r.Close(); err != nil {
				t.Fatal(err)
			}
		}
		slices.Sort(values)
		if !slices.Equal(values, test.want) {
			t.Fatalf("%s: got %v, want %v", test.name, values, test.want)
		}
	}
}

// TestSeedRefusal requires an explicit error and no destination for canceled samples or invalid custom declarations. An existing
// destination and its marker must survive unchanged. None of these cases needs Go, Python or a catalog provider.
func TestSeedRefusal(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	existing := filepath.Join(dir, "existing")
	if err := os.Mkdir(existing, 0700); err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(existing, "marker")
	if err := os.WriteFile(marker, []byte("keep"), 0600); err != nil {
		t.Fatal(err)
	}
	csv, schema := filepath.Join(dir, "bad.csv"), filepath.Join(dir, "schema")
	if err := os.WriteFile(csv, []byte("id\nnot-an-integer\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(schema, []byte(`fields:{id:1 name:"id" type:{primitive:PRIMITIVE_TYPE_INT32}}`), 0600); err != nil {
		t.Fatal(err)
	}
	newDir := filepath.Join(dir, "new")
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := run(canceled, []string{newDir}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled sample preparation: %v", err)
	}
	if _, err := os.Lstat(newDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("canceled sample consumed its one-use destination: %v", err)
	}
	tests := []struct {
		name string
		args []string
	}{
		{"Error: existing directory", []string{existing}},
		{"Error: missing schema argument", []string{newDir, csv}},
		{"Error: empty explicit pair", []string{newDir, "", ""}},
		{"Error: malformed input is not the sample", []string{newDir, csv, schema}},
	}
	for _, test := range tests {
		if err := run(t.Context(), test.args); err == nil {
			t.Fatalf("%s: unexpected success", test.name)
		}
		if _, err := os.Lstat(newDir); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("%s: new destination was not absent: %v", test.name, err)
		}
	}
	b, err := os.ReadFile(marker)
	if err != nil || string(b) != "keep" {
		t.Fatalf("existing destination was changed: %v", err)
	}
}
