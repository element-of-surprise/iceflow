//go:build iceflow_local_seed

package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"
	"uuid"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	ice "github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/element-of-surprise/iceflow/internal/flatparquet"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/tableio"
)

// fixtureTable writes native table files exclusively inside the new offline seed.
type fixtureTable struct {
	root *os.Root
	base string
}

// put writes bytes once under a generated table-relative name. Only the native location escapes.
func (f fixtureTable) put(name string, data []byte) (string, error) {
	location := f.base + "/" + name
	return location, write(f.root, "objects/"+strings.TrimPrefix(location, "az://warehouse/"), data)
}

// parquet writes one data file with the record's original field IDs and returns its manifest descriptor.
func (f fixtureTable) parquet(r arrow.RecordBatch, spec ice.PartitionSpec, partition map[int]any) (ice.DataFile, error) {
	var data bytes.Buffer
	w, err := flatparquet.NewWriter(r.Schema(), &data)
	if err != nil {
		return nil, err
	}
	if err := errors.Join(w.Write(r), w.Close()); err != nil {
		return nil, err
	}
	path, err := f.put("data/"+uuid.New().String()+".parquet", data.Bytes())
	if err != nil {
		return nil, err
	}
	df, err := ice.NewDataFileBuilder(spec, ice.EntryContentData, path, ice.ParquetFile, partition, nil, nil, r.NumRows(), int64(data.Len()))
	if err != nil {
		return nil, err
	}
	return df.Build(), nil
}

// metadata stores a native metadata JSON file, never an Iceflow control record.
func (f fixtureTable) metadata(m table.Metadata) (string, error) {
	body, err := json.Marshal(m)
	if err != nil {
		return "", err
	}
	return f.put("metadata/"+uuid.New().String()+".metadata.json", body)
}

// snapshot writes a v2 manifest and list and advances an offline metadata builder, not a catalog pointer.
func (f fixtureTable) snapshot(m table.Metadata, prior string, entries []ice.ManifestEntry, op table.Operation) (*table.MetadataBuilder, error) {
	seq := m.LastSequenceNumber() + 1
	var parent *int64
	if s := m.CurrentSnapshot(); s != nil {
		parent = &s.SnapshotID
	}
	name := "metadata/" + uuid.New().String() + ".avro"
	var body bytes.Buffer
	manifest, err := ice.WriteManifest(f.base+"/"+name, &body, 2, m.PartitionSpec(), m.CurrentSchema(), seq, entries)
	if err != nil {
		return nil, err
	}
	if _, err := f.put(name, body.Bytes()); err != nil {
		return nil, err
	}
	body.Reset()
	if err := ice.WriteManifestList(2, &body, seq, parent, &seq, 0, []ice.ManifestFile{manifest}); err != nil {
		return nil, err
	}
	list, err := f.put("metadata/snap-"+uuid.New().String()+".avro", body.Bytes())
	if err != nil {
		return nil, err
	}
	b, err := table.MetadataBuilderFromBase(m, prior)
	if err != nil {
		return nil, err
	}
	schemaID := m.CurrentSchema().ID
	s := &table.Snapshot{SnapshotID: seq, SequenceNumber: seq, ParentSnapshotID: parent, ManifestList: list,
		TimestampMs: time.Now().UnixMilli(), SchemaID: &schemaID, Summary: &table.Summary{Operation: op}}
	if err := b.AddSnapshot(s); err != nil {
		return nil, err
	}
	return b, b.SetSnapshotRef(table.MainBranch, seq, table.BranchRef)
}

// writeTable converts one bounded import record or the built-in two-row sample to native Iceberg v2 files.
// It refuses additional batches and trailing bytes before writing any file.
// It returns only fully written metadata locations in chronological order. The sample's two snapshots retain
// field ID 1 across the removal of the first file and a rename of the remaining file's logical column.
func writeTable(ctx context.Context, root *os.Root, name string, input []byte) (model.TableID, []string, error) {
	var zero model.TableID
	if name != "items" && name != "orders" {
		return zero, nil, errors.New("unknown local fixture table")
	}
	sample := input == nil
	spec := ice.UnpartitionedSpec
	if sample {
		typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
		s, err := model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{{Id: 1, Name: "id", Type: typ}}})
		if err != nil {
			return zero, nil, err
		}
		input, err = tableio.LocalSeedIPC(ctx, s, []byte("id\n1\n2\n"))
		if err != nil {
			return zero, nil, err
		}
		p := ice.NewPartitionSpec(ice.PartitionField{SourceIDs: []int{1}, FieldID: 1000, Name: "id_partition", Transform: ice.IdentityTransform{}})
		spec = &p
	}
	stream := bytes.NewReader(input)
	r, err := ipc.NewReader(stream)
	if err != nil {
		return zero, nil, err
	}
	defer r.Release()
	if !r.Next() {
		return zero, nil, errors.Join(errors.New("missing seed record"), r.Err())
	}
	rec := r.RecordBatch()
	rec.Retain()
	defer rec.Release()
	if r.Next() {
		return zero, nil, errors.New("expected exactly one seed record batch")
	}
	if err := r.Err(); err != nil {
		return zero, nil, err
	}
	if stream.Len() != 0 {
		return zero, nil, errors.New("unexpected data after seed stream")
	}
	sc, err := table.ArrowSchemaToIceberg(rec.Schema(), false, nil)
	if err != nil {
		return zero, nil, err
	}
	f := fixtureTable{root: root, base: "az://warehouse/iceflow/tables/sales/" + name + "/attempts/" + strings.Repeat("b", 64) + "/1"}
	meta, err := table.NewMetadata(sc, spec, table.UnsortedSortOrder, f.base, ice.Properties{table.PropertyFormatVersion: "2"})
	if err != nil {
		return zero, nil, err
	}
	id, err := model.ParseTableID(ctx, meta.TableUUID().String())
	if err != nil {
		return zero, nil, err
	}
	old, err := f.metadata(meta)
	if err != nil {
		return zero, nil, err
	}
	if rec.NumRows() == 0 {
		return id, []string{old}, nil
	}
	var entries []ice.ManifestEntry
	var files []ice.DataFile
	n := 1
	if sample {
		n = 2
	}
	for i := 0; i < n; i++ {
		if err := ctx.Err(); err != nil {
			return zero, nil, err
		}
		row := rec
		var part map[int]any
		if sample {
			row = rec.NewSlice(int64(i), int64(i+1))
			defer row.Release()
			part = map[int]any{1000: int64(i + 1)}
		}
		df, err := f.parquet(row, meta.PartitionSpec(), part)
		if err != nil {
			return zero, nil, err
		}
		files = append(files, df)
		entries = append(entries, ice.NewManifestEntry(ice.EntryStatusADDED, nil, nil, nil, df))
	}
	b, err := f.snapshot(meta, old, entries, table.OpAppend)
	if err != nil {
		return zero, nil, err
	}
	meta, err = b.Build()
	if err != nil {
		return zero, nil, err
	}
	current, err := f.metadata(meta)
	if err != nil {
		return zero, nil, err
	}
	if !sample {
		return id, []string{old, current}, nil
	}
	old = current
	one, two := int64(1), int64(2)
	entries = []ice.ManifestEntry{ice.NewManifestEntry(ice.EntryStatusDELETED, &two, &one, &one, files[0]),
		ice.NewManifestEntry(ice.EntryStatusEXISTING, &one, &one, &one, files[1])}
	b, err = f.snapshot(meta, old, entries, table.OpDelete)
	if err != nil {
		return zero, nil, err
	}
	field := meta.CurrentSchema().Field(0)
	field.Name = "item_id"
	if err := b.AddSchema(ice.NewSchema(1, field)); err != nil {
		return zero, nil, err
	}
	if err := b.SetCurrentSchemaID(1); err != nil {
		return zero, nil, err
	}
	meta, err = b.Build()
	if err != nil {
		return zero, nil, err
	}
	current, err = f.metadata(meta)
	if err != nil {
		return zero, nil, fmt.Errorf("writing sample metadata: %w", err)
	}
	return id, []string{old, current}, nil
}
