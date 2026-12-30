//go:build iceflow_local_demo

package main

import (
	"bytes"
	"crypto/sha256"
	"io"
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"
	"uuid"

	ice "github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/element-of-surprise/iceflow/service/cache"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/integrity"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/tableio"
	"github.com/gostdlib/base/values/sizes"
	"github.com/twmb/avro/ocf"
)

// rewriteProbe borrows historical inputs only through the signed fixture's authenticated cache.
type rewriteProbe struct {
	ctx      context.Context
	mem      *cache.Cache
	get      cache.GetArgs
	scope    catalog.Scope
	tb       model.ImTable
	captured *integrity.CapturedDeletePreview
}

// probeBytes copies a small verified fixture object and returns its handle before another borrow is needed.
func probeBytes(t *testing.T, h cache.Handle) []byte {
	t.Helper()
	defer func() {
		if err := h.Close(); err != nil {
			t.Error(err)
		}
	}()
	if h.Size() <= 0 || h.Size() > 4*sizes.MiB {
		t.Fatalf("unexpected fixture object size: %d", h.Size())
	}
	raw := make([]byte, h.Size())
	if n, err := h.Reader().ReadAt(raw, 0); n != len(raw) || err != nil && err != io.EOF {
		t.Fatalf("selected metadata read: %d %v", n, err)
	}
	return raw
}

// checkSurvivorManifest round-trips a hypothetical added-file entry and builds a disposable child image from it.
// The supplied bytes never leave memory. No upload intent, catalog change or write authority is established.
func (r rewriteProbe) checkSurvivorManifest(t *testing.T, part tableio.FlatPartitionFile, parquet []byte) {
	t.Helper()
	h, err := r.mem.Get(r.ctx, r.get)
	if err != nil {
		t.Fatal(err)
	}
	raw := probeBytes(t, h)
	if int64(len(raw)) != part.Metadata.Size {
		t.Fatal("selected metadata size differs from staged description")
	}
	if got := sha256.Sum256(raw); got != part.Metadata.Digest {
		t.Fatalf("selected metadata digest: got %x want %x", got, part.Metadata.Digest)
	}
	meta, err := table.ParseMetadataBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	spec := meta.PartitionSpec()
	if meta.FormatVersion() != 2 || meta.TableUUID().String() != part.Table.String() || spec.ID() != part.SpecID ||
		spec.NumFields() != 1 || meta.CurrentSchema() == nil || meta.CurrentSnapshot() == nil {
		t.Fatal("data file and historical metadata disagree")
	}
	p := spec.Field(0)
	field, found := meta.CurrentSchema().FindFieldByID(1)
	_, long := field.Type.(ice.Int64Type)
	if _, identity := p.Transform.(ice.IdentityTransform); !identity || !slices.Equal(p.SourceIDs, []int{1}) ||
		p.FieldID != part.PartitionField || !part.Identity.IsSet() || !found || !long || field.Name != "id" {
		t.Fatal("wrong historical field or partition spec")
	}
	tx := model.TransactionID(strings.Repeat("c", 64))
	loc, err := r.scope.DataOutput(r.ctx, r.tb.GetName(), model.NewAttemptKey(tx, 7), uuid.New())
	if err != nil || !r.scope.MatchesTableObject(loc, r.tb.GetName(), catalog.RoleData, "") {
		t.Fatalf("unmanaged survivor path %q: %v", loc, err)
	}
	df, err := ice.NewDataFileBuilder(spec, ice.EntryContentData, loc, ice.ParquetFile,
		map[int]any{part.PartitionField: part.Identity.V()}, nil, nil, part.Rows, part.Content.Size)
	if err != nil {
		t.Fatal(err)
	}
	lengths, values, nulls := map[int]int64{}, map[int]int64{}, map[int]int64{}
	for id, metric := range part.Columns().All() {
		lengths[int(id)], values[int(id)], nulls[int(id)] = metric.Bytes, metric.Values, metric.Nulls
	}
	data := df.ColumnSizes(lengths).ValueCounts(values).NullValueCounts(nulls).Build()
	entry := ice.NewManifestEntry(ice.EntryStatusADDED, nil, nil, nil, data)
	var manifest, list bytes.Buffer
	const snapshotID = int64(183)
	if meta.SnapshotByID(snapshotID) != nil {
		t.Fatal("fixture snapshot ID is already in use")
	}
	sequence := meta.LastSequenceNumber() + 1
	parent := meta.CurrentSnapshot().SnapshotID
	dir, _, ok := strings.Cut(loc, "/data/")
	if !ok {
		t.Fatalf("unexpected fixture data path %s", loc)
	}
	manifestPath := dir + "/metadata/added.avro"
	m, err := ice.WriteManifest(manifestPath, &manifest, 2, spec, meta.CurrentSchema(), snapshotID, []ice.ManifestEntry{entry})
	if err != nil {
		t.Fatal(err)
	}
	if err := ice.WriteManifestList(2, &list, snapshotID, &parent, &sequence, 0, []ice.ManifestFile{m}); err != nil {
		t.Fatal(err)
	}
	header, err := ocf.NewReader(bytes.NewReader(list.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	props := header.Metadata()
	match := string(props["format-version"]) == "2" && string(props["parent-snapshot-id"]) == strconv.FormatInt(parent, 10) &&
		string(props["snapshot-id"]) == strconv.FormatInt(snapshotID, 10) && string(props["sequence-number"]) == strconv.FormatInt(sequence, 10)
	if err := header.Close(); err != nil || !match {
		t.Fatalf("manifest list header did not bind the historical parent and child: %v", err)
	}
	files, err := ice.ReadManifestList(bytes.NewReader(list.Bytes()))
	if err != nil || len(files) != 1 {
		t.Fatalf("decoded manifest list: %v %v", files, err)
	}
	m = files[0]
	if m.FilePath() != manifestPath || m.Length() != int64(manifest.Len()) || m.PartitionSpecID() != int32(spec.ID()) ||
		m.SnapshotID() != snapshotID || m.AddedDataFiles() != 1 || m.ExistingDataFiles() != 0 || m.DeletedDataFiles() != 0 ||
		m.AddedRows() != 1 || m.SequenceNumber() != sequence || m.MinSequenceNumber() != sequence || m.ManifestContent() != ice.ManifestContentData {
		t.Fatal("manifest list lost its file or entry counts")
	}
	entries, err := ice.ReadManifest(m, bytes.NewReader(manifest.Bytes()), false)
	if err != nil || len(entries) != 1 {
		t.Fatalf("decoded manifest: %v %v", entries, err)
	}
	e := entries[0]
	if e.Status() != ice.EntryStatusADDED || e.SnapshotID() != snapshotID || e.DataSequenceNumber() != sequence ||
		e.FileSequenceNumber() == nil || *e.FileSequenceNumber() != sequence {
		t.Fatal("incorrect added-entry sequence or snapshot inheritance")
	}
	got := e.DataFile()
	if got.ContentType() != ice.EntryContentData || got.FileFormat() != ice.ParquetFile || got.FilePath() != loc ||
		got.Count() != 1 || got.FileSizeBytes() != part.Content.Size || len(got.Partition()) != 1 || got.Partition()[1000] != int64(2) ||
		!maps.Equal(got.ValueCounts(), map[int]int64{1: 1}) || !maps.Equal(got.NullValueCounts(), map[int]int64{1: 0}) ||
		!maps.Equal(got.ColumnSizes(), lengths) {
		t.Fatalf("data entry lost the historical survivor's physical description: %v", got)
	}
	r.checkReplacement(t, raw, meta, m, manifest.Bytes(), loc, parquet)
}
