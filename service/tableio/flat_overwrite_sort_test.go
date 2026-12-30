package tableio

import (
	"bytes"
	"crypto/sha256"
	"strings"
	"testing"

	ice "github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// TestOverwriteFileSort compares decoded Avro file descriptors, including an explicit unsorted ID versus absence.
// It runs the manifest reader and its overwrite checks without opening data files or claiming their rows are sorted.
func TestOverwriteFileSort(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	files := map[string][]byte{}
	tb, _ := closureTable(t, files, "items", model.TableID{1})
	raw := bytes.Replace(files[tb.Metadata.Location], []byte(`"sort-orders":[`), []byte(`"sort-orders":[{"order-id":3,
		"fields":[{"source-id":1,"transform":"identity","direction":"asc","null-order":"nulls-first"}]},`), 1)
	tb.Metadata.Size, tb.Metadata.Digest = int64(len(raw)), sha256.Sum256(raw)
	base, err := table.ParseMetadataBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	next, err := BuildOverwriteMetadata(ctx, OverwriteMetadataArgs{Scope: catalog.Scope{Account: "fixture", Container: "warehouse"},
		Table: tb.Immutable(), Parent: raw, ManifestList: strings.Replace(tb.Metadata.Location, "table.metadata.json", "snap-next.avro", 1),
		SnapshotID: 9, TimestampMS: 20})
	if err != nil {
		t.Fatal(err)
	}
	child, err := table.ParseMetadataBytes(next)
	if err != nil {
		t.Fatal(err)
	}
	const absent = -99 // Test encoding only; not a native sort order ID.
	check := func(g *overwriteGraph, status ice.ManifestEntryStatus, order int) error {
		t.Helper()
		snap, spec := g.meta.CurrentSnapshot(), g.meta.PartitionSpec()
		path, seq := "original.parquet", int64(1)
		if g.child && status == ice.EntryStatusADDED {
			path, seq = "replacement.parquet", snap.SequenceNumber
		}
		df, err := ice.NewDataFileBuilder(spec, ice.EntryContentData, path, ice.ParquetFile, nil, nil, nil, 1, 200)
		if err != nil {
			t.Fatal(err)
		}
		if order != absent {
			df.SortOrderID(order)
		}
		entry := ice.NewManifestEntry(status, &snap.SnapshotID, &seq, &seq, df.Build())
		var avro bytes.Buffer
		m, err := ice.WriteManifest("fixture.avro", &avro, 2, spec, g.meta.CurrentSchema(), snap.SnapshotID, []ice.ManifestEntry{entry})
		if err != nil {
			t.Fatal(err)
		}
		listed := ice.NewManifestBuilder(2, m.FilePath(), m.Length(), int32(spec.ID()), snap.SnapshotID).
			SequenceNumber(snap.SequenceNumber, seq).AddedFiles(m.AddedDataFiles()).AddedRows(m.AddedRows()).
			DeletedFiles(m.DeletedDataFiles()).DeletedRows(m.DeletedRows()).Build()
		d := declaredManifest{file: listed, spec: &spec, trace: g, orders: &fileOrders{meta: g.meta}, lastColumn: g.meta.LastColumnID()}
		d.origins = &snapshotOrigins{meta: g.meta, byID: map[int64]int64{snap.SnapshotID: snap.SequenceNumber}, conflict: (manifestWalk{trace: g}).sequenceConflict}
		return collectManifest(ctx, d, avro.Bytes(), map[string]bool{}, &snapshotFiles{})
	}
	tests := []struct {
		name                string
		old, removed, added int
		wantErrAt           string
	}{
		{"Success: old declared order retained, new order omitted", 3, 3, absent, ""},
		{"Success: explicit unsorted retained and newly declared", 0, 0, 0, ""},
		{"Success: absent retained and addition omitted", absent, absent, absent, ""},
		{"Error: tombstone loses original sort ID", 3, absent, absent, "tombstone"},
		{"Error: tombstone changes declared sort ID to explicitly unsorted", 3, 0, absent, "tombstone"},
		{"Error: tombstone changes absent to unsorted", absent, 0, absent, "tombstone"},
		{"Error: original names unregistered sort ID", 9, 9, absent, "original"},
		{"Error: original has negative sort ID", -1, -1, absent, "original"},
		{"Error: replacement claims a registered sort order", absent, absent, 3, "addition"},
	}
	for _, test := range tests {
		old := overwriteGraph{meta: base, room: 1, live: map[string]overwriteFile{}, descriptors: map[string]ice.DataFile{}}
		g := overwriteGraph{meta: child, child: true, room: 2, live: old.live, descriptors: old.descriptors}
		stage := ""
		if err = check(&old, ice.EntryStatusADDED, test.old); err != nil {
			stage = "original"
		} else if err = check(&g, ice.EntryStatusDELETED, test.removed); err != nil {
			stage = "tombstone"
		} else if err = check(&g, ice.EntryStatusADDED, test.added); err != nil {
			stage = "addition"
		}
		wantKind := pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT
		if test.wantErrAt == "original" {
			wantKind = pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA
		}
		if stage != test.wantErrAt || err != nil && errors.Details(err).GetKind() != wantKind {
			t.Errorf("%s: wrong overwrite result at %q: %v", test.name, stage, err)
		}
	}
}
