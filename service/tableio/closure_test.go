package tableio

import (
	"bytes"
	"crypto/sha256"
	"encoding/json/jsontext"
	"fmt"
	"io"
	"maps"
	"math"
	"slices"
	"strings"
	"testing"
	"testing/iotest"

	iceberg "github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
	"github.com/gostdlib/base/values/sizes"
)

// TestRewriteManifestSchema checks embedded field names and requires explicit schema zero independently
// of the manifest's separate schema-id header. All edits preserve the Avro metadata byte length.
func TestRewriteManifestSchema(t *testing.T) {
	t.Parallel()
	field := iceberg.NestedField{ID: 1, Name: "fieldX", Type: iceberg.Int64Type{}}
	spec := *iceberg.UnpartitionedSpec
	data, err := iceberg.NewDataFileBuilder(spec, iceberg.EntryContentData, "data.parquet", iceberg.ParquetFile, nil, nil, nil, 1, 200)
	if err != nil {
		t.Fatal(err)
	}
	entry := iceberg.NewManifestEntry(iceberg.EntryStatusADDED, new(int64(9)), nil, nil, data.Build())
	var body bytes.Buffer
	if _, err := iceberg.WriteManifest("m.avro", &body, 2, spec, iceberg.NewSchema(0, field), 9, []iceberg.ManifestEntry{entry}); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name, original, encoded, decoded string
		wantErr                          bool
	}{
		{"Success: explicit replacement character", "fieldX", `\ufffd`, "\uFFFD", false},
		{"Error: unpaired high surrogate is not a replacement character", "fieldX", `\ud800`, "\uFFFD", true},
		{"Error: unpaired low surrogate is not a replacement character", "fieldX", `\udfff`, "\uFFFD", true},
		{"Error: invalid UTF-8 byte is not a replacement character", "fieldX", "field\xff", "field\uFFFD", true},
		{"Error: separate header cannot supply missing embedded zero", `"schema-id":0`, `"extension":0`, "fieldX", true},
		{"Error: embedded ID alias cannot supply zero", `"schema-id":0`, `"SCHEMA-ID":0`, "fieldX", true},
	} {
		if len(test.original) != len(test.encoded) || bytes.Count(body.Bytes(), []byte(test.original)) != 1 {
			t.Fatalf("%s: expected one equal-length header edit", test.name)
		}
		raw := bytes.Replace(body.Bytes(), []byte(test.original), []byte(test.encoded), 1)
		field.Name = test.decoded
		err := rewriteManifestSchema(t.Context(), raw, iceberg.NewSchema(0, field))
		if (err != nil) != test.wantErr || test.wantErr && errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA {
			t.Errorf("%s: wrong schema decision: %v", test.name, err)
		}
	}
}

// TestManifestFileSequence checks entry origins and file introduction sequences independently of the data's logical
// age and confirms that a valid tombstone is not a live file.
func TestManifestFileSequence(t *testing.T) {
	t.Parallel()
	files := map[string][]byte{}
	tb, _ := closureTable(t, files, "items", model.TableID{1})
	raw := strings.NewReplacer(`"current-snapshot-id":7`, `"current-snapshot-id":9`,
		`"last-sequence-number":1`, `"last-sequence-number":4`,
		`"snapshots":[`, `"snapshots":[{"snapshot-id":7,"timestamp-ms":9,"sequence-number":3,"manifest-list":"older.avro"},`,
		`"snapshot-id":7,"timestamp-ms":10,"sequence-number":1`, `"snapshot-id":9,"timestamp-ms":10,"sequence-number":4`,
	).Replace(string(files[tb.Metadata.Location]))
	meta, err := table.ParseMetadataBytes([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	spec := *iceberg.UnpartitionedSpec
	schema := iceberg.NewSchema(1, iceberg.NestedField{ID: 1, Name: "id", Required: true, Type: iceberg.Int64Type{}})
	data, err := iceberg.NewDataFileBuilder(spec, iceberg.EntryContentData, "data.parquet", iceberg.ParquetFile, nil, nil, nil, 1, 200)
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name    string
		status  iceberg.ManifestEntryStatus
		origin  int64
		fileSeq *int64
		wantErr bool
	}{
		{"Success: rewrite keeps the retained file origin and older data", iceberg.EntryStatusEXISTING, 7, new(int64(3)), false},
		{"Success: rewrite preserves an expired file origin", iceberg.EntryStatusEXISTING, 8, new(int64(2)), false},
		{"Error: rewrite changes the retained origin's introduction sequence", iceberg.EntryStatusEXISTING, 7, new(int64(2)), true},
		{"Error: expired file origin claims a retained snapshot's introduction sequence", iceberg.EntryStatusEXISTING, 8, new(int64(3)), true},
		{"Success: newly added file inherits manifest sequence", iceberg.EntryStatusADDED, 9, nil, false},
		{"Success: newly added file explicitly names its introduction sequence", iceberg.EntryStatusADDED, 9, new(int64(4)), false},
		{"Error: newly added file claims an earlier introduction sequence", iceberg.EntryStatusADDED, 9, new(int64(3)), true},
		{"Error: another snapshot claims the addition", iceberg.EntryStatusADDED, 8, new(int64(4)), true},
		{"Success: deleted file retains its introduction sequence", iceberg.EntryStatusDELETED, 9, new(int64(3)), false},
		{"Error: another snapshot claims the deletion", iceberg.EntryStatusDELETED, 8, new(int64(3)), true},
		{"Error: deleted file cannot inherit introduction sequence", iceberg.EntryStatusDELETED, 9, nil, true},
		{"Error: deleted file introduced after its deletion manifest", iceberg.EntryStatusDELETED, 9, new(int64(5)), true},
		{"Error: existing file cannot inherit introduction sequence", iceberg.EntryStatusEXISTING, 8, nil, true},
		{"Error: existing file claims snapshot zero", iceberg.EntryStatusEXISTING, 0, new(int64(3)), true},
		{"Error: file predates its data", iceberg.EntryStatusEXISTING, 8, new(int64(1)), true},
		{"Error: file added after manifest was committed", iceberg.EntryStatusEXISTING, 8, new(int64(5)), true},
	} {
		id, seq := int64(9), int64(2)
		entry := iceberg.NewManifestEntry(test.status, &test.origin, &seq, test.fileSeq, data.Build())
		var avro bytes.Buffer
		m, err := iceberg.WriteManifest("m.avro", &avro, 2, spec, schema, id, []iceberg.ManifestEntry{entry})
		if err != nil {
			t.Fatal(test.name, err)
		}
		listed := iceberg.NewManifestBuilder(2, m.FilePath(), m.Length(), int32(spec.ID()), id).
			SequenceNumber(4, seq).ExistingFiles(m.ExistingDataFiles()).ExistingRows(m.ExistingRows()).
			AddedFiles(m.AddedDataFiles()).AddedRows(m.AddedRows()).DeletedFiles(m.DeletedDataFiles()).DeletedRows(m.DeletedRows()).Build()
		var list bytes.Buffer
		sequence := int64(4)
		if err := iceberg.WriteManifestList(2, &list, id, nil, &sequence, 0, []iceberg.ManifestFile{listed}); err != nil {
			t.Fatal(test.name, err)
		}
		files[meta.CurrentSnapshot().ManifestList], files[m.FilePath()] = list.Bytes(), avro.Bytes()
		read := func(_ context.Context, path string, _ int64) ([]byte, error) {
			body, ok := files[path]
			if !ok {
				t.Fatalf("%s: unexpected read %s", test.name, path)
			}
			return body, nil
		}
		out, err := walkSnapshotFiles(t.Context(), meta, id, read, manifestWalk{objects: 3, manifestReads: 2, manifestBytes: -1, bound: flatBound})
		if (err != nil) != test.wantErr || test.wantErr && errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA ||
			test.wantErr && (out.list != "" || len(out.data) != 0 || len(out.manifests) != 0) ||
			!test.wantErr && test.status != iceberg.EntryStatusDELETED && (len(out.data) != 1 || out.data[0].path != "data.parquet") ||
			test.status == iceberg.EntryStatusDELETED && len(out.data) != 0 {
			t.Fatalf("%s: got %v, %v", test.name, out.data, err)
		}
	}
}

// TestManifestExpiredOrigins checks claims from successive files after their adding snapshots have expired.
// In particular, an upgraded zero sequence can be shared by different origins but cannot later change for either.
func TestManifestExpiredOrigins(t *testing.T) {
	t.Parallel()
	files := map[string][]byte{}
	tb, _ := closureTable(t, files, "items", model.TableID{1})
	meta, err := table.ParseMetadataBytes(files[tb.Metadata.Location])
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name    string
		claims  [][2]int64
		wantErr bool
	}{
		{"Success: many files share one expired origin", [][2]int64{{5, 2}, {5, 2}}, false},
		{"Success: upgraded files share sequence zero", [][2]int64{{5, 0}, {6, 0}, {5, 0}}, false},
		{"Error: expired origin changes its positive sequence", [][2]int64{{5, 2}, {5, 3}}, true},
		{"Error: two expired origins claim one positive sequence", [][2]int64{{5, 2}, {6, 2}}, true},
		{"Error: upgraded origin changes its sequence after another file populated the index", [][2]int64{{5, 0}, {6, 2}, {5, 3}}, true},
		{"Error: retained origin changes sequence after an expired file", [][2]int64{{5, 2}, {7, 0}}, true},
	} {
		origins := snapshotOrigins{meta: meta, byID: make(map[int64]int64), conflict: manifestWalk{}.sequenceConflict}
		for i, claim := range test.claims {
			err := origins.claim(t.Context(), claim[0], claim[1])
			wantErr := test.wantErr && i == len(test.claims)-1
			if (err != nil) != wantErr || wantErr && errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA {
				t.Fatalf("%s: claim %v: %v", test.name, claim, err)
			}
		}
	}
}

// TestManifestColumnCounts checks optional metric field IDs, counts, column sizes, split starts and sort order IDs
// from real Avro entries without treating absent metrics as zero or using the declarations to infer sorted rows.
func TestManifestColumnCounts(t *testing.T) {
	t.Parallel()
	spec := *iceberg.UnpartitionedSpec
	schema := iceberg.NewSchema(1, iceberg.NestedField{ID: 1, Name: "reading", Type: iceberg.Float64Type{}})
	for _, test := range []struct {
		name                       string
		values, nulls, nans, sizes map[int]int64
		lower, upper               map[int][]byte
		offsets                    []int64
		order                      *int
		wantErr                    bool
	}{
		{name: "Success: NULL and NaN exhaust all positions", values: map[int]int64{1: 3}, nulls: map[int]int64{1: 1}, nans: map[int]int64{1: 2}},
		{name: "Success: optional total omitted", nulls: map[int]int64{1: 1}, nans: map[int]int64{1: 2}},
		{name: "Success: metric for a previously allocated field outside the selected schema", sizes: map[int]int64{2: 16}},
		{name: "Error: metric for a field above the table allocation watermark", sizes: map[int]int64{3: 16}, wantErr: true},
		{name: "Success: split starts within file", sizes: map[int]int64{1: 128}, offsets: []int64{0, 199}},
		{name: "Success: explicitly unsorted file", order: new(0)},
		{name: "Success: registered historical order", order: new(3)},
		{name: "Error: unregistered positive order", order: new(4), wantErr: true},
		{name: "Error: negative file sort order", order: new(-1), wantErr: true},
		{name: "Error: value count names field zero", values: map[int]int64{0: 1}, wantErr: true},
		{name: "Error: NULL count names a negative field", nulls: map[int]int64{-1: 0}, wantErr: true},
		{name: "Error: NaN count names a reserved field", nans: map[int]int64{iceberg.MaxStructFieldID + 1: 0}, wantErr: true},
		{name: "Error: column size names field zero", sizes: map[int]int64{0: 128}, wantErr: true},
		{name: "Error: lower bound names a negative field", lower: map[int][]byte{-1: make([]byte, 8)}, wantErr: true},
		{name: "Error: upper bound names a reserved field", upper: map[int][]byte{iceberg.MaxStructFieldID + 1: make([]byte, 8)}, wantErr: true},
		{name: "Error: negative column byte size", sizes: map[int]int64{1: -1}, wantErr: true},
		{name: "Error: column larger than declared file", sizes: map[int]int64{1: 201}, wantErr: true},
		{name: "Error: negative split start", offsets: []int64{-1, 4}, wantErr: true},
		{name: "Error: split starts at EOF", offsets: []int64{4, 200}, wantErr: true},
		{name: "Error: split starts out of order", offsets: []int64{8, 4}, wantErr: true},
		{name: "Error: negative value count", values: map[int]int64{1: -1}, wantErr: true},
		{name: "Error: negative NULL count without a total", nulls: map[int]int64{1: -1}, wantErr: true},
		{name: "Error: negative NaN count without a total", nans: map[int]int64{1: -1}, wantErr: true},
		{name: "Error: NULL count exceeds values", values: map[int]int64{1: 3}, nulls: map[int]int64{1: 4}, wantErr: true},
		{name: "Error: NaN count exceeds non-NULL positions", values: map[int]int64{1: 3}, nulls: map[int]int64{1: 2}, nans: map[int]int64{1: 2}, wantErr: true},
		{name: "Error: NULL plus NaN would overflow", values: map[int]int64{1: math.MaxInt64}, nulls: map[int]int64{1: math.MaxInt64}, nans: map[int]int64{1: 1}, wantErr: true},
	} {
		f, err := iceberg.NewDataFileBuilder(spec, iceberg.EntryContentData, "data.parquet", iceberg.ParquetFile, nil, nil, nil, 3, 200)
		if err != nil {
			t.Fatal(err)
		}
		if test.order != nil {
			f.SortOrderID(*test.order)
		}
		entry := iceberg.NewManifestEntry(iceberg.EntryStatusADDED, new(int64(9)), nil, nil,
			f.ValueCounts(test.values).NullValueCounts(test.nulls).NaNValueCounts(test.nans).ColumnSizes(test.sizes).
				LowerBoundValues(test.lower).UpperBoundValues(test.upper).SplitOffsets(test.offsets).Build())
		var body bytes.Buffer
		m, err := iceberg.WriteManifest("m.avro", &body, 2, spec, schema, 9, []iceberg.ManifestEntry{entry})
		if err != nil {
			t.Fatal(test.name, err)
		}
		listed := iceberg.NewManifestBuilder(2, m.FilePath(), m.Length(), 0, 9).SequenceNumber(1, 1).AddedFiles(1).AddedRows(3).Build()
		var out snapshotFiles
		d := declaredManifest{file: listed, spec: &spec, orders: &fileOrders{ids: map[int]bool{3: true}}, lastColumn: 2}
		err = collectManifest(t.Context(), d, body.Bytes(), map[string]bool{}, &out)
		if (err != nil) != test.wantErr || test.wantErr && (len(out.data) != 0 || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA) ||
			!test.wantErr && len(out.data) != 1 {
			t.Fatalf("%s: collected %v, error %v", test.name, out.data, err)
		}
	}
}

// TestManifestEqualityFields checks that delete-key declarations are not treated as ordinary Parquet data.
func TestManifestEqualityFields(t *testing.T) {
	t.Parallel()
	spec := *iceberg.UnpartitionedSpec
	schema := iceberg.NewSchema(1, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.Int64Type{}})
	tests := []struct {
		name    string
		ids     []int
		wantErr bool
	}{
		{"Success: no equality fields", nil, false},
		{"Error: data file declares equality fields", []int{1}, true},
	}
	for _, test := range tests {
		f, err := iceberg.NewDataFileBuilder(spec, iceberg.EntryContentData, "data.parquet", iceberg.ParquetFile, nil, nil, nil, 1, 200)
		if err != nil {
			t.Fatal(err)
		}
		if test.ids != nil {
			f.EqualityFieldIDs(test.ids)
		}
		entry := iceberg.NewManifestEntry(iceberg.EntryStatusADDED, new(int64(9)), nil, nil, f.Build())
		var body bytes.Buffer
		m, err := iceberg.WriteManifest("m.avro", &body, 2, spec, schema, 9, []iceberg.ManifestEntry{entry})
		if err != nil {
			t.Fatal(test.name, err)
		}
		listed := iceberg.NewManifestBuilder(2, m.FilePath(), m.Length(), 0, 9).SequenceNumber(1, 1).AddedFiles(1).AddedRows(1).Build()
		var out snapshotFiles
		err = collectManifest(t.Context(), declaredManifest{file: listed, spec: &spec}, body.Bytes(), map[string]bool{}, &out)
		if (err != nil) != test.wantErr || test.wantErr && (len(out.data) != 0 || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION) ||
			!test.wantErr && len(out.data) != 1 {
			t.Fatalf("%s: collected %v, error %v", test.name, out.data, err)
		}
	}
}

// TestManifestFileBudget checks that a manifest cannot grow the live inventory past its listed ADDED count,
// even when its declared row total covers both entries.
func TestManifestFileBudget(t *testing.T) {
	t.Parallel()
	spec := *iceberg.UnpartitionedSpec
	schema := iceberg.NewSchema(1, iceberg.NestedField{ID: 1, Name: "id", Required: true, Type: iceberg.Int64Type{}})
	var entries []iceberg.ManifestEntry
	for _, path := range []string{"first.parquet", "extra.parquet"} {
		f, err := iceberg.NewDataFileBuilder(spec, iceberg.EntryContentData, path, iceberg.ParquetFile, nil, nil, nil, 1, 200)
		if err != nil {
			t.Fatal(err)
		}
		entries = append(entries, iceberg.NewManifestEntry(iceberg.EntryStatusADDED, new(int64(9)), nil, nil, f.Build()))
	}
	var body bytes.Buffer
	m, err := iceberg.WriteManifest("m.avro", &body, 2, spec, schema, 9, entries)
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name    string
		count   int32
		wantErr bool
	}{
		{"Success: both files declared", 2, false},
		{"Error: second file exceeds its status count", 1, true},
	} {
		listed := iceberg.NewManifestBuilder(2, m.FilePath(), m.Length(), 0, 9).
			SequenceNumber(1, 1).AddedFiles(test.count).AddedRows(2).Build()
		var out snapshotFiles
		seen := map[string]bool{}
		err := collectManifest(t.Context(), declaredManifest{file: listed, spec: &spec}, body.Bytes(), seen, &out)
		if (err != nil) != test.wantErr || test.wantErr && errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA ||
			len(out.data) != int(test.count) || !seen["first.parquet"] || seen["extra.parquet"] == test.wantErr {
			t.Fatalf("%s: collected %v, error %v", test.name, out.data, err)
		}
	}
}

// TestDataTotals checks that a byte-only summary accepts the full unsigned range without wrapping live file sizes.
func TestDataTotals(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		sizes   []int64
		total   string
		wantErr bool
	}{
		{"Success: byte total needs no file or row totals", []int64{4, 8}, "12", false},
		{"Success: live sizes exactly exhaust the largest byte total", []int64{math.MaxInt64, math.MaxInt64, 1}, "18446744073709551615", false},
		{"Error: last file exceeds the largest byte total by one", []int64{math.MaxInt64, math.MaxInt64, 2}, "18446744073709551615", true},
		{"Error: live sizes would wrap an unsigned sum to zero", []int64{math.MaxInt64, math.MaxInt64, 2}, "0", true},
		{"Error: malformed byte total on an empty inventory", nil, "-1", true},
	}
	for _, test := range tests {
		var files []parquetRef
		for _, size := range test.sizes {
			files = append(files, parquetRef{size: size})
		}
		err := checkDataTotals(t.Context(), map[string]string{"total-files-size": test.total}, files)
		if (err != nil) != test.wantErr || test.wantErr && errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA {
			t.Fatalf("%s: %v", test.name, err)
		}
	}
}

// countedBody records whether the resolver touched or closed its underlying fixture body.
type countedBody struct {
	io.ReadCloser
	read    bool
	endRead context.CancelFunc
	closes  int
	fail    error
	cancel  context.CancelFunc
}

// delayedReader returns a finite number of empty reads before delegating to its source.
type delayedReader struct {
	io.Reader
	empty int
}

// Read consumes one scheduled empty read or forwards to the source.
func (r *delayedReader) Read(p []byte) (int, error) {
	if r.empty == 0 {
		return r.Reader.Read(p)
	}
	r.empty--
	return 0, nil
}

// TestClosureBody checks that the verifier bounds actual consumption for discarded leaves as well as retained
// metadata. Oversized retained objects with known lengths are refused before opening. A length or stalled-body
// refusal hands off no bytes or reference and still observes Close errors when a body was opened. A typed-nil
// body is not an empty object. Cancellation during a valid read takes precedence over short EOF, and cancellation
// during a successful Close invalidates the observation.
func TestClosureBody(t *testing.T) {
	t.Parallel()
	const loc = "az://warehouse/tables/ns/item/data/fixture"
	const data = "abcdef"
	for _, test := range []struct {
		name       string
		size       int64
		keep, open bool
	}{
		{"Error: retained object one byte over limit needs no GET", flatLimit + 1, true, false},
		{"Error: retained object at limit needs a GET", flatLimit, true, true},
		{"Error: streamed leaf above retention limit needs a GET", flatLimit + 1, false, true},
	} {
		opened := false
		refusal := errors.New("GET refused")
		get := func(context.Context, string) (blob.Object, error) {
			opened = true
			return blob.Object{Body: (*countedBody)(nil)}, refusal
		}
		got, out, err := readObject(t.Context(), &closureReader{get: get}, loc, test.keep, test.size)
		if got != (model.ObjectRef{}) || out != nil || opened != test.open || test.open && err != refusal ||
			!test.open && errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED {
			t.Fatalf("%s: opened=%t, ref=%v, data=%v, err=%v", test.name, opened, got, out, err)
		}
	}
	getEmpty := func(context.Context, string) (blob.Object, error) {
		return blob.Object{Ref: model.ObjectRef{Location: loc}, Body: (*countedBody)(nil)}, nil
	}
	if ref, out, err := readObject(t.Context(), &closureReader{get: getEmpty}, loc, true, 0); ref != (model.ObjectRef{}) ||
		out != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA {
		t.Fatalf("typed-nil body confirmed an empty object or lost corruption: %v, %v, %v", ref, out, err)
	}
	closeErr := errors.New("fixture close failure")
	tests := []struct {
		name        string
		size        int64
		keep        bool
		empty, left int
		closeFault  bool
		wantErr     bool
		cancelAt    string
	}{
		{"Success: final bytes with EOF", 6, true, 0, 0, false, false, ""},
		{"Success: leaf resumes without retaining bytes", 6, false, 99, 0, false, false, ""},
		{"Error: long leaf stops after one extra byte", 2, false, 0, 3, false, true, ""},
		{"Error: short leaf and close failure", 7, false, 0, 0, true, true, ""},
		{"Error: no progress without reading payload", 6, false, 100, 6, false, true, ""},
		{"Error: cancellation during close drops verified metadata", 6, true, 0, 0, false, true, "close"},
		{"Error: canceled short EOF does not diagnose corrupt metadata", 7, true, 0, 0, false, true, "read"},
	}
	for _, test := range tests {
		r := strings.NewReader(data)
		var src io.Reader = r
		if test.keep {
			src = iotest.DataErrReader(src)
		}
		body := &countedBody{ReadCloser: io.NopCloser(&delayedReader{Reader: src, empty: test.empty})}
		if test.closeFault {
			body.fail = closeErr
		}
		ref := model.ObjectRef{Location: loc, Size: test.size, Digest: sha256.Sum256([]byte(data))}
		get := func(context.Context, string) (blob.Object, error) { return blob.Object{Ref: ref, Body: body}, nil }
		ctx, cancel := context.WithCancel(t.Context())
		if test.cancelAt == "close" {
			body.cancel = cancel
		} else if test.cancelAt == "read" {
			body.endRead = cancel
		}
		got, out, err := readObject(ctx, &closureReader{get: get}, loc, test.keep, test.size)
		cancel()
		if (err != nil) != test.wantErr || r.Len() != test.left || body.closes != 1 ||
			test.wantErr && (got != (model.ObjectRef{}) || out != nil) || !test.wantErr && got != ref ||
			test.keep && !test.wantErr && string(out) != data || !test.keep && out != nil || test.cancelAt != "" && err != context.Canceled ||
			test.closeFault && (!errors.Is(err, closeErr) || !errors.Is(err, io.ErrUnexpectedEOF)) ||
			test.empty == 100 && !errors.Is(err, io.ErrNoProgress) {
			t.Fatalf("%s: ref %v, output %q, remaining %d, closes %d, err %v", test.name, got, out, r.Len(), body.closes, err)
		}
	}
}

// TestClosureRetainedBytes checks that draining a streamed leaf and another manifest cannot overwrite earlier metadata.
func TestClosureRetainedBytes(t *testing.T) {
	t.Parallel()
	const loc = "az://warehouse/tables/ns/item/data/"
	reader := closureReader{get: func(_ context.Context, name string) (blob.Object, error) {
		data := strings.TrimPrefix(name, loc)
		return blob.Object{Ref: model.ObjectRef{Location: name, Size: int64(len(data)), Digest: sha256.Sum256([]byte(data))},
			Body: io.NopCloser(strings.NewReader(data))}, nil
	}}
	var kept [][]byte
	for _, file := range []string{"root", "leaf", "next"} {
		keep := file != "leaf"
		_, out, err := readObject(t.Context(), &reader, loc+file, keep, 4)
		if err != nil || !keep && out != nil {
			t.Fatal(file, out, err)
		}
		if keep {
			kept = append(kept, out)
		}
	}
	if string(kept[0]) != "root" || string(kept[1]) != "next" {
		t.Fatal("later reads changed retained metadata", kept)
	}
}

// BenchmarkClosureLeafReads drains 64 small verified-body stand-ins per resolution, excluding Blob I/O and decoding.
func BenchmarkClosureLeafReads(b *testing.B) {
	const loc = "az://warehouse/tables/ns/item/data/fixture"
	data := make([]byte, sizes.KiB)
	ref := model.ObjectRef{Location: loc, Size: int64(len(data)), Digest: sha256.Sum256(data)}
	get := func(context.Context, string) (blob.Object, error) {
		return blob.Object{Ref: ref, Body: io.NopCloser(bytes.NewReader(data))}, nil
	}
	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		reader := closureReader{get: get}
		for range 64 {
			got, out, err := readObject(ctx, &reader, loc, false, ref.Size)
			if got != ref || out != nil || err != nil {
				b.Fatal("failed to drain leaf", err)
			}
		}
	}
}

// Read marks the attempt, forwards to the fixture and applies any scheduled read cancellation.
func (b *countedBody) Read(p []byte) (int, error) {
	b.read = true
	n, err := b.ReadCloser.Read(p)
	if b.endRead != nil {
		b.endRead()
	}
	return n, err
}

// Close forwards once per call and applies any scheduled cancellation and cleanup failure.
func (b *countedBody) Close() error {
	b.closes++
	if b.cancel != nil {
		b.cancel()
	}
	return errors.Join(b.ReadCloser.Close(), b.fail)
}

// countedStore wraps real fixture responses, retaining every opened body for inspection after resolution.
type countedStore struct {
	indexStore
	fail   string
	cause  error
	bodies []*countedBody
}

// Get returns an observable body, optionally refusing Close for the named object.
func (s *countedStore) Get(ctx context.Context, loc string) (blob.Object, error) {
	obj, err := s.indexStore.Get(ctx, loc)
	if obj.Body != nil {
		b := &countedBody{ReadCloser: obj.Body}
		if loc == s.fail {
			b.fail = s.cause
		}
		obj.Body = b
		s.bodies = append(s.bodies, b)
	}
	return obj, err
}

// TestClosureBudget proves one budget is shared across selected tables but not across calls. A refused object
// is never read, every opened body is closed, and a simultaneous cleanup failure is not lost.
func TestClosureBudget(t *testing.T) {
	t.Parallel()
	files := map[string][]byte{}
	a, ao := closureTable(t, files, "a", model.TableID{1})
	b, bo := closureTable(t, files, "b", model.TableID{2})
	snap := model.CatalogSnapshot{ID: model.SnapshotID{1}, Tables: map[model.TableName]model.ImTable{
		a.Name: a.Immutable(), b.Name: b.Immutable(),
	}}
	args := catalog.ClosureArgs{Snapshot: snap.Immutable(), Tables: immutable.NewSlice([]model.TableID{a.ID, b.ID})}
	total := ao[0].Ref.Size + ao[1].Ref.Size + bo[0].Ref.Size + bo[1].Ref.Size
	tests := []struct {
		name           string
		reads          int
		bytes          int64
		opened, unread int
		closeErr       bool
		wantErr        bool
	}{
		{"Success: exact aggregate read and byte limits", 4, total, 4, 0, false, false},
		{"Error: two selected roots cannot fit one GET", 1, total, 0, 0, false, true},
		{"Error: metadata roots alone exceed aggregate bytes", 4, a.Metadata.Size + b.Metadata.Size - 1, 0, 0, false, true},
		{"Error: first list body cannot spend the second metadata root's bytes", 4, total - bo[0].Ref.Size - 1, 2, 1, false, true},
		{"Error: first list cannot spend the second metadata root's GET", 2, total, 1, 0, false, true},
		{"Error: no GET for the last list", 3, total, 3, 0, false, true},
		{"Error: last list one byte too large", 4, total - 1, 4, 1, false, true},
		{"Error: refused last list also fails to close", 4, total - 1, 4, 1, true, true},
	}
	for _, test := range tests {
		var reads []string
		store := &countedStore{indexStore: indexStore{files: files, reads: &reads}}
		if test.closeErr {
			store.fail, store.cause = bo[0].Ref.Location, errors.New("fixture close fault")
		}
		res, err := NewClosureResolver(t.Context(), store, catalog.Scope{Account: "fixture", Container: "warehouse"},
			WithClosureBudget(test.reads, test.bytes))
		if err != nil {
			t.Fatal(err)
		}
		for range 2 {
			store.bodies, reads = nil, nil
			got, err := res.Resolve(t.Context(), args)
			if (err != nil) != test.wantErr || len(reads) != test.opened || len(store.bodies) != test.opened ||
				test.wantErr && (got.Len() != 0 || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED) ||
				!test.wantErr && got.Len() != 4 || test.closeErr && !errors.Is(err, store.cause) {
				t.Fatalf("%s: %d GETs, %d objects, %v", test.name, len(reads), got.Len(), err)
			}
			for i, body := range store.bodies {
				if body.closes != 1 || body.read != (i < test.opened-test.unread) {
					t.Fatalf("%s: body %d read=%v, closed %d times", test.name, i, body.read, body.closes)
				}
			}
		}
	}
}

// TestClosureRootSize checks the size and managed location of later metadata and index roots before any GET.
// At the exact limit the resolver still has to read and verify the referenced bytes.
func TestClosureRootSize(t *testing.T) {
	t.Parallel()
	files := map[string][]byte{}
	a, _ := closureTable(t, files, "a", model.TableID{1})
	b, _ := closureTable(t, files, "b", model.TableID{2})
	tests := []struct {
		name     string
		size     int64
		index    bool
		options  []ClosureOption
		reads    int
		want     pb.ErrorKind
		location string
	}{
		{"Error: second metadata root exceeds ceiling without aggregate budget", flatLimit + 1, false, nil, 0,
			pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED, ""},
		{"Error: second index fits aggregate budget but exceeds ceiling", flatLimit + 1, true,
			[]ClosureOption{WithClosureBudget(8, 2*flatLimit)}, 0, pb.ErrorKind_ERROR_KIND_INDEX_UNAVAILABLE, ""},
		{"Error: three GETs reserved for two table roots and the later index", 0, true,
			[]ClosureOption{WithClosureBudget(3, 2*flatLimit)}, 1, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED, ""},
		{"Error: first table cannot spend bytes declared for later index", flatLimit, true,
			[]ClosureOption{WithClosureBudget(8, a.Metadata.Size+b.Metadata.Size+flatLimit)}, 2, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED, ""},
		{"Error: second metadata root at ceiling is read and disagrees with catalog size", flatLimit, false, nil, 3,
			pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA, ""},
		{"Error: second table uses metadata as its index manifest", 0, true, nil, 0,
			pb.ErrorKind_ERROR_KIND_INDEX_UNAVAILABLE, b.Metadata.Location},
	}
	for _, test := range tests {
		target := b
		if test.index {
			loc := strings.TrimSuffix(target.Metadata.Location, "metadata/table.metadata.json") + "indexes/key/manifest.pb"
			if test.location != "" {
				loc = test.location
			}
			target.Indexes = []model.IndexRef{{ConstraintID: "key", Manifest: model.ObjectRef{Location: loc, Size: test.size}}}
		} else {
			target.Metadata.Size = test.size
		}
		snap := model.CatalogSnapshot{ID: model.SnapshotID{1}, Tables: map[model.TableName]model.ImTable{
			a.Name: a.Immutable(), target.Name: target.Immutable(),
		}}
		var visits []string
		store := indexStore{files: files, reads: &visits}
		res, err := NewClosureResolver(t.Context(), store, catalog.Scope{Account: "fixture", Container: "warehouse"}, test.options...)
		if err != nil {
			t.Fatal(err)
		}
		got, err := res.Resolve(t.Context(), catalog.ClosureArgs{Snapshot: snap.Immutable(), Tables: immutable.NewSlice([]model.TableID{a.ID, b.ID})})
		if got.Len() != 0 || len(visits) != test.reads || errors.Details(err).GetKind() != test.want {
			t.Fatalf("%s: opened %v, got %d objects, err %v", test.name, visits, got.Len(), err)
		}
	}
}

// TestClosureDataScope checks the live inventory before spending a GET on a new file. A shared file must still
// declare the size verified for the earlier snapshot and the same manifest row count. A shared manifest must
// retain its verified size before any manifest in the later list is read.
func TestClosureDataScope(t *testing.T) {
	t.Parallel()
	files := map[string][]byte{}
	tb, objects := closureTable(t, files, "items", model.TableID{1})
	list := objects[0].Ref.Location
	dir := strings.TrimSuffix(list, "metadata/snap-7.avro")
	manifest := dir + "metadata/files.avro"
	first, second := dir+"data/a.parquet", dir+"data/b.parquet"
	files[first], files[second] = []byte("a"), []byte("b")
	spec := *iceberg.UnpartitionedSpec
	schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "id", Required: true, Type: iceberg.Int64Type{}})
	oldList, oldManifest := dir+"metadata/snap-6.avro", dir+"metadata/old.avro"
	raw := bytes.Replace(files[tb.Metadata.Location], []byte(`"snapshots":[`), fmt.Appendf(nil,
		`"snapshots":[{"snapshot-id":6,"timestamp-ms":9,"sequence-number":0,"manifest-list":%q},`, oldList), 1)
	files[tb.Metadata.Location] = raw
	tb.Metadata.Size, tb.Metadata.Digest = int64(len(raw)), sha256.Sum256(raw)
	write := func(id, seq, minimum int64, path, list string, entries []iceberg.ManifestEntry) iceberg.ManifestFile {
		t.Helper()
		var m, l bytes.Buffer
		w, err := iceberg.WriteManifest(path, &m, 2, spec, schema, id, entries)
		if err != nil {
			t.Fatal(err)
		}
		desc := iceberg.NewManifestBuilder(2, path, w.Length(), 0, id).SequenceNumber(seq, minimum).
			AddedFiles(w.AddedDataFiles()).AddedRows(w.AddedRows()).ExistingFiles(w.ExistingDataFiles()).ExistingRows(w.ExistingRows()).Build()
		if err := iceberg.WriteManifestList(2, &l, id, nil, &seq, 0, []iceberg.ManifestFile{desc}); err != nil {
			t.Fatal(err)
		}
		files[list], files[path] = l.Bytes(), m.Bytes()
		return desc
	}
	file := func(path string, size, rows int64) iceberg.DataFile {
		t.Helper()
		f, err := iceberg.NewDataFileBuilder(spec, iceberg.EntryContentData, path, iceberg.ParquetFile, nil, nil, nil, rows, size)
		if err != nil {
			t.Fatal(err)
		}
		return f.Build()
	}
	write(6, 0, 0, oldManifest, oldList, []iceberg.ManifestEntry{iceberg.NewManifestEntry(iceberg.EntryStatusADDED, new(int64(6)), nil, nil, file(second, 1, 1))})
	for _, test := range []struct {
		name, last string
		size, rows int64
		wantErr    bool
	}{
		{"Success: shared file retains its length and row count", second, 1, 1, false},
		{"Error: later path belongs to another table", strings.Replace(second, "/items/", "/other/", 1), 1, 1, true},
		{"Error: shared file declares a different length", second, 2, 1, true},
		{"Error: same-length shared file declares a different row count", second, 1, 2, true},
	} {
		write(7, 1, 0, manifest, list, []iceberg.ManifestEntry{
			iceberg.NewManifestEntry(iceberg.EntryStatusADDED, new(int64(7)), nil, nil, file(first, 1, 1)),
			iceberg.NewManifestEntry(iceberg.EntryStatusEXISTING, new(int64(6)), new(int64(0)), new(int64(0)), file(test.last, test.size, test.rows)),
		})
		var visits []string
		reader := closureReader{get: indexStore{files: files, reads: &visits}.Get}
		got, err := tableObjects(t.Context(), &reader, catalog.Scope{Account: "fixture", Container: "warehouse"}, tb.Immutable(), 7)
		want := []string{tb.Metadata.Location, oldList, oldManifest, second, list, manifest}
		if !test.wantErr {
			want = append(want, first)
		}
		if (err != nil) != test.wantErr || !slices.Equal(visits, want) || !test.wantErr && len(got) != 7 ||
			test.wantErr && (got != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA) {
			t.Fatalf("%s: visited %v, returned %d objects, err %v", test.name, visits, len(got), err)
		}
	}
	fresh := write(7, 1, 1, manifest, list, []iceberg.ManifestEntry{
		iceberg.NewManifestEntry(iceberg.EntryStatusADDED, new(int64(7)), nil, nil, file(first, 1, 1)),
	})
	for _, extra := range []int64{0, 1} {
		var l bytes.Buffer
		shared := iceberg.NewManifestBuilder(2, oldManifest, int64(len(files[oldManifest]))+extra, 0, 6).
			SequenceNumber(0, 0).AddedFiles(1).AddedRows(1).Build()
		if err := iceberg.WriteManifestList(2, &l, 7, nil, new(int64(1)), 0, []iceberg.ManifestFile{fresh, shared}); err != nil {
			t.Fatal(err)
		}
		files[list] = l.Bytes()
		var visits []string
		reader := closureReader{get: indexStore{files: files, reads: &visits}.Get}
		got, err := tableObjects(t.Context(), &reader, catalog.Scope{Account: "fixture", Container: "warehouse"}, tb.Immutable(), 7)
		want := []string{tb.Metadata.Location, oldList, oldManifest, second, list}
		if extra == 0 {
			want = append(want, manifest, oldManifest, first)
			if err != nil || len(got) != 7 {
				t.Fatalf("valid shared manifest: %d objects, %v", len(got), err)
			}
		} else if got != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA {
			t.Fatalf("conflicting shared manifest length: %d objects, %v", len(got), err)
		}
		if !slices.Equal(visits, want) {
			t.Fatalf("shared manifest length delta %d: visited %v, want %v", extra, visits, want)
		}
	}
	other := dir + "metadata/other.avro"
	files[other] = files[oldManifest]
	copyDesc := iceberg.NewManifestBuilder(2, other, int64(len(files[other])), 0, 6).
		SequenceNumber(0, 0).AddedFiles(1).AddedRows(1).Build()
	var l bytes.Buffer
	if err := iceberg.WriteManifestList(2, &l, 7, nil, new(int64(1)), 0, []iceberg.ManifestFile{fresh, copyDesc}); err != nil {
		t.Fatal(err)
	}
	files[list] = l.Bytes()
	for _, limit := range []int{6, 8} {
		var visits []string
		reader := closureReader{get: indexStore{files: files, reads: &visits}.Get}
		got, err := tableObjects(t.Context(), &reader, catalog.Scope{Account: "fixture", Container: "warehouse"}, tb.Immutable(), limit)
		want := []string{tb.Metadata.Location, oldList, oldManifest, second, list}
		if limit == 8 {
			want = append(want, manifest, other, first)
			if len(got) != 8 || err != nil {
				t.Fatalf("exact union: %d objects, %v", len(got), err)
			}
		} else if got != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED {
			t.Fatalf("oversized manifest union: %d objects, %v", len(got), err)
		}
		if !slices.Equal(visits, want) {
			t.Fatalf("union limit %d: visited %v, want %v", limit, visits, want)
		}
	}
}

// TestClosureOriginHistory checks expired adding snapshots across two retained lists of one table. A conflict in
// the later declaration must not trigger a second manifest GET or return the first snapshot's partial inventory.
func TestClosureOriginHistory(t *testing.T) {
	t.Parallel()
	files := map[string][]byte{}
	tb, objects := closureTable(t, files, "origins", model.TableID{1})
	current := objects[0].Ref.Location
	dir := strings.TrimSuffix(current, "metadata/snap-7.avro")
	old, manifest, data := dir+"metadata/snap-6.avro", dir+"metadata/files.avro", dir+"data/a.parquet"
	raw := strings.NewReplacer(`"last-sequence-number":1`, `"last-sequence-number":4`,
		`"sequence-number":1`, `"sequence-number":4`, `"snapshots":[`, fmt.Sprintf(
			`"snapshots":[{"snapshot-id":6,"timestamp-ms":9,"sequence-number":3,"manifest-list":%q},`, old)).Replace(string(files[tb.Metadata.Location]))
	files[tb.Metadata.Location] = []byte(raw)
	tb.Metadata.Size, tb.Metadata.Digest = int64(len(raw)), sha256.Sum256([]byte(raw))
	spec := *iceberg.UnpartitionedSpec
	schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "id", Required: true, Type: iceberg.Int64Type{}})
	f, err := iceberg.NewDataFileBuilder(spec, iceberg.EntryContentData, data, iceberg.ParquetFile, nil, nil, nil, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	var body bytes.Buffer
	_, err = iceberg.WriteManifest(manifest, &body, 2, spec, schema, 5, []iceberg.ManifestEntry{
		iceberg.NewManifestEntry(iceberg.EntryStatusADDED, new(int64(5)), nil, nil, f.Build())})
	if err != nil {
		t.Fatal(err)
	}
	files[manifest], files[data] = body.Bytes(), []byte("a")
	other := dir + "metadata/other.avro"
	files[other] = body.Bytes()
	list := func(path, listed string, snap, seq, origin, added int64) {
		t.Helper()
		m := iceberg.NewManifestBuilder(2, listed, int64(body.Len()), 0, origin).SequenceNumber(added, added).AddedFiles(1).AddedRows(1).Build()
		var buf bytes.Buffer
		if err := iceberg.WriteManifestList(2, &buf, snap, nil, &seq, 0, []iceberg.ManifestFile{m}); err != nil {
			t.Fatal(err)
		}
		files[path] = buf.Bytes()
	}
	list(old, manifest, 6, 3, 5, 1)
	for _, test := range []struct {
		name          string
		origin, added int64
		wantErr       bool
	}{
		{"Success: both lists agree", 5, 1, false},
		{"Error: expired snapshot changes sequence", 5, 2, true},
		{"Error: another expired snapshot claims the same sequence", 4, 1, true},
	} {
		listed := manifest
		if test.wantErr {
			listed = other
		}
		list(current, listed, 7, 4, test.origin, test.added)
		var visits []string
		reader := closureReader{get: indexStore{files: files, reads: &visits}.Get}
		got, err := tableObjects(t.Context(), &reader, catalog.Scope{Account: "fixture", Container: "warehouse"}, tb.Immutable(), 6)
		want := []string{tb.Metadata.Location, old, manifest, data, current}
		if !test.wantErr {
			want = append(want, manifest)
		}
		if !slices.Equal(visits, want) || (err != nil) != test.wantErr || !test.wantErr && len(got) != 5 ||
			test.wantErr && (got != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA) {
			t.Fatalf("%s: visited %v, returned %d objects, err %v", test.name, visits, len(got), err)
		}
	}
}

// TestClosureManifestBudget checks the limits and declared manifest identities and partition specs before any manifest
// GET. A valid list at the exact boundary must still consult storage rather than trust the list. An out-of-scope
// historical list must be refused without spending a GET on an earlier snapshot.
func TestClosureManifestBudget(t *testing.T) {
	t.Parallel()
	files := map[string][]byte{}
	tb, objects := closureTable(t, files, "manifests", model.TableID{1})
	list := objects[0].Ref.Location
	dir := strings.TrimSuffix(list, "snap-7.avro")
	for _, test := range []struct {
		name        string
		reads       int
		second, cut int64
		want        []string
		path        string
		spec        int32
		kind        pb.ErrorKind
	}{
		{"Error: one byte short for both manifests", 4, 100, 1, []string{tb.Metadata.Location, list}, "second.avro", 0, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{"Error: one GET short for both manifests", 3, 100, 0, []string{tb.Metadata.Location, list}, "second.avro", 0, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{"Error: second manifest exceeds retention ceiling", 4, flatLimit + 1, 0, []string{tb.Metadata.Location, list}, "second.avro", 0, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{"Error: exact fit still checks first missing manifest", 4, flatLimit, 0, []string{tb.Metadata.Location, list, dir + "first.avro"}, "second.avro", 0, 0},
		{"Error: repeated second path before first GET", 4, 100, 0, []string{tb.Metadata.Location, list}, "first.avro", 0, pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA},
		{"Error: second path is metadata rather than a manifest", 4, 100, 0, []string{tb.Metadata.Location, list}, "table.metadata.json", 0, pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA},
		{"Error: second spec missing before first GET", 4, 100, 0, []string{tb.Metadata.Location, list}, "second.avro", 7, pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA},
	} {
		manifests := []iceberg.ManifestFile{
			iceberg.NewManifestBuilder(2, dir+"first.avro", 100, 0, 7).SequenceNumber(1, 1).Build(),
			iceberg.NewManifestBuilder(2, dir+test.path, test.second, test.spec, 7).SequenceNumber(1, 1).Build(),
		}
		var body bytes.Buffer
		if err := iceberg.WriteManifestList(2, &body, 7, nil, new(int64(1)), 0, manifests); err != nil {
			t.Fatal(err)
		}
		files[list] = body.Bytes()
		budget := tb.Metadata.Size + int64(body.Len()) + 100 + test.second - test.cut
		var visits []string
		reader := closureReader{get: indexStore{files: files, reads: &visits}.Get, left: &closureOptions{reads: test.reads, bytes: budget}}
		scope := catalog.Scope{Account: "fixture", Container: "warehouse"}
		got, err := tableObjects(t.Context(), &reader, scope, tb.Immutable(), 4)
		if got != nil || err == nil || !slices.Equal(visits, test.want) ||
			test.kind != 0 && errors.Details(err).GetKind() != test.kind {
			t.Fatalf("%s: opened %v, got %v, err %v", test.name, visits, got, err)
		}
	}
	raw, ok := bytes.CutSuffix(files[tb.Metadata.Location], []byte(`]}`))
	if !ok {
		t.Fatal("expected snapshots at the end of fixture metadata")
	}
	old := fmt.Sprintf(`{"snapshot-id":6,"timestamp-ms":9,"sequence-number":0,"manifest-list":%q}`, dir+"snap-6.avro")
	raw = append(raw, `,`+old+`]}`...)
	files[tb.Metadata.Location] = raw
	tb.Metadata.Size, tb.Metadata.Digest = int64(len(raw)), sha256.Sum256(raw)
	var first bytes.Buffer
	m := iceberg.NewManifestBuilder(2, dir+"first.avro", 100, 0, 7).SequenceNumber(1, 1).Build()
	if err := iceberg.WriteManifestList(2, &first, 7, nil, new(int64(1)), 0, []iceberg.ManifestFile{m}); err != nil {
		t.Fatal(err)
	}
	files[list] = first.Bytes()
	scope := catalog.Scope{Account: "fixture", Container: "warehouse"}
	for _, test := range []struct {
		name, second string
		limit        int
		want         []string
		missing      bool
	}{
		{"Error: distinct lists alone exceed remaining object capacity", dir + "snap-6.avro", 2, []string{tb.Metadata.Location}, false},
		{"Error: shared list fits but its declared manifest does not", list, 2, []string{tb.Metadata.Location, list}, false},
		{"Error: first manifest would consume the second list's slot", dir + "snap-6.avro", 3, []string{tb.Metadata.Location, list}, false},
		{"Error: shared list reserves one slot so missing manifest is read", list, 3, []string{tb.Metadata.Location, list, dir + "first.avro"}, true},
	} {
		data := bytes.Replace(raw, []byte(dir+"snap-6.avro"), []byte(test.second), 1)
		selected := tb
		selected.Metadata.Size, selected.Metadata.Digest = int64(len(data)), sha256.Sum256(data)
		files[tb.Metadata.Location] = data
		var visits []string
		reader := closureReader{get: indexStore{files: files, reads: &visits}.Get}
		got, err := tableObjects(t.Context(), &reader, scope, selected.Immutable(), test.limit)
		if got != nil || err == nil || !slices.Equal(visits, test.want) ||
			!test.missing && errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED {
			t.Fatalf("%s: opened %v, got %v, err %v", test.name, visits, got, err)
		}
	}
	files[tb.Metadata.Location] = raw
	for _, test := range []struct {
		reads int
		want  []string
	}{
		{2, []string{tb.Metadata.Location}},
		{3, []string{tb.Metadata.Location, list}},
	} {
		var visits []string
		reader := closureReader{get: indexStore{files: files, reads: &visits}.Get, left: &closureOptions{reads: test.reads, bytes: flatLimit}}
		got, err := tableObjects(t.Context(), &reader, catalog.Scope{Account: "fixture", Container: "warehouse"}, tb.Immutable(), 4)
		if got != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED || !slices.Equal(visits, test.want) {
			t.Fatalf("%d GETs across two snapshots: opened %v, got %v, err %v", test.reads, visits, got, err)
		}
	}
	raw = bytes.Replace(raw, []byte(dir+"snap-6.avro"), []byte("az://warehouse/outside/snap-6.avro"), 1)
	files[tb.Metadata.Location] = raw
	tb.Metadata.Size, tb.Metadata.Digest = int64(len(raw)), sha256.Sum256(raw)
	var visits []string
	reader := closureReader{get: indexStore{files: files, reads: &visits}.Get}
	got, err := tableObjects(t.Context(), &reader, catalog.Scope{Account: "fixture", Container: "warehouse"}, tb.Immutable(), 4)
	if got != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA || !slices.Equal(visits, []string{tb.Metadata.Location}) {
		t.Fatalf("out-of-scope historical list: opened %v, got %v, err %v", visits, got, err)
	}
}

// closureTable writes one v2 metadata object and an empty native manifest list into the fixture's Blob store.
func closureTable(t testing.TB, files map[string][]byte, name string, id model.TableID) (model.Table, []catalog.ClosureObject) {
	t.Helper()
	dir := "az://warehouse/tables/ns/" + name + "/attempts/" + strings.Repeat("a", 64) + "/1/metadata/"
	list, root := dir+"snap-7.avro", dir+"table.metadata.json"
	seq := int64(1)
	var avro bytes.Buffer
	if err := iceberg.WriteManifestList(2, &avro, 7, nil, &seq, 0, nil); err != nil {
		t.Fatal(err)
	}
	files[list] = avro.Bytes()
	files[root] = fmt.Appendf(nil, `{"format-version":2,"table-uuid":%q,"location":%q,"last-sequence-number":1,
		"last-updated-ms":10,"last-column-id":1,"schemas":[{"type":"struct","schema-id":0,"fields":[{"id":1,
		"name":"id","required":true,"type":"long"}]}],"current-schema-id":0,"partition-specs":[{"spec-id":0,"fields":[]}],
		"default-spec-id":0,"last-partition-id":999,"sort-orders":[{"order-id":0,"fields":[]}],"default-sort-order-id":0,
		"current-snapshot-id":7,"snapshots":[{"snapshot-id":7,"timestamp-ms":10,"sequence-number":1,"manifest-list":%q}]}`,
		id.String(), dir, list)
	ref := func(loc string) model.ObjectRef {
		return model.ObjectRef{Location: loc, Digest: sha256.Sum256(files[loc]), Size: int64(len(files[loc]))}
	}
	return model.Table{Name: model.NewTableName("ns", name), ID: id, Metadata: ref(root)}, []catalog.ClosureObject{
		{Role: catalog.RoleIcebergManifestList, Ref: ref(list)}, {Role: catalog.RoleIcebergMetadata, Ref: ref(root)},
	}
}

// TestFlatScanSchemaWidth checks that the flat scan enforces its width before projecting an unsupported type
// or opening a manifest. Describing the same schema does not inherit the scan's width restriction.
func TestFlatScanSchemaWidth(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		width   int
		wantErr bool
	}{
		{"Success: 64 fields in an empty table", 64, false},
		{"Error: 65 fields exceed scan capacity before rewrite type selection", 65, true},
	}
	for _, test := range tests {
		files := map[string][]byte{}
		tb, _ := closureTable(t, files, "items", model.TableID{1})
		raw := string(files[tb.Metadata.Location])
		var extra strings.Builder
		for i := 2; i <= test.width; i++ {
			typ := "long"
			if i == 65 {
				typ = "decimal(9, 2)"
			}
			fmt.Fprintf(&extra, `,{"id":%d,"name":"col%d","required":false,"type":%q}`, i, i, typ)
		}
		raw = strings.Replace(raw, `"type":"long"}`, `"type":"long"}`+extra.String(), 1)
		raw = strings.Replace(raw, `"last-column-id":1`, fmt.Sprintf(`"last-column-id":%d`, test.width), 1)
		data := []byte(raw)
		tb.Metadata.Size, tb.Metadata.Digest = int64(len(data)), sha256.Sum256(data)
		files[tb.Metadata.Location] = data
		described, err := decodeSchema(t.Context(), data, tb.ID)
		if err != nil || described.NumFields() != test.width {
			t.Fatalf("%s: described %d fields: %v", test.name, described.NumFields(), err)
		}
		var reads int
		read := func(_ context.Context, loc string, _ catalog.ObjectRole, _ int64) ([]byte, error) {
			reads++
			return files[loc], nil
		}
		got, err := readFlatSnapshot(t.Context(), flatSelection{id: tb.ID, root: tb.Metadata, read: read})
		if test.wantErr {
			if errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED || got.Batch.Wire() != nil || reads != 1 {
				t.Fatalf("%s: reads %d, err %v", test.name, reads, err)
			}
		} else if err != nil || got.Schema.NumFields() != test.width || reads != 2 {
			t.Fatalf("%s: fields %d, reads %d, err %v", test.name, got.Schema.NumFields(), reads, err)
		}
	}
}

// TestColumnWatermark checks one authentic v2 metadata shape through schema projection, full scan and closure
// resolution. Historical fields and partition specs still count toward their separate allocation watermarks;
// a historical spec can reference a column absent from the current schema.
func TestColumnWatermark(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		last      int
		part      int64
		partField string
		wantErr   bool
	}{
		{"Success: watermarks equal the retained maxima", 8, 1003, `"field-id":1003,`, false},
		{"Success: retired allocations leave gaps", 12, 1011, `"field-id":1003,`, false},
		{"Success: largest user column watermark", iceberg.MaxStructFieldID, 1003, `"field-id":1003,`, false},
		{"Error: column watermark misses historical list element", 7, 1003, `"field-id":1003,`, true},
		{"Error: column watermark enters metadata range", iceberg.MaxStructFieldID + 1, 1003, `"field-id":1003,`, true},
		{"Error: watermark misses non-default partition field", 8, 1002, `"field-id":1003,`, true},
		{"Error: v2 metadata omitted historical partition field ID", 8, 1003, ``, true},
		{"Error: zero historical partition field ID synthesized without watermark change", 8, 1003, `"field-id":0,`, true},
		{"Error: negative historical partition field ID", 8, 1003, `"field-id":-1,`, true},
		{"Error: final duplicate ID zero cannot become an allocation", 8, 1003, `"field-id":1003,"field-id":0,`, true},
		{"Error: case variant cannot hide a synthesized historical ID", 8, 1003, `"FIELD-ID":1004,`, true},
		{"Error: partition watermark exceeds int32", 8, 2147483648, `"field-id":1003,`, true},
	}
	for _, test := range tests {
		files := map[string][]byte{}
		tb, _ := closureTable(t, files, "history", model.TableID{1})
		loc := tb.Metadata.Location
		raw := bytes.Replace(files[loc], []byte(`"last-column-id":1`), fmt.Appendf(nil, `"last-column-id":%d`, test.last), 1)
		const history = `{"type":"struct","schema-id":1,"fields":[{"id":2,"name":"gone","required":false,` +
			`"type":{"type":"list","element-id":8,"element-required":false,"element":"int"}},{"id":3,"name":"old_id","required":false,"type":"long"}]}`
		raw = bytes.Replace(raw, []byte(`],"current-schema-id":0`), []byte(`,`+history+`],"current-schema-id":0`), 1)
		const specs = `"partition-specs":[{"spec-id":0,"fields":[]}`
		raw = bytes.Replace(raw, []byte(specs), []byte(specs+`,{"spec-id":1,"fields":[{`+test.partField+
			`"source-id":3,"name":"old_id","transform":"identity"}]}`), 1)
		raw = bytes.Replace(raw, []byte(`"last-partition-id":999`), fmt.Appendf(nil, `"last-partition-id":%d`, test.part), 1)
		checkWatermarkReads(t, test.name, files, tb, raw, test.wantErr)
	}
}

// TestSequenceWatermark refuses negative allocations and ambiguous retained snapshot identities before native I/O.
func TestSequenceWatermark(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name, ceiling, history string
	}{
		{"Error: negative last sequence without snapshots", "-2", `"snapshots":[]}`},
		{"Error: null snapshot registry is not an empty history", "0", `"snapshots":null}`},
		{"Error: null last sequence is not an observed zero", "null", `"snapshots":[]}`},
		{"Error: absent last sequence is not an observed zero", "", `"snapshots":[]}`},
		{"Error: negative sequence of a retained snapshot", "1", `"current-snapshot-id":7,"snapshots":[` +
			`{"snapshot-id":6,"timestamp-ms":9,"sequence-number":-2,"manifest-list":"m6"},`},
		{"Error: historical allocation repeats the current positive sequence", "1", `"current-snapshot-id":7,"snapshots":[` +
			`{"snapshot-id":6,"timestamp-ms":9,"sequence-number":1,"manifest-list":"m6"},`},
		{"Error: side-history snapshot exceeds the allocation watermark", "1", `"current-snapshot-id":7,"snapshots":[` +
			`{"snapshot-id":6,"timestamp-ms":9,"sequence-number":2,"manifest-list":"m6"},`},
		{"Error: missing historical sequence is not an explicit upgraded zero", "1", `"current-snapshot-id":7,"snapshots":[` +
			`{"snapshot-id":6,"timestamp-ms":9,"manifest-list":"m6"},`},
		{"Error: null historical sequence is not an explicit upgraded zero", "1", `"current-snapshot-id":7,"snapshots":[` +
			`{"snapshot-id":6,"timestamp-ms":9,"sequence-number":null,"manifest-list":"m6"},`},
		{"Error: missing historical time is not the Unix epoch", "1", `"current-snapshot-id":7,"snapshots":[` +
			`{"snapshot-id":6,"sequence-number":0,"manifest-list":"m6"},`},
		{"Error: null historical time is not the Unix epoch", "1", `"current-snapshot-id":7,"snapshots":[` +
			`{"snapshot-id":6,"timestamp-ms":null,"sequence-number":0,"manifest-list":"m6"},`},
		{"Error: retained snapshot has no manifest list", "1", `"current-snapshot-id":7,"snapshots":[` +
			`{"snapshot-id":6,"timestamp-ms":9,"sequence-number":0},`},
		{"Error: retained snapshot has an empty manifest list location", "1", `"current-snapshot-id":7,"snapshots":[` +
			`{"snapshot-id":6,"timestamp-ms":9,"sequence-number":0,"manifest-list":""},`},
		{"Error: missing historical identity is not snapshot zero", "1", `"current-snapshot-id":7,"snapshots":[` +
			`{"timestamp-ms":9,"sequence-number":0,"manifest-list":"m6"},`},
		{"Error: null historical identity is not snapshot zero", "1", `"current-snapshot-id":7,"snapshots":[` +
			`{"snapshot-id":null,"timestamp-ms":9,"sequence-number":0,"manifest-list":"m6"},`},
		{"Error: snapshot ID reused across distinct sequences", "1", `"current-snapshot-id":7,"snapshots":[` +
			`{"snapshot-id":7,"timestamp-ms":9,"sequence-number":0,"manifest-list":"m6"},`},
	} {
		files := map[string][]byte{}
		tb, _ := closureTable(t, files, "history", model.TableID{1})
		var watermark []byte
		if test.ceiling != "" {
			watermark = []byte(`"last-sequence-number":` + test.ceiling + `,`)
		}
		raw := bytes.Replace(files[tb.Metadata.Location], []byte(`"last-sequence-number":1,`), watermark, 1)
		prefix, suffix, ok := bytes.Cut(raw, []byte(`"current-snapshot-id":7,"snapshots":[`))
		if !ok {
			t.Fatal("fixture missing snapshot list")
		}
		raw = append(bytes.Clone(prefix), test.history...)
		if test.ceiling == "1" {
			raw = append(raw, suffix...)
		}
		checkWatermarkReads(t, test.name, files, tb, raw, true)
	}
}

// TestSnapshotParents checks retained edges without requiring expired ancestors to remain in metadata.
func TestSnapshotParents(t *testing.T) {
	t.Parallel()
	const head = `"snapshot-id":7,"timestamp-ms":10`
	const list = `"snapshots":[`
	const self = `{"snapshot-id":6,"parent-snapshot-id":6,"timestamp-ms":9,"sequence-number":0,"manifest-list":"m6"},`
	const pair = `{"snapshot-id":6,"parent-snapshot-id":5,"timestamp-ms":9,"sequence-number":0,"manifest-list":"m6"},` +
		`{"snapshot-id":5,"parent-snapshot-id":6,"timestamp-ms":8,"sequence-number":0,"manifest-list":"m5"},`
	const reversed = `{"snapshot-id":6,"parent-snapshot-id":7,"timestamp-ms":9,"sequence-number":0,"manifest-list":"m6"},`
	for _, test := range []struct {
		name, from, to string
		wantErr        bool
	}{
		{"Success: current snapshot's parent expired", head, head + `,"parent-snapshot-id":5`, false},
		{"Error: zero is not an expired parent identity", head, head + `,"parent-snapshot-id":0`, true},
		{"Error: negative is not an expired parent identity", head, head + `,"parent-snapshot-id":-1`, true},
		{"Error: unselected snapshot has zero identity", list, list + `{"snapshot-id":0,"timestamp-ms":9,"sequence-number":0,"manifest-list":"m0"},`, true},
		{"Error: unselected snapshot has negative creation time", list, list + `{"snapshot-id":6,"timestamp-ms":-1,"sequence-number":0,"manifest-list":"m6"},`, true},
		{"Error: unselected snapshot is its own parent", list, list + self, true},
		{"Error: two unselected sequence-zero snapshots parent each other", list, list + pair, true},
		{"Error: retained parent was allocated after its child", list, list + reversed, true},
	} {
		files := map[string][]byte{}
		tb, _ := closureTable(t, files, "ancestry", model.TableID{1})
		raw := bytes.Replace(files[tb.Metadata.Location], []byte(test.from), []byte(test.to), 1)
		if !test.wantErr {
			parent, seq := int64(5), int64(1)
			var avro bytes.Buffer
			if err := iceberg.WriteManifestList(2, &avro, 7, &parent, &seq, 0, nil); err != nil {
				t.Fatal(err)
			}
			files[strings.TrimSuffix(tb.Metadata.Location, "table.metadata.json")+"snap-7.avro"] = avro.Bytes()
		}
		checkWatermarkReads(t, test.name, files, tb, raw, test.wantErr)
	}
}

// BenchmarkMetadataGrammar measures the shared grammar walk, including an opaque extension that need not be copied.
func BenchmarkMetadataGrammar(b *testing.B) {
	raw := []byte(`{"vendor":{"opaque":"` + strings.Repeat("x", 128*sizes.KiB) + `"},"properties":{"k":"v"}}`)
	b.ReportAllocs()
	b.SetBytes(int64(len(raw)))
	for b.Loop() {
		if err := checkMetadataJSON(b.Context(), raw, "root"); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkDecodeSchema measures a full v2 schema projection with a large unrelated extension alongside the registries.
func BenchmarkDecodeSchema(b *testing.B) {
	files := map[string][]byte{}
	tb, _ := closureTable(b, files, "describe", model.TableID{1})
	raw := bytes.Replace(files[tb.Metadata.Location], []byte(`"format-version":`),
		[]byte(`"vendor":"`+strings.Repeat("x", 128*sizes.KiB)+`","format-version":`), 1)
	b.ReportAllocs()
	b.SetBytes(int64(len(raw)))
	for b.Loop() {
		if s, err := decodeSchema(b.Context(), raw, tb.ID); err != nil || s.NumFields() != 1 {
			b.Fatalf("decoded %d fields: %v", s.NumFields(), err)
		}
	}
}

// TestMetadataPropertyCancellation checks that a flat property bag does not drain later members after cancellation.
func TestMetadataPropertyCancellation(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	tail := strings.NewReader(`"last":"unread"}`)
	input := io.MultiReader(strings.NewReader(`{"first":"1",`), cancelingChunk{strings.NewReader(`"second":"2",`), cancel}, tail)
	err := metadataNames(ctx, jsontext.NewDecoder(input), "properties")
	if !errors.Is(err, context.Canceled) || tail.Len() != len(`"last":"unread"}`) {
		t.Fatalf("flat property scan: err %v, %d tail bytes left", err, tail.Len())
	}
}

// cancelingChunk ends the caller's context as its first bytes reach the decoder.
type cancelingChunk struct {
	io.Reader
	cancel context.CancelFunc
}

// Read delegates to the chunk and signals cancellation before returning the bytes.
func (c cancelingChunk) Read(p []byte) (int, error) {
	n, err := c.Reader.Read(p)
	c.cancel()
	return n, err
}

// TestMetadataGrammar checks document boundaries and Unicode even inside otherwise uninterpreted extension values.
func TestMetadataGrammar(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name, input string
		wantErr     bool
	}{
		{"Success: extension values are not structural declarations", `{"vendor":{"id":1,"id":2}} `, false},
		{"Error: unpaired surrogate inside an extension array", `{"vendor":[{"x":"\ud800"}]}`, true},
		{"Error: incomplete extension array", `{"vendor":[1`, true},
		{"Error: second document after a complete object", `{} []`, true},
		{"Error: a sequence is an integer, not a quoted digit", `{"snapshots":[{"sequence-number":"1"}]}`, true},
	} {
		if err := checkMetadataJSON(t.Context(), []byte(test.input), "root"); (err != nil) != test.wantErr {
			t.Errorf("%s: %v", test.name, err)
		}
	}
}

// TestWatermarkSpelling checks structural spellings, explicit selectors, metadata history, properties and allocations.
func TestWatermarkSpelling(t *testing.T) {
	t.Parallel()
	const empty = `"partition-specs":[{"spec-id":0,"fields":[]}]`
	const alt = `"PARTITION-SPECS":[{"spec-id":0,"fields":[{"source-id":1,"name":"id","transform":"identity"}]}]`
	const first = `"schemas":[`
	const history = `{"type":"struct","schema-id":1,"fields":[{"id":2,"name":"old","required":false,"type":{"type":"list","element-id":9,"ELEMENT-ID":1,"element-required":false,"element":"int"}}]}`
	const list = `{"type":"struct","schema-id":1,"fields":[{"id":2,"name":"old","required":false,"type":{"type":"list","element-id":3,"element-required":false,"element":"int"}}]}`
	const mapping = `{"type":"struct","schema-id":1,"fields":[{"id":2,"name":"old","required":false,"type":{"type":"map","key-id":3,"key":"string","value-id":4,"value":"int","value-required":false}}]}`
	const part = `{"source-id":1,"field-id":998,"name":"a","transform":"identity"}`
	const other = `{"source-id":1,"field-id":999,"name":"b","transform":"bucket[4]"}`
	const head = `"current-snapshot-id":7`
	const mainRef = `"refs":{"main":{"snapshot-id":7,"type":"branch"},`
	const tag = `{"snapshot-id":7,"type":"tag"}`
	const orders = `"sort-orders":[{"order-id":0,"fields":[]}`
	const sorted = `{"order-id":1,"fields":[{"source-id":1,"transform":"identity","direction":"asc","null-order":"nulls-last"}]}`
	tests := []struct {
		name, old, new string
		wantErr        bool
	}{
		{"Error: differently spelled registry cannot supply a synthesized field", empty, alt, true},
		{"Error: null fields cannot declare an unpartitioned spec", empty, `"partition-specs":[{"spec-id":0,"fields":null}]`, true},
		{"Error: missing fields cannot declare an unpartitioned spec", empty, `"partition-specs":[{"spec-id":0}]`, true},
		{"Error: null fields cannot declare an unsorted order", orders, `"sort-orders":[{"order-id":0,"fields":null}`, true},
		{"Error: missing fields cannot declare an unsorted order", orders, `"sort-orders":[{"order-id":0}`, true},
		{"Error: null encryption key registry", head, `"encryption-keys":null,` + head, true},
		{"Success: explicitly empty encryption key registry", head, `"encryption-keys":[],` + head, false},
		{"Success: explicitly empty logs", head, `"metadata-log":[],"snapshot-log":[],` + head, false},
		{"Error: null metadata history", head, `"metadata-log":null,` + head, true},
		{"Error: an empty previous metadata location cannot name a file", head,
			`"metadata-log":[{"timestamp-ms":1,"metadata-file":""}],` + head, true},
		{"Success: a previous file is an audit link, not a closure object", head,
			`"metadata-log":[{"timestamp-ms":1,"metadata-file":"absent.metadata.json"}],` + head, false},
		{"Success: previous metadata timestamp at the epoch", head,
			`"metadata-log":[{"timestamp-ms":0,"metadata-file":"old.json"}],` + head, false},
		{"Error: missing previous metadata timestamp is not the epoch", head,
			`"metadata-log":[{"metadata-file":"old.json"}],` + head, true},
		{"Error: null previous metadata timestamp is not the epoch", head,
			`"metadata-log":[{"timestamp-ms":null,"metadata-file":"old.json"}],` + head, true},
		{"Error: null snapshot history", head, `"snapshot-log":null,` + head, true},
		{"Error: null snapshot refs cannot stand for an absent registry", head, `"refs":null,` + head, true},
		{"Error: null named reference is not a snapshot ref object", head, mainRef + `"keep":null},` + head, true},
		{"Success: explicitly empty statistics registries", head, head + `,"statistics":[],"partition-statistics":[]`, false},
		{"Error: null table statistics registry", head, head + `,"statistics":null`, true},
		{"Error: null partition statistics registry", head, head + `,"partition-statistics":null`, true},
		{"Success: explicitly empty schema identifier list", `"schema-id":0,"fields"`, `"schema-id":0,"identifier-field-ids":[],"fields"`, false},
		{"Error: null schema identifier list", `"schema-id":0,"fields"`, `"schema-id":0,"identifier-field-ids":null,"fields"`, true},
		{"Success: partition spec extension is not a partition field declaration", empty,
			`"partition-specs":[{"spec-id":0,"NAME":"vendor label","fields":[]}]`, false},
		{"Error: differently spelled fields member in partition spec", empty,
			`"partition-specs":[{"spec-id":0,"fields":[],"FIELDS":[]}]`, true},
		{"Error: exact registry decoy precedes decoder alias", empty, empty + `,` + alt, true},
		{"Error: column watermark changed by decoder alias", `"last-column-id":1`, `"last-column-id":0,"LAST-COLUMN-ID":1`, true},
		{"Error: partition watermark changed by decoder alias", `"last-partition-id":999`, `"last-partition-id":1001,"LAST-PARTITION-ID":999`, true},
		{"Error: negative watermark with no partition fields", `"last-partition-id":999`, `"last-partition-id":-1`, true},
		{"Success: largest partition watermark with no live fields", `"last-partition-id":999`, `"last-partition-id":2147483647`, false},
		{"Error: partition watermark outside signed int32", `"last-partition-id":999`, `"last-partition-id":2147483648`, true},
		{"Error: null watermark hidden by alias zero", `"last-partition-id":999`, `"last-partition-id":null,"LAST-PARTITION-ID":0`, true},
		{"Error: schemas replaced by later alias", first, `"schemas":[], "SCHEMAS":[`, true},
		{"Error: different ID spelling replaces stored column", `"id":1,`, `"id":9,"Id":1,`, true},
		{"Error: duplicate exact field ID", `"id":1,`, `"id":9,"id":1,`, true},
		{"Error: duplicate field extension", `"id":1,`, `"extra":1,"extra":2,"id":1,`, true},
		{"Success: case-sensitive field extensions", `"id":1,`, `"extra":1,"EXTRA":2,"id":1,`, false},
		{"Success: schema-level field name is only an extension", `"schema-id":0,"fields"`, `"NAME":"fixture","schema-id":0,"fields"`, false},
		{"Success: field-level element is not a list element declaration", `"id":1,`, `"element":{"ID":"vendor data"},"id":1,`, false},
		{"Error: lone field ID alias", `"id":1,`, `"Id":1,`, true},
		{"Error: alias selects current schema", `"current-schema-id":0`, `"CURRENT-SCHEMA-ID":0`, true},
		{"Error: missing schema selector cannot select schema zero", `"current-schema-id":0,`, ``, true},
		{"Success: explicit false declares an optional field", `"required":true`, `"required":false`, false},
		{"Error: absent requiredness cannot declare an optional field", `"required":true,`, ``, true},
		{"Error: null requiredness cannot declare an optional field", `"required":true`, `"required":null`, true},
		{"Error: an unselected schema cannot omit field requiredness", `"last-column-id":1,` + first,
			`"last-column-id":3,` + first + strings.Replace(list, `"required":false,`, ``, 1) + `,`, true},
		{"Success: retained list permits optional elements", `"last-column-id":1,` + first, `"last-column-id":3,` + first + list + `,`, false},
		{"Error: historical schema ID names two field definitions", `"last-column-id":1,` + first,
			`"last-column-id":3,` + first + list + `,` + strings.Replace(list, `"old"`, `"other"`, 1) + `,`, true},
		{"Error: retained list cannot omit element requiredness", `"last-column-id":1,` + first,
			`"last-column-id":3,` + first + strings.Replace(list, `"element-required":false,`, ``, 1) + `,`, true},
		{"Error: retained list cannot use null element requiredness", `"last-column-id":1,` + first,
			`"last-column-id":3,` + first + strings.Replace(list, `"element-required":false`, `"element-required":null`, 1) + `,`, true},
		{"Success: retained map permits optional values", `"last-column-id":1,` + first, `"last-column-id":4,` + first + mapping + `,`, false},
		{"Error: retained map cannot omit value requiredness", `"last-column-id":1,` + first,
			`"last-column-id":4,` + first + strings.Replace(mapping, `,"value-required":false`, ``, 1) + `,`, true},
		{"Error: retained map cannot use null value requiredness", `"last-column-id":1,` + first,
			`"last-column-id":4,` + first + strings.Replace(mapping, `"value-required":false`, `"value-required":null`, 1) + `,`, true},
		{"Error: null spec selector cannot select spec zero", `"default-spec-id":0`, `"default-spec-id":null`, true},
		{"Success: another unpartitioned spec has a distinct historical ID", empty,
			`"partition-specs":[{"spec-id":0,"fields":[]},{"spec-id":2,"fields":[]}]`, false},
		{"Error: inactive partition spec ID is repeated", empty,
			`"partition-specs":[{"spec-id":0,"fields":[]},{"spec-id":2,"fields":[]},{"spec-id":2,"fields":[]}]`, true},
		{"Error: inactive partition spec ID is negative", empty,
			`"partition-specs":[{"spec-id":0,"fields":[]},{"spec-id":-1,"fields":[]}]`, true},
		{"Error: missing sort selector cannot select unsorted", `"default-sort-order-id":0,`, ``, true},
		{"Error: alias selects default partition spec", `"default-spec-id":0`, `"DEFAULT-SPEC-ID":0`, true},
		{"Success: inactive sort order", orders, orders + `,` + sorted, false},
		{"Error: positive historical order with no sort fields", orders, orders + `,{"order-id":3,"fields":[]}`, true},
		{"Error: absent historical sort direction cannot mean ascending", orders,
			orders + `,` + strings.Replace(sorted, `"direction":"asc",`, ``, 1), true},
		{"Error: absent historical null order cannot mean nulls first", orders,
			orders + `,` + strings.Replace(sorted, `,"null-order":"nulls-last"`, ``, 1), true},
		{"Error: v2 sort field stores a v3 source list instead of its scalar source", orders,
			orders + `,` + strings.Replace(sorted, `"source-id":1`, `"source-ids":[1]`, 1), true},
		{"Error: historical sort source above column allocation", orders,
			orders + `,` + strings.Replace(sorted, `"source-id":1`, `"source-id":2`, 1), true},
		{"Error: missing order identity cannot synthesize unsorted", orders, `"sort-orders":[{"fields":[]}`, true},
		{"Error: null order identity cannot synthesize unsorted", orders, `"sort-orders":[{"order-id":null,"fields":[]}`, true},
		{"Error: one retained order repeated in place of another", orders, `"sort-orders":[` + sorted + `,` + sorted, true},
		{"Error: inactive sort order ID reused with opposite direction", orders,
			orders + `,` + sorted + `,` + strings.Replace(sorted, `"asc"`, `"desc"`, 1), true},
		{"Error: unrepresentable inactive sort order ID", orders,
			orders + `,` + strings.Replace(sorted, `"order-id":1`, `"order-id":2147483648`, 1), true},
		{"Error: alias renames projected field", `"name":"id"`, `"name":"id","NAME":"different"`, true},
		{"Error: invalid UTF-8 cannot become a replacement character in a field name", `"name":"id"`, "\"name\":\"i\xffd\"", true},
		{"Error: an unpaired surrogate is not a field name character", `"name":"id"`, `"name":"i\ud800d"`, true},
		{"Success: explicit replacement character in a field name", `"name":"id"`, `"name":"i\ufffdd"`, false},
		{"Error: alias changes table identity", `"table-uuid":`, `"table-uuid":"99000000-0000-0000-0000-000000000000","TABLE-UUID":`, true},
		{"Error: alias selects different snapshot", `"current-snapshot-id":7`, `"current-snapshot-id":8,"CURRENT-SNAPSHOT-ID":7`, true},
		{"Error: alias replaces snapshot manifest list", `"manifest-list":`, `"manifest-list":"az://warehouse/wrong","MANIFEST-LIST":`, true},
		{"Error: v2 snapshot declares both a list and embedded manifests", `"manifest-list":`, `"manifests":["other.avro"],"manifest-list":`, true},
		{"Error: empty embedded manifests are still declared", `"manifest-list":`, `"manifests":[],"manifest-list":`, true},
		{"Error: v2 table cannot declare a null row allocation watermark", head, `"next-row-id":null,` + head, true},
		{"Error: v2 table cannot hide a row allocation watermark under a case alias", head, `"NEXT-ROW-ID":null,` + head, true},
		{"Error: v2 snapshot declares v3 row lineage", `"manifest-list":`, `"first-row-id":0,"added-rows":3,"manifest-list":`, true},
		{"Error: null added rows still declares v3 snapshot lineage", `"manifest-list":`, `"added-rows":null,"manifest-list":`, true},
		{"Error: v2 snapshot declares a manifest-list encryption key", `"manifest-list":`, `"key-id":"list-key","manifest-list":`, true},
		{"Error: v2 snapshot declares an explicitly null encryption key", `"manifest-list":`, `"key-id":null,"manifest-list":`, true},
		{"Success: row lineage names inside an extension are not declarations", head, `"extension":{"next-row-id":0,"added-rows":3},` + head, false},
		{"Error: alias hides retained snapshot list", `"snapshots":[`, `"snapshots":[],"SNAPSHOTS":[`, true},
		{"Error: alias overrides snapshot identity", `"snapshots":[{"snapshot-id":7`, `"snapshots":[{"snapshot-id":8,"SNAPSHOT-ID":7`, true},
		{"Error: snapshot carries two definitions of one extension", `"manifest-list":`, `"extra":1,"extra":2,"manifest-list":`, true},
		{"Success: ref names preserve case", head, mainRef + `"keep":` + tag + `,"KEEP":` + tag + `},` + head, false},
		{"Error: repeated exact ref name conceals retention", head, mainRef + `"keep":` + tag + `,"keep":` + tag + `},` + head, true},
		{"Error: ref snapshot ID alias replaces selection", head, mainRef + `"keep":{"snapshot-id":8,"SNAPSHOT-ID":7,"type":"tag"}},` + head, true},
		{"Error: duplicate tag extension", head, mainRef + `"keep":{"extra":1,"extra":2,"snapshot-id":7,"type":"tag"}},` + head, true},
		{"Error: duplicate ref age replaces retention policy", head, mainRef + `"keep":{"snapshot-id":7,"type":"tag","max-ref-age-ms":90,"max-ref-age-ms":1}},` + head, true},
		{"Error: alias overrides statistics registry", first, `"statistics":[],"STATISTICS":[],` + first, true},
		{"Success: summary keys are case-sensitive", `"manifest-list":`, `"summary":{"operation":"append","name":"lower","NAME":"upper"},"manifest-list":`, false},
		{"Error: inventory counts alone do not declare an overwrite", `"manifest-list":`, `"summary":{"total-data-files":"1"},"manifest-list":`, true},
		{"Error: an operation alias cannot declare the stored operation", `"manifest-list":`, `"summary":{"Operation":"append"},"manifest-list":`, true},
		{"Error: unknown operation cannot declare a snapshot summary", `"manifest-list":`, `"summary":{"operation":"merge"},"manifest-list":`, true},
		{"Error: repeated summary total conceals a file count", `"manifest-list":`, `"summary":{"operation":"append","total-data-files":"7","total-data-files":"0"},"manifest-list":`, true},
		{"Error: list element ID alias in retained schema", `"last-column-id":1,` + first, `"last-column-id":2,` + first + history + `,`, true},
		{"Error: zero historical list element", `"last-column-id":1,` + first, `"last-column-id":3,` + first + strings.Replace(list, `"element-id":3`, `"element-id":0`, 1) + `,`, true},
		{"Error: historical element reuses its containing field ID", `"last-column-id":1,` + first, `"last-column-id":3,` + first + strings.Replace(list, `"element-id":3`, `"element-id":2`, 1) + `,`, true},
		{"Success: a field ID may recur in a different schema", `"last-column-id":1,` + first, `"last-column-id":3,` + first +
			`{"type":"struct","schema-id":1,"fields":[{"id":1,"name":"old_id","required":true,"type":"long"}]},`, false},
		{"Error: repeated historical schema identity", `"last-column-id":1,` + first, `"last-column-id":3,` + first + list + `,` + strings.Replace(list, `"name":"old"`, `"name":"other"`, 1) + `,`, true},
		{"Error: negative historical field outside int32", `"last-column-id":1,` + first, `"last-column-id":3,` + first + strings.Replace(list, `"id":2`, `"id":-4294967296`, 1) + `,`, true},
		{"Error: historical schema ID outside int32", `"last-column-id":1,` + first, `"last-column-id":3,` + first + strings.Replace(list, `"schema-id":1`, `"schema-id":4294967296`, 1) + `,`, true},
		{"Error: negative historical schema ID", `"last-column-id":1,` + first, `"last-column-id":3,` + first + strings.Replace(list, `"schema-id":1`, `"schema-id":-1`, 1) + `,`, true},
		{"Success: largest historical schema ID", `"last-column-id":1,` + first, `"last-column-id":3,` + first + strings.Replace(list, `"schema-id":1`, `"schema-id":2147483647`, 1) + `,`, false},
		{"Success: explicit snapshot schema in the registry", `"sequence-number":1,`, `"sequence-number":1,"schema-id":0,`, false},
		{"Error: null snapshot schema cannot stand for an omitted historical schema", `"sequence-number":1,`, `"sequence-number":1,"schema-id":null,`, true},
		{"Error: explicit snapshot schema absent from the registry", `"sequence-number":1,`, `"sequence-number":1,"schema-id":4,`, true},
		{"Error: same partition IDs but different transform", empty, `"partition-specs":[{"spec-id":0,"fields":[` + part + `]}],"PARTITION-SPECS":[{"spec-id":0,"fields":[` + strings.Replace(part, "identity", "bucket[4]", 1) + `]}]`, true},
		{"Success: nondefault spec with two distinct fields", empty, `"partition-specs":[{"spec-id":0,"fields":[]},{"spec-id":1,"fields":[` + part + `,` + other + `]}]`, false},
		{"Error: inactive partition spec ID reused with another transform", empty,
			`"partition-specs":[{"spec-id":0,"fields":[]},{"spec-id":1,"fields":[` + part + `]},{"spec-id":1,"fields":[` + other + `]}]`, true},
		{"Error: v2 partition field stores a v3 source list instead of its scalar source", empty,
			`"partition-specs":[{"spec-id":0,"fields":[]},{"spec-id":1,"fields":[` + strings.Replace(part, `"source-id":1`, `"source-ids":[1]`, 1) + `]}]`, true},
		{"Error: historical partition source above column allocation", empty,
			`"partition-specs":[{"spec-id":0,"fields":[]},{"spec-id":1,"fields":[` + strings.Replace(part, `"source-id":1`, `"source-id":2`, 1) + `]}]`, true},
		{"Error: retained partition spec ID outside signed int32", empty, `"partition-specs":[{"spec-id":0,"fields":[]},{"spec-id":2147483648,"fields":[` + part + `]}]`, true},
		{"Success: free-form property keys are case-sensitive", first, `"properties":{"id":"a","ID":"b"},` + first, false},
		{"Success: explicit empty table property", first, `"properties":{"example":""},` + first, false},
		{"Error: null table property cannot become an empty string", first, `"properties":{"example":null},` + first, true},
		{"Error: null table properties cannot become an empty map", first, `"properties":null,` + first, true},
		{"Error: null snapshot summary value cannot become an empty string", `"manifest-list":`, `"summary":{"operation":"append","example":null},"manifest-list":`, true},
		{"Error: null snapshot summary cannot stand for an omitted inventory summary", `"manifest-list":`, `"summary":null,"manifest-list":`, true},
	}
	for _, test := range tests {
		files := map[string][]byte{}
		tb, _ := closureTable(t, files, "history", model.TableID{1})
		raw := bytes.Replace(files[tb.Metadata.Location], []byte(test.old), []byte(test.new), 1)
		if bytes.Equal(raw, files[tb.Metadata.Location]) {
			t.Fatalf("%s: no fixture replacement", test.name)
		}
		checkWatermarkReads(t, test.name, files, tb, raw, test.wantErr)
	}
}

// checkWatermarkReads requires the three v2 readers to agree before following any subordinate object.
func checkWatermarkReads(t *testing.T, name string, files map[string][]byte, tb model.Table, raw []byte, wantErr bool) {
	t.Helper()
	ctx := t.Context()
	loc := tb.Metadata.Location
	files[loc] = raw
	tb.Metadata.Size, tb.Metadata.Digest = int64(len(raw)), sha256.Sum256(raw)
	s, schemaErr := decodeSchema(ctx, raw, tb.ID)
	reads := 0
	read := func(_ context.Context, loc string, _ catalog.ObjectRole, _ int64) ([]byte, error) {
		reads++
		return files[loc], nil
	}
	flat, flatErr := readFlatSnapshot(ctx, flatSelection{id: tb.ID, root: tb.Metadata, read: read})
	var opened []string
	resolver, err := NewClosureResolver(ctx, indexStore{files: files, reads: &opened}, catalog.Scope{Account: "fixture", Container: "warehouse"})
	if err != nil {
		t.Fatal(err)
	}
	snap := model.CatalogSnapshot{ID: model.SnapshotID{1}, Tables: map[model.TableName]model.ImTable{tb.Name: tb.Immutable()}}
	out, closureErr := resolver.Resolve(ctx, catalog.ClosureArgs{Snapshot: snap.Immutable(), Tables: immutable.NewSlice([]model.TableID{tb.ID})})
	if wantErr {
		for _, err := range []error{schemaErr, flatErr, closureErr} {
			if errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA {
				t.Fatalf("%s: expected corrupt metadata, got %v", name, err)
			}
		}
		if s.Wire() != nil || flat.Batch.Wire() != nil || flat.Schema.Wire() != nil || out.Len() != 0 || reads != 1 || !slices.Equal(opened, []string{loc}) {
			t.Fatalf("%s: partial result or followed an object after invalid history", name)
		}
	} else if schemaErr != nil || flatErr != nil || closureErr != nil || out.Len() != 2 || reads != 2 || len(s.Wire().GetFields()) != 1 {
		t.Fatalf("%s: schema %v, flat %v, closure %v (%d objects)", name, schemaErr, flatErr, closureErr, out.Len())
	}
}

// TestResolve checks exact selections, cross-table ordering and all-or-nothing failures against actual object reads.
func TestResolve(t *testing.T) {
	t.Parallel()
	files := map[string][]byte{}
	a, ao := closureTable(t, files, "a", model.TableID{1})
	b, bo := closureTable(t, files, "b", model.TableID{2})
	ids := []model.TableID{b.ID, a.ID}
	all := append(slices.Clone(ao), bo...)
	tests := []struct {
		name    string
		ids     []model.TableID
		fault   string
		want    []catalog.ClosureObject
		reads   []string
		wantErr bool
	}{
		{"Success: both tables in reverse location order", ids, "", all,
			[]string{bo[1].Ref.Location, bo[0].Ref.Location, ao[1].Ref.Location, ao[0].Ref.Location}, false},
		{"Success: adjacent table closures already in location order", []model.TableID{a.ID, b.ID}, "", all,
			[]string{ao[1].Ref.Location, ao[0].Ref.Location, bo[1].Ref.Location, bo[0].Ref.Location}, false},
		{"Success: only selected table read", ids[:1], "", bo, []string{bo[1].Ref.Location, bo[0].Ref.Location}, false},
		{"Success: empty selection", nil, "", nil, nil, false},
		{"Error: missing second selection", []model.TableID{a.ID, {3}}, "", nil, nil, true},
		{"Error: repeated selection", []model.TableID{a.ID, a.ID}, "", nil, nil, true},
		{"Error: ambiguous snapshot ID for a table", ids[:1], "duplicate", nil, nil, true},
		{"Error: table name differs from snapshot key", ids, "name", nil, nil, true},
		{"Error: later table points at earlier table before any read", ids, "foreign", nil, nil, true},
		{"Error: final list missing", ids, "missing", nil,
			[]string{bo[1].Ref.Location, bo[0].Ref.Location, ao[1].Ref.Location, ao[0].Ref.Location}, true},
		{"Error: combined object limit before final list", ids, "limit", nil,
			[]string{bo[1].Ref.Location, bo[0].Ref.Location, ao[1].Ref.Location}, true},
		{"Error: first list cannot spend second metadata root's object slot", ids, "roots-only", nil,
			[]string{bo[1].Ref.Location}, true},
		{"Error: later index root cannot fit with both metadata roots", ids, "too-many-roots", nil, nil, true},
		{"Error: first list cannot spend later index root's object slot", ids, "reserve-index", nil,
			[]string{bo[1].Ref.Location}, true},
	}
	for _, test := range tests {
		var reads []string
		f := maps.Clone(files)
		scope := catalog.Scope{Account: "fixture", Container: "warehouse"}
		store := indexStore{files: f, reads: &reads}
		r, err := NewClosureResolver(t.Context(), store, scope)
		if err != nil {
			t.Fatal(err)
		}
		tables := map[model.TableName]model.ImTable{a.Name: a.Immutable(), b.Name: b.Immutable()}
		switch test.fault {
		case "limit":
			r = resolver{get: store.Get, scope: scope, limit: 3}
		case "roots-only":
			r = resolver{get: store.Get, scope: scope, limit: 2}
		case "too-many-roots", "reserve-index":
			x := a
			loc := strings.TrimSuffix(x.Metadata.Location, "metadata/table.metadata.json") + "indexes/key/manifest.pb"
			x.Indexes = []model.IndexRef{{ConstraintID: "key", Manifest: model.ObjectRef{Location: loc}}}
			tables[a.Name] = x.Immutable()
			limit := 2
			if test.fault == "reserve-index" {
				limit = 3
			}
			r = resolver{get: store.Get, scope: scope, limit: limit}
		case "missing":
			delete(f, ao[0].Ref.Location)
		case "foreign":
			x := a
			x.Metadata = b.Metadata
			tables[a.Name] = x.Immutable()
		case "duplicate":
			x := a
			x.ID = b.ID
			tables[a.Name] = x.Immutable()
		case "name":
			delete(tables, a.Name)
			tables[model.NewTableName("ns", "alias")] = a.Immutable()
		}
		snap := model.CatalogSnapshot{ID: model.SnapshotID{1}, Tables: tables}
		got, err := r.Resolve(t.Context(), catalog.ClosureArgs{Snapshot: snap.Immutable(), Tables: immutable.NewSlice(test.ids)})
		if (err != nil) != test.wantErr || !slices.Equal(got.Copy(), test.want) || !slices.Equal(reads, test.reads) {
			t.Errorf("%s: got %v, %v; reads %v", test.name, got, err, reads)
		}
	}
}
