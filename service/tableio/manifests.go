package tableio

import (
	"bytes"
	"encoding/json"
	"io"
	"strconv"

	iceberg "github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/twmb/avro"
	"github.com/twmb/avro/ocf"
)

// snapshotFiles holds exact native locations for one Iceberg snapshot, not an Iceflow catalog closure.
type snapshotFiles struct {
	list      string
	manifests []string
	data      []parquetRef
}

// parquetRef carries a live file's manifest-declared length, row count, spec ID and, only for a
// one-field Boolean, integer or temporal tuple, its partition field ID, kind and value. A positive nullSource identifies the source ID of
// an explicitly NULL identity value, not a missing partition field or an integer zero.
type parquetRef struct {
	path       string
	size       int64
	rows       int64
	spec       int32
	key        int
	long       int64
	kind       identityKind
	nullSource int
	// descriptor is retained only for an overwrite child's live addition, never for a general scan or closure.
	descriptor iceberg.DataFile
}

// identityKind distinguishes native partition values with the same signed representation.
type identityKind uint8

const (
	longIdentity identityKind = iota
	intIdentity
	dateIdentity
	timeIdentity
	timestampIdentity
	boolIdentity
)

// identityValue decodes a non-NULL Iceberg identity without interpreting plain integers as dates.
func identityValue(v any) (int64, identityKind, bool) {
	switch n := v.(type) {
	case bool:
		return booleanRank(n), boolIdentity, true
	case int64:
		return n, longIdentity, true
	case int32:
		return int64(n), intIdentity, true
	case iceberg.Date:
		return int64(n), dateIdentity, true
	case iceberg.Time:
		return int64(n), timeIdentity, true
	case iceberg.Timestamp:
		return int64(n), timestampIdentity, true
	}
	return 0, 0, false
}

// declaredManifest binds the list entry to its partition spec, table allocations and snapshot-origin history.
type declaredManifest struct {
	file       iceberg.ManifestFile
	spec       *iceberg.PartitionSpec
	trace      *overwriteGraph
	orders     *fileOrders
	origins    *snapshotOrigins
	lastColumn int
}

// snapshotOrigins tracks adding snapshots named by lists and live files in one metadata selection. It looks up
// retained IDs individually until an unretained positive sequence requires checking all retained snapshots.
type snapshotOrigins struct {
	meta     table.Metadata
	byID     map[int64]int64
	positive map[int64]int64
	conflict func(context.Context) error
}

// claim binds an origin to one sequence and a positive sequence to one origin. Sequence zero is not unique
// across snapshots upgraded from v1. On any failure the caller discards the entire walk.
func (o *snapshotOrigins) claim(ctx context.Context, id, seq int64) error {
	if id <= 0 || seq < 0 {
		return o.conflict(ctx)
	}
	if want, ok := o.byID[id]; ok {
		if seq != want {
			return o.conflict(ctx)
		}
		return nil
	}
	if o.positive == nil {
		if retained := o.meta.SnapshotByID(id); retained != nil {
			if seq != retained.SequenceNumber {
				return o.conflict(ctx)
			}
			o.byID[id] = seq
			return nil
		}
		if seq > 0 {
			o.positive = make(map[int64]int64)
			for _, retained := range o.meta.Snapshots() {
				if err := ctx.Err(); err != nil {
					return err
				}
				o.byID[retained.SnapshotID] = retained.SequenceNumber
				if retained.SequenceNumber > 0 {
					o.positive[retained.SequenceNumber] = retained.SnapshotID
				}
			}
		}
	}
	if seq > 0 {
		if _, used := o.positive[seq]; used {
			return o.conflict(ctx)
		}
		o.positive[seq] = id
	}
	o.byID[id] = seq
	return nil
}

// fileOrders indexes the selected metadata's retained orders on the first positive file sort ID in a serial walk.
// Files with absent or explicitly unsorted IDs need no registry. A canceled build never installs a partial index.
type fileOrders struct {
	meta table.Metadata
	ids  map[int]bool
}

// contains checks a positive sort order ID. A nil registry has no positive IDs.
func (o *fileOrders) contains(ctx context.Context, id int) (bool, error) {
	if o == nil {
		return false, nil
	}
	if o.ids == nil {
		orders := o.meta.SortOrders()
		ids := make(map[int]bool, len(orders))
		for _, order := range orders {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			ids[order.OrderID()] = true
		}
		o.ids = ids
	}
	return o.ids[id], nil
}

// manifestSource supplies one complete immutable object at the exact location or an error. The size is -1 for
// the list and the positive list-declared length for a manifest. Its caller owns
// object access, integrity verification, byte bounds and deletion protection; the walker supplies none of them.
type manifestSource func(context.Context, string, int64) ([]byte, error)

// manifestWalk bounds the distinct objects declared by one snapshot and optionally checks overwrite evidence.
// The bound includes the list itself, every manifest and every live data file, but no deleted file.
// Nonnegative manifestReads and manifestBytes bound the list and its declared manifest bodies together,
// independently of data files that might already have been verified through another snapshot.
// A positive maxManifest also bounds each declared manifest body individually. When supplied, checkManifest
// validates each manifest's declared location and length before the first manifest body is requested.
// A shared origins registry checks successive serial walks of the same metadata; nil limits it to this list.
type manifestWalk struct {
	objects       int
	manifestReads int
	manifestBytes int64
	maxManifest   int64
	checkManifest func(context.Context, string, int64) error
	bound         func(context.Context) error
	trace         *overwriteGraph
	origins       *snapshotOrigins
}

// walkSnapshotFiles walks the exact named v2 snapshot. It checks the list's declared parent, object count and
// optional aggregate GET and byte budgets, and every listed manifest's identity, kind, sequence range and partition
// spec before opening any manifest. A retained adding snapshot must have its recorded sequence. An expired origin
// may still be named but cannot claim different sequences in one list or another origin's positive sequence,
// including a retained snapshot whose manifests are not in the list. Upgraded sequence zero is not unique.
// Existing files bind their introduction sequence to the same origin history across every manifest in the list.
// The walk checks file counts and declared lengths against the data manifests and compares any summary totals with
// the live Parquet inventory.
// It returns caller-owned locations only on complete success and never opens data files.
func walkSnapshotFiles(ctx context.Context, meta table.Metadata, id int64, read manifestSource, walk manifestWalk) (snapshotFiles, error) {
	var zero snapshotFiles
	trace := walk.trace
	if meta == nil || read == nil {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("missing manifest reader input"))
	}
	if meta.FormatVersion() != 2 {
		return zero, manifestUnsupported(ctx)
	}
	snap := meta.SnapshotByID(id)
	if snap == nil {
		return zero, errors.E(ctx, errors.CatTable, errors.TypeNotFound, errors.New("Iceberg snapshot not found"))
	}
	if snap.ManifestList == "" {
		return zero, manifestCorrupt(ctx, errors.New("missing v2 manifest list"))
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if walk.objects < 1 || walk.manifestReads == 0 {
		return zero, walk.bound(ctx)
	}
	list, err := read(ctx, snap.ManifestList, -1)
	if err != nil {
		return zero, err
	}
	left := walk.manifestBytes
	if left >= 0 {
		if int64(len(list)) > left {
			return zero, walk.bound(ctx)
		}
		left -= int64(len(list))
	}
	if err := walk.checkList(ctx, snap, list); err != nil {
		return zero, err
	}
	manifests, err := iceberg.ReadManifestList(bytes.NewReader(list))
	if err != nil {
		return zero, manifestCorrupt(ctx, err)
	}
	if len(manifests) >= walk.objects {
		return zero, walk.bound(ctx)
	}
	room := int64(walk.objects - 1 - len(manifests))
	seen := map[string]bool{snap.ManifestList: true}
	specs := make(map[int32]*iceberg.PartitionSpec)
	orders := fileOrders{meta: meta}
	origins := walk.origins
	if origins == nil {
		origins = &snapshotOrigins{meta: meta, byID: map[int64]int64{snap.SnapshotID: snap.SequenceNumber}, conflict: walk.sequenceConflict}
	}
	for _, m := range manifests {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		if m.Length() <= 0 {
			return zero, manifestCorrupt(ctx, errors.New("invalid manifest length"))
		}
		if walk.maxManifest > 0 && m.Length() > walk.maxManifest {
			return zero, walk.bound(ctx)
		}
		if left >= 0 {
			if m.Length() > left {
				return zero, walk.bound(ctx)
			}
			left -= m.Length()
		}
		if !validManifestCounts(m.AddedDataFiles(), m.AddedRows()) || !validManifestCounts(m.ExistingDataFiles(), m.ExistingRows()) ||
			!validManifestCounts(m.DeletedDataFiles(), m.DeletedRows()) {
			return zero, manifestCorrupt(ctx, errors.New("invalid file and row counts in manifest list"))
		}
		live := int64(m.AddedDataFiles()) + int64(m.ExistingDataFiles())
		if live > room {
			return zero, walk.bound(ctx)
		}
		room -= live
		if m.Version() != 2 || m.ManifestContent() != iceberg.ManifestContentData || len(m.KeyMetadata()) != 0 {
			return zero, manifestUnsupported(ctx)
		}
		seq, minimum := m.SequenceNumber(), m.MinSequenceNumber()
		if minimum < 0 || minimum > seq || seq > snap.SequenceNumber ||
			seq > 0 && seq == snap.SequenceNumber && m.SnapshotID() != snap.SnapshotID {
			return zero, walk.sequenceConflict(ctx)
		}
		if err := origins.claim(ctx, m.SnapshotID(), seq); err != nil {
			return zero, err
		}
		path := m.FilePath()
		if path == "" || seen[path] {
			return zero, manifestCorrupt(ctx, errors.New("invalid or repeated manifest reference"))
		}
		if walk.checkManifest != nil {
			if err := walk.checkManifest(ctx, path, m.Length()); err != nil {
				return zero, err
			}
		}
		id := m.PartitionSpecID()
		if specs[id] == nil {
			specs[id] = meta.PartitionSpecByID(int(id))
			if specs[id] == nil {
				return zero, manifestCorrupt(ctx, errors.New("manifest list references an unknown partition spec"))
			}
		}
		seen[path] = true
	}
	result := snapshotFiles{list: snap.ManifestList}
	for _, m := range manifests {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		path := m.FilePath()
		body, err := read(ctx, path, m.Length())
		if err != nil {
			return zero, err
		}
		if int64(len(body)) != m.Length() {
			return zero, manifestCorrupt(ctx, errors.New("manifest length differs from list"))
		}
		if trace != nil {
			if err := trace.manifest(ctx, m); err != nil {
				return zero, err
			}
		}
		d := declaredManifest{file: m, spec: specs[m.PartitionSpecID()], trace: trace, orders: &orders, origins: origins, lastColumn: meta.LastColumnID()}
		if err := collectManifest(ctx, d, body, seen, &result); err != nil {
			return zero, err
		}
		result.manifests = append(result.manifests, path)
	}
	if snap.Summary != nil {
		if err := checkDataTotals(ctx, snap.Summary.Properties, result.data); err != nil {
			return zero, err
		}
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	return result, nil
}

// sequenceConflict distinguishes an invalid proposed overwrite graph from inconsistent persisted manifest evidence.
func (w manifestWalk) sequenceConflict(ctx context.Context) error {
	cause := errors.New("manifest sequence bounds or adding snapshot disagree with selected history")
	if w.trace != nil {
		return errors.ErrInvalidArgument(ctx, cause)
	}
	return manifestCorrupt(ctx, cause)
}

// validManifestCounts checks one status before any manifest is opened. Files may be empty, but rows require a file.
func validManifestCounts(files int32, rows int64) bool {
	return files >= 0 && rows >= 0 && (files > 0 || rows == 0)
}

// checkList verifies the header and counts records without retaining their fields. It stops at the first
// excess record, before iceberg-go can materialize the complete list. The same bytes must remain immutable
// for the subsequent full decode; this pass alone does not validate any manifest descriptor.
func (w manifestWalk) checkList(ctx context.Context, snap *table.Snapshot, list []byte) (err error) {
	header, err := ocf.NewReader(bytes.NewReader(list), ocf.WithReaderSchemaFunc(func(r *ocf.Reader) (*avro.Schema, error) {
		root := r.Schema().Root()
		return (&avro.SchemaNode{Type: "record", Name: root.Name, Namespace: root.Namespace}).Schema()
	}))
	if err != nil {
		return manifestCorrupt(ctx, err)
	}
	defer func() {
		if cause := header.Close(); cause != nil {
			err = errors.Join(err, manifestCorrupt(ctx, cause))
		}
	}()
	props := header.Metadata()
	if w.trace != nil {
		w.trace.parent = string(props["parent-snapshot-id"])
	}
	if string(props["snapshot-id"]) != strconv.FormatInt(snap.SnapshotID, 10) ||
		string(props["sequence-number"]) != strconv.FormatInt(snap.SequenceNumber, 10) || string(props["format-version"]) != "2" {
		return manifestCorrupt(ctx, errors.New("manifest list header differs from selected v2 snapshot"))
	}
	if parent, declared := props["parent-snapshot-id"]; declared {
		want := "null"
		if snap.ParentSnapshotID != nil {
			want = strconv.FormatInt(*snap.ParentSnapshotID, 10)
		}
		if string(parent) != want {
			cause := errors.New("manifest list parent differs from selected snapshot")
			if w.trace != nil && w.trace.child {
				return errors.ErrInvalidArgument(ctx, cause)
			}
			return manifestCorrupt(ctx, cause)
		}
	}
	var discarded struct{}
	room := w.objects - 1
	if w.manifestReads > 0 {
		room = min(room, w.manifestReads-1)
	}
	for ; ; room-- {
		if err := ctx.Err(); err != nil {
			return err
		}
		switch err := header.Decode(&discarded); err {
		case io.EOF:
			return ctx.Err()
		case nil:
			if room == 0 {
				return w.bound(ctx)
			}
		default:
			return manifestCorrupt(ctx, err)
		}
	}
}

// checkDataTotals compares each present summary counter with a complete data-only inventory. Subtracting from
// the declared total avoids overflow even when the file lengths or record counts cannot be added in a uint64.
func checkDataTotals(ctx context.Context, props map[string]string, files []parquetRef) error {
	for _, key := range []string{"total-data-files", "total-delete-files", "total-position-deletes", "total-equality-deletes", "total-records", "total-files-size"} {
		value, ok := props[key]
		if !ok {
			continue
		}
		total, err := strconv.ParseUint(value, 10, 64)
		if err != nil {
			return manifestCorrupt(ctx, errors.New("invalid snapshot "+key))
		}
		var want uint64
		switch key {
		case "total-data-files":
			want = uint64(len(files))
		case "total-records", "total-files-size":
			for _, f := range files {
				n := uint64(f.rows)
				if key == "total-files-size" {
					n = uint64(f.size)
				}
				if n > total {
					return manifestCorrupt(ctx, errors.New("live inventory exceeds snapshot "+key))
				}
				total -= n
			}
		}
		if total != want {
			return manifestCorrupt(ctx, errors.New("live inventory differs from snapshot "+key))
		}
	}
	return nil
}

// collectManifest checks the list's v2 counts by status, minimum live data sequence and every file's sequence bounds.
// An added file's introduction sequence must match its manifest, even when its data is logically older.
// Additions and tombstones name the snapshot that added the manifest; existing files keep their own origin,
// whose introduction sequence must agree with the list, retained snapshots and other existing files.
// A manifest without live entries has no observed minimum. Per-status file and row budgets refuse excess
// entries before they enter the live inventory, including zero-row files. Optional column counts must agree
// wherever their field IDs overlap, and all metrics must name fields within the table's allocation watermark.
// A declared file sort order must be zero (unsorted) or a registered positive ID;
// neither an order ID nor a count substitutes for a data read. Nonempty equality-delete field lists are outside
// the data-only profile, even if the file declares data content.
// The caller discards the entire in-progress walk on any error, including a decoder close failure.
func collectManifest(ctx context.Context, d declaredManifest, body []byte, seen map[string]bool, out *snapshotFiles) (err error) {
	m, spec := d.file, d.spec
	r, err := iceberg.NewManifestReader(m, bytes.NewReader(body))
	if err != nil {
		return manifestCorrupt(ctx, err)
	}
	defer func() {
		if cause := r.Close(); cause != nil {
			err = errors.Join(err, manifestCorrupt(ctx, cause))
		}
	}()
	if r.Version() != 2 {
		return manifestUnsupported(ctx)
	}
	if d.trace != nil && d.trace.child {
		if err := rewriteManifestSchema(ctx, body, d.trace.meta.CurrentSchema()); err != nil {
			return err
		}
	}
	actual, err := r.PartitionSpec()
	if err != nil {
		return manifestCorrupt(ctx, err)
	}
	if !actual.Equals(*spec) {
		return manifestCorrupt(ctx, errors.New("manifest partition spec differs from metadata"))
	}
	files := [3]int32{m.ExistingDataFiles(), m.AddedDataFiles(), m.DeletedDataFiles()}
	minLive := m.SequenceNumber()
	rows := [3]int64{m.ExistingRows(), m.AddedRows(), m.DeletedRows()}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		e, err := r.ReadEntry()
		if err == io.EOF {
			break
		}
		if err != nil {
			return manifestCorrupt(ctx, err)
		}
		// ReadEntry validates the status before returning it.
		if files[e.Status()] <= 0 {
			return manifestCorrupt(ctx, errors.New("manifest entry counts exceed list declaration"))
		}
		files[e.Status()]--
		f := e.DataFile()
		if f.ContentType() != iceberg.EntryContentData || f.FileFormat() != iceberg.ParquetFile || len(f.KeyMetadata()) != 0 {
			return manifestUnsupported(ctx)
		}
		if len(f.EqualityFieldIDs()) != 0 {
			return manifestUnsupported(ctx)
		}
		if order := f.SortOrderID(); order != nil && *order != 0 {
			if *order < 0 {
				return manifestCorrupt(ctx, errors.New("manifest data file names a negative sort order"))
			}
			ok, err := d.orders.contains(ctx, *order)
			if err != nil {
				return err
			}
			if !ok {
				return manifestCorrupt(ctx, errors.New("manifest data file names an unregistered sort order"))
			}
		}
		last := d.lastColumn
		if !validMetricIDs(f.ValueCounts(), last) || !validMetricIDs(f.NullValueCounts(), last) || !validMetricIDs(f.NaNValueCounts(), last) ||
			!validMetricIDs(f.ColumnSizes(), last) || !validMetricIDs(f.LowerBoundValues(), last) || !validMetricIDs(f.UpperBoundValues(), last) {
			return manifestCorrupt(ctx, errors.New("manifest column metric names a field outside the user allocation range"))
		}
		if !validColumnCounts(f) {
			return manifestCorrupt(ctx, errors.New("inconsistent value, NULL or NaN counts in manifest entry"))
		}
		if !validFileExtents(f) {
			return manifestCorrupt(ctx, errors.New("invalid column size or split offset in manifest entry"))
		}
		if d.trace != nil {
			if err := d.trace.entry(ctx, m, spec, e); err != nil {
				return err
			}
		}
		path := f.FilePath()
		if path == "" || f.FileSizeBytes() <= 0 || f.Count() < 0 {
			return manifestCorrupt(ctx, errors.New("invalid Parquet reference"))
		}
		if f.Count() > rows[e.Status()] {
			return manifestCorrupt(ctx, errors.New("manifest row counts exceed list declaration"))
		}
		rows[e.Status()] -= f.Count()
		if id := e.SnapshotID(); id <= 0 || e.Status() != iceberg.EntryStatusEXISTING && id != m.SnapshotID() {
			return manifestCorrupt(ctx, errors.New("invalid manifest entry snapshot origin"))
		}
		seq, fileSeq := e.DataSequenceNumber(), e.FileSequenceNumber()
		if seq < 0 || fileSeq == nil || seq > *fileSeq || *fileSeq > m.SequenceNumber() {
			return manifestCorrupt(ctx, errors.New("data or file sequence outside manifest range"))
		}
		if e.Status() == iceberg.EntryStatusADDED && *fileSeq != m.SequenceNumber() {
			return manifestCorrupt(ctx, errors.New("added file introduction sequence differs from manifest sequence"))
		}
		if e.Status() == iceberg.EntryStatusEXISTING {
			if err := d.origins.claim(ctx, e.SnapshotID(), *fileSeq); err != nil {
				return err
			}
		}
		if e.Status() != iceberg.EntryStatusDELETED {
			minLive = min(minLive, seq)
			if seen[path] {
				return manifestCorrupt(ctx, errors.New("repeated live file reference"))
			}
			seen[path] = true
			ref := parquetRef{path: path, size: f.FileSizeBytes(), rows: f.Count(), spec: f.SpecID()}
			if d.trace != nil && d.trace.child {
				ref.descriptor = f
			}
			if spec.NumFields() == 1 && !spec.IsUnpartitioned() {
				field := spec.Field(0)
				if tuple := f.Partition(); len(tuple) == 1 {
					value, present := tuple[field.FieldID]
					if v, k, ok := identityValue(value); ok {
						ref.key, ref.long, ref.kind = field.FieldID, v, k
					} else if present && value == nil && len(field.SourceIDs) == 1 {
						if _, identity := field.Transform.(iceberg.IdentityTransform); identity {
							ref.key, ref.nullSource = field.FieldID, field.SourceIDs[0]
						}
					}
				}
			}
			out.data = append(out.data, ref)
		}
	}
	if files != [3]int32{} {
		return manifestCorrupt(ctx, errors.New("manifest entry counts differ from list"))
	}
	if rows != [3]int64{} {
		return manifestCorrupt(ctx, errors.New("manifest row counts differ from list"))
	}
	if (m.AddedDataFiles() > 0 || m.ExistingDataFiles() > 0) && minLive != m.MinSequenceNumber() {
		cause := errors.New("minimum live data sequence differs from manifest list")
		if d.trace != nil {
			return errors.ErrInvalidArgument(ctx, cause)
		}
		return manifestCorrupt(ctx, cause)
	}
	return nil
}

// validMetricIDs checks the table's user field allocation range without requiring a historical field to remain in its schema.
func validMetricIDs[T any](metrics map[int]T, last int) bool {
	for id := range metrics {
		if id <= 0 || id > last || id > iceberg.MaxStructFieldID {
			return false
		}
	}
	return true
}

// validFileExtents checks each declared column size and split start against the declared file size. It does not
// require metrics, imply that a split is a physical row-group boundary or add up possibly overlapping regions.
func validFileExtents(f iceberg.DataFile) bool {
	size := f.FileSizeBytes()
	for _, n := range f.ColumnSizes() {
		if n < 0 || n > size {
			return false
		}
	}
	var previous int64
	for _, start := range f.SplitOffsets() {
		if start < previous || start >= size {
			return false
		}
		previous = start
	}
	return true
}

// validColumnCounts checks known counts for the same field only. NULLs and NaNs occupy disjoint positions.
// A missing count places no upper bound, and nested column value counts need not equal the file's row count.
func validColumnCounts(f iceberg.DataFile) bool {
	values, nulls, nans := f.ValueCounts(), f.NullValueCounts(), f.NaNValueCounts()
	for _, v := range values {
		if v < 0 {
			return false
		}
	}
	for id, n := range nulls {
		if v, ok := values[id]; n < 0 || ok && n > v {
			return false
		}
	}
	for id, n := range nans {
		if v, ok := values[id]; n < 0 || ok && n > v-nulls[id] {
			return false
		}
	}
	return true
}

// rewriteManifestSchema checks both native schema headers independently: ManifestReader.Schema overwrites
// the embedded ID with the separate header before returning the decoded schema. The embedded JSON must preserve Unicode.
func rewriteManifestSchema(ctx context.Context, body []byte, want *iceberg.Schema) (err error) {
	h, err := ocf.NewReader(bytes.NewReader(body))
	if err != nil {
		return manifestCorrupt(ctx, err)
	}
	defer func() {
		if cause := h.Close(); cause != nil {
			err = errors.Join(err, manifestCorrupt(ctx, cause))
		}
	}()
	props := h.Metadata()
	raw := props["schema"]
	if err := checkMetadataJSON(ctx, raw, "schemas"); err != nil {
		return err
	}
	var header struct {
		ID *int32 `json:"schema-id"`
	}
	if err := json.Unmarshal(raw, &header); err != nil {
		return manifestCorrupt(ctx, err)
	}
	if header.ID == nil || int(*header.ID) != want.ID {
		return manifestCorrupt(ctx, errors.New("rewrite manifest lacks exact embedded schema ID"))
	}
	var got iceberg.Schema
	if err := json.Unmarshal(raw, &got); err != nil {
		return manifestCorrupt(ctx, err)
	}
	if got.ID != want.ID || string(props["schema-id"]) != strconv.Itoa(want.ID) || !got.Equals(want) {
		return manifestCorrupt(ctx, errors.New("rewrite manifest schema differs from selected schema"))
	}
	return nil
}

// manifestCorrupt classifies invalid persisted records independently of the caller's request.
func manifestCorrupt(ctx context.Context, err error) error {
	return errors.E(ctx, errors.CatStorage, errors.TypeCorruptMetadata, errors.Join(err, errors.ErrPermanent))
}

// manifestUnsupported refuses formats outside this reader's data-only profile.
func manifestUnsupported(ctx context.Context) error {
	return errors.E(ctx, errors.CatRequest, errors.TypeUnsupportedOperation,
		errors.Join(errors.New("unsupported Iceberg manifest profile"), errors.ErrPermanent))
}
