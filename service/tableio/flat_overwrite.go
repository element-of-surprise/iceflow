package tableio

import (
	"bytes"
	"iter"
	"maps"
	"math"
	"slices"
	"strconv"

	ice "github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/isset"
)

// overwriteFile identifies the physical file facts a full-rewrite tombstone must preserve. The enclosing map
// supplies the location; the spec and partition field distinguish an empty tuple from an integer identity of zero.
// An unset sortID is absent; a set zero means explicitly unsorted.
type overwriteFile struct {
	size, rows, dataSeq, fileSeq int64
	spec, field                  int
	value                        isset.Int64
	kind                         identityKind
	sortID                       isset.Int
}

// overwriteGraph compares the descriptor projection as the flat decoder walks the parent and child in turn.
type overwriteGraph struct {
	meta  table.Metadata
	child bool
	// startSeq, when set, is the exact starting snapshot's sequence for added compacted data.
	startSeq *int64
	// descriptors retains parent entries for a two-image comparison; a parent-only capture does not need it.
	descriptors map[string]ice.DataFile
	room        int
	parent      string
	live        map[string]overwriteFile
	// capture, when non-nil, receives the live native entries for a writer after their projection has been checked.
	capture *[]ice.ManifestEntry
}

// sameDescriptor compares the v2 file attributes not covered by the whole-file tombstone projection.
func sameDescriptor(a, b ice.DataFile) bool {
	return a != nil && a.ContentType() == b.ContentType() && a.FileFormat() == b.FileFormat() &&
		maps.Equal(a.ColumnSizes(), b.ColumnSizes()) && maps.Equal(a.ValueCounts(), b.ValueCounts()) &&
		maps.Equal(a.NullValueCounts(), b.NullValueCounts()) && maps.Equal(a.NaNValueCounts(), b.NaNValueCounts()) &&
		maps.EqualFunc(a.LowerBoundValues(), b.LowerBoundValues(), bytes.Equal) &&
		maps.EqualFunc(a.UpperBoundValues(), b.UpperBoundValues(), bytes.Equal) &&
		bytes.Equal(a.KeyMetadata(), b.KeyMetadata()) && slices.Equal(a.SplitOffsets(), b.SplitOffsets()) &&
		slices.Equal(a.EqualityFieldIDs(), b.EqualityFieldIDs())
}

// ReadFlatOverwrite reads two caller-owned images under [ReadFlatImage]'s trust and ownership rules. It accepts
// only a direct whole-file v2 overwrite of the same table and schema/spec, with disjoint current object names,
// new child manifests, no carried-over entries and exactly one matching deletion per old live file. Deletions
// must preserve the location, size, row count, spec, empty or integer-identity tuple and original data/file sequences;
// additions must inherit or declare the child's sequences. The only snapshot added is the new current one. Every
// prior decoded snapshot record and named reference is retained; only main's target changes, not its ref fields.
// The new snapshot must not reuse any retained snapshot's manifest-list location. Every newly written manifest,
// including one that contains only deletions, must declare the selected child schema.
// The snapshot log retains its ordered prefix and appends exactly the new snapshot ID and time. That time is the
// metadata update time and must not precede the parent's update.
// The metadata log appends the parent metadata location and update time, trimming only the oldest entries
// beyond the pinned Iceberg writer's previous-versions retention limit. Neither the parent nor the child may
// occupy a location named in the parent's previous-file log, including entries trimmed by this update.
// The decoded table location and all table property keys and values must stay unchanged, including stored
// retention defaults. If present, automatic metadata deletion must be exactly false in both images.
// Neither the last column ID nor the last partition field ID may change, even across a gap
// above the highest retained field. All decoded partition specs must match by ID, including their ordered fields,
// and the default spec ID must remain unchanged. All decoded schemas must match by ID under Iceberg schema
// equality, and the current schema ID must remain unchanged. All decoded sort orders and the default order ID must
// be preserved. The new snapshot must explicitly name the child's current schema. Tombstones retain the
// original column metrics, bounds, split offsets and optional sort order ID; positive IDs on live parent files
// must be declared, and negative IDs on live parent files or child entries are refused. Additions may omit the ID
// or explicitly declare unsorted (zero), not claim sorted output.
// For additions, supplied column sizes and value counts must match the flat Parquet footer, and supplied NULL
// and NaN counts must match the decoded physical columns. Omitted metrics are not required.
// Optional split offsets on additions must select distinct, increasing nonempty row-group starts as encoded by
// the pinned Iceberg writers. They are never used to skip rows.
// Optional lower and upper bounds on additions must include every non-NULL, non-NaN value. Supported types are booleans
// (one byte, zero or one), signed integers, floats, doubles, dates, times, microsecond timestamps, UUIDs, strings and binary.
// Decimal bounds compare exact unscaled coefficients; fixed binary endpoints require their full declared width.
// Floating bounds distinguish signed zeros and may not be NaN; string endpoints must be valid UTF-8.
// This checks declarations, not the physical order of any rows. This does not compare raw JSON,
// historical file contents or availability. Either image declaring table or partition statistics is unsupported.
// The result holds the child's decoded
// live rows; it does not prove a particular DELETE, constraint satisfaction or a manifest upload.
// Each graph must fit the flat bounds and at most 128 manifest entries.
// No catalog, credentials, store or filesystem are consulted. Failure returns an empty result.
func ReadFlatOverwrite(ctx context.Context, parent, child FlatImageArgs) (FlatTable, error) {
	return readFlatOverwrite(ctx, parent, child, overwriteCheck{})
}

// ReadFlatOverwriteFrom performs [ReadFlatOverwrite] and also requires the decoded parent's ordered result schema
// and complete row multiset to equal before, using [model.Batch.SameRowBag]. It decodes each graph only once.
// The comparison establishes agreement with the supplied batch, not the authenticity of either input.
func ReadFlatOverwriteFrom(ctx context.Context, parent, child FlatImageArgs, before model.Batch) (FlatTable, error) {
	return readFlatOverwrite(ctx, parent, child, overwriteCheck{before: &before})
}

// overwriteCheck selects the logical rewrite contract: optional before rows, same-schema source history,
// a retained restore schema or compaction.
type overwriteCheck struct {
	sourceHistory table.Metadata
	before        *model.Batch
	restore       *RestoreVersion
	compact       bool
}

// readFlatOverwrite compares the old live entries with the direct child's tombstones and optionally checks the
// complete old row bag or an independently supplied historical schema. The two object counts and disjoint
// names are checked before either image is hashed or decoded.
func readFlatOverwrite(ctx context.Context, parent, child FlatImageArgs, check overwriteCheck) (FlatTable, error) {
	var zero FlatTable
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	bad := func() error {
		return errors.ErrInvalidArgument(ctx, errors.New("not a direct complete flat overwrite"))
	}
	if parent.Scope != child.Scope || parent.Table.GetName() != child.Table.GetName() || parent.Table.GetID() != child.Table.GetID() {
		return zero, bad()
	}
	if len(parent.Objects) > 64 || len(child.Objects) > 64 {
		return zero, flatBound(ctx)
	}
	names := make(map[string]bool, len(parent.Objects))
	for _, file := range parent.Objects {
		names[file.Object.Ref.Location] = true
	}
	for _, file := range child.Objects {
		if names[file.Object.Ref.Location] {
			return zero, bad()
		}
	}
	old := overwriteGraph{room: 128, live: make(map[string]overwriteFile), descriptors: make(map[string]ice.DataFile)}
	base, err := readFlatImage(ctx, parent, rewriteFields, &old)
	if err != nil {
		return zero, err
	}
	if check.before != nil {
		same, err := base.Batch.SameRowBag(ctx, *check.before)
		if err != nil {
			return zero, err
		}
		if !same {
			return zero, bad()
		}
	}
	next := overwriteGraph{room: 128, child: true, live: old.live, descriptors: old.descriptors}
	op := table.OpOverwrite
	if check.compact {
		if err := compactLayout(ctx, old.meta); err != nil {
			return zero, err
		}
		if len(old.live) < 2 || old.meta.CurrentSnapshot() == nil || base.Layout.mixedFiles {
			return zero, bad()
		}
		start := old.meta.CurrentSnapshot().SequenceNumber
		next.startSeq, op = &start, table.OpReplace
	}
	rows, err := readFlatImage(ctx, child, rewriteFields, &next)
	if err != nil {
		return zero, err
	}
	location := child.Table.GetMetadata().Location
	if err := unusedMetadataName(ctx, old.meta, location); err != nil {
		return zero, err
	}
	if old.meta.Location() != next.meta.Location() || !maps.Equal(old.meta.Properties(), next.meta.Properties()) {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("overwrite changed the table location or properties"))
	}
	// Iceberg's LastPartitionSpecID accessor returns last-partition-id, the field watermark, not a spec ID.
	oldPart, newPart := old.meta.LastPartitionSpecID(), next.meta.LastPartitionSpecID()
	if old.meta.LastColumnID() != next.meta.LastColumnID() || oldPart == nil || newPart == nil || *oldPart != *newPart {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("overwrite did not preserve column and partition field allocation watermarks"))
	}
	p, c := old.meta.CurrentSnapshot(), next.meta.CurrentSnapshot()
	if p == nil || c == nil || c.SchemaID == nil || *c.SchemaID != next.meta.CurrentSchema().ID ||
		c.ParentSnapshotID == nil || *c.ParentSnapshotID != p.SnapshotID ||
		old.meta.SnapshotByID(c.SnapshotID) != nil || c.SnapshotID <= 0 || old.meta.LastSequenceNumber() < 0 ||
		old.meta.LastSequenceNumber() == math.MaxInt64 || c.SequenceNumber != old.meta.LastSequenceNumber()+1 ||
		next.meta.LastSequenceNumber() != c.SequenceNumber || c.Summary == nil || c.Summary.Operation != op ||
		old.meta.DefaultPartitionSpec() != next.meta.DefaultPartitionSpec() || old.meta.DefaultSortOrder() != next.meta.DefaultSortOrder() {
		return zero, bad()
	}
	history := check.sourceHistory
	if check.restore == nil {
		if history != nil {
			if err := checkUnusedSnapshot(ctx, history, c.SnapshotID, c.ManifestList); err != nil {
				return zero, err
			}
		}
		if !base.Schema.Equal(rows.Schema) || old.meta.CurrentSchema().ID != next.meta.CurrentSchema().ID {
			return zero, bad()
		}
	} else {
		v, err := restoreVersion(ctx, parent)
		if err != nil {
			return zero, err
		}
		a := OverwriteMetadataArgs{Scope: parent.Scope, Table: v.Table, Parent: v.Metadata, SnapshotID: c.SnapshotID, ManifestList: c.ManifestList}
		history, err = restoreMetadataSource(ctx, a, old.meta, *check.restore)
		if err != nil {
			return zero, err
		}
		id, spec := history.CurrentSchema().ID, old.meta.PartitionSpec()
		if spec.NumFields() != 0 || id == old.meta.CurrentSchema().ID || next.meta.CurrentSchema().ID != id {
			return zero, bad()
		}
	}
	if history != nil {
		if err := unusedMetadataName(ctx, history, location); err != nil {
			return zero, err
		}
	}
	if err := overwriteRegistry(ctx, old.meta.Schemas(), next.meta.Schemas(), func(s *ice.Schema) int { return s.ID }); err != nil {
		return zero, err
	}
	specID := func(s ice.PartitionSpec) int { return s.ID() }
	if err := overwriteRegistry(ctx, old.meta.PartitionSpecs(), next.meta.PartitionSpecs(), specID); err != nil {
		return zero, err
	}
	if err := overwriteRegistry(ctx, old.meta.SortOrders(), next.meta.SortOrders(), table.SortOrder.OrderID); err != nil {
		return zero, err
	}
	if err := overwritePrevious(ctx, old.meta, next.meta, parent.Table.GetMetadata().Location); err != nil {
		return zero, err
	}
	if err := overwriteHistory(ctx, old.meta, next.meta, c); err != nil {
		return zero, err
	}
	if err := overwriteLog(ctx, old.meta, next.meta, c); err != nil {
		return zero, err
	}
	if next.parent != strconv.FormatInt(p.SnapshotID, 10) || len(next.live) != 0 {
		return zero, bad()
	}
	if check.compact {
		files := 0
		for _, o := range child.Objects {
			if o.Object.Role == catalog.RoleData {
				files++
			}
		}
		if files != 1 || rows.Batch.NumRows() == 0 || rows.Layout.mixedFiles || rows.Layout.identity != base.Layout.identity {
			return zero, bad()
		}
		same, err := rows.Batch.SameRowBag(ctx, base.Batch)
		if err != nil {
			return zero, err
		}
		if !same {
			return zero, bad()
		}
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	return rows, nil
}

// checkSnapshotLogHead refuses a nonempty history not ending at the current snapshot before maintenance uses it.
func checkSnapshotLogHead(ctx context.Context, meta table.Metadata) error {
	var last int64
	for entry := range meta.SnapshotLogs() {
		if err := ctx.Err(); err != nil {
			return err
		}
		if entry.SnapshotID <= 0 {
			return manifestCorrupt(ctx, errors.New("source snapshot log names a nonpositive snapshot"))
		}
		last = entry.SnapshotID
	}
	return matchSnapshotLogHead(ctx, meta, last)
}

// matchSnapshotLogHead compares the last validated positive log ID with current. Zero denotes an empty history.
func matchSnapshotLogHead(ctx context.Context, meta table.Metadata, last int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if last == 0 {
		return nil
	}
	if head := meta.CurrentSnapshot(); head == nil || last != head.SnapshotID {
		return manifestCorrupt(ctx, errors.New("source snapshot log does not end at current"))
	}
	return nil
}

// overwriteLog checks the parent's log head and the ordered main-history transition for the new current snapshot.
// It compares decoded records, without reconstructing or authenticating the parent's earlier history.
func overwriteLog(ctx context.Context, parent, child table.Metadata, added *table.Snapshot) error {
	if err := checkSnapshotLogHead(ctx, parent); err != nil {
		return err
	}
	if added.TimestampMs != child.LastUpdatedMillis() || added.TimestampMs < parent.LastUpdatedMillis() {
		return errors.ErrInvalidArgument(ctx, errors.New("overwrite snapshot time disagrees with metadata update"))
	}
	last := table.SnapshotLogEntry{SnapshotID: added.SnapshotID, TimestampMs: added.TimestampMs}
	return overwriteAppend(ctx, parent.SnapshotLogs(), child.SnapshotLogs(), 0, last)
}

// unusedMetadataName rejects a proposed metadata name already recorded as a predecessor, without opening the file.
func unusedMetadataName(ctx context.Context, meta table.Metadata, name string) error {
	for prior := range meta.PreviousFiles() {
		if err := ctx.Err(); err != nil {
			return err
		}
		if prior.MetadataFile == name {
			return errors.ErrInvalidArgument(ctx, errors.New("overwrite reuses a previous metadata file location"))
		}
	}
	return ctx.Err()
}

// overwritePrevious checks the exact metadata-log suffix left by the pinned builder's append and retention policy.
// It compares records, not the contents of the older files. The decoded parent's iterator can be traversed twice.
func overwritePrevious(ctx context.Context, parent, child table.Metadata, location string) error {
	edit, err := previousEdit(ctx, parent, location)
	if err != nil {
		return err
	}
	return overwriteAppend(ctx, parent.PreviousFiles(), child.PreviousFiles(), edit.skip, edit.last)
}

// previousLogEdit describes the suffix and append for one already-validated parent metadata log.
type previousLogEdit struct {
	skip, keep int
	last       table.MetadataLogEntry
}

// previousEdit validates all predecessor names and times before applying the pinned writer's retention policy.
// The result applies only to this parent and location; it neither opens nor retains any predecessor file.
func previousEdit(ctx context.Context, parent table.Metadata, location string) (previousLogEdit, error) {
	count, err := previousFileCount(ctx, parent, location)
	if err != nil {
		return previousLogEdit{}, err
	}
	limit := max(1, parent.Properties().GetInt(table.MetadataPreviousVersionsMaxKey, table.MetadataPreviousVersionsMaxDefault))
	keep := min(count, limit-1)
	return previousLogEdit{skip: count - keep, keep: keep, last: table.MetadataLogEntry{
		MetadataFile: location, TimestampMs: parent.LastUpdatedMillis(),
	}}, nil
}

// previousFileCount validates every predecessor's name and time without opening any previous file.
func previousFileCount(ctx context.Context, parent table.Metadata, location string) (int, error) {
	return collectPreviousFiles(ctx, parent, location, make(map[string]int64))
}

// collectPreviousFiles counts validated log entries and records their exact names and update times in times.
// The caller may seed times from other metadata selections; discard the map after any error.
func collectPreviousFiles(ctx context.Context, parent table.Metadata, location string, times map[string]int64) (int, error) {
	count := 0
	for file := range parent.PreviousFiles() {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		if file.MetadataFile == "" {
			return 0, manifestCorrupt(ctx, errors.New("metadata log entry has no previous file name"))
		}
		if file.MetadataFile == location {
			return 0, manifestCorrupt(ctx, errors.New("metadata names itself as a previous file"))
		}
		if ts, seen := times[file.MetadataFile]; seen && ts != file.TimestampMs {
			return 0, manifestCorrupt(ctx, errors.New("conflicting update times for one previous metadata file"))
		}
		times[file.MetadataFile] = file.TimestampMs
		count++
	}
	return count, ctx.Err()
}

// overwriteAppend requires child to equal parent's records in order after skipping skip entries, plus exactly last.
func overwriteAppend[T comparable](ctx context.Context, parent, child iter.Seq[T], skip int, last T) error {
	bad := func() error {
		return errors.ErrInvalidArgument(ctx, errors.New("overwrite altered the retained log or its appended entry"))
	}
	next, stop := iter.Pull(child)
	defer stop()
	for old := range parent {
		if err := ctx.Err(); err != nil {
			return err
		}
		if skip > 0 {
			skip--
			continue
		}
		if entry, ok := next(); !ok || entry != old {
			return bad()
		}
	}
	if entry, ok := next(); !ok || entry != last {
		return bad()
	}
	if _, ok := next(); ok {
		return bad()
	}
	return ctx.Err()
}

// overwriteRegistry requires one equal decoded definition per original ID. Schemas, partition specs or sort orders may
// be reordered as a registry; Iceberg compares each definition's ordered fields, not just its ID or current projection.
func overwriteRegistry[T interface{ Equals(T) bool }](ctx context.Context, old, next []T, id func(T) int) error {
	bad := func() error {
		return errors.ErrInvalidArgument(ctx, errors.New("overwrite altered a table definition registry"))
	}
	if len(old) != len(next) {
		return bad()
	}
	pending := make(map[int]T, len(old))
	for _, v := range old {
		if err := ctx.Err(); err != nil {
			return err
		}
		k := id(v)
		if _, ok := pending[k]; ok {
			return bad()
		}
		pending[k] = v
	}
	for _, v := range next {
		if err := ctx.Err(); err != nil {
			return err
		}
		k := id(v)
		if prior, ok := pending[k]; !ok || !prior.Equals(v) {
			return bad()
		}
		delete(pending, k)
	}
	return nil
}

// overwriteHistory checks the decoded snapshot and ref inventories without reading historical files. Snapshot order
// is immaterial. The current snapshot must have a fresh list; its ID was checked by the caller.
func overwriteHistory(ctx context.Context, parent, child table.Metadata, added *table.Snapshot) error {
	bad := func() error {
		return errors.ErrInvalidArgument(ctx, errors.New("overwrite altered retained snapshots or named references"))
	}
	old := parent.Snapshots()
	pending := make(map[int64]table.Snapshot, len(old))
	for _, s := range old {
		if err := ctx.Err(); err != nil {
			return err
		}
		if s.ManifestList == added.ManifestList {
			return errors.ErrInvalidArgument(ctx, errors.New("overwrite list reuses a retained snapshot's list"))
		}
		if _, ok := pending[s.SnapshotID]; ok {
			return bad()
		}
		pending[s.SnapshotID] = s
	}
	found := false
	for _, s := range child.Snapshots() {
		if err := ctx.Err(); err != nil {
			return err
		}
		if s.SnapshotID == added.SnapshotID && !found {
			found = true
			continue
		}
		if prior, ok := pending[s.SnapshotID]; !ok || !prior.Equals(s) {
			return bad()
		}
		delete(pending, s.SnapshotID)
	}
	if !found || len(pending) != 0 {
		return bad()
	}
	refs := make(map[string]table.SnapshotRef)
	for name, ref := range parent.Refs() {
		if err := ctx.Err(); err != nil {
			return err
		}
		if name == table.MainBranch {
			ref.SnapshotID = added.SnapshotID
		}
		refs[name] = ref
	}
	for name, ref := range child.Refs() {
		if err := ctx.Err(); err != nil {
			return err
		}
		if prior, ok := refs[name]; !ok || !prior.Equals(ref) {
			return bad()
		}
		delete(refs, name)
	}
	if len(refs) != 0 {
		return bad()
	}
	return ctx.Err()
}

// manifest checks the overwrite-specific creating snapshot and sequence after the walker's sequence range check.
func (g *overwriteGraph) manifest(ctx context.Context, m ice.ManifestFile) error {
	s := g.meta.CurrentSnapshot()
	if g.startSeq != nil && m.MinSequenceNumber() != *g.startSeq ||
		g.child && (m.SnapshotID() != s.SnapshotID || m.SequenceNumber() != s.SequenceNumber) {
		return errors.ErrInvalidArgument(ctx, errors.New("manifest sequence or creating snapshot differs from overwrite"))
	}
	return nil
}

// entry collects a parent descriptor or requires a new addition or an exact projected tombstone. The manifest reader
// has already checked each file's sort order ID against the selected metadata.
func (g *overwriteGraph) entry(ctx context.Context, m ice.ManifestFile, spec *ice.PartitionSpec, e ice.ManifestEntry) error {
	s := g.meta.CurrentSnapshot()
	if g.room == 0 {
		return flatBound(ctx)
	}
	g.room--
	if !g.child && e.Status() == ice.EntryStatusDELETED {
		return nil
	}
	df := e.DataFile()
	fs := e.FileSequenceNumber()
	bad := func() error {
		return errors.ErrInvalidArgument(ctx, errors.New("file entry differs from complete overwrite delta"))
	}
	if fs == nil || e.DataSequenceNumber() < 0 || e.DataSequenceNumber() > *fs || *fs > m.SequenceNumber() || spec == nil {
		return bad()
	}
	f := overwriteFile{size: df.FileSizeBytes(), rows: df.Count(), spec: spec.ID(), dataSeq: e.DataSequenceNumber(), fileSeq: *fs}
	if order := df.SortOrderID(); order != nil {
		if g.child && e.Status() == ice.EntryStatusADDED && *order != 0 {
			return bad()
		}
		f.sortID = f.sortID.Set(*order)
	}
	part := df.Partition()
	if spec.NumFields() != 0 {
		if spec.NumFields() != 1 || len(part) != 1 {
			return bad()
		}
		field := spec.Field(0)
		value, present := part[field.FieldID]
		if _, identity := field.Transform.(ice.IdentityTransform); !identity || !present {
			return bad()
		}
		f.field = field.FieldID
		if value != nil {
			v, k, ok := identityValue(value)
			if !ok {
				return bad()
			}
			f.value, f.kind = f.value.Set(v), k
		}
	} else if len(part) != 0 {
		return bad()
	}
	path := df.FilePath()
	if !g.child {
		g.live[path] = f
		if g.descriptors != nil {
			g.descriptors[path] = df
		}
		if g.capture != nil {
			*g.capture = append(*g.capture, e)
		}
		return nil
	}
	if e.SnapshotID() != s.SnapshotID {
		return bad()
	}
	switch e.Status() {
	case ice.EntryStatusADDED:
		want := s.SequenceNumber
		if g.startSeq != nil {
			want = *g.startSeq
		}
		if f.dataSeq != want || f.fileSeq != s.SequenceNumber {
			return bad()
		}
	case ice.EntryStatusDELETED:
		if original, ok := g.live[path]; !ok || f != original {
			return bad()
		}
		if !sameDescriptor(g.descriptors[path], df) {
			return bad()
		}
		delete(g.live, path)
		delete(g.descriptors, path)
	default:
		return bad()
	}
	return nil
}
