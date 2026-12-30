package tableio

import (
	"bytes"
	"crypto/sha256"
	"io"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
	"uuid"

	ice "github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/staging"
	"github.com/element-of-surprise/iceflow/service/model"
)

// FlatReplacementArgs describes a local whole-file overwrite, not an admitted transaction.
type FlatReplacementArgs struct {
	// Parent is the exact current flat graph to replace, under ReadFlatImage's ownership and bounds.
	Parent FlatImageArgs
	// Schema is the complete proposed schema and must equal the parent's flat schema.
	Schema model.Schema
	// Rows holds every proposed survivor, including an explicit typed batch for an empty table.
	Rows model.Batch
	// Attempt supplies the prospective output namespace; this builder verifies no registration.
	Attempt model.AttemptKey
	// SnapshotID identifies the proposed native Iceberg snapshot, not an Iceflow snapshot.
	SnapshotID int64
	// TimestampMS is its proposed Unix timestamp in milliseconds.
	TimestampMS int64
	// Staging remains caller-owned. Temporary files made by this call are closed before it returns.
	Staging staging.Scope
	// FileBytes is the positive logical ceiling for each partition file, at most 4 MiB.
	FileBytes int64
}

// replacementSink limits stored Avro output bytes. It does not bound the native encoder's working memory.
type replacementSink struct {
	ctx  context.Context
	buf  bytes.Buffer
	room int64
}

// Write accepts the complete chunk or returns an error without adding any of it to the output.
func (s *replacementSink) Write(p []byte) (int, error) {
	if err := s.ctx.Err(); err != nil {
		return 0, err
	}
	if int64(len(p)) > s.room-int64(s.buf.Len()) {
		return 0, flatBound(s.ctx)
	}
	return s.buf.Write(p)
}

// replacementBuild assembles exactly one caller-owned image, accounting for every final object byte.
type replacementBuild struct {
	args  FlatReplacementArgs
	image FlatImageArgs
	room  int64
	used  map[string]bool
	modes map[int]columnMode
}

// columnMode selects which measured optional column metrics to include in a new manifest addition.
type columnMode struct {
	level metricLevel
	width int
	text  bool
}

// metricLevel controls presence independently of a string or binary field's optional truncation width.
type metricLevel uint8

const (
	columnBounds metricLevel = iota
	columnCounts
	columnNone
)

// replacementModes binds exact flat field names to stable IDs under the selected manifest schema. A column override
// precedes the default, but cannot mask an invalid default. Truncation does not shorten numeric, temporal or Boolean bounds.
func replacementModes(ctx context.Context, sc *ice.Schema, props ice.Properties) (map[int]columnMode, error) {
	def, err := parseColumnMode(ctx, props.Get(table.DefaultWriteMetricsModeKey, table.DefaultWriteMetricsModeDefault))
	if err != nil {
		return nil, err
	}
	modes := make(map[int]columnMode)
	for _, field := range sc.Fields() {
		mode := def
		if override, ok := props[table.MetricsModeColumnConfPrefix+"."+field.Name]; ok {
			mode, err = parseColumnMode(ctx, override)
			if err != nil {
				return nil, err
			}
		}
		if mode.width != 0 {
			switch field.Type.(type) {
			case ice.StringType:
				mode.text = true
			case ice.BinaryType:
			default:
				mode.width = 0
			}
		}
		if mode != (columnMode{}) {
			modes[field.ID] = mode
		}
	}
	return modes, nil
}

// parseColumnMode checks a writer setting independently of field names. A positive width is applied only
// when the selected physical field supports truncation; validation does not rewrite the stored property.
func parseColumnMode(ctx context.Context, value string) (columnMode, error) {
	mode := strings.ToLower(strings.TrimSpace(value))
	switch mode {
	case "none":
		return columnMode{level: columnNone}, nil
	case "counts":
		return columnMode{level: columnCounts}, nil
	case "full":
		return columnMode{}, nil
	}
	length, prefix := strings.CutPrefix(mode, "truncate(")
	length, suffix := strings.CutSuffix(length, ")")
	n, err := strconv.ParseUint(length, 10, strconv.IntSize-1)
	if !prefix || !suffix || err != nil || n == 0 {
		return columnMode{}, flatRefusal(ctx, "unsupported column metrics mode")
	}
	return columnMode{width: int(n)}, nil
}

// endpoint limits variable-width bounds to the configured bytes or Unicode scalars. A truncated lower prefix
// already covers the minimum. The upper prefix must advance; if it has no successor no upper bound is emitted.
// The returned bytes may share the immutable measured endpoint. A non-nil empty endpoint remains present.
func (m columnMode) endpoint(v []byte, upper bool) []byte {
	if m.width == 0 || len(v) <= m.width {
		return v
	}
	end := m.width
	if m.text {
		end = 0
		for i := 0; i < m.width && end < len(v); i++ {
			_, n := utf8.DecodeRune(v[end:])
			end += n
		}
		if end == len(v) {
			return v
		}
	}
	if !upper {
		return v[:end:end]
	}
	for end > 0 {
		if !m.text {
			end--
			if v[end] < 255 {
				return append(slices.Clone(v[:end]), v[end]+1)
			}
			continue
		}
		r, n := utf8.DecodeLastRune(v[:end])
		end -= n
		if r == utf8.MaxRune {
			continue
		}
		next := r + 1
		if !utf8.ValidRune(next) {
			next = 0xe000
		}
		return utf8.AppendRune(slices.Clone(v[:end]), next)
	}
	return nil
}

// name chooses a fresh UUID and uses the catalog's own role-specific grammar. It never retries a collision.
func (b *replacementBuild) name(ctx context.Context, role catalog.ObjectRole) (string, error) {
	loc, err := b.image.Scope.IcebergOutput(ctx, b.image.Table.GetName(), b.args.Attempt, uuid.New(), role)
	if err != nil {
		return "", err
	}
	if b.used[loc] {
		return "", errors.ErrInvalidArgument(ctx, errors.New("replacement output name already in use"))
	}
	b.used[loc] = true
	return loc, nil
}

// add takes the completed bytes into the pending result and accounts for them exactly once.
func (b *replacementBuild) add(ctx context.Context, loc string, role catalog.ObjectRole, body []byte) (model.ObjectRef, error) {
	size := int64(len(body))
	if size <= 0 || size > b.room || len(b.image.Objects) >= 64 {
		return model.ObjectRef{}, flatBound(ctx)
	}
	ref := model.ObjectRef{Location: loc, Size: size, Digest: sha256.Sum256(body)}
	b.image.Objects = append(b.image.Objects, FlatImageObject{Object: catalog.ClosureObject{Role: role, Ref: ref}, Bytes: body})
	b.room -= size
	return ref, nil
}

// BuildFlatReplacement stages the supplied rows in their parent's schema and default partition spec, constructs
// one native v2 manifest with an addition per new partition file and a deletion per original live file, then a
// manifest list and child metadata. It requires a current parent snapshot, unchanged spec for every live input,
// and at most 128 input entries. A parent with no live files needs at least one proposed row; its historical
// tombstones are not deleted again. A live file's negative or undeclared positive sort ID is refused.
// A parent declaring table or partition statistics files is unsupported.
// Each deleted entry keeps the original descriptor and sequences; new files omit the sort ID.
// The result contains at most 64 current objects and 4 MiB of caller-owned bytes. No object is uploaded or name
// reserved. Temporary partition files are closed on success or failure; any refused cleanup remains with Staging
// and the call returns no image. Neither input rows, attempt authority, global name uniqueness nor final
// publication are established. [ReadFlatOverwrite] independently reopens the result.
func BuildFlatReplacement(ctx context.Context, a FlatReplacementArgs) (out FlatImageArgs, err error) {
	return buildReplacement(ctx, a, nil)
}

// buildReplacement stages either the parent's schema or, for a forward restore only, the checked source
// schema under an unpartitioned current layout. Both paths tombstone the current parent's live files.
func buildReplacement(ctx context.Context, a FlatReplacementArgs, source *FlatImageArgs) (out FlatImageArgs, err error) {
	var zero FlatImageArgs
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if a.FileBytes <= 0 || a.FileBytes > flatLimit || a.Staging == (staging.Scope{}) {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("invalid replacement staging scope or file byte ceiling"))
	}
	var old []ice.ManifestEntry
	trace := overwriteGraph{room: 128, live: make(map[string]overwriteFile), capture: &old}
	parent, err := readFlatImage(ctx, a.Parent, rewriteFields, &trace)
	if err != nil {
		return zero, err
	}
	if trace.meta.CurrentSnapshot() == nil || len(old) == 0 && a.Rows.NumRows() == 0 {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("replacement needs a current snapshot and files to add or remove"))
	}
	if source == nil && !parent.Schema.Equal(a.Schema) {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("replacement needs the same schema"))
	}
	spec := trace.meta.PartitionSpec()
	manifestSchema := trace.meta.CurrentSchema()
	if source != nil {
		if source.Scope != a.Parent.Scope || spec.NumFields() != 0 || parent.Schema.Equal(a.Schema) {
			return zero, flatRefusal(ctx, "evolved restore needs a distinct retained schema and unpartitioned current layout")
		}
		id := int(a.Schema.Wire().GetId())
		for _, s := range trace.meta.Schemas() {
			if s.ID == id {
				manifestSchema = s
				break
			}
		}
		selected, err := projectSchema(ctx, manifestSchema)
		if err != nil {
			return zero, err
		}
		if !selected.Equal(a.Schema) {
			return zero, flatRefusal(ctx, "historical schema not retained in current manifest registry")
		}
		parent.Schema, parent.Layout.schema = selected, selected
	}
	entries := make([]ice.ManifestEntry, 0, len(old))
	for _, e := range old {
		if int(e.DataFile().SpecID()) != spec.ID() {
			return zero, flatRefusal(ctx, "cannot merge a different input spec into the default manifest")
		}
		seq := e.DataSequenceNumber()
		entries = append(entries, ice.NewManifestEntry(ice.EntryStatusDELETED, &a.SnapshotID, &seq, e.FileSequenceNumber(), e.DataFile()))
	}
	b := replacementBuild{args: a, image: FlatImageArgs{Scope: a.Parent.Scope, Table: a.Parent.Table}, room: flatLimit, used: map[string]bool{}}
	b.modes, err = replacementModes(ctx, manifestSchema, trace.meta.Properties())
	if err != nil {
		return zero, err
	}
	var raw []byte
	for _, o := range a.Parent.Objects {
		b.used[o.Object.Ref.Location] = true
		if o.Object.Ref.Location == a.Parent.Table.GetMetadata().Location {
			raw = o.Bytes
		}
	}
	if source != nil {
		for _, o := range source.Objects {
			b.used[o.Object.Ref.Location] = true
		}
	}
	list, err := b.name(ctx, catalog.RoleIcebergManifestList)
	if err != nil {
		return zero, err
	}
	metaArgs := OverwriteMetadataArgs{Scope: b.image.Scope, Table: b.image.Table, Parent: raw,
		ManifestList: list, SnapshotID: a.SnapshotID, TimestampMS: a.TimestampMS}
	var meta []byte
	if source != nil {
		v, cause := restoreVersion(ctx, *source)
		if cause != nil {
			return zero, cause
		}
		meta, err = BuildRestoreMetadata(ctx, metaArgs, v)
	} else {
		meta, err = BuildOverwriteMetadata(ctx, metaArgs)
	}
	if err != nil {
		return zero, err
	}
	loc, err := b.name(ctx, catalog.RoleIcebergMetadata)
	if err != nil {
		return zero, err
	}
	ref, err := b.add(ctx, loc, catalog.RoleIcebergMetadata, meta)
	if err != nil {
		return zero, err
	}
	b.image.Table = b.image.Table.SetMetadata(ref)
	parent.Batch = a.Rows
	parts, err := parent.StagePartitions(ctx, a.Staging, a.FileBytes, 61)
	if err != nil {
		return zero, err
	}
	defer func() {
		for _, f := range parts {
			if cause := f.File.Close(context.WithoutCancel(ctx)); cause != nil {
				out, err = zero, errors.Join(err, cause)
			}
		}
	}()
	for _, part := range parts {
		entry, err := b.addData(ctx, spec, part)
		if err != nil {
			return zero, err
		}
		entries = append(entries, entry)
	}
	if err := b.manifests(ctx, trace, manifestSchema, entries, list); err != nil {
		return zero, err
	}
	return b.image, nil
}

// manifests encodes a single v2 data manifest and its list against the remaining image budget.
func (b *replacementBuild) manifests(ctx context.Context, g overwriteGraph, sc *ice.Schema, es []ice.ManifestEntry, list string) error {
	path, err := b.name(ctx, catalog.RoleIcebergManifest)
	if err != nil {
		return err
	}
	body := &replacementSink{ctx: ctx, room: b.room}
	m, err := ice.WriteManifest(path, body, 2, g.meta.PartitionSpec(), sc, b.args.SnapshotID, es)
	if err != nil {
		return replacementEncodeError(ctx, err)
	}
	if _, err := b.add(ctx, path, catalog.RoleIcebergManifest, body.buf.Bytes()); err != nil {
		return err
	}
	body = &replacementSink{ctx: ctx, room: b.room}
	prior, seq := g.meta.CurrentSnapshot().SnapshotID, g.meta.LastSequenceNumber()+1
	if err := ice.WriteManifestList(2, body, b.args.SnapshotID, &prior, &seq, 0, []ice.ManifestFile{m}); err != nil {
		return replacementEncodeError(ctx, err)
	}
	if _, err := b.add(ctx, list, catalog.RoleIcebergManifestList, body.buf.Bytes()); err != nil {
		return err
	}
	return ctx.Err()
}

// replacementEncodeError preserves a sink's classified refusal and distinguishes native encoding failures.
func replacementEncodeError(ctx context.Context, err error) error {
	if _, ok := errors.AsType[errors.Error](err); ok || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	return errors.E(ctx, errors.CatStorage, errors.TypeObjectUnavailable, err)
}

// addData checks the staged file's length and digest and emits its entry with the supplied file-local metrics,
// including allowed scalar bounds, measured NaN counts and the first page offset of every nonempty row group.
func (b *replacementBuild) addData(ctx context.Context, spec ice.PartitionSpec, part FlatPartitionFile) (ice.ManifestEntry, error) {
	if part.Content.Size <= 0 || part.Content.Size > b.room {
		return nil, flatBound(ctx)
	}
	loc, err := b.name(ctx, catalog.RoleData)
	if err != nil {
		return nil, err
	}
	// Read one byte past the declared size: a matching digest of a prefix is not a seal of the whole file.
	data := make([]byte, part.Content.Size+1)
	n, err := part.File.ReadAt(ctx, data, 0)
	if err != nil && err != io.EOF {
		return nil, err
	}
	if int64(n) != part.Content.Size || err != io.EOF {
		return nil, manifestCorrupt(ctx, errors.New("replacement data length differs from seal"))
	}
	ref, err := b.add(ctx, loc, catalog.RoleData, data[:n:n])
	if err != nil {
		return nil, err
	}
	if ref.Digest != part.Content.SHA256 {
		return nil, manifestCorrupt(ctx, errors.New("replacement data differs from seal"))
	}
	var partition map[int]any
	if part.PartitionField != 0 {
		partition = map[int]any{part.PartitionField: nil}
		if part.Identity.IsSet() {
			v := part.Identity.V()
			switch part.kind {
			case boolIdentity:
				if v != 0 && v != 1 {
					return nil, errors.ErrInvalidArgument(ctx, errors.New("Boolean identity partition value is out of range"))
				}
				partition[part.PartitionField] = v == 1
			case intIdentity, dateIdentity:
				if int64(int32(v)) != v {
					return nil, errors.ErrInvalidArgument(ctx, errors.New("int identity partition value is out of range"))
				}
				partition[part.PartitionField] = int32(v)
				if part.kind == dateIdentity {
					partition[part.PartitionField] = ice.Date(v)
				}
			case longIdentity:
				partition[part.PartitionField] = v
			case timeIdentity:
				partition[part.PartitionField] = ice.Time(v)
			case timestampIdentity:
				partition[part.PartitionField] = ice.Timestamp(v)
			default:
				return nil, flatRefusal(ctx, "unsupported replacement identity")
			}
		}
	}
	df, err := ice.NewDataFileBuilder(spec, ice.EntryContentData, loc, ice.ParquetFile, partition, nil, nil, part.Rows, ref.Size)
	if err != nil {
		return nil, replacementEncodeError(ctx, err)
	}
	lengths, values, nulls := map[int]int64{}, map[int]int64{}, map[int]int64{}
	var nans map[int]int64
	low, high := make(map[int][]byte), make(map[int][]byte)
	for id, metric := range part.Columns().All() {
		mode := b.modes[int(id)]
		if mode.level == columnNone {
			continue
		}
		if endpoint, ok := part.metrics.low[int(id)]; ok && mode.level == columnBounds {
			low[int(id)] = mode.endpoint(endpoint, false)
			if h := mode.endpoint(part.metrics.high[int(id)], true); h != nil {
				high[int(id)] = h
			}
		}
		lengths[int(id)], values[int(id)], nulls[int(id)] = metric.Bytes, metric.Values, metric.Nulls
		if metric.NaNs.IsSet() {
			if nans == nil {
				nans = make(map[int]int64)
			}
			nans[int(id)] = metric.NaNs.V()
		}
	}
	if part.metrics != nil {
		df.SplitOffsets(slices.Clone(part.metrics.splits))
	}
	d := df.ColumnSizes(lengths).ValueCounts(values).NullValueCounts(nulls).NaNValueCounts(nans).LowerBoundValues(low).UpperBoundValues(high).Build()
	return ice.NewManifestEntry(ice.EntryStatusADDED, nil, nil, nil, d), nil
}
