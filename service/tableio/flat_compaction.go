package tableio

import (
	ice "github.com/apache/iceberg-go"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// FlatCompactionArgs describes an exact parent and a caller-owned staged file, not a maintenance permit.
type FlatCompactionArgs struct {
	// Parent contains the exact old graph under [ReadFlatImage]'s trust and ownership rules.
	Parent FlatImageArgs
	// File is a sealed output of [FlatTable.StagePartition]; the caller always retains cleanup.
	File FlatPartitionFile
	// Attempt selects prospective new object names; it is not checked against a registration.
	Attempt model.AttemptKey
	// SnapshotID is the proposed new positive native snapshot ID.
	SnapshotID int64
	// TimestampMS is the proposed metadata update time in Unix milliseconds.
	TimestampMS int64
}

// BuildFlatCompaction constructs and reopens a local Iceberg v2 replace snapshot. At least two live
// files within one default-spec partition are replaced by one containing the same nonempty typed row bag. The new file's
// data sequence is the starting snapshot's; its file sequence is the new commit's. Tombstones retain their
// original descriptors and sequences. Staged column metrics must belong to the same sealed bytes, and replay checks
// the emitted metrics against the Parquet file. No files are closed, removed or uploaded, no names are reserved and
// no writer authority or currentness is established. The file and byte counters describe verified input and output
// Parquet files, not physical I/O or reclaimed storage. Failure returns an empty image.
func BuildFlatCompaction(ctx context.Context, a FlatCompactionArgs) (FlatImageArgs, error) {
	var zero FlatImageArgs
	var old []ice.ManifestEntry
	trace := overwriteGraph{room: 128, live: make(map[string]overwriteFile), capture: &old}
	parent, err := readFlatImage(ctx, a.Parent, rewriteFields, &trace)
	if err != nil {
		return zero, err
	}
	if err := compactLayout(ctx, trace.meta); err != nil {
		return zero, err
	}
	spec, f := trace.meta.PartitionSpec(), a.File
	layout := parent.Layout
	if len(old) < 2 || f.Table != a.Parent.Table.GetID() || f.Metadata != a.Parent.Table.GetMetadata() ||
		layout.mixedFiles || f.SpecID != spec.ID() || f.PartitionField != layout.field || f.Identity != layout.identity ||
		f.Identity.IsSet() && f.kind != layout.kind || f.Rows <= 0 || f.Rows != int64(parent.Batch.NumRows()) {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("compaction file differs from the selected input layout or count"))
	}
	b := replacementBuild{image: FlatImageArgs{Scope: a.Parent.Scope, Table: a.Parent.Table}, room: flatLimit, used: map[string]bool{},
		args: FlatReplacementArgs{Attempt: a.Attempt, SnapshotID: a.SnapshotID}}
	if f.metrics != nil && f.metrics.seal != f.Content {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("compaction metrics belong to different sealed content"))
	}
	b.modes, err = replacementModes(ctx, trace.meta.CurrentSchema(), trace.meta.Properties())
	if err != nil {
		return zero, err
	}
	var raw []byte
	for _, o := range a.Parent.Objects {
		b.used[o.Object.Ref.Location] = true
		if o.Object.Ref.Location == f.Metadata.Location {
			raw = o.Bytes
		}
	}
	list, err := b.name(ctx, catalog.RoleIcebergManifestList)
	if err != nil {
		return zero, err
	}
	meta, err := BuildCompactionMetadata(ctx, OverwriteMetadataArgs{Scope: b.image.Scope, Table: b.image.Table,
		Parent: raw, ManifestList: list, SnapshotID: a.SnapshotID, TimestampMS: a.TimestampMS})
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
	add, err := b.addData(ctx, spec, f)
	if err != nil {
		return zero, err
	}
	start := trace.meta.CurrentSnapshot().SequenceNumber
	entries := []ice.ManifestEntry{ice.NewManifestEntry(ice.EntryStatusADDED, nil, &start, nil, add.DataFile())}
	var inputBytes int64
	for _, e := range old {
		inputBytes += e.DataFile().FileSizeBytes()
		seq := e.DataSequenceNumber()
		entries = append(entries, ice.NewManifestEntry(ice.EntryStatusDELETED, &a.SnapshotID, &seq, e.FileSequenceNumber(), e.DataFile()))
	}
	if err := b.manifests(ctx, trace, trace.meta.CurrentSchema(), entries, list); err != nil {
		return zero, err
	}
	if _, err := ReadFlatCompaction(ctx, a.Parent, b.image); err != nil {
		return zero, err
	}
	files, err := context.Meter(ctx).Int64Counter("iceflow.compaction.preview.files", metric.WithUnit("{file}"),
		metric.WithDescription("Input and output data files in verified local compaction images returned by the builder"))
	if err != nil {
		return zero, errors.E(ctx, errors.CatInternal, errors.TypeInternal, err)
	}
	bytes, err := context.Meter(ctx).Int64Counter("iceflow.compaction.preview.bytes", metric.WithUnit("By"),
		metric.WithDescription("Parquet bytes in verified local compaction inputs and outputs"))
	if err != nil {
		return zero, errors.E(ctx, errors.CatInternal, errors.TypeInternal, err)
	}
	input, output := metric.WithAttributes(attribute.String("role", "input")), metric.WithAttributes(attribute.String("role", "output"))
	files.Add(ctx, int64(len(old)), input)
	files.Add(ctx, 1, output)
	bytes.Add(ctx, inputBytes, input)
	bytes.Add(ctx, f.Content.Size, output)
	return b.image, nil
}

// ReadFlatCompaction checks a direct local replace transition independently of its builder. It requires one
// new live file for at least two old ones, the same nonempty row bag, a manifest declaring the selected schema,
// the starting snapshot's data sequence and the new file sequence. It checks [ReadFlatOverwrite]'s projected
// tombstones, optional file metrics, retained registries and history. It proves no live availability or authority.
func ReadFlatCompaction(ctx context.Context, parent, child FlatImageArgs) (FlatTable, error) {
	return readFlatOverwrite(ctx, parent, child, overwriteCheck{compact: true})
}
