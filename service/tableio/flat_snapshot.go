package tableio

import (
	"crypto/sha256"

	iceberg "github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/isset"
	"google.golang.org/protobuf/proto"
)

// flatSource supplies one confirmed object from a caller-protected table closure, in the requested role.
// It must reject objects larger than limit before allocating for their contents, verify their bytes and close
// all handles before returning. A location alone is never authority to open a file or make a network request.
type flatSource func(ctx context.Context, location string, role catalog.ObjectRole, limit int64) ([]byte, error)

// flatSelection identifies a catalog-selected metadata file and its expected table UUID. Its current snapshot,
// not a mutable head or a snapshot selected by wall time, defines the scanned rows.
type flatSelection struct {
	id      model.TableID
	root    model.ObjectRef
	read    flatSource
	profile fieldProfile
}

// FlatTable holds a complete bounded table read. Schema preserves stable field IDs and logical requiredness;
// Batch uses that exact order and includes its result types even when the selected table is empty. Both own
// frozen data, not a cache handle or live registration. Neither is reusable proof of access.
type FlatTable struct {
	// Schema comes from the exact selected metadata file, not a schema inferred from result labels.
	Schema model.Schema
	// Batch contains every selected row under Schema, with no promised row order.
	Batch model.Batch
	// Layout is captured by ReadFlatTable from the selected metadata. An independently supplied image may omit it.
	Layout FlatLayout
}

// readFlatSnapshot materializes a complete small v2 table at one exact metadata file. It follows
// data manifests only, decodes live data by ID and checks manifest sizes and record counts against the files.
// One Boolean, integer or temporal identity must agree with every physical row, including nullness; it never prunes.
// At most 64 object reads, 4 MiB aggregate source bytes, 4096 rows and 4 MiB encoded output are admitted.
// Errors discard all rows. The source supplies access and lifetime protection; the result has no write authority.
func readFlatSnapshot(ctx context.Context, a flatSelection) (FlatTable, error) {
	return scanFlatSnapshot(ctx, a, nil)
}

// scanFlatSnapshot performs the complete read. An overwrite trace additionally requires statistics-free metadata
// and observes the parsed metadata and manifest entries.
func scanFlatSnapshot(ctx context.Context, a flatSelection, trace *overwriteGraph) (FlatTable, error) {
	budget := flatReadBudget{source: flatLimit, output: flatLimit}
	return scanFlatBudget(ctx, a, trace, &budget)
}

// flatReadBudget counts source bytes returned to the scanner and encoded batch bytes retained across serial scans.
// It does not account for decoder allocations, closure enumeration or physical memory.
type flatReadBudget struct {
	source int64
	output int
}

// flatRowLimit is the maximum row count across all live data files in one flat scan.
const flatRowLimit = 4096

// scanFlatBudget appends decoded groups directly to the result and charges only a successful scan. A failed
// later group, file or freeze discards the accumulated rows without changing the caller's budget. Before each
// data GET the remaining manifest row counts must still fit even at the minimum projected row size.
func scanFlatBudget(ctx context.Context, a flatSelection, trace *overwriteGraph, budget *flatReadBudget) (FlatTable, error) {
	return scanFlatRows(ctx, a, trace, budget, flatRowLimit)
}

// scanFlatRows additionally checks a caller's row ceiling against the complete planned inventory before the
// first data read. Actual decoded counts still have to match the inventory; the ceiling never truncates a scan.
func scanFlatRows(ctx context.Context, a flatSelection, trace *overwriteGraph, budget *flatReadBudget, rows int) (FlatTable, error) {
	plan, err := planFlatScan(ctx, a, trace, *budget)
	if err != nil {
		return FlatTable{}, err
	}
	if plan.rows > int64(rows) {
		return FlatTable{}, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted,
			errors.Join(errors.New("planned scan exceeds row limit"), errors.ErrPermanent))
	}
	out := &pb.Batch{Schema: plan.columns}
	left := plan.remaining
	pending := plan.rows
	for _, f := range plan.files {
		if err := ctx.Err(); err != nil {
			return FlatTable{}, err
		}
		if pending > int64(left.output/plan.minRow) {
			return FlatTable{}, flatBound(ctx)
		}
		err := plan.walkFile(ctx, a.read, f, left.output, func(b *pb.Batch, rowBytes int, _ bool) error {
			left.output -= rowBytes
			out.Rows = append(out.Rows, b.Rows...)
			return nil
		})
		if err != nil {
			return FlatTable{}, err
		}
		left.source -= f.size
		pending -= f.rows
	}
	if err := ctx.Err(); err != nil {
		return FlatTable{}, err
	}
	batch, err := model.FreezeBatch(ctx, out)
	if err != nil {
		return FlatTable{}, err
	}
	*budget = left
	return FlatTable{Schema: plan.layout.schema, Layout: plan.layout, Batch: batch}, nil
}

// flatScanPlan records the validated manifest inventory but retains no credential, reader or data bytes.
// remaining excludes the metadata reads and the one result schema of a complete materialized scan.
type flatScanPlan struct {
	layout    FlatLayout
	columns   *pb.ResultSchema
	minRow    int // Minimum encoded row including its Batch envelope, derived from the selected Iceberg fields.
	files     []parquetRef
	rows      int64
	remaining flatReadBudget
}

// planFlatScan reads metadata and manifests only. It opens no manifest if their combined declared lengths exceed
// the remaining source budget. The source receives no more than the catalog size for sized metadata or
// the list-declared size for each manifest. It checks all declared data file sizes, row counts and partition
// specs before allowing even the first data read. The current schema must fit the scan's field limit before
// projection copies any of its fields. A rewrite trace requires native metadata deletion to be disabled
// before traversing manifests; read-only scans do not consult that write setting. The inventory grants no access.
func planFlatScan(ctx context.Context, a flatSelection, trace *overwriteGraph, budget flatReadBudget) (flatScanPlan, error) {
	var zero flatScanPlan
	if a.id.IsZero() || a.root.Location == "" || a.root.Size < 0 || a.read == nil {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("incomplete flat snapshot selection"))
	}
	remaining, reads := budget.source, 0
	get := func(loc string, role catalog.ObjectRole, size int64) ([]byte, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if reads >= 64 || remaining <= 0 || size > remaining {
			return nil, flatBound(ctx)
		}
		reads++
		limit := remaining
		if size > 0 {
			limit = size
		}
		b, err := a.read(ctx, loc, role, limit)
		if err != nil {
			return nil, err
		}
		if int64(len(b)) > remaining {
			return nil, flatBound(ctx)
		}
		remaining -= int64(len(b))
		return b, nil
	}
	raw, err := get(a.root.Location, catalog.RoleIcebergMetadata, a.root.Size)
	if err != nil {
		return zero, err
	}
	if a.root.Size > 0 && a.root.Size != int64(len(raw)) || sha256.Sum256(raw) != a.root.Digest {
		return zero, manifestCorrupt(ctx, errors.New("selected metadata differs from catalog reference"))
	}
	a.root.Size = int64(len(raw))
	meta, err := table.ParseMetadataBytes(raw)
	if err != nil {
		return zero, manifestCorrupt(ctx, err)
	}
	if meta.TableUUID().String() != a.id.String() || meta.CurrentSchema() == nil {
		return zero, manifestCorrupt(ctx, errors.New("selected metadata lacks its expected table or schema"))
	}
	if meta.FormatVersion() != 2 {
		return zero, flatRefusal(ctx, "expected v2 table")
	}
	if err := checkWatermarks(ctx, meta, raw); err != nil {
		return zero, err
	}
	profile := a.profile
	if trace != nil {
		if err := refuseStatistics(ctx, meta); err != nil {
			return zero, err
		}
		profile = rewriteFields
	}
	schema := meta.CurrentSchema()
	if schema.NumFields() == 0 || schema.NumFields() > 64 {
		return zero, flatBound(ctx)
	}
	target, err := projectFields(ctx, schema, profile)
	if err != nil {
		return zero, err
	}
	fields := target.Wire().Fields
	spec := meta.PartitionSpec()
	column, err := partitionColumn(ctx, &spec, fields)
	if err != nil {
		return zero, err
	}
	layout := FlatLayout{table: a.id, metadata: a.root, schema: target, spec: spec.ID(), column: column,
		void: column == -1 && spec.NumFields() != 0}
	if column >= 0 {
		layout.field = spec.Field(0).FieldID
	}
	out := &pb.Batch{Schema: &pb.ResultSchema{}}
	for _, f := range fields {
		out.Schema.Columns = append(out.Schema.Columns, &pb.ResultColumn{Label: f.Name, Type: f.Type})
	}
	n := proto.Size(out)
	if n > budget.output {
		return zero, flatBound(ctx)
	}
	snap := meta.CurrentSnapshot()
	if snap != nil {
		layout.snapshot = layout.snapshot.Set(snap.SnapshotID)
	}
	if trace != nil {
		if err := metadataDeletionMode(ctx, meta.Properties().Get(table.MetadataDeleteAfterCommitEnabledKey, "false")); err != nil {
			return zero, err
		}
		trace.meta = meta
	}
	plan := flatScanPlan{layout: layout, columns: out.Schema, minRow: minimumRowBytes(fields), remaining: flatReadBudget{remaining, budget.output - n}}
	if snap == nil {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		return plan, nil
	}
	files, err := walkSnapshotFiles(ctx, meta, snap.SnapshotID, func(_ context.Context, loc string, size int64) ([]byte, error) {
		if loc == snap.ManifestList {
			return get(loc, catalog.RoleIcebergManifestList, size)
		}
		return get(loc, catalog.RoleIcebergManifest, size)
	}, manifestWalk{objects: 64 - reads, manifestReads: -1, manifestBytes: remaining, bound: flatBound, trace: trace})
	if err != nil {
		return zero, err
	}
	var size, rows int64
	if len(files.data) > 64-reads {
		return zero, flatBound(ctx)
	}
	for i, f := range files.data {
		physical := meta.PartitionSpecByID(int(f.spec))
		if physical == nil || !(spec.IsUnpartitioned() && physical.IsUnpartitioned() || physical.Equals(spec)) {
			return zero, flatRefusal(ctx, "partition evolution outside flat scan profile")
		}
		if column >= 0 {
			kind, ok := fieldIdentity(fields[column].Type.GetPrimitive())
			if !ok || f.key != spec.Field(0).FieldID || f.nullSource == 0 && f.kind != kind {
				return zero, flatRefusal(ctx, "missing or unsupported identity partition value")
			}
			var identity isset.Int64
			if column >= 0 && f.nullSource == 0 {
				identity = identity.Set(f.long)
			}
			if i == 0 {
				plan.layout.identity, plan.layout.kind = identity, f.kind
			}
			if int(f.spec) != spec.ID() || identity != plan.layout.identity {
				plan.layout.mixedFiles = true
			}
		}
		if f.size > remaining-size || f.rows > flatRowLimit-rows {
			return zero, flatBound(ctx)
		}
		size, rows = size+f.size, rows+f.rows
	}
	plan.files, plan.rows, plan.remaining.source = files.data, rows, remaining
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	return plan, nil
}

// readFile loads only f under its caller's current protection. Its caller selects f from this plan's inventory.
// A successful batch owns every decoded row, fits room encoded row bytes and has passed file length, row count
// and partition checks. It returns the rows' exact encoded charge on success and zero on failure. If even the
// minimum encoding of the declared rows exceeds room, it performs no data GET.
func (p flatScanPlan) readFile(ctx context.Context, read flatSource, f parquetRef, room int) (*pb.Batch, int, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	if f.rows > int64(room/p.minRow) {
		return nil, 0, flatBound(ctx)
	}
	var out pb.Batch
	var used int
	err := p.walkFile(ctx, read, f, room, func(b *pb.Batch, rowBytes int, _ bool) error {
		used += rowBytes
		out.Schema = b.Schema
		out.Rows = append(out.Rows, b.Rows...)
		return nil
	})
	if err != nil {
		return nil, 0, err
	}
	return &out, used, nil
}

// walkFile gets one verified file and validates the physical partition of each group before exposing its rows.
// It lends the decoder room encoded row bytes for the whole file. With none left, a manifest-declared nonempty
// file is refused before its GET. The declared count must match the footer before the first visit.
func (p flatScanPlan) walkFile(ctx context.Context, read flatSource, f parquetRef, room int, visit groupVisit) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if room == 0 && f.rows > 0 {
		return flatBound(ctx)
	}
	data, err := read(ctx, f.path, catalog.RoleData, f.size)
	if err != nil {
		return err
	}
	if int64(len(data)) != f.size {
		return manifestCorrupt(ctx, errors.New("Parquet size differs from manifest"))
	}
	return walkParquet(ctx, data, p.layout.schema, f, room, func(b *pb.Batch, rowBytes int, last bool) error {
		if column := p.layout.column; column >= 0 {
			for _, row := range b.Rows {
				v := row.Values[column]
				value := v.GetInteger()
				switch f.kind {
				case boolIdentity:
					value = booleanRank(v.GetBoolean())
				case dateIdentity, timeIdentity, timestampIdentity:
					value = v.GetTemporal()
				}
				if (v.GetNull() != nil) != (f.nullSource != 0) || v.GetNull() == nil && value != f.long {
					return manifestCorrupt(ctx, errors.New("physical field differs from manifest identity partition"))
				}
			}
		}
		return visit(b, rowBytes, last)
	})
}

// fieldIdentity binds an identity to the selected logical type without promoting the manifest's native tuple.
func fieldIdentity(kind pb.PrimitiveType) (identityKind, bool) {
	switch kind {
	case pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN:
		return boolIdentity, true
	case pb.PrimitiveType_PRIMITIVE_TYPE_INT32:
		return intIdentity, true
	case pb.PrimitiveType_PRIMITIVE_TYPE_INT64:
		return longIdentity, true
	case pb.PrimitiveType_PRIMITIVE_TYPE_DATE:
		return dateIdentity, true
	case pb.PrimitiveType_PRIMITIVE_TYPE_TIME:
		return timeIdentity, true
	case pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP, pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ:
		return timestampIdentity, true
	}
	return 0, false
}

// partitionColumn returns the source position for a supported scalar identity, or -1 when unpartitioned.
// It binds by Iceberg source field ID, never by partition name, physical position or path.
func partitionColumn(ctx context.Context, spec *iceberg.PartitionSpec, fields []*pb.Field) (int, error) {
	if spec.IsUnpartitioned() {
		return -1, nil
	}
	if spec.NumFields() == 1 {
		p := spec.Field(0)
		if _, ok := p.Transform.(iceberg.IdentityTransform); ok && len(p.SourceIDs) == 1 && p.FieldID > 0 {
			for i, f := range fields {
				if _, ok := fieldIdentity(f.Type.GetPrimitive()); int(f.Id) == p.SourceIDs[0] && ok {
					return i, nil
				}
			}
		}
	}
	return -1, flatRefusal(ctx, "expected an unpartitioned table or one Boolean, integer or temporal identity partition")
}
