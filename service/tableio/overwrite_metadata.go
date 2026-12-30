package tableio

import (
	"crypto/sha256"
	"encoding/json"
	"math"

	"github.com/apache/iceberg-go/table"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// OverwriteMetadataArgs supplies a trusted writer's selected parent bytes and proposed child identity. The caller
// owns the inputs and must not modify them during [BuildOverwriteMetadata].
type OverwriteMetadataArgs struct {
	// Scope defines managed metadata and manifest-list names for Table, not an account credential.
	Scope catalog.Scope
	// Table supplies the expected table UUID and exact parent metadata location and digest.
	Table model.ImTable
	// Parent is the complete native v2 metadata JSON at that reference. An unknown reference length is allowed.
	Parent []byte
	// ManifestList is a proposed, canonical table manifest-list location distinct from the parent's snapshot lists.
	ManifestList string
	// SnapshotID is a positive ID neither defined by a retained snapshot nor named by one as its parent.
	SnapshotID int64
	// TimestampMS is the child timestamp in Unix milliseconds; it must not precede the parent metadata update.
	TimestampMS int64
}

// BuildOverwriteMetadata constructs caller-owned native v2 metadata JSON with one overwrite snapshot on main.
// It verifies the supplied parent bytes, UUID and scope, retains the latest schema for the child, and advances
// the metadata's last sequence number once without dropping main's retention settings. It refuses to reuse
// an expired snapshot ID still visible in a retained parent link. The main ref update
// appends the new snapshot ID and TimestampMS to the snapshot log at that metadata update time. Both input and result
// are limited to 4 MiB; that is not a native allocation bound. The parent must pass the flat reader's structural
// name and allocation watermark checks, every snapshot-log entry must name a retained snapshot, and the
// parent may not name itself as a previous metadata file, even in an entry this update would trim.
// A parent declaring table or partition statistics, or automatic metadata deletion other than exact false, is unsupported.
// Failure returns no bytes.
// This is a local format operation over trusted writer inputs, not
// admission or a publication fence: it neither opens nor verifies the manifest list, validates the row changes,
// allocates globally unique IDs, checks an attempt registration nor writes any object.
func BuildOverwriteMetadata(ctx context.Context, args OverwriteMetadataArgs) ([]byte, error) {
	return buildSnapshotMetadata(ctx, args, table.OpOverwrite, nil)
}

// BuildCompactionMetadata declares a native v2 replace snapshot on main with the parent's current schema,
// subject to [BuildOverwriteMetadata]'s identity, history and size checks. The operation declares that the
// logical rows have not changed. This metadata-only step does not verify that declaration, check a manifest
// or authorize any upload, catalog update or deletion.
func BuildCompactionMetadata(ctx context.Context, args OverwriteMetadataArgs) ([]byte, error) {
	return buildSnapshotMetadata(ctx, args, table.OpReplace, nil)
}

// buildSnapshotMetadata retains the current head's sequence history, refs and registries. Only forward restore
// supplies a historical schema; compaction never changes it.
func buildSnapshotMetadata(ctx context.Context, args OverwriteMetadataArgs, op table.Operation, source *RestoreVersion) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	ref, name := args.Table.GetMetadata(), args.Table.GetName()
	if !args.Scope.MatchesTableObject(ref.Location, name, catalog.RoleIcebergMetadata, "") ||
		!args.Scope.MatchesTableObject(args.ManifestList, name, catalog.RoleIcebergManifestList, "") ||
		args.Table.GetID().IsZero() || args.SnapshotID <= 0 || args.TimestampMS <= 0 {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("invalid overwrite parent or proposed child identity"))
	}
	if len(args.Parent) > flatLimit {
		return nil, flatBound(ctx)
	}
	if ref.Size < 0 || ref.Size > 0 && ref.Size != int64(len(args.Parent)) || sha256.Sum256(args.Parent) != ref.Digest {
		return nil, manifestCorrupt(ctx, errors.New("overwrite parent metadata differs from selected reference"))
	}
	meta, err := table.ParseMetadataBytes(args.Parent)
	if err != nil {
		return nil, manifestCorrupt(ctx, err)
	}
	if meta.TableUUID().String() != args.Table.GetID().String() {
		return nil, manifestCorrupt(ctx, errors.New("overwrite parent metadata belongs to another table"))
	}
	if meta.FormatVersion() != 2 || meta.CurrentSchema() == nil || meta.CurrentSnapshot() == nil {
		return nil, flatRefusal(ctx, "overwrite metadata needs a v2 parent with a current schema and snapshot")
	}
	if err := checkCurrentHistory(ctx, meta, args.Parent); err != nil {
		return nil, err
	}
	if _, err := previousFileCount(ctx, meta, ref.Location); err != nil {
		return nil, err
	}
	if err := refuseStatistics(ctx, meta); err != nil {
		return nil, err
	}
	if err := metadataDeletionMode(ctx, meta.Properties().Get(table.MetadataDeleteAfterCommitEnabledKey, "false")); err != nil {
		return nil, err
	}
	if args.TimestampMS < meta.LastUpdatedMillis() || meta.LastSequenceNumber() < 0 || meta.LastSequenceNumber() == math.MaxInt64 {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("overwrite timestamp or next sequence unavailable"))
	}
	if err := checkUnusedSnapshot(ctx, meta, args.SnapshotID, args.ManifestList); err != nil {
		return nil, err
	}
	b, err := table.MetadataBuilderFromBase(meta, ref.Location)
	if err != nil {
		return nil, manifestCorrupt(ctx, err)
	}
	schema, parent := meta.CurrentSchema().ID, meta.CurrentSnapshot().SnapshotID
	if source != nil {
		history, err := restoreMetadataSource(ctx, args, meta, *source)
		if err != nil {
			return nil, err
		}
		schema = history.CurrentSchema().ID
		if err := b.SetCurrentSchemaID(schema); err != nil {
			return nil, manifestCorrupt(ctx, err)
		}
	}
	s := &table.Snapshot{SnapshotID: args.SnapshotID, ParentSnapshotID: &parent, SequenceNumber: meta.LastSequenceNumber() + 1,
		TimestampMs: args.TimestampMS, ManifestList: args.ManifestList, SchemaID: &schema, Summary: &table.Summary{Operation: op}}
	if err := b.AddSnapshot(s); err != nil {
		return nil, errors.ErrInvalidArgument(ctx, err)
	}
	if err := b.NewRetainingSnapshotRefUpdate(table.MainBranch, s.SnapshotID, table.BranchRef).Apply(b); err != nil {
		return nil, errors.ErrInvalidArgument(ctx, err)
	}
	next, err := b.Build()
	if err != nil {
		return nil, errors.ErrInvalidArgument(ctx, err)
	}
	data, err := json.Marshal(next)
	if err != nil {
		return nil, errors.E(ctx, errors.CatInternal, errors.TypeInternal, err)
	}
	if len(data) > flatLimit {
		return nil, flatBound(ctx)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return data, nil
}

// checkUnusedSnapshot checks a proposed ID against definitions and parent links in one selected version.
// When the new manifest list name is known, it must also be unused by that history.
func checkUnusedSnapshot(ctx context.Context, meta table.Metadata, id int64, list string) error {
	for _, s := range meta.Snapshots() {
		if err := ctx.Err(); err != nil {
			return err
		}
		if s.SnapshotID == id || s.ParentSnapshotID != nil && *s.ParentSnapshotID == id || list != "" && s.ManifestList == list {
			return errors.ErrInvalidArgument(ctx, errors.New("proposed snapshot or list reuses retained history"))
		}
	}
	return nil
}
