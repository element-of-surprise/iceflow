package tableio

import (
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/staging"
	"github.com/element-of-surprise/iceflow/service/model"
)

// FlatRestoreArgs selects two caller-owned exact images and the prospective child of Current. The caller must
// establish catalog provenance and maintain the images unchanged during the call.
type FlatRestoreArgs struct {
	// Current is the only permitted overwrite parent.
	Current FlatImageArgs
	// Source supplies the entire final row bag, never the overwrite parent or a replacement catalog entry.
	Source FlatImageArgs
	// Attempt supplies the prospective output namespace, not verified writer authority.
	Attempt model.AttemptKey
	// SnapshotID is the proposed new native snapshot ID.
	SnapshotID int64
	// TimestampMS is the proposed new native metadata time in Unix milliseconds.
	TimestampMS int64
	// Staging remains caller-owned, including any pending cleanup.
	Staging staging.Scope
	// FileBytes is the positive per-file logical byte ceiling, at most 4 MiB.
	FileBytes int64
}

// validate checks both inventories for conflicting object identities and requires usable staging before decoding.
func (a FlatRestoreArgs) validate(ctx context.Context) error {
	if a.Staging == (staging.Scope{}) || a.FileBytes <= 0 || a.FileBytes > flatLimit {
		return errors.ErrInvalidArgument(ctx, errors.New("flat restore requires bounded staging"))
	}
	return CheckRestoreObjects(ctx, a.Current, a.Source)
}

// CheckRestoreObjects requires one scope, at most 64 uniquely named objects per image, and one digest, size and role per
// immutable name across both inventories. It neither hashes bytes nor checks closure, table identity, or ancestry.
func CheckRestoreObjects(ctx context.Context, current, source FlatImageArgs) error {
	return checkRestoreInventory(ctx, current, source, nil)
}

// checkRestoreInventory checks both input inventories and, if present, the child's scope, count and disjoint names.
// It reads only object declarations, not file contents.
func checkRestoreInventory(ctx context.Context, current, source FlatImageArgs, child *FlatImageArgs) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(current.Objects) > 64 || len(source.Objects) > 64 || child != nil && len(child.Objects) > 64 {
		return flatBound(ctx)
	}
	if current.Scope != source.Scope || child != nil && child.Scope != current.Scope {
		return errors.ErrInvalidArgument(ctx, errors.New("restore images require one scope"))
	}
	type declaration struct {
		object catalog.ClosureObject
		image  int
	}
	seen := make(map[string]declaration, len(current.Objects)+len(source.Objects))
	for i, image := range [][]FlatImageObject{current.Objects, source.Objects} {
		for _, o := range image {
			name := o.Object.Ref.Location
			if prior, ok := seen[name]; ok {
				if prior.object != o.Object {
					return manifestCorrupt(ctx, errors.New("restore images disagree on an immutable object"))
				}
				if prior.image == i {
					return errors.ErrInvalidArgument(ctx, errors.New("duplicate restore input file"))
				}
			}
			seen[name] = declaration{o.Object, i}
		}
	}
	if child != nil {
		for _, o := range child.Objects {
			if _, ok := seen[o.Object.Ref.Location]; ok {
				return errors.ErrInvalidArgument(ctx, errors.New("restore child reuses a file name"))
			}
			seen[o.Object.Ref.Location] = declaration{}
		}
	}
	return ctx.Err()
}

// restoreVersion finds the exact declared metadata in a bounded image. The registry check verifies its bytes;
// the complete image reader checks every role and rejects duplicate or unreachable objects.
func restoreVersion(ctx context.Context, image FlatImageArgs) (RestoreVersion, error) {
	for _, o := range image.Objects {
		if o.Object.Ref == image.Table.GetMetadata() {
			return RestoreVersion{Table: image.Table, Metadata: o.Bytes}, nil
		}
	}
	return RestoreVersion{}, errors.ErrInvalidArgument(ctx, errors.New("restore image lacks its selected metadata"))
}

// BuildFlatRestore builds a local direct overwrite of Current from the complete rows decoded from Source.
// Both selections must pass [CheckRestoreObjects] and [CheckRestoreRegistries] with the same current schema ID. The current
// default sort order must be unsorted; the writer does not sort historical rows. Before staging it refuses an ID
// defined by a historical snapshot or named as its parent. It reads
// back the overwrite against its current parent and compares the new rows, including duplicates, with Source.
// An error returns no image. No I/O follows a catalog location; local staging is bounded as in
// [BuildFlatReplacement]. This does not select an older schema, verify ancestry, evaluate current constraints,
// obtain an admission, upload files or authorize publication.
func BuildFlatRestore(ctx context.Context, a FlatRestoreArgs) (FlatImageArgs, error) {
	var zero FlatImageArgs
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if err := a.validate(ctx); err != nil {
		return zero, err
	}
	head, err := restoreVersion(ctx, a.Current)
	if err != nil {
		return zero, err
	}
	source, err := restoreVersion(ctx, a.Source)
	if err != nil {
		return zero, err
	}
	history, err := checkRestoreRegistries(ctx, head, source, true)
	if err != nil {
		return zero, err
	}
	if err := checkUnusedSnapshot(ctx, history, a.SnapshotID, ""); err != nil {
		return zero, err
	}
	rows, err := ReadFlatImage(ctx, a.Source)
	if err != nil {
		return zero, err
	}
	child, err := BuildFlatReplacement(ctx, FlatReplacementArgs{Parent: a.Current, Schema: rows.Schema, Rows: rows.Batch, Attempt: a.Attempt,
		SnapshotID: a.SnapshotID, TimestampMS: a.TimestampMS, Staging: a.Staging, FileBytes: a.FileBytes})
	if err != nil {
		return zero, err
	}
	if err := checkRestoreInventory(ctx, a.Current, a.Source, &child); err != nil {
		return zero, err
	}
	if _, err := readRestoreChild(ctx, a.Current, child, rows, overwriteCheck{sourceHistory: history}); err != nil {
		return zero, err
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	return child, nil
}

// ReadFlatRestore verifies a same-schema direct overwrite against two bounded, caller-owned input images.
// It checks the registry pair, rejects child names shared with either input and compares the complete source
// and child schemas and row bags. The child snapshot ID and manifest list must also be unused in historical
// metadata, including a snapshot ID still named as a parent. Neither input may list the child metadata name as a
// predecessor. The three inventory counts, scopes and child/input name collisions are checked before decoding
// any files. These comparisons establish neither ancestry nor publication authority.
func ReadFlatRestore(ctx context.Context, current, source, child FlatImageArgs) (FlatTable, error) {
	if err := checkRestoreInventory(ctx, current, source, &child); err != nil {
		return FlatTable{}, err
	}
	head, err := restoreVersion(ctx, current)
	if err != nil {
		return FlatTable{}, err
	}
	v, err := restoreVersion(ctx, source)
	if err != nil {
		return FlatTable{}, err
	}
	history, err := checkRestoreRegistries(ctx, head, v, true)
	if err != nil {
		return FlatTable{}, err
	}
	rows, err := ReadFlatImage(ctx, source)
	if err != nil {
		return FlatTable{}, err
	}
	return readRestoreChild(ctx, current, child, rows, overwriteCheck{sourceHistory: history})
}

// BuildEvolvedRestore constructs a local forward overwrite for an unpartitioned current table under a
// distinct, already-retained historical flat schema. The restrictions of [CheckRestoreObjects] and [BuildRestoreMetadata] apply.
// It stages the historical row bag, tombstones any current live files and reopens the local child with
// [ReadEvolvedRestore]. An empty current snapshot can be refilled from a nonempty source; no historical
// tombstones are repeated. This does not select a source, verify ancestry or constraints, or publish a restore.
func BuildEvolvedRestore(ctx context.Context, a FlatRestoreArgs) (FlatImageArgs, error) {
	var zero FlatImageArgs
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if err := a.validate(ctx); err != nil {
		return zero, err
	}
	rows, err := ReadFlatImage(ctx, a.Source)
	if err != nil {
		return zero, err
	}
	child, err := buildReplacement(ctx, FlatReplacementArgs{Parent: a.Current, Schema: rows.Schema, Rows: rows.Batch, Attempt: a.Attempt,
		SnapshotID: a.SnapshotID, TimestampMS: a.TimestampMS, Staging: a.Staging, FileBytes: a.FileBytes}, &a.Source)
	if err != nil {
		return zero, err
	}
	if err := checkRestoreInventory(ctx, a.Current, a.Source, &child); err != nil {
		return zero, err
	}
	if _, err := readEvolved(ctx, a.Current, a.Source, child, rows); err != nil {
		return zero, err
	}
	return child, nil
}

// ReadEvolvedRestore reopens three bounded caller-owned local images without any external I/O. It requires
// a direct whole-file replacement of current with source's exact decoded schema and row bag, retaining
// current registries and historical snapshots. Shared inputs must agree under [CheckRestoreObjects], and no child file may
// reuse a name in either input. Counts, scopes and child/input name collisions are checked before any file decode.
// The child metadata name may not appear in either input's predecessor log.
// It establishes no provenance, live authority or continued file availability.
func ReadEvolvedRestore(ctx context.Context, current, source, child FlatImageArgs) (FlatTable, error) {
	if err := checkRestoreInventory(ctx, current, source, &child); err != nil {
		return FlatTable{}, err
	}
	rows, err := ReadFlatImage(ctx, source)
	if err != nil {
		return FlatTable{}, err
	}
	return readEvolved(ctx, current, source, child, rows)
}

// readEvolved compares the independently decoded source with the result of a schema-aware overwrite walk.
func readEvolved(ctx context.Context, current, source, child FlatImageArgs, rows FlatTable) (FlatTable, error) {
	v, err := restoreVersion(ctx, source)
	if err != nil {
		return FlatTable{}, err
	}
	return readRestoreChild(ctx, current, child, rows, overwriteCheck{restore: &v})
}

// readRestoreChild checks an inventory-checked direct overwrite against the independently decoded source.
func readRestoreChild(ctx context.Context, current, child FlatImageArgs, rows FlatTable, check overwriteCheck) (FlatTable, error) {
	out, err := readFlatOverwrite(ctx, current, child, check)
	if err != nil {
		return FlatTable{}, err
	}
	same, err := out.Batch.SameRowBag(ctx, rows.Batch)
	if err != nil {
		return FlatTable{}, err
	}
	if !same || !out.Schema.Equal(rows.Schema) {
		return FlatTable{}, errors.ErrInvalidArgument(ctx, errors.New("restore child differs from historical image"))
	}
	return out, nil
}
