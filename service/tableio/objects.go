package tableio

import (
	"bytes"
	"io"
	"slices"
	"strings"

	"github.com/apache/iceberg-go/table"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/required"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/isset"
	"github.com/gostdlib/base/values/sizes"
)

// refuseStatistics rejects file references that the closure resolver cannot protect and the overwrite profile
// cannot inventory. Empty registries add no references. Neither registry's files are opened here.
func refuseStatistics(ctx context.Context, meta table.Metadata) error {
	for range meta.Statistics() {
		return manifestUnsupported(ctx)
	}
	for range meta.PartitionStatistics() {
		return manifestUnsupported(ctx)
	}
	return nil
}

// checkObjectLocation requires a location managed for this exact table, role and constraint before reading it.
func checkObjectLocation(ctx context.Context, s catalog.Scope, t model.TableName, loc string, role catalog.ObjectRole, key string) error {
	if !s.MatchesTableObject(loc, t, role, key) {
		return manifestCorrupt(ctx, errors.New("object location differs from its managed table, role or constraint"))
	}
	return nil
}

// tableObjects verifies one trusted table within limit remaining distinct objects, including its metadata root.
// It visits every snapshot listed in the exact metadata, not metadata-log or parent audit edges. It returns
// unique objects in location order only after all reads and closes succeed. With a resolution budget it checks each
// snapshot's unverified data files against the remaining GETs and bytes before opening any of them. It checks all
// live data paths for that snapshot against the managed table and data role, and all shared lengths against verified
// objects, before its first data GET. Manifests that share a live data file must agree on its row count; this does
// not verify that count against Parquet. It reserves one GET per retained snapshot list before opening indexes,
// even when two snapshots name the same location.
// For indexed tables it binds the manifest against the current bounded flat read schema, not the rewrite profile.
// Every location must match its managed table, role and (for indexes) constraint before I/O. Snapshot list
// locations are checked together before any index or snapshot is opened, including whether the distinct lists fit
// alongside the catalog-declared roots. Each distinct list keeps one object slot until first visited; index runs,
// manifests and data cannot consume slots needed by later lists. A later list must agree with verified roles and lengths
// and fit all its new manifest locations in the remaining distinct-object limit before any manifest in that list
// is read. All retained lists and their live entries must agree on the sequence assigned to each adding snapshot;
// distinct adding snapshots cannot share a positive sequence. It grants no access or deletion protection.
func tableObjects(ctx context.Context, reader *closureReader, scope catalog.Scope, t model.ImTable, limit int) ([]catalog.ClosureObject, error) {
	root, id := t.GetMetadata(), t.GetID()
	if reader.get == nil || root.Location == "" || root.Size < 0 || id.IsZero() {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("incomplete table object selection"))
	}
	for _, idx := range t.GetIndexes().All() {
		if idx.ConstraintID == "" || idx.Manifest.Location == "" || idx.Manifest.Size < 0 {
			return nil, manifestCorrupt(ctx, errors.New("incomplete index descriptor"))
		}
	}
	// observedObject retains a data file's declared row count only for this table walk.
	type observedObject struct {
		catalog.ClosureObject
		rows int64
	}
	objects := map[string]observedObject{}
	get := func(loc string, role catalog.ObjectRole, constraint string, size int64) ([]byte, error) {
		if err := checkObjectLocation(ctx, scope, t.GetName(), loc, role, constraint); err != nil {
			return nil, err
		}
		old, seen := objects[loc]
		if seen {
			if old.Role != role || size >= 0 && size != old.Ref.Size {
				return nil, manifestCorrupt(ctx, errors.New("inconsistent reference to shared object"))
			}
			if role == catalog.RoleIndexRun {
				return nil, nil
			}
		} else if len(objects) >= limit {
			return nil, objectLimit(ctx)
		}
		ref, data, err := readObject(ctx, reader, loc, role != catalog.RoleIndexRun, size)
		if err != nil {
			return nil, err
		}
		if seen && old.Ref != ref {
			return nil, manifestCorrupt(ctx, errors.New("shared immutable object changed"))
		}
		objects[loc] = observedObject{ClosureObject: catalog.ClosureObject{Ref: ref, Role: role}}
		return data, nil
	}
	expectedSize := int64(-1)
	if root.Size > 0 {
		expectedSize = root.Size
	}
	reader.releaseRoot(root.Size)
	b, err := get(root.Location, catalog.RoleIcebergMetadata, "", expectedSize)
	if err != nil {
		return nil, err
	}
	if objects[root.Location].Ref.Digest != root.Digest {
		return nil, manifestCorrupt(ctx, errors.New("Iceberg metadata differs from catalog digest"))
	}
	meta, err := table.ParseMetadataBytes(b)
	if err != nil {
		return nil, manifestCorrupt(ctx, err)
	}
	if meta.TableUUID().String() != id.String() {
		return nil, manifestCorrupt(ctx, errors.New("Iceberg metadata table UUID differs from catalog"))
	}
	if meta.FormatVersion() != 2 {
		return nil, manifestUnsupported(ctx)
	}
	inventory, err := checkedSnapshots(ctx, meta, b)
	if err != nil {
		return nil, err
	}
	if err := refuseStatistics(ctx, meta); err != nil {
		return nil, err
	}
	snapshots := inventory.snapshots
	if reader.left != nil {
		if len(snapshots) > reader.left.reads {
			return nil, objectLimit(ctx)
		}
		reader.left.reads -= len(snapshots)
	}
	listSlots := limit - len(objects) - t.GetIndexes().Len()
	lists := make(map[string]struct{})
	for _, snap := range snapshots {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := checkObjectLocation(ctx, scope, t.GetName(), snap.ManifestList, catalog.RoleIcebergManifestList, ""); err != nil {
			return nil, err
		}
		lists[snap.ManifestList] = struct{}{}
		if len(lists) > listSlots {
			return nil, objectLimit(ctx)
		}
	}
	if t.GetIndexes().Len() != 0 {
		schema, err := projectFields(ctx, meta.CurrentSchema(), scanFields)
		if err != nil {
			return nil, err
		}
		t = t.SetSchema(schema)
		var current isset.Int64
		if snap := meta.CurrentSnapshot(); snap != nil {
			current = current.Set(snap.SnapshotID)
		}
		for i, idx := range t.GetIndexes().All() {
			size := idx.Manifest.Size
			reader.releaseRoot(size)
			if size == 0 {
				size = -1
			}
			data, err := get(idx.Manifest.Location, catalog.RoleIndexManifest, idx.ConstraintID, size)
			if err != nil {
				return nil, indexReadError(ctx, err)
			}
			runs, err := catalog.DecodeIndexRuns(ctx, data, t, idx, current)
			if err != nil {
				return nil, err
			}
			later := t.GetIndexes().Len() - i - 1
			demand := reader.leafBudget(limit - len(objects) - later - len(lists))
			for _, run := range runs {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				if err := checkObjectLocation(ctx, scope, t.GetName(), run.Location, catalog.RoleIndexRun, idx.ConstraintID); err != nil {
					return nil, indexReadError(ctx, err)
				}
				if _, seen := objects[run.Location]; !seen && !demand.take(run.Size) {
					return nil, indexReadError(ctx, objectLimit(ctx))
				}
			}
			for _, run := range runs {
				if _, err := get(run.Location, catalog.RoleIndexRun, idx.ConstraintID, run.Size); err != nil {
					return nil, indexReadError(ctx, err)
				}
				if objects[run.Location].Ref != run {
					return nil, indexReadError(ctx, errors.Join(errors.New("run differs from index manifest"), errors.ErrPermanent))
				}
			}
		}
	}
	// Metadata and indexes cannot double as Iceberg snapshot files. Across snapshots, however,
	// manifests and data may be shared; the distinct-object limit applies to their union.
	snapshotLimit := limit - len(objects)
	origins := snapshotOrigins{meta: meta, byID: make(map[int64]int64), conflict: manifestWalk{}.sequenceConflict}
	for _, snap := range snapshots {
		delete(lists, snap.ManifestList)
		newManifests := 0
		checkManifest := func(ctx context.Context, loc string, size int64) error {
			if err := checkObjectLocation(ctx, scope, t.GetName(), loc, catalog.RoleIcebergManifest, ""); err != nil {
				return err
			}
			if old, seen := objects[loc]; seen {
				if old.Role != catalog.RoleIcebergManifest || old.Ref.Size != size {
					return manifestCorrupt(ctx, errors.New("inconsistent reference to shared manifest"))
				}
			} else {
				newManifests++
				if newManifests > limit-len(objects)-len(lists) {
					return objectLimit(ctx)
				}
			}
			return nil
		}
		walk := manifestWalk{objects: snapshotLimit, manifestReads: -1, manifestBytes: -1, maxManifest: flatLimit,
			bound: objectLimit, checkManifest: checkManifest, origins: &origins}
		if reader.left != nil {
			reader.left.reads++
			walk.manifestReads, walk.manifestBytes = reader.left.reads, reader.left.bytes
		}
		files, err := walkSnapshotFiles(ctx, meta, snap.SnapshotID, func(_ context.Context, loc string, size int64) ([]byte, error) {
			if loc == snap.ManifestList {
				return get(loc, catalog.RoleIcebergManifestList, "", -1)
			}
			return get(loc, catalog.RoleIcebergManifest, "", size)
		}, walk)
		if err != nil {
			return nil, err
		}
		demand := reader.leafBudget(limit - len(objects) - len(lists))
		for _, file := range files.data {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if err := checkObjectLocation(ctx, scope, t.GetName(), file.path, catalog.RoleData, ""); err != nil {
				return nil, err
			}
			if old, seen := objects[file.path]; seen {
				if old.Role != catalog.RoleData || old.Ref.Size != file.size || old.rows != file.rows {
					return nil, manifestCorrupt(ctx, errors.New("inconsistent reference to shared data file"))
				}
				continue
			}
			if !demand.take(file.size) {
				return nil, objectLimit(ctx)
			}
		}
		for _, f := range files.data {
			if _, seen := objects[f.path]; seen {
				continue
			}
			ref, _, err := readObject(ctx, reader, f.path, false, f.size)
			if err != nil {
				return nil, err
			}
			objects[f.path] = observedObject{ClosureObject: catalog.ClosureObject{Ref: ref, Role: catalog.RoleData}, rows: f.rows}
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	out := make([]catalog.ClosureObject, 0, len(objects))
	for _, o := range objects {
		out = append(out, o.ClosureObject)
	}
	slices.SortFunc(out, func(a, b catalog.ClosureObject) int { return strings.Compare(a.Ref.Location, b.Ref.Location) })
	return out, nil
}

// leafBudget returns a local copy of the remaining capacity for previously unseen data files or index runs.
// Each consumes one distinct object and one GET. A negative byte allowance has no separate ceiling.
func (r closureReader) leafBudget(objects int) closureOptions {
	if r.left != nil {
		return closureOptions{reads: min(objects, r.left.reads), bytes: r.left.bytes}
	}
	return closureOptions{reads: objects, bytes: -1}
}

// take deducts one file of known nonnegative length from a preflight copy, never the reader's actual budget.
func (o *closureOptions) take(size int64) bool {
	if o.reads <= 0 || size < 0 || o.bytes >= 0 && size > o.bytes {
		return false
	}
	o.reads--
	if o.bytes >= 0 {
		o.bytes -= size
	}
	return true
}

// readObject drains the scoped store's SHA-256 verifying body to EOF and closes it before returning its confirmed
// ref. A nonnegative size must match the native reference. Only metadata and manifests are retained, at most
// 4 MiB per object. A declared length over that ceiling is refused before a GET; an unknown length is checked
// against the Blob response before reading. Parquet and index runs are streamed without buffering the entire file. A body
// longer than its declared length is refused after at most one excess byte. A typed-nil body cannot supply any
// object, even an empty one. Close failures and cancellation observed after a successful Close discard all results.
func readObject(ctx context.Context, reader *closureReader, loc string, keep bool, size int64) (model.ObjectRef, []byte, error) {
	var zero model.ObjectRef
	if !strings.HasPrefix(loc, "az://") {
		return zero, nil, manifestCorrupt(ctx, errors.New("expected an absolute Azure object reference"))
	}

	if err := ctx.Err(); err != nil {
		return zero, nil, err
	}
	if keep && size > flatLimit {
		return zero, nil, objectLimit(ctx)
	}
	obj, err := reader.open(ctx, loc, size)
	if required.Missing(obj.Body) {
		if err != nil {
			return zero, nil, err
		}
		return zero, nil, manifestCorrupt(ctx, errors.New("Blob object has no response body"))
	}
	var buf bytes.Buffer
	switch {
	case err != nil:
	case obj.Ref.Location != loc || obj.Ref.Size < 0 || size >= 0 && obj.Ref.Size != size:
		err = manifestCorrupt(ctx, errors.New("Blob object differs from native reference"))
	case keep && obj.Ref.Size > flatLimit:
		err = objectLimit(ctx)
	default:
		var dst *bytes.Buffer
		if keep {
			dst = &buf
		}
		err = reader.consumeObject(ctx, obj.Body, obj.Ref.Size, dst)
	}
	if cause := obj.Body.Close(); cause != nil {
		err = errors.Join(err, cause)
	}
	if err != nil {
		return zero, nil, err
	}
	if err := ctx.Err(); err != nil {
		return zero, nil, err
	}
	return obj.Ref, buf.Bytes(), nil
}

// consumeObject requires exact EOF at the declared length, including when EOF accompanies the final bytes.
// It copies bytes from the resolution's read buffer into dst only if supplied. After a valid count and no read failure,
// cancellation takes precedence over retaining bytes, interpreting short EOF or declaring a stall. It cannot preempt a blocked reader.
// One hundred consecutive empty reads are refused rather than spinning indefinitely.
func (r *closureReader) consumeObject(ctx context.Context, body io.Reader, remaining int64, dst *bytes.Buffer) error {
	empty := 0
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if r.scratch == nil {
			r.scratch = make([]byte, 32*sizes.KiB)
		}
		p := r.scratch
		if remaining < int64(len(p)) {
			p = p[:remaining+1]
		}
		n, err := body.Read(p)
		if n < 0 || n > len(p) || int64(n) > remaining {
			if err == io.EOF {
				err = nil
			}
			return errors.Join(manifestCorrupt(ctx, errors.New("Blob returned an invalid byte count")), err)
		}
		if err != nil && err != io.EOF {
			return err
		}
		if cause := ctx.Err(); cause != nil {
			return cause
		}
		if dst != nil {
			dst.Write(p[:n])
		}
		remaining -= int64(n)
		if err == io.EOF {
			if remaining != 0 {
				return manifestCorrupt(ctx, io.ErrUnexpectedEOF)
			}
			return ctx.Err()
		}
		if n == 0 {
			empty++
			if empty == 100 {
				return errors.E(ctx, errors.CatStorage, errors.TypeTemporaryUnavailable, io.ErrNoProgress)
			}
		} else {
			empty = 0
		}
	}
}

// indexReadError marks a failed index-object read without hiding cancellation or treating a failure as an empty index.
func indexReadError(ctx context.Context, err error) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	return errors.E(ctx, errors.CatStorage, errors.TypeIndexUnavailable, errors.Join(err))
}

// objectLimit refuses a walk outside its object, GET or byte limits.
func objectLimit(ctx context.Context) error {
	return errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted,
		errors.Join(errors.New("table object verification limit exceeded"), errors.ErrPermanent))
}
