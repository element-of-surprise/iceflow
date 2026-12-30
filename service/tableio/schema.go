package tableio

import (
	"bytes"
	"encoding/json"
	"encoding/json/jsontext"
	"io"
	"math"
	"strconv"
	"strings"
	"time"

	iceberg "github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/cache"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
	"github.com/gostdlib/base/values/sizes"
)

// MetadataRead describes one catalog selection. The caller must take Table from Snapshot, never from the wire.
// Cursor admission checks the table UUID, logical name, metadata key and any supplied catalog record key;
// it does not authenticate other supplied table fields.
type MetadataRead struct {
	// Table is the selected catalog entry, including its exact metadata location and digest.
	Table model.ImTable
	// Snapshot is the selected catalog snapshot, never an instruction to follow the current head.
	Snapshot model.SnapshotID
	// Record optionally binds Snapshot to an exact catalog record location and digest, not only its UUID.
	Record model.ObjectKey
	// Credential is this call's credential; neither the reader nor its root retains it.
	Credential auth.Credential
	// Deadline is the absolute hard deadline requested for the registration.
	Deadline time.Time
	// CloseTimeout bounds the independent attempt to release the root, even after request cancellation.
	CloseTimeout time.Duration
}

// ReadSchema reads only the selected entry's exact metadata object, through a fresh catalog read root and the
// verified cache. A nonzero metadata size must match the verified bytes. The root captures at most 65536
// closure objects and admits one borrow. Handle cleanup precedes
// registration release; either failure discards the result. The v2 schema projection supports only the flat
// boolean, int, long, float, double, decimal, date, time, microsecond timestamp and timestamptz, UUID, string and
// binary (variable or positive fixed width) fields, without defaults or identifier fields. Describing a
// declaration does not validate any data file or guarantee the type can be scanned or rewritten.
func (m *Manager) ReadSchema(ctx context.Context, store *catalog.Store, r MetadataRead) (out model.Schema, err error) {
	return protectedTable(ctx, store, r, maxClosureObjects, func(root *catalog.ReadRoot) (model.Schema, error) {
		b, err := m.metadataBytes(ctx, root, r)
		if err != nil {
			return model.Schema{}, err
		}

		return decodeSchema(ctx, b, r.Table.GetID())
	})
}

// metadataBytes reads the selected metadata through the caller's fresh cursor borrow, closes its handle,
// and checks any supplied nonzero byte length before returning the bytes.
func (m *Manager) metadataBytes(ctx context.Context, root *catalog.ReadRoot, r MetadataRead) ([]byte, error) {
	ref := r.Table.GetMetadata()
	h, err := m.args.Cache.Get(ctx, cache.GetArgs{Root: root, Credential: r.Credential, Key: model.NewObjectKey(ref.Location, ref.Digest)})
	if err != nil {
		return nil, err
	}
	b, err := readHandle(ctx, h, 4*sizes.MiB)
	if err != nil {
		return nil, err
	}
	if ref.Size != 0 && ref.Size != int64(len(b)) {
		return nil, errors.E(ctx, errors.CatConflict, errors.TypePreconditionFailed, errors.New("selected metadata size differs from stored bytes"))
	}
	return b, nil
}

// ReadFlatTable materializes one bounded complete v2 table at the exact catalog selection. It accepts
// unpartitioned files or one Boolean, integer or temporal identity checked against every row, without pruning. A NULL partition
// requires an explicitly present NULL tuple field and its physical Parquet source column.
// Like [Manager.ReadSchema] it protects a fresh cursor and releases it before returning. Its closure, including
// retained historical objects, must fit 64 distinct objects. Every followed location must resolve in its role
// through that admission and a fresh authenticated cache borrow; cached bytes never authorize their own use.
// The small-file profile allows boolean, signed int32/int64, float32/float64, date, time, microsecond timestamps,
// UUID, string, decimal, binary and fixed binary up to 4 KiB without defaults.
// It bounds rows at 4096 and aggregate source and encoded result at 4 MiB each. It creates no cursor or durable attempt.
func (m *Manager) ReadFlatTable(ctx context.Context, store *catalog.Store, r MetadataRead) (FlatTable, error) {
	return m.ReadFlatRows(ctx, store, r, flatRowLimit)
}

// ReadFlatRows reads the same protected selection as [Manager.ReadFlatTable], with an additional positive row
// ceiling checked against the manifest inventory before scanning data files. It confers no write authority.
func (m *Manager) ReadFlatRows(ctx context.Context, store *catalog.Store, r MetadataRead, rows int) (FlatTable, error) {
	return m.readRows(ctx, store, r, rows, scanFields)
}

// ReadRewriteTable reads the same protected selection as [Manager.ReadFlatTable] but refuses a schema outside
// the catalog rewrite profile before reading manifests or data. Success confers no write authority.
func (m *Manager) ReadRewriteTable(ctx context.Context, store *catalog.Store, r MetadataRead) (FlatTable, error) {
	return m.ReadRewriteRows(ctx, store, r, flatRowLimit)
}

// ReadRewriteRows performs the same complete protected scan as [Manager.ReadRewriteTable], refusing a nonpositive
// row ceiling before admission. A manifest inventory above the ceiling is refused before scanning any data file.
// The scanner's own bounds still apply, and a successful scan still checks actual file counts.
func (m *Manager) ReadRewriteRows(ctx context.Context, store *catalog.Store, r MetadataRead, rows int) (FlatTable, error) {
	return m.readRows(ctx, store, r, rows, rewriteFields)
}

// readRows performs a complete protected scan using the caller's row ceiling and field profile.
func (m *Manager) readRows(ctx context.Context, store *catalog.Store, r MetadataRead, rows int, profile fieldProfile) (FlatTable, error) {
	if rows <= 0 {
		return FlatTable{}, errors.ErrInvalidArgument(ctx, errors.New("flat scan requires a positive row limit"))
	}
	return protectedTable(ctx, store, r, 64, func(root *catalog.ReadRoot) (FlatTable, error) {
		a := flatSelection{id: r.Table.GetID(), root: r.Table.GetMetadata(), read: m.flatSource(root, r.Credential), profile: profile}
		budget := flatReadBudget{source: flatLimit, output: flatLimit}
		return scanFlatRows(ctx, a, nil, &budget, rows)
	})
}

// flatAt materializes the exact selection under its already-bound read root.
func (m *Manager) flatAt(ctx context.Context, root *catalog.ReadRoot, r MetadataRead, profile fieldProfile) (FlatTable, error) {
	return readFlatSnapshot(ctx, flatSelection{id: r.Table.GetID(), root: r.Table.GetMetadata(), read: m.flatSource(root, r.Credential), profile: profile})
}

// OpenFlatBatch materializes the same bounded scan as [Manager.ReadFlatTable] but transfers its exact read root
// to the caller on success. The caller must reauthorize delivery and close the root. A failed scan attempts release
// with the independent close timeout and returns neither rows nor a root.
func (m *Manager) OpenFlatBatch(ctx context.Context, store *catalog.Store, r MetadataRead) (model.Batch, *catalog.ReadRoot, error) {
	t, root, err := m.OpenFlatTable(ctx, store, r)
	return t.Batch, root, err
}

// OpenFlatTable returns the protected flat image, including the field IDs decoded from the selected metadata,
// and transfers its registration to the caller. Failure returns no image or root and reports any release failure.
func (m *Manager) OpenFlatTable(ctx context.Context, store *catalog.Store, r MetadataRead) (FlatTable, *catalog.ReadRoot, error) {
	root, err := protectTable(ctx, store, r, 64)
	if err != nil {
		return FlatTable{}, nil, err
	}
	t, err := m.flatAt(ctx, root, r, scanFields)
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		return FlatTable{}, nil, errors.Join(err, closeTableRoot(ctx, root, r.CloseTimeout))
	}
	return t, root, nil
}

// WalkFlatFiles visits the exact selection one verified data file at a time under a single protected root.
// The scan plans all manifests first and never fetches the next data body before visit returns successfully.
// The visit receives a file-sized image (a typed empty image for an empty inventory), not a whole-table image.
// last marks the final file, not successful delivery or release. A later fault does not undo earlier visits.
// The root is lent only during visit; the caller must authorize delivery, join its work and never close the root.
// The source, total row and cumulative encoded batch bounds of [Manager.ReadFlatTable] still apply, counting
// the common schema once. A file whose declared rows cannot fit even their minimum encoding is refused before its
// data GET. Each visited file is fully decoded; neither cache nor native memory is bounded by the visit.
func (m *Manager) WalkFlatFiles(ctx context.Context, store *catalog.Store, r MetadataRead, visit FlatFileVisit) error {
	return m.walkFlat(ctx, store, r, visit, false)
}

// WalkFlatGroups visits one physical Parquet row group at a time under the protection of [Manager.WalkFlatFiles].
// It verifies the whole file's bytes and footer first, but opens no successor group reader before visit returns.
// The last flag denotes the end of the entire inventory, not merely the file. Empty inputs have a typed final visit.
func (m *Manager) WalkFlatGroups(ctx context.Context, store *catalog.Store, r MetadataRead, visit FlatFileVisit) error {
	return m.walkFlat(ctx, store, r, visit, true)
}

// walkFlat shares exact selection, cleanup and cumulative bounds between whole-file and row-group visits.
// The decoder accounts for row bytes; the repeated schema does not consume another share of the scan budget.
func (m *Manager) walkFlat(ctx context.Context, store *catalog.Store, r MetadataRead, visit FlatFileVisit, groups bool) error {
	if visit == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("flat scan requires a file visitor"))
	}
	_, err := protectedTable(ctx, store, r, 64, func(root *catalog.ReadRoot) (struct{}, error) {
		source := m.flatSource(root, r.Credential)
		p, err := planFlatScan(ctx, flatSelection{r.Table.GetID(), r.Table.GetMetadata(), source, scanFields}, nil, flatReadBudget{flatLimit, flatLimit})
		if err != nil {
			return struct{}{}, err
		}
		left := p.remaining.output
		emit := func(b *pb.Batch, rowBytes int, last bool) error {
			left -= rowBytes
			batch, err := model.FreezeBatch(ctx, b)
			if err != nil {
				return err
			}
			return visit(root, p.layout.schema, batch, last)
		}
		if len(p.files) == 0 {
			if err := emit(&pb.Batch{Schema: p.columns}, 0, true); err != nil {
				return struct{}{}, err
			}
			return struct{}{}, ctx.Err()
		}
		for i, f := range p.files {
			last := i+1 == len(p.files)
			if groups {
				err = p.walkFile(ctx, source, f, left, func(b *pb.Batch, rowBytes int, end bool) error { return emit(b, rowBytes, last && end) })
			} else {
				var b *pb.Batch
				var used int
				b, used, err = p.readFile(ctx, source, f, left)
				if err == nil {
					err = emit(b, used, last)
				}
			}
			if err != nil {
				return struct{}{}, err
			}
		}
		return struct{}{}, ctx.Err()
	})
	return err
}

// FlatFileVisit synchronously consumes a file or group of rows. Returning an error stops the scan without lookahead.
type FlatFileVisit func(root *catalog.ReadRoot, schema model.Schema, rows model.Batch, last bool) error

// ReadFlatPair scans left.Table then right from left's exact catalog record under the same caller and deadline.
// The caller must hold a durable pin on both selected tables; each scan additionally acquires and releases its
// own cursor. Both scans together accept at most 4 MiB of object bodies and 4 MiB of encoded batches; closure
// resolution and decoder scratch are not included. Both schemas must fit the rewrite profile. Either scan or
// cleanup failing discards both results.
func (m *Manager) ReadFlatPair(ctx context.Context, store *catalog.Store, left MetadataRead, right model.ImTable) ([2]FlatTable, error) {
	return m.readPair(ctx, store, left, right, rewriteFields)
}

// ReadProjectionPair uses the read-only schema profile of [Manager.ReadFlatTable] for both inputs, with the
// same two-table pin requirement, per-scan authorization, shared budgets and cleanup rules as [Manager.ReadFlatPair].
// The returned rows are not evidence that either table can be rewritten.
func (m *Manager) ReadProjectionPair(ctx context.Context, s *catalog.Store, left MetadataRead, right model.ImTable) ([2]FlatTable, error) {
	return m.readPair(ctx, s, left, right, scanFields)
}

// readPair charges both protected scans to one budget under the caller-selected field profile.
func (m *Manager) readPair(ctx context.Context, s *catalog.Store, l MetadataRead, r model.ImTable, p fieldProfile) ([2]FlatTable, error) {
	var out [2]FlatTable
	if l.Record.Location() == "" || r.GetID().IsZero() || l.Table.GetID() == r.GetID() {
		return out, errors.ErrInvalidArgument(ctx, errors.New("flat pair requires distinct tables and an exact catalog record"))
	}
	budget := flatReadBudget{source: flatLimit, output: flatLimit}
	for i, t := range [2]model.ImTable{l.Table, r} {
		read := l
		read.Table = t
		v, err := protectedTable(ctx, s, read, 64, func(root *catalog.ReadRoot) (FlatTable, error) {
			a := flatSelection{id: t.GetID(), root: t.GetMetadata(), read: m.flatSource(root, read.Credential), profile: p}
			return scanFlatBudget(ctx, a, nil, &budget)
		})
		if err != nil {
			return [2]FlatTable{}, err
		}
		out[i] = v
	}
	return out, nil
}

// flatSource gets each object through a fresh role-specific borrow, copies it within the remaining budget and
// closes the handle before returning. Its caller owns the root and must not retain this closure after the scan.
func (m *Manager) flatSource(root *catalog.ReadRoot, credential auth.Credential) flatSource {
	return func(ctx context.Context, loc string, role catalog.ObjectRole, limit int64) ([]byte, error) {
		h, err := m.args.Cache.GetLocation(ctx, cache.LocationArgs{Root: root, Credential: credential, Location: loc, Role: role, MaxBytes: limit})
		if err != nil {
			return nil, err
		}
		return readHandle(ctx, h, limit)
	}
}

// rootRead reads one complete result under the supplied cursor without taking ownership of the root.
type rootRead[T any] func(*catalog.ReadRoot) (T, error)

// protectedTable binds one cursor to the supplied snapshot's exact table head and owns it through read and release.
// No result escapes a release failure or cancellation observed after cleanup. read must join all work and
// close every handle before returning.
func protectedTable[T any](ctx context.Context, store *catalog.Store, r MetadataRead, objects int, read rootRead[T]) (out T, err error) {
	root, err := protectTable(ctx, store, r, objects)
	if err != nil {
		return out, err
	}
	defer func() {
		if cause := closeTableRoot(ctx, root, r.CloseTimeout); cause != nil {
			err = errors.Join(err, cause)
		} else if err == nil {
			err = ctx.Err()
		}
		if err != nil {
			var zero T
			out = zero
		}
	}()
	return read(root)
}

// closeTableRoot bounds registration cleanup independently of the opening request.
func closeTableRoot(ctx context.Context, root *catalog.ReadRoot, timeout time.Duration) error {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
	defer cancel()
	return root.Close(cleanup)
}

// protectTable binds the cursor to the exact selected table head and transfers the root on success.
func protectTable(ctx context.Context, store *catalog.Store, r MetadataRead, objects int) (*catalog.ReadRoot, error) {
	caller, err := auth.Principal(ctx)
	if err != nil {
		return nil, err
	}
	id, ref := r.Table.GetID(), r.Table.GetMetadata()
	if store == nil || r.Snapshot.IsZero() || id.IsZero() || ref.Location == "" || r.CloseTimeout <= 0 {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("incomplete catalog metadata selection"))
	}
	head := catalog.TableHead{Name: r.Table.GetName(), Metadata: model.NewObjectKey(ref.Location, ref.Digest), Record: r.Record}
	return store.Protect(ctx, catalog.ProtectArgs{Objects: objects, Borrows: 1, Head: &head, Pin: catalog.PinArgs{
		Kind: catalog.PinCursor, Snapshot: r.Snapshot, Sources: immutable.NewSlice([]model.TableID{id}),
		Principal: caller, Credential: r.Credential, Deadline: r.Deadline,
	}})
}

// readHandle copies the exact confirmed bytes within limit and closes h even on cancellation or a refused read.
// Cancellation observed on return from ReadAt prevents a short EOF from being diagnosed as a storage fault.
// An independent read failure still propagates. A successful read delivers no bytes after canceled cleanup.
func readHandle(ctx context.Context, h cache.Handle, limit int64) (out []byte, err error) {
	defer func() {
		if cause := h.Close(); cause != nil {
			out, err = nil, errors.Join(err, cause)
		} else if err == nil {
			if cause := ctx.Err(); cause != nil {
				out, err = nil, cause
			}
		}
	}()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	size := h.Size()
	if size < 0 || size > limit {
		return nil, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.Join(errors.New("Iceberg object exceeds read limit"), errors.ErrPermanent))
	}
	b := make([]byte, int(size))
	n, readErr := h.Reader().ReadAt(b, 0)
	if readErr != nil && readErr != io.EOF {
		return out, readErr
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if n != len(b) {
		return nil, errors.E(ctx, errors.CatStorage, errors.TypeObjectUnavailable, io.ErrUnexpectedEOF)
	}
	return b, nil
}

// decodeSchema verifies the table UUID and projects the file's current schema, preserving field IDs and order.
// Unsupported features fail rather than disappearing from the API schema.
func decodeSchema(ctx context.Context, data []byte, id model.TableID) (model.Schema, error) {
	meta, err := table.ParseMetadataBytes(data)
	if errors.Is(err, table.ErrInvalidMetadataFormatVersion) {
		return unsupportedSchema(ctx)
	}
	if err != nil || meta.TableUUID().String() != id.String() {
		return model.Schema{}, errors.E(ctx, errors.CatStorage, errors.TypeCorruptMetadata,
			errors.Join(errors.New("invalid Iceberg metadata or table UUID mismatch"), errors.ErrPermanent))
	}
	if meta.FormatVersion() != 2 {
		return unsupportedSchema(ctx)
	}
	if err := checkWatermarks(ctx, meta, data); err != nil {
		return model.Schema{}, err
	}
	return projectFields(ctx, meta.CurrentSchema(), describeFields)
}

// checkWatermarks checks a single v2 file's nonnegative sequence history, unique snapshot IDs and positive sequences,
// and column and partition allocation ceilings across retained schemas and specs. Gaps and repeated zero sequences
// are valid, but every v2 snapshot must explicitly record its sequence and name a manifest list. Retained sort IDs must
// be unique nonnegative int32s. Snapshot schema references and logged snapshot IDs must resolve in this file. Parent edges
// must be acyclic and in sequence order. Partition and sort sources may be retired but must fit the column ceiling.
// Require lossless Unicode, explicit schema and layout selectors, and exact source IDs:
// the parser can synthesize a field ID without changing the watermark and accepts case variants of property names.
// This proves no cross-version history.
func checkWatermarks(ctx context.Context, meta table.Metadata, raw []byte) error {
	_, err := checkedSnapshots(ctx, meta, raw)
	return err
}

// checkCurrentHistory additionally requires the validated snapshot log, if nonempty, to end at current.
func checkCurrentHistory(ctx context.Context, meta table.Metadata, raw []byte) error {
	inventory, err := checkedSnapshots(ctx, meta, raw)
	if err != nil {
		return err
	}
	return matchSnapshotLogHead(ctx, meta, inventory.logHead)
}

// snapshotInventory pairs the native records in stored order with their positions by unique snapshot ID.
// logHead is the final logged ID, or zero for an empty log; every validated snapshot ID is positive.
type snapshotInventory struct {
	snapshots []table.Snapshot
	positions map[int64]int
	logHead   int64
}

// checkedSnapshots applies all [checkWatermarks] checks and returns the native snapshots and ID index it checked.
// The caller owns that inventory; malformed metadata or cancellation returns none.
func checkedSnapshots(ctx context.Context, meta table.Metadata, raw []byte) (*snapshotInventory, error) {
	if err := checkMetadataJSON(ctx, raw, "root"); err != nil {
		return nil, err
	}
	if meta.LastSequenceNumber() < 0 {
		return nil, manifestCorrupt(ctx, errors.New("negative last-sequence-number"))
	}
	last := meta.LastColumnID()
	if last < 0 || last > iceberg.MaxStructFieldID {
		return nil, manifestCorrupt(ctx, errors.New("last-column-id outside the user allocation range"))
	}
	checkSources := func(ids []int) error {
		for _, id := range ids {
			if id <= 0 || id > last {
				return manifestCorrupt(ctx, errors.New("sort or partition source outside the column allocation range"))
			}
		}
		return nil
	}
	orders := meta.SortOrders()
	seenOrders := make(map[int]bool, len(orders))
	for _, order := range orders {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		id := order.OrderID()
		if id < 0 || id > math.MaxInt32 || seenOrders[id] {
			return nil, manifestCorrupt(ctx, errors.New("retained sort order ID is outside the Iceberg integer range or repeated"))
		}
		seenOrders[id] = true
		for _, field := range order.Fields() {
			if err := checkSources(field.SourceIDs); err != nil {
				return nil, err
			}
		}
	}
	parsedSchemas := meta.Schemas()
	schemaIDs := make(map[int]bool, len(parsedSchemas))
	for _, s := range parsedSchemas {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if s == nil || s.ID < 0 || s.ID > math.MaxInt32 {
			return nil, manifestCorrupt(ctx, errors.New("retained schema ID outside the signed int32 range"))
		}
		schemaIDs[s.ID] = true
		fields, err := iceberg.IndexByID(s)
		if err != nil {
			return nil, manifestCorrupt(ctx, err)
		}
		for id := range fields {
			if id <= 0 || id > last {
				return nil, manifestCorrupt(ctx, errors.New("retained field ID outside user allocation range"))
			}
		}
	}
	snaps := meta.Snapshots()
	inventory := &snapshotInventory{snapshots: snaps, positions: make(map[int64]int, len(snaps))}
	if err := inventory.checkSnapshotHistory(ctx, meta, schemaIDs); err != nil {
		return nil, err
	}
	// The grammar walk has already checked exact member spelling. Project just the IDs: a schema
	// description does not need another owned copy of the complete history or any extension payloads.
	var source struct {
		Schema    *int32 `json:"current-schema-id"`
		Spec      *int32 `json:"default-spec-id"`
		Order     *int32 `json:"default-sort-order-id"`
		Column    *int32 `json:"last-column-id"`
		Partition *int32 `json:"last-partition-id"`
		Schemas   []struct {
			ID *int32 `json:"schema-id"`
		} `json:"schemas"`
		Specs []struct {
			ID     *int32 `json:"spec-id"`
			Fields []struct {
				ID *int32 `json:"field-id"`
			} `json:"fields"`
		} `json:"partition-specs"`
	}
	if err := json.Unmarshal(raw, &source); err != nil {
		return nil, manifestCorrupt(ctx, err)
	}
	matches := func(id *int32, want int) bool { return id != nil && int(*id) == want }
	if meta.CurrentSchema() == nil || !matches(source.Schema, meta.CurrentSchema().ID) ||
		!matches(source.Spec, meta.DefaultPartitionSpec()) || !matches(source.Order, meta.DefaultSortOrder()) {
		return nil, manifestCorrupt(ctx, errors.New("metadata requires explicit schema and default layout identities"))
	}
	if len(source.Schemas) != len(parsedSchemas) {
		return nil, manifestCorrupt(ctx, errors.New("schema registry differs from stored fields"))
	}
	for i, s := range parsedSchemas {
		if !matches(source.Schemas[i].ID, s.ID) {
			return nil, manifestCorrupt(ctx, errors.New("missing or synthesized schema ID"))
		}
	}
	parsed := meta.LastPartitionSpecID()
	if !matches(source.Column, last) || parsed == nil || *parsed < 0 || !matches(source.Partition, *parsed) {
		return nil, manifestCorrupt(ctx, errors.New("invalid or synthesized allocation watermark"))
	}
	specs := meta.PartitionSpecs()
	if source.Specs == nil || len(source.Specs) != len(specs) {
		return nil, manifestCorrupt(ctx, errors.New("partition spec registry differs from stored fields"))
	}
	for i, spec := range specs {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		stored := source.Specs[i]
		if stored.Fields == nil || len(stored.Fields) != spec.NumFields() || !matches(stored.ID, spec.ID()) {
			return nil, manifestCorrupt(ctx, errors.New("stored partition spec does not match parsed spec"))
		}
		for j, f := range spec.Fields() {
			if err := checkSources(f.SourceIDs); err != nil {
				return nil, err
			}
			if f.FieldID <= 0 || f.FieldID > *parsed || !matches(stored.Fields[j].ID, f.FieldID) {
				return nil, manifestCorrupt(ctx, errors.New("partition field ID outside the stored allocation watermark"))
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return inventory, nil
}

// checkSnapshotHistory fills the fresh inventory's ID index and log head, resolves every explicit schema and checks all
// branches independent of registry order. The caller must discard the inventory on error.
// Snapshot and parent IDs must be positive, creation times nonnegative and manifest list locations nonempty. Every snapshot-log entry
// must name a retained snapshot, but an absent positive parent ends a walk:
// expiration need not retain the whole chain. Equal zero sequences can come from upgraded v1 history and do not
// establish order, so detect cycles by snapshot identity rather than relying on sequence comparisons alone.
func (s *snapshotInventory) checkSnapshotHistory(ctx context.Context, meta table.Metadata, schemaIDs map[int]bool) error {
	snaps, byID := s.snapshots, s.positions
	last := meta.LastSequenceNumber()
	var recent []uint64
	var older map[int64]bool
	for i, snap := range snaps {
		if err := ctx.Err(); err != nil {
			return err
		}
		if snap.SnapshotID <= 0 || snap.TimestampMs < 0 || snap.ParentSnapshotID != nil && *snap.ParentSnapshotID <= 0 {
			return manifestCorrupt(ctx, errors.New("invalid retained snapshot identity, parent or creation time"))
		}
		if snap.ManifestList == "" {
			return manifestCorrupt(ctx, errors.New("retained v2 snapshot has no manifest list"))
		}
		if snap.SchemaID != nil && !schemaIDs[*snap.SchemaID] {
			return manifestCorrupt(ctx, errors.New("retained snapshot references an unknown schema ID"))
		}
		if _, seen := byID[snap.SnapshotID]; seen || snap.SequenceNumber < 0 || snap.SequenceNumber > last {
			return manifestCorrupt(ctx, errors.New("duplicate snapshot ID or sequence outside allocation watermark"))
		}
		byID[snap.SnapshotID] = i
		if seq := snap.SequenceNumber; seq > 0 {
			// Index recent allocations by distance from the watermark, never by its absolute value.
			if d := last - seq; d < int64(len(snaps)) {
				if recent == nil {
					recent = make([]uint64, (len(snaps)-1)/64+1)
				}
				mask := uint64(1) << (d % 64)
				if recent[d/64]&mask != 0 {
					return manifestCorrupt(ctx, errors.New("reused positive snapshot sequence"))
				}
				recent[d/64] |= mask
			} else {
				if older == nil {
					older = make(map[int64]bool)
				}
				if older[seq] {
					return manifestCorrupt(ctx, errors.New("reused positive snapshot sequence"))
				}
				older[seq] = true
			}
		}
	}
	for entry := range meta.SnapshotLogs() {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, ok := byID[entry.SnapshotID]; !ok {
			return manifestCorrupt(ctx, errors.New("snapshot log names an absent snapshot"))
		}
		s.logHead = entry.SnapshotID
	}
	return s.checkSnapshotLinks(ctx)
}

// parentPosition resolves the declared parent ID in a uniquely indexed inventory. Check adjacent entries first
// for chronological or reverse-chronological storage. Position alone never establishes a link.
func (s *snapshotInventory) parentPosition(i int) (int, bool) {
	id := s.snapshots[i].ParentSnapshotID
	if id == nil {
		return 0, false
	}
	if i > 0 && s.snapshots[i-1].SnapshotID == *id {
		return i - 1, true
	}
	if i+1 < len(s.snapshots) && s.snapshots[i+1].SnapshotID == *id {
		return i + 1, true
	}
	pos, ok := s.positions[*id]
	return pos, ok
}

// checkSnapshotLinks checks retained parent edges, allowing missing parents. Any cycle must have a constant sequence.
// If all equal-sequence edges go in one direction through the inventory, no cycle is possible; otherwise walk by ID.
// Positions are used only to prove acyclicity, never to infer parents or order snapshot creation times.
func (s *snapshotInventory) checkSnapshotLinks(ctx context.Context) error {
	snaps := s.snapshots
	var forward, backward bool
	for i := range snaps {
		if err := ctx.Err(); err != nil {
			return err
		}
		child := &snaps[i]
		parent, ok := s.parentPosition(i)
		if !ok {
			continue
		}
		switch seq := snaps[parent].SequenceNumber; {
		case seq > child.SequenceNumber || parent == i:
			return manifestCorrupt(ctx, errors.New("cyclic or reversed retained snapshot ancestry"))
		case seq == child.SequenceNumber:
			forward = forward || parent > i
			backward = backward || parent < i
			if forward && backward {
				return s.walkSnapshotLinks(ctx)
			}
		}
	}
	return ctx.Err()
}

// walkSnapshotLinks checks the whole inventory, marking each walk separately to detect cycles even among equal sequences.
func (s *snapshotInventory) walkSnapshotLinks(ctx context.Context) error {
	snaps := s.snapshots
	visits := make([]int, len(snaps))
	for start := range snaps {
		for i := start; visits[i] == 0; {
			if err := ctx.Err(); err != nil {
				return err
			}
			visits[i] = start + 1
			child := &snaps[i]
			parent, ok := s.parentPosition(i)
			if !ok {
				break
			}
			if visits[parent] == start+1 || snaps[parent].SequenceNumber > child.SequenceNumber {
				return manifestCorrupt(ctx, errors.New("cyclic or reversed retained snapshot ancestry"))
			}
			i = parent
		}
	}
	return ctx.Err()
}

// checkMetadataJSON checks lossless Unicode and structural names in one borrowed metadata document or embedded schema.
func checkMetadataJSON(ctx context.Context, raw []byte, scope string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	d := jsontext.NewDecoder(bytes.NewBuffer(raw), jsontext.AllowDuplicateNames(true))
	if err := metadataNames(ctx, d, scope); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return manifestCorrupt(ctx, err)
	}
	if _, err := d.ReadToken(); err != io.EOF {
		return manifestCorrupt(ctx, errors.New("expected exactly one Iceberg metadata JSON value"))
	}
	return ctx.Err()
}

// metadataNames checks structural spellings on the metadata root, schema/partition/sort grammar, snapshots, refs
// and logs. Each v2 snapshot must record a non-null sequence and cannot declare v1 manifests or a v3 manifest-list key.
// Neither a v2 table nor its snapshots may declare v3 row lineage, even with a null value.
// Declared parent and schema IDs must be integers, and a declared summary must name a valid Iceberg snapshot operation.
// Every object visited must have unique member names, including unknown names; only members of the current declaration
// are structural. A ref may omit its retention limits, but a declared count must be a positive Iceberg int and a declared
// age a positive long. The contents of extension values are not interpreted. Partition and sort fields must store the v2
// scalar source ID, not the v3 source list. Property and summary keys are case-sensitive and must map to strings,
// including the empty string. Table properties and snapshot summaries may be omitted but must be objects when present.
// A present summary must name its operation rather than letting the decoder synthesize an overwrite.
// A present refs registry and each named reference must be objects.
// Snapshots, snapshot and metadata logs, statistics and encryption-key registries, and schema identifier-field IDs must
// be arrays when present. Each metadata-log entry must name a nonempty previous file; the name is not a read root.
// Field defaults are not structural declarations. Cancellation is checked between object members, including those in
// flat property bags; it does not interrupt the decoding or skipping of an individual value.
func metadataNames(ctx context.Context, d *jsontext.Decoder, scope string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	tok, err := d.ReadToken()
	if err != nil {
		return err
	}
	if (scope == "properties" || scope == "summary" || scope == "refs" || scope == "ref") && tok.Kind() != '{' {
		return errors.New("Iceberg " + scope + " must be an object")
	}
	switch tok.Kind() {
	case '[':
		for d.PeekKind() != ']' {
			if err := metadataNames(ctx, d, scope); err != nil {
				return err
			}
		}
	case '{':
		var names []string
		switch scope {
		case "root":
			names = []string{"format-version", "table-uuid", "location", "last-updated-ms", "last-sequence-number", "schemas",
				"partition-specs", "last-column-id", "last-partition-id", "current-schema-id", "default-spec-id", "properties",
				"snapshots", "current-snapshot-id", "snapshot-log", "metadata-log", "sort-orders", "default-sort-order-id",
				"refs", "statistics", "partition-statistics", "encryption-keys", "next-row-id"}
		case "snapshots":
			names = []string{"snapshot-id", "parent-snapshot-id", "sequence-number", "timestamp-ms", "manifest-list",
				"manifests", "summary", "schema-id", "first-row-id", "added-rows", "key-id"}
		case "ref":
			names = []string{"snapshot-id", "type", "min-snapshots-to-keep", "max-snapshot-age-ms", "max-ref-age-ms"}
		case "snapshot-log":
			names = []string{"snapshot-id", "timestamp-ms"}
		case "metadata-log":
			names = []string{"metadata-file", "timestamp-ms"}
		case "partition-specs":
			names = []string{"spec-id", "fields"}
		case "schemas":
			names = []string{"schema-id", "identifier-field-ids", "type", "fields"}
		case "fields":
			names = []string{"id", "name", "required", "type", "doc", "initial-default", "write-default"}
		case "type", "element", "key", "value":
			names = []string{"type", "fields", "element-id", "element-required", "element", "key-id", "key", "value-id", "value-required", "value"}
		case "sort-orders":
			names = []string{"order-id", "fields"}
		case "partition-field":
			names = []string{"field-id", "source-id", "source-ids", "name", "transform"}
		case "sort-field":
			names = []string{"source-id", "source-ids", "transform", "direction", "null-order"}
		}
		seen := make(map[string]bool)
		for {
			if err := ctx.Err(); err != nil {
				return err
			}
			if d.PeekKind() == '}' {
				break
			}
			tok, err := d.ReadToken()
			if err != nil {
				return err
			}
			if tok.Kind() != '"' {
				return errors.New("invalid allocation property")
			}
			key := tok.String()
			if seen[key] {
				return errors.New("duplicate metadata property")
			}
			seen[key] = true
			if scope == "snapshots" && key == "manifests" {
				return errors.New("v2 snapshots cannot embed manifest locations")
			}
			if scope == "snapshots" && key == "key-id" {
				return errors.New("v2 snapshots cannot declare a manifest-list encryption key")
			}
			if scope == "root" && key == "next-row-id" || scope == "snapshots" && (key == "first-row-id" || key == "added-rows") {
				return errors.New("v2 metadata cannot declare v3 row lineage")
			}
			array := scope == "root" && (key == "statistics" || key == "partition-statistics" ||
				key == "snapshots" || key == "snapshot-log" || key == "metadata-log" || key == "encryption-keys") ||
				scope == "schemas" && key == "identifier-field-ids"
			if array && d.PeekKind() != '[' {
				return errors.New("Iceberg " + key + " must be an array")
			}
			if scope == "refs" {
				if err := metadataNames(ctx, d, "ref"); err != nil {
					return err
				}
				continue
			}
			if scope == "metadata-log" && key == "metadata-file" {
				file, err := d.ReadToken()
				if err != nil {
					return err
				}
				if file.Kind() != '"' || file.String() == "" {
					return errors.New("metadata log entry has no previous file name")
				}
				continue
			}
			known := false
			for _, name := range names {
				if strings.EqualFold(key, name) {
					if key != name {
						return errors.New("ambiguous allocation property")
					}
					known = true
					break
				}
			}
			if scope == "properties" || scope == "summary" {
				value, err := d.ReadToken()
				if err != nil {
					return err
				}
				if value.Kind() != '"' {
					return errors.New("Iceberg properties and summary values must be strings")
				}
				if scope == "summary" && key == "operation" {
					if _, err := table.ValidOperation(value.String()); err != nil {
						return errors.New("unknown Iceberg snapshot summary operation")
					}
				}
				continue
			}
			if scope == "snapshots" && (key == "sequence-number" || key == "parent-snapshot-id" || key == "schema-id") {
				if d.PeekKind() != '0' {
					return errors.New("snapshot " + key + " is not a number")
				}
				value, err := d.ReadValue()
				if err != nil {
					return err
				}
				bits := 64
				if key == "schema-id" {
					bits = 32
				}
				if _, err := strconv.ParseInt(string(value), 10, bits); err != nil {
					return errors.New("snapshot " + key + " is not a signed integer")
				}
				continue
			}
			if scope == "ref" && (key == "min-snapshots-to-keep" || key == "max-snapshot-age-ms" || key == "max-ref-age-ms") {
				if d.PeekKind() != '0' {
					return errors.New("declared snapshot ref retention limit must be a number")
				}
				value, err := d.ReadValue()
				if err != nil {
					return err
				}
				bits := 64
				if key == "min-snapshots-to-keep" {
					bits = 32
				}
				n, err := strconv.ParseInt(string(value), 10, bits)
				if err != nil || n <= 0 {
					return errors.New("snapshot ref retention limit outside its positive integer range")
				}
				continue
			}
			switch key {
			case "schemas", "partition-specs", "sort-orders", "fields", "type", "element", "key", "value", "snapshots", "refs", "properties", "summary", "snapshot-log", "metadata-log":
				if known {
					next := key
					if scope == "sort-orders" && key == "fields" {
						next = "sort-field"
					}
					if scope == "partition-specs" && key == "fields" {
						next = "partition-field"
					}
					if err := metadataNames(ctx, d, next); err != nil {
						return err
					}
					continue
				}
			}
			if err := d.SkipValue(); err != nil {
				return err
			}
		}
		if scope == "snapshots" && !seen["sequence-number"] {
			return errors.New("missing snapshot sequence-number")
		}
		if scope == "summary" && !seen["operation"] {
			return errors.New("missing snapshot summary operation")
		}
		if scope == "metadata-log" && !seen["metadata-file"] {
			return errors.New("metadata log entry has no previous file name")
		}
		if (scope == "partition-field" || scope == "sort-field") && (!seen["source-id"] || seen["source-ids"]) {
			return errors.New("v2 partition and sort fields require a scalar source-id")
		}
	default:
		return nil
	}
	_, err = d.ReadToken()
	return err
}

// exactInt requires the exact JSON property selected by the caller to hold the same non-null signed int32.
func exactInt(raw json.RawMessage, want int) bool {
	var n *int32
	return json.Unmarshal(raw, &n) == nil && n != nil && int(*n) == want
}

// projectSchema freezes only the types supported by flat rewrites.
func projectSchema(ctx context.Context, s *iceberg.Schema) (model.Schema, error) {
	return projectFields(ctx, s, rewriteFields)
}

// fieldProfile separates schema description, bounded physical reads and the narrower rewrite profile.
type fieldProfile uint8

const (
	// rewriteFields is the default for writer captures, paired rewrite scans and writer images.
	rewriteFields fieldProfile = iota
	scanFields
	describeFields
)

// projectFields preserves field identity and rejects defaults. Metadata descriptions can report declarations
// outside the bounded read profile; neither descriptions nor scans extend the rewrite profile.
func projectFields(ctx context.Context, s *iceberg.Schema, profile fieldProfile) (model.Schema, error) {
	if s.ID < 0 || s.ID > math.MaxInt32 || len(s.IdentifierFieldIDs) != 0 {
		return unsupportedSchema(ctx)
	}
	wire := &pb.Schema{Id: int32(s.ID)}
	for _, field := range s.Fields() {
		if iceberg.IsReservedFieldID(field.ID) {
			return model.Schema{}, manifestCorrupt(ctx, errors.New("user field has a reserved Iceberg metadata column ID"))
		}
		if field.ID <= 0 || field.InitialDefault != nil || field.WriteDefault != nil {
			return unsupportedSchema(ctx)
		}
		var kind pb.PrimitiveType
		var typ *pb.DataType
		switch t := field.Type.(type) {
		case iceberg.FixedType:
			if profile == rewriteFields || uint64(t.Len()) > math.MaxUint32 {
				return unsupportedSchema(ctx)
			}
			if profile == scanFields && t.Len() > flatFixedWidth {
				return model.Schema{}, flatBound(ctx)
			}
			typ = &pb.DataType{Kind: &pb.DataType_FixedBytes{FixedBytes: uint32(t.Len())}}
		case iceberg.DecimalType:
			if profile == rewriteFields {
				return unsupportedSchema(ctx)
			}
			typ = &pb.DataType{Kind: &pb.DataType_Decimal{Decimal: &pb.DecimalType{
				Precision: uint32(t.Precision()), Scale: uint32(t.Scale()),
			}}}
		case iceberg.BooleanType:
			kind = pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN
		case iceberg.Int32Type:
			kind = pb.PrimitiveType_PRIMITIVE_TYPE_INT32
		case iceberg.DateType:
			kind = pb.PrimitiveType_PRIMITIVE_TYPE_DATE
		case iceberg.TimeType:
			kind = pb.PrimitiveType_PRIMITIVE_TYPE_TIME
		case iceberg.TimestampType:
			kind = pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP
		case iceberg.TimestampTzType:
			kind = pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ
		case iceberg.UUIDType:
			kind = pb.PrimitiveType_PRIMITIVE_TYPE_UUID
		case iceberg.Int64Type:
			kind = pb.PrimitiveType_PRIMITIVE_TYPE_INT64
		case iceberg.Float32Type:
			kind = pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT32
		case iceberg.Float64Type:
			kind = pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64
		case iceberg.StringType:
			kind = pb.PrimitiveType_PRIMITIVE_TYPE_STRING
		case iceberg.BinaryType:
			kind = pb.PrimitiveType_PRIMITIVE_TYPE_BINARY
		default:
			return unsupportedSchema(ctx)
		}
		if typ == nil {
			typ = &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: kind}}
		}
		wire.Fields = append(wire.Fields, &pb.Field{Id: int32(field.ID), Name: field.Name, Required: field.Required,
			Documentation: field.Doc, Type: typ})
	}
	out, err := model.FreezeSchema(ctx, wire)
	if err != nil && errors.Details(err).GetKind() == pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
		return model.Schema{}, errors.E(ctx, errors.CatStorage, errors.TypeCorruptMetadata,
			errors.Join(errors.New("invalid stored Iceberg schema"), errors.ErrPermanent))
	}
	return out, err
}

// unsupportedSchema refuses a projection outside the independently verified metadata profile.
func unsupportedSchema(ctx context.Context) (model.Schema, error) {
	return model.Schema{}, errors.E(ctx, errors.CatRequest, errors.TypeUnsupportedOperation,
		errors.Join(errors.New("Iceberg format or schema feature outside the verified metadata profile"), errors.ErrPermanent))
}
