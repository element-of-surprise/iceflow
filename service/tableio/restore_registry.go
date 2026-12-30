package tableio

import (
	"bytes"
	"crypto/sha256"
	"slices"

	ice "github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// RestoreVersion pairs a caller-trusted catalog table with the complete native metadata bytes selected by it.
type RestoreVersion struct {
	// Table supplies the table UUID, name and immutable object reference; this function does not authenticate it.
	Table model.ImTable
	// Metadata is caller-owned and must not change during [CheckRestoreRegistries].
	Metadata []byte
}

// CheckRestoreRegistries checks a narrow v2 restore prerequisite, not eligibility. Both metadata files must
// match their supplied references and describe the same table. Every historical schema, spec and sort order
// must already exist under its original ID with an equal decoded definition. Current may have extra entries
// but may not have smaller sequence, column or partition allocation watermarks. One immutable name cannot
// identify different bytes. Both predecessor logs must agree on each exact file's update time, including the
// update time in either selected file if named. The two files cannot both record the other as a predecessor.
// A nonempty snapshot log in either file must end at that file's current snapshot.
// Shared snapshot IDs must retain equal decoded snapshots, and
// positive sequence numbers cannot identify different snapshots across the two inventories. Parent links
// resolved across both inventories must be acyclic and may not point to a greater sequence number. Each file
// is limited to 4 MiB.
// Current's default partition and sort transforms must have one top-level input each, with the same stable ID
// and type in both selected schemas, and accept that type. Renames are allowed; unknown transforms are not.
// This does not prove a writer implements the layout, read rows, authorize either selection, prove ancestry,
// derive identifier fields, check FK constraints, change any registry or produce publishable output.
func CheckRestoreRegistries(ctx context.Context, current, historical RestoreVersion) error {
	_, err := checkRestoreRegistries(ctx, current, historical, false)
	return err
}

// checkRestoreRegistries returns the verified historical metadata for child identity checks and optionally
// enforces the same-schema, unsorted flat writer restrictions.
func checkRestoreRegistries(ctx context.Context, current, historical RestoreVersion, flatWriter bool) (table.Metadata, error) {
	if current.Table.GetID().IsZero() || current.Table.GetID() != historical.Table.GetID() || current.Table.GetName() != historical.Table.GetName() {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("restore registry selections must name the same table"))
	}
	if err := checkRestoreRefs(ctx, current.Table.GetMetadata(), historical.Table.GetMetadata()); err != nil {
		return nil, err
	}
	head, err := current.metadata(ctx)
	if err != nil {
		return nil, err
	}
	src, err := historical.metadataAgainst(ctx, current, head)
	if err != nil {
		return nil, err
	}
	if err := checkRegistryPair(ctx, head, src, current.Table.GetMetadata().Location, historical.Table.GetMetadata().Location); err != nil {
		return nil, err
	}
	if flatWriter && (head.CurrentSchema().ID != src.CurrentSchema().ID || head.DefaultSortOrder() != 0) {
		return nil, flatRefusal(ctx, "flat restore requires the same selected schema and an unsorted current write layout")
	}
	return src, nil
}

// checkRestoreRefs refuses conflicting digests at a single immutable location. Identical selections are allowed.
func checkRestoreRefs(ctx context.Context, current, historical model.ObjectRef) error {
	if current.Location == historical.Location && current.Digest != historical.Digest {
		return manifestCorrupt(ctx, errors.New("conflicting restore metadata at one immutable name"))
	}
	return ctx.Err()
}

// checkRegistryPair compares two individually checked registries, predecessor times, allocation watermarks
// and the active write layout. The file names identify the selected metadata, not the table directory.
func checkRegistryPair(ctx context.Context, head, src table.Metadata, headFile, srcFile string) error {
	if head.Location() != src.Location() {
		return flatRefusal(ctx, "restore registry check requires the same Iceberg location")
	}

	if head.LastSequenceNumber() < src.LastSequenceNumber() || head.LastColumnID() < src.LastColumnID() ||
		*head.LastPartitionSpecID() < *src.LastPartitionSpecID() {
		return manifestCorrupt(ctx, errors.New("current registry allocation watermark precedes restore source"))
	}
	if err := checkRestoreLogs(ctx, head, src, headFile, srcFile); err != nil {
		return err
	}
	if err := checkRestoreSnapshots(ctx, head.Snapshots(), src.Snapshots()); err != nil {
		return err
	}
	if err := retainsDefinitions(ctx, head.Schemas(), src.Schemas(), func(s *ice.Schema) int { return s.ID }); err != nil {
		return err
	}
	if err := retainsDefinitions(ctx, head.PartitionSpecs(), src.PartitionSpecs(), func(s ice.PartitionSpec) int { return s.ID() }); err != nil {
		return err
	}
	if err := retainsDefinitions(ctx, head.SortOrders(), src.SortOrders(), table.SortOrder.OrderID); err != nil {
		return err
	}
	return restoreLayout(ctx, head, src)
}

// checkRestoreLogs compares predecessor update times by exact file name and refuses a cycle between the
// selected files. It does not open other files or require a retained path between the selections.
func checkRestoreLogs(ctx context.Context, head, src table.Metadata, headFile, srcFile string) error {
	times := make(map[string]int64)
	if _, err := collectPreviousFiles(ctx, head, headFile, times); err != nil {
		return err
	}
	sourceTime, headNamesSource := times[srcFile]
	if headNamesSource && sourceTime != src.LastUpdatedMillis() {
		return manifestCorrupt(ctx, errors.New("predecessor time differs from selected source metadata"))
	}
	if _, err := collectPreviousFiles(ctx, src, srcFile, times); err != nil {
		return err
	}
	// The first log could not name itself, so only the second log can have added headFile.
	if headTime, sourceNamesHead := times[headFile]; sourceNamesHead {
		if headNamesSource {
			return manifestCorrupt(ctx, errors.New("restore metadata files name each other as predecessors"))
		}
		if headTime != head.LastUpdatedMillis() {
			return manifestCorrupt(ctx, errors.New("predecessor time differs from selected current metadata"))
		}
	}
	return ctx.Err()
}

// checkRestoreSnapshots compares two individually validated inventories. If one contains the other, the larger
// inventory already contains every visible edge, regardless of order. Otherwise the combined graph and positive
// sequence allocations must agree. Historical snapshots may have expired; zero is not an allocation.
func checkRestoreSnapshots(ctx context.Context, current, historical []table.Snapshot) error {
	short, long := historical, current
	if len(short) > len(long) {
		short, long = long, short
	}
	matched := 0
	for i := range long {
		if matched == len(short) || len(short)-matched > len(long)-i {
			break
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if short[matched].SnapshotID == long[i].SnapshotID {
			if !short[matched].Equals(long[i]) {
				return manifestCorrupt(ctx, errors.New("restore snapshot ID has conflicting definitions"))
			}
			matched++
		}
	}
	if matched == len(short) {
		return ctx.Err()
	}
	joined := slices.Clip(long) // Neither input's backing array may be modified.
	byID := make(map[int64]int, len(long))
	for i := range long {
		if err := ctx.Err(); err != nil {
			return err
		}
		byID[long[i].SnapshotID] = i
	}
	for _, s := range short {
		if err := ctx.Err(); err != nil {
			return err
		}
		if i, ok := byID[s.SnapshotID]; ok {
			if !s.Equals(joined[i]) {
				return manifestCorrupt(ctx, errors.New("restore snapshot ID has conflicting definitions"))
			}
		} else {
			byID[s.SnapshotID] = len(joined)
			joined = append(joined, s)
		}
	}
	if len(joined) == len(long) {
		return ctx.Err()
	}
	// Each input already has unique positive sequences. Only allocations in the appended suffix can clash
	// with those in long, so index that suffix rather than the whole inventory.
	appended := make(map[int64]bool, len(joined)-len(long))
	for i := len(long); i < len(joined); i++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		if seq := joined[i].SequenceNumber; seq > 0 {
			appended[seq] = true
		}
	}
	for i := range long {
		if err := ctx.Err(); err != nil {
			return err
		}
		if appended[long[i].SequenceNumber] {
			return manifestCorrupt(ctx, errors.New("restore sequence number identifies different snapshots"))
		}
	}
	inventory := snapshotInventory{snapshots: joined, positions: byID}
	return inventory.checkSnapshotLinks(ctx)
}

// restoreLayout refuses to substitute a historical default spec or order for one that cannot use the restored
// schema. Check only active settings; inactive registry entries need not bind to either selected schema.
// An empty active layout has no source fields to resolve in either schema. A single transform looks up only its
// source, by top-level field ID rather than by schema position or name.
func restoreLayout(ctx context.Context, head, src table.Metadata) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	spec, order := head.PartitionSpec(), head.SortOrder()
	if spec.NumFields() == 0 && order.Len() == 0 {
		return ctx.Err()
	}
	fields := func(s *ice.Schema) func(int) ice.Type {
		if spec.NumFields()+order.Len() == 1 {
			return func(id int) ice.Type {
				for i := range s.NumFields() {
					if f := s.Field(i); f.ID == id {
						return f.Type
					}
				}
				return nil
			}
		}
		out := make(map[int]ice.Type, s.NumFields())
		for _, f := range s.Fields() {
			out[f.ID] = f.Type
		}
		return func(id int) ice.Type { return out[id] }
	}
	now, then := fields(head.CurrentSchema()), fields(src.CurrentSchema())
	check := func(ids []int, tr ice.Transform) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		switch tr.(type) {
		case ice.IdentityTransform, ice.VoidTransform, ice.BucketTransform, ice.TruncateTransform,
			ice.YearTransform, ice.MonthTransform, ice.DayTransform, ice.HourTransform:
		default:
			return flatRefusal(ctx, "unknown restore write transform")
		}
		if len(ids) != 1 {
			return flatRefusal(ctx, "restore write layout needs single-input transforms")
		}
		active, restored := now(ids[0]), then(ids[0])
		if _, ok := active.(ice.PrimitiveType); !ok || restored == nil || !active.Equals(restored) || !tr.CanTransform(restored) {
			return flatRefusal(ctx, "restore write transform needs the same supported top-level field type")
		}
		return nil
	}
	for _, f := range spec.Fields() {
		if err := check(f.SourceIDs, f.Transform); err != nil {
			return err
		}
	}
	for _, f := range order.Fields() {
		if err := check(f.SourceIDs, f.Transform); err != nil {
			return err
		}
	}
	return ctx.Err()
}

// metadata verifies one supplied base, including its allocation watermarks and snapshot log head.
func (v RestoreVersion) metadata(ctx context.Context) (table.Metadata, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(v.Metadata) > flatLimit {
		return nil, flatBound(ctx)
	}
	ref := v.Table.GetMetadata()
	if ref.Location == "" || ref.Size < 0 || ref.Size > 0 && ref.Size != int64(len(v.Metadata)) || sha256.Sum256(v.Metadata) != ref.Digest {
		return nil, manifestCorrupt(ctx, errors.New("restore metadata differs from selected reference"))
	}
	m, err := table.ParseMetadataBytes(v.Metadata)
	if err != nil {
		return nil, manifestCorrupt(ctx, err)
	}
	if m.TableUUID().String() != v.Table.GetID().String() {
		return nil, manifestCorrupt(ctx, errors.New("restore metadata table UUID mismatch"))
	}
	if m.FormatVersion() != 2 {
		return nil, flatRefusal(ctx, "restore registry check requires v2")
	}
	if err := checkCurrentHistory(ctx, m, v.Metadata); err != nil {
		return nil, err
	}
	return m, nil
}

// metadataAgainst reuses checked only for identical bytes of the same table and exact object reference as base.
// The caller must have verified checked from base in this call. Distinct selections undergo ordinary verification.
func (v RestoreVersion) metadataAgainst(ctx context.Context, base RestoreVersion, checked table.Metadata) (table.Metadata, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if v.Table.GetID() == base.Table.GetID() && v.Table.GetMetadata() == base.Table.GetMetadata() &&
		bytes.Equal(v.Metadata, base.Metadata) {
		return checked, nil
	}
	return v.metadata(ctx)
}

// retainsDefinitions compares by original ID, rejecting duplicate identities on either side. An import that
// the caller has not implemented is unsupported; two different definitions under one ID are corrupt.
// An ascending current registry containing every historical definition in order needs no lookup maps.
// Otherwise one index tracks both the current positions and the IDs already visited in historical.
func retainsDefinitions[T interface{ Equals(T) bool }](ctx context.Context, current, historical []T, id func(T) int) error {
	matched, previous := 0, 0
	ordered := true
	for i, v := range current {
		if err := ctx.Err(); err != nil {
			return err
		}
		k := id(v)
		if i > 0 && k <= previous {
			ordered = false
			break
		}
		previous = k
		if matched < len(historical) && k == id(historical[matched]) {
			if !v.Equals(historical[matched]) {
				return manifestCorrupt(ctx, errors.New("restore registry definition conflict"))
			}
			matched++
		}
	}
	if ordered && matched == len(historical) {
		return ctx.Err()
	}
	positions := make(map[int]int, len(current))
	for i, v := range current {
		if err := ctx.Err(); err != nil {
			return err
		}
		k := id(v)
		if _, ok := positions[k]; ok {
			return manifestCorrupt(ctx, errors.New("duplicate current definition ID"))
		}
		positions[k] = i
	}
	missing := false
	for _, v := range historical {
		if err := ctx.Err(); err != nil {
			return err
		}
		k := id(v)
		i, found := positions[k]
		if found && i < 0 {
			return manifestCorrupt(ctx, errors.New("duplicate historical definition ID"))
		}
		positions[k] = -1 // Mark even absent IDs so a repeated missing definition is corruption, not an import.
		if !found {
			missing = true
			continue
		}
		if !current[i].Equals(v) {
			return manifestCorrupt(ctx, errors.New("restore registry definition conflict"))
		}
	}
	if missing {
		return flatRefusal(ctx, "importing missing historical registry entries is unsupported")
	}
	return ctx.Err()
}
