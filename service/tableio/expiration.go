package tableio

import (
	"bytes"
	"encoding/json/jsontext"
	"io"
	"strconv"
	"strings"

	"github.com/apache/iceberg-go/table"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
	"go.opentelemetry.io/otel/metric"
)

// ExpirationPolicy supplies conservative age/count inputs for an observation, never maintenance authority.
type ExpirationPolicy struct {
	// AsOfMS is the caller's asserted lower bound on current Unix time in milliseconds; the reader does not certify it.
	AsOfMS int64
	// MaxAgeMS is the positive minimum age in milliseconds; a snapshot exactly this old remains retained.
	MaxAgeMS int64
	// KeepLast is the positive minimum number of snapshots retained along main, including current.
	KeepLast int
	// Inventory bounds the snapshot and ref counts independently, from one to 4096. Stored inventories must
	// fit before native parsing, and the parsed refs, including an implicit main, must still fit afterward.
	Inventory int
	// Retain additionally protects these exact native snapshot IDs, not their ancestors. IDs must be positive,
	// distinct and present in the selected metadata; an empty set does not weaken any other retention rule.
	Retain immutable.Slice[int64]
}

// validate checks declared logical bounds before cursor admission. Strictly ordered IDs in either direction,
// even if rotated, need no index. A repeated endpoint is refused without indexing the interior.
func (p ExpirationPolicy) validate(ctx context.Context) error {
	if p.AsOfMS <= 0 || p.MaxAgeMS <= 0 || p.KeepLast <= 0 || p.Inventory <= 0 || p.Inventory > model.MaxExpirationSnapshots {
		return errors.ErrInvalidArgument(ctx, errors.New("invalid snapshot retention policy"))
	}
	if p.Retain.Len() > p.Inventory {
		return flatBound(ctx)
	}
	if n := p.Retain.Len(); n > 1 && p.Retain.Get(0) == p.Retain.Get(n-1) {
		return errors.ErrInvalidArgument(ctx, errors.New("retained snapshot IDs must be positive and distinct"))
	}
	var prev int64
	if n := p.Retain.Len(); n > 1 {
		prev = p.Retain.Get(n - 1)
	}
	// Count the closing edge too: at most one rise or one fall makes the entire cycle a rotated strict ordering.
	var rises, falls int
	for i := range p.Retain.Len() {
		id := p.Retain.Get(i)
		if id <= 0 || id == prev {
			return errors.ErrInvalidArgument(ctx, errors.New("retained snapshot IDs must be positive and distinct"))
		}
		if id > prev {
			rises++
		} else {
			falls++
		}
		if rises > 1 && falls > 1 {
			seen := make(map[int64]bool, p.Retain.Len())
			for _, other := range p.Retain.All() {
				if other <= 0 || seen[other] {
					return errors.ErrInvalidArgument(ctx, errors.New("retained snapshot IDs must be positive and distinct"))
				}
				seen[other] = true
			}
			break
		}
		prev = id
	}
	return ctx.Err()
}

// ReadExpirationCandidates returns caller-owned IDs of old main ancestors, newest first, from one exact
// protected v2 metadata object. It retains explicit IDs, all tag targets, every available ancestor of every non-main branch
// and at least main's configured count and age. It never expires refs, nominates side-history snapshots or
// follows absent parents. Table-wide minimum count and maximum age can extend retention, never shorten it.
// An explicit gc.enabled must be exactly "true"; it is not deletion authority. Other retention properties are unsupported.
// The caller retains its underlying pin. No ID is a file, an authorization to change metadata, a release of
// historical registrations or evidence that physical deletion is safe. A refusal returns no IDs. Only a successful
// observation, including an empty selection, records its candidate count after the protected read is released.
func (m *Manager) ReadExpirationCandidates(ctx context.Context, store *catalog.Store, r MetadataRead, p ExpirationPolicy) ([]int64, error) {
	if err := p.validate(ctx); err != nil {
		return nil, err
	}
	if r.Record.Location() == "" {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("retention observation needs an exact catalog record"))
	}
	count, err := context.Meter(ctx).Int64Histogram("iceflow.expiration.candidates", metric.WithUnit("{snapshot}"),
		metric.WithDescription("Snapshot candidates per successful protected expiration observation"))
	if err != nil {
		return nil, errors.E(ctx, errors.CatInternal, errors.TypeInternal, err)
	}
	ids, err := protectedTable(ctx, store, r, maxClosureObjects, func(root *catalog.ReadRoot) ([]int64, error) {
		raw, err := m.metadataBytes(ctx, root, r)
		if err != nil {
			return nil, err
		}
		return p.candidates(ctx, raw, r.Table.GetID())
	})
	if err != nil {
		return nil, err
	}
	count.Record(ctx, int64(len(ids)))
	return ids, nil
}

// candidates interprets only complete metadata bytes whose exact reference the caller has confirmed.
// Positive sequence numbers must be unique across the retained inventory, not merely increasing along each branch.
func (p ExpirationPolicy) candidates(ctx context.Context, raw []byte, id model.TableID) ([]int64, error) {
	meta, err := expirationParent(ctx, raw, id, p.Inventory)
	if err != nil {
		return nil, err
	}
	return p.selectAncestors(ctx, meta)
}

// expirationSource retains the parsed parent and the exact snapshot inventory validated by checkedSnapshots.
type expirationSource struct {
	table.Metadata
	*snapshotInventory
}

// expirationParent validates the exact selected v2 metadata once for both retention selection and child construction.
// A nonempty snapshot log must end at the current snapshot even when no snapshot is eligible to expire.
// No native parse is attempted after observed cancellation, above the 4 MiB ceiling or above either inventory limit.
func expirationParent(ctx context.Context, raw []byte, id model.TableID, limit int) (*expirationSource, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(raw) > flatLimit {
		return nil, flatBound(ctx)
	}
	if err := checkExpirationInventory(ctx, raw, limit); err != nil {
		return nil, err
	}
	meta, err := table.ParseMetadataBytes(raw)
	if err != nil {
		return nil, manifestCorrupt(ctx, err)
	}
	if meta.TableUUID().String() != id.String() {
		return nil, manifestCorrupt(ctx, errors.New("retention metadata table mismatch"))
	}
	if meta.FormatVersion() != 2 {
		return nil, flatRefusal(ctx, "retention requires v2 metadata")
	}
	inventory, err := checkedSnapshots(ctx, meta, raw)
	if err != nil {
		return nil, err
	}
	if err := matchSnapshotLogHead(ctx, meta, inventory.logHead); err != nil {
		return nil, err
	}
	return &expirationSource{meta, inventory}, nil
}

// checkExpirationInventory counts stored snapshots and named refs separately, without decoding their contents.
// Inventories and history logs must use their declared containers and hold objects. Each inventory is bounded
// independently; history logs may contain repeated visits and do not count against either inventory.
// Duplicate or case-ambiguous declarations are refused before native parsing can reinterpret them.
func checkExpirationInventory(ctx context.Context, raw []byte, limit int) error {
	d := jsontext.NewDecoder(bytes.NewBuffer(raw), jsontext.AllowDuplicateNames(true))
	if t, err := d.ReadToken(); err != nil || t.Kind() != '{' {
		return manifestCorrupt(ctx, errors.Join(err, errors.New("expected a retention metadata object")))
	}
	var snapshots, refs, snapshotLog, metadataLog bool
	for d.PeekKind() != '}' {
		if err := ctx.Err(); err != nil {
			return err
		}
		key, err := d.ReadToken()
		if err != nil {
			return manifestCorrupt(ctx, err)
		}
		name := key.String()
		var seen *bool
		open, close := jsontext.Kind('['), jsontext.Kind(']')
		switch name {
		case "snapshot-log":
			seen = &snapshotLog
		case "metadata-log":
			seen = &metadataLog
		case "snapshots":
			seen = &snapshots
		case "refs":
			seen, open, close = &refs, '{', '}'
		default:
			if strings.EqualFold(name, "refs") || strings.EqualFold(name, "snapshots") ||
				strings.EqualFold(name, "snapshot-log") || strings.EqualFold(name, "metadata-log") {
				return manifestCorrupt(ctx, errors.New("ambiguous retention field name"))
			}
			if err := d.SkipValue(); err != nil {
				return manifestCorrupt(ctx, err)
			}
			continue
		}
		if *seen || d.PeekKind() != open {
			return manifestCorrupt(ctx, errors.New("repeated or malformed retention field"))
		}
		*seen = true
		if _, err := d.ReadToken(); err != nil {
			return manifestCorrupt(ctx, err)
		}
		for n := 0; d.PeekKind() != close; n++ {
			if err := ctx.Err(); err != nil {
				return err
			}
			if name == "refs" {
				if _, err := d.ReadToken(); err != nil {
					return manifestCorrupt(ctx, err)
				}
			}
			if d.PeekKind() != '{' {
				return manifestCorrupt(ctx, errors.New("retention entry must be an object"))
			}
			if n == limit && (name == "refs" || name == "snapshots") {
				return flatBound(ctx)
			}
			if err := d.SkipValue(); err != nil {
				return manifestCorrupt(ctx, err)
			}
		}
		if _, err := d.ReadToken(); err != nil {
			return manifestCorrupt(ctx, err)
		}
	}
	if _, err := d.ReadToken(); err != nil {
		return manifestCorrupt(ctx, err)
	}
	if _, err := d.ReadToken(); err != io.EOF {
		return manifestCorrupt(ctx, errors.Join(err, errors.New("trailing data after retention metadata")))
	}
	return ctx.Err()
}

// snapshotLimitKey reports whether a property is a supported table-wide count or age floor independent of the schema.
func snapshotLimitKey(key string) bool {
	return key == table.MinSnapshotsToKeepKey || key == table.MaxSnapshotAgeMsKey
}

// schemaPolicy recognizes table-wide settings that a schema edit can preserve without interpreting a field name.
// The default metrics mode uses the replacement writer's grammar without moving or normalizing the property.
// Both GC switch values are safe to copy. A positive metadata-log cap bounds history records, not file lifetime;
// automatic metadata deletion must remain explicitly disabled if declared.
func schemaPolicy(ctx context.Context, key, value string) (bool, error) {
	switch key {
	case table.DefaultWriteMetricsModeKey:
		_, err := parseColumnMode(ctx, value)
		return true, err
	case "gc.enabled":
		if value != "true" && value != "false" {
			return true, flatRefusal(ctx, "ambiguous table GC setting")
		}
		return true, nil
	case table.MetadataPreviousVersionsMaxKey:
		n, err := strconv.ParseUint(value, 10, 31)
		if err != nil || n == 0 {
			return true, flatRefusal(ctx, "schema edit requires a positive metadata-log limit")
		}
		return true, nil
	case table.MetadataDeleteAfterCommitEnabledKey:
		return true, metadataDeletionMode(ctx, value)
	}
	if !snapshotLimitKey(key) {
		return false, nil
	}
	_, err := (ExpirationPolicy{}).withSnapshotLimit(ctx, key, value)
	return true, err
}

// metadataDeletionMode requires native automatic metadata deletion to be disabled. Only fenced GC may delete files.
func metadataDeletionMode(ctx context.Context, value string) error {
	if value != "false" {
		return flatRefusal(ctx, "automatic metadata deletion must be disabled")
	}
	return nil
}

// withSnapshotLimit parses one recognized table retention floor and returns the stricter policy.
func (p ExpirationPolicy) withSnapshotLimit(ctx context.Context, key, value string) (ExpirationPolicy, error) {
	bits := 63
	if key == table.MinSnapshotsToKeepKey {
		bits = 31
	}
	n, err := strconv.ParseUint(value, 10, bits)
	if err != nil || key == table.MinSnapshotsToKeepKey && n == 0 {
		return p, flatRefusal(ctx, "invalid table retention count or age")
	}
	if key == table.MinSnapshotsToKeepKey {
		p.KeepLast = max(p.KeepLast, int(n))
	} else {
		p.MaxAgeMS = max(p.MaxAgeMS, int64(n))
	}
	return p, nil
}

// tableLimits strengthens the caller's retention floors without interpreting other GC policies or expiring refs.
// The count must be positive; a zero table age still leaves the caller's positive age in force.
func (p ExpirationPolicy) tableLimits(ctx context.Context, meta table.Metadata) (ExpirationPolicy, error) {
	for k, value := range meta.Properties() {
		if snapshotLimitKey(k) {
			next, err := p.withSnapshotLimit(ctx, k, value)
			if err != nil {
				return p, err
			}
			p = next
			continue
		}
		switch k {
		case "gc.enabled":
			if value != "true" {
				return p, flatRefusal(ctx, "expiration requires GC not to be disabled or ambiguous")
			}
		case "max-snapshot-age-ms", "min-snapshots-to-keep", "max-ref-age-ms":
			return p, flatRefusal(ctx, "legacy retention properties are unsupported")
		}
		if strings.HasPrefix(k, "history.expire.") {
			return p, flatRefusal(ctx, "unrecognized or unsupported table retention property")
		}
	}
	return p, nil
}

// needsExactHold reports whether an exact retention request adds protection beyond main's head and the age cutoff.
func needsExactHold(s *table.Snapshot, head, cutoff int64) bool {
	return s.SnapshotID != head && s.TimestampMs < cutoff
}

// selectAncestors applies the validated policy to the snapshot inventory of the parent validated by expirationParent.
// The parent's acyclic ID links, not its sequence numbers, order snapshots retained from v1. The ID index
// addresses the inventory by position. Exact holds protect one snapshot; reaching a non-main branch's
// marked ancestry ends the main walk because all its remaining available ancestors are already protected.
// A caller, table or main-branch floor covering the entire inventory skips ancestry walks, not ref and current-head checks.
// Explicit holds covering the inventory do the same after confirming membership of every distinct ID.
// Another branch at main's head also protects the entire main chain. An exact hold adds nothing at main's head or
// on a snapshot already retained by age; neither exemption applies to a branch's older ancestors.
func (p ExpirationPolicy) selectAncestors(ctx context.Context, meta *expirationSource) ([]int64, error) {
	all := meta.snapshots
	if len(all) > p.Inventory {
		return nil, flatBound(ctx)
	}
	p, err := p.tableLimits(ctx, meta)
	if err != nil {
		return nil, err
	}
	mainRef := meta.Ref()
	if mainRef.MinSnapshotsToKeep != nil {
		p.KeepLast = max(p.KeepLast, *mainRef.MinSnapshotsToKeep)
	}
	if mainRef.MaxSnapshotAgeMs != nil {
		p.MaxAgeMS = max(p.MaxAgeMS, *mainRef.MaxSnapshotAgeMs)
	}
	positions := meta.positions
	// hold records independent exact-ID and branch-ancestry protections in one byte per inventory entry.
	type hold uint8
	const (
		exact hold = 1 << iota
		branch
	)
	keepAll := p.KeepLast >= len(all) || p.MaxAgeMS >= p.AsOfMS || p.Retain.Len() == len(all)
	cutoff := p.AsOfMS - p.MaxAgeMS
	head := mainRef.SnapshotID
	limit := p.Inventory
	var holds []hold
	for _, id := range p.Retain.All() {
		i, ok := positions[id]
		if !ok {
			return nil, errors.ErrInvalidArgument(ctx, errors.New("explicitly retained snapshot missing from selected metadata"))
		}
		if !keepAll && needsExactHold(&all[i], head, cutoff) {
			if holds == nil {
				holds = make([]hold, len(all))
			}
			holds[i] = exact
		}
	}
	count, main := 0, int64(0)
	for name, ref := range meta.Refs() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		count++
		if count > limit {
			return nil, flatBound(ctx)
		}
		i, ok := positions[ref.SnapshotID]
		if !ok {
			return nil, manifestCorrupt(ctx, errors.New("missing snapshot at ref head"))
		}
		if name == table.MainBranch {
			if ref.Type != table.BranchRef {
				return nil, manifestCorrupt(ctx, errors.New("main is not a branch"))
			}
			main = ref.SnapshotID
			continue
		}
		if ref.Type == table.BranchRef && ref.SnapshotID == head {
			keepAll = true
		}
		if keepAll || (ref.Type != table.BranchRef && !needsExactHold(&all[i], head, cutoff)) {
			continue
		}
		if holds == nil {
			holds = make([]hold, len(all))
		}
		holds[i] |= exact
		for ref.Type == table.BranchRef && ok && holds[i]&branch == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			holds[i] |= branch
			i, ok = meta.parentPosition(i)
		}
	}
	current := meta.CurrentSnapshot()
	if main == 0 || current == nil || current.SnapshotID != main {
		return nil, flatRefusal(ctx, "retention requires a current main snapshot")
	}
	if keepAll {
		return nil, ctx.Err()
	}
	var result []int64
	i, ok := positions[main]
	for pos := 0; ok && (holds == nil || holds[i]&branch == 0); pos++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		s := &all[i]
		if pos >= p.KeepLast && s.TimestampMs < cutoff && (holds == nil || holds[i] == 0) {
			result = append(result, s.SnapshotID)
		}
		i, ok = meta.parentPosition(i)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return result, nil
}
