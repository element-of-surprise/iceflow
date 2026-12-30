package catalog

import (
	"slices"
	"sort"
	"strings"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
)

// maxTombstones bounds the blob names the tombstone index holds. Plans beyond it are read again by each check.
const maxTombstones = 1 << 20

// tombstones indexes the candidate blob names of sweep plans. The registry never removes a plan reference and a plan
// is immutable, so an indexed plan is never read again. An index is never modified once published: an update
// publishes a new one, and its collections are read-only, so a set tombstoned returns may share them.
type tombstones struct {
	// version counts published indexes, so a stale update is dropped rather than merged.
	version uint64
	// plans are the sweepKey of each indexed plan.
	plans immutable.Set[string]
	// names are the indexed candidates' full blob names, sorted.
	names immutable.Slice[string]
}

func sweepKey(ref *storage.SweepReference) string {
	return ref.GetPlanLocation() + "\x00" + ref.GetPlanSha256()
}

// tombstoned returns sorted sets of the full blob names that every sweep plan in sweeps tombstones: the index and each
// plan it does not hold. Plans that fit are added to the index. An indexed plan is reused only for a reference that
// still names it at its own sweep's layout name; any other reference is read and checked as an unindexed one is.
func (s *Store) tombstoned(ctx context.Context, sweeps []*storage.SweepReference) ([]immutable.Slice[string], error) {
	s.mu.Lock()
	idx := s.tombs
	s.mu.Unlock()

	sets := []immutable.Slice[string]{idx.names}
	var added []string
	var keys []string
	for _, ref := range sweeps {
		key := sweepKey(ref)
		if idx.plans.Contains(key) && ref.GetPlanLocation() == s.layout.location(sweepName(ref.GetSweepId())) {
			continue
		}
		names, err := s.candidates(ctx, ref)
		if err != nil {
			return nil, err
		}
		sets = append(sets, immutable.NewSlice(names))
		if idx.names.Len()+len(added)+len(names) <= maxTombstones {
			added = append(added, names...)
			keys = append(keys, key)
		}
	}
	if len(keys) == 0 {
		return sets, nil
	}

	names := make([]string, 0, idx.names.Len()+len(added))
	for _, name := range idx.names.All() {
		names = append(names, name)
	}
	names = append(names, added...)
	slices.Sort(names)
	next := tombstones{
		version: idx.version + 1,
		plans:   idx.plans.Union(immutable.NewSet(keys)),
		names:   immutable.NewSlice(slices.Compact(names)),
	}
	s.mu.Lock()
	if s.tombs.version == idx.version {
		s.tombs = next
	}
	s.mu.Unlock()
	return sets, nil
}

// preloadTombstones indexes the sweep plans the registry holds now, outside any section.
func (s *Store) preloadTombstones(ctx context.Context) error {
	record := &storage.LifetimesRecord{}
	if _, err := s.readRecord(ctx, lifetimesName, record); err != nil {
		return err
	}
	_, err := s.tombstoned(ctx, record.GetSweeps())
	return err
}

// sweepPlan is a registered sweep plan and its candidate manifest, read and checked against the registry's reference.
type sweepPlan struct {
	// ref is the plan's own reference, with its SHA-256.
	ref    model.ObjectRef
	record *storage.SweepRecord
	list   *storage.CandidatesRecord
}

// sweep reads the sweep plan a registry reference names and its candidate manifest. The plan must lie at its sweep's
// layout name with the referenced SHA-256 and be for the referenced sweep; the manifest must lie at its content name.
// Both indexing and recovery require a nonempty manifest within the per-plan candidate limit.
func (s *Store) sweep(ctx context.Context, ref *storage.SweepReference) (sweepPlan, error) {
	id := ref.GetSweepId()
	planRef, err := refOf(ctx, ref.GetPlanLocation(), ref.GetPlanSha256())
	if err != nil {
		return sweepPlan{}, err
	}
	plan := &storage.SweepRecord{}
	if _, err := s.readRefRecord(ctx, "sweep plan", planRef, sweepName(id), plan); err != nil {
		return sweepPlan{}, err
	}
	if plan.GetSweepId() != id {
		return sweepPlan{}, corrupt(ctx, "sweep plan %s is for sweep %s", ref.GetPlanLocation(), plan.GetSweepId())
	}
	listRef, err := storageRef(ctx, plan.GetCandidatesManifest())
	if err != nil {
		return sweepPlan{}, err
	}
	list := &storage.CandidatesRecord{}
	if _, err := s.readRefRecord(ctx, "sweep candidates", listRef, candidatesName(digestText(listRef.Digest)), list); err != nil {
		return sweepPlan{}, err
	}
	if n := len(list.GetCandidates()); n == 0 || n > maxSweepCandidates {
		return sweepPlan{}, corrupt(ctx, "sweep %s has %d candidates, not 1 to %d", id, n, maxSweepCandidates)
	}
	return sweepPlan{ref: planRef, record: plan, list: list}, nil
}

// candidates checks every stored candidate as recovery does before returning any tombstone names, sorted.
func (s *Store) candidates(ctx context.Context, ref *storage.SweepReference) ([]string, error) {
	id := ref.GetSweepId()
	plan, err := s.sweep(ctx, ref)
	if err != nil {
		return nil, err
	}
	list := plan.list
	names := make([]string, 0, len(list.GetCandidates()))
	for _, c := range list.GetCandidates() {
		rel, _, err := s.sealedCandidate(ctx, id, c)
		if err != nil {
			return nil, err
		}
		names = append(names, s.layout.name(rel))
	}
	slices.Sort(names)
	return names, nil
}

// buried returns a tombstoned name of sets that is one of names, which are sorted, or lies under one of prefixes, or
// "" when there is none. It checks exact matches before prefixes within each set, even when the exact ranges are disjoint.
func buried(sets []immutable.Slice[string], names, prefixes []string) string {
	for _, set := range sets {
		if set.Len() == 0 {
			continue
		}
		if name := firstBuriedName(set, names); name != "" {
			return name
		}
		for _, prefix := range prefixes {
			if i := lowerBound(set, prefix); i < set.Len() && strings.HasPrefix(set.Get(i), prefix) {
				return set.Get(i)
			}
		}
	}
	return ""
}

// firstBuriedName returns the first common name of a nonempty sorted tombstone set and a sorted name inventory.
// Disjoint ranges need only endpoint comparisons. It skips leading names below the other inventory, then merges
// comparable remaining lengths or probes the larger remainder from the smaller, stopping beyond their common range.
func firstBuriedName(set immutable.Slice[string], names []string) string {
	if len(names) == 0 || names[len(names)-1] < set.Get(0) || set.Get(set.Len()-1) < names[0] {
		return ""
	}
	i, j := 0, 0
	if set.Len() > 1 && set.Get(1) < names[0] {
		i = lowerBound(set, names[0])
	} else if len(names) > 1 && names[1] < set.Get(0) {
		j, _ = slices.BinarySearch(names, set.Get(0))
	}
	tombs, objects := set.Len()-i, len(names)-j
	small, large := min(tombs, objects), max(tombs, objects)
	if large-small <= small { // A merge takes at most three comparisons per element of the smaller inventory.
		for i < set.Len() && j < len(names) {
			switch c := strings.Compare(set.Get(i), names[j]); {
			case c < 0:
				i++
			case c > 0:
				j++
			default:
				return names[j]
			}
		}
		return ""
	}
	if tombs < objects {
		for ; i < set.Len(); i++ {
			name := set.Get(i)
			if name > names[len(names)-1] {
				break
			}
			if _, ok := slices.BinarySearch(names[j:], name); ok {
				return name
			}
		}
	} else {
		for _, name := range names[j:] {
			if name > set.Get(set.Len()-1) {
				break
			}
			if pos := lowerBound(set, name); pos < set.Len() && set.Get(pos) == name {
				return name
			}
		}
	}
	return ""
}

// lowerBound is the index of the first name of sorted set that is not before name, or set.Len() when there is none.
func lowerBound(set immutable.Slice[string], name string) int {
	return sort.Search(set.Len(), func(i int) bool { return set.Get(i) >= name })
}

// closureNames checks a resolved closure of tables of snapshot and returns its objects' full blob names, sorted. Every
// object must have a known role and an exact location in the catalog's scope. Repeated observations of a location
// must agree on digest, size and role; table metadata and index manifests must match their persisted references.
func (s *Store) closureNames(ctx context.Context, snapshot model.ImCatalogSnapshot, tables []model.ImTable, objects immutable.Slice[ClosureObject]) ([]string, error) {
	type entry struct {
		digest model.Digest
		size   int64
		role   ObjectRole
	}
	seen := make(map[string]entry, objects.Len())
	names := make([]string, 0, objects.Len())
	for _, o := range objects.All() {
		if o.Role < RoleData || o.Role > RoleIndexRun || o.Ref.Size < 0 {
			return nil, corrupt(ctx, "closure of snapshot %s has object %s of unknown role or length", snapshot.GetID(), o.Ref.Location)
		}
		rel, ok := s.layout.relative(o.Ref.Location)
		if !ok {
			return nil, corrupt(ctx, "closure of snapshot %s has object %s outside the catalog's scope", snapshot.GetID(), o.Ref.Location)
		}
		current := entry{digest: o.Ref.Digest, size: o.Ref.Size, role: o.Role}
		if prev, ok := seen[o.Ref.Location]; ok {
			if prev != current {
				return nil, corrupt(ctx, "closure of snapshot %s has object %s twice with different digests, sizes or roles",
					snapshot.GetID(), o.Ref.Location)
			}
			continue
		}
		seen[o.Ref.Location] = current
		names = append(names, s.layout.name(rel))
	}
	has := func(ref model.ObjectRef, role ObjectRole) bool {
		e, ok := seen[ref.Location]
		return ok && e.digest == ref.Digest && e.role == role
	}
	for _, t := range tables {
		if !has(t.GetMetadata(), RoleIcebergMetadata) {
			return nil, corrupt(ctx, "closure of snapshot %s omits table %s's metadata", snapshot.GetID(), t.GetID())
		}
		for _, index := range t.GetIndexes().All() {
			if !has(index.Manifest, RoleIndexManifest) {
				return nil, corrupt(ctx, "closure of snapshot %s omits table %s's index manifest %s", snapshot.GetID(), t.GetID(), index.Manifest.Location)
			}
		}
	}
	slices.Sort(names)
	return names, nil
}
