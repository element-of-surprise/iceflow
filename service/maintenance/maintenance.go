// Package maintenance owns bounded background maintenance and deletion-fenced physical GC.
package maintenance

import (
	"math/bits"
	"sort"
	"time"

	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/admission"
	"github.com/element-of-surprise/iceflow/service/internal/blobname"
	"github.com/element-of-surprise/iceflow/service/internal/required"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/tableio"
	"github.com/element-of-surprise/iceflow/service/transaction"
	"github.com/gostdlib/base/values/immutable"
)

// NewArgs supplies caller-owned maintenance dependencies and positive scheduling and retention settings.
// The catalog enforces its own retention policy; Sweep does not derive deletion eligibility from these settings.
type NewArgs struct {
	// Store is the service's Blob backend. Sweep never uses it to delete directly.
	Store blob.Store
	// Catalog owns nomination, fencing, sealed-plan recovery and physical deletion.
	Catalog catalog.Repository
	// Tables supplies native table I/O for maintenance operations.
	Tables *tableio.Manager
	// Transactions coordinates owner-executed maintenance commands.
	Transactions *transaction.Coordinator
	// Interval is the configured interval between scheduled passes.
	Interval time.Duration
	// OrphanGrace is the configured minimum age for orphan collection.
	OrphanGrace time.Duration
	// History is the configured catalog history retention interval.
	History time.Duration
	// Results is the configured result payload retention interval.
	Results time.Duration
	// IcebergAge is the configured snapshot expiration age.
	IcebergAge time.Duration
	// IcebergCount is the minimum number of native snapshots to retain.
	IcebergCount int
}

// validate checks required clients and positive maintenance and retention settings; it verifies no authority.
func (a NewArgs) validate() error {
	if required.Missing(a.Store) || required.Missing(a.Catalog) || a.Tables == nil || a.Transactions == nil {
		return errors.New("maintenance requires storage, catalog, table I/O and transactions")
	}
	if a.Interval <= 0 || a.OrphanGrace <= 0 || a.History <= 0 || a.Results <= 0 || a.IcebergAge <= 0 || a.IcebergCount < 1 {
		return errors.New("maintenance requires positive intervals, retention and minimum snapshot count")
	}
	return nil
}

// Manager coordinates caller-driven maintenance. Copies of a constructed Manager share admission and shutdown;
// its zero value admits no operations. Close does not close its caller-owned dependencies.
type Manager struct {
	args NewArgs
	life *maintenanceLife
}

// New constructs a caller-driven manager and starts no work. Its dependencies remain caller-owned.
func New(ctx context.Context, args NewArgs) (*Manager, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := args.validate(); err != nil {
		return nil, errors.ErrInvalidArgument(ctx, err)
	}
	return &Manager{args: args, life: &maintenanceLife{gate: admission.New()}}, nil
}

// Run performs one caller-driven GC pass through [Manager.Sweep] and returns its result unchanged. It starts no
// periodic worker and does not choose tables for compaction or snapshot expiration.
func (m *Manager) Run(ctx context.Context) error { return m.Sweep(ctx) }

// RunPeriodic performs a GC pass immediately, then waits Interval after each pass before starting the next.
// Only one periodic caller is admitted across copies; explicit Sweep calls still rely on the catalog worker lease.
// An empty inventory or a direct no-collectible result with no returned seal evidence is idle. Every other failure stops
// the loop. The loop runs synchronously until failure, caller cancellation or Close; it starts no goroutine and
// schedules neither compaction nor expiration. Nothing in service startup invokes it.
func (m *Manager) RunPeriodic(ctx context.Context) error {
	return m.periodic(ctx, func(call context.Context) error { return m.sweep(call, true) })
}

// periodic owns one runner across manager copies, joining each synchronous pass before waiting for another.
func (m *Manager) periodic(ctx context.Context, pass func(context.Context) error) error {
	call, leave, err := m.enter(ctx)
	if err != nil {
		return err
	}
	defer leave()
	l := m.life
	l.mu.Lock()
	if l.periodic {
		l.mu.Unlock()
		return errors.E(ctx, errors.CatResource, errors.TypeTemporaryUnavailable, errors.New("periodic maintenance already running"))
	}
	l.periodic = true
	l.mu.Unlock()
	defer func() {
		l.mu.Lock()
		l.periodic = false
		l.mu.Unlock()
	}()
	for {
		if err := call.Err(); err != nil {
			return err
		}
		if err := pass(call); err != nil {
			return err
		}
		timer := time.NewTimer(m.args.Interval)
		select {
		case <-timer.C:
		case <-call.Done():
			timer.Stop()
			return call.Err()
		}
	}
}

// Sweep completes previously sealed plans first, then nominates table outputs and result payloads in one bounded
// pass. Only the catalog may seal candidates and conditionally delete them. Both listings must succeed before a
// new fence; a successful listing returned at cancellation is discarded before checking its size. An empty
// inventory needs no fence, while a fence refusal (including no collectible candidate) is
// returned unchanged. A failure can leave completed work or a sealed plan for the next invocation. No step retries.
func (m *Manager) Sweep(ctx context.Context) error {
	ctx, leave, err := m.enter(ctx)
	if err != nil {
		return err
	}
	defer leave()
	return m.sweep(ctx, false)
}

// ResumeSealed completes only the plans the catalog reports in one sealed-plan inventory, stopping on the
// first failure. Before dispatching any completion it refuses more than 64 pending plans, a malformed handle,
// a repeated plan ID or a location claimed by multiple plans. It does not discover candidates or create a fence.
func (m *Manager) ResumeSealed(ctx context.Context) error {
	call, leave, err := m.enter(ctx)
	if err != nil {
		return err
	}
	defer leave()
	return m.resumeSealed(call)
}

// resumeSealed checks inventory size, handle shape and uniqueness of IDs and candidate locations before recovery.
// Validation retains at most one cursor and one ID per pending seal.
func (m *Manager) resumeSealed(ctx context.Context) error {
	c := m.args.Catalog
	plans, err := c.SealedDeletions(ctx)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	const recoveryLimit = 64 // Maximum pending seals in the catalog protocol.
	if plans.Len() > recoveryLimit {
		return errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.New("sealed plans exceed one recovery pass"))
	}
	seen := make(map[string]struct{}, plans.Len())
	for _, plan := range plans.All() {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := plan.CheckShape(); err != nil {
			return errors.E(ctx, errors.CatStorage, errors.TypeCorruptMetadata, errors.Join(err, errors.ErrPermanent))
		}
		if _, ok := seen[plan.ID]; ok {
			return errors.E(ctx, errors.CatStorage, errors.TypeCorruptMetadata, errors.Join(errors.New("sealed inventory repeats a plan ID"), errors.ErrPermanent))
		}
		seen[plan.ID] = struct{}{}
	}
	if err := checkSealLocations(ctx, plans); err != nil {
		return err
	}
	for _, plan := range plans.All() {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := c.CompleteDeletion(ctx, plan); err != nil {
			return err
		}
	}
	return ctx.Err()
}

// sweep executes one admitted pass, validating the managed inventory before starting the result listing.
// idleOK affects only a direct no-collectible response from the fence itself.
func (m *Manager) sweep(ctx context.Context, idleOK bool) error {
	if err := m.resumeSealed(ctx); err != nil {
		return err
	}
	c := m.args.Catalog
	tables, err := c.DiscoverManagedOutputs(ctx, listingLimit)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if tables.Len() > listingLimit {
		return errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.New("managed nominations exceed one sweep"))
	}
	nominated, err := indexListing(ctx, tables)
	if err != nil {
		return err
	}
	results, err := c.DiscoverResultPayloads(ctx, listingLimit)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if results.Len() > listingLimit-tables.Len() {
		return errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.New("combined nominations exceed one sweep"))
	}
	nominated, err = extendListing(ctx, tables, results, nominated)
	if err != nil {
		return err
	}
	return m.fence(ctx, sweepNominations(tables, results), nominated, idleOK)
}

// sweepNominations combines the validated, count-bounded inventories in listing order for one fence.
// A single inventory is already immutable; only a mixed sweep needs another backing slice.
func sweepNominations(tables, results immutable.Slice[model.ObjectRef]) immutable.Slice[model.ObjectRef] {
	if tables.Len() == 0 {
		return results
	}
	if results.Len() == 0 {
		return tables
	}
	refs := make([]model.ObjectRef, tables.Len()+results.Len())
	for i, ref := range tables.All() {
		refs[i] = ref
	}
	for i, ref := range results.All() {
		refs[tables.Len()+i] = ref
	}
	return immutable.NewSlice(refs)
}

// CollectTablePartition nominates one table's managed outputs under a transaction-ID prefix, then submits
// only those observations to the ordinary deletion fence. The visit limit is 1 through 4096. Unlike [Manager.Sweep],
// this call does not recover old seals or discover other partitions. Invalid table components or transaction prefixes
// are refused before discovery. On interruption Sweep can recover a seal.
func (m *Manager) CollectTablePartition(ctx context.Context, table model.TableName, prefix string, limit int) error {
	call, leave, err := m.enterListing(ctx, limit)
	if err != nil {
		return err
	}
	defer leave()
	refs, err := m.listTable(call, table, prefix, limit)
	if err != nil {
		return err
	}
	return m.collect(call, refs, limit, false)
}

// CollectAttempt nominates files from one exact table-attempt directory, even if the whole transaction's
// listing exceeds its bound. The limit counts all listed names, including ignored ones. Only a confirmed
// deletion fence may remove files. An invalid table or attempt is refused before discovery.
// It does not enumerate attempts, recover previous seals or remove results.
func (m *Manager) CollectAttempt(ctx context.Context, d catalog.OutputDirectory, limit int) error {
	call, leave, err := m.enterListing(ctx, limit)
	if err != nil {
		return err
	}
	defer leave()
	if !blobname.IsSegment(d.Table.Namespace()) || !blobname.IsSegment(d.Table.Name()) {
		return errors.ErrInvalidArgument(call, errors.New("invalid table for attempt collection"))
	}
	if err := checkAttempt(call, d.Attempt); err != nil {
		return err
	}
	refs, err := m.args.Catalog.DiscoverOutputs(call, d, limit)
	if err != nil {
		return err
	}
	return m.collect(call, refs, limit, false)
}

// CollectNamespace nominates outputs of all tables in one literal namespace, including tables absent from
// retained history. The caller supplies the namespace and a limit of 1 through 4096 visited Blob names.
// An invalid namespace dispatches no listing. A crowded namespace creates no seal. Like [Manager.CollectTablePartition],
// it neither recovers earlier seals nor discovers result payloads, and only the catalog's fence determines eligibility.
func (m *Manager) CollectNamespace(ctx context.Context, namespace string, limit int) error {
	call, leave, err := m.enterListing(ctx, limit)
	if err != nil {
		return err
	}
	defer leave()
	if !blobname.IsSegment(namespace) {
		return errors.ErrInvalidArgument(call, errors.New("invalid namespace for collection"))
	}
	refs, err := m.args.Catalog.DiscoverNamespaceOutputs(call, namespace, limit)
	if err != nil {
		return err
	}
	return m.collect(call, refs, limit, false)
}

// CollectTablePrefix narrows [Manager.CollectNamespace] to table names starting with a literal nonempty segment.
// It visits at most limit names (1 through 4096), returns a listing failure without a fence and submits only the
// complete nominations to ordinary fenced collection. Invalid segments dispatch no listing.
// It does not enumerate other prefixes or recover old seals.
func (m *Manager) CollectTablePrefix(ctx context.Context, namespace, prefix string, limit int) error {
	call, leave, err := m.enterListing(ctx, limit)
	if err != nil {
		return err
	}
	defer leave()
	if !blobname.IsSegment(namespace) || !blobname.IsSegment(prefix) {
		return errors.ErrInvalidArgument(call, errors.New("invalid namespace or table prefix for collection"))
	}
	refs, err := m.args.Catalog.DiscoverTablePrefix(call, namespace, prefix, limit)
	if err != nil {
		return err
	}
	return m.collect(call, refs, limit, false)
}

// CollectNamespacePrefix nominates managed files across namespaces starting with prefix, without requiring a
// catalog table inventory. The caller chooses one literal nonempty segment and a visit limit of 1 through 4096.
// An invalid prefix dispatches no listing. An incomplete listing never reaches the fence.
// It neither recovers earlier seals nor discovers result payloads.
func (m *Manager) CollectNamespacePrefix(ctx context.Context, prefix string, limit int) error {
	call, leave, err := m.enterListing(ctx, limit)
	if err != nil {
		return err
	}
	defer leave()
	if !blobname.IsSegment(prefix) {
		return errors.ErrInvalidArgument(call, errors.New("invalid namespace prefix for collection"))
	}
	refs, err := m.args.Catalog.DiscoverNamespacePrefix(call, prefix, limit)
	if err != nil {
		return err
	}
	return m.collect(call, refs, limit, false)
}

// CollectResultPartition nominates result payloads under one transaction-ID prefix, never table files. As
// with [Manager.CollectTablePartition], a listing failure creates no seal and only the catalog judges eligibility.
// An invalid prefix dispatches no listing. Neither success nor an empty observation means all results were examined.
func (m *Manager) CollectResultPartition(ctx context.Context, prefix string, limit int) error {
	call, leave, err := m.enterListing(ctx, limit)
	if err != nil {
		return err
	}
	defer leave()
	refs, err := m.listResults(call, prefix, limit)
	if err != nil {
		return err
	}
	return m.collect(call, refs, limit, false)
}

// CollectAttemptResult submits a known attempt's result nomination to the ordinary deletion fence. A live result
// returns the fence's refusal. An invalid attempt dispatches no listing. Missing results require no fence.
// The visit limit counts ignored names too, but a successful listing may nominate at most one payload.
// A contradictory multi-result answer is refused before fencing. No table files or control records are nominated.
func (m *Manager) CollectAttemptResult(ctx context.Context, key model.AttemptKey, limit int) error {
	call, leave, err := m.enterListing(ctx, limit)
	if err != nil {
		return err
	}
	defer leave()
	if err := checkAttempt(call, key); err != nil {
		return err
	}
	refs, err := m.args.Catalog.DiscoverAttemptResult(call, key, limit)
	if err != nil {
		return err
	}
	if err := call.Err(); err != nil {
		return err
	}
	if refs.Len() > 1 {
		return errors.E(call, errors.CatStorage, errors.TypeCorruptMetadata,
			errors.Join(errors.New("one attempt cannot nominate multiple result payloads"), errors.ErrPermanent))
	}
	return m.collect(call, refs, limit, false)
}

// checkAttempt rejects keys that cannot name an exact attempt before either file or result discovery.
func checkAttempt(ctx context.Context, key model.AttemptKey) error {
	if !key.Transaction().Valid() || key.Attempt() == 0 {
		return errors.ErrInvalidArgument(ctx, errors.New("invalid transaction or attempt for collection"))
	}
	return nil
}

// collect refuses excessive inventories, missing locations, negative sizes and repeated locations before fencing.
// A successful fence returns a nonempty subset of those exact observations before this pass dispatches completion.
func (m *Manager) collect(ctx context.Context, refs immutable.Slice[model.ObjectRef], limit int, idleOK bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if refs.Len() > min(limit, listingLimit) {
		return errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.New("nominations exceed the listing bound"))
	}
	nominated, err := indexListing(ctx, refs)
	if err != nil {
		return err
	}
	return m.fence(ctx, refs, nominated, idleOK)
}

// listingIndex locates nominations without changing fence order. Without a map, a nonzero split marks two
// individually ordered, interleaved ranges; otherwise the locations are strictly increasing starting at pivot.
type listingIndex struct {
	positions map[string]int
	pivot     int
	split     int
}

// indexListing validates one immutable listing. A zero index on success denotes strictly increasing locations;
// unordered or malformed input takes the same distinct-location and shape checks used for a mixed sweep.
func indexListing(ctx context.Context, refs immutable.Slice[model.ObjectRef]) (listingIndex, error) {
	return extendListing(ctx, immutable.Slice[model.ObjectRef]{}, refs, listingIndex{})
}

// extendListing checks the second and final listing after a prefix validated by indexListing. Two strictly ordered
// ranges need no map, even when they interleave. When one is sparse, look up its names in the larger range.
// Malformed refs and adjacent repeats, including a shared boundary between listings, need no new index to refuse.
// At the first descent both the validated prefix and the preceding entries in this listing are sorted: search for
// the descending location before allocating an index for an unordered listing.
func extendListing(ctx context.Context, prefix, refs immutable.Slice[model.ObjectRef], index listingIndex) (listingIndex, error) {
	if index.positions != nil {
		if err := addObservations(ctx, index.positions, refs); err != nil {
			return listingIndex{}, err
		}
		return index, nil
	}
	if prefix.Len() != 0 && refs.Len() != 0 && prefix.Get(prefix.Len()-1).Location == refs.Get(0).Location {
		if err := ctx.Err(); err != nil {
			return listingIndex{}, err
		}
		return listingIndex{}, checkObservation(ctx, refs.Get(0), true)
	}
	prev := ""
	for i, ref := range refs.All() {
		if ref.Location <= prev || ref.Size < 0 {
			if err := ctx.Err(); err != nil {
				return listingIndex{}, err
			}
			repeated := ref.Location == prev
			if ref.Location < prev && ref.Location != "" && ref.Size >= 0 {
				at := seekNomination(refs, 0, i, ref.Location, true)
				repeated = at < i && refs.Get(at).Location == ref.Location
				if !repeated && prefix.Len() != 0 && ref.Location <= prefix.Get(prefix.Len()-1).Location {
					at = seekNomination(prefix, 0, prefix.Len(), ref.Location, true)
					repeated = prefix.Get(at).Location == ref.Location
				}
			}
			if err := checkObservation(ctx, ref, repeated); err != nil {
				return listingIndex{}, err
			}
			index = listingIndex{positions: make(map[string]int, prefix.Len()+refs.Len())}
			if err := addObservations(ctx, index.positions, prefix); err != nil {
				return listingIndex{}, err
			}
			if err := addObservations(ctx, index.positions, refs); err != nil {
				return listingIndex{}, err
			}
			return index, nil
		}
		prev = ref.Location
	}
	if prefix.Len() != 0 && refs.Len() != 0 && refs.Get(0).Location <= prefix.Get(prefix.Len()-1).Location {
		if prev < prefix.Get(0).Location {
			index.pivot = prefix.Len()
		} else {
			index.split = prefix.Len()
			if err := checkLocationPair(ctx, refs, prefix); err != nil {
				return listingIndex{}, err
			}
		}
	}
	return index, ctx.Err()
}

// checkLocationPair refuses any shared location between two nonempty, strictly sorted inventories, regardless of
// size or digest. A lower bound skips the earlier inventory's prefix below the other inventory's first location.
// It searches only the remaining suffixes, using binary search for sparse probes and a scan otherwise.
func checkLocationPair(ctx context.Context, small, large immutable.Slice[model.ObjectRef]) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if small.Get(0).Location > large.Get(0).Location {
		small, large = large, small
	}
	start, i := seekNomination(small, 0, small.Len(), large.Get(0).Location, true), 0
	if start == small.Len() {
		return ctx.Err()
	}
	if small.Len()-start > large.Len() {
		small, large = large, small
		start, i = i, start
	}
	remaining := large.Len() - i
	sparse := small.Len()-start <= remaining/bits.Len(uint(remaining))
	for j := start; j < small.Len(); j++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		ref := small.Get(j)
		i = seekNomination(large, i, large.Len(), ref.Location, sparse)
		if i == large.Len() {
			break
		}
		if large.Get(i).Location == ref.Location {
			return errors.E(ctx, errors.CatStorage, errors.TypeCorruptMetadata,
				errors.Join(errors.New("deletion inventory repeats a location"), errors.ErrPermanent))
		}
	}
	return ctx.Err()
}

// checkObservation refuses an incomplete nomination or a location already observed, regardless of its size or digest.
func checkObservation(ctx context.Context, ref model.ObjectRef, repeated bool) error {
	if ref.Location == "" || ref.Size < 0 {
		return errors.E(ctx, errors.CatStorage, errors.TypeCorruptMetadata,
			errors.Join(errors.New("deletion inventory requires nonempty locations and nonnegative sizes"), errors.ErrPermanent))
	}
	if repeated {
		return errors.E(ctx, errors.CatStorage, errors.TypeCorruptMetadata,
			errors.Join(errors.New("deletion inventory repeats a location"), errors.ErrPermanent))
	}
	return nil
}

// addObservations indexes each distinct location by position in the concatenated listings, before any fence.
// The caller must retain the immutable listings in insertion order. Discard the map on failure.
func addObservations(ctx context.Context, nominated map[string]int, refs immutable.Slice[model.ObjectRef]) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	base := len(nominated)
	for i, ref := range refs.All() {
		_, repeated := nominated[ref.Location]
		if err := checkObservation(ctx, ref, repeated); err != nil {
			return err
		}
		nominated[ref.Location] = base + i
	}
	return ctx.Err()
}

// fence submits only a complete validated inventory and verifies the returned subset before requesting deletion.
// A no-collectible refusal accompanied by seal evidence cannot authorize a periodic or partition runner to advance.
func (m *Manager) fence(ctx context.Context, refs immutable.Slice[model.ObjectRef], nominated listingIndex, idleOK bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if refs.Len() == 0 {
		return nil
	}
	c := m.args.Catalog
	fence, err := c.FenceDeletion(ctx, refs)
	if err != nil {
		if idleOK && catalog.NoCollectible(err) {
			if fence.ID != "" || fence.Objects.Len() != 0 || fence.Digest != (model.Digest{}) {
				return errors.E(ctx, errors.CatStorage, errors.TypeCorruptMetadata,
					errors.Join(errors.New("empty deletion selection returned seal evidence"), err, errors.ErrPermanent))
			}
			return ctx.Err()
		}
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := fence.CheckShape(); err != nil {
		return errors.E(ctx, errors.CatStorage, errors.TypeCorruptMetadata, errors.Join(err, errors.ErrPermanent))
	}
	if !sealedSubset(refs, nominated, fence.Objects) {
		return errors.E(ctx, errors.CatStorage, errors.TypeCorruptMetadata,
			errors.Join(errors.New("deletion fence does not select a nonempty subset of the nominations"), errors.ErrPermanent))
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return c.CompleteDeletion(ctx, fence)
}

// sealedSubset matches each complete reference in a shape-checked seal to its nomination, regardless of listing order.
// DeletionFence.CheckShape has already required strictly increasing locations, so matches need not consume index entries.
// With ordered nominations it merges dense selections and binary-searches sparse ones. For interleaved listings
// it advances a separate cursor in each ordered range. All paths compare each complete ref.
func sealedSubset(refs immutable.Slice[model.ObjectRef], nominated listingIndex, sealed immutable.Slice[model.ObjectRef]) bool {
	if sealed.Len() == 0 || sealed.Len() > refs.Len() {
		return false
	}
	if nominated.positions == nil {
		i, end := nominated.pivot, refs.Len()
		sparse := sealed.Len() <= refs.Len()/bits.Len(uint(refs.Len()))
		j := nominated.split
		if j != 0 {
			end = j
		}
		for _, ref := range sealed.All() {
			if nominated.pivot != 0 && end == refs.Len() && ref.Location >= refs.Get(0).Location {
				i, end = 0, nominated.pivot
			}
			i = seekNomination(refs, i, end, ref.Location, sparse)
			if i < end && refs.Get(i) == ref {
				i++
				continue
			}
			if nominated.split == 0 {
				return false
			}
			j = seekNomination(refs, j, refs.Len(), ref.Location, sparse)
			if j == refs.Len() || refs.Get(j) != ref {
				return false
			}
			j++
		}

		return true
	}
	for _, ref := range sealed.All() {
		if i, ok := nominated.positions[ref.Location]; !ok || refs.Get(i) != ref {
			return false
		}
	}
	return true
}

// seekNomination returns the first position in [i,end) at or above location, or end if there is none.
// Even in sparse mode, an adjacent selection or a gap before the current cursor needs no binary search.
func seekNomination(refs immutable.Slice[model.ObjectRef], i, end int, location string, sparse bool) int {
	if sparse {
		if i == end || refs.Get(i).Location >= location {
			return i
		}
		i++
		return i + sort.Search(end-i, func(j int) bool { return refs.Get(i+j).Location >= location })
	}
	for i < end && refs.Get(i).Location < location {
		i++
	}
	return i
}

// Compact admits one explicit table compaction through the transaction coordinator. Close cancels its context,
// not the transaction's durable outcome, and waits for the coordinator call to return.
func (m *Manager) Compact(ctx context.Context, table model.TableID) (model.Receipt, error) {
	ctx, leave, err := m.enter(ctx)
	if err != nil {
		return model.Receipt{}, err
	}
	defer leave()
	var command transaction.MaintenanceCommand
	command.SetCompact(transaction.Compact{Table: table})
	return m.args.Transactions.Maintain(ctx, command)
}

// Expire admits one explicit snapshot expiration through the transaction coordinator with the caller's retain
// set. As with [Manager.Compact], cancellation supplies no evidence that a publication was aborted.
func (m *Manager) Expire(ctx context.Context, table model.TableID, retain immutable.Slice[int64]) (model.Receipt, error) {
	ctx, leave, err := m.enter(ctx)
	if err != nil {
		return model.Receipt{}, err
	}
	defer leave()
	var command transaction.MaintenanceCommand
	command.SetExpire(transaction.Expire{Table: table, Retain: retain})
	return m.args.Transactions.Maintain(ctx, command)
}
