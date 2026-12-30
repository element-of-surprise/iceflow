package maintenance

import (
	"strings"

	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/blobname"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
)

// listingLimit is the largest name inventory the catalog accepts in one GC pass.
const listingLimit = 4096

// RunCatalogPartitions cycles through result prefixes and the tables named in one fresh Current view per cycle.
// Each interval first recovers old seals, then visits at most one candidate prefix through the ordinary fence.
// tables caps names retained from the view; limit caps names visited per listing. Each must be 1 through 4096.
// An oversized view fails before new nominations. Names are scheduling hints, not reachability evidence. Tables
// absent at inventory time need separate discovery. Progress is local; any failure stops this exclusive runner.
func (m *Manager) RunCatalogPartitions(ctx context.Context, tables, limit int) error {
	return m.RunHistoryPartitions(ctx, 1, tables, limit)
}

// RunHistoryPartitions walks result prefixes and the bounded union of table names from [catalog.Store.RecentTableNames].
// The depth counts the head and at most 63 parents. Older drops and directories that never had a catalog entry
// are outside this inventory. Each listing still goes through the ordinary fence. Recovery, exclusion and
// restart are as for [Manager.RunCatalogPartitions]. Cancellation observed after inventory prevents the
// first partition listing. Inventories over the name limit, containing an unaddressable name component or not
// strictly ordered by namespace and table are refused before any partition listing. No traversal progress is persisted.
func (m *Manager) RunHistoryPartitions(ctx context.Context, depth, tables, limit int) error {
	var names immutable.Slice[model.TableName]
	inventoried := false
	index, prefix := -1, "0"
	return m.periodic(ctx, func(call context.Context) error {
		if depth < 1 || depth > 64 || tables < 1 || tables > listingLimit || limit < 1 || limit > listingLimit {
			return errors.ErrInvalidArgument(call, errors.New("catalog traversal requires bounded table and listing limits"))
		}
		if err := m.resumeSealed(call); err != nil {
			return err
		}
		if !inventoried {
			inventory, err := m.args.Catalog.RecentTableNames(call, depth, tables)
			if err != nil {
				return err
			}
			if err := call.Err(); err != nil {
				return err
			}
			if inventory.Len() > tables {
				return errors.E(call, errors.CatResource, errors.TypeResourceExhausted, errors.New("catalog inventory exceeds traversal table limit"))
			}
			for i, next := range inventory.All() {
				if !blobname.IsSegment(next.Namespace()) || !blobname.IsSegment(next.Name()) {
					return errors.E(call, errors.CatStorage, errors.TypeCorruptMetadata,
						errors.Join(errors.New("catalog traversal name is not an addressable namespace and table"), errors.ErrPermanent))
				}
				if i == 0 {
					continue
				}
				prev := inventory.Get(i - 1)
				if prev.Namespace() > next.Namespace() || prev.Namespace() == next.Namespace() && prev.Name() >= next.Name() {
					return errors.E(call, errors.CatStorage, errors.TypeCorruptMetadata,
						errors.Join(errors.New("catalog traversal inventory is not strictly ordered"), errors.ErrPermanent))
				}
			}
			if err := call.Err(); err != nil {
				return err
			}
			names, inventoried = inventory, true
		}
		var next string
		var err error
		if index < 0 {
			next, err = m.stepResults(call, prefix, limit)
		} else {
			next, err = m.stepTable(call, names.Get(index), prefix, limit)
		}
		if err != nil {
			return err
		}
		prefix = next
		if prefix == "" {
			prefix = "0"
			index++
			if index == names.Len() {
				inventoried, index = false, -1
			}
		}
		return nil
	})
}

// RunResultPartitions recovers previously sealed plans and walks result prefixes, one bounded listing per
// configured interval. The first pass is immediate; after the last prefix the next pass starts at "0" again.
// It shares the runner slot with RunPeriodic. Failure stops the loop; a later invocation starts from "0".
// Recovery may finish a previously sealed table deletion, but no new table work is nominated. There is no
// durable checkpoint, table inventory or startup scheduling. The limit must be 1 through 4096.
func (m *Manager) RunResultPartitions(ctx context.Context, limit int) error {
	prefix := "0"
	return m.periodic(ctx, func(call context.Context) error {
		if limit < 1 || limit > listingLimit {
			return errors.ErrInvalidArgument(call, errors.New("result traversal requires a bounded listing"))
		}
		if err := m.resumeSealed(call); err != nil {
			return err
		}
		next, err := m.stepResults(call, prefix, limit)
		if err != nil {
			return err
		}
		prefix = next
		if prefix == "" {
			prefix = "0"
		}
		return nil
	})
}

// StepResults advances a caller-driven traversal of result transaction-ID prefixes by one bounded listing.
// Start at "0"; use the returned prefix on success, stopping at "". An empty or malformed prefix is refused
// before discovery. A crowded prefix descends without fencing;
// a completed prefix advances past its whole subtree. An unsplittable full ID or any other failure has no
// successor: retain the input, and recover sealed work before resuming after uncertain completion. Separate
// steps are not a consistent inventory. No state is persisted and this method does not schedule another step.
func (m *Manager) StepResults(ctx context.Context, prefix string, limit int) (string, error) {
	call, leave, err := m.enterListing(ctx, limit)
	if err != nil {
		return "", err
	}
	defer leave()
	return m.stepResults(call, prefix, limit)
}

// stepResults lists and processes exactly one result prefix under the caller's existing admission.
func (m *Manager) stepResults(ctx context.Context, prefix string, limit int) (string, error) {
	refs, err := m.listResults(ctx, prefix, limit)
	return m.advance(ctx, prefix, limit, refs, err)
}

// listResults refuses an invalid transaction prefix before either traversal or direct collection can dispatch it.
func (m *Manager) listResults(ctx context.Context, prefix string, limit int) (immutable.Slice[model.ObjectRef], error) {
	if !blobname.IsTransactionPrefix(prefix) {
		return immutable.Slice[model.ObjectRef]{}, errors.ErrInvalidArgument(ctx, errors.New("invalid result traversal prefix"))
	}
	return m.args.Catalog.DiscoverResultPartition(ctx, prefix, limit)
}

// StepTable advances one named table's transaction-prefix traversal under the same rules as [Manager.StepResults].
// Both table name components must be literal Blob segments. This neither discovers table names nor requires this
// table to still be present in the current catalog.
func (m *Manager) StepTable(ctx context.Context, table model.TableName, prefix string, limit int) (string, error) {
	call, leave, err := m.enterListing(ctx, limit)
	if err != nil {
		return "", err
	}
	defer leave()
	return m.stepTable(call, table, prefix, limit)
}

// stepTable processes one named table prefix under the caller's existing admission.
func (m *Manager) stepTable(ctx context.Context, table model.TableName, prefix string, limit int) (string, error) {
	refs, err := m.listTable(ctx, table, prefix, limit)
	return m.advance(ctx, prefix, limit, refs, err)
}

// listTable checks the exact table and transaction prefix before dispatch; the catalog still checks its full scoped path.
func (m *Manager) listTable(ctx context.Context, t model.TableName, prefix string, limit int) (immutable.Slice[model.ObjectRef], error) {
	if !blobname.IsTransactionPrefix(prefix) || !blobname.IsSegment(t.Namespace()) || !blobname.IsSegment(t.Name()) {
		return immutable.Slice[model.ObjectRef]{}, errors.ErrInvalidArgument(ctx, errors.New("invalid table partition name or prefix"))
	}
	return m.args.Catalog.DiscoverTablePartition(ctx, t, prefix, limit)
}

// advance accepts the result of one validated catalog prefix listing. Only a direct visitor overflow without
// partial observations may descend. A successor skips trailing f digits because they finished their containing prefixes.
func (m *Manager) advance(ctx context.Context, prefix string, limit int, refs immutable.Slice[model.ObjectRef], listErr error) (string, error) {
	if listErr != nil {
		if refs.Len() != 0 && catalog.DiscoveryLimit(listErr) {
			return "", errors.E(ctx, errors.CatStorage, errors.TypeCorruptMetadata,
				errors.Join(errors.New("overflowed partition listing returned partial nominations"), listErr, errors.ErrPermanent))
		}
		if !catalog.DiscoveryLimit(listErr) || len(prefix) >= 64 {
			return "", listErr
		}
		if err := ctx.Err(); err != nil {
			return "", err
		}
		return prefix + "0", nil
	}
	if err := m.collect(ctx, refs, limit, true); err != nil {
		return "", err
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	const digits = "0123456789abcdef"
	for i := len(prefix) - 1; i >= 0; i-- {
		n := strings.IndexByte(digits, prefix[i])
		if n < len(digits)-1 {
			return prefix[:i] + digits[n+1:n+2], nil
		}
	}
	return "", nil
}
