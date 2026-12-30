package catalog

import (
	"math"
	"strings"

	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// controlInventory reports listed logical object counts and bytes, not physical usage or a write permit.
// In particular, multiple Blob pages and separate prefixes need not share a linearization point.
type controlInventory struct {
	objects, bytes int64
	listedPending  int64 // Verified pending bytes already included in bytes.
}

// countedPrefixes returns the exact layout-relative trees shared by inventory and canonical scope exclusion.
func countedPrefixes() [4]string {
	return [...]string{"catalog/", "transactions/", "control/", "maintenance/"}
}

// idleInventory lists counted objects only between identical observations of the provider root and its cells,
// refusing pending target effects before listing. Thus no identity/status create enrolled through this pool can
// change the inventory during its pages. Writes or deletes outside this pool are not fenced; the result is not a
// scope-wide admission cut unless exclusive control of every counted mutation is independently established.
func (p scopeCells) idleInventory(ctx context.Context) (controlInventory, error) {
	_, inv, err := p.idleCut(ctx)
	return inv, err
}

// idleCut returns inventory together with the pool balances and root version bracketing the listing. The
// latter must still condition any new grant; a completed observation alone does not reserve capacity.
func (p scopeCells) idleCut(ctx context.Context) (poolCut, controlInventory, error) {
	return p.inventoryCut(ctx, false)
}

// growthCut allows up to two unobserved immutable identities in a canonical initialization-only pool. A listing
// with only one possible insertion describes a real instant. For two, the inventory must match the instant of
// final page receipt. Both cases require complete ordered listings and exclusive counted mutation through the pool.
func (p scopeCells) growthCut(ctx context.Context) (poolCut, controlInventory, error) {
	return p.inventoryCut(ctx, p.bound)
}

// inventoryCut brackets the entire listing; no partial evidence escapes a changed root, cell or failed listing.
func (p scopeCells) inventoryCut(ctx context.Context, allowIdentity bool) (poolCut, controlInventory, error) {
	return p.listedCut(ctx, allowIdentity, [2]blob.ObjectInfo{}, "")
}

// listedCut also requires each supplied target observation to appear in the counted listing. A changed
// version or omission is inconclusive; a different size or digest at the same strong version is corruption.
// A nonempty op must be absent from every collected cell. Matching two objects does not establish a complete listing.
func (p scopeCells) listedCut(ctx context.Context, allowIdentity bool, pair [2]blob.ObjectInfo, op string) (poolCut, controlInventory, error) {
	cut, err := p.collect(ctx, op)
	if err != nil {
		return poolCut{}, controlInventory{}, err
	}
	a, b := cut.identities[0], cut.identities[1]
	if cut.busy || (cut.sum.pending != 0 && (!allowIdentity || a.Location == "" || a.Location == b.Location ||
		a.Size <= 0 || a.Size > cut.sum.pending || b.Size != cut.sum.pending-a.Size)) {
		return poolCut{}, controlInventory{}, unavailable(ctx, "cannot inventory with an unresolved identity or status write")
	}
	inv, err := p.listControl(ctx, cut.identities, pair)
	if err != nil {
		return poolCut{}, controlInventory{}, err
	}
	if err := p.confirm(ctx, cut); err != nil {
		return poolCut{}, controlInventory{}, err
	}
	return cut, inv, nil
}

// inventory streams the four counted catalog prefixes without reading bodies or retaining an object index.
// Only canonical locations in the requested scope and prefix, in strictly increasing raw blob-name order, count.
// Cancellation, a failed later page, or arithmetic overflow discards the entire result.
func (p scopeCells) inventory(ctx context.Context) (controlInventory, error) {
	return p.listControl(ctx, [2]model.ObjectRef{}, [2]blob.ObjectInfo{})
}

// listStop carries the first visitor error through List by a comparable identity, even when its cause is not comparable.
type listStop struct{ error }

// Unwrap preserves the visitor failure when the backend returns additional context or a separate failure.
func (s *listStop) Unwrap() error { return s.error }

// checkedList checks cancellation before dispatch, before each delivery and before accepting clean completion.
// It remembers the synchronous visitor's first refusal. A faulty List cannot convert it to completion
// or deliver more items to that visitor during the call. A conforming List returns the visitor's error unchanged.
// A caller using a stop as evidence must supply a fresh sentinel per call and compare it by identity.
func checkedList(ctx context.Context, store listingSource, prefix string, visit func(blob.ObjectInfo) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var stop *listStop
	repeated := false
	err := store.List(ctx, prefix, func(info blob.ObjectInfo) error {
		if stop != nil {
			repeated = true
			return stop
		}
		cause := ctx.Err()
		if cause == nil {
			cause = visit(info)
		}
		if cause == nil {
			return nil
		}
		stop = &listStop{cause}
		return stop
	})
	switch {
	case stop == nil && err == nil:
		return ctx.Err()
	case stop == nil:
		return err
	case err == nil || repeated:
		return errors.Join(corrupt(ctx, "Blob listing did not stop at visitor refusal"), stop.error, err)
	case err == stop:
		return stop.error
	default:
		return errors.Join(stop.error, err)
	}
}

// listControl checks listed pending references against their enrollments, then, only for a pair of
// pending creates, requires fresh evidence that every omitted target was absent at final page receipt. Neither
// listing nor absence settles a create or releases funding. Nonempty pair entries must be listed exactly once at
// their independently observed version, size and digest. No partial observation or positive GET is reused.
func (p scopeCells) listControl(ctx context.Context, pending [2]model.ObjectRef, pair [2]blob.ObjectInfo) (controlInventory, error) {
	if err := p.scope.Validate(); err != nil {
		return controlInventory{}, errors.ErrInvalidArgument(ctx, err)
	}
	if p.targets == nil {
		return controlInventory{}, errors.ErrInvalidArgument(ctx, errors.New("catalog inventory requires a Blob store"))
	}
	var inv controlInventory
	var seen [2]bool
	l := newLayout(p.scope)
	for _, prefix := range countedPrefixes() {
		var prev string
		err := checkedList(ctx, p.targets, prefix, func(item blob.ObjectInfo) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			name, ok := l.relative(item.Ref.Location)
			if !ok || !strings.HasPrefix(name, prefix) || name <= prev || !item.ETag.Valid() || item.Ref.Size < 0 {
				return corrupt(ctx, "invalid or unordered catalog listing entry under %s", prefix)
			}
			if item.Ref.Size > math.MaxInt64-inv.bytes || inv.objects == math.MaxInt64 {
				return corrupt(ctx, "counted catalog listing exceeds representable total")
			}
			prev = name
			for i, want := range pair {
				if item.Ref.Location != want.Ref.Location {
					continue
				}
				if item.ETag != want.ETag {
					return unavailable(ctx, "counted target %s changed since observation", name)
				}
				if item.Ref != want.Ref {
					return corrupt(ctx, "counted target %s disagrees with its verified version", name)
				}
				pair[i] = blob.ObjectInfo{}
			}
			for i, ref := range pending {
				if item.Ref.Location == ref.Location {
					if item.Ref.Size != ref.Size || item.Ref.Digest != ref.Digest {
						return corrupt(ctx, "listed immutable identity differs from enrolled reference")
					}
					seen[i] = true
					inv.listedPending += ref.Size
				}
			}
			inv.bytes += item.Ref.Size
			inv.objects++
			return nil
		})
		if err != nil {
			return controlInventory{}, err
		}
	}
	for _, missing := range pair {
		if missing.Ref.Location != "" {
			return controlInventory{}, unavailable(ctx, "counted listing omitted an observed target %s", missing.Ref.Location)
		}
	}
	if pending[1].Location != "" {
		for i, ref := range pending {
			if !seen[i] {
				if err := p.requireAbsent(ctx, ref.Location); err != nil {
					return controlInventory{}, err
				}
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return controlInventory{}, err
	}
	return inv, nil
}

// requireAbsent accepts only the target client's fresh, unambiguous missing-object response. A positive GET means
// the listing cannot establish the desired cut; close without draining it. This check never records an observation.
func (p scopeCells) requireAbsent(ctx context.Context, loc string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	obj, err := p.targets.Get(ctx, loc)
	if err != nil {
		err = failedGet(ctx, loc, obj, err)
		if blob.MissingObject(err) {
			return ctx.Err()
		}
		return err
	}
	if err := checkResponseBody(ctx, obj, loc); err != nil {
		return err
	}
	return errors.Join(unavailable(ctx, "a pending identity appeared after its listing position"), obj.Body.Close())
}
