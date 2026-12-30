package maintenance

import (
	"sort"

	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
)

// sealCursor borrows one shape-checked seal's strictly location-ordered objects.
type sealCursor struct {
	objects immutable.Slice[model.ObjectRef]
	next    int
	loc     string
}

// sealHeads orders the active cursors by their next location.
type sealHeads []sealCursor

// down restores the minimum at i after advancing or replacing a cursor whose child heaps are already ordered.
func (h sealHeads) down(i int) {
	head := h[i]
	for child := 2*i + 1; child < len(h); child = 2*i + 1 {
		if right := child + 1; right < len(h) && h[right].loc < h[child].loc {
			child = right
		}
		if head.loc <= h[child].loc {
			break
		}
		h[i] = h[child]
		i = child
	}
	h[i] = head
}

// drop removes the exhausted minimum while at least one other seal is active.
func (h sealHeads) drop() sealHeads {
	last := len(h) - 1
	h[0] = h[last]
	h = h[:last]
	h.down(0)
	return h
}

// orderedSealRanges reports whether the nonempty, internally sorted seals have strictly separated ranges
// in ascending or descending plan order, possibly rotated.
func orderedSealRanges(plans immutable.Slice[catalog.DeletionFence]) bool {
	if plans.Len() < 2 {
		return true
	}
	first := plans.Get(0).Objects
	prev := first
	var rises, falls int
	for i := 1; i < plans.Len(); i++ {
		next := plans.Get(i).Objects
		switch {
		case prev.Get(prev.Len()-1).Location < next.Get(0).Location:
			rises++
		case next.Get(next.Len()-1).Location < prev.Get(0).Location:
			falls++
		default:
			return false
		}
		if rises > 1 && falls > 1 {
			return false
		}
		prev = next
	}
	// In a rotated order the closing edge must leave just one break around the entire cycle.
	return falls == 0 || rises == 0 || falls == 1 && prev.Get(prev.Len()-1).Location < first.Get(0).Location ||
		rises == 1 && first.Get(first.Len()-1).Location < prev.Get(0).Location
}

// checkSealLocations checks already shape-checked seals without copying their objects. Strictly separated ranges in
// possibly rotated plan order need only endpoint comparisons. Two overlapping ranges use a direct pair check;
// larger inventories merge all seals. Equal locations arrive
// consecutively even when the seals interleave. It skips a sorted run only up to the smallest competing head,
// never past an equal location. Scratch space is proportional to the number of seals, not candidates.
func checkSealLocations(ctx context.Context, plans immutable.Slice[catalog.DeletionFence]) error {
	if orderedSealRanges(plans) {
		return ctx.Err()
	}
	if plans.Len() == 2 {
		return checkLocationPair(ctx, plans.Get(0).Objects, plans.Get(1).Objects)
	}
	h := make(sealHeads, 0, plans.Len())
	for _, plan := range plans.All() {
		h = append(h, sealCursor{objects: plan.Objects, loc: plan.Objects.Get(0).Location})
	}
	for i := len(h)/2 - 1; i >= 0; i-- {
		h.down(i)
	}
	prev := ""
	for len(h) != 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		head := &h[0]
		loc := head.loc
		if loc == prev {
			return errors.E(ctx, errors.CatStorage, errors.TypeCorruptMetadata,
				errors.Join(errors.New("sealed plans share a candidate location"), errors.ErrPermanent))
		}
		prev = loc
		if len(h) == 1 {
			break // All later locations in this seal are strictly greater.
		}
		if head.next%32 == 0 {
			// The smallest competing head is one of the heap root's children.
			other := h[1].loc
			if len(h) > 2 {
				other = min(other, h[2].loc)
			}
			n := head.objects.Len()
			last := head.objects.Get(n - 1).Location
			if last < other {
				prev = last
				h = h.drop()
				continue
			}
			// Probe a block before searching so alternating individual keys still take the ordinary heap step.
			if probe := head.next + 32; probe < n && head.objects.Get(probe).Location < other {
				head.next = probe + sort.Search(n-probe, func(i int) bool {
					return head.objects.Get(probe+i).Location >= other
				})
				head.loc = head.objects.Get(head.next).Location
				h.down(0)
				continue
			}
		}
		head.next++
		if head.next == head.objects.Len() {
			h = h.drop()
		} else {
			head.loc = head.objects.Get(head.next).Location
			h.down(0)
		}
	}
	return ctx.Err()
}
