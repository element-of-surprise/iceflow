package catalog

import (
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/model"
)

// scopeBalance partitions the pool's logical bytes at one common observation point. Unused cell funding remains
// held until settlement: it is neither an outstanding completion reservation nor available for allocation.
type scopeBalance struct {
	slotCharge
	held, free int64
}

// poolCut holds one verified root version and the ordered cell versions it names (empty for absent).
type poolCut struct {
	root       blob.ETag
	tags       []blob.ETag
	sum        scopeBalance
	busy       bool
	identities [2]model.ObjectRef // At most two pending immutable creates; empty if this cut cannot qualify.
}

// observe returns one consistent balance of the provider's identity pool, not the catalog's retained bytes.
// Two matching collections of strong ETags bracket a common instant. The root covers the exact ordered inventory;
// conditional creation and no deletion/reuse make two missing-cell reads stable in the same interval. A changing
// record refuses the observation without retry, and no read grants admission or starts repair.
func (p scopeCells) observe(ctx context.Context) (scopeBalance, error) {
	cut, err := p.collect(ctx, "")
	if err != nil {
		return scopeBalance{}, err
	}
	if err := p.confirm(ctx, cut); err != nil {
		return scopeBalance{}, err
	}
	return cut.sum, nil
}

// collect reads the pool and cells once, refusing a nonempty prospective operation ID retained in any cell.
// The caller checks root-held IDs separately. The balances are not publishable until confirm succeeds.
func (p scopeCells) collect(ctx context.Context, op string) (poolCut, error) {
	root, version, free, err := p.load(ctx)
	if err != nil {
		return poolCut{}, err
	}
	tags := make([]blob.ETag, len(root.Allocations))
	sum := scopeBalance{free: free}
	busy := false
	identityOnly := len(root.Cursors) == 0 && len(root.CursorRoots) == 0
	var identities [2]model.ObjectRef
	count := 0
	for _, r := range root.Cursors {
		c := cursorCharge(r)
		_, _, observed := cursorTarget(r)
		if r.Observed && !*observed {
			busy = true
		}
		sum.retained += c.retained
		sum.pending += c.pending
		sum.reserved += c.reserved
	}
	for _, r := range root.CursorRoots {
		for _, n := range readCreates(r) {
			if n == nil {
				continue
			}
			if n.Observed {
				sum.retained += int64(len(n.Body))
			} else {
				sum.pending += int64(len(n.Body))
			}
		}
		if r.Observed {
			sum.retained += int64(len(r.Body))
		} else {
			sum.pending += int64(len(r.Body))
		}
	}
	for i, a := range root.Allocations {
		if a.FirstAttempt != nil {
			identityOnly = false
		}
		r, tag, err := p.slot(model.TransactionID(a.Transaction)).load(ctx)
		switch {
		case blob.MissingObject(err) && a.FinalCharge == 0:
			sum.held += a.Capacity
			continue
		case err != nil:
			return poolCut{}, err
		}
		if err := checkAllocation(ctx, a, r); err != nil {
			return poolCut{}, err
		}
		tags[i] = tag
		if op != "" && cellUsesID(r, op) {
			return poolCut{}, duplicateSendID(ctx)
		}
		c := cellCharge(r)
		if c.pending != 0 {
			if r.Create == nil || r.Observed || r.Status != nil || count == len(identities) {
				identityOnly = false
			} else {
				identities[count] = model.ObjectRef{Location: r.Destination, Size: c.pending, Digest: model.Digest(r.Create.Sha256)}
				count++
			}
		}
		sum.retained += c.retained
		sum.pending += c.pending
		sum.reserved += c.reserved
		if f := a.FirstAttempt; f != nil {
			growth := int64(len(f.Body)) - f.PriorSize
			if f.Observed {
				sum.retained += growth
			} else {
				sum.pending += growth
			}
			sum.reserved += attemptBudget
			priorSize := len(f.Body)
			if n := f.ReadAdmission; n != nil {
				d := int64(len(n.Body) - priorSize)
				if n.Observed {
					sum.retained += d
				} else {
					sum.pending += d
					busy = true
				}
				sum.reserved -= d
				priorSize = len(n.Body)
			}
			if r := f.Reservation; r != nil {
				_, _, observed := ticketTarget(r)
				if r.Observed && !*observed {
					busy = true
				}
				delta := int64(len(r.Body) - len(r.PriorBody))
				if end := r.Clear; end != nil {
					if end.Observed {
						delta = max(0, end.Size-int64(len(r.PriorBody)))
					} else {
						busy = true
					}
				}
				if r.Observed {
					sum.retained += delta
				} else {
					sum.pending += delta
				}
			}
			if end := f.Terminal; end != nil {
				delta := int64(len(end.Body) - priorSize)
				if end.Observed {
					sum.retained += delta
					sum.reserved -= attemptBudget - int64(priorSize-len(f.Body))
				} else {
					busy = true
					sum.pending += max(0, delta)
					sum.reserved -= max(0, delta)
				}
			}
		}
		if a.FinalCharge == 0 {
			sum.held += a.Capacity - c.retained - c.pending - c.reserved
		}
	}
	if !identityOnly {
		identities = [2]model.ObjectRef{}
	}
	return poolCut{root: version, tags: tags, sum: sum, busy: busy, identities: identities}, nil
}

// confirm refuses a changed root or cell, or any read failure, without looping for a stable view.
func (p scopeCells) confirm(ctx context.Context, cut poolCut) error {
	root, again, _, err := p.load(ctx)
	if err != nil {
		return err
	}
	if cut.root != again || len(root.Allocations) != len(cut.tags) {
		return unavailable(ctx, "pool changed during balance observation")
	}
	for i, a := range root.Allocations {
		_, tag, err := p.slot(model.TransactionID(a.Transaction)).load(ctx)
		if err != nil && !blob.MissingObject(err) {
			return err
		}
		if tag != cut.tags[i] {
			return unavailable(ctx, "cell changed during balance observation")
		}
	}
	return nil
}
