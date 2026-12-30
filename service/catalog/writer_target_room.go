package catalog

import (
	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// writerTargetCosts describes a single candidate's incremental logical target costs. It excludes the separate
// standing scope recovery envelope. No field measures storage for the provider's own record.
type writerTargetCosts struct {
	pending  writerPending
	retained writerRetained
}

// compareWriterTargets measures a candidate from a freshly validated v1 pool and checks its target costs against
// that version's capacity. Pending room must cover the writer without consuming the separate scope recovery
// envelope; retained room must cover registry growth both in the pool and against the bracketed catalog inventory.
// The v1 attempt already backs status growth. The intent must match its settled DrainMember identity at the
// exact cell version in the inventory cut. A changed root or cell or unresolved work invalidates the comparison.
// This read-only comparison does not price the provider encoding, block staging or authority, check live leases,
// reserve either envelope, settle work or permit dispatch. In particular v1 cannot store the writer's histories.
func (p scopeCells) compareWriterTargets(ctx context.Context, tx model.TransactionID, body []byte) (writerTargetCosts, error) {
	v, err := p.writerTargetView(ctx, writerProposal{tx: tx, body: body}, nil)
	return v.cost, err
}

// writerTargetView retains the exact pool snapshot used for the successful target-cost comparison. It is
// local sizing input, not a live reservation. No result retains the caller's candidate registry bytes.
type writerTargetView struct {
	cost writerTargetCosts
	root *dispatch.ScopeCells
	work writerFootprint
	tags writerConditions
}

// writerTargetView measures and checks the candidate against one root, its matching writer identity and the
// bracketed catalog inventory, discarding the snapshot and every partial cost on refusal. With wire limits,
// the exact insertion and ADMITTING target conditions must bracket the same cut and fit their declared widths.
// A request's operation ID is checked against this root and the validated manifest cell before reading targets;
// the inventory still checks every cell in the cut. Neither ID check adds a read.
func (p scopeCells) writerTargetView(ctx context.Context, proposal writerProposal, limits *writerWireLimits) (writerTargetView, error) {
	var zero writerTargetView
	root, tag, room, err := p.loadRoom(ctx)
	if err != nil {
		return zero, err
	}
	tx := proposal.tx
	w, err := p.measureWriter(ctx, root, proposal)
	if err != nil {
		return zero, err
	}
	if proposal.op != "" {
		if err := p.slot(tx).scanRootIDs(ctx, root, proposal.op, unusedSend, nil); err != nil {
			return zero, err
		}
	}
	cost, err := writerTargetsFit(ctx, w, room.free, writerPending{operations: room.operations, bytes: room.bytes})
	if err != nil {
		return zero, err
	}
	i, _ := allocationIndex(root, tx) // measureWriter required the matching allocation and observed manifest.
	var cell blob.ETag
	for _, m := range root.CursorRoots {
		if m.Transaction == string(tx) {
			cell, err = p.manifestCell(ctx, root.Allocations[i], m, proposal.op)
			if err != nil {
				return zero, err
			}
			break
		}
	}
	var conditions writerConditions
	allocation := root.Allocations[i]
	if limits != nil {
		if conditions, err = p.writerConditions(ctx, allocation, *limits); err != nil {
			return zero, err
		}
	}
	cut, inv, err := p.listedCut(ctx, false, [2]blob.ObjectInfo{conditions.registry, conditions.status}, proposal.op)
	if err != nil {
		return zero, err
	}
	if cut.root != tag || !cell.Valid() || cut.tags[i] != cell {
		return zero, unavailable(ctx, "writer identity or pool changed before inventory")
	}
	if err := p.grantRoom(ctx, tag, cost.retained.registryNeed, cut, inv); err != nil {
		return zero, err
	}
	if limits != nil {
		after, err := p.writerConditions(ctx, allocation, *limits)
		if err != nil {
			return zero, err
		}
		if after != conditions {
			return zero, unavailable(ctx, "writer status or registry version changed during funding comparison")
		}
	}
	return writerTargetView{cost, root, w, conditions}, nil
}

// writerTargetsFit checks a stationary footprint against unallocated retained and pending room of the same
// validated pool. Subtract the recovery envelope only after checking it fits. A shortfall in any dimension
// returns no measurement; spare bytes cannot compensate for a missing slot or vice versa.
func writerTargetsFit(ctx context.Context, w writerFootprint, free int64, room writerPending) (writerTargetCosts, error) {
	var zero writerTargetCosts
	retained, err := retainedWriter(ctx, w)
	if err != nil {
		return zero, err
	}
	pending, err := pendingWriter(ctx, w)
	if err != nil {
		return zero, err
	}
	recovery := scopeRecoveryPending()
	if free < retained.registryNeed || room.operations < recovery.operations || room.bytes < recovery.bytes ||
		room.operations-recovery.operations < pending.operations || room.bytes-recovery.bytes < pending.bytes {
		return zero, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.New("writer target costs exceed independent retained or pending room"))
	}
	return writerTargetCosts{pending, retained}, nil
}
