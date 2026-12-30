package integrity

import (
	"maps"
	"slices"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// RestoreBinding records the requested per-operation sources and the checks derived from the supplied current
// catalog. The caller owns all slices. It carries no grant, protected source, or proof of ancestry or retention.
type RestoreBinding struct {
	// Selections is in operation order. No unchanged FK peer appears as a replacement.
	Selections []model.RestoreSelection
	// Writes contains only explicit targets, sorted by UUID.
	Writes []model.TableID
	// Roots names distinct requested catalog snapshots other than the base, sorted by UUID. These are
	// proposed roots for admission, not evidence that any version exists or remains protected.
	Roots []model.SnapshotID
	// Rules includes unchanged peers needed to check the selected tables.
	Rules RestoreRules
}

// BindRestoreRequest requires every requested source table UUID to equal the current table under its declared
// name before discovering the affected rules. It looks up no historical version and does not authorize either
// the request or any I/O. It trusts the caller to supply a validated current catalog. Failure returns no binding.
func BindRestoreRequest(ctx context.Context, r model.Request, v model.ImCatalogSnapshot, l UpdateRuleLimits, peers int) (RestoreBinding, error) {
	var zero RestoreBinding
	if err := l.validate(ctx); err != nil {
		return zero, err
	}
	selections, err := r.RestoreSelections(ctx, min(peers, l.Tables))
	if err != nil {
		return zero, err
	}
	return bindRestore(ctx, selections, v, l, peers)
}

// bindRestore resolves a prevalidated restore-only selection against an identified current catalog.
func bindRestore(ctx context.Context, selections []model.RestoreSelection, v model.ImCatalogSnapshot, l UpdateRuleLimits, peers int) (RestoreBinding, error) {
	var zero RestoreBinding
	if v.GetID().IsZero() {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("restore binding needs an identified catalog base"))
	}
	targets := make([]model.TableID, len(selections))
	roots := make(map[model.SnapshotID]bool)
	for i, s := range selections {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		t, ok := v.GetTables().Get(s.Name)
		if !ok || t.GetName() != s.Name || t.GetID() != s.Table {
			return zero, errors.ErrInvalidArgument(ctx, errors.New("restore source UUID does not match the current table name"))
		}
		targets[i] = s.Table
		if s.Source != v.GetID() {
			roots[s.Source] = true
		}
	}
	rules, err := DiscoverRestoreRules(ctx, RestoreRuleArgs{Snapshot: v, Targets: targets, Limits: l, Participants: peers})
	if err != nil {
		return zero, err
	}
	slices.SortFunc(targets, model.TableID.Compare)
	b := RestoreBinding{Selections: selections, Writes: targets, Roots: slices.SortedFunc(maps.Keys(roots), model.SnapshotID.Compare), Rules: rules}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	return b, nil
}
