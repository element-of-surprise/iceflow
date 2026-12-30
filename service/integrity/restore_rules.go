package integrity

import (
	"maps"
	"slices"
	"strings"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// RestoreRuleArgs selects explicit table replacements in one trusted, validated current catalog view.
type RestoreRuleArgs struct {
	// Snapshot supplies current constraints, never definitions from a restore source.
	Snapshot model.ImCatalogSnapshot
	// Targets lists distinct stable IDs, including every explicit replacement, in any order.
	Targets []model.TableID
	// Limits bounds every table and definition, not just incident definitions.
	Limits UpdateRuleLimits
	// Participants bounds the union of Targets and all unchanged peers needed to check them.
	Participants int
}

// RestoreForeignRule binds an incident referencing constraint to the referenced table's unique or primary key.
type RestoreForeignRule struct {
	// Child is the FK whose final rows must find a parent.
	Child model.ConstraintKey
	// Parent is the referenced key, not another restore target unless explicitly selected.
	Parent model.ConstraintKey
}

// RestoreRules describes final-image checks, not permission to read or restore. The returned slices are
// caller-owned and sorted by table UUID, then constraint ID for rules (the child key for FKs).
type RestoreRules struct {
	// Reads includes every explicit target and each incident FK peer, with no transitive expansion.
	Reads []model.TableID
	// Local contains every non-FK definition on every explicit target.
	Local []model.ConstraintKey
	// Foreign contains each inbound, outbound or self FK touching a target exactly once.
	Foreign []RestoreForeignRule
}

// DiscoverRestoreRules inventories all checks for an explicit same-transaction restore target set. A CASCADE
// action does not authorize changing an unselected peer. The caller must supply a validated current catalog;
// this function checks no credentials, source identities, data, constraints or transaction ordering.
// Discovery inspects every stored foreign key but retains only those incident on a target.
// Bounds and other failures return no partial inventory.
func DiscoverRestoreRules(ctx context.Context, a RestoreRuleArgs) (RestoreRules, error) {
	var zero RestoreRules
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if err := a.Limits.validate(ctx); err != nil {
		return zero, err
	}
	if a.Participants < 1 || len(a.Targets) == 0 {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("restore needs explicit targets and a participant bound"))
	}
	full := func() error {
		return errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.Join(errors.New("restore participant inventory exceeds its bound"), errors.ErrPermanent))
	}
	if len(a.Targets) > a.Participants || len(a.Targets) > a.Limits.Tables {
		return zero, full()
	}
	targets := make(map[model.TableID]bool, len(a.Targets))
	for _, id := range a.Targets {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		if id.IsZero() || targets[id] {
			return zero, errors.ErrInvalidArgument(ctx, errors.New("invalid or duplicate restore target"))
		}
		targets[id] = true
	}
	var out RestoreRules
	err := a.Limits.walk(ctx, a.Snapshot, a.Targets[0], func(link updateLink) {
		if targets[link.child.Table()] || targets[link.parent.Table()] {
			out.Foreign = append(out.Foreign, RestoreForeignRule{link.child, link.parent})
		}
	})
	if err != nil {
		return zero, err
	}
	found := 0
	for _, t := range a.Snapshot.GetTables().All() {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		if !targets[t.GetID()] {
			continue
		}
		found++
		for _, rule := range t.GetConstraints().All() {
			if err := ctx.Err(); err != nil {
				return zero, err
			}
			if _, _, _, fk := rule.UpdateReference(); !fk {
				out.Local = append(out.Local, model.NewConstraintKey(t.GetID(), rule.ID()))
			}
		}
	}
	if found != len(targets) {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("restore target missing in catalog inventory"))
	}
	reads := maps.Clone(targets)
	for _, link := range out.Foreign {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		peer := link.Child.Table()
		if targets[peer] {
			peer = link.Parent.Table()
		}
		if !reads[peer] && len(reads) == a.Participants {
			return zero, full()
		}
		reads[peer] = true
	}
	compare := func(a, b model.ConstraintKey) int {
		if n := a.Table().Compare(b.Table()); n != 0 {
			return n
		}
		return strings.Compare(a.Constraint(), b.Constraint())
	}
	out.Reads = slices.SortedFunc(maps.Keys(reads), model.TableID.Compare)
	slices.SortFunc(out.Local, compare)
	slices.SortFunc(out.Foreign, func(a, b RestoreForeignRule) int { return compare(a.Child, b.Child) })
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	return out, nil
}
