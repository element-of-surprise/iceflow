package integrity

import (
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// UpdateRuleLimits bounds the catalog inventory for checking a single UPDATE's local constraints. These
// counts include unrelated tables and their definitions. The native compiler separately bounds each scan.
type UpdateRuleLimits struct {
	// Tables is the positive maximum number of tables in the entire selected snapshot.
	Tables int
	// Definitions is the nonnegative maximum number of stored constraints across those tables.
	Definitions int
}

// validate checks the inventory limits before admission or I/O.
func (l UpdateRuleLimits) validate(ctx context.Context) error {
	if l.Tables <= 0 || l.Definitions < 0 {
		return errors.ErrInvalidArgument(ctx, errors.New("invalid UPDATE rule inventory limits"))
	}
	return nil
}

// PreviewIsolatedUpdate computes the same read-only observation as [PreviewProtectedUpdate] but also requires
// that no inbound, outbound or self FK touches the target in that exact authenticated snapshot. It checks all
// stored local rules against the complete after-image, including initially deferred rules because this profile
// has no later operation or referential action. Failure returns no preview. Success establishes only these
// local row checks, not write authority, a transaction validation receipt, or permission to publish.
func PreviewIsolatedUpdate(ctx context.Context, args UpdatePreviewArgs, limits UpdateRuleLimits) (*UpdatePreview, error) {
	if err := limits.validate(ctx); err != nil {
		return nil, err
	}
	return args.preview(ctx, &limits, false)
}

// PreviewSelfUpdate checks a single direct UPDATE on a table whose only incident FKs, if any, are self-references
// with ON UPDATE NO ACTION or RESTRICT. It checks immediate local rules, then RESTRICT against original row
// identity before any FK existence verdicts. It refuses cross-table FKs and even unmatched CASCADE.
// The observation grants no result delivery, replacement build, writer admission or publication.
func PreviewSelfUpdate(ctx context.Context, args UpdatePreviewArgs, limits UpdateRuleLimits) (*UpdatePreview, error) {
	if err := limits.validate(ctx); err != nil {
		return nil, err
	}
	return args.preview(ctx, &limits, true)
}

// profile refuses unsupported dependencies before the caller evaluates any row or action verdict.
func (l UpdateRuleLimits) profile(ctx context.Context, snapshot model.ImCatalogSnapshot, target model.TableID, self bool) error {
	blocked, err := l.blockingReference(ctx, snapshot, target, self)
	if err != nil {
		return err
	}
	if blocked {
		return errors.E(ctx, errors.CatRequest, errors.TypeUnsupportedOperation,
			errors.Join(errors.New("local UPDATE checks cannot discharge foreign-key obligations"), errors.ErrPermanent))
	}
	return ctx.Err()
}

// blockingReference checks the full inventory without retaining links. Any incident FK blocks an isolated
// operation; self permits only self-referential NO ACTION and RESTRICT. An invalid inventory yields no verdict.
func (l UpdateRuleLimits) blockingReference(ctx context.Context, base model.ImCatalogSnapshot, target model.TableID, self bool) (bool, error) {
	blocked := false
	err := l.walk(ctx, base, target, func(link updateLink) {
		child, parent := link.child.Table(), link.parent.Table()
		if child != target && parent != target {
			return
		}
		if self && child == parent &&
			(link.action == pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION || link.action == pb.ReferenceAction_REFERENCE_ACTION_RESTRICT) {
			return
		}
		blocked = true
	})
	if err != nil {
		return false, err
	}
	return blocked, nil
}

// updateLink names one child FK and its referenced unique or primary key on the parent. When the target owns
// both keys, both child-existence and changed-parent action checks are needed, not two copies of the rule.
type updateLink struct {
	child, parent model.ConstraintKey
	action        pb.ReferenceAction
}

// direct inventories all FKs directly incident on target in an authenticated, validated snapshot. The target as
// child needs its parent for existence; as parent it needs the child and ON UPDATE action for changed keys.
// It makes no decision about actual changed values, transitive cascades, read permission or effective sets.
// Map traversal order is unspecified and must not be used to order checks or choose a constraint verdict.
func (l UpdateRuleLimits) direct(ctx context.Context, snapshot model.ImCatalogSnapshot, target model.TableID) ([]updateLink, error) {
	var links []updateLink
	err := l.walk(ctx, snapshot, target, func(link updateLink) {
		if link.child.Table() == target || link.parent.Table() == target {
			links = append(links, link)
		}
	})
	if err != nil {
		return nil, err
	}
	return links, nil
}

// graph indexes each stored FK at both ends, once for a self-reference. The caller supplies an authenticated
// unchanged snapshot with validated constraint definitions. All tables and rules count against the limits.
func (l UpdateRuleLimits) graph(ctx context.Context, snapshot model.ImCatalogSnapshot, target model.TableID) (updateGraph, error) {
	graph := make(updateGraph)
	err := l.walk(ctx, snapshot, target, func(link updateLink) {
		child, parent := link.child.Table(), link.parent.Table()
		graph[child] = append(graph[child], link)
		if child != parent {
			graph[parent] = append(graph[parent], link)
		}
	})
	if err != nil {
		return nil, err
	}
	return graph, nil
}

// walk checks whole-catalog bounds, table names and UUIDs before visiting each FK once.
// Callers discard partial results on error.
func (l UpdateRuleLimits) walk(ctx context.Context, snapshot model.ImCatalogSnapshot, target model.TableID, visit func(updateLink)) error {
	return l.walkTargets(ctx, snapshot, []model.TableID{target}, visit)
}

// isolatedPair requires both selected writers to exist and have no incoming or outgoing FK. A link on either
// writer blocks the pair, but does not stop inventory validation or hide corruption on a subsequent table.
func (l UpdateRuleLimits) isolatedPair(ctx context.Context, s model.ImCatalogSnapshot, ids [2]model.TableID) error {
	blocked := false
	err := l.walkTargets(ctx, s, ids[:], func(link updateLink) {
		child, parent := link.child.Table(), link.parent.Table()
		if child == ids[0] || child == ids[1] || parent == ids[0] || parent == ids[1] {
			blocked = true
		}
	})
	if err != nil {
		return err
	}
	if ids[0] == ids[1] {
		return errors.ErrInvalidArgument(ctx, errors.New("paired edits require distinct target IDs"))
	}
	if blocked {
		return errors.E(ctx, errors.CatRequest, errors.TypeUnsupportedOperation,
			errors.Join(errors.New("paired local checks cannot discharge foreign-key obligations"), errors.ErrPermanent))
	}
	return ctx.Err()
}

// walkTargets checks every selected UUID against one bounded inventory before reporting its foreign keys.
// Only parent UUIDs actually named by constraints need text parsing; each distinct spelling is resolved once.
func (l UpdateRuleLimits) walkTargets(ctx context.Context, s model.ImCatalogSnapshot, targets []model.TableID, visit func(updateLink)) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	bound := func() error {
		return errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted,
			errors.Join(errors.New("UPDATE rule inventory exceeds its bound"), errors.ErrPermanent))
	}
	if s.GetTables().Len() > l.Tables {
		return bound()
	}
	room := l.Definitions
	ids := make(map[model.TableID]struct{}, s.GetTables().Len())
	for name, t := range s.GetTables().All() {
		if err := ctx.Err(); err != nil {
			return err
		}
		id := t.GetID()
		if _, duplicate := ids[id]; name != t.GetName() || id.IsZero() || duplicate {
			return errors.ErrInvalidArgument(ctx, errors.New("ambiguous UPDATE catalog table identity"))
		}
		ids[id] = struct{}{}
		if t.GetConstraints().Len() > room {
			return bound()
		}
		room -= t.GetConstraints().Len()
	}
	for _, target := range targets {
		if _, ok := ids[target]; !ok {
			return errors.ErrInvalidArgument(ctx, errors.New("missing UPDATE target in catalog inventory"))
		}
	}
	if room == l.Definitions {
		return ctx.Err()
	}
	parents := make(map[string]model.TableID)
	for _, t := range s.GetTables().All() {
		for _, rule := range t.GetConstraints().All() {
			if err := ctx.Err(); err != nil {
				return err
			}
			id, key, action, fk := rule.UpdateReference()
			if !fk {
				continue
			}
			parent, child := parents[id], t.GetID()
			if parent.IsZero() {
				var err error
				if parent, err = model.ParseTableID(ctx, id); err != nil {
					return err
				}
				if _, ok := ids[parent]; !ok {
					return errors.ErrInvalidArgument(ctx, errors.New("unknown UPDATE foreign-key parent"))
				}
				parents[id] = parent
			}
			switch action {
			case pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION, pb.ReferenceAction_REFERENCE_ACTION_RESTRICT, pb.ReferenceAction_REFERENCE_ACTION_CASCADE:
			default:
				return errors.ErrInvalidArgument(ctx, errors.New("unknown stored ON UPDATE action"))
			}
			visit(updateLink{model.NewConstraintKey(child, rule.ID()), model.NewConstraintKey(parent, key), action})
		}
	}
	return ctx.Err()
}
