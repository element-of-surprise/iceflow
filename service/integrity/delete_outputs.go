package integrity

import (
	"maps"
	"slices"
	"strings"

	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/tableio"
)

// DeleteOutputArgs describes a prospective inventory. The caller must not modify Pairs or either graph until return.
type DeleteOutputArgs struct {
	// Scope is the trusted storage scope, including the account not encoded in object locations.
	Scope catalog.Scope
	// Attempt is the expected namespace for every new current object; old parent objects need not belong to it.
	Attempt model.AttemptKey
	// Pairs covers exactly the changed tables in the preview.
	Pairs map[model.TableID]DeleteReplacement
	// Objects bounds the total number of child objects across changed tables and must be positive.
	Objects int
	// Bytes bounds their total payload bytes across changed tables, not an inventory record's size, and must be positive.
	Bytes int64
}

// ReplacementOutputs performs [DeletePreview.CheckReplacements] and returns one caller-owned descriptor per
// new current object in exact location order. Every child name must match its table, native role and the specified
// attempt. A genuine no-match returns an empty inventory; errors return no inventory. The aggregate bounds apply
// only to child object counts and payload bytes, not original graphs, decoded memory or lifetime. An over-budget
// set is refused before inspecting object names or decoding either graph. It records no intent,
// neither uploads nor confirms bytes, proves no global uniqueness and grants no authority.
func (p *DeletePreview) ReplacementOutputs(ctx context.Context, a DeleteOutputArgs) ([]catalog.ClosureObject, error) {
	attempt, err := a.Scope.IcebergAttempt(ctx, a.Attempt)
	if err != nil {
		return nil, err
	}
	return p.replacementOutputs(ctx, a, attempt)
}

// replacementOutputs checks coverage and native images after the caller validates the attempt namespace.
func (p *DeletePreview) replacementOutputs(ctx context.Context, a DeleteOutputArgs, attempt catalog.IcebergAttempt) ([]catalog.ClosureObject, error) {
	if p == nil || p.bases == nil || len(a.Pairs) != len(p.bases) || a.Objects <= 0 || a.Bytes <= 0 {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("invalid replacement coverage or output limits"))
	}
	room := outputRoom{a.Objects, a.Bytes}
	ids := slices.SortedFunc(maps.Keys(p.bases), model.TableID.Compare)
	for _, id := range ids {
		pair, ok := a.Pairs[id]
		if !ok {
			return nil, errors.ErrInvalidArgument(ctx, errors.New("output table not changed by DELETE"))
		}
		if err := room.take(ctx, pair.Child); err != nil {
			return nil, err
		}
	}
	for _, id := range ids {
		for _, file := range a.Pairs[id].Child.Objects {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if !attempt.Matches(file.Object.Ref.Location, p.bases[id].name, file.Object.Role) {
				return nil, errors.ErrInvalidArgument(ctx, errors.New("replacement output outside expected table, role or attempt"))
			}
		}
	}
	if err := p.CheckReplacements(ctx, a.Scope, a.Pairs); err != nil {
		return nil, err
	}
	out := make([]catalog.ClosureObject, 0, a.Objects-room.count)
	for _, pair := range a.Pairs {
		for _, file := range pair.Child.Objects {
			out = append(out, file.Object)
		}
	}
	slices.SortFunc(out, func(a, b catalog.ClosureObject) int { return strings.Compare(a.Ref.Location, b.Ref.Location) })
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// outputRoom is the remaining total count and payload bytes for a single prospective output set.
type outputRoom struct {
	count int
	bytes int64
}

// take charges the complete child's files; callers discard the budget on failure.
func (r *outputRoom) take(ctx context.Context, child tableio.FlatImageArgs) error {
	if len(child.Objects) > r.count {
		return outputLimit(ctx)
	}
	r.count -= len(child.Objects)
	for _, file := range child.Objects {
		if err := ctx.Err(); err != nil {
			return err
		}
		n := int64(len(file.Bytes))
		if n > r.bytes {
			return outputLimit(ctx)
		}
		r.bytes -= n
	}
	return nil
}

// outputLimit reports that this prospective inventory does not fit the caller's aggregate budget.
func outputLimit(ctx context.Context) error {
	return errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.Join(errors.New("replacement output inventory exceeds bound"), errors.ErrPermanent))
}
