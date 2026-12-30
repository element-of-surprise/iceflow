package integrity

import (
	"maps"
	"slices"

	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/tableio"
)

// DeleteReplacement supplies two complete in-memory flat graphs. Their objects remain caller-owned and must
// not change during [DeletePreview.CheckReplacements].
type DeleteReplacement struct {
	// Parent contains the original current files obtained by the caller under the selected catalog read root.
	Parent tableio.FlatImageArgs
	// Child contains the proposed replacement metadata, list, manifests and live data, not the retained history.
	Child tableio.FlatImageArgs
}

// deleteBase retains one changed table's selected identity and the frozen input used for its DELETE.
type deleteBase struct {
	name     model.TableName
	metadata model.ObjectRef
	before   model.Batch
}

// matches reports whether the supplied parent selects the same table and confirmed metadata in the trusted scope.
func (b deleteBase) matches(scope catalog.Scope, id model.TableID, parent tableio.FlatImageArgs) bool {
	want, got := b.metadata, parent.Table.GetMetadata()
	return parent.Scope == scope && parent.Table.GetID() == id && parent.Table.GetName() == b.name &&
		got.Location == want.Location && got.Digest == want.Digest && got.Size > 0 && want.Size >= 0 &&
		(want.Size == 0 || got.Size == want.Size)
}

// CheckReplacements requires one direct whole-file replacement for every table changed by the successful
// preview, and none for other tables. An actual no-match preview accepts no candidates; a zero preview is invalid.
// Each parent must match its selected table UUID, name, metadata location, digest and any known length. Scope is
// trusted caller input because a blob location does not identify an account. Each pair is reopened in table UUID
// order under [tableio.ReadFlatOverwriteFrom]'s per-graph bounds. Both the parent's rows and the child's survivors
// must match the complete row multisets from the analysis.
// This does not authenticate the supplied bytes, bind an attempt, check unchanged dependencies, discharge
// deferred obligations or establish currentness. Success is not permission to upload, write or publish.
func (p *DeletePreview) CheckReplacements(ctx context.Context, scope catalog.Scope, pairs map[model.TableID]DeleteReplacement) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := scope.Validate(); err != nil {
		return errors.ErrInvalidArgument(ctx, err)
	}
	if p == nil || p.bases == nil || len(pairs) != len(p.bases) {
		return errors.ErrInvalidArgument(ctx, errors.New("replacement set differs from DELETE preview"))
	}
	ids := slices.SortedFunc(maps.Keys(p.bases), model.TableID.Compare)
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return err
		}
		base := p.bases[id]
		pair, ok := pairs[id]
		if !ok || pair.Child.Scope != scope || !base.matches(scope, id, pair.Parent) {
			return errors.ErrInvalidArgument(ctx, errors.New("missing replacement or wrong selected parent"))
		}
	}
	for _, id := range ids {
		pair := pairs[id]
		rows, err := tableio.ReadFlatOverwriteFrom(ctx, pair.Parent, pair.Child, p.bases[id].before)
		if err != nil {
			return err
		}
		if err := p.CheckSurvivors(ctx, id, DeleteRows{rows.Schema, rows.Batch}); err != nil {
			return err
		}
	}
	return ctx.Err()
}
