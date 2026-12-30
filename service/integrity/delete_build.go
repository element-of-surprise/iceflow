package integrity

import (
	"maps"
	"slices"

	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/staging"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/tableio"
)

// DeleteBuildArgs identifies a local build and its output budgets. No registration is implied.
type DeleteBuildArgs struct {
	// Scope is the trusted storage scope for all parents and new outputs.
	Scope catalog.Scope
	// Attempt supplies one prospective namespace for all children.
	Attempt model.AttemptKey
	// Snapshots supplies exactly one proposed positive native snapshot ID per changed table.
	Snapshots map[model.TableID]int64
	// TimestampMS is the proposed metadata update time in Unix milliseconds for each changed table.
	TimestampMS int64
	// Staging remains caller-owned, including cleanup retries. A no-match uses no staging.
	Staging staging.Scope
	// FileBytes is the per-file logical ceiling required by the flat builder when there are changes.
	FileBytes int64
	// Objects is the positive aggregate limit on the number of retained child objects.
	Objects int
	// Bytes is the positive aggregate limit on their payload bytes.
	Bytes int64
}

// DeleteBuild contains verified local replacements, not uploaded objects or durable intents.
type DeleteBuild struct {
	readback *buildReadback
	// Pairs contains the caller's original parent images by reference and newly built children. A writer-bound
	// build retains the original child byte slices for readback even if the caller clears Pairs. They are mutable,
	// but changing their contents invalidates readback; they must not be modified during a readback call.
	Pairs map[model.TableID]DeleteReplacement
	// Outputs lists the exact child descriptors in location order. Mutating the images can invalidate that agreement.
	Outputs []catalog.ClosureObject
}

// BuildReplacements builds each changed table in UUID order from its retained survivors and supplied parent, then
// independently reopens the entire set through [DeletePreview.ReplacementOutputs]. The caller must not mutate
// inputs until return. Aggregate limits are checked after each bounded child, not as peak memory or disk limits.
// A no-match returns an empty result under a valid scope, attempt and aggregate limits. An error returns nil,
// never a partial set. This checks no deferred constraints, reserves no names and authorizes no upload or write.
func (p *CapturedDeletePreview) BuildReplacements(ctx context.Context, a DeleteBuildArgs) (*DeleteBuild, error) {
	if _, err := a.Scope.IcebergAttempt(ctx, a.Attempt); err != nil {
		return nil, err
	}
	if p == nil || p.Preview == nil || p.Preview.bases == nil || len(p.Parents) != len(p.Preview.bases) ||
		len(a.Snapshots) != len(p.Parents) || a.Objects <= 0 || a.Bytes <= 0 {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("invalid DELETE build coverage or output budget"))
	}
	ids := slices.SortedFunc(maps.Keys(p.Preview.bases), model.TableID.Compare)
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		parent, ok := p.Parents[id]
		if !ok || a.Snapshots[id] <= 0 || !p.Preview.bases[id].matches(a.Scope, id, parent) {
			return nil, errors.ErrInvalidArgument(ctx, errors.New("missing snapshot ID or wrong DELETE build parent"))
		}
	}
	pairs := make(map[model.TableID]DeleteReplacement, len(ids))
	room := outputRoom{a.Objects, a.Bytes}
	for _, id := range ids {
		rows, parent := p.Preview.changed[id], p.Parents[id]
		child, err := tableio.BuildFlatReplacement(ctx, tableio.FlatReplacementArgs{Parent: parent, Schema: rows.Schema,
			Rows: rows.Survivors, Attempt: a.Attempt, SnapshotID: a.Snapshots[id], TimestampMS: a.TimestampMS,
			Staging: a.Staging, FileBytes: a.FileBytes})
		if err != nil {
			return nil, err
		}
		if err := room.take(ctx, child); err != nil {
			return nil, err
		}
		pairs[id] = DeleteReplacement{Parent: parent, Child: child}
	}
	outputs, err := p.Preview.ReplacementOutputs(ctx, DeleteOutputArgs{Scope: a.Scope, Attempt: a.Attempt, Pairs: pairs,
		Objects: a.Objects, Bytes: a.Bytes})
	if err != nil {
		return nil, err
	}
	return &DeleteBuild{Pairs: pairs, Outputs: outputs}, nil
}
