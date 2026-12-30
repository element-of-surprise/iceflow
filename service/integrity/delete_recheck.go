package integrity

import (
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/tableio"
)

// RecheckCandidate reauthenticates and evaluates the build's frozen DELETE at its original record with fresh
// protected captures of all participants. It checks deferred obligations and independently reopens one exact
// overwrite for each table now found changed, comparing its rows to the recomputed survivors. Only then does
// it confirm the original file set through the admitting Store as in [DeleteBuild.ReadbackCandidate]. Caller
// edits to Pairs or Outputs cannot substitute images. Keep the child bytes unchanged, the native compute
// trusted and isolated, and the registration and objects protected throughout. A no-match still re-evaluates
// the request. Failure returns no state. The fresh grants are READ grants, not execute or write grants. Success
// neither proves the base is current or the original registration live nor issues a receipt or permits publication.
func (b *DeleteBuild) RecheckCandidate(ctx context.Context, read DeletePreviewArgs, limit int) (*DeleteCandidate, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if b == nil || b.readback == nil || limit <= 0 {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("DELETE recheck requires a writer-bound build and inventory limit"))
	}
	r := b.readback
	if read.Deadline.After(r.pin.Registration.Deadline) {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("DELETE recheck deadline exceeds writer registration deadline"))
	}
	fresh, err := r.plan.Preview(ctx, read)
	if err != nil {
		return nil, err
	}
	if fresh.scope != r.scope {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("DELETE recheck scope differs from protected build"))
	}
	if err := fresh.Preview.CheckDeferredSurvivors(ctx, PreviewCheckArgs{
		InputRows: r.plan.limits.InputRows, Database: read.Database, Compiler: read.Compiler,
	}); err != nil {
		return nil, err
	}
	state, err := r.candidate(ctx)
	if err != nil {
		return nil, err
	}
	pairs := make(map[model.TableID]DeleteReplacement, len(fresh.Parents))
	for _, file := range r.files {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		tb, ok := state.Tables.Get(file.Table)
		if !ok {
			return nil, errors.ErrInvalidArgument(ctx, errors.New("DELETE recheck has no candidate table for output"))
		}
		id := tb.GetID()
		parent, ok := fresh.Parents[id]
		if !ok {
			return nil, errors.ErrInvalidArgument(ctx, errors.New("DELETE recheck found output for an unchanged table"))
		}
		pair := pairs[id]
		pair.Parent, pair.Child.Scope, pair.Child.Table = parent, r.scope, tb
		pair.Child.Objects = append(pair.Child.Objects, tableio.FlatImageObject{Object: file.Object, Bytes: file.Bytes})
		pairs[id] = pair
	}
	if err := fresh.Preview.CheckReplacements(ctx, r.scope, pairs); err != nil {
		return nil, err
	}
	return r.confirmCandidate(ctx, state, limit)
}
