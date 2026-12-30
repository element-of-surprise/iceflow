package integrity

import (
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// DeleteWriter binds a successful exact-base admission to the plan that obtained it. It stores no credential,
// renews nothing and is not evidence that the registration, grants or ownership are still current.
type DeleteWriter struct {
	plan     DeletePlan
	pin      catalog.Pinned
	identity catalog.Identity
	ticket   model.PublicationTicket
}

// AdmitWriter registers the plan through [DeletePlan.PinWriter] and retains the association for local builds.
// On success the caller owns the registration returned by [DeleteWriter.Pinned] and must maintain and release it
// and its reservation. An error returns no writer and decides no transaction outcome.
func (p *DeletePlan) AdmitWriter(ctx context.Context, a DeleteWriterArgs) (*DeleteWriter, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if p == nil {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("missing DELETE plan"))
	}
	bound := *p
	pin, err := bound.PinWriter(ctx, a)
	if err != nil {
		return nil, err
	}
	return &DeleteWriter{plan: bound, pin: pin, identity: a.Identity, ticket: a.Reservation}, nil
}

// Pinned returns the original admission for registration maintenance and release, not its current expiry.
func (w DeleteWriter) Pinned() catalog.Pinned { return w.pin }

// Build previews this single DELETE afresh and checks its deferred inbound foreign keys on the frozen survivors
// before any staging. It builds from that preview only, in the protected target's storage scope and the registered
// attempt namespace. A read deadline later than the registration's hard deadline is refused before I/O, as is a
// different nonzero build.Attempt. A nonzero build.Scope is checked against the protected read's scope. The caller must
// keep the ticket and registration live and stop work upon loss. Success returns local images only: it is not a
// live authority check, validation receipt, upload or permission to publish. Failure returns no partial build.
func (w *DeleteWriter) Build(ctx context.Context, read DeletePreviewArgs, build DeleteBuildArgs) (*DeleteBuild, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if w == nil || w.plan.store == nil || build.Objects <= 0 || build.Bytes <= 0 {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("missing admitted writer or invalid build limits"))
	}
	reg := w.pin.Registration
	if read.Deadline.After(reg.Deadline) {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("DELETE read deadline exceeds writer registration deadline"))
	}
	key := model.NewAttemptKey(reg.Transaction, reg.Attempt)
	if build.Attempt != (model.AttemptKey{}) && build.Attempt != key {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("DELETE build attempt differs from writer admission"))
	}
	out, err := w.plan.Preview(ctx, read)
	if err != nil {
		return nil, err
	}
	if build.Scope != (catalog.Scope{}) && build.Scope != out.scope {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("DELETE build scope differs from protected target"))
	}
	if err := out.Preview.CheckDeferredSurvivors(ctx, PreviewCheckArgs{
		InputRows: w.plan.limits.InputRows, Database: read.Database, Compiler: read.Compiler,
	}); err != nil {
		return nil, err
	}
	build.Scope, build.Attempt = out.scope, key
	result, err := out.BuildReplacements(ctx, build)
	if err != nil {
		return nil, err
	}
	if err := result.bindReadback(ctx, build.Scope, w); err != nil {
		return nil, err
	}
	return result, nil
}
