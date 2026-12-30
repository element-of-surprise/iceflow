package catalog

import (
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/proto"
)

// WriterCommand identifies an admitted publication command and the particular registration whose evidence to read.
type WriterCommand struct {
	// Command is the frozen command, not a supplied request digest.
	Command model.FrozenCommand
	// Identity supplies its transaction, digest and immutable record reference. Its attempt hint is not used.
	Identity Identity
	// Registration names the writer's recorded execution on this Store.
	Registration model.Registration
}

// CheckWriterCommand recomputes the transaction ID and request digest from the frozen command, checks the
// immutable identity against it, then verifies that the recorded execution names an intent referencing that
// identity and that all three records agree on the request digest. It returns the checked digest, or zero on error.
// This read-only observation does not authenticate the caller, require the attempt still be live or check
// its participant sets, grants or outcome.
func (s *Store) CheckWriterCommand(ctx context.Context, a WriterCommand) (model.Digest, error) {
	var zero model.Digest
	if err := s.begin(ctx); err != nil {
		return zero, err
	}

	defer s.end()
	if _, err := s.writerCommandIntent(ctx, a); err != nil {
		return zero, err
	}
	return a.Identity.Digest, nil
}

// WriterPlanBasis identifies the historical base and the plan commitments to compare to a writer's records.
type WriterPlanBasis struct {
	// Base names the expected base by snapshot ID, sequence, location and record digest.
	Base *storage.SnapshotRef
	// Plan supplies the expected effective participants, bindings, graph, definitions and non-base restore roots.
	Plan ExecutionPlan
}

// CheckWriterPlan verifies the identity and execution as in [Store.CheckWriterCommand], compares the exact
// expected base reference, reads that base and checks the supplied plan against the intent and roots manifest
// using the publication path's plan check. It returns the checked request digest or zero on failure. It does
// not authenticate the caller, read native payloads, validate rows, check live registration or authorize commit.
func (s *Store) CheckWriterPlan(ctx context.Context, a WriterCommand, b WriterPlanBasis) (model.Digest, error) {
	var zero model.Digest
	if err := s.begin(ctx); err != nil {
		return zero, err
	}
	defer s.end()
	if err := ctx.Err(); err != nil {
		return zero, contextError(ctx, err)
	}
	if b.Base == nil {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("writer plan check requires an expected base"))
	}
	intent, err := s.writerCommandIntent(ctx, a)
	if err != nil {
		return zero, err
	}
	if !proto.Equal(intent.Base, b.Base) {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("expected writer base differs from recorded intent"))
	}
	base, _, err := s.baseOf(ctx, intent)
	if err != nil {
		return zero, err
	}
	if err := s.admittedPlan(ctx, intent, b.Plan, base); err != nil {
		return zero, err
	}
	if err := ctx.Err(); err != nil {
		return zero, contextError(ctx, err)
	}
	return a.Identity.Digest, nil
}

// writerCommandIntent verifies the frozen command and identity and returns the stored, execution-bound intent.
// Its caller owns a Store operation.
func (s *Store) writerCommandIntent(ctx context.Context, a WriterCommand) (*storage.IntentRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, contextError(ctx, err)
	}
	reg := a.Registration
	if err := s.localWriterRef(ctx, reg); err != nil {
		return nil, err
	}
	if a.Identity.Transaction != reg.Transaction || !a.Command.Valid() || a.Command.Mode() != model.ModePublication {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("writer registration requires its own publication command"))
	}
	id, err := s.reload(ctx, a.Identity, a.Command)
	if err != nil {
		return nil, err
	}
	intent, err := s.recordedWriterIntent(ctx, reg)
	if err != nil {
		return nil, err
	}
	if !sameStoredRef(intent.Identity, id.ref) || intent.RequestDigest != id.record.RequestDigest {
		return nil, corrupt(ctx, "writer intent disagrees with durable identity for transaction %s", reg.Transaction)
	}
	if err := ctx.Err(); err != nil {
		return nil, contextError(ctx, err)
	}
	return intent, nil
}
