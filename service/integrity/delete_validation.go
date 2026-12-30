package integrity

import (
	"fmt"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// DeleteValidationInputs are observations for a single-table data validation record, not a VALID receipt.
// All returned protobuf images and inventory bytes belong to the caller. Mutation cannot affect the build.
type DeleteValidationInputs struct {
	// Attempt identifies the recorded writer execution, not a live reservation.
	Attempt model.AttemptKey
	// RequestDigest binds the frozen request to the durable identity, status and intent of Attempt.
	RequestDigest model.Digest
	// Base is the exact snapshot reference checked against the registered intent.
	Base *storage.SnapshotRef
	// Target is the sole read and write participant checked against the registered intent.
	Target *storage.TableID
	// Candidate is the result of protected replay and confirmed readback.
	Candidate *DeleteCandidate
	// Before describes the planned base, including its whole table-state and constraint graph digests.
	Before catalog.TableProjection
	// After describes the same target in the replayed candidate, including the whole-catalog digests.
	After catalog.TableProjection
}

// ValidationInputs computes before and after publication projections only after protected replay of the original
// writer-bound build. It accepts a single read/write target without constraints, indexes or inbound foreign
// keys; other tables need not be unconstrained. A no-match must meet the same profile. It accepts no prior
// candidate, caller-chosen table or digest. The protection, native compute and credential requirements of
// [DeleteBuild.RecheckCandidate] apply. Failure returns nil. The observations are historical, not a check of
// current write authority or registration, and nothing is persisted or marked valid.
func (b *DeleteBuild) ValidationInputs(ctx context.Context, read DeletePreviewArgs, limit int) (*DeleteValidationInputs, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if b == nil || b.readback == nil {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("DELETE validation requires a writer-bound build"))
	}
	next, err := b.RecheckCandidate(ctx, read, limit)
	if err != nil {
		return nil, err
	}
	p := &b.readback.plan
	id, err := p.validationTarget(ctx)
	if err != nil {
		return nil, err
	}
	edit, err := b.readback.metadataEdit(ctx, id)
	if err != nil {
		return nil, err
	}
	before, after, err := next.State.ProjectEdit(ctx, edit)
	if err != nil {
		if errors.Type(errors.Details(err).GetKind()) == errors.TypeInvalidArgument {
			return nil, errors.E(ctx, errors.CatInternal, errors.TypeInternal,
				fmt.Errorf("replayed DELETE candidate disagrees with bound metadata edit: %w", err))
		}
		return nil, err
	}
	if before.Graph != p.execution.ConstraintGraph || after.Graph != before.Graph {
		return nil, errors.E(ctx, errors.CatInternal, errors.TypeInternal, errors.New("DELETE validation graph differs from admitted plan"))
	}
	cmd, err := model.FreezeExecute(ctx, p.request)
	if err != nil {
		return nil, err
	}
	r := b.readback
	ptr := p.base.Pointer
	basis := catalog.DeleteBasis{
		Base: &storage.SnapshotRef{SnapshotId: p.base.Snapshot.GetID().String(), Sequence: p.base.Snapshot.GetSequence(),
			Location: ptr.Snapshot.Location, Sha256: fmt.Sprintf("%x", ptr.Snapshot.Digest)},
		Target: &storage.TableID{TableUuid: id.String(), Table: &pb.TableIdentifier{Namespace: edit.Table.Namespace(), Name: edit.Table.Name()}},
		Graph:  before.Graph, Definition: before.Table.GetConstraintsSha256(),
	}
	reg := r.pin.Registration
	digest, err := p.store.CheckDeleteBasis(ctx, catalog.WriterCommand{Command: cmd, Identity: r.identity, Registration: reg}, basis)
	if err != nil {
		if errors.Type(errors.Details(err).GetKind()) == errors.TypeInvalidArgument {
			return nil, errors.E(ctx, errors.CatInternal, errors.TypeInternal,
				fmt.Errorf("bound DELETE replay disagrees with its recorded execution: %w", err))
		}
		return nil, err
	}
	return &DeleteValidationInputs{Attempt: model.NewAttemptKey(reg.Transaction, reg.Attempt), RequestDigest: digest,
		Base: basis.Base, Target: basis.Target, Candidate: next, Before: before, After: after}, nil
}

// metadataEdit selects the expected head from the bound files, never from the projected candidate.
func (r *buildReadback) metadataEdit(ctx context.Context, id model.TableID) (catalog.MetadataEdit, error) {
	name, _ := r.plan.request.InitialDeleteTarget(0)
	base := r.plan.base.Snapshot
	t, ok := base.GetTables().Get(name)
	if !ok || t.GetID() != id {
		return catalog.MetadataEdit{}, errors.E(ctx, errors.CatInternal, errors.TypeInternal, errors.New("missing DELETE validation target"))
	}
	edit := catalog.MetadataEdit{Base: base, Table: name, Head: t.GetMetadata()}
	n := 0
	for _, file := range r.files {
		if err := ctx.Err(); err != nil {
			return catalog.MetadataEdit{}, err
		}
		if file.Table != name {
			return catalog.MetadataEdit{}, errors.E(ctx, errors.CatInternal, errors.TypeInternal, errors.New("unexpected DELETE validation output table"))
		}
		if file.Object.Role == catalog.RoleIcebergMetadata {
			n++
			edit.Head = file.Object.Ref
		}
	}
	if len(r.files) != 0 && n != 1 {
		return catalog.MetadataEdit{}, errors.E(ctx, errors.CatInternal, errors.TypeInternal, errors.New("DELETE output set lacks a unique metadata head"))
	}
	return edit, nil
}

// validationTarget refuses unsupported enforcement even for a no-match, independently of native row selection.
func (p *DeletePlan) validationTarget(ctx context.Context) (model.TableID, error) {
	var zero model.TableID
	name, ok := p.request.InitialDeleteTarget(0)
	base := p.base.Snapshot.GetTables()
	target, found := base.Get(name)
	id := target.GetID()
	reads, writes := p.execution.Sets.Reads, p.execution.Sets.Writes
	if !p.request.IsSingleDelete() || !ok || !found || id.IsZero() || reads.Len() != 1 || writes.Len() != 1 ||
		reads.Get(0) != id || writes.Get(0) != id || target.GetConstraints().Len() != 0 || target.GetIndexes().Len() != 0 {
		return zero, simpleDeleteOnly(ctx)
	}
	parentID := id.String()
	for _, tb := range base.All() {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		for _, c := range tb.GetConstraints().All() {
			if err := ctx.Err(); err != nil {
				return zero, err
			}
			if parent, _, fk := c.DeleteReference(); fk && parent == parentID {
				return zero, simpleDeleteOnly(ctx)
			}
		}
	}
	return id, nil
}

// simpleDeleteOnly reports the unsupported validation profile without treating it as invalid data.
func simpleDeleteOnly(ctx context.Context) error {
	return errors.E(ctx, errors.CatRequest, errors.TypeUnsupportedOperation,
		errors.Join(errors.New("DELETE validation requires one unconstrained, unindexed participant without inbound references"), errors.ErrPermanent))
}
