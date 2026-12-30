package integrity

import (
	"bytes"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// ValidatedSchema contains a historical validation observation for one registered, unconstrained flat schema edit.
type ValidatedSchema struct {
	// Candidate includes the confirmed inventory, exact durable basis and projections checked by native replay.
	Candidate *SchemaCandidate
	// Receipt contains the caller's copy of the data-mode validation.pb, not a stored control or a commit.
	Receipt  []byte
	evidence *writerEvidence
}

// Validate replays the original command and checks its lossless field-ID bindings through [SchemaBuild.CheckBindings].
// It binds the only admitted read/write target and its old and new metadata to a local data-mode receipt. The
// limit bounds inventory and receipt separately. Validation time is local wall time, not evidence of registration
// lifetime. Failure returns nil. This checks no other evolution profile and neither persists nor publishes a change.
func (b *SchemaBuild) Validate(ctx context.Context, read SchemaPreviewArgs, a SchemaCompute, limit int) (*ValidatedSchema, error) {
	c, err := b.CheckBindings(ctx, read, a, limit)
	if err != nil {
		return nil, err
	}
	w := b.writer
	reg, name := w.pin.Registration, w.plan.target.GetName()
	target := &storage.TableID{TableUuid: w.plan.target.GetID().String(), Table: &pb.TableIdentifier{Namespace: name.Namespace(), Name: name.Name()}}
	proof := singleTableValidation{model.NewAttemptKey(reg.Transaction, reg.Attempt), c.RequestDigest, c.Base, target, c.Before, c.After}
	raw, err := proof.encode(ctx, limit)
	if err != nil {
		return nil, err
	}
	p := w.plan.writer
	e := &writerEvidence{store: p.store, request: p.request, plan: p.execution, pin: w.pin, identity: w.identity, ticket: w.ticket,
		state: c.State, inventory: bytes.Clone(c.InventoryBytes), validation: bytes.Clone(raw)}
	return &ValidatedSchema{Candidate: c, Receipt: raw, evidence: e}, nil
}

// ConfirmStored compares the privately retained control bodies against the admitting store, not against public
// result fields. Success is a sequential observation; it does not establish liveness or authorize preparation.
func (v *ValidatedSchema) ConfirmStored(ctx context.Context) (catalog.WriterEvidence, error) {
	if err := ctx.Err(); err != nil {
		return catalog.WriterEvidence{}, err
	}
	if v == nil || v.evidence == nil {
		return catalog.WriterEvidence{}, errors.ErrInvalidArgument(ctx, errors.New("missing original schema validation"))
	}
	return v.evidence.confirm(ctx)
}

// PrepareStored authenticates the frozen principal, compares the original controls, renews the writer registration
// and submits the privately retained candidate with its original ticket. The caller must independently maintain
// continuous protection. This neither uploads controls nor commits; refusal is not an abort.
func (v *ValidatedSchema) PrepareStored(ctx context.Context, cred auth.Credential) (model.PreparedProposal, error) {
	if err := ctx.Err(); err != nil {
		return model.PreparedProposal{}, err
	}
	if v == nil || v.evidence == nil {
		return model.PreparedProposal{}, errors.ErrInvalidArgument(ctx, errors.New("missing original schema validation"))
	}
	return v.evidence.prepare(ctx, cred)
}
