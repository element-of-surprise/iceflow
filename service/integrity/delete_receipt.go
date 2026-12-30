package integrity

import (
	"bytes"
	"encoding/hex"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// ValidatedDelete pairs a prospective catalog candidate with the validator's local data-mode receipt.
// It contains no durable reference, commit evidence, current grant or permission to write.
type ValidatedDelete struct {
	evidence *writerEvidence
	// Candidate includes the inventory confirmed during this validation.
	Candidate *DeleteCandidate
	// Receipt contains caller-owned validation.pb bytes. Keep these exact bytes for any later evidence comparison;
	// validating again is a new observation, not a way to reproduce the first observation's timestamp.
	Receipt []byte
}

// writerEvidence retains the two original control bodies, admission and validated state, but no native file buffers.
type writerEvidence struct {
	store      *catalog.Store
	request    model.Request
	plan       catalog.ExecutionPlan
	pin        catalog.Pinned
	identity   catalog.Identity
	ticket     model.PublicationTicket
	state      catalog.CatalogState
	inventory  []byte
	validation []byte
}

// ConfirmStored compares the original validation's exact inventory and receipt with the admitting Store's
// writer controls. Mutating the public result cannot change either expectation. A caller-assembled result has
// no binding. Failure yields no references. Success observes both bodies sequentially; it writes nothing,
// certifies no caller-supplied candidate, and supplies no lifetime, current authority or permission to Prepare.
func (v *ValidatedDelete) ConfirmStored(ctx context.Context) (catalog.WriterEvidence, error) {
	if err := ctx.Err(); err != nil {
		return catalog.WriterEvidence{}, err
	}
	if v == nil || v.evidence == nil {
		return catalog.WriterEvidence{}, errors.ErrInvalidArgument(ctx, errors.New("writer evidence requires an original DELETE validation"))
	}
	e := v.evidence
	return e.confirm(ctx)
}

// confirm compares both original control bodies without rereading mutable result fields.
func (e *writerEvidence) confirm(ctx context.Context) (catalog.WriterEvidence, error) {
	return e.store.MatchWriterEvidence(ctx, e.pin.Registration, e.inventory, e.validation)
}

// PrepareStored reauthenticates the request principal, compares both original control bodies with storage, renews
// the original registration and calls the admitting Store's Prepare once with that renewed handle, the original
// admission and the privately validated candidate. It accepts no substitute Store, result rows, expiry or public
// result fields. The caller must already have uploaded both exact controls under independent protection and must
// maintain continuous registration and lane protection throughout. This does not grant execute or publisher
// authority, renew the ticket, upload either control, call Commit or start recovery. An error returns no proposal
// and is not an abort: registry, proposal or status writes may have applied. Resolve using the original identity.
func (v *ValidatedDelete) PrepareStored(ctx context.Context, cred auth.Credential) (model.PreparedProposal, error) {
	var zero model.PreparedProposal
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if v == nil || v.evidence == nil {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("preparation requires an original DELETE validation"))
	}
	return v.evidence.prepare(ctx, cred)
}

// prepare submits only the original privately validated candidate under its admitted writer and reservation.
func (e *writerEvidence) prepare(ctx context.Context, cred auth.Credential) (model.PreparedProposal, error) {
	var zero model.PreparedProposal
	if err := proveRequestCaller(ctx, e.store, e.request, cred); err != nil {
		return zero, err
	}
	cmd, err := model.FreezeExecute(ctx, e.request)
	if err != nil {
		return zero, err
	}
	return e.prepareCommand(ctx, cmd)
}

// prepareCommand takes the authenticated original command and uses only the privately bound state and controls.
func (e *writerEvidence) prepareCommand(ctx context.Context, cmd model.FrozenCommand) (model.PreparedProposal, error) {
	var zero model.PreparedProposal
	refs, err := e.confirm(ctx)
	if err != nil {
		return zero, err
	}
	pin := e.pin
	pin.Registration, err = e.store.Renew(ctx, pin.Registration)
	if err != nil {
		return zero, err
	}
	return e.store.Prepare(ctx, catalog.PreparedArgs{
		Identity: e.identity, Command: cmd, Pin: pin, Reservation: e.ticket, Plan: e.plan,
		Candidate: e.state, Inventory: refs.Inventory, Validation: refs.Validation,
	})
}

// Validate replays the single-table profile through [DeleteBuild.ValidationInputs] and encodes a data-mode
// validation receipt for that observation. The input, protection and trusted native compute requirements of
// that method apply: the caller must supply trusted native compute and protected reads and must not modify the
// child bytes during validation. It accepts no prior candidate, projections, timestamp or verdict. Even a no-match binds
// the sole target and both its images. The positive inventory limit also bounds the receipt separately. Failure
// returns neither result. The validation timestamp is a local wall-clock observation, not server time or proof
// of liveness. This does not store a control record, enter Prepare, check final authority or publish a change.
func (b *DeleteBuild) Validate(ctx context.Context, read DeletePreviewArgs, limit int) (*ValidatedDelete, error) {
	in, err := b.ValidationInputs(ctx, read, limit)
	if err != nil {
		return nil, err
	}
	proof := singleTableValidation{in.Attempt, in.RequestDigest, in.Base, in.Target, in.Before, in.After}
	raw, err := proof.encode(ctx, limit)
	if err != nil {
		return nil, err
	}
	w := b.readback.DeleteWriter
	e := &writerEvidence{store: w.plan.store, request: w.plan.request, plan: w.plan.execution,
		pin: w.pin, identity: w.identity, ticket: w.ticket, state: in.Candidate.State,
		inventory: bytes.Clone(in.Candidate.InventoryBytes), validation: bytes.Clone(raw)}
	return &ValidatedDelete{Candidate: in.Candidate, Receipt: raw, evidence: e}, nil
}

// singleTableValidation describes an independently checked single read/write target and its two complete projections.
type singleTableValidation struct {
	attempt       model.AttemptKey
	digest        model.Digest
	base          *storage.SnapshotRef
	target        *storage.TableID
	before, after catalog.TableProjection
}

// encode binds the original attempt and both projections to a local wall-time validation observation.
func (s singleTableValidation) encode(ctx context.Context, limit int) ([]byte, error) {
	return s.encodeReads(ctx, limit, []*storage.TableID{s.target})
}

// encodeReads records the replayed, UUID-ordered read dependencies without adding any read-only source
// to the validated edits or the write set.
func (s singleTableValidation) encodeReads(ctx context.Context, limit int, reads []*storage.TableID) ([]byte, error) {
	record := storage.ValidationRecord{
		FormatVersion: 1, ValidatorVersion: 1, State: storage.ValidationState_VALIDATION_STATE_VALID,
		Mode: storage.ValidationMode_VALIDATION_MODE_DATA, TransactionId: string(s.attempt.Transaction()), AttemptId: uint64(s.attempt.Attempt()),
		RequestDigest: hex.EncodeToString(s.digest[:]), Base: s.base,
		BaseTableStateSha256: hex.EncodeToString(s.before.State[:]), FinalTableStateSha256: hex.EncodeToString(s.after.State[:]),
		ConstraintGraphSha256: hex.EncodeToString(s.after.Graph[:]), EffectiveReads: reads, EffectiveWrites: []*storage.TableID{s.target},
		ValidatedTables: []*storage.ValidatedTable{{TableUuid: s.target.TableUuid, Before: s.before.Table, After: s.after.Table}},
		ValidatedAt:     timestamppb.Now(),
	}
	return marshalValidation(ctx, &record, limit)
}

// marshalValidation bounds the encoded receipt before allocating its body and honors cancellation before delivery.
func marshalValidation(ctx context.Context, record *storage.ValidationRecord, limit int) ([]byte, error) {
	if err := record.ValidatedAt.CheckValid(); err != nil {
		return nil, errors.E(ctx, errors.CatInternal, errors.TypeInternal, err)
	}
	if record.SizeVT() > limit {
		return nil, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted,
			errors.Join(errors.New("validation receipt exceeds byte limit"), errors.ErrPermanent))
	}
	raw, err := record.MarshalVT()
	if err != nil {
		return nil, errors.E(ctx, errors.CatInternal, errors.TypeInternal, err)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return raw, nil
}
