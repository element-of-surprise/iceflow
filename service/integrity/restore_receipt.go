package integrity

import (
	"bytes"
	"encoding/hex"
	"slices"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// ValidatedRestore pairs a prospective catalog state with a local observation, not durable commit evidence.
type ValidatedRestore struct {
	evidence *writerEvidence
	// Candidate includes the output inventory confirmed during protected replay.
	Candidate *RestoreCandidate
	// Receipt contains caller-owned validation.pb bytes stamped with local wall time, not server time.
	Receipt []byte
}

// Validate replays the original build under [RestoreBuild.RecheckCandidate]'s protection and compute requirements.
// Only explicit targets are writable. Same-schema restores may use unchanged FK peers under protected reads;
// an evolved restore still requires unconstrained, unindexed targets without incident FKs. Only a same-schema
// [PlanScanRestore] may remove its one explicit target's index descriptors.
// The positive byte limit bounds the inventory and receipt separately. Failure returns nil. Success writes neither
// control, establishes no registration lifetime or publication authority, and does not prepare a transaction.
func (b *RestoreBuild) Validate(ctx context.Context, read RestoreCheckArgs, limit int) (*ValidatedRestore, error) {
	c, err := b.RecheckCandidate(ctx, read, limit)
	if err != nil {
		return nil, err
	}
	ids, err := b.writer.plan.receiptParticipants(ctx)
	if err != nil {
		return nil, err
	}
	reg := b.writer.pin.Registration
	proof := dataReceipt{reg, c.RequestDigest, c.Base, ids, c.Before, c.After}
	raw, err := proof.encode(ctx, limit)
	if err != nil {
		return nil, err
	}
	w := b.writer
	e := &writerEvidence{store: w.plan.store, request: w.plan.request, plan: w.plan.execution, pin: w.pin,
		identity: w.identity, ticket: w.ticket, state: c.State, inventory: bytes.Clone(c.InventoryBytes), validation: bytes.Clone(raw)}
	return &ValidatedRestore{Candidate: c, Receipt: raw, evidence: e}, nil
}

// dataReceipt records replayed before and after projections in effective write UUID order.
type dataReceipt struct {
	reg           model.Registration
	digest        model.Digest
	base          *storage.SnapshotRef
	ids           restoreParticipants
	before, after []catalog.TableProjection
}

// encode emits one bounded data-mode record for the jointly projected, independently checked tables.
func (p dataReceipt) encode(ctx context.Context, limit int) ([]byte, error) {
	reg, ids := p.reg, p.ids
	if len(ids.writes) == 0 || len(p.before) != len(ids.writes) || len(p.after) != len(ids.writes) {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("validation projections do not cover the writers"))
	}
	before, after := p.before[0], p.after[0]
	record := storage.ValidationRecord{
		FormatVersion: 1, ValidatorVersion: 1, State: storage.ValidationState_VALIDATION_STATE_VALID,
		Mode: storage.ValidationMode_VALIDATION_MODE_DATA, TransactionId: string(reg.Transaction), AttemptId: uint64(reg.Attempt),
		RequestDigest: hex.EncodeToString(p.digest[:]), Base: p.base, EffectiveReads: ids.reads, EffectiveWrites: ids.writes,
		BaseTableStateSha256: hex.EncodeToString(before.State[:]), FinalTableStateSha256: hex.EncodeToString(after.State[:]),
		ConstraintGraphSha256: hex.EncodeToString(after.Graph[:]), ValidatedAt: timestamppb.Now(),
	}
	for i, id := range ids.writes {
		record.ValidatedTables = append(record.ValidatedTables, &storage.ValidatedTable{
			TableUuid: id.TableUuid, Before: p.before[i].Table, After: p.after[i].Table,
		})
	}
	return marshalValidation(ctx, &record, limit)
}

// ConfirmStored compares both original control bodies against the admitting store, ignoring public result fields.
// Success observes the two reads sequentially, not continued presence or permission to write.
func (v *ValidatedRestore) ConfirmStored(ctx context.Context) (catalog.WriterEvidence, error) {
	if err := ctx.Err(); err != nil {
		return catalog.WriterEvidence{}, err
	}
	if v == nil || v.evidence == nil {
		return catalog.WriterEvidence{}, errors.ErrInvalidArgument(ctx, errors.New("writer evidence requires an original restore validation"))
	}
	return v.evidence.confirm(ctx)
}

// PrepareStored authenticates the frozen request's principal, compares the original controls, renews the writer
// registration and submits the privately validated candidate with its original ticket. The caller must maintain
// continuous registration and lane protection and have stored both controls. This does not upload, renew the ticket,
// commit or prove final authority. Failure decides no transaction outcome: resolve under the original identity.
func (v *ValidatedRestore) PrepareStored(ctx context.Context, cred auth.Credential) (model.PreparedProposal, error) {
	if err := ctx.Err(); err != nil {
		return model.PreparedProposal{}, err
	}
	if v == nil || v.evidence == nil {
		return model.PreparedProposal{}, errors.ErrInvalidArgument(ctx, errors.New("preparation requires an original restore validation"))
	}
	return v.evidence.prepare(ctx, cred)
}

// restoreParticipants separates read dependencies from explicit metadata edits in admitted UUID order.
type restoreParticipants struct{ reads, writes []*storage.TableID }

// receiptParticipants rederives both sets from the frozen request and exact base. It checks read-only peers
// against the admitted bindings without promoting them to targets. Protected replay separately checks their rows.
func (p RestorePlan) receiptParticipants(ctx context.Context) (restoreParticipants, error) {
	b, err := BindRestoreRequest(ctx, p.request, p.base.Snapshot, p.limits, p.peers)
	if err != nil {
		return restoreParticipants{}, err
	}
	if !slices.Equal(b.Rules.Reads, p.execution.Sets.Reads.Copy()) || !slices.Equal(b.Writes, p.execution.Sets.Writes.Copy()) ||
		p.execution.Bindings.Len() != len(b.Rules.Reads) {
		return restoreParticipants{}, errors.ErrInvalidArgument(ctx, errors.New("restore participants differ from registered plan"))
	}
	names := make(map[model.TableID]*storage.TableID, len(b.Rules.Reads))
	for name, id := range p.execution.Bindings.All() {
		tb, ok := p.base.Snapshot.GetTables().Get(name)
		if !ok || tb.GetID() != id || names[id] != nil {
			return restoreParticipants{}, errors.ErrInvalidArgument(ctx, errors.New("restore binding differs from base"))
		}
		names[id] = &storage.TableID{TableUuid: id.String(), Table: &pb.TableIdentifier{Namespace: name.Namespace(), Name: name.Name()}}
	}
	var out restoreParticipants
	for _, id := range b.Rules.Reads {
		if names[id] == nil {
			return restoreParticipants{}, errors.ErrInvalidArgument(ctx, errors.New("missing admitted restore dependency"))
		}
		out.reads = append(out.reads, names[id])
	}
	for _, id := range b.Writes {
		out.writes = append(out.writes, names[id])
	}
	if err := ctx.Err(); err != nil {
		return restoreParticipants{}, err
	}
	return out, nil
}
