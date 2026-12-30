package integrity

import (
	"bytes"
	"encoding/hex"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// SchemaCandidate describes the projected state of one replayed edit. Its bytes and protobufs belong to
// the caller. It contains neither a validation receipt nor a reservation or permission to publish.
type SchemaCandidate struct {
	// State replaces only the admitted table's metadata reference.
	State catalog.CatalogState
	// Before and After are the base and candidate projections used by catalog publication.
	Before, After catalog.TableProjection
	// Base names the original snapshot compared with the recorded attempt.
	Base *storage.SnapshotRef
	// RequestDigest binds the frozen edit to the durable identity and intent.
	RequestDigest model.Digest
	// Inventory is the exact reference of InventoryBytes, not evidence that objects.pb exists.
	Inventory model.ObjectRef
	// InventoryBytes describe the confirmed child metadata, not inherited files.
	InventoryBytes []byte
}

// RecheckCandidate replays the original edit at its original timestamp under fresh READ, requires
// byte equality with the private build and confirms the stored metadata and recorded plan. It does not
// rebase, inspect rows or accept a proposed candidate. The caller must continuously maintain protection;
// this observation neither prepares the transaction nor establishes live write authority.
func (b *SchemaBuild) RecheckCandidate(ctx context.Context, read SchemaPreviewArgs, limit int) (*SchemaCandidate, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if b == nil || b.writer.declarations == nil || read.TimestampMS != b.at {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("schema replay requires its original build and timestamp"))
	}
	w := b.writer
	replay, err := w.Preview(ctx, read)
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(replay, b.file.Bytes) {
		return nil, errors.E(ctx, errors.CatInternal, errors.TypeInternal, errors.New("schema replay differs from original metadata"))
	}
	p := w.plan.writer
	state, err := (nativeHeads{p.base.Snapshot, p.execution.Sets.Writes, []catalog.IcebergOutputFile{b.file}}).candidate(ctx, true)
	if err != nil {
		return nil, err
	}
	before, after, err := state.ProjectEdit(ctx, catalog.MetadataEdit{Base: p.base.Snapshot, Table: b.file.Table, Head: b.file.Object.Ref})
	if err != nil {
		return nil, err
	}
	id := w.plan.target.GetID()
	def, ok := p.execution.Sets.Definitions.Get(id)
	if !ok || p.execution.Sets.Reads.Len() != 1 || p.execution.Sets.Reads.Get(0) != id ||
		p.execution.Sets.Writes.Len() != 1 || p.execution.Sets.Writes.Get(0) != id ||
		before.Graph != p.execution.ConstraintGraph || after.Graph != before.Graph || before.Table.GetTableUuid() != id.String() ||
		after.Table.GetTableUuid() != id.String() || before.Table.GetConstraintsSha256() != hex.EncodeToString(def[:]) ||
		after.Table.GetConstraintsSha256() != before.Table.GetConstraintsSha256() {
		return nil, errors.E(ctx, errors.CatInternal, errors.TypeInternal, errors.New("schema candidate differs from admitted definitions"))
	}
	base, digest, err := p.basis(ctx, w.identity, w.pin.Registration)
	if err != nil {
		return nil, err
	}
	ref, raw, err := b.ConfirmInventory(ctx, read.Credential, limit)
	if err != nil {
		return nil, err
	}
	return &SchemaCandidate{State: state, Before: before, After: after, Base: base, RequestDigest: digest,
		Inventory: ref, InventoryBytes: raw}, nil
}

// basis compares the original frozen command, base and execution with durable records.
func (p plannedWriter) basis(ctx context.Context, id catalog.Identity, reg model.Registration) (*storage.SnapshotRef, model.Digest, error) {
	cmd, err := model.FreezeExecute(ctx, p.request)
	if err != nil {
		return nil, model.Digest{}, err
	}
	return checkBasis(ctx, p.store, p.base, p.execution, catalog.WriterCommand{Command: cmd, Identity: id, Registration: reg})
}

// checkBasis requires the frozen command, exact snapshot reference and plan to match the writer's durable records.
func checkBasis(ctx context.Context, s *catalog.Store, v catalog.View, p catalog.ExecutionPlan, w catalog.WriterCommand) (*storage.SnapshotRef, model.Digest, error) {
	ref := v.Pointer.Snapshot
	base := &storage.SnapshotRef{SnapshotId: v.Snapshot.GetID().String(), Sequence: v.Snapshot.GetSequence(),
		Location: ref.Location, Sha256: hex.EncodeToString(ref.Digest[:])}
	digest, err := s.CheckWriterPlan(ctx, w, catalog.WriterPlanBasis{Base: base, Plan: p})
	if err != nil {
		return nil, model.Digest{}, err
	}
	return base, digest, nil
}
