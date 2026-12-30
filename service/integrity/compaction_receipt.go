package integrity

import (
	"bytes"
	"encoding/hex"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
)

// ValidatedCompaction is the validation result of a registered compaction.
type ValidatedCompaction = ValidatedMaintenance

// ValidatedMaintenance is the one-table rewrite validation for a maintenance operation.
type ValidatedMaintenance = ValidatedRewrite

// ValidatedRewrite contains local control bytes for a verified registered rewrite, including a paired cascade.
// It binds the candidate as one catalog change. It is not a commit.
type ValidatedRewrite struct {
	// Inventory and Receipt are caller-owned objects.pb and validation.pb bodies. Changing them does not
	// change the expected controls or candidate retained for preparation.
	Inventory, Receipt []byte
	// InventoryRef identifies the exact expected stored inventory, not proof it has been uploaded.
	InventoryRef model.ObjectRef
	command      model.FrozenCommand
	evidence     *writerEvidence
}

// Validate independently replays the private native graph, derives only the target metadata edit from the
// registered base, checks its frozen command and plan against durable intent, and confirms the declared
// files against storage before producing a data-mode receipt. The positive limit bounds each control
// separately. The caller must maintain both holds; success writes nothing and grants no final authority.
func (b *CompactionBuild) Validate(ctx context.Context, a MaintenanceRead, limit int) (*ValidatedCompaction, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if b == nil || b.writer.plan.store == nil || limit <= 0 {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("compaction validation needs the bound build and a positive control limit"))
	}
	w := b.writer
	if err := w.RecheckCompaction(ctx, a, b.small, b.child); err != nil {
		return nil, err
	}
	return b.rewrite().receipt(ctx, b.child.Table.GetMetadata(), limit)
}

// receipt binds the confirmed outputs of the just-replayed operation to its exact catalog and command projections.
func (p rewriteFiles) receipt(ctx context.Context, head model.ObjectRef, limit int) (*ValidatedRewrite, error) {
	return p.checkedReceipt(ctx, head, limit, nil)
}

// checkedReceipt accepts a constraint-bearing target only with a replayed isolated row rewrite on this exact base.
// Its caller must have reopened the private replacement and compared all rows with that preview.
func (p rewriteFiles) checkedReceipt(ctx context.Context, head model.ObjectRef, limit int, rows *rowObservation) (*ValidatedRewrite, error) {
	return p.rowReceipt(ctx, head, limit, rows, nil)
}

// rowReceipt binds the replayed row and optional index evidence to a single candidate and confirmed inventory.
func (p rewriteFiles) rowReceipt(ctx context.Context, head model.ObjectRef, limit int, rows *rowObservation, idx *indexValidation) (*ValidatedRewrite, error) {
	reg := p.pin.Registration
	state, err := (nativeHeads{p.base.Snapshot, p.binding.Sets.Writes, p.files}).checkedCandidate(ctx, true, rows)
	if err != nil {
		return nil, err
	}
	name, id := p.target.GetName(), p.target.GetID()
	project := state.ProjectEdit
	if rows != nil && rows.dropIndexes {
		project = state.ProjectScanEdit
	}
	var before, after catalog.TableProjection
	if idx == nil {
		before, after, err = project(ctx, catalog.MetadataEdit{Base: p.base.Snapshot, Table: name, Head: head})
	} else {
		tables := state.Tables.Copy()
		t := tables[name]
		tables[name] = t.SetIndexes(immutable.NewSlice(idx.refs))
		state.Tables = immutable.NewMap(tables)
		before, after, err = state.ProjectRebuiltHead(ctx, catalog.RebuiltHead{
			Edit: catalog.MetadataEdit{Base: p.base.Snapshot, Table: name, Head: head}, Indexes: idx.refs})
	}
	if err != nil {
		return nil, err
	}
	d, ok := p.binding.Sets.Definitions.Get(id)
	if !ok || before.Graph != p.binding.ConstraintGraph || after.Graph != before.Graph || before.Table.GetTableUuid() != id.String() ||
		after.Table.GetTableUuid() != id.String() || before.Table.GetConstraintsSha256() != hex.EncodeToString(d[:]) ||
		after.Table.GetConstraintsSha256() != before.Table.GetConstraintsSha256() {
		return nil, errors.E(ctx, errors.CatInternal, errors.TypeInternal, errors.New("maintenance projections differ from admitted definitions"))
	}
	base, digest, err := checkBasis(ctx, p.store, p.base, p.binding, catalog.WriterCommand{Command: p.cmd, Registration: reg, Identity: p.identity})
	if err != nil {
		return nil, err
	}
	var ref model.ObjectRef
	var inventory []byte
	if idx == nil {
		ref, inventory, err = p.store.ConfirmIcebergInventory(ctx, catalog.IcebergConfirmArgs{Registration: reg, Files: p.files, Limit: limit})
	} else {
		args := catalog.IndexedFiles{Index: idx.declared.files(), Native: p.files, Limit: limit}
		ref, inventory, err = p.store.ConfirmRebuiltFiles(ctx, reg, args)
		if err == nil && ref != idx.declared.inventory {
			return nil, errors.ErrInvalidArgument(ctx, errors.New("combined inventory differs from original declarations"))
		}
	}
	if err != nil {
		return nil, err
	}
	target := &storage.TableID{TableUuid: id.String(), Table: &pb.TableIdentifier{Namespace: name.Namespace(), Name: name.Name()}}
	proof := singleTableValidation{model.NewAttemptKey(reg.Transaction, reg.Attempt), digest, base, target, before, after}
	reads := []*storage.TableID{target}
	if rows != nil && !rows.peer.GetID().IsZero() {
		source, peer := rows.peer.GetName(), rows.peer.GetID()
		reads = append(reads, &storage.TableID{TableUuid: peer.String(), Table: &pb.TableIdentifier{Namespace: source.Namespace(), Name: source.Name()}})
		if peer.Compare(id) < 0 {
			reads[0], reads[1] = reads[1], reads[0]
		}
	}
	raw, err := proof.encodeReads(ctx, limit, reads)
	if err != nil {
		return nil, err
	}
	e := &writerEvidence{store: p.store, plan: p.binding, pin: p.pin, identity: p.identity, ticket: p.ticket, state: state,
		inventory: bytes.Clone(inventory), validation: bytes.Clone(raw)}
	return &ValidatedRewrite{Inventory: inventory, Receipt: raw, InventoryRef: ref, evidence: e, command: p.cmd}, nil
}

// ConfirmStored compares the privately retained control bodies against stored inventory and receipt. It neither
// writes missing controls nor establishes a write permit or outcome.
func (v *ValidatedRewrite) ConfirmStored(ctx context.Context) (catalog.WriterEvidence, error) {
	if v == nil || v.evidence == nil {
		return catalog.WriterEvidence{}, errors.ErrInvalidArgument(ctx, errors.New("missing original maintenance validation"))
	}
	return v.evidence.confirm(ctx)
}

// PrepareStored authenticates the original command's principal, compares both stored controls with the
// private originals, renews the writer registration and calls Prepare on the original candidate. The
// caller remains responsible for continuous protection. This neither commits nor resolves a lost reply.
func (v *ValidatedRewrite) PrepareStored(ctx context.Context, cred auth.Credential) (model.PreparedProposal, error) {
	if err := ctx.Err(); err != nil {
		return model.PreparedProposal{}, err
	}
	if v == nil || v.evidence == nil {
		return model.PreparedProposal{}, errors.ErrInvalidArgument(ctx, errors.New("missing original maintenance validation"))
	}
	if err := proveCaller(ctx, v.evidence.store, v.command.Principal(), cred); err != nil {
		return model.PreparedProposal{}, err
	}
	return v.evidence.prepareCommand(ctx, v.command)
}
