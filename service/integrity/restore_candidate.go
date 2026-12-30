package integrity

import (
	"encoding/hex"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/tableio"
)

// RestoreCandidate pairs a prospective catalog state with a local inventory confirmed against the original store.
type RestoreCandidate struct {
	// State replaces the explicit targets' heads, retaining current grants and owners. Scan mode drops target indexes.
	State catalog.CatalogState
	// Inventory is the exact attempt-scoped reference of InventoryBytes.
	Inventory model.ObjectRef
	// InventoryBytes are caller-owned objects.pb bytes, not a persisted object.
	InventoryBytes []byte
	// Before and After are caller-owned projections in admitted write-UUID order. Each target has the same
	// whole-catalog state and graph hashes as its peers on that side. These are not a validation receipt.
	Before, After []catalog.TableProjection
	// RequestDigest is recomputed from the frozen command and checked against the durable identity and intent.
	RequestDigest model.Digest
	// Base is the caller-owned snapshot reference compared to the durable intent before returning the candidate.
	Base *storage.SnapshotRef
}

// ReadbackCandidate authenticates the request principal and requires exactly one built metadata head per
// explicit target. Targets with current constraints or indexes are unsupported: local row checks alone do not
// rebuild enforcement state. Only after these checks does the admitting store verify the expected declarations
// and read the payloads. The caller must protect the originals and keep the local bytes unchanged throughout.
// Failure returns nil. Success does not rebase, recheck current grants, persist any state or permit publication.
func (b *RestoreBuild) ReadbackCandidate(ctx context.Context, cred auth.Credential, limit int) (*RestoreCandidate, error) {
	if err := b.proveCaller(ctx, cred); err != nil {
		return nil, err
	}
	w := b.writer
	state, err := (nativeHeads{w.plan.base.Snapshot, w.plan.execution.Sets.Writes, b.files}).candidate(ctx, true)
	if err != nil {
		return nil, err
	}
	return b.confirmCandidate(ctx, state, limit)
}

// confirmCandidate returns the derived state only after the admitting store confirms the entire file set.
func (b *RestoreBuild) confirmCandidate(ctx context.Context, state catalog.CatalogState, limit int) (*RestoreCandidate, error) {
	p := b.writer.plan
	byID := make(map[model.TableID]catalog.MetadataHead)
	for _, file := range b.files {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if file.Object.Role != catalog.RoleIcebergMetadata {
			continue
		}
		id, ok := p.execution.Bindings.Get(file.Table)
		if !ok {
			return nil, errors.ErrInvalidArgument(ctx, errors.New("restore metadata lacks a planning binding"))
		}
		byID[id] = catalog.MetadataHead{Table: file.Table, Head: file.Object.Ref}
	}
	writes := p.execution.Sets.Writes
	heads := make([]catalog.MetadataHead, 0, writes.Len())
	for _, id := range writes.All() {
		heads = append(heads, byID[id])
	}
	var before, after []catalog.TableProjection
	var err error
	if p.scanTarget.IsZero() {
		before, after, err = state.ProjectHeads(ctx, catalog.HeadEdits{Base: p.base.Snapshot, Heads: heads})
	} else {
		if len(heads) != 1 || writes.Get(0) != p.scanTarget {
			return nil, errors.ErrInvalidArgument(ctx, errors.New("scan restore differs from sole admitted target"))
		}
		var pre, post catalog.TableProjection
		pre, post, err = state.ProjectScanEdit(ctx, catalog.MetadataEdit{Base: p.base.Snapshot, Table: heads[0].Table, Head: heads[0].Head})
		before, after = []catalog.TableProjection{pre}, []catalog.TableProjection{post}
	}
	if err != nil {
		return nil, err
	}
	for i, id := range writes.All() {
		digest, ok := p.execution.Sets.Definitions.Get(id)
		if !ok || before[i].Graph != p.execution.ConstraintGraph || after[i].Graph != before[i].Graph || before[i].Table.TableUuid != id.String() ||
			after[i].Table.TableUuid != id.String() || before[i].Table.ConstraintsSha256 != hex.EncodeToString(digest[:]) || after[i].Table.ConstraintsSha256 != before[i].Table.ConstraintsSha256 {
			return nil, errors.ErrInvalidArgument(ctx, errors.New("restore projections differ from planned definitions"))
		}
	}
	plan := plannedWriter{p.store, p.request, p.base, p.execution}
	base, req, err := plan.basis(ctx, b.writer.identity, b.writer.pin.Registration)
	if err != nil {
		return nil, err
	}
	ref, raw, err := b.confirm(ctx, limit)
	if err != nil {
		return nil, err
	}
	return &RestoreCandidate{State: state, Inventory: ref, InventoryBytes: raw, Before: before, After: after, Base: base, RequestDigest: req}, nil
}

// RecheckCandidate recaptures each registered target's current parent and selected source under fresh cursor
// grants and the original build's input-byte bound. It checks final rows and reopens the original child files
// as a direct overwrite of that parent, comparing the decoded schema and complete row bag with the recaptured
// source. Only then does it confirm the stored output files. It accepts no previous candidate, public child
// map or replacement batch. Unlike [RestoreBuild.ReadbackCandidate], it can retain current constraints on same-schema
// targets after replaying them against the final selected targets and unchanged FK peers. Only [PlanScanRestore]
// permits an indexed target and requires dropping its descriptors in the same edit.
// Success is historical evidence, not a current grant to write, a receipt or a publication fence.
func (b *RestoreBuild) RecheckCandidate(ctx context.Context, read RestoreCheckArgs, limit int) (*RestoreCandidate, error) {
	if err := b.proveCaller(ctx, read.Credential); err != nil {
		return nil, err
	}
	if _, _, err := b.Inventory(ctx, limit); err != nil {
		return nil, err
	}
	w := b.writer
	for _, file := range b.files {
		if file.Object.Role != catalog.RoleIcebergMetadata {
			continue
		}
		tb, ok := w.plan.base.Snapshot.GetTables().Get(file.Table)
		if !ok {
			return nil, errors.ErrInvalidArgument(ctx, errors.New("restore head missing from registered base"))
		}
		if tb.GetIndexes().Len() != 0 && tb.GetID() != w.plan.scanTarget {
			return nil, errors.E(ctx, errors.CatRequest, errors.TypeUnsupportedOperation,
				errors.Join(errors.New("restore cannot rebuild indexes"), errors.ErrPermanent))
		}
	}
	c := restoreCaptures{store: w.plan.store, tables: read.Tables, room: b.inputBytes, pairs: make(map[model.TableID]restoreInputs)}
	if err := w.check(ctx, read, &c); err != nil {
		return nil, err
	}
	checked := make(map[model.TableID]model.ObjectKey, len(c.pairs))
	for id, pair := range c.pairs {
		if !pair.evolved {
			head := pair.current.Table.GetMetadata()
			checked[id] = model.NewObjectKey(head.Location, head.Digest)
		}
	}
	state, err := (nativeHeads{w.plan.base.Snapshot, w.plan.execution.Sets.Writes, b.files}).projectWithScan(ctx, true, checked, w.plan.scanTarget)
	if err != nil {
		return nil, err
	}
	children := make(map[model.TableID]tableio.FlatImageArgs, len(c.pairs))
	for _, f := range b.files {
		tb, ok := state.Tables.Get(f.Table)
		pair, found := c.pairs[tb.GetID()]
		if !ok || !found {
			return nil, errors.ErrInvalidArgument(ctx, errors.New("output table differs from recaptured restore targets"))
		}
		child := children[tb.GetID()]
		child.Scope, child.Table = pair.current.Scope, tb
		child.Objects = append(child.Objects, tableio.FlatImageObject{Object: f.Object, Bytes: f.Bytes})
		children[tb.GetID()] = child
	}
	for _, id := range w.plan.execution.Sets.Writes.All() {
		pair := c.pairs[id]
		if pair.evolved {
			if _, err := tableio.ReadEvolvedRestore(ctx, pair.current, pair.source, children[id]); err != nil {
				return nil, err
			}
			continue
		}
		child, err := tableio.ReadFlatRestore(ctx, pair.current, pair.source, children[id])
		if err != nil {
			return nil, err
		}
		if err := restoreIdentifiers(ctx, children[id].Table, child.Schema); err != nil {
			return nil, err
		}
	}
	return b.confirmCandidate(ctx, state, limit)
}

// restoreIdentifiers requires that no current PK or UNIQUE on the restored flat schema could supply native
// identifier fields. The flat codec accepts no identifier fields and cannot install a new identifier mapping.
// For a constrained table it requires a hydrated, bounded schema and reads requiredness without copying field messages.
func restoreIdentifiers(ctx context.Context, t model.ImTable, schema model.Schema) error {
	if t.GetConstraints().Len() == 0 {
		return ctx.Err()
	}
	fields, err := schema.MaterializedKinds(ctx)
	if err != nil {
		return err
	}
	for _, rule := range t.GetConstraints().All() {
		if err := ctx.Err(); err != nil {
			return err
		}
		w := rule.Wire()
		key := w.GetPrimaryKey()
		if key == nil {
			key = w.GetUnique()
		}
		if key == nil {
			continue
		}
		eligible := true
		for _, id := range key.FieldIds {
			field, ok := fields[id]
			if !ok {
				return errors.ErrInvalidArgument(ctx, errors.New("restore key field not in verified schema"))
			}
			eligible = eligible && field.Required
		}
		if eligible {
			return errors.E(ctx, errors.CatRequest, errors.TypeUnsupportedOperation,
				errors.Join(errors.New("restore would require a native identifier mapping"), errors.ErrPermanent))
		}
	}
	return ctx.Err()
}
