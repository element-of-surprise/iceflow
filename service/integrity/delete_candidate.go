package integrity

import (
	"slices"

	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
)

// DeleteCandidate pairs a prospective catalog state with the local inventory of the payloads observed for it.
// Neither the state nor the inventory has been persisted by ReadbackCandidate.
type DeleteCandidate struct {
	// State preserves the planning snapshot except for the verified metadata references of changed tables.
	State catalog.CatalogState
	// Inventory is the exact reference of InventoryBytes in the admitted attempt namespace.
	Inventory model.ObjectRef
	// InventoryBytes are the caller-owned objects.pb bytes, not a durable object.
	InventoryBytes []byte
}

// ReadbackCandidate derives a prospective state from the writer-bound build's retained plan and descriptors.
// It refuses a changed table with any declared constraint or index rather than copying potentially stale
// enforcement state. The original Store must remain open and checks the inventory against its recorded execution
// and upload intents before reading the native bytes with its own configured Blob client. The caller must keep
// the files protected. Success matches every listed file, not any unlisted upload intent.
// Any error returns nil. It neither rebases nor rechecks authorization, current dependencies or attempt lifetime,
// and produces no validation receipt or permission to publish.
func (b *DeleteBuild) ReadbackCandidate(ctx context.Context, limit int) (*DeleteCandidate, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if b == nil || b.readback == nil {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("DELETE candidate requires a writer-bound build"))
	}
	state, err := b.readback.candidate(ctx)
	if err != nil {
		return nil, err
	}
	return b.readback.confirmCandidate(ctx, state, limit)
}

// confirmCandidate pairs the privately derived state with this build's confirmed inventory or returns neither.
func (r *buildReadback) confirmCandidate(ctx context.Context, state catalog.CatalogState, limit int) (*DeleteCandidate, error) {
	ref, raw, err := r.plan.store.ConfirmIcebergInventory(ctx, catalog.IcebergConfirmArgs{Registration: r.pin.Registration, Files: r.files, Limit: limit})
	if err != nil {
		return nil, err
	}
	return &DeleteCandidate{State: state, Inventory: ref, InventoryBytes: raw}, nil
}

// candidate replaces only metadata of the exact admitted writers that have verified child metadata.
func (r *buildReadback) candidate(ctx context.Context) (catalog.CatalogState, error) {
	return (nativeHeads{r.plan.base.Snapshot, r.plan.execution.Sets.Writes, r.files}).candidate(ctx, false)
}

// nativeHeads selects only built metadata references; all other table state comes from the planning base.
type nativeHeads struct {
	base   model.ImCatalogSnapshot
	writes immutable.Slice[model.TableID]
	files  []catalog.IcebergOutputFile
}

// candidate refuses targets with enforcement state and, for restore, requires a new head for every target.
func (h nativeHeads) candidate(ctx context.Context, all bool) (catalog.CatalogState, error) {
	return h.checkedCandidate(ctx, all, nil)
}

// checkedCandidate allows retaining stored constraints only for the exact target of a locally checked row
// preview on this same base. The caller must independently verify its native child against the preview before
// using the projection. No preview permits retaining an index, validating another table or bypassing graph checks.
func (h nativeHeads) checkedCandidate(ctx context.Context, all bool, rows *rowObservation) (catalog.CatalogState, error) {
	var checked map[model.TableID]model.ObjectKey
	if rows != nil && rows.image.checkedStore != nil && rows.image.snapshot == h.base.GetID() {
		t := rows.image.table
		if original, ok := h.base.GetTables().Get(t.GetName()); ok && original.GetMetadata() == t.GetMetadata() {
			checked = map[model.TableID]model.ObjectKey{t.GetID(): model.NewObjectKey(t.GetMetadata().Location, t.GetMetadata().Digest)}
		}
	}
	if rows != nil && rows.dropIndexes {
		return h.projectWithScan(ctx, all, checked, rows.image.table.GetID())
	}
	return h.project(ctx, all, checked)
}

// project substitutes built heads, retaining constraints only on exact base heads whose row obligations the
// caller independently replayed. It never allows an index on a changed table or validates native output rows.
func (h nativeHeads) project(ctx context.Context, all bool, checked map[model.TableID]model.ObjectKey) (catalog.CatalogState, error) {
	return h.projectWithScan(ctx, all, checked)
}

// checkedHeads identifies the exact base metadata at which each target's rows were replayed.
type checkedHeads map[model.TableID]model.ObjectKey

// projectWithScan permits descriptor removal only for a specified replayed target with replacement metadata.
func (h nativeHeads) projectWithScan(ctx context.Context, all bool, checked checkedHeads, scan ...model.TableID) (catalog.CatalogState, error) {
	base := h.base
	tables := base.GetTables()
	state := catalog.CatalogState{Tables: tables, CreateGrants: base.GetCreateGrants(), Generation: base.GetGeneration(),
		GenerationProof: base.GetGenerationProof()}
	if !all && len(h.files) == 0 {
		return state, nil
	}
	ids := h.writes
	writes := make(map[model.TableID]bool, ids.Len())
	for _, id := range ids.All() {
		writes[id] = true
	}
	replacements := make(map[model.TableName]model.ImTable)
	for _, file := range h.files {
		if err := ctx.Err(); err != nil {
			return catalog.CatalogState{}, err
		}
		if file.Object.Role != catalog.RoleIcebergMetadata {
			continue
		}
		tb, ok := tables.Get(file.Table)
		if !ok || !writes[tb.GetID()] {
			return catalog.CatalogState{}, errors.E(ctx, errors.CatInternal, errors.TypeInternal, errors.New("verified replacement is not an admitted writer"))
		}
		key, replayed := checked[tb.GetID()]
		m := tb.GetMetadata()
		verified := replayed && key == model.NewObjectKey(m.Location, m.Digest)
		drop := slices.Contains(scan, tb.GetID())
		if tb.GetIndexes().Len() != 0 && (!verified || !drop) || tb.GetConstraints().Len() != 0 && !verified {
			return catalog.CatalogState{}, errors.E(ctx, errors.CatRequest, errors.TypeUnsupportedOperation,
				errors.Join(errors.New("changed table requires constraint or index validation"), errors.ErrPermanent))
		}
		if drop {
			tb = tb.SetIndexes(immutable.Slice[model.IndexRef]{})
		}
		replacements[file.Table] = tb.SetMetadata(file.Object.Ref)
		delete(writes, tb.GetID())
	}
	if all && (len(writes) != 0 || len(replacements) == 0) {
		return catalog.CatalogState{}, errors.E(ctx, errors.CatInternal, errors.TypeInternal, errors.New("missing verified restore target metadata"))
	}
	next := make(map[model.TableName]model.ImTable, tables.Len())
	for name, tb := range tables.All() {
		if err := ctx.Err(); err != nil {
			return catalog.CatalogState{}, err
		}
		if replacement, ok := replacements[name]; ok {
			tb = replacement
		}
		next[name] = tb
	}
	state.Tables = immutable.NewMap(next)
	return state, nil
}
