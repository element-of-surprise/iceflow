package catalog

import (
	"slices"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// TableProjection describes one existing table in the semantic projections used by catalog publication.
// Neither the table record nor the digests attest to provenance or validation.
type TableProjection struct {
	// State is H_sem(table_state) of all tables, not only Table.
	State model.Digest
	// Graph is H_sem(constraint_graph) of all tables.
	Graph model.Digest
	// Table is a caller-owned projection of the selected UUID, including metadata and enforcement digests.
	Table *storage.TableState
}

// MetadataEdit describes an expected metadata-only change to one existing table.
type MetadataEdit struct {
	// Base must be the caller's authenticated base snapshot. ProjectEdit does not authenticate it.
	Base model.ImCatalogSnapshot
	// Table names the existing table in Base.
	Table model.TableName
	// Head is the expected final metadata reference. Supply the original reference for a no-match.
	Head model.ObjectRef
}

// IndexEdit describes the one persisted descriptor an independently verified baseline should install or replace.
type IndexEdit struct {
	// Base is the caller-trusted catalog snapshot used for baseline replay.
	Base model.ImCatalogSnapshot
	// Table names the existing table whose constraint was replayed.
	Table model.TableName
	// Index supplies the constraint ID and exact manifest location and digest. Other fields are not persisted.
	Index model.IndexRef
}

// validate requires an existing target with the indexed key and a nonempty manifest location.
func (e IndexEdit) validate(ctx context.Context) error {
	t, ok := e.Base.GetTables().Get(e.Table)
	if ok && !t.GetID().IsZero() && e.Index.ConstraintID != "" && e.Index.Manifest.Location != "" {
		for _, c := range t.GetConstraints().All() {
			if err := ctx.Err(); err != nil {
				return contextError(ctx, err)
			}
			if c.ID() != e.Index.ConstraintID {
				continue
			}
			w := c.Wire()
			if w.GetPrimaryKey() != nil || w.GetUnique() != nil || w.GetForeignKey() != nil {
				return nil
			}
		}
	}
	return candidateInvalid(ctx, "index edit requires an existing table key and manifest")
}

// ProjectIndexEdit compares the entire persisted candidate with Base after installing only Index. The table head,
// sibling descriptors, grants, ownership and all peers must remain unchanged. Replacing a descriptor requires
// a new manifest location: neither a no-op nor different bytes at the same immutable name is a rebuild.
// The returned projections bind the before and after table and whole-catalog digests; both are zero on failure.
// This local comparison does not authenticate the base, verify the manifest or grant publication authority.
func (c CatalogState) ProjectIndexEdit(ctx context.Context, e IndexEdit) (TableProjection, TableProjection, error) {
	return c.projectIndexes(ctx, RebuiltHead{MetadataEdit{Base: e.Base, Table: e.Table}, []model.IndexRef{e.Index}}, false)
}

// ProjectIndexedHead checks one native rewrite and one complete rebuilt descriptor in the same persisted catalog
// edit. The base may have no indexes or only this key's descriptor: an unchanged sibling would still reference
// the old head. The replacement head must have a new location. All other persisted fields must remain unchanged.
// As with [CatalogState.ProjectIndexEdit], this checks neither the native contents nor permission to publish.
func (c CatalogState) ProjectIndexedHead(ctx context.Context, e IndexEdit, head model.ObjectRef) (TableProjection, TableProjection, error) {
	return c.ProjectRebuiltHead(ctx, RebuiltHead{MetadataEdit{e.Base, e.Table, head}, []model.IndexRef{e.Index}})
}

// RebuiltHead describes a single native head substitution and every expected descriptor on the replacement.
type RebuiltHead struct {
	// Edit identifies the caller-trusted base, target and new metadata.
	Edit MetadataEdit
	// Indexes lists the final descriptors in increasing constraint ID order. The caller retains the slice.
	Indexes []model.IndexRef
}

// maxRebuiltIndexes bounds the distinct keys in one same-table rewrite's projections and inventory.
const maxRebuiltIndexes = 64

// ProjectRebuiltHead compares the candidate against one new metadata head and one to 64 rebuilt descriptors.
// The caller supplies refs in strictly increasing constraint ID order, covering every old descriptor. Additional
// existing keys may be indexed. Manifest names must be distinct and fresh relative to the old target manifests
// and both heads. No other persisted change is permitted. It reads no files and does not establish that the
// supplied manifests describe the new rows. Both projections are zero on failure.
func (c CatalogState) ProjectRebuiltHead(ctx context.Context, e RebuiltHead) (TableProjection, TableProjection, error) {
	return c.projectIndexes(ctx, e, true)
}

// projectIndexes compares a single descriptor edit or a whole target descriptor set with a replacement head.
func (c CatalogState) projectIndexes(ctx context.Context, edit RebuiltHead, rebuild bool) (TableProjection, TableProjection, error) {
	e, refs := edit.Edit, edit.Indexes
	if err := ctx.Err(); err != nil {
		return TableProjection{}, TableProjection{}, contextError(ctx, err)
	}
	if len(refs) == 0 || len(refs) > maxRebuiltIndexes {
		return TableProjection{}, TableProjection{}, candidateInvalid(ctx, "expected one to 64 index descriptors")
	}
	for i, ref := range refs {
		if i > 0 && refs[i-1].ConstraintID >= ref.ConstraintID {
			return TableProjection{}, TableProjection{}, candidateInvalid(ctx, "unordered or duplicate rebuilt constraint")
		}
		if err := (IndexEdit{e.Base, e.Table, ref}).validate(ctx); err != nil {
			return TableProjection{}, TableProjection{}, err
		}
	}
	tables := e.Base.GetTables()
	if tables.Len() > maxMessages || tables.Len() != c.Tables.Len() {
		return TableProjection{}, TableProjection{}, candidateInvalid(ctx, "index edit requires unchanged table count")
	}
	expected, err := imageOf(ctx, tables, e.Base.GetCreateGrants())
	if err != nil {
		return TableProjection{}, TableProjection{}, codecError(ctx, errors.CatStorage, errors.TypeCorruptMetadata, err)
	}
	t := expected.tables[e.Table]
	if rebuild {
		if e.Head.Location == "" || e.Head.Location == t.MetadataLocation || len(t.ConstraintIndexes) > len(refs) {
			return TableProjection{}, TableProjection{}, candidateInvalid(ctx, "indexed rewrite requires a new head and complete index coverage")
		}
		names := map[string]bool{t.MetadataLocation: true, e.Head.Location: true}
		for _, old := range t.ConstraintIndexes {
			if old.ManifestLocation == e.Head.Location {
				return TableProjection{}, TableProjection{}, candidateInvalid(ctx, "new head aliases an old index manifest")
			}
			names[old.ManifestLocation] = true
		}
		old := t.ConstraintIndexes
		t.ConstraintIndexes = nil
		for _, ref := range refs {
			if names[ref.Manifest.Location] {
				return TableProjection{}, TableProjection{}, candidateInvalid(ctx, "rebuilt index requires a fresh distinct manifest")
			}
			names[ref.Manifest.Location] = true
			if len(old) > 0 && old[0].ConstraintId == ref.ConstraintID {
				old = old[1:]
			}
			t.ConstraintIndexes = append(t.ConstraintIndexes, indexDescriptor(ref))
		}
		if len(old) != 0 {
			return TableProjection{}, TableProjection{}, candidateInvalid(ctx, "missing rebuilt descriptor for old index")
		}
		t.MetadataLocation, t.MetadataSha256 = e.Head.Location, digestText(e.Head.Digest)
	} else {
		d := indexDescriptor(refs[0])
		at, found := slices.BinarySearchFunc(t.ConstraintIndexes, d, compareIndexes)
		if found {
			if t.ConstraintIndexes[at].ManifestLocation == d.ManifestLocation {
				return TableProjection{}, TableProjection{}, candidateInvalid(ctx, "index replacement requires a new manifest location")
			}
			t.ConstraintIndexes[at] = d
		} else {
			t.ConstraintIndexes = slices.Insert(t.ConstraintIndexes, at, d)
		}
	}
	tb, _ := tables.Get(e.Table)
	before, after, err := c.projectExpected(ctx, expectedEdit{e.Base, expected, []model.TableID{tb.GetID()}})
	if err != nil {
		return TableProjection{}, TableProjection{}, err
	}
	return before[0], after[0], nil
}

// indexDescriptor projects the persisted fields of one caller-supplied manifest reference.
func indexDescriptor(ref model.IndexRef) *storage.IndexDescriptor {
	return &storage.IndexDescriptor{ConstraintId: ref.ConstraintID, ManifestLocation: ref.Manifest.Location,
		ManifestSha256: digestText(ref.Manifest.Digest)}
}

// ProjectEdit checks that the candidate's persisted catalog fields equal the base with only the specified
// metadata substitution. It then projects the base and candidate through publication's semantic hashes.
// It reads no storage and checks neither runtime-only fields (including reference sizes) nor native data,
// request semantics, freshness or authority. Failure returns two zero projections.
func (c CatalogState) ProjectEdit(ctx context.Context, e MetadataEdit) (TableProjection, TableProjection, error) {
	return c.projectEdit(ctx, e, false)
}

// ProjectScanEdit requires one indexed base table to receive a different metadata reference and lose all its index
// descriptors. Every other persisted field, including constraints and other tables' indexes, must remain unchanged.
// Like [CatalogState.ProjectEdit], it authenticates neither the inputs nor the completeness of the writer's scan.
func (c CatalogState) ProjectScanEdit(ctx context.Context, e MetadataEdit) (TableProjection, TableProjection, error) {
	return c.projectEdit(ctx, e, true)
}

// projectEdit projects the single edit with the specified descriptor policy.
func (c CatalogState) projectEdit(ctx context.Context, e MetadataEdit, drop bool) (TableProjection, TableProjection, error) {
	before, after, err := c.projectHeads(ctx, HeadEdits{e.Base, []MetadataHead{{e.Table, e.Head}}}, drop)
	if err != nil {
		return TableProjection{}, TableProjection{}, err
	}
	return before[0], after[0], nil
}

// MetadataHead names an existing table and its independently expected final metadata reference.
type MetadataHead struct {
	// Table names the target in the common base.
	Table model.TableName
	// Head supplies the expected final location and digest, not a byte-size commitment.
	Head model.ObjectRef
}

// HeadEdits describes one joint set of existing-table metadata substitutions.
type HeadEdits struct {
	// Base is the caller-trusted common catalog snapshot.
	Base model.ImCatalogSnapshot
	// Heads supplies all expected changes. Its order selects the returned order, not an edit sequence.
	Heads []MetadataHead
}

// validate bounds the inventory and requires the candidate to retain the whole base table count.
func (e HeadEdits) validate(ctx context.Context, count int) error {
	n := e.Base.GetTables().Len()
	if len(e.Heads) == 0 || len(e.Heads) > n || n > maxMessages || count != n {
		return errors.ErrInvalidArgument(ctx, errors.New("metadata edits require existing targets and unchanged table count"))
	}
	return nil
}

// ProjectHeads checks all expected metadata substitutions together on one caller-trusted base. No other persisted
// field may change. It returns caller-owned before and after projections in input order, each carrying the same
// respective whole-catalog hashes, not hashes of intermediate single edits. Empty input, repeated or absent
// targets, and a mismatched candidate are refused. Failure returns two nil slices. It performs no storage I/O
// and verifies neither native contents nor authority. The caller must not change heads during the call.
func (c CatalogState) ProjectHeads(ctx context.Context, e HeadEdits) ([]TableProjection, []TableProjection, error) {
	return c.projectHeads(ctx, e, false)
}

// ProjectScanPair checks two existing writers together. At least one must have indexes at the base.
// Each changed head must lose all its descriptors; each unchanged head must retain all of them. As with
// [CatalogState.ProjectHeads], success compares complete persisted states but proves no scan or authority.
func (c CatalogState) ProjectScanPair(ctx context.Context, e HeadEdits) ([]TableProjection, []TableProjection, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, contextError(ctx, err)
	}
	if len(e.Heads) != 2 {
		return nil, nil, errors.ErrInvalidArgument(ctx, errors.New("paired scan edit requires exactly two heads"))
	}
	return c.projectHeads(ctx, e, true)
}

// projectHeads compares complete persisted images under the selected metadata-only or scan descriptor policy.
func (c CatalogState) projectHeads(ctx context.Context, e HeadEdits, drop bool) ([]TableProjection, []TableProjection, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, contextError(ctx, err)
	}
	if err := e.validate(ctx, c.Tables.Len()); err != nil {
		return nil, nil, err
	}
	base, heads := e.Base, e.Heads
	tables := base.GetTables()
	ids := make([]model.TableID, len(heads))
	seen := make(map[model.TableID]bool, len(heads))
	for i, h := range heads {
		if err := ctx.Err(); err != nil {
			return nil, nil, contextError(ctx, err)
		}
		tb, ok := tables.Get(h.Table)
		id := tb.GetID()
		if !ok || id.IsZero() || seen[id] || h.Head.Location == "" {
			return nil, nil, errors.ErrInvalidArgument(ctx, errors.New("metadata edits require distinct existing targets and heads"))
		}
		ids[i], seen[id] = id, true
	}
	expected, err := imageOf(ctx, tables, base.GetCreateGrants())
	if err != nil {
		return nil, nil, codecError(ctx, errors.CatStorage, errors.TypeCorruptMetadata, err)
	}
	indexed := false
	for _, h := range heads {
		t := expected.tables[h.Table]
		if drop {
			changed := t.MetadataLocation != h.Head.Location || t.MetadataSha256 != digestText(h.Head.Digest)
			indexed = indexed || len(t.ConstraintIndexes) != 0
			if len(heads) == 1 && (!indexed || !changed) {
				return nil, nil, candidateInvalid(ctx, "scan edit requires a replacement head on a single indexed table")
			}
			if changed {
				t.ConstraintIndexes = nil
			}
		}
		t.MetadataLocation, t.MetadataSha256 = h.Head.Location, digestText(h.Head.Digest)
	}
	if drop && !indexed {
		return nil, nil, candidateInvalid(ctx, "scan edit requires an indexed base target")
	}
	return c.projectExpected(ctx, expectedEdit{base, expected, ids})
}

// expectedEdit pairs the original catalog with its independently constructed expected persisted image.
type expectedEdit struct {
	base  model.ImCatalogSnapshot
	image image
	ids   []model.TableID
}

// projectExpected checks the full persisted candidate and derives projections from the original base and candidate.
func (c CatalogState) projectExpected(ctx context.Context, e expectedEdit) ([]TableProjection, []TableProjection, error) {
	base, expected, ids := e.base, e.image, e.ids
	if c.Generation != base.GetGeneration() || !sameRef(c.GenerationProof, base.GetGenerationProof()) {
		return nil, nil, candidateInvalid(ctx, "catalog edit changes the base generation or generation proof")
	}
	got, err := imageOf(ctx, c.Tables, c.CreateGrants)
	if err != nil {
		return nil, nil, codecError(ctx, errors.CatRequest, errors.TypeInvalidArgument, err)
	}
	if err := expect(ctx, "the expected table head and index descriptors", expected, got); err != nil {
		return nil, nil, err
	}
	before, err := statesOf(ctx, base.GetTables())
	if err != nil {
		return nil, nil, codecError(ctx, errors.CatStorage, errors.TypeCorruptMetadata, err)
	}
	after, err := statesOf(ctx, c.Tables)
	if err != nil {
		return nil, nil, codecError(ctx, errors.CatRequest, errors.TypeInvalidArgument, err)
	}
	pre, post := make([]TableProjection, len(ids)), make([]TableProjection, len(ids))
	for i, id := range ids {
		pre[i] = TableProjection{before.state, before.graph, before.tables[id]}
		post[i] = TableProjection{after.state, after.graph, after.tables[id]}
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, contextError(ctx, err)
	}
	return pre, post, nil
}
