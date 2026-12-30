package catalog

import (
	"fmt"
	"slices"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
)

// tableStates is the validated state of every table of one logical catalog, keyed by table UUID, with the
// H_sem(constraint_set) digest of each table, and the catalog's whole H_sem(table_state) and H_sem(constraint_graph)
// digests.
type tableStates struct {
	tables      map[model.TableID]*storage.TableState
	constraints map[model.TableID]model.Digest
	state       model.Digest
	graph       model.Digest
}

// statesOf derives both publication projections in the same UUID order. It sorts only its owned table list;
// the graph reuses each table state's exact UUID and constraint-set digest text. Its failure is unclassified.
func statesOf(ctx context.Context, tables immutable.Map[model.TableName, model.ImTable]) (tableStates, error) {
	if err := ctx.Err(); err != nil {
		return tableStates{}, err
	}
	// TableStatePreimage contains one root plus one state and one metadata reference per table.
	if tables.Len() > (maxMessages-1)/2 {
		return tableStates{}, fmt.Errorf("table states exceed record message ceiling")
	}
	ts := tableStates{
		tables:      make(map[model.TableID]*storage.TableState, tables.Len()),
		constraints: make(map[model.TableID]model.Digest, tables.Len()),
	}
	state := &storage.TableStatePreimage{FormatVersion: recordFormat, Tables: make([]*storage.TableState, 0, tables.Len())}
	for _, t := range tables.All() {
		id := t.GetID()
		if _, ok := ts.tables[id]; ok {
			return tableStates{}, fmt.Errorf("table UUID %s names two tables", id)
		}
		st, constraints, err := tableState(ctx, &t)
		if err != nil {
			return tableStates{}, fmt.Errorf("table %s: %w", id, err)
		}
		ts.tables[id], ts.constraints[id] = st, constraints
		state.Tables = append(state.Tables, st)
	}
	slices.SortFunc(state.Tables, byTableUUID[*storage.TableState])
	var err error
	if ts.state, err = semanticDigest(ctx, kindTableState, state); err != nil {
		return tableStates{}, err
	}
	graph := &storage.ConstraintGraphPreimage{FormatVersion: recordFormat, Tables: make([]*storage.TableConstraintSet, len(state.Tables))}
	for i, st := range state.Tables {
		if i%cancelEvery == 0 && ctx.Err() != nil {
			return tableStates{}, ctx.Err()
		}
		graph.Tables[i] = &storage.TableConstraintSet{TableUuid: st.TableUuid, ConstraintSetSha256: st.ConstraintsSha256}
	}
	if ts.graph, err = semanticDigest(ctx, kindConstraintGraph, graph); err != nil {
		return tableStates{}, err
	}
	return ts, nil
}

// definitionDigest computes the semantic definition hash shared by table state and index manifest bindings.
func definitionDigest(ctx context.Context, id string, wire *pb.Constraint) (model.Digest, error) {
	pre := &storage.ConstraintDefinitionPreimage{
		FormatVersion: recordFormat, TableUuid: id, ConstraintId: wire.GetId(),
		Deferrable: wire.GetDeferrable(), InitiallyDeferred: wire.GetInitiallyDeferred(),
	}
	switch d := wire.GetDefinition().(type) {
	case *pb.Constraint_NotNull:
		pre.Definition = &storage.ConstraintDefinitionPreimage_NotNull{NotNull: d.NotNull}
	case *pb.Constraint_Check:
		pre.Definition = &storage.ConstraintDefinitionPreimage_Check{Check: d.Check}
	case *pb.Constraint_Unique:
		pre.Definition = &storage.ConstraintDefinitionPreimage_Unique{Unique: d.Unique}
	case *pb.Constraint_PrimaryKey:
		pre.Definition = &storage.ConstraintDefinitionPreimage_PrimaryKey{PrimaryKey: d.PrimaryKey}
	case *pb.Constraint_ForeignKey:
		pre.Definition = &storage.ConstraintDefinitionPreimage_ForeignKey{ForeignKey: d.ForeignKey}
	default:
		return model.Digest{}, fmt.Errorf("constraint %s has no definition", wire.GetId())
	}
	return semanticDigest(ctx, kindConstraintDefinition, pre)
}

// ConstraintSetDigest computes the publication-format constraint-set digest of one supplied table, including an
// empty set. The record codec's count and size ceilings still apply. It neither looks up the table nor authenticates
// the definitions; the caller must establish provenance.
func ConstraintSetDigest(ctx context.Context, t model.ImTable) (model.Digest, error) {
	if err := ctx.Err(); err != nil {
		return model.Digest{}, err
	}
	if t.GetID().IsZero() {
		return model.Digest{}, errors.ErrInvalidArgument(ctx, errors.New("constraint digest requires a table UUID"))
	}
	d, err := constraintSetDigest(ctx, &t)
	if err != nil {
		return model.Digest{}, codecError(ctx, errors.CatRequest, errors.TypeInvalidArgument, err)
	}
	return d, nil
}

// constraintSetDigest projects the stored definitions without display names and leaves classification to its caller.
func constraintSetDigest(ctx context.Context, t *model.ImTable) (model.Digest, error) {
	id := t.GetID().String()
	if t.GetConstraints().Len() > maxMessages {
		return model.Digest{}, fmt.Errorf("constraint count exceeds record ceiling")
	}
	set := &storage.ConstraintSetPreimage{FormatVersion: recordFormat, TableUuid: id}
	for _, c := range t.GetConstraints().All() {
		if err := ctx.Err(); err != nil {
			return model.Digest{}, err
		}
		wire := c.Wire()
		digest, err := definitionDigest(ctx, id, wire)
		if err != nil {
			return model.Digest{}, fmt.Errorf("constraint %s: %w", wire.GetId(), err)
		}
		set.Constraints = append(set.Constraints, &storage.ConstraintDigest{ConstraintId: wire.GetId(), DefinitionSha256: digestText(digest)})
	}
	return semanticDigest(ctx, kindConstraintSet, set)
}

// tableState derives one table's state: its metadata reference, the digest of its constraint set, whose definitions
// omit display names, and the digest of its index descriptors. It also returns the constraint set's digest.
func tableState(ctx context.Context, t *model.ImTable) (*storage.TableState, model.Digest, error) {
	constraints, err := constraintSetDigest(ctx, t)
	if err != nil {
		return nil, model.Digest{}, err
	}
	id := t.GetID().String()
	indexes := &storage.IndexDescriptorsPreimage{FormatVersion: recordFormat, TableUuid: id}
	for _, index := range t.GetIndexes().All() {
		indexes.Indexes = append(indexes.Indexes, &storage.IndexDescriptor{
			ConstraintId: index.ConstraintID, ManifestLocation: index.Manifest.Location, ManifestSha256: digestText(index.Manifest.Digest),
		})
	}
	descriptors, err := semanticDigest(ctx, kindIndexDescriptors, indexes)
	if err != nil {
		return nil, model.Digest{}, err
	}
	return &storage.TableState{
		TableUuid: id, Metadata: &storage.Ref{Location: t.GetMetadata().Location, Sha256: digestText(t.GetMetadata().Digest)},
		ConstraintsSha256: digestText(constraints), IndexDescriptorsSha256: digestText(descriptors),
	}, constraints, nil
}
