package catalog

import (
	"fmt"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
)

// DefinitionBindings describes committed constraint definitions, not table contents, grants or ownership.
type DefinitionBindings struct {
	// Record is the digest of the authenticated snapshot record from which all bindings were computed.
	Record model.Digest
	// Graph covers every table in the selected snapshot, including tables not requested in Sets.
	Graph model.Digest
	// Sets contains the semantic constraint-set digest for exactly each requested table UUID.
	Sets immutable.Map[model.TableID, model.Digest]
}

// BindDefinitions resolves snapshot through authenticated committed ancestry and hashes its stored definitions with
// the same semantic projections used for publication. Supply 1 to 100,000 distinct, nonzero IDs in ascending UUID
// order, without modifying them during the call. Failure returns no bindings. The caller must determine which tables
// are needed: these hashes neither prove dependency coverage nor apply prospective definition changes. As with
// [Store.At], observing the head may advance local history frontiers; the ID limit does not bound ancestry hops.
// A closed Store refuses admission; once admitted, an ended context takes precedence over selection validation.
// This reads catalog metadata only; it does not pin the snapshot, check grants, validate rows or admit a write.
func (s *Store) BindDefinitions(ctx context.Context, snapshot model.SnapshotID, ids []model.TableID) (DefinitionBindings, error) {
	if err := s.begin(ctx); err != nil {
		return DefinitionBindings{}, err
	}
	defer s.end()
	if err := ctx.Err(); err != nil {
		return DefinitionBindings{}, contextError(ctx, err)
	}
	if len(ids) == 0 || len(ids) > maxMessages {
		return DefinitionBindings{}, errors.ErrInvalidArgument(ctx, errors.New("invalid number of constraint binding tables"))
	}
	for i, id := range ids {
		if err := ctx.Err(); err != nil {
			return DefinitionBindings{}, contextError(ctx, err)
		}
		if id.IsZero() || i > 0 && ids[i-1].Compare(id) >= 0 {
			return DefinitionBindings{}, errors.ErrInvalidArgument(ctx, errors.New("constraint binding tables must be distinct sorted UUIDs"))
		}
	}
	base, record, err := s.at(ctx, snapshot)
	if err != nil {
		return DefinitionBindings{}, err
	}
	states, err := statesOf(ctx, base.GetTables())
	if err != nil {
		return DefinitionBindings{}, codecError(ctx, errors.CatStorage, errors.TypeCorruptMetadata, err)
	}
	sets := make(map[model.TableID]model.Digest, len(ids))
	for _, id := range ids {
		digest, ok := states.constraints[id]
		if !ok {
			return DefinitionBindings{}, errors.ErrInvalidArgument(ctx, fmt.Errorf("constraint binding table %s absent from snapshot", id))
		}
		sets[id] = digest
	}
	if err := ctx.Err(); err != nil {
		return DefinitionBindings{}, contextError(ctx, err)
	}
	return DefinitionBindings{Record: record, Graph: states.graph, Sets: immutable.NewMap(sets)}, nil
}
