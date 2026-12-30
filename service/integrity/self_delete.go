package integrity

import (
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/gostdlib/db/sqldb"
)

// maxCascadeRules bounds independent native scans per materialized selection.
const maxCascadeRules = 64

// SelfCascadeInput describes a read-only selection through explicitly named self-referencing delete cascades.
type SelfCascadeInput struct {
	// Database is a caller-owned isolated DuckDB with external access disabled and native resource limits.
	Database *sqldb.DB
	// Compiler resolves the self-FK and binds the numbered pre-operation relation.
	Compiler *compile.Compiler
	// Key selects the stored constraint on Table.
	Key model.ConstraintKey
	// Additional selects other stored self-FKs over the very same Before image. The primary key and additional
	// keys must be distinct. At most 64 total rules are supported. The slice must not change during the call.
	Additional []model.ConstraintKey
	// Table supplies the schema, FK and referenced key from the caller's trusted overlay.
	Table model.ImTable
	// Before is the complete, authorized pre-operation relation, kept protected by the caller.
	Before model.Batch
	// Direct marks initially deleted rows in Before's exact order. It must not be nil or change during the call.
	Direct []bool
	// Edges bounds the sum of all selected rules' matching pairs, even unreachable pairs or pairs common to
	// different rules. After it is spent, a later rule must still prove that it has no matches.
	Edges int
	// Rows bounds distinct directly and transitively selected rows.
	Rows int
	// Work bounds direct selections plus every outgoing edge occurrence of reached rows.
	Work int
	// Depth bounds shortest distance from a direct selection, which is at depth zero.
	Depth int
}

// validate refuses incomplete native dependencies, invalid bounds or an incomplete direct selection before I/O.
func (a SelfCascadeInput) validate(ctx context.Context) error {
	if a.Database == nil || a.Compiler == nil || a.Edges <= 0 || a.Rows <= 0 || a.Work <= 0 || a.Depth < 0 {
		return errors.ErrInvalidArgument(ctx, errors.New("self cascade selection requires native resources and valid bounds"))
	}
	if a.Direct == nil || len(a.Direct) != a.Before.NumRows() {
		return errors.ErrInvalidArgument(ctx, errors.New("self cascade requires an explicit selection per row"))
	}
	if len(a.Additional) >= maxCascadeRules {
		return deleteLimit(ctx)
	}
	seen := map[model.ConstraintKey]struct{}{a.Key: {}}
	for _, key := range a.Additional {
		if _, ok := seen[key]; ok {
			return errors.ErrInvalidArgument(ctx, errors.New("duplicate self cascade rule"))
		}
		seen[key] = struct{}{}
	}
	return nil
}

// SelfCascadeDeletes returns a fresh mask in Before's row order, including every direct selection and its
// descendants under the supplied rules together, not a union of independently computed masks. It does not
// discover omitted rules or establish the complete effects of a database operation. Every requested edge scan
// and its cleanup must succeed even for an empty selection. The first failing scan wins; a budget refusal
// can precede a later binding error. Each rule may require a full join; only native resource limits bound
// that work. An exhausted
// bound is permanent ResourceExhausted; invalid inputs are InvalidArgument. Binding, action and native errors
// propagate. Every failure returns nil, never a partial mask. This in-memory helper neither authenticates
// the overlay nor discovers other dependencies, checks RESTRICT or final constraints, executes or permits a delete.
func SelfCascadeDeletes(ctx context.Context, a SelfCascadeInput) ([]bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := a.validate(ctx); err != nil {
		return nil, err
	}
	id := a.Table.GetID()
	rules := []DeleteLink{{Key: a.Key, Parent: id}}
	for _, key := range a.Additional {
		rules = append(rules, DeleteLink{Key: key, Parent: id})
	}
	input := DeleteImagesInput{Database: a.Database, Compiler: a.Compiler, Images: map[model.TableID]DeleteImage{id: {Table: a.Table, Before: a.Before, Direct: a.Direct}},
		Rules: rules, Rows: a.Rows, Work: a.Work, Edges: a.Edges, Depth: a.Depth}
	masks, err := input.selectMasks(ctx)
	if err != nil {
		return nil, err
	}
	return masks[id], nil
}
