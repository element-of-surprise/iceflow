package integrity

import (
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/gostdlib/db/sqldb"
)

// DeleteRelation supplies the caller-protected complete pre-operation image, not its constraint definitions.
type DeleteRelation struct {
	// Schema is hydrated by the caller from the pinned table's exact metadata.
	Schema model.Schema
	// Before supplies every row, in the caller's stable order; even an empty table requires a typed batch.
	Before model.Batch
}

// DeleteSelectionLimits bounds the in-memory inventory and materialized traversal, not native join work or bytes.
type DeleteSelectionLimits struct {
	// Tables and Definitions count the entire input catalog, not just participating tables and rules.
	Tables, Definitions int
	// Participants bounds distinct participating tables, including check-only reads.
	Participants int
	// TableDepth bounds shortest cascade distance at the table level.
	TableDepth int
	// InputRows bounds all positions in participating relations, including check-only tables.
	InputRows int
	// Rows, Edges and Work bound the distinct selected rows, all cascade pairs and traversal work respectively.
	Rows, Edges, Work int
	// RowDepth bounds shortest cascade distance from a directly selected row.
	RowDepth int
}

// SnapshotDeleteInput selects one existing table for a delete-only analysis with unchanged catalog definitions.
type SnapshotDeleteInput struct {
	// Snapshot must be validated, authenticated and kept pinned by the caller throughout the analysis.
	Snapshot model.ImCatalogSnapshot
	// Target is the sole directly modified table.
	Target model.TableID
	// Direct explicitly marks the target's directly selected rows; it cannot mark any other table.
	Direct []bool
	// Relations must cover exactly the discovered tables. Inputs must remain unchanged during the call.
	Relations map[model.TableID]DeleteRelation
	// Database is a caller-owned isolated DuckDB with native resource limits and external access disabled.
	Database *sqldb.DB
	// Compiler binds stored cascade rules from Snapshot, never caller-supplied definitions.
	Compiler *compile.Compiler
	// Limits are the independent discovery and row-selection bounds.
	Limits DeleteSelectionLimits
}

// DeleteRule identifies an inbound FK whose check obligations have not been discharged by selection.
type DeleteRule struct {
	// Key selects the child table and stored FK.
	Key model.ConstraintKey
	// Parent identifies the referenced table.
	Parent model.TableID
	// Action is the stored ON DELETE action, not the constraint's check time.
	Action pb.ReferenceAction
}

// DeleteSelection contains one caller-owned selection and its still-unchecked inbound FK rules.
type DeleteSelection struct {
	// Masks contains a fresh mask per participating table, all false on check-only tables.
	Masks map[model.TableID][]bool
	// Rules includes every discovered inbound FK in constraint UUID order, including RESTRICT and NO ACTION;
	// it is nil when there are no inbound FKs.
	Rules []DeleteRule
}

// SelectSnapshotDeletes discovers the inbound rules, scans the CASCADE pairs and computes the completed delete masks
// for one operation. Only the target may supply direct marks. No caller-supplied rule list can omit an inbound FK.
// Up to 64 cascade rules are supported. Invalid input or an exhausted bound returns no selection; binding, native
// and cancellation errors propagate. The caller establishes snapshot, schema and row provenance and completeness.
// Any relation not scanned by a CASCADE, including a target with none, is not checked against its batch schema.
// A supplied schema must nevertheless agree with any hydration already in the snapshot. It performs no survivor or RESTRICT checks,
// authorizes no table access, produces no effective-set or validation receipt and changes no rows.
func SelectSnapshotDeletes(ctx context.Context, a SnapshotDeleteInput) (*DeleteSelection, error) {
	p, err := a.prepare(ctx, false)
	if err != nil {
		return nil, err
	}
	return p.selectRows(ctx)
}

// preparedDelete retains the complete trusted-definition inventory for one synchronous analysis before any row I/O.
type preparedDelete struct {
	in     DeleteImagesInput
	tables map[model.TableID]model.ImTable
	before map[model.TableID]DeleteRelation
	rules  []DeleteRule
}

// validateRows checks the native resources and row traversal bounds independent of input images.
func (a SnapshotDeleteInput) validateRows(ctx context.Context) error {
	l := a.Limits
	if a.Database == nil || a.Compiler == nil || l.InputRows <= 0 || l.Rows <= 0 || l.Edges <= 0 || l.Work <= 0 || l.RowDepth < 0 {
		return errors.ErrInvalidArgument(ctx, errors.New("delete selection requires native resources and valid row limits"))
	}
	return nil
}

// prepare validates coverage, reconciles hydration and binds the rule inventory without scanning. A request-driven
// caller must omit Direct and install the verified predicate result before calling selectRows.
func (a SnapshotDeleteInput) prepare(ctx context.Context, fromRequest bool) (*preparedDelete, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := a.validateRows(ctx); err != nil {
		return nil, err
	}
	l := a.Limits
	scope, err := discoverDelete(ctx, a.Snapshot, a.Target, l.discovery())
	if err != nil {
		return nil, err
	}
	if fromRequest && a.Direct != nil {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("request-derived delete selection cannot take a direct mask"))
	}
	if len(a.Relations) != len(scope.reads) ||
		!fromRequest && (a.Direct == nil || len(a.Direct) != a.Relations[a.Target].Before.NumRows()) {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("delete selection needs complete role coverage and a target mask"))
	}
	room := l.InputRows
	for id := range scope.reads {
		r := a.Relations[id]
		if r.Schema == (model.Schema{}) || r.Before == (model.Batch{}) {
			return nil, errors.ErrInvalidArgument(ctx, errors.New("delete selection lacks a typed participating image"))
		}
		if room >= 0 {
			room -= r.Before.NumRows()
		}
	}
	if room < 0 {
		return nil, deleteLimit(ctx)
	}
	in := DeleteImagesInput{Database: a.Database, Compiler: a.Compiler, Images: make(map[model.TableID]DeleteImage),
		InputRows: l.InputRows, Rows: l.Rows, Edges: l.Edges, Work: l.Work, Depth: l.RowDepth}
	tables := make(map[model.TableID]model.ImTable, len(scope.reads))
	before := make(map[model.TableID]DeleteRelation, len(scope.reads))
	for _, tb := range a.Snapshot.GetTables().All() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		id := tb.GetID()
		if !scope.reads[id] {
			continue
		}
		r := a.Relations[id]
		if existing := tb.GetSchema(); existing != (model.Schema{}) && !existing.Equal(r.Schema) {
			return nil, errors.ErrInvalidArgument(ctx, errors.New("delete relation hydration contradicts snapshot"))
		}
		tb = tb.SetSchema(r.Schema)
		tables[id] = tb
		before[id] = r
		if !scope.writes[id] {
			continue
		}
		direct := a.Direct
		if id != a.Target {
			direct = make([]bool, r.Before.NumRows())
		}
		in.Images[id] = DeleteImage{tb, r.Before, direct}
	}
	for _, r := range scope.rules {
		if r.Action == pb.ReferenceAction_REFERENCE_ACTION_CASCADE {
			if len(in.Rules) == maxCascadeRules {
				return nil, deleteLimit(ctx)
			}
			in.Rules = append(in.Rules, DeleteLink{r.Key, r.Parent})
		}
	}
	return &preparedDelete{in, tables, before, scope.rules}, nil
}

// selectRows runs only this prepared inventory's cascades and includes all-false masks for its check-only inputs.
func (p *preparedDelete) selectRows(ctx context.Context) (*DeleteSelection, error) {
	masks, err := p.in.selectMasks(ctx)
	if err != nil {
		return nil, err
	}
	for id := range p.tables {
		if _, ok := masks[id]; !ok {
			masks[id] = make([]bool, p.before[id].Before.NumRows())
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &DeleteSelection{masks, p.rules}, nil
}
