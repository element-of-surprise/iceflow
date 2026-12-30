package integrity

import (
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/engine/duckdb"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/constraintbind"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
)

// DeleteObservation is a read-only observation of one delete-only operation's inbound foreign keys.
type DeleteObservation struct {
	// Masks gives fresh pre-operation position masks; no backing table or batch has been changed.
	Masks map[model.TableID][]bool
	// Deferred names every inbound FK whose survivor check is still owed, in constraint UUID order.
	Deferred []model.ConstraintKey
	// debt captures the unchanged definitions for replayable observation of this statement's pending FK checks.
	debt *deleteDebt
}

// deleteParts holds a single table's frozen position partition and hydrated snapshot definition.
type deleteParts struct {
	table             model.ImTable
	deleted, retained model.Batch
}

// CheckSnapshotDelete computes its own cascade selection, enforces each discovered RESTRICT action regardless
// of deferral, and checks surviving children against surviving parents for each inbound FK due at statement end.
// Deferred survivor checks are returned as obligations, never as satisfied. modes contains caller-owned request-local
// selections, unchanged during the call. The protected-input and resource requirements of [SelectSnapshotDeletes]
// apply. Each relation is partitioned once; the limits do not bound total native join work across rules. Any error
// returns no observation. A verified violation names its FK; other compilation, native and cleanup errors propagate.
// This does not apply the deletes, manage pending work across operations, check other constraints, validate the
// final transaction or establish registration, owner epochs, authority or publication safety.
func CheckSnapshotDelete(ctx context.Context, a SnapshotDeleteInput, modes ModeOverrides) (*DeleteObservation, error) {
	plan, err := a.prepare(ctx, false)
	if err != nil {
		return nil, err
	}
	timing, err := plan.timing(ctx, modes)
	if err != nil {
		return nil, err
	}
	return plan.check(ctx, timing, nil)
}

// CheckRequestDelete observes a frozen request's first mutation, a DELETE at op, with only queries allowed before it.
// It verifies the declared write target and the named snapshot table against Target before discovery or mode checks.
// The caller supplies complete protected images and must omit Direct. Only the stored initial constraint modes
// apply, since no SET CONSTRAINTS may precede the selected operation. The predicate scans the target under
// the materialized limits (64 fields, 4096 cells, 4 MiB), even when there are no FKs. Marks exceeding Rows or Work fail
// before any cascade scan. All other limits and unchecked obligations of [CheckSnapshotDelete] apply. Failure
// returns no observation. This does not validate the rest of the request's declarations, execute preceding queries,
// grant access or write. System-generated cascades are not explicit caller targets.
func CheckRequestDelete(ctx context.Context, a SnapshotDeleteInput, r model.Request, op int) (*DeleteObservation, error) {
	return selectedDelete{r, op}.observe(ctx, a, nil)
}

// selectedDelete names one operation of the frozen request without copying its expression.
type selectedDelete struct {
	request model.Request
	op      int
}

// target resolves the first mutation's declared table against the supplied, unchanged catalog.
func (d selectedDelete) target(ctx context.Context, s model.ImCatalogSnapshot) (model.TableID, error) {
	name, initial := d.request.InitialDeleteTarget(d.op)
	tb, ok := s.GetTables().Get(name)
	if !initial || !ok || tb.GetID().IsZero() || tb.GetName() != name {
		return model.TableID{}, errors.ErrInvalidArgument(ctx, errors.New("first mutation must be a DELETE of a declared snapshot table"))
	}
	return tb.GetID(), nil
}

// observe performs the first-mutation analysis, retaining its already-partitioned changed images only for a preview.
func (d selectedDelete) observe(ctx context.Context, a SnapshotDeleteInput, p *DeletePreview) (*DeleteObservation, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	id, err := d.target(ctx, a.Snapshot)
	if err != nil {
		return nil, err
	}
	if id != a.Target {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("supplied DELETE target differs from the declared snapshot table"))
	}
	plan, err := a.prepare(ctx, true)
	if err != nil {
		return nil, err
	}
	timing, err := plan.timing(ctx, nil)
	if err != nil {
		return nil, err
	}
	target := plan.in.Images[a.Target]
	rows := compile.DeleteMarksArgs{Request: d.request, Operation: d.op, Table: target.Table, Before: target.Before}
	target.Direct, err = duckdb.ReadDeleteMarks(ctx, duckdb.DeleteMarksInput{Compiler: a.Compiler, Database: a.Database, Rows: rows})
	if err != nil {
		return nil, err
	}
	room := min(a.Limits.Rows, a.Limits.Work)
	for _, marked := range target.Direct {
		if marked {
			if room == 0 {
				return nil, deleteLimit(ctx)
			}
			room--
		}
	}
	plan.in.Images[a.Target] = target
	return plan.check(ctx, timing, p)
}

// deleteTiming maps each discovered foreign key to its required statement or deferred check.
type deleteTiming map[model.ConstraintKey]RowObligation

// timing resolves every affected FK's row-check timing before any data-dependent decision can hide a bad override.
func (plan *preparedDelete) timing(ctx context.Context, modes ModeOverrides) (deleteTiming, error) {
	timing := make(deleteTiming, len(plan.rules))
	for _, rule := range plan.rules {
		when, err := StatementCheck(ctx, rule.Key, plan.tables[rule.Key.Table()], modes)
		if err != nil {
			return nil, err
		}
		timing[rule.Key] = when
	}
	return timing, nil
}

// check runs cascade selection only after the target mask and every rule's timing are available. The caller must
// have populated the target's direct marks from either its explicit selection or its verified predicate result.
func (plan *preparedDelete) check(ctx context.Context, timing deleteTiming, preview *DeletePreview) (*DeleteObservation, error) {
	a := plan.in
	selected, err := plan.selectRows(ctx)
	if err != nil {
		return nil, err
	}
	parts := make(map[model.TableID]deleteParts, len(selected.Masks))
	for id, tb := range plan.tables {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		del, keep, err := plan.before[id].Before.Partition(ctx, selected.Masks[id])
		if err != nil {
			return nil, err
		}
		parts[id] = deleteParts{tb, del, keep}
	}
	for _, rule := range selected.Rules {
		if rule.Action != pb.ReferenceAction_REFERENCE_ACTION_RESTRICT {
			continue
		}
		child, parent := parts[rule.Key.Table()], parts[rule.Parent]
		if rule.Key.Table() == rule.Parent {
			rows := compile.SelfDeleteArgs{Key: rule.Key, Table: child.table, Before: plan.before[rule.Parent].Before, Deleted: selected.Masks[rule.Parent]}
			err = duckdb.RejectRestrictedSelfDelete(ctx, duckdb.SelfDeleteInput{Database: a.Database, Compiler: a.Compiler, Rows: rows})
		} else {
			rows := compile.RestrictDeleteArgs{Key: rule.Key, Child: child.table, Parent: parent.table, References: child.retained, Deleted: parent.deleted}
			err = duckdb.RejectRestrictedDelete(ctx, duckdb.RestrictDeleteInput{Database: a.Database, Compiler: a.Compiler, Rows: rows})
		}
		if err != nil {
			return nil, err
		}
	}
	out := &DeleteObservation{Masks: selected.Masks, debt: &deleteDebt{tables: make(map[model.TableID]model.ImTable)}}
	for _, rule := range selected.Rules {
		child, parent := parts[rule.Key.Table()], parts[rule.Parent]
		switch timing[rule.Key] {
		case CheckForeignRows:
			rows := compile.ForeignRowsArgs{Key: rule.Key, Child: child.table, Parent: parent.table, Children: child.retained, Parents: parent.retained}
			if err := duckdb.RejectForeignViolation(ctx, duckdb.ForeignInput{Database: a.Database, Compiler: a.Compiler, Rows: rows}); err != nil {
				return nil, err
			}
		case CheckDeferred:
			if _, err := constraintbind.BindForeignKey(ctx, rule.Key, child.table, parent.table); err != nil {
				return nil, err
			}
			out.Deferred = append(out.Deferred, rule.Key)
			out.debt.rules = append(out.debt.rules, rule)
			out.debt.tables[rule.Key.Table()] = child.table
			out.debt.tables[rule.Parent] = parent.table
		default:
			return nil, errors.ErrInvalidArgument(ctx, errors.New("delete dependency did not select a foreign row obligation"))
		}
	}
	if preview != nil {
		preview.debt = out.debt
		preview.after = make(map[model.TableID]model.Batch, len(out.debt.tables))
		for id := range out.debt.tables {
			preview.after[id] = parts[id].retained
		}
		for id, part := range parts {
			if part.deleted.NumRows() != 0 {
				preview.changed[id] = DeleteRows{part.table.GetSchema(), part.retained}
				preview.bases[id] = deleteBase{part.table.GetName(), part.table.GetMetadata(), plan.before[id].Before}
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return out, nil
}
