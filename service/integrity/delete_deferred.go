package integrity

import (
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/engine/duckdb"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/gostdlib/db/sqldb"
)

// deleteDebt retains only the original pending FK inventory and hydrated table definitions, not batches or masks.
// It is immutable after delivery. Editing the exported masks or pending list does not change this inventory.
type deleteDebt struct {
	rules  []DeleteRule
	tables map[model.TableID]model.ImTable
}

// DeferredDeleteInput supplies the complete current rows under the same unchanged definitions as the observation.
type DeferredDeleteInput struct {
	// After supplies one complete typed batch per distinct pending child or parent, and no unrelated table.
	// The caller authenticates and protects these current overlay images and must not mutate the map during the call.
	After map[model.TableID]model.Batch
	// InputRows bounds all supplied positions, counting a table once even if multiple rules need it.
	InputRows int
	// Database is the caller-owned isolated and resource-limited DuckDB with external access disabled.
	Database *sqldb.DB
	// Compiler binds each captured FK to its originally hydrated tables and the current supplied images.
	Compiler *compile.Compiler
}

// RecheckDeferred checks every deferred inbound FK from this completed delete against relations supplied as current.
// It uses the captured inventory, not the public Deferred list or Masks. Nil and zero observations are invalid.
// A genuine observation with no deferred work refuses any supplied image and issues no native query. All calls require
// valid resources and a positive row limit. Violations identify the FK; cancellation, binding and native failures
// propagate. No run consumes the obligations: retries with different current images must run all checks again.
// The caller must establish unchanged definitions and current authorized images; no registration, trust or final
// transaction receipt is created here. This checks only this observation's deferred inbound FKs, not all rules.
func (o *DeleteObservation) RecheckDeferred(ctx context.Context, a DeferredDeleteInput) error {
	var debt *deleteDebt
	if o != nil {
		debt = o.debt
	}
	return debt.check(ctx, a)
}

// check replays the private pending inventory on the complete supplied overlay without changing the debt.
func (d *deleteDebt) check(ctx context.Context, a DeferredDeleteInput) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if d == nil || a.Compiler == nil || a.Database == nil || a.InputRows <= 0 {
		return errors.ErrInvalidArgument(ctx, errors.New("deferred delete recheck requires a successful analysis, resources and a positive row limit"))
	}
	if len(a.After) != len(d.tables) {
		return errors.ErrInvalidArgument(ctx, errors.New("deferred delete recheck requires exactly the pending table images"))
	}
	room := a.InputRows
	for id := range d.tables {
		if err := ctx.Err(); err != nil {
			return err
		}
		b := a.After[id]
		if b == (model.Batch{}) {
			return errors.ErrInvalidArgument(ctx, errors.New("deferred delete recheck lacks a typed current image"))
		}
		if room >= 0 {
			room -= b.NumRows()
		}
	}
	if room < 0 {
		return deleteLimit(ctx)
	}
	for _, rule := range d.rules {
		child := rule.Key.Table()
		rows := compile.ForeignRowsArgs{Key: rule.Key, Child: d.tables[child], Parent: d.tables[rule.Parent], Children: a.After[child], Parents: a.After[rule.Parent]}
		if err := duckdb.RejectForeignViolation(ctx, duckdb.ForeignInput{Database: a.Database, Compiler: a.Compiler, Rows: rows}); err != nil {
			return err
		}
	}
	return ctx.Err()
}
