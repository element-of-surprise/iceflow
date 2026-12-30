package integrity

import (
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/engine/duckdb"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
)

// updateCheck selects one local or FK row check on a complete, protected after-image. For an FK,
// parent holds the complete referenced relation, even when it also serves as the referencing relation.
type updateCheck struct {
	rows   compile.RowsSource
	key    model.ConstraintKey
	parent *compile.RowsSource
}

// full executes the whole rule; timing is chosen separately and never inferred from row values.
func (c updateCheck) full(ctx context.Context, a UpdatePreviewArgs) error {
	if c.parent == nil {
		return duckdb.RejectLocalViolation(ctx, duckdb.CheckInput{Database: a.Database, Compiler: a.Compiler,
			Key: c.key, Table: c.rows.Table, Batch: c.rows.Batch})
	}
	rows := compile.ForeignRowsArgs{Key: c.key, Child: c.rows.Table, Children: c.rows.Batch, Parent: c.parent.Table, Parents: c.parent.Batch}
	return duckdb.RejectForeignViolation(ctx, duckdb.ForeignInput{Database: a.Database, Compiler: a.Compiler, Rows: rows})
}

// updateRowChecks retains complete immutable images for checks that follow immediate local checks and actions.
type updateRowChecks struct {
	a                    UpdatePreviewArgs
	modes                ModeOverrides
	pending, immediateFK []updateCheck
}

// visit checks an immediate local rule or schedules its remaining obligation at the appropriate boundary.
func (q *updateRowChecks) visit(ctx context.Context, c updateCheck) error {
	when, err := StatementCheck(ctx, c.key, c.rows.Table, q.modes)
	if err != nil {
		return err
	}
	if when != CheckPrimaryNulls && when != CheckDeferred {
		if when == CheckForeignRows {
			q.immediateFK = append(q.immediateFK, c)
			return nil
		}
		return c.full(ctx, q.a)
	}
	q.pending = append(q.pending, c)
	if when == CheckPrimaryNulls {
		return duckdb.RejectPrimaryNullViolation(ctx, duckdb.CheckInput{Database: q.a.Database, Compiler: q.a.Compiler,
			Key: c.key, Table: c.rows.Table, Batch: c.rows.Batch})
	}
	return nil
}

// table checks or schedules every rule of a changed table against its complete after-image. The parent
// parameter supplies the referenced after-image for every FK in this prequalified profile.
func (q *updateRowChecks) table(ctx context.Context, changed, parent compile.RowsSource) error {
	t := changed.Table
	for _, rule := range t.GetConstraints().All() {
		c := updateCheck{key: model.NewConstraintKey(t.GetID(), rule.ID()), rows: changed}
		if _, _, _, fk := rule.UpdateReference(); fk {
			c.parent = &parent
		}
		if err := q.visit(ctx, c); err != nil {
			return err
		}
	}
	return ctx.Err()
}

// checkUpdateRows checks immediate local rules before RESTRICT and statement-end FK checks, then deferred rules.
// The profile has already excluded any other participant or fired cascade. Unrelated rules on the unchanged peer
// do not fire and must not be evaluated against the wrong table.
func (a UpdatePreviewArgs) checkUpdateRows(ctx context.Context, p *UpdatePreview, peer *compile.RowsSource, inbound bool) error {
	t := p.table
	changed := compile.RowsSource{Table: t, Batch: p.after}
	parent := changed
	if peer != nil {
		parent = *peer
	}
	q := updateRowChecks{a: a}
	if err := q.table(ctx, changed, parent); err != nil {
		return err
	}
	if inbound {
		for _, rule := range peer.Table.GetConstraints().All() {
			if id, _, _, fk := rule.UpdateReference(); fk && id == t.GetID().String() {
				c := updateCheck{key: model.NewConstraintKey(peer.Table.GetID(), rule.ID()), rows: *peer, parent: &changed}
				if err := q.visit(ctx, c); err != nil {
					return err
				}
			}
		}
	}
	if peer == nil {
		for _, rule := range t.GetConstraints().All() {
			if _, _, action, fk := rule.UpdateReference(); fk && action == pb.ReferenceAction_REFERENCE_ACTION_RESTRICT {
				rows := compile.SelfUpdateArgs{Key: model.NewConstraintKey(t.GetID(), rule.ID()), Table: t, Before: p.before, After: p.after}
				if err := duckdb.RejectRestrictedSelfUpdate(ctx, duckdb.SelfUpdateInput{Database: a.Database, Compiler: a.Compiler, Rows: rows}); err != nil {
					return err
				}
			}
		}
	} else if inbound {
		if err := a.checkRestrictedParent(ctx, p, *peer); err != nil {
			return err
		}
	}
	return q.finish(ctx)
}

// finish checks statement-end FK existence before any deferred obligation for this one-operation profile.
func (q *updateRowChecks) finish(ctx context.Context) error {
	for _, c := range q.immediateFK {
		if err := c.full(ctx, q.a); err != nil {
			return err
		}
	}
	for _, c := range q.pending {
		if err := c.full(ctx, q.a); err != nil {
			return err
		}
	}
	return ctx.Err()
}

// checkRestrictedParent checks every incident RESTRICT on the unchanged child before any FK existence verdict.
// One shared mask gathers matched parents without changing their order; a no-match supplies two typed empty batches.
func (a UpdatePreviewArgs) checkRestrictedParent(ctx context.Context, p *UpdatePreview, child compile.RowsSource) error {
	var before, after model.Batch
	ready := false
	for _, rule := range child.Table.GetConstraints().All() {
		id, _, action, fk := rule.UpdateReference()
		if !fk || id != p.table.GetID().String() || action != pb.ReferenceAction_REFERENCE_ACTION_RESTRICT {
			continue
		}
		if !ready {
			mask := make([]bool, p.matched.Len())
			for i, m := range p.matched.All() {
				mask[i] = m
			}
			var err error
			if before, err = p.before.SelectMarked(ctx, mask, true); err != nil {
				return err
			}
			if after, err = p.after.SelectMarked(ctx, mask, true); err != nil {
				return err
			}
			ready = true
		}
		rows := compile.RestrictUpdateArgs{Key: model.NewConstraintKey(child.Table.GetID(), rule.ID()), Child: child.Table,
			References: child.Batch, Parent: p.table, Before: before, After: after}
		if err := duckdb.RejectRestrictedUpdate(ctx, duckdb.RestrictUpdateInput{Database: a.Database, Compiler: a.Compiler, Rows: rows}); err != nil {
			return err
		}
	}
	return ctx.Err()
}
