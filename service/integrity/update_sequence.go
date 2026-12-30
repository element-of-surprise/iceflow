package integrity

import (
	"slices"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/engine/duckdb"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/gostdlib/base/values/sizes"
)

// PreviewUpdateSequence computes a bounded private overlay for [model.Request.UpdateSequence] at the caller's
// protected record. Each UPDATE reads the preceding operation's rows. The target must have no incident FKs;
// all checks scan rows, never indexes. A switch to IMMEDIATE checks selected pending rules before proceeding;
// deferring a PK never defers its NULL check. The final image is checked against every local rule. An error
// returns no batch. Success is a local observation, not result-delivery permission, writer admission or validation
// evidence for publication. The caller must maintain protection and supply isolated, bounded native compute.
func PreviewUpdateSequence(ctx context.Context, a UpdatePreviewArgs, limits UpdateRuleLimits) (model.Batch, error) {
	p, _, err := a.sequence(ctx, limits, updateSequence)
	if err != nil {
		return model.Batch{}, err
	}
	return p.image.after, nil
}

// sequence resolves and checks a fresh complete overlay. Only this internal observation retains the original
// preimage and whether any statement matched a row, including a match that assigned an unchanged value.
func (a UpdatePreviewArgs) sequence(ctx context.Context, limits UpdateRuleLimits, policy updateMode) (*rowObservation, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if err := limits.validate(ctx); err != nil {
		return nil, false, err
	}
	if a.Compiler == nil || a.Database == nil || a.Deadline.IsZero() {
		return nil, false, errors.ErrInvalidArgument(ctx, errors.New("ordered UPDATE needs bounded native resources"))
	}
	name, ops, ok := policy.selectSequence(a.Request)
	if !ok {
		return nil, false, errors.E(ctx, errors.CatRequest, errors.TypeUnsupportedOperation,
			errors.Join(errors.New("unsupported ordered UPDATE sequence"), errors.ErrPermanent))
	}
	run, cancel := context.WithDeadline(ctx, a.Deadline)
	defer cancel()
	view, t, err := a.selectNamed(run, name)
	if err != nil {
		return nil, false, err
	}
	if err := limits.profile(run, view, t.GetID(), false); err != nil {
		return nil, false, err
	}
	flat, err := a.Tables.ReadRewriteTable(run, a.Store, a.metadataRead(t))
	if err != nil {
		return nil, false, err
	}
	rows := compile.RowsSource{Table: t.SetSchema(flat.Schema), Batch: flat.Batch}
	modes, pending := ModeOverrides{}, map[model.ConstraintKey]bool{}
	matched := false
	for i, mode := range ops {
		if mode != nil {
			for _, ref := range mode.Constraints {
				if ref.TableUuid != t.GetID().String() {
					return nil, false, errors.ErrInvalidArgument(run, errors.New("mode change outside the selected UPDATE table"))
				}
				key := model.NewConstraintKey(t.GetID(), ref.ConstraintId)
				modes[key] = mode.Mode
				if _, err := StatementCheck(run, key, rows.Table, modes); err != nil {
					return nil, false, err
				}
				if mode.Mode == pb.ConstraintMode_CONSTRAINT_MODE_IMMEDIATE && pending[key] {
					if err := (updateCheck{key: key, rows: rows}).full(run, a); err != nil {
						return nil, false, err
					}
					delete(pending, key)
				}
			}
			continue
		}
		var changed bool
		rows.Batch, changed, err = a.sequenceRows(run, rows, i)
		if err != nil {
			return nil, false, err
		}

		matched = matched || changed
		q := updateRowChecks{a: a, modes: modes}
		if err := q.table(run, rows, rows); err != nil {
			return nil, false, err
		}
		for _, debt := range q.pending {
			pending[debt.key] = true
		}
	}
	for _, rule := range rows.Table.GetConstraints().All() {
		if err := (updateCheck{key: model.NewConstraintKey(t.GetID(), rule.ID()), rows: rows}).full(run, a); err != nil {
			return nil, false, err
		}
	}
	if err := run.Err(); err != nil {
		return nil, false, err
	}
	return &rowObservation{image: localReplacement{a.Store, a.Request, a.Snapshot, a.Record, rows.Table, flat.Batch, rows.Batch}}, !matched, nil
}

// sequenceRows applies one prequalified mutation to the preceding complete row image. A nonempty append or any
// predicate match requires a final overwrite even when a later operation reverses its effect.
func (a UpdatePreviewArgs) sequenceRows(ctx context.Context, rows compile.RowsSource, i int) (model.Batch, bool, error) {
	return a.sequenceRowsFrom(ctx, rows, rows, i)
}

// sequenceRowsFrom evaluates a prequalified APPEND query against its source's current working image, not
// necessarily its destination's. A direct scan of the destination uses its pre-statement image, not its peer's.
// UPDATE, DELETE and the final append always use the destination image. Dispatch does not copy a DELETE predicate.
func (a UpdatePreviewArgs) sequenceRowsFrom(ctx context.Context, rows, source compile.RowsSource, i int) (model.Batch, bool, error) {
	extra, appendRows := a.Request.InlineAppendAt(i)
	if q, scans := a.Request.QueryAppendAt(i); q != (model.Query{}) {
		var err error
		if scans {
			if name, ok := q.ScanTable(); ok && name == rows.Table.GetName() {
				source = rows
			}
			extra, err = duckdb.ProjectRows(ctx, duckdb.RowsProject{Database: a.Database, Compiler: a.Compiler, Bytes: 4 * sizes.MiB,
				Rows: compile.RowsArgs{Table: source.Table, Batch: source.Batch, Plan: q}})
		} else {
			extra, err = duckdb.Project(ctx, duckdb.ProjectArgs{Database: a.Database, Compiler: a.Compiler, Bytes: 4 * sizes.MiB, Plan: q})
		}
		if err != nil {
			return model.Batch{}, false, err
		}
		appendRows = true
	}
	if appendRows {
		out, err := rows.Batch.AppendFlat(ctx, extra, rows.Table.GetSchema())
		return out, err == nil && extra.NumRows() > 0, err
	}
	if !a.Request.IsDeleteAt(i) {
		out, mask, err := duckdb.ReadUpdateCandidate(ctx, duckdb.UpdateCandidateInput{Compiler: a.Compiler, Database: a.Database,
			Rows: compile.UpdateCandidateArgs{Request: a.Request, Operation: i, Table: rows.Table, Before: rows.Batch}})
		return out, err == nil && slices.Contains(mask, true), err
	}
	mask, err := duckdb.ReadDeleteMarks(ctx, duckdb.DeleteMarksInput{Compiler: a.Compiler, Database: a.Database,
		Rows: compile.DeleteMarksArgs{Request: a.Request, Operation: i, Table: rows.Table, Before: rows.Batch}})
	if err != nil {
		return model.Batch{}, false, err
	}
	kept, err := rows.Batch.SelectMarked(ctx, mask, false)
	if err != nil {
		return model.Batch{}, false, err
	}
	return kept, kept.NumRows() != rows.Batch.NumRows(), nil
}
