package integrity

import (
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
)

// DeleteRows holds the frozen surviving rows and hydrated schema of a table from which this operation removed rows.
type DeleteRows struct {
	// Schema is the table's selected schema, not one inferred from the result column labels.
	Schema model.Schema
	// Survivors preserves the pre-operation order and result schema, including when every row was removed.
	Survivors model.Batch
}

// DeletePreview retains changed row images from one successful first-mutation analysis. It is not a write plan:
// tables with no rows removed are absent even if they require authority or participate in a deferred check.
type DeletePreview struct {
	// Observation reports the selection and pending checks. Its mutable diagnostics do not back Changed.
	Observation *DeleteObservation
	changed     map[model.TableID]DeleteRows
	bases       map[model.TableID]deleteBase
	debt        *deleteDebt
	after       map[model.TableID]model.Batch
}

// Changed returns an immutable view of just the affected images. Only a preview returned successfully by
// [PreviewRequestDelete] describes an operation; an empty map alone does not establish a successful no-match.
// Copies share immutable storage. Its keys are not the effective write set.
func (p DeletePreview) Changed() immutable.Map[model.TableID, DeleteRows] {
	return immutable.NewMap(p.changed)
}

// CheckSurvivors verifies the complete schema and row multiset for one table actually changed by this preview.
// Grouping rows into partition files may reorder them, but no row may be lost, added or substituted. A changed
// all-deleted table requires its typed empty batch; a check-only or no-match table is not a changed empty table.
// The bounds and value semantics of [model.Batch.SameRowBag] apply. This is a per-table comparison only: it does
// not establish the supplied rows' provenance, cover other tables, consume deferred obligations or permit a write.
func (p *DeletePreview) CheckSurvivors(ctx context.Context, id model.TableID, got DeleteRows) error {
	if err := ctx.Err(); err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return errors.E(ctx, errors.CatRequest, errors.TypeDeadlineExceeded, err)
		}
		return errors.E(ctx, errors.CatRequest, errors.TypeCanceled, err)
	}
	if p == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("missing DELETE preview"))
	}
	want, ok := p.changed[id]
	if !ok || !want.Schema.Equal(got.Schema) {
		return errors.ErrInvalidArgument(ctx, errors.New("survivor table or schema differs from DELETE preview"))
	}
	same, err := want.Survivors.SameRowBag(ctx, got.Survivors)
	if err != nil {
		return err
	}
	if !same {
		return errors.ErrInvalidArgument(ctx, errors.New("survivor rows differ from DELETE preview"))
	}
	return nil
}

// PreviewRequestDelete performs [CheckRequestDelete] and also retains the already-partitioned survivor batches for
// tables with actual deletions, sharing frozen row values with their inputs. Unlike CheckRequestDelete it keeps
// those rows, shares each changed table's frozen original batch for replacement comparison, and retains the
// post-delete batches of unchanged participants needed for deferred FK checks. Errors return no preview.
// It runs no additional predicate or FK query;
// it neither discharges deferred obligations nor stages, authorizes or publishes any mutation.
func PreviewRequestDelete(ctx context.Context, a SnapshotDeleteInput, r model.Request, op int) (*DeletePreview, error) {
	p := &DeletePreview{changed: make(map[model.TableID]DeleteRows), bases: make(map[model.TableID]deleteBase)}
	o, err := (selectedDelete{r, op}).observe(ctx, a, p)
	if err != nil {
		return nil, err
	}
	p.Observation = o
	return p, nil
}
