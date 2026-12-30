package integrity

import (
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/engine/duckdb"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/element-of-surprise/iceflow/service/tableio"
	"github.com/gostdlib/base/values/sizes"
)

// MergePreviewArgs uses the exact-record, credential, protection and compute resources of [UpdatePreviewArgs],
// but requires a single keyed MERGE of its only declared writer, with inline rows, a source-free query, or a
// direct scan of its sole declared read. The caller must pin both source and target on the same record.
type MergePreviewArgs UpdatePreviewArgs

// MergePreview owns the checked original MERGE, its exact selected record and both immutable row images.
// It retains no credential or root; the caller owns the original pin.
type MergePreview struct {
	image localReplacement
	peer  model.ImTable
}

// Rows returns the observed before and after images. These are local observations, not authorized delivery.
func (p MergePreview) Rows() (model.Batch, model.Batch) { return p.image.before, p.image.after }

// BuildReplacement freshly authenticates and recaptures the exact original selection before constructing and
// reopening a local overwrite with this preview's checked rows. An unchanged row bag returns no image after
// parent verification. Indexed targets and previews from a distinct table are unsupported. No outputs are
// declared, uploaded or published.
func (p *MergePreview) BuildReplacement(ctx context.Context, a UpdateBuildArgs) (*tableio.FlatImageArgs, error) {
	if p == nil || p.image.checkedStore == nil {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("missing checked MERGE preview"))
	}
	if !p.peer.GetID().IsZero() {
		return nil, errors.E(ctx, errors.CatRequest, errors.TypeUnsupportedOperation,
			errors.Join(errors.New("MERGE replacement requires read-dependency replay for a distinct source"), errors.ErrPermanent))
	}
	if p.image.table.GetIndexes().Len() != 0 {
		return nil, errors.E(ctx, errors.CatRequest, errors.TypeUnsupportedOperation,
			errors.Join(errors.New("MERGE replacement cannot maintain indexes"), errors.ErrPermanent))
	}
	same, err := p.image.before.SameRowBag(ctx, p.image.after)
	if err != nil {
		return nil, err
	}
	return p.image.build(ctx, a, same)
}

// PreviewIsolatedMerge returns a checked candidate for trusted local observation. It authenticates the frozen
// principal, reads the exact target and any distinct source under current READ permission, and refuses every
// target-incident FK before evaluating any clause. It checks even deferred local constraints against the after-image.
// The caller must keep the original snapshot pinned. Success authorizes neither result delivery nor a write;
// this function obtains no writer registration, updates no index, stages no replacement and issues no receipt.
func PreviewIsolatedMerge(ctx context.Context, args MergePreviewArgs, limits UpdateRuleLimits) (*MergePreview, error) {
	var zero *MergePreview
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if err := limits.validate(ctx); err != nil {
		return zero, err
	}
	a := UpdatePreviewArgs(args)
	if a.Database == nil || a.Compiler == nil || a.Deadline.IsZero() {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("protected MERGE preview requires bounded native compute"))
	}
	run, cancel := context.WithDeadline(ctx, a.Deadline)
	defer cancel()
	selection, ok := a.Request.SelectMerge()
	if !ok {
		return zero, errors.E(run, errors.CatRequest, errors.TypeUnsupportedOperation,
			errors.Join(errors.New("expected one keyed MERGE with a supported local source and access set"), errors.ErrPermanent))
	}
	view, t, err := a.selectNamed(run, selection.Target)
	if err != nil {
		return zero, err
	}
	var flat, input tableio.FlatTable
	var peer model.ImTable
	if name := selection.Source; name != (model.TableName{}) && name != t.GetName() {
		var ok bool
		peer, ok = view.GetTables().Get(name)
		if !ok {
			return zero, errors.ErrUnauthorized(run, errors.New("no read access to MERGE source"))
		}
		pair, err := a.Tables.ReadFlatPair(run, a.Store, a.metadataRead(t), peer)
		if err != nil {
			return zero, err
		}
		flat, input = pair[0], pair[1]
	} else {
		flat, err = a.Tables.ReadRewriteTable(run, a.Store, a.metadataRead(t))
		if err != nil {
			return zero, err
		}
		input = flat
	}
	if err := limits.profile(run, view, t.GetID(), false); err != nil {
		return zero, err
	}
	if err := run.Err(); err != nil {
		return zero, err
	}
	var m *pb.Merge
	if selection.Inline {
		m = a.Request.SingleInlineMerge()
	} else {
		m = a.Request.SingleQueryMerge()
	}
	t = t.SetSchema(flat.Schema)
	if source := m.Source.GetQuery(); source != nil {
		plan, err := model.FreezeQuery(run, source)
		if err != nil {
			return zero, err
		}
		var batch model.Batch
		if source.From == nil {
			batch, err = duckdb.Project(run, duckdb.ProjectArgs{Database: a.Database, Compiler: a.Compiler, Plan: plan, Bytes: 4 * sizes.MiB})
		} else {
			table := t
			if !peer.GetID().IsZero() {
				table = peer.SetSchema(input.Schema)
			}
			batch, err = duckdb.ProjectRows(run, duckdb.RowsProject{Database: a.Database, Compiler: a.Compiler, Bytes: 4 * sizes.MiB,
				Rows: compile.RowsArgs{Table: table, Batch: input.Batch, Plan: plan}})
		}
		if err != nil {
			return zero, err
		}
		m.Source = &pb.DataSource{Source: &pb.DataSource_Rows{Rows: batch.Wire()}}
	}
	image, err := duckdb.ReadMergeCandidate(run, duckdb.MergeInput{Database: a.Database, Compiler: a.Compiler, Table: t, Operation: m}, flat.Batch)
	if err != nil {
		return zero, err
	}
	q := updateRowChecks{a: a}
	rows := compile.RowsSource{Table: t, Batch: image}
	if err := q.table(run, rows, rows); err != nil {
		return zero, err
	}
	if err := q.finish(run); err != nil {
		return zero, err
	}
	return &MergePreview{localReplacement{a.Store, a.Request, a.Snapshot, a.Record, t, flat.Batch, image}, peer}, nil
}
