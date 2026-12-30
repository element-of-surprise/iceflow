package integrity

import (
	"bytes"
	"encoding/hex"
	"slices"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/tableio"
)

// Validate replays the original cascade with fresh READ, verifies its declared native replacements against both
// final images and confirms their stored bytes. The two potential writers are bound in a single data receipt,
// even if no child needed replacement. Callers must maintain the registration and reservation and keep the original
// payload bytes unchanged throughout. Success does not upload controls, establish final authority or publish.
func (b *CascadeImages) Validate(ctx context.Context, read RewriteRead, limit int) (*ValidatedRewrite, error) {
	if b == nil || b.output == nil || limit <= 0 {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("cascade validation requires an original build and positive control limit"))
	}
	o := b.output
	if o.declared.Load() == nil {
		return nil, errors.E(ctx, errors.CatConflict, errors.TypePreconditionFailed, errors.New("no successful cascade declaration"))
	}
	run, cancel := context.WithDeadline(ctx, read.Deadline)
	defer cancel()
	w := o.writer
	step, err := w.Preview(run, read, o.edges)
	if err != nil {
		return nil, err
	}
	parent := step.Parent.replacement()
	child := parent
	child.table, child.before, child.after = step.Child, step.Before, step.After
	return o.receipt(run, read, pairObservation{[2]localReplacement{parent, child}, [2]bool{step.Parent.anyMatch(), step.childChanged()}}, limit, false)
}

// Validate replays both registered targets under fresh READ, checks the reopened outputs against the
// final images and confirms this build's acknowledged inventory from storage. Its receipt binds both writers,
// even if neither had a match. The caller maintains the original holds. Success is not final publication authority.
func (b *PairUpdateFiles) Validate(ctx context.Context, read RewriteRead, limit int) (*ValidatedRewrite, error) {
	if b == nil || b.output == nil || limit <= 0 {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("pair UPDATE validation requires an original build and positive control limit"))
	}
	if b.output.declared.Load() == nil {
		return nil, errors.E(ctx, errors.CatConflict, errors.TypePreconditionFailed, errors.New("no successful pair UPDATE declaration"))
	}
	call, cancel := context.WithDeadline(ctx, read.Deadline)
	defer cancel()
	pair, err := b.writer.observe(call, read)
	if err != nil {
		return nil, err
	}
	return b.output.receipt(call, read, pair, limit, b.writer.plan.scan)
}

// receipt binds both freshly replayed local replacements and all stored files to the original command and holds.
func (o *pairedDeclarations) receipt(run context.Context, r RewriteRead, pair pairObservation, n int, scan bool) (*ValidatedRewrite, error) {
	p := o.plan
	heads := make([]catalog.MetadataHead, 0, 2)
	checked := make(map[model.TableID]model.ObjectKey, 2)
	var ids restoreParticipants
	want := []model.TableID{pair.images[0].table.GetID(), pair.images[1].table.GetID()}
	slices.SortFunc(want, model.TableID.Compare)
	sets := p.execution.Sets
	if want[0] == want[1] || !slices.Equal(sets.Reads.Copy(), want) || !slices.Equal(sets.Writes.Copy(), want) {
		return nil, errors.ErrInvalidArgument(run, errors.New("paired replay differs from admitted participants"))
	}
	for _, writer := range want {
		index := 0
		if writer == pair.images[1].table.GetID() {
			index = 1
		}
		img, replace := pair.images[index], pair.matched[index]
		tb := img.table
		id, name, head := tb.GetID(), tb.GetName(), tb.GetMetadata()
		checked[id] = model.NewObjectKey(head.Location, head.Digest)
		next, err := o.recheck(run, r, img, replace)
		if err != nil {
			return nil, err
		}
		heads = append(heads, catalog.MetadataHead{Table: name, Head: next})
		ids.writes = append(ids.writes, &storage.TableID{TableUuid: id.String(), Table: &pb.TableIdentifier{Namespace: name.Namespace(), Name: name.Name()}})
	}
	ids.reads = ids.writes
	var scans []model.TableID
	if scan {
		scans = want
	}
	state, err := (nativeHeads{p.base.Snapshot, sets.Writes, o.files}).projectWithScan(run, false, checked, scans...)
	if err != nil {
		return nil, err
	}
	project := state.ProjectHeads
	if scan {
		project = state.ProjectScanPair
	}
	pre, post, err := project(run, catalog.HeadEdits{Base: p.base.Snapshot, Heads: heads})
	if err != nil {
		return nil, err
	}
	for i, id := range want {
		d, ok := sets.Definitions.Get(id)
		if !ok || pre[i].Graph != p.execution.ConstraintGraph || pre[i].Graph != post[i].Graph || pre[i].Table.GetTableUuid() != id.String() ||
			post[i].Table.GetTableUuid() != id.String() || pre[i].Table.GetConstraintsSha256() != hex.EncodeToString(d[:]) ||
			pre[i].Table.GetConstraintsSha256() != post[i].Table.GetConstraintsSha256() {
			return nil, errors.ErrInvalidArgument(run, errors.New("paired projections differ from admitted definitions"))
		}
	}
	reg := o.pin.Registration
	base, digest, err := p.basis(run, o.identity, reg)
	if err != nil {
		return nil, err
	}
	ref, inv, err := o.confirm(run, r.Credential, n)
	if err != nil {
		return nil, err
	}
	raw, err := (dataReceipt{reg, digest, base, ids, pre, post}).encode(run, n)
	if err != nil {
		return nil, err
	}
	cmd, err := model.FreezeExecute(run, p.request)
	if err != nil {
		return nil, err
	}
	e := &writerEvidence{store: p.store, plan: p.execution, pin: o.pin, identity: o.identity, ticket: o.ticket, state: state,
		inventory: bytes.Clone(inv), validation: bytes.Clone(raw)}
	return &ValidatedRewrite{Inventory: inv, Receipt: raw, InventoryRef: ref, evidence: e, command: cmd}, nil
}

// recheck reopens this participant's private inventory as an overwrite of the freshly recaptured base, or requires
// no files and unchanged rows when the replay needs no overwrite.
func (o *pairedDeclarations) recheck(ctx context.Context, read RewriteRead, r localReplacement, replace bool) (model.ObjectRef, error) {
	tb := r.table
	base, err := read.Tables.CaptureFlat(ctx, o.plan.store, tableio.MetadataRead{Table: tb, Snapshot: r.snapshot,
		Record: r.record, Credential: read.Credential, Deadline: read.Deadline, CloseTimeout: read.CloseTimeout})
	if err != nil {
		return model.ObjectRef{}, err
	}
	img := tableio.FlatImageArgs{Scope: base.Image.Scope, Table: tb}
	heads := 0
	for _, f := range o.files {
		if f.Table != tb.GetName() {
			continue
		}
		img.Objects = append(img.Objects, tableio.FlatImageObject{Object: f.Object, Bytes: f.Bytes})
		if f.Object.Role == catalog.RoleIcebergMetadata {
			img.Table = tb.SetMetadata(f.Object.Ref)
			heads++
		}
	}
	if !replace {
		if len(img.Objects) != 0 {
			return model.ObjectRef{}, errors.ErrInvalidArgument(ctx, errors.New("unchanged participant has replacement files"))
		}
		if err := sameUpdateRows(ctx, base.Rows.Batch, r.before); err != nil {
			return model.ObjectRef{}, err
		}
		return tb.GetMetadata(), sameUpdateRows(ctx, r.before, r.after)
	}
	if heads != 1 {
		return model.ObjectRef{}, errors.ErrInvalidArgument(ctx, errors.New("paired files lack a unique replacement head"))
	}
	rows, err := tableio.ReadFlatOverwriteFrom(ctx, base.Image, img, r.before)
	if err != nil {
		return model.ObjectRef{}, err
	}
	return img.Table.GetMetadata(), sameUpdateRows(ctx, rows.Batch, r.after)
}
