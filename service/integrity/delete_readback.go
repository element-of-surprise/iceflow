package integrity

import (
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// DeleteReadbackArgs selects a complete prospective DELETE output set and an authorized reader for its storage account.
type DeleteReadbackArgs struct {
	// Outputs supplies the scope, attempt, local graphs and aggregate limits used for fresh local verification.
	Outputs DeleteOutputArgs
	// Get must make a fresh read in Outputs.Scope's account. The caller supplies authority and lifetime protection.
	Get func(context.Context, string) (blob.Object, error)
}

// validate refuses a missing reader even for an empty output set. ReplacementOutputs validates the local inputs.
func (a DeleteReadbackArgs) validate(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if a.Get == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("DELETE output readback requires a reader"))
	}
	return nil
}

// ReadbackOutputs derives the complete current child set again from the preview and local graphs, not a supplied
// inventory. After all local checks, it reads each location once in ascending order through
// [catalog.IcebergAttempt.CheckOutput].
// The caller must not modify the graphs until return. A no-match makes no GET; a failure stops and returns no list.
// The returned descriptors are caller-owned observations of sequential reads, not proof of simultaneous presence,
// durable protection, unchanged dependencies, settlement of deferred obligations or authority to publish.
func (p *DeletePreview) ReadbackOutputs(ctx context.Context, a DeleteReadbackArgs) ([]catalog.ClosureObject, error) {
	attempt, out, err := p.readbackSet(ctx, a)
	if err != nil {
		return nil, err
	}
	if err := p.checkOutputs(ctx, a, attempt, out); err != nil {
		return nil, err
	}
	return out, nil
}

// ReadbackInventory returns the caller-owned native objects.pb bytes and their reference only after verifying the
// local replacement set and reading back every child. It accepts no descriptor list from the caller. inventoryBytes
// is the positive encoded byte ceiling accepted by [catalog.IcebergAttempt.Inventory]; encoding precedes any GET.
// A no-match produces an empty inventory record without reading. Any failure returns a zero reference and nil bytes.
// The caller must protect the inputs and keep the graphs unchanged until return, as for [DeletePreview.ReadbackOutputs].
// It neither uploads the inventory nor proves continued payload presence, index coverage or permission to publish.
func (p *DeletePreview) ReadbackInventory(ctx context.Context, a DeleteReadbackArgs, inventoryBytes int) (model.ObjectRef, []byte, error) {
	var zero model.ObjectRef
	attempt, out, err := p.readbackSet(ctx, a)
	if err != nil {
		return zero, nil, err
	}
	ref, raw, err := attempt.Inventory(ctx, out, inventoryBytes)
	if err != nil {
		return zero, nil, err
	}
	if err := p.checkOutputs(ctx, a, attempt, out); err != nil {
		return zero, nil, err
	}
	return ref, raw, nil
}

// readbackSet verifies the complete local output set and its namespace without reading Blob.
func (p *DeletePreview) readbackSet(ctx context.Context, a DeleteReadbackArgs) (catalog.IcebergAttempt, []catalog.ClosureObject, error) {
	if err := a.validate(ctx); err != nil {
		return catalog.IcebergAttempt{}, nil, err
	}
	attempt, err := a.Outputs.Scope.IcebergAttempt(ctx, a.Outputs.Attempt)
	if err != nil {
		return catalog.IcebergAttempt{}, nil, err
	}
	out, err := p.replacementOutputs(ctx, a.Outputs, attempt)
	if err != nil {
		return catalog.IcebergAttempt{}, nil, err
	}
	return attempt, out, nil
}

// checkOutputs consumes a locally verified set and performs the ordered reads shared by both readback operations.
func (p *DeletePreview) checkOutputs(ctx context.Context, a DeleteReadbackArgs, attempt catalog.IcebergAttempt, out []catalog.ClosureObject) error {
	reads := make(map[string]catalog.IcebergReadbackArgs, len(out))
	for id, pair := range a.Outputs.Pairs {
		for _, file := range pair.Child.Objects {
			loc := file.Object.Ref.Location
			if _, found := reads[loc]; found {
				return errors.ErrInvalidArgument(ctx, errors.New("duplicate DELETE output location"))
			}
			reads[loc] = catalog.IcebergReadbackArgs{Get: a.Get, Table: p.bases[id].name, Object: file.Object, Bytes: file.Bytes}
		}
	}
	for _, obj := range out {
		if err := attempt.CheckOutput(ctx, reads[obj.Ref.Location]); err != nil {
			return err
		}
	}
	return ctx.Err()
}
