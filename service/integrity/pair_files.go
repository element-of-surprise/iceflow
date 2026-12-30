package integrity

import (
	"slices"
	"strings"
	"sync/atomic"

	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/tableio"
)

// pairedDeclarations retains original file descriptors and this build's acknowledgement. Copies of the public
// build share this state, while independently rebuilt images share only the writer's single sending guard.
type pairedDeclarations struct {
	pairHold
	plan     plannedWriter
	attempt  catalog.IcebergAttempt
	files    []catalog.IcebergOutputFile
	declared atomic.Pointer[model.ObjectRef]
}

// pairHold binds paired files and validation to the original registration, reservation and one-shot guard.
type pairHold struct {
	pin      catalog.Pinned
	sending  *atomic.Bool
	identity catalog.Identity
	ticket   model.PublicationTicket
}

// files binds the original descriptors of an internal build, sorting across both tables before any send.
func (h pairHold) files(ctx context.Context, w plannedWriter, imgs [2]*tableio.FlatImageArgs) (*pairedDeclarations, error) {
	reg := h.pin.Registration
	a, err := w.store.IcebergAttempt(ctx, model.NewAttemptKey(reg.Transaction, reg.Attempt))
	if err != nil {
		return nil, err
	}
	p := &pairedDeclarations{plan: w, pairHold: h, attempt: a}
	for _, img := range imgs {
		if img == nil {
			continue
		}
		for _, f := range img.Objects {
			p.files = append(p.files, catalog.IcebergOutputFile{Table: img.Table.GetName(), Object: f.Object, Bytes: f.Bytes})
		}
	}
	slices.SortFunc(p.files, func(a, b catalog.IcebergOutputFile) int {
		return strings.Compare(a.Object.Ref.Location, b.Object.Ref.Location)
	})
	return p, nil
}

// declare checks local bytes before spending the single guard, and remembers only a fully acknowledged pass.
func (p *pairedDeclarations) declare(ctx context.Context, cred auth.Credential, limit int) error {
	if err := proveRequestCaller(ctx, p.plan.store, p.plan.request, cred); err != nil {
		return err
	}
	ref, raw, err := checkedInventory(ctx, p.attempt, p.files, limit)
	if err != nil {
		return err
	}
	if !p.sending.CompareAndSwap(false, true) {
		return declarationSpent(ctx)
	}
	if err := (declarationPass{p.plan.store, p.pin.Registration, p.files}).record(ctx, ref, raw); err != nil {
		return err
	}
	p.declared.Store(&ref)
	return nil
}

// confirm observes only this build's acknowledged inventory, durable intents and exact stored file contents.
func (p *pairedDeclarations) confirm(ctx context.Context, cred auth.Credential, limit int) (model.ObjectRef, []byte, error) {
	if err := proveRequestCaller(ctx, p.plan.store, p.plan.request, cred); err != nil {
		return model.ObjectRef{}, nil, err
	}
	want := p.declared.Load()
	if want == nil {
		return model.ObjectRef{}, nil, errors.E(ctx, errors.CatConflict, errors.TypePreconditionFailed, errors.New("paired inventory was not acknowledged"))
	}
	ref, raw, err := p.plan.store.ConfirmIcebergInventory(ctx, catalog.IcebergConfirmArgs{Registration: p.pin.Registration, Files: p.files, Limit: limit})
	if err != nil {
		return model.ObjectRef{}, nil, err
	}
	if ref != *want {
		return model.ObjectRef{}, nil, errors.ErrInvalidArgument(ctx, errors.New("confirmed inventory differs from the original declarations"))
	}
	return ref, raw, nil
}

// PairUpdateFiles exposes local overwrite images but retains its own original descriptors for one declaration.
// The underlying payload bytes are shared; do not mutate them while using the build.
type PairUpdateFiles struct {
	// Images are in frozen write-set order. Replacing an entry cannot change the retained inventory.
	Images [2]*tableio.FlatImageArgs
	output *pairedDeclarations
	writer PairUpdateWriter
}

// BuildFiles repeats [PairUpdateWriter.Build] and retains its exact files for declaration. Two misses produce
// an empty inventory and two nil images, not a completed transaction. Both writers still require validation.
// It takes no caller-supplied images and grants no upload or publication authority.
func (w *PairUpdateWriter) BuildFiles(ctx context.Context, a RewriteRead, s RewriteStaging) (*PairUpdateFiles, error) {
	imgs, err := w.Build(ctx, a, s)
	if err != nil {
		return nil, err
	}
	p, err := w.files(ctx, w.plan.writer, imgs)
	if err != nil {
		return nil, err
	}
	return &PairUpdateFiles{imgs, p, *w}, nil
}

// DeclareOutputs authenticates the original caller and declares the retained file descriptors in location order.
// Once a send begins, no copy or rebuild can retry it. Success neither uploads bytes nor proves the writer live.
func (b *PairUpdateFiles) DeclareOutputs(ctx context.Context, cred auth.Credential, limit int) error {
	if b == nil || b.output == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("missing admitted pair UPDATE files"))
	}
	return b.output.declare(ctx, cred, limit)
}

// ConfirmInventory authenticates the caller and checks this build's acknowledged declarations and stored files.
// It returns fresh inventory bytes and their reference, not a row validation receipt or a publication permit.
func (b *PairUpdateFiles) ConfirmInventory(ctx context.Context, cred auth.Credential, limit int) (model.ObjectRef, []byte, error) {
	if b == nil || b.output == nil {
		return model.ObjectRef{}, nil, errors.ErrInvalidArgument(ctx, errors.New("missing admitted pair UPDATE files"))
	}
	return b.output.confirm(ctx, cred, limit)
}
