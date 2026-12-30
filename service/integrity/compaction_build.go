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

// CompactionBuild owns private copies of one verified replacement graph and its writer association.
type CompactionBuild struct {
	maintenanceFiles
	child tableio.FlatImageArgs
	small int64
}

// maintenanceFiles holds a registered writer and its privately owned output files in inventory order.
type maintenanceFiles struct {
	writer  MaintenanceWriter
	files   []catalog.IcebergOutputFile
	attempt catalog.IcebergAttempt
}

// rewriteFiles associates privately verified outputs with a single target, native attempt and catalog writer.
// Only a command-specific builder may create one after checking its own native and constraint semantics.
type rewriteFiles struct {
	store        *catalog.Store
	cmd          model.FrozenCommand
	base         catalog.View
	target       model.ImTable
	binding      catalog.ExecutionPlan
	pin          catalog.Pinned
	identity     catalog.Identity
	ticket       model.PublicationTicket
	declarations *atomic.Uint32
	files        []catalog.IcebergOutputFile
	attempt      catalog.IcebergAttempt
}

// rewrite preserves the exact maintenance command, execution and shared one-shot declaration guard.
func (b maintenanceFiles) rewrite() rewriteFiles {
	w := b.writer
	p := w.plan
	return rewriteFiles{p.store, p.cmd, p.base, p.target, p.binding, w.pin, w.identity, w.ticket, w.declarations, b.files, b.attempt}
}

// BindCompaction verifies the proposed native graph under [MaintenanceWriter.RecheckCompaction], then owns
// independent copies of its bounded bytes. The caller must not modify child during this call. Only its new
// metadata reference is taken from the proposed table; all other catalog state comes from the registered base.
// No file is declared or uploaded, and this binding does not extend the lifetime of either writer hold.
func (w *MaintenanceWriter) BindCompaction(ctx context.Context, a MaintenanceRead, small int64, child tableio.FlatImageArgs) (*CompactionBuild, error) {
	if err := w.RecheckCompaction(ctx, a, small, child); err != nil {
		return nil, err
	}
	reg := w.pin.Registration
	names, err := w.plan.store.IcebergAttempt(ctx, model.NewAttemptKey(reg.Transaction, reg.Attempt))
	if err != nil {
		return nil, err
	}
	b := &CompactionBuild{maintenanceFiles: maintenanceFiles{writer: *w, attempt: names}, small: small,
		child: tableio.FlatImageArgs{Scope: child.Scope, Table: w.plan.target.SetMetadata(child.Table.GetMetadata())}}
	for _, o := range child.Objects {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		o.Bytes = slices.Clone(o.Bytes)
		b.child.Objects = append(b.child.Objects, o)
		b.files = append(b.files, catalog.IcebergOutputFile{Table: w.plan.target.GetName(), Object: o.Object, Bytes: o.Bytes})
	}
	slices.SortFunc(b.files, func(x, y catalog.IcebergOutputFile) int {
		return strings.Compare(x.Object.Ref.Location, y.Object.Ref.Location)
	})
	return b, nil
}

// DeclareOutputs reauthenticates, checks the bounded local inventory and makes one ordered declaration pass.
// Each writer shares that single pass across every binding, even after an uncertain send. This writes only
// upload intents, not payloads. An error is not proof of absence and does not permit replay.
func (b *CompactionBuild) DeclareOutputs(ctx context.Context, cred auth.Credential, limit int) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if b == nil || b.writer.declarations == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("missing admitted compaction build"))
	}
	return b.rewrite().declare(ctx, cred, limit)
}

// declare checks the exact files and spends the writer's only declaration pass before any send.
func (b rewriteFiles) declare(ctx context.Context, cred auth.Credential, limit int) error {
	if err := proveCaller(ctx, b.store, b.cmd.Principal(), cred); err != nil {
		return err
	}
	ref, raw, err := checkedInventory(ctx, b.attempt, b.files, limit)
	if err != nil {
		return err
	}
	return b.declareFiles(ctx, declarationNative, catalog.IndexedInventory{Ref: ref, Bytes: raw, Files: b.files})
}

// declarationNative and declarationIndexed distinguish the writer's mutually exclusive one-shot inventories.
const (
	declarationNative uint32 = iota + 1
	declarationIndexed
)

// declareFiles spends the original writer's only declaration pass before any send, including on an uncertain reply.
func (b rewriteFiles) declareFiles(ctx context.Context, mode uint32, inventory catalog.IndexedInventory) error {
	if !b.declarations.CompareAndSwap(0, mode) {
		return declarationSpent(ctx)
	}
	return (declarationPass{b.store, b.pin.Registration, inventory.Files}).record(ctx, inventory.Ref, inventory.Bytes)
}

// declarationSpent refuses replay after any pass wins the guard, even if none of its intents can be observed yet.
func declarationSpent(ctx context.Context) error {
	return errors.E(ctx, errors.CatConflict, errors.TypePreconditionFailed,
		errors.Join(errors.New("writer already started output declarations"), errors.ErrPermanent))
}
