package integrity

import (
	"slices"
	"strings"
	"uuid"

	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/index"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/tableio"
)

// RewriteIndexArgs names and bounds one local constraint index for a registered rewrite's private child.
type RewriteIndexArgs struct {
	// Constraint identifies a key on the admitted target.
	Constraint string
	// ManifestID and RunID name new outputs in the original rewrite attempt.
	ManifestID, RunID uuid.UUID
	// Rows and Keys bound the input rows and distinct encoded keys.
	Rows, Keys int
	// KeyBytes and ManifestBytes bound one key and the whole protobuf manifest in bytes.
	KeyBytes, ManifestBytes int
	// RunBuffer is caller-owned scratch; a successful nonempty index borrows its used prefix.
	RunBuffer []byte
}

// declaredIndex preserves the successful one-shot pass's build and exact inventory, not mutable public fields.
type declaredIndex struct {
	baselines []index.Baseline
	inventory model.ObjectRef
}

// files returns every original descriptor in global location order, borrowing the original payload buffers.
func (d declaredIndex) files() []catalog.IndexPayload {
	var out []catalog.IndexPayload
	for _, b := range d.baselines {
		out = append(out, b.Files()...)
	}
	slices.SortFunc(out, func(a, b catalog.IndexPayload) int { return strings.Compare(a.Ref.Location, b.Ref.Location) })
	return out
}

// validate rejects incomplete local output specifications before replaying the registered request.
func (a RewriteIndexArgs) validate(ctx context.Context) error {
	if a.Constraint == "" || a.ManifestID == uuid.Nil() || a.RunID == uuid.Nil() || a.Rows <= 0 || a.Keys <= 0 ||
		a.KeyBytes <= 0 || a.ManifestBytes <= 0 || len(a.RunBuffer) == 0 {
		return errors.ErrInvalidArgument(ctx, errors.New("rewrite index requires a constraint, file IDs and positive bounds"))
	}
	return nil
}

// BuildIndex replays the registered row operation under fresh READ and verifies the private child's rows against
// that result before indexing the child, using its new head but the replayed target's constraints. It returns no
// partial index. No candidate, declarations or receipt are changed, and no files are uploaded. Neither the local
// result nor its counts authorize a lookup or publication. The caller must continue to protect the writer.
func (b *RewriteBuild) BuildIndex(ctx context.Context, read RewriteRead, a RewriteIndexArgs) (*index.Baseline, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := a.validate(ctx); err != nil {
		return nil, err
	}
	run, cancel := context.WithDeadline(ctx, read.Deadline)
	defer cancel()
	child, err := b.indexChild(run, read)
	if err != nil {
		return nil, err
	}
	reg := b.writer.pin.Registration
	return a.baseline(run, child, model.NewAttemptKey(reg.Transaction, reg.Attempt))
}

// indexChild replays the original command and returns its verified native child with the protected key definitions.
func (b *RewriteBuild) indexChild(ctx context.Context, read RewriteRead) (tableio.FlatImageArgs, error) {
	if b == nil || b.output.store == nil {
		return tableio.FlatImageArgs{}, errors.ErrInvalidArgument(ctx, errors.New("index build needs the original registered rewrite"))
	}
	if b.writer.update.mode.ordered() && !b.writer.dropIndexes {
		return tableio.FlatImageArgs{}, errors.E(ctx, errors.CatRequest, errors.TypeUnsupportedOperation,
			errors.Join(errors.New("unindexed ordered writer cannot rebuild indexes"), errors.ErrPermanent))
	}
	p, err := b.replayChild(ctx, read)
	if err != nil {
		return tableio.FlatImageArgs{}, err
	}
	child := b.child
	child.Table = p.image.table.SetMetadata(child.Table.GetMetadata())
	return child, nil
}

// baseline scans the verified private child using this key's limits and scratch buffer.
func (a RewriteIndexArgs) baseline(ctx context.Context, child tableio.FlatImageArgs, key model.AttemptKey) (*index.Baseline, error) {
	return index.BuildLocalBaseline(ctx, index.BaselineArgs{Image: child, Attempt: key,
		Constraint: a.Constraint, ManifestID: a.ManifestID, RunID: a.RunID, Rows: a.Rows, Keys: a.Keys,
		KeyBytes: a.KeyBytes, ManifestBytes: a.ManifestBytes, RunBuffer: a.RunBuffer})
}

// DeclareIndexed replays the registered operation as in [RewriteBuild.BuildIndex], checks every local payload
// and the combined control byte limit, and spends the writer's sole declaration pass across both output kinds.
// It returns the built baseline only after observing all matching upload intents. A send failure cannot reset
// the guard or authorize a retry. No payload, receipt or candidate is published. The caller must protect the
// writer and leave RunBuffer untouched throughout the call and until it finishes using the returned bytes.
func (b *RewriteBuild) DeclareIndexed(ctx context.Context, read RewriteRead, a RewriteIndexArgs, limit int) (*index.Baseline, error) {
	set, err := b.DeclareIndexes(ctx, read, RewriteIndexes{[]RewriteIndexArgs{a}, limit})
	if err != nil {
		return nil, err
	}
	return &set[0], nil
}

// RewriteIndexes bounds one declaration pass over a native child and its rebuilt index outputs.
type RewriteIndexes struct {
	// Keys contains one to 64 per-key builds in ascending constraint ID order, with independent scratch buffers.
	Keys []RewriteIndexArgs
	// Limit bounds the encoded combined inventory, not each individual inventory.
	Limit int
}

// DeclareIndexes checks one replay of the original request, then rebuilds all listed keys from the same verified
// child. The keys must include every existing target descriptor. Only a successful one-shot declaration of every
// file returns baselines, in input order. Public descriptor fields are caller-owned; the caller must preserve
// all payload bytes and keep the writer protected. No payload upload, validation or commit is implied.
func (b *RewriteBuild) DeclareIndexes(ctx context.Context, read RewriteRead, a RewriteIndexes) ([]index.Baseline, error) {
	run, cancel := context.WithDeadline(ctx, read.Deadline)
	defer cancel()
	if b == nil || b.declared == nil || b.output.declarations == nil || a.Limit <= 0 || len(a.Keys) == 0 || len(a.Keys) > 64 {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("indexed declarations require a registered rewrite and positive control limit"))
	}
	p := b.output
	if err := proveCaller(run, p.store, p.cmd.Principal(), read.Credential); err != nil {
		return nil, err
	}
	if p.declarations.Load() != 0 {
		return nil, declarationSpent(run)
	}
	old := p.target.GetIndexes()
	pos := 0
	for i, k := range a.Keys {
		if err := k.validate(run); err != nil {
			return nil, err
		}
		if i > 0 && a.Keys[i-1].Constraint >= k.Constraint {
			return nil, errors.ErrInvalidArgument(run, errors.New("unordered or duplicate rebuild key"))
		}
		if pos < old.Len() && old.Get(pos).ConstraintID == k.Constraint {
			pos++
		}
	}
	if pos != old.Len() {
		return nil, errors.ErrInvalidArgument(run, errors.New("rebuild misses a base index"))
	}
	child, err := b.indexChild(run, read)
	if err != nil {
		return nil, err
	}
	reg := b.writer.pin.Registration
	key := model.NewAttemptKey(reg.Transaction, reg.Attempt)
	d := declaredIndex{baselines: make([]index.Baseline, 0, len(a.Keys))}
	for _, k := range a.Keys {
		idx, err := k.baseline(run, child, key)
		if err != nil {
			return nil, err
		}
		d.baselines = append(d.baselines, *idx)
	}
	inv, err := p.attempt.CheckRebuiltFiles(run, catalog.IndexedFiles{Index: d.files(), Native: p.files, Limit: a.Limit})
	if err != nil {
		return nil, err
	}
	if err := p.declareFiles(run, declarationIndexed, inv); err != nil {
		return nil, err
	}
	d.inventory = inv.Ref
	b.declared.Store(&d)
	return slices.Clone(d.baselines), nil
}

// ValidateIndexed verifies every originally declared index against a fresh replay of the registered rewrite and
// checks all combined outputs against their stored declarations and payloads. This path supports an isolated
// UPDATE, a supported self-FK UPDATE (including its bounded one-hop cascade), a registered parent or child
// UPDATE with one read-only FK peer, a scan-mode ordered sequence on one isolated target, or a registered keyed MERGE over
// inline rows or a distinct read-only source. Its data-mode receipt binds the new head and entire rebuilt set.
// The caller must maintain both holds and keep the original index buffers unchanged
// through validation. It writes no control and does not commit.
func (b *RewriteBuild) ValidateIndexed(ctx context.Context, a RewriteRead, limit int) (*ValidatedRewrite, error) {
	if b == nil || b.declared == nil || limit <= 0 {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("indexed validation requires an original build and positive control limit"))
	}
	d := b.declared.Load()
	if d == nil {
		return nil, errors.E(ctx, errors.CatConflict, errors.TypePreconditionFailed, errors.New("no successful combined declaration on this build"))
	}
	req := b.writer.writer.request
	_, update := req.SingleUpdateTarget()
	ordered := b.writer.dropIndexes && b.writer.update.mode.ordered()
	merge, selected := req.SelectMerge()
	if !ordered && !update && !selected {
		return nil, errors.E(ctx, errors.CatRequest, errors.TypeUnsupportedOperation,
			errors.Join(errors.New("unsupported row operation for indexed validation"), errors.ErrPermanent))
	}
	run, cancel := context.WithDeadline(ctx, a.Deadline)
	defer cancel()
	rows, err := b.replayChild(run, a)
	if err != nil {
		return nil, err
	}
	if !ordered && !update && !merge.Inline && (rows.peer.GetID().IsZero() || rows.peer.GetID() == rows.image.table.GetID()) {
		return nil, errors.E(ctx, errors.CatRequest, errors.TypeUnsupportedOperation,
			errors.Join(errors.New("indexed MERGE receipt requires a distinct read-only source"), errors.ErrPermanent))
	}
	child := b.child
	head := child.Table.GetMetadata()
	child.Table = rows.image.table.SetMetadata(head)
	refs := make([]model.IndexRef, 0, len(d.baselines))
	for _, baseline := range d.baselines {
		ref, err := baseline.CheckImage(run, child)
		if err != nil {
			return nil, err
		}
		refs = append(refs, ref)
	}
	return b.output.rowReceipt(run, head, limit, rows, &indexValidation{refs, d})
}

// indexValidation pairs the independently verified descriptor with the declaration whose exact inventory must match.
type indexValidation struct {
	refs     []model.IndexRef
	declared *declaredIndex
}
