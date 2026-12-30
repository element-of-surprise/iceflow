// Package integrity plans dependencies and enforces constraints on every mutation path.
package integrity

import (
	"maps"
	"math/bits"
	"slices"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/engine"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/index"
	"github.com/element-of-surprise/iceflow/service/internal/required"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/gostdlib/base/values/immutable"
)

type Limits struct {
	Constraints  int
	Dependencies int
	CascadeDepth int
	CascadeRows  uint64
	CascadeBytes int64
	ScanBytes    int64
}

type NewArgs struct {
	Compiler *compile.Compiler
	Engine   engine.Factory
	Indexes  *index.Manager
	Limits   Limits
}

// validate checks required providers and positive logical limits without opening a session or inspecting any table.
func (a NewArgs) validate() error {
	if a.Compiler == nil || required.Missing(a.Engine) || a.Indexes == nil {
		return errors.New("integrity validation requires a compiler, engine factory and index manager")
	}
	l := a.Limits
	if l.Constraints <= 0 || l.Dependencies <= 0 || l.CascadeDepth <= 0 || l.CascadeRows == 0 || l.CascadeBytes <= 0 || l.ScanBytes <= 0 {
		return errors.New("integrity validation limits must be positive")
	}
	return nil
}

type Validator struct{ args NewArgs }

// New borrows the declared dependencies without opening compute or checking any constraint. Construction is not
// evidence that an operation is valid, an index is usable or a transaction may publish.
func New(ctx context.Context, args NewArgs) (*Validator, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := args.validate(); err != nil {
		return nil, errors.ErrInvalidArgument(ctx, err)
	}
	return &Validator{args: args}, nil
}

// PlanArgs selects a frozen request and the unchanged catalog against which its dependencies must be derived.
type PlanArgs struct {
	// Base is the caller's authenticated, pinned snapshot. Plan does not acquire or extend its registration.
	Base model.ImCatalogSnapshot
	// Request is the frozen command input. Planning does not authenticate its principal.
	Request model.Request
}

type CheckArgs struct {
	Overlay      *model.Overlay
	Sets         model.EffectiveSets
	Registration model.Registration
	Operation    *pb.Operation
}

type Receipt struct {
	Definitions immutable.Map[model.TableID, model.Digest]
	Proof       model.ObjectRef
}

// Plan derives conservative sets for 1-64 DELETEs, UPDATEs and bounded inline APPENDs targeting one or two
// declared writers without declared reads, results or mode changes, or one [model.Request.ProjectionRead].
// The isolated, single-writer UPDATE, DELETE, mixed edit and APPEND sequence profiles may include local mode switches.
// Planning checks the named rules and requested modes, not pending rows or statement timing.
// Query-sourced APPENDs may occur in sequences selected by [model.Request.QueryEditTargets]. Every scanned
// source must be a declared reader and a target in that sequence.
// A single keyed MERGE may read a distinct declared source but must have a target with no incident foreign keys.
// A supported single-table schema edit requires an unindexed, constraint-free target without inbound foreign keys.
// For restore-only commands, only explicit UUID-matched targets are writers; incident FK peers are readers.
// The sets do not identify or protect historical roots. Restore admission still requires a separate [RestoreBinding].
// Dependencies bounds the catalog tables inspected and Constraints bounds their stored rules. Mutations inspect
// the full catalog and CascadeDepth bounds
// the shortest cascade distance. Read-only projections inspect only their distinct sources and have no writers.
// Every participant, including a check-only reader, gets its own definition digest.
// Other request shapes return UnsupportedOperation. Failure returns no partial sets. Plan performs no I/O, checks no
// rows, grants or ownership, and neither registers an intent nor authorizes execution.
func (v *Validator) Plan(ctx context.Context, args PlanArgs) (model.EffectiveSets, error) {
	var zero model.EffectiveSets
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if v == nil || v.args.Limits.Dependencies <= 0 || args.Base.GetID().IsZero() {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("planning requires a constructed validator and a base snapshot"))
	}
	if _, _, names, ok := args.Request.ProjectionRead(); ok {
		return v.args.Limits.projectionSets(ctx, args.Base, names)
	}
	reads, writes, err := v.args.Limits.planTables(ctx, args)
	if err != nil {
		return zero, err
	}
	defs := make(map[model.TableID]model.Digest, len(reads))
	for _, t := range args.Base.GetTables().All() {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		if _, ok := slices.BinarySearchFunc(reads, t.GetID(), model.TableID.Compare); !ok {
			continue
		}
		d, err := catalog.ConstraintSetDigest(ctx, t)
		if err != nil {
			return zero, err
		}
		defs[t.GetID()] = d
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	return model.EffectiveSets{Reads: immutable.NewSlice(reads), Writes: immutable.NewSlice(writes), Definitions: immutable.NewMap(defs)}, nil
}

// projectionSets binds the distinct sources selected by ProjectionRead without following foreign keys.
func (l Limits) projectionSets(ctx context.Context, base model.ImCatalogSnapshot, names [2]model.TableName) (model.EffectiveSets, error) {
	var zero model.EffectiveSets
	var sources []model.ImTable
	room := l.Constraints
	for i, name := range names {
		if name == (model.TableName{}) || i == 1 && name == names[0] {
			continue
		}
		if len(sources) == l.Dependencies {
			return zero, projectionLimit(ctx)
		}
		t, ok := base.GetTables().Get(name)
		if !ok || t.GetName() != name || t.GetID().IsZero() || len(sources) > 0 && sources[0].GetID() == t.GetID() {
			return zero, errors.ErrInvalidArgument(ctx, errors.New("absent or ambiguous projection source"))
		}
		if t.GetConstraints().Len() > room {
			return zero, projectionLimit(ctx)
		}
		room -= t.GetConstraints().Len()
		sources = append(sources, t)
	}
	ids := make([]model.TableID, 0, len(sources))
	defs := make(map[model.TableID]model.Digest, len(sources))
	for _, t := range sources {
		d, err := catalog.ConstraintSetDigest(ctx, t)
		if err != nil {
			return zero, err
		}
		ids = append(ids, t.GetID())
		defs[t.GetID()] = d
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	slices.SortFunc(ids, model.TableID.Compare)
	return model.EffectiveSets{Reads: immutable.NewSlice(ids), Definitions: immutable.NewMap(defs)}, nil
}

// projectionLimit refuses an over-budget projection without exposing a partial set.
func projectionLimit(ctx context.Context) error {
	return errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted,
		errors.Join(errors.New("projection sources exceed planning limits"), errors.ErrPermanent))
}

// planTables selects operation-specific discovery. In mixed sequences UPDATE and APPEND use the same validated FK
// inventory, but only UPDATE follows inbound actions. DELETE follows its separate ON DELETE actions.
func (l Limits) planTables(ctx context.Context, args PlanArgs) (reads, writes []model.TableID, err error) {
	if name, ok := args.Request.SchemaEditTarget(); ok {
		inventory := UpdateRuleLimits{Tables: l.Dependencies, Definitions: l.Constraints}
		t, err := inventory.schemaTarget(ctx, args.Base, name)
		if err != nil {
			return nil, nil, err
		}
		return []model.TableID{t.GetID()}, []model.TableID{t.GetID()}, nil
	}
	if m, ok := args.Request.SelectMerge(); ok {
		inventory := UpdateRuleLimits{Tables: l.Dependencies, Definitions: l.Constraints}
		t, err := inventory.mergeTarget(ctx, args.Base, m)
		if err != nil {
			return nil, nil, err
		}
		p, err := mergeParticipants(ctx, args.Base, t, m)
		return p.reads, p.writes, err
	}
	updates, deletes, appends, ok := args.Request.InlineEditTargets()
	if !ok {
		updates, deletes, appends, ok = args.Request.QueryEditTargets()
	}
	if !ok {
		for _, policy := range [...]updateMode{updateSequence, deleteSequence, mixedSequence, appendSequence, queryAppendSequence} {
			name, modes, match := policy.selectSequence(args.Request)
			if !match {
				continue
			}
			id, err := args.modeTarget(ctx, l, name, modes)
			if err != nil {
				return nil, nil, err
			}
			return []model.TableID{id}, []model.TableID{id}, nil
		}
		b, err := BindRestoreRequest(ctx, args.Request, args.Base, UpdateRuleLimits{Tables: l.Dependencies, Definitions: l.Constraints}, l.Dependencies)
		if err != nil {
			return nil, nil, err
		}
		return b.Rules.Reads, b.Writes, nil
	}
	if len(deletes) > 0 {
		t, err := l.deleteTargets(ctx, args.Base, deletes)
		if err != nil {
			return nil, nil, err
		}
		reads, writes = t.Reads, t.Writes
	}
	if len(updates) > 0 {
		up := UpdateSourceArgs{Snapshot: args.Base, Limits: UpdateRuleLimits{Tables: l.Dependencies, Definitions: l.Constraints},
			Participants: l.Dependencies, TableDepth: l.CascadeDepth}
		t, err := up.editTables(ctx, updates, appends)
		if err != nil {
			return nil, nil, err
		}
		reads, writes = unionTables(reads, t.Reads), unionTables(writes, t.Writes)
	} else if len(appends) > 0 {
		r, w, err := l.appendTables(ctx, args, appends)
		if err != nil {
			return nil, nil, err
		}
		reads, writes = unionTables(reads, r), unionTables(writes, w)
	}
	return reads, writes, nil
}

// modeTarget plans an isolated edit sequence, binding each explicit mode reference to the sole writer.
// No mode is installed; an IMMEDIATE transition still requires execution-time validation of pending changes.
func (a PlanArgs) modeTarget(ctx context.Context, l Limits, n model.TableName, modes []*pb.SetConstraintMode) (model.TableID, error) {
	t, ok := a.Base.GetTables().Get(n)
	if !ok || t.GetName() != n || t.GetID().IsZero() {
		return model.TableID{}, errors.ErrInvalidArgument(ctx, errors.New("absent or ambiguous edit sequence target"))
	}
	id := t.GetID()
	limits := UpdateRuleLimits{Tables: l.Dependencies, Definitions: l.Constraints}
	if err := limits.profile(ctx, a.Base, id, false); err != nil {
		return model.TableID{}, err
	}
	for _, mode := range modes {
		for _, ref := range mode.GetConstraints() {
			if ref.TableUuid != id.String() {
				return model.TableID{}, errors.ErrInvalidArgument(ctx, errors.New("mode change outside the selected edit sequence table"))
			}
			key := model.NewConstraintKey(id, ref.ConstraintId)
			if _, err := StatementCheck(ctx, key, t, ModeOverrides{key: mode.Mode}); err != nil {
				return model.TableID{}, err
			}
		}
	}
	return id, nil
}

// appendTables includes each target and its directly referenced parents for existence checks. Inserting a parent
// does not remove or update its keys, so inbound children neither participate nor induce further writes.
func (l Limits) appendTables(ctx context.Context, args PlanArgs, names []model.TableName) (reads, writes []model.TableID, err error) {
	if len(names) < 1 || len(names) > 2 {
		return nil, nil, errors.ErrInvalidArgument(ctx, errors.New("APPEND discovery requires one or two target names"))
	}
	writes = make([]model.TableID, 0, len(names))
	participants := make(map[model.TableID]bool, len(names))
	for _, name := range names {
		t, ok := args.Base.GetTables().Get(name)
		if !ok || t.GetName() != name || t.GetID().IsZero() || participants[t.GetID()] {
			return nil, nil, errors.ErrInvalidArgument(ctx, errors.New("absent or ambiguous APPEND target"))
		}
		writes = append(writes, t.GetID())
		participants[t.GetID()] = true
	}
	inventory := UpdateRuleLimits{Tables: l.Dependencies, Definitions: l.Constraints}
	if err := inventory.walk(ctx, args.Base, writes[0], func(link updateLink) {
		if slices.Contains(writes, link.child.Table()) {
			participants[link.parent.Table()] = true
		}
	}); err != nil {
		return nil, nil, err
	}
	reads = slices.SortedFunc(maps.Keys(participants), model.TableID.Compare)
	slices.SortFunc(writes, model.TableID.Compare)
	return reads, writes, nil
}

// unionTables consumes two owned UUID-sorted sets and returns their UUID-sorted union. If one input is a
// subset of the other, it returns the longer input without allocating. Disjoint ordered ranges need only a
// concatenation. For a singleton in an overlapping range, one binary search finds membership or its insertion point.
// For sparse inputs it locates subset members by binary search, then merges from the first missing ID.
// Neither input is modified.
func unionTables(x, y []model.TableID) []model.TableID {
	if len(x) < len(y) {
		x, y = y, x
	}
	if len(y) == 0 {
		return x
	}
	if x[len(x)-1].Compare(y[0]) < 0 {
		return slices.Concat(x, y)
	}
	if y[len(y)-1].Compare(x[0]) < 0 {
		return slices.Concat(y, x)
	}
	if len(y) == 1 {
		i, found := slices.BinarySearchFunc(x, y[0], model.TableID.Compare)
		if found {
			return x
		}
		return slices.Concat(x[:i], y, x[i:])
	}
	i, j := 0, 0
	if len(y) <= len(x)/bits.Len(uint(len(x))) {
		// Estimate search work from the number of remaining candidates and the binary search depth.
		for ; j < len(y); j++ {
			offset, found := slices.BinarySearchFunc(x[i:], y[j], model.TableID.Compare)
			i += offset
			if !found {
				break
			}
			i++
		}
	} else {
		for i < len(x) && j < len(y) {
			if x[i] == y[j] {
				j++
			} else if x[i].Compare(y[j]) > 0 {
				break
			}
			i++
		}
	}
	if j == len(y) {
		return x
	}
	out := make([]model.TableID, i, len(x)+len(y)-j)
	copy(out, x[:i])
	for i < len(x) && j < len(y) {
		switch n := x[i].Compare(y[j]); {
		case n < 0:
			out = append(out, x[i])
			i++
		case n > 0:
			out = append(out, y[j])
			j++
		default:
			out = append(out, x[i])
			i++
			j++
		}
	}
	out = append(out, x[i:]...)
	return append(out, y[j:]...)
}

func (v *Validator) Cascade(ctx context.Context, args CheckArgs) error   { panic("not implemented") }
func (v *Validator) Immediate(ctx context.Context, args CheckArgs) error { panic("not implemented") }
func (v *Validator) Final(ctx context.Context, args CheckArgs) (Receipt, error) {
	panic("not implemented")
}
func (v *Validator) SetMode(ctx context.Context, args CheckArgs, mode *pb.SetConstraintMode) error {
	panic("not implemented")
}
