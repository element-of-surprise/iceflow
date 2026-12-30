package tableio

import (
	"slices"
	"strings"

	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/required"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
)

// maxClosureObjects bounds distinct objects across all tables of one resolution.
const maxClosureObjects = 65536

// ClosureSource supplies reads within the resolver's configured scope. It need not support listing, writes or leases.
type ClosureSource interface {
	// Get opens one exact location under the caller's context. The resolver closes each returned non-nil body.
	Get(context.Context, string) (blob.Object, error)
}

// resolver walks catalog-selected tables serially using only its caller's scoped GET.
type resolver struct {
	get    objectGet
	scope  catalog.Scope
	limit  int
	budget closureOptions
}

// closureOptions bounds GET attempts and their total declared body lengths in one Resolve call.
// Zero values leave the original distinct-object and per-metadata-object limits unchanged.
type closureOptions struct {
	reads int
	bytes int64
}

// ClosureOption configures one resolver without changing a caller's storage or authority.
type ClosureOption func(closureOptions) (closureOptions, error)

// WithClosureBudget caps one resolution at reads logical Blob GET attempts and bytes of admitted body lengths.
// Both limits must be positive. A known native length above the remaining bytes is refused before a GET;
// an unknown length is checked on the response before reading. Repeated reads of the same manifest are charged again.
// Refusing any object discards the entire closure; it never truncates a selection or treats unverified objects as safe to delete.
func WithClosureBudget(reads int, bytes int64) ClosureOption {
	return func(o closureOptions) (closureOptions, error) {
		if reads <= 0 || bytes <= 0 {
			return o, errors.New("closure GET and byte budgets must be positive")
		}
		return closureOptions{reads: reads, bytes: bytes}, nil
	}
}

// resolveOptions applies closure options in order before a resolver is constructed.
func resolveOptions(options []ClosureOption) (closureOptions, error) {
	var o closureOptions
	for _, apply := range options {
		if apply == nil {
			return closureOptions{}, errors.New("nil closure option")
		}
		var err error
		o, err = apply(o)
		if err != nil {
			return closureOptions{}, err
		}
	}
	return o, nil
}

// NewClosureResolver constructs a read-only [catalog.ClosureResolver] for the supported Iceberg v2 and index
// formats. The caller supplies a GET source addressing exactly scope, a verified snapshot for each call and any
// required access and lifetime protection. Construction retains only the GET method and opens nothing.
// A typed-nil source is refused. Without [WithClosureBudget], GET count and aggregate body lengths have no separate ceilings.
func NewClosureResolver(ctx context.Context, s ClosureSource, scope catalog.Scope, options ...ClosureOption) (catalog.ClosureResolver, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if required.Missing(s) {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("closure resolution requires Blob storage"))
	}
	if err := scope.Validate(); err != nil {
		return nil, errors.ErrInvalidArgument(ctx, err)
	}
	budget, err := resolveOptions(options)
	if err != nil {
		return nil, errors.ErrInvalidArgument(ctx, err)
	}
	return resolver{get: s.Get, scope: scope, limit: maxClosureObjects, budget: budget}, nil
}

// Resolve selects every requested ID exactly once before I/O, then returns all verified objects in exact location
// order, or no objects on any error. A valid empty selection reads nothing. If the selected metadata roots and index
// manifests alone exceed the GET or known-byte budget, or any of them exceeds the retained-object size ceiling,
// no GET is sent. All selected root locations must match their managed table, role and constraint before the first
// GET. Earlier tables cannot spend the GETs or declared bytes needed for later tables' metadata and index roots,
// or the distinct-object slots needed for those roots. Within a table, earlier index runs likewise cannot
// spend GETs, declared bytes or object slots reserved for unopened index manifests. Serial reads reuse one private
// scratch buffer per call; retained metadata never borrows that buffer. Reads follow selection order; already ordered
// table closures need no further sorting when their boundary locations are ordered too. The resolver retains no result.
func (r resolver) Resolve(ctx context.Context, a catalog.ClosureArgs) (immutable.Slice[catalog.ClosureObject], error) {
	var zero immutable.Slice[catalog.ClosureObject]
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if a.Snapshot.GetID().IsZero() {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("closure requires a selected catalog snapshot"))
	}
	if a.Tables.Len() == 0 {
		return zero, nil
	}
	if a.Tables.Len() > r.limit {
		return zero, objectLimit(ctx)
	}
	selected := make(map[model.TableID]model.ImTable, a.Tables.Len())
	for _, id := range a.Tables.All() {
		if _, exists := selected[id]; exists || id.IsZero() {
			return zero, errors.ErrInvalidArgument(ctx, errors.New("zero or repeated table ID in closure selection"))
		}
		selected[id] = model.ImTable{}
	}
	found := 0
	for name, t := range a.Snapshot.GetTables().All() {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		id := t.GetID()
		if prev, wanted := selected[id]; wanted {
			if !prev.GetID().IsZero() || name != t.GetName() {
				return zero, manifestCorrupt(ctx, errors.New("ambiguous table identity in selected snapshot"))
			}
			selected[id] = t
			found++
		}
	}
	if found != len(selected) {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("requested table absent from selected snapshot"))
	}
	// Each selected table has a different validated name. The managed layout therefore makes the sets disjoint.
	var out []catalog.ClosureObject
	reader := closureReader{get: r.get}
	left, demand := r.budget, r.budget
	roots := a.Tables.Len()
	if left.reads > 0 {
		reader.left = &left
	}
	for _, id := range a.Tables.All() {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		t := selected[id]
		root := t.GetMetadata()
		if root.Size < 0 || root.Location == "" {
			return zero, errors.ErrInvalidArgument(ctx, errors.New("incomplete table metadata reference"))
		}
		if err := checkObjectLocation(ctx, r.scope, t.GetName(), root.Location, catalog.RoleIcebergMetadata, ""); err != nil {
			return zero, err
		}
		if root.Size > flatLimit || reader.left != nil && !demand.take(root.Size) {
			return zero, objectLimit(ctx)
		}
	}
	for _, id := range a.Tables.All() {
		t := selected[id]
		for _, idx := range t.GetIndexes().All() {
			if err := ctx.Err(); err != nil {
				return zero, err
			}
			size := idx.Manifest.Size
			if size < 0 || idx.Manifest.Location == "" || idx.ConstraintID == "" {
				return zero, manifestCorrupt(ctx, errors.New("incomplete index descriptor"))
			}
			if err := checkObjectLocation(ctx, r.scope, t.GetName(), idx.Manifest.Location, catalog.RoleIndexManifest, idx.ConstraintID); err != nil {
				return zero, indexReadError(ctx, err)
			}
			// A verified snapshot has one descriptor per constraint, with disjoint managed locations.
			if roots == r.limit || size > flatLimit || reader.left != nil && !demand.take(size) {
				return zero, indexReadError(ctx, objectLimit(ctx))
			}
			roots++
		}
	}
	left = demand
	reader.rootsReserved = reader.left != nil
	ordered := true
	for i, id := range a.Tables.All() {
		t := selected[id]
		roots -= 1 + t.GetIndexes().Len()
		part, err := tableObjects(ctx, &reader, r.scope, t, r.limit-len(out)-roots)
		if err != nil {
			return zero, err
		}
		if i == 0 {
			out = part
			continue
		}
		// Each successful part contains at least its metadata root.
		ordered = ordered && out[len(out)-1].Ref.Location < part[0].Ref.Location
		out = append(out, part...)
	}
	if !ordered {
		slices.SortFunc(out, func(a, b catalog.ClosureObject) int { return strings.Compare(a.Ref.Location, b.Ref.Location) })
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	return immutable.NewSlice(out), nil
}

// objectGet opens one immutable object; the caller closes every non-nil body, including one returned with an error.
type objectGet func(context.Context, string) (blob.Object, error)

// closureReader shares one optional GET and byte budget and one lazily allocated read buffer within a serial resolution.
type closureReader struct {
	get           objectGet
	left          *closureOptions
	rootsReserved bool
	scratch       []byte
}

// releaseRoot makes a preflighted root's GET and declared size available immediately before its own read.
func (r closureReader) releaseRoot(size int64) {
	if r.rootsReserved {
		r.left.reads++
		r.left.bytes += size
	}
}

// open refuses known excess demand before sending a GET and charges only the returned object's size.
// The caller closes every returned body, including one refused for exceeding the remaining byte budget.
func (r closureReader) open(ctx context.Context, loc string, size int64) (blob.Object, error) {
	if r.left == nil {
		return r.get(ctx, loc)
	}
	if r.left.reads == 0 || size > r.left.bytes {
		return blob.Object{}, objectLimit(ctx)
	}
	r.left.reads--
	obj, err := r.get(ctx, loc)
	if err == nil && obj.Ref.Size > r.left.bytes {
		return obj, objectLimit(ctx)
	}
	if err == nil && obj.Ref.Size >= 0 {
		r.left.bytes -= obj.Ref.Size
	}
	return obj, err
}
