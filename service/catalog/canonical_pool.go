package catalog

import (
	"strings"

	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/blobname"
	dependency "github.com/element-of-surprise/iceflow/service/internal/required"
	"github.com/element-of-surprise/iceflow/service/model"
)

// canonicalDispatchName is the reserved layout-relative top-level segment of a canonically bound provider pool. No
// catalog layout name begins with it: those begin with a fixed counted or table prefix. Provider bytes beneath it are
// outside the counted inventory, and scopes nested beneath it are refused.
const canonicalDispatchName = "dispatch"

// canonicalPoolRoot is the fixed layout-relative name of every canonically bound pool root. Its cells are this name
// followed by ".cells/<transaction>.pb". Its final segment has none of the managed table output suffixes.
const canonicalPoolRoot = canonicalDispatchName + "/pool"

// canonicalPool returns the canonically bound identity pool of a scope. The provider root is derived from the scope,
// never supplied by the caller. It calls clients exactly once, and only after every check passes, for the recovery
// client: the provider records use that client directly and its target reads, writes and leases use it through a
// canonicalView, so they share its backend. Each attachment's clients come from the same factory through
// bindCanonical, which accepts no caller client. It performs no I/O and never provisions, repairs or resets a root: a
// missing, misbound or differently funded root fails on first use. It refuses a scope prefix entering the reserved
// provider, counted or managed table namespace, or leaving no room for the longest name.
//
// clients must return a fresh trusted client confined to exactly scope's container and prefix in Scope.Account on
// every call, each of the same backend; no Blob client reports its account, so that binding is the caller's. The pool
// keeps clients and never closes what it returns. Construction does not prove exclusive provider credentials or
// exclude bypass writers, including clients of an enclosing scope.
func canonicalPool(ctx context.Context, clients func() blob.Store, scope Scope, capacity int64) (scopeCells, error) {
	if err := ctx.Err(); err != nil {
		return scopeCells{}, err
	}
	if err := scope.Validate(); err != nil {
		return scopeCells{}, errors.ErrInvalidArgument(ctx, err)
	}
	if clients == nil || capacity <= 0 {
		return scopeCells{}, errors.ErrInvalidArgument(ctx, errors.New("canonical pool requires a client factory and positive capacity"))
	}
	if err := canonicalTopology(scope); err != nil {
		return scopeCells{}, errors.ErrInvalidArgument(ctx, err)
	}
	store := clients()
	if dependency.Missing(store) {
		return scopeCells{}, errors.ErrInvalidArgument(ctx, errors.New("canonical pool client factory returned no client"))
	}
	l := newLayout(scope)
	return scopeCells{cells: store, targets: canonicalView{store: store, layout: l}, root: l.location(canonicalPoolRoot),
		scope: scope, capacity: capacity, bound: true, clients: clients}, nil
}

// canonicalTopology refuses a scope beneath any possible ancestor's provider, counted or managed table trees, even
// if no ancestor exists yet. Otherwise independent roots might grant against overlapping inventories or a nested
// catalog pointer might look like a collectible index manifest. Every supported target must also fit before enrollment.
func canonicalTopology(scope Scope) error {
	if scope.Prefix != "" {
		for segment := range strings.SplitSeq(scope.Prefix, "/") {
			if segment == canonicalDispatchName {
				return errors.New("scope prefix enters a reserved provider namespace")
			}
			if segment == "tables" {
				return errors.New("scope prefix enters a managed table namespace")
			}
			for _, prefix := range countedPrefixes() {
				top, _, _ := strings.Cut(prefix, "/")
				if segment == top {
					return errors.New("scope prefix enters a counted catalog namespace")
				}
			}
		}
	}
	l := newLayout(scope)
	for _, loc := range canonicalLocations(scope) {
		if _, ok := l.relative(loc); !ok {
			return errors.New("scope prefix leaves no room for a canonical provider or target name")
		}
	}
	return nil
}

// canonicalLocations returns the canonical location of every name that a canonically bound pool's provider records,
// recovery, and its attachments' supported writes, enrollments and leases can address in scope. It builds each with the
// helper those paths use and the widest identifier each accepts: a 64-character transaction or roots digest, a UUID
// snapshot and the first attempt, the only attempt those writes reach. Its longest name is the first read's durable
// upload declaration. It excludes caller-chosen Get and List locations, which fail on their own.
func canonicalLocations(scope Scope) []string {
	l := newLayout(scope)
	p := scopeCells{root: l.location(canonicalPoolRoot), scope: scope}
	digest := strings.Repeat("f", 64)
	tx := model.TransactionID(digest)
	locs := []string{p.root, p.slot(tx).cell}
	for _, name := range [...]string{currentName, lifetimesName, publicationName, rootsName(digest), snapshotName(model.SnapshotID{}),
		identityName(tx), statusName(tx), intentName(tx, 1), p.readName(tx, readUpload), p.readName(tx, readResult)} {
		locs = append(locs, l.location(name))
	}
	return locs
}

// bindCanonical checks the catalog's attachment policy and attaches a fresh client from the canonical pool's own
// factory, without I/O. It accepts no caller client: every provider record, target read, write and lease of the
// attachment uses that one client, the targets through a canonicalView, so its lease history is its own while its
// effects land on the domain's backend. It refuses a pool that is not canonically bound. Neither an incarnation nor
// the factory proves deployment identity, and closing the attachment does not close the client.
func (d *identityDomain) bindCanonical(ctx context.Context, args ControlAttachArgs) (*dispatchClient, error) {
	if err := d.checkAttach(ctx, args); err != nil {
		return nil, err
	}
	if !d.pool.bound || d.pool.clients == nil {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("canonical catalog attachment requires a canonically bound pool"))
	}
	target := d.pool.clients()
	if dependency.Missing(target) {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("canonical pool client factory returned no client"))
	}
	c := d.attach()
	c.pool.cells = target
	c.pool.targets = canonicalView{store: target, layout: newLayout(d.pool.scope)}
	return &dispatchClient{identityClient: c, incarnation: args.Incarnation}, nil
}

// providerName reports whether a layout-relative name is a canonical provider record of this scope or of a scope
// nested in it: anything in this scope's reserved namespace, or a nested pool's root or one of its cells. No catalog
// layout name has either nested shape: managed outputs carry other suffixes and index files lie one directory deeper.
func providerName(rel string) bool {
	if rel == canonicalDispatchName || strings.HasPrefix(rel, canonicalDispatchName+"/") {
		return true
	}
	nested := "/" + rel
	if strings.HasSuffix(nested, "/"+canonicalPoolRoot) {
		return true
	}
	dir := nested[:strings.LastIndexByte(nested, '/')]
	return strings.HasSuffix(dir, "/"+canonicalPoolRoot+".cells")
}

// canonicalView confines one trusted Blob client to a scope's catalog names. It reports every provider name, as
// providerName defines it, as absent, omits it from listings and refuses to write, delete or lease it, so provider
// records are never table, seed or control data. It requires canonical az:// locations or layout-relative names
// beneath the scope prefix and passes only the canonical location on. A malformed, out-of-scope, out-of-prefix or
// unordered listing entry, or an object read from another location, fails rather than being skipped. It adds no
// authority: the client's own credentials, leases and limits apply, and a client of the same backend outside this
// view can still reach provider names.
type canonicalView struct {
	store  blob.Store
	layout layout
}

// location returns the canonical location of a target and whether it is a provider name. It refuses a location
// outside the scope, a non-canonical az:// location and a relative name the layout cannot address exactly.
func (v canonicalView) location(ctx context.Context, location string) (string, bool, error) {
	rel, ok := v.layout.target(location)
	if !ok {
		return "", false, errors.ErrInvalidArgument(ctx, errors.New("location is not a catalog name of the canonical scope"))
	}
	return v.layout.location(rel), providerName(rel), nil
}

// hiddenProvider is the error for a provider name that a read or listing must not reveal.
func hiddenProvider(ctx context.Context) error {
	return errors.E(ctx, errors.CatStorage, errors.TypeNotFound, errors.New("catalog object not found"))
}

// reservedProvider is the error for a write, delete or lease on a provider name.
func reservedProvider(ctx context.Context) error {
	return unsupported(ctx, "canonical provider records are not catalog objects")
}

// Get opens the object at location, or reports a provider name as not found without I/O. Only a successful read
// of that location transfers a body. A refused body is closed without reading, preserving any cleanup failure, and
// version metadata beside a missing-object rejection is not discarded as if it confirmed absence.
func (v canonicalView) Get(ctx context.Context, location string) (blob.Object, error) {
	loc, provider, err := v.location(ctx, location)
	switch {
	case err != nil:
		return blob.Object{}, err
	case provider:
		return blob.Object{}, hiddenProvider(ctx)
	}
	obj, err := v.store.Get(ctx, loc)
	if err != nil {
		return blob.Object{Timing: obj.Timing}, failedGet(ctx, loc, obj, err)
	}
	if err := checkResponseBody(ctx, obj, loc); err != nil {
		return blob.Object{}, err
	}
	if obj.Ref.Location != loc {
		err := corrupt(ctx, "Blob client returned another object than the one requested")
		return blob.Object{}, errors.Join(err, obj.Body.Close())
	}
	return obj, nil
}

// Put writes a catalog object and refuses a provider name without I/O.
func (v canonicalView) Put(ctx context.Context, args blob.PutArgs) (blob.WriteResult, error) {
	loc, provider, err := v.location(ctx, args.Location)
	switch {
	case err != nil:
		return blob.WriteResult{}, err
	case provider:
		return blob.WriteResult{}, reservedProvider(ctx)
	}
	args.Location = loc
	return v.store.Put(ctx, args)
}

// Delete forwards a conditional delete of a catalog object and refuses a provider name without I/O.
func (v canonicalView) Delete(ctx context.Context, location string, tag blob.ETag) error {
	loc, provider, err := v.location(ctx, location)
	switch {
	case err != nil:
		return err
	case provider:
		return reservedProvider(ctx)
	}
	return v.store.Delete(ctx, loc, tag)
}

// List visits the client's listing beneath prefix, an empty, layout-relative or canonical az:// prefix within the
// scope, omitting provider names. Every entry must be a canonical location beneath the scope and prefix, in strictly
// increasing name order, with a valid strong ETag and a nonnegative size; otherwise List fails with CorruptMetadata after the
// entries before it. A visitor's error stops a conforming listing and is returned unchanged. Cancellation is checked
// before dispatch, before delivering each entry and before accepting success; it cannot preempt a blocked backend.
func (v canonicalView) List(ctx context.Context, prefix string, visit func(blob.ObjectInfo) error) error {
	if visit == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("listing requires a visitor"))
	}
	want, err := v.relativePrefix(ctx, prefix)
	if err != nil {
		return err
	}
	var prev string
	return checkedList(ctx, v.store, prefix, func(info blob.ObjectInfo) error {
		rel, ok := v.layout.relative(info.Ref.Location)
		if !ok || !strings.HasPrefix(rel, want) || rel <= prev || !info.ETag.Valid() || info.Ref.Size < 0 {
			return corrupt(ctx, "invalid, out-of-scope or unordered catalog listing entry")
		}
		prev = rel
		if providerName(rel) {
			return nil
		}
		return visit(info)
	})
}

// relativePrefix returns the layout-relative form of a List prefix. A canonical az:// prefix must be escaped exactly
// and lie beneath the scope prefix's boundary slash. Both input forms must pass the Blob adapter's listing checks.
func (v canonicalView) relativePrefix(ctx context.Context, prefix string) (string, error) {
	name, err := blobname.ListPrefix(v.layout.scope.Container, v.layout.base, prefix)
	if err != nil {
		return "", errors.ErrInvalidArgument(ctx, err)
	}
	return name[len(v.layout.base):], nil
}

// AcquireLease makes one acquisition request on a catalog object and refuses a provider name without I/O.
func (v canonicalView) AcquireLease(ctx context.Context, args blob.LeaseArgs) (blob.Time, error) {
	loc, provider, err := v.location(ctx, args.Location)
	switch {
	case err != nil:
		return blob.Time{}, err
	case provider:
		return blob.Time{}, reservedProvider(ctx)
	}
	args.Location = loc
	return v.store.AcquireLease(ctx, args)
}

// RenewLease renews this client's lease on a catalog object and refuses a provider name without I/O.
func (v canonicalView) RenewLease(ctx context.Context, location string, id blob.LeaseID) (blob.Time, error) {
	loc, provider, err := v.location(ctx, location)
	switch {
	case err != nil:
		return blob.Time{}, err
	case provider:
		return blob.Time{}, reservedProvider(ctx)
	}
	return v.store.RenewLease(ctx, loc, id)
}

// ReleaseLease releases this client's lease on a catalog object and refuses a provider name without I/O.
func (v canonicalView) ReleaseLease(ctx context.Context, location string, id blob.LeaseID) error {
	loc, provider, err := v.location(ctx, location)
	switch {
	case err != nil:
		return err
	case provider:
		return reservedProvider(ctx)
	}
	return v.store.ReleaseLease(ctx, loc, id)
}
