package catalog

import (
	"cmp"
	"slices"
	"strings"

	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/blobname"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
)

// listingSource provides the same synchronous visitor contract as [blob.Store.List].
type listingSource interface {
	List(context.Context, string, func(blob.ObjectInfo) error) error
}

// RecentTableNames returns the distinct table names in up to depth snapshots, including one observed current
// head and its hash-linked parents, stopping early at genesis. Depth must be 1 through 64 and limit 1 through
// 4096 distinct names across the window. An overflow or unavailable parent returns no names. Order is by exact
// namespace, then name. A snapshot with more than limit tables is refused without copying its names. A one-snapshot
// inventory needs no cross-snapshot deduplication index. This window neither pins history nor inventories Blob directories.
// In particular, it does not prove that a table outside the window never existed or that any file can be deleted.
func (s *Store) RecentTableNames(ctx context.Context, depth, limit int) (immutable.Slice[model.TableName], error) {
	var zero immutable.Slice[model.TableName]
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if s == nil || s.control == nil || depth < 1 || depth > 64 || limit < 1 || limit > maxSweepCandidates {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("invalid table discovery history or name limit"))
	}
	if err := s.begin(ctx); err != nil {
		return zero, err
	}
	defer s.end()
	v, err := s.current(ctx)
	if err != nil {
		return zero, err
	}
	cur := v.view.Snapshot
	var seen map[model.TableName]bool
	var names []model.TableName
	for remaining := depth; ; remaining-- {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		tables := cur.GetTables()
		if tables.Len() > limit {
			return zero, exhausted(ctx, "table discovery history exceeds name limit")
		}
		last := remaining == 1 || cur.GetSequence() == 0
		if remaining == depth && tables.Len() != 0 {
			names = make([]model.TableName, 0, tables.Len())
		}
		if !last && seen == nil && tables.Len() != 0 {
			seen = make(map[model.TableName]bool, tables.Len())
		}
		for name := range tables.All() {
			if seen[name] {
				continue
			}
			if len(names) == limit {
				return zero, exhausted(ctx, "table discovery history exceeds name limit")
			}
			if !last {
				seen[name] = true
			}
			names = append(names, name)
		}
		if last {
			break
		}
		cur, _, err = s.parent(ctx, cur)
		if err != nil {
			return zero, err
		}
	}
	slices.SortFunc(names, func(a, b model.TableName) int {
		return cmp.Or(strings.Compare(a.Namespace(), b.Namespace()), strings.Compare(a.Name(), b.Name()))
	})
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	return immutable.NewSlice(names), nil
}

// errDiscoveryLimit identifies this visitor's own complete-list refusal, not a provider capacity error.
var errDiscoveryLimit = errors.New("managed discovery prefix exceeds its name limit")

// DiscoveryLimit reports only a direct discovery visitor overflow. A joined transport or listing-contract
// failure must not be interpreted as permission to continue an inventory by subdividing its prefix.
func DiscoveryLimit(err error) bool {
	e, ok := err.(errors.Error)
	return ok && e.Category == errors.CatResource && e.Type == errors.TypeResourceExhausted && e.Msg == errDiscoveryLimit
}

// OutputDirectory selects one managed table-attempt directory, not authority to change or remove its files.
type OutputDirectory struct {
	// Table names the table whose outputs are observed.
	Table model.TableName
	// Attempt identifies the transaction and its attempt number.
	Attempt model.AttemptKey
}

// DiscoverOutputs lists one known table and attempt directory for managed table files, without reading any body.
// Each table component is checked before constructing the directory and must be a single addressable Blob name
// segment. The scoped directory must leave room for a child name. The limit (1 through 4096) counts every
// listed name, including unrecognized names.
// Failure returns no partial list. The observations need not form a snapshot and say nothing about reachability,
// grace, or outstanding uploads. Only [Store.FenceDeletion] can seal candidates for deletion.
func (s *Store) DiscoverOutputs(ctx context.Context, d OutputDirectory, limit int) (immutable.Slice[model.ObjectRef], error) {
	var zero immutable.Slice[model.ObjectRef]
	if _, err := s.IcebergAttempt(ctx, d.Attempt); err != nil {
		return zero, err
	}
	if err := checkDiscoveryTable(ctx, d.Table); err != nil {
		return zero, err
	}
	return s.discoverPrefix(ctx, tableAttemptDir(d.Table, d.Attempt.Transaction(), d.Attempt.Attempt()), limit)
}

// DiscoverTableOutputs lists managed files across all attempts under one table name, even if the caller has no
// transaction inventory. Its bound and observation-only contract are those of [Store.DiscoverOutputs]. It does
// not identify other table directories or claim that a catalog table still exists with this name.
func (s *Store) DiscoverTableOutputs(ctx context.Context, table model.TableName, limit int) (immutable.Slice[model.ObjectRef], error) {
	if err := checkDiscoveryTable(ctx, table); err != nil {
		return immutable.Slice[model.ObjectRef]{}, err
	}
	return s.discoverPrefix(ctx, tableAttemptsDir(table), limit)
}

// DiscoverTablePartition nominates managed outputs of one named table whose transaction ID starts with tx.
// The literal prefix is 1 through 64 lowercase hex digits; ignored names sharing it count against the visit limit.
// A crowded prefix returns no partial list. The table need not still exist. Like [Store.DiscoverTableOutputs],
// this lists across attempts without deciding which objects a live writer, reader or snapshot still protects.
func (s *Store) DiscoverTablePartition(ctx context.Context, t model.TableName, tx string, n int) (immutable.Slice[model.ObjectRef], error) {
	if err := checkPartition(ctx, tx); err != nil {
		return immutable.Slice[model.ObjectRef]{}, err
	}
	if err := checkDiscoveryTable(ctx, t); err != nil {
		return immutable.Slice[model.ObjectRef]{}, err
	}
	return s.discoverPrefix(ctx, tableAttemptsDir(t)+tx, n)
}

// DiscoverManagedOutputs nominates files under the complete tables/ prefix, including those of tables no longer
// in the catalog. The caller needs no table or attempt inventory. The limit (1 through 4096) counts listed names
// across all tables before filtering; excess names return no partial list. This does not inspect result payloads,
// classify files as unreachable or authorize deletion. Only [Store.FenceDeletion] can seal the nominations.
func (s *Store) DiscoverManagedOutputs(ctx context.Context, limit int) (immutable.Slice[model.ObjectRef], error) {
	return s.discoverPrefix(ctx, "tables/", limit)
}

// DiscoverNamespacePrefix narrows [Store.DiscoverManagedOutputs] to namespaces starting with one literal,
// nonempty Blob name segment. Unlike [Store.DiscoverNamespaceOutputs], this can include several namespaces.
// The limit counts ignored names too; an overflow returns no nominations. It does not enumerate namespaces.
func (s *Store) DiscoverNamespacePrefix(ctx context.Context, prefix string, limit int) (immutable.Slice[model.ObjectRef], error) {
	if err := ctx.Err(); err != nil {
		return immutable.Slice[model.ObjectRef]{}, err
	}
	if !blobname.IsSegment(prefix) {
		return immutable.Slice[model.ObjectRef]{}, errors.ErrInvalidArgument(ctx, errors.New("invalid namespace prefix for output discovery"))
	}
	return s.discoverPrefix(ctx, "tables/"+prefix, limit)
}

// DiscoverNamespaceOutputs nominates files below one exact namespace directory without a table inventory.
// As in [Store.DiscoverManagedOutputs], ignored names count toward limit, overflow yields no nominations,
// and the list has no authority over deletion. The namespace must be a single addressable Blob name segment.
// Its scoped directory must leave room for a child name. A similarly prefixed namespace is never visited.
func (s *Store) DiscoverNamespaceOutputs(ctx context.Context, namespace string, limit int) (immutable.Slice[model.ObjectRef], error) {
	if err := ctx.Err(); err != nil {
		return immutable.Slice[model.ObjectRef]{}, err
	}
	if !blobname.IsSegment(namespace) {
		return immutable.Slice[model.ObjectRef]{}, errors.ErrInvalidArgument(ctx, errors.New("invalid namespace for output discovery"))
	}
	return s.discoverPrefix(ctx, "tables/"+namespace+"/", limit)
}

// DiscoverTablePrefix lists managed output nominations under one exact namespace whose table names start
// with prefix. Both inputs must be nonempty addressable Blob name segments. The prefix is literal, not a
// glob or a complete table name. As with [Store.DiscoverNamespaceOutputs], limit counts ignored names too.
// Separate prefix listings are not a consistent inventory. No listing authorizes deletion.
func (s *Store) DiscoverTablePrefix(ctx context.Context, namespace, prefix string, limit int) (immutable.Slice[model.ObjectRef], error) {
	if err := ctx.Err(); err != nil {
		return immutable.Slice[model.ObjectRef]{}, err
	}
	if !blobname.IsSegment(namespace) || !blobname.IsSegment(prefix) {
		return immutable.Slice[model.ObjectRef]{}, errors.ErrInvalidArgument(ctx, errors.New("invalid namespace or table name prefix"))
	}
	return s.discoverPrefix(ctx, "tables/"+namespace+"/"+prefix, limit)
}

// DiscoverResultPayloads lists canonical attempt result names under transactions/ without reading bodies or
// consulting transaction state. The limit (1 through 4096) counts all visited names, not just results. Failure
// returns no nominations. A listed result may still be live; only [Store.FenceDeletion] checks its eligibility.
func (s *Store) DiscoverResultPayloads(ctx context.Context, limit int) (immutable.Slice[model.ObjectRef], error) {
	return s.discoverPrefix(ctx, "transactions/", limit)
}

// DiscoverResultPartition lists result nominations whose transaction ID starts with prefix, from one to
// 64 lowercase hexadecimal digits. The limit counts every Blob name under the literal prefix, even if it is
// not a canonical result. Callers may subdivide a crowded prefix; a failed listing returns no partial results.
// Separate listings are not an atomic inventory. As with [Store.DiscoverResultPayloads], only a fence can
// establish eligibility. This neither enumerates table files nor changes the periodic sweep.
func (s *Store) DiscoverResultPartition(ctx context.Context, prefix string, limit int) (immutable.Slice[model.ObjectRef], error) {
	if err := checkPartition(ctx, prefix); err != nil {
		return immutable.Slice[model.ObjectRef]{}, err
	}
	return s.discoverPrefix(ctx, "transactions/"+prefix, limit)
}

// DiscoverAttemptResult nominates only the canonical result payload of a known attempt. The listing prefix
// is its full result name; suffix lookalikes consume capacity but are not results. No result body is opened.
// An empty list does not prove that the attempt failed or that a result cannot arrive later.
func (s *Store) DiscoverAttemptResult(ctx context.Context, key model.AttemptKey, limit int) (immutable.Slice[model.ObjectRef], error) {
	if err := ctx.Err(); err != nil {
		return immutable.Slice[model.ObjectRef]{}, err
	}
	if !hexText.MatchString(string(key.Transaction())) || key.Attempt() == 0 {
		return immutable.Slice[model.ObjectRef]{}, errors.ErrInvalidArgument(ctx, errors.New("invalid result transaction or attempt"))
	}
	return s.discoverPrefix(ctx, resultName(key.Transaction(), key.Attempt()), limit)
}

// checkPartition refuses cancellation or a noncanonical transaction-ID prefix before any listing.
func checkPartition(ctx context.Context, prefix string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !blobname.IsTransactionPrefix(prefix) {
		return errors.ErrInvalidArgument(ctx, errors.New("discovery partition requires a lowercase transaction ID prefix"))
	}
	return nil
}

// checkDiscoveryTable rejects cancellation and unaddressable components before copying names into a listing prefix.
func checkDiscoveryTable(ctx context.Context, table model.TableName) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !outputTable(table) {
		return errors.ErrInvalidArgument(ctx, errors.New("invalid table for output discovery"))
	}
	return nil
}

// discoverPrefix checks the composed storage prefix before listing, including the configured scope. Directory
// prefixes must leave room for a child name. Every visit counts against the bound before filtering.
// Only complete listings sample the visit count; a direct overflow increments its own counter instead.
func (s *Store) discoverPrefix(ctx context.Context, dir string, limit int) (immutable.Slice[model.ObjectRef], error) {
	var zero immutable.Slice[model.ObjectRef]
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if s == nil || s.control == nil || limit < 1 || limit > maxSweepCandidates {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("output discovery requires a store and bounded listing"))
	}
	full := s.layout.name(dir)
	var prefixErr error
	if parent, directory := strings.CutSuffix(full, "/"); directory {
		prefixErr = blobname.Prefix(parent)
	} else {
		prefixErr = blobname.Name(full)
	}
	if prefixErr != nil {
		return zero, errors.ErrInvalidArgument(ctx, prefixErr)
	}
	if err := s.begin(ctx); err != nil {
		return zero, err
	}
	defer s.end()
	var refs []model.ObjectRef
	var prev string
	var visits int
	err := checkedList(ctx, s.control, dir, func(info blob.ObjectInfo) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		rel, ok := s.layout.relative(info.Ref.Location)
		if !ok || !strings.HasPrefix(rel, dir) || rel <= prev || info.Ref.Size < 0 || !info.ETag.Valid() {
			return corrupt(ctx, "invalid or unordered attempt output listing")
		}
		if visits == limit {
			return errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errDiscoveryLimit)
		}
		visits++
		prev = rel
		if strings.HasPrefix(dir, "transactions/") {
			_, _, ok = resultOf(rel)
		} else {
			_, ok = managedRole(rel)
		}
		if ok {
			refs = append(refs, info.Ref)
		}
		return nil
	})
	if err != nil {
		if DiscoveryLimit(err) {
			s.discoveryOverflows.Add(ctx, 1)
		}
		return zero, err
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	s.discoveryNames.Record(ctx, int64(visits))
	return immutable.NewSlice(refs), nil
}
