package integrity

import (
	"maps"
	"slices"
	"strings"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// deleteScope is a caller-owned conservative table inventory for one delete on an unchanged, caller-pinned catalog.
// reads includes every possible write target. When requested, rules contains each inbound FK of those targets in UUID order.
// It contains no row decisions, definition digests, credentials or grants.
type deleteScope struct {
	reads, writes map[model.TableID]bool
	rules         []DeleteRule
}

// discoveryLimits bounds all catalog tables and stored definitions inspected (including unrelated tables),
// distinct participating tables and shortest CASCADE distance from the delete target.
type discoveryLimits struct {
	tables, definitions, participants, depth int
}

// DeleteSourceArgs selects one operation for metadata-only dependency discovery.
type DeleteSourceArgs struct {
	// Snapshot is the authenticated catalog on which the operation will be analyzed.
	Snapshot model.ImCatalogSnapshot
	// Request is the frozen transaction request, not a caller-supplied list of source IDs.
	Request model.Request
	// Operation is the zero-based index of the DELETE.
	Operation int
	// Limits supplies the same catalog traversal bounds used by the row analysis.
	Limits DeleteSelectionLimits
}

// RequestDeleteSources returns the UUID-sorted, caller-owned read sources for the first mutation, a DELETE at Operation.
// The caller supplies an authenticated, unchanged snapshot. The set includes the target, transitive CASCADE targets
// and all their inbound check-only tables, without inspecting rows. Only the table, definition, participant and
// table-depth limits apply. Failure returns no sources. The list excludes sources of any preceding queries or later
// operations; it is not a transaction read or write set, a pin, an authorization decision or a validation receipt.
func RequestDeleteSources(ctx context.Context, a DeleteSourceArgs) ([]model.TableID, error) {
	tables, err := RequestDeleteTables(ctx, a)
	return tables.Reads, err
}

// DeleteTables lists one DELETE's row-independent participants, not an execution plan or a grant.
type DeleteTables struct {
	// Reads are the target, potential cascade targets and their inbound check-only tables, in UUID order.
	Reads []model.TableID
	// Writes are the target and all tables reachable through inbound ON DELETE CASCADE edges, in UUID order.
	// This subset of Reads has independent storage. An unmatched predicate does not remove a potential writer.
	Writes []model.TableID
}

// RequestDeleteTables derives the tables for the first mutation, a DELETE at Operation, from its named target
// and the caller's unchanged, authenticated snapshot, before inspecting any rows. It returns caller-owned slices;
// invalid input, cancellation or a discovery limit returns neither list. These are dependencies of this operation
// only, not the transaction's effective sets: caller queries, result projections, other operations, definition
// digests, permissions and common ownership are not resolved here.
func RequestDeleteTables(ctx context.Context, a DeleteSourceArgs) (DeleteTables, error) {
	if err := ctx.Err(); err != nil {
		return DeleteTables{}, err
	}
	id, err := (selectedDelete{a.Request, a.Operation}).target(ctx, a.Snapshot)
	if err != nil {
		return DeleteTables{}, err
	}
	lim := a.Limits.discovery()
	graph, err := lim.inbound(ctx, a.Snapshot, id)
	if err != nil {
		return DeleteTables{}, err
	}
	scope, err := graph.walk(ctx, id, lim, false)
	if err != nil {
		return DeleteTables{}, err
	}
	return scope.tables(ctx)
}

// tables projects the scope to independent, UUID-sorted read and write sets.
func (scope *deleteScope) tables(ctx context.Context) (DeleteTables, error) {
	tables := DeleteTables{Reads: slices.SortedFunc(maps.Keys(scope.reads), model.TableID.Compare),
		Writes: make([]model.TableID, 0, len(scope.writes))}
	for _, id := range tables.Reads {
		if scope.writes[id] {
			tables.Writes = append(tables.Writes, id)
		}
	}
	if err := ctx.Err(); err != nil {
		return DeleteTables{}, err
	}
	return tables, nil
}

// discovery selects just the catalog traversal bounds used before and during DELETE analysis.
func (l DeleteSelectionLimits) discovery() discoveryLimits {
	return discoveryLimits{l.Tables, l.Definitions, l.Participants, l.TableDepth}
}

// valid reports whether the bounds permit discovery of at least the target with no constraints.
func (l discoveryLimits) valid() bool {
	return l.tables >= 1 && l.definitions >= 0 && l.participants >= 1 && l.depth >= 0
}

// discoverDelete computes table dependencies before accessing any rows. Its caller supplies an already validated,
// authenticated snapshot with no prospective definition changes. Only CASCADE recurses; RESTRICT and NO ACTION
// retain their distinct check obligations, even if a different path also selects the child for writing.
// No schema hydration, key binding, row I/O or authorization runs here. It inspects scalar projections only.
// Invalid limits, absent targets, ambiguous identities and unresolved FK parents (even on unrelated tables)
// are InvalidArgument. Exceeding a bound is permanent ResourceExhausted. Errors return no inventory.
// The result is not a transaction plan and cannot authorize admission or publication.
func discoverDelete(ctx context.Context, s model.ImCatalogSnapshot, root model.TableID, lim discoveryLimits) (*deleteScope, error) {
	inbound, err := lim.inbound(ctx, s, root)
	if err != nil {
		return nil, err
	}
	return inbound.walk(ctx, root, lim, true)
}

// deleteGraph indexes inbound references from one bounded catalog inventory.
type deleteGraph map[model.TableID][]DeleteRule

// inbound checks the inventory and the requested root before indexing every inbound rule. Identity maps are sized
// from the actual bounded table and definition counts, not from configured maxima.
func (lim discoveryLimits) inbound(ctx context.Context, s model.ImCatalogSnapshot, root model.TableID) (deleteGraph, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if root.IsZero() || !lim.valid() {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("delete discovery requires a target and valid limits"))
	}
	if s.GetTables().Len() > lim.tables {
		return nil, deleteLimit(ctx)
	}
	byID := make(map[string]model.TableID, s.GetTables().Len())
	room := lim.definitions
	for name, t := range s.GetTables().All() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		id := t.GetID()
		key := id.String()
		if id.IsZero() || name != t.GetName() || !byID[key].IsZero() {
			return nil, errors.ErrInvalidArgument(ctx, errors.New("ambiguous delete discovery table"))
		}
		byID[key] = id
		if room >= 0 {
			room -= t.GetConstraints().Len()
		}
	}
	if byID[root.String()] != root {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("delete discovery target absent"))
	}
	if room < 0 {
		return nil, deleteLimit(ctx)
	}
	inbound := make(deleteGraph)
	definitions := make(map[string]bool, lim.definitions-room)
	for _, t := range s.GetTables().All() {
		for _, c := range t.GetConstraints().All() {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			id := c.ID()
			if id == "" || definitions[id] {
				return nil, errors.ErrInvalidArgument(ctx, errors.New("missing or ambiguous stored constraint identity"))
			}
			definitions[id] = true
			parent, action, ok := c.DeleteReference()
			if !ok {
				continue
			}
			link := DeleteRule{model.NewConstraintKey(t.GetID(), id), byID[parent], action}
			if link.Parent.IsZero() {
				return nil, errors.ErrInvalidArgument(ctx, errors.New("delete discovery parent absent"))
			}
			switch action {
			case pb.ReferenceAction_REFERENCE_ACTION_CASCADE, pb.ReferenceAction_REFERENCE_ACTION_RESTRICT, pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION:
			default:
				return nil, errors.ErrInvalidArgument(ctx, errors.New("unsupported stored delete action"))
			}
			inbound[link.Parent] = append(inbound[link.Parent], link)
		}
	}
	return inbound, nil
}

// walk derives one present root's scope. Only CASCADE edges extend its breadth-first traversal. Table-only
// callers omit rule collection. Every queued parent is visited once, so its unique inbound FKs need no deduplication.
func (inbound deleteGraph) walk(ctx context.Context, root model.TableID, lim discoveryLimits, keepRules bool) (*deleteScope, error) {
	out := &deleteScope{reads: map[model.TableID]bool{root: true}, writes: map[model.TableID]bool{root: true}}
	queue := []model.TableID{root}
	for start, depth := 0, 0; start < len(queue); depth++ {
		end := len(queue)
		for _, parent := range queue[start:end] {
			for _, link := range inbound[parent] {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				child := link.Key.Table()
				if !out.reads[child] && len(out.reads) == lim.participants {
					return nil, deleteLimit(ctx)
				}
				out.reads[child] = true
				if keepRules {
					out.rules = append(out.rules, link)
				}
				if link.Action != pb.ReferenceAction_REFERENCE_ACTION_CASCADE || out.writes[child] {
					continue
				}
				if depth == lim.depth {
					return nil, deleteLimit(ctx)
				}
				out.writes[child] = true
				queue = append(queue, child)
			}
		}
		start = end
	}
	slices.SortFunc(out.rules, func(a, b DeleteRule) int { return strings.Compare(a.Key.Constraint(), b.Key.Constraint()) })
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// deleteTargets resolves one or two selected writers in the same inventory and bounds cascade depth from each independently.
func (l Limits) deleteTargets(ctx context.Context, base model.ImCatalogSnapshot, names []model.TableName) (DeleteTables, error) {
	if len(names) < 1 || len(names) > 2 {
		return DeleteTables{}, errors.ErrInvalidArgument(ctx, errors.New("DELETE discovery requires one or two target names"))
	}
	var roots [2]model.TableID
	for i, name := range names {
		t, ok := base.GetTables().Get(name)
		if !ok || t.GetName() != name || t.GetID().IsZero() {
			return DeleteTables{}, errors.ErrInvalidArgument(ctx, errors.New("DELETE target missing from selected catalog"))
		}
		roots[i] = t.GetID()
	}
	lim := discoveryLimits{tables: l.Dependencies, definitions: l.Constraints, participants: l.Dependencies, depth: l.CascadeDepth}
	graph, err := lim.inbound(ctx, base, roots[0])
	if err != nil {
		return DeleteTables{}, err
	}
	first, err := graph.walk(ctx, roots[0], lim, false)
	if err != nil {
		return DeleteTables{}, err
	}
	if len(names) == 1 {
		return first.tables(ctx)
	}
	second, err := graph.walk(ctx, roots[1], lim, false)
	if err != nil {
		return DeleteTables{}, err
	}
	// Both sets are subsets of the same inventory, already bounded by Dependencies.
	maps.Copy(first.reads, second.reads)
	maps.Copy(first.writes, second.writes)
	return first.tables(ctx)
}
