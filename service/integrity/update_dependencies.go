package integrity

import (
	"maps"
	"slices"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// UpdateSourceArgs selects a bounded metadata-only inventory for one UPDATE, not a transaction admission.
type UpdateSourceArgs struct {
	// Snapshot must be the caller's unchanged, authenticated catalog view.
	Snapshot model.ImCatalogSnapshot
	// Request must contain only one UPDATE of its only declared writer, without reads or results.
	Request model.Request
	// Limits bounds the whole snapshot before discovery.
	Limits UpdateRuleLimits
	// Participants bounds the number of distinct tables read, including all potential writers.
	Participants int
	// TableDepth bounds the shortest inbound ON UPDATE CASCADE distance from the target (zero at the target).
	TableDepth int
}

// validate checks both graph and traversal limits before inspecting the request or the snapshot.
func (a UpdateSourceArgs) validate(ctx context.Context) error {
	if a.Participants < 1 || a.TableDepth < 0 {
		return errors.ErrInvalidArgument(ctx, errors.New("invalid UPDATE traversal limits"))
	}
	return a.Limits.validate(ctx)
}

// UpdateTables identifies possible table participants. The slices are independent, caller-owned and UUID-sorted.
type UpdateTables struct {
	// Reads includes each potential writer, its outgoing FK parents and its inbound FK children.
	Reads []model.TableID
	// Writes includes the target and all children reachable through inbound ON UPDATE CASCADE.
	Writes []model.TableID
}

// RequestUpdateTables conservatively discovers tables without pruning by assigned fields, matched rows or keys.
// Check-only tables do not expand unless independently reached as writers. Failure returns neither set.
// Discovery binds no fields, acquires no registration, evaluates no action, and grants no right to read or write.
func RequestUpdateTables(ctx context.Context, a UpdateSourceArgs) (UpdateTables, error) {
	var zero UpdateTables
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if err := a.validate(ctx); err != nil {
		return zero, err
	}
	name, ok := a.Request.SingleUpdateTarget()
	if !ok {
		return zero, unsupportedUpdate(ctx)
	}
	return a.editTables(ctx, []model.TableName{name}, nil)
}

// editTables discovers dependencies for one or two preselected UPDATE targets of an unchanged snapshot and any
// APPEND targets in that sequence. One graph serves both operations. Cascade depth is checked separately for
// each UPDATE root; an APPEND includes only its direct parents and never starts a cascade.
func (a UpdateSourceArgs) editTables(ctx context.Context, names, appends []model.TableName) (UpdateTables, error) {
	var zero UpdateTables
	if len(names) < 1 || len(names) > 2 {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("UPDATE discovery requires one or two target names"))
	}
	roots := make([]model.TableID, len(names))
	for i, name := range names {
		t, ok := a.Snapshot.GetTables().Get(name)
		if !ok || t.GetName() != name || t.GetID().IsZero() {
			return zero, errors.ErrInvalidArgument(ctx, errors.New("UPDATE target missing from selected catalog"))
		}
		roots[i] = t.GetID()
	}
	graph, err := a.Limits.graph(ctx, a.Snapshot, roots[0])
	if err != nil {
		return zero, err
	}
	sets, err := graph.participants(ctx, roots[0], a.Participants, a.TableDepth)
	if err != nil {
		return zero, err
	}
	if len(roots) == 2 {
		second, err := graph.participants(ctx, roots[1], a.Participants, a.TableDepth)
		if err != nil {
			return zero, err
		}
		sets.Reads, sets.Writes = unionTables(sets.Reads, second.Reads), unionTables(sets.Writes, second.Writes)
	}
	for _, name := range appends {
		t, ok := a.Snapshot.GetTables().Get(name)
		if !ok {
			return zero, errors.ErrInvalidArgument(ctx, errors.New("APPEND target missing from selected catalog"))
		}
		id := t.GetID()
		if _, covered := slices.BinarySearchFunc(sets.Writes, id, model.TableID.Compare); covered {
			continue // An UPDATE writer already includes its outgoing parents.
		}
		needed := map[model.TableID]bool{id: true}
		for _, link := range graph[id] {
			if err := ctx.Err(); err != nil {
				return zero, err
			}
			if link.child.Table() == id {
				needed[link.parent.Table()] = true
			}
		}
		sets.Reads = unionTables(sets.Reads, slices.SortedFunc(maps.Keys(needed), model.TableID.Compare))
		sets.Writes = unionTables(sets.Writes, []model.TableID{id})
	}
	if len(sets.Reads) > a.Participants {
		return zero, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted,
			errors.Join(errors.New("combined UPDATE participants exceed their bound"), errors.ErrPermanent))
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	return sets, nil
}

// updateGraph indexes every FK under both incident UUIDs, once for a self-reference.
type updateGraph map[model.TableID][]updateLink

// participants discovers all readers and induced writers without inspecting assignments or pruning unmatched keys.
// Each visited table is either check-only or a writer; promotion queues it exactly once.
func (graph updateGraph) participants(ctx context.Context, root model.TableID, limit, maxDepth int) (UpdateTables, error) {
	var zero UpdateTables
	full := func() error {
		return errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted,
			errors.Join(errors.New("UPDATE traversal exceeds its declared bounds"), errors.ErrPermanent))
	}
	participants := map[model.TableID]bool{root: true}
	queue := []model.TableID{root}
	for start, depth := 0, 0; start < len(queue); depth++ {
		end := len(queue)
		for _, writer := range queue[start:end] {
			for _, link := range graph[writer] {
				if err := ctx.Err(); err != nil {
					return zero, err
				}
				next := link.parent.Table()
				inbound := next == writer
				if inbound {
					next = link.child.Table()
				}
				write, seen := participants[next]
				if !seen {
					if len(participants) == limit {
						return zero, full()
					}
					participants[next] = false
				}
				if !write && inbound && link.action == pb.ReferenceAction_REFERENCE_ACTION_CASCADE {
					if depth == maxDepth {
						return zero, full()
					}
					participants[next] = true
					queue = append(queue, next)
				}
			}
		}
		start = end
	}
	out := UpdateTables{Reads: make([]model.TableID, 0, len(participants)), Writes: queue[:0]}
	for id := range participants {
		out.Reads = append(out.Reads, id)
	}
	slices.SortFunc(out.Reads, model.TableID.Compare)
	for _, id := range out.Reads {
		if participants[id] {
			out.Writes = append(out.Writes, id)
		}
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	return out, nil
}
