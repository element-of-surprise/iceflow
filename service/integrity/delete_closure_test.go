package integrity

import (
	"maps"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// TestDeleteClosure exercises bounded delete-only reachability over explicit pre-operation row identities.
// Cycles consume edge work even when no new row is admitted. No partial set may escape a refusal.
func TestDeleteClosure(t *testing.T) {
	t.Parallel()
	a, b, c, d := stagedRow{model.TableID{1}, 0}, stagedRow{model.TableID{2}, 0}, stagedRow{model.TableID{1}, 1}, stagedRow{model.TableID{1}, 2}
	graph := map[stagedRow][]stagedRow{a: {a, b, b, c}, b: {d}, c: {d}, d: {a}}
	all := map[stagedRow]struct{}{a: {}, b: {}, c: {}, d: {}}
	const exhausted = pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED
	const invalid = pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT
	tests := []struct {
		name string
		walk deleteWalk
		want map[stagedRow]struct{}
		kind pb.ErrorKind
	}{
		{"Success: cycles duplicates and cross-table position zero at exact bounds", deleteWalk{roots: []stagedRow{a, a}, children: graph, rows: 4, work: 9, depth: 2}, all, 0},
		{"Success: direct root shortens both paths even when seeded last", deleteWalk{roots: []stagedRow{a, d}, children: graph, rows: 4, work: 9, depth: 1}, all, 0},
		{"Success: a self cycle at depth zero reaches no new row", deleteWalk{roots: []stagedRow{a}, children: map[stagedRow][]stagedRow{a: {a}}, rows: 1, work: 2}, map[stagedRow]struct{}{a: {}}, 0},
		{"Success: an unreached missing adjacency is not traversed", deleteWalk{roots: []stagedRow{b}, children: map[stagedRow][]stagedRow{a: {d}, b: nil}, rows: 1, work: 1}, map[stagedRow]struct{}{b: {}}, 0},
		{"Success: no roots yields an owned empty set", deleteWalk{children: graph, rows: 1, work: 1}, map[stagedRow]struct{}{}, 0},
		{"Error: duplicate root and back edges consume budget", deleteWalk{roots: []stagedRow{a, a}, children: graph, rows: 4, work: 8, depth: 2}, nil, exhausted},
		{"Error: a new row exceeds depth", deleteWalk{roots: []stagedRow{a, a}, children: graph, rows: 4, work: 9, depth: 1}, nil, exhausted},
		{"Error: a new row exceeds count", deleteWalk{roots: []stagedRow{a, a}, children: graph, rows: 3, work: 9, depth: 2}, nil, exhausted},
		{"Error: no adjacency for a reached child", deleteWalk{roots: []stagedRow{a}, children: map[stagedRow][]stagedRow{a: {b}}, rows: 2, work: 2, depth: 1}, nil, invalid},
		{"Error: a reached row lacks table identity even with adjacency", deleteWalk{roots: []stagedRow{a}, children: map[stagedRow][]stagedRow{a: {{}}, {}: nil}, rows: 2, work: 2, depth: 1}, nil, invalid},
		{"Error: nil graph for empty traversal", deleteWalk{rows: 1, work: 1}, nil, invalid},
		{"Error: zero row bound for empty traversal", deleteWalk{children: graph, work: 1}, nil, invalid},
		{"Error: negative work cannot mean unbounded", deleteWalk{roots: []stagedRow{a}, children: graph, rows: 4, work: -1, depth: 2}, nil, invalid},
		{"Error: negative depth cannot mean unbounded", deleteWalk{roots: []stagedRow{a}, children: graph, rows: 4, work: 9, depth: -1}, nil, invalid},
	}
	for _, test := range tests {
		got, err := test.walk.closure(t.Context())
		if test.kind != 0 {
			d := errors.Details(err)
			if got != nil || d.GetKind() != test.kind || test.kind == exhausted && !d.GetPermanent() {
				t.Errorf("%s: partial rows %v or wrong error: %v", test.name, got, err)
			}
		} else if err != nil || got == nil || !maps.Equal(got, test.want) {
			t.Errorf("%s: rows %v want %v: %v", test.name, got, test.want, err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if got, err := (deleteWalk{}).closure(ctx); got != nil || !errors.Is(err, ctx.Err()) {
		t.Fatalf("canceled traversal: %v %v", got, err)
	}
	// With no roots the only cancellation observations are at entry and before result delivery.
	ctx, cancel = context.WithCancel(t.Context())
	defer cancel()
	atReturn := &walkCancel{Context: ctx, cancel: cancel}
	if got, err := (deleteWalk{children: graph, rows: 1, work: 1}).closure(atReturn); got != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled before result: %v %v", got, err)
	}
}

// walkCancel ends a synchronous fixture's context on its second observation.
type walkCancel struct {
	context.Context
	cancel   context.CancelFunc
	observed bool
}

// Err cancels the real child context once the traversal has passed admission.
func (c *walkCancel) Err() error {
	if c.observed {
		c.cancel()
	}
	c.observed = true
	return c.Context.Err()
}
