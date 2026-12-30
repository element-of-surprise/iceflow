package integrity

import (
	"fmt"
	"slices"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
)

// modelArc names one verified original FK match. Each component pairs a parent cell with a child
// cell. A cell index denotes one fixed (table, original row, field), never a mutable key value.
type modelArc [][2]int

// cascadeModel uses small non-NULL integer keys. It tests propagation, not discovery or validation of FKs.
type cascadeModel struct {
	before []int
	arcs   []modelArc
	direct map[int]int
}

// modelVerdict distinguishes semantic inconsistency from incomplete bounded work.
type modelVerdict uint8

const (
	modelComplete modelVerdict = iota
	modelConflict
	modelLimit
)

// propagate first spreads changed component values from explicit seeds. Only after reaching a fixed point
// can an unchanged component of a fired composite key impose its final equality obligation: firing eagerly
// could mistake an intermediate value for a conflicting assignment. Depth is the shortest distance from a
// changed seed, and capacity counts distinct changed cells, including seeds, not duplicate deliveries.
func (m cascadeModel) propagate(capacity, depth int) ([]int, modelVerdict) {
	image := slices.Clone(m.before)
	var frontier []int
	for c, value := range m.direct {
		if value != image[c] {
			frontier = append(frontier, c)
			image[c] = value
		}
	}
	work := len(frontier)
	if work > capacity {
		return nil, modelLimit
	}
	for level := 0; len(frontier) != 0; level++ {
		var next []int
		for _, c := range frontier {
			for _, arc := range m.arcs {
				for _, pair := range arc {
					src, dst := pair[0], pair[1]
					if src != c {
						continue
					}
					if fixed, ok := m.direct[dst]; ok && fixed != image[c] {
						return nil, modelConflict
					}
					if image[dst] == image[c] {
						continue
					}
					if image[dst] != m.before[dst] {
						return nil, modelConflict
					}
					if work == capacity || level == depth {
						return nil, modelLimit
					}
					image[dst] = image[c]
					next = append(next, dst)
					work++
				}
			}
		}
		frontier = next
	}
	for _, arc := range m.arcs {
		fired, agrees := false, true
		for _, p := range arc {
			fired = fired || image[p[0]] != m.before[p[0]]
			agrees = agrees && image[p[0]] == image[p[1]]
		}
		if fired && !agrees {
			return nil, modelConflict
		}
	}
	return image, modelComplete
}

// explains checks one proposed image, independently of queue order or visitation. A changed value must
// have a path of that same final value from an explicit change; circular agreement alone cannot justify it.
func (m cascadeModel) explains(proposed []int) bool {
	n := len(proposed)
	path := make([][]bool, n)
	for i := range n {
		path[i] = make([]bool, n)
		path[i][i] = true
	}
	for i, value := range m.direct {
		if proposed[i] != value {
			return false
		}
	}
	for _, arc := range m.arcs {
		fired := slices.ContainsFunc(arc, func(p [2]int) bool { return proposed[p[0]] != m.before[p[0]] })
		if !fired {
			continue
		}
		for _, p := range arc {
			if proposed[p[0]] != proposed[p[1]] {
				return false
			}
			path[p[0]][p[1]] = true
		}
	}
	for k := range n {
		for i := range n {
			for j := range n {
				path[i][j] = path[i][j] || path[i][k] && path[k][j]
			}
		}
	}
	for i, v := range proposed {
		if v == m.before[i] {
			continue
		}
		grounded := false
		for seed, value := range m.direct {
			grounded = grounded || value == v && value != m.before[seed] && path[seed][i]
		}
		if !grounded {
			return false
		}
	}
	return true
}

// typed runs the service's component propagator on the same supplied graph, represented by one typed row
// with a separate column per cell. It exercises no graph discovery, I/O, catalog or write admission.
func (m cascadeModel) typed(t *testing.T, capacity, depth int) ([]int, modelVerdict) {
	t.Helper()
	ctx := t.Context()
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	schema := &pb.Schema{}
	wire := &pb.Batch{Schema: &pb.ResultSchema{}, Rows: []*pb.Row{{}}}
	for i, v := range m.before {
		name := fmt.Sprint("k", i)
		schema.Fields = append(schema.Fields, &pb.Field{Id: int32(i + 1), Name: name, Type: typ})
		wire.Schema.Columns = append(wire.Schema.Columns, &pb.ResultColumn{Label: name, Type: typ})
		wire.Rows[0].Values = append(wire.Rows[0].Values, &pb.Scalar{Type: typ, Value: &pb.Scalar_Integer{Integer: int64(v)}})
	}
	sc, err := model.FreezeSchema(ctx, schema)
	if err != nil {
		t.Fatal(err)
	}
	base, err := model.FreezeBatch(ctx, wire)
	if err != nil {
		t.Fatal(err)
	}
	explicit := map[int]bool{}
	for c, v := range m.direct {
		wire.Rows[0].Values[c].Value = &pb.Scalar_Integer{Integer: int64(v)}
		explicit[c] = true
	}
	after, err := model.FreezeBatch(ctx, wire)
	if err != nil {
		t.Fatal(err)
	}
	table := model.Table{ID: model.TableID{1}, Schema: sc}
	step := CascadeStep{Child: table.Immutable(), Before: base, Parent: &UpdatePreview{after: after, matched: immutable.NewSlice([]bool{true})}}
	var arcs [][]updateComponent
	for _, arc := range m.arcs {
		var parts []updateComponent
		for _, p := range arc {
			parts = append(parts, updateComponent{updateCell{0, p[0]}, updateCell{0, p[1]}})
		}
		arcs = append(arcs, parts)
	}
	if err := step.propagate(ctx, arcs, explicit, capacity, depth); err != nil {
		if step.After.Wire() != nil || step.Changed.Len() != 0 {
			t.Fatal("partial typed candidate on refusal")
		}
		switch errors.Details(err).GetKind() {
		case pb.ErrorKind_ERROR_KIND_CASCADE_CONFLICT:
			return nil, modelConflict
		case pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED:
			return nil, modelLimit
		default:
			t.Fatal(err)
		}
	}
	var result []int
	for _, cell := range step.After.Wire().Rows[0].Values {
		result = append(result, int(cell.GetInteger()))
	}
	return result, modelComplete
}

// TestRecursiveCascadeModel compares integer and typed propagation with exhaustive candidate images over each fixed graph
// for every combination of absent, unchanged and two distinct changed writes on its two input cells.
// Reversing rule order must not affect any complete image or semantic refusal, given sufficient bounds.
func TestRecursiveCascadeModel(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		before []int
		arcs   []modelArc
		seeds  [2]int
	}{
		{"Success: cycles plus an unseeded independent cycle", []int{0, 0, 0, 1, 1}, []modelArc{{{0, 1}}, {{1, 2}}, {{2, 0}}, {{3, 4}}, {{4, 3}}}, [2]int{0, 2}},
		{"Success: tuple components arrive by different length paths", []int{0, 0, 0, 0, 0, 0}, []modelArc{{{0, 1}}, {{1, 2}}, {{0, 3}}, {{2, 4}, {3, 5}}}, [2]int{0, 5}},
		{"Success: multiple rules and repeated tuple destination", []int{0, 0, 0, 0}, []modelArc{{{0, 2}, {1, 2}}, {{2, 3}}, {{3, 1}}}, [2]int{0, 1}},
		{"Success: partially changed tuple constrains its unchanged component", []int{0, 0, 0, 0}, []modelArc{{{0, 2}, {1, 3}}}, [2]int{0, 3}},
	}
	for _, test := range tests {
		for _, arc := range test.arcs {
			for _, p := range arc {
				if test.before[p[0]] != test.before[p[1]] {
					t.Fatal("fixture is not an original match", test.name)
				}
			}
		}
		for a := -1; a < 3; a++ {
			for b := -1; b < 3; b++ {
				m := cascadeModel{test.before, slices.Clone(test.arcs), map[int]int{}}
				for i, v := range []int{a, b} {
					if v >= 0 {
						m.direct[test.seeds[i]] = v
					}
				}
				best := []int(nil)
				image := make([]int, len(m.before))
				for {
					if m.explains(image) {
						if best != nil {
							t.Fatalf("%s: ambiguous grounded images for %v", test.name, m.direct)
						}
						best = slices.Clone(image)
					}
					i := 0
					for i < len(image) && image[i] == 2 {
						image[i] = 0
						i++
					}
					if i == len(image) {
						break
					}
					image[i]++
				}
				for range 2 {
					got, verdict := m.propagate(len(image), len(image))
					native, code := m.typed(t, len(image), len(image))
					if !slices.Equal(native, got) || code != verdict {
						t.Fatalf("%s: direct %v: typed %v (%d), model %v (%d)", test.name, m.direct, native, code, got, verdict)
					}
					if !slices.Equal(got, best) || best == nil && verdict != modelConflict || best != nil && verdict != modelComplete {
						t.Fatalf("%s: direct %v: got %v (%d), oracle %v", test.name, m.direct, got, verdict, best)
					}
					slices.Reverse(m.arcs)
				}
			}
		}
	}
}

// TestRecursiveCascadeLimits checks exact-fit cycle termination and all-or-nothing work/depth refusal.
func TestRecursiveCascadeLimits(t *testing.T) {
	t.Parallel()
	m := cascadeModel{[]int{1, 1, 1}, []modelArc{{{0, 1}}, {{1, 2}}, {{2, 0}}}, map[int]int{0: 2}}
	tests := []struct {
		name        string
		work, depth int
		allSeeds    bool
		wantErr     bool
	}{
		{"Success: revisiting seed requires no fourth charge", 3, 2, false, false},
		{"Error: too few changed cells", 2, 2, false, true},
		{"Error: second hop exceeds depth", 3, 1, false, true},
		{"Success: direct writes cover the complete cycle", 3, 0, true, false},
		{"Error: direct writes alone exceed the bound", 2, 0, true, true},
	}

	for _, test := range tests {
		m.direct = map[int]int{0: 2}
		if test.allSeeds {
			m.direct[1], m.direct[2] = 2, 2
		}
		got, v := m.propagate(test.work, test.depth)
		typed, code := m.typed(t, test.work, test.depth)
		if !slices.Equal(typed, got) || code != v {
			t.Fatalf("%s: typed limits differ from model", test.name)
		}
		if test.wantErr && (got != nil || v != modelLimit) || !test.wantErr && (v != modelComplete || !slices.Equal(got, []int{2, 2, 2})) {
			t.Errorf("%s: got %v (%d)", test.name, got, v)
		}
	}
}

// TestRecursiveCascadeWave checks the typed service's within-wave precedence in both arc orders. The
// integer oracle above checks grounded images; it does not prescribe a winner for competing refusals.
func TestRecursiveCascadeWave(t *testing.T) {
	t.Parallel()
	m := cascadeModel{[]int{0, 0, 0}, []modelArc{{{0, 1}}, {{0, 2}}}, map[int]int{0: 1, 2: 0}}
	for range 2 {
		if got, code := m.typed(t, 1, 0); got != nil || code != modelConflict {
			t.Fatalf("same-wave conflict lost to a limit: %v, %d", got, code)
		}
		slices.Reverse(m.arcs)
	}
}
