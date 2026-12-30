package querybound

import (
	"math"
	"math/bits"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
)

// TestUnmatchedJoinBound checks bounds from eliminated matches without assuming either input is nonempty.
func TestUnmatchedJoinBound(t *testing.T) {
	t.Parallel()
	table := &pb.Relation{Source: &pb.Relation_Table{Table: &pb.Scan{Table: &pb.TableIdentifier{Namespace: "ns", Name: "t"}}}}
	input := func(limit uint64) *pb.Relation {
		return &pb.Relation{Source: &pb.Relation_Derived{Derived: &pb.DerivedRelation{Alias: "s", Query: &pb.QueryPlan{From: table, Limit: &limit}}}}
	}
	falseValue := &pb.Expression{Node: &pb.Expression_Literal{Literal: &pb.Scalar{
		Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN}}, Value: &pb.Scalar_Boolean{},
	}}}
	trueValue := &pb.Expression{Node: &pb.Expression_Literal{Literal: &pb.Scalar{
		Type: falseValue.GetLiteral().Type, Value: &pb.Scalar_Boolean{Boolean: true},
	}}}
	join := func(kind pb.JoinKind, left, right *pb.Relation, pred *pb.Expression) *pb.Relation {
		return &pb.Relation{Source: &pb.Relation_Join{Join: &pb.Join{Kind: kind, Left: left, Right: right, Predicate: pred}}}
	}
	possible := &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 1}}}}
	empty := join(pb.JoinKind_JOIN_KIND_INNER, table, table, falseValue)
	for _, test := range []struct {
		name         string
		source       *pb.Relation
		offset, want uint64
		known        bool
	}{
		{"Success: impossible inner join on unbounded tables", empty, 0, 0, true},
		{"Success: cross join with empty nested input", join(pb.JoinKind_JOIN_KIND_CROSS, table, empty, nil), 0, 0, true},
		{"Success: empty preserved side of left join", join(pb.JoinKind_JOIN_KIND_LEFT, empty, table, possible), 0, 0, true},
		{"Success: preserved right rows survive an empty left", join(pb.JoinKind_JOIN_KIND_RIGHT, empty, input(4), possible), 1, 3, true},
		{"Success: impossible left join retains only the bounded side", join(pb.JoinKind_JOIN_KIND_LEFT, input(2), table, falseValue), 0, 2, true},
		{"Success: full join preserves both sides on false", join(pb.JoinKind_JOIN_KIND_FULL, input(2), input(3), falseValue), 1, 4, true},
		{"Success: full join does not wrap its bound before offset", join(pb.JoinKind_JOIN_KIND_FULL, input(math.MaxUint64), input(1), falseValue), math.MaxUint64, 0, false},
		{"Success: unbounded preserved side stays unbounded", join(pb.JoinKind_JOIN_KIND_FULL, input(0), table, possible), 0, 0, false},
		{"Success: possible matches may multiply rows", join(pb.JoinKind_JOIN_KIND_LEFT, input(2), table, possible), 0, 0, false},
		{"Success: exact maximum product", join(pb.JoinKind_JOIN_KIND_CROSS, input(math.MaxUint64/3), input(3), nil), 0, math.MaxUint64, true},
		{"Success: overflowing product is not a small bound", join(pb.JoinKind_JOIN_KIND_INNER, input(math.MaxUint64/3+1), input(3), possible), 0, 0, false},
		{"Success: full join product fits but unmatched sum overflows", join(pb.JoinKind_JOIN_KIND_FULL, input(math.MaxUint64), input(1), possible), 0, 0, false},
		{"Success: always matching singletons cannot produce two rows", join(pb.JoinKind_JOIN_KIND_FULL, input(1), input(1), trueValue), 0, 1, true},
		{"Success: always matching pairs need no unmatched sum", join(pb.JoinKind_JOIN_KIND_FULL, input(1), input(math.MaxUint64), trueValue), math.MaxUint64, 0, true},
		{"Success: true predicate preserves the nonempty side when no pairs exist", join(pb.JoinKind_JOIN_KIND_FULL, input(3), input(0), trueValue), 0, 3, true},
	} {
		if got, ok := Rows(&pb.QueryPlan{From: test.source, Offset: test.offset}); got != test.want || ok != test.known {
			t.Errorf("%s: got (%d,%t), want (%d,%t)", test.name, got, ok, test.want, test.known)
		}
	}
}

// TestJoinFanoutBound compares the output bound with the largest row count over all match graphs and actual
// input sizes up to the specified limits. This includes unmatched rows on both sides of a partially matched join.
func TestJoinFanoutBound(t *testing.T) {
	t.Parallel()
	input := func(n int) *pb.Relation {
		limit := uint64(n)
		table := &pb.Relation{Source: &pb.Relation_Table{Table: &pb.Scan{Table: &pb.TableIdentifier{Namespace: "ns", Name: "t"}}}}
		return &pb.Relation{Source: &pb.Relation_Derived{Derived: &pb.DerivedRelation{Query: &pb.QueryPlan{From: table, Limit: &limit}}}}
	}
	for _, kind := range []pb.JoinKind{pb.JoinKind_JOIN_KIND_INNER, pb.JoinKind_JOIN_KIND_CROSS, pb.JoinKind_JOIN_KIND_LEFT, pb.JoinKind_JOIN_KIND_RIGHT, pb.JoinKind_JOIN_KIND_FULL} {
		for lmax := range 4 {
			for rmax := range 4 {
				var largest int
				for l := range lmax + 1 {
					for r := range rmax + 1 {
						end := 1 << (l * r)
						for graph := range end {
							if kind == pb.JoinKind_JOIN_KIND_CROSS && graph != end-1 {
								continue
							}
							rows, left, right := 0, uint(0), uint(0)
							for i := range l {
								for j := range r {
									if graph&(1<<(i*r+j)) != 0 {
										rows++
										left |= 1 << i
										right |= 1 << j
									}
								}
							}
							if kind == pb.JoinKind_JOIN_KIND_LEFT || kind == pb.JoinKind_JOIN_KIND_FULL {
								rows += l - bits.OnesCount(left)
							}
							if kind == pb.JoinKind_JOIN_KIND_RIGHT || kind == pb.JoinKind_JOIN_KIND_FULL {
								rows += r - bits.OnesCount(right)
							}
							largest = max(largest, rows)
						}
					}
				}
				j := &pb.Join{Kind: kind, Left: input(lmax), Right: input(rmax)}
				if kind != pb.JoinKind_JOIN_KIND_CROSS {
					j.Predicate = &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 1}}}}
				}
				q := &pb.QueryPlan{From: &pb.Relation{Source: &pb.Relation_Join{Join: j}}}
				if bound, ok := Rows(q); !ok || bound != uint64(largest) {
					t.Fatalf("%v inputs up to %d and %d: got (%d,%t), observed maximum %d", kind, lmax, rmax, bound, ok, largest)
				}
			}
		}
	}
}
