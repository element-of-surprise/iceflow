package cluster

import (
	"fmt"
	"math"
	"math/big"
	"slices"
	"strings"
	"testing"
	"uuid"

	"github.com/element-of-surprise/iceflow/proto/admin"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
)

const (
	stateJoining  = admin.MemberState_MEMBER_STATE_JOINING
	stateActive   = admin.MemberState_MEMBER_STATE_ACTIVE
	stateDraining = admin.MemberState_MEMBER_STATE_DRAINING
	stateRemoved  = admin.MemberState_MEMBER_STATE_REMOVED
)

var (
	generation1 = id[model.GenerationID]("11111111-1111-4111-8111-111111111111")
	generation2 = id[model.GenerationID]("22222222-2222-4222-8222-222222222222")
)

// The expected values in these tests were computed independently of this package with 100-digit decimal arithmetic:
// scores as the ceiling of -log2(h/2^64)*2^48, and winners as the least real -ln(U)/Weight, ties to the lower node ID.

func TestNegLog2(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		h    uint64
		want uint64
	}{
		{name: "Success: least hash value has the greatest score", h: 1, want: 1 << 54},
		{name: "Success: 3", h: 3, want: 17568271226504234},
		{name: "Success: 2^32-1", h: 0x00000000ffffffff, want: 9007199254835541},
		{name: "Success: just above 2^48", h: 0x0001000000000001, want: 4503599627370495},
		{name: "Success: just below 2^62", h: 0x3fffffffffffffff, want: 562949953421313},
		{name: "Success: just above 2^62", h: 0x4000000000000001, want: 562949953421312},
		{name: "Success: alternating bits", h: 0x5555555555555555, want: 446127282977751},
		{name: "Success: just below 2^63", h: 0x7fffffffffffffff, want: 281474976710657},
		{name: "Success: just above 2^63", h: 0x8000000000000001, want: 281474976710656},
		{name: "Success: two thirds of 2^64", h: 0xaaaaaaaaaaaaaaab, want: 164652306267095},
		{name: "Success: greatest hash value has the least score", h: math.MaxUint64, want: 1},
		// The real score lies within 2^-14 below an integer, so 48 truncated squarings give its ceiling plus one.
		{name: "Success: documented one-unit excess", h: 0xea3ac7a84e3b7bdb, want: 36090820416292},
	}
	for _, test := range tests {
		if got := negLog2(test.h); got != test.want {
			t.Errorf("TestNegLog2(%s): got %d, want %d", test.name, got, test.want)
		}
	}
}

// TestScore pins the version-one preimage and score, including a multibyte character split across input chunks.
func TestScore(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		generation model.GenerationID
		table      model.TableID
		node       model.NodeID
		want       uint64
	}{
		{name: "Success: node-a", generation: generation1, table: table(1), node: "node-a", want: 455240503786493},
		{name: "Success: node-b", generation: generation1, table: table(1), node: "node-b", want: 286745650585863},
		{name: "Success: generation is hashed", generation: generation2, table: table(1), node: "node-a", want: 456659461841340},
		{name: "Success: multibyte node ID", generation: generation1, table: table(2), node: "nöde-é", want: 1075438977173102},
		{name: "Success: multiblock UTF-8 node ID", generation: generation1, table: table(1),
			node: model.NodeID(strings.Repeat("x", 255) + "é" + strings.Repeat("y", 300)), want: 512318878520530},
	}
	for _, test := range tests {
		if got := score(test.generation, test.table, test.node); got != test.want {
			t.Errorf("TestScore(%s): got %d, want %d", test.name, got, test.want)
		}
	}
}

// BenchmarkPlacementScore measures one candidate's v1 score for short and long node IDs, including hash input storage.
func BenchmarkPlacementScore(b *testing.B) {
	for _, width := range []int{8, 128, 4096} {
		b.Run(fmt.Sprint(width), func(b *testing.B) {
			node := model.NodeID(strings.Repeat("x", width))
			id := table(1)
			b.ReportAllocs()
			for b.Loop() {
				score(generation1, id, node)
			}
		})
	}
}

// BenchmarkPlacementOwner measures table assignment after roster validation, with one or two eligible candidates.
func BenchmarkPlacementOwner(b *testing.B) {
	members := []Member{member("node-a", 1, 2, stateActive), member("node-b", 2, 1, stateActive)}
	for _, count := range []int{1, 2} {
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			ctx := b.Context()
			p, err := newPlacement(ctx, generation1, immutable.NewSlice(members[:count]))
			if err != nil {
				b.Fatal(err)
			}
			id := table(1)
			b.ReportAllocs()
			for b.Loop() {
				if _, err := p.owner(ctx, id); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestBidBefore(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		b    bid
		c    bid
		want bool
	}{
		{
			name: "Success: products beyond 64 bits",
			b:    bid{score: 0x31191cc324c986, weight: 0x7204e52e, node: "node-a"},
			c:    bid{score: 0x2c8886008a05a7, weight: 0x442e3d44, node: "node-b"},
			want: true,
		},
		{
			name: "Success: products beyond 64 bits reversed",
			b:    bid{score: 0x2c8886008a05a7, weight: 0x442e3d44, node: "node-b"},
			c:    bid{score: 0x31191cc324c986, weight: 0x7204e52e, node: "node-a"},
		},
		{
			name: "Success: ratios that integer division equates",
			b:    bid{score: 1 << 54, weight: math.MaxUint32, node: "node-z"},
			c:    bid{score: 1<<54 - 1, weight: math.MaxUint32 - 1, node: "node-a"},
			want: true,
		},
		{name: "Success: equal score, greater weight", b: bid{score: 7, weight: math.MaxUint32, node: "node-b"}, c: bid{score: 7, weight: 1, node: "node-a"}, want: true},
		{name: "Success: equal ratio, lower node ID", b: bid{score: 1, weight: 1, node: "node-a"}, c: bid{score: 2, weight: 2, node: "node-b"}, want: true},
		{name: "Success: equal ratio, higher node ID", b: bid{score: 2, weight: 2, node: "node-b"}, c: bid{score: 1, weight: 1, node: "node-a"}},
	}
	for _, test := range tests {
		if got := test.b.before(test.c); got != test.want {
			t.Errorf("TestBidBefore(%s): got %t, want %t", test.name, got, test.want)
		}
	}
}

// TestBidBeforeNearTies compares wide placement bids against exact rational ordering. For adjacent weights and
// equal nonzero offsets, the cross-products differ by only one; with zero offsets only the node IDs break the tie.
func TestBidBeforeNearTies(t *testing.T) {
	t.Parallel()
	var bids []bid
	for _, weight := range []uint32{math.MaxUint32 - 1, math.MaxUint32} {
		for _, offset := range []int64{-1, 0, 1} {
			for _, node := range []model.NodeID{"node-a", "node-z"} {
				score := uint64((int64(weight) << 22) + offset)
				bids = append(bids, bid{score: score, weight: weight, node: node})
			}
		}
	}
	for _, left := range bids {
		for _, right := range bids {
			cmp := big.NewRat(int64(left.score), int64(left.weight)).Cmp(big.NewRat(int64(right.score), int64(right.weight)))
			want := cmp < 0 || cmp == 0 && left.node < right.node
			if got := left.before(right); got != want {
				t.Fatalf("%+v before %+v: got %t, want %t", left, right, got, want)
			}
		}
	}
}

// TestPlacement checks version-one winners, movement and invalid rosters. A placement retains its validated active
// members even after the source roster entries are replaced. Replacing a process requires removing its old roster
// entry, not just marking that entry REMOVED. Scaling every weight equally preserves every winner, including
// when the largest weight approaches the uint32 ceiling.
func TestPlacement(t *testing.T) {
	t.Parallel()

	a, b, c := member("node-a", 1, 1, stateActive), member("node-b", 2, 2, stateActive), member("node-c", 3, 4, stateActive)
	const weighted = "cbcaccccbcbbcbccbcbbcacc"
	const scale = math.MaxUint32 / 4
	replaced := edit(b, func(m *Member) {
		m.Owner.Incarnation, m.Owner.ReplicaID, m.Owner.Endpoint, m.RaftEndpoint = "0000000b-0000-4000-8000-000000000000", 11, "b:9000", "b:9001"
	})

	tests := []struct {
		name       string
		generation model.GenerationID
		members    []Member
		// want is the last letter of the node ID that wins each of tables 1 through 24.
		want string
		// moved, when set, is the only node that may gain or lose a table relative to weighted.
		moved   byte
		wantErr bool
	}{
		{name: "Success: weights 1, 2 and 4", generation: generation1, members: []Member{a, b, c}, want: weighted},
		{
			name:       "Success: common scaling near the weight ceiling preserves every winner",
			generation: generation1,
			members: []Member{
				edit(a, func(m *Member) { m.Weight *= scale }), edit(b, func(m *Member) { m.Weight *= scale }),
				edit(c, func(m *Member) { m.Weight *= scale }),
			},
			want: weighted,
		},
		{name: "Success: member order does not matter", generation: generation1, members: []Member{c, a, b}, want: weighted},
		{name: "Success: lone active member among draining and joining peers", generation: generation1,
			members: []Member{edit(a, func(m *Member) { m.State = stateDraining }), b, edit(c, func(m *Member) { m.State = stateJoining })},
			want:    strings.Repeat("b", 24)},
		{
			name:       "Success: weight 2^32-1 against weight 1",
			generation: generation1,
			members:    []Member{a, edit(b, func(m *Member) { m.Weight = math.MaxUint32 })},
			want:       "bbbbbbbbbbbbbbbbbbbbbbbb",
		},
		{
			name:       "Success: equal weights 2^32-1",
			generation: generation1,
			members:    []Member{edit(a, func(m *Member) { m.Weight = math.MaxUint32 }), edit(b, func(m *Member) { m.Weight = math.MaxUint32 })},
			want:       "bbaaabbababbabaabbabaaaa",
		},
		{
			name:       "Success: an added member only gains tables",
			generation: generation1,
			members:    []Member{a, b, c, member("node-d", 4, 4, stateActive)},
			want:       "ddcdccdcbcbbcdccdcddcdcc",
			moved:      'd',
		},
		{
			name:       "Success: a draining member only loses tables",
			generation: generation1,
			members:    []Member{a, b, edit(c, func(m *Member) { m.State = stateDraining })},
			want:       "bbbaabbbbbbbabaabbbbbaba",
			moved:      'c',
		},
		{
			name:       "Success: a reweighted member only gains tables",
			generation: generation1,
			members:    []Member{edit(a, func(m *Member) { m.Weight = 8 }), b, c},
			want:       "abcaccccbcabaacabcaacaca",
			moved:      'a',
		},
		{
			name:       "Success: joining, draining and removed members do not count",
			generation: generation1,
			members: []Member{
				a, member("node-x", 7, math.MaxUint32, stateJoining), b, member("node-y", 8, math.MaxUint32, stateDraining), c,
				member("node-z", 9, math.MaxUint32, stateRemoved),
			},
			want: weighted,
		},
		{name: "Success: a replaced process and new endpoints keep the node's tables", generation: generation1, members: []Member{a, replaced, c}, want: weighted},
		{
			name:       "Error: replacement still shares its node ID with a removed process",
			generation: generation1,
			members:    []Member{a, edit(b, func(m *Member) { m.State = stateRemoved }), replaced, c},
			wantErr:    true,
		},
		{name: "Error: nil generation", members: []Member{a, b, c}, wantErr: true},
		{name: "Error: no ACTIVE member", generation: generation1, members: []Member{edit(a, func(m *Member) { m.State = stateDraining })}, wantErr: true},
		{name: "Error: no members", generation: generation1, wantErr: true},
		{name: "Error: repeated node ID", generation: generation1, members: []Member{a, edit(b, func(m *Member) { m.Owner.Node = "node-a" })}, wantErr: true},
		{
			name:       "Error: repeated incarnation",
			generation: generation1,
			members:    []Member{a, edit(b, func(m *Member) { m.Owner.Incarnation = a.Owner.Incarnation })},
			wantErr:    true,
		},
		{name: "Error: repeated replica ID", generation: generation1, members: []Member{a, edit(b, func(m *Member) { m.Owner.ReplicaID = 1 })}, wantErr: true},
		{name: "Error: repeated client endpoint", generation: generation1, members: []Member{a, edit(b, func(m *Member) { m.Owner.Endpoint = "node-a:7000" })}, wantErr: true},
		{name: "Error: repeated Raft endpoint", generation: generation1, members: []Member{a, edit(b, func(m *Member) { m.RaftEndpoint = "node-a:7001" })}, wantErr: true},
		{name: "Error: empty node ID", generation: generation1, members: []Member{edit(a, func(m *Member) { m.Owner.Node = "" })}, wantErr: true},
		{name: "Error: node ID is not a protobuf string", generation: generation1, members: []Member{edit(a, func(m *Member) { m.Owner.Node = "n\xff" })}, wantErr: true},
		{name: "Error: client endpoint is not a protobuf string", generation: generation1, members: []Member{edit(a, func(m *Member) { m.Owner.Endpoint = "n\xff:1" })}, wantErr: true},
		{name: "Error: Raft endpoint is not a protobuf string", generation: generation1, members: []Member{edit(a, func(m *Member) { m.RaftEndpoint = "n\xff:2" })}, wantErr: true},
		{
			name:       "Error: uppercase incarnation",
			generation: generation1,
			members:    []Member{edit(a, func(m *Member) { m.Owner.Incarnation = "0000000A-0000-4000-8000-000000000000" })},
			wantErr:    true,
		},
		{
			name:       "Error: nil incarnation",
			generation: generation1,
			members:    []Member{edit(a, func(m *Member) { m.Owner.Incarnation = "00000000-0000-0000-0000-000000000000" })},
			wantErr:    true,
		},
		{name: "Error: zero replica ID", generation: generation1, members: []Member{edit(a, func(m *Member) { m.Owner.ReplicaID = 0 })}, wantErr: true},
		{name: "Error: empty Raft endpoint", generation: generation1, members: []Member{edit(a, func(m *Member) { m.RaftEndpoint = "" })}, wantErr: true},
		{name: "Error: zero weight", generation: generation1, members: []Member{edit(a, func(m *Member) { m.Weight = 0 })}, wantErr: true},
		{
			name:       "Error: unspecified state",
			generation: generation1,
			members:    []Member{a, edit(b, func(m *Member) { m.State = admin.MemberState_MEMBER_STATE_UNSPECIFIED })},
			wantErr:    true,
		},
		{name: "Error: unknown state", generation: generation1, members: []Member{a, edit(b, func(m *Member) { m.State = 99 })}, wantErr: true},
	}
	for _, test := range tests {
		got, err := placeAll(t, test.generation, test.members)
		switch {
		case (err != nil) != test.wantErr:
			t.Errorf("TestPlacement(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		case err != nil:
		case got != test.want:
			t.Errorf("TestPlacement(%s): got winners %s, want %s", test.name, got, test.want)
		case test.moved != 0:
			for i := range len(got) {
				if got[i] != weighted[i] && got[i] != test.moved && weighted[i] != test.moved {
					t.Errorf("TestPlacement(%s): table %d moved from node-%c to node-%c", test.name, i+1, weighted[i], got[i])
				}
			}
		}
	}
}

// placeAll places tables 1 through 24 and returns the last letter of each winner's node ID. It checks that each owner
// is its member's process in the placement's generation at epoch zero, after replacing the input roster's entries.
func placeAll(t *testing.T, generation model.GenerationID, members []Member) (string, error) {
	source := slices.Clone(members)
	p, err := newPlacement(t.Context(), generation, immutable.NewSlice(source))
	if err != nil {
		return "", err
	}
	replacement := member("node-z", 99, 1, stateActive)
	for i := range source {
		source[i] = replacement
	}
	byNode := map[model.NodeID]Member{}
	for _, m := range members {
		byNode[m.Owner.Node] = m
	}
	var winners []byte
	for n := range 24 {
		o, err := p.owner(t.Context(), table(n+1))
		if err != nil {
			return "", err
		}
		m := byNode[o.Node].Owner
		want := model.Owner{Node: m.Node, Incarnation: m.Incarnation, ReplicaID: m.ReplicaID, Endpoint: m.Endpoint, Generation: generation}
		if o != want {
			t.Errorf("placeAll: table %d: got owner %+v, want %+v", n+1, o, want)
		}
		winners = append(winners, o.Node[len(o.Node)-1])
	}
	return string(winners), nil
}

// member returns a valid member whose own generation and epoch grant nothing.
func member(node string, replica uint64, weight uint32, state admin.MemberState) Member {
	return Member{
		Owner: model.Owner{
			Node: model.NodeID(node), Incarnation: fmt.Sprintf("%08x-0000-4000-8000-000000000000", replica), ReplicaID: replica,
			Endpoint: node + ":7000", Generation: generation2, Epoch: 99,
		},
		RaftEndpoint: node + ":7001",
		Weight:       weight,
		State:        state,
	}
}

// edit returns a copy of v changed by f.
func edit[T any](v T, f func(*T)) T {
	f(&v)
	return v
}

// table returns the nth test table ID.
func table(n int) model.TableID {
	return id[model.TableID](fmt.Sprintf("00000000-0000-4000-8000-%012x", n))
}

// id parses a test UUID.
func id[T ~[16]byte](s string) T {
	return T(uuid.MustParse(s))
}
