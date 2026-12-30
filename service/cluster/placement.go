package cluster

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"math/bits"
	"unicode/utf8"

	"github.com/element-of-surprise/iceflow/internal/uuidtext"
	"github.com/element-of-surprise/iceflow/proto/admin"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
)

// placementDomain is the version 1 domain that begins every placement hash input. Any change to the hashed fields,
// score precision or ranking order needs a new version, because every replica and successive leader must compute
// the same placement.
const placementDomain = "iceflow/cluster/placement/v1\x00"

// placement is version 1 weighted rendezvous placement over one generation's ACTIVE members. A table goes to the
// member with the least -log2(U)/Weight, where U is the member's uniform hash value for the table. In the ideal
// continuous race, with exact real U and logarithms, that is the minimum of independent exponential variables with
// rates proportional to weight, so each member wins a table with probability exactly proportional to its weight.
// Version 1 approximates that race with a finite grid of U and a 48-bit logarithm, so its probabilities are only
// close to proportional. Its minimal movement is exact: adding, removing or reweighting one member moves only tables
// that it gains or loses.
//
// U depends only on the domain, generation, table ID and node ID. The SHA-256 input is placementDomain, the
// generation's 16 UUID bytes, the table's 16 UUID bytes, the node ID's byte length as a big-endian uint64 and the
// node ID's bytes. The digest's first 8 bytes, read big-endian, with the low bit set, are h, and U = h/2^64: the
// midpoint of one of 2^63 equal intervals of (0, 1). Endpoints, incarnations, replica IDs, member order and
// membership digests are not hashed, so replacing a node's process, moving its endpoint or reordering the
// member list does not relocate other nodes' tables.
type placement struct {
	generation model.GenerationID
	// eligible holds copies of the ACTIVE members.
	eligible immutable.Slice[Member]
}

// newPlacement validates members and returns the placement of generation's tables among its ACTIVE members. Every
// member must have a nonempty node ID, a canonical lowercase non-nil incarnation UUID, a nonzero replica ID,
// nonempty client and Raft endpoints, a positive weight and a JOINING, ACTIVE, DRAINING or REMOVED state, and no two
// members may share a node ID, incarnation, replica ID, client endpoint or Raft endpoint. Node IDs and endpoints
// must be valid UTF-8 and are not normalized. A replaced process's old
// entry must therefore be gone. A member's Owner.Generation and Owner.Epoch are ignored: configuration and
// membership grant no ownership. A malformed or repeated member is a permanent InvalidArgument error.
// Cancellation observed before a member or at handoff discards the roster, even when it is empty.
func newPlacement(ctx context.Context, generation model.GenerationID, members immutable.Slice[Member]) (placement, error) {
	if generation.IsZero() {
		return placement{}, errors.ErrInvalidArgument(ctx, errors.New("placement generation is the nil UUID"))
	}
	nodes, incarnations, endpoints, rafts := map[model.NodeID]bool{}, map[string]bool{}, map[string]bool{}, map[string]bool{}
	replicas := map[uint64]bool{}
	var eligible []Member
	for i, m := range members.All() {
		if err := ctx.Err(); err != nil {
			return placement{}, contextError(ctx, err)
		}
		if err := validMember(m); err != nil {
			return placement{}, errors.ErrInvalidArgument(ctx, fmt.Errorf("member %d: %w", i, err))
		}
		o := m.Owner
		if repeated(nodes, o.Node) || repeated(incarnations, o.Incarnation) || repeated(replicas, o.ReplicaID) ||
			repeated(endpoints, o.Endpoint) || repeated(rafts, m.RaftEndpoint) {
			return placement{}, errors.ErrInvalidArgument(ctx, fmt.Errorf("member %d repeats another member's node, process, replica or endpoint", i))
		}
		if m.State == admin.MemberState_MEMBER_STATE_ACTIVE {
			eligible = append(eligible, m)
		}
	}
	if err := ctx.Err(); err != nil {
		return placement{}, contextError(ctx, err)
	}
	return placement{generation: generation, eligible: immutable.NewSlice(eligible)}, nil
}

// owner returns the candidate owner of table: the winning member's node, incarnation, replica and endpoint in the
// placement's generation, at epoch zero. The caller assigns the epoch. A sole ACTIVE candidate wins without
// scoring; no ACTIVE member is a nonpermanent PreconditionFailed error. Cancellation before selection or observed
// between candidate scores or at handoff returns no owner; it does not interrupt an individual score.
func (p placement) owner(ctx context.Context, table model.TableID) (model.Owner, error) {
	if err := ctx.Err(); err != nil {
		return model.Owner{}, contextError(ctx, err)
	}
	if table.IsZero() {
		return model.Owner{}, errors.ErrInvalidArgument(ctx, errors.New("placed table is the nil UUID"))
	}
	var o model.Owner
	switch p.eligible.Len() {
	case 0:
		return model.Owner{}, errors.E(ctx, errors.CatConflict, errors.TypePreconditionFailed, errors.New("no ACTIVE member can own a table"))
	case 1:
		o = p.eligible.Get(0).Owner
	default:
		var best bid
		for i, m := range p.eligible.All() {
			if err := ctx.Err(); err != nil {
				return model.Owner{}, contextError(ctx, err)
			}
			b := bid{score: score(p.generation, table, m.Owner.Node), weight: m.Weight, node: m.Owner.Node}
			if i == 0 || b.before(best) {
				best, o = b, m.Owner
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return model.Owner{}, contextError(ctx, err)
	}
	return model.Owner{Node: o.Node, Incarnation: o.Incarnation, ReplicaID: o.ReplicaID, Endpoint: o.Endpoint, Generation: p.generation}, nil
}

// bid is one member's claim on a table: its score and weight, ranked by score/weight, and its node ID.
type bid struct {
	score  uint64
	weight uint32
	node   model.NodeID
}

// before reports whether b ranks ahead of c. It compares b.score/b.weight with c.score/c.weight exactly, as the
// 128-bit products b.score*c.weight and c.score*b.weight, and orders equal ratios by node ID. Scores are at most
// 2^54 and weights below 2^32, so the products need more than 64 bits but never more than 128.
func (b bid) before(c bid) bool {
	bhi, blo := bits.Mul64(b.score, uint64(c.weight))
	chi, clo := bits.Mul64(c.score, uint64(b.weight))
	switch {
	case bhi != chi:
		return bhi < chi
	case blo != clo:
		return blo < clo
	}
	return b.node < c.node
}

// score returns node's version 1 Q48 score for table in generation. It hashes the fixed prefix and node bytes
// in order without assembling a variable-length preimage for each candidate.
func score(generation model.GenerationID, table model.TableID, node model.NodeID) uint64 {
	prefix := make([]byte, 0, len(placementDomain)+16+16+8)
	prefix = append(prefix, placementDomain...)
	prefix = append(prefix, generation[:]...)
	prefix = append(prefix, table[:]...)
	prefix = binary.BigEndian.AppendUint64(prefix, uint64(len(node)))
	h := sha256.New()
	h.Write(prefix)
	var block [4 * sha256.BlockSize]byte
	for len(node) != 0 {
		n := copy(block[:], node)
		h.Write(block[:n])
		node = node[n:]
	}
	var digest [sha256.Size]byte
	sum := h.Sum(digest[:0])
	return negLog2(binary.BigEndian.Uint64(sum) | 1)
}

// negLog2 returns -log2(h/2^64) in Q48 fixed point for an odd h, a value in [1, 2^54]. With h = m*2^n for m in
// [1, 2), it is (64-n)*2^48 less the first 48 fraction bits of log2(m), which it extracts by 48 squarings of m held
// as an unsigned Q1.63 value: a square of at least 2 contributes a 1 bit and is halved. Each square is truncated,
// which only lowers m, so the result is the real value's ceiling or one more. It is one more only when the real
// value lies within 2^-14 below an integer, because the truncations change log2(m) by less than 2^-62.
func negLog2(h uint64) uint64 {
	n := 63 - bits.LeadingZeros64(h)
	m := h << (63 - n)
	var f uint64
	for range 48 {
		hi, lo := bits.Mul64(m, m)
		f <<= 1
		if hi >= 1<<63 {
			f |= 1
			m = hi
		} else {
			m = hi<<1 | lo>>63
		}
	}
	return uint64(64-n)<<48 - f
}

// validMember checks the process identity, UTF-8 Raft endpoint, weight and state of one member.
func validMember(m Member) error {
	if err := validVoterFields(m.Owner, m.RaftEndpoint, m.Weight); err != nil {
		return err
	}
	switch m.State {
	case admin.MemberState_MEMBER_STATE_JOINING, admin.MemberState_MEMBER_STATE_ACTIVE, admin.MemberState_MEMBER_STATE_DRAINING,
		admin.MemberState_MEMBER_STATE_REMOVED:
		return nil
	}
	return fmt.Errorf("state %v is not a member state", m.State)
}

// validVoterFields checks the represented process, Raft endpoint and placement weight without interpreting
// membership state, parsing endpoint addresses or establishing that any process possesses this identity.
func validVoterFields(process model.Owner, raftEndpoint string, weight uint32) error {
	if err := validProcess(process); err != nil {
		return err
	}
	switch {
	case raftEndpoint == "" || !utf8.ValidString(raftEndpoint):
		return errors.New("Raft endpoint must be nonempty UTF-8")
	case weight == 0:
		return errors.New("weight is zero")
	}
	return nil
}

// validProcess checks the catalog representation of an owning process, including its UTF-8 node ID and endpoint.
func validProcess(o model.Owner) error {
	switch {
	case o.Node == "" || !utf8.ValidString(string(o.Node)):
		return errors.New("node ID must be nonempty UTF-8")
	case !uuidtext.ValidID(o.Incarnation):
		return errors.New("incarnation is not a canonical lowercase non-nil UUID")
	case o.ReplicaID == 0:
		return errors.New("replica ID is zero")
	case o.Endpoint == "" || !utf8.ValidString(o.Endpoint):
		return errors.New("endpoint must be nonempty UTF-8")
	}
	return nil
}

// repeated records k in seen and reports whether it was already there.
func repeated[K comparable](seen map[K]bool, k K) bool {
	if seen[k] {
		return true
	}
	seen[k] = true
	return false
}
