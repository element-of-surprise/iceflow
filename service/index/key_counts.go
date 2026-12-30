package index

import (
	"cmp"
	"math"
	"slices"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// keyCount is an encoded key and its absolute multiplicity, not a row location.
type keyCount struct {
	key   string
	count uint64
}

// countLimits bounds rows visited and distinct keys retained in a local count build. Each retained key uses
// at most the projection's byte limit; neither limit measures allocator overhead or total process memory.
type countLimits struct{ rows, keys int }

// counts builds an in-memory baseline from borrowed rows of the exact bound table. Keys are sorted bytewise;
// NULL omission retains no key, duplicates add to the count even at the distinct-key limit, and failure
// returns no partial baseline. Rows share one call-local encoding buffer; retained keys own their bytes.
// The caller must establish complete, protected row coverage independently.
func (p *keyProjection) counts(ctx context.Context, rows []*pb.Row, limits countLimits) ([]keyCount, error) {
	var scratch rowScratch
	return p.countKeys(ctx, len(rows), limits, math.MaxInt, func(i int) ([]byte, bool, error) {
		return scratch.encode(ctx, p, rows[i])
	})
}

// batchCounts checks the complete ordered result names and types even on empty input, then reads only the
// bound key cells. The caller must establish table identity and complete row coverage. Variable payloads must
// fit the remaining key space before any cells of the tuple are copied, even when another component is NULL.
// Each distinct non-NULL tuple and its count must fit in the aggregate run payload budget. Encodings borrow
// one scratch buffer per call; countKeys copies a distinct key before that buffer can be reused. The frozen batch
// already validated the cells' types and values, but the binding's NULL policy is checked on every key component.
// Nonempty binary values cannot be NULL, so a composite key omitted by another component never copies their payload.
func (p *keyProjection) batchCounts(ctx context.Context, b model.Batch, limits countLimits, room int) ([]keyCount, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if p == nil || !b.ResultSchema().MatchesTable(p.table) {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("index batch schema differs from bound table"))
	}
	cells := make([]*pb.Scalar, len(p.positions))
	var binaryColumns []int
	var scratch []byte
	return p.countKeys(ctx, b.NumRows(), limits, room, func(row int) ([]byte, bool, error) {
		room := p.limit - p.size
		binaryColumns = binaryColumns[:0]
		for i, col := range p.positions {
			n, err := b.TextBinaryBytes(ctx, row, col)
			if err != nil {
				return nil, false, err
			}
			typ := p.key.Fields[i].Type
			if n != 0 && len(cells) > 1 && (typ.GetFixedBytes() != 0 || typ.GetPrimitive() == pb.PrimitiveType_PRIMITIVE_TYPE_BINARY) {
				binaryColumns = append(binaryColumns, i)
			}
			if width := typ.GetFixedBytes(); width != 0 {
				// The binding's base size already charges the declared width, including for NULL.
				if uint64(n) > uint64(width) {
					return nil, false, keyTooLarge(ctx)
				}
				continue
			}
			if n > room {
				return nil, false, keyTooLarge(ctx)
			}
			room -= n
		}
		omit := false
		pending := binaryColumns
		for i, col := range p.positions {
			if len(pending) != 0 && i == pending[0] {
				pending = pending[1:]
				continue
			}
			cell, err := b.Cell(ctx, row, col)
			if err != nil {
				return nil, false, err
			}
			cells[i] = cell
			if _, null := cell.Value.(*pb.Scalar_Null); null {
				if err := checkKeyNull(ctx, p.key, p.key.Fields[i], cell); err != nil {
					return nil, false, err
				}
				omit = true
			}
		}
		if omit {
			return nil, false, nil
		}
		for _, i := range binaryColumns {
			cell, err := b.Cell(ctx, row, p.positions[i])
			if err != nil {
				return nil, false, err
			}
			cells[i] = cell
		}
		key, present, err := encodeMeasured(ctx, cells, p.limit-room, scratch)
		if present {
			scratch = key
		}
		return key, present, err
	})
}

// rowKey encodes one row by position, reporting an omitted tuple separately from an encoding failure.
type rowKey func(int) ([]byte, bool, error)

// countKeys checks the row bound before encoding and copies a borrowed key only on its first occurrence, after
// checking the distinct and payload bounds. Repeated keys update their original count without retaining new bytes.
// Monotone encodings and revisits to either of the last two distinct keys aggregate in place. A reversal past the
// first key proves the key is distinct, so either capacity bound can refuse it without indexing the prefix.
// A revisit to the first key increments its count regardless of capacity.
// A final reversal uses a binary search to count a duplicate or insert a new key in order within the bounds.
// If another key cannot fit, an interior miss is also refused without indexing the prefix.
// Other nonfinal reversals index the prefix for arbitrary order;
// an entirely descending prefix needs only one reversal to return ascending keys.
// Cancellation observed after a successful encoding discards the key before capacity checks or aggregation.
func (p *keyProjection) countKeys(ctx context.Context, n int, lim countLimits, room int, encode rowKey) ([]keyCount, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if p == nil || p.key == nil || lim.rows <= 0 || lim.keys <= 0 || room <= 0 {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("baseline requires a bound key and positive limits"))
	}
	exhausted := func(msg string) error {
		return errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.Join(errors.New(msg), errors.ErrPermanent))
	}
	if n > lim.rows {
		return nil, exhausted("index row count exceeds build limit")
	}
	var positions map[string]int
	direction := 0
	out := make([]keyCount, 0)
	for i := range n {
		key, present, err := encode(i)
		if err != nil {
			return nil, err
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !present {
			continue
		}
		insertAt := len(out)
		if positions == nil && len(out) > 0 {
			last := &out[len(out)-1]
			if string(key) == last.key {
				last.count++
				continue
			}
			order := 1
			if string(key) < last.key {
				order = -1
			}
			switch {
			case direction == 0:
				direction = order
			case order != direction:
				prev := &out[len(out)-2]
				if string(key) == prev.key {
					prev.count++
					continue
				}
				first := cmp.Compare(string(key), out[0].key)
				if first == 0 {
					out[0].count++
					continue
				}
				if _, fits := runRoom(room, len(key)); !fits || len(out) == lim.keys || i == n-1 {
					pos, found := 0, false
					if first != -direction {
						pos, found = slices.BinarySearchFunc(out, key, func(entry keyCount, target []byte) int {
							return direction * cmp.Compare(entry.key, string(target))
						})
					}
					if !found {
						insertAt = pos
						break
					}
					if i == n-1 {
						out[pos].count++
						continue
					}
				}
				positions = make(map[string]int, len(out))
				for pos, entry := range out {
					positions[entry.key] = pos
				}
			}
		}
		if positions != nil {
			if pos, found := positions[string(key)]; found {
				out[pos].count++
				continue
			}
		}
		if len(out) == lim.keys {
			return nil, exhausted("distinct index keys exceed build limit")
		}
		var ok bool
		if room, ok = runRoom(room, len(key)); !ok {
			return nil, runFull(ctx)
		}
		s := string(key)
		if positions != nil {
			positions[s] = len(out)
		}
		out = slices.Insert(out, insertAt, keyCount{s, 1})
	}
	if positions != nil {
		slices.SortFunc(out, func(a, b keyCount) int { return cmp.Compare(a.key, b.key) })
	} else if direction < 0 {
		slices.Reverse(out)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// changes derives a replacement run from two complete row images under the same binding. Both images must fit
// the row and distinct-key limits separately. The output also fits the distinct-key limit; keys removed from
// the final image have a zero SET count. When only one image has keys, its private sorted counts supply the output
// without another merge buffer. Omission means unchanged, not zero. Nothing is published or read.
func (p *keyProjection) changes(ctx context.Context, before, after []*pb.Row, limits countLimits) ([]keyCount, error) {
	old, err := p.counts(ctx, before, limits)
	if err != nil {
		return nil, err
	}
	next, err := p.counts(ctx, after, limits)
	if err != nil {
		return nil, err
	}
	if len(old) == 0 {
		if len(next) == 0 {
			return nil, nil
		}
		return next, nil
	}
	if len(next) == 0 {
		for i := range old {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			old[i].count = 0
		}
		return old, nil
	}
	var out []keyCount
	for i, j := 0, 0; i < len(old) || j < len(next); {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var changed keyCount
		switch {
		case j == len(next) || i < len(old) && old[i].key < next[j].key:
			changed.key = old[i].key
			i++
		case i == len(old) || next[j].key < old[i].key:
			changed = next[j]
			j++
		default:
			l, r := old[i], next[j]
			i++
			j++
			if l.count == r.count {
				continue
			}
			changed = r
		}
		if len(out) == limits.keys {
			return nil, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted,
				errors.Join(errors.New("index replacement run exceeds distinct key limit"), errors.ErrPermanent))
		}
		out = append(out, changed)
	}
	return out, nil
}
