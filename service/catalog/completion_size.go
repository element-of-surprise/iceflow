package catalog

import (
	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// wireChild sizes a length-delimited protobuf field including its tag and length prefix, without allocating it.
func wireChild(field protowire.Number, size int64) int64 {
	return int64(protowire.SizeTag(field)+protowire.SizeVarint(uint64(size))) + size
}

// childGrowth includes any change in length-prefix width when a present child's payload grows by delta.
func childGrowth(child proto.Message, delta int64) int64 {
	if delta == 0 {
		return 0
	}
	before := int64(proto.Size(child))
	return delta + int64(protowire.SizeVarint(uint64(before+delta))-protowire.SizeVarint(uint64(before)))
}

// observeGrowth sizes a still-unset observation becoming true. All v1 observation field numbers are below 16.
func observeGrowth(observed bool) int64 {
	if observed {
		return 0
	}
	return 2
}

// completionSize measures the bounded v1 root's completion promises, including the conservative padding in
// pending release and failure receipts. It does not construct a clone, copy bodies or stage a settlement.
func completionSize(root *dispatch.ScopeCells) int {
	return int(projectedRoot(root, attemptSizing{}))
}

// attemptSizing optionally substitutes a bounded terminal receipt or adds the proposed writer history on one
// validated first attempt. A history without a terminal substitution preserves the full v1 failure allowance.
type attemptSizing struct {
	tx                model.TransactionID
	terminal, history int64
}

// projectedRoot sizes the v1 completion tree with one optional first-attempt projection. A nonempty tx must name
// a validated first attempt without a terminal. Positive sizes are complete leaf payloads, excluding their wrapper.
// The arithmetic is int64 so a representable leaf need not fit the enclosing protobuf message.
func projectedRoot(root *dispatch.ScopeCells, extra attemptSizing) int64 {
	total := int64(proto.Size(root))
	for _, cursor := range root.Cursors {
		n := observeGrowth(cursor.Observed)
		for _, r := range cursor.Renewals {
			n += childGrowth(r, observeGrowth(r.Observed))
		}
		if r := cursor.Release; r != nil {
			n += childGrowth(r, observeGrowth(r.Observed))
		} else {
			n += wireChild(10, wireChild(4, cursorReleaseLimit))
		}
		total += childGrowth(cursor, n)
	}
	for _, roots := range root.CursorRoots {
		n := observeGrowth(roots.Observed)
		for _, r := range readCreates(roots) {
			if r != nil {
				n += childGrowth(r, observeGrowth(r.Observed))
			}
		}
		total += childGrowth(roots, n)
	}
	for _, a := range root.Allocations {
		var n int64
		if a.FinalCharge == 0 && a.Capacity != 0 {
			n += int64(protowire.SizeTag(3) + protowire.SizeVarint(uint64(a.Capacity)))
		}
		if f := a.FirstAttempt; f != nil {
			terminal := wireChild(3, failureLimit)
			var history int64
			if extra.tx != "" && a.Transaction == string(extra.tx) {
				if extra.terminal != 0 {
					terminal = extra.terminal
				}
				if extra.history != 0 {
					history = wireChild(11, extra.history)
				}
			}
			n += childGrowth(f, attemptGrowth(f, terminal)+history)
		}
		total += childGrowth(a, n)
	}
	return total
}

// attemptGrowth measures growth of a v1 attempt for every promised observation, using terminal for an absent
// terminal receipt. Byte-length growth at each embedding is applied before sizing its parent.
func attemptGrowth(f *dispatch.FirstAttemptBegin, terminal int64) int64 {
	n := observeGrowth(f.Observed)
	if a := f.ReadAdmission; a != nil {
		n += childGrowth(a, observeGrowth(a.Observed))
	}
	if r := f.Reservation; r != nil {
		ticket := observeGrowth(r.Observed)
		for _, u := range r.Renewals {
			ticket += childGrowth(u, observeGrowth(u.Observed))
		}
		if c := r.Clear; c != nil {
			ticket += childGrowth(c, observeGrowth(c.Observed))
		} else {
			ticket += wireChild(8, wireChild(5, clearLimit))
		}
		n += childGrowth(r, ticket)
	}
	if t := f.Terminal; t != nil {
		n += childGrowth(t, observeGrowth(t.Observed))
	} else {
		n += wireChild(8, terminal)
	}
	return n
}
