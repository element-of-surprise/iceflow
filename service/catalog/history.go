package catalog

import (
	"time"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/concurrency/sync"
)

// A snapshot's history retention window starts when its successor supersedes it and lasts History. An authenticated
// observation of the successor, or of a descendant of it, as current no later than a verified server time bounds that
// start from above. Pin and garbage collection share two such observations of heads of one hash-linked chain:
//
//   - expired, a head whose bound plus History certainly passed: every snapshot older than it is expired;
//   - pending, a later head that descends from expired: every snapshot older than it, and not older than expired, is
//     retained until pending's bound plus History.
//
// A snapshot whose successor is newer than pending is retained without a deadline. Pending stays fixed until its
// window certainly passed; then it becomes expired, and the next head observed becomes pending once its ancestry is
// verified to pass through expired. A snapshot superseded at t therefore expires about two windows after t, however
// many snapshots or observations follow, while the state stays two entries. It starts empty, so a restart starts again
// from its first observation, which only lengthens windows.

// historyRef is a snapshot by ID, the SHA-256 of its exact bytes and its sequence.
type historyRef struct {
	id       model.SnapshotID
	digest   model.Digest
	sequence uint64
}

func historyRefOf(snapshot *model.ImCatalogSnapshot, digest model.Digest) historyRef {
	return historyRef{id: snapshot.GetID(), digest: digest, sequence: snapshot.GetSequence()}
}

// frontier is an authenticated head and the least verified server time upper bound on when it was observed current.
// The zero frontier is absent.
type frontier struct {
	ref   historyRef
	upper time.Time
}

func (f frontier) present() bool { return !f.ref.id.IsZero() }

// frontiers is a copy of the history state. A decision taken on a copy is not changed by a later promotion, and two
// copies are equal only while the state did not change between them.
type frontiers struct {
	expired, pending frontier
}

// history is the frontiers Store shares between Pin and garbage collection.
type history struct {
	mu sync.Mutex
	f  frontiers
	// capturing is set while one caller verifies that a head descends from the expired frontier.
	capturing bool
}

func (h *history) load() frontiers {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.f
}

// advance records head, observed current no later than head.upper. An observation of the exact pending head may
// lower its bound; pending becomes expired once ended reports that History after its bound certainly passed. The first
// observation becomes pending. After a promotion, a newer head may become pending only once its ancestry is verified
// to pass through expired: advance then returns expired's ref and capture, and the caller must report the
// verification to captured. Only one capture runs at a time.
func (h *history) advance(head frontier, ended func(upper time.Time) bool) (from historyRef, capture bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	f := &h.f
	if f.pending.ref == head.ref && head.upper.Before(f.pending.upper) {
		f.pending.upper = head.upper
	}
	if f.pending.present() && ended(f.pending.upper) {
		f.expired, f.pending = f.pending, frontier{}
	}
	switch {
	case !f.expired.present() && !f.pending.present():
		f.pending = head
	case f.expired.present() && !f.pending.present() && !h.capturing && head.ref.sequence > f.expired.ref.sequence:
		h.capturing = true
		return f.expired.ref, true
	}
	return historyRef{}, false
}

// captured ends the capture advance started from the expired frontier from. head becomes pending if its ancestry
// passes through from and from is still the expired frontier.
func (h *history) captured(from historyRef, head frontier, descends bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.capturing = false
	if descends && h.f.expired.ref == from && !h.f.pending.present() {
		h.f.pending = head
	}
}

// observe records v's authenticated head, whose read's calibrated proof bounds when it was current, in the history
// frontiers. A capture's ancestry walk runs outside the history lock; a head that does not descend from the expired
// frontier forks the verified chain.
func (s *Store) observe(ctx context.Context, v verified) error {
	head := frontier{ref: historyRefOf(&v.view.Snapshot, v.digest), upper: v.proof.range_.Hi}
	now := s.clock.now()
	from, capture := s.history.advance(head, func(upper time.Time) bool {
		until, err := addTime(upper, s.args.Retention.History)
		if err != nil {
			return false
		}
		gone, err := v.proof.expired(now, until)
		return err == nil && gone
	})
	if !capture {
		return nil
	}
	cur, digest := v.view.Snapshot, v.digest
	var err error
	for err == nil && cur.GetSequence() > from.sequence {
		cur, digest, err = s.parent(ctx, cur)
	}
	descends := err == nil && historyRefOf(&cur, digest) == from
	s.history.captured(from, head, descends)
	switch {
	case err != nil:
		return err
	case !descends:
		return corrupt(ctx, "current snapshot %s does not descend from snapshot %s it superseded", head.ref.id, from.id)
	}
	return nil
}

// cover is what a walk down one verified hash-linked ancestry learned about a copy of the frontiers: whether it passed
// through each one's exact snapshot.
type cover struct {
	f                frontiers
	expired, pending bool
}

func (f frontiers) cover() cover { return cover{f: f} }

// visit records that the walk passed through r.
func (c *cover) visit(r historyRef) {
	c.expired = c.expired || c.f.expired.present() && r == c.f.expired.ref
	c.pending = c.pending || c.f.pending.present() && r == c.f.pending.ref
}

// end returns when the history window of the snapshot whose exact successor is at sequence successor certainly
// ended. The walk must have visited the successor and every newer snapshot down from its start. gone reports that a
// visited expired frontier is the successor or a descendant of it. Otherwise until is History after the bound of such
// a visited pending frontier, or zero while no frontier bounds the window. A frontier bounds only the windows of
// snapshots older than itself: its own starts only when its successor supersedes it.
func (c *cover) end(successor uint64, window time.Duration) (until time.Time, gone bool, err error) {
	switch {
	case c.expired && c.f.expired.ref.sequence >= successor:
		return time.Time{}, true, nil
	case c.pending && c.f.pending.ref.sequence >= successor:
		until, err := addTime(c.f.pending.upper, window)
		return until, false, err
	}
	return time.Time{}, false, nil
}
