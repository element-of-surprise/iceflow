package catalog

// Adapted-after-RED helper tests for the two-frontier history prototype (S/history-frontier-opus). They replace the
// pinned TestHistoryObserve and the pinned-API TestHistoryCacheRED, whose history cache API the prototype removes;
// they were written after the native REDs ran and are not themselves RED evidence.

import (
	"encoding/binary"
	"testing"
	"time"

	"github.com/element-of-surprise/iceflow/service/model"
)

var hfAt = time.Date(2026, 10, 25, 12, 0, 0, 0, time.UTC)

// hfRef is the test snapshot at sequence whose bytes hash to a digest starting with d. Its ID's first byte keeps it
// from being the nil UUID, and its last eight hold sequence.
func hfRef(sequence uint64, d byte) historyRef {
	id := model.SnapshotID{0: 0x5e}
	binary.BigEndian.PutUint64(id[8:], sequence)
	return historyRef{id: id, digest: model.Digest{d}, sequence: sequence}
}

func hfFrontier(sequence uint64, d byte, upper time.Duration) frontier {
	return frontier{ref: hfRef(sequence, d), upper: hfAt.Add(upper)}
}

// TestHistoryAdvanceStable observes more advancing heads than the pinned cache held, none ending a window. Pending
// and every window it bounds must stay where the first observation put them, however many heads follow.
func TestHistoryAdvanceStable(t *testing.T) {
	t.Parallel()

	var h history
	never := func(time.Time) bool { return false }
	first := hfFrontier(1, 1, time.Minute)
	for i := uint64(1); i <= 1<<16+1; i++ {
		if _, capture := h.advance(hfFrontier(i, 1, time.Duration(i)*time.Minute), never); capture {
			t.Fatalf("TestHistoryAdvanceStable: head %d started a capture without an expired frontier", i)
		}
	}
	if got := h.load(); got != (frontiers{pending: first}) {
		t.Fatalf("TestHistoryAdvanceStable: got frontiers %+v, want only pending %+v", got, first)
	}
	c := h.load().cover()
	c.visit(hfRef(1, 1))
	until, gone, err := c.end(1, 5*time.Minute)
	if want := hfAt.Add(6 * time.Minute); err != nil || gone || !until.Equal(want) {
		t.Errorf("TestHistoryAdvanceStable: genesis window got %s/%t/%v, want %s", until, gone, err, want)
	}
}

// TestHistoryAdvance steps one history through tightening, promotion, capture and a later promotion. ended reports a
// window ended when its bound is no later than the step's cutoff; a zero cutoff ends none.
func TestHistoryAdvance(t *testing.T) {
	t.Parallel()

	a, a2, b, c := hfFrontier(2, 1, 61*time.Second), hfFrontier(2, 2, 30*time.Second), hfFrontier(5, 1, 400*time.Second), hfFrontier(6, 1, 410*time.Second)
	tight := frontier{ref: a.ref, upper: hfAt.Add(50 * time.Second)}
	var h history
	steps := []struct {
		name        string
		head        frontier
		cutoff      time.Duration
		wantFrom    historyRef
		wantCapture bool
		// captured, when set, ends the capture started by this step.
		captured func(h *history)
		want     frontiers
	}{
		{name: "first observation becomes pending", head: a, want: frontiers{pending: a}},
		{name: "another digest at pending's ID and sequence does not tighten it", head: a2, want: frontiers{pending: a}},
		{name: "an earlier observation of pending tightens it", head: tight, want: frontiers{pending: tight}},
		{name: "a later head while pending's window runs changes nothing", head: b, cutoff: 49 * time.Second, want: frontiers{pending: tight}},
		{
			name: "pending's window ended: it expires and a newer head starts a capture", head: b, cutoff: 50 * time.Second,
			wantFrom: a.ref, wantCapture: true, want: frontiers{expired: tight},
		},
		{name: "a second capture waits for the first, which found no descent", head: c, cutoff: 50 * time.Second,
			captured: func(h *history) { h.captured(a.ref, b, false) }, want: frontiers{expired: tight}},
		{
			name: "a verified descendant becomes pending", head: b, cutoff: 50 * time.Second, wantFrom: a.ref, wantCapture: true,
			captured: func(h *history) { h.captured(a.ref, b, true) }, want: frontiers{expired: tight, pending: b},
		},
		{name: "a later head never replaces pending", head: c, cutoff: 399 * time.Second, want: frontiers{expired: tight, pending: b}},
		{
			name: "pending's window ended: the expired frontier is never pending again", head: b, cutoff: 400 * time.Second,
			want: frontiers{expired: b},
		},
		{name: "an older head starts no capture", head: a, cutoff: 400 * time.Second, want: frontiers{expired: b}},
		{
			name: "a capture from a replaced expired frontier is dropped", head: c, cutoff: 400 * time.Second, wantFrom: b.ref, wantCapture: true,
			captured: func(h *history) { h.captured(a.ref, c, true) }, want: frontiers{expired: b},
		},
	}
	for _, step := range steps {
		cutoff := hfAt.Add(step.cutoff)
		from, capture := h.advance(step.head, func(upper time.Time) bool { return step.cutoff != 0 && !upper.After(cutoff) })
		if from != step.wantFrom || capture != step.wantCapture {
			t.Errorf("TestHistoryAdvance(%s): got capture %+v/%t, want %+v/%t", step.name, from, capture, step.wantFrom, step.wantCapture)
		}
		if step.captured != nil {
			step.captured(&h)
		}
		if got := h.load(); got != step.want {
			t.Errorf("TestHistoryAdvance(%s): got frontiers %+v, want %+v", step.name, got, step.want)
		}
	}
}

// TestHistoryCoverEnd checks which windows a walk's visits bound: a frontier bounds only the windows of snapshots
// older than itself and only once the walk passed through its exact snapshot.
func TestHistoryCoverEnd(t *testing.T) {
	t.Parallel()

	const window = 5 * time.Minute
	f := frontiers{expired: hfFrontier(4, 1, time.Minute), pending: hfFrontier(9, 1, 7*time.Minute)}
	pendingEnd := hfAt.Add(12 * time.Minute)
	tests := []struct {
		name      string
		visits    []historyRef
		successor uint64
		wantUntil time.Time
		wantGone  bool
	}{
		{name: "no visited frontier bounds nothing", successor: 3},
		{name: "a newer successor than pending is unbounded", visits: []historyRef{f.pending.ref}, successor: 10},
		{name: "pending bounds its own parent's window", visits: []historyRef{f.pending.ref}, successor: 9, wantUntil: pendingEnd},
		{name: "pending bounds older windows", visits: []historyRef{f.pending.ref}, successor: 5, wantUntil: pendingEnd},
		{name: "expired's own window waits for its successor", visits: []historyRef{f.pending.ref, f.expired.ref}, successor: 5, wantUntil: pendingEnd},
		{name: "expired ended its parent's window", visits: []historyRef{f.pending.ref, f.expired.ref}, successor: 4, wantGone: true},
		{name: "expired ended older windows", visits: []historyRef{f.expired.ref}, successor: 1, wantGone: true},
		{name: "expired alone leaves its own window unbounded", visits: []historyRef{f.expired.ref}, successor: 5},
		{name: "another digest at expired's sequence is not expired", visits: []historyRef{hfRef(4, 2)}, successor: 4},
		{
			name: "another ID at pending's digest and sequence is not pending", successor: 9,
			visits: []historyRef{{id: model.SnapshotID{0: 0x0e}, digest: f.pending.ref.digest, sequence: 9}},
		},
	}
	for _, test := range tests {
		c := f.cover()
		for _, r := range test.visits {
			c.visit(r)
		}
		until, gone, err := c.end(test.successor, window)
		if err != nil || gone != test.wantGone || !until.Equal(test.wantUntil) {
			t.Errorf("TestHistoryCoverEnd(%s): got %s/%t/%v, want %s/%t", test.name, until, gone, err, test.wantUntil, test.wantGone)
		}
	}
	var none cover
	none.visit(historyRef{})
	if until, gone, err := none.end(0, window); err != nil || gone || !until.IsZero() {
		t.Errorf("TestHistoryCoverEnd: absent frontiers got %s/%t/%v, want unbounded", until, gone, err)
	}
}
