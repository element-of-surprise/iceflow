package main

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/gostdlib/base/errors"
)

// TestRelationHistory checks both legal orders, dependency cycles hidden by identical final state, and
// an illegal ordering of otherwise consistent reads. Only complete, nonserial evidence may satisfy the
// reference collector's anomaly branch; malformed evidence must fail without errRelationOrder.
func TestRelationHistory(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name               string
		change             func(*relationHistory)
		wantErr, wantOrder bool
	}{
		{"Success: insert then delete", nil, false, false},
		{"Success: overlapping delete can serialize before insert", func(h *relationHistory) {
			h.Insert.Return, h.Delete.Invoke = 3, 2
			h.Insert.Parent, h.Delete.Child = []int{}, []int{}
		}, false, false},
		{"Error: both transactions miss the other write", func(h *relationHistory) {
			h.Insert.Return, h.Delete.Invoke = 3, 2
			h.Delete.Child = []int{}
		}, true, true},
		{"Error: reads require an order ruled out by real time", func(h *relationHistory) {
			h.Insert.Parent, h.Delete.Child = []int{}, []int{}
		}, true, true},
		{"Error: missing parent observation is not an empty read", func(h *relationHistory) {
			h.Insert.Parent = nil
		}, true, false},
		{"Error: missing child observation is not a missed write", func(h *relationHistory) { h.Delete.Child = nil }, true, false},
		{"Error: missing delete effect", func(h *relationHistory) { h.Delete.Deleted = []int{} }, true, false},
		{"Error: duplicate referencing row", func(h *relationHistory) { h.Children = []int{1, 1} }, true, false},
		{"Error: shared completion event", func(h *relationHistory) { h.Delete.Return = h.Insert.Return }, true, false},
	}
	for _, test := range tests {
		one := []int{1}
		h := relationHistory{1, "pg-referential-read-write-skew", relationInsert{1, 2, one, one}, relationDelete{3, 4, one, one, one}, []int{}, one}
		if test.change != nil {
			test.change(&h)
		}
		raw, err := json.Marshal(h)
		if err != nil {
			t.Fatal(err)
		}
		err = readRelationHistory(t.Context(), bytes.NewReader(raw))
		if (err != nil) != test.wantErr || errors.Is(err, errRelationOrder) != test.wantOrder {
			t.Errorf("%s: got %v, want error=%t, serial-order violation=%t", test.name, err, test.wantErr, test.wantOrder)
		}
	}
}

// TestRelationHistoryIntervals places one atomic effect between each call's invocation and return. It compares
// the checker's verdict for every endpoint order and all four combinations of the two reads affected by a peer.
// Each reference control must accept only its own endpoint order and read pair, even with gaps in event ordinals.
func TestRelationHistoryIntervals(t *testing.T) {
	t.Parallel()
	type intervals [4]int // insert invoke/return, then delete invoke/return
	type reads struct{ parent, child bool }
	controls := []struct {
		schedule relationSchedule
		events   intervals
		seen     reads
	}{
		{relationOverlap, intervals{1, 3, 2, 4}, reads{true, false}},
		{relationInsertFirst, intervals{1, 2, 3, 4}, reads{true, true}},
		{relationDeleteFirst, intervals{3, 4, 1, 2}, reads{false, false}},
	}
	bag := func(present bool) []int {
		if present {
			return []int{1}
		}
		return []int{}
	}
	for _, events := range []intervals{{1, 2, 3, 4}, {1, 3, 2, 4}, {1, 4, 2, 3}, {2, 3, 1, 4}, {2, 4, 1, 3}, {3, 4, 1, 2}} {
		// Two distinct effect slots between adjacent endpoints suffice even when both calls must fit in that gap.
		allowed := map[reads]bool{}
		for insert := 3*events[0] + 1; insert < 3*events[1]; insert++ {
			for del := 3*events[2] + 1; del < 3*events[3]; del++ {
				if insert != del && insert%3 != 0 && del%3 != 0 {
					allowed[reads{parent: insert < del, child: del > insert}] = true
				}
			}
		}
		for _, seen := range []reads{{}, {parent: true}, {child: true}, {true, true}} {
			h := relationHistory{1, "pg-referential-read-write-skew",
				relationInsert{10 * events[0], 10 * events[1], bag(seen.parent), bag(true)},
				relationDelete{10 * events[2], 10 * events[3], bag(true), bag(seen.child), bag(true)}, bag(false), bag(true)}
			err := checkRelationHistory(h)
			if allowed[seen] && err != nil || !allowed[seen] && !errors.Is(err, errRelationOrder) {
				t.Fatalf("intervals %v reads %+v: allowed=%t, verdict=%v", events, seen, allowed[seen], err)
			}
			for _, control := range controls {
				want := events == control.events && seen == control.seen
				if err := checkRelationControl(h, control.schedule); (err == nil) != want {
					t.Fatalf("schedule %d intervals %v reads %+v: want accepted=%t, got %v", control.schedule, events, seen, want, err)
				}
			}
		}
	}
}
