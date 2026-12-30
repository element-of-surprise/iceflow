package main

import (
	"bytes"
	"encoding/json"
	"io"
	"testing"

	"github.com/gostdlib/base/errors"
)

// TestBalanceHistory distinguishes the snapshot-isolation anomaly from legal serial histories with the same final rows.
func TestBalanceHistory(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name               string
		change             func(*balanceHistory)
		wantErr, wantOrder bool
	}{
		{"Success: both writers before reader", nil, false, false},
		{"Success: reader between writers", func(h *balanceHistory) { h.Reader.Reads[1] = "0" }, false, false},
		{"Success: reader before either writer", func(h *balanceHistory) { h.Reader.Reads = []string{"0", "0"} }, false, false},
		{"Success: first writer before second", func(h *balanceHistory) { h.Second.Reads[1] = "20" }, false, false},
		{"Error: snapshot anomaly despite correct final state", func(h *balanceHistory) { h.Reader.Reads[0] = "0" }, true, true},
		{"Error: reader returned before second writer began", func(h *balanceHistory) { h.Second.Invoke = 6 }, true, true},
		{"Error: duplicate invocation", func(h *balanceHistory) { h.Reader.Invoke = h.First.Invoke }, true, false},
		{"Error: missing reader write observation", func(h *balanceHistory) { h.Reader.Writes = nil }, true, false},
		{"Error: missing final account", func(h *balanceHistory) { h.Final = h.Final[:1] }, true, false},
		{"Error: partial reader observation", func(h *balanceHistory) { h.Reader.Reads = h.Reader.Reads[:1] }, true, false},
		{"Error: extra first writer observation", func(h *balanceHistory) { h.First.Reads = append(h.First.Reads, "0") }, true, false},
		{"Error: unreadable second writer balance", func(h *balanceHistory) { h.Second.Reads[1] = "not recorded" }, true, false},
	} {
		h := balanceHistory{Version: 1, Case: "pg-read-only-anomaly",
			First: balanceCall{1, 4, []string{"0"}, []string{"20"}}, Second: balanceCall{2, 7, []string{"0", "0"}, []string{"-11"}},
			Reader: balanceCall{3, 5, []string{"-11", "20"}, []string{}}, Final: []string{"-11", "20"}}
		if test.change != nil {
			test.change(&h)
		}
		raw, err := json.Marshal(h)
		if err != nil {
			t.Fatal(err)
		}
		if err := readBalanceHistory(t.Context(), bytes.NewReader(raw)); (err != nil) != test.wantErr || errors.Is(err, errBalanceOrder) != test.wantOrder {
			t.Errorf("%s: wrong balance history result: %v", test.name, err)
		}
	}
}

// TestBalanceHistoryTerminalRead checks that a complete-looking anomaly is evaluated only on a clean input.
// A terminal source failure accompanying the final bytes is not evidence of either serial or nonserial execution.
func TestBalanceHistoryTerminalRead(t *testing.T) {
	t.Parallel()
	h := balanceHistory{Version: 1, Case: "pg-read-only-anomaly",
		First: balanceCall{1, 4, []string{"0"}, []string{"20"}}, Second: balanceCall{2, 7, []string{"0", "0"}, []string{"-11"}},
		Reader: balanceCall{3, 5, []string{"0", "20"}, []string{}}, Final: []string{"-11", "20"}}
	raw, err := json.Marshal(h)
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name string
		end  error
		want error
	}{
		{"Success: exact EOF confirms the nonserial witness", io.EOF, errBalanceOrder},
		{"Error: read failure with the last byte", io.ErrUnexpectedEOF, io.ErrUnexpectedEOF},
		{"Error: EOF joined with a source failure", errors.Join(io.EOF, io.ErrClosedPipe), io.ErrClosedPipe},
	} {
		input := bytes.NewReader(raw[:len(raw)-1])
		finished := false
		err := readBalanceHistory(t.Context(), corpusRead(func(p []byte) (int, error) {
			if input.Len() > 0 {
				return input.Read(p)
			}
			if finished {
				t.Fatal(test.name, "read after terminal result")
			}
			finished = true
			return copy(p, raw[len(raw)-1:]), test.end
		}))
		if !finished || !errors.Is(err, test.want) || errors.Is(err, errBalanceOrder) != (test.want == errBalanceOrder) {
			t.Fatalf("%s: finished=%t, verdict=%v, want %v", test.name, finished, err, test.want)
		}
	}
}

// TestBalanceHistoryIntervals compares the checker with atomic reads and writes placed strictly inside each call.
// It covers every endpoint order and every assignment of the fixture's before/after balances to the five reads.
// With gaps between event ordinals, each reference control must accept only its particular schedule and reads.
func TestBalanceHistoryIntervals(t *testing.T) {
	t.Parallel()
	type intervals [3][2]int
	type reads [5]string
	type state struct {
		step   [3]int
		events intervals
		tick   int
		x, y   string
		reads  reads
	}
	legal := map[intervals]map[reads]bool{}
	schedules := 0
	var visit func(state)
	visit = func(s state) {
		if s.step == [3]int{3, 3, 3} {
			schedules++
			if legal[s.events] == nil {
				legal[s.events] = map[reads]bool{}
			}
			legal[s.events][s.reads] = true
			return
		}
		for i, step := range s.step {
			next := s
			switch step {
			case 0, 2:
				next.tick += 10
				next.events[i][step/2] = next.tick
			case 1:
				switch i {
				case 0:
					next.reads[0], next.y = s.y, "20"
				case 1:
					next.reads[1], next.reads[2], next.x = s.x, s.y, "-11"
				case 2:
					next.reads[3], next.reads[4] = s.x, s.y
				}
			default:
				continue
			}
			next.step[i]++
			visit(next)
		}
	}
	visit(state{x: "0", y: "0"})
	if schedules != 1680 || len(legal) != 90 {
		t.Fatalf("enumerated %d schedules and %d endpoint orders, want 1680 and 90", schedules, len(legal))
	}
	controls := []struct {
		early  bool
		events intervals
		reads  reads
	}{
		{true, intervals{{20, 30}, {10, 50}, {40, 60}}, reads{"0", "0", "0", "0", "20"}},
		{false, intervals{{20, 30}, {10, 40}, {50, 60}}, reads{"0", "0", "0", "-11", "20"}},
	}
	for events, allowed := range legal {
		for mask := range 32 {
			var observed reads
			for i, after := range (reads{"20", "-11", "20", "-11", "20"}) {
				observed[i] = "0"
				if mask&(1<<i) != 0 {
					observed[i] = after
				}
			}
			h := balanceHistory{Version: 1, Case: "pg-read-only-anomaly",
				First:  balanceCall{events[0][0], events[0][1], observed[:1], []string{"20"}},
				Second: balanceCall{events[1][0], events[1][1], observed[1:3], []string{"-11"}},
				Reader: balanceCall{events[2][0], events[2][1], observed[3:], []string{}},
				Final:  []string{"-11", "20"}}
			err := checkBalanceHistory(h)
			if allowed[observed] && err != nil || !allowed[observed] && !errors.Is(err, errBalanceOrder) {
				t.Fatalf("intervals %v reads %v: allowed=%t, verdict=%v", events, observed, allowed[observed], err)
			}
			for _, control := range controls {
				want := events == control.events && observed == control.reads
				if err := checkBalanceControl(h, control.early); (err == nil) != want {
					t.Fatalf("early=%t intervals %v reads %v: want accepted=%t, got %v", control.early, events, observed, want, err)
				}
			}
		}
	}
}
