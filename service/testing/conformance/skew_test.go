package main

import (
	"bytes"
	"encoding/json"
	"io"
	"reflect"
	"strings"
	"testing"

	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/errors"
	"github.com/gostdlib/base/values/sizes"
)

// TestSkewHistory checks both serial orders, overlapping calls, forced ordering, and counterfeit
// histories whose final rows alone look legal. Each trace crosses the same JSON boundary as the CLI.
func TestSkewHistory(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name               string
		change             func(*skewHistory)
		wantErr, wantOrder bool
	}{
		{"Success: s1 then s2", nil, false, false},
		{"Success: overlapping calls reported in reverse order", func(h *skewHistory) {
			h.Commits[0].Return, h.Commits[1].Invoke = 3, 2
			h.Commits[0], h.Commits[1] = h.Commits[1], h.Commits[0]
		}, false, false},
		{"Success: reverse serialization", func(h *skewHistory) {
			h.Commits[0] = skewAttempt{"s2", 1, 2, []skewRow{{5, "apple"}}, []skewRow{{5, "pear"}}}
			h.Commits[1] = skewAttempt{"s1", 3, 4, []skewRow{{5, "pear"}, {7, "pear"}}, []skewRow{{7, "apple"}, {5, "apple"}}}
			h.Final = []skewRow{{5, "apple"}, {7, "apple"}, {11, "banana"}}
		}, false, false},
		{"Error: real time precludes the otherwise valid order", func(h *skewHistory) {
			h.Commits[0].Invoke, h.Commits[0].Return, h.Commits[1].Invoke, h.Commits[1].Return = 3, 4, 1, 2
		}, true, true},
		{"Error: committed stale predicate masked by final rows", func(h *skewHistory) {
			h.Commits[1].Matched = h.Commits[1].Matched[:1]
		}, true, true},
		{"Error: duplicate write conceals missing row", func(h *skewHistory) {
			h.Commits[1].Written[0] = h.Commits[1].Written[1]
		}, true, false},
		{"Error: missing matched row set", func(h *skewHistory) { h.Commits[1].Matched = nil }, true, false},
		{"Error: unchanged unrelated row lost", func(h *skewHistory) { h.Final = h.Final[:2] }, true, false},
		{"Error: indeterminate transaction cannot be silently omitted", func(h *skewHistory) { h.Commits = h.Commits[:1] }, true, false},
		{"Error: reused trace ordinal", func(h *skewHistory) { h.Commits[1].Invoke = h.Commits[0].Return }, true, false},
	}
	for _, test := range tests {
		h := skewHistory{1, "pg-simple-write-skew", []skewAttempt{
			{"s1", 1, 2, []skewRow{{7, "pear"}}, []skewRow{{7, "apple"}}},
			{"s2", 3, 4, []skewRow{{7, "apple"}, {5, "apple"}}, []skewRow{{5, "pear"}, {7, "pear"}}},
		}, []skewRow{{7, "pear"}, {5, "pear"}, {11, "banana"}}}
		if test.change != nil {
			test.change(&h)
		}
		raw, err := json.Marshal(h)
		if err != nil {
			t.Fatal(err)
		}
		if err := readSkewHistory(t.Context(), bytes.NewReader(raw)); (err != nil) != test.wantErr || errors.Is(err, errSkewOrder) != test.wantOrder {
			t.Errorf("%s: unexpected history decision: %v", test.name, err)
		}
		if test.change == nil {
			for _, alias := range []string{`"Session":"s2","session":`, `"ſession":`} {
				input := strings.Replace(string(raw), `"session":`, alias, 1)
				if err := readSkewHistory(t.Context(), strings.NewReader(input)); err == nil {
					t.Errorf("accepted noncanonical protocol member %s", alias)
				}
			}
		}
	}
}

// TestSkewHistoryIntervals compares the two-writer checker with every interleaving of two invoke/effect/return
// triples. It varies peer-row inclusion independently in matched and written sets and tries both serial final images.
func TestSkewHistoryIntervals(t *testing.T) {
	t.Parallel()
	// Selecting three of six positions for s1 fixes both triples; discard the effects to get the reported endpoints.
	const (
		aMatched = 1 << iota
		aWrote
		bMatched
		bWrote
		finalApple
	)
	orders := map[[4]int]map[int]bool{}
	for invoke := 0; invoke < 4; invoke++ {
		for effect := invoke + 1; effect < 5; effect++ {
			for ret := effect + 1; ret < 6; ret++ {
				var peer []int
				for i := range 6 {
					if i != invoke && i != effect && i != ret {
						peer = append(peer, i)
					}
				}
				var ends [4]int
				for i, p := range [4]int{invoke, ret, peer[0], peer[2]} {
					ends[i] = p + 1
					if p > effect {
						ends[i]--
					}
					if p > peer[1] {
						ends[i]--
					}
				}
				if orders[ends] == nil {
					orders[ends] = map[int]bool{}
				}
				// The second writer alone sees and rewrites the first writer's row.
				if effect < peer[1] {
					orders[ends][bMatched|bWrote] = true
				} else {
					orders[ends][aMatched|aWrote|finalApple] = true
				}
			}
		}
	}
	if len(orders) != 6 {
		t.Fatalf("got %d distinct endpoint orders, want 6", len(orders))
	}
	for ends, allowed := range orders {
		for mask := range 32 {
			a := skewAttempt{"s1", ends[0], ends[1], []skewRow{{7, "pear"}}, []skewRow{{7, "apple"}}}
			b := skewAttempt{"s2", ends[2], ends[3], []skewRow{{5, "apple"}}, []skewRow{{5, "pear"}}}
			if mask&aMatched != 0 {
				a.Matched = append(a.Matched, skewRow{5, "pear"})
			}
			if mask&aWrote != 0 {
				a.Written = append(a.Written, skewRow{5, "apple"})
			}
			if mask&bMatched != 0 {
				b.Matched = append(b.Matched, skewRow{7, "apple"})
			}
			if mask&bWrote != 0 {
				b.Written = append(b.Written, skewRow{7, "pear"})
			}
			final := "pear"
			if mask&finalApple != 0 {
				final = "apple"
			}
			h := skewHistory{1, "pg-simple-write-skew", []skewAttempt{a, b}, []skewRow{{5, final}, {7, final}, {11, "banana"}}}
			err := checkSkewHistory(h)
			if allowed[mask] && err != nil || !allowed[mask] && !errors.Is(err, errSkewOrder) {
				t.Fatalf("endpoints %v observation mask %05b: allowed=%t, verdict=%v", ends, mask, allowed[mask], err)
			}
		}
	}
}

// TestSkewRowsEqual checks row identity directly because the reference collector also compares unvalidated observations.
func TestSkewRowsEqual(t *testing.T) {
	t.Parallel()
	want := map[int]string{5: "pear", 7: "pear"}
	for _, test := range []struct {
		name string
		rows []skewRow
		ok   bool
	}{
		{"Error: repeated ID hides an absent row with the same value", []skewRow{{5, "pear"}, {5, "pear"}}, false},
		{"Success: both distinct IDs in reverse order", []skewRow{{7, "pear"}, {5, "pear"}}, true},
	} {
		if got := skewRowsEqual(test.rows, want); got != test.ok {
			t.Errorf("%s: got %t, want %t", test.name, got, test.ok)
		}
	}
}

// BenchmarkSkewRowsEqual measures unordered comparison of the complete three-row fixture, without JSON decoding.
func BenchmarkSkewRowsEqual(b *testing.B) {
	want := map[int]string{5: "apple", 7: "pear", 11: "banana"}
	rows := []skewRow{{11, "banana"}, {5, "apple"}, {7, "pear"}}
	b.ReportAllocs()
	for b.Loop() {
		if !skewRowsEqual(rows, want) {
			b.Fatal("fixture rows differ")
		}
	}
}

// TestHistoryInput verifies that a complete-looking prefix is not evidence until a live input confirms EOF.
func TestHistoryInput(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name   string
		empty  int
		cancel bool
		want   error
	}{
		{"Success: transient stalls before EOF", 99, false, nil},
		{"Error: stalled confirmation", 100, false, io.ErrNoProgress},
		{"Error: cancellation at EOF", 0, true, context.Canceled},
	} {
		ctx, cancel := context.WithCancel(t.Context())
		reads := 0
		source := corpusRead(func(p []byte) (int, error) {
			reads++
			if reads == 1 {
				return copy(p, "123"), nil
			}
			if reads <= 1+test.empty {
				return 0, nil
			}
			if test.cancel {
				cancel()
			}
			return 0, io.EOF
		})
		value, err := readHistory[int](ctx, source)
		cancel()
		if !errors.Is(err, test.want) || test.want != nil && value != 0 || test.want == nil && value != 123 {
			t.Errorf("%s: got %d, %v", test.name, value, err)
		}
	}
}

// TestHistoryInputSize checks a complete legal history at the byte ceiling. Extra JSON whitespace still counts,
// and a refusal must not expose even the valid prefix or drain the caller's remaining input.
func TestHistoryInputSize(t *testing.T) {
	t.Parallel()
	one := []int{1}
	want := relationHistory{1, "pg-referential-read-write-skew", relationInsert{1, 2, one, one},
		relationDelete{3, 4, one, one, one}, []int{}, one}
	raw, err := json.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}
	atLimit := string(raw) + strings.Repeat(" ", 16*sizes.KiB-len(raw))
	for _, test := range []struct {
		name    string
		extra   string
		unread  int
		wantErr bool
	}{
		{"Success: complete history exactly at limit", "", 0, false},
		{"Error: one extra whitespace byte", " ", 0, true},
		{"Error: unread suffix beyond the first excess byte", " \r\n", 2, true},
	} {
		src := strings.NewReader(atLimit + test.extra)
		got, err := readHistory[relationHistory](t.Context(), src)
		expected := want
		if test.wantErr {
			expected = relationHistory{}
		}
		if (err != nil) != test.wantErr || !reflect.DeepEqual(got, expected) || src.Len() != test.unread {
			t.Errorf("%s: history matches=%t, unread=%d (want %d), err=%v", test.name, reflect.DeepEqual(got, expected), src.Len(), test.unread, err)
		}
	}
}
