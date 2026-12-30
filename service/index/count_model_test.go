package index

import (
	"fmt"
	"testing"
)

// modelRun holds replacement counts for two non-null keys. A present zero shadows every older run.
type modelRun struct {
	have  [2]bool
	count [2]int
}

// modelFault selects one deliberately broken lookup or publication rule for counterexample checks.
type modelFault uint8

const (
	modelSound modelFault = iota
	modelSkipZero
	modelOldest
	modelCapUnique
	modelNullKey
)

// modelProbe returns the visible count in an ordered list of runs, with an optional single rule removed.
func modelProbe(runs []modelRun, key int, fault modelFault) int {
	for n := range runs {
		i := len(runs) - 1 - n
		if fault == modelOldest {
			i = n
		}
		r := runs[i]
		if r.have[key] && !(fault == modelSkipZero && r.count[key] == 0) {
			return r.count[key]
		}
	}
	return 0
}

// modelScan counts the rows of an independent two-slot relation; -1 is SQL NULL and -2 is a vacant slot.
func modelScan(rows [2]int, key int) int {
	n := 0
	for _, row := range rows {
		if row == key {
			n++
		}
	}
	return n
}

// modelHistory enumerates every single-slot replacement through depth three, with and without a full compaction
// after each step. Each prefix checks private counts, its committed branch, and the unchanged parent. A returned
// trace identifies the first disagreement; visits counts completed comparisons of private or published views.
func modelHistory(fault modelFault) (trace string, visits int) {
	var walk func([2]int, []modelRun, int, string) string
	walk = func(rows [2]int, runs []modelRun, depth int, path string) string {
		if depth == 3 {
			return ""
		}
		for slot, old := range rows {
			for next := -2; next <= 1; next++ {
				if next == old {
					continue
				}
				changed := rows
				changed[slot] = next
				var overlay modelRun
				for key := range overlay.count {
					a, b := old, next
					if fault == modelNullKey {
						if a == -1 {
							a = 0
						}
						if b == -1 {
							b = 0
						}
					}
					if a != key && b != key {
						continue
					}
					count := modelProbe(runs, key, fault)
					if a == key {
						count--
					}
					if b == key {
						count++
					}
					if fault == modelCapUnique {
						count = min(count, 1)
					}
					overlay.have[key], overlay.count[key] = true, count
				}
				private := append(runs[:len(runs):len(runs)], overlay)
				step := fmt.Sprintf("%s slot%d=%d", path, slot, next)
				var baseline modelRun
				for key := range baseline.count {
					count := modelProbe(private, key, fault)
					if count != modelScan(changed, key) || modelProbe(runs, key, fault) != modelScan(rows, key) {
						return fmt.Sprintf("%s probe key%d", step, key)
					}
					baseline.have[key], baseline.count[key] = count != 0, count
				}
				visits++
				for _, compact := range []bool{false, true} {
					child := private
					if compact {
						child = []modelRun{baseline}
					}
					published := fmt.Sprintf("%s compact=%t", step, compact)
					for key := range baseline.count {
						if modelProbe(child, key, fault) != modelScan(changed, key) {
							return published
						}
					}
					visits++
					if trace := walk(changed, child, depth+1, published); trace != "" {
						return trace
					}
				}
			}
		}
		return ""
	}
	trace = walk([2]int{-2, -2}, nil, 0, "empty")
	return trace, visits
}

// TestModelIndexCounts checks all 6*(1+12+144) edits and both publication shapes per edit. Each broken variant
// must disagree with a row scan along a concrete path. It runs no SSTable, codec, SQL engine, or index manager.
func TestModelIndexCounts(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		fault   modelFault
		wantErr bool
	}{
		{"Success: absolute counts agree with the rows at every prefix", modelSound, false},
		{"Error: skipping a tombstone resurrects an older count", modelSkipZero, true},
		{"Error: oldest replacement wins", modelOldest, true},
		{"Error: capping private multiplicity at one loses duplicates", modelCapUnique, true},
		{"Error: assigning NULL a key invents a reference", modelNullKey, true},
	}
	for _, test := range tests {
		trace, visits := modelHistory(test.fault)
		if (trace != "") != test.wantErr || !test.wantErr && visits != 3*6*(1+12+144) {
			t.Errorf("%s: trace %q after %d comparisons", test.name, trace, visits)
		}
		if trace != "" {
			t.Logf("%s: %s", test.name, trace)
		}
	}
}
