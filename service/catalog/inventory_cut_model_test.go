package catalog_test

import "testing"

// inventoryTrace records the listed set, the physical set at final page receipt, every set that existed during
// listing, and whether a check refused the observation. In an object set, bit 0 names A and bit 1 names B.
type inventoryTrace struct {
	listed, end, history uint8
	rejected             bool
}

// scanCreates applies each arrival just before its step; 9 never arrives. Reversing order covers both intermediate
// states when arrivals share a gap. Listing samples A and B at steps 0 and 2 and its final page arrives at 5.
// checks gives each omitted candidate's GET step, or -1 to skip it. Positions can share a non-atomic page.
func scanCreates(arrival [2]int, reversed bool, checks [2]int) inventoryTrace {
	var s inventoryTrace
	var live uint8
	order := [2]int{0, 1}
	if reversed {
		order = [2]int{1, 0}
	}
	s.history = 1 // The empty set existed when the scan started.
	for step := 0; step <= 8; step++ {
		for _, id := range order {
			if arrival[id] == step {
				live |= 1 << id
				if step <= 5 {
					s.history |= 1 << live
				}
			}
		}
		switch step {
		case 0, 2:
			s.listed |= live & (1 << (step / 2))
		case 5:
			s.end = live
		}
		for id, at := range checks {
			bit := uint8(1 << id)
			if step == at && s.listed&bit == 0 && live&bit != 0 {
				s.rejected = true
			}
		}
	}
	return s
}

// TestInventoryCutModel checks exactness at final page receipt and, separately, whether an accepted set ever existed
// during listing. An arrival after its own late GET need not cause refusal. With a single candidate the unchecked
// listing need not match page end but always describes a real instant. Assumptions: stable other objects, complete
// ordered listing, authoritative GETs and no deletes or overwrites. This model does not exercise Blob or capacity.
func TestInventoryCutModel(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name          string
		checks        [2]int
		wantWrongEnd  bool
		wantNeverSeen bool
		single        bool
	}{
		{"Success: confirm every omitted target after the final page", [2]int{6, 7}, false, false, false},
		{"Success: one candidate gives a real instant without checks", [2]int{-1, -1}, true, false, true},
		{"Error: omit the first target's check", [2]int{-1, 7}, true, true, false},
		{"Error: omit the second target's check", [2]int{6, -1}, true, false, false},
		{"Error: accept the unconfirmed paginated list", [2]int{-1, -1}, true, true, false},
		{"Error: check each omission immediately while listing", [2]int{1, 3}, true, true, false},
		{"Error: both positions visited but final page not received", [2]int{3, 4}, true, false, false},
		{"Error: only A checked before the last page arrives", [2]int{4, 7}, true, false, false},
		{"Error: only B checked before the last page arrives", [2]int{6, 4}, true, false, false},
	}
	for _, test := range tests {
		var wrong, impossible, refused, lateAfterCheck bool
		var witness [3]int
		var accepted uint8
		for a := 0; a <= 9; a++ {
			for b := 0; b <= 9; b++ {
				if test.single && b != 9 {
					continue
				}
				for rev := range 2 {
					s := scanCreates([2]int{a, b}, rev != 0, test.checks)
					if s.rejected {
						refused = true
						continue
					}
					accepted |= 1 << s.listed
					if s.listed != s.end && !wrong {
						wrong, witness = true, [3]int{a, b, rev}
					}
					impossible = impossible || s.history&(1<<s.listed) == 0
					lateAfterCheck = lateAfterCheck || (a == 7 && b == 9 && s.listed == 0)
				}
			}
		}
		wantSets := uint8(15)
		if test.single {
			wantSets = 3
		}
		if wrong != test.wantWrongEnd || impossible != test.wantNeverSeen || accepted != wantSets ||
			refused != (test.checks != [2]int{-1, -1}) || !lateAfterCheck {
			t.Fatalf("%s: wrong-end %t (arrivals, reverse: %v), impossible %t, accepted sets %04b, refused %t, late A %t",
				test.name, wrong, witness, impossible, accepted, refused, lateAfterCheck)
		}
	}
}
