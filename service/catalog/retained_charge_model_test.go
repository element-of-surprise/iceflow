package catalog_test

import "testing"

// chargeSchedule models one already dispatched immutable one-byte create and two unrelated one-byte creates in
// a namespace with one pre-existing byte and a three-byte ceiling. All writers use one permanent allocation root.
// Nothing deletes or overwrites a target. A peer lists once, proposes at most one grant, and can materialize it only
// after the grant succeeds. A grant is never refunded. The two peers have distinct targets and no shared memory.
type chargeSchedule struct {
	phase   [2]int // 0: before list, 1: eligible to CAS, 2: grant acknowledged, 3: applied, 4: refused.
	version [2]int // Observed root version accompanying the listing.
	grants  int    // Root version and number of granted successor creates in the unmodified protocol.
	old     bool   // Whether the pre-restart request has physically applied.
}

// TestRetainedChargeModel checks a candidate private restart rule, not the production admission code. Count every
// listed byte plus the entire charge of each unsettled create, even if it might already be listed. This pessimism
// can refuse work that fits; this model does not claim it is necessary. Each peer observes one listing and root
// version atomically. The fixture covers no mutable status, grant settlement, external writer or Azure I/O.
func TestRetainedChargeModel(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name                            string
		refundOld, refundNew, bypassCAS bool
		wantOver                        bool
	}{
		{name: "Success: outstanding grants stay charged across restart"},
		{name: "Error: refund old create on absence", refundOld: true, wantOver: true},
		{name: "Error: refund successor grant before its create applies", refundNew: true, wantOver: true},
		{name: "Error: unchecked root update permits two grants on one observation", bypassCAS: true, wantOver: true},
	}
	for _, test := range tests {
		seen := map[chargeSchedule]bool{}
		var trace []string
		var servedBeforeOld, refusedAfterOld bool
		var visit func(chargeSchedule, []string)
		visit = func(s chargeSchedule, steps []string) {
			if seen[s] {
				return
			}
			seen[s] = true
			listed := 1
			if s.old {
				listed++
			}
			for _, phase := range s.phase {
				if phase == 3 {
					listed++
					servedBeforeOld = servedBeforeOld || !s.old
				}
			}
			// With one background byte, overrun means all three different creates physically applied.
			if s.old && s.phase == [2]int{3, 3} && trace == nil {
				trace = append([]string(nil), steps...)
			}
			if !s.old {
				n := s
				n.old = true
				visit(n, append(steps, "old create applies"))
			}
			for i, peer := range [...]string{"A", "B"} {
				n := s
				switch s.phase[i] {
				case 0:
					// The stable background byte must be listed. Late creates can only add bytes; every
					// ambiguous create and every successor grant stays charged independently of the list.
					outstanding := 1 + s.grants
					if test.refundOld && !s.old {
						outstanding--
					}
					if test.refundNew && s.phase[1-i] == 2 {
						outstanding--
					}
					if listed+outstanding+1 > 3 {
						n.phase[i] = 4
						refusedAfterOld = refusedAfterOld || s.old && s.grants == 0
					} else {
						n.phase[i], n.version[i] = 1, s.grants
					}
					visit(n, append(steps, peer+" lists and checks headroom"))
				case 1:
					if !test.bypassCAS && s.grants != s.version[i] {
						n.phase[i] = 4
					} else {
						n.phase[i], n.grants = 2, s.version[i]+1
					}
					visit(n, append(steps, peer+" submits grant"))
				case 2:
					n.phase[i] = 3
					visit(n, append(steps, peer+" create applies"))
				}
			}
		}
		visit(chargeSchedule{}, nil)
		if (trace != nil) != test.wantOver || !servedBeforeOld || !refusedAfterOld {
			t.Fatalf("%s: overrun trace %v, unrelated create before late apply %t, pessimistic refusal %t",
				test.name, trace, servedBeforeOld, refusedAfterOld)
		}
	}
}
