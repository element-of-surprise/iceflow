package cluster

import (
	"math/bits"
	"testing"
)

// blocksQuorums models the decision before issuing a recovery grant. Each bit names an exact voter incarnation.
// The fixture supplies a complete, stable set of possible configurations and trusted fences lasting through CAS.
func blocksQuorums(configs []uint8, fenced uint8) bool {
	if len(configs) == 0 {
		return false
	}
	for _, cfg := range configs {
		if cfg == 0 || bits.OnesCount8(cfg&^fenced) >= bits.OnesCount8(cfg)/2+1 {
			return false
		}
	}
	return true
}

// fenceReport models a trusted infrastructure assertion for one generation and process over [from, until).
// It is not a wire format, a credential or evidence from a running machine.
type fenceReport struct {
	generation  gen
	voter       proc
	from, until uint8
}

// reportedFences maps exact predecessor reports to the fixture's four voter slots. A report must cover issue
// through switch, both inclusive. A switch before issue cannot be certified. Disjoint intervals are not
// stitched together; repeated reports add no votes. The fixture must bind a named generation and complete
// identities with one slot per replica ID and one slot per (node, incarnation) pair.
func reportedFences(g gen, voters [4]proc, issue, switchAt uint8, reports []fenceReport) uint8 {
	if g == genNone || switchAt < issue {
		return 0
	}
	for i, voter := range voters {
		if voter.node == 0 || voter.inc == 0 || voter.replica == 0 {
			return 0
		}
		for _, other := range voters[:i] {
			if other.replica == voter.replica || other.node == voter.node && other.inc == voter.inc {
				return 0
			}
		}
	}
	var fenced uint8
	for _, report := range reports {
		if report.generation != g || report.from > issue || report.until <= switchAt {
			continue
		}
		for i, voter := range voters {
			if voter == report.voter {
				fenced |= 1 << i
			}
		}
	}
	return fenced
}

// TestModelFenceSlots distinguishes a genuine replacement from unknown identities and ambiguous bindings,
// even when reports exactly repeat the contradictory slot assignments.
func TestModelFenceSlots(t *testing.T) {
	t.Parallel()
	v := [4]proc{g1, g2, g3, {4, 1, 4}}
	for _, test := range []struct {
		name        string
		generation  gen
		replacement proc
		wantBlocked bool
	}{
		{"Success: original and replacement separately fenced", genG, v[3], true},
		{"Success: removed node returns with a new incarnation and replica", genG, proc{g3.node, g3.inc + 1, 4}, true},
		{"Error: no predecessor generation", genNone, v[3], false},
		{"Error: one fenced incarnation occupies both slots", genG, g1, false},
		{"Error: one process claims two replica IDs", genG, proc{g1.node, g1.inc, 4}, false},
		{"Error: one replica ID names two processes", genG, proc{4, 1, g1.replica}, false},
		{"Error: missing node", genG, proc{0, 1, 4}, false},
		{"Error: missing incarnation", genG, proc{4, 0, 4}, false},
		{"Error: missing replica", genG, proc{4, 1, 0}, false},
	} {
		v[3] = test.replacement
		reports := []fenceReport{{test.generation, g1, 1, 5}, {test.generation, v[3], 1, 5}}
		got := blocksQuorums([]uint8{0b1011}, reportedFences(test.generation, v, 2, 4, reports))
		if got != test.wantBlocked {
			t.Errorf("%s: blocks predecessor quorum = %t", test.name, got)
		}
	}
}

// TestModelFenceReports compares pre-issue decisions for every ordered triple in a fixed report alphabet. After
// an uncertain promotion, A and B might still be the entire group, or D might also vote. The oracle names each
// surviving majority directly. None of the reports supplies the issuer with configuration knowledge.
func TestModelFenceReports(t *testing.T) {
	t.Parallel()
	d := proc{4, 1, 4}
	v := [4]proc{g1, g2, g3, d}
	const issue, switchAt = 2, 4
	type observation struct {
		label  string
		report fenceReport
		// blocked is the oracle's physical effect through the switch, independent of the model's checks.
		blocked uint8
	}
	alphabet := []observation{
		{"A", fenceReport{genG, g1, issue, switchAt + 1}, 1},
		{"B", fenceReport{genG, g2, 0, switchAt + 1}, 2},
		{"removed C", fenceReport{genG, g3, 0, switchAt + 1}, 4},
		{"promoted D", fenceReport{genG, d, 0, switchAt + 1}, 8},
		{"other generation B", fenceReport{genH, g2, 0, switchAt + 1}, 0},
		{"other incarnation B", fenceReport{genG, proc{g2.node, g2.inc + 1, g2.replica}, 0, switchAt + 1}, 0},
		{"other replica B", fenceReport{genG, proc{g2.node, g2.inc, g2.replica + 1}, 0, switchAt + 1}, 0},
		{"other node B", fenceReport{genG, proc{g2.node + 1, g2.inc, g2.replica}, 0, switchAt + 1}, 0},
		{"B ends at switch", fenceReport{genG, g2, 0, switchAt}, 0},
		{"B starts after issue", fenceReport{genG, g2, issue + 1, switchAt + 1}, 0},
		{"B fenced only at issue", fenceReport{genG, g2, issue, issue + 1}, 0},
		{"B fenced again at switch", fenceReport{genG, g2, switchAt, switchAt + 1}, 0},
	}
	for _, x := range alphabet {
		for _, y := range alphabet {
			for _, z := range alphabet {
				fenced := reportedFences(genG, v, issue, switchAt, []fenceReport{x.report, y.report, z.report})
				got := blocksQuorums([]uint8{0b0011, 0b1011}, fenced)
				blocked := x.blocked | y.blocked | z.blocked
				want := blocked&0b0011 != 0 && blocked&0b1001 != 0 && blocked&0b1010 != 0
				if got != want {
					t.Fatalf("issue at %d, switch at %d, reports [%s, %s, %s]: issued=%t, want %t",
						issue, switchAt, x.label, y.label, z.label, got, want)
				}
			}
		}
	}
}

// TestModelFenceWindow checks the issue decision at the boundary of two voters' common fence interval.
// In particular, a backwards switch cannot turn an already ended report into a second lasting fence.
func TestModelFenceWindow(t *testing.T) {
	t.Parallel()
	v := [4]proc{g1, g2, g3, {4, 1, 4}}
	reports := []fenceReport{{genG, g1, 0, 5}, {genG, g2, 1, 4}}
	for _, test := range []struct {
		name        string
		issue, at   uint8
		wantBlocked bool
	}{
		{"Success: both cover immediate switch", 3, 3, true},
		{"Success: both last through later switch", 1, 3, true},
		{"Error: second fence ends at switch", 3, 4, false},
		{"Error: second fence has ended at issue but switch precedes it", 4, 3, false},
	} {
		mask := reportedFences(genG, v, test.issue, test.at, reports)
		if got := blocksQuorums([]uint8{0b0111}, mask); got != test.wantBlocked {
			t.Errorf("%s: fence mask %04b, blocks all predecessor majorities = %t", test.name, mask, got)
		}
	}
}

// TestModelFencing checks every fence subset in one replacement against independently listed minimal quorums.
// It tests neither how the controller learns the possible configurations nor the infrastructure that fences voters.
func TestModelFencing(t *testing.T) {
	t.Parallel()
	const (
		a uint8 = 1 << iota
		b
		c
		d
	)
	tests := []struct {
		name    string
		configs []uint8
		quorums []uint8
	}{
		{"Success: original voters", []uint8{a | b | c}, []uint8{a | b, a | c, b | c}},
		{"Success: C removed and D not yet promoted", []uint8{a | b}, []uint8{a | b}},
		{"Success: promotion reply lost", []uint8{a | b, a | b | d}, []uint8{a | b, a | d, b | d}},
		{"Success: replacement completion unknown", []uint8{a | b | c, a | b, a | b | d}, []uint8{a | b, a | c, b | c, a | d, b | d}},
	}
	for _, test := range tests {
		for fenced := uint8(0); fenced <= a|b|c|d; fenced++ {
			want := true
			for _, quorum := range test.quorums {
				if quorum&fenced == 0 {
					want = false
					break
				}
			}
			if got := blocksQuorums(test.configs, fenced); got != want {
				t.Errorf("%s: fenced=%04b permits issue=%t, want %t", test.name, fenced, got, want)
			}
		}
	}
}

// TestModelFencingCounterexample replays a committed promotion hidden from the issuer by a lost reply. With A
// and C fenced, an issuer remembering only ABC would grant takeover while B and D can still commit in G. The
// duplicate confirmation for A, the fence for C whose node ID D reuses, and a report for a different incarnation
// of D do not block that commit. A report for the exact replacement would block the remaining majority.
func TestModelFencingCounterexample(t *testing.T) {
	t.Parallel()
	m, w := newFixture(defectNone)
	d := proc{g3.node, g3.inc + 1, 4}
	rep := m.add(&w, spec{name: "replace-C", kind: actAssigner, proc: g2, gen: genG, old: g3, fresh: d, crash: true})
	b := m.add(&w, writer("B-writer", g2, genG, 1, 19, 0))
	step := func(i uint8, c choice) {
		t.Helper()
		if err := m.apply(&w, move{i, uint8(c)}); err != nil || w.bad != okay {
			t.Fatalf("actor %d choice %d: err=%v violation=%v", i, c, err, w.bad)
		}
	}
	step(rep, chStep) // Remove C.
	step(rep, chStep) // Add learner D.
	step(rep, chStep) // Promote D; the issuer does not observe the result.
	step(rep, chCrash)
	group := &w.groups[0]
	if group.members != [voters]proc{g1, g2, d} || !group.voter(g2) || !group.voter(d) {
		t.Fatalf("B and D are not a voting majority after replacement: %+v", group)
	}
	const abc, ab, abd = 0b0111, 0b0011, 0b1011
	otherD := d
	otherD.inc++
	voters := [4]proc{g1, g2, g3, d}
	reports := []fenceReport{
		{genG, g1, 0, 5}, {genG, g3, 0, 5}, {genG, g1, 0, 5}, {genG, otherD, 0, 5},
	}
	fenced := reportedFences(genG, voters, 2, 4, reports)
	if !blocksQuorums([]uint8{abc}, fenced) || blocksQuorums([]uint8{ab, abd}, fenced) {
		t.Fatal("expected the stale bootstrap list alone to permit issue")
	}
	exact := append(reports, fenceReport{genG, d, 0, 5})
	if !blocksQuorums([]uint8{abc, ab, abd}, reportedFences(genG, voters, 2, 4, exact)) {
		t.Fatal("fencing the exact replacement did not block the remaining majority")
	}
	// B and D are the two surviving voters, satisfying the ownership model's stateUp assumption.
	step(b, chStep)
	step(b, chStep)
	step(b, chStep)
	if !w.wrote(b) || w.current().gen != genG || w.current().pay[1].data != 19 {
		t.Fatalf("predecessor commit missing: %v", w.current())
	}
}
