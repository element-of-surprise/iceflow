package catalog_test

import "testing"

// clearRoom pairs an operation count with pending bytes. Neither is retained target growth.
type clearRoom struct{ ops, bytes int }

// plus adds the two quantities componentwise.
func (r clearRoom) plus(s clearRoom) clearRoom { return clearRoom{r.ops + s.ops, r.bytes + s.bytes} }

// minus subtracts the two quantities componentwise.
func (r clearRoom) minus(s clearRoom) clearRoom { return clearRoom{r.ops - s.ops, r.bytes - s.bytes} }

// fits reports whether both quantities fit in limit.
func (r clearRoom) fits(limit clearRoom) bool { return r.ops <= limit.ops && r.bytes <= limit.bytes }

// clearPartition tracks explicit old and replacement pending charges in one proposed pool. The fixed seven-byte
// envelope and four-byte removable retained delta use different units of accounting. Events are serial; this
// model contains no CAS, physical request, authority or reader for a new persisted format.
type clearPartition struct {
	limit, ordinary, reserve clearRoom
	old, second, settled     bool
	retained                 int
}

// room returns unused capacity outside both pending charges and the standing reserve.
func (p clearPartition) room() clearRoom {
	r := p.limit.minus(p.ordinary).minus(p.reserve)
	for _, pending := range []bool{p.old, p.second} {
		if pending {
			r = r.minus(clearRoom{1, 7})
		}
	}
	return r
}

// partition carves out the reserve from genuinely free capacity before a replacement can enroll.
func (p *clearPartition) partition(mutant string) bool {
	r := p.room()
	if mutant == "borrow old" {
		r = r.plus(clearRoom{1, 7})
	}
	if !(clearRoom{1, 7}).fits(r) {
		return false
	}
	p.reserve = clearRoom{1, 7}
	return true
}

// grant attempts one unrelated pending operation without changing the pool on refusal.
func (p *clearPartition) grant(bytes int, mutant string) bool {
	r := p.room()
	if mutant == "ignore reserve" {
		r = r.plus(p.reserve)
	}
	n := clearRoom{1, bytes}
	if !n.fits(r) {
		return false
	}
	p.ordinary = p.ordinary.plus(n)
	return true
}

// enroll transfers the whole standing reserve to the second pending clear, at most once.
func (p *clearPartition) enroll(mutant string) bool {
	if !p.old || p.second || (p.reserve != (clearRoom{1, 7}) && mutant != "enroll unfunded") {
		return false
	}
	p.second, p.reserve = true, clearRoom{}
	if mutant == "transfer old" {
		p.old = false
	}
	return true
}

// observe represents one proposed settlement decision over a supplied target observation. No input represents
// evidence about the sender. Observations after settlement never make the two operations pending again.
func (p *clearPartition) observe(read, mutant string) {
	if p.settled && mutant != "forget settlement" {
		return
	}
	if read != "exact at changed version" && !(read == "other at changed version" && mutant == "version only") &&
		!(read == "exact at unproved version" && mutant == "bytes only") {
		return
	}
	p.settled, p.old, p.second = true, false, false
	p.retained -= 4
	if mutant == "credit twice" {
		p.retained -= 4
	}
	if mutant != "return to ordinary" {
		p.reserve = clearRoom{1, 7}
	}
}

// reserveSchedule follows a fixed schedule and returns the first violated accounting contract. Expected charges
// and remaining ordinary capacity come from the row's inputs, not from grant or settlement results.
func reserveSchedule(free clearRoom, grant int, preexisting, canReserve, wantGrant bool, mutant string) string {
	envelope := clearRoom{1, 7}
	p := clearPartition{limit: free.plus(envelope), old: true, retained: 6}
	if preexisting && mutant == "lazy reserve" {
		if p.grant(grant, "") && !p.partition("") && !p.enroll("") {
			return "ordinary grant stranded late reservation"
		}
		return "lazy reserve did not reach expected schedule"
	} else if preexisting {
		p.reserve = envelope
	} else if ok := p.partition(mutant); ok != canReserve {
		if ok {
			return "migration spent committed capacity"
		}
		return "funded migration refused"
	} else if !ok {
		if p.enroll(mutant) {
			return "unfunded second clear enrolled"
		}
		if p.room() != free || !p.old || p.retained != 6 {
			return "unfunded migration changed old obligations"
		}
		return ""
	}
	if ok := p.grant(grant, mutant); ok != wantGrant {
		if ok {
			return "ordinary grant crossed partition"
		}
		return "funded ordinary grant refused"
	}
	wantOrdinary := clearRoom{}
	if wantGrant {
		wantOrdinary = clearRoom{1, grant}
	}
	if !p.enroll(mutant) || p.enroll(mutant) || p.ordinary != wantOrdinary {
		return "second clear not independently funded"
	}
	seenExact := false
	reads := []string{"installed", "other at changed version", "exact at unproved version",
		"exact at changed version", "unavailable", "exact at changed version"}
	for _, read := range reads {
		p.observe(read, mutant)
		seenExact = seenExact || read == "exact at changed version"
		switch {
		case p.settled && !seenExact:
			return "settlement without exact evidence"
		case !p.settled && seenExact:
			return "exact observation not settled"
		case !seenExact && !p.old:
			return "old charge released early"
		case p.old == seenExact || p.second == seenExact:
			return "pending history disagrees with settlement"
		}
		wantRoom := free.minus(envelope).minus(wantOrdinary)
		wantRetained := 6
		if seenExact {
			wantRoom = free.minus(wantOrdinary)
			wantRetained = 2
			// A copy probes whether an unrelated grant can spend one reserved byte after settlement.
			probe := p
			if p.reserve != envelope {
				return "standing reserve not restored"
			}
			if probe.grant(wantRoom.bytes+1, mutant) {
				return "ordinary grant crossed restored reserve"
			}
		}
		if p.retained < wantRetained {
			return "retained delta credited more than once"
		} else if p.retained > wantRetained {
			return "retained delta not credited"
		}
		if r := p.room(); r != wantRoom || r.ops < 0 || r.bytes < 0 || p.ordinary != wantOrdinary {
			return "ordinary balance not conserved"
		}
	}
	return ""
}

// TestStandingClearReserve compares prepartitioned capacity with on-demand migration. Starting with the original
// envelope already charged, the fixed schedules distinguish operation and byte exhaustion, unrelated grant sizes,
// repeated or insufficient readback, and one retained credit for two separately funded operations.
func TestStandingClearReserve(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name                               string
		free                               clearRoom
		grant                              int
		preexisting, canReserve, wantGrant bool
		mutant, want                       string
	}{
		{"Success: existing reserve with no ordinary room", clearRoom{1, 7}, 1, true, true, false, "", ""},
		{"Success: migration refuses no free slot", clearRoom{0, 7}, 1, false, false, false, "", ""},
		{"Success: migration refuses one byte short", clearRoom{1, 6}, 1, false, false, false, "", ""},
		{"Success: ordinary request fits beside reserve", clearRoom{2, 10}, 3, false, true, true, "", ""},
		{"Success: one more ordinary byte refused", clearRoom{2, 10}, 4, false, true, false, "", ""},
		{"Error: migration reuses original funding", clearRoom{0, 7}, 1, false, false, false, "borrow old", "migration spent committed capacity"},
		{"Error: larger grant crosses reserve", clearRoom{2, 10}, 4, false, true, false, "ignore reserve", "ordinary grant crossed partition"},
		{"Error: restore reserve to ordinary room", clearRoom{2, 10}, 3, false, true, true, "return to ordinary", "standing reserve not restored"},
		{"Error: count both enrollments as separate removals", clearRoom{2, 10}, 3, false, true, true, "credit twice", "retained delta credited more than once"},
		{"Error: forget earlier settlement", clearRoom{2, 10}, 3, false, true, true, "forget settlement", "retained delta credited more than once"},
		{"Error: infer removal from version", clearRoom{2, 10}, 3, false, true, true, "version only", "settlement without exact evidence"},
		{"Error: infer removal from bytes", clearRoom{2, 10}, 3, false, true, true, "bytes only", "settlement without exact evidence"},
		{"Error: refill accessible to ordinary grants", clearRoom{2, 10}, 3, false, true, true, "ignore reserve", "ordinary grant crossed restored reserve"},
		{"Error: transfer old pending charge", clearRoom{2, 10}, 3, false, true, true, "transfer old", "old charge released early"},
		{"Error: enroll despite refused migration", clearRoom{0, 7}, 1, false, false, false, "enroll unfunded", "unfunded second clear enrolled"},
		{"Error: defer partition until after grant", clearRoom{1, 7}, 1, true, true, false, "lazy reserve", "ordinary grant stranded late reservation"},
	}
	for _, test := range tests {
		got := reserveSchedule(test.free, test.grant, test.preexisting, test.canReserve, test.wantGrant, test.mutant)
		if got != test.want {
			t.Errorf("%s: violation %q, want %q", test.name, got, test.want)
		}
	}
}
