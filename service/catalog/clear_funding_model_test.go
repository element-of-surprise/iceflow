package catalog_test

import "testing"

// clearFundingState models a single installed terminal reservation, an uncertain old clear (bit 0) and two candidate
// recovery calls (bits 1 and 2). A candidate can inspect the initial provider version and installed registry only
// while holding its own distinct lease. A stalled provider CAS can be evaluated after that lease changes.
// The only physical target transition is an exact removal at that installed version. No transition reuses a lease.
// Inspection combines reads: its own lease bars earlier holders from applying, and the later CAS checks the root.
// Settlement combines readback and a winning root CAS: the cleared target never reverts in this fixture. Loss of
// the settlement reply is not modeled. An acknowledged CAS makes a receipt available but does not force a send.
type clearFundingState struct {
	history, charged          uint8
	inspected, attempted, ack uint8
	sent, delivered           uint8
	applied                   uint8
	observed                  bool
	lease                     uint8
}

// clearFundingPolicy selects a pending-operation and byte limit and, for counterexamples only, one removed guard.
// The old operation uses one slot and six bytes. A new operation needs its own slot and six bytes; exact confirmation
// releases both envelopes but does not erase the evidence. These small integers are logical units, not Azure quotas.
type clearFundingPolicy struct {
	ops, bytes int
	mutant     string
}

// clearCount counts distinct fixture operations in mask.
func clearCount(mask uint8) int {
	return int(mask&1) + int(mask>>1&1) + int(mask>>2&1)
}

// next enumerates physical and provider transitions separately. A stopped schedule models a sender that disappears
// before dispatch or a dispatched request that never reaches the backend. A root CAS can also apply without its
// caller learning the outcome. Neither loss makes another send of the same enrollment eligible.
func (s clearFundingState) next(p clearFundingPolicy, yield func(string, clearFundingState)) {
	for i, name := range [...]string{"old", "A", "B"} {
		bit := uint8(1 << i)
		canInspect := s.lease == uint8(i) || p.mutant == "inspect-lease"
		installed := s.applied == 0 || p.mutant == "inspect-target"
		if i > 0 && canInspect && s.inspected&bit == 0 && s.history == 1 && !s.observed && installed {
			n := s
			n.inspected |= bit
			yield(name+" inspects root and registry", n)
		}
		if s.inspected&bit != 0 && s.attempted&bit == 0 {
			n := s
			n.attempted |= bit
			yield(name+" CAS absent or refused", n)
			count := clearCount(s.charged | bit)
			room := (p.ops >= count || p.mutant == "ops") && (p.bytes >= 6*count || p.mutant == "bytes")
			if room && ((s.history == 1 && !s.observed) || p.mutant == "CAS") {
				n.history |= bit
				n.charged |= bit
				if p.mutant == "overwrite" {
					n.history &^= 1
				}
				if p.mutant == "transfer" {
					n.charged &^= 1
				}
				yield(name+" CAS applied without receipt", n)
				n.ack |= bit
				yield(name+" CAS acknowledged", n)
			}
		}
		if i > int(s.lease) {
			n := s
			n.lease = uint8(i)
			yield(name+" takes the target lease", n)
		}
		if s.history&bit != 0 && s.sent&bit == 0 && (s.ack&bit != 0 || p.mutant == "receipt") {
			n := s
			n.sent |= bit
			yield(name+" sends", n)
		}
		if s.sent&bit != 0 && s.delivered&bit == 0 {
			n := s
			n.delivered |= bit
			if s.applied == 0 && (s.lease == uint8(i) || p.mutant == "target-lease") {
				n.applied = bit
			}
			yield(name+" evaluated at target", n)
		}
	}
	if !s.observed && (s.applied != 0 || p.mutant == "absence") {
		n := s
		n.charged, n.observed = 0, true
		yield("observe target and settle", n)
	}
}

// violation checks the safety conditions independently of the transitions. In particular, physical application is
// distinct from the read that releases funding. Two requests for identical removal bytes need two envelopes, not two
// charges for the retained reservation; that unchanged target delta is not part of this model's pending capacity.
func (s clearFundingState) violation(p clearFundingPolicy) string {
	switch {
	case s.history&1 == 0:
		return "lost original enrollment"
	case clearCount(s.history) > 2:
		return "two replacements enrolled against one provider version"
	case clearCount(s.charged) > p.ops || 6*clearCount(s.charged) > p.bytes:
		return "overbooked pending capacity"
	case s.sent&^s.ack != 0:
		return "sent without own acknowledgement"
	case s.observed && s.applied == 0:
		return "settled while registry still installed"
	case !s.observed && s.charged != s.history:
		return "released an unconfirmed charge"
	case s.applied == 1 && s.inspected != 0, s.applied == 2 && s.inspected&4 != 0:
		return "earlier holder applied and later holder inspected installed target"
	}
	return ""
}

// TestClearFundingModel explores every enabled interleaving within this three-operation fixture. The proposed
// extra clear is allowed at most once; losing its receipt while the old request is fenced can strand the scope.
// Even a candidate that cannot enroll can take the lease and fence the old request. The receipt oracle checks
// the dispatch rule itself, not a derived double-send consequence. The fixture
// assumes external recovery admission, exclusive scope, distinct non-reused leases and versions, and intact
// records. It implements no recovery entry point, authority, real provider or Blob request.
func TestClearFundingModel(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		p    clearFundingPolicy
		want string
	}{
		{"Success: both envelopes fit", clearFundingPolicy{2, 12, ""}, ""},
		{"Success: spare room still permits only one replacement", clearFundingPolicy{3, 18, ""}, ""},
		{"Success: a single available slot excludes recovery", clearFundingPolicy{1, 12, ""}, ""},
		{"Success: one byte short excludes recovery", clearFundingPolicy{2, 11, ""}, ""},
		{"Error: reuse pending operation", clearFundingPolicy{1, 12, "ops"}, "overbooked pending capacity"},
		{"Error: reuse pending bytes", clearFundingPolicy{2, 11, "bytes"}, "overbooked pending capacity"},
		{"Error: replace historical enrollment", clearFundingPolicy{2, 12, "overwrite"}, "lost original enrollment"},
		{"Error: transfer original charge", clearFundingPolicy{2, 12, "transfer"}, "released an unconfirmed charge"},
		{"Error: target ignores current lease", clearFundingPolicy{2, 12, "target-lease"},
			"earlier holder applied and later holder inspected installed target"},
		{"Error: inspect without fresh target lease", clearFundingPolicy{2, 12, "inspect-lease"},
			"earlier holder applied and later holder inspected installed target"},
		{"Error: inspect after removal", clearFundingPolicy{2, 12, "inspect-target"},
			"earlier holder applied and later holder inspected installed target"},
		{"Error: ignore competing root version", clearFundingPolicy{3, 18, "CAS"}, "two replacements enrolled against one provider version"},
		{"Error: send from readback after lost provider acknowledgement", clearFundingPolicy{2, 12, "receipt"},
			"sent without own acknowledgement"},
		{"Error: settle on absence of a cleared registry", clearFundingPolicy{2, 12, "absence"}, "settled while registry still installed"},
	}
	for _, test := range tests {
		type node struct {
			state clearFundingState
			path  []string
		}
		start := clearFundingState{history: 1, ack: 1, charged: 1}
		queue := []node{{state: start}}
		seen := map[clearFundingState]bool{start: true}
		var winners uint8
		var stranded, unfundedStop bool
		var found string
		var witness []string
		for len(queue) != 0 {
			s, path := queue[0].state, queue[0].path
			queue = queue[1:]
			if len(seen) > 50000 || len(path) > 18 {
				t.Fatalf("%s: exploration exceeded its bound at %v", test.name, path)
			}
			if found = s.violation(test.p); found != "" {
				witness = path
				break
			}
			if s.observed {
				winners |= s.applied
			}
			leaf := true
			s.next(test.p, func(step string, n clearFundingState) {
				leaf = false
				if !seen[n] {
					seen[n] = true
					queue = append(queue, node{n, append(path[:len(path):len(path)], step)})
				}
			})
			if leaf && s.attempted == 6 && s.ack == 1 && s.sent == 1 && s.delivered == 1 && !s.observed && s.applied == 0 {
				stranded = stranded || clearCount(s.history) == 2
				unfundedStop = unfundedStop || s.history == 1
			}
		}
		if found != test.want {
			t.Errorf("%s: violation %q, want %q; trace %v (%d states)", test.name, found, test.want, witness, len(seen))
		}
		if found != "" {
			s := start
			for _, step := range witness {
				matches := 0
				s.next(test.p, func(label string, next clearFundingState) {
					if label == step {
						matches++
						s = next
					}
				})
				if matches != 1 {
					t.Fatalf("%s: ambiguous or missing step %q in witness %v", test.name, step, witness)
				}
			}
			if got := s.violation(test.p); got != found {
				t.Errorf("%s: replay of %v reached %q, want %q", test.name, witness, got, found)
			}
		}
		if test.want == "" {
			room := test.p.ops >= 2 && test.p.bytes >= 12
			wantWinners := uint8(1)
			if room {
				wantWinners = 7
			}
			if winners != wantWinners || stranded != room || !unfundedStop {
				t.Errorf("%s: reached winners %03b, stranded pair %t, no replacement %t", test.name, winners, stranded, unfundedStop)
			}
		}
	}
}
