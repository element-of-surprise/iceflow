package cluster

import (
	"slices"
	"testing"
)

// hostStep names a one-shot event in a fixture with one pre-reserved directory and a successful, held constructor.
// The waiter can expire only after shutdown starts. A handed-off borrower can finish only after admission closes.
type hostStep uint16

const (
	hostReturned hostStep = 1 << iota
	hostBorrowed
	hostClosing
	hostWaitExpired
	hostBorrowDone
	hostStopping
	hostStopped
	hostDisposed
	hostRefunded
)

// hostFault removes one guard from the candidate ownership rules.
type hostFault uint8

const (
	hostIntact hostFault = iota
	hostLateBorrow
	hostSkipJoin
	hostEarlyDispose
	hostWaiterRefund
	hostWaiterSkipsConstructor
)

// hostEnabled reports whether the candidate permits one more event. Construction and native Stop have
// independent return barriers. Neither an expired shutdown waiter nor cancellation completes either operation.
func hostEnabled(s, e hostStep, fault hostFault) bool {
	if s&e != 0 {
		return false
	}
	switch e {
	case hostReturned, hostClosing:
		return true
	case hostBorrowed:
		return s&hostReturned != 0 && (s&hostClosing == 0 || fault == hostLateBorrow)
	case hostWaitExpired:
		return s&hostClosing != 0 && s&hostStopped == 0
	case hostBorrowDone:
		return s&hostBorrowed != 0 && s&hostClosing != 0
	case hostStopping:
		joined := s&hostReturned != 0 || fault == hostWaiterSkipsConstructor && s&hostWaitExpired != 0
		return s&hostClosing != 0 && joined &&
			(s&hostBorrowed == 0 || s&hostBorrowDone != 0 || fault == hostSkipJoin)
	case hostStopped:
		return s&hostStopping != 0
	case hostDisposed:
		return s&hostStopped != 0 || fault == hostEarlyDispose && s&hostStopping != 0
	case hostRefunded:
		return s&hostDisposed != 0 || fault == hostWaiterRefund && s&hostWaitExpired != 0
	}
	return false
}

// hostInvariant checks resources from the observer's side of each transition: admission must still be open
// at handoff, the native user count must be zero at Stop, and directory and charge must outlive native work.
func hostInvariant(before, event hostStep) bool {
	switch event {
	case hostBorrowed:
		return before&hostClosing == 0
	case hostStopping:
		return before&hostReturned != 0 && before&hostClosing != 0 &&
			(before&hostBorrowed == 0 || before&hostBorrowDone != 0)
	case hostDisposed:
		return before&hostStopped != 0
	case hostRefunded:
		return before&hostDisposed != 0
	}
	return true
}

// hostSchedules checks every reachable transition in the fixed nine-event fixture. A violating prefix is
// returned intact for replay; every reachable terminal state must have disposed of the directory and grant.
func hostSchedules(t *testing.T, fault hostFault) []hostStep {
	t.Helper()
	seen := map[hostStep]bool{}
	var walk func(hostStep, []hostStep) []hostStep
	walk = func(s hostStep, trace []hostStep) []hostStep {
		if seen[s] {
			return nil
		}
		seen[s] = true
		if len(seen) > 512 || len(trace) > 9 {
			t.Fatal("host lifecycle model exceeded its state or event bound")
		}
		moved := false
		for step := hostStep(1); step <= hostRefunded; step <<= 1 {
			if !hostEnabled(s, step, fault) {
				continue
			}
			moved = true
			path := append(trace, step)
			if !hostInvariant(s, step) {
				return path
			}
			if failed := walk(s|step, path); failed != nil {
				return failed
			}
		}
		if !moved && s&hostRefunded == 0 {
			t.Fatalf("stranded host lifecycle: %v", trace)
		}
		return nil
	}
	return walk(0, nil)
}

// TestModelHostClose checks constructor/close interleavings. It requires cleanup to remain reachable after waiter
// expiry during construction, a borrow or native Stop, and replays each guard removal. Expiry cannot stand in for
// a returned constructor when deciding whether to start Stop.
// It starts no host, has no issuer, and makes no claim about native liveness, filesystem cleanup or authority.
func TestModelHostClose(t *testing.T) {
	t.Parallel()
	for _, path := range [][]hostStep{
		{hostClosing, hostWaitExpired, hostReturned, hostStopping, hostStopped, hostDisposed, hostRefunded},
		{hostReturned, hostBorrowed, hostClosing, hostWaitExpired, hostBorrowDone, hostStopping, hostStopped, hostDisposed, hostRefunded},
		{hostReturned, hostClosing, hostStopping, hostWaitExpired, hostStopped, hostDisposed, hostRefunded},
	} {
		var s hostStep
		for _, step := range path {
			if !hostEnabled(s, step, hostIntact) || !hostInvariant(s, step) {
				t.Fatalf("unreachable required schedule %v at %v", path, step)
			}
			s |= step
		}
	}
	for _, fault := range []hostFault{hostIntact, hostLateBorrow, hostSkipJoin, hostEarlyDispose, hostWaiterRefund, hostWaiterSkipsConstructor} {
		trace := hostSchedules(t, fault)
		if fault == hostIntact {
			if trace != nil {
				t.Fatalf("intact owner violated lifetime: %v", trace)
			}
			continue
		}
		if len(trace) == 0 {
			t.Fatalf("missing counterexample for fault %d", fault)
		}
		if fault == hostWaiterSkipsConstructor && !slices.Equal(trace, []hostStep{hostClosing, hostWaitExpired, hostStopping}) {
			t.Fatalf("expected Stop before constructor return after waiter expiry, got %v", trace)
		}
		var s hostStep
		for i, step := range trace {
			if !hostEnabled(s, step, fault) || hostInvariant(s, step) != (i < len(trace)-1) {
				t.Fatalf("fault %d has non-replayable trace %v at event %d", fault, trace, i)
			}
			s |= step
		}
	}
}
