package main

import (
	"fmt"
	"io"
	"regexp"
	"slices"

	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/errors"
)

// balanceCall records one committed call. Reads and writes are exact decimal strings in workload order.
// Invoke and Return are distinct positive ordinals from one recorder, not database or server timestamps.
type balanceCall struct {
	// Invoke is the ordinal of this call's invocation.
	Invoke int `json:"invoke"`
	// Return is the ordinal of this call's successful completion.
	Return int `json:"return"`
	// Reads contains the observed Y for the first writer, or X then Y for the second writer and reader.
	Reads []string `json:"reads"`
	// Writes contains the resulting Y for the first writer, X for the second, or no values for the reader.
	Writes []string `json:"writes"`
}

// balanceHistory records all three successful calls in the read-only anomaly workload. Final is ordered X, Y.
// The reader must supply an explicit empty write list; an omitted observation is never evidence of no writes.
type balanceHistory struct {
	// Version identifies the evidence format and must be 1.
	Version int `json:"version"`
	// Case selects the fixed pg-read-only-anomaly workload.
	Case string `json:"case"`
	// First records session s1's read and update of Y.
	First balanceCall `json:"first"`
	// Second records session s2's reads of X and Y and update of X.
	Second balanceCall `json:"second"`
	// Reader records session s3's ordered account observations.
	Reader balanceCall `json:"reader"`
	// Final records the committed X and Y balances after all calls have returned.
	Final []string `json:"final"`
}

// readBalanceHistory tests all six serial orders of two committed writers and a committed reader against their
// observed values, effects, final balances and real-time precedence. It does not interpret aborts or collect traces.
func readBalanceHistory(ctx context.Context, r io.Reader) error {
	h, err := readHistory[balanceHistory](ctx, r)
	if err != nil {
		return err
	}
	return checkBalanceHistory(h)
}

// errBalanceOrder distinguishes a complete but nonserial balance history from missing or invalid observations.
var errBalanceOrder = errors.New("no serial order explains the three committed calls")

// balanceDecimal matches finite decimal text returned by the workload's PostgreSQL numeric columns.
var balanceDecimal = regexp.MustCompile(`^-?[0-9]+(\.[0-9]+)?$`)

// checkBalanceHistory checks workload observations and real-time precedence without consulting a backend.
// Missing, extra or nondecimal reads are malformed evidence, not a witnessed serial-order violation.
func checkBalanceHistory(h balanceHistory) error {
	if h.Version != 1 || h.Case != "pg-read-only-anomaly" {
		return fmt.Errorf("need a version 1 pg-read-only-anomaly history")
	}
	calls := [...]balanceCall{h.First, h.Second, h.Reader}
	used := map[int]bool{}
	for i, c := range calls {
		if c.Invoke < 1 || c.Return <= c.Invoke || used[c.Invoke] || used[c.Return] || c.Reads == nil || c.Writes == nil {
			return fmt.Errorf("missing balance observations or invalid call interval")
		}
		used[c.Invoke], used[c.Return] = true, true
		if i == 0 && len(c.Reads) != 1 || i != 0 && len(c.Reads) != 2 {
			return fmt.Errorf("wrong number of observed balances for call %d", i)
		}
		for _, value := range c.Reads {
			if !balanceDecimal.MatchString(value) {
				return fmt.Errorf("invalid decimal balance observation for call %d", i)
			}
		}
	}
	if !slices.Equal(h.First.Writes, []string{"20"}) || !slices.Equal(h.Second.Writes, []string{"-11"}) ||
		len(h.Reader.Writes) != 0 || !slices.Equal(h.Final, []string{"-11", "20"}) {
		return fmt.Errorf("writes or final balances differ from the committed workload")
	}
	for _, order := range [...][3]int{{0, 1, 2}, {0, 2, 1}, {1, 0, 2}, {1, 2, 0}, {2, 0, 1}, {2, 1, 0}} {
		x, y, latestInvoke := "0", "0", 0
		valid := true
		for _, session := range order {
			c := calls[session]
			if c.Return < latestInvoke {
				valid = false
				break
			}
			latestInvoke = max(latestInvoke, c.Invoke)
			want := []string{x, y}
			switch session {
			case 0:
				want, y = want[1:], "20"
			case 1:
				x = "-11"
			}
			if !slices.Equal(c.Reads, want) {
				valid = false
				break
			}
		}
		if valid {
			return nil
		}
	}
	return errBalanceOrder
}
