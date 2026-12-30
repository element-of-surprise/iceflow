package main

import (
	"fmt"
	"io"

	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/errors"
	"github.com/gostdlib/base/values/sizes"
)

// skewRow records a stable row identity and value in the fixed write-skew workload.
type skewRow struct {
	ID    int    `json:"id"`
	Value string `json:"value"`
}

// skewAttempt records one completed atomic update. Invocation and return are distinct event ordinals
// in one trace, not independently sampled wall clocks. Matched and Written are complete unordered row sets.
type skewAttempt struct {
	Session string    `json:"session"`
	Invoke  int       `json:"invoke"`
	Return  int       `json:"return"`
	Matched []skewRow `json:"matched"`
	Written []skewRow `json:"written"`
}

// skewHistory is a test-only observation for the two-successful-commits adaptation of pg-simple-write-skew.
// It contains no production identity, abort classification, replay permission or backend attestation.
type skewHistory struct {
	Version int           `json:"version"`
	Case    string        `json:"case"`
	Commits []skewAttempt `json:"commits"`
	Final   []skewRow     `json:"final"`
}

// skewRowsEqual compares an unordered row set without modifying want, accepting neither duplicate IDs nor absent rows.
func skewRowsEqual(rows []skewRow, want map[int]string) bool {
	if rows == nil || len(rows) != len(want) {
		return false
	}
	seen := make(map[int]bool, len(rows))
	for _, row := range rows {
		if value, ok := want[row.ID]; !ok || value != row.Value || seen[row.ID] {
			return false
		}
		seen[row.ID] = true
	}
	return true
}

// readSkewHistory takes one bounded JSON observation, never a DSN, adapter executable or source of expected answers.
func readSkewHistory(ctx context.Context, r io.Reader) error {
	h, err := readHistory[skewHistory](ctx, r)
	if err != nil {
		return err
	}
	return checkSkewHistory(h)
}

// readHistory decodes one bounded history, refusing ambiguous keys, stalled input and cancellation through decoding.
// It does not own r and cannot interrupt an underlying read that does not return.
func readHistory[T any](ctx context.Context, r io.Reader) (T, error) {
	var zero T
	const limit = 16 * sizes.KiB
	raw, err := io.ReadAll(io.LimitReader(corpusReader{ctx, r}, limit+1))
	if err != nil {
		return zero, fmt.Errorf("read history: %w", err)
	}
	if len(raw) > limit {
		return zero, fmt.Errorf("history exceeds 16 KiB")
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	h, err := decodeJSONKeys[T](raw, lowerMember)
	if err != nil {
		return zero, fmt.Errorf("invalid history: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	return h, nil
}

// errSkewOrder distinguishes complete observations with no serial explanation from malformed evidence.
var errSkewOrder = errors.New("no serial execution explains the reads, writes, final rows and real-time order")

// checkSkewHistory tries both serial executions of the pinned three-row workload. It requires explicit row sets
// without repeated identities before comparing reads, writes and final rows with each order allowed by real time.
func checkSkewHistory(h skewHistory) error {
	if h.Version != 1 || h.Case != "pg-simple-write-skew" || len(h.Commits) != 2 {
		return fmt.Errorf("need two committed operations for the version 1 pg-simple-write-skew workload")
	}
	used := make(map[int]bool)
	explicitSet := func(rows []skewRow) bool {
		if rows == nil {
			return false
		}
		ids := make(map[int]bool, len(rows))
		for _, row := range rows {
			if ids[row.ID] || row.ID != 5 && row.ID != 7 && row.ID != 11 || row.Value == "" {
				return false
			}
			ids[row.ID] = true
		}
		return true
	}
	if !explicitSet(h.Final) || len(h.Final) != 3 {
		return fmt.Errorf("need one final observation for each workload row")
	}
	for i, op := range h.Commits {
		if op.Session != "s1" && op.Session != "s2" || i == 1 && op.Session == h.Commits[0].Session {
			return fmt.Errorf("missing or duplicate workload session")
		}
		if op.Invoke < 1 || op.Return <= op.Invoke || used[op.Invoke] || used[op.Return] {
			return fmt.Errorf("invalid or duplicate invocation/completion ordinal for %s", op.Session)
		}
		used[op.Invoke], used[op.Return] = true, true
		if !explicitSet(op.Matched) || !explicitSet(op.Written) {
			return fmt.Errorf("missing or invalid affected-row observations for %s", op.Session)
		}
	}
	for first := range 2 {
		order := []skewAttempt{h.Commits[first], h.Commits[1-first]}
		if order[1].Return < order[0].Invoke {
			continue
		}
		state := map[int]string{5: "apple", 7: "pear", 11: "banana"}
		matches := true
		for _, op := range order {
			before, after := "pear", "apple"
			if op.Session == "s2" {
				before, after = after, before
			}
			reads, writes := map[int]string{}, map[int]string{}
			for id, value := range state {
				if value == before {
					reads[id], writes[id] = value, after
					state[id] = after
				}
			}
			if !skewRowsEqual(op.Matched, reads) || !skewRowsEqual(op.Written, writes) {
				matches = false
				break
			}
		}
		if matches && skewRowsEqual(h.Final, state) {
			return nil
		}
	}
	return errSkewOrder
}
