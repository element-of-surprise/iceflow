package main

import (
	"fmt"
	"io"
	"slices"

	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/errors"
)

// relationInsert records the completed first workload: read parent 1 and unconditionally insert child 1.
type relationInsert struct {
	Invoke   int   `json:"invoke"`
	Return   int   `json:"return"`
	Parent   []int `json:"parent"`
	Inserted []int `json:"inserted"`
}

// relationDelete records the completed second workload: read parent and child 1, then delete parent 1.
type relationDelete struct {
	Invoke  int   `json:"invoke"`
	Return  int   `json:"return"`
	Parent  []int `json:"parent"`
	Child   []int `json:"child"`
	Deleted []int `json:"deleted"`
}

// relationHistory describes only two successful atomic operations. Ordinals come from one recorder; each
// row bag must be explicit, including a zero-length result. It contains no production attestations.
type relationHistory struct {
	Version  int            `json:"version"`
	Case     string         `json:"case"`
	Insert   relationInsert `json:"insert"`
	Delete   relationDelete `json:"delete"`
	Parents  []int          `json:"parents"`
	Children []int          `json:"children"`
}

// readRelationHistory checks both possible serial orders of the pinned referential-integrity workload.
// Neither transaction branches on its reads; in both orders the final child survives without its parent.
func readRelationHistory(ctx context.Context, r io.Reader) error {
	h, err := readHistory[relationHistory](ctx, r)
	if err != nil {
		return err
	}
	return checkRelationHistory(h)
}

// errRelationOrder identifies an otherwise complete history for which neither serial order fits.
var errRelationOrder = errors.New("no serial order explains the reads, writes, final rows and real-time order")

// checkRelationHistory checks committed reads and effects against the two possible serial executions.
func checkRelationHistory(h relationHistory) error {
	if h.Version != 1 || h.Case != "pg-referential-read-write-skew" {
		return fmt.Errorf("need a version 1 pg-referential-read-write-skew history")
	}
	i, d := h.Insert, h.Delete
	used := map[int]bool{}
	for _, event := range []int{i.Invoke, i.Return, d.Invoke, d.Return} {
		if event < 1 || used[event] {
			return fmt.Errorf("invalid or duplicate trace event")
		}
		used[event] = true
	}
	if i.Invoke >= i.Return || d.Invoke >= d.Return {
		return fmt.Errorf("return must follow invocation")
	}
	one := func(rows []int) bool { return slices.Equal(rows, []int{1}) }
	empty := func(rows []int) bool { return rows != nil && len(rows) == 0 }
	if !one(i.Inserted) || !one(d.Deleted) || !one(d.Parent) || !empty(h.Parents) || !one(h.Children) ||
		!one(i.Parent) && !empty(i.Parent) || !one(d.Child) && !empty(d.Child) {
		return fmt.Errorf("incomplete or inconsistent write, parent read or final row bags")
	}
	if i.Invoke < d.Return && one(i.Parent) && one(d.Child) {
		return nil
	}
	if d.Invoke < i.Return && empty(i.Parent) && empty(d.Child) {
		return nil
	}
	return errRelationOrder
}
