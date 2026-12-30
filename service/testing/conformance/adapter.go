package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/errors"
	"github.com/gostdlib/base/values/sizes"
)

type adapterResponse struct {
	Version int        `json:"version"`
	Backend string     `json:"backend"`
	Cleanup string     `json:"cleanup"`
	Result  caseResult `json:"result"`
}

type boundedOutput struct {
	data bytes.Buffer
}

var errOutputLimit = errors.New("adapter output exceeds 4 MiB")

func (b *boundedOutput) Write(data []byte) (int, error) {
	if b.data.Len()+len(data) > 4*sizes.MiB {
		return 0, errOutputLimit
	}
	return b.data.Write(data)
}

// adapterEnv omits the oracle DSN variables and PostgreSQL client settings from the target environment.
// This avoids forwarding reference connection settings; it does not isolate a process from the host.
func adapterEnv(env []string, dsnName string) []string {
	out := make([]string, 0, len(env))
	for _, entry := range env {
		key, _, _ := strings.Cut(entry, "=")
		if key != dsnName && key != "ICEFLOW_TEST_PG_DSN" && !strings.HasPrefix(key, "PG") {
			out = append(out, entry)
		}
	}
	return out
}

// runAdapter sends one protocol request without the reference connection settings and accepts a bounded reply
// only from a successfully exited process. Every action must include the exact ordered inventory of requested tables.
func runAdapter(ctx context.Context, executable, dsnName string, request adapterRequest) (caseResult, error) {
	return adapterProcess(ctx, executable, dsnName, request, nil)
}

// adapterProcess runs one adapter by explicit path. Only tests invoking their locally built fixture supply a diagnostic sink;
// external target stderr is not part of the protocol and is never included in the comparison report.
func adapterProcess(ctx context.Context, executable, dsnName string, request adapterRequest, diagnostic func(string)) (caseResult, error) {
	if err := checkExecutablePath("-target", executable); err != nil {
		return caseResult{}, err
	}
	body, err := json.Marshal(request)
	if err != nil {
		return caseResult{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	command := exec.CommandContext(ctx, executable)
	command.Env = adapterEnv(os.Environ(), dsnName)
	command.WaitDelay = time.Second
	command.Stdin = bytes.NewReader(append(body, '\n'))
	var stdout, stderr boundedOutput
	command.Stdout, command.Stderr = &stdout, &stderr
	if err := command.Run(); err != nil {
		if diagnostic != nil {
			diagnostic(string(stderr.data.Bytes()[:min(stderr.data.Len(), 1024)]))
		}
		return caseResult{}, fmt.Errorf("Iceflow adapter failed for %s: %w", request.CaseID, err)
	}
	result, err := decodeAdapter(stdout.data.Bytes(), request.CaseID)
	if err != nil {
		return caseResult{}, err
	}
	if err := request.checkInventory(result); err != nil {
		return caseResult{}, err
	}
	return result, nil
}

// checkInventory binds a decoded reply to its dispatched transaction endings, result and failure positions, and table names.
// It does not predict whether an operation succeeds or use oracle results.
func (r adapterRequest) checkInventory(result caseResult) error {
	if len(result.Observations) != len(r.Actions) {
		return fmt.Errorf("%s: expected %d action observations, got %d", r.CaseID, len(r.Actions), len(result.Observations))
	}
	for i, action := range result.Observations {
		sent := r.Actions[i]
		rollback := sent.End == "rollback"
		if action.Outcome == "aborted" {
			if !canFailAt(action.Error, action.At, len(sent.Operations), rollback) {
				return fmt.Errorf("%s action %d: impossible failure location %q", r.CaseID, i, action.At)
			}
		} else if (action.Outcome == "rolled_back") != rollback {
			return fmt.Errorf("%s action %d: outcome %q disagrees with requested %s", r.CaseID, i, action.Outcome, sent.End)
		}
		for _, result := range action.Results {
			if result.Operation < 0 || result.Operation >= len(sent.Operations) {
				return fmt.Errorf("%s action %d: result for undispatched operation %d", r.CaseID, i, result.Operation)
			}
		}
		if len(action.State) != len(r.ObserveTables) {
			return fmt.Errorf("%s action %d: expected %d table observations, got %d", r.CaseID, i, len(r.ObserveTables), len(action.State))
		}
		for j, table := range action.State {
			if table.Name != r.ObserveTables[j] {
				return fmt.Errorf("%s action %d: expected observation of %q at table position %d, got %q", r.CaseID, i, r.ObserveTables[j], j, table.Name)
			}
		}
	}
	return nil
}

// decodeAdapter accepts one strictly named response for the expected case and backend after completed cleanup.
// A malformed or mismatched response yields no observations, including any partially decoded fields.
func decodeAdapter(data []byte, id string) (caseResult, error) {
	response, err := decodeJSONKeys[adapterResponse](data, lowerMember)
	if err != nil {
		return caseResult{}, fmt.Errorf("invalid Iceflow adapter response: %w", err)
	}
	if response.Version != adapterVersion || response.Backend != "iceflow" || response.Cleanup != "complete" || response.Result.ID != id {
		return caseResult{}, fmt.Errorf("adapter identity, protocol, or cleanup mismatch")
	}
	if err := checkObservationPresence(data, response.Result); err != nil {
		return caseResult{}, err
	}
	return response.Result, nil
}

// checkObservationPresence distinguishes explicit column labels and types, zero ordinals and false table presence
// from omitted or null members. It checks the required inventories and each row's width on the caller's typed
// decoding of the same document without decoding cells again. Results and state must be arrays even when empty.
// A null cell is valid, but a null row is not.
// Query result ordinals must increase in execution order; operations without results can leave gaps.
// Only aborted actions may report failure fields. Their code must belong to the reference profile;
// they cannot contribute partial query results.
// Each independent table observation is a single read with ordinal zero, not an operation within the action.
// Even an absent table needs a nonempty name and cannot contribute either columns or rows, not even a zero-column row.
func checkObservationPresence(data []byte, decoded caseResult) error {
	var projection struct {
		Result struct {
			Observations []struct {
				Error   json.RawMessage  `json:"error"`
				At      json.RawMessage  `json:"at"`
				Results []resultPresence `json:"results"`
				State   []struct {
					Present *bool          `json:"present"`
					Data    resultPresence `json:"data"`
				} `json:"state"`
			} `json:"observations"`
		} `json:"result"`
	}
	if err := json.Unmarshal(data, &projection); err != nil {
		return fmt.Errorf("decoding adapter observation presence: %w", err)
	}
	if decoded.Observations == nil {
		return fmt.Errorf("adapter omitted its action observations")
	}
	for i, obs := range projection.Result.Observations {
		if obs.Results == nil {
			return fmt.Errorf("adapter action %d lacks its result inventory", i)
		}
		if obs.State == nil {
			return fmt.Errorf("adapter action %d lacks its table-state inventory", i)
		}
		action := decoded.Observations[i]
		switch action.Outcome {
		case "committed", "rolled_back":
			if obs.Error != nil || obs.At != nil {
				return fmt.Errorf("adapter action %d reports failure fields for a non-failure", i)
			}
		case "aborted":
			if !knownFailure(action.Error) || action.At == "" || len(obs.Results) != 0 {
				return fmt.Errorf("adapter action %d lacks a recognized failure and location or reports partial results", i)
			}
		default:
			return fmt.Errorf("adapter action %d lacks a recognized outcome", i)
		}
		for j, result := range obs.Results {
			if err := result.check(action.Results[j]); err != nil {
				return fmt.Errorf("adapter action %d result %d: %w", i, j, err)
			}
			if j > 0 && action.Results[j].Operation <= action.Results[j-1].Operation {
				return fmt.Errorf("adapter action %d result %d is not in operation order", i, j)
			}
		}
		for j, table := range obs.State {
			if action.State[j].Name == "" {
				return fmt.Errorf("adapter action %d state %d lacks a table name", i, j)
			}
			if table.Present == nil {
				return fmt.Errorf("adapter action %d state %d lacks table presence", i, j)
			}
			data := decoded.Observations[i].State[j].Data
			if err := table.Data.check(data); err != nil {
				return fmt.Errorf("adapter action %d state %d: %w", i, j, err)
			}
			if data.Operation != 0 {
				return fmt.Errorf("adapter action %d state %d: independent table read has nonzero operation ordinal", i, j)
			}
			if !*table.Present && (len(data.Columns) != 0 || len(data.Rows) != 0) {
				return fmt.Errorf("adapter action %d state %d reports data for an absent table", i, j)
			}
		}
	}
	return nil
}

// compareResults requires one observation per dispatched action from each backend, then compares results and
// committed state. Agreement cannot excuse missing or extra operation results. It sorts the target's unordered
// row bags in place; it does not alter the oracle. Differences identify their position without printing cell values.
func compareResults(actions []action, baseline, actual caseResult) error {
	if actual.ID != baseline.ID || len(baseline.Observations) != len(actions) || len(actual.Observations) != len(actions) {
		return fmt.Errorf("%s: adapter result identity or action count mismatch", baseline.ID)
	}
	for i := range actual.Observations {
		item := &actual.Observations[i]
		if err := actions[i].checkResultSequence(*item); err != nil {
			return fmt.Errorf("%s action %d: %w", baseline.ID, i, err)
		}
		for j := range item.Results {
			result := &item.Results[j]
			if !orderedQuery(actions[i].nodes[result.Operation]) {
				sortRows(result.Rows)
			}
		}
		for j := range item.State {
			sortRows(item.State[j].Data.Rows)
		}
		if err := compareObservation(baseline.Observations[i], *item); err != nil {
			return fmt.Errorf("%s action %d: %w", baseline.ID, i, err)
		}
	}
	return nil
}

// compareObservation checks the outcome, failure timing and both ordered inventories without disclosing observed data.
func compareObservation(want, got observation) error {
	if want.Outcome != got.Outcome || want.Error != got.Error || want.At != got.At {
		return fmt.Errorf("outcome, failure category or failure location differs")
	}
	if (want.Results == nil) != (got.Results == nil) || len(want.Results) != len(got.Results) {
		return fmt.Errorf("result inventory differs")
	}
	for i := range want.Results {
		if err := compareQuery(want.Results[i], got.Results[i]); err != nil {
			return fmt.Errorf("result %d: %w", i, err)
		}
	}
	if (want.State == nil) != (got.State == nil) || len(want.State) != len(got.State) {
		return fmt.Errorf("committed table inventory differs")
	}
	for i, table := range want.State {
		other := got.State[i]
		if table.Name != other.Name || table.Present != other.Present {
			return fmt.Errorf("committed table %d: name or presence differs", i)
		}
		if err := compareQuery(table.Data, other.Data); err != nil {
			return fmt.Errorf("committed table %d: %w", i, err)
		}
	}
	return nil
}

// compareQuery compares normalized rows positionally; a missing array is not an explicitly empty one.
func compareQuery(want, got queryResult) error {
	if want.Operation != got.Operation {
		return fmt.Errorf("operation ordinal differs")
	}
	if (want.Columns == nil) != (got.Columns == nil) || len(want.Columns) != len(got.Columns) {
		return fmt.Errorf("column inventory differs")
	}
	for i, col := range want.Columns {
		if col != got.Columns[i] {
			return fmt.Errorf("column %d: label or type differs", i)
		}
	}
	if (want.Rows == nil) != (got.Rows == nil) || len(want.Rows) != len(got.Rows) {
		return fmt.Errorf("row inventory differs")
	}
	for i, row := range want.Rows {
		other := got.Rows[i]
		if (row == nil) != (other == nil) || len(row) != len(other) {
			return fmt.Errorf("row %d: cell inventory differs", i)
		}
		for j, cell := range row {
			if cell != other[j] {
				return fmt.Errorf("row %d column %d: value or NULL presence differs", i, j)
			}
		}
	}
	return nil
}
