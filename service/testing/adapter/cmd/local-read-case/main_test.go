package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"
	"testing/iotest"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/testing/adapter"
)

// TestRequestProgress runs serially because the fixture environment is process-wide. A stalled request must
// fail before the adapter starts its child process or writes a cleanup acknowledgement.
func TestRequestProgress(t *testing.T) {
	dir := t.TempDir()
	for _, key := range []string{"ICEFLOW_CASE_SERVER", "ICEFLOW_CASE_CLI", "ICEFLOW_CASE_SEED"} {
		t.Setenv(key, dir)
	}
	var out strings.Builder
	if err := run(iotest.ErrReader(nil), &out); !errors.Is(err, io.ErrNoProgress) || out.Len() != 0 {
		t.Errorf("stalled request produced %d bytes, error %v", out.Len(), err)
	}
}

// TestObservationLimit checks the cumulative wire bound against an independently encoded two-action response.
func TestObservationLimit(t *testing.T) {
	t.Parallel()
	query := adapter.Result{Columns: []adapter.Column{{Name: "<\"x", Type: "string"}}}
	state := adapter.Result{Columns: []adapter.Column{{Name: "id", Type: "int32"}}}
	action := map[string]any{"outcome": "committed", "results": []adapter.Result{query},
		"state": []any{map[string]any{"name": "items", "present": true, "data": state}}}
	want, err := json.Marshal(map[string]any{"backend": "iceflow", "version": 2, "cleanup": "complete",
		"result": map[string]any{"id": "local-read", "observations": []any{action, action}}})
	if err != nil {
		t.Fatal(err)
	}
	want = append(want, '\n')
	for _, test := range []struct {
		name    string
		limit   int
		wantErr bool
	}{
		{"Success: both actions exactly fit", len(want), false},
		{"Error: second action leaves no room for the newline", len(want) - 1, true},
	} {
		states := []tableState{{state, "items", true}}
		data, err := appendObservation([]byte(responsePrefix), query, states, false, test.limit)
		if err != nil {
			t.Fatal(err)
		}
		data, err = appendObservation(data, query, states, true, test.limit)
		if (err != nil) != test.wantErr || test.wantErr && data != nil || !test.wantErr && !bytes.Equal(append(data, responseSuffix...), want) {
			t.Errorf("%s: response %q, error %v", test.name, data, err)
		}
	}
}

// TestMatchingOutcome checks agreement with the separate lookup and refuses malformed or reused transaction IDs.
func TestMatchingOutcome(t *testing.T) {
	t.Parallel()
	executed := &pb.ExecutionResult{TransactionId: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef", AttemptId: 1,
		State: &pb.ExecutionResult_ReadComplete{ReadComplete: &pb.ReadComplete{SnapshotId: "snapshot"}}}
	tests := []struct {
		name    string
		edit    func(*pb.ExecutionResult)
		wantErr bool
	}{
		{"Success: same terminal read without rows", nil, false},
		{"Error: wrong transaction", func(r *pb.ExecutionResult) { r.TransactionId = "other" }, true},
		{"Error: later attempt", func(r *pb.ExecutionResult) { r.AttemptId++ }, true},
		{"Error: another snapshot", func(r *pb.ExecutionResult) { r.GetReadComplete().SnapshotId = "other" }, true},
		{"Error: pending state", func(r *pb.ExecutionResult) { r.State = &pb.ExecutionResult_Pending{Pending: &pb.Pending{}} }, true},
		{"Error: lookup returned rows", func(r *pb.ExecutionResult) { r.Results = []*pb.Batch{{}} }, true},
	}
	for _, test := range tests {
		observed := executed.CloneVT()
		if test.edit != nil {
			test.edit(observed)
		}
		confirmed := make(map[string]bool)
		if err := matchingOutcome(executed, observed, confirmed); (err != nil) != test.wantErr {
			t.Errorf("%s: %v", test.name, err)
		}
		if test.wantErr && len(confirmed) != 0 {
			t.Errorf("%s: failed confirmation consumed an ID", test.name)
		}
		if !test.wantErr && matchingOutcome(executed, observed, confirmed) == nil {
			t.Errorf("%s: another key reused a confirmed ID", test.name)
		}
	}
	malformed := executed.CloneVT()
	malformed.TransactionId = "tx"
	confirmed := make(map[string]bool)
	if err := matchingOutcome(malformed, malformed.CloneVT(), confirmed); err == nil || len(confirmed) != 0 {
		t.Errorf("matching malformed IDs must not count as evidence: inventory %v, error %v", confirmed, err)
	}
}
