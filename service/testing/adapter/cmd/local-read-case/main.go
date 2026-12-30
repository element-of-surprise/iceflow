// Package main runs a bounded sequence of conformance reads against a disposable local Iceflow fixture.
// It is not a production adapter.
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"time"

	"github.com/element-of-surprise/iceflow/internal/input"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/testing/adapter"
	"github.com/gostdlib/base/values/sizes"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"
)

// main reads one bounded protocol request and emits one response only after the fixture's verified shutdown.
func main() {
	if err := run(os.Stdin, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// run accepts only the local-read fixture case or the driver's explicit local-join profile. The tools and seed
// must be supplied by the test driver. Request reads share the fixture deadline; a blocked underlying read is
// not preempted. Paths, grants and expected rows are never obtained from a protocol request.
func run(in io.Reader, output io.Writer) error {
	bin, cli, seed := os.Getenv("ICEFLOW_CASE_SERVER"), os.Getenv("ICEFLOW_CASE_CLI"), os.Getenv("ICEFLOW_CASE_SEED")
	if !filepath.IsAbs(bin) || !filepath.IsAbs(cli) || !filepath.IsAbs(seed) {
		return errors.New("absolute fixture server, CLI and seed paths required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	body, err := input.ReadLimited(ctx, in, 512*sizes.KiB+1)
	if err != nil {
		return err
	}
	if len(body) > 512*sizes.KiB {
		return errors.New("fixture case exceeds request size limit")
	}
	profile := os.Getenv("ICEFLOW_CASE_PROFILE")
	if profile != "" && profile != "local-join" {
		return errors.New("unknown local case profile")
	}
	data, err := observe(ctx, bin, cli, seed, body, profile == "local-join")
	if err != nil {
		return err
	}
	n, err := output.Write(data)
	if err == nil && n != len(data) {
		return io.ErrShortWrite
	}
	return err
}

const responsePrefix = `{"backend":"iceflow","cleanup":"complete","result":{"id":"local-read","observations":[`
const joinedPrefix = `{"backend":"iceflow","cleanup":"complete","result":{"id":"local-join","observations":[`
const responseSuffix = "]},\"version\":2}\n"

// tableState names an independently executed full scan, not a projection of the joined rows.
type tableState struct {
	Data    adapter.Result `json:"data"`
	Name    string         `json:"name"`
	Present bool           `json:"present"`
}

// appendObservation retains an action only when the complete protocol document would still fit, newline included.
// Callers supply all required states and publish nothing until every action and fixture cleanup have succeeded.
func appendObservation(buf []byte, query adapter.Result, state []tableState, comma bool, limit int) ([]byte, error) {
	action, err := json.Marshal(map[string]any{"outcome": "committed", "results": []adapter.Result{query}, "state": state})
	if err != nil {
		return nil, err
	}
	room := limit - len(buf) - len(responseSuffix)
	if comma {
		room--
	}
	if len(action) > room {
		return nil, errors.New("fixture response exceeds protocol limit")
	}
	if comma {
		buf = append(buf, ',')
	}
	return append(buf, action...), nil
}

// observe starts a fresh server over a caller-owned seed. It joins the server and removes only its empty working
// directory before returning success. A response overflow stops subsequent reads. A stale session or other unexpected
// file blocks the cleanup acknowledgment.
func observe(ctx context.Context, bin, cli, seed string, body []byte, joined bool) (data []byte, err error) {
	dir, err := os.MkdirTemp("", "iceflow-read-case-")
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, os.Remove(dir)) }()
	session := filepath.Join(dir, "session")
	// CommandContext alone cannot cancel a child after the launcher itself has died.
	args := []string{"-lifetime", "1m"}
	if joined {
		args = append(args, "-joined-reads")
	}
	server := exec.CommandContext(ctx, bin, append(args, seed, session)...)
	server.Dir = dir
	ready, err := server.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err := server.Start(); err != nil {
		return nil, err
	}
	defer func() {
		signalErr := server.Process.Signal(syscall.SIGTERM)
		err = errors.Join(err, signalErr, server.Wait())
	}()
	if !bufio.NewScanner(ready).Scan() {
		return nil, errors.New("fixture server failed to announce readiness")
	}
	call := func(reply proto.Message, request []byte, args ...string) error {
		cmd := exec.CommandContext(ctx, cli, append([]string{"-local-session", session}, args...)...)
		cmd.Stdin = bytes.NewReader(request)
		out, err := cmd.StdoutPipe()
		if err != nil {
			return err
		}
		if err := cmd.Start(); err != nil {
			return err
		}
		data, err := input.ReadLimited(ctx, out, 4*sizes.MiB+1)
		if len(data) > 4*sizes.MiB {
			err = errors.Join(err, errors.New("fixture CLI output exceeds limit"))
		}
		if err = errors.Join(err, out.Close(), cmd.Wait()); err != nil {
			return fmt.Errorf("local %s command: %w", args[0], err)
		}
		return prototext.Unmarshal(data, reply)
	}
	var head pb.InspectSnapshotResponse
	if err := call(&head, nil, "snapshot"); err != nil {
		return nil, err
	}
	id, err := model.ParseSnapshotID(ctx, head.GetSnapshot().GetId())
	if err != nil {
		return nil, err
	}
	describe := func(name string) (*pb.TableInfo, error) {
		var info pb.DescribeTableResponse
		if err := call(&info, nil, "describe", "sales", name, id.String()); err != nil {
			return nil, err
		}
		if table := info.GetTable().GetTable(); table.GetNamespace() != "sales" || table.GetName() != name {
			return nil, errors.New("fixture description names a different table")
		}
		return info.Table, nil
	}
	items, err := describe("items")
	if err != nil {
		return nil, err
	}
	var plans, scans []model.Query
	data = []byte(responsePrefix)
	if joined {
		orders, descErr := describe("orders")
		if descErr != nil {
			return nil, descErr
		}
		plans, scans, err = adapter.JoinedSequence(ctx, body, "local-join", items, orders)
		data = []byte(joinedPrefix)
	} else {
		var full model.Query
		plans, full, err = adapter.ReadSequence(ctx, body, "local-read", items)
		scans = []model.Query{full}
	}
	if err != nil {
		return nil, err
	}
	confirmed := make(map[string]bool, (1+len(scans))*len(plans))
	execute := func(key string, q model.Query) (adapter.Result, error) {
		input, err := prototext.Marshal(q.Wire())
		if err != nil {
			return adapter.Result{}, err
		}
		var reply pb.ExecuteTransactionResponse
		end := time.Now().UTC().Add(45 * time.Second).Format(time.RFC3339Nano)
		if err := call(&reply, input, "query", key, end, "-"); err != nil {
			return adapter.Result{}, err
		}
		rows, err := adapter.ObserveRead(ctx, id, &reply)
		if err != nil {
			return adapter.Result{}, err
		}
		var lookup pb.GetTransactionResultResponse
		if err := call(&lookup, nil, "outcome", key); err != nil {
			return adapter.Result{}, err
		}
		if err := matchingOutcome(reply.GetResult(), lookup.GetResult(), confirmed); err != nil {
			return adapter.Result{}, err
		}
		return rows, nil
	}
	for i, plan := range plans {
		query, err := execute(fmt.Sprintf("fixture-read-%d", i), plan)
		if err != nil {
			return nil, err
		}
		var states []tableState
		for j, scan := range scans {
			state, err := execute(fmt.Sprintf("fixture-state-%d-%d", i, j), scan)
			if err != nil {
				return nil, err
			}
			states = append(states, tableState{state, scan.Wire().GetFrom().GetTable().GetTable().GetName(), true})
		}
		data, err = appendObservation(data, query, states, i > 0, 4*sizes.MiB)
		if err != nil {
			return nil, err
		}
	}
	return append(data, responseSuffix...), nil
}

// matchingOutcome requires a separate row-free lookup to confirm the same canonical transaction ID, attempt and read snapshot.
// Each query or state read uses a fresh key. Success records its ID in the caller's inventory; a refusal leaves
// the inventory unchanged. The caller has already checked the opening snapshot and retained rows.
func matchingOutcome(executed, observed *pb.ExecutionResult, confirmed map[string]bool) error {
	if !model.TransactionID(executed.GetTransactionId()).Valid() || executed.GetAttemptId() == 0 || executed.GetReadComplete().GetSnapshotId() == "" ||
		observed.GetTransactionId() != executed.GetTransactionId() || observed.GetAttemptId() != executed.GetAttemptId() ||
		observed.GetReadComplete().GetSnapshotId() != executed.GetReadComplete().GetSnapshotId() || len(observed.GetResults()) != 0 {
		return errors.New("outcome-only lookup did not confirm the same read without rows")
	}
	if confirmed[executed.TransactionId] {
		return errors.New("distinct fixture keys returned the same transaction ID")
	}
	confirmed[executed.TransactionId] = true
	return nil
}
