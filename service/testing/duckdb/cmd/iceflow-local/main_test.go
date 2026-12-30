//go:build iceflow_local_demo

package main

import (
	"bufio"
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/pem"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/element-of-surprise/iceflow/client"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// TestCanceledStartup checks that an ended lifetime takes precedence over opening a nonexistent seed.
func TestCanceledStartup(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	dir := t.TempDir()
	if err := run(ctx, filepath.Join(dir, "missing"), filepath.Join(dir, "session"), false, false); !errors.Is(err, context.Canceled) {
		t.Fatalf("startup returned %v, want cancellation", err)
	}
}

// localProcess owns one child with a real loopback TLS endpoint and the separately built CLI. A failed test also
// joins the child. Its test-only token is never placed in arguments or printed on failure.
type localProcess struct {
	cmd                      *exec.Cmd
	client, session, address string
	token                    []byte
}

// startLocal runs the binary outside the checkout without a tool search path, with a bounded lifetime,
// and reads its single readiness announcement. Flags precede the seed and session paths.
func startLocal(t *testing.T, bin, cli, seed, session string, flags ...string) *localProcess {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	t.Cleanup(cancel)
	p := &localProcess{cmd: exec.CommandContext(ctx, bin, append(flags, seed, session)...), client: cli, session: session}
	p.cmd.Dir = filepath.Dir(session)
	p.cmd.Env = append(os.Environ(), "PATH=", "ICEFLOW_ICEBERG_PYTHON=")
	stdout, err := p.cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := p.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if p.cmd.ProcessState == nil {
			p.stop(t)
		}
	})
	if _, err := bufio.NewReader(stdout).ReadString('\n'); err != nil {
		t.Fatalf("local server did not announce its endpoint: %v", err)
	}
	address, err := os.ReadFile(filepath.Join(session, "endpoint"))
	if err != nil {
		t.Fatal(err)
	}
	p.address = strings.TrimSpace(string(address))
	p.token, err = os.ReadFile(filepath.Join(session, "token"))
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"token", "ca.pem", "endpoint"} {
		st, err := os.Stat(filepath.Join(session, name))
		if err != nil || st.Mode().Perm() != 0600 {
			t.Fatalf("invalid private session file %s: %v", name, err)
		}
	}
	return p
}

// stop requests normal process shutdown and requires removal of all discovery files.
func (p *localProcess) stop(t *testing.T) {
	t.Helper()
	if err := p.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Error(err)
	}
	if err := p.cmd.Wait(); err != nil {
		t.Errorf("local server exit: %v", err)
	}
	if _, err := os.Lstat(p.session); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("session directory was not removed: %v", err)
	}
}

// call submits one separate CLI process. On success it returns stdout, on an expected refusal only the diagnostic;
// refusals must emit no response and neither stream may expose a credential.
func (p *localProcess) call(t *testing.T, token []byte, wantErr bool, op ...string) []byte {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, p.client, append([]string{"-endpoint", p.address, "-ca", filepath.Join(p.session, "ca.pem")}, op...)...)
	cmd.Env = append(os.Environ(), "PATH=", "ICEFLOW_ICEBERG_PYTHON=")
	cmd.Stdin = bytes.NewReader(token)
	var diagnostics bytes.Buffer
	cmd.Stderr = &diagnostics
	out, err := cmd.Output()
	if bytes.Contains(out, bytes.TrimSpace(token)) || bytes.Contains(diagnostics.Bytes(), bytes.TrimSpace(token)) {
		t.Fatal("client exposed a bearer credential")
	}
	if (err != nil) != wantErr || wantErr && (len(out) != 0 || ctx.Err() != nil) {
		t.Fatalf("%s: unexpected exit or response: %v", op[0], err)
	}
	if wantErr {
		return diagnostics.Bytes()
	}
	return out
}

// seedDigest fingerprints all fixture names and bytes to detect accidental writes to the local operator's seed.
func seedDigest(t *testing.T, dir string) [32]byte {
	t.Helper()
	h := sha256.New()
	err := fs.WalkDir(os.DirFS(dir), ".", func(name string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		b, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			return err
		}
		digest := sha256.Sum256(b)
		io.WriteString(h, name+"\x00")
		h.Write(digest[:])
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return [32]byte(h.Sum(nil))
}

// refuseLocal requires an explicit startup failure, not a timed-out serving process or a transient test signal.
func refuseLocal(t *testing.T, bin, seed, session string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin, seed, session)
	out, err := cmd.Output()
	status, failed := errors.AsType[*exec.ExitError](err)
	if !failed || status.ExitCode() != 1 || ctx.Err() != nil || len(out) != 0 {
		t.Fatalf("expected a refused startup without a readiness announcement, got %v", err)
	}
}

// checkLocalSeeds requires startup to reject each bad input before creating a session. A different well-formed
// trust key tests signature verification rather than PEM parsing; a seeded transaction is not a restart image.
func checkLocalSeeds(t *testing.T, bin, seed string) {
	t.Helper()
	key, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKIXPublicKey(key)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := os.ReadFile(filepath.Join(seed, "reader.pb"))
	if err != nil {
		t.Fatal(err)
	}
	var principal pb.Principal
	if err := proto.Unmarshal(reader, &principal); err != nil {
		t.Fatal(err)
	}
	principal.Provider = "entra"
	foreign, err := proto.Marshal(&principal)
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name, file string
		data       []byte
	}{
		{"Error: valid but unrelated trust key", "catalog-public.pem", pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der})},
		{"Error: deployment identity is not a local reader", "reader.pb", foreign},
		{"Error: a corrupt current pointer", "objects/iceflow/catalog/current.pb", []byte("invalid protobuf")},
		{"Error: unexpected transaction evidence", "objects/iceflow/transactions/old/status.pb", []byte{1}},
	}
	for _, test := range tests {
		tmp := t.TempDir()
		copy := filepath.Join(tmp, "seed")
		if err := os.CopyFS(copy, os.DirFS(seed)); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(copy, test.file)
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, test.data, 0600); err != nil {
			t.Fatal(err)
		}
		dir := filepath.Join(tmp, "session")
		refuseLocal(t, bin, copy, dir)
		if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("%s: bad seed announced a session: %v", test.name, err)
		}
	}
}

// buildLocalTools compiles the three independent executables in a private directory for one test.
func buildLocalTools(t *testing.T, dir string) (bin, cli, prepare string) {
	t.Helper()
	bin, cli = filepath.Join(dir, "iceflow-local"), filepath.Join(dir, "iceflowctl")
	prepare = filepath.Join(dir, "iceflow-local-seed")
	const mod = "github.com/element-of-surprise/iceflow"
	for _, args := range [][]string{
		{"build", "-mod=readonly", "-tags", "iceflow_local_demo", "-o", bin, "."},
		{"build", "-mod=readonly", "-o", cli, mod + "/cmd/iceflowctl"},
		{"build", "-mod=readonly", "-tags", "iceflow_local_seed", "-o", prepare, mod + "/service/testing/local-seed"},
	} {
		cmd := exec.CommandContext(t.Context(), "go", args...)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("preparing standalone binaries and seed: %v: %s", err, out)
		}
	}
	return bin, cli, prepare
}

// TestLocalProcess prepares signed sample and CSV fixtures without an interpreter. Across standalone services it
// checks TLS reads, receipt isolation, clean shutdown and preservation of the original seed.
func TestLocalProcess(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	seed, session := filepath.Join(dir, "seed"), filepath.Join(dir, "session")
	bin, cli, prepare := buildLocalTools(t, dir)
	// Run outside the checkout without an interpreter or executable search path.
	cmd := exec.CommandContext(t.Context(), prepare, seed)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "PATH=", "ICEFLOW_ICEBERG_PYTHON=/nonexistent")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("preparing sample seed: %v: %s", err, out)
	}
	before := seedDigest(t, seed)
	checkLocalSeeds(t, bin, seed)
	refuseLocal(t, bin, seed, filepath.Join(seed, "session"))
	alias := filepath.Join(dir, "alias")
	if err := os.Symlink(filepath.Join(seed, "objects"), alias); err != nil {
		t.Fatal(err)
	}
	refuseLocal(t, bin, seed, filepath.Join(alias, "session"))
	p := startLocal(t, bin, cli, seed, session)
	refuseLocal(t, bin, seed, session)
	checkWriteRefusal(t, p)
	var describe pb.DescribeTableResponse
	// Discovery supplies all connection material: no stdin token, TLS flags, proxy or DNS.
	discovery := exec.CommandContext(t.Context(), cli, "-local-session", session, "describe", "sales", "items")
	out, err := discovery.Output()
	if err != nil {
		t.Fatalf("describing via local session: %v", err)
	}
	if err := prototext.Unmarshal(out, &describe); err != nil {
		t.Fatal(err)
	}
	f := describe.GetTable().GetSchema().GetFields()
	if len(f) != 1 || f[0].Id != 1 || f[0].Name != "item_id" {
		t.Fatal("unexpected local schema")
	}
	var page pb.ListTablesResponse
	if err := prototext.Unmarshal(p.call(t, p.token, false, "tables", "sales", "1"), &page); err != nil {
		t.Fatal(err)
	}
	if len(page.Tables) != 1 || page.Tables[0].GetTable().GetName() != "items" || page.NextPageToken != "" {
		t.Fatal("wrong local catalog page")
	}
	if err := prototext.Unmarshal(p.call(t, p.token, false, "tables", "sales", "1", "sales/items"), &page); err != nil || len(page.Tables) != 0 {
		t.Fatalf("last listing position repeated a table: %v", err)
	}
	p.call(t, p.token, true, "tables", "sales", "1", "other/items")
	input, err := os.ReadFile("../../../../../examples/flat-read.textproto")
	if err != nil {
		t.Fatal(err)
	}
	end := time.Now().UTC().Add(50 * time.Second).Format(time.RFC3339Nano)
	piped := exec.CommandContext(t.Context(), cli, "-local-session", session, "-format", "csv", "query", "piped", end, "-")
	piped.Stdin = bytes.NewReader(input)
	if rows, err := piped.Output(); err != nil || string(rows) != "surviving_id\n2\n" {
		t.Fatalf("piped query: got %q, err %v", rows, err)
	}
	var first, firstDeadline, firstSnapshot string
	var firstAttempt uint64
	for _, test := range []struct {
		key, example string
		want         []int64
	}{
		{"scan", "flat-read", []int64{2}}, {"count", "count-items", []int64{1, 1}}, {"range", "range-items", []int64{2, 2}},
		{"max-fallback", "max-item-or-zero", []int64{2}},
		{"double-id", "double-items", []int64{4}},
	} {
		deadline := time.Now().UTC().Add(50 * time.Second).Format(time.RFC3339Nano)
		path := filepath.Join("../../../../../examples", test.example+".textproto")
		var result pb.ExecuteTransactionResponse
		if err := prototext.Unmarshal(p.call(t, p.token, false, "query", test.key, deadline, path), &result); err != nil {
			t.Fatal(err)
		}
		r := result.GetResult()
		if r.GetReadComplete() == nil || len(r.Results) != 1 || len(r.Results[0].Rows) != 1 || len(r.Results[0].Rows[0].Values) != len(test.want) {
			t.Fatal("missing rows or receipt")
		}
		for i, n := range test.want {
			if r.Results[0].Rows[0].Values[i].GetInteger() != n {
				t.Fatalf("%s: unexpected value at %d", test.key, i)
			}
		}
		if first == "" {
			first = r.TransactionId
			firstAttempt = r.AttemptId
			firstDeadline = deadline
			firstSnapshot = r.GetReadComplete().SnapshotId
		}
	}
	// The exact repeat cannot replay rows. Changing a plan under the same key cannot replace the receipt.
	for _, plan := range []string{"flat-read", "count-items"} {
		path := filepath.Join("../../../../../examples", plan+".textproto")
		p.call(t, p.token, true, "-format", "csv", "query", "scan", firstDeadline, path)
	}
	checkIndependentSession(t, p, bin, seed, filepath.Join(dir, "peer"))
	var receipt pb.GetTransactionResultResponse
	p.call(t, p.token, true, "outcome", "scan", first, strconv.FormatUint(firstAttempt+1, 10))
	if err := prototext.Unmarshal(p.call(t, p.token, false, "outcome", "scan", first, strconv.FormatUint(firstAttempt, 10)), &receipt); err != nil {
		t.Fatal(err)
	}
	r := receipt.GetResult()
	if first == "" || r.GetTransactionId() != first || r.GetReadComplete() == nil || len(r.GetResults()) != 0 {
		t.Fatal("receipt did not match the completed read")
	}
	p.call(t, p.token, true, "check-commit", "scan", first, strconv.FormatUint(firstAttempt, 10), r.GetReadComplete().SnapshotId, "1")
	var checked pb.GetTransactionResultResponse
	data := p.call(t, p.token, false, "check-read", "scan", first, strconv.FormatUint(firstAttempt, 10), firstSnapshot)
	if err := prototext.Unmarshal(data, &checked); err != nil || !checked.EqualVT(&receipt) {
		t.Fatal("checked read did not return the same outcome-only receipt", err)
	}
	p.stop(t)
	next := startLocal(t, bin, cli, seed, session, "-windowed-stream")
	next.call(t, p.token, true, "snapshot")
	next.call(t, next.token, true, "outcome", "scan")
	next.call(t, next.token, false, "snapshot")
	end = time.Now().UTC().Add(50 * time.Second).Format(time.RFC3339Nano)
	var terminal pb.ExecuteQueryResponse
	out = next.call(t, next.token, false, "stream", end, "../../../../../examples/flat-read.textproto")
	if err := prototext.Unmarshal(out, &terminal); err != nil || !terminal.GetPage().GetEof() ||
		len(terminal.Page.GetBatch().GetRows()) != 1 || len(terminal.Page.Batch.Rows[0].Values) != 1 ||
		terminal.Page.Batch.Rows[0].Values[0].GetInteger() != 2 {
		t.Fatal("wrong standalone windowed result", err)
	}
	out = next.call(t, next.token, false, "-format", "csv", "stream", end, "../../../../../examples/flat-read.textproto")
	if string(out) != "surviving_id\n2\n" {
		t.Fatalf("wrong standalone streamed CSV: %q", out)
	}
	out = next.call(t, next.token, false, "-format", "csv", "stream", end, "../../../../../examples/float-items.textproto")
	if string(out) != "tenths,signed_zero\n0.1,-0\n" {
		t.Fatalf("wrong standalone floating-point CSV: %q", out)
	}
	out = next.call(t, next.token, false, "-format", "csv", "stream", end, "../../../../../examples/uuid-items.textproto")
	if string(out) != "id,missing\nab800203-0405-0607-0809-0a0b0c0d0eff,\\N\n" {
		t.Fatalf("wrong standalone UUID CSV: %q", out)
	}
	next.call(t, next.token, true, "stream", end, "../../../../../examples/count-items.textproto")
	next.stop(t)
	if seedDigest(t, seed) != before {
		t.Fatal("serving mutated the offline seed")
	}
	checkLocalImport(t, bin, cli, prepare)
	checkDateImport(t, bin, cli, prepare)
	checkDirectImports(t, bin, cli, prepare)
	checkJoinedImport(t, bin, cli, prepare)
}

// checkJoinedImport reads independent CSVs under distinct table names, retaining duplicate matches and an unmatched order.
func checkJoinedImport(t *testing.T, bin, cli, prepare string) {
	t.Helper()
	dir := t.TempDir()
	seed := filepath.Join(dir, "seed")
	examples, err := filepath.Abs("../../../../../examples")
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), prepare, seed, filepath.Join(examples, "items.csv"), filepath.Join(examples, "items.schema.textproto"),
		filepath.Join(examples, "orders.csv"), filepath.Join(examples, "orders.schema.textproto"))
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("preparing paired seed: %v: %s", err, out)
	}
	before := seedDigest(t, seed)
	p := startLocal(t, bin, cli, seed, filepath.Join(dir, "session"), "-joined-reads")
	end := time.Now().UTC().Add(50 * time.Second).Format(time.RFC3339Nano)
	rows := p.call(t, p.token, false, "-format", "csv", "query", "paired", end, filepath.Join(examples, "join-items-orders.textproto"))
	p.stop(t)
	if string(rows) != "order_item,item_label\n42,\\N\n42,blue\n99,\\N\n" || seedDigest(t, seed) != before {
		t.Fatalf("wrong joined output or modified seed: %q", rows)
	}
}

// checkWriteRefusal sends a typed create request rather than depending on the CLI to hide mutations. The
// authenticated read frontend must refuse it before recording an outcome or changing the visible snapshot.
func checkWriteRefusal(t *testing.T, p *localProcess) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	trust, err := credentials.NewClientTLSFromFile(filepath.Join(p.session, "ca.pem"), "127.0.0.1")
	if err != nil {
		t.Fatal(err)
	}
	conn, err := grpc.NewClient("passthrough:///"+p.address, grpc.WithTransportCredentials(trust), grpc.WithNoProxy())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	}()
	api, err := client.New(ctx, conn)
	if err != nil {
		t.Fatal(err)
	}
	ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+strings.TrimSpace(string(p.token)))
	before, err := api.InspectSnapshot(ctx, &pb.InspectSnapshotRequest{})
	if err != nil {
		t.Fatal(err)
	}
	name := &pb.TableIdentifier{Namespace: "sales", Name: "not_created"}
	i64 := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	create := &pb.CreateTable{Table: name, Schema: &pb.Schema{Fields: []*pb.Field{{Id: 1, Name: "id", Type: i64}}}, InitialAcl: &pb.InitialACL{}}
	const key = "unsupported-create"
	req := &pb.ExecuteTransactionRequest{Version: 1, IdempotencyKey: key, Deadline: timestamppb.New(time.Now().Add(50 * time.Second)),
		WriteSet: []*pb.TableIdentifier{name}, Operations: []*pb.Operation{{Operation: &pb.Operation_Create{Create: create}}}}
	reply, err := api.ExecuteTransaction(ctx, req)
	if reply != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION {
		t.Fatalf("expected an unsupported mutation, got %v", err)
	}
	lookup := &pb.GetTransactionResultRequest{IdempotencyKey: key, OutcomeOnly: true}
	if receipt, err := api.GetTransactionResult(ctx, lookup); receipt != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_NOT_FOUND {
		t.Fatalf("refused mutation did not leave its key unknown: %v", err)
	}
	after, err := api.InspectSnapshot(ctx, &pb.InspectSnapshotRequest{})
	if err != nil || !proto.Equal(before, after) {
		t.Fatalf("visible snapshot changed after refused mutation: %v", err)
	}
}

// checkIndependentSession runs a second live server over the same immutable seed. Its TLS trust, bearer and
// receipt state must be its own, even when both servers accept the same idempotency key for different queries.
// The caller checks the first server's original receipt after this second process exits.
func checkIndependentSession(t *testing.T, first *localProcess, bin, seed, session string) {
	t.Helper()
	peer := startLocal(t, bin, first.client, seed, session)
	first.call(t, peer.token, true, "describe", "sales", "items")
	peer.call(t, first.token, true, "describe", "sales", "items")
	peer.call(t, peer.token, true, "-ca", filepath.Join(first.session, "ca.pem"), "describe", "sales", "items")
	peer.call(t, peer.token, true, "outcome", "scan")
	end := time.Now().UTC().Add(50 * time.Second).Format(time.RFC3339Nano)
	rows := peer.call(t, peer.token, false, "-format", "csv", "query", "scan", end, "../../../../../examples/count-items.textproto")
	if string(rows) != "live_rows,different_ids\n1,1\n" {
		t.Fatalf("second server did not independently execute its count: %q", rows)
	}
	var receipt pb.GetTransactionResultResponse
	if err := prototext.Unmarshal(peer.call(t, peer.token, false, "outcome", "scan"), &receipt); err != nil {
		t.Fatal(err)
	}
	if r := receipt.GetResult(); r.GetReadComplete() == nil || len(r.GetResults()) != 0 {
		t.Fatal("missing receipt-only outcome from second server")
	}
	peer.stop(t)
}

// checkDirectImports checks typed fields and floating null tests through both local TLS paths and a whole-table fixed-byte page.
func checkDirectImports(t *testing.T, bin, cli, prepare string) {
	t.Helper()
	examples, err := filepath.Abs("../../../../../examples")
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct{ seed, want string }{
		{"floats", "wide,single\n5e-324,-0\n-0,1e-45\n\\N,\\N\n1,\\N\n\\N,1\n"},
		{"decimals", "amount\n-9999999999999999999999999999999999.9999\n12.3400\n0.0000\n\\N\n"},
		{"fixed", "id,payload\nff008001-0203-0405-0607-08090a0b0c0d,\\xff00800102030405060708090a0b0c0d\n" +
			"\\N,\\x00000000000000000000000000000000\n00000000-0000-0000-0000-000000000000,\\N\n"},
	} {
		dir := t.TempDir()
		seed := filepath.Join(dir, "seed")
		cmd := exec.CommandContext(t.Context(), prepare, seed, filepath.Join(examples, test.seed+".csv"), filepath.Join(examples, test.seed+".schema.textproto"))
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("preparing %s seed: %v: %s", test.seed, err, out)
		}
		p := startLocal(t, bin, cli, seed, filepath.Join(dir, "session"))
		end := time.Now().UTC().Add(50 * time.Second).Format(time.RFC3339Nano)
		plan := filepath.Join(examples, "imported-"+test.seed+".textproto")
		query := p.call(t, p.token, false, "-format", "csv", "query", "typed-fields", end, plan)
		stream := p.call(t, p.token, false, "-format", "csv", "stream", end, plan)
		if test.seed == "floats" {
			plan := filepath.Join(examples, "float-presence.textproto")
			const want = "wide,single_missing,wide_present,both_present\n5e-324,false,true,true\n-0,false,true,true\n\\N,true,false,false\n1,true,true,false\n\\N,false,false,false\n"
			got := p.call(t, p.token, false, "-format", "csv", "query", "float-presence", end, plan)
			window := p.call(t, p.token, false, "-format", "csv", "stream", end, plan)
			if string(got) != want || string(window) != want {
				t.Fatalf("floating null tests: query=%q stream=%q, want %q", got, window, want)
			}
			mixed := filepath.Join(examples, "float-mixed-null-count.textproto")
			got = p.call(t, p.token, false, "-format", "csv", "query", "float-mixed-null", end, mixed)
			if string(got) != "mixed_rows,with_single\n2,1\n" {
				t.Fatalf("counting rows with exactly one missing float: %q", got)
			}
		}
		if test.seed == "fixed" {
			page := filepath.Join(examples, "fixed-page.textproto")
			got := p.call(t, p.token, false, "-format", "csv", "query", "fixed-page", end, page)
			if string(got) != "payload\n\\x00000000000000000000000000000000\n\\xff00800102030405060708090a0b0c0d\n" {
				t.Fatalf("fixed byte page after NULL: %q", got)
			}
			extrema := filepath.Join(examples, "fixed-extrema.textproto")
			got = p.call(t, p.token, false, "-format", "csv", "query", "fixed-extrema", end, extrema)
			if string(got) != "smallest,largest\n\\x00000000000000000000000000000000,\\xff00800102030405060708090a0b0c0d\n" {
				t.Fatalf("fixed byte extrema: %q", got)
			}
		}
		p.stop(t)
		if string(query) != test.want || string(stream) != test.want {
			t.Fatalf("%s CSV query=%q, stream=%q; want %q", test.seed, query, stream, test.want)
		}
	}
}

// checkDateImport round-trips dates, microsecond clocks and UUIDs through CSV input, persisted data and native queries.
// It checks a NULL-first date window through both CLI read paths, timestamp literals and a wall-time and UTC range.
func checkDateImport(t *testing.T, bin, cli, prepare string) {
	t.Helper()
	examples, err := filepath.Abs("../../../../../examples")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	seed := filepath.Join(dir, "seed")
	cmd := exec.CommandContext(t.Context(), prepare, seed, filepath.Join(examples, "dates.csv"), filepath.Join(examples, "dates.schema.textproto"))
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("preparing DATE seed: %v: %s", err, out)
	}
	p := startLocal(t, bin, cli, seed, filepath.Join(dir, "session"))
	end := time.Now().UTC().Add(50 * time.Second).Format(time.RFC3339Nano)
	out := p.call(t, p.token, false, "-format", "csv", "query", "date-range", end, filepath.Join(examples, "date-range.textproto"))
	plan := filepath.Join(examples, "date-page.textproto")
	page := p.call(t, p.token, false, "-format", "csv", "query", "date-page", end, plan)
	stream := p.call(t, p.token, false, "-format", "csv", "stream", end, plan)
	clocks := p.call(t, p.token, false, "-format", "csv", "query", "time-range", end, filepath.Join(examples, "time-range.textproto"))
	ids := p.call(t, p.token, false, "-format", "csv", "query", "uuid-range", end, filepath.Join(examples, "uuid-range.textproto"))
	stamps := p.call(t, p.token, false, "-format", "csv", "query", "timestamps", end, filepath.Join(examples, "timestamp-items.textproto"))
	stampRange := p.call(t, p.token, false, "-format", "csv", "query", "timestamp-range", end, filepath.Join(examples, "timestamp-range.textproto"))
	p.stop(t)
	if string(out) != "first,last,count\n1969-12-31,2000-02-29,3\n" {
		t.Fatalf("wrong DATE range or count: %q", out)
	}
	const wantPage = "observed\n\\N\n1969-12-31\n1970-01-01\n2000-02-29\n"
	if string(page) != wantPage || string(stream) != wantPage {
		t.Fatalf("DATE window: query=%q stream=%q, want %q", page, stream, wantPage)
	}
	if string(clocks) != "first,last,count\n01:02:03.000005,23:59:59.999999,2\n" {
		t.Fatalf("wrong TIME range or count: %q", clocks)
	}
	if string(ids) != "first,last,count\n80000000-0000-0000-0000-000000000001,ab800203-0405-0607-0809-0a0b0c0d0eff,2\n" {
		t.Fatalf("wrong UUID range or count: %q", ids)
	}
	if string(stamps) != "wall,instant,missing\n1969-12-31T23:59:59.999999,1969-12-31T23:59:59.999999Z,\\N\n" {
		t.Fatalf("wrong timestamp literals: %q", stamps)
	}
	if string(stampRange) != "first,last,count\n1969-12-31T23:59:59.999999,1970-01-01T00:00:00.000000Z,2\n" {
		t.Fatalf("wrong seeded timestamp range: %q", stampRange)
	}
}

// checkLocalImport uses independent CLI processes against a user-supplied CSV and an empty one. It checks integer
// width, duplicate keys, NULL versus empty, literal sentinel text and aggregate results across CSV, Arrow, Iceberg,
// DuckDB and TLS.
func checkLocalImport(t *testing.T, bin, cli, prepare string) {
	t.Helper()
	examples, err := filepath.Abs("../../../../../examples")
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name  string
		empty bool
	}{
		{"Success: populated CSV", false}, {"Success: header-only CSV", true},
	} {
		dir := t.TempDir()
		seed := filepath.Join(dir, "seed")
		data := filepath.Join(examples, "items.csv")
		if test.empty {
			data = filepath.Join(dir, "empty.csv")
			if err := os.WriteFile(data, []byte("item_id,label,active,units\n"), 0600); err != nil {
				t.Fatal(err)
			}
		}
		cmd := exec.CommandContext(t.Context(), prepare, seed, data, filepath.Join(examples, "items.schema.textproto"))
		cmd.Env = append(os.Environ(), "PATH=", "ICEFLOW_ICEBERG_PYTHON=/nonexistent")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%s: preparing CSV seed: %v: %s", test.name, err, out)
		}
		proc := startLocal(t, bin, cli, seed, filepath.Join(dir, "session"))
		if !test.empty {
			checkOversizedResult(t, proc, dir)
		}
		var result pb.ExecuteTransactionResponse
		deadline := time.Now().UTC().Add(50 * time.Second).Format(time.RFC3339Nano)
		out := proc.call(t, proc.token, false, "query", "list", deadline, filepath.Join(examples, "imported-items.textproto"))
		if err := prototext.Unmarshal(out, &result); err != nil {
			t.Fatal(err)
		}
		r := result.GetResult()
		if r.GetReadComplete() == nil || len(r.Results) != 1 {
			t.Fatalf("%s: no read receipt", test.name)
		}
		b := r.Results[0]
		if len(b.GetSchema().GetColumns()) != 2 || b.Schema.Columns[0].Type.GetPrimitive() != pb.PrimitiveType_PRIMITIVE_TYPE_INT64 ||
			b.Schema.Columns[1].Type.GetPrimitive() != pb.PrimitiveType_PRIMITIVE_TYPE_STRING {
			t.Fatalf("%s: lost input schema", test.name)
		}
		rows := []struct {
			id    int64
			label string
			null  bool
		}{{-7, "", false}, {0, `\N`, false}, {42, "", true}, {42, "blue", false}, {9007199254740993, "blue", false}}
		if test.empty {
			rows = nil
		}
		if len(b.Rows) != len(rows) {
			t.Fatalf("%s: returned %d rows, want %d", test.name, len(b.Rows), len(rows))
		}
		for i, want := range rows {
			v := b.Rows[i].Values
			if len(v) != 2 || v[0].GetInteger() != want.id || (v[1].GetNull() != nil) != want.null || v[1].GetText() != want.label {
				t.Fatalf("%s: wrong row at %d", test.name, i)
			}
		}
		for _, grouped := range []bool{false, true} {
			checkLabels(t, proc, examples, test.empty, grouped)
		}
		checkFlags(t, proc, examples, test.empty)
		for _, agg := range []struct{ plan, header, populated, empty string }{
			{"max-item-or-zero", "max_item_or_zero", "9007199254740993", "0"},
			{"count-literals", "rows,zero_count,distinct_zeros,null_count", "5,5,1,0", "0,0,0,0"},
			{"count-comparisons", "rows,total_comparisons,nullable_comparisons", "5,5,4", "0,0,0"},
		} {
			end := time.Now().UTC().Add(50 * time.Second).Format(time.RFC3339Nano)
			got := proc.call(t, proc.token, false, "-format", "csv", "query", "csv-"+agg.plan, end, filepath.Join(examples, agg.plan+".textproto"))
			want := agg.populated
			if test.empty {
				want = agg.empty
			}
			if string(got) != agg.header+"\n"+want+"\n" {
				t.Fatalf("%s: %s aggregate: %q", test.name, agg.plan, got)
			}
		}
		for _, export := range []struct{ plan, header, body string }{
			{"distinct-labels", "label\n", "\\N\n\"\"\n\\\\N\nblue\n"},
			{"default-labels", "item_id,label\n", "-7,\n0,\\\\N\n42,(unlabeled)\n42,blue\n9007199254740993,blue\n"},
			{"repeated-labels", "label,rows\n", "blue,2\n"},
			{"top-labels", "label,rows\n", "blue,2\n\\N,1\n"},
			{"totals-by-label", "label,units\n", "\\N,\\N\n,100\n\\\\N,-20\nblue,4294967294\n"},
			{"positive-total", "rows\n", "5\n"},
			{"display-totals", "label,units\n", "blue,4294967294\n,100\n(unlabeled),0\n\\\\N,-20\n"},
		} {
			end := time.Now().UTC().Add(50 * time.Second).Format(time.RFC3339Nano)
			got := proc.call(t, proc.token, false, "-format", "csv", "query", "csv-"+export.plan, end, filepath.Join(examples, export.plan+".textproto"))
			wantCSV := export.header
			if !test.empty {
				wantCSV += export.body
			}
			if string(got) != wantCSV {
				t.Fatalf("%s: incorrect %s export", test.name, export.plan)
			}
		}
		proc.stop(t)
	}
}

// checkOversizedResult runs a valid five-row query whose first rows fit but whose entire result cannot fit the
// local 64 KiB output budget. No partial CSV is allowed, lookup must report the original resource refusal, and
// the subsequent queries on the same process exercise the retained capacity.
func checkOversizedResult(t *testing.T, p *localProcess, dir string) {
	t.Helper()
	path := filepath.Join(dir, "oversized.textproto")
	const start = `from { table { table { namespace:"sales" name:"items" } } }
select { label:"wide" expression { literal { type { primitive:PRIMITIVE_TYPE_STRING } text:"`
	if err := os.WriteFile(path, []byte(start+strings.Repeat("x", 16*1024)+`" } } }`), 0600); err != nil {
		t.Fatal(err)
	}
	end := time.Now().UTC().Add(50 * time.Second).Format(time.RFC3339Nano)
	for _, args := range [][]string{{"-format", "csv", "query", "wide", end, path}, {"outcome", "wide"}} {
		d := p.call(t, p.token, true, args...)
		want := "iceflow: " + errors.CatResource.String() + "/" + errors.TypeResourceExhausted.String()
		if !strings.Contains(string(d), want) {
			t.Fatalf("oversized result: expected %s, got %s", want, d)
		}
	}
}

// checkFlags distinguishes a stored false bit from SQL NULL through CSV, Iceberg, Parquet and grouped execution.
func checkFlags(t *testing.T, p *localProcess, examples string, empty bool) {
	t.Helper()
	end := time.Now().UTC().Add(50 * time.Second).Format(time.RFC3339Nano)
	data := p.call(t, p.token, false, "query", "flags", end, filepath.Join(examples, "group-active.textproto"))
	var result pb.ExecuteTransactionResponse
	if err := prototext.Unmarshal(data, &result); err != nil {
		t.Fatal(err)
	}
	r := result.GetResult()
	if r.GetReadComplete() == nil || len(r.Results) != 1 {
		t.Fatal("missing flag groups or receipt")
	}
	b := r.Results[0]
	want := []int64{1, 2, 2}
	if empty {
		want = nil
	}
	if len(b.GetSchema().GetColumns()) != 2 || b.Schema.Columns[0].Type.GetPrimitive() != pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN ||
		len(b.Rows) != len(want) {
		t.Fatal("incorrect flag schema or row count")
	}
	for i, n := range want {
		v := b.Rows[i].Values
		if len(v) != 2 || (v[0].GetNull() != nil) != (i == 0) || v[0].GetBoolean() != (i == 2) || v[1].GetInteger() != n {
			t.Fatalf("incorrect flag or count at row %d", i)
		}
	}
}

// checkLabels requires DISTINCT and GROUP BY to distinguish NULL, empty text and the literal sentinel. Sorting
// and grouping use stable field identity. Empty input returns its schema and no rows in both cases.
func checkLabels(t *testing.T, p *localProcess, examples string, empty, grouped bool) {
	t.Helper()
	end := time.Now().UTC().Add(50 * time.Second).Format(time.RFC3339Nano)
	plan, width := "distinct-labels", 1
	if grouped {
		plan, width = "group-labels", 4
	}
	data := p.call(t, p.token, false, "query", plan, end, filepath.Join(examples, plan+".textproto"))
	var result pb.ExecuteTransactionResponse
	if err := prototext.Unmarshal(data, &result); err != nil {
		t.Fatal(err)
	}
	r := result.GetResult()
	if r.GetReadComplete() == nil || len(r.Results) != 1 {
		t.Fatalf("%s: missing result or receipt", plan)
	}
	b := r.Results[0]
	want := []string{"", "", `\N`, "blue"}
	if empty {
		want = nil
	}
	if len(b.GetSchema().GetColumns()) != width || b.Schema.Columns[0].Type.GetPrimitive() != pb.PrimitiveType_PRIMITIVE_TYPE_STRING ||
		len(b.Rows) != len(want) {
		t.Fatalf("%s: incorrect schema or row count", plan)
	}
	stats := [][3]int64{{1, 42, 42}, {1, -7, -7}, {1, 0, 0}, {2, 42, 9007199254740993}}
	for i, text := range want {
		values := b.Rows[i].Values
		if len(values) != width || values[0].GetText() != text || (values[0].GetNull() != nil) != (i == 0) {
			t.Fatalf("%s: incorrect label at row %d", plan, i)
		}
		if grouped {
			for j, n := range stats[i] {
				v := values[1+j]
				if v.Type.GetPrimitive() != pb.PrimitiveType_PRIMITIVE_TYPE_INT64 || v.GetNull() != nil || v.GetInteger() != n {
					t.Fatalf("%s: incorrect aggregate at row %d column %d", plan, i, j+1)
				}
			}
		}
	}
}
