// Command iceflowctl makes one authenticated TLS read against a running Iceflow public endpoint, or prints a
// prospective absolute deadline locally without reading any credentials.
// Its query command submits a durable read; it never constructs a table mutation.
// It reads the bearer token from standard input or a private local session, never from a command-line option.
package main

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/element-of-surprise/iceflow/client"
	"github.com/element-of-surprise/iceflow/internal/catalogname"
	"github.com/element-of-surprise/iceflow/internal/input"
	"github.com/element-of-surprise/iceflow/internal/querybound"
	"github.com/element-of-surprise/iceflow/internal/uuidtext"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
	"github.com/gostdlib/base/values/sizes"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// main cancels the command on interrupt. A streaming stdout export can leave earlier pages after a late failure.
func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stdin, os.Stdout, os.Stderr); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return
		}
		fmt.Fprintln(os.Stderr, "iceflowctl:", err)
		os.Exit(1)
	}
}

// tlsFileLimit bounds each explicitly named endpoint trust or client identity file before PEM parsing.
const tlsFileLimit = 4 * sizes.MiB

// schemaTextLimit bounds a schema artifact emitted by schema or read by check-schema.
const schemaTextLimit = 64 * sizes.KiB

// run validates the operation and any idempotency key before reading a plan or credential or dialing.
// The RPC timeout starts after local input. Cancellation prevents further reads of a piped plan or bearer;
// it cannot interrupt a caller-owned reader already blocked inside Read. Stdout writes check cancellation before
// and after delivery without retracting accepted bytes. File exports publish only a complete schema or row export
// and never replace an existing destination.
func run(ctx context.Context, args []string, in io.Reader, out, diagnostics io.Writer) (retErr error) {
	flags := flag.NewFlagSet("iceflowctl", flag.ContinueOnError)
	flags.SetOutput(diagnostics)
	endpoint := flags.String("endpoint", "", "public host:port (TLS), required unless using -local-session")
	session := flags.String("local-session", "", "private local server session directory (absolute); do not supply endpoint or TLS flags")
	ca := flags.String("ca", "", "trusted server CA bundle; default: system roots")
	cert := flags.String("cert", "", "client certificate chain for mTLS")
	key := flags.String("key", "", "private key for -cert")
	timeout := flags.Duration("timeout", 10*time.Second, "deadline shared by the command's RPCs")
	format := flags.String("format", "textproto", "output format: textproto, or csv or parquet for query or stream")
	var pageLimits *pb.PageLimits
	flags.Func("page-limit", "stream only: maximum ROWS:BYTES per encoded fetch reply (both positive, decimal)", func(text string) error {
		rows, bytes, _ := strings.Cut(text, ":")
		r, rerr := strconv.ParseUint(rows, 10, 32)
		b, berr := strconv.ParseUint(bytes, 10, 64)
		if rerr != nil || berr != nil || r == 0 || b == 0 {
			return errors.New("-page-limit requires positive decimal ROWS:BYTES")
		}
		pageLimits = &pb.PageLimits{Rows: uint32(r), Bytes: b}
		return nil
	})
	var output string
	flags.Func("output", "publish a completed schema, CSV or Parquet export at this new local path without replacement", func(path string) error {
		if path == "" {
			return errors.New("-output needs a destination file name")
		}
		output = path
		return nil
	})
	flags.Usage = func() {
		fmt.Fprintln(diagnostics, "usage: iceflowctl [flags] snapshot [SNAPSHOT-ID] | tables NAMESPACE [PAGE-SIZE [PAGE-TOKEN]] | describe NAMESPACE TABLE [SNAPSHOT-ID]")
		fmt.Fprintln(diagnostics, "       iceflowctl [flags] tables-all NAMESPACE [PAGE-SIZE]  (bounded listing; not a pinned snapshot)")
		fmt.Fprintln(diagnostics, "       iceflowctl [flags] check-tables NAMESPACE [TABLE UUID ...]  (exact visible set, at most 32 tables)")
		fmt.Fprintln(diagnostics, "       iceflowctl [flags] outcome KEY [EXPECTED-TRANSACTION-ID [EXPECTED-ATTEMPT]]")
		fmt.Fprintln(diagnostics, "       iceflowctl [flags] check-commit KEY TRANSACTION-ID ATTEMPT SNAPSHOT-ID SEQUENCE")
		fmt.Fprintln(diagnostics, "       iceflowctl [flags] check-conflict KEY TRANSACTION-ID ATTEMPT CONFLICT-SNAPSHOT-ID")
		fmt.Fprintln(diagnostics, "       iceflowctl [flags] check-noncommit KEY TRANSACTION-ID ATTEMPT ERROR_KIND_NAME")
		fmt.Fprintln(diagnostics, "       iceflowctl [flags] check-read KEY TRANSACTION-ID ATTEMPT SNAPSHOT-ID")
		fmt.Fprintln(diagnostics, "       iceflowctl [flags] check-table NAMESPACE TABLE EXPECTED-TABLE-UUID [SNAPSHOT-ID]")
		fmt.Fprintln(diagnostics, "       iceflowctl [flags] schema NAMESPACE TABLE EXPECTED-TABLE-UUID SNAPSHOT-ID")
		fmt.Fprintln(diagnostics, "       iceflowctl [flags] check-schema NAMESPACE TABLE EXPECTED-TABLE-UUID SNAPSHOT-ID SCHEMA.textproto")
		fmt.Fprintln(diagnostics, "       iceflowctl [flags] check-head EXPECTED-HEAD-ID [EXPECTED-PARENT-ID]")
		fmt.Fprintln(diagnostics, "       iceflowctl [flags] check-lineage EXPECTED-HEAD-ID EXPECTED-PARENT-ID [OLDER-ID ...]  (up to 64 links)")
		fmt.Fprintln(diagnostics, "       iceflowctl [flags] ancestor SNAPSHOT-ID PARENT-STEPS  (1 through 64)")
		fmt.Fprintln(diagnostics, "       iceflowctl [flags] access NAMESPACE [TABLE] | owner NAMESPACE TABLE")
		fmt.Fprintln(diagnostics, "       iceflowctl [flags] check-owner NAMESPACE TABLE EXPECTED-GENERATION EXPECTED-INCARNATION EXPECTED-EPOCH [EXPECTED-ENDPOINT]")
		fmt.Fprintln(diagnostics, "       iceflowctl [flags] query KEY RFC3339-DEADLINE PLAN.textproto")
		fmt.Fprintln(diagnostics, "       iceflowctl [flags] stream RFC3339-DEADLINE PLAN.textproto [SNAPSHOT-ID]  (check exit status before accepting output)")
		fmt.Fprintln(diagnostics, "       With -local-session, use - for PLAN.textproto to read the plan from stdin.")
		fmt.Fprintln(diagnostics, "       iceflowctl deadline DURATION  (local clock only; no connection flags)")
		fmt.Fprintln(diagnostics, "Read one bearer token from stdin (or -local-session); output defaults to protobuf text on stdout.")
		flags.PrintDefaults()
	}
	if err := flags.Parse(args); err != nil {
		return err
	}
	op := flags.Args()
	if len(op) != 0 && op[0] == "deadline" {
		if flags.NFlag() != 0 || len(op) != 2 {
			return errors.New("usage: iceflowctl deadline DURATION (no flags)")
		}
		return printDeadline(ctx, out, op[1], time.Now())
	}
	if !validOperation(op) {
		flags.Usage()
		return errors.New("invalid read operation or arguments")
	}
	if pageLimits != nil && op[0] != "stream" {
		return errors.New("-page-limit applies only to stream")
	}
	switch *format {
	case "textproto":
		if output != "" && op[0] != "schema" {
			return errors.New("-output requires a schema, CSV or Parquet export")
		}
	case "csv", "parquet":
		if op[0] != "query" && op[0] != "stream" {
			return errors.New("row export requires query or stream")
		}
	default:
		return errors.New("unknown output format")
	}
	var selection *pb.SnapshotSelection
	var expectedSchema model.Schema
	var list *pb.ListTablesRequest
	var expectedTables map[string]string
	var steps uint64
	if op[0] == "ancestor" {
		if _, err := model.ParseSnapshotID(ctx, op[1]); err != nil {
			return err
		}
		var err error
		if steps, err = strconv.ParseUint(op[2], 10, 8); err != nil || steps < 1 || steps > 64 {
			return errors.New("ancestor requires 1 through 64 parent steps")
		}
	}
	if op[0] == "check-head" || op[0] == "check-lineage" {
		seen := make(map[string]bool, len(op)-1)
		for _, raw := range op[1:] {
			if _, err := model.ParseSnapshotID(ctx, raw); err != nil {
				return err
			}
			if seen[raw] {
				return errors.New("expected snapshot lineage repeats an ID")
			}
			seen[raw] = true
		}
	}
	switch op[0] {
	case "query", "outcome", "check-commit", "check-read", "check-noncommit", "check-conflict":
		if !utf8.ValidString(op[1]) {
			return errors.New("idempotency key must be valid UTF-8")
		}
		if op[0] != "query" && len(op) >= 3 && !model.TransactionID(op[2]).Valid() {
			return errors.New("expected transaction ID must be canonical lowercase SHA-256 hex")
		}
		if op[0] != "query" && len(op) >= 4 && !positiveDecimal(op[3]) {
			return errors.New("expected attempt must be a positive canonical decimal integer")
		}
		if op[0] == "check-noncommit" && pb.ErrorKind_value[op[4]] == 0 {
			return errors.New("expected noncommit reason must be a known nonzero ErrorKind name")
		}
		if op[0] == "check-commit" || op[0] == "check-read" || op[0] == "check-conflict" {
			if _, err := model.ParseSnapshotID(ctx, op[4]); err != nil {
				return err
			}
			if op[0] == "check-commit" && !positiveDecimal(op[5]) {
				return errors.New("expected commit sequence must be a positive canonical decimal integer")
			}
		}
	case "access", "describe", "check-table", "schema", "check-schema", "owner", "check-owner":
		if !catalogname.Valid(op[1]) || len(op) > 2 && !catalogname.Valid(op[2]) {
			return errors.New("malformed namespace or table name")
		}
		if op[0] == "check-table" || op[0] == "schema" || op[0] == "check-schema" {
			if _, err := model.ParseTableID(ctx, op[3]); err != nil {
				return err
			}
		}
		if op[0] == "check-owner" {
			if _, err := model.ParseGenerationID(ctx, op[3]); err != nil {
				return err
			}
			if !uuidtext.ValidID(op[4]) {
				return errors.New("expected process incarnation must be a canonical nonzero UUID")
			}
			n, err := strconv.ParseUint(op[5], 10, 64)
			if err != nil || strconv.FormatUint(n, 10) != op[5] {
				return errors.New("expected ownership epoch must be an unsigned canonical decimal integer")
			}
			if len(op) == 7 && !utf8.ValidString(op[6]) {
				return errors.New("expected owner endpoint must be valid UTF-8")
			}
		}
	case "tables", "tables-all":
		var err error
		list, err = tablePage(op)
		if err != nil {
			return err
		}
	case "check-tables":
		var err error
		list, err = tablePage(op[:2])
		if err != nil {
			return err
		}
		expectedTables, err = tableExpectations(ctx, op[2:])
		if err != nil {
			return err
		}
	}
	var snapshot string
	switch {
	case op[0] == "snapshot" && len(op) == 2, (op[0] == "describe" || op[0] == "stream") && len(op) == 4,
		op[0] == "check-table" && len(op) == 5:
		snapshot = op[len(op)-1]
	case op[0] == "schema" || op[0] == "check-schema":
		snapshot = op[4]
	}
	if snapshot != "" {
		id, err := model.ParseSnapshotID(ctx, snapshot)
		if err != nil {
			return err
		}
		selection = &pb.SnapshotSelection{Selection: &pb.SnapshotSelection_SnapshotId{SnapshotId: id.String()}}
	}
	if op[0] == "check-schema" {
		raw, err := readRegular(ctx, op[5], schemaTextLimit)
		if err != nil {
			return err
		}
		var wire pb.Schema
		if err := (prototext.UnmarshalOptions{RecursionLimit: 96}).Unmarshal(raw, &wire); err != nil {
			return errors.New("invalid Schema text protobuf")
		}
		expectedSchema, err = model.FreezeSchema(ctx, &wire)
		if err != nil {
			return err
		}
	}
	var planInput io.Reader
	if *session != "" {
		var mixed bool
		flags.Visit(func(f *flag.Flag) {
			switch f.Name {
			case "endpoint", "ca", "cert", "key":
				mixed = true
			}
		})
		if mixed || *timeout <= 0 {
			return errors.New("-local-session requires a positive timeout and cannot be combined with endpoint or TLS flags")
		}
		planInput = in
	}
	var query *pb.ExecuteTransactionRequest
	var stream *pb.OpenCursorRequest
	var err error
	if op[0] == "query" {
		query, err = queryRequest(ctx, op[1], op[2], op[3], planInput)
		if err != nil {
			return err
		}
	}
	if op[0] == "stream" {
		stream, err = readOpenRequest(ctx, op[1], op[2], planInput)
		if err != nil {
			return err
		}
		stream.Snapshot, stream.Limits = selection, pageLimits
	}
	var caData []byte
	var opts []grpc.DialOption
	if *session != "" {
		s, err := localSession(ctx, *session)
		if err != nil {
			return err
		}
		*endpoint, caData, in = s.endpoint, s.ca, bytes.NewReader(s.token)
		opts = append(opts, grpc.WithNoProxy(), grpc.WithDisableServiceConfig(), grpc.WithContextDialer(
			func(ctx context.Context, _ string) (net.Conn, error) {
				var d net.Dialer
				return d.DialContext(ctx, "tcp4", s.endpoint)
			}))
	}
	host, port, err := net.SplitHostPort(*endpoint)
	n, conv := strconv.ParseUint(port, 10, 16)
	if err != nil || host == "" || strings.ContainsAny(host, `/\@?#`) || conv != nil || n == 0 || *timeout <= 0 {
		return errors.New("a TLS host:port and a positive timeout are required")
	}
	cfg := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: host}
	if *ca != "" {
		caData, err = readRegular(ctx, *ca, tlsFileLimit)
		if err != nil {
			return err
		}
	}
	if *ca != "" || *session != "" {
		cfg.RootCAs = x509.NewCertPool()
		if !cfg.RootCAs.AppendCertsFromPEM(caData) {
			return errors.New("CA file contains no trusted certificate")
		}
	}
	if (*cert == "") != (*key == "") {
		return errors.New("-cert and -key must be supplied together")
	}
	if *cert != "" {
		certData, err := readRegular(ctx, *cert, tlsFileLimit)
		if err != nil {
			return err
		}
		keyData, err := readRegular(ctx, *key, tlsFileLimit)
		if err != nil {
			return err
		}
		c, err := tls.X509KeyPair(certData, keyData)
		if err != nil {
			return err
		}
		cfg.Certificates = []tls.Certificate{c}
	}
	auth, err := bearer(ctx, in)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	var export *localExport
	if output != "" {
		export, err = newLocalExport(output)
		if err != nil {
			return err
		}
		defer func() { retErr = errors.Join(retErr, export.cleanup()) }()
		out = export.file
	}
	opts = append(opts, grpc.WithTransportCredentials(credentials.NewTLS(cfg)))
	conn, err := grpc.NewClient("passthrough:///"+*endpoint, opts...)
	if err != nil {
		return err
	}
	api, err := client.New(ctx, conn)
	var response proto.Message
	if err == nil {
		call := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+auth)
		if stream != nil {
			result, err := api.ExecuteQuery(call, &pb.ExecuteQueryRequest{Query: stream})
			if err == nil {
				recv := selectedStream(call, stream, result.Recv)
				if *format == "parquet" && export != nil {
					err = encodeParquetStream(call, export.file, recv)
				} else if *format == "parquet" {
					err = writeParquetStream(call, out, recv)
				} else if *format == "csv" && export != nil {
					err = visitStream(call, recv, nil, func(v *pb.ExecuteQueryResponse) error {
						return encodeCSV(call, export.file, v.Page.Batch, v.Page.Page == 0)
					})
				} else {
					err = writeStream(call, out, recv, *format == "csv")
				}
				result.Close()
			}
			if err := errors.Join(err, conn.Close()); err != nil {
				return err
			}
			return export.publish(ctx)
		} else if query != nil {
			var reply *pb.ExecuteTransactionResponse
			reply, err = api.ExecuteTransaction(call, query)
			if err == nil {
				err = checkProjectedReply(call, query.Results[0].Query, reply)
			}
			if err == nil && *format == "textproto" {
				err = checkQueryReply(call, reply)
			}
			response = reply
		} else if op[0] == "tables-all" || op[0] == "check-tables" {
			response, err = listAll(call, api.ListTables, list, expectedTables)
		} else if list != nil {
			var page *pb.ListTablesResponse
			page, err = api.ListTables(call, list)
			if err == nil {
				err = checkTablePage(call, list, page)
				response = page
			}
		} else if steps != 0 {
			response, err = ancestor(call, api.InspectSnapshot, op[1], steps)
		} else if op[0] == "check-lineage" {
			response, err = inspectAncestry(call, api.InspectSnapshot, "", uint64(len(op)-2), op[1:])
		} else {
			response, err = read(call, api, op, selection, expectedSchema)
		}
	}
	if err := errors.Join(err, conn.Close()); err != nil {
		return err
	}
	var data []byte
	if *format == "csv" || *format == "parquet" {
		reply, ok := response.(*pb.ExecuteTransactionResponse)
		if !ok {
			return errors.New("missing query response for row export")
		}
		if export != nil {
			if *format == "csv" {
				var batch *pb.Batch
				batch, err = exportBatch(ctx, reply)
				if err == nil {
					err = encodeCSV(ctx, export.file, batch, true)
				}
			} else {
				err = encodeQueryParquet(ctx, export.file, reply)
			}
			if err != nil {
				return err
			}
			return export.publish(ctx)
		} else if *format == "csv" {
			data, err = queryCSV(ctx, reply)
		} else {
			data, err = queryParquet(ctx, reply)
		}
	} else {
		data, err = (prototext.MarshalOptions{Multiline: true}).Marshal(response)
		if err == nil && op[0] == "schema" && len(data) > schemaTextLimit {
			return errors.New("schema text exceeds the 64 KiB comparison limit")
		}
	}
	if err != nil {
		return err
	}
	if err := writeBytes(ctx, out, data); err != nil {
		return err
	}
	return export.publish(ctx)
}

// printDeadline writes a single prospective RFC3339 UTC deadline. It never admits a request, predicts server
// time or extends an existing identity; the caller must retain the returned timestamp when retrying the same key.
func printDeadline(ctx context.Context, out io.Writer, duration string, now time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	d, err := time.ParseDuration(duration)
	if err != nil || d <= 0 {
		return errors.New("deadline duration must be positive, for example 50s")
	}
	end := now.Add(d).UTC()
	if err := timestamppb.New(end).CheckValid(); err != nil {
		return err
	}
	return writeBytes(ctx, out, append(end.AppendFormat(nil, time.RFC3339Nano), '\n'))
}

// validOperation accepts the metadata, outcome and durable read shapes, with nonempty positional arguments.
func validOperation(args []string) bool {
	if len(args) > 66 {
		return false
	}
	for _, arg := range args {
		if arg == "" {
			return false
		}
	}
	if len(args) >= 3 && args[0] == "check-lineage" {
		return true
	}
	if len(args) >= 2 && args[0] == "tables-all" {
		return len(args) <= 3
	}
	if len(args) >= 2 && args[0] == "check-tables" {
		return len(args)%2 == 0
	}
	switch len(args) {
	case 1:
		return args[0] == "snapshot"
	case 2:
		return args[0] == "tables" || args[0] == "outcome" || args[0] == "snapshot" || args[0] == "check-head" || args[0] == "access"
	case 3:
		return args[0] == "describe" || args[0] == "tables" || args[0] == "stream" || args[0] == "check-head" || args[0] == "access" || args[0] == "owner" || args[0] == "ancestor" || args[0] == "outcome"
	case 4:
		return args[0] == "query" || args[0] == "describe" || args[0] == "tables" || args[0] == "stream" || args[0] == "check-table" || args[0] == "outcome"
	case 5:
		return args[0] == "schema" || args[0] == "check-table" || args[0] == "check-read" || args[0] == "check-noncommit" || args[0] == "check-conflict"
	case 6:
		return args[0] == "check-owner" || args[0] == "check-commit" || args[0] == "check-schema"
	case 7:
		return args[0] == "check-owner"
	}
	return false
}

// tablePage constructs one listing request for a valid namespace. Zero requests the default size. The continuation must
// fit a protobuf string; the client does not decode it.
func tablePage(op []string) (*pb.ListTablesRequest, error) {
	if !catalogname.Valid(op[1]) {
		return nil, errors.New("table listing requires a valid namespace")
	}
	req := &pb.ListTablesRequest{Namespace: op[1]}
	if len(op) >= 3 {
		size, err := strconv.ParseUint(op[2], 10, 32)
		if err != nil || size > 1000 {
			return nil, errors.New("table page size must be 0 (server default) or 1 through 1000")
		}
		req.PageSize = uint32(size)
	}
	if len(op) == 4 {
		if !utf8.ValidString(op[3]) {
			return nil, errors.New("table page token must be valid UTF-8")
		}
		req.PageToken = op[3]
	}
	return req, nil
}

// checkTablePage checks a single listing before display. Valid names must increase within the requested namespace
// and identify tables by distinct canonical UUIDs within the page. Listings must not include description-only
// metadata. Continuations must be valid protobuf strings and make progress; this check does not decode them.
func checkTablePage(ctx context.Context, req *pb.ListTablesRequest, page *pb.ListTablesResponse) error {
	var seen tableInventory
	return seen.accept(ctx, req, page)
}

// accept checks one page against the previously observed entries. Discard the inventory after any failure.
func (seen *tableInventory) accept(ctx context.Context, req *pb.ListTablesRequest, page *pb.ListTablesResponse) error {
	limit := req.PageSize
	if limit == 0 {
		limit = 100
	}
	if page == nil || len(page.Tables) > int(limit) {
		return errors.New("missing or oversized table listing")
	}
	if !utf8.ValidString(page.NextPageToken) {
		return errors.New("table listing returned an invalid UTF-8 page token")
	}
	if page.NextPageToken != "" && (len(page.Tables) == 0 || page.NextPageToken == req.PageToken) {
		return errors.New("table listing continuation makes no progress")
	}
	if seen.ids == nil {
		seen.ids = make(map[model.TableID]bool, len(page.Tables))
	}
	for _, entry := range page.Tables {
		if entry.GetSchema() != nil || len(entry.GetConstraints()) != 0 || entry.GetOwner() != nil {
			return errors.New("table listing includes description-only metadata")
		}
		table := entry.GetTable()
		if !catalogname.Valid(table.GetName()) {
			return errors.New("table listing contains a malformed table name")
		}
		if table.GetNamespace() != req.Namespace || table.GetName() <= seen.last {
			return errors.New("table listing returned an unexpected namespace or unordered names")
		}
		id, err := model.ParseTableID(ctx, entry.GetUuid())
		if err != nil {
			return err
		}
		if seen.ids[id] {
			return errors.New("table listing assigns the same UUID to multiple names")
		}
		seen.ids[id] = true
		seen.last = table.Name
	}
	return ctx.Err()
}

// queryRequest constructs one query and its post-operation result from a bounded protobuf-text plan.
// It declares the exact scan names, not aliases, once for each distinct table of a direct scan or join.
// A dash selects the caller's stream only if provided; every other path names a regular file.
// The absolute deadline and key are explicit identity inputs; it never invents a new key or replays a refusal.
func queryRequest(ctx context.Context, key, deadline, path string, inputStream io.Reader) (*pb.ExecuteTransactionRequest, error) {
	open, err := readOpenRequest(ctx, deadline, path, inputStream)
	if err != nil {
		return nil, err
	}
	plan := open.Plan
	req := &pb.ExecuteTransactionRequest{Version: 1, IdempotencyKey: key, Deadline: open.Deadline,
		Operations: []*pb.Operation{{Operation: &pb.Operation_Query{Query: plan}}},
		Results:    []*pb.ResultProjection{{Operation: 0, Query: plan.CloneVT()}}}
	if plan.From == nil {
		return req, nil
	}
	if name := plan.From.GetTable().GetTable(); name != nil {
		req.ReadSet = []*pb.TableIdentifier{name.CloneVT()}
		return req, nil
	}
	j := plan.From.GetJoin()
	left, right := j.GetLeft().GetTable().GetTable(), j.GetRight().GetTable().GetTable()
	switch j.GetKind() {
	case pb.JoinKind_JOIN_KIND_INNER, pb.JoinKind_JOIN_KIND_LEFT, pb.JoinKind_JOIN_KIND_RIGHT, pb.JoinKind_JOIN_KIND_FULL, pb.JoinKind_JOIN_KIND_CROSS:
	default:
		return nil, errors.New("query requires no source, one table, or a direct join")
	}
	if left == nil || right == nil {
		return nil, errors.New("joined query requires two direct scans")
	}
	req.ReadSet = []*pb.TableIdentifier{left.CloneVT()}
	if !proto.Equal(left, right) {
		req.ReadSet = append(req.ReadSet, right.CloneVT())
	}
	if _, ok := model.JoinedReadSources(req); !ok {
		return nil, errors.New("joined sources must be distinct tables or one table with two distinct explicit aliases")
	}
	return req, nil
}

// deadlineSyntax excludes timestamp spellings that time.Parse would silently normalize or truncate.
var deadlineSyntax = regexp.MustCompile(`^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,9}0*)?(Z|[+-]([01][0-9]|2[0-3]):[0-5][0-9])$`)

// readOpenRequest checks an exact, nanosecond-representable RFC3339 deadline before reading the bounded typed plan
// shared by durable and streaming reads.
func readOpenRequest(ctx context.Context, deadline, path string, inputStream io.Reader) (*pb.OpenCursorRequest, error) {
	if !deadlineSyntax.MatchString(deadline) {
		return nil, errors.New("query deadline must be an absolute RFC3339 timestamp exactly representable in nanoseconds")
	}
	end, err := time.Parse(time.RFC3339Nano, deadline)
	if err != nil {
		return nil, errors.New("query deadline must be an absolute RFC3339 timestamp")
	}
	stamp := timestamppb.New(end)
	if err := stamp.CheckValid(); err != nil {
		return nil, err
	}
	data, err := readPlan(ctx, path, inputStream)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var input pb.QueryPlan
	if err := (prototext.UnmarshalOptions{RecursionLimit: 96}).Unmarshal(data, &input); err != nil {
		return nil, errors.New("invalid QueryPlan text protobuf")
	}
	q, err := model.FreezeQuery(ctx, &input)
	if err != nil {
		return nil, err
	}
	return &pb.OpenCursorRequest{Plan: q.Wire(), Deadline: stamp}, nil
}

// selectedStream withholds replies that exceed the plan's remaining row limit, exceed the requested page limits,
// or name the wrong selected snapshot. It checks the first batch with [querybound.CheckSchema]; [visitStream]
// checks schema continuity thereafter. It checks top-level COUNT and total predicate values on every page and shares
// both the known COUNT input budget and the [querybound.Rows] output bound across pages. The byte ceiling includes
// the fetch reply envelope, not the snapshot ID, framing or encoded export.
func selectedStream(ctx context.Context, req *pb.OpenCursorRequest, recv streamReceive) streamReceive {
	plan := req.GetPlan()
	left, limited := querybound.Rows(plan)
	cells := querybound.ProjectedCells(plan)
	first := true
	return func() (*pb.ExecuteQueryResponse, error) {
		v, err := recv.next(ctx)
		if err != nil {
			return v, err
		}
		if id := req.GetSnapshot().GetSnapshotId(); id != "" && v.GetSnapshotId() != id {
			return nil, errors.New("stream reply does not name the requested snapshot")
		}
		p := v.GetPage()
		if first && plan != nil {
			if err := querybound.CheckSchema(plan, p.GetBatch().GetSchema()); err != nil {
				return nil, err
			}
		}
		first = false
		rows := uint64(len(p.GetBatch().GetRows()))
		if l := req.GetLimits(); l != nil && (rows > uint64(l.Rows) || uint64(p.SizeVT()) > l.Bytes) {
			return nil, errors.New("stream reply exceeds requested page limits")
		}
		if limited {
			if rows > left {
				return nil, errors.New("stream reply exceeds the query row bound")
			}
			left -= rows
		}
		if err := cells.Check(ctx, p.GetBatch()); err != nil {
			return nil, err
		}
		return v, nil
	}
}

// writeStream emits one text protobuf per line or CSV rows with a single header. It withholds the EOF page
// until a normal transport end. Every typed batch must have the first page's ordered schema and canonical
// snapshot. Only the EOF page may be empty. Prior output can survive failure.
func writeStream(ctx context.Context, out io.Writer, recv func() (*pb.ExecuteQueryResponse, error), csv bool) error {
	return visitStream(ctx, recv, nil, func(v *pb.ExecuteQueryResponse) error {
		var data []byte
		var err error
		if csv {
			data, err = batchCSV(ctx, v.Page.Batch, v.Page.Page == 0)
		} else {
			data, err = prototext.Marshal(v)
			data = append(data, '\n')
		}
		if err != nil {
			return err
		}
		return writeBytes(ctx, out, data)
	})
}

// writeBytes checks cancellation before and after a complete write. A destination error or short write takes
// precedence over concurrent cancellation. It cannot interrupt a blocked writer or retract accepted bytes.
func writeBytes(ctx context.Context, out io.Writer, data []byte) error {
	_, err := (checkedOutput{ctx, out}).Write(data)
	return err
}

// checkedOutput checks the lifetime of each individual destination write, including buffered encoder flushes.
type checkedOutput struct {
	ctx context.Context
	dst io.Writer
}

// Write preserves a valid accepted byte count and reports destination failures before concurrent cancellation.
// An impossible count has no usable prefix; it is never passed through to a buffered encoder.
func (o checkedOutput) Write(data []byte) (int, error) {
	if err := o.ctx.Err(); err != nil {
		return 0, err
	}
	n, err := o.dst.Write(data)
	if n < 0 || n > len(data) {
		return 0, errors.Join(errors.New("export destination reported an invalid write count"), err)
	}
	if err != nil {
		return n, err
	}
	if n != len(data) {
		return n, io.ErrShortWrite
	}
	return n, o.ctx.Err()
}

// streamReceive reads the next response or the transport's final status.
type streamReceive func() (*pb.ExecuteQueryResponse, error)

// next refuses a new receive after cancellation and discards a page or EOF returned to an ended caller.
// A transport failure takes precedence. A receive already in progress relies on the transport to return.
func (r streamReceive) next(ctx context.Context) (*pb.ExecuteQueryResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	v, err := r()
	if err == nil || err == io.EOF {
		if stopped := ctx.Err(); stopped != nil {
			return nil, stopped
		}
	}
	return v, err
}

// visitStream lends each validated, in-sequence reply to visit, withholding the terminal reply until final OK.
// A non-nil check may refuse a structurally validated batch before its schema is copied or another receive starts.
// It receives only pages of a canonical snapshot with the same ordered schema as earlier pages. Unknown fields
// on the response or page cause refusal before exporter admission or a receive for the terminal status.
// Cancellation observed before a receive prevents that receive; at handoff it withholds the page without
// retracting earlier output. Cancellation during a successful terminal visit is reported without undoing that visit.
// An already running receive still relies on the transport for cancellation.
func visitStream(ctx context.Context, recv streamReceive, check func(*pb.Batch) error, visit func(*pb.ExecuteQueryResponse) error) error {
	var snapshot string
	var schema *pb.ResultSchema
	for n := uint64(0); ; n++ {
		v, err := recv.next(ctx)
		if err == io.EOF {
			return io.ErrUnexpectedEOF
		}
		if err != nil {
			return err
		}
		p := v.GetPage()
		if v.GetSnapshotId() == "" || n != 0 && v.SnapshotId != snapshot || p.GetBatch() == nil || p.Page != n {
			return errors.New("invalid streamed snapshot or page sequence")
		}
		if len(v.ProtoReflect().GetUnknown()) != 0 || len(p.ProtoReflect().GetUnknown()) != 0 {
			return errors.New("unknown fields in streamed query response or page")
		}
		if !p.Eof && len(p.Batch.Rows) == 0 {
			return errors.New("nonterminal stream page has no rows")
		}
		if n == 0 {
			snapshot = v.SnapshotId
			if _, err := model.ParseSnapshotID(ctx, snapshot); err != nil {
				return errors.New("invalid streamed snapshot identifier")
			}
		}
		if err := model.ValidateBatch(ctx, p.Batch); err != nil {
			return err
		}
		if n != 0 && !schema.EqualVT(p.Batch.Schema) {
			return errors.New("streamed result schema changed")
		}
		if check != nil {
			if err := check(p.Batch); err != nil {
				return err
			}
		}
		if n == 0 && !p.Eof {
			schema = p.Batch.Schema.CloneVT()
		}
		eof := p.Eof
		if eof {
			if extra, err := recv.next(ctx); err != io.EOF || extra != nil {
				if err != nil && err != io.EOF {
					return err
				}
				return errors.New("unexpected response after the terminal page")
			}
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := visit(v); err != nil {
			return err
		}
		if eof {
			return ctx.Err()
		}
	}
}

// readPlan reads at most 64 KiB plus one overflow byte from a regular file or a caller-owned stream.
// It checks the opened descriptor rather than a prior pathname observation. A named FIFO is refused without
// waiting for a writer on Unix. A canceled context prevents opening the file or starting another stream read.
func readPlan(ctx context.Context, path string, stream io.Reader) ([]byte, error) {
	const max = 64 * sizes.KiB
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if path != "-" {
		return readRegular(ctx, path, max)
	}
	if stream == nil {
		return nil, errors.New("reading a plan from stdin requires -local-session; endpoint mode reads its bearer token from stdin")
	}
	data, err := input.ReadLimited(ctx, stream, max+1)
	if err != nil {
		return nil, err
	}
	if len(data) > max {
		return nil, errors.New("query plan exceeds 64 KiB")
	}
	return data, nil
}

// readRegular follows links but accepts only an opened regular file within limit bytes. The bounded read checks
// for growth after Stat; cancellation before open or during reads, a bounds failure or a close error returns no
// contents. On Unix open does not wait on a FIFO.
func readRegular(ctx context.Context, path string, limit int64) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err == nil && (!st.Mode().IsRegular() || st.Size() > limit) {
		err = errors.New("expected a regular file within the input size limit")
	}
	var data []byte
	if err == nil {
		data, err = input.ReadLimited(ctx, f, limit+1)
		if err == nil && int64(len(data)) > limit {
			err = errors.New("file grew beyond the input size limit")
		}
	}
	if err := errors.Join(err, f.Close()); err != nil {
		return nil, err
	}
	return data, nil
}

// bearer reads one nonempty printable ASCII token of at most 16 KiB with an optional LF or CRLF terminator.
// Invalid input never appears in the error. Blocking stdin is not interrupted by the RPC timeout.
func bearer(ctx context.Context, in io.Reader) (string, error) {
	const limit = 16 * sizes.KiB
	data, err := input.ReadLimited(ctx, in, limit+3)
	if err != nil {
		return "", err
	}
	if bytes.HasSuffix(data, []byte("\n")) {
		data = bytes.TrimSuffix(data[:len(data)-1], []byte("\r"))
	}
	if len(data) == 0 || len(data) > limit {
		return "", errors.New("expected one bearer token of at most 16 KiB on stdin")
	}
	for _, b := range data {
		if b < 0x21 || b > 0x7e {
			return "", errors.New("invalid byte in bearer token on stdin")
		}
	}
	return string(data), nil
}

// snapshotRead obtains one authenticated metadata observation under the caller's RPC deadline.
type snapshotRead func(context.Context, *pb.InspectSnapshotRequest) (*pb.InspectSnapshotResponse, error)

// inspectLink checks the snapshot identity, commit timestamp encoding and local parent shape. It does not verify
// the commit clock or the parent's existence. Cancellation prevents a new call or discards a successful reply;
// an RPC error is returned unchanged.
// Only genesis (sequence zero) has no parent; every other snapshot must name a different canonical snapshot.
func inspectLink(ctx context.Context, inspect snapshotRead, sel *pb.SnapshotSelection) (*pb.InspectSnapshotResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	reply, err := inspect(ctx, &pb.InspectSnapshotRequest{Snapshot: sel})
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s := reply.GetSnapshot()
	if _, err := model.ParseSnapshotID(ctx, s.GetId()); err != nil {
		return nil, fmt.Errorf("snapshot response ID: %w", err)
	}
	if id := sel.GetSnapshotId(); id != "" && s.Id != id {
		return nil, errors.New("snapshot response differs from the requested ID")
	}
	if err := s.GetCommittedAt().CheckValid(); err != nil {
		return nil, fmt.Errorf("snapshot response commit time: %w", err)
	}
	if s.Sequence == 0 {
		if s.ParentId != "" {
			return nil, errors.New("genesis snapshot names a parent")
		}
	} else if _, err := model.ParseSnapshotID(ctx, s.ParentId); err != nil {
		return nil, fmt.Errorf("snapshot response parent ID: %w", err)
	} else if s.ParentId == s.Id {
		return nil, errors.New("snapshot response names itself as parent")
	}
	return reply, nil
}

// ancestor follows steps exact parent links from start, checking each returned ID and sequence. Its caller
// validates the starting ID and the 64-step bound. Zero steps inspects only the exact starting snapshot.
// Failure returns no partial history.
func ancestor(ctx context.Context, inspect snapshotRead, start string, steps uint64) (*pb.InspectSnapshotResponse, error) {
	return inspectAncestry(ctx, inspect, start, steps, nil)
}

// inspectAncestry follows steps parent links from start, or from the observed current head when start is empty.
// If supplied, expected holds the independently expected ID at each position, including the final readable snapshot.
// The caller bounds steps and validates all supplied IDs. A sequence too small for the remaining depth ends the
// walk without another read. The calls share a deadline but do not freeze the head.
func inspectAncestry(ctx context.Context, inspect snapshotRead, start string, steps uint64, expected []string) (*pb.InspectSnapshotResponse, error) {
	id := start
	var sequence uint64
	seen := make(map[string]bool)
	for i := uint64(0); ; i++ {
		var selection *pb.SnapshotSelection
		if id != "" {
			selection = &pb.SnapshotSelection{Selection: &pb.SnapshotSelection_SnapshotId{SnapshotId: id}}
		}
		reply, err := inspectLink(ctx, inspect, selection)
		if err != nil {
			return nil, err
		}
		s := reply.GetSnapshot()
		if expected != nil && (s.Id != expected[i] || i < steps && s.ParentId != expected[i+1]) {
			return nil, errors.New("snapshot ancestry differs from the expected lineage")
		}
		seen[s.Id] = true
		if i != 0 && s.GetSequence() != sequence {
			return nil, errors.New("snapshot ancestry response has an unexpected sequence")
		}
		if seen[s.ParentId] {
			return nil, errors.New("snapshot ancestry repeats an ID")
		}
		if i == steps {
			return reply, nil
		}
		if steps-i > s.Sequence {
			return nil, errors.New("requested ancestor precedes genesis")
		}
		id, sequence = s.ParentId, s.Sequence-1
	}
}

// checkProjectedReply checks labels, known projection types, COUNT and total predicate values, and the provable
// row bound before any output sees a batch.
// A receipt without batches has no projection to compare. Receipt shape is checked separately.
func checkProjectedReply(ctx context.Context, plan *pb.QueryPlan, reply *pb.ExecuteTransactionResponse) error {
	limit, limited := querybound.Rows(plan)
	for _, b := range reply.GetResult().GetResults() {
		if limited && uint64(len(b.GetRows())) > limit {
			return errors.New("query reply exceeds the query row bound")
		}
		if err := querybound.CheckSchema(plan, b.GetSchema()); err != nil {
			return err
		}
		if err := querybound.ProjectedCells(plan).Check(ctx, b); err != nil {
			return err
		}
	}
	return nil
}

// checkQueryReply accepts one retained batch from the CLI's read-only request, or its pending or expired read
// receipt without batches. Rejecting a response does not establish that the transaction failed.
func checkQueryReply(ctx context.Context, reply *pb.ExecuteTransactionResponse) error {
	if len(reply.GetResult().GetResults()) != 0 {
		_, err := exportBatch(ctx, reply)
		return err
	}
	r := reply.GetResult()
	if !knownReceiptFields(reply) || !outcomeOnly(ctx, r) || !(r.GetPending() != nil || r.GetReadComplete() != nil && r.GetResultExpired()) {
		return errors.New("invalid query receipt; do not replay on this evidence")
	}
	return nil
}

// knownReceiptFields requires a present message without unknown fields at this level of a receipt.
func knownReceiptFields(m proto.Message) bool {
	r := m.ProtoReflect()
	return r.IsValid() && len(r.GetUnknown()) == 0
}

// outcomeOnly checks the wire identity and recognized state before displaying recovery evidence. Pending need not have an
// attempt yet. No state may carry rows; only a completed read or commit may report a result's expiry.
// A publication cannot commit at the genesis sequence. A definitive noncommit reports a reason kind only, never
// a redirect or retry instruction. An explicit indeterminate outcome is not evidence of an abort.
func outcomeOnly(ctx context.Context, r *pb.ExecutionResult) bool {
	if !model.TransactionID(r.GetTransactionId()).Valid() || len(r.GetResults()) != 0 || !knownReceiptFields(r) {
		return false
	}
	if pending, ok := r.State.(*pb.ExecutionResult_Pending); ok {
		return pending != nil && !r.ResultExpired && knownReceiptFields(pending.Pending)
	}
	if r.GetAttemptId() == 0 {
		return false
	}
	var snapshot string
	switch state := r.State.(type) {
	case *pb.ExecutionResult_ReadComplete:
		if state == nil || !knownReceiptFields(state.ReadComplete) {
			return false
		}
		snapshot = state.ReadComplete.SnapshotId
	case *pb.ExecutionResult_Publication:
		if state == nil || !knownReceiptFields(state.Publication) {
			return false
		}
		switch decision := state.Publication.Outcome.(type) {
		case *pb.PublicationOutcome_Committed:
			if decision == nil || !knownReceiptFields(decision.Committed) || decision.Committed.Sequence == 0 {
				return false
			}
			snapshot = decision.Committed.SnapshotId
		case *pb.PublicationOutcome_Conflicted:
			if r.ResultExpired || decision == nil || !knownReceiptFields(decision.Conflicted) {
				return false
			}
			snapshot = decision.Conflicted.CurrentSnapshotId
		case *pb.PublicationOutcome_DefinitivelyUncommitted:
			if r.ResultExpired || decision == nil || !knownReceiptFields(decision.DefinitivelyUncommitted) {
				return false
			}
			reason := decision.DefinitivelyUncommitted.Reason
			kind := reason.GetKind()
			_, known := pb.ErrorKind_name[int32(kind)]
			return known && kind != 0 && reason.EqualVT(&pb.ErrorDetail{Kind: kind})
		case *pb.PublicationOutcome_Indeterminate:
			return !r.ResultExpired && decision != nil && knownReceiptFields(decision.Indeterminate)
		default:
			return false
		}
	default:
		return false
	}
	_, err := model.ParseSnapshotID(ctx, snapshot)
	return err == nil
}

// positiveDecimal accepts only the canonical decimal spelling of a nonzero uint64.
func positiveDecimal(s string) bool {
	n, err := strconv.ParseUint(s, 10, 64)
	return err == nil && n != 0 && strconv.FormatUint(n, 10) == s
}

// checkOwner validates the identity of a reported routing hint, not its reachability or current incumbency.
func checkOwner(ctx context.Context, o *pb.Owner) error {
	if o.GetReplicaId() == 0 || o.NodeId == "" || !utf8.ValidString(o.NodeId) || o.Endpoint == "" || !utf8.ValidString(o.Endpoint) {
		return errors.New("owner reply lacks a node, replica or endpoint")
	}
	if !uuidtext.ValidID(o.ProcessIncarnation) {
		return errors.New("owner reply lacks a canonical process incarnation")
	}
	_, err := model.ParseGenerationID(ctx, o.Generation)
	return err
}

// read issues one logical metadata or outcome RPC. Only snapshot inspection and table description accept a
// historical selection. A head check compares one current response, never requesting the expected ID as history.
// Access inspection withholds malformed identities, unknown permissions and table grants on a namespace response.
// It checks the report's shape, not whether the caller holds its reported grants. Owner resolution checks the
// process and generation identity of the hint without contacting its endpoint or checking incumbency. A check-owner
// comparison requires the expected generation, process incarnation, table epoch and optional exact endpoint in one reply.
// A named snapshot or table must match its requested identity. A table description must include a canonical UUID
// and a valid Iceberg schema; reported owners must be valid hints. Constraints must have distinct IDs and names,
// valid definitions, declared local fields and at most one primary key. This does not bind foreign keys or verify rows.
// check-schema compares the complete frozen schema and table UUID under a required explicit snapshot selection.
// schema returns only the schema after checking that same table identity and validating the entire description.
// Outcome lookup requests no rows. Expected transaction and attempt IDs constrain the reply, not the lookup.
// check-read additionally requires a completed read of the exact snapshot, regardless of result payload expiry.
// check-noncommit requires a definitive noncommit with the exact expected reason. It does not retry the command.
// check-conflict compares the head recorded at conflict, not the catalog head at lookup time.
func read(ctx context.Context, api *client.Iceflow, op []string, sel *pb.SnapshotSelection, expected model.Schema) (proto.Message, error) {
	switch op[0] {
	case "snapshot":
		reply, err := inspectLink(ctx, api.InspectSnapshot, sel)
		if err != nil {
			return nil, err
		}
		return reply, nil
	case "check-head":
		reply, err := inspectLink(ctx, api.InspectSnapshot, nil)
		if err != nil {
			return nil, err
		}
		head := reply.GetSnapshot()
		if head.GetId() != op[1] {
			return nil, errors.New("current snapshot does not match expected head")
		}
		if len(op) == 3 && head.GetParentId() != op[2] {
			return nil, errors.New("current snapshot does not name expected parent")
		}
		return reply, nil
	case "describe", "check-table", "schema", "check-schema":
		reply, err := api.DescribeTable(ctx, &pb.DescribeTableRequest{Snapshot: sel, Table: &pb.TableIdentifier{Namespace: op[1], Name: op[2]}})
		if err != nil {
			return nil, err
		}
		table := reply.GetTable().GetTable()
		if table.GetNamespace() != op[1] || table.GetName() != op[2] {
			return nil, errors.New("description does not identify the requested table")
		}
		if _, err := model.ParseTableID(ctx, reply.GetTable().GetUuid()); err != nil {
			return nil, err
		}
		if op[0] != "describe" && reply.Table.Uuid != op[3] {
			return nil, errors.New("table UUID does not match the expected table")
		}
		schema, err := model.FreezeSchema(ctx, reply.GetTable().GetSchema())
		if err != nil {
			return nil, fmt.Errorf("invalid schema in table description: %w", err)
		}
		if op[0] == "check-schema" && !schema.Equal(expected) {
			return nil, errors.New("table schema differs from the expected schema")
		}
		if o := reply.Table.Owner; o != nil {
			if err := checkOwner(ctx, o); err != nil {
				return nil, err
			}
		}
		ids, names := make(map[string]bool), make(map[string]bool)
		primary := false
		constraints := make([]model.Constraint, 0, len(reply.Table.Constraints))
		for _, wire := range reply.Table.Constraints {
			c, err := model.FreezeConstraint(ctx, wire)
			if err != nil {
				return nil, fmt.Errorf("invalid constraint in table description: %w", err)
			}
			if ids[c.ID()] {
				return nil, errors.New("table description repeats a constraint ID")
			}
			if names[wire.Name] {
				return nil, errors.New("table description repeats a constraint name")
			}
			if wire.GetPrimaryKey() != nil {
				if primary {
					return nil, errors.New("table description has more than one primary key")
				}
				primary = true
			}
			ids[c.ID()], names[wire.Name] = true, true
			constraints = append(constraints, c)
		}
		if err := schema.CheckConstraintFields(ctx, immutable.NewSlice(constraints)); err != nil {
			return nil, err
		}
		if op[0] == "schema" {
			return reply.Table.Schema, nil
		}
		return reply, nil
	case "access":
		req := &pb.InspectAccessRequest{}
		if len(op) == 2 {
			req.Namespace = op[1]
		} else {
			req.Table = &pb.TableIdentifier{Namespace: op[1], Name: op[2]}
		}
		reply, err := api.InspectAccess(ctx, req)
		if err != nil {
			return nil, err
		}
		p := reply.GetPrincipal()
		principal := model.Principal{Provider: p.GetProvider(), TenantID: p.GetTenantId(), SubjectID: p.GetSubjectId()}
		if err := principal.Validate(ctx); err != nil {
			return nil, errors.New("access reply lacks a valid principal")
		}
		if _, ok := pb.TablePermission_name[int32(reply.Permission)]; !ok {
			return nil, errors.New("access reply contains an unknown table permission")
		}
		if req.Table == nil && (reply.Permission != pb.TablePermission_TABLE_PERMISSION_UNSPECIFIED || reply.Restore || reply.References) {
			return nil, errors.New("namespace access reply contains table grants")
		}
		return reply, nil
	case "owner", "check-owner":
		reply, err := api.ResolveOwner(ctx, &pb.ResolveOwnerRequest{Table: &pb.TableIdentifier{Namespace: op[1], Name: op[2]}})
		if err != nil {
			return nil, err
		}
		if err := checkOwner(ctx, reply.GetOwner()); err != nil {
			return nil, err
		}
		if o := reply.Owner; op[0] == "check-owner" && (o.Generation != op[3] || o.ProcessIncarnation != op[4] || strconv.FormatUint(o.Epoch, 10) != op[5]) {
			return nil, errors.New("published owner hint differs from expected generation, process incarnation or table epoch")
		}
		if op[0] == "check-owner" && len(op) == 7 && reply.Owner.Endpoint != op[6] {
			return nil, errors.New("published owner endpoint differs from expected endpoint")
		}
		return reply, nil
	case "outcome", "check-commit", "check-read", "check-noncommit", "check-conflict":
		reply, err := api.GetTransactionResult(ctx, &pb.GetTransactionResultRequest{IdempotencyKey: op[1], OutcomeOnly: true})
		if err != nil {
			return nil, fmt.Errorf("outcome not established by this lookup; do not replay on this evidence: %w", err)
		}
		if !knownReceiptFields(reply) || !outcomeOnly(ctx, reply.GetResult()) {
			return nil, errors.New("invalid outcome-only transaction receipt; do not replay on this evidence")
		}
		if len(op) >= 3 && reply.GetResult().GetTransactionId() != op[2] {
			return nil, errors.New("outcome does not match the expected transaction; do not replay on this evidence")
		}
		if len(op) >= 4 && strconv.FormatUint(reply.Result.AttemptId, 10) != op[3] {
			return nil, errors.New("outcome does not match the expected attempt; do not replay on this evidence")
		}
		if op[0] == "check-read" && reply.Result.GetReadComplete().GetSnapshotId() != op[4] {
			return nil, errors.New("lookup did not confirm the expected completed read snapshot; do not replay on this evidence")
		}
		if op[0] == "check-conflict" && reply.Result.GetPublication().GetConflicted().GetCurrentSnapshotId() != op[4] {
			return nil, errors.New("lookup did not confirm the expected conflict snapshot; do not replay on this evidence")
		}
		if op[0] == "check-noncommit" {
			decision := reply.Result.GetPublication().GetDefinitivelyUncommitted()
			if decision == nil || decision.GetReason().GetKind().String() != op[4] {
				return nil, errors.New("lookup did not confirm the expected definitive noncommit reason; do not replay on this evidence")
			}
		}
		if op[0] == "check-commit" {
			commit := reply.Result.GetPublication().GetCommitted()
			if commit == nil || commit.SnapshotId != op[4] || strconv.FormatUint(commit.Sequence, 10) != op[5] {
				return nil, errors.New("lookup did not confirm the expected committed snapshot and sequence; do not replay on this evidence")
			}
		}
		return reply, nil
	}
	return nil, errors.New("unknown read operation")
}
