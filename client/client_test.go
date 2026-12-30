package client_test

import (
	"io"
	"testing"
	"time"

	"github.com/element-of-surprise/iceflow/client"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/google/go-cmp/cmp"
	"github.com/gostdlib/base/values/chans"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type fakeRPC struct {
	ctx      context.Context
	method   string
	request  any
	response proto.Message
	err      error
	calls    int
}

// invoke records each unary dispatch and returns the scripted failure or a copy of the response.
func (f *fakeRPC) invoke(ctx context.Context, m string, in, out any, _ *grpc.ClientConn, _ grpc.UnaryInvoker, _ ...grpc.CallOption) error {
	f.ctx, f.method, f.request = ctx, m, in
	f.calls++
	if f.err != nil {
		return f.err
	}
	proto.Merge(out.(proto.Message), f.response)
	return nil
}

func newConnection(t *testing.T, option grpc.DialOption) *grpc.ClientConn {
	t.Helper()
	conn, err := grpc.NewClient("passthrough:///unused", grpc.WithTransportCredentials(insecure.NewCredentials()), option)
	if err != nil {
		t.Fatalf("newConnection: %v", err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Errorf("newConnection: close: %v", err)
		}
	})
	return conn
}

func TestNew(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		missing bool
		wantErr bool
	}{
		{name: "Success: caller connection serves catalog requests"},
		{name: "Error: connection is missing", missing: true, wantErr: true},
	}
	for _, test := range tests {
		response := &pb.ListTablesResponse{NextPageToken: "next"}
		rpc := &fakeRPC{response: response}
		var conn *grpc.ClientConn
		if !test.missing {
			conn = newConnection(t, grpc.WithUnaryInterceptor(rpc.invoke))
		}
		c, err := client.New(t.Context(), conn)
		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestNew(%s): got err == nil, want err != nil", test.name)
			continue
		case err != nil && !test.wantErr:
			t.Errorf("TestNew(%s): got err == %v, want err == nil", test.name, err)
			continue
		case err != nil:
			if c != nil {
				t.Errorf("TestNew(%s): failed construction returned a client", test.name)
			}
			continue
		}
		req := &pb.ListTablesRequest{Namespace: "example"}
		got, err := c.ListTables(t.Context(), req)
		if err != nil {
			t.Fatalf("TestNew(%s): ListTables: %v", test.name, err)
		}
		if rpc.calls != 1 || rpc.method != "/iceflow.CatalogService/ListTables" || rpc.request != req {
			t.Errorf("TestNew(%s): catalog dispatch changed: calls=%d method=%q", test.name, rpc.calls, rpc.method)
		}
		if diff := cmp.Diff(response, got, protocmp.Transform()); diff != "" {
			t.Errorf("TestNew(%s): response mismatch (-want +got):\n%s", test.name, diff)
		}
	}
}

// TestResolveOwner checks that explicit lookups dispatch afresh, including after a refusal. A denied lookup
// yields no earlier routing hint, and endpoint reuse must not hide a later incarnation or change an earlier reply.
func TestResolveOwner(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	rpc := &fakeRPC{}
	c, err := client.New(ctx, newConnection(t, grpc.WithUnaryInterceptor(rpc.invoke)))
	if err != nil {
		t.Fatal(err)
	}
	req := &pb.ResolveOwnerRequest{Table: &pb.TableIdentifier{Namespace: "sales", Name: "items"}}
	wantReq := proto.Clone(req)
	initial := &pb.ResolveOwnerResponse{Owner: &pb.Owner{NodeId: "node", Endpoint: "owner.invalid:7443",
		ReplicaId: 3, ProcessIncarnation: "first", Generation: "g", Epoch: 17}}
	replacement := proto.CloneOf(initial)
	replacement.Owner.ProcessIncarnation, replacement.Owner.Epoch = "second", 18
	denied := errors.ToStatus(ctx, errors.E(ctx, errors.CatAuthentication, errors.TypeUnauthorized, errors.New("lookup denied")))
	var earlier *pb.ResolveOwnerResponse
	for _, test := range []struct {
		name    string
		want    *pb.ResolveOwnerResponse
		wantErr error
	}{
		{"Success: initial routing hint", initial, nil},
		{"Error: denied lookup cannot reuse a prior hint", nil, denied},
		{"Success: fresh hint at the same endpoint", replacement, nil},
	} {
		before := rpc.calls
		rpc.response, rpc.err = test.want, test.wantErr
		got, err := c.ResolveOwner(ctx, req)
		sent, ok := rpc.request.(*pb.ResolveOwnerRequest)
		if rpc.calls != before+1 || rpc.method != "/iceflow.OwnerService/ResolveOwner" || rpc.ctx != ctx || !ok || !proto.Equal(sent, wantReq) {
			t.Fatalf("%s: unexpected dispatch: %d calls to %s, request %v", test.name, rpc.calls, rpc.method, rpc.request)
		}
		if !proto.Equal(got, test.want) || (err != nil) != (test.wantErr != nil) ||
			err != nil && errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_UNAUTHORIZED {
			t.Fatalf("%s: got %v, %v; want %v, %v", test.name, got, err, test.want, test.wantErr)
		}
		if test.want == initial {
			earlier = got
		}
	}
	if !proto.Equal(earlier, initial) {
		t.Fatalf("later lookups changed the initial hint: %v", earlier)
	}
}

// TestOpenCursor checks that an open deadline yields no handle or automatic replay. An explicit open returns the
// issuer's endpoint, incarnation and effective limits rather than substituting the client's requested limits.
func TestOpenCursor(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	rpc := &fakeRPC{}
	c, err := client.New(ctx, newConnection(t, grpc.WithUnaryInterceptor(rpc.invoke)))
	if err != nil {
		t.Fatal(err)
	}
	req := &pb.OpenCursorRequest{
		Plan: &pb.QueryPlan{Distinct: true}, Snapshot: &pb.SnapshotSelection{Selection: &pb.SnapshotSelection_SnapshotId{SnapshotId: "snap"}},
		Limits: &pb.PageLimits{Rows: 64, Bytes: 8192}, Deadline: &timestamppb.Timestamp{Seconds: 2000000000},
	}
	wantReq := proto.Clone(req)
	want := &pb.OpenCursorResponse{
		Handle: "opaque", Endpoint: "issuer:443", ProcessIncarnation: "incarnation", SnapshotId: "snap",
		Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "item"}}}, Limits: &pb.PageLimits{Rows: 8, Bytes: 1024},
		ExpiresAt: &timestamppb.Timestamp{Seconds: req.Deadline.Seconds - 60},
	}
	for _, test := range []struct {
		name    string
		wantErr error
	}{
		{"Error: deadline without an open reply", context.DeadlineExceeded},
		{"Success: caller opens explicitly after deadline", nil},
	} {
		before := rpc.calls
		rpc.response, rpc.err = want, test.wantErr
		got, err := c.OpenCursor(ctx, req)
		sent, ok := rpc.request.(*pb.OpenCursorRequest)
		if rpc.calls != before+1 || rpc.method != "/iceflow.QueryService/OpenCursor" || rpc.ctx != ctx || !ok || !proto.Equal(sent, wantReq) {
			t.Fatalf("%s: unexpected open dispatch: %d calls to %s, request %v", test.name, rpc.calls, rpc.method, rpc.request)
		}
		if test.wantErr != nil {
			if got != nil || !errors.Is(err, test.wantErr) {
				t.Fatalf("%s: expected deadline without handle, got %v, %v", test.name, got, err)
			}
		} else if err != nil || !proto.Equal(got, want) {
			t.Fatalf("%s: got %v, %v; want %v", test.name, got, err, want)
		}
	}
}

// TestFetchCursor checks one dispatch of the caller's exact handle and page. A terminal page is data, whereas
// lost and expired cursor statuses restore distinct query errors without a page or an automatic replay.
func TestFetchCursor(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name      string
		wantErr   pb.ErrorKind
		permanent bool
	}{
		{"Success: final page", 0, false},
		{"Error: lost page production", pb.ErrorKind_ERROR_KIND_CURSOR_LOST, false},
		{"Error: expired cursor lifetime", pb.ErrorKind_ERROR_KIND_CURSOR_EXPIRED, true},
	} {
		want := &pb.FetchCursorResponse{Page: 7, Eof: true, Batch: &pb.Batch{Schema: &pb.ResultSchema{}}}
		rpc := &fakeRPC{response: want}
		if test.wantErr != 0 {
			d := &pb.ErrorDetail{Category: pb.ErrorCategory_ERROR_CATEGORY_QUERY, Kind: test.wantErr, Permanent: test.permanent}
			st, err := status.New(codes.FailedPrecondition, "remote refusal").WithDetails(d)
			if err != nil {
				t.Fatal(test.name, err)
			}
			rpc.err = st.Err()
		}
		c, err := client.New(t.Context(), newConnection(t, grpc.WithUnaryInterceptor(rpc.invoke)))
		if err != nil {
			t.Fatal(test.name, err)
		}
		req := &pb.FetchCursorRequest{Handle: "opaque", Page: 7}
		got, err := c.FetchCursor(t.Context(), req)
		sent, ok := rpc.request.(*pb.FetchCursorRequest)
		if rpc.calls != 1 || rpc.method != "/iceflow.QueryService/FetchCursor" || !ok || sent.GetHandle() != "opaque" || sent.GetPage() != 7 {
			t.Fatalf("%s: unexpected fetch dispatch: %d calls to %s, request %v", test.name, rpc.calls, rpc.method, rpc.request)
		}
		if test.wantErr != 0 {
			e, ok := errors.AsType[errors.Error](err)
			if got != nil || !ok || e.Category != errors.CatQuery || e.Type != errors.Type(test.wantErr) || errors.Is(err, errors.ErrPermanent) != test.permanent {
				t.Fatalf("%s: unexpected page or cursor refusal: %v, %v", test.name, got, err)
			}
		} else if err != nil || !proto.Equal(got, want) {
			t.Fatalf("%s: got %v, %v; want %v", test.name, got, err, want)
		}
	}
}

// TestCloseCursor checks that a deadline does not acknowledge or automatically repeat a close. Explicit closes
// still reach the issuer after an acknowledgment; the client does not cache success for a handle.
func TestCloseCursor(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	rpc := &fakeRPC{response: &pb.CloseCursorResponse{}}
	c, err := client.New(ctx, newConnection(t, grpc.WithUnaryInterceptor(rpc.invoke)))
	if err != nil {
		t.Fatal(err)
	}
	lost := errors.ToStatus(ctx, errors.E(ctx, errors.CatQuery, errors.TypeCursorLost, errors.New("cursor not on this process")))
	for _, test := range []struct {
		name    string
		wantErr error
	}{
		{"Error: deadline without acknowledgment", context.DeadlineExceeded},
		{"Success: caller repeats close for the same handle", nil},
		{"Error: later close reaches a process without the cursor", lost},
	} {
		rpc.err = test.wantErr
		before := rpc.calls
		req := &pb.CloseCursorRequest{Handle: "opaque"}
		got, err := c.CloseCursor(ctx, req)
		sent, ok := rpc.request.(*pb.CloseCursorRequest)
		if rpc.calls != before+1 || rpc.method != "/iceflow.QueryService/CloseCursor" || rpc.ctx != ctx || !ok || sent.GetHandle() != "opaque" {
			t.Fatalf("%s: unexpected close dispatch: %d calls to %s, request %v", test.name, rpc.calls, rpc.method, rpc.request)
		}
		if (got == nil) != (test.wantErr != nil) || (err != nil) != (test.wantErr != nil) ||
			test.wantErr == context.DeadlineExceeded && !errors.Is(err, context.DeadlineExceeded) ||
			test.wantErr == lost && errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_CURSOR_LOST {
			t.Fatalf("%s: unexpected acknowledgment or error: %v, %v", test.name, got, err)
		}
	}
}

// TestExecuteTransaction checks that one dispatch returns the server's outcome or restores its typed refusal
// without replaying the request. A redirect and a constraint violation share a gRPC code but not a caller action.
func TestExecuteTransaction(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		outcome *pb.PublicationOutcome
		wantErr *pb.ErrorDetail
	}{
		{
			name: "Success: committed evidence is preserved",
			outcome: &pb.PublicationOutcome{
				Outcome: &pb.PublicationOutcome_Committed{Committed: &pb.Committed{SnapshotId: "snapshot", Sequence: 7}},
			},
		},
		{
			name: "Success: indeterminate evidence is not rewritten or replayed",
			outcome: &pb.PublicationOutcome{
				Outcome: &pb.PublicationOutcome_Indeterminate{Indeterminate: &pb.Indeterminate{}},
			},
		},
		{
			name: "Error: return the redirect to the caller",
			wantErr: &pb.ErrorDetail{Category: pb.ErrorCategory_ERROR_CATEGORY_TABLE, Kind: pb.ErrorKind_ERROR_KIND_WRITE_REDIRECT,
				Permanent: true, Redirect: &pb.WriteRedirect{Table: &pb.TableIdentifier{Namespace: "example", Name: "table"},
					Owner: &pb.Owner{NodeId: "other", Endpoint: "other.invalid:7443", ReplicaId: 2, Generation: "g", ProcessIncarnation: "p", Epoch: 3}}},
		},
		{
			name: "Error: return the violated constraint to the caller",
			wantErr: &pb.ErrorDetail{Category: pb.ErrorCategory_ERROR_CATEGORY_TABLE, Kind: pb.ErrorKind_ERROR_KIND_CONSTRAINT_VIOLATION,
				Permanent: true, ConstraintId: "orders_amount_positive"},
		},
	}
	for _, test := range tests {
		req := &pb.ExecuteTransactionRequest{
			Version: 1, IdempotencyKey: "original",
			WriteSet: []*pb.TableIdentifier{{Namespace: "example", Name: "table"}},
		}
		wantRequest := proto.Clone(req)
		response := &pb.ExecuteTransactionResponse{Result: &pb.ExecutionResult{
			TransactionId: "transaction", AttemptId: 2,
			State: &pb.ExecutionResult_Publication{Publication: test.outcome},
		}}
		rpc := &fakeRPC{response: response}
		if test.wantErr != nil {
			st, err := status.New(codes.FailedPrecondition, "remote refusal").WithDetails(test.wantErr)
			if err != nil {
				t.Fatal(test.name, err)
			}
			rpc.err = st.Err()
		}
		c, err := client.New(t.Context(), newConnection(t, grpc.WithUnaryInterceptor(rpc.invoke)))
		if err != nil {
			t.Fatalf("TestExecuteTransaction(%s): New: %v", test.name, err)
		}
		got, err := c.ExecuteTransaction(t.Context(), req)
		if rpc.calls != 1 || rpc.method != "/iceflow.TransactionService/ExecuteTransaction" || rpc.ctx != t.Context() {
			t.Errorf("TestExecuteTransaction(%s): dispatch changed: calls=%d method=%q", test.name, rpc.calls, rpc.method)
		}
		if diff := cmp.Diff(wantRequest, rpc.request, protocmp.Transform()); diff != "" {
			t.Errorf("TestExecuteTransaction(%s): request mismatch (-want +got):\n%s", test.name, diff)
		}
		if test.wantErr != nil {
			e, ok := errors.AsType[errors.Error](err)
			if got != nil || !ok || e.Category != errors.CatTable || e.Type != errors.Type(test.wantErr.Kind) ||
				!errors.Is(err, errors.ErrPermanent) || !proto.Equal(errors.Details(err), test.wantErr) {
				t.Errorf("%s: got response %v, error %v, detail %v; want %v", test.name, got, err, errors.Details(err), test.wantErr)
			}
			continue
		}
		if err != nil {
			t.Fatalf("TestExecuteTransaction(%s): %v", test.name, err)
		}
		if diff := cmp.Diff(response, got, protocmp.Transform()); diff != "" {
			t.Errorf("TestExecuteTransaction(%s): response mismatch (-want +got):\n%s", test.name, diff)
		}
	}
}

// TestGetTransactionResult follows an execution deadline with caller-initiated same-key lookups. A not-found status
// and a later lookup deadline must not become an abort or trigger execution. A pending receipt remains distinct
// from the later committed outcome, which survives expiry of the result rows.
func TestGetTransactionResult(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	const key = "original"
	rpc := &fakeRPC{err: context.DeadlineExceeded}
	c, err := client.New(ctx, newConnection(t, grpc.WithUnaryInterceptor(rpc.invoke)))
	if err != nil {
		t.Fatal(err)
	}
	execute := &pb.ExecuteTransactionRequest{Version: 1, IdempotencyKey: key}
	got, err := c.ExecuteTransaction(ctx, execute)
	if got != nil || !errors.Is(err, context.DeadlineExceeded) || rpc.calls != 1 ||
		rpc.method != "/iceflow.TransactionService/ExecuteTransaction" || rpc.request != execute {
		t.Fatalf("execution: got %v, %v after %d calls to %s", got, err, rpc.calls, rpc.method)
	}
	committed := &pb.GetTransactionResultResponse{Result: &pb.ExecutionResult{
		TransactionId: "transaction", AttemptId: 2, ResultExpired: true,
		State: &pb.ExecutionResult_Publication{Publication: &pb.PublicationOutcome{
			Outcome: &pb.PublicationOutcome_Committed{Committed: &pb.Committed{SnapshotId: "snapshot", Sequence: 7}},
		}},
	}}
	missing := errors.ToStatus(ctx, errors.E(ctx, errors.CatCatalog, errors.TypeNotFound, errors.New("no receipt yet")))
	pending := &pb.GetTransactionResultResponse{Result: &pb.ExecutionResult{
		TransactionId: committed.Result.TransactionId, AttemptId: committed.Result.AttemptId,
		State: &pb.ExecutionResult_Pending{Pending: &pb.Pending{}},
	}}
	tests := []struct {
		name string
		err  error
		want *pb.GetTransactionResultResponse
	}{
		{"Error: receipt is not yet visible", missing, nil},
		{"Success: known attempt is still pending", nil, pending},
		{"Error: caller loses a lookup reply while awaiting the outcome", context.DeadlineExceeded, nil},
		{"Success: committed receipt remains visible without expired rows", nil, committed},
	}
	for _, test := range tests {
		rpc.err, rpc.response = test.err, test.want
		before := rpc.calls
		req := &pb.GetTransactionResultRequest{IdempotencyKey: key, OutcomeOnly: true}
		wantReq := proto.Clone(req)
		result, err := c.GetTransactionResult(ctx, req)
		if (err != nil) != (test.err != nil) || test.err == missing && errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_NOT_FOUND ||
			test.err == context.DeadlineExceeded && !errors.Is(err, context.DeadlineExceeded) ||
			!proto.Equal(result, test.want) {
			t.Fatalf("%s: got %v, %v; want %v", test.name, result, err, test.want)
		}
		if rpc.calls != before+1 || rpc.method != "/iceflow.TransactionService/GetTransactionResult" || rpc.ctx != ctx ||
			!proto.Equal(wantReq, rpc.request.(proto.Message)) {
			t.Fatalf("%s: unexpected dispatch: %d calls, last %s %v", test.name, rpc.calls, rpc.method, rpc.request)
		}
	}
}

// fakeStream can refuse a startup step, hold a receive until cancellation, or deliver one page and a terminal result.
type fakeStream struct {
	grpc.ClientStream
	openErr, sendErr, closeErr error
	ctx                        context.Context
	method                     string
	request                    any
	response                   *pb.ExecuteQueryResponse
	end                        error
	hold                       func(context.Context) error
	next                       *fakeStream
	received                   bool
	sendClosed                 bool
}

// open captures the child context even when stream creation fails. A second open can use a separate scripted stream.
func (s *fakeStream) open(ctx context.Context, _ *grpc.StreamDesc, _ *grpc.ClientConn, m string, _ grpc.Streamer, _ ...grpc.CallOption) (grpc.ClientStream, error) {
	if s.ctx != nil && s.next != nil {
		s = s.next
	}
	s.ctx, s.method = ctx, m
	if s.openErr != nil {
		return nil, s.openErr
	}
	return s, nil
}

func (s *fakeStream) Context() context.Context { return s.ctx }

// SendMsg records the attempted send before returning the fixture's send result.
func (s *fakeStream) SendMsg(req any) error {
	s.request = req
	return s.sendErr
}

// CloseSend records the half-close attempt even when it fails.
func (s *fakeStream) CloseSend() error {
	s.sendClosed = true
	return s.closeErr
}

// RecvMsg delegates a held receive or delivers the fixture page once before reporting its terminal status.
func (s *fakeStream) RecvMsg(out any) error {
	if s.hold != nil {
		return s.hold(s.ctx)
	}
	if s.received {
		return s.end
	}
	s.received = true
	proto.Merge(out.(proto.Message), s.response)
	return nil
}

// TestQueryStreamCancel checks that either a concurrent Close or caller cancellation reaches an in-flight Recv.
// Closing one stream leaves a sibling on the same parent and connection able to receive through EOF; canceling the
// parent instead must reach both streams.
func TestQueryStreamCancel(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		parent bool
	}{
		{"Success: close interrupts the receive without canceling its caller", false},
		{"Success: caller cancellation interrupts the receive", true},
	}
	for _, test := range tests {
		watch, stop := context.WithTimeout(t.Context(), 5*time.Second)
		t.Cleanup(stop)
		parent, cancel := context.WithCancel(watch)
		t.Cleanup(cancel)
		entered := make(chan struct{})
		peer := &fakeStream{response: &pb.ExecuteQueryResponse{SnapshotId: "sibling"}, end: io.EOF}
		wire := &fakeStream{next: peer, hold: func(ctx context.Context) error {
			close(entered)
			if _, r := chans.Get(watch, ctx.Done()); r != chans.ResultClosed {
				return context.DeadlineExceeded
			}
			return ctx.Err()
		}}
		conn := newConnection(t, grpc.WithStreamInterceptor(wire.open))
		c, err := client.New(parent, conn)
		if err != nil {
			t.Fatal(test.name, err)
		}
		stream, err := c.ExecuteQuery(parent, &pb.ExecuteQueryRequest{})
		if err != nil {
			t.Fatal(test.name, err)
		}
		t.Cleanup(stream.Close)
		sibling, err := c.ExecuteQuery(parent, &pb.ExecuteQueryRequest{})
		if err != nil {
			t.Fatal(test.name, err)
		}
		t.Cleanup(sibling.Close)
		jobs := context.Pool(watch).Default().Group()
		jobs.Go(watch, func(context.Context) error {
			page, err := stream.Recv()
			if page != nil || !errors.Is(err, context.Canceled) {
				return errors.New("receive returned a page or failed to report cancellation")
			}
			return nil
		})
		_, ready := chans.Get(watch, entered)
		if test.parent {
			cancel()
		} else {
			stream.Close()
		}
		err = jobs.Wait(t.Context())
		if ready != chans.ResultClosed || err != nil || (parent.Err() != nil) != test.parent || conn.GetState() == connectivity.Shutdown {
			t.Fatalf("%s: receive start=%v, join=%v, caller=%v, connection=%v", test.name, ready, err, parent.Err(), conn.GetState())
		}
		if test.parent {
			if peer.ctx.Err() != context.Canceled {
				t.Fatalf("%s: sibling context = %v, want canceled", test.name, peer.ctx.Err())
			}
		} else {
			if peer.ctx.Err() != nil {
				t.Fatalf("%s: closing the first stream canceled its sibling: %v", test.name, peer.ctx.Err())
			}
			if page, err := sibling.Recv(); err != nil || !proto.Equal(page, peer.response) {
				t.Fatalf("%s: sibling page = %v, err = %v", test.name, page, err)
			}
			if page, err := sibling.Recv(); page != nil || err != io.EOF || peer.ctx.Err() != context.Canceled {
				t.Fatalf("%s: sibling terminal page = %v, err = %v, context = %v", test.name, page, err, peer.ctx.Err())
			}
		}
		stop()
	}
}

// TestExecuteQuery checks cleanup on startup failure, early close and terminal receive without canceling the caller
// or closing its connection. A page marked EOF must leave the stream live for the final transport status, including
// a denial. Cleanup must not mask a startup deadline or a server denial after a delivered page.
func TestExecuteQuery(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name                       string
		closeEarly                 bool
		pageEOF                    bool
		end                        error
		wantErr                    bool
		denied                     bool
		openErr, sendErr, closeErr error
	}{
		{name: "Success: EOF releases stream resources", end: io.EOF},
		{name: "Success: transport EOF after the final page releases stream resources", pageEOF: true, end: io.EOF},
		{name: "Success: early close releases stream resources", closeEarly: true},
		{name: "Error: deadline joined with EOF is not successful completion", end: errors.Join(context.DeadlineExceeded, io.EOF), wantErr: true},
		{name: "Error: server denies further pages", end: errors.ToStatus(t.Context(), errors.ErrUnauthorized(t.Context(), errors.New("denied"))),
			wantErr: true, denied: true},
		{name: "Error: final page does not mask a terminal denial", pageEOF: true,
			end: errors.ToStatus(t.Context(), errors.ErrUnauthorized(t.Context(), errors.New("denied"))), wantErr: true, denied: true},
		{name: "Error: transport refuses stream creation", openErr: context.DeadlineExceeded, wantErr: true},
		{name: "Error: transport refuses request send", sendErr: context.DeadlineExceeded, wantErr: true},
		{name: "Error: transport refuses request half-close", closeErr: context.DeadlineExceeded, wantErr: true},
	}
	for _, test := range tests {
		response := &pb.ExecuteQueryResponse{SnapshotId: "pinned", Page: &pb.FetchCursorResponse{Page: 1, Eof: test.pageEOF}}
		wire := &fakeStream{response: response, end: test.end, openErr: test.openErr, sendErr: test.sendErr, closeErr: test.closeErr}
		conn := newConnection(t, grpc.WithStreamInterceptor(wire.open))
		c, err := client.New(t.Context(), conn)
		if err != nil {
			t.Fatalf("TestExecuteQuery(%s): New: %v", test.name, err)
		}
		req := &pb.ExecuteQueryRequest{Query: &pb.OpenCursorRequest{Limits: &pb.PageLimits{Rows: 5}}}
		stream, err := c.ExecuteQuery(t.Context(), req)
		if test.openErr != nil || test.sendErr != nil || test.closeErr != nil {
			if stream != nil || !errors.Is(err, context.DeadlineExceeded) || wire.ctx == nil || wire.ctx.Err() != context.Canceled ||
				t.Context().Err() != nil || conn.GetState() == connectivity.Shutdown {
				t.Fatalf("%s: startup returned stream %v, error %v or failed to isolate cleanup", test.name, stream, err)
			}
			if (wire.request == req) != (test.openErr == nil) || wire.sendClosed != (test.closeErr != nil) || wire.received {
				t.Fatalf("%s: incorrect startup sequence: sent=%t, half-closed=%t, received=%t", test.name, wire.request == req, wire.sendClosed, wire.received)
			}
			continue
		}
		if err != nil {
			t.Fatalf("TestExecuteQuery(%s): %v", test.name, err)
		}
		t.Cleanup(stream.Close)
		if wire.method != "/iceflow.QueryService/ExecuteQuery" || wire.request != req || !wire.sendClosed {
			t.Errorf("TestExecuteQuery(%s): request dispatch changed", test.name)
		}
		got, err := stream.Recv()
		if err != nil {
			t.Fatalf("TestExecuteQuery(%s): Recv: %v", test.name, err)
		}
		if diff := cmp.Diff(response, got, protocmp.Transform()); diff != "" {
			t.Errorf("TestExecuteQuery(%s): response mismatch (-want +got):\n%s", test.name, diff)
		}
		if wire.ctx.Err() != nil {
			t.Errorf("TestExecuteQuery(%s): stream canceled before completion", test.name)
		}
		if test.closeEarly {
			stream.Close()
		} else {
			got, err = stream.Recv()
			if got != nil {
				t.Errorf("%s: terminal receive returned a page: %v", test.name, got)
			}
			switch {
			case test.denied:
				e, ok := errors.AsType[errors.Error](err)
				if !ok || e.Category != errors.CatAuthentication || e.Type != errors.TypeUnauthorized ||
					!errors.Is(err, errors.ErrPermanent) || errors.Is(err, context.Canceled) {
					t.Errorf("%s: caller cannot distinguish a permanent denial from local cancellation: %v", test.name, err)
				}
			case test.wantErr && !errors.Is(err, context.DeadlineExceeded), !test.wantErr && err != io.EOF:
				t.Errorf("%s: unexpected terminal error: %v", test.name, err)
			}
			if wire.ctx.Err() == nil {
				t.Errorf("TestExecuteQuery(%s): terminal read did not release stream", test.name)
			}
		}
		stream.Close()
		if wire.ctx.Err() == nil || t.Context().Err() != nil || conn.GetState() == connectivity.Shutdown {
			t.Errorf("TestExecuteQuery(%s): stream cleanup did not preserve caller-owned resources", test.name)
		}
	}
}
