package admin_test

import (
	"testing"

	"github.com/element-of-surprise/iceflow/client/admin"
	iceflow "github.com/element-of-surprise/iceflow/proto"
	pb "github.com/element-of-surprise/iceflow/proto/admin"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/google/go-cmp/cmp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/testing/protocmp"
)

// fakeRPC records unary calls and supplies a response or a transport error without contacting a server.
type fakeRPC struct {
	ctx      context.Context
	method   string
	request  any
	response proto.Message
	err      error
	calls    int
}

// invoke records the dispatch and returns the scripted error or copies the response into out.
func (f *fakeRPC) invoke(ctx context.Context, m string, in, out any, _ *grpc.ClientConn, _ grpc.UnaryInvoker, _ ...grpc.CallOption) error {
	f.ctx, f.method, f.request = ctx, m, in
	f.calls++
	if f.err != nil {
		return f.err
	}
	proto.Merge(out.(proto.Message), f.response)
	return nil
}

func newConnection(t *testing.T, rpc *fakeRPC) *grpc.ClientConn {
	t.Helper()
	conn, err := grpc.NewClient(
		"passthrough:///unused", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithUnaryInterceptor(rpc.invoke),
	)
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
		{name: "Success: administration connection serves membership requests"},
		{name: "Error: administration connection is missing", missing: true, wantErr: true},
	}
	for _, test := range tests {
		response := &pb.ListMembersResponse{Members: []*pb.Member{{NodeId: "node"}}}
		rpc := &fakeRPC{response: response}
		var conn *grpc.ClientConn
		if !test.missing {
			conn = newConnection(t, rpc)
		}
		c, err := admin.New(t.Context(), conn)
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
		req := &pb.ListMembersRequest{}
		got, err := c.ListMembers(t.Context(), req)
		if err != nil {
			t.Fatalf("TestNew(%s): ListMembers: %v", test.name, err)
		}
		if rpc.calls != 1 || rpc.method != "/iceflow.admin.ClusterService/ListMembers" || rpc.request != req {
			t.Errorf("TestNew(%s): membership dispatch changed: calls=%d method=%q", test.name, rpc.calls, rpc.method)
		}
		if diff := cmp.Diff(response, got, protocmp.Transform()); diff != "" {
			t.Errorf("TestNew(%s): response mismatch (-want +got):\n%s", test.name, diff)
		}
	}
}

// TestReplaceGrants distinguishes a pending result from an indeterminate commit error. Neither triggers a replay.
func TestReplaceGrants(t *testing.T) {
	t.Parallel()
	req := &pb.ReplaceGrantsRequest{
		Identity: &pb.ControlIdentity{IdempotencyKey: "original"},
		Grants:   &pb.GrantSet{Grants: &pb.GrantSet_NamespaceCreate{NamespaceCreate: &pb.NamespaceGrants{Namespace: "example"}}},
	}
	wantRequest := proto.Clone(req)
	response := &pb.ReplaceGrantsResponse{Result: &iceflow.ExecutionResult{
		TransactionId: "transaction", State: &iceflow.ExecutionResult_Pending{Pending: &iceflow.Pending{}},
	}}
	unknown := errors.ToStatus(t.Context(), errors.E(t.Context(), errors.CatConflict, errors.TypeIndeterminateCommit, errors.New("outcome unresolved")))
	tests := []struct {
		name    string
		wireErr error
		wantErr bool
	}{
		{"Success: pending result", nil, false},
		{"Error: unresolved publication returns no result", unknown, true},
	}
	for _, test := range tests {
		rpc := &fakeRPC{response: response, err: test.wireErr}
		c, err := admin.New(t.Context(), newConnection(t, rpc))
		if err != nil {
			t.Fatal(test.name, err)
		}
		got, err := c.ReplaceGrants(t.Context(), req)
		if rpc.calls != 1 || rpc.method != "/iceflow.admin.AccessAdminService/ReplaceGrants" || rpc.ctx != t.Context() {
			t.Errorf("%s: dispatch changed: calls=%d method=%q", test.name, rpc.calls, rpc.method)
		}
		if diff := cmp.Diff(wantRequest, rpc.request, protocmp.Transform()); diff != "" {
			t.Errorf("%s: request mismatch (-want +got):\n%s", test.name, diff)
		}
		if test.wantErr {
			e, ok := errors.AsType[errors.Error](err)
			if got != nil || !ok || e.Category != errors.CatConflict || e.Type != errors.TypeIndeterminateCommit || errors.Is(err, errors.ErrPermanent) {
				t.Errorf("%s: got %v, %v; want an indeterminate commit without a response", test.name, got, err)
			}
			continue
		}
		if err != nil {
			t.Fatal(test.name, err)
		}
		if diff := cmp.Diff(response, got, protocmp.Transform()); diff != "" {
			t.Errorf("%s: response mismatch (-want +got):\n%s", test.name, diff)
		}
	}
}
