// Package admin provides the Go client for Iceflow's separately authorized administration endpoint.
package admin

import (
	pb "github.com/element-of-surprise/iceflow/proto/admin"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"google.golang.org/grpc"
)

// Client is the client for Iceflow's administration endpoint. It is safe for concurrent use.
type Client struct {
	cluster pb.ClusterServiceClient
	access  pb.AccessAdminServiceClient
}

// New returns a Client that sends its requests over conn, a caller-owned connection to the administration endpoint.
// New neither configures nor closes conn: the caller sets its transport security, credentials and retry policy, and
// closes it once the Client is no longer used. Each Client method makes one RPC bounded by its ctx, restores any
// failure with [errors.FromStatus] and does not replay the request itself. New fails with an invalid-argument error if
// conn is nil.
func New(ctx context.Context, conn *grpc.ClientConn) (*Client, error) {
	if conn == nil {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("an administration connection is required"))
	}
	return &Client{cluster: pb.NewClusterServiceClient(conn), access: pb.NewAccessAdminServiceClient(conn)}, nil
}

// ListMembers returns the cluster's members, each with its node ID, process incarnation, replica ID, gRPC and Raft
// endpoints, placement weight, cluster generation and membership state.
func (c *Client) ListMembers(ctx context.Context, req *pb.ListMembersRequest) (*pb.ListMembersResponse, error) {
	response, err := c.cluster.ListMembers(ctx, req)
	if err != nil {
		return nil, errors.FromStatus(ctx, err)
	}
	return response, nil
}

// AddMember asks the cluster to admit the instance the request describes as a member. The change is identified by the
// request's idempotency key and bounded by its deadline; AddMember returns its execution result as received, which may
// still be pending.
func (c *Client) AddMember(ctx context.Context, req *pb.AddMemberRequest) (*pb.ChangeMemberResponse, error) {
	response, err := c.cluster.AddMember(ctx, req)
	if err != nil {
		return nil, errors.FromStatus(ctx, err)
	}
	return response, nil
}

// DrainMember asks the cluster to drain the member with the request's node ID, the step that precedes its removal. The
// change is identified by the request's idempotency key and bounded by its deadline; DrainMember returns its execution
// result as received, which may still be pending.
func (c *Client) DrainMember(ctx context.Context, req *pb.DrainMemberRequest) (*pb.ChangeMemberResponse, error) {
	response, err := c.cluster.DrainMember(ctx, req)
	if err != nil {
		return nil, errors.FromStatus(ctx, err)
	}
	return response, nil
}

// RemoveMember asks the cluster to remove the member with the request's node ID. The change is identified by the
// request's idempotency key and bounded by its deadline; RemoveMember returns its execution result as received, which
// may still be pending.
func (c *Client) RemoveMember(ctx context.Context, req *pb.RemoveMemberRequest) (*pb.ChangeMemberResponse, error) {
	response, err := c.cluster.RemoveMember(ctx, req)
	if err != nil {
		return nil, errors.FromStatus(ctx, err)
	}
	return response, nil
}

// GetGrants returns the grant set the request targets: a table's ACL, a namespace's create grants, or a table's
// restore or REFERENCES grants.
func (c *Client) GetGrants(ctx context.Context, req *pb.GetGrantsRequest) (*pb.GetGrantsResponse, error) {
	response, err := c.access.GetGrants(ctx, req)
	if err != nil {
		return nil, errors.FromStatus(ctx, err)
	}
	return response, nil
}

// ReplaceGrants replaces the complete grant set the request carries, whether a table's ACL, a namespace's create
// grants, or a table's restore or REFERENCES grants. The change is identified by the request's idempotency key and
// bounded by its deadline; ReplaceGrants returns its execution result as received, which may still be pending.
func (c *Client) ReplaceGrants(ctx context.Context, req *pb.ReplaceGrantsRequest) (*pb.ReplaceGrantsResponse, error) {
	response, err := c.access.ReplaceGrants(ctx, req)
	if err != nil {
		return nil, errors.FromStatus(ctx, err)
	}
	return response, nil
}
