// Package client provides the Go-facing Iceflow API over the generated protocol.
package client

import (
	"io"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"google.golang.org/grpc"
)

// Iceflow is the Go client for Iceflow's public catalog, query, transaction, access and owner services. It is safe for
// concurrent use.
//
// Each method makes one RPC bounded by its ctx and restores any failure with [errors.FromStatus], so callers branch on
// the error's category and type rather than status text. Iceflow does not replay application requests or follow owner
// redirects: retries come only from the connection's own gRPC retry policy, and a write sent to a non-owner fails
// with a redirect naming the owner, which [errors.Details] exposes for the caller to act on.
type Iceflow struct {
	catalog      pb.CatalogServiceClient
	query        pb.QueryServiceClient
	transactions pb.TransactionServiceClient
	access       pb.AccessServiceClient
	owners       pb.OwnerServiceClient
}

// New returns an Iceflow that sends its requests over conn, a caller-owned connection to the public endpoint. The
// caller configures conn's transport security, credentials and retry policy, and closes conn once the client and any
// open QueryStream are no longer used. New fails with an invalid-argument error if conn is nil.
func New(ctx context.Context, conn *grpc.ClientConn) (*Iceflow, error) {
	if conn == nil {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("a connection is required"))
	}
	return &Iceflow{
		catalog:      pb.NewCatalogServiceClient(conn),
		query:        pb.NewQueryServiceClient(conn),
		transactions: pb.NewTransactionServiceClient(conn),
		access:       pb.NewAccessServiceClient(conn),
		owners:       pb.NewOwnerServiceClient(conn),
	}, nil
}

// ListTables returns a page of readable table names and UUIDs in the request's exact namespace, in name order.
// Deployment administrators see all tables there. Page size defaults to 100 and is capped at 1000. Pass a nonempty
// next page token back for the same namespace to continue after the last name under then-current grants.
func (c *Iceflow) ListTables(ctx context.Context, req *pb.ListTablesRequest) (*pb.ListTablesResponse, error) {
	r, err := c.catalog.ListTables(ctx, req)
	if err != nil {
		return nil, errors.FromStatus(ctx, err)
	}
	return r, nil
}

// DescribeTable returns a table's stable UUID, schema, constraints and owner in the current or a named catalog
// snapshot, as the request selects.
func (c *Iceflow) DescribeTable(ctx context.Context, req *pb.DescribeTableRequest) (*pb.DescribeTableResponse, error) {
	r, err := c.catalog.DescribeTable(ctx, req)
	if err != nil {
		return nil, errors.FromStatus(ctx, err)
	}
	return r, nil
}

// InspectSnapshot returns the ID, parent ID, sequence and commit time of the current or a named catalog snapshot.
func (c *Iceflow) InspectSnapshot(ctx context.Context, req *pb.InspectSnapshotRequest) (*pb.InspectSnapshotResponse, error) {
	r, err := c.catalog.InspectSnapshot(ctx, req)
	if err != nil {
		return nil, errors.FromStatus(ctx, err)
	}
	return r, nil
}

// OpenCursor opens a forward-only, process-local read cursor over a typed query plan at a pinned catalog snapshot,
// with the requested page limits and an absolute deadline. It returns the cursor's opaque handle, issuing endpoint and
// process incarnation, snapshot ID, result schema, effective limits, expiry and first page number. The handle is bound
// to the caller's principal. Only the issuing process can serve the cursor, and Iceflow does not route by endpoint, so
// fetch and close it through a client whose connection reaches the returned endpoint.
func (c *Iceflow) OpenCursor(ctx context.Context, req *pb.OpenCursorRequest) (*pb.OpenCursorResponse, error) {
	r, err := c.query.OpenCursor(ctx, req)
	if err != nil {
		return nil, errors.FromStatus(ctx, err)
	}
	return r, nil
}

// FetchCursor returns the requested page of an open cursor, bounded by the limits fixed at open, with its page number
// and an end-of-results flag. Requesting the next page number advances the cursor; requesting the last returned page
// again retries it, such as after a lost response, without advancing. Only one fetch may be active per cursor.
func (c *Iceflow) FetchCursor(ctx context.Context, req *pb.FetchCursorRequest) (*pb.FetchCursorResponse, error) {
	r, err := c.query.FetchCursor(ctx, req)
	if err != nil {
		return nil, errors.FromStatus(ctx, err)
	}
	return r, nil
}

// CloseCursor closes an open cursor and releases its server-side resources, including the page retained for a
// retried fetch. Closing a known handle again is not an error.
func (c *Iceflow) CloseCursor(ctx context.Context, req *pb.CloseCursorRequest) (*pb.CloseCursorResponse, error) {
	r, err := c.query.CloseCursor(ctx, req)
	if err != nil {
		return nil, errors.FromStatus(ctx, err)
	}
	return r, nil
}

// ExecuteQuery runs the request's query in one server-streaming RPC and returns a [QueryStream] of its bounded pages.
// Unlike a cursor, the stream has no handle and cannot be resumed after it ends or fails. Its context derives from
// ctx, so canceling ctx also cancels the stream. A failure to start the stream is returned here; later failures are
// returned by [QueryStream.Recv]. A caller that stops before Recv returns io.EOF or another error must call
// [QueryStream.Close].
func (c *Iceflow) ExecuteQuery(ctx context.Context, req *pb.ExecuteQueryRequest) (*QueryStream, error) {
	ctx, cancel := context.WithCancel(ctx)
	s, err := c.query.ExecuteQuery(ctx, req)
	if err != nil {
		cancel()
		return nil, errors.FromStatus(ctx, err)
	}
	return &QueryStream{stream: s, cancel: cancel}, nil
}

// ExecuteTransaction executes the request's ordered, typed operations as one atomic transaction identified by its
// idempotency key, within its declared read and write sets and absolute deadline. It returns the bounded execution
// result as received: pending, read-complete, or a committed, definitively uncommitted, conflicted or indeterminate
// publication outcome. Iceflow does not replay the request itself; look up a pending or indeterminate result, or the
// outcome of a call whose response was lost, with [Iceflow.GetTransactionResult] and the same idempotency key.
func (c *Iceflow) ExecuteTransaction(ctx context.Context, req *pb.ExecuteTransactionRequest) (*pb.ExecuteTransactionResponse, error) {
	r, err := c.transactions.ExecuteTransaction(ctx, req)
	if err != nil {
		return nil, errors.FromStatus(ctx, err)
	}
	return r, nil
}

// GetTransactionResult looks up the execution result recorded for an earlier ExecuteTransaction by its idempotency
// key. It never starts execution. A not-found error does not prove that a delayed request with that key cannot still
// be admitted. Set outcome_only to request only the durable state and no rows.
func (c *Iceflow) GetTransactionResult(ctx context.Context, req *pb.GetTransactionResultRequest) (*pb.GetTransactionResultResponse, error) {
	r, err := c.transactions.GetTransactionResult(ctx, req)
	if err != nil {
		return nil, errors.FromStatus(ctx, err)
	}
	return r, nil
}

// InspectAccess reports the authenticated caller's principal and its own effective access: its permission on the
// requested table and its restore and REFERENCES capabilities there, whether it may create tables in the requested
// namespace, and whether it is a cluster administrator.
func (c *Iceflow) InspectAccess(ctx context.Context, req *pb.InspectAccessRequest) (*pb.InspectAccessResponse, error) {
	r, err := c.access.InspectAccess(ctx, req)
	if err != nil {
		return nil, errors.FromStatus(ctx, err)
	}
	return r, nil
}

// ResolveOwner returns a table's current write owner: its node, process incarnation, replica, endpoint, generation
// and ownership epoch. The owner is a routing hint, not an authority token.
func (c *Iceflow) ResolveOwner(ctx context.Context, req *pb.ResolveOwnerRequest) (*pb.ResolveOwnerResponse, error) {
	r, err := c.owners.ResolveOwner(ctx, req)
	if err != nil {
		return nil, errors.FromStatus(ctx, err)
	}
	return r, nil
}

// QueryStream receives the responses of one query started by [Iceflow.ExecuteQuery]. Recv releases the stream when it
// returns io.EOF or another error; a caller that stops receiving before then must call Close. Only one goroutine may
// call Recv at a time, but Close may run concurrently with Recv.
type QueryStream struct {
	stream pb.QueryService_ExecuteQueryClient
	cancel context.CancelFunc
}

// Recv returns the next response, which holds the query's pinned snapshot ID and one bounded page of results. It
// returns [io.EOF] only for the transport's exact EOF and restores any other failure with [errors.FromStatus]. Either
// error releases the stream, so Close is then unnecessary but harmless. A page marked EOF is still a response;
// receive again for the final transport status, which may be a failure.
func (s *QueryStream) Recv() (*pb.ExecuteQueryResponse, error) {
	r, err := s.stream.Recv()
	if err == nil {
		return r, nil
	}
	s.Close()
	if err == io.EOF {
		return nil, io.EOF
	}
	return nil, errors.FromStatus(s.stream.Context(), err)
}

// Close cancels the stream, ending the query RPC, without closing the caller-owned connection. It is safe to call
// more than once, after Recv returns an error, and concurrently with Recv.
func (s *QueryStream) Close() { s.cancel() }
