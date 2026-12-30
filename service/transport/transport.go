// Package transport authenticates every RPC and adapts typed wire messages to the application.
package transport

import (
	"crypto/tls"
	"net"
	"strings"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/admin"
	"github.com/element-of-surprise/iceflow/service"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/cluster"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/required"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
	"github.com/gostdlib/base/values/sizes"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/stats/opentelemetry"
)

// maxCredential bounds a call's authorization value, its scheme, separator and token together. Each provider bounds
// the tokens it claims more tightly.
const maxCredential = 32 * sizes.KiB

// NewArgs are the arguments to New.
type NewArgs struct {
	// Application serves authenticated calls. It is required.
	Application *service.Application
	// Authenticator establishes the principal of every call from the credential it presents. It is required.
	Authenticator auth.Authenticator
	// PublicEndpoint is the nonempty address of the public services.
	PublicEndpoint string
	// AdminEndpoint is the nonempty address of the administration services.
	AdminEndpoint string
	// TLS is both listeners' server TLS configuration. It is required. Each endpoint uses its own shallow copy, made by
	// New, so the certificates, pools and callbacks it refers to stay shared with the caller, who must not modify them,
	// or TLS itself, while the Server is in use.
	TLS *tls.Config
}

// validate checks required dependencies and addresses before constructing either gRPC server.
func (a NewArgs) validate() error {
	switch {
	case a.Application == nil:
		return errors.New("Application is required")
	case required.Missing(a.Authenticator):
		return errors.New("Authenticator is required")
	case a.PublicEndpoint == "" || a.AdminEndpoint == "":
		return errors.New("PublicEndpoint and AdminEndpoint are required")
	case a.TLS == nil:
		return errors.New("TLS is required")
	}
	return nil
}

// Server serves the public services on one gRPC server and the administration services on another. Both
// authenticate every call before its handler runs: the handler sees the principal the call's one authorization value
// proves, bound by auth.WithPrincipal, and a call that proves none never reaches it. Before authenticating, both refuse
// every call that enters once admission has closed.
//
// Serve binds and serves both endpoints once, StopAdmission closes admission, and Close cancels and joins all the
// Server's work and closes its listeners. A Server must be closed once Serve has been called, whatever Serve returned.
// Its methods are safe for concurrent use. A Server must not be copied. The lifecycle methods of a Server that New did
// not return, such as a zero Server, return a permanent InvalidArgument error.
type Server struct {
	pb.UnimplementedCatalogServiceServer
	pb.UnimplementedQueryServiceServer
	pb.UnimplementedTransactionServiceServer
	pb.UnimplementedAccessServiceServer
	pb.UnimplementedOwnerServiceServer
	admin.UnimplementedClusterServiceServer
	admin.UnimplementedAccessAdminServiceServer
	args   NewArgs
	public *grpc.Server
	admin  *grpc.Server
	// listen binds an endpoint's address. New sets it to a net.ListenConfig's Listen; only package tests replace it,
	// before Serve.
	listen func(ctx context.Context, network, address string) (net.Listener, error)
	// life is the state of Serve, StopAdmission and Close, and the entry gate unary and stream check.
	life lifecycle
}

// New returns a Server of args with every service registered. It binds nothing and starts no work: Serve does. Each
// gRPC server's Stop waits for its handlers to return. Missing arguments are a permanent InvalidArgument error.
// Both endpoints use ctx's meter provider for gRPC call counts, duration and compressed message sizes.
// Only registered methods have individual labels. No credential, object name or request body is a metric label.
func New(ctx context.Context, args NewArgs) (*Server, error) {
	if err := args.validate(); err != nil {
		return nil, errors.ErrInvalidArgument(ctx, err)
	}
	s := &Server{args: args, listen: (&net.ListenConfig{}).Listen}
	s.life.bound = make(chan struct{})
	metrics := opentelemetry.ServerOption(opentelemetry.Options{MetricsOptions: opentelemetry.MetricsOptions{
		MeterProvider: context.MeterProvider(ctx), Metrics: stats.NewMetricSet(opentelemetry.ServerCallStartedMetricName,
			opentelemetry.ServerCallDurationMetricName, opentelemetry.ServerCallSentCompressedTotalMessageSizeMetricName,
			opentelemetry.ServerCallRcvdCompressedTotalMessageSizeMetricName),
	}})
	s.public = grpc.NewServer(
		grpc.Creds(credentials.NewTLS(args.TLS)), grpc.UnaryInterceptor(s.unary), grpc.StreamInterceptor(s.stream),
		grpc.WaitForHandlers(true), metrics,
	)
	s.admin = grpc.NewServer(
		grpc.Creds(credentials.NewTLS(args.TLS)), grpc.UnaryInterceptor(s.unary), grpc.StreamInterceptor(s.stream),
		grpc.WaitForHandlers(true), metrics,
	)
	pb.RegisterCatalogServiceServer(s.public, s)
	pb.RegisterQueryServiceServer(s.public, s)
	pb.RegisterTransactionServiceServer(s.public, s)
	pb.RegisterAccessServiceServer(s.public, s)
	pb.RegisterOwnerServiceServer(s.public, s)
	admin.RegisterClusterServiceServer(s.admin, s)
	admin.RegisterAccessAdminServiceServer(s.admin, s)
	return s, nil
}

// unary admits a unary call, then authenticates it and runs handler with the principal bound to its context. Once
// admission has closed, it refuses the call with the status of a retryable CatResource/TypeTemporaryUnavailable error,
// without authenticating it. A call admitted earlier continues even if admission closes during its authentication.
func (s *Server) unary(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	ctx = context.Attach(ctx)
	if s.life.refusing.Load() {
		return nil, errors.ToStatus(ctx, refused(ctx))
	}
	ctx, err := s.authenticate(ctx)
	if err != nil {
		return nil, errors.ToStatus(ctx, err)
	}
	return handler(ctx, req)
}

// stream admits a streaming call, then authenticates it and runs handler on a stream whose context binds the
// principal. Once admission has closed, it refuses the call as unary does, without authenticating it. A call admitted
// earlier continues even if admission closes during its authentication.
func (s *Server) stream(srv any, stream grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	ctx := context.Attach(stream.Context())
	if s.life.refusing.Load() {
		return errors.ToStatus(ctx, refused(ctx))
	}
	ctx, err := s.authenticate(ctx)
	if err != nil {
		return errors.ToStatus(ctx, err)
	}
	return handler(srv, &authenticatedStream{ServerStream: stream, ctx: ctx})
}

// authenticate returns ctx bound to the principal that the call's credential proves. The authenticator's errors are
// returned unchanged; a principal it returns that is not valid is a permanent TypeUnauthenticated error.
func (s *Server) authenticate(ctx context.Context) (context.Context, error) {
	c, err := credential(ctx)
	if err != nil {
		return ctx, err
	}
	principal, err := s.args.Authenticator.Authenticate(ctx, c)
	if err != nil {
		return ctx, err
	}
	if principal.Validate(ctx) != nil {
		return ctx, errors.ErrUnauthenticated(ctx, errors.New("the authenticator returned a malformed principal"))
	}
	return auth.WithPrincipal(ctx, principal), nil
}

type authenticatedStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s *authenticatedStream) Context() context.Context { return s.ctx }

// credential returns the credential of the call ctx belongs to: its one authorization metadata value, a scheme and a
// token separated by one space, both of visible ASCII characters only, at most maxCredential bytes in all. The scheme
// is not interpreted here; the authenticator routes it. An absent, repeated, oversized or malformed value is a
// permanent TypeUnauthenticated error that does not include it.
func credential(ctx context.Context) (auth.Credential, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	values := md.Get("authorization")
	switch {
	case len(values) != 1:
		return auth.Credential{}, errors.ErrUnauthenticated(ctx, errors.New("the call does not have exactly one authorization value"))
	case len(values[0]) > maxCredential:
		return auth.Credential{}, errors.ErrUnauthenticated(ctx, errors.New("the authorization value is too long"))
	}
	scheme, token, _ := strings.Cut(values[0], " ")
	if !visible(scheme) || !visible(token) {
		return auth.Credential{}, errors.ErrUnauthenticated(ctx, errors.New("the authorization value is not a scheme and token separated by one space"))
	}
	return auth.Credential{Scheme: scheme, Token: token}, nil
}

// visible reports whether s is nonempty and only of visible ASCII characters, so it has no space or control character.
func visible(s string) bool {
	if s == "" {
		return false
	}
	for i := range len(s) {
		if s[i] <= ' ' || s[i] > '~' {
			return false
		}
	}
	return true
}

func (s *Server) ListTables(ctx context.Context, req *pb.ListTablesRequest) (*pb.ListTablesResponse, error) {
	response, err := s.args.Application.ListTables(ctx, req)
	return response, errors.ToStatus(ctx, err)
}

// DescribeTable forwards the call's credential explicitly for protected metadata admission.
func (s *Server) DescribeTable(ctx context.Context, req *pb.DescribeTableRequest) (*pb.DescribeTableResponse, error) {
	c, err := credential(ctx)
	if err != nil {
		return nil, errors.ToStatus(ctx, err)
	}
	response, err := s.args.Application.DescribeTable(ctx, c, req)
	return response, errors.ToStatus(ctx, err)
}
func (s *Server) InspectSnapshot(ctx context.Context, req *pb.InspectSnapshotRequest) (*pb.InspectSnapshotResponse, error) {
	response, err := s.args.Application.InspectSnapshot(ctx, req)
	return response, errors.ToStatus(ctx, err)
}
func (s *Server) OpenCursor(ctx context.Context, req *pb.OpenCursorRequest) (*pb.OpenCursorResponse, error) {
	response, err := s.args.Application.OpenCursor(ctx, req)
	return response, errors.ToStatus(ctx, err)
}
func (s *Server) FetchCursor(ctx context.Context, req *pb.FetchCursorRequest) (*pb.FetchCursorResponse, error) {
	response, err := s.args.Application.FetchCursor(ctx, req)
	return response, errors.ToStatus(ctx, err)
}
func (s *Server) CloseCursor(ctx context.Context, req *pb.CloseCursorRequest) (*pb.CloseCursorResponse, error) {
	err := s.args.Application.CloseCursor(ctx, req)
	if err != nil {
		return nil, errors.ToStatus(ctx, err)
	}
	return &pb.CloseCursorResponse{}, nil
}

// ExecuteQuery passes the credential of this stream alongside the interceptor's proven principal.
func (s *Server) ExecuteQuery(req *pb.ExecuteQueryRequest, stream pb.QueryService_ExecuteQueryServer) error {
	ctx := stream.Context()
	cred, err := credential(ctx)
	if err != nil {
		return errors.ToStatus(ctx, err)
	}
	return errors.ToStatus(ctx, s.args.Application.ExecuteQuery(ctx, cred, req, stream.Send))
}

// ExecuteTransaction passes the call's credential alongside the interceptor's proven principal to the application.
// A terminal receipt must match the request's mode. Available results must match its number of projections.
func (s *Server) ExecuteTransaction(ctx context.Context, req *pb.ExecuteTransactionRequest) (*pb.ExecuteTransactionResponse, error) {
	c, err := credential(ctx)
	if err != nil {
		return nil, errors.ToStatus(ctx, err)
	}
	mode := model.ModeReadOnly
	if len(req.GetWriteSet()) != 0 {
		mode = model.ModePublication
	}
	projections := len(req.GetResults())
	result, err := s.args.Application.ExecuteTransaction(ctx, c, req)
	wire, err := commandReceipt(ctx, mode, projections, result, err)
	if err != nil {
		return nil, errors.ToStatus(ctx, err)
	}
	return &pb.ExecuteTransactionResponse{Result: wire}, nil
}

// GetTransactionResult returns the result of a transaction to the caller, whom the application authenticates afresh
// from the credential of this call. An outcome-only call never sends result batches.
func (s *Server) GetTransactionResult(ctx context.Context, req *pb.GetTransactionResultRequest) (*pb.GetTransactionResultResponse, error) {
	c, err := credential(ctx)
	if err != nil {
		return nil, errors.ToStatus(ctx, err)
	}
	lookup := s.args.Application.GetTransactionResult
	if req.GetOutcomeOnly() {
		lookup = s.args.Application.GetTransactionOutcome
	}
	result, err := lookup(ctx, c, req.GetIdempotencyKey())
	wire, err := checkedReceipt(ctx, req.GetOutcomeOnly(), result, err)
	if err != nil {
		return nil, errors.ToStatus(ctx, err)
	}
	return &pb.GetTransactionResultResponse{Result: wire}, nil
}
func (s *Server) InspectAccess(ctx context.Context, req *pb.InspectAccessRequest) (*pb.InspectAccessResponse, error) {
	response, err := s.args.Application.InspectAccess(ctx, req)
	return response, errors.ToStatus(ctx, err)
}

// ResolveOwner returns the application's published routing hint or its classified RPC error.
func (s *Server) ResolveOwner(ctx context.Context, req *pb.ResolveOwnerRequest) (*pb.ResolveOwnerResponse, error) {
	table := req.GetTable()
	value, err := s.args.Application.ResolveOwner(ctx, model.NewTableName(table.GetNamespace(), table.GetName()))
	if err != nil {
		return nil, errors.ToStatus(ctx, err)
	}
	return &pb.ResolveOwnerResponse{Owner: value.Wire()}, nil
}

// ListMembers returns the application's administrative membership observation in its original order.
// It neither contacts Raft nor infers authority or liveness from a reported state.
func (s *Server) ListMembers(ctx context.Context, req *admin.ListMembersRequest) (*admin.ListMembersResponse, error) {
	values, err := s.args.Application.ListMembers(ctx)
	if err != nil {
		return nil, errors.ToStatus(ctx, err)
	}
	return &admin.ListMembersResponse{Members: members(values)}, nil
}

// AddMember returns a row-free pending receipt or publication outcome for the requested membership change.
func (s *Server) AddMember(ctx context.Context, req *admin.AddMemberRequest) (*admin.ChangeMemberResponse, error) {
	result, err := s.args.Application.AddMember(ctx, req)
	wire, err := commandReceipt(ctx, model.ModePublication, 0, result, err)
	if err != nil {
		return nil, errors.ToStatus(ctx, err)
	}
	return &admin.ChangeMemberResponse{Result: wire}, nil
}

// DrainMember returns a row-free pending receipt or publication outcome for the requested drain.
func (s *Server) DrainMember(ctx context.Context, req *admin.DrainMemberRequest) (*admin.ChangeMemberResponse, error) {
	result, err := s.args.Application.DrainMember(ctx, req)
	wire, err := commandReceipt(ctx, model.ModePublication, 0, result, err)
	if err != nil {
		return nil, errors.ToStatus(ctx, err)
	}
	return &admin.ChangeMemberResponse{Result: wire}, nil
}

// RemoveMember returns a row-free pending receipt or publication outcome for the requested removal.
func (s *Server) RemoveMember(ctx context.Context, req *admin.RemoveMemberRequest) (*admin.ChangeMemberResponse, error) {
	result, err := s.args.Application.RemoveMember(ctx, req)
	wire, err := commandReceipt(ctx, model.ModePublication, 0, result, err)
	if err != nil {
		return nil, errors.ToStatus(ctx, err)
	}
	return &admin.ChangeMemberResponse{Result: wire}, nil
}
func (s *Server) GetGrants(ctx context.Context, req *admin.GetGrantsRequest) (*admin.GetGrantsResponse, error) {
	result, err := s.args.Application.GetGrants(ctx, req.GetTarget())
	if err != nil {
		return nil, errors.ToStatus(ctx, err)
	}
	return &admin.GetGrantsResponse{Grants: result}, nil
}

// ReplaceGrants forwards the call credential for exact authenticated replay, not for granting new access.
// A successful reply must be pending or describe a publication and never carries result batches.
func (s *Server) ReplaceGrants(ctx context.Context, req *admin.ReplaceGrantsRequest) (*admin.ReplaceGrantsResponse, error) {
	c, err := credential(ctx)
	if err != nil {
		return nil, errors.ToStatus(ctx, err)
	}
	result, err := s.args.Application.ReplaceGrants(ctx, c, req)
	wire, err := commandReceipt(ctx, model.ModePublication, 0, result, err)
	if err != nil {
		return nil, errors.ToStatus(ctx, err)
	}
	return &admin.ReplaceGrantsResponse{Result: wire}, nil
}

// members copies the observed membership into caller-owned wire messages. Table-specific epochs are not member fields.
func members(values immutable.Slice[cluster.Member]) []*admin.Member {
	out := make([]*admin.Member, 0, values.Len())
	for _, v := range values.All() {
		o := v.Owner
		out = append(out, &admin.Member{NodeId: string(o.Node), ProcessIncarnation: o.Incarnation, ReplicaId: o.ReplicaID,
			Endpoint: o.Endpoint, RaftEndpoint: v.RaftEndpoint, Weight: v.Weight, Generation: o.Generation.String(), State: v.State})
	}
	return out
}
