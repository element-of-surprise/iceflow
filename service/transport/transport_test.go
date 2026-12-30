package transport

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"math/big"
	"net"
	"slices"
	"strings"
	"testing"
	"time"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/admin"
	"github.com/element-of-surprise/iceflow/service"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/cluster"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/values/chans"
	"github.com/gostdlib/base/values/immutable"
	"github.com/gostdlib/base/values/sizes"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

const (
	tenant  = "72f988bf-86f1-41af-91ab-2d7cd011db47"
	subject = "0f1e2d3c-4b5a-4968-8776-a5b4c3d2e1f0"
	host    = "iceflow.test"

	probeUnaryMethod  = "/iceflow.test.Probe/Unary"
	probeStreamMethod = "/iceflow.test.Probe/Stream"
)

var (
	principal = model.Principal{Provider: "entra", TenantID: tenant, SubjectID: subject}
	custom    = model.Principal{Provider: "custom", TenantID: "tenant", SubjectID: "subject"}
)

// TestMembers checks that administrative observations preserve identities, endpoint spellings and source order,
// and that modifying one response cannot alter a later conversion.
func TestMembers(t *testing.T) {
	t.Parallel()
	gen, err := model.ParseGenerationID(t.Context(), "00000000-0000-4000-8000-000000000003")
	if err != nil {
		t.Fatal(err)
	}
	v := cluster.Member{Owner: model.Owner{Node: "b", Incarnation: "00000000-0000-4000-8000-000000000004",
		ReplicaID: 8, Endpoint: "[2001:db8::B]:443", Generation: gen}, RaftEndpoint: "[2001:db8::B]:8443",
		Weight: 3, State: admin.MemberState_MEMBER_STATE_DRAINING}
	w := v
	w.Owner.Node, w.Owner.ReplicaID, w.State = "a", 9, admin.MemberState_MEMBER_STATE_JOINING
	values := immutable.NewSlice([]cluster.Member{v, w})
	got := members(values)
	want := &admin.Member{NodeId: "b", ProcessIncarnation: v.Owner.Incarnation, ReplicaId: 8,
		Endpoint: v.Owner.Endpoint, RaftEndpoint: v.RaftEndpoint, Weight: 3, Generation: gen.String(), State: v.State}
	if len(got) != 2 || !got[0].EqualVT(want) || got[1].NodeId != "a" || got[1].ReplicaId != 9 || got[1].State != w.State {
		t.Fatalf("unexpected member observations: %v", got)
	}
	got[0].NodeId = "changed"
	if !members(values)[0].EqualVT(want) {
		t.Fatal("wire response modified the source observation")
	}
}

// provider is an auth.Provider that claims the credentials of its schemes and proves principal for the token "ok". It
// rejects "reject" and is unavailable for "unavailable". For "block" it waits for the call to end and returns its
// error. It records every credential it authenticates.
type provider struct {
	name      string
	schemes   []string
	principal model.Principal
	entered   chan struct{}

	mu  sync.Mutex
	got []auth.Credential
}

func (p *provider) Name() string { return p.name }

func (p *provider) CanHandle(c auth.Credential) bool {
	for _, s := range p.schemes {
		if c.Scheme == s {
			return true
		}
	}
	return false
}

func (p *provider) Authenticate(ctx context.Context, c auth.Credential) (model.Principal, error) {
	p.mu.Lock()
	p.got = append(p.got, c)
	p.mu.Unlock()
	switch c.Token {
	case "ok":
		return p.principal, nil
	case "unavailable":
		return model.Principal{}, errors.E(ctx, errors.CatResource, errors.TypeTemporaryUnavailable, errors.New("keys are unavailable"))
	case "block":
		p.entered <- struct{}{}
		<-ctx.Done()
		return model.Principal{}, errors.E(ctx, errors.CatRequest, errors.TypeCanceled, ctx.Err())
	}
	return model.Principal{}, errors.ErrUnauthenticated(ctx, errors.New("rejected"))
}

func (p *provider) credentials() []auth.Credential {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]auth.Credential(nil), p.got...)
}

// authenticator records the credential of each call, then answers it through next, or with principal and err when
// next is nil.
type authenticator struct {
	next      auth.Authenticator
	principal model.Principal
	err       error

	mu    sync.Mutex
	calls []auth.Credential
}

func (a *authenticator) Authenticate(ctx context.Context, c auth.Credential) (model.Principal, error) {
	a.mu.Lock()
	a.calls = append(a.calls, c)
	a.mu.Unlock()
	if a.next != nil {
		return a.next.Authenticate(ctx, c)
	}
	return a.principal, a.err
}

func (a *authenticator) recorded() []auth.Credential {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]auth.Credential(nil), a.calls...)
}

// handled is what a probe handler saw: the bound principal and the credential extracted afresh from the request.
type handled struct {
	principal  model.Principal
	credential auth.Credential
}

// probe is a test gRPC service registered beside the real ones, so the real interceptors run before its handlers.
type probe struct {
	mu sync.Mutex
	// entries counts every invocation of a probe handler, including one that fails before it records what it saw.
	entries int
	seen    []handled
}

// enter counts an invocation of a probe handler. Each handler calls it first, before it reads its request,
// principal or credential.
func (p *probe) enter() {
	p.mu.Lock()
	p.entries++
	p.mu.Unlock()
}

// entered returns how many times a probe handler has been invoked.
func (p *probe) entered() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.entries
}

func (p *probe) record(ctx context.Context) error {
	got, err := auth.Principal(ctx)
	if err != nil {
		return errors.ToStatus(ctx, err)
	}
	c, err := credential(ctx)
	if err != nil {
		return errors.ToStatus(ctx, err)
	}
	p.mu.Lock()
	p.seen = append(p.seen, handled{principal: got, credential: c})
	p.mu.Unlock()
	return nil
}

func (p *probe) handled() []handled {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]handled(nil), p.seen...)
}

var probeDesc = grpc.ServiceDesc{
	ServiceName: "iceflow.test.Probe",
	HandlerType: (*any)(nil),
	Methods: []grpc.MethodDesc{{
		MethodName: "Unary",
		Handler: func(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
			in := &pb.ListTablesRequest{}
			if err := dec(in); err != nil {
				return nil, err
			}
			handler := func(ctx context.Context, _ any) (any, error) {
				srv.(*probe).enter()
				if err := srv.(*probe).record(ctx); err != nil {
					return nil, err
				}
				return &pb.ListTablesResponse{}, nil
			}
			return interceptor(ctx, in, &grpc.UnaryServerInfo{Server: srv, FullMethod: probeUnaryMethod}, handler)
		},
	}},
	Streams: []grpc.StreamDesc{{
		StreamName:    "Stream",
		ServerStreams: true,
		Handler: func(srv any, stream grpc.ServerStream) error {
			srv.(*probe).enter()
			if err := stream.RecvMsg(&pb.ListTablesRequest{}); err != nil {
				return err
			}
			if err := srv.(*probe).record(stream.Context()); err != nil {
				return err
			}
			return stream.SendMsg(&pb.ListTablesResponse{})
		},
	}},
}

// tlsConfigs returns a server configuration with a fresh self-signed certificate for host and a client configuration
// that trusts only it.
func tlsConfigs(t *testing.T) (server, client *tls.Config) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: host}, DNSNames: []string{host},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("CreateCertificate: %v", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("ParseCertificate: %v", err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(cert)
	server = &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}, MinVersion: tls.VersionTLS13}
	return server, &tls.Config{RootCAs: roots, ServerName: host, MinVersion: tls.VersionTLS13}
}

// env is a Server built by New, serving both its listeners over in-memory TLS connections with the probe registered
// on each.
type env struct {
	server        *Server
	public, admin *grpc.ClientConn
	auth          *authenticator
	probe         *probe
}

// newEnv serves a Server whose authenticator records each call and routes it to providers.
func newEnv(t *testing.T, providers ...auth.Provider) *env {
	t.Helper()
	return newEnvContext(t.Context(), t, providers...)
}

// newEnvContext builds both endpoint servers using ctx's infrastructure providers.
func newEnvContext(ctx context.Context, t *testing.T, providers ...auth.Provider) *env {
	t.Helper()
	router, err := auth.New(ctx, immutable.NewSlice(providers))
	if err != nil {
		t.Fatalf("auth.New: %v", err)
	}
	e := &env{auth: &authenticator{next: router}, probe: &probe{}}
	serverTLS, clientTLS := tlsConfigs(t)
	e.server, err = New(ctx, NewArgs{
		Application: &service.Application{}, Authenticator: e.auth, PublicEndpoint: "localhost:7443",
		AdminEndpoint: "localhost:7444", TLS: serverTLS,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ts := newTasks(t)
	dial := func(s *grpc.Server) *grpc.ClientConn {
		s.RegisterService(&probeDesc, e.probe)
		lis := bufconn.Listen(sizes.MiB)
		ts.run(t, func() error { return serveUntilStopped(s, lis) })
		conn, err := grpc.NewClient("passthrough:///"+host,
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
			grpc.WithTransportCredentials(credentials.NewTLS(clientTLS)),
		)
		if err != nil {
			t.Fatalf("grpc.NewClient: %v", err)
		}
		return conn
	}
	e.public, e.admin = dial(e.server.public), dial(e.server.admin)
	t.Cleanup(func() {
		e.public.Close()
		e.admin.Close()
		ts.run(t, func() error { e.server.public.Stop(); return nil })
		ts.run(t, func() error { e.server.admin.Stop(); return nil })
		ts.join(t, "Serve")
	})
	return e
}

// serveUntilStopped serves lis on s until s stops. The pool may start the Serve task only after the test's cleanup
// has stopped s, when Serve returns grpc.ErrServerStopped at once: that is a clean stop too. Any other error is
// returned.
func serveUntilStopped(s *grpc.Server, lis net.Listener) error {
	if err := s.Serve(lis); !errors.Is(err, grpc.ErrServerStopped) {
		return err
	}
	return nil
}

// tasks runs functions on a group, and joins the group only once each has returned: Group.Wait cannot be bounded.
type tasks struct {
	g    sync.Group
	done []chan struct{}
}

func newTasks(t *testing.T) *tasks {
	return &tasks{g: context.Pool(t.Context()).Group()}
}

// run runs f, even once the test has ended, and returns a channel closed when f returns.
func (ts *tasks) run(t *testing.T, f func() error) chan struct{} {
	done := make(chan struct{})
	ts.done = append(ts.done, done)
	ts.g.Go(context.WithoutCancel(t.Context()), func(context.Context) error {
		defer close(done)
		return f()
	})
	return done
}

// join waits up to 10 seconds for every function run to return, then joins the group and reports its error as what's.
// If one does not return in time, it fails the test and leaves the group unjoined.
func (ts *tasks) join(t *testing.T, what string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, done := range ts.done {
		if _, r := chans.Get(ctx, done); r != chans.ResultClosed {
			t.Errorf("%s did not return; not joining it", what)
			return
		}
	}
	if err := ts.g.Wait(context.Background()); err != nil {
		t.Errorf("%s: %v", what, err)
	}
}

// await waits up to 10 seconds for a value from ch or its close, failing the test with msg if neither comes.
func await[T any](t *testing.T, ch <-chan T, msg string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if _, r := chans.Get(ctx, ch); r == chans.ResultCtxDone {
		t.Fatal(msg)
	}
}

// providers returns the entra provider, which claims Bearer, and the custom provider, which claims a scheme no
// standard names. Both claim the Shared scheme.
func providers() (*provider, *provider) {
	return &provider{name: "entra", schemes: []string{"Bearer", "Shared"}, principal: principal, entered: make(chan struct{}, 1)},
		&provider{name: "custom", schemes: []string{"Custom", "Shared"}, principal: custom, entered: make(chan struct{}, 1)}
}

// invoke calls method on conn with the authorization values, through a unary call or a server stream.
func invoke(ctx context.Context, conn *grpc.ClientConn, method string, authorization []string) error {
	for _, v := range authorization {
		ctx = metadata.AppendToOutgoingContext(ctx, "authorization", v)
	}
	if method == probeUnaryMethod {
		return conn.Invoke(ctx, method, &pb.ListTablesRequest{}, &pb.ListTablesResponse{})
	}
	stream, err := conn.NewStream(ctx, &grpc.StreamDesc{ServerStreams: true}, method)
	if err != nil {
		return err
	}
	if err := stream.SendMsg(&pb.ListTablesRequest{}); err != nil {
		return err
	}
	if err := stream.CloseSend(); err != nil {
		return err
	}
	return stream.RecvMsg(&pb.ListTablesResponse{})
}

// permanent reports whether a client restoring err from the wire sees it as permanent.
func permanent(err error) bool {
	return errors.Is(errors.FromStatus(context.Background(), err), errors.ErrPermanent)
}

func TestAuthentication(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		admin         bool
		authorization []string
		// wantAuthenticated is the credential the authenticator receives, if it is called.
		wantAuthenticated *auth.Credential
		wantEntra         int
		wantCustom        int
		wantPrincipal     model.Principal
		wantCode          codes.Code
		wantPermanent     bool
		wantErr           bool
	}{
		{
			name: "Success: a bearer credential", authorization: []string{"Bearer ok"},
			wantAuthenticated: &auth.Credential{Scheme: "Bearer", Token: "ok"}, wantEntra: 1, wantPrincipal: principal,
		},
		{
			name: "Success: a scheme only another provider claims", authorization: []string{"Custom ok"},
			wantAuthenticated: &auth.Credential{Scheme: "Custom", Token: "ok"}, wantCustom: 1, wantPrincipal: custom,
		},
		{
			name: "Success: the administration listener", admin: true, authorization: []string{"Bearer ok"},
			wantAuthenticated: &auth.Credential{Scheme: "Bearer", Token: "ok"}, wantEntra: 1, wantPrincipal: principal,
		},
		{name: "Error: no authorization value", wantCode: codes.Unauthenticated, wantPermanent: true, wantErr: true},
		{
			name: "Error: no authorization value on the administration listener", admin: true,
			wantCode: codes.Unauthenticated, wantPermanent: true, wantErr: true,
		},
		{
			name: "Error: two authorization values", authorization: []string{"Bearer ok", "Bearer ok"},
			wantCode: codes.Unauthenticated, wantPermanent: true, wantErr: true,
		},
		{
			name: "Error: an authorization value without a token", authorization: []string{"Bearer"},
			wantCode: codes.Unauthenticated, wantPermanent: true, wantErr: true,
		},
		{
			name: "Error: a token with a space", authorization: []string{"Bearer ok ok"},
			wantCode: codes.Unauthenticated, wantPermanent: true, wantErr: true,
		},
		{
			name: "Error: a scheme no provider claims", authorization: []string{"Basic ok"},
			wantAuthenticated: &auth.Credential{Scheme: "Basic", Token: "ok"},
			wantCode:          codes.Unauthenticated, wantPermanent: true, wantErr: true,
		},
		{
			name: "Error: a scheme two providers claim", authorization: []string{"Shared ok"},
			wantAuthenticated: &auth.Credential{Scheme: "Shared", Token: "ok"},
			wantCode:          codes.Unauthenticated, wantPermanent: true, wantErr: true,
		},
		{
			name: "Error: the selected provider rejects the credential", authorization: []string{"Bearer reject"},
			wantAuthenticated: &auth.Credential{Scheme: "Bearer", Token: "reject"}, wantEntra: 1,
			wantCode: codes.Unauthenticated, wantPermanent: true, wantErr: true,
		},
		{
			name: "Error: the selected provider is unavailable", authorization: []string{"Bearer unavailable"},
			wantAuthenticated: &auth.Credential{Scheme: "Bearer", Token: "unavailable"}, wantEntra: 1,
			wantCode: codes.Unavailable, wantErr: true,
		},
	}

	for _, test := range tests {
		for _, method := range []string{probeUnaryMethod, probeStreamMethod} {
			entra, other := providers()
			e := newEnv(t, entra, other)
			conn := e.public
			if test.admin {
				conn = e.admin
			}

			err := invoke(t.Context(), conn, method, test.authorization)
			switch {
			case err == nil && test.wantErr:
				t.Errorf("TestAuthentication(%s, %s): got err == nil, want err != nil", test.name, method)
				continue
			case err != nil && !test.wantErr:
				t.Errorf("TestAuthentication(%s, %s): got err == %v, want err == nil", test.name, method, err)
				continue
			}

			var want []auth.Credential
			if test.wantAuthenticated != nil {
				want = []auth.Credential{*test.wantAuthenticated}
			}
			if got := e.auth.recorded(); !slices.Equal(got, want) {
				t.Errorf("TestAuthentication(%s, %s): authenticator calls = %v, want %v", test.name, method, got, want)
			}
			if got := len(entra.credentials()); got != test.wantEntra {
				t.Errorf("TestAuthentication(%s, %s): entra provider calls = %d, want %d", test.name, method, got, test.wantEntra)
			}
			if got := len(other.credentials()); got != test.wantCustom {
				t.Errorf("TestAuthentication(%s, %s): custom provider calls = %d, want %d", test.name, method, got, test.wantCustom)
			}
			seen := e.probe.handled()
			if err != nil {
				if len(seen) != 0 {
					t.Errorf("TestAuthentication(%s, %s): handler ran %d times, want 0", test.name, method, len(seen))
				}
				if got := status.Code(err); got != test.wantCode {
					t.Errorf("TestAuthentication(%s, %s): code = %v, want %v", test.name, method, got, test.wantCode)
				}
				if got := permanent(err); got != test.wantPermanent {
					t.Errorf("TestAuthentication(%s, %s): permanent = %v, want %v", test.name, method, got, test.wantPermanent)
				}
				continue
			}
			want1 := handled{principal: test.wantPrincipal, credential: *test.wantAuthenticated}
			if len(seen) != 1 || seen[0] != want1 {
				t.Errorf("TestAuthentication(%s, %s): handler saw %v, want [%v]", test.name, method, seen, want1)
			}
		}
	}
}

// TestAdminEndpoint checks all administrative wire routes against both TLS listeners. An administrative call
// must reach authentication exactly once; the same path on the public listener must not reach it at all.
func TestAdminEndpoint(t *testing.T) {
	t.Parallel()
	entra, other := providers()
	e := newEnv(t, entra, other)
	ctx := metadata.AppendToOutgoingContext(t.Context(), "authorization", "Bearer reject")
	tests := []struct {
		method          string
		request, result any
	}{
		{"/iceflow.admin.ClusterService/ListMembers", &admin.ListMembersRequest{}, &admin.ListMembersResponse{}},
		{"/iceflow.admin.ClusterService/AddMember", &admin.AddMemberRequest{}, &admin.ChangeMemberResponse{}},
		{"/iceflow.admin.ClusterService/DrainMember", &admin.DrainMemberRequest{}, &admin.ChangeMemberResponse{}},
		{"/iceflow.admin.ClusterService/RemoveMember", &admin.RemoveMemberRequest{}, &admin.ChangeMemberResponse{}},
		{"/iceflow.admin.AccessAdminService/GetGrants", &admin.GetGrantsRequest{}, &admin.GetGrantsResponse{}},
		{"/iceflow.admin.AccessAdminService/ReplaceGrants", &admin.ReplaceGrantsRequest{}, &admin.ReplaceGrantsResponse{}},
	}
	var want []auth.Credential
	for _, test := range tests {
		err := e.public.Invoke(ctx, test.method, test.request, test.result)
		if status.Code(err) != codes.Unimplemented || !slices.Equal(e.auth.recorded(), want) {
			t.Fatalf("public %s: got %v and %d authentication calls, want unregistered route", test.method, err, len(e.auth.recorded()))
		}
		err = e.admin.Invoke(ctx, test.method, test.request, test.result)
		want = append(want, auth.Credential{Scheme: "Bearer", Token: "reject"})
		if status.Code(err) != codes.Unauthenticated || !slices.Equal(e.auth.recorded(), want) {
			t.Fatalf("admin %s: got %v and %d authentication calls, want rejected credential", test.method, err, len(e.auth.recorded()))
		}
	}
}

// TestPublicEndpoint checks that each public RPC reaches authentication once on the public TLS listener and is
// unregistered on the administrative listener. The query stream must not deliver a page on either refusal.
func TestPublicEndpoint(t *testing.T) {
	t.Parallel()
	entra, other := providers()
	e := newEnv(t, entra, other)
	ctx := metadata.AppendToOutgoingContext(t.Context(), "authorization", "Bearer reject")
	tests := []struct {
		method          string
		request, result any
	}{
		{"/iceflow.CatalogService/ListTables", &pb.ListTablesRequest{}, &pb.ListTablesResponse{}},
		{"/iceflow.CatalogService/DescribeTable", &pb.DescribeTableRequest{}, &pb.DescribeTableResponse{}},
		{"/iceflow.CatalogService/InspectSnapshot", &pb.InspectSnapshotRequest{}, &pb.InspectSnapshotResponse{}},
		{"/iceflow.QueryService/OpenCursor", &pb.OpenCursorRequest{}, &pb.OpenCursorResponse{}},
		{"/iceflow.QueryService/FetchCursor", &pb.FetchCursorRequest{}, &pb.FetchCursorResponse{}},
		{"/iceflow.QueryService/CloseCursor", &pb.CloseCursorRequest{}, &pb.CloseCursorResponse{}},
		{"/iceflow.QueryService/ExecuteQuery", &pb.ExecuteQueryRequest{}, nil},
		{"/iceflow.TransactionService/ExecuteTransaction", &pb.ExecuteTransactionRequest{}, &pb.ExecuteTransactionResponse{}},
		{"/iceflow.TransactionService/GetTransactionResult", &pb.GetTransactionResultRequest{}, &pb.GetTransactionResultResponse{}},
		{"/iceflow.AccessService/InspectAccess", &pb.InspectAccessRequest{}, &pb.InspectAccessResponse{}},
		{"/iceflow.OwnerService/ResolveOwner", &pb.ResolveOwnerRequest{}, &pb.ResolveOwnerResponse{}},
	}
	var want []auth.Credential
	for _, test := range tests {
		for _, conn := range []*grpc.ClientConn{e.admin, e.public} {
			var err error
			if req, ok := test.request.(*pb.ExecuteQueryRequest); ok {
				var stream pb.QueryService_ExecuteQueryClient
				stream, err = pb.NewQueryServiceClient(conn).ExecuteQuery(ctx, req)
				if err == nil {
					var page *pb.ExecuteQueryResponse
					page, err = stream.Recv()
					if page != nil {
						t.Fatalf("%s: refused stream delivered a page", test.method)
					}
				}
			} else {
				err = conn.Invoke(ctx, test.method, test.request, test.result)
			}
			code := codes.Unimplemented
			if conn == e.public {
				code = codes.Unauthenticated
				want = append(want, auth.Credential{Scheme: "Bearer", Token: "reject"})
			}
			if got := e.auth.recorded(); status.Code(err) != code || !slices.Equal(got, want) {
				t.Fatalf("%s: got %v and %d authentications, want %v and %d", test.method, err, len(got), code, len(want))
			}
		}
	}
}

// TestRegisteredServices checks that the real public and administration services authenticate each call's exact
// credential once before their handlers, which would reach the empty application.
func TestRegisteredServices(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		authorization []string
		call          func(ctx context.Context, e *env) error
		// wantAuthenticated is whether the authenticator receives the rejected credential.
		wantAuthenticated bool
		wantErr           bool
	}{
		{
			name: "Error: catalog listing without a credential",
			call: func(ctx context.Context, e *env) error {
				_, err := pb.NewCatalogServiceClient(e.public).ListTables(ctx, &pb.ListTablesRequest{})
				return err
			},
			wantErr: true,
		},
		{
			name: "Error: catalog listing with a rejected credential", authorization: []string{"Bearer reject"},
			call: func(ctx context.Context, e *env) error {
				_, err := pb.NewCatalogServiceClient(e.public).ListTables(ctx, &pb.ListTablesRequest{})
				return err
			},
			wantAuthenticated: true, wantErr: true,
		},
		{
			name: "Error: query stream with a rejected credential", authorization: []string{"Bearer reject"},
			call: func(ctx context.Context, e *env) error {
				stream, err := pb.NewQueryServiceClient(e.public).ExecuteQuery(ctx, &pb.ExecuteQueryRequest{})
				if err != nil {
					return err
				}
				_, err = stream.Recv()
				return err
			},
			wantAuthenticated: true, wantErr: true,
		},
		{
			name: "Error: transaction result lookup with a rejected credential", authorization: []string{"Bearer reject"},
			call: func(ctx context.Context, e *env) error {
				_, err := pb.NewTransactionServiceClient(e.public).GetTransactionResult(ctx, &pb.GetTransactionResultRequest{})
				return err
			},
			wantAuthenticated: true, wantErr: true,
		},
		{
			name: "Error: member listing with a rejected credential", authorization: []string{"Bearer reject"},
			call: func(ctx context.Context, e *env) error {
				_, err := admin.NewClusterServiceClient(e.admin).ListMembers(ctx, &admin.ListMembersRequest{})
				return err
			},
			wantAuthenticated: true, wantErr: true,
		},
		{
			name: "Error: grant replacement with a rejected credential", authorization: []string{"Bearer reject"},
			call: func(ctx context.Context, e *env) error {
				_, err := admin.NewAccessAdminServiceClient(e.admin).ReplaceGrants(ctx, &admin.ReplaceGrantsRequest{})
				return err
			},
			wantAuthenticated: true, wantErr: true,
		},
	}

	for _, test := range tests {
		entra, other := providers()
		e := newEnv(t, entra, other)
		ctx := t.Context()
		for _, v := range test.authorization {
			ctx = metadata.AppendToOutgoingContext(ctx, "authorization", v)
		}

		err := test.call(ctx, e)
		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestRegisteredServices(%s): got err == nil, want err != nil", test.name)
			continue
		case err != nil && !test.wantErr:
			t.Errorf("TestRegisteredServices(%s): got err == %v, want err == nil", test.name, err)
			continue
		}
		if got := status.Code(err); got != codes.Unauthenticated {
			t.Errorf("TestRegisteredServices(%s): code = %v, want %v", test.name, got, codes.Unauthenticated)
		}
		var want []auth.Credential
		if test.wantAuthenticated {
			want = []auth.Credential{{Scheme: "Bearer", Token: "reject"}}
		}
		if got := e.auth.recorded(); !slices.Equal(got, want) {
			t.Errorf("TestRegisteredServices(%s): authenticator calls = %v, want %v", test.name, got, want)
		}
	}
}

// TestCanceledCall checks that a call canceled during authentication ends the authenticator's work and never
// reaches the handler. The handler is checked only once the server's graceful stop has joined every interceptor and
// handler invocation, and every wait is bounded.
func TestCanceledCall(t *testing.T) {
	t.Parallel()

	for _, method := range []string{probeUnaryMethod, probeStreamMethod} {
		canceledCall(t, method)
	}
}

// canceledCall is TestCanceledCall's case for method. However it ends, the call is canceled and the server stopped,
// and its tasks are joined only once each has returned.
func canceledCall(t *testing.T, method string) {
	t.Helper()
	entra, other := providers()
	e := newEnv(t, entra, other)
	ctx, cancel := context.WithCancel(t.Context())
	ts := newTasks(t)
	defer func() {
		cancel()
		ts.run(t, func() error { e.server.public.Stop(); return nil })
		ts.join(t, "TestCanceledCall("+method+")")
	}()

	var err error
	called := ts.run(t, func() error {
		err = invoke(ctx, e.public, method, []string{"Bearer block"})
		return nil
	})
	await(t, entra.entered, "TestCanceledCall("+method+"): the provider was not called")
	cancel()
	await(t, called, "TestCanceledCall("+method+"): the canceled call did not return")
	if err == nil {
		t.Errorf("TestCanceledCall(%s): got err == nil, want err != nil", method)
	}
	if got := status.Code(err); got != codes.Canceled {
		t.Errorf("TestCanceledCall(%s): code = %v, want %v", method, got, codes.Canceled)
	}
	// GracefulStop returns only once every interceptor and handler invocation of the server has returned.
	stopped := ts.run(t, func() error {
		e.server.public.GracefulStop()
		return nil
	})
	await(t, stopped, "TestCanceledCall("+method+"): the server's interceptors and handlers did not return")
	if got := e.probe.entered(); got != 0 {
		t.Errorf("TestCanceledCall(%s): handler was entered %d times, want 0", method, got)
	}
}

// serverStream is a grpc.ServerStream of ctx.
type serverStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s serverStream) Context() context.Context { return s.ctx }

// TestHandlerContext checks that attaching service clients and binding a principal preserve the incoming
// deadline and propagate a later caller cancellation, including its cause, to the running handler.
func TestHandlerContext(t *testing.T) {
	t.Parallel()
	s := &Server{args: NewArgs{Authenticator: &authenticator{principal: principal}}}
	for _, test := range []struct {
		name   string
		stream bool
	}{
		{"Success: unary handler inherits live call lifetime", false},
		{"Success: stream handler inherits live call lifetime", true},
	} {
		parent, stop := context.WithTimeout(t.Context(), time.Minute)
		ctx, cancel := context.WithCancelCause(parent)
		ctx = metadata.NewIncomingContext(ctx, metadata.Pairs("authorization", "Bearer ok"))
		cause := errors.New("caller ended admitted request")
		called := false
		check := func(handler context.Context) {
			called = true
			want, _ := parent.Deadline()
			got, ok := handler.Deadline()
			if !ok || !got.Equal(want) || handler.Err() != nil {
				t.Errorf("%s: handler deadline %v (present %t), error %v; want live until %v", test.name, got, ok, handler.Err(), want)
			}
			cancel(cause)
			if !errors.Is(handler.Err(), context.Canceled) || !errors.Is(context.Cause(handler), cause) {
				t.Errorf("%s: handler error %v, cause %v", test.name, handler.Err(), context.Cause(handler))
			}
		}
		var err error
		if test.stream {
			err = s.stream(nil, serverStream{ctx: ctx}, nil, func(_ any, stream grpc.ServerStream) error {
				check(stream.Context())
				return nil
			})
		} else {
			_, err = s.unary(ctx, nil, nil, func(call context.Context, _ any) (any, error) {
				check(call)
				return nil, nil
			})
		}
		cancel(nil)
		stop()
		if err != nil || !called {
			t.Errorf("%s: handler called %t, interceptor error %v", test.name, called, err)
		}
	}
}

// TestInterceptors calls the interceptors directly, so each returns before the test inspects whether its handler ran.
func TestInterceptors(t *testing.T) {
	t.Parallel()

	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	expired, cancelExpired := context.WithDeadline(t.Context(), time.Unix(0, 0))
	defer cancelExpired()
	router := func(t *testing.T) auth.Authenticator {
		entra, other := providers()
		r, err := auth.New(t.Context(), immutable.NewSlice([]auth.Provider{entra, other}))
		if err != nil {
			t.Fatalf("auth.New: %v", err)
		}
		return r
	}

	tests := []struct {
		name          string
		ctx           context.Context
		authorization []string
		authenticator func(t *testing.T) auth.Authenticator
		wantCode      codes.Code
		wantErr       bool
	}{
		{name: "Success: a valid credential", ctx: t.Context(), authorization: []string{"Bearer ok"}, authenticator: router},
		{
			name: "Error: a canceled call", ctx: canceled, authorization: []string{"Bearer ok"}, authenticator: router,
			wantCode: codes.Canceled, wantErr: true,
		},
		{
			name: "Error: an expired call", ctx: expired, authorization: []string{"Bearer ok"}, authenticator: router,
			wantCode: codes.DeadlineExceeded, wantErr: true,
		},
		{
			name: "Error: a malformed credential", ctx: t.Context(), authorization: []string{"Bearer  ok"}, authenticator: router,
			wantCode: codes.Unauthenticated, wantErr: true,
		},
		{
			name: "Error: an authenticator that proves an invalid principal", ctx: t.Context(), authorization: []string{"Bearer ok"},
			authenticator: func(*testing.T) auth.Authenticator {
				return &authenticator{principal: model.Principal{Provider: "entra", TenantID: tenant, SubjectID: "not-a-uuid"}}
			},
			wantCode: codes.Unauthenticated, wantErr: true,
		},
	}

	for _, test := range tests {
		s := &Server{args: NewArgs{Authenticator: test.authenticator(t)}}
		md := metadata.MD{}
		for _, v := range test.authorization {
			md.Append("authorization", v)
		}
		ctx := metadata.NewIncomingContext(test.ctx, md)

		var unaryCalls int
		var unaryPrincipal model.Principal
		_, unaryErr := s.unary(ctx, &pb.ListTablesRequest{}, &grpc.UnaryServerInfo{FullMethod: probeUnaryMethod}, func(ctx context.Context, _ any) (any, error) {
			unaryCalls++
			unaryPrincipal, _ = auth.Principal(ctx)
			return nil, nil
		})
		var streamCalls int
		var streamPrincipal model.Principal
		streamErr := s.stream(nil, serverStream{ctx: ctx}, &grpc.StreamServerInfo{FullMethod: probeStreamMethod}, func(_ any, stream grpc.ServerStream) error {
			streamCalls++
			streamPrincipal, _ = auth.Principal(stream.Context())
			return nil
		})

		for _, r := range []struct {
			path      string
			err       error
			calls     int
			principal model.Principal
		}{{"unary", unaryErr, unaryCalls, unaryPrincipal}, {"stream", streamErr, streamCalls, streamPrincipal}} {
			switch {
			case r.err == nil && test.wantErr:
				t.Errorf("TestInterceptors(%s, %s): got err == nil, want err != nil", test.name, r.path)
				continue
			case r.err != nil && !test.wantErr:
				t.Errorf("TestInterceptors(%s, %s): got err == %v, want err == nil", test.name, r.path, r.err)
				continue
			}
			if r.err != nil {
				if r.calls != 0 {
					t.Errorf("TestInterceptors(%s, %s): handler ran %d times, want 0", test.name, r.path, r.calls)
				}
				if got := status.Code(r.err); got != test.wantCode {
					t.Errorf("TestInterceptors(%s, %s): code = %v, want %v", test.name, r.path, got, test.wantCode)
				}
				continue
			}
			if r.calls != 1 || r.principal != principal {
				t.Errorf("TestInterceptors(%s, %s): handler ran %d times with %v, want once with %v", test.name, r.path, r.calls, r.principal, principal)
			}
		}
	}
}

func TestCredential(t *testing.T) {
	t.Parallel()

	bound := "Bearer " + strings.Repeat("a", maxCredential-len("Bearer "))

	tests := []struct {
		name    string
		md      metadata.MD
		want    auth.Credential
		wantErr bool
	}{
		{name: "Success: a bearer credential", md: metadata.Pairs("authorization", "Bearer a.b-c_d~e+f/g="), want: auth.Credential{Scheme: "Bearer", Token: "a.b-c_d~e+f/g="}},
		{name: "Success: a scheme no standard names", md: metadata.Pairs("authorization", "X-Iceflow ok"), want: auth.Credential{Scheme: "X-Iceflow", Token: "ok"}},
		{name: "Success: a value at the size bound", md: metadata.Pairs("authorization", bound), want: auth.Credential{Scheme: "Bearer", Token: bound[len("Bearer "):]}},
		{name: "Error: no metadata", wantErr: true},
		{name: "Error: no authorization value", md: metadata.Pairs("other", "Bearer ok"), wantErr: true},
		{name: "Error: two authorization values", md: metadata.Pairs("authorization", "Bearer ok", "authorization", "Bearer ok"), wantErr: true},
		{name: "Error: an empty value", md: metadata.Pairs("authorization", ""), wantErr: true},
		{name: "Error: no separator", md: metadata.Pairs("authorization", "Bearer"), wantErr: true},
		{name: "Error: an empty scheme", md: metadata.Pairs("authorization", " ok"), wantErr: true},
		{name: "Error: an empty token", md: metadata.Pairs("authorization", "Bearer "), wantErr: true},
		{name: "Error: two separators", md: metadata.Pairs("authorization", "Bearer  ok"), wantErr: true},
		{name: "Error: a space in the token", md: metadata.Pairs("authorization", "Bearer ok ok"), wantErr: true},
		{name: "Error: a leading space", md: metadata.Pairs("authorization", " Bearer ok"), wantErr: true},
		{name: "Error: a trailing space", md: metadata.Pairs("authorization", "Bearer ok "), wantErr: true},
		{name: "Error: a tab separator", md: metadata.Pairs("authorization", "Bearer\tok"), wantErr: true},
		{name: "Error: a control character in the token", md: metadata.Pairs("authorization", "Bearer o\x00k"), wantErr: true},
		{name: "Error: a delete character in the scheme", md: metadata.Pairs("authorization", "Bea\x7frer ok"), wantErr: true},
		{name: "Error: a non-ASCII token", md: metadata.Pairs("authorization", "Bearer ök"), wantErr: true},
		{name: "Error: a value beyond the size bound", md: metadata.Pairs("authorization", bound+"a"), wantErr: true},
	}
	for _, test := range tests {
		ctx := t.Context()
		if test.md != nil {
			ctx = metadata.NewIncomingContext(ctx, test.md)
		}

		got, err := credential(ctx)
		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestCredential(%s): got err == nil, want err != nil", test.name)
			continue
		case err != nil && !test.wantErr:
			t.Errorf("TestCredential(%s): got err == %v, want err == nil", test.name, err)
			continue
		case err != nil:
			// The interceptors and GetTransactionResult send a credential error through errors.ToStatus, whose codeFor
			// makes the kind codes.Unauthenticated, and the client's errors.FromStatus restores the permanent detail as
			// an error wrapping ErrPermanent.
			if d := errors.Details(err); d.GetKind() != pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED || !d.GetPermanent() {
				t.Errorf("TestCredential(%s): kind = %v, permanent = %v, want permanent %v", test.name, d.GetKind(), d.GetPermanent(), pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED)
			}
			continue
		}
		if got != test.want {
			t.Errorf("TestCredential(%s): got %v, want %v", test.name, got, test.want)
		}
	}
}

// TestGetTransactionResult checks that GetTransactionResult authenticates a lookup before it reaches the application.
// The zero Application, which New did not return, refuses every call with a permanent InvalidArgument error, so a
// lookup without a fresh credential must fail as Unauthenticated instead.
func TestGetTransactionResult(t *testing.T) {
	t.Parallel()

	s := &Server{args: NewArgs{Application: &service.Application{}}}
	_, err := s.GetTransactionResult(t.Context(), &pb.GetTransactionResultRequest{IdempotencyKey: "key"})
	if err == nil {
		t.Fatalf("TestGetTransactionResult: got err == nil, want err != nil")
	}
	if got := status.Code(err); got != codes.Unauthenticated {
		t.Errorf("TestGetTransactionResult: code = %v, want %v", got, codes.Unauthenticated)
	}
}

// TestNew checks required transport dependencies before either endpoint is bound.
func TestNew(t *testing.T) {
	t.Parallel()

	serverTLS, _ := tlsConfigs(t)
	valid := func() NewArgs {
		return NewArgs{
			Application: &service.Application{}, Authenticator: &authenticator{}, PublicEndpoint: "localhost:7443",
			AdminEndpoint: "localhost:7444", TLS: serverTLS,
		}
	}

	tests := []struct {
		name    string
		edit    func(*NewArgs)
		wantErr bool
	}{
		{name: "Success: every argument", edit: func(*NewArgs) {}},
		{name: "Error: no application", edit: func(a *NewArgs) { a.Application = nil }, wantErr: true},
		{name: "Error: no authenticator", edit: func(a *NewArgs) { a.Authenticator = nil }, wantErr: true},
		{name: "Error: typed nil authenticator", edit: func(a *NewArgs) { a.Authenticator = (*authenticator)(nil) }, wantErr: true},
		{name: "Error: no public endpoint", edit: func(a *NewArgs) { a.PublicEndpoint = "" }, wantErr: true},
		{name: "Error: no administration endpoint", edit: func(a *NewArgs) { a.AdminEndpoint = "" }, wantErr: true},
		{name: "Error: no TLS configuration", edit: func(a *NewArgs) { a.TLS = nil }, wantErr: true},
	}

	for _, test := range tests {
		args := valid()
		test.edit(&args)

		s, err := New(t.Context(), args)
		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestNew(%s): got err == nil, want err != nil", test.name)
			continue
		case err != nil && !test.wantErr:
			t.Errorf("TestNew(%s): got err == %v, want err == nil", test.name, err)
			continue
		case err != nil:
			// New documents a permanent InvalidArgument error. No caller branches on it: the assertion protects New's
			// documented contract.
			if d := errors.Details(err); d.GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT || !d.GetPermanent() {
				t.Errorf("TestNew(%s): kind = %v, permanent = %v, want permanent %v", test.name, d.GetKind(), d.GetPermanent(), pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
			}
			continue
		}

		for _, want := range []struct {
			server   *grpc.Server
			services []string
		}{
			{s.public, []string{"iceflow.CatalogService", "iceflow.QueryService", "iceflow.TransactionService", "iceflow.AccessService", "iceflow.OwnerService"}},
			{s.admin, []string{"iceflow.admin.ClusterService", "iceflow.admin.AccessAdminService"}},
		} {
			info := want.server.GetServiceInfo()
			if len(info) != len(want.services) {
				t.Errorf("TestNew(%s): got %d services, want %v", test.name, len(info), want.services)
			}
			for _, name := range want.services {
				if _, ok := info[name]; !ok {
					t.Errorf("TestNew(%s): service %s is not registered", test.name, name)
				}
			}
		}
	}
}

// TestServeUntilStopped checks newEnv's Serve task: a server stopped before the task serves is a clean stop, while any
// other Serve failure is still reported.
func TestServeUntilStopped(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// stop stops the server before Serve; otherwise the listener is closed before Serve.
		stop    bool
		wantErr bool
	}{
		{name: "Success: the server stopped before Serve", stop: true},
		{name: "Error: the listener closed before Serve", wantErr: true},
	}

	for _, test := range tests {
		s, lis := grpc.NewServer(), bufconn.Listen(sizes.MiB)
		if test.stop {
			s.Stop()
		} else {
			lis.Close()
		}
		err := serveUntilStopped(s, lis)
		s.Stop()
		if (err != nil) != test.wantErr {
			t.Errorf("TestServeUntilStopped(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		}
	}
}
