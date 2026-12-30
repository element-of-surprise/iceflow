package transport

import (
	"crypto/tls"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/element-of-surprise/iceflow/client"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/values/chans"
	"github.com/gostdlib/base/values/generics/result"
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
	// holdUnaryMethod and holdStreamMethod are the methods of holdDesc, whose handlers wait on a blocker.
	holdUnaryMethod  = "/iceflow.test.Hold/Unary"
	holdStreamMethod = "/iceflow.test.Hold/Stream"

	// closeBound is how long a Close with a live context waits while work that ignores cancellation holds the close
	// operation. That operation cannot finish before the work is released, so such a Close always returns its deadline
	// error; the bound only gives an operation that wrongly stopped waiting for the work time to finish first.
	closeBound = 250 * time.Millisecond

	// bearerOK is a credential the entra provider proves.
	bearerOK = "Bearer ok"
	// bearerHold is a credential whose authentication waits on a lifeEnv's authHold before it proves principal.
	bearerHold = "Bearer hold"
)

// blocker holds every wait until open is called. A cooperative blocker also lets a wait return once its context
// ends; a noncooperative one ignores its context, as work that cannot be preempted does. Each wait reports its entry on
// entered and, as it returns, whether its context had ended on returned.
type blocker struct {
	cooperative bool
	release     chan struct{}
	once        sync.Once
	entered     chan struct{}
	returned    chan bool
}

// newBlocker returns an unopened blocker, cooperative or not, with room to report 16 waits.
func newBlocker(cooperative bool) *blocker {
	return &blocker{cooperative: cooperative, release: make(chan struct{}), entered: make(chan struct{}, 16), returned: make(chan bool, 16)}
}

// wait reports its entry, holds the caller until b opens or, if b is cooperative, ctx ends, then reports whether ctx
// had ended.
func (b *blocker) wait(ctx context.Context) {
	b.entered <- struct{}{}
	if b.cooperative {
		// release is only ever closed: the wait ends with chans.ResultClosed once b opens or chans.ResultCtxDone once
		// ctx ends first, and the report below says whether ctx had ended.
		chans.Get(ctx, b.release)
	} else {
		<-b.release
	}
	b.returned <- ctx.Err() != nil
}

// open releases every wait, present and future. It may be called any number of times.
func (b *blocker) open() {
	b.once.Do(func() { close(b.release) })
}

// gated is a context whose first Done call waits on hold before it returns the embedded context's Done channel. Serve
// makes its first Done call as it begins to wait to be woken, after it claimed startup, so a Serve with a gated context
// is held there, woken or not, as a Serve whose goroutine is not scheduled would be, until hold opens.
type gated struct {
	context.Context
	hold *blocker
	once sync.Once
}

// Done waits on g.hold on its first call, then returns the embedded context's Done channel.
func (g *gated) Done() <-chan struct{} {
	g.once.Do(func() { g.hold.wait(g.Context) })
	return g.Context.Done()
}

// holdDesc is a test gRPC service whose unary and server-streaming handlers wait on the *blocker registered as its
// implementation. Registered beside the real services, its handlers run only after the real interceptors admit and
// authenticate their calls.
var holdDesc = grpc.ServiceDesc{
	ServiceName: "iceflow.test.Hold",
	HandlerType: (*any)(nil),
	Methods: []grpc.MethodDesc{{
		MethodName: "Unary",
		Handler: func(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
			in := &pb.ListTablesRequest{}
			if err := dec(in); err != nil {
				return nil, err
			}
			handler := func(ctx context.Context, _ any) (any, error) {
				srv.(*blocker).wait(ctx)
				return &pb.ListTablesResponse{}, nil
			}
			return interceptor(ctx, in, &grpc.UnaryServerInfo{Server: srv, FullMethod: holdUnaryMethod}, handler)
		},
	}},
	Streams: []grpc.StreamDesc{{
		StreamName:    "Stream",
		ServerStreams: true,
		Handler: func(srv any, stream grpc.ServerStream) error {
			if err := stream.RecvMsg(&pb.ListTablesRequest{}); err != nil {
				return err
			}
			srv.(*blocker).wait(stream.Context())
			return stream.SendMsg(&pb.ListTablesResponse{})
		},
	}},
}

// holding is an auth.Authenticator that holds the authentication of each credential with the token "hold" on block,
// then proves principal unless the call's context has ended, and passes every other credential to next.
type holding struct {
	next  auth.Authenticator
	block *blocker
}

// Authenticate authenticates c as holding describes; an ended call fails with its context's classified error.
func (h holding) Authenticate(ctx context.Context, c auth.Credential) (model.Principal, error) {
	if c.Token != "hold" {
		return h.next.Authenticate(ctx, c)
	}
	h.block.wait(ctx)
	if err := ctx.Err(); err != nil {
		return model.Principal{}, contextError(ctx, err)
	}
	return principal, nil
}

// tracked is a net.Listener that counts its Accept and Close calls. Each Close closes the listener it wraps and also
// fails with err, if set.
type tracked struct {
	net.Listener
	err     error
	accepts atomic.Int32
	closes  atomic.Int32
}

// Accept counts the call, then accepts from the wrapped listener.
func (l *tracked) Accept() (net.Conn, error) {
	l.accepts.Add(1)
	return l.Listener.Accept()
}

// Close counts the call, then closes the wrapped listener and returns its error joined with l.err.
func (l *tracked) Close() error {
	l.closes.Add(1)
	return errors.Join(l.Listener.Close(), l.err)
}

// binding is how one acquisition through a lifeEnv's listen seam behaves. It waits on hold, if set, and fails with its
// context's error if hold is cooperative and that context ended. Then it fails with err, if set, or sets lis, closes
// acquired and returns lis: a tracked listener, whose Close also fails with closeErr, over a loopback TCP listener
// bound by New's own seam if tcp is set, or over buf otherwise.
type binding struct {
	tcp      bool
	buf      *bufconn.Listener
	hold     *blocker
	err      error
	closeErr error
	// lis is the listener the acquisition returned. It is set before acquired is closed.
	lis      *tracked
	acquired chan struct{}
}

// memory returns a binding of a new in-memory listener.
func memory() *binding {
	return &binding{buf: bufconn.Listen(sizes.MiB), acquired: make(chan struct{})}
}

// loopback returns a binding of a loopback TCP listener on an ephemeral port.
func loopback() *binding {
	return &binding{tcp: true, acquired: make(chan struct{})}
}

// lifeEnv is a Server built by New whose listen seam acquires its bindings in order, with the probe and the Hold
// service registered on both gRPC servers. Its authenticator records every call and holds the token "hold" on
// authHold, a noncooperative blocker, passing every other credential to the entra and custom providers. Its cleanup
// opens every blocker, closes every connection, closes the Server and joins every task.
type lifeEnv struct {
	t        *testing.T
	server   *Server
	auth     *authenticator
	probe    *probe
	authHold *blocker
	// holds are the blockers of the public and the administration endpoint's Hold handlers.
	holds    [2]*blocker
	bindings [2]*binding
	// addresses are the public and the administration endpoint's addresses, which acquisitions must request.
	addresses [2]string
	// listen is New's listen seam, which loopback bindings bind with.
	listen       func(ctx context.Context, network, address string) (net.Listener, error)
	acquisitions atomic.Int32
	clientTLS    *tls.Config
	tasks        *tasks
	conns        []*grpc.ClientConn
}

// newLifeEnv returns a lifeEnv whose Hold handlers on the public and the administration endpoint are cooperative as
// given and whose endpoints acquire bindings: loopback TCP addresses if the first binding is a loopback binding, and
// fixed fake addresses otherwise.
func newLifeEnv(t *testing.T, cooperative [2]bool, bindings [2]*binding) *lifeEnv {
	t.Helper()
	entra, other := providers()
	router, err := auth.New(t.Context(), immutable.NewSlice([]auth.Provider{entra, other}))
	if err != nil {
		t.Fatalf("auth.New: %v", err)
	}
	e := &lifeEnv{
		t: t, probe: &probe{}, authHold: newBlocker(false), holds: [2]*blocker{newBlocker(cooperative[0]), newBlocker(cooperative[1])},
		bindings: bindings, addresses: [2]string{"public.iceflow.test:7443", "admin.iceflow.test:7444"}, tasks: newTasks(t),
	}
	if bindings[0].tcp {
		e.addresses = [2]string{"127.0.0.1:0", "127.0.0.1:0"}
	}
	e.auth = &authenticator{next: holding{next: router, block: e.authHold}}
	serverTLS, clientTLS := tlsConfigs(t)
	e.clientTLS = clientTLS
	e.server, err = New(t.Context(), NewArgs{
		Application: &service.Application{}, Authenticator: e.auth, PublicEndpoint: e.addresses[0],
		AdminEndpoint: e.addresses[1], TLS: serverTLS,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	e.listen, e.server.listen = e.server.listen, e.acquire
	for i, s := range []*grpc.Server{e.server.public, e.server.admin} {
		s.RegisterService(&probeDesc, e.probe)
		s.RegisterService(&holdDesc, e.holds[i])
	}
	t.Cleanup(e.cleanup)
	return e
}

// acquire is the Server's listen seam. Its nth acquisition, which must request TCP and the nth endpoint's address,
// behaves as the nth binding says; any other acquisition fails the test.
func (e *lifeEnv) acquire(ctx context.Context, network, address string) (net.Listener, error) {
	n := int(e.acquisitions.Add(1)) - 1
	if n >= len(e.bindings) || network != "tcp" || address != e.addresses[n] {
		e.t.Errorf("acquisition %d of %s %s was not expected", n, network, address)
		return nil, errors.New("unexpected acquisition")
	}
	b := e.bindings[n]
	if b.hold != nil {
		b.hold.wait(ctx)
		if b.hold.cooperative && ctx.Err() != nil {
			return nil, ctx.Err()
		}
	}
	if b.err != nil {
		return nil, b.err
	}
	var inner net.Listener = b.buf
	if b.tcp {
		lis, err := e.listen(ctx, network, address)
		if err != nil {
			return nil, err
		}
		inner = lis
	}
	b.lis = &tracked{Listener: inner, err: b.closeErr}
	close(b.acquired)
	return b.lis, nil
}

// connect returns a TLS client connection to endpoint i, 0 for the public and 1 for the administration endpoint. It
// dials the endpoint's in-memory listener or, for a loopback binding, the address it bound, once bound.
func (e *lifeEnv) connect(i int) *grpc.ClientConn {
	e.t.Helper()
	b := e.bindings[i]
	dial := func(ctx context.Context, _ string) (net.Conn, error) { return b.buf.DialContext(ctx) }
	if b.tcp {
		await(e.t, b.acquired, "the loopback endpoint was not bound")
		address := b.lis.Addr().String()
		dial = func(ctx context.Context, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "tcp", address)
		}
	}
	conn, err := grpc.NewClient("passthrough:///"+host,
		grpc.WithContextDialer(dial), grpc.WithTransportCredentials(credentials.NewTLS(e.clientTLS)),
	)
	if err != nil {
		e.t.Fatalf("grpc.NewClient: %v", err)
	}
	e.conns = append(e.conns, conn)
	return conn
}

// do runs f on one of e's tasks and returns its eventual error.
func (e *lifeEnv) do(f func() error) *result.Value[struct{}] {
	r := result.New[struct{}]()
	e.tasks.run(e.t, func() error {
		r.Set(struct{}{}, f())
		return nil
	})
	return r
}

// call calls method on conn with the authorization value on one of e's tasks and returns the call's eventual error.
func (e *lifeEnv) call(ctx context.Context, conn *grpc.ClientConn, method, authorization string) *result.Value[struct{}] {
	return e.do(func() error { return rpc(ctx, conn, method, authorization) })
}

// cleanup opens every blocker, so all held work can return, and closes the client connections. It then closes the
// Server, failing the test if the close operation does not finish within 10 seconds, and joins every task.
func (e *lifeEnv) cleanup() {
	for _, b := range []*blocker{e.authHold, e.holds[0], e.holds[1]} {
		b.open()
	}
	for _, b := range e.bindings {
		if b.hold != nil {
			b.hold.open()
		}
	}
	for _, conn := range e.conns {
		conn.Close()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := e.server.Close(ctx); errors.Is(err, context.DeadlineExceeded) {
		e.t.Errorf("the Server's close operation did not finish: %v", err)
	}
	e.tasks.join(e.t, "the lifecycle tasks")
}

// rpc calls method on conn with the authorization value as invoke does, but as a unary call for holdUnaryMethod.
func rpc(ctx context.Context, conn *grpc.ClientConn, method, authorization string) error {
	if method != holdUnaryMethod {
		return invoke(ctx, conn, method, []string{authorization})
	}
	ctx = metadata.AppendToOutgoingContext(ctx, "authorization", authorization)
	return conn.Invoke(ctx, method, &pb.ListTablesRequest{}, &pb.ListTablesResponse{})
}

// outcome waits up to 10 seconds for r, failing the test with msg if it is not set in time, and returns its error.
func outcome(t *testing.T, r *result.Value[struct{}], msg string) error {
	t.Helper()
	await(t, r.Done(), msg)
	_, err := r.Wait(context.WithoutCancel(t.Context()))
	return err
}

// receive waits up to 10 seconds for a value from ch, failing the test with msg if none comes, and returns it.
func receive[T any](t *testing.T, ch <-chan T, msg string) T {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	v, r := chans.Get(ctx, ch)
	if !r.OK() {
		t.Fatal(msg)
	}
	return v
}

// refusal reports whether err, a call's error, is the status of a closed entry gate: an Unavailable status carrying
// the Iceflow detail of a retryable CatResource/TypeTemporaryUnavailable error, which a client restoring it with
// errors.FromStatus waits out and retries. The Unavailable status of a broken connection carries no such detail.
func refusal(err error) bool {
	if status.Code(err) != codes.Unavailable {
		return false
	}
	var detailed bool
	for _, d := range status.Convert(err).Details() {
		_, ok := d.(*pb.ErrorDetail)
		detailed = detailed || ok
	}
	d := errors.Details(errors.FromStatus(context.Background(), err))
	return detailed && d.GetCategory() == pb.ErrorCategory_ERROR_CATEGORY_RESOURCE &&
		d.GetKind() == pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE && !d.GetPermanent()
}

// classified reports whether err is an error of kind that is permanent or not as given and, if cause is set, wraps
// cause.
func classified(err error, kind pb.ErrorKind, permanent bool, cause error) bool {
	if err == nil {
		return false
	}
	d := errors.Details(err)
	return d.GetKind() == kind && d.GetPermanent() == permanent && (cause == nil || errors.Is(err, cause))
}

// closeHeld calls s.Close synchronously with a live context that expires after closeBound, while work that ignores
// cancellation holds the close operation, and fails the test with msg unless that Close waits until its context ends
// and then returns a deadline error, which bootstrap's stop reports as an unfinished shutdown, not a closed transport.
// The operation is left running, still owning the held work.
func closeHeld(t *testing.T, s *Server, msg string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), closeBound)
	defer cancel()
	if err := s.Close(ctx); !classified(err, pb.ErrorKind_ERROR_KIND_DEADLINE_EXCEEDED, false, context.DeadlineExceeded) {
		t.Errorf("%s: Close with a live context: got err == %v, want a deadline error", msg, err)
	}
}

// TestServe serves both endpoints until Close: on loopback TCP listeners bound through New's own seam, with a context
// whose Limited pool has no free slot, which must not hold up the Server's own jobs, and with a served listener whose
// close fails. Authenticated unary and streaming calls reach both endpoints with their principal and Serve then returns
// nil once Close began. Every Close succeeds, or returns the served listener's close failure, which gRPC's stop
// ignores, and each listener accepted connections and was closed exactly once.
func TestServe(t *testing.T) {
	t.Parallel()

	closeErr := errors.New("close failed")

	tests := []struct {
		name string
		// tcp binds loopback TCP listeners; otherwise the endpoints bind in-memory listeners.
		tcp bool
		// limited serves and closes with a context whose Limited pool's one slot another job holds.
		limited bool
		// closeFails makes closing the public listener fail.
		closeFails bool
		wantErr    bool
	}{
		{name: "Success: loopback TCP listeners", tcp: true},
		{name: "Success: a context whose Limited pool has no free slot", limited: true},
		{name: "Error: closing the served public listener fails", closeFails: true, wantErr: true},
	}

	for _, test := range tests {
		bind := memory
		if test.tcp {
			bind = loopback
		}
		e := newLifeEnv(t, [2]bool{true, true}, [2]*binding{bind(), bind()})
		if test.closeFails {
			e.bindings[0].closeErr = closeErr
		}
		ctx := t.Context()
		if test.limited {
			limited := context.Pool(ctx).Limited(ctx, "TestServe", 1)
			ctx = context.SetPool(ctx, limited)
			slot := newBlocker(false)
			g := limited.Group()
			g.Go(context.WithoutCancel(ctx), func(ctx context.Context) error {
				slot.wait(ctx)
				return nil
			})
			t.Cleanup(func() {
				slot.open()
				if err := g.Wait(context.Background()); err != nil {
					t.Errorf("TestServe(%s): the job holding the slot: %v", test.name, err)
				}
			})
			await(t, slot.entered, "TestServe("+test.name+"): the job holding the Limited pool's slot did not start")
		}

		served := e.do(func() error { return e.server.Serve(ctx) })
		address, err := e.server.PublicAddress(ctx)
		if err != nil || address != e.bindings[0].lis.Addr().String() {
			t.Fatalf("%s: public address %q, %v", test.name, address, err)
		}
		for i := range 2 {
			conn := e.connect(i)
			for _, method := range []string{probeUnaryMethod, probeStreamMethod} {
				err := outcome(t, e.call(t.Context(), conn, method, bearerOK), "TestServe("+test.name+"): a call did not return")
				if err != nil {
					t.Errorf("TestServe(%s): endpoint %d, %s: got err == %v, want err == nil", test.name, i, method, err)
				}
			}
		}
		seen := e.probe.handled()
		if len(seen) != 4 {
			t.Errorf("TestServe(%s): the probe handled %d calls, want 4", test.name, len(seen))
		}
		for _, h := range seen {
			if h.principal != principal {
				t.Errorf("TestServe(%s): handler saw principal %v, want %v", test.name, h.principal, principal)
			}
		}
		for range 2 {
			err := e.server.Close(ctx)
			switch {
			case err == nil && test.wantErr:
				t.Errorf("TestServe(%s): Close: got err == nil, want err != nil", test.name)
			case err != nil && !test.wantErr:
				t.Errorf("TestServe(%s): Close: got err == %v, want err == nil", test.name, err)
			case err != nil && !classified(err, pb.ErrorKind_ERROR_KIND_INTERNAL, false, closeErr):
				// bootstrap's stop reports this error: it must keep the served listener's close failure, which gRPC's
				// stop ignores.
				t.Errorf("TestServe(%s): Close: got err == %v, want an internal error wrapping the close failure", test.name, err)
			}
		}
		if err := outcome(t, served, "TestServe("+test.name+"): Serve did not return"); err != nil {
			t.Errorf("TestServe(%s): Serve: got err == %v, want err == nil", test.name, err)
		}
		for i, b := range e.bindings {
			if b.lis.closes.Load() != 1 || b.lis.accepts.Load() == 0 {
				t.Errorf("TestServe(%s): endpoint %d's listener was closed %d times and accepted %d times, want 1 and more than 0",
					test.name, i, b.lis.closes.Load(), b.lis.accepts.Load())
			}
		}
	}
}

// TestPublicAddress holds the second bind after the first listener has a real port. Canceling an address waiter
// neither exposes the partial address nor stops startup. A subsequent waiter sees the OS-selected port; admission
// stop then prevents a later waiter from receiving that stale address.
func TestPublicAddress(t *testing.T) {
	t.Parallel()
	public, admin := loopback(), loopback()
	admin.hold = newBlocker(true)
	e := newLifeEnv(t, [2]bool{true, true}, [2]*binding{public, admin})
	e.do(func() error { return e.server.Serve(t.Context()) })
	await(t, admin.hold.entered, "the second bind did not start")
	call, cancel := context.WithTimeout(t.Context(), closeBound)
	addr, err := e.server.PublicAddress(call)
	cancel()
	if addr != "" || !classified(err, pb.ErrorKind_ERROR_KIND_DEADLINE_EXCEEDED, false, context.DeadlineExceeded) {
		t.Fatalf("partial bind announced %q: %v", addr, err)
	}
	admin.hold.open()
	addr, err = e.server.PublicAddress(t.Context())
	if err != nil || addr != public.lis.Addr().String() || addr == admin.lis.Addr().String() {
		t.Fatalf("public listener address %q: %v", addr, err)
	}
	if err := e.server.StopAdmission(t.Context()); err != nil {
		t.Fatal(err)
	}
	if addr, err := e.server.PublicAddress(t.Context()); addr != "" || !classified(err, pb.ErrorKind_ERROR_KIND_PRECONDITION_FAILED, true, nil) {
		t.Fatalf("server announced stopped address %q: %v", addr, err)
	}
}

// TestStopAdmission closes admission while calls are held on both endpoints, in authentication and in handlers. New
// unary and streaming calls on existing and fresh connections to both endpoints, with or without credentials,
// receive the retryable gate status before authentication, while previously admitted calls finish unhindered: a held
// authentication even reaches its handler afterward. StopAdmission returns nil, even with a canceled context and when
// repeated, and Serve keeps serving until Close. The public Go client receives no query page and can reuse the
// same connection and caller context for a unary call; both report the retryable refusal.
func TestStopAdmission(t *testing.T) {
	t.Parallel()

	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	e := newLifeEnv(t, [2]bool{false, false}, [2]*binding{memory(), memory()})
	served := e.do(func() error { return e.server.Serve(t.Context()) })
	conns := [2]*grpc.ClientConn{e.connect(0), e.connect(1)}
	for i, conn := range conns {
		err := outcome(t, e.call(t.Context(), conn, probeUnaryMethod, bearerOK), "TestStopAdmission: a call did not return")
		if err != nil {
			t.Fatalf("TestStopAdmission: endpoint %d: got err == %v, want err == nil", i, err)
		}
	}
	held := []*result.Value[struct{}]{
		e.call(t.Context(), conns[0], probeUnaryMethod, bearerHold),
		e.call(t.Context(), conns[1], probeStreamMethod, bearerHold),
		e.call(t.Context(), conns[0], holdUnaryMethod, bearerOK),
		e.call(t.Context(), conns[1], holdStreamMethod, bearerOK),
	}
	waits := []*blocker{e.authHold, e.authHold, e.holds[0], e.holds[1]}
	for _, b := range waits {
		await(t, b.entered, "TestStopAdmission: a held call did not reach its blocker")
	}
	authenticated, entered := len(e.auth.recorded()), e.probe.entered()

	for range 2 {
		if err := e.server.StopAdmission(canceled); err != nil {
			t.Errorf("TestStopAdmission: StopAdmission: got err == %v, want err == nil", err)
		}
	}
	public, err := client.New(t.Context(), conns[0])
	if err != nil {
		t.Fatal(err)
	}
	ctx, end := context.WithTimeout(t.Context(), 10*time.Second)
	defer end()
	stream, err := public.ExecuteQuery(ctx, &pb.ExecuteQueryRequest{})
	if err != nil {
		t.Fatalf("opening query stream: %v", err)
	}
	page, streamErr := stream.Recv()
	stream.Close()
	list, unaryErr := public.ListTables(ctx, &pb.ListTablesRequest{})
	if page != nil || list != nil || ctx.Err() != nil {
		t.Fatal("closed gate returned data or ended the caller context")
	}
	for _, call := range []struct {
		name string
		err  error
	}{{"query receive", streamErr}, {"list after stream close", unaryErr}} {
		// The caller can retry a resource refusal; neither EOF nor local cancellation signals this condition.
		got, ok := errors.AsType[errors.Error](call.err)
		if !ok || got.Category != errors.CatResource || got.Type != errors.TypeTemporaryUnavailable || errors.Is(call.err, errors.ErrPermanent) {
			t.Errorf("%s: expected restored retryable resource refusal, got %v", call.name, call.err)
		}
	}
	for i, conn := range conns {
		for _, client := range []struct {
			name string
			conn *grpc.ClientConn
		}{{"existing", conn}, {"fresh", e.connect(i)}} {
			for _, method := range []string{probeUnaryMethod, probeStreamMethod} {
				for _, headers := range [][]string{nil, {bearerOK}} {
					r := e.do(func() error { return invoke(t.Context(), client.conn, method, headers) })
					err := outcome(t, r, "TestStopAdmission: a refused call did not return")
					if !refusal(err) {
						t.Errorf("endpoint %d, %s client, %s, %d credentials: want closed-gate status, got %v",
							i, client.name, method, len(headers), err)
					}
				}
			}
		}
	}
	if got := len(e.auth.recorded()); got != authenticated {
		t.Errorf("TestStopAdmission: %d calls were authenticated, want %d: refused calls must not be", got, authenticated)
	}
	if got := e.probe.entered(); got != entered {
		t.Errorf("TestStopAdmission: probe handlers were entered %d times, want %d", got, entered)
	}

	for _, b := range []*blocker{e.authHold, e.holds[0], e.holds[1]} {
		b.open()
	}
	for i, r := range held {
		if err := outcome(t, r, "TestStopAdmission: a held call did not return"); err != nil {
			t.Errorf("TestStopAdmission: held call %d: got err == %v, want err == nil", i, err)
		}
	}
	if got := e.probe.entered(); got != entered+2 {
		t.Errorf("TestStopAdmission: probe handlers were entered %d times, want %d", got, entered+2)
	}
	for _, b := range waits {
		if receive(t, b.returned, "TestStopAdmission: a held call did not return from its blocker") {
			t.Errorf("TestStopAdmission: a held call's context ended, want StopAdmission not to cancel it")
		}
	}
	if _, _, closed := chans.TryGet(served.Done()); closed {
		t.Errorf("TestStopAdmission: Serve returned before Close")
	}
	if err := e.server.Close(t.Context()); err != nil {
		t.Errorf("TestStopAdmission: Close: got err == %v, want err == nil", err)
	}
	if err := outcome(t, served, "TestStopAdmission: Serve did not return"); err != nil {
		t.Errorf("TestStopAdmission: Serve: got err == %v, want err == nil", err)
	}
}

// TestServeEnds ends serving, by canceling Serve's context or by one endpoint's listener failing, while handlers that
// ignore cancellation are held on both endpoints. Serve returns its typed error without waiting for them, and calls
// entering either endpoint are refused afterward. The Server still owns the held handlers: a Close with a live context
// waits until that context ends and returns its deadline error, and a concurrent Close succeeds once they are
// released, with each listener closed once.
func TestServeEnds(t *testing.T) {
	t.Parallel()

	gone := bufconn.Listen(1)
	gone.Close()
	_, closedErr := gone.Accept()

	tests := []struct {
		name string
		// fail is the endpoint whose in-memory listener is closed out of band; when it is -1, Serve's context is
		// canceled instead.
		fail      int
		wantKind  pb.ErrorKind
		wantCause error
	}{
		{name: "Error: Serve's context is canceled", fail: -1, wantKind: pb.ErrorKind_ERROR_KIND_CANCELED, wantCause: context.Canceled},
		{name: "Error: the public listener fails", fail: 0, wantKind: pb.ErrorKind_ERROR_KIND_INTERNAL, wantCause: closedErr},
		{name: "Error: the administration listener fails", fail: 1, wantKind: pb.ErrorKind_ERROR_KIND_INTERNAL, wantCause: closedErr},
	}

	for _, test := range tests {
		e := newLifeEnv(t, [2]bool{false, false}, [2]*binding{memory(), memory()})
		ctx, cancel := context.WithCancel(t.Context())
		t.Cleanup(cancel)
		served := e.do(func() error { return e.server.Serve(ctx) })
		conns := [2]*grpc.ClientConn{e.connect(0), e.connect(1)}
		for i, conn := range conns {
			err := outcome(t, e.call(t.Context(), conn, probeUnaryMethod, bearerOK), "TestServeEnds("+test.name+"): a call did not return")
			if err != nil {
				t.Fatalf("TestServeEnds(%s): endpoint %d: got err == %v, want err == nil", test.name, i, err)
			}
		}
		e.call(t.Context(), conns[0], holdUnaryMethod, bearerOK)
		e.call(t.Context(), conns[1], holdStreamMethod, bearerOK)
		for _, b := range e.holds {
			await(t, b.entered, "TestServeEnds("+test.name+"): a held handler was not entered")
		}

		if test.fail < 0 {
			cancel()
		} else {
			e.bindings[test.fail].buf.Close()
		}
		err := outcome(t, served, "TestServeEnds("+test.name+"): Serve did not return")
		// init's Serve wrapper returns this error to its caller, whose shutdown follows either way; the classification
		// and cause tell a requested stop from an endpoint failure.
		if !classified(err, test.wantKind, false, test.wantCause) {
			t.Errorf("TestServeEnds(%s): Serve: got err == %v, want a %v error wrapping %v", test.name, err, test.wantKind, test.wantCause)
		}
		// init shuts the application down once Serve returns, so neither endpoint may admit another call to it.
		for i, conn := range conns {
			for _, method := range []string{probeUnaryMethod, probeStreamMethod} {
				r := e.call(t.Context(), conn, method, bearerOK)
				if err := outcome(t, r, "TestServeEnds("+test.name+"): a refused call did not return"); !refusal(err) {
					t.Errorf("TestServeEnds(%s): endpoint %d, %s: got err == %v, want the refusal of a closed entry gate",
						test.name, i, method, err)
				}
			}
		}
		for i, b := range e.holds {
			if got := len(b.returned); got != 0 {
				t.Errorf("TestServeEnds(%s): endpoint %d's held handler returned %d times, want 0", test.name, i, got)
			}
		}
		closeHeld(t, e.server, "TestServeEnds("+test.name+")")
		closed := e.do(func() error { return e.server.Close(t.Context()) })
		for _, b := range e.holds {
			b.open()
		}
		if err := outcome(t, closed, "TestServeEnds("+test.name+"): Close did not return"); err != nil {
			t.Errorf("TestServeEnds(%s): Close: got err == %v, want err == nil", test.name, err)
		}
		for i, b := range e.holds {
			if got := len(b.returned); got != 1 {
				t.Errorf("TestServeEnds(%s): endpoint %d's held handler returned %d times before Close, want 1", test.name, i, got)
			}
		}
		for i, b := range e.bindings {
			if got := b.lis.closes.Load(); got != 1 {
				t.Errorf("TestServeEnds(%s): endpoint %d's listener was closed %d times, want 1", test.name, i, got)
			}
		}
	}
}

// TestServeFailureBeforeClose holds Serve, through a gated context, after it claimed startup and before it observes
// why it was woken, while both endpoints serve calls. A Close then finishes, alone or after one endpoint's listener
// failed and the failure woke Serve. When Close came alone, both it and the released Serve return nil. When the failure
// came first, the close operation, which collected it before Serve observed it, returns it, and Serve still returns it
// too: Close does not take Serve's answer.
func TestServeFailureBeforeClose(t *testing.T) {
	t.Parallel()

	gone := bufconn.Listen(1)
	gone.Close()
	_, closedErr := gone.Accept()

	tests := []struct {
		name string
		// fail is the endpoint whose in-memory listener is closed out of band before Close; when it is -1, none is.
		fail    int
		wantErr bool
	}{
		{name: "Success: Close while Serve is held", fail: -1},
		{name: "Error: the public listener fails before Close", fail: 0, wantErr: true},
		{name: "Error: the administration listener fails before Close", fail: 1, wantErr: true},
	}

	for _, test := range tests {
		e := newLifeEnv(t, [2]bool{true, true}, [2]*binding{memory(), memory()})
		hold := newBlocker(false)
		t.Cleanup(hold.open)
		served := e.do(func() error { return e.server.Serve(&gated{Context: t.Context(), hold: hold}) })
		await(t, hold.entered, "TestServeFailureBeforeClose("+test.name+"): Serve did not begin to wait")
		l := &e.server.life
		l.mu.Lock()
		wake := l.wake
		l.mu.Unlock()
		if wake == nil {
			t.Fatalf("TestServeFailureBeforeClose(%s): Serve was held before it claimed startup", test.name)
		}
		for i := range 2 {
			r := e.call(t.Context(), e.connect(i), probeUnaryMethod, bearerOK)
			if err := outcome(t, r, "TestServeFailureBeforeClose("+test.name+"): a call did not return"); err != nil {
				t.Fatalf("TestServeFailureBeforeClose(%s): endpoint %d: got err == %v, want err == nil", test.name, i, err)
			}
		}
		if test.fail >= 0 {
			e.bindings[test.fail].buf.Close()
			// Only a recorded failure or Close closes wake, and Close has not been called.
			await(t, wake, "TestServeFailureBeforeClose("+test.name+"): the failure did not wake Serve")
		}

		closed := e.do(func() error { return e.server.Close(t.Context()) })
		closeErr := outcome(t, closed, "TestServeFailureBeforeClose("+test.name+"): Close did not return while Serve was held")
		hold.open()
		serveErr := outcome(t, served, "TestServeFailureBeforeClose("+test.name+"): Serve did not return")
		// init's Serve wrapper returns Serve's error to its caller and bootstrap's stop reports Close's: each must name
		// an endpoint failure that came before Close, not the nil of a requested stop.
		for _, r := range []struct {
			call string
			err  error
		}{{call: "Close", err: closeErr}, {call: "Serve", err: serveErr}} {
			switch {
			case r.err == nil && test.wantErr:
				t.Errorf("TestServeFailureBeforeClose(%s): %s: got err == nil, want err != nil", test.name, r.call)
			case r.err != nil && !test.wantErr:
				t.Errorf("TestServeFailureBeforeClose(%s): %s: got err == %v, want err == nil", test.name, r.call, r.err)
			case r.err != nil && !classified(r.err, pb.ErrorKind_ERROR_KIND_INTERNAL, false, closedErr):
				t.Errorf("TestServeFailureBeforeClose(%s): %s: got err == %v, want an internal error wrapping %v",
					test.name, r.call, r.err, closedErr)
			}
		}
		for i, b := range e.bindings {
			if got := b.lis.closes.Load(); got != 1 {
				t.Errorf("TestServeFailureBeforeClose(%s): endpoint %d's listener was closed %d times, want 1", test.name, i, got)
			}
		}
	}
}

// TestServeBind fails one endpoint's bind. Serve returns the failure without serving either endpoint. When the
// administration bind fails, the public listener already bound is closed once and never served, and an error closing
// it is returned by Serve and, stably, by every Close.
func TestServeBind(t *testing.T) {
	t.Parallel()

	bindErr, closeErr := errors.New("bind failed"), errors.New("close failed")

	tests := []struct {
		name string
		// fail is the endpoint whose bind fails: 0 for the public and 1 for the administration endpoint.
		fail int
		// closeFails makes closing the public listener fail.
		closeFails   bool
		wantCloseErr bool
	}{
		{name: "Error: the public bind fails", fail: 0},
		{name: "Error: the administration bind fails", fail: 1},
		{name: "Error: the administration bind fails and closing the public listener fails", fail: 1, closeFails: true, wantCloseErr: true},
	}

	for _, test := range tests {
		bindings := [2]*binding{memory(), memory()}
		bindings[test.fail].err = bindErr
		if test.closeFails {
			bindings[0].closeErr = closeErr
		}
		e := newLifeEnv(t, [2]bool{true, true}, bindings)

		err := outcome(t, e.do(func() error { return e.server.Serve(t.Context()) }), "TestServeBind("+test.name+"): Serve did not return")
		if addr, err := e.server.PublicAddress(t.Context()); addr != "" || !errors.Is(err, bindErr) {
			t.Errorf("%s: a failed bind announced address %q, %v", test.name, addr, err)
		}
		// init's Serve wrapper returns this error to its caller: it must name the bind failure and keep the rollback's.
		if !classified(err, pb.ErrorKind_ERROR_KIND_INTERNAL, false, bindErr) || test.closeFails != errors.Is(err, closeErr) {
			t.Errorf("TestServeBind(%s): Serve: got err == %v, want an internal error wrapping the bind failure", test.name, err)
		}
		if got := e.acquisitions.Load(); got != int32(test.fail+1) {
			t.Errorf("TestServeBind(%s): %d binds, want %d", test.name, got, test.fail+1)
		}
		for range 2 {
			err := e.server.Close(t.Context())
			switch {
			case err == nil && test.wantCloseErr:
				t.Errorf("TestServeBind(%s): Close: got err == nil, want err != nil", test.name)
			case err != nil && !test.wantCloseErr:
				t.Errorf("TestServeBind(%s): Close: got err == %v, want err == nil", test.name, err)
			case err != nil && !classified(err, pb.ErrorKind_ERROR_KIND_INTERNAL, false, closeErr):
				// bootstrap's stop reports this error: it must keep the close failure of the rollback, which closed the
				// unserved public listener, though Serve returned it too.
				t.Errorf("TestServeBind(%s): Close: got err == %v, want an internal error wrapping the close failure", test.name, err)
			}
		}
		if test.fail == 1 {
			if lis := bindings[0].lis; lis.closes.Load() != 1 || lis.accepts.Load() != 0 {
				t.Errorf("TestServeBind(%s): the public listener was closed %d times and accepted %d times, want 1 and 0",
					test.name, lis.closes.Load(), lis.accepts.Load())
			}
		}
	}
}

// TestCloseDuringBind ends startup while the public bind is pending. A bind that honors cancellation ends when Close or
// the cancellation of Serve's context requests it, and binds nothing. One that ignores it keeps the close operation
// from finishing, so a Close with a live context waits until that context ends and returns its deadline error, and the
// listener the bind returns late, once released, is closed, and never served, before the Close already waiting
// succeeds. Either way, the administration endpoint is never bound.
func TestCloseDuringBind(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// cooperative makes the bind honor its context's cancellation; otherwise it returns a listener once released.
		cooperative bool
		// cancel ends startup by canceling Serve's context; otherwise Close ends it.
		cancel  bool
		wantErr bool
	}{
		{name: "Success: Close during a bind that ignores cancellation"},
		{name: "Success: Close during a bind that honors cancellation", cooperative: true},
		{name: "Error: Serve's context is canceled during a bind that honors cancellation", cooperative: true, cancel: true, wantErr: true},
	}

	for _, test := range tests {
		bindings := [2]*binding{memory(), memory()}
		hold := newBlocker(test.cooperative)
		bindings[0].hold = hold
		e := newLifeEnv(t, [2]bool{true, true}, bindings)
		ctx, cancel := context.WithCancel(t.Context())
		t.Cleanup(cancel)
		served := e.do(func() error { return e.server.Serve(ctx) })
		await(t, hold.entered, "TestCloseDuringBind("+test.name+"): the public bind did not start")

		var closed *result.Value[struct{}]
		if test.cancel {
			cancel()
		} else {
			closed = e.do(func() error { return e.server.Close(t.Context()) })
		}
		err := outcome(t, served, "TestCloseDuringBind("+test.name+"): Serve did not return")
		// init's Serve wrapper returns this error to its caller: nil says Close, not a failure, ended serving.
		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestCloseDuringBind(%s): Serve: got err == nil, want err != nil", test.name)
		case err != nil && !test.wantErr:
			t.Errorf("TestCloseDuringBind(%s): Serve: got err == %v, want err == nil", test.name, err)
		case err != nil && !classified(err, pb.ErrorKind_ERROR_KIND_CANCELED, false, context.Canceled):
			t.Errorf("TestCloseDuringBind(%s): Serve: got err == %v, want a cancellation", test.name, err)
		}
		if test.cooperative {
			if !receive(t, hold.returned, "TestCloseDuringBind("+test.name+"): the bind did not end") {
				t.Errorf("TestCloseDuringBind(%s): the bind ended without its context ending", test.name)
			}
		} else {
			// bootstrap's stop must see that the close operation still owns the bind that ignores cancellation.
			closeHeld(t, e.server, "TestCloseDuringBind("+test.name+")")
			hold.open()
		}
		if closed == nil {
			closed = e.do(func() error { return e.server.Close(t.Context()) })
		}
		if err := outcome(t, closed, "TestCloseDuringBind("+test.name+"): Close did not return"); err != nil {
			t.Errorf("TestCloseDuringBind(%s): Close: got err == %v, want err == nil", test.name, err)
		}
		if got := e.acquisitions.Load(); got != 1 {
			t.Errorf("TestCloseDuringBind(%s): %d binds, want 1", test.name, got)
		}
		lis := bindings[0].lis
		switch {
		case test.cooperative && lis != nil:
			t.Errorf("TestCloseDuringBind(%s): the canceled bind returned a listener", test.name)
		case !test.cooperative && (lis == nil || lis.closes.Load() != 1 || lis.accepts.Load() != 0):
			t.Errorf("TestCloseDuringBind(%s): the late listener was not closed exactly once without accepting", test.name)
		}
	}
}

// TestLifecycleMisuse makes lifecycle calls synchronously, without serving. StopAdmission and Close of the Server New
// returned succeed. The calls that a Server's state forbids each fail without binding anything, with a permanent error,
// so that its caller does not retry, except for a Serve whose context was already done, whose error is that context's.
func TestLifecycleMisuse(t *testing.T) {
	t.Parallel()

	canceled, cancel := context.WithCancel(t.Context())
	cancel()

	tests := []struct {
		name string
		// zero makes call on a zero Server rather than on the one New returned.
		zero bool
		// hold holds the public bind until its context ends.
		hold bool
		// prepare, if set, prepares the Server New returned before call.
		prepare func(t *testing.T, e *lifeEnv)
		call    func(s *Server, ctx context.Context) error
		// canceled makes call with a canceled context.
		canceled bool
		// wantAcquisitions is how many binds the Server has made after call.
		wantAcquisitions int32
		wantErr          bool
		wantKind         pb.ErrorKind
		wantPermanent    bool
		wantCause        error
	}{
		{name: "Success: StopAdmission of the Server New returned", call: (*Server).StopAdmission},
		{name: "Success: Close of the Server New returned", call: (*Server).Close},
		{
			name: "Error: Serve of a zero Server", zero: true, call: (*Server).Serve,
			wantErr: true, wantKind: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, wantPermanent: true,
		},
		{
			name: "Error: StopAdmission of a zero Server", zero: true, call: (*Server).StopAdmission,
			wantErr: true, wantKind: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, wantPermanent: true,
		},
		{
			name: "Error: Close of a zero Server", zero: true, call: (*Server).Close,
			wantErr: true, wantKind: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, wantPermanent: true,
		},
		{
			name: "Error: Serve after StopAdmission",
			prepare: func(t *testing.T, e *lifeEnv) {
				if err := e.server.StopAdmission(t.Context()); err != nil {
					t.Errorf("StopAdmission: got err == %v, want err == nil", err)
				}
			},
			call: (*Server).Serve, wantErr: true, wantKind: pb.ErrorKind_ERROR_KIND_PRECONDITION_FAILED, wantPermanent: true,
		},
		{
			name: "Error: Serve after Close",
			prepare: func(t *testing.T, e *lifeEnv) {
				if err := e.server.Close(t.Context()); err != nil {
					t.Errorf("Close: got err == %v, want err == nil", err)
				}
			},
			call: (*Server).Serve, wantErr: true, wantKind: pb.ErrorKind_ERROR_KIND_PRECONDITION_FAILED, wantPermanent: true,
		},
		{
			name: "Error: Serve after a Serve whose context was done",
			prepare: func(t *testing.T, e *lifeEnv) {
				if err := e.server.Serve(canceled); !classified(err, pb.ErrorKind_ERROR_KIND_CANCELED, false, context.Canceled) {
					t.Errorf("Serve: got err == %v, want a cancellation", err)
				}
			},
			call: (*Server).Serve, wantErr: true, wantKind: pb.ErrorKind_ERROR_KIND_PRECONDITION_FAILED, wantPermanent: true,
		},
		{
			name: "Error: Serve while another Serve binds", hold: true,
			prepare: func(t *testing.T, e *lifeEnv) {
				e.do(func() error { return e.server.Serve(t.Context()) })
				await(t, e.bindings[0].hold.entered, "the first Serve did not bind")
			},
			call: (*Server).Serve, wantAcquisitions: 1, wantErr: true, wantKind: pb.ErrorKind_ERROR_KIND_PRECONDITION_FAILED,
			wantPermanent: true,
		},
		{
			name: "Error: Serve with a done context", call: (*Server).Serve, canceled: true,
			wantErr: true, wantKind: pb.ErrorKind_ERROR_KIND_CANCELED, wantCause: context.Canceled,
		},
	}

	for _, test := range tests {
		bindings := [2]*binding{memory(), memory()}
		if test.hold {
			bindings[0].hold = newBlocker(true)
		}
		e := newLifeEnv(t, [2]bool{true, true}, bindings)
		if test.prepare != nil {
			test.prepare(t, e)
		}
		s, ctx := e.server, t.Context()
		if test.zero {
			s = &Server{}
		}
		if test.canceled {
			ctx = canceled
		}

		err := test.call(s, ctx)
		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestLifecycleMisuse(%s): got err == nil, want err != nil", test.name)
		case err != nil && !test.wantErr:
			t.Errorf("TestLifecycleMisuse(%s): got err == %v, want err == nil", test.name, err)
		case err != nil && !classified(err, test.wantKind, test.wantPermanent, test.wantCause):
			// Lifecycle owners such as init never retry a permanent misuse, but stop on a done context's own error.
			t.Errorf("TestLifecycleMisuse(%s): got err == %v, want a %v error with permanent == %t",
				test.name, err, test.wantKind, test.wantPermanent)
		}
		if got := e.acquisitions.Load(); got != test.wantAcquisitions {
			t.Errorf("TestLifecycleMisuse(%s): %d binds, want %d", test.name, got, test.wantAcquisitions)
		}
	}
}

// TestCloseCancels holds one call on one endpoint on a blocker that ignores cancellation, in its handler or its
// authentication, and one call on the other endpoint in a handler that honors cancellation. Canceling the held call's
// client returns at once while the server still runs the call. Close then cancels the other endpoint's handler even
// though the held call keeps its own endpoint's stop waiting. Until the held call is released, every Close returns a
// typed cancellation or deadline error: the first, whose canceled context did not keep it from starting the one close
// operation, and a later one whose live context ended while it waited. A concurrent Close succeeds once the held call
// is released, with both listeners closed once, and so does every later Close.
func TestCloseCancels(t *testing.T) {
	t.Parallel()

	canceled, cancel := context.WithCancel(t.Context())
	cancel()

	tests := []struct {
		name string
		// held and heldMethod are the endpoint and method of the call that a blocker ignoring cancellation holds: in
		// its authentication if auth is set, and in a Hold handler otherwise.
		held       int
		heldMethod string
		auth       bool
		// otherMethod is the method of the call that a Hold handler honoring cancellation holds on the other endpoint.
		otherMethod string
	}{
		{name: "Success: a held public unary handler", held: 0, heldMethod: holdUnaryMethod, otherMethod: holdStreamMethod},
		{name: "Success: a held administration stream handler", held: 1, heldMethod: holdStreamMethod, otherMethod: holdUnaryMethod},
		{
			name: "Success: a held public stream authentication", held: 0, heldMethod: probeStreamMethod, auth: true,
			otherMethod: holdUnaryMethod,
		},
		{
			name: "Success: a held administration unary authentication", held: 1, heldMethod: probeUnaryMethod, auth: true,
			otherMethod: holdStreamMethod,
		},
	}

	for _, test := range tests {
		other := 1 - test.held
		var cooperative [2]bool
		cooperative[other] = true
		e := newLifeEnv(t, cooperative, [2]*binding{memory(), memory()})
		served := e.do(func() error { return e.server.Serve(t.Context()) })
		conns := [2]*grpc.ClientConn{e.connect(0), e.connect(1)}
		held, authorization := e.holds[test.held], bearerOK
		if test.auth {
			held, authorization = e.authHold, bearerHold
		}
		heldCtx, cancelHeld := context.WithCancel(t.Context())
		t.Cleanup(cancelHeld)
		heldCall := e.call(heldCtx, conns[test.held], test.heldMethod, authorization)
		e.call(t.Context(), conns[other], test.otherMethod, bearerOK)
		await(t, held.entered, "TestCloseCancels("+test.name+"): the held call did not reach its blocker")
		await(t, e.holds[other].entered, "TestCloseCancels("+test.name+"): the other call's handler was not entered")

		cancelHeld()
		// The client's cancellation branch sees Canceled at once, while the server still runs the call.
		err := outcome(t, heldCall, "TestCloseCancels("+test.name+"): the canceled call did not return")
		if status.Code(err) != codes.Canceled {
			t.Errorf("TestCloseCancels(%s): the canceled call: got err == %v, want code %v", test.name, err, codes.Canceled)
		}
		if got := len(held.returned); got != 0 {
			t.Errorf("TestCloseCancels(%s): the held call returned %d times before Close, want 0", test.name, got)
		}

		// bootstrap's stop must see that closing has not finished, even when its own context ended first.
		if err := e.server.Close(canceled); !classified(err, pb.ErrorKind_ERROR_KIND_CANCELED, false, context.Canceled) {
			t.Errorf("TestCloseCancels(%s): Close with a canceled context: got err == %v, want a cancellation", test.name, err)
		}
		closed := e.do(func() error { return e.server.Close(t.Context()) })
		if !receive(t, e.holds[other].returned, "TestCloseCancels("+test.name+"): the other endpoint's handler did not return") {
			t.Errorf("TestCloseCancels(%s): the other endpoint's handler returned without its context ending", test.name)
		}
		if got := len(held.returned); got != 0 {
			t.Errorf("TestCloseCancels(%s): the held call returned %d times before it was released, want 0", test.name, got)
		}
		if err := outcome(t, served, "TestCloseCancels("+test.name+"): Serve did not return"); err != nil {
			t.Errorf("TestCloseCancels(%s): Serve: got err == %v, want err == nil", test.name, err)
		}
		closeHeld(t, e.server, "TestCloseCancels("+test.name+")")
		// The Close already waiting can return only once the operation finishes, which the held call still prevents.
		if _, _, done := chans.TryGet(closed.Done()); done {
			t.Errorf("TestCloseCancels(%s): Close returned while a call was held", test.name)
		}

		held.open()
		if err := outcome(t, closed, "TestCloseCancels("+test.name+"): Close did not return"); err != nil {
			t.Errorf("TestCloseCancels(%s): Close: got err == %v, want err == nil", test.name, err)
		}
		if got := len(held.returned); got != 1 {
			t.Errorf("TestCloseCancels(%s): the held call returned %d times before Close, want 1", test.name, got)
		}
		for i, b := range e.bindings {
			if got := b.lis.closes.Load(); got != 1 {
				t.Errorf("TestCloseCancels(%s): endpoint %d's listener was closed %d times, want 1", test.name, i, got)
			}
		}
		if err := e.server.Close(canceled); err != nil {
			t.Errorf("TestCloseCancels(%s): Close with a canceled context after closing: got err == %v, want err == nil",
				test.name, err)
		}
	}
}
