package transport

import (
	"fmt"
	"net"
	"sync/atomic"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/values/chans"
	"github.com/gostdlib/base/values/generics/result"
	"google.golang.org/grpc"
)

// lifecycle is the state that Serve, StopAdmission and Close share. Its zero value admits calls and has started
// nothing. mu guards every field but refusing, which is read on every call's entry without it. mu is held only for
// bookkeeping and for submitting a job to the unlimited Default pool, never across listener I/O, a grpc.Server's Serve
// or Stop, or a join.
type lifecycle struct {
	// refusing is the entry gate of both endpoints: once set, which is permanent, every call that enters is refused
	// before authentication.
	refusing atomic.Bool

	mu sync.Mutex
	// started records that Serve claimed startup, which it does once.
	started bool
	// halted records that Serve returned or Close began: no endpoint is served after it, and a listener bound after it
	// is released instead.
	halted bool
	// wake, created by Serve's claim, is closed once, when woken is set, to end Serve's wait.
	wake  chan struct{}
	woken bool
	// cancel cancels the context of the startup job, requesting that a pending bind end. It is nil until startup
	// begins.
	cancel context.CancelFunc
	// listeners are every listener bound, in bind order. Each is closed at most once, through its own Close.
	listeners []*listener
	// address is the bound public address once both listeners have been acquired and serving jobs submitted.
	address string
	// bound is closed when address is available or admission stops, including before any Serve.
	bound     chan struct{}
	boundOnce sync.Once
	// faults are the unexpected bind and serving failures in the order they were recorded. reported counts those that
	// Serve returned, all it had observed, and only Serve sets it, so the close operation, which returns the faults
	// Serve had not returned when it collected them, never takes Serve's answer.
	faults   []error
	reported int
	// startup runs the one startup job and serving runs the two endpoints' grpc.Server.Serve jobs. Jobs are added only
	// under mu before halted is set, and only the close operation joins them.
	startup, serving sync.Group
	// closing is the one close operation, created by the first Close. Its result is set only once the operation has
	// joined and released everything the Server owns.
	closing *result.Value[struct{}]
}

// Serve binds the public endpoint's TCP address and then the administration endpoint's, and once both are bound
// serves each on its gRPC server. It returns once it observes that ctx is done, that either bind or either endpoint's
// serving failed unexpectedly, or that Close began.
//
// Before it returns, Serve closes admission to both endpoints, as StopAdmission does, and requests that a pending bind
// end. It does not wait for calls already admitted, for their authentication or handlers, or for the startup and
// serving jobs, and it neither cancels calls nor closes listeners or connections: the Server keeps owning all of them,
// and a call admitted before Serve returned may still run, so the caller can shut the application down before it
// calls Close. A Server must always be closed, whatever Serve returns.
//
// Serve's result depends on the state it observes then, not on which event came first, in this precedence. When bind
// or serving failures have been recorded, it returns them, CatInternal/TypeInternal, joined, wrapping their causes,
// even when Close began, or finished, before Serve observed them; a failure of the second bind also includes any error
// from closing the first endpoint's listener, which Close may then report again. Otherwise, when Close has begun,
// Serve returns nil, and otherwise ctx is done, and it returns a CatRequest TypeCanceled or TypeDeadlineExceeded error
// wrapping ctx's error. A ctx already done when Serve is called binds nothing. None of these errors is permanent, but
// no Server can serve twice: a second Serve, or a Serve after StopAdmission or Close, is a permanent
// CatRequest/TypePreconditionFailed error, and a Server New did not return is a permanent InvalidArgument error.
//
// The startup job and the serving jobs run on context.Pool(ctx).Default(), never on a Limited pool ctx carries, and
// cancellation of ctx does not cancel them.
func (s *Server) Serve(ctx context.Context) error {
	if s == nil || s.public == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("serve of a transport server that New did not return"))
	}
	l := &s.life
	l.mu.Lock()
	switch {
	case l.started:
		l.mu.Unlock()
		return misuse(ctx, "the transport server was already served")
	case l.closing != nil || l.refusing.Load():
		l.mu.Unlock()
		return misuse(ctx, "the transport server stopped admitting calls before it was served")
	}
	l.started = true
	wake := make(chan struct{})
	l.wake = wake
	if ctx.Err() == nil {
		startCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
		l.cancel = cancel
		pool := context.Pool(ctx).Default()
		l.startup.Pool, l.serving.Pool = pool, pool
		l.startup.Go(context.WithoutCancel(ctx), func(context.Context) error {
			s.start(startCtx)
			return nil
		})
	}
	l.mu.Unlock()

	// wake is only ever closed, so the wait ends with chans.ResultClosed once Serve is woken and with
	// chans.ResultCtxDone once ctx is done first. Either way the state read below decides the result: a failure or
	// Close may have been recorded by then even when ctx ended first.
	chans.Get(ctx, wake)

	l.refusing.Store(true)
	l.signalBound()
	l.mu.Lock()
	l.halted = true
	err := errors.Join(l.faults...)
	l.reported = len(l.faults)
	closed := l.closing != nil
	cancel := l.cancel
	l.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	switch {
	case err != nil:
		return err
	case closed:
		return nil
	}
	return contextError(ctx, ctx.Err())
}

// PublicAddress waits until [Server.Serve] has bound both endpoints and submitted their serving jobs. It returns the
// public listener's actual address, including an OS-selected port, not the configured address. This observation
// guarantees neither ongoing admission nor successful authentication. The caller's cancellation affects only its
// wait. If admission has stopped it returns an observed serving fault, or a precondition error if none was recorded.
func (s *Server) PublicAddress(ctx context.Context) (string, error) {
	if s == nil || s.public == nil {
		return "", errors.ErrInvalidArgument(ctx, errors.New("address of a transport server that New did not return"))
	}
	l := &s.life
	chans.Get(ctx, l.bound)
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return "", contextError(ctx, err)
	}
	if l.refusing.Load() {
		if err := errors.Join(l.faults...); err != nil {
			return "", err
		}
		return "", misuse(ctx, "the transport server is no longer admitting calls")
	}
	return l.address, nil
}

// signalBound wakes all public-address waiters, without changing Serve's own wake state.
func (l *lifecycle) signalBound() {
	l.boundOnce.Do(func() { close(l.bound) })
}

// StopAdmission closes admission to both endpoints, permanently: each unary or streaming call that enters either
// endpoint afterward, including on a connection already open, is refused before authentication with a retryable
// CatResource/TypeTemporaryUnavailable status, and a later Serve fails. It returns nil, even when ctx is already
// done, and may be called any number of times.
//
// A call that entered before StopAdmission, even one still authenticating, is not refused, canceled or waited for: it
// may finish authenticating and run its handler afterward. StopAdmission is only this entry gate. It does not stop
// listeners or accept connections, fence writes or authorize anything; Close cancels and joins admitted calls. A
// Server New did not return is a permanent InvalidArgument error.
func (s *Server) StopAdmission(ctx context.Context) error {
	if s == nil || s.public == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("stopping admission of a transport server that New did not return"))
	}
	s.life.refusing.Store(true)
	s.life.signalBound()
	return nil
}

// Close closes admission, as StopAdmission does, wakes Serve and requests that a pending bind end, then waits for the
// Server's one close operation. The first Close starts that operation, even when its ctx is already done, on
// context.Pool(ctx).Default(); every Close, concurrent or later, waits for the same operation and none repeats it.
//
// The operation stops both gRPC servers concurrently, so a handler that ignores cancellation on one endpoint does not
// delay cancellation of the other: each stop closes the endpoint's listener and connections, which cancels the
// contexts of its admitted calls, and waits for every one of its authentications and handlers to return. It then
// joins the startup job, including a bind that ignores cancellation, the stops and the serving jobs, and closes every
// listener bound, including one bound late, each at most once. Nothing can preempt work that ignores cancellation, so
// the operation finishes only when that work returns.
//
// Close returns the operation's result only once it has finished: nil when every job has returned and every listener
// has closed, or else, joined, the errors of closing listeners, including those the gRPC servers ignore, and every
// bind or serving failure that Serve had not returned when the operation, after joining every job, collected them.
// Close does not take a failure from Serve: when the operation collects a failure before Serve observes it, both
// report it. Every Close returns the same result. If ctx is done first, Close returns a CatRequest TypeCanceled or
// TypeDeadlineExceeded error wrapping ctx's error, and the operation continues, still owning everything; call Close
// again to wait for it. A Server New did not return is a permanent InvalidArgument error.
func (s *Server) Close(ctx context.Context) error {
	if s == nil || s.public == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("close of a transport server that New did not return"))
	}
	l := &s.life
	l.refusing.Store(true)
	l.signalBound()
	l.mu.Lock()
	op, first := l.closing, l.closing == nil
	var cancel context.CancelFunc
	if first {
		op = result.New[struct{}]()
		l.closing, l.halted, cancel = op, true, l.cancel
		l.wakeLocked()
	}
	l.mu.Unlock()

	if first {
		if cancel != nil {
			cancel()
		}
		bg := context.WithoutCancel(ctx)
		if !context.Pool(ctx).Default().Submit(bg, func() { op.Set(struct{}{}, s.shutdown(bg)) }) {
			op.Set(struct{}{}, errors.E(ctx, errors.CatInternal, errors.TypeInternal,
				errors.New("the worker pool declined the transport close operation, so the gRPC servers were not stopped"),
			))
		}
	}
	if _, r := chans.Get(ctx, op.Done()); r != chans.ResultClosed {
		return contextError(ctx, fmt.Errorf("the transport server is still closing: %w", ctx.Err()))
	}
	_, err := op.Wait(context.WithoutCancel(ctx))
	return err
}

// shutdown is the close operation, which Close runs once on a Default pool job whose last act publishes its result. It
// stops both gRPC servers on their own jobs, joins the startup job, the stops and the serving jobs in that order, then
// closes every listener bound and returns the joined errors of closing them and every fault Serve had not returned,
// leaving Serve's reporting position to Serve. Close set halted before shutdown began, so no job is added to a group
// it joins.
func (s *Server) shutdown(ctx context.Context) error {
	l := &s.life
	stops := context.Pool(ctx).Default().Group()
	for _, srv := range []*grpc.Server{s.public, s.admin} {
		stops.Go(ctx, func(context.Context) error {
			srv.Stop()
			return nil
		})
	}
	errs := []error{join(ctx, &l.startup), join(ctx, &stops), join(ctx, &l.serving)}

	l.mu.Lock()
	listeners := l.listeners
	errs = append(errs, l.faults[l.reported:]...)
	l.mu.Unlock()
	if err := release(listeners); err != nil {
		errs = append(errs, errors.E(ctx, errors.CatInternal, errors.TypeInternal, fmt.Errorf("closing the transport listeners: %w", err)))
	}
	return errors.Join(errs...)
}

// start is the startup job. It binds the public endpoint's address and then the administration endpoint's with ctx,
// which halting cancels, and serves both on serving jobs unless startup halted meanwhile. The Server owns each listener
// as soon as it is bound. When a bind fails, start closes the listener already bound and records the failure, unless
// it is the cancellation halting requested; when startup halted, start closes every listener it bound and serves
// neither. Close later reports the errors of those closes, which each listener retains.
func (s *Server) start(ctx context.Context) {
	l := &s.life
	endpoints := [2]struct {
		name, address string
		server        *grpc.Server
	}{{"public", s.args.PublicEndpoint, s.public}, {"administration", s.args.AdminEndpoint, s.admin}}
	var bound []*listener
	for _, e := range endpoints {
		lis, err := s.listen(ctx, "tcp", e.address)
		if err != nil {
			rollback := release(bound)
			if ctx.Err() == nil || !errors.Is(err, context.Canceled) {
				s.fail(errors.E(ctx, errors.CatInternal, errors.TypeInternal,
					fmt.Errorf("binding the %s endpoint %s: %w", e.name, e.address, errors.Join(err, rollback)),
				))
			}
			return
		}
		bound = append(bound, &listener{Listener: lis})
		if !l.adopt(bound[len(bound)-1]) {
			_ = release(bound) // Close reports the errors the listeners retain.
			return
		}
	}

	addr := bound[0].Addr().String()
	l.mu.Lock()
	halted := l.halted
	if !halted {
		for i, e := range endpoints {
			l.serving.Go(context.WithoutCancel(ctx), func(context.Context) error {
				s.serve(ctx, e.name, e.server, bound[i])
				return nil
			})
		}
		l.address = addr
		l.signalBound()
	}
	l.mu.Unlock()
	if halted {
		_ = release(bound) // Close reports the errors the listeners retain.
	}
}

// serve is a serving job: it serves lis on srv until srv stops. A Serve error other than the stop Close requests is
// recorded with fail. grpc.Server.Serve closes lis before it returns, but it neither closes the endpoint's connections
// nor waits for their handlers, which Close's stop of srv does.
func (s *Server) serve(ctx context.Context, name string, srv *grpc.Server, lis net.Listener) {
	if err := srv.Serve(lis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
		s.fail(errors.E(ctx, errors.CatInternal, errors.TypeInternal, fmt.Errorf("serving the %s endpoint: %w", name, err)))
	}
}

// fail records err, an unexpected bind or serving failure, closes admission and wakes Serve, which returns err unless
// it returned before err was recorded. Close returns err unless Serve returned it before the close operation collected
// the faults.
func (s *Server) fail(err error) {
	l := &s.life
	l.refusing.Store(true)
	l.mu.Lock()
	defer l.mu.Unlock()
	l.faults = append(l.faults, err)
	l.signalBound()
	l.wakeLocked()
}

// adopt makes the Server own lis, so Close closes it, and reports whether startup may continue: false once startup
// halted, when the caller must close what it bound.
func (l *lifecycle) adopt(lis *listener) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.listeners = append(l.listeners, lis)
	return !l.halted
}

// wakeLocked ends Serve's wait, if Serve has claimed startup and its wait has not already been ended. l.mu must be
// held.
func (l *lifecycle) wakeLocked() {
	if l.wake != nil && !l.woken {
		close(l.wake)
		l.woken = true
	}
}

// listener is a bound listener that is closed at most once. The gRPC server, a startup rollback and Close may each
// close it: the first close closes the bound listener, and every close, concurrent or later, returns that close's
// error once it has finished, so Close can report an error the gRPC server ignores.
type listener struct {
	net.Listener
	once sync.Once
	err  error
}

// Close closes the bound listener on the first call and returns that close's error on every call.
func (l *listener) Close() error {
	l.once.Do(func() { l.err = l.Listener.Close() })
	return l.err
}

// release closes every listener of ls and returns their close errors, joined.
func release(ls []*listener) error {
	var errs []error
	for _, l := range ls {
		errs = append(errs, l.Close())
	}
	return errors.Join(errs...)
}

// join waits for every job g ran to return and returns their errors, joined so that their causes stay visible. The
// lifecycle's jobs record failures with fail and return nil, and their pool declines none, so join returns nil unless
// that changes.
func join(ctx context.Context, g *sync.Group) error {
	err := g.Wait(ctx)
	if errs, ok := errors.AsType[*sync.Errors](err); ok {
		return errs.Joined()
	}
	return err
}

// refused returns the retryable error of a call refused because the Server is not admitting calls.
func refused(ctx context.Context) error {
	return errors.E(ctx, errors.CatResource, errors.TypeTemporaryUnavailable,
		errors.New("the server is not admitting calls"), errors.WithLogLevel(errors.LevelWarn),
	)
}

// misuse returns the permanent CatRequest/TypePreconditionFailed error of a lifecycle call that the Server's state
// forbids, for reason.
func misuse(ctx context.Context, reason string) error {
	return errors.E(ctx, errors.CatRequest, errors.TypePreconditionFailed, errors.Join(errors.New(reason), errors.ErrPermanent))
}

// contextError classifies err, the error of a done context, keeping it as the cause: a CatRequest TypeDeadlineExceeded
// error for a deadline and a CatRequest TypeCanceled error otherwise.
func contextError(ctx context.Context, err error) error {
	if errors.Is(err, context.DeadlineExceeded) {
		return errors.E(ctx, errors.CatRequest, errors.TypeDeadlineExceeded, err)
	}
	return errors.E(ctx, errors.CatRequest, errors.TypeCanceled, err)
}
