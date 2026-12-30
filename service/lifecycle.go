package service

import (
	"fmt"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/values/chans"
	"github.com/gostdlib/base/values/generics/result"
)

// errShutdown is the cause with which Shutdown cancels the context of every call the Application admitted.
var errShutdown = errors.New("the application is shutting down")

// lifecycle is the admission and shutdown state of an Application. Its zero value admits nothing: compose opens it
// only once every dependency has been built, and the first Shutdown closes it permanently. mu guards every field but
// owned, which compose writes before it opens admission and nothing changes afterward. mu is held only for
// bookkeeping, never across a dependency call, a cancellation, a job submission or a wait.
type lifecycle struct {
	mu sync.Mutex
	// open records that compose built every dependency.
	open bool
	// shut records that Shutdown began. It is permanent: no call is admitted after it.
	shut bool
	// next is the registration number of the next admitted call.
	next uint64
	// calls are the cancellation functions of the admitted calls that have not yet left, by registration number.
	calls map[uint64]context.CancelCauseFunc
	// idle, created by the first Shutdown, is closed once no admitted call remains. It is nil before Shutdown and once
	// it has been closed.
	idle chan struct{}
	// closing is the one shutdown operation, created by the first Shutdown. Its result is set only once the operation
	// has returned.
	closing *result.Value[struct{}]
	// owned are the teardown steps of the dependencies the Application acquired.
	owned owned
}

// owned holds the teardown step of each dependency an Application acquired, and nil for each it did not. compose sets
// a step from the concrete result of a constructor only once that constructor has succeeded, so no step holds a nil
// resource behind a non-nil interface or method value.
type owned struct {
	// maintenance, query and mutation shut down the frontends: each stops its frontend's work and returns once that
	// work has returned.
	maintenance, query, mutation func(context.Context) error
	// cluster, engine, cache and catalog close the backends, which teardown closes in that order.
	cluster, engine, cache, catalog func(context.Context) error
}

// step is one teardown step: run shuts down or closes the dependency that name describes.
type step struct {
	name string
	run  func(context.Context) error
}

// enter admits a full-database call, refusing restricted frontends before touching a dependency.
func (a *Application) enter(ctx context.Context) (context.Context, func(), error) {
	call, leave, err := a.enterCatalog(ctx)
	if err == nil && (a.catalogOnly || a.projection != nil) {
		leave()
		return ctx, nil, errors.E(ctx, errors.CatRequest, errors.TypeUnsupportedOperation,
			errors.Join(errors.New("operation is unavailable in this frontend"), errors.ErrPermanent))
	}
	return call, leave, err
}

// enterCatalog admits one call in any profile. It returns the context the call must use in place of ctx, which
// Shutdown cancels with errShutdown, and leave, which the caller must call once every piece of work the call owns
// has returned. A nil Application or one New did not return is a permanent InvalidArgument error, one that Shutdown
// has begun to shut down is the retryable error of [refused], and otherwise a ctx already done is a CatRequest
// TypeCanceled or TypeDeadlineExceeded error, in that precedence. An error admits nothing, returns ctx and a nil
// leave, and touches no dependency.
func (a *Application) enterCatalog(ctx context.Context) (context.Context, func(), error) {
	if a == nil {
		return ctx, nil, unopened(ctx, "a call")
	}
	l := &a.life
	l.mu.Lock()
	switch {
	case !l.open:
		l.mu.Unlock()
		return ctx, nil, unopened(ctx, "a call")
	case l.shut:
		l.mu.Unlock()
		return ctx, nil, refused(ctx)
	case ctx.Err() != nil:
		l.mu.Unlock()
		return ctx, nil, contextError(ctx, ctx.Err())
	}
	call, cancel := context.WithCancelCause(ctx)
	id := l.next
	l.next++
	if l.calls == nil {
		l.calls = map[uint64]context.CancelCauseFunc{}
	}
	l.calls[id] = cancel
	l.mu.Unlock()
	return call, func() { l.leave(id) }, nil
}

// leave ends the admitted call id: it forgets the call, closes idle if Shutdown has begun and no admitted call
// remains, and then releases the call's context. Leaving a call twice does nothing the second time.
func (l *lifecycle) leave(id uint64) {
	l.mu.Lock()
	cancel, ok := l.calls[id]
	delete(l.calls, id)
	if l.shut && len(l.calls) == 0 && l.idle != nil {
		close(l.idle)
		l.idle = nil
	}
	l.mu.Unlock()
	if ok {
		cancel(nil)
	}
}

// Shutdown shuts the Application down: it closes admission, cancels every call the Application admitted and then
// waits for the Application's one shutdown operation. The first Shutdown starts that operation, even when its ctx is
// already done, on context.Pool(ctx).Default(), never on a Limited pool that ctx carries, so the operation holds no
// slot of the caller's while it waits; every Shutdown, concurrent or later, waits for the same operation and none
// starts another or repeats it. Cancellation of ctx does not cancel the operation.
//
// Once Shutdown begins, every call that enters the Application, including one the transport admitted earlier that is
// still being authenticated, is refused with a retryable CatResource/TypeTemporaryUnavailable error before it touches
// any dependency, and admission never reopens. The context of every call admitted earlier is canceled with a cause
// saying that the application is shutting down.
//
// The operation first shuts down the maintenance, query and mutation frontends, each on its own Default pool job and
// all of them at once, so a frontend that does not return cannot delay the shutdown of another, and joins those jobs.
// It then waits for every admitted call to return. Only once all of that has succeeded does it close the cluster
// manager, the engine, the cache and the catalog, in that order, each only after the one before it closed. When a
// frontend fails to shut down, the operation closes nothing; when a close fails, it closes nothing after it. Neither
// failure shows that work using the remaining dependencies stopped, so they stay open, admission stays closed, and
// nothing retries the operation. It cannot preempt work that ignores cancellation, so it finishes only once that work
// returns. It aborts no transaction and releases no publication protection that its holder does not release itself.
//
// Shutdown returns the operation's result only once the operation has finished and ctx is not done: nil, once every
// frontend has shut down, every admitted call has returned and every dependency has closed, or else either the joined
// failures of the frontends or the failure of the first close that failed, each wrapping its cause as that dependency
// classified it. Every such Shutdown returns the same result. If ctx is done, even once the operation has finished,
// Shutdown returns a CatRequest TypeCanceled or TypeDeadlineExceeded error wrapping ctx's error and claims nothing
// about the operation, which continues; call Shutdown again to wait for it. A nil Application, or one New did not
// return, is a permanent InvalidArgument error and starts nothing.
func (a *Application) Shutdown(ctx context.Context) error {
	if a == nil {
		return unopened(ctx, "shutdown")
	}
	l := &a.life
	l.mu.Lock()
	if !l.open {
		l.mu.Unlock()
		return unopened(ctx, "shutdown")
	}
	op, first := l.closing, l.closing == nil
	var cancels []context.CancelCauseFunc
	var idle chan struct{}
	if first {
		op = result.New[struct{}]()
		l.closing, l.shut = op, true
		idle = make(chan struct{})
		if len(l.calls) == 0 {
			close(idle)
		} else {
			l.idle = idle
		}
		for _, cancel := range l.calls {
			cancels = append(cancels, cancel)
		}
	}
	l.mu.Unlock()

	if first {
		for _, cancel := range cancels {
			cancel(errShutdown)
		}
		bg := context.WithoutCancel(ctx)
		if !context.Pool(ctx).Default().Submit(bg, func() { op.Set(struct{}{}, teardown(bg, l.owned, idle)) }) {
			op.Set(struct{}{}, errors.E(ctx, errors.CatInternal, errors.TypeInternal,
				errors.New("the worker pool declined the application shutdown operation, so nothing was shut down or closed"),
			))
		}
	}
	// op.Done is only ever closed, so the wait ends with chans.ResultClosed once the operation finishes, or with
	// chans.ResultCtxDone once ctx is done first. A ctx done by the time the wait ends takes precedence even when the
	// operation has finished: such a caller learns only that its own wait ended.
	if _, r := chans.Get(ctx, op.Done()); r != chans.ResultClosed || ctx.Err() != nil {
		return contextError(ctx, fmt.Errorf("waiting for the application to shut down: %w", ctx.Err()))
	}
	_, err := op.Wait(context.WithoutCancel(ctx))
	return err
}

// closePartial releases what compose acquired before it failed with primary, under the rules of Shutdown's operation:
// it shuts down the frontends acquired, all at once, joins them and, only if every one succeeded, closes the backends
// acquired in Shutdown's order, stopping at the first failure. compose never opened admission, so no call is waited
// for. Cancellation of ctx does not interrupt it. It returns primary, which is not nil, joined with every cleanup
// failure, so both stay visible.
func (a *Application) closePartial(ctx context.Context, primary error) error {
	ctx = context.WithoutCancel(ctx)
	if err := quiesce(ctx, a.life.owned); err != nil {
		return errors.Join(primary, err)
	}
	return errors.Join(primary, closeBackends(ctx, a.life.owned))
}

// teardown is Shutdown's operation, which runs once on a Default pool job whose last act publishes its result. It
// shuts down o's frontends with quiesce, waits for idle to close once that succeeds and only then closes o's backends
// with closeBackends. It returns the frontends' failures without waiting or closing anything, and otherwise the result
// of closeBackends.
func teardown(ctx context.Context, o owned, idle <-chan struct{}) error {
	if err := quiesce(ctx, o); err != nil {
		return err
	}
	<-idle
	return closeBackends(ctx, o)
}

// quiesce shuts down every frontend o holds, each on its own job of context.Pool(ctx).Default() and all of them at
// once, joins those jobs and returns their failures, joined, each naming its frontend.
func quiesce(ctx context.Context, o owned) error {
	g := context.Pool(ctx).Default().Group()
	for _, s := range []step{{"maintenance", o.maintenance}, {"query", o.query}, {"mutation", o.mutation}} {
		if s.run == nil {
			continue
		}
		g.Go(ctx, func(ctx context.Context) error {
			if err := s.run(ctx); err != nil {
				return fmt.Errorf("shutting down the %s frontend: %w", s.name, err)
			}
			return nil
		})
	}
	return join(ctx, &g)
}

// closeBackends closes every backend o holds, one after another, in the order cluster manager, engine, cache and
// catalog. It stops at the first failure, which it returns naming its backend, and closes nothing after it.
func closeBackends(ctx context.Context, o owned) error {
	for _, s := range []step{{"cluster manager", o.cluster}, {"engine", o.engine}, {"cache", o.cache}, {"catalog", o.catalog}} {
		if s.run == nil {
			continue
		}
		if err := s.run(ctx); err != nil {
			return fmt.Errorf("closing the %s: %w", s.name, err)
		}
	}
	return nil
}

// join waits for every job g ran to return and returns their errors, joined so that their causes stay visible. The
// pool that runs quiesce's jobs declines none, because their context is never done.
func join(ctx context.Context, g *sync.Group) error {
	err := g.Wait(ctx)
	if errs, ok := errors.AsType[*sync.Errors](err); ok {
		return errs.Joined()
	}
	return err
}

// unopened returns the permanent InvalidArgument error of what, a call or a shutdown, on an Application that New did
// not return.
func unopened(ctx context.Context, what string) error {
	return errors.ErrInvalidArgument(ctx, fmt.Errorf("%s of an application that New did not return", what))
}

// refused returns the retryable CatResource/TypeTemporaryUnavailable error of a call that an Application refuses
// because Shutdown has begun.
func refused(ctx context.Context) error {
	return errors.E(ctx, errors.CatResource, errors.TypeTemporaryUnavailable,
		errors.New("the application is shutting down and admits no calls"), errors.WithLogLevel(errors.LevelWarn),
	)
}

// contextError classifies err, which wraps the error of a done context, keeping it as the cause: a CatRequest
// TypeDeadlineExceeded error for a deadline and a CatRequest TypeCanceled error otherwise.
func contextError(ctx context.Context, err error) error {
	if errors.Is(err, context.DeadlineExceeded) {
		return errors.E(ctx, errors.CatRequest, errors.TypeDeadlineExceeded, err)
	}
	return errors.E(ctx, errors.CatRequest, errors.TypeCanceled, err)
}
