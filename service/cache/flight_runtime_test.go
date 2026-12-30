package cache

import (
	"crypto/sha256"
	"fmt"
	"slices"
	"testing"
	"time"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/staging"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/concurrency/worker"
	"github.com/gostdlib/base/values/chans"
	"github.com/gostdlib/base/values/generics/result"
)

const (
	// bound is the longest that a test waits to observe any one step of a probe's fixed schedule, and the lifetime of
	// each probe's producer context: a failsafe that turns a lost signal or a stuck gate into a reported failure rather
	// than a hung test, not a timing claim. A probe's joins of its own work are not bounded by it.
	bound = 20 * time.Second
	// fanout is the most open handles of every entry that a probe builds.
	fanout = 2
)

// errNotRun reports that a build's job never ran, because the producer pool declined it or the producer context ended
// before the pool ran it, so that the build never touched its File.
var errNotRun = errors.New("a build's job never ran")

// probe is one fixed, test-only composition of the actual pinned [sync.Flight], keyed by complete object keys, with
// the real sealed-file [entry]. The callback of each call that the Flight runs submits its one build, a [newEntry] of
// one staged File, as a job to the Limited pool that all of the probe's builds share, joins that job and returns the
// build's outcome, so that callers share only a borrowed *entry, never a handle. The probe owns every File that add
// gives it until newEntry succeeds with it, and every entry that a build returns, and it disposes of neither while a
// call's result is outstanding or a job may still use it. It is not a cache, a production coalescer or a
// registration, authorization or root provider, and its counts are its own fixed fixture's, not instance-wide limits.
// Only the test goroutine calls its methods; the Flight's own goroutines run its callbacks and its Limited pool its
// builds' jobs.
type probe struct {
	// flight is the actual Flight whose results carry borrowed entries.
	flight sync.Flight[model.ObjectKey, *entry]
	// ctx is the producer context: a child of the test's context, never a caller's, that ends after bound or at close.
	// Every job is submitted, and every build seals and verifies, under it; the probe keeps it for exactly that
	// lifetime.
	ctx context.Context
	// cancel ends ctx.
	cancel context.CancelFunc
	// pool is the Limited pool that runs every build's job. It is apart from the Default pool, on which only
	// TestFlightCancel and TestFlightCapacity run their callers, and TestFlightCapacity its control work, as jobs.
	pool *worker.Pool
	// builds are the builds that add returned, in order.
	builds []*build
	// waiters are the results of the calls that call made, in order.
	waiters []*waiter

	// mu guards the fields below and every build's ran.
	mu sync.Mutex
	// active is the count of builds running now.
	active int
	// peak is the most builds that have run at once.
	peak int
}

// newProbe returns an empty probe whose producer context is a child of ctx, the test's context, that ends after
// bound, and whose builds run on a fresh Limited pool of slots concurrent jobs over ctx's pool. Its caller must call
// [probe.close] on every path.
func newProbe(ctx context.Context, slots int) *probe {
	pctx, cancel := context.WithTimeout(ctx, bound)
	return &probe{ctx: pctx, cancel: cancel, pool: context.Pool(ctx).Limited(ctx, "", slots)}
}

// build is one fixed construction of an entry by a probe: the seal and verification of one staged File against one
// object reference, whose job runs at most once, on the probe's Limited pool, and only through its Flight callback,
// which joins that job before it returns.
type build struct {
	// file is the staged File to seal, or the zero File for a build that its test expects to join another call and
	// never run.
	file staging.File
	// object is the reference whose complete key the build's call uses and that file must hold.
	object model.ObjectRef
	// out holds the build's one outcome: the new entry, which the probe then owns, or the error after which the probe
	// still owns file. It is set exactly once, before the build's callback returns, if that callback runs, and never
	// otherwise.
	out *result.Value[*entry]
	// entered, for a gated build, receives one value once the build is held. It is buffered, so the send never
	// blocks.
	entered chan struct{}
	// proceed, unless nil, is closed to release the held build.
	proceed chan struct{}
	// released reports that proceed is closed. Only the test goroutine reads or sets it.
	released bool
	// ran reports that the build's callback has run. The probe's mu guards it.
	ran bool
}

// add returns a new build of the probe that seals f and verifies it against object; a gated build is held, once it
// runs, until release. The probe owns f's cleanup from then on, whether or not the build runs: a test passes the zero
// File only for a build that it expects to join another call.
func (p *probe) add(f staging.File, object model.ObjectRef, gated bool) *build {
	b := &build{file: f, object: object, out: result.New[*entry]()}
	if gated {
		b.entered, b.proceed = make(chan struct{}, 1), make(chan struct{})
	}
	p.builds = append(p.builds, b)
	return b
}

// call makes one Flight call of b's complete key, whose callback, if the Flight runs it rather than joining an earlier
// call of that key, runs b, and returns the call's single result. Each build is passed to call at most once. The
// Flight ignores the context that call passes it.
func (p *probe) call(b *build) *waiter {
	key := model.NewObjectKey(b.object.Location, b.object.Digest)
	w := &waiter{ch: p.flight.DoChan(p.ctx, key, p.produce(b))}
	p.waiters = append(p.waiters, w)
	return w
}

// produce returns b's Flight callback. The callback records that b ran, submits b's job to the Limited pool through
// a Group of its own and joins that job with the Group's Wait, which ignores cancellation, before it returns b's
// outcome. No job of b's therefore still uses b's File, or holds an entry that b's outcome lacks, once any caller can
// receive b's result, and the outcome stays the probe's. If the pool declined the job, or the producer context ended
// before the pool ran it, the job never touched b's File, and the callback sets b's outcome itself to [errNotRun]
// joined with every cause that the Group recorded; otherwise the job set it. Either way b's outcome is set exactly
// once before the callback returns it. The callback never calls the testing API, whose failure could end the
// Flight's goroutine without sending its results.
func (p *probe) produce(b *build) func() (*entry, error) {
	return func() (*entry, error) {
		p.mu.Lock()
		b.ran = true
		p.mu.Unlock()
		g := p.pool.Group()
		g.Go(p.ctx, func(context.Context) error {
			p.run(b)
			return nil
		})
		if err := g.Wait(p.ctx); !b.settled() {
			b.out.Set(nil, unrun(err))
		}
		return b.outcome(p.ctx)
	}
}

// unrun returns the outcome of a build whose job never ran, given err, the error of the Group's Wait that joined that
// job: errNotRun joined with every cause that the Group recorded, such as the producer context's cause. A Group's
// error matches only itself, so unrun joins the causes that [sync.Errors.Joined] exposes rather than err itself.
func unrun(err error) error {
	var causes *sync.Errors
	if errors.As(err, &causes) {
		err = causes.Joined()
	}
	return errors.Join(errNotRun, err)
}

// run is b's job on the Limited pool. It counts b as running, holds a gated b until release or the end of the
// producer context, calls newEntry under that context and sets b's outcome. A hold that ends with the context needs no
// branch of its own, since newEntry then refuses the ended context before it seals b's File.
func (p *probe) run(b *build) {
	p.mu.Lock()
	p.active++
	p.peak = max(p.peak, p.active)
	p.mu.Unlock()
	if b.proceed != nil {
		b.entered <- struct{}{}
		_, _ = chans.Get(p.ctx, b.proceed)
	}
	e, err := newEntry(p.ctx, entryArgs{File: b.file, Object: b.object, Handles: fanout, Buffer: make([]byte, fetchChunk)})
	p.mu.Lock()
	p.active--
	p.mu.Unlock()
	b.out.Set(e, err)
}

// release closes every proceed that is still open, releasing every held build. It may be called more than once.
func (p *probe) release() {
	for _, b := range p.builds {
		b.release()
	}
}

// release closes b's proceed unless b is not gated or proceed is already closed, releasing b if it is held, and
// leaves every other build's gate as it is. It may be called more than once.
func (b *build) release() {
	if b.proceed != nil && !b.released {
		close(b.proceed)
		b.released = true
	}
}

// ran reports whether b's callback has run.
func (p *probe) ran(b *build) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return b.ran
}

// counts returns the count of the probe's builds running now and the most that have run at once.
func (p *probe) counts() (active, peak int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.active, p.peak
}

// drain releases every held build and then joins the single result of every call whose result no caller has
// received, so that no result is left unaccounted for. Since every callback joins its job before it returns, and a
// call's result is sent only once the callback that it ran or joined has returned, no build's job still runs once
// drain returns, and the outcome of every build whose callback ran is set. Each entry that drain receives is a borrow:
// it acquires and evicts nothing. It must run only once no job receives from the probe's results any longer.
func (p *probe) drain() {
	p.release()
	for _, w := range p.waiters {
		w.join()
	}
}

// clean drains the probe and then disposes of the outcome of every build whose callback ran: it evicts each entry,
// which then cleans its File up once no handle pins it, and closes the File of each failed build that has one. After
// the drain nothing that clean disposes of is still used by a job or borrowed by an outstanding result, and clean
// leaves nothing to the test's fallback cleanup. Eviction and Close ignore ctx's cancellation, so a ctx that has
// already ended disposes of everything too. clean may be called more than once, and it returns every failure, joined.
func (p *probe) clean(ctx context.Context) error {
	p.drain()
	var errs []error
	for i, b := range p.builds {
		if !p.ran(b) {
			continue
		}
		e, err := b.outcome(ctx)
		switch {
		case err == nil:
			err = e.evict(ctx)
		case b.file != (staging.File{}):
			err = b.file.Close(ctx)
		default:
			err = nil
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("build %d: %w", i, err))
		}
	}
	return errors.Join(errs...)
}

// close ends the probe on any path, even under a ctx that has already ended. It ends the producer context first, so
// that every held or later job refuses to seal its File and every job that the pool has not started never runs, then
// cleans as clean does, whose drain releases every held build and joins every outstanding result, and finally closes
// the File of every build whose callback never ran. Its success shows that every call's result was received, every
// accepted job was joined and every File and entry that the probe owned was disposed of, though an entry's File is
// removed only once its last handle closes. It does not show that the Flight's own goroutines have returned from
// their final steps after sending their results.
func (p *probe) close(ctx context.Context) error {
	p.cancel()
	errs := []error{p.clean(ctx)}
	for i, b := range p.builds {
		if p.ran(b) || b.file == (staging.File{}) {
			continue
		}
		if err := b.file.Close(ctx); err != nil {
			errs = append(errs, fmt.Errorf("build %d: %w", i, err))
		}
	}
	return errors.Join(errs...)
}

// settled reports, without waiting, whether b's outcome is set.
func (b *build) settled() bool {
	_, _, closed := chans.TryGet(b.out.Done())
	return closed
}

// outcome joins b's outcome: it waits, regardless of ctx's cancellation and without a bound, until the outcome is set,
// and returns it. b's callback sets the outcome before it returns, so outcome returns at once for a build whose
// callback has run and whose call's result has been received; for a build whose callback never runs, it never
// returns, so a caller first checks that b ran.
func (b *build) outcome(ctx context.Context) (*entry, error) {
	// A context that cannot end lets Wait choose only the outcome.
	return b.out.Wait(context.WithoutCancel(ctx))
}

// waiter is the single result of one Flight call. Its channel is never closed and receives exactly one value, so its
// owner receives from it once and never ranges over it.
type waiter struct {
	// ch is the call's result channel.
	ch <-chan sync.FlightResult[*entry]
	// res is the received result. Its Val, unless nil, is a borrow of an entry that the probe owns.
	res sync.FlightResult[*entry]
	// received reports that res holds the call's result.
	received bool
}

// receive makes one receive of w's result under ctx, records any result that it receives, including a
// ResultOKCanceled one, which carries the value, and returns the receive's outcome. It must not be called once w has
// received.
func (w *waiter) receive(ctx context.Context) chans.Result {
	v, r := chans.Get(ctx, w.ch)
	if r.OK() {
		w.res, w.received = v, true
	}
	return r
}

// await receives w's result, waiting at most bound, and returns an error if none arrived; a result that did not arrive
// is left for a later join. It must not be called once w has received.
func (w *waiter) await(ctx context.Context) error {
	wait, cancel := context.WithTimeout(ctx, bound)
	defer cancel()
	if r := w.receive(wait); !r.OK() {
		return fmt.Errorf("no Flight result within %v: %v", bound, r)
	}
	return nil
}

// join records w's result unless w has already received it, waiting for it without a bound. The result arrives once
// the callback of w's call, or of the call that it joined, has returned, which a probe's release and the end of its
// producer context let every callback do; only the test process's timeout bounds a join that never ends. It must not
// run while a job receives w's result.
func (w *waiter) join() {
	if !w.received {
		w.res, w.received = <-w.ch, true
	}
}

// signaled waits at most bound for one value from ch and returns an error if none arrived.
func signaled(ctx context.Context, ch <-chan struct{}) error {
	wait, cancel := context.WithTimeout(ctx, bound)
	defer cancel()
	if _, r := chans.Get(wait, ch); !r.OK() {
		return fmt.Errorf("no signal within %v: %v", bound, r)
	}
	return nil
}

// pinned returns e's count of open handles and whether it is evicted, read under its lock.
func pinned(e *entry) (pins int, evicted bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.pins, e.evicted
}

// retired returns nil if e refuses an acquisition under ctx with an evicted entry's permanent InvalidArgument error,
// on which a retry loop stops, so that a borrower of a retired entry makes a fresh call rather than waiting on it. It
// closes any handle that e grants instead, so that no pin is left behind.
func retired(ctx context.Context, e *entry) error {
	h, err := e.acquire(ctx)
	if h != nil {
		return errors.Join(errors.New("an evicted entry granted a handle"), h.Close())
	}
	if errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT || !errors.Is(err, errors.ErrPermanent) {
		return fmt.Errorf("acquire after eviction got err == %v, want permanent InvalidArgument", err)
	}
	return nil
}

// party is one caller of a probe's Flight, run as a job on the Default pool: it receives its call's single result
// under its own context and, if that result carries an entry, acquires its own handle under the same context. Its
// fields other than ended are read only after its job is joined.
type party struct {
	// w is the call whose result the party receives.
	w *waiter
	// ctx is the party's own bounded context, independent of the producer's and of every other party's.
	ctx context.Context
	// ended receives one value once the party's receive has returned. It is buffered, so the send never blocks.
	ended chan struct{}
	// got is the outcome of the party's receive.
	got chans.Result
	// h is the party's own handle, or nil if it got none.
	h Handle
	// err is why the party got no handle: its receive's failure, its result's error or its acquire's refusal.
	err error
}

// newParty returns a party that receives w's result and acquires under ctx, its own context.
func newParty(ctx context.Context, w *waiter) *party {
	return &party{w: w, ctx: ctx, ended: make(chan struct{}, 1)}
}

// run receives the party's result, signals ended and, if the result carries an entry, acquires the party's own handle.
// It ignores its job's context, since the party's own governs both steps, and records every outcome for the test to
// judge, returning an error only for a result that carries neither an entry nor an error.
func (pt *party) run(context.Context) error {
	pt.got = pt.w.receive(pt.ctx)
	pt.ended <- struct{}{}
	switch {
	case !pt.got.OK():
		pt.err = fmt.Errorf("the receive ended without a result: %v", pt.got)
	case pt.w.res.Err != nil:
		pt.err = pt.w.res.Err
	case pt.w.res.Val == nil:
		return errors.New("a Flight result carried neither an entry nor an error")
	default:
		pt.h, pt.err = pt.w.res.Val.acquire(pt.ctx)
	}
	return nil
}

// TestFlightKey checks that the actual Flight shares one build only between calls of one complete key. A second call
// of the same location and expected digest, registered while the first call's build is held, joins that build and
// borrows its one verified entry, from which each caller acquires its own handle, while a second call that changes
// only the location, or only the expected digest, runs a build of its own; a wrong expected digest fails that build's
// own verification rather than borrowing the first call's entry. Closing one handle and evicting leave every other
// handle reading, an evicted entry grants no handle again, and a File is removed and its whole ceiling released only
// when its entry's last handle closes.
func TestFlightKey(t *testing.T) {
	t.Parallel()
	content := data(300, 'k')
	same := refTo(content)
	moved := same
	moved.Location = "az://account/container/data/./part-1.parquet"
	wrong := same
	wrong.Digest = sha256.Sum256(data(300, 'w'))
	tests := []struct {
		name string
		// other is the object of the second call, made while the build of the first call, of same, is held.
		other model.ObjectRef
		// wantShared reports that the second call joins the first call's build rather than running its own.
		wantShared bool
		wantErr    bool
	}{
		{name: "Success: the same complete key shares one build", other: same, wantShared: true},
		{name: "Success: another location runs a build of its own", other: moved},
		{name: "Error: another expected digest runs a build of its own that fails verification", other: wrong, wantErr: true},
	}
	for _, test := range tests {
		dir, l := scratch(t), ledger(t)
		// A joining call's build never runs, so it gets no File.
		files := []staging.File{staged(t, dir, l, content), {}}
		if !test.wantShared {
			files[1] = staged(t, dir, l, content)
		}
		p := newProbe(t.Context(), 1)
		first, second := p.add(files[0], same, true), p.add(files[1], test.other, false)
		a := p.call(first)
		if err := signaled(t.Context(), first.entered); err != nil {
			t.Errorf("TestFlightKey(%s): the first build was not held: %v", test.name, err)
			if err := p.close(t.Context()); err != nil {
				t.Errorf("TestFlightKey(%s): %v", test.name, err)
			}
			continue
		}
		b := p.call(second)
		p.release()
		for _, w := range []*waiter{a, b} {
			if err := w.await(t.Context()); err != nil {
				t.Errorf("TestFlightKey(%s): %v", test.name, err)
			}
		}
		// A result that did not arrive in time is joined here, so that the checks below see every result.
		p.drain()

		if !p.ran(first) || p.ran(second) == test.wantShared {
			t.Errorf("TestFlightKey(%s): got the first build run == %t and the second == %t, want true and %t",
				test.name, p.ran(first), p.ran(second), !test.wantShared)
		}
		if a.res.Shared != test.wantShared || b.res.Shared != test.wantShared {
			t.Errorf("TestFlightKey(%s): got Shared == %t and %t, want %t", test.name, a.res.Shared, b.res.Shared, test.wantShared)
		}
		if a.res.Err != nil || a.res.Val == nil {
			t.Errorf("TestFlightKey(%s): the first call got an entry == %t, err == %v, want an entry",
				test.name, a.res.Val != nil, a.res.Err)
		}
		if (b.res.Err != nil) != test.wantErr || (b.res.Val == nil) != test.wantErr {
			t.Errorf("TestFlightKey(%s): the second call got an entry == %t, err == %v, wantErr == %t",
				test.name, b.res.Val != nil, b.res.Err, test.wantErr)
		}
		if (b.res.Val == a.res.Val) != test.wantShared {
			t.Errorf("TestFlightKey(%s): got the first call's entry for the second == %t, want %t",
				test.name, b.res.Val == a.res.Val, test.wantShared)
		}
		if test.wantErr {
			// The second call gets its own build's verification failure, on which a retry loop stops, not a refusal or
			// cancellation of the producer, which are not permanent and after which a caller may retry.
			err := b.res.Err
			if errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_OBJECT_UNAVAILABLE || !errors.Is(err, errors.ErrPermanent) {
				t.Errorf("TestFlightKey(%s): got the second call's err == %v, want permanent ObjectUnavailable", test.name, err)
			}
		}

		// Each caller that got an entry acquires its own handle, which reads the verified bytes.
		var hs []Handle
		for _, w := range []*waiter{a, b} {
			if w.res.Val == nil {
				continue
			}
			h, err := w.res.Val.acquire(t.Context())
			if err != nil {
				t.Errorf("TestFlightKey(%s): acquire: %v", test.name, err)
				continue
			}
			if err := readable(h, content); err != nil {
				t.Errorf("TestFlightKey(%s): %v", test.name, err)
			}
			hs = append(hs, h)
		}
		// Closing the first handle and evicting every entry keep each other handle's File, with its whole ceiling,
		// and that handle reading, while no evicted entry grants a handle again.
		rest := hs
		if len(hs) > 0 {
			if err := hs[0].Close(); err != nil {
				t.Errorf("TestFlightKey(%s): Close: %v", test.name, err)
			}
			rest = hs[1:]
		}
		if err := p.clean(t.Context()); err != nil {
			t.Errorf("TestFlightKey(%s): %v", test.name, err)
		}
		for _, w := range []*waiter{a, b} {
			if w.res.Val == nil {
				continue
			}
			if err := retired(t.Context(), w.res.Val); err != nil {
				t.Errorf("TestFlightKey(%s): %v", test.name, err)
			}
		}
		want := slices.Repeat([]string{string(content)}, len(rest))
		if got, err := stages(dir); err != nil || !slices.Equal(got, want) {
			t.Errorf("TestFlightKey(%s): after eviction got staging files %q (%v), want %q", test.name, got, err, want)
		}
		if err := unreserved(t.Context(), l, capacity-int64(len(rest))*ceiling); err != nil {
			t.Errorf("TestFlightKey(%s): after eviction: %v", test.name, err)
		}
		for _, h := range rest {
			if err := errors.Join(readable(h, content), h.Close()); err != nil {
				t.Errorf("TestFlightKey(%s): %v", test.name, err)
			}
		}
		// The last handle's Close has cleaned every File up, before any fallback cleanup could.
		if got, err := stages(dir); err != nil || len(got) != 0 {
			t.Errorf("TestFlightKey(%s): got staging files %q (%v), want none", test.name, got, err)
		}
		if err := unreserved(t.Context(), l, capacity); err != nil {
			t.Errorf("TestFlightKey(%s): %v", test.name, err)
		}
		if err := p.close(t.Context()); err != nil {
			t.Errorf("TestFlightKey(%s): %v", test.name, err)
		}
	}
}

// TestFlightCancel checks that each caller of one shared build waits under its own context, apart from the producer's
// and every other caller's. The first caller, whose call starts the build, is canceled either while the build is
// held, when its receive ends with nothing while the producer context stays live, or once its result is buffered,
// when its receive returns that result as ResultOKCanceled and its own acquire is refused. Either way it gets no
// handle, its result's entry is a borrow that is received and accounted for but neither acquired nor evicted, and the
// other caller reads the verified bytes through its own handle; a first caller that stays live gets its own handle
// too. No pin or reservation is lost.
func TestFlightCancel(t *testing.T) {
	t.Parallel()
	content := data(300, 'c')
	object := refTo(content)
	tests := []struct {
		name string
		// ready reports that the first caller receives only once its result is buffered, after the second caller has
		// received; otherwise it receives while the build is held.
		ready bool
		// want is the outcome of the first caller's receive. The first caller is canceled unless want is ResultOK.
		want chans.Result
		// wantErr reports that the first caller gets no handle.
		wantErr bool
	}{
		{name: "Success: a live caller whose result is buffered gets its own handle", ready: true, want: chans.ResultOK},
		{name: "Error: a caller canceled while the build is held receives nothing", want: chans.ResultCtxDone, wantErr: true},
		{
			name:  "Error: a caller canceled once its result is buffered receives a borrow but gets no handle",
			ready: true, want: chans.ResultOKCanceled, wantErr: true,
		},
	}
	for _, test := range tests {
		dir, l := scratch(t), ledger(t)
		f := staged(t, dir, l, content)
		p := newProbe(t.Context(), 1)
		first, dup := p.add(f, object, true), p.add(staging.File{}, object, false)
		a := p.call(first)
		if err := signaled(t.Context(), first.entered); err != nil {
			t.Errorf("TestFlightCancel(%s): the build was not held: %v", test.name, err)
			if err := p.close(t.Context()); err != nil {
				t.Errorf("TestFlightCancel(%s): %v", test.name, err)
			}
			continue
		}
		b := p.call(dup)
		// Each caller's context is its own and bounded, so that the join below ends on every path.
		actx, cancelA := context.WithTimeout(t.Context(), bound)
		bctx, cancelB := context.WithTimeout(t.Context(), bound)
		subject, sibling := newParty(actx, a), newParty(bctx, b)
		g := context.Pool(t.Context()).Default().Group()
		g.Go(t.Context(), sibling.run)
		if !test.ready {
			g.Go(t.Context(), subject.run)
			cancelA()
			if err := signaled(t.Context(), subject.ended); err != nil {
				t.Errorf("TestFlightCancel(%s): the canceled caller's receive did not end while the build was held: %v", test.name, err)
			}
			// The producer context is not the canceled caller's, and the build is still held.
			if err := p.ctx.Err(); err != nil || first.settled() {
				t.Errorf("TestFlightCancel(%s): got the producer context's err == %v and the build settled == %t, want neither",
					test.name, err, first.settled())
			}
		}
		p.release()
		if test.ready {
			if err := signaled(t.Context(), sibling.ended); err != nil {
				t.Errorf("TestFlightCancel(%s): the second caller's receive did not end: %v", test.name, err)
			}
			// The pinned Flight sends a call's results in registration order, so once the second caller has received,
			// the first caller's result is buffered; this checks that precondition of the receive below.
			if n := len(a.ch); n != 1 {
				t.Errorf("TestFlightCancel(%s): got %d buffered results for the first caller, want 1", test.name, n)
			}
			if test.want != chans.ResultOK {
				cancelA()
			}
			g.Go(t.Context(), subject.run)
		}
		err := g.Wait(t.Context())
		cancelA()
		cancelB()
		if err != nil {
			t.Errorf("TestFlightCancel(%s): %v", test.name, err)
		}

		if subject.got != test.want || (subject.err != nil) != test.wantErr || (subject.h == nil) != test.wantErr {
			t.Errorf("TestFlightCancel(%s): the first caller got %v, a handle == %t, err == %v, want %v and wantErr == %t",
				test.name, subject.got, subject.h != nil, subject.err, test.want, test.wantErr)
		}
		if test.want == chans.ResultOKCanceled {
			// The refusal is the caller's own cancellation, not an evicted entry's permanent InvalidArgument:
			// accounting for its borrow did not retire the entry that the other caller still reads.
			if kind := errors.Details(subject.err).GetKind(); kind != pb.ErrorKind_ERROR_KIND_CANCELED {
				t.Errorf("TestFlightCancel(%s): got the first caller's acquire refused as %v, want Canceled", test.name, kind)
			}
		}
		if sibling.got != chans.ResultOK || sibling.err != nil || sibling.h == nil {
			t.Errorf("TestFlightCancel(%s): the second caller got %v, a handle == %t, err == %v, want its own handle",
				test.name, sibling.got, sibling.h != nil, sibling.err)
		}
		// A first caller whose receive got nothing leaves its result buffered; it is joined here and accounted for, and
		// the build's outcome, which its callback set before returning, is then final.
		p.drain()
		e, err := first.outcome(t.Context())
		if err != nil {
			t.Errorf("TestFlightCancel(%s): the build failed: %v", test.name, err)
		}
		for i, w := range []*waiter{a, b} {
			if w.res.Val != e || w.res.Err != nil || !w.res.Shared {
				t.Errorf("TestFlightCancel(%s): caller %d got the build's entry == %t, err == %v, Shared == %t, want the shared entry",
					test.name, i, w.res.Val == e, w.res.Err, w.res.Shared)
			}
		}
		var hs []Handle
		for _, pt := range []*party{sibling, subject} {
			if pt.h == nil {
				continue
			}
			if err := readable(pt.h, content); err != nil {
				t.Errorf("TestFlightCancel(%s): %v", test.name, err)
			}
			hs = append(hs, pt.h)
		}
		// Every pin is an open handle's, the entry is not evicted, and its File keeps its whole ceiling.
		if e != nil {
			if pins, evicted := pinned(e); pins != len(hs) || evicted {
				t.Errorf("TestFlightCancel(%s): got %d pins and evicted == %t, want %d and false", test.name, pins, evicted, len(hs))
			}
		}
		if got, err := stages(dir); err != nil || !slices.Equal(got, []string{string(content)}) {
			t.Errorf("TestFlightCancel(%s): got staging files %q (%v), want one", test.name, got, err)
		}
		if err := unreserved(t.Context(), l, capacity-ceiling); err != nil {
			t.Errorf("TestFlightCancel(%s): %v", test.name, err)
		}
		for _, h := range hs {
			if err := h.Close(); err != nil {
				t.Errorf("TestFlightCancel(%s): Close: %v", test.name, err)
			}
		}
		// With every result received and every handle closed, the probe's eviction cleans the File up.
		if err := p.close(t.Context()); err != nil {
			t.Errorf("TestFlightCancel(%s): %v", test.name, err)
		}
		if got, err := stages(dir); err != nil || len(got) != 0 {
			t.Errorf("TestFlightCancel(%s): got staging files %q (%v), want none", test.name, got, err)
		}
		if err := unreserved(t.Context(), l, capacity); err != nil {
			t.Errorf("TestFlightCancel(%s): %v", test.name, err)
		}
	}
}

// TestFlightCapacity checks that the probe's builds hold only its own Limited pool, apart from the Default pool on
// which its callers wait: while the first of two calls of distinct keys holds its build in one of the pool's slots,
// the only one when the pool has one, each caller's job starts and a whole other entry's lifecycle finishes on the
// Default pool, and no build settles. With one slot the two builds then run one at a time, and with two both are held
// at once, so the probe's count of its own running builds observes the limit. That count is the fixed fixture's, not
// a bound on Flight.DoChan, whose own goroutines are not bounded.
func TestFlightCapacity(t *testing.T) {
	t.Parallel()
	contents := [][]byte{data(300, 'a'), data(300, 'b')}
	tests := []struct {
		name string
		// slots is the count of concurrent builds of the Limited pool.
		slots int
		// wantPeak is the most builds that run at once.
		wantPeak int
	}{
		{name: "Success: one slot runs the two builds one at a time", slots: 1, wantPeak: 1},
		{name: "Success: two slots hold both builds at once", slots: 2, wantPeak: 2},
	}
	for _, test := range tests {
		dir, odir := scratch(t), scratch(t)
		l, ol := ledger(t), ledger(t)
		files := make([]staging.File, len(contents))
		for i, c := range contents {
			files[i] = staged(t, dir, l, c)
		}
		p := newProbe(t.Context(), test.slots)
		bs := make([]*build, len(contents))
		ws := make([]*waiter, len(contents))
		for i, c := range contents {
			bs[i] = p.add(files[i], refTo(c), true)
			ws[i] = p.call(bs[i])
			// Each build that has a slot is held before the next call, so that the first holds the only slot of one.
			if i < test.slots {
				if err := signaled(t.Context(), bs[i].entered); err != nil {
					t.Errorf("TestFlightCapacity(%s): build %d was not held: %v", test.name, i, err)
				}
			}
		}

		// Each caller's job and the control job run on the Default pool while the first build is held.
		parked, finished := make(chan struct{}, len(ws)), make(chan struct{}, 1)
		parties := make([]*party, len(ws))
		cancels := make([]context.CancelFunc, len(ws))
		g := context.Pool(t.Context()).Default().Group()
		for i, w := range ws {
			var own context.Context
			own, cancels[i] = context.WithTimeout(t.Context(), bound)
			parties[i] = newParty(own, w)
			g.Go(t.Context(), func(ctx context.Context) error {
				parked <- struct{}{}
				return parties[i].run(ctx)
			})
		}
		g.Go(t.Context(), func(ctx context.Context) error {
			err := lifecycle(ctx, odir, ol)
			finished <- struct{}{}
			return err
		})
		for range ws {
			if err := signaled(t.Context(), parked); err != nil {
				t.Errorf("TestFlightCapacity(%s): a caller's job did not start while the first build was held: %v", test.name, err)
			}
		}
		if err := signaled(t.Context(), finished); err != nil {
			t.Errorf("TestFlightCapacity(%s): another entry's lifecycle did not finish while the first build was held: %v", test.name, err)
		}
		// The first build still holds its slot, the only one when the pool has one, so that progress needed no slot.
		if err := p.ctx.Err(); err != nil {
			t.Errorf("TestFlightCapacity(%s): the producer context ended: %v", test.name, err)
		}
		for i, b := range bs {
			if b.settled() {
				t.Errorf("TestFlightCapacity(%s): build %d settled while the first build was held", test.name, i)
			}
		}
		p.release()
		err := g.Wait(t.Context())
		for _, cancel := range cancels {
			cancel()
		}
		if err != nil {
			t.Errorf("TestFlightCapacity(%s): %v", test.name, err)
		}

		for i, pt := range parties {
			if pt.got != chans.ResultOK || pt.err != nil || pt.h == nil || pt.w.res.Shared {
				t.Errorf("TestFlightCapacity(%s): caller %d got %v, a handle == %t, err == %v, Shared == %t, want its own unshared handle",
					test.name, i, pt.got, pt.h != nil, pt.err, pt.w.res.Shared)
			}
			if pt.h != nil {
				if err := errors.Join(readable(pt.h, contents[i]), pt.h.Close()); err != nil {
					t.Errorf("TestFlightCapacity(%s): caller %d: %v", test.name, i, err)
				}
			}
		}
		for i, b := range bs {
			if !p.ran(b) {
				t.Errorf("TestFlightCapacity(%s): build %d never ran", test.name, i)
			}
		}
		if active, peak := p.counts(); active != 0 || peak != test.wantPeak {
			t.Errorf("TestFlightCapacity(%s): got %d builds running and at most %d at once, want 0 and %d",
				test.name, active, peak, test.wantPeak)
		}
		if err := p.close(t.Context()); err != nil {
			t.Errorf("TestFlightCapacity(%s): %v", test.name, err)
		}
		for _, d := range []string{dir, odir} {
			if got, err := stages(d); err != nil || len(got) != 0 {
				t.Errorf("TestFlightCapacity(%s): got staging files %q (%v) in %s, want none", test.name, got, err, d)
			}
		}
		if err := errors.Join(unreserved(t.Context(), l, capacity), unreserved(t.Context(), ol, capacity)); err != nil {
			t.Errorf("TestFlightCapacity(%s): %v", test.name, err)
		}
	}
}

// TestFlightRecovery checks that a finished shared build leaves nothing behind in the Flight: once both of its callers
// have its result and the probe has disposed of its outcome, a fresh call of the same complete key runs a fresh build
// of a newly staged File that holds the object's bytes. When the shared build fails verification, both callers get
// its failure and no entry, and that failure is not kept as a cached absence. When it succeeds, its entry is evicted
// and cleaned up once both callers' handles have closed, and the fresh build is a caller-driven cold reconstruction of
// a new entry, not a cache index's loss and recovery.
func TestFlightRecovery(t *testing.T) {
	t.Parallel()
	content := data(300, 'r')
	object := refTo(content)
	tests := []struct {
		name string
		// stored is the content of the shared build's File.
		stored  []byte
		wantErr bool
	}{
		{name: "Success: an evicted entry is rebuilt cold from a fresh File", stored: content},
		{name: "Error: a failed shared build leaves no entry, and a fresh build succeeds", stored: data(300, 'x'), wantErr: true},
	}
	for _, test := range tests {
		dir, l := scratch(t), ledger(t)
		old, fresh := staged(t, dir, l, test.stored), staged(t, dir, l, content)
		p := newProbe(t.Context(), 1)
		first, dup, again := p.add(old, object, true), p.add(staging.File{}, object, false), p.add(fresh, object, false)
		a := p.call(first)
		if err := signaled(t.Context(), first.entered); err != nil {
			t.Errorf("TestFlightRecovery(%s): the shared build was not held: %v", test.name, err)
			if err := p.close(t.Context()); err != nil {
				t.Errorf("TestFlightRecovery(%s): %v", test.name, err)
			}
			continue
		}
		b := p.call(dup)
		p.release()
		for _, w := range []*waiter{a, b} {
			if err := w.await(t.Context()); err != nil {
				t.Errorf("TestFlightRecovery(%s): %v", test.name, err)
			}
		}
		// A result that did not arrive in time is joined here, so that every result is accounted for and the shared
		// build's outcome, which its callback set before returning, is final.
		p.drain()

		built, err := first.outcome(t.Context())
		if (err != nil) != test.wantErr {
			t.Errorf("TestFlightRecovery(%s): the shared build got err == %v, wantErr == %t", test.name, err, test.wantErr)
		}
		if p.ran(dup) {
			t.Errorf("TestFlightRecovery(%s): the second call ran a build of its own", test.name)
		}
		for i, w := range []*waiter{a, b} {
			if w.res.Val != built || !w.res.Shared || (w.res.Err != nil) != test.wantErr {
				t.Errorf("TestFlightRecovery(%s): caller %d got the build's entry == %t, Shared == %t, err == %v, wantErr == %t",
					test.name, i, w.res.Val == built, w.res.Shared, w.res.Err, test.wantErr)
			}
			if !test.wantErr {
				continue
			}
			// Each caller gets the shared build's own verification failure, on which a retry of those bytes stops.
			err := w.res.Err
			if errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_OBJECT_UNAVAILABLE || !errors.Is(err, errors.ErrPermanent) {
				t.Errorf("TestFlightRecovery(%s): caller %d got err == %v, want permanent ObjectUnavailable", test.name, i, err)
			}
		}
		// Each caller whose result carries an entry acquires its own handle; a result that carries none is not
		// dereferenced, whether it carries the expected failure or, wrongly, nothing.
		for i, w := range []*waiter{a, b} {
			if w.res.Val == nil {
				continue
			}
			h, err := w.res.Val.acquire(t.Context())
			if err != nil {
				t.Errorf("TestFlightRecovery(%s): caller %d: acquire: %v", test.name, i, err)
				continue
			}
			if err := errors.Join(readable(h, content), h.Close()); err != nil {
				t.Errorf("TestFlightRecovery(%s): caller %d: %v", test.name, i, err)
			}
		}
		// The probe disposes of the shared build's outcome: it closes a failed build's File, or evicts the entry,
		// which, with no handle open, cleans its File up. Only the fresh File remains, with its whole ceiling.
		if err := p.clean(t.Context()); err != nil {
			t.Errorf("TestFlightRecovery(%s): %v", test.name, err)
		}
		if got, err := stages(dir); err != nil || !slices.Equal(got, []string{string(content)}) {
			t.Errorf("TestFlightRecovery(%s): got staging files %q (%v), want only the fresh one", test.name, got, err)
		}
		if err := unreserved(t.Context(), l, capacity-ceiling); err != nil {
			t.Errorf("TestFlightRecovery(%s): %v", test.name, err)
		}
		if built != nil {
			if err := retired(t.Context(), built); err != nil {
				t.Errorf("TestFlightRecovery(%s): %v", test.name, err)
			}
		}

		// Both of the shared call's results were received, and the pinned Flight forgets a call's key before it sends
		// its results, so this call of the same key runs a build of its own.
		c := p.call(again)
		if err := c.await(t.Context()); err != nil {
			t.Errorf("TestFlightRecovery(%s): %v", test.name, err)
		}
		if !p.ran(again) || c.res.Shared || c.res.Err != nil || c.res.Val == nil || c.res.Val == built {
			t.Errorf("TestFlightRecovery(%s): the fresh call got run == %t, Shared == %t, err == %v, a new entry == %t, want a fresh build",
				test.name, p.ran(again), c.res.Shared, c.res.Err, c.res.Val != nil && c.res.Val != built)
		} else if h, err := c.res.Val.acquire(t.Context()); err != nil {
			t.Errorf("TestFlightRecovery(%s): the fresh entry: acquire: %v", test.name, err)
		} else if err := errors.Join(readable(h, content), h.Close()); err != nil {
			t.Errorf("TestFlightRecovery(%s): the fresh entry: %v", test.name, err)
		}
		if err := p.close(t.Context()); err != nil {
			t.Errorf("TestFlightRecovery(%s): %v", test.name, err)
		}
		if got, err := stages(dir); err != nil || len(got) != 0 {
			t.Errorf("TestFlightRecovery(%s): got staging files %q (%v), want none", test.name, got, err)
		}
		if err := unreserved(t.Context(), l, capacity); err != nil {
			t.Errorf("TestFlightRecovery(%s): %v", test.name, err)
		}
	}
}

// TestFlightShutdown checks that a probe's close, under a cleanup context that has already ended, joins every job
// that the probe's Limited pool accepted and accounts for every result before it disposes of anything. Both Files are
// staged, and every build added, before any call, so that the probe owns each File on every path. Two calls of one
// complete key share a gated build in the pool's only slot, a later call of another key has a gated build of its own
// that needs that slot, and no caller receives a result before close. If the shared build is still held when close
// ends the producer context, its job refuses to seal its File and the other key's job never runs. Otherwise only the
// shared build was released, so it has built its entry first, and the other key's build, which stays gated, is
// held in the slot instead and is refused. Either way each caller gets the shared build's outcome or a cancellation
// that is not permanent, the shared entry, if any, is evicted with no pin rather than handed to a caller, and every
// File is closed and its whole ceiling released before the test's fallback cleanup could run. It checks the fixture's
// own lifecycle, not a root's cancellation or a production shutdown.
func TestFlightShutdown(t *testing.T) {
	t.Parallel()
	contents := [][]byte{data(300, 's'), data(300, 't')}
	tests := []struct {
		name string
		// wantErr reports that close ends the producer context while the shared build is held, so that the shared
		// build fails; otherwise the shared build succeeds first and the other key's build is held at close instead.
		wantErr bool
	}{
		{name: "Success: an unreceived shared entry is evicted after the held build of another key is refused"},
		{name: "Error: a held shared build is refused and the build of another key never runs", wantErr: true},
	}
	for _, test := range tests {
		dir, l := scratch(t), ledger(t)
		// staged may end the test, so both Files are staged, and both builds added, before any Flight work starts;
		// the probe then owns both Files on every path, including the early exit below.
		sf, of := staged(t, dir, l, contents[0]), staged(t, dir, l, contents[1])
		p := newProbe(t.Context(), 1)
		shared := p.add(sf, refTo(contents[0]), true)
		dup := p.add(staging.File{}, refTo(contents[0]), false)
		other := p.add(of, refTo(contents[1]), true)
		a := p.call(shared)
		if err := signaled(t.Context(), shared.entered); err != nil {
			t.Errorf("TestFlightShutdown(%s): the shared build was not held: %v", test.name, err)
			if err := p.close(t.Context()); err != nil {
				t.Errorf("TestFlightShutdown(%s): %v", test.name, err)
			}
			continue
		}
		b := p.call(dup)
		if !test.wantErr {
			// Only the shared build is released, so the other key's build stays held, once it runs, until close.
			shared.release()
		}
		c := p.call(other)
		if !test.wantErr {
			// With one slot, the other key's build is held only once the shared build's job has set its outcome and
			// returned.
			if err := signaled(t.Context(), other.entered); err != nil {
				t.Errorf("TestFlightShutdown(%s): the other key's build was not held: %v", test.name, err)
			}
		}

		// No result has been received, and the cleanup context has already ended.
		if err := p.close(ended(t.Context(), false)); err != nil {
			t.Errorf("TestFlightShutdown(%s): close: %v", test.name, err)
		}

		// close joined every result, so every callback has returned and set its build's outcome.
		e, err := shared.outcome(t.Context())
		if (err != nil) != test.wantErr || (e == nil) != test.wantErr {
			t.Errorf("TestFlightShutdown(%s): the shared build got an entry == %t, err == %v, wantErr == %t",
				test.name, e != nil, err, test.wantErr)
		}
		for i, w := range []*waiter{a, b} {
			if w.res.Val != e || !w.res.Shared || (w.res.Err != nil) != test.wantErr {
				t.Errorf("TestFlightShutdown(%s): caller %d got the build's entry == %t, Shared == %t, err == %v, wantErr == %t",
					test.name, i, w.res.Val == e, w.res.Shared, w.res.Err, test.wantErr)
			}
		}
		if e != nil {
			// The entry that no caller acquired is evicted and holds no pin, so close has cleaned its File up.
			if pins, evicted := pinned(e); pins != 0 || !evicted {
				t.Errorf("TestFlightShutdown(%s): got %d pins and evicted == %t, want 0 and true", test.name, pins, evicted)
			}
			if err := retired(t.Context(), e); err != nil {
				t.Errorf("TestFlightShutdown(%s): %v", test.name, err)
			}
		}
		// The other key's call gets only its own build's failure; that build's job never ran, and so was never held,
		// while the shared build held the only slot.
		if c.res.Val != nil || c.res.Shared || errors.Is(c.res.Err, errNotRun) != test.wantErr || len(other.entered) != 0 {
			t.Errorf("TestFlightShutdown(%s): the other key's call got an entry == %t, Shared == %t, err == %v, held after close == %t; "+
				"want its own build's failure, whose job never ran == %t", test.name, c.res.Val != nil, c.res.Shared, c.res.Err,
				len(other.entered) != 0, test.wantErr)
		}
		// Each refusal is a cancellation of the producer's work, after which a caller may make a fresh call, not a
		// permanent failure, such as a failed verification, on which a retry loop stops.
		refused := []error{c.res.Err}
		if test.wantErr {
			refused = append(refused, a.res.Err, b.res.Err)
		}
		for _, err := range refused {
			if !errors.Is(err, context.Canceled) || errors.Is(err, errors.ErrPermanent) {
				t.Errorf("TestFlightShutdown(%s): got err == %v, want a cancellation that is not permanent", test.name, err)
			}
		}
		// Every job that the pool accepted has returned, and at most one ever ran at once.
		if active, peak := p.counts(); active != 0 || peak != 1 {
			t.Errorf("TestFlightShutdown(%s): got %d builds running and at most %d at once, want 0 and 1", test.name, active, peak)
		}
		// close closed every File and released its whole ceiling before any fallback cleanup could.
		if got, err := stages(dir); err != nil || len(got) != 0 {
			t.Errorf("TestFlightShutdown(%s): got staging files %q (%v), want none", test.name, got, err)
		}
		if err := unreserved(t.Context(), l, capacity); err != nil {
			t.Errorf("TestFlightShutdown(%s): %v", test.name, err)
		}
	}
}
