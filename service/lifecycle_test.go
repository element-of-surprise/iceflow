package service

import (
	"slices"
	"testing"
	"time"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/admin"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/authorize"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/values/chans"
	"github.com/gostdlib/base/values/generics/result"
)

const (
	// waitBound is how long a test waits for work that must start or finish before it fails.
	waitBound = 10 * time.Second
	// expireBound is how long a Shutdown waits while work that ignores cancellation holds the shutdown operation. The
	// operation cannot finish before that work is released, so such a Shutdown always returns its deadline error; the
	// bound only gives an operation that wrongly stopped waiting for the work time to finish first.
	expireBound = 100 * time.Millisecond
)

var (
	// caller is the authenticated principal of the calls that read the catalog.
	caller = model.Principal{
		Provider: "entra", TenantID: "11111111-1111-4111-8111-111111111111", SubjectID: "22222222-2222-4222-8222-222222222222",
	}
	// errReleased is the failure of a heldCatalog's Current whose hold released it before its context ended.
	errReleased = errors.New("the held catalog read was released")
	// frontends are the names of the frontend steps, which an Application's shutdown runs all at once.
	frontends = []string{"maintenance", "query", "mutation"}
	// backends are the names of the backend steps, in the order in which an Application's shutdown runs them.
	backends = []string{"cluster", "engine", "cache", "catalog"}
	// quiesced are the frontend steps as recorder.ran reports them once all began: sorted, since they run at once.
	quiesced = []string{"maintenance", "mutation", "query"}
	// everyStep are the steps as recorder.ran reports a teardown that ran every one: quiesced, then backends.
	everyStep = []string{"maintenance", "mutation", "query", "cluster", "engine", "cache", "catalog"}
	// calledEvery is what recorder.ran reports once one call read the catalog and then a teardown ran every step.
	calledEvery = []string{"call", "maintenance", "mutation", "query", "cluster", "engine", "cache", "catalog"}
)

// blocker holds every wait until it opens. A cooperative blocker also lets a wait return once its context ends; a
// noncooperative one ignores its context, as work that cannot be preempted does. Each wait reports its entry on
// entered, which has room for 16 reports.
type blocker struct {
	cooperative bool
	release     chan struct{}
	once        sync.Once
	entered     chan struct{}
}

// newBlocker returns an unopened blocker, cooperative or not.
func newBlocker(cooperative bool) *blocker {
	return &blocker{cooperative: cooperative, release: make(chan struct{}), entered: make(chan struct{}, 16)}
}

// wait reports its entry, then holds the caller until b opens or, if b is cooperative, ctx ends.
func (b *blocker) wait(ctx context.Context) {
	b.entered <- struct{}{}
	if !b.cooperative {
		<-b.release
		return
	}
	// release is only ever closed: the wait ends with chans.ResultClosed once b opens or with chans.ResultCtxDone once
	// ctx ends first, and the caller reads ctx itself.
	chans.Get(ctx, b.release)
}

// open releases every wait, present and future. It may be called any number of times.
func (b *blocker) open() {
	b.once.Do(func() { close(b.release) })
}

// heldCatalog is the catalog of a test Application's authorization policy. Its Current waits on hold, records "call"
// in rec and then fails with the cause of its context once that is done, as Shutdown's cancellation of an admitted
// call leaves it, or else with errReleased. Its other methods are not implemented: the embedded nil Catalog panics.
type heldCatalog struct {
	catalog.Metadata
	hold *blocker
	rec  *recorder
}

// Current waits on c.hold, records the call in c.rec and fails, as heldCatalog describes.
func (c *heldCatalog) Current(ctx context.Context) (catalog.View, error) {
	c.hold.wait(ctx)
	c.rec.record("call")
	if ctx.Err() != nil {
		return catalog.View{}, context.Cause(ctx)
	}
	return catalog.View{}, errReleased
}

// recorder records the order in which a test Application's teardown steps, and the calls its heldCatalog serves,
// begin. Each step it builds records its name, waits on its own noncooperative hold, which is open unless the step is
// held, and then returns its failure, if it fails. A recorder is safe for concurrent use.
type recorder struct {
	mu    sync.Mutex
	began []string
	// holds and fails are written only by newRecorder.
	holds map[string]*blocker
	fails map[string]error
}

// newRecorder returns a recorder whose steps of the names in held wait until the test opens their holds or t ends, and
// whose steps of the names in failing fail with an error of their own.
func newRecorder(t *testing.T, held, failing []string) *recorder {
	r := &recorder{holds: map[string]*blocker{}, fails: map[string]error{}}
	for _, name := range append(slices.Clone(frontends), backends...) {
		hold := newBlocker(false)
		if !slices.Contains(held, name) {
			hold.open()
		}
		t.Cleanup(hold.open)
		r.holds[name] = hold
	}
	for _, name := range failing {
		r.fails[name] = errors.New("the " + name + " step failed")
	}
	return r
}

// record records that name began.
func (r *recorder) record(name string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.began = append(r.began, name)
}

// step returns the teardown step of name, which records name, waits on name's hold and returns name's failure.
func (r *recorder) step(name string) func(context.Context) error {
	return func(ctx context.Context) error {
		r.record(name)
		r.holds[name].wait(ctx)
		return r.fails[name]
	}
}

// owned returns r's teardown steps of names, as compose leaves those of the dependencies it acquired.
func (r *recorder) owned(names ...string) owned {
	var o owned
	fields := map[string]*func(context.Context) error{
		"maintenance": &o.maintenance, "query": &o.query, "mutation": &o.mutation,
		"cluster": &o.cluster, "engine": &o.engine, "cache": &o.cache, "catalog": &o.catalog,
	}
	for _, name := range names {
		*fields[name] = r.step(name)
	}
	return o
}

// ran returns the names of the steps and catalog calls that began, in order, except that the leading run of names that
// are not backends, those of the frontends and calls, which run at once, is sorted.
func (r *recorder) ran() []string {
	r.mu.Lock()
	got := slices.Clone(r.began)
	r.mu.Unlock()
	n := 0
	for n < len(got) && !slices.Contains(backends, got[n]) {
		n++
	}
	slices.Sort(got[:n])
	return got
}

// tasks runs a test's concurrent calls on a Group of the test context's pool.
type tasks struct {
	g       sync.Group
	results []*result.Value[struct{}]
}

// newTasks returns tasks that t's cleanup joins. Called before a test creates its blockers, it registers that cleanup
// first, so the blockers' cleanups, which run in the reverse order, open them before the join waits.
func newTasks(t *testing.T) *tasks {
	ts := &tasks{g: context.Pool(t.Context()).Group()}
	t.Cleanup(func() { ts.join(t) })
	return ts
}

// run runs f on one of ts's jobs, with a context the test's end does not cancel, and returns its eventual error.
func (ts *tasks) run(f func() error) *result.Value[struct{}] {
	r := result.New[struct{}]()
	ts.results = append(ts.results, r)
	ts.g.Go(context.Background(), func(context.Context) error {
		r.Set(struct{}{}, f())
		return nil
	})
	return r
}

// join waits up to waitBound for every function run to return and then joins ts's Group. If one does not return in
// time, it fails the test and leaves the Group unjoined, still owning that function.
func (ts *tasks) join(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), waitBound)
	defer cancel()
	for _, r := range ts.results {
		if _, res := chans.Get(ctx, r.Done()); res != chans.ResultClosed {
			t.Errorf("%s: a task did not return within %v; not joining the tasks", t.Name(), waitBound)
			return
		}
	}
	if err := ts.g.Wait(context.Background()); err != nil {
		t.Errorf("%s: joining the tasks: %v", t.Name(), err)
	}
}

// await waits up to waitBound for a value from ch or its close, failing the test with msg if neither comes.
func await(t *testing.T, ch <-chan struct{}, msg string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), waitBound)
	defer cancel()
	if _, r := chans.Get(ctx, ch); r == chans.ResultCtxDone {
		t.Fatal(msg)
	}
}

// outcome waits up to waitBound for r, failing the test with msg if it is not set in time, and returns its error.
func outcome(t *testing.T, r *result.Value[struct{}], msg string) error {
	t.Helper()
	await(t, r.Done(), msg)
	_, err := r.Wait(context.Background())
	return err
}

// classified reports whether err is an error that errors.Details classifies as kind, permanent or not as given.
func classified(err error, kind pb.ErrorKind, permanent bool) bool {
	d := errors.Details(err)
	return err != nil && d.GetKind() == kind && d.GetPermanent() == permanent
}

// limitedContext returns t's context, carrying a Limited pool whose one slot a job holds until t ends, so no work
// submitted to that pool starts before then.
func limitedContext(t *testing.T) context.Context {
	t.Helper()
	ctx := t.Context()
	limited := context.Pool(ctx).Limited(ctx, t.Name(), 1)
	slot := newBlocker(false)
	g := limited.Group()
	g.Go(context.Background(), func(ctx context.Context) error {
		slot.wait(ctx)
		return nil
	})
	t.Cleanup(func() {
		slot.open()
		if err := g.Wait(context.Background()); err != nil {
			t.Errorf("%s: the job holding the Limited pool's slot: %v", t.Name(), err)
		}
	})
	await(t, slot.entered, t.Name()+": the job holding the Limited pool's slot did not start")
	return context.SetPool(ctx, limited)
}

// newApp returns an open Application whose authorization policy reads a heldCatalog over hold and rec and that owns
// rec's steps of names, as compose leaves one that acquired those dependencies. It has no other dependency.
func newApp(t *testing.T, hold *blocker, rec *recorder, names ...string) *Application {
	t.Helper()
	policy, err := authorize.New(t.Context(), authorize.NewArgs{Catalog: &heldCatalog{hold: hold, rec: rec}})
	if err != nil {
		t.Fatalf("%s: authorize.New: %v", t.Name(), err)
	}
	return &Application{policy: policy, life: lifecycle{open: true, owned: rec.owned(names...)}}
}

// inspect calls a's InspectAccess for caller's access to the sales namespace, which reads a's catalog once admitted.
func inspect(ctx context.Context, a *Application) error {
	_, err := a.InspectAccess(auth.WithPrincipal(ctx, caller), &pb.InspectAccessRequest{Namespace: "sales"})
	return err
}

// entry is a public method of Application that takes a context, called on a with ctx.
type entry struct {
	name string
	call func(ctx context.Context, a *Application) error
}

// entries are every public method of Application that takes a context, other than Shutdown. Each admits or refuses its
// call before it reads any other argument or touches any dependency. InspectAccess and ResolveOwner bind caller and
// name valid selectors, so either one reads the Application's catalog once admitted; the others reach a dependency a
// test Application does not have.
var entries = []entry{
	{name: "ListTables", call: func(ctx context.Context, a *Application) error {
		_, err := a.ListTables(ctx, &pb.ListTablesRequest{})
		return err
	}},
	{name: "DescribeTable", call: func(ctx context.Context, a *Application) error {
		_, err := a.DescribeTable(ctx, auth.Credential{}, &pb.DescribeTableRequest{})
		return err
	}},
	{name: "InspectSnapshot", call: func(ctx context.Context, a *Application) error {
		_, err := a.InspectSnapshot(ctx, &pb.InspectSnapshotRequest{})
		return err
	}},
	{name: "OpenCursor", call: func(ctx context.Context, a *Application) error {
		_, err := a.OpenCursor(ctx, &pb.OpenCursorRequest{})
		return err
	}},
	{name: "FetchCursor", call: func(ctx context.Context, a *Application) error {
		_, err := a.FetchCursor(ctx, &pb.FetchCursorRequest{})
		return err
	}},
	{name: "CloseCursor", call: func(ctx context.Context, a *Application) error {
		return a.CloseCursor(ctx, &pb.CloseCursorRequest{})
	}},
	{name: "ExecuteQuery", call: func(ctx context.Context, a *Application) error {
		return a.ExecuteQuery(ctx, auth.Credential{}, &pb.ExecuteQueryRequest{}, nil)
	}},
	{name: "ExecuteTransaction", call: func(ctx context.Context, a *Application) error {
		_, err := a.ExecuteTransaction(ctx, auth.Credential{}, &pb.ExecuteTransactionRequest{})
		return err
	}},
	{name: "GetTransactionResult", call: func(ctx context.Context, a *Application) error {
		_, err := a.GetTransactionResult(ctx, auth.Credential{}, "")
		return err
	}},
	{name: "InspectAccess", call: inspect},
	{name: "GetTransactionOutcome", call: func(ctx context.Context, a *Application) error {
		_, err := a.GetTransactionOutcome(ctx, auth.Credential{}, "")
		return err
	}},
	{name: "ResolveOwner", call: func(ctx context.Context, a *Application) error {
		_, err := a.ResolveOwner(auth.WithPrincipal(ctx, caller), model.NewTableName("sales", "orders"))
		return err
	}},
	{name: "ListMembers", call: func(ctx context.Context, a *Application) error {
		_, err := a.ListMembers(ctx)
		return err
	}},
	{name: "AddMember", call: func(ctx context.Context, a *Application) error {
		_, err := a.AddMember(ctx, &admin.AddMemberRequest{})
		return err
	}},
	{name: "DrainMember", call: func(ctx context.Context, a *Application) error {
		_, err := a.DrainMember(ctx, &admin.DrainMemberRequest{})
		return err
	}},
	{name: "RemoveMember", call: func(ctx context.Context, a *Application) error {
		_, err := a.RemoveMember(ctx, &admin.RemoveMemberRequest{})
		return err
	}},
	{name: "GetGrants", call: func(ctx context.Context, a *Application) error {
		_, err := a.GetGrants(ctx, &admin.GrantTarget{})
		return err
	}},
	{name: "ReplaceGrants", call: func(ctx context.Context, a *Application) error {
		_, err := a.ReplaceGrants(ctx, auth.Credential{}, &admin.ReplaceGrantsRequest{})
		return err
	}},
	{name: "RunMaintenance", call: func(ctx context.Context, a *Application) error {
		return a.RunMaintenance(ctx)
	}},
}

// waiter is the context with which a Shutdown waits for an Application's shutdown operation.
type waiter int

const (
	// waitLive waits with a live context.
	waitLive waiter = iota
	// waitCanceled waits with a context canceled before Shutdown is called.
	waitCanceled
	// waitExpired waits with a context that expires after expireBound.
	waitExpired
)

// newContext returns a context of w derived from t's, which t's end releases, and the ErrorKind and context error of
// a Shutdown that waits with it while the shutdown operation is held: ERROR_KIND_UNSPECIFIED and nil for a live one.
func (w waiter) newContext(t *testing.T) (context.Context, pb.ErrorKind, error) {
	switch w {
	case waitCanceled:
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		return ctx, pb.ErrorKind_ERROR_KIND_CANCELED, context.Canceled
	case waitExpired:
		ctx, cancel := context.WithTimeout(t.Context(), expireBound)
		t.Cleanup(cancel)
		return ctx, pb.ErrorKind_ERROR_KIND_DEADLINE_EXCEEDED, context.DeadlineExceeded
	}
	return t.Context(), pb.ErrorKind_ERROR_KIND_UNSPECIFIED, nil
}

// TestLifecycleMisuse calls an Application that New did not return: a nil or a zero one, as a caller that ignores
// New's error holds, and an unopened one that owns every teardown step, as compose leaves one whose constructor failed,
// each also with a context already canceled, and an open one. The open Application admits its call, which reads the
// catalog, and its Shutdown runs every step and returns nil. Every other one must refuse every method, Shutdown
// included, before it touches any dependency or runs any step, with the permanent InvalidArgument error, ahead of the
// context's own error, that the transport handlers send through errors.ToStatus as InvalidArgument and that a client
// therefore does not retry.
func TestLifecycleMisuse(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// nilApp calls a nil Application.
		nilApp bool
		// owns makes the Application own every teardown step.
		owns bool
		// open opens the Application, as compose does once every constructor has succeeded.
		open bool
		// canceled calls with a context canceled beforehand.
		canceled bool
		wantErr  bool
	}{
		{name: "Success: an open Application", owns: true, open: true},
		{name: "Error: a nil Application", nilApp: true, wantErr: true},
		{name: "Error: a zero Application", wantErr: true},
		{name: "Error: an unopened Application that owns every step", owns: true, wantErr: true},
		{name: "Error: a nil Application with a canceled context", nilApp: true, canceled: true, wantErr: true},
		{name: "Error: a zero Application with a canceled context", canceled: true, wantErr: true},
		{name: "Error: an unopened owning Application with a canceled context", owns: true, canceled: true, wantErr: true},
	}

	for _, test := range tests {
		rec := newRecorder(t, nil, nil)
		hold := newBlocker(false)
		hold.open()
		var owns []string
		if test.owns {
			owns = everyStep
		}
		var a *Application
		switch {
		case test.open:
			a = newApp(t, hold, rec, owns...)
		case !test.nilApp:
			a = &Application{life: lifecycle{owned: rec.owned(owns...)}}
		}
		ctx := t.Context()
		if test.canceled {
			var cancel context.CancelFunc
			ctx, cancel = context.WithCancel(ctx)
			cancel()
		}

		calls := entries
		if !test.wantErr {
			calls = []entry{{name: "InspectAccess", call: inspect}}
		}
		for _, e := range calls {
			err := e.call(ctx, a)
			switch {
			case test.wantErr && !classified(err, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, true):
				t.Errorf("TestLifecycleMisuse(%s): %s: got err == %v, want a permanent InvalidArgument error",
					test.name, e.name, err)
			case !test.wantErr && !errors.Is(err, errReleased):
				t.Errorf("TestLifecycleMisuse(%s): %s: got err == %v, want the catalog's failure", test.name, e.name, err)
			}
		}
		err := a.Shutdown(ctx)
		switch {
		case test.wantErr && !classified(err, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, true):
			t.Errorf("TestLifecycleMisuse(%s): Shutdown: got err == %v, want a permanent InvalidArgument error", test.name, err)
		case !test.wantErr && err != nil:
			t.Errorf("TestLifecycleMisuse(%s): Shutdown: got err == %v, want err == nil", test.name, err)
		}

		var want []string
		reads := 0
		if !test.wantErr {
			want, reads = calledEvery, 1
		}
		if got := rec.ran(); !slices.Equal(got, want) {
			t.Errorf("TestLifecycleMisuse(%s): ran %v, want %v", test.name, got, want)
		}
		if got := len(hold.entered); got != reads {
			t.Errorf("TestLifecycleMisuse(%s): the catalog was read %d times, want %d", test.name, got, reads)
		}
	}
}

// TestEnter calls every method of an open Application with a context already canceled or expired, and InspectAccess
// with a live one, which it admits, so that the call reads the catalog. A call whose context is done must be refused
// before it touches any dependency or registers as admitted, with the CatRequest cancellation or deadline error that
// the transport handlers send through errors.ToStatus as Canceled or DeadlineExceeded, which a client restores with
// errors.FromStatus as the end of its own wait rather than a server failure to retry. A Shutdown afterward finds no
// admitted call to wait for, runs every step and returns nil.
func TestEnter(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// canceled calls with a context canceled beforehand.
		canceled bool
		// expired calls with a context whose deadline has passed.
		expired bool
		// kind and cause are the ErrorKind and context error of the refusal.
		kind    pb.ErrorKind
		cause   error
		wantErr bool
	}{
		{name: "Success: a live context"},
		{
			name: "Error: a canceled context", canceled: true,
			kind: pb.ErrorKind_ERROR_KIND_CANCELED, cause: context.Canceled, wantErr: true,
		},
		{
			name: "Error: an expired context", expired: true,
			kind: pb.ErrorKind_ERROR_KIND_DEADLINE_EXCEEDED, cause: context.DeadlineExceeded, wantErr: true,
		},
	}

	for _, test := range tests {
		ts := newTasks(t)
		rec := newRecorder(t, nil, nil)
		hold := newBlocker(false)
		hold.open()
		a := newApp(t, hold, rec, everyStep...)
		ctx := t.Context()
		var cancel context.CancelFunc
		switch {
		case test.canceled:
			ctx, cancel = context.WithCancel(ctx)
			cancel()
		case test.expired:
			ctx, cancel = context.WithTimeout(ctx, 0)
			cancel()
		}

		calls := entries
		want, reads := everyStep, 0
		if !test.wantErr {
			calls = []entry{{name: "InspectAccess", call: inspect}}
			want, reads = calledEvery, 1
		}
		for _, e := range calls {
			err := e.call(ctx, a)
			switch {
			case test.wantErr && (!classified(err, test.kind, false) || !errors.Is(err, test.cause)):
				t.Errorf("TestEnter(%s): %s: got err == %v, want a %v error", test.name, e.name, err, test.kind)
			case !test.wantErr && !errors.Is(err, errReleased):
				t.Errorf("TestEnter(%s): %s: got err == %v, want the catalog's failure", test.name, e.name, err)
			}
		}
		if got := len(hold.entered); got != reads {
			t.Errorf("TestEnter(%s): the catalog was read %d times, want %d", test.name, got, reads)
		}
		closed := ts.run(func() error { return a.Shutdown(t.Context()) })
		if err := outcome(t, closed, "TestEnter("+test.name+"): Shutdown waited for a call that was refused"); err != nil {
			t.Errorf("TestEnter(%s): Shutdown: got err == %v, want err == nil", test.name, err)
		}
		if got := rec.ran(); !slices.Equal(got, want) {
			t.Errorf("TestEnter(%s): ran %v, want %v", test.name, got, want)
		}
	}
}

// TestShutdown shuts down an open Application that owns some or all of its teardown steps, as compose leaves one that
// acquired those dependencies, with no call admitted, including with a context whose Limited pool has no free slot,
// which must not hold up the shutdown operation. Shutdown must run every frontend step and then, only once all of them
// have succeeded, the backend steps in order, stopping at the first that fails. It returns nil only once every step
// has succeeded, and otherwise the failures that bootstrap's stop logs as an incomplete shutdown: those of every failed
// frontend, or that of the one backend that failed. A second Shutdown returns the same result without running any
// step again, and every method then refuses its call before touching the catalog, even with a context already
// canceled, with the retryable TemporaryUnavailable error that the transport handlers send through errors.ToStatus as
// Unavailable, a status a client may retry against another instance.
func TestShutdown(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// owns are the steps the Application owns.
		owns []string
		// failing are the steps that fail.
		failing []string
		// limited shuts down with a context whose Limited pool has no free slot.
		limited bool
		// want are the steps that run, as recorder.ran reports them.
		want    []string
		wantErr bool
	}{
		{name: "Success: every dependency", owns: everyStep, want: everyStep},
		{name: "Success: no dependency"},
		{
			name: "Success: some dependencies", owns: []string{"query", "cache", "catalog"},
			want: []string{"query", "cache", "catalog"},
		},
		{name: "Success: a context whose Limited pool has no free slot", owns: everyStep, limited: true, want: everyStep},
		{
			name: "Error: one frontend fails", owns: everyStep, failing: []string{"query"},
			want: quiesced, wantErr: true,
		},
		{
			name: "Error: every frontend fails", owns: everyStep, failing: frontends,
			want: quiesced, wantErr: true,
		},
		{
			name: "Error: the engine fails", owns: everyStep, failing: []string{"engine"},
			want: []string{"maintenance", "mutation", "query", "cluster", "engine"}, wantErr: true,
		},
		{
			name: "Error: the cluster manager and the catalog fail", owns: everyStep, failing: []string{"cluster", "catalog"},
			want: []string{"maintenance", "mutation", "query", "cluster"}, wantErr: true,
		},
		{
			name: "Error: the catalog fails", owns: everyStep, failing: []string{"catalog"},
			want: everyStep, wantErr: true,
		},
	}

	for _, test := range tests {
		ts := newTasks(t)
		rec := newRecorder(t, nil, test.failing)
		hold := newBlocker(false)
		hold.open()
		a := newApp(t, hold, rec, test.owns...)
		ctx := t.Context()
		if test.limited {
			ctx = limitedContext(t)
		}

		closed := ts.run(func() error { return a.Shutdown(ctx) })
		err := outcome(t, closed, "TestShutdown("+test.name+"): Shutdown did not return")
		switch {
		case test.wantErr && err == nil:
			t.Errorf("TestShutdown(%s): got err == nil, want err != nil", test.name)
		case !test.wantErr && err != nil:
			t.Errorf("TestShutdown(%s): got err == %v, want err == nil", test.name, err)
		}
		for _, name := range test.failing {
			if got, want := errors.Is(err, rec.fails[name]), slices.Contains(test.want, name); got != want {
				t.Errorf("TestShutdown(%s): the error includes the %s step's failure: got %t, want %t",
					test.name, name, got, want)
			}
		}
		if got := rec.ran(); !slices.Equal(got, test.want) {
			t.Errorf("TestShutdown(%s): ran %v, want %v", test.name, got, test.want)
		}

		again := a.Shutdown(t.Context())
		if (again == nil) != (err == nil) || err != nil && !errors.Is(again, err) {
			t.Errorf("TestShutdown(%s): a second Shutdown: got err == %v, want err == %v", test.name, again, err)
		}
		if got := rec.ran(); !slices.Equal(got, test.want) {
			t.Errorf("TestShutdown(%s): after a second Shutdown, ran %v, want %v", test.name, got, test.want)
		}
		canceled, cancel := context.WithCancel(t.Context())
		cancel()
		for _, e := range entries {
			if err := e.call(canceled, a); !classified(err, pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, false) {
				t.Errorf("TestShutdown(%s): %s after Shutdown: got err == %v, want a retryable TemporaryUnavailable error",
					test.name, e.name, err)
			}
		}
		if got := len(hold.entered); got != 0 {
			t.Errorf("TestShutdown(%s): the catalog was read %d times after Shutdown, want 0", test.name, got)
		}
	}
}

// TestShutdownCalls shuts down an Application while a call it admitted is held inside the catalog, as a request in
// progress would be, whether the call returns once its context is canceled or ignores cancellation. Shutdown must
// cancel the call with errShutdown as its cause, run the frontend steps and close no backend until the call has
// returned. Every later call, as one the transport admitted earlier and that was still being authenticated would make,
// must be refused before it reaches the catalog with the retryable TemporaryUnavailable error that the transport
// handlers send through errors.ToStatus as Unavailable. A Shutdown whose context expires while the call holds the
// operation returns the deadline error that bootstrap's stop logs as an incomplete shutdown, not a completed teardown.
func TestShutdownCalls(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// cooperative makes the held call return once its context is canceled; otherwise only opening its hold
		// releases it.
		cooperative bool
	}{
		{name: "Success: a call that returns once it is canceled", cooperative: true},
		{name: "Success: a call that ignores cancellation"},
	}

	for _, test := range tests {
		ts := newTasks(t)
		rec := newRecorder(t, nil, nil)
		hold := newBlocker(test.cooperative)
		t.Cleanup(hold.open)
		a := newApp(t, hold, rec, everyStep...)
		msg := "TestShutdownCalls(" + test.name + ")"

		call := ts.run(func() error { return inspect(t.Context(), a) })
		await(t, hold.entered, msg+": the call did not read the catalog")
		closed := ts.run(func() error { return a.Shutdown(t.Context()) })
		for _, name := range frontends {
			await(t, rec.holds[name].entered, msg+": the "+name+" frontend was not shut down")
		}
		if test.cooperative {
			if err := outcome(t, call, msg+": the canceled call did not return"); !errors.Is(err, errShutdown) {
				t.Errorf("%s: the call: got err == %v, want errShutdown", msg, err)
			}
		} else {
			expiring, cancel := context.WithTimeout(t.Context(), expireBound)
			err := a.Shutdown(expiring)
			cancel()
			if !classified(err, pb.ErrorKind_ERROR_KIND_DEADLINE_EXCEEDED, false) || !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("%s: Shutdown with an expiring context: got err == %v, want a deadline error", msg, err)
			}
			if got := rec.ran(); !slices.Equal(got, quiesced) {
				t.Errorf("%s: while the call is held, ran %v, want %v", msg, got, quiesced)
			}
		}

		var late []*result.Value[struct{}]
		for _, e := range entries {
			late = append(late, ts.run(func() error { return e.call(t.Context(), a) }))
		}
		for i, r := range late {
			err := outcome(t, r, msg+": "+entries[i].name+" did not return")
			if !classified(err, pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, false) {
				t.Errorf("%s: %s during Shutdown: got err == %v, want a retryable TemporaryUnavailable error",
					msg, entries[i].name, err)
			}
		}
		if got := len(hold.entered); got != 0 {
			t.Errorf("%s: the catalog was read %d times during Shutdown, want 0", msg, got)
		}

		hold.open()
		if err := outcome(t, call, msg+": the released call did not return"); !errors.Is(err, errShutdown) {
			t.Errorf("%s: the call: got err == %v, want errShutdown", msg, err)
		}
		if err := outcome(t, closed, msg+": Shutdown did not return"); err != nil {
			t.Errorf("%s: Shutdown: got err == %v, want err == nil", msg, err)
		}
		if got := rec.ran(); !slices.Equal(got, calledEvery) {
			t.Errorf("%s: ran %v, want %v", msg, got, calledEvery)
		}
	}
}

// TestShutdownShared shuts down an Application with two Shutdowns, the second called once the first has started the
// shutdown operation and while the catalog's close holds it, each with a live context, one already canceled or one
// that expires while it waits. Every Shutdown must wait for the one operation, which the first starts even when its
// context is already canceled and which runs every step exactly once. A Shutdown whose context is done returns, as
// soon as it is done, its own CatRequest cancellation or deadline error, which bootstrap's stop logs as an incomplete
// shutdown rather than a completed one, and a live one returns nil only once the operation has finished. A later
// Shutdown with a canceled context still reports its own cancellation, and a later live one returns nil.
func TestShutdownShared(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// first and second are the contexts of the first and the second Shutdown.
		first, second waiter
	}{
		{name: "Success: two live Shutdowns", first: waitLive, second: waitLive},
		{name: "Error: the first Shutdown's context is canceled", first: waitCanceled, second: waitLive},
		{name: "Error: the first Shutdown's context expires", first: waitExpired, second: waitLive},
		{name: "Error: the second Shutdown's context is canceled", first: waitLive, second: waitCanceled},
		{name: "Error: the second Shutdown's context expires", first: waitLive, second: waitExpired},
	}

	for _, test := range tests {
		ts := newTasks(t)
		rec := newRecorder(t, []string{"catalog"}, nil)
		hold := newBlocker(false)
		hold.open()
		a := newApp(t, hold, rec, everyStep...)
		msg := "TestShutdownShared(" + test.name + ")"

		var waits []*result.Value[struct{}]
		var kinds []pb.ErrorKind
		var causes []error
		for i, w := range []waiter{test.first, test.second} {
			ctx, kind, cause := w.newContext(t)
			waits = append(waits, ts.run(func() error { return a.Shutdown(ctx) }))
			kinds, causes = append(kinds, kind), append(causes, cause)
			if i == 0 {
				await(t, rec.holds["catalog"].entered, msg+": the first Shutdown did not start the operation")
			}
		}
		for i, r := range waits {
			if causes[i] == nil {
				continue
			}
			err := outcome(t, r, msg+": a Shutdown whose context is done did not return")
			if !classified(err, kinds[i], false) || !errors.Is(err, causes[i]) {
				t.Errorf("%s: Shutdown %d: got err == %v, want a %v error", msg, i, err, kinds[i])
			}
		}
		for i, r := range waits {
			if causes[i] != nil {
				continue
			}
			select {
			case <-r.Done():
				t.Errorf("%s: live Shutdown %d returned while the operation was held", msg, i)
			default:
			}
		}

		rec.holds["catalog"].open()
		for i, r := range waits {
			if causes[i] != nil {
				continue
			}
			if err := outcome(t, r, msg+": a live Shutdown did not return"); err != nil {
				t.Errorf("%s: live Shutdown %d: got err == %v, want err == nil", msg, i, err)
			}
		}
		if got := rec.ran(); !slices.Equal(got, everyStep) {
			t.Errorf("%s: ran %v, want %v", msg, got, everyStep)
		}
		canceled, cancel := context.WithCancel(t.Context())
		cancel()
		if err := a.Shutdown(canceled); !classified(err, pb.ErrorKind_ERROR_KIND_CANCELED, false) || !errors.Is(err, context.Canceled) {
			t.Errorf("%s: a later Shutdown with a canceled context: got err == %v, want a cancellation error", msg, err)
		}
		if err := a.Shutdown(t.Context()); err != nil {
			t.Errorf("%s: a later live Shutdown: got err == %v, want err == nil", msg, err)
		}
		if got := rec.ran(); !slices.Equal(got, everyStep) {
			t.Errorf("%s: after later Shutdowns, ran %v, want %v", msg, got, everyStep)
		}
	}
}

// TestShutdownFrontends shuts down an Application one of whose frontends does not return from its shutdown until it
// is released, as one whose work ignores cancellation would not. Shutdown must still shut down every other frontend,
// close no backend while the held one runs, return the deadline error of a Shutdown whose context expires meanwhile,
// which bootstrap's stop logs as an incomplete shutdown, and, once the frontend is released, finish the operation and
// close every backend in order.
func TestShutdownFrontends(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// held is the frontend whose shutdown does not return until it is released.
		held string
	}{
		{name: "Success: the maintenance frontend is held", held: "maintenance"},
		{name: "Success: the query frontend is held", held: "query"},
		{name: "Success: the mutation frontend is held", held: "mutation"},
	}

	for _, test := range tests {
		ts := newTasks(t)
		rec := newRecorder(t, []string{test.held}, nil)
		hold := newBlocker(false)
		hold.open()
		a := newApp(t, hold, rec, everyStep...)
		msg := "TestShutdownFrontends(" + test.name + ")"

		closed := ts.run(func() error { return a.Shutdown(t.Context()) })
		for _, name := range frontends {
			await(t, rec.holds[name].entered, msg+": the "+name+" frontend was not shut down")
		}
		expiring, cancel := context.WithTimeout(t.Context(), expireBound)
		err := a.Shutdown(expiring)
		cancel()
		if !classified(err, pb.ErrorKind_ERROR_KIND_DEADLINE_EXCEEDED, false) || !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("%s: Shutdown with an expiring context: got err == %v, want a deadline error", msg, err)
		}
		if got := rec.ran(); !slices.Equal(got, quiesced) {
			t.Errorf("%s: while the %s frontend is held, ran %v, want %v", msg, test.held, got, quiesced)
		}

		rec.holds[test.held].open()
		if err := outcome(t, closed, msg+": Shutdown did not return"); err != nil {
			t.Errorf("%s: Shutdown: got err == %v, want err == nil", msg, err)
		}
		if got := rec.ran(); !slices.Equal(got, everyStep) {
			t.Errorf("%s: ran %v, want %v", msg, got, everyStep)
		}
	}
}

// TestClosePartial releases what compose acquired before a constructor failed: nothing, some or every dependency,
// including with a context already canceled or one whose Limited pool has no free slot, neither of which may
// interrupt or hold up the release, and with a frontend or a backend that fails. closePartial must run the steps that
// Shutdown would, in its order and stopping where it stops, and return the constructor's failure, which New returns
// to goinit's start, joined with every failure of the release, so that both stay visible.
func TestClosePartial(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// owns are the steps the Application owns.
		owns []string
		// failing are the steps that fail.
		failing []string
		// canceled releases with a context canceled beforehand.
		canceled bool
		// limited releases with a context whose Limited pool has no free slot.
		limited bool
		// want are the steps that run, as recorder.ran reports them.
		want []string
		// wantErr is whether a failure of the release joins the constructor's failure.
		wantErr bool
	}{
		{name: "Success: nothing was acquired"},
		{name: "Success: the catalog and the cache", owns: []string{"catalog", "cache"}, want: []string{"cache", "catalog"}},
		{name: "Success: every dependency", owns: everyStep, want: everyStep},
		{name: "Success: a canceled context", owns: everyStep, canceled: true, want: everyStep},
		{name: "Success: a context whose Limited pool has no free slot", owns: everyStep, limited: true, want: everyStep},
		{
			name: "Error: a frontend fails", owns: []string{"mutation", "cluster", "catalog"}, failing: []string{"mutation"},
			want: []string{"mutation"}, wantErr: true,
		},
		{
			name: "Error: a backend fails", owns: []string{"cluster", "engine", "cache"}, failing: []string{"engine"},
			want: []string{"cluster", "engine"}, wantErr: true,
		},
	}

	for _, test := range tests {
		ts := newTasks(t)
		rec := newRecorder(t, nil, test.failing)
		a := &Application{life: lifecycle{owned: rec.owned(test.owns...)}}
		ctx := t.Context()
		switch {
		case test.canceled:
			var cancel context.CancelFunc
			ctx, cancel = context.WithCancel(ctx)
			cancel()
		case test.limited:
			ctx = limitedContext(t)
		}

		primary := errors.New("a constructor failed")
		released := ts.run(func() error { return a.closePartial(ctx, primary) })
		err := outcome(t, released, "TestClosePartial("+test.name+"): closePartial did not return")
		if !errors.Is(err, primary) {
			t.Errorf("TestClosePartial(%s): got err == %v, want the constructor's failure", test.name, err)
		}
		cleanup := false
		for _, name := range test.failing {
			got, want := errors.Is(err, rec.fails[name]), slices.Contains(test.want, name)
			if got != want {
				t.Errorf("TestClosePartial(%s): the error includes the %s step's failure: got %t, want %t",
					test.name, name, got, want)
			}
			cleanup = cleanup || got
		}
		if cleanup != test.wantErr {
			t.Errorf("TestClosePartial(%s): the error includes a failure of the release: got %t, want %t",
				test.name, cleanup, test.wantErr)
		}
		if got := rec.ran(); !slices.Equal(got, test.want) {
			t.Errorf("TestClosePartial(%s): ran %v, want %v", test.name, got, test.want)
		}
	}
}

// TestShutdownAdmission races calls into an Application against its Shutdown. Each call must either be refused with
// the retryable TemporaryUnavailable error that the transport handlers send through errors.ToStatus as Unavailable,
// or be admitted and then canceled. The policy returns context.Canceled if it sees cancellation before its catalog
// read; otherwise the held catalog records the read and returns errShutdown. Every recorded read must precede backend
// closure. It is a single scenario whose interleaving the race detector checks, not a table.
func TestShutdownAdmission(t *testing.T) {
	t.Parallel()

	const calls = 8
	ts := newTasks(t)
	rec := newRecorder(t, nil, nil)
	hold := newBlocker(true)
	t.Cleanup(hold.open)
	a := newApp(t, hold, rec, everyStep...)

	var results []*result.Value[struct{}]
	for range calls {
		results = append(results, ts.run(func() error { return inspect(t.Context(), a) }))
	}
	closed := ts.run(func() error { return a.Shutdown(t.Context()) })
	if err := outcome(t, closed, "TestShutdownAdmission: Shutdown did not return"); err != nil {
		t.Errorf("TestShutdownAdmission: Shutdown: got err == %v, want err == nil", err)
	}
	catalogReads := 0
	for i, r := range results {
		err := outcome(t, r, "TestShutdownAdmission: a call did not return")
		switch {
		case errors.Is(err, errShutdown):
			catalogReads++
		case err == context.Canceled:
			// The policy's pre-read check returned without entering the held catalog.
		case !classified(err, pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, false):
			t.Errorf("TestShutdownAdmission: call %d: got %v, want shutdown cancellation or a TemporaryUnavailable error", i, err)
		}
	}
	want := append(slices.Repeat([]string{"call"}, catalogReads), everyStep...)
	if got := rec.ran(); !slices.Equal(got, want) {
		t.Errorf("TestShutdownAdmission: ran %v, want %v", got, want)
	}
}
