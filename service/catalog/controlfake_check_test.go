package catalog_test

// Self-checks of the TEST-ONLY control dispatcher fake of controlfake_test.go. They drive only the fake over the fake
// Blob backend, so they show that the provider keeps the runtime-boundary-v1 obligations catalog tests rely on; they
// are not evidence about the catalog runtime.

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"testing"
	"time"
	"uuid"

	"github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/values/sizes"

	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// chScope is the scope of every self-check, the fake Blob backend's container and prefix.
var chScope = catalog.Scope{Account: "iceflowacct", Container: "iceflow", Prefix: "cat"}

const (
	chTTL       = 30 * time.Second
	chLifetimes = "control/lifetimes.pb"
)

type chPerm uint8

const (
	chAnyPerm chPerm = iota
	chPermanent
	chRetryable
)

// chCheckErr compares err with a row's expectation as a caller across the service boundary classifies it.
func chCheckErr(err error, wantErr bool, wantType errors.Type, perm chPerm) string {
	switch {
	case err == nil && wantErr:
		return "got err == nil, want err != nil"
	case err != nil && !wantErr:
		return fmt.Sprintf("got err == %v, want err == nil", err)
	case err == nil:
		return ""
	}
	d := errors.Details(err)
	if got := errors.Type(d.GetKind()); wantType != errors.TypeUnknown && got != wantType {
		return fmt.Sprintf("got error type %v, want %v: %v", got, wantType, err)
	}
	switch {
	case perm == chPermanent && !d.GetPermanent():
		return fmt.Sprintf("got a retryable error, want a permanent one: %v", err)
	case perm == chRetryable && d.GetPermanent():
		return fmt.Sprintf("got a permanent error, want a retryable one: %v", err)
	}
	return ""
}

// chEnv is one fake Blob backend with the durable control model of its scope.
type chEnv struct {
	fb *fakeBlob
	d  *chDispatcher
}

// newCHEnv returns an empty backend and dispatcher with an 8 MiB default policy that edit may change.
func newCHEnv(t *testing.T, edit func(*chPolicy)) chEnv {
	t.Helper()
	fb := newFakeBlob(t, chScope.Container, chScope.Prefix)
	p := chDefaultPolicy(chScope, 8*sizes.MiB)
	if edit != nil {
		edit(&p)
	}
	return chEnv{fb: fb, d: newCHDispatcher(t, fb, p)}
}

// chTight is a policy edit for capacity checks: capacity retained bytes and one 100-byte pool for the lifetimes
// registry.
func chTight(capacity int64) func(*chPolicy) {
	return func(p *chPolicy) {
		p.Capacity = capacity
		p.Anchors = map[string]int64{chLifetimes: 100}
	}
}

// attach attaches a new client with a fresh incarnation, as a new catalog Store does.
func (e chEnv) attach(t *testing.T) *chClient {
	t.Helper()
	p := e.d.policy
	c, err := e.d.Attach(catalog.ControlAttachArgs{Scope: p.Scope, Incarnation: uuid.New().String(), RetainedControlBytes: p.Capacity})
	if err != nil {
		t.Fatalf("chEnv.attach: %v", err)
	}
	return c.(*chClient)
}

func (e chEnv) refresh(t *testing.T, c catalog.ControlClient) {
	t.Helper()
	if err := c.Refresh(t.Context()); err != nil {
		t.Fatalf("chEnv.refresh: %v", err)
	}
}

// create returns an If-None-Match create of data at rel.
func (e chEnv) create(rel string, data []byte) blob.PutArgs {
	return blob.PutArgs{
		Location: e.fb.location(rel), Body: &chBody{data: data}, Size: int64(len(data)), SHA256: sha256.Sum256(data),
		IfNoneMatch: true,
	}
}

// replace returns an If-Match replacement of etag at rel by data.
func (e chEnv) replace(rel string, data []byte, etag blob.ETag) blob.PutArgs {
	p := e.create(rel, data)
	p.IfNoneMatch, p.IfMatch = false, etag
	return p
}

// write writes w and fails the test unless it succeeds.
func (e chEnv) write(t *testing.T, c catalog.ControlClient, w catalog.ControlWrite) blob.WriteResult {
	t.Helper()
	res, err := c.Write(t.Context(), w)
	if err != nil {
		t.Fatalf("chEnv.write(%s): %v", w.Put.Location, err)
	}
	return res
}

// puts counts the physical Puts sent to rel, or to any name when rel is empty.
func (e chEnv) puts(rel string) int {
	match := func(r fakeRequest) bool { return r.Op == fakePut }
	if rel != "" {
		match = e.fb.on(fakePut, rel)
	}
	return len(e.fb.journal(fakeSent, match))
}

func (e chEnv) etag(t *testing.T, rel string) blob.ETag {
	t.Helper()
	o, ok := e.fb.object(rel)
	if !ok {
		t.Fatalf("chEnv.etag(%q): no such blob", rel)
	}
	return o.ETag
}

// opState is the recorded state of operation id, or zero when none was recorded.
func (e chEnv) opState(id uuid.UUID) chOpState {
	op, _ := e.d.op(id)
	return op.State
}

func chW(work catalog.ControlWork, use catalog.ControlUse, begin *catalog.ControlCompletionBudget, put blob.PutArgs) catalog.ControlWrite {
	return catalog.ControlWrite{ID: uuid.New(), Work: work, Use: use, Begin: begin, Put: put}
}

func chBegin(n int64) *catalog.ControlCompletionBudget {
	return &catalog.ControlCompletionBudget{RetainedBytes: n}
}

func chBytes(n int, b byte) []byte { return bytes.Repeat([]byte{b}, n) }

func chNewTx() model.TransactionID { return model.TransactionID(uuid.New().String()) }

func chTxRel(tx model.TransactionID, rest string) string {
	return "transactions/" + string(tx) + "/" + rest
}

// chUnknownETag is a strong ETag the fake backend never issues in a self-check.
var chUnknownETag = blob.ETag(fmt.Sprintf(`"0x8DE%012X"`, 0xFFFFFF))

// chCall is a call running on a pool goroutine while the test drives the fake Blob backend's barriers.
type chCall struct {
	// done is closed once the call returned or the pool declined it.
	done     chan struct{}
	declined bool
	err      error
}

// chGo runs f on a goroutine of ctx's worker pool.
func chGo(ctx context.Context, f func() error) *chCall {
	c := &chCall{done: make(chan struct{})}
	run := func() {
		defer close(c.done)
		c.err = f()
	}
	if !context.Pool(ctx).Submit(ctx, run) {
		c.declined = true
		close(c.done)
	}
	return c
}

// wait returns the call's error once it returned. A call still running after fakeGuard fails the test without being
// waited for any longer: the test's end then cancels t.Context, from which every call's context derives or else has its
// own fakeGuard deadline, and stops the fake Blob backend, which releases each barrier the call may be parked at.
func (c *chCall) wait(t *testing.T) error {
	t.Helper()
	timer := time.NewTimer(fakeGuard)
	defer timer.Stop()
	select {
	case <-c.done:
	case <-timer.C:
		t.Fatalf("chCall.wait: the call is still running after %v", fakeGuard)
	}
	if c.declined {
		t.Fatalf("chCall.wait: the worker pool declined the call")
	}
	return c.err
}

// chDeadline is a context whose deadline passes when the test calls expire, so a parked call observes
// DeadlineExceeded at a chosen point without a timer.
type chDeadline struct {
	context.Context
	done chan struct{}

	mu      sync.Mutex
	expired bool
}

func newCHDeadline(parent context.Context) *chDeadline {
	return &chDeadline{Context: parent, done: make(chan struct{})}
}

func (c *chDeadline) Done() <-chan struct{} { return c.done }

func (c *chDeadline) Err() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.expired {
		return context.DeadlineExceeded
	}
	return nil
}

func (c *chDeadline) expire() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.expired = true
	close(c.done)
}

// chWaiting is a live context that signals the first time a call asks for its Done channel, as a call blocking until
// it ends does. It lets a test tell a call that waits from one that returned without waiting, with no sleep.
type chWaiting struct {
	context.Context
	waiting chan struct{}
	signal  func()
}

func newCHWaiting(parent context.Context) *chWaiting {
	w := &chWaiting{Context: parent, waiting: make(chan struct{})}
	w.signal = sync.OnceFunc(func() { close(w.waiting) })
	return w
}

func (w *chWaiting) Done() <-chan struct{} {
	w.signal()
	return w.Context.Done()
}
