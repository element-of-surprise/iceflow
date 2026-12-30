package cache

import (
	"fmt"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/staging"
	"github.com/gostdlib/base/concurrency/sync"
)

// tracker counts a [Cache]'s outstanding work: its public calls in progress, each of which joins its own cancellation
// watcher before it returns, and its parked request jobs, each of which holds one count from before it can run until
// it can no longer touch the cache's state. Its methods are safe for concurrent use; it must not be copied.
type tracker struct {
	// mu guards the fields below.
	mu sync.Mutex
	// n is the count of outstanding work.
	n int
	// idle is closed once n falls to zero; add replaces it when n rises from zero. It is nil before the first add.
	idle chan struct{}
}

// add counts n more outstanding works; n must be positive.
func (t *tracker) add(n int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.n == 0 {
		t.idle = make(chan struct{})
	}
	t.n += n
}

// done ends one outstanding work, waking every wait once none remains.
func (t *tracker) done() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.n--
	if t.n == 0 {
		close(t.idle)
	}
}

// wait returns nil once no work is outstanding, or a retryable Canceled or DeadlineExceeded request error that keeps
// ctx's error as its cause once ctx ends first. It holds no lock while it waits.
func (t *tracker) wait(ctx context.Context) error {
	t.mu.Lock()
	idle := t.idle
	n := t.n
	t.mu.Unlock()
	if n == 0 {
		return nil
	}
	select {
	case <-idle:
		return nil
	case <-ctx.Done():
		return contextError(ctx, ctx.Err())
	}
}

// spill is a [Cache]'s optional local disk: the staging Scope that alone creates its files and the account of the
// logical bytes that those files reserve, bounded by [Args.DiskBytes] independently of the shared disk Ledger that the
// Scope also charges. Its methods are safe for concurrent use; it must not be copied.
type spill struct {
	// scope creates every file of the spill. The cache closes it only once its index owns no entry.
	scope staging.Scope
	// limit is the most bytes that the spill's files reserve at once. It is positive and never changes.
	limit int64

	// mu guards used.
	mu sync.Mutex
	// used is the sum of the bytes of the spill's files whose cleanup has not yet succeeded.
	used int64
}

// take charges n positive bytes against s. An n larger than s's whole limit fails with a permanent request
// ResourceExhausted error and an n that fits the limit but not the room that s's files leave with a retryable
// resource ResourceExhausted error that carries warning-level log metadata; each charges nothing. take never waits.
func (s *spill) take(ctx context.Context, n int64) error {
	if n > s.limit {
		cause := fmt.Errorf("cache disk charge of %d bytes exceeds the whole %d byte limit", n, s.limit)
		return errors.E(ctx, errors.CatRequest, errors.TypeResourceExhausted, errors.Join(cause, errors.ErrPermanent))
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.used > s.limit-n {
		cause := fmt.Errorf("cache disk has %d of %d bytes free, %d needed", s.limit-s.used, s.limit, n)
		return errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, cause, errors.WithLogLevel(errors.LevelWarn))
	}
	s.used += n
	return nil
}

// give returns n bytes that a take charged to s.
func (s *spill) give(n int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.used -= n
}

// diskBacking is the [backing] of a disk entry: the sealed staging File that the entry owns and the bytes it charges
// to its spill. Its Close returns those bytes only once the File's own Close has succeeded, so a failed cleanup keeps
// both the File's Ledger reservation and the spill's charge. Its methods are safe for concurrent use; it must not be
// copied.
type diskBacking struct {
	// file holds the entry's bytes.
	file staging.File
	// spill is the account that bytes are charged to.
	spill *spill
	// bytes is the count of bytes charged to spill, the file's ceiling.
	bytes int64

	// mu guards released.
	mu sync.Mutex
	// released reports that bytes have been returned to spill.
	released bool
}

// ReadAt reads from b's file exactly as [staging.File.ReadAt] does.
func (b *diskBacking) ReadAt(ctx context.Context, p []byte, off int64) (int, error) {
	return b.file.ReadAt(ctx, p, off)
}

// Close closes and removes b's file as [staging.File.Close] does and returns its failure unchanged; once a Close has
// succeeded, the first returns b's bytes to its spill, and every later Close returns nil without returning them again.
func (b *diskBacking) Close(ctx context.Context) error {
	if err := b.file.Close(ctx); err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.released {
		b.released = true
		b.spill.give(b.bytes)
	}
	return nil
}
