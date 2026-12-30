package cache

import (
	"fmt"
	"io"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/gostdlib/base/concurrency/sync"
)

// memory is the account of a [Cache]'s memory bytes: the scratch buffers of its loads in progress, the payloads that
// those loads are filling and the bytes of its memory entries, resident or retired, until their cleanup. It charges
// logical bytes, not allocator overhead, and never waits for room. Its methods are safe for concurrent use; it must not
// be copied.
type memory struct {
	// limit is the most bytes that the account charges at once. It is positive and never changes.
	limit int64

	// mu guards used and every charge's released flag. It is held only for bounded arithmetic.
	mu sync.Mutex
	// used is the sum of the unreleased charges' bytes, never more than limit.
	used int64
}

// take charges n bytes against m and returns the [charge] that holds them, which the caller must release exactly once.
// A negative n fails with a permanent InvalidArgument error, an n larger than m's whole limit with a permanent request
// ResourceExhausted error and an n that fits m's limit but not the room that unreleased charges leave with a retryable
// resource ResourceExhausted error that carries warning-level log metadata; every failure charges nothing. A zero n
// always succeeds. take never waits and performs no I/O; ctx supplies only diagnostics.
func (m *memory) take(ctx context.Context, n int64) (*charge, error) {
	switch {
	case n < 0:
		return nil, errors.ErrInvalidArgument(ctx, fmt.Errorf("cache memory charge of %d bytes is negative", n))
	case n > m.limit:
		cause := fmt.Errorf("cache memory charge of %d bytes exceeds the whole %d byte limit", n, m.limit)
		return nil, errors.E(ctx, errors.CatRequest, errors.TypeResourceExhausted, errors.Join(cause, errors.ErrPermanent))
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.used > m.limit-n {
		cause := fmt.Errorf("cache memory has %d of %d bytes free, %d needed", m.limit-m.used, m.limit, n)
		return nil, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, cause, errors.WithLogLevel(errors.LevelWarn))
	}
	m.used += n
	return &charge{memory: m, bytes: n}, nil
}

// charge is one grant of [memory.take]. Its release is idempotent and safe for concurrent use.
type charge struct {
	// memory is the account that the charge holds bytes of.
	memory *memory
	// bytes is the count of bytes that the charge holds.
	bytes int64
	// released reports that release has returned the bytes. memory.mu guards it.
	released bool
}

// release returns c's bytes to its account the first time and does nothing later or for a nil c.
func (c *charge) release() {
	if c == nil {
		return
	}
	c.memory.mu.Lock()
	defer c.memory.mu.Unlock()
	if !c.released {
		c.released = true
		c.memory.used -= c.bytes
	}
}

// memoryBacking is the [backing] of a memory entry: verified bytes that it owns exclusively and the [charge] that
// accounts for them. Its methods are safe for concurrent use; it must not be copied.
type memoryBacking struct {
	// charge holds the memory bytes of data until Close.
	charge *charge

	// mu guards the fields below. Reads hold it for one bounded copy.
	mu sync.Mutex
	// data is the verified bytes, which nothing writes once the backing exists, or nil once Close has run.
	data []byte
	// closed reports that Close has run.
	closed bool
}

// ReadAt copies len(p) bytes of b's data from byte offset off into p with [staging.File.ReadAt]'s semantics: a read
// that reaches the end of the data returns exactly [io.EOF] with the bytes read before it, and an empty p returns zero
// and nil. A negative off and a read once Close has run fail with a permanent InvalidArgument error, and a done ctx
// with a Canceled or DeadlineExceeded request error that keeps ctx's error as its cause, each reading nothing.
func (b *memoryBacking) ReadAt(ctx context.Context, p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, errors.ErrInvalidArgument(ctx, fmt.Errorf("cache memory read at negative offset %d", off))
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return 0, errors.ErrInvalidArgument(ctx, errors.New("cache memory read after close"))
	}
	if err := ctx.Err(); err != nil {
		return 0, contextError(ctx, err)
	}
	if len(p) == 0 {
		return 0, nil
	}
	if off >= int64(len(b.data)) {
		return 0, io.EOF
	}
	n := copy(p, b.data[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

// Close drops b's data and releases its charge the first time; it always succeeds, so a memory entry's cleanup never
// stays pending. ctx is unused.
func (b *memoryBacking) Close(context.Context) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.closed {
		b.closed = true
		b.data = nil
		b.charge.release()
	}
	return nil
}
