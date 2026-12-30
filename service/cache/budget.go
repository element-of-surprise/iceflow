package cache

import (
	"fmt"
	"io"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/gostdlib/base/concurrency/sync"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

var (
	residentHandle = metric.WithAttributes(attribute.String("path", "resident"))
	deliveryHandle = metric.WithAttributes(attribute.String("path", "delivery"))
)

// budget is a shared bound on the logical handles acquired through it across entries. Each of its slots is in use from
// an acquisition's reservation until that acquisition is refused, or, once it is granted, until its handle's first
// Close returns, so at most its limit of pending acquisitions and open handles of all of its entries exist at once. It
// counts a logical resource, open handles, not workers: it runs no work, starts no goroutine and never waits for a
// slot.
//
// The budget grants no handle itself. It reserves a slot and then calls [entry.acquire], so each entry's own handle
// bound still applies, and it holds no lock, entry, handle or context of its own once acquire returns; each handle
// that it grants refers to it. It owns no entry or file and evicts, cleans up, reserves and refunds nothing: its caller
// still owes every entry's eviction, and a handle's Close cleans up as [handle.Close] does. Its slots count handles,
// not file descriptors, bytes or disk charge, so a handle's slot is reusable once its first Close returns even if that
// Close's cleanup failed and the entry's file keeps its bytes and its whole disk charge until a retry succeeds.
//
// It bounds only the acquisitions made through it: a direct [entry.acquire] or another budget takes none of its slots.
// The private [index] constructs one budget, and every one of its lookups acquires through it, as does every delivery
// of a [Cache] fill through [budget.share], so the budget bounds the handles of that index's entries. A [Cache] owns
// one index, so [Args.Handles] is that cache's handle bound; it is no bound across caches or on other handle owners.
//
// A budget is safe for concurrent use. Make one only with [newBudget] and use it only through the pointer that
// newBudget returns: the zero budget has no slot and refuses every acquisition.
type budget struct {
	// limit is the count of slots, which is positive. It never changes once newBudget returns.
	limit int
	// slots holds one resource for each slot in use. Slots are taken only without waiting and each is released
	// exactly once, by the refused acquisition or the handle that took it. A release without a take would not fail
	// loudly: it would free the slot of another acquisition or handle, silently admitting one more than limit, or
	// block if no slot is in use.
	slots sync.Semaphore
	// refusals counts failed reservations, not failed borrows or entry-level refusals.
	refusals metric.Int64Counter
}

// newBudget returns a budget of limit slots, the most pending acquisitions and open handles that it holds at once
// across all of its entries. limit is a count of handles, not of bytes or workers.
//
// It refuses a limit that is not positive with a permanent InvalidArgument error before it allocates anything, and
// then a ctx that is already done with a Canceled or DeadlineExceeded request error that keeps ctx's error as its
// cause. Failure to create the refusal counter returns Internal. It retains no context.
func newBudget(ctx context.Context, limit int) (*budget, error) {
	if limit <= 0 {
		return nil, errors.ErrInvalidArgument(ctx, fmt.Errorf("cache handle budget limit of %d is not positive", limit))
	}
	if err := ctx.Err(); err != nil {
		return nil, contextError(ctx, err)
	}
	refusals, err := context.Meter(ctx).Int64Counter("iceflow.cache.handle_refusals", metric.WithUnit("{request}"),
		metric.WithDescription("Handle reservations refused because the shared cache handle budget is full"))
	if err != nil {
		return nil, errors.E(ctx, errors.CatInternal, errors.TypeInternal, fmt.Errorf("creating cache handle refusal counter: %w", err))
	}
	return &budget{limit: limit, slots: sync.NewSemaphore(limit), refusals: refusals}, nil
}

// acquire reserves one of b's slots and returns a new open [Handle] to e's bytes that holds that slot until its first
// Close returns, besides the pin of e that [entry.acquire] takes for it.
//
// It refuses a nil e with a permanent InvalidArgument error and then a ctx that is already done with a Canceled or
// DeadlineExceeded request error that keeps ctx's error as its cause, both before it reserves a slot. It then reserves
// a slot without waiting and, if every slot is in use, fails with a retryable resource ResourceExhausted error that
// carries warning-level log metadata. Only then does it call [entry.acquire] with ctx, which may still refuse an
// evicted e, a ctx that has ended since the first check or an e that holds its own limit of pins; acquire then releases
// the slot that it reserved and returns that refusal unchanged. A refusal holds no slot or pin and returns the nil
// Handle.
//
// Slots are granted in no order and without fairness. A refused acquisition is never queued, even if a slot is
// released a moment later, and a slot is in use from its reservation, so an acquisition may be refused while another
// holds a slot that its entry then refuses. ctx is checked only before the reservation and by [entry.acquire] under
// e's lock; its cancellation interrupts neither the wait for that lock, which may last as long as a cleanup of e's
// file that holds it, nor anything after, and the reserved slot stays in use throughout that wait. ctx's later
// cancellation neither closes the handle nor frees its slot. acquire takes no lock of b and checks no authorization,
// registration or other eligibility of its caller; those are its caller's preconditions.
func (b *budget) acquire(ctx context.Context, e *entry) (Handle, error) {
	return b.grant(ctx, e, false)
}

// share reserves one of b's slots and returns a new open [Handle] to e's bytes exactly as [budget.acquire] does, except
// that it acquires through [entry.share], so it also serves an evicted e while its caller holds a delivery pin of e
// that [entry.hold] made.
func (b *budget) share(ctx context.Context, e *entry) (Handle, error) {
	return b.grant(ctx, e, true)
}

// grant is the body of [budget.acquire] and, with held true, of [budget.share].
func (b *budget) grant(ctx context.Context, e *entry, held bool) (Handle, error) {
	if e == nil {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("cache handle budget acquisition of a nil entry"))
	}
	if err := ctx.Err(); err != nil {
		return nil, contextError(ctx, err)
	}
	if !b.slots.TryAcquire() {
		if b.refusals != nil {
			path := residentHandle
			if held {
				path = deliveryHandle
			}
			b.refusals.Add(ctx, 1, path)
		}
		cause := fmt.Errorf("cache handle budget already holds its limit of %d handles", b.limit)
		return nil, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, cause, errors.WithLogLevel(errors.LevelWarn))
	}
	h, err := e.take(ctx, held)
	if err != nil {
		b.slots.Release()
		return nil, err
	}
	return &budgetHandle{budget: b, inner: h}, nil
}

// budgetHandle is the open, read-only [Handle] that [budget.acquire] returns. It passes reads, its size and its Closes
// through to the handle that [entry.acquire] returned, and it holds one slot of its budget until that handle's first
// Close returns. Its methods are safe for concurrent use, and it must not be copied.
//
// It relies on that entry handle's Close semantics and wraps no other Handle: the entry handle's first Close releases
// its pin before it returns, whether or not the cleanup that it then makes fails, and every later Close releases
// nothing and only retries a cleanup still pending. Locks are always taken in one order: the budgetHandle's mu, then
// the entry handle's, then its entry's, then the staging file's own lock. Reads take no lock of the budgetHandle, and
// no lock of the budget is ever taken.
type budgetHandle struct {
	// budget is the budget whose slot the handle holds.
	budget *budget
	// inner is the open handle that entry.acquire returned, whose first Close releases its pin of its entry.
	inner Handle

	// mu guards released and holds the handle's Closes one at a time, so that only the first releases the slot. It
	// precedes inner's lock in the lock order.
	mu sync.Mutex
	// released reports that a Close of inner has returned and the handle's slot has been released.
	released bool
}

// Reader returns the entry handle's [io.ReaderAt], as [handle.Reader] describes. It exposes only ReadAt, so it can
// neither write nor close nor clean up the file, and every ReadAt through it that runs once h's first Close has closed
// the entry handle fails with a permanent InvalidArgument error, whether or not that Close's cleanup failed.
func (h *budgetHandle) Reader() io.ReaderAt {
	return h.inner.Reader()
}

// Size returns the verified length, in bytes, of h's bytes, as [handle.Size] describes. It stays available after
// Close and grants no permission to read.
func (h *budgetHandle) Size() int64 {
	return h.inner.Size()
}

// Close closes the entry handle and, the first time, releases h's slot of its budget once that handle's Close has
// returned, whether it succeeded or failed: by then the entry handle has released its pin, so the slot may be reused
// while a failed cleanup leaves the entry's file with its bytes and its whole disk charge. Every later Close calls the
// entry handle's Close again, so that it retries a cleanup still pending as [handle.Close] describes, and releases no
// slot. Close returns the entry handle's error unchanged.
//
// Closes of h run one at a time, each waiting for the one before it to return. The slot stays in use while the first
// waits for a read of h in progress, which may itself wait for the staging file's lock behind another handle's read,
// and while it cleans the entry's file up. Close takes no lock of the budget or of another handle and ignores the
// cancellation of the context that acquired h.
func (h *budgetHandle) Close() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	err := h.inner.Close()
	if !h.released {
		h.released = true
		h.budget.slots.Release()
	}
	return err
}
