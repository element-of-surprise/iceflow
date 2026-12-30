package cache

import (
	"fmt"
	"slices"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/concurrency/sync"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// capacityEviction and explicitEviction distinguish the only resident retirements reported as evictions.
var (
	capacityEviction = metric.WithAttributes(attribute.String("reason", "capacity"))
	explicitEviction = metric.WithAttributes(attribute.String("reason", "explicit"))
)

// indexArgs holds the required inputs of [newIndex]. Both are counts, not bytes, workers or file descriptors; [New]
// passes [Args.Entries] and [Args.Handles].
type indexArgs struct {
	// Entries is the most entries that the index owns at once: those resident under their keys together with those
	// retired whose successful cleanup the index has not yet observed, including any whose cleanup the Close of a
	// handle has already completed, and the places that [index.claim] reserved for loads in progress. It must be
	// positive.
	Entries int
	// Handles is the limit of the one [budget] through which every lookup of the index acquires its handle: the most
	// pending acquisitions and open handles of all of the index's entries at once. It must be positive.
	Handles int
}

// validate returns an error that describes the first invalid field of a, or nil.
func (a indexArgs) validate() error {
	switch {
	case a.Entries <= 0:
		return fmt.Errorf("cache index entry bound of %d is not positive", a.Entries)
	case a.Handles <= 0:
		return fmt.Errorf("cache index handle bound of %d is not positive", a.Handles)
	}
	return nil
}

// newIndex returns an empty, open index that owns at most a.Entries entries at once and makes the acquisition of every
// one of its lookups through one new [budget] of a.Handles slots.
//
// It refuses invalid [indexArgs] with a permanent InvalidArgument error and then a ctx that is already done with a
// Canceled or DeadlineExceeded request error that keeps ctx's error as its cause, both before it allocates anything;
// a ctx that ends just after that check may still make [newBudget] refuse it in the same way. newIndex retains no
// context and starts no work. Failure to register the eviction counter with ctx's meter returns Internal.
func newIndex(ctx context.Context, a indexArgs) (*index, error) {
	if err := a.validate(); err != nil {
		return nil, errors.ErrInvalidArgument(ctx, err)
	}
	if err := ctx.Err(); err != nil {
		return nil, contextError(ctx, err)
	}
	b, err := newBudget(ctx, a.Handles)
	if err != nil {
		return nil, err
	}
	evictions, err := context.Meter(ctx).Int64Counter("iceflow.cache.evictions", metric.WithUnit("{entry}"),
		metric.WithDescription("Resident entries detached by explicit eviction or capacity pressure"))
	if err != nil {
		return nil, errors.E(ctx, errors.CatInternal, errors.TypeInternal, fmt.Errorf("creating cache eviction counter: %w", err))
	}
	return &index{limit: a.Entries, budget: b, evictions: evictions, resident: map[model.ObjectKey]*entry{}, retired: map[*entry]struct{}{}}, nil
}

// index is a private owner of verified entries, each resident under its complete [model.ObjectKey]: its location
// exactly as given, which is never normalized, and its digest, of which the all-zero digest is an ordinary value. Every
// lookup acquires its handle of a resident entry through the index's one [budget], so at most its Handles pending
// acquisitions and open handles of all of its entries exist at once, and each entry's own handle bound still applies.
// The index owns at most its Entries entries at once, resident, retired or claimed: a retired entry keeps its place
// until the index observes that its cleanup has succeeded, however long open handles keep it pinned, and a place that
// [index.claim] reserved stays taken until [index.install], [index.unclaim] or [index.discard] consumes it, so a place
// is never freed by a count or by eviction alone. The index runs no work and starts no goroutine. Its callers drive
// every eviction, cleanup retry and observation. Its one replacement policy is first-in, first-out: [index.claim] and
// [index.evictOldest] retire the resident entry that became resident earliest; it has no expiry policy.
//
// An entry that [index.offer] or [index.install] accepts belongs to the index, which alone evicts it and owes its
// cleanup. The caller must then neither acquire, evict nor otherwise use that entry or any copy of its staging File,
// nor offer it to another index, and it must keep the index and any staging Scope that created the File open until
// [index.close] returns nil. A resident entry is therefore never evicted, so neither an acquisition nor a handle Close
// of it cleans its file up. The index cannot prove that a caller owns a candidate exclusively or that an entry belongs
// to no other index; both are its callers' preconditions.
//
// A lookup is local. A hit grants no authorization, registration or lifetime of the durable object, and a miss shows
// no durable object absent; those are its callers' concerns. A [Cache] constructs one index from [Args.Entries] and
// [Args.Handles]; its counts map to no memory or disk byte limit, which the cache charges separately.
//
// Locks are always taken in one order: the index's mu, then an entry's mu, then the staging file's own lock. The index
// holds its mu only over its own fields and over a resident entry's acquisition or delivery pin, which performs no I/O
// and waits only for that entry's brief critical sections, never over a candidate's inspection, a read or a cleanup,
// and no path holds an entry's lock while it takes the index's.
//
// An index is safe for concurrent use under those preconditions. Make one only with [newIndex] and use it only through
// the pointer that newIndex returns; it must not be copied. Every method of a nil or zero index except unclaim, which
// then does nothing, fails with a permanent InvalidArgument error rather than reporting a miss or a cleanup.
type index struct {
	// limit is the most entries that the index owns at once. It is positive and never changes once newIndex returns.
	limit int
	// budget is the one budget through which every lookup acquires its handle. It never changes once newIndex returns
	// and is nil only in a zero index.
	budget *budget
	// evictions counts detached residents, not cleanup attempts or freed storage.
	evictions metric.Int64Counter

	// mu guards the fields below. It precedes every entry's lock in the lock order.
	mu sync.Mutex
	// resident maps the complete key of each resident entry to that entry, which is not evicted.
	resident map[model.ObjectKey]*entry
	// retired holds each entry that the index has detached from resident but whose successful cleanup it has not yet
	// observed. Its entries are removed only by their pointers, never by their keys.
	retired map[*entry]struct{}
	// claims counts the places that claim reserved and that install, unclaim or discard has not yet consumed.
	claims int
	// fifo lists entries in the order in which they became resident. It may also hold entries that are no longer
	// resident, which oldest skips and compact drops, so it never holds more than twice limit entries plus one.
	fifo []*entry
	// closed reports that close has run, after which nothing is resident again and offer, lookup, pin, claim and
	// install refuse.
	closed bool
}

// offer transfers the ownership of e to x if, and only if, it returns true and a nil error. x then owns e's eviction
// and cleanup, as [index] describes, and lookups of e's key acquire handles of e until x evicts e or closes.
//
// e must be a live entry that [newEntry] or [fetch] returned, which the caller owns exclusively and which no handle,
// acquisition or other operation uses while offer runs. offer refuses a nil or zero e, an e that is evicted or whose
// cleanup has succeeded, and an e that holds a pin, each with a permanent InvalidArgument error; it inspects e under
// e's own lock and releases that lock before it takes x's. Then, under x's lock, it refuses a closed x with a
// permanent InvalidArgument error, a done ctx with a Canceled or DeadlineExceeded request error that keeps ctx's error
// as its cause, and an e that x already owns, resident or retired, with a permanent InvalidArgument error that leaves e
// x's. If a different entry is resident under e's exact key, offer returns false and a nil error, even when x is full:
// e is an ordinary duplicate, which neither replaces the resident entry nor is touched. Otherwise, if x already owns
// its limit of entries, resident or retired, offer refuses with a retryable resource ResourceExhausted error that
// carries warning-level log metadata; the places that [index.claim] reserved count against that limit too.
//
// A refusal or a duplicate transfers no ownership, and offer itself then changes neither e nor x, so whoever owned e
// before the call still owns it. An e that x already owns stays x's, and the call grants the caller no right to evict
// or otherwise use it, while an e that the caller owned stays the caller's, which still owes any eviction that it owed
// before. Nor does such a call make anything usable: an e that was readable and charged before it, such as a duplicate
// or an e that a full or closed x or a done ctx refuses, stays so, while a nil, zero, evicted or cleaned-up e is no
// more usable than it was.
//
// offer performs no I/O and checks no authorization, registration or confirmation of e's object; those are its
// caller's preconditions. Cancellation interrupts neither its wait for e's lock nor that for x's.
func (x *index) offer(ctx context.Context, e *entry) (bool, error) {
	if err := x.usable(ctx); err != nil {
		return false, err
	}
	if err := candidate(ctx, e); err != nil {
		return false, err
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.closed {
		return false, errors.ErrInvalidArgument(ctx, errors.New("cache index offer after close"))
	}
	if err := ctx.Err(); err != nil {
		return false, contextError(ctx, err)
	}
	_, owned := x.retired[e]
	r, dup := x.resident[e.key]
	switch {
	case owned || r == e:
		return false, errors.ErrInvalidArgument(ctx, errors.New("cache index offer of an entry that it already owns"))
	case dup:
		return false, nil
	case x.owned() >= x.limit:
		return false, x.full(ctx)
	}
	x.admit(e)
	return true, nil
}

// pin returns the entry resident in x under key's exact location and digest with one delivery pin that [entry.hold]
// took while x's lock kept the entry resident, or nil and a nil error if no entry is resident under key. The caller
// owns that pin and must drop it exactly once with [entry.release] and pinned true; until then the entry's bytes
// survive its eviction, so the caller may hand them out with [budget.share].
//
// It refuses a closed x with a permanent InvalidArgument error and a done ctx with a Canceled or DeadlineExceeded
// request error that keeps ctx's error as its cause, and it returns hold's refusal unchanged, each taking no pin. It
// performs no I/O.
func (x *index) pin(ctx context.Context, key model.ObjectKey) (*entry, error) {
	if err := x.usable(ctx); err != nil {
		return nil, err
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.closed {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("cache index pin after close"))
	}
	if err := ctx.Err(); err != nil {
		return nil, contextError(ctx, err)
	}
	e, ok := x.resident[key]
	if !ok {
		return nil, nil
	}
	if err := e.hold(ctx); err != nil {
		return nil, err
	}
	return e, nil
}

// holds reports whether an entry is resident in x under key's exact location and digest. The answer is an
// observation that a concurrent eviction, install or close may change at once; it grants nothing.
func (x *index) holds(ctx context.Context, key model.ObjectKey) (bool, error) {
	if err := x.usable(ctx); err != nil {
		return false, err
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	_, ok := x.resident[key]
	return ok, nil
}

// claim reserves one of x's places for a load in progress, which the caller must then consume exactly once with
// [index.install], [index.unclaim] or [index.discard]. While x owns its limit of entries, claim makes room in order:
// once, a reap of the retired entries, and then, one at a time, the retirement of the resident entry that became
// resident earliest, whose cleanup it attempts outside x's lock as [index.evict] does. An entry that open handles pin
// keeps its place after its retirement until its last handle closes, so claim may retire every resident entry and
// still fail.
//
// claim refuses a closed x with a permanent InvalidArgument error and a done ctx with a Canceled or DeadlineExceeded
// request error that keeps ctx's error as its cause. If no room appears after its one reap and at most x's limit of
// retirements, or no resident entry remains to retire, it fails with a retryable resource ResourceExhausted error that
// carries warning-level log metadata. Every refusal keeps observed cleanup failures as further causes; a successful
// claim logs them instead. Failed retirements remain owned by x until cleanup succeeds.
func (x *index) claim(ctx context.Context) error {
	if err := x.usable(ctx); err != nil {
		return err
	}
	var errs []error
	reaped := false
	// The rounds allow one reap and x's limit of retirements, each followed by a check for room, since no more than x's
	// limit of entries is ever resident. They are counted as a uint: the limit is a positive int, so the limit plus two
	// fits a uint even at math.MaxInt, where an int sum would wrap negative and allow no round at all.
	for range uint(x.limit) + 2 {
		x.mu.Lock()
		if x.closed {
			x.mu.Unlock()
			return joinPending(errors.ErrInvalidArgument(ctx, errors.New("cache index claim after close")), errs)
		}
		if err := ctx.Err(); err != nil {
			x.mu.Unlock()
			return joinPending(contextError(ctx, err), errs)
		}
		if x.owned() < x.limit {
			x.claims++
			x.mu.Unlock()
			if len(errs) != 0 {
				context.Log(ctx).Warn("cache entry claim encountered cleanup failures", "error", errors.Join(errs...))
			}
			return nil
		}
		var victim *entry
		if reaped || len(x.retired) == 0 {
			victim = x.oldest()
		}
		x.mu.Unlock()
		switch {
		case victim != nil:
			x.evictions.Add(ctx, 1, capacityEviction)
			if err := x.retire(ctx, victim); err != nil {
				errs = append(errs, err)
			}
		case !reaped:
			reaped = true
			if err := x.reap(ctx); err != nil {
				errs = append(errs, err)
			}
		default:
			return joinPending(x.full(ctx), errs)
		}
	}
	return joinPending(x.full(ctx), errs)
}

// unclaim returns one place that [index.claim] reserved and that the caller has not consumed. It performs no I/O and
// does nothing for a nil or zero x, which no claim can have succeeded on.
func (x *index) unclaim() {
	if x == nil || x.budget == nil {
		return
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	x.claims--
}

// install consumes the place that the caller's [index.claim] reserved and transfers e, a fresh verified entry that the
// caller owns exclusively and that holds no pin, to x in every case. If x is open and no other entry is resident under
// e's key, e becomes resident, as the newest entry of x's replacement order, and install returns e. Otherwise x
// retires e and returns the entry that is resident under e's key, or nil for a closed x together with a permanent
// InvalidArgument error; for such a retired e, the caller makes the first cleanup attempt with [index.retire], whose
// failure stays pending, owned by x, for a later reap, evict or close.
//
// With pin set, install takes one delivery pin of the returned entry, as [index.pin] does, while x's lock keeps it
// resident, and returns hold's refusal, if any, unchanged together with that entry, unpinned; so the caller compares
// the returned entry with e to learn whether it owes e's first cleanup attempt, whatever the error. The caller owns a
// pin only when install returns a nil error with pin set, and drops it exactly once with [entry.release] and pinned
// true. install ignores ctx's cancellation, since e's bytes are already verified, and performs no I/O.
func (x *index) install(ctx context.Context, e *entry, pin bool) (*entry, error) {
	if err := x.usable(ctx); err != nil {
		return nil, err
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	x.claims--
	if x.closed {
		x.retired[e] = struct{}{}
		return nil, errors.ErrInvalidArgument(ctx, errors.New("cache index install after close"))
	}
	kept, dup := x.resident[e.key]
	if dup {
		x.retired[e] = struct{}{}
	} else {
		x.admit(e)
		kept = e
	}
	if pin {
		if err := kept.hold(ctx); err != nil {
			return kept, err
		}
	}
	return kept, nil
}

// discard consumes the place that the caller's [index.claim] reserved for e, a pseudo-entry that the caller owns
// exclusively and that holds no pin, whose backing is the local bytes of a load that failed. x retires e and makes one
// cleanup attempt of it outside x's lock, as [index.evict] does, and returns that attempt's failure unchanged; the
// cleanup then stays pending, owned by x, for a later reap, evict or close. ctx supplies only diagnostics.
func (x *index) discard(ctx context.Context, e *entry) error {
	if err := x.usable(ctx); err != nil {
		return err
	}
	x.mu.Lock()
	x.claims--
	x.retired[e] = struct{}{}
	x.mu.Unlock()
	return x.retire(ctx, e)
}

// evictOldest retires the resident entry that became resident earliest, if any, as [index.evict] does for its key,
// and reports whether there was one, with the failure of its one cleanup attempt. An entry that open handles pin keeps
// its bytes until its last handle closes, so a true result does not show that any byte or place was freed. If ctx is
// already done when the index lock is acquired, it returns the request error without selecting a victim.
func (x *index) evictOldest(ctx context.Context) (bool, error) {
	if err := x.usable(ctx); err != nil {
		return false, err
	}
	x.mu.Lock()
	if err := ctx.Err(); err != nil {
		x.mu.Unlock()
		return false, contextError(ctx, err)
	}
	victim := x.oldest()
	x.mu.Unlock()
	if victim == nil {
		return false, nil
	}
	x.evictions.Add(ctx, 1, capacityEviction)
	return true, x.retire(ctx, victim)
}

// owned returns the count of entries that x owns, resident or retired, and of its places that claims reserved. The
// caller holds x.mu.
func (x *index) owned() int {
	return len(x.resident) + len(x.retired) + x.claims
}

// full returns the retryable resource ResourceExhausted error, with warning-level log metadata, of an index that
// owns its limit of entries.
func (x *index) full(ctx context.Context) error {
	cause := fmt.Errorf("cache index already owns its limit of %d entries", x.limit)
	return errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, cause, errors.WithLogLevel(errors.LevelWarn))
}

// admit makes e resident under its key as the newest entry of x's replacement order, compacting that order once its
// stale part outgrows x's limit. The caller holds x.mu and has checked that no entry is resident under e's key.
func (x *index) admit(e *entry) {
	x.resident[e.key] = e
	x.fifo = append(x.fifo, e)
	if len(x.fifo)-x.limit > x.limit {
		x.fifo = slices.DeleteFunc(x.fifo, func(o *entry) bool { return x.resident[o.key] != o })
	}
}

// oldest detaches the resident entry that became resident earliest from resident into retired and returns it, or
// returns nil if no entry is resident. It drops the stale entries that precede it from the replacement order. The
// caller holds x.mu and owes the returned entry's first cleanup attempt through [index.retire].
func (x *index) oldest() *entry {
	for len(x.fifo) > 0 {
		e := x.fifo[0]
		x.fifo[0] = nil
		x.fifo = x.fifo[1:]
		if x.resident[e.key] == e {
			delete(x.resident, e.key)
			x.retired[e] = struct{}{}
			return e
		}
	}
	return nil
}

// lookup returns a new open [Handle] to the bytes of the entry resident in x under key's exact location and digest,
// acquired through x's budget, or the nil Handle and a nil error if no entry is resident under key. That miss is
// local, as [index] describes.
//
// It refuses a key without a location with a permanent InvalidArgument error. Then, under x's lock, it refuses a closed
// x with a permanent InvalidArgument error and a done ctx with a Canceled or DeadlineExceeded request error that keeps
// ctx's error as its cause, so that a done ctx never reports a miss. It acquires a hit through [budget.acquire] while
// it still holds x's lock, so that no eviction or close detaches the entry in between, and returns that acquisition's
// refusal unchanged, such as the retryable ResourceExhausted error of a full budget or of an entry that holds its own
// limit of pins. A refusal returns the nil Handle. The handle holds its budget slot and its pin of the entry until its
// first Close, as [budgetHandle.Close] describes, and it keeps reading after x evicts the entry or closes.
//
// The acquisition performs no I/O and no cleanup, because a resident entry is never evicted, but cancellation
// interrupts neither the wait for x's lock nor that for the entry's.
func (x *index) lookup(ctx context.Context, key model.ObjectKey) (Handle, error) {
	if err := x.usable(ctx); err != nil {
		return nil, err
	}
	if key.Location() == "" {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("cache index lookup of a key without a location"))
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.closed {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("cache index lookup after close"))
	}
	if err := ctx.Err(); err != nil {
		return nil, contextError(ctx, err)
	}
	e, ok := x.resident[key]
	if !ok {
		return nil, nil
	}
	return x.budget.acquire(ctx, e)
}

// evict retires the entry resident in x under key's exact location and digest, if there is one. Under x's lock it
// detaches that entry, so that every later lookup of key misses and a later offer may make another entry resident
// under key, but x keeps owning the entry, and counting it against its limit, until it observes that the entry's
// cleanup has succeeded. Then, outside x's lock, evict makes one [entry.evict] attempt, which cleans the entry's file
// up if it holds no pin, and returns that attempt's failure unchanged; if it then observes the cleanup's success, x
// forgets the entry and frees its place.
//
// While the entry holds a pin, evict returns nil although the entry's file, its whole disk charge and its place in x
// all remain: its open handles keep reading, the Close of the last of them cleans the file up, and a later
// [index.reap] or [index.close] observes that and frees the place. A failed cleanup likewise stays pending, owned by x,
// until a reap or close retries it. If no entry is resident under key, evict returns nil and retries no retired entry's
// cleanup, so its nil does not show that x owns no entry of key. It refuses a key without a location with a permanent
// InvalidArgument error. Cancellation neither skips nor interrupts the cleanup, which is synchronous local I/O without
// a time bound, and ctx supplies only diagnostics.
func (x *index) evict(ctx context.Context, key model.ObjectKey) error {
	if err := x.usable(ctx); err != nil {
		return err
	}
	if key.Location() == "" {
		return errors.ErrInvalidArgument(ctx, errors.New("cache index eviction of a key without a location"))
	}
	x.mu.Lock()
	e, ok := x.resident[key]
	if ok {
		delete(x.resident, key)
		x.retired[e] = struct{}{}
	}
	x.mu.Unlock()
	if !ok {
		return nil
	}
	x.evictions.Add(ctx, 1, explicitEviction)
	return x.retire(ctx, e)
}

// reap makes one cleanup attempt of each entry that x has retired but whose successful cleanup it has not yet observed,
// and forgets each whose cleanup it then observes has succeeded, freeing its place in x. It takes a snapshot of those
// entries under x's lock and attempts them outside it, one at a time, so it attempts no entry retired after the
// snapshot. The attempt of an entry that still holds a pin cleans nothing up and keeps the entry, so a nil error shows
// only that no attempt failed, not that x owns no retired entry.
//
// reap returns the failures of all of its attempts unchanged, joined by [errors.Join], and retries none of them: each
// failed cleanup stays pending, owned by x, for a later reap or close. Cancellation neither skips nor interrupts an
// attempt, each of which is synchronous local I/O without a time bound, and ctx supplies only diagnostics.
func (x *index) reap(ctx context.Context) error {
	if err := x.usable(ctx); err != nil {
		return err
	}
	x.mu.Lock()
	pending := make([]*entry, 0, len(x.retired))
	for e := range x.retired {
		pending = append(pending, e)
	}
	x.mu.Unlock()
	var errs []error
	for _, e := range pending {
		if err := x.retire(ctx, e); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// close closes x for good. Under x's lock it marks x closed, after which every offer, lookup, pin, claim and install
// refuses with a permanent InvalidArgument error and no entry is resident again, and it retires every resident entry,
// which x keeps owning. Then, outside x's lock, it makes the one cleanup attempt of each retired entry that
// [index.reap] makes and returns that pass's failures unchanged. If none failed but x still owns a retired entry, as
// it does while an open handle pins one, or a place that a claim reserved, close returns a retryable resource
// TemporaryUnavailable error that carries warning-level log metadata.
//
// close returns nil only once x owns no entry or claimed place and its pass failed nowhere; only then has every
// entry's bytes been released and its whole charge with them, and only then may the caller close a staging Scope that
// created those files.
// Every later close retries and observes the pending cleanups in the same way and never reopens x. close does not wait
// for handles to close, and the handles of x's entries keep reading until their own Closes. Cancellation neither skips
// nor interrupts its cleanups, which are synchronous local I/O without a time bound, and ctx supplies only diagnostics.
func (x *index) close(ctx context.Context) error {
	if err := x.usable(ctx); err != nil {
		return err
	}
	x.mu.Lock()
	x.closed = true
	for _, e := range x.resident {
		x.retired[e] = struct{}{}
	}
	clear(x.resident)
	clear(x.fifo)
	x.fifo = nil
	x.mu.Unlock()
	if err := x.reap(ctx); err != nil {
		return err
	}
	x.mu.Lock()
	n, claims := len(x.retired), x.claims
	x.mu.Unlock()
	switch {
	case n > 0:
		cause := fmt.Errorf("cache index still owns %d retired entries whose cleanup it has not observed", n)
		return errors.E(ctx, errors.CatResource, errors.TypeTemporaryUnavailable, cause, errors.WithLogLevel(errors.LevelWarn))
	case claims > 0:
		cause := fmt.Errorf("cache index still has %d places claimed by loads in progress", claims)
		return errors.E(ctx, errors.CatResource, errors.TypeTemporaryUnavailable, cause, errors.WithLogLevel(errors.LevelWarn))
	}
	return nil
}

// usable returns a permanent InvalidArgument error if x is nil or zero, which no retry can make usable, and otherwise
// nil. It takes no lock, since a constructed index's budget never changes.
func (x *index) usable(ctx context.Context) error {
	if x == nil || x.budget == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("cache index that newIndex did not return"))
	}
	return nil
}

// retire makes one [entry.evict] attempt of e, which x has retired, outside x's lock and returns that attempt's failure
// unchanged. If it then observes, through [cleanedUp], that e's cleanup has succeeded, whether by this attempt or by an
// earlier one or the Close of a handle, it forgets e under x's lock. It deletes e by its pointer, so it never removes
// another entry resident under e's key, and a second deletion of e is harmless.
func (x *index) retire(ctx context.Context, e *entry) error {
	err := e.evict(ctx)
	if cleanedUp(e) {
		x.mu.Lock()
		delete(x.retired, e)
		x.mu.Unlock()
	}
	return err
}

// candidate returns a permanent InvalidArgument error if e cannot be offered to an index, because it is nil or zero,
// evicted or cleaned up, or holds a pin, and otherwise nil. It reads e's mutable state under e's lock and releases that
// lock before it returns; e's key and backing never change once newEntry returns.
func candidate(ctx context.Context, e *entry) error {
	if e == nil || e.key.Location() == "" || e.backing == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("cache index offer of a nil or zero entry"))
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	switch {
	case e.evicted || e.cleaned:
		return errors.ErrInvalidArgument(ctx, errors.New("cache index offer of an evicted entry"))
	case e.pins > 0:
		return errors.ErrInvalidArgument(ctx, fmt.Errorf("cache index offer of an entry with %d open handles", e.pins))
	}
	return nil
}

// cleanedUp reports whether a cleanup of e's file has succeeded, reading that under e's lock, which it releases before
// it returns.
func cleanedUp(e *entry) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.cleaned
}
