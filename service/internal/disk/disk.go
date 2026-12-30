// Package disk accounts, in memory, for an instance's shared disposable-disk quota. A [Ledger] charges each
// [Reservation]'s caller-declared byte demand against one fixed reservable capacity and credits the charge back when
// the Reservation is released.
//
// It is accounting only. It neither discovers, measures nor enforces a volume or filesystem quota, performs no I/O,
// and neither stops work nor joins or deletes files; it is no admission permit, cleanup owner or NodeHost owner. Each
// call to [New] creates an independent account, so the bytes of one quota are bounded only when every consumer of that
// quota shares the single Ledger that composition constructs for it.
package disk

import (
	"fmt"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/gostdlib/base/concurrency/sync"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// Args holds the required byte counts that bound a [Ledger]. They are caller declarations, not measurements: the
// reservable capacity is [Args.QuotaBytes] less [Args.FixedBytes] and [Args.HeadroomBytes], and it must be positive.
type Args struct {
	// QuotaBytes is the usable disposable-disk quota, in bytes, that the Ledger's grants, fixed overhead and headroom
	// share. It must be positive.
	QuotaBytes int64
	// FixedBytes is overhead, in bytes, that the quota holds outside every grant. It must not be negative; zero means
	// that there is none.
	FixedBytes int64
	// HeadroomBytes is the safety margin, in bytes, that no grant may consume. It must be positive.
	HeadroomBytes int64
}

// validate returns a plain error unless a's quota and headroom are positive, its fixed overhead is nonnegative and
// its quota exceeds its fixed overhead and headroom together, leaving at least one reservable byte. It compares by
// subtraction, so no sum can overflow.
func (a Args) validate() error {
	switch {
	case a.QuotaBytes <= 0:
		return fmt.Errorf("disk quota of %d bytes is not positive", a.QuotaBytes)
	case a.HeadroomBytes <= 0:
		return fmt.Errorf("disk headroom of %d bytes is not positive", a.HeadroomBytes)
	case a.FixedBytes < 0:
		return fmt.Errorf("fixed disk overhead of %d bytes is negative", a.FixedBytes)
	case a.FixedBytes >= a.QuotaBytes-a.HeadroomBytes:
		return fmt.Errorf(
			"disk quota of %d bytes leaves nothing reservable beside %d fixed and %d headroom bytes",
			a.QuotaBytes, a.FixedBytes, a.HeadroomBytes,
		)
	}
	return nil
}

// account is the shared state of every copy of one [Ledger] and of every [Reservation] it grants.
type account struct {
	// mu guards used and every grant's released flag. It is held only for bounded arithmetic and field access.
	mu sync.Mutex
	// capacity is the positive reservable byte count, fixed at construction.
	capacity int64
	// used is the sum of the unreleased grants' bytes, never more than capacity.
	used int64
	// refusals counts only capacity refusals, outside the accounting lock.
	refusals metric.Int64Counter
	// reserved records logical grant and refund deltas, outside the accounting lock.
	reserved metric.Int64UpDownCounter
}

// Ledger is a copyable handle to one in-memory reservation account. Copies share that account, so a grant made
// through any copy consumes capacity for all of them. It is safe for concurrent use and needs no closing. Construct it
// with [New]: the zero Ledger is invalid.
type Ledger struct {
	account *account
}

// New returns a [Ledger] whose reservable capacity is a's quota less its fixed overhead and headroom, with nothing
// reserved. Invalid [Args] fail with a permanent InvalidArgument error and the zero Ledger. New obtains the
// refusal and reserved-byte instruments from ctx's meter; an instrument error returns Internal and no Ledger. Neither ctx's
// deadline nor cancellation affects construction, and the Ledger retains no context.
func New(ctx context.Context, a Args) (Ledger, error) {
	if err := a.validate(); err != nil {
		return Ledger{}, errors.ErrInvalidArgument(ctx, err)
	}
	meter := context.Meter(ctx)
	refusals, err := meter.Int64Counter("iceflow.disk.reservation_refusals", metric.WithUnit("{request}"),
		metric.WithDescription("Logical disk reservations refused by total capacity or existing reservations"))
	if err != nil {
		return Ledger{}, errors.E(ctx, errors.CatInternal, errors.TypeInternal, fmt.Errorf("creating disk refusal counter: %w", err))
	}
	reserved, err := meter.Int64UpDownCounter("iceflow.disk.reserved_bytes", metric.WithUnit("By"),
		metric.WithDescription("Logical bytes held by outstanding disk reservations, not filesystem allocation"))
	if err != nil {
		return Ledger{}, errors.E(ctx, errors.CatInternal, errors.TypeInternal, fmt.Errorf("creating reserved disk byte counter: %w", err))
	}
	return Ledger{account: &account{capacity: a.QuotaBytes - a.HeadroomBytes - a.FixedBytes, refusals: refusals, reserved: reserved}}, nil
}

// Reserve makes one attempt to charge bytes against l's free capacity and returns the [Reservation] that holds the
// charge. Reserve the whole bounded demand that the work will place on disk before its I/O starts, not an amount it
// has already written. Reserve never waits for capacity, queues, retries or touches a filesystem.
//
// A zero Ledger and nonpositive bytes fail with a permanent InvalidArgument error, and a demand larger than l's whole
// capacity with a permanent request ResourceExhausted error, whatever ctx's state. Otherwise ctx is checked immediately
// before accounting: a done ctx fails with a Canceled or DeadlineExceeded request error that keeps ctx's error as its
// cause. A demand that fits l's capacity but not the capacity that unreleased grants leave free fails with a retryable
// resource ResourceExhausted error. Each capacity refusal counts once, with reason capacity or in_use respectively.
// Every failure returns the zero Reservation and charges nothing.
//
// A granted charge stands even if ctx ends afterward. The caller owns the returned Reservation and must release it as
// [Reservation.Release] requires; until then its bytes stay charged.
func (l Ledger) Reserve(ctx context.Context, bytes int64) (Reservation, error) {
	switch {
	case l.account == nil:
		return Reservation{}, errors.ErrInvalidArgument(ctx, errors.New("disk reservation through the zero Ledger"))
	case bytes <= 0:
		return Reservation{}, errors.ErrInvalidArgument(ctx, fmt.Errorf("disk reservation of %d bytes is not positive", bytes))
	case bytes > l.account.capacity:
		l.account.refusals.Add(ctx, 1, metric.WithAttributes(attribute.String("reason", "capacity")))
		cause := fmt.Errorf("disk reservation of %d bytes exceeds the whole capacity of %d bytes", bytes, l.account.capacity)
		return Reservation{}, errors.E(ctx, errors.CatRequest, errors.TypeResourceExhausted, errors.Join(cause, errors.ErrPermanent))
	}
	free, err := l.account.charge(ctx, bytes)
	switch {
	case err != nil:
		return Reservation{}, contextError(ctx, err)
	case bytes > free:
		l.account.refusals.Add(ctx, 1, metric.WithAttributes(attribute.String("reason", "in_use")))
		cause := fmt.Errorf("disk reservation of %d bytes exceeds the %d bytes that unreleased grants leave free", bytes, free)
		return Reservation{}, errors.E(
			ctx, errors.CatResource, errors.TypeResourceExhausted, cause, errors.WithLogLevel(errors.LevelWarn),
		)
	}
	l.account.reserved.Add(ctx, bytes)
	return Reservation{grant: &grant{account: l.account, bytes: bytes}}, nil
}

// charge returns ctx's error and charges nothing if ctx is done once a.mu is held. Otherwise it returns the free bytes
// that it observed and adds bytes, which must be positive, to a.used only if they fit within them.
func (a *account) charge(ctx context.Context, bytes int64) (free int64, err error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	free = a.capacity - a.used
	if bytes <= free {
		a.used += bytes
	}
	return free, nil
}

// grant is the shared state of every copy of one [Reservation].
type grant struct {
	// account is the account that the charge consumes.
	account *account
	// bytes is the positive charge.
	bytes int64
	// released records whether the charge has been credited back to account. account.mu guards it.
	released bool
}

// Reservation is a copyable handle to one charge that a [Ledger] granted. Copies share that charge, so releasing any
// of them releases it for all. The zero Reservation is invalid.
type Reservation struct {
	grant *grant
}

// Release credits r's charge back to its [Ledger] the first time any copy of r is released; later and concurrent
// releases through any copy return nil without crediting it again. Release ignores ctx's deadline and cancellation:
// ctx supplies diagnostics and metric context. The first release records the refunded bytes; later releases do not.
//
// Release is accounting only. It does not stop I/O, delete files or show that cleanup happened. Release r only after
// the work that the charge covered has stopped and the bytes it placed on disk are gone, or after another live
// Reservation has been charged for any that remain. A Reservation that is never released keeps its bytes charged for
// the Ledger's lifetime: nothing refunds it.
func (r Reservation) Release(ctx context.Context) error {
	if r.grant == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("disk release of the zero Reservation"))
	}
	if r.grant.release() {
		r.grant.account.reserved.Add(ctx, -r.grant.bytes)
	}
	return nil
}

// release credits g's charge back to its account and reports whether this call made the refund.
func (g *grant) release() bool {
	g.account.mu.Lock()
	defer g.account.mu.Unlock()
	if g.released {
		return false
	}
	g.released = true
	g.account.used -= g.bytes
	return true
}

// contextError classifies err, the error of a done context, keeping it as the cause.
func contextError(ctx context.Context, err error) error {
	if errors.Is(err, context.DeadlineExceeded) {
		return errors.E(ctx, errors.CatRequest, errors.TypeDeadlineExceeded, err)
	}
	return errors.E(ctx, errors.CatRequest, errors.TypeCanceled, err)
}
