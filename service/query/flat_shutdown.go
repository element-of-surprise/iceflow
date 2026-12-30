package query

import (
	"time"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// CloseIssuer permanently stops handle issuance and handle fetches across copies. It signals pending issues,
// known fetches and the periodic reaper before waiting, joins opens and reaping, then attempts release of all
// remaining issued cursors, even if no handle reached the client. A failed or interrupted drain can be called again.
// It neither closes dependencies nor stops direct Open calls: those cursors belong to their callers.
func (p *FlatPagePool) CloseIssuer(ctx context.Context) error {
	if p == nil || p.capacity == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("flat cursor pool not initialized"))
	}
	c := p.capacity
	c.mu.Lock()
	c.closed = true
	idle := c.idle
	stop, reaper := c.stopReaper, c.reaperDone
	cancels := make([]context.CancelFunc, 0, len(c.pending))
	for _, cancel := range c.pending {
		cancels = append(cancels, cancel)
	}
	live := c.inventory()
	c.mu.Unlock()
	if stop != nil {
		stop()
	}
	for _, cancel := range cancels {
		cancel()
	}
	for _, r := range live {
		r.state.stopFetch()
	}
	if reaper != nil {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-reaper:
		}
	}
	if idle != nil {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-idle:
		}
		c.mu.Lock()
		live = c.inventory()
		c.mu.Unlock()
	}
	var result error
	for _, r := range live {
		if err := r.Close(ctx); err != nil {
			result = errors.Join(result, err)
		}
	}
	return result
}

// Reap performs one local cleanup pass over already-issued handles, without stopping admission. It closes
// cursors whose idle or hard limit has elapsed and retries detached cursors whose earlier release failed.
// A fetch in progress is never idle. Direct opens and issues still materializing are not in the inventory.
// Failed cleanup retains its registration and capacity charge. No credential is needed to dispose of the
// issuer's own expired rows; the pass cannot fetch them. No periodic task is started.
func (p *FlatPagePool) Reap(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if p == nil || p.capacity == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("flat cursor pool not initialized"))
	}
	c := p.capacity
	c.mu.Lock()
	live := c.inventory()
	c.mu.Unlock()
	var result error
	for _, r := range live {
		if err := ctx.Err(); err != nil {
			return errors.Join(result, err)
		}
		s := r.state
		s.mu.Lock()
		s.expire(time.Now())
		detached := s.reader == nil
		s.mu.Unlock()
		if detached {
			if err := r.Close(ctx); err != nil {
				result = errors.Join(result, err)
			}
		}
	}
	return result
}

// RunReaper runs [FlatPagePool.Reap] immediately and waits interval after each successful pass. Only one
// caller across pool copies may run the loop. A cleanup error ends it without dropping the charge or retrying.
// Caller cancellation stops this loop, not the issuer; [FlatPagePool.CloseIssuer] stops and joins the loop.
// This method is synchronous. Constructing a pool does not start it.
func (p *FlatPagePool) RunReaper(ctx context.Context, interval time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if p == nil || p.capacity == nil || interval <= 0 {
		return errors.ErrInvalidArgument(ctx, errors.New("periodic cursor cleanup requires an issuer and positive interval"))
	}
	c := p.capacity
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return closedIssuer(ctx)
	}
	if c.reaperDone != nil {
		c.mu.Unlock()
		return errors.E(ctx, errors.CatResource, errors.TypeTemporaryUnavailable, errors.New("periodic cursor cleanup already running"))
	}
	call, cancel := context.WithCancel(ctx)
	c.stopReaper, c.reaperDone = cancel, make(chan struct{})
	c.mu.Unlock()
	defer func() {
		cancel()
		c.mu.Lock()
		close(c.reaperDone)
		c.stopReaper, c.reaperDone = nil, nil
		c.mu.Unlock()
	}()
	for {
		if err := p.Reap(call); err != nil {
			return err
		}
		timer := time.NewTimer(interval)
		select {
		case <-call.Done():
			timer.Stop()
			return call.Err()
		case <-timer.C:
		}
	}
}

// inventory copies the current issued readers under the issuer lock, not their data or registration.
func (c *flatCapacity) inventory() []*FlatPages {
	live := make([]*FlatPages, 0, len(c.live))
	for _, r := range c.live {
		live = append(live, r)
	}
	return live
}

// closedIssuer reports permanent refusal of operations that require the local issuer to remain open.
func closedIssuer(ctx context.Context) error {
	return errors.E(ctx, errors.CatQuery, errors.TypePreconditionFailed, errors.Join(errors.New("flat cursor issuer closed"), errors.ErrPermanent))
}
