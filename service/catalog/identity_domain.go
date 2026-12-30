package catalog

import (
	"uuid"

	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/concurrency/sync"
)

// identityDomain shares one startup recovery gate among the identity clients attached to this instance. A new
// instance always recovers; a different process does not share this lock. This is not a ControlDispatcher or
// permission to replace an incumbent. The caller owns the provider clients for the lifetime of the domain.
type identityDomain struct {
	pool       scopeCells
	mu         sync.Mutex
	recovering bool
	ready      bool
}

// recover tries one caller-driven recovery pass before opening admission. A competing start is refused, not
// queued. After any failed or canceled pass no client can admit work until a later explicit pass succeeds.
func (d *identityDomain) recover(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	d.mu.Lock()
	if d.ready {
		d.mu.Unlock()
		return nil
	}
	if d.recovering {
		d.mu.Unlock()
		return unavailable(ctx, "identity dispatch recovery already in progress")
	}
	d.recovering = true
	d.mu.Unlock()

	err := d.pool.recover(ctx)
	d.mu.Lock()
	defer d.mu.Unlock()
	d.recovering = false
	if err == nil {
		err = ctx.Err()
	}
	d.ready = err == nil
	return err
}

// identityClient shares its domain's recovery gate and owns admission to its calls and the handles it issues.
// Closing one client does not affect another attached client or cancel any admitted call.
type identityClient struct {
	domain *identityDomain
	pool   scopeCells
	mu     sync.Mutex
	active int
	closed bool
	idle   chan struct{}
}

// attach returns a client without I/O. Attach before and after recovery observes the same process-local gate.
func (d *identityDomain) attach() *identityClient { return &identityClient{domain: d, pool: d.pool} }

// enter registers one operation before storage I/O. Neither client nor domain locks span the call.
func (c *identityClient) enter(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if c == nil || c.domain == nil {
		return unavailable(ctx, "identity dispatch client is not attached")
	}
	d := c.domain
	d.mu.Lock()
	ready := d.ready
	d.mu.Unlock()
	if !ready {
		return unavailable(ctx, "identity dispatch recovery is incomplete")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return unavailable(ctx, "identity dispatch client is closed")
	}
	c.active++
	return nil
}

// leave joins the final admitted operation to all current and future close callers.
func (c *identityClient) leave() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.active--
	if c.closed && c.active == 0 && c.idle != nil {
		close(c.idle)
		c.idle = nil
	}
}

// close permanently refuses new operations through this client, including previously issued handles. Cancellation
// only ends this caller's wait. It neither replays pending writes nor closes shared provider clients.
func (c *identityClient) close(ctx context.Context) error {
	c.mu.Lock()
	c.closed = true
	if c.active == 0 {
		c.mu.Unlock()
		return nil
	}
	if c.idle == nil {
		c.idle = make(chan struct{})
	}
	done := c.idle
	c.mu.Unlock()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// clientSlot binds the permanent cell to the client that opened it. Copies share that client's lifetime.
type clientSlot struct {
	slot   identitySlot
	client *identityClient
}

// open returns a client-bound cell, not direct access to its provider clients.
func (c *identityClient) open(ctx context.Context, tx model.TransactionID, capacity int64) (clientSlot, error) {
	if err := c.enter(ctx); err != nil {
		return clientSlot{}, err
	}
	defer c.leave()
	s, err := c.pool.open(ctx, tx, capacity)
	if err != nil {
		return clientSlot{}, err
	}
	return clientSlot{slot: s, client: c}, nil
}

// begin enrolls identity creation within the opening client's admission and join.
func (s clientSlot) begin(ctx context.Context, id uuid.UUID, data []byte, completion int64) (blob.WriteResult, error) {
	if err := s.client.enter(ctx); err != nil {
		return blob.WriteResult{}, err
	}
	defer s.client.leave()
	return s.slot.begin(ctx, id, data, completion)
}

// complete enrolls initial status creation within the opening client's admission and join.
func (s clientSlot) complete(ctx context.Context, id uuid.UUID) (blob.WriteResult, error) {
	if err := s.client.enter(ctx); err != nil {
		return blob.WriteResult{}, err
	}
	defer s.client.leave()
	return s.slot.complete(ctx, id)
}

// reconcile observes already-enrolled effects and settles a fully initialized allocation, without creating a
// catalog object. Ambiguous writes of provider records remain for a later call through an admitted client.
func (s clientSlot) reconcile(ctx context.Context) error {
	if err := s.client.enter(ctx); err != nil {
		return err
	}
	defer s.client.leave()
	return s.reconcileAdmitted(ctx)
}

// reconcileAdmitted verifies effects for an already admitted client, then settles confirmed surplus.
func (s clientSlot) reconcileAdmitted(ctx context.Context) error {
	if err := s.slot.reconcile(ctx); err != nil {
		return err
	}
	r, _, err := s.slot.load(ctx)
	if err != nil || !r.StatusObserved {
		return err
	}
	return s.client.pool.settle(ctx, s.slot.tx)
}

// refresh resolves outstanding identity effects before collecting a bracketed inventory. In particular an
// acknowledged status create need not strand the next Identify behind an unobserved cell. Missing targets
// remain unresolved and no target write is retried. A bound pool's cut can include one fully funded outstanding
// identity before its first status. The inventory is not an admission permit.
func (c *identityClient) refresh(ctx context.Context) error {
	if err := c.enter(ctx); err != nil {
		return err
	}
	defer c.leave()
	if err := c.pool.recover(ctx); err != nil {
		return err
	}
	_, _, err := c.pool.growthCut(ctx)
	return err
}

// reconcile settles an enrolled initialization or verifies its first attempt's latest enrolled status through
// this attachment. It neither allocates missing work nor acts on other attempts, standalone or publication work.
// After client admission it rejects an unsupported work key before looking up any provider record.
func (c *identityClient) reconcile(ctx context.Context, work ControlWork) error {
	if err := c.enter(ctx); err != nil {
		return err
	}
	defer c.leave()
	if !work.Transaction.Valid() || work.Attempt > 1 {
		return unsupported(ctx, "identity reconciliation requires identity work")
	}
	if work.Attempt == 1 {
		return c.pool.reconcileFirst(ctx, work.Transaction)
	}
	p := c.pool
	s := p.slot(work.Transaction)
	if _, err := p.existing(ctx, s); err != nil {
		return err
	}
	return (clientSlot{slot: s, client: c}).reconcileAdmitted(ctx)
}
