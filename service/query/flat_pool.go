package query

import (
	"crypto/rand"

	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/concurrency/sync"
)

// FlatPagePool limits concurrent opens and retained flat cursors admitted through this pool. Copies share counts.
// Neither standalone opens nor other pools consume these places. It starts no cleanup or expiry task.
type FlatPagePool struct{ capacity *flatCapacity }

// flatCapacity counts reservations by full principal identity. No admission lock covers catalog or native work.
type flatCapacity struct {
	mu                 sync.Mutex
	owners             map[model.Principal]int
	total, limit, each int
	key                [32]byte
	issued             uint64
	live               map[uint64]*FlatPages
	pending            map[uint64]context.CancelFunc
	idle               chan struct{}
	stopReaper         context.CancelFunc
	reaperDone         chan struct{}
	closed             bool
}

// NewFlatPagePool creates a local pool with positive per-principal and overall limits.
func NewFlatPagePool(ctx context.Context, perPrincipal, total int) (*FlatPagePool, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if perPrincipal <= 0 || total <= 0 {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("flat cursor capacity requires positive limits"))
	}
	c := &flatCapacity{owners: make(map[model.Principal]int), limit: total, each: perPrincipal, live: make(map[uint64]*FlatPages)}
	c.pending = make(map[uint64]context.CancelFunc)
	rand.Read(c.key[:])
	return &FlatPagePool{c}, nil
}

// Open reserves before opening the registration or scanning and never waits for a slot. The principal must
// already be authenticated in ctx; the catalog still checks the opening credential. Failed opens refund local
// capacity. A returned cursor holds its place through EOF, cancellation and refused close until release succeeds.
func (p *FlatPagePool) Open(ctx context.Context, args FlatPageArgs) (*FlatPages, error) {
	if p == nil || p.capacity == nil {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("flat cursor pool not initialized"))
	}
	owner, err := auth.Principal(ctx)
	if err != nil {
		return nil, err
	}
	c := p.capacity
	c.mu.Lock()
	err = c.reserve(ctx, owner)
	c.mu.Unlock()
	if err != nil {
		return nil, err
	}
	r, err := OpenFlatPages(ctx, args)
	if err != nil {
		c.release(owner, 0)
		return nil, err
	}
	r.state.refund = func() { c.release(owner, 0) }
	return r, nil
}

// reserve counts a pending open against both limits with mu held or refuses it without changing either count.
func (c *flatCapacity) reserve(ctx context.Context, owner model.Principal) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if c.total >= c.limit || c.owners[owner] >= c.each {
		return errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.New("flat cursor capacity exhausted"), errors.WithLogLevel(errors.LevelWarn))
	}
	c.total++
	c.owners[owner]++
	return nil
}

// release forgets any issued handle and returns its place in the same transition. Zero denotes a direct open.
func (c *flatCapacity) release(owner model.Principal, number uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.releaseLocked(owner, number)
}

// releaseLocked updates both counts and the live directory while mu is held.
func (c *flatCapacity) releaseLocked(owner model.Principal, number uint64) {
	delete(c.live, number)
	c.total--
	c.owners[owner]--
	if c.owners[owner] == 0 {
		delete(c.owners, owner)
	}
}
