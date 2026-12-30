// Package admission tracks caller-driven operations across permanent shutdown.
package admission

import (
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/gostdlib/base/concurrency/sync"
)

// Gate admits synchronous calls until Close. Share it by pointer; do not copy it. A nil or zero Gate refuses calls.
type Gate struct {
	mu     sync.Mutex
	closed bool
	calls  map[*call]struct{}
	done   chan struct{}
}

// call holds one admitted invocation's cancellation until all of its dependent work returns.
type call struct{ cancel context.CancelFunc }

// New opens an idle Gate. It owns no dependencies and starts no work.
func New() *Gate { return &Gate{calls: make(map[*call]struct{}), done: make(chan struct{})} }

// Enter returns a child context and a leave function to invoke exactly once, after all admitted work joins.
// Closed admission takes precedence over caller cancellation; a refusal returns no leave function.
func (g *Gate) Enter(ctx context.Context) (context.Context, func(), error) {
	if g == nil || g.done == nil {
		return ctx, nil, errors.ErrInvalidArgument(ctx, errors.New("uninitialized admission gate"))
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return ctx, nil, errors.E(ctx, errors.CatResource, errors.TypeTemporaryUnavailable, errors.New("admission is closed"))
	}
	if err := ctx.Err(); err != nil {
		return ctx, nil, err
	}
	child, cancel := context.WithCancel(ctx)
	reg := &call{cancel}
	g.calls[reg] = struct{}{}
	return child, func() {
		cancel()
		g.mu.Lock()
		delete(g.calls, reg)
		if g.closed && len(g.calls) == 0 {
			close(g.done)
		}
		g.mu.Unlock()
	}, nil
}

// Close permanently stops admission, signals every admitted call and waits for all their leave functions.
// Canceling ctx ends only this wait. A later caller can join again; Close never closes a borrowed dependency.
func (g *Gate) Close(ctx context.Context) error {
	if g == nil || g.done == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("uninitialized admission gate"))
	}
	g.mu.Lock()
	var cancels []context.CancelFunc
	if !g.closed {
		g.closed = true
		for call := range g.calls {
			cancels = append(cancels, call.cancel)
		}
		if len(g.calls) == 0 {
			close(g.done)
		}
	}
	g.mu.Unlock()
	for _, cancel := range cancels {
		cancel()
	}
	select {
	case <-g.done:
		return ctx.Err()
	case <-ctx.Done():
		return ctx.Err()
	}
}
