package maintenance

import (
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/admission"
	"github.com/gostdlib/base/concurrency/sync"
)

// maintenanceLife shares the call gate and sole periodic runner across Manager copies. mu protects periodic.
type maintenanceLife struct {
	gate     *admission.Gate
	mu       sync.Mutex
	periodic bool
}

// enter registers one call under a cancelable child of ctx. Its sole caller must leave after all work returns.
func (m *Manager) enter(ctx context.Context) (context.Context, func(), error) {
	if m == nil || m.life == nil {
		return ctx, nil, errors.ErrInvalidArgument(ctx, errors.New("maintenance was not constructed"))
	}
	return m.life.gate.Enter(ctx)
}

// enterListing applies ordinary admission first, then refuses an invalid visit limit before catalog dispatch.
// On success the caller owns leave; on failure no admission is retained.
func (m *Manager) enterListing(ctx context.Context, limit int) (context.Context, func(), error) {
	call, leave, err := m.enter(ctx)
	if err != nil {
		return ctx, nil, err
	}
	if limit < 1 || limit > listingLimit {
		leave()
		return ctx, nil, errors.ErrInvalidArgument(ctx, errors.New("maintenance requires a bounded listing"))
	}
	return call, leave, nil
}

// Close permanently stops admission, signals every admitted call and joins their returns. A canceled or expired
// ctx ends only this wait, not shutdown. Later callers can wait again. No dependency is closed, no sealed plan is
// discarded and work that ignores cancellation cannot be preempted.
func (m *Manager) Close(ctx context.Context) error {
	if m == nil || m.life == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("maintenance was not constructed"))
	}
	return m.life.gate.Close(ctx)
}
