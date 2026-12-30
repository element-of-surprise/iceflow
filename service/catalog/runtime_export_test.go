package catalog

import (
	"time"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/model"
)

// SetTestClock replaces the Store's clock with a test's manual clock. It exists only for the external runtime tests,
// which share package catalog_test with the independent record oracle, and must be called before the Store is used.
func (s *Store) SetTestClock(now func() time.Time, sleep func(context.Context, time.Duration) error) {
	s.clock = clock{now: now, sleep: sleep}
}

// VerifiedRestores exposes verifiedRestores, the restore-binding check committable makes for Commit, to the external
// restore tests. Every record Commit reads before that check observes its context, so no Commit can deterministically
// reach the check with a done context.
func VerifiedRestores(ctx context.Context, tx model.TransactionID, n model.AttemptID, cmd model.FrozenCommand, base model.ImCatalogSnapshot, sources []model.ImCatalogSnapshot) error {
	return verifiedRestores(ctx, tx, n, cmd, base, sources)
}
