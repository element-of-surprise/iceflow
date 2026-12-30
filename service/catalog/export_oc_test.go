package catalog

import (
	"fmt"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/model"
)

// OCResolution exposes resolution, the resolver Commit reuses, to the external outcome tests. Like Commit, the caller
// keeps the Store open.
func (s *Store) OCResolution(ctx context.Context, tx model.TransactionID, n model.AttemptID) (model.TransactionResult, error) {
	return s.resolution(ctx, tx, n)
}

// OCProven exposes proven, the terminal-evidence verifier the cleanup callers share, to the external outcome tests. It
// reads attempt n's status as Release does and verifies that attempt's retained evidence.
func (s *Store) OCProven(ctx context.Context, tx model.TransactionID, n model.AttemptID) error {
	identity, err := s.identity(ctx, tx)
	if err != nil {
		return err
	}
	digest, err := digestOf(ctx, identity.record.GetRequestDigest())
	if err != nil {
		return err
	}
	st, err := s.status(ctx, tx, digest, identity.record.GetExecutionMode())
	if err != nil {
		return err
	}
	a := st.get(n)
	if a == nil {
		return fmt.Errorf("transaction %s has no attempt %d", tx, n)
	}
	return s.proven(ctx, st, a, identity)
}
