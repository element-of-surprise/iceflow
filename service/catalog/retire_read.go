package catalog

import (
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// RetireUnstartedRead records a deadline admission failure for the authenticated owner's exact read command,
// only if its initialized status has no attempt and the stored admitted deadline has certainly passed.
// It never creates an identity, initializes missing status, executes a query or replaces an existing attempt.
// Allocation and terminal replacement are distinct, funded conditional sends. Failure need not mean neither
// applied: observe the original key, never replay a send. This is explicit maintenance, not read-only lookup.
func (s *Store) RetireUnstartedRead(ctx context.Context, cmd model.FrozenCommand, cred auth.Credential) (err error) {
	command := cmd.Command()
	if !cmd.Valid() || cmd.Mode() != model.ModeReadOnly || command.Type() != model.CommandTypeRequest {
		return unsupported(ctx, "retiring a read requires a read-only execute command")
	}
	if err := s.begin(ctx); err != nil {
		return err
	}
	defer s.end()
	if err := s.prove(ctx, cred, cmd.Principal()); err != nil {
		return err
	}
	tx, err := s.transactionID(ctx, cmd.Principal(), cmd.Key())
	if err != nil {
		return err
	}
	rec, err := s.identity(ctx, tx)
	if err != nil {
		return err
	}
	digest, err := requestDigest(ctx, cmd)
	if err != nil {
		return err
	}
	if err := rec.matchCommand(ctx, tx, digest, cmd); err != nil {
		return err
	}
	if err := s.refresh(ctx); err != nil {
		return err
	}
	sec, err := s.enter(ctx, false)
	if err != nil {
		return err
	}
	defer sec.finish(ctx, &err)
	st, err := s.status(sec.ctx, tx, digest, storage.ExecutionMode_EXECUTION_MODE_READ_ONLY)
	if err != nil {
		return err
	}
	if st.latest() != nil {
		return errors.E(ctx, errors.CatConflict, errors.TypeAlreadyExists,
			errors.Join(errors.New("read already has an attempt; observe its outcome"), errors.ErrPermanent))
	}
	expired, err := sec.expired(rec.record.GetAdmittedDeadline().AsTime())
	if err != nil {
		return err
	}
	if !expired {
		return unavailable(ctx, "read admission deadline has not certainly passed")
	}
	now, err := sec.now()
	if err != nil {
		return err
	}
	n, err := st.allocate(sec.ctx, now)
	if err != nil {
		return err
	}
	if err := st.room(sec.ctx, s.headroom); err != nil {
		return err
	}
	if err := sec.saveStatus(&st, beginning(attemptWork(tx, n), attemptBudget)); err != nil {
		return err
	}
	return sec.abandon(&st, n, errors.E(ctx, errors.CatRequest, errors.TypeDeadlineExceeded,
		errors.Join(errors.New("read was not admitted before its deadline"), errors.ErrPermanent)))
}
