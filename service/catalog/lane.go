package catalog

import (
	"fmt"
	"time"
	"uuid"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// Reserve reserves the exclusive publication lane for a new attempt of a publication identity. PublicationWait
// bounds when to retry a busy lease, not an acquisition already sent. In a paired section it fences and resolves the
// attempt of any previous reservation and any active attempt of this transaction, allocates the new attempt and installs its
// reservation. The holder renews the ticket with RenewReservation and ends it with ReleaseReservation; nothing renews
// or releases it automatically. The new attempt begins its control work with its completion budget; one the scope
// cannot fund is refused before its allocation is sent. A ReassignOwners transaction has at most one attempt: once its
// status records any attempt, Reserve is a permanent AlreadyExists error before it hands off or fences anything. A
// ticket whose ExpiresAt has passed by the call's last local observation, after its section has closed, is not
// returned: its lane lease is released, the call is a retryable TemporaryUnavailable, and its saved reservation and
// admitting attempt are resolved by the next reservation's handoff. The process keeps the issued ticket's facts, which
// every later use of the ticket must present exactly; see RenewReservation. Once its reservation is installed, Reserve
// forgets each unclaimed ticket this process recorded before the call began to acquire the lane: neither the lane nor
// the registry can name such a ticket again, so, as for a handed-off ticket, renewing it is a permanent
// PreconditionFailed and releasing it does nothing. The limited dispatcher refuses an installation that would
// spend a revision needed for the ticket's clear or an existing registration's release, and the Store refuses
// any installation after the final revision, with a
// permanent UnsupportedOperation. By then the new attempt was allocated; the Store attempts to record its
// admission failure and returns no ticket.
func (s *Store) Reserve(ctx context.Context, args ReserveArgs) (model.PublicationTicket, error) {
	if err := s.begin(ctx); err != nil {
		return model.PublicationTicket{}, err
	}
	defer s.end()
	return s.reserveLane(ctx, args)
}

// reserveLane is Reserve once the store is open.
func (s *Store) reserveLane(ctx context.Context, args ReserveArgs) (model.PublicationTicket, error) {
	cmd := args.Command
	if !cmd.Valid() || cmd.Mode() != model.ModePublication || args.Identity.Mode != model.ModePublication {
		return model.PublicationTicket{}, errors.ErrInvalidArgument(ctx, errors.New("only a frozen publication command reserves the publication lane"))
	}
	identity, err := s.reload(ctx, args.Identity, cmd)
	if err != nil {
		return model.PublicationTicket{}, err
	}
	if err := s.prove(ctx, args.Credential, cmd.Principal()); err != nil {
		return model.PublicationTicket{}, err
	}
	proof, err := s.timeProof(ctx, identity.timing)
	if err != nil {
		return model.PublicationTicket{}, err
	}
	if err := s.admittedDeadline(ctx, args.Deadline, identity.record.GetAdmittedDeadline().AsTime(), proof); err != nil {
		return model.PublicationTicket{}, err
	}
	deadline := args.Deadline.UTC()

	if !s.waiters.TryAcquire() {
		s.queueRefusals.Add(ctx, 1)
		return model.PublicationTicket{}, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted,
			errors.New("the publication queue is full"))
	}
	// mark is read before this call's first lane acquisition is sent; see forgetSuperseded.
	s.mu.Lock()
	mark := s.laneSeq
	s.mu.Unlock()
	start := time.Now()
	lane, err := s.waitLane(ctx)
	elapsed := time.Since(start)
	s.waiters.Release()
	s.laneWait.Record(ctx, elapsed.Seconds())
	if err != nil {
		return model.PublicationTicket{}, err
	}
	if err := s.refresh(ctx); err != nil {
		s.release(ctx, lane)
		return model.PublicationTicket{}, err
	}
	ticket, err := s.reserve(ctx, args.Identity, identity, lane, deadline)
	if err != nil {
		s.release(ctx, lane)
		return model.PublicationTicket{}, err
	}
	s.forgetSuperseded(mark)
	// The section's close released its gate and pointer leases after the reservation was installed, so this final
	// observation of the holder's clock must still precede the ticket's expiry. A lapsed ticket's lane is released at
	// once, and its reservation and admitting attempt are resolved by the next reservation's handoff.
	if !s.clock.now().Before(ticket.ExpiresAt) {
		s.drop(ctx, ticket.ID, laneHold{lease: lane})
		return model.PublicationTicket{}, errors.E(ctx, errors.CatResource, errors.TypeTemporaryUnavailable,
			fmt.Errorf("publication ticket %s expired before its reservation returned", ticket.ID))
	}
	return ticket, nil
}

// waitLane acquires the publication-lane lease, refusing another retry if the wait cutoff has passed on wakeup.
// An acquisition already in flight is not bounded by the retry cutoff.
func (s *Store) waitLane(ctx context.Context) (held, error) {
	wait := s.clock.now().Add(s.args.PublicationWait)
	for {
		lane, err := s.acquire(ctx, publicationName, laneLease)
		if err == nil {
			return lane, nil
		}
		switch kindOf(err) {
		case errors.TypePreconditionFailed, errors.TypeAmbiguousAcquisition:
		default:
			return held{}, gateError(ctx, err)
		}
		retry, serr := s.waitLeaseRetry(ctx, wait)
		if serr != nil {
			return held{}, serr
		}
		if !retry {
			return held{}, errors.E(ctx, errors.CatResource, errors.TypeTemporaryUnavailable,
				fmt.Errorf("the publication lane stayed busy for %s: %w", s.args.PublicationWait, busyCause(err)))
		}
	}
}

// contextError classifies the end of ctx.
func contextError(ctx context.Context, err error) error {
	if errors.Is(err, context.DeadlineExceeded) {
		return errors.E(ctx, errors.CatRequest, errors.TypeDeadlineExceeded, err)
	}
	return errors.E(ctx, errors.CatRequest, errors.TypeCanceled, err)
}

// reserve runs Reserve's paired section while holding the lane. Once the reservation is confirmed installed, it records
// the ticket's hold under the next hold sequence number. It checks the successor's deadline before resolving an
// existing attempt and again before allocating the successor; neither observation is a target-side time fence.
func (s *Store) reserve(ctx context.Context, handle Identity, identity storedIdentity, lane held, deadline time.Time) (_ model.PublicationTicket, err error) {
	sec, err := s.enter(ctx, true)
	if err != nil {
		return model.PublicationTicket{}, err
	}
	defer sec.finish(ctx, &err)
	// The reservation is installed, and any lapsed one handed off, only while this lane lease is held.
	if !s.clock.now().Before(lane.expires) {
		return model.PublicationTicket{}, errors.E(ctx, errors.CatResource, errors.TypeTemporaryUnavailable,
			errors.New("the publication lane lease expired before the lifetime gate was held"))
	}

	r, err := sec.registry()
	if err != nil {
		return model.PublicationTicket{}, err
	}
	tx := handle.Transaction
	if identity.record.GetRequestKind() == model.KindReassignOwners {
		// An owner reassignment publishes on one exact basis, so it never gets a second attempt. The check precedes
		// every handoff and fence, so a duplicate request cannot resolve the live attempt of its own transaction.
		st, err := s.status(sec.ctx, tx, handle.Digest, storage.ExecutionMode_EXECUTION_MODE_PUBLICATION)
		if err != nil {
			return model.PublicationTicket{}, err
		}
		if a := st.latest(); a != nil {
			return model.PublicationTicket{}, errors.E(ctx, errors.CatRequest, errors.TypeAlreadyExists, errors.Join(
				fmt.Errorf("owner reassignment %s already allocated its one attempt %d", tx, a.GetAttemptId()), errors.ErrPermanent))
		}
	}
	if old := r.record.GetReservation(); old != nil {
		if err := sec.checkReserveDeadline(deadline); err != nil {
			return model.PublicationTicket{}, err
		}
		cause := errors.E(ctx, errors.CatConflict, errors.TypeTemporaryUnavailable,
			errors.New("the attempt's publication reservation lapsed and was handed off"))
		if err := sec.resolve(r, model.TransactionID(old.GetTransactionId()), model.AttemptID(old.GetAttemptId()), cause, false); err != nil {
			return model.PublicationTicket{}, err
		}
		r.record.Reservation = nil
		s.mu.Lock()
		delete(s.lanes, old.GetTicketId())
		s.mu.Unlock()
	}

	st, err := s.status(sec.ctx, tx, handle.Digest, storage.ExecutionMode_EXECUTION_MODE_PUBLICATION)
	if err != nil {
		return model.PublicationTicket{}, err
	}
	if a := st.active(); a != nil {
		if err := sec.checkReserveDeadline(deadline); err != nil {
			return model.PublicationTicket{}, err
		}
		// Only the reservation's attempt may publish, so an active attempt without it is fenced and resolved.
		cause := errors.E(ctx, errors.CatConflict, errors.TypeTemporaryUnavailable,
			errors.New("the attempt lost its publication reservation"))
		if err := sec.resolve(r, tx, model.AttemptID(a.GetAttemptId()), cause, false); err != nil {
			return model.PublicationTicket{}, err
		}
		if st, err = s.status(sec.ctx, tx, handle.Digest, storage.ExecutionMode_EXECUTION_MODE_PUBLICATION); err != nil {
			return model.PublicationTicket{}, err
		}
	}
	v, err := s.authenticated(sec.ctx)
	if err != nil {
		return model.PublicationTicket{}, err
	}

	if err := sec.checkReserveDeadline(deadline); err != nil {
		return model.PublicationTicket{}, err
	}
	now, err := sec.now()
	if err != nil {
		return model.PublicationTicket{}, err
	}
	n, err := st.allocate(sec.ctx, now)
	if err != nil {
		return model.PublicationTicket{}, err
	}
	if err := st.room(sec.ctx, s.headroom); err != nil {
		return model.PublicationTicket{}, err
	}
	work := attemptWork(tx, n)
	expires, stop, err := sec.expiry(deadline)
	if err != nil {
		return model.PublicationTicket{}, err
	}
	if err := sec.saveStatus(&st, beginning(work, attemptBudget)); err != nil {
		return model.PublicationTicket{}, err
	}
	reservation := &storage.Reservation{
		TicketId: newID(), HolderIncarnation: s.args.Incarnation, LaneLeaseId: uuid.UUID(lane.id).String(),
		TransactionId: string(tx), AttemptId: uint64(n), ExpiresAt: storedTime(expires), HardDeadline: storedTime(deadline),
	}
	r.record.Reservation = reservation
	if err := sec.saveRegistry(&r, growth(work)); err != nil {
		if kindOf(err) != errors.TypeIndeterminateCommit {
			// A failed abandonment leaves the attempt admitting for its next resolution.
			if aerr := sec.abandon(&st, n, err); aerr != nil {
				err = errors.Join(err, fmt.Errorf("failing the admission of attempt %d: %w", n, aerr))
			}
		}
		return model.PublicationTicket{}, err
	}

	issued := model.PublicationTicket{
		ID: reservation.GetTicketId(), Transaction: tx, Attempt: n, Deadline: deadline,
		Generation: v.view.Snapshot.GetGeneration(), Holder: s.args.Incarnation, Identity: identity.ref,
	}
	s.mu.Lock()
	s.lanes[issued.ID] = laneHold{lease: lane, issued: issued, seq: s.laneSeq}
	s.laneSeq++
	s.mu.Unlock()
	ticket := issued
	ticket.ExpiresAt = earliest(stop, lane.expires)
	return ticket, nil
}

// checkReserveDeadline refuses to begin resolution or allocation unless the section's current server-time upper
// bound is strictly before the successor's deadline.
func (sec *section) checkReserveDeadline(deadline time.Time) error {
	ok, err := sec.usable(deadline)
	if err != nil {
		return err
	}
	if !ok {
		return errors.E(sec.ctx, errors.CatRequest, errors.TypeDeadlineExceeded,
			errors.Join(errors.New("reservation deadline is no longer certainly in the future"), errors.ErrPermanent))
	}
	return nil
}

// abandon fails the admission of attempt n, which a definite failure left admitting, and returns the status write's
// error. An attempt left admitting is otherwise failed by the next section that resolves it. The terminal write is
// required completion of the attempt's work.
func (sec *section) abandon(st *status, n model.AttemptID, cause error) error {
	a := st.get(n)
	if a == nil || terminal(a) || a.GetPhase() != storage.AttemptPhase_ATTEMPT_PHASE_ADMITTING {
		return nil
	}
	now, err := sec.now()
	if err != nil {
		return err
	}
	st.finish(a, storage.AttemptOutcome_ATTEMPT_OUTCOME_ADMISSION_FAILED, now)
	a.Reason = reason(cause)
	work := attemptWork(st.tx, n)
	if err := sec.saveStatus(st, backed(work)); err != nil {
		return err
	}
	sec.settle(work)
	return nil
}

// expiry returns a registration's or reservation's renewable server expiry, registrationTerm past the server time's
// upper bound and never past deadline, and the holder-local instant before which it is certainly not reached.
func (sec *section) expiry(deadline time.Time) (time.Time, time.Time, error) {
	now, err := sec.now()
	if err != nil {
		return time.Time{}, time.Time{}, err
	}
	term, err := addTime(now, registrationTerm)
	if err != nil {
		return time.Time{}, time.Time{}, errors.E(sec.ctx, errors.CatInternal, errors.TypeInternal, err)
	}
	expires := earliest(term, deadline).UTC()
	stop, err := sec.localStop(expires)
	if err != nil {
		return time.Time{}, time.Time{}, err
	}
	return expires, stop, nil
}

func earliest(a, b time.Time) time.Time {
	if b.Before(a) {
		return b
	}
	return a
}

// lost reports that this process no longer holds a publication reservation.
func lost(ctx context.Context, format string, args ...any) error {
	return errors.E(ctx, errors.CatConflict, errors.TypePreconditionFailed, errors.Join(fmt.Errorf(format, args...), errors.ErrPermanent))
}

// RenewReservation renews a held ticket's lane lease and then its reservation, never past its hard deadline, and
// returns the ticket as Reserve issued it with its recomputed ExpiresAt. The ticket presented may be any copy Reserve
// or RenewReservation returned, whatever its ExpiresAt, and only the issued ticket's facts are used. A ticket whose
// lane lease or reservation was lost, whose lane renewal cannot prove continuity through its previous rate-adjusted
// stop, or whose renewed expiry has already passed when the call's last local observation follows the closing of its
// section, cannot be renewed: it is dropped with a permanent PreconditionFailed, or a permanent DeadlineExceeded once
// its hard deadline is reached. A lane renewal whose reported round trip lies outside the call's own local observation
// is an Internal error that keeps the ticket and its earlier stop. While another RenewReservation or
// ReleaseReservation call of the same ticket runs, the call is a retryable TemporaryUnavailable before any I/O and
// changes nothing; a ticket presented with its ID and holder but another transaction, attempt, hard deadline instant,
// generation or identity than it was issued with is a permanent InvalidArgument before any I/O. If a renewal would
// spend a revision needed for the ticket's clear or any registration's release, the limited dispatcher returns a
// permanent UnsupportedOperation. The lane
// renewal may already have succeeded; the existing ticket is still held and must be released with ReleaseReservation.
func (s *Store) RenewReservation(ctx context.Context, t model.PublicationTicket) (model.PublicationTicket, error) {
	if err := s.begin(ctx); err != nil {
		return model.PublicationTicket{}, err
	}
	defer s.end()

	hold, err := s.claimTicket(ctx, t)
	if err != nil {
		return model.PublicationTicket{}, err
	}
	defer s.unclaimTicket(hold.issued.ID)
	renewed, err := s.renewReservation(ctx, &hold)
	if err != nil {
		return model.PublicationTicket{}, err
	}
	// The section's close released its gate lease after the renewal was saved, so this final observation of the
	// holder's clock must still precede the renewed expiry: a later one leaves no time in which the ticket certainly
	// holds the lane. hold is the claimed hold with its renewed lane lease.
	if !s.clock.now().Before(renewed.ExpiresAt) {
		s.drop(ctx, renewed.ID, hold)
		return model.PublicationTicket{}, lost(ctx, "publication ticket %s expired before its renewal returned", renewed.ID)
	}
	return renewed, nil
}

// renewReservation is RenewReservation once it holds the ticket's claim and its lane hold, which it updates with the
// renewed lane lease once that lease is tracked again. It returns the issued ticket with its renewed ExpiresAt, after
// its section has closed; its caller makes the final expiry check.
func (s *Store) renewReservation(ctx context.Context, hold *laneHold) (_ model.PublicationTicket, err error) {
	id := hold.issued.ID
	reached := func() (model.PublicationTicket, error) {
		s.drop(ctx, id, *hold)
		return model.PublicationTicket{}, errors.E(ctx, errors.CatRequest, errors.TypeDeadlineExceeded,
			errors.Join(errors.New("publication reservation reached its hard deadline"), errors.ErrPermanent))
	}
	before := s.clock.now()
	if !before.Before(hold.lease.expires) {
		s.drop(ctx, id, *hold)
		return model.PublicationTicket{}, lost(ctx, "cannot prove continuous lane ownership for ticket %s", id)
	}
	timing, err := s.control.RenewLease(ctx, s.layout.location(publicationName), hold.lease.id)
	if err != nil {
		switch kindOf(err) {
		case errors.TypeDeadlineExceeded:
			// A renewal the caller's deadline ended has an unknown outcome and keeps the earlier lease expiry.
			if errors.Is(err, context.DeadlineExceeded) {
				return model.PublicationTicket{}, err
			}
			fallthrough
		case errors.TypePreconditionFailed, errors.TypeNotFound:
			s.drop(ctx, id, *hold)
			return model.PublicationTicket{}, lost(ctx, "publication lane lease of ticket %s was lost: %w", id, err)
		}
		return model.PublicationTicket{}, err
	}
	// A renewal whose timing cannot be bounded keeps the earlier stop and the ticket: a renewal never shortens the
	// lease, so that stop still bounds it.
	stop, err := s.observedLeaseStop(before, timing, laneLease)
	if err != nil {
		return model.PublicationTicket{}, errors.E(ctx, errors.CatInternal, errors.TypeInternal,
			fmt.Errorf("renewal of publication ticket %s's lane lease: %w", id, err))
	}
	if !timing.Received.Before(hold.lease.expires) {
		s.drop(ctx, id, *hold)
		return model.PublicationTicket{}, lost(ctx, "lane renewal was not confirmed before ticket %s's earlier lease stop", id)
	}
	renewed := *hold
	renewed.lease.expires, renewed.lease.timing = stop, timing
	s.mu.Lock()
	_, ok := s.lanes[id]
	if ok {
		s.lanes[id] = renewed
	}
	s.mu.Unlock()
	if !ok {
		// Only a reservation's handoff forgets a claimed ticket; the renewed lease is not tracked again.
		s.release(ctx, renewed.lease)
		return model.PublicationTicket{}, lost(ctx, "publication ticket %s was handed off while its lane lease was renewed", id)
	}
	*hold = renewed
	// The renewal's own response already proves a reached hard deadline without the gate.
	if proof, err := calibrate(timing, s.args.ClockPolicy); err == nil {
		if ok, err := proof.usable(s.clock.now(), hold.issued.Deadline); err == nil && !ok {
			return reached()
		}
	}

	sec, err := s.enter(ctx, false)
	if err != nil {
		return model.PublicationTicket{}, err
	}
	defer sec.finish(ctx, &err)
	r, err := sec.registry()
	if err != nil {
		return model.PublicationTicket{}, err
	}
	switch ok, err := sec.usable(hold.issued.Deadline); {
	case err != nil:
		return model.PublicationTicket{}, err
	case !ok:
		return reached()
	}
	res := r.record.GetReservation()
	if !s.holds(res, *hold) {
		s.drop(ctx, id, *hold)
		return model.PublicationTicket{}, lost(ctx, "publication reservation of ticket %s was lost", id)
	}
	switch ok, err := sec.usable(res.GetExpiresAt().AsTime()); {
	case err != nil:
		return model.PublicationTicket{}, err
	case !ok:
		s.drop(ctx, id, *hold)
		return model.PublicationTicket{}, lost(ctx, "publication reservation of ticket %s expired", id)
	}
	expires, local, err := sec.expiry(hold.issued.Deadline)
	if err != nil {
		return model.PublicationTicket{}, err
	}
	res.ExpiresAt = storedTime(expires)
	if err := sec.saveRegistry(&r, anchor); err != nil {
		return model.PublicationTicket{}, err
	}
	t := hold.issued
	t.ExpiresAt = earliest(local, hold.lease.expires)
	return t, nil
}

// claimTicket takes ticket t's exclusive local claim and returns this process's lane hold for it, which only the
// claim's holder may then replace or drop; a reservation's handoff may still forget it. Holding s.mu only to check and
// take the claim, never across I/O, it refuses t as issuedHold does and a ticket already claimed with a retryable
// TemporaryUnavailable. A caller that took the claim must call unclaimTicket once it stops using the hold.
func (s *Store) claimTicket(ctx context.Context, t model.PublicationTicket) (laneHold, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	hold, err := s.issuedHold(ctx, t)
	if err != nil {
		return laneHold{}, err
	}
	if _, busy := s.ticketClaims[t.ID]; busy {
		return laneHold{}, errors.E(ctx, errors.CatConflict, errors.TypeTemporaryUnavailable,
			fmt.Errorf("publication ticket %s is being renewed or released by another call", t.ID))
	}
	s.ticketClaims[t.ID] = struct{}{}
	return hold, nil
}

// unclaimTicket gives up the claim on ticket id that claimTicket took.
func (s *Store) unclaimTicket(id string) {
	s.mu.Lock()
	delete(s.ticketClaims, id)
	s.mu.Unlock()
}

// issuedHold returns this process's lane hold for ticket t; its caller holds s.mu. It refuses another holder's ticket,
// and a ticket that does not present exactly the facts its hold's ticket was issued with, with a permanent
// InvalidArgument, and a ticket this process does not hold with a permanent PreconditionFailed. The presented ticket's
// ExpiresAt is never checked, so any earlier copy of a renewed ticket is accepted.
func (s *Store) issuedHold(ctx context.Context, t model.PublicationTicket) (laneHold, error) {
	if t.Holder != s.args.Incarnation {
		return laneHold{}, errors.ErrInvalidArgument(ctx, errors.New("publication ticket is held by another process"))
	}
	hold, ok := s.lanes[t.ID]
	switch {
	case !ok:
		return laneHold{}, lost(ctx, "this process does not hold publication ticket %s", t.ID)
	case !hold.issuedAs(t):
		return laneHold{}, errors.ErrInvalidArgument(ctx,
			fmt.Errorf("publication ticket %s does not present the facts its reservation was issued with", t.ID))
	}
	return hold, nil
}

// hold returns a copy of this process's lane hold for a ticket it reserved, refusing t as issuedHold does. Its caller
// reads the ticket's facts from the hold's issued ticket, never from t. The copy may be stale: a claimed renewal may
// replace the hold's lease and a claimed release, a handoff or a later Reserve forget it, so a caller that replaces or
// drops the hold takes it with claimTicket instead.
func (s *Store) hold(ctx context.Context, t model.PublicationTicket) (laneHold, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.issuedHold(ctx, t)
}

// reservedHold returns a copy of this process's lane hold for the ticket with ID id, which an intent records as the
// reservation of attempt n of transaction tx. A ticket this process does not hold, or one issued for another attempt,
// is a permanent PreconditionFailed. The copy may be stale, as hold's may.
func (s *Store) reservedHold(ctx context.Context, id string, tx model.TransactionID, n model.AttemptID) (laneHold, error) {
	s.mu.Lock()
	hold, ok := s.lanes[id]
	s.mu.Unlock()
	if !ok || hold.issued.Transaction != tx || hold.issued.Attempt != n {
		return laneHold{}, lost(ctx, "this process does not hold publication ticket %s of attempt %d of transaction %s", id, n, tx)
	}
	return hold, nil
}

// holds reports whether the registry's reservation is exactly hold's issued ticket under its lane lease.
func (s *Store) holds(res *storage.Reservation, hold laneHold) bool {
	t := hold.issued
	return res != nil && res.GetTicketId() == t.ID && res.GetHolderIncarnation() == s.args.Incarnation &&
		res.GetLaneLeaseId() == uuid.UUID(hold.lease.id).String() && res.GetTransactionId() == string(t.Transaction) &&
		res.GetAttemptId() == uint64(t.Attempt) && res.GetHardDeadline().AsTime().Equal(t.Deadline)
}

// drop forgets a lost ticket and releases its lane lease on a best effort basis. Its caller holds the ticket's claim,
// so hold is the current hold unless a handoff already forgot it, or it is Reserve, whose ticket no caller has yet and
// which a later Reserve may already have forgotten; only hold's lease is used.
func (s *Store) drop(ctx context.Context, id string, hold laneHold) {
	s.mu.Lock()
	delete(s.lanes, id)
	s.mu.Unlock()
	s.release(ctx, hold.lease)
}

// forgetSuperseded forgets each unclaimed hold inserted with a seq below mark, which a Reserve read from s.laneSeq
// before it sent its first lane acquisition; that Reserve calls it once its own reservation is confirmed installed.
// Such a hold can never be used again, so forgetting it without I/O changes no outcome:
//
//   - Its lane lease was acquired before this Reserve's lane acquisition, which then succeeded under a fresh lease ID,
//     so the lease was no longer active and can never be renewed again: there is nothing to release.
//   - Its reservation was confirmed installed before this Reserve read the registry. Only Reserve installs a
//     reservation, each under a fresh ticket ID, so once the registry stops naming a ticket no write names it again. If
//     the registry still named it, this Reserve's handoff already forgot it; otherwise a release's clear, perhaps one
//     whose answer was lost, or another handoff removed it. Either way this Reserve's install replaced the registry's
//     reservation, so every later check of the ticket against the registry finds it lost, as for a handed-off ticket.
//
// A hold inserted at or after mark is kept, even one of a Reserve that acquired the lane earlier but recorded its
// ticket late, and so is a claimed hold, which its claimant drops or replaces; a later Reserve forgets either once it
// qualifies. After a Reserve installs its reservation, the process therefore keeps only holds inserted since its mark
// and claimed holds, however many releases before it lost their answers. s.mu is held only to delete, never across I/O.
func (s *Store) forgetSuperseded(mark uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for id, hold := range s.lanes {
		if _, claimed := s.ticketClaims[id]; hold.seq < mark && !claimed {
			delete(s.lanes, id)
		}
	}
}

// ReleaseReservation ends a ticket this process holds. In a paired section it fences and resolves the reserved
// attempt if it is not terminal, removes the reservation and then releases the lane. For its own lost or previously
// released ticket the call returns nil without I/O: this does not confirm durable clearance. In particular, if the
// limited dispatcher refuses a successor's handoff, the registry may still name the old ticket. A release whose outcome
// is unknown keeps the ticket for a retry until a later Reserve of this process installs its reservation, which forgets
// it; see Reserve. While another RenewReservation or ReleaseReservation call of the same ticket runs, the call is a
// retryable TemporaryUnavailable before any I/O and changes nothing; a ticket presented with its ID and holder but
// another transaction, attempt, hard deadline instant, generation or identity than it was issued with is a permanent
// InvalidArgument before any I/O. Any copy of the ticket that Reserve or RenewReservation returned, whatever its
// ExpiresAt, releases it.
func (s *Store) ReleaseReservation(ctx context.Context, t model.PublicationTicket) error {
	if err := s.begin(ctx); err != nil {
		return err
	}
	defer s.end()
	return s.releaseReservation(ctx, t, nil)
}

// releaseReservation is ReleaseReservation once the store is open. A nonterminal reserved attempt is resolved with
// cause, or with a cancellation when cause is nil. The ticket's claim is held until the section has closed, and only
// the issued ticket's facts are used.
func (s *Store) releaseReservation(ctx context.Context, t model.PublicationTicket, cause error) (err error) {
	hold, err := s.claimTicket(ctx, t)
	if err != nil {
		if kindOf(err) == errors.TypePreconditionFailed {
			return nil
		}
		return err
	}
	defer s.unclaimTicket(hold.issued.ID)
	sec, err := s.enter(ctx, true)
	if err != nil {
		return err
	}
	defer sec.finish(ctx, &err)
	r, err := sec.registry()
	if err != nil {
		return err
	}
	if res := r.record.GetReservation(); s.holds(res, hold) {
		if cause == nil {
			cause = errors.E(ctx, errors.CatRequest, errors.TypeCanceled,
				errors.New("the publication reservation was released before its attempt resolved"))
		}
		if err := sec.resolve(r, hold.issued.Transaction, hold.issued.Attempt, cause, false); err != nil {
			return err
		}
		r.record.Reservation = nil
		if err := sec.saveRegistry(&r, anchor); err != nil {
			return err
		}
	}
	s.drop(ctx, hold.issued.ID, hold)
	return nil
}
