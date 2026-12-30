package catalog

import (
	"bytes"
	"fmt"
	"time"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/proto"
)

// ReadOutcome authenticates the credential and verifies the caller's own durable read or terminal publication
// using only GETs. An opted-in reader also checks a committing attempt's exact installed head. It cannot fence
// anything or inspect a publication lane.
func (m *metadata) ReadOutcome(ctx context.Context, credential auth.Credential, key string) (model.Receipt, error) {
	r := outcomeReader{chainVerifier: &m.verifier, auth: m.authenticator, now: time.Now, headCommit: m.headCommit}
	return r.readOutcome(ctx, credential, key)
}

// Authenticate checks a fresh credential through the Store's own access provider. It grants no access to a table
// or transaction and neither caches the credential nor authorizes a subsequent request.
func (s *Store) Authenticate(ctx context.Context, credential auth.Credential) (model.Principal, error) {
	if err := s.begin(ctx); err != nil {
		return model.Principal{}, err
	}
	defer s.end()
	return s.args.Dependencies.Access.Authenticate(ctx, credential)
}

// ReadOutcome verifies only the authenticated caller's retained evidence through the Store's GET capability.
// Unlike Lookup, it never reconciles a live publication, acquires a lease or touches a result payload.
func (s *Store) ReadOutcome(ctx context.Context, credential auth.Credential, key string) (model.Receipt, error) {
	if err := s.begin(ctx); err != nil {
		return model.Receipt{}, err
	}
	defer s.end()
	r := outcomeReader{chainVerifier: &s.chainVerifier, auth: s.args.Dependencies.Access, now: s.clock.now}
	return r.readOutcome(ctx, credential, key)
}

// outcomeReader combines only the GET verifier, identity checker and time source of one catalog.
type outcomeReader struct {
	*chainVerifier
	auth       auth.Authenticator
	now        func() time.Time
	headCommit bool
}

// readOutcome authenticates the key owner, checks the key's byte ceiling and verifies the evidence without mutation.
func (s outcomeReader) readOutcome(ctx context.Context, credential auth.Credential, key string) (model.Receipt, error) {
	var zero model.Receipt
	if s.auth == nil {
		return zero, unsupported(ctx, "read outcomes require a configured authenticator")
	}
	p, err := s.auth.Authenticate(ctx, credential)
	if err != nil {
		return zero, err
	}
	if err := p.Validate(ctx); err != nil {
		return zero, errors.ErrUnauthenticated(ctx, err)
	}
	if err := checkLookupKey(ctx, key); err != nil {
		return zero, err
	}
	tx, err := s.transactionID(ctx, p, key)
	if err != nil {
		return zero, err
	}
	identity, err := s.identity(ctx, tx)
	if err != nil {
		if kindOf(err) == errors.TypeNotFound {
			return zero, errors.E(ctx, errors.CatCatalog, errors.TypeNotFound, fmt.Errorf("transaction %s is unknown", tx))
		}
		return zero, err
	}
	v := identity.record
	if !proto.Equal(v.Principal, principalRecord(p)) || v.IdempotencyKey != key {
		return zero, corrupt(ctx, "transaction identity names a different principal or key")
	}
	d, err := digestOf(ctx, v.RequestDigest)
	if err != nil {
		return zero, err
	}
	st, timing, err := s.readStatus(ctx, tx, d, v.ExecutionMode)
	if err != nil && kindOf(err) != errors.TypeNotFound {
		return zero, err
	}
	// Read the signed head after status: a completion can only refer to a head already committed when it completed.
	head, err := s.authenticated(ctx)
	if err != nil {
		return zero, err
	}
	out := model.Receipt{Transaction: tx, Principal: p}
	out.State.SetPending(model.Pending{})
	if st.record == nil {
		if v.ExecutionMode != storage.ExecutionMode_EXECUTION_MODE_READ_ONLY {
			return zero, unsupported(ctx, "publication has no terminal evidence")
		}
		return out, nil
	}
	attempt := st.active()
	if attempt == nil {
		attempt = st.latest()
	}
	out.Attempt = model.AttemptID(attempt.GetAttemptId())
	if attempt == nil || !terminal(attempt) {
		if v.ExecutionMode != storage.ExecutionMode_EXECUTION_MODE_READ_ONLY {
			if s.headCommit && attempt.GetPhase() == storage.AttemptPhase_ATTEMPT_PHASE_COMMITTING &&
				head.view.Pointer.Transaction == tx && head.view.Pointer.Attempt == out.Attempt {
				verdict, err := s.installedCommit(ctx, st, identity, head)
				if err != nil {
					return zero, err
				}
				out.State.SetPublicationComplete(model.PublicationComplete{Outcome: verdict})
				return out, nil
			}
			return zero, unsupported(ctx, "GET-only lookup cannot reconcile an active publication")
		}
		return out, nil
	}
	if attempt.GetOutcome() == storage.AttemptOutcome_ATTEMPT_OUTCOME_ADMISSION_FAILED {
		failure, err := ocReason(ctx, tx, out.Attempt, attempt)
		if err != nil {
			return zero, err
		}
		if v.ExecutionMode == storage.ExecutionMode_EXECUTION_MODE_PUBLICATION {
			var verdict model.TransactionResult
			verdict.SetUncommitted(model.Uncommitted{Reason: attempt.GetReason().GetKind()})
			out.State.SetPublicationComplete(model.PublicationComplete{Outcome: verdict})
			return out, nil
		}
		return zero, failure
	}
	intent, err := s.ocIdentityIntent(ctx, st, attempt, identity)
	if err != nil {
		return zero, err
	}
	if v.ExecutionMode == storage.ExecutionMode_EXECUTION_MODE_PUBLICATION {
		verdict, err := s.publicationIntentProof(ctx, st, attempt, intent)
		if err != nil {
			return zero, err
		}
		anchor := attempt.GetCommitAck().GetSnapshot()
		if anchor == nil {
			// The verified fence covers its pointer snapshot down to the base, inclusive.
			anchor = attempt.FenceEvidence.Ancestry[0]
		}
		if err := s.checkOutcomeAncestor(ctx, head, anchor); err != nil {
			return zero, err
		}
		out.State.SetPublicationComplete(model.PublicationComplete{Outcome: verdict})
	} else {
		if err := s.checkOutcomeAncestor(ctx, head, intent.Base); err != nil {
			return zero, err
		}
		state, failure, err := s.readIntentProof(ctx, st, attempt, intent)
		if err != nil {
			return zero, err
		}
		if failure != nil {
			return zero, failure
		}
		out.State = state
	}
	if expires := attempt.GetResult().GetExpiresAt(); expires != nil {
		if proof, err := calibrate(timing, s.clockPolicy); err == nil {
			out.Expired, _ = proof.expired(s.now(), expires.AsTime())
		}
	}
	return out, nil
}

// installedCommit proves only an exact current-head match bracketed by the same committing status version.
// A changed version needs a new observation, never reconciliation here. A matching transaction ID is insufficient:
// the immutable identity, execution intent, capability, full proposed pointer and published snapshot must agree.
func (s outcomeReader) installedCommit(ctx context.Context, st status, id storedIdentity, head verified) (model.TransactionResult, error) {
	var zero model.TransactionResult
	d := head.view.Pointer.RequestDigest
	if digestText(d) != id.record.GetRequestDigest() {
		return zero, corrupt(ctx, "current pointer for transaction %s carries another request digest", st.tx)
	}
	fresh, _, err := s.readStatus(ctx, st.tx, d, storage.ExecutionMode_EXECUTION_MODE_PUBLICATION)
	if kindOf(err) == errors.TypeNotFound {
		return zero, corrupt(ctx, "status for known transaction %s disappeared during head observation", st.tx)
	}
	if err != nil {
		return zero, err
	}
	if !st.etag.Valid() || !fresh.etag.Valid() {
		return zero, corrupt(ctx, "committing status for transaction %s lacks a strong version", st.tx)
	}
	if fresh.etag != st.etag {
		return zero, unavailable(ctx, "status for transaction %s changed during head observation", st.tx)
	}
	if !proto.Equal(fresh.record, st.record) {
		return zero, corrupt(ctx, "one status version for transaction %s returned different records", st.tx)
	}
	a := fresh.active()
	if a.GetPhase() != storage.AttemptPhase_ATTEMPT_PHASE_COMMITTING || a.GetAttemptId() != uint64(head.view.Pointer.Attempt) || a.GetCapability() == nil {
		return zero, corrupt(ctx, "current pointer for transaction %s lacks the active committing capability", st.tx)
	}
	intent, err := s.ocIdentityIntent(ctx, fresh, a, id)
	if err != nil {
		return zero, err
	}
	proposal, err := s.ocProposal(ctx, fresh, a, intent)
	if err != nil {
		return zero, err
	}
	if !bytes.Equal(head.pointer.data, proposal.GetPointerBytes()) {
		return zero, corrupt(ctx, "current pointer for transaction %s differs from the committing proposal", st.tx)
	}
	return (commitEvidence{fresh, a, intent, proposal}).match(ctx, head.view.Snapshot, head.digest)
}

// checkOutcomeAncestor requires the exact retained evidence snapshot, not just its UUID, on the signed ancestry.
func (s *chainVerifier) checkOutcomeAncestor(ctx context.Context, head verified, want *storage.SnapshotRef) error {
	snapshot, digest := head.view.Snapshot, head.digest
	for snapshot.GetSequence() > want.GetSequence() {
		parent, sum, err := s.parent(ctx, snapshot)
		if err != nil {
			return err
		}
		snapshot, digest = parent, sum
	}
	if !proto.Equal(want, s.snapshotRef(&snapshot, digest)) {
		return corrupt(ctx, "outcome evidence differs from signed ancestry")
	}
	return nil
}
