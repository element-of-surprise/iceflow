package catalog

import (
	"crypto/sha256"
	"fmt"

	"github.com/gostdlib/base/statemachine"
	"google.golang.org/protobuf/proto"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// ResolveTransaction returns a publication transaction's durable outcome. A terminal attempt's outcome is returned
// only after its retained proof is verified. A nonterminal attempt is Committed when the authenticated current
// ancestry already publishes it; otherwise, once its reservation has certainly lapsed, it is fenced under a fresh
// lifetime gate and pointer lease and resolved from the verified ancestry. An attempt that stays unresolved returns
// Indeterminate with a retryable IndeterminateCommit; an unknown transaction is NotFound.
func (s *Store) ResolveTransaction(ctx context.Context, tx model.TransactionID) (model.TransactionResult, error) {
	if err := s.begin(ctx); err != nil {
		return model.TransactionResult{}, err
	}
	defer s.end()

	if !tx.Valid() {
		return model.TransactionResult{}, errors.ErrInvalidArgument(ctx, errors.New("transaction ID is not a canonical SHA-256"))
	}
	return s.resolution(ctx, tx, 0)
}

// resolution resolves attempt n of publication transaction tx, or with n zero its active attempt or else its latest,
// exactly as ResolveTransaction does; the caller holds the store open. With n set, a status without attempt n is
// corrupt.
func (s *Store) resolution(ctx context.Context, tx model.TransactionID, n model.AttemptID) (model.TransactionResult, error) {
	o := &ocResolution{s: s, tx: tx, n: n}
	err := o.run(ctx)
	switch {
	case err != nil:
		if o.a == nil {
			return model.TransactionResult{}, err
		}
		return ocIndeterminate(ctx, o.a), err
	case o.known:
		return o.result, nil
	}
	return ocIndeterminate(ctx, o.a), o.unresolvedError(ctx)
}

// ocResolution is the state of one outcome resolution.
type ocResolution struct {
	s  *Store
	tx model.TransactionID
	// n, when set, is the attempt to resolve.
	n model.AttemptID
	// lookup resolves for Lookup, whose identity must be principal's key: read-only transactions are not resolved but
	// returned as read.
	lookup    bool
	principal model.Principal
	key       string
	// command is nonzero only for exact-command replay, which must not resolve another request's outcome.
	command model.FrozenCommand
	// missing distinguishes absence at the identity read from a NotFound failure recorded by a known attempt.
	missing bool

	identity storedIdentity
	digest   model.Digest
	mode     storage.ExecutionMode
	// st is the status last read, and timing the time of that read.
	st     status
	timing blob.Time
	// a is the attempt resolved, as st last read it: attempt n when it is set, or else the active attempt, or else the
	// latest. It is nil when there is none.
	a *storage.AttemptStatus

	// result is the verified publication outcome once known is set.
	result model.TransactionResult
	known  bool
	// unresolved is why a nonterminal attempt, or a transaction without one, stays unresolved.
	unresolved error
}

// run resolves the transaction's outcome.
func (o *ocResolution) run(ctx context.Context) error {
	_, err := statemachine.Run("ResolveTransaction", statemachine.Request[*ocResolution]{Ctx: ctx, Data: o, Next: ocStart})
	return err
}

// unresolvedError classifies an unresolved outcome. A caller whose context ended keeps that end; otherwise the outcome
// is a retryable IndeterminateCommit. The cause is kept as text only, so its own classification and permanence cannot
// make an unknown outcome look final.
func (o *ocResolution) unresolvedError(ctx context.Context) error {
	if ctx.Err() != nil {
		return contextError(ctx, ctx.Err())
	}
	if o.a == nil {
		return indeterminate(ctx, fmt.Errorf("transaction %s has no attempt yet: %v", o.tx, o.unresolved))
	}
	return indeterminate(ctx, fmt.Errorf("attempt %d of transaction %s is unresolved: %v", o.a.GetAttemptId(), o.tx, o.unresolved))
}

// unresolve ends the resolution with the attempt unresolved because of cause, unless cause is permanent: a permanent
// error ends it failed.
func ocUnresolve(req statemachine.Request[*ocResolution], cause error) statemachine.Request[*ocResolution] {
	if ocPermanent(cause) {
		req.Err = cause
		return req
	}
	req.Data.unresolved = cause
	req.Next = nil
	return req
}

func ocPermanent(err error) bool { return errors.Details(err).GetPermanent() }

// ocStart reads the transaction's identity and status and selects the attempt to resolve.
func ocStart(req statemachine.Request[*ocResolution]) statemachine.Request[*ocResolution] {
	o, ctx := req.Data, req.Ctx
	s := o.s
	identity, err := s.identity(ctx, o.tx)
	if err != nil {
		if kindOf(err) == errors.TypeNotFound {
			o.missing = true
			// Admission of the key may still be delayed, so an unknown transaction is retryable.
			err = errors.E(ctx, errors.CatCatalog, errors.TypeNotFound, fmt.Errorf("transaction %s is unknown", o.tx))
		}
		req.Err = err
		return req
	}
	o.identity = identity
	if o.lookup && (!proto.Equal(identity.record.GetPrincipal(), principalRecord(o.principal)) || identity.record.GetIdempotencyKey() != o.key) {
		req.Err = corrupt(ctx, "identity of transaction %s is for another principal or key", o.tx)
		return req
	}
	if o.command.Valid() {
		digest, err := requestDigest(ctx, o.command)
		if err == nil {
			err = identity.matchCommand(ctx, o.tx, digest, o.command)
		}
		if err != nil {
			req.Err = err
			return req
		}
	}
	if o.digest, err = digestOf(ctx, identity.record.GetRequestDigest()); err != nil {
		req.Err = err
		return req
	}
	o.mode = identity.record.GetExecutionMode()
	if !o.lookup && o.mode != storage.ExecutionMode_EXECUTION_MODE_PUBLICATION {
		req.Err = errors.ErrInvalidArgument(ctx, fmt.Errorf("transaction %s is a read, not a publication", o.tx))
		return req
	}
	found, err := o.status(ctx)
	switch {
	case err != nil:
		req.Err = err
		return req
	case !found && o.n != 0:
		req.Err = corrupt(ctx, "transaction %s has no status for its attempt %d", o.tx, o.n)
		return req
	case !found:
		return ocUnresolve(req, fmt.Errorf("transaction %s has an identity but no status yet", o.tx))
	}
	switch {
	case o.n != 0:
		if o.a = o.st.get(o.n); o.a == nil {
			req.Err = corrupt(ctx, "transaction %s has no attempt %d", o.tx, o.n)
			return req
		}
	default:
		if o.a = o.st.active(); o.a == nil {
			o.a = o.st.latest()
		}
	}
	switch {
	case o.a == nil:
		return ocUnresolve(req, fmt.Errorf("transaction %s has no attempt", o.tx))
	case o.mode != storage.ExecutionMode_EXECUTION_MODE_PUBLICATION:
		// Lookup verifies a read-only attempt's own evidence; a nonterminal read is never resolved here.
		req.Next = nil
	case terminal(o.a):
		req.Next = ocConclude
	default:
		req.Next = ocVisible
	}
	return req
}

// status reads the transaction's status record, requiring it to belong to the identity, and selects nothing. A
// missing status is not corrupt here: an identity's status is created by its next Identify after a crash between
// the two creates.
func (o *ocResolution) status(ctx context.Context) (bool, error) {
	st, timing, err := o.s.readStatus(ctx, o.tx, o.digest, o.mode)
	if err != nil {
		if kindOf(err) == errors.TypeNotFound {
			return false, nil
		}
		return false, err
	}
	o.st, o.timing = st, timing
	return true, nil
}

// readStatus verifies the status against its already checked identity, preserving a missing object's classification
// so the caller can distinguish an uninitialized identity from loss of an attempt it has already observed.
func (s *chainVerifier) readStatus(ctx context.Context, tx model.TransactionID, digest model.Digest, mode storage.ExecutionMode) (status, blob.Time, error) {
	record := &storage.StatusRecord{}
	obj, err := s.readRecord(ctx, statusName(tx), record)
	if err != nil {
		return status{}, blob.Time{}, err
	}
	if record.GetTransactionId() != string(tx) || record.GetRequestDigest() != digestText(digest) || record.GetExecutionMode() != mode {
		return status{}, blob.Time{}, corrupt(ctx, "transaction %s's status is for another identity", tx)
	}
	return status{tx: tx, record: record, etag: obj.etag}, obj.timing, nil
}

// ocVisible searches the authenticated current ancestry for a nonterminal publication attempt's publication. A
// publication found wins over every later failure: it is returned read-only, leaving the attempt's protection for the
// resolution that persists its terminal status. An attempt the search's status shows terminal is concluded from its
// retained proof.
func ocVisible(req statemachine.Request[*ocResolution]) statemachine.Request[*ocResolution] {
	o, ctx := req.Data, req.Ctx
	find, err := o.search(ctx)
	switch {
	case err != nil:
		req.Err = err
	case find == ocSettled:
		req.Next = ocConclude
	case find == ocFound:
		req.Next = nil
	default:
		req.Next = ocLive
	}
	return req
}

// ocFind is what a search of the current ancestry found.
type ocFind int

const (
	// ocAbsent is no publication of the attempt on the ancestry, or an ancestry that could not be read.
	ocAbsent ocFind = iota
	// ocFound is the attempt's publication on the ancestry; the resolution's result is set.
	ocFound
	// ocSettled is an attempt whose status, read after the pointer, is terminal.
	ocSettled
)

// search reads the authenticated current pointer, then the attempt's status afresh, and searches the pointer's verified
// ancestry for a publication of the attempt as that status records it. A commit installs its pointer only after its
// capability is saved and a status never regresses, so a status read once the pointer has been read holds the
// capability and any later phase of every publication that pointer shows; a status read before it may not. A terminal
// attempt is settled, for its retained proof to decide. The pointer is matched through the base alone, as optional
// history capture could fail on older snapshots, and an unreadable pointer or ancestry is absent unless permanent. A
// status, intent or proposal that cannot be read or verified is returned. It holds no lease and writes nothing.
func (o *ocResolution) search(ctx context.Context) (ocFind, error) {
	s, n := o.s, model.AttemptID(o.a.GetAttemptId())
	v, verr := s.authenticated(ctx)
	if verr != nil && ocPermanent(verr) {
		return ocAbsent, verr
	}
	found, err := o.status(ctx)
	switch {
	case err != nil:
		return ocAbsent, err
	case !found:
		return ocAbsent, corrupt(ctx, "transaction %s lost its status", o.tx)
	}
	if o.a = o.st.get(n); o.a == nil {
		return ocAbsent, corrupt(ctx, "transaction %s lost attempt %d", o.tx, n)
	}
	switch {
	case terminal(o.a):
		return ocSettled, nil
	case o.a.GetExecution() == nil:
		// An admitting attempt has no intent or capability and has not published.
		return ocAbsent, nil
	}
	intent, err := s.ocIdentityIntent(ctx, o.st, o.a, o.identity)
	if err != nil {
		return ocAbsent, err
	}
	var proposal *storage.ProposalRecord
	if o.a.GetCapability() != nil {
		if proposal, err = s.ocProposal(ctx, o.st, o.a, intent); err != nil {
			return ocAbsent, err
		}
	}
	if verr != nil {
		return ocAbsent, nil
	}
	out, ok, err := s.visible(ctx, v, o.a, intent, proposal)
	switch {
	case err != nil && ocPermanent(err):
		return ocAbsent, err
	case err != nil || !ok:
		return ocAbsent, nil
	}
	o.result, o.known = out, true
	return ocFound, nil
}

// ocLive leaves an attempt whose reservation is certainly live unresolved, without a lease or a write. A lapsed,
// absent or uncertain reservation goes to the fence.
func ocLive(req statemachine.Request[*ocResolution]) statemachine.Request[*ocResolution] {
	o, ctx := req.Data, req.Ctx
	s := o.s
	record := &storage.LifetimesRecord{}
	obj, err := s.readRecord(ctx, lifetimesName, record)
	if err != nil {
		return ocUnresolve(req, err)
	}
	req.Next = ocFence
	res := record.GetReservation()
	if res.GetTransactionId() != string(o.tx) || res.GetAttemptId() != o.a.GetAttemptId() {
		return req
	}
	proof, err := s.timeProof(ctx, obj.timing)
	if err != nil {
		return req
	}
	if live, err := proof.usable(s.clock.now(), res.GetExpiresAt().AsTime()); err == nil && live {
		return ocUnresolve(req, fmt.Errorf("its publication reservation %s is live", res.GetTicketId()))
	}
	return req
}

// ocFence resolves the attempt in a paired section once its reservation has certainly lapsed or does not name it. The
// fresh pointer lease fences every earlier publication lease, which is never acquired again. Its registration is
// closed only after the terminal status is saved, and only when it was still open.
func ocFence(req statemachine.Request[*ocResolution]) statemachine.Request[*ocResolution] {
	o, ctx := req.Data, req.Ctx
	if err := o.fence(ctx); err != nil {
		if ocPermanent(err) {
			req.Err = err
			return req
		}
		o.unresolved = err
		req.Next = ocRecheck
		return req
	}
	found, err := o.status(ctx)
	switch {
	case err != nil:
		return ocUnresolve(req, err)
	case !found:
		req.Err = corrupt(ctx, "transaction %s lost its status", o.tx)
		return req
	}
	n := model.AttemptID(o.a.GetAttemptId())
	if o.a = o.st.get(n); o.a == nil {
		req.Err = corrupt(ctx, "transaction %s lost attempt %d", o.tx, n)
		return req
	}
	if !terminal(o.a) {
		return ocUnresolve(req, fmt.Errorf("its terminal status is not yet visible"))
	}
	req.Next = ocConclude
	return req
}

// ocRecheck searches the authenticated current ancestry once more after a fence that did not complete, with the
// attempt's status read afresh after that pointer: a publication that landed before the fence's pointer lease was held,
// or a terminal status saved meanwhile, still wins over the fence's failure. Only a permanent failure of the search
// replaces the fence's.
func ocRecheck(req statemachine.Request[*ocResolution]) statemachine.Request[*ocResolution] {
	o, ctx := req.Data, req.Ctx
	req.Next = nil
	if ctx.Err() != nil {
		return req
	}
	find, err := o.search(ctx)
	switch {
	case err != nil:
		if ocPermanent(err) {
			req.Err = err
		}
	case find == ocSettled:
		o.unresolved = nil
		req.Next = ocConclude
	case find == ocFound:
		o.unresolved = nil
	}
	return req
}

func (o *ocResolution) fence(ctx context.Context) (err error) {
	s, tx, n := o.s, o.tx, model.AttemptID(o.a.GetAttemptId())
	sec, err := s.enter(ctx, true)
	if err != nil {
		return err
	}
	defer sec.finish(ctx, &err)
	r, err := sec.registry()
	if err != nil {
		return err
	}
	st, err := s.status(sec.ctx, tx, o.digest, o.mode)
	if err != nil {
		return err
	}
	a := st.get(n)
	if a == nil {
		return corrupt(ctx, "transaction %s lost attempt %d", tx, n)
	}
	if res := r.record.GetReservation(); !terminal(a) && res.GetTransactionId() == string(tx) && res.GetAttemptId() == uint64(n) {
		gone, err := sec.expired(res.GetExpiresAt().AsTime())
		if err != nil {
			return err
		}
		if !gone {
			return unavailable(ctx, "the publication reservation of attempt %d of transaction %s is not certainly expired", n, tx)
		}
	}
	g := r.attempt(tx, n)
	open := g != nil && g.GetState() != storage.RegistrationState_REGISTRATION_STATE_CLOSED
	cause := errors.E(ctx, errors.CatConflict, errors.TypeTemporaryUnavailable, errors.New("the attempt lost its publication reservation"))
	if err := sec.resolve(r, tx, n, cause, false); err != nil {
		return err
	}
	if open {
		// The terminal status is saved, so the outcome is settled and a failed close never negates it. The registration
		// then stays open and keeps its roots protected until a later section resolves the settled attempt and closes
		// it: Reserve's hand-off of a lapsed reservation that still names it, or deletion fencing once the registration
		// has expired. This resolver's terminal path does not retry the close. An ambiguous write keeps the section's
		// leases until they expire.
		if err := sec.saveRegistry(&r, anchor); err != nil {
			context.Log(ctx).Warn("catalog: closing a resolved attempt's registration failed", "transaction", string(tx),
				"attempt", uint64(n), "error", err)
		}
	}
	return nil
}

// ocConclude verifies a terminal publication attempt's retained proof.
func ocConclude(req statemachine.Request[*ocResolution]) statemachine.Request[*ocResolution] {
	o, ctx := req.Data, req.Ctx
	out, err := o.s.ocVerify(ctx, o.st, o.a, o.identity)
	if err != nil {
		req.Err = err
		return req
	}
	o.result, o.known = out, true
	req.Next = nil
	return req
}

// outcome returns the publication outcome that attempt a of st durably proves. A terminal attempt's evidence is
// verified against id, its intent, its recorded proposal and the immutable snapshots it names: a commit acknowledgement
// must be the proposal's install, and fence evidence must be the verified hash-linked ancestry down to the base from
// which the fence decided that outcome. A nonterminal attempt is Indeterminate with its capability's proposal as
// evidence. Evidence is never compared with a later current pointer. It reads only immutable records, holds no lease
// and writes nothing, so it is safe in or out of a section. On error it returns Indeterminate.
func (s *Store) outcome(ctx context.Context, st status, a *storage.AttemptStatus, id storedIdentity) (model.TransactionResult, error) {
	ev := ocIndeterminate(ctx, a)
	if st.record.GetExecutionMode() != storage.ExecutionMode_EXECUTION_MODE_PUBLICATION {
		return ev, errors.E(ctx, errors.CatInternal, errors.TypeInternal,
			fmt.Errorf("transaction %s is a read, not a publication", st.tx))
	}
	if !terminal(a) {
		return ev, nil
	}
	out, err := s.ocVerify(ctx, st, a, id)
	if err != nil {
		return ev, err
	}
	return out, nil
}

// proven verifies the retained evidence of terminal attempt a of st, in either execution mode, and returns nil only
// when that evidence proves a's recorded outcome, so a caller may close what a's outcome settles. A verified failure's
// stored reason is the outcome the evidence proves, not a proof failure, and is not returned. Missing, mismatched or
// undecodable evidence is a permanent CorruptMetadata; an unavailable read or the context's end passes through. Like
// outcome it uses the already checked identity id, reads only immutable records and never writes or takes a lease.
func (s *Store) proven(ctx context.Context, st status, a *storage.AttemptStatus, id storedIdentity) error {
	if !terminal(a) {
		return errors.E(ctx, errors.CatInternal, errors.TypeInternal,
			fmt.Errorf("attempt %d of transaction %s is not terminal", a.GetAttemptId(), st.tx))
	}
	if st.record.GetExecutionMode() == storage.ExecutionMode_EXECUTION_MODE_PUBLICATION {
		_, err := s.ocVerify(ctx, st, a, id)
		return err
	}
	_, _, err := s.ocReadProof(ctx, st, a, id)
	return err
}

// ocIndeterminate is attempt a's unknown outcome, with its capability's proposal as evidence when it has one.
func ocIndeterminate(ctx context.Context, a *storage.AttemptStatus) model.TransactionResult {
	var out model.TransactionResult
	var evidence model.ObjectRef
	if c := a.GetCapability(); c != nil {
		if ref, err := storageRef(ctx, c.GetProposal()); err == nil {
			evidence = ref
		}
	}
	out.SetIndeterminate(model.Indeterminate{Evidence: evidence})
	return out
}

// ocVerify verifies terminal publication attempt a's retained proof, binding any intent to id.
func (s *Store) ocVerify(ctx context.Context, st status, a *storage.AttemptStatus, id storedIdentity) (model.TransactionResult, error) {
	var out model.TransactionResult
	switch a.GetOutcome() {
	case storage.AttemptOutcome_ATTEMPT_OUTCOME_ADMISSION_FAILED:
		if _, err := ocReason(ctx, st.tx, model.AttemptID(a.GetAttemptId()), a); err != nil {
			return out, err
		}
		out.SetUncommitted(model.Uncommitted{Reason: a.GetReason().GetKind()})
		return out, nil
	case storage.AttemptOutcome_ATTEMPT_OUTCOME_COMMITTED, storage.AttemptOutcome_ATTEMPT_OUTCOME_DEFINITIVELY_UNCOMMITTED,
		storage.AttemptOutcome_ATTEMPT_OUTCOME_CONFLICTED:
	default:
		return out, corrupt(ctx, "terminal publication attempt %d of transaction %s has outcome %v", a.GetAttemptId(), st.tx, a.GetOutcome())
	}
	intent, err := s.ocIdentityIntent(ctx, st, a, id)
	if err != nil {
		return out, err
	}
	return s.publicationIntentProof(ctx, st, a, intent)
}

// publicationIntentProof checks the terminal acknowledgement or retained fence and its proposal, when present,
// against a checked execution intent. It reads only immutable evidence and never attempts to arbitrate an outcome.
func (s *chainVerifier) publicationIntentProof(ctx context.Context, st status, a *storage.AttemptStatus, intent *storage.IntentRecord) (model.TransactionResult, error) {
	var proposal *storage.ProposalRecord
	if a.GetCapability() != nil {
		var err error
		if proposal, err = s.ocProposal(ctx, st, a, intent); err != nil {
			return model.TransactionResult{}, err
		}
	}
	if a.GetCommitAck() != nil {
		return s.ocAcknowledged(ctx, st, a, intent, proposal)
	}
	return s.ocFenced(ctx, st, a, intent, proposal)
}

// ocIdentityIntent binds the intent to the supplied checked identity, its admitted deadline, the status's request
// and mode, and the attempt's execution state. The caller supplies id from identity for this transaction.
// It compares recorded deadlines, not the current time.
func (s *chainVerifier) ocIdentityIntent(ctx context.Context, st status, a *storage.AttemptStatus, id storedIdentity) (*storage.IntentRecord, error) {
	if id.record.GetTransactionId() != string(st.tx) || id.ref.Location != s.layout.location(identityName(st.tx)) {
		return nil, corrupt(ctx, "checked identity is not for transaction %s", st.tx)
	}
	intent, err := s.intent(ctx, st.tx, a)
	if err != nil {
		return nil, err
	}
	if intent.GetRequestDigest() != st.record.GetRequestDigest() || intent.GetExecutionMode() != st.record.GetExecutionMode() {
		return nil, corrupt(ctx, "intent of attempt %d of transaction %s is for another request", a.GetAttemptId(), st.tx)
	}
	if intent.GetIdentity().GetLocation() != id.ref.Location || !matchesIntentIdentity(intent, id.record, id.ref.Digest[:]) {
		return nil, corrupt(ctx, "intent of attempt %d of transaction %s does not match its checked identity", a.GetAttemptId(), st.tx)
	}
	return intent, nil
}

// ocProposal reads the proposal attempt a's capability names and requires every binding it repeats to agree: the
// attempt, request, intent, base, registration, reservation, capability digest and lease, a candidate that is the
// base's child, and a result at the attempt's layout name.
func (s *chainVerifier) ocProposal(ctx context.Context, st status, a *storage.AttemptStatus, intent *storage.IntentRecord) (*storage.ProposalRecord, error) {
	tx, n, c := st.tx, model.AttemptID(a.GetAttemptId()), a.GetCapability()
	ref, err := storageRef(ctx, c.GetProposal())
	if err != nil {
		return nil, err
	}
	proposal := &storage.ProposalRecord{}
	if _, err := s.readRefRecord(ctx, "proposal", ref, proposalName(tx, n), proposal); err != nil {
		return nil, err
	}
	preimage, base := proposal.GetPreimage(), intent.GetBase()
	body := preimage.GetSnapshot()
	switch {
	case proposal.GetTransactionId() != string(tx) || proposal.GetAttemptId() != uint64(n) ||
		proposal.GetRequestDigest() != st.record.GetRequestDigest():
		return nil, corrupt(ctx, "proposal of attempt %d of transaction %s is for another attempt or request", n, tx)
	case !proto.Equal(proposal.GetIntent(), a.GetExecution().GetIntent()) || proposal.GetBaseEtag() != intent.GetBaseEtag() ||
		proposal.GetRegistrationId() != intent.GetRegistrationId() || proposal.GetReservationTicketId() != intent.GetReservationTicketId():
		return nil, corrupt(ctx, "proposal of attempt %d of transaction %s does not bind its intent", n, tx)
	case proposal.GetProposalDigest() != c.GetProposalDigest() || preimage.GetPublicationLeaseId() != c.GetPublicationLeaseId():
		return nil, corrupt(ctx, "proposal of attempt %d of transaction %s is not its capability's", n, tx)
	case body.GetParentSnapshotId() != base.GetSnapshotId() || body.GetParentSnapshotLocation() != base.GetLocation() ||
		body.GetParentSnapshotSha256() != base.GetSha256() || body.GetSequence() != base.GetSequence()+1:
		return nil, corrupt(ctx, "proposal of attempt %d of transaction %s is not a child of its base", n, tx)
	}
	result, err := storageRef(ctx, preimage.GetResult())
	if err != nil {
		return nil, err
	}
	if rel, err := s.resolveRef(ctx, "proposal result", result); err != nil || rel != resultName(tx, n) {
		return nil, corrupt(ctx, "proposal result of attempt %d of transaction %s is not at its layout name", n, tx)
	}
	return proposal, nil
}

// ocAcknowledged verifies a commit acknowledgement: the exact pointer bytes and snapshot of a's proposal, a stored
// snapshot that publishes a's transaction, attempt, request and capability digest as the base's child, and the
// proposal's result.
func (s *chainVerifier) ocAcknowledged(ctx context.Context, st status, a *storage.AttemptStatus, intent *storage.IntentRecord, proposal *storage.ProposalRecord) (model.TransactionResult, error) {
	var out model.TransactionResult
	tx, n, ack := st.tx, model.AttemptID(a.GetAttemptId()), a.GetCommitAck()
	if a.GetOutcome() != storage.AttemptOutcome_ATTEMPT_OUTCOME_COMMITTED || proposal == nil {
		return out, corrupt(ctx, "attempt %d of transaction %s is acknowledged without a committed capability", n, tx)
	}
	preimage := proposal.GetPreimage()
	body := preimage.GetSnapshot()
	id, err := storedID[model.SnapshotID](ctx, "proposal snapshot ID", body.GetSnapshotId())
	if err != nil {
		return out, err
	}
	sum := sha256.Sum256(proposal.GetPointerBytes())
	want := &storage.SnapshotRef{
		SnapshotId: id.String(), Location: s.layout.location(snapshotName(id)), Sha256: proposal.GetSnapshotSha256(),
		Sequence: body.GetSequence(),
	}
	switch {
	case ack.GetPointerSha256() != digestText(sum):
		return out, corrupt(ctx, "commit acknowledgement of attempt %d of transaction %s is not its proposal's pointer", n, tx)
	case !proto.Equal(ack.GetSnapshot(), want):
		return out, corrupt(ctx, "commit acknowledgement of attempt %d of transaction %s is not its proposal's snapshot", n, tx)
	case !proto.Equal(a.GetResult().GetResult(), preimage.GetResult()):
		return out, corrupt(ctx, "committed attempt %d of transaction %s does not keep its proposal's result", n, tx)
	}
	ref, err := snapshotRefOf(ctx, want)
	if err != nil {
		return out, err
	}
	snapshot, err := s.readSnapshot(ctx, "committed snapshot", id, ref)
	if err != nil {
		return out, err
	}
	return (commitEvidence{st, a, intent, proposal}).match(ctx, snapshot, ref.Digest)
}

// commitEvidence holds one checked execution and the immutable proposal named by its capability.
type commitEvidence struct {
	st       status
	attempt  *storage.AttemptStatus
	intent   *storage.IntentRecord
	proposal *storage.ProposalRecord
}

// match verifies the transaction, attempt, request, capability, parent and exact candidate
// of a published snapshot before deriving its outcome from the proposal's checked result reference.
func (e commitEvidence) match(ctx context.Context, s model.ImCatalogSnapshot, digest model.Digest) (model.TransactionResult, error) {
	var out model.TransactionResult
	id, tx, n := s.GetID(), e.st.tx, model.AttemptID(e.attempt.GetAttemptId())
	base := e.intent.GetBase()
	l := linkOf(&s, digest)
	switch {
	case l.tx != tx || l.attempt != n || digestText(l.proposal) != e.attempt.GetCapability().GetProposalDigest() ||
		digestText(s.GetRequestDigest()) != e.st.record.GetRequestDigest():
		return out, corrupt(ctx, "committed snapshot %s does not publish attempt %d of transaction %s", id, n, tx)
	case l.sequence != base.GetSequence()+1 || l.parentID.String() != base.GetSnapshotId() || digestText(l.parent) != base.GetSha256() ||
		s.GetParent().Location != base.GetLocation():
		return out, corrupt(ctx, "committed snapshot %s is not a child of attempt %d's base", id, n)
	}
	return ocCommitted(ctx, n, e.proposal, &l)
}

// ocFenced verifies fence evidence: its exact pointer bytes name a stored snapshot whose verified ancestry down to
// a's base is exactly the retained ancestry, from which the fence's decision is the attempt's recorded outcome.
func (s *chainVerifier) ocFenced(ctx context.Context, st status, a *storage.AttemptStatus, intent *storage.IntentRecord, proposal *storage.ProposalRecord) (model.TransactionResult, error) {
	var out model.TransactionResult
	tx, n, fe := st.tx, model.AttemptID(a.GetAttemptId()), a.GetFenceEvidence()
	if fe == nil {
		return out, corrupt(ctx, "terminal attempt %d of transaction %s has no publication evidence", n, tx)
	}
	if sum := sha256.Sum256(fe.GetPointerBytes()); fe.GetPointerSha256() != digestText(sum) {
		return out, corrupt(ctx, "fence evidence of attempt %d of transaction %s does not hash its pointer", n, tx)
	}
	var record storage.CurrentRecord
	if err := decodeRecord(ctx, fe.GetPointerBytes(), &record); err != nil {
		return out, codecError(ctx, errors.CatStorage, errors.TypeCorruptMetadata, fmt.Errorf("fence pointer of attempt %d: %w", n, err))
	}
	pointer, err := pointerOf(ctx, &record)
	if err != nil {
		return out, err
	}
	snapshot, err := s.readSnapshot(ctx, "fenced snapshot", pointer.SnapshotID, pointer.Snapshot)
	if err != nil {
		return out, err
	}
	if err := matchPointer(ctx, pointer, &snapshot); err != nil {
		return out, err
	}
	v := verified{view: View{Pointer: pointer, Snapshot: snapshot, ETag: blob.ETag(fe.GetPointerEtag())}, digest: pointer.Snapshot.Digest}
	return s.ocFencedBy(ctx, st, a, intent, proposal, v)
}

// ocFencedBy verifies a's fence evidence against v, the verified view of the pointer bytes it retains: the retained
// ancestry must be exactly v's verified ancestry down to a's base, from which the fence's decision is a's recorded
// outcome. The fence applies it to the outcome it records, so it records only what this verification later accepts.
// It reads only immutable snapshots.
func (s *chainVerifier) ocFencedBy(ctx context.Context, st status, a *storage.AttemptStatus, intent *storage.IntentRecord, proposal *storage.ProposalRecord, v verified) (model.TransactionResult, error) {
	var out model.TransactionResult
	tx, n, fe := st.tx, model.AttemptID(a.GetAttemptId()), a.GetFenceEvidence()
	top, base := v.view.Snapshot.GetSequence(), intent.GetBase().GetSequence()
	count := len(fe.GetAncestry())
	if top < base || count == 0 || top-base != uint64(count-1) {
		return out, corrupt(ctx, "fence evidence of attempt %d of transaction %s does not cover its snapshot interval", n, tx)
	}
	links, published, err := s.ancestry(ctx, v, a, intent)
	if err != nil {
		return out, err
	}
	if len(links) != len(fe.GetAncestry()) {
		return out, corrupt(ctx, "fence ancestry of attempt %d of transaction %s is not the verified ancestry", n, tx)
	}
	for i, l := range links {
		if !proto.Equal(s.ref(l), fe.GetAncestry()[i]) {
			return out, corrupt(ctx, "fence ancestry of attempt %d of transaction %s is not the verified ancestry", n, tx)
		}
	}
	changed := fe.GetPointerEtag() != a.GetExecution().GetBaseEtag()
	outcome := a.GetOutcome()
	switch {
	case published == nil && a.GetCapability() != nil && len(links) > 2:
		return out, corrupt(ctx, "attempt %d of transaction %s was fenced while %d snapshots succeeded its base", n, tx, len(links)-1)
	case published != nil:
		if outcome != storage.AttemptOutcome_ATTEMPT_OUTCOME_COMMITTED {
			return out, corrupt(ctx, "fence evidence of attempt %d of transaction %s proves a commit, not %v", n, tx, outcome)
		}
		if out, err = ocCommitted(ctx, n, proposal, published); err != nil {
			return model.TransactionResult{}, err
		}
		if !proto.Equal(a.GetResult().GetResult(), proposal.GetPreimage().GetResult()) {
			return model.TransactionResult{}, corrupt(ctx, "committed attempt %d of transaction %s does not keep its proposal's result", n, tx)
		}
	case a.GetCapability() == nil || !changed:
		switch {
		case outcome != storage.AttemptOutcome_ATTEMPT_OUTCOME_DEFINITIVELY_UNCOMMITTED:
			return out, corrupt(ctx, "fence evidence of attempt %d of transaction %s proves no commit, not %v", n, tx, outcome)
		case !changed && (len(links) != 1 || fe.GetPointerSha256() != intent.GetBasePointerSha256()):
			return out, corrupt(ctx, "fence evidence of attempt %d of transaction %s keeps its base ETag but not its base pointer", n, tx)
		}
		out.SetUncommitted(model.Uncommitted{Reason: a.GetReason().GetKind()})
	case len(links) >= 2:
		if outcome != storage.AttemptOutcome_ATTEMPT_OUTCOME_CONFLICTED {
			return out, corrupt(ctx, "fence evidence of attempt %d of transaction %s proves a conflict, not %v", n, tx, outcome)
		}
		out.SetConflicted(model.Conflicted{Current: links[0].id})
	default:
		return out, corrupt(ctx, "fence evidence of attempt %d of transaction %s changed its base pointer without a new snapshot", n, tx)
	}
	return out, nil
}

// ocCommitted returns the Committed outcome of link l, which publishes attempt n with its verified proposal, requiring
// l to be exactly that proposal's snapshot.
func ocCommitted(ctx context.Context, n model.AttemptID, proposal *storage.ProposalRecord, l *link) (model.TransactionResult, error) {
	var out model.TransactionResult
	preimage := proposal.GetPreimage()
	body := preimage.GetSnapshot()
	if l.id.String() != body.GetSnapshotId() || l.sequence != body.GetSequence() || digestText(l.digest) != proposal.GetSnapshotSha256() {
		return out, corrupt(ctx, "published snapshot %s is not attempt %d's proposal", l.id, n)
	}
	result, err := storageRef(ctx, preimage.GetResult())
	if err != nil {
		return out, err
	}
	out.SetCommitted(model.Committed{Snapshot: l.id, Sequence: l.sequence, Result: result})
	return out, nil
}
