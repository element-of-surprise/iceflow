package catalog

import (
	"crypto/sha256"
	"fmt"
	"time"
	"uuid"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"google.golang.org/protobuf/proto"
)

// Commit installs a prepared proposal as the current catalog pointer.
//
// It authenticates the credential fresh, requires the command's durable identity to be the proposal's, and reloads
// every authoritative input from its durable record: the attempt's status, intent, proposal, candidate snapshot,
// result, validation receipt, inventory and base, which must agree exactly as Prepare left them. The plan is the
// intent's effective sets and bindings. A prepared attempt is then published in one paired section. Under the gate it
// requires the registration live and certainly unexpired, the reservation held and certainly unexpired, no sweep
// tombstoning the candidate's closure or the attempt's output, and the attempt still prepared with the same
// capability, and saves it committing before its publication lease ID is ever sent: that one acquisition is the
// capability's only use. Under that pointer lease it validates the registry and status again, requires the current
// pointer to be exactly the base, authenticates the credential again as the command's principal, rechecks execution
// and publisher authorization, requires a recovery's authorization to be certainly in force both before the attempt is
// saved committing and just before the send, and sends exactly the proposal's pointer bytes conditioned on the base
// ETag. An acknowledged write is recorded committed before the registration is closed.
//
// An attempt that is already committing, stopping, resolving or terminal is resolved instead, and so is any failure
// once the capability may have been used: a verified commit wins, and an outcome that is not yet known returns
// Indeterminate with a retryable IndeterminateCommit error until the attempt is fenced.
func (s *Store) Commit(ctx context.Context, args CommitArgs) (model.TransactionResult, error) {
	if err := s.begin(ctx); err != nil {
		return model.TransactionResult{}, err
	}
	defer s.end()
	return s.commit(ctx, args)
}

// commit records a typed outcome only after the commit and any resolution have returned. Reobserving an attempt
// counts again. An error without an outcome says nothing about publication and generates no outcome event.
func (s *Store) commit(ctx context.Context, args CommitArgs) (model.TransactionResult, error) {
	out, err := s.commitAttempt(ctx, args)
	var outcome string
	switch out.Type() {
	case model.TransactionResultTypeCommitted:
		outcome = "committed"
	case model.TransactionResultTypeUncommitted:
		outcome = "uncommitted"
	case model.TransactionResultTypeConflicted:
		outcome = "conflicted"
	case model.TransactionResultTypeIndeterminate:
		outcome = "indeterminate"
	default:
		return out, err
	}
	label := attribute.String("outcome", outcome)
	s.commitOutcomes.Add(ctx, 1, metric.WithAttributes(label))
	context.Span(ctx).Event("iceflow.catalog.commit.outcome", label)
	context.Log(ctx).Info("catalog commit outcome observed", "transaction", string(args.Proposal.Transaction),
		"attempt", uint64(args.Proposal.Attempt), "outcome", outcome)
	return out, err
}

// commitAttempt verifies the supplied command and proposal against storage before publishing or resolving the attempt.
func (s *Store) commitAttempt(ctx context.Context, args CommitArgs) (model.TransactionResult, error) {
	var none model.TransactionResult
	pp, cmd := args.Proposal, args.Command
	invalid := func(format string, a ...any) (model.TransactionResult, error) {
		return none, errors.ErrInvalidArgument(ctx, fmt.Errorf(format, a...))
	}
	if !cmd.Valid() || cmd.Mode() != model.ModePublication || pp.Attempt == 0 {
		return invalid("Commit requires a publication command and a prepared proposal")
	}
	if err := s.prove(ctx, args.Credential, cmd.Principal()); err != nil {
		return none, err
	}
	tx, err := s.transactionID(ctx, cmd.Principal(), cmd.Key())
	if err != nil {
		return none, err
	}
	digest, err := requestDigest(ctx, cmd)
	if err != nil {
		return none, err
	}
	if tx != pp.Transaction || digest != pp.Request {
		return invalid("proposal is not the command's")
	}
	identity, err := s.identity(ctx, tx)
	if err != nil {
		if kindOf(err) == errors.TypeNotFound {
			return invalid("transaction %s has no durable identity", tx)
		}
		return none, err
	}
	want := &storage.IdentityRecord{
		TransactionId: string(tx), Principal: principalRecord(cmd.Principal()), IdempotencyKey: cmd.Key(),
		RequestKind: cmd.Kind(), RequestDigest: digestText(digest), ExecutionMode: storedMode(cmd.Mode()),
		RequestedDeadline: storedTime(cmd.Deadline()),
	}
	if err := sameIdentity(ctx, identity.record, want); err != nil {
		return none, err
	}
	n := pp.Attempt
	st, err := s.status(ctx, tx, digest, storage.ExecutionMode_EXECUTION_MODE_PUBLICATION)
	if err != nil {
		return none, err
	}
	a := st.get(n)
	switch {
	case a == nil:
		return invalid("transaction %s has no attempt %d", tx, n)
	case a.GetCapability() != nil && a.GetCapability().GetProposalDigest() != digestText(pp.Proposal):
		return invalid("proposal is not the one attempt %d of transaction %s prepared", n, tx)
	case consumed(a):
		return s.resolution(ctx, tx, n)
	case a.GetPhase() != storage.AttemptPhase_ATTEMPT_PHASE_PREPARED:
		return none, lost(ctx, "attempt %d of transaction %s is not prepared", n, tx)
	}

	c, err := s.committable(ctx, st, a, pp, cmd, identity)
	if err != nil {
		return none, err
	}
	hold, err := s.reservedHold(ctx, c.ticket, c.tx, c.n)
	if err != nil {
		return none, err
	}
	// The dispatcher's capacity cut is refreshed and new sweep plans are read before the gate's budget starts.
	if err := s.refresh(ctx); err != nil {
		return none, err
	}
	if err := s.preloadTombstones(ctx); err != nil {
		return none, err
	}
	sec, err := s.open(ctx, true)
	if err != nil {
		return none, err
	}
	out, used, err := sec.publish(c, hold, cmd, args.Credential)
	if !used {
		err = sec.end(ctx, err)
	}
	sec.close(ctx)
	switch {
	case err == nil:
		return out, nil
	case !used:
		return none, err
	}
	return s.committing(ctx, tx, n, err)
}

// sameHandle reports whether a caller's reference names stored's object: the same location and SHA-256, and the same
// size unless stored is a persisted reference, which carries none.
func sameHandle(handle, stored model.ObjectRef) bool {
	return handle.Location == stored.Location && handle.Digest == stored.Digest && (stored.Size == 0 || handle.Size == stored.Size)
}

// consumed reports that an attempt's publication capability may have been used, or that the attempt has stopped:
// such an attempt is resolved, never published again.
func consumed(a *storage.AttemptStatus) bool {
	switch a.GetPhase() {
	case storage.AttemptPhase_ATTEMPT_PHASE_COMMITTING, storage.AttemptPhase_ATTEMPT_PHASE_STOPPING,
		storage.AttemptPhase_ATTEMPT_PHASE_RESOLVING:
		return true
	}
	return terminal(a)
}

// committing resolves attempt n after its commit failed once its capability may have been used. A verified outcome
// wins over cause; an unknown one is Indeterminate with cause as the text of its IndeterminateCommit error.
func (s *Store) committing(ctx context.Context, tx model.TransactionID, n model.AttemptID, cause error) (model.TransactionResult, error) {
	out, err := s.resolution(ctx, tx, n)
	if err == nil || kindOf(err) != errors.TypeIndeterminateCommit {
		return out, err
	}
	return out, indeterminate(ctx, fmt.Errorf("commit of attempt %d of transaction %s did not complete: %v; %v", n, tx, cause, err))
}

// commitment is a prepared attempt's durable publication inputs, reloaded and verified.
type commitment struct {
	// identity is the checked identity retained for verifying terminal evidence before registration cleanup.
	identity   storedIdentity
	tx         model.TransactionID
	n          model.AttemptID
	digest     model.Digest
	intent     *storage.IntentRecord
	execution  *storage.AttemptExecution
	capability *storage.PublicationCapability
	proposal   *storage.ProposalRecord
	// snapshot is the ID of the verified candidate snapshot that the proposal publishes.
	snapshot model.SnapshotID
	state    CatalogState
	plan     ExecutionPlan
	// names are the full blob names of the candidate's closure of the attempt's effective tables, sorted.
	names []string
	lease blob.LeaseID
	// ticket is the ID of the publication ticket that the attempt's intent records as its reservation.
	ticket string
	// recovery is a recovery's authorization, whose validity window must hold when it is published, or nil.
	recovery *recovering
}

// committable reloads a prepared attempt's intent, proposal, candidate snapshot and result, and requires them, the
// validation receipt and the inventory to be exactly what Prepare stored for pp. The intent must bind id.
// The candidate changes the base exactly as cmd authorizes, the receipt covers exactly that change,
// the inventory lies beneath the attempt's output prefixes,
// and the proposal is exactly the one its candidate snapshot and result would propose. It reads the restore root
// snapshots the intent's roots manifest protects and requires each restore of cmd to read its table from one of them
// or the base, as admission required, so no historical snapshot is read under the publication lease. A recovery's
// commitment keeps its authorization, whose validity window publication must recheck.
func (s *Store) committable(ctx context.Context, st status, a *storage.AttemptStatus, pp model.PreparedProposal, cmd model.FrozenCommand, id storedIdentity) (commitment, error) {
	tx, n := st.tx, pp.Attempt
	intent, err := s.ocIdentityIntent(ctx, st, a, id)
	if err != nil {
		return commitment{}, err
	}
	if intent.GetExecutionMode() != storage.ExecutionMode_EXECUTION_MODE_PUBLICATION || intent.ReservationTicketId == nil {
		return commitment{}, corrupt(ctx, "prepared attempt %d of transaction %s has no publication intent", n, tx)
	}
	if intent.GetRegistrationIncarnation() != s.args.Incarnation {
		return commitment{}, lost(ctx, "attempt %d of transaction %s was admitted by another process", n, tx)
	}
	proposal, err := s.ocProposal(ctx, st, a, intent)
	if err != nil {
		return commitment{}, err
	}
	candidate, candidateRef, err := s.candidateOf(ctx, proposal)
	if err != nil {
		return commitment{}, err
	}
	base, baseRef, err := s.baseOf(ctx, intent)
	if err != nil {
		return commitment{}, err
	}
	preimage := proposal.GetPreimage()
	refs := make([]model.ObjectRef, 3)
	for i, r := range []*storage.Ref{preimage.GetResult(), preimage.GetValidation(), proposal.GetInventory()} {
		if refs[i], err = storageRef(ctx, r); err != nil {
			return commitment{}, err
		}
	}
	result, validation, inventory := refs[0], refs[1], refs[2]
	if !sameHandle(pp.Candidate, candidateRef) || !sameHandle(pp.Result, result) || !sameHandle(pp.Validation, validation) ||
		!sameHandle(pp.Inventory, inventory) {
		return commitment{}, errors.ErrInvalidArgument(ctx, fmt.Errorf("proposal handle is not attempt %d of transaction %s's proposal", n, tx))
	}
	state := CatalogState{
		Tables: candidate.GetTables(), CreateGrants: candidate.GetCreateGrants(), Generation: candidate.GetGeneration(),
		GenerationProof: candidate.GetGenerationProof(),
	}
	// Prepare verified these records before storing them, and the preparing process is the one running this check,
	// so a stored record that no longer verifies is corrupt, not the caller's argument.
	recovery, err := s.checkCandidate(ctx, cmd, intent, base, baseRef, state)
	if err == nil {
		err = s.checkValidation(ctx, intent, base, state.Tables, validation)
	}
	if err == nil {
		err = s.checkInventory(ctx, intent, inventory)
	}
	if kindOf(err) == errors.TypeInvalidArgument {
		return commitment{}, corrupt(ctx, "stored proposal of attempt %d of transaction %s does not verify: %w", n, tx, err)
	}
	if err != nil {
		return commitment{}, err
	}
	snapshot := candidateSnapshot(intent, pp.Request, base, baseRef, state, model.SnapshotID{}, time.Time{})
	if _, err := s.sameProposal(ctx, proposal, intent, a.GetExecution(), snapshot, validation, inventory); err != nil {
		if kindOf(err) == errors.TypeAlreadyExists {
			return commitment{}, corrupt(ctx, "proposal of attempt %d of transaction %s is not its candidate's", n, tx)
		}
		return commitment{}, err
	}
	payload := &storage.ResultPayload{}
	if _, err := s.readRefRecord(ctx, "result", result, resultName(tx, n), payload); err != nil {
		return commitment{}, err
	}
	if payload.GetTransactionId() != string(tx) || payload.GetAttemptId() != uint64(n) || payload.GetRequestDigest() != intent.GetRequestDigest() {
		return commitment{}, corrupt(ctx, "result of attempt %d of transaction %s is another attempt's", n, tx)
	}
	roots, rootRefs, err := s.restoreRoots(ctx, intent)
	if err != nil {
		return commitment{}, err
	}
	plan, err := s.intentPlan(ctx, intent, roots)
	if err != nil {
		return commitment{}, err
	}
	sources, err := s.restoreSources(ctx, roots, rootRefs)
	if err != nil {
		return commitment{}, err
	}
	if err := verifiedRestores(ctx, tx, n, cmd, base, sources); err != nil {
		return commitment{}, err
	}
	cl, err := s.resolveTables(ctx, candidate, nil, tablesByID(candidate).take(plan.Sets.Reads, plan.Sets.Writes))
	if err != nil {
		return commitment{}, err
	}
	lease, err := uuid.Parse(preimage.GetPublicationLeaseId())
	if err != nil || lease == uuid.Nil() || lease.String() != preimage.GetPublicationLeaseId() {
		return commitment{}, corrupt(ctx, "proposal of attempt %d of transaction %s has no canonical publication lease ID", n, tx)
	}
	return commitment{
		identity: id,
		tx:       tx, n: n, digest: pp.Request, intent: intent, execution: proto.Clone(a.GetExecution()).(*storage.AttemptExecution),
		capability: proto.Clone(a.GetCapability()).(*storage.PublicationCapability), proposal: proposal, state: state,
		snapshot: candidate.GetID(), plan: plan, names: cl.names, lease: blob.LeaseID(lease),
		ticket: intent.GetReservationTicketId(), recovery: recovery,
	}, nil
}

// verifiedRestores requires each restore of cmd, the command of attempt n of transaction tx, to read its table from base
// or one of the verified sources, as restoreBindings checks. Admission verified the same bindings before storing the
// intent, so a binding that no longer verifies is permanent CorruptMetadata. A done ctx keeps its retryable
// cancellation or deadline, and every failure keeps restoreBindings' error as its cause.
func verifiedRestores(ctx context.Context, tx model.TransactionID, n model.AttemptID, cmd model.FrozenCommand, base model.ImCatalogSnapshot, sources []model.ImCatalogSnapshot) error {
	if err := restoreBindings(ctx, cmd, base, sources); err != nil {
		return codecError(ctx, errors.CatStorage, errors.TypeCorruptMetadata,
			fmt.Errorf("restores of attempt %d of transaction %s do not read verified sources: %w", n, tx, err))
	}
	return nil
}

// intentPlan is the plan an intent admitted: its effective sets bound to their recorded names, definition digests,
// constraint graph and roots, the restore roots of its roots manifest.
func (s *Store) intentPlan(ctx context.Context, intent *storage.IntentRecord, roots []model.SnapshotID) (ExecutionPlan, error) {
	bindings := map[model.TableName]model.TableID{}
	var sets [2][]model.TableID
	for i, ids := range [][]*storage.TableID{intent.GetEffectiveReads(), intent.GetEffectiveWrites()} {
		for _, t := range ids {
			id, err := storedID[model.TableID](ctx, "intent table UUID", t.GetTableUuid())
			if err != nil {
				return ExecutionPlan{}, err
			}
			bindings[model.NewTableName(t.GetTable().GetNamespace(), t.GetTable().GetName())] = id
			sets[i] = append(sets[i], id)
		}
	}
	defs := make(map[model.TableID]model.Digest, len(intent.GetDefinitionDigests()))
	for _, d := range intent.GetDefinitionDigests() {
		id, err := storedID[model.TableID](ctx, "definition digest table UUID", d.GetTableUuid())
		if err != nil {
			return ExecutionPlan{}, err
		}
		digest, err := digestOf(ctx, d.GetSha256())
		if err != nil {
			return ExecutionPlan{}, err
		}
		defs[id] = digest
	}
	graph, err := digestOf(ctx, intent.GetConstraintGraphSha256())
	if err != nil {
		return ExecutionPlan{}, err
	}
	return ExecutionPlan{
		Sets: model.EffectiveSets{
			Reads: immutable.NewSlice(sets[0]), Writes: immutable.NewSlice(sets[1]), Definitions: immutable.NewMap(defs),
		},
		Bindings: immutable.NewMap(bindings), ConstraintGraph: graph, RestoreRoots: immutable.NewSlice(roots),
	}, nil
}

// publish runs Commit's paired section. It reports whether the capability may have been used: from the send of the
// committing status on, a failure leaves the outcome to resolution.
func (sec *section) publish(c commitment, hold laneHold, cmd model.FrozenCommand, credential auth.Credential) (model.TransactionResult, bool, error) {
	s, ctx := sec.s, sec.ctx
	var out model.TransactionResult
	work := attemptWork(c.tx, c.n)
	st, a, err := sec.publishable(c, hold, storage.AttemptPhase_ATTEMPT_PHASE_PREPARED)
	if err != nil {
		return out, a != nil && consumed(a), err
	}
	if err := st.room(ctx, s.headroom); err != nil {
		return out, false, err
	}
	// A recovery whose authorization is no longer in force is refused before its capability is used.
	if err := sec.recovers(c.recovery); err != nil {
		return out, false, err
	}
	now, err := sec.now()
	if err != nil {
		return out, false, err
	}
	a.Phase, a.UpdatedAt = storage.AttemptPhase_ATTEMPT_PHASE_COMMITTING, storedTime(now)
	if err := sec.saveStatus(&st, backed(work)); err != nil {
		return out, true, err
	}
	// The capability's lease ID is acquired once, only after the attempt is durably committing.
	if err := sec.lockPointer(c.lease); err != nil {
		return out, true, err
	}
	if _, _, err := sec.publishable(c, hold, storage.AttemptPhase_ATTEMPT_PHASE_COMMITTING); err != nil {
		return out, true, err
	}
	v, err := s.authenticated(ctx)
	if err != nil {
		return out, true, err
	}
	if sum := sha256.Sum256(v.pointer.data); string(v.view.ETag) != c.intent.GetBaseEtag() || digestText(sum) != c.intent.GetBasePointerSha256() {
		return out, true, lost(ctx, "current catalog pointer is no longer the base of attempt %d of transaction %s", c.n, c.tx)
	}
	if err := s.prove(ctx, credential, cmd.Principal()); err != nil {
		return out, true, err
	}
	check := ExecuteCheck{Principal: cmd.Principal(), Command: cmd, Plan: c.plan, Current: v.view.Snapshot}
	if err := s.args.Dependencies.Access.CheckExecute(ctx, check); err != nil {
		return out, true, err
	}
	publisher := PublisherCheck{
		Stage: StagePublication, Command: cmd, Base: v.view, Current: v.view, Candidate: c.state, Plan: c.plan,
		Incarnation: s.args.Incarnation,
	}
	if err := s.args.Dependencies.Publishers.CheckPublisher(ctx, publisher); err != nil {
		return out, true, err
	}
	if _, err := sec.authority(c, hold); err != nil {
		return out, true, err
	}
	b, err := sec.proof.bounds(s.clock.now())
	if err != nil {
		return out, true, sec.timeError(err)
	}
	if err := c.recovery.within(ctx, b); err != nil {
		return out, true, err
	}
	etag, err := s.replace(ctx, currentName, c.proposal.GetPointerBytes(), blob.ETag(c.intent.GetBaseEtag()), c.lease, backed(work))
	if err != nil {
		return out, true, sec.note(err)
	}
	return sec.acknowledge(c, st, b.Lo, etag)
}

// publishable validates a commit in its section: the registration is live, names the attempt and certainly has not
// expired; the reservation is the attempt's ticket under this process's hold and certainly has not expired; no sweep
// tombstones the candidate closure or the attempt's output; and the attempt is in phase with its execution state and
// capability unchanged. It returns the status read and the attempt in it, which is non-nil whenever it was found.
func (sec *section) publishable(c commitment, hold laneHold, phase storage.AttemptPhase) (status, *storage.AttemptStatus, error) {
	s, ctx := sec.s, sec.ctx
	r, err := sec.authority(c, hold)
	if err != nil {
		return status{}, nil, err
	}
	sets, err := s.tombstoned(ctx, r.record.GetSweeps())
	if err != nil {
		return status{}, nil, err
	}
	if name := buried(sets, c.names, c.intent.GetOutputPrefixes()); name != "" {
		return status{}, nil, corrupt(ctx, "candidate of attempt %d of transaction %s needs %s, which a sweep tombstoned", c.n, c.tx, name)
	}
	st, err := s.status(ctx, c.tx, c.digest, storage.ExecutionMode_EXECUTION_MODE_PUBLICATION)
	if err != nil {
		return status{}, nil, err
	}
	a := st.get(c.n)
	switch {
	case a == nil:
		return status{}, nil, corrupt(ctx, "transaction %s lost its attempt %d", c.tx, c.n)
	case !proto.Equal(a.GetExecution(), c.execution) || !proto.Equal(a.GetCapability(), c.capability):
		return status{}, a, corrupt(ctx, "attempt %d of transaction %s changed its execution state or capability", c.n, c.tx)
	case a.GetPhase() != phase:
		return status{}, a, lost(ctx, "attempt %d of transaction %s is no longer %s", c.n, c.tx, phase)
	}
	return st, a, nil
}

// authority reads the registry and requires the attempt's registration, this process's reservation and the
// transaction's deadline to certainly still be in force. It returns the registry read.
func (sec *section) authority(c commitment, hold laneHold) (registry, error) {
	s, ctx := sec.s, sec.ctx
	r, err := sec.registry()
	if err != nil {
		return registry{}, err
	}
	id, err := storedID[model.RegistrationID](ctx, "intent registration ID", c.intent.GetRegistrationId())
	if err != nil {
		return registry{}, err
	}
	g := r.find(id, s.args.Incarnation)
	if attempt := g.GetAttempt(); g == nil || g.GetState() != storage.RegistrationState_REGISTRATION_STATE_LIVE ||
		attempt.GetTransactionId() != string(c.tx) || attempt.GetAttemptId() != uint64(c.n) || !proto.Equal(attempt.GetIntent(), c.execution.GetIntent()) {
		return registry{}, lost(ctx, "registration %s of attempt %d of transaction %s is not live", id, c.n, c.tx)
	}
	res := r.record.GetReservation()
	if !s.holds(res, hold) || !s.clock.now().Before(hold.lease.expires) {
		return registry{}, lost(ctx, "publication reservation of ticket %s was lost or expired", c.ticket)
	}
	for _, e := range []struct {
		what   string
		expiry time.Time
	}{
		{"registration " + id.String(), g.GetExpiresAt().AsTime()},
		{"reservation of ticket " + c.ticket, res.GetExpiresAt().AsTime()},
		{"deadline of transaction " + string(c.tx), c.intent.GetAbsoluteDeadline().AsTime()},
	} {
		ok, err := sec.usable(e.expiry)
		if err != nil {
			return registry{}, err
		}
		if !ok {
			return registry{}, lost(ctx, "%s may have expired", e.what)
		}
	}
	return r, nil
}

// acknowledge records an acknowledged pointer write as the attempt's committed outcome, then closes its registration
// once its evidence verifies. A failure to record the outcome leaves it to resolution, which finds the publication on
// the current ancestry; a failure to close the registration only leaves it protecting until Release.
func (sec *section) acknowledge(c commitment, st status, sent time.Time, etag blob.ETag) (model.TransactionResult, bool, error) {
	s, ctx := sec.s, sec.ctx
	var out model.TransactionResult
	a := st.get(c.n)
	now, err := sec.now()
	if err != nil {
		return out, true, err
	}
	expires, err := addTime(now, s.args.Retention.ResultPayload)
	if err != nil {
		return out, true, errors.E(ctx, errors.CatInternal, errors.TypeInternal, err)
	}
	preimage := c.proposal.GetPreimage()
	body := preimage.GetSnapshot()
	id := c.snapshot
	sum := sha256.Sum256(c.proposal.GetPointerBytes())
	snapshot := &storage.SnapshotRef{
		SnapshotId: id.String(), Location: s.layout.location(snapshotName(id)), Sha256: c.proposal.GetSnapshotSha256(),
		Sequence: body.GetSequence(),
	}
	st.finish(a, storage.AttemptOutcome_ATTEMPT_OUTCOME_COMMITTED, now)
	a.CommitAck = &storage.CommitAck{
		PublicationLeaseId: preimage.GetPublicationLeaseId(), PointerEtag: string(etag), PointerSha256: digestText(sum),
		Snapshot: snapshot, SentAt: storedTime(sent), ReceivedAt: storedTime(now), ServerTime: storedTime(now),
	}
	a.Result = &storage.AttemptResult{Result: proto.Clone(preimage.GetResult()).(*storage.Ref), ExpiresAt: storedTime(expires.UTC())}
	work := attemptWork(c.tx, c.n)
	if err := sec.saveStatus(&st, backed(work)); err != nil {
		return out, true, err
	}
	sec.settle(work)
	result, err := storageRef(ctx, preimage.GetResult())
	if err != nil {
		return out, true, err
	}
	out.SetCommitted(model.Committed{Snapshot: id, Sequence: body.GetSequence(), Result: result})
	sec.release(st, a, c.identity)
	return out, true, nil
}

// release closes a terminal attempt's registration once proven verifies its evidence against id. A failure is
// logged and leaves the registration open and protecting until Release closes it, and never negates the saved outcome.
func (sec *section) release(st status, a *storage.AttemptStatus, id storedIdentity) {
	if err := sec.closeTerminal(st, a, id); err != nil {
		context.Log(sec.ctx).Warn("catalog: closing a terminal attempt's registration failed", "transaction", string(st.tx),
			"attempt", a.GetAttemptId(), "error", err)
	}
}

// closeTerminal closes terminal attempt a's registration, if still open, once proven verifies its evidence against id.
func (sec *section) closeTerminal(st status, a *storage.AttemptStatus, id storedIdentity) error {
	if err := sec.s.proven(sec.ctx, st, a, id); err != nil {
		return err
	}
	r, err := sec.registry()
	if err != nil {
		return err
	}
	n := model.AttemptID(a.GetAttemptId())
	if g := r.attempt(st.tx, n); g == nil || g.GetState() == storage.RegistrationState_REGISTRATION_STATE_CLOSED {
		return nil
	}
	closeAttempt(r, st.tx, n)
	return sec.saveRegistry(&r, anchor)
}
