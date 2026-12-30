package catalog

import (
	"crypto/sha256"
	"fmt"
	"time"
	"uuid"

	"google.golang.org/protobuf/proto"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// Prepare persists a writer attempt's publication proposal and marks the attempt prepared to publish it.
//
// Outside any section it reloads the identity, the attempt's intent, base snapshot and roots manifest, and requires the
// plan to be the admitted one and the candidate to change the base exactly as the attempt's command authorizes; only a
// RecoverGeneration changes the cluster generation, to the successor its authorization authorizes, while that
// authorization is certainly in force. The validation receipt must cover exactly that change and the inventory must
// list only objects beneath the attempt's table output prefixes; the result is bounded by ResultRows and ResultBytes.
// A fresh proposal then gets a new snapshot ID, commit time and publication lease ID, and its upload intents, result,
// candidate snapshot and proposal record are created in that order while the registration certainly has not expired.
// In a gate-only section the registration must still be live, the reservation held and unexpired, no sweep may
// tombstone the attempt's output, and the attempt must still be executing; it is then saved prepared with its
// publication capability. A ticket that does not present exactly the facts Reserve issued it with, whatever its
// ExpiresAt, is a permanent InvalidArgument before any I/O.
//
// Preparing the same candidate again returns the stored proposal, also one an abandoned earlier Prepare stored while
// this call wrote its own fresh proposal. An attempt that already stored another proposal, result or candidate is a
// permanent AlreadyExists conflict. A failure after the proposal is stored leaves it for a retry; a candidate snapshot
// of a fresh proposal whose record was never stored is an unreferenced orphan.
func (s *Store) Prepare(ctx context.Context, args PreparedArgs) (model.PreparedProposal, error) {
	if err := s.begin(ctx); err != nil {
		return model.PreparedProposal{}, err
	}
	defer s.end()
	return s.prepare(ctx, args)
}

// prepare is Prepare once the store is open.
func (s *Store) prepare(ctx context.Context, args PreparedArgs) (model.PreparedProposal, error) {
	var none model.PreparedProposal
	cmd, reg, t := args.Command, args.Pin.Registration, args.Reservation
	invalid := func(format string, a ...any) (model.PreparedProposal, error) {
		return none, errors.ErrInvalidArgument(ctx, fmt.Errorf(format, a...))
	}
	switch {
	case !cmd.Valid() || cmd.Mode() != model.ModePublication || args.Identity.Mode != model.ModePublication:
		return invalid("Prepare requires a publication command and identity")
	case reg.Incarnation != s.args.Incarnation || reg.ID.IsZero():
		return invalid("registration is not one this process holds")
	case reg.Transaction != args.Identity.Transaction || reg.Attempt == 0 || reg.Intent == (model.ObjectRef{}):
		return invalid("registration is not an attempt of the identity's transaction")
	case t.Transaction != reg.Transaction || t.Attempt != reg.Attempt:
		return invalid("publication ticket is not for the registration's attempt")
	}
	identity, err := s.reload(ctx, args.Identity, cmd)
	if err != nil {
		return none, err
	}
	hold, err := s.hold(ctx, t)
	if err != nil {
		return none, err
	}
	if !sameRef(t.Identity, identity.ref) {
		return invalid("publication ticket is for another transaction")
	}
	if !s.clock.now().Before(reg.ExpiresAt) {
		return none, ended(ctx, reg)
	}

	tx, n := reg.Transaction, reg.Attempt
	if reg.Intent.Location != s.layout.location(intentName(tx, n)) {
		return invalid("registration does not name the intent of attempt %d of transaction %s", n, tx)
	}
	intent := &storage.IntentRecord{}
	if _, err := s.readRefRecord(ctx, "intent", reg.Intent, intentName(tx, n), intent); err != nil {
		return none, err
	}
	switch {
	case intent.GetTransactionId() != string(tx) || intent.GetAttemptId() != uint64(n) ||
		intent.GetExecutionMode() != storage.ExecutionMode_EXECUTION_MODE_PUBLICATION ||
		intent.GetRequestDigest() != identity.record.GetRequestDigest() || !sameStoredRef(intent.GetIdentity(), identity.ref):
		return none, corrupt(ctx, "intent of attempt %d of transaction %s does not bind its identity", n, tx)
	case intent.GetRegistrationId() != reg.ID.String() || intent.GetRegistrationIncarnation() != reg.Incarnation:
		return invalid("registration %s is not the one attempt %d of transaction %s was admitted under", reg.ID, n, tx)
	case intent.GetReservationTicketId() != t.ID:
		return invalid("publication ticket %s is not the reservation of attempt %d of transaction %s", t.ID, n, tx)
	case string(args.Pin.View.ETag) != intent.GetBaseEtag() || args.Pin.View.Snapshot.GetID().String() != intent.GetBase().GetSnapshotId():
		return invalid("pinned view is not the base of attempt %d of transaction %s", n, tx)
	}
	base, baseRef, err := s.baseOf(ctx, intent)
	if err != nil {
		return none, err
	}
	if err := s.admittedPlan(ctx, intent, args.Plan, base); err != nil {
		return none, err
	}
	st, err := s.status(ctx, tx, args.Identity.Digest, storage.ExecutionMode_EXECUTION_MODE_PUBLICATION)
	if err != nil {
		return none, err
	}
	a := st.get(n)
	switch {
	case a == nil:
		return none, corrupt(ctx, "transaction %s has an intent but no attempt %d", tx, n)
	case !sameStoredRef(a.GetExecution().GetIntent(), reg.Intent) || a.GetExecution().GetRegistrationId() != reg.ID.String() ||
		a.GetExecution().GetBaseEtag() != intent.GetBaseEtag():
		return none, corrupt(ctx, "attempt %d of transaction %s is not admitted under registration %s", n, tx, reg.ID)
	}
	prepared := a.GetPhase() == storage.AttemptPhase_ATTEMPT_PHASE_PREPARED
	if !prepared && a.GetPhase() != storage.AttemptPhase_ATTEMPT_PHASE_NEW && a.GetPhase() != storage.AttemptPhase_ATTEMPT_PHASE_EXECUTING {
		return none, lost(ctx, "attempt %d of transaction %s is no longer executing", n, tx)
	}
	execution := proto.Clone(a.GetExecution()).(*storage.AttemptExecution)

	recovery, err := s.checkCandidate(ctx, cmd, intent, base, baseRef, args.Candidate)
	if err != nil {
		return none, err
	}
	if err := s.recoverable(ctx, recovery); err != nil {
		return none, err
	}
	if err := s.checkValidation(ctx, intent, base, args.Candidate.Tables, args.Validation); err != nil {
		return none, err
	}
	if err := s.checkInventory(ctx, intent, args.Inventory); err != nil {
		return none, err
	}
	payload, resultData, err := s.resultPayload(ctx, tx, n, intent.GetRequestDigest(), args.Result)
	if err != nil {
		return none, err
	}
	snapshot := candidateSnapshot(intent, args.Identity.Digest, base, baseRef, args.Candidate, model.SnapshotID{}, time.Time{})

	record, proposalRef, err := s.storedProposal(ctx, tx, n, a, prepared)
	if err != nil {
		return none, err
	}
	var p proposed
	var result model.ObjectRef
	if record != nil {
		if p, result, err = s.reuseProposal(ctx, record, intent, execution, snapshot, args, payload); err != nil {
			return none, err
		}
	} else {
		iv, err := s.observed(ctx)
		if err != nil {
			return none, err
		}
		snapshot.ID, snapshot.CommittedAt = model.SnapshotID(uuid.New()), iv.Hi.UTC()
		result = model.ObjectRef{Location: s.layout.location(resultName(tx, n)), Digest: sha256.Sum256(resultData), Size: int64(len(resultData))}
		if p, err = s.propose(ctx, intent, execution, snapshot, result, args.Validation, args.Inventory); err != nil {
			return none, err
		}
		proposalRef, err = s.writeProposal(ctx, reg, p, result, resultData)
		if errors.Is(err, errExists) {
			// An earlier Prepare's proposal write applied after this call found none: that proposal decides.
			if record, proposalRef, err = s.storedProposal(ctx, tx, n, a, false); err == nil && record == nil {
				err = corrupt(ctx, "proposal of attempt %d of transaction %s vanished", n, tx)
			}
			if err == nil {
				p, result, err = s.reuseProposal(ctx, record, intent, execution, snapshot, args, payload)
			}
		}
		if err != nil {
			return none, err
		}
	}
	capability := &storage.PublicationCapability{
		Proposal: storedRef(proposalRef), ProposalDigest: p.record.GetProposalDigest(),
		PublicationLeaseId: p.record.GetPreimage().GetPublicationLeaseId(),
	}
	if prepared {
		if !proto.Equal(a.GetCapability(), capability) {
			return none, corrupt(ctx, "capability of prepared attempt %d of transaction %s is not its proposal's", n, tx)
		}
	} else if err := s.markPrepared(ctx, reg, hold, args.Identity.Digest, execution, capability); err != nil {
		return none, err
	}

	digest, err := digestOf(ctx, p.record.GetProposalDigest())
	if err != nil {
		return none, err
	}
	pointer, err := pointerOf(ctx, p.pointer)
	if err != nil {
		return none, err
	}
	return model.PreparedProposal{
		Transaction: tx, Attempt: n, Request: args.Identity.Digest, Proposal: digest, Candidate: p.candidate,
		Inventory: args.Inventory, Validation: args.Validation, Result: result, Pointer: pointer,
	}, nil
}

// storedProposal returns the proposal attempt a already stored, with its reference: a prepared attempt's capability
// names it, and an executing attempt's may be at its layout name after an earlier Prepare stopped before the gate.
// It returns nil when an executing attempt has none.
func (s *Store) storedProposal(ctx context.Context, tx model.TransactionID, n model.AttemptID, a *storage.AttemptStatus,
	prepared bool) (*storage.ProposalRecord, model.ObjectRef, error) {
	record := &storage.ProposalRecord{}
	if prepared {
		ref, err := storageRef(ctx, a.GetCapability().GetProposal())
		if err != nil {
			return nil, model.ObjectRef{}, err
		}
		obj, err := s.readRefRecord(ctx, "proposal", ref, proposalName(tx, n), record)
		if err != nil {
			return nil, model.ObjectRef{}, err
		}
		return record, obj.ref, nil
	}
	obj, err := s.readRecord(ctx, proposalName(tx, n), record)
	switch {
	case err == nil:
		return record, obj.ref, nil
	case kindOf(err) == errors.TypeNotFound:
		return nil, model.ObjectRef{}, nil
	}
	return nil, model.ObjectRef{}, err
}

// reuseProposal requires a stored proposal to be exactly the one args would prepare, with its stored result holding
// exactly payload and its candidate snapshot exactly its preimage's, and returns it with its result's reference.
func (s *Store) reuseProposal(ctx context.Context, record *storage.ProposalRecord, intent *storage.IntentRecord, execution *storage.AttemptExecution,
	snapshot model.CatalogSnapshot, args PreparedArgs, payload *storage.ResultPayload) (proposed, model.ObjectRef, error) {
	tx, n := model.TransactionID(intent.GetTransactionId()), model.AttemptID(intent.GetAttemptId())
	ref, err := s.sameProposal(ctx, record, intent, execution, snapshot, args.Validation, args.Inventory)
	if err != nil {
		return proposed{}, model.ObjectRef{}, err
	}
	stored := &storage.ResultPayload{}
	obj, err := s.readRefRecord(ctx, "result", ref, resultName(tx, n), stored)
	if err != nil {
		return proposed{}, model.ObjectRef{}, err
	}
	if !proto.Equal(stored, payload) {
		return proposed{}, model.ObjectRef{}, conflicting(ctx, "attempt %d of transaction %s already stored another result", n, tx)
	}
	_, candidate, err := s.candidateOf(ctx, record)
	if err != nil {
		return proposed{}, model.ObjectRef{}, err
	}
	current := &storage.CurrentRecord{}
	if err := decodeRecord(ctx, record.GetPointerBytes(), current); err != nil {
		return proposed{}, model.ObjectRef{}, codecError(ctx, errors.CatStorage, errors.TypeCorruptMetadata, fmt.Errorf("proposal pointer: %w", err))
	}
	return proposed{record: record, candidate: candidate, pointer: current}, obj.ref, nil
}

// writeProposal creates a fresh proposal's objects as the attempt's growth: the result's upload intent and the
// result, the candidate snapshot's upload intent and the snapshot, and last the proposal record, so a stored proposal
// implies all of them. Other bytes at an earlier name are a permanent AlreadyExists conflict; another proposal record
// fails with errExists, for Prepare to compare. The writes start once the local clock shows the registration certainly
// unexpired; that check holds no gate and does not keep a write held in flight from applying after the registration
// ended and a sweep collected its output. The creates never replace other bytes, and markPrepared verifies the
// registration, its tombstones and the attempt in its section before the proposal is used.
func (s *Store) writeProposal(ctx context.Context, reg model.Registration, p proposed, result model.ObjectRef, resultData []byte) (model.ObjectRef, error) {
	tx, n := reg.Transaction, reg.Attempt
	intents := make([][]byte, 0, 2)
	for _, o := range []*storage.Object{
		{Location: result.Location, Sha256: digestText(result.Digest), ByteLength: uint64(result.Size), Role: storage.ObjectRole_OBJECT_ROLE_RESULT},
		{Location: p.candidate.Location, Sha256: digestText(p.candidate.Digest), ByteLength: uint64(p.candidate.Size),
			Role: storage.ObjectRole_OBJECT_ROLE_CATALOG_SNAPSHOT},
	} {
		data, err := encode(ctx, &storage.UploadIntentRecord{FormatVersion: recordFormat, TransactionId: string(tx), AttemptId: uint64(n), Object: o})
		if err != nil {
			return model.ObjectRef{}, err
		}
		intents = append(intents, data)
	}
	if err := s.refresh(ctx); err != nil {
		return model.ObjectRef{}, err
	}
	if !s.clock.now().Before(reg.ExpiresAt) {
		return model.ObjectRef{}, ended(ctx, reg)
	}
	cls := growth(attemptWork(tx, n))
	var ref model.ObjectRef
	for _, w := range []struct {
		rel  string
		data []byte
	}{
		{uploadName(tx, n, result.Location), intents[0]},
		{resultName(tx, n), resultData},
		{uploadName(tx, n, p.candidate.Location), intents[1]},
		{snapshotName(p.id), p.snapshot},
		{proposalName(tx, n), p.data},
	} {
		var err error
		if ref, err = s.create(ctx, w.rel, w.data, cls); err != nil {
			if errors.Is(err, errExists) && w.rel != proposalName(tx, n) {
				return model.ObjectRef{}, conflicting(ctx, "attempt %d of transaction %s already holds other bytes at %s", n, tx, s.layout.location(w.rel))
			}
			return model.ObjectRef{}, err
		}
	}
	return ref, nil
}

// markPrepared saves attempt n prepared with its capability in a gate-only section. The registration must still be
// live and certainly unexpired, the reservation hold's issued ticket held by this process and certainly unexpired, no
// sweep may tombstone a name under the registration's output prefixes, and the attempt must still be executing with
// the same execution state and leave room for its terminal entry. An attempt already prepared with the same capability
// succeeds.
func (s *Store) markPrepared(ctx context.Context, reg model.Registration, hold laneHold, digest model.Digest,
	execution *storage.AttemptExecution, capability *storage.PublicationCapability) (err error) {
	if err := s.preloadTombstones(ctx); err != nil {
		return err
	}
	sec, err := s.enter(ctx, false)
	if err != nil {
		return err
	}
	defer sec.finish(ctx, &err)
	ctx, tx, n := sec.ctx, reg.Transaction, reg.Attempt
	r, err := sec.registry()
	if err != nil {
		return err
	}
	g := r.find(reg.ID, s.args.Incarnation)
	if g != nil && !s.names(g, reg) {
		return errors.ErrInvalidArgument(ctx, errors.New("registration handle does not match the registered one"))
	}
	if g == nil || g.GetState() != storage.RegistrationState_REGISTRATION_STATE_LIVE {
		return ended(ctx, reg)
	}
	if ok, err := sec.usable(g.GetExpiresAt().AsTime()); err != nil || !ok {
		if err != nil {
			return err
		}
		return ended(ctx, reg)
	}
	res := r.record.GetReservation()
	if !s.holds(res, hold) || !s.clock.now().Before(hold.lease.expires) {
		return lost(ctx, "publication reservation of ticket %s was lost or expired", hold.issued.ID)
	}
	if ok, err := sec.usable(res.GetExpiresAt().AsTime()); err != nil || !ok {
		if err != nil {
			return err
		}
		return lost(ctx, "publication reservation of ticket %s may have expired", hold.issued.ID)
	}
	sets, err := s.tombstoned(ctx, r.record.GetSweeps())
	if err != nil {
		return err
	}
	if name := buried(sets, nil, g.GetOutputPrefixes()); name != "" {
		return corrupt(ctx, "registration %s's protected output %s is tombstoned by a sweep", reg.ID, name)
	}
	st, err := s.status(ctx, tx, digest, storage.ExecutionMode_EXECUTION_MODE_PUBLICATION)
	if err != nil {
		return err
	}
	a := st.get(n)
	switch {
	case a == nil || !proto.Equal(a.GetExecution(), execution):
		return corrupt(ctx, "attempt %d of transaction %s is no longer admitted under registration %s", n, tx, reg.ID)
	case a.GetPhase() == storage.AttemptPhase_ATTEMPT_PHASE_PREPARED && proto.Equal(a.GetCapability(), capability):
		return nil
	case a.GetPhase() == storage.AttemptPhase_ATTEMPT_PHASE_PREPARED:
		return conflicting(ctx, "attempt %d of transaction %s is already prepared with another proposal", n, tx)
	case a.GetPhase() != storage.AttemptPhase_ATTEMPT_PHASE_NEW && a.GetPhase() != storage.AttemptPhase_ATTEMPT_PHASE_EXECUTING:
		return lost(ctx, "attempt %d of transaction %s is no longer executing", n, tx)
	}
	if err := st.room(ctx, s.headroom); err != nil {
		return err
	}
	now, err := sec.now()
	if err != nil {
		return err
	}
	a.Phase, a.MayPublish, a.Capability, a.UpdatedAt = storage.AttemptPhase_ATTEMPT_PHASE_PREPARED, true, capability, storedTime(now)
	return sec.saveStatus(&st, backed(attemptWork(tx, n)))
}
