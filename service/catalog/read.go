package catalog

import (
	"crypto/sha256"
	"fmt"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
)

// CompleteRead records a durable read's result and completes its attempt.
//
// Outside any section it reloads the identity and the attempt's intent, which must bind the registration, the
// identity and the pinned view as its read-only base, and bounds the result by ResultRows and ResultBytes. While the
// registration certainly has not expired it creates the result's upload intent and then the result at the attempt's
// layout name. In a gate-only section the attempt must still be executing, the registration must still be live and
// certainly unexpired, and no sweep may tombstone the result or a name under the registration's output prefixes; the
// attempt is then saved READ_COMPLETE at its pinned base with the result's expiry, and its registration is closed once
// that evidence verifies.
//
// Completing the same read again returns its verified receipt, also when a racing call completed it and closed its
// registration after this call's phase check. A read that already stored another result is a permanent AlreadyExists
// conflict, and a read that stopped otherwise is lost.
func (s *Store) CompleteRead(ctx context.Context, args CompleteReadArgs) (model.Receipt, error) {
	if err := s.begin(ctx); err != nil {
		return model.Receipt{}, err
	}
	defer s.end()
	var started bool
	return s.finishDurableRead(ctx, args, &started)
}

// CompleteReadForCaller authenticates the command principal, completes the same attempt as [Store.CompleteRead],
// then reauthenticates and checks current read access to every UUID in the verified intent before returning rows.
// The boolean is false on refusal before completion starts or on a local pre-write refusal for a verified
// active attempt. A coordinator that owns a fresh pin and is its sole completer may then release it.
// Otherwise the boolean is true; no error then permits compensation or retry. All failures
// withhold the receipt. The delivery check is an observation, not an ACL lock.
func (s *Store) CompleteReadForCaller(ctx context.Context, args CompleteReadArgs, cred auth.Credential) (model.Receipt, bool, error) {
	var zero model.Receipt
	if err := s.begin(ctx); err != nil {
		return zero, false, err
	}
	defer s.end()
	if err := s.prove(ctx, cred, args.Command.Principal()); err != nil {
		return zero, false, err
	}
	var started bool
	receipt, err := s.finishDurableRead(ctx, args, &started)
	if err != nil {
		return zero, started, err
	}
	if err := s.prove(ctx, cred, receipt.Principal); err != nil {
		return zero, true, err
	}
	v, err := s.authenticated(ctx)
	if err != nil {
		return zero, true, err
	}
	check := ReadCheck{Principal: receipt.Principal, Sources: receipt.ReadTables, Current: v.view.Snapshot}
	if err := s.args.Dependencies.Access.CheckRead(ctx, check); err != nil {
		return zero, true, err
	}
	if err := ctx.Err(); err != nil {
		return zero, true, contextError(ctx, err)
	}
	return receipt, true, nil
}

// finishDurableRead implements ordinary completion under an owned Store operation. An unreadable or disputed
// status is not a safe pre-write refusal; only a verified active attempt may report a local refusal as such.
func (s *Store) finishDurableRead(ctx context.Context, args CompleteReadArgs, started *bool) (model.Receipt, error) {
	*started = true
	var none model.Receipt
	cmd, reg := args.Command, args.Pin.Registration
	invalid := func(format string, a ...any) (model.Receipt, error) {
		return none, errors.ErrInvalidArgument(ctx, fmt.Errorf(format, a...))
	}
	switch {
	case !cmd.Valid() || cmd.Mode() != model.ModeReadOnly || args.Identity.Mode != model.ModeReadOnly:
		return invalid("CompleteRead requires a durable read command and identity")
	case reg.Incarnation != s.args.Incarnation || reg.ID.IsZero():
		return invalid("registration is not one this process holds")
	case reg.Transaction != args.Identity.Transaction || reg.Attempt == 0 || reg.Intent == (model.ObjectRef{}):
		return invalid("registration is not an attempt of the identity's transaction")
	}
	identity, err := s.reload(ctx, args.Identity, cmd)
	if err != nil {
		return none, err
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
		intent.GetExecutionMode() != storage.ExecutionMode_EXECUTION_MODE_READ_ONLY ||
		intent.GetIdentity().GetLocation() != identity.ref.Location || !matchesIntentIdentity(intent, identity.record, identity.ref.Digest[:]):
		return none, corrupt(ctx, "intent of attempt %d of transaction %s does not bind its identity", n, tx)
	case intent.GetRegistrationId() != reg.ID.String() || intent.GetRegistrationIncarnation() != reg.Incarnation:
		return invalid("registration %s is not the one attempt %d of transaction %s was admitted under", reg.ID, n, tx)
	case string(args.Pin.View.ETag) != intent.GetBaseEtag() || args.Pin.View.Snapshot.GetID().String() != intent.GetBase().GetSnapshotId():
		return invalid("pinned view is not the base of attempt %d of transaction %s", n, tx)
	}
	st, err := s.status(ctx, tx, args.Identity.Digest, storage.ExecutionMode_EXECUTION_MODE_READ_ONLY)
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
	execution := proto.Clone(a.GetExecution()).(*storage.AttemptExecution)
	payload, data, err := s.resultPayload(ctx, tx, n, intent.GetRequestDigest(), args.Result)
	if err != nil {
		*started = a.GetPhase() != storage.AttemptPhase_ATTEMPT_PHASE_NEW && a.GetPhase() != storage.AttemptPhase_ATTEMPT_PHASE_EXECUTING
		return none, err
	}
	result := model.ObjectRef{Location: s.layout.location(resultName(tx, n)), Digest: sha256.Sum256(data), Size: int64(len(data))}
	receipt := model.Receipt{Transaction: tx, Attempt: n, Principal: cmd.Principal(), Results: args.Result}
	reads := make([]model.TableID, 0, len(intent.GetEffectiveReads()))
	for _, t := range intent.GetEffectiveReads() {
		id, err := storedID[model.TableID](ctx, "intent table UUID", t.GetTableUuid())
		if err != nil {
			return none, err
		}
		reads = append(reads, id)
	}
	receipt.ReadTables = immutable.NewSlice(reads)

	switch a.GetPhase() {
	case storage.AttemptPhase_ATTEMPT_PHASE_NEW, storage.AttemptPhase_ATTEMPT_PHASE_EXECUTING:
	default:
		if a.GetOutcome() != storage.AttemptOutcome_ATTEMPT_OUTCOME_READ_COMPLETE {
			return none, lost(ctx, "durable read attempt %d of transaction %s is no longer executing", n, tx)
		}
		state, err := s.completed(ctx, st, a, identity, result, payload, func() (serverInterval, error) { return s.observed(ctx) })
		if err != nil {
			return none, err
		}
		receipt.State = state
		return receipt, nil
	}
	if !s.clock.now().Before(reg.ExpiresAt) {
		*started = false
		return none, ended(ctx, reg)
	}
	if err := s.writeResult(ctx, reg, result, data); err != nil {
		return none, err
	}
	state, err := s.completeRead(ctx, reg, args.Identity.Digest, identity, intent, execution, result, payload)
	if err != nil {
		return none, err
	}
	receipt.State = state
	return receipt, nil
}

// completed verifies an already completed read's evidence against id and requires its stored result to be payload.
// bounds supplies the server time that classifies a missing stored result's expiry: a fresh observation outside any
// section, and the section's own proof inside one.
func (s *Store) completed(ctx context.Context, st status, a *storage.AttemptStatus, id storedIdentity, result model.ObjectRef, payload *storage.ResultPayload,
	bounds func() (serverInterval, error)) (model.ExecutionResult, error) {
	tx, n := st.tx, model.AttemptID(a.GetAttemptId())
	state, _, err := s.ocReadProof(ctx, st, a, id)
	if err != nil {
		return model.ExecutionResult{}, err
	}
	if sameStoredRef(a.GetResult().GetResult(), result) {
		return state, nil
	}
	stored := &storage.ResultPayload{}
	ref, err := storageRef(ctx, a.GetResult().GetResult())
	if err != nil {
		return model.ExecutionResult{}, err
	}
	if _, err := s.readRefRecord(ctx, "read result", ref, resultName(tx, n), stored); err != nil {
		// GC deletes a completed read's result once its expiry has certainly passed. Such a missing result cannot be
		// compared, and the completion never stored this different reference, so the call conflicts rather than reports
		// corruption. A result that is present but unreadable is never explained by its expiry.
		if !errors.Is(err, errMissing) {
			return model.ExecutionResult{}, err
		}
		gone, xerr := resultExpired(ctx, a, bounds)
		switch {
		case xerr != nil:
			return model.ExecutionResult{}, xerr
		case gone:
			return model.ExecutionResult{}, conflicting(ctx, "durable read attempt %d of transaction %s completed with another result, which has expired", n, tx)
		}
		return model.ExecutionResult{}, err
	}
	if !proto.Equal(stored, payload) {
		return model.ExecutionResult{}, conflicting(ctx, "durable read attempt %d of transaction %s already stored another result", n, tx)
	}
	return state, nil
}

// resultExpired reports whether attempt a's result has certainly expired by the server time bounds proves, or
// certainly has not. An interval holding the expiry proves neither: another observer may already have proved the
// expiry and collected the result, so that is unavailable.
func resultExpired(ctx context.Context, a *storage.AttemptStatus, bounds func() (serverInterval, error)) (bool, error) {
	expires := a.GetResult().GetExpiresAt()
	if expires == nil {
		return false, nil
	}
	iv, err := bounds()
	if err != nil {
		return false, err
	}
	passed, known := expiryOf(iv, expires.AsTime())
	if !known {
		return false, unavailable(ctx, "result of attempt %d may have expired at %v: the server time is in [%v, %v]",
			a.GetAttemptId(), expires.AsTime(), iv.Lo, iv.Hi)
	}
	return passed, nil
}

// expiryOf classifies expiry by the server time interval iv: it has certainly passed when Lo > expiry and certainly
// has not when Hi < expiry. Otherwise known is false.
func expiryOf(iv serverInterval, expiry time.Time) (passed, known bool) {
	switch {
	case iv.Lo.After(expiry):
		return true, true
	case iv.Hi.Before(expiry):
		return false, true
	}
	return false, false
}

// writeResult creates a read's result upload intent and then its result as the attempt's growth, once the local clock
// shows its registration certainly unexpired. That check holds no gate and does not keep the names protected: a racing
// call may complete the read and close the registration meanwhile, after which GC collects the result once its expiry
// certainly passed, and a write held in flight beyond that could recreate the collected name. The creates never
// replace other bytes, and completeRead verifies the attempt in its section before relying on them.
func (s *Store) writeResult(ctx context.Context, reg model.Registration, result model.ObjectRef, data []byte) error {
	tx, n := reg.Transaction, reg.Attempt
	upload, err := encode(ctx, &storage.UploadIntentRecord{
		FormatVersion: recordFormat, TransactionId: string(tx), AttemptId: uint64(n),
		Object: &storage.Object{
			Location: result.Location, Sha256: digestText(result.Digest), ByteLength: uint64(result.Size),
			Role: storage.ObjectRole_OBJECT_ROLE_RESULT,
		},
	})
	if err != nil {
		return err
	}
	if err := s.refresh(ctx); err != nil {
		return err
	}
	if !s.clock.now().Before(reg.ExpiresAt) {
		return ended(ctx, reg)
	}
	cls := growth(attemptWork(tx, n))
	for _, w := range []struct {
		rel  string
		data []byte
	}{{uploadName(tx, n, result.Location), upload}, {resultName(tx, n), data}} {
		if _, err := s.create(ctx, w.rel, w.data, cls); err != nil {
			if errors.Is(err, errExists) {
				return conflicting(ctx, "durable read attempt %d of transaction %s already holds other bytes at %s", n, tx, s.layout.location(w.rel))
			}
			return err
		}
	}
	return nil
}

// completeRead saves read attempt n complete in a gate-only section, at its intent's base with result, and then closes
// its registration once the completion verifies against id. The attempt must still have the same execution state,
// the registration must still be live and certainly unexpired, and no sweep may tombstone the result or a name under
// its output prefixes. An attempt a racing call completed is verified first, by the section's own server time, so the
// same result succeeds even after that call closed the registration.
func (s *Store) completeRead(ctx context.Context, reg model.Registration, digest model.Digest, id storedIdentity, intent *storage.IntentRecord,
	execution *storage.AttemptExecution, result model.ObjectRef, payload *storage.ResultPayload) (_ model.ExecutionResult, err error) {
	var out model.ExecutionResult
	base, err := storedID[model.SnapshotID](ctx, "intent base snapshot ID", intent.GetBase().GetSnapshotId())
	if err != nil {
		return out, err
	}
	if err := s.preloadTombstones(ctx); err != nil {
		return out, err
	}
	sec, err := s.enter(ctx, false)
	if err != nil {
		return out, err
	}
	defer sec.finish(ctx, &err)
	ctx, tx, n := sec.ctx, reg.Transaction, reg.Attempt
	r, err := sec.registry()
	if err != nil {
		return out, err
	}
	g := r.find(reg.ID, s.args.Incarnation)
	if g != nil && !s.names(g, reg) {
		return out, errors.ErrInvalidArgument(ctx, errors.New("registration handle does not match the registered one"))
	}
	st, err := s.status(ctx, tx, digest, storage.ExecutionMode_EXECUTION_MODE_READ_ONLY)
	if err != nil {
		return out, err
	}
	a := st.get(n)
	switch {
	case a == nil || !proto.Equal(a.GetExecution(), execution):
		return out, corrupt(ctx, "attempt %d of transaction %s is no longer admitted under registration %s", n, tx, reg.ID)
	case a.GetOutcome() == storage.AttemptOutcome_ATTEMPT_OUTCOME_READ_COMPLETE:
		// A racing call completed the read and may have closed its registration since; no fresh observation runs here.
		return s.completed(ctx, st, a, id, result, payload, sec.bounds)
	case a.GetPhase() != storage.AttemptPhase_ATTEMPT_PHASE_NEW && a.GetPhase() != storage.AttemptPhase_ATTEMPT_PHASE_EXECUTING:
		return out, lost(ctx, "durable read attempt %d of transaction %s is no longer executing", n, tx)
	}
	if g == nil || g.GetState() != storage.RegistrationState_REGISTRATION_STATE_LIVE {
		return out, ended(ctx, reg)
	}
	if ok, err := sec.usable(g.GetExpiresAt().AsTime()); err != nil || !ok {
		if err != nil {
			return out, err
		}
		return out, ended(ctx, reg)
	}
	sets, err := s.tombstoned(ctx, r.record.GetSweeps())
	if err != nil {
		return out, err
	}
	names := []string{s.layout.name(resultName(tx, n)), s.layout.name(uploadName(tx, n, result.Location))}
	slices.Sort(names)
	if name := buried(sets, names, g.GetOutputPrefixes()); name != "" {
		return out, corrupt(ctx, "registration %s's protected output %s is tombstoned by a sweep", reg.ID, name)
	}
	now, err := sec.now()
	if err != nil {
		return out, err
	}
	expires, err := addTime(now, s.args.Retention.ResultPayload)
	if err != nil {
		return out, errors.E(ctx, errors.CatInternal, errors.TypeInternal, err)
	}
	st.finish(a, storage.AttemptOutcome_ATTEMPT_OUTCOME_READ_COMPLETE, now)
	a.ReadCompletion = &storage.ReadCompletion{
		RegistrationId: reg.ID.String(), Incarnation: s.args.Incarnation, RootSnapshot: proto.Clone(intent.GetBase()).(*storage.SnapshotRef),
		RegistryRevision: r.record.GetRevision(), CompletedAt: storedTime(now),
	}
	a.Result = &storage.AttemptResult{Result: storedRef(result), ExpiresAt: storedTime(expires.UTC())}
	work := attemptWork(tx, n)
	if err := sec.saveStatus(&st, backed(work)); err != nil {
		return out, err
	}
	sec.settle(work)
	// The persisted reference carries no size, so a retry or Lookup returns this same completion.
	out.SetReadComplete(model.ReadComplete{
		Snapshot: base, Result: model.ObjectRef{Location: result.Location, Digest: result.Digest},
	})
	sec.release(st, a, id)
	return out, nil
}
