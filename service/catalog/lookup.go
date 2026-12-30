package catalog

import (
	"fmt"
	"unicode/utf8"

	"google.golang.org/protobuf/proto"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// Lookup returns the durable outcome of a transaction by its idempotency key. Credential is authenticated fresh; the
// proven principal looks up its own keys, or another Principal's when it may administer that principal by current
// policy. A nonzero ExpectedCaller must match fresh authentication before any storage or administrative check.
// A malformed authenticated caller, an invalid explicit target, or a key exceeding the record payload ceiling
// is refused before reading an administrative grant.
// Lookup never starts or admits execution and never resets a deadline, so it stays usable after the
// execution deadline; an unknown key is NotFound, which does not prove a delayed admission cannot still arrive.
//
// A publication's receipt holds its verified outcome, or Pending while it is unresolved; a durable read's holds its
// verified read completion, or Pending until it is terminal, and a failed read returns its recorded failure. With
// OutcomeOnly the receipt is all that is asked for. Otherwise the stored result rows are asked for too, which v1
// cannot authorize because it does not record their source's authorization: until that result has certainly expired,
// the verified receipt is returned with a permanent UnsupportedOperation error, and rows are never returned. Any other
// error returns no receipt.
func (s *Store) Lookup(ctx context.Context, args LookupArgs) (model.Receipt, error) {
	if err := s.begin(ctx); err != nil {
		return model.Receipt{}, err
	}
	defer s.end()
	return s.lookupCommand(ctx, args, &ocResolution{})
}

// Replay looks up an already recorded command after fresh authentication as its owner. Before reading status or
// resolving publication, it requires the durable identity to match the command's kind, mode, requested deadline
// and semantic digest. Only an observed missing identity returns false and nil; it does not rule out a delayed
// admission. The boolean otherwise reports whether the identity was read, not whether the command matched or
// succeeded. No identity or attempt is created and no operation runs.
// As with [Store.Lookup], a verified receipt can accompany an error when retained rows cannot be replayed.
func (s *Store) Replay(ctx context.Context, credential auth.Credential, cmd model.FrozenCommand) (model.Receipt, bool, error) {
	if err := s.begin(ctx); err != nil {
		return model.Receipt{}, false, err
	}
	defer s.end()
	if !cmd.Valid() {
		return model.Receipt{}, false, errors.ErrInvalidArgument(ctx, errors.New("replay requires a frozen command"))
	}
	o := &ocResolution{command: cmd}
	got, err := s.lookupCommand(ctx, LookupArgs{Credential: credential, ExpectedCaller: cmd.Principal(), Key: cmd.Key()}, o)
	if o.missing && kindOf(err) == errors.TypeNotFound {
		return model.Receipt{}, false, nil
	}
	return got, o.identity.record != nil, err
}

// checkLookupKey checks the record payload ceiling before scanning key text. The complete identity preimage
// must still pass the record codec's aggregate bounds before its digest can be used.
func checkLookupKey(ctx context.Context, key string) error {
	if len(key) > maxPayload {
		return errors.ErrInvalidArgument(ctx, errors.New("idempotency key exceeds the record payload ceiling"))
	}
	if key == "" || !utf8.ValidString(key) {
		return errors.ErrInvalidArgument(ctx, errors.New("idempotency key is not nonempty valid UTF-8"))
	}
	return nil
}

// lookupCommand binds an optional frozen command to the same identity read used by resolution.
func (s *Store) lookupCommand(ctx context.Context, args LookupArgs, o *ocResolution) (model.Receipt, error) {
	access := s.args.Dependencies.Access
	caller, err := access.Authenticate(ctx, args.Credential)
	if err != nil {
		return model.Receipt{}, err
	}
	if err := caller.Validate(ctx); err != nil {
		return model.Receipt{}, errors.ErrUnauthorized(ctx, errors.New("credential proves no valid principal"))
	}
	if args.ExpectedCaller != (model.Principal{}) && caller != args.ExpectedCaller {
		return model.Receipt{}, errors.ErrUnauthorized(ctx, errors.New("lookup credential does not prove the expected caller"))
	}
	if err := checkLookupKey(ctx, args.Key); err != nil {
		return model.Receipt{}, err
	}
	target := args.Principal
	if target == (model.Principal{}) {
		target = caller
	}
	if target != caller {
		if err := target.Validate(ctx); err != nil {
			return model.Receipt{}, err
		}
		// The policy needs only the authenticated current snapshot, not an optional history capture.
		v, err := s.authenticated(ctx)
		if err != nil {
			return model.Receipt{}, err
		}
		if err := access.CheckAdminister(ctx, AdministerCheck{Principal: caller, Target: target, Current: v.view.Snapshot}); err != nil {
			return model.Receipt{}, err
		}
	}
	tx, err := s.transactionID(ctx, target, args.Key)
	if err != nil {
		return model.Receipt{}, err
	}

	o.s, o.tx, o.lookup, o.principal, o.key = s, tx, true, target, args.Key
	if err := o.run(ctx); err != nil {
		return model.Receipt{}, err
	}
	receipt := model.Receipt{Transaction: tx, Principal: target}
	if o.a != nil {
		receipt.Attempt = model.AttemptID(o.a.GetAttemptId())
	}
	switch {
	case o.known:
		receipt.State.SetPublicationComplete(model.PublicationComplete{Outcome: o.result})
	case o.a == nil || !terminal(o.a):
		if ctx.Err() != nil {
			return model.Receipt{}, contextError(ctx, ctx.Err())
		}
		receipt.State.SetPending(model.Pending{})
		return receipt, nil
	default:
		// A terminal durable read.
		state, err := s.ocRead(ctx, o.st, o.a, o.identity)
		if err != nil {
			return model.Receipt{}, err
		}
		receipt.State = state
	}
	// An outcome found on the ancestry before its terminal status is saved has a result but no expiry yet, and a
	// negative outcome or failed read has no result.
	rows := o.a.GetResult().GetResult() != nil || o.known && !terminal(o.a)
	if terminal(o.a) {
		receipt.Expired = o.expired(ctx)
	}
	if args.OutcomeOnly || !rows || receipt.Expired {
		return receipt, nil
	}
	// Rows of an unexpired result cannot be authorized from frozen v1 records, so the verified receipt is returned with
	// a permanent UnsupportedOperation error, never with empty rows.
	return receipt, unsupported(ctx, "replaying the stored result rows of transaction %s is unsupported: v1 records no authorization of their sources", tx)
}

// expired reports that the attempt's result payload has certainly expired by the server time the status read proves.
// An uncertain time is not expired.
func (o *ocResolution) expired(ctx context.Context) bool {
	expires := o.a.GetResult().GetExpiresAt()
	if expires == nil {
		return false
	}
	proof, err := o.s.timeProof(ctx, o.timing)
	if err != nil {
		return false
	}
	gone, err := proof.expired(o.s.clock.now(), expires.AsTime())
	return err == nil && gone
}

// ocRead returns a terminal durable read's verified state: its read completion bound to its intent, registration and
// the exact base snapshot its intent pinned, or the failure its read stop records. Any intent must bind id.
func (s *Store) ocRead(ctx context.Context, st status, a *storage.AttemptStatus, id storedIdentity) (model.ExecutionResult, error) {
	out, failure, err := s.ocReadProof(ctx, st, a, id)
	if err != nil {
		return out, err
	}
	return out, failure
}

// ocReadProof verifies terminal durable read a's retained evidence against id. It returns the verified state, or
// the failure a verified failed read or admission records; err is set only when the evidence itself is missing,
// mismatched or unreadable, so a stored failure of any classification is never mistaken for corrupt evidence.
func (s *chainVerifier) ocReadProof(ctx context.Context, st status, a *storage.AttemptStatus, id storedIdentity) (out model.ExecutionResult, failure error, err error) {
	tx, n := st.tx, model.AttemptID(a.GetAttemptId())
	if a.GetOutcome() == storage.AttemptOutcome_ATTEMPT_OUTCOME_ADMISSION_FAILED {
		failure, err = ocReason(ctx, tx, n, a)
		return out, failure, err
	}
	intent, err := s.ocIdentityIntent(ctx, st, a, id)
	if err != nil {
		return out, nil, err
	}
	return s.readIntentProof(ctx, st, a, intent)
}

// readIntentProof checks a terminal read's completion or stop against its already verified execution intent.
func (s *chainVerifier) readIntentProof(ctx context.Context, st status, a *storage.AttemptStatus, intent *storage.IntentRecord) (out model.ExecutionResult, failure error, err error) {
	tx, n := st.tx, model.AttemptID(a.GetAttemptId())
	switch a.GetOutcome() {
	case storage.AttemptOutcome_ATTEMPT_OUTCOME_READ_FAILED:
		if stop := a.GetReadStop(); stop.GetRegistrationId() != intent.GetRegistrationId() ||
			stop.GetIncarnation() != intent.GetRegistrationIncarnation() {
			return out, nil, corrupt(ctx, "read stop of attempt %d of transaction %s is not its registration's", n, tx)
		}
		failure, err = ocReason(ctx, tx, n, a)
		return out, failure, err
	case storage.AttemptOutcome_ATTEMPT_OUTCOME_READ_COMPLETE:
	default:
		return out, nil, corrupt(ctx, "terminal read attempt %d of transaction %s has outcome %v", n, tx, a.GetOutcome())
	}
	rc := a.GetReadCompletion()
	if rc.GetRegistrationId() != intent.GetRegistrationId() || rc.GetIncarnation() != intent.GetRegistrationIncarnation() {
		return out, nil, corrupt(ctx, "read completion of attempt %d of transaction %s is not its registration's", n, tx)
	}
	result, err := storageRef(ctx, a.GetResult().GetResult())
	if err != nil {
		return out, nil, err
	}
	if rel, err := s.resolveRef(ctx, "read result", result); err != nil || rel != resultName(tx, n) {
		return out, nil, corrupt(ctx, "read result of attempt %d of transaction %s is not at its layout name", n, tx)
	}
	// A read completes at exactly the base its intent pinned; another snapshot, even an ancestor, is not its root.
	root := rc.GetRootSnapshot()
	if !proto.Equal(root, intent.GetBase()) {
		return out, nil, corrupt(ctx, "read root snapshot %s of attempt %d of transaction %s is not its pinned base",
			root.GetSnapshotId(), n, tx)
	}
	id, err := storedID[model.SnapshotID](ctx, "read root snapshot ID", root.GetSnapshotId())
	if err != nil {
		return out, nil, err
	}
	ref, err := snapshotRefOf(ctx, root)
	if err != nil {
		return out, nil, err
	}
	snapshot, err := s.readSnapshot(ctx, "read root snapshot", id, ref)
	if err != nil {
		return out, nil, err
	}
	if snapshot.GetSequence() != root.GetSequence() {
		return out, nil, corrupt(ctx, "read root snapshot %s of attempt %d of transaction %s is not at its recorded sequence", id, n, tx)
	}
	out.SetReadComplete(model.ReadComplete{Snapshot: id, Result: result})
	return out, nil, nil
}

// ocReason returns the failure a terminal attempt's typed reason records, restored whole: its classification,
// permanence, constraint ID and redirect. proof is a permanent CorruptMetadata when there is no reason or it is not a
// service error that restores exactly; the failure itself, whatever its classification, is not a proof failure.
func ocReason(ctx context.Context, tx model.TransactionID, n model.AttemptID, a *storage.AttemptStatus) (failure error, proof error) {
	r := a.GetReason()
	if r == nil {
		return nil, corrupt(ctx, "failed attempt %d of transaction %s has no reason", n, tx)
	}
	failure = errors.FromDetail(ctx, r, fmt.Errorf("attempt %d of transaction %s failed", n, tx))
	if !proto.Equal(errors.Details(failure), r) {
		return nil, corrupt(ctx, "failed attempt %d of transaction %s records a reason that is not a service error", n, tx)
	}
	return failure, nil
}
