package catalog

import (
	"fmt"
	"math"
	"time"
	"unicode/utf8"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
)

// OwnershipArgs requests a same-generation owner reassignment published on exactly one catalog snapshot.
type OwnershipArgs struct {
	// Principal is the stable control principal whose idempotency key names the reassignment.
	Principal model.Principal
	// Credential is the principal's fresh credential. It is never stored or logged.
	Credential auth.Credential
	// Key is the idempotency key. The caller binds it to exactly this generation, basis and set of owners: the
	// transaction's identity binds only the reassigned table UUIDs.
	Key string
	// Deadline is the requested and admitted deadline of a new identity. An existing identity keeps its own.
	Deadline time.Time
	// Generation is the cluster generation of the basis and of every new owner.
	Generation model.GenerationID
	// Basis is the authenticated snapshot the reassignment is published on, and BasisRecord the reference to its
	// record, holding at least its Location and Digest.
	Basis       model.SnapshotID
	BasisRecord model.ObjectRef
	// Owners maps each reassigned table to its complete next owner.
	Owners immutable.Map[model.TableID, model.Owner]
}

// validate checks a's representation before any durable effect. It neither authenticates the credential nor authorizes
// the principal.
func (a OwnershipArgs) validate(ctx context.Context) error {
	switch {
	case a.Principal.Validate(ctx) != nil:
		return errors.New("an owner reassignment requires a well-formed principal")
	case a.Key == "":
		return errors.New("an owner reassignment requires its idempotency key")
	case a.Deadline.IsZero() || timestamppb.New(a.Deadline).CheckValid() != nil:
		return errors.New("deadline is not a valid protobuf timestamp")
	case a.Generation.IsZero():
		return errors.New("generation is the nil UUID")
	case a.Basis.IsZero():
		return errors.New("basis snapshot is the nil UUID")
	case a.BasisRecord.Location == "":
		return errors.New("basis record reference requires its location")
	case a.Owners.Len() == 0:
		return errors.New("an owner reassignment names no table")
	}
	for id, o := range a.Owners.All() {
		switch {
		case id.IsZero():
			return errors.New("an owner reassignment names the nil table UUID")
		case o.Node == "" || !utf8.ValidString(string(o.Node)) || !canonicalUUID(o.Incarnation) || o.ReplicaID == 0 ||
			o.Endpoint == "" || !utf8.ValidString(o.Endpoint):
			return fmt.Errorf("the next owner of table %s requires its UTF-8 node and endpoint, canonical incarnation and replica", id)
		case o.Generation != a.Generation:
			return fmt.Errorf("the next owner of table %s is in generation %s, not %s", id, o.Generation, a.Generation)
		case o.Epoch == 0:
			return fmt.Errorf("the next owner of table %s is at epoch zero, which follows no epoch", id)
		}
	}
	return nil
}

// PublishOwnership publishes, at most once, the ReassignOwners transaction that gives each table in args.Owners
// exactly its next owner on exactly the basis snapshot, and returns its verified receipt.
//
// The transaction is the internal command of args.Principal and args.Key that names the reassigned tables. A new
// identity's requested and admitted deadline is args.Deadline; an existing identity keeps its own, so a later call
// rebuilds the same command rather than resetting it. Two first calls racing to create the identity with different
// deadlines are different requests to Identify: the loser fails with its permanent IdempotencyMismatch, which is no
// outcome of the transaction, and a later call reuses the winner's stored deadline. The transaction has at most one
// attempt, allocated under the publication lane and lifetime gate, so a call that finds an attempt, or loses the race
// to allocate it, only looks its outcome up and never fences, prepares or commits it again.
//
// The one attempt is admitted only while the authenticated current catalog is exactly the basis: a basis that is no
// longer current fails it, and nothing is ever rebased. Its candidate is the basis with only the listed tables' owners
// replaced, each by a different process at exactly the next epoch in the basis's generation; every table, ACL, grant,
// constraint, index and the generation are kept. The attempt records its plan, control-mode validation receipt and
// empty inventory as its own control growth, then is prepared and committed through Prepare and Commit, with their
// access and publisher checks, and the commit is sent once. The reservation is then released, which resolves an
// attempt the step left nonterminal with the step's error. The release has its own cleanupTimeout budget even after
// ctx ends; a release that budget ends while ctx is live fails with retryable TemporaryUnavailable, not a deadline of
// the caller.
//
// The call is one Store operation: a Close that begins while it runs refuses later operations, but never the call's
// own Identify, Reserve, Prepare, Commit or Lookup.
//
// When Identify or Reserve reports the admitted deadline passed while ctx lives, the error is not taken as proof: the
// stored status is read, and an allocated attempt is only looked up. An identity without an attempt whose admitted
// deadline the server time proves passed has its one admission consumed, under the lifetime gate, as a permanent
// DeadlineExceeded admission failure, so no delayed admission can follow; its receipt is Uncommitted. Nothing is
// retried.
//
// A receipt is returned only without an error, and is Pending while its attempt is unresolved. Any error, including
// one releasing the reservation, returns no receipt; an attempt it consumed is resolved by a later call's Lookup.
func (s *Store) PublishOwnership(ctx context.Context, args OwnershipArgs) (model.Receipt, error) {
	if err := s.begin(ctx); err != nil {
		return model.Receipt{}, err
	}
	defer s.end()

	if err := args.validate(ctx); err != nil {
		return model.Receipt{}, errors.ErrInvalidArgument(ctx, err)
	}
	if err := s.prove(ctx, args.Credential, args.Principal); err != nil {
		return model.Receipt{}, err
	}
	tx, err := s.transactionID(ctx, args.Principal, args.Key)
	if err != nil {
		return model.Receipt{}, err
	}
	requested, admitted := args.Deadline.UTC(), args.Deadline.UTC()
	stored, err := s.identity(ctx, tx)
	found := err == nil
	switch {
	case found:
		requested, admitted = stored.record.GetRequestedDeadline().AsTime(), stored.record.GetAdmittedDeadline().AsTime()
	case kindOf(err) != errors.TypeNotFound:
		return model.Receipt{}, err
	}
	cmd, err := ownershipCommand(ctx, args, requested)
	if err != nil {
		return model.Receipt{}, err
	}
	lookup := LookupArgs{Credential: args.Credential, ExpectedCaller: args.Principal, Key: args.Key, OutcomeOnly: true}

	id, err := s.identify(ctx, IdentityArgs{Command: cmd, Credential: args.Credential, Deadline: admitted})
	switch {
	case err == nil && id.Attempt != 0:
		return s.lookupCommand(ctx, lookup, &ocResolution{command: cmd})
	case err == nil:
	case found && kindOf(err) == errors.TypeDeadlineExceeded && ctx.Err() == nil:
		if err := s.retire(ctx, cmd, stored); err != nil {
			return model.Receipt{}, err
		}
		return s.lookupCommand(ctx, lookup, &ocResolution{command: cmd})
	default:
		return model.Receipt{}, err
	}
	ticket, err := s.reserveLane(ctx, ReserveArgs{Identity: id, Command: cmd, Credential: args.Credential, Deadline: id.Deadline})
	switch {
	case err == nil:
	case kindOf(err) == errors.TypeAlreadyExists:
		return s.lookupCommand(ctx, lookup, &ocResolution{command: cmd})
	case kindOf(err) == errors.TypeDeadlineExceeded && ctx.Err() == nil:
		// The error proves nothing: retire reads the durable status and proves the admitted deadline passed itself.
		if stored, err = s.identity(ctx, tx); err != nil {
			return model.Receipt{}, err
		}
		if err := s.retire(ctx, cmd, stored); err != nil {
			return model.Receipt{}, err
		}
		return s.lookupCommand(ctx, lookup, &ocResolution{command: cmd})
	default:
		return model.Receipt{}, err
	}

	err = s.reassign(ctx, args, id, cmd, ticket)
	cleanup, cancel := context.WithTimeoutCause(context.WithoutCancel(ctx), cleanupTimeout, errCleanupSpent)
	if rerr := cleanupEnd(ctx, cleanup, s.releaseReservation(cleanup, ticket, err)); rerr != nil {
		err = errors.Join(err, fmt.Errorf("releasing the reservation of attempt %d of transaction %s: %w", ticket.Attempt, tx, rerr))
	}
	cancel()
	if err != nil {
		return model.Receipt{}, err
	}
	return s.lookupCommand(ctx, lookup, &ocResolution{command: cmd})
}

// ownershipCommand is the internal ReassignOwners command of args's tables, requested until deadline.
func ownershipCommand(ctx context.Context, args OwnershipArgs, deadline time.Time) (model.FrozenCommand, error) {
	ids := make([]model.TableID, 0, args.Owners.Len())
	for id := range args.Owners.All() {
		ids = append(ids, id)
	}
	r, err := model.NewReassignOwners(ctx, ids)
	if err != nil {
		return model.FrozenCommand{}, err
	}
	var c model.Command
	c.SetReassignOwners(r)
	return model.FreezeInternal(ctx, model.InternalArgs{Principal: args.Principal, Key: args.Key, Deadline: deadline, Command: c})
}

// exactly requires the authenticated current catalog v to be the exact base e.
func exactly(ctx context.Context, v verified, e exactBase) error {
	ptr, gen := v.view.Pointer, v.view.Snapshot.GetGeneration()
	if ptr.SnapshotID != e.snapshot || !sameRef(ptr.Snapshot, e.record) || gen != e.generation {
		return errors.E(ctx, errors.CatConflict, errors.TypePreconditionFailed, errors.Join(fmt.Errorf(
			"the current catalog, snapshot %s at %s in generation %s, is not the exact base snapshot %s at %s in generation %s",
			ptr.SnapshotID, ptr.Snapshot.Location, gen, e.snapshot, e.record.Location, e.generation), errors.ErrPermanent))
	}
	return nil
}

// reassign runs an owner reassignment's reserved attempt: it pins the exact basis, records the attempt's evidence,
// prepares the candidate and sends its one commit. The caller releases the reservation.
func (s *Store) reassign(ctx context.Context, args OwnershipArgs, id Identity, cmd model.FrozenCommand, t model.PublicationTicket) error {
	base := exactBase{snapshot: args.Basis, record: args.BasisRecord, generation: args.Generation}
	v, err := s.current(ctx)
	if err != nil {
		return err
	}
	if err := exactly(ctx, v, base); err != nil {
		return err
	}
	states, err := statesOf(ctx, v.view.Snapshot.GetTables())
	if err != nil {
		return codecError(ctx, errors.CatStorage, errors.TypeCorruptMetadata, fmt.Errorf("basis snapshot %s: %w", args.Basis, err))
	}
	plan := ExecutionPlan{ConstraintGraph: states.graph}
	pinned, err := s.pinExact(ctx, PinArgs{
		Kind: PinWriter, Deadline: t.Deadline, Credential: args.Credential, Identity: &id, Command: cmd, Plan: &plan, Reservation: &t,
	}, base)
	if err != nil {
		return err
	}
	cand, err := ownershipCandidate(ctx, pinned.View.Snapshot, args)
	if err != nil {
		return err
	}
	validation, inventory, err := s.evidence(ctx, pinned, cand)
	if err != nil {
		return err
	}
	pp, err := s.prepare(ctx, PreparedArgs{
		Identity: id, Command: cmd, Pin: pinned, Reservation: t, Plan: plan, Candidate: cand, Inventory: inventory, Validation: validation,
	})
	if err != nil {
		return err
	}
	_, err = s.commit(ctx, CommitArgs{Proposal: pp, Command: cmd, Credential: args.Credential})
	return err
}

// ownershipCandidate is base with each table in args.Owners owned by its next owner, which must be a different
// process in base's generation at exactly the table's next epoch. Every other field of the catalog and its tables is
// kept.
func ownershipCandidate(ctx context.Context, base model.ImCatalogSnapshot, args OwnershipArgs) (CatalogState, error) {
	byID := tablesByID(base)
	tables := make(map[model.TableName]model.ImTable, base.GetTables().Len())
	for name, t := range base.GetTables().All() {
		tables[name] = t
	}
	gen := base.GetGeneration()
	for id, next := range args.Owners.All() {
		t, ok := byID[id]
		if !ok {
			return CatalogState{}, candidateInvalid(ctx, "owner reassignment names table %s, which its basis does not have", id)
		}
		was := t.GetOwner()
		switch {
		case next.Generation != gen || was.Generation != gen:
			return CatalogState{}, candidateInvalid(ctx, "table %s is not reassigned within generation %s", id, gen)
		case was.Epoch == math.MaxUint64 || next.Epoch != was.Epoch+1:
			return CatalogState{}, candidateInvalid(ctx, "table %s's next owner is not at the epoch after %d", id, was.Epoch)
		case next.Node == was.Node && next.Incarnation == was.Incarnation && next.ReplicaID == was.ReplicaID && next.Endpoint == was.Endpoint:
			return CatalogState{}, candidateInvalid(ctx, "table %s's next owner is its current process", id)
		}
		m := t.Mutable()
		m.Owner = next
		tables[t.GetName()] = m.Immutable()
	}
	return CatalogState{
		Tables: immutable.NewMap(tables), CreateGrants: base.GetCreateGrants(), Generation: gen, GenerationProof: base.GetGenerationProof(),
	}, nil
}

// evidence records the validation receipt and the empty output inventory of the owner reassignment pinned
// on its basis with cand. Reassigning owners changes no table state or constraint graph, so the receipt is a control
// receipt of the unchanged table states: no data is read or validated. Each record is created as the attempt's growth
// while the registration is certainly unexpired, as RecordUpload creates an upload intent.
func (s *Store) evidence(ctx context.Context, pinned Pinned, cand CatalogState) (validation, inventory model.ObjectRef, err error) {
	var none model.ObjectRef
	reg := pinned.Registration
	tx, n := reg.Transaction, reg.Attempt
	intent := &storage.IntentRecord{}
	if _, err := s.readRefRecord(ctx, "intent", reg.Intent, intentName(tx, n), intent); err != nil {
		return none, none, err
	}
	if intent.GetTransactionId() != string(tx) || intent.GetAttemptId() != uint64(n) || intent.GetRegistrationId() != reg.ID.String() {
		return none, none, corrupt(ctx, "intent of attempt %d of transaction %s does not bind registration %s", n, tx, reg.ID)
	}
	before, err := statesOf(ctx, pinned.View.Snapshot.GetTables())
	if err != nil {
		return none, none, codecError(ctx, errors.CatStorage, errors.TypeCorruptMetadata, fmt.Errorf("basis snapshot: %w", err))
	}
	after, err := statesOf(ctx, cand.Tables)
	if err != nil {
		return none, none, codecError(ctx, errors.CatRequest, errors.TypeInvalidArgument, fmt.Errorf("candidate: %w", err))
	}
	if before.state != after.state || before.graph != after.graph {
		return none, none, errors.E(ctx, errors.CatInternal, errors.TypeInternal,
			errors.New("an owner reassignment changed a table state or the constraint graph"))
	}
	validationData, err := encode(ctx, &storage.ValidationRecord{
		FormatVersion: recordFormat, ValidatorVersion: 1, State: storage.ValidationState_VALIDATION_STATE_VALID,
		Mode: storage.ValidationMode_VALIDATION_MODE_CONTROL, TransactionId: string(tx), AttemptId: uint64(n),
		RequestDigest: intent.GetRequestDigest(), Base: intent.GetBase(), BaseTableStateSha256: digestText(before.state),
		FinalTableStateSha256: digestText(after.state), ConstraintGraphSha256: intent.GetConstraintGraphSha256(),
		EffectiveReads: intent.GetEffectiveReads(), EffectiveWrites: intent.GetEffectiveWrites(), ValidatedAt: storedTime(s.clock.now().UTC()),
	})
	if err != nil {
		return none, none, err
	}
	inventoryData, err := encode(ctx, &storage.InventoryRecord{FormatVersion: recordFormat, TransactionId: string(tx), AttemptId: uint64(n)})
	if err != nil {
		return none, none, err
	}
	if err := s.refresh(ctx); err != nil {
		return none, none, err
	}
	cls := growth(attemptWork(tx, n))
	for _, w := range []struct {
		rel  string
		data []byte
		ref  *model.ObjectRef
	}{{validationName(tx, n), validationData, &validation}, {inventoryName(tx, n), inventoryData, &inventory}} {
		if !s.clock.now().Before(reg.ExpiresAt) {
			return none, none, ended(ctx, reg)
		}
		if *w.ref, err = s.create(ctx, w.rel, w.data, cls); err != nil {
			return none, none, err
		}
	}
	return validation, inventory, nil
}

// retire consumes the first admission of the owner reassignment cmd, whose stored identity has no attempt and whose
// admitted deadline has certainly passed, so that no delayed admission can follow. It first reads the identity's
// status: an attempt already allocated is left to its own resolution, with no control growth or gate. Otherwise it
// observes the scope's control bytes afresh and creates a missing initial status, then under the lifetime gate reads
// the status again and records the identity's one attempt as a permanent DeadlineExceeded admission failure. The read
// before the gate only routes; the gated read decides. A deadline the server time does not prove passed is a retryable
// unavailability.
func (s *Store) retire(ctx context.Context, cmd model.FrozenCommand, stored storedIdentity) (err error) {
	digest, err := requestDigest(ctx, cmd)
	if err != nil {
		return err
	}
	tx := model.TransactionID(stored.record.GetTransactionId())
	if _, err := s.reload(ctx, Identity{Transaction: tx, Digest: digest, Record: stored.ref}, cmd); err != nil {
		return err
	}
	mode := storage.ExecutionMode_EXECUTION_MODE_PUBLICATION
	// The gated read checks the record's identity; Lookup checks the record of an attempt this read finds.
	record := &storage.StatusRecord{}
	_, err = s.readRecord(ctx, statusName(tx), record)
	switch {
	case err == nil && len(record.GetAttempts()) > 0:
		return nil
	case err != nil && kindOf(err) != errors.TypeNotFound:
		return err
	}
	missing := err != nil
	if err := s.refresh(ctx); err != nil {
		return err
	}
	if missing {
		initial, err := initialStatus(ctx, tx, digest, mode)
		if err != nil {
			return err
		}
		if _, err := s.create(ctx, statusName(tx), initial, beginning(identityWork(tx), 0)); err != nil && !errors.Is(err, errExists) {
			return err
		}
	}

	sec, err := s.enter(ctx, false)
	if err != nil {
		return err
	}
	defer sec.finish(ctx, &err)
	st, err := s.status(sec.ctx, tx, digest, mode)
	if err != nil {
		return err
	}
	if st.latest() != nil {
		return nil
	}
	deadline := stored.record.GetAdmittedDeadline().AsTime()
	switch gone, err := sec.expired(deadline); {
	case err != nil:
		return err
	case !gone:
		return unavailable(ctx, "admitted deadline %s of transaction %s has not certainly passed", deadline, tx)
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
	a := st.get(n)
	st.finish(a, storage.AttemptOutcome_ATTEMPT_OUTCOME_ADMISSION_FAILED, now)
	a.Reason = reason(errors.E(ctx, errors.CatRequest, errors.TypeDeadlineExceeded, errors.Join(
		fmt.Errorf("owner reassignment %s was not admitted before its deadline", tx), errors.ErrPermanent)))
	work := attemptWork(tx, n)
	if err := sec.saveStatus(&st, beginning(work, attemptBudget)); err != nil {
		return err
	}
	sec.settle(work)
	return nil
}
