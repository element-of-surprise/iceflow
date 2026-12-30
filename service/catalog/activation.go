package catalog

import (
	"fmt"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
)

// ActivationArgs names the activation of a generation that [Store.CheckActivation] and [Store.CheckActivationMembers]
// observe: the generation, the content-addressed record that proves it and the snapshot that first activated it.
type ActivationArgs struct {
	// Generation is the expected current cluster generation.
	Generation model.GenerationID
	// Proof is the reference to the generation's record, holding at least its canonical [model.ObjectRef.Location]
	// and its [model.ObjectRef.Digest]. Its [model.ObjectRef.Size] is not compared.
	Proof model.ObjectRef
	// Snapshot is the snapshot that activated the generation: the genesis snapshot of a genesis generation, or the
	// ownership-only snapshot that published a recovery generation.
	Snapshot model.SnapshotID
}

// validate checks a's representation before any I/O. The activation observation of [Store.CheckActivation] and
// [Store.CheckActivationMembers] also requires the canonical location of the [ActivationArgs.Proof], which depends on
// the Store's layout.
func (a ActivationArgs) validate() error {
	switch {
	case a.Generation.IsZero():
		return errors.New("generation is the nil UUID")
	case a.Snapshot.IsZero():
		return errors.New("activation snapshot ID is the nil UUID")
	}
	return nil
}

// BootstrapMember is one voter of the bootstrap member set that a generation's record binds and its signed
// authorization covers through the record's member-set digest, as [Store.CheckActivationMembers] observes it. Each
// field is exactly the record's: no endpoint is normalized, and no state, epoch or table ownership is added. It is a
// value that shares nothing with the record.
//
// It describes a voter the generation was authorized to start with, not a current, live or reachable member, and a
// voter need own no table.
type BootstrapMember struct {
	// Node is the voter's node ID.
	Node model.NodeID
	// Incarnation is the UUID of the voter's process incarnation, in the record's text form.
	Incarnation string
	// ReplicaID is the voter's positive Raft replica ID, unique within the set.
	ReplicaID uint64
	// Endpoint is the voter's service endpoint.
	Endpoint string
	// RaftEndpoint is the voter's Raft transport endpoint.
	RaftEndpoint string
	// Weight is the voter's positive placement weight; it does not change Raft voting power.
	Weight uint32
}

// CheckActivation observes, with fresh reads and without any durable effect, that the authenticated current catalog
// is still in exactly the generation args names, whose record its [ActivationArgs.Proof] references and which its
// [ActivationArgs.Snapshot] activated, that the snapshot's tables are still exactly the current tables with exactly
// their owners, and that the generation's signed authorization is valid at the end of the call. It returns that
// activation snapshot, not the current one. [Store.CheckActivationMembers] makes the same observation and returns the
// generation's bootstrap voters instead.
//
// The current pointer and its snapshot are authenticated as [Store.Current] authenticates them, without recording the
// head in the history frontiers. Later commits of the generation that change only data, ACLs or namespace grants keep
// the activation; a table created, dropped or replaced since the activation, or one whose complete owner, including
// node, incarnation, replica, endpoint, generation and epoch, differs from its owner in the activation snapshot, fails
// the call. The generation's record and authorization are then read and verified afresh, with a fresh signature check,
// whatever the Store has cached. The current pointer is authenticated a second time and must be unchanged, and last,
// after every read, the server time calibrated from the authorization's read must certainly lie strictly within the
// authorization's validity window.
//
// Malformed args, including a proof not at its generation's canonical location, fail with InvalidArgument before any
// I/O. A current catalog in another generation or under another record, a snapshot that is not the activation, changed
// tables or owners and a validity window that does not certainly hold fail with permanent PreconditionFailed. A
// pointer that moves between the two authentications fails with a retryable TemporaryUnavailable error logged at
// warning level; the call never retries, reads the pointer again or rebases after detecting that move. Uncertain
// server time is TemporaryUnavailable. A calibrated server time that cannot be bounded at that last check, such as
// one whose sample went stale, fails with a retryable error logged at warning level, while a read timing that cannot
// be calibrated keeps its calibration error's log level. Missing or invalid referenced evidence is CorruptMetadata. A
// signature verifier's TemporaryUnavailable, Canceled or DeadlineExceeded error is returned as it is, and any other
// verifier refusal is CorruptMetadata. Other read failures and context failures keep their classification. Any error
// returns the zero snapshot.
//
// The call is one Store operation that takes no lane, gate or lease and writes nothing. Its result is an observation
// only: it neither authorizes a process, forms or joins a quorum nor permits a write. The generation, its ownership and
// its authorization can change or end as soon as it returns, and every publication remains fenced by its own lease and
// ETag.
func (s *Store) CheckActivation(ctx context.Context, args ActivationArgs) (model.ImCatalogSnapshot, error) {
	o, err := s.observeActivation(ctx, args)
	if err != nil {
		return model.ImCatalogSnapshot{}, err
	}
	return o.snapshot, nil
}

// CheckActivationMembers makes exactly the observation of args that [Store.CheckActivation] makes, with the same reads,
// checks, errors and Store operation, and returns, instead of the activation snapshot, every voter of the bootstrap
// member set that the generation's record binds, as that observation's fresh read of the record verified it. A
// successful call returns the complete, nonempty set: the voters of a genesis generation that has no tables, and
// voters that own no table, are included, each with every field exactly as signed. The order of the voters is not
// significant. Any error returns the empty collection. The result belongs to the call alone: the Store neither caches
// it nor shares it with another call.
//
// The voters and the activation come from one observation, not from a check followed by another read: the record they
// are projected from is the one whose authorization's validity window that observation requires to certainly hold at
// its end, under a current pointer that did not move.
//
// The result is an authenticated input to a cluster authority check, not that check. It is the generation's signed
// bootstrap voter set, not its current membership: it shows neither that a voter is live, reachable or a member of any
// Raft group, nor that any quorum exists or continues the generation, nor that any process possesses a voter's
// incarnation or is its incumbent. It is no instruction to start, join or reconstruct a group, including the same
// generation after its state was lost, no credential to present elsewhere and no write permit, and replaying it
// cannot authorize a later membership change. The expectations in args remain the caller's: the call checks them
// afresh and never replaces them with newer identities it observes.
func (s *Store) CheckActivationMembers(ctx context.Context, args ActivationArgs) (immutable.Slice[BootstrapMember], error) {
	o, err := s.observeActivation(ctx, args)
	if err != nil {
		return immutable.Slice[BootstrapMember]{}, err
	}
	return o.members, nil
}

// observation is one complete activation observation by [Store.observeActivation]: the activation snapshot and the
// bootstrap voters of the generation's freshly verified record, which no other observation or cache shares.
type observation struct {
	// snapshot is the snapshot that activated the generation.
	snapshot model.ImCatalogSnapshot
	// members are the voters of the record that the observation's fresh read verified.
	members immutable.Slice[BootstrapMember]
}

// observeActivation makes, as one Store operation, the activation observation of args that [Store.CheckActivation]
// documents, and returns its activation snapshot together with the bootstrap voters of the generation record that it
// read and verified afresh. Any error returns the zero observation.
func (s *Store) observeActivation(ctx context.Context, args ActivationArgs) (observation, error) {
	if err := s.begin(ctx); err != nil {
		return observation{}, err
	}
	defer s.end()

	if err := args.validate(); err != nil {
		return observation{}, errors.ErrInvalidArgument(ctx, err)
	}
	if want := s.layout.location(generationName(args.Generation, digestText(args.Proof.Digest))); args.Proof.Location != want {
		return observation{}, errors.ErrInvalidArgument(ctx, fmt.Errorf("generation proof %q is not at %q", args.Proof.Location, want))
	}

	v, err := s.authenticated(ctx)
	if err != nil {
		return observation{}, err
	}
	h := v.head
	switch {
	case h.generation != args.Generation || !sameRef(h.proof, args.Proof):
		return observation{}, inactive(ctx, "the current catalog is in generation %s under record %s, not generation %s under record %s",
			h.generation, h.proof.Location, args.Generation, args.Proof.Location)
	case h.activation.id != args.Snapshot:
		return observation{}, inactive(ctx, "generation %s was activated by snapshot %s, not %s", args.Generation, h.activation.id, args.Snapshot)
	}
	activation, err := s.activation(ctx, v)
	if err != nil {
		return observation{}, err
	}
	if err := sameOwners(ctx, &activation, &v.view.Snapshot); err != nil {
		return observation{}, err
	}
	f, err := s.loadGeneration(ctx, args.Generation, args.Proof)
	if err != nil {
		return observation{}, err
	}
	again, err := s.authenticated(ctx)
	if err != nil {
		return observation{}, err
	}
	if again.view.ETag != v.view.ETag || again.head != h {
		return observation{}, errors.E(ctx, errors.CatConflict, errors.TypeTemporaryUnavailable,
			fmt.Errorf("the current catalog moved from snapshot %s while generation %s's activation was checked", h.id, args.Generation),
			errors.WithLogLevel(errors.LevelWarn))
	}
	if err := s.authorized(ctx, f); err != nil {
		return observation{}, err
	}
	if err := ctx.Err(); err != nil {
		return observation{}, contextError(ctx, err)
	}
	return observation{snapshot: activation, members: f.members}, nil
}

// inactive is the permanent PreconditionFailed error of an activation that [Store.CheckActivation] cannot observe.
func inactive(ctx context.Context, format string, args ...any) error {
	return errors.E(ctx, errors.CatCatalog, errors.TypePreconditionFailed, errors.Join(fmt.Errorf(format, args...), errors.ErrPermanent))
}

// activation returns the snapshot that activated v's generation, which v's authenticated head references: v's own
// snapshot when it is the activation, or else that snapshot read and verified against its hash-linked reference.
func (s *Store) activation(ctx context.Context, v verified) (model.ImCatalogSnapshot, error) {
	a := v.head.activation
	if a.id == v.head.id && a.sha256 == digestText(v.head.digest) {
		return v.view.Snapshot, nil
	}
	ref, err := refOf(ctx, a.location, a.sha256)
	if err != nil {
		return model.ImCatalogSnapshot{}, err
	}
	snapshot, err := s.readSnapshot(ctx, "activation snapshot", a.id, ref)
	if err != nil {
		return model.ImCatalogSnapshot{}, err
	}
	if snapshot.GetSequence() != a.sequence || snapshot.GetGeneration() != v.head.generation ||
		!sameRef(snapshot.GetGenerationProof(), v.head.proof) {
		return model.ImCatalogSnapshot{}, corrupt(ctx, "activation snapshot %s is not generation %s's activation at sequence %d",
			a.id, v.head.generation, a.sequence)
	}
	return snapshot, nil
}

// sameOwners requires current to have exactly activation's tables, by table ID, each with exactly its owner in
// activation.
func sameOwners(ctx context.Context, activation, current *model.ImCatalogSnapshot) error {
	if activation.GetTables().Len() != current.GetTables().Len() {
		return inactive(ctx, "snapshot %s has %d tables, but activation snapshot %s had %d",
			current.GetID(), current.GetTables().Len(), activation.GetID(), activation.GetTables().Len())
	}
	owners := make(map[model.TableID]model.Owner, activation.GetTables().Len())
	for _, t := range activation.GetTables().All() {
		owners[t.GetID()] = t.GetOwner()
	}
	// Decoded snapshots have unique table IDs, so equal counts and these lookups make the sets equal.
	for _, t := range current.GetTables().All() {
		if o, ok := owners[t.GetID()]; !ok || o != t.GetOwner() {
			return inactive(ctx, "table %s of snapshot %s is not in activation snapshot %s with the same owner",
				t.GetID(), current.GetID(), activation.GetID())
		}
	}
	return nil
}

// authorized requires the server time, calibrated from f's authorization read and advanced to now, to lie certainly
// and strictly within the authorization's validity window. It returns a calibration error of [Store.timeProof] as it
// is. Bounds that [serverProof.bounds] cannot compute at now, such as those of a stale sample, fail with a new
// retryable TemporaryUnavailable error logged at [errors.LevelWarn], and a window that does not certainly hold fails
// with permanent PreconditionFailed.
func (s *Store) authorized(ctx context.Context, f freshGeneration) error {
	proof, err := s.timeProof(ctx, f.timing)
	if err != nil {
		return err
	}
	b, err := proof.bounds(s.clock.now())
	if err != nil {
		return errors.E(ctx, errors.CatResource, errors.TypeTemporaryUnavailable,
			fmt.Errorf("catalog server time is uncertain: %w", err),
			errors.WithLogLevel(errors.LevelWarn))
	}
	if b.Lo.After(f.body.GetNotBefore().AsTime()) && b.Hi.Before(f.body.GetExpiresAt().AsTime()) {
		return nil
	}
	return inactive(ctx, "now is not certainly within generation %s's authorization %s's validity window",
		f.record.id, f.body.GetAuthorizationId())
}
