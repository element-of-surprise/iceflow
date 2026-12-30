package cluster

import (
	"fmt"

	"github.com/element-of-surprise/iceflow/proto/raft"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/required"
	"github.com/element-of-surprise/iceflow/service/model"
)

// activationCatalog is the part of the authenticated [catalog.Store] that an [activator] calls.
type activationCatalog interface {
	// CheckActivation observes, with fresh reads and without any durable effect, that the authenticated current
	// catalog is still in exactly the activation args names, and returns that activation snapshot, as
	// [catalog.Store.CheckActivation] documents. Its result is an observation, not an authorization.
	CheckActivation(ctx context.Context, args catalog.ActivationArgs) (model.ImCatalogSnapshot, error)
}

var _ activationCatalog = (*catalog.Store)(nil)

// activatorArgs are the required expected activation and dependencies of an [activator], which [newActivator] checks
// with [activatorArgs.validate]. None is optional and none has a default.
type activatorArgs struct {
	// Expected is the activation the activator replicates: the generation, the reference to its record and the snapshot
	// that activated it. Every check asks for exactly it. Its [model.ObjectRef.Digest] is compared even when all zero,
	// and its [model.ObjectRef.Size] is not part of the identity.
	Expected catalog.ActivationArgs
	// Catalog checks the expected activation. That it is the authenticated catalog of the cluster is the composing
	// caller's precondition: [activationCatalog.CheckActivation] takes no credential.
	Catalog activationCatalog
	// Raft reads and proposes to the ownership shard of [catalog.ActivationArgs.Generation] of
	// [activatorArgs.Expected].
	Raft *raftClient
}

// validate checks args before use: an [activatorArgs.Expected] with a non-nil generation and activation snapshot and a
// generation record with a location, an [activatorArgs.Catalog], and an [activatorArgs.Raft] client of the expected
// generation with a host and positive shard. It reads nothing: whether the record is canonical and the activation current
// remain [activationCatalog.CheckActivation]'s to observe.
func (a activatorArgs) validate() error {
	switch {
	case a.Expected.Generation.IsZero():
		return errors.New("activation generation is the nil UUID")
	case a.Expected.Snapshot.IsZero():
		return errors.New("activation snapshot ID is the nil UUID")
	case a.Expected.Proof.Location == "":
		return errors.New("activation generation record has no location")
	case required.Missing(a.Catalog):
		return errors.New("activation has no catalog")
	}
	if err := a.Raft.validate(); err != nil {
		return err
	}
	if a.Raft.generation != a.Expected.Generation {
		return fmt.Errorf("activation raft client routes generation %s, not %s", a.Raft.generation, a.Expected.Generation)
	}
	return nil
}

// activator replicates a generation's initial table ownership into the generation's ownership shard from the catalog's
// own evidence: [activator.step] proposes one ActivateGeneration
// [github.com/element-of-surprise/iceflow/proto/raft.Command] of the snapshot that a fresh
// [activationCatalog.CheckActivation] returned for the expected activation, rather than of a snapshot its caller
// supplies, and checks the activation afresh again after the Raft operation.
//
// It establishes only the catalog provenance of the activation: that the catalog was, at each check, still in the
// expected generation under the expected record, activated by the expected snapshot with unchanged tables and owners
// and under a valid authorization. It does not establish the quorum, membership or process authority that
// [machine]'s provenance contract also requires. Its caller must already have established that the shard is the
// exact, authorized, live quorum of the expected generation and that this process is its incumbent member; a shard
// route, a generation UUID, a static member list, a successful Raft request and a successful check establish none of
// that, and none justifies rebuilding a lost quorum. The activator receives no member list; forms, joins, restarts or
// configures no group; makes no [catalog.PublisherChecker] check, at [catalog.StageActivation] or any other stage;
// publishes nothing to the catalog or Blob; and admits or enables no write. Only tests construct an activator: no
// [Manager], recovery, membership or production runtime calls it.
//
// An activator holds only its immutable expected activation and dependencies, keeps no per-call state, active flag,
// cache or evidence between calls, and starts no goroutine, timer or resource, so it needs no closing and may be used
// concurrently. Each step makes at most two catalog checks, one shard read and one proposal, which it never retries,
// coalesces or answers from an earlier result.
type activator struct {
	expected catalog.ActivationArgs
	catalog  activationCatalog
	raft     *raftClient
}

// newActivator returns an [activator] of args. An args that [activatorArgs.validate] refuses is a permanent
// InvalidArgument error. It reads nothing, makes no request and starts nothing. It does not retain ctx, and it
// acquires and owns no resource: the activator keeps references to the caller's [activatorArgs.Catalog] and
// [activatorArgs.Raft] client, whose lifetimes, including those of the Store and NodeHost behind them, stay the
// caller's.
func newActivator(ctx context.Context, args activatorArgs) (*activator, error) {
	if err := args.validate(); err != nil {
		return nil, errors.ErrInvalidArgument(ctx, err)
	}
	return &activator{expected: args.Expected, catalog: args.Catalog, raft: args.Raft}, nil
}

// step observes the expected activation in the catalog, makes the shard's initial ownership that activation's if its
// read finds the shard inactive, and observes the activation in the catalog again. ctx must have a deadline and not be
// done, as [preflight] requires, before any call; step supplies no default timeout. Its steps are:
//
//  1. One [activationCatalog.CheckActivation] of the expected activation, whose snapshot is projected by [evidenceOf]
//     and must be exactly the expected generation, activation snapshot ID and generation record
//     [model.ObjectRef.Location] and [model.ObjectRef.Digest]; a returned activation is never adopted in place of the
//     expected one.
//  2. One [raftClient.read] of the shard. On its detached machine, [machine.activateEvidence] of the first check's
//     evidence must succeed: an inactive shard of the generation accepts it, and an active shard must hold exactly that
//     initial activation, with no proposal activated since. An active shard whose anchor, owners or activated proposal
//     differ is refused and never rolled back. The real adapter is neither changed nor looked up locally.
//  3. Only if the read was inactive, one [raftClient.propose] of the version-one ActivateGeneration
//     [github.com/element-of-surprise/iceflow/proto/raft.Command] of the first check's evidence. A read that already
//     found the exact activation leads to no proposal, so that state's pending proposal and revisions stay as they
//     are; a duplicate activation applied by a racing caller after an inactive read makes the proposal a no-op in the
//     adapter.
//  4. A second [activationCatalog.CheckActivation] of the same expected activation, after the acknowledged proposal or
//     the exact active read, whose evidence must be the first check's: the same snapshot identity, chain link,
//     sequence, generation record and every table's complete owner. It is never rebased onto a later snapshot.
//
// The catalog's and the shard's errors, including their context failures, are returned as they are, classified as
// [catalog.Store.CheckActivation], [raftClient.read] and [raftClient.propose] classify them. A returned activation
// that is not the expected one, or a second check whose evidence differs from the first's, is a permanent
// Conflict/PreconditionFailed error. A successful catalog or shard read received under cancellation is discarded.
// Cancellation observed after an acknowledged proposal prevents the second catalog request; it does not undo activation.
//
// Any error ends the step at once, without a retry, an undo or a further request. An error after the proposal was
// made, including a proposal error, a failed or different second check and a ctx done at the end, never shows that
// the activation did not apply: it may have applied or may yet apply, leaving the shard's initial ownership active. A
// later step observes the shard afresh and proposes nothing for an exact activation that already applied.
//
// A nil error records only that both checks observed the expected activation and that the shard was observed holding
// exactly that initial ownership: at the step's linearizable read, for a shard already active from it, or at the
// acknowledged application of the step's proposal. It does not record that the shard still held that ownership when
// step returned: the second check reads the catalog, not the shard, and the shard's observation may already be stale
// before step returns. Nor does it record that the shard is the generation's authorized quorum, that the catalog, the
// authorization or the ownership still hold, or that any write may proceed. The two checks are not an atomic fence
// across the catalog and the shard, nor a liveness or health check of a running generation; ownership, time, quorum
// and authority may change at any moment, including before step returns. Only a future, properly authorized runtime
// may decide to enable writes, behind its own gates.
func (a *activator) step(ctx context.Context) error {
	if err := preflight(ctx); err != nil {
		return err
	}
	first, err := a.check(ctx)
	if err != nil {
		return err
	}
	m, err := a.raft.observe(ctx)
	if err != nil {
		return err
	}
	wasActive := m.isActive()
	if err := m.activateEvidence(ctx, first); err != nil {
		return err
	}
	if !wasActive {
		cmd, err := marshalRaft(ctx, &raft.Command{
			Version: raftFormat, GenerationUuid: a.expected.Generation.String(),
			Operation: &raft.Command_ActivateGeneration{ActivateGeneration: &raft.ActivateGeneration{Snapshot: wireEvidence(first)}},
		})
		if err != nil {
			return err
		}
		if err := a.raft.propose(ctx, cmd); err != nil {
			return err
		}
	}
	second, err := a.check(ctx)
	if err != nil {
		return err
	}
	if second.snapshot != first.snapshot || !sameOwners(second.owners, first.owners) {
		return refused(ctx, "generation %s's activation by snapshot %s changed between the catalog's checks",
			a.expected.Generation, a.expected.Snapshot)
	}
	if err := ctx.Err(); err != nil {
		return contextError(ctx, err)
	}
	return nil
}

// check makes one [activationCatalog.CheckActivation] of the expected activation and returns the [evidenceOf] the
// snapshot it returned. A done context prevents the request. The catalog's error is returned as it is. A successful
// answer is discarded when ctx is already done; otherwise a snapshot that does not project is the error
// evidenceOf makes; and one whose generation, ID or generation record's [model.ObjectRef.Location] and
// [model.ObjectRef.Digest] are not the expected ones is a permanent Conflict/PreconditionFailed error.
func (a *activator) check(ctx context.Context) (evidence, error) {
	if err := ctx.Err(); err != nil {
		return evidence{}, contextError(ctx, err)
	}
	s, err := a.catalog.CheckActivation(ctx, a.expected)
	if err != nil {
		return evidence{}, err
	}
	if err := ctx.Err(); err != nil {
		return evidence{}, contextError(ctx, err)
	}
	ev, err := evidenceOf(ctx, s)
	if err != nil {
		return evidence{}, err
	}
	got := ev.snapshot
	if got.generation != a.expected.Generation || got.id != a.expected.Snapshot || got.proof != refOf(a.expected.Proof) {
		return evidence{}, refused(ctx, "the catalog returned snapshot %s of generation %s, record %s; want %s of %s, record %s",
			got.id, got.generation, got.proof.Location, a.expected.Snapshot, a.expected.Generation, a.expected.Proof.Location)
	}
	return ev, nil
}
