package cluster

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"time"

	"github.com/element-of-surprise/iceflow/proto/raft"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/required"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// ownershipReader is the part of the authenticated catalog that [lineage] reads: the current pointer and its committed
// ancestry. Neither call carries a credential, so their authentication and authority are their provider's.
type ownershipReader interface {
	// Current returns the authenticated current catalog view, with the ETag of the pointer it read.
	Current(ctx context.Context) (catalog.View, error)
	// At returns snapshot id from the committed ancestry of the authenticated current catalog it reads.
	At(ctx context.Context, id model.SnapshotID) (model.ImCatalogSnapshot, error)
}

// ownershipCatalog is the part of the authenticated [catalog.Store] a [publisher] calls: an [ownershipReader] and the
// [catalog.Store]'s ownership publication. [catalog.Store.PublishOwnership] is the [catalog.Store]'s own method;
// [catalog.Repository] does not have it.
type ownershipCatalog interface {
	ownershipReader
	// Lookup returns the durable outcome of the transaction that args's idempotency key names.
	Lookup(ctx context.Context, args catalog.LookupArgs) (model.Receipt, error)
	// PublishOwnership publishes, at most once and on exactly its basis, the owner reassignment that args describes,
	// and returns its verified receipt.
	PublishOwnership(ctx context.Context, args catalog.OwnershipArgs) (model.Receipt, error)
}

var _ ownershipCatalog = (*catalog.Store)(nil)

// ownershipKeyPrefix namespaces the idempotency keys of ownership publications.
const ownershipKeyPrefix = "iceflow.cluster.ownership.v1/"

// soleAttempt is the one attempt the catalog allocates for an ownership publication's transaction.
const soleAttempt model.AttemptID = 1

// publisherArgs are a publisher's required dependencies and provenance.
type publisherArgs struct {
	// Generation is the generation whose ownership the publisher changes. Its authority is the caller's to establish.
	Generation model.GenerationID
	// Principal is the generation's stable control principal, which names every ownership publication whichever
	// replica or leader runs the step.
	Principal model.Principal
	Catalog   ownershipCatalog
	Raft      *raftClient
}

// validate checks the local route and principal without contacting the catalog or establishing generation authority.
func (a publisherArgs) validate(ctx context.Context) error {
	switch {
	case a.Generation.IsZero():
		return errors.New("publisher generation is the nil UUID")
	case a.Principal.Validate(ctx) != nil:
		return errors.New("publisher control principal is missing or malformed")
	case required.Missing(a.Catalog):
		return errors.New("publisher has no catalog")
	}
	if err := a.Raft.validate(); err != nil {
		return err
	}
	if a.Raft.generation != a.Generation {
		return fmt.Errorf("publisher raft client routes generation %s, not %s", a.Raft.generation, a.Generation)
	}
	return nil
}

// stepArgs are one step's per-call inputs.
type stepArgs struct {
	// Credential is the control principal's fresh credential. It is never stored or logged.
	Credential auth.Credential
	// Deadline is the requested deadline of a publication the step identifies first. An existing one keeps its own.
	Deadline time.Time
	// Members is the generation's quorum-approved membership that a step without a pending proposal places tables
	// among.
	Members immutable.Slice[Member]
}

// validate checks only the representation of a's credential and deadline. It authenticates nothing: a well-formed
// credential the catalog refuses fails a step only after the step's proposal.
func (a stepArgs) validate() error {
	switch {
	case a.Credential.Scheme == "" || a.Credential.Token == "":
		return errors.New("step credential has no scheme or token")
	case a.Deadline.IsZero() || timestamppb.New(a.Deadline).CheckValid() != nil:
		return errors.New("step publication deadline is not a valid protobuf timestamp")
	}
	return nil
}

// stepResult is what a successful step did.
type stepResult uint8

const (
	// stepUnknown is the result of a failed step.
	stepUnknown stepResult = iota
	// stepUnchanged found no pending proposal and nothing to change.
	stepUnchanged
	// stepPending left the pending proposal pending, as its publication is unresolved.
	stepPending
	// stepActivated activated the pending proposal from its committed publication.
	stepActivated
	// stepRejected rejected the pending proposal after its publication's one attempt certainly did not commit.
	stepRejected
)

// publisher publishes one generation's ownership proposals on the catalog and reconciles the replicated ownership
// state with their outcomes. It owns no host, pool, timer, cache or goroutine, and its fields never change, so steps
// may run concurrently, on any replica, with each other and with other publishers of the generation: what keeps them
// safe is the replicated state machine, which accepts one pending proposal at a time and never reuses a revision, and
// the catalog's durable guard, which gives a publication's transaction at most one attempt on exactly its basis.
//
// It establishes the catalog conditions the ownership core trusts: a planned basis is the current authenticated
// catalog with the active anchor in its ancestry, a proposal's publication is registered on exactly its basis with no
// rebase, a pending proposal is reconciled only after the current catalog is seen still in its generation with its
// generation record, an activation's snapshot is that publication read by ID, and a rejection's outcome is that
// publication's terminal resolution. The rest is its caller's to establish: that the generation and its control
// principal are the authorized ones, that the raft client reaches that generation's quorum-approved group, and that
// the members a step is given are the quorum-approved membership, serialized with proposals. A step is neither write
// admission nor a write permit, and the publisher does not change membership, tables or generations.
type publisher struct {
	generation model.GenerationID
	principal  model.Principal
	catalog    ownershipCatalog
	raft       *raftClient
}

// newPublisher returns a publisher with args. It makes no call to either dependency. An invalid argument, including a
// malformed control principal or a client not routed to the requested generation, is a permanent InvalidArgument error.
func newPublisher(ctx context.Context, args publisherArgs) (*publisher, error) {
	if err := args.validate(ctx); err != nil {
		return nil, errors.ErrInvalidArgument(ctx, err)
	}
	return &publisher{generation: args.Generation, principal: args.Principal, catalog: args.Catalog, raft: args.Raft}, nil
}

// step runs at most one publication cycle of the generation's ownership, after one complete state read through the
// raft client: at most one proposal and then at most one activation or rejection of it. ctx must have a deadline, as
// the raft client requires. Before any read, args must have a credential scheme and token and a deadline a protobuf
// timestamp can hold, or step fails with a permanent InvalidArgument error; those are representation checks only.
// Cancellation observed after a successful shard read takes precedence over classifying that ownership state.
//
// Ownership must be active in the publisher's generation. With no pending proposal, step reads the current catalog and
// its lineage, plans args.Members on it, and reports stepUnchanged when nothing changes. Otherwise it proposes the
// planned proposal once; after any error it publishes nothing, even though the proposal may have been applied, and a
// later step finds it pending.
//
// A pending proposal, read or just proposed, is then reconciled with its publication, whose idempotency key is
// derived from the exact bytes of the canonical version-one Command that proposes it. Reconciliation first reads the
// current catalog afresh, which must still be of the publisher's generation with the basis's generation record; a
// publication of the generation that is now only an ancestor of another generation's catalog is neither looked up nor
// published, activated or rejected. That read is a preflight, not write admission or a fence: the generation may
// change after it. An allocated attempt is only looked up; a missing identity or one without an attempt proves
// nothing, so it is published with PublishOwnership, whose durable guard allocates the one attempt. A committed
// publication is read by ID and must be the attempt's own direct child of the basis with exactly the proposed owners;
// only then is its activation proposed once. Only the attempt's verified Uncommitted or Conflicted outcome rejects
// the proposal, proposed once; a later step plans a new revision on a fresh catalog. A Pending state or an explicit
// Indeterminate outcome leaves the proposal pending without an error. Any error leaves it pending too, including a
// receipt that is not the control principal's or lacks a canonical lowercase SHA-256 transaction ID, an unset or
// unknown outcome, a receipt of any attempt but the one attempt, Pending included, and mismatched evidence. An error
// proposing activation or rejection is as ambiguous as any proposal error. On an error step returns stepUnknown.
func (c *publisher) step(ctx context.Context, args stepArgs) (stepResult, error) {
	if err := args.validate(); err != nil {
		return stepUnknown, errors.ErrInvalidArgument(ctx, err)
	}
	m, err := c.raft.observe(ctx)
	if err != nil {
		return stepUnknown, err
	}
	if m.generation != c.generation {
		return stepUnknown, refused(ctx, "ownership state is of generation %s, not %s", m.generation, c.generation)
	}
	if err := m.ready(ctx); err != nil {
		return stepUnknown, err
	}
	if m.pending != nil {
		return c.reconcile(ctx, *m.pending, args)
	}

	view, err := lineage(ctx, c.catalog, m)
	if err != nil {
		return stepUnknown, err
	}
	p, changed, err := m.plan(ctx, view, args.Members)
	switch {
	case err != nil:
		return stepUnknown, err
	case !changed:
		return stepUnchanged, nil
	}
	cmd, err := proposalCommand(ctx, c.generation, wireProposal(p))
	if err != nil {
		return stepUnknown, err
	}
	if err := c.raft.propose(ctx, cmd); err != nil {
		return stepUnknown, err
	}
	return c.reconcile(ctx, p, args)
}

// lineage returns the current catalog view of r after reading m's anchor from its authenticated ancestry. r's
// [ownershipReader.At] walks the verified parent links of the pointer it reads, so the view is read before and again
// after it, and the pointer's unchanged ETag shows that [ownershipReader.At] walked from the view's own snapshot. A
// view without a strong ETag on either read or two different persisted pointers under one ETag is a permanent Internal
// protocol error; two different strong ETags give a retryable Conflict/TemporaryUnavailable error. A malformed anchor is
// [evidenceOf]'s error. An anchor that is not
// m's, or whose owners are not m's active ones, is refused. Every error returns the zero view; r's own errors are
// unchanged. Cancellation observed before a read prevents it; cancellation observed with a successful response
// discards it before interpreting its evidence. [publisher.step] and [admitter.observe] call it.
func lineage(ctx context.Context, r ownershipReader, m *machine) (catalog.View, error) {
	if err := ctx.Err(); err != nil {
		return catalog.View{}, contextError(ctx, err)
	}
	view, err := r.Current(ctx)
	if err != nil {
		return catalog.View{}, err
	}
	if err := ctx.Err(); err != nil {
		return catalog.View{}, contextError(ctx, err)
	}
	if !view.ETag.Valid() {
		return catalog.View{}, protocolError(ctx, "current catalog view of snapshot %s lacks a strong ETag", view.Pointer.SnapshotID)
	}
	if err := ctx.Err(); err != nil {
		return catalog.View{}, contextError(ctx, err)
	}
	snapshot, err := r.At(ctx, m.anchor.id)
	if err != nil {
		return catalog.View{}, err
	}
	if err := ctx.Err(); err != nil {
		return catalog.View{}, contextError(ctx, err)
	}
	anchor, err := evidenceOf(ctx, snapshot)
	if err != nil {
		return catalog.View{}, err
	}
	if anchor.snapshot != m.anchor || !sameOwners(anchor.owners, m.active) {
		return catalog.View{}, refused(ctx, "the catalog's snapshot %s is not the activation anchor", m.anchor.id)
	}
	if err := ctx.Err(); err != nil {
		return catalog.View{}, contextError(ctx, err)
	}
	again, err := r.Current(ctx)
	if err != nil {
		return catalog.View{}, err
	}
	if err := ctx.Err(); err != nil {
		return catalog.View{}, contextError(ctx, err)
	}
	if !again.ETag.Valid() {
		return catalog.View{}, protocolError(ctx, "current catalog view of snapshot %s lacks a strong ETag", again.Pointer.SnapshotID)
	}
	if again.ETag != view.ETag {
		return catalog.View{}, errors.E(ctx, errors.CatConflict, errors.TypeTemporaryUnavailable,
			fmt.Errorf("the current catalog changed from snapshot %s while its lineage was read", view.Pointer.SnapshotID),
			errors.WithLogLevel(errors.LevelWarn))
	}
	if persistedPointer(again.Pointer) != persistedPointer(view.Pointer) {
		return catalog.View{}, protocolError(ctx, "one current pointer ETag identifies different catalog pointers")
	}
	if err := ctx.Err(); err != nil {
		return catalog.View{}, contextError(ctx, err)
	}
	return view, nil
}

// persistedPointer removes observed object sizes, which are not part of the current pointer's persisted identity.
func persistedPointer(p model.CurrentPointer) model.CurrentPointer {
	p.Snapshot, p.GenerationProof = refOf(p.Snapshot), refOf(p.GenerationProof)
	return p
}

// current reads the current catalog afresh and requires its authenticated pointer and snapshot to be of the
// publisher's generation with p's basis's generation record, whatever data or owners later same-generation commits
// gave it. The head cannot contradict the basis's identity, sequence or direct parentage; when the basis is
// visible as the head or its parent, the record reference must also agree. Neither may reuse the basis's immutable
// location under another snapshot ID. Cancellation discards a successful read.
// A mismatch is a permanent PreconditionFailed error. It is a preflight, not a fence against a later change.
func (c *publisher) current(ctx context.Context, p proposal) error {
	if err := ctx.Err(); err != nil {
		return contextError(ctx, err)
	}
	view, err := c.catalog.Current(ctx)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return contextError(ctx, err)
	}
	base, head := p.basis.snapshot, publishedOf(view.Snapshot)
	if head.generation != c.generation || head.proof != base.proof || refOf(view.Pointer.GenerationProof) != base.proof {
		return refused(ctx, "current catalog snapshot %s is not of generation %s with proposal revision %d's generation record",
			view.Pointer.SnapshotID, c.generation, p.revision)
	}
	if !view.ETag.Valid() || view.Pointer.SnapshotID != head.id || view.Pointer.Sequence != head.sequence || view.Pointer.Snapshot.Location == "" {
		return protocolError(ctx, "current pointer does not identify the observed publication head %s", head.id)
	}
	if err := validPublished(ctx, head); err != nil {
		return err
	}
	record := p.basis.record
	if (head.id == base.id) != (view.Pointer.Snapshot.Location == record.Location) ||
		(head.parentID == base.id) != (head.parent.Location == record.Location) ||
		head.id == base.id && refOf(view.Pointer.Snapshot) != record || head.parentID == base.id && head.parent != record {
		return refused(ctx, "current snapshot %s disagrees with proposal revision %d's basis record", head.id, p.revision)
	}
	return base.checkHead(ctx, head)
}

// reconcile publishes p, the pending proposal, or resolves its publication's outcome, and activates or rejects p
// once when that outcome is verified. It first requires the current catalog to be of p's generation and generation
// record. Lookup must authenticate the control principal itself, not an administrator acting on its behalf.
// A successful lookup without an attempt must identify the control principal's pending transaction;
// any subsequent publication must return that same identity before its outcome can change the shard.
// Cancellation observed with a usable lookup (including NotFound) or a successful publication stops reconciliation.
// It does not roll back an allocated attempt; a later step must resolve it through Lookup.
// The same private wire proposal that names this publication is used for its activation or rejection.
func (c *publisher) reconcile(ctx context.Context, p proposal, args stepArgs) (stepResult, error) {
	if err := c.current(ctx, p); err != nil {
		return stepUnknown, err
	}
	wire := wireProposal(p)
	cmd, err := proposalCommand(ctx, c.generation, wire)
	if err != nil {
		return stepUnknown, err
	}
	sum := sha256.Sum256(cmd)
	key := ownershipKeyPrefix + hex.EncodeToString(sum[:])

	if err := ctx.Err(); err != nil {
		return stepUnknown, contextError(ctx, err)
	}
	r, err := c.catalog.Lookup(ctx, catalog.LookupArgs{
		Credential: args.Credential, ExpectedCaller: c.principal, Principal: c.principal, Key: key, OutcomeOnly: true,
	})
	if err != nil && errors.Type(errors.Details(err).GetKind()) != errors.TypeNotFound {
		return stepUnknown, err
	}
	if done := ctx.Err(); done != nil {
		return stepUnknown, contextError(ctx, done)
	}
	if err != nil || r.Attempt == 0 {
		var expected model.TransactionID
		if err == nil {
			if r.Principal != c.principal || !r.Transaction.Valid() || r.State.Type() != model.ExecutionResultTypePending {
				return stepUnknown, protocolError(ctx, "unallocated ownership identity is not the control principal's pending transaction")
			}
			expected = r.Transaction
		}
		r, err = c.catalog.PublishOwnership(ctx, catalog.OwnershipArgs{
			Principal: c.principal, Credential: args.Credential, Key: key, Deadline: args.Deadline, Generation: c.generation,
			Basis: p.basis.snapshot.id, BasisRecord: p.basis.record, Owners: immutable.NewMap(p.next.Copy()),
		})
		if err != nil {
			return stepUnknown, err
		}
		if done := ctx.Err(); done != nil {
			return stepUnknown, contextError(ctx, done)
		}
		if expected != "" && r.Transaction != expected {
			return stepUnknown, protocolError(ctx, "ownership publication disagrees with its looked-up transaction identity")
		}
	}
	if r.Principal != c.principal || !r.Transaction.Valid() {
		return stepUnknown, protocolError(ctx, "the receipt of ownership proposal revision %d is not the control principal's canonical one",
			p.revision)
	}
	if r.Attempt != soleAttempt {
		return stepUnknown, protocolError(ctx, "the receipt of transaction %s is of attempt %d, not its one attempt", r.Transaction, r.Attempt)
	}
	switch r.State.Type() {
	case model.ExecutionResultTypePending:
		return stepPending, nil
	case model.ExecutionResultTypePublicationComplete:
	default:
		return stepUnknown, protocolError(ctx, "the receipt of transaction %s has execution state %v", r.Transaction, r.State.Type())
	}
	outcome := r.State.PublicationComplete().Outcome
	reject := &raft.RejectPending{Proposal: wire}
	switch outcome.Type() {
	case model.TransactionResultTypeCommitted:
		ev, err := c.publication(ctx, p, r, outcome.Committed())
		if err != nil {
			return stepUnknown, err
		}
		activation := &raft.ActivatePending{Proposal: wire, Publication: wireEvidence(ev)}
		if err := c.submit(ctx, &raft.Command{Operation: &raft.Command_ActivatePending{ActivatePending: activation}}); err != nil {
			return stepUnknown, err
		}
		return stepActivated, nil
	case model.TransactionResultTypeUncommitted:
		reject.Outcome = &raft.RejectPending_Uncommitted{Uncommitted: &raft.Uncommitted{}}
	case model.TransactionResultTypeConflicted:
		reject.Outcome = &raft.RejectPending_Conflicted{Conflicted: &raft.Conflicted{CurrentSnapshotUuid: outcome.Conflicted().Current.String()}}
	case model.TransactionResultTypeIndeterminate:
		return stepPending, nil
	default:
		return stepUnknown, protocolError(ctx, "transaction %s's outcome has result type %v", r.Transaction, outcome.Type())
	}
	if err := c.submit(ctx, &raft.Command{Operation: &raft.Command_RejectPending{RejectPending: reject}}); err != nil {
		return stepUnknown, err
	}
	return stepRejected, nil
}

// publication reads the committed snapshot by ID and returns evidence only if it is r's attempt's publication of p.
// Cancellation observed with a successful read discards the snapshot before interpreting it.
func (c *publisher) publication(ctx context.Context, p proposal, r model.Receipt, committed model.Committed) (evidence, error) {
	if committed.Snapshot.IsZero() {
		return evidence{}, protocolError(ctx, "the committed outcome of transaction %s names no snapshot", r.Transaction)
	}
	snapshot, err := c.catalog.At(ctx, committed.Snapshot)
	if err != nil {
		return evidence{}, err
	}
	if err := ctx.Err(); err != nil {
		return evidence{}, contextError(ctx, err)
	}
	if snapshot.GetID() != committed.Snapshot || snapshot.GetTransaction() != r.Transaction || snapshot.GetAttempt() != r.Attempt ||
		snapshot.GetSequence() != committed.Sequence {
		return evidence{}, refused(ctx, "snapshot %s is not transaction %s's publication", committed.Snapshot, r.Transaction)
	}
	ev, err := evidenceOf(ctx, snapshot)
	if err != nil {
		return evidence{}, err
	}
	if !publishes(p, ev) {
		return evidence{}, refused(ctx, "snapshot %s does not publish exactly ownership proposal revision %d", committed.Snapshot, p.revision)
	}
	return ev, nil
}

// submit proposes cmd, which has only its operation, once as a version-one Command of the publisher's generation.
func (c *publisher) submit(ctx context.Context, cmd *raft.Command) error {
	cmd.Version, cmd.GenerationUuid = raftFormat, c.generation.String()
	data, err := marshalRaft(ctx, cmd)
	if err != nil {
		return err
	}
	return c.raft.propose(ctx, data)
}

// proposalCommand encodes p in the canonical Command of generation without changing the proposal message.
func proposalCommand(ctx context.Context, generation model.GenerationID, p *raft.Proposal) ([]byte, error) {
	propose := &raft.Command_Propose{Propose: &raft.Propose{Proposal: p}}
	return marshalRaft(ctx, &raft.Command{Version: raftFormat, GenerationUuid: generation.String(), Operation: propose})
}
