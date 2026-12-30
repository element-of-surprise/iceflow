package cluster

import (
	"fmt"

	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/required"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
)

// bootstrapCatalog is the part of the authenticated [catalog.Store] that a [bootstrapChecker] calls.
type bootstrapCatalog interface {
	// CheckActivationMembers observes, with fresh reads and without any durable effect, that the authenticated current
	// catalog is still in exactly the activation args names, and returns every voter of the bootstrap member set that
	// the generation's freshly verified record binds, each with every field exactly as signed, as
	// [catalog.Store.CheckActivationMembers] documents: a complete, nonempty set of distinct positive replica IDs in no
	// significant order that belongs to the call alone, or the empty collection with an error. Its result is an
	// authenticated input, not an authorization.
	CheckActivationMembers(ctx context.Context, args catalog.ActivationArgs) (immutable.Slice[catalog.BootstrapMember], error)
}

// The authenticated Store's own method is the one a bootstrapChecker calls.
var _ bootstrapCatalog = (*catalog.Store)(nil)

// bootstrapArgs are the required expected activation, configured local voter and dependencies of a [bootstrapChecker],
// which [newBootstrapChecker] checks with [bootstrapArgs.validate]. None is optional and none has a default.
type bootstrapArgs struct {
	// Expected is the activation whose signed bootstrap voters every catalog observation asks for: the generation, the
	// reference to its record and the snapshot that activated it. Its [model.ObjectRef.Digest] is compared even when
	// all zero, and its [model.ObjectRef.Size] is not part of the identity.
	Expected catalog.ActivationArgs
	// Local is this process's configured bootstrap voter, which the signed set must contain with all six fields exactly
	// equal. It is configuration, not a current role, member state, epoch or table ownership, and its
	// [catalog.BootstrapMember.Weight] is placement weight, not voting power.
	Local catalog.BootstrapMember
	// Catalog observes the expected activation's signed voters. That it is the authenticated catalog of the cluster is
	// the composing caller's precondition: [bootstrapCatalog.CheckActivationMembers] takes no credential.
	Catalog bootstrapCatalog
	// Membership reads the Raft membership of the shard the caller runs for the expected generation. That its host
	// and shard are that generation's is the composing caller's precondition: the reader has no generation to verify.
	Membership *membershipReader
}

// validate checks args before use: a [bootstrapArgs.Expected] with a non-nil generation and activation snapshot and a
// generation record with a location; a [bootstrapArgs.Local] whose process fields [validProcess] accepts, with a Raft
// endpoint, a positive weight and a node ID and endpoints that are valid UTF-8, as the record's protobuf strings are;
// a [bootstrapArgs.Catalog]; and a [bootstrapArgs.Membership] reader with a host and positive shard. It neither parses, resolves
// nor normalizes an endpoint: whether the record's location is canonical, whether the activation is current and
// whether Local is one of its voters remain the checks' to observe.
func (b bootstrapArgs) validate() error {
	switch {
	case b.Expected.Generation.IsZero():
		return errors.New("bootstrap check generation is the nil UUID")
	case b.Expected.Snapshot.IsZero():
		return errors.New("bootstrap check activation snapshot ID is the nil UUID")
	case b.Expected.Proof.Location == "":
		return errors.New("bootstrap check generation record has no location")
	case required.Missing(b.Catalog):
		return errors.New("bootstrap check has no catalog")
	}
	if err := b.Membership.validate(); err != nil {
		return fmt.Errorf("bootstrap check membership: %w", err)
	}
	if err := validBootstrapVoter(b.Local); err != nil {
		return fmt.Errorf("bootstrap check local voter: %w", err)
	}
	return nil
}

// validBootstrapVoter applies the same representation checks to the configured voter and every observed peer.
func validBootstrapVoter(v catalog.BootstrapMember) error {
	process := model.Owner{Node: v.Node, Incarnation: v.Incarnation, ReplicaID: v.ReplicaID, Endpoint: v.Endpoint}
	return validVoterFields(process, v.RaftEndpoint, v.Weight)
}

// bootstrapChecker checks that one Raft membership observation of a shard is exactly the initial bootstrap
// configuration that the expected generation's signed record binds, and that this process's configured local voter is
// one of its signed voters: [bootstrapChecker.check] brackets one [membershipReader.read] with two fresh
// [bootstrapCatalog.CheckActivationMembers] observations of the expected activation and compares them.
//
// It checks only that those observations agree with each other and with its configuration. Its strict initial check
// intentionally refuses any reported configuration that differs from the signed initial voters, including one that an
// otherwise legitimate later membership change produced: an added or missing voter, a voter at another Raft address,
// an observer, a witness and a removal all fail it. It compares only the configuration that its one read reports: it
// reads no configuration history and does not interpret ConfigChangeID, so it cannot show that the membership never
// changed, nor tell a shard whose membership never changed from one that reports exactly the signed configuration
// again after intervening changes. It does not establish that the shard is the generation's, that its voters are the
// generation's authorized, continuing quorum, that any voter is live, reachable or caught up, that any transport is
// authenticated, or that this process possesses the local voter's incarnation or is its incumbent. It is no instruction
// or permission to start, join or reconstruct a group, including the same generation after its state was lost, no
// credential to present elsewhere and no permission to activate, publish or write. It calls no [activator] or
// [catalog.PublisherChecker], proposes nothing, changes no membership, publishes nothing to the catalog or Blob and
// starts, stops or configures no NodeHost. Only tests construct a checker: no [Manager], recovery, membership or
// production runtime calls it.
//
// A checker holds only its immutable expected activation, configured local voter and dependencies, keeps no per-call
// state, active flag, cache, token or evidence between calls, and starts no goroutine, timer or resource, so it needs
// no closing and may be used concurrently when its dependencies may. Each check makes at most two catalog observations
// and one membership read, which it never retries, coalesces or answers from an earlier result.
type bootstrapChecker struct {
	// expected is the activation every catalog observation asks for.
	expected catalog.ActivationArgs
	// local is the configured local voter, which the signed set must contain exactly.
	local catalog.BootstrapMember
	// catalog observes the expected activation's signed voters.
	catalog bootstrapCatalog
	// membership reads the shard's Raft membership.
	membership *membershipReader
}

// newBootstrapChecker returns a [bootstrapChecker] of args. An args that [bootstrapArgs.validate] refuses is a
// permanent InvalidArgument error. It reads nothing, makes no request and starts nothing. It does not retain ctx, and
// it acquires and owns no resource: the checker keeps references to the caller's [bootstrapArgs.Catalog] and
// [bootstrapArgs.Membership] reader, whose lifetimes, including those of the Store and host behind them, stay the
// caller's.
func newBootstrapChecker(ctx context.Context, args bootstrapArgs) (*bootstrapChecker, error) {
	if err := args.validate(); err != nil {
		return nil, errors.ErrInvalidArgument(ctx, err)
	}
	return &bootstrapChecker{expected: args.Expected, local: args.Local, catalog: args.Catalog, membership: args.Membership}, nil
}

// check observes the expected activation's signed bootstrap voters, the shard's membership and the signed voters again,
// and requires all three observations to agree. ctx must have a deadline and not be done, as [preflight] requires,
// before any call; check supplies no default timeout. Its steps are:
//
//  1. One [bootstrapCatalog.CheckActivationMembers] of exactly the expected activation, whose set
//     [bootstrapChecker.signed] indexes by replica ID. The configured local voter must be one of its voters with all
//     six fields equal: a signed voter of its replica ID that differs in any other field does not match. No membership
//     read is made otherwise.
//  2. One [membershipReader.read], with ctx unchanged. Its voters must map exactly the signed replica IDs to exactly
//     their signed Raft endpoints, compared as the strings they are, with no voter missing or added, and it must
//     report no observer, witness or removed replica; a nil and an empty map are alike. Its ConfigChangeID, zero
//     included, is not interpreted, no configuration history is read, and no leader, quorum, liveness or catch-up is
//     inferred from the answer.
//  3. A second [bootstrapCatalog.CheckActivationMembers] of exactly the same expected activation, which must return
//     the first's complete set, every voter with all six fields equal, in any order. The first answer is never reused
//     in its place, and a different generation, activation or voter is never adopted.
//
// ctx is checked before interpreting each successful dependency answer, before the next request and before returning
// nil. An answer arriving under cancellation therefore yields [contextError], not a permanent configuration mismatch.
//
// The catalog's and the reader's errors, including their context failures, are returned as they are, classified as
// [catalog.Store.CheckActivationMembers] and [membershipReader.read] classify them; an error beside a set is an error.
// A set that is empty or has a malformed voter or repeated replica ID is a response the catalog does not have, a permanent
// Internal error from [protocolError], and is never collapsed into a smaller set. A configured local voter that is not
// exactly a signed voter, distinct replica IDs sharing a node, incarnation, client endpoint or Raft endpoint,
// a membership that is not exactly the signed voters' and a second set that is not exactly the
// first are permanent Conflict/PreconditionFailed errors from [refused]. Any error ends the check at once, without a
// retry or a further request.
//
// A nil error records only that the three observations agreed with each other and with the configured local voter,
// each at its own moment. It is not an atomic fence across the catalog and the shard: the membership, the activation
// and its authorization may change during the second observation or before check returns. Nor does it show that the
// membership never changed: check reads no configuration history and cannot tell a shard whose membership never
// changed from one that reports exactly the signed configuration again after intervening changes. It returns no token,
// state or active flag and is not proof of the shard's generation identity, of an authorized, continuing quorum, of
// any liveness or of the local process's possession of its incarnation or incumbency, nor a start, join or
// reconstruction instruction, a credential, a permission to activate or a write permit.
func (b *bootstrapChecker) check(ctx context.Context) error {
	if err := preflight(ctx); err != nil {
		return err
	}
	first, err := b.signed(ctx)
	if err != nil {
		return err
	}
	if v, ok := first[b.local.ReplicaID]; !ok || v != b.local {
		return refused(ctx, "bootstrap check: configured local voter %d is not exactly a signed voter of generation %s",
			b.local.ReplicaID, b.expected.Generation)
	}
	if err := ctx.Err(); err != nil {
		return contextError(ctx, err)
	}

	m, err := b.membership.read(ctx)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return contextError(ctx, err)
	}
	switch {
	case len(m.Observers) != 0:
		return refused(ctx, "bootstrap check: the shard reports %d observers", len(m.Observers))
	case len(m.Witnesses) != 0:
		return refused(ctx, "bootstrap check: the shard reports %d witnesses", len(m.Witnesses))
	case len(m.Removed) != 0:
		return refused(ctx, "bootstrap check: the shard reports %d removed replicas", len(m.Removed))
	case len(m.Nodes) != len(first):
		return refused(ctx, "bootstrap check: the shard reports %d voters, not the %d signed", len(m.Nodes), len(first))
	}
	for id, addr := range m.Nodes {
		v, ok := first[id]
		switch {
		case !ok:
			return refused(ctx, "bootstrap check: shard voter %d is not a signed voter", id)
		case v.RaftEndpoint != addr:
			return refused(ctx, "bootstrap check: shard voter %d is at Raft address %q, not the signed %q", id, addr, v.RaftEndpoint)
		}
	}
	if err := ctx.Err(); err != nil {
		return contextError(ctx, err)
	}

	second, err := b.signed(ctx)
	if err != nil {
		return err
	}
	if len(second) != len(first) {
		return refused(ctx, "bootstrap check: the second observation has %d signed voters, not %d", len(second), len(first))
	}
	for id, v := range second {
		if w, ok := first[id]; !ok || v != w {
			return refused(ctx, "bootstrap check: the second observation's signed voter %d differs from the first's", id)
		}
	}
	if err := ctx.Err(); err != nil {
		return contextError(ctx, err)
	}
	return nil
}

// signed makes one [bootstrapCatalog.CheckActivationMembers] of the expected activation with ctx unchanged and returns
// its voters in a new map keyed by replica ID, which shares nothing with the catalog's result or with another call's
// map. The catalog's error is returned as it is, whatever set accompanies it. A canceled success is discarded before
// indexing any voter. An empty set, a malformed voter and a
// repeated replica ID, even of an equal voter, are a response the catalog does not have: a permanent Internal error
// from [protocolError]. Distinct replicas sharing a node, incarnation or either endpoint are refused as ambiguous
// initial members, even when both observations and the host agree. Endpoints are compared as signed. Nothing is retained.
func (b *bootstrapChecker) signed(ctx context.Context) (map[uint64]catalog.BootstrapMember, error) {
	members, err := b.catalog.CheckActivationMembers(ctx, b.expected)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, contextError(ctx, err)
	}
	if members.Len() == 0 {
		return nil, protocolError(ctx, "bootstrap check: generation %s has no signed voters", b.expected.Generation)
	}
	voters := make(map[uint64]catalog.BootstrapMember, members.Len())
	nodes, processes := map[model.NodeID]bool{}, map[string]bool{}
	clients, rafts := map[string]bool{}, map[string]bool{}
	for _, m := range members.All() {
		if err := validBootstrapVoter(m); err != nil {
			return nil, protocolError(ctx, "bootstrap check: malformed signed voter of generation %s: %v", b.expected.Generation, err)
		}
		if _, ok := voters[m.ReplicaID]; ok {
			return nil, protocolError(ctx, "bootstrap check: signed replica ID %d of generation %s is repeated",
				m.ReplicaID, b.expected.Generation)
		}
		if repeated(nodes, m.Node) || repeated(processes, m.Incarnation) || repeated(clients, m.Endpoint) || repeated(rafts, m.RaftEndpoint) {
			return nil, refused(ctx, "bootstrap check: signed voters of generation %s share a node, incarnation or endpoint", b.expected.Generation)
		}
		voters[m.ReplicaID] = m
	}
	return voters, nil
}
