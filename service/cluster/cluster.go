// Package cluster coordinates ephemeral Raft ownership and Blob-fenced generation recovery.
//
// Only private mechanics are implemented. A deterministic ownership core provides version 1 weighted rendezvous
// placement of tables among a generation's ACTIVE members, and a state machine that keeps each table's active owner
// apart from at most one pending ownership proposal and changes active ownership only through explicit transitions
// bound to catalog evidence. An adapter applies those transitions from bounded protobuf commands as Dragonboat's
// regular in-memory state machine, with typed rejections, active owner and complete state lookups and atomic
// snapshots. A client proposes such commands, each exactly once, and linearizably reads the complete state through a
// [github.com/lni/dragonboat/v3.NodeHost] it neither owns nor starts. A private [membershipReader] makes one
// linearizable read of a shard's Raft membership through such a host and returns its caller a copy of the SDK's report,
// which it neither validates nor interprets: an observation, not proof of a generation, quorum, leader or process
// identity. The core and adapter perform no I/O beyond the adapter's snapshot streams, nor the client and the reader
// beyond their [github.com/lni/dragonboat/v3.NodeHost] calls, and none
// verifies authority. A private, caller-driven [publisher] establishes the catalog evidence for one trusted generation
// and stable control principal: it plans on the authenticated current catalog after reading the active anchor from its
// ancestry; once a fresh read finds the current catalog still of the generation and its generation record, it publishes
// a pending proposal on exactly its basis through the [catalog.Store]'s one-attempt ownership publication, and
// activates or rejects the proposal only from that attempt's verified outcome. Its caller must still establish the
// generation, its control principal, quorum and quorum-approved membership. A private, caller-driven [activator]
// replicates a generation's initial ownership from the catalog's own evidence: a fresh
// [catalog.Store.CheckActivation] of the expected activation, a state read that must be inactive or hold exactly that
// activation, one ActivateGeneration proposal only when that read was inactive, and a second fresh check that must
// return the same evidence. It establishes only the activation's catalog provenance; its caller must already have
// established that the shard is the generation's exact authorized live quorum and that this process is its incumbent
// member, and neither a route, a static member list nor a successful check establishes that or justifies rebuilding a
// lost quorum.
// A private, caller-driven [admitter] observes, before a write of existing tables, whether the local process owns them:
// on the catalog base its caller read, a fresh state read and the anchored current catalog must agree that one process
// owns every written table, each at its own epoch, and that it is this one. It records each table's owner for a
// recheck that never refreshes the record, and redirects a write set that another process wholly owns.
// A private, caller-driven [bootstrapChecker] compares a shard's membership with the initial bootstrap configuration
// that the expected generation's signed record binds: it brackets one [membershipReader] read with two fresh
// [catalog.Store.CheckActivationMembers] observations of the expected activation, made through a private interface,
// and requires the signed voters to include the configured local voter with all its fields, the read to report exactly
// the signed voters at their signed Raft addresses with no observer, witness or removal, and the second observation to
// return the first's complete set. This strict initial check intentionally refuses any reported configuration that
// differs from the signed voters, even one that a legitimate later membership change produced. It reads no
// configuration history and does not interpret the configuration change ID, so it cannot show that the membership
// never changed. Its success records only that the three observations agreed, not the shard's generation, an authorized
// quorum, liveness or incumbency, nor permission to start, join, reconstruct, activate or write.
// Ownership checks, state reads, steps, admissions, rechecks and bootstrap checks are observations, not write permits,
// authorization or the catalog's final publication fence; nothing outside tests constructs the [publisher], the
// [activator], the [admitter], the [bootstrapChecker] or a [membershipReader], so no ownership is published or
// activated, no write is admitted, no membership is read and no bootstrap configuration is checked. [Manager] and its
// methods, Raft groups and transport, membership coordination and changes, generation quorum and incumbency, the
// [publisher]'s, [activator]'s, [admitter]'s and [bootstrapChecker]'s runtime integration, generation bootstrap and
// recovery, and their providers are not implemented; [Manager]'s methods panic.
package cluster

import (
	"github.com/element-of-surprise/iceflow/proto/admin"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
)

type Member struct {
	Owner        model.Owner
	RaftEndpoint string
	Weight       uint32
	State        admin.MemberState
}

type RecoveryAuthority struct {
	Predecessor model.ObjectRef
	Successor   model.GenerationID
	Members     immutable.Slice[Member]
	TrustRoot   string
	Signature   string
}

type NewArgs struct {
	Catalog       catalog.Repository
	Store         blob.Store
	Local         Member
	Members       immutable.Slice[Member]
	TemporaryRoot string
	TrustRoots    immutable.Slice[string]
	// RaftBytes is the positive ceiling on disposable Raft WAL and snapshot bytes under TemporaryRoot. Passing it is
	// neither runtime enforcement, which the pending Raft backend must provide, nor shared temporary-storage
	// reservation accounting.
	RaftBytes int64
	// TemporaryTotalBytes and TemporaryHeadroomBytes are the shared disposable-root total and headroom policy given to
	// every disposable-storage owner, not per-owner partitions. Passing them neither enforces them nor implies a shared
	// reservation ledger.
	TemporaryTotalBytes    int64
	TemporaryHeadroomBytes int64
}

type Manager struct{ args NewArgs }

// New refuses canceled construction and malformed candidate configuration before attempting any I/O. Valid
// configuration cannot authorize a NodeHost; manager startup remains unimplemented.
func New(ctx context.Context, args NewArgs) (*Manager, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := args.validate(); err != nil {
		return nil, errors.ErrInvalidArgument(ctx, err)
	}
	panic("not implemented")
}

func (m *Manager) Owner(ctx context.Context, table model.TableName) (model.Owner, error) {
	panic("not implemented")
}
func (m *Manager) Admit(ctx context.Context, sets model.EffectiveSets, view catalog.View) (model.Owner, error) {
	panic("not implemented")
}
func (m *Manager) Recheck(ctx context.Context, owner model.Owner, sets model.EffectiveSets) error {
	panic("not implemented")
}
func (m *Manager) Members(ctx context.Context) (immutable.Slice[Member], error) {
	panic("not implemented")
}
func (m *Manager) Add(ctx context.Context, request *admin.AddMemberRequest) (model.Receipt, error) {
	panic("not implemented")
}
func (m *Manager) Drain(ctx context.Context, request *admin.DrainMemberRequest) (model.Receipt, error) {
	panic("not implemented")
}
func (m *Manager) Remove(ctx context.Context, request *admin.RemoveMemberRequest) (model.Receipt, error) {
	panic("not implemented")
}
func (m *Manager) Recover(ctx context.Context, authority RecoveryAuthority) error {
	panic("not implemented")
}
func (m *Manager) Close(ctx context.Context) error { panic("not implemented") }
