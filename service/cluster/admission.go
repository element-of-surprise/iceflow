package cluster

import (
	"fmt"
	"slices"
	"unicode/utf8"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/required"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
)

// admitterArgs are the required dependencies and identity of an [admitter], which [newAdmitter] checks with
// [admitterArgs.validate]. None is optional and none has a default.
type admitterArgs struct {
	// Generation is the generation whose table ownership the admitter observes. [admitterArgs.Raft] must read its
	// shard.
	Generation model.GenerationID
	// Local is this process's configured member identity: its node, incarnation, replica and endpoint, with a zero
	// [model.Owner.Generation] and [model.Owner.Epoch], as a configured member holds no table's grant. Its endpoint
	// only routes.
	Local model.Owner
	// Catalog reads the current catalog and its verified ancestry. That it is the authenticated catalog of the
	// cluster is the composing caller's precondition: neither of its calls takes a credential.
	Catalog ownershipReader
	// Raft linearizably reads the complete ownership state of [admitterArgs.Generation]'s shard.
	Raft *raftClient
}

// validate checks args before use: a non-nil [admitterArgs.Generation] that [admitterArgs.Raft] reads, an
// [admitterArgs.Catalog] and an [admitterArgs.Raft] client, and an [admitterArgs.Local] identity that is a well-formed
// process by [validProcess] in its configured form, with a zero [model.Owner.Generation] and [model.Owner.Epoch], whose
// node ID and endpoint are UTF-8, as a [pb.Owner] requires. The client must have a host and positive shard.
func (a admitterArgs) validate() error {
	switch {
	case a.Generation.IsZero():
		return errors.New("admission generation is the nil UUID")
	case required.Missing(a.Catalog):
		return errors.New("admission has no catalog")
	}
	if err := a.Raft.validate(); err != nil {
		return err
	}
	switch {
	case a.Raft.generation != a.Generation:
		return fmt.Errorf("admission raft client reads generation %s, not %s", a.Raft.generation, a.Generation)
	case !a.Local.Generation.IsZero() || a.Local.Epoch != 0:
		return errors.New("local identity has a generation or an epoch, which only a table's owner has")
	case !utf8.ValidString(string(a.Local.Node)) || !utf8.ValidString(a.Local.Endpoint):
		return errors.New("local node ID or endpoint is not UTF-8")
	}
	if err := validProcess(a.Local); err != nil {
		return fmt.Errorf("local identity: %w", err)
	}
	return nil
}

// admitter observes, before a write of existing tables, whether the local process owns them all: whether, on the
// catalog base its caller read, the catalog and a fresh linearizable read of the ownership shard agree that one
// process owns every written table, each at its own epoch, and that this process is that one. [admitter.admit]
// records what it observed as an [admission], which [admitter.recheck] observes afresh.
//
// An admission is an observation, not a permit or a lease: ownership may change as soon as it is made. The admitter
// neither authorizes its caller, expands a write to the tables it depends on, reserves resources, resolves an outcome
// nor fences the catalog's publication; those remain its caller's, and the catalog's lease and ETag-conditional
// publication remains the final fence. Only tests construct an admitter: no [Manager], server or runtime calls it, so
// no production write is admitted.
//
// An admitter holds only immutable dependencies and identity and keeps no per-call state, so it may be used
// concurrently. Each call makes at most one shard read and three catalog reads, which it never retries, coalesces or
// answers from a cache, a local [stateMachine.Lookup] or an earlier result.
type admitter struct {
	generation model.GenerationID
	local      model.Owner
	catalog    ownershipReader
	raft       *raftClient
}

// admission is the record of one successful [admitter.admit]: the catalog base it observed and each written table's
// owner, at that table's own epoch. It keeps the base snapshot's identity, chain link, sequence, generation and
// generation record, the [model.ObjectRef.Location] and [model.ObjectRef.Digest] of the base pointer's reference to its
// record, the pointer's ETag, and an owned map of value owners, so that neither the caller's collections nor later
// observations change it. A write path that uses it must keep every table's epoch rather than reduce them to one
// [model.Owner]. The zero admission records nothing, and [admitter.recheck] refuses it.
type admission struct {
	// base is the base snapshot's identity, chain link, sequence, generation and generation record.
	base published
	// record is the base pointer's reference to the base snapshot's record.
	record model.ObjectRef
	// etag is the base pointer's ETag.
	etag blob.ETag
	// owners maps each written table to its owner at its epoch.
	owners immutable.Map[model.TableID, model.Owner]
}

// observation is one fresh observation of ownership by [admitter.observe]: the shard's active state, and the current
// catalog view, read by [lineage], with its [basis].
type observation struct {
	machine *machine
	view    catalog.View
	current basis
}

// newAdmitter returns an [admitter] of args. An args that [admitterArgs.validate] refuses is a permanent
// InvalidArgument error. It reads nothing, starts nothing and acquires nothing.
func newAdmitter(ctx context.Context, args admitterArgs) (*admitter, error) {
	if err := args.validate(); err != nil {
		return nil, errors.ErrInvalidArgument(ctx, err)
	}
	return &admitter{generation: args.Generation, local: args.Local, catalog: args.Catalog, raft: args.Raft}, nil
}

// admit observes whether the local process owns every table of writes on base, and returns the [admission] that
// records each one's owner. base is the current catalog view its caller read, which must have a strong ETag; writes are the
// IDs of the existing tables of base that a write changes, at least one, none nil or repeated. After checking writes,
// admit refuses a weak or absent base ETag before projecting the base snapshot's table owners. Before any read, a base
// or writes that are not so are a permanent InvalidArgument error. A write without tables, a control-only write and a
// table's creation are not admitted here, nor are the caller's authorization and the expansion of a write to the
// tables it depends on. ctx must have a deadline and not be done.
//
// admit reads the ownership shard once with [raftClient.read], whose state must be active, then reads the current
// catalog view by [lineage], which must be of the admitter's generation, with the anchor's generation record, and
// still be base: the same snapshot, record reference, ETag and owners. Otherwise it is refused, never rebased. Each
// written table's catalog owner must be its active owner by [machine.check], at the table's own epoch; a pending
// proposal changes no owner. A written table without an active owner, which includes any table created in the
// generation after the shard's activation anchor, is a nonpermanent Table/NotFound error, and one whose active owner is
// not its catalog owner by that check is a StaleOwner error. Before routing or success, [published.checkHead] must
// also accept the head's relationship to the anchor. Then the written tables must share one process, the same
// node, incarnation, replica and generation, whatever their epochs and endpoints, or the set is a permanent
// UnsupportedWriteSet error, which a client splits. A set that another process owns is an [errors.ErrWriteRedirect]
// to the owner of its least table ID at that table's epoch, which is a routing hint, not authority. The read's and the
// catalog's errors are returned as they are: a Raft timeout before the deadline is a retryable unavailability, never
// NoRaftQuorum. In place of an admission, a ctx done once the observation answers is the error [contextError] makes of
// it; a refusal, NotFound, StaleOwner, UnsupportedWriteSet or redirect error it already showed is returned as it is. On
// any error admit returns the zero admission.
//
// An admission shows only what admit observed: not that ownership is unchanged when the write publishes, nor that
// the write may publish.
func (a *admitter) admit(ctx context.Context, base catalog.View, writes immutable.Slice[model.TableID]) (admission, error) {
	ids, err := writeSet(ctx, writes)
	if err != nil {
		return admission{}, err
	}
	if !base.ETag.Valid() {
		return admission{}, invalid(ctx, "base %s lacks a strong pointer ETag", base.Snapshot.GetID())
	}
	b, err := basisOf(ctx, base)
	if err != nil {
		return admission{}, err
	}
	for _, id := range ids {
		if _, ok := b.owners.Get(id); !ok {
			return admission{}, invalid(ctx, "written table %s is not a table of base %s; a table's creation is not admitted", id, b.snapshot.id)
		}
	}

	o, err := a.observe(ctx)
	if err != nil {
		return admission{}, err
	}
	if o.view.ETag != base.ETag || o.current.snapshot != b.snapshot || o.current.record != b.record ||
		!sameOwners(o.current.owners, b.owners) {
		return admission{}, refused(ctx, "base %s is not the current catalog, and an admission is not rebased", b.snapshot.id)
	}
	owners := make(map[model.TableID]model.Owner, len(ids))
	for _, id := range ids {
		owner, _ := b.owners.Get(id)
		if err := o.machine.check(ctx, id, owner); err != nil {
			return admission{}, err
		}
		owners[id] = owner
	}
	if err := o.machine.anchor.checkHead(ctx, o.current.snapshot); err != nil {
		return admission{}, err
	}
	first := owners[ids[0]]
	for _, id := range ids[1:] {
		if owner := owners[id]; !sameMember(owner, first) || owner.Generation != first.Generation {
			err := fmt.Errorf("written tables %s and %s are owned by different processes", ids[0], id)
			return admission{}, errors.E(ctx, errors.CatRequest, errors.TypeUnsupportedWriteSet, errors.Join(err, errors.ErrPermanent))
		}
	}
	if !sameMember(first, a.local) {
		return admission{}, redirect(ctx, o.view.Snapshot, ids[0], first)
	}
	if err := ctx.Err(); err != nil {
		return admission{}, contextError(ctx, err)
	}
	return admission{base: b.snapshot, record: b.record, etag: base.ETag, owners: immutable.NewMap(owners)}, nil
}

// recheck observes afresh whether r, an [admission] that [admitter.admit] returned, still holds: the shard, read again
// once with [raftClient.read], and the current catalog view, read again by [lineage], are checked as [admitter.admit]
// checks them, with r's base, record reference and ETag as the base. The current catalog must still be r's base, each
// recorded table's catalog owner must still be exactly its recorded owner, and that owner must still be the table's
// active owner by [machine.check]. A recheck never refreshes r: any later catalog snapshot is refused, even one that
// only changes data or returns a table to this process, and an active owner that differs from the recorded one, if only
// in its table's epoch, is a StaleOwner error; only a new admission observes the new ownership. Before any read, r must
// be well formed, of the admitter's generation, and owned by the local process, or it is a permanent InvalidArgument
// error. ctx is the recheck's own and must have a deadline; errors are returned and classified as [admitter.admit]'s
// are.
//
// recheck changes neither r nor any state, and may be called concurrently. It is an observation before publication,
// not the catalog's final lease and ETag fence, an authorization, or the resolution of an outcome.
func (a *admitter) recheck(ctx context.Context, r admission) error {
	if err := a.validRecord(ctx, r); err != nil {
		return err
	}
	o, err := a.observe(ctx)
	if err != nil {
		return err
	}
	if o.view.ETag != r.etag || o.current.snapshot != r.base || o.current.record != r.record {
		return refused(ctx, "admission base %s is not the current catalog, and an admission is not refreshed", r.base.id)
	}
	ids := make([]model.TableID, 0, r.owners.Len())
	for id := range r.owners.All() {
		ids = append(ids, id)
	}
	slices.SortFunc(ids, model.TableID.Compare)
	for _, id := range ids {
		want, _ := r.owners.Get(id)
		if got, ok := o.current.owners.Get(id); !ok || got != want {
			return refused(ctx, "the current catalog's owner of table %s is not its admitted owner at epoch %d", id, want.Epoch)
		}
		if err := o.machine.check(ctx, id, want); err != nil {
			return err
		}
	}
	if err := o.machine.anchor.checkHead(ctx, o.current.snapshot); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return contextError(ctx, err)
	}
	return nil
}

// observe reads the ownership shard once with [raftClient.read], whose state must be active, and then the current
// catalog view by [lineage] from that state's anchor. The view's snapshot must be of the admitter's generation, with
// the anchor's generation record, or it is refused. The client decodes only states of its own generation, which
// [admitterArgs.validate] requires to be the admitter's. A successful read is discarded on observed cancellation
// before checking readiness.
// The read's and the catalog's errors are returned as they are.
func (a *admitter) observe(ctx context.Context) (observation, error) {
	m, err := a.raft.observe(ctx)
	if err != nil {
		return observation{}, err
	}
	if err := m.ready(ctx); err != nil {
		return observation{}, err
	}
	view, err := lineage(ctx, a.catalog, m)
	if err != nil {
		return observation{}, err
	}
	current, err := basisOf(ctx, view)
	if err != nil {
		return observation{}, err
	}
	if s := current.snapshot; s.generation != a.generation || s.proof != m.anchor.proof {
		return observation{}, refused(ctx, "current snapshot %s is not of generation %s's activated record", s.id, a.generation)
	}
	return observation{machine: m, view: view, current: current}, nil
}

// validRecord checks r before any read: a well-formed base by [validPublished] of the admitter's generation, a record
// reference, a strong pointer ETag, and at least one table with a well-formed local owner by [validTable].
func (a *admitter) validRecord(ctx context.Context, r admission) error {
	if r.base.generation != a.generation {
		return invalid(ctx, "admission of generation %s is not of generation %s", r.base.generation, a.generation)
	}
	if err := validPublished(ctx, r.base); err != nil {
		return err
	}
	if r.record.Location == "" || !r.etag.Valid() || r.owners.Len() == 0 {
		return invalid(ctx, "admission on snapshot %s lacks a record reference, strong pointer ETag or table", r.base.id)
	}
	for id, o := range r.owners.All() {
		if err := validTable(ctx, r.base, id, o); err != nil {
			return err
		}
		if !sameMember(o, a.local) {
			return invalid(ctx, "admission's owner of table %s is not the local process", id)
		}
	}
	return nil
}

// writeSet returns a copy of writes in table ID order. writes must name at least one table, none of them nil or
// repeated, or it is a permanent InvalidArgument error. Sorting only the private copy makes duplicates adjacent
// without allocating a separate membership index. For nonempty input, cancellation observed before copying, before
// or after sorting, during validation or before handoff returns no IDs. It cannot interrupt the copy or sort itself.
func writeSet(ctx context.Context, writes immutable.Slice[model.TableID]) ([]model.TableID, error) {
	if writes.Len() == 0 {
		return nil, invalid(ctx, "write set names no table, and a write without tables is not admitted")
	}
	if err := ctx.Err(); err != nil {
		return nil, contextError(ctx, err)
	}
	ids := writes.Copy()
	if err := ctx.Err(); err != nil {
		return nil, contextError(ctx, err)
	}
	slices.SortFunc(ids, model.TableID.Compare)
	if err := ctx.Err(); err != nil {
		return nil, contextError(ctx, err)
	}
	if ids[0].IsZero() {
		return nil, invalid(ctx, "write set names the nil table ID")
	}
	for i := 1; i < len(ids); i++ {
		if i%64 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, contextError(ctx, err)
			}
		}
		if id := ids[i]; id == ids[i-1] {
			return nil, invalid(ctx, "write set repeats table %s", id)
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, contextError(ctx, err)
	}
	return ids, nil
}

// redirect returns the [errors.ErrWriteRedirect] of a write of table, a table of snapshot, to o, the process that owns
// the whole write set, at table's epoch. The redirect names the table as snapshot names it and the owner as
// [wireOwner] encodes it.
func redirect(ctx context.Context, snapshot model.ImCatalogSnapshot, table model.TableID, o model.Owner) error {
	for name, t := range snapshot.GetTables().All() {
		if t.GetID() != table {
			continue
		}
		r := &pb.WriteRedirect{Table: &pb.TableIdentifier{Namespace: name.Namespace(), Name: name.Name()}, Owner: wireOwner(o)}
		return errors.ErrWriteRedirect(ctx, r, fmt.Errorf("table %s is owned by node %s's process %s at epoch %d", table, o.Node, o.Incarnation, o.Epoch))
	}
	return protocolError(ctx, "snapshot %s has no table %s to redirect", snapshot.GetID(), table)
}

// sameMember reports whether a and b name the same process: the same node, incarnation and replica. Neither their
// generations, nor their epochs, which belong to their own tables, nor their endpoints, which only route, are compared.
func sameMember(a, b model.Owner) bool {
	return a.Node == b.Node && a.Incarnation == b.Incarnation && a.ReplicaID == b.ReplicaID
}
