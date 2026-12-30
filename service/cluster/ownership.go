package cluster

import (
	"fmt"
	"math"

	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
)

// machine is one generation's replicated table ownership: the active owners that serve writes and at most one pending
// proposal that does not. It is the deterministic core a Raft state machine applies in log order, so it has no I/O,
// clock, randomness, locks or goroutines, and its transitions never consult a context's cancellation: a context only
// annotates errors. It is not safe for concurrent use; the adapter that applies the Raft log serializes it.
//
// A transition either succeeds or returns an error and leaves the machine unchanged. It checks its input's shape
// before the machine's state. A malformed input is a permanent InvalidArgument error; a well-formed transition that
// does not match the machine's state, such as a stale basis or revision, mismatched catalog evidence or a rejection of
// a proposal that is not pending, is a permanent Conflict/PreconditionFailed error; and a transition or lookup the
// machine cannot take yet, because ownership is inactive or a different proposal is pending, is a nonpermanent
// Conflict/PreconditionFailed error.
//
// The machine trusts its inputs' provenance and checks only their shape and their binding to its own state. Its Raft
// adapter trusts them too, so whatever proposes a transition must first establish that:
//
//   - the machine's generation is the generation whose authenticated record names the Raft group's quorum-approved
//     membership, and the transition is committed through that group's log;
//   - the members given to plan are the quorum-approved membership current at the log position where the resulting
//     proposal applies, and membership changes are serialized in that log with proposals and activations;
//   - every catalog snapshot was read through the authenticated catalog, so its ID names exactly its content, and a
//     view passed to plan is fresh: its pointer was current when read;
//   - the snapshot given to activateGeneration is the snapshot that activated the generation, genesis or the
//     generation's recovery snapshot, and no ownership changed in the generation after it;
//   - a proposal's basis snapshot descends from the active anchor snapshot, which sequence numbers alone do not
//     prove, and the proposal's publication registers exactly that basis in the publication lane, with no rebase; and
//   - a proposal revision has at most one publication attempt; the snapshot given to activatePending is that
//     attempt's committed publication, read by ID, and the outcome given to rejectPending is that attempt's terminal
//     resolution. Equal revisions do not prove this association. After an Uncommitted or Conflicted outcome, a retry
//     rejects the proposal and then plans and proposes under a new revision; an ambiguous attempt leaves the proposal
//     pending and is never retried under another revision.
//
// The [publisher] establishes the catalog conditions for the proposals, activations and rejections it submits, and
// the [activator] the catalog conditions for the [machine.activateGeneration] it submits: the activation snapshot,
// checked afresh before and after its proposal. The generation, quorum, membership and process conditions remain their
// callers' and the future integration's.
//
// The adapter's Raft snapshots retain the machine's revision high-water mark and activated revision along with its
// ownership, so a restored machine still refuses every retired revision.
//
// The machine supports ownership changes over a fixed set of tables. It refuses a basis whose tables or owners differ
// from the active ones, such as after a table was created, dropped or recreated under the same name, because table
// lifecycle, catalog reconciliation and generation recovery are not implemented here.
type machine struct {
	generation model.GenerationID
	// anchor is the snapshot that last activated ownership; ownership is inactive while its ID is zero.
	anchor published
	// active maps each table to its owner. A transition replaces it rather than modifying it.
	active immutable.Map[model.TableID, model.Owner]
	// pending is the agreed proposal not yet activated, or nil.
	pending *proposal
	// revision is the highest proposal revision the machine has accepted, or zero. Rejection and activation never
	// lower it, so a retired proposal cannot be accepted again.
	revision uint64
	// activated is the revision of the proposal whose publication is the anchor, or zero when the anchor is the
	// generation's activation.
	activated uint64
}

// published identifies one catalog snapshot: its ID, chain link, sequence and generation record. Its references
// keep only a Location and Digest, as persisted references do.
type published struct {
	id         model.SnapshotID
	parentID   model.SnapshotID
	parent     model.ObjectRef
	sequence   uint64
	generation model.GenerationID
	proof      model.ObjectRef
}

// evidence is a catalog snapshot projected onto ownership: its identity and every table's owner.
type evidence struct {
	snapshot published
	owners   immutable.Map[model.TableID, model.Owner]
}

// basis is the current catalog snapshot a proposal was planned on, with the reference to its record that a
// publication on it names as its parent.
type basis struct {
	evidence
	record model.ObjectRef
}

// proposal is a pending ownership change: the complete next owner of each table whose owner changes, bound to the
// catalog basis whose ownership it replaces. Its publication must be the basis's direct child. plan gives it the
// machine's next revision, which distinguishes it from every other proposal the machine accepts, even one with the
// same basis and owners. A revision is replicated state, not a catalog sequence, an epoch or a grant.
type proposal struct {
	revision uint64
	basis    basis
	next     immutable.Map[model.TableID, model.Owner]
}

// newMachine returns an inactive machine for generation. Construction activates nothing: no table has an owner until
// activateGeneration.
func newMachine(ctx context.Context, generation model.GenerationID) (*machine, error) {
	if generation.IsZero() {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("ownership generation is the nil UUID"))
	}
	return &machine{generation: generation}, nil
}

// activateGeneration explicitly activates the ownership in snapshot, the snapshot that activated the machine's
// generation. Repeating it before any proposal is activated does nothing; any other activation of an active machine
// is refused, so a replay cannot roll ownership back.
func (m *machine) activateGeneration(ctx context.Context, snapshot model.ImCatalogSnapshot) error {
	ev, err := evidenceOf(ctx, snapshot)
	if err != nil {
		return err
	}
	return m.activateEvidence(ctx, ev)
}

// activateEvidence is activateGeneration of ev, a snapshot's checked projection.
func (m *machine) activateEvidence(ctx context.Context, ev evidence) error {
	if m.isActive() {
		if m.activated == 0 && ev.snapshot == m.anchor && sameOwners(ev.owners, m.active) {
			return nil
		}
		return refused(ctx, "table ownership is already active from snapshot %s", m.anchor.id)
	}
	if ev.snapshot.generation != m.generation {
		return refused(ctx, "snapshot %s is in generation %s, not %s", ev.snapshot.id, ev.snapshot.generation, m.generation)
	}
	m.active, m.anchor = ev.owners, ev.snapshot
	return nil
}

// plan computes the proposal that places the tables of view, the current catalog view, among members. An unchanged
// owner keeps its epoch. A table whose owner's node, incarnation, replica or endpoint changes gets the placed owner at
// the next epoch, so even an endpoint-only change raises the epoch, as catalog owner reassignment requires. The
// proposal has the revision after the last one the machine accepted. plan reports false, without using a revision,
// when nothing changes. Before placement it rejects a visibly inconsistent parent ID and sequence distance from the
// anchor. This cannot authenticate the intervening chain. Observed cancellation discards all planned changes,
// including an unchanged result. It changes no state; propose agrees on a successful result.
func (m *machine) plan(ctx context.Context, view catalog.View, members immutable.Slice[Member]) (proposal, bool, error) {
	if err := ctx.Err(); err != nil {
		return proposal{}, false, contextError(ctx, err)
	}
	if err := m.ready(ctx); err != nil {
		return proposal{}, false, err
	}
	if m.pending != nil {
		return proposal{}, false, unready(ctx, "an ownership proposal is already pending")
	}
	b, err := basisOf(ctx, view)
	if err != nil {
		return proposal{}, false, err
	}
	if err := m.checkBasis(ctx, b); err != nil {
		return proposal{}, false, err
	}
	if err := m.anchor.checkHead(ctx, b.snapshot); err != nil {
		return proposal{}, false, err
	}
	place, err := newPlacement(ctx, m.generation, members)
	if err != nil {
		return proposal{}, false, err
	}
	next := map[model.TableID]model.Owner{}
	for id, cur := range b.owners.All() {
		o, err := place.owner(ctx, id)
		if err != nil {
			return proposal{}, false, err
		}
		if sameProcess(o, cur) {
			continue
		}
		if cur.Epoch == math.MaxUint64 {
			return proposal{}, false, errors.E(ctx, errors.CatTable, errors.TypeResourceExhausted,
				errors.Join(fmt.Errorf("table %s's epoch cannot advance", id), errors.ErrPermanent))
		}
		o.Epoch = cur.Epoch + 1
		next[id] = o
	}
	if err := ctx.Err(); err != nil {
		return proposal{}, false, contextError(ctx, err)
	}
	if len(next) == 0 {
		return proposal{}, false, nil
	}
	if m.revision == math.MaxUint64 {
		return proposal{}, false, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted,
			errors.Join(fmt.Errorf("ownership proposal revisions of generation %s are exhausted", m.generation), errors.ErrPermanent))
	}
	return proposal{revision: m.revision + 1, basis: b, next: immutable.NewMap(next)}, true, nil
}

// propose agrees on p as the pending proposal. p must have exactly the revision after the last one the machine
// accepted, and must change at least one table of its basis to a different process or endpoint in the machine's
// generation at exactly the next epoch; its basis must be a well-formed current snapshot holding exactly the active
// ownership. Proposing the pending proposal again does nothing, but a rejected or activated proposal's revision is
// never accepted again, and a different proposal while one is pending is refused rather than replacing it. The
// machine retains no caller-owned map: it reuses its verified active owners as the basis and copies the changed
// owners. Its references keep only their Location and Digest.
func (m *machine) propose(ctx context.Context, p proposal) error {
	p, err := m.canonical(ctx, p)
	if err != nil {
		return err
	}
	if err := m.ready(ctx); err != nil {
		return err
	}
	if err := m.checkBasis(ctx, p.basis); err != nil {
		return err
	}
	if m.pending != nil && sameProposal(*m.pending, p) {
		return nil
	}
	switch {
	case p.revision <= m.revision:
		return refused(ctx, "ownership proposal revision %d was already used", p.revision)
	case p.revision != m.revision+1:
		return refused(ctx, "ownership proposal revision %d is not the next revision %d", p.revision, m.revision+1)
	case m.pending != nil:
		return unready(ctx, "a different ownership proposal is pending")
	}
	b := p.basis
	b.owners = m.active
	m.pending = &proposal{revision: p.revision, basis: b, next: immutable.NewMap(p.next.Copy())}
	m.revision = p.revision
	return nil
}

// activatePending activates p, the pending proposal, from snapshot, its committed publication. snapshot must be the
// direct child of p's basis, by ID, record reference and sequence, in the same generation and with exactly the
// basis's ownership changed by p. Later catalog commits do not matter: snapshot is the publication itself, not the
// current snapshot. Replaying the anchor with its activated revision and a proposal consistent with its publication
// does nothing and leaves any newer pending proposal pending; it does not prove equality with a historical proposal.
func (m *machine) activatePending(ctx context.Context, p proposal, snapshot model.ImCatalogSnapshot) error {
	ev, err := evidenceOf(ctx, snapshot)
	if err != nil {
		return err
	}
	return m.activatePublication(ctx, p, ev)
}

// activatePublication is activatePending of ev, the publication's checked projection.
func (m *machine) activatePublication(ctx context.Context, p proposal, ev evidence) error {
	p, err := m.canonical(ctx, p)
	if err != nil {
		return err
	}
	if err := m.ready(ctx); err != nil {
		return err
	}
	if ev.snapshot.id == m.anchor.id {
		if m.activated != 0 && p.revision == m.activated && ev.snapshot == m.anchor && sameOwners(ev.owners, m.active) &&
			publishes(p, ev) {
			return nil
		}
		return refused(ctx, "snapshot %s is the activation anchor, not proposal revision %d's publication", ev.snapshot.id, p.revision)
	}
	if m.pending == nil || !sameProposal(*m.pending, p) {
		return refused(ctx, "ownership proposal revision %d is not pending", p.revision)
	}
	if !publishes(p, ev) {
		return refused(ctx, "snapshot %s does not publish exactly ownership proposal revision %d on basis %s", ev.snapshot.id,
			p.revision, p.basis.snapshot.id)
	}
	m.active, m.anchor, m.activated, m.pending = ev.owners, ev.snapshot, p.revision, nil
	return nil
}

// rejectPending discards the pending proposal p after outcome proved that its publication will never commit: an
// Uncommitted outcome, or a Conflicted one naming a current snapshot other than p's basis and the anchor.
// Cancellation, a timeout or an Indeterminate outcome cannot discard it, and neither can a Committed one, which only
// activatePending applies. p must be exactly the pending proposal, revision included. Rejection does not free p's
// revision for reuse.
func (m *machine) rejectPending(ctx context.Context, p proposal, outcome model.TransactionResult) error {
	p, err := m.canonical(ctx, p)
	if err != nil {
		return err
	}
	switch outcome.Type() {
	case model.TransactionResultTypeUncommitted:
	case model.TransactionResultTypeConflicted:
		c := outcome.Conflicted()
		if c.Current.IsZero() || c.Current == p.basis.snapshot.id {
			return invalid(ctx, "conflicted outcome's current snapshot %s does not succeed basis %s", c.Current, p.basis.snapshot.id)
		}
		if c.Current == m.anchor.id {
			return refused(ctx, "conflicted outcome's current snapshot %s is the activation anchor", c.Current)
		}
	case model.TransactionResultTypeCommitted, model.TransactionResultTypeIndeterminate:
		return refused(ctx, "a %s outcome cannot reject an ownership proposal", outcome.Type())
	default:
		return errors.ErrInvalidArgument(ctx, errors.New("rejection has no transaction outcome"))
	}
	if m.pending == nil || !sameProposal(*m.pending, p) {
		return refused(ctx, "the rejected ownership proposal revision %d is not pending", p.revision)
	}
	m.pending = nil
	return nil
}

// owner returns the active owner of table. It fails while ownership is inactive, and for a table without an active
// owner, which is not the same as one at epoch zero. A pending owner is never returned.
func (m *machine) owner(ctx context.Context, table model.TableID) (model.Owner, error) {
	if table.IsZero() {
		return model.Owner{}, errors.ErrInvalidArgument(ctx, errors.New("table is the nil UUID"))
	}
	if err := m.ready(ctx); err != nil {
		return model.Owner{}, err
	}
	o, ok := m.active.Get(table)
	if !ok {
		return model.Owner{}, errors.E(ctx, errors.CatTable, errors.TypeNotFound, fmt.Errorf("table %s has no active owner", table))
	}
	return o, nil
}

// check verifies that claimed is table's active owner: the same node, incarnation, replica, generation and the
// table's own epoch. The endpoint only routes requests, so it is not compared. A mismatch is a StaleOwner error. This
// checks local state only; it is neither a quorum-backed admission check nor a write permit.
func (m *machine) check(ctx context.Context, table model.TableID, claimed model.Owner) error {
	o, err := m.owner(ctx, table)
	if err != nil {
		return err
	}
	if claimed.Node != o.Node || claimed.Incarnation != o.Incarnation || claimed.ReplicaID != o.ReplicaID ||
		claimed.Generation != o.Generation || claimed.Epoch != o.Epoch {
		return errors.E(ctx, errors.CatTable, errors.TypeStaleOwner, fmt.Errorf("claimed owner of table %s is not its active owner at epoch %d", table, o.Epoch))
	}
	return nil
}

// isActive reports whether ownership has been activated.
func (m *machine) isActive() bool { return !m.anchor.id.IsZero() }

// ready requires active ownership.
func (m *machine) ready(ctx context.Context) error {
	if !m.isActive() {
		return unready(ctx, "table ownership of generation %s is not active", m.generation)
	}
	return nil
}

// checkHead rejects a locally observed head that cannot be the anchor or its descendant. Neither a later head nor
// its parent can reuse the anchor's parent ID, and different parent IDs cannot name the same immutable record
// location. Passing these local checks cannot prove ancestry. This check is not part of replicated command
// application or snapshot recovery.
func (a published) checkHead(ctx context.Context, head published) error {
	if head == a {
		return nil
	}
	if !a.parentID.IsZero() && (head.id == a.parentID || head.parentID == a.parentID) {
		return refused(ctx, "head %s reuses ownership anchor %s's predecessor", head.id, a.id)
	}
	if a.parent.Location != "" && head.parent.Location == a.parent.Location {
		return refused(ctx, "head %s reuses ownership anchor %s's predecessor record location", head.id, a.id)
	}
	if head.id == a.id || head.sequence <= a.sequence || (head.sequence-a.sequence == 1) != (head.parentID == a.id) {
		return refused(ctx, "head %s's identity, parent or sequence disagrees with ownership anchor %s", head.id, a.id)
	}
	return nil
}

// checkBasis requires b to be a possible successor of the anchor in the machine's generation, holding exactly the
// active ownership, with a successor sequence. A basis with the anchor's ID must be the anchor. Sequence order is
// only a sanity check: it does not prove ancestry.
func (m *machine) checkBasis(ctx context.Context, b basis) error {
	s, a := b.snapshot, m.anchor
	switch {
	case s.generation != m.generation || s.proof != a.proof:
		return refused(ctx, "basis %s is in generation %s, not %s", s.id, s.generation, m.generation)
	case s.id == a.id && s != a:
		return refused(ctx, "basis %s reuses the anchor's ID with different metadata", s.id)
	case s.sequence < a.sequence || s.sequence == a.sequence && s.id != a.id:
		return refused(ctx, "basis %s at sequence %d cannot descend from anchor %s at sequence %d", s.id, s.sequence, a.id, a.sequence)
	case s.sequence == math.MaxUint64:
		return refused(ctx, "basis %s has no successor sequence", s.id)
	case !sameOwners(b.owners, m.active):
		return refused(ctx, "basis %s's tables or owners are not the active ownership", s.id)
	}
	return nil
}

// canonical checks that p is well formed for the machine and returns a copy whose references keep only their
// Location and Digest. p needs a nonzero revision; a well-formed basis; and at least one table of its basis changed
// to a different process or endpoint in the machine's generation at exactly the next epoch. It does not compare p
// with the machine's state.
func (m *machine) canonical(ctx context.Context, p proposal) (proposal, error) {
	b := p.basis
	b.snapshot.parent, b.snapshot.proof, b.record = refOf(b.snapshot.parent), refOf(b.snapshot.proof), refOf(b.record)
	if err := validBasis(ctx, b); err != nil {
		return proposal{}, err
	}
	if p.revision == 0 {
		return proposal{}, errors.ErrInvalidArgument(ctx, errors.New("ownership proposal has no revision"))
	}
	if p.next.Len() == 0 {
		return proposal{}, errors.ErrInvalidArgument(ctx, errors.New("ownership proposal changes no table"))
	}
	for id, o := range p.next.All() {
		if err := validProcess(o); err != nil {
			return proposal{}, invalid(ctx, "ownership proposal's owner of table %s: %w", id, err)
		}
		prior, ok := b.owners.Get(id)
		switch {
		case !ok:
			return proposal{}, invalid(ctx, "ownership proposal names table %s, which its basis does not have", id)
		case o.Generation != m.generation:
			return proposal{}, invalid(ctx, "ownership proposal moves table %s to generation %s, not %s", id, o.Generation, m.generation)
		case sameProcess(o, prior):
			return proposal{}, invalid(ctx, "ownership proposal keeps table %s's owner", id)
		case prior.Epoch == math.MaxUint64 || o.Epoch != prior.Epoch+1:
			return proposal{}, invalid(ctx, "ownership proposal does not advance table %s's epoch %d by one", id, prior.Epoch)
		}
	}
	p.basis = b
	return p, nil
}

// evidenceOf projects snapshot onto ownership after checking the fields that ownership relies on, as validPublished
// and validTable do, and that its table IDs are unique. Cancellation observed before allocation, between tables
// or at handoff discards the projection, including its snapshot identity.
func evidenceOf(ctx context.Context, snapshot model.ImCatalogSnapshot) (evidence, error) {
	if err := ctx.Err(); err != nil {
		return evidence{}, contextError(ctx, err)
	}
	s := publishedOf(snapshot)
	if err := validPublished(ctx, s); err != nil {
		return evidence{}, err
	}
	tables := snapshot.GetTables()
	owners := make(map[model.TableID]model.Owner, tables.Len())
	for _, t := range tables.All() {
		if err := ctx.Err(); err != nil {
			return evidence{}, contextError(ctx, err)
		}
		id, o := t.GetID(), t.GetOwner()
		if _, ok := owners[id]; ok {
			return evidence{}, invalid(ctx, "snapshot %s repeats table ID %s", s.id, id)
		}
		if err := validTable(ctx, s, id, o); err != nil {
			return evidence{}, err
		}
		owners[id] = o
	}
	if err := ctx.Err(); err != nil {
		return evidence{}, contextError(ctx, err)
	}
	return evidence{snapshot: s, owners: immutable.NewMap(owners)}, nil
}

// publishedOf copies the snapshot's ownership lineage fields without inspecting or allocating its table owners.
func publishedOf(snapshot model.ImCatalogSnapshot) published {
	return published{
		id: snapshot.GetID(), parentID: snapshot.GetParentID(), parent: refOf(snapshot.GetParent()), sequence: snapshot.GetSequence(),
		generation: snapshot.GetGeneration(), proof: refOf(snapshot.GetGenerationProof()),
	}
}

// basisOf projects view, which must be current: its snapshot is its pointer's, with the same ID, sequence and
// generation record, not a historical ancestor. A mismatched pointer is rejected before allocating or walking table
// owners. A matching pointer still requires complete snapshot validation and does not prove currentness.
func basisOf(ctx context.Context, view catalog.View) (basis, error) {
	s, p := publishedOf(view.Snapshot), view.Pointer
	if p.SnapshotID != s.id || p.Sequence != s.sequence || refOf(p.GenerationProof) != s.proof || p.Snapshot.Location == "" {
		return basis{}, invalid(ctx, "current pointer does not match snapshot %s at sequence %d", s.id, s.sequence)
	}
	ev, err := evidenceOf(ctx, view.Snapshot)
	if err != nil {
		return basis{}, err
	}
	return basis{evidence: ev, record: refOf(p.Snapshot)}, nil
}

// validPublished checks the fields of s that ownership relies on: an ID, generation and generation record, and a
// parent other than s exactly when s is not genesis.
func validPublished(ctx context.Context, s published) error {
	switch {
	case s.id.IsZero() || s.generation.IsZero() || s.proof.Location == "":
		return invalid(ctx, "snapshot %s lacks an ID, generation or generation record", s.id)
	case s.parentID == s.id:
		return invalid(ctx, "snapshot %s is its own parent", s.id)
	case s.sequence == 0 && (!s.parentID.IsZero() || s.parent != model.ObjectRef{}):
		return invalid(ctx, "genesis snapshot %s has a parent", s.id)
	case s.sequence != 0 && (s.parentID.IsZero() || s.parent.Location == ""):
		return invalid(ctx, "snapshot %s at sequence %d has no parent", s.id, s.sequence)
	}
	return nil
}

// validTable checks one table of snapshot s: a nonzero ID and a well-formed owner in s's generation.
func validTable(ctx context.Context, s published, id model.TableID, o model.Owner) error {
	if id.IsZero() {
		return invalid(ctx, "snapshot %s has a nil table ID", s.id)
	}
	if err := validProcess(o); err != nil {
		return invalid(ctx, "snapshot %s's owner of table %s: %w", s.id, id, err)
	}
	if o.Generation != s.generation {
		return invalid(ctx, "snapshot %s's owner of table %s is in generation %s", s.id, id, o.Generation)
	}
	return nil
}

// validBasis checks b as basisOf does: a well-formed snapshot and tables and a reference to its record.
func validBasis(ctx context.Context, b basis) error {
	if err := validPublished(ctx, b.snapshot); err != nil {
		return err
	}
	if b.record.Location == "" {
		return invalid(ctx, "basis %s has no record reference", b.snapshot.id)
	}
	for id, o := range b.owners.All() {
		if err := validTable(ctx, b.snapshot, id, o); err != nil {
			return err
		}
	}
	return nil
}

// publishes reports whether ev is the publication of p: the direct child of p's basis, by ID, record reference and
// sequence, with the basis's generation record and exactly the basis's ownership changed by p. It compares the
// published owners against the basis and proposed replacements without copying the full inventory.
func publishes(p proposal, ev evidence) bool {
	b, s := p.basis, ev.snapshot
	if b.snapshot.sequence == math.MaxUint64 || s.sequence != b.snapshot.sequence+1 || s.parentID != b.snapshot.id ||
		s.parent != b.record || s.generation != b.snapshot.generation || s.proof != b.snapshot.proof {
		return false
	}
	if ev.owners.Len() != b.owners.Len() {
		return false
	}
	replaced := 0
	for id, want := range b.owners.All() {
		if next, ok := p.next.Get(id); ok {
			want = next
			replaced++
		}
		if got, ok := ev.owners.Get(id); !ok || got != want {
			return false
		}
	}
	return replaced == p.next.Len()
}

// sameProcess reports whether a and b name the same node, process, replica and endpoint, ignoring generation and
// epoch.
func sameProcess(a, b model.Owner) bool {
	return a.Node == b.Node && a.Incarnation == b.Incarnation && a.ReplicaID == b.ReplicaID && a.Endpoint == b.Endpoint
}

// sameOwners reports whether a and b map the same tables to identical owners.
func sameOwners(a, b immutable.Map[model.TableID, model.Owner]) bool {
	if a.Len() != b.Len() {
		return false
	}
	for id, o := range a.All() {
		if p, ok := b.Get(id); !ok || p != o {
			return false
		}
	}
	return true
}

// sameProposal reports whether a and b are the same proposal: the same revision, basis identity, record and
// ownership, and the same next owners.
func sameProposal(a, b proposal) bool {
	return a.revision == b.revision && a.basis.snapshot == b.basis.snapshot && a.basis.record == b.basis.record &&
		sameOwners(a.basis.owners, b.basis.owners) && sameOwners(a.next, b.next)
}

// refOf returns r's persisted part, its Location and Digest.
func refOf(r model.ObjectRef) model.ObjectRef {
	return model.ObjectRef{Location: r.Location, Digest: r.Digest}
}

// invalid is a malformed input: a permanent InvalidArgument error.
func invalid(ctx context.Context, format string, a ...any) error {
	return errors.ErrInvalidArgument(ctx, fmt.Errorf(format, a...))
}

// refused is a well-formed transition that does not match the machine's state: a permanent PreconditionFailed error,
// since the same transition is refused again.
func refused(ctx context.Context, format string, a ...any) error {
	return errors.E(ctx, errors.CatConflict, errors.TypePreconditionFailed, errors.Join(fmt.Errorf(format, a...), errors.ErrPermanent))
}

// unready is a transition or lookup the machine cannot take yet: a nonpermanent PreconditionFailed error.
func unready(ctx context.Context, format string, a ...any) error {
	return errors.E(ctx, errors.CatConflict, errors.TypePreconditionFailed, fmt.Errorf(format, a...))
}
