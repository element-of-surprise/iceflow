package catalog

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"strings"

	"google.golang.org/protobuf/proto"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
)

// chainHead is the latest current snapshot this Store authenticated: its hash-linked ancestry reaches its
// generation's activation, and that generation's record and signed authorization were verified. It holds only values,
// so the Store's cached head is read-only to every call that shares it.
type chainHead struct {
	valid      bool
	id         model.SnapshotID
	digest     model.Digest
	sequence   uint64
	generation model.GenerationID
	proof      model.ObjectRef
	// activation references the snapshot that activated the generation.
	activation activationRef
}

// activationRef is a stored snapshot reference as values: the snapshot that activated a generation. Two references
// are the same exactly when they are ==.
type activationRef struct {
	id       model.SnapshotID
	location string
	sha256   string
	sequence uint64
}

// activationRefOf is the value of a stored snapshot reference.
func activationRefOf(ctx context.Context, r *storage.SnapshotRef) (activationRef, error) {
	id, err := storedID[model.SnapshotID](ctx, "activation snapshot ID", r.GetSnapshotId())
	if err != nil {
		return activationRef{}, err
	}
	return activationRef{id: id, location: r.GetLocation(), sha256: r.GetSha256(), sequence: r.GetSequence()}, nil
}

// generationRecord is a verified generation record as the values its readers use. It holds no part of the decoded
// record, so the Store's cache shares it read-only.
type generationRecord struct {
	id model.GenerationID
	// authorization is the record's verified signed authorization.
	authorization model.ObjectRef
	// predecessor is a recovery generation's predecessor. It is zero, without a generation, for a genesis generation.
	predecessor predecessor
	// assignments are the record's table assignments, ordered by namespace, then name.
	assignments immutable.Slice[assignment]
}

// genesis reports a genesis generation. Every other verified generation is a recovery.
func (g generationRecord) genesis() bool { return g.predecessor.generation.IsZero() }

// predecessor is the generation a recovery generation recovers: its ID, the record its snapshots were published
// under and the snapshot that activated it.
type predecessor struct {
	generation model.GenerationID
	record     model.ObjectRef
	activation activationRef
}

// assignment is a generation's assignment of one table to its owner.
type assignment struct {
	namespace, name string
	id              model.TableID
	owner           model.Owner
}

// ownerOf is the value of a stored owner.
func ownerOf(ctx context.Context, o *pb.Owner) (model.Owner, error) {
	generation, err := storedID[model.GenerationID](ctx, "owner generation", o.GetGeneration())
	if err != nil {
		return model.Owner{}, err
	}
	return model.Owner{
		Node: model.NodeID(o.GetNodeId()), Incarnation: o.GetProcessIncarnation(), ReplicaID: o.GetReplicaId(),
		Endpoint: o.GetEndpoint(), Generation: generation, Epoch: o.GetEpoch(),
	}, nil
}

// generationOf projects a verified generation record, signed by the authorization at auth, onto its values.
func generationOf(ctx context.Context, record *storage.GenerationRecord, auth model.ObjectRef) (generationRecord, error) {
	id, err := storedID[model.GenerationID](ctx, "generation", record.GetGeneration())
	if err != nil {
		return generationRecord{}, err
	}
	g := generationRecord{id: id, authorization: auth}
	if r := record.GetRecovery(); r != nil {
		proof, err := storageRef(ctx, r.GetGenerationRecord())
		if err != nil {
			return generationRecord{}, err
		}
		generation, err := storedID[model.GenerationID](ctx, "predecessor generation", r.GetGeneration())
		if err != nil {
			return generationRecord{}, err
		}
		activation, err := activationRefOf(ctx, r.GetActivationSnapshot())
		if err != nil {
			return generationRecord{}, err
		}
		g.predecessor = predecessor{generation: generation, record: proof, activation: activation}
	}
	assignments := make([]assignment, 0, len(record.GetAssignments()))
	for _, a := range record.GetAssignments() {
		t := a.GetTable()
		table, err := storedID[model.TableID](ctx, "assigned table UUID", t.GetTableUuid())
		if err != nil {
			return generationRecord{}, err
		}
		owner, err := ownerOf(ctx, a.GetOwner())
		if err != nil {
			return generationRecord{}, err
		}
		assignments = append(assignments, assignment{
			namespace: t.GetTable().GetNamespace(), name: t.GetTable().GetName(), id: table, owner: owner,
		})
	}
	g.assignments = immutable.NewSlice(assignments)
	return g, nil
}

// verified is an authenticated current pointer and snapshot.
type verified struct {
	view    View
	pointer stored
	digest  model.Digest
	head    chainHead
	// proof is calibrated from the pointer read's response, or zero when that timing supplies no authority.
	proof serverProof
}

// Current returns the authenticated current catalog view.
func (s *Store) Current(ctx context.Context) (View, error) {
	if err := s.begin(ctx); err != nil {
		return View{}, err
	}
	defer s.end()
	v, err := s.current(ctx)
	if err != nil {
		return View{}, err
	}
	return v.view, nil
}

// At returns a snapshot of the authenticated current catalog's committed ancestry.
func (s *Store) At(ctx context.Context, id model.SnapshotID) (model.ImCatalogSnapshot, error) {
	snapshot, _, err := s.AtRecord(ctx, id)
	return snapshot, err
}

// AtRecord resolves the same committed ancestor as [Store.At] and returns the canonical location and verified byte
// digest of that exact snapshot record from the same chain walk. Failure returns neither value. A record key is
// an observation, not a pin, a grant, an account identity or proof that the snapshot is still current.
func (s *Store) AtRecord(ctx context.Context, id model.SnapshotID) (model.ImCatalogSnapshot, model.ObjectKey, error) {
	if err := s.begin(ctx); err != nil {
		return model.ImCatalogSnapshot{}, model.ObjectKey{}, err
	}
	defer s.end()
	snapshot, digest, err := s.at(ctx, id)
	if err != nil {
		return model.ImCatalogSnapshot{}, model.ObjectKey{}, err
	}
	return snapshot, model.NewObjectKey(s.layout.location(snapshotName(id)), digest), nil
}

// at resolves an exact committed ancestor and its verified record digest while the caller owns a Store operation.
func (s *Store) at(ctx context.Context, id model.SnapshotID) (model.ImCatalogSnapshot, model.Digest, error) {
	if id.IsZero() {
		return model.ImCatalogSnapshot{}, model.Digest{}, errors.ErrInvalidArgument(ctx, errors.New("snapshot ID is the nil UUID"))
	}
	v, err := s.current(ctx)
	if err != nil {
		return model.ImCatalogSnapshot{}, model.Digest{}, err
	}
	return s.ancestor(ctx, v.view.Snapshot, v.digest, id)
}

// ancestor walks the verified hash-linked parents of from, whose bytes have digest, and returns id's snapshot and digest.
func (s *chainVerifier) ancestor(ctx context.Context, from model.ImCatalogSnapshot, digest model.Digest, id model.SnapshotID) (model.ImCatalogSnapshot, model.Digest, error) {
	cur := from
	for cur.GetID() != id {
		if cur.GetSequence() == 0 {
			return model.ImCatalogSnapshot{}, model.Digest{}, errors.E(ctx, errors.CatCatalog, errors.TypeNotFound,
				errors.Join(fmt.Errorf("snapshot %s is not in the current catalog's ancestry", id), errors.ErrPermanent))
		}
		parent, pdigest, err := s.parent(ctx, cur)
		if err != nil {
			return model.ImCatalogSnapshot{}, model.Digest{}, err
		}
		cur, digest = parent, pdigest
	}
	return cur, digest, nil
}

// current reads, authenticates and returns the current pointer and snapshot, and records its head in the history
// frontiers. A promotion's capture walks the head's ancestry on ctx, so a section holding the lifetime gate uses
// authenticated instead.
func (s *Store) current(ctx context.Context) (verified, error) {
	v, err := s.authenticated(ctx)
	if err != nil {
		return verified{}, err
	}
	// A timing that supplies no authority only leaves the history window unbounded by this read.
	if v.proof.known() {
		if err := s.observe(ctx, v); err != nil {
			return verified{}, err
		}
	}
	return v, nil
}

// authenticated reads, authenticates and returns the current pointer and snapshot without recording it in the history
// frontiers. It reads older snapshots only to authenticate a head the chain cache does not hold.
func (s *chainVerifier) authenticated(ctx context.Context) (verified, error) {
	// Only a head verified before this pointer read can prove the pointer moved backwards.
	s.mu.Lock()
	cached := s.chain
	s.mu.Unlock()
	var record storage.CurrentRecord
	obj, err := s.readRecord(ctx, currentName, &record)
	if err != nil {
		if kindOf(err) == errors.TypeNotFound {
			return verified{}, errors.E(ctx, errors.CatCatalog, errors.TypeNotFound,
				fmt.Errorf("catalog has no current pointer; it must be bootstrapped: %w", err))
		}
		return verified{}, err
	}
	pointer, err := pointerOf(ctx, &record)
	if err != nil {
		return verified{}, err
	}
	snapshot, err := s.readSnapshot(ctx, "current snapshot", pointer.SnapshotID, pointer.Snapshot)
	if err != nil {
		return verified{}, err
	}
	if err := matchPointer(ctx, pointer, &snapshot); err != nil {
		return verified{}, err
	}
	head, err := s.authenticate(ctx, cached, snapshot, pointer.Snapshot.Digest)
	if err != nil {
		return verified{}, err
	}
	v := verified{view: View{Pointer: pointer, Snapshot: snapshot, ETag: obj.etag}, pointer: obj, digest: pointer.Snapshot.Digest, head: head}
	// The server served the pointer before its response's Date, so the snapshot was current before the receipt's
	// upper bound. Historical authentication needs no clock sample.
	if proof, err := calibrate(obj.timing, s.clockPolicy); err == nil {
		v.proof = proof
	}
	return v, nil
}

// pointerOf converts a decoded current record.
func pointerOf(ctx context.Context, r *storage.CurrentRecord) (model.CurrentPointer, error) {
	p := model.CurrentPointer{Version: r.GetFormatVersion()}
	var err error
	if g := r.GetGenesis(); g != nil {
		p.SnapshotID, err = storedID[model.SnapshotID](ctx, "current snapshot ID", g.GetSnapshotId())
		if err == nil {
			p.Snapshot, err = refOf(ctx, g.GetSnapshotLocation(), g.GetSnapshotSha256())
		}
		if err == nil {
			p.GenerationProof, err = storageRef(ctx, g.GetGenerationRecord())
		}
		return p, err
	}
	pub := r.GetPublished()
	body := pub.GetBody()
	p.Sequence = body.GetSequence()
	p.Transaction = model.TransactionID(body.GetTransactionId())
	p.Attempt = model.AttemptID(body.GetAttemptId())
	for _, step := range []func() error{
		func() (e error) {
			p.SnapshotID, e = storedID[model.SnapshotID](ctx, "current snapshot ID", body.GetSnapshotId())
			return
		},
		func() (e error) {
			p.Snapshot, e = refOf(ctx, body.GetSnapshotLocation(), pub.GetSnapshotSha256())
			return
		},
		func() (e error) { p.RequestDigest, e = digestOf(ctx, body.GetRequestDigest()); return },
		func() (e error) { p.ProposalDigest, e = digestOf(ctx, pub.GetProposalDigest()); return },
		func() (e error) { p.GenerationProof, e = storageRef(ctx, body.GetGenerationRecord()); return },
	} {
		if err := step(); err != nil {
			return model.CurrentPointer{}, err
		}
	}
	return p, nil
}

// digestOf decodes one canonical lowercase SHA-256 from a catalog record. Malformed input returns a zero
// digest and a corruption error without including the record's untrusted text in the diagnostic.
func digestOf(ctx context.Context, text string) (model.Digest, error) {
	var d model.Digest
	if len(text) != hexDigest || !hexText.MatchString(text) {
		return d, corrupt(ctx, "catalog digest is not a canonical SHA-256")
	}
	if _, err := hex.Decode(d[:], []byte(text)); err != nil {
		return model.Digest{}, corrupt(ctx, "invalid catalog digest: %v", err)
	}
	return d, nil
}

func refOf(ctx context.Context, location, sha string) (model.ObjectRef, error) {
	d, err := digestOf(ctx, sha)
	return model.ObjectRef{Location: location, Digest: d}, err
}

func storageRef(ctx context.Context, r *storage.Ref) (model.ObjectRef, error) {
	return refOf(ctx, r.GetLocation(), r.GetSha256())
}

func snapshotRefOf(ctx context.Context, r *storage.SnapshotRef) (model.ObjectRef, error) {
	return refOf(ctx, r.GetLocation(), r.GetSha256())
}

func sameRef(a, b model.ObjectRef) bool { return a.Location == b.Location && a.Digest == b.Digest }

// readSnapshot reads and decodes the snapshot id that ref references, which must lie at its layout name.
func (s *chainVerifier) readSnapshot(ctx context.Context, what string, id model.SnapshotID, ref model.ObjectRef) (model.ImCatalogSnapshot, error) {
	obj, err := s.readRef(ctx, what, ref, snapshotName(id), maxRecordBytes)
	if err != nil {
		return model.ImCatalogSnapshot{}, err
	}
	snapshot, err := DecodeSnapshot(ctx, obj.data, ref.Digest)
	if err != nil {
		return model.ImCatalogSnapshot{}, err
	}
	if snapshot.GetID() != id {
		return model.ImCatalogSnapshot{}, corrupt(ctx, "%s %s holds snapshot %s", what, ref.Location, snapshot.GetID())
	}
	return snapshot, nil
}

// parent reads and decodes the hash-linked parent of a published snapshot.
func (s *chainVerifier) parent(ctx context.Context, child model.ImCatalogSnapshot) (model.ImCatalogSnapshot, model.Digest, error) {
	ref := child.GetParent()
	parent, err := s.readSnapshot(ctx, "parent snapshot", child.GetParentID(), ref)
	if err != nil {
		return model.ImCatalogSnapshot{}, model.Digest{}, err
	}
	if parent.GetSequence()+1 != child.GetSequence() {
		return model.ImCatalogSnapshot{}, model.Digest{}, corrupt(ctx, "snapshot %s at sequence %d has parent %s at sequence %d",
			child.GetID(), child.GetSequence(), parent.GetID(), parent.GetSequence())
	}
	return parent, ref.Digest, nil
}

// matchPointer requires every field the pointer repeats to equal its snapshot's.
func matchPointer(ctx context.Context, p model.CurrentPointer, snapshot *model.ImCatalogSnapshot) error {
	switch {
	case p.Sequence != snapshot.GetSequence(),
		p.Transaction != snapshot.GetTransaction(),
		p.Attempt != snapshot.GetAttempt(),
		p.RequestDigest != snapshot.GetRequestDigest(),
		p.ProposalDigest != snapshot.GetProposalDigest(),
		!sameRef(p.GenerationProof, snapshot.GetGenerationProof()):
		return corrupt(ctx, "current pointer does not match snapshot %s", snapshot.GetID())
	}
	return nil
}

func (h chainHead) snapshotRef(location string) *storage.SnapshotRef {
	return &storage.SnapshotRef{SnapshotId: h.id.String(), Location: location, Sha256: digestText(h.digest), Sequence: h.sequence}
}

// authenticate verifies the hash-linked ancestry of snapshot back to its generation's activation, the activation of
// each generation it crosses, and their records and signed authorizations. A walk stops at the last verified head.
func (s *chainVerifier) authenticate(ctx context.Context, cached chainHead, snapshot model.ImCatalogSnapshot, digest model.Digest) (chainHead, error) {
	head := chainHead{
		valid: true, id: snapshot.GetID(), digest: digest, sequence: snapshot.GetSequence(),
		generation: snapshot.GetGeneration(), proof: snapshot.GetGenerationProof(),
	}
	if cached.valid && cached.id == head.id && cached.digest == digest {
		return cached, nil
	}
	if cached.valid && cached.sequence > head.sequence {
		return chainHead{}, corrupt(ctx, "current snapshot %s at sequence %d precedes verified sequence %d",
			head.id, head.sequence, cached.sequence)
	}
	if _, err := s.generation(ctx, head.generation, head.proof); err != nil {
		return chainHead{}, err
	}

	// anchor is a predecessor activation a recovery generation's signed authorization names; the walk must reach it.
	var anchor *activationRef
	// A verified activation names a snapshot, so the zero activationRef means the walk has not reached one yet.
	unset := activationRef{}
	cur, curDigest := snapshot, digest
	for {
		curRef := activationRef{
			id: cur.GetID(), location: s.layout.location(snapshotName(cur.GetID())), sha256: digestText(curDigest), sequence: cur.GetSequence(),
		}
		if cached.valid && cached.id == cur.GetID() && cached.digest == curDigest {
			if anchor != nil && cached.activation != *anchor {
				return chainHead{}, corrupt(ctx, "recovery predecessor activation is not the verified activation of %s", cached.generation)
			}
			if head.activation == unset {
				head.activation = cached.activation
			}
			break
		}
		// The pointer only ever moves to a child of itself, so its ancestry passes through every head verified before it
		// was read.
		if cached.valid && cur.GetSequence() <= cached.sequence {
			return chainHead{}, corrupt(ctx, "snapshot %s at sequence %d forks from verified snapshot %s", cur.GetID(), cur.GetSequence(), cached.id)
		}
		if cur.GetSequence() == 0 {
			if anchor != nil && curRef != *anchor {
				return chainHead{}, corrupt(ctx, "recovery predecessor activation is not genesis snapshot %s", cur.GetID())
			}
			if err := s.genesis(ctx, &cur, curDigest); err != nil {
				return chainHead{}, err
			}
			if head.activation == unset {
				head.activation = curRef
			}
			break
		}
		parent, parentDigest, err := s.parent(ctx, cur)
		if err != nil {
			return chainHead{}, err
		}
		if parent.GetGeneration() == cur.GetGeneration() {
			if !sameRef(parent.GetGenerationProof(), cur.GetGenerationProof()) {
				return chainHead{}, corrupt(ctx, "generation %s changes its proof without a new generation", cur.GetGeneration())
			}
			cur, curDigest = parent, parentDigest
			continue
		}
		// cur activates its generation, which must be a recovery from parent's generation.
		if anchor != nil && curRef != *anchor {
			return chainHead{}, corrupt(ctx, "recovery predecessor activation is not generation %s's activation %s", cur.GetGeneration(), cur.GetID())
		}
		activated, err := s.generation(ctx, cur.GetGeneration(), cur.GetGenerationProof())
		if err != nil {
			return chainHead{}, err
		}
		if err := activates(ctx, &parent, &cur, activated); err != nil {
			return chainHead{}, err
		}
		predecessor := activated.predecessor
		switch {
		case activated.genesis():
			return chainHead{}, corrupt(ctx, "generation %s is activated after generation %s without recovery", cur.GetGeneration(), parent.GetGeneration())
		case predecessor.generation != parent.GetGeneration():
			return chainHead{}, corrupt(ctx, "generation %s recovers %s, not %s", cur.GetGeneration(), predecessor.generation, parent.GetGeneration())
		case !sameRef(predecessor.record, parent.GetGenerationProof()):
			return chainHead{}, corrupt(ctx, "generation %s's predecessor record is not the one its parent was published under", cur.GetGeneration())
		}
		if head.activation == unset {
			head.activation = curRef
		}
		anchor = &predecessor.activation
		cur, curDigest = parent, parentDigest
	}

	s.mu.Lock()
	if !s.chain.valid || s.chain.sequence < head.sequence {
		s.chain = head
	}
	s.mu.Unlock()
	return head, nil
}

// activates requires cur, which activates record's recovery generation after parent, to be the ownership-only
// transaction that record proposes: parent's namespace grants and tables, each now owned exactly as record assigns
// it, at a higher epoch. Later commits in the generation are not bound to record, so a same-generation replacement
// needs no new generation.
func activates(ctx context.Context, parent, cur *model.ImCatalogSnapshot, record generationRecord) error {
	was, err := snapshotRecord(&budget{ctx: ctx}, parent)
	if err == nil {
		var now *storage.SnapshotRecord
		if now, err = snapshotRecord(&budget{ctx: ctx}, cur); err == nil {
			return retains(ctx, was.GetPublished().GetBody(), now.GetPublished().GetBody(), record)
		}
	}
	if ctx.Err() != nil {
		return contextError(ctx, err)
	}
	return corrupt(ctx, "generation %s's activation %s cannot be compared with its parent: %v", record.id, cur.GetID(), err)
}

// retains compares the stored bodies of an activation, now, and its parent, was, which activates may modify.
func retains(ctx context.Context, was, now *storage.SnapshotBody, record generationRecord) error {
	tables, assignments := now.GetTables(), record.assignments
	switch {
	case len(tables) != assignments.Len():
		return corrupt(ctx, "generation %s's activation has %d tables but %d assignments", record.id, len(tables), assignments.Len())
	case len(tables) != len(was.GetTables()):
		return corrupt(ctx, "generation %s's activation does not keep its parent's tables", record.id)
	case !proto.Equal(&storage.SnapshotBody{NamespaceCreateGrants: was.GetNamespaceCreateGrants()},
		&storage.SnapshotBody{NamespaceCreateGrants: now.GetNamespaceCreateGrants()}):
		return corrupt(ctx, "generation %s's activation does not keep its parent's namespace create grants", record.id)
	}
	// Tables and assignments are both ordered by namespace, then name.
	for i, table := range tables {
		previous, a := was.GetTables()[i], assignments.Get(i)
		switch {
		case a.namespace != table.GetTable().GetNamespace() || a.name != table.GetTable().GetName() ||
			a.id.String() != table.GetTableUuid() || !proto.Equal(storedOwner(a.owner), table.GetOwner()):
			return corrupt(ctx, "generation %s's activation does not own table %s as the generation assigns it", record.id, table.GetTableUuid())
		case table.GetOwner().GetEpoch() <= previous.GetOwner().GetEpoch():
			return corrupt(ctx, "generation %s's activation does not increase table %s's epoch", record.id, table.GetTableUuid())
		}
		table.Owner, previous.Owner = nil, nil
		if !proto.Equal(table, previous) {
			return corrupt(ctx, "generation %s's activation does not keep table %s", record.id, table.GetTableUuid())
		}
	}
	return nil
}

func memberOf(record *storage.GenerationRecord, o model.Owner) bool {
	for _, m := range record.GetMembers() {
		if model.NodeID(m.GetNodeId()) == o.Node && m.GetProcessIncarnation() == o.Incarnation &&
			m.GetReplicaId() == o.ReplicaID && m.GetEndpoint() == o.Endpoint {
			return true
		}
	}
	return false
}

// generation returns the values of the content-addressed generation record ref names for generation id, which
// [Store.loadGeneration] verified with its signed authorization: from the Store's cache when it holds them, or else
// loaded and then cached. It does not check validity windows: a historical expiry does not deactivate a generation.
func (s *chainVerifier) generation(ctx context.Context, id model.GenerationID, ref model.ObjectRef) (generationRecord, error) {
	s.mu.Lock()
	cached, ok := s.generations[ref.Digest]
	s.mu.Unlock()
	if ok && cached.id == id && ref.Location == s.layout.location(generationName(id, digestText(ref.Digest))) {
		return cached, nil
	}
	f, err := s.loadGeneration(ctx, id, ref)
	if err != nil {
		return generationRecord{}, err
	}
	s.mu.Lock()
	s.generations[ref.Digest] = f.record
	s.mu.Unlock()
	return f.record, nil
}

// freshGeneration is a generation record and its signed authorization as one uncached [Store.loadGeneration] read and
// verified them. Only its [freshGeneration.record] may enter the Store's cache: [freshGeneration.members] answers only
// the activation observation that requires the authorization's window to hold, [freshGeneration.body] is a decoded
// protobuf the read alone owns, and [freshGeneration.timing] describes only that read.
type freshGeneration struct {
	// record is the verified record's values, which [Store.generation] may cache.
	record generationRecord
	// members are the verified record's bootstrap voters, in a slice that this read alone allocated and owns.
	members immutable.Slice[BootstrapMember]
	// body is the verified authorization's body.
	body *storage.AuthorizationBody
	// timing is the timing of the read that returned the authorization's bytes.
	timing blob.Time
}

// loadGeneration reads, without consulting or filling the Store's cache, the content-addressed generation record ref
// names for generation id and its signed authorization, and verifies the record's bytes, location, generation and
// assignments and that the authorization authorizes it, including a fresh check of its signature. It also projects the
// record's bootstrap voters. It does not check validity windows.
func (s *chainVerifier) loadGeneration(ctx context.Context, id model.GenerationID, ref model.ObjectRef) (freshGeneration, error) {
	record := &storage.GenerationRecord{}
	if _, err := s.readRefRecord(ctx, "generation record", ref, generationName(id, digestText(ref.Digest)), record); err != nil {
		return freshGeneration{}, err
	}
	if record.GetGeneration() != id.String() {
		return freshGeneration{}, corrupt(ctx, "generation record %s is for generation %s", ref.Location, record.GetGeneration())
	}
	if err := checkAssignments(ctx, record); err != nil {
		return freshGeneration{}, err
	}
	authRef, err := storageRef(ctx, record.GetAuthorization())
	if err != nil {
		return freshGeneration{}, err
	}
	auth := &storage.AuthorizationRecord{}
	obj, err := s.readRefRecord(ctx, "authorization", authRef, "", auth)
	if err != nil {
		return freshGeneration{}, err
	}
	if err := s.authorizes(ctx, auth, authRef, record); err != nil {
		return freshGeneration{}, err
	}
	g, err := generationOf(ctx, record, authRef)
	if err != nil {
		return freshGeneration{}, err
	}
	return freshGeneration{record: g, members: bootstrapMembers(record), body: auth.GetBody(), timing: obj.timing}, nil
}

// bootstrapMembers projects a verified record's members, in the record's order, onto values in a slice it allocates,
// which shares nothing with the record.
func bootstrapMembers(record *storage.GenerationRecord) immutable.Slice[BootstrapMember] {
	members := make([]BootstrapMember, 0, len(record.GetMembers()))
	for _, m := range record.GetMembers() {
		members = append(members, BootstrapMember{
			Node: model.NodeID(m.GetNodeId()), Incarnation: m.GetProcessIncarnation(), ReplicaID: m.GetReplicaId(),
			Endpoint: m.GetEndpoint(), RaftEndpoint: m.GetRaftEndpoint(), Weight: m.GetWeight(),
		})
	}
	return immutable.NewSlice(members)
}

// checkAssignments requires each table assignment to name a member of the record's generation as an owner in that
// generation.
func checkAssignments(ctx context.Context, record *storage.GenerationRecord) error {
	for _, a := range record.GetAssignments() {
		o := a.GetOwner()
		owner := model.Owner{Node: model.NodeID(o.GetNodeId()), Incarnation: o.GetProcessIncarnation(), ReplicaID: o.GetReplicaId(), Endpoint: o.GetEndpoint()}
		if o.GetGeneration() != record.GetGeneration() {
			return corrupt(ctx, "generation %s assigns table %s to an owner of generation %s",
				record.GetGeneration(), a.GetTable().GetTableUuid(), o.GetGeneration())
		}
		if !memberOf(record, owner) {
			return corrupt(ctx, "generation %s assigns table %s to a non-member", record.GetGeneration(), a.GetTable().GetTableUuid())
		}
	}
	return nil
}

// authorizes verifies that the signed authorization at authRef authorizes the generation record in this scope.
func (s *chainVerifier) authorizes(ctx context.Context, auth *storage.AuthorizationRecord, authRef model.ObjectRef, record *storage.GenerationRecord) error {
	body := auth.GetBody()
	var want string
	switch {
	case record.GetGenesis() != nil && body.GetGenesis() != nil:
		want = genesisAuthorizationName(body.GetAuthorizationId())
	case record.GetRecovery() != nil && body.GetRecovery() != nil:
		r, b := record.GetRecovery(), body.GetRecovery()
		if r.GetGeneration() != b.GetGeneration() || !proto.Equal(r.GetActivationSnapshot(), b.GetActivationSnapshot()) {
			return corrupt(ctx, "generation %s's predecessor is not the one its authorization names", record.GetGeneration())
		}
		if r.GetGeneration() == record.GetGeneration() {
			return corrupt(ctx, "generation %s recovers itself", record.GetGeneration())
		}
		want = recoveryAuthorizationName(body.GetAuthorizationId())
	default:
		return corrupt(ctx, "generation %s's origin is not its authorization's", record.GetGeneration())
	}
	scope := body.GetCatalog()
	switch {
	case authRef.Location != s.layout.location(want):
		return corrupt(ctx, "authorization %s is not at %s", authRef.Location, s.layout.location(want))
	case scope.GetAccount() != s.layout.scope.Account || scope.GetContainer() != s.layout.scope.Container ||
		scope.GetPrefix() != s.layout.scope.Prefix:
		return corrupt(ctx, "authorization %s is for another catalog", body.GetAuthorizationId())
	case body.GetTargetGeneration() != record.GetGeneration():
		return corrupt(ctx, "authorization %s targets generation %s, not %s", body.GetAuthorizationId(), body.GetTargetGeneration(), record.GetGeneration())
	case body.GetMemberSetSha256() != record.GetMemberSetSha256():
		return corrupt(ctx, "authorization %s authorizes another member set", body.GetAuthorizationId())
	}
	return s.verifySignature(ctx, auth)
}

// verifySignature verifies the authorization's mandatory detached compact JWS.
func (s *chainVerifier) verifySignature(ctx context.Context, auth *storage.AuthorizationRecord) error {
	if auth.Signature == nil {
		return corrupt(ctx, "authorization %s is unsigned", auth.GetBody().GetAuthorizationId())
	}
	header64, signature64, ok := strings.Cut(auth.GetSignature(), "..")
	if !ok {
		return corrupt(ctx, "authorization signature is not a detached compact JWS")
	}
	enc := base64.RawURLEncoding.Strict()
	header, err := enc.DecodeString(header64)
	if err != nil {
		return corrupt(ctx, "authorization JWS header is not base64url: %w", err)
	}
	signature, err := enc.DecodeString(signature64)
	if err != nil || len(signature) == 0 {
		return corrupt(ctx, "authorization JWS signature is not base64url")
	}
	alg, kid, err := jwsHeader(header)
	if err != nil {
		return corrupt(ctx, "authorization JWS header: %w", err)
	}
	payload, err := authorizationPayload(ctx, auth.GetBody())
	if err != nil {
		return codecError(ctx, errors.CatStorage, errors.TypeCorruptMetadata, err)
	}
	input := header64 + "." + base64.RawURLEncoding.EncodeToString(payload)
	check := SignatureCheck{Algorithm: alg, KeyID: kid, SigningInput: []byte(input), Signature: signature}
	if err := s.signatures.VerifySignature(ctx, check); err != nil {
		switch kindOf(err) {
		case errors.TypeTemporaryUnavailable, errors.TypeCanceled, errors.TypeDeadlineExceeded:
			return err
		}
		return corrupt(ctx, "authorization %s's signature does not verify: %w", auth.GetBody().GetAuthorizationId(), err)
	}
	return nil
}

// jwsHeader parses a protected header holding exactly a string alg other than none and a string kid.
func jwsHeader(data []byte) (alg, kid string, err error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	if t, err := dec.Token(); err != nil || t != json.Delim('{') {
		return "", "", errors.New("is not a JSON object")
	}
	seen := map[string]bool{}
	for dec.More() {
		t, err := dec.Token()
		if err != nil {
			return "", "", err
		}
		key, _ := t.(string)
		if seen[key] || (key != "alg" && key != "kid") {
			return "", "", fmt.Errorf("has a repeated or unsupported member %q", key)
		}
		seen[key] = true
		t, err = dec.Token()
		if err != nil {
			return "", "", err
		}
		value, ok := t.(string)
		if !ok || value == "" {
			return "", "", fmt.Errorf("member %q is not a nonempty string", key)
		}
		if key == "alg" {
			alg = value
		} else {
			kid = value
		}
	}
	if t, err := dec.Token(); err != nil || t != json.Delim('}') {
		return "", "", errors.New("is not a closed JSON object")
	}
	if _, err := dec.Token(); err != io.EOF {
		return "", "", errors.New("has trailing data")
	}
	switch {
	case alg == "" || kid == "":
		return "", "", errors.New("lacks alg or kid")
	case strings.EqualFold(alg, "none"):
		return "", "", errors.New("names the none algorithm")
	}
	return alg, kid, nil
}

// genesis verifies an empty genesis snapshot's generation and its genesis validation receipt.
func (s *chainVerifier) genesis(ctx context.Context, snapshot *model.ImCatalogSnapshot, digest model.Digest) error {
	record, err := s.generation(ctx, snapshot.GetGeneration(), snapshot.GetGenerationProof())
	if err != nil {
		return err
	}
	if !record.genesis() {
		return corrupt(ctx, "genesis snapshot %s's generation is not a genesis generation", snapshot.GetID())
	}
	ref := snapshot.GetGenesisValidation()
	receipt := &storage.GenesisValidationRecord{}
	if _, err := s.readRefRecord(ctx, "genesis validation", ref, genesisReceiptName(digestText(ref.Digest)), receipt); err != nil {
		return err
	}
	return s.checkReceipt(ctx, receipt, snapshot.GetGenerationProof())
}

// checkReceipt requires a genesis validation receipt to validate the empty catalog of the generation proof names.
func (s *chainVerifier) checkReceipt(ctx context.Context, receipt *storage.GenesisValidationRecord, proof model.ObjectRef) error {
	tables, graph, err := emptyDigests(ctx)
	if err != nil {
		return err
	}
	switch {
	case receipt.GetGenerationRecord().GetLocation() != proof.Location || receipt.GetGenerationRecord().GetSha256() != digestText(proof.Digest):
		return corrupt(ctx, "genesis validation is for another generation record")
	case receipt.GetFinalTableStateSha256() != digestText(tables) || receipt.GetConstraintGraphSha256() != digestText(graph):
		return corrupt(ctx, "genesis validation does not validate the empty catalog")
	}
	return nil
}

// emptyDigests returns the table-state and constraint-graph digests of the empty catalog.
func emptyDigests(ctx context.Context) (tables, graph model.Digest, err error) {
	if tables, err = semanticDigest(ctx, kindTableState, &storage.TableStatePreimage{FormatVersion: recordFormat}); err != nil {
		return model.Digest{}, model.Digest{}, codecError(ctx, errors.CatInternal, errors.TypeInternal, err)
	}
	if graph, err = semanticDigest(ctx, kindConstraintGraph, &storage.ConstraintGraphPreimage{FormatVersion: recordFormat}); err != nil {
		return model.Digest{}, model.Digest{}, codecError(ctx, errors.CatInternal, errors.TypeInternal, err)
	}
	return tables, graph, nil
}
