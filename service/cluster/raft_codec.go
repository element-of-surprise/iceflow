package cluster

import (
	"bytes"
	"cmp"
	"encoding/hex"
	"fmt"
	"math"
	"regexp"
	"slices"

	"github.com/element-of-surprise/iceflow/internal/uuidtext"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/raft"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
	"github.com/gostdlib/base/values/sizes"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// raftFormat is the version of the Raft ownership Command and Snapshot encodings.
const raftFormat = 1

// The codec's ceilings are fixed properties of the version-one Command and Snapshot encodings, so every replica makes
// the same decision about the same bytes. They bound the work and memory of decoding one encoding however its fields
// repeat or nest; they are not deployment quotas or an accounting of heap or disk. Encoding enforces the same
// ceilings as decoding, so every encoding the codec produces is one it accepts.
const (
	// maxRaftBytes is the most bytes of one encoding.
	maxRaftBytes = 64 * sizes.MiB
	// maxRaftMessages is the most message occurrences one encoding holds, counting the outermost message and every
	// occurrence that unmarshaling replaces or merges.
	maxRaftMessages = 100_000
	// maxRaftPayload is the most bytes the strings of one encoding expand to, counting every occurrence. Version one
	// has no repeated numbers, so the payload cannot exceed the encoding's length; it is still charged so that a later
	// version that adds them must bound them.
	maxRaftPayload = 64 * sizes.MiB
	// maxRaftDepth is the deepest message nesting, counting the outermost message as the first level.
	maxRaftDepth = 16
)

var sha256Text = regexp.MustCompile(`^[0-9a-f]{64}$`)

// transition is a decoded Command: one ownership core transition over values that it owns.
type transition func(context.Context, *machine) error

// decodeCommand strictly decodes data, a version-one Command of generation, into its transition. Malformed or
// oversized data is a permanent InvalidArgument error, and a well-formed Command of another generation is a permanent
// Conflict/PreconditionFailed error. The transition's own rules are the ownership core's.
func decodeCommand(ctx context.Context, data []byte, generation model.GenerationID) (transition, error) {
	var c raft.Command
	if err := unmarshalRaft(data, &c); err != nil {
		return nil, invalid(ctx, "ownership command: %w", err)
	}
	if c.GetVersion() != raftFormat {
		return nil, invalid(ctx, "ownership command version %d is unsupported", c.GetVersion())
	}
	g, ok := parseUUID[model.GenerationID](c.GetGenerationUuid())
	if !ok {
		return nil, invalid(ctx, "ownership command's generation is not a canonical non-nil UUID")
	}
	t, err := operationOf(ctx, &c)
	if err != nil {
		return nil, err
	}
	if g != generation {
		return nil, refused(ctx, "ownership command is in generation %s, not %s", g, generation)
	}
	return t, nil
}

// operationOf decodes c's operation.
func operationOf(ctx context.Context, c *raft.Command) (transition, error) {
	switch op := c.GetOperation().(type) {
	case *raft.Command_ActivateGeneration:
		ev, err := evidenceFrom(ctx, "activated snapshot", op.ActivateGeneration.GetSnapshot())
		if err != nil {
			return nil, err
		}
		return func(ctx context.Context, m *machine) error { return m.activateEvidence(ctx, ev) }, nil
	case *raft.Command_Propose:
		p, err := proposalFrom(ctx, op.Propose.GetProposal())
		if err != nil {
			return nil, err
		}
		return func(ctx context.Context, m *machine) error { return m.propose(ctx, p) }, nil
	case *raft.Command_ActivatePending:
		p, err := proposalFrom(ctx, op.ActivatePending.GetProposal())
		if err != nil {
			return nil, err
		}
		ev, err := evidenceFrom(ctx, "publication", op.ActivatePending.GetPublication())
		if err != nil {
			return nil, err
		}
		return func(ctx context.Context, m *machine) error { return m.activatePublication(ctx, p, ev) }, nil
	case *raft.Command_RejectPending:
		p, err := proposalFrom(ctx, op.RejectPending.GetProposal())
		if err != nil {
			return nil, err
		}
		outcome, err := outcomeFrom(ctx, op.RejectPending)
		if err != nil {
			return nil, err
		}
		return func(ctx context.Context, m *machine) error { return m.rejectPending(ctx, p, outcome) }, nil
	}
	return nil, invalid(ctx, "ownership command has no operation")
}

// outcomeFrom decodes the terminal outcome of r's publication attempt.
func outcomeFrom(ctx context.Context, r *raft.RejectPending) (model.TransactionResult, error) {
	var outcome model.TransactionResult
	switch o := r.GetOutcome().(type) {
	case *raft.RejectPending_Uncommitted:
		outcome.SetUncommitted(model.Uncommitted{})
	case *raft.RejectPending_Conflicted:
		current, ok := parseUUID[model.SnapshotID](o.Conflicted.GetCurrentSnapshotUuid())
		if !ok {
			return model.TransactionResult{}, invalid(ctx, "conflicted outcome's current snapshot is not a canonical non-nil UUID")
		}
		outcome.SetConflicted(model.Conflicted{Current: current})
	default:
		return model.TransactionResult{}, invalid(ctx, "ownership rejection has no outcome")
	}
	return outcome, nil
}

// encodeRaftSnapshot returns the canonical encoding of m's complete state, after decoding it as decodeRaftSnapshot
// does. A state whose encoding exceeds the codec's ceilings is a permanent Resource/ResourceExhausted error, and any
// other failure, which a state the core reached cannot cause, is a permanent Internal error.
func encodeRaftSnapshot(ctx context.Context, m *machine) ([]byte, error) {
	return checkedSnapshot(ctx, m, nil)
}

// checkedSnapshot returns a newly encoded canonical image under the codec ceilings. decoded must be nil or the exact
// bytes just accepted by decodeRaftSnapshot for m. Byte equality then proves the output already passed the decoder;
// all other encodings, including normalizations of valid protobuf input, undergo the usual round-trip check.
func checkedSnapshot(ctx context.Context, m *machine, decoded []byte) ([]byte, error) {
	state := &raft.State{GenerationUuid: m.generation.String(), Revision: m.revision, Activated: m.activated}
	if m.isActive() {
		state.Active = wireEvidence(evidence{snapshot: m.anchor, owners: m.active})
	}
	if m.pending != nil {
		state.Pending = wireProposal(*m.pending)
	}
	data, err := marshalRaft(ctx, &raft.Snapshot{Version: raftFormat, State: state})
	if err != nil {
		return nil, err
	}
	if decoded != nil && bytes.Equal(decoded, data) {
		return data, nil
	}
	if _, err := decodeRaftSnapshot(ctx, data, m.generation); err != nil {
		return nil, errors.E(ctx, errors.CatInternal, errors.TypeInternal,
			errors.Join(fmt.Errorf("ownership state of generation %s does not decode: %w", m.generation, err), errors.ErrPermanent))
	}
	return data, nil
}

// decodeRaftSnapshot strictly decodes data, a version-one Snapshot of generation, into a new machine. Its State is
// required, and as the encoding of a State is length-delimited within the Snapshot, no proper prefix of an encoding
// decodes, so a truncated Snapshot cannot lose part of the state. The state must be one the ownership core reaches:
// an inactive state has no proposal history. An active one has a well-formed anchor and owners and an activated
// revision no later than its revision. A nonzero activated revision needs an anchor that is a publication rather than
// genesis and an owner past epoch zero, as an activation installs a proposal that advanced a table's epoch. A revision
// after the activated one needs an anchor before the last sequence and an owner before the last epoch, as the core
// accepted it on a basis with a successor sequence holding the active ownership, to advance a table's epoch; so an
// empty catalog has no proposal history. A pending proposal has its revision, after the activated one, and is a
// proposal the core accepts at the revision before it. Every failure is permanent: malformed or oversized data or an
// unreachable state is an InvalidArgument error, or the core's Conflict/PreconditionFailed refusal of its anchor or
// pending proposal, and a well-formed Snapshot of another generation is a Conflict/PreconditionFailed error.
func decodeRaftSnapshot(ctx context.Context, data []byte, generation model.GenerationID) (*machine, error) {
	var envelope raft.Snapshot
	if err := unmarshalRaft(data, &envelope); err != nil {
		return nil, invalid(ctx, "ownership snapshot: %w", err)
	}
	if envelope.GetVersion() != raftFormat {
		return nil, invalid(ctx, "ownership snapshot version %d is unsupported", envelope.GetVersion())
	}
	s := envelope.GetState()
	if s == nil {
		return nil, invalid(ctx, "ownership snapshot has no state")
	}
	g, ok := parseUUID[model.GenerationID](s.GetGenerationUuid())
	if !ok {
		return nil, invalid(ctx, "ownership snapshot's generation is not a canonical non-nil UUID")
	}
	var active evidence
	if s.GetActive() != nil {
		ev, err := evidenceFrom(ctx, "active snapshot", s.GetActive())
		if err != nil {
			return nil, err
		}
		active = ev
	}
	var pending proposal
	if s.GetPending() != nil {
		p, err := proposalFrom(ctx, s.GetPending())
		if err != nil {
			return nil, err
		}
		pending = p
	}
	if g != generation {
		return nil, refused(ctx, "ownership snapshot is in generation %s, not %s", g, generation)
	}

	m, err := newMachine(ctx, generation)
	if err != nil {
		return nil, err
	}
	revision, activated := s.GetRevision(), s.GetActivated()
	if s.GetActive() == nil {
		if s.GetPending() != nil || revision != 0 || activated != 0 {
			return nil, invalid(ctx, "inactive ownership snapshot has a proposal history")
		}
		return m, nil
	}
	if err := m.activateEvidence(ctx, active); err != nil {
		return nil, err
	}
	// advanced reports an owner past epoch zero, and advanceable one before the last epoch.
	var advanced, advanceable bool
	for _, o := range active.owners.All() {
		advanced, advanceable = advanced || o.Epoch != 0, advanceable || o.Epoch != math.MaxUint64
	}
	switch {
	case activated > revision:
		return nil, invalid(ctx, "ownership snapshot's activated revision %d is after its revision %d", activated, revision)
	case activated != 0 && active.snapshot.sequence == 0:
		return nil, invalid(ctx, "ownership snapshot's anchor at sequence zero is not proposal revision %d's publication", activated)
	case activated != 0 && !advanced:
		return nil, invalid(ctx, "ownership snapshot's activated revision %d advanced no table's epoch", activated)
	case revision > activated && (active.snapshot.sequence == math.MaxUint64 || !advanceable):
		return nil, invalid(ctx, "ownership snapshot's anchor %s at sequence %d, with no successor or no epoch to advance, cannot precede revision %d",
			active.snapshot.id, active.snapshot.sequence, revision)
	}
	m.activated = activated
	if s.GetPending() == nil {
		m.revision = revision
		return m, nil
	}
	if pending.revision != revision || pending.revision <= activated {
		return nil, invalid(ctx, "ownership snapshot's pending revision %d is not its revision %d after activated revision %d",
			pending.revision, revision, activated)
	}
	m.revision = pending.revision - 1
	if err := m.propose(ctx, pending); err != nil {
		return nil, err
	}
	return m, nil
}

// evidenceFrom decodes e, what, and checks it as evidenceOf checks a catalog snapshot.
func evidenceFrom(ctx context.Context, what string, e *raft.Evidence) (evidence, error) {
	if e == nil {
		return evidence{}, invalid(ctx, "%s is unset", what)
	}
	s, err := publishedFrom(ctx, what, e.GetSnapshot())
	if err != nil {
		return evidence{}, err
	}
	if err := validPublished(ctx, s); err != nil {
		return evidence{}, err
	}
	owners, err := ownersFrom(ctx, what+" owners", e.GetOwners())
	if err != nil {
		return evidence{}, err
	}
	for id, o := range owners {
		if err := validTable(ctx, s, id, o); err != nil {
			return evidence{}, err
		}
	}
	return evidence{snapshot: s, owners: immutable.NewMap(owners)}, nil
}

// publishedFrom decodes p, the identity of what.
func publishedFrom(ctx context.Context, what string, p *raft.Published) (published, error) {
	if p == nil {
		return published{}, invalid(ctx, "%s's identity is unset", what)
	}
	id, ok := parseUUID[model.SnapshotID](p.GetSnapshotUuid())
	if !ok {
		return published{}, invalid(ctx, "%s's ID is not a canonical non-nil UUID", what)
	}
	generation, ok := parseUUID[model.GenerationID](p.GetGenerationUuid())
	if !ok {
		return published{}, invalid(ctx, "%s's generation is not a canonical non-nil UUID", what)
	}
	var parentID model.SnapshotID
	if text := p.GetParentSnapshotUuid(); text != "" {
		if parentID, ok = parseUUID[model.SnapshotID](text); !ok {
			return published{}, invalid(ctx, "%s's parent ID is not a canonical non-nil UUID", what)
		}
	}
	parent, err := refFrom(ctx, what+"'s parent", p.GetParent())
	if err != nil {
		return published{}, err
	}
	proof, err := refFrom(ctx, what+"'s generation record", p.GetGenerationProof())
	if err != nil {
		return published{}, err
	}
	return published{id: id, parentID: parentID, parent: parent, sequence: p.GetSequence(), generation: generation, proof: proof}, nil
}

// proposalFrom decodes p. The core checks the rest of its shape when it applies it.
func proposalFrom(ctx context.Context, p *raft.Proposal) (proposal, error) {
	if p == nil {
		return proposal{}, invalid(ctx, "ownership proposal is unset")
	}
	ev, err := evidenceFrom(ctx, "proposal basis", p.GetBasis())
	if err != nil {
		return proposal{}, err
	}
	record, err := refFrom(ctx, "proposal basis record", p.GetBasisRecord())
	if err != nil {
		return proposal{}, err
	}
	next, err := ownersFrom(ctx, "proposal next owners", p.GetNext())
	if err != nil {
		return proposal{}, err
	}
	return proposal{revision: p.GetRevision(), basis: basis{evidence: ev, record: record}, next: immutable.NewMap(next)}, nil
}

// ownersFrom decodes set, a set of owners strictly increasing by table UUID, into a new map.
func ownersFrom(ctx context.Context, what string, set []*raft.TableOwner) (map[model.TableID]model.Owner, error) {
	owners := make(map[model.TableID]model.Owner, len(set))
	var last model.TableID
	for _, t := range set {
		id, ok := parseUUID[model.TableID](t.GetTableUuid())
		switch {
		case !ok:
			return nil, invalid(ctx, "%s has a table ID that is not a canonical non-nil UUID", what)
		case len(owners) != 0 && id.Compare(last) <= 0:
			return nil, invalid(ctx, "%s are not strictly increasing by table UUID at %s", what, id)
		}
		o, err := ownerFrom(ctx, what, id, t.GetOwner())
		if err != nil {
			return nil, err
		}
		owners[id], last = o, id
	}
	return owners, nil
}

// ownerFrom decodes o, table's owner in what. Its shape is checked where it is used.
func ownerFrom(ctx context.Context, what string, table model.TableID, o *pb.Owner) (model.Owner, error) {
	if o == nil {
		return model.Owner{}, invalid(ctx, "%s has no owner of table %s", what, table)
	}
	generation, ok := parseUUID[model.GenerationID](o.GetGeneration())
	if !ok {
		return model.Owner{}, invalid(ctx, "%s's owner of table %s has a generation that is not a canonical non-nil UUID", what, table)
	}
	return model.Owner{
		Node: model.NodeID(o.GetNodeId()), Incarnation: o.GetProcessIncarnation(), ReplicaID: o.GetReplicaId(),
		Endpoint: o.GetEndpoint(), Generation: generation, Epoch: o.GetEpoch(),
	}, nil
}

// refFrom decodes r, which names what. An unset reference is the zero ObjectRef; a set one needs a location and
// lowercase SHA-256 hex. The location's scope and form are the provider's to establish.
func refFrom(ctx context.Context, what string, r *storage.Ref) (model.ObjectRef, error) {
	if r == nil {
		return model.ObjectRef{}, nil
	}
	var d model.Digest
	if r.GetLocation() == "" || !sha256Text.MatchString(r.GetSha256()) {
		return model.ObjectRef{}, invalid(ctx, "%s has no location or lowercase SHA-256 hex", what)
	}
	if _, err := hex.Decode(d[:], []byte(r.GetSha256())); err != nil {
		return model.ObjectRef{}, invalid(ctx, "%s has no location or lowercase SHA-256 hex", what)
	}
	return model.ObjectRef{Location: r.GetLocation(), Digest: d}, nil
}

// parseUUID decodes a canonical non-nil Iceflow identity into the caller's distinct wire identity type.
func parseUUID[ID ~[16]byte](s string) (ID, bool) {
	u, ok := uuidtext.ParseID(s)
	return ID(u), ok
}

// wireEvidence is the encoding of ev, its owners in table order.
func wireEvidence(ev evidence) *raft.Evidence {
	s := ev.snapshot
	return &raft.Evidence{
		Snapshot: &raft.Published{
			SnapshotUuid: s.id.String(), ParentSnapshotUuid: s.parentID.String(), Parent: wireRef(s.parent), Sequence: s.sequence,
			GenerationUuid: s.generation.String(), GenerationProof: wireRef(s.proof),
		},
		Owners: wireOwners(ev.owners),
	}
}

// wireProposal is the encoding of p.
func wireProposal(p proposal) *raft.Proposal {
	return &raft.Proposal{
		Revision: p.revision, Basis: wireEvidence(p.basis.evidence), BasisRecord: wireRef(p.basis.record), Next: wireOwners(p.next),
	}
}

// wireOwners is the encoding of owners in table order, each owner as [wireOwner] encodes it. Each table has
// a distinct record in one allocation; sorting the pointers does not move protobuf messages.
func wireOwners(owners immutable.Map[model.TableID, model.Owner]) []*raft.TableOwner {
	records := make([]raft.TableOwner, owners.Len())
	set := make([]*raft.TableOwner, 0, len(records))
	for id, o := range owners.All() {
		entry := &records[len(set)]
		entry.TableUuid, entry.Owner = id.String(), wireOwner(o)
		set = append(set, entry)
	}
	slices.SortFunc(set, func(a, b *raft.TableOwner) int { return cmp.Compare(a.GetTableUuid(), b.GetTableUuid()) })
	return set
}

// wireOwner is the public encoding of o, which a [raft.Command] and a write redirect share.
func wireOwner(o model.Owner) *pb.Owner {
	return o.Wire()
}

// wireRef is the encoding of r's Location and Digest, or nil for the zero reference.
func wireRef(r model.ObjectRef) *storage.Ref {
	if r.Location == "" && r.Digest == (model.Digest{}) {
		return nil
	}
	return &storage.Ref{Location: r.Location, Sha256: hex.EncodeToString(r.Digest[:])}
}

// marshalRaft returns the deterministic encoding of m after checking it as unmarshalRaft checks an encoding. An
// encoding beyond the codec's ceilings is a permanent Resource/ResourceExhausted error, and a message that does not
// marshal is a permanent Internal error.
func marshalRaft(ctx context.Context, m proto.Message) ([]byte, error) {
	exhausted := func(err error) error {
		return errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted,
			errors.Join(fmt.Errorf("%s encoding: %w", m.ProtoReflect().Descriptor().FullName(), err), errors.ErrPermanent))
	}
	// The size is checked before marshaling allocates the encoding.
	if size := proto.Size(m); size > maxRaftBytes {
		return nil, exhausted(fmt.Errorf("%d bytes is more than %d", size, maxRaftBytes))
	}
	data, err := proto.MarshalOptions{Deterministic: true}.Marshal(m)
	if err != nil {
		return nil, errors.E(ctx, errors.CatInternal, errors.TypeInternal, errors.Join(err, errors.ErrPermanent))
	}
	var b raftBudget
	if err := b.scan(data, m.ProtoReflect().Descriptor(), 1); err != nil {
		return nil, exhausted(err)
	}
	return data, nil
}

// unmarshalRaft strictly decodes data into m. Before anything is unmarshaled, data must be at most maxRaftBytes and
// pass raftBudget.scan; unmarshaling then validates UTF-8 and nests at most maxRaftDepth messages. Unmarshaling copies
// every string, so m does not alias data.
func unmarshalRaft(data []byte, m proto.Message) error {
	if len(data) > maxRaftBytes {
		return fmt.Errorf("%d bytes is more than %d", len(data), maxRaftBytes)
	}
	var b raftBudget
	if err := b.scan(data, m.ProtoReflect().Descriptor(), 1); err != nil {
		return err
	}
	if err := (proto.UnmarshalOptions{RecursionLimit: maxRaftDepth}).Unmarshal(data, m); err != nil {
		return fmt.Errorf("not valid protobuf: %w", err)
	}
	return nil
}

// raftBudget charges the message occurrences and string payload of one encoding against the codec's ceilings.
type raftBudget struct {
	messages int
	payload  int
}

// scan charges data, the encoding of a message described by md at nesting depth, and every message and string
// within it, before unmarshaling allocates any of them. Fields may come in any order and a singular field may repeat,
// as protobuf permits, and every occurrence is charged although unmarshaling keeps only the last singular value or
// merges singular messages. It rejects what unmarshaling would accept or keep as unknown fields but the codec must
// not: an unknown field number, a wire type its field does not have, a map or group field, a list of numbers, which
// version one does not have and the budget does not bound, and nesting deeper than maxRaftDepth.
func (b *raftBudget) scan(data []byte, md protoreflect.MessageDescriptor, depth int) error {
	if depth > maxRaftDepth {
		return fmt.Errorf("%s nests more than %d messages", md.FullName(), maxRaftDepth)
	}
	if b.messages++; b.messages > maxRaftMessages {
		return fmt.Errorf("encoding holds more than %d messages", maxRaftMessages)
	}
	for len(data) > 0 {
		number, typ, n := protowire.ConsumeTag(data)
		if n < 0 {
			return fmt.Errorf("%s is not valid protobuf: %w", md.FullName(), protowire.ParseError(n))
		}
		fd := md.Fields().ByNumber(number)
		switch {
		case fd == nil:
			return fmt.Errorf("%s has unknown field %d", md.FullName(), number)
		case fd.IsMap() || fd.Kind() == protoreflect.GroupKind || fd.IsList() && fd.Kind() != protoreflect.MessageKind:
			return fmt.Errorf("%s is outside the layout the codec bounds", fd.FullName())
		case typ != raftWireType(fd.Kind()):
			return fmt.Errorf("%s has the wrong wire type", fd.FullName())
		}
		m := protowire.ConsumeFieldValue(number, typ, data[n:])
		if m < 0 {
			return fmt.Errorf("%s is not valid protobuf: %w", fd.FullName(), protowire.ParseError(m))
		}
		value := data[n : n+m]
		data = data[n+m:]
		if typ != protowire.BytesType {
			continue
		}
		v, _ := protowire.ConsumeBytes(value)
		if fd.Kind() == protoreflect.MessageKind {
			if err := b.scan(v, fd.Message(), depth+1); err != nil {
				return err
			}
			continue
		}
		if len(v) > maxRaftPayload-b.payload {
			return fmt.Errorf("encoding expands to more than %d bytes of strings", maxRaftPayload)
		}
		b.payload += len(v)
	}
	return nil
}

// raftWireType is the wire type of one value of kind.
func raftWireType(kind protoreflect.Kind) protowire.Type {
	switch kind {
	case protoreflect.MessageKind, protoreflect.StringKind, protoreflect.BytesKind:
		return protowire.BytesType
	case protoreflect.Fixed32Kind, protoreflect.Sfixed32Kind, protoreflect.FloatKind:
		return protowire.Fixed32Type
	case protoreflect.Fixed64Kind, protoreflect.Sfixed64Kind, protoreflect.DoubleKind:
		return protowire.Fixed64Type
	}
	return protowire.VarintType
}
