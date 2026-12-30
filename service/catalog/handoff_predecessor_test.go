package catalog

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"
	"time"
	"uuid"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/proto"
)

// hpScope is the canonical scope of every handoff predecessor fixture.
var hpScope = Scope{Account: "iceflowtest", Container: "warehouse"}

// hpCapacity funds the fixture pool, including the attempt envelope that an unobserved terminal status reserves.
const hpCapacity = int64(1) << 30

// hpTime is the instant from which every fixture time is derived.
var hpTime = time.Date(2026, 10, 25, 12, 0, 0, 0, time.UTC)

// hpID returns a fresh canonical UUID string.
func hpID() string { return uuid.New().String() }

// hpSum returns the SHA-256 of b as a fresh slice.
func hpSum(b []byte) []byte { h := sha256.Sum256(b); return h[:] }

// hpEncode returns the catalog's validated encoding of m and fails t if the catalog refuses it.
func hpEncode(t *testing.T, ctx context.Context, m proto.Message) []byte {
	t.Helper()
	data, err := encode(ctx, m)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// hpObject is one stored version of a fixture object.
type hpObject struct {
	data []byte
	tag  blob.ETag
}

// hpStore is one fixture's in-memory backend for its provider and target records. Each version it stores gets a fresh
// ETag that it never reuses, so a fixture's historical If-Match values are current only where a row installs one. It
// serves Get, calling an optional hook after each read, and counts and refuses every other request.
type hpStore struct {
	objects map[string]hpObject
	next    int
	reads   int
	other   int
	onGet   func(s *hpStore, location string)
}

// set stores a copy of data at location under a fresh ETag and returns that ETag.
func (s *hpStore) set(location string, data []byte) blob.ETag {
	s.next++
	tag := blob.ETag(fmt.Sprintf(`"0x%x"`, s.next))
	s.objects[location] = hpObject{data: bytes.Clone(data), tag: tag}
	return tag
}

// Get serves a copy of the stored version at location, then runs the hook, and refuses any absent location.
func (s *hpStore) Get(_ context.Context, location string) (blob.Object, error) {
	s.reads++
	o, ok := s.objects[location]
	if !ok {
		return blob.Object{}, errors.New("unexpected read")
	}
	if s.onGet != nil {
		s.onGet(s, location)
	}
	data := bytes.Clone(o.data)
	ref := model.ObjectRef{Location: location, Digest: sha256.Sum256(data), Size: int64(len(data))}
	return blob.Object{Body: io.NopCloser(bytes.NewReader(data)), ETag: o.tag, Ref: ref}, nil
}

// Put refuses a write.
func (s *hpStore) Put(context.Context, blob.PutArgs) (blob.WriteResult, error) {
	s.other++
	return blob.WriteResult{}, errors.New("unexpected write")
}

// Delete refuses a deletion.
func (s *hpStore) Delete(context.Context, string, blob.ETag) error {
	s.other++
	return errors.New("unexpected delete")
}

// List refuses a listing.
func (s *hpStore) List(context.Context, string, func(blob.ObjectInfo) error) error {
	s.other++
	return errors.New("unexpected list")
}

// AcquireLease refuses an acquisition.
func (s *hpStore) AcquireLease(context.Context, blob.LeaseArgs) (blob.Time, error) {
	s.other++
	return blob.Time{}, errors.New("unexpected acquisition")
}

// RenewLease refuses a renewal.
func (s *hpStore) RenewLease(context.Context, string, blob.LeaseID) (blob.Time, error) {
	s.other++
	return blob.Time{}, errors.New("unexpected renewal")
}

// ReleaseLease refuses a release.
func (s *hpStore) ReleaseLease(context.Context, string, blob.LeaseID) error {
	s.other++
	return errors.New("unexpected release")
}

// hpConfig selects the parts of a fixture that later bytes are derived from.
type hpConfig struct {
	kind     string
	mode     storage.ExecutionMode
	key      string // the identity's idempotency key, which selects its transaction; empty selects "drain-1"
	revision uint64 // the registry revision before the reservation is installed; zero selects 3
	renew    bool   // a second, observed ticket version follows the installation
	reader   bool   // the registry holds a live reader registration before the reservation is installed
}

// hpFixture is one installed, terminal first attempt: its provider root and cell, the target status and registry
// bytes, and the values that a row edits or a successful observation must report.
type hpFixture struct {
	tx          model.TransactionID
	mode        storage.ExecutionMode
	request     string // the identity's request digest
	root        *dispatch.ScopeCells
	alloc       *dispatch.CellAllocation
	attempt     *dispatch.FirstAttemptBegin
	slot        *dispatch.IdentitySlot
	status      []byte // target status: the terminal body unless a row changes it
	registry    []byte // target registry: the latest ticket body unless a row changes it
	admitting   []byte
	prior       []byte               // the registry before the reservation was installed
	reservation *storage.Reservation // the installation's original reservation, which renewals never replace
	latest      []byte
	cleared     []byte // the latest ticket body with its reservation removed, built without clearedRegistry
	ticket      string
}

// newHPFixture builds a valid fixture: an identity and its initial status, the first attempt allocated from it and
// failed at admission, and the registry before and after its reservation, each through the catalog's own encoders.
func newHPFixture(t *testing.T, ctx context.Context, c hpConfig) *hpFixture {
	t.Helper()
	if c.key == "" {
		c.key = "drain-1"
	}
	if c.revision == 0 {
		c.revision = 3
	}
	at := hpTime
	l := newLayout(hpScope)
	scope := &storage.Scope{Account: hpScope.Account, Container: hpScope.Container, Prefix: hpScope.Prefix}
	principal := principalRecord(model.Principal{Provider: "github", TenantID: "acme", SubjectID: "octocat"})
	tx, err := identityDigest(ctx, scope, principal, c.key)
	if err != nil {
		t.Fatal(err)
	}
	digest := model.Digest(sha256.Sum256([]byte("drain request")))
	identity := hpEncode(t, ctx, &storage.IdentityRecord{
		FormatVersion: recordFormat, TransactionId: string(tx), Catalog: scope, Principal: principal, IdempotencyKey: c.key,
		RequestKind: c.kind, RequestDigest: digestText(digest), ExecutionMode: c.mode, RequestedDeadline: storedTime(at.Add(2 * time.Hour)),
		AdmittedDeadline: storedTime(at.Add(time.Hour)), CreatedAt: storedTime(at),
	})
	initial, err := initialStatus(ctx, tx, digest, c.mode)
	if err != nil {
		t.Fatal(err)
	}
	var rec storage.StatusRecord
	if err := decodeRecord(ctx, initial, &rec); err != nil {
		t.Fatal(err)
	}
	st := status{tx: tx, record: &rec}
	if _, err := st.allocate(ctx, at.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	st.record.Revision++
	admitting := hpEncode(t, ctx, st.record)
	a := st.active()
	st.finish(a, storage.AttemptOutcome_ATTEMPT_OUTCOME_ADMISSION_FAILED, at.Add(2*time.Minute))
	a.Reason = &pb.ErrorDetail{Category: pb.ErrorCategory_ERROR_CATEGORY_RESOURCE, Kind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE}
	st.record.Revision++
	terminal := hpEncode(t, ctx, st.record)

	registry := &storage.LifetimesRecord{FormatVersion: recordFormat, Revision: c.revision}
	if c.reader {
		snap := model.SnapshotID(uuid.New())
		registry.Registrations = []*storage.Registration{{
			Id: hpID(), Incarnation: hpID(), Kind: storage.RegistrationKind_REGISTRATION_KIND_READER, State: storage.RegistrationState_REGISTRATION_STATE_LIVE,
			RootSnapshot: &storage.SnapshotRef{SnapshotId: snap.String(), Location: l.location(snapshotName(snap)), Sha256: digestText(digest)},
			RootManifest: &storage.Ref{Location: l.location("catalog/roots/" + hpID() + ".pb"), Sha256: digestText(digest)},
			ExpiresAt:    storedTime(at.Add(5 * time.Minute)), AbsoluteDeadline: storedTime(at.Add(time.Hour)),
		}}
	}
	prior := hpEncode(t, ctx, registry)
	registry.Revision++
	registry.Reservation = &storage.Reservation{
		TicketId: hpID(), HolderIncarnation: hpID(), LaneLeaseId: hpID(), TransactionId: string(tx), AttemptId: 1,
		ExpiresAt: storedTime(at.Add(10 * time.Minute)), HardDeadline: storedTime(at.Add(30 * time.Minute)),
	}
	original := proto.CloneOf(registry.Reservation)
	installed := hpEncode(t, ctx, registry)
	reservation := &dispatch.RegistryReservation{
		OperationId: hpID(), IfMatch: `"h3"`, GateLeaseId: hpID(), PriorBody: prior, Body: installed, Sha256: hpSum(installed), Observed: true,
	}
	latest := installed
	if c.renew {
		registry.Revision++
		registry.Reservation.ExpiresAt = storedTime(at.Add(20 * time.Minute))
		latest = hpEncode(t, ctx, registry)
		reservation.Renewals = []*dispatch.TicketRenewal{{
			OperationId: hpID(), IfMatch: `"h4"`, GateLeaseId: reservation.GateLeaseId, Body: latest, Sha256: hpSum(latest), Observed: true,
		}}
	}
	registry.Revision++
	registry.Reservation = nil
	cleared := hpEncode(t, ctx, registry)

	slot := &dispatch.IdentitySlot{
		FormatVersion: 1, Destination: l.location(identityName(tx)), Capacity: 64 * 1024, Account: hpScope.Account,
		Create:   &dispatch.IdentityCreate{OperationId: hpID(), Body: identity, Sha256: hpSum(identity), CompletionBytes: 4096},
		Observed: true, Status: &dispatch.InitialStatusCreate{OperationId: hpID(), Body: initial, Sha256: hpSum(initial)}, StatusObserved: true,
	}
	attempt := &dispatch.FirstAttemptBegin{
		OperationId: hpID(), IfMatch: `"h1"`, Body: admitting, Sha256: hpSum(admitting), PriorSize: int64(len(initial)), PriorSha256: hpSum(initial),
		Observed: true, Reservation: reservation,
		Terminal: &dispatch.AttemptTerminal{OperationId: hpID(), IfMatch: `"h2"`, Body: terminal, Sha256: hpSum(terminal), Observed: true},
	}
	alloc := &dispatch.CellAllocation{Transaction: string(tx), Capacity: slot.Capacity, FinalCharge: int64(len(identity) + len(initial)), FirstAttempt: attempt}
	root := &dispatch.ScopeCells{
		FormatVersion: 1, Account: hpScope.Account, Container: hpScope.Container, Prefix: hpScope.Prefix, Capacity: hpCapacity,
		Allocations: []*dispatch.CellAllocation{alloc},
	}
	return &hpFixture{
		tx: tx, mode: c.mode, request: digestText(digest), root: root, alloc: alloc, attempt: attempt, slot: slot, status: terminal,
		registry: latest, admitting: admitting, prior: prior, reservation: original, latest: latest, cleared: cleared,
		ticket: original.TicketId,
	}
}

// install stores the fixture's provider root and cell and its target status and registry.
func (f *hpFixture) install(t *testing.T, s *hpStore, p scopeCells) {
	t.Helper()
	root, err := proto.Marshal(f.root)
	if err != nil {
		t.Fatal(err)
	}
	cell, err := proto.Marshal(f.slot)
	if err != nil {
		t.Fatal(err)
	}
	l := newLayout(hpScope)
	s.set(p.root, root)
	s.set(p.slot(f.tx).cell, cell)
	s.set(l.location(statusName(f.tx)), f.status)
	s.set(l.location(lifetimesName), f.registry)
}

// add inserts o's allocation into the fixture's root, in the transaction order that the loader requires.
func (f *hpFixture) add(o *hpFixture) {
	i, _ := slices.BinarySearchFunc(f.root.Allocations, o.alloc.Transaction, func(a *dispatch.CellAllocation, tx string) int {
		return strings.Compare(a.Transaction, tx)
	})
	f.root.Allocations = slices.Insert(f.root.Allocations, i, o.alloc)
}

// addRoots inserts manifest r into the fixture's root, in the digest order that the loader requires.
func (f *hpFixture) addRoots(r *dispatch.CursorRoots) {
	i, _ := slices.BinarySearchFunc(f.root.CursorRoots, r.Sha256, func(m *dispatch.CursorRoots, d []byte) int { return bytes.Compare(m.Sha256, d) })
	f.root.CursorRoots = slices.Insert(f.root.CursorRoots, i, r)
}

// clear returns a clear enrollment of the fixture's latest ticket, conditioned on the historical version "h5", that the
// loader accepts.
func (f *hpFixture) clear(observed bool) *dispatch.RegistryClear {
	return &dispatch.RegistryClear{
		OperationId: hpID(), IfMatch: `"h5"`, GateLeaseId: hpID(), Size: int64(len(f.cleared)), Sha256: hpSum(f.cleared), Observed: observed,
	}
}

// secondRenewal extends an already renewed ticket once more under h6 and updates its target and removal fixtures.
func (f *hpFixture) secondRenewal(t *testing.T) {
	t.Helper()
	if len(f.attempt.GetReservation().GetRenewals()) != 1 {
		t.Fatal("second renewal needs one earlier renewal")
	}
	ctx := t.Context()
	var reg storage.LifetimesRecord
	if err := decodeRecord(ctx, f.latest, &reg); err != nil {
		t.Fatal(err)
	}
	reg.Revision++
	reg.Reservation.ExpiresAt = storedTime(reg.Reservation.ExpiresAt.AsTime().Add(5 * time.Minute))
	latest := hpEncode(t, ctx, &reg)
	r := f.attempt.Reservation
	r.Renewals = append(r.Renewals, &dispatch.TicketRenewal{
		OperationId: hpID(), IfMatch: `"h6"`, GateLeaseId: r.GateLeaseId, Body: latest, Sha256: hpSum(latest), Observed: true,
	})
	reg.Revision++
	reg.Reservation = nil
	f.latest, f.registry, f.cleared = latest, latest, hpEncode(t, ctx, &reg)
}

// hpManifest selects the shape of an attempt manifest.
type hpManifest int

const (
	// hpStandalone is a standalone cursor's manifest, which names only its snapshot.
	hpStandalone hpManifest = iota
	// hpRead is a first read attempt's manifest, which also names its attempt prefix.
	hpRead
	// hpWriter is the reservation holder's ticket-bound writer manifest.
	hpWriter
)

// manifest returns a valid manifest of the given shape for the fixture's first attempt, and a copy of its one
// snapshot.
func (f *hpFixture) manifest(t *testing.T, ctx context.Context, shape hpManifest, observed bool) (*dispatch.CursorRoots, *storage.SnapshotRef) {
	t.Helper()
	l := newLayout(hpScope)
	snap := model.SnapshotID(uuid.New())
	ref := &storage.SnapshotRef{SnapshotId: snap.String(), Location: l.location(snapshotName(snap)), Sha256: digestText(model.Digest(sha256.Sum256([]byte("snapshot"))))}
	roots := &storage.RootsRecord{FormatVersion: recordFormat, Snapshots: []*storage.SnapshotRef{ref}}
	r := &dispatch.CursorRoots{OperationId: hpID(), Observed: observed}
	if shape != hpStandalone {
		roots.OutputPrefixes = []string{l.name(attemptDir(f.tx, 1))}
		r.Transaction = string(f.tx)
	}
	if shape == hpWriter {
		r.TicketId = f.ticket
	}
	r.Body = hpEncode(t, ctx, roots)
	r.Sha256 = hpSum(r.Body)
	return r, proto.CloneOf(ref)
}

// intent enrolls in m, the fixture's attempt manifest with snapshot base, a valid first intent of registration id and
// incarnation, bound to m's ticket when it has one, and returns the intent record.
func (f *hpFixture) intent(t *testing.T, ctx context.Context, m *dispatch.CursorRoots, base *storage.SnapshotRef, id, incarnation string, observed bool) *storage.IntentRecord {
	t.Helper()
	l := newLayout(hpScope)
	d := digestText(model.Digest(m.Sha256))
	v := &storage.IntentRecord{
		FormatVersion: recordFormat, TransactionId: string(f.tx), AttemptId: 1, RequestDigest: f.request, ExecutionMode: f.mode,
		Identity: &storage.Ref{Location: l.location(identityName(f.tx)), Sha256: digestText(model.Digest(f.slot.Create.Sha256))},
		Base:     base, BaseEtag: `"p1"`, BasePointerSha256: digestText(model.Digest(sha256.Sum256([]byte("pointer")))),
		RegistrationId: id, RegistrationIncarnation: incarnation, RootManifest: &storage.Ref{Location: l.location(rootsName(d)), Sha256: d},
		ConstraintGraphSha256: digestText(model.Digest(sha256.Sum256([]byte("graph")))), OutputPrefixes: []string{l.name(attemptDir(f.tx, 1))},
		AbsoluteDeadline: storedTime(hpTime.Add(30 * time.Minute)), CreatedAt: storedTime(hpTime.Add(90 * time.Second)),
	}
	if m.TicketId != "" {
		v.ReservationTicketId = proto.String(m.TicketId)
	}
	body := hpEncode(t, ctx, v)
	m.Intent = &dispatch.ReadCreate{OperationId: hpID(), Body: body, Sha256: hpSum(body), Observed: observed}
	return v
}

// outputs enrolls in m, the fixture's read manifest with intent v, an observed result upload declaration and its
// observed result.
func (f *hpFixture) outputs(t *testing.T, ctx context.Context, m *dispatch.CursorRoots, v *storage.IntentRecord) {
	t.Helper()
	result := hpEncode(t, ctx, &storage.ResultPayload{FormatVersion: 1, TransactionId: string(f.tx), AttemptId: 1, RequestDigest: v.RequestDigest})
	upload := hpEncode(t, ctx, &storage.UploadIntentRecord{FormatVersion: recordFormat, TransactionId: string(f.tx), AttemptId: 1, Object: &storage.Object{
		Location: newLayout(hpScope).location(resultName(f.tx, 1)), Sha256: digestText(model.Digest(sha256.Sum256(result))), ByteLength: uint64(len(result)),
		Role: storage.ObjectRole_OBJECT_ROLE_RESULT,
	}})
	m.Upload = &dispatch.ReadCreate{OperationId: hpID(), Body: upload, Sha256: hpSum(upload), Observed: true}
	m.Result = &dispatch.ReadCreate{OperationId: hpID(), Body: result, Sha256: hpSum(result), Observed: true}
}

// admit enrolls the fixture's read admission of reader g, which registers intent v.
func (f *hpFixture) admit(t *testing.T, ctx context.Context, g *storage.Registration, v *storage.IntentRecord, observed bool) {
	t.Helper()
	var st storage.StatusRecord
	if err := decodeRecord(ctx, f.admitting, &st); err != nil {
		t.Fatal(err)
	}
	a := st.Attempts[0]
	a.Phase, a.UpdatedAt = storage.AttemptPhase_ATTEMPT_PHASE_NEW, storedTime(hpTime.Add(4*time.Minute))
	a.Execution = &storage.AttemptExecution{Intent: g.Attempt.Intent, RegistrationId: g.Id, BaseEtag: v.BaseEtag}
	st.Revision++
	body := hpEncode(t, ctx, &st)
	f.attempt.ReadAdmission = &dispatch.ReadAdmission{OperationId: hpID(), IfMatch: `"b2"`, Sha256: hpSum(body), Body: body, Observed: observed}
}

// hpReader returns a live reader registration of manifest m's snapshot base: the durable reader that intent v
// declares, or a standalone reader when v is nil.
func hpReader(m *dispatch.CursorRoots, base *storage.SnapshotRef, v *storage.IntentRecord) *storage.Registration {
	l := newLayout(hpScope)
	d := digestText(model.Digest(m.Sha256))
	g := &storage.Registration{
		Id: hpID(), Incarnation: hpID(), Kind: storage.RegistrationKind_REGISTRATION_KIND_READER, State: storage.RegistrationState_REGISTRATION_STATE_LIVE,
		RootSnapshot: base, RootManifest: &storage.Ref{Location: l.location(rootsName(d)), Sha256: d},
		ExpiresAt: storedTime(hpTime.Add(5 * time.Minute)), AbsoluteDeadline: storedTime(hpTime.Add(30 * time.Minute)),
	}
	if v != nil {
		g.Id, g.Incarnation, g.OutputPrefixes, g.AbsoluteDeadline = v.RegistrationId, v.RegistrationIncarnation, v.OutputPrefixes, v.AbsoluteDeadline
		g.Attempt = &storage.RegistrationAttempt{TransactionId: v.TransactionId, AttemptId: 1, Intent: &storage.Ref{
			Location: l.location(intentName(model.TransactionID(v.TransactionId), 1)), Sha256: digestText(model.Digest(m.Intent.Sha256)),
		}}
	}
	return g
}

// cursor returns the observed insertion of reader g, followed by renewals observed expiry renewals and an observed
// release whose body is exactly the fixture's registry predecessor, so the reader came and went before the
// reservation's installation. The predecessor must hold no registration and a revision of at least renewals+3.
func (f *hpFixture) cursor(t *testing.T, ctx context.Context, g *storage.Registration, renewals int) *dispatch.CursorLease {
	t.Helper()
	var end storage.LifetimesRecord
	if err := decodeRecord(ctx, f.prior, &end); err != nil {
		t.Fatal(err)
	}
	if len(end.Registrations) != 0 || end.Revision < uint64(renewals)+3 {
		t.Fatal("fixture: a released reader needs an empty predecessor of a later revision")
	}
	reg := &storage.LifetimesRecord{FormatVersion: recordFormat, Revision: end.Revision - uint64(renewals) - 2}
	prior := hpEncode(t, ctx, reg)
	reg.Revision++
	reg.Registrations = []*storage.Registration{proto.CloneOf(g)}
	body := hpEncode(t, ctx, reg)
	r := &dispatch.CursorLease{
		RegistrationId: g.Id, Incarnation: g.Incarnation, OperationId: hpID(), IfMatch: `"c0"`, GateLeaseId: hpID(), PriorBody: prior, Body: body,
		Sha256: hpSum(body), Observed: true,
	}
	latest := body
	for i := range renewals {
		next := proto.CloneOf(reg.Registrations[0])
		next.ExpiresAt = storedTime(next.ExpiresAt.AsTime().Add(5 * time.Minute))
		reg.Registrations[0] = next
		reg.Revision++
		data := hpEncode(t, ctx, reg)
		r.Renewals = append(r.Renewals, &dispatch.CursorRenewal{
			OperationId: hpID(), IfMatch: fmt.Sprintf(`"c%d"`, i+1), GateLeaseId: r.GateLeaseId, Body: data, Sha256: hpSum(data), PriorSha256: hpSum(latest), Observed: true,
		})
		latest = data
	}
	reg.Registrations = nil
	reg.Revision++
	released := hpEncode(t, ctx, reg)
	if !bytes.Equal(released, f.prior) {
		t.Fatal("fixture: the reader's release does not write the reservation's predecessor")
	}
	r.Release = &dispatch.CursorRelease{
		OperationId: hpID(), IfMatch: fmt.Sprintf(`"c%d"`, renewals+1), GateLeaseId: r.GateLeaseId, Body: released, Sha256: hpSum(released),
		PriorSha256: hpSum(latest), PriorSize: int64(len(latest)), Observed: true,
	}
	return r
}

// hpStage names the step at which a refusing row must refuse.
type hpStage int

const (
	// hpAnyStage leaves the refusing step unchecked.
	hpAnyStage hpStage = iota
	// hpLoad requires the provider root's loader to refuse the root, so that the refusal precedes any quiescence check.
	hpLoad
	// hpQuiet requires the loader to accept the root and checkQuiescent to refuse it as TemporaryUnavailable.
	hpQuiet
	// hpCell requires the loader and checkQuiescent to accept the root and the existing checkAllocation to refuse the
	// transaction's cell, so that the refusal precedes checkHandoffShape.
	hpCell
	// hpShape requires every earlier check to accept and checkHandoffShape to refuse the bounded shape.
	hpShape
)

// TestHandoffPredecessor checks that observePredecessor reports, without writing, the exact registry predecessor of
// an installed first DrainMember attempt whose holder recorded ADMISSION_FAILED and which no clear has been enrolled
// against, and refuses every other shape. Its controls keep an observed terminal status from standing for authority,
// and the absence of an enrolled clear from standing for a verified clearance. Each quiescence refusal is paired with
// a control that differs from it only in the observation it lacks, except where a comment shows that the loader
// forbids that difference alone, and staged rows show whether the loader, the quiescence check, the existing cell
// validation or the bounded shape refuses. Rows marked synthetic hold states that the loader accepts but that the
// dispatch paths read for this test would not produce while the reservation is installed, or that a store with strong
// ETags cannot hold. They isolate one check as defense in depth and claim nothing about reachability.
func TestHandoffPredecessor(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	read := storage.ExecutionMode_EXECUTION_MODE_READ_ONLY
	drain := hpConfig{kind: model.KindDrainMember, mode: storage.ExecutionMode_EXECUTION_MODE_PUBLICATION, key: "drain-1", revision: 3}
	renewed, later, adding, readOnly, registered := drain, drain, drain, drain, drain
	renewed.renew, later.revision, adding.kind, readOnly.mode, registered.reader = true, 4, model.KindAddMember, read, true
	// Another publication DrainMember: racing enrolls its installation against drain's predecessor, and clearing's
	// clear writes exactly that predecessor.
	racing, clearing := drain, drain
	racing.key, clearing.key, clearing.revision = "drain-0", "drain-0", drain.revision-2
	reading := hpConfig{kind: model.KindExecute, mode: read, key: "read-0", revision: drain.revision}
	l := newLayout(hpScope)
	registryLoc := l.location(lifetimesName)

	// cleared adds another transaction's terminal reservation whose clear, observed or not, wrote f's predecessor
	// before f's installation.
	cleared := func(t *testing.T, f *hpFixture, observed bool) {
		t.Helper()
		b := newHPFixture(t, ctx, clearing)
		if !bytes.Equal(b.cleared, f.prior) {
			t.Fatal("fixture: the other clear does not write this reservation's predecessor")
		}
		b.attempt.Reservation.IfMatch = `"b3"`
		b.attempt.Reservation.Clear = b.clear(observed)
		b.attempt.Reservation.Clear.IfMatch = `"b4"`
		f.add(b)
	}
	// unreserved adds another transaction's first attempt without a reservation, with its admission failure or still
	// admitting.
	unreserved := func(t *testing.T, f *hpFixture, terminal, observed bool) {
		t.Helper()
		b := newHPFixture(t, ctx, racing)
		b.attempt.Reservation, b.attempt.Observed = nil, observed
		if !terminal {
			b.attempt.Terminal = nil
		}
		f.add(b)
	}
	// standalone adds a standalone reader that was inserted, renewed renewals times and released before f's
	// installation, and returns its enrollment.
	standalone := func(t *testing.T, f *hpFixture, renewals int) *dispatch.CursorLease {
		t.Helper()
		m, base := f.manifest(t, ctx, hpStandalone, true)
		f.addRoots(m)
		r := f.cursor(t, ctx, hpReader(m, base, nil), renewals)
		f.root.Cursors = []*dispatch.CursorLease{r}
		return r
	}
	// writer adds the holder's own observed writer manifest and its writer intent, observed or not.
	writer := func(t *testing.T, f *hpFixture, observed bool) {
		t.Helper()
		m, base := f.manifest(t, ctx, hpWriter, true)
		f.intent(t, ctx, m, base, hpID(), f.reservation.HolderIncarnation, observed)
		f.addRoots(m)
	}
	// durable adds another transaction's first read attempt, still admitting, with its observed manifest and its read
	// intent, observed or not.
	durable := func(t *testing.T, f *hpFixture, observed bool) (*hpFixture, *dispatch.CursorRoots, *storage.IntentRecord) {
		t.Helper()
		b := newHPFixture(t, ctx, reading)
		b.attempt.Reservation, b.attempt.Terminal = nil, nil
		m, base := b.manifest(t, ctx, hpRead, true)
		v := b.intent(t, ctx, m, base, hpID(), hpID(), observed)
		f.add(b)
		f.addRoots(m)
		return b, m, v
	}
	// admitted adds a durable read whose read admission, observed or not, names a reader that was inserted and
	// released before f's installation.
	admitted := func(t *testing.T, f *hpFixture, observed bool) {
		t.Helper()
		b, m, v := durable(t, f, true)
		g := hpReader(m, v.Base, v)
		f.root.Cursors = []*dispatch.CursorLease{f.cursor(t, ctx, g, 0)}
		b.admit(t, ctx, g, v, observed)
	}

	tests := []struct {
		name    string
		config  hpConfig
		edit    func(t *testing.T, f *hpFixture)
		prepare func(t *testing.T, s *hpStore, p scopeCells, f *hpFixture)
		unbound bool
		absent  bool
		// laterClear, after a successful observation, directly replaces the stored provider root with one that names an
		// unobserved clear of the holder's reservation, at a fresh ETag. It is a fixture edit, not a dispatcher root CAS:
		// it shows only that the observed root version is then no longer current and that a repeat observation refuses.
		laterClear bool
		wantErr    bool
		kind       errors.Type
		permanent  bool
		// stage, for a refusing row, names the step that must refuse.
		stage hpStage
	}{
		{name: "Success: installed terminal predecessor", config: drain},
		{name: "Success: latest renewal is the predecessor", config: renewed},
		{
			// Identical bytes at a fresh ETag are accepted and reported at that ETag: the observation names only the
			// current version, and claims nothing about whether the registry changed after the ticket's write.
			name: "Success: identical registry bytes at a later version", config: drain,
			prepare: func(t *testing.T, s *hpStore, p scopeCells, f *hpFixture) { s.set(registryLoc, f.registry) },
		},
		{name: "Success: a later root version naming the holder's unobserved clear refuses a repeat observation", config: drain, laterClear: true},
		{
			// The prior-clear handoff case is out of scope, whether or not its send was observed.
			name: "Error: unobserved clear already enrolled", config: drain,
			edit:    func(t *testing.T, f *hpFixture) { f.attempt.Reservation.Clear = f.clear(false) },
			wantErr: true, kind: errors.TypeUnsupportedOperation, permanent: true,
		},
		{
			name: "Error: verified clearance already observed", config: drain,
			edit: func(t *testing.T, f *hpFixture) {
				f.attempt.Reservation.Clear = f.clear(true)
				f.registry = f.cleared
			},
			wantErr: true, kind: errors.TypeUnsupportedOperation, permanent: true,
		},
		{
			// Control: cleared bytes in the registry without an enrolled clear are not a verified clearance.
			name: "Error: registry holds cleared bytes without an enrolled clear", config: drain,
			edit:    func(t *testing.T, f *hpFixture) { f.registry = f.cleared },
			wantErr: true, kind: errors.TypePreconditionFailed,
		},
		{
			// Control: an installed reservation alone is not a terminal predecessor; its holder may still be live.
			name: "Error: no terminal status", config: drain,
			edit: func(t *testing.T, f *hpFixture) {
				f.attempt.Terminal = nil
				f.status = f.admitting
			},
			wantErr: true, kind: errors.TypePreconditionFailed,
		},
		{
			name: "Error: transaction without an allocation", config: drain, absent: true,
			wantErr: true, kind: errors.TypePreconditionFailed,
		},
		{
			// The holder's terminal send may have landed; until it is observed the target status may still change.
			name: "Error: unobserved terminal status", config: drain,
			edit:    func(t *testing.T, f *hpFixture) { f.attempt.Terminal.Observed = false },
			wantErr: true, kind: errors.TypeTemporaryUnavailable, stage: hpQuiet,
		},
		{
			name: "Error: target status is not the terminal status", config: drain,
			edit:    func(t *testing.T, f *hpFixture) { f.status = f.admitting },
			wantErr: true, kind: errors.TypePreconditionFailed,
		},
		{
			// Synthetic: a strong ETag names one version, so a store cannot serve the replaced version's tag with the
			// terminal bytes. The row isolates the tag check, which the byte comparison alone would pass.
			name: "Error: target status at the version the terminal status replaced (synthetic)", config: drain,
			prepare: func(t *testing.T, s *hpStore, p scopeCells, f *hpFixture) {
				s.objects[l.location(statusName(f.tx))] = hpObject{data: f.status, tag: blob.ETag(f.attempt.Terminal.IfMatch)}
			},
			wantErr: true, kind: errors.TypePreconditionFailed,
		},
		{
			name: "Error: target registry is not the latest ticket", config: drain,
			edit:    func(t *testing.T, f *hpFixture) { f.registry = f.prior },
			wantErr: true, kind: errors.TypePreconditionFailed,
		},
		{
			// Synthetic, as for the status: the row isolates the registry's tag check.
			name: "Error: target registry at the version its ticket replaced (synthetic)", config: drain,
			prepare: func(t *testing.T, s *hpStore, p scopeCells, f *hpFixture) {
				s.objects[registryLoc] = hpObject{data: f.registry, tag: blob.ETag(f.attempt.Reservation.IfMatch)}
			},
			wantErr: true, kind: errors.TypePreconditionFailed,
		},
		{
			name: "Error: renewed registry still at the installation", config: renewed,
			edit:    func(t *testing.T, f *hpFixture) { f.registry = f.attempt.Reservation.Body },
			wantErr: true, kind: errors.TypePreconditionFailed,
		},
		{
			// Existing validation: no renewal may follow a terminal status, so an unobserved one is corrupt.
			name: "Error: unobserved renewal after the terminal status", config: renewed,
			edit:    func(t *testing.T, f *hpFixture) { f.attempt.Reservation.Renewals[0].Observed = false },
			wantErr: true, kind: errors.TypeCorruptMetadata, permanent: true, stage: hpLoad,
		},
		{
			name: "Error: another publication kind", config: adding,
			wantErr: true, kind: errors.TypeUnsupportedOperation, permanent: true, stage: hpShape,
		},
		{
			// Existing validation: checkAllocation's reservation check refuses a read-only identity's reservation as
			// corrupt before checkHandoffShape, whose own mode test no loader-accepted cell reaches.
			name: "Error: read-only identity", config: readOnly,
			wantErr: true, kind: errors.TypeCorruptMetadata, permanent: true, stage: hpCell,
		},
		{
			// Existing validation: checkAllocation requires the terminal status to be exactly the catalog's rebuild of
			// the first attempt's admission failure from its admitting status, so any other terminal, here one that
			// skips a revision, is corrupt before checkHandoffShape, whose own status test no loader- and cell-accepted
			// state reaches.
			name: "Error: terminal status other than the catalog's admission failure", config: drain,
			edit: func(t *testing.T, f *hpFixture) {
				var end storage.StatusRecord
				if err := decodeRecord(ctx, f.attempt.Terminal.Body, &end); err != nil {
					t.Fatal(err)
				}
				end.Revision++
				data := hpEncode(t, ctx, &end)
				f.attempt.Terminal.Body, f.attempt.Terminal.Sha256 = data, hpSum(data)
			},
			wantErr: true, kind: errors.TypeCorruptMetadata, permanent: true, stage: hpCell,
		},
		{
			// The bounded shape refuses any registration in the installed registry. This fixture places a live reader
			// there with no pool cursor enrollment; how that state would arise while every pool cursor is released is
			// not shown, so the row checks only the shape refusal.
			name: "Error: registry with a registration", config: registered,
			wantErr: true, kind: errors.TypeUnsupportedOperation, permanent: true, stage: hpShape,
		},

		// Other transactions' allocations and first attempts.
		{
			// Control for the unsettled allocation: a settled allocation that has not begun a first attempt.
			name: "Success: another transaction's settled allocation without a first attempt", config: drain,
			edit: func(t *testing.T, f *hpFixture) {
				b := newHPFixture(t, ctx, racing)
				b.alloc.FirstAttempt = nil
				f.add(b)
			},
		},
		{
			name: "Error: another transaction's unsettled allocation", config: drain,
			edit: func(t *testing.T, f *hpFixture) {
				b := newHPFixture(t, ctx, racing)
				b.alloc.FirstAttempt, b.alloc.FinalCharge = nil, 0
				f.add(b)
			},
			wantErr: true, kind: errors.TypeTemporaryUnavailable, stage: hpQuiet,
		},
		{
			// Control for the unobserved first attempt: an observed one that has not installed a reservation.
			name: "Success: another transaction's admitting first attempt without a reservation", config: drain,
			edit: func(t *testing.T, f *hpFixture) { unreserved(t, f, false, true) },
		},
		{
			name: "Error: another transaction's unobserved first attempt", config: drain,
			edit:    func(t *testing.T, f *hpFixture) { unreserved(t, f, false, false) },
			wantErr: true, kind: errors.TypeTemporaryUnavailable, stage: hpQuiet,
		},
		{
			name: "Success: another transaction's admission failure without a reservation", config: drain,
			edit: func(t *testing.T, f *hpFixture) { unreserved(t, f, true, true) },
		},
		{
			// Existing validation: a terminal status needs its observed first attempt, so the loader refuses this
			// before any quiescence check could.
			name: "Error: another transaction's terminal status after an unobserved first attempt", config: drain,
			edit:    func(t *testing.T, f *hpFixture) { unreserved(t, f, true, false) },
			wantErr: true, kind: errors.TypeCorruptMetadata, permanent: true, stage: hpLoad,
		},
		{
			// Control: the other reservation was installed, cleared, and its clear observed, writing exactly this
			// installation's predecessor.
			name: "Success: another transaction's observed clear", config: drain,
			edit: func(t *testing.T, f *hpFixture) { cleared(t, f, true) },
		},
		{
			// The other holder's clear enrolled and wrote this installation's predecessor, but its send is unobserved,
			// so the pool cannot yet show the registry free of it.
			name: "Error: another transaction's enrolled, unobserved clear", config: drain,
			edit:    func(t *testing.T, f *hpFixture) { cleared(t, f, false) },
			wantErr: true, kind: errors.TypeTemporaryUnavailable, stage: hpQuiet,
		},
		{
			// Both installations were enrolled against one registry version, which the installation path does not
			// refuse; only this one's send was observed.
			name: "Error: another transaction's unobserved installation against the same predecessor", config: drain,
			edit: func(t *testing.T, f *hpFixture) {
				b := newHPFixture(t, ctx, racing)
				if !bytes.Equal(b.prior, f.prior) {
					t.Fatal("fixture: the racing installation has another predecessor")
				}
				b.attempt.Terminal = nil
				b.attempt.Reservation.Observed, b.attempt.Reservation.IfMatch = false, f.attempt.Reservation.IfMatch
				f.add(b)
			},
			wantErr: true, kind: errors.TypeTemporaryUnavailable, stage: hpQuiet,
		},

		// Manifests and the holder's own writer intent.
		{
			name: "Success: the holder's observed writer manifest", config: drain,
			edit: func(t *testing.T, f *hpFixture) {
				m, _ := f.manifest(t, ctx, hpWriter, true)
				f.addRoots(m)
			},
		},
		{
			name: "Success: the holder's observed writer intent", config: drain,
			edit: func(t *testing.T, f *hpFixture) { writer(t, f, true) },
		},
		{
			// Neither the intent's enrollment nor the admission failure read for this test refuses this order.
			name: "Error: the holder's unobserved writer intent", config: drain,
			edit:    func(t *testing.T, f *hpFixture) { writer(t, f, false) },
			wantErr: true, kind: errors.TypeTemporaryUnavailable, stage: hpQuiet,
		},
		{
			name: "Error: unobserved manifest create", config: drain,
			edit: func(t *testing.T, f *hpFixture) {
				m, _ := f.manifest(t, ctx, hpStandalone, false)
				f.addRoots(m)
			},
			wantErr: true, kind: errors.TypeTemporaryUnavailable, stage: hpQuiet,
		},
		{
			// The other reader observed its intent before this installation; inserting its reader would wait for the
			// reservation's clear.
			name: "Success: another transaction's observed read intent", config: drain,
			edit: func(t *testing.T, f *hpFixture) { durable(t, f, true) },
		},
		{
			name: "Error: another transaction's unobserved read intent", config: drain,
			edit:    func(t *testing.T, f *hpFixture) { durable(t, f, false) },
			wantErr: true, kind: errors.TypeTemporaryUnavailable, stage: hpQuiet,
		},
		{
			// Synthetic: an upload needs an admitted read, whose reader this still admitting fixture never inserted.
			name: "Success: another transaction's observed read upload and result (synthetic)", config: drain,
			edit: func(t *testing.T, f *hpFixture) {
				b, m, v := durable(t, f, true)
				b.outputs(t, ctx, m, v)
			},
		},
		{
			name: "Error: another transaction's unobserved read upload (synthetic)", config: drain,
			edit: func(t *testing.T, f *hpFixture) {
				b, m, v := durable(t, f, true)
				b.outputs(t, ctx, m, v)
				m.Upload.Observed, m.Result = false, nil
			},
			wantErr: true, kind: errors.TypeTemporaryUnavailable, stage: hpQuiet,
		},
		{
			name: "Error: another transaction's unobserved read result (synthetic)", config: drain,
			edit: func(t *testing.T, f *hpFixture) {
				b, m, v := durable(t, f, true)
				b.outputs(t, ctx, m, v)
				m.Result.Observed = false
			},
			wantErr: true, kind: errors.TypeTemporaryUnavailable, stage: hpQuiet,
		},
		{
			// Synthetic: the read admission's reader is released, which needs the read's observed terminal status and
			// so its observed admission. The pair isolates the admission's observation bit.
			name: "Success: another transaction's observed read admission of a released reader (synthetic)", config: drain,
			edit: func(t *testing.T, f *hpFixture) { admitted(t, f, true) },
		},
		{
			name: "Error: another transaction's unobserved read admission of a released reader (synthetic)", config: drain,
			edit:    func(t *testing.T, f *hpFixture) { admitted(t, f, false) },
			wantErr: true, kind: errors.TypeTemporaryUnavailable, stage: hpQuiet,
		},

		// Readers. The installation path refuses while any reader's release is unobserved, and a reader cannot be
		// inserted while a reservation is uncleared, so only released readers are reachable here.
		{
			name: "Success: a standalone reader released before the installation", config: drain,
			edit: func(t *testing.T, f *hpFixture) { standalone(t, f, 0) },
		},
		{
			name: "Success: a renewed standalone reader released before the installation", config: later,
			edit: func(t *testing.T, f *hpFixture) { standalone(t, f, 1) },
		},
		{
			name: "Error: a reader without a release (synthetic)", config: drain,
			edit:    func(t *testing.T, f *hpFixture) { standalone(t, f, 0).Release = nil },
			wantErr: true, kind: errors.TypeTemporaryUnavailable, stage: hpQuiet,
		},
		{
			name: "Error: a reader with an unobserved release (synthetic)", config: drain,
			edit:    func(t *testing.T, f *hpFixture) { standalone(t, f, 0).Release.Observed = false },
			wantErr: true, kind: errors.TypeTemporaryUnavailable, stage: hpQuiet,
		},
		{
			// The loader requires every renewal and release to follow an observed transition, so an unobserved
			// insertion or renewal also lacks the release, and the release test refuses these two rows first. Their
			// own insertion and renewal tests are defensive for loader-accepted roots; the paired loader rows below
			// show that their only distinguishing variants, an observed release after either, are corrupt.
			name: "Error: an unobserved reader insertion (synthetic)", config: drain,
			edit: func(t *testing.T, f *hpFixture) {
				r := standalone(t, f, 0)
				r.Observed, r.Release = false, nil
			},
			wantErr: true, kind: errors.TypeTemporaryUnavailable, stage: hpQuiet,
		},
		{
			name: "Error: an unobserved reader renewal (synthetic)", config: later,
			edit: func(t *testing.T, f *hpFixture) {
				r := standalone(t, f, 1)
				r.Renewals[0].Observed, r.Release = false, nil
			},
			wantErr: true, kind: errors.TypeTemporaryUnavailable, stage: hpQuiet,
		},
		{
			// Existing validation: a release needs its observed predecessor.
			name: "Error: a reader released after an unobserved insertion", config: drain,
			edit:    func(t *testing.T, f *hpFixture) { standalone(t, f, 0).Observed = false },
			wantErr: true, kind: errors.TypeCorruptMetadata, permanent: true, stage: hpLoad,
		},
		{
			// Existing validation: a release needs its observed predecessor.
			name: "Error: a reader released after an unobserved renewal", config: later,
			edit:    func(t *testing.T, f *hpFixture) { standalone(t, f, 1).Renewals[0].Observed = false },
			wantErr: true, kind: errors.TypeCorruptMetadata, permanent: true, stage: hpLoad,
		},

		// The provider root and pool.
		{
			// Identical root bytes at a fresh ETag still refuse: the bracket compares versions, not bytes.
			name: "Error: provider root replaced during the target reads", config: drain,
			prepare: func(t *testing.T, s *hpStore, p scopeCells, f *hpFixture) {
				s.onGet = func(s *hpStore, location string) {
					if location == registryLoc {
						s.set(p.root, s.objects[p.root].data)
					}
				}
			},
			wantErr: true, kind: errors.TypeTemporaryUnavailable,
		},
		{
			name: "Error: malformed provider root", config: drain,
			prepare: func(t *testing.T, s *hpStore, p scopeCells, f *hpFixture) { s.set(p.root, []byte{0xff}) },
			wantErr: true, kind: errors.TypeCorruptMetadata, permanent: true, stage: hpLoad,
		},
		{
			name: "Error: pool without canonical binding", config: drain, unbound: true,
			wantErr: true, kind: errors.TypeInvalidArgument, permanent: true,
		},
	}
	for _, test := range tests {
		f := newHPFixture(t, ctx, test.config)
		if test.edit != nil {
			test.edit(t, f)
		}
		s := &hpStore{objects: map[string]hpObject{}}
		p, err := canonicalPool(ctx, func() blob.Store { return s }, hpScope, hpCapacity)
		if err != nil {
			t.Fatalf("%s: %v", test.name, err)
		}
		f.install(t, s, p)
		if test.prepare != nil {
			test.prepare(t, s, p, f)
		}
		p.bound = !test.unbound
		tx := f.tx
		if test.absent {
			tx = model.TransactionID(strings.Repeat("1", 64))
		}

		got, err := p.observePredecessor(ctx, tx)
		reads := s.reads
		if s.other != 0 {
			t.Errorf("%s: made %d writes, listings or lease requests, want 0", test.name, s.other)
		}
		switch {
		case err == nil && test.wantErr:
			t.Errorf("%s: got err == nil, want err != nil", test.name)
			continue
		case err != nil && !test.wantErr:
			t.Errorf("%s: got err == %v, want err == nil", test.name, err)
			continue
		case err != nil:
			// The kind selects the caller's branch: TemporaryUnavailable retries a fresh observation,
			// PreconditionFailed abandons this predecessor, and the permanent kinds stop this handoff path.
			if d := errors.Details(err); errors.Type(d.GetKind()) != test.kind || d.GetPermanent() != test.permanent {
				t.Errorf("%s: got %v (permanent %t), want %v (permanent %t)", test.name, err, d.GetPermanent(), test.kind, test.permanent)
			}
			if test.stage == hpAnyStage {
				continue
			}
			// A staged refusal precedes any target read: the loader and checkQuiescent refuse after the first root read,
			// and checkAllocation and checkHandoffShape after the cell read. Rerunning the steps separates them.
			want := 1
			if test.stage >= hpCell {
				want = 2
			}
			if reads != want {
				t.Errorf("%s: refused after %d reads, want %d", test.name, reads, want)
			}
			root, _, _, lerr := p.load(ctx)
			if (test.stage == hpLoad) != (lerr != nil) {
				t.Errorf("%s: loader got %v, want a refusal only at the loader stage", test.name, lerr)
			}
			if lerr != nil {
				continue
			}
			qerr := checkQuiescent(ctx, root, f.tx)
			if (test.stage == hpQuiet) != (qerr != nil) {
				t.Errorf("%s: checkQuiescent got %v, want a refusal only at the quiescence stage", test.name, qerr)
			}
			if qerr != nil {
				if errors.Type(errors.Details(qerr).GetKind()) != errors.TypeTemporaryUnavailable {
					t.Errorf("%s: checkQuiescent got %v, want TemporaryUnavailable", test.name, qerr)
				}
				continue
			}
			if test.stage < hpCell {
				continue
			}
			i, ok := allocationIndex(root, f.tx)
			if !ok {
				t.Errorf("%s: root has no allocation for the transaction", test.name)
				continue
			}
			a := root.Allocations[i]
			slot, _, err := p.slot(f.tx).load(ctx)
			if err != nil {
				t.Errorf("%s: cell load got %v, want nil", test.name, err)
				continue
			}
			aerr := checkAllocation(ctx, a, slot)
			if (test.stage == hpCell) != (aerr != nil) {
				t.Errorf("%s: checkAllocation got %v, want a refusal only at the cell stage", test.name, aerr)
			}
			if aerr != nil {
				continue
			}
			_, installed, _ := ticketTarget(a.FirstAttempt.Reservation)
			if _, err := checkHandoffShape(ctx, slot.Create.Body, a.FirstAttempt.Terminal.Body, installed); err == nil {
				t.Errorf("%s: checkHandoffShape accepted the shape, want its refusal", test.name)
			}
			continue
		}

		root, status, registry := s.objects[p.root], s.objects[l.location(statusName(f.tx))], s.objects[registryLoc]
		if got.tx != f.tx || got.ticket != f.ticket {
			t.Errorf("%s: got transaction %s ticket %s, want %s and %s", test.name, got.tx, got.ticket, f.tx, f.ticket)
		}
		if got.root != root.tag || got.status != status.tag || got.registry != registry.tag {
			t.Errorf("%s: got versions %s %s %s, want %s %s %s", test.name, got.root, got.status, got.registry, root.tag, status.tag, registry.tag)
		}
		if !bytes.Equal(got.cleared, f.cleared) {
			t.Errorf("%s: cleared registry is not the latest ticket with its reservation removed", test.name)
		}
		if !bytes.Equal(registry.data, f.latest) {
			t.Errorf("%s: observation changed the target registry", test.name)
		}
		if reads != 5 {
			t.Errorf("%s: made %d reads, want the 2 root, 1 cell and 2 target reads", test.name, reads)
		}
		if test.laterClear {
			// A direct fixture edit stands in for the holder's own clear enrollment, which needs no permission from
			// this observation; the recorded root version is then no longer current, so a later enrollment
			// conditioned on it would fail its CAS. This shows the version change and the repeat refusal, not a CAS.
			f.attempt.Reservation.Clear = f.clear(false)
			data, err := proto.Marshal(f.root)
			if err != nil {
				t.Fatal(err)
			}
			if tag := s.set(p.root, data); tag == got.root {
				t.Errorf("%s: the later root kept the observed root version", test.name)
			}
			_, err = p.observePredecessor(ctx, f.tx)
			if errors.Type(errors.Details(err).GetKind()) != errors.TypeUnsupportedOperation {
				t.Errorf("%s: after the later root got %v, want UnsupportedOperation", test.name, err)
			}
		}
	}
}
