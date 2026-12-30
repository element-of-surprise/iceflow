package catalog

import (
	"bytes"
	"crypto/sha256"
	"slices"
	"uuid"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// checkCursorRoots checks the exact standalone cursor or first-attempt read manifest shape and returns the decoded
// enrolled intent, or nil when r has none. This verifies no snapshot's existence, reachability or authorization,
// leaves binding a writer intent to its original reservation to [manifestAllocation] and [issuedBy] callers, and
// creates no live registration.
func (p scopeCells) checkCursorRoots(ctx context.Context, r *dispatch.CursorRoots) (*storage.IntentRecord, error) {
	sum := sha256.Sum256(r.Body)
	if !canonicalUUID(r.OperationId) || !bytes.Equal(sum[:], r.Sha256) {
		return nil, corrupt(ctx, "invalid cursor roots enrollment")
	}
	var roots storage.RootsRecord
	if err := decodeRecord(ctx, r.Body, &roots); err != nil {
		return nil, codecError(ctx, errors.CatStorage, errors.TypeCorruptMetadata, err)
	}
	if len(roots.Snapshots) == 0 || len(roots.Objects) != 0 {
		return nil, corrupt(ctx, "enrolled roots require snapshots and no explicit object list")
	}
	if r.TicketId != "" && (r.Transaction == "" || !canonicalUUID(r.TicketId) || len(roots.Snapshots) != 1 || r.Upload != nil || r.Result != nil) {
		return nil, corrupt(ctx, "invalid ticket-bound control writer manifest")
	}
	if r.Transaction == "" {
		if len(roots.OutputPrefixes) != 0 {
			return nil, corrupt(ctx, "standalone cursor roots must name only snapshots")
		}
	} else {
		if _, err := digestOf(ctx, r.Transaction); err != nil {
			return nil, corrupt(ctx, "invalid roots transaction")
		}
		want := newLayout(p.scope).name(attemptDir(model.TransactionID(r.Transaction), 1))
		if len(roots.OutputPrefixes) != 1 || roots.OutputPrefixes[0] != want {
			return nil, corrupt(ctx, "read roots do not name the exact attempt prefix")
		}
	}
	for _, s := range roots.Snapshots {
		id, ok := parseID[model.SnapshotID](s.GetSnapshotId())
		if !ok || s.GetLocation() != newLayout(p.scope).location(snapshotName(id)) {
			return nil, corrupt(ctx, "cursor root outside configured scope")
		}
	}
	var intent *storage.IntentRecord
	if r.Intent != nil {
		var err error
		if intent, err = p.checkReadIntent(ctx, r, &roots); err != nil {
			return nil, err
		}
	}
	return intent, p.checkReadOutputs(ctx, r)
}

// manifestAllocation returns the index in root of the allocation whose observed first attempt binds attempt manifest r,
// even after termination, or -1 for a standalone cursor, which needs none, and, for a writer manifest, the attempt's
// decoded original reservation, or nil otherwise. A read manifest's attempt has no reservation. A writer manifest must
// name the ticket and transaction of its attempt's observed original reservation Body, which later renewals and a clear
// never replace. Disagreement or an undecodable Body is permanent corrupt metadata. It reads nothing and leaves renewal
// history, the attempt number, other manifests and, with [issuedBy], the manifest's intent to its callers.
func manifestAllocation(ctx context.Context, root *dispatch.ScopeCells, r *dispatch.CursorRoots) (int, *storage.Reservation, error) {
	if r.Transaction == "" {
		return -1, nil, nil
	}
	i, ok := allocationIndex(root, model.TransactionID(r.Transaction))
	if !ok || !root.Allocations[i].FirstAttempt.GetObserved() {
		return -1, nil, corrupt(ctx, "manifest has no confirmed first attempt")
	}
	res := root.Allocations[i].FirstAttempt.Reservation
	if r.TicketId == "" && res == nil {
		return i, nil, nil
	}
	if r.TicketId == "" || !res.GetObserved() {
		return -1, nil, corrupt(ctx, "manifest and first attempt disagree on reservation")
	}
	var registry storage.LifetimesRecord
	if err := decodeRecord(ctx, res.Body, &registry); err != nil {
		return -1, nil, codecError(ctx, errors.CatStorage, errors.TypeCorruptMetadata, err)
	}
	s := registry.GetReservation()
	if s.GetTicketId() != r.TicketId || s.GetTransactionId() != r.Transaction {
		return -1, nil, corrupt(ctx, "control writer manifest and original reservation disagree")
	}
	return i, s, nil
}

// issuedBy reports whether writer intent v names exactly what [Store.Pin] could have issued under original
// reservation s: its transaction, attempt and ticket, its holder incarnation as the registration incarnation and an
// absolute deadline no later than its hard deadline, which may equal it. It reads nothing, checks no current time,
// liveness or renewal and authorizes nothing.
func issuedBy(s *storage.Reservation, v *storage.IntentRecord) bool {
	return v.GetTransactionId() == s.GetTransactionId() && v.GetAttemptId() == s.GetAttemptId() && v.GetReservationTicketId() == s.GetTicketId() &&
		v.GetRegistrationIncarnation() == s.GetHolderIncarnation() && v.GetAbsoluteDeadline() != nil && !after(v.GetAbsoluteDeadline(), s.GetHardDeadline())
}

// rootsIndex searches the digest-ordered manifest enrollments in a validated provider root.
func rootsIndex(root *dispatch.ScopeCells, digest []byte) (int, bool) {
	return slices.BinarySearchFunc(root.CursorRoots, digest, func(r *dispatch.CursorRoots, d []byte) int { return bytes.Compare(r.Sha256, d) })
}

// createCursorRoots enrolls a cursor or first supported attempt's immutable manifest before at most one catalog create. A
// duplicate enrollment refuses before any send; the catalog's own exact readback can accept a matching object. A
// manifest that the next load would not bind to its first attempt is refused as corrupt before any provider write.
// A pre-existing physical ID cannot consume the manifest grant. A concurrent enrollment still requires a second scan.
func (c *dispatchClient) createCursorRoots(ctx context.Context, w ControlWrite) (blob.WriteResult, error) {
	var zero blob.WriteResult
	p := c.pool
	attempt := w.Work != (ControlWork{})
	if w.ID == uuid.Nil() || (attempt && (w.Work.Attempt != 1 || w.Work.Transaction == "")) || w.Use != ControlNewGrowth || w.Begin != nil || !w.Put.IfNoneMatch || w.Put.IfMatch != "" || w.Put.LeaseID != (blob.LeaseID{}) ||
		w.Put.Location != newLayout(p.scope).location(rootsName(digestText(w.Put.SHA256))) {
		return zero, unsupported(ctx, "only exact content-addressed first-read or cursor roots can be created")
	}
	data, err := controlBytes(ctx, w.Put)
	if err != nil {
		return zero, err
	}
	r := &dispatch.CursorRoots{OperationId: w.ID.String(), Sha256: w.Put.SHA256[:], Body: data, Transaction: string(w.Work.Transaction)}
	if attempt {
		if err := p.reconcileFirst(ctx, w.Work.Transaction); err != nil {
			return zero, err
		}
	}
	root, tag, room, err := p.loadRoom(ctx)
	if err != nil {
		return zero, err
	}
	i, ok := rootsIndex(root, r.Sha256)
	if ok {
		return zero, errors.E(ctx, errors.CatConflict, errors.TypePreconditionFailed, errors.New("cursor roots already enrolled"))
	}
	if attempt {
		if r.TicketId, err = c.workTicket(ctx, root, w.Work.Transaction); err != nil {
			return zero, err
		}
	}
	if _, err := p.checkCursorRoots(ctx, r); err != nil {
		return zero, codecError(ctx, errors.CatRequest, errors.TypeInvalidArgument, err)
	}
	if _, _, err := manifestAllocation(ctx, root, r); err != nil {
		return zero, err
	}
	for _, other := range root.CursorRoots {
		if other.OperationId == r.OperationId {
			return zero, duplicateSendID(ctx)
		}
		if attempt && other.Transaction == r.Transaction {
			return zero, unavailable(ctx, "first read attempt already has a roots manifest")
		}
	}
	n := int64(len(data))
	if poolEntries(root) >= maxCellAllocations || room.free < n || room.operations == 0 || room.bytes < n {
		return zero, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.New("cursor roots exceed pool limits"))
	}
	if err := p.checkGrowth(ctx, tag, n); err != nil {
		return zero, err
	}
	if err := (identitySlot{pool: &p}).scanSendID(ctx, root, w.ID, unusedCursorSend); err != nil {
		return zero, err
	}
	root.CursorRoots = slices.Insert(root.CursorRoots, i, r)
	if err := p.saveRoot(ctx, tag, root); err != nil {
		return zero, err
	}
	if err := (identitySlot{pool: &p}).checkSendID(ctx, w.ID, rootsSend); err != nil {
		return zero, err
	}
	return p.targets.Put(ctx, blob.PutArgs{Location: w.Put.Location, IfNoneMatch: true, Body: &bodyReader{data: data}, Size: n, SHA256: w.Put.SHA256})
}

// observeCursorRoots checks a pending immutable manifest at its exact content-addressed destination. No
// failed target or provider read authorizes replay or removal of the charge.
func (p scopeCells) observeCursorRoots(ctx context.Context, digest []byte) error {
	return p.observeReadCreate(ctx, digest, readManifest)
}

// observeReadCreate confirms the designated manifest or read intent at its own immutable destination.
// A missing target leaves its create pending even if the owning attempt already terminated.
func (p scopeCells) observeReadCreate(ctx context.Context, digest []byte, part readPart) error {
	root, tag, _, err := p.load(ctx)
	if err != nil {
		return err
	}
	i, ok := rootsIndex(root, digest)
	if !ok {
		return corrupt(ctx, "cursor roots enrollment disappeared")
	}
	r := root.CursorRoots[i]
	name, body, observed := rootsName(digestText(model.Digest(r.Sha256))), r.Body, &r.Observed
	if part != readManifest {
		n := part.create(r)
		if n == nil {
			return unavailable(ctx, "immutable read create not enrolled")
		}
		name, body, observed = p.readName(model.TransactionID(r.Transaction), part), n.Body, &n.Observed
	}
	if *observed {
		return nil
	}
	data, _, err := readSlotBlob(ctx, p.targets, newLayout(p.scope).location(name))
	if err != nil {
		return err
	}
	if !bytes.Equal(data, body) {
		return corrupt(ctx, "immutable read record differs from enrollment")
	}
	*observed = true
	return p.saveRoot(ctx, tag, root)
}
