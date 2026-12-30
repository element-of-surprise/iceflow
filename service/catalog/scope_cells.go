package catalog

import (
	"bytes"
	"crypto/sha256"
	"slices"
	"strings"
	"uuid"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/proto"
)

// scopeCells partitions one pre-funded provider pool among transaction identities. The caller owns both stores
// and supplies the sole permanent root for the scope. A canonical pool derives its reserved provider namespace
// beneath the scope but outside the counted catalog prefixes; legacy fixtures can supply a separate store.
// Root and cells must never be deleted or reset. The pool is not a retained-byte observation of the catalog.
type scopeCells struct {
	cells, targets blob.Store
	root           string
	scope          Scope
	capacity       int64
	bound          bool // Canonical-layout pools only; not proof of exclusive storage credentials.
	// clients is a canonical pool's trusted backend client factory, the sole source of its attachments' clients.
	clients func() blob.Store
}

// maxCellAllocations bounds decoded allocations independently of the provider record's byte limit.
const maxCellAllocations = 4096

// poolEntries counts permanent records across the pool's bounded inventories.
func poolEntries(r *dispatch.ScopeCells) int {
	return len(r.Allocations) + len(r.CursorRoots) + len(r.Cursors)
}

// load reads and checks the entire pool before accepting even an existing allocation. Subtraction avoids overflow
// when the configured ceiling is near MaxInt64. This read verifies provider funding, not catalog usage. Each attempt
// manifest must be the only one bound to its allocation's first attempt.
func (p scopeCells) load(ctx context.Context) (*dispatch.ScopeCells, blob.ETag, int64, error) {
	root, tag, room, err := p.loadRoom(ctx)
	return root, tag, room.free, err
}

// poolRoom holds the retained-byte and pending operation and byte balances of one validated v1 root.
// The pending values count full request envelopes, not net growth. None is a grant or a target observation.
type poolRoom struct {
	free       int64
	operations uint32
	bytes      int64
}

// loadRoom returns a root, its strong version and all three balances from the same validation pass.
// Any failed read or validation discards the root, version and all balances.
func (p scopeCells) loadRoom(ctx context.Context) (*dispatch.ScopeCells, blob.ETag, poolRoom, error) {
	if err := p.scope.Validate(); err != nil {
		return nil, "", poolRoom{}, errors.ErrInvalidArgument(ctx, err)
	}
	if p.capacity <= 0 || p.root == "" || p.cells == nil || p.targets == nil {
		return nil, "", poolRoom{}, errors.ErrInvalidArgument(ctx, errors.New("pool requires clients, a provider root and positive capacity"))
	}
	data, tag, err := readSlotBlob(ctx, p.cells, p.root)
	if err != nil {
		return nil, "", poolRoom{}, err
	}
	var root dispatch.ScopeCells
	if err := checkProviderWire(ctx, data, root.ProtoReflect().Descriptor()); err != nil {
		return nil, "", poolRoom{}, err
	}
	if err := proto.Unmarshal(data, &root); err != nil {
		return nil, "", poolRoom{}, corrupt(ctx, "invalid scope allocation record: %v", err)
	}
	if root.FormatVersion != 1 || root.Account != p.scope.Account || root.Container != p.scope.Container ||
		root.Prefix != p.scope.Prefix || root.Capacity != p.capacity || p.capacity <= 0 ||
		poolEntries(&root) > maxCellAllocations || len(root.ProtoReflect().GetUnknown()) != 0 {
		return nil, "", poolRoom{}, corrupt(ctx, "scope allocation record does not match its configured pool")
	}
	if (root.PendingOperations == nil) != (root.PendingBytes == nil) || (root.PendingOperations != nil &&
		(root.GetPendingOperations() == 0 || root.GetPendingOperations() > maxCellAllocations ||
			root.GetPendingBytes() <= 0 || root.GetPendingBytes() > p.capacity)) {
		return nil, "", poolRoom{}, corrupt(ctx, "invalid pending identity dispatch limits")
	}
	ops, pending := pendingLimits(&root)
	free, prev := p.capacity, ""
	for _, a := range root.Allocations {
		tx := a.GetTransaction()
		if len(tx) != 64 || tx <= prev || a.Capacity <= 0 || a.Capacity > p.capacity || a.FinalCharge < 0 ||
			a.FinalCharge > a.Capacity || len(a.ProtoReflect().GetUnknown()) != 0 {
			return nil, "", poolRoom{}, corrupt(ctx, "invalid or overfunded cell allocation")
		}
		if _, err := digestOf(ctx, tx); err != nil {
			return nil, "", poolRoom{}, err
		}
		charge := a.FinalCharge
		if charge == 0 {
			charge = a.Capacity
			if ops == 0 || charge > pending {
				return nil, "", poolRoom{}, corrupt(ctx, "pending allocation envelopes exceed provisioned limits")
			}
			ops--
			pending -= charge
		}
		if charge > free {
			return nil, "", poolRoom{}, corrupt(ctx, "scope allocations exceed funding")
		}
		free, prev = free-charge, tx
		if f := a.FirstAttempt; f != nil {
			n := int64(len(f.Body))
			sum := sha256.Sum256(f.Body)
			if a.FinalCharge <= 0 || !canonicalUUID(f.OperationId) || !blob.ETag(f.IfMatch).Valid() || f.PriorSize <= 0 || f.PriorSize >= n ||
				f.PriorSize >= a.FinalCharge || len(f.PriorSha256) != sha256.Size || !bytes.Equal(sum[:], f.Sha256) {
				return nil, "", poolRoom{}, corrupt(ctx, "invalid first attempt enrollment")
			}
			cost := n - f.PriorSize + attemptBudget
			if f.Terminal != nil && !validFailure(f) {
				return nil, "", poolRoom{}, corrupt(ctx, "invalid admission failure enrollment")
			}
			if f.Terminal.GetObserved() {
				cost = int64(len(f.Terminal.Body)) - f.PriorSize
			} else if ops == 0 || n+attemptBudget > pending {
				return nil, "", poolRoom{}, corrupt(ctx, "first attempt exceeds pool envelopes")
			} else {
				ops--
				pending -= n + attemptBudget
			}
			if cost > free {
				return nil, "", poolRoom{}, corrupt(ctx, "first attempt exceeds retained capacity")
			}
			free -= cost
			if r := f.Reservation; r != nil {
				if !validReservation(f) {
					return nil, "", poolRoom{}, corrupt(ctx, "invalid registry reservation")
				}
				if err := checkRenewalLineage(ctx, f); err != nil {
					return nil, "", poolRoom{}, err
				}
				n := int64(len(r.Body))
				cost := n - int64(len(r.PriorBody))
				if end := r.Clear; end != nil {
					if err := checkClearHistory(ctx, r); err != nil {
						return nil, "", poolRoom{}, err
					}
					if !f.Terminal.GetObserved() || !r.Observed || end.Size <= 0 || end.Size >= n ||
						confirmedSize(end, &dispatch.RegistryClear{Observed: true}) > clearLimit {
						return nil, "", poolRoom{}, corrupt(ctx, "invalid registry clear size or phase")
					}
					if end.Observed {
						cost = max(0, end.Size-int64(len(r.PriorBody)))
					}
				}
				if cost > free {
					return nil, "", poolRoom{}, corrupt(ctx, "registry reservation exceeds retained capacity")
				}
				free -= cost
				if !r.Clear.GetObserved() {
					if ops == 0 || n > pending {
						return nil, "", poolRoom{}, corrupt(ctx, "registry reservation exceeds pending limits")
					}
					ops--
					pending -= n
				}
			}
		}
	}
	var last []byte
	bound := make([]bool, len(root.Allocations))
	for _, r := range root.CursorRoots {
		intent, err := p.checkCursorRoots(ctx, r)
		if err != nil {
			return nil, "", poolRoom{}, err
		}
		i, res, err := manifestAllocation(ctx, &root, r)
		if err != nil {
			return nil, "", poolRoom{}, err
		}
		if res != nil && intent != nil && !issuedBy(res, intent) {
			return nil, "", poolRoom{}, corrupt(ctx, "control writer intent was not issued by its original reservation")
		}
		if i >= 0 {
			if bound[i] {
				return nil, "", poolRoom{}, corrupt(ctx, "first attempt has more than one roots manifest")
			}
			bound[i] = true
		}
		n := int64(len(r.Body))
		if bytes.Compare(last, r.Sha256) >= 0 || n > free {
			return nil, "", poolRoom{}, corrupt(ctx, "invalid or overfunded cursor root inventory")
		}
		last = r.Sha256
		free -= n
		for _, intent := range readCreates(r) {
			if intent == nil {
				continue
			}
			size := int64(len(intent.Body))
			if size > free || (!intent.Observed && (ops == 0 || size > pending)) {
				return nil, "", poolRoom{}, corrupt(ctx, "read intent exceeds funding")
			}
			free -= size
			if !intent.Observed {
				ops--
				pending -= size
			}
		}
		if !r.Observed {
			if ops == 0 || n > pending {
				return nil, "", poolRoom{}, corrupt(ctx, "cursor root exceeds pending limits")
			}
			ops--
			pending -= n
		}
	}
	lastID := ""
	for _, r := range root.Cursors {
		if err := p.checkCursorLease(ctx, &root, r); err != nil {
			return nil, "", poolRoom{}, err
		}
		n := max(int64(len(r.Body)), cursorReleaseLimit)
		c := cursorCharge(r)
		cost := c.retained + c.pending + c.reserved
		if r.RegistrationId <= lastID || cost > free || (!r.Release.GetObserved() && (ops == 0 || n > pending)) {
			return nil, "", poolRoom{}, corrupt(ctx, "invalid cursor inventory or funding")
		}
		lastID = r.RegistrationId
		free -= cost
		if !r.Release.GetObserved() {
			ops--
			pending -= n
		}
	}
	for _, a := range root.Allocations {
		if f := a.FirstAttempt; f.GetReadAdmission() != nil {
			if err := checkReadAdmission(ctx, f, &root, model.TransactionID(a.Transaction)); err != nil {
				return nil, "", poolRoom{}, codecError(ctx, errors.CatStorage, errors.TypeCorruptMetadata, err)
			}
		}
	}
	return &root, tag, poolRoom{free: free, operations: ops, bytes: pending}, nil
}

// pendingLimits returns the policy encoded in a validated root. Older roots have the same implicit bounds
// imposed by their retained-byte capacity and maximum permanent allocation count.
func pendingLimits(r *dispatch.ScopeCells) (uint32, int64) {
	if r.PendingOperations == nil {
		return maxCellAllocations, r.Capacity
	}
	return r.GetPendingOperations(), r.GetPendingBytes()
}

// reserve assigns n bytes to tx at most once. It returns the existing final charge or zero for an unsettled grant,
// only after an acknowledged CAS or fresh read of identical funding. CAS failures are returned without retry.
func (p scopeCells) reserve(ctx context.Context, tx model.TransactionID, n int64) (int64, error) {
	if n <= 0 || len(tx) != 64 {
		return 0, errors.ErrInvalidArgument(ctx, errors.New("invalid cell allocation size or transaction"))
	}
	if _, err := digestOf(ctx, string(tx)); err != nil {
		return 0, errors.ErrInvalidArgument(ctx, errors.New("invalid cell transaction digest"))
	}
	root, tag, room, err := p.loadRoom(ctx)
	if err != nil {
		return 0, err
	}
	i, found := allocationIndex(root, tx)
	if found {
		if root.Allocations[i].Capacity != n {
			return 0, errors.E(ctx, errors.CatConflict, errors.TypePreconditionFailed, errors.New("cell already has another allocation"))
		}
		return root.Allocations[i].FinalCharge, nil
	}
	if n > room.free || poolEntries(root) == maxCellAllocations {
		return 0, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.New("scope cell pool exhausted"))
	}
	if room.operations == 0 || n > room.bytes {
		return 0, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.New("pending identity dispatch envelopes exhausted"))
	}
	if err := p.checkGrant(ctx, tag, n, p.bound); err != nil {
		return 0, err
	}
	root.Allocations = slices.Insert(root.Allocations, i, &dispatch.CellAllocation{Transaction: string(tx), Capacity: n})
	return 0, p.saveRoot(ctx, tag, root)
}

// checkGrowth requires an idle cut before admission of non-identity work. Creating a first attempt or a cursor
// during the identity-only exception would make subsequent recovery ineligible for that exception.
func (p scopeCells) checkGrowth(ctx context.Context, tag blob.ETag, n int64) error {
	return p.checkGrant(ctx, tag, n, false)
}

// checkGrant accounts for listed bytes and the largest still-possible growth of existing grants. Only reserve
// may admit a new identity grant against up to two pending identities. Listing never settles them. A changed allocation
// root refuses the caller's CAS. A shortfall is temporary only if observing the listed pending bytes would cover
// it; otherwise the grant exceeds capacity even without double counting. This assumes no outside counted mutations.
func (p scopeCells) checkGrant(ctx context.Context, tag blob.ETag, n int64, allowIdentity bool) error {
	cut, inv, err := p.inventoryCut(ctx, allowIdentity)
	if err != nil {
		return err
	}
	return p.grantRoom(ctx, tag, n, cut, inv)
}

// grantRoom checks counted capacity for n bytes against the inventory and cut of one completed listing.
// A caller that measured growth against a different root cannot use the result.
func (p scopeCells) grantRoom(ctx context.Context, tag blob.ETag, n int64, cut poolCut, inv controlInventory) error {
	if cut.root != tag {
		return unavailable(ctx, "pool changed before identity growth admission")
	}
	if inv.bytes < cut.sum.retained {
		return corrupt(ctx, "listed catalog bytes below observed cell charges")
	}
	room := p.capacity - inv.bytes
	for _, cost := range [...]int64{cut.sum.held, cut.sum.reserved, n} {
		if cost > room {
			return errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.New("counted catalog and existing grants leave insufficient capacity"))
		}
		room -= cost
	}
	if cut.sum.pending > room {
		if cut.sum.pending-inv.listedPending <= room {
			return unavailable(ctx, "listed identity is still charged pending observation")
		}
		return errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.New("pending identity leaves insufficient capacity"))
	}
	return nil
}

// allocationIndex searches the validated, transaction-ordered allocation list.
func allocationIndex(root *dispatch.ScopeCells, tx model.TransactionID) (int, bool) {
	return slices.BinarySearchFunc(root.Allocations, string(tx), func(a *dispatch.CellAllocation, tx string) int {
		return strings.Compare(a.Transaction, tx)
	})
}

// slot binds a transaction to its only allowed cell location below this provider root.
func (p scopeCells) slot(tx model.TransactionID) identitySlot {
	return identitySlot{cells: p.cells, targets: p.targets, cell: p.root + ".cells/" + string(tx) + ".pb", scope: p.scope, tx: tx, pool: &p}
}

// sendStage distinguishes the sender's own enrollment from every other ID in this scope.
type sendStage uint8

const (
	cellSend sendStage = iota
	firstSend
	failureSend
	registrySend
	clearSend
	rootsSend
	cursorSend
	cursorReleaseSend
	cursorRenewSend
	ticketRenewSend
	readIntentSend
	readAdmissionSend
	readUploadSend
	readResultSend
	// unusedSend checks a transaction's prospective ID before enrollment, allowing no existing owner.
	unusedSend
	// unusedCursorSend checks a cursor's prospective ID without requiring a transaction or exempting an owner.
	unusedCursorSend
)

// duplicateSendID refuses a physical request reusing another enrollment's ID.
func duplicateSendID(ctx context.Context) error {
	return errors.E(ctx, errors.CatRequest, errors.TypeIdempotencyMismatch, errors.Join(errors.New("operation ID belongs to another enrollment"), errors.ErrPermanent))
}

// checkSendID refuses a pooled send if another enrollment has its ID. Each candidate performs this scan
// after its own acknowledged enrollment, and enrollments and allocations never disappear. Thus the later
// enrollment must see a conflicting cell even without a snapshot. Same-stage cursor records are distinguished by
// their preflight on the root version used for enrollment, not by this post-acknowledgement stage check. Independent
// single-cell fixtures have only their cell's own two-ID check. A refusal does not undo an enrollment.
func (s identitySlot) checkSendID(ctx context.Context, id uuid.UUID, stage sendStage) error {
	if s.pool == nil {
		return nil
	}
	p := s.pool
	root, _, _, err := p.load(ctx)
	if err != nil {
		return err
	}
	return s.scanSendID(ctx, root, id, stage)
}

// scanSendID checks the supplied validated root and its cells for another use of id. A check before enrollment
// does not replace the scan after acknowledgement: a different cell can enroll concurrently.
func (s identitySlot) scanSendID(ctx context.Context, root *dispatch.ScopeCells, id uuid.UUID, stage sendStage) error {
	op := id.String()
	return s.scanRootIDs(ctx, root, op, stage, func(a *dispatch.CellAllocation) error {
		tx := model.TransactionID(a.Transaction)
		if tx == s.tx && stage == cellSend {
			return nil
		}
		r, _, err := s.pool.slot(tx).load(ctx)
		if blob.MissingObject(err) && a.FinalCharge == 0 {
			return nil
		}
		if err != nil {
			return err
		}
		if err := checkAllocation(ctx, a, r); err != nil {
			return err
		}
		if cellUsesID(r, op) {
			return duplicateSendID(ctx)
		}
		return nil
	})
}

// cellUsesID reports whether the validated cell retains the given nonempty physical operation ID.
func cellUsesID(r *dispatch.IdentitySlot, op string) bool {
	return r.Create.GetOperationId() == op || r.Status.GetOperationId() == op
}

// cellIDCheck checks one allocation's cell for a conflicting physical operation.
type cellIDCheck func(*dispatch.CellAllocation) error

// scanRootIDs checks IDs in the validated root, exempting an enrollment only as allowed by stage. It calls
// cell after each allocation's own checks; nil leaves the cell checks to the caller's separate inventory cut.
func (s identitySlot) scanRootIDs(ctx context.Context, root *dispatch.ScopeCells, op string, stage sendStage, cell cellIDCheck) error {
	if _, ok := allocationIndex(root, s.tx); !ok && stage != rootsSend && stage != cursorSend && stage != cursorReleaseSend && stage != cursorRenewSend && stage != unusedCursorSend {
		return corrupt(ctx, "enrolled cell missing from pool")
	}
	for _, r := range root.Cursors {
		for _, n := range r.Renewals {
			if n.OperationId == op && stage != cursorRenewSend {
				return duplicateSendID(ctx)
			}
		}
		if (r.OperationId == op && stage != cursorSend) || (r.Release.GetOperationId() == op && stage != cursorReleaseSend) {
			return duplicateSendID(ctx)
		}
	}
	for _, r := range root.CursorRoots {
		if (r.Upload.GetOperationId() == op && !(stage == readUploadSend && r.Transaction == string(s.tx))) ||
			(r.Result.GetOperationId() == op && !(stage == readResultSend && r.Transaction == string(s.tx))) {
			return duplicateSendID(ctx)
		}
		if r.GetIntent().GetOperationId() == op && stage != readIntentSend {
			return duplicateSendID(ctx)
		}
		if r.OperationId == op && stage != rootsSend {
			return duplicateSendID(ctx)
		}
	}
	for _, a := range root.Allocations {
		tx := model.TransactionID(a.Transaction)
		for _, n := range a.FirstAttempt.GetReservation().GetRenewals() {
			if n.OperationId == op && stage != ticketRenewSend {
				return duplicateSendID(ctx)
			}
		}
		if (!(stage == firstSend && tx == s.tx) && a.FirstAttempt.GetOperationId() == op) ||
			(!(stage == readAdmissionSend && tx == s.tx) && a.FirstAttempt.GetReadAdmission().GetOperationId() == op) ||
			(!(stage == failureSend && tx == s.tx) && a.FirstAttempt.GetTerminal().GetOperationId() == op) ||
			(!(stage == registrySend && tx == s.tx) && a.FirstAttempt.GetReservation().GetOperationId() == op) ||
			(!(stage == clearSend && tx == s.tx) && a.FirstAttempt.GetReservation().GetClear().GetOperationId() == op) {
			return duplicateSendID(ctx)
		}
		if cell != nil {
			if err := cell(a); err != nil {
				return err
			}
		}
	}
	return ctx.Err()
}

// finalCharge returns the permanent balance of a fully observed single-use cell, or zero while it can still change.
// It requires a verified cell. The original allocation bounds the sum of both body lengths.
func finalCharge(r *dispatch.IdentitySlot) int64 {
	if !r.StatusObserved {
		return 0
	}
	return int64(len(r.Create.Body)) + int64(len(r.Status.Body))
}

// existing reads the original grant and verifies the cell without allocating, resizing, or provisioning anything.
func (p scopeCells) existing(ctx context.Context, s identitySlot) (*dispatch.IdentitySlot, error) {
	root, _, _, err := p.load(ctx)
	if err != nil {
		return nil, err
	}
	i, ok := allocationIndex(root, s.tx)
	if !ok {
		return nil, errors.E(ctx, errors.CatConflict, errors.TypePreconditionFailed, errors.New("cell has no allocation"))
	}
	r, _, err := s.load(ctx)
	if err != nil {
		return nil, err
	}
	a := root.Allocations[i]
	if err := checkAllocation(ctx, a, r); err != nil {
		return nil, err
	}
	return r, nil
}

// settle reads the allocation and its cell and makes at most one root CAS to replace the full grant with the
// permanent initial-record charge. No target I/O or cell writes occur. A lost CAS reply is not a refund event.
func (p scopeCells) settle(ctx context.Context, tx model.TransactionID) error {
	root, tag, _, err := p.load(ctx)
	if err != nil {
		return err
	}
	i, ok := allocationIndex(root, tx)
	if !ok {
		return errors.E(ctx, errors.CatConflict, errors.TypePreconditionFailed, errors.New("cell has no allocation"))
	}
	a := root.Allocations[i]
	r, _, err := p.slot(tx).load(ctx)
	if err != nil {
		return err
	}
	final := finalCharge(r)
	if a.Capacity != r.Capacity || (a.FinalCharge != 0 && a.FinalCharge != final) {
		return corrupt(ctx, "pool allocation and verified cell disagree")
	}
	if final == 0 {
		return errors.E(ctx, errors.CatConflict, errors.TypePreconditionFailed, errors.New("cell initialization not settled"))
	}
	if a.FinalCharge == final {
		return nil
	}
	a.FinalCharge = final
	return p.saveRoot(ctx, tag, root)
}

// recover examines the identity pool named by one root read. Before any settlement it compares that root's
// attempt manifests and intents with their separately loaded settled cells. For each recorded allocation it can finish missing
// cell provisioning and reconcile already enrolled creates from exact target reads. It never initiates or replays
// a catalog create. After opening a missing cell it reads the cell again: a peer may already have provisioned it
// and enrolled work. A canonical pool may leave up to two absent immutable identities funded after a fresh growthCut;
// other unresolved targets and corrupt records stop recovery. Earlier successful transitions remain durable.
// Enrollments added to the root after the starting read require another pass, even for an existing allocation.
// Success is not a publication permit.
func (p scopeCells) recover(ctx context.Context) error {
	root, _, _, err := p.load(ctx)
	if err != nil {
		return err
	}
	if err := p.checkManifestIdentities(ctx, root); err != nil {
		return err
	}
	absent := false
	for _, r := range root.Cursors {
		_, _, observed := cursorTarget(r)
		if !*observed {
			if err := p.observeCursor(ctx, r.RegistrationId); err != nil {
				return err
			}
		}
	}
	for _, r := range root.CursorRoots {
		if !r.Observed {
			if err := p.observeCursorRoots(ctx, r.Sha256); err != nil {
				return err
			}
		}
		for _, part := range [...]readPart{readIntent, readUpload, readResult} {
			if n := part.create(r); n != nil && !n.Observed {
				if err := p.observeReadCreate(ctx, r.Sha256, part); err != nil {
					return err
				}
			}
		}
	}
	for _, a := range root.Allocations {
		if err := ctx.Err(); err != nil {
			return err
		}
		tx := model.TransactionID(a.Transaction)
		s := p.slot(tx)
		r, _, err := s.load(ctx)
		if blob.MissingObject(err) {
			// Check funding afresh through open before provisioning; the initial scan isn't a permit.
			if _, err := p.open(ctx, tx, a.Capacity); err != nil {
				return err
			}
			r, _, err = s.load(ctx)
		}
		if err != nil {
			return err
		}
		if err := checkAllocation(ctx, a, r); err != nil {
			return err
		}
		switch {
		case a.FirstAttempt != nil:
			regPending := false
			if r := a.FirstAttempt.Reservation; r != nil {
				_, _, observed := ticketTarget(r)
				regPending = !*observed
			}
			if !a.FirstAttempt.Observed || (a.FirstAttempt.Terminal != nil && !a.FirstAttempt.Terminal.Observed) ||
				(a.FirstAttempt.ReadAdmission != nil && !a.FirstAttempt.ReadAdmission.Observed) ||
				regPending ||
				(a.FirstAttempt.GetReservation().GetClear() != nil && !a.FirstAttempt.Reservation.Clear.Observed) {
				if err := p.reconcileFirst(ctx, tx); err != nil {
					return err
				}
			}
		case r.StatusObserved:
			if a.FinalCharge == 0 {
				if err := p.settle(ctx, tx); err != nil {
					return err
				}
			}
		case r.Status != nil:
			if err := s.reconcile(ctx); err != nil {
				return err
			}
			if err := p.settle(ctx, tx); err != nil {
				return err
			}
		case r.Create != nil && !r.Observed:
			missing, err := s.observeEnrolled(ctx, p.bound)
			if err != nil {
				return err
			}
			absent = absent || missing
		}
	}
	if absent {
		// Do not publish readiness from the earlier per-target GET. Recollect the full provider state.
		_, _, err := p.growthCut(ctx)
		return err
	}
	return nil
}

// open reserves capacity before opening or conditionally creating tx's permanent cell. After any failed write the
// allocation stays charged; a later caller reads both records afresh. Only an explicit NotFound permits a cell
// create, and no provider write sends anything to the catalog. An existing cell must match its funding exactly.
func (p scopeCells) open(ctx context.Context, tx model.TransactionID, n int64) (identitySlot, error) {
	final, err := p.reserve(ctx, tx, n)
	if err != nil {
		return identitySlot{}, err
	}
	s := p.slot(tx)
	r, _, err := s.load(ctx)
	switch {
	case err == nil:
		if r.Capacity != n || (final != 0 && finalCharge(r) != final) {
			return identitySlot{}, corrupt(ctx, "identity cell does not match its allocation")
		}
	case blob.MissingObject(err) && final == 0:
		r = &dispatch.IdentitySlot{FormatVersion: 1, Account: p.scope.Account, Destination: newLayout(p.scope).location(identityName(tx)), Capacity: n}
		if err := writeProviderRecord(ctx, p.cells, s.cell, "", r); err != nil {
			return identitySlot{}, err
		}
	default:
		return identitySlot{}, err
	}
	return s, nil
}

// saveRoot leaves encoding room for every already-enrolled observation and settlement, including growth of
// nested length prefixes. Projected bytes are only a size; no future field is staged in the actual root.
func (p scopeCells) saveRoot(ctx context.Context, tag blob.ETag, root *dispatch.ScopeCells) error {
	if completionSize(root) > slotLimit {
		return errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.New("pool record leaves insufficient encoding room for completion"))
	}
	return writeProviderRecord(ctx, p.cells, p.root, tag, root)
}

// writeProviderRecord makes one bounded physical provider write: create-only with no tag, otherwise replace that tag.
// Only a dispatched write acknowledged with a distinct strong version can authorize its caller's next step.
// A malformed acknowledgement is indeterminate; this function neither reads back nor resends the enrollment.
// An already-ended context takes precedence over the size check. Cancellation observed after preparing the
// request also prevents Put. After Put begins, neither success nor ambiguity is overridden by cancellation.
func writeProviderRecord(ctx context.Context, store blob.Store, loc string, tag blob.ETag, m proto.Message) error {
	if err := ctx.Err(); err != nil {
		return contextError(ctx, err)
	}
	if proto.Size(m) > slotLimit {
		return errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.New("provider record exceeds byte limit"))
	}
	data, err := proto.Marshal(m)
	if err != nil {
		return err
	}
	args := blob.PutArgs{Location: loc, IfMatch: tag, IfNoneMatch: tag == "", Body: &bodyReader{data: data},
		Size: int64(len(data)), SHA256: sha256.Sum256(data)}
	if err := ctx.Err(); err != nil {
		return contextError(ctx, err)
	}
	result, err := store.Put(ctx, args)
	return writeOutcome(ctx, result, tag, err)
}
