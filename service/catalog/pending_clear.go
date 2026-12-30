package catalog

import (
	"bytes"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// clearState classifies one target registry observation of an enrolled, unobserved clear. Its values are
// observations, not phases that a caller may record or advance, and none of them is a permit.
type clearState uint8

const (
	// clearUnknown is the zero value. [scopeCells.observePendingClear] never returns it with a nil error.
	clearUnknown clearState = iota
	// clearUnconfirmed reports the registry holding exactly the latest ticket bytes at exactly the version that the
	// clear is conditioned on. The clear's send is still unconfirmed: it may never have been made, may be in flight or
	// may still land, so this shows neither that the send is absent nor that its sender is dead, and the reservation
	// stays installed for as long as that send can arrive.
	clearUnconfirmed
	// clearApplied reports the registry holding exactly the deterministic cleared bytes at a strong version other than
	// the clear's If-Match and every earlier version that the reservation's history names. That is the clear's desired
	// state. It does not attribute the write to the enrolled send or to any sender, and it is not the observed
	// confirmation that recovery records.
	clearApplied
)

// pendingClear is one bracketed, read-only classification of the target registry of an installed first DrainMember
// reservation whose holder recorded ADMISSION_FAILED and whose first clear is enrolled but not observed. It is the
// input to DESIGN.md's proposed first-writer handoff gate, step 3, for an already-enrolled clear only. The value is
// caller-owned and stale on return. It is not a capability, a lease, a clearance, a confirmation or evidence of
// authority: it holds none of the enrollment's leases, operation IDs or bytes, and nothing in it entitles any caller
// to send, resend, confirm, record or refund the clear or to enroll another.
type pendingClear struct {
	// tx is the old first attempt's transaction.
	tx model.TransactionID
	// ticket is the installed reservation's ticket ID. It identifies the reservation; it authorizes nothing.
	ticket string
	// root is the provider root version that both bracketing reads returned.
	root blob.ETag
	// status is the version at which the target status held exactly the observed terminal bytes.
	status blob.ETag
	// registry is the version at which the target registry held the bytes that state classifies: the clear's own
	// If-Match for clearUnconfirmed, or another version for clearApplied.
	registry blob.ETag
	// state is the classification, never clearUnknown.
	state clearState
}

// observePendingClear reads, once and without writing, whether tx is the bounded first handoff case with an enrolled,
// unobserved clear, and classifies the target registry against that clear. It requires a canonically bound pool. It
// loads and validates the whole provider root, refuses any enrollment in it other than this reservation's clear whose
// target might still change, reads and rechecks tx's settled cell, reads the target status and registry once each,
// then rereads the provider root and requires the same strong ETag. Its I/O is at most two root reads, one cell read
// and two target reads, each bounded by the provider record limit, and one pass over the validated root.
//
// It classifies exactly two registry observations. The latest observed ticket bytes at exactly the clear's If-Match
// are clearUnconfirmed. The exact bytes that clearedRegistry derives from that ticket, at a version that neither the
// clear nor the reservation's installation or renewals names, are clearApplied. Both compare exact bytes: a
// semantically equal record with other bytes, such as the same fields in another wire order, is neither. Neither
// result is the clear's observation, and this function records nothing.
//
// Refusals, in the order its stages apply them; the first returns, after only the reads that precede it:
//  1. The context's own error, then an invalid argument for a pool that is not canonically bound, before any read.
//  2. The provider root loader's refusals, including a failed read's own error and corrupt metadata for a malformed
//     or inconsistent root, including a clear that contradicts its own ticket's history.
//  3. A PreconditionFailed conflict for an absent allocation, an absent first attempt or a first attempt without a
//     terminal status, and a permanent UnsupportedOperation for a terminal attempt without an installed reservation
//     or with a read admission.
//  4. A PreconditionFailed conflict for a reservation without an enrolled clear: that is
//     [scopeCells.observePredecessor]'s case, and the holder may still enroll a clear. A permanent UnsupportedOperation
//     for an already observed clear, which is a recorded clearance rather than a pending one.
//  5. A retryable TemporaryUnavailable for any outstanding enrollment in the pool that
//     [scopeCells.observePredecessor] refuses, except this reservation's own clear.
//  6. The cell loader's refusals, including a failed read's own error, then checkAllocation's corrupt metadata,
//     which includes checkClear's refusal of the clear's evidence.
//  7. A permanent UnsupportedOperation for an identity other than a publication DrainMember, a terminal status other
//     than the first attempt's ADMISSION_FAILED, an installed registry with any registration or an exhausted
//     registry revision.
//  8. The target status read's own error, or corrupt metadata for a body that fails its reference checks or a
//     missing or invalid strong ETag; then a PreconditionFailed conflict for bytes other than the observed terminal
//     status, or for those bytes at a version that the first attempt's status writes replaced.
//  9. The target registry read's own error, or corrupt metadata as for the status read.
//  10. The second root read's own error, including corrupt metadata for a failed body or ETag check, or a retryable
//     TemporaryUnavailable for a version other than the first read's, even with identical bytes.
//  11. A PreconditionFailed conflict for every registry observation that does not classify: the latest ticket at any
//     version but the clear's If-Match, including identical bytes at a newer version; the cleared bytes at the
//     clear's If-Match or at a version that the installation or a renewal was conditioned on; and any other bytes.
//
// Precedence: a refusal at steps 1 through 9 returns at once, without the second root read, so a provider root
// replaced concurrently never takes precedence over it, and no failed read is replaced by another refusal. A
// registry read that succeeds but does not classify finishes the bracket first: a replaced root, or the reread's own
// failure, is returned instead of the mismatch, which is returned only when both root reads returned one version.
// That order is this function's own: [scopeCells.observePredecessor] refuses its registry mismatch before its second
// root read.
//
// Origin: steps 1 through 3, 5 through 8 and 10 are the shared stages [scopeCells.loadHandoff],
// [scopeCells.checkHandoffCell], [scopeCells.checkHandoffStatus] and [scopeCells.recheckHandoffRoot], which
// [scopeCells.observePredecessor] also uses, and step 9 uses the same registry reader. Recovery also checks each
// clear against its ticket history when loading the pool, and excludes installation and renewal predecessors when
// confirming a pending clear. The two-state classification remains this observer's own.
//
// What the caller must establish: the cut is not atomic. The root bracket shows only that no pool enrollment changed
// between its reads; the cell, status and registry reads are separate requests. The enrolled clear's send is not a new
// enrollment, so it can land between the registry read and the second root read, or after both, without changing the
// root: a clearUnconfirmed result may be stale on return. Under exclusive scope binding the refusal of every other
// outstanding enrollment leaves that send the only counted send of this pool that can land on either target during
// the bracket; that binding, its prerequisites and the caller's own admission, lane and paired section are those
// that [scopeCells.observePredecessor] names, which this function can neither observe nor establish, and without
// them nothing here excludes a concurrent writer. A deadline passing, a missing incarnation or a local receipt shows
// none of these facts, and this function consults no clock, lease or receipt. It scans no other cell or target for
// the clear's operation ID, so it cannot tell who made the write that clearApplied observes.
func (p scopeCells) observePendingClear(ctx context.Context, tx model.TransactionID) (pendingClear, error) {
	var zero pendingClear
	h, err := p.loadHandoff(ctx, tx)
	if err != nil {
		return zero, err
	}
	f := h.alloc.FirstAttempt
	r := f.Reservation
	switch {
	case r.Clear == nil:
		return zero, errors.E(ctx, errors.CatConflict, errors.TypePreconditionFailed, errors.New("no clear is enrolled for this reservation"))
	case r.Clear.Observed:
		return zero, unsupported(ctx, "the enrolled clear is already observed")
	}
	c, err := p.checkHandoffCell(ctx, tx, h)
	if err != nil {
		return zero, err
	}
	status, err := p.checkHandoffStatus(ctx, tx, f)
	if err != nil {
		return zero, err
	}
	data, registry, err := readSlotBlob(ctx, p.targets, newLayout(p.scope).location(lifetimesName))
	if err != nil {
		return zero, err
	}
	// A mismatch waits for the bracket, so that a root replaced meanwhile, or the reread's own failure, wins over it.
	if err := p.recheckHandoffRoot(ctx, h.tag); err != nil {
		return zero, err
	}
	state, mismatch := classifyClear(ctx, r, c, data, registry)
	if mismatch != nil {
		return zero, mismatch
	}
	return pendingClear{tx: tx, ticket: c.ticket, root: h.tag, status: status, registry: registry, state: state}, nil
}

// classifyClear classifies the target registry bytes data, read at version tag, against r's enrolled clear, whose
// latest ticket and its deterministic removal c holds. The latest ticket at exactly the clear's If-Match is
// clearUnconfirmed; the removal at a version that neither the clear nor r's installation or renewals names is
// clearApplied. Every other pair is a PreconditionFailed conflict, which [scopeCells.observePendingClear] returns only
// after its root bracket holds. It performs no I/O.
func classifyClear(ctx context.Context, r *dispatch.RegistryReservation, c handoffTicket, data []byte, tag blob.ETag) (clearState, error) {
	v := string(tag)
	switch {
	case v == r.Clear.IfMatch && bytes.Equal(data, c.installed):
		return clearUnconfirmed, nil
	case v != r.Clear.IfMatch && !ticketReplacedVersion(r, tag) && bytes.Equal(data, c.cleared):
		return clearApplied, nil
	}
	return clearUnknown, errors.E(ctx, errors.CatConflict, errors.TypePreconditionFailed, errors.New("target registry is neither the clear's predecessor nor its result"))
}
