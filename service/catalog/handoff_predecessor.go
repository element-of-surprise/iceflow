package catalog

import (
	"bytes"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// handoffPredecessor is one bracketed, read-only observation of an installed first DrainMember reservation whose
// holder recorded ADMISSION_FAILED and which no clear has been enrolled against. It is the input to DESIGN.md's
// proposed first-writer handoff gate, step 2, for the no-clear case only. The value is caller-owned and stale on
// return. It is not a capability, a lease, a clearance or evidence of authority: it holds none of the old holder's
// leases or operation IDs, and nothing in it entitles any caller to remove the reservation.
type handoffPredecessor struct {
	// tx is the old first attempt's transaction.
	tx model.TransactionID
	// ticket is the installed reservation's ticket ID. It identifies the reservation; it authorizes nothing.
	ticket string
	// root is the provider root version that both bracketing reads returned. A later clear enrollment must condition
	// its own root CAS on exactly this version, so that any enrollment since, including the old holder's own clear,
	// refuses it.
	root blob.ETag
	// status is the version at which the target status held exactly the observed terminal bytes.
	status blob.ETag
	// registry is the version at which the target registry held exactly the latest observed installation or renewal
	// body. Equal bytes at an ETag not replaced by this ticket's installation or renewals show only the current bytes and the
	// version a future conditional replacement can be conditioned on. They do not show that the registry never changed
	// or that this version is the old holder's write: an identical rewrite, or a clear followed by an identical
	// reinstallation, would leave the same bytes at another ETag.
	registry blob.ETag
	// cleared is the exact removal that clearedRegistry derives from those bytes: the reservation removed, the revision
	// advanced and every other field preserved. It is a fresh, caller-owned slice.
	cleared []byte
}

// observePredecessor reads, once and without writing, whether tx is the bounded first handoff case and returns its
// observation. It requires a canonically bound pool. It loads and validates the whole provider root, refuses any
// enrollment in it whose target might still change, reads and rechecks tx's settled cell, reads the target status and
// registry once each, then rereads the provider root and requires the same strong ETag. Its I/O is two root reads, one
// cell read and two target reads, each bounded by the provider record limit, and one pass over the validated root.
//
// Refusals:
//   - A pool that is not canonically bound is an invalid argument.
//   - An absent allocation, an absent first attempt or a first attempt without a terminal status is a
//     PreconditionFailed conflict: the holder has not recorded an admission failure, which is out of scope.
//   - A retryable TemporaryUnavailable reports, anywhere in the pool, an unsettled allocation, whose cell might still
//     hold an unobserved identity or status create; an unobserved first attempt, read admission or terminal status;
//     another transaction's reservation without an observed clear, which conflicts with this one or is an outstanding
//     registry replacement; an unobserved manifest, read intent, upload or result create; a reader that is not
//     verifiably released, or any unobserved cursor insertion or renewal; or a provider root replaced between the two
//     root reads, even with identical bytes.
//   - A permanent UnsupportedOperation reports a terminal attempt without an installed reservation or with a read
//     admission, a clear already enrolled for this reservation, whether or not observed, an identity other than a
//     publication DrainMember, a terminal status other than the first attempt's ADMISSION_FAILED, an installed
//     registry with any registration, which this bounded case does not reconcile, or an exhausted registry revision.
//   - A PreconditionFailed conflict reports a target status or registry whose bytes differ from the observed terminal
//     status or latest observed ticket, a status at any ETag replaced by this attempt, or a registry at any ETag replaced
//     by this ticket's installation or renewals. A registry that already
//     holds the exact cleared bytes is refused this way too: the absence of an enrolled clear is not a verified
//     clearance, and this observation never infers one.
//   - Malformed or inconsistent provider, cell or record bytes are corrupt metadata, as their existing readers report.
//
// Its loader already refuses, as corrupt, a terminal attempt whose latest installation or renewal is unobserved, since
// no renewal may follow the terminal status.
//
// What the caller must establish: the cut is not atomic. The root bracket shows only that no pool enrollment changed
// between its reads; the cell, status and registry reads are separate requests. The settled cell can change through no
// enrollment, and the refusal of every outstanding enrollment means no counted send of this pool can land on either
// target during the bracket, but only under exclusive scope binding: every counted mutation of the exact account,
// container and prefix passes through this pool's funding domain, with no overlapping grants, outside writes, deletion
// or re-creation of the provider or target records. That is a deployment prerequisite that this function cannot
// observe and does not establish; without it nothing here excludes a concurrent writer. The caller must also already
// hold its own admission, a fresh publication lane and the paired lifetime-gate and current-pointer section. A later
// clear must enroll against root and registry, and be sent under the caller's own lifetime-gate lease on the registry
// itself, never a lease of the old holder or one on another blob. A deadline passing, a missing incarnation or a local
// receipt shows none of these facts, and this function consults no clock, lease or receipt. The old holder may still
// be live and enroll its own clear; only the later root CAS decides between them.
//
// Its root, cell, status and bracket stages are [scopeCells.loadHandoff], [scopeCells.checkHandoffCell],
// [scopeCells.checkHandoffStatus] and [scopeCells.recheckHandoffRoot], which [scopeCells.observePendingClear] shares.
// Its refusal of any enrolled clear and its registry comparison are its own: no other caller shares or changes them.
// So is its order: it refuses a registry mismatch before its second root read, so a provider root replaced
// concurrently does not take precedence over that mismatch, as it does in [scopeCells.observePendingClear].
func (p scopeCells) observePredecessor(ctx context.Context, tx model.TransactionID) (handoffPredecessor, error) {
	var zero handoffPredecessor
	h, err := p.loadHandoff(ctx, tx)
	if err != nil {
		return zero, err
	}
	f := h.alloc.FirstAttempt
	if f.Reservation.Clear != nil {
		return zero, unsupported(ctx, "a clear is already enrolled for this reservation")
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
	if ticketReplacedVersion(f.Reservation, registry) || !bytes.Equal(data, c.installed) {
		return zero, errors.E(ctx, errors.CatConflict, errors.TypePreconditionFailed, errors.New("target registry is not the latest observed ticket"))
	}
	if err := p.recheckHandoffRoot(ctx, h.tag); err != nil {
		return zero, err
	}
	return handoffPredecessor{tx: tx, ticket: c.ticket, root: h.tag, status: status, registry: registry, cleared: c.cleared}, nil
}

// handoffRoot is one validated provider root, the strong version it was read at and tx's allocation in it, whose first
// attempt has a terminal status, an installed reservation and no read admission. It says nothing about any clear of
// that reservation, which each caller decides for itself. It aliases the loaded root, which the caller owns and must
// not change, and it is stale on return.
type handoffRoot struct {
	// root is the validated provider root.
	root *dispatch.ScopeCells
	// tag is the strong version at which root was read, which [scopeCells.recheckHandoffRoot] later compares.
	tag blob.ETag
	// alloc is tx's allocation within root.
	alloc *dispatch.CellAllocation
}

// loadHandoff is the first stage of a handoff observation. It refuses a done context and a pool that is not
// canonically bound, reads and validates the provider root once, and requires tx's first attempt to be terminal, with
// an installed reservation and no read admission. It performs one root read and no write, and it neither inspects nor
// refuses a clear of that reservation.
//
// Refusals: the context's own error; an invalid argument for a pool that is not canonically bound; the loader's
// refusals of the root; a PreconditionFailed conflict for an absent allocation, an absent first attempt or a first
// attempt without a terminal status; and a permanent UnsupportedOperation for a terminal attempt without an installed
// reservation or with a read admission.
func (p scopeCells) loadHandoff(ctx context.Context, tx model.TransactionID) (handoffRoot, error) {
	var zero handoffRoot
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if !p.bound {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("handoff observation requires a canonically bound pool"))
	}
	root, tag, _, err := p.load(ctx)
	if err != nil {
		return zero, err
	}
	i, ok := allocationIndex(root, tx)
	if !ok || root.Allocations[i].FirstAttempt == nil || root.Allocations[i].FirstAttempt.Terminal == nil {
		return zero, errors.E(ctx, errors.CatConflict, errors.TypePreconditionFailed, errors.New("transaction has no terminal first attempt"))
	}
	a := root.Allocations[i]
	f := a.FirstAttempt
	switch {
	case f.Reservation == nil:
		return zero, unsupported(ctx, "terminal first attempt has no installed reservation")
	case f.ReadAdmission != nil:
		return zero, unsupported(ctx, "terminal first attempt is a durable read")
	}
	return handoffRoot{root: root, tag: tag, alloc: a}, nil
}

// handoffTicket is the latest observed ticket of a terminal reservation after its settled cell has been rechecked. It
// is caller-owned and stale on return, and it carries no lease or operation ID.
type handoffTicket struct {
	// installed is that write's exact body. It aliases the loaded root.
	installed []byte
	// ticket is the installed reservation's ticket ID. It identifies the reservation; it authorizes nothing.
	ticket string
	// cleared is the exact removal that clearedRegistry derives from installed, as a fresh slice.
	cleared []byte
}

// checkHandoffCell is the second stage of a handoff observation, over the root and allocation that
// [scopeCells.loadHandoff] returned for tx. It refuses, with checkQuiescent, any enrollment other than tx's own
// reservation whose target might still change; reads tx's settled cell once and rechecks it with checkAllocation,
// which also validates the evidence of any clear enrolled for tx's reservation; and refuses, with checkHandoffShape,
// anything outside the bounded shape. It performs one cell read and no write. It decides neither whether a clear may be
// enrolled nor what the target registry holds: each caller decides both for itself.
func (p scopeCells) checkHandoffCell(ctx context.Context, tx model.TransactionID, h handoffRoot) (handoffTicket, error) {
	var zero handoffTicket
	if err := checkQuiescent(ctx, h.root, tx); err != nil {
		return zero, err
	}
	slot, _, err := p.slot(tx).load(ctx)
	if err != nil {
		return zero, err
	}
	if err := checkAllocation(ctx, h.alloc, slot); err != nil {
		return zero, err
	}
	f := h.alloc.FirstAttempt
	_, installed, _ := ticketTarget(f.Reservation)
	ticket, err := checkHandoffShape(ctx, slot.Create.Body, f.Terminal.Body, installed)
	if err != nil {
		return zero, err
	}
	cleared, err := clearedRegistry(ctx, installed)
	if err != nil {
		return zero, err
	}
	return handoffTicket{installed: installed, ticket: ticket, cleared: cleared}, nil
}

// checkHandoffStatus is the third stage of a handoff observation. It reads tx's target status once and returns its
// version only when it holds exactly the observed terminal body at a version not replaced by this attempt's status
// writes. Any other pair is a PreconditionFailed conflict; a failed read returns
// the reader's own error. It performs no write.
func (p scopeCells) checkHandoffStatus(ctx context.Context, tx model.TransactionID, f *dispatch.FirstAttemptBegin) (blob.ETag, error) {
	data, status, err := readSlotBlob(ctx, p.targets, newLayout(p.scope).location(statusName(tx)))
	if err != nil {
		return "", err
	}
	if statusPredecessor(f, status) || !bytes.Equal(data, f.Terminal.Body) {
		return "", errors.E(ctx, errors.CatConflict, errors.TypePreconditionFailed, errors.New("target status is not the observed terminal status"))
	}
	return status, nil
}

// recheckHandoffRoot is the last stage of a handoff observation. It rereads the provider root once and refuses, as a
// retryable TemporaryUnavailable, any version other than tag, even with identical bytes. It compares only the version
// and neither decodes nor validates the reread bytes; a failed read returns the reader's own error.
func (p scopeCells) recheckHandoffRoot(ctx context.Context, tag blob.ETag) error {
	if _, again, err := readSlotBlob(ctx, p.cells, p.root); err != nil {
		return err
	} else if again != tag {
		return unavailable(ctx, "provider root changed during handoff observation")
	}
	return nil
}

// checkQuiescent refuses, with a retryable TemporaryUnavailable, a validated root holding any enrollment other than
// tx's own reservation whose target might still change, or any other reservation that is not verifiably cleared. Each
// test reads only the record in hand, so one pass covers the bounded root. It performs no I/O and settles nothing.
func checkQuiescent(ctx context.Context, root *dispatch.ScopeCells, tx model.TransactionID) error {
	for _, a := range root.Allocations {
		if a.FinalCharge == 0 {
			return unavailable(ctx, "unsettled allocation may still have an unobserved create")
		}
		f := a.FirstAttempt
		if f == nil {
			continue
		}
		if !f.Observed || (f.ReadAdmission != nil && !f.ReadAdmission.Observed) || (f.Terminal != nil && !f.Terminal.Observed) {
			return unavailable(ctx, "first attempt has an unobserved status replacement")
		}
		if f.Reservation != nil && a.Transaction != string(tx) && !f.Reservation.Clear.GetObserved() {
			return unavailable(ctx, "another reservation is not verifiably cleared")
		}
	}
	for _, r := range root.CursorRoots {
		if !r.Observed {
			return unavailable(ctx, "manifest create is unobserved")
		}
		for _, c := range readCreates(r) {
			if c != nil && !c.Observed {
				return unavailable(ctx, "read intent, upload or result create is unobserved")
			}
		}
	}
	for _, r := range root.Cursors {
		if !r.Observed || !r.Release.GetObserved() {
			return unavailable(ctx, "reader is not verifiably released")
		}
		for _, n := range r.Renewals {
			if !n.Observed {
				return unavailable(ctx, "reader renewal is unobserved")
			}
		}
	}
	return nil
}

// checkHandoffShape decodes the already validated identity, terminal status and latest installed registry and refuses,
// as permanently unsupported, anything outside the bounded case: an identity other than a publication DrainMember, a
// terminal status other than the first attempt's admission failure or a registry with any registration. It returns
// the installed reservation's ticket ID.
func checkHandoffShape(ctx context.Context, identity, terminal, installed []byte) (string, error) {
	var id storage.IdentityRecord
	if err := decodeRecord(ctx, identity, &id); err != nil {
		return "", codecError(ctx, errors.CatStorage, errors.TypeCorruptMetadata, err)
	}
	if id.RequestKind != model.KindDrainMember || id.ExecutionMode != storage.ExecutionMode_EXECUTION_MODE_PUBLICATION {
		return "", unsupported(ctx, "handoff observation supports only a publication DrainMember")
	}
	var end storage.StatusRecord
	if err := decodeRecord(ctx, terminal, &end); err != nil {
		return "", codecError(ctx, errors.CatStorage, errors.TypeCorruptMetadata, err)
	}
	if n := end.Attempts; end.ActiveAttempt != nil || len(n) != 1 || n[0].AttemptId != 1 || n[0].Phase != storage.AttemptPhase_ATTEMPT_PHASE_TERMINAL ||
		n[0].Outcome != storage.AttemptOutcome_ATTEMPT_OUTCOME_ADMISSION_FAILED {
		return "", unsupported(ctx, "terminal status is not the first attempt's admission failure")
	}
	var reg storage.LifetimesRecord
	if err := decodeRecord(ctx, installed, &reg); err != nil {
		return "", codecError(ctx, errors.CatStorage, errors.TypeCorruptMetadata, err)
	}
	if len(reg.Registrations) != 0 {
		return "", unsupported(ctx, "installed registry has registrations")
	}
	return reg.Reservation.GetTicketId(), nil
}
