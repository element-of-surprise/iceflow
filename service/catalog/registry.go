package catalog

import (
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// laneHold is the publication-lane lease this process holds for one reservation ticket, with the ticket as issued.
type laneHold struct {
	lease held
	// issued is the store-owned copy of the ticket Reserve returned, with a zero ExpiresAt: its ID, holder,
	// transaction, attempt, hard deadline, generation and identity never change while the hold exists. Consumers read
	// those facts from it rather than from a presented ticket, which issuedAs must first accept.
	issued model.PublicationTicket
	// seq is the value of Store.laneSeq that Reserve gave the hold when it inserted it; a renewal's replacement keeps
	// it. Store.forgetSuperseded compares it with a later Reserve's mark.
	seq uint64
}

// issuedAs reports whether t presents exactly the facts h's ticket was issued with: its ID, holder, transaction,
// attempt, generation and identity, including its size, and its hard deadline as the same instant in any location. A
// ticket's ExpiresAt is renewed and is not compared, so an earlier copy of a renewed ticket is still the ticket.
func (h laneHold) issuedAs(t model.PublicationTicket) bool {
	i := h.issued
	return t.ID == i.ID && t.Holder == i.Holder && t.Transaction == i.Transaction && t.Attempt == i.Attempt &&
		t.Deadline.Equal(i.Deadline) && t.Generation == i.Generation && t.Identity == i.Identity
}

// encode strictly encodes a control record this Store built. A failure is an internal error: the Store built a record
// the format cannot hold.
func encode(ctx context.Context, m proto.Message) ([]byte, error) {
	data, err := encodeRecord(ctx, m)
	if err != nil {
		return nil, codecError(ctx, errors.CatInternal, errors.TypeInternal, err)
	}
	return data, nil
}

// registry is the lifetime registry read in a gate section, with its confirmed ETag and pending cleanup count.
type registry struct {
	record *storage.LifetimesRecord
	etag   blob.ETag
	owed   uint64
}

// cleanupRevisions counts one increment for each independently releasable registration, reservation and pending
// sweep. A closed registration that the next replacement drops and an already completed plan need no increment.
func cleanupRevisions(rec *storage.LifetimesRecord) uint64 {
	var n uint64
	for _, reg := range rec.GetRegistrations() {
		if reg.GetState() != storage.RegistrationState_REGISTRATION_STATE_CLOSED {
			n++
		}
	}
	if rec.GetReservation() != nil {
		n++
	}
	for _, sweep := range rec.GetSweeps() {
		if sweep.GetState() == storage.SweepState_SWEEP_STATE_SEALED {
			n++
		}
	}
	return n
}

// checkReleaseRevisions refuses admission or renewal that would leave too few increments to clean up rec.
// It applies to a proposed revision, not to the validity of stored history.
func checkReleaseRevisions(ctx context.Context, revision uint64, rec *storage.LifetimesRecord) error {
	if cleanupRevisions(rec) > math.MaxUint64-revision {
		return unsupported(ctx, "registry lacks revisions for pending cleanup")
	}
	return nil
}

// registry reads the lifetime registry.
func (sec *section) registry() (registry, error) {
	if err := sec.live(); err != nil {
		return registry{}, err
	}
	record := &storage.LifetimesRecord{}
	obj, err := sec.s.readRecord(sec.ctx, lifetimesName, record)
	if err != nil {
		return registry{}, err
	}
	return registry{record: record, etag: obj.etag, owed: cleanupRevisions(record)}, nil
}

// saveRegistry replaces the registry with r's record at the next revision, under the gate's lease, admitted as cls.
// Closed registrations are dropped first: they can never become live again and protect nothing. A valid final
// revision has no successor; refusing its replacement is a permanent UnsupportedOperation, not corrupt metadata.
// A change must leave enough revisions for all cleanups unless it reduces the number still owed. This permits
// real cleanup of older underfunded states while refusing to worsen their shortfall.
func (sec *section) saveRegistry(r *registry, cls writeClass) error {
	if err := sec.live(); err != nil {
		return err
	}
	rec := r.record
	if rec.GetRevision() == math.MaxUint64 {
		return unsupported(sec.ctx, "lifetime registry revision is exhausted")
	}
	owed := cleanupRevisions(rec)
	if owed >= r.owed && owed > math.MaxUint64-(rec.Revision+1) {
		return unsupported(sec.ctx, "lifetime registry replacement would consume pending cleanup revisions")
	}
	rec.Revision++
	rec.Registrations = slices.DeleteFunc(rec.Registrations, func(g *storage.Registration) bool {
		return g.GetState() == storage.RegistrationState_REGISTRATION_STATE_CLOSED
	})
	slices.SortFunc(rec.Registrations, func(a, b *storage.Registration) int {
		if c := strings.Compare(a.GetId(), b.GetId()); c != 0 {
			return c
		}
		return strings.Compare(a.GetIncarnation(), b.GetIncarnation())
	})
	data, err := encode(sec.ctx, rec)
	if err != nil {
		return err
	}
	etag, err := sec.s.replace(sec.ctx, lifetimesName, data, r.etag, sec.gate.id, cls)
	if err != nil {
		return sec.note(err)
	}
	r.etag, r.owed = etag, owed
	return nil
}

// find returns the registration id of this Store's incarnation, or nil.
func (r registry) find(id model.RegistrationID, incarnation string) *storage.Registration {
	for _, g := range r.record.GetRegistrations() {
		if g.GetId() == id.String() && g.GetIncarnation() == incarnation {
			return g
		}
	}
	return nil
}

// attempt returns the registration of a transaction attempt, or nil.
func (r registry) attempt(tx model.TransactionID, attempt model.AttemptID) *storage.Registration {
	for _, g := range r.record.GetRegistrations() {
		a := g.GetAttempt()
		if a.GetTransactionId() == string(tx) && a.GetAttemptId() == uint64(attempt) && a.GetIntent() != nil {
			return g
		}
	}
	return nil
}

// admit adds a live registration once the quota for its kind has room. Readers that have certainly expired are
// closed first; writers stay until their attempt is terminally resolved.
func (sec *section) admit(r registry, g *storage.Registration) error {
	var readers, writers int
	for _, other := range r.record.GetRegistrations() {
		gone, err := sec.expired(other.GetExpiresAt().AsTime())
		if err != nil {
			return err
		}
		if gone && other.GetKind() != storage.RegistrationKind_REGISTRATION_KIND_WRITER && other.GetAttempt().GetIntent() == nil {
			other.State = storage.RegistrationState_REGISTRATION_STATE_CLOSED
		}
		if other.GetState() == storage.RegistrationState_REGISTRATION_STATE_CLOSED {
			continue
		}
		if other.GetKind() == storage.RegistrationKind_REGISTRATION_KIND_WRITER {
			writers++
		} else {
			readers++
		}
	}
	if g.GetKind() == storage.RegistrationKind_REGISTRATION_KIND_WRITER && writers >= sec.s.args.Writers ||
		g.GetKind() != storage.RegistrationKind_REGISTRATION_KIND_WRITER && readers >= sec.s.args.Readers {
		return errors.E(sec.ctx, errors.CatResource, errors.TypeResourceExhausted,
			errors.New("the lifetime registry has no room for another registration"))
	}
	r.record.Registrations = append(r.record.Registrations, g)
	return nil
}

// status is a transaction's status record with the ETag its replacement is conditioned on.
type status struct {
	tx     model.TransactionID
	record *storage.StatusRecord
	etag   blob.ETag
}

// status reads a transaction's status record and checks it belongs to the identity.
func (s *Store) status(ctx context.Context, tx model.TransactionID, digest model.Digest, mode storage.ExecutionMode) (status, error) {
	st, _, err := s.readStatus(ctx, tx, digest, mode)
	if kindOf(err) == errors.TypeNotFound {
		return status{}, corrupt(ctx, "transaction %s has an identity but no status", tx)
	}
	return st, err
}

// get returns the attempt id, or nil.
func (st status) get(id model.AttemptID) *storage.AttemptStatus {
	for _, a := range st.record.GetAttempts() {
		if a.GetAttemptId() == uint64(id) {
			return a
		}
	}
	return nil
}

// active returns the sole nonterminal attempt, or nil.
func (st status) active() *storage.AttemptStatus {
	if st.record.ActiveAttempt == nil {
		return nil
	}
	return st.get(model.AttemptID(st.record.GetActiveAttempt()))
}

// latest returns the last attempt, or nil.
func (st status) latest() *storage.AttemptStatus {
	if n := len(st.record.GetAttempts()); n > 0 {
		return st.record.GetAttempts()[n-1]
	}
	return nil
}

// saveStatus replaces the status record at the next revision, admitted as cls. It runs only in a gate section.
func (sec *section) saveStatus(st *status, cls writeClass) error {
	if err := sec.live(); err != nil {
		return err
	}
	if st.record.GetRevision() == math.MaxUint64 {
		return corrupt(sec.ctx, "transaction %s's status revision is exhausted", st.tx)
	}
	st.record.Revision++
	data, err := encode(sec.ctx, st.record)
	if err != nil {
		return err
	}
	etag, err := sec.s.replace(sec.ctx, statusName(st.tx), data, st.etag, blob.LeaseID{}, cls)
	if err != nil {
		return sec.note(err)
	}
	st.etag = etag
	return nil
}

// allocate appends a new admitting attempt and makes it active. It requires no active attempt and no committed or
// completed attempt.
func (st *status) allocate(ctx context.Context, now time.Time) (model.AttemptID, error) {
	if st.record.ActiveAttempt != nil {
		return 0, errors.E(ctx, errors.CatConflict, errors.TypeTemporaryUnavailable,
			fmt.Errorf("transaction %s already has active attempt %d", st.tx, st.record.GetActiveAttempt()))
	}
	for _, a := range st.record.GetAttempts() {
		switch a.GetOutcome() {
		case storage.AttemptOutcome_ATTEMPT_OUTCOME_COMMITTED, storage.AttemptOutcome_ATTEMPT_OUTCOME_READ_COMPLETE:
			return 0, errors.E(ctx, errors.CatRequest, errors.TypeAlreadyExists,
				errors.Join(fmt.Errorf("transaction %s already completed in attempt %d", st.tx, a.GetAttemptId()), errors.ErrPermanent))
		case storage.AttemptOutcome_ATTEMPT_OUTCOME_INDETERMINATE:
			return 0, indeterminate(ctx, fmt.Errorf("transaction %s attempt %d is unresolved", st.tx, a.GetAttemptId()))
		}
	}
	var next uint64 = 1
	if last := st.latest(); last != nil {
		if last.GetAttemptId() == math.MaxUint64 {
			return 0, corrupt(ctx, "transaction %s's attempt numbers are exhausted", st.tx)
		}
		next = last.GetAttemptId() + 1
	}
	st.record.Attempts = append(st.record.Attempts, &storage.AttemptStatus{
		AttemptId: next,
		Phase:     storage.AttemptPhase_ATTEMPT_PHASE_ADMITTING,
		Outcome:   storage.AttemptOutcome_ATTEMPT_OUTCOME_PENDING,
		UpdatedAt: storedTime(now),
	})
	st.record.ActiveAttempt = proto.Uint64(next)
	return model.AttemptID(next), nil
}

// finish makes a nonterminal attempt terminal and clears it as the active attempt.
func (st *status) finish(a *storage.AttemptStatus, outcome storage.AttemptOutcome, now time.Time) {
	a.Phase = storage.AttemptPhase_ATTEMPT_PHASE_TERMINAL
	a.Outcome = outcome
	a.MayPublish = false
	a.UpdatedAt = storedTime(now)
	if st.record.GetActiveAttempt() == a.GetAttemptId() {
		st.record.ActiveAttempt = nil
	}
}

// reason is the persisted classification of why work stopped: the error's transport detail without any message.
func reason(err error) *pb.ErrorDetail {
	d := errors.Details(err)
	if d == nil || d.GetKind() == pb.ErrorKind_ERROR_KIND_UNSPECIFIED {
		return &pb.ErrorDetail{Category: pb.ErrorCategory(errors.CatInternal), Kind: pb.ErrorKind(errors.TypeInternal), Permanent: true}
	}
	return d
}

func terminal(a *storage.AttemptStatus) bool {
	return a.GetPhase() == storage.AttemptPhase_ATTEMPT_PHASE_TERMINAL
}

func storedMode(mode model.ExecutionMode) storage.ExecutionMode {
	switch mode {
	case model.ModePublication:
		return storage.ExecutionMode_EXECUTION_MODE_PUBLICATION
	case model.ModeReadOnly:
		return storage.ExecutionMode_EXECUTION_MODE_READ_ONLY
	}
	return storage.ExecutionMode_EXECUTION_MODE_UNSPECIFIED
}
