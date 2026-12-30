package catalog

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/blobname"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
)

// Garbage collection is catalog-local. A pass freezes every root that may still need a stored object, proves a
// bounded list of nominated candidates unreachable from them and older than the orphan grace, and seals those
// candidates in an immutable sweep plan the lifetime registry references, all before anything is deleted. A
// candidate is a managed table object, or an attempt's result payload whose verified terminal status shows it
// expired. A sealed plan tombstones its candidates permanently, even once complete: admission refuses a closure that
// holds one. Completing a plan deletes each candidate only at the ETag the plan recorded.

const (
	// gcWorkerLease is the duration of the garbage collection worker lease, which serializes passes and completions
	// and bounds the dispatch of each one. A pass runs within one span of it. A completion renews it before each
	// delete and before recording the plan complete, and dispatches only within the span a confirmed renewal proves.
	gcWorkerLease = 60 * time.Second
	// maxSweepCandidates is the most candidates one sweep plan holds.
	maxSweepCandidates = 4096
	// maxSealedPlans is the most sealed plans that may await completion; a new plan is refused beyond it.
	maxSealedPlans = 64
	// maxGCRoots is the most snapshots one pass freezes.
	maxGCRoots = 1024
	// maxGCNames is the most closure object names one pass holds.
	maxGCNames = 1 << 20
	// gcTries bounds the passes one FenceDeletion runs while the current pointer keeps moving before its section.
	gcTries = 3
)

// errWorkerSpent is the cause of a worker context that ended because the worker lease's certain span was spent.
var errWorkerSpent = errors.New("garbage collection worker lease expired")

// errNoCollectible identifies only the empty selection at the end of the catalog mark pass.
var errNoCollectible = errors.New("no deletion candidate is proven collectible")

// NoCollectible reports the direct PreconditionFailed returned by [Store.FenceDeletion] for an empty selection.
// It does not recognize unrelated preconditions, wrapped or joined failures, or errors restored from RPC status.
// It establishes neither absence of orphans nor eligibility to delete anything.
func NoCollectible(err error) bool {
	e, ok := err.(errors.Error)
	return ok && e.Category == errors.CatConflict && e.Type == errors.TypePreconditionFailed && e.Msg == errNoCollectible
}

// FenceDeletion runs a garbage collection pass and seals a sweep plan of the nominated candidates it proves
// collectible. The candidates only nominate: each must be a managed table object of an attempt's output directories
// or an attempt's result payload, and the pass lists each one itself, requiring the stored digest and length it
// claims. A result payload is eligible only when its attempt's terminal status, whose evidence is verified, records
// exactly the listed payload as its result, or records no result because the attempt ended definitively uncommitted,
// conflicted or as a failed read; unavailable evidence retains it, and invalid evidence is corruption.
// Under the garbage collection worker lease the pass freezes the current snapshot, each ancestor whose history
// window may still be open, the roots, objects and output prefixes of every live registration and of every expired
// one whose attempt is not confirmed terminal, the result payload of each such registration's attempt, and every
// sealed plan's candidates. It seals only candidates outside all of them whose modification certainly preceded the
// orphan grace and, for a result payload, whose expiry the server's time certainly passed: a recorded result's own
// expiry, or the collecting Store's Retention.ResultPayload after a failed attempt without a result became terminal.
// The plan and its candidate and root manifests are immutable records; the plan is sealed by a compare-and-swap of
// the registry under the lifetime gate while a fresh pointer lease is held, and only a confirmed seal is returned. The
// whole pass runs within one span of the worker lease, which is not renewed. FenceDeletion deletes nothing. A pass
// that finds no collectible candidate fails with PreconditionFailed. A new seal must leave one registry revision
// per pending sweep completion, open registration and reservation. A successful call traces the confirmed candidate
// count, not the nominations or individual locations.
func (s *Store) FenceDeletion(ctx context.Context, candidates immutable.Slice[model.ObjectRef]) (DeletionFence, error) {
	if err := s.begin(ctx); err != nil {
		return DeletionFence{}, err
	}
	defer s.end()

	claims, err := s.claims(ctx, candidates)
	if err != nil {
		return DeletionFence{}, err
	}
	w, err := s.worker(ctx)
	if err != nil {
		return DeletionFence{}, err
	}
	work, cancel := context.WithDeadlineCause(ctx, s.deadline(w.expires), errWorkerSpent)
	defer cancel()
	fence, keep, err := s.seal(work, w, claims)
	if !keep {
		s.release(ctx, w)
	}
	if err != nil {
		return DeletionFence{}, workerEnd(ctx, work, err)
	}
	s.sealedSweeps.Add(ctx, 1)
	s.sealedCandidates.Add(ctx, int64(fence.Objects.Len()))
	context.Span(ctx).Event("iceflow.gc.sealed", attribute.Int("candidates", fence.Objects.Len()))
	return fence, nil
}

// SealedDeletions lists the sealed deletion plans that are not yet complete, in registry order, for recovery after a
// crash. The registry is read under the lifetime gate, so a seal an earlier holder left ambiguous has settled; each
// plan and its manifests are read and checked as CompleteDeletion checks them. Only a complete inventory records
// its size and traces its plan and candidate counts, including candidates already deleted under a pending plan.
// Repeating the call records another observation, not a new seal. Cancellation observed after gate
// cleanup or during enumeration returns no inventory, including when every registry entry is already complete.
func (s *Store) SealedDeletions(ctx context.Context) (immutable.Slice[DeletionFence], error) {
	if err := s.begin(ctx); err != nil {
		return immutable.Slice[DeletionFence]{}, err
	}
	defer s.end()

	record, err := s.lifetimes(ctx)
	if err != nil {
		return immutable.Slice[DeletionFence]{}, err
	}
	var out []DeletionFence
	var candidates int
	for _, ref := range record.GetSweeps() {
		if err := ctx.Err(); err != nil {
			return immutable.Slice[DeletionFence]{}, err
		}
		switch ref.GetState() {
		case storage.SweepState_SWEEP_STATE_COMPLETE:
			continue
		case storage.SweepState_SWEEP_STATE_SEALED:
		default:
			return immutable.Slice[DeletionFence]{}, corrupt(ctx, "sweep %s has unknown state %v", ref.GetSweepId(), ref.GetState())
		}
		fence, _, err := s.sealed(ctx, ref, record.GetRevision(), false)
		if err != nil {
			return immutable.Slice[DeletionFence]{}, err
		}
		out = append(out, fence)
		candidates += fence.Objects.Len()
	}
	if err := ctx.Err(); err != nil {
		return immutable.Slice[DeletionFence]{}, err
	}
	s.pendingSeals.Record(ctx, int64(len(out)))
	context.Span(ctx).Event("iceflow.gc.recovery_inventory", attribute.Int("plans", len(out)), attribute.Int("candidates", candidates))
	return immutable.NewSlice(out), nil
}

// CompleteDeletion deletes a sealed plan's candidates and records the plan complete. The handle names the plan: the
// registry's reference to it is read under the lifetime gate, and the handle must match the stored plan exactly.
// A malformed ID or a handle without 1–4096 candidates in strictly increasing location order needs no worker lease.
// Under the garbage collection worker lease each candidate is deleted only if it still has the ETag the plan sealed;
// one whose Delete returns the direct missing-object rejection [blob.MissingObject] recognizes is already gone and
// complete. Any other NotFound, such as a missing container or a missing-object rejection joined with an independent
// failure, establishes no absence and stops completion with TemporaryUnavailable. A direct failure of the sealed
// version condition stops completion as corruption; a lease conflict does not. A failure leaves the plan sealed
// for a later call to resume. A sealed plan found at the last registry revision cannot record completion and
// is refused before deletion. An already complete plan needs no successor revision. Completion is recorded
// under a fresh lifetime gate and never removes the plan's reference, whose tombstones are permanent; completing a
// complete plan deletes nothing.
//
// The worker lease is renewed before each delete and before the completion record, and each request is bounded both
// by ctx and by the certain span the latest confirmed renewal proves. A renewal that fails, is lost or uncertain, or
// comes after the span may have ended stops dispatch. ctx's deadline, if it has one, bounds the whole call and is
// never extended; without one, a call runs until the plan is complete, ctx is canceled, or a renewal or request
// fails. A call therefore progresses through any plan whose every response, with the renewal before it, fits one
// span of the lease, within the budget ctx allows; a resumed call deletes again from the plan's first candidate.
// A successful call traces the verified plan size, including a replay that observed the plan already complete.
func (s *Store) CompleteDeletion(ctx context.Context, fence DeletionFence) error {
	if err := s.begin(ctx); err != nil {
		return err
	}
	defer s.end()

	if err := fence.CheckShape(); err != nil {
		return errors.ErrInvalidArgument(ctx, err)
	}
	w, err := s.worker(ctx)
	if err != nil {
		return err
	}
	keep, err := s.complete(ctx, &w, fence)
	if !keep {
		s.release(ctx, w)
	}
	if err == nil {
		context.Span(ctx).Event("iceflow.gc.observed_complete", attribute.Int("candidates", fence.Objects.Len()))
	}
	return err
}

// CheckShape checks the handle's ID, candidate count, sizes and strict location order without I/O.
// Success neither authenticates the handle nor establishes eligibility, existence or a sealed plan.
func (f DeletionFence) CheckShape() error {
	if !canonicalUUID(f.ID) {
		return errors.New("deletion fence ID is not a canonical UUID")
	}
	if err := sweepCount(f.Objects.Len()); err != nil {
		return err
	}
	prev := ""
	for _, ref := range f.Objects.All() {
		if ref.Location <= prev || ref.Size < 0 {
			return errors.New("deletion fence requires strictly increasing nonempty locations and nonnegative sizes")
		}
		prev = ref.Location
	}
	return nil
}

// sweepCount refuses an inventory that cannot be represented by one sealed deletion plan.
func sweepCount(n int) error {
	if n < 1 || n > maxSweepCandidates {
		return fmt.Errorf("deletion plan requires 1 through %d candidates, got %d", maxSweepCandidates, n)
	}
	return nil
}

// worker acquires the garbage collection worker lease. Work under it stops before its certain local span ends; only a
// completion renews it.
func (s *Store) worker(ctx context.Context) (held, error) {
	w, err := s.acquire(ctx, gcLeaseName, gcWorkerLease)
	if err != nil {
		return held{}, gateError(ctx, err)
	}
	return w, nil
}

// renew renews the worker lease w and extends its certain span from the renewal's send. A lease whose span may have
// ended is never renewed: the service may have let it go, so it no longer proves the worker continuously held it.
// A renewal that fails, is lost or is uncertain leaves w's span unchanged and is retryable unavailability, unless ctx
// ended. A late acknowledgement cannot bridge a gap in provable ownership.
func (s *Store) renew(ctx context.Context, w *held) error {
	if !s.clock.now().Before(w.expires) {
		return unavailable(ctx, "%v before it was renewed", errWorkerSpent)
	}
	rctx, cancel := context.WithDeadlineCause(ctx, s.deadline(w.expires), errWorkerSpent)
	defer cancel()
	before := s.clock.now()
	timing, err := s.control.RenewLease(rctx, s.layout.location(w.rel), w.id)
	if err != nil {
		if ctx.Err() != nil {
			return contextError(ctx, err)
		}
		// Only the text is kept, so the renewal's classification does not win the error tree.
		return unavailable(ctx, "renewing the garbage collection worker lease: %s", err)
	}
	expires, err := s.observedLeaseStop(before, timing, gcWorkerLease)
	if err != nil {
		return errors.E(ctx, errors.CatInternal, errors.TypeInternal, fmt.Errorf("renewal of the garbage collection worker lease: %w", err))
	}
	if !timing.Received.Before(w.expires) {
		return unavailable(ctx, "%v before renewal was confirmed", errWorkerSpent)
	}
	w.expires, w.timing = expires, timing
	return nil
}

// bounded runs f on a context derived from ctx that ends when the worker lease w's certain span does.
func (s *Store) bounded(ctx context.Context, w held, f func(context.Context) error) error {
	work, cancel := context.WithDeadlineCause(ctx, s.deadline(w.expires), errWorkerSpent)
	defer cancel()
	return workerEnd(ctx, work, f(work))
}

// workerEnd classifies err of work that ran under the worker lease: work ended because the lease's span was spent,
// while the caller's ctx is still live, is retryable unavailability.
func workerEnd(ctx, work context.Context, err error) error {
	if err == nil || ctx.Err() != nil || !errors.Is(context.Cause(work), errWorkerSpent) {
		return err
	}
	switch kindOf(err) {
	case errors.TypeCanceled, errors.TypeDeadlineExceeded, errors.TypeUnknown:
		// Only the text is kept, so the context's classification does not win the error tree.
		return errors.E(ctx, errors.CatResource, errors.TypeTemporaryUnavailable, fmt.Errorf("%w: %s", errWorkerSpent, err))
	}
	return err
}

func exhausted(ctx context.Context, format string, args ...any) error {
	return errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, fmt.Errorf(format, args...))
}

// fits refuses a Store-built GC record that exceeds the codec's message or byte ceiling. It only sizes a record
// after its occurrences fit; cancellation observed before or after sizing withholds success.
func fits(ctx context.Context, what string, m proto.Message) error {
	if err := ctx.Err(); err != nil {
		return contextError(ctx, err)
	}
	left := maxMessages
	ok := messagesFit(ctx, m.ProtoReflect(), &left)
	if err := ctx.Err(); err != nil {
		return contextError(ctx, err)
	}
	if !ok {
		return exhausted(ctx, "%s exceeds the record limit of %d messages", what, maxMessages)
	}
	size := proto.Size(m)
	if err := ctx.Err(); err != nil {
		return contextError(ctx, err)
	}
	if size > maxRecordBytes {
		return exhausted(ctx, "%s holds %d bytes, beyond the record limit of %d bytes", what, size, maxRecordBytes)
	}
	return nil
}

// messagesFit charges m and its descendants once per occurrence. A collection that cannot fit even its immediate
// message children needs no traversal; a nested traversal stops at the first refusal or sampled cancellation.
func messagesFit(ctx context.Context, m protoreflect.Message, left *int) bool {
	if *left == 0 {
		return false
	}
	*left--
	if (maxMessages-*left)%cancelEvery == 0 && ctx.Err() != nil {
		return false
	}
	ok := true
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		switch {
		case fd.IsMap():
			if fd.MapValue().Message() != nil {
				children := v.Map()
				ok = children.Len() <= *left
				if ok {
					children.Range(func(_ protoreflect.MapKey, e protoreflect.Value) bool {
						ok = messagesFit(ctx, e.Message(), left)
						return ok
					})
				}
			}
		case fd.Message() == nil:
		case fd.IsList():
			children := v.List()
			ok = children.Len() <= *left
			for i := 0; ok && i < children.Len(); i++ {
				ok = messagesFit(ctx, children.Get(i).Message(), left)
			}
		default:
			ok = messagesFit(ctx, v.Message(), left)
		}
		return ok
	})
	return ok
}

// claim is one nominated candidate and what listing it found.
type claim struct {
	ref  model.ObjectRef
	name string
	role storage.ObjectRole
	// info is the listed object at ref's location, if found.
	info  blob.ObjectInfo
	found bool
	// result marks attempt n of transaction tx's result payload. It is eligible, expiring at expires, once the
	// attempt's verified terminal status records exactly the listed payload as its result, or records none because
	// the attempt failed.
	result   bool
	tx       model.TransactionID
	n        model.AttemptID
	eligible bool
	expires  time.Time
}

// claims checks the nominated candidates and returns them sorted by location. Each must be a canonical location in
// the catalog's scope with a managed table object's or an attempt's result payload's name and a nonnegative length,
// and none may repeat.
func (s *Store) claims(ctx context.Context, refs immutable.Slice[model.ObjectRef]) ([]claim, error) {
	invalid := func(format string, a ...any) error { return errors.ErrInvalidArgument(ctx, fmt.Errorf(format, a...)) }
	if err := sweepCount(refs.Len()); err != nil {
		return nil, errors.ErrInvalidArgument(ctx, err)
	}
	out := make([]claim, 0, refs.Len())
	for _, ref := range refs.All() {
		rel, ok := s.layout.relative(ref.Location)
		if !ok {
			return nil, invalid("deletion candidate %s is not a canonical location in the catalog's scope", ref.Location)
		}
		c := claim{ref: ref, name: s.layout.name(rel)}
		if c.role, ok = managedRole(rel); !ok {
			if c.tx, c.n, ok = resultOf(rel); ok {
				c.role, c.result = storage.ObjectRole_OBJECT_ROLE_RESULT, true
			}
		}
		switch {
		case !ok:
			return nil, invalid("deletion candidate %s is not a managed table object of an attempt's output or an attempt's result payload", ref.Location)
		case ref.Size < 0:
			return nil, invalid("deletion candidate %s has negative length %d", ref.Location, ref.Size)
		}
		out = append(out, c)
	}
	slices.SortFunc(out, func(a, b claim) int { return strings.Compare(a.ref.Location, b.ref.Location) })
	for i := 1; i < len(out); i++ {
		if out[i].ref.Location == out[i-1].ref.Location {
			return nil, invalid("deletion candidate %s is repeated", out[i].ref.Location)
		}
	}
	return out, nil
}

// managedRole returns the role of a managed table object's layout-relative name: a data file, Iceberg metadata,
// manifest or manifest list, or an index manifest or run, directly in its directory of one table's output for one
// attempt. It inspects at most ten components: even an index run has only nine. Other names have no managed
// table role; a matching name alone does not establish that the object is collectible.
func managedRole(rel string) (storage.ObjectRole, bool) {
	var name managedName
	return name.parse(rel)
}

// managedName borrows at most nine components of a layout-relative table object. Inspect them only after parse succeeds.
type managedName [9]string

// parse recognizes the role and leaves the exact table, transaction, attempt and any constraint in their layout positions.
func (n *managedName) parse(rel string) (storage.ObjectRole, bool) {
	parts := n[:0]
	for part := range strings.SplitSeq(rel, "/") {
		if len(parts) == cap(parts) {
			return 0, false
		}
		parts = append(parts, part)
	}
	if len(parts) < 8 || parts[0] != "tables" || !identifier(parts[1]) || !identifier(parts[2]) || parts[3] != "attempts" ||
		!model.TransactionID(parts[4]).Valid() || parseAttempt(parts[5]) == 0 {
		return 0, false
	}
	file := parts[len(parts)-1]
	switch {
	case len(parts) == 8 && parts[6] == "data":
		if suffixed(file, ".parquet") {
			return storage.ObjectRole_OBJECT_ROLE_DATA, true
		}
	case len(parts) == 8 && parts[6] == "metadata":
		switch {
		case suffixed(file, ".metadata.json"):
			return storage.ObjectRole_OBJECT_ROLE_ICEBERG_METADATA, true
		case strings.HasPrefix(file, "snap-") && suffixed(file[len("snap-"):], ".avro"):
			return storage.ObjectRole_OBJECT_ROLE_ICEBERG_MANIFEST_LIST, true
		case suffixed(file, ".avro"):
			return storage.ObjectRole_OBJECT_ROLE_ICEBERG_MANIFEST, true
		}
	case len(parts) == 9 && parts[6] == "indexes" && identifier(parts[7]):
		switch {
		case suffixed(file, ".sst"):
			return storage.ObjectRole_OBJECT_ROLE_INDEX_RUN, true
		case suffixed(file, ".pb"):
			return storage.ObjectRole_OBJECT_ROLE_INDEX_MANIFEST, true
		}
	}
	return 0, false
}

// suffixed reports that name ends with suffix after a nonempty stem.
func suffixed(name, suffix string) bool {
	return len(name) > len(suffix) && strings.HasSuffix(name, suffix)
}

// resultOf recognizes the complete layout-relative result name without splitting every listed control path.
// It returns zero identities for any other name. A match does not establish eligibility to delete.
func resultOf(rel string) (model.TransactionID, model.AttemptID, bool) {
	dir, ok := strings.CutSuffix(rel, "/result.pb")
	if !ok {
		return "", 0, false
	}
	dir, ok = strings.CutPrefix(dir, "transactions/")
	if !ok {
		return "", 0, false
	}
	id, text, ok := strings.Cut(dir, "/attempts/")
	tx := model.TransactionID(id)
	if !ok || !tx.Valid() {
		return "", 0, false
	}
	attempt := parseAttempt(text)
	if attempt == 0 {
		return "", 0, false
	}
	return tx, attempt, true
}

// parseAttempt returns a positive decimal uint64 with no leading zero, or zero for noncanonical text or overflow.
func parseAttempt(s string) model.AttemptID {
	if s == "" || s[0] < '1' || s[0] > '9' || len(s) > 20 {
		return 0
	}
	n, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		return 0
	}
	return model.AttemptID(n)
}

// listed returns the object stored at exactly location: the first entry of a List under it, which sorts before every
// name that extends it. It returns false and a zero ObjectInfo when the listing is empty or its first entry only
// extends the name. Once its visitor runs, List must return that visitor's per-call stop exactly once and unchanged.
// A second visit, or a stop that List suppressed, wrapped, joined or replaced, is a permanent CorruptMetadata contract
// violation, whatever else List returned; the error joins List's own, so errors.Is still finds an independent failure.
// A failure returned before any entry is visited, such as a retryable TemporaryUnavailable, is returned unchanged, and
// after a valid listing a done ctx returns ctx's error. A negative length, invalid strong ETag, noncanonical
// location or entry outside the requested prefix is corrupt listing evidence, not absence. No error supplies a candidate.
func (s *Store) listed(ctx context.Context, location string) (blob.ObjectInfo, bool, error) {
	var info blob.ObjectInfo
	stop := errors.New("candidate listing visitor stop")
	found, repeated := false, false
	err := s.control.List(ctx, location, func(o blob.ObjectInfo) error {
		if found {
			repeated = true
		} else {
			info, found = o, true
		}
		return stop
	})
	switch {
	case repeated || found != (err == stop):
		return blob.ObjectInfo{}, false, errors.Join(corrupt(ctx, "invalid completion of candidate listing for %s", location), err)
	case err != nil && err != stop:
		return blob.ObjectInfo{}, false, err
	}
	if err := ctx.Err(); err != nil {
		return blob.ObjectInfo{}, false, err
	}
	if !found {
		return blob.ObjectInfo{}, false, nil
	}
	if _, ok := s.layout.relative(info.Ref.Location); !ok || !strings.HasPrefix(info.Ref.Location, location) ||
		!info.ETag.Valid() || info.Ref.Size < 0 {
		return blob.ObjectInfo{}, false, corrupt(ctx, "invalid candidate listing under %s", location)
	}
	if info.Ref.Location != location {
		return blob.ObjectInfo{}, false, nil
	}
	return info, true, nil
}

// seal runs FenceDeletion's passes under the worker lease w. A pass is repeated while the current pointer moved
// between its precomputation and its section. keep reports that a write may still apply, so no lease may be released.
func (s *Store) seal(ctx context.Context, w held, claims []claim) (DeletionFence, bool, error) {
	for i := range claims {
		c := &claims[i]
		info, found, err := s.listed(ctx, c.ref.Location)
		if err != nil {
			return DeletionFence{}, false, err
		}
		c.info, c.found = info, found
		if c.result && found && info.Ref.Digest == c.ref.Digest && info.Ref.Size == c.ref.Size {
			// Evidence that cannot be read now retains the payload; other candidates may still seal.
			if err := s.expiry(ctx, c); err != nil && kindOf(err) != errors.TypeTemporaryUnavailable {
				return DeletionFence{}, false, err
			}
		}
	}
	for try := 1; ; try++ {
		fence, moved, keep, err := s.pass(ctx, w, claims)
		if !moved {
			return fence, keep, err
		}
		if try == gcTries {
			return DeletionFence{}, false, unavailable(ctx, "the current pointer moved during %d garbage collection passes", gcTries)
		}
	}
}

// expiry makes a listed result payload claim eligible, with when it expires, once the attempt's terminal status and
// verified evidence prove that no attempt can still record the payload as its result. A terminal attempt that records a
// result makes exactly that payload eligible at the result's recorded expiry. A terminal status is written once and
// never changes, so it is read outside any section. An attempt that is not terminal, failed admission or records
// another digest leaves the claim ineligible, as abandoned describes for one that records no result. Missing or
// mismatched evidence is corruption.
func (s *Store) expiry(ctx context.Context, c *claim) error {
	identity, err := s.identity(ctx, c.tx)
	if err != nil {
		if kindOf(err) == errors.TypeNotFound {
			return corrupt(ctx, "result payload %s has no transaction identity", c.ref.Location)
		}
		return err
	}
	digest, err := digestOf(ctx, identity.record.GetRequestDigest())
	if err != nil {
		return err
	}
	st, err := s.status(ctx, c.tx, digest, identity.record.GetExecutionMode())
	if err != nil {
		return err
	}
	a := st.get(c.n)
	switch {
	case a == nil:
		return corrupt(ctx, "result payload %s has no attempt in its transaction's status", c.ref.Location)
	case !terminal(a):
		return nil
	case a.GetResult() == nil:
		return s.abandoned(ctx, st, a, c, identity)
	}
	if err := s.proven(ctx, st, a, identity); err != nil {
		return err
	}
	result, err := storageRef(ctx, a.GetResult().GetResult())
	switch {
	case err != nil:
		return err
	case result.Location != c.ref.Location:
		return corrupt(ctx, "attempt %d of transaction %s records result %s, not its result payload %s", c.n, c.tx, result.Location, c.ref.Location)
	case a.GetResult().GetExpiresAt() == nil:
		return corrupt(ctx, "attempt %d of transaction %s records a result without an expiry", c.n, c.tx)
	case result.Digest != c.ref.Digest:
		return nil
	}
	c.eligible, c.expires = true, a.GetResult().GetExpiresAt().AsTime()
	return nil
}

// abandoned makes a listed result payload claim of terminal attempt a, which records no result, eligible when a's
// verified evidence proves it ended definitively uncommitted, conflicted or as a failed read. Its payload, written
// before the attempt failed to publish or complete, is then an orphan no attempt can ever record, since a payload's
// name is its attempt's. It expires the collecting Store's Retention.ResultPayload after the attempt became terminal,
// and that terminal time must not precede the time of the fence or read stop whose evidence proves the outcome.
// Any other outcome leaves the claim ineligible. Evidence must bind identity; a proven failure is not a proof error.
func (s *Store) abandoned(ctx context.Context, st status, a *storage.AttemptStatus, c *claim, identity storedIdentity) error {
	var proof *timestamppb.Timestamp
	switch a.GetOutcome() {
	case storage.AttemptOutcome_ATTEMPT_OUTCOME_DEFINITIVELY_UNCOMMITTED, storage.AttemptOutcome_ATTEMPT_OUTCOME_CONFLICTED:
		proof = a.GetFenceEvidence().GetObservedAt()
	case storage.AttemptOutcome_ATTEMPT_OUTCOME_READ_FAILED:
		proof = a.GetReadStop().GetStoppedAt()
	default:
		return nil
	}
	if err := s.proven(ctx, st, a, identity); err != nil {
		return err
	}
	ended := a.GetUpdatedAt()
	if proof == nil || ended == nil || proof.AsTime().After(ended.AsTime()) {
		return corrupt(ctx, "attempt %d of transaction %s became terminal before the evidence of its outcome", c.n, c.tx)
	}
	expires, err := addTime(ended.AsTime(), s.args.Retention.ResultPayload)
	if err != nil {
		return corrupt(ctx, "attempt %d of transaction %s cannot expire its result payload: %w", c.n, c.tx, err)
	}
	c.eligible, c.expires = true, expires
	return nil
}

// pass runs one garbage collection pass. Everything that can be learned without the lifetime gate is precomputed
// outside every section: observing the current snapshot may capture a history frontier, and closures may be slow to
// resolve. The pass then copies the history frontiers once, and every retention decision of the pass is taken on that
// copy, so a later promotion cannot change the roots it froze.
func (s *Store) pass(ctx context.Context, w held, claims []claim) (fence DeletionFence, moved, keep bool, err error) {
	if err := s.refresh(ctx); err != nil {
		return DeletionFence{}, false, false, err
	}
	v, err := s.current(ctx)
	if err != nil {
		return DeletionFence{}, false, false, err
	}
	f := s.history.load()
	fz := &freezer{s: s, tables: map[closureState][]string{}, snapshots: map[historyRef]frozen{}, pins: map[pinKey]pinned{}}
	ancestors, cut, err := s.gcAncestry(ctx, v, f)
	if err != nil {
		return DeletionFence{}, false, false, err
	}
	for _, a := range ancestors {
		if err := fz.snapshot(ctx, a.snapshot, a.digest); err != nil {
			return DeletionFence{}, false, false, err
		}
	}
	pre := &storage.LifetimesRecord{}
	if _, err := s.readRecord(ctx, lifetimesName, pre); err != nil {
		return DeletionFence{}, false, false, err
	}
	if _, err := s.tombstoned(ctx, pre.GetSweeps()); err != nil {
		return DeletionFence{}, false, false, err
	}
	for _, g := range pre.GetRegistrations() {
		if g.GetState() != storage.RegistrationState_REGISTRATION_STATE_CLOSED {
			if _, err := fz.registration(ctx, g); err != nil {
				return DeletionFence{}, false, false, err
			}
		}
	}

	sec, err := s.enter(ctx, true)
	if err != nil {
		return DeletionFence{}, false, false, err
	}
	defer sec.finish(ctx, &err)
	sec.stop = earliest(sec.stop, w.expires)
	fence, moved, err = s.freeze(sec, v, ancestors, cut, fz, claims)
	return fence, moved, sec.outstanding, err
}

// gcAncestry walks v's verified ancestry down from its head, on one copy f of the history frontiers. It returns the head
// and each older snapshot whose history window may still be open, with when that window certainly ends or zero while
// no frontier bounds it, and the end of the first window v's server time shows ended, or zero. The walk stops there:
// the window of every older snapshot ended no later.
func (s *Store) gcAncestry(ctx context.Context, v verified, f frontiers) ([]root, time.Time, error) {
	c := f.cover()
	cur, digest := v.view.Snapshot, v.digest
	c.visit(historyRefOf(&cur, digest))
	roots := []root{{snapshot: cur, digest: digest}}
	for cur.GetSequence() > 0 {
		until, gone, err := c.end(cur.GetSequence(), s.args.Retention.History)
		switch {
		case err != nil:
			return nil, time.Time{}, errors.E(ctx, errors.CatInternal, errors.TypeInternal, err)
		case gone:
			return roots, time.Time{}, nil
		case !until.IsZero():
			// Without a fresh server time the window is not known to have ended; the section checks it again.
			if ended, err := v.proof.expired(s.clock.now(), until); err == nil && ended {
				return roots, until, nil
			}
		}
		if len(roots) >= maxGCRoots {
			return nil, time.Time{}, exhausted(ctx, "the retained history holds more than %d snapshots", maxGCRoots)
		}
		parent, pdigest, err := s.parent(ctx, cur)
		if err != nil {
			return nil, time.Time{}, err
		}
		cur, digest = parent, pdigest
		c.visit(historyRefOf(&cur, digest))
		roots = append(roots, root{snapshot: cur, digest: digest, until: until})
	}
	return roots, time.Time{}, nil
}

// freeze runs a pass's paired section. It reloads the registry and requires the current pointer the pass precomputed;
// it reports moved, sealing nothing, when the pointer changed. Every expiry is judged on one server time interval
// calibrated from the gate's acquisition: the history windows of ancestors, the registrations, and each candidate's
// orphan grace. Registrations sharing identical root references contribute their manifest inventory once;
// each retained registration still protects its own prefixes and attempt. If name collection observes cancellation,
// the pass returns that failure without selecting candidates.
func (s *Store) freeze(sec *section, v verified, ancestors []root, cut time.Time, fz *freezer, claims []claim) (DeletionFence, bool, error) {
	ctx := sec.ctx
	r, err := sec.registry()
	if err != nil {
		return DeletionFence{}, false, err
	}
	sets, err := s.tombstoned(ctx, r.record.GetSweeps())
	if err != nil {
		return DeletionFence{}, false, err
	}
	obj, err := s.get(ctx, currentName, maxRecordBytes)
	if err != nil {
		return DeletionFence{}, false, err
	}
	if obj.etag != v.view.ETag || !bytes.Equal(obj.data, v.pointer.data) {
		return DeletionFence{}, true, nil
	}
	b, err := sec.proof.bounds(s.clock.now())
	if err != nil {
		return DeletionFence{}, false, sec.timeError(err)
	}
	if !cut.IsZero() && !b.Lo.After(cut) {
		return DeletionFence{}, false, unavailable(ctx, "a history window the pass found ended has not certainly ended at the lifetime gate")
	}

	roots := frozenRoots{historyRefOf(&ancestors[0].snapshot, ancestors[0].digest): {}}
	for _, a := range ancestors[1:] {
		if a.until.IsZero() || !b.Lo.After(a.until) {
			roots[historyRefOf(&a.snapshot, a.digest)] = struct{}{}
		}
	}
	var objects []*storage.Object
	var extra, prefixes []string
	included := make(map[pinKey]bool)
	cause := errors.E(ctx, errors.CatConflict, errors.TypeTemporaryUnavailable, errors.New("the registration expired before garbage collection"))
	for _, g := range r.record.GetRegistrations() {
		if g.GetState() == storage.RegistrationState_REGISTRATION_STATE_CLOSED {
			continue
		}
		if b.Lo.After(g.GetExpiresAt().AsTime()) {
			closed, err := s.lapse(sec, r, g, cause)
			if err != nil {
				return DeletionFence{}, false, err
			}
			if closed {
				continue
			}
		}
		key := pinKeyOf(g)
		if !included[key] {
			p, err := fz.registration(ctx, g)
			if err != nil {
				return DeletionFence{}, false, err
			}
			for _, root := range p.snapshots {
				roots[root] = struct{}{}
			}
			objects = append(objects, p.objects...)
			extra = append(extra, p.names...)
			prefixes = append(prefixes, p.prefixes...)
			included[key] = true
		}
		prefixes = append(prefixes, g.GetOutputPrefixes()...)
		if a := g.GetAttempt(); a != nil {
			// A result lookup's registration has no output prefix: it protects exactly its attempt's result payload.
			extra = append(extra, s.layout.name(resultName(model.TransactionID(a.GetTransactionId()), model.AttemptID(a.GetAttemptId()))))
		}
	}
	refs, err := fz.manifest(ctx, roots)
	if err != nil {
		return DeletionFence{}, false, err
	}
	if objects, err = uniqueObjects(ctx, objects); err != nil {
		return DeletionFence{}, false, err
	}
	names, err := fz.names(ctx, roots, extra)
	if err != nil {
		return DeletionFence{}, false, err
	}
	slices.Sort(prefixes)
	prefixes = slices.Compact(prefixes)
	if err := s.checkGCPrefixes(ctx, prefixes); err != nil {
		return DeletionFence{}, false, err
	}

	protected := frozenNames{names, outerDirectories(prefixes), sets}
	var chosen []claim
	for _, c := range claims {
		ok, err := s.collectible(ctx, c, b, protected)
		if err != nil {
			return DeletionFence{}, false, err
		}
		if ok {
			chosen = append(chosen, c)
		}
	}
	if len(chosen) == 0 {
		return DeletionFence{}, false, errors.E(ctx, errors.CatConflict, errors.TypePreconditionFailed, errNoCollectible)
	}
	if sealed := pendingSweeps(r.record); sealed >= maxSealedPlans {
		return DeletionFence{}, false, exhausted(ctx, "%d sealed sweep plans await completion", sealed)
	}
	if math.MaxUint64-r.record.GetRevision() < cleanupRevisions(r.record)+2 {
		return DeletionFence{}, false, unsupported(ctx, "lifetime registry lacks revisions to seal and finish pending cleanups")
	}

	if err := sec.live(); err != nil {
		return DeletionFence{}, false, err
	}
	list := &storage.CandidatesRecord{FormatVersion: recordFormat}
	sealedRefs := make([]model.ObjectRef, 0, len(chosen))
	for _, c := range chosen {
		reason := storage.CandidateReason_CANDIDATE_REASON_UNREFERENCED
		if c.result {
			reason = storage.CandidateReason_CANDIDATE_REASON_RESULT_EXPIRED
		}
		list.Candidates = append(list.Candidates, &storage.Candidate{
			Object: &storage.Object{
				Location: c.ref.Location, Sha256: digestText(c.ref.Digest), ByteLength: uint64(c.ref.Size), Role: c.role,
			},
			Etag: string(c.info.ETag), Reason: reason,
		})
		sealedRefs = append(sealedRefs, c.ref)
	}
	listRef, err := s.createRecord(ctx, "sweep candidates", list, candidatesName)
	if err != nil {
		return DeletionFence{}, false, err
	}
	rootsRef, err := s.createRecord(ctx, "sweep roots", &storage.RootsRecord{
		FormatVersion: recordFormat, Snapshots: refs, Objects: objects, OutputPrefixes: prefixes,
	}, rootsName)
	if err != nil {
		return DeletionFence{}, false, err
	}
	head := ancestors[0]
	id := newID()
	planRef, err := s.createRecord(ctx, "sweep plan", &storage.SweepRecord{
		FormatVersion: recordFormat, SweepId: id, FreezeSnapshot: s.snapshotRef(&head.snapshot, head.digest),
		FreezeSequence: head.snapshot.GetSequence(), RegistryRevision: r.record.GetRevision(), FrozenAt: storedTime(b.Hi),
		RootsManifest:      &storage.Ref{Location: rootsRef.Location, Sha256: digestText(rootsRef.Digest)},
		CandidatesManifest: &storage.Ref{Location: listRef.Location, Sha256: digestText(listRef.Digest)},
	}, func(string) string { return sweepName(id) })
	if err != nil {
		return DeletionFence{}, false, err
	}

	r.record.Sweeps = append(r.record.Sweeps, &storage.SweepReference{
		SweepId: id, PlanLocation: planRef.Location, PlanSha256: digestText(planRef.Digest),
		State: storage.SweepState_SWEEP_STATE_SEALED,
	})
	slices.SortFunc(r.record.Sweeps, func(a, b *storage.SweepReference) int {
		return strings.Compare(a.GetPlanLocation(), b.GetPlanLocation())
	})
	if err := fits(ctx, "lifetime registry", r.record); err != nil {
		return DeletionFence{}, false, err
	}
	if err := sec.saveRegistry(&r, standalone); err != nil {
		return DeletionFence{}, false, err
	}
	return DeletionFence{ID: id, Objects: immutable.NewSlice(sealedRefs), Digest: planRef.Digest}, false, nil
}

// lapse closes an expired registration in r once it protects nothing: a cursor or result lookup, which has no attempt
// to resolve, or a registration whose attempt is confirmed terminal, resolving the attempt in the section first. It
// reports false, and the registration's roots stay frozen, while the attempt stays unresolved. Expiry, a lost
// connection or a changed ETag never resolve an attempt by themselves.
func (s *Store) lapse(sec *section, r registry, g *storage.Registration, cause error) (bool, error) {
	a := g.GetAttempt()
	if a.GetIntent() == nil {
		// The registry's codec refuses a writer without an intent.
		g.State = storage.RegistrationState_REGISTRATION_STATE_CLOSED
		return true, nil
	}
	err := sec.resolve(r, model.TransactionID(a.GetTransactionId()), model.AttemptID(a.GetAttemptId()), cause, false)
	switch kindOf(err) {
	case errors.TypeUnknown:
		if err != nil {
			return false, err
		}
		return g.GetState() == storage.RegistrationState_REGISTRATION_STATE_CLOSED, nil
	case errors.TypeTemporaryUnavailable, errors.TypeIndeterminateCommit:
		return false, nil
	}
	return false, err
}

// directoryCover is an ordered set of disjoint literal directory prefixes including their final slashes.
type directoryCover []string

// outerDirectories builds a lookup view over sorted, validated prefixes without changing the freeze evidence.
// If the retained directories form an initial segment, the view borrows the input. Neither slice may be modified.
func outerDirectories(prefixes []string) directoryCover {
	for i := 1; i < len(prefixes); i++ {
		if !strings.HasPrefix(prefixes[i], prefixes[i-1]) {
			continue
		}
		// Descendants are contiguous in byte order. If even the last entry is covered, the suffix adds nothing.
		if strings.HasPrefix(prefixes[len(prefixes)-1], prefixes[i-1]) {
			return directoryCover(prefixes[:i:i])
		}
		cover := make(directoryCover, i, len(prefixes)-1)
		copy(cover, prefixes[:i])
		for _, prefix := range prefixes[i+1:] {
			if !strings.HasPrefix(prefix, cover[len(cover)-1]) {
				cover = append(cover, prefix)
			}
		}
		return cover
	}
	return directoryCover(prefixes)
}

// contains reports literal coverage. With descendants removed, only the immediate predecessor can cover name.
func (d directoryCover) contains(name string) bool {
	i, exact := slices.BinarySearch(d, name)
	return exact || i > 0 && strings.HasPrefix(name, d[i-1])
}

// frozenNames groups the name protections that must all exclude an object before it can enter the seal.
type frozenNames struct {
	objects []string
	dirs    directoryCover
	buried  []immutable.Slice[string]
}

// collectible reports whether a claim may be sealed: it was listed with exactly the digest and length it claims and
// with an ETag and modification time, it is not a frozen closure object or registration object, it lies under no
// protected output prefix, no sealed plan holds it, and the server certainly passed its modification plus the orphan
// grace on interval b. A result payload must also be eligible, and the server certainly passed its expiry on b.
func (s *Store) collectible(ctx context.Context, c claim, b serverInterval, protected frozenNames) (bool, error) {
	info := c.info
	switch {
	case !c.found, info.Ref.Digest != c.ref.Digest, info.Ref.Size != c.ref.Size, info.ETag == "", info.ModifiedAt.IsZero():
		return false, nil
	case c.result && (!c.eligible || !b.Lo.After(c.expires)):
		return false, nil
	}
	if _, ok := slices.BinarySearch(protected.objects, c.name); ok {
		return false, nil
	}
	if protected.dirs.contains(c.name) {
		return false, nil
	}
	if buried(protected.buried, []string{c.name}, nil) != "" {
		return false, nil
	}
	// A modification time is stamped by the server's Date clock to the second.
	wait, err := addDuration(dateQuantum, s.args.ClockPolicy.ServerTimeError)
	if err == nil {
		wait, err = addDuration(wait, s.args.Retention.OrphanGrace)
	}
	var settled time.Time
	if err == nil {
		settled, err = addTime(info.ModifiedAt, wait)
	}
	if err != nil {
		return false, errors.E(ctx, errors.CatInternal, errors.TypeInternal, err)
	}
	return b.Lo.After(settled), nil
}

// createRecord creates the immutable control record m at the name its SHA-256 gives, as standalone growth.
func (s *Store) createRecord(ctx context.Context, what string, m proto.Message, name func(sha string) string) (model.ObjectRef, error) {
	if err := fits(ctx, what, m); err != nil {
		return model.ObjectRef{}, err
	}
	data, err := encode(ctx, m)
	if err != nil {
		return model.ObjectRef{}, err
	}
	return s.create(ctx, name(digestText(sha256.Sum256(data))), data, standalone)
}

// uniqueObjects sorts and compacts a caller-owned slice in place. Equal locations must agree on every stored
// field. On disagreement the slice is scratch and no manifest is returned. Individual objects are not mutated.
func uniqueObjects(ctx context.Context, objects []*storage.Object) ([]*storage.Object, error) {
	slices.SortFunc(objects, func(a, b *storage.Object) int { return strings.Compare(a.GetLocation(), b.GetLocation()) })
	out := objects[:0]
	for _, o := range objects {
		if n := len(out); n > 0 && out[n-1].GetLocation() == o.GetLocation() {
			if !proto.Equal(out[n-1], o) {
				return nil, corrupt(ctx, "registered object %s has conflicting root manifest records", o.GetLocation())
			}
			continue
		}
		out = append(out, o)
	}
	clear(objects[len(out):])
	return out, nil
}

// freezer resolves and holds the closures of the snapshots one pass freezes. The closure of a table is resolved
// fully, once for each distinct closureState.
type freezer struct {
	s *Store
	// tables maps a table state to its closure's full blob names, sorted.
	tables    map[closureState][]string
	snapshots map[historyRef]frozen
	// pins caches what each registration's root manifest and root snapshot protect.
	pins map[pinKey]pinned
	// held counts the names tables and pins hold.
	held int
}

// pinKey is every field of a registration's root manifest and root snapshot references, so a registration reuses a
// cached freeze only when it names exactly the references that freeze checked.
type pinKey struct {
	manifest, manifestSHA string
	root, rootSHA, rootID string
	sequence              uint64
}

// pinKeyOf is the pinKey of registration g's root references.
func pinKeyOf(g *storage.Registration) pinKey {
	m, r := g.GetRootManifest(), g.GetRootSnapshot()
	return pinKey{
		manifest: m.GetLocation(), manifestSHA: m.GetSha256(),
		root: r.GetLocation(), rootSHA: r.GetSha256(), rootID: r.GetSnapshotId(), sequence: r.GetSequence(),
	}
}

// frozen is a frozen snapshot: its stored reference and its tables' states.
type frozen struct {
	ref    *storage.SnapshotRef
	tables []closureState
}

// pinned is what a registration's root snapshot and root manifest protect.
type pinned struct {
	snapshots []historyRef
	objects   []*storage.Object
	// names are objects' full blob names.
	names    []string
	prefixes []string
}

// closureState binds the native resolver's table identity, managed path and metadata. For indexed tables it also
// binds the semantic constraint definitions and index descriptors against which the resolver checks each manifest.
type closureState struct {
	name                 model.TableName
	id                   model.TableID
	metadata             model.ObjectRef
	constraints, indexes string
}

// closureKey derives the identity for reusing a resolved closure within one pass over decoded catalog snapshots.
func closureKey(ctx context.Context, t *model.ImTable) (closureState, error) {
	k := closureState{name: t.GetName(), id: t.GetID(), metadata: t.GetMetadata()}
	if t.GetIndexes().Len() != 0 {
		s, _, err := tableState(ctx, t)
		if err != nil {
			return closureState{}, codecError(ctx, errors.CatStorage, errors.TypeCorruptMetadata, err)
		}
		k.constraints, k.indexes = s.ConstraintsSha256, s.IndexDescriptorsSha256
	}
	return k, nil
}

// snapshot freezes a verified snapshot and resolves each newly encountered table state using the table record
// from that snapshot, without rebuilding an index of all tables for each resolution.
func (fz *freezer) snapshot(ctx context.Context, snapshot model.ImCatalogSnapshot, digest model.Digest) error {
	key := historyRefOf(&snapshot, digest)
	if _, ok := fz.snapshots[key]; ok {
		return nil
	}
	if len(fz.snapshots) >= maxGCRoots {
		return exhausted(ctx, "garbage collection freezes more than %d snapshots", maxGCRoots)
	}
	var states []closureState
	for _, t := range snapshot.GetTables().All() {
		state, err := closureKey(ctx, &t)
		if err != nil {
			return err
		}
		if _, ok := fz.tables[state]; !ok {
			c, err := fz.s.resolveTables(ctx, snapshot, nil, []model.ImTable{t})
			if err != nil {
				return err
			}
			if fz.held += len(c.names); fz.held > maxGCNames {
				return exhausted(ctx, "garbage collection roots hold more than %d objects", maxGCNames)
			}
			fz.tables[state] = c.names
		}
		states = append(states, state)
	}
	fz.snapshots[key] = frozen{ref: fz.s.snapshotRef(&snapshot, digest), tables: states}
	return nil
}

// root freezes the snapshot a registration references, reading and checking it unless it is frozen already.
func (fz *freezer) root(ctx context.Context, ref *storage.SnapshotRef) (historyRef, error) {
	loc, err := snapshotRefOf(ctx, ref)
	if err != nil {
		return historyRef{}, err
	}
	id, err := storedID[model.SnapshotID](ctx, "registration root snapshot ID", ref.GetSnapshotId())
	if err != nil {
		return historyRef{}, err
	}
	key := historyRef{id: id, digest: loc.Digest, sequence: ref.GetSequence()}
	// A frozen snapshot's stored reference has its canonical location; another location is read and refused.
	if f, ok := fz.snapshots[key]; ok && f.ref.GetLocation() == ref.GetLocation() {
		return key, nil
	}
	snapshot, err := fz.s.readSnapshot(ctx, "registration root snapshot", key.id, loc)
	if err != nil {
		return historyRef{}, err
	}
	if snapshot.GetSequence() != key.sequence {
		return historyRef{}, corrupt(ctx, "registration root snapshot %s is at sequence %d, not %d", key.id, snapshot.GetSequence(), key.sequence)
	}
	return key, fz.snapshot(ctx, snapshot, loc.Digest)
}

// registration freezes what a registration's root snapshot and root manifest protect: their snapshots whole, the
// manifest's exact objects and its output prefixes. Its decoded object inventory is retained read-only, and
// must fit the remaining name budget before any object names are collected. The caller adds registration prefixes.
func (fz *freezer) registration(ctx context.Context, g *storage.Registration) (pinned, error) {
	key := pinKeyOf(g)
	if p, ok := fz.pins[key]; ok {
		return p, nil
	}
	manifest, err := storageRef(ctx, g.GetRootManifest())
	if err != nil {
		return pinned{}, err
	}
	record := &storage.RootsRecord{}
	if _, err := fz.s.readRefRecord(ctx, "registration root manifest", manifest, rootsName(digestText(manifest.Digest)), record); err != nil {
		return pinned{}, err
	}
	var p pinned
	for _, ref := range append([]*storage.SnapshotRef{g.GetRootSnapshot()}, record.GetSnapshots()...) {
		root, err := fz.root(ctx, ref)
		if err != nil {
			return pinned{}, err
		}
		p.snapshots = append(p.snapshots, root)
	}
	p.objects = record.GetObjects()
	if len(p.objects) > maxGCNames-fz.held {
		return pinned{}, exhausted(ctx, "garbage collection roots hold more than %d objects", maxGCNames)
	}
	p.names = make([]string, 0, len(p.objects))
	for _, o := range p.objects {
		rel, ok := fz.s.layout.relative(o.GetLocation())
		if !ok {
			return pinned{}, corrupt(ctx, "registration root manifest %s has object %s outside the catalog's scope", manifest.Location, o.GetLocation())
		}
		p.names = append(p.names, fz.s.layout.name(rel))
	}
	fz.held += len(p.names)
	p.prefixes = record.GetOutputPrefixes()
	fz.pins[key] = p
	return p, nil
}

// frozenRoots collects each selected frozen snapshot once, without merging conflicting versions of the same ID.
type frozenRoots map[historyRef]struct{}

// manifest returns the stored references of the frozen roots, sorted by snapshot ID. A snapshot ID frozen with two
// digests or sequences is corruption.
func (fz *freezer) manifest(ctx context.Context, roots frozenRoots) ([]*storage.SnapshotRef, error) {
	refs := make([]*storage.SnapshotRef, 0, len(roots))
	for r := range roots {
		refs = append(refs, fz.snapshots[r].ref)
	}
	slices.SortFunc(refs, func(a, b *storage.SnapshotRef) int { return strings.Compare(a.GetSnapshotId(), b.GetSnapshotId()) })
	for i := 1; i < len(refs); i++ {
		if id := refs[i].GetSnapshotId(); id == refs[i-1].GetSnapshotId() {
			return nil, corrupt(ctx, "snapshot %s is referenced with two digests or sequences", id)
		}
	}
	if len(refs) > maxGCRoots {
		return nil, exhausted(ctx, "garbage collection freezes more than %d snapshots", maxGCRoots)
	}
	return refs, nil
}

// names returns a read-only sorted union of the protected blob names. With only one distinct table state and no extra
// names it borrows the freezer's already sorted, distinct closure; merging never mutates a cached closure or extra.
// It samples cancellation while visiting table states and returns no inventory on observed cancellation. A sort
// already in progress is not interrupted.
func (fz *freezer) names(ctx context.Context, roots frozenRoots, extra []string) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, contextError(ctx, err)
	}
	seen := map[closureState][]string{}
	n := len(extra)
	var only []string
	visited := 0
	for r := range roots {
		for _, state := range fz.snapshots[r].tables {
			visited++
			if visited%cancelEvery == 0 {
				if err := ctx.Err(); err != nil {
					return nil, contextError(ctx, err)
				}
			}
			if _, ok := seen[state]; !ok {
				only = fz.tables[state]
				seen[state] = only
				n += len(only)
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, contextError(ctx, err)
	}
	if len(extra) == 0 && len(seen) == 1 {
		return only, nil
	}
	names := slices.Grow([]string(nil), n)
	names = append(names, extra...)
	for _, closure := range seen {
		names = append(names, closure...)
	}
	if err := ctx.Err(); err != nil {
		return nil, contextError(ctx, err)
	}
	slices.Sort(names)
	names = slices.Compact(names)
	if err := ctx.Err(); err != nil {
		return nil, contextError(ctx, err)
	}
	return names, nil
}

// checkGCPrefixes requires every protected directory to lie in the configured scope and leave room for a child Blob.
// Prefixes are full Blob names, not az:// locations. A leading slash after the scope boundary cannot name a
// child through the scoped Blob client. Prefixes are never cleaned or reinterpreted under another scope.
func (s *Store) checkGCPrefixes(ctx context.Context, prefixes []string) error {
	for _, prefix := range prefixes {
		dir, ok := strings.CutSuffix(prefix, "/")
		rel, scoped := strings.CutPrefix(prefix, s.layout.base)
		if !ok || dir == "" || !scoped || strings.HasPrefix(rel, "/") || blobname.Prefix(dir) != nil {
			return corrupt(ctx, "invalid protected Blob prefix %q for the catalog scope", prefix)
		}
	}
	return nil
}

// sealed reads and checks the plan a registry reference names. It validates every candidate's ETag, retaining
// the ETags only when a pending completion needs them for conditional deletion. The registry must have advanced.
// The manifest must fit the freeze inventory bound and include the exact freeze snapshot. Every root snapshot
// must name its own catalog location, and no explicit object or scoped, addressable output prefix may cover a candidate.
// This checks stored evidence without reconstructing the historical snapshot closures.
func (s *Store) sealed(ctx context.Context, ref *storage.SweepReference, rev uint64, needETags bool) (DeletionFence, []blob.ETag, error) {
	id := ref.GetSweepId()
	plan, err := s.sweep(ctx, ref)
	if err != nil {
		return DeletionFence{}, nil, err
	}
	if plan.record.GetRegistryRevision() >= rev {
		return DeletionFence{}, nil, corrupt(ctx, "sweep %s's registry has not advanced past its freeze revision", id)
	}
	rootsRef, err := storageRef(ctx, plan.record.GetRootsManifest())
	if err != nil {
		return DeletionFence{}, nil, err
	}
	roots := &storage.RootsRecord{}
	if _, err := s.readRefRecord(ctx, "sweep roots", rootsRef, rootsName(digestText(rootsRef.Digest)), roots); err != nil {
		return DeletionFence{}, nil, err
	}
	if n := len(roots.GetSnapshots()); n > maxGCRoots {
		return DeletionFence{}, nil, corrupt(ctx, "sweep %s names %d root snapshots, more than the freeze limit %d", id, n, maxGCRoots)
	}
	foundHead := false
	for _, root := range roots.GetSnapshots() {
		snapshot, err := storedID[model.SnapshotID](ctx, "sweep root snapshot", root.GetSnapshotId())
		if err != nil {
			return DeletionFence{}, nil, err
		}
		if root.GetLocation() != s.layout.location(snapshotName(snapshot)) {
			return DeletionFence{}, nil, corrupt(ctx, "sweep %s's root snapshot %s does not name its catalog location", id, snapshot)
		}
		foundHead = foundHead || proto.Equal(root, plan.record.GetFreezeSnapshot())
	}
	if !foundHead {
		return DeletionFence{}, nil, corrupt(ctx, "sweep %s's roots omit its freeze snapshot", id)
	}
	list := plan.list.GetCandidates()
	objects := make([]model.ObjectRef, 0, len(list))
	var etags []blob.ETag
	if needETags {
		etags = make([]blob.ETag, 0, len(list))
	}
	var names []string
	if len(roots.GetObjects()) != 0 || len(roots.GetOutputPrefixes()) != 0 {
		names = make([]string, 0, len(list))
	}
	for _, c := range list {
		rel, object, err := s.sealedCandidate(ctx, id, c)
		if err != nil {
			return DeletionFence{}, nil, err
		}
		objects = append(objects, object)
		if needETags {
			etags = append(etags, blob.ETag(c.GetEtag()))
		}
		if names != nil {
			names = append(names, rel)
		}
	}
	slices.Sort(names)
	for _, o := range roots.GetObjects() {
		rel, ok := s.layout.relative(o.GetLocation())
		if !ok {
			return DeletionFence{}, nil, corrupt(ctx, "sweep %s's root object is outside the catalog scope", id)
		}
		if _, found := slices.BinarySearch(names, rel); found {
			return DeletionFence{}, nil, corrupt(ctx, "sweep %s would delete root object %s", id, o.GetLocation())
		}
	}
	if err := s.checkGCPrefixes(ctx, roots.GetOutputPrefixes()); err != nil {
		return DeletionFence{}, nil, err
	}
	for _, prefix := range roots.GetOutputPrefixes() {
		rel, _ := strings.CutPrefix(prefix, s.layout.base) // checkGCPrefixes verified the common scope.
		if i, _ := slices.BinarySearch(names, rel); i < len(names) && strings.HasPrefix(names[i], rel) {
			return DeletionFence{}, nil, corrupt(ctx, "sweep %s would delete an object under protected prefix %s", id, prefix)
		}
	}
	return DeletionFence{ID: id, Objects: immutable.NewSlice(objects), Digest: plan.ref.Digest}, etags, nil
}

// sealedCandidate checks the stored object's scope, name, role, reason, size, digest and conditional-delete ETag.
// The relative name and reference describe the sealed observation, not the current Blob state.
func (s *Store) sealedCandidate(ctx context.Context, id string, c *storage.Candidate) (string, model.ObjectRef, error) {
	o := c.GetObject()
	rel, ok := s.layout.relative(o.GetLocation())
	if !ok {
		return "", model.ObjectRef{}, corrupt(ctx, "sweep %s's candidate %s is not in the catalog's scope", id, o.GetLocation())
	}
	role, ok := managedRole(rel)
	reason := storage.CandidateReason_CANDIDATE_REASON_UNREFERENCED
	if !ok {
		_, _, ok = resultOf(rel)
		role, reason = storage.ObjectRole_OBJECT_ROLE_RESULT, storage.CandidateReason_CANDIDATE_REASON_RESULT_EXPIRED
	}
	switch {
	case !blob.ETag(c.GetEtag()).Valid():
		return "", model.ObjectRef{}, corrupt(ctx, "sweep %s's candidate %s has no strong ETag", id, o.GetLocation())
	case !ok || role != o.GetRole():
		return "", model.ObjectRef{}, corrupt(ctx, "sweep %s's candidate %s is not a collectible object of role %v", id, o.GetLocation(), o.GetRole())
	case c.GetReason() != reason:
		return "", model.ObjectRef{}, corrupt(ctx, "sweep %s's candidate %s has reason %v", id, o.GetLocation(), c.GetReason())
	case o.GetByteLength() > math.MaxInt64:
		return "", model.ObjectRef{}, corrupt(ctx, "sweep %s's candidate %s has length %d", id, o.GetLocation(), o.GetByteLength())
	}
	digest, err := digestOf(ctx, o.GetSha256())
	if err != nil {
		return "", model.ObjectRef{}, err
	}
	return rel, model.ObjectRef{Location: o.GetLocation(), Digest: digest, Size: int64(o.GetByteLength())}, nil
}

// pendingSweeps counts registry plans that still occupy a seal slot, excluding completed history.
func pendingSweeps(record *storage.LifetimesRecord) int {
	n := 0
	for _, ref := range record.GetSweeps() {
		if ref.GetState() != storage.SweepState_SWEEP_STATE_COMPLETE {
			n++
		}
	}
	return n
}

// lifetimes reads the registry under the lifetime gate, so no registry write an earlier holder left ambiguous can
// still apply. Recovery refuses more pending seals than admission can create, before opening any plan.
func (s *Store) lifetimes(ctx context.Context) (_ *storage.LifetimesRecord, err error) {
	sec, err := s.enter(ctx, false)
	if err != nil {
		return nil, err
	}
	defer sec.finish(ctx, &err)
	r, err := sec.registry()
	if err != nil {
		return nil, err
	}
	if n := pendingSweeps(r.record); n > maxSealedPlans {
		return nil, corrupt(ctx, "registry contains %d pending sweeps, more than the seal limit %d", n, maxSealedPlans)
	}
	return r.record, nil
}

// sweepRef requires the observed registry to name a sealed or complete plan for id.
func sweepRef(ctx context.Context, record *storage.LifetimesRecord, id string) (*storage.SweepReference, error) {
	ref := sweepOf(record, id)
	switch {
	case ref == nil:
		return nil, errors.E(ctx, errors.CatCatalog, errors.TypeNotFound,
			errors.Join(fmt.Errorf("no sweep plan %s is sealed", id), errors.ErrPermanent))
	case ref.GetState() != storage.SweepState_SWEEP_STATE_SEALED && ref.GetState() != storage.SweepState_SWEEP_STATE_COMPLETE:
		return nil, corrupt(ctx, "sweep %s has unknown state %v", id, ref.GetState())
	}
	return ref, nil
}

func sweepOf(record *storage.LifetimesRecord, id string) *storage.SweepReference {
	for _, ref := range record.GetSweeps() {
		if ref.GetSweepId() == id {
			return ref
		}
	}
	return nil
}

// complete runs CompleteDeletion under the worker lease w, renewing it before each delete and before recording the
// plan complete; every request is bounded by ctx and by w's latest certain span. keep reports that a registry write
// may still apply.
func (s *Store) complete(ctx context.Context, w *held, handle DeletionFence) (bool, error) {
	var (
		ref      *storage.SweepReference
		fence    DeletionFence
		etags    []blob.ETag
		revision uint64
	)
	err := s.bounded(ctx, *w, func(ctx context.Context) error {
		record, err := s.lifetimes(ctx)
		if err != nil {
			return err
		}
		revision = record.GetRevision()
		if ref, err = sweepRef(ctx, record, handle.ID); err != nil {
			return err
		}
		fence, etags, err = s.sealed(ctx, ref, revision, ref.GetState() != storage.SweepState_SWEEP_STATE_COMPLETE)
		return err
	})
	if err != nil {
		return false, err
	}
	if handle.Digest != fence.Digest || !equalSlices(handle.Objects, fence.Objects) {
		return false, errors.ErrInvalidArgument(ctx, fmt.Errorf("deletion fence %s does not match its sealed plan", handle.ID))
	}
	if ref.GetState() == storage.SweepState_SWEEP_STATE_COMPLETE {
		return false, nil
	}
	if revision == math.MaxUint64 {
		return false, unsupported(ctx, "lifetime registry cannot record deletion completion")
	}
	for i, o := range fence.Objects.All() {
		if err := s.renew(ctx, w); err != nil {
			return false, err
		}
		if err := s.bounded(ctx, *w, func(ctx context.Context) error { return s.erase(ctx, handle.ID, o, etags[i]) }); err != nil {
			return false, err
		}
	}
	if err := s.renew(ctx, w); err != nil {
		return false, err
	}
	keep := false
	err = s.bounded(ctx, *w, func(ctx context.Context) error {
		var err error
		keep, err = s.finish(ctx, ref)
		return err
	})
	return keep, err
}

// erase deletes a sealed candidate of sweep id only if it still has its sealed ETag, sending one conditional Delete and
// no other request. Only the Delete's direct missing-object rejection, which [blob.MissingObject] recognizes, shows the
// candidate already gone, which is complete. Any other NotFound, such as a missing container, a NotFound without that
// response or one joined with an independent failure, establishes no absence: it returns TemporaryUnavailable joined
// with the original error, which errors.Is and errors.As still reach, permanent only if the original's own
// classification is, so a joined cleanup's permanence does not stop a retry. A direct ConditionNotMet rejects the
// sealed version condition; a lease conflict or unqualified precondition failure is not evidence of corruption.
// Only an acknowledged delete counts the object and its sealed logical size. Direct missing-object replies count separately.
func (s *Store) erase(ctx context.Context, id string, o model.ObjectRef, etag blob.ETag) error {
	err := s.control.Delete(ctx, o.Location, etag)
	switch kindOf(err) {
	case errors.TypeUnknown:
		switch {
		case err == nil:
			s.deletedObjects.Add(ctx, 1)
			s.deletedBytes.Add(ctx, o.Size)
			return nil
		case ctx.Err() != nil:
			return contextError(ctx, err)
		}
		return unavailable(ctx, "deleting %s: %w", o.Location, err)
	case errors.TypeNotFound:
		if blob.MissingObject(err) {
			s.absentReplies.Add(ctx, 1)
			return nil
		}
	case errors.TypePreconditionFailed:
		if blob.ConditionNotMet(err) {
			return errors.Join(corrupt(ctx, "sweep %s's candidate %s failed its sealed ETag condition", id, o.Location), err)
		}
	default:
		return err
	}
	return unconfirmed(ctx, err, "cannot confirm deletion of sweep %s's candidate %s", id, o.Location)
}

// finish records a plan complete under a fresh lifetime gate, keeping its reference. keep reports that the registry
// write may still apply.
func (s *Store) finish(ctx context.Context, want *storage.SweepReference) (_ bool, err error) {
	sec, err := s.enter(ctx, false)
	if err != nil {
		return false, err
	}
	defer sec.finish(ctx, &err)
	r, err := sec.registry()
	if err != nil {
		return false, err
	}
	ref := sweepOf(r.record, want.GetSweepId())
	switch {
	case ref == nil || ref.GetPlanLocation() != want.GetPlanLocation() || ref.GetPlanSha256() != want.GetPlanSha256():
		return false, corrupt(ctx, "the registry's reference to sweep %s changed during its completion", want.GetSweepId())
	case ref.GetState() == storage.SweepState_SWEEP_STATE_COMPLETE:
		return false, nil
	}
	ref.State = storage.SweepState_SWEEP_STATE_COMPLETE
	err = sec.saveRegistry(&r, anchor)
	return sec.outstanding, err
}
