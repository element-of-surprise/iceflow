// Package catalog owns publication, durable outcome evidence, and lifetime fencing.
package catalog

import (
	"fmt"
	"time"

	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/values/immutable"
	"go.opentelemetry.io/otel/metric"
)

// View pairs an authenticated catalog snapshot with the current pointer and ETag used to read or admit it.
// The snapshot is that pointer's version or, for a historical pin, a verified ancestor.
type View struct {
	Pointer  model.CurrentPointer
	Snapshot model.ImCatalogSnapshot
	ETag     blob.ETag
}

// Scope is the catalog's Azure account, container and configured Blob-name prefix. It must name the same container
// and prefix as the Store; the account is a trusted composition precondition the catalog binds into every identity
// and authorization but cannot observe through the Store.
type Scope struct {
	Account   string
	Container string
	// Prefix is empty or segments without a leading or trailing slash; internal empty segments are kept.
	Prefix string
}

// Retention is the catalog's retention policy.
type Retention struct {
	// History is the time-travel window within which a superseded snapshot may still be pinned.
	History time.Duration
	// ResultPayload is how long a transaction's result payload is kept.
	ResultPayload time.Duration
	// OrphanGrace is the minimum age of an unreferenced object before garbage collection may consider it.
	OrphanGrace time.Duration
}

// ExecutionPlan is a frozen command's admitted plan. Sources the principal reads remain separate from Sets, which
// also include the tables integrity checks and cascades read or write.
type ExecutionPlan struct {
	// Sets are the effective read and write sets and each effective table's prospective constraint-set digest.
	Sets model.EffectiveSets
	// Bindings maps every table name the plan reads, writes or creates to its stable table UUID. A name absent from
	// the base snapshot is a provisional create that the command must create.
	Bindings immutable.Map[model.TableName, model.TableID]
	// ConstraintGraph is the H_sem(constraint_graph) digest of the prospective final constraint graph.
	ConstraintGraph model.Digest
	// RestoreRoots are historical snapshots a restore reads; each is protected with the base.
	RestoreRoots immutable.Slice[model.SnapshotID]
}

// CatalogState is a complete candidate logical catalog. The catalog constructs every identity, parent, sequence,
// time and hash field of the snapshot that would publish it.
type CatalogState struct {
	Tables          immutable.Map[model.TableName, model.ImTable]
	CreateGrants    immutable.Slice[model.NamespaceGrant]
	Generation      model.GenerationID
	GenerationProof model.ObjectRef
}

// GenesisArgs explicitly bootstraps an empty catalog from an uploaded, authorized genesis generation.
type GenesisArgs struct {
	// Authorization references the immutable control/genesis/<authorization-id>.pb record.
	Authorization model.ObjectRef
	// Generation references the immutable control/generations/<generation>/<sha256>.pb record it authorizes.
	Generation model.ObjectRef
	// Snapshot is the non-nil UUID of the genesis snapshot to create. It is never reused: an existing
	// object under that name, from any earlier attempt, fails the bootstrap closed.
	Snapshot model.SnapshotID
}

// IdentityArgs binds a request and its digest to an admitted execution deadline. Identify records the binding durably
// as the frozen command's transaction identity.
type IdentityArgs struct {
	Command model.FrozenCommand
	// Credential is the caller's fresh credential; the catalog authenticates it and requires the command's principal.
	// It is never stored or logged.
	Credential auth.Credential
	// Deadline is the admitted deadline, no later than the command's requested deadline.
	Deadline time.Time
}

// Identity identifies a durable transaction and its active or latest attempt.
type Identity struct {
	Transaction model.TransactionID
	// Attempt is the active attempt, or else the latest attempt, of an existing identity; it is zero when the
	// identity has no attempt.
	Attempt model.AttemptID
	// Digest is the request digest.
	Digest model.Digest
	// Deadline is the admitted deadline the identity record holds.
	Deadline time.Time
	// Existing reports that the call did not prove it created the identity record: the record already existed, or a
	// read-back found it after this call's own create went unanswered or was rejected.
	Existing bool
	// Kind is the request kind.
	Kind string
	// Mode is the execution mode.
	Mode model.ExecutionMode
	// Record references the immutable identity record.
	Record model.ObjectRef
}

// ReserveArgs reserves the publication lane for a new attempt of a publication identity.
type ReserveArgs struct {
	Identity Identity
	Command  model.FrozenCommand
	// Credential is the caller's fresh credential.
	Credential auth.Credential
	// Deadline is the reservation's hard deadline, no later than the identity's admitted deadline.
	Deadline time.Time
}

// PinKind is the kind of lifetime registration Pin admits.
type PinKind uint8

const (
	// PinUnknown is the invalid zero PinKind.
	PinUnknown PinKind = iota
	// PinCursor is an ordinary reader without a transaction attempt.
	PinCursor
	// PinDurableRead is a read-only transaction attempt, which Pin allocates.
	PinDurableRead
	// PinWriter is the reserved attempt of a publication transaction.
	PinWriter
)

// PinArgs selects a snapshot and the lifetime protection required by a reader or writer. Pin admits that protection as
// a lifetime registration on the authenticated snapshot.
type PinArgs struct {
	Kind PinKind
	// Snapshot selects a historical snapshot of the current ancestry for a cursor; the zero SnapshotID pins the current
	// snapshot. Durable reads and writers always pin the current snapshot.
	Snapshot model.SnapshotID
	// Deadline is the registration's hard deadline.
	Deadline time.Time
	// Credential is the caller's fresh credential.
	Credential auth.Credential
	// Principal is the cursor's principal; a transaction's principal is its command's.
	Principal model.Principal
	// Sources are the tables the principal reads, checked against current READ grants.
	Sources immutable.Slice[model.TableID]
	// Identity, Command and Plan are required for durable reads and writers.
	Identity *Identity
	Command  model.FrozenCommand
	Plan     *ExecutionPlan
	// Reservation is the writer's publication ticket, which must present exactly the facts Reserve issued it with;
	// its ExpiresAt is not compared. Pin does not read it after validation.
	Reservation *model.PublicationTicket
}

// Pinned is an admitted registration and the authenticated view it protects. View's Pointer and ETag are the current
// pointer the admission was checked against; its Snapshot is the pinned snapshot, which for a historical cursor is
// that pointer's retained ancestor.
type Pinned struct {
	View         View
	Registration model.Registration
}

// ReleaseArgs ends a registration.
type ReleaseArgs struct {
	Registration model.Registration
	// Cause is why a durable read or writer stopped before a terminal outcome. It is recorded as the typed reason of
	// the read failure or of a fenced uncommitted outcome, and it is required in exactly those cases.
	Cause error
}

// UploadArgs records the exact typed object an attempt intends to upload, before any of its bytes are sent.
type UploadArgs struct {
	Registration model.Registration
	Object       ClosureObject
}

// PreparedArgs supplies a transaction's protected snapshot, changes, results, and validation evidence. Prepare
// prepares a publication proposal from them.
type PreparedArgs struct {
	Identity    Identity
	Command     model.FrozenCommand
	Pin         Pinned
	Reservation model.PublicationTicket
	Plan        ExecutionPlan
	Candidate   CatalogState
	Inventory   model.ObjectRef
	Validation  model.ObjectRef
	Result      immutable.Slice[model.Batch]
}

// CommitArgs supplies a prepared proposal to install. Its base version and its publication protection are those the
// attempt's durable intent records: Commit reloads them, and every other authoritative input, from durable records.
type CommitArgs struct {
	Proposal   model.PreparedProposal
	Command    model.FrozenCommand
	Credential auth.Credential
}

// CompleteReadArgs records a durable read's result.
type CompleteReadArgs struct {
	Identity Identity
	Command  model.FrozenCommand
	Pin      Pinned
	Result   immutable.Slice[model.Batch]
}

// DeletionFence identifies a sealed set of objects authorized for conditional deletion. It is a sealed deletion plan.
type DeletionFence struct {
	ID      string
	Objects immutable.Slice[model.ObjectRef]
	Digest  model.Digest
}

// LookupArgs looks up the outcome of a transaction by idempotency key. The catalog authenticates Credential fresh; the
// proven principal must be Principal, whose outcomes are looked up, or administer it.
type LookupArgs struct {
	// Credential is the caller's fresh credential. It is never stored or logged.
	Credential auth.Credential
	// ExpectedCaller, when nonzero, must equal the principal proved by Credential even for an administrator.
	// Continuations of an authenticated command use its bound principal here; standalone lookups may omit it.
	ExpectedCaller model.Principal
	// Principal is the principal whose idempotency key is looked up.
	Principal model.Principal
	Key       string
	// OutcomeOnly asks for the verified outcome or read completion alone: stored result rows are neither read nor
	// authorized. Otherwise the lookup also asks to replay stored rows, which v1 cannot authorize, so until they have
	// certainly expired it returns the verified receipt with a permanent UnsupportedOperation error.
	OutcomeOnly bool
}

// Catalog reads snapshot versions, publishes proposals, and resolves transaction outcomes. It is the authenticated
// catalog surface.
type Catalog interface {
	Current(context.Context) (View, error)
	At(context.Context, model.SnapshotID) (model.ImCatalogSnapshot, error)
	Commit(context.Context, CommitArgs) (model.TransactionResult, error)
	ResolveTransaction(context.Context, model.TransactionID) (model.TransactionResult, error)
}

// Repository extends publication with durable admission, read completion, and lifetime protection.
type Repository interface {
	Catalog
	Bootstrap(context.Context, GenesisArgs) (View, error)
	Identify(context.Context, IdentityArgs) (Identity, error)
	Lookup(context.Context, LookupArgs) (model.Receipt, error)
	// Replay checks an exact recorded command without starting an attempt. See [Store.Replay].
	Replay(context.Context, auth.Credential, model.FrozenCommand) (model.Receipt, bool, error)
	Reserve(context.Context, ReserveArgs) (model.PublicationTicket, error)
	RenewReservation(context.Context, model.PublicationTicket) (model.PublicationTicket, error)
	ReleaseReservation(context.Context, model.PublicationTicket) error
	Pin(context.Context, PinArgs) (Pinned, error)
	// PinWriterAt applies the ordinary writer pin checks on the supplied exact base, without a fallback to Pin.
	PinWriterAt(context.Context, PinArgs, View) (Pinned, error)
	Renew(context.Context, model.Registration) (model.Registration, error)
	Release(context.Context, ReleaseArgs) error
	RecordUpload(context.Context, UploadArgs) error
	Prepare(context.Context, PreparedArgs) (model.PreparedProposal, error)
	CompleteRead(context.Context, CompleteReadArgs) (model.Receipt, error)
	// DiscoverManagedOutputs nominates canonical table outputs without deciding reachability.
	DiscoverManagedOutputs(context.Context, int) (immutable.Slice[model.ObjectRef], error)
	// DiscoverNamespaceOutputs nominates managed files under one literal namespace, including absent tables.
	DiscoverNamespaceOutputs(context.Context, string, int) (immutable.Slice[model.ObjectRef], error)
	// DiscoverTablePrefix nominates managed files under an exact namespace and a literal table-name prefix.
	DiscoverTablePrefix(context.Context, string, string, int) (immutable.Slice[model.ObjectRef], error)
	// DiscoverNamespacePrefix nominates managed files across namespaces sharing a literal name prefix.
	DiscoverNamespacePrefix(context.Context, string, int) (immutable.Slice[model.ObjectRef], error)
	// RecentTableNames inventories distinct scheduling hints in a bounded window of current catalog ancestry.
	RecentTableNames(context.Context, int, int) (immutable.Slice[model.TableName], error)
	// DiscoverResultPayloads nominates canonical attempt results without deciding expiry.
	DiscoverResultPayloads(context.Context, int) (immutable.Slice[model.ObjectRef], error)
	// DiscoverTablePartition nominates managed outputs in one table and transaction-ID prefix.
	DiscoverTablePartition(context.Context, model.TableName, string, int) (immutable.Slice[model.ObjectRef], error)
	// DiscoverOutputs nominates managed table files in one exact attempt directory. It does not determine liveness.
	DiscoverOutputs(context.Context, OutputDirectory, int) (immutable.Slice[model.ObjectRef], error)
	// DiscoverResultPartition nominates canonical result payloads in one transaction-ID prefix.
	DiscoverResultPartition(context.Context, string, int) (immutable.Slice[model.ObjectRef], error)
	// DiscoverAttemptResult nominates at most the exact attempt's canonical payload, not its control records.
	DiscoverAttemptResult(context.Context, model.AttemptKey, int) (immutable.Slice[model.ObjectRef], error)
	FenceDeletion(context.Context, immutable.Slice[model.ObjectRef]) (DeletionFence, error)
	// SealedDeletions lists the sealed deletion plans that are not yet complete, for recovery after a crash.
	SealedDeletions(context.Context) (immutable.Slice[DeletionFence], error)
	// CompleteDeletion deletes a sealed plan's candidates and records the plan complete.
	CompleteDeletion(context.Context, DeletionFence) error
	Close(context.Context) error
}

// NewArgs configures the Blob store, capacity limits, and timing policies of a catalog. Every field is required.
type NewArgs struct {
	Scope        Scope
	Incarnation  string
	Dependencies Dependencies
	Retention    Retention
	// Readers and Writers bound live reader and writer registrations in the cluster-wide lifetime registry.
	Readers int
	Writers int
	// PublicationQueue bounds this process's requests waiting for the publication lane.
	PublicationQueue int
	// ResultRows and ResultBytes bound one durable result payload.
	ResultRows  int64
	ResultBytes int64
	// RetainedControlBytes is the ceiling for permanently retained control evidence.
	RetainedControlBytes int64
	// ClockPolicy bounds what the catalog may conclude about the Blob server's clock.
	ClockPolicy ClockPolicy
	// PairedSection is the local time budget of one section holding the lifetime gate and the current-pointer lease.
	// It must certainly end before the nonrenewed gate lease does.
	PairedSection time.Duration
	// MaximumLifetime is the hard maximum lifetime of a registration or reservation.
	MaximumLifetime time.Duration
	// PublicationWait bounds how long a request waits for the publication lane.
	PublicationWait time.Duration
}

func (a NewArgs) validate() error {
	if err := a.ClockPolicy.validate(); err != nil {
		return err
	}
	gate, err := localWithin(gateLease, a.ClockPolicy.MaxRateErrorPPM)
	if err != nil {
		return err
	}
	switch {
	case a.Incarnation == "" || !canonicalUUID(a.Incarnation):
		return errors.New("Incarnation must be a canonical non-nil UUID")
	case a.Readers <= 0 || a.Writers <= 0 || a.PublicationQueue <= 0:
		return errors.New("Readers, Writers and PublicationQueue must be positive")
	case a.ResultRows <= 0 || a.ResultBytes <= 0 || a.RetainedControlBytes <= 0:
		return errors.New("ResultRows, ResultBytes and RetainedControlBytes must be positive")
	case a.Retention.History <= 0 || a.Retention.ResultPayload <= 0 || a.Retention.OrphanGrace <= 0:
		return errors.New("every Retention duration must be positive")
	case a.PairedSection <= 0 || a.MaximumLifetime <= 0 || a.PublicationWait <= 0:
		return errors.New("PairedSection, MaximumLifetime and PublicationWait must be positive")
	case a.PairedSection >= gate:
		return errors.New("PairedSection must certainly end within the 15 second lifetime gate")
	case a.MaximumLifetime <= 2*a.ClockPolicy.MaxUncertainty:
		return errors.New("MaximumLifetime must exceed twice ClockPolicy.MaxUncertainty")
	}
	if err := a.Scope.Validate(); err != nil {
		return err
	}
	return a.Dependencies.validate()
}

// Store implements catalog operations over Blob storage. It holds no authority across calls: every operation reloads
// the durable records it relies on. Close stops new operations and joins the running ones.
type Store struct {
	chainVerifier
	args  NewArgs
	clock clock
	// headroom is the room a status record must leave for a terminal attempt entry before allocation or preparation.
	headroom int64

	// sealedSweeps counts successful new fence returns, not recoveries or ambiguous registry writes.
	sealedSweeps metric.Int64Counter
	// pendingSeals samples only complete recovery inventories returned by SealedDeletions, including empty ones.
	pendingSeals metric.Int64Histogram
	// discoveryNames samples visited names in complete GC nomination listings, including names ignored by the classifier.
	discoveryNames metric.Int64Histogram
	// discoveryOverflows counts direct visit-limit refusals, not other listing or provider failures.
	discoveryOverflows metric.Int64Counter
	// sealedCandidates counts objects in newly returned deletion fences, not nominations or completed deletes.
	sealedCandidates metric.Int64Counter
	// deletedBytes counts sealed logical bytes only for conditional deletes acknowledged by storage.
	deletedBytes metric.Int64Counter
	// deletedObjects counts those acknowledged conditional deletes, including zero-length candidates.
	deletedObjects metric.Int64Counter
	// absentReplies counts conditional deletes that storage directly rejected because the object was missing.
	absentReplies metric.Int64Counter
	// commitOutcomes counts returned commit observations, including replays, not unique pointer writes.
	commitOutcomes metric.Int64Counter
	// queueRefusals counts reserve calls refused by this Store's waiter limit, before any lane acquisition.
	queueRefusals metric.Int64Counter
	// laneWait measures wall time spent acquiring the lane, including unsuccessful waits, not holding its lease.
	laneWait metric.Float64Histogram
	// gateWait measures acquisition of the lifetime gate, excluding pointer acquisition and time holding the gate.
	gateWait metric.Float64Histogram

	// waiters bounds this process's requests waiting for or holding the publication lane.
	waiters sync.Semaphore

	closed bool
	// detached reports that Close closed the control client.
	detached bool
	active   int
	idle     chan struct{}
	// lanes holds the private lane lease of each ticket this process reserved, with the ticket's issued facts. A later
	// Reserve whose reservation is installed forgets the holds it superseded; see forgetSuperseded.
	lanes map[string]laneHold
	// laneSeq is the sequence number Reserve gives the next hold it inserts into lanes. It is read and advanced only
	// under mu, so a hold's seq is below a value read from it exactly when the hold was inserted before that read.
	laneSeq uint64
	// ticketClaims holds the ID of each ticket whose lane hold a RenewReservation or ReleaseReservation call is
	// managing. It is checked and changed only under mu, which is never held across I/O; see claimTicket.
	ticketClaims map[string]struct{}
	// tombs indexes the candidate names of sealed sweep plans, which are immutable and never removed.
	tombs tombstones
	// history holds the expired and pending frontiers that bound history retention windows.
	history history

	// control is this process's attachment to the scope's control dispatcher, through which it performs all Blob I/O.
	control ControlClient
}

// New validates args and attaches to the scope's control dispatcher. It performs no Blob I/O: control state is
// checked by each operation, and an unbootstrapped catalog rejects everything but Bootstrap. It creates the
// garbage collection and commit observation instruments before attachment; instrument creation failure returns Internal.
// A done context takes precedence over configuration errors and is checked again before the synchronous attachment.
func New(ctx context.Context, args NewArgs) (*Store, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := args.validate(); err != nil {
		return nil, errors.ErrInvalidArgument(ctx, err)
	}
	l := newLayout(args.Scope)
	headroom, err := terminalHeadroom(l)
	if err != nil {
		return nil, errors.E(ctx, errors.CatInternal, errors.TypeInternal, fmt.Errorf("deriving the terminal attempt headroom: %w", err))
	}
	sealedSweeps, err := context.Meter(ctx).Int64Counter("iceflow.gc.sealed_sweeps", metric.WithUnit("{sweep}"),
		metric.WithDescription("New deletion fences successfully returned to callers"))
	if err != nil {
		return nil, errors.E(ctx, errors.CatInternal, errors.TypeInternal, fmt.Errorf("creating GC seal counter: %w", err))
	}
	discoveryNames, err := context.Meter(ctx).Int64Histogram("iceflow.gc.discovery_names", metric.WithUnit("{name}"),
		metric.WithDescription("Visited names per completed managed-output or result discovery listing"))
	if err != nil {
		return nil, errors.E(ctx, errors.CatInternal, errors.TypeInternal, fmt.Errorf("creating GC discovery histogram: %w", err))
	}
	discoveryOverflows, err := context.Meter(ctx).Int64Counter("iceflow.gc.discovery_overflows", metric.WithUnit("{listing}"),
		metric.WithDescription("GC discovery listings refused solely for exceeding their visit limit"))
	if err != nil {
		return nil, errors.E(ctx, errors.CatInternal, errors.TypeInternal, fmt.Errorf("creating GC discovery overflow counter: %w", err))
	}
	pendingSeals, err := context.Meter(ctx).Int64Histogram("iceflow.gc.pending_seals", metric.WithUnit("{sweep}"),
		metric.WithDescription("Pending sealed plans per successfully returned recovery inventory"))
	if err != nil {
		return nil, errors.E(ctx, errors.CatInternal, errors.TypeInternal, fmt.Errorf("creating GC pending seal histogram: %w", err))
	}
	sealedCandidates, err := context.Meter(ctx).Int64Counter("iceflow.gc.sealed_candidates", metric.WithUnit("{object}"),
		metric.WithDescription("Candidates in new deletion fences successfully returned to callers"))
	if err != nil {
		return nil, errors.E(ctx, errors.CatInternal, errors.TypeInternal, fmt.Errorf("creating GC sealed candidate counter: %w", err))
	}
	deletedBytes, err := context.Meter(ctx).Int64Counter("iceflow.gc.deleted_bytes", metric.WithUnit("By"),
		metric.WithDescription("Sealed logical bytes with an acknowledged conditional delete"))
	if err != nil {
		return nil, errors.E(ctx, errors.CatInternal, errors.TypeInternal, fmt.Errorf("creating GC deleted byte counter: %w", err))
	}
	deletedObjects, err := context.Meter(ctx).Int64Counter("iceflow.gc.deleted_objects", metric.WithUnit("{object}"),
		metric.WithDescription("Sealed candidates with an acknowledged conditional delete"))
	if err != nil {
		return nil, errors.E(ctx, errors.CatInternal, errors.TypeInternal, fmt.Errorf("creating GC deleted object counter: %w", err))
	}
	absentReplies, err := context.Meter(ctx).Int64Counter("iceflow.gc.absent_replies", metric.WithUnit("{reply}"),
		metric.WithDescription("Conditional deletes of sealed candidates directly rejected as missing objects"))
	if err != nil {
		return nil, errors.E(ctx, errors.CatInternal, errors.TypeInternal, fmt.Errorf("creating GC absence counter: %w", err))
	}
	commitOutcomes, err := context.Meter(ctx).Int64Counter("iceflow.catalog.commit.outcomes", metric.WithUnit("{observation}"),
		metric.WithDescription("Commit outcomes returned, including observations of prior attempts"))
	if err != nil {
		return nil, errors.E(ctx, errors.CatInternal, errors.TypeInternal, fmt.Errorf("creating commit outcome counter: %w", err))
	}
	queueRefusals, err := context.Meter(ctx).Int64Counter("iceflow.catalog.publication.queue_refusals", metric.WithUnit("{request}"),
		metric.WithDescription("Reserve calls refused because the local publication queue is full"))
	if err != nil {
		return nil, errors.E(ctx, errors.CatInternal, errors.TypeInternal, fmt.Errorf("creating publication queue counter: %w", err))
	}
	laneWait, err := context.Meter(ctx).Float64Histogram("iceflow.catalog.publication.lane_wait", metric.WithUnit("s"),
		metric.WithDescription("Elapsed seconds acquiring the publication lane, including failed waits"))
	if err != nil {
		return nil, errors.E(ctx, errors.CatInternal, errors.TypeInternal, fmt.Errorf("creating publication lane histogram: %w", err))
	}
	gateWait, err := context.Meter(ctx).Float64Histogram("iceflow.catalog.lifetime.gate_wait", metric.WithUnit("s"),
		metric.WithDescription("Elapsed seconds acquiring the lifetime gate, including failed waits"))
	if err != nil {
		return nil, errors.E(ctx, errors.CatInternal, errors.TypeInternal, fmt.Errorf("creating lifetime gate histogram: %w", err))
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	control, err := attach(ctx, args)
	if err != nil {
		return nil, err
	}
	return &Store{
		args: args,
		chainVerifier: newChainVerifier(MetadataArgs{Scope: args.Scope, Signatures: args.Dependencies.Signatures,
			Get: control.Get, Clock: args.ClockPolicy}),
		clock:              systemClock(),
		headroom:           headroom,
		sealedSweeps:       sealedSweeps,
		pendingSeals:       pendingSeals,
		discoveryNames:     discoveryNames,
		discoveryOverflows: discoveryOverflows,
		sealedCandidates:   sealedCandidates,
		deletedBytes:       deletedBytes,
		deletedObjects:     deletedObjects,
		absentReplies:      absentReplies,
		commitOutcomes:     commitOutcomes,
		queueRefusals:      queueRefusals,
		laneWait:           laneWait,
		gateWait:           gateWait,
		waiters:            sync.NewSemaphore(args.PublicationQueue),
		lanes:              map[string]laneHold{},
		ticketClaims:       map[string]struct{}{},
		control:            control,
	}, nil
}

// begin registers one running operation, or fails once Close has begun.
func (s *Store) begin(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errors.E(ctx, errors.CatCatalog, errors.TypeTemporaryUnavailable, errors.New("catalog is closed"))
	}
	s.active++
	return nil
}

func (s *Store) end() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.active--
	if s.active == 0 && s.idle != nil {
		close(s.idle)
		s.idle = nil
	}
}

// Close stops new operations, waits for running ones to finish and then closes the control client once. It aborts
// nothing: a holder still releases its registrations and reservations, which otherwise expire, and the dispatcher
// retains every pending effect. It returns ctx's error, leaving the client open, if ctx ends first.
func (s *Store) Close(ctx context.Context) error {
	s.mu.Lock()
	s.closed = true
	if s.active != 0 {
		if s.idle == nil {
			s.idle = make(chan struct{})
		}
		idle := s.idle
		s.mu.Unlock()
		select {
		case <-idle:
		case <-ctx.Done():
			return contextError(ctx, ctx.Err())
		}
		s.mu.Lock()
	}
	if s.detached {
		s.mu.Unlock()
		return nil
	}
	s.detached = true
	s.mu.Unlock()
	return s.control.Close(ctx)
}
