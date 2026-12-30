package catalog

import (
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/model"
)

// ProbeIdentityDigest derives fixture transaction keys for two independent enrollments.
var ProbeIdentityDigest = identityDigest

// ProbeFailureLimit is the v1 encoded terminal-receipt bound, not a writer termination grant.
const ProbeFailureLimit = failureLimit

// ProbeProviderRecordLimit bounds one complete encoded v1 provider record.
const ProbeProviderRecordLimit = slotLimit

// ProbeSlot constructs an independent identity slot over the external package's scripted Blob clients.
func ProbeSlot(cells, targets blob.Store, cell string, scope Scope, tx model.TransactionID) identitySlot {
	return identitySlot{cells: cells, targets: targets, cell: cell, scope: scope, tx: tx}
}

// ProbeBegin exposes the enrollment step to the external fixture only.
var ProbeBegin = identitySlot.begin

// ProbeComplete exposes initial status enrollment to the external fixture only.
var ProbeComplete = identitySlot.complete

// ProbeInspectFirst reports a verified attempt's retained delta and completion envelope without sending it.
func ProbeInspectFirst(p scopeCells, ctx context.Context, w ControlWrite) (int64, int64, error) {
	a, err := p.inspectFirst(ctx, w)
	if err != nil {
		return 0, 0, err
	}
	return int64(len(a.body)) - a.prior, a.completion, nil
}

// ProbeScopePool opens the single provider pool exercised by the external fixture.
func ProbeScopePool(cells, targets blob.Store, root string, scope Scope, capacity int64) scopeCells {
	return scopeCells{cells: cells, targets: targets, root: root, scope: scope, capacity: capacity}
}

// ProbeOpenCell runs the funding and cell provisioning path against the fixture stores.
var ProbeOpenCell = scopeCells.open

// ProbeWriterInsertion compares an external Store fixture's proposal against a freshly loaded pool root.
// The probe never confirms an intent, changes the root or sends the proposal.
func ProbeWriterInsertion(ctx context.Context, p scopeCells, tx model.TransactionID, body []byte) error {
	root, _, _, err := p.load(ctx)
	if err != nil {
		return err
	}
	return p.checkWriterInsertion(ctx, root, tx, body)
}

// ProbeSettleCell exercises the provider's verified allocation settlement.
var ProbeSettleCell = scopeCells.settle

// ProbeWriterTargets returns an observed registry growth requirement, not an admission or funding decision.
func ProbeWriterTargets(ctx context.Context, p scopeCells, tx model.TransactionID, body []byte) (int64, error) {
	cost, err := p.compareWriterTargets(ctx, tx, body)
	return cost.retained.registryNeed, err
}

// ProbeFundingBytes prices the Store fixture's complete request under separate hypothetical registry and status bounds.
func ProbeFundingBytes(ctx context.Context, p scopeCells, w ControlWrite, root int64, registry, status uint32) (int64, error) {
	f, err := p.compareWriterRequest(ctx, w, writerWireLimits{rootBytes: root, registryTag: registry, statusTag: status})
	return f.encoded, err
}

// ProbeWriterStatus compares fixture-supplied bytes to the writer transition without consulting any provider.
func ProbeWriterStatus(ctx context.Context, v *storage.IntentRecord, g *storage.Registration, before, after []byte) error {
	return (writerAdmission{intent: v, row: g, prior: before}).check(ctx, after)
}

// ProbeStatusCAS exposes one conditional target effect to the external Store fixture.
type ProbeStatusCAS struct {
	// Location is the canonical target location.
	Location string
	// Match is the request's original If-Match.
	Match blob.ETag
	// Body holds the exact replacement bytes.
	Body []byte
}

// ProbeWriterContest binds two fixture-captured effects to the installed writer and observed ADMITTING bytes.
func ProbeWriterContest(v *storage.IntentRecord, g *storage.Registration, old []byte, tag blob.ETag, a, f ProbeStatusCAS) writerContest {
	return writerContest{writerAdmission{intent: v, row: g, prior: old}, tag, writerStatusCAS{a.Location, a.Match, a.Body},
		writerStatusCAS{f.Location, f.Match, f.Body}}
}

// ProbeObserveContest checks the requested fixture branch without enrolling a request or settling funding.
var ProbeObserveContest = (*Store).observeContest

// ProbeContestBranch selects one expected exact status in a fixture contest.
type ProbeContestBranch = contestBranch

const (
	// ProbeContestNEW selects the registered writer's transition to NEW.
	ProbeContestNEW = contestNEW
	// ProbeContestFailure selects its competing admission failure.
	ProbeContestFailure = contestFailure
)

// ProbeWriterCleanup sizes a fixture's writer-only removal, later ticket clear and alternative combined release.
func ProbeWriterCleanup(ctx context.Context, before []byte) ([3]int64, error) {
	n, err := writerCleanup(ctx, before)
	return [3]int64{n.remove, n.clear, n.combined}, err
}

// ProbeWriterTerminal projects a local first-writer terminal without observing or authorizing its fence.
var ProbeWriterTerminal = writerTerminalBody

// ProbeCleanupHistory borrows the fixture's separately captured installation evidence.
func ProbeCleanupHistory(w *storage.Registration, t *storage.Reservation) writerCleanupHistory {
	return writerCleanupHistory{w, t}
}

// ProbeCleanupTrace borrows the fixture's cleanup chain and its registry conditions.
type ProbeCleanupTrace struct {
	// Bodies holds the insertion, optional writer removal and proposed replacement.
	Bodies [3][]byte
	// Ticket holds the installation and pre-insertion renewal conditions.
	Ticket []blob.ETag
	// Steps holds the insertion, writer removal or combined clear, and optional ticket-only clear conditions.
	Steps [3]blob.ETag
}

// ProbeObserve compares the fixture's registry history with a single target read.
func (h writerCleanupHistory) ProbeObserve(ctx context.Context, s *Store, trace ProbeCleanupTrace) (cleanupEdit, blob.ETag, error) {
	b, v := trace.Bodies, trace.Steps
	return s.observeWriterCleanup(ctx, writerCleanupTrace{history: h, installed: b[0], removed: b[1], body: b[2],
		ticket: trace.Ticket, insert: v[0], remove: v[1], clear: v[2]})
}

// ProbeCleanupEdit compares a candidate to trusted installation evidence for an external Store fixture.
func ProbeCleanupEdit(ctx context.Context, w *storage.Registration, t *storage.Reservation, prior, body []byte) (cleanupEdit, error) {
	return (writerCleanupHistory{w, t}).classify(ctx, prior, body)
}

const (
	// ProbeWriterRemoval identifies a writer-only registry replacement in external tests.
	ProbeWriterRemoval = removeWriter
	// ProbeTicketClear identifies a ticket-only replacement in external tests.
	ProbeTicketClear = clearWriterTicket
	// ProbeCombinedClear identifies a combined writer and ticket replacement in external tests.
	ProbeCombinedClear = removeWriterAndTicket
)

// ProbeWriterObservation exercises the catalog-sized terminal GET without recording any provider settlement.
func (s *Store) ProbeWriterObservation(ctx context.Context, tx model.TransactionID, tags [3]blob.ETag, start, end []byte) (blob.ETag, error) {
	return s.observeWriterTerminal(ctx, writerTerminalInput{tx: tx, versions: tags, newBody: start, body: end})
}

// ProbeRecoverPool runs one caller-driven recovery pass from the external fixture.
var ProbeRecoverPool = scopeCells.recover

// ProbeReconcileFirst observes one attempt independently of the pool's transaction scan order.
var ProbeReconcileFirst = scopeCells.reconcileFirst

// ProbeInventory reports listed object count and logical bytes through the provider's scoped catalog client.
func ProbeInventory(ctx context.Context, p scopeCells) (int64, int64, error) {
	v, err := p.inventory(ctx)
	return v.objects, v.bytes, err
}

// ProbeIdleInventory lists catalog bytes bracketed by an idle provider pool.
func ProbeIdleInventory(ctx context.Context, p scopeCells) (int64, int64, error) {
	v, err := p.idleInventory(ctx)
	return v.objects, v.bytes, err
}

// ProbeScopeBalance reports retained, pending, reserved, held and free logical bytes in that order.
func ProbeScopeBalance(ctx context.Context, p scopeCells) ([5]int64, error) {
	s, err := p.observe(ctx)
	return [5]int64{s.retained, s.pending, s.reserved, s.held, s.free}, err
}

// ProbeIdentityDomain constructs a fresh process-local admission domain over the fixture pool.
func ProbeIdentityDomain(p scopeCells) *identityDomain { return &identityDomain{pool: p} }

// ProbeAttachIdentity attaches a client without doing I/O.
var ProbeAttachIdentity = (*identityDomain).attach

// ProbeBindDispatch constructs the limited attachment for actual catalog Store contracts only.
var ProbeBindDispatch = (*identityDomain).bind

// ProbeStartIdentity attempts domain recovery.
var ProbeStartIdentity = (*identityDomain).recover

// ProbeIdentityOpen exercises admission through an attached client.
var ProbeIdentityOpen = (*identityClient).open

// ProbeIdentityClose stops the fixture attachment and joins its calls.
var ProbeIdentityClose = (*identityClient).close

// ProbeClientBegin exercises client-bound identity enrollment.
var ProbeClientBegin = clientSlot.begin

// ProbeClientComplete exercises client-bound status enrollment.
var ProbeClientComplete = clientSlot.complete

// ProbeClientWrite submits an exact catalog request without supplying an allocation or cell handle.
var ProbeClientWrite = (*identityClient).write

// ProbeClientRefresh resolves enrollment before reading the bracketed inventory.
var ProbeClientRefresh = (*identityClient).refresh

// ProbeReconcileWork verifies one identity initialization by work key.
var ProbeReconcileWork = (*identityClient).reconcile

// ProbeClientReconcile exercises client-bound recovery and settlement.
var ProbeClientReconcile = clientSlot.reconcile

// ProbeReconcile exposes the recovery step to the external fixture only.
var ProbeReconcile = identitySlot.reconcile

// ProbeCharge reads the verified retained, pending and reserved byte balances for the external test fixture.
func ProbeCharge(ctx context.Context, s identitySlot) (int64, int64, int64, error) {
	c, err := s.charge(ctx)
	return c.retained, c.pending, c.reserved, err
}
