package catalog_test

// This file is a TEST-ONLY stateful implementation of catalog.ControlDispatcher and catalog.ControlClient
// (runtime-boundary-v1) over the deterministic fake Blob backend of fakeblob_test.go. It is not a production dispatcher
// or journal and proves nothing about one; it gives catalog runtime tests a provider that keeps the locked contract
// instead of approving every write.
//
// State model. chDispatcher is the durable model shared by every attached client: it outlives each client and each
// catalog Store, so closing a client or building a new Store and attaching again keeps every unresolved operation,
// every enrolled work's completion budget and the scope's accounting. It holds:
//
//   - the cut: the retained bytes O of one successful listing of the counted prefixes, the settled-growth mark taken
//     before that listing began and its start time on the fake clock. A newer listing replaces it; a blocked or failed
//     one never does, and a cut older than CutTTL admits no new growth.
//   - settled: the growth charged for every settled operation, so growth since the cut is settled minus the mark.
//   - debt: the growth envelope of every unresolved operation. Only proof settles one: the request never left
//     (blob.Time.Dispatched false), it was physically answered (a 2xx with an ETag, or a 4xx, which the fake
//     backend's applied-then-412 adversary means may hide an application, so a 4xx is charged), or Reconcile's own Get
//     shows its condition can never succeed. Absence, cancellation, terminal status, Close and listings never do.
//   - reserved: the remaining completion budget of every enrolled work plus each scope anchor's pre-funded pool.
//   - pending operations and pending payload bytes, the physical transport bounds, separate from retained growth.
//
// New growth is admitted only against a fresh cut when O + growth since the cut + debt + reserved + the write's
// envelope + any Begin top-up fits Capacity, and only within the pending limits less the part reserved for required
// writes. A required write spends its own work's remaining budget, or for zero Work an anchor's pool, and may use
// the whole pending limits; it needs no cut. The envelope of a create is its Size, less any Credit described below; of
// a replacement, its growth over the conditioned version when the model saw that exact ETag's size, else its Size.
// Body bytes are copied and checked against Size and SHA256 and the operation is recorded before the one physical
// Put; an operation ID never sends twice, and its reuse for another request is refused.
//
// Interpretations of runtime-boundary-v1 this fake makes, for review:
//   - The cut is one scope-wide linearizable observation. Any client's newest successful Refresh installs it and every
//     client admits against it while it is younger than CutTTL; growth on a missing or stale cut is refused with
//     TemporaryUnavailable and nothing re-lists on the caller's behalf.
//   - Work binding: a destination under transactions/<T>/ needs Work.Transaction T, under transactions/<T>/attempts/<n>/
//     also Work.Attempt n; zero Work may not write under transactions/. Other counted prefixes are shared records.
//   - A repeated ID returns the recorded outcome, including the error of a write that never left; it never sends.
//   - Two creates of one name under different IDs, as the catalog's single resend after an absent read-back is, are
//     each charged in full until settled, except creates of a transaction's permanent status record: exactly
//     transactions/<T>/status.pb, written by a work of T, that no client ever deleted. Such a create's Credit is the
//     sum of the envelopes of that name's pending If-None-Match creates that are no longer forwarding, capped at its
//     Size, and its envelope is the rest, so a larger resend is charged its increment. Every member of such a group
//     was charged at least its increment over the earlier ones, so their envelopes sum to at least the largest Size,
//     and at most one member can ever apply: once one does, the never-deleted name exists for good. A covering create
//     is pending after its call returned, so it was dispatched and not answered and can never void; its only
//     settlement is a charge on proof the name exists, after which no member can apply. The fake fails the test if a
//     covering create ever voids. Credit never lowers the pending operation and byte bounds, which count the full
//     Size. Every other name, the identity record included, is charged in full.
//   - Required writes take the whole pending limits and need no cut; the policy's ReservedOps and ReservedBytes are
//     the share new growth can never take from them.
//   - A Begin's RetainedBytes is its work's remaining retained-growth envelope (completion_budget: int64(maxRecordBytes)
//     for an attempt), reserved against Capacity, never against the pending limits. A required write spends only its
//     envelope, so a same-size rewrite of a known version spends nothing; beyond its backing it is refused, with no
//     spill into new growth. No record format, ETag length or payload content is checked beyond a strong ETag form.
//
// Assumptions, each a deliberate test simplification:
//   - Every write to the counted prefixes goes through this dispatcher. Tests seed the backend only before the first
//     Refresh, so the invariant chActual(fb) <= d.bound() is checkable.
//   - A name nobody deleted through a client is never deleted, so an existing blob proves an unresolved create to it
//     can never succeed. A Delete through any client marks its name for good. A transaction's status record is
//     permanent (DESIGN.md: compact terminal evidence is retained indefinitely in v1) and the pinned catalog never
//     deletes it: while a credited create of a name is pending, a Delete of that name is refused with InvalidArgument,
//     unsent and without marking it, and tests never remove it from the backend directly.
//   - Strong ETags never recur, so a replacement whose conditioned ETag is gone can never succeed.
//   - One forwarded call sends at most one physical request, as the fake Blob adapter does.
//   - Shared recovery is already complete when a client attaches: the in-memory model has no torn state to recover.
//   - Settled operation records are kept for the dispatcher's lifetime so a repeated ID is always recognized.
//
// Unused reserve retirement (completion_budget.unused_reserve_retirement). Reconcile(work), after judging the work's
// pending writes, retires the work's unused completion reserve only on proof from this client's own reads, never
// from a caller flag, Close, a restart, a listing, a deadline or terminal status alone:
//   - none of the work's writes is pending or still forwarding: the whole reserve is conservatively kept while any is,
//     even when that write could need only part of it;
//   - transactions/<T>/status.pb and transactions/<T>/identity.pb are each read through this client's transport to
//     their verified end, are exactly their listed size and decode as format-version-1 StatusRecord and
//     IdentityRecord with no unknown top-level field, both name T, and the status carries the identity's request
//     digest and execution mode;
//   - for an attempt n, the status has exactly one entry for n, in phase TERMINAL with an outcome other than
//     UNSPECIFIED or PENDING, and does not name n active; and control/lifetimes.pb, read and decoded the same way,
//     holds no registration of (T, n) that is not CLOSED and no reservation of (T, n). Work{T, 0}, the identity
//     initialization, needs only the matching identity and status;
//   - under the model's lock after the reads, the work is still enrolled and unretired, and none of its writes is
//     pending, forwarding or was admitted since the reads began.
//
// An absent or non-matching record retires nothing and Reconcile returns nil; a failed read, body or context returns
// its error unchanged and retires nothing. Retirement removes only the work's unused Remaining from reserved: the
// cut, settled growth, debt and anchor pools are unchanged, as is every operation record. The work is kept as a
// tombstone: after a repeated ID's recorded outcome is returned, a later write of it, new growth or a required write,
// is refused with InvalidArgument before anything is recorded or sent, and so is any Begin of an attempt work (T, n),
// n > 0, which stays tombstoned. Work{T, 0} re-enrolls only on a fresh Begin admitted normally: the identity create a
// repeated Identify of T sends with Begin passes the same cut, pending-limit and capacity checks as a first Begin and
// is funded with its whole budget, as retirement left nothing unused, before the work is unretired; a refused Begin
// leaves it retired with nothing recorded, and a later Reconcile may retire it again on fresh proof. A second
// Reconcile retires nothing more. Conservative limits that remain: a Begin whose allocation never happened, so that no
// status of its attempt exists, keeps its reserve for the dispatcher's lifetime; anchor pools are never refilled; and
// capacity must fund every envelope begun and not yet retired, across restarts.
//
// Not supported: a dispatcher crash in the middle of forwarding, replay of any kind, fence-based settlement of
// lease-conditioned effects, a Delete after Reconcile settled an unanswered create to that name by existence, and
// recovery or eviction of the inventory. The fake holds no credentials; a transport client has only its lease IDs.

import (
	"fmt"
	"io"
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/values/sizes"
	"google.golang.org/protobuf/proto"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// chCounted are the layout prefixes of retained control evidence that the dispatcher observes and accounts.
var chCounted = []string{"catalog/", "transactions/", "control/", "maintenance/"}

// chPolicy is the scope policy a dispatcher binds. Attach never changes it.
type chPolicy struct {
	Scope catalog.Scope
	// Capacity is the scope's RetainedControlBytes; Attach requires the same value.
	Capacity int64
	// MaxPendingOps and MaxPendingBytes bound unresolved operations and their physical payload bytes. ReservedOps and
	// ReservedBytes of them are usable only by required writes.
	MaxPendingOps   int
	ReservedOps     int
	MaxPendingBytes int64
	ReservedBytes   int64
	// CutTTL is how long after its listing began a cut admits new growth.
	CutTTL time.Duration
	// Anchors maps each scope anchor's layout-relative name to its pre-funded growth pool for zero-Work required
	// writes.
	Anchors map[string]int64
	// Acquisitions is the lease-ID registry size of each attached client's transport.
	Acquisitions int
	// Transport, when set, wraps each attached client's fakeStore, for example to skew its clock.
	Transport func(*fakeStore) blob.Store
}

// chDefaultPolicy returns a policy for scope with capacity retained bytes and generous transport bounds.
func chDefaultPolicy(scope catalog.Scope, capacity int64) chPolicy {
	return chPolicy{
		Scope:           scope,
		Capacity:        capacity,
		MaxPendingOps:   32,
		ReservedOps:     8,
		MaxPendingBytes: 128 * sizes.MiB,
		ReservedBytes:   64 * sizes.MiB,
		CutTTL:          30 * time.Second,
		Anchors: map[string]int64{
			"catalog/current.pb":   sizes.MiB,
			"control/lifetimes.pb": sizes.MiB,
			"control/publication":  sizes.MiB,
			"maintenance/gc-lease": sizes.MiB,
		},
		Acquisitions: 64,
	}
}

// chCut is one installed observation of the counted prefixes.
type chCut struct {
	// Seq numbers the Refresh that made it; zero means no cut.
	Seq int
	// Observed is the listed retained bytes.
	Observed int64
	// Mark is the settled growth when the listing began.
	Mark int64
	// At is the fake-clock time the listing began.
	At time.Time
}

// chWork is one enrolled work's completion obligation.
type chWork struct {
	// Remaining is the budget not yet spent by required writes.
	Remaining int64
	// Begins counts the Begin admissions that enrolled or topped it up.
	Begins int
	// Retired reports that Reconcile retired its unused reserve on proof that it is complete; it admits no write but
	// a fresh Begin of an identity initialization, Work{T, 0}, whose normal admission re-enrolls it.
	Retired bool
}

// chOpState is where an operation is in its life.
type chOpState uint8

const (
	// chPending may still apply.
	chPending chOpState = iota + 1
	// chApplied was answered with success.
	chApplied
	// chCharged was settled by an answer or by proof its condition can never succeed, with its envelope charged.
	chCharged
	// chVoid certainly never left its client.
	chVoid
)

func (s chOpState) String() string {
	names := [...]string{"invalid", "pending", "applied", "charged", "void"}
	if int(s) >= len(names) {
		return names[0]
	}
	return names[s]
}

// chOp is one durably recorded control write.
type chOp struct {
	ID     uuid.UUID
	Seq    int
	Client string
	Work   catalog.ControlWork
	Use    catalog.ControlUse
	Begins bool
	Budget int64
	// Name is the full blob name and Rel the layout-relative one.
	Name        string
	Rel         string
	IfMatch     blob.ETag
	IfNoneMatch bool
	Lease       blob.LeaseID
	Size        int64
	Digest      model.Digest
	// Envelope is the retained growth charged as debt while pending and as settled growth unless void.
	Envelope int64
	// Credit is the part of a permanent status create's Size covered by the pending creates it repeats; Envelope
	// is the rest.
	Credit int64
	// Lent reports that a later create's Credit counted this op's envelope, so it must never void.
	Lent  bool
	State chOpState
	// Forwarding reports that the call that recorded it has not returned from the transport.
	Forwarding bool
	// Sends counts the operation's physical forwards.
	Sends  int
	Result blob.WriteResult
	Err    error

	// data is the recoverable copy of the body, kept while the operation is pending.
	data []byte
}

func (a *chOp) same(b *chOp) bool {
	return a.Work == b.Work && a.Use == b.Use && a.Begins == b.Begins && a.Budget == b.Budget && a.Name == b.Name &&
		a.IfMatch == b.IfMatch && a.IfNoneMatch == b.IfNoneMatch && a.Lease == b.Lease && a.Size == b.Size &&
		a.Digest == b.Digest
}

// chVersion is a blob version's exact size, learned from a listing, a Get or a successful write.
type chVersion struct {
	ETag blob.ETag
	Size int64
}

// chDispatcher is the shared durable model and implements catalog.ControlDispatcher.
type chDispatcher struct {
	t      *testing.T
	fb     *fakeBlob
	policy chPolicy

	mu           sync.Mutex
	changed      chan struct{}
	attached     map[string]bool
	clients      int
	seq          int
	ops          map[uuid.UUID]*chOp
	works        map[catalog.ControlWork]*chWork
	versions     map[string]chVersion
	deleted      map[string]bool
	anchors      map[string]int64
	cut          chCut
	refreshes    int
	settled      int64
	debt         int64
	reserved     int64
	pendingOps   int
	pendingBytes int64
}

var _ catalog.ControlDispatcher = (*chDispatcher)(nil)

// newCHDispatcher returns the durable model for fb's scope under policy p.
func newCHDispatcher(t *testing.T, fb *fakeBlob, p chPolicy) *chDispatcher {
	t.Helper()
	base := ""
	if p.Scope.Prefix != "" {
		base = p.Scope.Prefix + "/"
	}
	var pools int64
	for name, pool := range p.Anchors {
		if pool < 0 || !chIsCounted(name) {
			t.Fatalf("newCHDispatcher: anchor %q with pool %d is not valid", name, pool)
		}
		pools += pool
	}
	switch {
	case p.Scope.Container != fb.container || base != fb.base:
		t.Fatalf("newCHDispatcher: scope %+v is not the fake Blob's container %q and prefix %q", p.Scope, fb.container, fb.base)
	case p.Capacity <= 0 || pools > p.Capacity:
		t.Fatalf("newCHDispatcher: capacity %d cannot hold anchor pools of %d", p.Capacity, pools)
	case p.ReservedOps < 0 || p.MaxPendingOps <= p.ReservedOps:
		t.Fatalf("newCHDispatcher: pending operations %d must exceed reserved %d", p.MaxPendingOps, p.ReservedOps)
	case p.ReservedBytes < 0 || p.MaxPendingBytes <= p.ReservedBytes:
		t.Fatalf("newCHDispatcher: pending bytes %d must exceed reserved %d", p.MaxPendingBytes, p.ReservedBytes)
	case p.CutTTL <= 0 || p.Acquisitions < 1:
		t.Fatalf("newCHDispatcher: CutTTL %v and Acquisitions %d must be positive", p.CutTTL, p.Acquisitions)
	}
	return &chDispatcher{
		t:        t,
		fb:       fb,
		policy:   p,
		changed:  make(chan struct{}),
		attached: map[string]bool{},
		ops:      map[uuid.UUID]*chOp{},
		works:    map[catalog.ControlWork]*chWork{},
		versions: map[string]chVersion{},
		deleted:  map[string]bool{},
		anchors:  maps.Clone(p.Anchors),
		reserved: pools,
	}
}

// Attach binds a new client to the shared model. It performs no Blob I/O.
func (d *chDispatcher) Attach(args catalog.ControlAttachArgs) (catalog.ControlClient, error) {
	ctx := context.Background()
	d.mu.Lock()
	defer d.mu.Unlock()
	id, err := uuid.Parse(args.Incarnation)
	switch {
	case args.Scope != d.policy.Scope:
		return nil, chInvalid(ctx, "attach: scope %+v is not the dispatcher's scope %+v", args.Scope, d.policy.Scope)
	case args.RetainedControlBytes != d.policy.Capacity:
		return nil, chInvalid(ctx, "attach: RetainedControlBytes %d is not the scope policy's %d", args.RetainedControlBytes, d.policy.Capacity)
	case err != nil || id == uuid.Nil() || id.String() != args.Incarnation:
		return nil, chInvalid(ctx, "attach: incarnation %q is not a canonical non-nil UUID", args.Incarnation)
	case d.attached[args.Incarnation]:
		return nil, chInvalid(ctx, "attach: incarnation %s was already attached", args.Incarnation)
	}
	d.attached[args.Incarnation] = true
	d.clients++
	name := fmt.Sprintf("catalog-ch%d", d.clients)
	fs := d.fb.client(name, d.policy.Acquisitions)
	var store blob.Store = fs
	if d.policy.Transport != nil {
		store = d.policy.Transport(fs)
	}
	return &chClient{d: d, name: name, store: store, incarnation: args.Incarnation}, nil
}

func (d *chDispatcher) notifyLocked() {
	close(d.changed)
	d.changed = make(chan struct{})
}

// await waits until ready, which runs under d.mu, reports true, ctx ends or the test ends.
func (d *chDispatcher) await(ctx context.Context, ready func() bool) error {
	for {
		d.mu.Lock()
		ok, ch := ready(), d.changed
		d.mu.Unlock()
		if ok {
			return nil
		}
		select {
		case <-ch:
		case <-ctx.Done():
			ce, _ := fakeContextError(ctx, ctx.Err())
			return ce
		case <-d.t.Context().Done():
			return errors.E(ctx, errors.CatInternal, errors.TypeInternal, errors.New("control dispatcher: the test ended"))
		}
	}
}

func (d *chDispatcher) learnLocked(name string, etag blob.ETag, size int64) {
	d.versions[name] = chVersion{ETag: etag, Size: size}
}

// envelopeLocked is op's conservative retained growth.
func (d *chDispatcher) envelopeLocked(op *chOp) int64 {
	if v, ok := d.versions[op.Name]; ok && op.IfMatch != "" && v.ETag == op.IfMatch {
		return max(0, op.Size-v.Size)
	}
	return op.Size
}

// freshLocked fails unless a cut younger than CutTTL exists.
func (d *chDispatcher) freshLocked(ctx context.Context) error {
	if d.cut.Seq == 0 {
		return chUnavailable(ctx, "no observation of retained control bytes was installed")
	}
	if age := d.fb.clock.Now().Sub(d.cut.At); age > d.policy.CutTTL {
		return chUnavailable(ctx, "the observation of retained control bytes is %v old, beyond %v", age, d.policy.CutTTL)
	}
	return nil
}

// check validates a write's shape and destination without consulting state.
func (d *chDispatcher) check(ctx context.Context, w catalog.ControlWrite) (name, rel string, err error) {
	switch {
	case w.ID == uuid.Nil():
		return "", "", chInvalid(ctx, "write: ID is the nil UUID")
	case w.Use != catalog.ControlNewGrowth && w.Use != catalog.ControlRequired:
		return "", "", chInvalid(ctx, "write: Use %d is not new growth or required", w.Use)
	case w.Work.Attempt != 0 && w.Work.Transaction == "":
		return "", "", chInvalid(ctx, "write: attempt %d has no transaction", w.Work.Attempt)
	case w.Begin != nil && w.Use != catalog.ControlNewGrowth:
		return "", "", chInvalid(ctx, "write: only a new-growth write begins a work")
	case w.Begin != nil && w.Work == (catalog.ControlWork{}):
		return "", "", chInvalid(ctx, "write: Begin needs a nonzero Work")
	case w.Begin != nil && (w.Begin.RetainedBytes < 0 || w.Begin.RetainedBytes > d.policy.Capacity):
		return "", "", chInvalid(ctx, "write: completion budget %d is outside [0, %d]", w.Begin.RetainedBytes, d.policy.Capacity)
	}
	if err := fakeValidPut(w.Put); err != nil {
		return "", "", chInvalid(ctx, "write: %v", err)
	}
	name, _, err = d.fb.resolve(w.Put.Location)
	if err != nil {
		return "", "", chInvalid(ctx, "write: %v", err)
	}
	rel = strings.TrimPrefix(name, d.fb.base)
	if !chIsCounted(rel) {
		return "", "", chInvalid(ctx, "write: %q is outside the counted control prefixes", rel)
	}
	if err := chBinding(w.Work, rel); err != "" {
		return "", "", chInvalid(ctx, "write: %s", err)
	}
	return name, rel, nil
}

// chBinding reports a destination under a transaction's directory that the write's work does not own: it must be
// the work's own transaction and, within an attempts directory, the work's own attempt. Destinations outside
// transactions/ are shared records any work may write.
func chBinding(work catalog.ControlWork, rel string) string {
	rest, ok := strings.CutPrefix(rel, "transactions/")
	if !ok {
		return ""
	}
	tx, rest, _ := strings.Cut(rest, "/")
	if work.Transaction == "" || model.TransactionID(tx) != work.Transaction {
		return fmt.Sprintf("%q belongs to transaction %q, not to work %+v", rel, tx, work)
	}
	if rest, ok := strings.CutPrefix(rest, "attempts/"); ok {
		if n, _, _ := strings.Cut(rest, "/"); n != strconv.FormatUint(uint64(work.Attempt), 10) {
			return fmt.Sprintf("%q belongs to attempt %s, not to work %+v", rel, n, work)
		}
	}
	return ""
}

// admit records op and charges its admission, or reports done with the outcome the caller returns unsent.
func (d *chDispatcher) admit(ctx context.Context, op *chOp) (done bool, res blob.WriteResult, err error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if prev := d.ops[op.ID]; prev != nil {
		res, err := d.repeatLocked(ctx, prev, op)
		return true, res, err
	}
	if w := d.works[op.Work]; w != nil && w.Retired && !(op.Begins && op.Work.Attempt == 0) {
		return true, blob.WriteResult{}, chInvalid(ctx, "write: work %+v is complete and its unused reserve was retired", op.Work)
	}
	op.Envelope = d.envelopeLocked(op)
	lenders := d.coverLocked(op)
	if err := d.chargeLocked(ctx, op); err != nil {
		return true, blob.WriteResult{}, err
	}
	if op.Credit > 0 {
		for _, o := range lenders {
			o.Lent = true
		}
	}
	d.seq++
	op.Seq, op.State, op.Forwarding, op.Sends = d.seq, chPending, true, 1
	d.ops[op.ID] = op
	d.debt += op.Envelope
	d.pendingOps++
	d.pendingBytes += op.Size
	d.notifyLocked()
	return false, blob.WriteResult{}, nil
}

// coverLocked credits a create of a never-deleted permanent status record with the envelopes of the pending creates
// of that name that are no longer forwarding, lowering its envelope, and returns those creates.
func (d *chDispatcher) coverLocked(op *chOp) []*chOp {
	if !op.IfNoneMatch || op.Rel != "transactions/"+string(op.Work.Transaction)+"/status.pb" || d.deleted[op.Name] {
		return nil
	}
	var lenders []*chOp
	var cover int64
	for _, o := range d.ops {
		if o.Name == op.Name && o.IfNoneMatch && o.State == chPending && !o.Forwarding {
			lenders = append(lenders, o)
			cover += o.Envelope
		}
	}
	op.Credit = min(op.Envelope, cover)
	op.Envelope -= op.Credit
	return lenders
}

// repeatLocked answers a write that reuses a recorded operation ID. Nothing is ever sent again.
func (d *chDispatcher) repeatLocked(ctx context.Context, prev, op *chOp) (blob.WriteResult, error) {
	if !prev.same(op) {
		err := errors.Join(fmt.Errorf("control operation %s was recorded for another request", op.ID), errors.ErrPermanent)
		return blob.WriteResult{}, errors.E(ctx, errors.CatRequest, errors.TypeIdempotencyMismatch, err)
	}
	switch {
	case prev.State == chApplied && prev.Err == nil:
		return prev.Result, nil
	case prev.State == chVoid:
		return prev.Result, prev.Err
	case prev.State == chCharged && prev.Err != nil:
		return prev.Result, prev.Err
	}
	timing := prev.Result.Timing
	timing.Dispatched = true
	err := fmt.Errorf("control operation %s may still apply and is never sent again", op.ID)
	return blob.WriteResult{Timing: timing}, errors.E(ctx, errors.CatConflict, errors.TypeIndeterminateCommit, err)
}

// chargeLocked admits op against its work, anchor, cut, pending limits and capacity, then charges it.
func (d *chDispatcher) chargeLocked(ctx context.Context, op *chOp) error {
	p := d.policy
	zero := op.Work == (catalog.ControlWork{})
	w := d.works[op.Work]
	pool, anchor := d.anchors[op.Rel]
	switch {
	case op.Use == catalog.ControlRequired && zero && !anchor:
		return chInvalid(ctx, "write: a zero-work required write must maintain a scope anchor, not %q", op.Rel)
	case op.Use == catalog.ControlRequired && !zero && w == nil:
		return chInvalid(ctx, "write: required write for work %+v that was never begun", op.Work)
	case op.Use == catalog.ControlNewGrowth && !zero && w == nil && !op.Begins:
		return chInvalid(ctx, "write: new growth for work %+v that was never begun", op.Work)
	}
	if op.Use == catalog.ControlNewGrowth {
		if err := d.freshLocked(ctx); err != nil {
			return err
		}
	}

	ops, bytes := p.MaxPendingOps, p.MaxPendingBytes
	if op.Use == catalog.ControlNewGrowth {
		ops, bytes = ops-p.ReservedOps, bytes-p.ReservedBytes
	}
	if d.pendingOps+1 > ops || op.Size > bytes-d.pendingBytes {
		return chExhausted(ctx, "%d pending operations of %d bytes leave no room for %d more bytes within %d operations and %d bytes",
			d.pendingOps, d.pendingBytes, op.Size, ops, bytes)
	}

	if op.Use == catalog.ControlRequired {
		left := pool
		if !zero {
			left = w.Remaining
		}
		if op.Envelope > left {
			return chExhausted(ctx, "required growth of %d bytes exceeds the %d bytes its backing has left", op.Envelope, left)
		}
		if zero {
			d.anchors[op.Rel] -= op.Envelope
		} else {
			w.Remaining -= op.Envelope
		}
		d.reserved -= op.Envelope
		return nil
	}

	var topUp int64
	if op.Begins {
		have := int64(0)
		if w != nil {
			have = w.Remaining
		}
		topUp = max(0, op.Budget-have)
	}
	need := d.cut.Observed + (d.settled - d.cut.Mark) + d.debt + d.reserved
	if op.Envelope+topUp > p.Capacity-need {
		return chExhausted(ctx, "%d committed retained bytes leave no room for %d bytes of growth and %d of completion budget within %d",
			need, op.Envelope, topUp, p.Capacity)
	}
	if op.Begins {
		if w == nil {
			w = &chWork{}
			d.works[op.Work] = w
		}
		if w.Retired {
			d.reenrollLocked(op.Work, w)
		}
		w.Remaining += topUp
		w.Begins++
		d.reserved += topUp
	}
	return nil
}

// reenrollLocked unretires an identity initialization whose fresh Begin was just admitted; the caller funds it.
func (d *chDispatcher) reenrollLocked(work catalog.ControlWork, w *chWork) {
	if w.Remaining != 0 {
		// Unreachable: retirement leaves nothing unused and a retired work admits no write until this one.
		d.t.Errorf("control dispatcher: retired work %+v re-enrolls with %d bytes still reserved", work, w.Remaining)
	}
	for _, o := range d.ops {
		if o.Work == work && (o.State == chPending || o.Forwarding) {
			// Unreachable: a work retires only with none of its writes pending or forwarding.
			d.t.Errorf("control dispatcher: retired work %+v re-enrolls with write %s unresolved", work, o.ID)
		}
	}
	w.Retired = false
}

// settleLocked retires a pending op. Only proof reaches here: void never left, the others are charged.
func (d *chDispatcher) settleLocked(op *chOp, state chOpState) {
	if op.State != chPending {
		if op.State == chCharged && state == chApplied {
			op.State = chApplied
		}
		return
	}
	if state == chVoid && op.Lent {
		// Unreachable: a covering create is pending after its call returned, and only forwarded voids.
		d.t.Errorf("control dispatcher: void write %s covered a later create of %s", op.ID, op.Rel)
	}
	op.State = state
	op.data = nil
	d.debt -= op.Envelope
	d.pendingOps--
	d.pendingBytes -= op.Size
	switch {
	case state != chVoid:
		d.settled += op.Envelope
	case op.Use != catalog.ControlRequired:
	case op.Work == (catalog.ControlWork{}):
		d.anchors[op.Rel] += op.Envelope
		d.reserved += op.Envelope
	case d.works[op.Work].Retired:
		// Unreachable: a work retires only with none of its writes pending or forwarding.
		d.t.Errorf("control dispatcher: void required write %s would refund retired work %+v", op.ID, op.Work)
	default:
		d.works[op.Work].Remaining += op.Envelope
		d.reserved += op.Envelope
	}
	d.notifyLocked()
}

// forwarded settles op by its one physical Put's result when that result is proof.
func (d *chDispatcher) forwarded(op *chOp, res blob.WriteResult, err error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	op.Forwarding = false
	op.Result, op.Err = res, err
	switch {
	case err == nil:
		d.learnLocked(op.Name, res.ETag, op.Size)
		d.settleLocked(op, chApplied)
	case !res.Timing.Dispatched:
		d.settleLocked(op, chVoid)
	case chAnswered(err):
		d.settleLocked(op, chCharged)
	}
	d.notifyLocked()
}

// judge settles a pending op when its destination's current state proves its condition can never succeed.
func (d *chDispatcher) judge(op *chOp, present bool, etag blob.ETag, size int64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if present {
		d.learnLocked(op.Name, etag, size)
	}
	if op.State != chPending {
		return
	}
	switch {
	case op.IfMatch != "" && (!present || etag != op.IfMatch):
		d.settleLocked(op, chCharged)
	case op.IfNoneMatch && present && !d.deleted[op.Name]:
		d.settleLocked(op, chCharged)
	}
}

// chClient is one attached client and implements catalog.ControlClient through its own transport client.
type chClient struct {
	d           *chDispatcher
	name        string
	incarnation string
	store       blob.Store

	// Guarded by d.mu.
	closed bool
	active int
}

var _ catalog.ControlClient = (*chClient)(nil)

func (c *chClient) enter(ctx context.Context) error {
	c.d.mu.Lock()
	defer c.d.mu.Unlock()
	if c.closed {
		return chInvalid(ctx, "control client %s is closed", c.name)
	}
	c.active++
	return nil
}

func (c *chClient) leave() {
	c.d.mu.Lock()
	defer c.d.mu.Unlock()
	c.active--
	c.d.notifyLocked()
}

// Get reads through the client's transport and learns the version's size.
func (c *chClient) Get(ctx context.Context, location string) (blob.Object, error) {
	if err := c.enter(ctx); err != nil {
		return blob.Object{}, err
	}
	defer c.leave()
	obj, err := c.store.Get(ctx, location)
	if err == nil {
		if name, _, rerr := c.d.fb.resolve(location); rerr == nil {
			c.d.mu.Lock()
			c.d.learnLocked(name, obj.ETag, obj.Ref.Size)
			c.d.mu.Unlock()
		}
	}
	return obj, err
}

// List lists through the client's transport and learns every listed version's size.
func (c *chClient) List(ctx context.Context, prefix string, visit func(blob.ObjectInfo) error) error {
	if err := c.enter(ctx); err != nil {
		return err
	}
	defer c.leave()
	if visit == nil {
		return c.store.List(ctx, prefix, nil)
	}
	return c.store.List(ctx, prefix, func(info blob.ObjectInfo) error {
		c.d.learn(info)
		return visit(info)
	})
}

func (d *chDispatcher) learn(info blob.ObjectInfo) {
	name, _, err := d.fb.resolve(info.Ref.Location)
	if err != nil {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.learnLocked(name, info.ETag, info.Ref.Size)
}

// Delete forwards a conditional delete. Its name is no longer treated as never deleted, even if the delete fails. A
// name with a pending credited create is permanent: its Delete is refused unsent and leaves it unmarked.
func (c *chClient) Delete(ctx context.Context, location string, ifMatch blob.ETag) error {
	if err := c.enter(ctx); err != nil {
		return err
	}
	defer c.leave()
	if name, _, err := c.d.fb.resolve(location); err == nil {
		c.d.mu.Lock()
		credited := false
		for _, op := range c.d.ops {
			credited = credited || op.Name == name && op.State == chPending && op.Credit > 0
		}
		if !credited {
			c.d.deleted[name] = true
		}
		c.d.mu.Unlock()
		if credited {
			return chInvalid(ctx, "delete: %q is permanent and a credited create of it may still apply", location)
		}
	}
	return c.store.Delete(ctx, location, ifMatch)
}

// AcquireLease forwards once; the dispatcher never replays an acquisition.
func (c *chClient) AcquireLease(ctx context.Context, args blob.LeaseArgs) (blob.Time, error) {
	if err := c.enter(ctx); err != nil {
		return blob.Time{}, err
	}
	defer c.leave()
	return c.store.AcquireLease(ctx, args)
}

func (c *chClient) RenewLease(ctx context.Context, location string, id blob.LeaseID) (blob.Time, error) {
	if err := c.enter(ctx); err != nil {
		return blob.Time{}, err
	}
	defer c.leave()
	return c.store.RenewLease(ctx, location, id)
}

func (c *chClient) ReleaseLease(ctx context.Context, location string, id blob.LeaseID) error {
	if err := c.enter(ctx); err != nil {
		return err
	}
	defer c.leave()
	return c.store.ReleaseLease(ctx, location, id)
}

// Refresh lists the counted prefixes through this client and installs the observation if no newer one was. Its
// errors, including the caller's context ending, are the transport's, unchanged.
func (c *chClient) Refresh(ctx context.Context) error {
	if err := c.enter(ctx); err != nil {
		return err
	}
	defer c.leave()
	d := c.d
	d.mu.Lock()
	d.refreshes++
	seq, mark, at := d.refreshes, d.settled, d.fb.clock.Now()
	d.mu.Unlock()

	var total int64
	for _, prefix := range chCounted {
		err := c.store.List(ctx, prefix, func(info blob.ObjectInfo) error {
			total += info.Ref.Size
			d.learn(info)
			return nil
		})
		if err != nil {
			return err
		}
	}

	d.mu.Lock()
	defer d.mu.Unlock()
	if seq > d.cut.Seq {
		d.cut = chCut{Seq: seq, Observed: total, Mark: mark, At: at}
		d.notifyLocked()
	}
	return nil
}

// Write admits, records and forwards one control write at most once.
func (c *chClient) Write(ctx context.Context, w catalog.ControlWrite) (blob.WriteResult, error) {
	if err := c.enter(ctx); err != nil {
		return blob.WriteResult{}, err
	}
	defer c.leave()
	d := c.d
	name, rel, err := d.check(ctx, w)
	if err != nil {
		return blob.WriteResult{}, err
	}
	data, err := fakeReadBody(ctx, w.Put)
	if err != nil {
		return blob.WriteResult{}, err
	}
	op := &chOp{
		ID: w.ID, Client: c.name, Work: w.Work, Use: w.Use, Name: name, Rel: rel, IfMatch: w.Put.IfMatch,
		IfNoneMatch: w.Put.IfNoneMatch, Lease: w.Put.LeaseID, Size: w.Put.Size, Digest: w.Put.SHA256, data: data,
	}
	if w.Begin != nil {
		op.Begins, op.Budget = true, w.Begin.RetainedBytes
	}
	if done, res, err := d.admit(ctx, op); done {
		return res, err
	}
	put := w.Put
	put.Body = &chBody{data: data}
	res, err := c.store.Put(ctx, put)
	d.forwarded(op, res, err)
	return res, err
}

// Reconcile gathers its own evidence for every pending operation of work, oldest first, and settles those whose
// condition can never succeed. It reads each body it opens to its verified end and closes it. It stops at the first
// failed read and returns that error unchanged; settlements made before it stand. It then retires the work's unused
// completion reserve if its own reads prove the work complete, as the file comment describes.
func (c *chClient) Reconcile(ctx context.Context, work catalog.ControlWork) error {
	if err := c.enter(ctx); err != nil {
		return err
	}
	defer c.leave()
	d := c.d
	d.mu.Lock()
	var todo []*chOp
	for _, op := range d.ops {
		if op.State == chPending && op.Work == work {
			todo = append(todo, op)
		}
	}
	d.mu.Unlock()
	slices.SortFunc(todo, func(a, b *chOp) int { return a.Seq - b.Seq })
	for _, op := range todo {
		obj, err := c.store.Get(ctx, op.Rel)
		if err != nil {
			if chStatus(err) == 404 {
				d.judge(op, false, "", 0)
				continue
			}
			return err
		}
		if _, err := chReadAll(ctx, obj, false); err != nil {
			return err
		}
		d.judge(op, true, obj.ETag, obj.Ref.Size)
	}
	return c.retire(ctx, work)
}

// retire retires work's unused completion reserve when this client's own reads prove the work complete and none of
// its writes is pending, forwarding or admitted since the reads began.
func (c *chClient) retire(ctx context.Context, work catalog.ControlWork) error {
	d := c.d
	d.mu.Lock()
	since, ok := d.seq, d.retirableLocked(work, d.seq)
	d.mu.Unlock()
	if !ok {
		return nil
	}
	if proven, err := c.complete(ctx, work); err != nil || !proven {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.retirableLocked(work, since) {
		return nil
	}
	w := d.works[work]
	d.reserved -= w.Remaining
	w.Remaining, w.Retired = 0, true
	d.notifyLocked()
	return nil
}

// retirableLocked reports an enrolled, unretired transaction work none of whose writes is pending, forwarding or
// was admitted after sequence number since.
func (d *chDispatcher) retirableLocked(work catalog.ControlWork, since int) bool {
	if w := d.works[work]; w == nil || w.Retired || work.Transaction == "" {
		return false
	}
	for _, op := range d.ops {
		if op.Work == work && (op.State == chPending || op.Forwarding || op.Seq > since) {
			return false
		}
	}
	return true
}

// complete reports whether the catalog's records, read through c's transport, prove work complete: a status bound to
// the identity of its transaction and, for an attempt, the attempt terminal and its registration and reservation
// cleaned up.
func (c *chClient) complete(ctx context.Context, work catalog.ControlWork) (bool, error) {
	tx := string(work.Transaction)
	status, identity := &storage.StatusRecord{}, &storage.IdentityRecord{}
	for _, r := range []struct {
		rel string
		m   proto.Message
	}{{"transactions/" + tx + "/status.pb", status}, {"transactions/" + tx + "/identity.pb", identity}} {
		if ok, err := c.record(ctx, r.rel, r.m); err != nil || !ok {
			return false, err
		}
	}
	switch {
	case identity.GetFormatVersion() != 1 || identity.GetTransactionId() != tx:
		return false, nil
	case status.GetFormatVersion() != 1 || status.GetTransactionId() != tx:
		return false, nil
	case status.GetRequestDigest() != identity.GetRequestDigest() || status.GetExecutionMode() != identity.GetExecutionMode():
		return false, nil
	case work.Attempt == 0:
		return true, nil
	}

	n := uint64(work.Attempt)
	var entries []*storage.AttemptStatus
	for _, a := range status.GetAttempts() {
		if a.GetAttemptId() == n {
			entries = append(entries, a)
		}
	}
	if len(entries) != 1 || (status.ActiveAttempt != nil && status.GetActiveAttempt() == n) {
		return false, nil
	}
	switch a := entries[0]; {
	case a.GetPhase() != storage.AttemptPhase_ATTEMPT_PHASE_TERMINAL:
		return false, nil
	case a.GetOutcome() == storage.AttemptOutcome_ATTEMPT_OUTCOME_UNSPECIFIED || a.GetOutcome() == storage.AttemptOutcome_ATTEMPT_OUTCOME_PENDING:
		return false, nil
	}

	lifetimes := &storage.LifetimesRecord{}
	if ok, err := c.record(ctx, "control/lifetimes.pb", lifetimes); err != nil || !ok || lifetimes.GetFormatVersion() != 1 {
		return false, err
	}
	for _, g := range lifetimes.GetRegistrations() {
		a := g.GetAttempt()
		if a.GetTransactionId() == tx && a.GetAttemptId() == n && g.GetState() != storage.RegistrationState_REGISTRATION_STATE_CLOSED {
			return false, nil
		}
	}
	if r := lifetimes.GetReservation(); r.GetTransactionId() == tx && r.GetAttemptId() == n {
		return false, nil
	}
	return true, nil
}

// record reads the record at rel through c's transport into m. It reports false without an error when the record is
// absent, or does not decode exactly into m with no unknown top-level field.
func (c *chClient) record(ctx context.Context, rel string, m proto.Message) (bool, error) {
	obj, err := c.store.Get(ctx, rel)
	if err != nil {
		if chStatus(err) == 404 {
			return false, nil
		}
		return false, err
	}
	data, err := chReadAll(ctx, obj, true)
	if err != nil {
		return false, err
	}
	if err := proto.Unmarshal(data, m); err != nil || len(m.ProtoReflect().GetUnknown()) != 0 {
		return false, nil
	}
	return true, nil
}

// chReadAll reads obj's body to its verified end, closes it and requires exactly the object's size. It keeps the
// bytes only when keep is set.
func chReadAll(ctx context.Context, obj blob.Object, keep bool) ([]byte, error) {
	var (
		data []byte
		n    int64
		err  error
	)
	if keep {
		data, err = io.ReadAll(obj.Body)
		n = int64(len(data))
	} else {
		n, err = io.Copy(io.Discard, obj.Body)
	}
	if cerr := obj.Body.Close(); err == nil {
		err = cerr
	}
	switch {
	case err != nil:
		return nil, err
	case n != obj.Ref.Size:
		return nil, errors.E(ctx, errors.CatStorage, errors.TypeObjectUnavailable,
			fmt.Errorf("control dispatcher: read %d bytes of %s, whose size is %d", n, obj.Ref.Location, obj.Ref.Size))
	}
	return data, nil
}

// Close stops the client and joins its calls in progress. It releases no lease, closes no backend and keeps the
// shared model; calls after it fail.
func (c *chClient) Close(ctx context.Context) error {
	d := c.d
	d.mu.Lock()
	c.closed = true
	d.notifyLocked()
	d.mu.Unlock()
	return d.await(ctx, func() bool { return c.active == 0 })
}

// chBody is a Put body over bytes the dispatcher owns.
type chBody struct {
	data []byte
	off  int
}

func (b *chBody) ReadContext(ctx context.Context, p []byte) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if b.off >= len(b.data) {
		return 0, io.EOF
	}
	n := copy(p, b.data[b.off:])
	b.off += n
	return n, nil
}

func chIsCounted(rel string) bool {
	return slices.ContainsFunc(chCounted, func(p string) bool { return strings.HasPrefix(rel, p) && len(rel) > len(p) })
}

// chAnswered reports a write answered with a 4xx other than 408: its one request is no longer in flight.
func chAnswered(err error) bool {
	s := chStatus(err)
	return s >= 400 && s < 500 && s != 408
}

func chStatus(err error) int {
	var re *blob.ResponseError
	if errors.As(err, &re) {
		return re.StatusCode
	}
	return 0
}

func chInvalid(ctx context.Context, format string, args ...any) error {
	return errors.ErrInvalidArgument(ctx, fmt.Errorf("control dispatcher: "+format, args...))
}

func chExhausted(ctx context.Context, format string, args ...any) error {
	return errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, fmt.Errorf("control dispatcher: "+format, args...))
}

func chUnavailable(ctx context.Context, format string, args ...any) error {
	return errors.E(ctx, errors.CatResource, errors.TypeTemporaryUnavailable, fmt.Errorf("control dispatcher: "+format, args...))
}

// chState is a copy of the dispatcher's accounting.
type chState struct {
	Cut          chCut
	Refreshes    int
	Settled      int64
	Debt         int64
	Reserved     int64
	PendingOps   int
	PendingBytes int64
	Anchors      map[string]int64
}

func (d *chDispatcher) state() chState {
	d.mu.Lock()
	defer d.mu.Unlock()
	return chState{
		Cut: d.cut, Refreshes: d.refreshes, Settled: d.settled, Debt: d.debt, Reserved: d.reserved,
		PendingOps: d.pendingOps, PendingBytes: d.pendingBytes, Anchors: maps.Clone(d.anchors),
	}
}

// bound is the accounted upper bound on retained bytes: the cut, growth settled since it began, and pending debt.
func (d *chDispatcher) bound() int64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.cut.Observed + (d.settled - d.cut.Mark) + d.debt
}

// op returns a copy of the recorded operation id.
func (d *chDispatcher) op(id uuid.UUID) (chOp, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	op := d.ops[id]
	if op == nil {
		return chOp{}, false
	}
	cp := *op
	cp.data = nil
	return cp, true
}

// work returns a copy of an enrolled work.
func (d *chDispatcher) work(w catalog.ControlWork) (chWork, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if rec := d.works[w]; rec != nil {
		return *rec, true
	}
	return chWork{}, false
}

// chActual is the retained bytes the backend actually stores under the counted prefixes.
func chActual(fb *fakeBlob) int64 {
	fb.mu.Lock()
	defer fb.mu.Unlock()
	var total int64
	for name, o := range fb.blobs {
		if chIsCounted(strings.TrimPrefix(name, fb.base)) && strings.HasPrefix(name, fb.base) {
			total += int64(len(o.data))
		}
	}
	return total
}

// chCheckBound reports a model whose accounted bound is below what the backend actually retains.
func chCheckBound(d *chDispatcher) string {
	if actual, bound := chActual(d.fb), d.bound(); actual > bound {
		return fmt.Sprintf("backend retains %d control bytes but the model accounts for at most %d: %+v", actual, bound, d.state())
	}
	return ""
}
