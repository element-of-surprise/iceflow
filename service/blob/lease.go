package blob

import (
	"fmt"
	"net/http"
	"strings"
	"time"
	"uuid"

	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/lease"
	"github.com/gostdlib/base/concurrency/sync"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
)

const (
	minLease = 15 * time.Second
	maxLease = 60 * time.Second
)

// leaseState is where one lease acquisition stands locally.
type leaseState uint8

const (
	// leasePending is an acquisition being sent.
	leasePending leaseState = iota
	// leaseHeld is a confirmed acquisition whose lease Azure holds until at least its deadline.
	leaseHeld
	// leaseExpired is a held lease whose deadline passed. No later answer makes it held again; it can only be released.
	leaseExpired
	// leaseUncertain is an acquisition or release that may or may not have taken effect; it can only be released.
	leaseUncertain
	// leaseRejected is an acquisition that certainly did not take effect.
	leaseRejected
	// leaseLost is a lease Azure reported missing or held under another ID.
	leaseLost
	// leaseReleased is a lease Azure confirmed released.
	leaseReleased
)

// leaseOp is the renewal or release in flight for one lease.
type leaseOp uint8

const (
	opNone leaseOp = iota
	opRenew
	opRelease
)

// leaseRecord is the local evidence for one lease ID. Records are never removed, so an ID is never sent twice.
type leaseRecord struct {
	name     string
	duration time.Duration
	state    leaseState
	// deadline is the local time before which Azure certainly still holds a held lease: the send time of the last
	// confirmed acquisition or renewal plus the lease duration.
	deadline time.Time
	busy     leaseOp
}

// registry retires every lease ID this client sends. It holds at most limit records and never evicts one.
type registry struct {
	mu      sync.Mutex
	limit   int
	now     func() time.Time
	records map[LeaseID]*leaseRecord
}

func newRegistry(limit int, now func() time.Time) *registry {
	return &registry{limit: limit, now: now, records: map[LeaseID]*leaseRecord{}}
}

// reserve retires id before its acquisition is sent.
func (r *registry) reserve(ctx context.Context, id LeaseID, name string, duration time.Duration) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	switch {
	case r.records[id] != nil:
		return errors.ErrInvalidArgument(ctx, errors.New("lease ID was already given to this client"))
	case len(r.records) >= r.limit:
		err := errors.Join(errors.New("client has used all of its LeaseAcquisitions"), errors.ErrPermanent)
		return errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, err)
	}
	r.records[id] = &leaseRecord{name: name, duration: duration, state: leasePending}
	return nil
}

// settle records the outcome of id's acquisition.
func (r *registry) settle(id LeaseID, state leaseState, deadline time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.records[id].state, r.records[id].deadline = state, deadline
}

// lookup returns id's record if it was acquired for name.
func (r *registry) lookup(ctx context.Context, id LeaseID, name string) (*leaseRecord, error) {
	rec := r.records[id]
	switch {
	case rec == nil:
		return nil, errors.ErrInvalidArgument(ctx, errors.New("lease ID was never acquired by this client"))
	case rec.name != name:
		return nil, errors.ErrInvalidArgument(ctx, errors.New("lease ID was acquired for another location"))
	}
	return rec, nil
}

// expire marks a held lease expired for good once now reaches its deadline.
func (rec *leaseRecord) expire(now time.Time) {
	if rec.state == leaseHeld && !now.Before(rec.deadline) {
		rec.state = leaseExpired
	}
}

// usable permits a request that relies on id's authority at name at time now: the lease must be confirmed,
// unexpired and not being released. The caller holds r.mu.
func (r *registry) usable(ctx context.Context, id LeaseID, name string, now time.Time) error {
	rec, err := r.lookup(ctx, id, name)
	if err != nil {
		return err
	}
	rec.expire(now)
	if rec.state != leaseHeld || rec.busy == opRelease {
		return refused(ctx, "lease is not held within its conservative expiry")
	}
	return nil
}

// check permits a write conditioned on id at name now.
func (r *registry) check(ctx context.Context, id LeaseID, name string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.usable(ctx, id, name, r.now())
}

// gate returns the check that the transport applies at the moment it sends a request relying on id at name, after
// the token policy, however long that took.
func (r *registry) gate(ctx context.Context, id LeaseID, name string) func(time.Time) error {
	return func(now time.Time) error {
		r.mu.Lock()
		defer r.mu.Unlock()
		return r.usable(ctx, id, name, now)
	}
}

// begin starts a renewal or release of id at name.
func (r *registry) begin(ctx context.Context, id LeaseID, name string, op leaseOp) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	rec, err := r.lookup(ctx, id, name)
	if err != nil {
		return err
	}
	rec.expire(r.now())
	switch {
	case rec.busy != opNone:
		return refused(ctx, "lease already has a renewal or release in flight")
	case op == opRenew && rec.state != leaseHeld:
		return refused(ctx, "lease is not held within its conservative expiry")
	case op == opRelease && rec.state != leaseHeld && rec.state != leaseUncertain && rec.state != leaseExpired:
		return refused(ctx, "lease is not held, expired or uncertain")
	}
	rec.busy = op
	return nil
}

// idle ends id's renewal or release without changing what is known about the lease.
func (r *registry) idle(id LeaseID) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.records[id].busy = opNone
}

// end ends id's renewal or release in a state that no longer depends on the lease's deadline.
func (r *registry) end(id LeaseID, state leaseState) {
	r.mu.Lock()
	defer r.mu.Unlock()
	rec := r.records[id]
	rec.state, rec.deadline, rec.busy = state, time.Time{}, opNone
}

// renewed ends id's confirmed renewal sent at sentAt and answered at receivedAt. The new deadline applies only if the
// renewal was answered, and is accepted now, before the deadline it replaces and nothing else ended the lease
// meanwhile; otherwise the lease is expired for good.
func (r *registry) renewed(id LeaseID, sentAt, receivedAt time.Time) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	rec := r.records[id]
	rec.busy = opNone
	rec.expire(r.now())
	rec.expire(receivedAt)
	if rec.state != leaseHeld {
		return false
	}
	rec.deadline = sentAt.Add(rec.duration)
	return true
}

func refused(ctx context.Context, msg string) error {
	return errors.E(ctx, errors.CatStorage, errors.TypePreconditionFailed, errors.New(msg))
}

// leaseClient returns the SDK lease client for id at name. Azure receives id in canonical lowercase form.
func (a *Azure) leaseClient(ctx context.Context, name string, id LeaseID) (*lease.BlobClient, error) {
	s := uuid.UUID(id).String()
	client, err := lease.NewBlobClient(a.client.NewBlobClient(name), &lease.BlobClientOptions{LeaseID: &s})
	if err != nil {
		return nil, errors.E(ctx, errors.CatInternal, errors.TypeInternal, err)
	}
	return client, nil
}

// AcquireLease acquires a finite lease on the blob at args.Location with the proposed ID args.ID. Every ID is
// retired before it is sent, so it is sent at most once, even when Azure throttles or refuses it, and a repeated ID
// is an InvalidArgument error. An acquisition that may have reached Azure without a confirmed, timely answer,
// including one interrupted by ctx, is AmbiguousAcquisition and leaves the ID unusable except for ReleaseLease.
// Azure holds a confirmed lease until at least the returned Time.Sent plus args.Duration.
func (a *Azure) AcquireLease(ctx context.Context, args LeaseArgs) (Time, error) {
	if err := args.validate(); err != nil {
		return Time{}, errors.ErrInvalidArgument(ctx, err)
	}
	name, err := a.scope.resolveName(args.Location)
	if err != nil {
		return Time{}, errors.ErrInvalidArgument(ctx, err)
	}
	client, err := a.leaseClient(ctx, name, args.ID)
	if err != nil {
		return Time{}, err
	}
	if err := a.leases.reserve(ctx, args.ID, name, args.Duration); err != nil {
		return Time{}, err
	}
	rctx, ex := attach(ctx)
	resp, err := client.AcquireLease(rctx, int32(args.Duration/time.Second), nil)
	timing := ex.timing
	if err != nil {
		err, unapplied := failure(ctx, kindAcquire, ex, err)
		if unapplied {
			a.leases.settle(args.ID, leaseRejected, time.Time{})
		} else {
			a.leases.settle(args.ID, leaseUncertain, time.Time{})
		}
		return timing, err
	}
	deadline := timing.Sent.Add(args.Duration)
	status := ex.status()
	var problem string
	switch {
	case status != http.StatusCreated || resp.LeaseID == nil || !strings.EqualFold(*resp.LeaseID, uuid.UUID(args.ID).String()):
		problem = fmt.Sprintf("Azure Blob answered Acquire Lease with status %d or another lease ID", status)
	case timing.Server.IsZero():
		problem = "Azure Blob answered Acquire Lease without a valid Date"
	case ctx.Err() != nil:
		problem = "Acquire Lease was answered after its context ended"
	case !timing.Received.Before(deadline) || !a.leases.now().Before(deadline):
		problem = "Acquire Lease was answered after the lease's conservative expiry"
	}
	if problem != "" {
		a.leases.settle(args.ID, leaseUncertain, time.Time{})
		cause := errors.New(problem)
		if ctx.Err() != nil {
			cause = errors.Join(cause, ctx.Err())
		}
		return timing, withCleanup(errors.E(ctx, errors.CatConflict, errors.TypeAmbiguousAcquisition, cause), ex.closeBody())
	}
	a.leases.settle(args.ID, leaseHeld, deadline)
	return timing, nil
}

// RenewLease renews a lease this client acquired at location and still holds within its conservative expiry. The
// renewal is sent only if the lease is still within that expiry when the request leaves, after any wait for a token.
// A confirmed renewal answered before the earlier expiry moves the expiry to the returned Time.Sent plus the acquired
// duration; one answered later is a DeadlineExceeded error. Once the expiry passes, the lease stays expired: no later
// answer makes it usable again and only ReleaseLease is permitted. Any other failed renewal keeps the earlier expiry,
// except that Azure reporting the lease missing or held under another ID loses it.
func (a *Azure) RenewLease(ctx context.Context, location string, id LeaseID) (Time, error) {
	name, client, err := a.leaseTarget(ctx, location, id)
	if err != nil {
		return Time{}, err
	}
	if err := a.leases.begin(ctx, id, name, opRenew); err != nil {
		return Time{}, err
	}
	rctx, ex := attach(ctx)
	ex.gate = a.leases.gate(ctx, id, name)
	resp, err := client.RenewLease(rctx, nil)
	timing := ex.timing
	if err != nil {
		err, unapplied := failure(ctx, kindLease, ex, err)
		if unapplied && lostLease(ex.status()) {
			a.leases.end(id, leaseLost)
		} else {
			a.leases.idle(id)
		}
		return timing, err
	}
	status := ex.status()
	switch {
	case status != http.StatusOK || resp.LeaseID == nil || !strings.EqualFold(*resp.LeaseID, uuid.UUID(id).String()):
		a.leases.idle(id)
		err := protocol(ctx, fmt.Sprintf("to Renew Lease has status %d or another lease ID", status))
		return timing, withCleanup(err, ex.closeBody())
	case timing.Server.IsZero():
		a.leases.idle(id)
		return timing, withCleanup(protocol(ctx, "to Renew Lease has no valid Date"), ex.closeBody())
	case !a.leases.renewed(id, timing.Sent, timing.Received):
		err := errors.New("Renew Lease was answered after the lease's conservative expiry")
		return timing, withCleanup(errors.E(ctx, errors.CatRequest, errors.TypeDeadlineExceeded, err), ex.closeBody())
	}
	return timing, nil
}

// ReleaseLease releases a lease this client acquired at location, including one whose acquisition was ambiguous or
// whose local expiry passed. A release that may have reached Azure without a confirmed answer leaves the lease
// unusable except for another ReleaseLease. A definite absence or lease conflict instead marks the ID lost locally.
// It does not cancel an earlier unanswered acquisition that has yet to take effect at the service.
func (a *Azure) ReleaseLease(ctx context.Context, location string, id LeaseID) error {
	name, client, err := a.leaseTarget(ctx, location, id)
	if err != nil {
		return err
	}
	if err := a.leases.begin(ctx, id, name, opRelease); err != nil {
		return err
	}
	rctx, ex := attach(ctx)
	_, err = client.ReleaseLease(rctx, nil)
	if err != nil {
		err, unapplied := failure(ctx, kindLease, ex, err)
		status := ex.status()
		switch {
		case unapplied && lostLease(status):
			a.leases.end(id, leaseLost)
		case unapplied:
			a.leases.idle(id)
		default:
			a.leases.end(id, leaseUncertain)
		}
		return err
	}
	if status := ex.status(); status != http.StatusOK {
		a.leases.end(id, leaseUncertain)
		return withCleanup(protocol(ctx, fmt.Sprintf("to Release Lease has status %d", status)), ex.closeBody())
	}
	a.leases.end(id, leaseReleased)
	return nil
}

// leaseTarget validates a renewal or release and returns the blob name and lease client.
func (a *Azure) leaseTarget(ctx context.Context, location string, id LeaseID) (string, *lease.BlobClient, error) {
	if id == LeaseID(uuid.Nil()) {
		return "", nil, errors.ErrInvalidArgument(ctx, errors.New("lease ID must not be the nil UUID"))
	}
	name, err := a.scope.resolveName(location)
	if err != nil {
		return "", nil, errors.ErrInvalidArgument(ctx, err)
	}
	client, err := a.leaseClient(ctx, name, id)
	if err != nil {
		return "", nil, err
	}
	return name, client, nil
}

// lostLease reports a definite answer that the lease is missing or held under another ID.
func lostLease(status int) bool {
	return status == http.StatusNotFound || status == http.StatusConflict || status == http.StatusPreconditionFailed
}
