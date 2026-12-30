package catalog

import (
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	dependency "github.com/element-of-surprise/iceflow/service/internal/required"
	"github.com/gostdlib/base/concurrency/sync"
)

// dispatchClient is the private, limited catalog attachment. All its target I/O uses one scoped Blob client,
// including lease operations and writes: a legacy pool's caller-supplied client, or a client from a canonical pool's
// own factory, which then also carries its provider records. Recovery is shared with its domain. No production
// dispatcher constructs it. Deletes and writes outside the supported transaction transitions always fail closed.
type dispatchClient struct {
	*identityClient
	incarnation string
	leasesMu    sync.Mutex
	leases      [3]leaseReceipt
}

// leaseReceipt retains only a local acknowledgement, not proof of continuing lease ownership. Concurrent
// acquisitions on one name can leave no receipt: only a success with no overlapping acquisition is recorded.
type leaseReceipt struct {
	id        blob.LeaseID
	inflight  int
	candidate blob.LeaseID
}

// bind checks the catalog's attachment policy for a legacy pool without I/O. The caller must supply a distinct
// trusted target client per attachment, scoped to the same authoritative backend as the domain; neither the interface
// nor an incarnation string proves deployment identity. Closing the attachment does not close this borrowed store. It
// refuses every canonically bound pool before any I/O: only bindCanonical attaches those, with their own clients.
func (d *identityDomain) bind(ctx context.Context, args ControlAttachArgs, target blob.Store) (*dispatchClient, error) {
	if err := d.checkAttach(ctx, args); err != nil {
		return nil, err
	}
	if dependency.Missing(target) || d.pool.bound {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("catalog attachment target client is missing or overrides a canonical pool's"))
	}
	c := d.attach()
	c.pool.targets = target
	return &dispatchClient{identityClient: c, incarnation: args.Incarnation}, nil
}

// checkAttach checks the context and the attachment's incarnation, scope and capacity against the domain's pool,
// without I/O.
func (d *identityDomain) checkAttach(ctx context.Context, args ControlAttachArgs) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if d == nil || args.Scope.Validate() != nil || args.Scope != d.pool.scope || !canonicalUUID(args.Incarnation) ||
		args.RetainedControlBytes <= 0 || args.RetainedControlBytes != d.pool.capacity {
		return errors.ErrInvalidArgument(ctx, errors.New("invalid incarnation, scope or capacity for catalog attachment"))
	}
	return nil
}

// Get returns one scoped object; its body is caller-owned after Get returns and must be closed by the caller.
func (c *dispatchClient) Get(ctx context.Context, location string) (blob.Object, error) {
	if err := c.enter(ctx); err != nil {
		return blob.Object{}, err
	}
	defer c.leave()
	return c.pool.targets.Get(ctx, location)
}

// List joins the entire scoped listing, including visitor calls, before returning.
func (c *dispatchClient) List(ctx context.Context, prefix string, visit func(blob.ObjectInfo) error) error {
	if err := c.enter(ctx); err != nil {
		return err
	}
	defer c.leave()
	return c.pool.targets.List(ctx, prefix, visit)
}

// Delete refuses destructive work; this attachment has no deletion-accounting protocol.
func (c *dispatchClient) Delete(ctx context.Context, location string, tag blob.ETag) error {
	if err := c.enter(ctx); err != nil {
		return err
	}
	defer c.leave()
	return unsupported(ctx, "catalog dispatch attachment does not support deletion")
}

// leaseTarget allows only the catalog's canonical admission anchors. This is a location check, not ownership
// evidence; the per-attachment Blob client enforces acquisition ID uniqueness, finite durations and provenance.
func (c *dispatchClient) leaseTarget(ctx context.Context, location string) (int, error) {
	l := newLayout(c.pool.scope)
	for i, name := range [...]string{lifetimesName, publicationName, currentName} {
		if location == l.location(name) {
			return i, nil
		}
	}
	return 0, unsupported(ctx, "unsupported catalog dispatch lease target")
}

// AcquireLease makes one acquisition request on this attachment's target client. A malformed success or an
// ambiguous acquisition leaves no local receipt. An inconsistent success needs best-effort release, not a retry.
func (c *dispatchClient) AcquireLease(ctx context.Context, args blob.LeaseArgs) (blob.Time, error) {
	if err := c.enter(ctx); err != nil {
		return blob.Time{}, err
	}
	defer c.leave()
	i, err := c.leaseTarget(ctx, args.Location)
	if err != nil {
		return blob.Time{}, err
	}
	c.leasesMu.Lock()
	slot := &c.leases[i]
	slot.inflight++
	slot.candidate = args.ID
	if slot.inflight > 1 {
		slot.candidate = blob.LeaseID{}
	}
	c.leasesMu.Unlock()
	t, err := c.pool.targets.AcquireLease(ctx, args)
	c.leasesMu.Lock()
	if err == nil {
		slot.id = blob.LeaseID{}
		if cause := roundTrip(t); cause != nil {
			err = leaseReceiptError(ctx, cause)
		} else if slot.candidate == args.ID {
			slot.id = args.ID
		}
	} else if kindOf(err) == errors.TypeAmbiguousAcquisition {
		slot.id = blob.LeaseID{}
	}
	slot.inflight--
	if slot.inflight == 0 {
		slot.candidate = blob.LeaseID{}
	}
	c.leasesMu.Unlock()
	return t, err
}

// RenewLease forwards renewal only on a supported anchor through the same target client. A malformed
// nil-error response supplies no evidence that the earlier lease was extended.
func (c *dispatchClient) RenewLease(ctx context.Context, location string, id blob.LeaseID) (blob.Time, error) {
	if err := c.enter(ctx); err != nil {
		return blob.Time{}, err
	}
	defer c.leave()
	if _, err := c.leaseTarget(ctx, location); err != nil {
		return blob.Time{}, err
	}
	t, err := c.pool.targets.RenewLease(ctx, location, id)
	if err == nil {
		if cause := roundTrip(t); cause != nil {
			return t, errors.E(ctx, errors.CatInternal, errors.TypeInternal, cause)
		}
	}
	return t, err
}

// ReleaseLease forwards release only on a supported anchor through the same target client.
func (c *dispatchClient) ReleaseLease(ctx context.Context, location string, id blob.LeaseID) error {
	if err := c.enter(ctx); err != nil {
		return err
	}
	defer c.leave()
	i, err := c.leaseTarget(ctx, location)
	if err != nil {
		return err
	}
	c.leasesMu.Lock()
	slot := &c.leases[i]
	if slot.id == id {
		slot.id = blob.LeaseID{}
	}
	if slot.candidate == id {
		slot.candidate = blob.LeaseID{}
	}
	c.leasesMu.Unlock()
	return c.pool.targets.ReleaseLease(ctx, location, id)
}

// sawReservationLeases reports positive local acquisition receipts for both names, invalidated at release start.
// This does not account for expiry, process replacement or external activity and is never a publication fence.
func (c *dispatchClient) sawReservationLeases(gate, lane blob.LeaseID) bool {
	c.leasesMu.Lock()
	defer c.leasesMu.Unlock()
	return gate != (blob.LeaseID{}) && lane != (blob.LeaseID{}) && gate != lane &&
		c.leases[0].id == gate && c.leases[1].id == lane && c.leases[0].inflight == 0 && c.leases[1].inflight == 0
}

// Write enrolls supported catalog requests and never falls back to a direct target Put.
func (c *dispatchClient) Write(ctx context.Context, w ControlWrite) (blob.WriteResult, error) {
	if !w.RegisterRead.IsZero() {
		if !w.RenewReader.IsZero() || w.Work.Attempt != 1 || w.Work.Transaction == "" || w.Use != ControlNewGrowth || w.Begin != nil || w.Put.Location != newLayout(c.pool.scope).location(lifetimesName) {
			return blob.WriteResult{}, unsupported(ctx, "read registration selector outside a first attempt registry insertion")
		}
		if err := c.enter(ctx); err != nil {
			return blob.WriteResult{}, err
		}
		defer c.leave()
		return c.insertCursor(ctx, w)
	}
	if !w.RenewReader.IsZero() && (w.Work != (ControlWork{}) || w.Use != ControlRequired || w.Begin != nil || w.Put.Location != newLayout(c.pool.scope).location(lifetimesName)) {
		return blob.WriteResult{}, unsupported(ctx, "cursor renewal selector on a non-registry request")
	}
	if w.Work == (ControlWork{}) && w.Use == ControlNewGrowth {
		if err := c.enter(ctx); err != nil {
			return blob.WriteResult{}, err
		}
		defer c.leave()
		if w.Put.Location == newLayout(c.pool.scope).location(lifetimesName) {
			return c.insertCursor(ctx, w)
		}
		return c.createCursorRoots(ctx, w)
	}
	if w.Use == ControlRequired && (w.Work.Attempt == 1 || w.Put.Location == newLayout(c.pool.scope).location(lifetimesName)) {
		if err := c.enter(ctx); err != nil {
			return blob.WriteResult{}, err
		}
		defer c.leave()
		if w.Work.Attempt == 1 {
			return c.pool.failAdmission(ctx, w, c)
		}
		return c.maintainRegistry(ctx, w)
	}
	if w.Work.Attempt == 1 && w.Use == ControlNewGrowth && w.Begin == nil && w.Put.Location == newLayout(c.pool.scope).location(lifetimesName) {
		if err := c.enter(ctx); err != nil {
			return blob.WriteResult{}, err
		}
		defer c.leave()
		return c.installReservation(ctx, w)
	}
	if w.Work.Attempt == 1 && w.Use == ControlNewGrowth && w.Begin == nil && w.Put.Location == newLayout(c.pool.scope).location(rootsName(digestText(w.Put.SHA256))) {
		if err := c.enter(ctx); err != nil {
			return blob.WriteResult{}, err
		}
		defer c.leave()
		return c.createCursorRoots(ctx, w)
	}
	if w.Work.Attempt == 1 && w.Use == ControlNewGrowth && w.Begin == nil && w.Put.Location == newLayout(c.pool.scope).location(intentName(w.Work.Transaction, 1)) {
		if err := c.enter(ctx); err != nil {
			return blob.WriteResult{}, err
		}
		defer c.leave()
		return c.createReadIntent(ctx, w)
	}
	if w.Work.Attempt == 1 && w.Use == ControlNewGrowth && w.Begin == nil {
		for _, part := range [...]readPart{readUpload, readResult} {
			if w.Put.Location == newLayout(c.pool.scope).location(c.pool.readName(w.Work.Transaction, part)) {
				if err := c.enter(ctx); err != nil {
					return blob.WriteResult{}, err
				}
				defer c.leave()
				return c.createReadOutput(ctx, w, part)
			}
		}
	}
	return c.write(ctx, w)
}

// Refresh reconciles this pool and takes a bracketed inventory. It grants no admission permit.
func (c *dispatchClient) Refresh(ctx context.Context) error { return c.refresh(ctx) }

// Reconcile verifies effects for a supported work item using this attachment's target client.
func (c *dispatchClient) Reconcile(ctx context.Context, w ControlWork) error {
	return c.reconcile(ctx, w)
}

// Close joins admitted calls without replaying pending effects or closing borrowed stores or returned bodies.
func (c *dispatchClient) Close(ctx context.Context) error { return c.close(ctx) }
