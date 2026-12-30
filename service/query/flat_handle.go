package query

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"math"
	"time"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// Issue opens one pooled native scan and returns a process-local handle instead of transferring the cursor.
// Only this pool (including copies) can recognize it. The caller should close it; [FlatPagePool.Reap] can
// reclaim expired issues but is not automatically scheduled.
func (p *FlatPagePool) Issue(ctx context.Context, args FlatPageArgs) (string, error) {
	opening, err := p.IssueWithMetadata(ctx, args)
	return opening.Handle, err
}

// FlatOpening describes a successful local flat scan at issuance. It contains no rows or credentials.
type FlatOpening struct {
	// Handle is the opaque owner-bound token recognized by the issuing pool.
	Handle string
	// Snapshot is the exact catalog snapshot against which the native table was checked.
	Snapshot model.SnapshotID
	// RegistrationExpiry is the UTC registration expiry saved at opening. It is not a guarantee of cursor
	// availability: local timeouts, revocation or closure may end access earlier; successful fetches renew.
	RegistrationExpiry time.Time
	// Schema preserves the ordered columns of the materialized batch, including for an empty scan.
	Schema model.ResultSchema
	// Rows is the per-page row ceiling.
	Rows int
	// Bytes is the encoded FetchCursorResponse byte ceiling, excluding transport framing.
	Bytes int64
}

// IssueWithMetadata returns the handle, snapshot, ordered result schema and page limits from one protected open.
// It neither fetches page zero nor grants later fetch authority. Failure exposes no partial opening.
// It supplies no routing endpoint or process-incarnation proof.
func (p *FlatPagePool) IssueWithMetadata(ctx context.Context, args FlatPageArgs) (FlatOpening, error) {
	return p.issue(ctx, func(context.Context) (FlatPageArgs, error) { return args, nil })
}

// issue charges capacity and registers shutdown cancellation before selection, scan or projection.
func (p *FlatPagePool) issue(ctx context.Context, selectArgs func(context.Context) (FlatPageArgs, error)) (FlatOpening, error) {
	owner, err := auth.Principal(ctx)
	if err != nil {
		return FlatOpening{}, err
	}
	if p == nil || p.capacity == nil {
		return FlatOpening{}, errors.ErrInvalidArgument(ctx, errors.New("flat cursor pool not initialized"))
	}
	c := p.capacity
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return FlatOpening{}, closedIssuer(ctx)
	}
	if c.issued == math.MaxUint64 {
		c.mu.Unlock()
		return FlatOpening{}, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.Join(errors.New("cursor handle space exhausted"), errors.ErrPermanent))
	}
	if err := c.reserve(ctx, owner); err != nil {
		c.mu.Unlock()
		return FlatOpening{}, err
	}
	c.issued++
	number := c.issued
	call, cancel := context.WithCancel(ctx)
	if len(c.pending) == 0 {
		c.idle = make(chan struct{})
	}
	c.pending[number] = cancel
	c.mu.Unlock()
	args, err := selectArgs(call)
	var r *FlatPages
	var schema model.ResultSchema
	if err == nil {
		r, schema, err = openFlatPages(call, args)
	}
	cancel()
	if err != nil {
		c.finishIssue(owner, number, nil)
		return FlatOpening{}, err
	}
	var token [8 + sha256.Size]byte
	binary.BigEndian.PutUint64(token[:8], number)
	copy(token[8:], c.handleMAC(owner, token[:8]))
	r.state.refund = func() { c.release(owner, number) }
	if c.finishIssue(owner, number, r) {
		// CloseIssuer takes a second inventory after joining pending opens.
		return FlatOpening{}, closedIssuer(ctx)
	}
	return FlatOpening{Handle: hex.EncodeToString(token[:]), Snapshot: args.Read.Snapshot, Schema: schema,
		RegistrationExpiry: r.state.openingExpiry, Rows: args.Rows, Bytes: args.Bytes}, nil
}

// finishIssue atomically transfers the reservation to the live cursor or refunds a failed open before waking closers.
func (c *flatCapacity) finishIssue(owner model.Principal, number uint64, r *FlatPages) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.pending, number)
	if r == nil {
		c.releaseLocked(owner, number)
	} else {
		c.live[number] = r
	}
	if len(c.pending) == 0 {
		close(c.idle)
		c.idle = nil
	}
	return c.closed
}

// handleMAC authenticates the fixed-width serial and the complete length-delimited principal under an issuer-only key.
func (c *flatCapacity) handleMAC(owner model.Principal, serial []byte) []byte {
	h := hmac.New(sha256.New, c.key[:])
	h.Write(serial)
	for _, field := range []string{owner.Provider, owner.TenantID, owner.SubjectID} {
		var size [8]byte
		binary.BigEndian.PutUint64(size[:], uint64(len(field)))
		h.Write(size[:])
		h.Write([]byte(field))
	}
	return h.Sum(nil)
}

// lookup verifies issuer and owner even for a retired handle. Only a genuine retired handle can miss without error.
func (p *FlatPagePool) lookup(ctx context.Context, handle string, fetch bool) (*FlatPages, error) {
	owner, err := auth.Principal(ctx)
	if err != nil {
		return nil, err
	}
	if p == nil || p.capacity == nil {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("flat cursor pool not initialized"))
	}
	c := p.capacity
	var token [8 + sha256.Size]byte
	if len(handle) != hex.EncodedLen(len(token)) {
		return nil, lostHandle(ctx)
	}
	if _, err := hex.Decode(token[:], []byte(handle)); err != nil || hex.EncodeToString(token[:]) != handle ||
		!hmac.Equal(token[8:], c.handleMAC(owner, token[:8])) {
		return nil, lostHandle(ctx)
	}
	c.mu.Lock()
	if fetch && c.closed {
		c.mu.Unlock()
		return nil, closedIssuer(ctx)
	}
	r := c.live[binary.BigEndian.Uint64(token[:8])]
	c.mu.Unlock()
	return r, nil
}

// lostHandle hides whether another principal or issuer owns the handle. It never echoes handle contents.
func lostHandle(ctx context.Context) error {
	return errors.E(ctx, errors.CatQuery, errors.TypeCursorLost, errors.Join(errors.New("cursor handle unavailable"), errors.ErrPermanent))
}

// Fetch locates an issued handle for the authenticated request principal. Pages, even replays, separately require
// a fresh credential, current READ grants and a live registration. A retired owner-authenticated handle has
// ended its lifetime, whether explicitly closed or reaped; an unrecognized handle is lost. No tombstone is kept.
func (p *FlatPagePool) Fetch(ctx context.Context, cred auth.Credential, handle string, page uint64) (*pb.FetchCursorResponse, error) {
	r, err := p.lookup(ctx, handle, true)
	if err != nil {
		return nil, err
	}
	if r == nil {
		return nil, errors.E(ctx, errors.CatQuery, errors.TypeCursorExpired, errors.Join(errors.New("issued cursor no longer live"), errors.ErrPermanent))
	}
	return r.Fetch(ctx, cred, page)
}

// CloseHandle closes an issued handle for its authenticated original principal. Failed cleanup remains owned and
// retryable. After success, repeat closes succeed without retaining a tombstone. No administrator override is made.
func (p *FlatPagePool) CloseHandle(ctx context.Context, handle string) error {
	r, err := p.lookup(ctx, handle, false)
	if err != nil || r == nil {
		return err
	}
	return r.Close(ctx)
}
