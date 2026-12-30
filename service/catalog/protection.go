package catalog

import (
	"fmt"
	"time"

	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/values/immutable"
)

// Scope reports the storage namespace of the Store that admitted r. A nil or zero root has no scope. The returned
// configuration is not evidence that the root is still open, that a borrow is authorized or that an object exists.
func (r *ReadRoot) Scope() (Scope, bool) {
	if r == nil || r.store == nil {
		return Scope{}, false
	}
	return r.store.args.Scope, true
}

// ProtectArgs holds the required inputs of [Store.Protect].
type ProtectArgs struct {
	// Pin is the cursor that Protect admits exactly as [Store.Pin] admits it. A durable read and a writer are
	// unsupported.
	Pin PinArgs
	// Objects is the most distinct closure objects, counted by location and digest across every protected root, that
	// the admission may capture. It must be positive; a larger closure fails the admission before any registration
	// is written.
	Objects int
	// Borrows bounds all object and page borrows in progress plus [ReadBorrow] and [PageLease] references not yet
	// closed. It must be positive.
	Borrows int
	// Head, when non-nil, requires exactly one source and an explicit snapshot. After current read grants pass,
	// its selected table must match the name and metadata key, and its snapshot must match any supplied record key,
	// before its closure may be resolved.
	Head *TableHead
}

// TableHead identifies the expected catalog head of a cursor's sole source UUID. It does not identify a schema,
// ownership or constraint state. Persisted metadata keys have no length; reads verify the actual object separately.
type TableHead struct {
	// Record, unless the zero key, must match the selected catalog snapshot record's location and digest.
	Record model.ObjectKey
	// Name is the exact logical catalog name.
	Name model.TableName
	// Metadata identifies the exact stored metadata location and digest.
	Metadata model.ObjectKey
}

// validate returns a plain error that describes the first invalid field of a, or nil. Protect refuses a durable read
// and a writer before calling it; Pin's own validation of a.Pin follows.
func (a ProtectArgs) validate() error {
	switch {
	case a.Pin.Kind != PinCursor:
		return fmt.Errorf("pin kind %d is not a cursor", a.Pin.Kind)
	case a.Objects <= 0:
		return fmt.Errorf("read root object bound of %d is not positive", a.Objects)
	case a.Borrows <= 0:
		return fmt.Errorf("read root borrow bound of %d is not positive", a.Borrows)
	case a.Head != nil && (a.Pin.Sources.Len() != 1 || a.Pin.Snapshot.IsZero()):
		return fmt.Errorf("a table head requires one source and an explicit snapshot")
	}
	return nil
}

// Protect admits a cursor through the same authentication, admission, closure, tombstone and lifetime gate as
// [Store.Pin] and returns the [ReadRoot] that solely owns the durable cursor registration. The admission whose
// registration succeeds also captures its exact closure membership: every object of every protected root's resolved
// closure, keyed by location and digest. Nothing fallible follows the durable registration, so an error never leaves
// one behind; once Protect returns a root, its holder must [ReadRoot.Close] it, and the registration otherwise
// expires. The root keeps a private copy of the principal and sources, never the credential.
//
// A durable read and a writer fail with a permanent UnsupportedOperation error, and invalid [ProtectArgs] with a
// permanent InvalidArgument error, both before any I/O. A durable read is unsupported because its attempt ends only
// through [Store.CompleteRead], which needs the [Pinned] view that a root never exposes and itself ends the
// registration, so a root could neither complete it nor wait for its borrows first. A closure of more than Objects
// distinct objects fails with a permanent resource ResourceExhausted error before any registration is written. Every
// head mismatch fails with InvalidArgument before closure resolution or registration. Every other failure is Pin's.
func (s *Store) Protect(ctx context.Context, args ProtectArgs) (*ReadRoot, error) {
	switch args.Pin.Kind {
	case PinDurableRead:
		return nil, unsupported(ctx, "a durable read's registration is not a read root")
	case PinWriter:
		return nil, unsupported(ctx, "a writer's registration is not a read root")
	}
	if err := args.validate(); err != nil {
		return nil, errors.ErrInvalidArgument(ctx, err)
	}
	if err := s.begin(ctx); err != nil {
		return nil, err
	}
	defer s.end()

	p, err := s.pinning(ctx, args.Pin)
	if err != nil {
		return nil, err
	}
	p.capture = args.Objects
	if args.Head != nil {
		head := *args.Head
		p.head = &head
	}
	pinned, err := s.pin(ctx, &p)
	if err != nil {
		return nil, err
	}
	return newReadRoot(s, &p, pinned.Registration, args.Borrows), nil
}

// newReadRoot returns the root of reg, which pin admitted for the cursor p, holding at most borrows references at
// once. It copies every retained input and cannot fail. Its lifetime signal is independent of request values:
// keeping the opening RPC's context would also retain its incoming authorization metadata.
func newReadRoot(s *Store, p *pinning, reg model.Registration, borrows int) *ReadRoot {
	rctx, cancel := context.WithCancelCause(context.Background())
	return &ReadRoot{
		store:     s,
		reg:       reg,
		principal: p.args.Principal,
		sources:   immutable.NewSlice(p.args.Sources.Copy()),
		objects:   p.objects,
		limit:     borrows,
		ctx:       rctx,
		cancel:    cancel,
	}
}

// ReadRoot is the sole owner of one durable cursor registration that [Store.Protect] admitted, and of the exact
// closure membership that admission captured. It is an opaque capability, not a reusable authorization: every
// [ReadRoot.Borrow] authenticates a fresh credential, checks current grants and durably renews the registration
// before it grants a [ReadBorrow] of one captured object. [ReadRoot.BorrowPage] uses the same admission and
// shared bound without selecting an object. Its methods are safe for concurrent use.
//
// A ReadRoot must not be copied: it holds a lock, its counted references and its one release, and a copy would split
// the bookkeeping by which Close waits for every borrow and releases the registration only once. Share the *ReadRoot
// that Protect returned instead.
//
// The holder must stop using every borrow and then call [ReadRoot.Close], which waits for each one to be closed
// before it releases the registration through [Store.Release]; it must not release the registration any other way.
// A root must be closed before its Store's Close, which otherwise leaves the registration to expire.
type ReadRoot struct {
	// store is the Store that admitted the root; it is nil only in a zero ReadRoot.
	store *Store
	// reg is the admitted registration handle. Renew and Release match it by identity, not by ExpiresAt, so it never
	// changes.
	reg model.Registration
	// principal is the admitted principal, whom each Borrow's credential must prove.
	principal model.Principal
	// sources is a private copy of the admitted source tables, whose current READ grants each Borrow checks.
	sources immutable.Slice[model.TableID]
	// objects is the captured closure membership. It never changes once Protect returns.
	objects map[model.ObjectKey]ClosureObject
	// locationsOnce builds locations only for roots that resolve a location after checking current grants.
	locationsOnce sync.Once
	// locations maps each captured location to its complete key, or a zero key if more than one digest uses it.
	locations map[string]model.ObjectKey
	// limit is the most references the root holds at once.
	limit int
	// ctx is canceled once Close starts; every borrow's context derives from it.
	ctx context.Context
	// cancel cancels ctx with the cause that Close gives.
	cancel context.CancelCauseFunc

	// mu guards the fields below. It is held only for bookkeeping and clock reads, never across I/O, a wait or a Store
	// operation.
	mu sync.Mutex
	// refs counts the borrows in progress and the borrows not yet closed.
	refs int
	// closing reports that Close has started; no borrow is admitted after it.
	closing bool
	// idle, when set, is closed once refs reaches zero while closing.
	idle chan struct{}
	// call is the release in progress, if any.
	call *releaseCall
	// released reports that a Release has succeeded.
	released bool
}

// releaseCall is one Release of a root that concurrent Closes share.
type releaseCall struct {
	// done is closed once the Release returned and err is set.
	done chan struct{}
	// err is the Release's error.
	err error
}

// Borrow admits one reference to the object of key under the root. It requires key to be one the root captured,
// authenticates credential as the root's principal, reads the authenticated current catalog, checks the current
// READ grants on the root's sources and then durably renews the registration with [Store.Renew]. The borrow's
// protection ends at the fixed local instant that renewal returned; a later Borrow never extends it, and a
// registration that expired is never revived. The root is checked again after the fallible steps, so a borrow is
// never granted once Close has started.
//
// A nil or zero root, or a key the root does not hold, fails with a permanent InvalidArgument error before any I/O. A
// root whose Close has started fails with a permanent PreconditionFailed error, and a root that holds Borrows
// references with a retryable resource ResourceExhausted error. Authentication, authorization and Renew failures are
// returned as they are classified; an expired registration is a permanent CursorExpired error. Every error returns
// the reference it counted.
func (r *ReadRoot) Borrow(ctx context.Context, key model.ObjectKey, credential auth.Credential) (*ReadBorrow, error) {
	if r == nil || r.store == nil {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("borrow of a read root that Protect did not return"))
	}
	object, ok := r.objects[key]
	if !ok {
		return nil, errors.ErrInvalidArgument(ctx, fmt.Errorf("read root does not protect object %s with that digest", key.Location()))
	}
	return r.admitObject(ctx, credential, func() (model.ObjectRef, error) { return object.Ref, nil })
}

// BorrowLocation borrows the unique captured object at the exact, unnormalized location in the requested role.
// Unlike [ReadRoot.Borrow], which checks its supplied complete key before I/O, it authenticates the credential
// and checks current grants before resolving a location in a root-local index built on first use. The index caches
// only membership, never credentials, grants or lease expiry. Missing, ambiguous and wrong-role locations disclose
// no digest and do not renew the registration. Success has the same fixed expiry and Close obligation as Borrow.
func (r *ReadRoot) BorrowLocation(ctx context.Context, location string, role ObjectRole, credential auth.Credential) (*ReadBorrow, error) {
	if r == nil || r.store == nil || location == "" || role <= RoleUnknown || role > RoleIndexRun {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("invalid captured object selection"))
	}
	return r.admitObject(ctx, credential, func() (model.ObjectRef, error) {
		key, ok := r.locationKey(location)
		if !ok {
			return model.ObjectRef{}, errors.ErrInvalidArgument(ctx, errors.New("object is not in the selected closure"))
		}
		found := r.objects[key]
		if key.Location() == "" || found.Role != role {
			return model.ObjectRef{}, errors.ErrInvalidArgument(ctx, errors.New("ambiguous or wrong-role object in the selected closure"))
		}
		return found.Ref, nil
	})
}

// locationKey indexes the immutable captured membership on first use. A present zero key denotes an ambiguous
// location, not an all-zero digest; a complete key always has a nonempty location. It does not authorize a borrow.
func (r *ReadRoot) locationKey(location string) (model.ObjectKey, bool) {
	r.locationsOnce.Do(func() {
		r.locations = make(map[string]model.ObjectKey, len(r.objects))
		for key := range r.objects {
			name := key.Location()
			if _, exists := r.locations[name]; exists {
				key = model.ObjectKey{}
			}
			r.locations[name] = key
		}
	})
	key, ok := r.locations[location]
	return key, ok
}

// BorrowPage authenticates the root's original principal, checks current READ on its original source UUIDs and
// durably renews its registration for one bounded fetch or replay. It selects no object and grants no Blob access.
// The caller must Close the lease when done and Check it immediately before delivery, even for cached rows.
// Object borrows and page leases share the same root bound. Neither a later renewal nor a replay extends this lease.
func (r *ReadRoot) BorrowPage(ctx context.Context, credential auth.Credential) (*PageLease, error) {
	if r == nil || r.store == nil {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("page borrow requires a protected read root"))
	}
	return r.admit(ctx, credential, nil)
}

// admitObject binds the selected reference to the same lifetime and admission used for a page.
func (r *ReadRoot) admitObject(ctx context.Context, cred auth.Credential, selectRef func() (model.ObjectRef, error)) (*ReadBorrow, error) {
	var object model.ObjectRef
	lease, err := r.admit(ctx, cred, func() error {
		var err error
		object, err = selectRef()
		return err
	})
	if err != nil {
		return nil, err
	}
	return &ReadBorrow{object: object, lease: lease}, nil
}

// admit counts a reference, authenticates and checks grants, applies any selection check and renews the registration.
// Only a granted lease retains the reference.
func (r *ReadRoot) admit(ctx context.Context, cred auth.Credential, selectRef func() error) (b *PageLease, err error) {
	if err := r.take(ctx); err != nil {
		return nil, err
	}
	defer func() {
		if b == nil {
			r.leave()
		}
	}()
	s := r.store
	if err := s.begin(ctx); err != nil {
		return nil, err
	}
	defer s.end()
	if err := s.prove(ctx, cred, r.principal); err != nil {
		return nil, err
	}
	v, err := s.current(ctx)
	if err != nil {
		return nil, err
	}
	access := s.args.Dependencies.Access
	if err := access.CheckRead(ctx, ReadCheck{Principal: r.principal, Sources: r.sources, Current: v.view.Snapshot}); err != nil {
		return nil, err
	}
	if selectRef != nil {
		if err := selectRef(); err != nil {
			return nil, err
		}
	}
	if err := r.open(ctx); err != nil {
		return nil, err
	}
	reg, err := s.Renew(ctx, r.reg)
	if err != nil {
		return nil, err
	}
	return r.borrow(ctx, reg.ExpiresAt, reg.StoredExpiry)
}

// open returns nil unless the root's Close has started.
func (r *ReadRoot) open(ctx context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closing {
		return closedRoot(ctx)
	}
	return nil
}

// take counts one reference, unless the root is closing or already holds its limit.
func (r *ReadRoot) take(ctx context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	switch {
	case r.closing:
		return closedRoot(ctx)
	case r.refs >= r.limit:
		cause := fmt.Errorf("read root already holds its limit of %d borrows", r.limit)
		return errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, cause, errors.WithLogLevel(errors.LevelWarn))
	}
	r.refs++
	return nil
}

// leave returns one counted reference and wakes a waiting Close once none remains.
func (r *ReadRoot) leave() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.refs--
	if r.refs == 0 && r.idle != nil {
		close(r.idle)
		r.idle = nil
	}
}

// borrow returns the lease that the caller's counted reference becomes, protected until the local
// instant stop, unless the root is closing or stop has passed on the Store's clock.
func (r *ReadRoot) borrow(ctx context.Context, stop, stored time.Time) (*PageLease, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closing {
		return nil, closedRoot(ctx)
	}
	if !r.store.clock.now().Before(stop) {
		return nil, lapsed(ctx)
	}
	bctx, cancel := context.WithDeadline(r.ctx, r.store.deadline(stop))
	return &PageLease{root: r, stop: stop, stored: stored, ctx: bctx, cancel: cancel}, nil
}

// Close stops the root: it refuses every later Borrow and cancels every borrow's context, waits until every
// reference has been closed and then releases the cursor registration through [Store.Release]. Once a Release
// succeeds, every later Close returns nil.
//
// A wait that ctx ends returns a Canceled or DeadlineExceeded request error and a failed Release its error; either
// leaves the root closing and its registration held, and a later Close continues. Concurrent Closes share one Release
// and its error, so the registration is never released twice. Close holds no lock across its wait or the Release.
func (r *ReadRoot) Close(ctx context.Context) error {
	if r == nil || r.store == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("close of a read root that Protect did not return"))
	}
	r.mu.Lock()
	if r.released {
		r.mu.Unlock()
		return nil
	}
	if !r.closing {
		r.closing = true
		r.cancel(errors.New("read root closed"))
	}
	var idle chan struct{}
	if r.refs > 0 {
		if r.idle == nil {
			r.idle = make(chan struct{})
		}
		idle = r.idle
	}
	r.mu.Unlock()
	if idle != nil {
		select {
		case <-idle:
		case <-ctx.Done():
			return contextError(ctx, ctx.Err())
		}
	}
	return r.release(ctx)
}

// release releases the cursor registration once, sharing a Release in progress with concurrent callers.
func (r *ReadRoot) release(ctx context.Context) error {
	r.mu.Lock()
	if r.released {
		r.mu.Unlock()
		return nil
	}
	if call := r.call; call != nil {
		r.mu.Unlock()
		select {
		case <-call.done:
			return call.err
		case <-ctx.Done():
			return contextError(ctx, ctx.Err())
		}
	}
	call := &releaseCall{done: make(chan struct{})}
	r.call = call
	r.mu.Unlock()

	err := r.store.Release(ctx, ReleaseArgs{Registration: r.reg})

	r.mu.Lock()
	r.call = nil
	r.released = err == nil
	call.err = err
	close(call.done)
	r.mu.Unlock()
	return err
}

// ReadBorrow is one counted reference to an object that a [ReadRoot] protects, admitted by a fresh authentication,
// current access check and durable renewal. It protects its object only until the fixed local instant its own renewal
// returned, and only while neither it nor its root is closed; nothing extends it. Its methods are safe for concurrent
// use. The holder must Close it exactly when it stops relying on it; until then it holds one of the root's Borrows
// and delays the root's Close. Ownership of a borrow may move between holders, but exactly one holder owes its Close.
//
// Copies share one underlying lease; closing any copy ends protection for all.
type ReadBorrow struct {
	object model.ObjectRef
	lease  *PageLease
}

// PageLease is a counted reference to a read root for one freshly admitted fetch. It selects no object and stores
// no credential. Check tests only this admission's remaining lifetime; it cannot reauthorize another fetch.
// Share the returned pointer, never copy the lease. Close it once the admitted work stops relying on it.
type PageLease struct {
	// root is the root whose reference the borrow holds; it is nil only in a zero ReadBorrow.
	root *ReadRoot
	// stop is the instant, on the Store's process-local clock, at which the borrow's protection ends.
	stop time.Time
	// stored is the server expiry confirmed by this particular renewal.
	stored time.Time
	// ctx is done once the root closes, the borrow closes or the system clock reaches stop's converted deadline.
	ctx context.Context
	// cancel cancels ctx and releases its timer; Close calls it.
	cancel context.CancelFunc

	// mu guards closed.
	mu sync.Mutex
	// closed reports that Close has returned the borrow's reference.
	closed bool
}

// borrowState is whether a borrow still protects its object, or why not.
type borrowState uint8

const (
	// borrowLive is a borrow that protects its object.
	borrowLive borrowState = iota
	// borrowClosed is a borrow whose holder closed it.
	borrowClosed
	// borrowRootClosed is a borrow whose root's Close has started.
	borrowRootClosed
	// borrowLapsed is a borrow whose protection ended on the Store's clock or its context's deadline.
	borrowLapsed
)

// Object returns the captured reference of the borrowed object: its location, digest and the length its closure
// recorded, which may be zero when that length is unknown.
func (b *ReadBorrow) Object() model.ObjectRef {
	return b.object
}

// Context returns a lifetime signal independent of Protect's request values and cancellation. It is done once
// the root's Close starts, once the borrow is closed or once the system clock reaches the deadline converted from the
// borrow's stop. The conversion happens once, when the borrow is granted, so a context that is not done is no proof
// of protection: use Live or Check, which read the Store's clock, at each decision.
func (b *ReadBorrow) Context() context.Context {
	if b.lease == nil {
		return nil
	}
	return b.lease.Context()
}

// Context is canceled on root close, lease close or its fixed deadline. It inherits no request values or cancellation
// from either call. A live context is not proof of remaining time on the Store clock; use Check before delivery.
func (b *PageLease) Context() context.Context { return b.ctx }

// StoredExpiry returns the UTC expiry written by this admission's renewal, not a local deadline, promise of
// availability, or permission to read. Later renewals do not change this observation.
func (b *PageLease) StoredExpiry() time.Time { return b.stored }

// Live reports whether the borrow still protects its object: it is not closed, its root's Close has not started,
// its context is not done and the Store's clock is before its stop.
func (b *ReadBorrow) Live() bool {
	return b != nil && b.lease != nil && b.lease.state() == borrowLive
}

// Check returns nil while the borrow is live. A closed or zero borrow fails with a permanent InvalidArgument error, a
// borrow whose root is closing with a permanent PreconditionFailed error and a borrow whose protection lapsed with a
// retryable resource TemporaryUnavailable error: a new Borrow may still succeed while the registration is live.
func (b *ReadBorrow) Check(ctx context.Context) error {
	if b == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("missing read borrow"))
	}
	return b.lease.Check(ctx)
}

// Check reports whether this admission remains live under its root and fixed renewal deadline. It does not
// authenticate another call or check the caller's context; the fetch must also respect its own cancellation.
func (b *PageLease) Check(ctx context.Context) error {
	if b == nil || b.root == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("check of a read borrow that Borrow did not return"))
	}
	switch b.state() {
	case borrowClosed:
		return errors.ErrInvalidArgument(ctx, errors.New("read borrow is closed"))
	case borrowRootClosed:
		return closedRoot(ctx)
	case borrowLapsed:
		return lapsed(ctx)
	}
	return nil
}

// state reports the borrow's state, reading the Store's clock.
func (b *PageLease) state() borrowState {
	b.mu.Lock()
	closed := b.closed
	b.mu.Unlock()
	if closed {
		return borrowClosed
	}
	r := b.root
	r.mu.Lock()
	closing := r.closing
	r.mu.Unlock()
	switch {
	case closing:
		return borrowRootClosed
	case b.ctx.Err() != nil || !r.store.clock.now().Before(b.stop):
		return borrowLapsed
	}
	return borrowLive
}

// Close cancels the borrow's context and returns its reference to the root, once; later Closes do nothing. The holder
// must have stopped relying on the borrow's protection first.
func (b *ReadBorrow) Close() {
	if b != nil {
		b.lease.Close()
	}
}

// Close returns the reference once; all later calls have no effect. It releases no root or Blob object itself.
func (b *PageLease) Close() {
	if b == nil || b.root == nil {
		return
	}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return
	}
	b.closed = true
	b.mu.Unlock()
	b.cancel()
	b.root.leave()
}

// closedRoot is the permanent error of a use of a read root whose Close has started.
func closedRoot(ctx context.Context) error {
	cause := errors.Join(errors.New("read root is closed"), errors.ErrPermanent)
	return errors.E(ctx, errors.CatRequest, errors.TypePreconditionFailed, cause)
}

// lapsed is the retryable error of a borrow whose fixed protection ended.
func lapsed(ctx context.Context) error {
	cause := errors.New("read borrow's protection lapsed; borrow again")
	return errors.E(ctx, errors.CatResource, errors.TypeTemporaryUnavailable, cause, errors.WithLogLevel(errors.LevelWarn))
}
