//go:build iceflow_local_demo

package blob

import (
	"bytes"
	"fmt"
	"io"
	"math"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/blobname"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/values/sizes"
)

// Local is one volatile, isolated object namespace for the explicitly tagged local demo. It has no Azure client,
// filesystem path or persistence. Clients share conditions and lease state, not acquisition IDs or lease ownership.
type Local struct {
	state *localState
}

// localState is the namespace shared by clients. No client exposes its parent namespace or a way to mint peers.
type localState struct {
	scope   scope
	puts    sync.Semaphore
	mu      sync.Mutex
	objects map[string]*localObject
	// inventory indexes the same objects by raw name under mu. inventory[:sorted] is in name order.
	inventory []*localObject
	sorted    int
	bytes     int64
	version   uint64
}

// localObject holds one immutable raw name and its latest version and lease state under the store lock.
// Each put publishes immutable metadata separately from its payload so a listing can retain a version without its data.
// A lease retains only its client's identity, not its acquisition history, even if it expires without another visit.
type localObject struct {
	name     string
	data     []byte
	info     *ObjectInfo
	holder   *localHolder
	id       LeaseID
	until    time.Time
	duration time.Duration
}

// localHolder has a distinct address per writable client. It must be nonzero-sized for pointer identity.
type localHolder struct{ tag byte }

// NewLocal creates an empty namespace with the real Blob name rules, a 4 MiB single-object ceiling, 32 MiB total
// resident object payload bytes and 4096 names. Across all its clients, up to eight puts may stage a body at
// once. A ninth fails without reading its body or waiting for a slot. This does not bound process memory or
// readers retaining older versions.
// Its successful puts issue strong ETags of at most 18 bytes, never reused within this namespace's lifetime.
func NewLocal(ctx context.Context, container, prefix string) (*Local, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := errors.Join(blobname.Container(container), blobname.Prefix(prefix)); err != nil {
		return nil, errors.ErrInvalidArgument(ctx, err)
	}
	return &Local{state: &localState{scope: newScope(container, prefix), puts: sync.NewSemaphore(8), objects: make(map[string]*localObject)}}, nil
}

// Client creates a client with its own finite lease history; it can never renew or use another client's grant.
func (s *Local) Client() Store {
	return &localClient{localState: s.state, holder: new(localHolder), used: make(map[LeaseID]bool)}
}

// Reader creates a scoped Get/List client for table and cache input. It refuses every mutation, including leases.
func (s *Local) Reader() Store { return &localClient{localState: s.state} }

// localClient shares all namespace state and keeps a bounded history of IDs consumed by this client's acquisitions.
type localClient struct {
	*localState
	holder *localHolder
	used   map[LeaseID]bool
}

// localTime reports the operation's clock observation. The local backend and lease clock are the same wall clock.
func localTime(start, now time.Time) Time {
	return Time{Sent: start, Received: now, Server: now.UTC().Truncate(time.Second), Dispatched: true}
}

// localMissing reports absence in this process's namespace, not absence at any Azure endpoint.
func localMissing(ctx context.Context) error {
	return errors.E(ctx, errors.CatStorage, errors.TypeNotFound, localObjectAbsent)
}

// localFull reports a refusal by a hard local resource ceiling without mutating a stored object.
func localFull(ctx context.Context) error {
	return errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.New("local fixture capacity exhausted"))
}

// lock refuses an already-ended request without waiting and rechecks after acquisition. On success the caller
// owns mu. Cancellation does not interrupt a lock wait already in progress.
func (c *localClient) lock(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	if err := ctx.Err(); err != nil {
		c.mu.Unlock()
		return err
	}
	return nil
}

// Get opens an independently closable view of immutable, digest-verified bytes at the selected version.
// After name validation a canceled call does not wait for the namespace lock.
func (c *localClient) Get(ctx context.Context, location string) (Object, error) {
	start := time.Now()
	name, err := c.scope.resolveName(location)
	if err != nil {
		return Object{}, errors.ErrInvalidArgument(ctx, err)
	}
	if err := c.lock(ctx); err != nil {
		return Object{}, err
	}
	defer c.mu.Unlock()
	timing := localTime(start, time.Now())
	o := c.objects[name]
	if o == nil {
		return Object{Timing: timing}, localMissing(ctx)
	}
	return Object{Ref: o.info.Ref, ETag: o.info.ETag, Timing: timing, Body: &localBody{ctx: ctx, r: bytes.NewReader(o.data)}}, nil
}

// localBody reads one retained version under the opening context. It is owned by one caller.
type localBody struct {
	ctx context.Context
	r   *bytes.Reader
}

// Read refuses a canceled context and a closed body even if bytes remain.
func (b *localBody) Read(p []byte) (int, error) {
	if err := b.ctx.Err(); err != nil {
		return 0, err
	}
	if b.r == nil {
		return 0, io.ErrClosedPipe
	}
	return b.r.Read(p)
}

// Close drops the retained reader and never drains it.
func (b *localBody) Close() error { b.r = nil; return nil }

// Put holds one namespace staging slot while verifying the body and atomically checking the version and lease.
// A full staging budget returns ResourceExhausted without consuming the caller's body or dispatching a request.
// The accepted body fits in one chunk and uses the same progress, cancellation and integrity checks as Azure Put.
// Exhausting the namespace's version counter permanently refuses an otherwise admissible write without changing
// any object or its byte charge.
func (c *localClient) Put(ctx context.Context, a PutArgs) (WriteResult, error) {
	if c.used == nil {
		return WriteResult{}, localReadOnly(ctx)
	}
	name, loc, err := c.scope.resolve(a.Location)
	if err := errors.Join(err, a.validate()); err != nil {
		return WriteResult{}, errors.ErrInvalidArgument(ctx, err)
	}
	if a.Size > 4*sizes.MiB {
		return WriteResult{}, localFull(ctx)
	}
	if err := ctx.Err(); err != nil {
		return WriteResult{}, err
	}
	if !c.puts.TryAcquire() {
		return WriteResult{}, localFull(ctx)
	}
	defer c.puts.Release()
	data, err := putSource(ctx, a).read(a.Size)
	if err != nil {
		return WriteResult{}, err
	}
	start := time.Now()
	if err := c.lock(ctx); err != nil {
		return WriteResult{}, err
	}
	defer c.mu.Unlock()
	now := time.Now()
	result := WriteResult{Timing: localTime(start, now)}
	o := c.objects[name]
	if a.IfNoneMatch && o != nil || a.IfMatch != "" && (o == nil || o.info.ETag != a.IfMatch) {
		return result, localCondition(ctx)
	}
	if o == nil {
		if len(c.objects) >= 4096 {
			return WriteResult{}, localFull(ctx)
		}
		o = &localObject{name: name}
	}
	active := now.Before(o.until)
	if active && (o.holder != c.holder || o.id != a.LeaseID) || !active && a.LeaseID != (LeaseID{}) {
		return result, localCondition(ctx)
	}
	total := c.bytes + a.Size - int64(len(o.data))
	if c.version == math.MaxUint64 {
		return WriteResult{}, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted,
			errors.Join(errors.New("local namespace versions exhausted"), errors.ErrPermanent))
	}
	if total > 32*sizes.MiB {
		return WriteResult{}, localFull(ctx)
	}
	c.bytes = total
	c.version++
	result.ETag = ETag(fmt.Sprintf(`"%x"`, c.version))
	o.data = data
	o.info = &ObjectInfo{ETag: result.ETag, ModifiedAt: now.UTC(), Ref: model.ObjectRef{Location: loc, Size: a.Size, Digest: a.SHA256}}
	if a.IfNoneMatch {
		if c.sorted == len(c.inventory) && (c.sorted == 0 || c.inventory[c.sorted-1].name < name) {
			c.sorted++
		}
		c.inventory = append(c.inventory, o)
	}
	c.objects[name] = o
	return result, nil
}

// localCondition returns the typed storage refusal for a stale ETag, incompatible lease or reused acquisition ID.
func localCondition(ctx context.Context) error {
	return errors.E(ctx, errors.CatStorage, errors.TypePreconditionFailed, errors.New("local object condition failed"))
}

// List retains matching immutable metadata, not payloads, before invoking visitors without the lock in raw name order.
// In-order creates leave the inventory sorted. A list integrates up to eight pending names by insertion or sorts a larger
// batch, then captures matching versions directly from the inventory. Replacements leave name order unchanged.
// A valid request already canceled at entry does not wait for the lock or copy any metadata.
func (c *localClient) List(ctx context.Context, prefix string, visit func(ObjectInfo) error) error {
	p, err := c.scope.resolvePrefix(prefix)
	if err != nil || visit == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("invalid local listing"))
	}
	if err := c.lock(ctx); err != nil {
		return err
	}
	objects := c.inventory
	if c.sorted < len(objects) {
		if len(objects)-c.sorted <= 8 {
			for end := c.sorted; end < len(objects); end++ {
				o := objects[end]
				i := sort.Search(end, func(i int) bool { return objects[i].name >= o.name })
				copy(objects[i+1:], objects[i:end])
				objects[i] = o
			}
		} else {
			slices.SortFunc(objects, func(a, b *localObject) int { return strings.Compare(a.name, b.name) })
		}
		c.sorted = len(objects)
	}
	start := sort.Search(len(objects), func(i int) bool { return objects[i].name >= p })
	objects = objects[start:]
	objects = objects[:sort.Search(len(objects), func(i int) bool { return !strings.HasPrefix(objects[i].name, p) })]
	infos := make([]*ObjectInfo, len(objects))
	for i, o := range objects {
		infos[i] = o.info
	}
	c.mu.Unlock()
	for _, info := range infos {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := visit(*info); err != nil {
			return err
		}
	}
	return ctx.Err()
}

// Delete always refuses: the local read server has no deletion protocol.
func (c *localClient) Delete(ctx context.Context, _ string, _ ETag) error {
	return localReadOnly(ctx)
}

// localReadOnly refuses deletion or an attempt to change local data through a read-only capability.
func localReadOnly(ctx context.Context) error {
	return errors.E(ctx, errors.CatRequest, errors.TypeUnsupportedOperation, errors.Join(errors.New("local mutation is unsupported"), errors.ErrPermanent))
}

// AcquireLease consumes an ID once before testing presence and exclusivity. An expired lease may be replaced.
// A valid canceled request neither waits for the namespace lock nor consumes the ID.
func (c *localClient) AcquireLease(ctx context.Context, a LeaseArgs) (Time, error) {
	if c.used == nil {
		return Time{}, localReadOnly(ctx)
	}
	start := time.Now()
	name, err := c.scope.resolveName(a.Location)
	if err := errors.Join(err, a.validate()); err != nil {
		return Time{}, errors.ErrInvalidArgument(ctx, err)
	}
	if err := c.lock(ctx); err != nil {
		return Time{}, err
	}
	defer c.mu.Unlock()
	if c.used[a.ID] {
		return Time{}, localCondition(ctx)
	}
	if len(c.used) >= 65536 {
		return Time{}, localFull(ctx)
	}
	c.used[a.ID] = true
	now := time.Now()
	timing := localTime(start, now)
	o := c.objects[name]
	if o == nil {
		return timing, localMissing(ctx)
	}
	if now.Before(o.until) {
		return timing, localCondition(ctx)
	}
	o.holder, o.id, o.until, o.duration = c.holder, a.ID, now.Add(a.Duration), a.Duration
	return timing, nil
}

// RenewLease extends only this client's unexpired lease using its original finite duration.
func (c *localClient) RenewLease(ctx context.Context, location string, id LeaseID) (Time, error) {
	return c.lease(ctx, location, id, false)
}

// ReleaseLease ends only this client's unexpired lease, leaving its acquisition ID consumed.
func (c *localClient) ReleaseLease(ctx context.Context, location string, id LeaseID) error {
	_, err := c.lease(ctx, location, id, true)
	return err
}

// lease validates the ID and location before cancellation, then checks ownership and changes expiry under the lock.
func (c *localClient) lease(ctx context.Context, location string, id LeaseID, release bool) (Time, error) {
	if c.used == nil {
		return Time{}, localReadOnly(ctx)
	}
	if id == (LeaseID{}) {
		return Time{}, errors.ErrInvalidArgument(ctx, errors.New("lease ID must not be the nil UUID"))
	}
	start := time.Now()
	name, err := c.scope.resolveName(location)
	if err != nil {
		return Time{}, errors.ErrInvalidArgument(ctx, err)
	}
	if err := c.lock(ctx); err != nil {
		return Time{}, err
	}
	defer c.mu.Unlock()
	o, now := c.objects[name], time.Now()
	timing := localTime(start, now)
	if o == nil {
		return timing, localMissing(ctx)
	}
	if o.holder != c.holder || o.id != id || !now.Before(o.until) {
		return timing, localCondition(ctx)
	}
	if release {
		o.holder, o.id, o.until = nil, LeaseID{}, time.Time{}
	} else {
		o.until = now.Add(o.duration)
	}
	return timing, nil
}
