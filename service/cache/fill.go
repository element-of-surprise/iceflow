package cache

import (
	"crypto/sha256"
	"fmt"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/staging"
	"github.com/element-of-surprise/iceflow/service/model"
)

// loading is one load in progress of a [Cache]: the place in the cache's index that [Cache.begin] claimed for it, its
// scratch buffer and its charge, and, once [loading.place] has chosen one, the memory payload or the staging File that
// its bytes fill. The load owns all of them exclusively until [loading.complete] transfers the verified bytes to the
// index or [loading.abandon] returns or retires them, exactly one of which the load's maker must call. It is used by
// one goroutine at a time and must not be copied.
type loading struct {
	// cache is the cache whose index, memory and spill the load charges.
	cache *Cache
	// key is the complete identity of the object that the load holds.
	key model.ObjectKey
	// claimed reports that the load holds the index place that begin claimed and has not consumed it.
	claimed bool
	// scratch holds the memory bytes of buf until the load releases it, which [loading.complete] does only once the
	// disk seal that reads into buf has returned.
	scratch *charge
	// buf is the one scratch buffer that every read of the load's source fills and that a disk payload's seal then
	// reads the file back into.
	buf []byte
	// payload holds the memory bytes of data, or is nil when the load has no memory payload.
	payload *charge
	// data is the memory payload, whose capacity is the object's size and to which sink appends, or nil.
	data []byte
	// file is the disk payload, or the zero File when the load has none.
	file staging.File
	// spilled is the count of bytes charged to the cache's spill for file.
	spilled int64
	// sink appends p, which it must not retain, to the payload; place sets it.
	sink func(ctx context.Context, p []byte) error
}

// begin starts a load of key: it claims one place in c's index, as [index.claim] does, which may retire resident
// entries, and then charges c's scratch bytes to c's memory, retiring resident entries through [Cache.relieve] while
// that memory is short, and allocates the scratch buffer. A failure releases everything that begin took and returns
// no load, with the claim's refusal, or the memory's, unchanged.
func (c *Cache) begin(ctx context.Context, key model.ObjectKey) (*loading, error) {
	if err := c.idx.claim(ctx); err != nil {
		return nil, err
	}
	var scratch *charge
	err := c.relieve(ctx, func() error {
		var err error
		scratch, err = c.mem.take(ctx, c.scratch)
		return err
	})
	if err != nil {
		c.idx.unclaim()
		return nil, err
	}
	return &loading{cache: c, key: key, claimed: true, scratch: scratch, buf: make([]byte, c.scratch)}, nil
}

// place chooses where the load's size bytes go and charges them, memory first: an object that fits c's memory beside
// the load's scratch is held in memory, whose bytes are charged through [Cache.relieve]; one that does not, or whose
// memory stays short after relief, is held in a fresh staging File of c's spill if the spill is enabled and the
// object fits its limit. An object that fits neither limit fails with a permanent request ResourceExhausted error.
// Every failure charges nothing more and leaves the load to [loading.abandon]. place allocates at most size bytes,
// and only once size is known to fit c's memory limit.
func (l *loading) place(ctx context.Context, size int64) error {
	c := l.cache
	if size < 0 {
		return errors.ErrInvalidArgument(ctx, fmt.Errorf("cache object %s of %d bytes", l.key.Location(), size))
	}
	if size <= c.mem.limit-c.scratch {
		var payload *charge
		err := c.relieve(ctx, func() error {
			var err error
			payload, err = c.mem.take(ctx, size)
			return err
		})
		if err == nil {
			l.payload = payload
			l.data = make([]byte, 0, size)
			l.sink = func(_ context.Context, p []byte) error {
				l.data = append(l.data, p...)
				return nil
			}
			return nil
		}
		if c.spill == nil || !pressure(err) || size == 0 || size > c.spill.limit {
			return err
		}
	}
	if c.spill == nil || size > c.spill.limit {
		cause := fmt.Errorf("cache object %s of %d bytes fits neither the cache's memory nor its disk limit", l.key.Location(), size)
		return errors.E(ctx, errors.CatRequest, errors.TypeResourceExhausted, errors.Join(cause, errors.ErrPermanent))
	}
	if err := c.relieve(ctx, func() error { return c.spill.take(ctx, size) }); err != nil {
		return err
	}
	var f staging.File
	err := c.relieve(ctx, func() error {
		var err error
		f, err = c.spill.scope.NewFile(ctx, size)
		return err
	})
	if err != nil {
		c.spill.give(size)
		return err
	}
	l.file, l.spilled, l.sink = f, size, appender(f)
	return nil
}

// pour drains read, a source that what names in errors, into the payload that place chose, through [drain] and the
// load's scratch buffer, requiring exactly size bytes and then exactly [io.EOF], and returns the size it verified.
func (l *loading) pour(ctx context.Context, what string, size int64, read func(p []byte) (int, error)) (int64, error) {
	return drain(ctx, drainArgs{What: what, Location: l.key.Location(), Size: size, Read: read, Write: l.sink, Buffer: l.buf})
}

// complete verifies the load's size bytes against its key and transfers them to c's index through [index.install],
// pinning only for a read fill. A newly resident entry counts once by source and its bytes once by tier;
// reusing a duplicate counts neither.
// It returns the entry that install returned. A memory payload whose length or SHA-256
// differs from the key's fails with a permanent storage ObjectUnavailable error; a disk payload is sealed and verified
// by [newEntry], which reads the file back into the load's scratch buffer and whose failure is returned unchanged;
// either failure abandons the load. The scratch buffer and its charge are therefore held until [loading.seal] has
// returned, so that the seal reads only into charged memory, and are released only then, before the install. Once
// verified, the entry is installed in every case: a duplicate, or any entry that a closed index refuses, is retired and
// its first cleanup attempted, whose failure is logged and stays pending, owned by the index.
func (l *loading) complete(ctx context.Context, size int64, fromRead bool) (*entry, error) {
	c := l.cache
	tier := memoryTier
	if l.file != (staging.File{}) {
		tier = diskTier
	}
	e, err := l.seal(ctx, size)
	if err != nil {
		l.abandon(c.bg)
		return nil, err
	}
	l.scratch.release()
	l.scratch, l.buf = nil, nil
	l.claimed = false
	kept, err := c.idx.install(ctx, e, fromRead)
	if kept == e {
		source := publishInstall
		if fromRead {
			source = readInstall
		}
		c.installs.Add(ctx, 1, source)
		c.installedBytes.Add(ctx, size, tier)
	}
	if kept != e {
		if rerr := c.idx.retire(c.bg, e); rerr != nil {
			context.Log(ctx).Warn("cache cleanup of a duplicate stays pending", "location", l.key.Location(), "error", rerr)
		}
	}
	if err != nil {
		return nil, err
	}
	return kept, nil
}

// seal returns the entry of the load's verified payload, which it then no longer owns. A memory payload must hold
// exactly size bytes whose SHA-256 is the key's digest, which is hashed in place; a disk payload is sealed and
// verified by [newEntry], which reads the file into the load's charged scratch buffer and allocates no buffer of its
// own, and is served through a [diskBacking] that returns its spill charge once its File's Close succeeds. Each entry
// allows the cache's per-entry pins. seal neither releases nor keeps the scratch buffer, and a failure transfers
// nothing.
func (l *loading) seal(ctx context.Context, size int64) (*entry, error) {
	c := l.cache
	if l.file == (staging.File{}) {
		var cause error
		switch {
		case int64(len(l.data)) != size:
			cause = fmt.Errorf("cache memory payload of %s holds %d bytes, want %d", l.key.Location(), len(l.data), size)
		case sha256.Sum256(l.data) != l.key.Digest():
			cause = fmt.Errorf("cache memory payload of %s has a SHA-256 other than its key's", l.key.Location())
		}
		if cause != nil {
			return nil, unavailable(ctx, cause, true)
		}
		b := &memoryBacking{charge: l.payload, data: l.data}
		l.payload, l.data = nil, nil
		return &entry{key: l.key, size: size, limit: c.pins, backing: b}, nil
	}
	ref := model.ObjectRef{Location: l.key.Location(), Digest: l.key.Digest(), Size: size}
	e, err := newEntry(ctx, entryArgs{File: l.file, Object: ref, Handles: c.pins, Buffer: l.buf})
	if err != nil {
		return nil, err
	}
	e.backing = &diskBacking{file: l.file, spill: c.spill, bytes: l.spilled}
	l.file, l.spilled = staging.File{}, 0
	return e, nil
}

// abandon returns or retires everything that the load still owns: it releases its scratch and memory payload at once
// and, for a disk payload, consumes the load's index place with [index.discard], whose pseudo-entry keeps the File,
// its Ledger reservation and its spill charge owned by the index until a cleanup succeeds; a cleanup failure is logged
// and stays pending for a later reap or close. Otherwise it returns the load's unconsumed place with [index.unclaim].
// abandon is idempotent.
func (l *loading) abandon(ctx context.Context) {
	c := l.cache
	l.scratch.release()
	l.payload.release()
	l.scratch, l.payload, l.buf, l.data = nil, nil, nil, nil
	switch {
	case l.file != (staging.File{}):
		pseudo := &entry{key: l.key, limit: 1, backing: &diskBacking{file: l.file, spill: c.spill, bytes: l.spilled}}
		l.file, l.spilled, l.claimed = staging.File{}, 0, false
		if err := c.idx.discard(ctx, pseudo); err != nil {
			context.Log(ctx).Warn("cache cleanup of a failed load stays pending", "location", l.key.Location(), "error", err)
		}
	case l.claimed:
		l.claimed = false
		c.idx.unclaim()
	}
}

// load reads the object of key from c's Blob store into a fresh load and installs it with a delivery pin, as
// [index.install] takes one, returning the pinned entry. It makes the one Get of key's location with [open], drains
// the body into the payload that [loading.place] chose and makes the body's one Close attempt with [closeBody] even
// once ctx has ended, before it verifies anything. Its failures are classified as [fetch] describes for the same
// steps; every failure abandons the load. The caller must keep a live protection of the object from before the Get
// until load returns.
func (c *Cache) load(ctx context.Context, key model.ObjectKey) (*entry, error) {
	l, err := c.begin(ctx, key)
	if err != nil {
		return nil, err
	}
	obj, err := open(ctx, c.store, key)
	var size int64
	if err == nil {
		err = l.place(ctx, obj.Ref.Size)
	}
	if err == nil {
		size, err = l.pour(ctx, "blob body", obj.Ref.Size, obj.Body.Read)
	}
	if err = closeBody(ctx, key.Location(), obj, err); err != nil {
		l.abandon(c.bg)
		return nil, err
	}
	return l.complete(ctx, size, true)
}

// relieve calls try until it succeeds or fails other than with memory or disk pressure, as [pressure] reports. After
// each pressured attempt it retires the resident entry of c's index that became resident earliest, through
// [index.evictOldest], and tries again, at most c's entry limit plus one times in all; once no resident entry
// remains, it returns the last pressured failure. An evicted entry that open handles pin frees nothing until its last
// handle closes, so relief may retire every resident entry and still fail. Cleanup failures of retired entries stay
// pending, owned by the index; relieve joins them after a failure and logs them after a success. It checks ctx before
// each attempt and does not retire another entry if cancellation is observed while selecting a victim.
func (c *Cache) relieve(ctx context.Context, try func() error) error {
	var errs []error
	for i := 0; ; i++ {
		if err := ctx.Err(); err != nil {
			return joinPending(contextError(ctx, err), errs)
		}
		err := try()
		switch {
		case err == nil:
			if len(errs) > 0 {
				context.Log(ctx).Warn("cache eviction cleanup stays pending", "error", errors.Join(errs...))
			}
			return nil
		case !pressure(err) || i == c.entries:
			return joinPending(err, errs)
		}
		evicted, cerr := c.idx.evictOldest(ctx)
		if !evicted && cerr != nil {
			return joinPending(cerr, errs)
		}
		if cerr != nil {
			errs = append(errs, cerr)
		}
		if !evicted {
			return joinPending(err, errs)
		}
	}
}

// joinPending returns err itself when pending is empty and otherwise err joined first, so that it classifies the
// result, with the pending cleanup failures second.
func joinPending(err error, pending []error) error {
	if len(pending) == 0 {
		return err
	}
	return errors.Join(err, errors.Join(pending...))
}

// pressure reports whether err is a retryable ResourceExhausted error, the refusal of an account, file limit or Ledger
// that a retirement may relieve. It inspects only the classified type and the permanent marker.
func pressure(err error) bool {
	e, ok := errors.AsType[errors.Error](err)
	return ok && e.Type == errors.TypeResourceExhausted && !errors.Is(err, errors.ErrPermanent)
}
