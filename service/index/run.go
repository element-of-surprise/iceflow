package index

import (
	"encoding/binary"

	"github.com/cockroachdb/pebble/sstable"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// runBuffer is a single writer's borrowed byte destination. Sync finishes in-memory writes; it is not fsync.
type runBuffer struct {
	ctx    context.Context
	bytes  []byte
	used   int
	synced bool
	closed bool
}

// Write copies all bytes or none. It never grows the caller's buffer.
func (b *runBuffer) Write(src []byte) (int, error) {
	if err := b.ctx.Err(); err != nil {
		return 0, err
	}
	if b.closed || b.synced {
		return 0, errors.ErrInvalidArgument(b.ctx, errors.New("write to finished index run"))
	}
	if len(src) > len(b.bytes)-b.used {
		return 0, runFull(b.ctx)
	}
	b.used += copy(b.bytes[b.used:], src)
	return len(src), nil
}

// Sync checks cancellation and marks buffered writes complete before the native writer closes.
func (b *runBuffer) Sync() error {
	if err := b.ctx.Err(); err != nil {
		return err
	}
	if b.closed || b.synced {
		return errors.ErrInvalidArgument(b.ctx, errors.New("index run is already finished"))
	}
	b.synced = true
	return nil
}

// Close ends the writer's borrow, even after an unsuccessful native write. It never releases caller storage.
func (b *runBuffer) Close() error {
	if b.closed {
		return errors.ErrInvalidArgument(b.ctx, errors.New("index run closed twice"))
	}
	b.closed = true
	return nil
}

// runFull reports a permanent refusal for the supplied fixed capacity, not a transient allocation failure.
func runFull(ctx context.Context) error {
	return errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.Join(errors.New("index run exceeds byte limit"), errors.ErrPermanent))
}

// runRoom returns the remaining logical payload space after one distinct key and its uint64 count.
func runRoom(room, keyBytes int) (int, bool) {
	if keyBytes > room-8 {
		return 0, false
	}
	return room - 8 - keyBytes, true
}

// writeCountRun writes a nonempty, strictly bytewise-ordered sequence of absolute counts into borrowed dst.
// Both uncompressed key/value payload size and final file size must fit len(dst); neither is a bound on native
// scratch space. After the writer closes, a fresh reader must enumerate and find every SET count, zeros included.
// On success dst[:n] is the local SSTable. Failure returns zero and may have overwritten scratch bytes; it never
// confirms a stored object, uploads or publishes.
func writeCountRun(ctx context.Context, dst []byte, entries []keyCount) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if len(dst) == 0 || len(entries) == 0 {
		return 0, errors.ErrInvalidArgument(ctx, errors.New("count run requires storage and at least one key"))
	}
	room := len(dst)
	maxKey := 0
	for i, entry := range entries {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		if len(entry.key) == 0 || i > 0 && entry.key <= entries[i-1].key {
			return 0, errors.ErrInvalidArgument(ctx, errors.New("index run has an empty, duplicate or unordered key"))
		}
		var ok bool
		if room, ok = runRoom(room, len(entry.key)); !ok {
			return 0, runFull(ctx)
		}
		maxKey = max(maxKey, len(entry.key))
	}
	b := &runBuffer{ctx: ctx, bytes: dst}
	w := sstable.NewWriter(b, sstable.WriterOptions{FilterPolicy: countFilter, FilterType: sstable.TableFilter})
	// Pebble copies the point into its block and the whole-key filter consumes the key before Set returns.
	key := make([]byte, maxKey)
	var count [8]byte
	var err error
	for _, entry := range entries {
		if err = ctx.Err(); err != nil {
			break
		}
		binary.BigEndian.PutUint64(count[:], entry.count)
		n := copy(key, entry.key)
		if err = w.Set(key[:n], count[:]); err != nil {
			break
		}
	}
	if err := errors.Join(err, w.Close()); err != nil {
		return 0, err
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if !b.synced || !b.closed || b.used == 0 {
		return 0, errors.E(ctx, errors.CatStorage, errors.TypeIndexUnavailable, errors.New("incomplete native count run"))
	}
	if err := checkLocalRun(ctx, dst[:b.used:b.used], entries, key); err != nil {
		return 0, err
	}
	return b.used, nil
}
