package index

import (
	"crypto/sha256"

	"github.com/cockroachdb/pebble/sstable"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// CountLocal returns one absolute count from this local build. The borrowed cells must be in the key definition's
// field order and have its exact logical types. A permitted NULL tuple or absent key counts zero; an invalid tuple
// or changed original file is an error, never evidence of absence. The caller must not modify the original payloads
// during the call. Replacing exported descriptor fields does not change the build. No catalog, cache or Blob is read:
// this is not a stored-index probe, a check of current access, or evidence for enforcing a constraint.
func (b *Baseline) CountLocal(ctx context.Context, cells []*pb.Scalar) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if b == nil || b.key == nil || len(b.files) == 0 {
		return 0, errors.ErrInvalidArgument(ctx, errors.New("local count requires an original baseline"))
	}
	var run []byte
	for _, file := range b.files {
		if int64(len(file.Bytes)) != file.Ref.Size || sha256.Sum256(file.Bytes) != file.Ref.Digest {
			return 0, errors.E(ctx, errors.CatStorage, errors.TypeIndexUnavailable, errors.New("local baseline bytes changed"))
		}
		if file.File.Role == catalog.RoleIndexRun {
			run = file.Bytes
		}
	}
	counts, err := countTuples(ctx, b.key, [][]*pb.Scalar{cells}, b.bounds.keyBytes, run)
	if err != nil {
		return 0, err
	}
	return counts[0], nil
}

// countTuples validates every tuple, even on an empty verified run. Without a run it validates encoded sizes
// without allocating or populating key bytes. On a populated run, each synchronous seek borrows this call's
// key buffer and returns only a scalar count. A validation, lookup or cleanup error discards all results.
func countTuples(ctx context.Context, schema *storage.KeySchema, tuples [][]*pb.Scalar, limit int, run []byte) (counts []uint64, err error) {
	size, err := keyBaseSize(ctx, schema, limit)
	if err != nil {
		return nil, err
	}
	closeOwned := func(close func() error) {
		if failure := close(); failure != nil {
			counts, err = nil, errors.Join(err, errors.E(ctx, errors.CatStorage, errors.TypeIndexUnavailable, failure))
		}
	}
	defer func() {
		if err == nil && ctx.Err() != nil {
			counts, err = nil, ctx.Err()
		}
	}()
	var it sstable.Iterator
	var scratch []byte
	counts = make([]uint64, len(tuples))
	for i, tuple := range tuples {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if run == nil {
			if _, err := measureKey(ctx, schema, tuple, size, limit); err != nil {
				return nil, err
			}
			continue
		}
		key, present, err := encodeInto(ctx, schema, tuple, size, limit, scratch)
		if err != nil {
			return nil, err
		}
		if !present {
			continue
		}
		if it == nil {
			r, err := openLocalRun(run)
			if err != nil {
				return nil, errors.E(ctx, errors.CatStorage, errors.TypeIndexUnavailable, err)
			}
			defer closeOwned(r.Close)
			it, err = r.NewIter(nil, nil)
			if err != nil {
				return nil, errors.E(ctx, errors.CatStorage, errors.TypeIndexUnavailable, err)
			}
			defer closeOwned(it.Close)
		}
		counts[i], _, err = seekCount(ctx, it, key)
		if err != nil {
			return nil, err
		}
		scratch = key
	}
	return counts, nil
}
