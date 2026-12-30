package index

import (
	"bytes"
	"encoding/binary"

	"github.com/cockroachdb/pebble/bloom"
	"github.com/cockroachdb/pebble/sstable"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// checkLocalRun reopens a completed, exclusively borrowed local output. It enumerates every entry, then
// independently seeks each key with the writer's Bloom policy, including stored zeros. Each synchronous lookup
// borrows key until its count is compared. Key must not alias data; when its capacity is insufficient, enumeration
// supplies the longest verified key length for one allocation. This is not an external decoder or proof of coverage.
func checkLocalRun(ctx context.Context, data []byte, expected []keyCount, key []byte) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	r, err := openLocalRun(data)
	if err != nil {
		return errors.E(ctx, errors.CatStorage, errors.TypeIndexUnavailable, err)
	}
	defer func() { err = errors.Join(err, r.Close()) }()
	fail := func(msg string) error {
		return errors.E(ctx, errors.CatStorage, errors.TypeIndexUnavailable, errors.New(msg))
	}
	props := r.Properties
	if len(expected) == 0 || !props.WholeKeyFiltering || props.FilterPolicyName != countFilter.Name() || props.NumEntries != uint64(len(expected)) ||
		props.NumDeletions != 0 || props.NumRangeDeletions != 0 || props.NumMergeOperands != 0 {
		return fail("local count run properties differ from expected SET run")
	}

	it, err := r.NewIter(nil, nil)
	if err != nil {
		return errors.E(ctx, errors.CatStorage, errors.TypeIndexUnavailable, err)
	}
	defer func() { err = errors.Join(err, it.Close()) }()
	match := func(k *sstable.InternalKey, value []byte, want keyCount) bool {
		return k != nil && k.Kind() == sstable.InternalKeyKindSet && k.SeqNum() == 0 && string(k.UserKey) == want.key &&
			len(value) == 8 && binary.BigEndian.Uint64(value) == want.count
	}
	k, v := it.First()
	maxKey := 0
	for _, entry := range expected {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !match(k, v, entry) {
			return fail("local count run enumeration differs from input")
		}
		maxKey = max(maxKey, len(entry.key))
		k, v = it.Next()
	}
	if err := it.Error(); err != nil {
		return errors.E(ctx, errors.CatStorage, errors.TypeIndexUnavailable, err)
	}
	if k != nil {
		return fail("local count run has extra entries")
	}
	if cap(key) < maxKey {
		key = make([]byte, maxKey)
	}
	for _, entry := range expected {
		n := copy(key[:maxKey], entry.key)
		count, present, err := seekCount(ctx, it, key[:n])
		if err != nil {
			return err
		}
		if !present || count != entry.count {
			return fail("local filtered count differs from input")
		}
	}
	return ctx.Err()
}

// countFilter is the whole-key Bloom policy shared by the count writer and its local readers.
const countFilter = bloom.FilterPolicy(10)

// openLocalRun opens a borrowed in-memory SSTable from the local writer, not arbitrary supplied file bytes.
func openLocalRun(data []byte) (*sstable.Reader, error) {
	return sstable.NewReader(vfs.NewMemFile(data), sstable.ReaderOptions{Filters: map[string]sstable.FilterPolicy{countFilter.Name(): countFilter}})
}

// seekCount seeks one whole encoded key in a caller-owned iterator over a local run. A zero SET is present;
// a missing key or a prefix neighbor is not. An iterator error or a malformed matching record never means
// absence. The caller must establish the run's provenance and close the iterator before delivering any result.
func seekCount(ctx context.Context, it sstable.Iterator, key []byte) (uint64, bool, error) {
	if err := ctx.Err(); err != nil {
		return 0, false, err
	}
	k, v := it.SeekPrefixGE(key, key)
	if err := it.Error(); err != nil {
		return 0, false, errors.E(ctx, errors.CatStorage, errors.TypeIndexUnavailable, err)
	}
	if err := ctx.Err(); err != nil {
		return 0, false, err
	}
	if k == nil || !bytes.Equal(k.UserKey, key) {
		return 0, false, nil
	}
	if k.Kind() != sstable.InternalKeyKindSet || k.SeqNum() != 0 || len(v) != 8 {
		return 0, false, errors.E(ctx, errors.CatStorage, errors.TypeIndexUnavailable, errors.New("invalid absolute count SET"))
	}
	return binary.BigEndian.Uint64(v), true, nil
}
