package model

import (
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/gostdlib/base/values/sizes"
)

// SameRowBag compares the ordered result schemas and complete frozen rows, ignoring row order but not multiplicity.
// Both batches must be frozen and each must fit 4096 rows and 4 MiB of encoded protobuf, checked before building
// the comparison map, even if both values refer to the same batch. Exceeding either fixed limit is permanent
// ResourceExhausted. An exact process-local encoding distinguishes NULL, zero, signed-zero bit patterns and empty
// values; it is not SQL equality, a persisted canonical encoding, or an authorization check. The call neither
// modifies nor reorders either batch. Successive mismatches with matching opposite endpoints reduce to their
// unmatched rows without encoding. Unrelated mismatches use exact multiplicity counts. Different encoded lengths
// rule out a reorder.
// Errors, including observed cancellation, return false.
func (b Batch) SameRowBag(ctx context.Context, other Batch) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, boundaryError(ctx, err)
	}
	if b.wire == nil || other.wire == nil {
		return false, errors.ErrInvalidArgument(ctx, errors.New("row comparison requires two frozen batches"))
	}
	tooLarge := func() error {
		return errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted,
			errors.Join(errors.New("row comparison exceeds flat image bounds"), errors.ErrPermanent))
	}
	if b.NumRows() > 4096 || other.NumRows() > 4096 {
		return false, tooLarge()
	}
	leftSize := b.EncodedBytes()
	if leftSize > 4*sizes.MiB {
		return false, tooLarge()
	}
	if b.wire == other.wire {
		if err := ctx.Err(); err != nil {
			return false, boundaryError(ctx, err)
		}
		return true, nil
	}
	rightSize := other.EncodedBytes()
	if rightSize > 4*sizes.MiB {
		return false, tooLarge()
	}
	if err := ctx.Err(); err != nil {
		return false, boundaryError(ctx, err)
	}
	if leftSize != rightSize || b.NumRows() != other.NumRows() || !b.wire.Schema.EqualVT(other.wire.Schema) {
		return false, nil
	}
	counts := make(map[string]*int)
	var scratch []byte
	count := func(row *pb.Row, delta int) error {
		size := row.SizeVT()
		if size > cap(scratch) {
			scratch = make([]byte, size)
		}
		buf := scratch[:size]
		if _, err := row.MarshalToSizedBufferVT(buf); err != nil {
			return errors.E(ctx, errors.CatInternal, errors.TypeInternal, err)
		}
		if n := counts[string(buf)]; n != nil {
			*n += delta
		} else {
			n := new(int)
			*n = delta
			counts[string(buf)] = n
		}
		return nil
	}
	var plus, minus *pb.Row
	for i, left := range b.wire.Rows {
		if err := ctx.Err(); err != nil {
			return false, boundaryError(ctx, err)
		}
		right := other.wire.Rows[i]
		if left.EqualVT(right) {
			continue
		}
		if plus == nil {
			plus, minus = left, right
			continue
		}
		if plus.EqualVT(right) {
			if minus.EqualVT(left) {
				plus, minus = nil, nil
			} else {
				plus = left
			}
			continue
		}
		if minus.EqualVT(left) {
			minus = right
			continue
		}
		if err := count(plus, 1); err != nil {
			return false, err
		}
		if err := count(minus, -1); err != nil {
			return false, err
		}
		plus, minus = left, right
	}
	if err := ctx.Err(); err != nil {
		return false, boundaryError(ctx, err)
	}
	if plus != nil {
		if len(counts) == 0 {
			return false, nil
		}
		if err := count(plus, 1); err != nil {
			return false, err
		}
		if err := count(minus, -1); err != nil {
			return false, err
		}
	}
	for _, diff := range counts {
		if *diff != 0 {
			return false, nil
		}
	}
	if err := ctx.Err(); err != nil {
		return false, boundaryError(ctx, err)
	}
	return true, nil
}

// CheckWorkingPair requires two complete frozen batches whose combined protobuf size is at most 4 MiB,
// counting both schemas even if the rows are empty. Two references to one batch still count twice.
// It sizes frozen rows in groups of at most 64 without copying or encoding them, stops once the pair exceeds
// the ceiling and checks cancellation between groups and before success. It bounds logical working images
// only, not allocations during a scan, projection, rewrite or candidate check.
func (b Batch) CheckWorkingPair(ctx context.Context, other Batch) error {
	if err := ctx.Err(); err != nil {
		return boundaryError(ctx, err)
	}
	if b.wire == nil || other.wire == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("working pair requires both row images"))
	}
	tooLarge := func() error {
		return errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted,
			errors.Join(errors.New("combined working images exceed the encoded byte limit"), errors.ErrPermanent))
	}
	room := int(4 * sizes.MiB)
	images := []*pb.Batch{b.wire, other.wire}
	if b.wire == other.wire {
		room /= 2
		images = images[:1]
	}
	for _, image := range images {
		room -= (&pb.Batch{Schema: image.Schema}).SizeVT()
		if room < 0 {
			return tooLarge()
		}
	}
	for _, image := range images {
		for rows := image.Rows; len(rows) != 0; {
			if err := ctx.Err(); err != nil {
				return boundaryError(ctx, err)
			}
			n := min(64, len(rows))
			room -= (&pb.Batch{Rows: rows[:n]}).SizeVT()
			if room < 0 {
				return tooLarge()
			}
			rows = rows[n:]
		}
	}
	if err := ctx.Err(); err != nil {
		return boundaryError(ctx, err)
	}
	return nil
}
