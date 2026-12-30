// Package input reads bounded input, including deployment files and HTTP documents, without taking ownership of its source.
package input

import (
	"fmt"
	"io"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// ReadLimited reads at most n bytes, discarding partial data on error. To detect overflow, request one byte
// beyond the accepted limit. It rejects impossible read counts and fails with [io.ErrNoProgress] after 100
// consecutive empty reads. A nil source or negative limit is invalid; zero is a valid limit and reads nothing.
// Cancellation stops further reads but cannot interrupt a blocked underlying Read.
func ReadLimited(ctx context.Context, in io.Reader, n int64) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if in == nil || n < 0 {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("bounded input requires a reader and a nonnegative limit"))
	}
	data, err := io.ReadAll(io.LimitReader(&reader{ctx: ctx, in: in}, n))
	if err != nil {
		return nil, err
	}
	return data, nil
}

// reader borrows a synchronous input source and never closes it.
type reader struct {
	ctx   context.Context
	in    io.Reader
	empty int
}

// Read checks cancellation before and after the underlying read, preserving a non-EOF input error.
func (r *reader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	n, err := r.in.Read(p)
	if n < 0 || n > len(p) {
		return 0, errors.Join(fmt.Errorf("input returned %d bytes for a %d-byte buffer", n, len(p)), err, r.ctx.Err())
	}
	if err == nil || err == io.EOF {
		if cause := r.ctx.Err(); cause != nil {
			return 0, cause
		}
		if n > 0 {
			r.empty = 0
		} else if err == nil && len(p) != 0 {
			r.empty++
			if r.empty == 100 {
				return 0, io.ErrNoProgress
			}
		}
	}
	return n, err
}
