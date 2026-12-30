package model

import (
	"math"
	"slices"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"google.golang.org/protobuf/encoding/protowire"
)

// RowWindow returns up to count consecutive rows from offset in a frozen batch, retaining its exact schema.
// Count must be positive; offset may equal NumRows for a typed empty window. A full window reuses the frozen
// batch; a partial window copies only selected row pointers. Windows are positions, not durable identities.
func (b Batch) RowWindow(ctx context.Context, offset, count int) (Batch, error) {
	if err := ctx.Err(); err != nil {
		return Batch{}, boundaryError(ctx, err)
	}
	if b.wire == nil || offset < 0 || offset > b.NumRows() || count <= 0 {
		return Batch{}, errors.ErrInvalidArgument(ctx, errors.New("invalid materialized row window"))
	}
	end := offset + min(count, b.NumRows()-offset)
	return b.window(ctx, offset, end)
}

// window returns a validated half-open row range without retaining unselected rows. It withholds the
// result if cancellation is visible after preparing the window, including an empty or full window.
func (b Batch) window(ctx context.Context, start, end int) (Batch, error) {
	out := b
	if start != 0 || end != b.NumRows() {
		out = Batch{wire: &pb.Batch{Schema: b.wire.Schema, Rows: slices.Clone(b.wire.Rows[start:end])}}
	}
	if err := ctx.Err(); err != nil {
		return Batch{}, boundaryError(ctx, err)
	}
	return out, nil
}

// CursorPage returns the largest ordered prefix starting at offset that fits rows and bytes. Bytes bounds the
// encoded FetchCursorResponse, including its number, typed batch and EOF on the final page. Offset may equal
// NumRows for a typed empty EOF. A row that cannot fit on its own (including EOF if last) is never skipped.
// At the last uint64 page number all remaining rows and EOF must fit; otherwise it returns ResourceExhausted and no page.
// A complete page reuses the frozen input; a partial page retains only the selected row pointers and schema.
// Cancellation observed before delivery returns neither a page nor EOF. The bounds apply to the page, not its producer.
func (b Batch) CursorPage(ctx context.Context, offset int, number uint64, rows int, bytes int64) (Batch, bool, error) {
	if err := ctx.Err(); err != nil {
		return Batch{}, false, boundaryError(ctx, err)
	}
	if b.wire == nil || offset < 0 || offset > b.NumRows() || rows < 1 || bytes < 1 {
		return Batch{}, false, errors.ErrInvalidArgument(ctx, errors.New("invalid materialized cursor page bounds or offset"))
	}
	n := b.NumRows()
	if number == math.MaxUint64 && rows < n-offset {
		return Batch{}, false, noNextPage(ctx)
	}
	size := (&pb.Batch{Schema: b.wire.Schema}).SizeVT()
	header := (&pb.FetchCursorResponse{Page: number}).SizeVT() + protowire.SizeTag(2)
	final := (&pb.FetchCursorResponse{Eof: true}).SizeVT()
	fits := func(batchBytes int, eof bool) bool {
		total := header + protowire.SizeBytes(batchBytes)
		if eof {
			total += final
		}
		return int64(total) <= bytes
	}
	end := offset
	for end < n && end-offset < rows {
		if err := ctx.Err(); err != nil {
			return Batch{}, false, boundaryError(ctx, err)
		}
		next := size + protowire.SizeTag(2) + protowire.SizeBytes(b.wire.Rows[end].SizeVT())
		if !fits(next, end+1 == n) {
			break
		}
		size, end = next, end+1
	}
	if end == offset && (end < n || !fits(size, true)) {
		return Batch{}, false, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted,
			errors.Join(errors.New("one cursor row or empty response exceeds the page byte bound"), errors.ErrPermanent))
	}
	if number == math.MaxUint64 && end < n {
		return Batch{}, false, noNextPage(ctx)
	}
	page, err := b.window(ctx, offset, end)
	return page, err == nil && end == n, err
}

// noNextPage reports that remaining rows would require an unrepresentable successor page number.
func noNextPage(ctx context.Context) error {
	return errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted,
		errors.Join(errors.New("cursor has no page number left for remaining rows"), errors.ErrPermanent))
}
