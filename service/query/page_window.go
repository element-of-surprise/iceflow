package query

import (
	"math"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/concurrency/sync"
)

// cursorPage contains only immutable data; delivery must use an independently owned wire copy.
type cursorPage struct {
	number uint64
	rows   model.Batch
	eof    bool
	bytes  int64
}

// pageWindow retains at most one complete page. It does not own registration, authorization, engine I/O,
// transport or shutdown. Its caller must admit every fetch including replay, and protect the source throughout.
type pageWindow struct {
	mu         sync.Mutex
	rows       int
	bytes      int64
	last       cursorPage
	busy, lost bool
}

// newPageWindow sets fixed bounds on rows and encoded response bytes; the first page number is zero.
func newPageWindow(ctx context.Context, rows int, bytes int64) (*pageWindow, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if rows <= 0 || bytes <= 0 {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("page window requires positive row and byte bounds"))
	}
	return &pageWindow{rows: rows, bytes: bytes}, nil
}

// pageSource produces the next page once from an already protected source and returns a frozen batch even at EOF.
// The producer must bound its own working memory, honor cancellation and join its work before returning.
type pageSource func(context.Context) (model.Batch, bool, error)

// fetch replays the last retained page or admits exactly its successor for production outside the lock. A
// producer error, changed result schema or cancellation observed after production started loses the cursor: rows may have
// advanced. A producer error takes precedence over cancellation; a canceled success is discarded before validation.
// Admitting a successor drops the acknowledged rows before calling the source, retaining only their schema for comparison.
// Invalid requests and cancellation before admission consume nothing. This does not recheck delivery.
func (w *pageWindow) fetch(ctx context.Context, number uint64, next pageSource) (cursorPage, error) {
	if w == nil || w.rows <= 0 || w.bytes <= 0 || next == nil {
		return cursorPage{}, errors.ErrInvalidArgument(ctx, errors.New("uninitialized page window or missing source"))
	}
	w.mu.Lock()
	if err := ctx.Err(); err != nil {
		w.mu.Unlock()
		return cursorPage{}, err
	}
	switch {
	case w.lost:
		w.mu.Unlock()
		return cursorPage{}, errors.E(ctx, errors.CatQuery, errors.TypeCursorLost, errors.New("page production did not complete"))
	case w.busy:
		w.mu.Unlock()
		return cursorPage{}, errors.E(ctx, errors.CatQuery, errors.TypePreconditionFailed, errors.New("cursor fetch already active"))
	case w.last.rows != (model.Batch{}) && number == w.last.number:
		page := w.last
		w.mu.Unlock()
		return page, nil
	}
	if (w.last.rows == (model.Batch{}) && number != 0) ||
		(w.last.rows != (model.Batch{}) && (w.last.eof || w.last.number == math.MaxUint64 || number != w.last.number+1)) {
		w.mu.Unlock()
		return cursorPage{}, errors.ErrInvalidArgument(ctx, errors.New("not the retained or next cursor page"))
	}
	schema := w.last.rows.ResultSchema()
	w.last = cursorPage{}
	w.busy = true
	w.mu.Unlock()

	rows, eof, err := next(ctx)
	if err == nil {
		err = ctx.Err()
	}
	var encoded int64
	if err == nil {
		switch {
		case rows == (model.Batch{}) || (!eof && rows.NumRows() == 0):
			err = errors.ErrInvalidArgument(ctx, errors.New("page source returned no batch or made no progress"))
		case rows.NumRows() > w.rows || (!eof && number == math.MaxUint64):
			err = errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.New("cursor page exceeds its bounds"))
		default:
			encoded = rows.CursorPageBytes(number, eof)
			if encoded > w.bytes {
				err = errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.New("cursor page exceeds its bounds"))
			} else if schema != (model.ResultSchema{}) && !schema.Equal(rows.ResultSchema()) {
				err = errors.ErrInvalidArgument(ctx, errors.New("page source changed its result schema"))
			}
		}
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.busy = false
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		w.lost = true
		return cursorPage{}, err
	}
	w.last = cursorPage{number, rows, eof, encoded}
	return w.last, nil
}
