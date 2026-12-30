package catalog

import (
	"crypto/sha256"
	"io"
	"math"
	"uuid"

	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	dependency "github.com/element-of-surprise/iceflow/service/internal/required"
	"github.com/element-of-surprise/iceflow/service/model"
)

// controlBody adapts the caller's context-aware reader without transferring ownership.
type controlBody struct {
	ctx  context.Context
	body blob.Reader
}

// Read checks cancellation and refuses malformed read counts before handing bytes to the dispatcher.
func (r controlBody) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	n, err := r.body.ReadContext(r.ctx, p)
	if n < 0 || n > len(p) || (n == 0 && err == nil) {
		return 0, errors.ErrInvalidArgument(r.ctx, errors.New("invalid or stalled control write body"))
	}
	return n, err
}

// controlBytes captures the exact bounded body, including EOF, before a caller-bound slot persists the command.
// A failure delivered with the last byte is not success. The caller owns its reader even on failure.
func controlBytes(ctx context.Context, put blob.PutArgs) ([]byte, error) {
	return boundedControlBytes(ctx, put, slotLimit)
}

// checkControlBody refuses a nil or typed-nil body or out-of-range declared size as InvalidArgument, then returns any
// context error unchanged or InvalidArgument for a missing digest. It does not read or verify the payload.
func checkControlBody(ctx context.Context, put blob.PutArgs, limit int64) error {
	if dependency.Missing(put.Body) || put.Size <= 0 || put.Size > limit {
		return errors.ErrInvalidArgument(ctx, errors.New("invalid control write body or size"))
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if put.SHA256 == (model.Digest{}) {
		return errors.ErrInvalidArgument(ctx, errors.New("control write requires a SHA-256 digest"))
	}
	return nil
}

// boundedControlBytes takes one exact, digest-checked copy of the proposed write within the caller's format
// limit. Short reads fill that same copy; only a read past its end needs a separate byte for the EOF probe.
// After checking body and size, it refuses cancellation or a missing Put digest before allocating the payload
// or consuming the reader. It never closes the reader. V1 enrollment always uses the smaller slotLimit.
func boundedControlBytes(ctx context.Context, put blob.PutArgs, limit int64) ([]byte, error) {
	if err := checkControlBody(ctx, put, limit); err != nil {
		return nil, err
	}
	data := make([]byte, int(put.Size))
	r := controlBody{ctx, put.Body}
	for off := 0; ; {
		buf := data[off:]
		if len(buf) == 0 {
			var extra [1]byte
			buf = extra[:]
		}
		n, err := r.Read(buf)
		off += n
		if err != nil && err != io.EOF {
			return nil, err
		}
		if off > len(data) || (err == io.EOF && off != len(data)) {
			return nil, errors.ErrInvalidArgument(ctx, errors.New("control write body length mismatch"))
		}
		if err == io.EOF {
			break
		}
	}
	if sha256.Sum256(data) != put.SHA256 {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("control write body digest mismatch"))
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return data, nil
}

// classify checks the request and canonical destination without consuming its body or touching either store.
// It returns the positive completion budget for a beginning identity write or zero for a backed status write.
func (s identitySlot) classify(ctx context.Context, w ControlWrite) (int64, error) {
	if w.ID == uuid.Nil() || w.Work != identityWork(s.tx) || !w.Put.IfNoneMatch || w.Put.IfMatch != "" || w.Put.LeaseID != (blob.LeaseID{}) {
		return 0, errors.ErrInvalidArgument(ctx, errors.New("identity cell requires exact work and an unleased conditional create"))
	}
	l := newLayout(s.scope)
	switch {
	case w.Put.Location == l.location(identityName(s.tx)) && w.Use == ControlNewGrowth && w.Begin != nil && w.Begin.RetainedBytes > 0:
		return w.Begin.RetainedBytes, nil
	case w.Put.Location == l.location(statusName(s.tx)) && w.Use == ControlRequired && w.Begin == nil:
		return 0, nil
	case w.Put.Location == l.location(statusName(s.tx)) && w.Use == ControlNewGrowth && w.Begin != nil && w.Begin.RetainedBytes == 0:
		// Identify found a durable identity instead of obtaining a positive acknowledgement. Reuse only its
		// existing funded cell and its exact initial status; this shape must never create or enlarge a grant.
		return 0, nil
	default:
		return 0, unsupported(ctx, "unsupported identity cell destination or write class")
	}
}

// write routes a catalog identity-initialization request without requiring an external caller to calculate funding
// or open a provider cell. It also routes the first attempt's exact conditional allocation and admission failure.
// Before reserving a permanent allocation, an identity Begin validates the exact identity and
// completion envelope, using the budget captured before the first body read. A status request never funds or
// provisions a missing cell. This method owns the call until dispatch returns; it neither retries nor changes routes.
func (c *identityClient) write(ctx context.Context, w ControlWrite) (blob.WriteResult, error) {
	var zero blob.WriteResult
	if err := c.enter(ctx); err != nil {
		return zero, err
	}
	defer c.leave()
	p := c.pool
	if w.Work.Attempt != 0 {
		if w.Use == ControlRequired {
			return p.failAdmission(ctx, w, nil)
		}
		a, err := p.inspectFirst(ctx, w)
		if err != nil {
			return zero, err
		}
		if err := p.enrollFirst(ctx, a); err != nil {
			return zero, err
		}
		if err := p.slot(a.tx).checkSendID(ctx, a.id, firstSend); err != nil {
			return zero, err
		}
		return p.targets.Put(ctx, blob.PutArgs{Location: a.location, IfMatch: a.match, Body: &bodyReader{data: a.body}, Size: int64(len(a.body)), SHA256: a.digest})
	}
	tx := w.Work.Transaction
	if len(tx) != 64 {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("invalid identity transaction digest"))
	}
	if _, err := digestOf(ctx, string(tx)); err != nil {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("invalid identity transaction digest"))
	}
	s := p.slot(tx)
	budget, err := s.classify(ctx, w)
	if err != nil {
		return zero, err
	}
	data, err := controlBytes(ctx, w.Put)
	if err != nil {
		return zero, err
	}
	if budget > 0 {
		if budget > math.MaxInt64-int64(len(data)) {
			return zero, errors.ErrInvalidArgument(ctx, errors.New("identity funding overflows"))
		}
		n := int64(len(data)) + budget
		if _, err := s.enrollment(ctx, w.ID, data, budget, n); err != nil {
			return zero, err
		}
		s, err = p.open(ctx, tx, n)
		if err != nil {
			return zero, err
		}
		return s.begin(ctx, w.ID, data, budget)
	}
	r, err := p.existing(ctx, s)
	if err != nil {
		return zero, err
	}
	if r.Create == nil {
		return zero, errors.E(ctx, errors.CatConflict, errors.TypePreconditionFailed, errors.New("status has no enrolled identity"))
	}
	if !r.Observed {
		if err := s.reconcile(ctx); err != nil {
			return zero, err
		}
	}
	return s.completeExact(ctx, w.ID, data)
}
