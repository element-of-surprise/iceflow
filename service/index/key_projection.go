package index

import (
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// keyProjection records physical row positions for one equality key from an exact, hydrated table schema.
// It owns its target binding. It must not be used with rows from another schema, including reordered rows.
type keyProjection struct {
	key       *storage.KeySchema
	table     model.Schema
	positions []int
	width     int
	size      int
	limit     int
}

// bindIndexKey matches top-level stable field IDs, types and requiredness rather than names. It validates the
// complete key profile, even for an empty table, without copying unrelated fields or retaining caller-owned messages.
func bindIndexKey(ctx context.Context, table model.Schema, target *storage.KeySchema, limit int) (*keyProjection, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	size, err := keyBaseSize(ctx, target, limit)
	if err != nil {
		return nil, err
	}
	ids := make([]int32, len(target.Fields))
	for i, field := range target.Fields {
		ids[i] = field.FieldId
	}
	fields, ok := table.ProjectFields(ids)
	if !ok {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("index key field absent from current table schema"))
	}
	p := &keyProjection{table: table, width: table.NumFields(), size: size, limit: limit}
	for i, k := range target.Fields {
		f := fields[i].Field
		if !f.Type.EqualVT(k.Type) || f.Required != k.Required {
			return nil, errors.ErrInvalidArgument(ctx, errors.New("index key field differs from current table schema"))
		}
		p.positions = append(p.positions, fields[i].Position)
	}
	p.key = target.CloneVT()
	return p, nil
}

// rowScratch holds borrowed cells and reusable key bytes for a single synchronous scan of one projection.
type rowScratch struct {
	cells []*pb.Scalar
	key   []byte
}

// encode borrows selected cells from the supplied row and returns an encoding valid only until the next call.
// An omitted tuple does not discard the scratch buffer. Every use of s must supply the same projection.
func (s *rowScratch) encode(ctx context.Context, p *keyProjection, row *pb.Row) ([]byte, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if p == nil || p.key == nil || row == nil || len(row.Values) != p.width {
		return nil, false, errors.ErrInvalidArgument(ctx, errors.New("row width differs from index key binding"))
	}
	if s.cells == nil {
		s.cells = make([]*pb.Scalar, len(p.positions))
	}
	for i, pos := range p.positions {
		s.cells[i] = row.Values[pos]
	}
	key, present, err := encodeInto(ctx, p.key, s.cells, p.size, p.limit, s.key)
	if present {
		s.key = key
	}
	return key, present, err
}
