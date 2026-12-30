package compile

import (
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/db/duckdbx"
	"github.com/element-of-surprise/iceflow/service/engine"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/db/sqldb"
)

// UniqueRows counts distinct conflicting key groups, not rows or pairs, for one stored UNIQUE rule in the
// materialized batch. It excludes rows with any NULL key component and compares flat string keys as exact bytes.
// Decimal and fixed-width binary components group by their native DECIMAL and BLOB values respectively.
// The compiler charges one scan node plus one node per component at depth two. Its caller must supply the whole
// authorized candidate relation for a meaningful absence observation. It does not check PKs or issue a receipt.
func (c *Compiler) UniqueRows(ctx context.Context, key model.ConstraintKey, t model.ImTable, batch model.Batch) (engine.Statement, error) {
	return c.scan(ctx, key, t, batch, uniqueRule)
}

// PrimaryKeyRows counts distinct invalid key groups for one stored primary key over the bounded materialized
// batch. A group is counted once if any component is NULL or it contains more than one row, including when both
// are true. NULLs group together at each position even on physically required key fields. Like
// [Compiler.UniqueRows] it charges one scan node plus one per component at depth two and uses binary equality.
// This checks both conditions regardless of deferral. It proves no row provenance and grants no write permission.
func (c *Compiler) PrimaryKeyRows(ctx context.Context, key model.ConstraintKey, t model.ImTable, b model.Batch) (engine.Statement, error) {
	return c.scan(ctx, key, t, b, primaryRule)
}

// chargeKeyScan consumes one root per scanned relation and a depth-two node per component of the group or match key.
func (s *selection) chargeKeyScan(ctx context.Context, relations, components int) error {
	for range relations {
		if err := s.step(ctx, 1); err != nil {
			return err
		}
	}
	for range components {
		if err := s.step(ctx, 2); err != nil {
			return err
		}
	}
	return nil
}

// keyRows resolves component kinds and counts conflicting groups or NULL-bearing rows. MERGE has already charged its
// scan against the predicate's remaining nodes before freezing the inline source.
func (c *Compiler) keyRows(ctx context.Context, t model.ImTable, in model.Batch, u *pb.KeyConstraint, m probe) (engine.Statement, error) {
	var zero engine.Statement
	types, err := t.GetSchema().MaterializedKinds(ctx)
	if err != nil {
		return zero, err
	}
	var allowed map[int32]bool
	primary := m != uniqueRule
	if primary {
		allowed = make(map[int32]bool)
	}
	for _, id := range u.FieldIds {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		if _, ok := types[id]; !ok {
			return zero, errors.ErrInvalidArgument(ctx, errors.New("key field absent from bound table"))
		}
		if primary {
			allowed[id] = true
		}
	}
	b := duckdbx.Builder()
	s := selection{depth: c.limits.Depth, remaining: c.limits.Nodes}
	if m != mergeSourceRule {
		if err := s.step(ctx, 1); err != nil {
			return zero, err
		}
	}
	src := rowSource{table: t, batch: in, nulls: allowed, profile: compareFields}
	if m == mergeSourceRule {
		src.inlineSource = true
	}
	binding, err := src.bind(ctx, b)
	if err != nil {
		return zero, err
	}
	if m != mergeSourceRule {
		if err := s.chargeKeyScan(ctx, 0, len(u.FieldIds)); err != nil {
			return zero, err
		}
	}
	if m == primaryNullRule {
		b.Add("SELECT COUNT(*) FROM ").Ident(binding.Alias).Add(" WHERE ")
		for i, id := range u.FieldIds {
			if i != 0 {
				b.Add(" OR ")
			}
			b.Ident(fieldName(id)).Add(" IS NULL")
		}
		return finishKeyCount(ctx, b, "null_rows")
	}
	b.Add("SELECT COUNT(*) FROM (SELECT 1 FROM ").Ident(binding.Alias)
	if !primary {
		for i, id := range u.FieldIds {
			if i == 0 {
				b.Add(" WHERE ")
			} else {
				b.Add(" AND ")
			}
			b.Ident(fieldName(id)).Add(" IS NOT NULL")
		}
	}
	b.Add(" GROUP BY ")
	for i, id := range u.FieldIds {
		if i != 0 {
			b.Add(", ")
		}
		b.Ident(fieldName(id))
		if types[id].Primitive == pb.PrimitiveType_PRIMITIVE_TYPE_STRING {
			b.Add(" COLLATE ").Ident("C")
		}
	}
	b.Add(" HAVING COUNT(*) > 1")
	if primary {
		for _, id := range u.FieldIds {
			b.Add(" OR COUNT(").Ident(fieldName(id)).Add(") = 0")
		}
	}
	b.Add(") AS ").Ident("_if_conflicts")
	return finishKeyCount(ctx, b, "conflicting_groups")
}

// PrimaryKeyNullRows counts each row with any NULL primary key component exactly once, even if it belongs
// to a repeated key. Unlike [Compiler.PrimaryKeyRows] it does not check uniqueness, so its observation can
// serve the always-immediate NULL condition when uniqueness is deferred. It does not choose transaction mode,
// certify complete input, or permit writes. It charges one scan node and one per component at depth two.
func (c *Compiler) PrimaryKeyNullRows(cx context.Context, k model.ConstraintKey, t model.ImTable, b model.Batch) (engine.Statement, error) {
	return c.scan(cx, k, t, b, primaryNullRule)
}

// finishKeyCount describes the one signed count produced by the bounded scan.
func finishKeyCount(ctx context.Context, b *sqldb.Builder, label string) (engine.Statement, error) {
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	return finishStatement(ctx, b, &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: label, Type: typ}}})
}
