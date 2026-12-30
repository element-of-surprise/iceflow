package integrity

import (
	"math"
	"slices"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/engine/duckdb"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/element-of-surprise/iceflow/service/tableio"
	"github.com/gostdlib/base/values/sizes"
	"github.com/gostdlib/db/sqldb"
)

// SchemaCompute supplies trusted, isolated native compute for checking a registered schema transition.
type SchemaCompute struct {
	// Database is caller-owned with external access disabled and native resource limits enforced.
	Database *sqldb.DB
	// Compiler bounds compilation of the field-ID projections.
	Compiler *compile.Compiler
	// Bytes is a positive per-result encoded byte ceiling, at most 4 MiB.
	Bytes int64
}

// validate refuses incomplete compute inputs before any replay.
func (a SchemaCompute) validate(ctx context.Context) error {
	if a.Database == nil || a.Compiler == nil || a.Bytes <= 0 || a.Bytes > 4*sizes.MiB {
		return errors.ErrInvalidArgument(ctx, errors.New("invalid schema binding resources"))
	}
	return nil
}

// CheckBindings rechecks the candidate and recaptures its original parent's live data under fresh READ.
// It opens those same managed flat files under the replayed child metadata, projects every field by ID in
// native compute on both sides, and checks that the original typed row bag can be recovered without loss,
// except for a requested DROP, where precisely that ID is removed from the original projection first.
// The flat reader's separate per-scan bounds and the materialized compiler bounds apply. A newly added
// field must contain only typed NULLs. Both sides use the read-only projection profile, not a row rewrite.
// A widened field must recover the original signed integers, finite floating-point bits, or exact
// unscaled decimals within their original precision at the original scale. Failure
// returns nil. This checks no other evolution or historical data files and does not issue a receipt.
func (b *SchemaBuild) CheckBindings(ctx context.Context, read SchemaPreviewArgs, a SchemaCompute, limit int) (*SchemaCandidate, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := a.validate(ctx); err != nil {
		return nil, err
	}
	c, err := b.RecheckCandidate(ctx, read, limit)
	if err != nil {
		return nil, err
	}
	w := b.writer
	p := w.plan.writer
	snapshot := p.base.Pointer.Snapshot
	r := tableio.MetadataRead{Table: w.plan.target, Snapshot: p.base.Snapshot.GetID(),
		Record: model.NewObjectKey(snapshot.Location, snapshot.Digest), Credential: read.Credential, Deadline: read.Deadline, CloseTimeout: read.CloseTimeout}
	parent, err := read.Tables.CaptureProjection(ctx, p.store, r)
	if err != nil {
		return nil, err
	}
	image := parent.Image
	i := slices.IndexFunc(image.Objects, func(o tableio.FlatImageObject) bool {
		return o.Object.Role == catalog.RoleIcebergMetadata && o.Object.Ref == image.Table.GetMetadata()
	})
	if i < 0 {
		return nil, errors.E(ctx, errors.CatInternal, errors.TypeInternal, errors.New("captured schema parent lacks its exact metadata"))
	}
	image.Objects[i] = tableio.FlatImageObject{Object: b.file.Object, Bytes: b.file.Bytes}
	image.Table = image.Table.SetMetadata(b.file.Object.Ref)
	child, err := tableio.ReadProjectionImage(ctx, image)
	if err != nil {
		return nil, err
	}
	before, err := a.project(ctx, w.plan.target, parent.Rows)
	if err != nil {
		return nil, err
	}
	after, err := a.project(ctx, image.Table, child)
	if err != nil {
		return nil, err
	}
	changes := w.plan.changes
	drop, dropping := changes[0].GetChange().(*pb.SchemaChange_DropFieldId)
	switch {
	case dropping:
		err = checkDroppedRows(ctx, drop.DropFieldId, parent.Rows.Schema, child.Schema, before, after)
	case slices.ContainsFunc(changes, func(c *pb.SchemaChange) bool { return c.GetReorder() != nil }):
		err = checkReorderedRows(ctx, changes, parent.Rows.Schema, child.Schema, before, after)
	default:
		err = reverseSchemaRows(ctx, parent.Rows.Schema, child.Schema, before, after)
	}
	if err != nil {
		return nil, err
	}
	return c, nil
}

// project materializes each stable ID through the compiler and native row decoder, verifying the result's
// ordered labels, types, multiplicities and values against the independent flat scan.
func (a SchemaCompute) project(ctx context.Context, tb model.ImTable, data tableio.FlatTable) (model.Batch, error) {
	return duckdb.ProjectTable(ctx, a.Database, a.Compiler, compile.RowsSource{Table: tb.SetSchema(data.Schema), Batch: data.Batch}, a.Bytes)
}

// checkReorderedRows checks each intermediate rename and permutation, then compares the final fields and
// permuted parent rows with the scanned child's schema and typed row bag.
func checkReorderedRows(ctx context.Context, changes []*pb.SchemaChange, old, next model.Schema, before, after model.Batch) error {
	src, dst := old.Wire().Fields, next.Wire().Fields
	bad := func() error {
		return errors.ErrInvalidArgument(ctx, errors.New("REORDER differs from the requested parent permutation"))
	}
	pos := make(map[int32]int, len(src))
	ids := make([]int32, len(src))
	for i, f := range src {
		pos[f.Id] = i
		ids[i] = f.Id
	}
	for _, step := range changes {
		if order := step.GetReorder(); order != nil {
			if len(order.FieldIds) != len(src) || slices.Equal(ids, order.FieldIds) {
				return bad()
			}
			seen := make(map[int32]bool, len(src))
			for _, id := range order.FieldIds {
				if _, ok := pos[id]; !ok || seen[id] {
					return bad()
				}
				seen[id] = true
			}
			ids = order.FieldIds
			continue
		}
		rename := step.GetRename()
		j, ok := pos[rename.GetFieldId()]
		if rename == nil || !ok {
			return bad()
		}
		for _, f := range src {
			if f.Name == rename.Name {
				return bad()
			}
		}
		src[j].Name = rename.Name
	}
	if len(src) != len(ids) || len(dst) != len(ids) {
		return bad()
	}
	order := make([]int, len(ids))
	for i, id := range ids {
		j, ok := pos[id]
		if !ok || !src[j].EqualVT(dst[i]) {
			return bad()
		}
		order[i] = j
		delete(pos, id)
	}
	out := before.Wire()
	cols := slices.Clone(out.Schema.Columns)
	for i, j := range order {
		out.Schema.Columns[i] = cols[j]
		out.Schema.Columns[i].Label = src[j].Name
	}
	values := make([]*pb.Scalar, len(ids))
	for _, row := range out.Rows {
		if err := ctx.Err(); err != nil {
			return err
		}
		copy(values, row.Values)
		for i, j := range order {
			row.Values[i] = values[j]
		}
	}
	batch, err := model.FreezeBatch(ctx, out)
	if err != nil {
		return err
	}
	return sameSchemaRows(ctx, batch, after)
}

// checkDroppedRows independently projects the original typed row bag without exactly id. All surviving field
// definitions must match in their original order, and rows that become identical must retain their multiplicity.
func checkDroppedRows(ctx context.Context, id int32, old, next model.Schema, before, after model.Batch) error {
	fields := old.Wire().Fields
	i := slices.IndexFunc(fields, func(f *pb.Field) bool { return f.Id == id })
	dst := next.Wire().Fields
	if i < 0 || len(dst) == 0 || len(dst)+1 != len(fields) ||
		!slices.EqualFunc(slices.Delete(fields, i, i+1), dst, func(x, y *pb.Field) bool { return x.EqualVT(y) }) {
		return errors.ErrInvalidArgument(ctx, errors.New("DROP changed surviving fields or removed the wrong ID"))
	}
	out := before.Wire()
	out.Schema.Columns = slices.Delete(out.Schema.Columns, i, i+1)
	for _, row := range out.Rows {
		if err := ctx.Err(); err != nil {
			return err
		}
		row.Values = slices.Delete(row.Values, i, i+1)
	}
	projected, err := model.FreezeBatch(ctx, out)
	if err != nil {
		return err
	}
	return sameSchemaRows(ctx, projected, after)
}

// reverseSchemaRows restores original field identities and types from a child whose exact edit has been replayed.
// Dropping a non-NULL added value or narrowing a value not exactly representable at the original width must not hide
// a changed row. Reversing a floating-point promotion requires a finite value and preserves the sign of zero.
func reverseSchemaRows(ctx context.Context, old, next model.Schema, before, after model.Batch) error {
	src, dst := old.Wire().Fields, next.Wire().Fields
	invalid := func() error {
		return errors.ErrInvalidArgument(ctx, errors.New("schema transition is not lossless by field ID"))
	}
	if len(dst) < len(src) || len(dst) > len(src)+1 {
		return invalid()
	}
	out := after.Wire()
	for i, f := range src {
		n := dst[i]
		from, to := f.Type.GetPrimitive(), n.Type.GetPrimitive()
		base, child := f.Type.GetDecimal(), n.Type.GetDecimal()
		widerDecimal := base != nil && child != nil && child.Scale == base.Scale && child.Precision > base.Precision
		if f.Id != n.Id || f.Required != n.Required || !f.Type.EqualVT(n.Type) &&
			!(from == pb.PrimitiveType_PRIMITIVE_TYPE_INT32 && to == pb.PrimitiveType_PRIMITIVE_TYPE_INT64 ||
				from == pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT32 && to == pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64 || widerDecimal) {
			return invalid()
		}
		out.Schema.Columns[i] = &pb.ResultColumn{Label: f.Name, Type: f.Type}
	}
	out.Schema.Columns = out.Schema.Columns[:len(src)]
	for _, row := range out.Rows {
		if err := ctx.Err(); err != nil {
			return err
		}
		if len(dst) > len(src) && row.Values[len(src)].GetNull() == nil {
			return invalid()
		}
		row.Values = row.Values[:len(src)]
		for i, f := range src {
			cell := row.Values[i]
			if f.Type.GetPrimitive() == pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT32 && dst[i].Type.GetPrimitive() == pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64 && cell.GetNull() == nil {
				bits := cell.GetFloat64Bits()
				v := math.Float64frombits(bits)
				narrow := float32(v)
				if math.IsNaN(v) || math.IsInf(v, 0) || math.Float64bits(float64(narrow)) != bits {
					return invalid()
				}
				cell.Value = &pb.Scalar_Float32Bits{Float32Bits: math.Float32bits(narrow)}
			}
			cell.Type = f.Type
		}
	}
	// FreezeBatch checks each restored scalar against its original type, including INT32 bounds and decimal precision.
	restored, err := model.FreezeBatch(ctx, out)
	if err != nil {
		return err
	}
	return sameSchemaRows(ctx, restored, before)
}

// sameSchemaRows requires the same typed multiset, not matching row counts, positions or hashes alone.
func sameSchemaRows(ctx context.Context, got, want model.Batch) error {
	ok, err := got.SameRowBag(ctx, want)
	if err != nil {
		return err
	}
	if !ok {
		return errors.ErrInvalidArgument(ctx, errors.New("schema binding changed the typed row bag"))
	}
	return nil
}
