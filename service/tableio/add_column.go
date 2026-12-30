package tableio

import (
	"math"
	"unicode/utf8"

	ice "github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// PreviewAddColumn returns the projected flat schema for appending one optional scalar field to an exact
// v2 catalog selection. A decimal must have valid precision and scale; fixed binary must be 1 through 4096 bytes.
// Existing fields must fit the bounded scan profile, not the rewrite profile. Before I/O, the new field must have a
// user ID, a nonempty UTF-8 name and UTF-8 documentation whose combined byte length fits the 4 MiB schema limit.
// The caller must not modify field during the call. Its ID must exceed the persisted column allocation watermark;
// the prospective schema ID follows every retained schema, not just the selected
// one. A fresh READ protects the selection as in [Manager.ReadSchema]. Failure returns a zero schema. This
// does not reserve either ID, read rows, authorize evolution, write metadata or check the head is still current.
func (m *Manager) PreviewAddColumn(ctx context.Context, store *catalog.Store, r MetadataRead, field *pb.Field) (model.Schema, error) {
	if err := checkAddField(ctx, r, field); err != nil {
		return model.Schema{}, err
	}
	return protectedTable(ctx, store, r, maxClosureObjects, func(root *catalog.ReadRoot) (model.Schema, error) {
		raw, err := m.metadataBytes(ctx, root, r)
		if err != nil {
			return model.Schema{}, err
		}
		meta, err := (RestoreVersion{Table: r.Table, Metadata: raw}).metadata(ctx)
		if err != nil {
			return model.Schema{}, err
		}
		return addColumnSchema(ctx, meta, field)
	})
}

// checkAddField rejects incomplete selections and non-optional or malformed field variants before admission.
func checkAddField(ctx context.Context, r MetadataRead, field *pb.Field) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if r.Record.Location() == "" || field == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("ADD preview requires an exact record and field"))
	}
	if field.Required {
		return flatRefusal(ctx, "ADD preview requires a nullable field")
	}
	if field.Id <= 0 || field.Id > ice.MaxStructFieldID || field.Name == "" {
		return errors.ErrInvalidArgument(ctx, errors.New("ADD requires a user field ID and nonempty name"))
	}
	if len(field.Documentation) > flatLimit-len(field.Name) {
		return flatBound(ctx)
	}
	if !utf8.ValidString(field.Name) || !utf8.ValidString(field.Documentation) {
		return errors.ErrInvalidArgument(ctx, errors.New("ADD requires valid UTF-8 field text"))
	}
	if variant, ok := field.Type.GetKind().(*pb.DataType_FixedBytes); ok {
		if variant == nil {
			return errors.ErrInvalidArgument(ctx, errors.New("ADD field contains a nil fixed binary variant"))
		}
		_, err := addFixedType(ctx, variant.FixedBytes)
		return err
	}
	if variant, ok := field.Type.GetKind().(*pb.DataType_Decimal); ok {
		if variant == nil {
			return errors.ErrInvalidArgument(ctx, errors.New("ADD field contains a nil decimal variant"))
		}
		_, err := addDecimalType(ctx, variant.Decimal)
		return err
	}
	primitive, ok := field.Type.GetKind().(*pb.DataType_Primitive)
	if ok && primitive == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("ADD field contains a nil primitive variant"))
	}
	if !ok || primitive.Primitive == pb.PrimitiveType_PRIMITIVE_TYPE_UNSPECIFIED {
		return flatRefusal(ctx, "ADD preview requires a supported scalar field")
	}
	if primitive.Primitive.Descriptor().Values().ByNumber(primitive.Primitive.Number()) == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("ADD field contains an unknown primitive type"))
	}
	return nil
}

// addFixedType enforces the flat reader's width limit before converting to the native fixed binary type.
func addFixedType(ctx context.Context, width uint32) (ice.FixedType, error) {
	if width == 0 {
		return ice.FixedType{}, errors.ErrInvalidArgument(ctx, errors.New("fixed binary ADD requires a positive width"))
	}
	if width > flatFixedWidth {
		return ice.FixedType{}, flatBound(ctx)
	}
	typ, err := ice.FixedTypeOf(int(width))
	if err != nil {
		return ice.FixedType{}, errors.ErrInvalidArgument(ctx, err)
	}
	return typ, nil
}

// addDecimalType binds the declared precision and scale without rounding or inferring either from values.
func addDecimalType(ctx context.Context, d *pb.DecimalType) (ice.DecimalType, error) {
	typ, err := ice.DecimalTypeOf(int(d.GetPrecision()), int(d.GetScale()))
	if err != nil {
		return ice.DecimalType{}, errors.ErrInvalidArgument(ctx, err)
	}
	return typ, nil
}

// addColumnSchema derives the new schema from verified native bytes, never the caller's catalog schema cache.
func addColumnSchema(ctx context.Context, meta table.Metadata, field *pb.Field) (model.Schema, error) {
	if int(field.Id) <= meta.LastColumnID() {
		return model.Schema{}, errors.ErrInvalidArgument(ctx, errors.New("added field ID is not above the stored column watermark"))
	}
	current, err := projectFields(ctx, meta.CurrentSchema(), scanFields)
	if err != nil {
		return model.Schema{}, err
	}
	next := current.Wire()
	next.Fields = append(next.Fields, field)
	return freezeNextSchema(ctx, meta, next)
}

// freezeNextSchema assigns a fresh registry ID and checks the flat schema bounds and Parquet field mapping.
func freezeNextSchema(ctx context.Context, meta table.Metadata, next *pb.Schema) (model.Schema, error) {
	high := 0
	for _, s := range meta.Schemas() {
		high = max(high, s.ID)
	}
	if high == math.MaxInt32 {
		return model.Schema{}, flatRefusal(ctx, "schema ID space is exhausted")
	}
	next.Id = int32(high + 1)
	if err := parquetSchemaBounds(ctx, len(next.Fields), next.SizeVT); err != nil {
		return model.Schema{}, err
	}
	if _, err := parquetFields(ctx, next); err != nil {
		return model.Schema{}, err
	}
	return model.FreezeSchema(ctx, next)
}
