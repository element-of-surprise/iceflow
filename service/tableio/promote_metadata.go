package tableio

import (
	"encoding/json"

	ice "github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// PromoteColumnArgs proposes a metadata-only widening for one stable field of an exact flat table selection.
type PromoteColumnArgs struct {
	// FieldID is the top-level user field ID in the selected native schema.
	FieldID int32
	// Type is INT64 for INT32 or FLOAT64 for FLOAT32, or unspecified when Decimal is set.
	Type pb.PrimitiveType
	// Decimal, when non-nil, requests greater precision at the original scale. Keep it unchanged during preview.
	Decimal *pb.DecimalType
	// TimestampMS is the proposed metadata update time in Unix milliseconds.
	TimestampMS int64
}

// validate checks caller inputs before read admission.
func (a PromoteColumnArgs) validate(ctx context.Context, r MetadataRead) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if r.Record.Location() == "" || a.TimestampMS <= 0 || a.FieldID <= 0 || a.FieldID > ice.MaxStructFieldID {
		return errors.ErrInvalidArgument(ctx, errors.New("PROMOTE needs an exact record, user field ID and positive time"))
	}
	if a.Decimal != nil {
		if a.Type != pb.PrimitiveType_PRIMITIVE_TYPE_UNSPECIFIED {
			return errors.ErrInvalidArgument(ctx, errors.New("promotion has two destination types"))
		}
		_, err := addDecimalType(ctx, a.Decimal)
		return err
	}
	if a.Type != pb.PrimitiveType_PRIMITIVE_TYPE_INT64 && a.Type != pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64 {
		return flatRefusal(ctx, "flat promotion requires an int64 or float64 destination")
	}
	return nil
}

// PreviewPromoteMetadata returns a local metadata-only child widening a flat INT32 to INT64, FLOAT32 to FLOAT64,
// or decimal to a higher precision at the same scale.
// The protected read, ownership, size and historical-schema restrictions of [Manager.PreviewRenameMetadata]
// apply. It refuses statistics files and any retained partition or sort field using the promoted ID. It does not change
// files, validate constraint or index compatibility, grant write authority or publish a catalog change.
func (m *Manager) PreviewPromoteMetadata(ctx context.Context, store *catalog.Store, r MetadataRead, a PromoteColumnArgs) ([]byte, error) {
	if err := a.validate(ctx, r); err != nil {
		return nil, err
	}
	return m.previewEdit(ctx, store, r, schemaEdit{a.TimestampMS, a})
}

// project checks the retained layout and requires the source and destination to form a supported widening pair.
func (a PromoteColumnArgs) project(ctx context.Context, meta table.Metadata) (model.Schema, error) {
	if err := refuseStatistics(ctx, meta); err != nil {
		return model.Schema{}, err
	}
	if err := independentOfLayouts(ctx, meta, a.FieldID); err != nil {
		return model.Schema{}, err
	}
	current, err := projectFields(ctx, meta.CurrentSchema(), scanFields)
	if err != nil {
		return model.Schema{}, err
	}
	next := current.Wire()
	for _, field := range next.Fields {
		if field.Id == a.FieldID {
			if a.Decimal != nil {
				d := field.Type.GetDecimal()
				if d == nil || d.Scale != a.Decimal.Scale || d.Precision >= a.Decimal.Precision {
					return model.Schema{}, flatRefusal(ctx, "decimal promotion requires greater precision at the original scale")
				}
				field.Type.Kind = &pb.DataType_Decimal{Decimal: a.Decimal}
				return freezeNextSchema(ctx, meta, next)
			}
			src := field.Type.GetPrimitive()
			if !(src == pb.PrimitiveType_PRIMITIVE_TYPE_INT32 && a.Type == pb.PrimitiveType_PRIMITIVE_TYPE_INT64 ||
				src == pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT32 && a.Type == pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64) {
				return model.Schema{}, flatRefusal(ctx, "unsupported source and destination for flat promotion")
			}
			field.Type.Kind = &pb.DataType_Primitive{Primitive: a.Type}
			return freezeNextSchema(ctx, meta, next)
		}
	}
	return model.Schema{}, errors.ErrInvalidArgument(ctx, errors.New("PROMOTE field is absent from the selected flat schema"))
}

// fields widens the one validated native primitive type while retaining its ID, name and other properties.
func (a PromoteColumnArgs) fields(ctx context.Context, fields []json.RawMessage) ([]json.RawMessage, error) {
	if a.Decimal != nil {
		d, err := addDecimalType(ctx, a.Decimal)
		if err != nil {
			return nil, err
		}
		return changeField(ctx, fields, a.FieldID, "type", d.String())
	}
	if a.Type == pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64 {
		return changeField(ctx, fields, a.FieldID, "type", "double")
	}
	return changeField(ctx, fields, a.FieldID, "type", "long")
}
