package tableio

import (
	"encoding/json"
	"slices"
	"strconv"
	"strings"

	ice "github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// DropColumnArgs proposes removal of one stable top-level field from the selected schema only.
type DropColumnArgs struct {
	// FieldID is the stable ID of the field to remove. It is not made available for reuse.
	FieldID int32
	// TimestampMS is the proposed metadata update time in Unix milliseconds.
	TimestampMS int64
}

// validate checks the proposed edit and exact record before protected I/O.
func (a DropColumnArgs) validate(ctx context.Context, r MetadataRead) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if r.Record.Location() == "" || a.TimestampMS <= 0 || a.FieldID <= 0 || a.FieldID > ice.MaxStructFieldID {
		return errors.ErrInvalidArgument(ctx, errors.New("DROP needs an exact record, user field ID and positive time"))
	}
	return nil
}

// PreviewDropMetadata builds local child metadata under fresh READ, retaining the field's old schema and
// allocation watermark. Existing fields must fit the bounded read profile. It refuses to remove the last column,
// reuse an earlier schema, or interpret statistics or retained partition and sort dependencies. Known column write
// overrides on current fields are supported: only those on the dropped field are removed. Valid table-level
// snapshot retention, GC, positive metadata-log limits and explicitly disabled metadata deletion survive unchanged.
// Positive data and delete file size targets survive unchanged; the edit writes no data or delete file.
// Other properties are refused.
// It does not erase data or check catalog constraints,
// indexes, incident foreign keys or write authority. It does not upload or publish the change.
func (m *Manager) PreviewDropMetadata(ctx context.Context, store *catalog.Store, r MetadataRead, a DropColumnArgs) ([]byte, error) {
	if err := a.validate(ctx, r); err != nil {
		return nil, err
	}
	return m.previewEdit(ctx, store, r, schemaEdit{a.TimestampMS, a})
}

// project checks retained file-layout dependencies before deriving a nonempty flat result by stable ID.
func (a DropColumnArgs) project(ctx context.Context, meta table.Metadata) (model.Schema, error) {
	if err := refuseStatistics(ctx, meta); err != nil {
		return model.Schema{}, err
	}
	if err := explicitSchemaHistory(ctx, meta); err != nil {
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
	if err := boundColumnProperties(ctx, meta, next); err != nil {
		return model.Schema{}, err
	}
	for i, field := range next.Fields {
		if field.Id == a.FieldID {
			if len(next.Fields) == 1 {
				return model.Schema{}, flatRefusal(ctx, "flat DROP requires a surviving column")
			}
			next.Fields = slices.Delete(next.Fields, i, i+1)
			return freezeNextSchema(ctx, meta, next)
		}
	}
	return model.Schema{}, errors.ErrInvalidArgument(ctx, errors.New("DROP field absent from selected schema"))
}

// boundColumnProperties permits schema-independent retention, GC, file size targets and default metrics settings and
// known write overrides bound to exact current top-level fields. It checks column modes, switches and bloom sizing
// bounds even on fields being removed, and validates retention values without selecting or expiring any snapshot.
func boundColumnProperties(ctx context.Context, meta table.Metadata, schema *pb.Schema) error {
	props := meta.Properties()
	if len(props) == 0 {
		return nil
	}
	names := make(map[string]bool, len(schema.Fields))
	for _, f := range schema.Fields {
		names[f.Name] = true
	}
	for k, value := range props {
		if err := ctx.Err(); err != nil {
			return err
		}
		if k == table.WriteTargetFileSizeBytesKey || k == table.WriteDeleteTargetFileSizeBytesKey {
			if n, err := strconv.ParseUint(value, 10, 63); err != nil || n == 0 {
				return flatRefusal(ctx, "schema edit requires a positive file size target in bytes")
			}
			continue
		}
		if ok, err := schemaPolicy(ctx, k, value); err != nil {
			return err
		} else if ok {
			continue
		}
		bound := false
		for _, prefix := range columnWritePrefixes {
			if name, ok := strings.CutPrefix(k, prefix+"."); ok && names[name] {
				if err := checkColumnOverride(ctx, prefix, value); err != nil {
					return err
				}
				bound = true
				break
			}
		}
		if !bound {
			return flatRefusal(ctx, "schema edit requires column write properties bound to current fields")
		}
	}
	return nil
}

// independentOfLayouts requires that no retained partition transform or sort key, active or not, uses id.
// The edit does not need to understand or rewrite transforms on other stable IDs.
func independentOfLayouts(ctx context.Context, meta table.Metadata, id int32) error {
	for _, spec := range meta.PartitionSpecs() {
		for _, field := range spec.Fields() {
			if slices.Contains(field.SourceIDs, int(id)) {
				return flatRefusal(ctx, "retained partition spec uses edited field")
			}
		}
	}
	for _, order := range meta.SortOrders() {
		for _, field := range order.Fields() {
			if slices.Contains(field.SourceIDs, int(id)) {
				return flatRefusal(ctx, "retained sort order uses edited field")
			}
		}
	}
	return ctx.Err()
}

// fields removes just the checked field, preserving the original native descriptions of its siblings.
func (a DropColumnArgs) fields(ctx context.Context, fields []json.RawMessage) ([]json.RawMessage, error) {
	for i, raw := range fields {
		id, err := nativeFieldID(ctx, raw)
		if err != nil {
			return nil, err
		}
		if id == a.FieldID {
			return slices.Delete(fields, i, i+1), nil
		}
	}
	return nil, manifestCorrupt(ctx, errors.New("projected DROP field missing from native metadata"))
}
