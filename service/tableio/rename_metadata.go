package tableio

import (
	"encoding/json"
	"unicode/utf8"

	ice "github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// RenameColumnArgs describes one top-level field rename, not a DDL authorization.
type RenameColumnArgs struct {
	// FieldID is the stable user field ID in the selected native schema.
	FieldID int32
	// Name is the nonempty, exact UTF-8 new name, distinct from every current field name.
	Name string
	// TimestampMS is the proposed metadata update time in Unix milliseconds.
	TimestampMS int64
}

// validate checks the proposed edit's scalar bounds and requires an exact catalog record for admission.
func (a RenameColumnArgs) validate(ctx context.Context, r MetadataRead) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if r.Record.Location() == "" || a.TimestampMS <= 0 || a.FieldID <= 0 || a.FieldID > ice.MaxStructFieldID || a.Name == "" {
		return errors.ErrInvalidArgument(ctx, errors.New("RENAME needs an exact record, user field ID, nonempty name and positive time"))
	}
	if len(a.Name) > flatLimit {
		return flatBound(ctx)
	}
	if !utf8.ValidString(a.Name) {
		return errors.ErrInvalidArgument(ctx, errors.New("RENAME requires a valid UTF-8 field name"))
	}
	return nil
}

// PreviewRenameMetadata returns a local metadata-only child with one top-level flat field renamed by ID.
// Existing fields need only fit the bounded scan profile. The protected read, ownership, size and layout
// restrictions of [Manager.PreviewAddMetadata] apply. It
// refuses unchanged names, collisions and edits whose definition already exists in schema history. It neither
// changes field IDs or their watermark nor authorizes DDL, rewrites data, evaluates constraints or publishes.
// Known logical per-column write properties follow the renamed ID; invalid metrics modes and Parquet switches are
// not moved. A physical dictionary override is unsupported and a destination override is never silently adopted.
func (m *Manager) PreviewRenameMetadata(ctx context.Context, store *catalog.Store, r MetadataRead, a RenameColumnArgs) ([]byte, error) {
	if err := a.validate(ctx, r); err != nil {
		return nil, err
	}
	return m.previewEdit(ctx, store, r, schemaEdit{a.TimestampMS, a})
}

// project changes only the name in the selected schema; FreezeSchema rejects exact sibling-name collisions.
func (a RenameColumnArgs) project(ctx context.Context, meta table.Metadata) (model.Schema, error) {
	current, err := projectFields(ctx, meta.CurrentSchema(), scanFields)
	if err != nil {
		return model.Schema{}, err
	}
	next := current.Wire()
	if err := renameField(ctx, next, a.FieldID, a.Name); err != nil {
		return model.Schema{}, err
	}
	return freezeNextSchema(ctx, meta, next)
}

// renameField checks the destination against the current overlay before changing a field's name by ID.
func renameField(ctx context.Context, next *pb.Schema, id int32, name string) error {
	var target *pb.Field
	for _, field := range next.Fields {
		if field.Name == name {
			return errors.ErrInvalidArgument(ctx, errors.New("RENAME destination already exists"))
		}
		if field.Id == id {
			target = field
		}
	}
	if target == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("RENAME field is absent from the selected flat schema"))
	}
	target.Name = name
	return nil
}

// fields edits only the exact field's name, preserving its other native properties and every sibling.
func (a RenameColumnArgs) fields(ctx context.Context, fields []json.RawMessage) ([]json.RawMessage, error) {
	return changeField(ctx, fields, a.FieldID, "name", a.Name)
}

// changeField replaces one string property on the exact native field without round-tripping unrelated properties.
func changeField(ctx context.Context, fields []json.RawMessage, id int32, key, value string) ([]json.RawMessage, error) {
	return changeFields(ctx, fields, key, map[int32]string{id: value})
}

// changeFields consumes pending replacements in one native field scan, leaving untouched descriptions as raw bytes.
func changeFields(ctx context.Context, fields []json.RawMessage, key string, pending map[int32]string) ([]json.RawMessage, error) {
	for i, raw := range fields {
		if len(pending) == 0 {
			break
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		id, err := nativeFieldID(ctx, raw)
		if err != nil {
			return nil, err
		}
		value, ok := pending[id]
		if !ok {
			continue
		}
		field, err := metadataFields(ctx, raw)
		if err != nil {
			return nil, err
		}
		rawValue, err := json.Marshal(value)
		if err != nil {
			return nil, manifestCorrupt(ctx, err)
		}
		field[key] = rawValue
		fields[i], err = json.Marshal(field)
		if err != nil {
			return nil, manifestCorrupt(ctx, err)
		}
		delete(pending, id)
	}
	if len(pending) != 0 {
		return nil, manifestCorrupt(ctx, errors.New("projected field missing from native metadata"))
	}
	return fields, nil
}
