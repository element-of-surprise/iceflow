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

// ReorderColumnArgs proposes a complete permutation of the selected flat schema's stable field IDs.
type ReorderColumnArgs struct {
	// FieldIDs names every selected field once, in the desired order. The caller must not modify it during the call.
	FieldIDs []int32
	// TimestampMS is the proposed metadata update time in Unix milliseconds.
	TimestampMS int64
}

// validate bounds the requested permutation and rejects repeated or reserved IDs before any I/O.
func (a ReorderColumnArgs) validate(ctx context.Context, r MetadataRead) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if r.Record.Location() == "" || a.TimestampMS <= 0 || len(a.FieldIDs) < 2 || len(a.FieldIDs) > 64 {
		return errors.ErrInvalidArgument(ctx, errors.New("REORDER requires an exact record, positive time and 2 to 64 fields"))
	}
	seen := make(map[int32]bool, len(a.FieldIDs))
	for _, id := range a.FieldIDs {
		if id <= 0 || id > ice.MaxStructFieldID || seen[id] {
			return errors.ErrInvalidArgument(ctx, errors.New("REORDER field ID is invalid or repeated"))
		}
		seen[id] = true
	}
	return nil
}

// PreviewReorderMetadata creates a local metadata-only child under fresh READ. Only a nonidentity permutation of
// all current fields in the bounded read profile is accepted. It allocates one fresh schema, keeps the
// field watermark and complete native field definitions, and neither changes data files nor checks write
// authority, constraints or indexes.
func (m *Manager) PreviewReorderMetadata(ctx context.Context, s *catalog.Store, r MetadataRead, a ReorderColumnArgs) ([]byte, error) {
	if err := a.validate(ctx, r); err != nil {
		return nil, err
	}
	return m.previewEdit(ctx, s, r, schemaEdit{a.TimestampMS, a})
}

// project resolves IDs only against the selected schema; a retained field is not necessarily current.
func (a ReorderColumnArgs) project(ctx context.Context, meta table.Metadata) (model.Schema, error) {
	if err := explicitSchemaHistory(ctx, meta); err != nil {
		return model.Schema{}, err
	}
	current, err := projectFields(ctx, meta.CurrentSchema(), scanFields)
	if err != nil {
		return model.Schema{}, err
	}
	next := current.Wire()
	if err := a.permute(ctx, next); err != nil {
		return model.Schema{}, err
	}
	return freezeNextSchema(ctx, meta, next)
}

// permute moves complete fields on a private projection and rejects missing, repeated or unchanged orders.
func (a ReorderColumnArgs) permute(ctx context.Context, next *pb.Schema) error {
	ids := make(map[int32]*pb.Field, len(next.Fields))
	for _, f := range next.Fields {
		ids[f.Id] = f
	}
	if len(next.Fields) != len(a.FieldIDs) {
		return errors.ErrInvalidArgument(ctx, errors.New("REORDER requires all current fields"))
	}
	changed := false
	for i, id := range a.FieldIDs {
		f := ids[id]
		if f == nil {
			return errors.ErrInvalidArgument(ctx, errors.New("REORDER field missing or repeated"))
		}
		changed = changed || next.Fields[i].Id != id
		next.Fields[i] = f
		delete(ids, id)
	}
	if !changed {
		return errors.ErrInvalidArgument(ctx, errors.New("REORDER leaves field order unchanged"))
	}
	return nil
}

// explicitSchemaHistory additionally requires a schema ID on every snapshot before dropping or reordering columns.
func explicitSchemaHistory(ctx context.Context, meta table.Metadata) error {
	for _, snap := range meta.Snapshots() {
		if err := ctx.Err(); err != nil {
			return err
		}
		if snap.SchemaID == nil {
			return flatRefusal(ctx, "schema edit requires explicit historical snapshot schemas")
		}
	}
	return ctx.Err()
}

// fields reorders complete original field descriptions rather than re-encoding them from a projected schema.
func (a ReorderColumnArgs) fields(ctx context.Context, fields []json.RawMessage) ([]json.RawMessage, error) {
	byID := make(map[int32]json.RawMessage, len(fields))
	for _, raw := range fields {
		id, err := nativeFieldID(ctx, raw)
		if err != nil {
			return nil, err
		}
		byID[id] = raw
	}
	for i, id := range a.FieldIDs {
		raw, ok := byID[id]
		if !ok {
			return nil, manifestCorrupt(ctx, errors.New("REORDER field absent from native schema"))
		}
		fields[i] = raw
	}
	return fields, nil
}
