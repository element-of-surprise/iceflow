package tableio

import (
	"encoding/json"
	"iter"
	"unicode/utf8"

	ice "github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/required"
	"github.com/element-of-surprise/iceflow/service/model"
)

// RenameOverlayArgs describes an ordered sequence of renames and reorders. The caller retains the
// steps and must not mutate them during the call. Intermediate names do not allocate schemas or enter the metadata log.
type RenameOverlayArgs struct {
	// Changes selects two to 64 ordered renames or complete reorders. It cannot be combined with the other edit fields.
	Changes []*pb.SchemaChange
	// Steps contains stable-ID renames before FinalOrder. There must be two to 64 edits in total.
	Steps []*pb.RenameColumn
	// FinalOrder, if present, must move at least one field and name each current field exactly once.
	FinalOrder *pb.ReorderColumns
	// AfterOrder contains stable-ID renames to apply after FinalOrder. It must be empty without a reorder.
	AfterOrder []*pb.RenameColumn
	// TimestampMS is the proposed metadata update time in Unix milliseconds.
	TimestampMS int64
}

// validate bounds every step before admission, including the total number of name bytes, and rejects absent
// oneof wrappers before reading the caller-supplied protobufs through their generated getters.
func (a RenameOverlayArgs) validate(ctx context.Context, r MetadataRead) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	n := len(a.Changes)
	if a.Changes != nil {
		if len(a.Steps) != 0 || a.FinalOrder != nil || len(a.AfterOrder) != 0 {
			return errors.ErrInvalidArgument(ctx, errors.New("ordered changes cannot be combined with separate rename or reorder steps"))
		}
	} else if len(a.Steps) > 64 || len(a.AfterOrder) > 64 {
		return errors.ErrInvalidArgument(ctx, errors.New("rename overlay exceeds step limit"))
	} else if a.FinalOrder == nil && len(a.AfterOrder) != 0 {
		return errors.ErrInvalidArgument(ctx, errors.New("post-reorder renames require a permutation"))
	} else {
		n = len(a.Steps) + len(a.AfterOrder)
		if a.FinalOrder != nil {
			n++
		}
	}
	if r.Record.Location() == "" || a.TimestampMS <= 0 || n < 2 || n > 64 {
		return errors.ErrInvalidArgument(ctx, errors.New("rename overlay requires an exact record, positive time and 2 to 64 steps"))
	}
	for _, change := range a.Changes {
		if required.Missing(change.GetChange()) {
			return errors.ErrInvalidArgument(ctx, errors.New("rename overlay has an unset change"))
		}
	}
	room := int(flatLimit)
	for step, order := range a.edits() {
		if order != nil {
			if err := (ReorderColumnArgs{FieldIDs: order.FieldIds, TimestampMS: a.TimestampMS}).validate(ctx, r); err != nil {
				return err
			}
		} else {
			name := step.GetName()
			if len(name) > room {
				return flatBound(ctx)
			}
			if step.GetFieldId() <= 0 || step.GetFieldId() > ice.MaxStructFieldID || name == "" || !utf8.ValidString(name) {
				return errors.ErrInvalidArgument(ctx, errors.New("rename overlay requires valid stable IDs and UTF-8 names"))
			}
			room -= len(name)
		}
	}
	return nil
}

// edits visits the requested steps in order without copying any native field definitions or protobufs.
func (a RenameOverlayArgs) edits() iter.Seq2[*pb.RenameColumn, *pb.ReorderColumns] {
	return func(yield func(*pb.RenameColumn, *pb.ReorderColumns) bool) {
		if a.Changes != nil {
			for _, change := range a.Changes {
				if !yield(change.GetRename(), change.GetReorder()) {
					return
				}
			}
			return
		}
		for _, step := range a.Steps {
			if !yield(step, nil) {
				return
			}
		}
		if a.FinalOrder != nil && !yield(nil, a.FinalOrder) {
			return
		}
		for _, step := range a.AfterOrder {
			if !yield(step, nil) {
				return
			}
		}
	}
}

// PreviewRenameOverlay applies renames and complete reorders on one protected parent in the bounded read profile.
// Known column write overrides follow the stable IDs of current fields. Valid retention, GC, metadata-log and
// default metrics settings and positive data and delete file size targets remain unchanged. Other properties are unsupported.
// It returns only the final metadata child. Each destination must be free at its step.
// It refuses implicit historical snapshot schemas and a final definition already retained by the parent.
// It performs no upload, catalog mutation, constraint validation or write authorization.
func (m *Manager) PreviewRenameOverlay(ctx context.Context, s *catalog.Store, r MetadataRead, a RenameOverlayArgs) ([]byte, error) {
	if err := a.validate(ctx, r); err != nil {
		return nil, err
	}
	return m.previewEdit(ctx, s, r, schemaEdit{a.TimestampMS, a})
}

// project resolves each step on the preceding step's schema and allocates only the final schema ID.
func (a RenameOverlayArgs) project(ctx context.Context, meta table.Metadata) (model.Schema, error) {
	if err := explicitSchemaHistory(ctx, meta); err != nil {
		return model.Schema{}, err
	}
	base, err := projectFields(ctx, meta.CurrentSchema(), scanFields)
	if err != nil {
		return model.Schema{}, err
	}
	next := base.Wire()
	if err := boundColumnProperties(ctx, meta, next); err != nil {
		return model.Schema{}, err
	}
	for step, order := range a.edits() {
		if err := ctx.Err(); err != nil {
			return model.Schema{}, err
		}
		if order != nil {
			if err := (ReorderColumnArgs{FieldIDs: order.FieldIds}).permute(ctx, next); err != nil {
				return model.Schema{}, err
			}
		} else if err := renameField(ctx, next, step.FieldId, step.Name); err != nil {
			return model.Schema{}, err
		}
	}
	return freezeNextSchema(ctx, meta, next)
}

// fields applies the final names in one scan of the native descriptions, then applies any final permutation.
func (a RenameOverlayArgs) fields(ctx context.Context, fields []json.RawMessage) ([]json.RawMessage, error) {
	names := make(map[int32]string, len(a.Steps))
	var last *pb.ReorderColumns
	for step, order := range a.edits() {
		if order != nil {
			last = order
		} else {
			names[step.FieldId] = step.Name
		}
	}
	fields, err := changeFields(ctx, fields, "name", names)
	if err != nil {
		return nil, err
	}
	if last != nil {
		return (ReorderColumnArgs{FieldIDs: last.FieldIds}).fields(ctx, fields)
	}
	return fields, nil
}
