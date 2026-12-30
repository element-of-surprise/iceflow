package tableio

import (
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"math"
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

// AddColumnArgs describes one local optional-column metadata edit, not an authorized DDL request.
type AddColumnArgs struct {
	// Field supplies the fresh user ID and nullable flat field; the caller must keep it unchanged during the call.
	Field *pb.Field
	// TimestampMS is the proposed metadata update time in Unix milliseconds, not a trusted clock reading.
	TimestampMS int64
}

// validate checks caller inputs before protected I/O; the parent time and allocator are checked after admission.
func (a AddColumnArgs) validate(ctx context.Context, r MetadataRead) error {
	if err := checkAddField(ctx, r, a.Field); err != nil {
		return err
	}
	if a.TimestampMS <= 0 {
		return errors.ErrInvalidArgument(ctx, errors.New("ADD metadata needs a positive update time"))
	}
	return nil
}

// PreviewAddMetadata returns a caller-owned v2 metadata-only child of the exact selected table under fresh READ.
// The field and allocator restrictions of [Manager.PreviewAddColumn] apply. It retains data snapshots and native
// registries, adds one schema, and records the parent in the metadata log. Input and output are each at most 4 MiB.
// A name mapping, a write override for the new name, a per-path dictionary override or enabled automatic metadata
// deletion is unsupported. Failure yields no bytes. This does not reserve IDs, write a file, check mutation authority,
// evaluate constraints, or publish the schema.
func (m *Manager) PreviewAddMetadata(ctx context.Context, store *catalog.Store, r MetadataRead, a AddColumnArgs) ([]byte, error) {
	if err := a.validate(ctx, r); err != nil {
		return nil, err
	}
	return m.previewEdit(ctx, store, r, schemaEdit{a.TimestampMS, a})
}

// previewEdit derives a local metadata child from bytes read inside a fresh exact-head cursor.
func (m *Manager) previewEdit(ctx context.Context, store *catalog.Store, r MetadataRead, edit schemaEdit) ([]byte, error) {
	return protectedTable(ctx, store, r, maxClosureObjects, func(root *catalog.ReadRoot) ([]byte, error) {
		raw, err := m.metadataBytes(ctx, root, r)
		if err != nil {
			return nil, err
		}
		return edit.child(ctx, RestoreVersion{Table: r.Table, Metadata: raw})
	})
}

// columnEdit derives a checked projection and edits only the corresponding original native fields.
type columnEdit interface {
	project(context.Context, table.Metadata) (model.Schema, error)
	fields(context.Context, []json.RawMessage) ([]json.RawMessage, error)
}

// schemaEdit pairs one metadata operation with its proposed update time.
type schemaEdit struct {
	at int64
	columnEdit
}

// project validates a nullable ADD against the persisted column watermark.
func (a AddColumnArgs) project(ctx context.Context, meta table.Metadata) (model.Schema, error) {
	return addColumnSchema(ctx, meta, a.Field)
}

// child edits the selected schema's original JSON so existing fields and unrelated native records are not
// narrowed by re-encoding them through the supported flat projection. The registry borrows historical records
// from its raw array until the full successor metadata is encoded.
func (a schemaEdit) child(ctx context.Context, base RestoreVersion) ([]byte, error) {
	meta, err := base.metadata(ctx)
	if err != nil {
		return nil, err
	}
	props := meta.Properties()
	if _, ok := props["schema.name-mapping.default"]; ok {
		return nil, flatRefusal(ctx, "schema edit cannot update a name mapping")
	}
	if err := metadataDeletionMode(ctx, props.Get(table.MetadataDeleteAfterCommitEnabledKey, "false")); err != nil {
		return nil, err
	}
	if a.at < meta.LastUpdatedMillis() {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("schema edit time precedes the parent"))
	}
	next, err := a.project(ctx, meta)
	if err != nil {
		return nil, err
	}
	root, err := metadataFields(ctx, base.Metadata)
	if err != nil {
		return nil, err
	}
	schemas := meta.Schemas()
	registry := make([]json.RawMessage, 0, len(schemas)+1)
	registry, err = selectRecords(ctx, root["schemas"], registry, len(schemas), nil)
	if err != nil {
		return nil, err
	}
	selected := meta.CurrentSchema().ID
	i := slices.IndexFunc(schemas, func(s *ice.Schema) bool { return s.ID == selected })
	if i < 0 {
		return nil, manifestCorrupt(ctx, errors.New("missing selected schema"))
	}
	wire := next.Wire()
	if err := editColumnProperties(ctx, root, meta, wire); err != nil {
		return nil, err
	}
	newID := int(wire.Id)
	child, err := a.extend(ctx, registry[i], newID, schemas[i].NumFields())
	if err != nil {
		return nil, err
	}
	loc := base.Table.GetMetadata().Location
	b, err := table.MetadataBuilderFromBase(meta, loc)
	if err != nil {
		return nil, manifestCorrupt(ctx, err)
	}
	var native ice.Schema
	if err := json.Unmarshal(child, &native); err != nil {
		return nil, manifestCorrupt(ctx, err)
	}
	if err := b.AddSchema(&native); err != nil {
		return nil, errors.ErrInvalidArgument(ctx, err)
	}
	if err := b.SetCurrentSchemaID(-1); err != nil {
		return nil, manifestCorrupt(ctx, err)
	}
	if b.CurrentSchema().ID != newID {
		return nil, flatRefusal(ctx, "schema edit would reuse a historical schema")
	}
	lastColumn := max(meta.LastColumnID(), native.HighestFieldID())
	if b.LastColumnID() != lastColumn {
		return nil, manifestCorrupt(ctx, errors.New("schema builder disagrees with schema or allocator"))
	}
	// Build stamps local wall time for a schema-only change. Select its retention suffix directly instead:
	// validation must parse the proposed time, not reject a valid parent ahead of this machine's clock.
	root["metadata-log"], err = appendParentLog(ctx, meta, root["metadata-log"], loc)
	if err != nil {
		return nil, err
	}
	root["schemas"], err = json.Marshal(append(registry, child))
	if err != nil {
		return nil, manifestCorrupt(ctx, err)
	}
	root["current-schema-id"] = json.RawMessage(strconv.Itoa(newID))
	root["last-column-id"] = json.RawMessage(strconv.Itoa(lastColumn))
	root["last-updated-ms"] = json.RawMessage(strconv.FormatInt(a.at, 10))
	out, err := json.Marshal(root)
	if err != nil {
		return nil, manifestCorrupt(ctx, err)
	}
	if len(out) > flatLimit {
		return nil, flatBound(ctx)
	}
	check, err := decodeSchema(ctx, out, base.Table.GetID())
	if err != nil {
		return nil, err
	}
	if !check.Equal(next) {
		return nil, manifestCorrupt(ctx, errors.New("native metadata differs from projected schema"))
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// columnWritePrefixes names the pinned writer settings whose suffix is an exact column name.
var columnWritePrefixes = [...]string{
	table.MetricsModeColumnConfPrefix, table.ParquetBloomFilterColumnEnabledKeyPrefix,
	table.ParquetBloomFilterColumnFPPKeyPrefix, table.ParquetBloomFilterColumnNDVKeyPrefix,
	table.ParquetColumnStatsEnabledKeyPrefix, table.ParquetCompressionColumnCodecKeyPrefix, table.ParquetCompressionColumnLevelKeyPrefix,
}

// checkColumnOverride validates metrics modes, explicit Parquet switches and scalar bloom-filter sizing bounds
// before rebinding them. It does not validate a complete writer configuration or choose a sizing strategy.
func checkColumnOverride(ctx context.Context, prefix, value string) error {
	switch prefix {
	case table.MetricsModeColumnConfPrefix:
		_, err := parseColumnMode(ctx, value)
		return err
	case table.ParquetBloomFilterColumnEnabledKeyPrefix, table.ParquetColumnStatsEnabledKeyPrefix:
		if !strings.EqualFold(value, "true") && !strings.EqualFold(value, "false") {
			return flatRefusal(ctx, "column write switch requires true or false")
		}
	case table.ParquetBloomFilterColumnFPPKeyPrefix:
		if p, err := strconv.ParseFloat(value, 64); err != nil || !(p > 0 && p < 1) {
			return flatRefusal(ctx, "column bloom filter probability must be strictly between zero and one")
		}
	case table.ParquetBloomFilterColumnNDVKeyPrefix:
		if n, err := strconv.ParseInt(value, 10, 64); err != nil || n <= 0 || n > math.MaxUint32 {
			return flatRefusal(ctx, "column bloom filter distinct count must be a positive uint32")
		}
	}
	return nil
}

// editColumnProperties moves the pinned writer's exact name-keyed settings with their top-level stable field ID.
// It detaches all vacated names before installing replacements so a name swap is independent of field order.
// Removing a field removes its settings. Neither a new field nor a renamed one may adopt a dangling destination override.
// It validates moved overrides with checkColumnOverride and indexes raw values only when an override moves or disappears.
// Physical dictionary paths have no stable field binding here, so a change of names refuses them rather than guessing.
func editColumnProperties(ctx context.Context, root map[string]json.RawMessage, meta table.Metadata, next *pb.Schema) error {
	parent := meta.Properties()
	if len(parent) == 0 {
		return nil
	}
	var props map[string]json.RawMessage
	dest := make(map[int32]string, len(next.Fields))
	for _, field := range next.Fields {
		dest[field.Id] = field.Name
	}
	var moved map[string]json.RawMessage
	namesChanged := len(next.Fields) != meta.CurrentSchema().NumFields()
	for _, field := range meta.CurrentSchema().Fields() {
		id := int32(field.ID)
		name := dest[id]
		if name == field.Name {
			delete(dest, id)
			continue
		}
		namesChanged = true
		for _, prefix := range columnWritePrefixes {
			src := prefix + "." + field.Name
			if value, found := parent[src]; found {
				if name != "" {
					if err := checkColumnOverride(ctx, prefix, value); err != nil {
						return err
					}
				}
				if props == nil {
					var err error
					props, err = metadataFields(ctx, root["properties"])
					if err != nil {
						return err
					}
				}
				if name != "" {
					if moved == nil {
						moved = make(map[string]json.RawMessage)
					}
					moved[prefix+"."+name] = props[src]
				}
				delete(props, src)
			}
		}
	}
	if namesChanged {
		for key := range parent {
			if strings.HasPrefix(key, "write.parquet.dict-encoding-enabled.column.") {
				return flatRefusal(ctx, "schema edit cannot rebind physical Parquet dictionary paths")
			}
		}
	}
	for _, name := range dest {
		for _, prefix := range columnWritePrefixes {
			key := prefix + "." + name
			_, found := parent[key]
			if props != nil {
				_, found = props[key]
			}
			if found {
				return flatRefusal(ctx, "schema edit destination already has a column write property")
			}
		}
	}
	if props != nil {
		for k, value := range moved {
			props[k] = value
		}
		raw, err := json.Marshal(props)
		if err != nil {
			return manifestCorrupt(ctx, err)
		}
		root["properties"] = raw
	}
	return nil
}

// extend edits the selected native schema, borrowing unchanged field descriptions until the child is encoded.
func (a schemaEdit) extend(ctx context.Context, raw json.RawMessage, id, count int) (json.RawMessage, error) {
	schema, err := metadataFields(ctx, raw)
	if err != nil {
		return nil, err
	}
	fields, err := selectRecords(ctx, schema["fields"], make([]json.RawMessage, 0, count+1), count, nil)
	if err != nil {
		return nil, err
	}
	fields, err = a.fields(ctx, fields)
	if err != nil {
		return nil, err
	}
	schema["fields"], err = json.Marshal(fields)
	if err != nil {
		return nil, manifestCorrupt(ctx, err)
	}
	schema["schema-id"] = json.RawMessage(strconv.Itoa(id))
	out, err := json.Marshal(schema)
	if err != nil {
		return nil, manifestCorrupt(ctx, err)
	}
	return out, nil
}

// nativeFieldID reads just the stable ID of a validated native field, without copying its description or extensions.
func nativeFieldID(ctx context.Context, raw json.RawMessage) (int32, error) {
	var field struct {
		ID int32 `json:"id"`
	}
	if err := jsonv2.Unmarshal(raw, &field); err != nil {
		return 0, manifestCorrupt(ctx, err)
	}
	if field.ID <= 0 {
		return 0, manifestCorrupt(ctx, errors.New("native field has no positive ID"))
	}
	return field.ID, nil
}

// fields appends the new nullable field without re-encoding any of its siblings.
func (a AddColumnArgs) fields(ctx context.Context, fields []json.RawMessage) ([]json.RawMessage, error) {
	f := ice.NestedField{ID: int(a.Field.Id), Name: a.Field.Name, Doc: a.Field.Documentation}
	switch a.Field.Type.GetPrimitive() {
	case pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN:
		f.Type = ice.BooleanType{}
	case pb.PrimitiveType_PRIMITIVE_TYPE_INT32:
		f.Type = ice.Int32Type{}
	case pb.PrimitiveType_PRIMITIVE_TYPE_INT64:
		f.Type = ice.Int64Type{}
	case pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT32:
		f.Type = ice.Float32Type{}
	case pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64:
		f.Type = ice.Float64Type{}
	case pb.PrimitiveType_PRIMITIVE_TYPE_STRING:
		f.Type = ice.StringType{}
	case pb.PrimitiveType_PRIMITIVE_TYPE_BINARY:
		f.Type = ice.BinaryType{}
	case pb.PrimitiveType_PRIMITIVE_TYPE_DATE:
		f.Type = ice.DateType{}
	case pb.PrimitiveType_PRIMITIVE_TYPE_TIME:
		f.Type = ice.TimeType{}
	case pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP:
		f.Type = ice.TimestampType{}
	case pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ:
		f.Type = ice.TimestampTzType{}
	case pb.PrimitiveType_PRIMITIVE_TYPE_UUID:
		f.Type = ice.UUIDType{}
	default:
		var err error
		switch t := a.Field.Type.GetKind().(type) {
		case *pb.DataType_Decimal:
			f.Type, err = addDecimalType(ctx, t.Decimal)
		case *pb.DataType_FixedBytes:
			f.Type, err = addFixedType(ctx, t.FixedBytes)
		default:
			return nil, flatRefusal(ctx, "unsupported ADD field type")
		}
		if err != nil {
			return nil, err
		}
	}
	item, err := json.Marshal(f)
	if err != nil {
		return nil, manifestCorrupt(ctx, err)
	}
	return append(fields, item), nil
}
