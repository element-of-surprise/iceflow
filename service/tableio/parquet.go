package tableio

import (
	"math"
	"strconv"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/element-of-surprise/iceflow/internal/flatparquet"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/staging"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
	"github.com/gostdlib/base/values/sizes"
	"google.golang.org/protobuf/proto"
)

// parquetStage describes one format operation. ids maps input positions to trusted target IDs unless schemaOrder
// requires exact positional labels and types instead. Neither mode looks up a field by label.
type parquetStage struct {
	schema      model.Schema
	batch       model.Batch
	ids         immutable.Slice[int32]
	scope       staging.Scope
	bytes       int64
	schemaOrder bool
}

// parquetFile owns one sealed disposable file and its verified byte count and digest. The caller owes file.Close.
type parquetFile struct {
	file    staging.File
	content staging.Content
}

// StageFlatParquet encodes one caller-protected flat image into a new file in the supplied disposable scope.
// The caller establishes the schema and column order; every result label and type must also match its field
// at that position. The supplied schema alone supplies the physical field IDs: this cannot detect exchanged
// same-typed values under correct labels or authenticate a schema against catalog metadata. The logical ceiling is
// reserved before creation and remains charged until cleanup. On success the caller owes File.Close; on failure both
// results are zero and the scope retains any failed cleanup. The input limits (64 fields, 4096 rows and 4 MiB
// each for encoded schema and batch) are checked before copying the corresponding input. They do not bound native
// memory. Fixed binary retains its declared width (up to 4 KiB); its slots, NULLs included, may total at most
// 4 MiB per batch. FLOAT32 and FLOAT64 retain their declared widths. This does not select partitions, create an Iceberg
// data-file record, attest constraints, upload or publish. Decimal staging preserves the declared precision and
// scale and writes the frozen unscaled coefficient without rounding.
func StageFlatParquet(ctx context.Context, rows FlatTable, scope staging.Scope, ceiling int64) (staging.File, staging.Content, error) {
	f, err := stageParquet(ctx, parquetStage{schema: rows.Schema, batch: rows.Batch, scope: scope, bytes: ceiling, schemaOrder: true})
	return f.file, f.content, err
}

// parquetSink borrows an append-only staging file for one synchronous encode. It never exposes a path or closes it.
type parquetSink struct {
	ctx  context.Context
	file staging.File
	err  error
}

// Write retains the first staging refusal, even if the Parquet writer replaces or suppresses its cause.
func (s *parquetSink) Write(p []byte) (int, error) {
	if s.err != nil {
		return 0, s.err
	}
	n, err := s.file.Write(s.ctx, p)
	s.err = err
	return n, err
}

// stageParquet writes one complete flat primitive batch with stable IDs
// into a newly reserved staging file. It validates the entire mapping and required values before file creation.
// Failure returns no file and attempts cleanup; the scope still owns any refused cleanup. This is not an Iceberg
// data-file commit, a constraint check, an upload or authorization to publish.
func stageParquet(ctx context.Context, a parquetStage) (parquetFile, error) {
	var zero parquetFile
	record, err := a.record(ctx)
	if err != nil {
		return zero, err
	}
	defer record.Release()
	return encodeParquet(ctx, record, a.scope, a.bytes, nil)
}

// encodeParquet borrows one validated record and transfers one sealed file only on success.
func encodeParquet(ctx context.Context, record arrow.RecordBatch, scope staging.Scope, ceiling int64, metrics *flatMetrics) (parquetFile, error) {
	var zero parquetFile
	f, err := scope.NewFile(ctx, ceiling)
	if err != nil {
		return zero, err
	}
	fail := func(err error) (parquetFile, error) {
		return zero, errors.Join(err, f.Close(context.WithoutCancel(ctx)))
	}
	sink := &parquetSink{ctx: ctx, file: f}
	w, err := flatparquet.NewWriter(record.Schema(), sink)
	if err == nil {
		err = errors.Join(w.Write(record), w.Close())
	}
	if sink.err != nil {
		return fail(errors.Join(sink.err, err))
	}
	if err != nil {
		return fail(errors.E(ctx, errors.CatStorage, errors.TypeObjectUnavailable, err))
	}
	content, err := f.Seal(ctx)
	if err != nil {
		return fail(err)
	}
	if metrics != nil {
		meta, err := w.FileMetadata()
		if err != nil {
			return fail(errors.E(ctx, errors.CatInternal, errors.TypeInternal, err))
		}
		if err := metrics.collect(ctx, record, meta, content.Size); err != nil {
			return fail(err)
		}
		metrics.seal = content
	}
	return parquetFile{file: f, content: content}, nil
}

// record builds one owned Arrow record in target order. It checks frozen input sizes before making wire copies;
// this does not bound the caller's prior allocation or the Arrow writer's resident memory.
func (a parquetStage) record(ctx context.Context) (arrow.RecordBatch, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if a.bytes <= 0 || a.schema == (model.Schema{}) || a.batch == (model.Batch{}) {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("incomplete staged Parquet schema, mapping or byte ceiling"))
	}
	if a.batch.NumRows() > 4096 {
		return nil, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.New("flat Parquet batch exceeds format bounds"))
	}
	if !a.schemaOrder && a.ids.Len() != a.schema.NumFields() {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("incomplete staged Parquet field mapping"))
	}
	s, fields, err := frozenParquetFields(ctx, a.schema)
	if err != nil {
		return nil, err
	}
	if a.batch.EncodedBytes() > 4*sizes.MiB {
		return nil, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.New("flat Parquet batch exceeds format bounds"))
	}
	var fixedBytes int64
	for _, field := range fields {
		if t, ok := field.Type.(*arrow.FixedSizeBinaryType); ok {
			fixedBytes += int64(t.ByteWidth) * int64(a.batch.NumRows())
		}
	}
	if fixedBytes > flatLimit {
		return nil, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.New("flat Parquet fixed slots exceed format bounds"))
	}
	b := a.batch.Wire()
	if len(b.Schema.Columns) != len(fields) {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("result width does not match staged Parquet schema"))
	}
	order, err := a.columnOrder(ctx, s, b.Schema)
	if err != nil {
		return nil, err
	}

	builder := array.NewRecordBuilder(memory.DefaultAllocator, arrow.NewSchema(fields, nil))
	defer builder.Release()
	for _, row := range b.Rows {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		for i, j := range order {
			cell := row.Values[j]
			col := builder.Field(i)
			if cell.GetNull() != nil {
				if !fields[i].Nullable {
					return nil, errors.ErrInvalidArgument(ctx, errors.New("NULL in required Parquet field"))
				}
				col.AppendNull()
				continue
			}
			switch dst := col.(type) {
			case *array.Decimal128Builder:
				n, ok := flatparquet.Coefficient(cell.GetDecimal())
				if !ok {
					return nil, errors.ErrInvalidArgument(ctx, errors.New("unrepresentable flat Parquet decimal"))
				}
				dst.Append(n)
			case *array.BooleanBuilder:
				dst.Append(cell.GetBoolean())
			case *array.Int32Builder:
				dst.Append(int32(cell.GetInteger()))
			case *array.Date32Builder:
				dst.Append(arrow.Date32(cell.GetTemporal()))
			case *array.Time64Builder:
				dst.Append(arrow.Time64(cell.GetTemporal()))
			case *array.TimestampBuilder:
				dst.Append(arrow.Timestamp(cell.GetTemporal()))
			case *extensions.UUIDBuilder:
				dst.AppendBytes([16]byte(cell.GetUuid()))
			case *array.Int64Builder:
				dst.Append(cell.GetInteger())
			case *array.Float32Builder:
				dst.Append(math.Float32frombits(cell.GetFloat32Bits()))
			case *array.Float64Builder:
				dst.Append(math.Float64frombits(cell.GetFloat64Bits()))
			case *array.StringBuilder:
				dst.Append(cell.GetText())
			case *array.BinaryBuilder:
				dst.Append(cell.GetBinary())
			case *array.FixedSizeBinaryBuilder:
				dst.Append(cell.GetBinary())
			default:
				return nil, errors.E(ctx, errors.CatInternal, errors.TypeInternal, errors.New("unexpected flat field builder"))
			}
		}
	}
	return builder.NewRecordBatch(), nil
}

// columnOrder validates one binding for each target field against a result schema of the same width.
func (a parquetStage) columnOrder(ctx context.Context, s *pb.Schema, b *pb.ResultSchema) ([]int, error) {
	order := make([]int, len(s.Fields))
	if a.schemaOrder {
		for i, f := range s.Fields {
			if b.Columns[i].Label != f.Name || !proto.Equal(f.Type, b.Columns[i].Type) {
				return nil, errors.ErrInvalidArgument(ctx, errors.New("flat image columns disagree with selected schema order"))
			}
			order[i] = i
		}
		return order, nil
	}
	positions := make(map[int32]int, len(order))
	for i, id := range a.ids.All() {
		if _, exists := positions[id]; exists {
			return nil, errors.ErrInvalidArgument(ctx, errors.New("repeated input field ID"))
		}
		positions[id] = i
	}
	for i, f := range s.Fields {
		j, ok := positions[f.Id]
		if !ok || !proto.Equal(f.Type, b.Columns[j].Type) {
			return nil, errors.ErrInvalidArgument(ctx, errors.New("field mapping is not an exact typed bijection"))
		}
		order[i] = j
	}
	return order, nil
}

// frozenParquetFields bounds a frozen schema before copying its fields for column binding.
func frozenParquetFields(ctx context.Context, schema model.Schema) (*pb.Schema, []arrow.Field, error) {
	if err := parquetSchemaBounds(ctx, schema.NumFields(), schema.EncodedBytes); err != nil {
		return nil, nil, err
	}
	s := schema.Wire()
	fields, err := parquetFields(ctx, s)
	return s, fields, err
}

// parquetSchemaBounds enforces the flat profile's inclusive field and byte ceilings, sizing only admissible widths.
func parquetSchemaBounds(ctx context.Context, fields int, encodedBytes func() int) error {
	if fields == 0 {
		return errors.ErrInvalidArgument(ctx, errors.New("flat Parquet schema has no fields"))
	}
	if fields > 64 || encodedBytes() > 4*sizes.MiB {
		return errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted,
			errors.Join(errors.New("flat Parquet schema exceeds format bounds"), errors.ErrPermanent))
	}
	return nil
}

// parquetFields maps a size-checked schema into target order without changing its field identities.
func parquetFields(ctx context.Context, s *pb.Schema) ([]arrow.Field, error) {
	fields := make([]arrow.Field, len(s.Fields))
	for i, f := range s.Fields {
		v := arrow.Field{Name: f.Name, Nullable: !f.Required,
			Metadata: arrow.NewMetadata([]string{"PARQUET:field_id"}, []string{strconv.FormatInt(int64(f.Id), 10)})}
		switch f.Type.GetPrimitive() {
		case pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN:
			v.Type = arrow.FixedWidthTypes.Boolean
		case pb.PrimitiveType_PRIMITIVE_TYPE_INT32:
			v.Type = arrow.PrimitiveTypes.Int32
		case pb.PrimitiveType_PRIMITIVE_TYPE_DATE:
			v.Type = arrow.FixedWidthTypes.Date32
		case pb.PrimitiveType_PRIMITIVE_TYPE_TIME:
			v.Type = arrow.FixedWidthTypes.Time64us
		case pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP:
			v.Type = &arrow.TimestampType{Unit: arrow.Microsecond}
		case pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ:
			v.Type = arrow.FixedWidthTypes.Timestamp_us
		case pb.PrimitiveType_PRIMITIVE_TYPE_UUID:
			v.Type = extensions.NewUUIDType()
		case pb.PrimitiveType_PRIMITIVE_TYPE_INT64:
			v.Type = arrow.PrimitiveTypes.Int64
		case pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT32:
			v.Type = arrow.PrimitiveTypes.Float32
		case pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64:
			v.Type = arrow.PrimitiveTypes.Float64
		case pb.PrimitiveType_PRIMITIVE_TYPE_STRING:
			v.Type = arrow.BinaryTypes.String
		case pb.PrimitiveType_PRIMITIVE_TYPE_BINARY:
			v.Type = arrow.BinaryTypes.Binary
		default:
			if d := f.Type.GetDecimal(); d != nil {
				v.Type = &arrow.Decimal128Type{Precision: int32(d.Precision), Scale: int32(d.Scale)}
				break
			}
			width := f.Type.GetFixedBytes()
			if width == 0 {
				return nil, errors.E(ctx, errors.CatCatalog, errors.TypeUnsupportedSchema,
					errors.Join(errors.New("unsupported flat Parquet field type"), errors.ErrPermanent))
			}
			if width > flatFixedWidth {
				return nil, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted,
					errors.Join(errors.New("flat Parquet fixed width exceeds format bounds"), errors.ErrPermanent))
			}
			v.Type = &arrow.FixedSizeBinaryType{ByteWidth: int(width)}
		}
		fields[i] = v
	}
	return fields, nil
}
