package main

import (
	"bytes"
	"io"
	"math"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/element-of-surprise/iceflow/internal/flatparquet"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/gostdlib/base/values/sizes"
)

const (
	parquetColumns    = 64
	parquetRows       = 4096
	parquetGroupRows  = 512
	parquetInput      = 4 * sizes.MiB
	parquetFixedWidth = 4 * sizes.KiB
)

// parquetOutput limits one private destination to 8 MiB of encoded bytes including the footer. Its first failure is sticky.
type parquetOutput struct {
	ctx context.Context
	dst io.Writer
	n   int
	err error
}

// Write rejects a canceled export or an oversized chunk before forwarding any bytes, including during footer cleanup.
// An in-progress destination write is not interrupted. A partial or impossible count prevents all later writes.
func (o *parquetOutput) Write(p []byte) (int, error) {
	if o.err == nil {
		o.err = o.ctx.Err()
	}
	if o.err == nil && len(p) > 8*sizes.MiB-o.n {
		o.err = errors.New("Parquet result exceeds 8 MiB")
	}
	if o.err != nil {
		return 0, o.err
	}
	n, err := (checkedOutput{o.ctx, o.dst}).Write(p)
	o.n += n
	o.err = err
	return n, err
}

// queryParquet encodes one retained flat result in projection order. Unlike Iceberg data files, these
// query columns have no table field IDs. Ambiguous or empty labels are refused rather than renamed. No
// bytes are exposed before the footer succeeds. The limits bound logical input/output, not native memory.
func queryParquet(ctx context.Context, reply *pb.ExecuteTransactionResponse) ([]byte, error) {
	var buf bytes.Buffer
	if err := encodeQueryParquet(ctx, &buf, reply); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// encodeQueryParquet validates a retained result before encoding it into private storage, which must be discarded on error.
func encodeQueryParquet(ctx context.Context, dst io.Writer, reply *pb.ExecuteTransactionResponse) error {
	b, err := exportBatch(ctx, reply)
	if err != nil {
		return err
	}
	return encodeParquet(ctx, dst, func(check, appendBatch func(*pb.Batch) error) error {
		if err := check(b); err != nil {
			return err
		}
		return appendBatch(b)
	})
}

// writeParquetStream withholds all output from stdout until both the terminal status and file footer succeed.
func writeParquetStream(ctx context.Context, out io.Writer, recv func() (*pb.ExecuteQueryResponse, error)) error {
	var buf bytes.Buffer
	if err := encodeParquetStream(ctx, &buf, recv); err != nil {
		return err
	}
	return writeBytes(ctx, out, buf.Bytes())
}

// encodeParquetStream writes groups of at most 512 rows to private storage, independent of page boundaries.
// Its caller must discard everything on failure. Repeated schemas count against the input byte ceiling.
// The encoder borrows dst without closing it.
func encodeParquetStream(ctx context.Context, dst io.Writer, recv streamReceive) error {
	return encodeParquet(ctx, dst, func(check, appendBatch func(*pb.Batch) error) error {
		return visitStream(ctx, recv, check, func(v *pb.ExecuteQueryResponse) error { return appendBatch(v.Page.Batch) })
	})
}

// encodeParquet lends check and appendBatch to one synchronous source of validated same-schema batches.
// The source must check each batch before appending it and return any failure. A stream may withhold its final
// checked batch until transport completion. After source or row-group failure, writer cleanup sends no more
// bytes to dst. No caller may publish dst until this function succeeds.
func encodeParquet(ctx context.Context, dst io.Writer, source func(check, appendBatch func(*pb.Batch) error) error) error {
	var builder *array.RecordBuilder
	var writer *pqarrow.FileWriter
	sink := parquetOutput{ctx: ctx, dst: dst}
	defer func() {
		if builder != nil {
			builder.Release()
		}
	}()
	count := 0
	left := parquetInput
	var layout parquetLayout
	pending := 0
	flush := func() error {
		rec := builder.NewRecordBatch()
		defer rec.Release()
		pending = 0
		return errors.Join(writer.Write(rec), sink.err)
	}
	check := func(b *pb.Batch) error {
		size := b.SizeVT()
		if size > left {
			return errors.New("result exceeds bounded Parquet export profile")
		}
		if layout.schema == nil {
			var err error
			layout, err = parquetSchema(b.Schema.Columns)
			if err != nil {
				return err
			}
		}
		if len(b.Rows) > layout.rows-count {
			return errors.New("result exceeds bounded Parquet export profile")
		}
		left -= size
		return nil
	}
	err := source(check, func(b *pb.Batch) error {
		if builder == nil {
			var err error
			writer, err = flatparquet.NewWriter(layout.schema, &sink)
			if err != nil {
				return err
			}
			if sink.err != nil {
				return sink.err
			}
			builder = array.NewRecordBuilder(memory.DefaultAllocator, layout.schema)
		}
		rows := b.Rows
		count += len(rows)
		for len(rows) != 0 {
			n := min(len(rows), parquetGroupRows-pending)
			if err := appendParquetRows(ctx, builder, rows[:n]); err != nil {
				return err
			}
			rows, pending = rows[n:], pending+n
			if pending == parquetGroupRows {
				if err := flush(); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if writer != nil {
		if err == nil && ctx.Err() == nil && (pending != 0 || count == 0) {
			err = flush()
		}
		if err != nil {
			sink.dst = io.Discard // Close the encoder without appending a valid footer to an incomplete export.
		}
		err = errors.Join(err, writer.Close(), sink.err)
	}
	return errors.Join(err, ctx.Err())
}

// parquetLayout couples a validated Arrow schema with the row limit its fixed binary slots can accommodate.
type parquetLayout struct {
	schema *arrow.Schema
	rows   int
}

// parquetSchema binds the flat result columns and charges every fixed binary slot, even in a nullable column.
func parquetSchema(cols []*pb.ResultColumn) (parquetLayout, error) {
	if len(cols) == 0 || len(cols) > parquetColumns {
		return parquetLayout{}, errors.New("Parquet export requires 1 to 64 columns")
	}
	fields := make([]arrow.Field, len(cols))
	seen := make(map[string]bool, len(cols))
	fixedPerRow := 0
	for i, c := range cols {
		if seen[c.Label] || c.Label == "" {
			return parquetLayout{}, errors.New("Parquet requires distinct nonempty result labels; use query aliases")
		}
		seen[c.Label] = true
		f := arrow.Field{Name: c.Label, Nullable: true}
		if width := c.Type.GetFixedBytes(); width != 0 {
			if width > parquetFixedWidth {
				return parquetLayout{}, errors.New("fixed binary exceeds bounded Parquet export profile")
			}
			fixedPerRow += int(width)
			f.Type = &arrow.FixedSizeBinaryType{ByteWidth: int(width)}
			fields[i] = f
			continue
		}
		if d := c.Type.GetDecimal(); d != nil {
			f.Type = &arrow.Decimal128Type{Precision: int32(d.Precision), Scale: int32(d.Scale)}
			fields[i] = f
			continue
		}
		switch c.Type.GetPrimitive() {
		case pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN:
			f.Type = arrow.FixedWidthTypes.Boolean
		case pb.PrimitiveType_PRIMITIVE_TYPE_INT32:
			f.Type = arrow.PrimitiveTypes.Int32
		case pb.PrimitiveType_PRIMITIVE_TYPE_INT64:
			f.Type = arrow.PrimitiveTypes.Int64
		case pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT32:
			f.Type = arrow.PrimitiveTypes.Float32
		case pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64:
			f.Type = arrow.PrimitiveTypes.Float64
		case pb.PrimitiveType_PRIMITIVE_TYPE_STRING:
			f.Type = arrow.BinaryTypes.String
		case pb.PrimitiveType_PRIMITIVE_TYPE_BINARY:
			f.Type = arrow.BinaryTypes.Binary
		case pb.PrimitiveType_PRIMITIVE_TYPE_UUID:
			f.Type = extensions.NewUUIDType()
		case pb.PrimitiveType_PRIMITIVE_TYPE_DATE:
			f.Type = arrow.FixedWidthTypes.Date32
		case pb.PrimitiveType_PRIMITIVE_TYPE_TIME:
			f.Type = arrow.FixedWidthTypes.Time64us
		case pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP:
			f.Type = &arrow.TimestampType{Unit: arrow.Microsecond}
		case pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ:
			f.Type = arrow.FixedWidthTypes.Timestamp_us
		default:
			return parquetLayout{}, errors.New("unsupported Parquet result type")
		}
		fields[i] = f
	}
	rows := parquetRows
	if fixedPerRow != 0 {
		rows = min(rows, parquetInput/fixedPerRow)
	}
	return parquetLayout{schema: arrow.NewSchema(fields, nil), rows: rows}, nil
}

// appendParquetRows copies admitted rows into their matching Arrow builders without retaining the source messages.
// The caller discards the entire record on error, including any partially appended row.
func appendParquetRows(ctx context.Context, builder *array.RecordBuilder, rows []*pb.Row) error {
	for _, row := range rows {
		if err := ctx.Err(); err != nil {
			return err
		}
		for i, value := range row.Values {
			col := builder.Field(i)
			if value.GetNull() != nil {
				col.AppendNull()
				continue
			}
			switch dst := col.(type) {
			case *array.BooleanBuilder:
				dst.Append(value.GetBoolean())
			case *array.Int32Builder:
				dst.Append(int32(value.GetInteger()))
			case *array.Int64Builder:
				dst.Append(value.GetInteger())
			case *array.Float32Builder:
				dst.Append(math.Float32frombits(value.GetFloat32Bits()))
			case *array.Float64Builder:
				dst.Append(math.Float64frombits(value.GetFloat64Bits()))
			case *array.StringBuilder:
				dst.Append(value.GetText())
			case *array.BinaryBuilder:
				dst.Append(value.GetBinary())
			case *array.FixedSizeBinaryBuilder:
				dst.Append(value.GetBinary())
			case *extensions.UUIDBuilder:
				dst.AppendBytes([16]byte(value.GetUuid()))
			case *array.Date32Builder:
				dst.Append(arrow.Date32(value.GetTemporal()))
			case *array.Time64Builder:
				dst.Append(arrow.Time64(value.GetTemporal()))
			case *array.TimestampBuilder:
				dst.Append(arrow.Timestamp(value.GetTemporal()))
			case *array.Decimal128Builder:
				n, ok := flatparquet.Coefficient(value.GetDecimal())
				if !ok {
					return errors.New("unrepresentable Parquet decimal")
				}
				dst.Append(n)
			default:
				return errors.New("unexpected Parquet result builder")
			}
		}
	}
	return nil
}
