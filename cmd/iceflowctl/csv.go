package main

import (
	"bufio"
	"bytes"
	"encoding/csv"
	"encoding/hex"
	"io"
	"math"
	"strconv"
	"strings"
	"time"
	"uuid"

	"github.com/element-of-surprise/iceflow/internal/civildate"
	"github.com/element-of-surprise/iceflow/internal/decimaltext"
	"github.com/element-of-surprise/iceflow/internal/readreceipt"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// queryCSV renders one completed read with one flat batch. It preserves column positions, duplicate labels and
// rows, exact integers and decimals, civil dates, times and timestamps, finite floats at their declared width, booleans,
// UUID and binary values, and NULL versus empty text.
// On refusal no partial CSV escapes.
func queryCSV(ctx context.Context, reply *pb.ExecuteTransactionResponse) ([]byte, error) {
	b, err := exportBatch(ctx, reply)
	if err != nil {
		return nil, err
	}
	return batchCSV(ctx, b, true)
}

// exportBatch borrows a validated retained batch from a completed read naming a canonical transaction,
// a nonzero attempt and a snapshot. An unrecognized receipt never yields rows.
func exportBatch(ctx context.Context, reply *pb.ExecuteTransactionResponse) (*pb.Batch, error) {
	if _, err := readreceipt.Snapshot(ctx, reply); err != nil {
		return nil, err
	}
	b := reply.Result.Results[0]
	if err := model.ValidateBatch(ctx, b); err != nil {
		return nil, err
	}
	return b, nil
}

// batchCSV renders one validated flat batch, with a header only on the first page of an export.
// It buffers this page, not previous pages, so an encoding refusal returns none of this page's rows.
// Decimal text preserves the declared scale. Float text round-trips at its declared width; nonfinite values are refused.
// DATE uses YYYY-MM-DD for years 0001 through 9999. TIME uses HH:MM:SS.ffffff without a zone.
// Timestamps combine these with T; only TIMESTAMPTZ includes a trailing Z.
// UUIDs use lowercase hyphenated text. Fixed and variable binary use a \x prefix and hex pairs.
// Binary-only pages stream hex through bounded scratch. In mixed pages, each field keeps its own text until its
// record is written.
func batchCSV(ctx context.Context, b *pb.Batch, header bool) ([]byte, error) {
	var out bytes.Buffer
	if err := encodeCSV(ctx, &out, b, header); err != nil {
		return nil, err
	}
	return out.Bytes(), nil
}

// encodeCSV writes validated flat rows to a private destination. A late refusal can leave partial records or bytes;
// callers must discard the whole destination on error. Binary-only rows on every page bypass field-string construction; the
// header still uses ordinary CSV quoting. Each destination write checks ctx; none closes dst.
func encodeCSV(ctx context.Context, dst io.Writer, b *pb.Batch, header bool) error {
	columns := b.GetSchema().GetColumns()
	if len(columns) == 0 {
		return errors.New("cannot encode a zero-column result as CSV")
	}
	fields := make([]string, len(columns))
	binaryOnly := true
	for i, c := range columns {
		switch c.Type.GetPrimitive() {
		case pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN, pb.PrimitiveType_PRIMITIVE_TYPE_INT32,
			pb.PrimitiveType_PRIMITIVE_TYPE_INT64, pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT32,
			pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64, pb.PrimitiveType_PRIMITIVE_TYPE_DATE,
			pb.PrimitiveType_PRIMITIVE_TYPE_TIME, pb.PrimitiveType_PRIMITIVE_TYPE_UUID,
			pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP, pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ,
			pb.PrimitiveType_PRIMITIVE_TYPE_STRING, pb.PrimitiveType_PRIMITIVE_TYPE_BINARY:
		default:
			if c.Type.GetDecimal() == nil && c.Type.GetFixedBytes() == 0 {
				return errors.New("unsupported CSV result type")
			}
		}
		fields[i] = c.Label
		binaryOnly = binaryOnly && (c.Type.GetPrimitive() == pb.PrimitiveType_PRIMITIVE_TYPE_BINARY || c.Type.GetFixedBytes() != 0)
	}
	output := checkedOutput{ctx, dst}
	w := csv.NewWriter(output)
	write := func() error {
		if len(fields) == 1 && fields[0] == "" {
			// An unquoted blank line is not a CSV record. Preserve the one-column empty value.
			w.Flush()
			if err := w.Error(); err != nil {
				return err
			}
			_, err := output.Write([]byte("\"\"\n"))
			return err
		}
		return w.Write(fields)
	}
	if header {
		if err := write(); err != nil {
			return err
		}
	}
	if binaryOnly && len(b.Rows) != 0 {
		w.Flush()
		if err := w.Error(); err != nil {
			return err
		}
		return binaryCSVRows(output, b.Rows)
	}
	var binaryText []byte
	for _, row := range b.Rows {
		if err := ctx.Err(); err != nil {
			return err
		}
		for i, cell := range row.Values {
			switch v := cell.Value.(type) {
			case *pb.Scalar_Null:
				fields[i] = `\N`
			case *pb.Scalar_Boolean:
				fields[i] = strconv.FormatBool(v.Boolean)
			case *pb.Scalar_Integer:
				fields[i] = strconv.FormatInt(v.Integer, 10)
			case *pb.Scalar_Temporal:
				text, err := temporalCSV(cell.Type.GetPrimitive(), v.Temporal)
				if err != nil {
					return err
				}
				fields[i] = text
			case *pb.Scalar_Decimal:
				fields[i] = decimaltext.Format(v.Decimal, int(cell.Type.GetDecimal().Scale))
			case *pb.Scalar_Float32Bits, *pb.Scalar_Float64Bits:
				var f float64
				var width int
				if cell.Type.GetPrimitive() == pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT32 {
					f, width = float64(math.Float32frombits(cell.GetFloat32Bits())), 32
				} else {
					f, width = math.Float64frombits(cell.GetFloat64Bits()), 64
				}
				if math.IsNaN(f) || math.IsInf(f, 0) {
					return errors.New("nonfinite float cannot be exported as CSV")
				}
				fields[i] = strconv.FormatFloat(f, 'g', -1, width)
			case *pb.Scalar_Binary:
				binaryText = hex.AppendEncode(append(binaryText[:0], '\\', 'x'), v.Binary)
				fields[i] = string(binaryText)
			case *pb.Scalar_Uuid:
				fields[i] = uuid.UUID(v.Uuid).String()
			case *pb.Scalar_Text:
				fields[i] = v.Text
				if strings.HasPrefix(v.Text, `\`) {
					fields[i] = `\` + v.Text
				}
			default:
				return errors.New("unsupported scalar value for CSV")
			}
		}
		if err := write(); err != nil {
			return err
		}
	}
	w.Flush()
	return errors.Join(w.Error(), ctx.Err())
}

// binaryCSVRows writes validated binary and fixed-binary rows without materializing field strings. Neither
// hexadecimal digits nor the binary and NULL markers require CSV quoting. The caller owns header escaping.
func binaryCSVRows(output checkedOutput, rows []*pb.Row) error {
	buf := bufio.NewWriter(output)
	encoder := hex.NewEncoder(buf)
	for _, row := range rows {
		if err := output.ctx.Err(); err != nil {
			return err
		}
		for i, cell := range row.Values {
			if i != 0 {
				if err := buf.WriteByte(','); err != nil {
					return err
				}
			}
			switch v := cell.Value.(type) {
			case *pb.Scalar_Null:
				if _, err := buf.WriteString(`\N`); err != nil {
					return err
				}
			case *pb.Scalar_Binary:
				if _, err := buf.WriteString(`\x`); err != nil {
					return err
				}
				if _, err := encoder.Write(v.Binary); err != nil {
					return err
				}
			default:
				return errors.New("expected binary or NULL cell in binary CSV record")
			}
		}
		if err := buf.WriteByte('\n'); err != nil {
			return err
		}
	}
	return errors.Join(buf.Flush(), output.ctx.Err())
}

// temporalCSV formats validated wire dates, times and timestamps without using the local time zone or rounding.
// A timestamp without a zone uses UTC only for calendar arithmetic; it does not represent a UTC instant.
func temporalCSV(kind pb.PrimitiveType, value int64) (string, error) {
	switch kind {
	case pb.PrimitiveType_PRIMITIVE_TYPE_DATE:
		if text, ok := civildate.Format(value); ok {
			return text, nil
		}
		return "", errors.New("CSV DATE outside four-digit civil year range")
	case pb.PrimitiveType_PRIMITIVE_TYPE_TIME:
		return time.UnixMicro(value).UTC().Format("15:04:05.000000"), nil
	case pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP, pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ:
		if text, ok := civildate.FormatTimestamp(value, kind == pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ); ok {
			return text, nil
		}
		return "", errors.New("CSV timestamp outside four-digit civil year range")
	default:
		return "", errors.New("unsupported CSV temporal type")
	}
}
