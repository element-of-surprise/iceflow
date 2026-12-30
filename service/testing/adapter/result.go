package adapter

import (
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"time"
	"uuid"

	"github.com/element-of-surprise/iceflow/internal/civildate"
	"github.com/element-of-surprise/iceflow/internal/decimaltext"
	"github.com/element-of-surprise/iceflow/internal/readreceipt"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/isset"
	"github.com/gostdlib/base/values/sizes"
)

// Column is a protocol v2 result column. Duplicate names are significant and retain their positions.
type Column struct {
	// Name is the label returned by Iceflow, not an expected label from the harness.
	Name string `json:"name"`
	// Type uses the same logical spelling as the conformance PostgreSQL observer.
	Type string `json:"type"`
}

// Result is the observation of a single query operation, without sorting or any expected values.
type Result struct {
	// Operation is zero for the only supported single-read action.
	Operation int `json:"operation"`
	// Columns contains the ordered schema even for an empty batch.
	Columns []Column `json:"columns"`
	// Rows preserves multiplicity, server order and SQL NULL separately from empty text.
	Rows [][]isset.String `json:"rows"`
}

// columnType maps a validated result or table field to its PostgreSQL protocol type, retaining decimal parameters.
func columnType(t *pb.DataType) (string, error) {
	if d := t.GetDecimal(); d != nil {
		return fmt.Sprintf("numeric(%d,%d)", d.Precision, d.Scale), nil
	}
	return observationType(t.GetPrimitive())
}

// observationType maps supported primitive types to the PostgreSQL observer's protocol names.
func observationType(p pb.PrimitiveType) (string, error) {
	switch p {
	case pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN:
		return "bool", nil
	case pb.PrimitiveType_PRIMITIVE_TYPE_INT32:
		return "int32", nil
	case pb.PrimitiveType_PRIMITIVE_TYPE_INT64:
		return "int64", nil
	case pb.PrimitiveType_PRIMITIVE_TYPE_STRING:
		return "string", nil
	case pb.PrimitiveType_PRIMITIVE_TYPE_BINARY:
		return "binary", nil
	case pb.PrimitiveType_PRIMITIVE_TYPE_DATE:
		return "date", nil
	case pb.PrimitiveType_PRIMITIVE_TYPE_TIME:
		return "time", nil
	case pb.PrimitiveType_PRIMITIVE_TYPE_UUID:
		return "uuid", nil
	case pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP:
		return "timestamp", nil
	case pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ:
		return "timestamptz", nil
	default:
		return "", fmt.Errorf("unsupported read observation type")
	}
}

// ObserveRead extracts exactly one retained, completed read batch in the protocol's PostgreSQL text conventions.
// Decimals retain their exact coefficient and declared scale. Dates and timestamps use civil years 0001 through 9999.
// Binary cells use fixed-size scratch. Times and timestamps omit trailing fractional zeros; only TIMESTAMPTZ
// includes the oracle's +00 suffix. Unsupported types are refused even for empty batches,
// and a failure never returns partial schema or rows.
// The caller must keep reply unchanged until this call returns. ObserveRead validates the batch in place and
// retains no mutable part of it; the returned observation survives later reuse of the reply.
// The receipt must identify a canonical transaction, a nonzero attempt and the snapshot used for schema binding.
// Unknown fields on the response, result or completion marker preclude an observation under this protocol version.
// These shape checks do not confirm the caller's key; that requires a separate outcome lookup. A concurrent
// catalog advance does not trigger a retry or rebind. A pending, expired or result-free receipt is not an empty query.
func ObserveRead(ctx context.Context, expected model.SnapshotID, reply *pb.ExecuteTransactionResponse) (Result, error) {
	var zero Result
	id, err := readreceipt.Snapshot(ctx, reply)
	if err != nil {
		return zero, err
	}
	if id != expected {
		return zero, fmt.Errorf("completed read snapshot differs from the schema binding")
	}
	b := reply.Result.Results[0]
	if err := model.ValidateBatch(ctx, b); err != nil {
		return zero, err
	}
	out := Result{Columns: make([]Column, 0, len(b.Schema.Columns)), Rows: make([][]isset.String, 0, len(b.Rows))}
	for _, field := range b.Schema.Columns {
		kind, err := columnType(field.Type)
		if err != nil {
			return zero, err
		}
		out.Columns = append(out.Columns, Column{Name: field.Label, Type: kind})
	}
	for _, row := range b.Rows {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		values := make([]isset.String, len(row.Values))
		for i, cell := range row.Values {
			var text string
			switch v := cell.Value.(type) {
			case *pb.Scalar_Null:
				continue
			case *pb.Scalar_Text:
				text = v.Text
			case *pb.Scalar_Decimal:
				text = decimaltext.Format(v.Decimal, int(cell.Type.GetDecimal().Scale))
			case *pb.Scalar_Binary:
				text = formatBytea(v.Binary)
			case *pb.Scalar_Integer:
				text = strconv.FormatInt(v.Integer, 10)
			case *pb.Scalar_Uuid:
				text = uuid.UUID(v.Uuid).String()
			case *pb.Scalar_Temporal:
				if kind := cell.Type.GetPrimitive(); kind == pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP || kind == pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ {
					if !civildate.ValidMicros(v.Temporal) {
						return zero, fmt.Errorf("timestamp outside supported civil year range")
					}
					text = time.UnixMicro(v.Temporal).UTC().Format("2006-01-02 15:04:05.999999")
					if kind == pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ {
						text += "+00"
					}
					break
				}
				if cell.Type.GetPrimitive() == pb.PrimitiveType_PRIMITIVE_TYPE_TIME {
					text = time.UnixMicro(v.Temporal).UTC().Format("15:04:05.999999")
					break
				}
				date, ok := civildate.Format(v.Temporal)
				if !ok {
					return zero, fmt.Errorf("date outside supported civil year range")
				}
				text = date
			case *pb.Scalar_Boolean:
				text = "f"
				if v.Boolean {
					text = "t"
				}
			default:
				return zero, fmt.Errorf("unsupported read observation value")
			}
			values[i] = values[i].Set(text)
		}
		out.Rows = append(out.Rows, values)
	}
	return out, nil
}

// formatBytea returns independent PostgreSQL bytea text for a cell within the validated batch's payload bound.
func formatBytea(raw []byte) string {
	if len(raw) == 0 {
		return `\x`
	}
	var out strings.Builder
	out.Grow(2 + hex.EncodedLen(len(raw)))
	out.WriteString(`\x`)
	var scratch [2 * sizes.KiB]byte
	for len(raw) != 0 {
		n := min(len(raw), len(scratch)/2)
		written := hex.Encode(scratch[:], raw[:n])
		out.Write(scratch[:written])
		raw = raw[n:]
	}
	return out.String()
}
