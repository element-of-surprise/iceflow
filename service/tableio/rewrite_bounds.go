package tableio

import (
	"bytes"
	"cmp"
	"math"
	"math/big"
	"strings"
	"time"
	"unicode/utf8"

	ice "github.com/apache/iceberg-go"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// rewriteRange binds inclusive manifest bounds to one column of the selected flat batch.
type rewriteRange struct {
	column  int
	outside func(*pb.Scalar) bool
}

// rewriteRanges binds an addition's optional scalar bounds by stable field ID. Missing bounds are
// not inferred from Parquet statistics or the opposite endpoint. Date and microsecond types keep their own units.
func rewriteRanges(ctx context.Context, df ice.DataFile, schema *pb.Schema, order []int) ([]rewriteRange, error) {
	if df == nil {
		return nil, nil
	}
	lows, highs := df.LowerBoundValues(), df.UpperBoundValues()
	if len(lows)+len(highs) == 0 {
		return nil, nil
	}
	var ranges []rewriteRange
	matched := 0
	for i, field := range schema.Fields {
		low, l := lows[int(field.Id)]
		high, h := highs[int(field.Id)]
		if !l && !h {
			continue
		}
		if order[i] < 0 {
			return nil, manifestCorrupt(ctx, errors.New("rewrite bound names a missing physical column"))
		}
		r, err := bindRewriteRange(ctx, field.Type, low, high, l, h)
		if err != nil {
			return nil, err
		}
		r.column = i
		if l {
			matched++
		}
		if h {
			matched++
		}
		ranges = append(ranges, r)
	}
	if matched != len(lows)+len(highs) {
		return nil, flatRefusal(ctx, "rewrite bound names a field outside the selected schema")
	}
	return ranges, nil
}

// bindRewriteRange decodes each declared endpoint without treating an empty byte sequence as an absent endpoint.
func bindRewriteRange(ctx context.Context, field *pb.DataType, low, high []byte, l, h bool) (rewriteRange, error) {
	if d := field.GetDecimal(); d != nil {
		lo, err := decimalEndpoint(ctx, low, l, d.Precision)
		if err != nil {
			return rewriteRange{}, err
		}
		hi, err := decimalEndpoint(ctx, high, h, d.Precision)
		if err != nil {
			return rewriteRange{}, err
		}
		return scalarInterval(ctx, (*pb.Scalar).GetDecimal, compareCoefficients, lo, hi, l, h)
	}
	if width := int64(field.GetFixedBytes()); width > 0 {
		if int64(len(low)) > width || int64(len(high)) > width {
			return rewriteRange{}, manifestCorrupt(ctx, errors.New("rewrite fixed bound exceeds declared width"))
		}
		if l && int64(len(low)) < width || h && int64(len(high)) < width {
			return rewriteRange{}, flatRefusal(ctx, "truncated fixed rewrite bounds are unsupported")
		}
		return scalarInterval(ctx, (*pb.Scalar).GetBinary, bytes.Compare, low, high, l, h)
	}
	kind := field.GetPrimitive()
	var typ ice.Type
	value := (*pb.Scalar).GetTemporal
	switch kind {
	case pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT32, pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64:
		return floatInterval(ctx, kind, low, high, l, h)
	case pb.PrimitiveType_PRIMITIVE_TYPE_BINARY:
		return scalarInterval(ctx, (*pb.Scalar).GetBinary, bytes.Compare, low, high, l, h)
	case pb.PrimitiveType_PRIMITIVE_TYPE_UUID:
		if l && len(low) != 16 || h && len(high) != 16 {
			return rewriteRange{}, manifestCorrupt(ctx, errors.New("rewrite UUID bound must occupy 16 bytes"))
		}
		return scalarInterval(ctx, (*pb.Scalar).GetUuid, bytes.Compare, low, high, l, h)
	case pb.PrimitiveType_PRIMITIVE_TYPE_STRING:
		if !utf8.Valid(low) || !utf8.Valid(high) {
			return rewriteRange{}, manifestCorrupt(ctx, errors.New("invalid UTF-8 rewrite string bound"))
		}
		return scalarInterval(ctx, (*pb.Scalar).GetText, cmp.Compare[string], string(low), string(high), l, h)
	case pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN:
		typ = ice.PrimitiveTypes.Bool
		value = func(s *pb.Scalar) int64 { return booleanRank(s.GetBoolean()) }
	case pb.PrimitiveType_PRIMITIVE_TYPE_INT32:
		typ, value = ice.PrimitiveTypes.Int32, (*pb.Scalar).GetInteger
	case pb.PrimitiveType_PRIMITIVE_TYPE_INT64:
		typ, value = ice.PrimitiveTypes.Int64, (*pb.Scalar).GetInteger
	case pb.PrimitiveType_PRIMITIVE_TYPE_DATE:
		typ = ice.PrimitiveTypes.Date
	case pb.PrimitiveType_PRIMITIVE_TYPE_TIME:
		typ = ice.PrimitiveTypes.Time
	case pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP:
		typ = ice.PrimitiveTypes.Timestamp
	case pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ:
		typ = ice.PrimitiveTypes.TimestampTz
	default:
		return rewriteRange{}, flatRefusal(ctx, "unsupported rewrite bound type")
	}
	var lower, upper int64
	var err error
	if l {
		lower, err = rewriteEndpoint(ctx, typ, low)
		if err != nil {
			return rewriteRange{}, err
		}
	}
	if h {
		upper, err = rewriteEndpoint(ctx, typ, high)
		if err != nil {
			return rewriteRange{}, err
		}
	}
	return scalarInterval(ctx, value, cmp.Compare[int64], lower, upper, l, h)
}

// decimalEndpoint decodes a bounded signed big-endian coefficient without rounding, rescaling or narrowing it.
func decimalEndpoint(ctx context.Context, raw []byte, present bool, precision uint32) (string, error) {
	if !present {
		return "", nil
	}
	if len(raw) == 0 || len(raw) > 16 {
		return "", manifestCorrupt(ctx, errors.New("rewrite decimal endpoint must occupy one to sixteen bytes"))
	}
	n := new(big.Int).SetBytes(raw)
	if raw[0]&0x80 != 0 {
		n.Sub(n, new(big.Int).Lsh(big.NewInt(1), uint(8*len(raw))))
	}
	text := n.String()
	if len(strings.TrimPrefix(text, "-")) > int(precision) {
		return "", manifestCorrupt(ctx, errors.New("rewrite decimal bound exceeds declared precision"))
	}
	return text, nil
}

// compareCoefficients compares canonical unscaled integers emitted by the Parquet reader and decimalEndpoint.
// Both use big.Int.String: there are no leading zeros, negative zero or empty values.
func compareCoefficients(a, b string) int {
	negA, negB := a[0] == '-', b[0] == '-'
	if negA != negB {
		if negA {
			return -1
		}
		return 1
	}
	if negA {
		a, b = b, a
	}
	if n := cmp.Compare(len(a), len(b)); n != 0 {
		return n
	}
	return strings.Compare(a, b)
}

// floatInterval checks non-NaN values in Iceberg order. Float32 values widen exactly, including their zero sign.
// The pinned decoder also widens four-byte bounds retained on a column promoted to double.
func floatInterval(ctx context.Context, kind pb.PrimitiveType, low, high []byte, l, h bool) (rewriteRange, error) {
	var typ ice.Type = ice.PrimitiveTypes.Float64
	value := func(s *pb.Scalar) float64 { return math.Float64frombits(s.GetFloat64Bits()) }
	if kind == pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT32 {
		typ = ice.PrimitiveTypes.Float32
		value = func(s *pb.Scalar) float64 { return float64(math.Float32frombits(s.GetFloat32Bits())) }
	}
	decode := func(raw []byte, present bool) (float64, error) {
		if !present {
			return 0, nil
		}
		v, err := ice.LiteralFromBytes(typ, raw)
		if err != nil {
			return 0, manifestCorrupt(ctx, err)
		}
		var n float64
		switch v := v.(type) {
		case ice.Float32Literal:
			n = float64(v)
		case ice.Float64Literal:
			n = float64(v)
		default:
			return 0, manifestCorrupt(ctx, errors.New("unexpected floating rewrite bound type"))
		}
		if math.IsNaN(n) {
			return 0, manifestCorrupt(ctx, errors.New("NaN rewrite bound"))
		}
		return n, nil
	}
	lo, err := decode(low, l)
	if err != nil {
		return rewriteRange{}, err
	}
	hi, err := decode(high, h)
	if err != nil {
		return rewriteRange{}, err
	}
	order := ice.Float64Literal(0).Comparator()
	return scalarInterval(ctx, value, func(v, endpoint float64) int {
		if math.IsNaN(v) {
			return 0 // NaN cells contribute to a separate count, not to either bound.
		}
		return order(v, endpoint)
	}, lo, hi, l, h)
}

// scalarInterval checks endpoint order once and compares each non-NULL cell only to the supplied endpoints.
func scalarInterval[T any](ctx context.Context, val func(*pb.Scalar) T, cmp func(T, T) int, lo, hi T, l, h bool) (rewriteRange, error) {
	if l && h && cmp(hi, lo) < 0 {
		return rewriteRange{}, manifestCorrupt(ctx, errors.New("rewrite upper bound below lower bound"))
	}
	return rewriteRange{outside: func(s *pb.Scalar) bool {
		v := val(s)
		return l && cmp(v, lo) < 0 || h && cmp(v, hi) > 0
	}}, nil
}

// booleanRank orders false before true for inclusive Iceberg bounds.
func booleanRank(value bool) int64 {
	if value {
		return 1
	}
	return 0
}

// rewriteEndpoint decodes a boolean, signed integer, epoch day or microsecond endpoint. Only long bounds can retain
// four-byte encodings after promotion; a time-of-day endpoint must fall within the day.
func rewriteEndpoint(ctx context.Context, typ ice.Type, raw []byte) (int64, error) {
	if typ == ice.PrimitiveTypes.Bool {
		if len(raw) != 1 {
			return 0, manifestCorrupt(ctx, errors.New("rewrite boolean bound must occupy one byte"))
		}
		if raw[0] > 1 {
			return 0, flatRefusal(ctx, "rewrite boolean bounds support only zero and one")
		}
		return int64(raw[0]), nil
	}
	v, err := ice.LiteralFromBytes(typ, raw)
	if err != nil {
		return 0, manifestCorrupt(ctx, err)
	}
	switch n := v.(type) {
	case ice.Int32Literal:
		return int64(n), nil
	case ice.Int64Literal:
		return int64(n), nil
	case ice.DateLiteral:
		return int64(n), nil
	case ice.TimeLiteral:
		if n < 0 || int64(n) >= (24*time.Hour).Microseconds() {
			return 0, manifestCorrupt(ctx, errors.New("rewrite time bound outside a microsecond day"))
		}
		return int64(n), nil
	case ice.TimestampLiteral:
		return int64(n), nil
	}
	return 0, flatRefusal(ctx, "unsupported rewrite endpoint type")
}

// check verifies each non-NULL value against the supplied endpoints without using either bound to skip rows.
func (r rewriteRange) check(ctx context.Context, b *pb.Batch) error {
	for _, row := range b.Rows {
		if err := ctx.Err(); err != nil {
			return err
		}
		cell := row.Values[r.column]
		if cell.GetNull() != nil {
			continue
		}
		if r.outside(cell) {
			return manifestCorrupt(ctx, errors.New("rewrite bound excludes a Parquet value"))
		}
	}
	return nil
}
