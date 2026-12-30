package compile

import (
	"encoding/hex"
	"math"
	"uuid"

	"github.com/element-of-surprise/iceflow/internal/civildate"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/gostdlib/db/sqldb"
)

// unsupported reports a feature outside the current compiler without exposing caller values in error text.
func unsupported(ctx context.Context, message string) error {
	return errors.E(ctx, errors.CatRequest, errors.TypeUnsupportedOperation, errors.Join(errors.New(message), errors.ErrPermanent))
}

// rowLiteral binds a frozen input cell or a literal admitted by the expression's field profile. Fixed binary uses
// a BLOB parameter expression. Decimal uses a signed HUGEINT coefficient under its separately retained scale.
// Neither representation admits arbitrary query expressions.
func rowLiteral(ctx context.Context, b *sqldb.Builder, v *pb.Scalar) error {
	if v.Type.GetDecimal() != nil {
		var coefficient any
		if v.GetNull() == nil {
			coefficient = v.GetDecimal()
		}
		b.Add("CAST(").Value(coefficient).Add(" AS HUGEINT)")
		return nil
	}
	if v.Type.GetFixedBytes() != 0 {
		bindBlob(b, v)
		return nil
	}
	return literal(ctx, b, v)
}

// bindBlob binds owned hex text or a typed NULL without putting mutable bytes into statement arguments.
func bindBlob(b *sqldb.Builder, v *pb.Scalar) {
	var arg any
	if v.GetNull() == nil {
		arg = hex.EncodeToString(v.GetBinary())
	}
	b.Add("from_hex(CAST(").Value(arg).Add(" AS VARCHAR))")
}

// literal binds an already frozen scalar. The cast fixes the engine type even for a bound nil; only static SQL
// tokens select a type, never a caller's text, type label or serialized value. DATE arithmetic binds epoch days
// in the civil years 0001 through 9999, never native infinite dates. TIME binds exact microseconds since midnight.
// TIMESTAMP and TIMESTAMPTZ bind integer microseconds without passing through a floating-point epoch or session zone.
// UUID binds canonical text for a native UUID cast without borrowing mutable bytes.
func literal(ctx context.Context, b *sqldb.Builder, v *pb.Scalar) error {
	value := func(arg any) *sqldb.Builder {
		if v.GetNull() != nil {
			arg = nil
		}
		return b.Add("CAST(").Value(arg)
	}
	switch v.Type.GetPrimitive() {
	case pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN:
		value(v.GetBoolean()).Add(" AS BOOLEAN)")
	case pb.PrimitiveType_PRIMITIVE_TYPE_INT32:
		value(int32(v.GetInteger())).Add(" AS INTEGER)")
	case pb.PrimitiveType_PRIMITIVE_TYPE_DATE:
		days := v.GetTemporal()
		if !civildate.Valid(days) {
			return unsupported(ctx, "DATE outside supported civil year range")
		}
		b.Add("(DATE '1970-01-01' + ")
		value(int32(days)).Add(" AS INTEGER))")
	case pb.PrimitiveType_PRIMITIVE_TYPE_TIME:
		b.Add("(TIME '00:00:00' + to_microseconds(")
		value(v.GetTemporal()).Add(" AS BIGINT)))")
	case pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP, pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ:
		if !civildate.ValidMicros(v.GetTemporal()) {
			return unsupported(ctx, "timestamp outside supported civil year range")
		}
		if v.Type.GetPrimitive() == pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP {
			b.Add("make_timestamp(")
		} else {
			b.Add("make_timestamptz(")
		}
		value(v.GetTemporal()).Add(" AS BIGINT))")
	case pb.PrimitiveType_PRIMITIVE_TYPE_INT64:
		value(v.GetInteger()).Add(" AS BIGINT)")
	case pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT32:
		f := math.Float32frombits(v.GetFloat32Bits())
		if math.IsNaN(float64(f)) || math.IsInf(float64(f), 0) {
			return unsupported(ctx, "nonfinite float literals are not supported")
		}
		value(f).Add(" AS FLOAT)")
	case pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64:
		f := math.Float64frombits(v.GetFloat64Bits())
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return unsupported(ctx, "nonfinite float literals are not supported")
		}
		value(f).Add(" AS DOUBLE)")
	case pb.PrimitiveType_PRIMITIVE_TYPE_STRING:
		value(v.GetText()).Add(" AS VARCHAR)")
	case pb.PrimitiveType_PRIMITIVE_TYPE_UUID:
		var id uuid.UUID
		if v.GetNull() == nil {
			id = uuid.UUID(v.GetUuid())
		}
		value(id.String()).Add(" AS UUID)")
	case pb.PrimitiveType_PRIMITIVE_TYPE_BINARY:
		bindBlob(b, v)
	default:
		return unsupported(ctx, "unsupported literal type")
	}
	return nil
}
