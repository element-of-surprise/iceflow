package index

import (
	"encoding/binary"

	"github.com/element-of-surprise/iceflow/internal/decimaltext"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/fieldid"
	"github.com/element-of-surprise/iceflow/service/internal/required"
	"github.com/element-of-surprise/iceflow/service/model"
)

// keyCodecVersion identifies the key encoding in a manifest, descriptor and the first byte of every encoded tuple.
const keyCodecVersion = 1

// decimalTag is outside the private codec's primitive tag range.
const decimalTag = 0x80

// fixedBytesTag distinguishes a declared fixed-width binary type from variable binary.
const fixedBytesTag = 0x81

// keyBaseSize validates a binding to user columns and counts all type tags, fixed-width values and length prefixes.
func keyBaseSize(ctx context.Context, schema *storage.KeySchema, limit int) (int, error) {
	bad := func(msg string) error { return errors.ErrInvalidArgument(ctx, errors.New(msg)) }
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if schema == nil || schema.SemanticsVersion != 1 || schema.Collation != storage.KeyCollation_KEY_COLLATION_BINARY ||
		len(schema.Fields) == 0 || len(schema.ProtoReflect().GetUnknown()) != 0 ||
		(schema.NullPolicy != storage.KeyNullPolicy_KEY_NULL_POLICY_OMIT && schema.NullPolicy != storage.KeyNullPolicy_KEY_NULL_POLICY_REJECT) {
		return 0, bad("invalid fixed key binding")
	}
	if limit < 1 {
		return 0, bad("fixed key requires a positive byte limit")
	}
	seen := map[int32]bool{}
	size := 1
	for _, field := range schema.Fields {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		if !fieldid.User(field.GetFieldId()) || seen[field.FieldId] || len(field.ProtoReflect().GetUnknown()) != 0 ||
			field.Type == nil || required.Missing(field.Type.Kind) || len(field.Type.ProtoReflect().GetUnknown()) != 0 {
			return 0, bad("invalid or duplicate fixed key field")
		}
		kind := field.GetType().GetPrimitive()
		width := 0
		switch kind {
		case pb.PrimitiveType_PRIMITIVE_TYPE_UNSPECIFIED:
			if n, fixed := field.Type.Kind.(*pb.DataType_FixedBytes); fixed {
				if n.FixedBytes == 0 {
					return 0, bad("zero-width fixed binary key")
				}
				if uint64(n.FixedBytes)+5 > uint64(limit-size) {
					return 0, keyTooLarge(ctx)
				}
				width = 4 + int(n.FixedBytes)
				break
			}
			d := field.Type.GetDecimal()
			if d == nil {
				return 0, errors.E(ctx, errors.CatRequest, errors.TypeUnsupportedOperation,
					errors.Join(errors.New("unsupported nonprimitive fixed key type"), errors.ErrPermanent))
			}
			if d.Precision < 1 || d.Precision > 38 || d.Scale > d.Precision || len(d.ProtoReflect().GetUnknown()) != 0 {
				return 0, bad("invalid fixed decimal declaration")
			}
			width = 18 // precision, scale, signed 128-bit unscaled integer
		case pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN:
			width = 1
		case pb.PrimitiveType_PRIMITIVE_TYPE_INT32, pb.PrimitiveType_PRIMITIVE_TYPE_DATE:
			width = 4
		case pb.PrimitiveType_PRIMITIVE_TYPE_INT64, pb.PrimitiveType_PRIMITIVE_TYPE_TIME,
			pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP, pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ:
			width = 8
		case pb.PrimitiveType_PRIMITIVE_TYPE_UUID:
			width = 16
		case pb.PrimitiveType_PRIMITIVE_TYPE_STRING, pb.PrimitiveType_PRIMITIVE_TYPE_BINARY:
			width = 8
		default:
			return 0, errors.E(ctx, errors.CatRequest, errors.TypeUnsupportedOperation,
				errors.Join(errors.New("unsupported fixed index key type"), errors.ErrPermanent))
		}
		if width+1 > limit-size {
			return 0, keyTooLarge(ctx)
		}
		size += width + 1
		seen[field.FieldId] = true
	}
	return size, nil
}

// keyTooLarge reports that this binding or row cannot fit the caller's key-byte ceiling.
func keyTooLarge(ctx context.Context) error {
	return errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.Join(errors.New("index key exceeds byte limit"), errors.ErrPermanent))
}

// measureKey validates borrowed cells and returns the exact encoded size, or zero for an omitted tuple.
// Even after an allowed NULL, all other components must still pass [model.ValidateLiteral], including its UTF-8
// check for text, and fit the bound.
func measureKey(ctx context.Context, schema *storage.KeySchema, cells []*pb.Scalar, size, limit int) (int, error) {
	bad := func(msg string) error { return errors.ErrInvalidArgument(ctx, errors.New(msg)) }
	if len(cells) != len(schema.Fields) {
		return 0, bad("fixed key tuple width differs from binding")
	}
	omit := false
	for i, field := range schema.Fields {
		cell := cells[i]
		if cell == nil || cell.Type == nil || required.Missing(cell.Type.Kind) || !field.Type.EqualVT(cell.Type) {
			return 0, bad("fixed key cell differs from target type")
		}
		var n int
		switch v := cell.Value.(type) {
		case *pb.Scalar_Text:
			if v == nil {
				return 0, bad("missing text key value")
			}
			n = len(v.Text)
		case *pb.Scalar_Binary:
			if v == nil {
				return 0, bad("missing binary key value")
			}
			if field.Type.GetFixedBytes() == 0 {
				n = len(v.Binary)
			}
		}
		if n > limit-size {
			return 0, keyTooLarge(ctx)
		}
		size += n
		if err := model.ValidateLiteral(ctx, cell); err != nil {
			return 0, err
		}
		if _, null := cell.Value.(*pb.Scalar_Null); null {
			if err := checkKeyNull(ctx, schema, field, cell); err != nil {
				return 0, err
			}
			omit = true
		}
	}
	if omit {
		return 0, nil
	}
	return size, nil
}

// checkKeyNull applies the index binding's NULL rules to a cell whose selected arm is NULL.
func checkKeyNull(ctx context.Context, schema *storage.KeySchema, field *storage.KeyField, cell *pb.Scalar) error {
	if cell.GetNull() == nil || field.Required || schema.NullPolicy == storage.KeyNullPolicy_KEY_NULL_POLICY_REJECT {
		return errors.ErrInvalidArgument(ctx, errors.New("NULL not permitted for this fixed key"))
	}
	return nil
}

// encodeInto overwrites dst only after measuring the tuple. A present key may alias dst; callers that retain it
// must copy it before reusing the buffer. A larger allocation is sized to the measured key, not the configured limit.
func encodeInto(ctx context.Context, schema *storage.KeySchema, cells []*pb.Scalar, size, limit int, dst []byte) ([]byte, bool, error) {
	size, err := measureKey(ctx, schema, cells, size, limit)
	if err != nil || size == 0 {
		return nil, false, err
	}
	return encodeMeasured(ctx, cells, size, dst)
}

// encodeMeasured writes a validated, non-NULL tuple of exactly size bytes, reusing dst when it fits.
// Decimal coefficients use two big-endian words regardless of precision or sign.
func encodeMeasured(ctx context.Context, cells []*pb.Scalar, size int, dst []byte) ([]byte, bool, error) {
	if cap(dst) < size {
		dst = make([]byte, size)
	}
	out := dst[:1]
	out[0] = keyCodecVersion
	for _, cell := range cells {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		kind := cell.Type.GetPrimitive()
		if width := cell.Type.GetFixedBytes(); width != 0 {
			out = append(out, fixedBytesTag)
			out = binary.BigEndian.AppendUint32(out, width)
			out = append(out, cell.GetBinary()...)
			continue
		}
		if d := cell.Type.GetDecimal(); d != nil {
			hi, lo, ok := decimaltext.Words(cell.GetDecimal())
			if !ok {
				return nil, false, errors.ErrInvalidArgument(ctx, errors.New("invalid unscaled decimal"))
			}
			out = append(out, decimalTag, byte(d.Precision), byte(d.Scale))
			out = binary.BigEndian.AppendUint64(out, hi)
			out = binary.BigEndian.AppendUint64(out, lo)
			continue
		}
		out = append(out, byte(kind))
		switch kind {
		case pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN:
			v := byte(0)
			if cell.GetBoolean() {
				v = 1
			}
			out = append(out, v)
		case pb.PrimitiveType_PRIMITIVE_TYPE_INT32:
			out = binary.BigEndian.AppendUint32(out, uint32(cell.GetInteger()))
		case pb.PrimitiveType_PRIMITIVE_TYPE_INT64:
			out = binary.BigEndian.AppendUint64(out, uint64(cell.GetInteger()))
		case pb.PrimitiveType_PRIMITIVE_TYPE_DATE:
			out = binary.BigEndian.AppendUint32(out, uint32(cell.GetTemporal()))
		case pb.PrimitiveType_PRIMITIVE_TYPE_TIME, pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP, pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ:
			out = binary.BigEndian.AppendUint64(out, uint64(cell.GetTemporal()))
		case pb.PrimitiveType_PRIMITIVE_TYPE_UUID:
			out = append(out, cell.GetUuid()...)
		case pb.PrimitiveType_PRIMITIVE_TYPE_STRING:
			s := cell.GetText()
			out = binary.BigEndian.AppendUint64(out, uint64(len(s)))
			out = append(out, s...)
		case pb.PrimitiveType_PRIMITIVE_TYPE_BINARY:
			b := cell.GetBinary()
			out = binary.BigEndian.AppendUint64(out, uint64(len(b)))
			out = append(out, b...)
		}
	}
	return out, true, nil
}
