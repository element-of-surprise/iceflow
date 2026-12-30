//go:build iceflow_local_seed

package tableio

import (
	"bytes"
	"encoding/csv"
	"encoding/hex"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/element-of-surprise/iceflow/internal/civildate"
	"github.com/element-of-surprise/iceflow/internal/decimaltext"
	"github.com/element-of-surprise/iceflow/internal/uuidtext"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/sizes"
)

// LocalSeedIPC converts a small operator-owned CSV to one Arrow IPC stream for offline fixture preparation only.
// Schema zero has 1–64 flat fields numbered from one in header order and at most 4 MiB encoded. Both schema
// bounds are checked before copying fields. No name or type is inferred. A literal \N
// cell denotes SQL NULL; double a leading backslash in string data. Binary cells require \x followed by hex pairs;
// \x alone is empty variable binary. Fixed binary requires exactly its declared number of bytes, at most
// 4 KiB per cell and 4 MiB across all fixed slots including NULLs. The header determines how many rows fit;
// cells of the first over-budget record are not converted. DATE requires YYYY-MM-DD in years 0001
// through 9999; TIME requires HH:MM:SS.ffffff.
// Timestamps combine these with T; TIMESTAMPTZ additionally requires Z.
// FLOAT32 and FLOAT64 accept decimal significands and optional decimal exponents, rounded at the declared width.
// Nonfinite values, overflow and nonzero significands that round to zero are refused.
// Decimal fields require canonical fixed-point text with exactly the declared scale, without exponents,
// a leading plus, redundant leading zeros or negative zero. Conversion never rounds.
// UUID requires lowercase hyphenated text and permits the all-zero value. Blank physical lines are ignored;
// LF and CRLF inside quoted fields retain their original bytes. A lone terminal CR is not a record terminator.
// No partial output is returned; this operation performs no filesystem access, registration or table publication.
func LocalSeedIPC(ctx context.Context, schema model.Schema, data []byte) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(data) > 256*sizes.KiB || !utf8.Valid(data) {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("expected bounded UTF-8 CSV and an initial flat schema"))
	}
	s, err := schema.MaterializedWire(ctx)
	if err != nil {
		return nil, err
	}
	if s.Id != 0 || len(s.Fields) == 0 {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("CSV requires a nonempty initial schema"))
	}
	// encoding/csv discards a trailing CR at EOF, which could change the last value (even into SQL NULL).
	if len(data) > 0 && data[len(data)-1] == '\r' {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("CSV ends with a bare carriage return"))
	}
	read := seedRecords(data, len(s.Fields))
	header, err := read()
	if err != nil {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("missing or malformed CSV header"))
	}
	wire := &pb.Batch{Schema: &pb.ResultSchema{}}
	fixedPerRow := 0
	for i, f := range s.Fields {
		if f.Id != int32(i+1) || f.Name != header[i] || f.Documentation != "" {
			return nil, errors.ErrInvalidArgument(ctx, errors.New("CSV header must match consecutive schema fields without documentation"))
		}
		switch f.Type.GetPrimitive() {
		case pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN, pb.PrimitiveType_PRIMITIVE_TYPE_INT32,
			pb.PrimitiveType_PRIMITIVE_TYPE_INT64, pb.PrimitiveType_PRIMITIVE_TYPE_DATE,
			pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT32, pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64,
			pb.PrimitiveType_PRIMITIVE_TYPE_TIME, pb.PrimitiveType_PRIMITIVE_TYPE_UUID,
			pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP, pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ,
			pb.PrimitiveType_PRIMITIVE_TYPE_STRING, pb.PrimitiveType_PRIMITIVE_TYPE_BINARY:
		default:
			if f.Type.GetDecimal() != nil {
				break
			}
			if width := f.Type.GetFixedBytes(); width == 0 {
				return nil, flatRefusal(ctx, "unsupported CSV field type")
			} else if width > flatFixedWidth {
				return nil, flatBound(ctx)
			} else {
				fixedPerRow += int(width)
			}
		}
		wire.Schema.Columns = append(wire.Schema.Columns, &pb.ResultColumn{Label: f.Name, Type: f.Type})
	}
	maxRows := 4096 / len(header)
	if fixedPerRow > 0 {
		maxRows = min(maxRows, flatLimit/fixedPerRow)
	}
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		record, err := read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, errors.ErrInvalidArgument(ctx, fmt.Errorf("malformed CSV at data record %d", len(wire.Rows)+1))
		}
		if len(wire.Rows) >= maxRows {
			return nil, flatBound(ctx)
		}
		row := &pb.Row{Values: make([]*pb.Scalar, len(record))}
		for i, text := range record {
			cell, ok := csvCell(s.Fields[i], text)
			if !ok {
				return nil, errors.ErrInvalidArgument(ctx, fmt.Errorf("invalid CSV value at data record %d, column %d", len(wire.Rows)+1, i+1))
			}
			row.Values[i] = cell
		}
		wire.Rows = append(wire.Rows, row)
	}
	batch, err := model.FreezeBatch(ctx, wire)
	if err != nil {
		return nil, err
	}
	args := parquetStage{schema: schema, batch: batch, schemaOrder: true, bytes: flatLimit}
	record, err := args.record(ctx)
	if err != nil {
		return nil, err
	}
	defer record.Release()
	var out bytes.Buffer
	w := ipc.NewWriter(&out, ipc.WithSchema(record.Schema()))
	if err := errors.Join(w.Write(record), w.Close()); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return out.Bytes(), nil
}

// seedRecords returns records whose field slice is borrowed until the next read. Field strings remain valid.
// It retains encoding/csv's syntax and restores CRLF only inside decoded multiline fields.
// The width preflight retains the raw fields containing embedded CRLF. After encoding/csv validates the record,
// only those fields are unquoted again, preserving their original line endings without a physical-line cursor.
func seedRecords(data []byte, width int) func() ([]string, error) {
	r := csv.NewReader(bytes.NewReader(data))
	r.FieldsPerRecord = width
	r.ReuseRecord = true
	return func() ([]string, error) {
		raw, tooWide := seedRecordShape(data[r.InputOffset():], width)
		if tooWide {
			return nil, csv.ErrFieldCount
		}
		fields, err := r.Read()
		if err != nil {
			return nil, err
		}
		for _, field := range raw {
			quoted := field.quoted
			fields[field.column] = strings.ReplaceAll(string(quoted[1:len(quoted)-1]), `""`, `"`)
		}
		return fields, nil
	}
}

// seedRawField borrows one field's quoted bytes until the CSV reader validates the record.
type seedRawField struct {
	column int
	quoted []byte
}

// seedRecordShape checks the width and locates fields containing quoted CRLF. Doubled quotes toggle twice;
// the caller must not use the spans if encoding/csv refuses the record.
func seedRecordShape(data []byte, width int) ([]seedRawField, bool) {
	for len(data) > 0 {
		if data[0] == '\n' {
			data = data[1:]
		} else if data[0] == '\r' && len(data) > 1 && data[1] == '\n' {
			data = data[2:]
		} else {
			break
		}
	}
	var raw []seedRawField
	start, column := 0, 0
	quoted, restore := false, false
	finish := func(end int) {
		if restore {
			raw = append(raw, seedRawField{column, bytes.TrimSuffix(data[start:end], []byte{'\r'})})
		}
	}
	for i, b := range data {
		switch b {
		case '"':
			quoted = !quoted
		case '\n':
			if !quoted {
				finish(i)
				return raw, false
			}
			if i != 0 && data[i-1] == '\r' {
				restore = true
			}
		case ',':
			if !quoted {
				if column+1 >= width {
					return nil, true
				}
				finish(i)
				column++
				start, restore = i+1, false
			}
		}
	}
	finish(len(data))
	return raw, false
}

// csvCell interprets an exact CSV field without echoing its contents in diagnostics or inferring a type.
func csvCell(f *pb.Field, text string) (*pb.Scalar, bool) {
	v := &pb.Scalar{Type: f.Type}
	if text == `\N` {
		v.Value = &pb.Scalar_Null{Null: &pb.Null{}}
		return v, !f.Required
	}
	if d := f.Type.GetDecimal(); d != nil {
		coefficient, ok := decimaltext.Parse(text, d.Precision, d.Scale)
		if !ok {
			return nil, false
		}
		v.Value = &pb.Scalar_Decimal{Decimal: coefficient}
		return v, true
	}
	if f.Type.GetPrimitive() == pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN {
		v.Value = &pb.Scalar_Boolean{Boolean: text == "true"}
		return v, text == "true" || text == "false"
	}
	if k := f.Type.GetPrimitive(); k == pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT32 || k == pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64 {
		if len(text) > 256 {
			var ok bool
			text, ok = seedScientific(text)
			if !ok {
				return nil, false
			}
		}
		width := 64
		if k == pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT32 {
			width = 32
		}
		n, err := strconv.ParseFloat(text, width)
		if err != nil || math.IsNaN(n) || math.IsInf(n, 0) || strings.ContainsAny(text, "xX_") {
			return nil, false
		}
		if n == 0 {
			for i := range len(text) {
				c := text[i]
				if c == 'E' || c == 'e' {
					break
				}
				if '1' <= c && c <= '9' {
					return nil, false
				}
			}
		}
		if width == 32 {
			v.Value = &pb.Scalar_Float32Bits{Float32Bits: math.Float32bits(float32(n))}
		} else {
			v.Value = &pb.Scalar_Float64Bits{Float64Bits: math.Float64bits(n)}
		}
		return v, true
	}

	if f.Type.GetPrimitive() == pb.PrimitiveType_PRIMITIVE_TYPE_DATE {
		days, ok := civildate.Parse(text)
		if !ok {
			return nil, false
		}
		v.Value = &pb.Scalar_Temporal{Temporal: days}
		return v, true
	}
	if kind := f.Type.GetPrimitive(); kind == pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP || kind == pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ {
		us, ok := civildate.ParseTimestamp(text, kind == pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ)
		if !ok {
			return nil, false
		}
		v.Value = &pb.Scalar_Temporal{Temporal: us}
		return v, true
	}
	if f.Type.GetPrimitive() == pb.PrimitiveType_PRIMITIVE_TYPE_UUID {
		id, ok := uuidtext.ParseValue(text)
		if !ok {
			return nil, false
		}
		v.Value = &pb.Scalar_Uuid{Uuid: id[:]}
		return v, true
	}
	if f.Type.GetPrimitive() == pb.PrimitiveType_PRIMITIVE_TYPE_TIME {
		const layout = "15:04:05.000000"
		if len(text) != len(layout) || text[len(time.TimeOnly)] != '.' {
			return nil, false
		}
		t, err := time.Parse(layout, text)
		if err != nil {
			return nil, false
		}
		us := int64((t.Hour()*60+t.Minute())*60+t.Second())*1000000 + int64(t.Nanosecond()/1000)
		v.Value = &pb.Scalar_Temporal{Temporal: us}
		return v, true
	}
	if f.Type.GetPrimitive() == pb.PrimitiveType_PRIMITIVE_TYPE_STRING {
		if strings.HasPrefix(text, `\`) {
			if !strings.HasPrefix(text, `\\`) {
				return nil, false
			}
			text = text[1:]
		}
		v.Value = &pb.Scalar_Text{Text: text}
		return v, true
	}
	if width := f.Type.GetFixedBytes(); width != 0 || f.Type.GetPrimitive() == pb.PrimitiveType_PRIMITIVE_TYPE_BINARY {
		payload, ok := strings.CutPrefix(text, `\x`)
		if !ok || len(payload)%2 != 0 || width != 0 && len(payload) != 2*int(width) {
			return nil, false
		}
		b, err := hex.DecodeString(payload)
		if err != nil {
			return nil, false
		}
		v.Value = &pb.Scalar_Binary{Binary: b}
		return v, true
	}
	width := 64
	if f.Type.GetPrimitive() == pb.PrimitiveType_PRIMITIVE_TYPE_INT32 {
		width = 32
	}
	// ParseInt copies the entire input into its error. A signed 64-bit magnitude needs at most 19 decimal digits.
	if len(text) > 20 {
		digits := text
		if text[0] == '-' || text[0] == '+' {
			digits = text[1:]
		}
		digits = strings.TrimLeft(digits, "0")
		if len(digits) > 19 || len(digits) != 0 && (digits[0] < '0' || digits[0] > '9') {
			return nil, false
		}
		if digits == "" {
			digits = "0"
		}
		if text[0] == '-' {
			digits = "-" + digits
		}
		text = digits
	}
	n, err := strconv.ParseInt(text, 10, width)
	if err != nil {
		return nil, false
	}
	v.Value = &pb.Scalar_Integer{Integer: n}
	return v, true
}

// seedScientific normalizes a long decimal from the bounded CSV input before ParseFloat rounds it. Moving the point
// next to the first significant digit avoids huge compensating exponents. It validates the entire field but bounds
// the significand passed to ParseFloat, preserving the side of every binary32 and binary64 rounding midpoint.
func seedScientific(text string) (string, bool) {
	original := text
	sign := ""
	if strings.HasPrefix(text, "-") || strings.HasPrefix(text, "+") {
		sign, text = text[:1], text[1:]
	}
	mantissa := text
	exp := 0
	if pos := strings.IndexAny(text, "eE"); pos >= 0 {
		mantissa = text[:pos]
		e := text[pos+1:]
		negative := strings.HasPrefix(e, "-")
		if negative || strings.HasPrefix(e, "+") {
			e = e[1:]
		}
		if len(e) == 0 {
			return "", false
		}
		for i := range len(e) {
			if e[i] < '0' || e[i] > '9' {
				return "", false
			}
			// Beyond this magnitude even moving across the whole significand cannot yield a finite nonzero float.
			if exp <= len(mantissa)+400 {
				exp = 10*exp + int(e[i]-'0')
			}
		}
		if negative {
			exp = -exp
		}
	}
	first, last, point := -1, -1, -1
	for i := range len(mantissa) {
		switch ch := mantissa[i]; {
		case ch == '.' && point < 0:
			point = i
		case ch >= '1' && ch <= '9':
			if first < 0 {
				first = i
			}
			last = i
		case ch != '0':
			return "", false
		}
	}
	if first < 0 {
		if mantissa == "" || mantissa == "." {
			return "", false
		}
		return sign + "0", true
	}
	// A binary64 rounding midpoint is an odd integer of at most 54 bits times a power of two. For a negative
	// exponent its exact decimal coefficient is at most (2^54-1)*5^1075 (< 10^768); integer midpoints have at
	// most 309 digits. Binary32 needs fewer. Past 768 digits only whether the remaining tail is zero matters.
	end := first + 768
	if point > first && point < end {
		end++
	}
	sticky := last >= end
	if !sticky && first == 0 && point == 1 && exp == 0 {
		return original[:len(sign)+last+1], true
	}
	if point < 0 {
		point = len(mantissa)
	}
	exp += point - first
	if first < point {
		exp--
	}
	if exp < -324 || exp > 308 {
		return "", false
	}
	if sticky {
		last = end - 1
	}
	var b strings.Builder
	b.Grow(len(sign) + last - first + 8)
	b.WriteString(sign)
	b.WriteByte(mantissa[first])
	if first != last {
		b.WriteByte('.')
		tail := mantissa[first+1 : last+1]
		before, after, _ := strings.Cut(tail, ".")
		b.WriteString(before)
		b.WriteString(after)
	}
	if sticky {
		b.WriteByte('1')
	}
	b.WriteByte('e')
	b.WriteString(strconv.Itoa(exp))
	return b.String(), true
}
