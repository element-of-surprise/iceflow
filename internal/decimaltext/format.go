// Package decimaltext converts between exact Iceflow decimal coefficients and fixed-point text without rounding.
package decimaltext

import (
	"math/bits"
	"strconv"
	"strings"
)

// chunkBase is the radix of the two 19-digit chunks in a precision-38 coefficient.
const chunkBase = 10_000_000_000_000_000_000

// Words converts a validated unscaled coefficient to two's-complement high and low words. It returns false for a
// parse failure or more than 38 digits. The caller checks canonical spelling and the field's declared precision.
func Words(text string) (uint64, uint64, bool) {
	digits, neg := strings.CutPrefix(text, "-")
	hi, lo, ok := magnitude(digits)
	if neg && ok {
		var borrow uint64
		lo, borrow = bits.Sub64(0, lo, 0)
		hi, _ = bits.Sub64(0, hi, borrow)
	}
	return hi, lo, ok
}

// FromWords formats a two's-complement signed 128-bit coefficient without rounding or applying a scale. The result may
// have 39 digits; the caller must still check the stored field precision.
func FromWords(high int64, low uint64) string {
	if high == int64(low)>>63 {
		return strconv.FormatInt(int64(low), 10)
	}
	var buf [40]byte
	out := buf[:0]
	hi := uint64(high)
	if high < 0 {
		var borrow uint64
		low, borrow = bits.Sub64(0, low, 0)
		hi, _ = bits.Sub64(0, hi, borrow)
		out = append(out, '-')
	}
	// Even the most negative coefficient's magnitude has hi <= 2^63, below the divisor.
	head, tail := bits.Div64(hi, low, chunkBase)
	if head == 0 {
		return string(strconv.AppendUint(out, tail, 10))
	}
	out = strconv.AppendUint(out, head, 10)
	var suffix [19]byte
	digits := strconv.AppendUint(suffix[:0], tail, 10)
	out = append(out, "0000000000000000000"[:19-len(digits)]...)
	return string(append(out, digits...))
}

// magnitude parses up to 38 unsigned decimal digits into high and low words.
func magnitude(digits string) (uint64, uint64, bool) {
	if len(digits) > 38 {
		return 0, 0, false
	}
	var hi, lo uint64
	if split := len(digits) - 19; split > 0 {
		head, err := strconv.ParseUint(digits[:split], 10, 64)
		if err != nil {
			return 0, 0, false
		}
		hi, lo = bits.Mul64(head, chunkBase)
		digits = digits[split:]
	}
	tail, err := strconv.ParseUint(digits, 10, 64)
	if err != nil {
		return 0, 0, false
	}
	lo, carry := bits.Add64(lo, tail, 0)
	hi += carry
	return hi, lo, true
}

// RepeatedFits reports whether summing a validated signed decimal coefficient at most rows times fits precision 38.
// Scale does not affect the coefficient bound. The caller must supply canonical integer text of at most 38 digits.
func RepeatedFits(coefficient string, rows int) bool {
	if rows < 0 {
		return false
	}
	hi, lo, ok := magnitude(strings.TrimPrefix(coefficient, "-"))
	if !ok {
		return false
	}
	const limit = chunkBase * chunkBase
	carry, low := bits.Mul64(lo, uint64(rows))
	top, high := bits.Mul64(hi, uint64(rows))
	high, overflow := bits.Add64(high, carry, 0)
	return top == 0 && overflow == 0 && (high < limit>>64 || high == limit>>64 && low < limit%(1<<64))
}

// Parse converts canonical fixed-point text to a signed coefficient. It requires the exact fractional width,
// rejects negative zero and redundant leading zeros, and accepts only Iceberg precisions 1 through 38.
// Invalid input returns an empty coefficient and false. A contiguous result may share the input's storage.
func Parse(text string, precision, scale uint32) (string, bool) {
	if precision == 0 || precision > 38 || scale > precision || len(text) > int(precision)+3 {
		return "", false
	}
	digits, negative := strings.CutPrefix(text, "-")
	whole, frac, point := strings.Cut(digits, ".")
	if whole == "" || len(whole) > 1 && whole[0] == '0' || point != (scale != 0) || len(frac) != int(scale) {
		return "", false
	}
	for _, part := range [...]string{whole, frac} {
		for i := range len(part) {
			if part[i] < '0' || part[i] > '9' {
				return "", false
			}
		}
	}
	if whole == "0" {
		significant := strings.TrimLeft(frac, "0")
		if significant != "" {
			if negative {
				return "-" + significant, true
			}
			return significant, true
		}
		if negative {
			return "", false
		}
		return "0", true
	}
	if len(whole)+len(frac) > int(precision) {
		return "", false
	}
	if !point {
		return text, true
	}
	return text[:len(text)-len(frac)-1] + frac, true
}

// Format places a decimal point in canonical signed integer digits at the given nonnegative scale.
// The caller must validate the coefficient and scale against the field type first.
func Format(unscaled string, scale int) string {
	if scale == 0 {
		return unscaled
	}
	digits, negative := strings.CutPrefix(unscaled, "-")
	sign := ""
	if negative {
		sign = "-"
	}
	if len(digits) <= scale {
		return sign + "0." + strings.Repeat("0", scale-len(digits)) + digits
	}
	point := len(digits) - scale
	return sign + digits[:point] + "." + digits[point:]
}
