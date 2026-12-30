package flatparquet

import (
	"math/big"
	"strconv"

	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/element-of-surprise/iceflow/internal/decimaltext"
)

// Coefficient converts a validated decimal cell's unscaled base-ten integer to Arrow without rounding or rescaling.
// It returns false for a parse failure or a magnitude wider than 127 bits. The caller checks canonical spelling,
// precision and scale against the field declaration before conversion.
func Coefficient(text string) (decimal128.Num, bool) {
	if len(text) <= 18 { // Every 18-digit base-ten magnitude fits int64.
		n, err := strconv.ParseInt(text, 10, 64)
		if err != nil {
			return decimal128.Num{}, false
		}
		return decimal128.FromI64(n), true
	}
	if hi, lo, ok := decimaltext.Words(text); ok {
		return decimal128.New(int64(hi), lo), true
	}
	n, ok := new(big.Int).SetString(text, 10)
	if !ok || n.BitLen() > 127 {
		return decimal128.Num{}, false
	}
	return decimal128.FromBigInt(n), true
}
