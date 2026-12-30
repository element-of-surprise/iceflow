package decimaltext

import (
	"math"
	"math/big"
	"strings"
	"testing"
)

// FuzzFromWords checks signed word formatting against arbitrary-precision arithmetic and requires the inverse to
// recover both words for precision-38 coefficients and reject larger magnitudes.
func FuzzFromWords(f *testing.F) {
	f.Add(int64(math.MinInt64), uint64(0))
	f.Add(int64(math.MaxInt64), uint64(math.MaxUint64))
	f.Add(int64(-1), uint64(0))
	f.Add(int64(0), uint64(0))
	f.Add(int64(0), uint64(chunkBase))
	f.Add(int64(1), uint64(2*chunkBase+1-(1<<64)))
	f.Fuzz(func(t *testing.T, high int64, low uint64) {
		n := big.NewInt(high)
		n.Lsh(n, 64).Add(n, new(big.Int).SetUint64(low))
		want := n.String()
		if got := FromWords(high, low); got != want {
			t.Fatalf("(%d, %d): got %q, want %q", high, low, got, want)
		}
		hi, lo, ok := Words(want)
		fits := len(strings.TrimPrefix(want, "-")) <= 38
		if ok != fits || ok && (hi != uint64(high) || lo != low) {
			t.Fatalf("Words(%q) = (%x, %x, %t), want original words (%x, %x) if accepted, acceptance %t", want, hi, lo, ok, uint64(high), low, fits)
		}
	})
}

// TestRepeatedFits distinguishes equal-width coefficients on opposite sides of the exact accumulation limit.
func TestRepeatedFits(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, coefficient string
		rows              int
		want              bool
	}{
		{"Success: largest negative magnitude for two rows", "-4" + strings.Repeat("9", 37), 2, true},
		{"Error: next coefficient produces 39 digits", "5" + strings.Repeat("0", 37), 2, false},
		{"Success: empty group at full precision", strings.Repeat("9", 38), 0, true},
		{"Success: 38-digit maximum stays below the exclusive limit", strings.Repeat("9", 38), 1, true},
		{"Error: negative sum reaches the exclusive limit", "-1" + strings.Repeat("0", 37), 10, false},
		{"Error: high-word multiplication wraps at two to the 128th", "85070591730234615865843651857942052864", 4, false},
		{"Error: low-word carry alone overflows the high word", "-68056473384187692692674921486353642292", 5, false},
	}
	for _, test := range tests {
		if got := RepeatedFits(test.coefficient, test.rows); got != test.want {
			t.Errorf("%s: got %t, want %t", test.name, got, test.want)
		}
	}
}

// TestRepeatedFitsBoundary derives the largest safe coefficient by arbitrary-precision division and checks both signs
// on each side of the cutoff, including the adapter's 4096-row bound and the host's largest representable row count.
func TestRepeatedFitsBoundary(t *testing.T) {
	t.Parallel()
	one := big.NewInt(1)
	maximum := new(big.Int).Exp(big.NewInt(10), big.NewInt(38), nil)
	maximum.Sub(maximum, one)
	for _, rows := range []int{3, 4095, 4096, 4097, math.MaxInt} {
		last := new(big.Int).Quo(maximum, big.NewInt(int64(rows)))
		first := new(big.Int).Add(last, one)
		for _, sign := range []string{"", "-"} {
			if !RepeatedFits(sign+last.String(), rows) || RepeatedFits(sign+first.String(), rows) {
				t.Errorf("%d rows: expected %s%s to fit and %s%s to overflow", rows, sign, last, sign, first)
			}
		}
	}
}

// BenchmarkRepeatedFits checks a full-width coefficient whose two-row sum is just below the limit.
func BenchmarkRepeatedFits(b *testing.B) {
	coefficient := "-4" + strings.Repeat("9", 37)
	b.ReportAllocs()
	for b.Loop() {
		if !RepeatedFits(coefficient, 2) {
			b.Fatal("bounded coefficient refused")
		}
	}
}

// BenchmarkParse measures coefficient extraction for integral, mixed and subunit fixed-point values.
func BenchmarkParse(b *testing.B) {
	for _, text := range []string{"-1234567890123456789", "-123456789012345.6789", "0.0001", "-0.0001"} {
		b.Run(text, func(b *testing.B) {
			var scale uint32
			if strings.Contains(text, ".") {
				scale = 4
			}
			b.ReportAllocs()
			for b.Loop() {
				if _, ok := Parse(text, 38, scale); !ok {
					b.Fatal("valid decimal refused")
				}
			}
		})
	}
}

// TestParse distinguishes exact coefficients at the precision boundaries from input that needs rounding or normalization.
func TestParse(t *testing.T) {
	t.Parallel()
	nines := strings.Repeat("9", 38)
	tests := []struct {
		name, input, want string
		precision, scale  uint32
	}{
		{"Success: zero at full fractional precision", "0.000", "0", 3, 3},
		{"Success: negative full-width fraction", "-0." + nines, "-" + nines, 38, 38},
		{"Success: maximum integer precision", nines, nines, 38, 0},
		{"Success: signed integer", "-123", "-123", 3, 0},
		{"Success: signed mixed decimal", "-12.030", "-12030", 5, 3},
		{"Success: positive subunit", "0.001", "1", 3, 3},
		{"Success: leading fractional zeros", "-0.001", "-1", 3, 3},
		{"Error: no integer digit budget", "1.000", "", 3, 3},
		{"Error: excess fractional zero", "0.1000", "", 4, 3},
		{"Error: negative zero", "-0.000", "", 3, 3},
		{"Error: redundant integer zero", "00.01", "", 4, 2},
		{"Error: precision above Iceberg maximum", "0", "", 39, 0},
	}
	for _, test := range tests {
		got, ok := Parse(test.input, test.precision, test.scale)
		if got != test.want || ok != (test.want != "") {
			t.Errorf("%s: got (%q, %t), want coefficient %q", test.name, got, ok, test.want)
		} else if ok && Format(got, int(test.scale)) != test.input {
			t.Errorf("%s: coefficient %q did not round-trip", test.name, got)
		}
	}
}
