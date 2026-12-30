package catalogname

import (
	"strings"
	"testing"
	"unicode"
	"unicode/utf8"
)

// FuzzValid compares the component scanner to independent UTF-8, separator and control checks on arbitrary bytes.
func FuzzValid(f *testing.F) {
	for _, s := range []string{"", "namespace", "東/e", "a\x7fb", "e\u0301", "\u0085", "x\ufffdy", "\xef\xbf", "\xff", "\ufffd\xff"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		want := s != "" && utf8.ValidString(s) && !strings.Contains(s, "/") && !strings.ContainsFunc(s, unicode.IsControl)
		if got := Valid(s); got != want {
			t.Fatalf("Valid(%q) = %t, want %t", s, got, want)
		}
	})
}

// BenchmarkValid measures component checks without catalog lookup or normalization.
func BenchmarkValid(b *testing.B) {
	for _, s := range []string{"sales_2026", "識別子_売上", strings.Repeat("a", 256)} {
		b.Run(s, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if !Valid(s) {
					b.Fatal("refused valid component")
				}
			}
		})
	}
}
