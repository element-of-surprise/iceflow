package civildate

import (
	"math"
	"strings"
	"testing"
	"time"
)

// TestTimestampText requires exact CSV spelling and preserves the zone distinction across the epoch boundary.
func TestTimestampText(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name, text string
		instant    bool
		us         int64
		wantErr    bool
	}{
		{"Success: wall microsecond before epoch", "1969-12-31T23:59:59.999999", false, -1, false},
		{"Success: first civil microsecond", "0001-01-01T00:00:00.000000", false, -62135596800000000, false},
		{"Success: UTC at last civil microsecond", "9999-12-31T23:59:59.999999Z", true, 253402300799999999, false},
		{"Error: wall time cannot discard zone", "1970-01-01T00:00:00.000000Z", false, 0, true},
		{"Error: missing instant zone", "1970-01-01T00:00:00.000000", true, 0, true},
		{"Error: offset is not canonical UTC", "1970-01-01T00:00:00.000000+00:00", true, 0, true},
		{"Error: precision would round", "1970-01-01T00:00:00.0000001", false, 0, true},
		{"Error: noncanonical fractional separator", "1970-01-01T00:00:00,000000", false, 0, true},
		{"Error: single digit hour", "1970-01-01T0:00:00.000000", false, 0, true},
		{"Error: nonleap century", "1900-02-29T00:00:00.000000Z", true, 0, true},
		{"Error: out of civil range", "0000-12-31T23:59:59.999999", false, 0, true},
	} {
		us, ok := ParseTimestamp(test.text, test.instant)
		if ok == test.wantErr || us != test.us {
			t.Errorf("%s: got %d, %t", test.name, us, ok)
		}

		if ok {
			if got, valid := FormatTimestamp(us, test.instant); !valid || got != test.text {
				t.Errorf("%s: formatted %q, %t", test.name, got, valid)
			}
		}
	}
}

// BenchmarkParseTimestamp measures exact CSV wall and instant parsing without Arrow conversion or I/O.
func BenchmarkParseTimestamp(b *testing.B) {
	for _, text := range []string{"1969-12-31T23:59:59.999999", "1969-12-31T23:59:59.999999Z"} {
		b.Run(text, func(b *testing.B) {
			instant := text[len(text)-1] == 'Z'
			b.ReportAllocs()
			for b.Loop() {
				if us, ok := ParseTimestamp(text, instant); !ok || us != -1 {
					b.Fatalf("parsed %d, %t", us, ok)
				}
			}
		})
	}
}

// BenchmarkRejectDate measures refusal of a long CSV cell with a valid date prefix, without Arrow conversion or I/O.
func BenchmarkRejectDate(b *testing.B) {
	text := "2000-02-29" + strings.Repeat("0", 65536)
	b.ReportAllocs()
	for b.Loop() {
		if _, ok := Parse(text); ok {
			b.Fatal("accepted trailing bytes")
		}
	}
}

// BenchmarkParseDate measures conversion of a valid leap-day cell to signed epoch days without Arrow or I/O.
func BenchmarkParseDate(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		if got, ok := Parse("2000-02-29"); !ok || got != 11016 {
			b.Fatalf("parsed %d, %t", got, ok)
		}
	}
}

// TestCalendar checks the exact civil endpoints and refuses values that could wrap or silently change dates.
func TestCalendar(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		days    int64
		text    string
		wantErr bool
	}{
		{"Success: minimum", -719162, "0001-01-01", false},
		{"Success: leap century before epoch", -135081, "1600-02-29", false},
		{"Success: first March day of nonleap century", -25508, "1900-03-01", false},
		{"Success: before epoch", -1, "1969-12-31", false},
		{"Success: maximum", 2932896, "9999-12-31", false},
		{"Error: below minimum", -719163, "0000-12-31", true},
		{"Error: above maximum", 2932897, "10000-01-01", true},
		{"Error: multiplication would wrap to epoch", 1 << 57, "1970-1-1", true},
		{"Error: extreme negative", math.MinInt64, "2001-02-29", true},
	}
	for _, test := range tests {
		text, ok := Format(test.days)
		if ok == test.wantErr || ok && text != test.text {
			t.Errorf("%s: Format = %q, %t", test.name, text, ok)
		}
		days, ok := Parse(test.text)
		if ok == test.wantErr || ok && days != test.days {
			t.Errorf("%s: Parse = %d, %t", test.name, days, ok)
		}
	}
}

// TestFromUTC checks driver timestamps without rounding to midnight or accepting a different zero-offset location.
func TestFromUTC(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name    string
		stamp   time.Time
		days    int64
		wantErr bool
	}{
		{"Success: first midnight", time.Time{}, -719162, false},
		{"Success: pre-epoch midnight", time.Unix(-86400, 0).UTC(), -1, false},
		{"Success: last midnight", time.Date(9999, 12, 31, 0, 0, 0, 0, time.UTC), 2932896, false},
		{"Error: midnight in year zero", time.Time{}.AddDate(0, 0, -1), 0, true},
		{"Error: midnight in year ten thousand", time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC), 0, true},
		{"Error: final whole second before epoch", time.Unix(-1, 0).UTC(), 0, true},
		{"Error: subsecond after midnight", time.Unix(0, 1).UTC(), 0, true},
		{"Error: zero offset outside UTC", time.Unix(0, 0).In(time.FixedZone("other", 0)), 0, true},
	} {
		if got, ok := FromUTC(test.stamp); ok == test.wantErr || got != test.days {
			t.Errorf("%s: got %d, %t", test.name, got, ok)
		}
	}
}

// BenchmarkFromUTC measures one pre-epoch driver date conversion without scanning any rows.
func BenchmarkFromUTC(b *testing.B) {
	stamp := time.Unix(-86400, 0).UTC()
	b.ReportAllocs()
	for b.Loop() {
		if days, ok := FromUTC(stamp); !ok || days != -1 {
			b.Fatal(days, ok)
		}
	}
}
