// Package civildate converts between signed Unix epoch days and four-digit ISO calendar dates for Iceflow's
// local query and text interfaces. It does not restrict Iceberg storage's wider int32 domain.
package civildate

import "time"

const secondsPerDay = 86400

// Valid reports whether days denotes a date in civil years 0001 through 9999.
func Valid(days int64) bool { return days >= -719162 && days <= 2932896 }

// ValidMicros reports whether signed epoch microseconds fall in civil years 0001 through 9999.
// The bounds apply equally to a timezone-free calendar and to a UTC instant.
func ValidMicros(us int64) bool {
	const day = secondsPerDay * 1000000
	return us >= -719162*day && us < 2932897*day
}

// stampLayout selects the fixed-microsecond CSV spelling; only an instant carries a literal UTC suffix.
func stampLayout(instant bool) string {
	const wall = "2006-01-02T15:04:05.000000"
	if instant {
		return wall + "Z"
	}
	return wall
}

// ParseTimestamp accepts exactly the four-digit ISO CSV spelling, to six fractional digits, in years 0001..9999.
// The wall-time form has no zone; the instant form must end in Z. Neither uses the local timezone. The fixed width
// and literal decimal point exclude the single-digit hour and comma separator that time.Parse also accepts.
func ParseTimestamp(text string, instant bool) (int64, bool) {
	layout := stampLayout(instant)
	if len(text) != len(layout) || text[len(time.DateTime)] != '.' {
		return 0, false
	}
	t, err := time.Parse(layout, text)
	if err != nil || t.Year() < 1 {
		return 0, false
	}
	return t.UnixMicro(), true
}

// FormatTimestamp renders civil epoch microseconds as CSV text, or refuses values outside years 0001..9999.
// Only an instant receives the UTC suffix.
func FormatTimestamp(us int64, instant bool) (string, bool) {
	if !ValidMicros(us) {
		return "", false
	}
	return time.UnixMicro(us).UTC().Format(stampLayout(instant)), true
}

// FromUTC accepts only midnight in the UTC location in years 0001 through 9999. It never rounds a partial day.
func FromUTC(t time.Time) (int64, bool) {
	sec := t.Unix()
	if t.Location() != time.UTC || t.Nanosecond() != 0 || sec%secondsPerDay != 0 {
		return 0, false
	}
	days := sec / secondsPerDay
	if !Valid(days) {
		return 0, false
	}
	return days, true
}

// Parse accepts only YYYY-MM-DD in years 0001 through 9999. The date-only layout supplies midnight UTC.
func Parse(text string) (int64, bool) {
	if len(text) != len(time.DateOnly) || text[:4] == "0000" {
		return 0, false
	}
	t, err := time.Parse(time.DateOnly, text)
	if err != nil {
		return 0, false
	}
	return t.Unix() / secondsPerDay, true
}

// Format returns YYYY-MM-DD, or no text for an unsupported day. It checks the range before converting to seconds.
func Format(days int64) (string, bool) {
	if !Valid(days) {
		return "", false
	}
	return time.Unix(days*secondsPerDay, 0).UTC().Format(time.DateOnly), true
}
