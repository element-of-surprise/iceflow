package query

import (
	"testing"
	"time"

	"github.com/element-of-surprise/iceflow/service/context"
)

// TestFlatIdle exercises the monotonic idle boundary with explicit instants. A long active fetch is not idle;
// successful delivery starts a new interval and a refused attempt cannot keep the cursor alive.
func TestFlatIdle(t *testing.T) {
	t.Parallel()
	start := time.Now()
	tests := []struct {
		name                 string
		idle                 time.Duration
		success, wantExpired bool
	}{
		{"Success: successful delivery starts another interval", time.Minute, true, false},
		{"Success: disabled idle policy does not expire", 0, false, false},
		{"Error: refused fetch does not buy another interval", time.Minute, false, true},
	}
	for _, test := range tests {
		s := flatPageState{idle: test.idle, reader: &PageReader{}}
		s.resetIdle(start)
		if s.expire(start.Add(time.Minute - time.Nanosecond)) {
			t.Fatal(test.name, "expired before boundary")
		}
		s.active = make(chan struct{})
		end := start.Add(time.Hour)
		if s.expire(end) {
			t.Fatal(test.name, "expired active fetch")
		}
		var cause error
		if !test.success {
			cause = context.Canceled
		}
		if got := s.finishFetch(t.Context(), end, cause); got != cause {
			t.Fatalf("%s: fetch error = %v, want %v", test.name, got, cause)
		}
		if got := s.expire(end); got != test.wantExpired {
			t.Fatalf("%s: expired after fetch = %t", test.name, got)
		}
		if test.idle > 0 && (!s.expire(end.Add(test.idle)) || s.reader != nil || !s.expire(start)) {
			t.Fatal(test.name, "expiry not latched at boundary")
		}
	}
}
