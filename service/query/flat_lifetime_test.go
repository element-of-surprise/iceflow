package query

import (
	"testing"
	"time"

	"github.com/element-of-surprise/iceflow/service/context"
)

// TestFlatLifetime checks the delivery cut independently of timer scheduling. Activity can extend idle only;
// even a successful producer cannot hand off a page exactly at the immutable local lifetime boundary.
func TestFlatLifetime(t *testing.T) {
	t.Parallel()
	start := time.Now()
	hard := start.Add(time.Minute)
	tests := []struct {
		name        string
		finish      time.Time
		wantExpired bool
	}{
		{"Success: active delivery immediately before hard limit", hard.Add(-time.Nanosecond), false},
		{"Error: active delivery at hard limit", hard, true},
	}
	for _, test := range tests {
		s := flatPageState{reader: &PageReader{}, active: make(chan struct{}), hard: hard, idle: time.Hour}
		s.resetIdle(start)
		if err := s.finishFetch(t.Context(), test.finish, nil); (err != nil) != test.wantExpired || s.expired != test.wantExpired {
			t.Fatalf("%s: expired = %t, error = %v", test.name, s.expired, err)
		}
		if !s.expire(hard) || s.reader != nil || !s.expire(start) {
			t.Fatal(test.name, "successful activity extended or revived lifetime")
		}
	}
}

// TestFlatLifetimeHandoff schedules cancellation or detachment after the producer returns but before delivery.
func TestFlatLifetimeHandoff(t *testing.T) {
	t.Parallel()
	start := time.Now()
	for _, test := range []struct {
		name           string
		cancel, detach bool
		wantErr        error
	}{
		{"Success: live fetch hands off the page", false, false, nil},
		{"Error: caller canceled before handoff", true, false, context.Canceled},
		{"Error: close detached before handoff", false, true, context.Canceled},
	} {
		ctx, cancel := context.WithCancel(t.Context())
		s := flatPageState{reader: &PageReader{}, active: make(chan struct{}), idle: time.Minute}
		s.resetIdle(start)
		if test.cancel {
			cancel()
		}
		if test.detach {
			s.stopFetch()
		}
		end := start.Add(time.Second)
		got := s.finishFetch(ctx, end, nil)
		cancel()
		wantUntil := start.Add(s.idle)
		if test.wantErr == nil {
			wantUntil = end.Add(s.idle)
		}
		if got != test.wantErr || !s.until.Equal(wantUntil) {
			t.Fatalf("%s: got %v, idle deadline %v; want %v, %v", test.name, got, s.until, test.wantErr, wantUntil)
		}
	}
}
