package main

import (
	"bytes"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/element-of-surprise/iceflow/service/context"
)

// TestReadDeadline checks exact nanosecond instants for both read commands' shared parser. A deadline that would
// normalize an invalid displacement or lose precision must be refused without consuming the caller's plan stream.
func TestReadDeadline(t *testing.T) {
	t.Parallel()
	const plan = `select { label:"one" expression { literal { type { primitive:PRIMITIVE_TYPE_INT32 } integer:1 } } }`
	for _, test := range []struct {
		name, deadline string
		wantErr        bool
	}{
		{"Success: explicit negative zero offset", "1970-01-01T00:00:00.123456789-00:00", false},
		{"Success: trailing zeros preserve exact nanosecond", "1970-01-01T23:59:00.123456789000+23:59", false},
		{"Error: nonzero precision past nanoseconds", "1970-01-01T00:00:00.12345678901Z", true},
		{"Error: offset hour cannot normalize to another day", "1970-01-01T00:00:00+24:00", true},
		{"Error: offset minute cannot normalize to another hour", "1970-01-01T00:00:00-03:60", true},
		{"Error: comma is not the fractional separator", "1970-01-01T00:00:00,123456789Z", true},
		{"Error: RFC3339 hours have two digits", "1970-01-01T0:00:00.123456789Z", true},
	} {
		in := strings.NewReader(plan)
		got, err := readOpenRequest(t.Context(), test.deadline, "-", in)
		if test.wantErr {
			if err == nil || got != nil || in.Len() != len(plan) {
				t.Errorf("%s: request returned or plan consumed (remaining %d), error %v", test.name, in.Len(), err)
			}
		} else if err != nil || got.Deadline.Seconds != 0 || got.Deadline.Nanos != 123456789 {
			t.Errorf("%s: deadline %v, error %v", test.name, got.GetDeadline(), err)
		}
	}
}

// TestPrintDeadline verifies timezone/day rollover and that invalid durations produce no timestamp.
func TestPrintDeadline(t *testing.T) {
	t.Parallel()
	at, err := time.Parse(time.RFC3339Nano, "2026-12-05T15:59:59.123456789-08:00")
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name, duration, want string
		wantErr              bool
	}{
		{"Success: exact UTC rollover", "2s", "2026-12-06T00:00:01.123456789Z\n", false},
		{"Error: missing unit", "50", "", true},
		{"Error: zero interval", "0s", "", true},
		{"Error: negative interval", "-1s", "", true},
	}
	for _, test := range tests {
		var b bytes.Buffer
		err := printDeadline(t.Context(), &b, test.duration, at)
		if (err != nil) != test.wantErr || b.String() != test.want {
			t.Fatalf("%s: %q, %v", test.name, &b, err)
		}
	}
}

// TestDeadlineOutputCancellation checks cancellation during the local command's final write without hiding
// a short write or treating an already delivered timestamp as retractable.
func TestDeadlineOutputCancellation(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name  string
		short bool
		want  error
	}{
		{"Error: canceled during timestamp delivery", false, context.Canceled},
		{"Error: incomplete timestamp takes precedence", true, io.ErrShortWrite},
	} {
		ctx, cancel := context.WithCancel(t.Context())
		var got bytes.Buffer
		out := outputWrite(func(p []byte) (int, error) {
			cancel()
			if test.short {
				p = p[:len(p)-1]
			}
			return got.Write(p)
		})
		err := printDeadline(ctx, out, "1s", time.Unix(0, 0))
		cancel()
		if err != test.want || strings.TrimSuffix(got.String(), "\n") != "1970-01-01T00:00:01Z" {
			t.Errorf("%s: got %q, %v", test.name, got.String(), err)
		}
	}
}

// TestDeadlineCommand requires the helper to run with no endpoint and no credential consumption and rejects
// mixed local-session flags rather than implying its timestamp came from the server.
func TestDeadlineCommand(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		args    []string
		wantErr bool
	}{
		{[]string{"deadline", "50s"}, false},
		{[]string{"-local-session", "/absent", "deadline", "50s"}, true},
	} {
		in := strings.NewReader("unread")
		var out bytes.Buffer
		err := run(t.Context(), test.args, in, &out, io.Discard)
		if (err != nil) != test.wantErr || in.Len() != 6 || test.wantErr && out.Len() != 0 {
			t.Fatalf("%v: unexpected output or credential read: %v", test.args, err)
		}
		if !test.wantErr {
			if _, err := time.Parse(time.RFC3339Nano, strings.TrimSuffix(out.String(), "\n")); err != nil {
				t.Fatalf("generated deadline is not accepted by query: %v", err)
			}
		}
	}
}
