package catalog_test

import (
	"testing"
	"time"

	"github.com/element-of-surprise/iceflow/service/catalog"
)

// TestCursorRenewalFunding crosses a nanosecond varint boundary at the fractional absolute deadline. A
// growing renewal consumes the cursor's reserve before its single send, even when that send is dropped.
func TestCursorRenewalFunding(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		reply    fakeReply
		fraction time.Duration
		wantErr  bool
	}{
		{"Success: larger expiry encoding retained after lost acknowledgement", fakeLost, 900 * time.Millisecond, false},
		{"Error: absent larger expiry stays funded", fakeDropped, 900 * time.Millisecond, true},
		{"Success: shorter expiry encoding credited only after readback", fakeLost, 0, false},
		{"Error: absent shorter expiry yields no credit", fakeDropped, 0, true},
	}
	for _, test := range tests {
		ctx := t.Context()
		e := newGGEnv(t, ggOptions{})
		s, recoverPool, balance := cursorProvider(t, e, 3)
		call := ptCursor(e)
		call.Deadline = e.fb.clock.Now().Truncate(time.Second).Add(72*time.Second + test.fraction)
		pin, err := s.Pin(ctx, call)
		if err != nil {
			t.Fatal(err)
		}
		if err := recoverPool(); err != nil {
			t.Fatal(err)
		}
		baseline := balance()
		e.fb.clock.Advance(20 * time.Second)
		prior, _ := e.fb.object(crRegistry)
		e.fb.arm(fakeFault{Match: e.fb.on(fakePut, crRegistry), Reply: test.reply})
		_, err = s.Renew(ctx, pin.Registration)
		if (err != nil) != test.wantErr {
			t.Fatalf("%s: Renew: %v", test.name, err)
		}
		puts := e.fb.journal(fakeSent, func(r fakeRequest) bool { return r.Client == "borrow" && e.fb.on(fakePut, crRegistry)(r) })
		if len(puts) != 2 || puts[1].Request.IfMatch != prior.ETag {
			t.Fatalf("%s: unexpected renewals: %v", test.name, puts)
		}
		delta := puts[1].Request.Size - int64(len(prior.Data))
		if delta == 0 || (delta > 0) != (test.fraction > 0) || delta > baseline[2] {
			t.Fatalf("%s: wrong encoding delta %d with reserve %d", test.name, delta, baseline[2])
		}
		want := baseline
		want[1] += max(0, delta)
		want[2] -= max(0, delta)
		if got := balance(); got != want {
			t.Fatalf("%s: enrolled balance %v, want %v", test.name, got, want)
		}
		if err := recoverPool(); (err != nil) != test.wantErr {
			t.Fatalf("%s: recovery: %v", test.name, err)
		}
		if !test.wantErr {
			want[0] += delta
			want[1] -= max(0, delta)
			want[2] -= min(0, delta)
		}
		if got := balance(); got != want {
			t.Fatalf("%s: recovered balance %v, want %v", test.name, got, want)
		}
		if !test.wantErr {
			if err := s.Release(ctx, catalog.ReleaseArgs{Registration: pin.Registration}); err != nil {
				t.Fatal(err)
			}
			if err := recoverPool(); err != nil {
				t.Fatal(err)
			}
			final, _ := e.fb.object(crRegistry)
			retained := baseline[0] + int64(len(final.Data)-len(prior.Data))
			if len(ggRegistry(t, e).Registrations) != 0 || balance() != [5]int64{retained, 0, 0, 0, e.capacity - retained} {
				t.Fatalf("%s: release did not refund cursor growth and reserve: %v", test.name, balance())
			}
		}
	}
}
