package config

import (
	"testing"
	"time"

	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/gostdlib/base/values/isset"
)

// TestCatalogClock covers the clock declarations CatalogClock turns into a catalog policy for a configuration built
// directly rather than by Load. service.New returns its error unchanged, so goinit.start reports an incomplete or
// unusable declaration as a permanent invalid argument rather than starting with a policy no one declared.
func TestCatalogClock(t *testing.T) {
	t.Parallel()
	// valid holds test values that form a usable policy with a 10s expiry uncertainty. They are not defaults.
	valid := ClockLimits{
		ServerTimeError: isset.Int64{}.Set(int64(time.Second)), MaxRateErrorPPM: isset.Uint32{}.Set(100),
		MaxSampleAge: 30 * time.Second, HostSuspensionDisabled: true,
	}

	tests := []struct {
		name        string
		uncertainty time.Duration
		clock       func(ClockLimits) ClockLimits // changes valid
		want        catalog.ClockPolicy
		wantErr     bool
	}{
		{
			name: "Success: the expiry uncertainty is the radius and the declaration supplies the rest", uncertainty: 10 * time.Second,
			want: catalog.ClockPolicy{MaxUncertainty: 10 * time.Second, ServerTimeError: time.Second, MaxRateErrorPPM: 100, MaxSampleAge: 30 * time.Second},
		},
		{
			name: "Success: set zero errors are declared bounds", uncertainty: 10 * time.Second,
			clock: func(c ClockLimits) ClockLimits {
				c.ServerTimeError, c.MaxRateErrorPPM = isset.Int64{}.Set(0), isset.Uint32{}.Set(0)
				return c
			},
			want: catalog.ClockPolicy{MaxUncertainty: 10 * time.Second, MaxSampleAge: 30 * time.Second},
		},
		{name: "Error: no declaration", uncertainty: 10 * time.Second, clock: func(ClockLimits) ClockLimits { return ClockLimits{} }, wantErr: true},
		{
			name: "Error: an unset server time error", uncertainty: 10 * time.Second,
			clock: func(c ClockLimits) ClockLimits { c.ServerTimeError = c.ServerTimeError.Unset(); return c }, wantErr: true,
		},
		{
			name: "Error: an unset rate error", uncertainty: 10 * time.Second,
			clock: func(c ClockLimits) ClockLimits { c.MaxRateErrorPPM = c.MaxRateErrorPPM.Unset(); return c }, wantErr: true,
		},
		{
			name: "Error: host suspension not asserted to be disabled", uncertainty: 10 * time.Second,
			clock: func(c ClockLimits) ClockLimits { c.HostSuspensionDisabled = false; return c }, wantErr: true,
		},
		{
			name: "Error: a negative server time error", uncertainty: 10 * time.Second,
			clock: func(c ClockLimits) ClockLimits { c.ServerTimeError = isset.Int64{}.Set(-1); return c }, wantErr: true,
		},
		{
			// Twice the error plus the one-second Date quantum is exactly twice the expiry uncertainty.
			name: "Error: a server time error that leaves no room for a Date quantum", uncertainty: 10 * time.Second,
			clock: func(c ClockLimits) ClockLimits {
				c.ServerTimeError = isset.Int64{}.Set(int64(9500 * time.Millisecond))
				return c
			},
			wantErr: true,
		},
		{
			name: "Error: a rate error of one million parts per million", uncertainty: 10 * time.Second,
			clock: func(c ClockLimits) ClockLimits { c.MaxRateErrorPPM = isset.Uint32{}.Set(1_000_000); return c }, wantErr: true,
		},
		{
			name: "Error: a zero sample age", uncertainty: 10 * time.Second,
			clock: func(c ClockLimits) ClockLimits { c.MaxSampleAge = 0; return c }, wantErr: true,
		},
		{name: "Error: a zero expiry uncertainty", wantErr: true},
	}
	for _, test := range tests {
		clock := valid
		if test.clock != nil {
			clock = test.clock(clock)
		}
		c := Config{Lifetimes: LifetimeLimits{ExpiryUncertainty: test.uncertainty}, Clock: clock}
		got, err := CatalogClock(t.Context(), c.Immutable())
		switch {
		case (err != nil) != test.wantErr:
			t.Errorf("TestCatalogClock(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		case err != nil:
			classified, ok := errors.AsType[errors.Error](err)
			if !ok || classified.Category != errors.CatRequest || classified.Type != errors.TypeInvalidArgument || !errors.Is(err, errors.ErrPermanent) {
				t.Errorf("TestCatalogClock(%s): got %v, want a permanent Request/InvalidArgument error", test.name, err)
			}
			if got != (catalog.ClockPolicy{}) {
				t.Errorf("TestCatalogClock(%s): got policy %+v with an error, want none", test.name, got)
			}
		case got != test.want:
			t.Errorf("TestCatalogClock(%s): got %+v, want %+v", test.name, got, test.want)
		}
	}
}
