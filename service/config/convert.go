package config

import (
	"fmt"
	"math"
	"time"

	"github.com/element-of-surprise/iceflow/service/errors"
	"google.golang.org/protobuf/types/known/durationpb"
)

// toInt converts a wire count to its Go int destination, failing rather than wrapping or truncating if v exceeds
// math.MaxInt. It keeps zero for validateResources to reject.
func toInt(v uint64) (int, error) {
	if v > math.MaxInt {
		return 0, fmt.Errorf("%d is larger than the largest int, %d", v, math.MaxInt)
	}
	return int(v), nil
}

// toDuration converts a wire duration to the same time.Duration, to the nanosecond. d must be set, valid (see
// durationpb.Duration.CheckValid) and within the time.Duration range; unlike AsDuration, it never saturates. It keeps
// zero and negative values for its caller's policy: validateResources rejects them for durations that must be
// positive, while a present zero clock.server_time_error is a meaningful bound that catalogClock leaves to
// catalog.ClockPolicy.Validate, which accepts zero and rejects a negative value.
func toDuration(d *durationpb.Duration) (time.Duration, error) {
	if d == nil {
		return 0, errors.New("duration is not set")
	}
	if err := d.CheckValid(); err != nil {
		return 0, err
	}
	// Valid nanos are less than a second in magnitude and share the sign of nonzero seconds, so nanos cannot bring
	// seconds beyond these bounds back into range.
	const (
		maxSeconds = math.MaxInt64 / int64(time.Second)
		minSeconds = math.MinInt64 / int64(time.Second)
	)
	seconds, nanos := d.GetSeconds(), int64(d.GetNanos())
	if seconds > maxSeconds || seconds < minSeconds {
		return 0, fmt.Errorf("duration of %d seconds is outside the time.Duration range", seconds)
	}
	whole := seconds * int64(time.Second)
	if (nanos > 0 && whole > math.MaxInt64-nanos) || (nanos < 0 && whole < math.MinInt64-nanos) {
		return 0, fmt.Errorf("duration of %d seconds and %d nanoseconds is outside the time.Duration range", seconds, nanos)
	}
	return time.Duration(whole + nanos), nil
}
