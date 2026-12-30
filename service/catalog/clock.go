package catalog

import (
	"fmt"
	"math"
	"math/bits"
	"time"

	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// ppmScale is P in the MaxRateErrorPPM convention.
const ppmScale = 1_000_000

// dateQuantum is the resolution of an HTTP Date header: the server's clock read [Date, Date+1s) when it stamped it.
const dateQuantum = time.Second

// ClockPolicy bounds what this process may conclude about the Blob server's clock. The Store never compares its
// local wall clock with server time: it calibrates a server time interval from a fresh response's Date header and
// the request's local monotonic round trip, and it advances that interval with the local monotonic clock.
//
// Composition must establish the policy's precondition; a Date sample cannot prove future clock behavior. The local
// monotonic clock must keep counting while the host is suspended, and its rate must stay within MaxRateErrorPPM of
// the server's. Values a test assumes are not production defaults.
type ClockPolicy struct {
	// MaxUncertainty is the largest radius of a usable server time interval. An interval wider than twice
	// MaxUncertainty supplies no authority, so it also ends any stop derived from its sample.
	MaxUncertainty time.Duration
	// ServerTimeError bounds how far the server's Date clock may be from the server time that leases and
	// conditional requests use, in either direction. It must be nonnegative.
	ServerTimeError time.Duration
	// MaxRateErrorPPM bounds the local monotonic clock's rate against server time: with P = 1,000,000 and
	// p = MaxRateErrorPPM, |local rate / server rate - 1| <= p/P, and p must be below P. Local elapsed e therefore
	// spans at least floor(e*P/(P+p)) and at most ceil(e*P/(P-p)) server nanoseconds. The slow side is inverted
	// exactly: at 1000ppm, 60 local seconds may be 60.060060061 server seconds, not 60.06. Conversely a server span d
	// is certainly not exceeded before floor(d*(P-p)/P) local nanoseconds have passed.
	MaxRateErrorPPM uint32
	// MaxSampleAge is the most server time that may elapse after a sample's receipt before its interval is stale. A
	// stale sample supplies no authority.
	MaxSampleAge time.Duration
}

// Validate returns nil if p is usable as a NewArgs.ClockPolicy: MaxUncertainty is positive and doubling it is
// representable, ServerTimeError is within [0, MaxUncertainty] and leaves room for a one-second Date quantum within
// twice MaxUncertainty, MaxSampleAge is positive and MaxRateErrorPPM is below 1,000,000. It applies exactly the check
// New applies and does not change p. Validate checks intrinsic consistency only: it measures no clock and cannot show
// that the server or host behaves as p declares. ctx is used only to classify the error.
//
// An unusable policy is a permanent CatRequest TypeInvalidArgument error.
func (p ClockPolicy) Validate(ctx context.Context) error {
	if err := p.validate(); err != nil {
		return errors.ErrInvalidArgument(ctx, err)
	}
	return nil
}

// validate rejects a policy under which no calibration could be usable or whose arithmetic is unrepresentable.
func (p ClockPolicy) validate() error {
	switch {
	case p.MaxUncertainty <= 0 || p.MaxUncertainty > math.MaxInt64/2:
		return fmt.Errorf("ClockPolicy.MaxUncertainty %s must be positive and doubling it must be representable", p.MaxUncertainty)
	case p.ServerTimeError < 0 || p.ServerTimeError > p.MaxUncertainty:
		return fmt.Errorf("ClockPolicy.ServerTimeError %s must be within [0, MaxUncertainty]", p.ServerTimeError)
	case 2*p.ServerTimeError >= 2*p.MaxUncertainty-dateQuantum:
		return fmt.Errorf("ClockPolicy: a Date quantum plus twice ServerTimeError %s leaves no room within twice MaxUncertainty %s",
			p.ServerTimeError, p.MaxUncertainty)
	case p.MaxSampleAge <= 0:
		return fmt.Errorf("ClockPolicy.MaxSampleAge %s must be positive", p.MaxSampleAge)
	case p.MaxRateErrorPPM >= ppmScale:
		return fmt.Errorf("ClockPolicy.MaxRateErrorPPM %d must be below %d", p.MaxRateErrorPPM, ppmScale)
	}
	return nil
}

// scale returns e*num/den for nonnegative e, rounded down or, when up is set, up. It fails rather than wrap or clamp.
func scale(e time.Duration, num, den uint64, up bool) (time.Duration, error) {
	if e < 0 {
		return 0, fmt.Errorf("negative elapsed time %d", e)
	}
	hi, lo := bits.Mul64(uint64(e), num)
	if hi >= den {
		return 0, fmt.Errorf("%d*%d/%d is unrepresentable", e, num, den)
	}
	q, r := bits.Div64(hi, lo, den)
	if up && r != 0 {
		if q >= math.MaxInt64 {
			return 0, fmt.Errorf("%d*%d/%d is unrepresentable", e, num, den)
		}
		q++
	}
	if q > math.MaxInt64 {
		return 0, fmt.Errorf("%d*%d/%d is unrepresentable", e, num, den)
	}
	return time.Duration(q), nil
}

func ratePPM(ppm uint32) (uint64, error) {
	if ppm >= ppmScale {
		return 0, fmt.Errorf("rate error %dppm must be below %d", ppm, ppmScale)
	}
	return uint64(ppm), nil
}

// serverMin is the least server time that local elapsed time e can span: floor(e*P/(P+p)).
func serverMin(e time.Duration, ppm uint32) (time.Duration, error) {
	p, err := ratePPM(ppm)
	if err != nil {
		return 0, err
	}
	return scale(e, ppmScale, ppmScale+p, false)
}

// serverMax is the most server time that local elapsed time e can span: ceil(e*P/(P-p)).
func serverMax(e time.Duration, ppm uint32) (time.Duration, error) {
	p, err := ratePPM(ppm)
	if err != nil {
		return 0, err
	}
	return scale(e, ppmScale, ppmScale-p, true)
}

// localWithin is the most local elapsed time that certainly spans less than server time d: floor(d*(P-p)/P).
func localWithin(d time.Duration, ppm uint32) (time.Duration, error) {
	p, err := ratePPM(ppm)
	if err != nil {
		return 0, err
	}
	return scale(d, ppmScale-p, ppmScale, false)
}

// localBeyond is the least local elapsed time that certainly spans at least server time d: ceil(d*(P+p)/P). It only
// bounds how long to wait for another holder's lease to lapse, never authority.
func localBeyond(d time.Duration, ppm uint32) (time.Duration, error) {
	p, err := ratePPM(ppm)
	if err != nil {
		return 0, err
	}
	return scale(d, ppmScale+p, ppmScale, true)
}

// addTime returns t+d, failing where time.Time cannot represent the sum exactly.
func addTime(t time.Time, d time.Duration) (time.Time, error) {
	r := t.Add(d)
	if r.Sub(t) != d {
		return time.Time{}, fmt.Errorf("%v%+d is unrepresentable", t, d)
	}
	return r, nil
}

// subTime returns a-b, failing where time.Duration cannot represent it.
func subTime(a, b time.Time) (time.Duration, error) {
	d := a.Sub(b)
	if !b.Add(d).Equal(a) {
		return 0, fmt.Errorf("%v-%v is unrepresentable", a, b)
	}
	return d, nil
}

func addDuration(a, b time.Duration) (time.Duration, error) {
	if a < 0 || b < 0 || a > math.MaxInt64-b {
		return 0, fmt.Errorf("%d+%d is unrepresentable", a, b)
	}
	return a + b, nil
}

// serverInterval holds server time instants: the server's clock certainly read within [Lo, Hi].
type serverInterval struct{ Lo, Hi time.Time }

// serverProof is a server time interval calibrated at the local instant at, its receipt. Its zero value proves
// nothing.
type serverProof struct {
	at     time.Time
	range_ serverInterval
	policy ClockPolicy
}

// roundTrip checks the local timing evidence shared by server-time calibration and lease receipts.
// It neither verifies the server's Date nor establishes that a dispatched request succeeded.
func roundTrip(t blob.Time) error {
	switch {
	case !t.Dispatched:
		return fmt.Errorf("the request was not dispatched")
	case t.Sent.IsZero() || t.Received.IsZero():
		return fmt.Errorf("the response lacks a local send or receipt instant")
	case t.Received.Before(t.Sent):
		return fmt.Errorf("the response's receipt %v precedes its send %v", t.Received, t.Sent)
	}
	return nil
}

// errLeaseReceipt identifies a reported success whose timing cannot support a lease. Its acquisition ID may only
// be used for best-effort release, not to retry, write, or establish a local receipt.
var errLeaseReceipt = errors.New("invalid lease acknowledgement")

// leaseReceiptError reports an inconsistent success without treating it as ordinary lease contention.
func leaseReceiptError(ctx context.Context, cause error) error {
	return errors.E(ctx, errors.CatInternal, errors.TypeInternal, errors.Join(errLeaseReceipt, cause))
}

// calibrate derives a proof from a successful dispatched response's timing. With the second-granular Date D and the
// local round trip r, the server's clock read [D-ServerTimeError, D+1s+serverMax(r)+ServerTimeError] at receipt.
func calibrate(t blob.Time, policy ClockPolicy) (serverProof, error) {
	if err := policy.validate(); err != nil {
		return serverProof{}, err
	}
	if err := roundTrip(t); err != nil {
		return serverProof{}, err
	}
	switch {
	case t.Server.IsZero():
		return serverProof{}, fmt.Errorf("the time sample has no server Date")
	case t.Server.Nanosecond() != 0:
		return serverProof{}, fmt.Errorf("the time sample's server Date %v is not whole seconds", t.Server)
	}
	rtt, err := subTime(t.Received, t.Sent)
	if err != nil {
		return serverProof{}, err
	}
	up, err := serverMax(rtt, policy.MaxRateErrorPPM)
	if err != nil {
		return serverProof{}, err
	}
	// validate bounds dateQuantum+2*ServerTimeError below 2*MaxUncertainty.
	width, err := addDuration(up, dateQuantum+2*policy.ServerTimeError)
	if err != nil {
		return serverProof{}, err
	}
	if width > 2*policy.MaxUncertainty {
		return serverProof{}, fmt.Errorf("the time sample's interval is %s wide, more than twice the %s uncertainty", width, policy.MaxUncertainty)
	}
	lo, err := addTime(t.Server, -policy.ServerTimeError)
	if err != nil {
		return serverProof{}, err
	}
	hi, err := addTime(lo, width)
	if err != nil {
		return serverProof{}, err
	}
	return serverProof{at: t.Received, range_: serverInterval{Lo: lo, Hi: hi}, policy: policy}, nil
}

// known reports whether the proof was calibrated from a time sample.
func (p serverProof) known() bool { return !p.at.IsZero() }

// ageLimit is the local elapsed time after receipt at which the sample may have aged MaxSampleAge server time.
func (p serverProof) ageLimit() (time.Duration, error) {
	return localWithin(p.policy.MaxSampleAge, p.policy.MaxRateErrorPPM)
}

// width is the interval's width after local elapsed time e.
func (p serverProof) width(e time.Duration) (time.Duration, error) {
	lo, err := serverMin(e, p.policy.MaxRateErrorPPM)
	if err != nil {
		return 0, err
	}
	hi, err := serverMax(e, p.policy.MaxRateErrorPPM)
	if err != nil {
		return 0, err
	}
	return addDuration(p.range_.Hi.Sub(p.range_.Lo), hi-lo)
}

// bounds advances the interval to the local instant now. It fails for a zero proof, a now before receipt, a stale
// sample or an interval wider than twice MaxUncertainty.
func (p serverProof) bounds(now time.Time) (serverInterval, error) {
	if p.at.IsZero() {
		return serverInterval{}, fmt.Errorf("no server time sample")
	}
	if now.Before(p.at) {
		return serverInterval{}, fmt.Errorf("local time %v precedes the server time sample's receipt %v", now, p.at)
	}
	e, err := subTime(now, p.at)
	if err != nil {
		return serverInterval{}, err
	}
	age, err := p.ageLimit()
	if err != nil {
		return serverInterval{}, err
	}
	if e >= age {
		return serverInterval{}, fmt.Errorf("the server time sample is stale: %s local time elapsed, at most %s allowed", e, age)
	}
	w, err := p.width(e)
	if err != nil {
		return serverInterval{}, err
	}
	if w > 2*p.policy.MaxUncertainty {
		return serverInterval{}, fmt.Errorf("the server time interval is %s wide, more than twice the %s uncertainty", w, p.policy.MaxUncertainty)
	}
	lo, err := serverMin(e, p.policy.MaxRateErrorPPM)
	if err != nil {
		return serverInterval{}, err
	}
	hi, err := serverMax(e, p.policy.MaxRateErrorPPM)
	if err != nil {
		return serverInterval{}, err
	}
	b := serverInterval{}
	if b.Lo, err = addTime(p.range_.Lo, lo); err != nil {
		return serverInterval{}, err
	}
	if b.Hi, err = addTime(p.range_.Hi, hi); err != nil {
		return serverInterval{}, err
	}
	return b, nil
}

// usable reports that the server certainly has not reached expiry at the local instant now: Hi < expiry. Not usable
// does not mean expired.
func (p serverProof) usable(now, expiry time.Time) (bool, error) {
	b, err := p.bounds(now)
	if err != nil {
		return false, err
	}
	return b.Hi.Before(expiry), nil
}

// expired reports that the server has certainly passed expiry at the local instant now: Lo > expiry.
func (p serverProof) expired(now, expiry time.Time) (bool, error) {
	b, err := p.bounds(now)
	if err != nil {
		return false, err
	}
	return b.Lo.After(expiry), nil
}

// localStop is a local instant before which expiry is usable and the sample is neither stale nor too wide; callers
// require now.Before(stop). It is no later than receipt+floor((expiry-Hi)*(P-p)/P), the sample's age limit and its
// uncertainty horizon, and an expiry at or before the receipt's Hi supplies no authority. It keeps at's monotonic
// reading.
func (p serverProof) localStop(now, expiry time.Time) (time.Time, error) {
	if _, err := p.bounds(now); err != nil {
		return time.Time{}, err
	}
	limit, err := p.ageLimit()
	if err != nil {
		return time.Time{}, err
	}
	span := time.Duration(0)
	if expiry.After(p.range_.Hi) {
		available, err := subTime(expiry, p.range_.Hi)
		if err != nil {
			return time.Time{}, err
		}
		if span, err = localWithin(available, p.policy.MaxRateErrorPPM); err != nil {
			return time.Time{}, err
		}
	}
	span = min(span, limit)

	// The width is nondecreasing in elapsed time; find the last elapsed time at which it is still within bounds.
	w, err := p.width(span)
	if err != nil {
		return time.Time{}, err
	}
	if w > 2*p.policy.MaxUncertainty {
		ok, bad := time.Duration(0), span
		for bad-ok > 1 {
			mid := ok + (bad-ok)/2
			w, err := p.width(mid)
			if err != nil {
				return time.Time{}, err
			}
			if w > 2*p.policy.MaxUncertainty {
				bad = mid
			} else {
				ok = mid
			}
		}
		span = bad
	}
	return addTime(p.at, span)
}

// observedLeaseStop requires the reported round trip to lie within this caller's own local observation of the call.
// This rejects contradictory times; it cannot detect invented times within that interval or attest the clock.
func (s *Store) observedLeaseStop(before time.Time, t blob.Time, d time.Duration) (time.Time, error) {
	if t.Sent.Before(before) || t.Received.After(s.clock.now()) {
		return time.Time{}, fmt.Errorf("lease timing lies outside the local call interval")
	}
	return leaseStop(t, d, s.args.ClockPolicy)
}

// leaseStop is the local instant before which a lease of duration d, granted by a request sent at t.Sent, is
// certainly held: Sent+floor(d*(P-p)/P). It requires a dispatched round trip but no server Date.
func leaseStop(t blob.Time, d time.Duration, policy ClockPolicy) (time.Time, error) {
	if err := roundTrip(t); err != nil {
		return time.Time{}, err
	}
	if d <= 0 {
		return time.Time{}, fmt.Errorf("lease duration %s must be positive", d)
	}
	span, err := localWithin(d, policy.MaxRateErrorPPM)
	if err != nil {
		return time.Time{}, err
	}
	return addTime(t.Sent, span)
}
