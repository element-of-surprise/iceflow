package catalog

import (
	"math"
	"testing"
	"time"

	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"go.opentelemetry.io/otel/metric/noop"
)

// bcLocal is a local instant and bcServer a server Date two minutes behind it, so no helper can pass by mixing them.
var (
	bcLocal  = time.Date(2026, 10, 25, 12, 0, 0, 0, time.UTC)
	bcServer = time.Date(2026, 10, 25, 11, 58, 0, 0, time.UTC)
)

func bcPolicy(ppm uint32, serverErr, radius, age time.Duration) ClockPolicy {
	return ClockPolicy{MaxUncertainty: radius, ServerTimeError: serverErr, MaxRateErrorPPM: ppm, MaxSampleAge: age}
}

func bcTiming(rtt time.Duration) blob.Time {
	return blob.Time{Sent: bcLocal, Received: bcLocal.Add(rtt), Server: bcServer, Dispatched: true}
}

// bcLeaseTarget supplies scripted lease responses and records cleanup of its last acquisition.
type bcLeaseTarget struct {
	blob.Store
	timing           blob.Time
	err              error
	acquires, renews int
	last             blob.LeaseArgs
	releases         int
}

// AcquireLease counts a request without assuming its reported timing establishes ownership.
func (s *bcLeaseTarget) AcquireLease(_ context.Context, args blob.LeaseArgs) (blob.Time, error) {
	s.acquires++
	s.last = args
	return s.timing, s.err
}

// ReleaseLease records cleanup only for the exact ID and location most recently requested.
func (s *bcLeaseTarget) ReleaseLease(_ context.Context, location string, id blob.LeaseID) error {
	if location != s.last.Location || id != s.last.ID {
		return errors.New("release did not match acquisition")
	}
	s.releases++
	return nil
}

// TestGateReceipt checks which timing responses can open a section and that each refused success releases the
// original lease exactly once, without retry. A missing Date prevents calibration, not acquisition itself.
func TestGateReceipt(t *testing.T) {
	t.Parallel()
	good := bcTiming(0)
	tests := []struct {
		name   string
		timing blob.Time
		kind   errors.Type
	}{
		{"Success: timed gate", good, 0},
		{"Error: send predates call", blob.Time{Sent: bcLocal.Add(-1), Received: bcLocal, Server: bcServer, Dispatched: true}, errors.TypeInternal},
		{"Error: receipt follows return", bcTiming(time.Nanosecond), errors.TypeInternal},
		{"Error: undispatched gate", blob.Time{Sent: bcLocal, Received: bcLocal, Server: bcServer}, errors.TypeInternal},
		{"Error: gate with no receipt instant", blob.Time{Sent: bcLocal, Server: bcServer, Dispatched: true}, errors.TypeInternal},
		{"Error: gate with no Date", blob.Time{Sent: bcLocal, Received: bcLocal, Dispatched: true}, errors.TypeTemporaryUnavailable},
	}
	for _, test := range tests {
		target := &bcLeaseTarget{timing: test.timing}
		d := identityDomain{ready: true, pool: scopeCells{scope: Scope{Container: "warehouse"}, targets: target}}
		c := &dispatchClient{identityClient: d.attach()}
		s := &Store{control: c, gateWait: noop.Float64Histogram{}, clock: clock{now: func() time.Time { return bcLocal }},
			args: NewArgs{ClockPolicy: bcPolicy(0, 0, time.Minute, time.Minute)}}
		s.layout = newLayout(d.pool.scope)
		sec, err := s.open(t.Context(), false)
		if (err != nil) != (test.kind != 0) || err != nil && kindOf(err) != test.kind || (sec != nil) != (test.kind == 0) {
			t.Fatalf("%s: section %v, err %v", test.name, sec != nil, err)
		}
		if sec != nil {
			if target.releases != 0 || !c.sawGate(target.last.ID) {
				t.Fatalf("%s: gate not held", test.name)
			}
			sec.close(t.Context())
		}
		if target.releases != 1 || target.acquires != 1 || c.sawGate(target.last.ID) {
			t.Errorf("%s: acquisitions %d, releases %d, receipt %t", test.name, target.acquires, target.releases, c.sawGate(target.last.ID))
		}
	}
}

// TestGateAbsence requires a direct missing-blob rejection before a failed acquisition can be reported as a
// missing bootstrap anchor. A container or ambiguous absence leaves the section unopened and preserves its causes.
func TestGateAbsence(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	cleanup := errors.New("response cleanup failed")
	tests := []struct {
		name, code string
		joined     bool
		want       errors.Type
	}{
		{"Error: target anchor is absent", "BlobNotFound", false, errors.TypeUnsupportedOperation},
		{"Error: container is absent", "ContainerNotFound", false, errors.TypeTemporaryUnavailable},
		{"Error: 404 does not name its target", "", false, errors.TypeTemporaryUnavailable},
		{"Error: absent anchor with failed response cleanup", "BlobNotFound", true, errors.TypeTemporaryUnavailable},
	}
	for _, test := range tests {
		response := &blob.ResponseError{StatusCode: 404, Code: test.code}
		target := &bcLeaseTarget{timing: bcTiming(0), err: errors.E(ctx, errors.CatStorage, errors.TypeNotFound, response)}
		if test.joined {
			target.err = errors.Join(target.err, errors.E(ctx, errors.CatResource, errors.TypeTemporaryUnavailable,
				errors.Join(cleanup, errors.ErrPermanent)))
		}
		d := identityDomain{ready: true, pool: scopeCells{scope: Scope{Container: "warehouse"}, targets: target}}
		c := &dispatchClient{identityClient: d.attach()}
		s := Store{layout: newLayout(d.pool.scope), control: c, gateWait: noop.Float64Histogram{}, clock: clock{now: func() time.Time { return bcLocal }}}
		sec, err := s.open(ctx, false)
		if sec != nil || kindOf(err) != test.want || !errors.Is(err, response) || test.joined && !errors.Is(err, cleanup) ||
			test.joined && errors.Details(err).GetPermanent() || target.acquires != 1 || target.releases != 0 || c.sawGate(target.last.ID) {
			t.Errorf("%s: section %v, error %v, acquires %d, releases %d", test.name, sec != nil, err, target.acquires, target.releases)
		}
	}
}

// RenewLease counts a renewal without changing the scripted reply.
func (s *bcLeaseTarget) RenewLease(context.Context, string, blob.LeaseID) (blob.Time, error) {
	s.renews++
	return s.timing, s.err
}

// TestDispatchLeaseReceipt distinguishes an acknowledged successor from an uncertain one, which can displace
// the previous holder without establishing the new one. A definite refusal preserves the original receipt.
func TestDispatchLeaseReceipt(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	good := bcTiming(0)
	notSent := good
	notSent.Dispatched = false
	noAnswer := good
	noAnswer.Received = time.Time{}
	refused := errors.E(ctx, errors.CatConflict, errors.TypePreconditionFailed, errors.New("lease held"))
	lostReply := errors.E(ctx, errors.CatConflict, errors.TypeAmbiguousAcquisition, errors.New("response lost"))
	tests := []struct {
		name           string
		timing         blob.Time
		fail           error
		acquire, renew errors.Type
		old, new       bool
	}{
		{"Success: acknowledged successor", good, nil, 0, 0, false, true},
		{"Error: undispatched success", notSent, nil, errors.TypeInternal, errors.TypeInternal, false, false},
		{"Error: dispatched without answer time", noAnswer, nil, errors.TypeInternal, errors.TypeInternal, false, false},
		{"Error: acquisition may have displaced prior holder", good, lostReply, errors.TypeAmbiguousAcquisition, errors.TypeAmbiguousAcquisition, false, false},
		{"Error: definite refusal leaves prior holder", good, refused, errors.TypePreconditionFailed, errors.TypePreconditionFailed, true, false},
	}
	for _, test := range tests {
		target := &bcLeaseTarget{timing: good}
		d := identityDomain{ready: true, pool: scopeCells{scope: Scope{Container: "warehouse"}, targets: target}}
		c := dispatchClient{identityClient: d.attach()}
		old, next := blob.LeaseID{1}, blob.LeaseID{2}
		a := blob.LeaseArgs{Location: newLayout(d.pool.scope).location(lifetimesName), ID: old, Duration: gateLease}
		if _, err := c.AcquireLease(ctx, a); err != nil || !c.sawGate(old) {
			t.Fatalf("%s: prior holder: %v", test.name, err)
		}
		target.timing, target.err = test.timing, test.fail
		a.ID = next
		_, err := c.AcquireLease(ctx, a)
		_, renew := c.RenewLease(ctx, a.Location, next)
		if (err != nil) != (test.acquire != 0) || (err != nil && kindOf(err) != test.acquire) || (renew != nil) != (test.renew != 0) || (renew != nil && kindOf(renew) != test.renew) ||
			test.fail != nil && (!errors.Is(err, errors.Unwrap(test.fail)) || !errors.Is(renew, errors.Unwrap(test.fail))) ||
			c.sawGate(old) != test.old || c.sawGate(next) != test.new || target.acquires != 2 || target.renews != 1 {
			t.Errorf("%s: acquire %v, renew %v, old/new receipts %v/%v, calls %d/%d", test.name, err, renew, c.sawGate(old), c.sawGate(next), target.acquires, target.renews)
		}
	}
}

func TestClockRate(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		e        time.Duration
		ppm      uint32
		min, max time.Duration
		// wantLoErr and wantHiErr expect serverMin and serverMax to fail.
		wantLoErr, wantHiErr bool
	}{
		// The slow conventional rate is inverted: 60 local seconds at 1000ppm is at most 60.060060061 server seconds.
		{name: "Success: 60s at 1000ppm", e: 60 * time.Second, ppm: 1000, min: 59_940_059_940, max: 60_060_060_061},
		{name: "Success: one nanosecond before a 60s lease's local stop", e: 59_940_000_000 - 1, ppm: 1000, min: 59_880_119_879, max: 59_999_999_999},
		{name: "Success: exact quotients are not rounded", e: 999_000, ppm: 1000, min: 998_001, max: 1_000_000},
		{name: "Success: one nanosecond at 1ppm", e: 1, ppm: 1, min: 0, max: 2},
		{name: "Success: zero elapsed", e: 0, ppm: 1000},
		{name: "Success: zero rate error", e: time.Hour, ppm: 0, min: time.Hour, max: time.Hour},
		{name: "Error: negative elapsed", e: -1, ppm: 1000, wantLoErr: true, wantHiErr: true},
		{name: "Error: rate error of one", e: time.Second, ppm: 1_000_000, wantLoErr: true, wantHiErr: true},
		// The lower bound of the same elapsed time is below it and representable.
		{name: "Error: upper bound overflows", e: math.MaxInt64, ppm: 1, min: 9_223_362_813_491_962_315, wantHiErr: true},
	}

	for _, test := range tests {
		lo, lerr := serverMin(test.e, test.ppm)
		hi, herr := serverMax(test.e, test.ppm)
		switch {
		case (lerr != nil) != test.wantLoErr:
			t.Errorf("TestClockRate(%s): serverMin: got err == %v, want error %t", test.name, lerr, test.wantLoErr)
		case lerr == nil && lo != test.min:
			t.Errorf("TestClockRate(%s): serverMin: got %d, want %d", test.name, lo, test.min)
		}
		switch {
		case (herr != nil) != test.wantHiErr:
			t.Errorf("TestClockRate(%s): serverMax: got err == %v, want error %t", test.name, herr, test.wantHiErr)
		case herr == nil && hi != test.max:
			t.Errorf("TestClockRate(%s): serverMax: got %d, want %d", test.name, hi, test.max)
		}
	}
}

// TestClockLeaseStop requires a dispatched round trip for lease timing, but no server Date.
func TestClockLeaseStop(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		timing  blob.Time
		d       time.Duration
		ppm     uint32
		want    time.Duration
		wantErr bool
	}{
		{name: "Success: 60s at 1000ppm stops at 59.94 local seconds", timing: bcTiming(time.Second), d: 60 * time.Second, ppm: 1000, want: 59_940_000_000},
		{name: "Success: inexact product is floored", timing: bcTiming(0), d: time.Second + 1, ppm: 3, want: 999_997_000},
		{name: "Success: zero rate error stops at the duration", timing: bcTiming(0), d: 15 * time.Second, want: 15 * time.Second},
		{name: "Success: no server Date is needed", timing: blob.Time{Sent: bcLocal, Received: bcLocal, Dispatched: true}, d: 15 * time.Second, ppm: 1000, want: 14_985_000_000},
		{name: "Error: request did not leave the process", timing: blob.Time{Sent: bcLocal, Received: bcLocal}, d: 15 * time.Second, wantErr: true},
		{name: "Error: zero send instant", timing: blob.Time{Received: bcLocal, Dispatched: true}, d: 15 * time.Second, wantErr: true},
		{name: "Error: no answer instant", timing: blob.Time{Sent: bcLocal, Dispatched: true}, d: 15 * time.Second, wantErr: true},
		{name: "Error: answer before the send", timing: blob.Time{Sent: bcLocal, Received: bcLocal.Add(-1), Dispatched: true}, d: 15 * time.Second, wantErr: true},
		{name: "Error: nonpositive duration", timing: bcTiming(0), d: 0, wantErr: true},
		{name: "Error: rate error of one", timing: bcTiming(0), d: 15 * time.Second, ppm: 1_000_000, wantErr: true},
	}

	for _, test := range tests {
		got, err := leaseStop(test.timing, test.d, bcPolicy(test.ppm, 0, time.Minute, time.Minute))
		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestClockLeaseStop(%s): got err == nil, want err != nil", test.name)
			continue
		case err != nil && !test.wantErr:
			t.Errorf("TestClockLeaseStop(%s): got err == %s, want err == nil", test.name, err)
			continue
		case err != nil:
			continue
		}
		if e := got.Sub(test.timing.Sent); e != test.want {
			t.Errorf("TestClockLeaseStop(%s): got stop at send+%d, want send+%d", test.name, e, test.want)
		}
		// The last instant before the stop is certainly inside the lease on the server.
		if hi, err := serverMax(got.Sub(test.timing.Sent)-1, test.ppm); err != nil || hi >= test.d {
			t.Errorf("TestClockLeaseStop(%s): one nanosecond before the stop the server may have spent %d of %s: %v", test.name, hi, test.d, err)
		}
	}
}

// TestClockCalibrate checks that only a dispatched response with bounded timing provides a server-time interval.
func TestClockCalibrate(t *testing.T) {
	t.Parallel()
	sub := bcTiming(0)
	sub.Server = bcServer.Add(time.Millisecond)
	noDate := bcTiming(0)
	noDate.Server = time.Time{}
	reversed := bcTiming(0)
	reversed.Received = bcLocal.Add(-1)

	tests := []struct {
		name    string
		timing  blob.Time
		policy  ClockPolicy
		lo, hi  time.Time
		wantErr bool
	}{
		{
			name: "Success: Date quantum, round trip upper bound and server error", timing: bcTiming(200 * time.Millisecond),
			policy: bcPolicy(1000, 500*time.Millisecond, 2*time.Second, 30*time.Second),
			lo:     bcServer.Add(-500 * time.Millisecond), hi: bcServer.Add(time.Second + 200_200_201 + 500*time.Millisecond),
		},
		{
			name: "Success: width exactly twice the radius", timing: bcTiming(time.Second), policy: bcPolicy(0, 0, time.Second, time.Minute),
			lo: bcServer, hi: bcServer.Add(2 * time.Second),
		},
		{name: "Error: width one nanosecond over twice the radius", timing: bcTiming(time.Second + 1), policy: bcPolicy(0, 0, time.Second, time.Minute), wantErr: true},
		{name: "Error: no Date", timing: noDate, policy: bcPolicy(0, 0, time.Minute, time.Minute), wantErr: true},
		{name: "Error: Date is not whole seconds", timing: sub, policy: bcPolicy(0, 0, time.Minute, time.Minute), wantErr: true},
		{name: "Error: answer before the send", timing: reversed, policy: bcPolicy(0, 0, time.Minute, time.Minute), wantErr: true},
		{name: "Error: request did not leave the process", timing: blob.Time{Sent: bcLocal, Received: bcLocal, Server: bcServer}, policy: bcPolicy(0, 0, time.Minute, time.Minute), wantErr: true},
		{name: "Error: no send instant", timing: blob.Time{Received: bcLocal, Server: bcServer, Dispatched: true}, policy: bcPolicy(0, 0, time.Minute, time.Minute), wantErr: true},
		{name: "Error: rate error of one", timing: bcTiming(0), policy: bcPolicy(1_000_000, 0, time.Minute, time.Minute), wantErr: true},
		{name: "Error: zero radius", timing: bcTiming(0), policy: bcPolicy(0, 0, 0, time.Minute), wantErr: true},
		{name: "Error: zero sample age", timing: bcTiming(0), policy: bcPolicy(0, 0, time.Minute, 0), wantErr: true},
		{name: "Error: negative server error", timing: bcTiming(0), policy: bcPolicy(0, -1, time.Minute, time.Minute), wantErr: true},
	}

	for _, test := range tests {
		got, err := calibrate(test.timing, test.policy)
		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestClockCalibrate(%s): got err == nil, want err != nil", test.name)
			continue
		case err != nil && !test.wantErr:
			t.Errorf("TestClockCalibrate(%s): got err == %s, want err == nil", test.name, err)
			continue
		case err != nil:
			continue
		}
		if !got.range_.Lo.Equal(test.lo) || !got.range_.Hi.Equal(test.hi) || !got.at.Equal(test.timing.Received) {
			t.Errorf("TestClockCalibrate(%s): got [%v, %v] at %v, want [%v, %v] at %v", test.name,
				got.range_.Lo, got.range_.Hi, got.at, test.lo, test.hi, test.timing.Received)
		}
	}
}

func TestClockProof(t *testing.T) {
	t.Parallel()
	// Each proof is sampled at bcLocal with the interval [bcServer, bcServer+1s].
	proof := func(ppm uint32, radius time.Duration) serverProof {
		t.Helper()
		p, err := calibrate(bcTiming(0), bcPolicy(ppm, 0, radius, 30*time.Second))
		if err != nil {
			t.Fatalf("TestClockProof: calibrate: %s", err)
		}
		return p
	}
	p := proof(1000, 10*time.Second)
	at20 := bcLocal.Add(20 * time.Second)
	// The 30 server seconds of sample age end at 29.97 local seconds.
	aged := bcLocal.Add(29_970_000_000)

	bounds := []struct {
		name    string
		now     time.Time
		lo, hi  time.Time
		wantErr bool
	}{
		{name: "Success: advanced by the asymmetric server elapsed bounds", now: at20,
			lo: bcServer.Add(19_980_019_980), hi: bcServer.Add(time.Second + 20_020_020_021)},
		{name: "Success: one nanosecond before the sample ages out", now: aged.Add(-1),
			lo: bcServer.Add(29_940_059_939), hi: bcServer.Add(time.Second + 29_999_999_999)},
		{name: "Error: sample aged out", now: aged, wantErr: true},
		{name: "Error: now before the sample", now: bcLocal.Add(-1), wantErr: true},
	}
	for _, test := range bounds {
		got, err := p.bounds(test.now)
		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestClockProof(%s): got err == nil, want err != nil", test.name)
			continue
		case err != nil && !test.wantErr:
			t.Errorf("TestClockProof(%s): got err == %s, want err == nil", test.name, err)
			continue
		case err != nil:
			continue
		}
		if !got.Lo.Equal(test.lo) || !got.Hi.Equal(test.hi) {
			t.Errorf("TestClockProof(%s): got [%v, %v], want [%v, %v]", test.name, got.Lo, got.Hi, test.lo, test.hi)
		}
	}

	hi := bcServer.Add(time.Second + 20_020_020_021)
	lo := bcServer.Add(19_980_019_980)
	checks := []struct {
		name    string
		expiry  time.Time
		usable  bool
		expired bool
	}{
		{name: "Success: expiry at Hi is not usable", expiry: hi},
		{name: "Success: expiry just past Hi is usable", expiry: hi.Add(1), usable: true},
		{name: "Success: expiry at Lo is not certainly expired", expiry: lo},
		{name: "Success: expiry just before Lo is expired", expiry: lo.Add(-1), expired: true},
	}
	for _, test := range checks {
		u, err := p.usable(at20, test.expiry)
		if err != nil || u != test.usable {
			t.Errorf("TestClockProof(%s): usable got %v, %v, want %v", test.name, u, err, test.usable)
		}
		x, err := p.expired(at20, test.expiry)
		if err != nil || x != test.expired {
			t.Errorf("TestClockProof(%s): expired got %v, %v, want %v", test.name, x, err, test.expired)
		}
	}
	if _, err := p.usable(aged, hi.Add(time.Hour)); err == nil {
		t.Errorf("TestClockProof(usable on an aged sample): got err == nil, want err != nil")
	}
	if _, err := p.expired(aged, lo.Add(-time.Hour)); err == nil {
		t.Errorf("TestClockProof(expired on an aged sample): got err == nil, want err != nil")
	}

	stops := []struct {
		name  string
		proof serverProof
		// expiry is the server expiry; want is the stop's local elapsed time since the sample.
		expiry time.Time
		want   time.Duration
		// limit names what ends usability at the stop: the expiry or an error from an aged or too wide interval.
		limit   string
		wantErr bool
	}{
		// 10 server seconds past the receipt's upper bound allow floor(10s*999000/1e6) local nanoseconds.
		{name: "Success: expiry stop", proof: p, expiry: bcServer.Add(11 * time.Second), want: 9_990_000_000, limit: "expiry"},
		{name: "Success: sample age stop", proof: p, expiry: bcServer.Add(time.Hour), want: 29_970_000_000, limit: "error"},
		// At 10% the width 1s+serverMax(e)-serverMin(e) first exceeds 2s one nanosecond after 4.95s.
		{name: "Success: uncertainty stop", proof: proof(100_000, time.Second), expiry: bcServer.Add(time.Hour), want: 4_950_000_001, limit: "error"},
		{name: "Success: an expiry at the receipt's upper bound supplies no authority", proof: p, expiry: bcServer.Add(time.Second), want: 0, limit: "expiry"},
		{name: "Error: an unrepresentable span fails closed", proof: p, expiry: time.Date(9999, 1, 1, 0, 0, 0, 0, time.UTC), wantErr: true},
	}
	for _, test := range stops {
		got, err := test.proof.localStop(bcLocal, test.expiry)
		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestClockProof(%s): got err == nil, want err != nil", test.name)
			continue
		case err != nil && !test.wantErr:
			t.Errorf("TestClockProof(%s): localStop: %s", test.name, err)
			continue
		case err != nil:
			continue
		}
		if e := got.Sub(bcLocal); e != test.want {
			t.Errorf("TestClockProof(%s): got stop at sample+%d, want sample+%d", test.name, e, test.want)
			continue
		}
		if test.want > 0 {
			before := got.Add(-1)
			if u, err := test.proof.usable(before, test.expiry); err != nil || !u {
				t.Errorf("TestClockProof(%s): just before the stop: got usable %v, %v, want usable", test.name, u, err)
			}
			if b, err := test.proof.bounds(before); err != nil || !b.Hi.Before(test.expiry) {
				t.Errorf("TestClockProof(%s): just before the stop: got Hi %v, %v, want before %v", test.name, b.Hi, err, test.expiry)
			}
		}
		u, err := test.proof.usable(got, test.expiry)
		switch {
		case test.limit == "expiry" && (err != nil || u):
			t.Errorf("TestClockProof(%s): at the stop: got usable %v, %v, want unusable", test.name, u, err)
		case test.limit == "error" && err == nil:
			t.Errorf("TestClockProof(%s): at the stop: got usable %v, want an aged or too wide interval", test.name, u)
		}
	}
	if _, err := p.localStop(bcLocal.Add(-1), bcServer.Add(time.Hour)); err == nil {
		t.Errorf("TestClockProof(localStop before the sample): got err == nil, want err != nil")
	}
}
