package disk

import (
	"maps"
	"math"
	"testing"
	"time"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	sdk "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// valid declares a 100-byte quota with 10 fixed and 20 headroom bytes, leaving 70 reservable bytes.
var valid = Args{QuotaBytes: 100, FixedBytes: 10, HeadroomBytes: 20}

// TestNewMeter checks that a provider refusing either instrument prevents construction of a usable ledger.
func TestNewMeter(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name       string
		instrument string
		wantErr    bool
	}{
		{"Success: incompatible view targets an unrelated instrument", "unrelated", false},
		{"Error: refusal counter cannot register", "iceflow.disk.reservation_refusals", true},
		{"Error: reserved byte counter cannot register", "iceflow.disk.reserved_bytes", true},
	}
	for _, test := range tests {
		view := sdk.NewView(sdk.Instrument{Name: test.instrument}, sdk.Stream{Aggregation: sdk.AggregationLastValue{}})
		provider := sdk.NewMeterProvider(sdk.WithReader(sdk.NewManualReader()), sdk.WithView(view))
		ctx := context.SetMeterProvider(t.Context(), provider)
		t.Cleanup(func() {
			if err := provider.Shutdown(context.WithoutCancel(ctx)); err != nil {
				t.Error(err)
			}
		})
		l, err := New(ctx, valid)
		switch {
		case (err != nil) != test.wantErr:
			t.Errorf("%s: got %v, wantErr %t", test.name, err, test.wantErr)
		case err != nil:
			// A broken instrument is a setup failure, not pressure that a caller could relieve by releasing grants.
			if errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INTERNAL || l != (Ledger{}) {
				t.Errorf("%s: expected Internal and no ledger, got %v, %v", test.name, err, l)
			}
		case !reservable(ctx, l, 70):
			t.Errorf("%s: expected 70 reservable bytes", test.name)
		}
	}
}

// TestRefusalMetrics distinguishes requests that can never fit from contention that ends after a release.
// An impossible demand counts even after cancellation; a canceled demand that could fit is not contention.
// Neither a successful charge nor an invalid amount counts as pressure.
// Refused grants do not increase reserved bytes. Releasing a stale copy does not refund a replacement's charge
// in the meter or make any of its occupied capacity available to another caller.
// Two ledgers on the same meter contribute to one byte total without sharing their admission capacity.
func TestRefusalMetrics(t *testing.T) {
	t.Parallel()
	reader := sdk.NewManualReader()
	provider := sdk.NewMeterProvider(sdk.WithReader(reader))
	ctx := context.SetMeterProvider(t.Context(), provider)
	t.Cleanup(func() {
		if err := provider.Shutdown(context.WithoutCancel(ctx)); err != nil {
			t.Error(err)
		}
	})
	l, err := New(ctx, valid)
	if err != nil {
		t.Fatal(err)
	}
	held, err := l.Reserve(ctx, 70)
	if err != nil {
		t.Fatal(err)
	}
	peer, err := New(ctx, valid)
	if err != nil {
		t.Fatal(err)
	}
	other, err := peer.Reserve(ctx, 11)
	if err != nil {
		t.Fatal("full first ledger blocked an independent ledger", err)
	}
	done, cancel := context.WithCancel(ctx)
	cancel()
	for _, test := range []struct {
		name      string
		ctx       context.Context
		bytes     int64
		kind      pb.ErrorKind
		permanent bool
	}{
		{"Error: demand exceeds all reservable bytes", ctx, 71, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED, true},
		{"Error: otherwise admissible demand while held", ctx, 1, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED, false},
		{"Error: another caller refused while held", ctx, 2, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED, false},
		{"Error: canceled before accounting", done, 1, pb.ErrorKind_ERROR_KIND_CANCELED, false},
		{"Error: canceled call at exact capacity is not contention", done, 70, pb.ErrorKind_ERROR_KIND_CANCELED, false},
		{"Error: one byte over capacity cannot fit even after cancellation", done, 71, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED, true},
		{"Error: invalid amount", ctx, 0, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, true},
	} {
		grant, err := l.Reserve(test.ctx, test.bytes)
		d := errors.Details(err)
		if grant != (Reservation{}) || d.GetKind() != test.kind || d.GetPermanent() != test.permanent ||
			errors.Is(err, context.Canceled) != (test.kind == pb.ErrorKind_ERROR_KIND_CANCELED) {
			t.Fatalf("%s: grant %v, error %v", test.name, grant, err)
		}
	}
	checkBytes := func(want int64) {
		t.Helper()
		var data metricdata.ResourceMetrics
		if err := reader.Collect(ctx, &data); err != nil {
			t.Fatal(err)
		}
		for _, scope := range data.ScopeMetrics {
			for _, m := range scope.Metrics {
				if m.Name != "iceflow.disk.reserved_bytes" {
					continue
				}
				sum, ok := m.Data.(metricdata.Sum[int64])
				if !ok || sum.IsMonotonic || m.Unit != "By" || len(sum.DataPoints) != 1 ||
					sum.DataPoints[0].Attributes.Len() != 0 || sum.DataPoints[0].Value != want {
					t.Fatalf("reserved bytes: got %+v, want one unlabeled value %d", m, want)
				}
				return
			}
		}
		t.Fatal("reserved bytes not reported")
	}
	checkBytes(81)
	copyOfHeld := held
	if err := held.Release(done); err != nil {
		t.Fatal(err)
	}
	checkBytes(11)
	replacement, err := l.Reserve(ctx, 70)
	if err != nil {
		t.Fatal(err)
	}
	if err := copyOfHeld.Release(ctx); err != nil {
		t.Fatal(err)
	}
	grant, err := l.Reserve(ctx, 1)
	if d := errors.Details(err); grant != (Reservation{}) || d.GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED || d.GetPermanent() {
		t.Fatalf("stale release made replacement capacity available or changed the refusal: grant %v, error %v", grant, err)
	}
	checkBytes(81)
	if err := replacement.Release(ctx); err != nil {
		t.Fatal(err)
	}
	checkBytes(11)
	grant, err = l.Reserve(ctx, 70)
	if err != nil {
		t.Fatal("replacement release did not restore the whole capacity", err)
	}
	if err := grant.Release(ctx); err != nil {
		t.Fatal(err)
	}
	if err := other.Release(ctx); err != nil {
		t.Fatal(err)
	}
	checkBytes(0)
	var data metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &data); err != nil {
		t.Fatal(err)
	}
	got := map[string]int64{}
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != "iceflow.disk.reservation_refusals" {
				continue
			}
			sum, ok := m.Data.(metricdata.Sum[int64])
			if !ok || !sum.IsMonotonic || m.Unit != "{request}" {
				t.Fatal("expected a monotonic reservation refusal count")
			}
			for _, p := range sum.DataPoints {
				reason, ok := p.Attributes.Value("reason")
				if !ok || p.Attributes.Len() != 1 {
					t.Fatal("expected only a refusal reason", p.Attributes)
				}
				got[reason.AsString()] += p.Value
			}
		}
	}
	if !maps.Equal(got, map[string]int64{"capacity": 2, "in_use": 3}) {
		t.Fatalf("unexpected refusal counts: %v", got)
	}
}

// mustNew returns the Ledger that New constructs from a, failing the test if New fails.
func mustNew(t *testing.T, a Args) Ledger {
	t.Helper()
	l, err := New(t.Context(), a)
	if err != nil {
		t.Fatalf("New(%+v): %v", a, err)
	}
	return l
}

// reservable reports whether exactly free bytes of l are unreserved: a grant of free bytes succeeds when free is
// positive, and one more byte is then refused. It leaves the bytes it probes reserved, so it is a test's last use of l.
func reservable(ctx context.Context, l Ledger, free int64) bool {
	if free > 0 {
		if _, err := l.Reserve(ctx, free); err != nil {
			return false
		}
	}
	_, err := l.Reserve(ctx, 1)
	return err != nil
}

// TestNew checks that New accepts only Args leaving at least one reservable byte, without overflow near
// math.MaxInt64, and that its Ledger can reserve exactly the quota less the fixed overhead and headroom.
func TestNew(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		args     Args
		wantFree int64
		wantErr  bool
	}{
		{name: "Success: fixed overhead and headroom excluded", args: valid, wantFree: 70},
		{name: "Success: zero fixed overhead", args: Args{QuotaBytes: 100, HeadroomBytes: 20}, wantFree: 80},
		{name: "Success: one reservable byte", args: Args{QuotaBytes: 100, FixedBytes: 79, HeadroomBytes: 20}, wantFree: 1},
		{name: "Success: largest capacity", args: Args{QuotaBytes: math.MaxInt64, HeadroomBytes: 1}, wantFree: math.MaxInt64 - 1},
		{
			name:     "Success: one reservable byte of the largest quota",
			args:     Args{QuotaBytes: math.MaxInt64, FixedBytes: math.MaxInt64 - 2, HeadroomBytes: 1},
			wantFree: 1,
		},
		{name: "Error: zero quota", args: Args{FixedBytes: 10, HeadroomBytes: 20}, wantErr: true},
		{name: "Error: negative quota", args: Args{QuotaBytes: -1, FixedBytes: 10, HeadroomBytes: 20}, wantErr: true},
		{name: "Error: zero headroom", args: Args{QuotaBytes: 100, FixedBytes: 10}, wantErr: true},
		{name: "Error: negative headroom", args: Args{QuotaBytes: 100, FixedBytes: 10, HeadroomBytes: -1}, wantErr: true},
		{name: "Error: negative fixed overhead", args: Args{QuotaBytes: 100, FixedBytes: -1, HeadroomBytes: 20}, wantErr: true},
		{name: "Error: nothing reservable", args: Args{QuotaBytes: 100, FixedBytes: 80, HeadroomBytes: 20}, wantErr: true},
		{name: "Error: headroom fills quota", args: Args{QuotaBytes: 100, HeadroomBytes: 100}, wantErr: true},
		{
			name:    "Error: overflowing fixed overhead",
			args:    Args{QuotaBytes: 100, FixedBytes: math.MaxInt64, HeadroomBytes: 20},
			wantErr: true,
		},
		{
			name:    "Error: overflowing headroom",
			args:    Args{QuotaBytes: 100, FixedBytes: 10, HeadroomBytes: math.MaxInt64},
			wantErr: true,
		},
		{
			name:    "Error: nothing reservable of the largest quota",
			args:    Args{QuotaBytes: math.MaxInt64, FixedBytes: math.MaxInt64 - 1, HeadroomBytes: 1},
			wantErr: true,
		},
		{
			name:    "Error: overflowing sum with the largest quota",
			args:    Args{QuotaBytes: math.MaxInt64, FixedBytes: math.MaxInt64, HeadroomBytes: 1},
			wantErr: true,
		},
	}
	for _, test := range tests {
		l, err := New(t.Context(), test.args)
		switch {
		case (err != nil) != test.wantErr:
			t.Errorf("TestNew(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		case err != nil:
			// New documents a permanent InvalidArgument error. No caller branches on it: the assertion protects New's
			// documented contract.
			d := errors.Details(err)
			if d.GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT || !d.GetPermanent() || l != (Ledger{}) {
				t.Errorf("TestNew(%s): got kind %v permanent %t ledger %v", test.name, d.GetKind(), d.GetPermanent(), l)
			}
		case !reservable(t.Context(), l, test.wantFree):
			t.Errorf("TestNew(%s): ledger does not have exactly %d free bytes", test.name, test.wantFree)
		}
	}
}

// TestReserve checks that a grant made through any copy of a Ledger consumes capacity for every copy, that a failed
// attempt charges nothing, and that a grant stands after its context ends.
func TestReserve(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		args     Args
		held     []int64
		zero     bool
		canceled bool
		expired  bool
		bytes    int64
		wantFree int64
		wantErr  bool
	}{
		{name: "Success: within capacity", args: valid, bytes: 30, wantFree: 40},
		{name: "Success: exactly the free remainder", args: valid, held: []int64{50}, bytes: 20, wantFree: 0},
		{name: "Success: whole capacity", args: valid, bytes: 70, wantFree: 0},
		{
			name:  "Success: largest capacity",
			args:  Args{QuotaBytes: math.MaxInt64, HeadroomBytes: 1},
			bytes: math.MaxInt64 - 1,
		},
		{
			name:  "Success: last byte beside the largest grant",
			args:  Args{QuotaBytes: math.MaxInt64, HeadroomBytes: 1},
			held:  []int64{math.MaxInt64 - 2},
			bytes: 1,
		},
		{name: "Error: zero Ledger", args: valid, zero: true, bytes: 30, wantFree: 70, wantErr: true},
		{name: "Error: zero bytes", args: valid, wantFree: 70, wantErr: true},
		{name: "Error: negative bytes", args: valid, bytes: -1, wantFree: 70, wantErr: true},
		{name: "Error: larger than capacity", args: valid, bytes: 71, wantFree: 70, wantErr: true},
		{
			name:     "Error: largest demand beside a grant",
			args:     valid,
			held:     []int64{50},
			bytes:    math.MaxInt64,
			wantFree: 20,
			wantErr:  true,
		},
		{name: "Error: more than the free remainder", args: valid, held: []int64{50}, bytes: 21, wantFree: 20, wantErr: true},
		{
			name:     "Error: whole largest capacity beside the largest grant",
			args:     Args{QuotaBytes: math.MaxInt64, HeadroomBytes: 1},
			held:     []int64{math.MaxInt64 - 2},
			bytes:    math.MaxInt64 - 1,
			wantFree: 1,
			wantErr:  true,
		},
		{name: "Error: canceled context", args: valid, canceled: true, bytes: 30, wantFree: 70, wantErr: true},
		{name: "Error: expired deadline", args: valid, expired: true, bytes: 30, wantFree: 70, wantErr: true},
	}
	for _, test := range tests {
		l := mustNew(t, test.args)
		other := l
		for _, bytes := range test.held {
			if _, err := other.Reserve(t.Context(), bytes); err != nil {
				t.Fatalf("TestReserve(%s): holding %d bytes: %v", test.name, bytes, err)
			}
		}
		if test.zero {
			l = Ledger{}
		}
		deadline := time.Now().Add(time.Hour)
		if test.expired {
			deadline = time.Now().Add(-time.Hour)
		}
		ctx, cancel := context.WithDeadline(t.Context(), deadline)
		if test.canceled {
			cancel()
		}
		r, err := l.Reserve(ctx, test.bytes)
		cancel()
		switch {
		case (err != nil) != test.wantErr:
			t.Errorf("TestReserve(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		case (err != nil) != (r == Reservation{}):
			t.Errorf("TestReserve(%s): got reservation %v with err == %v", test.name, r, err)
		}
		if !reservable(t.Context(), other, test.wantFree) {
			t.Errorf("TestReserve(%s): ledger does not have exactly %d free bytes", test.name, test.wantFree)
		}
	}
}

// TestRelease checks that releasing a Reservation through any of its copies, even with a canceled context, credits its
// charge back exactly once.
func TestRelease(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		releases []int
		zero     bool
		canceled bool
		wantFree int64
		wantErr  bool
	}{
		{name: "Success: release credits the charge", releases: []int{0}, wantFree: 50},
		{name: "Success: canceled context", releases: []int{0}, canceled: true, wantFree: 50},
		{name: "Success: repeated releases through copies", releases: []int{0, 0, 0}, wantFree: 50},
		{name: "Success: every grant released", releases: []int{0, 1}, wantFree: 70},
		{name: "Error: zero Reservation", releases: []int{0}, zero: true, wantFree: 20, wantErr: true},
	}
	for _, test := range tests {
		l := mustNew(t, valid)
		var held []Reservation
		for _, bytes := range []int64{30, 20} {
			r, err := l.Reserve(t.Context(), bytes)
			if err != nil {
				t.Fatalf("TestRelease(%s): reserving %d bytes: %v", test.name, bytes, err)
			}
			held = append(held, r)
		}
		ctx, cancel := context.WithCancel(t.Context())
		if test.canceled {
			cancel()
		}
		var err error
		for _, i := range test.releases {
			r := held[i]
			if test.zero {
				r = Reservation{}
			}
			err = errors.Join(err, r.Release(ctx))
		}
		cancel()
		if (err != nil) != test.wantErr {
			t.Errorf("TestRelease(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		}
		if !reservable(t.Context(), l, test.wantFree) {
			t.Errorf("TestRelease(%s): ledger does not have exactly %d free bytes", test.name, test.wantFree)
		}
	}
}

// TestReserveConcurrent checks that concurrent grants through copies of one Ledger never exceed its capacity and that
// concurrent releases through copies of held Reservations credit back exactly their original charges. A demand
// larger than the remaining fragment must return no grant without consuming the fragment. For competing unequal
// demands, the winner order is unspecified; every refused demand must exceed the actual unspent remainder if
// no grants were released during admission.
func TestReserveConcurrent(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name        string
		held        []int64
		copies      int
		reservers   int
		demand      int64
		alternate   int64
		wantGranted int64
		wantFree    int64
	}{
		{name: "Success: grants stop at capacity", reservers: 100, demand: 1, wantGranted: 70},
		{name: "Success: nine-byte grants leave seven bytes usable", reservers: 20, demand: 9, wantGranted: 63, wantFree: 7},
		{name: "Success: competing nine and eleven byte grants preserve the exact remainder", reservers: 20, demand: 9, alternate: 11},
		{name: "Success: racing releases credit each charge once", held: []int64{10, 20, 30}, copies: 8, wantFree: 70},
		{
			name:        "Success: grants race releases",
			held:        []int64{10, 20, 30},
			copies:      4,
			reservers:   10,
			demand:      1,
			wantGranted: 10,
			wantFree:    60,
		},
	}
	for _, test := range tests {
		l := mustNew(t, valid)
		var held []Reservation
		for _, bytes := range test.held {
			r, err := l.Reserve(t.Context(), bytes)
			if err != nil {
				t.Fatalf("TestReserveConcurrent(%s): holding %d bytes: %v", test.name, bytes, err)
			}
			held = append(held, r)
		}
		granted := make([]bool, test.reservers)
		demands := make([]int64, test.reservers)
		g := context.Pool(t.Context()).Group()
		for i := range test.reservers {
			other := l
			demand := test.demand
			if test.alternate != 0 && i%2 != 0 {
				demand = test.alternate
			}
			demands[i] = demand
			g.Go(t.Context(), func(ctx context.Context) error {
				r, err := other.Reserve(ctx, demand)
				if (r == Reservation{}) != (err != nil) {
					return errors.New("reservation and refusal disagree")
				}
				if err != nil && (errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED || errors.Is(err, errors.ErrPermanent)) {
					return err
				}
				granted[i] = err == nil
				return nil
			})
		}
		for _, r := range held {
			for range test.copies {
				other := r
				g.Go(t.Context(), func(ctx context.Context) error {
					return other.Release(ctx)
				})
			}
		}
		if err := g.Wait(t.Context()); err != nil {
			t.Errorf("TestReserveConcurrent(%s): %v", test.name, err)
		}
		var got int64
		for i, ok := range granted {
			if ok {
				got += demands[i]
			}
		}
		wantFree := test.wantFree
		if test.alternate != 0 {
			wantFree = valid.QuotaBytes - valid.FixedBytes - valid.HeadroomBytes - got
			if wantFree < 0 {
				t.Fatalf("%s: granted %d bytes beyond capacity", test.name, -wantFree)
			}
			for i, ok := range granted {
				if !ok && demands[i] <= wantFree {
					t.Fatalf("%s: refused %d bytes despite %d left after all grants", test.name, demands[i], wantFree)
				}
			}
		} else if got != test.wantGranted {
			t.Errorf("TestReserveConcurrent(%s): got %d bytes granted, want %d", test.name, got, test.wantGranted)
		}
		if !reservable(t.Context(), l, wantFree) {
			t.Errorf("TestReserveConcurrent(%s): ledger does not have exactly %d free bytes", test.name, wantFree)
		}
	}
}
