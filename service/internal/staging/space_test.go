package staging

import (
	"math"
	"math/bits"
	"slices"
	"syscall"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/gostdlib/base/values/sizes"
)

// fakeSource is a [source] whose open, query and close report scheduled outcomes without touching the filesystem and
// which records the calls that reach it. Each test row uses its own fakeSource, whose open is the row's opener.
type fakeSource struct {
	// openErr, unless nil, refuses the open with it.
	openErr error
	// cancel, unless nil, is called by a successful open, so that the observation's context ends after the open.
	cancel context.CancelFunc
	// raw is the report of every query that statErr does not fail.
	raw report
	// statErr, unless nil, fails every query with it.
	statErr error
	// closeErr is the error of every close.
	closeErr error
	// opened records the directory that the last open received.
	opened string
	// calls records the name of each call that reached the fakeSource, in order.
	calls []string
}

// FuzzReportSpace checks byte conversion against full-width products, including products that would wrap to a small
// positive int64. Invalid reports must not return even the smaller counts that individually fit.
func FuzzReportSpace(f *testing.F) {
	f.Add(int64(3), uint64(math.MaxInt64/3), uint64(11), uint64(7))
	f.Add(int64(3), uint64(math.MaxInt64/3+1), uint64(11), uint64(7))
	f.Add(int64(2), uint64(1)<<63+1, uint64(11), uint64(7))
	f.Add(int64(math.MaxInt64), uint64(1), uint64(1), uint64(0))
	f.Add(int64(0), uint64(0), uint64(0), uint64(0))
	f.Add(int64(-1), uint64(1), uint64(1), uint64(1))
	f.Add(int64(1), uint64(1), uint64(0), uint64(math.MaxUint64))
	f.Fuzz(func(t *testing.T, unit int64, total, free, available uint64) {
		valid := unit > 0 && available <= free && free <= total
		var want Space
		for _, counter := range []struct {
			blocks uint64
			bytes  *int64
		}{{total, &want.TotalBytes}, {free, &want.FreeBytes}, {available, &want.AvailableBytes}} {
			hi, lo := bits.Mul64(uint64(unit), counter.blocks)
			valid = valid && hi == 0 && lo <= math.MaxInt64
			*counter.bytes = int64(lo)
		}
		if !valid {
			want = Space{}
		}
		got, err := (report{unit: unit, total: total, free: free, available: available}).space()
		if (err == nil) != valid || got != want {
			t.Fatalf("unit %d, blocks (%d,%d,%d): got %+v, %v; want %+v, valid=%t", unit, total, free, available, got, err, want, valid)
		}
	})
}

// open records an open of directory and refuses it with openErr, unless that is nil, returning a nil source. Otherwise
// it calls cancel, unless that is nil, and returns s.
func (s *fakeSource) open(directory string) (source, error) {
	s.calls = append(s.calls, "open")
	s.opened = directory
	if s.openErr != nil {
		return nil, s.openErr
	}
	if s.cancel != nil {
		s.cancel()
	}
	return s, nil
}

// statfs records the query and returns raw, or statErr unless that is nil.
func (s *fakeSource) statfs() (report, error) {
	s.calls = append(s.calls, "statfs")
	if s.statErr != nil {
		return report{}, s.statErr
	}
	return s.raw, nil
}

// Close records the close and returns closeErr.
func (s *fakeSource) Close() error {
	s.calls = append(s.calls, "close")
	return s.closeErr
}

// TestObserveSpace checks ObserveSpace's lifecycle through observe over a fakeSource: that it opens the directory as
// written, queries it once and converts the report, closing the opened source exactly once, also when the context ends
// after the open; that invalid directories and done contexts open nothing; and that every error, including a failed
// close after a successful query, returns the zero Space and keeps the failures that caused it. A failed close
// does not mask an unsupported query or an unrepresentable byte count.
func TestObserveSpace(t *testing.T) {
	t.Parallel()
	queried := []string{"open", "statfs", "close"}
	blocks := report{unit: 4 * sizes.KiB, total: 1000, free: 600, available: 500}
	counted := Space{TotalBytes: 1000 * 4 * sizes.KiB, FreeBytes: 600 * 4 * sizes.KiB, AvailableBytes: 500 * 4 * sizes.KiB}
	tests := []struct {
		name            string
		dir             string
		ended           bool
		expired         bool
		cancelAfterOpen bool
		openErr         error
		raw             report
		statErr         error
		closeErr        error
		want            Space
		wantCalls       []string
		wantCauses      []error
		unsupported     bool
		wantErr         bool
	}{
		{name: "Success: 4 KiB blocks", dir: "/a/dir", raw: blocks, want: counted, wantCalls: queried},
		{name: "Success: zero space", dir: "/a/dir", raw: report{unit: 4 * sizes.KiB}, wantCalls: queried},
		{name: "Success: unclean path used as written", dir: "/a/./dir/", raw: blocks, want: counted, wantCalls: queried},
		{
			name:            "Success: context canceled after the open",
			dir:             "/a/dir",
			cancelAfterOpen: true,
			raw:             blocks,
			want:            counted,
			wantCalls:       queried,
		},
		{name: "Error: empty directory", wantErr: true},
		{name: "Error: relative directory", dir: "a/dir", wantErr: true},
		{name: "Error: invalid UTF-8", dir: "/a/dir/\xff", wantErr: true},
		{name: "Error: NUL byte", dir: "/a/\x00dir", wantErr: true},
		{name: "Error: canceled context", dir: "/a/dir", ended: true, wantCauses: []error{context.Canceled}, wantErr: true},
		{
			name:       "Error: expired context",
			dir:        "/a/dir",
			ended:      true,
			expired:    true,
			wantCauses: []error{context.DeadlineExceeded},
			wantErr:    true,
		},
		{name: "Error: open failure", dir: "/a/dir", openErr: eio, wantCalls: []string{"open"}, wantCauses: []error{eio}, wantErr: true},
		{name: "Error: query failure", dir: "/a/dir", statErr: eio, wantCalls: queried, wantCauses: []error{eio}, wantErr: true},
		{name: "Error: unusable report", dir: "/a/dir", raw: report{total: 1000}, wantCalls: queried, wantErr: true},
		{
			name: "Error: kernel counter overflow and close failure", dir: "/a/dir", statErr: syscall.EOVERFLOW, closeErr: busy,
			wantCalls: queried, wantCauses: []error{syscall.EOVERFLOW, busy}, unsupported: true, wantErr: true,
		},
		{
			name: "Error: converted byte count overflow and close failure", dir: "/a/dir",
			raw: report{unit: 2, total: math.MaxInt64/2 + 1, free: 2, available: 1}, closeErr: busy,
			wantCalls: queried, wantCauses: []error{busy}, unsupported: true, wantErr: true,
		},
		{
			name:       "Error: close failure after a successful query",
			dir:        "/a/dir",
			raw:        blocks,
			closeErr:   busy,
			wantCalls:  queried,
			wantCauses: []error{busy},
			wantErr:    true,
		},
		{
			name:       "Error: query and close failures",
			dir:        "/a/dir",
			statErr:    eio,
			closeErr:   busy,
			wantCalls:  queried,
			wantCauses: []error{eio, busy},
			wantErr:    true,
		},
	}
	for _, test := range tests {
		ctx := t.Context()
		if test.ended {
			ctx = ended(ctx, test.expired)
		}
		src := &fakeSource{openErr: test.openErr, raw: test.raw, statErr: test.statErr, closeErr: test.closeErr}
		if test.cancelAfterOpen {
			ctx, src.cancel = context.WithCancel(ctx)
		}

		got, err := observe(ctx, test.dir, src.open)
		if (err != nil) != test.wantErr {
			t.Errorf("TestObserveSpace(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		}
		if got != test.want {
			t.Errorf("TestObserveSpace(%s): got %+v, want %+v", test.name, got, test.want)
		}
		if test.unsupported {
			// Callers must distinguish unusable counters from a transient observation failure.
			d := errors.Details(err)
			if d.GetKind() != pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION || !d.GetPermanent() || !errors.Is(err, errors.ErrUnsupported) {
				t.Errorf("TestObserveSpace(%s): expected permanent unsupported observation, got %v", test.name, err)
			}
		}
		// ObserveSpace documents that it keeps a done context's error, the failure of its open or query and the failure
		// of its close, both when both fail; this protects those reports, not a classification.
		for _, cause := range test.wantCauses {
			if !errors.Is(err, cause) {
				t.Errorf("TestObserveSpace(%s): got err == %v, want it to report %v", test.name, err, cause)
			}
		}
		if !slices.Equal(src.calls, test.wantCalls) {
			t.Errorf("TestObserveSpace(%s): got calls %v, want %v", test.name, src.calls, test.wantCalls)
		}
		if src.calls != nil && src.opened != test.dir {
			t.Errorf("TestObserveSpace(%s): got an open of %q, want %q as written", test.name, src.opened, test.dir)
		}
		if test.cancelAfterOpen && ctx.Err() == nil {
			t.Errorf("TestObserveSpace(%s): the context did not end after the open", test.name)
		}
	}
}

// TestReportSpace checks that a report converts to exact byte counts in its own unit, including zero counts and the
// largest that fit an int64, and that a unit that is not positive, an unknown count, a free or available count above
// the count that bounds it and a product past an int64 are refused rather than clamped, wrapped or substituted.
func TestReportSpace(t *testing.T) {
	t.Parallel()
	// most is the largest count of 4 KiB blocks whose byte count fits an int64.
	const most = math.MaxInt64 / (4 * sizes.KiB)
	tests := []struct {
		name    string
		raw     report
		want    Space
		wantErr bool
	}{
		{
			name: "Success: one-byte unit",
			raw:  report{unit: 1, total: 7, free: 5, available: 3},
			want: Space{TotalBytes: 7, FreeBytes: 5, AvailableBytes: 3},
		},
		{
			name: "Success: 4 KiB unit with nothing available",
			raw:  report{unit: 4 * sizes.KiB, total: 10, free: 2},
			want: Space{TotalBytes: 10 * 4 * sizes.KiB, FreeBytes: 2 * 4 * sizes.KiB},
		},
		{name: "Success: zero space", raw: report{unit: sizes.MiB}},
		{
			name: "Success: int64 boundary in bytes",
			raw:  report{unit: 1, total: math.MaxInt64, free: math.MaxInt64, available: math.MaxInt64},
			want: Space{TotalBytes: math.MaxInt64, FreeBytes: math.MaxInt64, AvailableBytes: math.MaxInt64},
		},
		{
			name: "Success: int64 boundary in 4 KiB blocks",
			raw:  report{unit: 4 * sizes.KiB, total: most, free: most, available: most},
			want: Space{TotalBytes: most * 4 * sizes.KiB, FreeBytes: most * 4 * sizes.KiB, AvailableBytes: most * 4 * sizes.KiB},
		},
		{name: "Error: one byte past int64", raw: report{unit: 1, total: math.MaxInt64 + 1}, wantErr: true},
		{name: "Error: one 4 KiB block past int64", raw: report{unit: 4 * sizes.KiB, total: most + 1}, wantErr: true},
		{
			name:    "Error: unknown counts",
			raw:     report{unit: 1, total: math.MaxUint64, free: math.MaxUint64, available: math.MaxUint64},
			wantErr: true,
		},
		{name: "Error: zero unit", raw: report{total: 1, free: 1, available: 1}, wantErr: true},
		{name: "Error: negative unit", raw: report{unit: -4 * sizes.KiB, total: 1, free: 1, available: 1}, wantErr: true},
		{name: "Error: more free than total", raw: report{unit: 1, total: 1, free: 2, available: 1}, wantErr: true},
		{name: "Error: more available than free", raw: report{unit: 1, total: 2, free: 1, available: 2}, wantErr: true},
	}
	for _, test := range tests {
		got, err := test.raw.space()
		if (err != nil) != test.wantErr {
			t.Errorf("TestReportSpace(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		}
		if got != test.want {
			t.Errorf("TestReportSpace(%s): got %+v, want %+v", test.name, got, test.want)
		}
	}
}
