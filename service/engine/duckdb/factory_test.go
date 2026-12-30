package duckdb

import (
	"math"
	"testing"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/engine"
)

// TestFactoryConfiguration checks intrinsic limits, including subtraction at the signed byte boundary.
// Valid input is checked without entering the unimplemented native setup.
func TestFactoryConfiguration(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		edit    func(*NewArgs)
		wantErr bool
	}{
		{"Success: exact single-execution fit with multiple slots", nil, false},
		{"Error: one byte beyond usable capacity", func(a *NewArgs) { a.Limits.SpillBytes++ }, true},
		{"Error: negative total", func(a *NewArgs) { a.TemporaryTotalBytes = math.MinInt64 }, true},
		{"Error: headroom consumes the entire root", func(a *NewArgs) { a.TemporaryHeadroomBytes = a.TemporaryTotalBytes }, true},
		{"Error: missing concurrency", func(a *NewArgs) { a.Concurrency = 0 }, true},
		{"Error: NUL in root", func(a *NewArgs) { a.TemporaryRoot = "temp\x00root" }, true},
		{"Error: missing page ceiling", func(a *NewArgs) { a.Limits.PageBytes = 0 }, true},
	}
	for _, test := range tests {
		args := NewArgs{TemporaryRoot: "not-created", TemporaryTotalBytes: math.MaxInt64, TemporaryHeadroomBytes: 1,
			Concurrency: 2, Limits: engine.Limits{MemoryBytes: 1, SpillBytes: math.MaxInt64 - 1, Threads: 1, PageRows: 1, PageBytes: 1}}
		if test.edit != nil {
			test.edit(&args)
		}
		if err := args.validate(); (err != nil) != test.wantErr {
			t.Errorf("%s: %v", test.name, err)
		}
		if test.wantErr {
			if f, err := New(t.Context(), args); f != nil || err == nil {
				t.Fatalf("%s: returned factory %v, error %v", test.name, f, err)
			}
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if f, err := New(ctx, NewArgs{}); f != nil || err != ctx.Err() {
		t.Fatal("canceled construction must not reach configuration or native setup", f, err)
	}
}
