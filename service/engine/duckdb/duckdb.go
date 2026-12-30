// Package duckdb evaluates bounded source-free projections on a supplied database. Its service engine factory
// remains unimplemented pending the native lifecycle, input protection and resource gates.
package duckdb

import (
	"strings"
	"unicode/utf8"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/engine"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// NewArgs declares the requested factory-wide capacity and per-execution ceilings.
type NewArgs struct {
	// TemporaryRoot names the disposable storage root. Validation does not resolve or inspect it.
	TemporaryRoot string
	// Limits are the positive per-execution ceilings.
	Limits engine.Limits
	// Concurrency caps simultaneous executions; it does not reserve that many spill grants.
	Concurrency int
	// TemporaryTotalBytes and TemporaryHeadroomBytes are the shared disposable-root total and headroom policy given to
	// every disposable-storage owner, not per-owner partitions. Passing them neither enforces them nor implies a shared
	// reservation ledger.
	TemporaryTotalBytes    int64
	TemporaryHeadroomBytes int64
}

// validate checks intrinsic configuration without touching disk or opening a native connection.
func (a NewArgs) validate() error {
	if a.TemporaryRoot == "" || !utf8.ValidString(a.TemporaryRoot) || strings.IndexByte(a.TemporaryRoot, 0) >= 0 {
		return errors.New("DuckDB requires a nonempty UTF-8 disposable root without NUL")
	}
	l := a.Limits
	if a.Concurrency <= 0 || l.Threads <= 0 || l.MemoryBytes <= 0 || l.SpillBytes <= 0 || l.PageRows <= 0 || l.PageBytes <= 0 {
		return errors.New("DuckDB requires positive concurrency, thread, memory, spill and page ceilings")
	}
	if a.TemporaryHeadroomBytes <= 0 || a.TemporaryTotalBytes <= a.TemporaryHeadroomBytes ||
		l.SpillBytes > a.TemporaryTotalBytes-a.TemporaryHeadroomBytes {
		return errors.New("DuckDB spill must fit the declared disposable capacity after headroom")
	}
	return nil
}

type Factory struct{ args NewArgs }

// New refuses cancellation or invalid configuration before native or filesystem work.
// Construction from valid configuration remains unimplemented pending the native lifecycle gate.
func New(ctx context.Context, args NewArgs) (*Factory, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := args.validate(); err != nil {
		return nil, errors.ErrInvalidArgument(ctx, err)
	}
	panic("not implemented")
}
func (f *Factory) Open(ctx context.Context, args engine.OpenArgs) (engine.Session, error) {
	panic("not implemented")
}
func (f *Factory) Close(ctx context.Context) error { panic("not implemented") }
