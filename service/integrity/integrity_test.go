package integrity_test

import (
	"testing"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/engine/duckdb"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/index"
	"github.com/element-of-surprise/iceflow/service/integrity"
	"github.com/element-of-surprise/iceflow/service/query/compile"
)

// TestValidatorNew checks that construction needs all declared resources but does not open or initialize them.
func TestValidatorNew(t *testing.T) {
	t.Parallel()
	valid := integrity.NewArgs{Compiler: &compile.Compiler{}, Engine: &duckdb.Factory{}, Indexes: &index.Manager{},
		Limits: integrity.Limits{Constraints: 1, Dependencies: 1, CascadeDepth: 1, CascadeRows: 1, CascadeBytes: 1, ScanBytes: 1}}
	tests := []struct {
		name    string
		edit    func(*integrity.NewArgs)
		wantErr bool
	}{
		{"Success: positive limits and borrowed clients", nil, false},
		{"Error: missing compiler", func(a *integrity.NewArgs) { a.Compiler = nil }, true},
		{"Error: typed nil engine", func(a *integrity.NewArgs) { a.Engine = (*duckdb.Factory)(nil) }, true},
		{"Error: missing index manager", func(a *integrity.NewArgs) { a.Indexes = nil }, true},
		{"Error: no constraint slots", func(a *integrity.NewArgs) { a.Limits.Constraints = 0 }, true},
		{"Error: negative dependency count", func(a *integrity.NewArgs) { a.Limits.Dependencies = -1 }, true},
		{"Error: no cascade depth", func(a *integrity.NewArgs) { a.Limits.CascadeDepth = 0 }, true},
		{"Error: no cascade rows", func(a *integrity.NewArgs) { a.Limits.CascadeRows = 0 }, true},
		{"Error: negative cascade bytes", func(a *integrity.NewArgs) { a.Limits.CascadeBytes = -1 }, true},
		{"Error: no scan bytes", func(a *integrity.NewArgs) { a.Limits.ScanBytes = 0 }, true},
	}
	for _, test := range tests {
		a := valid
		if test.edit != nil {
			test.edit(&a)
		}
		v, err := integrity.New(t.Context(), a)
		if (err != nil) != test.wantErr || (v == nil) != test.wantErr {
			t.Error(test.name, err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if v, err := integrity.New(ctx, valid); v != nil || !errors.Is(err, context.Canceled) {
		t.Fatal("canceled construction", err)
	}
}
