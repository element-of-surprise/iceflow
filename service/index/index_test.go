package index

import (
	"testing"

	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/cache"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/tableio"
)

// TestIndexNew checks constructor admission independently of any stored descriptor, key binding or Blob access.
func TestIndexNew(t *testing.T) {
	t.Parallel()
	valid := NewArgs{Catalog: &catalog.Store{}, Tables: &tableio.Manager{}, Store: &blob.Azure{}, Cache: &cache.Cache{},
		MaximumRuns: 1, RunBytes: 128, KeyBytes: 16, CodecVersion: 1}
	tests := []struct {
		name    string
		edit    func(*NewArgs)
		wantErr bool
	}{
		{"Success: explicit v1 configuration", nil, false},
		{"Error: typed nil store", func(a *NewArgs) { a.Store = (*blob.Azure)(nil) }, true},
		{"Error: missing cache", func(a *NewArgs) { a.Cache = nil }, true},
		{"Error: missing catalog", func(a *NewArgs) { a.Catalog = nil }, true},
		{"Error: missing protected reader", func(a *NewArgs) { a.Tables = nil }, true},
		{"Error: no runs", func(a *NewArgs) { a.MaximumRuns = 0 }, true},
		{"Error: negative run bytes", func(a *NewArgs) { a.RunBytes = -1 }, true},
		{"Error: no key bytes", func(a *NewArgs) { a.KeyBytes = 0 }, true},
		{"Error: unspecified codec", func(a *NewArgs) { a.CodecVersion = 0 }, true},
		{"Error: unknown codec", func(a *NewArgs) { a.CodecVersion = 2 }, true},
	}
	for _, test := range tests {
		args := valid
		if test.edit != nil {
			test.edit(&args)
		}
		m, err := New(t.Context(), args)
		if (err != nil) != test.wantErr || (m == nil) != test.wantErr {
			t.Error(test.name, err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if m, err := New(ctx, valid); m != nil || !errors.Is(err, context.Canceled) {
		t.Fatal("canceled constructor", err)
	}
}
