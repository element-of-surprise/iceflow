package tableio

import (
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/cache"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// TestTableIOProviders checks storage admission and cancellation precedence without performing Blob I/O.
func TestTableIOProviders(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		store    blob.Store
		canceled bool
		wantErr  bool
	}{
		{"Success: present store", &blob.Azure{}, false, false},
		{"Error: typed nil store", (*blob.Azure)(nil), false, true},
		{"Error: cancellation before provider validation", (*blob.Azure)(nil), true, true},
	}
	for _, test := range tests {
		ctx, cancel := context.WithCancel(t.Context())
		if test.canceled {
			cancel()
		}
		manager, managerErr := New(ctx, NewArgs{Store: test.store, Cache: &cache.Cache{}, UploadLimit: 1})
		resolver, resolverErr := NewClosureResolver(ctx, test.store, catalog.Scope{Account: "fixture", Container: "warehouse"})
		cancel()
		if (manager == nil) != test.wantErr || (resolver == nil) != test.wantErr {
			t.Fatalf("%s: manager present=%t, resolver present=%t", test.name, manager != nil, resolver != nil)
		}
		for _, err := range []error{managerErr, resolverErr} {
			if (err != nil) != test.wantErr || test.canceled && !errors.Is(err, context.Canceled) ||
				test.wantErr && !test.canceled && errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
				t.Errorf("%s: %v", test.name, err)
			}
		}
	}
}
