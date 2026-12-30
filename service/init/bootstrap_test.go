package goinit

import (
	"path/filepath"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// TestReaderSelection checks explicit policy selection. Conflicts must fail in actual startup even with a
// missing manifest, before configuration loading or publication of a transport.
func TestReaderSelection(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name      string
		selectors []func(InitArgs) InitArgs
		want      catalogReaderMode
		wantErr   bool
	}{
		{"Success: full is the default", nil, 0, false},
		{"Success: terminal policy repeated", []func(InitArgs) InitArgs{CatalogOnly, CatalogOnly}, terminalReader, false},
		{"Success: head policy repeated", []func(InitArgs) InitArgs{CatalogHeadObserver, CatalogHeadObserver}, headReader, false},
		{"Error: head policy after terminal", []func(InitArgs) InitArgs{CatalogOnly, CatalogHeadObserver}, 0, true},
		{"Error: terminal policy after head", []func(InitArgs) InitArgs{CatalogHeadObserver, CatalogOnly}, 0, true},
	} {
		args := Configure(InitArgs{}, filepath.Join(t.TempDir(), "missing"), "")
		for _, selectMode := range test.selectors {
			args = selectMode(args)
		}
		mode, err := readerMode(args)
		if mode != test.want || (err != nil) != test.wantErr {
			t.Fatal(test.name, mode, err)
		}
		if test.wantErr {
			// Operators must fix the ambiguous profile; this is not a storage/configuration read failure.
			if err := start(args); errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
				t.Fatal(test.name, err)
			}
		}
	}
}
