package service

import (
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// TestCatalogOnlyRefusals checks every non-metadata entry point against an open catalog-only application with no
// backend for that operation. Each must return UnsupportedOperation rather than attempt work or dereference nil.
func TestCatalogOnlyRefusals(t *testing.T) {
	t.Parallel()
	a := &Application{catalogOnly: true, life: lifecycle{open: true}}
	for _, test := range entries {
		switch test.name {
		case "ListTables", "InspectSnapshot", "InspectAccess", "ResolveOwner", "GetGrants", "GetTransactionOutcome":
			continue
		}
		if err := test.call(t.Context(), a); err == nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION {
			t.Errorf("%s: got %v, want unsupported", test.name, err)
		}
	}
	if err := a.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
}
