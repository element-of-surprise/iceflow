//go:build iceflow_local_demo

package catalog

import (
	"strings"
	"testing"

	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// TestLocalObjects checks that the local read view serves catalog and table readers every object except the
// canonical pool's records, which it reports as absent and omits from listings, and that it stays read-only.
func TestLocalObjects(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	scope := localScope()
	l := newLayout(scope)
	cell := canonicalPoolRoot + ".cells/" + strings.Repeat("e", 64) + ".pb"
	tests := []struct {
		name     string
		location string
		wantErr  errors.Type
	}{
		{name: "Success: a catalog object by relative name", location: currentName},
		{name: "Success: a catalog object by canonical location", location: l.location(currentName)},
		{name: "Success: a name that only begins with the reserved name", location: "dispatcher"},
		{name: "Error: the pool root by relative name", location: canonicalPoolRoot, wantErr: errors.TypeNotFound},
		{name: "Error: the pool root by canonical location", location: l.location(canonicalPoolRoot), wantErr: errors.TypeNotFound},
		{name: "Error: a pool cell by canonical location", location: l.location(cell), wantErr: errors.TypeNotFound},
		{name: "Error: a noncanonical location of the pool root", location: "az://warehouse/iceflow/dispatch%2Fpool", wantErr: errors.TypeInvalidArgument},
		{name: "Error: a location outside the scope", location: "az://warehouse/other/dispatch/pool", wantErr: errors.TypeInvalidArgument},
	}
	target, err := blob.NewLocal(ctx, scope.Container, scope.Prefix)
	if err != nil {
		t.Fatal(err)
	}
	w := target.Client()
	for _, rel := range []string{currentName, "dispatcher", canonicalPoolRoot, cell} {
		if err := putLocal(ctx, w, rel, []byte(rel)); err != nil {
			t.Fatal(err)
		}
	}
	view := (&LocalReads{target: target}).Objects()
	for _, test := range tests {
		obj, err := view.Get(ctx, test.location)
		if test.wantErr != 0 {
			if kindOf(err) != test.wantErr {
				t.Errorf("%s: got %v, want %v", test.name, err, test.wantErr)
			}
			continue
		}
		if err != nil {
			t.Errorf("%s: %v", test.name, err)
			continue
		}
		if err := obj.Body.Close(); err != nil {
			t.Errorf("%s: %v", test.name, err)
		}
	}
	var listed []string
	if err := view.List(ctx, "", func(info blob.ObjectInfo) error { listed = append(listed, info.Ref.Location); return nil }); err != nil {
		t.Fatal(err)
	}
	if want := []string{l.location(currentName), l.location("dispatcher")}; strings.Join(listed, ",") != strings.Join(want, ",") {
		t.Errorf("listing %v, want only %v", listed, want)
	}
	if err := putLocal(ctx, view, "catalog/other.pb", nil); kindOf(err) != errors.TypeUnsupportedOperation {
		t.Errorf("read view accepted a write: %v", err)
	}
}
