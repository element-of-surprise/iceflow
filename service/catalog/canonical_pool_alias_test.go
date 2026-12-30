package catalog

import (
	"strings"
	"testing"
)

// TestCanonicalPoolAliases checks that canonical construction excludes nested counted or managed layouts and the
// outer view still hides their physical provider names if a noncanonical client created them.
func TestCanonicalPoolAliases(t *testing.T) {
	t.Parallel()
	hex := strings.Repeat("e", 64)
	attempt := "tables/ns/name/attempts/" + hex + "/1"
	tests := []struct {
		name  string
		inner string
	}{
		{name: "Success: nested in a table namespace", inner: "tables/ns"},
		{name: "Success: nested in a table's attempts", inner: "tables/ns/name/attempts/" + hex},
		{name: "Success: nested in a table attempt", inner: attempt},
		{name: "Success: nested in a data directory", inner: attempt + "/data"},
		{name: "Success: nested in a metadata directory", inner: attempt + "/metadata"},
		{name: "Success: nested where the reserved name would be a constraint ID", inner: attempt + "/indexes"},
		{name: "Success: nested in a constraint directory", inner: attempt + "/indexes/pool.cells"},
		{name: "Success: nested in a transaction's attempts", inner: "transactions/" + hex + "/attempts"},
		{name: "Success: nested in a transaction attempt", inner: "transactions/" + hex + "/attempts/1"},
		{name: "Success: nested in the catalog prefix", inner: "catalog"},
	}
	outer := Scope{Account: "iceflowacct", Container: "iceflow", Prefix: "cat"}
	cell := canonicalPoolRoot + ".cells/" + hex + ".pb"
	for _, test := range tests {
		inner := outer
		inner.Prefix += "/" + test.inner
		if err := canonicalTopology(inner); err == nil {
			t.Errorf("%s: overlapping scope accepted", test.name)
		}
		for _, rel := range [...]string{canonicalPoolRoot, cell} {
			o, ok := newLayout(outer).relative(newLayout(inner).location(rel))
			if !ok {
				t.Fatalf("%s: nested provider name %q is not beneath the outer scope", test.name, rel)
			}
			_, managed := managedRole(o)
			_, _, result := resultOf(o)
			if managed || result || o == canonicalPoolRoot || strings.HasPrefix(o, canonicalPoolRoot+".cells/") {
				t.Errorf("%s: outer scope aliases nested provider name %q", test.name, o)
			}
			if !providerName(o) {
				t.Errorf("%s: outer view exposes nested provider name %q", test.name, o)
			}
		}
	}
}

// TestCanonicalProviderNames checks that the view hides exactly a pool's own provider records among the names the pool
// and its attachments address, so that no canonical target read, write or lease is refused as a provider name.
func TestCanonicalProviderNames(t *testing.T) {
	t.Parallel()
	hex := strings.Repeat("e", 64)
	attempt := "tables/ns/name/attempts/" + hex + "/1/"
	tests := []struct {
		name     string
		rel      string
		provider bool
	}{
		{name: "Success: a managed data file", rel: attempt + "data/" + hex + ".parquet"},
		{name: "Success: an index run under a constraint named like a cell directory", rel: attempt + "indexes/pool.cells/" + hex + ".sst"},
		{name: "Success: a table namespace and name equal to the reserved names", rel: "tables/dispatch/pool/attempts/" + hex + "/1/data/x.parquet"},
		{name: "Success: a sibling of a nested pool root", rel: "tables/ns/dispatch/pools"},
		{name: "Success: a deeper name beneath a nested cell directory", rel: "tables/ns/dispatch/pool.cells/a/b.pb"},
		{name: "Error: the reserved namespace itself", rel: canonicalDispatchName, provider: true},
		{name: "Error: the pool root", rel: canonicalPoolRoot, provider: true},
		{name: "Error: a pool cell", rel: canonicalPoolRoot + ".cells/" + hex + ".pb", provider: true},
		{name: "Error: a nested pool root", rel: "tables/ns/" + canonicalPoolRoot, provider: true},
		{name: "Error: a nested pool cell", rel: "tables/ns/" + canonicalPoolRoot + ".cells/" + hex + ".pb", provider: true},
	}
	for _, test := range tests {
		if got := providerName(test.rel); got != test.provider {
			t.Errorf("%s: providerName(%q) = %t", test.name, test.rel, got)
		}
	}
	scope := Scope{Account: "iceflowacct", Container: "iceflow", Prefix: "cat"}
	for i, loc := range canonicalLocations(scope) {
		rel, ok := newLayout(scope).relative(loc)
		if !ok || providerName(rel) != (i < 2) {
			t.Errorf("canonical name %q: provider %t, want %t", rel, providerName(rel), i < 2)
		}
	}
}
