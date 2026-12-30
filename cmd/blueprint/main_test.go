package main

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func fixture(t *testing.T) (*report, string, manifest) {
	t.Helper()
	root, err := filepath.Abs("testdata/usage")
	if err != nil {
		t.Fatal(err)
	}
	m := manifest{
		Version: 1, Module: "example.test/usage",
		FrameworkFiles: map[string]string{"consumer/framework.go": "Simulated framework code for this accounting fixture."},
	}
	r, err := analyze(t.Context(), root, m)
	if err != nil {
		t.Fatal(err)
	}
	return r, root, m
}

func TestAnalyze(t *testing.T) {
	t.Parallel()
	r, _, _ := fixture(t)
	tests := []struct {
		name       string
		id         string
		production bool
		test       bool
		dispatch   bool
	}{
		{name: "Success: real consumer", id: "api.Used", production: true},
		{name: "Success: test reference stays separate", id: "api.TestOnly", test: true},
		{name: "Success: blank reference is ignored", id: "api.BlankOnly"},
		{name: "Success: framework call is excluded", id: "api.FrameworkOnly"},
		{name: "Success: identical spelling does not match", id: "api.Unused"},
		{name: "Success: concrete implementation has interface dispatch", id: "api.Implementation.Apply", dispatch: true},
	}
	for _, test := range tests {
		value := r.types[test.id]
		if value == nil {
			t.Fatalf("%s: symbol is missing", test.name)
		}
		if (len(value.Production) != 0) != test.production || (len(value.Tests) != 0) != test.test {
			t.Errorf("%s: production=%v tests=%v", test.name, value.Production, value.Tests)
		}
		if (len(value.Dispatch) != 0) != test.dispatch {
			t.Errorf("%s: dispatch=%v", test.name, value.Dispatch)
		}
	}
	if !slices.Contains(r.Unused, "api.TestOnly") || !slices.Contains(r.Unused, "api.BlankOnly") {
		t.Fatal("non-production references inflated usage coverage")
	}
}

func TestReconcile(t *testing.T) {
	t.Parallel()
	r, _, m := fixture(t)
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "DESIGN.md"), []byte("# Design\n\n## API\n"), 0600); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name      string
		apis      []string
		consumers []string
		external  map[string]string
		test      string
		heading   string
		wantErr   bool
	}{
		{name: "Success: linked design, API, consumer, and test", apis: []string{"Used"}, consumers: []string{"consumer"}, test: "api.TestOnly", heading: "API"},
		{
			name: "Success: external clients have explicit roles for every API root",
			apis: []string{"Used", "TestOnly"}, heading: "API",
			external: map[string]string{"api.Used": "External Go client entry.", "api.TestOnly": "External Go client operation."},
		},
		{
			name: "Error: one external API root has no documented role",
			apis: []string{"Used", "TestOnly"}, heading: "API", wantErr: true,
			external: map[string]string{"api.Used": "External Go client entry."},
		},
		{name: "Error: neither a planned consumer nor an external role", apis: []string{"Used"}, heading: "API", wantErr: true},
		{name: "Error: stale API", apis: []string{"Missing"}, consumers: []string{"consumer"}, heading: "API", wantErr: true},
		{name: "Error: missing consumer", apis: []string{"Used"}, consumers: []string{"absent"}, heading: "API", wantErr: true},
		{name: "Error: stale contract test", apis: []string{"Used"}, consumers: []string{"consumer"}, test: "api.TestGone", heading: "API", wantErr: true},
		{name: "Error: missing design section", apis: []string{"Used"}, consumers: []string{"consumer"}, heading: "Gone", wantErr: true},
	}
	for _, test := range tests {
		req := requirement{
			ID: "API", Package: "api", Design: test.heading, APIs: test.apis, Consumers: test.consumers,
		}
		if test.test != "" {
			req.Tests = []string{test.test}
		}
		input := m
		input.FrameworkFiles = nil
		input.External = test.external
		input.Packages = []string{"api", "consumer"}
		input.Requirements = []requirement{req}
		err := reconcile(root, input, r)
		if (err != nil) != test.wantErr {
			t.Errorf("TestReconcile(%s): error=%v wantErr=%v", test.name, err, test.wantErr)
		}
	}
}

func TestCompileTestsDoesNotExecute(t *testing.T) {
	t.Parallel()
	r, root, _ := fixture(t)
	if err := compileTests(t.Context(), root, r); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(r.Compiled, []string{"./api"}) {
		t.Fatalf("compiled=%v", r.Compiled)
	}
}

func TestReadManifest(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		data    string
		wantErr bool
	}{
		{name: "Success: one document", data: `{"version":1,"module":"example.test/usage"}`},
		{name: "Error: unknown field", data: `{"version":1,"module":"example.test/usage","oops":true}`, wantErr: true},
		{name: "Error: trailing document", data: `{"version":1,"module":"example.test/usage"} {}`, wantErr: true},
		{name: "Error: future version", data: `{"version":2,"module":"example.test/usage"}`, wantErr: true},
	}
	for _, test := range tests {
		path := filepath.Join(t.TempDir(), "manifest.json")
		if err := os.WriteFile(path, []byte(test.data), 0600); err != nil {
			t.Fatal(err)
		}
		_, err := readManifest(path)
		if (err != nil) != test.wantErr {
			t.Errorf("%s: error=%v wantErr=%v", test.name, err, test.wantErr)
		}
	}
}
