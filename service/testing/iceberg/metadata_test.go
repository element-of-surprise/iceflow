// Package iceberg_test contains interoperability probes, not service readers.
package iceberg_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	ice "github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
)

// TestExactMetadataSchema reads each exact v2 metadata path after both files exist. Reading the old path last
// catches accidental selection of the latest schema rather than the selected file's current-schema-id.
// The successor must retain the predecessor's full schema under ID 0 without exposing it as the current schema.
func TestExactMetadataSchema(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	python := os.Getenv("ICEFLOW_ICEBERG_PYTHON")
	if python == "" {
		python = "python3"
	}
	if out, err := exec.CommandContext(t.Context(), python, "metadata_fixture.py", dir).CombinedOutput(); err != nil {
		t.Fatalf("PyIceberg fixture and independent read: %v: %s", err, out)
	}
	type field struct {
		id       int
		name     string
		kind     string
		required bool
	}
	tests := []struct {
		path   string
		schema int
		lastID int
		fields []field
	}{
		{"new.metadata.json", 1, 4, []field{{3, "label", "string", false}, {4, "note", "string", false}, {1, "renamed", "long", true}}},
		{"old.metadata.json", 0, 3, []field{{1, "id", "int", true}, {2, "obsolete", "string", false}, {3, "label", "string", false}}},
	}
	var retained *ice.Schema
	for _, test := range tests {
		b, err := os.ReadFile(filepath.Join(dir, test.path))
		if err != nil {
			t.Fatal(err)
		}
		m, err := table.ParseMetadataBytes(b)
		if err != nil {
			t.Fatalf("%s: %v", test.path, err)
		}
		s := m.CurrentSchema()
		if m.FormatVersion() != 2 || m.TableUUID().String() != "d13d146a-8790-4b2b-a8c0-7de1e652aea9" ||
			s == nil || s.ID != test.schema || s.NumFields() != len(test.fields) {
			t.Fatalf("%s: wrong metadata identity or schema: %v", test.path, s)
		}
		for i, f := range s.Fields() {
			if got := (field{f.ID, f.Name, f.Type.String(), f.Required}); got != test.fields[i] {
				t.Errorf("%s field %d: got %+v, want %+v", test.path, i, got, test.fields[i])
			}
			if m.LastColumnID() != test.lastID {
				t.Fatalf("%s: last column ID %d, want %d", test.path, m.LastColumnID(), test.lastID)
			}
			registry := m.Schemas()
			if test.schema == 1 {
				if len(registry) != 2 {
					t.Fatalf("%s: got %d registered schemas, want two", test.path, len(registry))
				}
				for _, entry := range registry {
					if entry.ID == 0 {
						retained = entry
					}
				}
			} else if len(registry) != 1 || registry[0].ID != 0 || retained == nil || !retained.Equals(s) {
				t.Fatalf("%s: expected only schema 0 and an identical definition in the successor", test.path)
			}
		}
	}
}
