package iceberg_test

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/apache/iceberg-go/table"
)

// TestRestoreSchemaRegistry probes selecting a retained historical schema on the newer metadata builder.
// Both source tables are empty. This neither restores data nor checks schema compatibility with constraints.
func TestRestoreSchemaRegistry(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	python := os.Getenv("ICEFLOW_ICEBERG_PYTHON")
	if python == "" {
		python = "python3"
	}
	if out, err := exec.CommandContext(t.Context(), python, "metadata_fixture.py", dir).CombinedOutput(); err != nil {
		t.Fatalf("fixture: %v: %s", err, out)
	}
	newer := filepath.Join(dir, "new.metadata.json")
	raw, err := os.ReadFile(newer)
	if err != nil {
		t.Fatal(err)
	}
	meta, err := table.ParseMetadataBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	b, err := table.MetadataBuilderFromBase(meta, newer)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.SetCurrentSchemaID(2); err == nil {
		t.Fatal("selected missing schema")
	}
	if err := b.SetCurrentSchemaID(0); err != nil {
		t.Fatal(err)
	}
	child, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(child)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "restored.metadata.json"), data, 0600); err != nil {
		t.Fatal(err)
	}
	if out, err := exec.CommandContext(t.Context(), python, "metadata_fixture.py", dir, "check-restored").CombinedOutput(); err != nil {
		t.Fatalf("independent registry readback: %v: %s", err, out)
	}
}
