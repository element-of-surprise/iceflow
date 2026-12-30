package duckdb_test

import (
	"testing"

	"github.com/gostdlib/db/safe"
)

// TestProductionBeforeFetch measures eager work through the pinned driver with default and reduced streaming buffers.
// The observer uses a different connection and never consumes the producer's result.
func TestProductionBeforeFetch(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name        string
		total       int64
		smallBuffer bool
	}{
		{"Success: default buffer", 65536, false},
		{"Success: same buffer and input as the native streaming probe", 1048576, true},
	}
	for _, test := range tests {
		checkDriverProduction(t, test.name, test.total, test.smallBuffer)
	}
}

// checkDriverProduction holds the producer's connection from configuration through the independent observation.
func checkDriverProduction(t *testing.T, name string, total int64, smallBuffer bool) {
	t.Helper()
	ctx := t.Context()
	db := openMemory(t)
	db.SetMaxOpenConns(2)
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	}()
	if smallBuffer {
		if _, err := conn.Exec(ctx, safe.NewSafe("SET streaming_buffer_size = '64KiB'")); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := conn.Exec(ctx, safe.NewSafe("CREATE SEQUENCE probe START 1")); err != nil {
		t.Fatal(err)
	}
	rows, err := conn.Query(ctx, safe.NewSafe("SELECT nextval('probe') FROM range(?)"), total)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := rows.Close(); err != nil {
			t.Error(err)
		}
	}()
	var observed int64
	if err := db.QueryRow(ctx, safe.NewSafe("SELECT last_value FROM duckdb_sequences() WHERE sequence_name = 'probe'")).Scan(&observed); err != nil {
		t.Fatal(err)
	}
	if observed != total {
		t.Fatalf("%s: before the first Rows.Next, %d of %d values had been produced", name, observed, total)
	}
	t.Logf("%s: before the first Rows.Next, all %d sequence values had already been produced", name, observed)
}
