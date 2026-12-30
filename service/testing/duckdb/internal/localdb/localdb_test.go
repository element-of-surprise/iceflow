package localdb_test

import (
	"database/sql"
	"testing"

	duck "github.com/duckdb/duckdb-go/v2"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/testing/duckdb/internal/localdb"
	"github.com/gostdlib/db/safe"
)

// TestLockedProfileRollback checks a real native allocation refusal after a provisional update. Explicit
// rollback must restore the pre-transaction row. A new transaction on the same session then commits a smaller
// input through the unchanged INSERT, without raising either limit. It exercises no Iceflow publication.
func TestLockedProfileRollback(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db, err := localdb.Open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	}()
	if _, err := db.Exec(ctx, safe.NewSafe("CREATE TEMP TABLE edits AS SELECT 17::INTEGER AS value")); err != nil {
		t.Fatal(err)
	}
	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := tx.Rollback(); err != nil && !errors.Is(err, sql.ErrTxDone) {
			t.Error(err)
		}
	}()
	var value int
	if err := tx.QueryRow(ctx, safe.NewSafe("UPDATE edits SET value = 23 RETURNING value")).Scan(&value); err != nil || value != 23 {
		t.Fatal("provisional update", value, err)
	}
	insert := safe.NewSafe("INSERT INTO edits SELECT count(*)::INTEGER FROM range(?) r(i) GROUP BY md5(i::VARCHAR)")
	_, err = tx.Exec(ctx, insert, 1<<20)
	var native *duck.Error
	if !errors.As(err, &native) || native.Type != duck.ErrorTypeOutOfMemory {
		t.Fatalf("expected a native memory refusal, got %v", err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	var rows int
	if err := db.QueryRow(ctx, safe.NewSafe("SELECT count(*), min(value) FROM edits")).Scan(&rows, &value); err != nil || rows != 1 || value != 17 {
		t.Fatal("state after rollback", rows, value, err)
	}
	next, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := next.Rollback(); err != nil && !errors.Is(err, sql.ErrTxDone) {
			t.Error(err)
		}
	}()
	const small = 4096
	if _, err := next.Exec(ctx, insert, small); err != nil {
		t.Fatal("bounded insert after rollback", err)
	}
	if err := next.Commit(); err != nil {
		t.Fatal(err)
	}
	var ones, markers int
	state := safe.NewSafe("SELECT count(*), count(*) FILTER (WHERE value = 1), count(*) FILTER (WHERE value = 17) FROM edits")
	if err := db.QueryRow(ctx, state).Scan(&rows, &ones, &markers); err != nil || rows != small+1 || ones != small || markers != 1 {
		t.Fatal("committed state after bounded insert", rows, ones, markers, err)
	}
}

// TestLockedProfile checks that the two local commands' database refuses configuration changes while still
// serving ordinary bound queries. It exercises only the fixture backend, not a production engine session.
func TestLockedProfile(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db, err := localdb.Open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	for _, test := range []struct {
		name string
		q    safe.Query
	}{
		{"Error: change thread count", safe.NewSafe("SET threads = 2")},
		{"Error: raise native memory limit", safe.NewSafe("SET memory_limit = '64MiB'")},
		{"Error: enable native spill", safe.NewSafe("SET max_temp_directory_size = '1MiB'")},
		{"Error: enable external access", safe.NewSafe("SET enable_external_access = true")},
		{"Error: unlock configuration", safe.NewSafe("SET lock_configuration = false")},
	} {
		if _, err := db.Exec(ctx, test.q); err == nil {
			t.Fatal(test.name, "setting unexpectedly changed")
		}
	}
	var got int
	if err := db.QueryRow(ctx, safe.NewSafe("SELECT ?::INTEGER + 1"), 41).Scan(&got); err != nil || got != 42 {
		t.Fatal("bound query after refused settings", got, err)
	}
}
