package duckdb_test

import (
	"database/sql"
	"database/sql/driver"
	"net/url"
	"os"
	"path/filepath"
	"testing"

	duck "github.com/duckdb/duckdb-go/v2"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/gostdlib/db/safe"
)

// activeCancel is a single-threaded native callback that cancels its own query after execution demonstrably begins.
type activeCancel struct {
	typ    duck.TypeInfo
	cancel context.CancelFunc
	calls  int
}

// Config declares a volatile BIGINT identity function so the optimizer cannot fold away the observed work.
func (p *activeCancel) Config() duck.ScalarFuncConfig {
	return duck.ScalarFuncConfig{InputTypeInfos: []duck.TypeInfo{p.typ}, ResultTypeInfo: p.typ, Volatile: true}
}

// Executor never returns an error. Interruption must come from the driver, not from the callback.
func (p *activeCancel) Executor() duck.ScalarFuncExecutor {
	return duck.ScalarFuncExecutor{RowExecutor: func(values []driver.Value) (any, error) {
		p.calls++
		if p.calls == 4096 {
			p.cancel()
		}
		return values[0], nil
	}}
}

// TestActiveCancellation requires a native interrupt after an in-progress callback cancels the request and a
// successful query on the same connection afterward. Both sorts require populated scratch at cancellation.
// The standalone sort must release its scratch before connection reuse. The transaction cases check
// that an independent append commits without seeing the provisional update, remains outside the writer's snapshot,
// and survives the writer's transaction. A multirow spilled insert need not release scratch on statement return,
// but must leave no populated scratch after the transaction ends in this fixture. Committing after an interrupted
// insert returns nil even though both connections see the provisional update rolled back. No case measures interrupt latency.
func TestActiveCancellation(t *testing.T) {
	t.Parallel()
	spilledInsert := safe.NewSafe(`INSERT INTO edits
		SELECT cancel_probe(i) FROM (SELECT i FROM range(?) r(i) ORDER BY md5(i::VARCHAR) OFFSET 1)
		RETURNING value`)
	for _, test := range []struct {
		name         string
		query        safe.Query
		total        int
		spill        bool
		edit, commit bool
	}{
		{"Success: interrupt an active scan", safe.NewSafe("SELECT sum(cancel_probe(i)) FROM range(?) r(i)"), 1 << 24, false, false, false},
		{"Success: interrupt an externally sorted scan", safe.NewSafe("SELECT sum(cancel_probe(i)) FROM (SELECT i FROM range(?) r(i) ORDER BY md5(i::VARCHAR) OFFSET 1)"), 1 << 20, true, false, false},
		{"Success: interrupt an insert after a provisional update", safe.NewSafe("INSERT INTO edits SELECT sum(cancel_probe(i))::BIGINT FROM range(?) r(i) RETURNING value"), 1 << 24, false, true, false},
		{"Success: interrupt a spilled multirow insert after a provisional update", spilledInsert, 1 << 20, true, true, false},
		{"Success: commit after interrupting the same spilled insert", spilledInsert, 1 << 20, true, true, true},
		{"Success: observe commit after a native insert interrupt", safe.NewSafe("INSERT INTO edits SELECT sum(cancel_probe(i))::BIGINT FROM range(?) r(i) RETURNING value"), 1 << 24, false, true, true},
	} {
		checkActiveCancel(t, test.name, test.query, test.total, test.spill, test.edit, test.commit)
	}
}

// checkActiveCancel isolates one request on a private native connection. The callback observes the scratch
// directory before it signals cancellation; it does not issue a reentrant query or fail the native statement.
// When editing, only the statement context is canceled so database/sql does not roll back on the test's behalf.
func checkActiveCancel(t *testing.T, name string, query safe.Query, total int, spill, edit, commit bool) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	settings := url.Values{"threads": {"1"}}
	dir := filepath.Join(t.TempDir(), "spill")
	if spill {
		settings.Set("temp_directory", dir)
		settings.Set("memory_limit", "32MiB")
		settings.Set("max_temp_directory_size", "128MiB")
	}
	// Native callback registration requires a *sql.Conn. Only constant safe queries reach the raw connection.
	db, err := sql.Open("duckdb", "?"+settings.Encode())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	}()
	conn, err := db.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	}()
	// The driver applies DSN options in unspecified order. Set the private directory before disabling external access.
	if _, err := conn.ExecContext(t.Context(), safe.NewSafe("SET enable_external_access = false").String()); err != nil {
		t.Fatal(err)
	}
	typ, err := duck.NewTypeInfo(duck.TYPE_BIGINT)
	if err != nil {
		t.Fatal(err)
	}
	probe := &activeCancel{typ: typ, cancel: cancel}
	var populated bool
	var observationErr error
	if spill {
		probe.cancel = func() {
			defer cancel()
			populated, observationErr = populatedScratch(dir)
		}
	}
	if err := duck.RegisterScalarUDF(conn, "cancel_probe", probe); err != nil {
		t.Fatal(err)
	}
	// Cancellation schedules the driver's interrupter; it is not a synchronous native interrupt.
	// Leave substantial work after the trigger without requiring interruption in a fixed number of callbacks.
	var value int64
	run := conn.QueryRowContext
	var tx *sql.Tx
	state := safe.NewSafe("SELECT count(*), min(value), max(value) FROM edits")
	var count int
	var lo, hi int64
	if edit {
		if _, err := conn.ExecContext(t.Context(), safe.NewSafe("CREATE TABLE edits AS SELECT 17::BIGINT AS value").String()); err != nil {
			t.Fatal(name, err)
		}
		tx, err = conn.BeginTx(t.Context(), nil)
		if err != nil {
			t.Fatal(name, err)
		}
		defer func() {
			if err := tx.Rollback(); err != nil && !errors.Is(err, sql.ErrTxDone) {
				t.Error(err)
			}
		}()
		run = tx.QueryRowContext
		if err := run(t.Context(), safe.NewSafe("UPDATE edits SET value = 23 RETURNING value").String()).Scan(&value); err != nil || value != 23 {
			t.Fatal(name, "provisional update", value, err)
		}
		if err := db.QueryRowContext(t.Context(), state.String()).Scan(&count, &lo, &hi); err != nil || count != 1 || lo != 17 || hi != 17 {
			t.Fatal(name, "independent reader during transaction", count, lo, hi, err)
		}
		if _, err := db.ExecContext(t.Context(), safe.NewSafe("INSERT INTO edits VALUES (31)").String()); err != nil {
			t.Fatal(name, "independent append", err)
		}
		if err := run(t.Context(), state.String()).Scan(&count, &lo, &hi); err != nil || count != 1 || lo != 23 || hi != 23 {
			t.Fatal(name, "writer snapshot after independent append", count, lo, hi, err)
		}
	}
	err = run(ctx, query.String(), total).Scan(&value)
	if spill && (!populated || observationErr != nil) {
		t.Fatalf("%s: no populated scratch at cancellation: %v", name, observationErr)
	}
	var native *duck.Error
	if spill {
		total-- // OFFSET 1 excludes the first sorted row.
	}
	if !errors.Is(err, context.Canceled) || !errors.As(err, &native) || native.Type != duck.ErrorTypeInterrupt ||
		probe.calls < 4096 || probe.calls >= total {
		t.Fatalf("%s: expected native interruption during execution, got %d callbacks and %v", name, probe.calls, err)
	}
	if spill {
		left, err := populatedScratch(dir)
		if err != nil || tx == nil && left {
			t.Fatalf("%s: unexpected scratch observation after interrupt: populated=%t, error=%v", name, left, err)
		}
		if tx != nil {
			t.Logf("%s: populated scratch before ending the transaction: %t", name, left)
		}
	}
	if tx != nil {
		if err := db.QueryRowContext(t.Context(), state.String()).Scan(&count, &lo, &hi); err != nil || count != 2 || lo != 17 || hi != 31 {
			t.Fatal(name, "independent committed state after native interrupt", count, lo, hi, err)
		}
		if commit {
			if err := tx.Commit(); err != nil {
				t.Fatal(name, "commit of interrupted transaction", err)
			}
			if err := db.QueryRowContext(t.Context(), state.String()).Scan(&count, &lo, &hi); err != nil || count != 2 || lo != 17 || hi != 31 {
				t.Fatal(name, "independent state after commit returned nil", count, lo, hi, err)
			}
		} else if err := tx.Rollback(); err != nil {
			t.Fatal(name, "rollback after native interrupt", err)
		}
		if spill {
			if left, err := populatedScratch(dir); left || err != nil {
				t.Fatalf("%s: scratch still populated or unreadable after transaction end: %t, %v", name, left, err)
			}
		}
		if err := conn.QueryRowContext(t.Context(), state.String()).Scan(&count, &lo, &hi); err != nil || count != 2 || lo != 17 || hi != 31 {
			t.Fatal(name, "writer state after transaction ended", count, lo, hi, err)
		}
	}
	if err := conn.QueryRowContext(t.Context(), safe.NewSafe("SELECT cancel_probe(7)").String()).Scan(&value); err != nil || value != 7 {
		t.Fatalf("query on same connection after interruption: %d, %v", value, err)
	}
}

// populatedScratch observes nonempty regular files in the private fixture directory without following links.
// A directory the engine never created or already removed holds no files.
func populatedScratch(dir string) (bool, error) {
	entries, err := os.ReadDir(dir)
	if os.IsNotExist(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	for _, entry := range entries {
		info, err := entry.Info()
		if err != nil {
			return false, err
		}
		if !info.Mode().IsRegular() {
			return false, errors.New("unexpected nonregular scratch entry")
		}
		if info.Size() > 0 {
			return true, nil
		}
	}
	return false, nil
}
