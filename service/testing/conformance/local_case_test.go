//go:build iceflow_local_case

package main

import (
	"bytes"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/errors"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// TestOracleSkew replays both histories from the actual PostgreSQL control report through the standalone
// checker. A missing or malformed overlapping observation must not pass as an observed write-skew anomaly.
func TestOracleSkew(t *testing.T) {
	t.Parallel()
	report := filepath.Join(t.TempDir(), "skew.json")
	if err := run(t.Context(), []string{"reference-skew", "-report", report}); err != nil {
		t.Fatal(err)
	}
	var controls struct {
		Scope   string          `json:"scope"`
		Anomaly json.RawMessage `json:"anomaly"`
		Serial  json.RawMessage `json:"serial"`
	}
	raw, err := os.ReadFile(report)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &controls); err != nil || controls.Scope != "postgresql-reference" {
		t.Fatalf("invalid reference report scope %q: %v", controls.Scope, err)
	}
	if err := readSkewHistory(t.Context(), bytes.NewReader(controls.Serial)); err != nil {
		t.Fatalf("sequential writers: %v", err)
	}
	if err := readSkewHistory(t.Context(), bytes.NewReader(controls.Anomaly)); !errors.Is(err, errSkewOrder) {
		t.Fatalf("overlapping writers: expected a complete nonserial trace, got %v", err)
	}
}

// TestOracleIsolationCleanup checks that a tester refusal drops only the runner's new database. The probe
// changes a transcript byte and exits unsuccessfully; both failures must survive without yielding partial evidence.
func TestOracleIsolationCleanup(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	dsn := os.Getenv("ICEFLOW_TEST_PG_DSN")
	conn, schema, err := openOracle(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := closeOracle(ctx, conn, schema); err != nil {
			t.Error(err)
		}
	}()
	dir := t.TempDir()
	probe := filepath.Join(dir, "tester")
	if err := os.WriteFile(probe, []byte("#!/bin/sh\n[ \"$#\" = 1 ] && [ -z \"$1\" ] && printf '%s' \"$PGDATABASE\" > \"$0.selected\"\nprintf 'fixX\\n'\nexit 7\n"), 0700); err != nil {
		t.Fatal(err)
	}
	content := []byte("fixture\n")
	span := sourceSpan{Path: "fixture", First: 1, Last: 1, SHA256: digest(content)}
	if err := os.WriteFile(filepath.Join(dir, span.Path), content, 0600); err != nil {
		t.Fatal(err)
	}
	test := isolationCase{ID: "refused", Source: span, Expected: span, FreshDatabase: true}
	var exit *exec.ExitError
	if got, err := runIsolation(ctx, isolationArgs{dsn, dir, probe, test}); !errors.Is(err, transcriptMismatch(3)) ||
		!errors.As(err, &exit) || exit.ExitCode() != 7 || !reflect.DeepEqual(got, isolationResult{}) {
		t.Fatalf("tester refusal returned %+v, err=%v", got, err)
	}
	data, err := os.ReadFile(probe + ".selected")
	db := string(data)
	if err != nil || db == conn.Config().Database || !strings.HasPrefix(db, "iceflow_conformance_") {
		t.Fatalf("tester did not explicitly select its private database: %q, %v", db, err)
	}
	var exists bool
	if err := conn.QueryRow(ctx, "SELECT EXISTS(SELECT FROM pg_database WHERE datname::text=$1)", db).Scan(&exists); err != nil || exists {
		t.Fatalf("failed tester retained its private database: %t, %v", exists, err)
	}
}

// TestOracleSession checks the negotiated settings on real private connections, independently of server defaults.
func TestOracleSession(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	tests := []struct {
		name, encoding, strings string
		wantErr                 bool
	}{
		{"Success: UTF8 and standard strings", "UTF8", "on", false},
		{"Error: SQL ASCII client", "SQL_ASCII", "on", true},
		{"Error: nonstandard strings", "UTF8", "off", true},
	}
	for _, test := range tests {
		cfg, err := oracleConfig(os.Getenv("ICEFLOW_TEST_PG_DSN"))
		if err != nil {
			t.Fatal(err)
		}
		cfg.RuntimeParams["client_encoding"] = test.encoding
		cfg.RuntimeParams["standard_conforming_strings"] = test.strings
		conn, err := pgx.ConnectConfig(ctx, cfg)
		if err != nil {
			t.Fatal(test.name, err)
		}
		got, schema, err := prepareOracle(ctx, conn)
		if got != nil {
			if cause := closeOracle(ctx, got, schema); cause != nil {
				t.Fatal(test.name, cause)
			}
		}
		if (err != nil) != test.wantErr || (got == nil) != test.wantErr || (schema == "") != test.wantErr || !conn.IsClosed() {
			t.Fatalf("%s: session returned=%t schema=%q closed=%t err=%v", test.name, got != nil, schema, conn.IsClosed(), err)
		}
	}
}

// TestOracleActionBoundary checks caller-owned active and failed transactions on the configured reference server.
func TestOracleActionBoundary(t *testing.T) {
	t.Parallel()
	oracleActionBoundary(t, os.Getenv("ICEFLOW_TEST_PG_DSN"))
}

// oracleActionBoundary requires both reference operations to leave a caller's result stream, transaction and savepoint intact.
// Only the caller may recover its pending row or roll back the table; the idle connection must then be reusable.
func oracleActionBoundary(t *testing.T, dsn string) {
	t.Helper()
	ctx := t.Context()
	conn, schema, err := openOracle(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := closeOracle(ctx, conn, schema); err != nil {
			t.Error(err)
		}
	}()
	actions, _, err := parseActions("SELECT 1")
	if err != nil {
		t.Fatal(err)
	}
	rows, err := conn.Query(ctx, "SELECT i FROM generate_series(1, 2) AS i ORDER BY i")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	if !conn.PgConn().IsBusy() || conn.PgConn().TxStatus() != 'I' {
		t.Fatal("expected outstanding results on a session last reported idle")
	}
	if obs, err := runAction(ctx, conn, actions[0]); err == nil || !reflect.DeepEqual(obs, observation{}) {
		t.Fatalf("action with outstanding results: observation %+v, error %v", obs, err)
	}
	if state, err := observeTables(ctx, conn, schema, nil); err == nil || state != nil {
		t.Fatalf("observe with outstanding results: state %+v, error %v", state, err)
	}
	for _, want := range []int{1, 2} {
		var got int
		if !rows.Next() {
			t.Fatalf("lost pending result %d: %v", want, rows.Err())
		}
		if err := rows.Scan(&got); err != nil || got != want {
			t.Fatalf("pending result: got %d, want %d: %v", got, want, err)
		}
	}
	if rows.Next() || rows.Err() != nil {
		t.Fatalf("unexpected end of pending results: %v", rows.Err())
	}
	if _, err := conn.Exec(ctx, "BEGIN; CREATE TABLE pending(i integer); INSERT INTO pending VALUES (7); SAVEPOINT caller"); err != nil {
		t.Fatal(err)
	}
	for _, status := range []byte{'T', 'E'} {
		if status == 'E' {
			var pgerr *pgconn.PgError
			if _, err := conn.Exec(ctx, "SELECT 1/0"); !errors.As(err, &pgerr) || pgerr.Code != "22012" {
				t.Fatalf("expected division by zero inside the savepoint, got %v", err)
			}
		}
		if obs, err := runAction(ctx, conn, actions[0]); err == nil || !reflect.DeepEqual(obs, observation{}) || conn.PgConn().TxStatus() != status {
			t.Fatalf("action on %c transaction: observation %+v, status %c, error %v", status, obs, conn.PgConn().TxStatus(), err)
		}
		if state, err := observeTables(ctx, conn, schema, []string{"pending"}); err == nil || state != nil || conn.PgConn().TxStatus() != status {
			t.Fatalf("observe on %c transaction: state %+v, status %c, error %v", status, state, conn.PgConn().TxStatus(), err)
		}
	}
	if _, err := conn.Exec(ctx, "ROLLBACK TO SAVEPOINT caller"); err != nil {
		t.Fatal(err)
	}
	var pending int
	if err := conn.QueryRow(ctx, "SELECT i FROM pending").Scan(&pending); err != nil || pending != 7 {
		t.Fatalf("caller did not recover its row: got %d, error %v", pending, err)
	}
	if _, err := conn.Exec(ctx, "ROLLBACK"); err != nil {
		t.Fatal(err)
	}
	state, err := observeTables(ctx, conn, schema, []string{"pending"})
	if err != nil || len(state) != 1 || state[0].Present {
		t.Fatal("outer transaction was committed", state, err)
	}
	if obs, err := runAction(ctx, conn, actions[0]); err != nil || obs.Outcome != "committed" || len(obs.Results) != 1 {
		t.Fatal("idle session did not execute its own action", obs, err)
	}
}

// TestOracleTableState checks request order, explicit absence and temporary shadowing in multi-name observations.
func TestOracleTableState(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	conn, schema, err := openOracle(ctx, os.Getenv("ICEFLOW_TEST_PG_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := closeOracle(ctx, conn, schema); err != nil {
			t.Error(err)
		}
	}()
	for _, test := range []struct {
		name, sql, table, value string
		wantErr                 bool
	}{
		{"Success: system catalog is not case state", "", "pg_class", "", false},
		{"Success: private table", "CREATE TABLE items AS SELECT 1 AS x", "items", "1", false},
		{"Success: temporary table shadows private", "CREATE TEMP TABLE items AS SELECT 2 AS x", "items", "2", false},
		{"Success: private table survives temporary drop", "DROP TABLE pg_temp.items", "items", "1", false},
		{"Error: sequence state is not committed table data", "CREATE SEQUENCE item_numbers", "item_numbers", "", true},
		{"Error: temporary sequence shadows a private table", "CREATE TEMP SEQUENCE items", "items", "", true},
		{"Success: dropping shadowing sequence reveals private table", "DROP SEQUENCE pg_temp.items", "items", "1", false},
		{"Success: explicitly observed private view", "CREATE VIEW item_view AS SELECT 3 AS x", "item_view", "3", false},
		{"Success: view sees consistent read-only snapshot", `CREATE VIEW mode_view AS SELECT current_setting('transaction_isolation') || ':' || current_setting('transaction_read_only') AS mode`, "mode_view", "repeatable read:on", false},
		{"Error: case-owned view fails during observation", "CREATE VIEW bad_view AS SELECT 1/0 AS x", "bad_view", "", true},
	} {
		if test.sql != "" {
			if _, err := conn.Exec(ctx, test.sql); err != nil {
				t.Fatal(test.name, err)
			}
		}
		state, err := observeTables(ctx, conn, schema, []string{"z_missing", test.table, "a_missing"})
		if (err != nil) != test.wantErr || test.wantErr && state != nil {
			t.Fatal(test.name, state, err)
		}
		if test.wantErr {
			continue
		}
		if len(state) != 3 || state[0].Name != "z_missing" || state[0].Present || state[2].Name != "a_missing" || state[2].Present ||
			state[1].Name != test.table || state[1].Present != (test.value != "") {
			t.Fatal(test.name, state)
		}
		if state[1].Present {
			rows := state[1].Data.Rows
			if len(rows) != 1 || len(rows[0]) != 1 || !rows[0][0].IsSet() || rows[0][0].V() != test.value {
				t.Fatal(test.name, rows)
			}
		}
	}
}

// TestLocalReadCase compares two independently seeded databases through runAdapter's actual subprocess protocol.
// It is serial because it configures fixture-only child environment variables. No upstream case or mutation runs.
func TestLocalReadCase(t *testing.T) {
	localReadCase(t, os.Getenv("ICEFLOW_TEST_PG_DSN"))
}

// localReadCase seeds independent reference and target tables and compares fixture subprocess observations,
// including a decimal table retaining both declared scales, counts over mixed-NULL rows, and paired join fixtures.
// Each paired observation, including nullable date comparisons, compares both full table states. Single-table
// reads distinguish the input name in WHERE from a shadowing output alias in ORDER BY, retaining duplicate labels.
// With a bounded window, moving a NULL score must shift the surviving rows without changing their duplicate ID columns.
// With NULL placement fixed, reversing just the secondary key selects the other row in a tied score group.
// In a negated conjunction, changing the source ID comparison makes a NULL-score row pass or fail the filter
// even though the output label id names the score for ordering.
// Grouped reads also distinguish an unprojected count of rows from a count of non-NULL peers before LIMIT.
// A valid leading read must not execute if the final action requires rollback or groups two reads into one commit.
// Adapter failures identify the one-based batch across fixtures and time only its adapter request, not the oracle reads.
// The supplied connection string is used by the observer, not passed as an adapter argument. If the test runner has
// a deadline, subprocess work stops one minute before it so the oracle and private cluster can finish cleanup.
func localReadCase(t *testing.T, dsn string) {
	t.Helper()
	ctx := t.Context()
	if deadline, ok := t.Deadline(); ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, deadline.Add(-time.Minute))
		defer cancel()
	}
	dir := t.TempDir()
	path := func(name string) string { return filepath.Join(dir, name) }
	for _, tool := range []struct{ cwd, name, tag, pkg string }{
		{"../duckdb", "seed", "iceflow_local_seed", "github.com/element-of-surprise/iceflow/service/testing/local-seed"},
		{"../duckdb", "server", "iceflow_local_demo", "./cmd/iceflow-local"},
		{"../duckdb", "cli", "", "github.com/element-of-surprise/iceflow/cmd/iceflowctl"},
		{"../adapter", "case", "", "./cmd/local-read-case"},
	} {
		cmd := exec.CommandContext(ctx, "go", "build", "-mod=readonly", "-tags", tool.tag, "-o", path(tool.name), tool.pkg)
		cmd.Dir = tool.cwd
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("build %s: %v: %s", tool.name, err, out)
		}
	}
	const fixtureRows = "id,score,flag,label,peer,payload,day,clock,uid,wall,instant\n" +
		"9,1,true,,2,\\x,1970-01-01,00:00:00.000000,00000000-0000-0000-0000-000000000000,1970-01-01T00:00:00.000000,1969-12-31T23:59:59.999999Z\n" +
		"1,2,false,x,1,\\xff,1969-12-31,01:02:03.450000,80000000-0000-0000-0000-000000000001,1969-12-31T23:59:59.999999,1970-01-01T00:00:00.000001Z\n" +
		"2,\\N,\\N,\\N,\\N,\\N,\\N,\\N,\\N,\\N,\\N\n" +
		"3,2,true,x,\\N,\\xff00aa,2000-02-29,23:59:59.999999,7fffffff-ffff-ffff-ffff-ffffffffffff,2000-02-29T01:02:03.450000,\\N\n" +
		"4,8,false,z,7,\\xff,1969-12-31,01:02:03.450000,80000000-0000-0000-0000-000000000001,\\N,2000-02-29T01:02:03.450000Z\n"
	for name, data := range map[string]string{
		"rows": fixtureRows,
		"schema": `fields { id: 1 name: "id" required: true type { primitive: PRIMITIVE_TYPE_INT64 } }
fields { id: 2 name: "score" type { primitive: PRIMITIVE_TYPE_INT32 } }
fields { id: 3 name: "flag" type { primitive: PRIMITIVE_TYPE_BOOLEAN } }
fields { id: 4 name: "label" type { primitive: PRIMITIVE_TYPE_STRING } }
fields { id: 5 name: "peer" type { primitive: PRIMITIVE_TYPE_INT32 } }
fields { id: 6 name: "payload" type { primitive: PRIMITIVE_TYPE_BINARY } }
fields { id: 7 name: "day" type { primitive: PRIMITIVE_TYPE_DATE } }
fields { id: 8 name: "clock" type { primitive: PRIMITIVE_TYPE_TIME } }
fields { id: 9 name: "uid" type { primitive: PRIMITIVE_TYPE_UUID } }
fields { id: 10 name: "wall" type { primitive: PRIMITIVE_TYPE_TIMESTAMP } }
fields { id: 11 name: "instant" type { primitive: PRIMITIVE_TYPE_TIMESTAMPTZ } }`,
	} {
		if err := os.WriteFile(path(name), []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	cmd := exec.CommandContext(ctx, path("seed"), path("input"), path("rows"), path("schema"))
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("seed: %v: %s", err, out)
	}
	t.Setenv("ICEFLOW_CASE_SERVER", path("server"))
	t.Setenv("ICEFLOW_CASE_CLI", path("cli"))
	t.Setenv("ICEFLOW_CASE_SEED", path("input"))
	work := path("work")
	if err := os.Mkdir(work, 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TMPDIR", work)
	probe, cancel := context.WithTimeout(ctx, 20*time.Second)
	server := exec.CommandContext(probe, path("server"), "-lifetime", "3s", path("input"), path("timer-session"))
	ready, exitErr := server.Output()
	probeErr := probe.Err()
	cancel()
	if exitErr != nil || probeErr != nil || !bytes.HasPrefix(ready, []byte("Local Iceflow read endpoint ")) {
		t.Fatalf("server did not announce readiness and exit on its own timer: %v, %v", exitErr, probeErr)
	}
	if _, err := os.Lstat(path("timer-session")); !os.IsNotExist(err) {
		t.Fatalf("timer shutdown did not remove the discovery directory: %v", err)
	}
	conn, schema, err := openOracle(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := closeOracle(ctx, conn, schema); err != nil {
			t.Error(err)
		}
	}()
	if _, err := conn.Exec(ctx, "CREATE TABLE items (id bigint NOT NULL, score integer, flag boolean, label text, peer integer, payload bytea, day date, clock time, uid uuid, wall timestamp, instant timestamptz)"); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `INSERT INTO items VALUES
		(1,2,false,'x',1,decode('ff','hex'),'1969-12-31','01:02:03.45','80000000-0000-0000-0000-000000000001','1969-12-31 23:59:59.999999','1970-01-01 00:00:00.000001+00'),
		(2,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL),
		(3,2,true,'x',NULL,decode('ff00aa','hex'),'2000-02-29','23:59:59.999999','7fffffff-ffff-ffff-ffff-ffffffffffff','2000-02-29 01:02:03.45',NULL),
		(4,8,false,'z',7,decode('ff','hex'),'1969-12-31','01:02:03.45','80000000-0000-0000-0000-000000000001',NULL,'2000-02-29 01:02:03.45+00'),
		(9,1,true,'',2,decode('','hex'),'1970-01-01','00:00:00','00000000-0000-0000-0000-000000000000','1970-01-01 00:00:00','1969-12-31 23:59:59.999999+00')`); err != nil {
		t.Fatal(err)
	}
	fixture := regressionCase{ID: "local-read", Observe: []string{"items"}}
	batch := 0
	compare := func(statement string, actions []action, request adapterRequest) caseResult {
		t.Helper()
		batch++
		base := caseResult{ID: fixture.ID}
		for _, action := range actions {
			observed, err := runAction(ctx, conn, action)
			if err != nil {
				t.Fatal(err)
			}
			observed.State, err = observeTables(ctx, conn, schema, fixture.Observe)
			if err != nil {
				t.Fatal(err)
			}
			base.Observations = append(base.Observations, observed)
		}
		start := time.Now()
		got, err := adapterProcess(ctx, path("case"), "ICEFLOW_TEST_PG_DSN", request, func(s string) { t.Logf("local fixture: %q", s) })
		if err != nil {
			t.Fatalf("%s batch %d (%d actions): adapter request failed after %s: %v",
				fixture.ID, batch, len(actions), time.Since(start), err)
		}
		if err := compareResults(actions, base, got); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
		return base
	}
	// Record only CLI operation names. The wrapper forwards the original invocation to the real fixture client.
	trace := path("cli-operations")
	if err := os.WriteFile(path("record-cli"), []byte("#!/bin/sh\nset -eu\nprintf '%s\\n' \"$3\" >> \"$CASE_TEST_TRACE\"\nexec \"$CASE_TEST_CLI\" \"$@\"\n"), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CASE_TEST_CLI", path("cli"))
	t.Setenv("CASE_TEST_TRACE", trace)
	t.Setenv("ICEFLOW_CASE_CLI", path("record-cli"))
	const prefix = "SELECT id FROM items ORDER BY id; "
	const second = "SELECT score FROM items ORDER BY id"
	for _, test := range []struct {
		name, suffix string
		wantErr      bool
	}{
		{"Success: independent commits after a valid prefix", second + "; " + second, false},
		{"Error: do not split a two-read commit after a valid prefix", "BEGIN; " + second + "; " + second + "; COMMIT", true},
		{"Error: do not commit a rolled-back read after a valid prefix", "BEGIN; " + second + "; ROLLBACK", true},
	} {
		statement := prefix + test.suffix
		actions, version, err := parseActions(statement)
		if err != nil {
			t.Fatal(test.name, err)
		}
		request, err := requestFor(fixture, actions, version)
		if err != nil {
			t.Fatal(test.name, err)
		}
		if err := os.WriteFile(trace, nil, 0600); err != nil {
			t.Fatal(err)
		}
		want := "snapshot\ndescribe\n"
		if test.wantErr {
			body, err := json.Marshal(request)
			if err != nil {
				t.Fatal(err)
			}
			cmd := exec.CommandContext(ctx, path("case"))
			cmd.Env = adapterEnv(os.Environ(), "ICEFLOW_TEST_PG_DSN")
			cmd.Stdin = bytes.NewReader(body)
			if out, err := cmd.Output(); err == nil || len(out) != 0 {
				t.Fatalf("%s: refused request emitted %q, err %v", test.name, out, err)
			}
		} else {
			compare(statement, actions, request)
			want += strings.Repeat("query\noutcome\nquery\noutcome\n", 3)
		}
		if got, err := os.ReadFile(trace); err != nil || string(got) != want {
			t.Fatalf("%s: CLI operations %q, want %q: %v", test.name, got, want, err)
		}
	}
	t.Setenv("ICEFLOW_CASE_CLI", path("cli"))
	var accepted []byte
	for _, statement := range []string{
		"SELECT score AS id, id AS x, id AS x FROM items WHERE NOT (score > 1 AND id < 2) ORDER BY id DESC, x;" +
			"SELECT score AS id, id AS x, id AS x FROM items WHERE NOT (score > 1 AND id > 1) ORDER BY id DESC, x",
		"SELECT score FROM items WHERE peer IS NULL GROUP BY score ORDER BY score NULLS FIRST;" +
			"SELECT score FROM items GROUP BY score HAVING count(peer) = 0 ORDER BY score NULLS FIRST",
		"SELECT score FROM items GROUP BY score ORDER BY count(*) DESC, score DESC NULLS LAST LIMIT 1;" +
			"SELECT score FROM items GROUP BY score ORDER BY count(peer) DESC, score DESC NULLS LAST LIMIT 1",
		"SELECT score AS id, id AS x, id AS x FROM items ORDER BY id DESC NULLS FIRST, x OFFSET 2 LIMIT 2;" +
			"SELECT score AS id, id AS x, id AS x FROM items ORDER BY id DESC NULLS LAST, x OFFSET 2 LIMIT 2;" +
			"SELECT score AS id, id AS x, id AS x FROM items ORDER BY id DESC NULLS LAST, x ASC OFFSET 1 LIMIT 1;" +
			"SELECT score AS id, id AS x, id AS x FROM items ORDER BY id DESC NULLS LAST, x DESC OFFSET 1 LIMIT 1",
		"SELECT label, flag IS TRUE AS istrue, flag IS NOT TRUE AS isnottrue, flag IS FALSE AS isfalse, " +
			"flag IS NOT FALSE AS isnotfalse, flag IS UNKNOWN AS isunknown, flag IS NOT UNKNOWN AS isnotunknown FROM items ORDER BY id DESC;" +
			`SELECT id FROM items ORDER BY label COLLATE pg_catalog."C" NULLS LAST, id DESC;` +
			"SELECT flag AND NULL AND flag, NULL OR flag OR false, NOT flag FROM items ORDER BY id",
		"SELECT id, wall, instant FROM items ORDER BY id; SELECT id, instant FROM items WHERE wall IS NULL ORDER BY id",
		"SELECT min(wall), max(instant) FROM items HAVING min(wall) < TIMESTAMP '1970-01-01 00:00:00';" +
			"SELECT min(instant), max(wall) FROM items WHERE id IS NULL;" +
			"SELECT flag, max(wall), min(instant) FROM items GROUP BY flag ORDER BY flag NULLS FIRST",
		"SELECT DISTINCT wall FROM items WHERE wall BETWEEN '1969-12-31 23:59:59.999999' AND '1970-01-01 00:00:00' ORDER BY wall;" +
			"SELECT instant, count(*) FROM items GROUP BY instant ORDER BY instant DESC NULLS FIRST;" +
			"SELECT id FROM items WHERE instant IN (TIMESTAMPTZ '1969-12-31 23:59:59.999999Z', NULL) ORDER BY id",
		"SELECT TIMESTAMP '1969-12-31 23:59:59.999999' AS wall, TIMESTAMPTZ '1969-12-31 23:59:59.999999Z' AS instant FROM items;" +
			"SELECT count(*), NULL::pg_catalog.timestamp AS missing, TIMESTAMPTZ '2000-02-29 12:00:00Z' AS leap FROM items WHERE id IS NULL;" +
			"SELECT TIMESTAMP '1969-12-31 23:59:59.999999' < '1970-01-01 00:00:00' AS earlier, " +
			"TIMESTAMPTZ '1970-01-01 00:00:00Z' IS DISTINCT FROM NULL AS present FROM items;" +
			"SELECT TIMESTAMPTZ '1970-01-01 05:29:59.999999+05:30' AS before, " +
			"TIMESTAMPTZ '1969-12-31 20:30:00.000001-03:30' AS after_epoch, " +
			"TIMESTAMPTZ '1970-01-01 05:29:59.999999+0530' AS compact, " +
			"TIMESTAMPTZ '1969-12-31 20:00:00.000001-04' AS whole_hour, " +
			"TIMESTAMPTZ '1970-01-01 15:59:58.999999+15:59:59' AS max_offset, " +
			"TIMESTAMPTZ '1969-12-31T23:59:59.000001-00:00:01' AS negative_second, " +
			"TIMESTAMP '1969-12-31T23:59:59.999999' AS iso_wall FROM items;" +
			"SELECT TIMESTAMP '2000-02-29 24:00:00.000000' AS leap_end, " +
			"TIMESTAMPTZ '1969-12-31T24:00:00+00:00:01' AS before_epoch FROM items;" +
			"SELECT TIMESTAMPTZ '1970-01-01 00:53:00+053' AS compact_minutes, " +
			"TIMESTAMPTZ '1969-12-31 19:00:00-5' AS short_hour, " +
			"TIMESTAMPTZ '1970-01-01 05:30:00+5:30' AS short_hours_minutes, " +
			"TIMESTAMPTZ '1969-12-31 18:29:58.999999-5:30:01' AS short_hours_seconds, " +
			"TIMESTAMPTZ '1969-12-31 18:57:56.999999-5:2:3' AS short_minutes_seconds, " +
			"TIMESTAMPTZ '1970-01-01 15:02:00.000001+15:2' AS short_minutes FROM items",
		"SELECT uid,count(*) FROM items GROUP BY uid ORDER BY uid NULLS LAST;" +
			"SELECT DISTINCT uid FROM items WHERE uid >= '7fffffff-ffff-ffff-ffff-ffffffffffff'::pg_catalog.uuid ORDER BY uid;" +
			"SELECT uid IS DISTINCT FROM UUID '00000000-0000-0000-0000-000000000000' AS p FROM items",
		"SELECT DATE '1969-12-31' AS day,TIME '23:59:59.999999' AS clock FROM items;" +
			"SELECT count(*),NULL::pg_catalog.time AS clock,'0001-01-01'::date AS day FROM items WHERE id IS NULL;" +
			"SELECT DATE '1969-12-31' < '1970-01-01' AS pre_epoch, NULL = TIME '00:00:00' AS unknown FROM items;" +
			"SELECT count(*) FROM items HAVING '23:59:59.999998' < TIME '23:59:59.999999'",
		"SELECT clock,count(*) FROM items GROUP BY clock ORDER BY clock NULLS LAST;" +
			"SELECT min(clock),max(clock) FROM items WHERE TIME '00:00:00' < clock;" +
			"SELECT DISTINCT clock FROM items WHERE clock BETWEEN '01:02:03.45' AND '23:59:59.999999' ORDER BY clock;" +
			"SELECT max(clock) FROM items HAVING min(clock) IS NOT DISTINCT FROM '00:00:00'::pg_catalog.time",
		"SELECT DISTINCT day FROM items ORDER BY day NULLS FIRST;" +
			"SELECT day,count(*) FROM items GROUP BY day ORDER BY day DESC NULLS LAST;" +
			"SELECT min(day),max(day) FROM items WHERE day BETWEEN '1969-12-31' AND '1970-01-01';" +
			"SELECT min(day) FROM items HAVING max(day) = '2000-02-29'::pg_catalog.date;" +
			"SELECT id FROM items WHERE DATE '1970-01-01' > day ORDER BY id;" +
			"SELECT id FROM items WHERE day IS NOT DISTINCT FROM CAST(NULL AS date) ORDER BY id",
		"SELECT score FROM items LIMIT ALL OFFSET NULL; SELECT id FROM items ORDER BY id LIMIT NULL OFFSET 2;" +
			"SELECT id FROM items ORDER BY id LIMIT 0 OFFSET NULL;" +
			"SELECT id FROM items ORDER BY id LIMIT 2::integer OFFSET 1::bigint;" +
			"SELECT score FROM items LIMIT NULL::bigint OFFSET 0::integer;" +
			"SELECT NULL, 'fixed' FROM items WHERE score IS NOT NULL LIMIT 2 OFFSET 1;" +
			"SELECT DISTINCT 'fixed' FROM items OFFSET 1; SELECT 1 FROM items WHERE false LIMIT 1",
		"SELECT id FROM items ORDER BY id LIMIT '02' OFFSET '1'",
		"SELECT score AS n, 1 AS n FROM items LIMIT 0 OFFSET 7;" +
			"SELECT score,coalesce(NULL::integer,score) AS n FROM items ORDER BY n NULLS FIRST LIMIT 3 OFFSET 1;" +
			"SELECT score,-1-score AS n FROM items ORDER BY n DESC NULLS FIRST LIMIT 3 OFFSET 1;" +
			"SELECT score,coalesce(score,score) AS n FROM items ORDER BY n NULLS LAST LIMIT 2 OFFSET 1;" +
			"SELECT score - peer AS delta, (flag OR false) IS NULL AS missing FROM items LIMIT ALL OFFSET NULL;" +
			"SELECT score - peer AS delta FROM items OFFSET 0;" +
			"SELECT id,score,peer,flag,day,clock,uid,id,score FROM items ORDER BY 9,8,7,6,5,4,3,2,1 LIMIT 2 OFFSET 1",
		"SELECT id, score < peer AS p, (score < peer) IS UNKNOWN AS p FROM items;" +
			"SELECT score = peer AS p, score IS DISTINCT FROM peer AS p FROM items ORDER BY score NULLS FIRST, peer OFFSET 1 LIMIT 3;" +
			"SELECT score < peer AS p, 2 >= peer AS p FROM items ORDER BY peer NULLS FIRST, score DESC OFFSET 1 LIMIT 3;" +
			"SELECT flag IS NOT TRUE AS truth, payload IS NULL AS missing, NOT (score = 2 OR flag) AS n FROM items WHERE id > 1",
		"SELECT 33 AS marker FROM items HAVING 1 < 2;" +
			"SELECT 33 AS marker FROM items HAVING 1 > 2;" +
			"SELECT 33 AS marker FROM items WHERE false HAVING true;" +
			"SELECT 33 AS marker FROM items WHERE false HAVING NULL;" +
			"SELECT 33 AS marker FROM items ORDER BY count(score);" +
			"SELECT 33 AS marker FROM items WHERE false ORDER BY max(score) LIMIT 1;" +
			"SELECT 7 AS marker, count(*) FROM items;" +
			"SELECT max(score), 7 AS marker FROM items WHERE false",
		"SELECT 9007199254740993 AS n, false AS b, '' AS t, NULL AS t, count(*) FROM items WHERE false;" +
			"SELECT -9223372036854775808 AS n, 'retained' AS t FROM items HAVING true;" +
			"SELECT true AS b FROM items HAVING false",
		"SELECT count(*) FROM items HAVING 9007199254740992 < 9007199254740993;" +
			"SELECT count(*) FROM items HAVING 9007199254740992 = 9007199254740993;" +
			"SELECT count(*) FROM items WHERE false HAVING -9223372036854775808 < 1",
		"SELECT id FROM items WHERE 9007199254740992 <> 9007199254740993;" +
			"SELECT score FROM items GROUP BY score HAVING 1 > 2147483648;" +
			"SELECT score FROM items GROUP BY score HAVING -9223372036854775808 < 1",
		"SELECT NULL = false AS unknown, true <> false AS different, NULL IS DISTINCT FROM 9007199254740993 AS distinct_key FROM items;" +
			"SELECT score FROM items GROUP BY score HAVING false IS NOT DISTINCT FROM NULL;" +
			"SELECT count(*) FROM items WHERE false HAVING (-9223372036854775808 > NULL) IS UNKNOWN",
		"SELECT score FROM items GROUP BY score HAVING 1 < count(*) ORDER BY score;" +
			"SELECT min(score), max(score) FROM items HAVING min(score) = max(score);" +
			"SELECT min(score), max(score) FROM items HAVING min(score) < max(score);" +
			"SELECT count(*) FROM items WHERE false HAVING sum(score) > 0;" +
			"SELECT count(*) FROM items WHERE false HAVING count(DISTINCT score) = 0",
		"SELECT count(*) FROM items GROUP BY score HAVING count(*) IS NULL;" +
			"SELECT count(*) FROM items WHERE false HAVING count(score) IS NULL;" +
			"SELECT count(*) FROM items WHERE false HAVING count(DISTINCT score) IS NOT NULL",
		"SELECT count(*) FROM items WHERE false HAVING sum(score) IS DISTINCT FROM count(*);" +
			"SELECT count(*) FROM items WHERE false HAVING min(score) IS NOT DISTINCT FROM max(score);" +
			"SELECT count(*) FROM items WHERE false HAVING min(score) IS DISTINCT FROM max(score)",
		"SELECT score, count(*) FROM items GROUP BY score HAVING count(*) > 1 OR min(peer) = max(peer);" +
			"SELECT count(*) FROM items WHERE false HAVING sum(score) IS NULL AND NOT (count(*) > 0);" +
			"SELECT count(*) FROM items WHERE false HAVING (max(score) > 0) IS UNKNOWN;" +
			"SELECT count(*) FROM items WHERE false HAVING max(payload) IS NOT NULL",
		"SELECT count(*) FROM items GROUP BY score HAVING score IS NULL OR (score IN (1,2) AND max(peer) IS NOT NULL);" +
			"SELECT flag, count(*) FROM items GROUP BY flag HAVING flag IS NOT FALSE;" +
			"SELECT score FROM items GROUP BY score HAVING score < max(peer);" +
			"SELECT count(*) FROM items GROUP BY score HAVING min(peer) IS NOT DISTINCT FROM score",
		"SELECT count(*) AS score FROM items i GROUP BY score ORDER BY i.score NULLS FIRST OFFSET 1 LIMIT 2;" +
			"SELECT count(*) AS n, pg_catalog.count(*) AS n FROM items GROUP BY score ORDER BY n, score NULLS FIRST LIMIT 3;" +
			"SELECT sum(score) AS n, sum(items.score) AS n FROM items GROUP BY flag ORDER BY n, flag NULLS FIRST;" +
			"SELECT count(*) AS score, i.score FROM items i GROUP BY i.score ORDER BY 1 DESC, i.score NULLS FIRST LIMIT 3;" +
			"SELECT sum(score) AS total, flag FROM items GROUP BY flag ORDER BY total DESC NULLS LAST, flag;" +
			`SELECT flag, max(label COLLATE pg_catalog."C") AS m FROM items GROUP BY flag ORDER BY m, flag;` +
			"SELECT score FROM items GROUP BY score ORDER BY count(DISTINCT flag) DESC, score NULLS LAST LIMIT 3;" +
			"SELECT count(*) FROM items GROUP BY score, flag ORDER BY flag DESC NULLS LAST, score NULLS FIRST LIMIT 4",
		"SELECT id, payload FROM items ORDER BY id; SELECT min(payload), max(payload) FROM items;" +
			"SELECT min(payload), max(payload) FROM items WHERE false",
		`SELECT min(payload) FROM items HAVING '\xff' < max(payload);
		 SELECT count(*) FROM items HAVING max(payload) < min(payload);
		 SELECT count(*) FROM items WHERE false HAVING min(payload) IS NOT DISTINCT FROM NULL;
		 SELECT payload FROM items GROUP BY payload HAVING payload = max(payload) ORDER BY payload`,
		"SELECT count(*), max(score) FROM items WHERE false LIMIT 1;" +
			"SELECT count(1), count(DISTINCT false) FROM items;" +
			"SELECT count(0), count(DISTINCT true) FROM items WHERE false;" +
			"SELECT score, count(false), count(DISTINCT 1) FROM items GROUP BY score ORDER BY score;" +
			"SELECT count(NULL), count(DISTINCT 9007199254740993), count(-9223372036854775808) FROM items;" +
			"SELECT count(*) FROM items LIMIT 0; SELECT sum(score) FROM items OFFSET 1",
		"SELECT min(DISTINCT 9007199254740993), max(NULL::integer) FROM items HAVING min(1) = max(1);" +
			"SELECT max(DATE '2000-02-29'), min(17) FROM items WHERE false",
		`SELECT max(DISTINCT ''::text COLLATE pg_catalog."C"), min(NULL::text COLLATE pg_catalog."C") FROM items;
		 SELECT min('abc'::text COLLATE pg_catalog."C") FROM items WHERE false`,
		`SELECT sum(-2), sum(DISTINCT -2), sum(NULL::integer) FROM items HAVING sum(DISTINCT -2) = -2;
		 SELECT sum(0) FROM items WHERE false`,
		"SELECT count(DATE '2000-02-29'), count(DISTINCT TIMESTAMPTZ '2000-01-01 01:00:00+01'), count(NULL::uuid) FROM items;" +
			"SELECT count(DISTINCT TIME '23:59:59.999999'), count(TIMESTAMP '2000-01-01 00:00:00') FROM items WHERE false",
		`SELECT count(''::text), count(DISTINCT ''::pg_catalog.text), count(NULL::text) FROM items;
		 SELECT count(DISTINCT 'same'::text), count(NULL::text) FROM items WHERE false`,
		`SELECT '\x00fF'::pg_catalog.bytea AS bytes, bytea '\x' AS empty, NULL::bytea AS absent FROM items;
		 SELECT id FROM items WHERE payload >= bytea '\xff' ORDER BY id;
		 SELECT count(DISTINCT bytea '\x'), count(NULL::bytea) FROM items`,
		`SELECT sum(id)::numeric(38,0) AS total, sum(DISTINCT id)::numeric(38) AS unique_total,
		        sum(9223372036854775807)::numeric(38) AS per_row, sum(DISTINCT NULL::bigint)::numeric(38) AS absent,
		        sum('-1.25'::numeric(38,2))::numeric(38,2) AS fractional,
		        sum('-100000000000000000000000000000000.01'::numeric(38,2))::numeric(38,2) AS wide_fraction FROM items;
		 SELECT score, sum(id)::numeric(38) AS total FROM items GROUP BY score ORDER BY total, score;
		 SELECT sum(id)::numeric(38,0) AS total FROM items WHERE id IS NULL;
		 SELECT sum('999999999999999999999999999999999999.99'::numeric(38,2))::numeric(38,2) AS total FROM items WHERE false`,
		`SELECT 1::bigint AS wide, (-2147483648)::integer AS narrow, NULL::pg_catalog.int8 AS absent FROM items;
		 SELECT 1::bigint, NULL::pg_catalog.int8, 'false'::boolean, 'true'::pg_catalog.bool, DATE '2000-02-29', ''::text FROM items;
		 SELECT id FROM items WHERE id > (-9223372036854775808)::pg_catalog.int8 ORDER BY id;
		 SELECT count(DISTINCT 9007199254740993::bigint), count(NULL::integer) FROM items`,
		`SELECT ''::text AS s, NULL::pg_catalog.text AS s FROM items;
		 SELECT id FROM items WHERE label COLLATE pg_catalog."C" IS NOT DISTINCT FROM NULL::text;
		 SELECT id FROM items WHERE 'X'::text < label COLLATE pg_catalog."C"`,
		"SELECT DISTINCT payload FROM items ORDER BY payload DESC NULLS LAST;" +
			"SELECT payload, count(*) FROM items GROUP BY payload ORDER BY 1 NULLS FIRST;" +
			"SELECT count(DISTINCT payload) FROM items",
		`SELECT id FROM items WHERE '\xfF' < payload ORDER BY id;
		 SELECT id FROM items WHERE payload BETWEEN '\x' AND '\xff' ORDER BY id;
		 SELECT id FROM items WHERE payload NOT IN ('\xff', NULL) ORDER BY id;
		 SELECT id FROM items WHERE payload IS NOT DISTINCT FROM NULL ORDER BY id`,
		"SELECT score AS id, id AS k FROM items ORDER BY id DESC, k;" +
			"SELECT score * 2 AS id FROM items ORDER BY items.id DESC;" +
			"SELECT score - score AS n, 0 * score AS n FROM items ORDER BY score NULLS FIRST OFFSET 1 LIMIT 3;" +
			"SELECT coalesce(score, peer), coalesce(peer, score), coalesce(score, 9) AS n FROM items ORDER BY items.id;" +
			"SELECT DISTINCT coalesce(score, peer) FROM items; SELECT DISTINCT coalesce(peer, 2) AS n FROM items;" +
			"SELECT DISTINCT score, peer, coalesce(score, peer) AS n, score-score AS n FROM items ORDER BY 1 NULLS LAST, 2 NULLS FIRST OFFSET 1 LIMIT 3",
		"SELECT coalesce(score, peer), coalesce(peer, 9) AS n FROM items " +
			"ORDER BY score DESC NULLS LAST, peer NULLS FIRST OFFSET 1 LIMIT 3;" +
			"SELECT DISTINCT coalesce(score, peer) AS score FROM items ORDER BY coalesce(items.score, peer) DESC NULLS LAST OFFSET 1 LIMIT 3;" +
			"SELECT coalesce(score, peer) AS score FROM items ORDER BY score DESC NULLS LAST OFFSET 1 LIMIT 3;" +
			"SELECT coalesce(score, peer) AS peer FROM items ORDER BY coalesce(items.score, peer) DESC NULLS FIRST OFFSET 1 LIMIT 3;" +
			"SELECT peer AS n, coalesce(score, 9) AS n FROM items ORDER BY 2,1 NULLS FIRST LIMIT 4",
		"SELECT score-score AS score FROM items ORDER BY score DESC NULLS FIRST OFFSET 1 LIMIT 3;" +
			"SELECT score-score AS score FROM items ORDER BY items.score-score DESC NULLS FIRST OFFSET 1 LIMIT 3;" +
			"SELECT peer AS n, 0*score AS n FROM items ORDER BY 2 NULLS LAST,1 NULLS FIRST LIMIT 4",
		`SELECT score, 0::bigint+score AS n FROM items ORDER BY n NULLS FIRST OFFSET 1 LIMIT 3;
		 SELECT DISTINCT score, score-0 AS score FROM items ORDER BY 2 DESC NULLS LAST LIMIT 4;
		 SELECT score, 1*score AS n FROM items ORDER BY n NULLS LAST LIMIT 3;
		 SELECT score, score/1 AS n FROM items ORDER BY n DESC NULLS FIRST OFFSET 1 LIMIT 3`,
		"SELECT score IS NULL AS score FROM items ORDER BY score DESC OFFSET 1 LIMIT 3;" +
			"SELECT score AS p, score IS NOT NULL AS p FROM items ORDER BY 2,1 DESC LIMIT 4",
		"SELECT DISTINCT score IS NULL AS missing FROM items ORDER BY missing DESC OFFSET 1 LIMIT 1;" +
			"SELECT DISTINCT score, score IS NOT NULL AS present FROM items ORDER BY 2,1 DESC LIMIT 3;" +
			"SELECT DISTINCT score IS NULL AS score FROM items ORDER BY score IS NULL DESC LIMIT 1;" +
			"SELECT DISTINCT score < 2 AS small FROM items ORDER BY small NULLS FIRST OFFSET 1 LIMIT 2;" +
			"SELECT score IS DISTINCT FROM 2 AS other FROM items ORDER BY 1 DESC LIMIT 3",
		"SELECT id, NULL AS score, '' AS score FROM items ORDER BY items.score NULLS FIRST, id OFFSET 1 LIMIT 3;" +
			"SELECT id, NULL, '', false, 9007199254740993 FROM items ORDER BY id OFFSET 1 LIMIT 3",
		"SELECT DISTINCT score, NULL::integer AS n, '' AS n FROM items ORDER BY score NULLS FIRST LIMIT 3;" +
			"SELECT DISTINCT 9007199254740993 AS n, false AS n FROM items;" +
			"SELECT DISTINCT 9007199254740993 AS n, false AS n FROM items WHERE false",
		"SELECT score IS NULL AS score, score IS NOT NULL AS present FROM items ORDER BY items.score NULLS FIRST LIMIT 3;" +
			"SELECT score IS NULL AS missing FROM items ORDER BY score DESC NULLS LAST OFFSET 1 LIMIT 3;" +
			"SELECT score < 2, score IS DISTINCT FROM 2 FROM items ORDER BY score NULLS FIRST LIMIT 4;" +
			"SELECT score IN (2,NULL), score BETWEEN 1 AND 2 FROM items;" +
			"SELECT score NOT IN (peer,NULL), score BETWEEN SYMMETRIC peer AND 2 FROM items ORDER BY score,peer OFFSET 1 LIMIT 3",
		"SELECT flag IS TRUE AS flag, flag IS NOT FALSE AS possible, flag IS UNKNOWN AS missing FROM items ORDER BY items.flag NULLS FIRST LIMIT 4;" +
			"SELECT flag IS FALSE AS f, flag IS NOT TRUE AS t, flag IS NOT UNKNOWN AS known FROM items ORDER BY flag DESC NULLS LAST OFFSET 1 LIMIT 4;" +
			"SELECT flag IS NULL, flag IS TRUE, flag IS NOT UNKNOWN FROM items ORDER BY flag NULLS FIRST LIMIT 4",
		"SELECT NOT flag, flag AND NULL, false OR flag FROM items ORDER BY flag NULLS FIRST OFFSET 1 LIMIT 4;" +
			"SELECT NOT (flag OR NULL), flag AND (NOT flag) FROM items ORDER BY flag DESC NULLS LAST OFFSET 1 LIMIT 4;" +
			"SELECT (score > peer) IS NULL, (flag OR score = peer) IS NOT FALSE FROM items ORDER BY score,peer,flag OFFSET 1 LIMIT 4",
		"SELECT score AS k, flag, count(*) FROM items i GROUP BY k, flag, 1, i.score, 2 ORDER BY k NULLS FIRST, flag NULLS FIRST LIMIT 4",
		"SELECT -2147483648 AS lo, -2147483649 AS wide, score + -2147483648 AS shifted FROM items WHERE score >= -2147483648",
		"SELECT 1::bigint - id AS left_diff, id - 1::bigint AS right_diff, NULL::integer * score AS missing FROM items",
		"SELECT id / peer AS q, score / -2 AS neg FROM items ORDER BY id;" +
			"SELECT DISTINCT score / 2::bigint AS q FROM items ORDER BY q NULLS FIRST",
		"SELECT id, (score = 2) IS NULL AS missing, (flag OR false) IS NOT NULL AS known FROM items;" +
			"SELECT score, count(*) FROM items GROUP BY score HAVING (max(peer) > 0) IS NULL;" +
			"SELECT count(*) FROM items WHERE false HAVING (NULL <> 2) IS NULL",
		"SELECT id, 9007199254740993 AS n, NULL AS n, '' AS s, false AS f FROM items WHERE score = 2;" +
			"SELECT 'absent' AS s FROM items WHERE false",
		"SELECT DISTINCT i.score AS id, i.id AS k FROM items i ORDER BY score DESC, k LIMIT 2;" +
			"SELECT DISTINCT ON (day,2) i.clock AS day,i.day AS k FROM items i ORDER BY 2 NULLS FIRST,1 LIMIT 3;" +
			"SELECT DISTINCT ON (2) NULL::integer AS n,score,'' AS s FROM items ORDER BY 2 NULLS FIRST LIMIT 3;" +
			"SELECT DISTINCT ON (2) score IS NULL AS missing,score,score IS NOT NULL AS present FROM items ORDER BY 2 NULLS FIRST LIMIT 3;" +
			"SELECT DISTINCT ON (2) COALESCE(score,7),score,score-score FROM items ORDER BY 2 NULLS FIRST LIMIT 3;" +
			"SELECT DISTINCT ON (score,flag) score,flag,NOT (score = 2 AND flag) AS p FROM items ORDER BY 1 NULLS FIRST,2 NULLS FIRST LIMIT 4;" +
			"SELECT DISTINCT score < 2 AS flag FROM items;" +
			"SELECT DISTINCT score, NOT (score < 2) AS flag FROM items ORDER BY 1 NULLS FIRST OFFSET 1 LIMIT 2",
		`SELECT "I".* FROM items AS "I" WHERE "I".flag IS NOT FALSE ORDER BY 1;` +
			`SELECT i.score, sum(i.score) FROM items i WHERE i.id > 1 GROUP BY i.score`,
		`SELECT i.* FROM items i("Key",points) WHERE 1 < i."Key" ORDER BY i."Key";` +
			`SELECT points, sum(i.points) FROM items i(id,points) GROUP BY points`,
		`SELECT v."Key",v.points FROM (SELECT m.* FROM (SELECT * FROM items AS src(old_id,points)) m(tmp)) v("Key")
			WHERE v.points IS NOT NULL ORDER BY v."Key",v.points LIMIT 3`,
		"SELECT i.score AS id, i.id AS k FROM items i ORDER BY i.id, id LIMIT 2;" +
			"SELECT i.score AS id, i.id AS k FROM items i ORDER BY id, i.id LIMIT 2;" +
			"SELECT score AS id, id AS x, id AS x FROM items WHERE id > 1 ORDER BY id DESC, x;" +
			"SELECT score AS id, id AS x, id AS x FROM items WHERE score > 1 ORDER BY id DESC, x",
		"SELECT DISTINCT ON (id) i.score AS id,i.score IS NULL AS missing FROM items i ORDER BY id NULLS FIRST LIMIT 2;" +
			"SELECT DISTINCT ON (id) i.score AS id,i.score IS NULL AS missing FROM items i ORDER BY id DESC NULLS LAST LIMIT 2",
		"SELECT id FROM items WHERE id > -9223372036854775808; SELECT id FROM items WHERE id >= 9223372036854775807;" +
			"SELECT id FROM items WHERE 2 < id; SELECT id FROM items WHERE 2 >= id;" +
			"SELECT id FROM items WHERE NULL IS NOT DISTINCT FROM score; SELECT id FROM items WHERE 9007199254740993 <> id;" +
			"SELECT id FROM items WHERE id IS DISTINCT FROM 9007199254740993",
		"SELECT items.score AS id, items.id AS id FROM items WHERE items.score IS NULL ORDER BY 2",
		`SELECT id FROM items i WHERE i.label COLLATE pg_catalog."C" > 'X';` +
			`SELECT id FROM items WHERE label > 'X' COLLATE pg_catalog."C";` +
			`SELECT id FROM items WHERE '' COLLATE pg_catalog."C" >= label;` +
			`SELECT id FROM items WHERE 'X' < label COLLATE pg_catalog."C";` +
			`SELECT id FROM items WHERE label COLLATE pg_catalog."C" = '';` +
			`SELECT id FROM items WHERE label COLLATE pg_catalog."C" IS NOT DISTINCT FROM NULL`,
		`SELECT id FROM items i WHERE i.label = label COLLATE pg_catalog."C";` +
			`SELECT id FROM items WHERE label COLLATE pg_catalog."C" IS NOT DISTINCT FROM label`,
		`SELECT label AS id, id AS label FROM items i ORDER BY label COLLATE pg_catalog."C" DESC NULLS LAST, i.id LIMIT 3;` +
			`SELECT i.label FROM items i ORDER BY i.label COLLATE pg_catalog."C" NULLS FIRST OFFSET 1`,
		"SELECT id FROM items i WHERE i.score < i.peer; SELECT id FROM items WHERE peer < score;" +
			"SELECT id FROM items WHERE score IS NOT DISTINCT FROM peer; SELECT id FROM items WHERE (score = peer) IS UNKNOWN",
		"SELECT score FROM items WHERE score IS NULL; SELECT id FROM items ORDER BY id DESC; SELECT * FROM items WHERE id IS NULL",
		"SELECT id FROM items WHERE score = 2; SELECT id FROM items WHERE score <> 2; SELECT id FROM items WHERE score < 2;" +
			"SELECT id FROM items WHERE score <= 2; SELECT score FROM items WHERE items.id > 2; SELECT id FROM items WHERE id >= 2",
		"SELECT id FROM items WHERE score IS DISTINCT FROM 2; SELECT id FROM items WHERE score IS NOT DISTINCT FROM 2;" +
			"SELECT id FROM items WHERE score IS DISTINCT FROM NULL; SELECT id FROM items WHERE score IS NOT DISTINCT FROM NULL",
		"SELECT id FROM items WHERE score BETWEEN 1 AND 2; SELECT id FROM items WHERE score NOT BETWEEN 2 AND 1;" +
			"SELECT id FROM items WHERE (id BETWEEN NULL AND 2) IS UNKNOWN; SELECT id FROM items WHERE id NOT BETWEEN NULL AND 2;" +
			"SELECT id FROM items WHERE id BETWEEN 2 AND 9007199254740993",
		`SELECT id FROM items WHERE score BETWEEN SYMMETRIC 8 AND 2;
		 SELECT id FROM items WHERE score NOT BETWEEN SYMMETRIC 2 AND 8;
		 SELECT id FROM items WHERE (id NOT BETWEEN SYMMETRIC NULL AND 2) IS UNKNOWN;
		 SELECT id FROM items WHERE payload BETWEEN SYMMETRIC '\xff' AND '\x';
		 SELECT id FROM items WHERE score BETWEEN SYMMETRIC peer AND 2;
		 SELECT id FROM items WHERE (score NOT BETWEEN 1 AND peer) IS UNKNOWN;
		 SELECT id FROM items WHERE score IN (peer, 8);
		 SELECT id FROM items WHERE (score NOT IN (1, peer)) IS UNKNOWN`,
		"SELECT id FROM items WHERE score IN (2, NULL, 2); SELECT id FROM items WHERE (score NOT IN (1, NULL)) IS UNKNOWN;" +
			"SELECT id FROM items WHERE id NOT IN (2, 9007199254740993); SELECT id FROM items WHERE score IN (2)",
		"SELECT label FROM items WHERE items.flag; SELECT id FROM items WHERE NOT flag;" +
			"SELECT id FROM items WHERE NOT (flag OR score = 1); SELECT flag, count(label) FROM items GROUP BY flag;" +
			"SELECT DISTINCT flag FROM items; SELECT count(DISTINCT flag) FROM items",
		"SELECT score + peer, score - peer, peer * score AS product FROM items;" +
			"SELECT 7 - score AS n, score * 3 AS product, NULL + score AS absent FROM items;" +
			"SELECT 2147483648 - id AS n, id + 2147483649 AS wide FROM items;" +
			"SELECT DISTINCT score + peer AS n FROM items; SELECT DISTINCT score + peer AS n, flag FROM items;" +
			"SELECT t.id * t.id AS squared FROM items AS t WHERE t.flag",
		`SELECT id-score, score-id, score*id, NULL::integer+id FROM items;
		 SELECT DISTINCT score+0::bigint AS n FROM items ORDER BY n NULLS FIRST;
		 SELECT 2147483648+score, id-1 FROM items`,
		"SELECT id FROM items WHERE false < flag; SELECT id FROM items WHERE (flag >= NULL::boolean) IS UNKNOWN;" +
			"SELECT id FROM items WHERE flag BETWEEN SYMMETRIC true AND false",
		"SELECT id FROM items WHERE flag = false; SELECT id FROM items WHERE true <> flag;" +
			"SELECT id FROM items WHERE flag IS DISTINCT FROM flag; SELECT id FROM items WHERE NULL IS NOT DISTINCT FROM flag;" +
			"SELECT id FROM items WHERE flag IN (true, NULL); SELECT id FROM items WHERE (flag NOT IN (false, NULL)) IS UNKNOWN",
		"SELECT id FROM items WHERE NULL::boolean IS NOT DISTINCT FROM flag;" +
			"SELECT id FROM items WHERE flag OR (NULL::boolean IS NULL AND NOT true::boolean);" +
			"SELECT id FROM items WHERE (flag NOT IN (true::boolean, NULL::pg_catalog.bool)) IS UNKNOWN;" +
			"SELECT count(NULL::boolean), count(DISTINCT false::boolean) FROM items HAVING NULL IS NOT DISTINCT FROM NULL::boolean",
		"SELECT id FROM items WHERE false; SELECT id FROM items WHERE true; SELECT id FROM items WHERE NOT NULL;" +
			"SELECT id FROM items WHERE (NULL OR flag) IS UNKNOWN; SELECT id FROM items WHERE (NULL < score) IS UNKNOWN;" +
			"SELECT id FROM items WHERE score = NULL",
		"SELECT id FROM items WHERE flag IS TRUE; SELECT id FROM items WHERE flag IS NOT TRUE;" +
			"SELECT id FROM items WHERE flag IS FALSE; SELECT id FROM items WHERE flag IS NOT FALSE;" +
			"SELECT id FROM items WHERE (score = 2) IS UNKNOWN; SELECT id FROM items WHERE (score = 2) IS NOT UNKNOWN",
		"SELECT id FROM items WHERE NOT (score = 2 OR id = 1);" +
			"SELECT id FROM items WHERE score = 2 AND id >= 1 AND id < 3 OR score IS NULL ORDER BY id;" +
			"SELECT id FROM items WHERE NOT (score = 1 AND id > 3) ORDER BY id",
		"SELECT DISTINCT score, score FROM items ORDER BY 1; SELECT DISTINCT score, id FROM items ORDER BY 1, 2",
		"SELECT DISTINCT flag FROM items ORDER BY flag;" +
			"SELECT DISTINCT score-score AS k FROM items ORDER BY 1 NULLS FIRST;" +
			"SELECT DISTINCT 1*score AS k FROM items ORDER BY 1*items.score DESC NULLS LAST LIMIT 3 OFFSET 1;" +
			"SELECT DISTINCT -1-score AS k FROM items ORDER BY k NULLS FIRST OFFSET 1 LIMIT 3;" +
			"SELECT DISTINCT COALESCE(score,2) AS k FROM items ORDER BY k DESC LIMIT 3;" +
			"SELECT DISTINCT COALESCE(NULL::integer,score) AS k FROM items ORDER BY 1 NULLS FIRST;" +
			"SELECT flag, id FROM items ORDER BY 1 DESC NULLS LAST, 2 LIMIT 2 OFFSET 1;" +
			"SELECT flag FROM items ORDER BY flag DESC LIMIT 1",
		"SELECT score, id FROM items ORDER BY 1 DESC NULLS LAST, 2 LIMIT 2 OFFSET 1;" +
			"SELECT score, score FROM items ORDER BY 2 LIMIT 1 OFFSET 2; SELECT id FROM items ORDER BY id OFFSET 2;" +
			"SELECT id FROM items ORDER BY id LIMIT 0; SELECT DISTINCT score FROM items ORDER BY score LIMIT 2 OFFSET 1",
		"SELECT id FROM items ORDER BY id LIMIT 2147483648 OFFSET 2;" +
			"SELECT count(*) FROM items OFFSET 9007199254740993",
		"SELECT score, pg_catalog.count(DISTINCT flag) FROM items GROUP BY score HAVING pg_catalog.min(peer) IS NOT NULL ORDER BY pg_catalog.max(id), score",
		`SELECT flag FROM items GROUP BY flag HAVING min(label COLLATE pg_catalog."C") < max(label COLLATE pg_catalog."C");` +
			`SELECT count(*) FROM items HAVING 'X' < max(label COLLATE pg_catalog."C");` +
			`SELECT count(*) FROM items WHERE false HAVING min(label COLLATE pg_catalog."C") IS NOT DISTINCT FROM NULL`,
		"SELECT count(*), count(items.score), count(DISTINCT score) AS n FROM items;" +
			"SELECT count(*), count(score) FROM items WHERE score IS NULL;" +
			"SELECT count(*), count(DISTINCT id) FROM items WHERE id IS NULL",
		"SELECT count(*), items.score AS id, count(score) FROM items GROUP BY score;" +
			"SELECT count(*), i.flag AS id, i.score FROM items i GROUP BY 3, 2;" +
			"SELECT i.flag AS k, i.flag AS k, count(*) FROM items i GROUP BY k;" +
			"SELECT count(*) AS score FROM items GROUP BY score;" +
			"SELECT score, count(DISTINCT id) FROM items GROUP BY id, items.score;" +
			"SELECT score, count(*) FROM items WHERE id IS NULL GROUP BY score",
		"SELECT min(id), max(items.score), sum(score), count(score) FROM items;" +
			"SELECT flag, min(score), max(id), sum(score) AS total FROM items GROUP BY flag;" +
			"SELECT min(score), max(id), sum(score), count(*) FROM items WHERE id IS NULL",
		"SELECT sum(score), sum(DISTINCT score), min(DISTINCT wall), max(DISTINCT payload) FROM items;" +
			"SELECT flag, sum(DISTINCT score) AS total FROM items GROUP BY flag HAVING sum(DISTINCT score) > 0;" +
			"SELECT sum(DISTINCT score), min(DISTINCT wall) FROM items WHERE false",
		`SELECT min(label COLLATE pg_catalog."C"), max(i.label COLLATE pg_catalog."C"), count(DISTINCT label COLLATE pg_catalog."C") FROM items i;` +
			`SELECT flag, max(label COLLATE pg_catalog."C") FROM items GROUP BY flag;` +
			`SELECT min(label COLLATE pg_catalog."C"), count(DISTINCT label COLLATE pg_catalog."C") FROM items WHERE false`,
		`SELECT flag AS f, count(*) FROM items GROUP BY flag ORDER BY f NULLS FIRST LIMIT 2;` +
			`SELECT score AS s, flag, count(*) FROM items GROUP BY score, flag ORDER BY 1 DESC NULLS LAST, flag OFFSET 1`,
		"SELECT id FROM items WHERE id IS NULL",
	} {
		actions, version, err := parseActions(statement)
		if err != nil {
			t.Fatal(err)
		}
		request, err := requestFor(fixture, actions, version)
		if err != nil {
			t.Fatal(err)
		}
		accepted, err = json.Marshal(request)
		if err != nil {
			t.Fatal(err)
		}
		base := compare(statement, actions, request)
		if statement == "SELECT id FROM items WHERE id IS NULL" {
			if err := os.WriteFile(path("rows"), []byte(strings.Replace(fixtureRows, "3,2,true", "3,7,true", 1)), 0600); err != nil {
				t.Fatal(err)
			}
			seed := exec.CommandContext(ctx, path("seed"), path("changed"), path("rows"), path("schema"))
			if out, err := seed.CombinedOutput(); err != nil {
				t.Fatalf("seed changed table: %v: %s", err, out)
			}
			t.Setenv("ICEFLOW_CASE_SEED", path("changed"))
			other, err := runAdapter(ctx, path("case"), "ICEFLOW_TEST_PG_DSN", request)
			if err != nil {
				t.Fatal(err)
			}
			if len(other.Observations) != 1 || !reflect.DeepEqual(other.Observations[0].Results, base.Observations[0].Results) ||
				compareResults(actions, base, other) == nil {
				t.Fatal("matching empty query result masked differing committed table state")
			}
		}
	}
	if _, err := conn.Exec(ctx, `DROP TABLE items; CREATE TABLE items (amount numeric(38,4), whole numeric(38,0), rank integer, label text);
INSERT INTO items VALUES (-0.0001, -99999999999999999999999999999999999999, -7, 'a'),
	(1234567890123456789012345678901234.5670, NULL, 9, 'Z'), (1234567890123456789012345678901234.5669, 1, NULL, NULL),
	(NULL, 0, 1, 'z'), (NULL, 0, 1, 'z'), (0, 0, 2, 'A'), (0, 0, 2, 'A'), (0, NULL, 3, NULL);
ALTER TABLE items ADD COLUMN peer numeric(38,4), ADD COLUMN charge numeric(34,4);
UPDATE items SET peer = CASE WHEN rank = -7 THEN 0 WHEN rank = 9 THEN 1234567890123456789012345678901234.5669
	WHEN rank IS NULL THEN 1234567890123456789012345678901234.5670 WHEN rank = 2 THEN 0 END,
	charge = CASE WHEN rank = 2 THEN 999999999999999999999999999999.9999 WHEN rank = -7 THEN -0.0001 END`); err != nil {
		t.Fatal(err)
	}
	for name, data := range map[string]string{
		"decimal-schema": `fields { id: 1 name: "amount" type { decimal { precision: 38 scale: 4 } } }
fields { id: 2 name: "whole" type { decimal { precision: 38 } } }
fields { id: 3 name: "rank" type { primitive: PRIMITIVE_TYPE_INT32 } }
fields { id: 4 name: "label" type { primitive: PRIMITIVE_TYPE_STRING } }
fields { id: 5 name: "peer" type { decimal { precision: 38 scale: 4 } } }
fields { id: 6 name: "charge" type { decimal { precision: 34 scale: 4 } } }`,
		"decimal-rows": "amount,whole,rank,label,peer,charge\n0.0000,0,2,A,0.0000,999999999999999999999999999999.9999\n\\N,0,1,z,\\N,\\N\n" +
			"0.0000,0,2,A,0.0000,999999999999999999999999999999.9999\n0.0000,\\N,3,\\N,\\N,\\N\n\\N,0,1,z,\\N,\\N\n" +
			"1234567890123456789012345678901234.5670,\\N,9,Z,1234567890123456789012345678901234.5669,\\N\n" +
			"1234567890123456789012345678901234.5669,1,\\N,\\N,1234567890123456789012345678901234.5670,\\N\n-0.0001,-99999999999999999999999999999999999999,-7,a,0.0000,-0.0001\n",
	} {
		if err := os.WriteFile(path(name), []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	seed := exec.CommandContext(ctx, path("seed"), path("decimal-input"), path("decimal-rows"), path("decimal-schema"))
	if out, err := seed.CombinedOutput(); err != nil {
		t.Fatalf("seed decimals: %v: %s", err, out)
	}
	t.Setenv("ICEFLOW_CASE_SEED", path("decimal-input"))
	const projection = "SELECT whole AS n, amount AS n FROM items; SELECT amount FROM items;" +
		"SELECT amount, whole FROM items ORDER BY amount DESC NULLS LAST, whole ASC NULLS FIRST;" +
		"SELECT whole FROM items ORDER BY amount ASC NULLS FIRST, whole DESC;" +
		"SELECT DISTINCT amount FROM items;" +
		"SELECT DISTINCT whole AS n, amount AS n FROM items ORDER BY 2 DESC NULLS LAST, 1 ASC NULLS FIRST;" +
		"SELECT amount FROM items ORDER BY amount DESC NULLS LAST LIMIT 1 OFFSET 1;" +
		"SELECT DISTINCT whole AS n, amount AS n FROM items ORDER BY 2 DESC NULLS LAST, 1 ASC NULLS FIRST LIMIT 3 OFFSET 2"
	const aggregates = "SELECT false AS marker, count(*), count(amount), count(DISTINCT amount), count(DISTINCT whole)," +
		" min(DISTINCT '-0.01'::numeric(2,2))::numeric(2,2), max(NULL::numeric(5,2))::numeric(5,2)," +
		" count(NULL::integer), count(DISTINCT false), count(9007199254740993::bigint)," +
		" min(amount)::numeric(38,4) AS lo, max(DISTINCT whole)::numeric(38,0) AS hi, min(whole)::numeric(38), min(rank), max(rank)," +
		` sum(rank), sum(DISTINCT rank), count(DISTINCT label COLLATE pg_catalog."C"), min(label COLLATE pg_catalog."C"), max(label COLLATE pg_catalog."C") FROM items`
	const filtered = "SELECT whole FROM items WHERE amount IS NULL;" +
		"SELECT amount, NOT (v.whole IS NULL OR v.peer IS NULL) AS complete FROM items v WHERE v.amount IS NOT NULL OR v.whole IS NULL;" +
		"SELECT count(*), count(whole) FROM items WHERE (amount IS NULL OR whole IS NULL) AND NOT (amount IS NULL AND whole IS NULL);" +
		"SELECT DISTINCT amount FROM items WHERE amount IS NOT NULL ORDER BY amount DESC LIMIT 2 OFFSET 1;" +
		"SELECT amount, peer FROM items WHERE amount < peer ORDER BY amount;" +
		"SELECT DISTINCT amount FROM items WHERE amount IS NOT DISTINCT FROM peer ORDER BY amount NULLS FIRST;" +
		"SELECT peer FROM items v WHERE v.peer IS DISTINCT FROM v.amount;" +
		"SELECT count(DISTINCT amount) FROM items LIMIT NULL OFFSET NULL"
	const groups = "SELECT amount, false AS marker, count(*), count(whole), count(DISTINCT whole), count(NULL::boolean) FROM items GROUP BY amount ORDER BY amount NULLS FIRST;" +
		"SELECT rank, count(*), min(peer)::numeric(38,4) FROM items WHERE amount IS NOT DISTINCT FROM peer GROUP BY rank ORDER BY rank;" +
		"SELECT amount, count(*) FROM items WHERE rank IS NULL GROUP BY amount ORDER BY amount;" +
		"SELECT rank, sum(rank) FROM items WHERE whole IS NOT NULL GROUP BY rank ORDER BY rank;" +
		"SELECT amount, count(*) FROM items WHERE whole IS NOT NULL GROUP BY amount HAVING amount IS NULL;" +
		"SELECT count(*) FROM items GROUP BY amount HAVING amount IS NOT NULL ORDER BY amount LIMIT 2;" +
		"SELECT rank, min(amount)::numeric(38,4) AS lo, max(DISTINCT whole)::numeric(38,0) AS hi, sum(DISTINCT rank) FROM items GROUP BY rank ORDER BY rank;" +
		"SELECT count(*) FROM items GROUP BY whole, amount ORDER BY whole DESC NULLS LAST, amount LIMIT 4 OFFSET 1"
	const groupComparisons = "SELECT amount, peer, count(*) FROM items GROUP BY amount, peer HAVING amount IS NOT DISTINCT FROM peer ORDER BY amount NULLS FIRST, peer;" +
		"SELECT amount, peer FROM items GROUP BY amount, peer HAVING amount < peer ORDER BY amount, peer;" +
		"SELECT amount, count(*) AS n FROM items GROUP BY amount ORDER BY n DESC, amount NULLS FIRST OFFSET 1 LIMIT 3;" +
		"SELECT amount FROM items GROUP BY amount ORDER BY count(DISTINCT whole), amount DESC NULLS LAST;" +
		"SELECT rank, max(amount)::numeric(38,4) AS hi FROM items GROUP BY rank ORDER BY hi DESC NULLS LAST, min(whole), rank LIMIT 3;" +
		"SELECT amount, sum(rank) AS total FROM items GROUP BY amount ORDER BY total, amount;" +
		"SELECT rank, count(*) FROM items GROUP BY rank HAVING min(amount) IS NULL ORDER BY rank;" +
		"SELECT rank FROM items GROUP BY rank HAVING max(whole) IS NOT NULL ORDER BY rank"
	const globalHaving = "SELECT count(*) FROM items WHERE amount IS NULL HAVING min(amount) IS NULL;" +
		"SELECT count(*) FROM items HAVING max(amount) IS NULL;" +
		"SELECT count(DISTINCT amount) FROM items LIMIT 0;" +
		"SELECT min(amount)::numeric(38,4) FROM items LIMIT 1;" +
		"SELECT max(amount)::numeric(38,4) FROM items WHERE amount <> amount HAVING min(amount) IS NULL OFFSET 1;" +
		"SELECT count(DISTINCT amount) AS n FROM items ORDER BY min(whole), n DESC LIMIT 1;" +
		"SELECT count(*) FROM items WHERE amount <> amount HAVING min(amount) IS NULL ORDER BY max(whole) OFFSET 1"
	const aggregateComparisons = "SELECT DISTINCT count(*) AS n FROM items GROUP BY amount ORDER BY n LIMIT 2;" +
		"SELECT count(*) AS n FROM items GROUP BY amount ORDER BY n LIMIT 2 OFFSET 1;" +
		"SELECT amount FROM items GROUP BY amount, whole ORDER BY amount NULLS FIRST OFFSET 1 LIMIT 3;" +
		"SELECT false AS marker FROM items GROUP BY amount LIMIT 2 OFFSET 1;" +
		"SELECT amount FROM items GROUP BY amount HAVING count(*) > 1 ORDER BY amount;" +
		"SELECT min(amount)::numeric(38,4) FROM items HAVING count(DISTINCT amount) < count(*);" +
		"SELECT count(*) FROM items WHERE amount <> amount HAVING 0 < count(whole)"
	const nullableHaving = "SELECT amount, peer, count(*) FROM items WHERE amount IS NOT DISTINCT FROM peer GROUP BY amount, peer HAVING amount "
	for _, statement := range []string{projection, filtered, groups, groupComparisons, globalHaving, aggregateComparisons,
		"SELECT false AS marker FROM items WHERE false HAVING NULL::numeric(38,4) IS NULL;" +
			"SELECT amount,count(*) FROM items GROUP BY amount HAVING '-0.0001'::numeric(38,4) IS NOT NULL ORDER BY amount",
		"SELECT DISTINCT count(*),count(DISTINCT amount),min(amount)::numeric(38,4) AS lo FROM items ORDER BY lo;" +
			"SELECT DISTINCT max(amount)::numeric(38,4),count(*) FROM items WHERE false ORDER BY 1;" +
			"SELECT DISTINCT count(DISTINCT amount) FROM items ORDER BY count(DISTINCT amount);" +
			"SELECT DISTINCT min(amount)::numeric(38,4) FROM items GROUP BY rank ORDER BY min(amount)::numeric(38,4) NULLS FIRST",
		"SELECT amount, '1234567890123456789012345678901234.5670'::numeric(38,4) AS threshold, NULL::numeric(38,4) AS absent FROM items;" +
			"SELECT count(DISTINCT '-0.0001'::numeric(38,4)), count(NULL::numeric(38,4)) FROM items;" +
			"SELECT amount,count(*) FROM items GROUP BY amount HAVING amount > '1234567890123456789012345678901234.5669'::numeric(38,4) OR count(*) > 2;" +
			"SELECT amount,count(*) FROM items GROUP BY amount HAVING min(peer) < amount AND max(amount) > '1234567890123456789012345678901234.5669'::numeric(38,4);" +
			"SELECT count(*) FROM items WHERE false HAVING min(amount) IS NOT DISTINCT FROM NULL::numeric(38,4)",
		"SELECT amount,amount IN (peer,NULL::numeric(38,4)) AS member FROM items;" +
			"SELECT amount,(amount = peer) IS NOT FALSE AS possible FROM items WHERE (amount IN (peer,NULL::numeric(38,4))) IS UNKNOWN;" +
			"SELECT DISTINCT v.amount IS NULL AS missing FROM items v ORDER BY missing DESC OFFSET 1 LIMIT 1;" +
			"SELECT peer NOT BETWEEN SYMMETRIC amount AND '-0.0001'::numeric(38,4) FROM items ORDER BY amount,peer OFFSET 1 LIMIT 5;" +
			"SELECT amount FROM items WHERE amount NOT IN (peer,'0.0000'::numeric(38,4));" +
			"SELECT amount,count(*) FROM items GROUP BY amount HAVING amount IN ('-0.0001'::numeric(38,4),NULL::numeric(38,4))",
		"SELECT amount, peer FROM items WHERE amount BETWEEN SYMMETRIC peer AND '-0.0001'::numeric(38,4);" +
			"SELECT amount NOT BETWEEN NULL::numeric(38,4) AND peer AS outside FROM items WHERE amount IS NOT NULL;" +
			"SELECT amount,count(*) FROM items GROUP BY amount HAVING amount NOT BETWEEN SYMMETRIC '0.0001'::numeric(38,4) AND '-0.0001'::numeric(38,4)",
		"SELECT amount IS NULL AS missing,amount,count(*) FROM items GROUP BY amount ORDER BY missing DESC,amount;" +
			"SELECT amount FROM items GROUP BY amount ORDER BY amount IS NOT NULL DESC,amount;" +
			"SELECT min(amount) IS NULL,count(*) IS NOT NULL FROM items WHERE false;" +
			"SELECT 1 AS marker FROM items ORDER BY max(amount) IS NULL;" +
			"SELECT DISTINCT max(amount) IS NOT NULL AS present FROM items GROUP BY rank ORDER BY present",
		"SELECT 1 AS marker FROM items HAVING count(amount) > 0;" +
			"SELECT false AS marker FROM items WHERE amount <> amount HAVING min(amount) IS NULL;" +
			"SELECT count(*),sum(whole)::numeric(38) FROM items WHERE amount <> NULL::numeric(38,4);" +
			"SELECT count(*),sum(whole)::numeric(38) FROM items WHERE NOT (amount < NULL::numeric(38,4) OR peer IS NULL);" +
			"SELECT true AS marker FROM items ORDER BY sum(charge) LIMIT 1",
		"SELECT sum(charge)::numeric(38,4) AS total, sum(DISTINCT charge)::numeric(38,4) AS deduplicated FROM items;" +
			"SELECT count(*),sum(amount)::numeric(38,4),sum(DISTINCT amount)::numeric(38,4) FROM items WHERE amount IS NULL;" +
			"SELECT count(*),sum(amount)::numeric(38,4),sum(DISTINCT amount)::numeric(38,4) FROM items WHERE '-0.0001'::numeric(38,4) = amount;" +
			"SELECT sum(DISTINCT whole)::numeric(38) FROM items WHERE whole IS NOT DISTINCT FROM '-99999999999999999999999999999999999999'::numeric(38);" +
			"SELECT amount AS k, sum(DISTINCT amount)::numeric(38,4) AS total FROM items GROUP BY 1 ORDER BY k;" +
			"SELECT rank, sum(charge)::numeric(38,4) AS total FROM items GROUP BY rank ORDER BY total, rank;" +
			"SELECT rank FROM items GROUP BY rank ORDER BY sum(charge) NULLS FIRST, rank LIMIT 3 OFFSET 1;" +
			"SELECT rank FROM items GROUP BY rank HAVING sum(DISTINCT charge) IS NULL ORDER BY rank",
		"SELECT count(*),sum(amount)::numeric(38,4),sum(peer)::numeric(38,4) FROM items WHERE peer IS NULL AND amount = '-0.0001'::numeric(38,4);" +
			"SELECT count(*),sum(whole)::numeric(38) FROM items WHERE NULL::boolean IS NOT NULL;" +
			"SELECT count(*),sum(whole)::numeric(38) FROM items WHERE (amount < NULL::numeric(38,4)) IS FALSE;" +
			"SELECT count(*),sum(whole)::numeric(38) FROM items WHERE false IS NULL",
		"SELECT DISTINCT amount, true AS marker FROM items WHERE amount IS NOT NULL ORDER BY amount DESC LIMIT 2 OFFSET 1;" +
			"SELECT amount FROM items WHERE NULL::boolean OR amount IS NULL ORDER BY amount DESC;" +
			"SELECT count(DISTINCT amount) FROM items WHERE false;" +
			"SELECT 17 AS marker FROM items WHERE false HAVING true;" +
			"SELECT count(*) FROM items GROUP BY amount HAVING NOT (NULL::boolean AND amount IS NOT NULL);" +
			"SELECT false AS marker, NULL::text AS marker FROM items WHERE amount IS NOT NULL LIMIT 2 OFFSET 1;" +
			"SELECT DISTINCT false AS marker FROM items WHERE amount IS NOT NULL OFFSET 1;" +
			"SELECT true AS marker FROM items WHERE amount <> amount LIMIT 1",
		"SELECT count(*), count(whole) FROM items WHERE NOT (amount < peer OR whole IS NULL) OR amount IS NOT DISTINCT FROM peer",
		"SELECT amount, NOT (amount < peer OR whole IS NULL) AS comparison FROM items WHERE amount IS NOT DISTINCT FROM peer OR peer IS NULL",
		"SELECT DISTINCT amount > '0.0000'::numeric(38,4) AS positive FROM items WHERE peer IS NULL OR amount IS NOT NULL",
		"SELECT DISTINCT amount IS NULL AS missing FROM items WHERE peer IS NULL OR amount IS NOT NULL ORDER BY amount IS NULL DESC LIMIT 1 OFFSET 1",
		"SELECT amount, amount > '1234567890123456789012345678901234.5669'::numeric(38,4) AS above FROM items " +
			"WHERE '-0.0001'::numeric(38,4) <= amount OR amount IS NOT DISTINCT FROM NULL::numeric(38,4) ORDER BY amount DESC NULLS FIRST LIMIT 5 OFFSET 1",
		nullableHaving + "= peer", nullableHaving + "IS NOT DISTINCT FROM peer",
		nullableHaving + "= peer OR (amount IS NULL AND NOT (count(*) < 1))",
		aggregates, aggregates + " WHERE amount IS NULL", aggregates + " WHERE amount IS NOT NULL",
		aggregates + " WHERE peer < amount", aggregates + " WHERE amount <> amount"} {
		actions, version, err := parseActions(statement)
		if err != nil {
			t.Fatal(err)
		}
		request, err := requestFor(fixture, actions, version)
		if err != nil {
			t.Fatal(err)
		}
		compare(statement, actions, request)
	}
	seedPair := func(dir, left, right, lr, rr string) {
		t.Helper()
		for name, data := range map[string]string{"left-schema": left, "right-schema": right, "left-rows": lr, "right-rows": rr} {
			if err := os.WriteFile(path(name), []byte(data), 0600); err != nil {
				t.Fatal(err)
			}
		}
		pair := exec.CommandContext(ctx, path("seed"), path(dir), path("left-rows"), path("left-schema"), path("right-rows"), path("right-schema"))
		if out, err := pair.CombinedOutput(); err != nil {
			t.Fatalf("seed paired tables: %v: %s", err, out)
		}
		t.Setenv("ICEFLOW_CASE_SEED", path(dir))
	}
	const leftSchema = `fields:{id:1 name:"k" type:{primitive:PRIMITIVE_TYPE_INT64}} fields:{id:2 name:"v" type:{primitive:PRIMITIVE_TYPE_STRING}}`
	const rightSchema = `fields:{id:1 name:"n" type:{primitive:PRIMITIVE_TYPE_INT32}} fields:{id:2 name:"k" type:{primitive:PRIMITIVE_TYPE_INT64}}`
	seedPair("paired", leftSchema, rightSchema, "k,v\n1,A\n1,a\n2,b\n\\N,c\n", "n,k\n10,1\n11,1\n13,3\n12,\\N\n")
	if _, err := conn.Exec(ctx, `DROP TABLE items; CREATE TABLE items(k bigint,v text); CREATE TABLE orders(n integer,k bigint);
		INSERT INTO orders VALUES(12,NULL),(13,3),(11,1),(10,1); INSERT INTO items VALUES(NULL,'c'),(2,'b'),(1,'a'),(1,'A')`); err != nil {
		t.Fatal(err)
	}
	fixture = regressionCase{ID: "local-join", Observe: []string{"items", "orders"}}
	t.Setenv("ICEFLOW_CASE_PROFILE", "local-join")
	const joined = `SELECT * FROM items FULL JOIN orders USING(k) ORDER BY k, v COLLATE pg_catalog."C", n;
		SELECT * FROM items LEFT JOIN orders USING(k) WHERE n = 99;
		SELECT * FROM items RIGHT JOIN orders USING(k) WHERE k = 3;
		SELECT * FROM items FULL JOIN orders USING(k) WHERE items.k IS NULL ORDER BY orders.k, orders.n;
		SELECT * FROM items FULL JOIN orders USING(k) WHERE k IS NULL ORDER BY n, v COLLATE pg_catalog."C";
		SELECT * FROM items LEFT JOIN orders USING(k) WHERE orders.k IS NOT NULL ORDER BY items.v COLLATE pg_catalog."C", orders.n;
		SELECT * FROM orders LEFT JOIN items USING(k) WHERE items.k IS NULL ORDER BY orders.n;
		SELECT items.*, orders.v FROM orders AS items LEFT JOIN items AS orders ON orders.k = items.k
		WHERE orders.k IS NULL ORDER BY items.n`
	const explicit = `SELECT * FROM items FULL JOIN orders ON orders.k = items.k
		ORDER BY items.k, orders.k, v COLLATE pg_catalog."C", n;
		SELECT * FROM items LEFT JOIN orders ON items.k IS NOT DISTINCT FROM orders.k
		WHERE items.k IS NULL ORDER BY orders.n;
		SELECT orders.* FROM items FULL JOIN orders USING(k) WHERE k IS NOT NULL
		ORDER BY k DESC NULLS FIRST, orders.n;
		SELECT items.* FROM orders RIGHT JOIN items ON orders.k = items.k
		ORDER BY k, items.v COLLATE pg_catalog."C";
		SELECT orders.k AS k, k AS merged, items.* FROM items FULL JOIN orders USING(k)
		WHERE k IS NOT NULL ORDER BY 1 DESC NULLS FIRST, 2, items.v COLLATE pg_catalog."C";
		SELECT items.k AS n, orders.n AS peer, items.k AS n FROM items LEFT JOIN orders ON items.k = orders.k
		WHERE n IS NOT NULL ORDER BY n, peer, items.v COLLATE pg_catalog."C";
		SELECT items.k, orders.k, orders.n FROM items FULL JOIN orders USING(k)
		WHERE items.k IS DISTINCT FROM orders.k ORDER BY items.k, orders.k, orders.n;
		SELECT k, v, n FROM items LEFT JOIN orders USING(k)
		WHERE k = orders.k ORDER BY k, n, v COLLATE pg_catalog."C"`
	const inequalities = `SELECT i.k,i.v,o.k,o.n FROM items i LEFT JOIN orders o ON o.k < i.k
		ORDER BY i.k,i.v COLLATE pg_catalog."C",o.n;
		SELECT i.k,i.v,o.k,o.n FROM items i RIGHT JOIN orders o ON i.k <= o.k
		ORDER BY i.k,i.v COLLATE pg_catalog."C",o.n;
		SELECT i.k,i.v,o.k,o.n FROM items i RIGHT JOIN orders o ON o.k IS DISTINCT FROM i.k
		ORDER BY o.n,i.k,i.v COLLATE pg_catalog."C";
		SELECT k,i.v,o.n FROM items i FULL JOIN orders o USING(k)
		WHERE (i.k = o.k AND NOT (o.n = 11)) OR (i.k = o.k) IS UNKNOWN
		ORDER BY k,i.v COLLATE pg_catalog."C",o.n;
		SELECT k,i.v,o.n FROM items i FULL JOIN orders o USING(k)
		WHERE NOT ((i.k = o.k) OR NULL) ORDER BY k,i.v COLLATE pg_catalog."C",o.n;
		SELECT k,i.v,o.n FROM items i FULL JOIN orders o USING(k)
		ORDER BY k NULLS FIRST,i.v COLLATE pg_catalog."C",o.n LIMIT 4 OFFSET 1;
		SELECT o.n,i.k FROM orders o LEFT JOIN items i ON i.k = o.k
		ORDER BY 1,2 LIMIT 1 OFFSET 2`
	const joinedAggregates = `SELECT count(*),count(NULL),count(1),count(DISTINCT false),count(i.k),count(o.k),count(DISTINCT i.k),sum(o.n),
		min(i.v COLLATE pg_catalog."C"),max(o.n) FROM items i FULL JOIN orders o USING(k);
		SELECT pg_catalog.count(*) AS rows,count(o.k) AS rows,count(DISTINCT 1),sum(o.n),min(i.k)
		FROM items i LEFT JOIN orders o USING(k) WHERE o.n = 99;
		SELECT i.k, count(*) > count(o.n) AS unmatched, 1 < count(o.n) AS repeated,
		count(o.n) < 4294967296 AS below, -9223372036854775808 > count(*) AS above
		FROM items i LEFT JOIN orders o USING(k) GROUP BY i.k ORDER BY i.k NULLS FIRST;
		SELECT count(*) FROM orders o RIGHT JOIN items i ON o.k = i.k OFFSET 1;
		SELECT count(*),i.k AS k,o.n AS k,sum(o.n) FROM items i FULL JOIN orders o USING(k)
		GROUP BY i.k,o.n ORDER BY 2 NULLS FIRST,3 LIMIT 4 OFFSET 1;
		SELECT i.k,count(*),count(o.k),count(DISTINCT DATE '2000-02-29'),count(NULL::uuid) FROM items i FULL JOIN orders o USING(k)
		GROUP BY i.k HAVING i.k IS NULL ORDER BY i.k;
		SELECT o.k,count(*) FROM orders o LEFT JOIN items i USING(k) WHERE o.n = 99
		GROUP BY o.k ORDER BY o.k`
	const cross = `SELECT * FROM orders o CROSS JOIN items i
		ORDER BY o.n,i.v COLLATE pg_catalog."C",o.k,i.k;
		SELECT count(*),count(i.k),count(o.k),max(bytea '\x00ff') FROM items i CROSS JOIN orders o HAVING min(2)<max(3);
		SELECT i.k,count(*) FROM items i CROSS JOIN orders o WHERE i.k IS DISTINCT FROM o.k
		GROUP BY i.k ORDER BY i.k NULLS FIRST;
		SELECT o.*,i.* FROM orders o,items i WHERE o.k = i.k
		ORDER BY o.n,i.v COLLATE pg_catalog."C";
		SELECT count(*) FROM orders,items WHERE orders.k IS NOT DISTINCT FROM items.k;
		SELECT DISTINCT i.k AS k,o.k AS k FROM items i FULL JOIN orders o ON i.k = o.k
		ORDER BY 1 NULLS FIRST,2 NULLS FIRST;
		SELECT DISTINCT i.k FROM orders o,items i ORDER BY i.k NULLS FIRST LIMIT 2 OFFSET 1;
		SELECT DISTINCT k IS NULL AS missing,i.k IS NULL AS left_missing FROM items i FULL JOIN orders o USING(k)
		ORDER BY k IS NULL,left_missing`
	const joinedGroupPages = `SELECT count(*) AS n FROM items i FULL JOIN orders o USING(k) GROUP BY i.k,o.n ORDER BY n LIMIT 3 OFFSET 1;
		SELECT i.k IS NULL FROM items i LEFT JOIN orders o USING(k) GROUP BY i.k ORDER BY 1 LIMIT 2;
		SELECT 7 AS marker FROM items i FULL JOIN orders o USING(k) GROUP BY i.k,o.n LIMIT 3 OFFSET 1`
	const joinedPages = `SELECT DISTINCT k,NULL::integer AS n,'' AS n FROM items FULL JOIN orders USING(k) ORDER BY 1 NULLS FIRST LIMIT 3;
		SELECT 7 AS marker FROM orders o,items i LIMIT 2 OFFSET 1;
		SELECT NULL::text AS v,count(*) AS v FROM items i JOIN orders o USING(k)
		WHERE o.n=99 HAVING count(*)=0 LIMIT 1;
		SELECT DISTINCT ''::text AS v,count(*) AS v FROM items i FULL JOIN orders o USING(k)
		GROUP BY i.k ORDER BY 2 DESC LIMIT 2;
		SELECT 7 AS marker FROM orders o,items i WHERE o.n=99 HAVING true;
		SELECT 7 AS marker FROM orders o,items i ORDER BY count(*) OFFSET 1;
		SELECT k IS NULL,i.k IS NOT NULL FROM items i FULL JOIN orders o USING(k)
		ORDER BY k NULLS FIRST,i.k NULLS LAST LIMIT 4 OFFSET 1`
	const natural = `SELECT * FROM items i NATURAL FULL JOIN orders o
		ORDER BY k,i.v COLLATE pg_catalog."C",o.n;
		SELECT k,o.k,i.k FROM orders o NATURAL LEFT JOIN items i WHERE i.k IS NULL ORDER BY 1,2,3;
		SELECT count(*),count(DISTINCT k) FROM items NATURAL JOIN orders;
		SELECT DISTINCT k FROM items NATURAL RIGHT JOIN orders ORDER BY k NULLS FIRST;
		SELECT DISTINCT k FROM items FULL JOIN orders USING(k) ORDER BY k NULLS LAST;
		SELECT DISTINCT i.k IS NULL,o.k IS NOT NULL AS has_order FROM items i FULL JOIN orders o USING(k)
		ORDER BY i.k IS NULL,has_order DESC;
		SELECT i.v,o.n FROM items i FULL JOIN orders o USING(k)
		ORDER BY i.k IS NOT NULL,o.k IS NULL,i.v COLLATE pg_catalog."C",o.n LIMIT 4;
		SELECT DISTINCT i.k,o.k FROM items i FULL JOIN orders o USING(k) ORDER BY 1 NULLS FIRST,2 NULLS FIRST`
	const aggregateOrder = `SELECT i.k AS group_key,count(o.n) AS k FROM items i FULL JOIN orders o USING(k)
		GROUP BY i.k ORDER BY k DESC,i.k NULLS FIRST OFFSET 1 LIMIT 2;
		SELECT i.k,sum(DISTINCT o.n) FROM items i LEFT JOIN orders o USING(k)
		GROUP BY i.k ORDER BY 2 DESC NULLS LAST,1 NULLS FIRST;
		SELECT i.k AS n FROM items i FULL JOIN orders o USING(k)
		GROUP BY i.k ORDER BY count(DISTINCT n) DESC,sum(n) DESC NULLS LAST,i.k NULLS FIRST LIMIT 2;
		SELECT i.k,max(o.n) AS peak FROM items i FULL JOIN orders o USING(k)
		GROUP BY i.k ORDER BY min(o.n) NULLS FIRST,peak DESC NULLS LAST,i.k NULLS FIRST LIMIT 3;
		SELECT o.n,max(i.v COLLATE pg_catalog."C") AS peak FROM orders o FULL JOIN items i USING(k)
		GROUP BY o.n ORDER BY peak DESC NULLS LAST,min(i.v COLLATE pg_catalog."C"),o.n NULLS FIRST LIMIT 4;
		SELECT count(i.v COLLATE pg_catalog."C") AS n, count(i.v COLLATE pg_catalog."C") AS n
		FROM items i LEFT JOIN orders o USING(k) GROUP BY i.k ORDER BY n, i.k NULLS FIRST;
		SELECT count(i.v) AS n, count(i.v COLLATE pg_catalog."C") AS n
		FROM items i LEFT JOIN orders o USING(k) GROUP BY i.k ORDER BY 2, i.k NULLS FIRST`
	const nullCountOrder = `SELECT count(NULL) AS n, count(NULL) AS n
		FROM items i LEFT JOIN orders o USING(k) GROUP BY i.k ORDER BY n, i.k NULLS FIRST;
		SELECT count(NULL) AS n, count(NULL::integer) AS n
		FROM items i LEFT JOIN orders o USING(k) GROUP BY i.k ORDER BY 2, i.k NULLS FIRST`
	for _, statement := range []string{joined, explicit, inequalities, joinedAggregates, cross, joinedGroupPages, joinedPages, natural, aggregateOrder, nullCountOrder} {
		actions, version, err := parseActions(statement)
		if err != nil {
			t.Fatal(err)
		}
		request, err := requestFor(fixture, actions, version)
		if err != nil {
			t.Fatal(err)
		}
		compare(statement, actions, request)
	}
	for _, statement := range []string{
		"SELECT * FROM items i FULL JOIN orders o ON i.k <= o.k",
		"SELECT * FROM items i FULL JOIN orders o ON i.k IS NOT DISTINCT FROM o.k",
	} {
		var pgerr *pgconn.PgError
		if _, err := conn.Exec(ctx, statement); !errors.As(err, &pgerr) || pgerr.Code != "0A000" {
			t.Fatalf("%s: expected PostgreSQL feature-not-supported refusal, got %v", statement, err)
		}
	}
	const bucket = `fields:{id:3 name:"bucket" type:{primitive:PRIMITIVE_TYPE_INT32}}`
	const compositeRight = `fields:{id:1 name:"bucket" type:{primitive:PRIMITIVE_TYPE_INT32}}
		fields:{id:2 name:"n" type:{primitive:PRIMITIVE_TYPE_INT32}} fields:{id:3 name:"k" type:{primitive:PRIMITIVE_TYPE_INT64}}`
	seedPair("composite", leftSchema+" "+bucket, compositeRight,
		"k,v,bucket\n1,A,7\n1,B,8\n1,C,\\N\n", "bucket,n,k\n7,10,1\n9,11,1\n\\N,12,1\n")
	if _, err := conn.Exec(ctx, `DROP TABLE items,orders; CREATE TABLE items(k bigint,v text,bucket integer);
		CREATE TABLE orders(bucket integer,n integer,k bigint);
		INSERT INTO items VALUES(1,'A',7),(1,'B',8),(1,'C',NULL);
		INSERT INTO orders VALUES(NULL,12,1),(9,11,1),(7,10,1)`); err != nil {
		t.Fatal(err)
	}
	const composite = `SELECT * FROM items NATURAL FULL JOIN orders ORDER BY k,bucket,v COLLATE pg_catalog."C",n;
		SELECT * FROM items RIGHT JOIN orders USING(bucket,k) ORDER BY 1,2,n;
		SELECT count(*) FROM orders NATURAL INNER JOIN items;
		SELECT * FROM items i(id,label,b) NATURAL FULL JOIN orders o(b,n,id)
		ORDER BY id,b,label COLLATE pg_catalog."C",n;
		SELECT i.*,o.* FROM items i(id) JOIN orders o(b,n,id) USING(id) ORDER BY i.bucket,o.n,i.v COLLATE pg_catalog."C";
		SELECT * FROM items i NATURAL JOIN orders o(b,n,id) ORDER BY i.v COLLATE pg_catalog."C",o.n;
		SELECT * FROM items i NATURAL FULL JOIN orders o(b,n,id) ORDER BY i.v COLLATE pg_catalog."C",o.n`
	const derived = `SELECT * FROM (SELECT * FROM orders) o(b,n,id) FULL JOIN (SELECT * FROM items) i(id,label,b)
		USING(id,b) ORDER BY id,b,i.label COLLATE pg_catalog."C",o.n;
		SELECT i.k,o.n FROM (SELECT src.* FROM items AS src) i,(SELECT orders.* FROM orders) o
		WHERE i.k=o.k ORDER BY 1,2;
		SELECT i.v,o.n FROM items i FULL JOIN orders o ON o.bucket>i.bucket AND i.k=o.k
		ORDER BY i.v COLLATE pg_catalog."C",o.n;
		SELECT i.v,o.n FROM items i FULL JOIN orders o ON i.bucket=o.bucket AND i.k IS NOT DISTINCT FROM o.k
		ORDER BY i.v COLLATE pg_catalog."C",o.n;
		SELECT i.k AS key1,o.n AS key2,count(*) FROM items i FULL JOIN orders o ON i.k=o.k
		GROUP BY 2,key1,i.k ORDER BY key1 NULLS FIRST,key2;
		SELECT count(*) AS n FROM items i LEFT JOIN orders o ON i.k=o.k GROUP BY n ORDER BY o.n NULLS FIRST;
		SELECT i.k,o.k,count(*) FROM items i FULL JOIN orders o USING(k) GROUP BY i.k,o.k
		HAVING i.k IS DISTINCT FROM o.k OR 0 < i.k ORDER BY 1 NULLS FIRST,2 NULLS FIRST;
		SELECT i.k,count(*) FROM items i LEFT JOIN orders o USING(k) GROUP BY i.k HAVING (i.k=1) IS UNKNOWN`
	const constants = `SELECT i.v,o.n FROM items i FULL JOIN orders o ON FALSE ORDER BY i.v COLLATE pg_catalog."C",o.n;
		SELECT count(*) FROM items i INNER JOIN orders o ON TRUE;
		SELECT keys.*,i.k,o.k FROM items i FULL JOIN orders o USING(bucket,k) AS keys
		WHERE keys.k=1 ORDER BY 1 NULLS FIRST,2,3 NULLS FIRST,4 NULLS FIRST;
		SELECT keys.*,o.n FROM items i FULL JOIN orders o USING(bucket,k) AS keys
		WHERE 7 < keys.bucket OR NULL IS NOT DISTINCT FROM i.k ORDER BY 1 NULLS FIRST,2,3;
		SELECT i.v,o.n FROM items i FULL JOIN orders o USING(bucket,k)
		WHERE 'b' COLLATE pg_catalog."C" > i.v OR i.v COLLATE pg_catalog."C" IS NOT DISTINCT FROM NULL
		ORDER BY i.v COLLATE pg_catalog."C" NULLS FIRST,o.n;
		SELECT i.k,o.k,i.bucket,o.bucket FROM items i FULL JOIN orders o ON o.k=i.k AND i.bucket=o.bucket
		ORDER BY 1 NULLS FIRST,2 NULLS FIRST,3 NULLS FIRST,4 NULLS FIRST;
		SELECT i.v,o.n FROM items i LEFT JOIN orders o ON i.k=o.k AND o.bucket>i.bucket
		ORDER BY i.v COLLATE pg_catalog."C",o.n;
		SELECT i.v,o.n FROM items i LEFT JOIN orders o ON i.k=o.k OR o.bucket IS NOT DISTINCT FROM i.bucket
		ORDER BY i.v COLLATE pg_catalog."C",o.n`
	const having = `SELECT DISTINCT count(o.n) AS matches FROM items i LEFT JOIN orders o USING(bucket,k)
		GROUP BY i.k,i.bucket ORDER BY matches DESC LIMIT 2;
		SELECT DISTINCT count(*),sum(o.n) FROM items i JOIN orders o ON FALSE ORDER BY 1;
		SELECT i.bucket FROM items i LEFT JOIN orders o USING(bucket,k)
		GROUP BY i.bucket HAVING count(*) > count(o.n) ORDER BY i.bucket NULLS FIRST;
		SELECT i.bucket FROM items i LEFT JOIN orders o USING(bucket,k)
		GROUP BY i.bucket HAVING sum(o.n) IS NULL OR min(o.n) = max(o.n) ORDER BY i.bucket NULLS FIRST;
		SELECT count(*) AS k FROM items i FULL JOIN orders o USING(k) ORDER BY k, max(o.n) DESC;
		SELECT count(*),sum(o.n) FROM items i JOIN orders o ON FALSE HAVING count(o.n)=0 ORDER BY 2 NULLS FIRST;
		SELECT count(*) FROM items i JOIN orders o ON FALSE HAVING max(o.n)>0`
	const textJoin = `SELECT i.v,o.n FROM items i LEFT JOIN orders o ON i.v COLLATE pg_catalog."C" < 'b';
		SELECT i.v,o.n FROM items i RIGHT JOIN orders o ON 'b' COLLATE pg_catalog."C" < i.v;
		SELECT i.v,o.n FROM items i LEFT JOIN orders o ON i.k=o.k AND o.bucket<o.n;
		SELECT i.v,o.n FROM items i RIGHT JOIN orders o ON NOT (o.n IS DISTINCT FROM o.bucket);
		SELECT i.v,o.n FROM items i JOIN orders o ON i.k=o.k OR o.n=o.bucket`
	const nullJoin = `SELECT i.v,o.n FROM items i FULL JOIN orders o ON NULL;
		SELECT i.v,o.n FROM items i LEFT JOIN orders o ON i.bucket IS NULL;
		SELECT i.v,o.n FROM items i RIGHT JOIN orders o ON o.bucket IS NOT NULL;
		SELECT count(*) FROM items i JOIN orders o ON o.bucket IS NULL;
		SELECT count(*),count(o.n) FROM items i LEFT JOIN orders o ON NULL::boolean;
		SELECT count(*) FROM items i INNER JOIN orders o ON NULL;
		SELECT i.v,o.n FROM items i LEFT JOIN orders o ON NOT (i.bucket=o.bucket);
		SELECT i.v,o.n FROM items i RIGHT JOIN orders o ON NOT (i.bucket IS DISTINCT FROM o.bucket)`
	const derivedAliases = `SELECT * FROM (SELECT src.* FROM items AS src(old_id,label,b)) i(id)
		FULL JOIN (SELECT * FROM orders AS src(b,n,id)) o USING(id,b)
		ORDER BY id,b,i.label COLLATE pg_catalog."C",o.n`
	const nestedAliases = `SELECT * FROM (SELECT mid.* FROM (SELECT src.* FROM items AS src(old_id,v,b)) mid(tmp,label)) i(id)
		FULL JOIN (SELECT o1.* FROM (SELECT * FROM orders) o1(b,n,id)) o USING(id,b)
		ORDER BY id,b,i.label COLLATE pg_catalog."C",o.n`
	const joinedSums = `SELECT sum(i.k)::numeric(38), sum(9223372036854775807)::numeric(38),
		sum(DISTINCT 9223372036854775807)::numeric(38), sum(DISTINCT '999999999999999999999999999999999999.99'::numeric(38,2))::numeric(38,2),
		sum(NULL::numeric(38,3))::numeric(38,3), sum('0.01'::numeric(38,2))::numeric(38,2) FROM items i JOIN orders o ON TRUE;
		SELECT i.k,sum(DISTINCT o.k)::numeric(38,0) AS total FROM items i LEFT JOIN orders o USING(k)
		GROUP BY i.k ORDER BY i.k NULLS FIRST;
		SELECT sum(o.k)::numeric(38) AS total FROM items i JOIN orders o ON FALSE;
		SELECT sum('-999999999999999999999999999999999999.99'::numeric(38,2))::numeric(38,2) AS total
		FROM items i LEFT JOIN orders o ON FALSE WHERE NULL::boolean`
	const rankedSums = `SELECT i.bucket,sum(o.k)::numeric(38) AS total FROM items i LEFT JOIN orders o USING(bucket)
		GROUP BY i.bucket ORDER BY total DESC NULLS LAST,i.bucket LIMIT 2;
		SELECT DISTINCT sum(o.k)::numeric(38) FROM items i LEFT JOIN orders o USING(bucket) GROUP BY i.bucket ORDER BY 1 NULLS LAST;
		SELECT true FROM items i JOIN orders o ON FALSE ORDER BY sum(o.k)::numeric(38);
		SELECT i.bucket FROM items i LEFT JOIN orders o USING(bucket)
		GROUP BY i.bucket ORDER BY sum(o.k)::numeric(38) DESC NULLS LAST,i.bucket OFFSET 1`
	const comparedSums = `SELECT i.bucket FROM items i LEFT JOIN orders o USING(bucket) GROUP BY i.bucket
		HAVING sum(i.k)::numeric(38) > sum(DISTINCT o.k)::numeric(38,0) OR sum(o.k)::numeric(38) IS NULL;
		SELECT count(*) FROM items i JOIN orders o ON FALSE
		HAVING sum(i.k)::numeric(38) IS NOT DISTINCT FROM sum(o.k)::numeric(38);
		SELECT i.bucket FROM items i LEFT JOIN orders o USING(bucket) GROUP BY i.bucket
		HAVING sum(o.k) IS NULL OR sum(i.k) >= sum(o.k)::numeric(38)
		ORDER BY sum(o.k) DESC NULLS LAST,i.bucket LIMIT 2`
	for _, query := range []string{composite, constants, derived, derivedAliases, nestedAliases, having, textJoin, nullJoin, joinedSums, rankedSums, comparedSums} {
		actions, version, err := parseActions(query)
		if err != nil {
			t.Fatal(err)
		}
		request, err := requestFor(fixture, actions, version)
		if err != nil {
			t.Fatal(err)
		}
		compare(query, actions, request)
	}
	const extra = `fields:{id:3 name:"flag" type:{primitive:PRIMITIVE_TYPE_BOOLEAN}} fields:{id:4 name:"day" type:{primitive:PRIMITIVE_TYPE_DATE}}`
	seedPair("flag-pair", leftSchema+" "+extra, rightSchema+" "+extra,
		"k,v,flag,day\n1,A,true,1969-12-31\n1,B,false,1969-12-31\n2,C,false,2000-02-29\n3,D,\\N,\\N\n",
		"n,k,flag,day\n10,1,false,1969-12-31\n11,4,\\N,\\N\n")
	if _, err := conn.Exec(ctx, `DROP TABLE items,orders; CREATE TABLE items(k bigint,v text,flag boolean,day date);
		CREATE TABLE orders(n integer,k bigint,flag boolean,day date);
		INSERT INTO items VALUES(3,'D',NULL,NULL),(2,'C',false,'2000-02-29'),(1,'B',false,'1969-12-31'),(1,'A',true,'1969-12-31');
		INSERT INTO orders VALUES(11,4,NULL,NULL),(10,1,false,'1969-12-31')`); err != nil {
		t.Fatal(err)
	}
	const flagGroups = `SELECT i.flag AS flag_value,count(*),count(o.n) FROM items i FULL JOIN orders o USING(k)
		GROUP BY flag_value ORDER BY 1 DESC NULLS LAST;
		SELECT DISTINCT i.flag FROM items i FULL JOIN orders o USING(k) ORDER BY i.flag NULLS FIRST LIMIT 2;
		SELECT flag,i.v,o.n FROM items i FULL JOIN orders o USING(flag);
		SELECT i.v,o.n FROM items i JOIN orders o ON i.flag IS NOT DISTINCT FROM o.flag;
		SELECT i.v,o.n FROM items i LEFT JOIN orders o ON o.flag < i.flag WHERE i.flag <= true;
		SELECT i.v,o.n FROM items i CROSS JOIN orders o WHERE false <> i.flag AND o.flag IS DISTINCT FROM i.flag;
		SELECT i.flag,count(*) FROM items i LEFT JOIN orders o ON o.flag <> i.flag GROUP BY i.flag HAVING i.flag = false`
	const groupNulls = `SELECT i.flag IS NULL AS missing,count(*) FROM items i FULL JOIN orders o USING(k)
		GROUP BY i.flag ORDER BY missing,i.flag;
		SELECT DISTINCT o.flag IS NOT NULL AS present FROM items i LEFT JOIN orders o USING(k)
		GROUP BY o.flag ORDER BY present LIMIT 1 OFFSET 1`
	const flagTruth = `SELECT i.v,o.n FROM items i FULL JOIN orders o USING(flag) WHERE NOT flag OR i.flag IS UNKNOWN;
		SELECT i.v,o.n FROM items i LEFT JOIN orders o ON i.flag;
		SELECT i.v,o.n FROM items i RIGHT JOIN orders o ON o.flag;
		SELECT i.v,o.n FROM items i LEFT JOIN orders o ON i.flag IS NOT TRUE;
		SELECT i.v,o.n FROM items i RIGHT JOIN orders o ON o.flag IS UNKNOWN;
		SELECT i.v,o.n FROM items i JOIN orders o ON i.flag IS FALSE;
		SELECT i.v,o.n FROM items i JOIN orders o ON TRUE WHERE i.flag AND o.flag IS NOT TRUE;
		SELECT i.flag,count(*) FROM items i FULL JOIN orders o USING(k) GROUP BY i.flag HAVING i.flag IS NOT FALSE`
	const dates = `SELECT day,i.v,o.n FROM items i FULL JOIN orders o USING(day) ORDER BY day NULLS FIRST,i.v COLLATE pg_catalog."C",o.n;
		SELECT i.day,count(o.n) FROM items i LEFT JOIN orders o ON i.day IS NOT DISTINCT FROM o.day
		GROUP BY i.day HAVING i.day IS NULL OR DATE '1970-01-01' > i.day ORDER BY 1 NULLS LAST;
		SELECT i.day,o.day FROM orders o JOIN items i ON o.day < i.day WHERE i.day = DATE '2000-02-29'`
	const selfJoins = `SELECT l.v,r.v FROM items l JOIN items r ON l.day IS NOT DISTINCT FROM r.day;
		SELECT l.n,r.n FROM orders l LEFT JOIN orders r ON l.n < r.n ORDER BY 1,2`
	const bareOn = `SELECT i.v,o.n FROM items i LEFT JOIN orders o(n,k,eligible) ON eligible IS NOT TRUE;
		SELECT i.v,o.n FROM items i(left_key) RIGHT JOIN orders o(n,right_key) ON right_key < left_key;
		SELECT i.v,o.n FROM items i(left_key) FULL JOIN orders o ON left_key = o.k;
		SELECT i.v,o.n FROM items i LEFT JOIN orders o(n,k,eligible) ON NOT eligible;
		SELECT i.v,o.n FROM items i RIGHT JOIN orders o ON NOT (i.flag IS UNKNOWN)`
	const mixedOn = `SELECT i.v,o.n FROM items i LEFT JOIN orders o ON i.k=o.k AND i.flag;
		SELECT i.v,o.n FROM items i LEFT JOIN orders o ON i.k=o.k AND NULL::boolean;
		SELECT i.v,o.n FROM items i RIGHT JOIN orders o ON i.k=o.k OR NULL::boolean;
		SELECT i.v,o.n FROM items i RIGHT JOIN orders o ON o.flag IS UNKNOWN OR i.k=o.k;
		SELECT i.v,o.n FROM items i JOIN orders o ON i.flag IS NULL OR o.flag IS NOT FALSE;
		SELECT i.v,o.n FROM items i LEFT JOIN orders o ON i.k=o.k AND 10 < o.n;
		SELECT i.v,o.n FROM items i RIGHT JOIN orders o ON i.day IS NOT DISTINCT FROM NULL OR o.n=10`
	for _, query := range []string{flagGroups, groupNulls, flagTruth, dates, selfJoins, bareOn, mixedOn} {
		actions, version, err := parseActions(query)
		if err != nil {
			t.Fatal(err)
		}
		request, err := requestFor(fixture, actions, version)
		if err != nil {
			t.Fatal(err)
		}
		compare(query, actions, request)
	}
	const clocks = `fields:{id:3 name:"clock" type:{primitive:PRIMITIVE_TYPE_TIME}}
		fields:{id:4 name:"wall" type:{primitive:PRIMITIVE_TYPE_TIMESTAMP}}
		fields:{id:5 name:"instant" type:{primitive:PRIMITIVE_TYPE_TIMESTAMPTZ}}`
	seedPair("clock-pair", leftSchema+" "+clocks, rightSchema+" "+clocks,
		"k,v,clock,wall,instant\n1,A,23:59:59.999999,1969-12-31T23:59:59.999999,1970-01-01T00:00:00.000001Z\n2,B,\\N,\\N,\\N\n",
		"n,k,clock,wall,instant\n8,1,23:59:59.999999,1970-01-01T00:00:00.000000,1970-01-01T00:00:00.000001Z\n9,2,\\N,\\N,\\N\n")
	if _, err := conn.Exec(ctx, `DROP TABLE items,orders; CREATE TABLE items(k bigint,v text,clock time,wall timestamp,instant timestamptz);
		CREATE TABLE orders(n integer,k bigint,clock time,wall timestamp,instant timestamptz);
		INSERT INTO orders VALUES(9,2,NULL,NULL,NULL),(8,1,'23:59:59.999999','1970-01-01','1969-12-31 19:00:00.000001-05');
		INSERT INTO items VALUES(2,'B',NULL,NULL,NULL),(1,'A','23:59:59.999999','1969-12-31 23:59:59.999999','1970-01-01 00:00:00.000001+00')`); err != nil {
		t.Fatal(err)
	}
	const clockJoins = `SELECT clock,i.k,o.n FROM items i FULL JOIN orders o USING(clock) ORDER BY clock NULLS FIRST,i.k,o.n;
		SELECT i.wall,o.wall FROM items i JOIN orders o ON i.wall < o.wall WHERE TIMESTAMP '1970-01-01 00:00:00' > i.wall;
		SELECT i.instant,count(o.n) FROM items i JOIN orders o ON i.instant IS NOT DISTINCT FROM o.instant
		GROUP BY i.instant HAVING i.instant IS NULL OR i.instant = TIMESTAMPTZ '1969-12-31 19:00:00.000001-05:00' ORDER BY 1`
	clockActions, clockVersion, err := parseActions(clockJoins)
	if err != nil {
		t.Fatal(err)
	}
	clockRequest, err := requestFor(fixture, clockActions, clockVersion)
	if err != nil {
		t.Fatal(err)
	}
	compare(clockJoins, clockActions, clockRequest)
	const byteKeys = `fields:{id:3 name:"uid" type:{primitive:PRIMITIVE_TYPE_UUID}}
		fields:{id:4 name:"payload" type:{primitive:PRIMITIVE_TYPE_BINARY}}`
	const low = "7fffffff-ffff-ffff-ffff-ffffffffffff"
	const high = "80000000-0000-0000-0000-000000000000"
	seedPair("byte-keys", leftSchema+" "+byteKeys, rightSchema+" "+byteKeys,
		"k,v,uid,payload\n1,A,"+low+",\\xff\n2,B,"+high+",\\xff00\n3,C,\\N,\\N\n",
		"n,k,uid,payload\n8,1,"+low+",\\xff00\n9,2,\\N,\\x\n")
	if _, err := conn.Exec(ctx, `DROP TABLE items,orders; CREATE TABLE items(k bigint,v text,uid uuid,payload bytea);
		CREATE TABLE orders(n integer,k bigint,uid uuid,payload bytea);
		INSERT INTO items VALUES(1,'A','`+low+`','\xff'),(2,'B','`+high+`','\xff00'),(3,'C',NULL,NULL);
		INSERT INTO orders VALUES(8,1,'`+low+`','\xff00'),(9,2,NULL,'\x')`); err != nil {
		t.Fatal(err)
	}
	const keyJoins = `SELECT uid,i.v,o.n FROM items i FULL JOIN orders o USING(uid) ORDER BY uid,i.v COLLATE pg_catalog."C",o.n;
		SELECT i.uid,count(*) FROM items i LEFT JOIN orders o ON i.payload < o.payload GROUP BY i.uid ORDER BY i.uid;
		SELECT DISTINCT i.payload FROM items i JOIN orders o ON o.payload <= i.payload WHERE i.payload >= bytea '\xff' ORDER BY 1`
	keyActions, keyVersion, err := parseActions(keyJoins)
	if err != nil {
		t.Fatal(err)
	}
	keyRequest, err := requestFor(fixture, keyActions, keyVersion)
	if err != nil {
		t.Fatal(err)
	}
	compare(keyJoins, keyActions, keyRequest)
	const leftAmount = `fields:{id:3 name:"amount" type:{decimal:{precision:34 scale:4}}}`
	const rightAmount = `fields:{id:3 name:"amount" type:{decimal:{precision:20 scale:2}}}`
	seedPair("decimal-sums", leftSchema+" "+leftAmount, rightSchema+" "+rightAmount,
		"k,v,amount\n1,A,999999999999999999999999999999.9999\n2,B,\\N\n",
		"n,k,amount\n8,1,-1.25\n9,1,-1.25\n")
	if _, err := conn.Exec(ctx, `DROP TABLE items,orders; CREATE TABLE items(k bigint,v text,amount numeric(34,4));
		CREATE TABLE orders(n integer,k bigint,amount numeric(20,2));
		INSERT INTO items VALUES(1,'A',999999999999999999999999999999.9999),(2,'B',NULL);
		INSERT INTO orders VALUES(8,1,-1.25),(9,1,-1.25)`); err != nil {
		t.Fatal(err)
	}
	const decimalJoins = `SELECT i.k,count(*),count(o.amount),count(DISTINCT o.amount),sum(i.amount)::numeric(38,4),sum(DISTINCT o.amount)::numeric(38,2)
		FROM items i LEFT JOIN orders o USING(k) GROUP BY i.k ORDER BY sum(o.amount) NULLS FIRST,i.k;
		SELECT i.k FROM items i LEFT JOIN orders o USING(k) GROUP BY i.k
		HAVING sum(o.amount) < sum(DISTINCT o.amount)::numeric(38,2) ORDER BY i.k;
		SELECT i.k FROM items i LEFT JOIN orders o USING(k) GROUP BY i.k HAVING sum(i.amount) IS NULL ORDER BY i.k;
		SELECT DISTINCT min(i.amount)::numeric(34,4),max(DISTINCT o.amount)::numeric(20,2) AS highest,
		       max(DISTINCT '-0.01'::numeric(2,2))::numeric(2,2) AS fixed
		FROM items i LEFT JOIN orders o USING(k) GROUP BY i.k
		HAVING min(o.amount) IS NOT DISTINCT FROM max(o.amount) ORDER BY highest NULLS FIRST,1;
		SELECT DISTINCT o.amount,count(*) FROM items i LEFT JOIN orders o USING(k) GROUP BY 1
		HAVING o.amount IS NOT DISTINCT FROM max(o.amount) ORDER BY 1 NULLS LAST`
	decimalActions, decimalVersion, err := parseActions(decimalJoins)
	if err != nil {
		t.Fatal(err)
	}
	decimalRequest, err := requestFor(fixture, decimalActions, decimalVersion)
	if err != nil {
		t.Fatal(err)
	}
	compare(decimalJoins, decimalActions, decimalRequest)
	t.Setenv("ICEFLOW_CASE_PROFILE", "")
	t.Setenv("ICEFLOW_CASE_SEED", path("input"))
	bad := exec.CommandContext(ctx, path("case"))
	bad.Stdin = bytes.NewBufferString(`{"version":2,"expected":"not a request"}`)
	if out, err := bad.Output(); err == nil || len(out) != 0 {
		t.Fatalf("refused case emitted observations: output %q, err %v", out, err)
	}
	if entries, err := os.ReadDir(work); err != nil || len(entries) != 0 {
		t.Fatalf("case processes left fixture files: %v, %v", entries, err)
	}
	// Leave an unexpected file in the server's private working directory, not in the caller's seed.
	if err := os.WriteFile(path("retaining-server"), []byte("#!/bin/sh\nset -e\n: > retained\nexec \"$CASE_TEST_SERVER\" \"$@\"\n"), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CASE_TEST_SERVER", path("server"))
	t.Setenv("ICEFLOW_CASE_SERVER", path("retaining-server"))
	withResidue := exec.CommandContext(ctx, path("case"))
	withResidue.Stdin = bytes.NewReader(accepted)
	if out, err := withResidue.Output(); err == nil || len(out) != 0 {
		t.Fatalf("failed cleanup emitted a response: %q, %v", out, err)
	}
	entries, err := os.ReadDir(work)
	if err != nil || len(entries) != 1 || !entries[0].IsDir() {
		t.Fatalf("expected one retained fixture directory, got %v, %v", entries, err)
	}
	files, err := os.ReadDir(filepath.Join(work, entries[0].Name()))
	if err != nil || len(files) != 1 || files[0].Name() != "retained" {
		t.Fatalf("expected only the injected cleanup obstacle: %v, %v", files, err)
	}
}
