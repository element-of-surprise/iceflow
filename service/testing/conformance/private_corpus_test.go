//go:build iceflow_pg_restart

package main

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/errors"
	"github.com/gostdlib/base/values/isset"
	"github.com/jackc/pgx/v5"
)

// cancelAfterCommand observes one synchronous pgx session and cancels on a successful tag, optionally at an exact SQL statement.
type cancelAfterCommand struct {
	tag, sql string
	matched  bool
	cancel   context.CancelFunc
}

// TraceQueryStart selects the requested SQL without changing the query context.
func (c *cancelAfterCommand) TraceQueryStart(ctx context.Context, _ *pgx.Conn, d pgx.TraceQueryStartData) context.Context {
	c.matched = c.sql == "" || d.SQL == c.sql
	return ctx
}

// TraceQueryEnd cancels only when armed and the server has returned the successful command tag.
func (c *cancelAfterCommand) TraceQueryEnd(_ context.Context, _ *pgx.Conn, d pgx.TraceQueryEndData) {
	if c.cancel != nil && c.matched && d.Err == nil && d.CommandTag.String() == c.tag {
		c.cancel()
	}
}

// TestPrivateCanceledAction cancels after a write statement or after PostgreSQL acknowledges its commit.
// Neither caller receives action evidence; only the committed relation is visible on the reused session.
func TestPrivateCanceledAction(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	dsn, _ := privatePostgres(t, ctx)
	cfg, err := oracleConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	tracer := &cancelAfterCommand{}
	cfg.Tracer = tracer
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	conn, schema, err := prepareOracle(ctx, conn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := closeOracle(ctx, conn, schema); err != nil {
			t.Error(err)
		}
	}()
	actions, _, err := parseActions("BEGIN; SELECT 1; CREATE TABLE candidate(i integer); COMMIT;")
	if err != nil || len(actions) != 1 {
		t.Fatalf("expected one explicit transaction: %v", err)
	}
	for _, test := range []struct {
		tag     string
		present bool
	}{{"CREATE TABLE", false}, {"COMMIT", true}} {
		actionCtx, cancel := context.WithCancel(ctx)
		tracer.tag, tracer.cancel = test.tag, cancel
		obs, err := runAction(actionCtx, conn, actions[0])
		cancel()
		if !errors.Is(err, context.Canceled) || obs.Outcome != "" || len(obs.Results) != 0 || conn.PgConn().TxStatus() != 'I' {
			t.Fatalf("after %s: got %+v, session state %c, error %v", test.tag, obs, conn.PgConn().TxStatus(), err)
		}
		state, err := observeTables(ctx, conn, schema, []string{"candidate"})
		if err != nil || len(state) != 1 || state[0].Present != test.present {
			t.Fatalf("after %s: observed %+v, %v", test.tag, state, err)
		}
	}
}

// TestPrivateReturningEnd checks provisional RETURNING results separately from committed state after explicit
// rollback, a later statement failure, a deferred uniqueness failure at commit, and a successful commit.
// Each transaction starts with the same stored value.
func TestPrivateReturningEnd(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	dsn, _ := privatePostgres(t, ctx)
	const update = "BEGIN; UPDATE t SET i=2 WHERE i=1 RETURNING i; "
	const sql = "CREATE TABLE t(i integer UNIQUE DEFERRABLE INITIALLY DEFERRED); INSERT INTO t VALUES (1); " +
		update + "ROLLBACK; " + update + "SELECT 1/0; COMMIT; " +
		update + "INSERT INTO t VALUES (2) RETURNING i; COMMIT; " + update + "COMMIT;"
	actions, _, err := parseActions(sql)
	if err != nil {
		t.Fatal(err)
	}
	got, err := runPostgres(ctx, dsn, regressionCase{ID: "returning-end", Observe: []string{"t"}}, actions)
	if err != nil || len(got.Observations) != 6 {
		t.Fatalf("expected setup and four transaction observations: %v", err)
	}
	row := func(value string) queryResult {
		return queryResult{Columns: []column{{"i", "int32"}}, Rows: [][]isset.String{{isset.String{}.Set(value)}}}
	}
	for i, test := range []struct {
		name, outcome, code, at, stored string
		results                         []queryResult
	}{
		{"Success: rollback retains RETURNING only", "rolled_back", "", "", "1", []queryResult{row("2")}},
		{"Error: failure after RETURNING discards the result", "aborted", "division_by_zero", "operation:1", "1", []queryResult{}},
		{"Error: deferred failure discards both RETURNING results", "aborted", "unique_violation", "commit", "1", []queryResult{}},
		{"Success: commit retains both result and update", "committed", "", "", "2", []queryResult{row("2")}},
	} {
		want := observation{Outcome: test.outcome, Error: test.code, At: test.at, Results: test.results,
			State: []tableState{{Name: "t", Present: true, Data: row(test.stored)}}}
		if err := compareObservation(want, got.Observations[i+2]); err != nil {
			t.Errorf("%s: %v", test.name, err)
		}
	}
}

// TestPrivatePartialCase checks that an unreadable second result cannot expose the first action as case evidence.
func TestPrivatePartialCase(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	dsn, _ := privatePostgres(t, ctx)
	actions, _, err := parseActions("SELECT 1; SELECT '0/1'::pg_lsn;")
	if err != nil || len(actions) != 2 {
		t.Fatalf("expected two actions: %v", err)
	}
	got, err := runPostgres(ctx, dsn, regressionCase{ID: "partial"}, actions)
	if err == nil || !strings.Contains(err.Error(), "partial action 1:") {
		t.Fatalf("expected the second action to fail: %v", err)
	}
	if got.ID != "" || got.Observations != nil {
		t.Fatalf("failed case returned partial evidence: %+v", got)
	}
}

// TestPrivateActionSpelling checks PostgreSQL's observed relation and result labels when identifier bytes that
// Go treats as whitespace occur at statement boundaries. The first read is inside an explicit transaction.
func TestPrivateActionSpelling(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	dsn, _ := privatePostgres(t, ctx)
	actions, _, err := parseActions("BEGIN; CREATE TABLE t\u00a0(i integer); SELECT 1 AS x\u2003 FROM t\u00a0; COMMIT; SELECT 2 AS y\u00a0")
	if err != nil {
		t.Fatal(err)
	}
	got, err := runPostgres(ctx, dsn, regressionCase{ID: "identifier-bytes"}, actions)
	if err != nil || len(got.Observations) != 2 {
		t.Fatal("missing action observations", err)
	}
	for i, want := range []string{"x\u2003", "y\u00a0"} {
		obs := got.Observations[i]
		if obs.Outcome != "committed" || len(obs.Results) != 1 || len(obs.Results[0].Columns) != 1 || obs.Results[0].Columns[0].Name != want {
			t.Fatalf("action %d: expected a committed read with column %q; got %+v", i, want, obs)
		}
	}
}

// TestPrivateJSONReference checks the native spelling and type of JSON documents in query and committed-state
// observations. A JSON null is the four-character cell "null", not an absent SQL value.
func TestPrivateJSONReference(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	dsn, _ := privatePostgres(t, ctx)
	const sql = `CREATE TABLE docs(j json, b jsonb);
INSERT INTO docs VALUES ('{ "k":1, "k":2 }', '{ "k":1, "k":2 }'), ('null', NULL), (NULL, 'null');
SELECT j, b FROM docs;`
	actions, _, err := parseActions(sql)
	if err != nil {
		t.Fatal(err)
	}
	got, err := runPostgres(ctx, dsn, regressionCase{ID: "json-documents", Observe: []string{"docs"}}, actions)
	if err != nil || len(got.Observations) != 3 {
		t.Fatal("missing JSON observations", err)
	}
	last := got.Observations[2]
	if len(last.Results) != 1 || len(last.State) != 1 || !last.State[0].Present {
		t.Fatal("missing JSON query or committed table")
	}
	text := isset.String{}.Set
	want := queryResult{Columns: []column{{"j", "json"}, {"b", "jsonb"}},
		Rows: [][]isset.String{{{}, text("null")}, {text("null"), {}}, {text(`{ "k":1, "k":2 }`), text(`{"k": 2}`)}}}
	for _, result := range []queryResult{last.Results[0], last.State[0].Data} {
		if err := compareQuery(want, result); err != nil {
			t.Fatal(err)
		}
	}
}

// TestPrivateRangeReference checks range and multirange type identities and normalized bounds in both a SELECT and
// an independent committed-state read. Empty, unbounded and NULL values remain distinct.
func TestPrivateRangeReference(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	dsn, _ := privatePostgres(t, ctx)
	const sql = `CREATE TABLE spans(a int4range, b int8range, c numrange, d daterange, e tsrange, f tstzrange,
    h int4multirange, i int8multirange, j nummultirange, k datemultirange, l tsmultirange, m tstzmultirange,
    n int4range, o int4multirange);
INSERT INTO spans VALUES ('(1,4]', 'empty', '[1.20,)', '(,2024-02-29]', '(,)',
    '["2000-01-01 01:00:00+01",)', '{[8,9),[3,5),empty,[1,3)}', '{}', '{[1.20,2.30]}',
    '{(,2024-02-29]}', '{(,)}', '{["2000-01-01 01:00:00+01",)}', NULL, NULL);
SELECT * FROM spans;`
	actions, _, err := parseActions(sql)
	if err != nil {
		t.Fatal(err)
	}
	got, err := runPostgres(ctx, dsn, regressionCase{ID: "ranges", Observe: []string{"spans"}}, actions)
	if err != nil || len(got.Observations) != 3 {
		t.Fatal("missing range observations", err)
	}
	last := got.Observations[2]
	if len(last.Results) != 1 || len(last.State) != 1 || !last.State[0].Present {
		t.Fatal("missing range query or committed table")
	}
	types := []string{"int4range", "int8range", "numrange", "daterange", "tsrange", "tstzrange",
		"int4multirange", "int8multirange", "nummultirange", "datemultirange", "tsmultirange", "tstzmultirange",
		"int4range", "int4multirange"}
	values := []string{"[2,5)", "empty", "[1.20,)", "(,2024-03-01)", "(,)", `["2000-01-01 00:00:00+00",)`,
		"{[1,5),[8,9)}", "{}", "{[1.20,2.30]}", "{(,2024-03-01)}", "{(,)}", `{["2000-01-01 00:00:00+00",)}`}
	for _, result := range []queryResult{last.Results[0], last.State[0].Data} {
		if len(result.Rows) != 1 || len(result.Columns) != len(types) || len(result.Rows[0]) != len(types) {
			t.Fatal("unexpected range result shape")
		}
		for i, typ := range types {
			cell := result.Rows[0][i]
			if result.Columns[i].Type != typ || cell.IsSet() != (i < len(values)) || cell.IsSet() && cell.V() != values[i] {
				t.Errorf("range column %d: wrong type, value or NULL", i)
			}
		}
	}
}

// TestPrivateIntervalReference checks the server's interval qualifiers, rounded values and NULLs in query results and
// independently read committed rows. The connection starts with a different interval display policy.
func TestPrivateIntervalReference(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	dsn, _ := privatePostgres(t, ctx)
	const sql = `CREATE TABLE durations(a interval, b interval year to month, c interval day to second(2), d interval(0));
INSERT INTO durations VALUES ('1 month -2 days 03:04:05.6', '2 years 3 months', '2 days 03:04:05.678', NULL);
SELECT * FROM durations;`
	actions, _, err := parseActions(sql)
	if err != nil {
		t.Fatal(err)
	}
	got, err := runPostgres(ctx, dsn+" intervalstyle=iso_8601", regressionCase{ID: "interval", Observe: []string{"durations"}}, actions)
	if err != nil || len(got.Observations) != 3 {
		t.Fatalf("missing interval observations: %v", err)
	}
	last := got.Observations[2]
	if len(last.Results) != 1 || len(last.State) != 1 || !last.State[0].Present {
		t.Fatal("missing interval query or committed table")
	}
	for _, result := range []queryResult{last.Results[0], last.State[0].Data} {
		if len(result.Rows) != 1 || len(result.Columns) != 4 || len(result.Rows[0]) != 4 {
			t.Fatal("unexpected interval result shape")
		}
		for i, want := range []string{"interval", "interval year to month", "interval day to second(2)", "interval(0)"} {
			if result.Columns[i].Type != want {
				t.Errorf("column %d: got %q, want %q", i, result.Columns[i].Type, want)
			}
		}
		for i, want := range []string{"1 mon -2 days +03:04:05.6", "2 years 3 mons", "2 days 03:04:05.68"} {
			cell := result.Rows[0][i]
			if !cell.IsSet() || cell.V() != want {
				t.Errorf("interval column %d: got %v, want %q", i, cell, want)
			}
		}
		if result.Rows[0][3].IsSet() {
			t.Error("NULL interval acquired a value")
		}
	}
	// Compare all legal qualifiers against PostgreSQL's own catalog rendering, not a second local mask table.
	qualifiers := []string{"", "(6)", " year", " month", " year to month", " day", " hour", " minute", " second",
		" day to hour", " day to minute", " day to second", " hour to minute", " hour to second", " minute to second(0)"}
	var defs []string
	for i, q := range qualifiers {
		defs = append(defs, fmt.Sprintf("c%d interval%s", i, q))
	}
	sqlTypes := "CREATE TABLE shapes(" + strings.Join(defs, ",") + `); SELECT * FROM shapes;
SELECT format_type(atttypid, atttypmod) FROM pg_attribute WHERE attrelid='shapes'::regclass AND attnum>0 ORDER BY attnum;`
	actions, _, err = parseActions(sqlTypes)
	if err != nil {
		t.Fatal(err)
	}
	got, err = runPostgres(ctx, dsn, regressionCase{ID: "interval-shapes"}, actions)
	if err != nil || len(got.Observations) != 3 || len(got.Observations[1].Results) != 1 || len(got.Observations[2].Results) != 1 {
		t.Fatal("missing interval qualifier observations", err)
	}
	cols, types := got.Observations[1].Results[0].Columns, got.Observations[2].Results[0].Rows
	if len(cols) != len(qualifiers) || len(types) != len(cols) {
		t.Fatal("incomplete interval qualifier inventory")
	}
	for i, col := range cols {
		if len(types[i]) != 1 || !types[i][0].IsSet() || types[i][0].V() != col.Type {
			t.Errorf("column %d: result type %q, PostgreSQL type %v", i, col.Type, types[i])
		}
	}
}

// TestPrivateCanceledObservation cancels after PostgreSQL acknowledges the read-only transaction's rollback.
// The completed reads must not escape as evidence, and the same connection must remain usable.
func TestPrivateCanceledObservation(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	dsn, _ := privatePostgres(t, ctx)
	cfg, err := oracleConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	read, cancel := context.WithCancel(ctx)
	defer cancel()
	cfg.Tracer = &cancelAfterCommand{tag: "ROLLBACK", cancel: cancel}
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := conn.Close(ctx); err != nil {
			t.Error(err)
		}
	}()
	tables := []string{"absent"}
	state, err := observeTables(read, conn, "public", tables)
	if !errors.Is(err, context.Canceled) || state != nil {
		t.Fatalf("canceled observation returned state %+v, err=%v", state, err)
	}
	state, err = observeTables(ctx, conn, "public", tables)
	if err != nil || len(state) != 1 || state[0].Present {
		t.Fatalf("observing on the same connection returned %+v, err=%v", state, err)
	}
}

// TestPrivateCanceledSetup checks that cancellation after the final successful session setting neither transfers the
// connection nor strands a namespace. Only this test uses the fresh cluster.
func TestPrivateCanceledSetup(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	dsn, _ := privatePostgres(t, ctx)
	cfg, err := oracleConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	setup, cancel := context.WithCancel(ctx)
	defer cancel()
	cfg.Tracer = &cancelAfterCommand{tag: "SET", sql: "SET lc_monetary = 'C'", cancel: cancel}
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	got, schema, err := prepareOracle(setup, conn)
	if got != nil {
		defer func() {
			if err := closeOracle(ctx, got, schema); err != nil {
				t.Error(err)
			}
		}()
	}
	if !errors.Is(err, context.Canceled) || got != nil || schema != "" || !conn.IsClosed() {
		t.Fatalf("setup transferred session %t, schema %q, closed=%t, err=%v", got != nil, schema, conn.IsClosed(), err)
	}
	check, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := check.Close(ctx); err != nil {
			t.Error(err)
		}
	}()
	var count int
	if err := check.QueryRow(ctx, "SELECT count(*) FROM pg_namespace WHERE starts_with(nspname, 'iceflow_conformance_')").Scan(&count); err != nil || count != 0 {
		t.Fatalf("after canceled setup: %d private schemas, err=%v", count, err)
	}
}

// TestPrivateCorpusReference executes the full reference command against a fresh socket-only PostgreSQL 18.0 cluster.
// The persisted report must identify its manifest and revision, match each regression action's asserted outcome
// and results, preserve its table observation inventory and retain all isolation permutation labels in transcript order.
// It is serial because it configures the command's DSN environment variable. It uses no external DSN or Iceflow target.
func TestPrivateCorpusReference(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
	defer cancel()
	tester := privateIsolationTester(t)
	dsn, _ := privatePostgres(t, ctx)
	t.Setenv("ICEFLOW_PRIVATE_CORPUS_DSN", dsn)
	report := filepath.Join(t.TempDir(), "reference.json")
	if err := run(ctx, []string{"reference", "-dsn-env", "ICEFLOW_PRIVATE_CORPUS_DSN", "-isolation-tester", tester, "-report", report}); err != nil {
		t.Fatal(err)
	}
	got, err := readJSON[runReport](report)
	if err != nil {
		t.Fatal(err)
	}
	m, err := readJSON[caseManifest]("cases.json")
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := os.ReadFile("cases.json")
	if err != nil {
		t.Fatal(err)
	}
	lock, err := readJSON[corpusLock]("upstream.lock.json")
	if err != nil {
		t.Fatal(err)
	}
	if got.Version != 1 || got.Revision != lock.Revision || got.ManifestSHA256 != digest(manifest) {
		t.Fatal("persisted reference report does not identify the verified inputs")
	}
	if got.Scope != "postgresql-reference" || got.ACIDValidated || len(got.Results) != len(m.Regression) || len(got.Isolation) != len(m.Isolation) {
		t.Fatal("reference report has incorrect scope or incomplete case inventory")
	}
	for i, want := range m.Regression {
		result := got.Results[i]
		source, err := caseSQL(ctx, ".cache/upstream", want)
		if err != nil {
			t.Fatal(err)
		}
		actions, _, err := parseActions(source)
		if err != nil {
			t.Fatal(want.ID, err)
		}
		expected, err := expectedResults(want, actions)
		if err != nil {
			t.Fatal(err)
		}
		if err := checkExpected(want.ID, expected, result); err != nil {
			t.Fatal(err)
		}
		for j, obs := range result.Observations {
			if obs.State == nil || len(obs.State) != len(want.Observe) {
				t.Fatalf("%s action %d: incomplete persisted table observations", want.ID, j)
			}
			for k, table := range obs.State {
				if table.Name != want.Observe[k] {
					t.Fatalf("%s action %d: wrong table at observation %d", want.ID, j, k)
				}
			}
		}
	}
	testerSHA, err := testerDigest(ctx, tester)
	if err != nil {
		t.Fatal(err)
	}
	permutations := 0
	for i, spec := range got.Isolation {
		want := m.Isolation[i]
		if spec.ID != want.ID || spec.OutputSHA256 != want.Expected.SHA256 || spec.TesterSHA256 != testerSHA || len(spec.Permutations) == 0 {
			t.Fatalf("report entry %q lacks the expected isolation evidence for %q", spec.ID, want.ID)
		}
		transcript, err := spanBytes(ctx, ".cache/upstream", want.Expected)
		if err != nil {
			t.Fatal(err)
		}
		index := 0
		for line := range bytes.Lines(transcript) {
			label, ok := strings.CutPrefix(string(bytes.TrimSuffix(line, []byte{'\n'})), "starting permutation: ")
			if !ok {
				continue
			}
			if index >= len(spec.Permutations) || spec.Permutations[index] != label {
				t.Fatalf("%s: missing or changed permutation at transcript position %d", spec.ID, index+1)
			}
			index++
		}
		if index != len(spec.Permutations) {
			t.Fatalf("%s: report has %d permutations, pinned transcript has %d", spec.ID, len(spec.Permutations), index)
		}
		permutations += len(spec.Permutations)
	}
	t.Logf("%d regression groups, %d isolation specs, %d permutations; PostgreSQL reference only", len(got.Results), len(got.Isolation), permutations)
}
